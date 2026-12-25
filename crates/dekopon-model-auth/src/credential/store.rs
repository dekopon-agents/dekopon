use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use dekopon_concurrency::{FileLock, FileLockError, FileLockGuard, Permit, offload};
use dekopon_core::{
    Redacted,
    private_file::{self, TemporarySweep},
};

use super::{
    Contention, CredentialExport, Failure, LOGIN_REQUEST_TIMEOUT, Report, Subscription,
    offload_failure,
};

pub enum Temporaries {
    Private,
    IncludingLegacy,
}

#[derive(Clone)]
pub(super) struct FileStore(PathBuf);

pub struct LockedFile {
    path: PathBuf,
    _lock: FileLockGuard,
}

fn lock_failure(error: private_file::PrivateFileError) -> Failure {
    Failure::Lock {
        path: error.path,
        source: error.source,
    }
}

impl FileStore {
    pub(super) fn new(path: &Path) -> Self {
        Self(path.to_path_buf())
    }

    pub(super) fn path(&self) -> &Path {
        &self.0
    }

    pub(super) async fn acquire(
        self,
        permit: Arc<Permit>,
        contention: Contention,
        timeout: Duration,
    ) -> Result<LockedFile, Failure> {
        let deadline = tokio::time::Instant::now().checked_add(timeout);
        let path = self.0;
        let open = offload(move || {
            let _permit = permit;
            private_file::open_lock_file(&path).map(|opened| (path, opened))
        });
        let (path, (file, sibling)) = tokio::time::timeout(timeout, open)
            .await
            .map_err(|source| Failure::Task(io::Error::new(io::ErrorKind::TimedOut, source)))?
            .map_err(offload_failure)?
            .map_err(lock_failure)?;
        let budget = contention.budget(timeout);
        let lock = FileLock::new("credential.file", budget, FileLock::HOLD_THRESHOLD)
            .acquire(file, deadline.map(tokio::time::Instant::into_std))
            .await
            .map_err(|error| match error {
                FileLockError::Refused(refused) => {
                    Failure::Task(io::Error::new(io::ErrorKind::TimedOut, refused))
                }
                FileLockError::Io(source) => Failure::Lock {
                    path: sibling,
                    source,
                },
            })?;
        Ok(LockedFile { path, _lock: lock })
    }

    fn lock(path: &Path, wait: Duration) -> Result<LockedFile, private_file::PrivateFileError> {
        let (file, sibling) = private_file::open_lock_file(path)?;
        let lock = FileLock::new("credential.publish", wait, FileLock::HOLD_THRESHOLD)
            .acquire_blocking(file, None)
            .map_err(|error| private_file::PrivateFileError {
                path: sibling,
                source: match error {
                    FileLockError::Refused(refused) => {
                        io::Error::new(io::ErrorKind::TimedOut, refused)
                    }
                    FileLockError::Io(source) => source,
                },
            })?;
        Ok(LockedFile {
            path: path.to_path_buf(),
            _lock: lock,
        })
    }
}

impl LockedFile {
    pub(super) fn read<S: Subscription>(&self) -> Result<Option<S::Credentials>, S::Error> {
        read::<S>(&self.path)
    }

    pub(super) fn write<S: Subscription>(
        &self,
        credentials: &S::Credentials,
    ) -> Result<(), S::Error> {
        save::<S>(&self.path, credentials)
    }

    fn remove<S: Subscription>(self) -> Result<(), S::Error> {
        let path = &self.path;
        sweep_stale_temporaries::<S>(path, None);
        match fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(source) => Err(Failure::Remove {
                path: path.to_path_buf(),
                source,
            }
            .into()),
        }
    }
}

pub(crate) fn publish<S: Subscription>(
    path: &Path,
    credentials: &S::Credentials,
) -> Result<(), S::Error> {
    publish_within::<S>(path, credentials, LOGIN_REQUEST_TIMEOUT)
}

pub(crate) fn publish_within<S: Subscription>(
    path: &Path,
    credentials: &S::Credentials,
    wait: Duration,
) -> Result<(), S::Error> {
    create_parent(path)?;
    FileStore::lock(path, wait)
        .map_err(lock_failure)?
        .write::<S>(credentials)
}

pub(crate) fn remove<S: Subscription>(path: &Path) -> Result<(), S::Error> {
    match FileStore::lock(path, LOGIN_REQUEST_TIMEOUT) {
        Ok(store) => store.remove::<S>(),
        Err(error) if error.source.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(lock_failure(error).into()),
    }
}

pub(crate) fn load<S: Subscription>(path: &Path) -> Result<S::Credentials, S::Error> {
    read::<S>(path)?.ok_or_else(|| {
        Failure::NotLoggedIn {
            path: path.to_path_buf(),
        }
        .into()
    })
}

fn read<S: Subscription>(path: &Path) -> Result<Option<S::Credentials>, S::Error> {
    match fs::read(path) {
        Ok(bytes) => parse::<S>(path, &bytes).map(Some),
        Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(Failure::Read {
            path: path.to_path_buf(),
            source,
        }
        .into()),
    }
}

pub(super) fn parse<S: Subscription>(
    path: &Path,
    bytes: &[u8],
) -> Result<S::Credentials, S::Error> {
    let credentials =
        serde_json::from_slice::<S::Credentials>(bytes).map_err(|source| Failure::Parse {
            path: path.to_path_buf(),
            category: source.classify(),
            line: source.line(),
            column: source.column(),
        })?;
    S::check(path.display(), &credentials)?;
    Ok(credentials)
}

fn create_parent(path: &Path) -> Result<(), Failure> {
    let parent = path.parent().ok_or_else(|| {
        Failure::Configuration("credential path must have a parent directory".to_owned())
    })?;
    fs::create_dir_all(parent).map_err(|source| Failure::Write {
        path: path.to_path_buf(),
        source,
    })
}

fn encode(credentials: &impl serde::Serialize) -> serde_json::Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(credentials)?;
    bytes.push(b'\n');
    Ok(bytes)
}

pub(crate) fn document(credentials: &impl serde::Serialize) -> Result<Redacted<Vec<u8>>, Failure> {
    encode(credentials).map(Redacted::new).map_err(|error| {
        Failure::Configuration(format!(
            "could not serialize credential document: {:?}",
            error.classify()
        ))
    })
}

pub(crate) fn save<S: Subscription>(
    path: &Path,
    credentials: &S::Credentials,
) -> Result<(), S::Error> {
    let temporary = private_file::temporary_path(path);
    sweep_stale_temporaries::<S>(path, Some(&temporary));
    let bytes = encode(credentials).map_err(|source| Failure::Serialize {
        path: temporary,
        source,
    })?;
    private_file::replace_private_file(path, &bytes).map_err(|error| Failure::Write {
        path: error.path,
        source: error.source,
    })?;
    Ok(())
}

pub(crate) fn export<S: Subscription>(path: PathBuf) -> Result<CredentialExport, S::Error> {
    let credentials = load::<S>(&path)?;
    let document = serde_json::to_string(&credentials)
        .map(|json| format!("{json}\n"))
        .map_err(|source| Failure::Serialize {
            path: path.clone(),
            source,
        })?;
    Ok(CredentialExport {
        path,
        document: Redacted::new(document),
    })
}

// Sweeping other writers' plaintext is safe because every writer holds the lock.
fn sweep_stale_temporaries<S: Subscription>(path: &Path, keep: Option<&Path>) {
    let outcomes = match S::TEMPORARIES {
        Temporaries::Private => private_file::sweep_private_temporaries(path),
        Temporaries::IncludingLegacy => private_file::sweep_stale_temporaries(path, keep),
    };
    for outcome in outcomes {
        match outcome {
            TemporarySweep::Failed { path, source } => S::report(Report::TemporaryOrphaned {
                path: &path,
                source: &source,
            }),
            TemporarySweep::Removed { path } => {
                S::report(Report::TemporarySwept { path: &path });
            }
        }
    }
}
