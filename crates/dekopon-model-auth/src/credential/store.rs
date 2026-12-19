use std::{
    fs, io,
    path::{Path, PathBuf},
};

use dekopon_core::{
    Redacted,
    private_file::{self, PrivateFileLock, TemporarySweep},
};

use super::{CredentialExport, Failure, Report, Subscription};

pub enum Temporaries {
    Private,
    IncludingLegacy,
}

#[derive(Clone)]
pub(super) struct FileStore(PathBuf);

pub struct LockedFile {
    path: PathBuf,
    _lock: PrivateFileLock,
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

    pub(super) fn try_lock(self) -> Result<Option<LockedFile>, Failure> {
        Ok(PrivateFileLock::try_acquire(&self.0)
            .map_err(lock_failure)?
            .map(|lock| LockedFile {
                path: self.0,
                _lock: lock,
            }))
    }

    fn lock(path: &Path) -> Result<LockedFile, private_file::PrivateFileError> {
        Ok(LockedFile {
            path: path.to_path_buf(),
            _lock: PrivateFileLock::acquire(path)?,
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
    create_parent(path)?;
    FileStore::lock(path)
        .map_err(lock_failure)?
        .write::<S>(credentials)
}

pub(crate) fn remove<S: Subscription>(path: &Path) -> Result<(), S::Error> {
    match FileStore::lock(path) {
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
