use std::{
    error::Error,
    fmt, fs,
    future::Future,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use dekopon_core::{
    OffloadTrace, Redacted, RemoteText, TaskOutcome, offload,
    private_file::{self, PrivateFileLock, TemporarySweep},
};
use parking_lot::Mutex;
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
    task::JoinSet,
};
use tracing::{Instrument as _, instrument::WithSubscriber as _};

const LOCK_POLL: Duration = Duration::from_millis(10);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthStatus {
    pub path: PathBuf,
    pub signed_in: bool,
    pub expired: bool,
    pub expires_at: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefreshOutcome {
    Adopted,
    Rotated,
    RotatedUnsaved,
}

impl RefreshOutcome {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Adopted => "adopted",
            Self::Rotated => "rotated",
            Self::RotatedUnsaved => "rotated-unsaved",
        }
    }
}

#[derive(Clone)]
pub struct RefreshClient {
    pub(crate) http: reqwest::Client,
    pub(crate) timeout: Duration,
}

impl RefreshClient {
    #[must_use]
    pub const fn new(client: reqwest::Client, timeout: Duration) -> Self {
        Self {
            http: client,
            timeout,
        }
    }
}

#[derive(Debug)]
pub struct CredentialExport {
    path: PathBuf,
    document: Redacted<String>,
}

impl CredentialExport {
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub fn expose_document(&self) -> &str {
        self.document.expose()
    }
}

#[derive(Debug)]
pub struct TokenRefusal {
    pub(crate) status: u16,
    pub(crate) retry_after: Option<Duration>,
    pub(crate) code: Option<String>,
    pub(crate) detail: RemoteText,
}

#[derive(Debug)]
pub enum Failure {
    Configuration(String),
    NotLoggedIn {
        path: PathBuf,
    },
    Read {
        path: PathBuf,
        source: io::Error,
    },
    Parse {
        path: PathBuf,
        category: serde_json::error::Category,
        line: usize,
        column: usize,
    },
    Serialize {
        path: PathBuf,
        source: serde_json::Error,
    },
    Lock {
        path: PathBuf,
        source: io::Error,
    },
    Write {
        path: PathBuf,
        source: io::Error,
    },
    Remove {
        path: PathBuf,
        source: io::Error,
    },
    Task(io::Error),
    Request(String),
    Protocol(String),
    Refused(TokenRefusal),
}

pub enum Report<'a, E> {
    SaveFailed {
        path: &'a Path,
        error: &'a E,
    },
    TaskFailed(&'a TaskOutcome),
    TemporaryOrphaned {
        path: &'a Path,
        source: &'a io::Error,
    },
    TemporarySwept {
        path: &'a Path,
    },
}

pub trait Subscription: Send + Sync + 'static {
    type Credentials: Clone + DeserializeOwned + Serialize + Send + Sync;
    type Endpoints: Clone + Send + Sync;
    type Error: Error + From<Failure> + Send + Sync;
    type Resolved;

    const REFRESH_MARGIN: Duration;

    fn production() -> Self::Endpoints;
    fn check(path: &Path, credentials: &Self::Credentials) -> Result<(), Self::Error>;
    fn access(credentials: &Self::Credentials) -> &Redacted<String>;
    fn expires_at(credentials: &Self::Credentials) -> u64;
    fn resolved(credentials: Self::Credentials, refresh: Option<RefreshOutcome>) -> Self::Resolved;
    fn refresh(
        client: &RefreshClient,
        endpoints: &Self::Endpoints,
        credentials: &Self::Credentials,
    ) -> impl Future<Output = Result<Self::Credentials, Self::Error>> + Send;
    fn refresh_span(forced: bool) -> tracing::Span;
    fn report(report: Report<'_, Self::Error>);
    fn sweep_temporaries(path: &Path, keep: Option<&Path>) -> Vec<TemporarySweep>;
}

pub struct CredentialFile<S: Subscription> {
    admission: Arc<Semaphore>,
    pub(crate) tasks: Mutex<JoinSet<()>>,
    path: PathBuf,
    credentials: Mutex<S::Credentials>,
    endpoints: S::Endpoints,
}

impl<S: Subscription> fmt::Debug for CredentialFile<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Debug on CredentialFile must render only the path field, since the struct also holds a
        // live access token and refresh token.
        formatter
            .debug_struct("CredentialFile")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl<S: Subscription> CredentialFile<S> {
    pub fn open(auth_path: &Path) -> Result<Self, S::Error> {
        Ok(Self::with_credentials(
            auth_path,
            S::production(),
            load::<S>(auth_path)?,
        ))
    }

    pub fn from_document(auth_path: &Path, bytes: &[u8]) -> Result<Self, S::Error> {
        Ok(Self::with_credentials(
            auth_path,
            S::production(),
            parse::<S>(auth_path, bytes)?,
        ))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_endpoints(auth_path: &Path, endpoints: S::Endpoints) -> Result<Self, S::Error> {
        Ok(Self::with_credentials(
            auth_path,
            endpoints,
            load::<S>(auth_path)?,
        ))
    }

    pub(crate) fn with_credentials(
        auth_path: &Path,
        endpoints: S::Endpoints,
        credentials: S::Credentials,
    ) -> Self {
        Self {
            admission: Arc::new(Semaphore::new(1)),
            tasks: Mutex::new(JoinSet::new()),
            path: auth_path.to_path_buf(),
            credentials: Mutex::new(credentials),
            endpoints,
        }
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn status(&self) -> Result<AuthStatus, S::Error> {
        signed_in::<S>(self.path.clone(), &self.snapshot())
    }

    pub async fn current(
        self: &Arc<Self>,
        client: &RefreshClient,
    ) -> Result<S::Resolved, S::Error> {
        self.refresh_if_needed(client, None).await
    }

    pub async fn force_refresh(
        self: &Arc<Self>,
        client: &RefreshClient,
        rejected: &Redacted<String>,
    ) -> Result<S::Resolved, S::Error> {
        self.refresh_if_needed(client, Some(rejected.clone())).await
    }

    pub async fn drain(&self) {
        let mut tasks = {
            let mut tasks = self.tasks.lock();
            self.admission.close();
            std::mem::take(&mut *tasks)
        };
        while let Some(result) = tasks.join_next().await {
            observe_refresh_task::<S>(result);
        }
    }

    pub(crate) fn snapshot(&self) -> S::Credentials {
        self.credentials.lock().clone()
    }

    fn install(&self, credentials: &S::Credentials) {
        let mut stored = self.credentials.lock();
        *stored = credentials.clone();
    }

    async fn refresh_if_needed(
        self: &Arc<Self>,
        client: &RefreshClient,
        rejected: Option<Redacted<String>>,
    ) -> Result<S::Resolved, S::Error> {
        let credentials = self.snapshot();
        if rejected.is_none() && !needs_refresh::<S>(&credentials)? {
            return Ok(S::resolved(credentials, None));
        }
        let permit =
            tokio::time::timeout(client.timeout, Arc::clone(&self.admission).acquire_owned())
                .await
                .map_err(|source| Failure::Task(io::Error::new(io::ErrorKind::TimedOut, source)))?
                .map_err(|source| Failure::Task(io::Error::other(source)))?;
        let permit = Arc::new(permit);
        let lock = tokio::time::timeout(client.timeout, self.acquire_lock(&permit))
            .await
            .map_err(|source| Failure::Task(io::Error::new(io::ErrorKind::TimedOut, source)))??;
        let (reply, wait) = oneshot::channel();
        {
            let mut tasks = self.tasks.lock();
            if self.admission.is_closed() {
                return Err(shut_down().into());
            }
            while let Some(result) = tasks.try_join_next() {
                observe_refresh_task::<S>(result);
            }
            let owner = Arc::clone(self);
            let client = client.clone();
            let span = tracing::Span::current();
            tasks.spawn(
                async move {
                    let _permit = permit;
                    let result = owner.refresh_locked(lock, client, rejected).await;
                    let _waiter_dropped = reply.send(result);
                }
                .instrument(span)
                .with_current_subscriber(),
            );
        }
        let (credentials, outcome) = wait
            .await
            .map_err(|source| Failure::Task(io::Error::other(source)))??;
        Ok(S::resolved(credentials, Some(outcome)))
    }

    async fn acquire_lock(
        &self,
        permit: &Arc<OwnedSemaphorePermit>,
    ) -> Result<PrivateFileLock, Failure> {
        loop {
            if self.admission.is_closed() {
                return Err(shut_down());
            }
            let path = self.path.clone();
            let permit = Arc::clone(permit);
            let attempt = offload(move || {
                let _permit = permit;
                PrivateFileLock::try_acquire(&path)
            })
            .await
            .map_err(offload_failure)?
            .map_err(|error| Failure::Lock {
                path: error.path,
                source: error.source,
            })?;
            if let Some(lock) = attempt {
                return Ok(lock);
            }
            tokio::time::sleep(LOCK_POLL).await;
        }
    }

    async fn refresh_locked(
        self: &Arc<Self>,
        lock: PrivateFileLock,
        client: RefreshClient,
        rejected: Option<Redacted<String>>,
    ) -> Result<(S::Credentials, RefreshOutcome), S::Error> {
        let span = S::refresh_span(rejected.is_some());
        let started = Instant::now();
        let result = async {
            let _lock = lock;
            let owner = Arc::clone(self);
            let (credentials, adopted) = offload(move || owner.adopt(rejected.as_ref()))
                .await
                .map_err(offload_failure)??;
            if adopted {
                return Ok((credentials, RefreshOutcome::Adopted));
            }
            let credentials = S::refresh(&client, &self.endpoints, &credentials).await?;
            let owner = Arc::clone(self);
            let trace = OffloadTrace::capture(Some(tracing::Span::current()));
            let rotated = offload(move || {
                trace.in_scope(|| {
                    let outcome = match save::<S>(&owner.path, &credentials) {
                        Ok(()) => RefreshOutcome::Rotated,
                        Err(error) => {
                            S::report(Report::SaveFailed {
                                path: &owner.path,
                                error: &error,
                            });
                            RefreshOutcome::RotatedUnsaved
                        }
                    };
                    owner.install(&credentials);
                    (credentials, outcome)
                })
            })
            .await
            .map_err(offload_failure)?;
            Ok(rotated)
        }
        .instrument(span.clone())
        .await;
        match &result {
            Ok((_, outcome)) => {
                span.record("outcome", outcome.label());
                span.record("duration_ms", elapsed_ms(started));
                span.record("credential.expires_at", S::expires_at(&self.snapshot()));
            }
            Err(_) => {
                span.record("outcome", "failed");
                span.record("otel.status_code", "error");
                span.record("duration_ms", elapsed_ms(started));
            }
        }
        result
    }

    fn adopt(
        &self,
        rejected: Option<&Redacted<String>>,
    ) -> Result<(S::Credentials, bool), S::Error> {
        let mut credentials = self.snapshot();
        let installed_replacement = rejected
            .is_some_and(|token| S::access(&credentials).expose() != token.expose())
            && !needs_refresh::<S>(&credentials)?;
        let adopted = !installed_replacement && adopt_stored::<S>(&self.path, &mut credentials);
        if let Some(rejected) = rejected
            && S::access(&credentials).expose() == rejected.expose()
            && let Ok(stored) = load::<S>(&self.path)
            && S::access(&stored).expose() != rejected.expose()
            && !needs_refresh::<S>(&stored)?
        {
            credentials = stored;
        }
        let replaced =
            rejected.is_none_or(|token| S::access(&credentials).expose() != token.expose());
        let adopted = (adopted || replaced) && !needs_refresh::<S>(&credentials)?;
        if adopted {
            self.install(&credentials);
        }
        Ok((credentials, adopted))
    }
}

fn shut_down() -> Failure {
    Failure::Task(io::Error::other("credential refresh owner shut down"))
}

pub(crate) fn offload_failure(source: dekopon_core::OffloadError) -> Failure {
    Failure::Task(io::Error::other(TaskOutcome::from(source)))
}

fn observe_refresh_task<S: Subscription>(result: Result<(), tokio::task::JoinError>) {
    if let Err(source) = result {
        S::report(Report::TaskFailed(&TaskOutcome::from_join_error(source)));
    }
}

pub(crate) fn needs_refresh<S: Subscription>(
    credentials: &S::Credentials,
) -> Result<bool, Failure> {
    let refresh_at = S::expires_at(credentials).saturating_sub(S::REFRESH_MARGIN.as_secs());
    Ok(unix_time()? >= refresh_at)
}

fn adopt_stored<S: Subscription>(path: &Path, credentials: &mut S::Credentials) -> bool {
    let Ok(stored) = load::<S>(path) else {
        return false;
    };
    if S::expires_at(&stored) <= S::expires_at(credentials) {
        return false;
    }
    *credentials = stored;
    true
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

pub(crate) fn signed_in<S: Subscription>(
    path: PathBuf,
    credentials: &S::Credentials,
) -> Result<AuthStatus, S::Error> {
    let expires_at = S::expires_at(credentials);
    Ok(AuthStatus {
        path,
        signed_in: true,
        expired: expires_at <= unix_time()?,
        expires_at: Some(expires_at),
    })
}

pub(crate) fn load<S: Subscription>(path: &Path) -> Result<S::Credentials, S::Error> {
    let bytes = fs::read(path).map_err(|source| {
        if source.kind() == io::ErrorKind::NotFound {
            Failure::NotLoggedIn {
                path: path.to_path_buf(),
            }
        } else {
            Failure::Read {
                path: path.to_path_buf(),
                source,
            }
        }
    })?;
    parse::<S>(path, &bytes)
}

pub(crate) fn parse<S: Subscription>(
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
    S::check(path, &credentials)?;
    Ok(credentials)
}

// A login publishes under the refresh lock, so a refresh in flight cannot overwrite the new grant.
pub(crate) fn publish<S: Subscription>(
    path: &Path,
    credentials: &S::Credentials,
) -> Result<(), S::Error> {
    create_parent(path)?;
    let _lock = PrivateFileLock::acquire(path).map_err(|error| Failure::Lock {
        path: error.path,
        source: error.source,
    })?;
    save::<S>(path, credentials)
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

pub(crate) fn save<S: Subscription>(
    path: &Path,
    credentials: &S::Credentials,
) -> Result<(), S::Error> {
    create_parent(path)?;
    let temporary = private_file::temporary_path(path);
    sweep_stale_temporaries::<S>(path, Some(&temporary));
    let mut bytes = serde_json::to_vec(credentials).map_err(|source| Failure::Serialize {
        path: temporary,
        source,
    })?;
    bytes.push(b'\n');
    private_file::replace_private_file(path, &bytes).map_err(|error| Failure::Write {
        path: error.path,
        source: error.source,
    })?;
    Ok(())
}

pub(crate) fn remove<S: Subscription>(path: &Path) -> Result<(), S::Error> {
    // Under the lock, so a refresh in flight cannot write the credential back after the removal.
    let _lock = match PrivateFileLock::acquire(path) {
        Ok(lock) => lock,
        Err(error) if error.source.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(Failure::Lock {
                path: error.path,
                source: error.source,
            }
            .into());
        }
    };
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
    for outcome in S::sweep_temporaries(path, keep) {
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

#[expect(
    clippy::map_err_ignore,
    reason = "SystemTimeError carries only how far the clock sits before the epoch, which is the \
              same fact the message already states; the operator's fix is to set the clock either \
              way"
)]
pub(crate) fn unix_time() -> Result<u64, Failure> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(|_| Failure::Configuration("system clock is before Unix epoch".to_owned()))
}
