use std::{
    error::Error,
    fmt,
    future::Future,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use dekopon_concurrency::{Backpressure, Mutex, OffloadTrace, Permit, Semaphore, offload};
use dekopon_core::{Redacted, RemoteText, TaskOutcome};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{sync::oneshot, task::JoinSet};
use tracing::{Instrument as _, instrument::WithSubscriber as _};

use crate::diagnostic::DiagnosticSecrets;

mod memory;
mod store;
#[cfg(test)]
pub(crate) mod tests;

pub use memory::{CredentialMemory, MemoryStatus};

use store::{FileStore, LockedFile};
pub(crate) use store::{Temporaries, document, export, load, publish, remove};
#[cfg(test)]
pub(crate) use store::{publish_within, save};

pub const LOGIN_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthStatus {
    pub path: PathBuf,
    pub signed_in: bool,
    pub expired: bool,
    pub expires_at: Option<u64>,
}

impl AuthStatus {
    pub(crate) fn signed_out(path: PathBuf) -> Self {
        Self {
            path,
            signed_in: false,
            expired: false,
            expires_at: None,
        }
    }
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

#[derive(Debug, thiserror::Error)]
pub enum RequestFailure {
    #[error("{0}")]
    NeverConnected(String),
    #[error("{0}")]
    Dropped(String),
}

impl RequestFailure {
    pub(crate) fn new(error: &reqwest::Error, secrets: DiagnosticSecrets<'_>) -> Self {
        let problem = secrets.sanitize(&error.to_string());
        if error.is_connect() {
            Self::NeverConnected(problem)
        } else {
            Self::Dropped(problem)
        }
    }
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
    Request(RequestFailure),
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
    type Credentials: Clone + PartialEq + DeserializeOwned + Serialize + Send + Sync;
    type Endpoints: Clone + Send + Sync;
    type Error: Error + From<Failure> + Send + Sync;
    type Resolved;

    const REFRESH_MARGIN: Duration;
    const TEMPORARIES: Temporaries;

    fn production() -> Self::Endpoints;
    fn check(
        location: impl fmt::Display,
        credentials: &Self::Credentials,
    ) -> Result<(), Self::Error>;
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
}

enum Login<C> {
    Document(C),
    Stored(C),
    Unsaved { stored: C, current: C },
    SignedOut,
}

impl<C> Login<C> {
    fn current(&self) -> Option<&C> {
        match self {
            Self::Document(current) | Self::Stored(current) | Self::Unsaved { current, .. } => {
                Some(current)
            }
            Self::SignedOut => None,
        }
    }
}

pub enum RefreshRequest<C> {
    Current(Option<C>),
    Forced(Redacted<String>),
}

impl<C> RefreshRequest<C> {
    fn rejected(&self) -> Option<&Redacted<String>> {
        match self {
            Self::Current(_) => None,
            Self::Forced(token) => Some(token),
        }
    }
}

pub enum Refresh<C> {
    Use(C, RefreshOutcome),
    Exchange(C),
}

#[derive(Clone, Copy)]
pub enum Contention {
    Wait,
    Refuse,
}

impl Contention {
    fn budget(self, timeout: Duration) -> Duration {
        match self {
            Self::Wait => timeout,
            Self::Refuse => Duration::ZERO,
        }
    }
}

type Selection<S, L> =
    Result<(L, Refresh<<S as Subscription>::Credentials>), <S as Subscription>::Error>;

pub trait LockedStore<S: Subscription>: Send + Sync + 'static {
    type Lock: Send + 'static;

    fn ready(&self) -> Option<S::Credentials>;
    fn contention(&self, rejected: Option<&Redacted<String>>) -> Result<Contention, S::Error>;
    fn recover(
        &self,
        rejected: Option<&Redacted<String>>,
        error: S::Error,
    ) -> Result<S::Credentials, S::Error>;
    fn acquire_lock(
        &self,
        permit: &Arc<Permit>,
        contention: Contention,
        timeout: Duration,
    ) -> impl Future<Output = Result<Self::Lock, Failure>> + Send;
    fn read(
        self: &Arc<Self>,
        lock: Self::Lock,
        request: RefreshRequest<S::Credentials>,
    ) -> impl Future<Output = Selection<S, Self::Lock>> + Send;
    fn write(
        self: &Arc<Self>,
        lock: Self::Lock,
        credentials: S::Credentials,
        timeout: Duration,
    ) -> impl Future<Output = Result<(S::Credentials, RefreshOutcome), S::Error>> + Send;
}

pub struct Credential<S: Subscription, B> {
    admission: Semaphore<Backpressure>,
    pub(crate) tasks: Mutex<JoinSet<()>>,
    store: B,
    endpoints: S::Endpoints,
}

pub struct File<C> {
    file: FileStore,
    login: Mutex<Login<C>>,
}

pub type CredentialFile<S> = Credential<S, File<<S as Subscription>::Credentials>>;

impl<S: Subscription> fmt::Debug for CredentialFile<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Debug on CredentialFile must render only the path field, since the struct also holds a
        // live access token and refresh token.
        formatter
            .debug_struct("CredentialFile")
            .field("path", &self.path())
            .finish_non_exhaustive()
    }
}

impl<S: Subscription> CredentialFile<S> {
    pub fn open(auth_path: &Path) -> Result<Self, S::Error> {
        Ok(Self::new(
            auth_path,
            S::production(),
            Login::Stored(load::<S>(auth_path)?),
        ))
    }

    pub fn from_document(auth_path: &Path, bytes: &[u8]) -> Result<Self, S::Error> {
        Self::from_document_with_endpoints(auth_path, bytes, S::production())
    }

    pub(crate) fn from_document_with_endpoints(
        auth_path: &Path,
        bytes: &[u8],
        endpoints: S::Endpoints,
    ) -> Result<Self, S::Error> {
        Ok(Self::new(
            auth_path,
            endpoints,
            Login::Document(store::parse::<S>(auth_path, bytes)?),
        ))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_endpoints(auth_path: &Path, endpoints: S::Endpoints) -> Result<Self, S::Error> {
        Ok(Self::new(
            auth_path,
            endpoints,
            Login::Stored(load::<S>(auth_path)?),
        ))
    }

    fn new(auth_path: &Path, endpoints: S::Endpoints, login: Login<S::Credentials>) -> Self {
        Self::with_store(
            File {
                file: FileStore::new(auth_path),
                login: Mutex::new("credentials.login", login),
            },
            endpoints,
        )
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        self.store.file.path()
    }

    pub fn status(&self) -> Result<AuthStatus, S::Error> {
        match self.store.login.lock().current() {
            Some(credentials) => signed_in::<S>(self.path().to_path_buf(), credentials),
            None => Ok(AuthStatus::signed_out(self.path().to_path_buf())),
        }
    }

    pub async fn drain(&self) {
        self.join_tasks().await;
    }

    pub(crate) fn snapshot(&self) -> Option<S::Credentials> {
        self.store.login.lock().current().cloned()
    }

    pub(crate) fn signed_out(&self) -> Failure {
        Failure::NotLoggedIn {
            path: self.path().to_path_buf(),
        }
    }

    fn select(
        &self,
        stored: Option<S::Credentials>,
        rejected: Option<&Redacted<String>>,
    ) -> Result<Refresh<S::Credentials>, S::Error> {
        let mut login = self.store.login.lock();
        let changed = match (&*login, stored) {
            (Login::Document(_), None) => false,
            (Login::Stored(_) | Login::Unsaved { .. } | Login::SignedOut, None) => {
                *login = Login::SignedOut;
                return Err(self.signed_out().into());
            }
            (Login::Document(document), Some(read)) => {
                let changed = *document != read;
                *login = Login::Stored(read);
                changed
            }
            (Login::Stored(stored) | Login::Unsaved { stored, .. }, Some(read))
                if *stored == read =>
            {
                false
            }
            (Login::Stored(_) | Login::Unsaved { .. } | Login::SignedOut, Some(read)) => {
                *login = Login::Stored(read);
                true
            }
        };
        let current = login.current().ok_or_else(|| self.signed_out())?;
        if (changed || rejected != Some(S::access(current))) && !needs_refresh::<S>(current)? {
            Ok(Refresh::Use(current.clone(), RefreshOutcome::Adopted))
        } else {
            Ok(Refresh::Exchange(current.clone()))
        }
    }

    fn read_after_retry(&self, store: &LockedFile) -> Result<Option<S::Credentials>, S::Error> {
        let read = store.read::<S>()?;
        let unsaved = match &*self.store.login.lock() {
            Login::Unsaved { stored, current } if read.as_ref() == Some(stored) => current.clone(),
            Login::Unsaved { .. } | Login::Document(_) | Login::Stored(_) | Login::SignedOut => {
                return Ok(read);
            }
        };
        match self.save(store, &unsaved) {
            RefreshOutcome::Rotated => Ok(Some(unsaved)),
            RefreshOutcome::RotatedUnsaved | RefreshOutcome::Adopted => {
                // A save whose directory sync failed has still replaced the file, and a renewal
                // measured against the old one would later be dropped as someone else's sign-in.
                let published = store.read::<S>()?;
                if published.as_ref() == Some(&unsaved) {
                    *self.store.login.lock() = Login::Stored(unsaved);
                }
                Ok(published)
            }
        }
    }

    fn usable(
        &self,
        rejected: Option<&Redacted<String>>,
    ) -> Result<Option<S::Credentials>, S::Error> {
        match self.snapshot() {
            Some(current)
                if rejected != Some(S::access(&current)) && !needs_refresh::<S>(&current)? =>
            {
                Ok(Some(current))
            }
            Some(_) | None => Ok(None),
        }
    }

    fn save(&self, store: &LockedFile, credentials: &S::Credentials) -> RefreshOutcome {
        match store.write::<S>(credentials) {
            Ok(()) => {
                *self.store.login.lock() = Login::Stored(credentials.clone());
                RefreshOutcome::Rotated
            }
            Err(error) => {
                S::report(Report::SaveFailed {
                    path: self.path(),
                    error: &error,
                });
                self.retain_unsaved(credentials);
                RefreshOutcome::RotatedUnsaved
            }
        }
    }

    fn retain_unsaved(&self, credentials: &S::Credentials) {
        let mut login = self.store.login.lock();
        match &mut *login {
            Login::Stored(stored) => {
                *login = Login::Unsaved {
                    stored: stored.clone(),
                    current: credentials.clone(),
                };
            }
            Login::Unsaved { current, .. } | Login::Document(current) => {
                *current = credentials.clone()
            }
            Login::SignedOut => {}
        }
    }
}

impl<S: Subscription> LockedStore<S> for CredentialFile<S> {
    type Lock = LockedFile;

    fn ready(&self) -> Option<S::Credentials> {
        match &*self.store.login.lock() {
            Login::Document(current) | Login::Stored(current) => Some(current.clone()),
            Login::Unsaved { .. } | Login::SignedOut => None,
        }
    }

    // A turn's deadline can equal the refresh timeout, so waiting here would end a turn whose
    // token is already in memory.
    fn contention(&self, rejected: Option<&Redacted<String>>) -> Result<Contention, S::Error> {
        Ok(match self.usable(rejected)? {
            Some(_) => Contention::Refuse,
            None => Contention::Wait,
        })
    }

    fn recover(
        &self,
        rejected: Option<&Redacted<String>>,
        error: S::Error,
    ) -> Result<S::Credentials, S::Error> {
        match self.usable(rejected)? {
            Some(current) => {
                dekopon_core::warn_event!(
                    event: "credential_read_failed",
                    class: "read",
                    error: &error,
                    path = %self.path().display()
                );
                Ok(current)
            }
            None => Err(error),
        }
    }

    async fn acquire_lock(
        &self,
        permit: &Arc<Permit>,
        contention: Contention,
        timeout: Duration,
    ) -> Result<LockedFile, Failure> {
        let file = self.store.file.clone();
        tokio::select! {
            result = file.acquire(Arc::clone(permit), contention, timeout) => result,
            () = self.admission.closed() => Err(shut_down()),
        }
    }

    async fn read(
        self: &Arc<Self>,
        store: LockedFile,
        request: RefreshRequest<S::Credentials>,
    ) -> Selection<S, LockedFile> {
        let owner = Arc::clone(self);
        let trace = OffloadTrace::capture(Some(tracing::Span::current()));
        let (store, refresh) = offload(move || {
            trace.in_scope(|| {
                let refresh = owner
                    .read_after_retry(&store)
                    .and_then(|stored| owner.select(stored, request.rejected()));
                (store, refresh)
            })
        })
        .await
        .map_err(offload_failure)?;
        Ok((store, refresh?))
    }

    async fn write(
        self: &Arc<Self>,
        store: LockedFile,
        credentials: S::Credentials,
        _timeout: Duration,
    ) -> Result<(S::Credentials, RefreshOutcome), S::Error> {
        let owner = Arc::clone(self);
        let trace = OffloadTrace::capture(Some(tracing::Span::current()));
        let rotated = offload(move || {
            trace.in_scope(|| {
                let outcome = owner.save(&store, &credentials);
                (credentials, outcome)
            })
        })
        .await
        .map_err(offload_failure)?;
        Ok(rotated)
    }
}

impl<S: Subscription, B> Credential<S, B>
where
    Self: LockedStore<S>,
{
    fn with_store(store: B, endpoints: S::Endpoints) -> Self {
        Self {
            admission: Semaphore::backpressure("credential.refresh", 1),
            tasks: Mutex::new("credentials.tasks", JoinSet::new()),
            store,
            endpoints,
        }
    }

    pub async fn current(
        self: &Arc<Self>,
        client: &RefreshClient,
    ) -> Result<S::Resolved, S::Error> {
        match self.ready() {
            Some(credentials) if !needs_refresh::<S>(&credentials)? => {
                Ok(S::resolved(credentials, None))
            }
            observed => {
                self.refresh(client, RefreshRequest::Current(observed))
                    .await
            }
        }
    }

    pub async fn force_refresh(
        self: &Arc<Self>,
        client: &RefreshClient,
        rejected: &Redacted<String>,
    ) -> Result<S::Resolved, S::Error> {
        self.refresh(client, RefreshRequest::Forced(rejected.clone()))
            .await
    }

    async fn join_tasks(&self) {
        let mut tasks = {
            let mut tasks = self.tasks.lock();
            self.admission.close();
            std::mem::take(&mut *tasks)
        };
        while let Some(result) = tasks.join_next().await {
            observe_refresh_task::<S>(result);
        }
    }

    async fn refresh(
        self: &Arc<Self>,
        client: &RefreshClient,
        request: RefreshRequest<S::Credentials>,
    ) -> Result<S::Resolved, S::Error> {
        let rejected = request.rejected().cloned();
        let contention = self.contention(rejected.as_ref())?;
        let (credentials, outcome) = match self.locked(client, contention, request).await {
            Ok(refreshed) => refreshed,
            Err(error) => (
                self.recover(rejected.as_ref(), error)?,
                RefreshOutcome::Adopted,
            ),
        };
        Ok(S::resolved(credentials, Some(outcome)))
    }

    async fn locked(
        self: &Arc<Self>,
        client: &RefreshClient,
        contention: Contention,
        request: RefreshRequest<S::Credentials>,
    ) -> Result<(S::Credentials, RefreshOutcome), S::Error> {
        let admission = contention.budget(client.timeout);
        let permit = tokio::time::timeout(admission, self.admission.acquire())
            .await
            .map_err(|source| Failure::Task(io::Error::new(io::ErrorKind::TimedOut, source)))?
            .map_err(|source| Failure::Task(io::Error::other(source)))?;
        let permit = Arc::new(permit);
        let lock = self
            .acquire_lock(&permit, contention, client.timeout)
            .await?;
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
                    let result = owner.refresh_locked(lock, client, request).await;
                    // Released before the reply, or the caller's next use could find it busy.
                    drop(permit);
                    let _waiter_dropped = reply.send(result);
                }
                .instrument(span)
                .with_current_subscriber(),
            );
        }
        dekopon_concurrency::wait("credential.refresh_reply", wait)
            .await
            .map_err(|source| Failure::Task(io::Error::other(source)))?
    }

    async fn refresh_locked(
        self: &Arc<Self>,
        store: <Self as LockedStore<S>>::Lock,
        client: RefreshClient,
        request: RefreshRequest<S::Credentials>,
    ) -> Result<(S::Credentials, RefreshOutcome), S::Error> {
        let span = S::refresh_span(request.rejected().is_some());
        let started = Instant::now();
        let result = async {
            let (store, refresh) = self.read(store, request).await?;
            let credentials = match refresh {
                Refresh::Use(credentials, outcome) => return Ok((credentials, outcome)),
                Refresh::Exchange(credentials) => credentials,
            };
            let credentials = S::refresh(&client, &self.endpoints, &credentials).await?;
            self.write(store, credentials, client.timeout).await
        }
        .instrument(span.clone())
        .await;
        match &result {
            Ok((credentials, outcome)) => {
                span.record("outcome", outcome.label());
                span.record("duration_ms", elapsed_ms(started));
                span.record("credential.expires_at", S::expires_at(credentials));
            }
            Err(_) => {
                span.record("outcome", "failed");
                span.record("otel.status_code", "error");
                span.record("duration_ms", elapsed_ms(started));
            }
        }
        result
    }
}

fn shut_down() -> Failure {
    Failure::Task(io::Error::other("credential refresh owner shut down"))
}

pub(crate) fn offload_failure(source: dekopon_concurrency::OffloadError) -> Failure {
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
