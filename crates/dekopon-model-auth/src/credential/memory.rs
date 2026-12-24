use std::{fmt, future::Future, io, sync::Arc, time::Duration};

use dekopon_concurrency::{Mutex, Permit};
use dekopon_core::Redacted;
use futures_util::future::BoxFuture;

use super::{
    Contention, Credential, Failure, LockedStore, Refresh, RefreshOutcome, RefreshRequest,
    Selection, Subscription, document, needs_refresh, unix_time,
};

type Persist =
    dyn Fn(Redacted<Vec<u8>>) -> BoxFuture<'static, Result<(), io::ErrorKind>> + Send + Sync;

enum Login<C> {
    Saved(C),
    Pending { current: C, timeout: Duration },
}

impl<C> Login<C> {
    fn current(&self) -> &C {
        match self {
            Self::Saved(current) | Self::Pending { current, .. } => current,
        }
    }
}

pub struct Memory<C> {
    login: Mutex<Login<C>>,
    persist: Box<Persist>,
}

pub type CredentialMemory<S> = Credential<S, Memory<<S as Subscription>::Credentials>>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryStatus {
    pub signed_in: bool,
    pub expired: bool,
    pub expires_at: Option<u64>,
}

impl<S: Subscription> fmt::Debug for CredentialMemory<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialMemory")
            .finish_non_exhaustive()
    }
}

impl<S: Subscription> CredentialMemory<S> {
    pub fn from_document<F>(
        bytes: &[u8],
        persist: impl Fn(Redacted<Vec<u8>>) -> F + Send + Sync + 'static,
    ) -> Result<Self, S::Error>
    where
        F: Future<Output = Result<(), io::ErrorKind>> + Send + 'static,
    {
        let credentials = serde_json::from_slice(bytes).map_err(|error| {
            Failure::Configuration(format!(
                "invalid credential document ({:?}) at line {}, column {}",
                error.classify(),
                error.line(),
                error.column()
            ))
        })?;
        S::check("in-memory document", &credentials)?;
        Ok(Self::with_store(
            Memory {
                login: Mutex::new("credentials.memory", Login::Saved(credentials)),
                persist: Box::new(move |document| Box::pin(persist(document))),
            },
            S::production(),
        ))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_endpoints<F>(
        bytes: &[u8],
        persist: impl Fn(Redacted<Vec<u8>>) -> F + Send + Sync + 'static,
        endpoints: S::Endpoints,
    ) -> Result<Self, S::Error>
    where
        F: Future<Output = Result<(), io::ErrorKind>> + Send + 'static,
    {
        let mut credential = Self::from_document(bytes, persist)?;
        credential.endpoints = endpoints;
        Ok(credential)
    }

    pub fn status(&self) -> Result<MemoryStatus, S::Error> {
        let expires_at = S::expires_at(self.store.login.lock().current());
        Ok(MemoryStatus {
            signed_in: true,
            expired: expires_at <= unix_time()?,
            expires_at: Some(expires_at),
        })
    }

    pub async fn drain(&self) {
        let Ok(_permit) = self.admission.acquire().await else {
            return;
        };
        match self.retry_pending().await {
            RefreshOutcome::RotatedUnsaved => {}
            RefreshOutcome::Adopted | RefreshOutcome::Rotated => self.join_tasks().await,
        }
    }

    async fn retry_pending(&self) -> RefreshOutcome {
        let (current, timeout) = match &*self.store.login.lock() {
            Login::Saved(_) => return RefreshOutcome::Adopted,
            Login::Pending { current, timeout } => (current.clone(), *timeout),
        };
        let bytes = match document(&current) {
            Ok(bytes) => bytes,
            Err(error) => {
                dekopon_core::error_event!(
                    event: "credential_document_serialization_failed",
                    class: "serialize",
                    error: &S::Error::from(error)
                );
                return RefreshOutcome::RotatedUnsaved;
            }
        };
        let saved = tokio::time::timeout(timeout, (self.store.persist)(bytes))
            .await
            .unwrap_or(Err(io::ErrorKind::TimedOut));
        match saved {
            Ok(()) => {
                *self.store.login.lock() = Login::Saved(current);
                RefreshOutcome::Rotated
            }
            Err(kind) => {
                dekopon_core::error_event!(
                    event: "credential_persist_failed",
                    class: kind,
                    error: &io::Error::from(kind)
                );
                RefreshOutcome::RotatedUnsaved
            }
        }
    }
}

impl<S: Subscription> LockedStore<S> for CredentialMemory<S> {
    type Lock = ();

    fn ready(&self) -> Option<S::Credentials> {
        match &*self.store.login.lock() {
            Login::Saved(current) => Some(current.clone()),
            Login::Pending { .. } => None,
        }
    }

    fn contention(&self, _rejected: Option<&Redacted<String>>) -> Result<Contention, S::Error> {
        Ok(Contention::Wait)
    }

    fn recover(
        &self,
        _rejected: Option<&Redacted<String>>,
        error: S::Error,
    ) -> Result<S::Credentials, S::Error> {
        Err(error)
    }

    async fn acquire_lock(
        &self,
        _permit: &Arc<Permit>,
        _contention: Contention,
        _timeout: Duration,
    ) -> Result<(), Failure> {
        Ok(())
    }

    async fn read(
        self: &Arc<Self>,
        (): (),
        request: RefreshRequest<S::Credentials>,
    ) -> Selection<S, ()> {
        let outcome = self.retry_pending().await;
        let current = self.store.login.lock().current().clone();
        let exchange = match request {
            RefreshRequest::Current(observed) if observed.as_ref() != Some(&current) => {
                S::expires_at(&current) <= unix_time()?
            }
            RefreshRequest::Current(_) => needs_refresh::<S>(&current)?,
            RefreshRequest::Forced(rejected) => {
                &rejected == S::access(&current) || needs_refresh::<S>(&current)?
            }
        };
        let refresh = if exchange {
            Refresh::Exchange(current)
        } else {
            Refresh::Use(current, outcome)
        };
        Ok(((), refresh))
    }

    async fn write(
        self: &Arc<Self>,
        (): (),
        credentials: S::Credentials,
        timeout: Duration,
    ) -> Result<(S::Credentials, RefreshOutcome), S::Error> {
        *self.store.login.lock() = Login::Pending {
            current: credentials.clone(),
            timeout,
        };
        Ok((credentials, self.retry_pending().await))
    }
}
