use std::{fmt, sync::Arc};

use dekopon_concurrency::{AsyncRwLock, AsyncRwLockReadGuard, Backpressure};
use tokio::sync::watch;

use crate::ClientError;

pub enum SendDecision {
    Admit,
    Pending(watch::Receiver<()>),
    Ended,
}

#[derive(Clone)]
pub struct SendGate {
    writes: Arc<AsyncRwLock<(), Backpressure>>,
    decision: Arc<dyn Fn() -> SendDecision + Send + Sync>,
}

impl SendGate {
    pub fn new(
        writes: Arc<AsyncRwLock<(), Backpressure>>,
        decision: impl Fn() -> SendDecision + Send + Sync + 'static,
    ) -> Self {
        Self {
            writes,
            decision: Arc::new(decision),
        }
    }

    pub(super) async fn acquire(&self) -> Result<AsyncRwLockReadGuard<'_, ()>, ClientError> {
        loop {
            let permit = self.writes.read().await;
            let mut pending = match (self.decision)() {
                SendDecision::Admit => return Ok(permit),
                SendDecision::Ended => return Err(ClientError::AdmissionEnded),
                SendDecision::Pending(pending) => pending,
            };
            drop(permit);
            let _decision = dekopon_concurrency::wait("room.send_pending", pending.changed()).await;
        }
    }
}

impl fmt::Debug for SendGate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("SendGate").finish_non_exhaustive()
    }
}
