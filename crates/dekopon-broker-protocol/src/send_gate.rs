use std::{fmt, sync::Arc};

use tokio::sync::{RwLock, RwLockReadGuard, watch};

use crate::ClientError;

pub enum SendDecision {
    Admit,
    Pending(watch::Receiver<()>),
    Ended,
}

#[derive(Clone)]
pub struct SendGate {
    writes: Arc<RwLock<()>>,
    decision: Arc<dyn Fn() -> SendDecision + Send + Sync>,
}

impl SendGate {
    pub fn new(
        writes: Arc<RwLock<()>>,
        decision: impl Fn() -> SendDecision + Send + Sync + 'static,
    ) -> Self {
        Self {
            writes,
            decision: Arc::new(decision),
        }
    }

    pub(super) async fn acquire(&self) -> Result<RwLockReadGuard<'_, ()>, ClientError> {
        loop {
            let permit = self.writes.read().await;
            let mut pending = match (self.decision)() {
                SendDecision::Admit => return Ok(permit),
                SendDecision::Ended => return Err(ClientError::AdmissionEnded),
                SendDecision::Pending(pending) => pending,
            };
            drop(permit);
            let _decision = dekopon_sync::wait("room.send_pending", pending.changed()).await;
        }
    }
}

impl fmt::Debug for SendGate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("SendGate").finish_non_exhaustive()
    }
}
