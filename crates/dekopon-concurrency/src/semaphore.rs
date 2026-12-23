use std::{future::poll_fn, marker::PhantomData, pin::pin, sync::Arc, time::Duration};

use tokio::sync::{Notify, OwnedSemaphorePermit};

use crate::{
    Backpressure, Kind, Refuse, Refused,
    record::{Hold, Primitive, Take, async_now, recording},
};

#[derive(Debug, thiserror::Error)]
#[error("{name} (Semaphore) is closed")]
pub struct Closed {
    name: &'static str,
}

#[derive(Debug, thiserror::Error)]
pub enum TryAcquireError {
    #[error(transparent)]
    Refused(Refused),
    #[error(transparent)]
    Closed(Closed),
}

/// ```compile_fail,E0599
/// drop(dekopon_concurrency::Semaphore::refusing("example", 1).acquire());
/// ```
/// ```compile_fail,E0599
/// drop(dekopon_concurrency::Semaphore::backpressure("example", 1).try_acquire());
/// ```
#[derive(Debug)]
pub struct Semaphore<P> {
    name: &'static str,
    #[expect(
        clippy::disallowed_types,
        reason = "backing semaphore for the named one"
    )]
    raw: Arc<tokio::sync::Semaphore>,
    #[expect(
        clippy::disallowed_types,
        reason = "semaphore accounting must not trace itself"
    )]
    ledger: parking_lot::Mutex<Ledger>,
    closing: Notify,
    policy: PhantomData<P>,
}

#[derive(Debug)]
struct Ledger {
    capacity: usize,
    owed: usize,
}

#[must_use]
#[derive(Debug)]
pub struct Permit {
    // Fields drop in order: return the units before recording the hold.
    raw: OwnedSemaphorePermit,
    // Boxed because a permit is carried inside turns, jobs and threads.
    hold: Option<Box<Hold>>,
}

impl Permit {
    pub fn split(&mut self, units: usize) -> Option<Self> {
        Some(Self {
            raw: self.raw.split(units)?,
            hold: self.hold.as_ref().map(|hold| Box::new(hold.split())),
        })
    }

    #[track_caller]
    pub fn merge(&mut self, other: Self) {
        self.raw.merge(other.raw);
    }

    pub fn forget(self) {
        self.raw.forget();
    }
}

impl<P> Semaphore<P> {
    #[expect(
        clippy::disallowed_types,
        reason = "construct the named semaphore's backing semaphore and its accounting"
    )]
    fn new(name: &'static str, capacity: usize) -> Self {
        Self {
            name,
            raw: Arc::new(tokio::sync::Semaphore::new(capacity)),
            ledger: parking_lot::Mutex::new(Ledger { capacity, owed: 0 }),
            closing: Notify::new(),
            policy: PhantomData,
        }
    }

    #[track_caller]
    fn take(&self) -> Take {
        Primitive {
            name: self.name,
            kind: Kind::Semaphore,
            hold_threshold: None,
        }
        .take(async_now)
    }

    fn occupancy(&self) -> (usize, usize) {
        let ledger = self.ledger.lock();
        let lendable = ledger.capacity + ledger.owed;
        let used = lendable.saturating_sub(self.raw.available_permits());
        (ledger.capacity, used)
    }

    async fn wait_for(&self, take: Take, units: u32) -> Result<Permit, Closed> {
        // Charge the poll before Tokio can yield for budget, so only a full semaphore is contended.
        let mut future = pin!(tokio::task::unconstrained(
            Arc::clone(&self.raw).acquire_many_owned(units)
        ));
        let mut timer = pin!(None);
        let mut wait = None;
        let acquired = tokio::task::coop::cooperative(poll_fn(|cx| {
            let result = future.as_mut().poll(cx);
            if result.is_pending() && recording() {
                wait.get_or_insert_with(|| take.wait(Some(self.occupancy()), async_now()))
                    .poll_timer(timer.as_mut(), cx);
            }
            result
        }))
        .await;
        match acquired {
            Ok(raw) => Ok(Permit {
                raw,
                hold: recording().then(|| Box::new(take.acquired(wait, async_now()))),
            }),
            Err(_closed) => {
                if let Some(wait) = wait {
                    wait.closed();
                }
                Err(Closed { name: self.name })
            }
        }
    }

    pub fn close(&self) {
        self.raw.close();
        self.closing.notify_waiters();
    }

    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.raw.is_closed()
    }

    #[cfg(any(test, feature = "test-support"))]
    #[track_caller]
    pub fn acquire_many(&self, units: u32) -> impl Future<Output = Result<Permit, Closed>> {
        self.wait_for(self.take(), units)
    }
}

impl Semaphore<Backpressure> {
    #[must_use]
    pub fn backpressure(name: &'static str, capacity: usize) -> Self {
        Self::new(name, capacity)
    }

    #[track_caller]
    pub fn acquire(&self) -> impl Future<Output = Result<Permit, Closed>> {
        self.wait_for(self.take(), 1)
    }

    pub async fn closed(&self) {
        // Registered before the check, so a close between the two still wakes this.
        let closing = self.closing.notified();
        if !self.is_closed() {
            closing.await;
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[must_use]
    pub fn available_permits(&self) -> usize {
        self.raw.available_permits()
    }
}

impl Semaphore<Refuse> {
    #[expect(
        clippy::disallowed_types,
        reason = "the named semaphore keeps Tokio's bound"
    )]
    pub const MAX_PERMITS: usize = tokio::sync::Semaphore::MAX_PERMITS;

    #[must_use]
    pub fn refusing(name: &'static str, capacity: usize) -> Self {
        Self::new(name, capacity)
    }

    #[track_caller]
    pub fn try_acquire(&self) -> Result<Permit, TryAcquireError> {
        self.try_acquire_many(1)
    }

    #[track_caller]
    pub fn try_acquire_many(&self, units: u32) -> Result<Permit, TryAcquireError> {
        let take = self.take();
        let lent = {
            let mut ledger = self.ledger.lock();
            ledger.owed -= self.raw.forget_permits(ledger.owed);
            if ledger.owed == 0 {
                Arc::clone(&self.raw).try_acquire_many_owned(units)
            } else {
                Err(tokio::sync::TryAcquireError::NoPermits)
            }
        };
        match lent {
            Ok(raw) => Ok(Permit {
                raw,
                hold: take.hold(None).map(Box::new),
            }),
            Err(tokio::sync::TryAcquireError::NoPermits) => {
                take.refused();
                let (capacity, depth) = self.occupancy();
                Err(TryAcquireError::Refused(Refused {
                    key: (),
                    name: self.name,
                    kind: Kind::Semaphore,
                    capacity,
                    depth,
                    waited: Duration::ZERO,
                }))
            }
            Err(tokio::sync::TryAcquireError::Closed) => {
                Err(TryAcquireError::Closed(Closed { name: self.name }))
            }
        }
    }

    pub fn resize(&self, capacity: usize) {
        let mut ledger = self.ledger.lock();
        if let Some(raise) = capacity.checked_sub(ledger.capacity) {
            let repaid = raise.min(ledger.owed);
            ledger.owed -= repaid;
            self.raw.add_permits(raise - repaid);
        } else {
            let lower = ledger.capacity - capacity;
            ledger.owed += lower - self.raw.forget_permits(lower);
        }
        ledger.capacity = capacity;
    }

    #[must_use]
    pub fn capacity(&self) -> usize {
        self.ledger.lock().capacity
    }

    #[must_use]
    pub fn available_permits(&self) -> usize {
        let ledger = self.ledger.lock();
        self.raw.available_permits().saturating_sub(ledger.owed)
    }
}
