use std::sync::Arc;

use dekopon_concurrency::Mutex;

use crate::{StorageHostError, StorageLimit, StorageLimits};

#[derive(Debug)]
pub(crate) struct QuotaLedger {
    max_root_bytes: u64,
    max_namespace_bytes: u64,
    max_open_handles: u64,
    state: Mutex<LedgerState>,
}

#[derive(Debug)]
struct LedgerState {
    root_used: u64,
    open_handles: u64,
}

impl QuotaLedger {
    pub(crate) fn new(limits: &StorageLimits, root_used: u64) -> Arc<Self> {
        Arc::new(Self {
            max_root_bytes: limits.max_root_bytes,
            max_namespace_bytes: limits.max_namespace_bytes,
            max_open_handles: limits.max_open_handles,
            state: Mutex::new(
                "storage.ledger",
                LedgerState {
                    root_used,
                    open_handles: 0,
                },
            ),
        })
    }

    // The store must never pass `maxRootBytes`, because one above it can't be opened again. So the
    // growth is added in the same critical section that checks it, before the disk changes.
    pub(crate) fn grow(&self, namespace_after: u64, growth: u64) -> Result<(), StorageHostError> {
        let mut state = self.state.lock();
        let root_after = state
            .root_used
            .checked_add(growth)
            .ok_or(StorageHostError::Arithmetic)?;
        if namespace_after > self.max_namespace_bytes {
            return Err(StorageHostError::Limit(StorageLimit::NamespaceBytes(
                self.max_namespace_bytes,
            )));
        }
        if root_after > self.max_root_bytes {
            return Err(StorageHostError::Limit(StorageLimit::RootBytes));
        }
        state.root_used = root_after;
        Ok(())
    }

    pub(crate) fn settle(&self, counted: u64, measured: u64) -> Result<(), StorageHostError> {
        let mut state = self.state.lock();
        state.root_used = state
            .root_used
            .checked_add(measured)
            .and_then(|total| total.checked_sub(counted))
            .ok_or(StorageHostError::Arithmetic)?;
        Ok(())
    }

    pub(crate) fn acquire_handle(&self) -> Result<(), StorageHostError> {
        let mut state = self.state.lock();
        if state.open_handles >= self.max_open_handles {
            return Err(StorageHostError::Limit(StorageLimit::OpenFiles));
        }
        state.open_handles += 1;
        Ok(())
    }

    pub(crate) fn release_handle(&self) {
        let mut state = self.state.lock();
        state.open_handles = state.open_handles.saturating_sub(1);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::QuotaLedger;
    use crate::StorageLimits;

    #[test]
    fn racing_growths_never_pass_the_root_cap_together() {
        let ledger = QuotaLedger::new(
            &StorageLimits {
                max_root_bytes: 1,
                ..StorageLimits::default()
            },
            0,
        );
        let held = AtomicU64::new(0);
        let most = AtomicU64::new(0);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..50_000 {
                        if ledger.grow(0, 1).is_ok() {
                            most.fetch_max(
                                held.fetch_add(1, Ordering::SeqCst) + 1,
                                Ordering::SeqCst,
                            );
                            held.fetch_sub(1, Ordering::SeqCst);
                            ledger.settle(1, 0).expect("the growth was counted");
                        }
                    }
                });
            }
        });
        assert_eq!(most.into_inner(), 1);
        ledger.grow(0, 1).expect("every growth was given back");
    }
}
