use dekopon_concurrency::{Mutex, Permit, Refuse, Semaphore};
use std::{collections::BTreeMap, sync::Arc};

use crate::{StorageHostError, StorageLimits, layout::Usage};

#[derive(Debug)]
pub(crate) struct QuotaLedger {
    limits: StorageLimits,
    invocations: Semaphore<Refuse>,
    state: Mutex<LedgerState>,
}

#[derive(Debug, Default)]
struct LedgerState {
    root_used: u64,
    root_entries: u64,
    namespace_used: BTreeMap<String, u64>,
    namespace_entries: BTreeMap<String, u64>,
    namespace_slots: std::collections::BTreeSet<String>,
    pending_namespace_slots: std::collections::BTreeSet<String>,
    root_reserved: u64,
    root_entries_reserved: u64,
    namespace_reserved: BTreeMap<String, u64>,
    open_handles: u64,
}

impl QuotaLedger {
    pub(crate) fn new(limits: StorageLimits, usage: Usage) -> Arc<Self> {
        let max_invocations = usize::try_from(limits.max_active_invocations)
            .map_or(Semaphore::MAX_PERMITS, |maximum| {
                maximum.min(Semaphore::MAX_PERMITS)
            });
        Arc::new(Self {
            limits,
            invocations: Semaphore::refusing("storage.invocations", max_invocations),
            state: Mutex::new(
                "storage.ledger",
                LedgerState {
                    root_used: usage.bytes,
                    root_entries: usage.entries,
                    ..LedgerState::default()
                },
            ),
        })
    }

    pub(crate) fn reserve_root(
        self: &Arc<Self>,
        bytes: u64,
        entries: u64,
    ) -> Result<RootReservation, StorageHostError> {
        let mut state = self.state.lock();
        let total_bytes = state
            .root_used
            .checked_add(state.root_reserved)
            .and_then(|value| value.checked_add(bytes))
            .ok_or(StorageHostError::Arithmetic)?;
        let total_entries = state
            .root_entries
            .checked_add(state.root_entries_reserved)
            .and_then(|value| value.checked_add(entries))
            .ok_or(StorageHostError::Arithmetic)?;
        if total_bytes > self.limits.max_root_bytes
            || total_entries > self.limits.startup_max_entries
        {
            return Err(StorageHostError::QuotaExceeded);
        }
        state.root_reserved = state
            .root_reserved
            .checked_add(bytes)
            .ok_or(StorageHostError::Arithmetic)?;
        state.root_entries_reserved = state
            .root_entries_reserved
            .checked_add(entries)
            .ok_or(StorageHostError::Arithmetic)?;
        Ok(RootReservation {
            ledger: Arc::clone(self),
            bytes,
            entries,
            finalized: false,
        })
    }

    pub(crate) fn observe_namespaces(&self, observed: impl IntoIterator<Item = String>) {
        let mut state = self.state.lock();
        state.namespace_slots.extend(observed);
    }

    pub(crate) fn reserve_namespace(
        self: &Arc<Self>,
        namespace: String,
        observed: std::collections::BTreeSet<String>,
    ) -> Result<NamespaceReservation, StorageHostError> {
        let mut state = self.state.lock();
        // Observations can race another namespace's creation; unioning stays conservative, while
        // replacing the set with a stale snapshot could admit the root above maxNamespaces.
        state.namespace_slots.extend(observed);
        if state.namespace_slots.contains(&namespace)
            || state.pending_namespace_slots.contains(&namespace)
        {
            return Ok(NamespaceReservation {
                ledger: Arc::clone(self),
                namespace,
                newly_reserved: false,
                finalized: true,
            });
        }
        let count = state
            .namespace_slots
            .union(&state.pending_namespace_slots)
            .count() as u64;
        if count >= self.limits.max_namespaces {
            drop(state);
            dekopon_core::warn_event!(
                event: "storage_namespace_slot_refused",
                class: "namespace-limit",
                storage.namespace.count = count,
                storage.namespace.limit = self.limits.max_namespaces
            );
            return Err(StorageHostError::QuotaExceeded);
        }
        state.pending_namespace_slots.insert(namespace.clone());
        Ok(NamespaceReservation {
            ledger: Arc::clone(self),
            namespace,
            newly_reserved: true,
            finalized: false,
        })
    }

    pub(crate) fn begin(
        self: &Arc<Self>,
        namespace: String,
        namespace_usage: Usage,
    ) -> Result<Reservation, StorageHostError> {
        let invocation = self
            .invocations
            .try_acquire()
            .map_err(|_full| StorageHostError::Busy)?;
        let mut state = self.state.lock();
        state
            .namespace_used
            .insert(namespace.clone(), namespace_usage.bytes);
        state
            .namespace_entries
            .insert(namespace.clone(), namespace_usage.entries);
        Ok(Reservation {
            ledger: Arc::clone(self),
            namespace,
            reserved: 0,
            entries_reserved: 0,
            invocation: Some(invocation),
        })
    }

    pub(crate) fn account_sweep(
        &self,
        namespace: &str,
        before: Usage,
        after: Usage,
        removed: bool,
    ) -> Result<(), StorageHostError> {
        let bytes = before
            .bytes
            .checked_sub(after.bytes)
            .ok_or(StorageHostError::Arithmetic)?;
        let entries = before
            .entries
            .checked_sub(after.entries)
            .ok_or(StorageHostError::Arithmetic)?;
        let mut state = self.state.lock();
        state.root_used = state
            .root_used
            .checked_sub(bytes)
            .ok_or(StorageHostError::Arithmetic)?;
        state.root_entries = state
            .root_entries
            .checked_sub(entries)
            .ok_or(StorageHostError::Arithmetic)?;
        let generation_prefix = format!("{namespace}/");
        state
            .namespace_used
            .retain(|key, _| !key.starts_with(&generation_prefix));
        state
            .namespace_entries
            .retain(|key, _| !key.starts_with(&generation_prefix));
        if removed {
            state.namespace_slots.remove(namespace);
        }
        Ok(())
    }

    pub(crate) fn acquire_handle(&self) -> Result<(), StorageHostError> {
        let mut state = self.state.lock();
        if state.open_handles >= self.limits.max_open_handles {
            return Err(StorageHostError::QuotaExceeded);
        }
        state.open_handles = state
            .open_handles
            .checked_add(1)
            .ok_or(StorageHostError::Arithmetic)?;
        Ok(())
    }

    pub(crate) fn release_handle(&self) {
        let mut state = self.state.lock();
        state.open_handles = state.open_handles.saturating_sub(1);
    }
}

#[derive(Debug)]
pub(crate) struct NamespaceReservation {
    ledger: Arc<QuotaLedger>,
    namespace: String,
    newly_reserved: bool,
    finalized: bool,
}

impl NamespaceReservation {
    pub(crate) fn commit(mut self) {
        if self.newly_reserved {
            let mut state = self.ledger.state.lock();
            state.pending_namespace_slots.remove(&self.namespace);
            state.namespace_slots.insert(self.namespace.clone());
        }
        self.finalized = true;
    }
}

impl Drop for NamespaceReservation {
    fn drop(&mut self) {
        if self.finalized || !self.newly_reserved {
            return;
        }
        let mut state = self.ledger.state.lock();
        state.pending_namespace_slots.remove(&self.namespace);
        self.finalized = true;
    }
}

#[derive(Debug)]
pub(crate) struct RootReservation {
    ledger: Arc<QuotaLedger>,
    bytes: u64,
    entries: u64,
    finalized: bool,
}

impl RootReservation {
    pub(crate) fn commit(mut self, before: Usage, after: Usage) -> Result<(), StorageHostError> {
        let mut state = self.ledger.state.lock();
        let byte_growth = after.bytes.saturating_sub(before.bytes);
        let entry_growth = after.entries.saturating_sub(before.entries);
        if byte_growth > self.bytes || entry_growth > self.entries {
            self.finalized = true;
            return Err(StorageHostError::Arithmetic);
        }
        let root_used = if after.bytes >= before.bytes {
            state
                .root_used
                .checked_add(byte_growth)
                .ok_or(StorageHostError::Arithmetic)
        } else {
            Ok(state.root_used.saturating_sub(before.bytes - after.bytes))
        };
        let root_entries = if after.entries >= before.entries {
            state
                .root_entries
                .checked_add(entry_growth)
                .ok_or(StorageHostError::Arithmetic)
        } else {
            Ok(state
                .root_entries
                .saturating_sub(before.entries - after.entries))
        };
        let (root_used, root_entries) = match (root_used, root_entries) {
            (Ok(root_used), Ok(root_entries)) => (root_used, root_entries),
            _ => {
                self.finalized = true;
                return Err(StorageHostError::Arithmetic);
            }
        };
        state.root_used = root_used;
        state.root_entries = root_entries;
        release_root_locked(&mut state, self.bytes, self.entries);
        self.finalized = true;
        Ok(())
    }

    pub(crate) fn retain(mut self) {
        self.finalized = true;
    }
}

impl Drop for RootReservation {
    fn drop(&mut self) {
        if self.finalized {
            return;
        }
        let mut state = self.ledger.state.lock();
        release_root_locked(&mut state, self.bytes, self.entries);
        self.finalized = true;
    }
}

#[derive(Debug)]
pub(crate) struct Reservation {
    ledger: Arc<QuotaLedger>,
    namespace: String,
    reserved: u64,
    entries_reserved: u64,
    invocation: Option<Permit>,
}

impl Reservation {
    pub(crate) fn reserve_to(
        &mut self,
        desired: u64,
        desired_entries: u64,
    ) -> Result<(), StorageHostError> {
        if desired <= self.reserved && desired_entries <= self.entries_reserved {
            return Ok(());
        }
        let additional = desired.saturating_sub(self.reserved);
        let additional_entries = desired_entries.saturating_sub(self.entries_reserved);
        let mut state = self.ledger.state.lock();
        let root_total = state
            .root_used
            .checked_add(state.root_reserved)
            .and_then(|value| value.checked_add(additional))
            .ok_or(StorageHostError::Arithmetic)?;
        let root_entries = state
            .root_entries
            .checked_add(state.root_entries_reserved)
            .and_then(|value| value.checked_add(additional_entries))
            .ok_or(StorageHostError::Arithmetic)?;
        let namespace_used = *state.namespace_used.get(&self.namespace).unwrap_or(&0);
        let namespace_reserved = *state.namespace_reserved.get(&self.namespace).unwrap_or(&0);
        let namespace_total = namespace_used
            .checked_add(namespace_reserved)
            .and_then(|value| value.checked_add(additional))
            .ok_or(StorageHostError::Arithmetic)?;
        if root_total > self.ledger.limits.max_root_bytes
            || root_entries > self.ledger.limits.startup_max_entries
            || namespace_total > self.ledger.limits.max_namespace_bytes
        {
            return Err(StorageHostError::QuotaExceeded);
        }
        state.root_reserved = state
            .root_reserved
            .checked_add(additional)
            .ok_or(StorageHostError::Arithmetic)?;
        state.root_entries_reserved = state
            .root_entries_reserved
            .checked_add(additional_entries)
            .ok_or(StorageHostError::Arithmetic)?;
        *state
            .namespace_reserved
            .entry(self.namespace.clone())
            .or_default() = namespace_reserved
            .checked_add(additional)
            .ok_or(StorageHostError::Arithmetic)?;
        self.reserved = self.reserved.max(desired);
        self.entries_reserved = self.entries_reserved.max(desired_entries);
        Ok(())
    }

    pub(crate) fn observe_direct(&mut self, final_usage: Usage) -> Result<(), StorageHostError> {
        let mut state = self.ledger.state.lock();
        let old = *state.namespace_used.get(&self.namespace).unwrap_or(&0);
        let old_entries = *state.namespace_entries.get(&self.namespace).unwrap_or(&0);
        state.root_used = if final_usage.bytes >= old {
            state
                .root_used
                .checked_add(final_usage.bytes - old)
                .ok_or(StorageHostError::Arithmetic)?
        } else {
            state.root_used.saturating_sub(old - final_usage.bytes)
        };
        state.root_entries = if final_usage.entries >= old_entries {
            state
                .root_entries
                .checked_add(final_usage.entries - old_entries)
                .ok_or(StorageHostError::Arithmetic)?
        } else {
            state
                .root_entries
                .saturating_sub(old_entries - final_usage.entries)
        };
        state
            .namespace_used
            .insert(self.namespace.clone(), final_usage.bytes);
        state
            .namespace_entries
            .insert(self.namespace.clone(), final_usage.entries);
        release_root_locked(&mut state, self.reserved, self.entries_reserved);
        if let Some(value) = state.namespace_reserved.get_mut(&self.namespace) {
            *value = value.saturating_sub(self.reserved);
        }
        self.reserved = 0;
        self.entries_reserved = 0;
        Ok(())
    }

    pub(crate) fn abort(self) {
        drop(self);
    }

    pub(crate) fn retain_after_unknown(mut self) {
        if let Some(invocation) = self.invocation.take() {
            invocation.forget();
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.invocation.is_none() {
            return;
        }
        let mut state = self.ledger.state.lock();
        release_locked(
            &mut state,
            &self.namespace,
            self.reserved,
            self.entries_reserved,
        );
    }
}

fn release_root_locked(state: &mut LedgerState, bytes: u64, entries: u64) {
    state.root_reserved = state.root_reserved.saturating_sub(bytes);
    state.root_entries_reserved = state.root_entries_reserved.saturating_sub(entries);
}

fn release_locked(state: &mut LedgerState, namespace: &str, reserved: u64, entries_reserved: u64) {
    release_root_locked(state, reserved, entries_reserved);
    if let Some(value) = state.namespace_reserved.get_mut(namespace) {
        *value = value.saturating_sub(reserved);
        if *value == 0 {
            state.namespace_reserved.remove(namespace);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::QuotaLedger;
    use crate::{StorageHostError, StorageLimits, layout::Usage};
    use std::{
        collections::BTreeSet,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };
    use tracing_subscriber::{Layer, prelude::*};

    struct LockProbe {
        ledger: Arc<QuotaLedger>,
        unlocked_at_event: Arc<AtomicBool>,
    }

    impl<S: tracing::Subscriber> Layer<S> for LockProbe {
        fn on_event(&self, _: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
            self.unlocked_at_event
                .store(self.ledger.state.try_lock().is_some(), Ordering::SeqCst);
        }
    }

    fn one_invocation() -> Arc<QuotaLedger> {
        QuotaLedger::new(
            StorageLimits {
                max_active_invocations: 1,
                ..StorageLimits::default()
            },
            Usage::default(),
        )
    }

    fn usage(bytes: u64, entries: u64) -> Usage {
        Usage {
            bytes,
            entries,
            files: 0,
        }
    }

    #[test]
    fn a_begin_past_the_invocation_limit_is_busy_and_leaves_the_namespaces_alone() {
        let ledger = one_invocation();
        let mut held = ledger.begin("held".to_owned(), usage(3, 1)).unwrap();
        held.reserve_to(8, 2).unwrap();
        let maps = || {
            let state = ledger.state.lock();
            (
                state.namespace_used.clone(),
                state.namespace_entries.clone(),
                state.namespace_reserved.clone(),
            )
        };
        let before = maps();
        for namespace in ["held", "other"] {
            assert!(matches!(
                ledger.begin(namespace.to_owned(), usage(5, 2)),
                Err(StorageHostError::Busy)
            ));
        }
        assert_eq!(maps(), before);
        held.abort();
        drop(ledger.begin("other".to_owned(), usage(5, 2)).unwrap());
        ledger.begin("other".to_owned(), usage(5, 2)).unwrap();
        assert!(ledger.state.lock().namespace_reserved.is_empty());
    }

    #[test]
    fn a_reservation_retained_after_an_unknown_outcome_keeps_its_invocation_slot() {
        let ledger = one_invocation();
        let mut unknown = ledger.begin("unknown".to_owned(), usage(0, 0)).unwrap();
        unknown.reserve_to(8, 2).unwrap();
        unknown.retain_after_unknown();
        assert!(matches!(
            ledger.begin("next".to_owned(), usage(0, 0)),
            Err(StorageHostError::Busy)
        ));
        assert_eq!(ledger.state.lock().root_reserved, 8);
    }

    #[test]
    fn a_slot_refusal_releases_the_quota_lock_before_logging() {
        let limits = StorageLimits {
            max_namespaces: 1,
            ..StorageLimits::default()
        };
        let ledger = QuotaLedger::new(limits, Usage::default());
        let unlocked_at_event = Arc::new(AtomicBool::new(false));
        let subscriber = tracing_subscriber::registry().with(LockProbe {
            ledger: Arc::clone(&ledger),
            unlocked_at_event: Arc::clone(&unlocked_at_event),
        });
        let result = tracing::subscriber::with_default(subscriber, || {
            ledger.reserve_namespace("new".to_owned(), BTreeSet::from(["existing".to_owned()]))
        });
        assert!(matches!(result, Err(StorageHostError::QuotaExceeded)));
        assert!(unlocked_at_event.load(Ordering::SeqCst));
    }
}
