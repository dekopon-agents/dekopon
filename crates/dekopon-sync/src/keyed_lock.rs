use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use parking_lot::{ArcMutexGuard, RawMutex};

use crate::{
    Kind, Refused,
    record::{Hold, Primitive, SPAN_FLOOR, TRACE_COMPILED_IN, Wait},
};

#[derive(Debug)]
pub struct KeyedLock<K> {
    primitive: Primitive,
    timeout: Duration,
    #[expect(
        clippy::disallowed_types,
        reason = "the keyed lock records the entire key set as one acquisition"
    )]
    keys: parking_lot::Mutex<BTreeMap<Arc<K>, Arc<Key>>>,
}

#[derive(Debug, Default)]
struct Key {
    #[expect(
        clippy::disallowed_types,
        reason = "the keyed lock records the entire key set as one acquisition"
    )]
    mutex: Arc<parking_lot::Mutex<()>>,
    holder: AtomicUsize,
    waiters: AtomicUsize,
}

#[must_use]
pub struct KeyedLockGuard<'a, K: Ord> {
    owner: &'a KeyedLock<K>,
    keys: Vec<(Arc<K>, Arc<Key>)>,
    guards: Vec<ArcMutexGuard<RawMutex, ()>>,
    hold: Option<Hold>,
}

impl<K: Ord> std::fmt::Debug for KeyedLockGuard<'_, K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyedLockGuard")
            .field("name", &self.owner.primitive.name)
            .finish_non_exhaustive()
    }
}

impl<K: Ord> Drop for KeyedLockGuard<'_, K> {
    fn drop(&mut self) {
        self.guards.clear();
        drop(self.hold.take());
        let mut registry = self.owner.keys.lock();
        for (name, key) in self.keys.drain(..) {
            // Drop each reference under the registry lock so simultaneous last users cannot both leave it behind.
            if Arc::strong_count(&key) == 2 {
                registry.remove(&name);
            }
        }
    }
}

impl<K: Ord> KeyedLock<K> {
    #[must_use]
    #[expect(
        clippy::disallowed_types,
        reason = "the keyed lock records the entire key set as one acquisition"
    )]
    pub const fn new(name: &'static str, timeout: Duration) -> Self {
        Self {
            primitive: Primitive {
                name,
                kind: Kind::KeyedLock,
                hold_threshold: Some(SPAN_FLOOR),
            },
            timeout,
            keys: parking_lot::Mutex::new(BTreeMap::new()),
        }
    }

    #[track_caller]
    pub fn try_lock(
        &self,
        keys: impl IntoIterator<Item = K>,
    ) -> Result<KeyedLockGuard<'_, K>, Refused<Arc<K>>> {
        self.lock(keys, Some(Instant::now()))
    }

    #[track_caller]
    pub fn lock(
        &self,
        keys: impl IntoIterator<Item = K>,
        deadline: Option<Instant>,
    ) -> Result<KeyedLockGuard<'_, K>, Refused<Arc<K>>> {
        let start = Instant::now();
        let budget = deadline.map_or(self.timeout, |at| {
            self.timeout.min(at.saturating_duration_since(start))
        });
        let mut take = self.primitive.take(Instant::now);
        let holder = take.slot();
        let mut waiting = None;
        let keys = keys.into_iter().collect::<BTreeSet<_>>();
        let mut guard = KeyedLockGuard {
            owner: self,
            keys: Vec::with_capacity(keys.len()),
            guards: Vec::with_capacity(keys.len()),
            hold: None,
        };
        for name in keys {
            let name = Arc::new(name);
            let mut registry = self.keys.lock();
            let key = Arc::clone(registry.entry(Arc::clone(&name)).or_default());
            let (name, key) = guard.keys.push_mut((name, key));
            let acquired = if let Some(acquired) = key.mutex.try_lock_arc() {
                acquired
            } else {
                let depth = key.waiters.fetch_add(1, Relaxed) + 1;
                let mut wait = waiting.take().unwrap_or_else(|| {
                    take.blocked_by(key.holder.load(Relaxed));
                    take.wait(Some((1, depth)), Instant::now())
                });
                drop(registry);
                let acquired = key.wait(&mut wait, start, budget);
                let depth = key.waiters.fetch_sub(1, Relaxed);
                let Some(acquired) = acquired else {
                    let waited = if budget.is_zero() {
                        Duration::ZERO
                    } else {
                        wait.elapsed()
                    };
                    wait.refused(waited);
                    return Err(Refused {
                        key: Arc::clone(name),
                        name: self.primitive.name,
                        kind: self.primitive.kind,
                        capacity: 1,
                        depth,
                        waited,
                    });
                };
                waiting = Some(wait);
                acquired
            };
            if TRACE_COMPILED_IN {
                key.holder.store(holder, Relaxed);
            }
            guard.guards.push(acquired);
        }
        guard.hold = take.hold(waiting.map(Wait::acquired));
        Ok(guard)
    }
}

impl Key {
    fn wait(
        &self,
        wait: &mut Wait,
        start: Instant,
        budget: Duration,
    ) -> Option<ArcMutexGuard<RawMutex, ()>> {
        if budget.is_zero() {
            return None;
        }
        loop {
            let wake = if TRACE_COMPILED_IN {
                wait.tick(wait.elapsed())
            } else {
                budget
            };
            let left = budget.saturating_sub(start.elapsed());
            if left.is_zero() {
                return None;
            }
            if let Some(guard) = self.mutex.try_lock_arc_for(wake.min(left)) {
                return Some(guard);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    fn wait_for(lock: &KeyedLock<char>, name: char, depth: usize) {
        let until = Instant::now() + Duration::from_secs(2);
        while !lock
            .keys
            .lock()
            .get(&name)
            .is_some_and(|key| key.waiters.load(Relaxed) == depth)
        {
            assert!(Instant::now() < until, "missing waiters on {name}");
            thread::yield_now();
        }
    }

    #[test]
    fn opposite_orders_both_wait_on_the_first_key_and_finish() {
        let lock = KeyedLock::new("test.order", Duration::from_secs(3));
        let a = lock.try_lock(['a']).unwrap();
        thread::scope(|scope| {
            for keys in [['a', 'b', 'a'], ['b', 'a', 'b']] {
                let lock = &lock;
                scope.spawn(move || drop(lock.lock(keys, None).unwrap()));
            }
            wait_for(&lock, 'a', 2);
            assert_eq!(lock.try_lock(['a']).unwrap_err().depth, 3);
            drop(lock.try_lock(['b']).unwrap());
            drop(a);
        });
        assert!(lock.keys.lock().is_empty());
    }

    #[test]
    fn disjoint_keys_never_wait_and_only_live_keys_remain() {
        let lock = KeyedLock::new("test.distinct", Duration::ZERO);
        let held = lock.lock(0..128, None).unwrap();
        let other = lock.try_lock(128..256).unwrap();
        let weak = Arc::downgrade(&lock.keys.lock()[&128]);
        assert_eq!(lock.lock([127], None).unwrap_err().waited, Duration::ZERO);
        drop(other);
        assert!(weak.upgrade().is_none());
        assert_eq!(lock.keys.lock().len(), 128);
        drop(held);
        assert!(lock.keys.lock().is_empty());
    }

    #[test]
    fn a_held_key_refuses_at_the_earlier_deadline() {
        let timeout = Duration::from_millis(200);
        let lock = KeyedLock::new("test.held", timeout);
        let _a = lock.try_lock(['a']).unwrap();
        for caller in [None, Some(Duration::from_millis(30)), Some(Duration::ZERO)] {
            let start = Instant::now();
            let refused = lock
                .lock(['a'], caller.map(|limit| start + limit))
                .unwrap_err();
            let budget = caller.unwrap_or(timeout);
            assert!((budget..budget + timeout / 2).contains(&start.elapsed()));
            assert_eq!(refused.kind, Kind::KeyedLock);
            assert_eq!(refused.name, "test.held");
            assert_eq!(refused.capacity, 1);
            assert_eq!(refused.depth, 1);
            assert!(refused.waited <= start.elapsed());
        }
    }

    #[test]
    fn all_keys_share_one_deadline_and_refusal_releases_the_prefix() {
        use dekopon_test_support::CaptureLayer;
        use tracing_subscriber::prelude::*;

        drop(crate::report());
        let budget = Duration::from_millis(300);
        for timeout in [budget, 3 * budget] {
            let lock = KeyedLock::new("test.shared", timeout);
            let _b = lock.try_lock(['b']).unwrap();
            let first = format!("{}:{}", file!(), line!() + 1);
            let a = lock.try_lock(['a']).unwrap();
            let capture = CaptureLayer::new();
            thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    let _subscriber = tracing_subscriber::registry()
                        .with(capture.clone())
                        .set_default();
                    let start = Instant::now();
                    let caller = (timeout > budget).then_some(start + budget);
                    let refused = lock.lock(['b', 'a'], caller).unwrap_err();
                    (start.elapsed(), refused)
                });
                wait_for(&lock, 'a', 1);
                thread::sleep(budget / 2);
                drop(a);
                wait_for(&lock, 'b', 1);
                assert!(lock.try_lock(['a']).is_err());
                let (elapsed, refused) = worker.join().unwrap();
                assert!(
                    (budget..budget + budget / 3).contains(&elapsed),
                    "{elapsed:?}"
                );
                assert!(refused.waited >= budget / 2);
                drop(lock.try_lock(['a']).unwrap());
                if TRACE_COMPILED_IN {
                    let records = capture.records();
                    let blockers = records
                        .iter()
                        .filter_map(|r| r.field("sync.blocked_by"))
                        .collect::<Vec<_>>();
                    assert_eq!(blockers, [first.as_str()]);
                }
            });
            let refused = lock.try_lock(['a', 'b']).unwrap_err();
            assert_eq!(refused.waited, Duration::ZERO);
            drop(lock.try_lock(['a']).unwrap());
        }
    }
}
