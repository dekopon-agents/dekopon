//! The only lock in the workspace: a short per-path lock taken for a namespace change (the
//! publishing rename of a commit, rename, remove, mkdir). Reads and streamed writes never take
//! it. Striped, so it is bounded; every acquisition is counted so tests can prove nothing waited.

use parking_lot::{Mutex, MutexGuard};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

use crate::path::WsPath;

const STRIPES: usize = 64;

#[derive(Debug, Default)]
pub struct LockStats {
    pub acquisitions: AtomicU64,
    pub contended: AtomicU64,
    pub wait_ns_total: AtomicU64,
    pub wait_ns_max: AtomicU64,
    pub held_ns_max: AtomicU64,
    pub held_ns_total: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LockSnapshot {
    pub acquisitions: u64,
    pub contended: u64,
    pub wait_ns_total: u64,
    pub wait_ns_max: u64,
    pub held_ns_max: u64,
    pub held_ns_total: u64,
}

impl LockStats {
    pub fn snapshot(&self) -> LockSnapshot {
        LockSnapshot {
            acquisitions: self.acquisitions.load(Ordering::Acquire),
            contended: self.contended.load(Ordering::Acquire),
            wait_ns_total: self.wait_ns_total.load(Ordering::Acquire),
            wait_ns_max: self.wait_ns_max.load(Ordering::Acquire),
            held_ns_max: self.held_ns_max.load(Ordering::Acquire),
            held_ns_total: self.held_ns_total.load(Ordering::Acquire),
        }
    }
}

#[derive(Debug)]
pub struct PathLocks {
    stripes: [Mutex<()>; STRIPES],
}

pub struct PathGuard<'a> {
    _guards: Vec<MutexGuard<'a, ()>>,
    stats: &'a LockStats,
    taken: Instant,
}

impl Drop for PathGuard<'_> {
    fn drop(&mut self) {
        let held = u64::try_from(self.taken.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.stats.held_ns_max.fetch_max(held, Ordering::AcqRel);
        self.stats.held_ns_total.fetch_add(held, Ordering::AcqRel);
    }
}

impl Default for PathLocks {
    fn default() -> Self {
        Self {
            stripes: std::array::from_fn(|_| Mutex::new(())),
        }
    }
}

impl PathLocks {
    /// Locks every path given and all their ancestors, stripes in ascending order so two
    /// callers can't deadlock.
    pub fn lock<'a>(&'a self, paths: &[&WsPath], stats: &'a LockStats) -> PathGuard<'a> {
        let mut stripes = paths
            .iter()
            .flat_map(|path| path.with_ancestors())
            .map(|path| {
                let mut hasher = DefaultHasher::new();
                path.hash(&mut hasher);
                usize::try_from(hasher.finish() % STRIPES as u64).unwrap_or(0)
            })
            .collect::<Vec<_>>();
        stripes.sort_unstable();
        stripes.dedup();
        stats.acquisitions.fetch_add(1, Ordering::AcqRel);
        let mut contended = false;
        let started = Instant::now();
        let guards = stripes
            .into_iter()
            .map(|index| {
                self.stripes[index].try_lock().unwrap_or_else(|| {
                    contended = true;
                    self.stripes[index].lock()
                })
            })
            .collect();
        if contended {
            let waited = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            stats.contended.fetch_add(1, Ordering::AcqRel);
            stats.wait_ns_total.fetch_add(waited, Ordering::AcqRel);
            stats.wait_ns_max.fetch_max(waited, Ordering::AcqRel);
        }
        PathGuard {
            _guards: guards,
            stats,
            taken: Instant::now(),
        }
    }
}
