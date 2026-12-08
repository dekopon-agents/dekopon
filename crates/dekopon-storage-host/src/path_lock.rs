//! The workspace's only lock: a short per-path lock for a namespace change (a publishing rename,
//! rename, remove, create-directory). Reads and streamed writes never take it. It covers the
//! path's ancestors too, so a commit to `d/f` and a rename of `d` serialize. Striped, so bounded;
//! stripes are taken in ascending order, so two callers can't deadlock.

use parking_lot::{Mutex, MutexGuard};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

use crate::workspace_path::WsPath;

const STRIPES: u64 = 64;

#[derive(Debug, Default)]
pub(crate) struct LockStats {
    acquisitions: AtomicU64,
    contended: AtomicU64,
    wait_ns_max: AtomicU64,
}

/// Every acquisition is counted, so a test can prove nothing waited.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LockSnapshot {
    pub acquisitions: u64,
    pub contended: u64,
    pub wait_ns_max: u64,
}

impl LockStats {
    pub(crate) fn snapshot(&self) -> LockSnapshot {
        LockSnapshot {
            acquisitions: self.acquisitions.load(Ordering::Acquire),
            contended: self.contended.load(Ordering::Acquire),
            wait_ns_max: self.wait_ns_max.load(Ordering::Acquire),
        }
    }
}

#[derive(Debug)]
pub(crate) struct PathLocks {
    stripes: [Mutex<()>; STRIPES as usize],
}

impl Default for PathLocks {
    fn default() -> Self {
        Self {
            stripes: std::array::from_fn(|_| Mutex::new(())),
        }
    }
}

impl PathLocks {
    pub(crate) fn lock<'a>(
        &'a self,
        paths: &[&WsPath],
        stats: &LockStats,
    ) -> Vec<MutexGuard<'a, ()>> {
        let mut stripes = paths
            .iter()
            .flat_map(|path| path.with_ancestors())
            .map(|path| {
                let mut hasher = DefaultHasher::new();
                path.hash(&mut hasher);
                usize::try_from(hasher.finish() % STRIPES).unwrap_or(0)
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
            stats.wait_ns_max.fetch_max(waited, Ordering::AcqRel);
        }
        guards
    }
}
