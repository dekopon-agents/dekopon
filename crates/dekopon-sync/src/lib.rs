#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::disallowed_methods))]

mod file_lock;
mod keyed_lock;
mod lock;
mod offload;
mod queue;
mod record;
mod semaphore;
mod wait;

#[cfg(feature = "offload-tracing")]
pub use offload::OffloadTrace;
pub use offload::{Offload, OffloadError, Pool, offload};
pub use wait::wait;

pub use file_lock::{FileLock, FileLockError, FileLockGuard};
pub use keyed_lock::{KeyedLock, KeyedLockGuard};
pub use lock::*;
pub use queue::{Queue, Receiver, Sender, Slot};
pub use record::{Kind, report};
pub use semaphore::{Closed, Permit, Semaphore, TryAcquireError};

#[derive(Debug)]
pub struct Refuse;

#[derive(Debug, thiserror::Error)]
#[error("{name} ({kind:?}) refused after {waited:?} at depth {depth}, capacity {capacity}")]
pub struct Refused<K = ()> {
    pub key: K,
    pub name: &'static str,
    pub kind: Kind,
    pub capacity: usize,
    pub depth: usize,
    pub waited: std::time::Duration,
}
