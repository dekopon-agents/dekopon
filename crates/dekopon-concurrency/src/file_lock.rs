use std::{
    collections::BTreeMap,
    fs::{File, TryLockError},
    io,
    os::unix::fs::MetadataExt as _,
    time::{Duration, Instant},
};

use crate::{
    Kind, Refused,
    record::{Hold, Primitive, SPAN_FLOOR, TRACE_COMPILED_IN, Take, Wait, async_now},
};

const POLL: Duration = Duration::from_millis(5);
const CAPACITY: usize = 1;

#[derive(Debug, thiserror::Error)]
pub enum FileLockError {
    #[error(transparent)]
    Refused(#[from] Refused),
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub struct FileLock {
    primitive: Primitive,
    timeout: Duration,
}

#[derive(Debug)]
#[must_use]
pub struct FileLockGuard {
    file: File,
    _hold: Option<Hold>,
}

impl Drop for FileLockGuard {
    fn drop(&mut self) {
        if let Err(error) = self.file.unlock() {
            tracing::debug!(
                name: "file.unlock.failed",
                target: "sync",
                { error.kind = ?error.kind(),
                error.errno = error.raw_os_error() },
                "file.unlock.failed"
            );
        }
    }
}

impl FileLock {
    pub const HOLD_THRESHOLD: Option<Duration> = Some(SPAN_FLOOR);

    #[must_use]
    pub const fn new(
        name: &'static str,
        timeout: Duration,
        hold_threshold: Option<Duration>,
    ) -> Self {
        Self {
            primitive: Primitive {
                name,
                kind: Kind::FileLock,
                hold_threshold,
            },
            timeout,
        }
    }

    #[track_caller]
    pub fn try_acquire(
        &self,
        file: File,
        deadline: Option<Instant>,
    ) -> Result<FileLockGuard, FileLockError> {
        Self {
            primitive: self.primitive,
            timeout: Duration::ZERO,
        }
        .acquire_blocking(file, deadline)
    }

    #[track_caller]
    pub fn acquire_blocking(
        &self,
        file: File,
        deadline: Option<Instant>,
    ) -> Result<FileLockGuard, FileLockError> {
        let take = self.primitive.take(Instant::now);
        let mut waiter = None;
        while let Some(delay) = self.poll(&file, deadline, &mut waiter, take)? {
            std::thread::sleep(delay);
        }
        Ok(Self::guard(file, waiter, take))
    }

    #[track_caller]
    pub fn acquire(
        &self,
        file: File,
        deadline: Option<Instant>,
    ) -> impl Future<Output = Result<FileLockGuard, FileLockError>> {
        let take = self.primitive.take(async_now);
        async move {
            let mut waiter = None;
            while let Some(delay) = self.poll(&file, deadline, &mut waiter, take)? {
                tokio::time::sleep(delay).await;
            }
            Ok(Self::guard(file, waiter, take))
        }
    }

    fn poll(
        &self,
        file: &File,
        deadline: Option<Instant>,
        waiter: &mut Option<Waiter>,
        take: Take,
    ) -> Result<Option<Duration>, FileLockError> {
        if let Some(waiter) = waiter {
            let elapsed = (take.now)().duration_since(waiter.started);
            let left = waiter.remaining(elapsed)?;
            if elapsed < waiter.retry_at {
                return Ok(Some(left.min(waiter.retry_at - elapsed)));
            }
        }
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: FileLockGuard; bound: one nonblocking attempt per poll until the earlier deadline"
        )]
        let attempt = file.try_lock();
        match attempt {
            Ok(()) => Ok(None),
            Err(error) => self.retry(file, deadline, waiter, take, error).map(Some),
        }
    }

    fn retry(
        &self,
        file: &File,
        deadline: Option<Instant>,
        waiter: &mut Option<Waiter>,
        take: Take,
        error: TryLockError,
    ) -> Result<Duration, FileLockError> {
        match error {
            TryLockError::Error(source) => Err(FileLockError::Io(source)),
            TryLockError::WouldBlock => {
                let waiter = match waiter {
                    Some(waiter) => waiter,
                    None => waiter.insert(self.waiter(file, deadline, take)?),
                };
                let elapsed = (take.now)().duration_since(waiter.started);
                waiter.retry_at = elapsed.saturating_add(POLL);
                Ok(POLL.min(waiter.remaining(elapsed)?))
            }
        }
    }

    fn guard(file: File, mut waiter: Option<Waiter>, take: Take) -> FileLockGuard {
        let waited = waiter
            .as_mut()
            .and_then(|w| w.span.take())
            .map(Wait::acquired);
        FileLockGuard {
            file,
            _hold: take.hold(waited),
        }
    }

    fn waiter(&self, file: &File, deadline: Option<Instant>, take: Take) -> io::Result<Waiter> {
        let started = (take.now)();
        let metadata = file.metadata()?;
        let key = (metadata.dev(), metadata.ino());
        let depth = {
            let mut waiters = WAITERS.lock();
            let count = waiters.entry(key).or_default();
            *count += 1;
            *count
        };
        let budget = deadline.map_or(self.timeout, |at| {
            self.timeout.min(at.saturating_duration_since(started))
        });
        Ok(Waiter {
            key,
            started,
            budget,
            primitive: self.primitive,
            retry_at: Duration::ZERO,
            span: TRACE_COMPILED_IN.then(|| take.wait(Some((CAPACITY, depth)), started)),
        })
    }
}

type FileId = (u64, u64);
#[expect(
    clippy::disallowed_types,
    reason = "file-lock waiter accounting must not trace itself"
)]
static WAITERS: parking_lot::Mutex<BTreeMap<FileId, usize>> =
    parking_lot::Mutex::new(BTreeMap::new());

struct Waiter {
    key: FileId,
    started: Instant,
    budget: Duration,
    primitive: Primitive,
    retry_at: Duration,
    span: Option<Wait>,
}

impl Waiter {
    fn remaining(&mut self, elapsed: Duration) -> Result<Duration, Refused> {
        if elapsed < self.budget {
            let left = self.budget - elapsed;
            return Ok(self
                .span
                .as_mut()
                .map_or(left, |span| left.min(span.tick(elapsed))));
        }
        let waited = if self.budget.is_zero() {
            Duration::ZERO
        } else {
            elapsed
        };
        let depth = WAITERS.lock().get(&self.key).copied().unwrap_or_default();
        if let Some(span) = self.span.take() {
            span.refused(waited);
        }
        Err(Refused {
            key: (),
            name: self.primitive.name,
            kind: self.primitive.kind,
            capacity: CAPACITY,
            depth,
            waited,
        })
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut waiters = WAITERS.lock();
        if let Some(count) = waiters.get_mut(&self.key) {
            *count -= 1;
            if *count == 0 {
                waiters.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::TRACE_COMPILED_IN;
    use dekopon_test_support::{CaptureLayer, Record};
    use std::task::{Context, Waker};
    use tempfile::NamedTempFile;
    use tracing_subscriber::prelude::*;

    const LOCK: FileLock = FileLock::new("test.file", Duration::from_secs(1), None);

    fn values<'a>(records: &'a [Record], field: &str) -> Vec<&'a str> {
        records
            .iter()
            .filter_map(|record| record.field(field))
            .collect()
    }

    fn held() -> (NamedTempFile, FileLockGuard) {
        let file = NamedTempFile::new().unwrap();
        let holder = LOCK.try_acquire(file.reopen().unwrap(), None).unwrap();
        (file, holder)
    }

    fn refusal(result: Result<FileLockGuard, FileLockError>) -> Refused {
        match result.unwrap_err() {
            FileLockError::Refused(refused) => refused,
            FileLockError::Io(error) => panic!("{error}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_contention_opens_one_wait_until_the_holder_drops() {
        let capture = CaptureLayer::new();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let (file, holder) = held();
        assert!(capture.spans().is_empty());
        let mut next = Box::pin(LOCK.acquire(file.reopen().unwrap(), None));
        let mut context = Context::from_waker(Waker::noop());
        for _ in 0..3 {
            assert!(next.as_mut().poll(&mut context).is_pending());
            tokio::time::advance(POLL).await;
        }
        assert_eq!(capture.spans().len(), usize::from(TRACE_COMPILED_IN));
        drop(holder);
        let guard = next.await.unwrap();
        drop(guard);
        let records = capture.records();
        if TRACE_COMPILED_IN {
            assert!(records.iter().all(|record| matches!(
                record,
                Record::Span {
                    name: "sync.wait",
                    ..
                }
            )));
            for (field, value) in [
                ("sync.name", "test.file"),
                ("sync.kind", "file_lock"),
                ("sync.capacity", "1"),
                ("sync.depth", "1"),
                ("sync.outcome", "acquired"),
            ] {
                assert_eq!(values(&records, field), [value]);
            }
            assert_eq!(values(&records, "sync.wait_ms").len(), 1);
        } else {
            assert!(records.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn contention_ends_at_the_earlier_of_the_two_deadlines() {
        let (file, _holder) = held();
        for caller in [
            None,
            Some(Duration::from_millis(22)),
            Some(Duration::from_secs(2)),
        ] {
            let start = tokio::time::Instant::now();
            let deadline = caller.map(|limit| (start + limit).into_std());
            let refused = refusal(LOCK.acquire(file.reopen().unwrap(), deadline).await);
            let expected = caller.unwrap_or(LOCK.timeout).min(LOCK.timeout);
            assert_eq!(refused.waited, start.elapsed());
            assert_eq!(refused.waited, expected);
            assert_eq!(refused.name, "test.file");
            assert_eq!(refused.kind, Kind::FileLock);
            assert_eq!(refused.capacity, 1);
            assert_eq!(refused.depth, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn refusal_counts_only_waiters_still_competing_for_the_same_file() {
        let (file, _holder) = held();
        let other = FileLock::new("test.other", LOCK.timeout, None);
        let mut first = Box::pin(LOCK.acquire(file.reopen().unwrap(), None));
        let mut second = Box::pin(other.acquire(file.reopen().unwrap(), None));
        let mut context = Context::from_waker(Waker::noop());
        assert!(first.as_mut().poll(&mut context).is_pending());
        assert!(second.as_mut().poll(&mut context).is_pending());
        assert_eq!(
            refusal(LOCK.try_acquire(file.reopen().unwrap(), None)).depth,
            3
        );
        drop(first);
        assert_eq!(refusal(second.await).depth, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_cancelled_waiter_leaves_the_depth_and_a_zero_deadline_never_sleeps() {
        let capture = CaptureLayer::new();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let (file, holder) = held();
        let mut pending = Box::pin(LOCK.acquire(file.reopen().unwrap(), None));
        assert!(
            pending
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let refused = refusal(LOCK.try_acquire(file.reopen().unwrap(), None));
        assert_eq!(refused.depth, 2);
        assert_eq!(refused.waited, Duration::ZERO);
        drop(pending);
        let once = FileLock::new("test.once", Duration::ZERO, None);
        let mut attempt = Box::pin(once.acquire(file.reopen().unwrap(), None));
        let result = attempt
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        let std::task::Poll::Ready(result) = result else {
            panic!("zero deadline slept")
        };
        let refused = refusal(result);
        assert_eq!(refused.depth, 1);
        assert_eq!(refused.waited, Duration::ZERO);
        drop(holder);
        drop(once.try_acquire(file.reopen().unwrap(), None).unwrap());
        assert!(capture.records().is_empty());
    }

    #[test]
    fn release_records_only_a_hold_that_reaches_its_threshold() {
        drop(crate::report());
        let capture = CaptureLayer::new();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let file = NamedTempFile::new().unwrap();
        for threshold in [None, Some(Duration::MAX), Some(Duration::ZERO)] {
            let guard = FileLock::new("test.hold", Duration::ZERO, threshold)
                .acquire_blocking(file.reopen().unwrap(), None)
                .unwrap();
            assert!(capture.spans().is_empty());
            drop(guard);
        }
        let records = capture.records();
        if TRACE_COMPILED_IN {
            assert!(matches!(
                records.as_slice(),
                [Record::Span {
                    name: "sync.hold",
                    ..
                }]
            ));
            assert_eq!(records[0].field("sync.kind"), Some("file_lock"));
            assert_eq!(records[0].field("sync.name"), Some("test.hold"));
            assert!(records[0].field("sync.hold_ms").is_some());
        } else {
            assert!(records.is_empty());
        }
    }

    #[test]
    fn a_lock_failure_that_is_not_contention_is_io_at_either_side_of_the_deadline() {
        let (file, _holder) = held();
        let contender = file.reopen().unwrap();
        let now = Instant::now();
        for deadline in [now - LOCK.timeout, now + LOCK.timeout] {
            let error = TryLockError::Error(io::ErrorKind::Unsupported.into());
            let result = LOCK.retry(
                &contender,
                Some(deadline),
                &mut None,
                LOCK.primitive.take(Instant::now),
                error,
            );
            assert!(
                matches!(result, Err(FileLockError::Io(source)) if source.kind() == io::ErrorKind::Unsupported)
            );
        }
    }
}
