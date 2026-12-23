use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use dekopon_core::TaskOutcome;
use tokio::task::{AbortHandle, JoinError, JoinHandle};

use crate::record::{Kind, Primitive, TRACE_COMPILED_IN, Wait};

#[derive(Debug, thiserror::Error)]
pub enum OffloadError {
    #[error(transparent)]
    Panicked(JoinError),
    #[error(transparent)]
    Cancelled(JoinError),
}

impl From<OffloadError> for JoinError {
    fn from(error: OffloadError) -> Self {
        match error {
            OffloadError::Panicked(error) | OffloadError::Cancelled(error) => error,
        }
    }
}

impl From<OffloadError> for TaskOutcome {
    fn from(error: OffloadError) -> Self {
        match error {
            OffloadError::Panicked(_) => Self::Panicked,
            OffloadError::Cancelled(_) => Self::Cancelled,
        }
    }
}

#[must_use = "the caller owns and joins the blocking work"]
pub struct Offload<T>(JoinHandle<T>);

impl<T> Offload<T> {
    pub fn abort_handle(&self) -> AbortHandle {
        self.0.abort_handle()
    }
}

impl<T> Future for Offload<T> {
    type Output = Result<T, OffloadError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map(|result| {
            result.map_err(|error| {
                if error.is_panic() {
                    OffloadError::Panicked(error)
                } else {
                    OffloadError::Cancelled(error)
                }
            })
        })
    }
}

static INSTALLED: OnceLock<Pool> = OnceLock::new();

pub struct Pool {
    primitive: Primitive,
    capacity: usize,
    #[expect(
        clippy::disallowed_types,
        reason = "pool accounting must not trace itself"
    )]
    counts: Arc<parking_lot::Mutex<Counts>>,
}

#[derive(Default)]
struct Counts {
    outstanding: usize,
    queued: usize,
}

impl Pool {
    #[must_use]
    pub fn new(name: &'static str, capacity: usize) -> Self {
        Self {
            primitive: Primitive {
                name,
                kind: Kind::Pool,
                hold_threshold: None,
            },
            capacity,
            counts: Arc::default(),
        }
    }

    pub fn install(name: &'static str, capacity: usize) {
        if TRACE_COMPILED_IN {
            INSTALLED.get_or_init(|| Self::new(name, capacity));
        }
    }

    #[track_caller]
    pub fn offload<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> Offload<T> {
        if !TRACE_COMPILED_IN {
            return spawn(work);
        }
        let depth = {
            let mut counts = self.counts.lock();
            counts.outstanding += 1;
            counts.queued += 1;
            (counts.outstanding > self.capacity).then_some(counts.queued)
        };
        let take = self.primitive.take(Instant::now);
        let mut job = Job {
            counts: Arc::clone(&self.counts),
            state: State::Queued(depth.map(|depth| {
                let mut wait = take.wait(Some((self.capacity, depth)), Instant::now());
                wait.open(Duration::ZERO);
                wait
            })),
        };
        spawn(move || {
            let _hold = take.hold(job.start());
            work()
        })
    }
}

struct Job {
    #[expect(
        clippy::disallowed_types,
        reason = "pool accounting must not trace itself"
    )]
    counts: Arc<parking_lot::Mutex<Counts>>,
    state: State,
}

enum State {
    Queued(Option<Wait>),
    Running,
}

impl Job {
    fn start(&mut self) -> Option<Duration> {
        match std::mem::replace(&mut self.state, State::Running) {
            State::Queued(wait) => {
                self.counts.lock().queued -= 1;
                wait.map(Wait::acquired)
            }
            State::Running => None,
        }
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        let mut counts = self.counts.lock();
        counts.outstanding -= 1;
        match self.state {
            State::Queued(_) => counts.queued -= 1,
            State::Running => {}
        }
    }
}

#[track_caller]
pub fn offload<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Offload<T> {
    if TRACE_COMPILED_IN && let Some(pool) = INSTALLED.get() {
        return pool.offload(work);
    }
    spawn(work)
}

#[track_caller]
fn spawn<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Offload<T> {
    #[expect(
        clippy::disallowed_methods,
        reason = "owner: the caller retains and joins the returned future; bound: the caller admits work and keeps its permit in the closure when needed"
    )]
    let task = tokio::task::spawn_blocking(work);
    Offload(task)
}

#[cfg(feature = "offload-tracing")]
pub struct OffloadTrace {
    dispatch: tracing::Dispatch,
    span: tracing::Span,
}

#[cfg(feature = "offload-tracing")]
impl OffloadTrace {
    pub fn capture(span: Option<tracing::Span>) -> Self {
        Self {
            dispatch: tracing::dispatcher::get_default(Clone::clone),
            span: span.unwrap_or_else(tracing::Span::none),
        }
    }

    pub fn in_scope<T>(self, work: impl FnOnce() -> T) -> T {
        tracing::dispatcher::with_default(&self.dispatch, || self.span.in_scope(work))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_test_support::{CaptureLayer, Record};
    use std::time::{Duration, Instant};
    use tokio::sync::oneshot;
    use tracing_subscriber::prelude::*;

    fn single_thread() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .unwrap()
    }

    fn with_pool(check: impl AsyncFnOnce(Pool, CaptureLayer)) {
        let capture = CaptureLayer::new();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        single_thread().block_on(check(Pool::new("test.blocking", 1), capture));
    }

    fn assert_waits(capture: &CaptureLayer, depths: &[&str], outcomes: &[&str]) {
        let records = capture.records();
        if TRACE_COMPILED_IN {
            let values = |key: &str| {
                records
                    .iter()
                    .filter_map(|r| r.field(key))
                    .collect::<Vec<_>>()
            };
            assert_eq!(values("sync.depth"), depths);
            assert_eq!(values("sync.outcome"), outcomes);
        } else {
            assert!(records.is_empty());
        }
    }

    async fn occupy(pool: &Pool) -> (Offload<()>, oneshot::Sender<()>) {
        let (started, ready) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let first = pool.offload(move || {
            started.send(()).unwrap();
            released.blocking_recv().unwrap();
        });
        ready.await.unwrap();
        (first, release)
    }

    #[test]
    fn idle_pool_records_no_span_even_after_a_panic() {
        with_pool(async |pool, capture| {
            assert!(matches!(
                pool.offload(|| panic!()).await,
                Err(OffloadError::Panicked(_))
            ));
            assert_eq!(pool.offload(|| 42).await.unwrap(), 42);
            assert!(capture.spans().is_empty());
        });
    }

    #[test]
    fn queued_wait_ends_when_the_unpolled_job_starts() {
        with_pool(async |pool, capture| {
            let (first, release) = occupy(&pool).await;
            let observer = capture.clone();
            let site = format!("{}:{}", file!(), line!() + 1);
            let queued = pool.offload(move || observer.records());
            let submitted = Instant::now();
            let opened = capture.records();
            tokio::time::sleep(Duration::from_millis(5)).await;
            let minimum = submitted.elapsed().as_millis();
            release.send(()).unwrap();
            first.await.unwrap();
            let records = queued.await.unwrap();
            assert_waits(&capture, &["1"], &["acquired"]);
            if !TRACE_COMPILED_IN {
                assert!(opened.is_empty() && records.is_empty());
                return;
            }
            assert!(matches!(
                opened.as_slice(),
                [Record::Span {
                    name: "sync.wait",
                    ..
                }]
            ));
            for (key, value) in [
                ("sync.name", "test.blocking"),
                ("sync.kind", "pool"),
                ("sync.site", site.as_str()),
                ("sync.capacity", "1"),
                ("sync.depth", "1"),
            ] {
                assert_eq!(opened[0].field(key), Some(value));
            }
            let field = |key: &str| records.iter().find_map(|record| record.field(key));
            assert_eq!(field("sync.outcome"), Some("acquired"));
            assert!(field("sync.wait_ms").unwrap().parse::<u128>().unwrap() >= minimum);
        });
    }

    #[test]
    fn abort_before_start_cancels_the_wait_and_releases_capacity() {
        with_pool(async |pool, capture| {
            let (first, release) = occupy(&pool).await;
            let queued = pool.offload(|| 42);
            queued.abort_handle().abort();
            release.send(()).unwrap();
            first.await.unwrap();
            assert!(matches!(queued.await, Err(OffloadError::Cancelled(_))));
            pool.offload(|| ()).await.unwrap();
            assert_waits(&capture, &["1"], &["cancelled"]);
        });
    }

    #[test]
    fn dropping_the_future_keeps_the_submitted_job_in_the_queue() {
        with_pool(async |pool, capture| {
            let (first, release) = occupy(&pool).await;
            let (done, mut finished) = oneshot::channel();
            drop(pool.offload(move || done.send(()).unwrap()));
            let last = pool.offload(|| ());
            release.send(()).unwrap();
            first.await.unwrap();
            last.await.unwrap();
            finished.try_recv().unwrap();
            assert_waits(&capture, &["1", "2"], &["acquired", "acquired"]);
        });
    }

    #[tokio::test]
    async fn returns_the_closure_value() {
        assert_eq!(offload(|| 42).await.unwrap(), 42);
    }

    #[tokio::test]
    async fn classifies_a_panicking_closure() {
        let result = offload(|| panic!("offloaded work panicked")).await;
        assert!(matches!(result, Err(OffloadError::Panicked(_))));
    }

    #[test]
    fn classifies_a_cancelled_queued_closure() {
        single_thread().block_on(async {
            let (started, ready) = tokio::sync::oneshot::channel();
            let (release, released) = tokio::sync::oneshot::channel();
            let first = offload(move || {
                started.send(()).unwrap();
                released.blocking_recv().unwrap();
            });
            ready.await.unwrap();

            let queued = offload(|| 42);
            queued.abort_handle().abort();
            release.send(()).unwrap();
            first.await.unwrap();
            assert!(matches!(queued.await, Err(OffloadError::Cancelled(_))));
        });
    }

    #[cfg(feature = "offload-tracing")]
    #[tokio::test]
    async fn sets_the_captured_dispatcher_and_span_on_the_blocking_thread() {
        let (job, span_id) =
            tracing::subscriber::with_default(tracing_subscriber::registry(), || {
                let span = tracing::info_span!("offload");
                let span_id = span.id().unwrap();
                let trace = OffloadTrace::capture(Some(span));
                let job = offload(move || {
                    trace.in_scope(|| {
                        let captured = tracing::dispatcher::get_default(|dispatch| {
                            dispatch.is::<tracing_subscriber::Registry>()
                        });
                        (captured, tracing::Span::current().id())
                    })
                });
                (job, span_id)
            });
        assert_eq!(job.await.unwrap(), (true, Some(span_id)));
    }
}
