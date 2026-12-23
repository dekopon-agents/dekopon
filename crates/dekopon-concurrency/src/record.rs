use std::{
    convert::Infallible,
    fmt,
    panic::Location,
    sync::{
        OnceLock,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{AcqRel, Acquire, Relaxed, Release},
        },
    },
    time::{Duration, Instant},
};

use tokio::time;
use tracing::{
    Level, Span, field,
    level_filters::{LevelFilter, STATIC_MAX_LEVEL},
};

pub(crate) const TRACE_COMPILED_IN: bool = matches!(STATIC_MAX_LEVEL, LevelFilter::TRACE);
pub(crate) const SPAN_FLOOR: Duration = Duration::from_millis(1);
const SLICE: Duration = Duration::from_secs(1);
const HOUR: Duration = Duration::from_secs(3600);
const SPACING: Duration = Duration::from_micros(1_000_000 / 32);
const SLOTS: usize = 4096;
const ROW_COUNT: usize = if TRACE_COMPILED_IN { SLOTS } else { 0 };

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    Mutex,
    RwLockRead,
    RwLockWrite,
    AsyncMutex,
    AsyncRwLockRead,
    AsyncRwLockWrite,
    FileLock,
    KeyedLock,
    Pool,
    Queue,
    Semaphore,
    Wait,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Mutex => "mutex",
            Self::RwLockRead => "rwlock_read",
            Self::RwLockWrite => "rwlock_write",
            Self::AsyncMutex => "async_mutex",
            Self::AsyncRwLockRead => "async_rwlock_read",
            Self::AsyncRwLockWrite => "async_rwlock_write",
            Self::Pool => "pool",
            Self::Queue => "queue",
            Self::Semaphore => "semaphore",
            Self::FileLock => "file_lock",
            Self::KeyedLock => "keyed_lock",
            Self::Wait => "wait",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Primitive {
    pub name: &'static str,
    pub kind: Kind,
    pub hold_threshold: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Site {
    name: &'static str,
    kind: Kind,
    caller: Caller,
    blocked_by: Option<Blocker>,
}

#[derive(Clone, Copy, Debug, Eq)]
pub(crate) struct Caller(&'static Location<'static>);

impl PartialEq for Caller {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0, other.0)
            || (self.0.line() == other.0.line() && self.0.file() == other.0.file())
    }
}

impl fmt::Display for Caller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.0.file(), self.0.line())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Blocker {
    Holder(Caller),
    HandingOver,
}

impl fmt::Display for Blocker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Holder(caller) => caller.fmt(f),
            Self::HandingOver => f.write_str("handing over"),
        }
    }
}

#[inline]
pub(crate) fn recording() -> bool {
    TRACE_COMPILED_IN && RECORDING.load(Relaxed)
}

static RECORDING: AtomicBool = AtomicBool::new(false);
static ROWS: [OnceLock<Box<Row>>; ROW_COUNT] = [const { OnceLock::new() }; ROW_COUNT];

struct Row {
    site: Site,
    slot: usize,
    writers: AtomicU64,
    counts: [Counts; 2],
}

#[derive(Default)]
struct Counts {
    acquired: AtomicU64,
    hold_ns: AtomicU64,
    hold_max_ns: AtomicU64,
    contended: AtomicU64,
    wait_ns: AtomicU64,
    wait_max_ns: AtomicU64,
    refused: AtomicU64,
}

impl Site {
    fn row(self) -> Option<&'static Row> {
        if !recording() {
            return None;
        }
        let hash = self.caller.0.line().wrapping_mul(0x9e37_79b9)
            ^ (self.caller.0.file().len() as u32).rotate_left(24);
        let start = (hash >> (u32::BITS - SLOTS.ilog2())) as usize;
        for slot in (start..ROW_COUNT).chain(0..start) {
            let row = ROWS[slot].get_or_init(|| {
                Box::new(Row {
                    site: self,
                    slot,
                    writers: AtomicU64::new(0),
                    counts: Default::default(),
                })
            });
            if row.site == self {
                return Some(row);
            }
        }
        None
    }

    fn count(self, outcome: Outcome, waited: Option<Duration>, held: Option<Duration>) {
        let Some(row) = self.row() else { return };
        // The low bit selects the hour so a take and its durations cannot straddle a report.
        let counts = &row.counts[(row.writers.fetch_add(2, Acquire) & 1) as usize];
        match (outcome, self.kind) {
            (Outcome::Acquired, _) | (Outcome::Cancelled, Kind::Wait) => {
                counts.acquired.fetch_add(1, Relaxed);
            }
            (Outcome::Closed, _) => {}
            (Outcome::Refused, _) => {
                counts.refused.fetch_add(1, Relaxed);
            }
            (
                Outcome::Cancelled,
                Kind::FileLock
                | Kind::KeyedLock
                | Kind::Queue
                | Kind::Pool
                | Kind::Semaphore
                | Kind::Mutex
                | Kind::RwLockRead
                | Kind::RwLockWrite
                | Kind::AsyncMutex
                | Kind::AsyncRwLockRead
                | Kind::AsyncRwLockWrite,
            ) => {}
        }
        if let Some(waited) = waited {
            counts.contended.fetch_add(1, Relaxed);
            add_duration(&counts.wait_ns, &counts.wait_max_ns, waited);
        }
        if let Some(held) = held {
            add_duration(&counts.hold_ns, &counts.hold_max_ns, held);
        }
        row.writers.fetch_sub(2, Release);
    }
}

fn add_duration(total: &AtomicU64, max: &AtomicU64, elapsed: Duration) {
    let ns = elapsed.as_nanos() as u64;
    total.fetch_add(ns, Relaxed);
    if ns > max.load(Relaxed) {
        max.fetch_max(ns, Relaxed);
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Take {
    site: Site,
    threshold: Option<Duration>,
    pub now: fn() -> Instant,
}

impl Primitive {
    #[track_caller]
    pub fn take(self, now: fn() -> Instant) -> Take {
        Take {
            site: Site {
                name: self.name,
                kind: self.kind,
                caller: Caller(Location::caller()),
                blocked_by: None,
            },
            threshold: self.hold_threshold,
            now,
        }
    }
}

impl Take {
    pub fn caller(self) -> Caller {
        self.site.caller
    }

    pub fn behind(&mut self, caller: Option<Caller>) {
        self.site.blocked_by = caller.map(Blocker::Holder);
    }

    pub fn behind_async(&mut self, holder: Option<Caller>) {
        self.site.blocked_by = Some(holder.map_or(Blocker::HandingOver, Blocker::Holder));
    }

    pub fn slot(self) -> usize {
        self.site.row().map_or(ROW_COUNT, |row| row.slot)
    }

    pub fn blocked_by(&mut self, slot: usize) {
        self.site.blocked_by = ROWS
            .get(slot)
            .and_then(OnceLock::get)
            .map(|row| Blocker::Holder(row.site.caller));
    }

    pub fn refuse_lock(self, wait: Option<Wait>, waited: Option<Duration>) -> crate::Refused {
        let depth = usize::from(waited.is_some());
        if let Some(wait) = wait {
            wait.refused(waited.unwrap_or_default());
        } else {
            self.site.count(Outcome::Refused, waited, None);
        }
        crate::Refused {
            key: (),
            name: self.site.name,
            kind: self.site.kind,
            capacity: 1,
            depth,
            waited: waited.unwrap_or_default(),
        }
    }

    pub fn refused(self) {
        self.site
            .count(Outcome::Refused, Some(Duration::ZERO), None);
    }

    pub fn ready(self, waited: Option<Duration>) {
        self.site.count(Outcome::Acquired, waited, None);
    }

    pub fn acquired(self, wait: Option<Wait>, started: Instant) -> Hold {
        Hold {
            take: self,
            waited: wait.map(|w| w.acquired_at(started)),
            started,
        }
    }

    pub fn hold(self, waited: Option<Duration>) -> Option<Hold> {
        recording().then(|| Hold {
            take: self,
            waited,
            started: (self.now)(),
        })
    }

    pub fn wait(self, occupancy: Option<(usize, usize)>, started: Instant) -> Wait {
        Wait {
            site: self.site,
            occupancy,
            started,
            now: self.now,
            slice: None,
            outcome: Outcome::Cancelled,
        }
    }
}

#[derive(Debug)]
#[must_use]
pub(crate) struct Hold {
    take: Take,
    waited: Option<Duration>,
    started: Instant,
}

impl Hold {
    // The wait stays with the first part, so one contended take is counted once.
    pub fn split(&self) -> Self {
        Self {
            take: self.take,
            waited: None,
            started: self.started,
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let elapsed = (self.take.now)().duration_since(self.started);
        let site = self.take.site;
        site.count(Outcome::Acquired, self.waited, Some(elapsed));
        if self
            .take
            .threshold
            .is_some_and(|threshold| elapsed >= threshold)
        {
            drop(tracing::trace_span!(
                target: "sync", "sync.hold",
                sync.name = site.name,
                sync.kind = site.kind.name(),
                sync.site = %site.caller,
                sync.hold_ms = elapsed.as_millis() as u64,
            ));
        }
    }
}

#[derive(Clone, Copy)]
enum Outcome {
    Acquired,
    Refused,
    Closed,
    Cancelled,
}

#[must_use]
pub(crate) struct Wait {
    site: Site,
    occupancy: Option<(usize, usize)>,
    started: Instant,
    now: fn() -> Instant,
    slice: Option<(Span, Duration)>,
    outcome: Outcome,
}

pub(crate) fn async_now() -> Instant {
    time::Instant::now().into_std()
}

impl Wait {
    pub fn elapsed(&self) -> Duration {
        (self.now)().duration_since(self.started)
    }

    pub fn open(&mut self, elapsed: Duration) {
        let began = if let Some((span, began)) = self.slice.take() {
            close(span, elapsed.saturating_sub(began), "waiting");
            elapsed
        } else {
            Duration::ZERO
        };
        let (capacity, depth) = self.occupancy.unzip();
        let span = tracing::trace_span!(
            target: "sync", "sync.wait",
            sync.name = self.site.name,
            sync.kind = self.site.kind.name(),
            sync.site = %self.site.caller,
            sync.blocked_by = self.site.blocked_by.map(field::display),
            sync.capacity = capacity,
            sync.depth = depth,
            sync.wait_ms = field::Empty,
            sync.outcome = field::Empty,
        );
        self.slice = Some((span, began));
    }

    pub fn tick(&mut self, elapsed: Duration) -> Duration {
        let next = self
            .slice
            .as_ref()
            .map_or(SPAN_FLOOR, |(_, began)| *began + SLICE);
        if elapsed < next {
            return next - elapsed;
        }
        self.open(elapsed);
        SLICE
    }

    pub fn poll_timer(
        &mut self,
        mut timer: std::pin::Pin<&mut Option<time::Sleep>>,
        cx: &mut std::task::Context<'_>,
    ) {
        if timer.is_none() {
            timer.set(Some(time::sleep_until((self.started + SPAN_FLOOR).into())));
        }
        if let Some(mut sleep) = timer.as_pin_mut() {
            while sleep.as_mut().poll(cx).is_ready() {
                let now = async_now();
                self.open(now.duration_since(self.started));
                sleep.as_mut().reset((now + SLICE).into());
            }
        }
    }

    pub fn acquired(self) -> Duration {
        let now = (self.now)();
        self.acquired_at(now)
    }

    fn acquired_at(mut self, now: Instant) -> Duration {
        let elapsed = now.duration_since(self.started);
        self.finish(Outcome::Acquired, elapsed);
        elapsed
    }

    pub fn closed(mut self) {
        self.finish(Outcome::Closed, self.elapsed());
    }

    pub fn refused(mut self, waited: Duration) {
        self.finish(Outcome::Refused, waited);
    }

    fn finish(&mut self, outcome: Outcome, elapsed: Duration) {
        if self.slice.is_none() && elapsed >= SPAN_FLOOR {
            self.open(elapsed);
        }
        if let Some((span, began)) = self.slice.take() {
            let label = match outcome {
                Outcome::Acquired => "acquired",
                Outcome::Refused => "refused",
                Outcome::Closed => "closed",
                Outcome::Cancelled => "cancelled",
            };
            close(span, elapsed.saturating_sub(began), label);
        }
        match outcome {
            Outcome::Acquired => {}
            Outcome::Refused | Outcome::Closed | Outcome::Cancelled => {
                self.site.count(outcome, Some(elapsed), None);
            }
        }
        self.outcome = outcome;
    }
}

fn close(span: Span, elapsed: Duration, outcome: &'static str) {
    span.record("sync.wait_ms", elapsed.as_millis() as u64);
    span.record("sync.outcome", outcome);
}

impl Drop for Wait {
    fn drop(&mut self) {
        match self.outcome {
            Outcome::Cancelled => self.finish(Outcome::Cancelled, self.elapsed()),
            Outcome::Acquired | Outcome::Refused | Outcome::Closed => {}
        }
    }
}

pub fn report() -> impl Future<Output = Infallible> {
    if TRACE_COMPILED_IN {
        RECORDING.store(true, Relaxed);
    }
    async {
        if !TRACE_COMPILED_IN {
            return std::future::pending().await;
        }
        let mut hours = time::interval(HOUR);
        hours.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        hours.tick().await;
        loop {
            hours.tick().await;
            for row in ROWS.iter().filter_map(OnceLock::get) {
                if row.changed() {
                    time::sleep(SPACING).await;
                    row.emit().await;
                }
            }
        }
    }
}

impl Row {
    fn changed(&self) -> bool {
        let counts = &self.counts[(self.writers.load(Relaxed) & 1) as usize];
        counts.acquired.load(Relaxed)
            | counts.contended.load(Relaxed)
            | counts.refused.load(Relaxed)
            != 0
    }

    async fn emit(&self) {
        let counts = loop {
            let index = self.writers.load(Relaxed) & 1;
            if self
                .writers
                .compare_exchange(index, index ^ 1, AcqRel, Relaxed)
                .is_ok()
            {
                break &self.counts[index as usize];
            }
            tokio::task::yield_now().await;
        };
        let [acquired, contended, refused] =
            [&counts.acquired, &counts.contended, &counts.refused].map(|n| n.swap(0, Relaxed));
        let [hold_us, hold_max_us, wait_us, wait_max_us] = [
            &counts.hold_ns,
            &counts.hold_max_ns,
            &counts.wait_ns,
            &counts.wait_max_ns,
        ]
        .map(|ns| ns.swap(0, Relaxed) / 1000);
        tracing::event!(
            name: "sync.site", target: "sync", Level::TRACE,
            sync.name = self.site.name,
            sync.kind = self.site.kind.name(),
            sync.site = %self.site.caller,
            sync.blocked_by = self.site.blocked_by.map(field::display),
            sync.acquired = acquired,
            sync.hold_us = hold_us,
            sync.hold_max_us = hold_max_us,
            sync.contended = contended,
            sync.wait_us = wait_us,
            sync.wait_max_us = wait_max_us,
            sync.refused = refused,
            "sync.site"
        );
    }
}

#[cfg(test)]
mod tests {
    mod locks;
    mod queues;
    mod semaphores;

    use super::*;
    use crate::{FileLock, FileLockError, KeyedLock, Pool, wait};
    use dekopon_test_support::{CaptureLayer, Record};
    use std::future::pending;
    use tracing_subscriber::prelude::*;

    fn capture() -> (CaptureLayer, tracing::subscriber::DefaultGuard) {
        drop(report());
        let capture = CaptureLayer::new();
        let guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        (capture, guard)
    }

    async fn emit_rows(name: &str) {
        for row in ROWS.iter().filter_map(OnceLock::get) {
            if row.site.name == name && row.changed() {
                row.emit().await;
            }
        }
    }

    async fn row(capture: &CaptureLayer, name: &str) -> Record {
        emit_rows(name).await;
        let mut events = capture.events_where("sync", &[("sync.name", name)]);
        assert_eq!(events.len(), 1);
        events.pop().unwrap()
    }

    fn values<'a>(records: &'a [Record], key: &str) -> Vec<&'a str> {
        records
            .iter()
            .filter_map(|record| record.field(key))
            .collect()
    }

    #[test]
    fn the_site_table_takes_no_space_without_trace() {
        if !TRACE_COMPILED_IN {
            assert_eq!(std::mem::size_of_val(&ROWS), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn slices_preserve_one_wait_and_end_on_completion_or_cancellation() {
        let (capture, _guard) = capture();
        let line = line!() + 1;
        wait("test.long", time::sleep(Duration::from_millis(3500))).await;
        if !TRACE_COMPILED_IN {
            assert!(capture.records().is_empty());
            return;
        }
        let records = capture.records();
        let site = format!("{}:{line}", file!());
        assert_eq!(values(&records, "sync.site"), [site.as_str(); 4]);
        assert_eq!(
            values(&records, "sync.outcome"),
            ["waiting", "waiting", "waiting", "acquired"]
        );
        assert_eq!(
            values(&records, "sync.wait_ms")
                .iter()
                .map(|ms| ms.parse::<u64>().unwrap())
                .sum::<u64>(),
            3500
        );
        let event = row(&capture, "test.long").await;
        assert_eq!(event.field("sync.site"), Some(site.as_str()));
        assert_eq!(event.field("sync.acquired"), Some("1"));
        assert_eq!(event.field("sync.contended"), Some("1"));
        assert_eq!(event.field("sync.wait_us"), Some("3500000"));
        assert_eq!(event.field("sync.wait_max_us"), Some("3500000"));

        capture.clear();
        assert!(
            time::timeout(
                Duration::from_millis(1500),
                wait("test.cancel", pending::<()>())
            )
            .await
            .is_err()
        );
        assert_eq!(
            values(&capture.records(), "sync.outcome"),
            ["waiting", "cancelled"]
        );
        let cancelled = row(&capture, "test.cancel").await;
        assert_eq!(cancelled.field("sync.acquired"), Some("1"));
        assert_eq!(cancelled.field("sync.contended"), Some("1"));
        assert_eq!(cancelled.field("sync.wait_us"), Some("1500000"));
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_standalone_wait_counts_as_a_take_when_cancelled_before_the_floor() {
        let (capture, _guard) = capture();
        for (kind, acquired) in [(Kind::FileLock, "0"), (Kind::Pool, "0"), (Kind::Wait, "1")] {
            let primitive = Primitive {
                name: "test.cancel.short",
                kind,
                hold_threshold: None,
            };
            let waiting = primitive.take(async_now).wait(None, async_now());
            time::advance(Duration::from_micros(250)).await;
            drop(waiting);
            assert!(capture.spans().is_empty());
            if TRACE_COMPILED_IN {
                let event = row(&capture, primitive.name).await;
                assert_eq!(event.field("sync.acquired"), Some(acquired));
                assert_eq!(event.field("sync.contended"), Some("1"));
                assert_eq!(event.field("sync.wait_us"), Some("250"));
                assert_eq!(event.field("sync.refused"), Some("0"));
                capture.clear();
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn short_pending_waits_are_counted_without_spans() {
        let (capture, _guard) = capture();
        for micros in [250, 500] {
            let (send, receive) = tokio::sync::oneshot::channel();
            tokio::join!(
                biased;
                async { wait("test.short", receive).await.unwrap() },
                async {
                    time::advance(Duration::from_micros(micros)).await;
                    send.send(()).unwrap();
                }
            );
        }
        assert!(capture.records().is_empty());
        if TRACE_COMPILED_IN {
            let event = row(&capture, "test.short").await;
            assert_eq!(event.field("sync.acquired"), Some("2"));
            assert_eq!(event.field("sync.contended"), Some("2"));
            assert_eq!(event.field("sync.wait_us"), Some("750"));
            assert_eq!(event.field("sync.wait_max_us"), Some("500"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn file_refusals_count_but_only_a_slow_refusal_opens_a_span() {
        let (capture, _guard) = capture();
        let file = tempfile::NamedTempFile::new().unwrap();
        let lock = FileLock::new("test.deadline", Duration::from_millis(10), None);
        let holder = lock.acquire(file.reopen().unwrap(), None).await.unwrap();
        let once = FileLock::new("test.once.blocked", Duration::ZERO, None);
        let attempt = once.try_acquire(file.reopen().unwrap(), None);
        assert!(matches!(attempt, Err(FileLockError::Refused(_))));
        assert!(capture.records().is_empty());
        let attempt = lock.acquire(file.reopen().unwrap(), None).await;
        assert!(matches!(attempt, Err(FileLockError::Refused(_))));
        if !TRACE_COMPILED_IN {
            assert!(capture.records().is_empty());
            return;
        }
        let records = capture.records();
        assert_eq!(values(&records, "sync.outcome"), ["refused"]);
        assert_eq!(values(&records, "sync.wait_ms"), ["10"]);
        let refused = row(&capture, "test.once.blocked").await;
        assert_eq!(refused.field("sync.refused"), Some("1"));
        assert_eq!(refused.field("sync.acquired"), Some("0"));
        let slow = row(&capture, "test.deadline").await;
        assert_eq!(slow.field("sync.refused"), Some("1"));
        assert_eq!(slow.field("sync.wait_us"), Some("10000"));
        assert_eq!(slow.field("sync.acquired"), Some("0"));
        capture.clear();
        drop(holder);
        assert!(capture.spans().is_empty());
        let held = row(&capture, "test.deadline").await;
        assert_eq!(held.field("sync.acquired"), Some("1"));
        assert_eq!(held.field("sync.hold_us"), Some("10000"));
    }

    #[tokio::test(start_paused = true)]
    async fn file_holds_sum_at_release_and_trace_from_one_millisecond() {
        let (capture, _guard) = capture();
        let lock = FileLock::new("test.floor", Duration::ZERO, FileLock::HOLD_THRESHOLD);
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut line = 0;
        for micros in [500, 1000] {
            let fd = file.reopen().unwrap();
            line = line!() + 1;
            let guard = lock.acquire(fd, None).await.unwrap();
            time::advance(Duration::from_micros(micros)).await;
            assert!(capture.records().is_empty());
            drop(guard);
        }
        if TRACE_COMPILED_IN {
            let site = format!("{}:{line}", file!());
            assert_eq!(values(&capture.records(), "sync.site"), [site.as_str()]);
            assert_eq!(values(&capture.records(), "sync.hold_ms"), ["1"]);
            let event = row(&capture, "test.floor").await;
            assert_eq!(event.field("sync.site"), Some(site.as_str()));
            assert_eq!(event.field("sync.acquired"), Some("2"));
            assert_eq!(event.field("sync.hold_us"), Some("1500"));
            assert_eq!(event.field("sync.hold_max_us"), Some("1000"));
        }
    }

    #[tokio::test]
    async fn three_free_keys_count_once_at_the_callers_line() {
        let (capture, _guard) = capture();
        let lock = KeyedLock::new("test.three", Duration::ZERO);
        let line = line!() + 1;
        drop(lock.lock([3, 1, 2], None).unwrap());
        if TRACE_COMPILED_IN {
            let event = row(&capture, "test.three").await;
            let caller = format!("{}:{line}", file!());
            assert_eq!(event.field("sync.site"), Some(caller.as_str()));
            assert_eq!(event.field("sync.kind"), Some("keyed_lock"));
            assert_eq!(event.field("sync.acquired"), Some("1"));
            assert_eq!(event.field("sync.contended"), Some("0"));
            assert_eq!(event.field("sync.blocked_by"), None);
        }
    }

    #[tokio::test]
    async fn a_keyed_wait_and_its_row_name_the_holders_take() {
        let (capture, _guard) = capture();
        let lock = KeyedLock::new("test.pair", Duration::from_secs(3));
        let holder = format!("{}:{}", file!(), line!() + 1);
        let held = lock.try_lock(['a']).unwrap();
        let waiter = std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let _subscriber = tracing_subscriber::registry()
                    .with(capture.clone())
                    .set_default();
                let caller = format!("{}:{}", file!(), line!() + 1);
                drop(lock.lock(['a', 'b'], None).unwrap());
                caller
            });
            let until = Instant::now() + Duration::from_secs(2);
            while TRACE_COMPILED_IN && capture.spans().is_empty() {
                assert!(Instant::now() < until);
                std::thread::yield_now();
            }
            drop(held);
            worker.join().unwrap()
        });
        if !TRACE_COMPILED_IN {
            assert!(capture.records().is_empty());
            return;
        }
        let spans = capture.records();
        let waits = spans
            .iter()
            .filter(|r| {
                matches!(
                    r,
                    Record::Span {
                        name: "sync.wait",
                        ..
                    }
                ) && r.field("sync.site").is_some()
            })
            .collect::<Vec<_>>();
        assert_eq!(waits.len(), 1);
        assert_eq!(waits[0].field("sync.site"), Some(waiter.as_str()));
        assert_eq!(waits[0].field("sync.blocked_by"), Some(holder.as_str()));
        assert_eq!(waits[0].field("sync.depth"), Some("1"));
        assert_eq!(values(&spans, "sync.outcome"), ["acquired"]);
        assert!(spans.iter().any(|r| matches!(
            r,
            Record::Span {
                name: "sync.hold",
                ..
            }
        ) && r.field("sync.site") == Some(holder.as_str())));
        emit_rows("test.pair").await;
        let rows = capture.events_where("sync", &[("sync.name", "test.pair")]);
        assert_eq!(rows.len(), 2);
        let pair = rows
            .iter()
            .find(|r| r.field("sync.site") == Some(waiter.as_str()))
            .unwrap();
        assert_eq!(pair.field("sync.blocked_by"), Some(holder.as_str()));
        assert_eq!(pair.field("sync.contended"), Some("1"));
        assert_eq!(pair.field("sync.acquired"), Some("1"));
    }

    #[tokio::test]
    async fn one_try_site_counts_refusals_separately_for_each_holder() {
        let (capture, _guard) = capture();
        let lock = KeyedLock::new("test.try", Duration::from_secs(1));
        let first = format!("{}:{}", file!(), line!() + 1);
        let a = lock.try_lock(['a']).unwrap();
        let second = format!("{}:{}", file!(), line!() + 1);
        let b = lock.try_lock(['b']).unwrap();
        for key in ['a', 'b'] {
            assert!(lock.try_lock([key]).is_err());
        }
        assert!(capture.spans().is_empty());
        drop((a, b));
        if TRACE_COMPILED_IN {
            emit_rows("test.try").await;
            let rows =
                capture.events_where("sync", &[("sync.name", "test.try"), ("sync.refused", "1")]);
            assert_eq!(rows.len(), 2);
            for caller in [first, second] {
                assert!(
                    rows.iter()
                        .any(|r| r.field("sync.blocked_by") == Some(caller.as_str())
                            && r.field("sync.contended") == Some("1")
                            && r.field("sync.refused") == Some("1"))
                );
            }
        }
    }

    #[tokio::test]
    async fn pool_counts_run_time_without_a_hold_span() {
        let (capture, _guard) = capture();
        let pool = Pool::new("test.run", 1);
        pool.offload(|| std::thread::sleep(SPAN_FLOOR))
            .await
            .unwrap();
        assert!(capture.records().is_empty());
        if TRACE_COMPILED_IN {
            let event = row(&capture, "test.run").await;
            assert!(event.field("sync.hold_us").unwrap().parse::<u64>().unwrap() >= 1000);
            assert_eq!(event.field("sync.hold_max_us"), event.field("sync.hold_us"));
        }
    }
}
