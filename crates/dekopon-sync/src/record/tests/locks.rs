use std::{sync::Arc, thread};

use super::*;
use crate::{AsyncMutex, AsyncRwLock, Mutex, MutexGuard, RwLock};

#[track_caller]
fn bookkeeping(lock: &Mutex<usize>) -> MutexGuard<'_, usize> {
    lock.lock()
}

#[tokio::test]
async fn free_takes_count_at_the_helpers_callers_without_spans() {
    let (capture, _guard) = capture();
    let lock = Mutex::new("test.free", 0);
    let first = format!("{}:{}", file!(), line!() + 2);
    for _ in 0..2 {
        *bookkeeping(&lock) += 1;
    }
    let second = format!("{}:{}", file!(), line!() + 1);
    assert_eq!(*bookkeeping(&lock), 2);
    assert!(capture.spans().is_empty());
    emit_rows("test.free").await;
    let rows = capture.events_where("sync", &[("sync.name", "test.free")]);
    if !TRACE_COMPILED_IN {
        assert!(rows.is_empty());
        return;
    }
    assert_eq!(rows.len(), 2);
    for (site, count) in [(first, "2"), (second, "1")] {
        let row = rows
            .iter()
            .find(|r| r.field("sync.site") == Some(&site))
            .unwrap();
        assert_eq!(row.field("sync.kind"), Some("mutex"));
        assert_eq!(row.field("sync.acquired"), Some(count));
        assert_eq!(row.field("sync.contended"), Some("0"));
    }
}

#[tokio::test]
async fn mutex_contention_joins_the_wait_and_hold_by_line() {
    let (capture, _guard) = capture();
    let lock = Mutex::new("test.mutex", ());
    let holder = format!("{}:{}", file!(), line!() + 1);
    let held = lock.lock();
    let waiter = thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let _subscriber = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let caller = format!("{}:{}", file!(), line!() + 1);
            drop(lock.lock());
            caller
        });
        let until = Instant::now() + Duration::from_secs(5);
        while TRACE_COMPILED_IN && capture.spans().is_empty() {
            assert!(Instant::now() < until);
            thread::yield_now();
        }
        thread::sleep(Duration::from_millis(20));
        drop(held);
        worker.join().unwrap()
    });
    let records = capture.records();
    if !TRACE_COMPILED_IN {
        assert!(records.is_empty());
        return;
    }
    assert_eq!(values(&records, "sync.blocked_by"), [holder.as_str()]);
    assert_eq!(values(&records, "sync.outcome"), ["acquired"]);
    for (name, site) in [("sync.wait", &waiter), ("sync.hold", &holder)] {
        let spans: Vec<_> = records
            .iter()
            .filter(|r| {
                matches!(r, Record::Span { name: n, .. } if *n == name)
                    && r.field("sync.site").is_some()
            })
            .collect();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].field("sync.site"), Some(site.as_str()));
    }
    emit_rows("test.mutex").await;
    let rows = capture.events_where(
        "sync",
        &[
            ("sync.name", "test.mutex"),
            ("sync.site", &waiter),
            ("sync.blocked_by", &holder),
        ],
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].field("sync.contended"), Some("1"));
    assert_eq!(rows[0].field("sync.acquired"), Some("1"));
    let held = capture.events_where(
        "sync",
        &[("sync.name", "test.mutex"), ("sync.site", &holder)],
    );
    assert_eq!(held.len(), 1);
    assert!(
        held[0]
            .field("sync.hold_us")
            .unwrap()
            .parse::<u64>()
            .unwrap()
            >= 20_000
    );
}

#[tokio::test]
async fn reads_and_writes_are_separate_kinds() {
    let (capture, _guard) = capture();
    let lock = RwLock::new("test.rw", 0);
    *lock.write() += 1;
    assert_eq!(*lock.read(), 1);
    emit_rows("test.rw").await;
    if TRACE_COMPILED_IN {
        let rows = capture.events_where("sync", &[("sync.name", "test.rw")]);
        let mut kinds = values(&rows, "sync.kind");
        kinds.sort_unstable();
        assert_eq!(kinds, ["rwlock_read", "rwlock_write"]);
    }
}

#[tokio::test(start_paused = true)]
async fn deadline_refuses_a_busy_mutex_and_removes_the_waiter() {
    let (capture, _guard) = capture();
    let duration = Duration::from_millis(20);
    let lock = AsyncMutex::deadline("test.async.deadline", duration, ());
    let guard = lock.lock().await.unwrap();
    let refused = lock.lock().await.unwrap_err();
    assert_eq!(refused.kind, Kind::AsyncMutex);
    assert!(refused.waited >= duration);
    if TRACE_COMPILED_IN {
        assert_eq!(values(&capture.records(), "sync.outcome"), ["refused"]);
        let row = row(&capture, "test.async.deadline").await;
        assert_eq!(row.field("sync.refused"), Some("1"));
        assert_eq!(row.field("sync.acquired"), Some("0"));
    }
    drop(guard);
    drop(lock.try_lock().unwrap());
    let zero = AsyncMutex::deadline("test.zero", Duration::ZERO, ());
    let refused = zero.lock().await.unwrap_err();
    assert_eq!(refused.waited, Duration::ZERO);
    assert_eq!(refused.depth, 0);
    if TRACE_COMPILED_IN {
        let event = row(&capture, "test.zero").await;
        assert_eq!(event.field("sync.refused"), Some("1"));
        assert_eq!(event.field("sync.contended"), Some("0"));
    }
    drop(zero.try_lock().unwrap());
}

#[tokio::test(start_paused = true)]
async fn owned_tries_refuse_without_waiting_under_either_policy() {
    async fn check<P: std::fmt::Debug>(name: &'static str, lock: AsyncMutex<(), P>) {
        let (capture, _guard) = capture();
        let lock = Arc::new(lock);
        let holder = format!("{}:{}", file!(), line!() + 1);
        let held = Arc::clone(&lock).try_lock_owned().unwrap();
        let caller = format!("{}:{}", file!(), line!() + 1);
        let refused = lock.try_lock_owned().unwrap_err();
        assert_eq!(refused.waited, Duration::ZERO);
        assert!(capture.spans().is_empty());
        if TRACE_COMPILED_IN {
            let event = row(&capture, name).await;
            assert_eq!(event.field("sync.site"), Some(caller.as_str()));
            assert_eq!(event.field("sync.blocked_by"), Some(holder.as_str()));
            assert_eq!(event.field("sync.refused"), Some("1"));
            assert_eq!(event.field("sync.acquired"), Some("0"));
        }
        drop(held);
    }
    check(
        "test.try.deadline",
        AsyncMutex::deadline("test.try.deadline", Duration::ZERO, ()),
    )
    .await;
    check(
        "test.try.backpressure",
        AsyncMutex::backpressure("test.try.backpressure", ()),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn backpressure_keeps_the_writer_queued_across_waiting_spans() {
    let (capture, _guard) = capture();
    let lock = AsyncRwLock::backpressure("test.writer", 0);
    let first = lock.read().await;
    let holder = format!("{}:{}", file!(), line!() + 1);
    let last = lock.read().await;
    let caller = format!("{}:{}", file!(), line!() + 1);
    let write = lock.write();
    let release = async {
        drop(first);
        time::sleep(Duration::from_millis(2500)).await;
        assert!(lock.try_read().is_err());
        if TRACE_COMPILED_IN {
            assert_eq!(
                values(&capture.records(), "sync.outcome"),
                ["waiting", "waiting"]
            );
        }
        drop(last);
    };
    let (mut writer, ()) = tokio::join!(biased; write, release);
    *writer += 1;
    drop(writer);
    assert_eq!(*lock.read().await, 1);
    if TRACE_COMPILED_IN {
        assert_eq!(
            values(&capture.records(), "sync.outcome"),
            ["waiting", "waiting", "acquired"]
        );
        emit_rows("test.writer").await;
        let rows = capture.events_where(
            "sync",
            &[
                ("sync.kind", "async_rwlock_write"),
                ("sync.site", &caller),
                ("sync.blocked_by", &holder),
            ],
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].field("sync.contended"), Some("1"));
        assert_eq!(rows[0].field("sync.wait_us"), Some("2500000"));
    }
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_queued_writer_admits_readers_without_a_false_take() {
    let (capture, _guard) = capture();
    let lock = AsyncRwLock::backpressure("test.cancel.writer", ());
    let _reader = lock.read().await;
    assert!(
        time::timeout(Duration::from_millis(5), lock.write())
            .await
            .is_err()
    );
    drop(lock.try_read().unwrap());
    if TRACE_COMPILED_IN {
        assert_eq!(values(&capture.records(), "sync.outcome"), ["cancelled"]);
        emit_rows("test.cancel.writer").await;
        let rows = capture.events_where("sync", &[("sync.kind", "async_rwlock_write")]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].field("sync.acquired"), Some("0"));
        assert_eq!(rows[0].field("sync.refused"), Some("0"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_deadline_writer_loses_to_expiry_even_when_the_reader_releases_before_repoll() {
    let (capture, _guard) = capture();
    let lock = AsyncRwLock::deadline("test.expiry", Duration::from_millis(10), ());
    let reader = lock.try_read().unwrap();
    let mut writer = std::pin::pin!(lock.write());
    tokio::select! {
        biased;
        _ = &mut writer => panic!("a reader still holds the lock"),
        () = std::future::ready(()) => {}
    }
    time::advance(Duration::from_millis(20)).await;
    drop(reader);
    assert_eq!(writer.await.unwrap_err().kind, Kind::AsyncRwLockWrite);
    let writer = lock.try_write().unwrap();
    assert_eq!(lock.try_read().unwrap_err().waited, Duration::ZERO);
    drop(writer);
    drop(lock.read().await.unwrap());
    if TRACE_COMPILED_IN {
        assert_eq!(values(&capture.records(), "sync.outcome"), ["refused"]);
    }
}

#[tokio::test]
async fn simultaneous_tries_always_name_the_winning_line() {
    let (capture, _guard) = capture();
    if !TRACE_COMPILED_IN {
        return;
    }
    const ROUNDS: usize = 1024;
    let start = std::sync::Barrier::new(2);
    let locks: Vec<_> = (0..ROUNDS)
        .map(|_| {
            let lock = Mutex::new("race.mutex", ());
            let rw = RwLock::new("race.rw", ());
            let asynchronous = Arc::new(AsyncMutex::backpressure("race.async", ()));
            let reads = AsyncRwLock::backpressure("race.reads", ());
            drop(lock.lock());
            drop(rw.read());
            drop(asynchronous.try_lock().unwrap());
            drop(reads.try_read().unwrap());
            (lock, rw, asynchronous, reads)
        })
        .collect();
    let race = || {
        for (lock, rw, asynchronous, reads) in &locks {
            start.wait();
            let a = lock.try_lock();
            let b = rw.try_write();
            let c = Arc::clone(asynchronous).try_lock_owned();
            let d = reads.try_write();
            start.wait();
            drop((a, b, c, d));
        }
    };
    thread::scope(|scope| {
        scope.spawn(race);
        race();
    });
    for name in ["race.mutex", "race.rw", "race.async", "race.reads"] {
        emit_rows(name).await;
        let rows = capture.events_where("sync", &[("sync.name", name)]);
        let refused: Vec<_> = rows
            .iter()
            .filter(|r| r.field("sync.refused") != Some("0"))
            .collect();
        assert_eq!(refused.len(), 1, "{name}: {rows:?}");
        assert_eq!(
            refused[0]
                .field("sync.refused")
                .unwrap()
                .parse::<usize>()
                .unwrap(),
            ROUNDS
        );
        assert_eq!(
            refused[0].field("sync.blocked_by"),
            refused[0].field("sync.site"),
            "{name}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn late_grants_are_refused_before_the_timer_tick() {
    let (capture, _guard) = capture();
    let limit = Duration::from_micros(100);
    let mutex = AsyncMutex::deadline("late.mutex", limit, ());
    let read = AsyncRwLock::deadline("late.read", limit, ());
    let write = AsyncRwLock::deadline("late.write", limit, ());
    let guards = (
        mutex.try_lock().unwrap(),
        read.try_write().unwrap(),
        write.try_read().unwrap(),
    );
    let release = async {
        time::advance(Duration::from_micros(600)).await;
        drop(guards);
    };
    let (m, r, w, ()) = tokio::join!(biased; mutex.lock(), read.read(), write.write(), release);
    for refused in [m.unwrap_err(), r.unwrap_err(), w.unwrap_err()] {
        assert_eq!(refused.waited, Duration::from_micros(600));
        if TRACE_COMPILED_IN {
            emit_rows(refused.name).await;
            let rows = capture.events_where(
                "sync",
                &[("sync.name", refused.name), ("sync.contended", "1")],
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].field("sync.refused"), Some("1"));
            assert_eq!(rows[0].field("sync.acquired"), Some("0"));
        }
    }
    drop(mutex.try_lock().unwrap());
    drop(read.try_write().unwrap());
    drop(write.try_write().unwrap());
}

#[tokio::test(start_paused = true)]
async fn cooperative_yields_do_not_count_as_lock_contention() {
    let (capture, _guard) = capture();
    tokio::spawn(async {
        let lock = AsyncMutex::backpressure("coop.mutex", ());
        let rw = AsyncRwLock::backpressure("coop.rw", ());
        for _ in 0..512 {
            drop(lock.lock().await);
            drop(rw.read().await);
            drop(rw.write().await);
        }
    })
    .await
    .unwrap();
    if TRACE_COMPILED_IN {
        emit_rows("coop.mutex").await;
        emit_rows("coop.rw").await;
        let rows = capture.events_where("sync", &[]);
        assert_eq!(rows.len(), 3);
        for row in rows {
            assert_eq!(row.field("sync.contended"), Some("0"));
            assert_eq!(row.field("sync.acquired"), Some("512"));
            assert_eq!(row.field("sync.blocked_by"), None);
        }
    }
}

#[tokio::test]
async fn closing_the_wait_span_is_part_of_the_hold() {
    struct SlowClose;
    impl<S> tracing_subscriber::Layer<S> for SlowClose
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    {
        fn on_close(&self, id: tracing::span::Id, cx: tracing_subscriber::layer::Context<'_, S>) {
            if cx.span(&id).unwrap().name() == "sync.wait" {
                thread::sleep(Duration::from_millis(10));
            }
        }
    }

    if !TRACE_COMPILED_IN {
        return;
    }
    drop(report());
    let capture = CaptureLayer::new();
    let _subscriber = tracing_subscriber::registry()
        .with(SlowClose)
        .with(capture.clone())
        .set_default();
    let lock = AsyncMutex::backpressure("test.close", ());
    let held = lock.lock().await;
    let caller = format!("{}:{}", file!(), line!() + 1);
    let waiter = lock.lock();
    let release = async {
        time::sleep(Duration::from_millis(5)).await;
        drop(held);
    };
    drop(tokio::join!(biased; waiter, release));
    emit_rows("test.close").await;
    let rows = capture.events_where("sync", &[("sync.site", &caller)]);
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0]
            .field("sync.hold_us")
            .unwrap()
            .parse::<u64>()
            .unwrap()
            >= 10_000
    );
    assert!(
        capture
            .records()
            .iter()
            .any(|r| r.field("sync.site") == Some(&caller) && r.field("sync.hold_ms").is_some())
    );
}

macro_rules! at_site {
    ($take:expr) => {
        (format!("{}:{}", file!(), line!()), $take)
    };
}

async fn check_handoff<A, B: Future, C: Future>(
    first: impl Fn() -> (String, A),
    queued: impl Fn() -> (String, B),
    arriving: impl Fn() -> (String, C),
    busy: impl Fn() -> (String, crate::Refused),
) {
    use std::task::{Context, Waker};

    for cancel in [false, true] {
        let (capture, _guard) = capture();
        let mut cx = Context::from_waker(Waker::noop());
        let (a, held) = first();
        let (b, second) = queued();
        let mut second = Box::pin(second);
        assert!(second.as_mut().poll(&mut cx).is_pending());
        drop(held);
        let (c, third) = arriving();
        let mut third = std::pin::pin!(third);
        assert!(third.as_mut().poll(&mut cx).is_pending());
        let (attempt, refused) = busy();
        assert_eq!(refused.waited, Duration::ZERO);
        assert!(capture.spans().is_empty());
        time::advance(Duration::from_millis(5)).await;
        if !cancel {
            assert!(second.as_mut().poll(&mut cx).is_ready());
        }
        drop(second);
        assert!(third.as_mut().poll(&mut cx).is_ready());
        if !TRACE_COMPILED_IN {
            assert!(capture.records().is_empty());
            continue;
        }

        let waits: Vec<_> = capture
            .records()
            .into_iter()
            .filter(|r| {
                matches!(
                    r,
                    Record::Span {
                        name: "sync.wait",
                        ..
                    }
                )
            })
            .collect();
        let outcome = if cancel { "cancelled" } else { "acquired" };
        assert_eq!(values(&waits, "sync.outcome"), [outcome, "acquired"]);
        assert_eq!(values(&waits, "sync.site"), [b.as_str(), c.as_str()]);
        assert_eq!(
            values(&waits, "sync.blocked_by"),
            [a.as_str(), "handing over"]
        );
        emit_rows(refused.name).await;
        let rows = capture.events_where("sync", &[("sync.name", refused.name)]);
        assert_eq!(rows.len(), 4);
        for (site, blocker, acquired, refused) in [
            (&b, a.as_str(), if cancel { "0" } else { "1" }, "0"),
            (&c, "handing over", "1", "0"),
            (&attempt, "handing over", "0", "1"),
        ] {
            let row = rows
                .iter()
                .find(|r| r.field("sync.site") == Some(site))
                .unwrap();
            assert_eq!(row.field("sync.blocked_by"), Some(blocker));
            assert_eq!(row.field("sync.contended"), Some("1"));
            assert_eq!(row.field("sync.acquired"), Some(acquired));
            assert_eq!(row.field("sync.refused"), Some(refused));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn backpressure_mutex_handoff_attributes_waits_and_busy_tries() {
    let lock = AsyncMutex::backpressure("handoff.mutex", ());
    check_handoff(
        || at_site!(lock.try_lock().unwrap()),
        || at_site!(lock.lock()),
        || at_site!(lock.lock()),
        || at_site!(lock.try_lock().unwrap_err()),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn deadline_mutex_handoff_attributes_waits_and_busy_tries() {
    let lock = Arc::new(AsyncMutex::deadline("handoff.mutex.deadline", SLICE, ()));
    check_handoff(
        || at_site!(Arc::clone(&lock).try_lock_owned().unwrap()),
        || at_site!(lock.lock()),
        || at_site!(lock.lock()),
        || at_site!(lock.try_lock().unwrap_err()),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn backpressure_rwlock_handoff_attributes_waits_and_busy_tries() {
    let lock = AsyncRwLock::backpressure("handoff.rw", ());
    check_handoff(
        || at_site!(lock.try_read().unwrap()),
        || at_site!(lock.write()),
        || at_site!(lock.read()),
        || at_site!(lock.try_read().unwrap_err()),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn deadline_rwlock_handoff_attributes_waits_and_busy_tries() {
    let lock = AsyncRwLock::deadline("handoff.rw.deadline", SLICE, ());
    check_handoff(
        || at_site!(lock.try_write().unwrap()),
        || at_site!(lock.write()),
        || at_site!(lock.write()),
        || at_site!(lock.try_write().unwrap_err()),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_writer_names_the_remaining_reader_in_either_release_order() {
    let lock = AsyncRwLock::backpressure("handoff.readers", ());
    for first_leaves in [false, true] {
        let (capture, _guard) = capture();
        let first = at_site!(lock.read().await);
        let second = at_site!(lock.read().await);
        let (leaving, (site, held)) = if first_leaves {
            (first, second)
        } else {
            (second, first)
        };
        drop(leaving);
        let release = async {
            time::advance(Duration::from_millis(5)).await;
            drop(held);
        };
        drop(tokio::join!(biased; lock.write(), release));
        if TRACE_COMPILED_IN {
            assert_eq!(
                values(&capture.records(), "sync.blocked_by"),
                [site.as_str()]
            );
            emit_rows("handoff.readers").await;
            let rows = capture.events_where("sync", &[("sync.kind", "async_rwlock_write")]);
            assert_eq!(values(&rows, "sync.blocked_by"), [site.as_str()]);
        }
    }
}
