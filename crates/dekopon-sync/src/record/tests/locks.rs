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
    assert_eq!(zero.lock().await.unwrap_err().waited, Duration::ZERO);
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
