use super::*;
use crate::{Backpressure, Refuse, Refused, Semaphore, TryAcquireError};

fn assert_row(row: &Record, fields: &[(&str, &str)]) {
    for (name, value) in fields {
        assert_eq!(row.field(name), Some(*value), "{name}");
    }
}

fn assert_refused(semaphore: &Semaphore<Refuse>, capacity: usize, depth: usize) {
    let Err(TryAcquireError::Refused(refused)) = semaphore.try_acquire() else {
        panic!("a full semaphore refuses");
    };
    let Refused { kind, waited, .. } = refused;
    assert_eq!(
        (kind, refused.capacity, refused.depth, waited),
        (Kind::Semaphore, capacity, depth, Duration::ZERO)
    );
}

#[tokio::test(start_paused = true)]
async fn a_permit_is_one_take_with_its_hold_and_never_a_span() {
    let (capture, _guard) = capture();
    let refusing = Semaphore::refusing("semaphore.permit.try", 3);
    let waiting = Semaphore::backpressure("semaphore.permit.wait", 1);
    let line = line!() + 1;
    let many = refusing.try_acquire_many(3).unwrap();
    let one = waiting.acquire().await.unwrap();
    time::advance(Duration::from_secs(90)).await;
    drop((many, one));
    assert!(capture.records().is_empty());
    if !TRACE_COMPILED_IN {
        return;
    }
    for (name, line) in [
        ("semaphore.permit.try", line),
        ("semaphore.permit.wait", line + 1),
    ] {
        let site = format!("{}:{line}", file!());
        assert_row(
            &row(&capture, name).await,
            &[
                ("sync.kind", "semaphore"),
                ("sync.site", &site),
                ("sync.acquired", "1"),
                ("sync.hold_us", "90000000"),
                ("sync.contended", "0"),
                ("sync.refused", "0"),
            ],
        );
    }
    assert!(capture.spans().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_full_acquire_waits_in_slices_until_a_permit_comes_back() {
    let (capture, _guard) = capture();
    let semaphore = Semaphore::backpressure("semaphore.full", 2);
    let first = semaphore.acquire().await.unwrap();
    let second = semaphore.acquire().await.unwrap();
    let line = line!() + 1;
    let waiting = semaphore.acquire();
    let (waited, ()) = tokio::join!(waiting, async {
        time::sleep(Duration::from_millis(2500)).await;
        if TRACE_COMPILED_IN {
            assert_eq!(values(&capture.records(), "sync.outcome"), ["waiting"; 2]);
        }
        drop(first);
    });
    drop((waited.unwrap(), second));
    if !TRACE_COMPILED_IN {
        assert!(capture.records().is_empty());
        return;
    }
    let records = capture.records();
    let site = format!("{}:{line}", file!());
    assert_eq!(values(&records, "sync.kind"), ["semaphore"; 3]);
    assert_eq!(values(&records, "sync.site"), [site.as_str(); 3]);
    assert_eq!(values(&records, "sync.capacity"), ["2"; 3]);
    assert_eq!(values(&records, "sync.depth"), ["2"; 3]);
    assert_eq!(
        values(&records, "sync.outcome"),
        ["waiting", "waiting", "acquired"]
    );
    emit_rows("semaphore.full").await;
    let rows = capture.events_where(
        "sync",
        &[("sync.name", "semaphore.full"), ("sync.site", &site)],
    );
    assert_eq!(rows.len(), 1);
    assert_row(
        &rows[0],
        &[
            ("sync.acquired", "1"),
            ("sync.contended", "1"),
            ("sync.wait_us", "2500000"),
        ],
    );
}

#[tokio::test(start_paused = true)]
async fn a_waiting_acquire_keeps_its_place_across_slices() {
    let semaphore = Semaphore::backpressure("semaphore.line", 1);
    let held = semaphore.acquire().await.unwrap();
    let order = std::cell::RefCell::new(Vec::new());
    let take = async |turn, after| {
        time::sleep(after).await;
        let permit = semaphore.acquire().await.unwrap();
        order.borrow_mut().push(turn);
        drop(permit);
    };
    tokio::join!(
        take(1, Duration::ZERO),
        take(2, Duration::from_millis(1500)),
        async {
            time::sleep(Duration::from_secs(5)).await;
            drop(held);
        }
    );
    assert_eq!(order.into_inner(), [1, 2]);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_acquire_leaves_the_line_and_counts_only_its_wait() {
    let (capture, _guard) = capture();
    let semaphore = Semaphore::backpressure("semaphore.leave", 1);
    let held = semaphore.acquire().await.unwrap();
    assert!(
        time::timeout(Duration::from_millis(10), semaphore.acquire())
            .await
            .is_err()
    );
    drop(held);
    assert_eq!(semaphore.available_permits(), 1);
    if TRACE_COMPILED_IN {
        assert_eq!(values(&capture.records(), "sync.outcome"), ["cancelled"]);
        emit_rows("semaphore.leave").await;
        let rows = capture.events_where("sync", &[("sync.name", "semaphore.leave")]);
        let row = rows
            .iter()
            .find(|row| row.field("sync.contended") == Some("1"))
            .unwrap();
        assert_row(row, &[("sync.acquired", "0"), ("sync.refused", "0")]);
    }
}

#[tokio::test(start_paused = true)]
async fn closing_ends_a_wait_as_closed() {
    let (capture, _guard) = capture();
    let semaphore = Semaphore::backpressure("semaphore.closed", 1);
    let held = semaphore.acquire().await.unwrap();
    assert!(!semaphore.is_closed());
    let (waited, ()) = tokio::join!(semaphore.acquire(), async {
        time::sleep(Duration::from_millis(20)).await;
        semaphore.close();
    });
    assert!(waited.is_err());
    assert!(semaphore.is_closed());
    drop(held);
    assert!(semaphore.acquire().await.is_err());
    if TRACE_COMPILED_IN {
        let records = capture.records();
        assert_eq!(values(&records, "sync.outcome"), ["closed"]);
        assert_eq!(values(&records, "sync.wait_ms"), ["20"]);
        emit_rows("semaphore.closed").await;
        let rows = capture.events_where("sync", &[("sync.name", "semaphore.closed")]);
        assert_eq!(rows.len(), 2);
        let row = rows
            .iter()
            .find(|row| row.field("sync.contended") == Some("1"))
            .unwrap();
        assert_row(row, &[("sync.acquired", "0"), ("sync.refused", "0")]);
    }
}

#[tokio::test(start_paused = true)]
async fn waiting_for_the_close_takes_no_permit_and_records_nothing() {
    let (capture, _guard) = capture();
    let semaphore = Semaphore::backpressure("semaphore.shutdown", 1);
    let pending = time::timeout(Duration::from_secs(3), semaphore.closed()).await;
    assert!(pending.is_err());
    let (closed, ()) = tokio::join!(
        biased;
        time::timeout(Duration::from_secs(3), semaphore.closed()),
        async {
            assert_eq!(semaphore.available_permits(), 1);
            semaphore.close();
        }
    );
    closed.expect("the close wakes its waiter");
    semaphore.closed().await;
    emit_rows("semaphore.shutdown").await;
    assert!(capture.records().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_refusal_adds_one_to_its_row_and_opens_no_span() {
    let (capture, _guard) = capture();
    let semaphore = Semaphore::refusing("semaphore.refuse", 1);
    let held = semaphore.try_acquire().unwrap();
    let line = line!() + 1;
    assert!(semaphore.try_acquire().is_err());
    assert_refused(&semaphore, 1, 1);
    drop(held);
    semaphore.close();
    assert!(matches!(
        semaphore.try_acquire(),
        Err(TryAcquireError::Closed(_))
    ));
    assert!(capture.records().is_empty());
    if TRACE_COMPILED_IN {
        emit_rows("semaphore.refuse").await;
        let site = format!("{}:{line}", file!());
        // The holder and the two refused lines: a try on a closed semaphore counts nowhere.
        assert_eq!(capture.records().len(), 3);
        let rows = capture.events_where(
            "sync",
            &[("sync.name", "semaphore.refuse"), ("sync.site", &site)],
        );
        assert_eq!(rows.len(), 1);
        assert_row(
            &rows[0],
            &[
                ("sync.refused", "1"),
                ("sync.acquired", "0"),
                ("sync.wait_us", "0"),
            ],
        );
    }
}

#[tokio::test]
async fn reading_the_free_permits_records_nothing() {
    let (capture, _guard) = capture();
    let semaphore = Semaphore::refusing("semaphore.read", 2);
    assert_eq!(semaphore.available_permits(), 2);
    assert_eq!(semaphore.capacity(), 2);
    emit_rows("semaphore.read").await;
    assert!(capture.records().is_empty());
}

#[test]
fn a_shrunk_semaphore_takes_back_held_permits_before_lending() {
    let semaphore = Semaphore::refusing("semaphore.shrink", 3);
    let [a, b, c] = [(); 3].map(|()| semaphore.try_acquire().unwrap());
    semaphore.resize(1);
    assert_eq!(semaphore.capacity(), 1);
    assert_refused(&semaphore, 1, 3);
    drop(a);
    assert_eq!(semaphore.available_permits(), 0);
    assert_refused(&semaphore, 1, 2);
    drop(b);
    assert_refused(&semaphore, 1, 1);
    drop(c);
    assert_eq!(semaphore.available_permits(), 1);
    let held = semaphore.try_acquire().unwrap();
    assert_refused(&semaphore, 1, 1);
    semaphore.resize(0);
    semaphore.resize(2);
    assert_eq!(semaphore.available_permits(), 1);
    let _second = semaphore.try_acquire().unwrap();
    assert_refused(&semaphore, 2, 2);
    drop(held);
    semaphore.resize(0);
    assert_refused(&semaphore, 0, 1);
}

#[tokio::test(start_paused = true)]
async fn a_split_permit_counts_each_part_as_a_take_held_since_the_first() {
    let (capture, _guard) = capture();
    let semaphore = Semaphore::<Backpressure>::backpressure("semaphore.split", 2);
    let held = semaphore.acquire_many(2).await.unwrap();
    let (mut whole, ()) = tokio::join!(async { semaphore.acquire_many(2).await.unwrap() }, async {
        time::sleep(Duration::from_millis(5)).await;
        drop(held);
    });
    emit_rows("semaphore.split").await;
    capture.clear();
    time::advance(Duration::from_millis(2)).await;
    let part = whole.split(1).unwrap();
    assert!(whole.split(2).is_none());
    drop(whole);
    assert_eq!(semaphore.available_permits(), 1);
    time::advance(Duration::from_millis(1)).await;
    drop(part);
    assert_eq!(semaphore.available_permits(), 2);
    assert!(capture.spans().is_empty());
    if TRACE_COMPILED_IN {
        assert_row(
            &row(&capture, "semaphore.split").await,
            &[
                ("sync.acquired", "2"),
                ("sync.contended", "1"),
                ("sync.hold_us", "5000"),
                ("sync.hold_max_us", "3000"),
            ],
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_merged_permit_ends_its_own_hold_and_returns_its_units_with_the_first() {
    let (capture, _guard) = capture();
    let semaphore = Semaphore::refusing("semaphore.merge", 5);
    let [mut whole, part] = [2, 3].map(|units| semaphore.try_acquire_many(units).unwrap());
    time::advance(Duration::from_millis(1)).await;
    whole.merge(part);
    assert_eq!(semaphore.available_permits(), 0);
    time::advance(Duration::from_millis(2)).await;
    drop(whole);
    assert_eq!(semaphore.available_permits(), 5);
    assert!(capture.records().is_empty());
    if TRACE_COMPILED_IN {
        assert_row(
            &row(&capture, "semaphore.merge").await,
            &[
                ("sync.acquired", "2"),
                ("sync.hold_us", "4000"),
                ("sync.hold_max_us", "3000"),
            ],
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_forgotten_permit_is_one_take_and_never_comes_back() {
    let (capture, _guard) = capture();
    let semaphore = Semaphore::refusing("semaphore.forget", 1);
    let lost = semaphore.try_acquire().unwrap();
    time::advance(Duration::from_millis(1)).await;
    lost.forget();
    assert_eq!(semaphore.available_permits(), 0);
    if TRACE_COMPILED_IN {
        assert_row(
            &row(&capture, "semaphore.forget").await,
            &[("sync.acquired", "1"), ("sync.hold_us", "1000")],
        );
    }
    assert_refused(&semaphore, 1, 1);
}

#[tokio::test(start_paused = true)]
async fn a_cooperative_yield_is_not_a_full_semaphore() {
    let (capture, _guard) = capture();
    tokio::spawn(async {
        let semaphore = Semaphore::backpressure("semaphore.coop", 1);
        for _ in 0..512 {
            // Shifts each take against the budget, so some take meets its last unit.
            tokio::task::coop::consume_budget().await;
            drop(semaphore.acquire().await.unwrap());
        }
    })
    .await
    .unwrap();
    if TRACE_COMPILED_IN {
        assert_row(
            &row(&capture, "semaphore.coop").await,
            &[("sync.acquired", "512"), ("sync.contended", "0")],
        );
    }
}
