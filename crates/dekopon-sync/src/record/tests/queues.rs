use std::{
    pin::pin,
    task::{Context, Waker},
};

use super::*;
use crate::Queue;
use tokio::sync::mpsc::error::{SendError, TrySendError};

#[tokio::test(start_paused = true)]
async fn residence_counts_at_receive_on_the_sending_line_without_a_span() {
    let (capture, _guard) = capture();
    let (sender, mut receiver) = Queue::backpressure("test.residence", 2);
    let site = format!("{}:{}", file!(), line!() + 1);
    sender.send(1).await.unwrap();
    time::advance(Duration::from_millis(20)).await;
    emit_rows("test.residence").await;
    assert!(capture.records().is_empty());
    assert_eq!(receiver.recv().await, Some(1));
    assert!(time::timeout(SLICE, receiver.recv()).await.is_err());
    assert!(capture.spans().is_empty());
    if TRACE_COMPILED_IN {
        let event = row(&capture, "test.residence").await;
        assert_eq!(event.field("sync.kind"), Some("queue"));
        assert_eq!(event.field("sync.site"), Some(site.as_str()));
        assert_eq!(event.field("sync.acquired"), Some("1"));
        assert_eq!(event.field("sync.contended"), Some("0"));
        assert_eq!(event.field("sync.hold_us"), Some("20000"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_full_queue_records_depth_and_separates_wait_from_residence() {
    let (capture, _guard) = capture();
    let (sender, mut receiver) = Queue::backpressure("test.full", 2);
    for value in 0..2 {
        sender.send(value).await.unwrap();
    }
    let site = format!("{}:{}", file!(), line!() + 1);
    let send = sender.send(2);
    let (sent, first) = tokio::join!(biased; send, async {
        time::sleep(SPAN_FLOOR).await;
        receiver.recv().await
    });
    sent.unwrap();
    assert_eq!(first, Some(0));
    assert_eq!(receiver.try_recv().unwrap(), 1);
    time::advance(Duration::from_millis(5)).await;
    assert_eq!(receiver.recv().await, Some(2));
    let records = capture.records();
    if !TRACE_COMPILED_IN {
        assert!(records.is_empty());
        return;
    }
    assert!(records.iter().all(|r| matches!(
        r,
        Record::Span {
            name: "sync.wait",
            ..
        }
    )));
    assert_eq!(values(&records, "sync.kind"), ["queue"]);
    assert_eq!(values(&records, "sync.site"), [site.as_str()]);
    assert_eq!(values(&records, "sync.capacity"), ["2"]);
    assert_eq!(values(&records, "sync.depth"), ["2"]);
    assert_eq!(values(&records, "sync.outcome"), ["acquired"]);
    emit_rows("test.full").await;
    let rows = capture.events_where("sync", &[("sync.site", &site)]);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].field("sync.acquired"), Some("1"));
    assert_eq!(rows[0].field("sync.contended"), Some("1"));
    assert_eq!(rows[0].field("sync.wait_us"), Some("1000"));
    assert_eq!(rows[0].field("sync.hold_us"), Some("5000"));
}

#[tokio::test(start_paused = true)]
async fn a_blocked_send_reports_each_second_until_it_succeeds() {
    let (capture, _guard) = capture();
    let (sender, mut receiver) = Queue::backpressure("test.slices", 1);
    sender.send(0).await.unwrap();
    let (sent, ()) = tokio::join!(biased; sender.send(1), async {
        for seconds in 1..=3 {
            time::sleep(if seconds == 1 { SLICE + Duration::from_millis(50) } else { SLICE }).await;
            if TRACE_COMPILED_IN {
                assert_eq!(values(&capture.records(), "sync.outcome"), vec!["waiting"; seconds]);
            }
        }
        assert_eq!(receiver.recv().await, Some(0));
    });
    sent.unwrap();
    assert_eq!(receiver.recv().await, Some(1));
    if TRACE_COMPILED_IN {
        assert_eq!(
            values(&capture.records(), "sync.outcome"),
            ["waiting", "waiting", "waiting", "acquired"]
        );
        emit_rows("test.slices").await;
        let rows = capture.events_where("sync", &[("sync.contended", "1")]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].field("sync.wait_us"), Some("3050000"));
        assert_eq!(rows[0].field("sync.acquired"), Some("1"));
    }
}

#[tokio::test(start_paused = true)]
async fn trace_slices_preserve_fifo_even_when_the_second_sender_polls_first() {
    let (_capture, _guard) = capture();
    let (sender, mut receiver) = Queue::backpressure("test.fifo", 1);
    sender.send(0).await.unwrap();
    let other = sender.clone();
    let mut first = pin!(sender.send(1));
    let mut second = pin!(other.send(2));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    for delay in [SPAN_FLOOR, SLICE, SLICE, SLICE] {
        time::advance(delay).await;
        assert!(second.as_mut().poll(&mut cx).is_pending());
        assert!(first.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(receiver.recv().await, Some(0));
    assert!(second.as_mut().poll(&mut cx).is_pending());
    first.await.unwrap();
    assert_eq!(receiver.recv().await, Some(1));
    second.await.unwrap();
    assert_eq!(receiver.recv().await, Some(2));
}

#[tokio::test(start_paused = true)]
async fn an_outer_timeout_cancels_only_the_blocked_send() {
    let (capture, _guard) = capture();
    let (sender, mut receiver) = Queue::backpressure("test.timeout", 1);
    sender.send(0).await.unwrap();
    assert!(
        time::timeout(Duration::from_millis(10), sender.send(1))
            .await
            .is_err()
    );
    if TRACE_COMPILED_IN {
        assert_eq!(values(&capture.records(), "sync.outcome"), ["cancelled"]);
        let event = row(&capture, "test.timeout").await;
        assert_eq!(event.field("sync.acquired"), Some("0"));
        assert_eq!(event.field("sync.refused"), Some("0"));
        assert_eq!(event.field("sync.contended"), Some("1"));
        assert_eq!(event.field("sync.wait_us"), Some("10000"));
    }
    assert_eq!(receiver.recv().await, Some(0));
    sender.send(2).await.unwrap();
    assert_eq!(receiver.recv().await, Some(2));
}

#[tokio::test(start_paused = true)]
async fn closing_a_full_queue_ends_the_wait_without_a_take_or_refusal() {
    let (capture, _guard) = capture();
    let (sender, mut receiver) = Queue::backpressure("test.closed", 1);
    sender.send(0).await.unwrap();
    let (sent, ()) = tokio::join!(biased; sender.send(1), async {
        time::sleep(Duration::from_millis(2)).await;
        receiver.close();
    });
    assert_eq!(sent, Err(SendError(1)));
    assert_eq!(sender.send(2).await, Err(SendError(2)));
    if TRACE_COMPILED_IN {
        assert_eq!(values(&capture.records(), "sync.outcome"), ["closed"]);
        let event = row(&capture, "test.closed").await;
        assert_eq!(event.field("sync.acquired"), Some("0"));
        assert_eq!(event.field("sync.refused"), Some("0"));
        assert_eq!(event.field("sync.contended"), Some("1"));
        assert_eq!(event.field("sync.wait_us"), Some("2000"));
    }
    assert_eq!(receiver.recv().await, Some(0));
    assert_eq!(receiver.recv().await, None);
}

#[tokio::test(start_paused = true)]
async fn immediate_refusals_count_only_full_attempts_at_each_call_site() {
    let (capture, _guard) = capture();
    let (sender, mut receiver) = Queue::refusing("test.refuse", 0);
    let sent = format!("{}:{}", file!(), line!() + 1);
    sender.try_send(0).unwrap();
    let full = format!("{}:{}", file!(), line!() + 1);
    assert_eq!(sender.try_send(1), Err(TrySendError::Full(1)));
    let reserved = format!("{}:{}", file!(), line!() + 1);
    let result = sender.try_reserve();
    assert!(matches!(result, Err(TrySendError::Full(()))));
    receiver.close();
    assert_eq!(sender.try_send(2), Err(TrySendError::Closed(2)));
    assert!(matches!(
        sender.try_reserve(),
        Err(TrySendError::Closed(()))
    ));
    emit_rows("test.refuse").await;
    assert!(capture.spans().is_empty());
    if TRACE_COMPILED_IN {
        let rows = capture.events_where("sync", &[("sync.name", "test.refuse")]);
        assert_eq!(rows.len(), 2);
        for site in [full, reserved] {
            let event = rows
                .iter()
                .find(|r| r.field("sync.site") == Some(&site))
                .unwrap();
            assert_eq!(event.field("sync.refused"), Some("1"));
            assert_eq!(event.field("sync.acquired"), Some("0"));
            assert_eq!(event.field("sync.contended"), Some("1"));
            assert_eq!(event.field("sync.wait_us"), Some("0"));
        }
        capture.clear();
    }
    time::advance(SLICE).await;
    drop(receiver);
    assert!(capture.spans().is_empty());
    if TRACE_COMPILED_IN {
        let event = row(&capture, "test.refuse").await;
        assert_eq!(event.field("sync.site"), Some(sent.as_str()));
        assert_eq!(event.field("sync.acquired"), Some("1"));
        assert_eq!(event.field("sync.hold_us"), Some("1000000"));
    }
}

#[tokio::test(start_paused = true)]
async fn a_slot_starts_residence_only_when_sent() {
    let (capture, _guard) = capture();
    let (sender, mut receiver) = Queue::refusing("test.slot", 1);
    drop(sender.try_reserve().unwrap());
    let slot = sender.try_reserve().unwrap();
    time::advance(SLICE).await;
    emit_rows("test.slot").await;
    assert!(capture.records().is_empty());
    let site = format!("{}:{}", file!(), line!() + 1);
    slot.send(1);
    time::advance(Duration::from_millis(3)).await;
    assert_eq!(receiver.try_recv().unwrap(), 1);
    assert!(capture.spans().is_empty());
    if TRACE_COMPILED_IN {
        let event = row(&capture, "test.slot").await;
        assert_eq!(event.field("sync.site"), Some(site.as_str()));
        assert_eq!(event.field("sync.acquired"), Some("1"));
        assert_eq!(event.field("sync.hold_us"), Some("3000"));
    }
}
