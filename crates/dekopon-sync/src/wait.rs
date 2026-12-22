use std::{future::poll_fn, pin::pin};

use crate::record::{Kind, Primitive, TRACE_COMPILED_IN, async_now};

#[track_caller]
pub fn wait<F: Future>(name: &'static str, future: F) -> impl Future<Output = F::Output> {
    let take = Primitive {
        name,
        kind: Kind::Wait,
        hold_threshold: None,
    }
    .take(async_now);
    async move {
        if !TRACE_COMPILED_IN {
            return future.await;
        }
        let mut future = pin!(future);
        let mut timer = pin!(None);
        let mut waiting = None;
        poll_fn(|cx| {
            let result = future.as_mut().poll(cx);
            if result.is_pending() {
                let wait = waiting.get_or_insert_with(|| take.wait(None, async_now()));
                wait.poll_timer(timer.as_mut(), cx);
            } else {
                take.ready(waiting.take().map(crate::record::Wait::acquired));
            }
            result
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_test_support::{CaptureLayer, Record};
    use std::future::ready;
    use tokio::sync::oneshot;
    use tracing_subscriber::prelude::*;

    fn capture() -> (CaptureLayer, tracing::subscriber::DefaultGuard) {
        let capture = CaptureLayer::new();
        let guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        (capture, guard)
    }

    fn assert_wait(capture: &CaptureLayer, outcome: Option<&str>) {
        let records = capture.records();
        if !TRACE_COMPILED_IN {
            assert!(records.is_empty());
            return;
        }
        assert!(records.iter().all(|record| matches!(
            record,
            Record::Span {
                name: "sync.wait",
                ..
            }
        )));
        assert_eq!(records.len(), if outcome.is_some() { 3 } else { 1 });
        assert_eq!(records[0].field("sync.name"), Some("test.reply"));
        assert_eq!(records[0].field("sync.kind"), Some("wait"));
        assert_eq!(records[0].field("sync.capacity"), None);
        assert_eq!(records[0].field("sync.depth"), None);
        assert_eq!(
            records.iter().find_map(|r| r.field("sync.outcome")),
            outcome
        );
        assert_eq!(
            records.iter().any(|r| r.field("sync.wait_ms").is_some()),
            outcome.is_some()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ready_future_records_nothing() {
        let (capture, _guard) = capture();
        assert_eq!(wait("test.reply", ready(42)).await, 42);
        assert!(capture.records().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn pending_oneshot_records_one_wait_until_sent() {
        let (capture, _guard) = capture();
        let (send, receive) = oneshot::channel();
        let mut reply = pin!(wait("test.reply", receive));
        tokio::select! {
            biased;
            _ = &mut reply => panic!("reply arrived before send"),
            () = tokio::time::sleep(crate::record::SPAN_FLOOR) => {}
        }
        for _ in 0..2 {
            tokio::select! {
                biased;
                _ = &mut reply => panic!("reply arrived before send"),
                () = ready(()) => assert_wait(&capture, None),
            }
        }
        send.send(Err::<(), _>(42)).unwrap();
        assert_eq!(reply.await.unwrap(), Err(42));
        assert_wait(&capture, Some("acquired"));
    }

    #[tokio::test(start_paused = true)]
    async fn losing_select_cancels_the_pending_wait() {
        let (capture, _guard) = capture();
        let (send, receive) = oneshot::channel::<()>();
        tokio::select! {
            biased;
            _ = wait("test.reply", receive) => panic!("reply arrived before send"),
            () = tokio::time::sleep(crate::record::SPAN_FLOOR) => {}
        }
        assert!(send.is_closed());
        assert_wait(&capture, Some("cancelled"));
    }
}
