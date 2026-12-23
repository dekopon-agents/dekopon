use crate::tests::*;

pub(crate) async fn wait_for_events(
    capture: &dekopon_test_support::CaptureLayer,
    fields: &[(&str, &str)],
    count: usize,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while capture.events_where("dekopon_gatewayd", fields).len() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{count} events with {fields:?}"));
}

// Call it with no request in flight: the step would trip that request's own time limit.
pub(crate) async fn step_clock(by: Duration) {
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}
