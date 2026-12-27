#![cfg(test)]

mod broker;
mod credentials;
mod memories;
mod policy_decisions;
mod storage_retention;
mod watch_probe;

use dekopon_test_support::{CaptureLayer, Record};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::layer::SubscriberExt as _;

fn audit_capture() -> (CaptureLayer, DefaultGuard) {
    let capture = CaptureLayer::new();
    let guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    (capture, guard)
}

fn audit_records(capture: &CaptureLayer, key: (&str, &str)) -> Vec<Record> {
    capture
        .events_where("dekopon_broker::audit", &[key])
        .into_iter()
        .filter(|record| {
            matches!(
                record.field("audit.event"),
                Some("broker.decision" | "broker.execution")
            )
        })
        .collect()
}
