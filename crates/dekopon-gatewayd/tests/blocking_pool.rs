#![cfg(unix)]
#![allow(clippy::disallowed_methods, clippy::unwrap_used)]

use dekopon_concurrency::{Pool, offload};
use dekopon_test_support::{CaptureLayer, Record};
use tokio::sync::oneshot;
use tracing_subscriber::prelude::*;

#[test]
fn gateway_trace_filter_keeps_the_blocking_wait_under_the_session() {
    let capture = CaptureLayer::new();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone().with_filter(
            tracing_subscriber::EnvFilter::try_new(dekopon_gatewayd::OTEL_TRACE_FILTER).unwrap(),
        ))
        .set_default();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    Pool::install("gatewayd.blocking", 1);
    runtime.block_on(async {
        let (release, released) = oneshot::channel();
        let first = offload(move || released.blocking_recv().unwrap());
        let session = tracing::info_span!(target: "gateway", "gateway.session");
        let queued = session.in_scope(|| offload(|| ()));
        release.send(()).unwrap();
        first.await.unwrap();
        queued.await.unwrap();
    });
    let records = capture.records();
    let wait = records
        .iter()
        .find(|record| {
            matches!(
                record,
                Record::Span {
                    name: "sync.wait",
                    ..
                }
            )
        })
        .expect("the OTLP filter retains sync.wait");
    assert_eq!(wait.parent(), Some("gateway.session"));
    assert_eq!(wait.field("sync.name"), Some("gatewayd.blocking"));
}
