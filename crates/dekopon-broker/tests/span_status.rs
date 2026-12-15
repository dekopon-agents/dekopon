#![allow(clippy::unwrap_used, clippy::disallowed_methods)]

use dekopon_capability::InvocationOutcome;
use dekopon_test_support::{CaptureLayer, Record};
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

#[path = "common/http_probe.rs"]
mod http_probe;

use http_probe::{http_probe_broker, invoke_as_caller, request};

fn span_records(captured: &CaptureLayer, span: &str) -> Vec<Record> {
    captured
        .records()
        .into_iter()
        .filter(|record| matches!(record, Record::Span { name, .. } if *name == span))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_the_policy_refuses_leaves_the_tool_call_unmarked_with_its_reason() {
    let captured = CaptureLayer::workspace();
    tracing_subscriber::registry().with(captured.clone()).init();
    let broker = http_probe_broker("127.0.0.1:9").await;
    let result = invoke_as_caller(
        &broker,
        request(
            "refused-fetch",
            "http-probe.fetch",
            serde_json::json!({"uri": "http://127.0.0.1:10/", "method": "GET"}),
        ),
    )
    .await
    .expect("invocation");
    assert_eq!(result.result.outcome, InvocationOutcome::Failed);
    assert_eq!(result.result.error.as_deref(), Some("denied"));

    let execute = span_records(&captured, "broker.execute");
    assert!(
        execute
            .iter()
            .any(|record| record.field("outcome") == Some("failed")),
        "{execute:?}"
    );
    assert!(
        execute
            .iter()
            .any(|record| record.field("error") == Some("denied")),
        "{execute:?}"
    );
    let request = span_records(&captured, "http.request");
    assert!(
        request
            .iter()
            .any(|record| record.field("outcome") == Some("denied")),
        "{request:?}"
    );
    for record in execute.iter().chain(&request) {
        assert_eq!(record.field("otel.status_code"), None, "{record:?}");
    }
}
