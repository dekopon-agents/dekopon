#![cfg(test)]
#![allow(clippy::disallowed_types, reason = "tests and examples use raw locks")]
#![allow(clippy::unwrap_used, clippy::disallowed_methods)]

use std::sync::OnceLock;

use dekopon_capability::InvocationOutcome;
use dekopon_test_support::{CaptureLayer, ExportedSpans, LoopbackServer, Record};
use opentelemetry::trace::Status;
use tokio::sync::Mutex;
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

#[path = "common/http_probe.rs"]
mod http_probe;

use http_probe::{http_probe_broker, invoke_as_caller, request};

static SEQUENTIAL: Mutex<()> = Mutex::const_new(());

/// Captures both the tracing fields and the status the OpenTelemetry exporter derives from them.
fn install() -> (CaptureLayer, ExportedSpans) {
    static INSTALLED: OnceLock<(CaptureLayer, ExportedSpans)> = OnceLock::new();
    let (captured, exported) = INSTALLED.get_or_init(|| {
        let captured = CaptureLayer::workspace();
        let exported = ExportedSpans::default();
        tracing_subscriber::registry()
            .with(captured.clone())
            .with(exported.layer())
            .init();
        (captured, exported)
    });
    captured.clear();
    exported.clear();
    (captured.clone(), exported.clone())
}

fn span_records(captured: &CaptureLayer, span: &str) -> Vec<Record> {
    captured
        .records()
        .into_iter()
        .filter(|record| matches!(record, Record::Span { name, .. } if *name == span))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_the_policy_refuses_leaves_the_tool_call_unmarked_with_its_reason() {
    let _sequential = SEQUENTIAL.lock().await;
    let (captured, exported) = install();
    let broker = http_probe_broker("127.0.0.1:9").await;
    let result = invoke_as_caller(
        &broker,
        request(
            "refused-fetch",
            "http-probe.fetch",
            serde_json::json!({
                "uri": "http://127.0.0.1:9/reply?query=private",
                "method": "POST",
                "headers": [{"name": "x-private", "value": "private-header"}],
                "body": "private-body",
                "catchError": true
            }),
        ),
    )
    .await
    .expect("invocation");
    assert_eq!(result.result.outcome, InvocationOutcome::Denied);
    assert_eq!(result.result.error.as_deref(), Some("denied"));
    assert_eq!(result.result.exit_status, None);
    assert_eq!(
        result.result.detail.unwrap().message,
        "POST /reply: HTTP method is not authorized for this invocation"
    );

    let execute = span_records(&captured, "broker.execute");
    for (field, value) in [("outcome", "refused_by_policy"), ("error", "denied")] {
        assert!(
            execute
                .iter()
                .any(|record| record.field(field) == Some(value)),
            "{field}={value}: {execute:?}"
        );
    }
    let request = span_records(&captured, "http.request");
    assert!(
        request
            .iter()
            .any(|record| record.field("error.type") == Some("denied")),
        "{request:?}"
    );
    for name in ["broker.execute", "provider.invoke", "http.request"] {
        exported.assert_outcome(name, "refused_by_policy");
    }
    let events = captured.events_where(
        "dekopon_broker::audit",
        &[("audit.event", "broker.execution")],
    );
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("outcome"), Some("Denied"));
    assert_eq!(exported.statuses("broker.execute"), [Status::Unset]);
    assert_eq!(exported.statuses("http.request"), [Status::Unset]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_response_over_the_configured_limit_leaves_the_tool_call_unmarked() {
    let _sequential = SEQUENTIAL.lock().await;
    let (captured, exported) = install();
    let body = "x".repeat(70_000);
    let server = LoopbackServer::once(
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    );
    let authority = server.authority().to_owned();
    let broker = http_probe_broker(&authority).await;
    let result = invoke_as_caller(
        &broker,
        request(
            "oversized-fetch",
            "http-probe.fetch",
            serde_json::json!({"uri": format!("http://{authority}/"), "method": "GET"}),
        ),
    )
    .await
    .expect("invocation");
    server.join();
    assert_eq!(result.result.outcome, InvocationOutcome::Failed);
    for name in ["broker.execute", "provider.invoke", "http.request"] {
        exported.assert_outcome(name, "over_limit");
    }
    let execute = span_records(&captured, "broker.execute");
    assert!(
        execute.iter().any(|record| record.field("error").is_some()),
        "the reason stays on the span: {execute:?}"
    );
    assert_eq!(
        exported.statuses("broker.execute"),
        [Status::Unset],
        "{:?}",
        result.result
    );
    assert_eq!(exported.statuses("http.request"), [Status::Unset]);
}
