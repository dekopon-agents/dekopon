#![cfg(test)]
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use dekopon_capability::HttpConstraints;
use dekopon_http_host::{BufferedHttpClient, HttpHostCeilings, Request};
use dekopon_test_support::{ExportedSpans, LoopbackServer};
use opentelemetry::trace::Status;

fn client(authorities: &[&str], max_requests: u32) -> BufferedHttpClient {
    with_timeout(authorities, max_requests, Duration::from_secs(5))
}

fn with_timeout(authorities: &[&str], max_requests: u32, timeout: Duration) -> BufferedHttpClient {
    BufferedHttpClient::authorized(
        HttpConstraints {
            allowed_hosts: authorities.iter().map(|&host| host.to_owned()).collect(),
            propagate_trace: false,
            allowed_methods: vec!["GET".to_owned()],
            max_requests,
            max_request_bytes: 64 * 1024,
            max_response_bytes: 64 * 1024,
            allow_plaintext_loopback: true,
            request_templates: Vec::new(),
            signed_download: None,
        },
        HttpHostCeilings::default(),
        timeout,
    )
    .expect("authorized fixture client")
}

fn get(authority: &str) -> Request {
    Request {
        method: "GET".to_owned(),
        uri: format!("http://{authority}/"),
        headers: Vec::new(),
        body: Vec::new(),
    }
}

#[tokio::test]
async fn a_server_error_or_a_dropped_connection_marks_the_request_and_a_404_does_not() {
    for (response, marked) in [
        (
            &b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n"[..],
            true,
        ),
        (&b""[..], true),
        (
            &b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n"[..],
            false,
        ),
        (
            &b"HTTP/1.1 600 Unassigned\r\ncontent-length: 0\r\n\r\n"[..],
            false,
        ),
    ] {
        let (exported, _guard) = ExportedSpans::install();
        let server = LoopbackServer::once(response);
        let authority = server.authority().to_owned();
        let result = client(&[&authority], 1).send(get(&authority)).await;
        server.join();
        let expected = if marked {
            Status::error("")
        } else {
            Status::Unset
        };
        assert_eq!(exported.statuses("http.request"), [expected], "{result:?}");
        let span = exported
            .find("http.request", &[])
            .expect("HTTP request span");
        assert_eq!(span.span_kind, opentelemetry::trace::SpanKind::Client);
    }
}

#[tokio::test]
async fn a_request_abandoned_at_the_deadline_is_marked_and_the_answered_one_is_not() {
    let (exported, _guard) = ExportedSpans::install();
    let answered = LoopbackServer::once(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
    let stalled = LoopbackServer::stalled();
    let mut client = client(&[answered.authority(), stalled.authority()], 2);
    client
        .send(get(answered.authority()))
        .await
        .expect("the first request is answered");
    answered.join();
    // The invocation's deadline drops the second request while the server is still silent.
    tokio::time::timeout(
        Duration::from_millis(300),
        client.send(get(stalled.authority())),
    )
    .await
    .expect_err("the stalled request is still waiting");
    drop(client);
    assert_eq!(
        exported.statuses("http.request"),
        [Status::Unset, Status::error("")]
    );
}

#[tokio::test]
async fn requests_distinguish_an_answer_a_transport_failure_a_timeout_and_an_abandoned_call() {
    let (spans, _guard) = ExportedSpans::install();
    for (response, word) in [
        ("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", "succeeded"),
        ("", "failed"),
    ] {
        let server = LoopbackServer::once(response.as_bytes());
        let result = client(&[server.authority()], 1)
            .send(get(server.authority()))
            .await;
        server.join();
        assert_eq!(result.is_ok(), !response.is_empty());
        spans.assert_outcome("http.request", word);
    }
    for (budget, word) in [(100, "timed_out"), (5000, "outcome_unknown")] {
        let server = LoopbackServer::stalled();
        let mut client = with_timeout(&[server.authority()], 1, Duration::from_millis(budget));
        let result = tokio::time::timeout(
            Duration::from_millis(500),
            client.send(get(server.authority())),
        )
        .await;
        assert_eq!(result.is_err(), budget == 5000);
        spans.assert_outcome("http.request", word);
    }
}

#[tokio::test]
async fn a_buffered_response_past_the_memory_budget_reports_the_limit() {
    use dekopon_http_host::{BodyRefused, ErrorCode};
    let (spans, _guard) = ExportedSpans::install();
    let server = LoopbackServer::once(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    let mut client = client(&[server.authority()], 1);
    client.set_body_reserve(std::sync::Arc::new(|_| Err(BodyRefused)));
    let error = client
        .send(get(server.authority()))
        .await
        .expect_err("the body reserve refused the response");
    assert_eq!(error.code, ErrorCode::Internal);
    spans.assert_outcome("http.request", "over_limit");
    spans.clear();
    assert_eq!(
        client
            .send(get(server.authority()))
            .await
            .expect_err("the first request used the only call")
            .code,
        ErrorCode::HostCallLimit
    );
    spans.assert_outcome("http.request", "over_limit");
    server.join();
}

#[tokio::test]
async fn an_unusable_login_is_a_fault_with_its_own_reason() {
    use dekopon_http_host::{ErrorCode, HostLogins, LoginRefusal, UnusableLogin};
    let (spans, _guard) = ExportedSpans::install();
    let (logins, mut requests) = HostLogins::queue(vec![]);
    let mut client = client(&["example.test"], 1).with_host_logins(logins);
    let mut request = get("example.test");
    request.uri = "https://example.test/".to_owned();
    let (result, ()) = tokio::join!(client.send(request), async {
        requests
            .recv()
            .await
            .expect("the request asks for a login")
            .answer(Err(LoginRefusal::Failed(UnusableLogin {
                code: "login-failed",
                detail: None,
            })));
    });
    assert_eq!(
        result.expect_err("login unavailable").code,
        ErrorCode::Internal
    );
    spans.assert_outcome("http.request", "failed");
    assert!(
        spans
            .find("http.request", &[("error.type", "login-failed")])
            .is_some()
    );
}
