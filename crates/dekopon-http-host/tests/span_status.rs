#![cfg(test)]
#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use dekopon_capability::HttpConstraints;
use dekopon_http_host::{BufferedHttpClient, HttpHostCeilings, Request};
use dekopon_test_support::{ExportedSpans, LoopbackServer};
use opentelemetry::trace::Status;

fn client(authorities: &[&str], max_requests: u32) -> BufferedHttpClient {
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
        Duration::from_secs(5),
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
