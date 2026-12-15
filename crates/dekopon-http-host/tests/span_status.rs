#![allow(clippy::disallowed_methods)]

use std::time::Duration;

use dekopon_capability::HttpConstraints;
use dekopon_http_host::{BufferedHttpClient, HttpHostCeilings, Request};
use dekopon_test_support::{CaptureLayer, LoopbackServer, Record};
use tracing_subscriber::layer::SubscriberExt as _;

#[tokio::test]
async fn a_server_error_or_a_dropped_connection_marks_the_request_and_a_404_does_not() {
    let captured = CaptureLayer::workspace();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));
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
    ] {
        captured.clear();
        let server = LoopbackServer::once(response);
        let authority = server.authority().to_owned();
        let mut client = BufferedHttpClient::authorized(
            HttpConstraints {
                allowed_hosts: vec![authority.clone()],
                propagate_trace: false,
                allowed_methods: vec!["GET".to_owned()],
                max_requests: 1,
                max_request_bytes: 64 * 1024,
                max_response_bytes: 64 * 1024,
                allow_plaintext_loopback: true,
                request_templates: Vec::new(),
                signed_download: None,
            },
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("authorized fixture client");
        let result = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await;
        server.join();
        let spans = captured
            .records()
            .into_iter()
            .filter(|record| {
                matches!(
                    record,
                    Record::Span {
                        name: "http.request",
                        ..
                    }
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            spans
                .iter()
                .any(|record| record.field("otel.status_code") == Some("error")),
            marked,
            "{result:?} {spans:?}"
        );
    }
}
