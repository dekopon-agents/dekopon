#![allow(clippy::disallowed_methods)]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use dekopon_capability::{ChatSlot, ChatSlotValues, HttpConstraints, RequestTemplate};
use dekopon_http_host::{BufferedHttpClient, ErrorCode, Header, HttpHostCeilings, Request};
use dekopon_test_support::{CaptureLayer, LoopbackServer};
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

#[tokio::test]
async fn http_span_carries_evidence_fields_and_no_payload() {
    let captured = CaptureLayer::workspace();
    tracing_subscriber::registry().with(captured.clone()).init();

    let server = LoopbackServer::once(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok");
    let authority = server.authority().to_owned();
    let mut client = BufferedHttpClient::authorized(
        HttpConstraints {
            allowed_hosts: vec![authority.clone()],
            propagate_trace: false,
            allowed_methods: vec!["POST".to_owned()],
            max_requests: 2,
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

    let response = client
        .send(Request {
            method: "POST".to_owned(),
            uri: format!("http://{authority}/TRACED_PATH?TRACED_QUERY=1"),
            headers: vec![Header {
                name: "x-probe".to_owned(),
                value: b"SECRET_HEADER".to_vec(),
            }],
            body: b"SECRET_BODY".to_vec(),
        })
        .await
        .expect("authorized loopback request succeeds");
    assert_eq!(response.status, 200);
    server.join();

    let recorded = captured.text();

    assert!(recorded.contains("http.request"), "{recorded}");
    assert!(recorded.contains("POST"), "{recorded}");
    assert!(recorded.contains(&authority), "{recorded}");
    assert!(recorded.contains("200"), "{recorded}");
    assert!(recorded.contains("TRACED_PATH"), "{recorded}");
    assert!(recorded.contains("TRACED_QUERY"), "{recorded}");

    for sentinel in ["SECRET_HEADER", "SECRET_BODY"] {
        assert!(
            !recorded.contains(sentinel),
            "{sentinel} leaked into a span field: {recorded}"
        );
    }

    refusals_carry_their_failure_class_and_are_still_accounted(&captured).await;
    templated_requests_trace_the_rebuilt_url(&captured).await;
}

async fn templated_requests_trace_the_rebuilt_url(captured: &CaptureLayer) {
    captured.clear();

    let server = LoopbackServer::once(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok");
    let authority = server.authority().to_owned();
    let mut slots = ChatSlotValues::default();
    slots.insert(ChatSlot::ConversationApiChannel, "1122334455".to_owned());
    let mut client = BufferedHttpClient::authorized(
        HttpConstraints {
            allowed_hosts: vec![authority.clone()],
            propagate_trace: false,
            allowed_methods: vec!["GET".to_owned()],
            max_requests: 2,
            max_request_bytes: 64 * 1024,
            max_response_bytes: 64 * 1024,
            allow_plaintext_loopback: true,
            signed_download: None,
            request_templates: vec![
                serde_json::from_value::<RequestTemplate>(serde_json::json!({
                    "method": "GET",
                    "path": "/channels/{conversation.apiChannel}/messages",
                    "query": {"allowed": ["limit"]}
                }))
                .expect("template fixture"),
            ],
        },
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("authorized fixture client")
    .with_chat_slots(slots);

    client
        .send(Request {
            method: "GET".to_owned(),
            uri: format!(
                "http://{authority}/channels/{{conversation.apiChannel}}/messages?limit=5"
            ),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect("templated loopback request succeeds");
    server.join();

    let recorded = captured.spans_text();
    assert!(
        recorded.contains(&format!(
            "url.full=\"http://{authority}/channels/1122334455/messages?limit=5\""
        )),
        "{recorded}"
    );
}

fn get_client(authority: &str) -> BufferedHttpClient {
    BufferedHttpClient::authorized(
        HttpConstraints {
            allowed_hosts: vec![authority.to_owned()],
            propagate_trace: false,
            allowed_methods: vec!["GET".to_owned()],
            max_requests: 2,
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

async fn refusals_carry_their_failure_class_and_are_still_accounted(captured: &CaptureLayer) {
    captured.clear();

    let mut client = get_client("127.0.0.1:9");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: "http://127.0.0.1:10/REFUSED_PATH?REFUSED_QUERY=1".to_owned(),
            headers: vec![Header {
                name: "x-probe".to_owned(),
                value: b"REFUSED_SECRET_HEADER".to_vec(),
            }],
            body: b"REFUSED_SECRET_BODY".to_vec(),
        })
        .await
        .expect_err("an unauthorized destination is refused");
    assert_eq!(error.code, ErrorCode::Denied);

    let recorded = captured.text();
    assert!(recorded.contains("Denied"), "{recorded}");
    assert!(
        recorded.contains("HTTP destination is not authorized for this invocation"),
        "{recorded}"
    );
    assert!(recorded.contains("denied"), "{recorded}");
    assert!(recorded.contains("accounting.http.request"), "{recorded}");
    assert!(!recorded.contains("status_code"), "{recorded}");
    for sentinel in [
        "REFUSED_PATH",
        "REFUSED_QUERY",
        "REFUSED_SECRET_HEADER",
        "REFUSED_SECRET_BODY",
    ] {
        assert!(
            !recorded.contains(sentinel),
            "{sentinel} leaked into failure telemetry: {recorded}"
        );
    }
}

#[test]
fn redacted_values_never_render_their_secret() {
    use dekopon_core::Redacted;

    let secret = Redacted::new("sk-live-abcdef0123456789".to_owned());
    assert!(!format!("{secret}").contains("sk-live"));
    assert!(!format!("{secret:?}").contains("sk-live"));
    assert!(
        !serde_json::to_string(&secret)
            .expect("redacted serializes")
            .contains("sk-live")
    );
}

#[tokio::test]
async fn a_broken_connection_logs_the_cause_without_the_request_url() {
    use dekopon_http_host::{StreamedRequest, asset::AssetDirectory};
    use tokio::io::AsyncReadExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let dir = tempfile::tempdir().unwrap();
    let assets = AssetDirectory::new(dir.path().to_owned(), 65536);
    let log = tempfile::NamedTempFile::new().unwrap();
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .with_current_span(true)
            .with_max_level(tracing::Level::INFO)
            .with_writer(log.reopen().unwrap())
            .finish(),
    );
    let uri = format!("http://{authority}/private-path?key=private-value");
    let mut client = get_client(&authority);
    let requests = async {
        let buffered = client
            .send(Request {
                method: "GET".to_owned(),
                uri: uri.clone(),
                headers: vec![],
                body: vec![],
            })
            .await
            .unwrap_err();
        let streamed = client
            .stream(
                StreamedRequest {
                    method: "GET".to_owned(),
                    uri,
                    headers: vec![],
                    body: vec![],
                },
                &assets,
            )
            .await
            .err()
            .expect("stream fails");
        for error in [buffered, streamed] {
            assert_eq!(error.code, ErrorCode::Protocol);
            assert_eq!(error.message, "HTTP transport failed");
        }
    };
    let peer = async {
        for reset in [true, false] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buffer = [0; 1024];
            let mut used = 0;
            while !buffer[..used].ends_with(b"\r\n\r\n") {
                let read = stream.read(&mut buffer[used..]).await.unwrap();
                assert_ne!(read, 0);
                used += read;
            }
            if reset {
                stream.set_zero_linger().unwrap();
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(requests, peer)
    })
    .await
    .unwrap();
    let records = std::fs::read_to_string(log.path()).unwrap();
    for private in [
        "private-path",
        "private-value",
        authority.as_str(),
        "http://",
    ] {
        assert!(!records.contains(private));
    }
    let events: Vec<serde_json::Value> = records
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|event: &serde_json::Value| event["audit.event"] == "accounting.http.request")
        .collect();
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0]["error.cause"],
        std::io::ErrorKind::ConnectionReset.to_string()
    );
    assert_eq!(
        events[1]["error.cause"],
        "connection closed before message completed"
    );
}
