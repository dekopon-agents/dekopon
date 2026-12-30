#![cfg(test)]
#![allow(clippy::disallowed_methods)]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use dekopon_capability::{ChatSlot, ChatSlotValues, HttpConstraints, RequestTemplate};
use dekopon_core::Redacted;
use dekopon_http_host::{
    BoundCredential, BufferedHttpClient, ErrorCode, Header, HostLogin, HostLogins, HttpError,
    HttpHostCeilings, LoginRefusal, Part, Request, StreamedRequest, asset::AssetDirectory,
};
use dekopon_test_support::{CaptureLayer, LoopbackServer, Record};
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
}

fn get(uri: &str) -> Request {
    Request {
        method: "GET".to_owned(),
        uri: uri.to_owned(),
        headers: Vec::new(),
        body: Vec::new(),
    }
}

struct Telemetry {
    spans: CaptureLayer,
    log: tempfile::NamedTempFile,
    _guard: tracing::subscriber::DefaultGuard,
}

impl Telemetry {
    fn install() -> Self {
        use dekopon_telemetry::{ConsoleFilter, ConsoleFormat};

        let spans = CaptureLayer::workspace();
        let log = tempfile::NamedTempFile::new().unwrap();
        let console = ConsoleFormat::Json.layer(
            &ConsoleFilter::Directive("info".to_owned()),
            tracing_subscriber::fmt::writer::BoxMakeWriter::new(log.reopen().unwrap()),
        );
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(console)
                .with(spans.clone()),
        );
        Self {
            spans,
            log,
            _guard: guard,
        }
    }

    fn assert_spans_name(&self, count: usize, method: &str, address: Option<&str>, url: &str) {
        let mut requests: Vec<Vec<Record>> = Vec::new();
        for record in self.spans.records() {
            if let Record::Span {
                name: "http.request",
                fields,
                ..
            } = &record
            {
                if fields.get("otel.kind") == Some("client") {
                    requests.push(Vec::new());
                }
                requests.last_mut().unwrap().push(record);
            }
        }
        assert_eq!(requests.len(), count);
        for request in &requests {
            for (field, value) in [
                ("http.request.method", Some(method)),
                ("server.address", address),
                ("url.full", Some(url)),
            ] {
                let recorded: Vec<&str> = request
                    .iter()
                    .filter_map(|record| record.field(field))
                    .collect();
                // An exported span keeps every value a field was given, so each is recorded once.
                assert_eq!(recorded, Vec::from_iter(value), "{field}");
            }
        }
    }

    fn accounting_without(&self, private: &[&str]) -> Vec<serde_json::Value> {
        let console = std::fs::read_to_string(self.log.path()).unwrap();
        for text in private {
            assert!(!console.contains(text), "{text}: {console}");
        }
        console
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .filter(|event: &serde_json::Value| event["audit.event"] == "accounting.http.request")
            .collect()
    }
}

async fn send_and_stream(
    client: &mut BufferedHttpClient,
    request: Request,
) -> [Result<u16, HttpError>; 2] {
    let root = tempfile::tempdir().unwrap();
    let sent = client
        .send(request.clone())
        .await
        .map(|response| response.status);
    let streamed = client
        .stream(
            StreamedRequest {
                method: request.method,
                uri: request.uri,
                headers: request.headers,
                body: vec![Part::Literal(request.body)],
            },
            &AssetDirectory::new(root.path().to_owned(), 65536),
        )
        .await
        .map(|response| response.status);
    [sent, streamed]
}

fn templated_client(authority: &str) -> BufferedHttpClient {
    let mut slots = ChatSlotValues::default();
    slots.insert(ChatSlot::ConversationApiChannel, "1122334455".to_owned());
    BufferedHttpClient::authorized(
        HttpConstraints {
            request_templates: vec![
                serde_json::from_value::<RequestTemplate>(serde_json::json!({
                    "method": "GET",
                    "path": "/channels/{conversation.apiChannel}/messages",
                    "query": {"allowed": ["limit"]}
                }))
                .expect("template fixture"),
            ],
            ..get_grant(&[authority])
        },
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("authorized fixture client")
    .with_chat_slots(slots)
}

#[tokio::test]
async fn templated_requests_trace_the_rebuilt_url() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let asked = format!("http://{authority}/channels/{{conversation.apiChannel}}/messages?limit=5");
    let telemetry = Telemetry::install();
    let mut client = templated_client(&authority);
    let abandoned = async {
        tokio::select! {
            result = client.send(get(&asked)) => panic!("nothing answers: {result:?}"),
            accepted = listener.accept() => drop(accepted.unwrap()),
        }
    };
    abandoned.await;
    telemetry.assert_spans_name(
        1,
        "GET",
        Some(&authority),
        &format!("http://{authority}/channels/1122334455/messages?limit=5"),
    );
}

#[tokio::test]
async fn a_request_its_template_refuses_traces_the_url_it_asked_for() {
    for (uri, refusal) in [
        (
            "http://127.0.0.1:9/channels/9988776655/messages?before=1",
            "request matches no request template of this capability",
        ),
        (
            "http://127.0.0.1:9/channels/%7Bconversation.apiChannel%7D/messages?before=1",
            "request template GET /channels/{conversation.apiChannel}/messages does not allow one \
             of the query keys",
        ),
    ] {
        let telemetry = Telemetry::install();
        for refused in send_and_stream(&mut templated_client("127.0.0.1:9"), get(uri)).await {
            assert_eq!(refused.unwrap_err().message, refusal);
        }
        telemetry.assert_spans_name(2, "GET", Some("127.0.0.1:9"), uri);
        let events = telemetry.accounting_without(&["GET", "127.0.0.1", "/channels", "before"]);
        assert_eq!(events.len(), 2);
    }
}

fn get_grant(hosts: &[&str]) -> HttpConstraints {
    HttpConstraints {
        allowed_hosts: hosts.iter().map(|&host| host.to_owned()).collect(),
        propagate_trace: false,
        allowed_methods: vec!["GET".to_owned()],
        max_requests: 2,
        max_request_bytes: 64 * 1024,
        max_response_bytes: 64 * 1024,
        allow_plaintext_loopback: true,
        request_templates: Vec::new(),
        signed_download: None,
    }
}

fn get_client(hosts: &[&str]) -> BufferedHttpClient {
    BufferedHttpClient::authorized(
        get_grant(hosts),
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("authorized fixture client")
}

#[tokio::test]
async fn refusals_carry_their_failure_class_and_are_still_accounted() {
    let telemetry = Telemetry::install();
    let mut client = get_client(&["a.example", "b.example"]);
    let uri = "https://closed.example/a?b=1";
    let refusal = "closed.example isn't open to this command here. Open: a.example, b.example";
    let request = Request {
        headers: vec![Header {
            name: "x-probe".to_owned(),
            value: b"SECRET_HEADER".to_vec(),
        }],
        body: b"SECRET_BODY".to_vec(),
        ..get(uri)
    };
    for refused in send_and_stream(&mut client, request).await {
        let error = refused.expect_err("an unauthorized destination is refused");
        assert_eq!(error.code, ErrorCode::Denied);
        assert_eq!(error.message, refusal);
    }
    telemetry.assert_spans_name(2, "GET", Some("closed.example:443"), uri);
    let recorded = telemetry.spans.text();
    assert!(!recorded.contains("SECRET_"), "{recorded}");
    let spans = telemetry.spans.spans_text();
    assert_eq!(spans.matches(refusal).count(), 2, "{spans}");
    assert!(!spans.contains("status_code"), "{spans}");

    let events =
        telemetry.accounting_without(&["GET", "closed.example", "/a?b", "a.example", "SECRET_"]);
    assert_eq!(events.len(), 2);
    for event in events {
        assert_eq!(event["error.code"], "Denied");
        assert_eq!(event["outcome"], "denied");
        assert_eq!(
            event["error.message"],
            "destination host isn't open to this command"
        );
    }
}

#[tokio::test]
async fn a_plaintext_refusal_names_the_host_in_the_trace_and_not_the_console() {
    let telemetry = Telemetry::install();
    let uri = "http://192.0.2.1/a?b=1";
    for refused in send_and_stream(&mut get_client(&["192.0.2.1:80"]), get(uri)).await {
        assert!(refused.unwrap_err().message.contains("192.0.2.1"));
    }
    telemetry.assert_spans_name(2, "GET", Some("192.0.2.1:80"), uri);
    let events = telemetry.accounting_without(&["GET", "192.0.2.1", "/a?b"]);
    assert_eq!(events.len(), 2);
}

#[tokio::test]
async fn an_address_that_holds_the_key_its_host_picks_never_reaches_the_trace() {
    const KEY: &str = "made-up-host-key";
    let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok";
    for templates in [
        Vec::new(),
        vec![
            serde_json::from_value::<RequestTemplate>(serde_json::json!({
                "method": "GET", "path": format!("/{KEY}")
            }))
            .unwrap(),
        ],
    ] {
        let server = LoopbackServer::once(answer);
        let authority = server.authority().to_owned();
        let telemetry = Telemetry::install();
        let (logins, mut asked) = HostLogins::queue(Vec::new());
        let mut client = BufferedHttpClient::authorized(
            HttpConstraints {
                request_templates: templates,
                ..get_grant(&[&authority])
            },
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .unwrap()
        .with_host_logins(logins);
        let login = BoundCredential::bearer(
            "Bearer",
            Redacted::new(KEY.to_owned()),
            vec![authority.clone()],
        )
        .unwrap();

        let request = get(&format!("http://{authority}/{KEY}"));
        let calls = async {
            assert_eq!(client.send(request).await.unwrap().status, 200);
            drop(client);
        };
        let desk = async {
            while let Some(request) = asked.recv().await {
                request.answer(Ok(HostLogin::Credential(Box::new(login.clone()))));
            }
        };
        tokio::join!(calls, desk);

        telemetry.assert_spans_name(1, "GET", Some(&authority), "[REDACTED]");
        assert!(!telemetry.spans.text().contains(KEY));
        telemetry.accounting_without(&[KEY]);
    }
}

#[tokio::test]
async fn an_address_refused_once_its_key_is_picked_shows_the_key_nowhere() {
    const KEY: &str = "made-up-host-key";
    let telemetry = Telemetry::install();
    let (logins, mut asked) = HostLogins::queue(Vec::new());
    let mut client = get_client(&["picked.example"]).with_host_logins(logins);
    let login = BoundCredential::bearer(
        "Bearer",
        Redacted::new(KEY.to_owned()),
        vec!["picked.example".to_owned()],
    )
    .unwrap();

    let calls = async {
        let request = get(&format!("https://picked.example/{KEY}//items"));
        for refused in send_and_stream(&mut client, request).await {
            assert_eq!(
                refused.unwrap_err().message,
                "secret-bearing request path uses prohibited encoding or separators"
            );
            let denial = format!("{:?}", client.policy_violation().unwrap());
            assert!(denial.contains("[REDACTED]"), "{denial}");
            assert!(!denial.contains(KEY), "{denial}");
        }
        drop(client);
    };
    let desk = async {
        while let Some(request) = asked.recv().await {
            request.answer(Ok(HostLogin::Credential(Box::new(login.clone()))));
        }
    };
    tokio::join!(calls, desk);

    telemetry.assert_spans_name(2, "GET", Some("picked.example:443"), "[REDACTED]");
    assert!(!telemetry.spans.text().contains(KEY));
    telemetry.accounting_without(&[KEY]);
}

#[tokio::test]
async fn a_host_without_a_login_is_named_in_the_trace_and_not_the_console() {
    let telemetry = Telemetry::install();
    let (logins, mut asked) = HostLogins::queue(Vec::new());
    let mut client = get_client(&["unbound.example"]).with_host_logins(logins);
    let uri = "https://unbound.example/a?b=1";
    let calls = async {
        for refused in send_and_stream(&mut client, get(uri)).await {
            assert_eq!(
                refused.unwrap_err().message,
                "this command's login isn't set up here for unbound.example"
            );
        }
        drop(client);
    };
    let desk = async {
        while let Some(request) = asked.recv().await {
            let host = request.host();
            request.answer(Err(LoginRefusal::Unbound { host }));
        }
    };
    tokio::join!(calls, desk);

    telemetry.assert_spans_name(2, "GET", Some("unbound.example:443"), uri);
    let events = telemetry.accounting_without(&["GET", "unbound.example", "/a?b"]);
    assert_eq!(events.len(), 2);
    for event in events {
        assert_eq!(event["outcome"], "secret-unbound");
        assert_eq!(
            event["error.message"],
            "this command's login isn't set up here"
        );
    }
}

#[tokio::test]
async fn a_request_that_works_leaves_its_url_out_of_the_console() {
    let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok";
    let server = LoopbackServer::sequence([answer.to_vec(), answer.to_vec()]);
    let authority = server.authority().to_owned();
    let uri = format!("http://{authority}/private-path?key=private-value");
    let telemetry = Telemetry::install();
    for answered in send_and_stream(&mut get_client(&[&authority]), get(&uri)).await {
        assert_eq!(answered.unwrap(), 200);
    }
    telemetry.assert_spans_name(2, "GET", Some(&authority), &uri);
    let events = telemetry.accounting_without(&["GET", &authority, "private-", "http://"]);
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| event["outcome"] == "succeeded"));
}

#[tokio::test]
async fn a_traced_url_carries_no_login() {
    for (uri, address, traced) in [
        (
            "https://alice:hunter2@closed.example/a?b=1",
            Some("closed.example:443"),
            "https://closed.example/a?b=1",
        ),
        (
            "https://alice@closed.example/a?b=1",
            Some("closed.example:443"),
            "https://closed.example/a?b=1",
        ),
        (
            "https://:hunter2@closed.example/a?b=1",
            Some("closed.example:443"),
            "https://closed.example/a?b=1",
        ),
        (
            "https://alice:hun/ter2@closed.example/a?b=1",
            None,
            "closed.example/a?b=1",
        ),
        (
            "alice:hunter2@closed.example/a?b=1",
            None,
            "closed.example/a?b=1",
        ),
        (
            "alice:/hunter2@closed.example/a?b=1",
            None,
            "closed.example/a?b=1",
        ),
        (
            "alice:///hunter2@closed.example/a?b=1",
            None,
            "closed.example/a?b=1",
        ),
    ] {
        let telemetry = Telemetry::install();
        for refused in send_and_stream(&mut get_client(&["closed.example"]), get(uri)).await {
            assert_eq!(refused.unwrap_err().code, ErrorCode::InvalidUri);
        }
        telemetry.assert_spans_name(2, "GET", address, traced);
        assert!(!telemetry.spans.text().contains("ter2"));
        telemetry.accounting_without(&["alice", "ter2", "closed.example"]);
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
    use tokio::io::AsyncReadExt as _;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let telemetry = Telemetry::install();
    let uri = format!("http://{authority}/private-path?key=private-value");
    let mut client = get_client(&[&authority]);
    let requests = async {
        for broken in send_and_stream(&mut client, get(&uri)).await {
            let error = broken.unwrap_err();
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
    telemetry.assert_spans_name(2, "GET", Some(&authority), &uri);
    let events = telemetry.accounting_without(&["GET", &authority, "private-", "http://"]);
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
