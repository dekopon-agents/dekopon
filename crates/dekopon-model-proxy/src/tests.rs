use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
    time::Duration,
};

use dekopon_core::{Redacted, VM_SESSION_HEADER};
use dekopon_model::wire::Field;
use dekopon_model_token_governor::{
    Budget, Call, Estimate, MeterSpec, Metering, RowId, Tokens, UnixMillis, Unsaved, Via,
};
use dekopon_test_support::{CODEX_RESPONSES_TWO_DELTAS, OPENAI_CHAT_COMPLETIONS_TWO_DELTAS};
use parking_lot::Mutex;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
};

use crate::{
    CurrentProxy, Grant, Granted, MAX_BODY_BYTES, ModelProxy, ProxyModel, SUBJECT_HEADER, Upstream,
    dialect::Dialect,
};

const SUBJECT: &str = "dekopon:gylmar-vm";
const SESSION: &str = "019a3c2e-7b4d-7c1a-9e2f-0123456789ab";

enum Step {
    Write(Vec<u8>),
    Wait(Duration),
}

struct FakeUpstream {
    url: String,
    requests: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl FakeUpstream {
    async fn start(steps: Vec<Step>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let request = read_request(&mut stream).await;
                recorded.lock().push(request);
                for step in &steps {
                    match step {
                        Step::Write(bytes) => {
                            if stream.write_all(bytes).await.is_err() {
                                return;
                            }
                            let _flushed = stream.flush().await;
                        }
                        Step::Wait(duration) => tokio::time::sleep(*duration).await,
                    }
                }
            }
        });
        Self { url, requests }
    }

    fn request(&self) -> String {
        String::from_utf8(self.requests.lock()[0].clone()).unwrap()
    }

    fn body(&self) -> String {
        let request = self.request();
        request.split_once("\r\n\r\n").unwrap().1.to_owned()
    }
}

async fn read_request(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
    let mut request = Vec::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        let read = stream.read(&mut buffer).await.unwrap();
        request.extend_from_slice(&buffer[..read]);
        if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            let length = dekopon_test_support::content_length(&request[..end]);
            if request.len() >= end + 4 + length || read == 0 {
                return request;
            }
        }
        if read == 0 {
            return request;
        }
    }
}

fn sse_head() -> Step {
    Step::Write(
        b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n"
            .to_vec(),
    )
}

fn chunk(bytes: &[u8]) -> Step {
    let mut out = format!("{:x}\r\n", bytes.len()).into_bytes();
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
    Step::Write(out)
}

fn end() -> Step {
    Step::Write(b"0\r\n\r\n".to_vec())
}

fn json(status: &str, body: &str) -> Step {
    Step::Write(
        format!(
            "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes(),
    )
}

fn metering(limit: u64) -> Arc<Metering> {
    Arc::new(Metering::new(
        vec![Budget::new(
            "gylmar".parse().unwrap(),
            None,
            &[MeterSpec::Rolling {
                limit: Tokens(limit),
                period: Duration::from_secs(5 * 3_600),
            }],
            UnixMillis::now(),
        )],
        Metering::system_clock(),
    ))
}

fn used(metering: &Metering) -> u64 {
    metering.statuses(&"gylmar".parse().unwrap()).unwrap()[0]
        .1
        .used
        .0
}

fn models(
    endpoint: &str,
    codex: Option<Arc<dekopon_model_auth::chatgpt::CredentialFile>>,
) -> Vec<ProxyModel> {
    let mut models = vec![
        ProxyModel {
            effort: None,
            name: "claude-opus".to_owned(),
            wire_model: "claude-opus-4-1".to_owned(),
            backend: "anthropic",
            reserve: Tokens(10),
            upstream: Upstream::Anthropic {
                endpoint: endpoint.to_owned(),
                api_key: Redacted::new("sk-ant-proxy".to_owned()),
            },
        },
        ProxyModel {
            effort: None,
            name: "glm-flash".to_owned(),
            wire_model: "z-ai/glm-4.5-air".to_owned(),
            backend: "openrouter",
            reserve: Tokens(10),
            upstream: Upstream::OpenRouter {
                endpoint: endpoint.to_owned(),
                api_key: Redacted::new("sk-or-proxy".to_owned()),
                settings: Vec::new(),
            },
        },
        ProxyModel {
            effort: None,
            name: "glm-ungranted".to_owned(),
            wire_model: "z-ai/glm-4.6".to_owned(),
            backend: "openrouter",
            reserve: Tokens(10),
            upstream: Upstream::OpenRouter {
                endpoint: endpoint.to_owned(),
                api_key: Redacted::new("sk-or-proxy".to_owned()),
                settings: Vec::new(),
            },
        },
    ];
    if let Some(credential) = codex {
        models.push(ProxyModel {
            effort: None,
            name: "astra".to_owned(),
            wire_model: "gpt-5-codex".to_owned(),
            backend: "codex",
            reserve: Tokens(10),
            upstream: Upstream::Codex {
                refresh: dekopon_model_auth::chatgpt::RefreshClient::new(
                    dekopon_model::egress_client(Duration::from_secs(2), &[]).unwrap(),
                    Duration::from_secs(2),
                ),
                endpoint: endpoint.to_owned(),
                credential,
            },
        });
    }
    models
}

struct Running {
    url: String,
    proxy: Arc<ModelProxy>,
    metering: Arc<Metering>,
    client: reqwest::Client,
}

async fn proxy_with(
    endpoint: &str,
    limit: u64,
    codex: Option<Arc<dekopon_model_auth::chatgpt::CredentialFile>>,
    ping: Duration,
) -> Running {
    let granted = Granted::Listed(BTreeSet::from([
        "claude-opus".to_owned(),
        "glm-flash".to_owned(),
        "astra".to_owned(),
    ]));
    serve(models(endpoint, codex), granted, limit, ping).await
}

async fn serve(models: Vec<ProxyModel>, granted: Granted, limit: u64, ping: Duration) -> Running {
    serve_metered(models, granted, metering(limit), ping).await
}

async fn serve_metered(
    models: Vec<ProxyModel>,
    granted: Granted,
    metering: Arc<Metering>,
    ping: Duration,
) -> Running {
    let guests = HashMap::from([(
        SUBJECT.to_owned(),
        Grant {
            agent: "gylmar".parse().unwrap(),
            models: granted,
        },
    )]);
    let proxy = Arc::new(
        ModelProxy::new(models, guests, Arc::clone(&metering))
            .unwrap()
            .with_timing(ping, Duration::from_secs(30)),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = Arc::clone(&proxy).router();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Running {
        url,
        proxy,
        metering,
        client: reqwest::Client::new(),
    }
}

async fn proxy(endpoint: &str, limit: u64) -> Running {
    proxy_with(endpoint, limit, None, Duration::from_secs(20)).await
}

impl Running {
    fn post(&self, path: &str, body: impl Into<reqwest::Body>) -> reqwest::RequestBuilder {
        self.client
            .post(format!("{}{path}", self.url))
            .header(SUBJECT_HEADER, SUBJECT)
            .header("content-type", "application/json")
            .body(body)
    }
}

#[derive(Clone, Default)]
struct MeterRecords(Arc<Mutex<Vec<Fields>>>);

impl<S> tracing_subscriber::Layer<S> for MeterRecords
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    fn on_event(&self, event: &tracing::Event<'_>, ctx: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "meter" {
            let mut fields = Fields::new();
            event.record(&mut SpanFields(&mut fields));
            if let Some(parent) = ctx.event_span(event) {
                fields.insert("parent".to_owned(), format!("{:?}", parent.id()));
            }
            self.0.lock().push(fields);
        }
    }
}

type Fields = std::collections::BTreeMap<String, String>;

#[derive(Clone, Default)]
struct CallSpans(Arc<Mutex<HashMap<tracing::span::Id, Fields>>>);

struct SpanFields<'a>(&'a mut Fields);

impl tracing::field::Visit for SpanFields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CallSpans {
    fn on_new_span(
        &self,
        attributes: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if attributes.metadata().name() == "model.proxy.call" {
            let mut fields = Fields::new();
            attributes.record(&mut SpanFields(&mut fields));
            self.0.lock().insert(id.clone(), fields);
        }
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if let Some(fields) = self.0.lock().get_mut(id) {
            values.record(&mut SpanFields(fields));
        }
    }
}

impl CallSpans {
    fn only(&self) -> Fields {
        self.only_with_id().1
    }

    fn only_with_id(&self) -> (tracing::span::Id, Fields) {
        let spans = self.0.lock();
        assert_eq!(spans.len(), 1, "{spans:?}");
        let (id, fields) = spans.iter().next().unwrap();
        (id.clone(), fields.clone())
    }

    fn outcomes(&self) -> Vec<String> {
        self.0
            .lock()
            .values()
            .map(|span| span["outcome"].clone())
            .collect()
    }
}

fn capture() -> (MeterRecords, CallSpans, tracing::subscriber::DefaultGuard) {
    use tracing_subscriber::layer::SubscriberExt as _;
    let records = MeterRecords::default();
    let spans = CallSpans::default();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(records.clone())
            .with(spans.clone()),
    );
    (records, spans, guard)
}

const USAGE_ANSWER: &str = r#"{"id":"x","usage":{"prompt_tokens":5,"completion_tokens":2}}"#;
const CHAT_CALL: &str = r#"{"model":"glm-flash","messages":[],"stream":false}"#;

#[tokio::test]
async fn resident_router_resolves_each_request_against_the_current_model() {
    let first = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let second = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let metering = metering(100_000);
    let guests = || {
        HashMap::from([(
            SUBJECT.to_owned(),
            Grant {
                agent: "gylmar".parse().unwrap(),
                models: Granted::Listed(BTreeSet::from(["glm-flash".to_owned()])),
            },
        )])
    };
    let build = |endpoint: &str| {
        Arc::new(ModelProxy::new(models(endpoint, None), guests(), Arc::clone(&metering)).unwrap())
    };
    let current = Arc::new(arc_swap::ArcSwap::from(build(&first.url)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let router = ModelProxy::router_current(Arc::clone(&current));
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::new();
    for _ in 0..2 {
        let response = client
            .post(format!("{url}/v1/chat/completions"))
            .header(SUBJECT_HEADER, SUBJECT)
            .header("authorization", "Bearer guest-sentinel")
            .header("content-type", "application/json")
            .body(CHAT_CALL)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        current.store(build(&second.url));
    }
    assert_eq!(first.requests.lock().len(), 1);
    assert_eq!(second.requests.lock().len(), 1);
    for upstream in [&first, &second] {
        let request = upstream.request();
        assert!(request.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
        assert!(request.contains("authorization: Bearer sk-or-proxy\r\n"));
        assert!(!request.contains("guest-sentinel"));
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(upstream.body().as_str()).unwrap()["model"],
            "z-ai/glm-4.5-air"
        );
    }
    task.abort();
}

#[tokio::test]
async fn a_proxied_call_records_subject_session_model_and_outcome() {
    let (_, spans, _guard) = capture();
    let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let running = proxy(&upstream.url, 100_000).await;
    let response = running
        .post("/v1/chat/completions", CHAT_CALL)
        .header(VM_SESSION_HEADER, format!(" {SESSION} "))
        .send()
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), USAGE_ANSWER);
    assert!(!upstream.request().contains(SESSION));
    let expected = [
        ("vm.subject", SUBJECT),
        ("vm.session", SESSION),
        ("agent", "gylmar"),
        ("model.name", "glm-flash"),
        ("http.response.status_code", "200"),
        ("gen_ai.usage.input_tokens", "5"),
        ("gen_ai.usage.output_tokens", "2"),
        ("outcome", "succeeded"),
    ]
    .map(|(name, value)| (name.to_owned(), value.to_owned()));
    assert_eq!(spans.only(), Fields::from(expected));
}

#[tokio::test]
async fn proxy_spans_distinguish_reported_zero_from_missing_usage() {
    for (answer, known, missing) in [
        (
            r#"{"usage":{"prompt_tokens":0}}"#,
            "gen_ai.usage.input_tokens",
            "gen_ai.usage.output_tokens",
        ),
        (
            r#"{"usage":{"completion_tokens":0}}"#,
            "gen_ai.usage.output_tokens",
            "gen_ai.usage.input_tokens",
        ),
    ] {
        let (exported, _guard) = dekopon_test_support::ExportedSpans::install();
        let upstream = FakeUpstream::start(vec![json("200 OK", answer)]).await;
        let running = proxy(&upstream.url, 100_000).await;
        let response = running
            .post("/v1/chat/completions", CHAT_CALL)
            .send()
            .await
            .unwrap();
        assert_eq!(response.text().await.unwrap(), answer);
        let span = exported.find("model.proxy.call", &[]).unwrap();
        assert_eq!(span.span_kind, opentelemetry::trace::SpanKind::Internal);
        let field = |key| {
            span.attributes
                .iter()
                .find(|attr| attr.key.as_str() == key)
                .map(|attr| &attr.value)
        };
        assert_eq!(field(known), Some(&opentelemetry::Value::I64(0)));
        assert_eq!(field(missing), None);
    }
}

#[tokio::test]
async fn a_vm_calls_meter_record_names_its_launch_session_after_the_telemetry_bridge() {
    if std::env::var_os("DEKOPON_TEST_PROXY_METER_SUBSCRIBER").is_none() {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::a_vm_calls_meter_record_names_its_launch_session_after_the_telemetry_bridge",
            ])
            .env("DEKOPON_TEST_PROXY_METER_SUBSCRIBER", "1")
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "subscriber test: stdout={} stderr={}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr),
        );
        return;
    }
    let exported = ExportedLogs::default();
    let telemetry = dekopon_telemetry::Install::new(dekopon_telemetry::Console {
        format: dekopon_telemetry::ConsoleFormat::Json,
        writer: dekopon_telemetry::ConsoleWriter::Stderr,
        filter: dekopon_telemetry::ConsoleFilter::Directive("off".into()),
    })
    .with_logs(
        opentelemetry_sdk::logs::SdkLoggerProvider::builder()
            .with_simple_exporter(exported.clone())
            .build(),
        "job=debug,meter=info",
    )
    .install()
    .unwrap();
    let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let running = proxy(&upstream.url, 100_000).await;
    let response = running
        .post("/v1/chat/completions", CHAT_CALL)
        .header(VM_SESSION_HEADER, SESSION)
        .send()
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), USAGE_ANSWER);
    drop(running);
    telemetry.shutdown().unwrap();

    assert!(!upstream.request().contains(SESSION));
    let records = exported.0.lock();
    let [record] = &records[..] else {
        panic!("one exported meter record: {records:?}");
    };
    assert_eq!(record["vm.session"], SESSION);
    assert_eq!(record["meter.via"], "proxy");
}

#[derive(Clone, Debug, Default)]
struct ExportedLogs(Arc<Mutex<Vec<Fields>>>);

impl opentelemetry_sdk::logs::LogExporter for ExportedLogs {
    async fn export(
        &self,
        batch: opentelemetry_sdk::logs::LogBatch<'_>,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        for (record, _) in batch.iter() {
            let fields = record
                .attributes_iter()
                .filter_map(|(key, value)| {
                    let opentelemetry::logs::AnyValue::String(text) = value else {
                        return None;
                    };
                    Some((key.as_str().to_owned(), text.as_str().to_owned()))
                })
                .collect();
            self.0.lock().push(fields);
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_missing_or_malformed_session_header_records_no_session() {
    let (records, spans, _guard) = capture();
    let overlong = format!("{SESSION}0");
    let cases = [
        None,
        Some("019a3c2e-7b4d-4c1a-9e2f-0123456789ab"),
        Some("019A3C2E-7B4D-7C1A-9E2F-0123456789AB"),
        Some(overlong.as_str()),
        Some("vm-session-7"),
        Some("session\tlabel"),
        Some("séance"),
    ];
    for session in cases {
        let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
        let running = proxy(&upstream.url, 100_000).await;
        let mut request = running.post("/v1/chat/completions", CHAT_CALL);
        if let Some(session) = session {
            request = request.header(VM_SESSION_HEADER, session.as_bytes());
            assert!(!upstream_saw(&upstream, request).await.contains(session));
        } else {
            upstream_saw(&upstream, request).await;
        }
    }
    let meters = records.0.lock();
    assert_eq!(meters.len(), cases.len(), "{meters:?}");
    for meter in meters.iter() {
        assert!(!meter.contains_key("vm.session"), "{meter:?}");
        assert_eq!(meter["meter.via"], "proxy");
    }
    let spans = spans.0.lock();
    assert_eq!(spans.len(), cases.len(), "{spans:?}");
    for span in spans.values() {
        assert_eq!(span["vm.subject"], SUBJECT);
        assert_eq!(span["vm.session"], "");
    }
}

async fn upstream_saw(upstream: &FakeUpstream, request: reqwest::RequestBuilder) -> String {
    let response = request.send().await.unwrap();
    assert_eq!(response.text().await.unwrap(), USAGE_ANSWER);
    upstream.request()
}

#[tokio::test]
async fn a_refused_call_records_its_outcome_on_the_span() {
    let (_, spans, _guard) = capture();
    let running = proxy("http://127.0.0.1:9", 100_000).await;
    let response = running
        .post("/v1/chat/completions", r#"{"model":"glm-ungranted"}"#)
        .header(VM_SESSION_HEADER, SESSION)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    let expected = [
        ("vm.subject", SUBJECT),
        ("vm.session", SESSION),
        ("agent", "gylmar"),
        ("outcome", "refused"),
    ]
    .map(|(name, value)| (name.to_owned(), value.to_owned()));
    assert_eq!(spans.only(), Fields::from(expected));
}

#[tokio::test]
async fn a_failed_upstream_request_is_found_by_its_event_with_its_cause() {
    use tracing_subscriber::layer::SubscriberExt as _;
    let capture = dekopon_test_support::CaptureLayer::new();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let upstream = FakeUpstream::start(Vec::new()).await;
    let running = proxy(&upstream.url, 100).await;
    let response = running
        .post("/v1/messages", r#"{"model":"claude-opus","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert!(response.status().is_server_error());
    let failed = capture.events_where("model", &[("message", "proxy.upstream.failed")]);
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("message"), Some("proxy.upstream.failed"));
    assert_eq!(failed[0].field("error.type"), Some("request"));
    assert_eq!(
        failed[0].field("error"),
        Some(
            "upstream request failed: error sending request: client error (SendRequest): connection closed before message completed"
        )
    );
    assert!(!capture.events_text().contains(&upstream.url));
}

#[tokio::test]
async fn a_client_that_disconnects_before_the_upstream_answers_records_cancelled() {
    let (_, spans, _guard) = capture();
    let upstream = FakeUpstream::start(vec![Step::Wait(Duration::from_secs(10))]).await;
    let running = proxy(&upstream.url, 100_000).await;
    let client = tokio::spawn(running.post("/v1/chat/completions", CHAT_CALL).send());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while upstream.requests.lock().is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(upstream.requests.lock().len(), 1);
    client.abort();
    let settled = |spans: &CallSpans| {
        spans
            .0
            .lock()
            .values()
            .any(|span| span.contains_key("outcome"))
    };
    while !settled(&spans) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let span = spans.only();
    assert_eq!(span["model.name"], "glm-flash");
    assert_eq!(span["outcome"], "cancelled");
}

#[tokio::test]
async fn a_forwarded_request_changes_only_the_model_and_the_credential() {
    let upstream = FakeUpstream::start(vec![json(
        "200 OK",
        r#"{"id":"x","usage":{"prompt_tokens":5,"completion_tokens":2}}"#,
    )])
    .await;
    let running = proxy(&upstream.url, 100_000).await;
    let body = "{\"model\": \"glm-flash\",\n \"messages\":[{\"role\":\"user\",\"content\":\"hi \\u00e9\"}], \"stream\":false}";
    let response = running
        .post("/v1/chat/completions", body)
        .header("authorization", "Bearer guest-token")
        .header("x-api-key", "guest-key")
        .header("x-request-id", "req-7")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.text().await.unwrap(),
        r#"{"id":"x","usage":{"prompt_tokens":5,"completion_tokens":2}}"#
    );
    assert_eq!(
        upstream.body(),
        "{\"model\": \"z-ai/glm-4.5-air\",\n \"messages\":[{\"role\":\"user\",\"content\":\"hi \\u00e9\"}], \"stream\":false}"
    );
    let request = upstream.request().to_ascii_lowercase();
    assert!(
        request.starts_with("post /v1/chat/completions "),
        "{request}"
    );
    assert!(
        request.contains("authorization: bearer sk-or-proxy"),
        "{request}"
    );
    assert!(request.contains("x-request-id: req-7"), "{request}");
    assert!(
        !request.contains("guest-token") && !request.contains("guest-key"),
        "{request}"
    );
    assert!(!request.contains(SUBJECT), "{request}");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(used(&running.metering), 7);
}

#[tokio::test]
async fn a_codex_request_is_forced_unstored_and_must_stream() {
    let directory = tempfile::TempDir::new().unwrap();
    let path = directory.path().join("auth.json");
    std::fs::write(&path, r#"{"version":1,"access":"synthetic-access","refresh":"synthetic","expiresAt":18446744073709551615,"accountId":"acct-1"}"#).unwrap();
    let credential = Arc::new(dekopon_model_auth::chatgpt::CredentialFile::open(&path).unwrap());
    let mut steps = vec![Step::Write(
        b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n".to_vec(),
    )];
    steps.push(Step::Write(CODEX_RESPONSES_TWO_DELTAS.as_bytes().to_vec()));
    let upstream = FakeUpstream::start(steps).await;
    let running = proxy_with(
        &upstream.url,
        100_000,
        Some(credential),
        Duration::from_secs(20),
    )
    .await;

    let refused = running
        .post("/v1/responses", r#"{"model":"astra","input":[]}"#)
        .send()
        .await
        .unwrap();
    let message = sandbox_refusal(refused, "/v1/responses", 400, "invalid_request").await;
    assert!(message.contains("Set `stream` to true"), "{message}");

    let streamed = running
        .post(
            "/v1/responses",
            r#"{"model":"astra","store":true,"stream":true,"input":[]}"#,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(streamed.status(), 200);
    assert_eq!(streamed.text().await.unwrap(), CODEX_RESPONSES_TWO_DELTAS);
    assert_eq!(
        upstream.body(),
        r#"{"model":"gpt-5-codex","store":false,"stream":true,"input":[]}"#
    );
    let request = upstream.request().to_ascii_lowercase();
    assert!(
        request.contains("authorization: bearer synthetic-access"),
        "{request}"
    );
    assert!(request.contains("chatgpt-account-id: acct-1"), "{request}");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(used(&running.metering), 150);
}

fn refusal_shape<'a>(dialect_path: &str, body: &'a serde_json::Value) -> Option<&'a str> {
    match dialect_path {
        "/v1/messages" => {
            assert_eq!(body["type"], "error");
            body["error"]["type"].as_str()
        }
        _ => body["error"]["code"].as_str(),
    }
}

#[tokio::test]
async fn a_refusal_is_each_dialects_throttling_error_with_retry_after() {
    let (_, spans, _guard) = capture();
    let running = proxy("http://127.0.0.1:9", 2_000).await;
    let spent = running
        .metering
        .admit(
            dekopon_model_token_governor::Call {
                agent: "gylmar".parse().unwrap(),
                model: "glm-flash".to_owned(),
                backend: "openrouter",
                effort: None,
                via: dekopon_model_token_governor::Via::Agent,
            },
            dekopon_model_token_governor::Estimate {
                input: Tokens(1_990),
                output_reserve: Tokens(0),
            },
        )
        .unwrap();
    spent.settle(dekopon_model_token_governor::Outcome::Failed);
    for (path, model, expected) in [
        ("/v1/messages", "claude-opus", "rate_limit_error"),
        ("/v1/chat/completions", "glm-flash", "rate_limit_exceeded"),
    ] {
        let response = running
            .post(
                path,
                format!(r#"{{"model":"{model}","stream":true,"messages":[]}}"#),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 429, "{path}");
        let retry: u64 = response.headers()["retry-after"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!(retry > 60, "{path}: {retry}");
        let body: serde_json::Value = json_body(response).await;
        assert_eq!(refusal_shape(path, &body), Some(expected), "{body}");
        let message = body["error"]["message"].as_str().unwrap();
        assert!(
            message.starts_with("dekopon sandbox: The agent gylmar is at 99% of its token budget"),
            "{message}"
        );
    }
    let huge = format!(
        r#"{{"model":"claude-opus","messages":[{{"role":"user","content":"{}"}}]}}"#,
        "x".repeat(20_000)
    );
    let response = running.post("/v1/messages", huge).send().await.unwrap();
    assert_eq!(response.status(), 400);
    assert!(response.headers().get("retry-after").is_none());
    let body: serde_json::Value = json_body(response).await;
    assert_eq!(body["error"]["type"], "invalid_request_error");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.starts_with("dekopon sandbox: "), "{message}");
    assert!(!message.contains("prompt is too long"), "{message}");
    assert!(message.contains("Too big to run"), "{message}");
    assert_eq!(spans.outcomes(), ["refused"; 3]);
}

#[tokio::test]
async fn a_guest_shares_the_model_limit_with_other_agents() {
    use dekopon_model_token_governor::{Call, Estimate, Outcome, Via};
    let budget = Budget::for_model(
        "glm-flash".into(),
        &[MeterSpec::Rolling {
            limit: Tokens(2_000),
            period: Duration::from_secs(5 * 3600),
        }],
        UnixMillis::now(),
    );
    let metering = Arc::new(Metering::new(vec![budget], Metering::system_clock()));
    metering
        .admit(
            Call {
                agent: "reviewer".parse().unwrap(),
                model: "glm-flash".into(),
                backend: "openrouter",
                effort: None,
                via: Via::Agent,
            },
            Estimate {
                input: Tokens(2_000),
                output_reserve: Tokens(0),
            },
        )
        .unwrap()
        .settle(Outcome::Succeeded);
    let running = serve_metered(
        models("http://127.0.0.1:9", None),
        Granted::Listed(["glm-flash".to_owned()].into()),
        metering,
        Duration::from_secs(20),
    )
    .await;
    let path = "/v1/chat/completions";
    let response = running
        .post(path, r#"{"model":"glm-flash","messages":[]}"#)
        .send()
        .await
        .unwrap();
    let message = sandbox_refusal(response, path, 429, "rate_limit_exceeded").await;
    assert!(
        message.starts_with("dekopon sandbox: The model glm-flash is at 100% of its token budget"),
        "{message}"
    );
}

#[tokio::test]
async fn a_call_whose_budget_row_cannot_be_saved_is_not_sent_and_does_not_read_as_a_spent_budget() {
    let unsaved = Arc::into_inner(metering(100_000)).unwrap().with_ledger(
        dekopon_model_token_governor::Ledger {
            admitted: Box::new(|_| Err(Unsaved)),
            reload: Box::new(|_| panic!("unexpected reload")),
            settled: Box::new(|_| panic!("no call was admitted")),
        },
    );
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let running = serve_metered(
        models(&format!("http://{}", upstream.local_addr().unwrap()), None),
        Granted::Listed(BTreeSet::from([
            "claude-opus".to_owned(),
            "glm-flash".to_owned(),
        ])),
        Arc::new(unsaved),
        Duration::from_secs(20),
    )
    .await;
    for (path, model, kind) in [
        ("/v1/messages", "claude-opus", "api_error"),
        ("/v1/chat/completions", "glm-flash", "upstream_unavailable"),
    ] {
        let body = format!(r#"{{"model":"{model}","stream":true,"messages":[]}}"#);
        let response = running.post(path, body).send().await.unwrap();
        assert_eq!(
            sandbox_refusal(response, path, 502, kind).await,
            "dekopon sandbox: the gateway could not save this call against its token budget, so the call was not sent. Try it again in a minute."
        );
    }
    assert_eq!(used(&running.metering), 0);
    let connected = std::future::poll_fn(|cx| std::task::Poll::Ready(upstream.poll_accept(cx)));
    assert!(connected.await.is_pending(), "nothing reached the upstream");
}

#[tokio::test]
async fn a_call_whose_vm_leaves_while_its_row_is_written_is_not_charged() {
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Mutex::new(released);
    let (settled, mut settlements) = tokio::sync::mpsc::unbounded_channel();
    let metering = Arc::into_inner(metering(100_000)).unwrap().with_ledger(
        dekopon_model_token_governor::Ledger {
            admitted: Box::new(move |_| {
                released.lock().recv().unwrap();
                Ok(RowId(7))
            }),
            reload: Box::new(|_| panic!("unexpected reload")),
            settled: Box::new(move |settlement| {
                let (row, _, tokens) = settlement.finish();
                settled.send((row, tokens)).unwrap();
            }),
        },
    );
    let proxy = ModelProxy::new(Vec::new(), HashMap::new(), Arc::new(metering)).unwrap();
    let call = Call {
        agent: "gylmar".parse().unwrap(),
        model: "claude-opus".to_owned(),
        backend: "anthropic",
        via: Via::Proxy { session: None },
        effort: None,
    };
    let estimate = Estimate {
        input: Tokens(500),
        output_reserve: Tokens(10),
    };
    let span = tracing::Span::none();
    let admission = crate::admit(&proxy, Dialect::Messages, call, estimate, &span);
    assert!(
        tokio::time::timeout(Duration::ZERO, admission)
            .await
            .is_err()
    );
    release.send(()).unwrap();
    assert_eq!(settlements.recv().await, Some((RowId(7), Tokens(0))));
    assert_eq!(used(&proxy.metering), 0);
}

async fn sandbox_refusal(
    response: reqwest::Response,
    path: &str,
    status: u16,
    kind: &str,
) -> String {
    assert_eq!(response.status(), status, "{path}");
    let body = json_body(response).await;
    if path.starts_with("/v1/messages") {
        assert_eq!(body["type"], "error", "{body}");
        assert_eq!(body["error"]["type"], kind, "{body}");
    } else {
        assert_eq!(body["error"]["code"], kind, "{body}");
        assert!(body["error"]["type"].is_string(), "{body}");
        assert!(body["error"]["param"].is_null(), "{body}");
    }
    let message = body["error"]["message"].as_str().unwrap().to_owned();
    assert!(message.starts_with("dekopon sandbox: "), "{message}");
    message
}

#[tokio::test]
async fn an_unknown_subject_and_an_ungranted_model_are_sandbox_permission_errors() {
    let running = proxy("http://127.0.0.1:9", 100_000).await;
    let response = running
        .client
        .post(format!("{}/v1/messages", running.url))
        .header(SUBJECT_HEADER, "dekopon:stranger-vm")
        .body(r#"{"model":"claude-opus"}"#)
        .send()
        .await
        .unwrap();
    let message = sandbox_refusal(response, "/v1/messages", 403, "permission_error").await;
    assert!(message.contains("granted no model"), "{message}");
    let long = "terra".repeat(10_000);
    for (path, model, kind, expected) in [
        (
            "/v1/messages",
            long.as_str(),
            "permission_error",
            "configured models: `claude-opus`, `glm-flash`. Set the model to one of them.",
        ),
        (
            "/v1/messages",
            "glm-ungranted",
            "permission_error",
            "configured models: `claude-opus`, `glm-flash`.",
        ),
        (
            "/v1/chat/completions",
            "claude-opus",
            "permission_denied",
            "configured models: `glm-flash`.",
        ),
        (
            "/v1/responses",
            "astra",
            "permission_denied",
            "none is served on this path: `claude-opus` on `/v1/messages` or `/v1/messages/count_tokens`, `glm-flash` on `/v1/chat/completions` or `/v1/messages`.",
        ),
    ] {
        let response = running
            .post(path, format!(r#"{{"model":"{model}"}}"#))
            .send()
            .await
            .unwrap();
        let message = sandbox_refusal(response, path, 403, kind).await;
        assert!(message.contains(expected), "{message}");
        assert!(!message.contains("terra"), "{message}");
    }
}

#[tokio::test]
async fn every_malformed_request_is_a_sandbox_invalid_request() {
    let running = proxy("http://127.0.0.1:9", 100_000).await;
    for (path, body, kind, expected) in [
        (
            "/v1/messages",
            "{",
            "invalid_request_error",
            "must be a JSON object",
        ),
        (
            "/v1/chat/completions",
            "[1]",
            "invalid_request",
            "must be a JSON object",
        ),
        (
            "/v1/messages",
            r#"{"messages":[]}"#,
            "invalid_request_error",
            "must name a model. Set `model` to one of this agent's configured models: `astra`, `claude-opus`, `glm-flash`.",
        ),
        (
            "/v1/chat/completions",
            r#"{"model":"glm-flash","stream":true,"stream":false}"#,
            "invalid_request",
            "repeats the top-level key `stream`; send it once.",
        ),
        (
            "/v1/chat/completions",
            r#"{"model":"glm-flash","models":["x/y"]}"#,
            "invalid_request",
            "OpenRouter fallback routing (`models` / `route`) is not allowed",
        ),
        (
            "/v1/chat/completions",
            r#"{"model":"glm-flash","route":"fallback"}"#,
            "invalid_request",
            "Remove the field.",
        ),
    ] {
        let response = running.post(path, body).send().await.unwrap();
        let message = sandbox_refusal(response, path, 400, kind).await;
        assert!(message.contains(expected), "{message}");
        assert!(
            !message.contains("x/y") && !message.contains("fallback\""),
            "{message}"
        );
    }
}

#[tokio::test]
async fn a_body_over_the_cap_is_refused_with_413() {
    let running = proxy("http://127.0.0.1:9", 100_000).await;
    let response = running
        .post(
            "/v1/chat/completions",
            vec![b' '; MAX_BODY_BYTES + 1024 * 1024],
        )
        .send()
        .await
        .unwrap();
    let message = sandbox_refusal(response, "/v1/chat/completions", 413, "request_too_large").await;
    assert!(message.contains("at most 8 MiB"), "{message}");
}

#[test]
fn a_cap_sized_body_of_deeply_nested_arrays_is_peeked() {
    let nested = format!("{}{}", "[".repeat(120), "]".repeat(120));
    let mut body = String::from(r#"{"model":"astra","messages":["#);
    while body.len() + nested.len() + 64 < MAX_BODY_BYTES {
        body.push_str(&nested);
        body.push(',');
    }
    body.push_str(r#"{"type":"image"}]}"#);
    let peek = dekopon_model::wire::RequestPeek::of(body.as_bytes()).unwrap();
    assert_eq!(peek.model, "astra");
    assert_eq!(peek.images, 1);
}

#[tokio::test]
async fn an_upstream_error_status_is_charged_nothing() {
    let (records, spans, _guard) = capture();
    let overloaded =
        r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#;
    let upstream = FakeUpstream::start(vec![Step::Write(
        format!(
            "HTTP/1.1 529 Overloaded\r\ncontent-type: application/json\r\nretry-after: 7\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{overloaded}",
            overloaded.len()
        )
        .into_bytes(),
    )])
    .await;
    let running = proxy(&upstream.url, 100_000).await;
    let response = running
        .post(
            "/v1/messages",
            r#"{"model":"claude-opus","stream":true,"messages":[]}"#,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 529);
    assert_eq!(response.headers()["retry-after"], "7");
    assert_eq!(response.text().await.unwrap(), overloaded);
    assert_eq!(used(&running.metering), 0);
    let span = spans.only();
    assert_eq!(span["outcome"], "failed");
    assert!(!span.contains_key("gen_ai.usage.input_tokens"));
    assert!(!span.contains_key("gen_ai.usage.output_tokens"));
    let records = records.0.lock().clone();
    assert_eq!(records.len(), 1, "{records:?}");
    for (field, value) in [
        ("outcome", "failed"),
        ("usage.input_tokens", "0"),
        ("usage.output_tokens", "0"),
    ] {
        assert_eq!(records[0][field], value, "{field}: {records:?}");
    }
}

#[tokio::test]
async fn a_guest_still_uses_the_proxy_key_for_anthropic_messages() {
    let answer = r#"{"type":"message","usage":{"input_tokens":5,"cache_read_input_tokens":11,"output_tokens":3}}"#;
    let upstream = FakeUpstream::start(vec![json("200 OK", answer)]).await;
    let running = proxy(&upstream.url, 100_000).await;
    let response = running
        .post(
            "/v1/messages",
            r#"{"model":"claude-opus","messages":[],"max_tokens":10}"#,
        )
        .header("x-api-key", "guest-key")
        .header("anthropic-version", "2023-06-01")
        .send()
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), answer);
    let request = upstream.request().to_ascii_lowercase();
    assert!(request.starts_with("post /v1/messages "));
    assert!(request.contains("x-api-key: sk-ant-proxy"));
    assert!(!request.contains("guest-key"));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&upstream.body()).unwrap()["model"],
        "claude-opus-4-1"
    );
    assert_eq!(used(&running.metering), 19);
}

#[tokio::test]
async fn count_tokens_is_forwarded_and_never_charged() {
    let (records, _, _guard) = capture();
    let upstream = FakeUpstream::start(vec![json("200 OK", r#"{"input_tokens":2095}"#)]).await;
    let running = proxy(&upstream.url, 100_000).await;
    let response = running
        .post(
            "/v1/messages/count_tokens",
            r#"{"model":"claude-opus","messages":[]}"#,
        )
        .header("anthropic-version", "2023-06-01")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), r#"{"input_tokens":2095}"#);
    let request = upstream.request().to_ascii_lowercase();
    assert!(
        request.starts_with("post /v1/messages/count_tokens "),
        "{request}"
    );
    assert!(request.contains("x-api-key: sk-ant-proxy"), "{request}");
    assert!(
        request.contains("anthropic-version: 2023-06-01"),
        "{request}"
    );
    assert_eq!(used(&running.metering), 0);
    assert!(records.0.lock().is_empty());
}

#[tokio::test]
async fn a_silent_upstream_stream_carries_pings() {
    let (_, spans, _guard) = capture();
    let upstream = FakeUpstream::start(vec![
        sse_head(),
        chunk(
            OPENAI_CHAT_COMPLETIONS_TWO_DELTAS
                .split_inclusive("\n\n")
                .next()
                .unwrap()
                .as_bytes(),
        ),
        Step::Wait(Duration::from_millis(400)),
        chunk(
            OPENAI_CHAT_COMPLETIONS_TWO_DELTAS
                .split_once("\n\n")
                .unwrap()
                .1
                .as_bytes(),
        ),
        end(),
    ])
    .await;
    let running = proxy_with(&upstream.url, 100_000, None, Duration::from_millis(100)).await;
    let text = running
        .post(
            "/v1/chat/completions",
            r#"{"model":"glm-flash","stream":true,"messages":[]}"#,
        )
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(text.matches(": ping\n\n").count() >= 2, "{text}");
    assert_eq!(
        text.replace(": ping\n\n", ""),
        OPENAI_CHAT_COMPLETIONS_TWO_DELTAS
    );
    let span = spans.only();
    assert_eq!(span["gen_ai.usage.input_tokens"], "120");
    assert_eq!(span["gen_ai.usage.output_tokens"], "30");
    assert_eq!(span["outcome"], "succeeded");
}

#[tokio::test]
async fn a_client_disconnect_mid_stream_charges_what_was_observed_once() {
    let (records, _, _guard) = capture();
    let first = OPENAI_CHAT_COMPLETIONS_TWO_DELTAS
        .split_inclusive("\n\n")
        .take(3)
        .collect::<String>();
    let upstream = FakeUpstream::start(vec![
        sse_head(),
        chunk(first.as_bytes()),
        Step::Wait(Duration::from_secs(10)),
    ])
    .await;
    let running = proxy_with(&upstream.url, 100_000, None, Duration::from_millis(50)).await;
    let body = r#"{"model":"glm-flash","stream":true,"messages":[]}"#;
    let mut response = running
        .post("/v1/chat/completions", body)
        .send()
        .await
        .unwrap();
    let mut seen = Vec::new();
    while !String::from_utf8_lossy(&seen).contains("hello.") {
        seen.extend_from_slice(&response.chunk().await.unwrap().unwrap());
    }
    drop(response);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while records.0.lock().is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let records = records.0.lock().clone();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["outcome"], "cancelled", "{records:?}");
    assert_eq!(records[0]["meter.via"], "proxy", "{records:?}");
    let input = Tokens::from_bytes(body.replace("glm-flash", "z-ai/glm-4.5-air").len()).0;
    assert_eq!(
        used(&running.metering),
        input + Tokens::from_bytes("Echoed hello.".len()).0
    );
}

#[tokio::test]
async fn a_client_that_drops_the_stream_records_cancelled_under_the_call_span() {
    use futures_util::StreamExt as _;
    let (records, spans, _guard) = capture();
    let first = OPENAI_CHAT_COMPLETIONS_TWO_DELTAS
        .split_inclusive("\n\n")
        .next()
        .unwrap();
    let upstream = FakeUpstream::start(vec![
        sse_head(),
        chunk(first.as_bytes()),
        Step::Wait(Duration::from_secs(60)),
    ])
    .await;
    let running = proxy(&upstream.url, 100_000).await;
    let body = r#"{"model":"glm-flash","stream":true,"messages":[]}"#;
    let request = running.post("/v1/chat/completions", body).build().unwrap();
    let response = crate::handle(
        axum::extract::State(Arc::clone(&running.proxy)),
        crate::Dialect::Chat,
        request.headers().clone(),
        axum::body::Body::from(body),
    )
    .await;
    let mut stream = response.into_body().into_data_stream();
    let mut seen = Vec::new();
    while !seen.windows(2).any(|bytes| bytes == b"\n\n") {
        seen.extend_from_slice(&stream.next().await.unwrap().unwrap());
    }
    drop(stream);
    let (id, span) = spans.only_with_id();
    assert_eq!(span["outcome"], "cancelled");
    let records = records.0.lock().clone();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["outcome"], "cancelled", "{records:?}");
    assert_eq!(records[0]["parent"], format!("{id:?}"), "{records:?}");
}

const AGENT_SETTINGS: [(Field, &str); 3] = [
    (Field::Temperature, "0.3"),
    (Field::MaxTokens, "512"),
    (Field::Provider, r#"{"allow_fallbacks":false}"#),
];

async fn inheriting(endpoint: &str) -> Running {
    let mut models = models(endpoint, None);
    for model in &mut models {
        if let Upstream::OpenRouter { settings, .. } = &mut model.upstream {
            *settings = AGENT_SETTINGS
                .iter()
                .map(|(field, raw)| (*field, (*raw).to_owned()))
                .collect();
        }
    }
    serve(
        models,
        Granted::Inherited("glm-flash".to_owned()),
        100_000,
        Duration::from_secs(20),
    )
    .await
}

#[tokio::test]
async fn an_inheriting_guest_reaches_one_upstream_call_on_its_agents_model_and_settings() {
    let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let running = inheriting(&upstream.url).await;
    let body = r#"{"model":"anything","messages":[],"stream":false,"temperature":1.5,"top_p":0.9}"#;
    let response = running
        .post("/v1/chat/completions", body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), USAGE_ANSWER);
    assert_eq!(upstream.requests.lock().len(), 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&upstream.body()).unwrap(),
        serde_json::json!({
            "model": "z-ai/glm-4.5-air",
            "messages": [],
            "stream": false,
            "temperature": 0.3,
            "top_p": 0.9,
            "max_tokens": 512,
            "provider": {"allow_fallbacks": false},
        })
    );
}

#[tokio::test]
async fn an_inheriting_guests_meter_record_names_the_agents_model_and_draws_on_its_budget() {
    let (records, _, _guard) = capture();
    let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let running = inheriting(&upstream.url).await;
    let response = running
        .post(
            "/v1/chat/completions",
            r#"{"model":"claude-opus","messages":[]}"#,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), USAGE_ANSWER);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let records = records.0.lock().clone();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["agent"], "gylmar");
    assert_eq!(records[0]["model.name"], "glm-flash");
    assert_eq!(records[0]["meter.via"], "proxy");
    assert_eq!(used(&running.metering), 7);
}

#[tokio::test]
async fn a_guest_named_model_is_overwritten_never_forwarded() {
    let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let running = inheriting(&upstream.url).await;
    let response = running
        .post(
            "/v1/chat/completions",
            r#"{"model":"glm-ungranted","messages":[]}"#,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let forwarded = upstream.body();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&forwarded).unwrap()["model"],
        "z-ai/glm-4.5-air"
    );
    assert!(!forwarded.contains("glm-ungranted"), "{forwarded}");
    assert!(!forwarded.contains("z-ai/glm-4.6"), "{forwarded}");
}

#[tokio::test]
async fn inherited_effort_follows_the_api_and_listed_effort_stays_the_callers() {
    use serde_json::json;
    let directory = tempfile::TempDir::new().unwrap();
    let path = directory.path().join("auth.json");
    std::fs::write(&path, r#"{"version":1,"access":"synthetic","refresh":"synthetic","expiresAt":18446744073709551615,"accountId":"synthetic"}"#).unwrap();
    let credential = Arc::new(dekopon_model_auth::chatgpt::CredentialFile::open(&path).unwrap());
    for (model, route, key, sibling) in [
        (
            "glm-flash",
            "/v1/chat/completions",
            "reasoning",
            json!({"summary":"auto"}),
        ),
        (
            "astra",
            "/v1/responses",
            "reasoning",
            json!({"summary":"auto"}),
        ),
        (
            "glm-flash",
            "/v1/messages",
            "output_config",
            json!({"format":{"type":"json_schema"}}),
        ),
        (
            "claude-opus",
            "/v1/messages",
            "output_config",
            json!({"format":{"type":"json_schema"}}),
        ),
    ] {
        for grant in [
            Granted::Inherited(model.into()),
            Granted::Listed(BTreeSet::from([model.into()])),
        ] {
            let (meter, spans, _guard) = capture();
            let inherited = matches!(grant, Granted::Inherited(_));
            let refusal = r#"{"error":{"message":"unsupported level"}}"#;
            let upstream = FakeUpstream::start(vec![json("400 Bad Request", refusal)]).await;
            let mut models = models(&upstream.url, Some(Arc::clone(&credential)));
            for model in &mut models {
                model.effort = Some(dekopon_core::Effort::High);
            }
            let running = serve(models, grant, 100_000, Duration::from_secs(20)).await;
            let mut request = json!({"model":model, "stream":true, key:sibling});
            request[key]["effort"] = json!("low");
            let response = running
                .post(route, request.to_string())
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 400);
            assert_eq!(response.text().await.unwrap(), refusal);
            assert_eq!(upstream.requests.lock().len(), 1);
            let body: serde_json::Value = serde_json::from_str(&upstream.body()).unwrap();
            if inherited {
                request[key]["effort"] = json!("high");
            }
            assert_eq!(body[key], request[key]);
            let span = spans.only();
            assert_eq!(span["model.name"], model);
            assert_eq!(span["http.response.status_code"], "400");
            for (fields, key) in [
                (&span, "gen_ai.request.reasoning.level"),
                (&meter.0.lock()[0], "model.effort"),
            ] {
                assert_eq!(
                    fields.get(key).map(String::as_str),
                    inherited.then_some("high")
                );
            }
            if inherited {
                for invalid in [json!(null), json!("high"), json!([])] {
                    request[key] = invalid;
                    let response = running
                        .post(route, request.to_string())
                        .send()
                        .await
                        .unwrap();
                    let code = if route == "/v1/messages" {
                        "invalid_request_error"
                    } else {
                        "invalid_request"
                    };
                    let message = sandbox_refusal(response, route, 400, code).await;
                    assert!(message.contains(key));
                }
                assert_eq!(upstream.requests.lock().len(), 1);
            }
        }
    }
}

#[tokio::test]
async fn openrouter_messages_preserve_guest_bytes_except_model_and_charge_anthropic_usage() {
    for granted in [
        Granted::Inherited("glm-flash".to_owned()),
        Granted::Listed(BTreeSet::from(["glm-flash".to_owned()])),
    ] {
        let answer = r#"{"id":"x","type":"message","content":[],"usage":{"input_tokens":5,"cache_creation_input_tokens":3,"cache_read_input_tokens":7,"output_tokens":2}}"#;
        let upstream = FakeUpstream::start(vec![json("200 OK", answer)]).await;
        let mut models = models(&format!("{}/api/", upstream.url), None);
        for model in &mut models {
            if let Upstream::OpenRouter { settings, .. } = &mut model.upstream {
                model.effort = Some(dekopon_core::Effort::High);
                *settings = [
                    (Field::MaxTokens, "512"),
                    (Field::Temperature, "0.3"),
                    (Field::TopP, "0.5"),
                    (Field::Provider, r#"{"only":["Anthropic"]}"#),
                ]
                .into_iter()
                .map(|(field, raw)| (field, raw.to_owned()))
                .collect();
            }
        }
        let inherited = matches!(granted, Granted::Inherited(_));
        let running = serve(models, granted, 100_000, Duration::from_secs(20)).await;
        let body = r#"{ "model" : "glm-flash", "max_tokens":1024, "max_tokens":2048,
 "temperature":1.5, "temperature":0.7, "top_p":0.9, "top_p":0.8,
 "system":[{"type":"text","text":"cached system","cache_control":{"type":"ephemeral","ttl":"1h"}}],
 "messages":[{"role":"user","content":[{"type":"text","text":"hello","cache_control":{"type":"ephemeral"}}]}] }"#;
        let response = running
            .post("/v1/messages", body)
            .header("authorization", "Bearer guest-bearer-sentinel")
            .header("x-api-key", "guest-key-sentinel")
            .header("proxy-authorization", "Bearer guest-proxy-sentinel")
            .header("cookie", "guest-cookie-sentinel")
            .header("anthropic-version", "2023-06-01")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), answer);
        assert_eq!(upstream.requests.lock().len(), 1);
        let request = upstream.request();
        let headers = request.split_once("\r\n\r\n").unwrap().0;
        assert_eq!(
            headers.lines().next(),
            Some("POST /api/v1/messages HTTP/1.1")
        );
        let credentials = headers
            .lines()
            .filter(|line| {
                line.split_once(':').is_some_and(|(name, _)| {
                    name.eq_ignore_ascii_case("authorization")
                        || name.eq_ignore_ascii_case("proxy-authorization")
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(credentials, ["authorization: Bearer sk-or-proxy"]);
        assert!(headers.contains("anthropic-version: 2023-06-01"));
        assert!(!headers.contains("guest-"));
        assert!(!headers.contains("x-api-key:"));
        let mut expected = body.replace("glm-flash", "z-ai/glm-4.5-air");
        if inherited {
            expected.insert_str(1, r#""output_config":{"effort":"high"},"#);
        }
        assert_eq!(upstream.body(), expected);
        assert_eq!(used(&running.metering), 17);
    }
}

#[tokio::test]
async fn openrouter_messages_refuse_fallback_routing_without_sending_or_charging() {
    let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let running = inheriting(&upstream.url).await;
    for field in [r#""models":["x/y"]"#, r#""route":"fallback""#] {
        let response = running
            .post("/v1/messages", format!(r#"{{"model":"anything",{field}}}"#))
            .send()
            .await
            .unwrap();
        let message = sandbox_refusal(response, "/v1/messages", 400, "invalid_request_error").await;
        assert_eq!(
            message,
            "dekopon sandbox: OpenRouter fallback routing (`models` / `route`) is not allowed; the sandbox pins each call to one configured model. Remove the field."
        );
    }
    assert!(upstream.requests.lock().is_empty());
    assert_eq!(used(&running.metering), 0);
}

#[tokio::test]
async fn openrouter_count_tokens_is_refused_before_any_upstream_call_and_never_charged() {
    let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let running = inheriting(&upstream.url).await;
    let response = running
        .post(
            "/v1/messages/count_tokens",
            r#"{"model":"claude-opus","messages":[]}"#,
        )
        .send()
        .await
        .unwrap();
    let message = sandbox_refusal(
        response,
        "/v1/messages/count_tokens",
        403,
        "permission_error",
    )
    .await;
    assert_eq!(
        message,
        "dekopon sandbox: this VM runs on its agent's model `glm-flash`, which is served on `/v1/chat/completions` or `/v1/messages`, not `/v1/messages/count_tokens`. Call it on its own path."
    );
    assert!(upstream.requests.lock().is_empty());
    assert_eq!(used(&running.metering), 0);
}

#[tokio::test]
async fn an_inheriting_chat_guest_refuses_repeated_generation_fields_before_forwarding() {
    let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let running = inheriting(&upstream.url).await;
    let response = running
        .post(
            "/v1/chat/completions",
            r#"{"model":"glm-flash","messages":[],"temperature":0.1,"temperature":0.2}"#,
        )
        .send()
        .await
        .unwrap();
    let message = sandbox_refusal(response, "/v1/chat/completions", 400, "invalid_request").await;
    assert_eq!(
        message,
        "dekopon sandbox: the request repeats the top-level key `temperature`; send it once."
    );
    assert!(upstream.requests.lock().is_empty());
    assert_eq!(used(&running.metering), 0);
}

#[tokio::test]
async fn a_listed_guest_forwards_duplicate_settings_keys_untouched() {
    let upstream = FakeUpstream::start(vec![json("200 OK", USAGE_ANSWER)]).await;
    let running = proxy(&upstream.url, 100_000).await;
    let response = running
        .post(
            "/v1/chat/completions",
            r#"{"model":"glm-flash","messages":[],"temperature":0.1,"temperature":0.2}"#,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        upstream.body(),
        r#"{"model":"z-ai/glm-4.5-air","messages":[],"temperature":0.1,"temperature":0.2}"#
    );
}

async fn json_body(response: reqwest::Response) -> serde_json::Value {
    serde_json::from_slice(&response.bytes().await.unwrap()).unwrap()
}

impl CurrentProxy for Arc<arc_swap::ArcSwap<ModelProxy>> {
    fn current(&self) -> Option<Arc<ModelProxy>> {
        Some(self.load_full())
    }
}
