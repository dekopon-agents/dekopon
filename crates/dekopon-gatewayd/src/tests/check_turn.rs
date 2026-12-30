use super::*;
use crate::transport::check::{CALLBACK, CheckTransport};
use axum::{body::Body, extract::Request, response::Response};

const SECRET: &[u8] = b"check-secret";

fn now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_secs()
}

fn body(timestamp: u64) -> Vec<u8> {
    serde_json::to_vec(&json!({"text": "are you there?", "timestamp": timestamp})).unwrap()
}

fn request(body: &[u8], signature: Option<String>) -> Request {
    let mut builder = Request::builder().method("POST").uri(CALLBACK);
    if let Some(signature) = signature {
        builder = builder.header("x-hub-signature-256", signature);
    }
    builder.body(Body::from(body.to_vec())).unwrap()
}

fn signed(body: &[u8]) -> Request {
    request(
        body,
        Some(format!("sha256={}", signature_hex(SECRET, body))),
    )
}

async fn outcome_of(response: Response) -> (reqwest::StatusCode, Value) {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

struct Check {
    transport: CheckTransport,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    serving: tokio::task::JoinHandle<crate::ServeOutcome>,
    _directory: tempfile::TempDir,
}

impl Check {
    async fn start(
        directory: tempfile::TempDir,
        broker: ResolvedBroker,
        models: Arc<dyn ModelFactory>,
        limit: Duration,
    ) -> Self {
        fs::write(
            directory.path().join("dekopon.yaml"),
            catalog_text(true, Some("reasoning")),
        )
        .unwrap();
        let mut doc = document(directory.path());
        doc["transports"][0] = json!({"kind": "checkWebhook", "name": "check",
            "bind": "127.0.0.1:9", "secretEnv": "PATH", "subject": SUBJECT});
        doc["routes"] = json!({"/local/check/dm": doc["routes"]["/fauxlack/dev/dm"]});
        doc["routes"]["/local/check/dm"]["memory"] = json!({"mode": "oneShot"});
        let config = resolved(directory.path(), &doc).await;
        let routes =
            Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
        let mut transport = CheckTransport::new(
            "check".into(),
            "127.0.0.1:9".parse().unwrap(),
            String::from_utf8(SECRET.to_vec()).unwrap(),
            dekopon_core::AttestedSubject::one(subject()).unwrap(),
            limit,
        )
        .unwrap();
        let events = transport.events_for_test();
        let drivers = BTreeMap::from([("check".to_owned(), transport.driver())]);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let serving = tokio::spawn(serve(
            runner_with(broker, models, 4),
            routes,
            Arc::default(),
            Arc::new(drivers),
            Arc::default(),
            events,
            async move {
                drop(stopped.await);
            },
            Duration::from_secs(5),
        ));
        Self {
            transport,
            stop: Some(stop),
            serving,
            _directory: directory,
        }
    }

    async fn send(&self, request: Request) -> (reqwest::StatusCode, Value) {
        outcome_of(self.transport.request_for_test(request).await).await
    }

    async fn shutdown(mut self) {
        drop(self.stop.take());
        tokio::time::timeout(Duration::from_secs(10), self.serving)
            .await
            .expect("gateway stops")
            .expect("gateway task");
    }
}

#[tokio::test]
async fn a_signed_check_answers_finished_once_the_model_replies() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = ModelScript::new([answer("Here.")]);
    let check = Check::start(
        directory,
        broker,
        Arc::new(Arc::clone(&models)),
        Duration::from_secs(30),
    )
    .await;
    let (capture, _guard) = capture_spans();

    let (status, body) = check.send(signed(&body(now()))).await;

    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(body, json!({"outcome": "answered"}));
    assert_eq!(models.requests(), 1);
    assert!(
        models
            .prompt(0)
            .iter()
            .any(|(_, text)| text.contains("are you there?")),
        "the check's text reached the model"
    );
    assert!(capture.records().iter().any(|record| matches!(record,
        dekopon_test_support::Record::Span { name: "gateway.message", .. }
        if record.field("outcome") == Some("answered"))));
    let request = observed.recv().await.expect("the turn opened a broker leg");
    let BrokerRequest::Capabilities {
        attestation: Some(claim),
        ..
    } = request.request
    else {
        panic!("a check turn opens a chat-scoped attested leg: {request:?}");
    };
    assert_eq!(claim.subjects.name().canonical(), SUBJECT);
    let scope = claim.scope.expect("chat scope");
    let delivery = scope.delivery.expect("a delivery identity");
    let records = capture.records();
    assert_eq!(
        records.iter().find_map(|record| record.field("message.id")),
        Some(delivery.as_str())
    );
    check.shutdown().await;
}

#[tokio::test]
async fn a_failed_model_call_answers_with_the_class_the_session_logged() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = ModelScript::results([]);
    let check = Check::start(
        directory,
        broker,
        Arc::new(Arc::clone(&models)),
        Duration::from_secs(30),
    )
    .await;
    let (capture, _guard) = capture_spans();

    let (status, body) = check.send(signed(&body(now()))).await;

    assert_eq!(status, reqwest::StatusCode::BAD_GATEWAY);
    let logged = capture.events_where("dekopon_gatewayd", &[("message", "gateway.session.failed")]);
    assert_eq!(logged.len(), 1);
    let class = logged[0].field("error.type").expect("failure class");
    assert_eq!(class, "protocol");
    assert_eq!(body, json!({"outcome": "failed", "errorType": class}));
    check.shutdown().await;
}

#[tokio::test]
async fn a_check_turn_that_calls_a_tool_finishes_after_the_tool_ran() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            upper_proposal("hi"),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
        ],
    )
    .await;
    let models = ModelScript::new([script_call("probe upper --text hi"), answer("HI")]);
    let check = Check::start(
        directory,
        broker,
        Arc::new(Arc::clone(&models)),
        Duration::from_secs(30),
    )
    .await;

    let (status, body) = check.send(signed(&body(now()))).await;

    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(body, json!({"outcome": "answered"}));
    let mut ran = Vec::new();
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Run { word, .. } = request.request {
            ran.push(word);
        }
    }
    assert_eq!(ran, ["probe"], "the stand-in tool ran once");
    assert_eq!(models.requests(), 2);
    assert!(
        models
            .prompt(1)
            .iter()
            .any(|(role, text)| *role == "tool" && text == "[exit code: 0]"),
        "the invocation's result reached the model: {:?}",
        models.prompt(1)
    );
    check.shutdown().await;
}

#[tokio::test]
async fn wrong_missing_and_stale_signatures_are_refused_without_a_turn() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = ModelScript::forbidden();
    let check = Check::start(
        directory,
        broker,
        Arc::new(Arc::clone(&models)),
        Duration::from_secs(30),
    )
    .await;
    let fresh = body(now());
    let stale = body(now() - 6 * 60);
    let wrong = format!("sha256={}", signature_hex(b"other-secret", &fresh));
    for refused in [
        request(&fresh, Some(wrong)),
        request(&fresh, None),
        signed(&stale),
    ] {
        let (status, body) = check.send(refused).await;
        assert_eq!(status, reqwest::StatusCode::UNAUTHORIZED);
        assert_eq!(body, Value::Null, "a refusal says nothing else");
    }
    check.shutdown().await;
    assert_eq!(models.requests(), 0);
    assert!(observed.try_recv().is_err(), "no turn reached the broker");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_check_while_one_runs_is_refused_as_busy() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = InterruptibleModel::new([answer("Here.")]);
    let check = Arc::new(
        Check::start(
            directory,
            broker,
            Arc::new(Arc::clone(&models)),
            Duration::from_secs(30),
        )
        .await,
    );

    let first = tokio::spawn({
        let check = Arc::clone(&check);
        async move { check.send(signed(&body(now()))).await }
    });
    models.wait_until_entered().await;
    let (status, body) = check.send(signed(&body(now()))).await;
    assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, json!({"outcome": "busy"}));
    models.release();
    let (status, body) = first.await.unwrap();
    assert_eq!(status, reqwest::StatusCode::OK);
    assert_eq!(body, json!({"outcome": "answered"}));
    Arc::into_inner(check).unwrap().shutdown().await;
}

#[tokio::test]
async fn a_check_past_its_limit_answers_timeout_and_stops_the_turn() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = InterruptibleModel::new([]);
    let limit = Duration::from_millis(300);
    let check = Check::start(directory, broker, Arc::new(Arc::clone(&models)), limit).await;

    tokio::time::pause();
    let ((status, body), ()) = tokio::join!(check.send(signed(&body(now()))), async {
        yield_until("the check reached the model", || models.requests() == 1).await;
        tokio::time::advance(limit).await;
        tokio::time::resume();
    });

    assert_eq!(status, reqwest::StatusCode::BAD_GATEWAY);
    assert_eq!(body, json!({"outcome": "timeout"}));
    tokio::time::timeout(Duration::from_secs(5), async {
        while models.interrupted.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the limit stops the running turn");
    check.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_whose_caller_leaves_stops_the_turn() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = InterruptibleModel::new([]);
    let check = Check::start(
        directory,
        broker,
        Arc::new(Arc::clone(&models)),
        Duration::from_secs(300),
    )
    .await;

    let waiting = tokio::spawn(check.transport.request_for_test(signed(&body(now()))));
    models.wait_until_entered().await;
    waiting.abort();

    tokio::time::timeout(Duration::from_secs(5), async {
        while models.interrupted.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a caller that leaves stops the running turn");
    check.shutdown().await;
}

#[tokio::test]
async fn a_check_webhook_without_its_secret_variable_is_refused() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["transports"][0] = json!({"kind": "checkWebhook", "name": "check",
        "bind": "127.0.0.1:9090", "subject": SUBJECT});
    doc["routes"] = json!({"/local/check/dm": doc["routes"]["/fauxlack/dev/dm"]});
    assert!(matches!(
        load(directory.path(), &doc).await,
        Err(ConfigError::Decode { .. })
    ));
    doc["transports"][0]["secretEnv"] = json!("CHECK_ABSENT_SECRET");
    doc["transports"][0]["subject"] = json!("drn:github:repo:owner:repo");
    assert!(matches!(
        load(directory.path(), &doc).await,
        Err(ConfigError::Decode { .. })
    ));
    doc["transports"][0]["subject"] = json!(SUBJECT);
    let resolved = resolved(directory.path(), &doc).await;
    assert!(matches!(
        resolved.transports.as_slice(),
        [config::TransportConfig::CheckWebhook {
            limit_ms: 300_000,
            ..
        }]
    ));
    let Err(error) = crate::prepare(&resolved, &RoutingTable::default()) else {
        panic!("an unset secret variable cannot boot");
    };
    assert!(matches!(error, crate::GatewaydError::Startup { problems }
        if matches!(problems.as_slice(), [crate::StartupProblem::Transport {
            transport, source: crate::transport::TransportError::MissingCredential { name }
        }] if transport == "check" && name == "CHECK_ABSENT_SECRET")));
}
