use super::*;
use crate::{
    routes::BoundRoute,
    session::{self, ConfiguredModels},
};
use dekopon_test_support::CaptureLayer;
use tokio::time::advance;
use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

fn settings(base: &str) -> Value {
    let mut config = document(Path::new("/tmp"));
    config["models"] = json!({});
    for name in ["first", "second"] {
        config["models"][name] = json!({
            "kind": "openaiCompatible", "model": name,
            "endpoint": format!("{base}/v1"), "stream": false, "timeoutMs": 60_000
        });
    }
    config["routes"]["/fauxlack/dev/dm"]["failover"] =
        json!([{"model":"first"},{"model":"second"}]);
    config["routes"]["/fauxlack/dev/dm"]["failoverSticky"] = json!("conversation");
    config
}

pub(super) fn chain(settings: Value) -> BoundRoute {
    let config = config::resolve(
        serde_json::from_value(settings).unwrap(),
        PathBuf::from("/tmp/dekopon-gatewayd.json"),
        &BrokerSocketDiscovery::new(None, None, None, None),
        501,
        config::LoadMode::Boot,
    )
    .unwrap();
    let table = RoutingTable::bind(&config, &catalog(true, None)).unwrap();
    table.first_route().clone()
}

pub(super) fn response(status: u16, body: Value) -> Vec<u8> {
    let body = body.to_string();
    format!("HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).into_bytes()
}

fn done() -> Vec<u8> {
    response(
        200,
        json!({"choices":[{"message":answer("done"),"finish_reason":"stop"}]}),
    )
}

pub(super) async fn turn(
    runner: &Arc<SessionRunner>,
    route: &BoundRoute,
    inbound: InboundMessage,
    driver: Arc<dyn ChatDriver>,
) {
    run_session(Arc::clone(runner), route.clone(), inbound, driver).await;
}

#[tokio::test]
async fn failover_keeps_the_tool_result_after_three_attempts_and_names_the_answering_model() {
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let observed = Arc::clone(&requests);
    let base = serve_http(move |path, _, body| {
        assert_eq!(path, "/v1/chat/completions");
        let mut requests = observed.lock();
        requests.push(serde_json::from_str(body).unwrap());
        match requests.len() {
            1 => response(
                200,
                json!({"choices":[{
                    "message":script_call("probe upper --text hi; echo completed"),
                    "finish_reason":"tool_calls"
                }]}),
            ),
            2..=4 => response(503, json!({})),
            _ => done(),
        }
    });
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            upper_proposal("hi"),
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
            probe_listing(),
            probe_listing(),
        ],
    )
    .await;
    let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
    let mut config = settings(&base);
    config["routes"]["/fauxlack/dev/dm"]["failoverSticky"] = json!({"idleTimeoutMs":120_000});
    let mut route = chain(config);
    route.limits.max_steps = 2;
    let slack_http = spawn_http_mock(slack_handler(Vec::new()));
    let driver = slack(&slack_http.base).driver();
    for (index, wait) in [0, 10, 121].into_iter().enumerate() {
        tokio::time::pause();
        advance(Duration::from_secs(wait)).await;
        tokio::time::resume();
        let mut inbound = message("question");
        inbound.reply = ReplyTarget::Slack {
            channel: "d0123abc".into(),
            thread_ts: None,
        };
        inbound.message_id = MessageId::Native(format!("turn-{index}"));
        turn(&runner, &route, inbound, Arc::clone(&driver)).await;
    }
    assert_one_probe(&mut observed);
    let requests = requests.lock();
    assert_eq!(
        requests
            .iter()
            .map(|r| r["model"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "first", "first", "first", "first", "second", "second", "first"
        ]
    );
    for request in &requests[2..=4] {
        assert_eq!(request["messages"], requests[1]["messages"]);
    }
    let tool = requests[4]["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(tool["role"], "tool");
    assert_eq!(tool["tool_call_id"], "script-call");
    assert!(tool["content"].as_str().unwrap().contains("completed"));
    let notice = "second (switched from first)";
    assert_eq!(
        requests[5]["messages"].to_string().matches(notice).count(),
        1
    );
    assert!(!requests[6]["messages"].to_string().contains(notice));
    assert_footers(&slack_http);
}

fn assert_one_probe(observed: &mut mpsc::UnboundedReceiver<RequestEnvelope>) {
    let mut invocations = 0;
    while let Ok(request) = observed.try_recv() {
        if let BrokerRequest::Run { word, .. } = request.request {
            assert_eq!(word, "probe");
            invocations += 1;
        }
    }
    assert_eq!(invocations, 1);
}

fn assert_footers(slack_http: &HttpMock) {
    let posts = slack_http
        .calls()
        .into_iter()
        .filter(|(path, _)| path == "/api/chat.postMessage")
        .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 3);
    for (post, prefix) in
        posts
            .iter()
            .zip(["second (switched from first) · 1 step", "second", "first"])
    {
        assert_eq!(post["text"], "done");
        assert!(
            post["blocks"][1]["elements"][0]["text"]
                .as_str()
                .unwrap()
                .starts_with(&format!("› {prefix} · ")),
            "{post}"
        );
    }
}

#[tokio::test]
async fn failover_stops_on_client_and_policy_errors_and_reports_only_the_last_cause() {
    for (status, body, expected, calls) in [
        (400, json!({}), FAILURE_REPLY, 1),
        (
            400,
            json!({"error":{"code":"invalid_grant"}}),
            FAILURE_REPLY,
            1,
        ),
        (401, json!({}), session::MODEL_AUTHENTICATION_REPLY, 1),
        (
            503,
            json!({"error":{"code":"content_filter","message":"blocked"}}),
            session::MODEL_DECLINED_REPLY,
            1,
        ),
        (402, json!({}), session::MODEL_RATE_LIMITED_REPLY, 4),
        (503, json!({}), session::MODEL_RATE_LIMITED_REPLY, 6),
        (0, json!({}), session::MODEL_RATE_LIMITED_REPLY, 6),
    ] {
        let models = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&models);
        let base = serve_http(move |_, _, request| {
            let model = serde_json::from_str::<Value>(request).unwrap()["model"].clone();
            observed.lock().push(model.clone());
            if model == "first" {
                if status == 0 {
                    Vec::new()
                } else {
                    response(status, body.clone())
                }
            } else {
                response(429, json!({}))
            }
        });
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let driver = Arc::new(RecordingDriver::default());
        let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
        let route = chain(settings(&base));
        turn(
            &runner,
            &route,
            message("question"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(driver.replies(), [expected], "{status}");
        let models = models.lock();
        assert_eq!(models.len(), calls, "{status}");
        assert_eq!(models[0], "first");
        assert_eq!(
            models.iter().filter(|model| **model == "second").count(),
            if calls == 1 { 0 } else { 3 }
        );
    }
}

async fn assert_failed_renewal(token_base: &str, steps: Value, backup_calls: usize, reply: &str) {
    let backup = spawn_http_mock(
        |_, _| json!({"choices":[{"message":answer("done"),"finish_reason":"stop"}]}),
    );
    let directory = temporary();
    let auth_file = directory.path().join("auth.json");
    let mut config = settings(&backup.base);
    config["models"]["first"] = json!({
        "kind":"chatgptSubscription", "model":"first",
        "authFile":auth_file, "timeoutMs":60_000
    });
    if steps.as_array().unwrap().len() == 1 {
        config["routes"]["/fauxlack/dev/dm"]["failoverSticky"] = Value::Null;
    }
    config["routes"]["/fauxlack/dev/dm"]["failover"] = steps;
    let models = ConfiguredModels::default();
    let login = json!({
        "version":1, "access":"synthetic", "refresh":"synthetic",
        "expiresAt":0, "accountId":"synthetic"
    });
    models.insert_credential_for_test(
        dekopon_model_auth::chatgpt::CredentialFile::from_document_at_local_endpoints(
            &auth_file,
            login.to_string().as_bytes(),
            token_base,
        )
        .unwrap(),
    );
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let runner = runner_with(broker, Arc::new(models), 4);
    let driver = Arc::new(RecordingDriver::default());
    turn(
        &runner,
        &chain(config),
        message("question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), [reply]);
    assert_eq!(backup.calls().len(), backup_calls);
}

#[tokio::test]
async fn a_login_renewal_that_never_connects_goes_to_the_backup_model() {
    let closed = "http://127.0.0.1:1";
    let both = json!([{"model":"first"},{"model":"second"}]);
    assert_failed_renewal(closed, both, 1, "done").await;
    let alone = json!([{"model":"first"}]);
    assert_failed_renewal(closed, alone, 0, session::MODEL_PROVIDER_REPLY).await;
}

#[tokio::test]
async fn a_login_renewal_the_service_received_is_sent_once() {
    let cut_short = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{".to_vec();
    for (response, failover, backup_calls, reply) in [
        (Vec::new(), true, 1, "done"),
        (cut_short.clone(), true, 1, "done"),
        (Vec::new(), false, 0, session::MODEL_PROVIDER_REPLY),
        (cut_short, false, 0, session::MODEL_PROVIDER_REPLY),
        (
            response(400, json!({"error":"invalid_grant"})),
            true,
            0,
            session::MODEL_AUTHENTICATION_REPLY,
        ),
        (
            response(
                400,
                json!({"error":"invalid_request","error_description":"invalid_grant"}),
            ),
            true,
            0,
            FAILURE_REPLY,
        ),
        (
            response(401, json!({"error":"invalid_grant"})),
            true,
            0,
            session::MODEL_AUTHENTICATION_REPLY,
        ),
    ] {
        let renewals = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&renewals);
        let base = serve_http(move |path, _, _| {
            observed.lock().push(path.to_owned());
            response.clone()
        });
        let steps = if failover {
            json!([{"model":"first"},{"model":"second"}])
        } else {
            json!([{"model":"first"}])
        };
        assert_failed_renewal(&base, steps, backup_calls, reply).await;
        assert_eq!(*renewals.lock(), ["/token"]);
    }
}

#[tokio::test(start_paused = true)]
async fn an_empty_account_switches_immediately_but_a_plain_429_retries_in_place() {
    for (body, models, delays) in [
        (
            json!({"error":{"type":"credit_balance_exhausted"}}),
            &["first", "second"][..],
            &[][..],
        ),
        (
            json!({}),
            &["first", "first", "first"][..],
            &["2000", "5000"][..],
        ),
    ] {
        let (capture, _guard) = capture_spans();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&requests);
        let base = serve_http(move |_, _, request| {
            let model = serde_json::from_str::<Value>(request).unwrap()["model"].clone();
            let mut requests = observed.lock();
            let refuse = model == "first" && requests.len() < 2;
            requests.push(model);
            if refuse {
                response(429, body.clone())
            } else {
                done()
            }
        });
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
        let route = chain(settings(&base));
        let driver = Arc::new(RecordingDriver::default());
        let mut session = std::pin::pin!(turn(
            &runner,
            &route,
            message("question"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        while futures_util::poll!(&mut session).is_pending() {
            advance(Duration::from_millis(1)).await;
        }
        assert_eq!(*requests.lock(), models);
        assert_eq!(driver.replies(), ["done"]);
        let waits = capture.events_where("dekopon_model", &[("message", "model.retry.wait")]);
        assert_eq!(
            waits
                .iter()
                .map(|wait| wait.field("delay_ms").unwrap())
                .collect::<Vec<_>>(),
            delays
        );
        let notices = capture.events_where(
            "dekopon_gatewayd",
            &[("message", "gateway.progress"), ("kind", "retrying")],
        );
        assert_eq!(notices.len(), delays.len());
    }
}

#[tokio::test]
async fn failover_after_rate_limiting_sticks_only_in_the_same_conversation_and_route() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&requests);
    let base = serve_http(move |_, _, body| {
        let mut models = observed.lock();
        models.push(serde_json::from_str::<Value>(body).unwrap()["model"].clone());
        if models.len() <= 3 {
            response(429, json!({}))
        } else {
            done()
        }
    });
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
    let route = chain(settings(&base));
    let rebound = chain(settings(&base));
    let driver = Arc::new(RecordingDriver::default());
    for (target, id) in [
        (&route, "here"),
        (&route, "elsewhere"),
        (&route, "here"),
        (&rebound, "here"),
    ] {
        let mut inbound = message("question");
        inbound.conversation.id = id.to_owned();
        turn(
            &runner,
            target,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(
        *requests.lock(),
        [
            "first", "first", "first", "second", "first", "second", "first"
        ]
    );
    assert_eq!(driver.replies(), ["done"; 4]);
}

#[tokio::test]
async fn a_failed_turn_returns_the_chat_to_the_first_model_and_a_stopped_one_does_not() {
    for sticky in [json!("conversation"), json!({"idleTimeoutMs": 120_000})] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
        let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let (observed, stopping) = (Arc::clone(&requests), Arc::clone(&runner));
        let base = serve_http(move |_, _, body| {
            let mut models = observed.lock();
            models.push(serde_json::from_str::<Value>(body).unwrap()["model"].clone());
            match models.len() {
                4 | 9 => done(),
                5 => {
                    assert_eq!(
                        stopping
                            .gate
                            .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
                            .running,
                        CancelOutcome::Cancelled
                    );
                    response(429, json!({}))
                }
                _ => response(429, json!({})),
            }
        });
        let mut config = settings(&base);
        config["routes"]["/fauxlack/dev/dm"]["failoverSticky"] = sticky.clone();
        let route = chain(config);
        let driver = Arc::new(RecordingDriver::default());
        for _ in 0..4 {
            turn(
                &runner,
                &route,
                message("question"),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        assert_eq!(
            *requests.lock(),
            [
                "first", "first", "first", "second", "second", "second", "second", "second",
                "first"
            ],
            "{sticky}"
        );
        assert_eq!(
            driver.replies(),
            [
                "done",
                session::STOPPED_REPLY,
                session::MODEL_RATE_LIMITED_REPLY,
                "done"
            ],
            "{sticky}"
        );
    }
}

#[tokio::test]
async fn failover_retries_only_unframed_truncation_before_output() {
    for partial in [
        b"data: {\"choices\":[".as_slice(),
        b"data: {\"id\":\"\xf0\x9f",
    ] {
        assert_stream_failover(partial.to_vec(), 3, 1, "done").await;
        assert_stream_failover([partial, b"\n\n"].concat(), 1, 0, FAILURE_REPLY).await;
    }
}

pub(crate) fn answer_events(text: &str) -> String {
    format!(
        "data: {}\n\n",
        json!({"choices":[{"delta":{"content":text}}]})
    )
}

pub(crate) fn dropped_after(sent: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sent}",
        sent.len() + 1
    )
    .into_bytes()
}

fn streamed_done() -> Vec<u8> {
    streamed(&answer_events("done"))
}

pub(crate) fn streamed(events: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n{events}data: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"delta":{},"finish_reason":"stop"}]})
    )
    .into_bytes()
}

pub(super) fn streaming_settings(base: &str) -> Value {
    let mut config = settings(base);
    config["models"]["first"]["stream"] = json!(true);
    config
}

#[tokio::test]
async fn failover_replays_a_partial_answer_only_where_no_person_could_see_it() {
    let streaming = || RecordingDriver::default().with_stream(2_000, Duration::from_millis(10));
    for (driver, stream, calls, partial) in [
        (
            RecordingDriver::default(),
            true,
            &["first", "first", "first", "second"][..],
            Some("true"),
        ),
        (
            streaming(),
            false,
            &["first", "first", "first", "second"],
            Some("true"),
        ),
        (streaming(), true, &["first"], None),
    ] {
        let models = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&models);
        let base = serve_http(move |_, _, body| {
            let model = serde_json::from_str::<Value>(body).unwrap()["model"].clone();
            observed.lock().push(model.clone());
            if model == "first" {
                dropped_after(&answer_events("partial"))
            } else {
                done()
            }
        });
        let mut route = chain(streaming_settings(&base));
        route.indicators.insert(
            ConversationKind::DirectMessage,
            Arc::new(ResolvedLiveness {
                settings: LivenessSettings {
                    stream,
                    ..LivenessSettings::default()
                },
                ..ResolvedLiveness::default()
            }),
        );
        let mut inbound = message("question");
        inbound.liveness = Some(LivenessTarget::Discord {
            channel_id: "200000000000000001".into(),
            message_id: "300000000000000002".into(),
            conversation_id: inbound.conversation.key(),
        });
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
        let driver = Arc::new(driver);
        let capture = CaptureLayer::workspace();
        let subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        turn(
            &runner,
            &route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        drop(subscriber);
        assert_eq!(*models.lock(), calls);
        let switches = capture.events_where(
            "dekopon_gatewayd::session::failover",
            &[("message", "gateway.model.failover")],
        );
        assert_eq!(
            switches
                .iter()
                .map(|event| event.field("output.partial"))
                .collect::<Vec<_>>(),
            partial.map(Some).into_iter().collect::<Vec<_>>()
        );
        if partial.is_some() {
            assert_eq!(driver.replies(), ["done"]);
            assert!(!driver.rendered().concat().contains("partial"));
        } else {
            assert!(
                driver
                    .rendered()
                    .concat()
                    .contains(session::MODEL_PROVIDER_REPLY)
            );
        }
    }
}

#[tokio::test]
async fn an_answer_lost_out_of_sight_is_posted_once_from_the_second_try_and_the_half_forgotten() {
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let observed = Arc::clone(&requests);
    let base = serve_http(move |_, _, body| {
        let mut requests = observed.lock();
        requests.push(serde_json::from_str(body).unwrap());
        if requests.len() == 1 {
            dropped_after(&answer_events(&"half ".repeat(100)))
        } else {
            streamed_done()
        }
    });
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
    let route = chain(streaming_settings(&base));
    let driver = Arc::new(RecordingDriver::default());
    for text in ["question", "next question"] {
        turn(
            &runner,
            &route,
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.replies(), ["done"; 2]);
    let requests = requests.lock();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0], requests[1]);
    let remembered = requests[2]["messages"].to_string();
    assert!(remembered.contains("done"), "{remembered}");
    assert!(!remembered.contains("half half"), "{remembered}");
}

#[tokio::test]
async fn stopping_the_second_try_at_a_lost_answer_ends_the_turn() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
    let calls = Arc::new(AtomicUsize::new(0));
    let (observed, stopping) = (Arc::clone(&calls), Arc::clone(&runner));
    let base = serve_http(move |_, _, _| {
        if observed.fetch_add(1, Ordering::Relaxed) == 1 {
            assert_eq!(
                stopping
                    .gate
                    .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
                    .running,
                CancelOutcome::Cancelled
            );
        }
        dropped_after(&answer_events("partial"))
    });
    let driver = Arc::new(RecordingDriver::default());
    turn(
        &runner,
        &chain(streaming_settings(&base)),
        message("question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(driver.replies(), [session::STOPPED_REPLY]);
}

async fn assert_stream_failover(response: Vec<u8>, attempts: usize, switches: usize, reply: &str) {
    let http = spawn_raw_http_mock(move |_| (200, "text/event-stream", response.clone()));
    let fallback = spawn_http_mock(
        |_, _| json!({"choices":[{"message":answer("done"),"finish_reason":"stop"}]}),
    );
    let mut config = settings(&http.base);
    config["models"]["first"]["stream"] = json!(true);
    config["models"]["second"]["endpoint"] = json!(format!("{}/v1", fallback.base));
    let route = chain(config);
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
    let driver = Arc::new(RecordingDriver::default());
    turn(
        &runner,
        &route,
        message("question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(http.calls().len(), attempts);
    assert_eq!(fallback.calls().len(), switches);
    assert_eq!(driver.replies(), [reply]);
}

#[tokio::test]
async fn failover_continues_on_the_new_model_after_a_timeout() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let script = ModelScript::results([
        Err(InferenceError::DeadlineExceeded),
        Ok(script_call("echo ready")),
        Ok(answer("done")),
    ]);
    let runner = runner(broker, Arc::clone(&script), 4);
    let route = chain(settings("http://127.0.0.1:1"));
    let driver = Arc::new(RecordingDriver::default());
    turn(
        &runner,
        &route,
        message("question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(script.builds(), 2);
    assert_eq!(script.requests(), 3);
    assert_eq!(driver.replies(), ["done"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_the_turn_never_tries_the_next_model() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let script = InterruptibleModel::new([answer("unexpected")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&script)), 4);
    let route = chain(settings("http://127.0.0.1:1"));
    let driver = Arc::new(RecordingDriver::default());
    let work = run_session(
        Arc::clone(&runner),
        route,
        message("question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    );
    tokio::join!(work, async {
        script.wait_until_entered().await;
        assert_eq!(
            runner
                .gate
                .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
                .running,
            CancelOutcome::Cancelled
        );
    });
    assert_eq!(script.requests(), 1);
    assert_eq!(driver.replies(), [session::STOPPED_REPLY]);
}

#[tokio::test]
async fn failover_never_bypasses_the_local_budget() {
    use super::slack_removals::{Reply, ScriptedSlack, target};
    use dekopon_model_token_governor::{Budget, MeterSpec, Metering, Tokens, UnixMillis};

    for (model, requests, shared) in [
        ("first", 0, false),
        ("second", 1, false),
        ("second", 1, true),
    ] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let script = ModelScript::results([
            Err(InferenceError::DeadlineExceeded),
            Ok(answer("unexpected")),
        ]);
        let mut runner = runner(broker, Arc::clone(&script), 4);
        let mut config = settings("http://127.0.0.1:1");
        config["routes"]["/fauxlack/dev/dm"]["failover"]
            .as_array_mut()
            .unwrap()
            .push(json!({"model":"first"}));
        let mut route = chain(config);
        let meters = [MeterSpec::Rolling {
            limit: Tokens(10),
            period: Duration::from_secs(3600),
        }];
        let budget = if shared {
            Budget::for_model(model.into(), &meters, UnixMillis::now())
        } else {
            Budget::new(
                route.agent.clone(),
                Some(BTreeSet::from([model.to_owned()])),
                &meters,
                UnixMillis::now(),
            )
        };
        Arc::get_mut(&mut runner).unwrap().metering =
            Arc::new(Metering::new(vec![budget], Metering::system_clock()));
        let mut inbound = owned_slack_message("Review", false);
        inbound.liveness = Some(target("c0123abc"));
        route.indicators.insert(
            inbound.conversation.kind,
            super::slack_card::liveness_with(ProgressSurface::Card),
        );
        let http = ScriptedSlack::start(|_, _| Reply::Taken);
        turn(&runner, &route, inbound, slack(&http.base).driver()).await;
        assert_eq!(script.builds(), requests + 1);
        assert_eq!(script.requests(), requests);
        assert!(
            http.calls
                .lock()
                .iter()
                .all(|(_, body)| !body.to_string().contains("switched"))
        );
        let thread = http.thread();
        assert_eq!(thread.len(), 1, "{thread:?}");
        assert!(thread[0]["text"].as_str().unwrap().contains(if shared {
            "the model second's whole 10-token budget"
        } else {
            "my whole 10-token budget"
        }));
    }
}

fn private_route(base: &str, transport: &str, choices: &[&str]) -> BoundRoute {
    let mut config = settings(base);
    config["transports"][0] = json!({
        "kind":"slackSocketMode", "name":transport,
        "appTokenEnv":"SLACK_APP_TOKEN", "botTokenEnv":"SLACK_BOT_TOKEN"
    });
    config["routes"] =
        json!({(format!("/slack/{transport}")): config["routes"]["/fauxlack/dev/dm"]});
    config["routes"][format!("/slack/{transport}")]["menu"] = json!(choices);
    config["models"]["alternate"] = config["models"]
        .as_object_mut()
        .unwrap()
        .remove("second")
        .unwrap();
    config["routes"][format!("/slack/{transport}")]["failover"][1]["model"] = json!("alternate");
    chain(config)
}

fn private_thread_events() -> Vec<Value> {
    let first = "1700000000.000001";
    let second = "1700000000.000002";
    let reply = |ts, root| {
        let mut event = direct_message("u9xyz", ts, "continue");
        event["thread_ts"] = json!(root);
        event
    };
    let events = [
        direct_message("u9xyz", first, "pick alternate"),
        direct_message("u9xyz", second, "new thread"),
        reply("1700000000.000003", first),
        reply("1700000000.000004", second),
        channel_message(
            "u9xyz",
            "1700000000.000005",
            Some(first),
            "<@u0botbot> shared",
        ),
        direct_message("u7abc", "1700000000.000006", "other person"),
        reply("1700000000.000013", "1699999999.000001"),
        reply("1700000000.000007", first),
        reply("1700000000.000008", second),
        direct_message("u9xyz", "1700000000.000009", "reset"),
        direct_message("u9xyz", "1700000000.000010", "after reset"),
        reply("1700000000.000011", second),
        reply("1700000000.000012", second),
    ];
    events
        .into_iter()
        .enumerate()
        .map(|(index, event)| events_envelope(&format!("event-{index}"), event))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn private_slack_threads_keep_their_starting_model_across_restart_until_withdrawn() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&requests);
    let base = serve_http(move |path, _, body| {
        assert_eq!(path, "/v1/chat/completions");
        observed
            .lock()
            .push(serde_json::from_str::<Value>(body).unwrap()["model"].clone());
        done()
    });
    let directory = temporary();
    let options = crate::store::DurableSettings {
        path: directory.path().join("settings.sqlite"),
        sync: crate::store::SyncMode::Normal,
    };
    let socket = spawn_socket_mock(private_thread_events());
    let http = spawn_http_mock(slack_handler(vec![socket.url]));
    let mut slack = slack(&http.base);
    slack.connect().await.unwrap();
    let mut principals = ["alice"; 16];
    principals[6] = "bob";
    let (broker, _) = host_action_responses(
        directory.path(),
        principal_listings(&principals),
        &[crate::wake::DELIVER_WAKE_CAPABILITY],
    )
    .await;
    let driver = Arc::new(RecordingDriver::default());
    let mut background = Vec::new();
    for (start, expected) in [
        (
            0,
            &[
                "first", "second", "first", "second", "first", "first", "first",
            ][..],
        ),
        (
            7,
            &["first", "second", "second", "first", "second", "first"][..],
        ),
    ] {
        let store = crate::store::DurableStore::acquire(&options).unwrap().store;
        let mut runner = Arc::into_inner(runner_with(
            broker.clone(),
            Arc::new(ConfiguredModels::default()),
            4,
        ))
        .unwrap();
        runner.durable = Some(Arc::clone(&store));
        let runner = Arc::new(runner);
        let mut route = private_route(&base, slack.name(), &["alternate"]);
        for (offset, &model) in expected.iter().enumerate() {
            let index = start + offset;
            let message = next_message(&mut slack).await;
            if index == 12 {
                route = private_route(&base, slack.name(), &["first"]);
            }
            let notice = match index {
                1 => Some(
                    crate::wake::Anchor::for_job(&message, &route)
                        .unwrap()
                        .job_inbound(dekopon_process::JobId::new(1), "finished".into(), None),
                ),
                11 | 12 => Some(
                    crate::wake::Anchor::from_inbound(&message, &route)
                        .unwrap()
                        .inbound(
                            (dekopon_agent::wake::WakeId(1), std::time::SystemTime::now()),
                            "reminder".into(),
                            ("scheduled".into(), crate::wake::Owed::Turn),
                            crate::wake::WakeOrigin::Scheduled,
                            crate::wake::WakeTurn::default(),
                        ),
                ),
                _ => None,
            };
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
            assert_eq!(*requests.lock(), [model], "turn {index}");
            requests.lock().clear();
            if let Some(notice) = notice {
                run_session(
                    Arc::clone(&runner),
                    route.clone(),
                    notice,
                    Arc::clone(&driver) as Arc<dyn ChatDriver>,
                )
                .await;
                background.push(std::mem::take(&mut *requests.lock()));
            }
            let patch = match index {
                0 => json!({"set":{"threadModel":"alternate"}}),
                9 => json!({"reset":["threadModel"]}),
                _ => continue,
            };
            store
                .patch_settings(
                    &"alice".parse().unwrap(),
                    &route.agent,
                    serde_json::from_value(patch).unwrap(),
                )
                .unwrap();
        }
    }
    assert_eq!(background, [["second"], ["second"], ["first"]]);
    assert_eq!(driver.replies(), ["done"; 16]);
}

const ECHOED_PROMPT: &str = "meet me at noon";
const ROUTER_KEY: &str = "synthetic-router-key";

struct Routers(String);

impl ModelFactory for Routers {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        let client = dekopon_model::openrouter::OpenRouterClient::new(
            model.vendor_model(),
            ROUTER_KEY.to_owned(),
            Duration::from_secs(10),
            Default::default(),
            &[],
        )?
        .with_loopback_endpoint(&self.0)?;
        Ok(Arc::new(dekopon_model::blocking::BlockingModel::new(
            Arc::new(dekopon_model::inference::ModelClient::OpenRouter(client)),
            runtime,
            cancel,
            Duration::from_secs(10),
        )))
    }
}

struct RouterTurn {
    called: Vec<Value>,
    replies: Vec<String>,
    capture: CaptureLayer,
}

async fn router_turn(failed: Vec<u8>, models: &[&str]) -> RouterTurn {
    let called = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&called);
    let base = serve_http(move |_, _, body| {
        let model = serde_json::from_str::<Value>(body).unwrap()["model"].clone();
        observed.lock().push(model.clone());
        if model == "first" {
            failed.clone()
        } else {
            streamed_done()
        }
    });
    let mut config = settings(&base);
    config["models"] = models
        .iter()
        .map(|name| {
            (
                (*name).to_owned(),
                json!({
                    "kind": "openrouter", "model": name,
                    "apiKeyEnv": "DEKOPON_ROUTER_TEST_KEY", "timeoutMs": 10_000
                }),
            )
        })
        .collect();
    let route = config["routes"]["/fauxlack/dev/dm"]
        .as_object_mut()
        .unwrap();
    if let [only] = models {
        route.remove("failover");
        route.remove("failoverSticky");
        route.insert("model".to_owned(), json!(only));
    }
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let driver = Arc::new(RecordingDriver::default());
    let (capture, guard) = capture_spans();
    turn(
        &runner_with(broker, Arc::new(Routers(base)), 4),
        &chain(config),
        message("question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    drop(guard);
    let called = called.lock().clone();
    RouterTurn {
        called,
        replies: driver.replies(),
        capture,
    }
}

fn router_stream_error(chunk: &Value) -> Vec<u8> {
    format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {chunk}\n\n").into_bytes()
}

#[tokio::test]
async fn an_error_from_a_named_provider_moves_on_and_is_logged_with_its_name_and_code() {
    let leaked = format!("{ECHOED_PROMPT} {ROUTER_KEY}");
    let refused = response(
        404,
        json!({"error":{"code":404,"message":"Provider returned error","metadata":{
            "provider_name":"Example AI Studio","provider_code":"model_not_found",
            "error_type":"not_found","raw":leaked,"flagged_input":leaked
        }}}),
    );
    let streamed = router_stream_error(&json!({
        "id":"gen-1","object":"chat.completion.chunk","created":1,"model":"first",
        "provider":"Example AI Studio",
        "error":{"code":404,"message":"Provider returned error","metadata":{
            "error_type":"not_found","provider_code":"model_not_found","raw":leaked
        }},
        "choices":[{"index":0,"delta":{"content":""},"finish_reason":"error"}]
    }));
    for failed in [refused, streamed] {
        let named = [
            ("model.upstream", "Example AI Studio"),
            ("model.upstream_code", "model_not_found"),
            ("provider.code", "404"),
            ("provider.error_type", "not_found"),
        ];
        let alone = router_turn(failed.clone(), &["first"]).await;
        assert_eq!(alone.called, ["first"]);
        assert_eq!(alone.replies, [session::MODEL_PROVIDER_REPLY]);
        let stopped = alone
            .capture
            .events_where("dekopon_gatewayd", &[("message", "gateway.turn.failed")]);
        let [stopped] = stopped.as_slice() else {
            panic!("{stopped:?}")
        };
        for (field, value) in named {
            assert_eq!(stopped.field(field), Some(value), "{field}");
        }
        for (field, value) in named {
            assert!(
                alone.capture.records().iter().any(|record| {
                    matches!(
                        record,
                        dekopon_test_support::Record::Span {
                            name: "model.complete",
                            ..
                        }
                    ) && record.field(field) == Some(value)
                }),
                "{field}"
            );
        }

        let moved = router_turn(failed, &["first", "second"]).await;
        assert_eq!(moved.called, ["first", "second"]);
        assert_eq!(moved.replies, ["done"]);
        let switches = moved.capture.events_where(
            "dekopon_gatewayd::session::failover",
            &[("message", "gateway.model.failover")],
        );
        let [switch] = switches.as_slice() else {
            panic!("{switches:?}")
        };
        for (field, value) in named {
            assert_eq!(switch.field(field), Some(value), "{field}");
        }
        for capture in [alone.capture, moved.capture] {
            let text = capture.text();
            assert!(!text.contains(ECHOED_PROMPT), "{text}");
            assert!(!text.contains(ROUTER_KEY), "{text}");
        }
    }
}

#[tokio::test]
async fn an_empty_router_account_is_told_only_when_no_other_model_answers() {
    let error = json!({"error":{"code":402,"message":"Insufficient credits","metadata":{"error_type":"payment_required"}}});
    for failed in [response(402, error.clone()), router_stream_error(&error)] {
        let alone = router_turn(failed, &["first"]).await;
        assert_eq!(alone.called, ["first"]);
        assert_eq!(alone.replies, [session::MODEL_OUT_OF_CREDIT_REPLY]);
    }
    let moved = router_turn(response(402, error), &["first", "second"]).await;
    assert_eq!(moved.called, ["first", "second"]);
    assert_eq!(moved.replies, ["done"]);
}

#[tokio::test]
async fn a_bad_request_or_a_moderation_refusal_still_stops_at_the_first_model() {
    for metadata in [
        json!({"error_type":"invalid_request"}),
        json!({"provider_name":"Example AI Studio","reasons":["violence"],"flagged_input":ECHOED_PROMPT}),
    ] {
        let stopped = router_turn(
            response(
                400,
                json!({"error":{"code":400,"message":"refused","metadata":metadata}}),
            ),
            &["first", "second"],
        )
        .await;
        assert_eq!(stopped.called, ["first"]);
        assert_eq!(stopped.replies, [FAILURE_REPLY]);
        let text = stopped.capture.text();
        assert!(!text.contains(ECHOED_PROMPT), "{text}");
    }
}

#[test]
fn the_turn_contains_the_completion_then_the_tool_and_its_script() {
    let spans = Messages::of(traced(async {
        let first = Mutex::new(Some(script_call("false")));
        let base = serve_http(move |path, _, _| {
            assert_eq!(path, "/v1/chat/completions");
            match first.lock().take() {
                Some(call) => response(
                    200,
                    json!({"choices":[{
                        "message":call,"finish_reason":"tool_calls"
                    }]}),
                ),
                None => done(),
            }
        });
        let directory = temporary();
        let (broker, _requests) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
        let mut route = chain(settings(&base));
        route.limits.max_steps = 3;
        route.limits.max_capability_calls = 7;
        let driver = Arc::new(RecordingDriver::default());
        run_settled(
            runner,
            route,
            message("say hello"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(driver.replies(), ["done"]);
    }));
    let turns = spans.named("gateway.turn");
    let steps = spans.named("prompt.step");
    let completions = spans.named("model.complete");
    let tools = spans.named("tool.call");
    let scripts = spans.named("shell.script");
    let ([turn], [first, second], [request, answer], [tool], [script]) = (
        turns.as_slice(),
        steps.as_slice(),
        completions.as_slice(),
        tools.as_slice(),
        scripts.as_slice(),
    ) else {
        panic!("expected two model calls and one script");
    };
    assert_eq!(attribute(turn, "prompt.max_steps").as_deref(), Some("3"));
    assert_eq!(
        attribute(turn, "prompt.max_capability_calls").as_deref(),
        Some("7")
    );
    for (step, model) in [(first, request), (second, answer)] {
        assert_eq!(step.parent_span_id, turn.span_context.span_id());
        assert_eq!(model.parent_span_id, step.span_context.span_id());
    }
    assert_eq!(tool.parent_span_id, first.span_context.span_id());
    assert_eq!(script.parent_span_id, tool.span_context.span_id());
    assert_eq!(attribute(tool, "tool_call.exit_code").as_deref(), Some("1"));
    assert!(request.end_time <= tool.start_time);
    assert!(script.end_time <= tool.end_time);
    assert!(tool.end_time <= first.end_time);
    assert!(first.end_time <= second.start_time);
    assert!(spans.named("prompt.session").is_empty());
    assert!(spans.named("prompt.script").is_empty());
}

#[tokio::test]
async fn the_card_names_the_model_that_took_over_after_retries() {
    use super::slack_removals::{Reply, ScriptedSlack, target};
    use super::slack_removals::{pass, settle};
    use tokio::io::AsyncWriteExt as _;
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut route = chain(settings(&format!(
        "http://{}",
        listener.local_addr().unwrap()
    )));
    let mut inbound = owned_slack_message("Review", false);
    inbound.liveness = Some(target("c0123abc"));
    route.indicators.insert(
        inbound.conversation.kind,
        super::slack_card::liveness_with(ProgressSurface::Card),
    );
    let http = ScriptedSlack::start(|_, _| Reply::Taken);
    let session = tokio::spawn(run_session(
        runner,
        route,
        inbound,
        slack(&http.base).driver(),
    ));
    for (index, expected) in ["first", "first", "first", "second"]
        .into_iter()
        .enumerate()
    {
        let (mut client, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let (_, _, body) = read_http_request_parts(&mut client).await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["model"],
            expected
        );
        if index == 1 {
            pass(Duration::from_secs(14)).await;
            settle().await;
            assert!(http.of("chat.postMessage").is_empty());
            pass(Duration::from_secs(1)).await;
            settle().await;
            let posts = http.of("chat.postMessage");
            assert_eq!(posts.len(), 1, "{posts:?}");
            let title = posts[0]["blocks"][0]["title"].as_str().unwrap();
            assert!(
                title.starts_with("Waiting for model · ") && title.ends_with('s'),
                "{title}"
            );
        }
        if index == 2 {
            let thread = http.thread();
            let title = thread[0]["blocks"][0]["title"].as_str().unwrap();
            assert!(title.contains("Retrying"), "{title}");
            pass(Duration::from_secs(15)).await;
            settle().await;
            let thread = http.thread();
            assert_eq!(thread.len(), 1);
            let title = thread[0]["blocks"][0]["title"].as_str().unwrap();
            assert!(title.starts_with("Waiting for model · "), "{title}");
        }
        let reply = if expected == "second" {
            pass(Duration::from_secs(4)).await;
            settle().await;
            let edits = http.of("chat.update");
            let title = edits.last().unwrap()["blocks"][0]["title"]
                .as_str()
                .unwrap();
            assert!(title.contains("second (switched from first)"), "{title}");
            assert!(!title.contains("Waiting"));
            done()
        } else {
            assert!(
                http.calls
                    .lock()
                    .iter()
                    .all(|(_, body)| !body.to_string().contains("switched"))
            );
            response(503, json!({}))
        };
        client.write_all(&reply).await.unwrap();
    }
    session.await.unwrap();
    assert_eq!(http.thread().len(), 2);
}

#[tokio::test]
async fn explicit_primary_is_tried_once_but_a_standalone_list_keeps_repeats() {
    for (primary, backups, answers, expected) in [
        (Some("first"), vec!["second"], true, vec!["first", "second"]),
        (
            Some("first"),
            vec!["second", "first"],
            false,
            vec!["first", "second"],
        ),
        (
            None,
            vec!["first", "second", "first"],
            false,
            vec!["first", "second", "first"],
        ),
    ] {
        let models = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&models);
        let base = serve_http(move |_, _, request| {
            let model = serde_json::from_str::<Value>(request).unwrap()["model"].clone();
            observed.lock().push(model.clone());
            if answers && model == "second" {
                done()
            } else {
                response(402, json!({}))
            }
        });
        let mut input = settings(&base);
        let route = &mut input["routes"]["/fauxlack/dev/dm"];
        route.as_object_mut().unwrap().remove("failoverSticky");
        route.as_object_mut().unwrap().remove("failover");
        if let Some(name) = primary {
            route["model"] = json!(name);
        }
        input["routes"]["/"]["failover"] = Value::Array(
            backups
                .into_iter()
                .map(|name| json!({"model":name}))
                .collect(),
        );
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let driver = Arc::new(RecordingDriver::default());
        let runner = runner_with(broker, Arc::new(ConfiguredModels::default()), 4);
        turn(
            &runner,
            &chain(input),
            message("question"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(*models.lock(), expected);
        if answers {
            assert_eq!(driver.replies(), ["done"]);
        }
    }
}
