use super::*;

/// A chat transport whose reply panics, so the progress worker dies before it answers.
struct PanickingDriver;

#[async_trait]
impl ChatDriver for PanickingDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    async fn reply(
        &self,
        _target: &ReplyTarget,
        _reply: OutboundReply,
    ) -> Result<(), TransportError> {
        panic!("the transport task died");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_session_answers_one_fixed_line_and_never_raw_error_text() {
    // A prompt error can carry model text, a provider message, or a transport diagnostic; none of
    // those may ever reach chat as the reply.
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("break something"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), vec![FAILURE_REPLY.to_owned()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_broker_fails_the_session_without_reaching_a_model() {
    let directory = temporary();
    let broker = ResolvedBroker {
        socket_path: directory.path().join("absent.sock"),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: Duration::from_millis(50),
    };
    let models = ModelScript::forbidden();
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("hello"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), vec![FAILURE_REPLY.to_owned()]);
    assert_eq!(models.requests(), 0);
}

fn failure_route(model: ModelConfig, failed: Option<String>) -> crate::routes::BoundRoute {
    let (templates, problems) =
        crate::progress::Templates::resolve(&crate::config::TemplateOverrides {
            failed,
            ..Default::default()
        });
    assert!(problems.is_empty());
    let mut route = route(model);
    route.indicators.insert(
        ConversationKind::DirectMessage,
        Arc::new(ResolvedLiveness {
            templates,
            ..ResolvedLiveness::default()
        }),
    );
    route
}

#[tokio::test(flavor = "multi_thread")]
async fn an_oversized_failure_template_is_bounded_before_delivery() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, models, 4);
    let route = failure_route(
        model_config(),
        Some("x".repeat(MAX_OUTBOUND_TEXT_BYTES * 2)),
    );

    run_session(
        runner,
        route,
        message("fail"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    let replies = driver.replies();
    assert_eq!(replies.len(), 1);
    assert!(replies[0].len() <= MAX_OUTBOUND_TEXT_BYTES);
    assert!(replies[0].contains("[...truncated by the gateway...]"));
}

#[tokio::test]
async fn a_model_over_budget_error_keeps_the_failed_outcome_and_text() {
    use dekopon_model_token_governor::{MeterKind, Refusal, Retry, Tokens};

    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let refusal = Refusal {
        agent: "reviewer".parse().unwrap(),
        meter: MeterKind::Credit,
        limit: Tokens(10),
        remaining: 0,
        requested: Tokens(11),
        retry: Retry::Never,
    };
    struct RefusedBuild(Refusal);
    impl ModelFactory for RefusedBuild {
        fn build_bound(
            &self,
            _model: &Arc<ModelConfig>,
            _runtime: tokio::runtime::Handle,
            _cancel: tokio::sync::watch::Receiver<bool>,
        ) -> Result<SharedModel, SessionError> {
            Err(SessionError::Model(InferenceError::OverBudget(
                self.0.clone(),
            )))
        }
    }
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner_with(broker, Arc::new(RefusedBuild(refusal)), 4),
        route(model_config()),
        message("question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), [FAILURE_REPLY]);
    let text = capture.text();
    assert!(text.contains("gateway_session_failed"), "{text}");
    assert!(!text.contains("gateway_session_refused"), "{text}");
}

#[tokio::test(start_paused = true)]
async fn a_503_opens_live_progress_until_the_answer_or_retry_limit() {
    use tokio::io::AsyncWriteExt as _;
    use tokio::time::{Instant, advance};

    for (wait, answer) in [(0, true), (60, true), (0, false)] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model = serde_json::from_value(json!({
            "kind": "openaiCompatible", "name": "local", "model": "fixture",
            "endpoint": format!("http://{}/v1", listener.local_addr().unwrap()),
            "stream": answer, "timeoutMs": 300_000
        }))
        .unwrap();
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let driver =
            Arc::new(RecordingDriver::default().with_progress(4000, Duration::from_secs(3)));
        let mut inbound = message("question");
        inbound.liveness = Some(LivenessTarget::Local { connection: 1 });
        let session = run_session(
            runner_with(
                broker,
                Arc::new(crate::session::ConfiguredModels::default()),
                4,
            ),
            route(model),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        );
        let provider = async {
            let (mut first, _) = listener.accept().await.unwrap();
            let (path, _, _) = read_http_request_parts(&mut first).await.unwrap();
            assert_eq!(path, "/v1/chat/completions");
            let header = if wait == 0 {
                String::new()
            } else {
                format!("Retry-After: {wait}\r\n")
            };
            let failure = format!(
                "HTTP/1.1 503 Service Unavailable\r\n{header}Content-Length: 0\r\nConnection: close\r\n\r\n"
            );
            first.write_all(failure.as_bytes()).await.unwrap();
            let (mut retry, _) = listener.accept().await.unwrap();
            if !answer {
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
            assert_eq!(read_http_request_parts(&mut retry).await.unwrap().0, path);
            if answer {
                let prefix =
                    "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\n";
                let end = "data: {\"choices\":[{\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{prefix}",
                    prefix.len() + end.len()
                );
                retry.write_all(response.as_bytes()).await.unwrap();
                tokio::time::sleep(Duration::from_secs(4)).await;
                assert_eq!(
                    driver.rendered().last().unwrap(),
                    "progress.edit:Working on it…"
                );
                advance(Duration::from_secs(81)).await;
                retry.write_all(end.as_bytes()).await.unwrap();
            }
            retry
        };
        let mut exchange = std::pin::pin!(async { tokio::join!(session, provider) });
        let mut polls = 0;
        let mut posted = None;
        while futures_util::poll!(&mut exchange).is_pending() {
            polls += 1;
            assert!(polls < 160_000, "{:?}", driver.rendered());
            if posted.is_none() && !driver.calls().is_empty() {
                assert_eq!(
                    driver.rendered(),
                    [format!(
                        "progress.post:The model provider is having trouble. Retrying, hang tight. Giving up in {} seconds.",
                        80 + wait
                    )]
                );
                posted = Some(Instant::now());
                advance(Duration::from_secs(wait.max(2))).await;
            }
            match posted {
                Some(notice) if !answer && notice.elapsed() >= Duration::from_secs(80) => {
                    tokio::task::yield_now().await;
                }
                Some(_) if !answer => advance(Duration::from_millis(10)).await,
                _ => advance(Duration::from_millis(1)).await,
            }
        }
        let elapsed = posted.expect("retry notice").elapsed();
        let calls = driver.rendered();
        if answer {
            assert_eq!(calls.last().unwrap(), "progress.finalize:done");
            assert!(driver.replies().is_empty());
        } else {
            assert_eq!(elapsed.as_secs(), 80);
            assert_eq!(calls[calls.len() - 2], "progress.delete");
            assert_eq!(driver.replies(), [crate::session::MODEL_PROVIDER_REPLY]);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn exhausted_provider_and_connection_retries_explain_the_stop_in_chat() {
    const UNAVAILABLE: &str =
        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    const PROVIDER: &str = "Stopped: the model provider is having trouble and I couldn't get an answer out of it. That's on their side, not yours. Try again in a few minutes. Anything I already did was not undone.";
    for (response, failed, expected) in [
        (UNAVAILABLE, None, PROVIDER),
        ("", None, PROVIDER),
        (UNAVAILABLE, Some("Custom failure."), "Custom failure."),
        ("", Some(FAILURE_REPLY), FAILURE_REPLY),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let recorded = Arc::clone(&calls);
        let base = serve_http(move |path, _, _| {
            assert_eq!(path, "/v1/chat/completions");
            recorded.fetch_add(1, Ordering::Relaxed);
            response.as_bytes().to_vec()
        });
        let model = serde_json::from_value(json!({
            "kind": "openaiCompatible", "name": "local", "model": "fixture",
            "endpoint": format!("{base}/v1"), "stream": false, "timeoutMs": 30_000
        }))
        .unwrap();
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let driver = Arc::new(RecordingDriver::default());
        let route = failure_route(model, failed.map(str::to_owned));
        let mut session = std::pin::pin!(run_session(
            runner_with(
                broker,
                Arc::new(crate::session::ConfiguredModels::default()),
                4,
            ),
            route,
            message("answer the question"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        while futures_util::poll!(&mut session).is_pending() {
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        assert_eq!(calls.load(Ordering::Relaxed), 3, "{response:?}");
        assert_eq!(driver.replies(), [expected], "{response:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_empty_account_or_a_full_context_says_so_in_chat_over_the_operators_failure_text() {
    const CREDIT: &str = "Stopped: my model account is out of credit. That's not something you did, and trying again won't help until my operator tops it up. Anything I already did was not undone.";
    const TOO_LONG: &str = "Stopped: this conversation got too big for the model. Start a new one, or send less at once. Anything I already did was not undone.";
    const WAIT: &str = "Stopped: the model provider told me to wait about 120 minutes, so I'm not going to keep you hanging. Ask again after that. Anything I already did was not undone.";
    let resets_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 7_200;
    let plan = json!({"type":"usage_limit_reached","resets_at":resets_at});
    for (status, error, expected, class) in [
        (402, json!({}), CREDIT, Some("out-of-credit")),
        (
            429,
            json!({"code":"insufficient_quota"}),
            CREDIT,
            Some("out-of-credit"),
        ),
        (
            200,
            json!({"code":"insufficient_quota"}),
            CREDIT,
            Some("out-of-credit"),
        ),
        (413, json!({}), TOO_LONG, Some("context-too-long")),
        (
            400,
            json!({"code":"context_length_exceeded"}),
            TOO_LONG,
            Some("context-too-long"),
        ),
        (
            200,
            json!({"code":"context_length_exceeded"}),
            TOO_LONG,
            Some("context-too-long"),
        ),
        (429, plan.clone(), WAIT, None),
        (200, plan, WAIT, None),
        (
            400,
            json!({"code":"invalid_value"}),
            "Custom failure.",
            None,
        ),
        (200, json!({"code":"server_error"}), "Custom failure.", None),
        (
            429,
            json!({}),
            crate::session::MODEL_RATE_LIMITED_REPLY,
            None,
        ),
    ] {
        let (capture, _guard) = capture_spans();
        let body = json!({"error":error});
        let response = if status == 200 {
            format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {body}\n\n").into_bytes()
        } else {
            super::failover::response(status, body)
        };
        let base = serve_http(move |_, _, _| response.clone());
        let model = serde_json::from_value(json!({
            "kind": "openaiCompatible", "name": "local", "model": "fixture",
            "endpoint": format!("{base}/v1"), "timeoutMs": 60_000
        }))
        .unwrap();
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let driver = Arc::new(RecordingDriver::default());
        let mut session = std::pin::pin!(run_session(
            runner_with(
                broker,
                Arc::new(crate::session::ConfiguredModels::default()),
                4,
            ),
            failure_route(model, Some("Custom failure.".to_owned())),
            message("answer the question"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        while futures_util::poll!(&mut session).is_pending() {
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        assert_eq!(driver.replies(), [expected], "{status} {error}");
        let records = capture.records();
        let mut classes = records
            .iter()
            .filter_map(|record| match record {
                dekopon_test_support::Record::Span {
                    name: "model.complete",
                    ..
                } => record.field("error.class"),
                dekopon_test_support::Record::Span { .. }
                | dekopon_test_support::Record::Event { .. } => None,
            })
            .collect::<Vec<_>>();
        classes.dedup();
        assert_eq!(
            classes,
            class.into_iter().collect::<Vec<_>>(),
            "{status} {error}"
        );
    }
}

#[tokio::test]
async fn a_long_provider_wait_replaces_generic_retry_advice_in_chat() {
    use dekopon_model::error::{ProtocolFailure, ProviderFailure, RateLimitError};

    let mut limited = ProviderFailure::new(429, "busy");
    limited.retry_after = Some(Duration::from_secs(301));
    for (failure, minutes) in [
        (InferenceError::RateLimited(RateLimitError(limited)), 5),
        (
            InferenceError::Protocol(ProtocolFailure::RetryAfter {
                delay: Duration::from_secs(715),
                source: Box::new(ProtocolFailure::MissingTerminal),
            }),
            12,
        ),
    ] {
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            runner(broker, ModelScript::results([Err(failure)]), 4),
            route(model_config()),
            message("answer the question"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(
            driver.replies(),
            [format!(
                "Stopped: the model provider told me to wait about {minutes} minutes, so I'm not going to keep you hanging. Ask again after that. Anything I already did was not undone."
            )]
        );
    }
}

#[tokio::test]
async fn only_provider_policy_errors_get_the_declined_reply_without_retry() {
    const FLAGGED: &str =
        "Invalid prompt: your prompt was flagged as potentially violating our usage policy";
    const DECLINED: &str = "Stopped: the model provider's own rules turned this request down, so trying the same words again won't help. Rewording it might. Anything I already did was not undone.";
    for (status, body, expected) in [
        (
            400,
            json!({"error":{"code":"content_filter","message":"blocked by policy"}}),
            DECLINED,
        ),
        (400, json!({"error":{"message":FLAGGED}}), DECLINED),
        (
            403,
            json!({"error":{"message":format!("{FLAGGED}. Please revise your prompt.")}}),
            DECLINED,
        ),
        (
            400,
            json!({"error":{"message":format!("Unknown parameter: {FLAGGED}")}}),
            "Stopped: something broke on my side, not yours. Try once more. If it happens again, tell my operator. Anything I already did was not undone.",
        ),
        (
            200,
            json!({"choices":[{"message":{"role":"assistant","content":FLAGGED},"finish_reason":"stop"}]}),
            FLAGGED,
        ),
    ] {
        let (capture, _guard) = capture_spans();
        let response = serde_json::to_vec(&body).unwrap();
        let http = spawn_raw_http_mock(move |_| (status, "application/json", response.clone()));
        let model = serde_json::from_value(json!({
            "kind": "openaiCompatible", "name": "local", "model": "fixture",
            "endpoint": format!("{}/v1", http.base), "stream": false, "timeoutMs": 10_000
        }))
        .unwrap();
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            runner_with(
                broker,
                Arc::new(crate::session::ConfiguredModels::default()),
                4,
            ),
            route(model),
            message(FLAGGED),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(driver.replies(), [expected], "{body}");
        let calls = http.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "/v1/chat/completions");
        if let Some(diagnostic) = body["error"]["message"].as_str() {
            // The provider's words can echo the prompt, so the log names their length and status.
            let logged = format!("HTTP {status}: [{} bytes of remote text]", diagnostic.len());
            assert!(
                capture.records().iter().any(|record| {
                    record.field("event") == Some("gateway_session_failed")
                        && record
                            .field("error")
                            .is_some_and(|error| error.ends_with(&logged))
                }),
                "{}",
                capture.text()
            );
            assert!(
                capture
                    .events_where("dekopon_gatewayd", &[("event", "gateway_session_failed")])
                    .iter()
                    .all(|record| match record {
                        dekopon_test_support::Record::Event { fields, .. } =>
                            fields.values().all(|value| !value.contains(diagnostic)),
                        dekopon_test_support::Record::Span { .. } => false,
                    }),
                "{}",
                capture.text()
            );
        }
    }
}

#[tokio::test]
async fn a_model_deadline_failure_reports_deadline_exceeded() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = ModelScript::results([Err(InferenceError::DeadlineExceeded)]);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner(broker, models, 4),
        route(model_config()),
        message("answer the question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), [crate::session::MODEL_DEADLINE_REPLY]);
    assert!(
        capture.events().iter().any(|(fields, _)| {
            fields.contains("event=\"gateway_session_failed\"")
                && fields.contains("error.type=deadline-exceeded")
        }),
        "{}",
        capture.text()
    );
}

#[tokio::test]
async fn a_failed_turn_names_its_failure_class_on_the_message_span() {
    for (turn, driver, outcome, class) in [
        (
            Err(InferenceError::DeadlineExceeded),
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
            "failed",
            "deadline-exceeded",
        ),
        (
            Ok(answer("done")),
            Arc::new(PartialDeliveryDriver) as Arc<dyn ChatDriver>,
            "reply-failed",
            "response",
        ),
        (
            Ok(answer("done")),
            Arc::new(PanickingDriver) as Arc<dyn ChatDriver>,
            "reply-failed",
            "progress-worker",
        ),
    ] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
        run_session(
            runner(broker, ModelScript::results([turn]), 4),
            route(model_config()),
            message("answer the question"),
            driver,
        )
        .await;
        let message = capture
            .records()
            .into_iter()
            .filter(|record| {
                matches!(
                    record,
                    dekopon_test_support::Record::Span {
                        name: "gateway.message",
                        ..
                    }
                )
            })
            .collect::<Vec<_>>();
        for (field, value) in [
            ("outcome", outcome),
            ("otel.status_code", "error"),
            ("error.type", class),
        ] {
            assert!(
                message
                    .iter()
                    .any(|record| record.field(field) == Some(value)),
                "{field}={value}: {message:?}"
            );
        }
    }
}

#[tokio::test]
async fn an_empty_answer_and_max_steps_name_their_cause_in_chat() {
    for (turn, expected) in [
        (answer(""), crate::session::EMPTY_ANSWER_REPLY),
        (script_call("true"), crate::session::MAX_STEPS_REPLY),
    ] {
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
        let driver = Arc::new(RecordingDriver::default());
        let mut route = route(model_config());
        route.limits.max_steps = 1;
        run_session(
            runner(broker, ModelScript::new([turn]), 4),
            route,
            message("answer the question"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(driver.replies(), [expected]);
    }
}

#[tokio::test]
async fn the_stop_notice_reaches_the_next_turn_once() {
    for (stopped, cause) in [
        (
            vec![Err(InferenceError::DeadlineExceeded)],
            "the model call failed (deadline-exceeded)",
        ),
        (
            vec![Ok(script_call("true")), Ok(answer(""))],
            "it reached its step limit",
        ),
    ] {
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
        let next = stopped.len();
        let models = ModelScript::results(
            stopped
                .into_iter()
                .chain([Ok(answer("second answer")), Ok(answer("third answer"))]),
        );
        let runner = runner(broker, Arc::clone(&models), 4);
        let mut route = persistent_route(model_config(), window());
        route.limits.max_steps = 1;
        let driver = Arc::new(RecordingDriver::default());
        for text in ["first question", "second question", "third question"] {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message(text),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        let notice = format!(
            "[gateway: the previous turn stopped before answering: {cause}. Capability calls already made were not undone.]"
        );
        assert_eq!(
            models.prompt(next).last().unwrap().1,
            format!("[gateway: unmapped participant]\n{notice}\nsecond question")
        );
        assert!(
            models
                .prompt(next + 1)
                .iter()
                .all(|(_, text)| !text.contains(&notice))
        );
    }
}
