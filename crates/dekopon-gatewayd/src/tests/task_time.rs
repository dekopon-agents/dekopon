use super::*;
use dekopon_model::inference::ModelClient;
use dekopon_model_token_governor::{Metering, UnixMillis};
use dekopon_test_support::LoopbackServer;
use std::sync::atomic::AtomicI64;

const BEFORE_MIDNIGHT: i64 = 1_793_491_199_987;
const AFTER_MIDNIGHT: i64 = 1_793_491_200_123;
const OCTOBER: &str = "2026-10-31T23:59:59Z";
const NOVEMBER: &str = "2026-11-01T00:00:00Z";
const REFERENCE: &str = "[gateway: time ";

pub(super) fn payload_message(message: &ModelMessage) -> (String, String) {
    let (role, text) = message_text(message);
    let payload = if role == "user" {
        text.rsplit_once(&format!("\n\n{REFERENCE}"))
            .filter(|(_, sample)| sample.ends_with("Z]") && !sample.contains('\n'))
            .map_or(text.as_str(), |(payload, _)| payload)
    } else {
        &text
    };
    (role, payload.to_owned())
}

pub(super) fn clocked(runner: Arc<SessionRunner>, clock: &Arc<AtomicI64>) -> Arc<SessionRunner> {
    let mut runner = Arc::into_inner(runner).expect("a fresh runner has one owner");
    let clock = Arc::clone(clock);
    runner.metering = Arc::new(Metering::new(
        Vec::new(),
        Arc::new(move || UnixMillis(clock.load(Ordering::SeqCst))),
    ));
    Arc::new(runner)
}

fn reference(text: &str) -> &str {
    text.split_once(REFERENCE)
        .expect("runtime-produced reference")
        .1
}

pub(super) fn assert_pause(prompt: &[ModelMessage], duration: Option<&str>) {
    const PAUSE: &str = "[gateway: This thread resumed after about ";
    let current = prompt.last().unwrap();
    let text = current.content().unwrap();
    assert_eq!(text.matches(PAUSE).count(), usize::from(duration.is_some()));
    if let Some(duration) = duration {
        assert!(reference(text).ends_with(&format!(
            "]\n\n{PAUSE}{duration}. Recheck any live state you're relying on before acting.]"
        )));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_pause_counts_from_the_last_activity_and_replays_as_sent() {
    let directory = temporary();
    let journal = temporary();
    let grants = ["cli-probe.upper"];
    let (broker, _) = stub_broker(directory.path(), listings(4, &grants)).await;
    let models = ModelScript::scripted([None, None, Some(answer("refreshed")), Some(answer("ok"))]);
    let clock = Arc::new(AtomicI64::new(0));
    let runner = clocked(
        journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path()),
        &clock,
    );
    let route = persistent_route(model_config(), window());
    let mut inbound = message("check");
    inbound.conversation.kind = ConversationKind::Thread;
    inbound.conversation.thread = Some("root".into());
    let stem = ConversationKey::of(&route.agent, &route.transport, &inbound.conversation, None)
        .journal_stem();
    let at = SystemTime::now() - Duration::from_secs(1800);
    append_captured_at(
        runner.journal.as_ref().unwrap(),
        &stem,
        &grants,
        &captured("question", Some("old answer")),
        at,
        None,
    );
    let path = journal.path().join(stem).with_extension("jsonl");
    for (index, (seconds, expected)) in [
        (-3600, None),
        (3599, None),
        (3600, Some("1 hour")),
        (1, None),
    ]
    .into_iter()
    .enumerate()
    {
        let last = journal_records(&path)[index].0["atMs"].as_i64().unwrap();
        clock.store(last + seconds * 1000, Ordering::SeqCst);
        inbound.message_id = MessageId::Native(index.to_string());
        inbound.text = format!("check {index}");
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound.clone(),
            Arc::new(RecordingDriver::default()),
        )
        .await;
        assert_pause(&models.prompts.lock()[index], expected);
    }
    let prompts = models.prompts.lock();
    let resumed = prompts[2].last().unwrap().content().unwrap();
    assert!(
        prompts[3]
            .iter()
            .any(|message| message_text(message).1 == resumed)
    );
    let rows = journal_records(&path);
    assert_eq!(rows.len(), 5);
    assert!(rows[3].1.to_string().contains("This thread resumed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_task_keeps_its_sample_and_the_next_task_refreshes_across_utc_midnight() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([
        script_call("printf working"),
        answer("done"),
        answer("next"),
    ]);
    let clock = Arc::new(AtomicI64::new(BEFORE_MIDNIGHT));
    let runner = clocked(
        runner_with(broker, Arc::new(Arc::clone(&models)), 1),
        &clock,
    );
    let route = persistent_route(model_config(), window());
    let driver = Arc::new(RecordingDriver::default());
    let running = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        message("first"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    models.wait_until_entered().await;
    clock.store(AFTER_MIDNIGHT + 3_600_000, Ordering::SeqCst);
    models.release();
    running.await.unwrap();
    run_session(
        runner,
        route,
        message("second"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let prompts = models.prompts.lock();
    assert_eq!(prompts.len(), 3);
    let first = prompts[0].last().unwrap().content().unwrap();
    let sample = reference(first);
    assert_eq!(sample, format!("{OCTOBER}]"));
    assert_eq!(&prompts[1][..prompts[0].len()], &prompts[0]);
    assert_eq!(
        reference(prompts[2].last().unwrap().content().unwrap())
            .split_once(']')
            .unwrap()
            .0,
        "2026-11-01T01:00:00Z"
    );
    assert_pause(&prompts[2], None);
    assert_eq!(prompts[0][0], prompts[2][0]);
    assert_eq!(
        prompts[2][1].content(),
        Some("[gateway: unmapped participant]\nfirst")
    );
    assert_eq!(driver.replies(), ["done", "next"]);
}

pub(super) struct WireModels(pub(super) Arc<ModelClient>);

impl ModelFactory for WireModels {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(dekopon_model::blocking::BlockingModel::new(
            Arc::clone(&self.0),
            runtime,
            cancel,
            Duration::from_millis(model.timeout_ms()),
        )))
    }
}

#[derive(Clone, Copy, Debug)]
enum Adapter {
    Codex,
    Chatgpt,
    Openai,
    Openrouter,
}

impl Adapter {
    fn response(self) -> Vec<u8> {
        let body = match self {
            Self::Codex | Self::Chatgpt => concat!(
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"done\"}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r\",\"status\":\"completed\"}}\n\n"
            ),
            Self::Openai | Self::Openrouter => concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            ),
        };
        format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).into_bytes()
    }

    fn client(self, url: &str, auth: &Path) -> ModelClient {
        use dekopon_model::{
            codex::CodexClient,
            openai::OpenAiClient,
            openrouter::{
                OpenRouterClient,
                settings::{Cache, CacheStyle, Settings},
            },
        };
        let timeout = Duration::from_secs(5);
        match self {
            Self::Codex => ModelClient::Codex(
                CodexClient::new("gpt-6-luna", Some(auth), timeout, &[])
                    .unwrap()
                    .with_loopback_endpoint(&format!("{url}/codex/responses"))
                    .unwrap(),
            ),
            Self::Chatgpt => {
                let config = ModelConfig::ChatgptSubscription {
                    description: None,
                    effort: None,
                    ca_bundles: Default::default(),
                    name: "luna-long".into(),
                    model: "gpt-6-luna".into(),
                    auth_file: Some(auth.to_owned()),
                    timeout_ms: 900_000,
                    classes: vec!["reasoning".into()],
                    modalities: Vec::new(),
                };
                let client = crate::session::ConfiguredModels::default()
                    .construct_with(&config, |_| None)
                    .unwrap();
                let ModelClient::Codex(client) = Arc::try_unwrap(client).ok().unwrap() else {
                    panic!("subscription uses Codex Responses")
                };
                ModelClient::Codex(
                    client
                        .with_loopback_endpoint(&format!("{url}/chatgpt/responses"))
                        .unwrap(),
                )
            }
            Self::Openai => ModelClient::OpenAiCompatible(
                OpenAiClient::new(format!("{url}/openai/v1"), "gpt-test", None, timeout, &[])
                    .unwrap(),
            ),
            Self::Openrouter => ModelClient::OpenRouter(
                OpenRouterClient::new(
                    "anthropic/test",
                    "synthetic-key".into(),
                    timeout,
                    Settings {
                        cache: Some(Cache {
                            style: CacheStyle::ExplicitPrefix,
                            ttl: None,
                        }),
                        ..Settings::default()
                    },
                    &[],
                )
                .unwrap()
                .with_loopback_endpoint(&format!("{url}/router/chat/completions"))
                .unwrap(),
            ),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_without_instructions_is_answered_through_each_real_adapter() {
    for adapter in [
        Adapter::Codex,
        Adapter::Chatgpt,
        Adapter::Openai,
        Adapter::Openrouter,
    ] {
        let server = LoopbackServer::serving(&adapter.response(), 1);
        let directory = temporary();
        let auth = synthetic_auth(directory.path());
        let client = adapter.client(&server.url(), &auth);
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            runner_with(broker, Arc::new(WireModels(Arc::new(client))), 1),
            crate::routes::BoundRoute {
                instructions: None,
                ..route(model_config())
            },
            message("first"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(driver.replies(), ["done"], "{adapter:?}");
        assert_eq!(server.recorded().len(), 1, "{adapter:?}");
    }
}

fn synthetic_auth(directory: &Path) -> PathBuf {
    let auth = directory.join("synthetic-auth.json");
    fs::write(
        &auth,
        json!({"version":1,"access":"synthetic-access","refresh":"synthetic-refresh",
        "expiresAt":4_000_000_000_u64,"accountId":"synthetic-account"})
        .to_string(),
    )
    .unwrap();
    auth
}

#[tokio::test(flavor = "multi_thread")]
async fn codex_keeps_room_card_instructions_stable_across_follows_and_reactions() {
    let directory = temporary();
    let server = LoopbackServer::serving(&Adapter::Chatgpt.response(), 4);
    let client = Adapter::Chatgpt.client(&server.url(), &synthetic_auth(directory.path()));
    super::slack_room_journal::assert_room_card_instructions(
        server,
        Arc::new(WireModels(Arc::new(client))),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_task_time_reaches_each_real_adapter_after_the_stable_prefix() {
    for adapter in [
        Adapter::Codex,
        Adapter::Chatgpt,
        Adapter::Openai,
        Adapter::Openrouter,
    ] {
        let server = LoopbackServer::serving(&adapter.response(), 2);
        let directory = temporary();
        let auth = synthetic_auth(directory.path());
        let client = adapter.client(&server.url(), &auth);
        let (broker, _observed) =
            stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
        let clock = Arc::new(AtomicI64::new(BEFORE_MIDNIGHT));
        let runner = clocked(
            runner_with(broker, Arc::new(WireModels(Arc::new(client))), 1),
            &clock,
        );
        let route = persistent_route(model_config(), window());
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message("first"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        clock.store(AFTER_MIDNIGHT, Ordering::SeqCst);
        run_session(
            runner,
            route,
            message("second"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(driver.replies(), ["done", "done"], "{adapter:?}");
        let requests = server.recorded();
        assert_eq!(requests.len(), 2, "{adapter:?}");
        let bodies: Vec<Value> = requests
            .iter()
            .map(|request| {
                let text = std::str::from_utf8(request).unwrap();
                let (head, body) = text.split_once("\r\n\r\n").unwrap();
                let path = match adapter {
                    Adapter::Codex => "/codex/responses",
                    Adapter::Chatgpt => "/chatgpt/responses",
                    Adapter::Openai => "/openai/v1/chat/completions",
                    Adapter::Openrouter => "/router/chat/completions",
                };
                assert_eq!(
                    head.lines().next(),
                    Some(format!("POST {path} HTTP/1.1").as_str())
                );
                assert!(!body.contains("synthetic-access"));
                assert!(!body.contains("synthetic-refresh"));
                serde_json::from_str(body).unwrap()
            })
            .collect();
        assert_eq!(bodies[0]["tools"], bodies[1]["tools"]);
        for (index, body) in bodies.iter().enumerate() {
            let expected = [OCTOBER, NOVEMBER][index];
            match adapter {
                Adapter::Codex | Adapter::Chatgpt => {
                    assert!(!body["instructions"].as_str().unwrap().contains(REFERENCE));
                    assert!(
                        body["instructions"]
                            .as_str()
                            .unwrap()
                            .starts_with("Answer briefly.")
                    );
                    let input = body["input"].as_array().unwrap();
                    let text = input.last().unwrap()["content"][0]["text"]
                        .as_str()
                        .unwrap();
                    assert_eq!(reference(text).split_once(']').unwrap().0, expected);
                    if index == 1 {
                        assert_eq!(
                            input[0]["content"][0]["text"],
                            "[gateway: unmapped participant]\nfirst"
                        );
                    }
                }
                Adapter::Openai | Adapter::Openrouter => {
                    let messages = body["messages"].as_array().unwrap();
                    let text_of = |content: &Value| {
                        content
                            .as_str()
                            .unwrap_or_else(|| content[0]["text"].as_str().unwrap())
                            .to_owned()
                    };
                    assert_eq!(
                        text_of(&messages[0]["content"]),
                        text_of(&bodies[0]["messages"][0]["content"])
                    );
                    let content = &messages.last().unwrap()["content"];
                    let text = content
                        .as_str()
                        .unwrap_or_else(|| content[0]["text"].as_str().unwrap());
                    assert_eq!(reference(text).split_once(']').unwrap().0, expected);
                    if index == 1 {
                        let prior = &messages[1]["content"];
                        assert_eq!(
                            prior
                                .as_str()
                                .unwrap_or_else(|| prior[0]["text"].as_str().unwrap()),
                            "[gateway: unmapped participant]\nfirst"
                        );
                    }
                    if let Adapter::Openrouter = adapter {
                        assert_eq!(
                            messages[0]["content"][0]["cache_control"]["type"],
                            "ephemeral"
                        );
                        if index == 1 {
                            assert_eq!(messages[3]["role"], "system");
                            assert!(
                                text_of(&messages[3]["content"]).starts_with("[gateway: memory]")
                            );
                            assert!(messages[3]["content"][0]["cache_control"].is_null());
                        }
                        assert_eq!(
                            messages.last().unwrap()["content"][0]["cache_control"]["type"],
                            "ephemeral"
                        );
                        if index == 1 {
                            assert_eq!(
                                messages[1]["content"][0]["cache_control"]["type"],
                                "ephemeral"
                            );
                        }
                    }
                }
            }
        }
        fs::remove_file(auth).unwrap();
        server.join();
        eprintln!(
            "{adapter:?}: 2 gateway requests captured; UTC reference in newest user context after stable instructions/history; tools unchanged"
        );
    }
}
