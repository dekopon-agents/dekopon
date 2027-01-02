use std::{
    collections::VecDeque,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use axum::Router;
use dekopon_broker_protocol::gateway_control::{ConfirmedKey, SETTINGS_PATH};
use dekopon_model::{
    ModelText, TurnEvent,
    error::InferenceError,
    model::{AssistantTurn, ChatModel, CompletionOptions, ModelMessage, ModelTool},
};
use serde_json::{Value, json};

use crate::{
    config::ModelConfig,
    control::{
        Stores, router,
        tests::{AUDIENCE, routes, scope, signing_fixture, stores},
    },
    progress::FooterTemplates,
    session::{ModelFactory, SessionError, SessionRunner, SharedModel, run_session},
    tests::{
        DISCORD_CHANNEL, HttpMock, answer, discord, discord_handler, listings, message,
        model_config, route, runner_with, script_call, slack, slack_handler, spawn_http_mock,
        stub_broker, temporary,
    },
    transport::{Arrival, ChatDriver, ChatTransport as _, InboundMessage, MessageId, ReplyTarget},
};

use super::{
    tests::{json as body_json, patch, send, signed},
    *,
};

type Pause = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

struct Step {
    pause: Option<Pause>,
    before_content: Duration,
    after_content: Duration,
    turn: AssistantTurn,
}

fn step(before_ms: u64, turn: AssistantTurn) -> Step {
    Step {
        pause: None,
        before_content: Duration::from_millis(before_ms),
        after_content: Duration::from_millis(100),
        turn,
    }
}

#[derive(Default)]
struct Paced {
    steps: parking_lot::Mutex<VecDeque<Step>>,
    prompts: parking_lot::Mutex<Vec<String>>,
    calls: parking_lot::Mutex<Vec<(Instant, Instant)>>,
}

impl Paced {
    fn new(steps: impl IntoIterator<Item = Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: parking_lot::Mutex::new(steps.into_iter().collect()),
            ..Self::default()
        })
    }
}

struct PacedFactory(Arc<Paced>);
struct PacedModel(Arc<Paced>);

impl ModelFactory for PacedFactory {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(PacedModel(Arc::clone(&self.0))))
    }
}

impl ChatModel for PacedModel {
    fn complete(
        &self,
        messages: &[ModelMessage],
        _tools: &[ModelTool],
        _options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> std::ops::ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let start = Instant::now();
        self.0.prompts.lock().push(format!("{messages:?}"));
        let step = self.0.steps.lock().pop_front().unwrap();
        if let Some((reached, resume)) = step.pause {
            reached.send(()).unwrap();
            resume.recv().unwrap();
        }
        std::thread::sleep(step.before_content);
        assert!(on_event(TurnEvent::TextDelta(ModelText::default())).is_continue());
        std::thread::sleep(step.after_content);
        self.0.calls.lock().push((start, Instant::now()));
        Ok(step.turn)
    }
}

const MARK: char = '\u{2063}';

struct Chat {
    kind: ChatTransportKind,
    http: HttpMock,
    driver: Arc<dyn ChatDriver>,
}

impl Chat {
    fn slack() -> Self {
        let http = spawn_http_mock(slack_handler(Vec::new()));
        Self {
            kind: ChatTransportKind::Slack,
            driver: slack(&http.base).driver(),
            http,
        }
    }

    fn discord() -> Self {
        let http = spawn_http_mock(discord_handler(String::new()));
        Self {
            kind: ChatTransportKind::Discord,
            driver: discord(&http.base).driver(),
            http,
        }
    }

    fn slack_kind(&self) -> bool {
        self.kind == ChatTransportKind::Slack
    }

    fn incoming(&self, conversation: &str, sent: SystemTime) -> InboundMessage {
        let mut inbound = message("question");
        let sent = sent.duration_since(UNIX_EPOCH).unwrap();
        inbound.transport_kind = self.kind;
        inbound.arrival = Arrival::new(sent, inbound.received_at);
        inbound.conversation = in_chat(self.kind).conversation;
        if conversation == "second" {
            inbound.conversation.id = "2".to_owned();
        }
        (inbound.message_id, inbound.reply) = if self.slack_kind() {
            (
                MessageId::Native(format!("{}.{:06}", sent.as_secs(), sent.subsec_micros())),
                ReplyTarget::Slack {
                    channel: "d0123abc".into(),
                    thread_ts: None,
                },
            )
        } else {
            let since = u64::try_from(sent.as_millis()).unwrap() - 1_420_070_400_000;
            (
                MessageId::Native((since << 22).to_string()),
                ReplyTarget::Discord {
                    channel_id: DISCORD_CHANNEL.into(),
                    reply_to: None,
                },
            )
        };
        inbound
    }

    fn last(&self) -> (String, String) {
        let (text, line) = self.last_marked();
        let bare = line
            .strip_prefix(MARK)
            .and_then(|line| line.strip_suffix(MARK))
            .map(str::to_owned);
        (text, bare.unwrap_or(line))
    }

    fn last_custom(&self) -> (String, String) {
        let (text, line) = self.last_marked();
        if self.slack_kind() {
            return (text, line);
        }
        let line = line.strip_prefix(MARK).unwrap().strip_suffix(MARK).unwrap();
        (text, line.to_owned())
    }

    fn last_marked(&self) -> (String, String) {
        let post = self
            .http
            .calls()
            .into_iter()
            .rfind(|(path, _)| path.ends_with("/messages") || path.ends_with("/chat.postMessage"))
            .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
            .unwrap();
        if self.slack_kind() {
            let block = &post["blocks"][1];
            let line = block["elements"][0]["text"].as_str().unwrap();
            assert!(
                block["block_id"]
                    .as_str()
                    .unwrap()
                    .starts_with("dekopon-footer:")
            );
            let line = line.strip_prefix("\u{203a} ").unwrap();
            (post["text"].as_str().unwrap().to_owned(), line.to_owned())
        } else {
            let content = post["content"].as_str().unwrap();
            let (text, line) = content.rsplit_once("\n\n-# ").unwrap();
            (text.to_owned(), line.to_owned())
        }
    }

    async fn ask(&self, runner: &Arc<SessionRunner>, conversation: &str) -> (String, String) {
        run_session(
            Arc::clone(runner),
            route(model_config()),
            self.incoming(conversation, SystemTime::now()),
            Arc::clone(&self.driver),
        )
        .await;
        self.last()
    }
}

struct Fixture {
    directory: tempfile::TempDir,
    router: Router,
    signer: ConfirmedKey,
    templates: Arc<FooterTemplates>,
}

impl Fixture {
    async fn new() -> Self {
        let directory = temporary();
        let (signer, verifier) = signing_fixture(directory.path(), AUDIENCE).await;
        let templates = Arc::new(FooterTemplates::new(8));
        let router = router(
            routes().await,
            verifier,
            Stores {
                durable: None,
                templates: Arc::clone(&templates),
            },
            crate::session::MailRoom::idle(),
            crate::children::tests::idle(),
        );
        Self {
            directory,
            router,
            signer,
            templates,
        }
    }

    async fn runner(&self, models: &Arc<Paced>, turns: usize) -> Arc<SessionRunner> {
        let (broker, _requests) = stub_broker(
            self.directory.path(),
            listings(turns + 4, &["cli-probe.upper"]),
        )
        .await;
        let mut runner = runner_with(broker, Arc::new(PacedFactory(Arc::clone(models))), 4);
        Arc::get_mut(&mut runner).unwrap().footer_templates = Arc::clone(&self.templates);
        runner
    }

    async fn show(&self, scope: &Scope) -> Value {
        let token = signed(&self.signer, SETTINGS_READ_OPERATION, scope.clone(), None);
        body_json(
            send(
                &self.router,
                Method::GET,
                token.expose(),
                "application/json",
                b"",
            )
            .await,
        )
        .await
    }

    async fn patch(&self, scope: &Scope, body: Value) -> (StatusCode, String) {
        let body = body.to_string().into_bytes().leak();
        let response = patch(&self.router, &self.signer, scope, body).await;
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    async fn set(&self, scope: &Scope, template: &str) {
        let (status, reply) = self
            .patch(scope, json!({"set":{"footerTemplate": template}}))
            .await;
        assert_eq!(status, StatusCode::OK, "{reply}");
    }
}

fn in_chat(kind: ChatTransportKind) -> Scope {
    let mut scope = scope("reviewer", "1");
    scope.transport_kind = kind;
    if kind == ChatTransportKind::Slack {
        scope.conversation.container = Some("t0123abc".into());
    } else {
        scope.subject = dekopon_core::Subject::discord_user("123").unwrap();
    }
    scope
}

fn assert_standard_footer(line: &str) {
    let seconds = line
        .strip_prefix("portable · ")
        .unwrap()
        .strip_suffix(" s")
        .unwrap();
    assert!(seconds.parse::<u64>().is_ok(), "{line}");
}

const BRANCHES: &str = "{% if first_token > 0.25 %}slow{% else %}fast{% endif %} · {{ steps }}";

#[tokio::test(flavor = "multi_thread")]
async fn was_hot_previews_a_hit_and_renders_unknown_without_usage() {
    let template =
        "{% if was_hot is undefined %}unknown{% elif was_hot %}hit{% else %}cold start{% endif %}";
    for chat in [Chat::slack(), Chat::discord()] {
        let fixture = Fixture::new().await;
        let scope = in_chat(chat.kind);
        assert_eq!(
            fixture.show(&scope).await["footerTemplate"]["variables"]["was_hot"],
            "true if the first answer attempt hit the cache, false on a miss, undefined if unmeasured"
        );
        let (status, reply) = fixture
            .patch(
                &scope,
                json!({"preview":true,"set":{"footerTemplate":template}}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(
            serde_json::from_str::<Value>(&reply).unwrap(),
            json!({"footerTemplate":{"template":template,"sample":"hit"}})
        );
        fixture.set(&scope, template).await;
        assert_eq!(
            fixture.show(&scope).await["footerTemplate"]["template"],
            template
        );

        let models = Paced::new([step(0, answer("done"))]);
        let runner = fixture.runner(&models, 1).await;
        assert_eq!(
            chat.ask(&runner, "first").await,
            ("done".into(), "unknown".into())
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_agent_reads_sets_and_clears_the_line_and_the_next_answer_shows_the_branch_it_took() {
    for chat in [Chat::slack(), Chat::discord()] {
        let fixture = Fixture::new().await;
        let scope = in_chat(chat.kind);
        let models = Paced::new([
            step(300, answer("one")),
            step(0, script_call("printf one; printf two")),
            step(0, answer("two")),
            step(0, answer("three")),
            step(0, answer("four")),
        ]);
        let runner = fixture.runner(&models, 4).await;

        let shown = fixture.show(&scope).await;
        let shown = &shown["footerTemplate"];
        assert!(shown.get("template").is_none());
        assert!(shown["example"].is_string() && shown["sample"].is_string());
        for name in [
            "model",
            "arrival",
            "prepare",
            "first_token",
            "model_time",
            "tool_time",
            "total",
        ] {
            assert!(shown["variables"][name].is_string(), "{shown}");
        }

        assert_eq!(shown["variables"]["steps"], "shell tool runs, zero if none");
        fixture.set(&scope, BRANCHES).await;
        let shown = fixture.show(&scope).await;
        assert_eq!(shown["footerTemplate"]["template"], BRANCHES);
        assert_eq!(shown["footerTemplate"]["sample"], "slow · 2");
        assert_eq!(
            chat.ask(&runner, "first").await,
            ("one".into(), "slow · 0".into())
        );
        assert_eq!(
            chat.ask(&runner, "first").await,
            ("two".into(), "fast · 1".into())
        );
        let (text, line) = chat.ask(&runner, "second").await;
        assert_eq!(text, "three");
        assert_standard_footer(&line);

        let (status, _) = fixture
            .patch(&scope, json!({"reset":["footerTemplate"]}))
            .await;
        assert_eq!(status, StatusCode::OK);
        let (text, line) = chat.ask(&runner, "first").await;
        assert_eq!(text, "four");
        assert_standard_footer(&line);
        for prompt in models.prompts.lock().iter() {
            assert!(
                !prompt.contains("slow · 0") && !prompt.contains("first_token"),
                "{prompt}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_model_request_holds_the_answer_and_none_of_a_custom_line() {
    for chat in [Chat::slack(), Chat::discord()] {
        let fixture = Fixture::new().await;
        let models = Paced::new([
            step(0, answer("First answer.")),
            step(0, answer("Second answer.")),
        ]);
        let runner = fixture.runner(&models, 2).await;
        fixture.set(&in_chat(chat.kind), "marked line").await;
        let mut route = crate::tests::persistent_route(model_config(), crate::tests::window());
        route.script_timeout = Duration::from_secs(5);
        for _ in 0..2 {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                chat.incoming("first", SystemTime::now()),
                Arc::clone(&chat.driver),
            )
            .await;
        }
        assert_eq!(
            chat.last_custom(),
            ("Second answer.".into(), "marked line".into())
        );
        let prompts = models.prompts.lock();
        assert!(prompts[1].contains("First answer."), "{}", prompts[1]);
        assert!(!prompts[1].contains("marked line"), "{}", prompts[1]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_template_belongs_to_one_conversation_and_one_gateway() {
    let fixture = Fixture::new().await;
    let slack = in_chat(ChatTransportKind::Slack);
    let mut other = scope("writer", "second");
    other.transport_kind = ChatTransportKind::Slack;
    other
        .conversation
        .container
        .clone_from(&slack.conversation.container);
    fixture.set(&slack, "first line").await;
    fixture.set(&other, "second line").await;
    for (scope, line) in [(&slack, "first line"), (&other, "second line")] {
        assert_eq!(
            fixture.show(scope).await["footerTemplate"]["template"],
            line
        );
    }
    let restarted = Fixture::new().await;
    for scope in [&slack, &other] {
        assert!(
            restarted.show(scope).await["footerTemplate"]
                .get("template")
                .is_none()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_template_set_while_the_model_works_is_under_that_answer() {
    let chat = Chat::discord();
    let fixture = Fixture::new().await;
    let (reached, waiting) = tokio::sync::oneshot::channel();
    let (resume, paused) = std::sync::mpsc::channel();
    let models = Paced::new([Step {
        pause: Some((reached, paused)),
        ..step(0, answer("one"))
    }]);
    let runner = fixture.runner(&models, 1).await;
    let set = async {
        waiting.await.unwrap();
        fixture.set(&in_chat(chat.kind), "set mid-turn").await;
        resume.send(()).unwrap();
    };
    tokio::join!(chat.ask(&runner, "first"), set);
    assert_eq!(chat.last_custom(), ("one".into(), "set mid-turn".into()));
}

#[tokio::test(flavor = "multi_thread")]
async fn threads_of_one_group_direct_message_keep_their_own_templates() {
    let chat = Chat::slack();
    let fixture = Fixture::new().await;
    let models = Paced::new([step(0, answer("one")), step(0, answer("two"))]);
    let runner = fixture.runner(&models, 2).await;
    let in_thread = |thread: &str| {
        let mut scope = in_chat(ChatTransportKind::Slack);
        scope.conversation.kind = ConversationKind::GroupDirectMessage;
        scope.conversation.thread = Some(thread.to_owned());
        scope
    };
    let (first, second) = (
        in_thread("1700000000.000001"),
        in_thread("1700000000.000002"),
    );
    fixture.set(&first, "first thread").await;
    assert!(
        fixture.show(&second).await["footerTemplate"]
            .get("template")
            .is_none()
    );
    let (status, _) = fixture
        .patch(&second, json!({"reset":["footerTemplate"]}))
        .await;
    assert_eq!(status, StatusCode::OK);
    let ask = async |scope: &Scope| {
        let mut inbound = chat.incoming("first", SystemTime::now());
        inbound.conversation = scope.conversation.clone();
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            inbound,
            Arc::clone(&chat.driver),
        )
        .await;
        chat.last()
    };
    assert_eq!(ask(&first).await, ("one".into(), "first thread".into()));
    let (text, line) = ask(&second).await;
    assert_eq!(text, "two");
    assert_standard_footer(&line);
}

#[test]
fn a_session_spans_threads_only_where_the_route_pools_a_group_direct_message() {
    let level = |level| crate::config::MemoryWindow {
        level,
        ..crate::tests::window()
    };
    let one_shot = route(model_config());
    let by_thread =
        crate::tests::persistent_route(model_config(), level(crate::config::MemoryLevel::Thread));
    let pooled =
        crate::tests::persistent_route(model_config(), level(crate::config::MemoryLevel::Channel));
    for (route, kind, shared) in [
        (&one_shot, ConversationKind::GroupDirectMessage, false),
        (&by_thread, ConversationKind::GroupDirectMessage, false),
        (&pooled, ConversationKind::GroupDirectMessage, true),
        (&pooled, ConversationKind::Thread, false),
    ] {
        let [first, second] = ["1", "2"].map(|thread| {
            route.session_key(&dekopon_broker_protocol::Conversation {
                kind,
                container: Some("t0123abc".to_owned()),
                id: "g0123abc".to_owned(),
                thread: Some(thread.to_owned()),
            })
        });
        assert_eq!(first == second, shared, "{kind:?}");
    }
}

struct Voice;

impl crate::transport::AssetFetcher for Voice {
    fn fetch(
        &self,
        _source: &crate::asset::AssetSourceRef,
        _limit: u64,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<u8>, crate::transport::TransportError>>
    {
        const VOICE: &[u8] = include_bytes!("../../../tests/fixtures/media/cat-meow-opus.ogg");
        Box::pin(async { Ok(VOICE.to_vec()) })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn model_time_includes_the_model_that_listens_to_audio() {
    let chat = Chat::discord();
    let fixture = Fixture::new().await;
    fixture
        .set(
            &in_chat(chat.kind),
            "{{ model_time }},{{ tool_time }},{{ steps }}",
        )
        .await;
    let mut listen = script_call("");
    listen.tool_calls[0].function = dekopon_model::model::ModelFunctionCall {
        name: "listen_to_chat_asset".to_owned(),
        arguments: json!({"id": 1}).to_string(),
    };
    let models = Paced::new([
        step(0, listen),
        step(1000, answer("a cat")),
        step(0, answer("done")),
    ]);
    let mut runner = fixture.runner(&models, 1).await;
    let mut inbound = chat.incoming("first", SystemTime::now());
    Arc::get_mut(&mut runner)
        .unwrap()
        .asset_fetchers
        .insert(inbound.transport.clone(), Arc::new(Voice));
    inbound.assets = vec![crate::asset::PendingAsset {
        name: "note.ogg".to_owned(),
        mime: "audio/ogg".to_owned(),
        size: None,
        source: Some(crate::asset::AssetSourceRef::Telegram {
            file_id: "note".to_owned(),
        }),
    }];
    let listener: ModelConfig = serde_json::from_value(json!({
        "kind": "openaiCompatible", "name": "listener", "model": "listener",
        "endpoint": "http://127.0.0.1:9/v1", "timeoutMs": 60_000,
        "modalities": [{"audio": ["ogg"]}]
    }))
    .unwrap();
    let route = crate::routes::BoundRoute {
        listen_model: Some(listener.into()),
        ..route(model_config())
    };
    run_session(runner, route, inbound, Arc::clone(&chat.driver)).await;
    let (text, line) = chat.last_custom();
    assert_eq!(text, "done");
    let values: Vec<f64> = line.split(',').map(|n| n.parse().unwrap()).collect();
    let [model_time, tool_time, steps] = values[..] else {
        panic!("{line}");
    };
    assert!(tool_time >= 1.1, "{line}");
    assert!(model_time >= tool_time.min(1.1) + 0.2 - 0.002, "{line}");
    assert_eq!(steps, 0.0, "{line}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_patch_body_that_breaks_off_is_not_called_too_long() {
    let fixture = Fixture::new().await;
    let scope = in_chat(ChatTransportKind::Slack);
    let token = signed(
        &fixture.signer,
        SETTINGS_PATCH_OPERATION,
        scope,
        Some(b"{}"),
    );
    let broken = futures_util::stream::iter([Err::<Vec<u8>, _>(std::io::Error::other("reset"))]);
    let request = Request::builder()
        .method(Method::PATCH)
        .uri(SETTINGS_PATH)
        .header("authorization", format!("Bearer {}", token.expose()))
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from_stream(broken))
        .unwrap();
    let response = tower_service::Service::call(&mut fixture.router.clone(), request)
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let reply = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(reply, "the patch could not be read; send it again");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_template_says_why_and_leaves_the_old_one() {
    let fixture = Fixture::new().await;
    let slack = in_chat(ChatTransportKind::Slack);
    fixture.set(&slack, "kept").await;
    assert_eq!(
        fixture
            .patch(
                &slack,
                json!({"set":{"footerTemplate":"new","progressDetail":"plain"}})
            )
            .await,
        (
            StatusCode::CONFLICT,
            "this gateway saves no settings, so nothing changed".into()
        )
    );
    for (patch, reason) in [
        (
            json!({"set":{"footerTemplate":"{{ frist_token }}"}}),
            "unknown variable frist_token; use model, effort,",
        ),
        (
            json!({"set":{"footerTemplate":"{% if steps %}"}}),
            "syntax error",
        ),
        (
            json!({"set":{"footerTemplate":"{% for x in steps %}{% endfor %}"}}),
            "{% for %} is not supported",
        ),
        (
            json!({"set":{"footerTemplate":"{{ 'x' * 9999999 }}"}}),
            "ran out of fuel",
        ),
        (
            json!({"set":{"footerTemplate":"x"},"reset":["footerTemplate"]}),
            "properties in both set and reset: footerTemplate",
        ),
    ] {
        let (status, reply) = fixture.patch(&slack, patch).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            reply.contains(reason) && reply.lines().count() == 1,
            "{reply}"
        );
        println!("{reply}");
    }
    let (status, reply) = fixture
        .patch(
            &slack,
            json!({"set":{"footerTemplate":"x".repeat(MAX_SETTINGS_BODY_BYTES)}}),
        )
        .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(reply, "the patch is over 4096 bytes");
    let (status, reply) = fixture
        .patch(
            &slack,
            json!({"preview":true,"set":{"footerTemplate":"{{ steps }} steps"}}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_str::<Value>(&reply).unwrap(),
        json!({"footerTemplate":{"template":"{{ steps }} steps","sample":"2 steps"}})
    );
    assert_eq!(
        fixture.show(&slack).await["footerTemplate"]["template"],
        "kept"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn on_discord_only_the_template_is_read_or_set() {
    let directory = temporary();
    let store = crate::store::DurableStore::acquire(&crate::store::DurableSettings {
        path: directory.path().join("settings.sqlite"),
        sync: crate::store::SyncMode::Normal,
    })
    .unwrap()
    .store;
    let (signer, verifier) = signing_fixture(directory.path(), AUDIENCE).await;
    let stores = stores(Some(store));
    let fixture = Fixture {
        templates: Arc::clone(&stores.templates),
        router: router(
            routes().await,
            verifier,
            stores,
            crate::session::MailRoom::idle(),
            crate::children::tests::idle(),
        ),
        signer,
        directory,
    };
    let discord = in_chat(ChatTransportKind::Discord);
    for saved in [
        json!({"set":{"progressDetail":"off"}}),
        json!({"set":{"footerTemplate":"x","footer":["steps"]}}),
        json!({"set":{"footerTemplate":"x"},"reset":["promptInstructions"]}),
    ] {
        let (status, reply) = fixture.patch(&discord, saved).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            reply,
            "outside Slack you can only set or reset footerTemplate"
        );
    }
    let shown = fixture.show(&discord).await;
    assert_eq!(
        shown.as_object().unwrap().keys().collect::<Vec<_>>(),
        ["footerTemplate"]
    );
    assert!(shown["footerTemplate"].get("template").is_none());

    let slack = in_chat(ChatTransportKind::Slack);
    let (status, reply) = fixture
        .patch(
            &slack,
            json!({"set":{"footerTemplate":"both","progressDetail":"off"}}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let reply: Value = serde_json::from_str(&reply).unwrap();
    assert_eq!(reply["footerTemplate"]["template"], "both");
    assert_eq!(reply["effective"]["progressDetail"], "off");
    let shown = fixture.show(&slack).await;
    assert_eq!(shown["footerTemplate"]["template"], "both");
    assert_eq!(shown["effective"]["progressDetail"], "off");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_template_that_fails_or_runs_away_on_real_values_still_delivers_the_answer() {
    let fixture = Fixture::new().await;
    let chat = Chat::slack();
    let scope = in_chat(chat.kind);
    let models = Paced::new([step(0, answer("one")), step(0, answer("two"))]);
    let runner = fixture.runner(&models, 2).await;
    for (text, broken) in [("one", "{{ model + 1 }}"), ("two", "{{ 'x' * 9999999 }}")] {
        let template = format!("{{% if steps == 0 %}}{broken}{{% endif %}}");
        fixture.set(&scope, &template).await;
        let (delivered, line) = chat.ask(&runner, "first").await;
        assert_eq!(delivered, text);
        assert_standard_footer(&line);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_turn_measures_each_wait_and_counts_side_by_side_tools_once() {
    for chat in [Chat::slack(), Chat::discord()] {
        let fixture = Fixture::new().await;
        fixture
            .set(
                &in_chat(chat.kind),
                "{{ arrival }},{{ prepare }},{{ first_token }},{{ model_time }},{{ tool_time }},{{ total }}",
            )
            .await;
        let models = Paced::new([
            step(300, script_call("{ sleep 2 & sleep 2; wait; } & wait")),
            step(0, answer("done")),
        ]);
        let mut runner = fixture.runner(&models, 1).await;
        let own = Arc::get_mut(&mut runner).unwrap();
        own.jobs = Arc::new(crate::jobs::Jobs::new(4, Arc::clone(&own.thread_owner)));
        let route = crate::routes::BoundRoute {
            script_timeout: Duration::from_secs(10),
            background_job_max_runtime: Duration::from_secs(10),
            ..route(model_config())
        };
        let mut inbound = chat.incoming("first", SystemTime::now() - Duration::from_secs(5));
        inbound.received_at -= Duration::from_secs(3);
        inbound.arrival = inbound.arrival.and_then(|_| {
            let sent = SystemTime::now() - Duration::from_secs(5);
            Arrival::new(
                sent.duration_since(UNIX_EPOCH).unwrap(),
                inbound.received_at,
            )
        });
        let (capture, _guard) = crate::tests::capture_spans();
        let started = Instant::now();
        run_session(
            Arc::clone(&runner),
            route,
            inbound,
            Arc::clone(&chat.driver),
        )
        .await;
        let real = started.elapsed().as_secs_f64();
        runner.thread_owner.drain().await;
        let jobs = capture.events_where("job", &[]);
        let order = jobs
            .iter()
            .filter_map(|event| Some((event.field("message")?, event.field("job.outcome"))))
            .filter(|(name, _)| matches!(*name, "job.started" | "job.finished"))
            .collect::<Vec<_>>();
        assert_eq!(
            order,
            [
                ("job.started", None),
                ("job.started", None),
                ("job.finished", Some("succeeded")),
                ("job.finished", Some("succeeded")),
            ]
        );
        let (text, line) = chat.last();
        assert_eq!(text, "done");
        let values: Vec<f64> = line.split(',').map(|n| n.parse().unwrap()).collect();
        let [arrival, prepare, first_token, model_time, tool_time, total] = values[..] else {
            panic!("{line}");
        };
        println!("{line}");
        assert!((1.9..2.0 + real).contains(&arrival), "{line}");
        assert!((0.0..real).contains(&prepare), "{line}");
        assert!((0.3..real).contains(&first_token), "{line}");
        assert!(model_time >= first_token + 0.2 - 0.002, "{line}");
        let calls = models.calls.lock();
        let [(_, first_end), (second_start, _)] = calls.as_slice() else {
            panic!("expected two model calls, got {calls:?}");
        };
        let between = second_start.duration_since(*first_end).as_secs_f64();
        assert!(
            (2.0..=between).contains(&tool_time),
            "{line}, {between} s between calls"
        );
        assert!(
            total >= arrival + 3.0 + model_time + tool_time - 0.01,
            "{line}"
        );
        assert!(total <= arrival + 3.0 + real + 0.01, "{line}");
    }
}
