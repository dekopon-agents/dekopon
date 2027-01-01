use super::*;
use crate::control::tests::{ISSUER, RSA_FIXTURE, key_list, verifier};
use crate::{
    calls::LiveCalls,
    children::{
        Children,
        tests::{SUBJECT, direct, route, routes},
    },
    collection::Dispositions,
    gateway::{CurrentGeneration, Gateway},
    session::{Admit, run_session_serving},
};
use axum::{body::Body, http::Request, middleware};
use dekopon_broker_protocol::gateway_control::{
    ConfigFile, INSPECT_OPERATION, INSPECT_PATH, LOGS_CAPABILITY, LOGS_OPERATION, LOGS_PATH,
    MESSAGE_OPERATION, MESSAGE_PATH, MODELS_CAPABILITY as MODELS, MODELS_OPERATION,
    SPAWN_OPERATION, SUBAGENTS_PATH,
};
use dekopon_model_proxy::tls::{Listener, server_only_config};
use dekopon_model_token_governor::{Cost, ModelUsage, Tokens};
use dekopon_test_support::{CaptureLayer, shutdown_on};
use tracing_subscriber::prelude::*;

mod files;
mod logs;
mod repeats;

const SPACE: &str = "drn:slack:channel:t0123abc:c0123abc";
const INSPECT: &str = "gateway-control.agent.inspect";
const MESSAGE: &str = "gateway-control.agent.message";
const ACTION: &str = "gateway-control.agent.spawn";
const SECRET: &str = "drn:secret:control/assertion";

pub(super) struct Models {
    pub(super) writer: Arc<dyn ModelFactory>,
    pub(super) reviewer: Arc<dyn ModelFactory>,
}

impl ModelFactory for Models {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        match model.name() {
            "second-model" => self.writer.as_ref(),
            "local-qwen" | "red" | "blue" => self.reviewer.as_ref(),
            name => panic!("unexpected model {name}"),
        }
        .build_bound(model, runtime, cancel)
    }
}

fn charged(mut turn: AssistantTurn, input: u64, output: u64) -> AssistantTurn {
    turn.usage = Some(ModelUsage {
        input_tokens: Some(input),
        output_tokens: Some(output),
        ..ModelUsage::default()
    });
    turn
}

fn control_policy() -> String {
    format!(
        r#"
        @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("inspect") permit(principal, action == Dekopon::Action::"{INSPECT}", resource);
        @id("chat") permit(principal, action in [Dekopon::Action::"gateway-actions.ask",
            Dekopon::Action::"gateway-actions.list-wakes"], resource);
        @id("models") permit(principal, action == Dekopon::Action::"{MODELS}", resource)
            when {{ context.agent == "writer" }};
        @id("spawn") permit(principal, action == Dekopon::Action::"{ACTION}", resource)
            when {{ context.agent == "writer" }};
        @id("assertion") permit(principal, action == Dekopon::Action::"secret.use", resource)
            unless {{ context.capability == "{MESSAGE}" || context.capability == "{LOGS_CAPABILITY}" }};
        @id("review-model") forbid(principal, action == Dekopon::Action::"{ACTION}", resource)
            when {{ context has request }}
            unless {{ context.request.url.path == "{SUBAGENTS_PATH}/local-qwen" }};
    "#
    )
}

#[tokio::test]
async fn a_missing_key_list_leaves_the_next_tool_and_chat_reply_available() {
    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
    let tls = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = write(&root, "cert.pem", tls.cert.pem().as_bytes());
    let config = broker_config(&root, "localhost:8443", &cert, &root.join("absent.json"));
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, task) = start_chat_broker(&root, &control_policy(), config, stopped).await;
    let writer = ModelScript::new([
        script_call("dekopon agent inspect"),
        script_call("printf available"),
        answer("Still here."),
    ]);
    let runner = runner(broker, Arc::clone(&writer), 1);
    let routes = routes().await;
    let driver = Arc::new(RecordingDriver::default());
    let mut inbound = message("Check availability");
    inbound.subject = dekopon_core::AttestedSubject::one(SUBJECT.parse().unwrap()).unwrap();
    inbound.conversation = direct("second");
    run_session(
        Arc::clone(&runner),
        route(&routes, "writer"),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    stop.send(()).unwrap();
    task.await.unwrap();
    runner.thread_owner.drain().await;

    assert_eq!(
        tool_message(&writer, 1),
        format!(
            "{INSPECT}: failed: secret-resolution: login: This login needs the operator. Trying again won't help.\n[exit code: 1]"
        )
    );
    assert_eq!(tool_message(&writer, 2), "available\n[exit code: 0]");
    assert_eq!(driver.replies(), ["Still here."]);
}

struct Mounted {
    broker: ResolvedBroker,
    listener: Listener,
    verifier: dekopon_broker_protocol::gateway_control::Verifier,
    authority: String,
    stop_broker: tokio::sync::oneshot::Sender<()>,
    broker_task: tokio::task::JoinHandle<()>,
}

struct Serving {
    stop_tls: tokio::sync::oneshot::Sender<()>,
    server: tokio::task::JoinHandle<()>,
    stop_broker: tokio::sync::oneshot::Sender<()>,
    broker_task: tokio::task::JoinHandle<()>,
    received: Arc<Mutex<Vec<(String, String)>>>,
}

impl Serving {
    async fn stop(self) -> Vec<(String, String)> {
        self.stop_tls.send(()).unwrap();
        self.server.await.unwrap();
        self.stop_broker.send(()).unwrap();
        self.broker_task.await.unwrap();
        std::mem::take(&mut *self.received.lock())
    }

    async fn finish(self, expected: &[(&str, &str)]) {
        let received = self.stop().await;
        let actual = received
            .iter()
            .map(|(method, path)| (method.as_str(), path.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }
}

impl Mounted {
    async fn new(root: &Path) -> Self {
        Self::with_policy(root, &control_policy()).await
    }

    async fn with_policy(root: &Path, policy: &str) -> Self {
        Self::configured(root, policy, |_| {}).await
    }

    async fn with_workspace(root: &Path, storage: &Path) -> Self {
        let policy = format!(
            r#"{} @id("workspace") permit(principal, action == Dekopon::Action::"fs.read", resource);"#,
            control_policy()
        );
        Mounted::configured(root, &policy, |config| {
            let component = root.join("fs.wasm");
            write_source(&component, super::help::fs_component());
            config["providers"]
                .as_array_mut()
                .unwrap()
                .push(json!(component));
            config["storage"] = json!(dekopon_storage_host::StorageLimits::default());
            config["storage"]["rootPath"] = json!(storage);
            let read = json!({"constraints":{"storage":{
                "interface":"workspace", "access":"read-only",
                "scope":"shared-conversation", "isolation":"shared"
            }}});
            config["capabilities"]["fs"] = json!({
                "constraints":{"timeoutMs":30000},
                "capabilities":{"fs.read":read, "fs.write":{}}
            });
        })
        .await
    }

    async fn configured(root: &Path, policy: &str, configure: impl FnOnce(&mut Value)) -> Self {
        let root = root.canonicalize().unwrap();
        let tls = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let cert = write(&root, "cert.pem", tls.cert.pem().as_bytes());
        let key = write(&root, "key.pem", tls.signing_key.serialize_pem().as_bytes());
        let listener = Listener::bind_server(
            "127.0.0.1:0".parse().unwrap(),
            server_only_config(&cert, &key).unwrap(),
        )
        .await
        .unwrap();
        let authority = format!("localhost:{}", listener.local_addr().unwrap().port());
        let jwks = key_list(&root);
        let mut config = broker_config(&root, &authority, &cert, &jwks);
        configure(&mut config);
        let (stop_broker, stopped) = tokio::sync::oneshot::channel();
        let (broker, broker_task) = start_chat_broker(&root, policy, config, stopped).await;
        Self {
            broker,
            listener,
            verifier: verifier(&jwks, &format!("https://{authority}")),
            authority,
            stop_broker,
            broker_task,
        }
    }

    fn serve(
        self,
        generation: &CurrentGeneration,
        calls: &Arc<LiveCalls>,
        children: Arc<Children>,
    ) -> Serving {
        let received = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&received);
        let app = crate::control::router(
            generation.clone(),
            self.verifier,
            crate::control::tests::stores(None),
            crate::session::MailRoom::idle(),
            (Arc::clone(calls), children),
        )
        .layer(middleware::from_fn(
            move |request: Request<Body>, next: middleware::Next| {
                if request.method() == "POST" {
                    assert_eq!(request.headers()["content-type"], "application/json");
                }
                assert_eq!(request.headers()["host"], self.authority);
                assert_eq!(request.headers().get_all("authorization").iter().count(), 1);
                observed
                    .lock()
                    .push((request.method().to_string(), request.uri().to_string()));
                next.run(request)
            },
        ));
        let (stop_tls, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(self.listener.serve(app, 16, shutdown_on(stopped)));
        Serving {
            stop_tls,
            server,
            stop_broker: self.stop_broker,
            broker_task: self.broker_task,
            received,
        }
    }
}

#[tokio::test]
async fn helper_help_and_refusals_offer_only_the_callers_granted_commands() {
    for (models, logs, messaging) in [
        (true, false, false),
        (false, true, true),
        (true, true, false),
    ] {
        let directory = temporary();
        let mut policy = control_policy().replace("/local-qwen", "/missing-model");
        if logs {
            policy.push_str(LOGS_POLICY);
        }
        if messaging {
            policy.push_str(include_str!(
                "../../../../examples/providers/gateway-control/message.cedar"
            ));
        }
        if !models {
            policy.push_str(&format!(
                r#"@id("no-models") forbid(principal, action == Dekopon::Action::"{MODELS}", resource);"#
            ));
        }
        let mounted = Mounted::with_policy(directory.path(), &policy).await;
        let writer = ModelScript::new([
            script_call("dekopon --help"),
            script_call("dekopon agent --help"),
            script_call("dekopon agent spawn --help"),
            script_call("dekopon agent spawn --model vendor/some-model review"),
            script_call(SPAWN),
            script_call("dekopon agent spawn --model missing-model review & wait"),
            script_call("dekopon agent logs --help"),
            script_call("dekopon agent logs s0"),
            script_call("dekopon agent message s0 hi"),
            answer("Done."),
        ]);
        let runner = runner(mounted.broker.clone(), Arc::clone(&writer), 1);
        let mut inbound = message_from(SUBJECT, "Review");
        inbound.conversation = direct("second");
        let room = AskingRoom::serve(mounted, runner, routes().await, Arc::default(), inbound);
        let mut bound = route(&room.routes, "writer");
        bound.limits.max_steps = 10;
        bound.limits.max_capability_calls = 10;
        room.turn(&bound, room.inbound.clone()).await;
        room.runner.thread_owner.drain().await;
        room.serving
            .finish(&[("POST", "/v1/subagents/missing-model")])
            .await;
        let bash = writer.tools.lock()[0]
            .iter()
            .find(|t| t.name == "bash")
            .unwrap()
            .description
            .clone();
        let root = tool_message(&writer, 1);
        let agent = tool_message(&writer, 2);
        let spawn = tool_message(&writer, 3);
        let vendor = tool_message(&writer, 4);
        let denied = tool_message(&writer, 5);
        let unknown = tool_message(&writer, 6);
        let log_help = tool_message(&writer, 7);
        let bad_log = tool_message(&writer, 8);
        let bad_message = tool_message(&writer, 9);
        for page in [&bash, &root] {
            assert!(page.contains("'Check this claim.' &"), "{page}");
        }
        assert!(!agent.contains("[if "), "{agent}");
        for page in [&bash, &root, &spawn, &vendor, &denied, &unknown] {
            assert_eq!(page.contains("dekopon agent models"), models, "{page}");
            assert!(!page.contains("[if "), "{page}");
        }
        for page in [&bash, &root, &log_help] {
            for command in ["dekopon agent list", "dekopon agent logs"] {
                assert_eq!(page.contains(command), logs, "{page}");
            }
        }
        for (command, granted) in [
            ("models", models),
            ("list", logs),
            ("logs", logs),
            ("message", messaging),
        ] {
            assert_eq!(
                agent
                    .lines()
                    .any(|line| line.split_whitespace().next() == Some(command)),
                granted,
                "{agent}"
            );
        }
        for (page, example, granted) in [
            (&bad_log, "dekopon agent list", logs),
            (&bad_log, "dekopon agent logs", logs),
            (&bad_message, "dekopon agent message", messaging),
        ] {
            assert!(page.contains("invalid value 's0'"), "{page}");
            assert!(page.ends_with("[exit code: 2]"), "{page}");
            assert_eq!(page.contains(example), granted, "{page}");
        }
        for page in [&spawn, &root] {
            assert_eq!(page.contains("dekopon agent message"), messaging, "{page}");
        }
        assert!(
            vendor.contains("use the short name, without the vendor")
                && vendor.ends_with("[exit code: 2]"),
            "{vendor}"
        );
        assert!(
            denied.contains("a rule here refuses POST /v1/subagents/local-qwen"),
            "{denied}"
        );
        assert!(unknown.contains("unknown model missing-model"), "{unknown}");
        for refusal in [denied, unknown] {
            assert_eq!(
                refusal.contains("Do the work yourself or ask for another model."),
                !models,
                "{refusal}"
            );
            assert!(!refusal.contains("you can use local-qwen"), "{refusal}");
        }
    }
}

#[tokio::test]
async fn spawn_denied_before_http_preserves_the_reason_and_points_to_models_once() {
    let routes = routes().await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let mut refusals = Vec::new();
    for deny in [
        format!(
            r#"@id("deny-use") forbid(principal, action == Dekopon::Action::"secret.use", resource)
            when {{ context.capability == "{ACTION}" }};"#
        ),
        format!(
            r#"@id("deny-spawn") forbid(principal, action == Dekopon::Action::"{ACTION}", resource);"#
        ),
    ] {
        let directory = temporary();
        let mounted =
            Mounted::with_policy(directory.path(), &format!("{}\n{deny}", control_policy())).await;
        let writer = ModelScript::new([
            script_call("dekopon agent spawn --model local-qwen 'review this'"),
            script_call("dekopon agent models"),
            answer("Done."),
        ]);
        let runner = runner(mounted.broker.clone(), Arc::clone(&writer), 1);
        let calls = Arc::new(LiveCalls::default());
        let children = Arc::new(Children::new(Arc::clone(&calls), &runner));
        let serving = mounted.serve(&generation, &calls, children);
        let mut inbound = message_from(SUBJECT, "Review this");
        inbound.conversation = direct("second");
        run_session_serving(
            Arc::clone(&runner),
            route(&routes, "writer"),
            (inbound, Default::default()),
            Arc::new(RecordingDriver::default()),
            generation.load().serving(Some(&calls)),
            |_, _| None,
        )
        .await;
        serving.finish(&[("GET", SUBAGENTS_PATH)]).await;
        runner.thread_owner.drain().await;
        assert_eq!(
            tool_message(&writer, 2),
            "No models available, so do the work yourself.\n[exit code: 0]"
        );
        refusals.push(tool_message(&writer, 1));
    }
    let hint = "run `dekopon agent models` to see what you can use";
    assert_eq!(
        refusals,
        [
            format!(
                "{ACTION}: denied: this login isn't open to the person asking\n{hint}\n[exit code: 126]"
            ),
            format!(
                "dekopon-shell: dekopon: {ACTION} isn't granted in this chat. Granted here: {INSPECT}, {MODELS}. `dekopon --help` shows command syntax.\n{hint}\n[exit code: 127]"
            ),
        ]
    );
}

#[tokio::test]
async fn spawn_charges_the_writer_for_the_review_and_denies_other_models() {
    let directory = temporary();
    let capture = CaptureLayer::new();
    let _subscriber = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let mounted = Mounted::new(directory.path()).await;
    assert_spawn_ungranted(&mounted.broker).await;

    let writer = ModelScript::new([
        charged(script_call("dekopon agent models"), 10, 2),
        charged(
            script_call(
                r#"X=$(printf '%s' 'changed line' | dekopon agent spawn --model local-qwen --effort high 'review this'); printf '<%s>' "$X""#,
            ),
            10,
            2,
        ),
        charged(
            script_call("dekopon agent spawn --model second-model 'review again'"),
            10,
            2,
        ),
        charged(script_call("dekopon agent inspect"), 10, 2),
        charged(answer("Review passed."), 10, 2),
    ]);
    let reviewer = ModelScript::new([
        charged(script_call("dekopon agent models"), 10, 2),
        charged(script_call("wake list; ask Proceed? Yes No"), 10, 2),
        charged(answer("No issues found."), 1000, 234),
    ]);
    let models = Arc::new(Models {
        writer: Arc::new(Arc::clone(&writer)),
        reviewer: Arc::new(Arc::clone(&reviewer)),
    });
    let runner = metered_runner(mounted.broker.clone(), models, "writer", 1_000_000);
    let calls = Arc::new(LiveCalls::default());
    let children = Arc::new(Children::new(Arc::clone(&calls), &runner));
    let routes = routes().await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let serving = mounted.serve(&generation, &calls, children);
    let driver = Arc::new(RecordingDriver::default());
    let mut inbound = message("Review my change");
    inbound.subject = dekopon_core::AttestedSubject::one(SUBJECT.parse().unwrap()).unwrap();
    inbound.conversation = direct("second");
    let writer_id = "writer".parse().unwrap();
    let used = || runner.metering.statuses(&writer_id).unwrap()[0].1.used;
    assert_eq!(used(), Tokens(0));
    let mut bound = route(&routes, "writer");
    bound.limits.max_steps = 10;
    bound.limits.max_capability_calls = 20;
    run_session_serving(
        Arc::clone(&runner),
        bound,
        (inbound, Default::default()),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        generation.load().serving(Some(&calls)),
        move |_, queued| Some((queued.clone(), generation.load().serving(Some(&calls)))),
    )
    .await;

    serving
        .finish(&[
            ("GET", SUBAGENTS_PATH),
            ("POST", "/v1/subagents/local-qwen"),
            ("GET", SUBAGENTS_PATH),
            ("GET", INSPECT_PATH),
        ])
        .await;
    runner.thread_owner.drain().await;

    assert_eq!(driver.replies(), ["Review passed."]);
    assert!(
        writer.tools.lock()[0]
            .iter()
            .any(|tool| tool.name == "bash" && tool.description.contains("dekopon agent models"))
    );
    for (model, offered) in [(&writer, true), (&reviewer, false)] {
        let tools = model.tools.lock();
        let bash = tools[0].iter().find(|tool| tool.name == "bash").unwrap();
        for word in ["wake", "ask"] {
            let heading = format!("--help for `{word}`:");
            assert_eq!(bash.description.contains(&heading), offered, "{word}");
        }
    }
    assert_eq!(
        tool_message(&writer, 1),
        "local-qwen  qwen3\n[exit code: 0]"
    );
    assert_eq!(
        tool_message(&reviewer, 1),
        "local-qwen  qwen3 [you]\n[exit code: 0]"
    );
    let captured = tool_message(&writer, 2);
    let id = run_id(&captured);
    assert!(
        captured.starts_with(&format!(
            "<No issues found.>\n[exit code: 0]\n[{id} completed · local-qwen high · "
        )),
        "{captured}"
    );
    assert!(
        captured.ends_with(" s · 1258 tokens · cannot continue: agent message isn't granted]"),
        "{captured}"
    );
    assert_eq!(
        tool_message(&writer, 3),
        format!(
            "{ACTION}: denied: a rule here refuses POST /v1/subagents/second-model\nrun `dekopon agent models` to see what you can use\n[exit code: 126]"
        )
    );
    let inspection = tool_message(&writer, 4);
    let view: Value =
        serde_json::from_str(inspection.strip_suffix("\n[exit code: 0]").unwrap()).unwrap();
    assert_eq!(view["agent"], "writer");
    assert_eq!(view["configuredModel"], "second-model");
    assert!(view.get("config").is_none());
    assert_eq!(reviewer.requests(), 3);
    let reviews = capture.events_where(
        "meter",
        &[
            ("model.name", "local-qwen"),
            ("message", "model.call.charged"),
        ],
    );
    assert_eq!(reviews.len(), reviewer.requests());
    for review in reviews {
        assert_eq!(review.field("model.effort"), Some("high"));
    }
    let refused = tool_message(&reviewer, 2);
    assert!(
        refused.contains("gateway-actions.list-wakes is unavailable here"),
        "{refused}"
    );
    assert!(
        refused.contains("this turn cannot show buttons"),
        "{refused}"
    );
    assert!(reviewer.prompt(0).iter().any(|(role, text)| role == "user"
        && text.contains("review this\n\n[gateway: input]\nchanged line")));
    assert_eq!(used(), Tokens(7 * 12 + 1234));
    let denials = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("decision.point", "http.request"),
            ("decision.allowed", "false"),
        ],
    );
    assert_eq!(denials.len(), 1);
    assert_eq!(denials[0].field("policy.ids"), Some("review-model"));
}

#[tokio::test(flavor = "multi_thread")]
async fn listing_tracks_the_private_thread_choice_and_a_live_failover() {
    let directory = temporary();
    let mounted = Mounted::new(directory.path()).await;
    let routes = routes().await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 1).await;
    let broker = mounted.broker.clone();
    let serving = mounted.serve(&generation, &fixture.live, Arc::clone(&fixture.children));
    let store = crate::store::DurableStore::acquire(&crate::store::DurableSettings {
        path: directory.path().join("settings.sqlite"),
        sync: crate::store::SyncMode::Normal,
    })
    .unwrap()
    .store;
    let mut bound = route(&routes, "writer");
    bound.thread_models = Arc::clone(&bound.mounted);
    store
        .patch_settings(
            &"alice".parse().unwrap(),
            &bound.agent,
            serde_json::from_value(json!({"set":{"threadModel":"local-qwen"}})).unwrap(),
        )
        .unwrap();
    let writer = ModelScript::results([Err(InferenceError::DeadlineExceeded)]);
    let reviewer = ModelScript::new([
        script_call("dekopon agent models"),
        answer("Chosen."),
        script_call("dekopon agent models"),
        answer("Switched."),
    ]);
    let mut runner = Arc::into_inner(runner_with(
        broker,
        Arc::new(Models {
            writer: Arc::new(Arc::clone(&writer)),
            reviewer: Arc::new(Arc::clone(&reviewer)),
        }),
        1,
    ))
    .unwrap();
    runner.durable = Some(store);
    let runner = Arc::new(runner);
    let driver = Arc::new(RecordingDriver::default());
    for (index, root) in ["1700000000.000001", "1700000000.000002"]
        .into_iter()
        .enumerate()
    {
        let mut inbound = message_from(SUBJECT, "Check the model.");
        inbound.conversation = direct("second");
        if index == 0 {
            inbound.transport_kind = dekopon_broker_protocol::ChatTransportKind::Slack;
            inbound.message_id = MessageId::Native(root.into());
            inbound.conversation.container = Some("t0123abc".into());
            inbound.conversation.id = "d0123abc".into();
            inbound.conversation.thread = Some(root.into());
            inbound.reply = ReplyTarget::Slack {
                channel: "d0123abc".into(),
                thread_ts: Some(root.into()),
            };
        } else {
            bound.failover = Some(Arc::new(crate::session::Failover::new(
                vec![bound.model.clone(), bound.mounted["local-qwen"].clone()],
                None,
                1,
            )));
        }
        run_session_serving(
            Arc::clone(&runner),
            bound.clone(),
            (inbound, Default::default()),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            generation.load().serving(Some(&fixture.live)),
            |_, _| None,
        )
        .await;
        assert_eq!(writer.requests(), index);
        assert_eq!(
            reviewer.requests(),
            2 * (index + 1),
            "{:?}",
            driver.replies()
        );
        assert_eq!(
            tool_message(&reviewer, 2 * index + 1),
            "local-qwen    qwen3 [you]\nsecond-model  qwen3: quick lookups\n[exit code: 0]"
        );
    }
    runner.thread_owner.drain().await;
    serving
        .finish(&[("GET", SUBAGENTS_PATH), ("GET", SUBAGENTS_PATH)])
        .await;
    assert_eq!(driver.replies(), ["Chosen.", "Switched."]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_main_box_stop_names_the_subagent_spawned_by_a_serving_turn() {
    let directory = temporary();
    let mounted = Mounted::new(directory.path()).await;
    let generation = CurrentGeneration::boot(routes().await, Arc::new(vec!["stop".to_owned()]));
    let fixture = crate::children::tests::Fixture::new(true, Vec::new(), 1).await;
    let writer = ModelScript::new([script_call(
        "dekopon agent spawn --model local-qwen '[wait]'",
    )]);
    let runner = runner(mounted.broker.clone(), Arc::clone(&writer), 1);
    let serving = mounted.serve(&generation, &fixture.live, Arc::clone(&fixture.children));
    let driver = Arc::new(RecordingDriver::default());
    let gateway = Gateway::serving(
        Arc::clone(&runner),
        generation,
        Arc::default(),
        Arc::new(BTreeMap::from([(
            "dev".to_owned(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )])),
    )
    .with_live_calls(Arc::clone(&fixture.live));
    let mut tasks = tokio::task::JoinSet::new();
    let mut hear = |ts, text| {
        let mut inbound = super::main_box_stop::direct(("u9xyz", "second"), ts, ts, text);
        inbound.transport = "dev".to_owned();
        gateway.dispatch(&mut tasks, inbound);
    };
    hear("1700000000.000001", "Review this");
    fixture.script.entered().await;
    hear("1700000000.000002", "stop");
    tasks.join_all().await;
    runner.thread_owner.drain().await;
    fixture.owner.drain().await;
    serving
        .finish(&[("POST", "/v1/subagents/local-qwen")])
        .await;
    assert!(fixture.script.stopped());
    assert_eq!(writer.requests(), 1);
    let replies = driver.replies();
    let id = replies.iter().find_map(|reply| {
        reply
            .strip_prefix("Stopped 1 answer:\n• \"Review this\", with 1 subagent: s")?
            .strip_suffix(" \"[wait]\"\nAnything I already did was not undone.")
    });
    assert!(
        id.is_some_and(|id| id.parse::<u64>().is_ok()),
        "{replies:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_turn_lists_and_spawns_and_a_stop_ends_child_inference_and_commands() {
    use crate::follow::{FollowHome, FollowTable, FollowTicket};
    let directory = temporary();
    let mounted = Mounted::new(directory.path()).await;
    let routes = routes().await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let fixture = crate::children::tests::Fixture::new(true, Vec::new(), 1).await;
    let broker = mounted.broker.clone();
    let serving = mounted.serve(&generation, &fixture.live, Arc::clone(&fixture.children));
    let mut bound = route(&routes, "writer");
    bound.follow = true;
    let driver = Arc::new(RecordingDriver::default());
    for task in ["[wait]", "[probe]"] {
        let writer = ModelScript::new([
            script_call("dekopon agent models"),
            script_call(&format!("dekopon agent spawn --model local-qwen '{task}'")),
            answer("Late reply"),
        ]);
        let mut runner = Arc::into_inner(runner(broker.clone(), Arc::clone(&writer), 1)).unwrap();
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        runner.follow = Some(Arc::clone(&table));
        let runner = Arc::new(runner);
        let mut inbound = owned_slack_message("Another opinion?", true);
        inbound.transport = bound.transport.to_string();
        inbound.thread_continuation = None;
        inbound.slack_private_follow = true;
        let key = bound.follow_key(&inbound.conversation);
        table
            .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
            .unwrap();
        let FollowTicket::Active { invitation, .. } = table.ticket(&key, SystemTime::now()) else {
            panic!("inactive invitation")
        };
        inbound.message_id = MessageId::Follow("1700000000.000002".into(), invitation);
        let mut stop = crate::transport::CancelRequest::of(&inbound);
        stop.subject = "drn:slack:user:t0123abc:u0other"
            .parse::<dekopon_core::Subject>()
            .unwrap()
            .canonical();
        let turn = run_session_serving(
            Arc::clone(&runner),
            bound.clone(),
            (inbound, Default::default()),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            generation.load().serving(Some(&fixture.live)),
            |_, _| None,
        );
        let stop_child = async {
            if task == "[wait]" {
                fixture.script.entered().await;
            } else {
                fixture.broker.held().await;
            }
            assert!(table.suspend_invitation(&key, invitation));
            runner.gate.cancel_invitation(&key, invitation, &stop);
            table.finish_group_stop(&key, invitation).unwrap();
        };
        tokio::pin!(turn);
        tokio::select! {
            () = &mut turn => panic!("turn ended before the stop: {:?}, {} requests", driver.replies(), writer.requests()),
            () = stop_child => {}
        }
        turn.await;
        runner.thread_owner.drain().await;
        fixture.owner.drain().await;
        assert!(tool_message(&writer, 1).contains("quick lookups [you]"));
        assert_eq!(writer.requests(), 2);
        assert!(driver.replies().is_empty());
        if task == "[wait]" {
            assert!(crate::children::tests::settled(|| fixture.script.stopped()).await);
        } else {
            assert!(
                crate::children::tests::settled(|| fixture.broker.closed.load(Ordering::SeqCst))
                    .await
            );
            assert_eq!(fixture.broker.runs().len(), 1);
        }
    }
    serving
        .finish(&[
            ("GET", SUBAGENTS_PATH),
            ("POST", "/v1/subagents/local-qwen"),
            ("GET", SUBAGENTS_PATH),
            ("POST", "/v1/subagents/local-qwen"),
        ])
        .await;
}

async fn assert_spawn_ungranted(broker: &ResolvedBroker) {
    let client = dekopon_broker_protocol::BrokerClient::new(
        &broker.socket_path,
        broker.server_uid,
        broker.frame,
    )
    .unwrap();
    let ungranted = client
        .session_surface(Some(crate::children::tests::claim(
            "reviewer",
            dekopon_broker_protocol::ChatTransportKind::Local,
            direct("first"),
            None,
        )))
        .await
        .unwrap();
    let page = &ungranted.command_word_help["dekopon"];
    assert!(
        !page.contains("dekopon agent models")
            && !page.contains("dekopon agent message")
            && !page.contains("dekopon agent spawn")
            && page
                .split_once("not granted in this chat: ")
                .is_some_and(|(_, denied)| denied.contains(MESSAGE) && denied.contains(MODELS)),
        "{page}"
    );
    assert!(
        !ungranted
            .capabilities
            .iter()
            .any(|item| item.capability.id.as_str() == ACTION)
    );
}

fn write(root: &Path, name: &str, bytes: &[u8]) -> PathBuf {
    let path = root.join(name);
    publish_file(&path, bytes);
    path
}

fn broker_config(root: &Path, authority: &str, cert: &Path, jwks: &Path) -> Value {
    let audience = format!("https://{authority}");
    let mut binding: Value = serde_yaml::from_str(include_str!(
        "../../../../examples/providers/gateway-control/message-binding.yaml"
    ))
    .unwrap();
    binding["allowedHosts"] = json!([authority]);
    assert_eq!(binding["operation"], MESSAGE_OPERATION);
    let mut logs: Value = serde_yaml::from_str(include_str!(
        "../../../../examples/providers/gateway-control/logs-binding.yaml"
    ))
    .unwrap();
    logs["allowedHosts"] = json!([authority]);
    assert_eq!(logs["operation"], LOGS_OPERATION);
    let read: Value = serde_yaml::from_str(include_str!(
        "../../../../examples/providers/gateway-control/logs-capability.yaml"
    ))
    .unwrap();
    let secrets = json!({
        "apiVersion": dekopon_brokerd::SECRET_MAP_API_VERSION,
        "mapRevision": "spawn-fixture",
        "secrets": [{
            "drn": SECRET,
            "source": {
                "kind": "signedJwt", "privateKey": write(root, "signing.pem", RSA_FIXTURE),
                "iss": ISSUER, "jwksUri": jwks,
            },
            "destinations": [authority],
            "bindings": [{
                "id": "models", "operation": MODELS_OPERATION, "capabilities": [MODELS], "sink": "httpBearer",
                "allowedHosts": [authority], "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": SUBAGENTS_PATH}],
            }, {
                "id": "spawn", "operation": SPAWN_OPERATION, "capabilities": [ACTION], "sink": "httpBearer",
                "allowedHosts": [authority], "allowedMethods": ["POST"],
                "allowedPaths": [{"match": "segmentPrefix", "path": SUBAGENTS_PATH}],
            }, binding, logs, {
                "id": "inspect", "operation": INSPECT_OPERATION, "capabilities": [INSPECT], "sink": "httpBearer",
                "allowedHosts": [authority], "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": INSPECT_PATH}],
            }],
        }],
    });
    let providers = [
        "gateway-control-provider.wasm",
        "gateway-actions-provider.wasm",
    ]
    .map(|name| private_provider(root, name));
    json!({
        "providers": providers,
        "providerSettings": {"gateway-control": {"origin": audience}},
        "secretMapPath": write(root, "secrets.json", &serde_json::to_vec(&secrets).unwrap()),
        "principals": {
            "alice": {"subjects": [SUBJECT]},
            "bob": {"subjects": ["drn:slack:user:t0123abc:u8xyz"]},
            "space": {"subjects": [SPACE]},
        },
        "agents": {"writer": {"credentials": {"gateway-control": [SECRET]}}},
        "http": {"nonPublicHttps": [authority], "extraCABundles": [cert]},
        "capabilities": {"gateway-actions": {
            "constraints": {"timeoutMs": 2000},
            "capabilities": {
                "gateway-actions.ask": {}, "gateway-actions.list-wakes": {},
                "gateway-actions.repeat": {}, "gateway-actions.subscribe": {}
            }
        }, "gateway-control": {
            "constraints": {"timeoutMs": 30000, "http": {
                "allowedHosts": [authority], "allowedMethods": ["POST","GET"], "maxRequests": 1,
                "maxRequestBytes": 16384, "maxResponseBytes": 4096, "propagateTrace": true,
            }},
            "capabilities": {(ACTION): {}, (INSPECT): {}, (MODELS): {}, (MESSAGE): {}, (LOGS_CAPABILITY): read[LOGS_CAPABILITY]},
        }},
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_lists_live_children_with_or_without_the_brokers_message_grant() {
    for granted in [false, true] {
        let directory = temporary();
        let mut policy = control_policy();
        if granted {
            policy.push_str(include_str!(
                "../../../../examples/providers/gateway-control/message.cedar"
            ));
            policy.push_str(&format!(r#"
                @id("job") forbid(principal, action == Dekopon::Action::"{MESSAGE}", resource)
                    when {{ context has request }} when {{ context.request.url.path == "{MESSAGE_PATH}/s2" }};
            "#));
        }
        let mounted = Mounted::with_policy(directory.path(), &policy).await;
        let writer = ModelScript::new([
            script_call("dekopon agent spawn --model local-qwen review &"),
            answer("Started."),
        ]);
        let reviewer = InterruptibleModel::new(if granted {
            vec![
                script_call("dekopon agent message 1 sibling"),
                answer("wrapped"),
            ]
        } else {
            vec![answer("wrapped")]
        });
        let runner = metered_runner(
            mounted.broker.clone(),
            Arc::new(Models {
                writer: Arc::new(Arc::clone(&writer)),
                reviewer: Arc::new(Arc::clone(&reviewer)),
            }),
            "writer",
            1_000_000,
        );
        let calls = Arc::new(LiveCalls::default());
        let children = Arc::new(Children::new(Arc::clone(&calls), &runner));
        let routes = routes().await;
        let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        let serving = mounted.serve(&generation, &calls, children);
        let mut inbound = message("review");
        inbound.subject = dekopon_core::AttestedSubject::one(SUBJECT.parse().unwrap()).unwrap();
        inbound.conversation = direct("second");
        let owner = crate::jobs::JobOwner::of(&inbound);
        let run = |id: &str| {
            let mut inbound = inbound.clone();
            inbound.message_id = crate::transport::MessageId::Native(id.to_owned());
            let generation = generation.clone();
            let calls = Arc::clone(&calls);
            run_session_serving(
                Arc::clone(&runner),
                route(&routes, "writer"),
                (inbound, Default::default()),
                Arc::new(RecordingDriver::default()),
                generation.load().serving(Some(&calls)),
                move |_, queued| Some((queued.clone(), generation.load().serving(Some(&calls)))),
            )
        };
        run("start").await;
        assert_eq!(
            runner.jobs.list(&owner).len(),
            1,
            "{}",
            tool_message(&writer, 1)
        );
        reviewer.wait_until_entered().await;
        let id = runner.jobs.list(&owner)[0].subagents[0].details.id.clone();
        writer.turns.lock().extend(
            [
                script_call("jobs"),
                script_call("dekopon agent message s2 'check again'"),
                script_call(&format!("dekopon agent message {id} 'wrap it up' --steer")),
                answer("Checked."),
                script_call("jobs"),
                answer("Done."),
            ]
            .map(Ok),
        );
        run("message").await;
        let listing = tool_message(&writer, 3);
        assert_eq!(run_id(&listing), id);
        let (_, left) = listing
            .split_once(" local-qwen ")
            .unwrap_or_else(|| panic!("{listing}"));
        assert!(
            left.split_once("s left \"review\"]")
                .unwrap()
                .0
                .parse::<u64>()
                .unwrap()
                > 0
        );
        let hint = "check a subagent with jobs, or put a question for the agent that started you in your final answer";
        let result = tool_message(&writer, 5);
        if granted {
            assert_eq!(
                tool_message(&writer, 4),
                format!(
                    "{MESSAGE}: denied: a rule here refuses POST /v1/arrivals/message/s2\n{hint}\n[exit code: 126]"
                )
            );
            assert_eq!(
                result,
                format!("{id} accepted the message for its next step\n[exit code: 0]")
            );
        } else {
            assert_eq!(
                result,
                format!(
                    "dekopon-shell: dekopon: {MESSAGE} isn't granted in this chat. Granted here: {INSPECT}, {MODELS}, {ACTION}. `dekopon --help` shows command syntax.\n{hint}\n[exit code: 127]"
                )
            );
            reviewer.release();
        }
        runner.thread_owner.drain().await;
        assert_eq!(
            reviewer.interrupted.load(Ordering::SeqCst),
            usize::from(granted)
        );
        assert_eq!(reviewer.requests(), if granted { 3 } else { 1 });
        if granted {
            assert!(
                reviewer
                    .prompt(1)
                    .iter()
                    .any(|(_, text)| text.contains(
                        "[message from your parent agent; answer with `dekopon agent message parent \"...\"`]\nwrap it up"
                    ))
            );
        }
        run("finished").await;
        let listing = tool_message(&writer, 7);
        assert!(
            listing.contains("[1] succeeded")
                && listing.contains(&format!("[{id} local-qwen \"review\"]")),
            "{listing}"
        );
        let path = format!("{MESSAGE_PATH}/{id}");
        let mut requests = vec![("POST", "/v1/subagents/local-qwen")];
        if granted {
            assert!(reviewer.prompt(2).iter().any(|(role, text)| {
                role == "tool" && text.contains("with a subagent ID from `jobs`")
            }));
            requests.extend([("POST", path.as_str()), ("POST", "/v1/arrivals/message/1")]);
        }
        serving.finish(&requests).await;
    }
}

type Step = Box<dyn FnOnce(&[(String, String)]) -> Result<AssistantTurn, InferenceError> + Send>;

#[derive(Default)]
pub(super) struct Steps {
    left: Mutex<VecDeque<Step>>,
    prompts: Mutex<Vec<Vec<(String, String)>>>,
}

impl Steps {
    pub(super) fn then(
        &self,
        step: impl FnOnce(&[(String, String)]) -> AssistantTurn + Send + 'static,
    ) -> &Self {
        self.left
            .lock()
            .push_back(Box::new(move |prompt| Ok(step(prompt))));
        self
    }

    pub(super) fn asked(&self) -> usize {
        self.prompts.lock().len()
    }

    fn prompt(&self, index: usize) -> Vec<(String, String)> {
        self.prompts.lock()[index].clone()
    }

    fn last(&self, index: usize) -> String {
        self.prompt(index).pop().unwrap().1
    }
}

struct Stepped(Arc<Steps>);

impl ModelFactory for Arc<Steps> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::new(Stepped(Arc::clone(self))))
    }
}

impl ChatModel for Stepped {
    fn complete(
        &self,
        messages: &[ModelMessage],
        _tools: &[ModelTool],
        _options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let prompt = messages
            .iter()
            .map(task_time::payload_message)
            .collect::<Vec<_>>();
        let step = self.0.left.lock().pop_front().expect("a scripted step");
        self.0.prompts.lock().push(prompt.clone());
        step(&prompt)
    }
}

fn wait_for(what: &str, reached: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !reached() {
        assert!(std::time::Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

const OFFER: &str = "The agent that started you can answer a question: `dekopon agent message parent \"...\"`. The answer comes at one of your next steps or not at all, and your time keeps running, so carry on with what you can]";

const NO_FILES: &str = "You can't see this chat's files, and a picture or file a command makes for the chat goes back with your answer";

const QUEUED_FOR_NEXT_STEP: &str = "question queued for your parent agent's next step (after any running script ends). If you finish before your parent reads it, the question is withdrawn. Put anything unresolved in your final answer.\n[exit code: 0]";

const QUEUED_FOR_NEXT_TURN: &str = "question queued for your parent agent's next turn. If you finish before your parent reads it, the question is withdrawn. Put anything unresolved in your final answer.\n[exit code: 0]";

const LOGS_POLICY: &str = include_str!("../../../../examples/providers/gateway-control/logs.cedar");

fn asking_policy() -> String {
    format!(
        "{}\n{}\n{LOGS_POLICY}",
        control_policy(),
        include_str!("../../../../examples/providers/gateway-control/message.cedar"),
    )
}

#[derive(Clone, Copy, Debug)]
enum ParentTurn {
    Running,
    Ended,
}

fn shown_command(prompt: &[(String, String)]) -> String {
    prompt
        .iter()
        .rev()
        .find_map(|(_, text)| {
            let (_, rest) = text.split_once("answer with `")?;
            let (command, _) = rest.split_once(" \"...\"`]\nwhich release?")?;
            Some(command.to_owned())
        })
        .unwrap_or_else(|| panic!("{prompt:?}"))
}

fn script_a_question(
    parent: ParentTurn,
    writer: &Arc<Steps>,
    reviewer: &Arc<Steps>,
    settled: impl Fn(usize) + Clone + Send + 'static,
) -> &'static str {
    writer.then(|_| {
        script_call("dekopon agent spawn --model local-qwen 'Write the release notes.' &")
    });
    let landed = match parent {
        ParentTurn::Running => {
            let asked = Arc::clone(reviewer);
            writer.then(move |_| {
                wait_for("the subagent asks", || asked.asked() == 2);
                script_call("true")
            });
            reviewer.then(|_| script_call("dekopon agent message parent 'which release?'"));
            QUEUED_FOR_NEXT_STEP
        }
        ParentTurn::Ended => {
            writer.then(|_| answer("Started."));
            let settled = settled.clone();
            reviewer.then(move |_| {
                settled(1);
                script_call("dekopon agent message parent 'which release?'")
            });
            "your parent agent is starting a turn with this\n[exit code: 0]"
        }
    };
    writer
        .then(|prompt| script_call(&format!("{} 'r-7313'", shown_command(prompt))))
        .then(move |_| match parent {
            ParentTurn::Running => answer("Told it."),
            ParentTurn::Ended => decline_reply(),
        })
        .then(|_| decline_reply())
        .then(|_| answer("Posted."));
    let reading = Arc::clone(writer);
    reviewer
            .then(move |_| {
                wait_for("the parent answers", || reading.asked() == 4);
                settled(1);
                script_call("true")
            })
            .then(|prompt| {
                let said = prompt
                    .iter()
                    .find_map(|(_, text)| text.strip_prefix("[message from your parent agent; answer with `dekopon agent message parent \"...\"`]\n"))
                    .expect("the parent's answer");
                answer(&format!("Notes for {said}."))
            });
    landed
}

async fn assert_replays_after_restart(
    broker: ResolvedBroker,
    journal: &Path,
    routes: &RoutingTable,
    mut inbound: InboundMessage,
    question: &str,
    answered: &str,
) {
    let later = ModelScript::new([answer("Yes.")]);
    let restarted = journaled_runner(
        broker,
        Arc::new(Models {
            writer: Arc::new(Arc::clone(&later)),
            reviewer: Arc::new(ModelScript::forbidden()),
        }),
        journal,
    );
    inbound.text = "Did it ask anything?".to_owned();
    let mut remembering = route(routes, "writer");
    remembering.memory_knobs = journal_route().memory_knobs;
    run_session(
        Arc::clone(&restarted),
        remembering,
        inbound,
        Arc::new(RecordingDriver::default()),
    )
    .await;
    restarted.thread_owner.drain().await;
    let stored = later.prompt(0);
    assert!(
        stored.iter().any(|(_, text)| text.contains(question)),
        "{stored:?}"
    );
    let commands = later.prompts.lock()[0]
        .iter()
        .filter_map(|message| match message {
            ModelMessage::Journal {
                message: dekopon_model::replay::ReplayMessage::Assistant { calls, .. },
            } => Some(calls),
            ModelMessage::Journal { .. }
            | ModelMessage::System { .. }
            | ModelMessage::User { .. }
            | ModelMessage::Assistant { .. }
            | ModelMessage::ToolResults { .. } => None,
        })
        .flatten()
        .map(|call| text_of(&call.arguments))
        .collect::<Vec<_>>();
    assert!(
        commands.iter().any(|command| command.contains(answered)),
        "{commands:?}"
    );
}

async fn assert_reaches_nobody_in_a_new_job_1(answered: String, inbound: &InboundMessage) {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let mut room = AskingRoom::open(directory.path(), &writer, &reviewer, "").await;
    room.inbound = inbound.clone();
    let (asked, told) = (Arc::clone(&reviewer), Arc::clone(&writer));
    let (address, retried) = (
        answered.split_whitespace().nth(3).unwrap().to_owned(),
        answered,
    );
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen 'Delete the old drafts?' &"))
        .then(move |_| {
            wait_for("the new subagent runs", || asked.asked() == 1);
            script_call(&retried)
        })
        .then(|_| answer("It has ended."))
        .then(|_| answer("Posted."));
    let settled = room.settled();
    reviewer
        .then(move |_| {
            wait_for("the old answer is sent", || told.asked() == 3);
            settled(1);
            script_call("true")
        })
        .then(|_| answer("Kept them."));
    room.converse(2).await;

    assert_eq!(
        writer.last(2),
        format!(
            "no subagent {address} of yours in this chat. Find the ID under the answer or in jobs\n[exit code: 1]"
        )
    );
    let read = reviewer.prompt(1);
    assert!(
        !read.iter().any(|(_, text)| text.contains("r-7313")),
        "{read:?}"
    );
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", &format!("/v1/arrivals/message/{address}")),
        ])
        .await;
}

struct AskingRoom {
    broker: ResolvedBroker,
    runner: Arc<SessionRunner>,
    routes: Arc<RoutingTable>,
    generation: CurrentGeneration,
    calls: Arc<LiveCalls>,
    serving: Serving,
    driver: Arc<RecordingDriver>,
    inbound: InboundMessage,
}

impl AskingRoom {
    async fn open(root: &Path, writer: &Arc<Steps>, reviewer: &Arc<Steps>, text: &str) -> Self {
        let mut inbound = message_from(SUBJECT, text);
        inbound.conversation = direct("second");
        Self::open_on(
            root,
            writer,
            reviewer,
            inbound,
            routes().await,
            &asking_policy(),
        )
        .await
    }

    async fn open_on(
        root: &Path,
        writer: &Arc<Steps>,
        reviewer: &Arc<Steps>,
        inbound: InboundMessage,
        routes: Arc<RoutingTable>,
        policy: &str,
    ) -> Self {
        let mounted = Mounted::with_policy(root, policy).await;
        let broker = mounted.broker.clone();
        let models = Arc::new(Models {
            writer: Arc::new(Arc::clone(writer)),
            reviewer: Arc::new(Arc::clone(reviewer)),
        });
        let runner = journaled_runner(broker, models, &root.join("journal"));
        Self::serve(mounted, runner, routes, Arc::default(), inbound)
    }

    async fn metered(root: &Path, writer: &Arc<Steps>, reviewer: Arc<dyn ModelFactory>) -> Self {
        let mounted = Mounted::with_policy(root, &asking_policy()).await;
        let models = Arc::new(Models {
            writer: Arc::new(Arc::clone(writer)),
            reviewer,
        });
        let runner = metered_runner(mounted.broker.clone(), models, "writer", 1_000_000);
        let mut inbound = message_from(SUBJECT, "Review");
        inbound.conversation = direct("second");
        Self::serve(mounted, runner, routes().await, Arc::default(), inbound)
    }

    fn serve(
        mounted: Mounted,
        runner: Arc<SessionRunner>,
        routes: Arc<RoutingTable>,
        calls: Arc<LiveCalls>,
        inbound: InboundMessage,
    ) -> Self {
        let children = Arc::new(Children::new(Arc::clone(&calls), &runner));
        let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        Self {
            broker: mounted.broker.clone(),
            runner,
            routes,
            serving: mounted.serve(&generation, &calls, children),
            generation,
            calls,
            driver: Arc::new(RecordingDriver::default()),
            inbound,
        }
    }

    async fn turn(&self, bound: &crate::routes::BoundRoute, inbound: InboundMessage) {
        run_session_serving(
            Arc::clone(&self.runner),
            bound.clone(),
            (inbound, Default::default()),
            Arc::clone(&self.driver) as Arc<dyn ChatDriver>,
            self.generation.load().serving(Some(&self.calls)),
            |_, _| None,
        )
        .await;
    }

    async fn turn_timing_out_at(
        &self,
        mut bound: crate::routes::BoundRoute,
        reviewer: &Steps,
        request: usize,
    ) {
        const WALL_LIMIT: Duration = Duration::from_secs(6);
        let started = std::time::Instant::now();
        bound.script_timeout = self.broker.frame.io_timeout / 2;
        let turn = self.turn(&bound, self.inbound.clone());
        tokio::pin!(turn);
        tokio::time::pause();
        tokio::select! {
            () = &mut turn => panic!("turn ended before helper request {request}"),
            () = yield_until("helper reached the held request", || {
                assert!(started.elapsed() < WALL_LIMIT, "missing helper request {request}");
                reviewer.asked() == request
            }) => {}
        }
        let remaining = self
            .calls
            .histories
            .only_live_child()
            .remaining(tokio::time::Instant::now().into_std())
            .unwrap();
        // The helper must finish draining before the script stops accepting its reply.
        tokio::time::advance(remaining + Duration::from_secs(3)).await;
        tokio::time::resume();
        tokio::time::timeout(WALL_LIMIT.saturating_sub(started.elapsed()), turn)
            .await
            .expect("turn finished after the helper timed out");
    }

    fn settled(&self) -> impl Fn(usize) + Clone + Send + 'static {
        let (runner, driver, inbound) = (
            Arc::clone(&self.runner),
            Arc::clone(&self.driver),
            self.inbound.clone(),
        );
        move |replies| {
            wait_for("the parent's turn ends", || {
                driver.replies().len() == replies && !runner.gate.has_session(&inbound)
            });
        }
    }

    async fn converse(&self, replies: usize) {
        let settled = self.settled();
        self.converse_with(Arc::clone(&self.driver) as Arc<dyn ChatDriver>, move || {
            settled(replies)
        })
        .await;
    }

    async fn converse_with(
        &self,
        driver: Arc<dyn ChatDriver>,
        done: impl FnOnce() + Send + 'static,
    ) {
        self.serve_until(driver, Some(self.inbound.clone()), done)
            .await;
    }

    async fn serve_until(
        &self,
        driver: Arc<dyn ChatDriver>,
        inbound: Option<InboundMessage>,
        done: impl FnOnce() + Send + 'static,
    ) {
        let gateway = Gateway::serving(
            Arc::clone(&self.runner),
            self.generation.clone(),
            Arc::default(),
            Arc::new(BTreeMap::from([(self.inbound.transport.clone(), driver)])),
        )
        .with_live_calls(Arc::clone(&self.calls));
        let (sender, receiver) = dekopon_concurrency::Queue::refusing("gateway.inbound", 8);
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let served =
            tokio::spawn(gateway.serve(receiver, shutdown_on(stopped), Duration::from_secs(5)));
        if let Some(message) = inbound {
            sender
                .try_send(TransportEvent::Message(Box::new(message)))
                .unwrap();
        }
        tokio::task::spawn_blocking(done).await.unwrap();
        stop.send(()).unwrap();
        assert!(matches!(
            served.await.unwrap(),
            crate::ServeOutcome::Shutdown
        ));
        self.runner.thread_owner.drain().await;
    }
}

fn helper_trace(
    script: String,
    reviewer: Arc<ModelScript>,
    helpers: usize,
) -> Vec<opentelemetry_sdk::trace::SpanData> {
    traced(async {
        let directory = temporary();
        let writer = Arc::new(Steps::default());
        writer
            .then(move |_| charged(script_call(&script), 10, 1))
            .then(|_| charged(answer("Done."), 20, 2));
        let room = AskingRoom::metered(directory.path(), &writer, Arc::new(reviewer)).await;
        let mut bound = route(&room.routes, "writer");
        bound.limits.max_capability_calls = 8;
        room.turn(&bound, room.inbound.clone()).await;
        room.runner.thread_owner.drain().await;
        room.serving
            .finish(&vec![("POST", "/v1/subagents/local-qwen"); helpers])
            .await;
        assert_eq!(room.driver.replies(), ["Done."]);
    })
}

fn assert_activity(
    spans: &[opentelemetry_sdk::trace::SpanData],
    name: &str,
    steps: i64,
    tools: i64,
    tokens: i64,
) {
    use super::message_traces::{field, summary};

    let root = spans.iter().find(|span| span.name == name).unwrap();
    let row = summary(root);
    let count = |kind: &str| {
        spans
            .iter()
            .filter(|span| {
                span.span_context.trace_id() == root.span_context.trace_id() && span.name == kind
            })
            .count() as i64
    };
    assert_eq!((count("prompt.step"), count("tool.call")), (steps, tools));
    assert_eq!(field(row, "summary.tokens"), Some(&tokens.into()));
    assert_eq!(field(row, "summary.failed_tool_calls"), Some(&0_i64.into()));
    assert_eq!(field(row, "summary.failed_commands"), Some(&0_i64.into()));
    assert_eq!(
        (
            field(row, "summary.steps"),
            field(row, "summary.tool_calls")
        ),
        (Some(&steps.into()), Some(&tools.into())),
        "{name}"
    );
}

#[test]
fn message_summary_counts_finished_helpers_without_renumbering_progress() {
    use super::message_traces::field;

    let reviewer = ModelScript::new([
        charged(script_call("false"), 40, 4),
        charged(answer("Check failed."), 50, 5),
    ]);
    let spans = helper_trace(SPAWN.to_owned(), reviewer, 1);
    let finished: Vec<_> = spans
        .iter()
        .flat_map(|span| span.events.iter())
        .filter(|event| {
            event.name == "gateway.progress" && field(event, "kind") == Some(&"finished".into())
        })
        .map(|event| field(event, "turns").unwrap())
        .collect();
    assert_eq!(finished, [&"2".into()]);
    assert_activity(&spans, "gateway.message", 4, 2, 132);
}

#[test]
fn job_summary_counts_finished_helpers_including_nested_work_only_in_the_job() {
    let reviewer = ModelScript::new([
        charged(script_call(SPAWN), 30, 3),
        charged(script_call("false"), 40, 4),
        charged(answer("Check failed."), 50, 5),
        charged(answer("Reviewed."), 60, 6),
    ]);
    let spans = helper_trace(format!("{SPAWN} & wait 1"), reviewer, 2);
    assert_activity(&spans, "gateway.message", 2, 1, 231);
    assert_activity(&spans, "gateway.job", 4, 2, 198);
}

#[test]
fn a_one_shot_conversation_id_reaches_the_helper_and_every_completion() {
    let spans = Messages::of(traced(async {
        let directory = temporary();
        let mounted = Mounted::new(directory.path()).await;
        let vendor = memory::vendor(vec![
            memory::router_call("spawn", SPAWN),
            memory::router_answer("Looks good."),
            memory::router_answer("Review passed."),
        ])
        .await;
        let runner = runner_with(
            mounted.broker.clone(),
            Arc::new(memory::Router::new(&vendor)),
            4,
        );
        let mut inbound = message_from(SUBJECT, "Review my change");
        inbound.conversation = direct("second");
        let room = AskingRoom::serve(mounted, runner, routes().await, Arc::default(), inbound);
        let mut bound = route(&room.routes, "writer");
        bound.memory = MemoryPolicy::OneShot;
        bound.memory_knobs = None;
        room.turn(&bound, room.inbound.clone()).await;
        room.serving
            .finish(&[("POST", "/v1/subagents/local-qwen")])
            .await;
        room.runner.thread_owner.drain().await;
        assert_eq!(room.driver.replies(), ["Review passed."]);
    }));
    let stem = ConversationKey::private(
        &"writer".parse().unwrap(),
        "dev",
        "second",
        &SUBJECT.parse().unwrap(),
    )
    .journal_stem();
    for (name, count) in [
        ("gateway.turn", 1),
        ("gateway.subagent", 1),
        ("model.complete", 3),
    ] {
        let runs = spans.named(name);
        assert_eq!(runs.len(), count, "{name}");
        for span in runs {
            assert_eq!(
                attribute(span, "gen_ai.conversation.id").as_deref(),
                Some(stem.as_str()),
                "{name}"
            );
        }
    }
}

#[test]
fn a_subagent_asks_its_parent_and_finishes_with_the_answer() {
    for parent in [ParentTurn::Running, ParentTurn::Ended] {
        let messages = Messages::of(traced(assert_asks_and_finishes(parent)));
        let sends = messages.sends();
        let said = |name: &str| {
            sends
                .iter()
                .map(|send| attribute(send, name))
                .collect::<Vec<_>>()
        };
        let asker = attribute(sends[0], "agent.message.from").unwrap();
        assert!(asker.starts_with('s'), "{asker}");
        let some = |values: [&str; 3]| values.map(|value| Some(value.to_owned()));
        assert_eq!(said("agent.message.from"), some([&asker, "turn", "turn"]));
        assert_eq!(said("agent.message.to"), some(["parent", &asker, &asker]));
        assert_eq!(said("agent.message.bytes"), some(["14", "6", "6"]));
        assert_eq!(
            said("agent.message.outcome"),
            some(["accepted", "accepted", "unavailable"])
        );
        assert_eq!(said("agent.message.receivers"), some(["1", "1", "0"]));
        let helpers = messages.named("gateway.subagent");
        assert_eq!(helpers.len(), 2);
        for helper in helpers {
            assert_eq!(
                attribute(helper, "prompt.max_steps"),
                Some(config::DEFAULT_MAX_STEPS.to_string())
            );
            assert_eq!(
                attribute(helper, "prompt.max_capability_calls"),
                Some(config::DEFAULT_MAX_CAPABILITY_CALLS.to_string())
            );
            assert!(
                messages
                    .named("prompt.step")
                    .iter()
                    .any(|step| step.parent_span_id == helper.span_context.span_id())
            );
        }
        assert!(messages.named("prompt.session").is_empty());
        for (send, reader) in
            sends
                .iter()
                .zip([Some("gateway.turn"), Some("gateway.subagent"), None])
        {
            assert_eq!(messages.parent(send), Some("http.request"), "{parent:?}");
            assert_eq!(
                messages.reads(send),
                reader
                    .map(|span| ("read".to_owned(), Some(span)))
                    .as_slice(),
                "{parent:?}"
            );
        }
        assert_ne!(
            sends[0].span_context.trace_id(),
            sends[1].span_context.trace_id(),
            "{parent:?}: the turn that answers keeps a trace of its own"
        );
        messages.assert_leave_out("which release?");
        messages.assert_leave_out("r-7313");
    }
}

async fn assert_asks_and_finishes(parent: ParentTurn) {
    {
        let directory = temporary();
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let room = AskingRoom::open(
            directory.path(),
            &writer,
            &reviewer,
            "Write the notes. The release is r-7313.",
        )
        .await;
        let landed = script_a_question(parent, &writer, &reviewer, room.settled());
        room.converse(2).await;

        let opening = reviewer.last(0);
        assert!(opening.starts_with("Write the release notes."), "{opening}");
        assert!(opening.ends_with(OFFER), "{opening}");
        assert!(opening.contains(NO_FILES), "{opening}");
        assert!(!opening.contains("r-7313"), "{opening}");
        let told = reviewer.prompt(1);
        assert!(
            told.iter()
                .any(|(role, text)| role == "tool" && text == landed),
            "{parent:?} {told:?}"
        );
        let shown = shown_command(&writer.prompt(2));
        let address = shown.strip_prefix("dekopon agent message ").unwrap();
        assert!(address.starts_with('s'), "{address}");
        let question = format!(
            "[message from your subagent {address}; answer with `{shown} \"...\"`]\nwhich release?"
        );
        assert!(
            writer
                .prompt(2)
                .iter()
                .any(|(_, text)| text.ends_with(&question)),
            "{:?}",
            writer.prompt(2)
        );
        assert_eq!(
            writer.last(3),
            format!("{address} accepted the message for its next step\n[exit code: 0]")
        );
        let finished = writer.last(4);
        assert!(finished.contains("Notes for r-7313."), "{finished}");
        let refused = writer.last(5);
        assert!(
            refused.starts_with("dekopon: no tool by that name is offered."),
            "{refused}"
        );
        let first = match parent {
            ParentTurn::Running => "Told it.",
            ParentTurn::Ended => "Started.",
        };
        assert_eq!(room.driver.replies(), [first, "Posted."]);
        let answered = format!("{shown} 'r-7313'");

        assert_replays_after_restart(
            room.broker,
            &directory.path().join("journal"),
            &room.routes,
            room.inbound.clone(),
            &question,
            &answered,
        )
        .await;
        assert_reaches_nobody_in_a_new_job_1(answered, &room.inbound).await;
        room.serving
            .finish(&[
                ("POST", "/v1/subagents/local-qwen"),
                ("POST", "/v1/arrivals/message/parent"),
                ("POST", &format!("/v1/arrivals/message/{address}")),
            ])
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subagent_that_outlives_its_parents_turn_still_holds_a_stop() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Write the notes.").await;
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen 'Write them.' &"))
        .then(|_| answer("Started."))
        .then(|_| answer("Posted."));
    let (seen, running) = std::sync::mpsc::channel();
    let (settled, runner) = (room.settled(), Arc::clone(&room.runner));
    reviewer.then(move |_| {
        settled(1);
        let (turns, jobs) = (runner.gate.activity(), runner.jobs.activity());
        seen.send((turns.running, jobs.running)).unwrap();
        answer("Notes.")
    });
    room.converse(2).await;
    assert_eq!(running.recv().unwrap(), (0, 1));
    assert_eq!(room.runner.jobs.activity().running, 0);
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen")])
        .await;
}

const NOBODY_ANSWERED: &str =
    "[gateway: nobody answered your question; put it in your final answer]";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subagent_is_told_when_the_turn_that_read_its_question_did_not_answer() {
    fn failing() -> AssistantTurn {
        let mut turn = decline_reply();
        turn.tool_calls = vec![turn.tool_calls[0].clone(); 200];
        turn
    }
    for (ending, posts) in [(decline_reply as fn() -> AssistantTurn, 1), (failing, 2)] {
        let directory = temporary();
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Write the notes.").await;
        writer
            .then(|_| script_call("dekopon agent spawn --model local-qwen 'Write them.' &"))
            .then(|_| answer("Started."))
            .then(|prompt| script_call(&format!("{} 'r-7313'", shown_command(prompt))))
            .then(|_| decline_reply())
            .then(move |_| ending())
            .then(|_| answer("Posted."));
        let after = |steps, replies, turn: fn() -> AssistantTurn| {
            let (settled, writer) = (room.settled(), Arc::clone(&writer));
            move |_: &[(String, String)]| {
                wait_for("the parent reads the question", || writer.asked() == steps);
                settled(replies);
                turn()
            }
        };
        reviewer
            .then(after(2, 1, || {
                script_call("dekopon agent message parent 'which release?'")
            }))
            .then(after(4, 1, || {
                script_call("dekopon agent message parent 'who signs?'")
            }))
            .then(after(5, posts, || script_call("true")))
            .then(|_| answer("Who signs?"));
        room.converse(posts + 1).await;

        // The second question's notice can arrive before the subagent's next step, so only the
        // count tells whether the answered question brought one too.
        let read = reviewer.prompt(3);
        let told = read.iter().filter(|(_, text)| text == NOBODY_ANSWERED);
        assert_eq!(told.count(), 1, "{read:?}");
        assert_eq!(room.driver.replies().len(), posts + 1);
        let answered = shown_command(&writer.prompt(2)).replace("dekopon agent", "/v1/arrivals");
        let answered = answered.replace(' ', "/");
        room.serving
            .finish(&[
                ("POST", "/v1/subagents/local-qwen"),
                ("POST", "/v1/arrivals/message/parent"),
                ("POST", &answered),
                ("POST", "/v1/arrivals/message/parent"),
            ])
            .await;
    }
}

#[derive(Clone, Copy, Debug)]
enum Joins {
    Result,
    Post,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_or_a_post_read_inside_the_questions_turn_still_gets_a_reply() {
    for joins in [Joins::Result, Joins::Post] {
        let directory = temporary();
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Write the notes.").await;
        let (gate, mut post) = (room.runner.gate.clone(), room.inbound.clone());
        let bound = route(&room.routes, "writer");
        post.text = "And the date?".to_owned();
        writer
            .then(|_| script_call("dekopon agent spawn --model local-qwen 'Write them.' &"))
            .then(|_| answer("Started."))
            .then(move |_| {
                match joins {
                    Joins::Result => {
                        wait_for("the result waits", || gate.has_waiting(&post));
                    }
                    Joins::Post => assert!(matches!(
                        gate.admit(&bound, post, Dispositions::new(Vec::new())),
                        Admit::Steered
                    )),
                }
                script_call("true")
            })
            .then(|_| decline_reply())
            .then(|_| answer("Replied."));
        let settled = room.settled();
        reviewer.then({
            let settled = settled.clone();
            move |_| {
                settled(1);
                script_call("dekopon agent message parent 'which release?'")
            }
        });
        let replies = match joins {
            Joins::Result => {
                let reading = Arc::clone(&writer);
                reviewer.then(move |_| {
                    wait_for("the question's turn starts", || reading.asked() == 3);
                    answer("Notes.")
                });
                2
            }
            Joins::Post => {
                writer.then(|_| answer("Posted."));
                reviewer.then(move |_| {
                    settled(2);
                    answer("Notes.")
                });
                3
            }
        };
        room.converse(replies).await;

        assert_eq!(
            writer.last(4),
            "This turn requires a reply. No tool calls from this step ran.",
            "{joins:?}"
        );
        assert_eq!(room.driver.replies()[1], "Replied.");
        room.serving
            .finish(&[
                ("POST", "/v1/subagents/local-qwen"),
                ("POST", "/v1/arrivals/message/parent"),
            ])
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_question_sent_while_the_script_waits_for_another_subagent_is_read_after_it() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Write the notes.").await;
    let settled = room.settled();
    writer
        .then(|_| {
            script_call(
                "dekopon agent spawn --model local-qwen 'Draft the fixes.' &\ndekopon agent spawn --model local-qwen 'Draft the features.' &\nwait 1; echo script ended",
            )
        })
        .then(|_| answer("Started."))
        .then(|_| answer("Posted."));
    let opening = || {
        let (asked, jobs) = (Arc::clone(&reviewer), Arc::clone(&room.runner.jobs));
        move |prompt: &[(String, String)]| {
            if prompt.last().unwrap().1.starts_with("Draft the fixes.") {
                wait_for("the other subagent asks", || asked.asked() == 3);
                return answer("Fixes drafted.");
            }
            wait_for("the script waits for the first subagent", || {
                asked.asked() == 2 && jobs.waiting_for(dekopon_process::JobId::new(1))
            });
            script_call("dekopon agent message parent 'which release?'")
        }
    };
    reviewer.then(opening()).then(opening()).then(move |_| {
        settled(1);
        answer("Which release?")
    });
    room.converse(2).await;

    assert_eq!(reviewer.last(2), QUEUED_FOR_NEXT_STEP);
    let after = writer.prompt(1);
    let ended = after
        .iter()
        .position(|(role, text)| role == "tool" && text.contains("script ended"))
        .unwrap_or_else(|| panic!("{after:?}"));
    assert!(
        shown_command(&after[ended + 1..]).starts_with("dekopon agent message s"),
        "{after:?}"
    );
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/arrivals/message/parent"),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jobs_and_the_id_hint_show_the_first_words_of_indented_tasks() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Check both.").await;
    let index = format!("{}Check the index", " ".repeat(40));
    let preview = format!("Translate {}", "界".repeat(30));
    let translation = format!("\n\t{preview} into English");
    let script = format!(
        "{{ dekopon agent spawn --model local-qwen '{index}'; dekopon agent spawn --model local-qwen '{translation}'; }} & wait 1"
    );
    writer
        .then(move |_| script_call(&script))
        .then(|_| script_call("jobs"))
        .then(|_| script_call("dekopon agent message 1 'report back'"))
        .then(|_| answer("Done."));
    reviewer
        .then(|_| answer("Checked."))
        .then(|_| answer("Translated."));
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 8;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/arrivals/message/1"),
        ])
        .await;

    let wait = writer.last(1);
    let listing = writer.last(2);
    let hint = writer.last(3);
    let mut reports = wait.lines().filter(|line| line.contains(" completed · "));
    for (i, (task, head)) in [(index, "Check the index"), (translation, preview.as_str())]
        .into_iter()
        .enumerate()
    {
        assert!(
            reviewer
                .last(i)
                .starts_with(&format!("{task}\n\n[gateway:"))
        );
        let id = run_id(reports.next().expect("a report for each helper"));
        assert!(
            listing.contains(&format!("[{id} local-qwen {head:?}]")),
            "{listing}"
        );
        assert!(hint.contains(&format!("{id} {head:?}")), "{hint}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_reaches_only_the_subagent_that_asked_in_a_job_with_two() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Write the notes.").await;
    writer
        .then(|_| {
            script_call(
                "dekopon agent spawn --model local-qwen 'Draft the fixes.' | dekopon agent spawn --model local-qwen 'Draft the features.' <<EOF &\nv2\nEOF",
            )
        })
        .then(|_| answer("Started."))
        .then(|prompt| {
            let shown = shown_command(prompt);
            script_call(&format!(
                "{shown} 'yes, r-7313'\ndekopon agent message 1 'be brief'\ndekopon agent message 3.1 'old address'\ndekopon agent message 0 'old parent'"
            ))
        })
        .then(|_| answer("Told it."))
        .then(|_| answer("Posted."));
    let (settled, told) = (room.settled(), Arc::clone(&writer));
    let (opened, heard) = (Arc::clone(&reviewer), Arc::new(Mutex::new(Vec::new())));
    for _ in 0..5 {
        let (settled, told) = (settled.clone(), Arc::clone(&told));
        let (opened, heard) = (Arc::clone(&opened), Arc::clone(&heard));
        reviewer.then(move |prompt| {
            let asker = prompt
                .iter()
                .any(|(_, text)| text.starts_with("Draft the fixes."));
            let results = prompt.iter().filter(|(role, _)| role == "tool").count();
            match (asker, results) {
                (true, 0) => {
                    wait_for("both subagents run", || opened.asked() == 2);
                    settled(1);
                    script_call("dekopon agent message parent 'which release?'")
                }
                (true, 1) | (false, 0) => {
                    wait_for("the parent answers", || told.asked() == 4);
                    script_call("true")
                }
                (true | false, _) => {
                    heard.lock().push((asker, prompt.to_vec()));
                    answer("Drafted.")
                }
            }
        });
    }
    room.converse(3).await;

    let sent = writer.last(3);
    let shown = shown_command(&writer.prompt(2));
    let address = shown.strip_prefix("dekopon agent message ").unwrap();
    assert!(
        sent.starts_with(&format!(
            "{address} accepted the message for its next step\n"
        )),
        "{sent}"
    );
    assert!(
        sent.contains(&format!("{address} \"Draft the fixes.\""))
            && sent.contains("\"Draft the features.\"")
            && sent.contains("message one by its ID"),
        "{sent}"
    );
    assert!(
        sent.contains("dekopon agent message s7") && sent.contains("dekopon agent message parent"),
        "{sent}"
    );
    let heard = std::mem::take(&mut *heard.lock());
    assert_eq!(heard.len(), 2);
    for (asker, prompt) in &heard {
        let says = |said: &str| prompt.iter().any(|(_, text)| text.contains(said));
        assert_eq!(says("yes, r-7313"), *asker, "{prompt:?}");
        assert!(
            !says("be brief") && !says("old address") && !says("old parent"),
            "{prompt:?}"
        );
    }
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/arrivals/message/parent"),
            ("POST", &format!("/v1/arrivals/message/{address}")),
            ("POST", "/v1/arrivals/message/1"),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killing_one_subagent_stops_its_work_leaves_its_sibling_and_allows_pickup() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Check both.").await;
    fn target(listing: &str) -> &str {
        listing
            .split('[')
            .find(|entry| entry.starts_with('s') && entry.contains("Check tests."))
            .and_then(|entry| entry.split_whitespace().next())
            .unwrap_or_else(|| panic!("{listing}"))
    }
    let opened = Arc::clone(&reviewer);
    writer
        .then(|_| script_call("{ dekopon agent spawn --model local-qwen 'Check docs.' >&2 | dekopon agent spawn --model local-qwen 'Check tests.' <<EOF\nv2\nEOF\necho continued=$?\n} &"))
        .then(move |_| {
            wait_for("the sibling and nested subagent run", || opened.asked() == 3);
            script_call("jobs")
        })
        .then(|prompt| {
            let id = target(&prompt.last().unwrap().1);
            script_call(&format!("kill {id}; echo killed=$?; wait 1; echo waited=$?; kill {id}; echo again=$?"))
        })
        .then(|prompt| {
            let listing = prompt.iter().find(|(role, text)| role == "tool" && text.contains("Check tests.")).unwrap();
            script_call(&format!("dekopon agent message {} resume", target(&listing.1)))
        })
        .then(|_| answer("Done."));
    for _ in 0..3 {
        let jobs = Arc::clone(&room.runner.jobs);
        let owner = crate::jobs::JobOwner::of(&room.inbound);
        reviewer.then(move |prompt| {
            let task = &prompt.last().unwrap().1;
            if task.starts_with("Check docs.") {
                wait_for("the nested subagent stops", || {
                    jobs.list(&owner)[0].subagents.iter().any(|child| {
                        child.details.task == "Nested." && child.details.remaining.is_none()
                    })
                });
                answer("Docs checked.")
            } else if task.starts_with("Check tests.") {
                script_call("dekopon agent spawn --model local-qwen 'Nested.'")
            } else {
                assert!(task.starts_with("Nested."), "{task}");
                script_call("sleep 30")
            }
        });
    }
    reviewer.then(|prompt| {
        assert!(
            prompt
                .iter()
                .any(|(_, text)| text.starts_with("Check tests.")),
            "{prompt:?}"
        );
        assert!(prompt.last().unwrap().1.ends_with("resume"), "{prompt:?}");
        answer("Tests resumed.")
    });
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 8;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    let listing = writer.last(2);
    let id = target(&listing);
    let result = writer.last(3);
    for expected in [
        "killed=0",
        "Docs checked.",
        &format!("subagent {id} stopped."),
        "continued=1",
        "waited=0",
        &format!("subagent {id} already stopped."),
        "again=1",
    ] {
        assert!(result.contains(expected), "{expected} in {result}");
    }
    assert!(
        writer.last(4).contains("Tests resumed."),
        "{}",
        writer.last(4)
    );
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", &format!("{MESSAGE_PATH}/{id}")),
        ])
        .await;
}

#[test]
fn a_question_waiting_behind_a_results_turn_goes_when_its_subagent_ends() {
    let messages = Messages::of(traced(assert_a_waiting_question_goes()));
    let sends = messages.sends();
    assert_eq!(sends.len(), 1);
    assert_eq!(
        attribute(sends[0], "agent.message.outcome").as_deref(),
        Some("accepted")
    );
    assert_eq!(
        messages.reads(sends[0]),
        [("unread".to_owned(), Some("transport.receive"))]
    );
}

async fn assert_a_waiting_question_goes() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Write the notes.").await;
    let (ended, asked) = (Arc::clone(&reviewer), Arc::clone(&writer));
    writer
        .then(|_| {
            script_call(
                "dekopon agent spawn --model local-qwen 'Check the build.' &\n{ dekopon agent spawn --model local-qwen 'Draft the notes.'; dekopon agent spawn --model local-qwen 'Proofread them.'; } &",
            )
        })
        .then(|_| answer("Started."))
        .then(move |_| {
            wait_for("the next subagent of the job runs", || ended.asked() == 4);
            answer("The build is fine.")
        })
        .then(|_| answer("Posted."));
    for _ in 0..4 {
        let (settled, asked) = (room.settled(), Arc::clone(&asked));
        reviewer.then(move |prompt| {
            let opened = |task: &str| prompt.iter().any(|(_, text)| text.starts_with(task));
            if opened("Check the build.") {
                settled(1);
                return answer("It builds.");
            }
            if opened("Proofread them.") {
                settled(2);
                return answer("Proofread.");
            }
            if prompt.last().unwrap().0 == "tool" {
                return answer("Drafted.");
            }
            wait_for("the result's turn runs", || asked.asked() == 3);
            script_call("dekopon agent message parent 'which release?'")
        });
    }
    room.converse(3).await;

    assert!(
        reviewer
            .prompts
            .lock()
            .iter()
            .flatten()
            .any(|(role, text)| role == "tool" && text == QUEUED_FOR_NEXT_TURN),
        "the question waited"
    );
    {
        let prompts = writer.prompts.lock();
        assert_eq!(prompts.len(), 4);
        assert!(
            !prompts
                .iter()
                .flatten()
                .any(|(_, text)| text.contains("which release?")),
            "{prompts:?}"
        );
    }
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/arrivals/message/parent"),
            ("POST", "/v1/subagents/local-qwen"),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subagent_nobody_can_answer_is_refused_and_never_offered_a_question() {
    let directory = temporary();
    let mounted = Mounted::with_policy(directory.path(), &asking_policy()).await;
    let ask = || script_call("dekopon agent message parent 'which release?'");
    let writer = ModelScript::new([
        script_call("dekopon agent spawn --model local-qwen foreground"),
        script_call("dekopon agent spawn --model local-qwen background &"),
        answer("Started."),
    ]);
    let reviewer = ModelScript::new([
        ask(),
        answer("Which release?"),
        script_call("dekopon agent spawn --model local-qwen nested"),
        ask(),
        answer("Which release?"),
        answer("It needs the release."),
    ]);
    let runner = runner_with(
        mounted.broker.clone(),
        Arc::new(Models {
            writer: Arc::new(Arc::clone(&writer)),
            reviewer: Arc::new(Arc::clone(&reviewer)),
        }),
        1,
    );
    let calls = Arc::new(LiveCalls::default());
    let children = Arc::new(Children::new(Arc::clone(&calls), &runner));
    let routes = routes().await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let serving = mounted.serve(&generation, &calls, children);
    let mut inbound = message_from(SUBJECT, "Write the notes.");
    inbound.conversation = direct("second");
    let owner = crate::jobs::JobOwner::of(&inbound);
    run_session_serving(
        Arc::clone(&runner),
        route(&routes, "writer"),
        (inbound, Default::default()),
        Arc::new(RecordingDriver::default()),
        generation.load().serving(Some(&calls)),
        |_, _| None,
    )
    .await;
    jobs_e2e::until(Duration::from_secs(20), || {
        runner
            .jobs
            .list(&owner)
            .iter()
            .all(|row| matches!(row.state, dekopon_process::JobState::Finished { .. }))
    })
    .await;
    runner.thread_owner.drain().await;

    let refusal = "the script that started you is waiting for you to finish; put this in your final answer\n[exit code: 1]";
    for (opening, offered, asked) in [(0, false, Some(1)), (2, true, None), (3, false, Some(4))] {
        let (_, text) = reviewer.prompt(opening).pop().unwrap();
        assert_eq!(text.ends_with(OFFER), offered, "{text}");
        assert_eq!(
            text.contains("dekopon agent message parent"),
            offered,
            "{text}"
        );
        if let Some(asked) = asked {
            assert_eq!(tool_message(&reviewer, asked), refusal);
        }
    }
    serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/arrivals/message/parent"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/arrivals/message/parent"),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subagent_with_no_calls_left_is_never_told_to_ask() {
    for (calls_allowed, offered) in [(1, false), (2, true)] {
        let directory = temporary();
        let mounted = Mounted::with_policy(directory.path(), &asking_policy()).await;
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        writer.then(|_| script_call("dekopon agent spawn --model local-qwen 'Write the notes.' &"));
        let (told, parent) = (Arc::clone(&reviewer), Arc::clone(&writer));
        if offered {
            writer
                .then(move |_| {
                    wait_for("the subagent starts", || told.asked() == 1);
                    script_call("jobs")
                })
                .then(|prompt| {
                    let id = run_id(&prompt.last().unwrap().1);
                    script_call(&format!("dekopon agent message {id} 'be brief'"))
                });
            reviewer.then(move |_| {
                wait_for("the parent's message lands", || parent.asked() == 4);
                answer("Draft.")
            });
        }
        writer.then(|_| answer("Started."));
        reviewer.then(|_| answer("Notes."));
        let runner = runner_with(
            mounted.broker.clone(),
            Arc::new(Models {
                writer: Arc::new(Arc::clone(&writer)),
                reviewer: Arc::new(Arc::clone(&reviewer)),
            }),
            1,
        );
        let calls = Arc::new(LiveCalls::default());
        let children = Arc::new(Children::new(Arc::clone(&calls), &runner));
        let routes = routes().await;
        let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        let serving = mounted.serve(&generation, &calls, children);
        let mut inbound = message_from(SUBJECT, "Write the notes.");
        inbound.conversation = direct("second");
        let mut bound = route(&routes, "writer");
        bound.limits.max_capability_calls = calls_allowed;
        run_session_serving(
            Arc::clone(&runner),
            bound,
            (inbound, Default::default()),
            Arc::new(RecordingDriver::default()),
            generation.load().serving(Some(&calls)),
            |_, _| None,
        )
        .await;
        runner.thread_owner.drain().await;

        let opening = reviewer.last(0);
        assert!(opening.starts_with("Write the notes."), "{opening}");
        assert_eq!(opening.ends_with(OFFER), offered, "{opening}");
        assert_eq!(opening.contains("message parent"), offered, "{opening}");
        let mut requests = vec![("POST", "/v1/subagents/local-qwen")];
        let path;
        if offered {
            let listing = writer.last(2);
            let id = run_id(&listing);
            path = format!("{MESSAGE_PATH}/{id}");
            requests.push(("POST", &path));
            assert_eq!(
                writer.last(3),
                format!("{id} accepted the message for its next step\n[exit code: 0]")
            );
            let header = reviewer.last(1);
            assert!(
                header.starts_with("[message from your parent agent]\nbe brief"),
                "{header}"
            );
        }
        serving.finish(&requests).await;
    }
}

fn costing(mut turn: AssistantTurn, dollars: f64) -> AssistantTurn {
    turn.usage = Some(ModelUsage {
        cost: Cost::from_dollars(dollars),
        ..ModelUsage::default()
    });
    turn
}

struct Priced {
    case: &'static str,
    script: &'static str,
    helper: Vec<AssistantTurn>,
    helper_outlives_turn: bool,
    line: &'static str,
}

#[derive(Debug, PartialEq)]
enum SpawnFailure {
    MissingToolResult(&'static str),
    Tool(&'static str, String),
    ReviewerRequests {
        case: &'static str,
        expected: usize,
        actual: usize,
    },
    Job(
        &'static str,
        Result<dekopon_shell::JobWait, dekopon_shell::JobRefusal>,
    ),
    ReviewerTimedOut(&'static str),
}

fn check_spawn(
    case: &'static str,
    prompt: &[(String, String)],
    reviewer: &Steps,
    expected: usize,
    background: Option<(&crate::jobs::Jobs, &crate::jobs::JobOwner)>,
) -> Result<(), SpawnFailure> {
    let (_, tool) = prompt
        .iter()
        .rfind(|(role, _)| role == "tool")
        .ok_or(SpawnFailure::MissingToolResult(case))?;
    if let Some((jobs, owner)) = background {
        if tool != "[1]\n[exit code: 0]" {
            return Err(SpawnFailure::Tool(case, tool.clone()));
        }
        let deadline = Instant::now() + Duration::from_secs(20);
        let job = jobs
            .wait(owner, &[dekopon_process::JobId::new(1)], &|| {
                reviewer.asked() == 0 && Instant::now() < deadline
            })
            .pop()
            .unwrap();
        return match job {
            Ok(dekopon_shell::JobWait::Interrupted) if reviewer.asked() > 0 => Ok(()),
            Ok(dekopon_shell::JobWait::Interrupted) => Err(SpawnFailure::ReviewerTimedOut(case)),
            other => Err(SpawnFailure::Job(case, other)),
        };
    }

    let prompts = reviewer.prompts.lock();
    for (_, result) in prompts
        .iter()
        .flatten()
        .chain(prompt)
        .filter(|(role, _)| role == "tool")
    {
        if !result.lines().any(|line| line == "[exit code: 0]") || !result.contains(" completed · ")
        {
            return Err(SpawnFailure::Tool(case, result.clone()));
        }
    }
    if prompts.len() != expected {
        return Err(SpawnFailure::ReviewerRequests {
            case,
            expected,
            actual: prompts.len(),
        });
    }
    Ok(())
}

struct AfterTool {
    writer: Arc<Steps>,
    reviewer: Arc<Steps>,
}

impl ModelFactory for AfterTool {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        wait_for("the writer receives the job id", || {
            self.writer.asked() >= 2
        });
        self.reviewer.build_bound(model, runtime, cancel)
    }
}

impl Priced {
    async fn assert_line_and_silent_next_prompt(self) -> Result<(), SpawnFailure> {
        let Self {
            case,
            script,
            helper,
            helper_outlives_turn,
            line,
        } = self;
        let directory = temporary();
        let mounted = Mounted::new(directory.path()).await;
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let requests = helper.len();
        let spawns = 1 + helper
            .iter()
            .filter(|turn| !turn.tool_calls.is_empty())
            .count();
        for turn in helper {
            let asked = Arc::clone(&writer);
            reviewer.then(move |_| {
                if helper_outlives_turn {
                    wait_for("the next turn asks", || asked.asked() == 3);
                }
                turn
            });
        }
        let mut runner = journaled_runner(
            mounted.broker.clone(),
            Arc::new(Models {
                writer: Arc::new(Arc::clone(&writer)),
                reviewer: if helper_outlives_turn {
                    Arc::new(AfterTool {
                        writer: Arc::clone(&writer),
                        reviewer: Arc::clone(&reviewer),
                    })
                } else {
                    Arc::new(Arc::clone(&reviewer))
                },
            }),
            &directory.path().join("journal"),
        );
        let store = crate::store::DurableStore::acquire(&crate::store::DurableSettings {
            path: directory.path().join("settings.sqlite"),
            sync: crate::store::SyncMode::Normal,
        })
        .unwrap()
        .store;
        store
            .patch_settings(
                &"alice".parse().unwrap(),
                &"writer".parse().unwrap(),
                serde_json::from_value(json!({"set":{"footer":["steps","cost"]}})).unwrap(),
            )
            .unwrap();
        Arc::get_mut(&mut runner).unwrap().durable = Some(store);
        let calls = Arc::new(LiveCalls::default());
        let children = Arc::new(Children::new(Arc::clone(&calls), &runner));
        let routes = routes().await;
        let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        let serving = mounted.serve(&generation, &calls, children);
        let mut bound = route(&routes, "writer");
        bound.memory_knobs = journal_route().memory_knobs;
        let http = spawn_http_mock(slack_handler(Vec::new()));
        let driver = slack(&http.base).driver();
        let message = |id: &str, text: &str| {
            let mut inbound = message_from(SUBJECT, text);
            inbound.transport_kind = dekopon_broker_protocol::ChatTransportKind::Slack;
            inbound.message_id = MessageId::Native(id.into());
            inbound.conversation = direct("d0123abc");
            inbound.conversation.container = Some("t0123abc".into());
            inbound.reply = ReplyTarget::Slack {
                channel: "d0123abc".into(),
                thread_ts: None,
            };
            inbound
        };
        let run = |inbound| {
            run_session_serving(
                Arc::clone(&runner),
                bound.clone(),
                (inbound, Default::default()),
                Arc::clone(&driver),
                generation.load().serving(Some(&calls)),
                |_, _| None,
            )
        };
        let first = message("1700000000.000001", "Review this.");
        let owner = crate::jobs::JobOwner::of(&first);
        let jobs = Arc::clone(&runner.jobs);
        let started = Arc::clone(&reviewer);
        let (report, mut checked) = tokio::sync::oneshot::channel();
        writer
            .then(move |_| costing(script_call(script), 0.01))
            .then(move |prompt| {
                let job = helper_outlives_turn.then_some((jobs.as_ref(), &owner));
                report
                    .send(check_spawn(case, prompt, &started, requests, job))
                    .unwrap();
                costing(answer("Reviewed."), 0.02)
            })
            .then(|_| answer("You're welcome."));
        run(first).await;
        if let Err(failure) = checked
            .try_recv()
            .unwrap_or_else(|error| panic!("{case}: missing writer response: {error}"))
        {
            serving.stop().await;
            return Err(failure);
        }
        run(message("1700000000.000002", "Thanks.")).await;
        runner.thread_owner.drain().await;
        let posts = http
            .calls()
            .into_iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(posts.len(), 2, "{case}");
        assert_eq!(
            posts[0]["blocks"][1]["elements"][0]["text"],
            format!("› 1 step · {line}"),
            "{case}"
        );
        assert_eq!(posts[1]["blocks"].as_array().unwrap().len(), 1, "{case}");
        for asked in [&writer, &reviewer] {
            for prompt in &*asked.prompts.lock() {
                assert!(
                    prompt
                        .iter()
                        .all(|(_, text)| !text.contains("$0.") && !text.contains("subagents")),
                    "{case}: {prompt:?}"
                );
            }
        }
        assert!(
            writer
                .prompt(2)
                .iter()
                .any(|(_, text)| text.contains("Reviewed.")),
            "{case}"
        );
        serving
            .finish(&vec![("POST", "/v1/subagents/local-qwen"); spawns])
            .await;
        Ok(())
    }
}

const SPAWN: &str = "dekopon agent spawn --model local-qwen review";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_denied_helper_reports_the_cost_case_and_tool_failure_even_when_the_script_succeeds() {
    let failure = Priced {
        case: "denied background",
        script: "dekopon agent spawn --model second-model review & wait; true",
        helper: vec![answer("Fine.")],
        helper_outlives_turn: false,
        line: "$0.03+",
    }
    .assert_line_and_silent_next_prompt()
    .await
    .unwrap_err();
    assert_eq!(
        failure,
        SpawnFailure::Tool(
            "denied background",
            format!(
                "[1]\n{ACTION}: denied: a rule here refuses POST /v1/subagents/second-model\nrun `dekopon agent models` to see what you can use\n[failed, script continued: job 1 exit 126]\n[exit code: 0]"
            )
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_answer_line_adds_every_helpers_cost_and_the_next_request_never_sees_it() {
    for (case, script, helper, line) in [
        (
            "foreground",
            SPAWN,
            vec![costing(answer("Fine."), 0.09)],
            "$0.12, subagents $0.09",
        ),
        (
            "background wait",
            "dekopon agent spawn --model local-qwen review & wait",
            vec![costing(answer("Fine."), 0.09)],
            "$0.12, subagents $0.09",
        ),
        (
            "nested",
            SPAWN,
            vec![
                costing(script_call(SPAWN), 0.04),
                costing(answer("Nested."), 0.03),
                costing(answer("Fine."), 0.02),
            ],
            "$0.12, subagents $0.09",
        ),
        ("unpriced helper", SPAWN, vec![answer("Fine.")], "$0.03+"),
        (
            "unpriced nested helper",
            SPAWN,
            vec![
                costing(script_call(SPAWN), 0.04),
                answer("Nested."),
                costing(answer("Fine."), 0.05),
            ],
            "$0.12+, subagents $0.09+",
        ),
    ] {
        Priced {
            case,
            script,
            helper,
            helper_outlives_turn: false,
            line,
        }
        .assert_line_and_silent_next_prompt()
        .await
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_helper_still_working_is_left_out_and_the_line_says_so_far() {
    Priced {
        case: "still working",
        script: "dekopon agent spawn --model local-qwen review &",
        helper: vec![costing(answer("Fine."), 0.09)],
        helper_outlives_turn: true,
        line: "$0.03, subagents so far $0.00",
    }
    .assert_line_and_silent_next_prompt()
    .await
    .unwrap();
}

pub(super) fn git_file(directory: &Path, path: &str) -> ConfigFile {
    let output = std::process::Command::new("git")
        .args(["hash-object", "--no-filters"])
        .arg(directory.join(path))
        .output()
        .unwrap();
    assert!(output.status.success());
    ConfigFile {
        path: path.into(),
        blob: String::from_utf8(output.stdout).unwrap().trim().into(),
    }
}

fn inspect_directories(root: &Path) {
    for name in ["gateway", "catalog", "broker"] {
        let path = root.join(name);
        fs::create_dir(&path).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let tls = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = write(root, "cert.pem", tls.cert.pem().as_bytes());
    let mut host = broker_config(root, "localhost:8443", &cert, &key_list(root));
    host["apiVersion"] = json!(dekopon_brokerd::CONFIG_API_VERSION);
    host["socketPath"] = json!(root.join("broker.sock"));
    write(
        root,
        "broker/host.yaml",
        &serde_json::to_vec(&host).unwrap(),
    );
    let peers = json!({
        "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
        "identities":[{"uid":crate::current_uid(),"principal":"dekopon-gatewayd",
            "actor":{"type":"service","principal":"dekopon-gatewayd"},"attestor":{}}]
    });
    write(
        root,
        "broker/peers.yaml",
        &serde_json::to_vec(&peers).unwrap(),
    );
    write(root, "broker/control.cedar", control_policy().as_bytes());
    write(root, "broker/extra.cedar", b"// policy fragment");
    let skill = mounted_skill(&root.join("skills"), "review");
    let agent = catalog_text(true, Some("reasoning")).replace(
        "instructions: Answer briefly and never claim authority.",
        "instructionsFile: prompt.md",
    );
    let agent = format!("{agent}  skills:\n    - {}\n", skill.source().display());
    write(root, "catalog/agent.yaml", agent.as_bytes());
    write(
        root,
        "catalog/second.yaml",
        agent.replace("name: reviewer", "name: writer").as_bytes(),
    );
    write(root, "catalog/prompt.md", "Review changes.\r\n✓".as_bytes());
    let mut gateway = document(root);
    gateway["broker"]["serverUid"] = json!(crate::current_uid());
    gateway["catalogPath"] = json!(root.join("catalog"));
    gateway["extraCABundles"] = json!([cert]);
    write(
        root,
        "gateway/routes.yaml",
        &serde_json::to_vec(&gateway).unwrap(),
    );
    let settings = json!({"apiVersion":config::CONFIG_API_VERSION,"stopWords":["halt"]});
    write(
        root,
        "gateway/settings.yaml",
        &serde_json::to_vec(&settings).unwrap(),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn inspect_reports_git_blobs_only_for_the_serving_generation() {
    use crate::gateway::ResidentModels;
    use dekopon_broker_protocol::{BrokerClient, gateway_control::ServingConfig};

    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
    inspect_directories(&root);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let (broker, task) =
        serve_chat_broker(root.join("broker"), root.join("broker.sock"), stopped).await;
    let client = BrokerClient::new(&broker.socket_path, broker.server_uid, broker.frame).unwrap();
    let active = client.observe_generation().await.unwrap();
    let digest = active.digest.clone();
    let path = root.join("gateway");
    let (candidate, prepared) = crate::boot_candidate(&path).await.unwrap();
    let generation = prepared.generation;
    let mut gateway = Gateway::serving(
        runner(broker, ModelScript::forbidden(), 4),
        generation.clone(),
        Arc::default(),
        Arc::default(),
    )
    .with_reload_owners(
        path.clone(),
        candidate,
        active,
        ResidentModels {
            credentials: Arc::default(),
            proxy: None,
        },
    )
    .unwrap();
    let inspect = || crate::control::tests::inspect_config(&root, generation.clone());
    let catalog = root.join("catalog");
    let skills = root.join("skills");
    let mut expected = ServingConfig {
        gateway: vec![
            git_file(&catalog, "agent.yaml"),
            git_file(&catalog, "prompt.md"),
            git_file(&skills, "review/SKILL.md"),
            git_file(&skills, "review/references/table.md"),
            git_file(&path, "routes.yaml"),
            git_file(&catalog, "second.yaml"),
            git_file(&path, "settings.yaml"),
        ],
        broker: ["host.yaml", "peers.yaml", "control.cedar", "extra.cedar"]
            .map(|name| git_file(&root.join("broker"), name))
            .into(),
    };
    assert_eq!(inspect().await, expected);
    let settings = json!({"apiVersion":config::CONFIG_API_VERSION,"stopWords":["pause"]});
    write(
        &path,
        "settings.yaml",
        &serde_json::to_vec(&settings).unwrap(),
    );
    assert_eq!(inspect().await, expected);
    gateway.reconcile().await;
    let changed = git_file(&path, "settings.yaml");
    assert_ne!(expected.gateway[6], changed);
    expected.gateway[6] = changed;
    assert_eq!(inspect().await, expected);

    let serving = gateway.generation_for_test();
    for file in ["gateway/settings.yaml", "broker/peers.yaml"] {
        let mut bytes = fs::read(root.join(file)).unwrap();
        bytes.extend_from_slice(b"\n# explain why\n");
        write(&root, file, &bytes);
    }
    gateway.reconcile().await;
    expected.gateway[6] = git_file(&path, "settings.yaml");
    assert_eq!(inspect().await.gateway, expected.gateway);

    let peers = git_file(&root.join("broker"), "peers.yaml");
    assert_ne!(expected.broker[1], peers);
    let observed = broker_polled(&client, |observed| observed.files[1] == peers).await;
    expected.broker[1] = peers;
    assert_eq!(observed.digest, digest);
    assert_eq!(observed.files, expected.broker);
    gateway.reconcile().await;
    assert_eq!(inspect().await, expected);
    assert!(Arc::ptr_eq(
        &gateway.generation_for_test().routes,
        &serving.routes
    ));

    write(
        &root,
        "broker/extra.cedar",
        br#"@id("extra") forbid(principal, action, resource);"#,
    );
    let changed = git_file(&root.join("broker"), "extra.cedar");
    assert_ne!(expected.broker[3], changed);
    let next = broker_polled(&client, |observed| observed.digest != digest).await;
    assert_eq!(next.files[3], changed);
    assert_eq!(inspect().await, expected);
    gateway.reconcile().await;
    expected.broker[3] = changed;
    assert_eq!(inspect().await, expected);
    stop.send(()).unwrap();
    task.await.unwrap();
}

fn failed_helper(failure: &str) -> &str {
    failure
        .split_whitespace()
        .find_map(|word| {
            let id = word.strip_suffix(':')?;
            id.strip_prefix('s')?.parse::<u64>().ok().map(|_| id)
        })
        .unwrap_or_else(|| panic!("no helper ID in {failure}"))
}

async fn tail_routes(spool: bool) -> Arc<RoutingTable> {
    crate::children::tests::routes_with(|config| {
        config["routes"]["/fauxlack/dev/dm"]["limits"] = json!({"toolOutput":{
            "strategy":"pi", "budget":{"lines":2}, "keep":{"tail":{"lines":2}}, "spool":spool
        }});
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn helper_output_uses_the_chat_preview_and_saves_only_the_requested_copy() {
    use super::spooled_output::{BIG, NEEDLE, big_output, pool};
    use dekopon_core::spool::{CopyStatus, Receipt};

    let whole = big_output();
    for (routes, spool, tail) in [
        (routes().await, true, false),
        (tail_routes(true).await, true, true),
        (tail_routes(false).await, false, true),
    ] {
        let directory = temporary();
        let root = directory.path().canonicalize().unwrap();
        let storage = root.join("storage");
        let mounted = Mounted::with_workspace(&root, &storage).await;
        let reviewer = ModelScript::new([script_call(BIG), answer("Checked.")]);
        let models = Arc::new(Models {
            writer: Arc::new(ModelScript::new([script_call(SPAWN), answer("Done.")])),
            reviewer: Arc::new(Arc::clone(&reviewer)),
        });
        let runner = journaled_runner(mounted.broker.clone(), models, &root.join("journal"));
        let mut inbound = message_from(SUBJECT, "Review");
        inbound.conversation = direct("second");
        let room = AskingRoom::serve(mounted, runner, routes, Arc::default(), inbound);
        let bound = route(&room.routes, "writer");
        room.turn(&bound, room.inbound.clone()).await;
        room.runner.thread_owner.drain().await;
        room.serving
            .finish(&[("POST", "/v1/subagents/local-qwen")])
            .await;

        assert_eq!(reviewer.requests(), 2);
        let tool = tool_message(&reviewer, 1);
        assert!(!tool.contains(NEEDLE));
        let host = dekopon_storage_host::StorageHost::open(storage, Default::default()).unwrap();
        let files = host
            .list_spools(SystemTime::now() + Duration::from_secs(1), None)
            .unwrap();
        assert_eq!(files.len(), usize::from(spool));
        let (copy, footer) = if let [file] = files.as_slice() {
            let claim = crate::children::tests::claim(
                "writer",
                room.inbound.transport_kind,
                room.inbound.conversation,
                None,
            );
            let workspace = pool(&host, &claim);
            let path = format!("spool/{}", file.id);
            let saved = workspace.open(&path).unwrap();
            assert!(saved.read_at(0, 1 << 20).unwrap() == whole.as_bytes());
            (
                CopyStatus::Whole {
                    id: file.id.clone(),
                },
                format!(". Full output: {path}"),
            )
        } else {
            (
                CopyStatus::NotKept {
                    reason: "this route's strategy keeps no copy".into(),
                },
                String::new(),
            )
        };
        let receipt = Receipt {
            bytes: whole.len() as u64,
            lines: 3000,
            copy,
        };
        let preview = tool
            .strip_suffix(&format!("\n{receipt}\n[exit code: 0]"))
            .unwrap();
        if tail {
            assert_eq!(
                preview,
                format!(
                    "{:033}\n{:033}\n[Showing lines 2999-3000 of 3000{footer}]",
                    2998, 2999
                )
            );
        } else {
            let (head, tail) = preview.split_once("\n…15498 tokens truncated…\n").unwrap();
            assert_eq!(
                head.strip_prefix("Warning: truncated output (original token count: 25498)\nTotal output lines: 3000\n").unwrap(),
                &whole[..20_000]
            );
            assert_eq!(tail, &whole[whole.len() - 20_000..whole.len() - 1]);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn resumed_helper_output_keeps_the_configured_tail_and_small_results_arrive_whole() {
    use super::spooled_output::BIG;

    let directory = temporary();
    let writer = Arc::new(Steps::default());
    writer
        .then(|_| script_call(SPAWN))
        .then(|prompt| {
            let id = failed_helper(&prompt.last().unwrap().1);
            script_call(&format!("dekopon agent message {id} 'Finish.'"))
        })
        .then(|_| answer("Done."));
    let reviewer = ModelScript::results([
        Ok(script_call(BIG)),
        Err(InferenceError::DeadlineExceeded),
        Ok(script_call(&format!("{BIG}; echo resumed"))),
        Ok(script_call("printf small; exit 7")),
        Ok(answer("Checked.")),
    ]);
    let room =
        AskingRoom::metered(directory.path(), &writer, Arc::new(Arc::clone(&reviewer))).await;
    let routes = tail_routes(true).await;
    let mut bound = route(&routes, "writer");
    bound.limits.max_steps = 8;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    let failure = writer.last(1);
    let id = failed_helper(&failure);
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", &format!("{MESSAGE_PATH}/{id}")),
        ])
        .await;
    assert_eq!(reviewer.requests(), 5);
    assert_eq!(reviewer.cache_key(1), reviewer.cache_key(2));
    let tool = tool_message(&reviewer, 3);
    let (preview, receipt) = tool.split_once("\n[incomplete: ").unwrap();
    assert_eq!(
        preview,
        format!("{:033}\nresumed\n[Showing lines 3000-3001 of 3001]", 2999)
    );
    assert!(
        receipt.starts_with(
            "102,000 bytes, 3,001 lines; not kept: this agent can't read the workspace;"
        )
    );
    assert_eq!(tool_message(&reviewer, 4), "small\n[exit code: 7]");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_captured_helper_replays_once_and_preserves_later_reasoning() {
    use super::memory::{
        Router, reasoning_details, router_answer, router_call, router_sse, vendor,
    };
    use super::spooled_output::BIG;
    use dekopon_core::spool::{CopyStatus, Receipt};

    for (output, spool) in [(BIG, true), (BIG, false), ("printf small", true)] {
        let directory = temporary();
        let root = directory.path().canonicalize().unwrap();
        let storage = root.join("storage");
        let mounted = Mounted::with_workspace(&root, &storage).await;
        let script = format!(r#"reply=$({SPAWN} | cat); printf '<%s>\n' "$reply"; {output}"#);
        let details = json!([{"index":0,"type":"reasoning.encrypted","data":"after-result"}]);
        let writer = vendor(vec![
            router_call("call-1", &script),
            router_sse(json!({"model":"vendor/model","choices":[{"delta":{
                "reasoning_details":details,"content":"Checked."
            },"finish_reason":"stop"}]})),
            router_answer("Done."),
        ])
        .await;
        let reviewer = ModelScript::new([answer("checked")]);
        let models = Arc::new(Models {
            writer: Arc::new(Router::new(&writer)),
            reviewer: Arc::new(Arc::clone(&reviewer)),
        });
        let runner = journaled_runner(mounted.broker.clone(), models, &root.join("journal"));
        let mut inbound = message_from(SUBJECT, "Review");
        inbound.conversation = direct("second");
        let room = AskingRoom::serve(mounted, runner, routes().await, Arc::default(), inbound);
        let mut bound = route(&room.routes, "writer");
        bound.memory = MemoryPolicy::Persistent(window());
        bound.memory_knobs = Some(knobs(window()));
        Arc::make_mut(&mut bound.tool_output).spool = spool;
        room.turn(&bound, room.inbound.clone()).await;
        let mut later = room.inbound.clone();
        later.text = "Who checked?".into();
        later.message_id = MessageId::Native("follow-up".into());
        room.turn(&bound, later).await;
        room.runner.thread_owner.drain().await;
        room.serving
            .finish(&[("POST", "/v1/subagents/local-qwen")])
            .await;
        assert_eq!(reviewer.requests(), 1);
        let bodies = writer.bodies.lock();
        assert_eq!(bodies.len(), 3);
        let tools = |i: usize| {
            bodies[i]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| message["role"] == "tool")
                .collect::<Vec<_>>()
        };
        let [tool] = tools(1)[..] else {
            panic!("one live result")
        };
        assert_eq!(reasoning_details(&bodies[2]), [details]);
        assert!(tools(2) == [tool], "native replay changed the tool message");
        let live = tool["content"].as_str().unwrap();
        let id = run_id(live);
        let start = format!("[{id} ");
        let line = live.lines().find(|line| line.starts_with(&start)).unwrap();
        assert!(
            line.starts_with(&format!("[{id} completed · local-qwen ")),
            "{line}"
        );
        assert_eq!(live.matches(id).count(), 1);
        let host = dekopon_storage_host::StorageHost::open(storage, Default::default()).unwrap();
        let files = host
            .list_spools(SystemTime::now() + Duration::from_secs(1), None)
            .unwrap();
        let markers = room
            .runner
            .journal
            .as_ref()
            .unwrap()
            .marked_spools()
            .unwrap();
        assert_eq!(files.len(), usize::from(output == BIG && spool));
        assert_eq!(markers.len(), files.len());
        if output != BIG {
            assert_eq!(live, format!("<checked>\nsmall\n[exit code: 0]\n{line}"));
            continue;
        }
        let copy = if let [file] = files.as_slice() {
            assert!(markers.contains(&file.id));
            assert_eq!(file.bytes, 102_002);
            CopyStatus::Whole {
                id: file.id.clone(),
            }
        } else {
            CopyStatus::NotKept {
                reason: "this route's strategy keeps no copy".into(),
            }
        };
        let receipt = Receipt {
            bytes: 102_002,
            lines: 3001,
            copy,
        };
        assert!(live.contains("\n<checked>\n"));
        assert_eq!(live.matches("[incomplete:").count(), 1);
        assert_eq!(live.matches("[exit code:").count(), 1);
        assert!(live.ends_with(&format!("\n{line}\n{receipt}\n[exit code: 0]")));
    }
}

const NO_CALLS: &str =
    "[gateway: You have no capability calls left. You can't message helpers again this turn.]";
const EMPTY_ANSWER: &str = "failed: model returned neither tool calls nor a final answer";

fn call_warnings(text: &str) -> usize {
    text.lines().filter(|line| *line == NO_CALLS).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_model_limit_offers_handoff_in_the_job_result_without_repeating_the_lookup() {
    use super::memory::{router_answer, router_sse, vendor};
    use crate::children::tests::routes_with;

    let red = vendor(vec![
        router_sse(json!({
            "model":"lookup-9572",
            "choices":[{"delta":{"tool_calls":[{
                "index":0,"id":"lookup-1","type":"function",
                "function":{"name":"bash","arguments":json!({"command":"dekopon agent models"}).to_string()}
            }]},"finish_reason":"tool_calls"}],
            "usage":{"prompt_tokens":1000,"completion_tokens":989000,"total_tokens":990000}
        })),
        router_answer("Found the model list."),
    ]).await;
    let blue = vendor(vec![router_answer("Finished.")]).await;
    let routes = routes_with(|doc| {
        let models = &mut doc["models"];
        for (name, upstream, vendor) in [
            ("red", "lookup-9572", &red),
            ("blue", "blue-upstream", &blue),
        ] {
            models[name] = models["local-qwen"].clone();
            models[name]["model"] = json!(upstream);
            models[name]["endpoint"] = json!(vendor.endpoint);
        }
    })
    .await;
    let directory = temporary();
    let policy = asking_policy().replace(
        "/local-qwen",
        &format!(r#"/red" || context.request.url.path == "{SUBAGENTS_PATH}/blue"#),
    );
    let mounted = Mounted::with_policy(directory.path(), &policy).await;
    let writer = Arc::new(Steps::default());
    let models = Arc::new(Models {
        writer: Arc::new(Arc::clone(&writer)),
        reviewer: Arc::new(crate::session::ConfiguredModels::default()),
    });
    let mut runner = runner_with(mounted.broker.clone(), models, 4);
    Arc::get_mut(&mut runner).unwrap().metering = model_limit("red", 1_000_000);
    let mut inbound = message_from(SUBJECT, "Review");
    inbound.conversation = direct("second");
    let room = AskingRoom::serve(mounted, runner, routes, Arc::default(), inbound);
    let jobs = Arc::clone(&room.runner.jobs);
    let observed = Arc::clone(&blue.bodies);
    writer
        .then(|_| script_call("dekopon agent spawn --model red 'Read once' &"))
        .then(move |_| {
            wait_for("red's job to finish", || jobs.activity().running == 0);
            script_call("jobs --result 1")
        })
        .then(move |prompt| {
            let result = &prompt.last().unwrap().1;
            let id = run_id(result);
            assert!(observed.lock().is_empty());
            let command = format!("dekopon agent message {id} --model NAME 'Finish.'");
            assert!(result.contains(&command), "{result}");
            script_call(&command.replace("NAME", "blue"))
        })
        .then(|_| answer("Done."));
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 8;
    bound.limits.max_capability_calls = 8;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    let result = writer.last(2);
    let id = run_id(&result);
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/red"),
            ("GET", SUBAGENTS_PATH),
            ("POST", &format!("{MESSAGE_PATH}/{id}")),
        ])
        .await;
    let (json, line) = result.split_once("\n[exit code: 0]\n").unwrap();
    let job: Value = serde_json::from_str(json).unwrap();
    assert_eq!(job["outcome"], "succeeded");
    assert!(job.get("script").is_none());
    assert_eq!(job["subagents"][0]["id"], id);
    assert!(job["subagents"][0].get("report").is_none());
    assert_eq!(job["output"], "Found the model list.");
    assert!(
        line.starts_with(&format!("[{id} out of tokens, findings above · red ")),
        "{line}"
    );
    assert!(
        line.contains("The model red is at 99% of its token budget"),
        "{line}"
    );
    assert!(line.contains("Try again in "), "{line}");
    assert!(
        line.contains("If another allowed model has budget"),
        "{line}"
    );
    assert!(!line.contains("cannot continue"), "{line}");
    let finished = writer.last(3);
    assert!(
        finished.starts_with(&format!(
            "Finished.\n[exit code: 0]\n[{id} completed · blue "
        )),
        "{finished}"
    );

    let original = red.bodies.lock();
    assert_eq!(original.len(), 2);
    let before = original[1]["messages"].as_array().unwrap();
    assert!(
        before.last().unwrap()["content"]
            .as_str()
            .unwrap()
            .contains("token budget for model red")
    );
    let resumed = blue.bodies.lock();
    assert_eq!(resumed.len(), 1);
    let after = resumed[0]["messages"].as_array().unwrap();
    assert_eq!(after.len(), before.len() + 2);
    assert_eq!(&after[..before.len()], before);
    let call = &after[before.len() - 3]["tool_calls"];
    assert_eq!(call.as_array().unwrap().len(), 1);
    assert_eq!(call[0]["id"], "lookup-1");
    let lookup = &after[before.len() - 2];
    assert_eq!(lookup["tool_call_id"], "lookup-1");
    assert!(lookup["content"].as_str().unwrap().contains("lookup-9572"));
    assert_eq!(after[before.len()]["content"], "Found the model list.");
    assert_eq!(
        after[before.len() + 1]["content"],
        "[message from your parent agent]\nFinish."
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn signed_handoff_keeps_the_tool_exchange_across_model_removal_and_restart() {
    use super::memory::{Router, router_answer, router_reasoned_call, vendor};
    use crate::children::{Histories, tests::routes_with};

    let directory = temporary();
    let store = durable_store(directory.path());
    let red = vendor(vec![
        router_reasoned_call("lookup-1", "dekopon agent models", "red-only"),
        router_answer(""),
    ])
    .await;
    let blue = vendor(vec![router_answer("Finished."), router_answer("Checked.")]).await;
    let mut id = String::new();
    let mut keys = Vec::new();
    for (run, name) in ["red", "blue", "blue"].into_iter().enumerate() {
        let root = temporary();
        let routes = routes_with(|doc| {
            let models = &mut doc["models"];
            if run == 0 {
                models["red"] = models["local-qwen"].clone();
                models["red"]["model"] = json!("lookup-9572");
            }
            models["blue"] = models["local-qwen"].clone();
            models["blue"]["model"] = json!("blue-upstream");
            models["blue"]["endpoint"] = json!(blue.endpoint);
            models["blue"]["effort"] = json!("low");
        })
        .await;
        let mut policy = asking_policy().replace("/local-qwen", &format!("/{name}"));
        if run != 0 {
            policy.push_str(&format!(r#"
                @id("default-effort") forbid(principal, action == Dekopon::Action::"{ACTION}", resource)
                    when {{ context has request }}
                    unless {{ context.request has body
                        && context.request.body == {{ task: "Read once", input: "" }} }};
            "#));
        }
        let mounted = Mounted::with_policy(root.path(), &policy).await;
        let writer = Arc::new(Steps::default());
        let command = match run {
            0 => "dekopon agent spawn --model red --effort high 'Read once'".to_owned(),
            1 => format!("dekopon agent message {id} unavailable"),
            _ => format!("dekopon agent message {id} 'Again.'"),
        };
        writer.then(move |_| script_call(&command));
        if run == 0 {
            writer.then(|prompt| {
                let id = failed_helper(&prompt.last().unwrap().1);
                script_call(&format!("dekopon agent message {id} --model blue denied"))
            });
        } else if run == 1 {
            let command = format!("dekopon agent message {id} --model blue 'Finish.'");
            writer.then(move |_| script_call(&command));
        }
        writer.then(|_| answer("Done."));
        let models = Arc::new(Models {
            writer: Arc::new(Arc::clone(&writer)),
            reviewer: if run == 0 {
                Arc::new(Router::new(&red))
            } else {
                Arc::new(crate::session::ConfiguredModels::default())
            },
        });
        let runner = journaled_runner(mounted.broker.clone(), models, &root.path().join("journal"));
        let calls = Arc::new(LiveCalls::new(
            Histories::restore(Arc::clone(&store), SystemTime::now()).unwrap(),
        ));
        let mut inbound = message_from(SUBJECT, "Review");
        inbound.conversation = direct("second");
        let room = AskingRoom::serve(mounted, runner, routes, calls, inbound);
        let mut bound = route(&room.routes, "writer");
        bound.memory = MemoryPolicy::Persistent(window());
        bound.memory_knobs = Some(knobs(window()));
        bound.limits.max_steps = 8;
        bound.limits.max_capability_calls = 8;
        room.turn(&bound, room.inbound.clone()).await;
        room.runner.thread_owner.drain().await;
        let first = writer.last(1);
        let mut expected = Vec::new();
        if run == 0 {
            id = failed_helper(&first).to_owned();
            assert!(first.contains("· red high · "), "{first}");
            let refusal = writer.last(2);
            assert!(
                refusal.contains("you can't start this subagent's model"),
                "{refusal}"
            );
            expected.extend([("POST", "/v1/subagents/red"), ("GET", SUBAGENTS_PATH)]);
        }
        let path = format!("{MESSAGE_PATH}/{id}");
        if run != 0 {
            let result = if run == 1 {
                assert!(first.contains("model red changed or is missing"), "{first}");
                expected.push(("POST", path.as_str()));
                writer.last(2)
            } else {
                first
            };
            let answer = if run == 1 { "Finished." } else { "Checked." };
            assert!(result.starts_with(answer), "{result}");
            assert!(
                result.contains(&format!("[{id} completed · blue low · ")),
                "{result}"
            );
        }
        expected.push(("POST", &path));
        room.serving.finish(&expected).await;
        store
            .read_helpers(SystemTime::UNIX_EPOCH, |identity, request, _, _| {
                let saved = serde_json::from_str::<Value>(identity)?;
                let spawn = &saved["spawn"];
                assert_eq!(spawn["model"], name);
                assert_eq!(spawn["run"], run);
                assert_eq!(request.contains("cipher-red-only"), run == 0);
                keys.push(spawn["cache_key"].as_str().unwrap().to_owned());
                Ok(true)
            })
            .unwrap();
        assert_eq!(keys.len(), run + 1);
    }

    assert_ne!(keys[0], keys[1]);
    assert_eq!(keys[1], keys[2]);
    let original = red.bodies.lock();
    assert_eq!(original.len(), 2);
    assert!(original[1].to_string().contains("cipher-red-only"));
    assert_portable_lookup(&original[1], &blue.bodies.lock(), &keys[1]);
}

fn assert_portable_lookup(red: &Value, requests: &[Value], cache_key: &str) {
    assert_eq!(requests.len(), 2);
    for (i, request) in requests.iter().enumerate() {
        assert_eq!(request["model"], "blue-upstream");
        assert_eq!(request["reasoning_effort"], "low");
        assert_eq!(request["prompt_cache_key"], cache_key);
        assert!(!request.to_string().contains("red-only"));
        let messages = request["messages"].as_array().unwrap();
        let history = messages
            .iter()
            .skip_while(|m| m["role"] == "system")
            .collect::<Vec<_>>();
        assert_eq!(history.len(), 4 + 2 * i, "{history:?}");
        assert!(
            history[0]["content"]
                .as_str()
                .unwrap()
                .starts_with("Read once\n")
        );
        let calls = history[1]["tool_calls"].as_array().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["id"], "lookup-1");
        assert_eq!(calls[0]["function"]["name"], "bash");
        assert_eq!(
            serde_json::from_str::<Value>(calls[0]["function"]["arguments"].as_str().unwrap())
                .unwrap(),
            json!({"command":"dekopon agent models"})
        );
        assert_eq!(history[2]["tool_call_id"], "lookup-1");
        assert_eq!(
            history[2]["content"],
            red["messages"].as_array().unwrap().last().unwrap()["content"]
        );
        assert!(
            history[2]["content"]
                .as_str()
                .unwrap()
                .contains("lookup-9572")
        );
        assert_eq!(
            history[3]["content"],
            "[message from your parent agent]\nFinish."
        );
        if i == 1 {
            assert_eq!(history[4]["content"], "Finished.");
            assert_eq!(
                history[5]["content"],
                "[message from your parent agent]\nAgain."
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pickup_crosses_signed_scripts_and_pipes_only_the_answer() {
    let directory = temporary();
    let writer = Arc::new(Steps::default());
    writer
        .then(|_| {
            script_call("printf input | dekopon agent spawn --model local-qwen 'read this' | cat")
        })
        .then(|prompt| {
            let failure = &prompt.last().unwrap().1;
            let helper = failed_helper(failure);
            assert!(
                failure.contains("model call deadline exceeded"),
                "{failure}"
            );
            assert!(!failure.contains("hidden-result"));
            script_call(&format!("dekopon agent message {helper} 'Finish.' | cat; dekopon agent message {helper} 'Again.' | cat"))
        })
        .then(|_| answer("Done."));
    let reviewer = ModelScript::results([
        Ok(script_call("echo hidden-result")),
        Err(InferenceError::DeadlineExceeded),
        Ok(charged(answer("all done"), 200, 30)),
        Ok(charged(answer("checked"), 40, 4)),
    ]);
    let room =
        AskingRoom::metered(directory.path(), &writer, Arc::new(Arc::clone(&reviewer))).await;
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 8;
    bound.limits.max_capability_calls = 3;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;

    let failure = writer.last(1);
    let id = failed_helper(&failure);
    assert!(
        failure.contains(&format!("[{id} failed: model call deadline exceeded")),
        "{failure}"
    );
    assert!(failure.contains("tokens unknown"), "{failure}");
    let resumed = writer.last(2);
    assert!(
        resumed.starts_with(&format!(
            "all done\nchecked\n[exit code: 0]\n[{id} completed · local-qwen default · "
        )),
        "{resumed}"
    );
    assert_eq!(resumed.matches(&format!("[{id} completed · ")).count(), 2);
    assert!(
        resumed.contains(&format!(" s · 230 tokens]\n[{id} completed · ")),
        "{resumed}"
    );
    assert!(
        resumed.ends_with(&format!(" s · 44 tokens]\n{NO_CALLS}")),
        "{resumed}"
    );
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", &format!("{MESSAGE_PATH}/{id}")),
            ("POST", &format!("{MESSAGE_PATH}/{id}")),
        ])
        .await;
    assert_eq!(reviewer.requests(), 4);
    assert_eq!(reviewer.cache_key(1), reviewer.cache_key(2));
    assert_eq!(
        reviewer.prompt(2).last().unwrap().1,
        "[message from your parent agent]\nFinish."
    );
    assert_eq!(tool_message(&reviewer, 1), "hidden-result\n[exit code: 0]");
    let prompts = reviewer.prompts.lock();
    assert_eq!(prompts[2][..prompts[1].len()], prompts[1]);
    let tools = reviewer.tools.lock();
    assert_eq!(tools[1], tools[2]);
    assert!(
        room.runner
            .metering
            .statuses(&"writer".parse().unwrap())
            .unwrap()[0]
            .1
            .used
            .0
            >= 399
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn forgetting_a_record_drops_pickup_before_the_parent_turn_ends() {
    use dekopon_agent::memory_tools::Forgetting;

    let directory = temporary();
    let journal = temporary();
    let mounted = Mounted::with_policy(directory.path(), &asking_policy()).await;
    let writer = Arc::new(Steps::default());
    writer
        .then(|_| answer("Noted."))
        .then(|_| script_call("record find draft"))
        .then(|_| script_call("dekopon agent spawn --model local-qwen 'review the draft'"))
        .then(|_| script_call("record forget --topic 'the draft' 1"))
        .then(|prompt| {
            let id = prompt
                .iter()
                .rev()
                .find(|(_, text)| text.contains("model call deadline exceeded"))
                .map(|(_, text)| failed_helper(text))
                .unwrap();
            script_call(&format!("dekopon agent message {id} 'Finish.'"))
        })
        .then(|_| answer("Done."));
    let reviewer = ModelScript::results([
        Err(InferenceError::DeadlineExceeded),
        Ok(answer("unexpected")),
    ]);
    let models = Arc::new(Models {
        writer: Arc::new(Arc::clone(&writer)),
        reviewer: Arc::new(Arc::clone(&reviewer)),
    });
    let runner = journaled_runner(mounted.broker.clone(), models, journal.path());
    let calls = Arc::new(LiveCalls::default());
    let children = Arc::new(Children::new(Arc::clone(&calls), &runner));
    let routes = routes().await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let serving = mounted.serve(&generation, &calls, children);
    let mut bound = route(&routes, "writer");
    bound.limits.max_steps = 8;
    bound.memory = MemoryPolicy::Persistent(window());
    bound.memory_knobs = Some(crate::config::MemoryKnobs {
        forgetting: Forgetting::On,
        ..knobs(window())
    });
    for text in ["Here is a draft.", "Review the draft and forget it."] {
        let mut inbound = message_from(SUBJECT, text);
        inbound.conversation = direct("second");
        run_session_serving(
            Arc::clone(&runner),
            bound.clone(),
            (inbound, Default::default()),
            Arc::new(RecordingDriver::default()),
            generation.load().serving(Some(&calls)),
            |_, _| None,
        )
        .await;
    }
    runner.thread_owner.drain().await;
    let failure = writer.last(3);
    let id = failed_helper(&failure);
    serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", &format!("{MESSAGE_PATH}/{id}")),
        ])
        .await;
    assert!(
        writer.last(4).contains("Removed 1 records"),
        "{}",
        writer.last(4)
    );
    assert!(
        writer.last(5).contains("of yours in this chat"),
        "{}",
        writer.last(5)
    );
    assert_eq!(reviewer.requests(), 1);
}

fn priced_call(turn: AssistantTurn, input: u64, output: u64) -> AssistantTurn {
    let mut turn = charged(turn, input, output);
    turn.usage.as_mut().unwrap().cost = Cost::from_dollars(0.25);
    turn
}

fn subagent_field(capture: &CaptureLayer, field: &str) -> String {
    let records = capture.records();
    let mut values = records.iter().filter_map(|record| match record {
        dekopon_test_support::Record::Span {
            name: "gateway.subagent",
            ..
        } => record.field(field),
        dekopon_test_support::Record::Event { .. } | dekopon_test_support::Record::Span { .. } => {
            None
        }
    });
    let value = values.next().unwrap_or_else(|| panic!("missing {field}"));
    assert_eq!(values.next(), None, "{field}");
    value.to_owned()
}

#[tokio::test]
async fn the_parent_can_distinguish_a_helpers_step_limit_from_cancellation() {
    for (closing, reason) in [
        (
            Ok(answer("")),
            "model did not produce a final answer within 2 steps",
        ),
        (Err(InferenceError::Cancelled), "cancelled"),
    ] {
        let (capture, _guard) = capture_spans();
        let directory = temporary();
        let writer = Arc::new(Steps::default());
        writer
            .then(|_| script_call(SPAWN))
            .then(|_| answer("Done."));
        let reviewer =
            ModelScript::results([Ok(script_call("true")), Ok(script_call("true")), closing]);
        let room =
            AskingRoom::metered(directory.path(), &writer, Arc::new(Arc::clone(&reviewer))).await;
        let mut bound = route(&room.routes, "writer");
        bound.limits.max_steps = 2;
        bound.limits.max_capability_calls = 8;
        room.turn(&bound, room.inbound.clone()).await;
        room.runner.thread_owner.drain().await;
        room.serving
            .finish(&[("POST", "/v1/subagents/local-qwen")])
            .await;

        assert_eq!(reviewer.requests(), 3);
        let requests = capture.events_where(
            "dekopon_http_host::audit",
            &[("audit.event", "accounting.http.request")],
        );
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].field("http.response.status_code"), Some("502"));
        assert_eq!(writer.last(1).lines().next(), Some(reason));
    }
}

#[tokio::test]
async fn each_ending_is_under_the_answer_once_in_the_foreground_and_after_wait() {
    for ending in [
        "completed",
        "timed out",
        "out of tokens",
        "out of steps",
        "failed",
        "stopped",
    ] {
        for background in [false, true] {
            let capture = CaptureLayer::new();
            let _subscriber = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let directory = temporary();
            let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
            let room =
                AskingRoom::metered(directory.path(), &writer, Arc::new(Arc::clone(&reviewer)))
                    .await;
            let script = if background {
                format!("{SPAWN} & wait 1 1")
            } else {
                format!(r#"x=$({SPAWN}); printf '<%s>' "$x""#)
            };
            writer
                .then(move |_| charged(script_call(&script), 8, 2))
                .then(|_| answer("Done."));
            let (input, output) = if ending == "out of tokens" {
                (999_990, 7)
            } else {
                (27, 3)
            };
            let total = input + output + 11;
            reviewer.then(move |_| {
                let mut turn = priced_call(script_call("true"), input, output);
                turn.usage.as_mut().unwrap().cached_input_tokens =
                    (ending != "failed").then_some(26);
                turn
            });
            let parent = Arc::clone(&writer);
            let live = Arc::clone(&room.calls);
            reviewer.then(move |_| {
                match ending {
                    "timed out" => wait_for("the parent sees the timeout", || parent.asked() > 1),
                    "stopped" => assert!(live.histories.only_live_child().stop()),
                    _ => {}
                }
                let mut turn =
                    priced_call(answer(if ending == "failed" { "" } else { "Found." }), 9, 2);
                turn.usage.as_mut().unwrap().cached_input_tokens =
                    matches!(ending, "completed" | "failed").then_some(8);
                turn
            });
            let mut bound = route(&room.routes, "writer");
            bound.memory = MemoryPolicy::OneShot;
            bound.limits.max_steps = if ending == "out of steps" { 1 } else { 8 };
            bound.limits.max_capability_calls = 8;
            if ending == "timed out" {
                room.turn_timing_out_at(bound, &reviewer, 2).await;
            } else {
                room.turn(&bound, room.inbound.clone()).await;
            }
            room.runner.thread_owner.drain().await;
            room.serving
                .finish(&[("POST", "/v1/subagents/local-qwen")])
                .await;
            let result = writer
                .prompt(1)
                .into_iter()
                .find(|(role, _)| role == "tool")
                .unwrap()
                .1;
            let id = run_id(&result);
            let (output, line) = result.rsplit_once('\n').unwrap();
            assert!(line.starts_with(&format!("[{id} {ending}")), "{result}");
            assert!(
                output.lines().last().unwrap().starts_with("[exit code: "),
                "{result}"
            );
            assert!(!output.contains(&format!("[{id} ")), "{result}");
            assert_eq!(subagent_field(&capture, "gen_ai.agent.name"), "writer");
            assert_eq!(
                subagent_field(&capture, "gen_ai.operation.name"),
                "invoke_agent"
            );
            assert_eq!(subagent_field(&capture, "subagent.task"), "review");
            assert_eq!(subagent_field(&capture, "subagent.id"), id);
            assert_eq!(subagent_field(&capture, "subagent.outcome"), ending);
            assert_eq!(subagent_field(&capture, "subagent.model"), "local-qwen");
            let effort = subagent_field(&capture, "subagent.effort");
            let seconds = subagent_field(&capture, "subagent.elapsed_ms")
                .parse::<u64>()
                .unwrap()
                / 1000;
            assert!(
                line.contains(&format!(" · local-qwen {effort} · ")),
                "{line}"
            );
            assert!(line.contains(&format!("{seconds} s")), "{line}");
            assert_eq!(reviewer.asked(), 2);
            assert_eq!(subagent_field(&capture, "usage.cost"), "0.5");
            assert!(!line.contains('$'));
            assert_eq!(
                subagent_field(&capture, "usage.total_tokens"),
                total.to_string()
            );
            if ending != "completed" {
                assert!(!line.contains("% cached"), "{line}");
            }
            if ending == "timed out" {
                assert!(line.contains("30 tokens so far"), "{line}");
            } else {
                assert!(line.contains(&format!("{total} tokens")), "{line}");
            }
            if matches!(ending, "completed" | "out of tokens" | "out of steps") {
                assert!(
                    output.starts_with(if background {
                        "[1]\nFound.\n"
                    } else {
                        "<Found.>\n"
                    }),
                    "{result}"
                );
                assert_eq!(
                    line.contains(", findings above"),
                    ending != "completed",
                    "{line}"
                );
            }
            match ending {
                "completed" => assert!(line.ends_with("41 tokens, 83% cached]"), "{line}"),
                "out of tokens" => assert!(
                    line.ends_with("cannot continue: the request exceeds your whole token budget. Try a smaller task]"),
                    "{line}"
                ),
                _ => assert!(
                    line.ends_with(&format!(
                        r#"dekopon agent message {id} "..." goes on from here]"#
                    )),
                    "{line}"
                ),
            }
            assert!(room.driver.replies()[0].starts_with("Done."));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_notice_and_wait_use_the_receiving_turn_for_pickup() {
    for memory in [MemoryPolicy::OneShot, MemoryPolicy::Persistent(window())] {
        let directory = temporary();
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
        let mut bound = route(&room.routes, "writer");
        bound.memory = memory;
        bound.limits.max_steps = 8;
        bound.limits.max_capability_calls = if memory.window().is_some() { 1 } else { 2 };
        let mut notices = room.runner.jobs.take_notices();
        writer
            .then(|_| script_call(&format!("{SPAWN} &")))
            .then(|_| answer("Started."))
            .then(|_| script_call("wait 1"));
        let settled = room.settled();
        reviewer.then(move |_| {
            settled(1);
            answer("")
        });
        if memory.window().is_some() {
            writer.then(|prompt| {
                let id = run_id(&prompt.last().unwrap().1);
                script_call(&format!("dekopon agent message {id} 'Finish.'"))
            });
            reviewer.then(|_| answer("Finished."));
        }
        writer.then(|_| answer("Done."));
        room.turn(&bound, room.inbound.clone()).await;
        let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
            .await
            .unwrap()
            .unwrap();
        room.turn(&bound, notice).await;
        room.runner.thread_owner.drain().await;
        let wait = writer.last(3);
        let id = run_id(&wait);
        let notice = writer.last(2);
        let mut requests = vec![("POST", "/v1/subagents/local-qwen")];
        let path = format!("{MESSAGE_PATH}/{id}");
        let advice = if memory.window().is_some() {
            requests.push(("POST", &path));
            assert!(
                writer.last(4).starts_with("Finished."),
                "{}",
                writer.last(4)
            );
            format!(r#"dekopon agent message {id} "..." goes on from here]"#)
        } else {
            "cannot continue: the turn that started this helper ended]".to_owned()
        };
        room.serving.finish(&requests).await;
        for text in [&notice, &wait] {
            let line = text
                .lines()
                .find(|line| line.starts_with(&format!("[{id} failed:")))
                .unwrap_or_else(|| panic!("{text}"));
            assert!(line.ends_with(&advice), "{line}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_notice_joining_its_starting_turn_uses_that_turns_remaining_calls() {
    for calls in [1, 2] {
        let directory = temporary();
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
        let mut bound = route(&room.routes, "writer");
        bound.memory = MemoryPolicy::OneShot;
        bound.limits.max_capability_calls = calls;
        let mut notices = room.runner.jobs.take_notices();
        let (gate, post) = (room.runner.gate.clone(), room.inbound.clone());
        writer
            .then(|_| script_call(&format!("{SPAWN} &")))
            .then(move |_| {
                wait_for("the result waits", || gate.has_waiting(&post));
                script_call("true")
            })
            .then(|_| script_call("wait 1"))
            .then(|_| answer("Done."));
        let parent = Arc::clone(&writer);
        reviewer.then(move |_| {
            wait_for("the parent sees the job ID", || parent.asked() > 1);
            answer("")
        });
        tokio::join!(room.turn(&bound, room.inbound.clone()), async {
            let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                room.runner
                    .gate
                    .admit(&bound, notice, Dispositions::new(Vec::new())),
                Admit::Steered
            ));
        });
        room.runner.thread_owner.drain().await;
        room.serving
            .finish(&[("POST", "/v1/subagents/local-qwen")])
            .await;
        let text = writer.last(2);
        let id = run_id(&text);
        let advice = format!(r#"dekopon agent message {id} "..." goes on from here]"#);
        assert_eq!(call_warnings(&text), usize::from(calls == 1), "{text}");
        let wait = writer.last(3);
        assert!(!wait.contains(NO_CALLS), "{wait}");
        for result in [&text, &wait] {
            assert!(
                result.contains(&format!("[{id} {EMPTY_ANSWER} · ")),
                "{result}"
            );
            assert_eq!(result.contains(&advice), calls == 2, "{result}");
            assert!(!result.contains("cannot continue"), "{result}");
        }
    }
}

#[tokio::test]
async fn pickup_checks_calls_after_the_whole_script() {
    for calls in [2, 3] {
        let output = two_helpers(calls).await;
        assert!(output.contains(EMPTY_ANSWER), "{output}");
        assert!(output.contains("Checked."), "{output}");
        assert!(output.contains(" completed · local-qwen "), "{output}");
        assert!(!output.contains("cannot continue"), "{output}");
        assert_eq!(call_warnings(&output), usize::from(calls == 2), "{output}");
        assert_eq!(output.contains("goes on from here"), calls == 3, "{output}");
    }
}

async fn two_helpers(calls: u32) -> String {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_capability_calls = calls;
    writer
        .then(|_| script_call(&format!("{SPAWN}; {SPAWN}")))
        .then(|_| answer("Done."));
    reviewer.then(|_| answer("")).then(|_| answer("Checked."));
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen"); 2])
        .await;
    writer.last(1)
}

#[tokio::test]
async fn pickup_checks_calls_after_the_whole_tool_batch_in_results_and_history() {
    for journal in [true, false] {
        let directory = temporary();
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let mut room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
        if !journal {
            Arc::get_mut(&mut room.runner).unwrap().journal = None;
        }
        let mut bound = route(&room.routes, "writer");
        bound.memory = MemoryPolicy::Persistent(window());
        bound.memory_knobs = Some(knobs(window()));
        bound.limits.max_capability_calls = 2;
        writer
            .then(move |_| {
                let mut batch = script_call(&if journal {
                    format!("{SPAWN} & wait 1")
                } else {
                    SPAWN.to_owned()
                });
                batch
                    .tool_calls
                    .extend(tool_call("second", "bash", json!({"command": SPAWN})).tool_calls);
                batch
            })
            .then(|_| answer("Done."))
            .then(|_| answer("Both."));
        reviewer.then(|_| answer("")).then(|_| answer("Checked."));
        room.turn(&bound, room.inbound.clone()).await;
        let mut later = room.inbound.clone();
        later.text = "Who checked?".into();
        later.message_id = MessageId::Native("follow-up".into());
        room.turn(&bound, later).await;
        room.runner.thread_owner.drain().await;
        room.serving
            .finish(&[("POST", "/v1/subagents/local-qwen"); 2])
            .await;

        let prompt = writer.prompt(1);
        let results: Vec<_> = prompt
            .iter()
            .filter(|(role, _)| role == "tool")
            .map(|(_, text)| text.as_str())
            .collect();
        assert_eq!(results.len(), 2);
        assert!(!results[0].contains("Checked."));
        assert!(results[1].starts_with("Checked.\n[exit code: 0]\n"));
        let history = writer.prompt(2);
        let mut lines = Vec::new();
        let batch = results.join("\n");
        assert_eq!(call_warnings(&batch), 1, "{batch}");
        for (result, ending) in results.iter().zip([EMPTY_ANSWER, "completed"]) {
            let id = run_id(result);
            let line = result
                .lines()
                .find(|line| line.starts_with(&format!("[{id} ")))
                .unwrap();
            assert!(
                line.starts_with(&format!("[{id} {ending} · local-qwen ")),
                "{result}"
            );
            assert!(line.ends_with("tokens unknown]"), "{result}");
            assert!(!result.contains("goes on from here"), "{result}");
            assert_eq!(result.matches(" · local-qwen ").count(), 1);
            lines.push(line);
        }
        let replayed: Vec<_> = history
            .iter()
            .filter(|(role, _)| role == "tool")
            .map(|(_, text)| text.as_str())
            .collect();
        if journal {
            assert_eq!(replayed, results);
        } else {
            assert!(replayed.is_empty());
            let remembered: Vec<_> = history
                .iter()
                .flat_map(|(_, text)| text.lines())
                .filter(|line| line.contains(" · local-qwen "))
                .collect();
            assert_eq!(remembered, lines);
        }
    }
}

#[tokio::test]
async fn a_script_timeout_allows_pickup_in_the_next_script_of_the_same_turn() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room =
        AskingRoom::metered(directory.path(), &writer, Arc::new(Arc::clone(&reviewer))).await;
    let mut bound = route(&room.routes, "writer");
    bound.memory = MemoryPolicy::OneShot;
    bound.limits.max_capability_calls = 4;
    bound.limits.max_steps = 8;
    let live = Arc::clone(&room.calls);
    let parent = Arc::clone(&writer);
    let (send, worker) = std::sync::mpsc::sync_channel(1);
    reviewer
        .then(move |_| {
            send.send(Arc::downgrade(&live.histories.only_live_child()))
                .unwrap();
            wait_for("the parent sees the timeout", || parent.asked() > 1);
            answer("Too late.")
        })
        .then(|_| answer("Continued."));
    writer
        .then(|_| script_call(SPAWN))
        .then(move |prompt| {
            let id = run_id(&prompt.last().unwrap().1);
            let child = worker.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_for("the timed out worker has published its history", || {
                child.strong_count() == 0
            });
            script_call(&format!("dekopon agent message {id} 'Finish.'"))
        })
        .then(|_| answer("Done."));
    room.turn_timing_out_at(bound, &reviewer, 1).await;
    room.runner.thread_owner.drain().await;
    let timeout = writer.last(1);
    let id = run_id(&timeout);
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", &format!("{MESSAGE_PATH}/{id}")),
        ])
        .await;
    assert!(
        writer.last(2).starts_with("Continued."),
        "{}",
        writer.last(2)
    );
    assert!(
        timeout.contains(&format!("[{id} timed out after ")),
        "{timeout}"
    );
    assert!(
        timeout.ends_with(&format!(
            r#"dekopon agent message {id} "..." goes on from here]"#
        )),
        "{timeout}"
    );
}

#[tokio::test]
async fn a_refusal_after_a_paid_request_preserves_its_tokens_and_cost() {
    let capture = CaptureLayer::new();
    let _subscriber = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let directory = temporary();
    let writer = Arc::new(Steps::default());
    writer
        .then(|_| script_call(SPAWN))
        .then(|_| answer("Done."));
    let reviewer = ModelScript::results([
        Ok(priced_call(script_call("true"), 8_000, 1_000)),
        Err(dekopon_model::error::ProviderFailure::new(503, "slow down").into()),
    ]);
    let room = AskingRoom::metered(directory.path(), &writer, Arc::new(reviewer)).await;
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_capability_calls = 8;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen")])
        .await;
    let result = writer.last(1);
    let line = result.lines().last().unwrap();
    assert!(
        line.contains("failed: model request failed: HTTP 503") && line.contains(" · 9k tokens · "),
        "{result}"
    );
    assert_eq!(subagent_field(&capture, "usage.total_tokens"), "9000");
    assert_eq!(subagent_field(&capture, "usage.cost"), "0.25");
}

#[tokio::test]
async fn a_crashed_worker_cannot_offer_to_continue_from_incomplete_history() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    writer
        .then(|_| script_call(SPAWN))
        .then(|_| answer("Done."));
    reviewer.then(|_| panic!("worker interrupted"));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review.").await;
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_capability_calls = 8;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen")])
        .await;
    let result = writer.last(1);
    let line = result.lines().last().unwrap();
    assert!(
        line.starts_with(&format!("[{} failed: task panicked · ", run_id(line))),
        "{result}"
    );
    assert!(
        line.ends_with(
            " · tokens unknown · cannot continue: the subagent's history is incomplete]"
        ),
        "{result}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_helper_can_message_and_stop_its_background_helper_and_chat_sees_their_jobs() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let mounted = Mounted::with_policy(directory.path(), &asking_policy()).await;
    let models = Arc::new(Models {
        writer: Arc::new(Arc::clone(&writer)),
        reviewer: Arc::new(Arc::clone(&reviewer)),
    });
    let mut runner = journaled_runner(
        mounted.broker.clone(),
        models,
        &directory.path().join("journal"),
    );
    let session = Arc::get_mut(&mut runner).unwrap();
    session.jobs = Arc::new(crate::jobs::Jobs::new(3, Arc::clone(&session.thread_owner)));
    let mut inbound = message_from(SUBJECT, "Review");
    inbound.conversation = direct("second");
    let room = AskingRoom::serve(mounted, runner, routes().await, Arc::default(), inbound);
    let mut notices = room.runner.jobs.take_notices();
    let jobs = Arc::clone(&room.runner.jobs);
    writer
        .then(|_| script_call(&format!("{SPAWN} &")))
        .then(move |_| {
            wait_for("the third helper waits on its own job", || {
                jobs.waiting_for(dekopon_process::JobId::new(3))
            });
            script_call("jobs; jobs -p")
        })
        .then(|_| script_call("wait 1"))
        .then(|_| answer("Done."));
    reviewer
        .then(|_| script_call("dekopon agent spawn --model local-qwen middle"))
        .then(|_| script_call("dekopon agent spawn --model local-qwen leaf &"));
    for _ in 0..2 {
        let jobs = Arc::clone(&room.runner.jobs);
        reviewer.then(move |prompt| {
            if prompt.last().unwrap().1.starts_with("leaf") {
                assert!(!prompt.last().unwrap().1.contains(OFFER));
                script_call("dekopon agent message parent question; sleep 60 & wait")
            } else {
                wait_for("chat waits for its job", || {
                    jobs.waiting_for(dekopon_process::JobId::new(1))
                });
                script_call("jobs; dekopon agent message 2 hello")
            }
        });
    }
    reviewer
        .then(|prompt| {
            let id = run_id(&prompt.last().unwrap().1);
            script_call(&format!(
                "dekopon agent message {id} hello && kill {id}; echo killed=$?; wait 2; sleep 60 & kill 4; wait 4; echo; jobs --result 4 | jq -r .outcome"
            ))
        })
        .then(|_| answer("Stopped."))
        .then(|_| answer("Checked."));
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 10;
    bound.limits.max_capability_calls = 16;
    room.turn(&bound, room.inbound.clone()).await;
    tokio::time::timeout(Duration::from_secs(10), room.runner.thread_owner.drain())
        .await
        .expect("stopping the leaf also stops its sleeping job");
    let listing = reviewer.last(4);
    let id = run_id(&listing);
    assert!(
        listing.contains("[2] running")
            && listing.contains(&format!("{id} · job 3 · running"))
            && listing.contains(&format!("job 2 has {id}")),
        "{listing}"
    );
    let chat = writer.last(2);
    assert!(
        chat.contains(" · job 2 · running") && chat.contains(&format!("{id} · job 3 · running")),
        "{chat}"
    );
    assert!(chat.ends_with("1\n[exit code: 0]"), "{chat}");
    let stopped = reviewer.last(5);
    assert!(
        stopped.contains("accepted the message for its next step")
            && stopped.contains("killed=0")
            && stopped.contains("stopped")
            && stopped.lines().any(|line| line == "killed"),
        "{stopped}"
    );
    assert_eq!(room.runner.jobs.free_permits(), 3);
    assert!(notices.try_recv().is_err());
    let path = format!("{MESSAGE_PATH}/{id}");
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", "/v1/arrivals/message/parent"),
            ("POST", "/v1/arrivals/message/2"),
            ("POST", &path),
        ])
        .await;
}

#[tokio::test]
async fn a_nested_helpers_failed_commands_reach_only_its_parent() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    writer
        .then(|_| script_call(SPAWN))
        .then(|_| answer("Done."));
    reviewer
        .then(|_| script_call(SPAWN))
        .then(|_| script_call("dekopon agent spawn --model second-model test; true"))
        .then(|_| answer("Nested."))
        .then(|_| answer("Clear."));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 8;
    bound.limits.max_capability_calls = 8;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen"); 2])
        .await;

    let nested = reviewer.last(3);
    assert!(
        nested.ends_with(" · failed in its scripts: dekopon exit 126]"),
        "{nested}"
    );
    let result = writer.last(1);
    assert!(
        result.starts_with("Clear.") && !result.contains("failed in its scripts:"),
        "{result}"
    );
}

#[tokio::test]
async fn retries_and_cancelled_requests_count_once_and_nested_work_stays_with_its_parent() {
    use dekopon_model::inference::{AttemptOutcome, AttemptTiming, CallBudget, GenerateRequest};

    struct Attempts(Arc<Steps>);
    impl ModelFactory for Attempts {
        fn build_bound(
            &self,
            _: &Arc<ModelConfig>,
            _: tokio::runtime::Handle,
            _: tokio::sync::watch::Receiver<bool>,
        ) -> Result<SharedModel, SessionError> {
            Ok(Arc::new(Self(Arc::clone(&self.0))))
        }
    }

    impl ChatModel for Attempts {
        fn complete_metered(
            &self,
            request: GenerateRequest<'_>,
            on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
            budget: CallBudget<'_>,
        ) -> Result<AssistantTurn, InferenceError> {
            let timing = AttemptTiming {
                request_started: None,
                first_content: None,
                duration: Duration::ZERO,
            };
            let partial = |total| {
                Some(ModelUsage {
                    total_tokens: Some(total),
                    ..Default::default()
                })
            };
            match self.0.asked() {
                0 => {
                    (budget.admitted)()?;
                    (budget.report)(AttemptOutcome::Failed(None), timing, Some(Duration::ZERO));
                    (budget.admitted)()?;
                    (budget.report)(
                        AttemptOutcome::Failed(partial(7)),
                        timing,
                        Some(Duration::ZERO),
                    );
                }
                2 => {
                    (budget.admitted)()?;
                    (budget.report)(AttemptOutcome::Cancelled(partial(13)), timing, None);
                    self.0.prompts.lock().push(
                        request
                            .messages
                            .iter()
                            .map(task_time::payload_message)
                            .collect(),
                    );
                    return Err(InferenceError::Cancelled);
                }
                _ => {}
            }
            Stepped(Arc::clone(&self.0)).complete_metered(request, on_event, budget)
        }

        fn complete(
            &self,
            _: &[ModelMessage],
            _: &[ModelTool],
            _: &CompletionOptions,
            _: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            panic!("expected a metered request")
        }
    }

    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    writer
        .then(|_| script_call(&format!("{SPAWN} & wait 1 1")))
        .then(|_| answer("Done."));
    reviewer
        .then(|_| charged(script_call(SPAWN), 30, 2))
        .then(|_| charged(answer("Nested."), 4_000, 1_000))
        .then(|_| charged(answer("Continued."), 6, 2));
    let room = AskingRoom::metered(
        directory.path(),
        &writer,
        Arc::new(Attempts(Arc::clone(&reviewer))),
    )
    .await;
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 8;
    bound.limits.max_capability_calls = 8;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen"); 2])
        .await;

    let nested = reviewer.last(2);
    assert!(
        nested.starts_with("Nested.\n[exit code: 0]\n[s") && nested.ends_with(" · 5k tokens]"),
        "{nested}"
    );
    let result = writer.last(1);
    assert!(!result.contains(run_id(&nested)), "{result}");
    assert!(
        result.contains(&format!("[{} completed · ", run_id(&result)))
            && result.ends_with(" · 60 tokens]"),
        "{result}"
    );
}

fn run_id(text: &str) -> &str {
    text.split('[')
        .filter_map(|line| line.split_once(' '))
        .find_map(|(id, _)| id.strip_prefix('s')?.parse::<u64>().ok().map(|_| id))
        .unwrap_or_else(|| panic!("no subagent ID in {text}"))
}

async fn private_room(root: &Path, writer: &Arc<Steps>, reviewer: &Arc<Steps>) -> AskingRoom {
    use crate::follow::{FollowTable, STAY};
    let policy = format!(
        r#"{} @id("stay") permit(principal, action == Dekopon::Action::"{STAY}", resource);"#,
        logs::both_speakers()
    );
    let mounted = Mounted::configured(root, &policy, |config| {
        config["providers"]
            .as_array_mut()
            .unwrap()
            .push(json!(private_provider(root, "follow-provider.wasm")));
        config["capabilities"]["dekopon-provider-follow"] = json!({
            "constraints": {"timeoutMs": 2000}, "capabilities": {(STAY): {}}
        });
    })
    .await;
    let models = Arc::new(Models {
        writer: Arc::new(Arc::clone(writer)),
        reviewer: Arc::new(Arc::clone(reviewer)),
    });
    let store = durable_store(root);
    let mut runner = journaled_runner(mounted.broker.clone(), models, &root.join("journal"));
    let session = Arc::get_mut(&mut runner).unwrap();
    session.follow = Some(Arc::new(FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    )));
    session.running = crate::session::Folder::new(Some(Arc::clone(&store)));
    session.durable = Some(Arc::clone(&store));
    let calls = Arc::new(LiveCalls::new(
        crate::children::Histories::restore(store, SystemTime::now()).unwrap(),
    ));
    let routes = routes().await;
    let mut inbound = owned_slack_message("Review the draft.", false);
    inbound.transport = route(&routes, "writer").transport;
    inbound.thread_continuation = None;
    inbound.slack_room_text = Some(crate::transport::SlackRoomText::Authored(
        inbound.text.clone(),
    ));
    AskingRoom::serve(mounted, runner, routes, calls, inbound)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forgetting_the_opening_post_in_a_private_room_removes_its_helper_across_restart() {
    use crate::children::{HelperId, Histories};
    use dekopon_agent::memory_tools::Forgetting;
    let directory = temporary();
    let root = directory.path();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen elsewhere"))
        .then(|_| answer("Done."))
        .then(|_| script_call("dekopon agent spawn --model local-qwen review"))
        .then(|_| script_call("follow stay"))
        .then(|_| script_call("dekopon agent spawn --model local-qwen proofread"))
        .then(|_| answer("Checked."))
        .then(|_| script_call("dekopon agent list"))
        .then(|_| answer("Listed."))
        .then(|_| script_call("record find draft"))
        .then(|_| script_call("record forget --topic 'draft' 1"))
        .then(|_| answer("Removed."));
    reviewer
        .then(|_| answer("Done."))
        .then(|_| answer("Draft checked."))
        .then(|_| answer("No typos."));
    let room = private_room(root, &writer, &reviewer).await;
    let mut bound = route(&room.routes, "writer");
    bound.follow = true;
    bound.memory = MemoryPolicy::Persistent(window());
    bound.memory_knobs = Some(crate::config::MemoryKnobs {
        forgetting: Forgetting::On,
        ..knobs(window())
    });
    bound.limits.max_steps = 8;
    bound.limits.max_capability_calls = 8;
    let mut dm = message_from(SUBJECT, "Check elsewhere.");
    dm.conversation = direct("second");
    room.turn(&bound, dm).await;
    room.turn(&bound, room.inbound.clone()).await;
    assert_eq!(journal_files(&root.join("journal"), &bound).len(), 3);
    assert_eq!(reviewer.asked(), 3);
    let [elsewhere, review, proofread] =
        [1, 3, 5].map(|step| HelperId(run_id(&writer.last(step))[1..].parse().unwrap()));
    let post = |number, text: &str| {
        let mut inbound = room.inbound.clone();
        inbound.message_id = MessageId::Native(format!("1700000000.{number:06}"));
        inbound.text = text.into();
        inbound.slack_room_text = Some(crate::transport::SlackRoomText::Authored(text.into()));
        inbound
    };
    let mut list = post(3, "List helpers.");
    list.slack_private_follow = true;
    room.turn(&bound, list).await;
    let listing = writer.last(7);
    assert!(
        listing.contains("review")
            && listing.contains("proofread")
            && !listing.contains("elsewhere"),
        "{listing}"
    );
    room.turn(&bound, post(4, "Forget that.")).await;
    room.runner.thread_owner.drain().await;
    let spawn = ("POST", "/v1/subagents/local-qwen");
    room.serving
        .finish(&[spawn, spawn, spawn, ("POST", LOGS_PATH)])
        .await;
    assert!(
        writer.last(10).contains("Removed 1 records"),
        "{}",
        writer.last(10)
    );
    let only_elsewhere = |histories: &Histories| {
        assert_eq!(histories.restart_state(elsewhere), Some("ended"));
        assert_eq!(histories.restart_state(review), None);
        assert_eq!(histories.restart_state(proofread), None);
    };
    only_elsewhere(&room.calls.histories);
    drop((room.runner, room.calls));
    let restored = Histories::restore(durable_store(root), SystemTime::now()).unwrap();
    only_elsewhere(&restored);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shared_turn_stopped_for_shutdown_names_the_helper_it_was_waiting_for() {
    let directory = temporary();
    let root = directory.path();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    writer.then(|_| script_call("dekopon agent spawn --model local-qwen review"));
    reviewer.then(|_| script_call("sleep 60"));
    let room = private_room(root, &writer, &reviewer).await;
    let mut bound = route(&room.routes, "writer");
    bound.memory = MemoryPolicy::Persistent(window());
    bound.memory_knobs = Some(knobs(window()));
    let mut inbound = room.inbound.clone();
    inbound.slack_private_follow = true;
    tokio::join!(room.turn(&bound, inbound), async {
        yield_until("helper started", || reviewer.asked() == 1).await;
        room.runner.running.leave_files();
        assert!(room.runner.gate.stop_for_shutdown().is_empty());
    });
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen")])
        .await;
    let store = room.runner.durable.as_ref().unwrap();
    let id: String = store
        .hold_for_test()
        .query_row("SELECT id FROM helper_histories", [], |row| row.get(0))
        .unwrap();
    let now = SystemTime::now();
    let restored = crate::children::Histories::restore(Arc::clone(store), now).unwrap();
    crate::session::Start {
        assets: &room.runner.assets,
        histories: &restored,
        folder: &room.runner.running,
        journal: room.runner.journal.as_deref(),
        follow: room.runner.follow.as_ref(),
        routes: &room.routes,
        now,
    }
    .recover(&BTreeMap::new())
    .unwrap();
    let saved = only_saved_turn(&root.join("journal"), &bound);
    let note = format!(
        r#"{id} stopped when the gateway restarted. Continue with dekopon agent message {id} \"...\"."#
    );
    assert_eq!(saved.matches(&note).count(), 1, "{saved}");
}

async fn job_room(root: &Path, writer: &Arc<Steps>, reviewer: &Arc<Steps>) -> AskingRoom {
    use repeats::{Chat, post, slack_routes};

    let mounted = Mounted::with_policy(root, &asking_policy()).await;
    let models = Arc::new(Models {
        writer: Arc::new(Arc::clone(writer)),
        reviewer: Arc::new(Arc::clone(reviewer)),
    });
    let mut runner = journaled_runner(mounted.broker.clone(), models, &root.join("journal"));
    let session = Arc::get_mut(&mut runner).unwrap();
    let offers = super::wakes::wake_store(root);
    let store = Arc::clone(offers.durable_for_test().unwrap());
    session.running = crate::session::Folder::new(Some(Arc::clone(&store)));
    session.jobs = Arc::new(
        crate::jobs::Jobs::new(2, Arc::clone(&session.thread_owner))
            .with_folder(Arc::clone(&session.running), offers.reserved_job_ids())
            .with_ended_jobs(offers),
    );
    session.durable = Some(Arc::clone(&store));
    let calls = Arc::new(LiveCalls::new(
        crate::children::Histories::restore(store, SystemTime::now()).unwrap(),
    ));
    let routes = slack_routes(root, Chat::Direct).await;
    let inbound = post(Chat::Direct, 9, "1700000000.000001", "Review the draft.");
    AskingRoom::serve(mounted, runner, routes, calls, inbound)
}

async fn restarted_helper_room(
    root: &Path,
    writer: &Arc<Steps>,
    outcome: dekopon_process::JobOutcome,
) -> AskingRoom {
    let interrupted = outcome == dekopon_process::JobOutcome::Interrupted;
    let reviewer = Arc::new(Steps::default());
    writer
        .then(|_| script_call(&format!("{SPAWN} &")))
        .then(|_| answer("Started."));
    reviewer
        .then(|_| {
            script_call(&format!(
                "dekopon agent spawn --model second-model test | cat & wait; {SPAWN}; echo step-$((3+4))"
            ))
        })
        .then(|_| answer("Nested."))
        .then(move |_| {
            if interrupted {
                script_call("sleep 60")
            } else {
                answer("Checked.")
            }
        });
    {
        let room = job_room(root, writer, &reviewer).await;
        room.turn(&route(&room.routes, "writer"), room.inbound.clone())
            .await;
        if interrupted {
            yield_until("second step", || reviewer.asked() == 3).await;
            room.runner.jobs.seal();
        }
        room.runner.thread_owner.drain().await;
        room.serving
            .finish(&[("POST", "/v1/subagents/local-qwen"); 2])
            .await;
        let step = reviewer.last(2);
        assert!(step.contains(" completed · "), "{step}");
        assert!(
            step.contains("[failed, script continued: job 2: dekopon exit 126]"),
            "{step}"
        );
    }
    job_room(root, writer, &reviewer).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovered_result_reports_the_helpers_failure_once_per_parent_script() {
    let directory = temporary();
    let writer = Arc::new(Steps::default());
    let room = restarted_helper_room(
        directory.path(),
        &writer,
        dekopon_process::JobOutcome::Succeeded,
    )
    .await;
    writer
        .then(|_| script_call("jobs --result 1"))
        .then(|_| script_call("jobs --result 1 | jq -r .output; wait 1"))
        .then(|_| answer("Done."));
    let settled = room.settled();
    room.serve_until(
        Arc::clone(&room.driver) as Arc<dyn ChatDriver>,
        None,
        move || settled(1),
    )
    .await;
    room.serving.finish(&[]).await;

    let notice = writer.last(2);
    assert!(
        notice.contains("job 1, ended before that: `jobs --result 1`"),
        "{notice}"
    );
    assert!(!notice.contains("[failed, script continued:"), "{notice}");
    let result = writer.last(3);
    let waited = writer.last(4);
    let (json, report) = result.split_once("\n[exit code: 0]").unwrap();
    let (output, after_wait) = waited.split_once("\n[exit code: 0]").unwrap();
    let job: Value = serde_json::from_str(json).unwrap();
    assert_eq!(job["outcome"], "succeeded");
    assert_eq!(job["exit"], 0);
    let id = job["subagents"][0]["id"].as_str().unwrap();
    assert!(job["subagents"][0].get("report").is_none());
    let step = job["output"].as_str().unwrap();
    assert!(step.contains("step-7"), "{step}");
    assert_eq!(output, format!("{step}\n{step}"));
    for (text, report) in [(json, report), (output, after_wait)] {
        assert!(!text.contains("failed in its scripts:"), "{text}");
        assert!(!text.contains("[failed, script continued:"), "{text}");
        assert!(!text.contains(" completed · "), "{text}");
        assert_eq!(
            report
                .matches("failed in its scripts: dekopon exit 126")
                .count(),
            1,
            "{report}"
        );
        assert!(
            report.starts_with(&format!("\n[{id} completed · ")),
            "{report}"
        );
        assert_eq!(report.lines().count(), 2, "{report}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovered_helper_steps_keep_reports_out_of_wait_and_result_output() {
    use dekopon_process::JobOutcome;
    for expected in [JobOutcome::Succeeded, JobOutcome::Interrupted] {
        let directory = temporary();
        let writer = Arc::new(Steps::default());
        let room = restarted_helper_room(directory.path(), &writer, expected).await;
        let notices = room
            .runner
            .jobs
            .recover(
                room.calls.histories.clone(),
                Arc::clone(&room.routes),
                BTreeMap::new(),
            )
            .await;
        assert_eq!(notices.len(), 1);
        let jobs = room
            .runner
            .jobs
            .list(&crate::jobs::JobOwner::of(&room.inbound));
        let (outcome, _) = super::jobs_e2e::finished(&jobs[0]);
        if expected == JobOutcome::Interrupted {
            assert_eq!(outcome, dekopon_process::JobOutcome::Interrupted);
        } else {
            assert_eq!(outcome, dekopon_process::JobOutcome::Succeeded);
            let report = jobs[0].subagents[0].to_string();
            assert!(
                report.contains(" · failed in its scripts: dekopon exit 126"),
                "{report}"
            );
        }
        let anchor =
            crate::wake::Anchor::for_job(&room.inbound, &route(&room.routes, "writer")).unwrap();
        let limits = dekopon_process::Limits::default();
        let invoker = super::jobs_e2e::ProbeInvoker(crate::jobs::JobContext::for_turn(
            Arc::clone(&room.runner.jobs),
            &room.inbound,
            anchor,
            room.broker.clone(),
            limits,
        ));
        let shell = dekopon_shell::Interpreter::new(limits, dekopon_test_support::shell_threads());
        let run = |script| tokio::task::block_in_place(|| shell.run(script, &invoker));
        let result = run("jobs --result 1 | jq -r .output").output;
        let waited = run("wait 1").output;
        room.serving.finish(&[]).await;
        assert_eq!(result, waited);
        assert!(result.contains("step-7"), "{result}");
        assert!(!result.contains("[failed, script continued:"), "{result}");
        assert!(!result.contains("failed in its scripts:"), "{result}");
        assert!(!result.contains(" completed · "), "{result}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_helper_can_follow_each_child_from_only_its_interrupted_wait() {
    for tasks in [&["draft"][..], &["draft", "notes"]] {
        interrupt_helper_jobs(tasks, "wait").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_keeps_a_helpers_child_before_the_job_is_collected() {
    interrupt_helper_jobs(&["draft"], "sleep 60").await;
}

async fn interrupt_helper_jobs(tasks: &'static [&'static str], after: &'static str) {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    writer.then(|_| script_call(SPAWN));
    reviewer
        .then(|_| script_call("dekopon agent spawn --model local-qwen earlier & wait"))
        .then(|_| answer("Already finished."))
        .then(move |_| {
            let jobs = tasks
                .iter()
                .map(|task| format!("dekopon agent spawn --model local-qwen {task} & "))
                .collect::<String>();
            script_call(&format!("{jobs}{after}"))
        });
    for _ in 0..2 * tasks.len() {
        reviewer.then(|prompt| {
            if prompt.last().unwrap().0 == "tool" {
                script_call("dekopon agent models; sleep 60")
            } else {
                script_call("echo prior-work")
            }
        });
    }
    let room = job_room(directory.path(), &writer, &reviewer).await;
    cut_helper_room(room, directory.path(), tasks, |room| {
        after != "wait" || room.runner.jobs.waiting_for(dekopon_process::JobId::new(2))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_spawn_from_an_earlier_job_stays_out_of_the_current_wait() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = job_room(directory.path(), &writer, &reviewer).await;
    writer.then(|_| script_call(SPAWN));
    reviewer.then(|_| {
        script_call("{ dekopon agent spawn --model local-qwen gate; dekopon agent spawn --model local-qwen earlier; } &")
    });
    for _ in 0..5 {
        let jobs = Arc::clone(&room.runner.jobs);
        reviewer.then(move |prompt| {
            let (_, last) = prompt.last().unwrap();
            match last.lines().next().unwrap() {
                "gate" => {
                    wait_for("the next script waits on draft", || {
                        jobs.waiting_for(dekopon_process::JobId::new(2))
                    });
                    answer("Go.")
                }
                "earlier" => answer("Finished."),
                "draft" => script_call("echo prior-work"),
                "prior-work" => script_call("dekopon agent models; sleep 60"),
                _ => script_call("dekopon agent spawn --model local-qwen draft & wait"),
            }
        });
    }
    cut_helper_room(room, directory.path(), &["draft"], |room| {
        reviewer.asked() == 6 && room.runner.jobs.free_permits() == 1
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_explicit_wait_recovers_the_child_that_opened_in_the_previous_script_once() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = job_room(directory.path(), &writer, &reviewer).await;
    writer.then(|_| script_call(SPAWN));
    reviewer.then(|_| script_call("dekopon agent spawn --model local-qwen draft &"));
    for _ in 0..3 {
        let requests = Arc::clone(&room.serving.received);
        reviewer.then(move |prompt| {
            let (_, last) = prompt.last().unwrap();
            match last.lines().next().unwrap() {
                "draft" => script_call("echo prior-work"),
                "prior-work" => script_call("dekopon agent models; sleep 60"),
                _ => {
                    wait_for("the job's child has started", || {
                        requests
                            .lock()
                            .iter()
                            .any(|(_, path)| path == SUBAGENTS_PATH)
                    });
                    script_call("wait 1 1")
                }
            }
        });
    }
    cut_helper_room(room, directory.path(), &["draft"], |room| {
        room.runner.jobs.waiting_for(dekopon_process::JobId::new(1))
    })
    .await;
}

async fn cut_helper_room(
    room: AskingRoom,
    root: &Path,
    tasks: &[&str],
    ready: impl Fn(&AskingRoom) -> bool,
) {
    let copy = temporary();
    let bound = route(&room.routes, "writer");
    let store = room.runner.durable.as_ref().unwrap();
    let mut notices = room.runner.jobs.take_notices();
    tokio::join!(room.turn(&bound, room.inbound.clone()), async {
        yield_until("the helper waits while each child runs its tool", || {
            if !ready(&room) {
                return false;
            }
            let requests = room.serving.received.lock();
            requests
                .iter()
                .filter(|(_, path)| path == SUBAGENTS_PATH)
                .count()
                == tasks.len()
        })
        .await;
        let snapshot = copy.path().join("wakes/state.sqlite");
        fs::create_dir(snapshot.parent().unwrap()).unwrap();
        store
            .hold_for_test()
            .execute("VACUUM INTO ?1", [snapshot.to_str().unwrap()])
            .unwrap();
        assert!(room.runner.gate.stop_for_shutdown().is_empty());
    });
    room.runner.thread_owner.drain().await;
    room.serving.stop().await;
    assert!(notices.try_recv().is_err());

    drop(room.runner);
    drop(room.calls);
    follow_saved_children(copy.path(), tasks).await;
    follow_saved_children(root, tasks).await;
}

async fn follow_saved_children(root: &Path, tasks: &[&str]) {
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = job_room(root, &writer, &reviewer).await;
    let store = room.runner.durable.as_ref().unwrap();
    let restored = store.restore(SystemTime::now()).unwrap();
    assert!(restored.interrupted_jobs.is_empty());
    let saved =
        |task: &str| -> String {
            store.hold_for_test().query_row(
                "SELECT id FROM helper_histories WHERE json_extract(identity, '$.spawn.task') = ?1",
                [task], |row| row.get(0),
            ).unwrap()
        };
    let parent = saved("review");
    let children = tasks.iter().map(|task| saved(task)).collect::<Vec<_>>();
    for id in children.iter().chain([&parent]) {
        let command = format!("dekopon agent message {id} Continue.");
        writer.then(move |_| script_call(&command));
    }
    writer.then(|_| answer("Done."));
    fn directions(text: &str) -> impl Iterator<Item = &str> {
        text.lines().filter_map(|line| {
            line.split_once("dekopon agent message ")?
                .1
                .split_once(" \"...\"")
                .map(|(id, _)| id)
        })
    }
    reviewer.then(|prompt| {
        let cut = &prompt[prompt.len() - 2].1;
        let commands = directions(cut)
            .map(|id| format!("dekopon agent message {id} Finish."))
            .collect::<Vec<_>>();
        if commands.is_empty() {
            answer("No directions.")
        } else {
            script_call(&commands.join("; "))
        }
    });
    for _ in tasks {
        reviewer.then(|_| answer("Checked."));
    }
    reviewer.then(|_| answer("Reviewed."));
    room.turn(&route(&room.routes, "writer"), room.inbound.clone())
        .await;
    room.runner.thread_owner.drain().await;
    let requests = room.serving.stop().await;
    let resumed = reviewer.prompt(0);
    let (role, cut) = &resumed[resumed.len() - 2];
    assert_eq!(role, "tool");
    assert!(cut.contains("may have taken effect"), "{cut}");
    let followed = directions(cut).collect::<Vec<_>>();
    assert_eq!(followed.len(), tasks.len(), "{cut}");
    for (index, id) in children.iter().enumerate() {
        assert!(followed.contains(&id.as_str()), "{cut}");
        assert!(
            writer
                .last(index + 1)
                .starts_with(&format!("no subagent {id} of yours in this chat"))
        );
    }
    let expected = children
        .iter()
        .chain([&parent])
        .map(String::as_str)
        .chain(followed)
        .map(|id| ("POST".to_owned(), format!("{MESSAGE_PATH}/{id}")))
        .collect::<Vec<_>>();
    assert_eq!(requests, expected);
    assert_eq!(reviewer.asked(), tasks.len() + 2);
    for index in 1..=tasks.len() {
        let child = reviewer.prompt(index);
        let tools = child.iter().filter(|(role, _)| role == "tool");
        assert_eq!(
            tools
                .filter(|(_, text)| text == "prior-work\n[exit code: 0]")
                .count(),
            1
        );
        assert!(child.last().unwrap().1.ends_with("Finish."));
    }
    assert!(reviewer.last(tasks.len() + 1).starts_with("Checked."));
    assert_eq!(room.driver.replies(), ["Done."]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_jobs_restart_notice_resumes_its_subagent_without_repeating_the_tool() {
    const RESULT: &str = "local-qwen  qwen3 [you]\n[exit code: 0]";
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review &"))
        .then(|_| answer("Started."));
    reviewer
        .then(|_| script_call("dekopon agent models"))
        .then(|_| script_call("sleep 60"));
    let id = {
        let room = job_room(directory.path(), &writer, &reviewer).await;
        let settled = room.settled();
        let working = Arc::clone(&reviewer);
        let jobs = Arc::clone(&room.runner.jobs);
        room.converse_with(Arc::clone(&room.driver) as Arc<dyn ChatDriver>, move || {
            settled(1);
            wait_for("the subagent saw the tool result", || working.asked() == 2);
            assert_eq!(jobs.activity().running, 1);
        })
        .await;
        room.serving
            .finish(&[
                ("POST", "/v1/subagents/local-qwen"),
                ("GET", SUBAGENTS_PATH),
            ])
            .await;
        assert_eq!(room.driver.replies(), ["Started."]);
        assert_eq!(reviewer.last(1), RESULT);
        let jobs = room
            .runner
            .jobs
            .list(&crate::jobs::JobOwner::of(&room.inbound));
        jobs[0].subagents[0].details.id.clone()
    };

    let room = job_room(directory.path(), &writer, &reviewer).await;
    let waiting = Arc::clone(&reviewer);
    let jobs = Arc::clone(&room.runner.jobs);
    writer
        .then(move |prompt| {
            assert_eq!(jobs.activity().running, 0);
            assert_eq!(waiting.asked(), 2);
            let Some((_, advice)) = prompt.last().unwrap().1.split_once("Continue with ") else {
                return answer("No continuation offered.");
            };
            let (command, _) = advice.split_once(" \"...\"").unwrap();
            script_call(&format!("{command} 'Finish.'"))
        })
        .then(|_| answer("Done."));
    reviewer.then(|_| answer("Checked."));
    let settled = room.settled();
    room.serve_until(
        Arc::clone(&room.driver) as Arc<dyn ChatDriver>,
        None,
        move || settled(1),
    )
    .await;
    let requests = room.serving.stop().await;
    assert!(
        writer
            .prompt(2)
            .iter()
            .any(|(role, text)| role == "assistant" && text == "Started.")
    );
    let notice = writer.last(2);
    assert!(notice.contains("job 1, cut after"), "{notice}");
    assert!(notice.contains(&id), "{notice}");
    let note = format!(
        r#"{id} stopped when the gateway restarted. Continue with dekopon agent message {id} "..."."#
    );
    assert_eq!(notice.matches(&note).count(), 1, "{notice}");
    assert_eq!(requests, [("POST".into(), format!("{MESSAGE_PATH}/{id}"))]);
    assert_eq!(reviewer.asked(), 3);
    let resumed = reviewer.prompt(2);
    assert_eq!(
        resumed
            .iter()
            .filter(|(role, text)| role == "tool" && text == RESULT)
            .count(),
        1
    );
    assert!(resumed.last().unwrap().1.ends_with("Finish."));
    assert!(
        writer.last(3).starts_with("Checked.\n[exit code: 0]"),
        "{}",
        writer.last(3)
    );
    assert_eq!(room.driver.replies(), ["Done."]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parent_without_a_journal_remembers_the_id_without_replaying_script_output() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let mut room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
    Arc::get_mut(&mut room.runner).unwrap().journal = None;
    let mut bound = route(&room.routes, "writer");
    bound.memory = MemoryPolicy::Persistent(window());
    bound.memory_knobs = Some(knobs(window()));
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review"))
        .then(|_| answer("Checked."))
        .then(|prompt| {
            let history = prompt
                .iter()
                .find(|(_, line)| line.contains(" completed · local-qwen "))
                .unwrap();
            script_call(&format!("kill {}", run_id(&history.1)))
        })
        .then(|_| answer("Done."));
    reviewer.then(|_| answer("private-output"));
    room.turn(&bound, room.inbound.clone()).await;
    let mut later = room.inbound.clone();
    later.text = "Who checked?".into();
    later.message_id = MessageId::Native("follow-up".into());
    room.turn(&bound, later).await;
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen")])
        .await;
    let first = writer.last(1);
    let id = run_id(&first);
    assert!(
        writer
            .last(3)
            .contains(&format!("subagent {id} already stopped.")),
        "{}",
        writer.last(3)
    );
    let history = writer.prompt(2);
    assert!(history.iter().any(|(_, text)| text == "Checked."));
    assert!(
        history
            .iter()
            .all(|(_, text)| !text.contains("private-output"))
    );
    let line = first.lines().last().unwrap();
    assert!(line.starts_with(&format!("[{id} completed · ")));
    assert_eq!(
        history
            .iter()
            .filter(|(_, text)| text.contains(line))
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreground_fallback_files_only_its_own_subagent_with_the_job() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 8;
    bound.limits.max_capability_calls = 8;
    writer
        .then(|_| script_call("sleep 60 & sleep 60 & dekopon agent spawn --model local-qwen unrelated; dekopon agent spawn --model local-qwen review &"))
        .then(|_| script_call("jobs"))
        .then(|_| script_call("wait 3 3"))
        .then(|_| script_call("jobs --result 3"))
        .then(|_| answer("Done."));
    reviewer
        .then(|_| answer("Other."))
        .then(|_| answer("Checked."));
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.jobs.seal();
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen"); 2])
        .await;
    let start = writer.last(1);
    assert!(start.contains("all 2 background slots are busy"), "{start}");
    assert_eq!(start.matches(" completed · ").count(), 2, "{start}");
    let line = start.lines().last().unwrap();
    let id = run_id(line);
    for output in [writer.last(2), writer.last(3), writer.last(4)] {
        assert_eq!(output.matches(id).count(), 1, "{output}");
        assert!(!output.contains("unrelated"), "{output}");
    }
    assert!(writer.last(3).contains("Checked."));
    assert!(writer.last(4).contains("Checked."));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_in_a_job_passes_the_subagent_summary_to_its_parent_once() {
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 8;
    writer
        .then(|_| {
            script_call("{ dekopon agent spawn --model local-qwen review & wait; } & wait 1 1")
        })
        .then(|_| script_call("jobs --result 1"))
        .then(|_| answer("Done."));
    reviewer.then(|_| answer("Checked."));
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen")])
        .await;
    let wait = writer.last(1);
    assert!(wait.contains("Checked."), "{wait}");
    let id = run_id(&wait);
    assert_eq!(wait.matches(id).count(), 1);
    assert!(writer.last(2).contains(id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forgetting_across_pooled_threads_drops_a_thread_owned_subagent() {
    use dekopon_agent::memory_tools::Forgetting;
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
    let mut bound = route(&room.routes, "writer");
    let memory = MemoryWindow {
        level: crate::config::MemoryLevel::Channel,
        ..window()
    };
    bound.memory = MemoryPolicy::Persistent(memory);
    bound.memory_knobs = Some(crate::config::MemoryKnobs {
        forgetting: Forgetting::On,
        ..knobs(memory)
    });
    bound.limits.max_steps = 8;
    writer
        .then(|_| script_call("dekopon agent spawn --model local-qwen review"))
        .then(|_| answer("Checked."));
    reviewer
        .then(|_| answer("Draft checked."))
        .then(|_| answer("Continued."));
    let post = |id, root, text| {
        let mut msg = super::slack_room_journal::room_message("u9xyz", id, root, text);
        msg.transport.clone_from(&bound.transport);
        msg.assets.clear();
        msg
    };
    let root = "1700000000.000001";
    let other = "1700000000.000002";
    room.turn(&bound, post(root, root, "Review the draft."))
        .await;
    let id = run_id(&writer.last(1)).to_owned();
    let send = format!("dekopon agent message {id} continue");
    writer
        .then({
            let send = send.clone();
            move |_| script_call(&send)
        })
        .then(|_| script_call("record find draft"))
        .then(|_| script_call("record forget --topic 'draft' 1"))
        .then(|_| answer("Removed."))
        .then(move |_| script_call(&send))
        .then({
            let read = format!("dekopon agent logs {id}");
            move |_| script_call(&read)
        })
        .then(|_| answer("Done."));
    room.turn(&bound, post(other, other, "Forget the draft."))
        .await;
    room.turn(&bound, post("1700000000.000003", root, "Continue."))
        .await;
    room.runner.thread_owner.drain().await;
    let path = format!("{MESSAGE_PATH}/{id}");
    room.serving
        .finish(&[
            ("POST", "/v1/subagents/local-qwen"),
            ("POST", &path),
            ("POST", &path),
            ("POST", LOGS_PATH),
        ])
        .await;
    assert!(
        writer.last(5).contains("Removed 1 records"),
        "{}",
        writer.last(5)
    );
    assert!(writer.last(3).starts_with("Continued."));
    assert!(
        writer
            .last(7)
            .starts_with(&format!("no subagent {id} of yours in this chat"))
    );
    assert!(
        writer
            .last(8)
            .starts_with(&format!("no log for {id} under your current access"))
    );
    assert_eq!(reviewer.asked(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_delivers_the_answer_and_other_output_when_the_history_is_too_large() {
    for via_notice in [true, false] {
        let directory = temporary();
        let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
        let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
        let settled = room.settled();
        let start = "{ echo before; dekopon agent spawn --model local-qwen review; } &";
        if via_notice {
            writer
                .then(move |_| script_call(start))
                .then(|_| answer("Started."));
        } else {
            writer.then(move |_| script_call(&format!("{start} wait 1")));
        }
        writer
            .then(|_| script_call("jobs --result 1"))
            .then(|prompt| {
                let job: Value =
                    serde_json::from_str(prompt.last().unwrap().1.lines().next().unwrap()).unwrap();
                let id = job["subagents"][0]["id"].as_str().unwrap();
                script_call(&format!("dekopon agent logs {id}; kill {id}"))
            })
            .then(|_| answer("Done."));
        reviewer
            .then(move |_| {
                if via_notice {
                    settled(1);
                }
                let mut call = script_call("echo settled");
                call.content = Some("x".repeat(4 * 1024 * 1024));
                call
            })
            .then(|_| answer("Checked."));
        room.converse(if via_notice { 2 } else { 1 }).await;
        let delivery = if via_notice {
            writer
                .prompt(2)
                .into_iter()
                .map(|(_, text)| text)
                .collect::<Vec<_>>()
                .join("\n")
        } else {
            writer.last(1)
        };
        let id = run_id(&delivery).to_owned();
        assert_eq!(
            delivery.matches(&format!("[{id} completed · ")).count(),
            1,
            "{delivery}"
        );
        assert!(
            delivery.find("Checked.").unwrap() < delivery.find(&format!("[{id} ")).unwrap(),
            "{delivery}"
        );
        assert!(delivery.contains("cannot continue: the subagent's history exceeds 4 MiB"));
        for output in [delivery, writer.last(if via_notice { 3 } else { 2 })] {
            assert!(
                output.contains(&id) && output.contains("before") && output.contains("Checked."),
                "{output}"
            );
            assert!(output.contains("history exceeds 4 MiB"), "{output}");
        }
        let refusal = writer.last(if via_notice { 4 } else { 3 });
        assert_eq!(
            refusal,
            format!(
                "the subagent's history exceeds 4 MiB. Check its work before starting again\n\
                 subagent {id} already stopped. If its history is available, try `dekopon agent message {id} \"...\"`. If it cannot continue, check its work before starting again.\n\
                 [failed, script continued: dekopon exit 1]\n\
                 [exit code: 1]"
            )
        );
        assert_eq!(reviewer.asked(), 2);
        room.serving
            .finish(&[("POST", "/v1/subagents/local-qwen"), ("POST", LOGS_PATH)])
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tagged_and_followed_turns_share_the_job_and_resume_its_subagent_by_id() {
    use crate::follow::{FollowHome, FollowTable, FollowTicket};
    for tagged_first in [true, false] {
        let directory = temporary();
        let writer = Arc::new(Steps::default());
        let reviewer = Arc::new(Steps::default());
        let policy =
            asking_policy().replace(r#"principal == Dekopon::Principal::"alice""#, "principal");
        let mut room = AskingRoom::open_on(
            directory.path(),
            &writer,
            &reviewer,
            owned_slack_message("Check", false),
            routes().await,
            &policy,
        )
        .await;
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        Arc::get_mut(&mut room.runner).unwrap().follow = Some(Arc::clone(&table));
        let mut bound = route(&room.routes, "writer");
        bound.follow = true;
        bound.memory = MemoryPolicy::Persistent(window());
        bound.memory_knobs = Some(knobs(window()));
        bound.limits.max_steps = 8;
        bound.limits.max_capability_calls = 8;
        let key = bound.follow_key(&owned_slack_message("Check", false).conversation);
        table
            .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
            .unwrap();
        let FollowTicket::Active { invitation, .. } = table.ticket(&key, SystemTime::now()) else {
            panic!()
        };
        writer
            .then(|_| script_call("dekopon agent spawn --model local-qwen 'Read the fixture.' &"))
            .then(|_| answer("Started."))
            .then(|_| script_call("wait 1"))
            .then(|_| script_call("jobs --result 1"))
            .then(|prompt| {
                let id = run_id(
                    &prompt
                        .iter()
                        .rev()
                        .find(|(_, text)| text.contains("[s") && text.contains("local-qwen"))
                        .unwrap()
                        .1,
                );
                script_call(&format!("dekopon agent message {id} 'What color?'"))
            })
            .then(|_| script_call("dekopon agent list"))
            .then(|_| answer("Green."))
            .then(|_| script_call("dekopon agent list"))
            .then(|_| answer("Done."));
        reviewer
            .then(|_| script_call("echo fixture-green"))
            .then(|_| answer("Checked."))
            .then(|_| answer("green"));
        for (index, tagged) in [tagged_first, !tagged_first, tagged_first]
            .into_iter()
            .enumerate()
        {
            let mut inbound =
                owned_slack_message(["Check", "What color?", "Thanks"][index], !tagged);
            inbound.transport = bound.transport.to_string();
            inbound.thread_continuation = None;
            inbound.slack_private_follow = true;
            inbound.slack_room_text = Some(crate::transport::SlackRoomText::Authored(
                inbound.text.clone(),
            ));
            let number = format!("1700000000.{:06}", index + 2);
            inbound.message_id = if tagged {
                MessageId::Native(number)
            } else {
                MessageId::Follow(number, invitation)
            };
            run_session_serving(
                Arc::clone(&room.runner),
                bound.clone(),
                (inbound, Default::default()),
                Arc::clone(&room.driver) as Arc<dyn ChatDriver>,
                room.generation.load().serving(Some(&room.calls)),
                |_, _| None,
            )
            .await;
            room.runner.thread_owner.drain().await;
        }
        let wait = writer.last(3);
        assert!(
            wait.contains("Checked.") && !wait.contains("fixture-green"),
            "{wait}"
        );
        let id = run_id(&wait);
        let result = writer.last(4);
        assert!(
            result.contains(id)
                && result.contains("Read the fixture.")
                && result.contains("Checked."),
            "{result}"
        );
        let resumed = writer.last(5);
        assert!(
            resumed.starts_with(&format!(
                "green\n[exit code: 0]\n[{id} completed · local-qwen default · "
            )),
            "{resumed}"
        );
        assert!(resumed.ends_with(" s · tokens unknown]"), "{resumed}");
        assert!(
            writer
                .prompt(7)
                .iter()
                .any(|(_, text)| text.contains(id) && text.contains("green")),
            "{:?}",
            writer
                .prompt(7)
                .iter()
                .filter(|(role, _)| role != "system")
                .collect::<Vec<_>>()
        );
        assert_eq!(writer.last(6), writer.last(8));
        assert!(
            writer.last(6).starts_with(&format!("{id}  completed")),
            "{}",
            writer.last(6)
        );
        assert_eq!(reviewer.asked(), 3);
        let prompt = reviewer.prompt(2);
        assert_eq!(
            prompt
                .iter()
                .filter(|(role, text)| role == "tool" && text.contains("fixture-green"))
                .count(),
            1
        );
        assert!(prompt[prompt.len() - 2].1.contains("Checked."));
        assert!(prompt.last().unwrap().1.ends_with("What color?"));
        assert_eq!(room.driver.replies(), ["Started.", "Green.", "Done."]);
        room.serving
            .finish(&[
                ("POST", "/v1/subagents/local-qwen"),
                ("POST", &format!("{MESSAGE_PATH}/{id}")),
                ("POST", LOGS_PATH),
                ("POST", LOGS_PATH),
            ])
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_background_spawn_and_pickup_share_only_the_requested_pictures() {
    let directory = temporary();
    let writer = Arc::new(Steps::default());
    writer.then(|_| script_call("dekopon agent spawn --model local-qwen --asset chat-asset:2 --asset chat-asset:99 review"))
        .then(|_| script_call("dekopon agent spawn --model local-qwen --asset chat-asset:2 review & wait"))
        .then(|prompt| script_call(&format!("dekopon agent message {} --asset chat-asset:1 'Check both'",run_id(&prompt.last().unwrap().1))))
        .then(|_|answer("Done."));
    let reviewer = ModelScript::new([
        fetch_asset_call(1),
        fetch_asset_call(2),
        answer("Checked."),
        fetch_asset_call(1),
        answer("Both."),
    ]);
    reviewer.capture_images.store(true, Ordering::SeqCst);
    let mounted = Mounted::with_policy(directory.path(), &asking_policy()).await;
    let mut runner = runner_with(
        mounted.broker.clone(),
        Arc::new(Models {
            writer: Arc::new(Arc::clone(&writer)),
            reviewer: Arc::new(Arc::clone(&reviewer)),
        }),
        4,
    );
    Arc::get_mut(&mut runner).unwrap().asset_fetchers.insert(
        "dev".into(),
        Arc::new(super::asset_ls::Downloads::default()),
    );
    let mut routes = routes().await;
    Arc::get_mut(&mut routes)
        .unwrap()
        .mount_for_test("local-qwen".into(), Arc::new(image_model()));
    let mut inbound = message_from(SUBJECT, "Review");
    inbound.conversation = direct("second");
    inbound.assets = vec![
        pending("one.png", "image/png", 8),
        pending("two.png", "image/png", 8),
    ];
    let room = AskingRoom::serve(mounted, runner, routes, Arc::default(), inbound);
    let mut bound = route(&room.routes, "writer");
    bound.limits.max_steps = 10;
    bound.limits.max_capability_calls = 10;
    room.turn(&bound, room.inbound.clone()).await;
    room.runner.thread_owner.drain().await;
    let received = room.serving.stop().await;
    assert!(
        writer
            .last(1)
            .contains("chat-asset:99: the conversation has no attachment"),
        "{}",
        writer.last(1)
    );
    let id = run_id(&writer.last(2)).to_owned();
    assert_eq!(
        received,
        [
            ("POST".into(), "/v1/subagents/local-qwen".into()),
            ("POST".into(), format!("/v1/arrivals/message/{id}"))
        ]
    );
    assert!(writer.last(3).contains("Both."), "{}", writer.last(3));
    assert!(tool_message(&reviewer, 1).contains("no chat-asset:1"));
    assert_eq!(
        *reviewer.image_bytes.lock(),
        [b"\x89PNG\r\n\x1a\n".to_vec(), b"\x89PNG\r\n\x1a\n".to_vec()]
    );
}

#[tokio::test]
async fn the_card_counts_only_known_helper_outcomes_and_never_posts_helper_text() {
    use super::slack_removals::{Reply, ScriptedSlack, pass};
    use dekopon_model_token_governor::{MeterKind, Refusal, Retry};
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
    writer
        .then(|_| script_call(&format!("{SPAWN} & {SPAWN}; wait")))
        .then(|_| answer("Done."));
    let complete = super::slack_card::hold(&reviewer, answer("Checked."));
    reviewer.then(|_| {
        let mut step = script_call("printf check");
        step.content = Some("Private helper remark".into());
        step
    });
    let (exhaust, held) = std::sync::mpsc::channel();
    reviewer.left.lock().push_back(Box::new(move |_| {
        held.recv_timeout(Duration::from_secs(30)).unwrap();
        Err(InferenceError::OverBudget(Refusal {
            owner: dekopon_model_token_governor::BudgetOwner::Agent("reviewer".parse().unwrap()),
            meter: MeterKind::Credit,
            limit: Tokens(10),
            remaining: 0,
            requested: Tokens(11),
            retry: Retry::Never,
        }))
    }));
    reviewer.then(|_| answer("Partial review."));
    let http = ScriptedSlack::start(|_, _| Reply::Taken);
    let session = start_card(&room, &http);
    yield_until("both helpers running", || {
        reviewer.asked() == 3 || session.is_finished()
    })
    .await;
    for count in [2, 1] {
        let suffix = format!("Helpers: {count} running");
        pass(Duration::from_secs(4)).await;
        yield_until("Slack shows the current helper count", || {
            session.is_finished()
                || http.thread().first().is_some_and(|card| {
                    card["blocks"][0]["title"]
                        .as_str()
                        .is_some_and(|title| title.ends_with(&suffix))
                })
        })
        .await;
        let thread = http.thread();
        assert_eq!(thread.len(), 1, "{thread:?}");
        let title = thread[0]["blocks"][0]["title"].as_str().unwrap();
        assert!(title.ends_with(&suffix), "{title}");
        if count == 2 {
            complete.send(()).unwrap();
        }
    }
    exhaust.send(()).unwrap();
    session.await.unwrap();
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen"); 2])
        .await;
    assert_eq!((writer.asked(), reviewer.asked()), (2, 4));
    let thread = http.thread();
    assert_eq!(thread.len(), 2);
    let title = thread[0]["blocks"][0]["title"].as_str().unwrap();
    assert!(title.ends_with("Helpers: 1 did not finish"), "{title}");
    assert!(
        http.calls
            .lock()
            .iter()
            .all(|(_, body)| !body.to_string().contains("Private helper remark"))
    );
}

fn start_card(
    room: &AskingRoom,
    http: &super::slack_removals::ScriptedSlack,
) -> tokio::task::JoinHandle<()> {
    use super::slack_removals::target;
    let mut bound = route(&room.routes, "writer");
    let mut inbound = room.inbound.clone();
    inbound.reply = ReplyTarget::Slack {
        channel: "c0123abc".into(),
        thread_ts: Some("1700000000.000001".into()),
    };
    inbound.liveness = Some(target("c0123abc"));
    let mut live = super::slack_card::liveness_with(ProgressSurface::Card);
    Arc::get_mut(&mut live).unwrap().settings.stream = true;
    bound.indicators.insert(inbound.conversation.kind, live);
    bound.progress_detail = ProgressDetail::Plain;
    tokio::spawn(run_session_serving(
        Arc::clone(&room.runner),
        bound,
        (inbound, Default::default()),
        slack(&http.base).driver(),
        room.generation.load().serving(Some(&room.calls)),
        |_, _| None,
    ))
}

#[tokio::test]
async fn a_main_box_stop_counts_a_still_draining_helper_once_on_the_closing_card() {
    use super::slack_removals::{Reply, ScriptedSlack, pass, settle};
    let directory = temporary();
    let (writer, reviewer) = (Arc::new(Steps::default()), Arc::new(Steps::default()));
    let room = AskingRoom::open(directory.path(), &writer, &reviewer, "Review").await;
    writer.then(|_| script_call(SPAWN));
    let release = super::slack_card::hold(&reviewer, answer("Checked."));
    let http = ScriptedSlack::start(|_, _| Reply::Taken);
    let session = start_card(&room, &http);
    yield_until("helper running", || reviewer.asked() == 1).await;
    settle().await;
    pass(Duration::from_secs(4)).await;
    settle().await;
    let title = || {
        http.thread()[0]["blocks"][0]["title"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    assert!(title().ends_with("Helpers: 1 running"));
    let mut stop = crate::transport::CancelRequest::of(&room.inbound);
    stop.via = CancelVia::MainBox;
    assert_eq!(
        room.runner.gate.cancel(&stop).running,
        CancelOutcome::Cancelled
    );
    yield_until("card closed", || title().starts_with("Stopped")).await;
    let closed = title();
    release.send(()).unwrap();
    session.await.unwrap();
    room.runner.thread_owner.drain().await;
    room.serving
        .finish(&[("POST", "/v1/subagents/local-qwen")])
        .await;
    assert_eq!(title(), closed);
    assert!(closed.ends_with("Helpers: 1 did not finish"), "{closed}");
    assert!(!closed.contains("running") && !closed.contains("restart"));
    assert_eq!((writer.asked(), reviewer.asked()), (1, 1));
}
