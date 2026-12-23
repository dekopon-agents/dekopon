use super::*;
use crate::control::tests::{ISSUER, RSA_FIXTURE, key_list, verifier};
use crate::{
    calls::LiveCalls,
    children::{
        Children,
        tests::{SUBJECT, direct, route, routes},
    },
    gateway::CurrentGeneration,
    session::run_session_serving,
};
use axum::{body::Body, http::Request, middleware};
use dekopon_broker_protocol::gateway_control::{
    ConfigFile, INSPECT_OPERATION, INSPECT_PATH, MESSAGE_OPERATION, MESSAGE_PATH, MODELS_OPERATION,
    SPAWN_OPERATION, SUBAGENTS_PATH,
};
use dekopon_model_proxy::tls::{Listener, server_only_config};
use dekopon_model_token_governor::{ModelUsage, Tokens};
use dekopon_test_support::{CaptureLayer, provider_fixture, shutdown_on};
use tracing_subscriber::prelude::*;

const INSPECT: &str = "gateway-control.agent.inspect";
const MESSAGE: &str = "gateway-control.agent.message";
const MODELS: &str = "gateway-control.agent.models";
const ACTION: &str = "gateway-control.agent.spawn";
const SECRET: &str = "drn:secret:control/assertion";

struct Models {
    writer: Arc<ModelScript>,
    reviewer: Arc<dyn ModelFactory>,
}

impl ModelFactory for Models {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        match model.name() {
            "second-model" => &self.writer as &dyn ModelFactory,
            "local-qwen" => self.reviewer.as_ref(),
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
            unless {{ context.capability == "{MESSAGE}" }};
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
        format!("{INSPECT}: failed: secret-resolution\n[exit code: 1]")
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
    async fn finish(self, expected: &[(&str, &str)]) {
        self.stop_tls.send(()).unwrap();
        self.server.await.unwrap();
        self.stop_broker.send(()).unwrap();
        self.broker_task.await.unwrap();
        let received = self.received.lock();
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
        let config = broker_config(&root, &authority, &cert, &jwks);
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
            None,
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
        let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 1).await;
        let serving = mounted.serve(&generation, &fixture.live, Arc::clone(&fixture.children));
        let mut inbound = message_from(SUBJECT, "Review this");
        inbound.conversation = direct("second");
        run_session_serving(
            Arc::clone(&runner),
            route(&routes, "writer"),
            inbound,
            Arc::new(RecordingDriver::default()),
            (generation.load().serving(Some(&fixture.live)), None, None),
            |_, _| None,
        )
        .await;
        serving.finish(&[("GET", SUBAGENTS_PATH)]).await;
        runner.thread_owner.drain().await;
        assert_eq!(
            tool_message(&writer, 2),
            "local-qwen    qwen3\nsecond-model  qwen3: quick lookups [you]\n[exit code: 0]"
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
                "printf '%s' 'changed line' | dekopon agent spawn --model local-qwen --effort high 'review this'",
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
        writer: Arc::clone(&writer),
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
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        (generation.load().serving(Some(&calls)), None, None),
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
    // A subagent holds its parent's grants but has neither buttons nor a scheduler.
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
        "local-qwen    qwen3\nsecond-model  qwen3: quick lookups [you]\n[exit code: 0]"
    );
    assert_eq!(
        tool_message(&reviewer, 1),
        "local-qwen    qwen3 [you]\nsecond-model  qwen3: quick lookups\n[exit code: 0]"
    );
    assert_eq!(tool_message(&writer, 2), "No issues found.\n[exit code: 0]");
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
            ("message", "model call charged"),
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
    let store = crate::store::DurableStore::acquire(
        &crate::store::DurableSettings {
            path: directory.path().join("settings.sqlite"),
            sync: crate::store::SyncMode::Normal,
        },
        &crate::store::LegacyInputs::default(),
    )
    .unwrap()
    .store;
    let mut bound = route(&routes, "writer");
    bound.thread_models = Arc::new(routes.models.clone());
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
            writer: Arc::clone(&writer),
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
                vec![
                    Arc::clone(&bound.model),
                    Arc::clone(&routes.models["local-qwen"]),
                ],
                None,
                1,
            )));
        }
        run_session_serving(
            Arc::clone(&runner),
            bound.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (generation.load().serving(Some(&fixture.live)), None, None),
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
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (generation.load().serving(Some(&fixture.live)), None, None),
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
        page.contains("dekopon agent models")
            && page.contains("message a running subagent")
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
    fs::write(&path, bytes).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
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
            }, binding, {
                "id": "inspect", "operation": INSPECT_OPERATION, "capabilities": [INSPECT], "sink": "httpBearer",
                "allowedHosts": [authority], "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": INSPECT_PATH}],
            }],
        }],
    });
    json!({
        "providers": [provider_fixture("gateway-control-provider.wasm"), provider_fixture("gateway-actions-provider.wasm")],
        "providerSettings": {"gateway-control": {"origin": audience}},
        "secretMapPath": write(root, "secrets.json", &serde_json::to_vec(&secrets).unwrap()),
        "principals": {"alice": {"subjects": [SUBJECT]}},
        "agents": {"writer": {"credentials": {"gateway-control": [SECRET]}}},
        "http": {"nonPublicHttps": [authority], "extraCABundles": [cert]},
        "capabilities": {"gateway-actions": {
            "constraints": {"timeoutMs": 2000},
            "capabilities": {"gateway-actions.start-job": {}, "gateway-actions.list-jobs": {},
                "gateway-actions.ask": {}, "gateway-actions.list-wakes": {}}
        }, "gateway-control": {
            "constraints": {"timeoutMs": 30000, "http": {
                "allowedHosts": [authority], "allowedMethods": ["POST","GET"], "maxRequests": 1,
                "maxRequestBytes": 16384, "maxResponseBytes": 4096, "propagateTrace": true,
            }},
            "capabilities": {(ACTION): {}, (INSPECT): {}, (MODELS): {}, (MESSAGE): {}},
        }},
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_lists_live_children_with_or_without_the_brokers_message_grant() {
    for granted in [false, true] {
        let directory = temporary();
        let mut policy = control_policy();
        policy.push_str(
            r#"
            @id("jobs") permit(principal, action in [Dekopon::Action::"gateway-actions.start-job",
                Dekopon::Action::"gateway-actions.list-jobs"], resource);
        "#,
        );
        if granted {
            policy.push_str(include_str!(
                "../../../../examples/providers/gateway-control/message.cedar"
            ));
            policy.push_str(&format!(r#"
                @id("job") forbid(principal, action == Dekopon::Action::"{MESSAGE}", resource)
                    when {{ context has request }} unless {{ context.request.url.path == "{MESSAGE_PATH}/1" }};
            "#));
        }
        let mounted = Mounted::with_policy(directory.path(), &policy).await;
        let writer = ModelScript::new([
            script_call("dekopon agent spawn --model local-qwen review &"),
            answer("Started."),
            script_call("jobs"),
            script_call("dekopon agent message 2 'check again'"),
            script_call("dekopon agent message 1 'wrap it up' --steer"),
            answer("Checked."),
            script_call("jobs"),
            answer("Done."),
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
                writer: Arc::clone(&writer),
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
                inbound,
                Arc::new(RecordingDriver::default()),
                (generation.load().serving(Some(&calls)), None, None),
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
        run("message").await;
        let listing = tool_message(&writer, 3);
        let (_, left) = listing
            .split_once("[subagent local-qwen ")
            .unwrap_or_else(|| panic!("{listing}"));
        assert!(
            left.split_once("s left]")
                .unwrap()
                .0
                .parse::<u64>()
                .unwrap()
                > 0
        );
        let hint = "use jobs to check progress while you wait for the answer";
        let result = tool_message(&writer, 5);
        if granted {
            assert_eq!(
                tool_message(&writer, 4),
                format!(
                    "{MESSAGE}: denied: a rule here refuses POST /v1/arrivals/message/2\n{hint}\n[exit code: 126]"
                )
            );
            assert_eq!(
                result,
                "job 1: 1 subagent accepted the message\n[exit code: 0]"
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
                    .any(|(_, text)| text.contains("[message from your parent agent]\nwrap it up"))
            );
        }
        run("finished").await;
        let listing = tool_message(&writer, 7);
        assert!(
            listing.contains("[1] succeeded") && !listing.contains("[subagent"),
            "{listing}"
        );
        let mut requests = vec![("POST", "/v1/subagents/local-qwen")];
        if granted {
            assert!(reviewer.prompt(2).iter().any(|(role, text)| {
                role == "tool"
                    && text.contains(
                        "a subagent has no jobs of its own; put this in your final answer",
                    )
            }));
            requests.extend([("POST", "/v1/arrivals/message/1"); 2]);
        }
        serving.finish(&requests).await;
    }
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
    use crate::gateway::{Gateway, ResidentModels};
    use dekopon_broker_protocol::{
        BrokerClient, GenerationOutcome, gateway_control::ServingConfig,
    };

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
    let policy = fs::read(root.join("broker/extra.cedar")).unwrap();
    write(&root, "broker/extra.cedar", b"invalid policy");
    gateway.reconcile().await;
    assert_eq!(inspect().await, expected);
    assert_eq!(
        client.observe_generation().await.unwrap().files,
        expected.broker
    );

    write(&root, "broker/extra.cedar", &policy);
    gateway.reconcile().await;
    expected.gateway[6] = git_file(&path, "settings.yaml");
    expected.broker[1] = git_file(&root.join("broker"), "peers.yaml");
    let observed = client.observe_generation().await.unwrap();
    assert_eq!(observed.digest, digest);
    assert_eq!(observed.files, expected.broker);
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
    let next = client.prepare_generation(digest).await.unwrap();
    assert_eq!(next.outcome, GenerationOutcome::Prepared);
    let changed = git_file(&root.join("broker"), "extra.cedar");
    assert_ne!(expected.broker[3], changed);
    assert_eq!(next.files[3], changed);
    assert_eq!(inspect().await, expected);
    assert_eq!(
        client.observe_generation().await.unwrap().files,
        expected.broker
    );
    assert_eq!(
        client.abort_generation(next.digest).await.unwrap().outcome,
        GenerationOutcome::Aborted
    );
    assert_eq!(inspect().await, expected);
    gateway.reconcile().await;
    expected.broker[3] = changed;
    assert_eq!(inspect().await, expected);
    stop.send(()).unwrap();
    task.await.unwrap();
}
