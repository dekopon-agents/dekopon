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
    AgentInspection, INSPECT_OPERATION, INSPECT_PATH, SPAWN_OPERATION, SUBAGENTS_PATH,
};
use dekopon_model_proxy::tls::{Listener, server_only_config};
use dekopon_model_token_governor::{ModelUsage, Tokens};
use dekopon_test_support::{CaptureLayer, provider_fixture, shutdown_on};
use tracing_subscriber::prelude::*;

const INSPECT: &str = "gateway-control.agent.inspect";
const ACTION: &str = "gateway-control.agent.spawn";
const SECRET: &str = "drn:secret:control/assertion";

struct Models {
    writer: Arc<ModelScript>,
    reviewer: Arc<ModelScript>,
}

impl ModelFactory for Models {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        match model.name() {
            "second-model" => &self.writer,
            "local-qwen" => &self.reviewer,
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
        @id("spawn") permit(principal, action == Dekopon::Action::"{ACTION}", resource)
            when {{ context.agent == "writer" }};
        @id("assertion") permit(principal, action == Dekopon::Action::"secret.use", resource);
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

#[tokio::test]
async fn spawn_charges_the_writer_for_the_review_and_denies_other_models() {
    let directory = temporary();
    let root = directory.path().canonicalize().unwrap();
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
    let audience = format!("https://{authority}");
    let jwks = key_list(&root);
    let config = broker_config(&root, &authority, &cert, &jwks);
    let policy = control_policy();
    let capture = CaptureLayer::new();
    let _subscriber = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let (stop_broker, stopped) = tokio::sync::oneshot::channel();
    let (broker, broker_task) = start_chat_broker(&root, &policy, config, stopped).await;
    assert_spawn_ungranted(&broker).await;

    let writer = ModelScript::new([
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
    let reviewer = ModelScript::new([charged(answer("No issues found."), 1000, 234)]);
    let models = Arc::new(Models {
        writer: Arc::clone(&writer),
        reviewer: Arc::clone(&reviewer),
    });
    let runner = metered_runner(broker, models, "writer", 1_000_000);
    let calls = Arc::new(LiveCalls::default());
    let children = Arc::new(Children::new(
        Arc::clone(&calls),
        runner.broker.clone(),
        Arc::clone(&runner.models),
        Arc::clone(&runner.metering),
        Arc::clone(&runner.thread_owner),
        runner.shell_threads.clone(),
    ));
    let routes = routes().await;
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    let received = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&received);
    let app = crate::control::router(
        generation.clone(),
        verifier(&jwks, &audience),
        None,
        (Arc::clone(&calls), children),
    )
    .layer(middleware::from_fn(
        move |request: Request<Body>, next: middleware::Next| {
            match count.fetch_add(1, Ordering::Relaxed) {
                0 => {
                    assert_eq!(request.method(), "POST");
                    assert_eq!(request.uri(), "/v1/subagents/local-qwen");
                    assert_eq!(request.headers()["content-type"], "application/json");
                }
                1 => {
                    assert_eq!(request.method(), "GET");
                    assert_eq!(request.uri(), INSPECT_PATH);
                }
                _ => panic!("unexpected control request"),
            }
            assert_eq!(request.headers()["host"], authority);
            assert_eq!(request.headers().get_all("authorization").iter().count(), 1);
            next.run(request)
        },
    ));
    let (stop_tls, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(listener.serve(app, 16, shutdown_on(stopped)));

    let driver = Arc::new(RecordingDriver::default());
    let mut inbound = message("Review my change");
    inbound.subject = dekopon_core::AttestedSubject::one(SUBJECT.parse().unwrap()).unwrap();
    inbound.conversation = direct("second");
    let writer_id = "writer".parse().unwrap();
    let used = || runner.metering.statuses(&writer_id).unwrap()[0].1.used;
    assert_eq!(used(), Tokens(0));
    run_session_serving(
        Arc::clone(&runner),
        route(&routes, "writer"),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        (generation.load().serving(Some(&calls)), None, None),
        move |_, queued| Some((queued.clone(), generation.load().serving(Some(&calls)))),
    )
    .await;

    stop_tls.send(()).unwrap();
    server.await.unwrap();
    stop_broker.send(()).unwrap();
    broker_task.await.unwrap();
    runner.thread_owner.drain().await;

    assert_eq!(driver.replies(), ["Review passed."]);
    assert_eq!(tool_message(&writer, 1), "No issues found.\n[exit code: 0]");
    assert_eq!(
        tool_message(&writer, 2),
        format!(
            "{ACTION}: denied: a rule here refuses POST /v1/subagents/second-model\nthe broker could not send the gateway control request: denied\n[exit code: 126]"
        )
    );
    let inspection = tool_message(&writer, 3);
    let view: AgentInspection =
        serde_json::from_str(inspection.strip_suffix("\n[exit code: 0]").unwrap()).unwrap();
    assert_eq!(view.agent.as_str(), "writer");
    assert_eq!(view.configured_model, "second-model");
    assert_eq!(received.load(Ordering::Relaxed), 2);
    assert_eq!(reviewer.requests(), 1);
    let reviews = capture.events_where(
        "meter",
        &[
            ("model.name", "local-qwen"),
            ("message", "model call charged"),
        ],
    );
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].field("model.effort"), Some("high"));
    assert!(reviewer.prompt(0).iter().any(|(role, text)| role == "user"
        && text.contains("review this\n\n[gateway: input]\nchanged line")));
    assert_eq!(used(), Tokens(4 * 12 + 1234));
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
                "id": "spawn", "operation": SPAWN_OPERATION, "capabilities": [ACTION], "sink": "httpBearer",
                "allowedHosts": [authority], "allowedMethods": ["POST"],
                "allowedPaths": [{"match": "segmentPrefix", "path": SUBAGENTS_PATH}],
            }, {
                "id": "inspect", "operation": INSPECT_OPERATION, "capabilities": [INSPECT], "sink": "httpBearer",
                "allowedHosts": [authority], "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": INSPECT_PATH}],
            }],
        }],
    });
    json!({
        "providers": [provider_fixture("gateway-control-provider.wasm")],
        "providerSettings": {"gateway-control": {"origin": audience}},
        "secretMapPath": write(root, "secrets.json", &serde_json::to_vec(&secrets).unwrap()),
        "principals": {"alice": {"subjects": [SUBJECT]}},
        "agents": {"writer": {"credentials": {"gateway-control": [SECRET]}}},
        "http": {"nonPublicHttps": [authority], "extraCABundles": [cert]},
        "capabilities": {"gateway-control": {
            "constraints": {"timeoutMs": 30000, "http": {
                "allowedHosts": [authority], "allowedMethods": ["POST","GET"], "maxRequests": 1,
                "maxRequestBytes": 4096, "maxResponseBytes": 4096, "propagateTrace": true,
            }},
            "capabilities": {(ACTION): {}, (INSPECT): {}},
        }},
    })
}
