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
    ConfigFile, INSPECT_OPERATION, INSPECT_PATH, SPAWN_OPERATION, SUBAGENTS_PATH,
};
use dekopon_model_proxy::tls::{Listener, server_only_config};
use dekopon_model_token_governor::{ModelUsage, Tokens};
use dekopon_test_support::{provider_fixture, shutdown_on};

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
    let (capture, _subscriber) = capture_spans();
    let (stop_broker, stopped) = tokio::sync::oneshot::channel();
    let (broker, broker_task) = start_chat_broker(&root, &policy, config, stopped).await;
    assert_spawn_ungranted(&broker).await;

    let writer = ModelScript::new([
        charged(
            script_call(
                "printf '%s' 'changed line' | dekopon agent spawn --model local-qwen 'review this'",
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
    let view: Value =
        serde_json::from_str(inspection.strip_suffix("\n[exit code: 0]").unwrap()).unwrap();
    assert_eq!(view["agent"], "writer");
    assert_eq!(view["configuredModel"], "second-model");
    assert!(view.get("config").is_none());
    assert_eq!(received.load(Ordering::Relaxed), 2);
    assert_eq!(reviewer.requests(), 1);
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
