use std::{fs, os::unix::fs::PermissionsExt as _};

use dekopon_agent::{BrokerLeg, IdSequence};
use dekopon_broker_protocol::{BrokerClient, FrameLimits};
use dekopon_model_token_governor::{Budget, MeterSpec, Metering, Tokens};
use dekopon_process::{CallBudget, ExitCode, Limits, ShellThreads, TreeContext};
use dekopon_shell::Interpreter;
use opentelemetry::trace::TracerProvider as _;
use tracing::{Instrument as _, instrument::WithSubscriber as _};
use tracing_subscriber::prelude::*;

use super::*;
use crate::{
    calls::{LiveCalls, Origin, Watch},
    children::{Children, tests::Script},
    config::ResolvedBroker,
    session::ModelCache,
    threads::Owner,
};

const MODEL: &str = "kimi-k3.1-pro";
const DENIED: &str = "second-model";
const ACTION: &str = "gateway-control.agent.spawn";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "isolated experiment requires locally rebuilt spawn Wasm and a process-wide trace subscriber"]
async fn a_parent_shell_spawns_a_child_through_the_broker_and_control_listener() {
    let artifact = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/providers/gateway-control/target/spawn-e2e-provider.wasm");
    assert!(artifact.is_file(), "build the local Wasm fixture first");
    let (telemetry, exported) = crate::tests::exporting_provider();
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let subscriber = tracing::Dispatch::new(
        tracing_subscriber::registry()
            .with(capture.clone())
            .with(tracing_opentelemetry::layer().with_tracer(telemetry.tracer("local-subagent"))),
    );
    tracing::dispatcher::set_global_default(subscriber.clone()).unwrap();
    let directory = crate::tests::temporary();
    let root = directory.path().canonicalize().unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let write = |name: &str, bytes: &[u8]| {
        let path = root.join(name);
        fs::write(&path, bytes).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        path
    };

    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![rcgen::KeyUsagePurpose::KeyCertSign];
    let ca = write(
        "ca.pem",
        ca_params.self_signed(&ca_key).unwrap().pem().as_bytes(),
    );
    let issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let leaf_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let leaf = leaf_params.signed_by(&leaf_key, &issuer).unwrap();
    let cert = write("cert.pem", leaf.pem().as_bytes());
    let key_file = write("key.pem", leaf_key.serialize_pem().as_bytes());
    let listener = Listener::bind_server(
        "127.0.0.1:0".parse().unwrap(),
        server_only_config(&cert, &key_file).unwrap(),
    )
    .await
    .unwrap();
    let authority = format!("localhost:{}", listener.local_addr().unwrap().port());
    let audience = format!("https://{authority}");
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let public = Ed25519KeyPair::from_pkcs8(key.as_ref())
        .unwrap()
        .public_key()
        .as_ref()
        .try_into()
        .unwrap();
    let signing_key = write("signing-key.der", key.as_ref());
    let policies = write(
        "policies.cedar",
        format!(
            r#"
            @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
            @id("spawn") permit(principal, action == Dekopon::Action::"{ACTION}", resource);
            @id("secret") permit(principal, action == Dekopon::Action::"secret.use", resource);
            @id("denied-model") forbid(principal, action == Dekopon::Action::"{ACTION}", resource)
                when {{ context has request }}
                when {{ context.request.url.path == "{SUBAGENTS_PATH}/{DENIED}" }};
            "#,
        )
        .as_bytes(),
    );
    let secrets = write(
        "secrets.json",
        &serde_json::to_vec(&json!({
            "apiVersion": dekopon_brokerd::SECRET_MAP_API_VERSION,
            "mapRevision": "local-spawn-test",
            "secrets": [{
                "drn": SECRET,
                "source": {
                    "kind": "httpAssertion", "privateKey": signing_key,
                    "issuer": ISSUER, "audience": audience, "operation": SPAWN_OPERATION,
                },
                "destinations": [authority],
                "bindings": [{
                    "id": "spawn", "capabilities": [ACTION], "sink": "httpBearer",
                    "allowedHosts": [authority], "allowedMethods": ["POST"],
                    "allowedPaths": [{"match": "segmentPrefix", "path": SUBAGENTS_PATH}],
                }],
            }],
        }))
        .unwrap(),
    );
    let component = write("gateway-control.wasm", &fs::read(artifact).unwrap());
    let socket = root.join("broker.sock");
    let config = write(
        "broker.json",
        &serde_json::to_vec(&json!({
            "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
            "socketPath": socket,
            "policiesPath": policies,
            "providers": [component],
            "providerSettings": {"gateway-control": {"origin": audience}},
            "secretMapPath": secrets,
            "identities": [{
                "uid": crate::current_uid(), "principal": "gateway",
                "actor": {"type": "service", "principal": "gateway"},
                "attestor": {"namespaces": ["drn:slack:*:*:*"]},
            }],
            "principals": {"alice": {"subjects": [SUBJECT]}},
            "http": {"nonPublicHttps": [authority], "extraCABundles": [ca]},
            "capabilities": {"gateway-control": {
                "defaultSecretUse": {"drn": SECRET, "sink": "httpBearer"},
                "constraints": {
                    "timeoutMs": 30000,
                    "http": {
                        "allowedHosts": [authority], "allowedMethods": ["POST"],
                        "maxRequests": 1, "maxRequestBytes": 4096, "maxResponseBytes": 4096,
                        "propagateTrace": true,
                    },
                },
                "capabilities": {(ACTION): {}},
            }},
        }))
        .unwrap(),
    );
    let (stop_broker, stopped) = tokio::sync::oneshot::channel();
    dekopon_brokerd::enable_test_component_memoization();
    let mut broker_task = tokio::spawn(
        dekopon_brokerd::run(
            config,
            async {
                let _ = stopped.await;
            },
            dekopon_brokerd::ShutdownDeadline::default(),
        )
        .with_subscriber(subscriber.clone()),
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        while !socket.exists() {
            tokio::select! {
                result = &mut broker_task => panic!("broker exited at startup: {result:?}"),
                () = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
    })
    .await
    .unwrap();
    let broker = ResolvedBroker {
        socket_path: socket,
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
    };
    let live = Arc::new(LiveCalls::default());
    let script = Arc::new(Script::default());
    let clock = Metering::system_clock();
    let agent: dekopon_core::AgentId = "writer".parse().unwrap();
    let meter = Arc::new(Metering::new(
        vec![Budget::new(
            agent.clone(),
            None,
            &[MeterSpec::Session {
                limit: Tokens(1_000_000),
                length: Duration::from_secs(3600),
            }],
            clock(),
        )],
        clock,
    ));
    let used = || meter.statuses(&agent).unwrap()[0].1.used;
    let threads = ShellThreads::new(8, tokio::runtime::Handle::current());
    let owner = Owner::new(1);
    let children = Arc::new(Children::new(
        Arc::clone(&live),
        broker.clone(),
        Arc::new(ModelCache::new(Arc::new(Arc::clone(&script)))),
        Arc::clone(&meter),
        Arc::clone(&owner),
        threads.clone(),
    ));
    let received = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&received);
    let app = router(
        routes().await,
        Verifier::new(ISSUER.to_owned(), audience.clone(), public),
        None,
        (Arc::clone(&live), children),
    )
    .layer(axum::middleware::from_fn(
        move |request: Request<Body>, next: axum::middleware::Next| {
            let counter = Arc::clone(&counter);
            async move {
                assert_eq!(request.method(), Method::POST);
                assert_eq!(request.uri().path(), format!("{SUBAGENTS_PATH}/{MODEL}"));
                assert_eq!(request.headers()["content-type"], "application/json");
                assert!(
                    request.headers()["authorization"]
                        .to_str()
                        .unwrap()
                        .starts_with("Bearer ")
                );
                counter.fetch_add(1, Ordering::Relaxed);
                next.run(request).await
            }
        },
    ));
    let (stop_tls, stopped) = tokio::sync::oneshot::channel();
    let tls_task = tokio::spawn(
        listener
            .serve(app, 16, async {
                let _ = stopped.await;
            })
            .with_subscriber(subscriber.clone()),
    );

    assert_eq!(used(), Tokens(0));
    let routed = crate::children::tests::routes_with_child_model(Some(MODEL)).await;
    let parent_span = tracing::dispatcher::with_default(&subscriber, || {
        tracing::info_span!("local.spawn.parent")
    });
    let (allowed, denied, parent_trace) = async {
        let identifiers = IdSequence::for_session();
        let parent_trace = identifiers.trace();
        let origin = Arc::new(Origin {
            identifiers: identifiers.clone(),
            route: crate::children::tests::route(&routed, "writer"),
            routes: routed,
        });
        let client = BrokerClient::new(&broker.socket_path, broker.server_uid, broker.frame).unwrap();
        let leg = BrokerLeg::connect(client, Some(local_claim("writer")))
            .await
            .unwrap()
            .with_identifiers(identifiers)
            .with_call_watch(Watch::new(live, origin));
        let limits = Limits { timeout: Duration::from_secs(60), ..Limits::default() };
        let tree = TreeContext::new(limits, CallBudget::new(8), threads.clone());
        let subscriber = subscriber.clone();
        let span = tracing::Span::current();
        let (allowed, denied) = tokio::task::spawn_blocking(move || {
            tracing::dispatcher::with_default(&subscriber, || span.in_scope(|| {
                let shell = Interpreter::new(limits, threads);
                let allowed = shell.run_with_tree(
                    &format!("printf '%s' fixture-input | dekopon agent spawn --model {MODEL} '[local-spawn-e2e]'"),
                    &leg,
                    &tree,
                );
                let denied = shell.run_with_tree(
                    &format!("dekopon agent spawn --model {DENIED} '[local-spawn-e2e]'"),
                    &leg,
                    &tree,
                );
                (allowed, denied)
            }))
        })
        .await
        .unwrap();
        (allowed, denied, parent_trace)
    }
    .instrument(parent_span.clone())
    .with_subscriber(subscriber.clone())
    .await;

    stop_tls.send(()).unwrap();
    tls_task.await.unwrap();
    stop_broker.send(()).unwrap();
    broker_task.await.unwrap().unwrap();
    owner.drain().await;
    drop(parent_span);
    telemetry.force_flush().unwrap();

    assert_eq!(allowed.exit_code, ExitCode::SUCCESS, "{allowed:?}");
    assert_eq!(allowed.output, "CHILD_OK");
    assert_ne!(denied.exit_code, ExitCode::SUCCESS, "{denied:?}");
    assert!(denied.output.contains("denied"), "{denied:?}");
    assert_eq!(received.load(Ordering::Relaxed), 1);
    assert_eq!(script.calls(), 1);
    assert_eq!(used(), Tokens(1234));
    let denials = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("decision.point", "http.request"),
            ("decision.allowed", "false"),
        ],
    );
    assert_eq!(denials.len(), 1, "{denials:?}");
    assert_eq!(denials[0].field("policy.ids"), Some("denied-model"));
    let spans = exported.0.lock();
    let trace = |name: &str| {
        spans
            .iter()
            .find(|span| span.name == name)
            .unwrap_or_else(|| {
                panic!(
                    "missing trace span {name}: {:?}",
                    spans.iter().map(|s| s.name.as_ref()).collect::<Vec<_>>()
                )
            })
            .span_context
            .trace_id()
    };
    assert_eq!(
        trace("local.spawn.parent").to_bytes(),
        parent_trace.to_bytes()
    );
    assert_eq!(trace("gateway.subagent"), trace("local.spawn.parent"));
    assert_eq!(trace("prompt.session"), trace("local.spawn.parent"));
    eprintln!(
        "allowed={allowed:?} denied={denied:?} tls_requests=1 child_model_calls=1 parent_tokens=1234 trace={} cedar=denied-model",
        trace("local.spawn.parent")
    );
}
