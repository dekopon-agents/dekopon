#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]
#![allow(clippy::unwrap_used)]

use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::Duration,
};

use dekopon_agent::BrokerLeg;
use dekopon_broker::{
    AttestorGrant, AuthenticatedContext, Broker, BrokerBuildError, BrokerLimits, ConstraintCatalog,
    ConstraintSet, IdentityDirectory, InvocationRequest, PolicyEngine, PolicyWorld, SecretCatalog,
    SecretMaterial, SecretResolutionError, SecretResolver, SecretUseBinding,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry};
use dekopon_broker_protocol::{
    Attestation, BrokerClient, BrokerRequest, BrokerResponse, ChatScopeClaim, ChatTransportKind,
    ChildUsage, ClientError, Conversation, ConversationKind, DescriptorStream,
    ERROR_CAPACITY_EXHAUSTED, ERROR_INVALID_REQUEST, ERROR_TOOL_LIST_TOO_LONG,
    ERROR_UNAUTHENTICATED, FrameLimits, ProtocolVersion, RequestEnvelope, ResponseEnvelope,
    Trigger, UpcallStdin, UpcallStreams, read_frame, write_frame,
};
use dekopon_brokerd::{
    BrokerServer, BrokerdError, CONFIG_API_VERSION, MappedPeer, ServerError, ServerLimits,
    ShutdownDeadline, capabilities, current_uid, run,
};
use dekopon_capability::{ExecutionConstraints, HttpConstraints, HttpPathRule, InvocationOutcome};
use dekopon_core::{
    Actor, AgentId, CapabilityId, InvocationId, PrincipalId, ProviderId, SecretDrn, SecretSinkKind,
    SecretUseProposal, Subject,
};
use dekopon_process::{CallBudget, ExitCode, JobId, JobSummary, Limits, TreeContext};
use dekopon_shell::{
    CapabilityCallResult, CapabilityInvoker, CommandProposal, Interpreter, JobControl, JobRefusal,
    JobSeed, JobWait, Streams,
};
use dekopon_test_support::{CaptureLayer, Record, provider_fixture, shutdown_on};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{UnixListener, UnixStream},
    sync::oneshot,
};
use tracing_subscriber::layer::SubscriberExt as _;

#[path = "child_usage.rs"]
mod child_usage;
#[path = "../fixture/parked_component.rs"]
mod parked_component;
#[path = "../fixture/spawn_component.rs"]
mod spawn_component;
#[path = "../../../dekopon-broker-host/tests/fixture/workspace_component.rs"]
mod workspace_component;

pub(super) const TRACE_PARENT: &str = "00-0000000000000000000000000000f1c7-00000000000000f1-00";

static CAPTURE: OnceLock<CaptureLayer> = OnceLock::new();

fn install_capture() {
    CAPTURE.get_or_init(|| {
        let capture = CaptureLayer::workspace();
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry().with(capture.clone()),
        )
        .expect("this test binary installs its dispatcher once");
        capture
    });
}

fn audit_records(key: (&str, &str)) -> Vec<Record> {
    CAPTURE
        .get()
        .expect("the broker fixture installs the capture")
        .events_where("dekopon_broker::audit", &[key])
        .into_iter()
        .filter(|record| {
            matches!(
                record.field("audit.event"),
                Some("broker.decision" | "broker.execution")
            )
        })
        .collect()
}

fn context(principal: &str) -> AuthenticatedContext {
    AuthenticatedContext::new(
        principal.parse().expect("valid principal fixture"),
        Actor::Agent {
            agent: "brokerd-test"
                .parse::<AgentId>()
                .expect("valid agent fixture"),
        },
    )
    .expect("trusted context binds")
}

const POLICY: &str = r#"
@id("chat-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent")
when { context.via == "caller" };

@id("chat-agent-upper")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"cli-probe.upper",
       resource == Dekopon::Provider::"cli-probe")
when { context.via == "caller" && context.agent == "chat-agent" };
"#;

fn probe_constraint_set() -> ConstraintSet {
    ConstraintSet {
        egress_profile: None,
        provider: "cli-probe"
            .parse::<ProviderId>()
            .expect("valid provider fixture"),
        constraints: ExecutionConstraints::default(),
    }
}

fn probe_capabilities() -> serde_json::Value {
    json!({
        "cli-probe": {
            "constraints": {"timeoutMs": 30_000},
            "capabilities": {"cli-probe.upper": {}}
        }
    })
}

fn probe_catalog() -> ConstraintCatalog {
    ConstraintCatalog::new([(
        "cli-probe.upper"
            .parse::<CapabilityId>()
            .expect("valid capability fixture"),
        probe_constraint_set(),
    )])
    .expect("one capability builds a catalog")
}

fn probe_engine<'a>(policies: &str, principals: impl IntoIterator<Item = &'a str>) -> PolicyEngine {
    let world = PolicyWorld::new(
        principals.into_iter().map(|name| {
            name.parse::<PrincipalId>()
                .expect("valid principal fixture")
        }),
        [(
            "cli-probe.upper"
                .parse::<CapabilityId>()
                .expect("valid capability fixture"),
            "cli-probe"
                .parse::<ProviderId>()
                .expect("valid provider fixture"),
        )],
    )
    .expect("distinct fixtures build a world");
    PolicyEngine::new(policies, &world).expect("fixture policy validates")
}

pub(super) fn stdio(
    stdin: Option<&[u8]>,
) -> (
    dekopon_broker_protocol::InvokeAssets,
    std::thread::JoinHandle<Vec<u8>>,
) {
    use std::io::Write;
    let (host, mut stdout) = std::os::unix::net::UnixStream::pair().unwrap();
    let reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut stdout, &mut bytes).unwrap();
        bytes
    });
    let stdin = stdin.map(|bytes| {
        let (host, mut feeder) = std::os::unix::net::UnixStream::pair().unwrap();
        feeder.write_all(bytes).unwrap();
        host.into()
    });
    (
        dekopon_broker_protocol::InvokeAssets {
            streams: Some(dekopon_broker_protocol::Streams {
                stdin,
                stdout: host.into(),
            }),
            ..Default::default()
        },
        reader,
    )
}

fn request(id: &str) -> InvocationRequest {
    InvocationRequest {
        id: id
            .parse::<InvocationId>()
            .expect("valid invocation fixture"),
        capability: "cli-probe.upper"
            .parse::<CapabilityId>()
            .expect("valid capability fixture"),
        trace_parent: TRACE_PARENT.parse().expect("valid traceparent fixture"),
        memory: None,
        secret_use: None,
        input: json!({"text": "hello through broker"}),
    }
}

fn write_owner_only(path: &Path, contents: &[u8]) {
    dekopon_broker_host::enable_test_component_memoization();
    fs::write(path, contents).expect("write fixture");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure fixture");
}

fn private_directory() -> tempfile::TempDir {
    let directory = tempfile::tempdir().expect("create fixture directory");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("private fixture directory");
    directory
}

fn bind_fixture(path: &Path) -> UnixListener {
    let listener = UnixListener::bind(path).expect("bind server fixture");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure server fixture");
    listener
}

async fn broker(broker_principal: &str) -> Arc<Broker> {
    broker_with(broker_principal, POLICY).await
}

async fn broker_with(broker_principal: &str, policies: &str) -> Arc<Broker> {
    broker_over_mapped(
        broker_principal,
        policies,
        identities(),
        ["caller", "cpetersen"],
    )
    .await
}

async fn broker_over_mapped<'a>(
    broker_principal: &str,
    policies: &str,
    mappings: IdentityDirectory,
    principals: impl IntoIterator<Item = &'a str>,
) -> Arc<Broker> {
    install_capture();
    dekopon_broker_host::enable_test_component_memoization();
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("load cli-probe fixture");
    Arc::new(
        Broker::new(
            registry,
            broker_principal
                .parse::<PrincipalId>()
                .expect("valid broker principal"),
            probe_engine(policies, principals),
            probe_catalog(),
            mappings,
            BrokerLimits::default(),
        )
        .expect("broker starts"),
    )
}

const SLACK_SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";

fn subject() -> Subject {
    SLACK_SUBJECT
        .parse::<Subject>()
        .expect("canonical subject fixture")
}

fn identities() -> IdentityDirectory {
    IdentityDirectory::new([(
        subject(),
        "cpetersen"
            .parse::<PrincipalId>()
            .expect("valid principal fixture"),
    )])
    .expect("one mapping builds a directory")
}

fn agent(name: &str) -> AgentId {
    name.parse::<AgentId>().expect("valid agent fixture")
}

fn session() -> Attestation {
    Attestation::for_subject(
        dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
        agent("chat-agent"),
    )
}

fn attestor_grant() -> AttestorGrant {
    AttestorGrant {
        namespaces: Some(vec!["drn:slack:*:t0123abc:*".parse().unwrap()]),
    }
}

fn server_limits() -> ServerLimits {
    ServerLimits {
        frame: FrameLimits {
            max_frame_bytes: 64 * 1024,
            io_timeout: Duration::from_secs(2),
        },
        max_connections: 4,
        shutdown_grace: Duration::from_secs(2),
        call_allowance: Duration::from_millis(500),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn console_real_scope_capabilities_name_the_sandbox_remedy() {
    let uid = current_uid();
    let directory = private_directory();
    let socket_path = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket_path);
    let broker = broker("broker-console-real-scope").await;
    let peers = BTreeMap::from([(
        uid,
        MappedPeer {
            context: context("dekopon-console"),
            attestor: Some(attestor_grant()),
        },
    )]);
    let limits = server_limits();
    let server = BrokerServer::new(broker, peers, limits).expect("server");
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(stopped)));
    let client = BrokerClient::new(&socket_path, uid, limits.frame).expect("client");
    let real = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
        agent("chat-agent"),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "scientist-slack".parse().expect("transport"),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::Thread,
                container: Some("t0123abc".to_owned()),
                id: "c0123abc".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            delivery: None,
            trigger: Trigger::Message,
        },
    );
    let error = client
        .session_surface(Some(real.clone()))
        .await
        .expect_err("real scope refused");
    assert!(error.to_string().contains("dekopon sandbox:"), "{error}");
    let unknown = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(
            "drn:slack:user:t0123abc:unknown".parse().expect("subject"),
        )
        .expect("subject"),
        agent("chat-agent"),
        real.scope.expect("scope"),
    );
    let unmapped_error = client
        .session_surface(Some(unknown))
        .await
        .expect_err("unmapped subject refused");
    assert_eq!(unmapped_error.to_string(), error.to_string());
    assert!(
        audit_records(("authorized.by", "broker-console-real-scope")).is_empty(),
        "refusal precedes policy and storage"
    );
    stop.send(()).expect("stop");
    task.await.expect("join").expect("shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_unix_peer_holds_no_capability_even_when_policy_names_it() {
    let uid = current_uid();
    let directory = private_directory();
    let socket_path = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket_path);
    let broker = broker_with(
        "broker-direct-peer",
        &format!(
            "{POLICY}\n{}",
            r#"@id("caller-unconstrained") permit(principal == Dekopon::Principal::"caller", action, resource);"#
        ),
    )
    .await;
    let mut identities = BTreeMap::new();
    identities.insert(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: Some(attestor_grant()),
        },
    );
    let limits = server_limits();
    let server = BrokerServer::new(broker, identities, limits).expect("server limits valid");
    let (shutdown_send, shutdown_receive) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(shutdown_receive)));

    let client = BrokerClient::new(&socket_path, uid, limits.frame).expect("client starts");
    assert!(
        client
            .capabilities()
            .await
            .expect("inspect capabilities")
            .is_empty()
    );
    let surface = client
        .session_surface(None)
        .await
        .expect("inspect the surface");
    assert!(surface.capabilities.is_empty() && surface.command_words.is_empty());
    assert_eq!(surface.participant, None);
    let result = client
        .invoke(
            None,
            request("invoke-direct"),
            Default::default(),
            async |_upcall| unreachable!(),
        )
        .await
        .expect("a denial is a completed invocation response");
    assert_eq!(result.result.outcome, InvocationOutcome::Denied);
    assert_eq!(result.result.error.as_deref(), Some("policy-error"));
    assert_eq!(audit_records(("invocation.id", "invoke-direct")).len(), 1);

    let surface = client
        .session_surface(Some(session()))
        .await
        .expect("the same peer may still attest a session");
    assert_eq!(surface.capabilities.len(), 1);

    shutdown_send.send(()).expect("signal clean shutdown");
    task.await
        .expect("server task exits")
        .expect("server shuts down");
}

#[tokio::test(flavor = "multi_thread")]
async fn unmapped_peer_receives_no_capability_information() {
    let directory = private_directory();
    let socket_path = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket_path);
    let broker = broker("broker-unmapped-peer").await;
    let limits = server_limits();
    let server = BrokerServer::new(broker, BTreeMap::new(), limits).expect("server starts");
    let (shutdown_send, shutdown_receive) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(shutdown_receive)));
    let mut peer = UnixStream::connect(&socket_path)
        .await
        .expect("connect as an unmapped peer");
    let refusal = read_frame::<_, ResponseEnvelope>(&mut peer, limits.frame)
        .await
        .expect("an unmapped peer is answered before it asks for anything");
    let BrokerResponse::Error { code, message } = refusal.response else {
        panic!("an unmapped peer must be refused rather than served");
    };
    assert_eq!(code, ERROR_UNAUTHENTICATED);
    assert!(!message.contains("cli-probe"), "{message}");
    shutdown_send.send(()).expect("signal clean shutdown");
    task.await
        .expect("server task exits")
        .expect("server shuts down");
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one private credential resolution and authorization scenario"
)]
async fn full_service_resolves_a_private_map_only_after_dual_drn_authorization() {
    let uid = current_uid();
    let directory = private_directory();
    let config_path = directory.path().join("broker.json");
    let socket_path = directory.path().join("broker.sock");
    let policies_path = directory.path().join("policies.cedar");
    let secret_map_path = directory.path().join("secret-map.yaml");
    let secret_value_path = directory.path().join("api-token");
    write_owner_only(&secret_value_path, b"brokerd-secret-value");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind HTTP fixture");
    let authority = listener
        .local_addr()
        .expect("HTTP fixture address")
        .to_string();
    let (wire_send, wire_receive) = oneshot::channel();
    let upstream = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept HTTP request");
        let mut bytes = Vec::new();
        loop {
            let mut chunk = [0_u8; 4096];
            let read = stream.read(&mut chunk).await.expect("read HTTP request");
            if read == 0 {
                break;
            }
            bytes.extend_from_slice(&chunk[..read]);
            if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        wire_send.send(bytes).expect("record HTTP request");
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
            )
            .await
            .expect("write HTTP response");
    });

    let policies = r#"@id("chat-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent");

@id("cpetersen-fetch")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"http-probe.fetch",
       resource == Dekopon::Provider::"http-probe")
when { context.agent == "chat-agent" };

@id("cpetersen-secret")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:api/token")
when { context.capability == "http-probe.fetch"
    && context.provider == "http-probe"
    && context.sink == "httpBearer" };
"#;
    write_owner_only(&policies_path, policies.as_bytes());
    let secret_map = format!(
        "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: service-test\nsecrets:\n  - drn: drn:secret:api/token\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [{}]\n    bindings:\n      - id: service-token\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [{}]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /api/v1/thing }}]\n",
        secret_value_path.display(),
        authority,
        authority
    );
    write_owner_only(&secret_map_path, secret_map.as_bytes());
    let document = json!({
        "apiVersion": CONFIG_API_VERSION,
        "socketPath": &socket_path,
        "policiesPath": &policies_path,
        "secretMapPath": &secret_map_path,
        "providers": [provider_fixture("http-probe-provider.wasm")],
        "identities": [{
            "uid": uid,
            "principal": "caller",
            "actor": {"type": "agent", "agent": "brokerd-test"},
            "attestor": {}
        }],
        "principals": {"cpetersen": {"subjects": [SLACK_SUBJECT]}},
        "agents": {
            "chat-agent": {"credentials": {"http-probe": {"pick": ["drn:secret:api/token"]}}}
        },
        "capabilities": {
            "http-probe": {
                "constraints": {
                    "timeoutMs": 5_000,
                    "http": {
                        "allowedHosts": [&authority],
                        "allowedMethods": ["GET"],
                        "maxRequests": 1,
                        "maxRequestBytes": 64 * 1024,
                        "maxResponseBytes": 64 * 1024,
                        "allowPlaintextLoopback": true
                    }
                },
                "capabilities": {"http-probe.fetch": {}}
            }
        }
    });
    write_owner_only(
        &config_path,
        &serde_json::to_vec(&document).expect("config serializes"),
    );

    let (stop, stopped) = oneshot::channel::<()>();
    let started_config = config_path.clone();
    let mut service = tokio::spawn(async move {
        run(
            started_config,
            async move {
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "a dropped sender is normal test shutdown"
                )]
                let _ = stopped.await;
            },
            ShutdownDeadline::default(),
        )
        .await
    });
    wait_for_socket(&socket_path, &mut service).await;
    let client = BrokerClient::new(&socket_path, uid, FrameLimits::default()).expect("client");
    let mut invocation = InvocationRequest {
        id: "invoke-secret-service".parse().expect("invocation"),
        capability: "http-probe.fetch".parse().expect("capability"),
        trace_parent: TRACE_PARENT.parse().expect("valid traceparent fixture"),
        memory: None,
        secret_use: Some(SecretUseProposal::HttpBearer {
            secret: "drn:secret:api/token".parse().expect("DRN"),
        }),
        input: json!({
            "uri": format!("http://{authority}/api/v1/thing"),
            "method": "GET"
        }),
    };
    let (streams, stdout) = stdio(None);
    let result = client
        .invoke(
            Some(session()),
            invocation.clone(),
            streams,
            async |_upcall| unreachable!(),
        )
        .await
        .expect("secret invocation succeeds");
    assert_eq!(
        serde_json::from_slice::<Value>(&stdout.join().unwrap()).unwrap()["status"],
        200
    );
    assert_eq!(result.result.outcome, InvocationOutcome::Succeeded);
    let wire = String::from_utf8(wire_receive.await.expect("HTTP wire")).expect("wire text");
    assert!(
        wire.contains("authorization: Bearer brokerd-secret-value"),
        "{wire}"
    );
    upstream.await.expect("HTTP fixture exits");

    invocation.id = "invoke-secret-wrong-path".parse().expect("invocation");
    invocation.input = json!({
        "uri": format!("http://{authority}/api/v1/other"),
        "method": "GET"
    });
    let denied = client
        .invoke(
            Some(session()),
            invocation,
            Default::default(),
            async |_upcall| unreachable!(),
        )
        .await
        .expect("host refusal is accounted");
    assert_eq!(denied.result.outcome, InvocationOutcome::Denied);
    let detail = denied.result.detail.expect("secret scope denial");
    assert_eq!(
        detail.message.lines().next(),
        Some(
            "GET /api/v1/other is outside drn:secret:api/token. No login you hold for this command covers it."
        )
    );

    stop.send(()).expect("stop service");
    service
        .await
        .expect("service task exits")
        .expect("service stops");
}

pub(super) async fn wait_for_socket(
    path: &Path,
    task: &mut tokio::task::JoinHandle<Result<(), BrokerdError>>,
) {
    for _ in 0..3_000 {
        if std::fs::symlink_metadata(path)
            .is_ok_and(|metadata| metadata.permissions().mode() & 0o077 == 0)
        {
            return;
        }
        if task.is_finished() {
            let result = task.await;
            panic!("broker fixture exited before binding its socket: {result:?}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("broker fixture socket did not become owner-only within thirty seconds");
}

#[derive(Debug)]
struct PanickingResolver;

#[async_trait::async_trait]
impl SecretResolver for PanickingResolver {
    async fn resolve(&self, _secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        panic!("the secret resolver panicked")
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panicking_connection_leaves_the_broker_serving_the_next() {
    let uid = current_uid();
    let directory = private_directory();
    let socket_path = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket_path);
    let secret: SecretDrn = "drn:secret:probe/token".parse().unwrap();
    let mut set = probe_constraint_set();
    set.constraints.http = Some(HttpConstraints {
        allowed_hosts: vec!["127.0.0.1:9".to_owned()],
        allowed_methods: vec!["GET".to_owned()],
        max_requests: 1,
        max_request_bytes: 1024,
        max_response_bytes: 1024,
        allow_plaintext_loopback: true,
        propagate_trace: false,
        request_templates: Vec::new(),
        signed_download: None,
    });
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .unwrap();
    let broker = Broker::new(
        registry,
        "broker-panicking-connection".parse().unwrap(),
        probe_engine(POLICY, ["caller", "cpetersen"]),
        ConstraintCatalog::new([("cli-probe.upper".parse().unwrap(), set)])
            .unwrap()
            .with_agent_credentials(
                serde_json::from_value(json!({"chat-agent": {"cli-probe": [&secret]}})).unwrap(),
            ),
        identities(),
        BrokerLimits::default(),
    )
    .unwrap()
    .with_secret_catalog(
        SecretCatalog::new(
            vec![SecretUseBinding {
                binding_id: "probe-token".to_owned(),
                secret,
                capabilities: ["cli-probe.upper".parse().unwrap()].into(),
                sink: SecretSinkKind::HttpBearer,
                basic_username: None,
                header: None,
                allowed_hosts: vec!["127.0.0.1:9".to_owned()],
                allowed_methods: vec!["GET".to_owned()],
                allowed_paths: vec![HttpPathRule::Exact {
                    path: "/".to_owned(),
                }],
                allow_query: false,
                max_injections: 1,
            }],
            Arc::new(PanickingResolver),
        )
        .unwrap(),
    )
    .unwrap();
    let mut identities = BTreeMap::new();
    identities.insert(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: Some(attestor_grant()),
        },
    );
    let limits = server_limits();
    let server =
        BrokerServer::new(Arc::new(broker), identities, limits).expect("server limits valid");
    let (shutdown_send, shutdown_receive) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(shutdown_receive)));

    let client = BrokerClient::new(&socket_path, uid, limits.frame).expect("client starts");
    client
        .invoke(
            Some(session()),
            request("invoke-resolver-panics"),
            Default::default(),
            async |_upcall| unreachable!(),
        )
        .await
        .expect_err("a panicked connection ends without a reply");
    let surface = client
        .session_surface(Some(session()))
        .await
        .expect("the next connection is served");
    assert_eq!(surface.capabilities.len(), 1);

    shutdown_send.send(()).expect("signal clean shutdown");
    task.await
        .expect("server task exits")
        .expect("a panicked connection does not fail the drain");
}

#[tokio::test]
async fn a_peer_hangup_during_parked_invoke_still_audits_and_closes_streams() {
    use dekopon_broker_protocol::{Arg, InvokeAssets, RunRequest, Streams};
    use std::io::Write as _;
    use tokio::time::timeout;

    let spans = dekopon_test_support::ExportedSpans::default();
    let capture = CaptureLayer::workspace();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(spans.layer())
            .with(capture.clone()),
    );
    for (id, command) in [("parked-direct", false), ("parked-command", true)] {
        let served = RunHarness::start("caller", id).await;
        spans.clear();
        let trace_parent = dekopon_broker_protocol::TraceParent::new([1; 16], [2; 8], 1).unwrap();
        let (stdin, mut feeder) = std::os::unix::net::UnixStream::pair().unwrap();
        feeder.write_all(b"x").unwrap();
        let (stdout, mut reader) = UnixStream::pair().unwrap();
        let assets = InvokeAssets {
            streams: Some(Streams {
                stdin: Some(stdin.try_clone().unwrap().into()),
                stdout: stdout.into_std().unwrap().into(),
            }),
            ..Default::default()
        };
        let call = async {
            if command {
                let request = RunRequest {
                    invocation: id.parse().unwrap(),
                    trace_parent,
                    word: "probe".to_owned(),
                    argv: vec![Arg::Text("upper".into()), Arg::Text("-".into())],
                };
                served
                    .client
                    .run(Some(session()), request, assets, async |_| unreachable!())
                    .await
                    .map(|_| ())
            } else {
                let mut request = request(id);
                request.trace_parent = trace_parent;
                request.input = json!({"text": "", "piped": true});
                served
                    .client
                    .invoke(Some(session()), request, assets, async |_| unreachable!())
                    .await
                    .map(|_| ())
            }
        };
        let guest_read_input = async {
            while rustix::io::ioctl_fionread(&stdin).unwrap() != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            result = call => panic!("call returned before hangup: {result:?}"),
            result = timeout(Duration::from_secs(3), guest_read_input) => result.expect("guest consumed stdin"),
        }
        let read = timeout(Duration::from_secs(2), reader.read(&mut [0]))
            .await
            .expect("stdout closes after hangup")
            .unwrap();
        assert_eq!(read, 0);
        served.stop().await;

        assert!(
            spans
                .find("provider.invoke", &[("stdin.bytes", "1")])
                .is_some()
        );
        let records = capture.events_where("dekopon_broker::audit", &[("invocation.id", id)]);
        assert_eq!(records.len(), 2, "{records:?}");
        assert_eq!(records[0].field("audit.event"), Some("broker.decision"));
        assert_eq!(records[1].field("audit.event"), Some("broker.execution"));
        assert_eq!(records[1].field("error"), Some("peer-disconnected"));
        for name in ["provider.invoke", "broker.execute", "broker.invocation"] {
            spans.assert_outcome(name, "cancelled");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attested_invoke_from_a_peer_without_a_grant_is_denied_not_erred() {
    let uid = current_uid();
    let directory = private_directory();
    let socket_path = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket_path);
    let broker = broker("broker-ungranted-peer").await;
    let mut identities = BTreeMap::new();
    identities.insert(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: None,
        },
    );
    let limits = server_limits();
    let server = BrokerServer::new(broker, identities, limits).expect("server limits valid");
    let (shutdown_send, shutdown_receive) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(shutdown_receive)));

    let client = BrokerClient::new(&socket_path, uid, limits.frame).expect("client starts");
    let result = client
        .invoke(
            Some(session()),
            request("invoke-ungranted-socket"),
            Default::default(),
            async |_upcall| unreachable!(),
        )
        .await
        .expect("a refused attestation is still a completed invocation response");
    assert_eq!(result.result.outcome, InvocationOutcome::Denied);
    assert_eq!(result.result.error.as_deref(), Some("attestation-denied"));

    let records = audit_records(("invocation.id", "invoke-ungranted-socket"));
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].field("principal"),
        Some("caller"),
        "an unauthorized claim is recorded against the peer that made it"
    );
    assert_eq!(records[0].field("actor.kind"), Some("agent"));
    assert_eq!(records[0].field("actor.id"), Some("brokerd-test"));
    assert_eq!(records[0].field("subject"), Some(SLACK_SUBJECT));
    assert_eq!(records[0].field("via"), None);
    assert_eq!(
        records[0].field("decision.reason"),
        Some("attestation-denied")
    );

    shutdown_send.send(()).expect("signal clean shutdown");
    task.await
        .expect("server task exits")
        .expect("server shuts down");
}

#[tokio::test(flavor = "multi_thread")]
async fn mismatched_attestation_binding_is_a_protocol_error() {
    let uid = current_uid();
    let directory = private_directory();
    let socket_path = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket_path);
    let broker = broker("broker-mismatched-binding").await;
    let mut identities = BTreeMap::new();
    identities.insert(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: Some(attestor_grant()),
        },
    );
    let limits = server_limits();
    let server = BrokerServer::new(broker, identities, limits).expect("server limits valid");
    let (shutdown_send, shutdown_receive) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(shutdown_receive)));

    let mut stream = UnixStream::connect(&socket_path)
        .await
        .expect("connect to the fixture socket");
    let envelope = RequestEnvelope::invoke(
        Some(Attestation {
            comment: None,
            subjects: dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
            agent: agent("chat-agent"),
            scope: None,
            invocation: Some(
                "invoke-some-other-proposal"
                    .parse::<InvocationId>()
                    .expect("valid invocation fixture"),
            ),
        }),
        request("invoke-bound-identifier"),
        vec![],
        0,
        None,
    );
    write_frame(&mut stream, &envelope, limits.frame)
        .await
        .expect("write the hand-rolled frame");
    let response = read_frame::<_, ResponseEnvelope>(&mut stream, limits.frame)
        .await
        .expect("read the refusal");
    let BrokerResponse::Error { code, .. } = response.response else {
        panic!("a mismatched binding must not produce an invocation result");
    };
    assert_eq!(code, ERROR_INVALID_REQUEST);
    assert!(
        audit_records(("authorized.by", "broker-mismatched-binding")).is_empty(),
        "a frame refused before dispatch is not a decision about anything"
    );

    shutdown_send.send(()).expect("signal clean shutdown");
    task.await
        .expect("server task exits")
        .expect("server shuts down");
}

#[tokio::test(flavor = "multi_thread")]
async fn unsolicited_upcall_result_is_an_invalid_request() {
    use dekopon_broker_protocol::BrokerRequest;

    let uid = current_uid();
    let directory = private_directory();
    let socket_path = directory.path().join("unsolicited.sock");
    let listener = bind_fixture(&socket_path);
    let broker = broker("broker-unsolicited-upcall").await;
    let mut identities = BTreeMap::new();
    identities.insert(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: None,
        },
    );
    let limits = server_limits();
    let server = BrokerServer::new(broker, identities, limits).expect("server limits");
    let (shutdown_send, shutdown_receive) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(shutdown_receive)));

    let mut stream = UnixStream::connect(&socket_path).await.expect("connect");
    write_frame(
        &mut stream,
        &RequestEnvelope {
            api_version: dekopon_broker_protocol::ProtocolVersion::V1Alpha2,
            request: BrokerRequest::UpcallResult {
                status: 0,
                stderr: String::new(),
                usage: ChildUsage::default(),
            },
        },
        limits.frame,
    )
    .await
    .expect("send stray result");
    let response = read_frame::<_, ResponseEnvelope>(&mut stream, limits.frame)
        .await
        .expect("refusal");
    assert!(
        matches!(response.response, BrokerResponse::Error { code, .. } if code == ERROR_INVALID_REQUEST)
    );
    assert!(audit_records(("authorized.by", "broker-unsolicited-upcall")).is_empty());
    assert_eq!(stream.read(&mut [0]).await.expect("connection closes"), 0);
    shutdown_send.send(()).expect("shutdown");
    task.await.expect("join").expect("clean shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attested_inspection_from_a_peer_without_a_grant_is_refused() {
    let uid = current_uid();
    let directory = private_directory();
    let limits = server_limits();
    let socket_path = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket_path);
    let broker = broker("broker-ungranted-capabilities").await;
    let mut identities = BTreeMap::new();
    identities.insert(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: None,
        },
    );
    let server = BrokerServer::new(broker, identities, limits).expect("server limits valid");
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(stopped)));

    let client = BrokerClient::new(&socket_path, uid, limits.frame).expect("client starts");
    let refused = client
        .session_surface(Some(session()))
        .await
        .expect_err("a peer without attestor authority is refused");
    let ClientError::Remote { code, .. } = refused else {
        panic!("expected a stable remote refusal, got {refused}");
    };
    assert_eq!(code, ERROR_UNAUTHENTICATED);

    stop.send(()).expect("signal clean shutdown");
    task.await
        .expect("server task exits")
        .expect("server shuts down");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_id_only_github_mapping_names_its_principal_on_the_broker_socket() {
    let uid = current_uid();
    let directory = private_directory();
    let socket_path = directory.path().join("github.sock");
    let listener = bind_fixture(&socket_path);
    let mappings = IdentityDirectory::new([
        (
            "drn:github:repo-id::7".parse().unwrap(),
            "repo-principal".parse().unwrap(),
        ),
        (
            Subject::github_repo("owner", "other").unwrap(),
            "other-principal".parse().unwrap(),
        ),
    ])
    .unwrap();
    let policy = r#"@id("repo-prompt")
permit(principal == Dekopon::Principal::"repo-principal",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent")
when { context.via == "caller" };
@id("repo-read")
permit(principal == Dekopon::Principal::"repo-principal",
       action == Dekopon::Action::"cli-probe.upper",
       resource == Dekopon::Provider::"cli-probe")
when { context.via == "caller" && context.agent == "chat-agent" };"#;
    let broker = broker_over_mapped(
        "broker-github-mapping",
        policy,
        mappings,
        ["caller", "repo-principal", "other-principal"],
    )
    .await;
    let mut peers = BTreeMap::new();
    peers.insert(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: Some(AttestorGrant {
                namespaces: Some(vec![
                    "drn:github:repo:owner:*".parse().unwrap(),
                    "drn:github:repo-id::*".parse().unwrap(),
                ]),
            }),
        },
    );
    let limits = server_limits();
    let server = BrokerServer::new(broker, peers, limits).unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(stopped)));
    let client = BrokerClient::new(&socket_path, uid, limits.frame).unwrap();
    let github_claim = |repo: &str, thread: &str| {
        let id = if repo == "repo" { 7 } else { 1 };
        Attestation::for_chat(
            dekopon_core::AttestedSubject::github_repository("owner", repo, id).unwrap(),
            agent("chat-agent"),
            ChatScopeClaim {
                level: None,
                participant: None,
                github: None,
                transport: "github".parse().unwrap(),
                kind: ChatTransportKind::Github,
                conversation: Conversation {
                    kind: ConversationKind::Thread,
                    container: Some("owner".into()),
                    id: format!("owner.{repo}"),
                    thread: Some(thread.into()),
                },
                delivery: None,
                trigger: Trigger::Message,
            },
        )
    };
    let granted = client
        .session_surface(Some(github_claim("repo", "1")))
        .await
        .unwrap();
    assert_eq!(
        granted
            .participant
            .as_ref()
            .map(|speaker| speaker.principal.as_str()),
        Some("repo-principal")
    );
    assert_eq!(granted.capabilities.len(), 1);
    assert_eq!(
        granted.capabilities[0].capability.id.as_str(),
        "cli-probe.upper"
    );
    for (repo, thread) in [("other", "1"), ("other", "2")] {
        let denied = client
            .session_surface(Some(github_claim(repo, thread)))
            .await
            .expect_err("the mapped second principal has no agent.prompt grant");
        assert!(matches!(denied, ClientError::SessionRefused(
            dekopon_broker_protocol::SessionRefusal::AgentDenied { principal }
        ) if principal.as_str() == "other-principal"));
    }
    let unmapped = client
        .session_surface(Some(github_claim("unknown", "3")))
        .await
        .expect_err("unmapped repo has no principal");
    assert!(matches!(
        unmapped,
        ClientError::SessionRefused(dekopon_broker_protocol::SessionRefusal::UnmappedSubject)
    ));
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn strict_startup_refuses_every_policy_that_names_something_absent() {
    let uid = current_uid();
    let directory = private_directory();
    let config_path = directory.path().join("broker.json");
    let policies_path = directory.path().join("policies.cedar");
    let document = json!({
        "apiVersion": CONFIG_API_VERSION,
        "socketPath": directory.path().join("broker.sock"),
        "policiesPath": &policies_path,
        "strict": true,
        "providers": [provider_fixture("cli-probe-provider.wasm")],
        "identities": [{
            "uid": uid,
            "principal": "caller",
            "actor": {"type": "agent", "agent": "brokerd-test"}
        }],
        "capabilities": probe_capabilities()
    });
    write_owner_only(
        &config_path,
        &serde_json::to_vec(&document).expect("config serializes"),
    );

    for (policies, label) in [
        (
            r#"@id("names-nobody")
               permit(principal == Dekopon::Principal::"nobody",
                      action == Dekopon::Action::"cli-probe.upper",
                      resource == Dekopon::Provider::"cli-probe");"#,
            "an undeclared principal",
        ),
        (
            r#"@id("names-an-unloaded-capability")
               permit(principal == Dekopon::Principal::"caller",
                      action == Dekopon::Action::"cli-probe.nonexistent",
                      resource == Dekopon::Provider::"cli-probe");"#,
            "an unloaded capability",
        ),
        (
            r#"@id("names-an-unconstrained-capability")
               permit(principal == Dekopon::Principal::"caller",
                      action == Dekopon::Action::"cli-probe.reverse",
                      resource == Dekopon::Provider::"cli-probe");"#,
            "a capability with no constraint set",
        ),
    ] {
        write_owner_only(&policies_path, policies.as_bytes());
        let error = run(&config_path, async {}, ShutdownDeadline::default())
            .await
            .err()
            .unwrap_or_else(|| panic!("{label} must refuse startup"));
        assert!(
            matches!(
                error,
                BrokerdError::Policy { .. }
                    | BrokerdError::Broker(BrokerBuildError::UnconstrainedCapability { .. })
            ),
            "{label} produced the wrong refusal: {error:?}"
        );
    }
    assert!(!directory.path().join("broker.sock").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn default_startup_tolerates_names_no_loaded_provider_declares() {
    let uid = current_uid();
    let directory = private_directory();
    let config_path = directory.path().join("broker.json");
    let policies_path = directory.path().join("policies.cedar");
    let document = json!({
        "apiVersion": CONFIG_API_VERSION,
        "socketPath": directory.path().join("broker.sock"),
        "policiesPath": &policies_path,
        "providers": [provider_fixture("cli-probe-provider.wasm")],
        "identities": [{
            "uid": uid,
            "principal": "caller",
            "actor": {"type": "agent", "agent": "brokerd-test"}
        }],
        "capabilities": probe_capabilities()
    });
    write_owner_only(
        &config_path,
        &serde_json::to_vec(&document).expect("config serializes"),
    );

    for (policies, label) in [
        (
            r#"@id("names-an-unloaded-capability")
               permit(principal == Dekopon::Principal::"caller",
                      action == Dekopon::Action::"cli-probe.nonexistent",
                      resource == Dekopon::Provider::"cli-probe");"#,
            "an unloaded capability",
        ),
        (
            r#"@id("names-an-unconstrained-capability")
               permit(principal == Dekopon::Principal::"caller",
                      action == Dekopon::Action::"cli-probe.reverse",
                      resource == Dekopon::Provider::"cli-probe");"#,
            "a capability with no constraint set",
        ),
        (
            r#"@id("mixes-loaded-and-unloaded")
               permit(principal == Dekopon::Principal::"caller",
                      action in [Dekopon::Action::"cli-probe.upper",
                                 Dekopon::Action::"cli-probe.nonexistent"],
                      resource == Dekopon::Provider::"cli-probe");"#,
            "a grant mixing a loaded and an unloaded capability",
        ),
    ] {
        write_owner_only(&policies_path, policies.as_bytes());
        run(&config_path, async {}, ShutdownDeadline::default())
            .await
            .unwrap_or_else(|error| panic!("{label} must start when tolerating: {error:?}"));
    }

    write_owner_only(
        &policies_path,
        r#"@id("names-nobody")
           permit(principal == Dekopon::Principal::"nobody",
                  action == Dekopon::Action::"cli-probe.upper",
                  resource == Dekopon::Provider::"cli-probe");"#
            .as_bytes(),
    );
    let error = run(&config_path, async {}, ShutdownDeadline::default())
        .await
        .expect_err("an undeclared principal refuses startup even when tolerating");
    assert!(matches!(error, BrokerdError::Policy { .. }), "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_non_invoke_frame_with_descriptors_is_refused_without_a_broker_decision() {
    use dekopon_broker_protocol::DescriptorStream;
    use std::os::fd::AsFd as _;
    let uid = current_uid();
    let directory = tempfile::tempdir().unwrap();
    let socket_path = directory.path().join("broker.sock");
    let listener = UnixListener::bind(&socket_path).unwrap();
    let broker = broker("broker-descriptor-frame").await;
    let identities = BTreeMap::from([(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: None,
        },
    )]);
    let limits = server_limits();
    let server = BrokerServer::new(broker, identities, limits).unwrap();
    let (shutdown_send, shutdown_receive) = oneshot::channel();
    let task = tokio::spawn(server.serve(listener, shutdown_on(shutdown_receive)));
    let stream = UnixStream::connect(&socket_path).await.unwrap();
    let mut stream = DescriptorStream::new(stream);
    let file = tempfile::tempfile().unwrap();
    stream
        .write_frame(
            &RequestEnvelope::capabilities(None, None),
            &[file.as_fd()],
            limits.frame,
        )
        .await
        .unwrap();
    let (response, descriptors) = stream
        .read_frame::<ResponseEnvelope>(limits.frame)
        .await
        .unwrap();
    assert!(descriptors.is_empty());
    assert!(
        matches!(response.response, BrokerResponse::Error { code, .. } if code == ERROR_INVALID_REQUEST)
    );
    assert!(audit_records(("authorized.by", "broker-descriptor-frame")).is_empty());
    shutdown_send.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn successful_asset_descriptors_and_send_effects_cross_the_real_server_with_ordinary_audit() {
    dekopon_broker_host::enable_test_component_memoization();
    use dekopon_broker_protocol::{AssetEncoding, AssetRow, AssetSend, InvokeAssets};
    use dekopon_capability::AssetConstraints;
    use dekopon_http_host::asset::AssetDirectory;
    use std::os::unix::fs::FileExt as _;
    let uid = current_uid();
    let directory = private_directory();
    let socket_path = directory.path().join("broker.sock");
    let assets_root = directory.path().join("assets");
    fs::create_dir(&assets_root).unwrap();
    let listener = bind_fixture(&socket_path);
    let mut registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .unwrap();
    let asset_directory = AssetDirectory::new(assets_root.clone(), 1024);
    registry.set_assets(asset_directory.clone());
    let capability: CapabilityId = "http-probe.purge".parse().unwrap();
    let provider: ProviderId = "http-probe".parse().unwrap();
    let world = PolicyWorld::new(
        [
            "caller".parse::<PrincipalId>().unwrap(),
            "cpetersen".parse().unwrap(),
        ],
        [(capability.clone(), provider.clone())],
    )
    .unwrap();
    let engine = PolicyEngine::new(
        r#"@id("cpetersen-may-prompt-chat-agent")
permit(principal == Dekopon::Principal::"cpetersen", action == Dekopon::Action::"agent.prompt", resource == Dekopon::Agent::"chat-agent");
@id("cpetersen-http-probe-purge")
permit(principal == Dekopon::Principal::"cpetersen", action == Dekopon::Action::"http-probe.purge", resource == Dekopon::Provider::"http-probe");"#,
        &world,
    )
    .unwrap();
    let catalog = ConstraintCatalog::new([(
        capability.clone(),
        ConstraintSet {
            egress_profile: None,
            provider,
            constraints: ExecutionConstraints {
                asset: Some(AssetConstraints {
                    attach: true,
                    send: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        },
    )])
    .unwrap();
    install_capture();
    let broker = Arc::new(
        Broker::new(
            registry,
            "broker-asset-descriptors".parse().unwrap(),
            engine,
            catalog,
            identities(),
            BrokerLimits::default(),
        )
        .unwrap(),
    );
    let limits = server_limits();
    let server = BrokerServer::new(
        broker,
        BTreeMap::from([(
            uid,
            MappedPeer {
                context: context("caller"),
                attestor: Some(attestor_grant()),
            },
        )]),
        limits,
    )
    .unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(server.serve(listener, shutdown_on(stopped)));
    let client = BrokerClient::new(&socket_path, uid, limits.frame).unwrap();
    let mut invocation = request("attach-asset");
    invocation.capability = capability.clone();
    invocation.input = json!({"assetMode": "attach"});
    let (streams, attached_stdout) = stdio(None);
    let attached = client
        .invoke(
            Some(session()),
            invocation,
            streams,
            async |_upcall| unreachable!(),
        )
        .await
        .unwrap();
    assert_eq!(attached.result.outcome, InvocationOutcome::Succeeded);
    assert_eq!(attached_stdout.join().unwrap(), b"{\"ok\":true}\n");
    assert_eq!(attached.attached.len(), 1);
    assert_eq!(attached.descriptors.len(), 1);
    let file = std::fs::File::from(attached.descriptors.into_iter().next().unwrap());
    let mut bytes = [0; 11];
    file.read_exact_at(&mut bytes, 0).unwrap();
    assert_eq!(&bytes, b"asset probe");
    assert!(file.write_at(b"x", 0).is_err());
    assert_eq!(fs::read_dir(&assets_root).unwrap().count(), 0);
    let (streams, sent_stdout) = stdio(None);
    let sent = client
        .run(
            Some(session()),
            dekopon_broker_protocol::RunRequest {
                invocation: "send-asset".parse().unwrap(),
                trace_parent: TRACE_PARENT.parse().unwrap(),
                word: "httpprobe".to_owned(),
                argv: vec![
                    dekopon_broker_protocol::Arg::Text("asset-send".to_owned()),
                    dekopon_broker_protocol::Arg::Asset(
                        dekopon_broker_protocol::AssetIndex::try_from(0).unwrap(),
                    ),
                    dekopon_broker_protocol::Arg::Text("days.txt".to_owned()),
                ],
            },
            InvokeAssets {
                rows: vec![AssetRow {
                    id: 1,
                    content_type: "text/plain".to_owned(),
                    encoding: AssetEncoding::Identity,
                    bytes: Some(11),
                    origin: "provider:http-probe.purge".to_owned(),
                    sent: false,
                    derived: None,
                }],
                descriptors: vec![file.into()],
                sends_remaining: 1,
                streams: streams.streams,
            },
            async |_upcall| unreachable!(),
        )
        .await
        .unwrap();
    let dekopon_broker_protocol::RunOutcome::Invoked {
        result,
        sent: sends,
        ..
    } = sent.outcome
    else {
        panic!("send invoked");
    };
    assert_eq!(result.outcome, InvocationOutcome::Succeeded);
    assert!(!sent_stdout.join().unwrap().is_empty());
    assert_eq!(
        sends,
        [AssetSend::Named {
            id: 1,
            name: "days.txt".to_owned().try_into().unwrap()
        }]
    );
    assert!(sent.descriptors.is_empty());
    let records = audit_records(("authorized.by", "broker-asset-descriptors"));
    assert_eq!(records.len(), 4);
    assert_eq!(records[0].field("principal"), Some("cpetersen"));
    assert_eq!(records[0].field("via"), Some("caller"));
    assert_eq!(records[0].field("subject"), Some(SLACK_SUBJECT));

    let mut invocation = request("caught-over-budget");
    invocation.capability = capability.clone();
    invocation.input = json!({"assetMode": "budget-write", "bytes": 1025});
    let refused = client
        .invoke(
            Some(session()),
            invocation,
            InvokeAssets::default(),
            async |_upcall| unreachable!(),
        )
        .await
        .unwrap();
    assert_eq!(refused.result.outcome, InvocationOutcome::Failed);
    assert_eq!(refused.result.error.as_deref(), Some("over-budget"));
    assert!(
        refused.attached.is_empty()
            && refused.removed.is_empty()
            && refused.sent.is_empty()
            && refused.descriptors.is_empty()
    );

    let stream = UnixStream::connect(&socket_path)
        .await
        .unwrap()
        .into_std()
        .unwrap();
    stream.shutdown(std::net::Shutdown::Read).unwrap();
    let mut stream =
        dekopon_broker_protocol::DescriptorStream::new(UnixStream::from_std(stream).unwrap());
    let mut invocation = request("failed-asset-response-write");
    invocation.capability = capability;
    invocation.input = json!({"assetMode": "attach"});
    let attestation = session().bound_to(invocation.id.clone());
    stream
        .write_frame(
            &RequestEnvelope::invoke(Some(attestation), invocation, vec![], 0, None),
            &[],
            limits.frame,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while audit_records(("authorized.by", "broker-asset-descriptors")).len() < 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(stream);
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(fs::read_dir(&assets_root).unwrap().count(), 0);
    asset_directory
        .allocate()
        .await
        .unwrap()
        .write(vec![0; 1024])
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_capability_the_owner_did_not_list_gets_no_constraint_set() {
    dekopon_broker_host::enable_test_component_memoization();
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .expect("load cli-probe fixture");
    let unlisted = "cli-probe.reverse"
        .parse::<CapabilityId>()
        .expect("valid capability fixture");
    assert!(
        registry
            .capabilities()
            .any(|(_, capability)| capability.id == unlisted),
        "the fixture declares a capability the block leaves out"
    );
    let providers = serde_json::from_value(probe_capabilities()).expect("capabilities decode");

    let (sets, problems) = capabilities::constraint_sets(&providers, registry.manifests());

    assert_eq!(problems, []);
    assert_eq!(
        sets.keys().map(CapabilityId::as_str).collect::<Vec<_>>(),
        ["cli-probe.upper"]
    );
}

fn spawn_catalog() -> ConstraintCatalog {
    ConstraintCatalog::new([
        ("cli-probe.upper".parse().unwrap(), probe_constraint_set()),
        ("cli-probe.write".parse().unwrap(), probe_constraint_set()),
    ])
    .expect("both fixture capabilities have constraints")
}

fn spawn_policy() -> PolicyEngine {
    let world = PolicyWorld::new(
        ["caller", "cpetersen"]
            .into_iter()
            .map(|name| name.parse().unwrap()),
        ["cli-probe.upper", "cli-probe.write"]
            .into_iter()
            .map(|name| (name.parse().unwrap(), "cli-probe".parse().unwrap())),
    )
    .expect("spawn policy world");
    PolicyEngine::new(
        &format!(
            "{POLICY}\n@id(\"chat-agent-write\")\npermit(principal == Dekopon::Principal::\"cpetersen\", action == Dekopon::Action::\"cli-probe.write\", resource == Dekopon::Provider::\"cli-probe\") when {{ context.via == \"caller\" && context.agent == \"chat-agent\" && context has trigger && context.trigger == \"message\" }};"
        ),
        &world,
    )
    .expect("policy restricts writes to messages")
}

struct SpawnBroker {
    _directory: tempfile::TempDir,
    _component: tempfile::NamedTempFile,
    socket: std::path::PathBuf,
    shutdown: oneshot::Sender<()>,
    server: tokio::task::JoinHandle<Result<(), dekopon_brokerd::ServerError>>,
}

impl SpawnBroker {
    async fn start(broker_principal: &str, max_connections: usize) -> Self {
        Self::start_for(broker_principal, max_connections, spawn_component::SCRIPT).await
    }

    async fn start_for(broker_principal: &str, max_connections: usize, script: &str) -> Self {
        let component = if script == spawn_component::SCRIPT {
            spawn_component::component()
        } else {
            spawn_component::component_for(script)
        };
        Self::serve(
            broker_principal,
            max_connections,
            component,
            BrokerHostLimits::default(),
            spawn_policy(),
            spawn_catalog(),
        )
        .await
    }

    async fn serve(
        broker_principal: &str,
        max_connections: usize,
        component: tempfile::NamedTempFile,
        host_limits: BrokerHostLimits,
        policy: PolicyEngine,
        catalog: ConstraintCatalog,
    ) -> Self {
        dekopon_broker_host::enable_test_component_memoization();
        let registry = BrokerProviderRegistry::load([component.path()], host_limits)
            .await
            .expect("spawn fixture loads");
        install_capture();
        let broker = Arc::new(
            Broker::new(
                registry,
                broker_principal.parse().unwrap(),
                policy,
                catalog,
                identities(),
                BrokerLimits::default(),
            )
            .expect("broker starts"),
        );
        let directory = private_directory();
        let socket = directory.path().join("broker.sock");
        let listener = bind_fixture(&socket);
        let identities = BTreeMap::from([(
            current_uid(),
            MappedPeer {
                context: AuthenticatedContext::new(
                    "caller".parse().unwrap(),
                    Actor::Service {
                        principal: "caller".parse().unwrap(),
                    },
                )
                .unwrap(),
                attestor: Some(attestor_grant()),
            },
        )]);
        let limits = ServerLimits {
            max_connections,
            ..server_limits()
        };
        let server = BrokerServer::new(broker, identities, limits).expect("server starts");
        let (shutdown, stop) = oneshot::channel::<()>();
        let server = tokio::spawn(server.serve(listener, shutdown_on(stop)));
        Self {
            _directory: directory,
            _component: component,
            socket,
            shutdown,
            server,
        }
    }

    async fn invoke(&self, id: &str, input: Value) -> DescriptorStream {
        let mut invocation = request(id);
        invocation.input = input;
        let attestation = session().bound_to(invocation.id.clone());
        let mut gateway = DescriptorStream::new(UnixStream::connect(&self.socket).await.unwrap());
        gateway
            .write_frame(
                &RequestEnvelope::invoke(Some(attestation), invocation, vec![], 0, None),
                &[],
                server_limits().frame,
            )
            .await
            .unwrap();
        gateway
    }

    async fn stop(self) {
        self.shutdown.send(()).expect("stop broker");
        self.server
            .await
            .expect("server task")
            .expect("clean shutdown");
    }
}

struct ProbeJobs {
    leg: parking_lot::Mutex<Option<std::sync::Weak<BrokerLeg>>>,
    result: parking_lot::Mutex<Option<Arc<dekopon_shell::JobResult>>>,
}

impl JobControl for ProbeJobs {
    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal> {
        let leg = self
            .leg
            .lock()
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .expect("probe job uses the same live broker leg");
        let tree = seed.tree().clone();
        let outcome = Interpreter::new(Limits::default(), dekopon_test_support::shell_threads())
            .start_seed(seed, &tree)?
            .run(leg.as_ref(), &tree);
        *self.result.lock() = Some(Arc::new(dekopon_shell::JobResult {
            failed_commands: outcome.failed_commands.continued,
            subagents: Vec::new(),
            outcome: dekopon_process::JobOutcome::Failed,
            exit: outcome.exit_code,
            output: outcome.output.settle_job(|_| dekopon_shell::Kept::Nowhere),
            assets: Vec::new(),
            asset_errors: Vec::new(),
        }));
        Ok(JobId::new(1))
    }

    fn list(&self) -> Vec<JobSummary> {
        Vec::new()
    }

    fn wait(
        &self,
        ids: &[JobId],
        _keep_waiting: &dyn Fn() -> bool,
    ) -> Vec<Result<JobWait, JobRefusal>> {
        ids.iter()
            .map(|id| {
                assert_eq!(*id, JobId::new(1));
                Ok(JobWait::Exited(
                    self.result.lock().clone().expect("probe job already ran"),
                ))
            })
            .collect()
    }

    fn kill(&self, _id: JobId) -> Result<(), JobRefusal> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn real_broker_probe_child_and_probe_started_job_refuse_write_on_same_leg() {
    for (broker_principal, script) in [
        ("broker-probe-child", "probe"),
        ("broker-probe-started-job", "probe & wait $!"),
    ] {
        let broker = SpawnBroker::start_for(broker_principal, 4, script).await;
        let claim = Attestation::for_chat(
            dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
            agent("chat-agent"),
            ChatScopeClaim {
                level: None,
                participant: None,
                github: None,
                transport: "scientist-slack".parse().unwrap(),
                kind: ChatTransportKind::Slack,
                conversation: Conversation {
                    kind: ConversationKind::Thread,
                    container: Some("t0123abc".to_owned()),
                    id: "c0123abc".to_owned(),
                    thread: Some("1712345678.000100".to_owned()),
                },
                delivery: None,
                trigger: Trigger::Probe,
            },
        );
        let client = BrokerClient::new(&broker.socket, current_uid(), server_limits().frame)
            .expect("real broker client");
        let control = Arc::new(ProbeJobs {
            leg: parking_lot::Mutex::new(None),
            result: parking_lot::Mutex::new(None),
        });
        let leg = Arc::new(
            BrokerLeg::connect(client, Some(claim))
                .await
                .expect("broker-owned probe surface")
                .with_job_control(Arc::clone(&control) as Arc<dyn JobControl>),
        );
        *control.leg.lock() = Some(Arc::downgrade(&leg));
        assert!(
            !leg.is_granted("cli-probe.write"),
            "broker withheld write from probe"
        );
        let (stdout, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::task::spawn_blocking(move || {
                let tree = TreeContext::new(
                    Limits::default(),
                    CallBudget::new(64),
                    dekopon_test_support::shell_threads(),
                );
                leg.invoke(
                    CommandProposal::new("cli-probe.upper", json!({}), None),
                    Streams {
                        stdin: None,
                        stdout: stdout.into(),
                    },
                    &tree,
                )
            }),
        )
        .await
        .expect("gateway child terminates")
        .expect("blocking worker joins");
        assert!(
            matches!(result, CapabilityCallResult::Exited { status, .. } if status.get() == 127),
            "child's write is unavailable at the leg surface: {result:?}"
        );
        assert_eq!(
            control.result.lock().as_ref().map(|job| job.exit.get()),
            (script.contains('&')).then_some(ExitCode::NOT_FOUND.get()),
            "a probe-started job ran on the same leg"
        );
        let records = audit_records(("authorized.by", broker_principal));
        let invocations = records
            .iter()
            .filter_map(|record| record.field("invocation.id"))
            .collect::<Vec<_>>();
        assert_eq!(
            invocations.len(),
            2,
            "parent decision and outcome audited: {records:?}"
        );
        assert_eq!(
            invocations[0], invocations[1],
            "no child Invoke reached the real broker: {records:?}"
        );
        broker.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn real_broker_refuses_probe_and_job_child_writes_during_spawn_upcalls() {
    for trigger in [Trigger::Probe, Trigger::Job] {
        let broker = SpawnBroker::start("broker-spawn-child-writes", 4).await;
        let claim = Attestation::for_chat(
            dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
            agent("chat-agent"),
            ChatScopeClaim {
                level: None,
                participant: None,
                github: None,
                transport: "scientist-slack".parse().unwrap(),
                kind: ChatTransportKind::Slack,
                conversation: Conversation {
                    kind: ConversationKind::Thread,
                    container: Some("t0123abc".to_owned()),
                    id: "c0123abc".to_owned(),
                    thread: Some("1712345678.000100".to_owned()),
                },
                delivery: None,
                trigger,
            },
        );
        let mut parent = DescriptorStream::new(UnixStream::connect(&broker.socket).await.unwrap());
        let parent_id = "parent-child-write";
        parent
            .write_frame(
                &RequestEnvelope::invoke(
                    Some(claim.clone().bound_to(parent_id.parse().unwrap())),
                    request(parent_id),
                    Vec::new(),
                    0,
                    None,
                ),
                &[],
                server_limits().frame,
            )
            .await
            .unwrap();
        let stdout = receive_upcall(&mut parent, parent_id).await;
        let client = BrokerClient::new(&broker.socket, current_uid(), server_limits().frame)
            .expect("authenticated child client");
        let mut child = request("nested-write");
        child.capability = "cli-probe.write".parse().unwrap();
        let result = client
            .invoke(
                Some(claim),
                child,
                Default::default(),
                async |_upcall| unreachable!(),
            )
            .await
            .expect("real broker answers child proposal");
        assert_eq!(result.result.outcome, InvocationOutcome::Denied);
        assert_eq!(result.result.error.as_deref(), Some("policy-denied"));
        drop(stdout);
        answer_upcall(&mut parent, 126, "").await;
        assert_eq!(
            terminal(&mut parent).await.outcome,
            InvocationOutcome::Failed
        );
        broker.stop().await;
    }
}

async fn read_response(
    gateway: &mut DescriptorStream,
) -> (BrokerResponse, Vec<std::os::fd::OwnedFd>) {
    let (envelope, descriptors) = tokio::time::timeout(
        Duration::from_secs(10),
        gateway.read_frame::<ResponseEnvelope>(server_limits().frame),
    )
    .await
    .expect("broker answers without hanging")
    .expect("well-formed frame");
    (envelope.response, descriptors)
}

async fn receive_upcall(gateway: &mut DescriptorStream, id: &str) -> UpcallStreams {
    let (response, descriptors) = read_response(gateway).await;
    let BrokerResponse::Upcall {
        parent,
        script,
        stdin,
        ..
    } = response
    else {
        panic!("expected an upcall, got {response:?}");
    };
    assert_eq!(parent.as_str(), id);
    assert_eq!(script, spawn_component::SCRIPT);
    assert_eq!(stdin, UpcallStdin::None);
    UpcallStreams::receive(stdin, descriptors).expect("upcall descriptors")
}

async fn answer_upcall(gateway: &mut DescriptorStream, status: u8, stderr: &str) {
    gateway
        .write_frame(
            &RequestEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                request: BrokerRequest::UpcallResult {
                    status,
                    stderr: stderr.to_owned(),
                    usage: ChildUsage {
                        wall_micros: 1,
                        fuel: 2,
                        peak_memory_bytes: 3,
                        calls: 4,
                    },
                },
            },
            &[],
            server_limits().frame,
        )
        .await
        .unwrap();
}

async fn terminal(gateway: &mut DescriptorStream) -> dekopon_capability::InvocationResult {
    let response = read_response(gateway).await.0;
    let BrokerResponse::Invocation { result, .. } = response else {
        panic!("expected the invocation result, got {response:?}");
    };
    result
}

async fn wait_for_peer_close(stdout: std::os::fd::OwnedFd) -> std::io::ErrorKind {
    tokio::task::spawn_blocking(move || {
        use std::io::Write as _;
        let mut stdout = std::os::unix::net::UnixStream::from(stdout);
        for _ in 0..300 {
            if let Err(error) = stdout.write_all(b"x") {
                return error.kind();
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the host kept the child's stdout open");
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn guest_wait_before_300k_stdout() {
    const CHILD_OUTPUT_BYTES: usize = 300 * 1024;
    let broker = SpawnBroker::start("broker-guest-wait", 4).await;
    let mut gateway = broker.invoke("invoke-wait-first", json!({})).await;
    let streams = receive_upcall(&mut gateway, "invoke-wait-first").await;
    let written = tokio::task::spawn_blocking(move || {
        use std::io::Write as _;
        let mut stdout = std::os::unix::net::UnixStream::from(streams.stdout);
        stdout.write_all(&vec![b'x'; CHILD_OUTPUT_BYTES])
    });
    tokio::time::timeout(Duration::from_secs(10), written)
        .await
        .expect("the host drains a waiting guest's stdout")
        .unwrap()
        .expect("the whole child output is accepted");
    answer_upcall(&mut gateway, 0, "").await;
    let result = terminal(&mut gateway).await;
    assert_eq!(result.outcome, InvocationOutcome::Succeeded);
    broker.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upcall_result_reaches_the_guest_byte_for_byte() {
    let broker = SpawnBroker::start("broker-intact-upcall", 4).await;
    let mut gateway = broker.invoke("invoke-intact-result", json!({})).await;
    let streams = receive_upcall(&mut gateway, "invoke-intact-result").await;
    drop(streams);
    answer_upcall(&mut gateway, 42, "child stderr").await;
    let result = terminal(&mut gateway).await;
    assert_eq!(result.outcome, InvocationOutcome::Failed);
    assert_eq!(result.exit_status.map(std::num::NonZeroU8::get), Some(42));
    broker.stop().await;
}

#[tokio::test]
async fn a_delayed_upcall_reply_is_traced_under_its_invocation() {
    let broker = SpawnBroker::start("broker-delayed-upcall", 4).await;
    let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
    let client = BrokerClient::new(&broker.socket, current_uid(), server_limits().frame).unwrap();
    let mut invocation = request("invoke-delayed");
    invocation.trace_parent =
        dekopon_broker_protocol::TraceParent::new([1; 16], [2; 8], 1).unwrap();
    invocation.input = json!({});
    let result = client
        .invoke(
            Some(session()),
            invocation,
            Default::default(),
            async |upcall| {
                assert_eq!(upcall.script, spawn_component::SCRIPT);
                drop(upcall.streams);
                tokio::time::pause();
                tokio::time::advance(Duration::from_millis(10)).await;
                tokio::time::resume();
                dekopon_broker_protocol::UpcallExit {
                    status: 0,
                    stderr: String::new(),
                    usage: ChildUsage::default(),
                }
            },
        )
        .await
        .unwrap();
    assert_eq!(result.result.outcome, InvocationOutcome::Succeeded);
    broker.stop().await;

    let parent = spans
        .find("broker.invocation", &[("invocation", "invoke-delayed")])
        .unwrap();
    let wait = spans
        .find(
            "sync.wait",
            &[
                ("sync.name", "broker.upcall_reply"),
                ("sync.outcome", "acquired"),
            ],
        )
        .expect("the delayed reply closed its wait");
    assert_eq!(wait.parent_span_id, parent.span_context.span_id());
    assert_eq!(wait.span_context.trace_id(), parent.span_context.trace_id());
}

#[tokio::test(flavor = "multi_thread")]
async fn gateway_hangup_mid_upcall() {
    let broker = SpawnBroker::start("broker-gateway-hangup", 4).await;
    let mut gateway = broker.invoke("invoke-gateway-hangup", json!({})).await;
    let streams = receive_upcall(&mut gateway, "invoke-gateway-hangup").await;
    drop(gateway);
    assert_eq!(
        wait_for_peer_close(streams.stdout).await,
        std::io::ErrorKind::BrokenPipe
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while audit_records(("invocation.id", "invoke-gateway-hangup")).len() < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("terminal audit after the gateway hangs up");
    assert_eq!(
        audit_records(("invocation.id", "invoke-gateway-hangup"))[1].field("error"),
        Some("peer-disconnected")
    );
    broker.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopping_broker_answers_a_call_still_waiting_on_its_script() {
    for (trap, error) in [(false, "broker-stopping"), (true, "provider-trap")] {
        let id = format!("invoke-stopping-upcall-{trap}");
        let SpawnBroker {
            socket,
            shutdown,
            server,
            _directory,
            _component,
        } = SpawnBroker::start(&format!("broker-stopping-upcall-{trap}"), 4).await;
        let client = BrokerClient::new(&socket, current_uid(), server_limits().frame).unwrap();
        let mut invocation = request(&id);
        invocation.input = json!({"trap": trap});
        let mut broker = Some((shutdown, server));
        let result = client
            .invoke(
                Some(session()),
                invocation,
                Default::default(),
                async |upcall| {
                    use std::io::Write as _;
                    let (shutdown, server) = broker.take().expect("one upcall");
                    let mut stdout = std::os::unix::net::UnixStream::from(upcall.streams.stdout);
                    if trap {
                        stdout.write_all(b"x").unwrap();
                    }
                    shutdown.send(()).unwrap();
                    server
                        .await
                        .unwrap()
                        .expect("the script does not hold the broker up");
                    dekopon_broker_protocol::UpcallExit {
                        status: 0,
                        stderr: String::new(),
                        usage: ChildUsage::default(),
                    }
                },
            )
            .await
            .expect("the answer outlives the broker")
            .result;
        assert_eq!(result.outcome, InvocationOutcome::Failed);
        assert_eq!(result.error.as_deref(), Some(error));
        let records = audit_records(("invocation.id", &id));
        assert_eq!(records.len(), 2, "one decision and one outcome");
        assert_eq!(records[1].field("error"), Some(error));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_script_result_too_large_to_send_fails_without_waiting_for_an_answer() {
    let broker = SpawnBroker::start("broker-oversized-exit", 4).await;
    let client = BrokerClient::new(&broker.socket, current_uid(), server_limits().frame).unwrap();
    let call = client.invoke(
        Some(session()),
        request("invoke-oversized-exit"),
        Default::default(),
        async |_| dekopon_broker_protocol::UpcallExit {
            status: 0,
            stderr: "x".repeat(server_limits().frame.max_frame_bytes),
            usage: ChildUsage::default(),
        },
    );
    let result = tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .expect("a broker still waiting for the result has no answer to read");
    assert!(matches!(
        result,
        Err(ClientError::Protocol {
            source: dekopon_broker_protocol::ProtocolError::FrameTooLarge { .. },
            ..
        })
    ));
    broker.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopping_broker_ends_a_command_line_that_never_finishes_parsing() {
    use dekopon_broker_protocol::{InvokeAssets, RunOutcome, RunRequest, Streams};

    let SpawnBroker {
        socket,
        shutdown,
        server,
        _directory,
        _component,
    } = SpawnBroker::serve(
        "broker-stopping-parse",
        4,
        parked_component::component(),
        BrokerHostLimits {
            max_timeout: Duration::from_secs(60),
            fuel: u64::MAX,
            ..BrokerHostLimits::default()
        },
        probe_engine(POLICY, ["caller", "cpetersen"]),
        probe_catalog(),
    )
    .await;
    let client = BrokerClient::new(&socket, current_uid(), server_limits().frame).unwrap();
    let (stdin, _feeder) = std::os::unix::net::UnixStream::pair().unwrap();
    let (stdout, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
    let call = client.run(
        Some(session()),
        RunRequest {
            invocation: "stopping-parse".parse().unwrap(),
            trace_parent: TRACE_PARENT.parse().unwrap(),
            word: "probe".to_owned(),
            argv: Vec::new(),
        },
        InvokeAssets {
            streams: Some(Streams {
                stdin: Some(stdin.into()),
                stdout: stdout.into(),
            }),
            ..Default::default()
        },
        async |_| unreachable!(),
    );
    let stop = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        shutdown.send(()).unwrap();
    };
    let (response, ()) = tokio::join!(call, stop);
    let outcome = response.expect("the broker answers").outcome;
    assert!(
        matches!(&outcome, RunOutcome::Refused { error } if error.code == "broker-stopping"
            && error.message == "The broker is restarting. Nothing ran. Run it again in a moment."),
        "{outcome:?}"
    );
    server
        .await
        .unwrap()
        .expect("the drain finishes inside the grace");
}

#[tokio::test(flavor = "multi_thread")]
async fn capacity_exhausted_frame() {
    let broker = SpawnBroker::start("broker-capacity-frame", 1).await;
    let mut parent = broker.invoke("invoke-holds-the-permit", json!({})).await;
    let streams = receive_upcall(&mut parent, "invoke-holds-the-permit").await;
    let mut child = DescriptorStream::new(UnixStream::connect(&broker.socket).await.unwrap());
    let refusal = read_response(&mut child).await.0;
    let BrokerResponse::Error { code, .. } = refusal else {
        panic!("expected a capacity refusal, got {refusal:?}");
    };
    assert_eq!(code, ERROR_CAPACITY_EXHAUSTED);
    let client = BrokerClient::new(&broker.socket, current_uid(), server_limits().frame)
        .expect("capacity client");
    assert!(matches!(
        client.session_surface(None).await,
        Err(ClientError::Remote { code, .. }) if code == ERROR_CAPACITY_EXHAUSTED
    ));
    drop(streams);
    answer_upcall(&mut parent, 0, "").await;
    assert_eq!(
        terminal(&mut parent).await.outcome,
        InvocationOutcome::Succeeded
    );
    broker.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_upcall_result_cancels_parent_and_releases_child() {
    use std::os::fd::AsFd as _;

    let broker = SpawnBroker::start("broker-malformed-upcall", 4).await;
    let mut gateway = broker.invoke("invoke-malformed-reply", json!({})).await;
    let streams = receive_upcall(&mut gateway, "invoke-malformed-reply").await;
    let (extra, _) = std::os::unix::net::UnixStream::pair().unwrap();
    gateway
        .write_frame(
            &RequestEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                request: BrokerRequest::UpcallResult {
                    status: 0,
                    stderr: String::new(),
                    usage: ChildUsage::default(),
                },
            },
            &[extra.as_fd()],
            server_limits().frame,
        )
        .await
        .unwrap();
    assert_eq!(
        wait_for_peer_close(streams.stdout).await,
        std::io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        terminal(&mut gateway).await.outcome,
        InvocationOutcome::Failed
    );
    broker.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn child_panic_terminal() {
    let broker = SpawnBroker::start("broker-child-panic", 4).await;
    let mut gateway = broker.invoke("invoke-child-panic", json!({})).await;
    let streams = receive_upcall(&mut gateway, "invoke-child-panic").await;
    {
        use std::io::Write as _;
        std::os::unix::net::UnixStream::from(streams.stdout)
            .write_all(b"partial")
            .unwrap();
    }
    answer_upcall(&mut gateway, 70, "child script panicked").await;
    let result = terminal(&mut gateway).await;
    assert_eq!(result.outcome, InvocationOutcome::Failed);
    assert_eq!(result.exit_status.map(std::num::NonZeroU8::get), Some(70));
    broker.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parent_trap_mid_upcall_still_ends_the_conversation() {
    let broker = SpawnBroker::start("broker-parent-trap", 4).await;
    let mut gateway = broker
        .invoke("invoke-parent-trap", json!({"trap": true}))
        .await;
    let streams = receive_upcall(&mut gateway, "invoke-parent-trap").await;
    {
        use std::io::Write as _;
        (&std::os::unix::net::UnixStream::from(streams.stdout.try_clone().unwrap()))
            .write_all(b"x")
            .unwrap();
    }
    assert_eq!(
        wait_for_peer_close(streams.stdout).await,
        std::io::ErrorKind::BrokenPipe
    );
    answer_upcall(&mut gateway, 0, "").await;
    assert_eq!(
        terminal(&mut gateway).await.outcome,
        InvocationOutcome::Failed
    );
    broker.stop().await;
}

#[tokio::test]
async fn shutdown_answers_every_session_already_in_the_backlog() {
    let directory = private_directory();
    let socket = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket);
    let peers = BTreeMap::from([(
        current_uid(),
        MappedPeer {
            context: context("caller"),
            attestor: Some(attestor_grant()),
        },
    )]);
    let limits = ServerLimits {
        max_connections: 16,
        ..server_limits()
    };
    let server = BrokerServer::new(broker("broker-backlog").await, peers, limits).unwrap();
    let request = RequestEnvelope::capabilities(Some(session()), None);
    let mut clients = Vec::new();
    for _ in 0..limits.max_connections {
        let mut client = DescriptorStream::new(UnixStream::connect(&socket).await.unwrap());
        client
            .write_frame(&request, &[], limits.frame)
            .await
            .unwrap();
        clients.push(client);
    }

    server
        .serve(listener, std::future::ready(()))
        .await
        .unwrap();

    for mut client in clients {
        let (response, _) = read_response(&mut client).await;
        assert!(
            matches!(response, BrokerResponse::Capabilities { .. }),
            "{response:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_outliving_the_shutdown_deadline_fails_the_drain_at_that_deadline() {
    let uid = current_uid();
    let directory = private_directory();
    let socket_path = directory.path().join("broker.sock");
    let listener = bind_fixture(&socket_path);
    let broker = broker("broker-shutdown-deadline").await;
    let mut identities = BTreeMap::new();
    identities.insert(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: None,
        },
    );
    let limits = ServerLimits {
        frame: FrameLimits {
            max_frame_bytes: 64 * 1024,
            io_timeout: Duration::from_secs(30),
        },
        max_connections: 4,
        shutdown_grace: Duration::from_millis(200),
        call_allowance: Duration::MAX,
    };
    let deadline = ShutdownDeadline::default();
    let server = BrokerServer::new(broker, identities, limits)
        .expect("server limits valid")
        .with_shutdown_deadline(deadline.clone());
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(server.serve(listener, shutdown_on(stopped)));
    let idle = UnixStream::connect(&socket_path).await.expect("connect");
    stop.send(()).expect("server is running");
    let result = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the drain is bounded")
        .expect("server task");
    assert!(matches!(result, Err(ServerError::ShutdownTimeout)));
    let fixed = deadline.get().expect("admission close fixed the deadline");
    assert!(tokio::time::Instant::now() >= fixed);
    drop(idle);
}

struct RunHarness {
    socket: std::path::PathBuf,
    client: BrokerClient,
    broker_principal: String,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), ServerError>>,
    _directory: tempfile::TempDir,
}

impl RunHarness {
    async fn start(principal: &str, broker_principal: &str) -> Self {
        Self::start_with(principal, broker_principal, POLICY).await
    }

    async fn start_with(principal: &str, broker_principal: &str, policies: &str) -> Self {
        let directory = private_directory();
        let broker = broker_with(broker_principal, policies).await;
        Self::serve(
            principal,
            broker_principal,
            broker,
            directory,
            server_limits(),
        )
    }

    fn serve(
        principal: &str,
        broker_principal: &str,
        broker: Arc<Broker>,
        directory: tempfile::TempDir,
        limits: ServerLimits,
    ) -> Self {
        let uid = current_uid();
        let socket = directory.path().join("run.sock");
        let listener = bind_fixture(&socket);
        let peers = BTreeMap::from([(
            uid,
            MappedPeer {
                context: context(principal),
                attestor: Some(attestor_grant()),
            },
        )]);
        let server = BrokerServer::new(broker, peers, limits).unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(server.serve(listener, shutdown_on(stopped)));
        Self {
            client: BrokerClient::new(&socket, uid, limits.frame).unwrap(),
            socket,
            broker_principal: broker_principal.to_owned(),
            stop,
            task,
            _directory: directory,
        }
    }
    fn audit_records(&self) -> Vec<Record> {
        audit_records(("authorized.by", &self.broker_principal))
    }

    async fn stop(self) {
        self.stop.send(()).unwrap();
        self.task.await.unwrap().unwrap();
    }
}

struct SingleRun {
    outcome: dekopon_broker_protocol::RunOutcome,
    output: Vec<u8>,
    audits: usize,
}

async fn single_run(
    id: &str,
    word: &str,
    argv: Vec<dekopon_broker_protocol::Arg>,
    mut assets: dekopon_broker_protocol::InvokeAssets,
) -> SingleRun {
    let harness = RunHarness::start("caller", id).await;
    let (stdout, mut reader) = UnixStream::pair().unwrap();
    assets.streams = Some(dekopon_broker_protocol::Streams {
        stdin: None,
        stdout: stdout.into_std().unwrap().into(),
    });
    let response = harness
        .client
        .run(
            Some(session()),
            dekopon_broker_protocol::RunRequest {
                invocation: id.parse().unwrap(),
                trace_parent: TRACE_PARENT.parse().unwrap(),
                word: word.to_owned(),
                argv,
            },
            assets,
            async |_| panic!("probe cannot upcall"),
        )
        .await
        .unwrap();
    let mut output = Vec::new();
    reader.read_to_end(&mut output).await.unwrap();
    let audits = harness.audit_records().len();
    harness.stop().await;
    SingleRun {
        outcome: response.outcome,
        output,
        audits,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_guest_parses_argv_with_references_as_text() {
    use dekopon_broker_protocol::{
        Arg, AssetEncoding, AssetIndex, AssetRow, InvokeAssets, RunOutcome,
    };
    let file = tempfile::NamedTempFile::new().unwrap();
    let assets = InvokeAssets {
        rows: vec![AssetRow {
            id: 7,
            content_type: "image/png".to_owned(),
            encoding: AssetEncoding::Identity,
            bytes: Some(0),
            origin: "chat".to_owned(),
            sent: false,
            derived: None,
        }],
        descriptors: vec![fs::File::open(file.path()).unwrap().into()],
        ..Default::default()
    };
    let SingleRun {
        outcome,
        output,
        audits,
    } = single_run(
        "run-argv-references",
        "probe",
        vec![
            Arg::Text("upper".to_owned()),
            Arg::Text("--text".to_owned()),
            Arg::Asset(AssetIndex::try_from(0).unwrap()),
        ],
        assets,
    )
    .await;
    let RunOutcome::Invoked {
        capability,
        input,
        secret_use,
        result,
        ..
    } = outcome
    else {
        panic!("invoked");
    };
    assert_eq!(capability.as_str(), "cli-probe.upper");
    assert_eq!(input["text"], "chat-asset:7");
    assert!(secret_use.is_none());
    assert_eq!(result.outcome, InvocationOutcome::Succeeded);
    assert_eq!(
        serde_json::from_slice::<Value>(&output).unwrap(),
        json!({"text":"CHAT-ASSET:7"})
    );
    assert_eq!(audits, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ungranted_proposal_answers_not_granted() {
    use dekopon_broker_protocol::{Arg, RunOutcome};
    let SingleRun {
        outcome,
        output,
        audits,
    } = single_run(
        "run-ungranted-proposal",
        "probe",
        vec![
            Arg::Text("count".to_owned()),
            Arg::Text("--text".to_owned()),
            Arg::Text("hello".to_owned()),
        ],
        Default::default(),
    )
    .await;
    assert_eq!(outcome, RunOutcome::Rendered {
        stdout: String::new(),
        stderr: "dekopon-shell: probe: cli-probe.count isn't granted in this chat. Granted here: cli-probe.upper. `probe --help` shows command syntax.\n".to_owned(),
        status: 127,
    });
    assert!(output.is_empty());
    assert_eq!(audits, 0);
}

fn aliased_fs_component() -> tempfile::NamedTempFile {
    use std::io::Write as _;

    let capability = |id: &str| {
        json!({
            "id": id,
            "description": "Alias fixture",
            "inputSchema": {"type": "object"}
        })
    };
    let manifest = json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1",
        "id": "fs",
        "description": "Alias fixture",
        "commandWords": ["fs"],
        "aliases": [{"name": "ll", "word": "fs", "args": ["ls", "-l"]}],
        "capabilities": [capability("fs.list"), capability("fs.read")]
    })
    .to_string();
    let proposed = json!({"outcome": "proposed", "capability": "fs.list", "input": {}}).to_string();
    let usage =
        json!({"outcome": "rendered", "stdout": "", "stderr": "usage\n", "status": 2}).to_string();
    let malformed = "{";
    let bytes = |data: &[u8]| {
        data.iter()
            .map(|byte| format!("\\{byte:02x}"))
            .collect::<String>()
    };
    let descriptor = |offset: u32, length: usize| {
        bytes(
            &[
                offset.to_le_bytes(),
                u32::try_from(length).unwrap().to_le_bytes(),
            ]
            .concat(),
        )
    };
    let wat = format!(
        r#"(component
            (core module $m
                (memory (export "memory") 1)
                (global $bump (mut i32) (i32.const 16384))
                (data (i32.const 0) "{manifest_at}")
                (data (i32.const 8) "{proposed_at}")
                (data (i32.const 16) "{usage_at}")
                (data (i32.const 24) "{malformed_at}")
                (data (i32.const 48) "ls-lxyz")
                (data (i32.const 1024) "{manifest}")
                (data (i32.const 4096) "{proposed}")
                (data (i32.const 5120) "{usage}")
                (data (i32.const 6144) "{malformed}")
                (func (export "realloc") (param i32 i32 i32 i32) (result i32) (local $at i32)
                    global.get $bump local.get 2 i32.add i32.const 1 i32.sub
                    i32.const 0 local.get 2 i32.sub i32.and
                    local.tee $at local.get 3 i32.add global.set $bump
                    local.get $at)
                (func $is (param $argv i32) (param $index i32) (param $want i32) (param $len i32) (result i32)
                    (local $entry i32) (local $at i32) (local $k i32)
                    local.get $argv local.get $index i32.const 8 i32.mul i32.add local.set $entry
                    local.get $entry i32.load offset=4 local.get $len i32.ne
                    if i32.const 0 return end
                    local.get $entry i32.load local.set $at
                    block $done
                        loop $next
                            local.get $k local.get $len i32.ge_u br_if $done
                            local.get $at local.get $k i32.add i32.load8_u
                            local.get $want local.get $k i32.add i32.load8_u
                            i32.ne if i32.const 0 return end
                            local.get $k i32.const 1 i32.add local.set $k
                            br $next
                        end
                    end
                    i32.const 1)
                (func (export "describe") (result i32) i32.const 0)
                (func (export "invoke") (param i32 i32 i32 i32) (result i32) i32.const 32)
                (func (export "command") (param $argv i32) (param $count i32) (param i32) (result i32)
                    local.get $count i32.const 3 i32.eq
                    if
                        local.get $argv i32.const 0 i32.const 48 i32.const 2 call $is
                        local.get $argv i32.const 1 i32.const 50 i32.const 2 call $is
                        i32.and
                        if
                            local.get $argv i32.const 2 i32.const 52 i32.const 1 call $is
                            if i32.const 8 return end
                            local.get $argv i32.const 2 i32.const 53 i32.const 1 call $is
                            if i32.const 24 return end
                            local.get $argv i32.const 2 i32.const 54 i32.const 1 call $is
                            if unreachable end
                        end
                    end
                    i32.const 16)
            )
            (core instance $i (instantiate $m))
            (func (export "describe") (result string)
                (canon lift (core func $i "describe") (memory (core memory $i "memory"))))
            (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
                (canon lift (core func $i "invoke") (memory (core memory $i "memory"))
                    (realloc (core func $i "realloc"))))
            (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
                (canon lift (core func $i "command") (memory (core memory $i "memory"))
                    (realloc (core func $i "realloc"))))
        )"#,
        manifest_at = descriptor(1024, manifest.len()),
        proposed_at = descriptor(4096, proposed.len()),
        usage_at = descriptor(5120, usage.len()),
        malformed_at = descriptor(6144, malformed.len()),
        manifest = bytes(manifest.as_bytes()),
        proposed = bytes(proposed.as_bytes()),
        usage = bytes(usage.as_bytes()),
        malformed = bytes(malformed.as_bytes()),
    );
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(&wat::parse_str(wat).unwrap()).unwrap();
    file
}

fn chat_session() -> Attestation {
    Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject()).expect("one-form subject"),
        agent("chat-agent"),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "example-slack".parse().unwrap(),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::Thread,
                container: Some("t0123abc".to_owned()),
                id: "c0123abc".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            trigger: Trigger::Message,
            delivery: None,
        },
    )
}

async fn fs_harness(
    directory: tempfile::TempDir,
    storage: Option<dekopon_storage_host::StorageHost>,
    limits: ServerLimits,
) -> RunHarness {
    install_capture();
    dekopon_broker_host::enable_test_component_memoization();
    let component = aliased_fs_component();
    let registry = BrokerProviderRegistry::load_with_storage(
        [
            component.path(),
            &provider_fixture("cli-probe-provider.wasm"),
        ],
        BrokerHostLimits::default(),
        storage,
    )
    .await
    .expect("the aliased provider loads");
    let capability = |id: &str| id.parse::<CapabilityId>().unwrap();
    let provider = "fs".parse::<ProviderId>().unwrap();
    let world = PolicyWorld::new(
        ["dekopon-gatewayd", "cpetersen"].map(|name| name.parse::<PrincipalId>().unwrap()),
        [
            ("fs.list", "fs"),
            ("fs.read", "fs"),
            ("cli-probe.upper", "cli-probe"),
        ]
        .map(|(id, provider)| (capability(id), provider.parse().unwrap())),
    )
    .unwrap();
    let policy = r#"
@id("chat-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent")
when { context.via == "dekopon-gatewayd" };

@id("chat-agent-read")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"fs.read",
       resource == Dekopon::Provider::"fs")
when { context.via == "dekopon-gatewayd" };

@id("probe-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"probe-agent")
when { context.via == "dekopon-gatewayd" };

@id("probe-agent-upper")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"cli-probe.upper",
       resource == Dekopon::Provider::"cli-probe")
when { context.via == "dekopon-gatewayd" && context.agent == "probe-agent" };
"#;
    let mut set = ConstraintSet {
        provider: provider.clone(),
        ..probe_constraint_set()
    };
    if registry.storage_host().is_some() {
        use dekopon_capability::{
            StorageAccess, StorageConstraints, StorageInterface, StorageScope,
        };
        set.constraints.storage = Some(StorageConstraints {
            isolation: Default::default(),
            interface: StorageInterface::Workspace,
            access: StorageAccess::ReadOnly,
            scope: StorageScope::SharedConversation,
            retention: Default::default(),
            namespace: None,
        });
    }
    let broker = Broker::new(
        registry,
        "broker-aliased".parse().unwrap(),
        PolicyEngine::new(policy, &world).unwrap(),
        ConstraintCatalog::new([
            (capability("fs.list"), set.clone()),
            (capability("fs.read"), set),
            (capability("cli-probe.upper"), probe_constraint_set()),
        ])
        .unwrap(),
        identities(),
        BrokerLimits::default(),
    )
    .unwrap();
    RunHarness::serve(
        "dekopon-gatewayd",
        "broker-aliased",
        Arc::new(broker),
        directory,
        limits,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tool_list_too_long_to_send_is_named_and_the_next_session_opens() {
    let directory = private_directory();
    let storage = dekopon_storage_host::StorageHost::open(
        directory.path().canonicalize().unwrap().join("storage"),
        dekopon_storage_host::StorageLimits::default(),
    )
    .unwrap();
    let mut limits = server_limits();
    limits.frame.max_frame_bytes = 1024;
    let harness = fs_harness(directory, Some(storage), limits).await;
    let short = chat_session();
    let long = Attestation {
        agent: agent("probe-agent"),
        ..short.clone()
    };

    let refused = harness.client.open_session(Some(long), None).await;
    let Err(ClientError::Remote { code, message }) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(code, ERROR_TOOL_LIST_TOO_LONG);
    assert!(message.contains("tool list is too long"), "{message}");
    assert!(message.contains("serverLimits.maxFrameBytes"), "{message}");

    let (surface, lease) = harness
        .client
        .open_session(Some(short), None)
        .await
        .unwrap();
    assert_eq!(surface.command_words, ["fs", "ll"]);
    assert!(lease.is_some());
    harness.stop().await;
    let logged = CAPTURE.get().unwrap().events_where(
        "dekopon_brokerd",
        &[
            ("message", "broker.connection.failed"),
            ("error.type", ERROR_TOOL_LIST_TOO_LONG),
        ],
    );
    assert_eq!(logged.len(), 1, "{logged:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_moved_group_carries_only_thread_files_present_at_the_move() {
    use dekopon_storage_host::{AttestedConversation, PoolIdentity, PoolIsolation, StorageHost};
    use std::{io::Write as _, time::UNIX_EPOCH};

    let directory = private_directory();
    let root = directory.path().canonicalize().unwrap().join("storage");
    let storage = StorageHost::open(&root, Default::default()).unwrap();
    let mut claim = chat_session();
    let scope = claim.scope.as_mut().unwrap();
    scope.conversation.kind = ConversationKind::GroupDirectMessage;
    scope.conversation.id = "g0destination".into();
    let thread = scope.conversation.thread.clone().unwrap();
    let from = "g0source";
    let identity = PoolIdentity::new(
        claim.agent.as_str(),
        dekopon_capability::ConversationLevel::Thread,
        PoolIsolation::Shared,
        &AttestedConversation {
            transport_kind: scope.kind.to_string(),
            transport: scope.transport.to_string(),
            channel: from.into(),
            thread: Some(thread.clone()),
        },
    );
    let spools = |group: &str| {
        root.join("workspace/pools")
            .join(claim.agent.as_str())
            .join("thread/shared")
            .join(scope.kind.to_string())
            .join(scope.transport.as_str())
            .join(group)
            .join(&thread)
            .join("tree/spool")
    };
    let source = spools(from);
    let destination = spools(&scope.conversation.id);
    let mut output = tempfile::tempfile().unwrap();
    output.write_all(b"first").unwrap();
    storage
        .spool_output(&identity, "first", &output, 5)
        .unwrap();
    let modified = source.join("first").metadata().unwrap().modified().unwrap();
    let moved_at =
        u64::try_from(modified.duration_since(UNIX_EPOCH).unwrap().as_micros()).unwrap() + 1;
    storage
        .spool_output(&identity, "second", &output, 5)
        .unwrap();
    fs::File::open(source.join("second"))
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_micros(moved_at) + Duration::from_secs(1))
        .unwrap();

    let harness = fs_harness(directory, Some(storage), server_limits()).await;
    harness
        .client
        .carry_workspace(
            claim,
            TRACE_PARENT.parse().unwrap(),
            from.into(),
            moved_at,
            vec![thread],
        )
        .await
        .unwrap();
    assert_eq!(fs::read(destination.join("first")).unwrap(), b"first");
    assert!(!destination.join("second").try_exists().unwrap());
    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn spool_spans_distinguish_writes_from_refusals_and_absent_storage() {
    use dekopon_broker_protocol::{ERROR_STORAGE_ABSENT, SpoolOperation};
    use std::{io::Write as _, os::fd::AsFd as _};

    let directory = private_directory();
    let root = directory.path().canonicalize().unwrap().join("storage");
    let storage = dekopon_storage_host::StorageHost::open(&root, Default::default()).unwrap();
    let harness = fs_harness(directory, Some(storage), server_limits()).await;
    let mut source = tempfile::tempfile().unwrap();
    source.write_all(&vec![b'x'; 100 * 1024]).unwrap();
    let spool = async |client: &BrokerClient, claim| {
        client
            .spool_output(
                claim,
                TRACE_PARENT.parse().unwrap(),
                "result".into(),
                source.as_fd(),
                100 * 1024,
            )
            .await
    };
    assert!(matches!(
        spool(&harness.client, session()).await,
        Err(ClientError::Remote { code, .. }) if code == ERROR_UNAUTHENTICATED
    ));
    assert!(!root.join("workspace/pools").exists());
    assert_eq!(
        spool(&harness.client, chat_session()).await.unwrap(),
        "spool/result"
    );
    let list = SpoolOperation::List {
        before: std::time::SystemTime::now() + Duration::from_secs(1),
        after: None,
    };
    let entries = harness.client.manage_spools(list.clone()).await.unwrap();
    let [entry] = entries.as_slice() else {
        panic!("expected one spool, got {entries:?}");
    };
    assert_eq!(entry.id, "result");
    assert_eq!(entry.bytes, 100 * 1024);
    harness
        .client
        .manage_spools(SpoolOperation::Remove {
            id: entry.id.clone(),
        })
        .await
        .unwrap();
    assert!(harness.client.manage_spools(list).await.unwrap().is_empty());
    harness.stop().await;

    let absent = RunHarness::start("caller", "broker-no-storage").await;
    assert!(matches!(
        spool(&absent.client, chat_session()).await,
        Err(ClientError::Remote { code, .. }) if code == ERROR_STORAGE_ABSENT
    ));
    absent.stop().await;
    let records = CAPTURE.get().unwrap().records();
    let outcomes = records
        .iter()
        .filter_map(|record| match record {
            Record::Span {
                name: "broker.workspace.spool",
                fields,
                ..
            } => fields.get("outcome"),
            Record::Span { .. } | Record::Event { .. } => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        outcomes,
        [ERROR_UNAUTHENTICATED, "written", ERROR_STORAGE_ABSENT]
    );
}

#[tokio::test]
async fn a_running_chat_hears_when_a_reload_revokes_its_prompt_permit() {
    use dekopon_broker_protocol::{GenerationOutcome, SessionRefusal};

    let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
    let directory = private_directory();
    let root = directory.path();
    let config = root.join("broker.json");
    let socket = root.join("broker.sock");
    let policies = root.join("policies.cedar");
    aliased_fs_component()
        .persist(root.join("fs.wasm"))
        .unwrap();
    let document = json!({
        "apiVersion": CONFIG_API_VERSION,
        "socketPath": socket,
        "policiesPath": policies,
        "providers": ["fs.wasm"],
        "identities": [{
            "uid": current_uid(),
            "principal": "dekopon-gatewayd",
            "actor": {"type": "service", "principal": "dekopon-gatewayd"},
            "attestor": {}
        }],
        "principals": {"alice": {"subjects": [SLACK_SUBJECT]}},
        "capabilities": {"fs": {
            "constraints": {"timeoutMs": 5_000},
            "capabilities": {"fs.list": {}, "fs.read": {}}
        }}
    });
    write_owner_only(&config, &serde_json::to_vec(&document).unwrap());
    let files = r#"@id("list") permit(principal, action == Dekopon::Action::"fs.list", resource);
        @id("read") permit(principal, action == Dekopon::Action::"fs.read", resource);"#;
    let permitted = format!(
        r#"{files}
        @id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);"#
    );
    write_owner_only(&policies, permitted.as_bytes());
    let (stop, stopped) = oneshot::channel::<()>();
    let mut service = tokio::spawn(run(
        config,
        shutdown_on(stopped),
        ShutdownDeadline::default(),
    ));
    wait_for_socket(&socket, &mut service).await;
    let client = BrokerClient::new(socket, current_uid(), FrameLimits::default()).unwrap();
    let claim = chat_session();
    let leg = Arc::new(
        BrokerLeg::connect(client.clone(), Some(claim.clone()))
            .await
            .unwrap(),
    );
    assert_eq!(leg.command_words(), ["fs", "ll"]);
    let shell = async |script: &'static str| {
        let leg = Arc::clone(&leg);
        tokio::task::spawn_blocking(move || {
            let threads = dekopon_test_support::shell_threads();
            let tree = TreeContext::new(Limits::default(), CallBudget::new(1), threads.clone());
            Interpreter::new(Limits::default(), threads).run_child(script, None, &leg, &tree)
        })
        .await
        .unwrap()
    };
    let reload = async |policy: &str| {
        let old = client.observe_generation().await.unwrap().digest;
        let staged = root.join("next.cedar");
        write_owner_only(&staged, policy.as_bytes());
        fs::rename(staged, &policies).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let next = client.observe_generation().await.unwrap();
                assert_eq!(next.outcome, GenerationOutcome::Active);
                if next.digest != old {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the broker applies the policy edit");
    };

    assert_eq!(shell("fs ls -l x").await.exit_code, ExitCode::SUCCESS);
    spans.assert_outcome("provider.invoke", "succeeded");
    reload(files).await;
    assert!(matches!(
        client.session_surface(Some(claim)).await,
        Err(ClientError::SessionRefused(SessionRefusal::AgentDenied { principal }))
            if principal.as_str() == "alice"
    ));
    let refusal = "This chat can no longer use this agent. Nothing ran. A different command won't help. Ask the operator to check access.";
    let message = format!("{refusal}\n");
    let append = format!(
        "`>> notes.md` did not run: {refusal}; a name that isn't in the workspace starts empty\n"
    );
    for (script, expected) in [
        ("fs ls -l x", &message),
        ("ll x", &message),
        ("invented", &message),
        ("fs --help", &message),
        ("echo a b | xargs -n1 ll", &message),
        ("echo new >> notes.md && cat notes.md", &append),
    ] {
        spans.clear();
        let result = shell(script).await;
        assert_eq!(result.exit_code, ExitCode::NOT_FOUND, "{script}");
        assert!(result.output.is_empty(), "{script}: {result:?}");
        assert_eq!(&result.stderr, expected, "{script}");
        assert!(spans.find("provider.invoke", &[]).is_none());
        for name in ["broker.command_run", "broker.invocation"] {
            assert_eq!(spans.statuses(name).len(), 1, "{script}: {name}");
            spans.assert_outcome(name, "refused_by_policy");
        }
    }
    reload(&permitted).await;
    assert_eq!(shell("fs ls -l x").await.exit_code, ExitCode::SUCCESS);
    spans.assert_outcome("provider.invoke", "succeeded");
    stop.send(()).unwrap();
    service.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alias_is_refused_traced_and_reported_as_the_command_it_runs() {
    use dekopon_broker_protocol::{Arg, RunOutcome};

    let harness = fs_harness(private_directory(), None, server_limits()).await;
    let mut outcomes = Vec::new();
    for (id, word, argv) in [
        ("alias-denied", "ll", &["x"][..]),
        ("full-denied", "fs", &["ls", "-l", "x"][..]),
        ("alias-malformed", "ll", &["y"][..]),
        ("alias-crashed", "ll", &["z"][..]),
        ("alias-unknown", "lx", &["x"][..]),
    ] {
        let (stdout, mut reader) = UnixStream::pair().unwrap();
        let response = harness
            .client
            .run(
                Some(session()),
                dekopon_broker_protocol::RunRequest {
                    invocation: id.parse().unwrap(),
                    trace_parent: TRACE_PARENT.parse().unwrap(),
                    word: word.to_owned(),
                    argv: argv
                        .iter()
                        .map(|argument| Arg::Text((*argument).to_owned()))
                        .collect(),
                },
                dekopon_broker_protocol::InvokeAssets {
                    streams: Some(dekopon_broker_protocol::Streams {
                        stdin: None,
                        stdout: stdout.into_std().unwrap().into(),
                    }),
                    ..Default::default()
                },
                async |_| panic!("the fixture cannot upcall"),
            )
            .await
            .unwrap();
        let mut output = Vec::new();
        reader.read_to_end(&mut output).await.unwrap();
        assert!(output.is_empty(), "{id}: {output:?}");
        outcomes.push(response.outcome);
    }
    harness.stop().await;

    assert_eq!(
        outcomes[0],
        RunOutcome::Rendered {
            stdout: String::new(),
            stderr: "dekopon-shell: fs: fs.list isn't granted in this chat. Granted here: fs.read. `fs --help` shows command syntax.\n".to_owned(),
            status: 127,
        },
        "the alias is refused as `fs ls -l x`, which needs fs.list"
    );
    assert_eq!(outcomes[1], outcomes[0]);
    for outcome in &outcomes[2..4] {
        assert_eq!(
            *outcome,
            RunOutcome::Refused {
                error: dekopon_broker_protocol::ComponentFailure {
                    code: "command-failed".to_owned(),
                    message: "command word could not be run".to_owned(),
                },
            }
        );
    }
    assert!(
        matches!(outcomes[4], RunOutcome::NotFound),
        "{:?}",
        outcomes[4]
    );

    let capture = CAPTURE.get().unwrap();
    let mut words = capture
        .records()
        .into_iter()
        .filter_map(|record| match record {
            Record::Span {
                name: "broker.command_run",
                fields,
                ..
            } => fields.get("word").map(str::to_owned),
            Record::Span { .. } | Record::Event { .. } => None,
        })
        .filter(|word| ["fs", "ll", "lx"].contains(&word.as_str()))
        .collect::<Vec<_>>();
    words.sort();
    assert_eq!(
        words,
        ["fs", "fs", "fs", "fs", "lx"],
        "{}",
        capture.spans_text()
    );
    let failed = |word: &str| {
        capture
            .events_where(
                "dekopon_brokerd::audit",
                &[
                    ("audit.event", "command.resolve.failed"),
                    ("command.word", word),
                ],
            )
            .len()
    };
    assert_eq!(
        [failed("fs"), failed("ll"), failed("lx")],
        [2, 0, 1],
        "{}",
        capture.events_text()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_word_without_memory_says_so_and_works_once_memory_is_free() {
    use dekopon_broker_protocol::{Arg, RunOutcome};

    const MEMORY_BYTES: usize = 24 * 65_536;
    install_capture();
    dekopon_broker_host::enable_test_component_memoization();
    let registry = BrokerProviderRegistry::load_with_options(
        [provider_fixture("cli-probe-provider.wasm")],
        BrokerHostLimits {
            max_memory_bytes: MEMORY_BYTES,
            ..BrokerHostLimits::default()
        },
        None,
        &BrokerHostOptions {
            max_total_memory_bytes: Some(MEMORY_BYTES),
            ..BrokerHostOptions::default()
        },
    )
    .await
    .unwrap();
    let broker = Broker::new(
        registry,
        "broker-out-of-memory".parse().unwrap(),
        probe_engine(POLICY, ["caller", "cpetersen"]),
        probe_catalog(),
        identities(),
        BrokerLimits::default(),
    )
    .unwrap();
    let harness = RunHarness::serve(
        "caller",
        "broker-out-of-memory",
        Arc::new(broker),
        private_directory(),
        server_limits(),
    );
    let run = async |id: &str, argv: &[&str], stdin: Option<std::os::fd::OwnedFd>| {
        let (stdout, mut reader) = UnixStream::pair().unwrap();
        let mut output = Vec::new();
        let (response, read) = tokio::join!(
            harness.client.run(
                Some(session()),
                dekopon_broker_protocol::RunRequest {
                    invocation: id.parse().unwrap(),
                    trace_parent: TRACE_PARENT.parse().unwrap(),
                    word: "probe".to_owned(),
                    argv: argv
                        .iter()
                        .map(|argument| Arg::Text((*argument).to_owned()))
                        .collect(),
                },
                dekopon_broker_protocol::InvokeAssets {
                    streams: Some(dekopon_broker_protocol::Streams {
                        stdin,
                        stdout: stdout.into_std().unwrap().into(),
                    }),
                    ..Default::default()
                },
                async |_| panic!("probe cannot upcall"),
            ),
            reader.read_to_end(&mut output),
        );
        read.unwrap();
        (response.unwrap().outcome, output)
    };
    let succeeded = |outcome: &RunOutcome| {
        matches!(outcome, RunOutcome::Invoked { result, .. }
            if result.outcome == InvocationOutcome::Succeeded)
    };

    let (stdin, mut feeder) = UnixStream::pair().unwrap();
    rustix::net::sockopt::set_socket_send_buffer_size(&feeder, 4096).unwrap();
    let ((held, _), refused) = tokio::join!(
        run(
            "memory-held",
            &["upper", "-"],
            Some(stdin.into_std().unwrap().into())
        ),
        async {
            // More than the socket holds, so the write ends only once the probe runs and reads it.
            feeder.write_all(&[b'x'; 12 * 1024]).await.unwrap();
            let refused = run("memory-refused", &["upper", "--text", "hi"], None).await;
            drop(feeder);
            refused
        }
    );
    assert_eq!(
        refused,
        (
            RunOutcome::Refused {
                error: dekopon_broker_protocol::ComponentFailure {
                    code: "host-memory-budget".to_owned(),
                    message: "host-memory-budget: The broker is out of memory right now. Nothing ran. Try again in a moment.".to_owned(),
                },
            },
            Vec::new(),
        )
    );
    assert!(succeeded(&held), "{held:?}");

    let (outcome, output) = run("memory-free", &["upper", "--text", "hi"], None).await;
    assert!(succeeded(&outcome), "{outcome:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&output).unwrap(),
        json!({"text": "HI"})
    );
    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_word_answers_not_found() {
    use dekopon_broker_protocol::RunOutcome;
    let SingleRun {
        outcome,
        output,
        audits,
    } = single_run("run-unknown-word", "memory", Vec::new(), Default::default()).await;
    assert!(matches!(outcome, RunOutcome::NotFound));
    assert!(output.is_empty());
    assert_eq!(audits, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invoke_over_the_row_bound_is_refused() {
    use dekopon_broker_protocol::{AssetEncoding, AssetRow, MAX_ASSET_DESCRIPTORS, ProtocolError};
    let harness = RunHarness::start("caller", "broker-row-bound").await;
    let (mut assets, output) = stdio(None);
    assets.rows = (1..=u64::try_from(MAX_ASSET_DESCRIPTORS + 1).unwrap())
        .map(|id| AssetRow {
            id,
            content_type: "image/png".to_owned(),
            encoding: AssetEncoding::Identity,
            bytes: None,
            origin: "chat".to_owned(),
            sent: false,
            derived: None,
        })
        .collect();
    assert!(assets.descriptors.is_empty());
    let invocation = request("whole-table");
    let raw = RequestEnvelope::invoke(
        Some(session().bound_to(invocation.id.clone())),
        invocation,
        assets.rows.clone(),
        0,
        None,
    );
    let error = harness
        .client
        .invoke(
            Some(session()),
            request("whole-table"),
            assets,
            async |_| panic!("probe cannot upcall"),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        ClientError::Protocol {
            source: ProtocolError::TooManyAssetRows,
            ..
        }
    ));
    assert!(output.join().unwrap().is_empty());
    let limits = server_limits().frame;
    let mut stream = DescriptorStream::new(UnixStream::connect(&harness.socket).await.unwrap());
    stream.write_frame(&raw, &[], limits).await.unwrap();
    let (response, descriptors) = stream.read_frame::<ResponseEnvelope>(limits).await.unwrap();
    assert!(descriptors.is_empty());
    assert_eq!(
        response,
        ResponseEnvelope::error(ERROR_INVALID_REQUEST, "request frame is invalid")
    );
    assert!(harness.audit_records().is_empty());
    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_console_scope_refusal_answers_before_the_guest_parses() {
    use dekopon_broker_protocol::{Arg, RunOutcome, RunRequest};
    let harness = RunHarness::start("dekopon-console", "broker-console-scope-refusal").await;
    let claim = chat_session();
    let (assets, output) = stdio(None);
    let response = harness
        .client
        .run(
            Some(claim),
            RunRequest {
                invocation: "console-run".parse().unwrap(),
                trace_parent: TRACE_PARENT.parse().unwrap(),
                word: "probe".to_owned(),
                argv: vec![Arg::Text("--not-valid-in-the-guest".to_owned())],
            },
            assets,
            async |_| panic!("must not invoke"),
        )
        .await
        .unwrap();
    let RunOutcome::Rendered {
        stdout,
        stderr,
        status,
    } = response.outcome
    else {
        panic!("console refusal is rendered");
    };
    assert_eq!(status, 2);
    assert!(stdout.is_empty());
    assert_eq!(
        stderr,
        format!("{}\n", dekopon_broker::CONSOLE_REAL_SCOPE_REFUSAL)
    );
    assert!(output.join().unwrap().is_empty());
    assert!(harness.audit_records().is_empty());
    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_word_with_nothing_granted_is_refused_and_refunded() {
    struct Ungranted(BrokerLeg);
    impl CapabilityInvoker for Ungranted {
        fn granted(&self) -> Vec<String> {
            self.0.granted()
        }
        fn command_words(&self) -> Vec<String> {
            vec!["probe".to_owned()]
        }
        fn run(
            &self,
            call: dekopon_shell::RunCall,
            streams: Streams,
            tree: &TreeContext,
        ) -> dekopon_shell::RunResult {
            self.0.run(call, streams, tree)
        }
        fn invoke(&self, _: CommandProposal, _: Streams, _: &TreeContext) -> CapabilityCallResult {
            panic!("Run owns dispatch")
        }
    }
    let harness = RunHarness::start_with(
        "caller",
        "broker-ungranted-word",
        r#"
@id("chat-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent")
when { context.via == "caller" };
"#,
    )
    .await;
    let invoker = Ungranted(
        BrokerLeg::connect(harness.client.clone(), Some(session()))
            .await
            .unwrap(),
    );
    let calls = CallBudget::new(1);
    let tree = TreeContext::new(
        Limits::default(),
        calls.clone(),
        dekopon_test_support::shell_threads(),
    );
    let outcome =
        tokio::task::spawn_blocking(move || {
            Interpreter::new(Limits::default(), dekopon_test_support::shell_threads())
                .run_with_tree("probe --not-valid-in-the-guest", &invoker, &tree)
        })
        .await
        .unwrap();
    assert_eq!(outcome.exit_code, ExitCode::NOT_FOUND);
    assert_eq!(
        outcome.output,
        "dekopon-shell: probe: nothing in probe is granted in this chat. `cap --list` shows what is."
    );
    assert_eq!(calls.used(), 0);
    assert!(harness.audit_records().is_empty());
    harness.stop().await;
}

fn published(root: &Path) -> Vec<std::path::PathBuf> {
    use workspace_component::{PATH, SECOND_PATH};
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if matches!(
                path.file_name().and_then(|name| name.to_str()),
                Some(PATH | SECOND_PATH)
            ) {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

async fn seed_workspace_write(client: &BrokerClient, claim: &Attestation) {
    let seeded = client
        .invoke(
            Some(claim.clone()),
            InvocationRequest {
                capability: workspace_component::CAPABILITY.parse().unwrap(),
                input: json!({"text": "old"}),
                ..request("seed-workspace")
            },
            Default::default(),
            async |_| panic!("workspace writer does not upcall"),
        )
        .await
        .unwrap();
    assert_eq!(seeded.result.outcome, InvocationOutcome::Succeeded);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workspace_write_ending_a_pipeline_lands_when_an_earlier_command_fails() {
    use workspace_component::Writes;
    dekopon_broker_host::enable_test_component_memoization();
    for (writes, files) in [
        (Writes::Staged, 1),
        (Writes::Queue(workspace_component::BATCH_INVOKE), 2),
    ] {
        check_pipeline_commit(writes, files).await;
    }
}

struct WorkspaceServer {
    root: PathBuf,
    claim: Attestation,
    client: BrokerClient,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), ServerError>>,
    _directory: tempfile::TempDir,
}

fn spawn_script(
    leg: &Arc<BrokerLeg>,
    script: &'static str,
) -> tokio::task::JoinHandle<dekopon_shell::ScriptOutcome> {
    let leg = Arc::clone(leg);
    tokio::task::spawn_blocking(move || {
        Interpreter::new(Limits::default(), dekopon_test_support::shell_threads()).run(script, &leg)
    })
}

async fn serve_workspace(
    writes: workspace_component::Writes,
    interface: dekopon_capability::StorageInterface,
) -> WorkspaceServer {
    use dekopon_capability::{StorageAccess, StorageConstraints, StorageIsolation, StorageScope};
    use workspace_component::{CAPABILITY, PROVIDER};
    let uid = current_uid();
    let directory = private_directory();
    let socket = directory.path().join("workspace.sock");
    let listener = bind_fixture(&socket);
    let component = directory.path().join("ws-probe.wasm");
    fs::write(
        &component,
        wat::parse_str(workspace_component::wat(writes)).unwrap(),
    )
    .unwrap();
    let root = directory.path().canonicalize().unwrap().join("storage");
    let registry = BrokerProviderRegistry::load_with_storage(
        [&component],
        BrokerHostLimits::default(),
        Some(
            dekopon_storage_host::StorageHost::open(
                &root,
                dekopon_storage_host::StorageLimits::default(),
            )
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    let set = ConstraintSet {
        egress_profile: None,
        provider: PROVIDER.parse().unwrap(),
        constraints: ExecutionConstraints {
            storage: Some(StorageConstraints {
                isolation: StorageIsolation::Shared,
                interface,
                access: StorageAccess::ReadWrite,
                scope: StorageScope::SharedConversation,
                namespace: None,
                retention: Default::default(),
            }),
            ..ExecutionConstraints::default()
        },
    };
    let world = PolicyWorld::new(
        ["caller", "cpetersen"]
            .into_iter()
            .map(|name| name.parse().unwrap()),
        [(CAPABILITY.parse().unwrap(), PROVIDER.parse().unwrap())],
    )
    .unwrap();
    let policy = format!(
        r#"
@id("chat-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent")
when {{ context.via == "caller" }};

@id("chat-agent-put")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"{CAPABILITY}",
       resource == Dekopon::Provider::"{PROVIDER}")
when {{ context.via == "caller" && context.agent == "chat-agent" }};
"#
    );
    install_capture();
    let broker = Broker::new(
        registry,
        "broker-workspace-commit".parse().unwrap(),
        PolicyEngine::new(&policy, &world).unwrap(),
        ConstraintCatalog::new([(CAPABILITY.parse().unwrap(), set)]).unwrap(),
        identities(),
        BrokerLimits::default(),
    )
    .unwrap();
    let peers = BTreeMap::from([(
        uid,
        MappedPeer {
            context: context("caller"),
            attestor: Some(attestor_grant()),
        },
    )]);
    let limits = server_limits();
    let server = BrokerServer::new(Arc::new(broker), peers, limits).unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(server.serve(listener, shutdown_on(stopped)));
    let claim = Attestation::for_chat(
        dekopon_core::AttestedSubject::one(subject()).unwrap(),
        agent("chat-agent"),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "scientist-slack".parse().unwrap(),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::Thread,
                container: Some("t0123abc".to_owned()),
                id: "c0123abc".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            trigger: Trigger::Message,
            delivery: None,
        },
    );
    WorkspaceServer {
        root,
        client: BrokerClient::new(&socket, uid, limits.frame).unwrap(),
        claim,
        stop,
        task,
        _directory: directory,
    }
}

async fn check_pipeline_commit(writes: workspace_component::Writes, files: usize) {
    let WorkspaceServer {
        root,
        claim,
        client,
        stop,
        task,
        _directory,
    } = serve_workspace(writes, dekopon_capability::StorageInterface::Workspace).await;
    seed_workspace_write(&client, &claim).await;
    let paths = published(&root);
    assert_eq!(paths.len(), files);
    let assert_contents = |expected: &[u8]| {
        for path in &paths {
            assert_eq!(fs::read(path).unwrap(), expected);
        }
    };
    assert_contents(br#"{"text":"old"}"#);
    let leg = Arc::new(
        BrokerLeg::connect(client.clone(), Some(claim.clone()))
            .await
            .unwrap(),
    );
    let prompt = leg.system_instructions(None).unwrap();
    assert!(prompt.contains("including unpushed changes"));
    let run = |script| spawn_script(&leg, script);

    let failed =
        run("set -o pipefail; : | { echo first; exit 7; } | put; echo ${PIPESTATUS[@]} $?")
            .await
            .unwrap();
    assert_eq!(failed.output, "0 7 0 7");
    assert_eq!(published(&root), paths);
    assert_contents(br#"{"text":"new"}"#);

    seed_workspace_write(&client, &claim).await;
    assert_contents(br#"{"text":"old"}"#);

    let limited = run("recurse() { recurse; }; { echo first; recurse; } | put")
        .await
        .unwrap();
    assert_eq!(limited.exit_code, ExitCode::SYNTAX, "{}", limited.output);
    assert_eq!(published(&root), paths);
    assert_contents(br#"{"text":"new"}"#);

    seed_workspace_write(&client, &claim).await;
    assert_contents(br#"{"text":"old"}"#);

    let succeeded = run("echo first | put; echo ${PIPESTATUS[@]}")
        .await
        .unwrap();
    assert_eq!(succeeded.output, "0 0");
    assert_eq!(published(&root), paths);
    assert_contents(br#"{"text":"new"}"#);

    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_whose_storage_will_not_open_says_nothing_ran() {
    dekopon_broker_host::enable_test_component_memoization();
    let served = serve_workspace(
        workspace_component::Writes::Staged,
        dekopon_capability::StorageInterface::Workspace,
    )
    .await;
    let leg = Arc::new(
        BrokerLeg::connect(served.client, Some(served.claim))
            .await
            .unwrap(),
    );
    let pools = served.root.join("workspace");
    fs::rename(&pools, served.root.join("moved")).unwrap();
    fs::write(&pools, b"not a directory").unwrap();

    let refused = spawn_script(&leg, "echo first | put").await.unwrap();
    assert_eq!(
        refused.output,
        "put: failed: nothing ran: the broker couldn't open this chat's storage (storage-io). Tell the operator if it happens again."
    );
    assert_eq!(refused.exit_code, ExitCode::FAILURE);
    assert!(published(&served.root).is_empty());

    served.stop.send(()).unwrap();
    served.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_command_that_finds_damaged_storage_says_to_run_it_again() {
    dekopon_broker_host::enable_test_component_memoization();
    let served = serve_workspace(
        workspace_component::Writes::Staged,
        dekopon_capability::StorageInterface::DurableFiles,
    )
    .await;
    let leg = Arc::new(
        BrokerLeg::connect(served.client, Some(served.claim))
            .await
            .unwrap(),
    );
    let opened = spawn_script(&leg, "put").await.unwrap();
    assert!(!opened.output.contains("nothing ran"), "{}", opened.output);
    let only_directory = |parent: &Path| {
        fs::read_dir(parent)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.is_dir())
            .unwrap()
    };
    let namespace = only_directory(&served.root.join("namespaces"));
    let stray = only_directory(&namespace).join("data").join("stray");
    fs::write(&stray, b"stray").unwrap();
    fs::set_permissions(&stray, fs::Permissions::from_mode(0o600)).unwrap();

    let reset = spawn_script(&leg, "put").await.unwrap();
    assert_eq!(
        reset.output,
        "put: failed: nothing ran: the storage was damaged and has been reset. Run it again."
    );
    assert_eq!(reset.exit_code, ExitCode::FAILURE);
    let retried = spawn_script(&leg, "put").await.unwrap();
    assert_eq!(retried.output, opened.output);

    served.stop.send(()).unwrap();
    served.task.await.unwrap().unwrap();
}
