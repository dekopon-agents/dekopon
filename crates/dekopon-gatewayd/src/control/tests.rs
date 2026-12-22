use std::{
    collections::BTreeMap,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
};

use async_trait::async_trait;
use dekopon_broker::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerLimits, CapabilityRoute,
    ConstraintCatalog, ConstraintSet, IdentityDirectory, InvocationRequest, PolicyEngine,
    PolicyWorld, SecretCatalog, SecretMaterial, SecretResolutionError, SecretResolver,
    SecretUseBinding,
};
use dekopon_broker_host::{
    BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry, Streams, asset::AssetInputs,
};
use dekopon_broker_protocol::{
    ChatScopeClaim, ChatTransportKind, CommandRunOutcome, Conversation, ConversationKind, Trigger,
    gateway_control::{
        ConfirmedKey, ControlKey, SPAWN_OPERATION, SUBAGENT_MAX_REQUEST_BYTES, Scope, thumbprint,
    },
};
use dekopon_capability::{ExecutionConstraints, HttpConstraints, HttpPathRule, InvocationOutcome};
use dekopon_config::LocalCatalog;
use dekopon_core::{Actor, AttestedSubject, CapabilityId, PrincipalId, SecretDrn, SecretSinkKind};
use dekopon_http_host::LoopbackHttpsPin;
use ring::{
    rand::SystemRandom,
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde_json::json;

use super::*;

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};

pub(crate) const ISSUER: &str = "https://broker.example/identity";
pub(crate) const RSA_FIXTURE: &[u8] =
    include_bytes!("../../../dekopon-brokerd/tests/fixture/github-app-test-only.pem");
pub(super) const AUDIENCE: &str = "https://gateway.example";

fn rsa() -> RsaKeyPair {
    let pem = std::str::from_utf8(RSA_FIXTURE).unwrap();
    let body = pem
        .lines()
        .filter(|line| !line.starts_with('-'))
        .collect::<String>();
    RsaKeyPair::from_der(&STANDARD.decode(body).unwrap()).unwrap()
}

pub(crate) fn key_list(root: &Path) -> PathBuf {
    let components = ring::rsa::PublicKeyComponents::<Vec<u8>>::from(rsa().public());
    let n = URL_SAFE_NO_PAD.encode(components.n);
    let e = URL_SAFE_NO_PAD.encode(components.e);
    let keys = json!({"keys":[{"kty":"RSA","alg":"RS256","kid":thumbprint(&n, &e),"n":n,"e":e}]});
    let path = root.join("jwks.json");
    std::fs::write(&path, keys.to_string()).unwrap();
    path
}

pub(crate) fn verifier(path: &Path, audience: &str) -> Verifier {
    Verifier::new(
        ISSUER.to_owned(),
        audience.to_owned(),
        PublishedKeys::new(Location::File(path.to_owned()), reqwest::Client::new()),
    )
}

pub(super) fn signing_fixture(root: &Path, audience: &str) -> (ConfirmedKey, Verifier) {
    let path = key_list(root);
    let keys = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let signer = Arc::new(ControlKey::new(rsa(), ISSUER.to_owned()))
        .confirmed(&keys)
        .unwrap();
    (signer, verifier(&path, audience))
}

const SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";
const CAPABILITY: &str = "gateway-control.agent.inspect";
const SECRET: &str = "drn:secret:control/assertion";

pub(super) async fn routes() -> CurrentGeneration {
    routes_with_authored_prompt("Answer briefly and never claim authority.", false).await
}

pub(super) async fn routes_with_authored_prompt(
    instructions: &str,
    private_prompt_overrides: bool,
) -> CurrentGeneration {
    let directory = crate::tests::temporary();
    let mut document = crate::tests::document(directory.path());
    if private_prompt_overrides {
        document["privatePromptOverrides"] = json!(true);
    }
    document["transports"][0] = json!({
        "name":"dev", "kind":"slackSocketMode", "appTokenEnv":"APP", "botTokenEnv":"BOT"
    });
    document["privateThreadModels"] = json!({"reviewer":["second-model"]});
    let mut model = document["models"][0].clone();
    model["name"] = json!("second-model");
    document["models"].as_array_mut().unwrap().push(model);
    document["routes"][0]["conversation"]["ids"] = json!(["first"]);
    document["routes"].as_array_mut().unwrap().push(json!({
        "transport": "dev",
        "conversation": {"kind": ["directMessage"], "ids": ["second"]},
        "agent": "writer",
        "model": "second-model"
    }));
    let config = crate::tests::load(directory.path(), &document)
        .await
        .unwrap();
    let base = crate::tests::catalog_text(true, Some("reasoning"))
        .replace("Answer briefly and never claim authority.", instructions);
    let second = base.replace("name: reviewer", "name: writer");
    let catalog =
        LocalCatalog::from_str(Path::new("catalog.yaml"), &format!("{base}\n---\n{second}"))
            .unwrap();
    CurrentGeneration::boot(
        Arc::new(crate::routes::RoutingTable::bind(&config, &catalog).unwrap()),
        Arc::default(),
    )
}

pub(super) fn scope(agent: &str, conversation: &str) -> Scope {
    Scope {
        principal: "alice".parse().unwrap(),
        subject: SUBJECT.parse().unwrap(),
        agent: agent.parse().unwrap(),
        transport: "dev".parse().unwrap(),
        transport_kind: ChatTransportKind::Local,
        conversation: Conversation {
            kind: ConversationKind::DirectMessage,
            container: None,
            id: conversation.to_owned(),
            thread: None,
        },
        invocation: "inspect-fixture".parse().unwrap(),
    }
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

async fn response(router: &Router, token: &str, target: &str, duplicate: bool) -> Response {
    let mut request = Request::builder()
        .uri(target)
        .header(AUTHORIZATION, format!("Bearer {token}"));
    if duplicate {
        request = request.header(AUTHORIZATION, "Bearer second");
    }
    let request = request.body(Body::empty()).unwrap();
    let mut router = router.clone();
    tower_service::Service::call(&mut router, request)
        .await
        .unwrap()
}

#[tokio::test]
async fn an_inspection_resolves_only_the_attested_route_and_refuses_bad_authorization() {
    let directory = tempfile::tempdir().unwrap();
    let (signer, verifier) = signing_fixture(directory.path(), AUDIENCE);
    let now = unix_seconds();
    let router = router(
        routes().await,
        verifier,
        None,
        crate::children::tests::idle(),
    );
    for (agent, conversation, model) in [
        ("reviewer", "first", "local-qwen"),
        ("writer", "second", "second-model"),
    ] {
        let token = signer
            .sign_http(
                AUDIENCE,
                INSPECT_OPERATION,
                &scope(agent, conversation),
                now..now + 15,
                None,
            )
            .unwrap();
        let result = response(&router, token.expose(), INSPECT_PATH, false).await;
        assert_eq!(result.status(), StatusCode::OK);
        let view = axum::body::to_bytes(result.into_body(), 1000)
            .await
            .unwrap();
        let view: AgentInspection = serde_json::from_slice(&view).unwrap();
        assert_eq!(view.configured_model, model);
        assert_eq!(view.agent.as_str(), agent);
    }
    let token = |audience, agent, conversation, now, deadline| {
        signer
            .sign_http(
                audience,
                INSPECT_OPERATION,
                &scope(agent, conversation),
                now..deadline,
                None,
            )
            .unwrap()
    };
    let valid = token(AUDIENCE, "reviewer", "first", now, now + 15);
    let mismatched = token(AUDIENCE, "reviewer", "second", now, now + 15);
    assert_eq!(
        response(&router, mismatched.expose(), INSPECT_PATH, false)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        response(&router, valid.expose(), "/v1/agent?agent=writer", false)
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        response(&router, valid.expose(), INSPECT_PATH, true)
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );

    for token in [
        token("https://other.example", "reviewer", "first", now, now + 15),
        token(AUDIENCE, "reviewer", "first", now - 10, now - 1),
        signed_variant(valid.expose(), |_, claims| {
            claims["operation"] = json!("settings.read")
        }),
        signed_variant(valid.expose(), |_, claims| {
            claims.as_object_mut().unwrap().remove("operation");
        }),
        signed_variant(valid.expose(), |header, _| header["typ"] = json!("JWT")),
        signed_variant(valid.expose(), |header, _| header["alg"] = json!("EdDSA")),
        signed_variant(valid.expose(), |header, _| {
            header["kid"] = json!("unlisted")
        }),
        signed_variant(valid.expose(), |_, claims| claims["sub"] = json!("alice")),
        signed_variant(valid.expose(), |_, claims| {
            claims["act"]["sub"] = json!("reviewer")
        }),
    ] {
        assert_eq!(
            response(&router, token.expose(), INSPECT_PATH, false)
                .await
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
    let schema = openapi();
    assert!(schema["paths"][INSPECT_PATH]["get"]["responses"]["200"]["content"]["application/json"]["schema"]["properties"]["configuredModel"].is_object());
}

fn signed_variant(
    token: &str,
    edit: fn(&mut serde_json::Value, &mut serde_json::Value),
) -> dekopon_core::Redacted<String> {
    let mut parts = token.split('.');
    let mut next =
        || serde_json::from_slice(&URL_SAFE_NO_PAD.decode(parts.next().unwrap()).unwrap()).unwrap();
    let mut header = next();
    let mut claims = next();
    edit(&mut header, &mut claims);
    let mut message = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let key = rsa();
    let mut signature = vec![0; key.public().modulus_len()];
    key.sign(
        &RSA_PKCS1_SHA256,
        &SystemRandom::new(),
        message.as_bytes(),
        &mut signature,
    )
    .unwrap();
    message.push('.');
    URL_SAFE_NO_PAD.encode_string(signature, &mut message);
    dekopon_core::Redacted::new(message)
}

struct FixtureResolver(ConfirmedKey);

impl std::fmt::Debug for FixtureResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FixtureResolver")
    }
}

#[async_trait]
impl SecretResolver for FixtureResolver {
    async fn resolve(&self, secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        assert_eq!(secret.as_str(), SECRET);
        Ok(SecretMaterial::control(
            self.0.clone(),
            Arc::new(BTreeMap::from([(
                "control".into(),
                INSPECT_OPERATION.into(),
            )])),
        ))
    }
}

#[tokio::test]
async fn the_mounted_inspect_command_uses_broker_authorization_and_the_attested_gateway_route() {
    let artifact = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/providers/gateway-control-provider.wasm");
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let capture = dekopon_test_support::CaptureLayer::workspace();
    let subscriber = tracing::Dispatch::new(tracing_subscriber::registry().with(capture.clone()));
    let MountedInspection {
        broker,
        count,
        observed,
        server,
        _directory,
    } = mounted_inspection(artifact, subscriber.clone()).await;
    let capability: CapabilityId = CAPABILITY.parse().unwrap();
    let gateway_principal: PrincipalId = "gateway".parse().unwrap();
    let peer = AuthenticatedContext::new(
        gateway_principal.clone(),
        Actor::Service {
            principal: gateway_principal,
        },
    )
    .unwrap();
    let grant = AttestorGrant { namespaces: None };
    let cases = [
        ("reviewer", "first", Expected::View("local-qwen")),
        ("writer", "second", Expected::View("second-model")),
        ("reviewer", "denied", Expected::CapabilityDenied),
        ("reviewer", "request-denied", Expected::RequestDenied),
        ("reviewer", "subject-only", Expected::BindingDenied),
        ("reviewer", "console-smoke", Expected::BindingDenied),
        ("reviewer", "first", Expected::Redirect),
        ("reviewer", "first", Expected::Echo),
    ];
    for (ordinal, (agent, conversation, expected)) in cases.into_iter().enumerate() {
        let mut scope = scope(agent, conversation);
        scope.invocation = format!("inspect-{ordinal}").parse().unwrap();
        let invocation = scope.invocation.clone();
        let attested = inspect_attestation(scope, conversation);
        let outcome = broker
            .run_command(
                &peer,
                Some(&grant),
                Some(&attested),
                "dekopon",
                &["agent".to_owned(), "inspect".to_owned()],
                false,
            )
            .await
            .unwrap();
        let (input, secret_use) = match outcome {
            CommandRunOutcome::Proposed {
                capability: proposed,
                input,
                secret_use,
            } => {
                assert!(!matches!(expected, Expected::CapabilityDenied));
                assert_eq!(proposed, capability);
                (input, secret_use)
            }
            CommandRunOutcome::Rendered {
                stdout,
                stderr,
                status,
            } if matches!(expected, Expected::CapabilityDenied) => {
                assert!(stdout.is_empty());
                assert_eq!(status, 127);
                assert!(
                    stderr.contains("not granted in this conversation"),
                    "{stderr}"
                );
                (json!({}), None)
            }
            other @ (CommandRunOutcome::Rendered { .. } | CommandRunOutcome::Failed { .. }) => {
                panic!("{conversation}: inspect did not propose: {other:?}")
            }
        };
        let (host, mut output) = std::os::unix::net::UnixStream::pair().unwrap();
        let stdout = std::thread::spawn(move || {
            use std::io::Read as _;
            let mut bytes = Vec::new();
            output.read_to_end(&mut bytes).unwrap();
            bytes
        });
        let before = count.load(Ordering::Relaxed);
        let result = broker
            .invoke(
                &peer,
                Some(&grant),
                Some(&attested),
                InvocationRequest {
                    id: invocation,
                    trace_parent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                        .parse()
                        .unwrap(),
                    capability: capability.clone(),
                    input,
                    secret_use,
                },
                AssetInputs {
                    streams: Some(Streams {
                        stdin: None,
                        stdout: host.into(),
                    }),
                    ..AssetInputs::default()
                },
            )
            .with_subscriber(subscriber.clone())
            .await
            .unwrap()
            .result;
        let bytes = stdout.join().unwrap();
        let sent_http = matches!(
            expected,
            Expected::View(_) | Expected::Redirect | Expected::Echo
        );
        assert_eq!(
            count.load(Ordering::Relaxed),
            before + usize::from(sent_http),
            "{conversation}"
        );
        assert_inspect_outcome(agent, expected, &result, &bytes, &capture);
        if sent_http {
            let observed = observed.lock();
            let bearer = observed[before].strip_prefix("Bearer ").unwrap();
            assert_assertion_is_hidden(&capture, &result, bearer);
            assert!(!String::from_utf8_lossy(&bytes).contains(bearer));
        }
    }
    server.abort();
    let _stopped = server.await;
}

fn inspect_attestation(scope: Scope, conversation: &str) -> Attestation {
    let subjects = AttestedSubject::one(scope.subject).unwrap();
    let attestation = if conversation == "subject-only" {
        Attestation::for_subject(subjects, scope.agent)
    } else {
        Attestation::for_chat(
            subjects,
            scope.agent,
            ChatScopeClaim {
                level: None,
                transport: if conversation == "console-smoke" {
                    "console-smoke".parse().unwrap()
                } else {
                    scope.transport
                },
                kind: ChatTransportKind::Local,
                conversation: scope.conversation,
                trigger: Trigger::Message,
                delivery: None,
                participant: None,
                github: None,
            },
        )
    };
    attestation.bound_to(scope.invocation)
}

#[derive(Clone, Copy)]
enum Expected {
    View(&'static str),
    CapabilityDenied,
    RequestDenied,
    BindingDenied,
    Redirect,
    Echo,
}

fn assert_inspect_outcome(
    agent: &str,
    expected: Expected,
    result: &dekopon_capability::InvocationResult,
    bytes: &[u8],
    capture: &dekopon_test_support::CaptureLayer,
) {
    let (outcome, error) = match expected {
        Expected::View(model) => {
            let view: AgentInspection = serde_json::from_slice(bytes).unwrap();
            assert_eq!(view.agent.as_str(), agent);
            assert_eq!(view.configured_model, model);
            assert_eq!(result.exit_status, None, "{result:?}");
            (InvocationOutcome::Succeeded, None)
        }
        Expected::CapabilityDenied => (InvocationOutcome::Denied, Some("policy-denied")),
        Expected::RequestDenied => {
            let records = capture.events_where(
                "dekopon_broker::audit",
                &[
                    ("invocation.id", result.invocation.as_str()),
                    ("decision.point", "http.request"),
                    ("decision.allowed", "false"),
                ],
            );
            assert_eq!(records.len(), 1, "{records:?}");
            assert_eq!(records[0].field("policy.ids"), Some("inspect-request"));
            (InvocationOutcome::Denied, Some("denied"))
        }
        Expected::BindingDenied => (InvocationOutcome::Failed, Some("secret-authorization")),
        Expected::Redirect => {
            assert!(
                result.detail.as_ref().is_some_and(|detail| {
                    detail.code == "provider-exit" && detail.message.contains("HTTP status 307")
                }),
                "{result:?}"
            );
            (InvocationOutcome::Failed, Some("provider-failure"))
        }
        Expected::Echo => {
            assert!(result.evidence.iter().any(|item| item.kind == "http-calls"));
            (InvocationOutcome::Denied, Some("denied"))
        }
    };
    assert_eq!(result.outcome, outcome, "{result:?}");
    assert_eq!(result.error.as_deref(), error, "{result:?}");
    if error.is_some() {
        assert!(bytes.is_empty());
    }
}

fn assert_assertion_is_hidden(
    capture: &dekopon_test_support::CaptureLayer,
    result: &dekopon_capability::InvocationResult,
    bearer: &str,
) {
    assert!(!format!("{result:?}").contains(bearer));
    assert!(!capture.events_text().contains(bearer));
    let spans = capture.spans_text();
    assert!(
        capture
            .spans()
            .iter()
            .any(|(name, _)| *name == "http.request"),
        "{spans}"
    );
    assert!(!spans.contains(bearer));
}

struct MountedInspection {
    _directory: tempfile::TempDir,
    broker: Broker,
    count: Arc<AtomicUsize>,
    observed: Arc<parking_lot::Mutex<Vec<String>>>,
    server: tokio::task::JoinHandle<()>,
}

async fn mounted_inspection(artifact: PathBuf, subscriber: tracing::Dispatch) -> MountedInspection {
    use tracing::instrument::WithSubscriber as _;

    let directory = crate::tests::temporary();
    let tls = rcgen::generate_simple_self_signed(vec!["control.test".to_owned()]).unwrap();
    let certificate = tls.cert.pem();
    let cert = directory.path().join("cert.pem");
    let key_file = directory.path().join("key.pem");
    std::fs::write(&cert, &certificate).unwrap();
    std::fs::write(&key_file, tls.signing_key.serialize_pem()).unwrap();
    let listener = Listener::bind_server(
        "127.0.0.1:0".parse().unwrap(),
        server_only_config(&cert, &key_file).unwrap(),
    )
    .await
    .unwrap();
    let address = listener.local_addr().unwrap();
    let authority = format!("control.test:{}", address.port());
    let origin = format!("https://{authority}");

    let (signer, verifier) = signing_fixture(directory.path(), &origin);
    let count = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&count);
    let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let observed_tokens = Arc::clone(&observed);
    let app = router(
        routes().await,
        verifier,
        None,
        crate::children::tests::idle(),
    )
    .layer(axum::middleware::from_fn(
        move |req: Request<Body>, next: axum::middleware::Next| {
            let ordinal = calls.fetch_add(1, Ordering::Relaxed);
            let observed = Arc::clone(&observed_tokens);
            async move {
                assert_eq!(req.method(), Method::GET);
                assert_eq!(req.uri().path(), INSPECT_PATH);
                let assertion = req.headers()[AUTHORIZATION].to_str().unwrap().to_owned();
                observed.lock().push(assertion.clone());
                match ordinal {
                    2 => (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(axum::http::header::LOCATION, INSPECT_PATH)],
                    )
                        .into_response(),
                    3 => axum::Json(AgentInspection {
                        agent: "reviewer".parse().unwrap(),
                        configured_model: assertion,
                        max_steps: 1,
                        max_capability_calls: 1,
                    })
                    .into_response(),
                    _ => next.run(req).await,
                }
            }
        },
    ));
    let server = tokio::spawn(
        listener
            .serve(app, 1, pending())
            .with_subscriber(subscriber),
    );
    let pin = LoopbackHttpsPin::new(&authority, address, certificate.into_bytes()).unwrap();
    let broker = mounted_broker(artifact, authority, origin, pin, signer).await;
    MountedInspection {
        _directory: directory,
        broker,
        count,
        observed,
        server,
    }
}

async fn mounted_broker(
    artifact: PathBuf,
    authority: String,
    origin: String,
    pin: LoopbackHttpsPin,
    signer: ConfirmedKey,
) -> Broker {
    let capability: CapabilityId = CAPABILITY.parse().unwrap();
    let actor = "alice".parse::<PrincipalId>().unwrap();
    let provider = "gateway-control"
        .parse::<dekopon_core::ProviderId>()
        .unwrap();
    let secret: SecretDrn = SECRET.parse().unwrap();
    let host = BrokerHostOptions {
        provider_settings: Arc::new(BTreeMap::from([(
            provider.clone(),
            json!({"origin":origin}).to_string(),
        )])),
        loopback_https_pin: Some(pin),
        ..BrokerHostOptions::default()
    };
    let registry = BrokerProviderRegistry::load_with_options(
        [artifact],
        BrokerHostLimits::default(),
        None,
        &host,
    )
    .await
    .unwrap();
    let world = PolicyWorld::new([actor.clone()], [(capability.clone(), provider.clone())])
        .unwrap()
        .with_secrets([secret.clone()]);
    let cedar = format!(
        r#"
        @id("prompt")
        permit(principal, action == Dekopon::Action::"agent.prompt", resource);
        @id("inspect")
        permit(principal, action == Dekopon::Action::"{CAPABILITY}", resource)
          unless {{ context has conversation && context.conversation.id == "denied" }};
        @id("inspect-request")
        forbid(principal, action == Dekopon::Action::"{CAPABILITY}", resource)
          when {{ context has request }}
          when {{ context has conversation && context.conversation.id == "request-denied" }};
        @id("secret")
        permit(principal, action == Dekopon::Action::"secret.use", resource);
    "#
    );
    let constraints = ConstraintCatalog::new([(
        capability.clone(),
        ConstraintSet {
            egress_profile: None,
            route: CapabilityRoute::Generic,
            provider,
            effect: dekopon_capability::EffectKind::ReadOnly,
            risk: dekopon_core::RiskLevel::Low,
            constraints: ExecutionConstraints {
                timeout_ms: 5_000,
                http: Some(HttpConstraints {
                    allowed_hosts: vec![authority.clone()],
                    allowed_methods: vec!["GET".to_owned()],
                    max_requests: 2,
                    max_request_bytes: 4096,
                    max_response_bytes: 4096,
                    allow_plaintext_loopback: false,
                    propagate_trace: false,
                    request_templates: Vec::new(),
                    signed_download: None,
                }),
                storage: None,
                asset: None,
                secret_use: None,
            },
        },
    )])
    .unwrap()
    .with_agent_credentials(
        serde_json::from_value(json!({
            "reviewer": {"gateway-control": [&secret]},
            "writer": {"gateway-control": [&secret]}
        }))
        .unwrap(),
    );
    Broker::new(
        registry,
        "broker".parse().unwrap(),
        PolicyEngine::new(&cedar, &world).unwrap(),
        constraints,
        IdentityDirectory::new([(SUBJECT.parse().unwrap(), actor)]).unwrap(),
        BrokerLimits::default(),
    )
    .unwrap()
    .with_secret_catalog(
        SecretCatalog::new(
            vec![SecretUseBinding {
                binding_id: "control".to_owned(),
                secret,
                capabilities: [capability.clone()].into(),
                sink: SecretSinkKind::HttpBearer,
                basic_username: None,
                allowed_hosts: vec![authority],
                allowed_methods: vec!["GET".to_owned()],
                allowed_paths: vec![HttpPathRule::Exact {
                    path: INSPECT_PATH.to_owned(),
                }],
                allow_query: false,
                max_injections: 1,
            }],
            Arc::new(FixtureResolver(signer)),
        )
        .unwrap(),
    )
    .unwrap()
}

struct Subagents {
    router: Router,
    client: reqwest::Client,
    origin: String,
    signer: ConfirmedKey,
    server: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}

impl Drop for Subagents {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Subagents {
    async fn serve(fixture: &crate::children::tests::Fixture) -> Self {
        let directory = crate::tests::temporary();
        let tls = rcgen::generate_simple_self_signed(vec!["control.test".to_owned()]).unwrap();
        let certificate = tls.cert.pem();
        let cert = directory.path().join("cert.pem");
        let key_file = directory.path().join("key.pem");
        std::fs::write(&cert, &certificate).unwrap();
        std::fs::write(&key_file, tls.signing_key.serialize_pem()).unwrap();
        let listener = Listener::bind_server(
            "127.0.0.1:0".parse().unwrap(),
            server_only_config(&cert, &key_file).unwrap(),
        )
        .await
        .unwrap();
        let address = listener.local_addr().unwrap();
        let origin = format!("https://control.test:{}", address.port());
        let (signer, verifier) = signing_fixture(directory.path(), &origin);
        let router = router(
            routes().await,
            verifier,
            None,
            (Arc::clone(&fixture.live), Arc::clone(&fixture.children)),
        );
        let server = tokio::spawn(listener.serve(router.clone(), 16, pending()));
        let client = reqwest::Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(certificate.as_bytes()).unwrap())
            .resolve("control.test", address)
            .build()
            .unwrap();
        Self {
            router,
            client,
            origin,
            signer,
            server,
            _directory: directory,
        }
    }

    fn token(&self, scope: Scope, signed: &[u8]) -> String {
        let now = unix_seconds();
        let digest = <[u8; 32]>::from(<sha2::Sha256 as sha2::Digest>::digest(signed));
        self.signer
            .sign_http(
                &self.origin,
                SPAWN_OPERATION,
                &scope,
                now..now + 15,
                Some(digest),
            )
            .unwrap()
            .expose()
            .clone()
    }

    async fn post(&self, scope: Scope, model: &str, body: &[u8], signed: &[u8]) -> (u16, String) {
        let response = self
            .client
            .post(format!("{}{SUBAGENTS_PATH}/{model}", self.origin))
            .bearer_auth(self.token(scope, signed))
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(body.to_vec())
            .send()
            .await
            .unwrap();
        (response.status().as_u16(), response.text().await.unwrap())
    }

    async fn spawn(&self, scope: Scope, model: &str, task: &str) -> (u16, String) {
        let body = serde_json::to_vec(&json!({"task": task, "input": ""})).unwrap();
        self.post(scope, model, &body, &body).await
    }
}

fn parent_scope(agent: &str, parent: &crate::children::tests::Parent) -> Scope {
    Scope {
        invocation: parent.invocation.clone(),
        ..scope(agent, if agent == "writer" { "second" } else { "first" })
    }
}

fn local_claim(agent: &str) -> dekopon_broker_protocol::Attestation {
    crate::children::tests::claim(
        agent,
        ChatTransportKind::Local,
        crate::children::tests::direct(if agent == "writer" { "second" } else { "first" }),
        None,
    )
}

#[tokio::test]
async fn the_spawn_command_accepts_the_same_effort_levels_as_the_listener() {
    let provider = BrokerProviderRegistry::load(
        [dekopon_test_support::provider_fixture(
            "gateway-control-provider.wasm",
        )],
        BrokerHostLimits::default(),
    )
    .await
    .unwrap();
    let levels = ["none", "minimal", "low", "medium", "high", "xhigh", "max"];
    let api = openapi();
    let body = &api["paths"]["/v1/subagents/{model}"]["post"]["requestBody"];
    let schema = &body["content"]["application/json"]["schema"];
    assert_eq!(schema["properties"]["effort"]["enum"], json!(levels));
    assert_eq!(schema["required"], json!(["task", "input"]));
    let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 2).await;
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree, None);
    let scope = parent_scope("writer", &parent);
    for level in levels.into_iter().chain(["default", "", "HIGH", "unknown"]) {
        let args = [
            "agent",
            "spawn",
            "--model",
            "local-qwen",
            "--effort",
            level,
            "review",
        ]
        .map(str::to_owned);
        let proposed = match provider.run_command("dekopon", &args, false).await.unwrap() {
            CommandRunOutcome::Proposed {
                input,
                secret_use,
                capability,
            } => {
                assert_eq!(capability.as_str(), "gateway-control.agent.spawn");
                assert_eq!(
                    input,
                    json!({"model":"local-qwen", "task":"review", "effort":level})
                );
                assert!(secret_use.is_none());
                true
            }
            CommandRunOutcome::Rendered { status: 2, .. } => false,
            other @ (CommandRunOutcome::Rendered { .. } | CommandRunOutcome::Failed { .. }) => {
                panic!("unexpected command result for {level}: {other:?}")
            }
        };
        assert_eq!(proposed, levels.contains(&level), "{level}");
        let body =
            serde_json::to_vec(&json!({"task":"review", "input":"", "effort":level})).unwrap();
        let (status, _) = listener
            .post(scope.clone(), "local-qwen", &body, &body)
            .await;
        assert_eq!(status, if proposed { 200 } else { 400 }, "{level}");
    }
    for invalid in [json!(null), json!({"high": null}), json!(1)] {
        let body =
            serde_json::to_vec(&json!({"task":"review", "input":"", "effort":invalid})).unwrap();
        assert_eq!(
            listener
                .post(scope.clone(), "local-qwen", &body, &body)
                .await
                .0,
            400
        );
    }
    assert_eq!(fixture.script.calls(), levels.len());
}

#[tokio::test]
async fn each_spawn_sends_and_reports_its_own_effort_and_only_an_override_gets_advice() {
    use dekopon_test_support::{CaptureLayer, LoopbackServer, Record};
    use tracing_subscriber::prelude::*;

    let response = |message: &str| {
        let body = json!({"error":{"message":message}}).to_string();
        format!(
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ).into_bytes()
    };
    let vendor = LoopbackServer::sequence([
        response("task\n too\tlong"),
        response(&format!("unsupported\nlevel {}", "€".repeat(500))),
        response("task too long"),
    ]);
    let fixture = crate::children::tests::Fixture::with_vendor(&vendor.url()).await;
    let capture = CaptureLayer::new();
    let _subscriber = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree, None);
    let scope = parent_scope("writer", &parent);
    let advice = "; if that is about the level, try another or leave out --effort";
    for effort in ["none", "max"] {
        let body =
            serde_json::to_vec(&json!({"task":"review", "input":"", "effort":effort})).unwrap();
        let (status, line) = listener
            .post(scope.clone(), "local-qwen", &body, &body)
            .await;
        assert_eq!(status, 502, "{line}");
        if effort == "none" {
            assert_eq!(
                line,
                format!("local-qwen failed at effort none: HTTP 400: task too long{advice}")
            );
        } else {
            assert!(line.len() <= 512);
            assert_eq!(line.lines().count(), 1);
            assert!(
                line.starts_with("local-qwen failed at effort max: HTTP 400: unsupported level €")
            );
            assert!(line.ends_with(&format!("…{advice}")));
        }
    }
    assert_eq!(
        listener.spawn(scope, "local-qwen", "review").await,
        (
            502,
            "model request failed: HTTP 400: task too long".to_owned()
        )
    );
    let expected = ["none", "max", "medium"];
    for level in expected {
        let request = vendor.request_text();
        let body = request.split_once("\r\n\r\n").unwrap().1;
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap()["reasoning_effort"],
            level
        );
    }
    vendor.join();
    let records = capture.records();
    let spans = records.iter().filter(|record| {
        matches!(
            record,
            Record::Span {
                name: "model.complete",
                ..
            }
        ) && record.field("model.name") == Some("local-qwen")
    });
    let charges = capture.events_where("meter", &[("message", "model call charged")]);
    for efforts in [
        spans.map(|r| r.field("model.effort")).collect::<Vec<_>>(),
        charges.iter().map(|r| r.field("model.effort")).collect(),
    ] {
        assert_eq!(efforts, expected.map(Some));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subagent_request_maps_each_outcome_to_its_status_over_the_listener() {
    use dekopon_model_token_governor::{Budget, MeterSpec, Metering, Tokens};

    let reviewer_budget = Budget::new(
        "reviewer".parse().unwrap(),
        Some(std::collections::BTreeSet::from(["local-qwen".to_owned()])),
        &[MeterSpec::Session {
            limit: Tokens(1),
            length: Duration::from_secs(3600),
        }],
        (Metering::system_clock())(),
    );
    let fixture = crate::children::tests::Fixture::new(false, vec![reviewer_budget], 4).await;
    let subagents = Subagents::serve(&fixture).await;
    let long = fixture.tree(Duration::from_secs(60));
    let short = fixture.tree(Duration::from_secs(5));
    let writer = fixture.register(&local_claim("writer"), &long, None);
    let reviewer = fixture.register(&local_claim("reviewer"), &long, None);
    let late = fixture.register(&local_claim("writer"), &short, None);
    let writer_scope = parent_scope("writer", &writer);

    assert_eq!(
        subagents
            .spawn(writer_scope.clone(), "local-qwen", "say hi")
            .await,
        (200, "child answer".to_owned())
    );
    for model in ["missing-model", "local%2Dqwen"] {
        assert_eq!(
            subagents.spawn(writer_scope.clone(), model, "say hi").await,
            (404, "unknown model".to_owned())
        );
    }
    let unregistered = Scope {
        invocation: "unregistered-1".parse().unwrap(),
        ..writer_scope.clone()
    };
    let other_principal = Scope {
        principal: "mallory".parse().unwrap(),
        ..writer_scope.clone()
    };
    let other_subject = Scope {
        subject: "drn:slack:user:t0123abc:u0other".parse().unwrap(),
        ..writer_scope.clone()
    };
    let other_agent = Scope {
        agent: "reviewer".parse().unwrap(),
        ..writer_scope.clone()
    };
    let other_transport = Scope {
        transport: "elsewhere".parse().unwrap(),
        ..writer_scope.clone()
    };
    let other_conversation = Scope {
        conversation: Conversation {
            id: "elsewhere".to_owned(),
            ..writer_scope.conversation.clone()
        },
        ..writer_scope.clone()
    };
    for scope in [
        unregistered,
        other_principal,
        other_subject,
        other_agent,
        other_transport,
        other_conversation,
    ] {
        assert_eq!(
            subagents.spawn(scope, "local-qwen", "say hi").await,
            (404, "no parent call".to_owned())
        );
    }
    assert_eq!(
        subagents
            .spawn(
                parent_scope("reviewer", &reviewer),
                "second-model",
                "say hi"
            )
            .await,
        (409, "unbudgeted model second-model".to_owned())
    );
    let (status, over_budget) = subagents
        .spawn(parent_scope("reviewer", &reviewer), "local-qwen", "say hi")
        .await;
    assert_eq!(status, 502);
    assert!(!over_budget.is_empty() && over_budget != "cancelled");
    let (status, failed) = subagents
        .spawn(writer_scope.clone(), "local-qwen", "[fail]")
        .await;
    assert_eq!(status, 502);
    assert!(failed.contains("deadline exceeded"), "{failed}");
    assert_eq!(
        subagents
            .spawn(parent_scope("writer", &late), "local-qwen", "say hi")
            .await,
        (504, "deadline after 0 s".to_owned())
    );
    let unknown_member =
        serde_json::to_vec(&json!({"task": "say hi", "input": "", "model": "x"})).unwrap();
    assert_eq!(
        subagents
            .post(
                writer_scope.clone(),
                "local-qwen",
                &unknown_member,
                &unknown_member
            )
            .await
            .0,
        400
    );
    let body = serde_json::to_vec(&json!({"task": "say hi", "input": ""})).unwrap();
    assert_eq!(
        subagents
            .post(writer_scope.clone(), "local-qwen", &body, b"{}")
            .await
            .0,
        401
    );
    let oversized = vec![b' '; SUBAGENT_MAX_REQUEST_BYTES + 1];
    let request = Request::builder()
        .method(Method::POST)
        .uri(format!("{SUBAGENTS_PATH}/local-qwen"))
        .header(
            AUTHORIZATION,
            format!("Bearer {}", subagents.token(writer_scope, &oversized)),
        )
        .body(Body::from(oversized))
        .unwrap();
    let mut router = subagents.router.clone();
    assert_eq!(
        tower_service::Service::call(&mut router, request)
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert!(
        openapi()["paths"][format!("{SUBAGENTS_PATH}/{{model}}")]["post"]["responses"]["504"]
            .is_object()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subagent_request_without_a_free_thread_is_busy_and_a_cancelled_parent_ends_its_child() {
    let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 1).await;
    let subagents = Subagents::serve(&fixture).await;
    let (cancel, signal) = dekopon_process::CancelSignal::pair();
    let tree = fixture
        .tree(Duration::from_secs(60))
        .with_cancel(vec![signal]);
    let writer = fixture.register(&local_claim("writer"), &tree, None);
    let scope = parent_scope("writer", &writer);

    let waiting = subagents.spawn(scope.clone(), "local-qwen", "[wait]");
    let refused = async {
        fixture.script.entered().await;
        let refused = subagents.spawn(scope.clone(), "local-qwen", "say hi").await;
        cancel.cancel();
        refused
    };
    let (waiting, refused) = tokio::join!(waiting, refused);

    assert_eq!(refused, (429, "busy".to_owned()));
    assert_eq!(waiting, (502, "cancelled".to_owned()));
}

#[tokio::test]
async fn check_and_control_start_accept_an_issuer_path_without_contacting_the_key_list() {
    let directory = crate::tests::temporary();
    let root = directory.path();
    let tls = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    std::fs::write(root.join("cert.pem"), tls.cert.pem()).unwrap();
    std::fs::write(root.join("key.pem"), tls.signing_key.serialize_pem()).unwrap();
    std::fs::write(
        root.join("dekopon.yaml"),
        crate::tests::catalog_text(true, Some("reasoning")),
    )
    .unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let mut document = crate::tests::document(root);
    document["controlApi"] = json!({
        "bind":"127.0.0.1:0", "certFile":"cert.pem","keyFile":"key.pem",
        "issuer":ISSUER,"audience":AUDIENCE,
        "jwksUri":format!("http://{}/jwks",listener.local_addr().unwrap())
    });
    let config = crate::tests::load(root, &document).await.unwrap();
    let report = crate::check(root.join("dekopon-gatewayd.json"), None, None).await;
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    let mut tasks = JoinSet::new();
    config
        .control_api
        .unwrap()
        .listen(
            routes().await,
            None,
            crate::children::tests::idle(),
            &mut tasks,
        )
        .await
        .unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    tasks.shutdown().await;

    let control = &mut document["controlApi"];
    control["audience"] = json!("https://gateway.example/path");
    control["verifierKey"] = json!("retired");
    control.as_object_mut().unwrap().remove("jwksUri");
    let config: ControlConfig = serde_json::from_value(control.take()).unwrap();
    assert!(matches!(
        config
            .resolve(|path| root.join(path))
            .unwrap_err()
            .as_slice(),
        [ConfigError::KeyRemoved, ConfigError::Audience]
    ));
}

#[tokio::test(start_paused = true)]
async fn verification_refreshes_unknown_keys_at_most_once_a_minute_and_never_uses_a_stale_set() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let (signer, verifier) = signing_fixture(root, AUDIENCE);
    let path = root.join("jwks.json");
    let now = unix_seconds();
    let token = signer
        .sign_http(
            AUDIENCE,
            INSPECT_OPERATION,
            &scope("reviewer", "first"),
            now..now + 60,
            None,
        )
        .unwrap();
    let verify = || verifier.verify_http(token.expose(), INSPECT_OPERATION, RequestBody::Empty);
    std::fs::write(&path, br#"{"keys":[]}"#).unwrap();
    assert_eq!(verify().await.err(), Some(Refusal::UnknownKey));
    key_list(root);
    assert_eq!(verify().await.err(), Some(Refusal::UnknownKey));
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(verify().await.unwrap().expires_at, now + 15);
    std::fs::rename(&path, root.join("offline")).unwrap();
    assert!(verify().await.is_ok());
    tokio::time::advance(Duration::from_secs(300)).await;
    assert_eq!(verify().await.err(), Some(Refusal::Unreachable));
    std::fs::write(&path, br#"{"keys":[]}"#).unwrap();
    assert_eq!(verify().await.err(), Some(Refusal::UnknownKey));
}

#[tokio::test]
async fn verification_distinguishes_bad_signatures_issuers_times_and_digests() {
    let directory = tempfile::tempdir().unwrap();
    let (key, verifier) = signing_fixture(directory.path(), AUDIENCE);
    let now = unix_seconds();
    let token = key
        .sign_http(
            AUDIENCE,
            INSPECT_OPERATION,
            &scope("reviewer", "first"),
            now..now + 10,
            None,
        )
        .unwrap();
    let verify = |token, body| verifier.verify_http(token, INSPECT_OPERATION, body);
    assert_eq!(
        verify(token.expose(), RequestBody::Empty)
            .await
            .unwrap()
            .expires_at,
        now + 10
    );
    assert_eq!(
        verify(token.expose(), RequestBody::Sha256).await.err(),
        Some(Refusal::DigestMissing)
    );
    let (input, _) = token.expose().rsplit_once('.').unwrap();
    assert_eq!(
        verifier
            .verify_http(
                &format!("{input}.AAAA"),
                INSPECT_OPERATION,
                RequestBody::Empty
            )
            .await
            .err(),
        Some(Refusal::Signature)
    );
    for (variant, reason) in [
        (
            signed_variant(token.expose(), |_, claims| {
                claims["iss"] = json!("https://other.example")
            }),
            Refusal::Issuer,
        ),
        (
            signed_variant(token.expose(), |_, claims| claims["iat"] = json!(u64::MAX)),
            Refusal::NotYetValid,
        ),
        (
            signed_variant(token.expose(), |_, claims| claims["exp"] = json!(u64::MAX)),
            Refusal::LifetimeTooLong,
        ),
        (
            signed_variant(token.expose(), |_, claims| {
                claims["bodySha256"] = json!(vec![0; 32])
            }),
            Refusal::DigestUnexpected,
        ),
        (
            signed_variant(token.expose(), |_, claims| claims["jti"] = json!("short")),
            Refusal::Malformed,
        ),
    ] {
        assert_eq!(
            verifier
                .verify_http(variant.expose(), INSPECT_OPERATION, RequestBody::Empty)
                .await
                .err(),
            Some(reason)
        );
    }
}
