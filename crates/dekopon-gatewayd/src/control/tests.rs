use std::{
    collections::BTreeMap,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
};

use async_trait::async_trait;
use dekopon_broker::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerLimits, CapabilityRoute,
    ConstraintCatalog, ConstraintSet, DefaultSecretSink, DefaultSecretUse, IdentityDirectory,
    InvocationRequest, PolicyEngine, PolicyWorld, SecretCatalog, SecretMaterial,
    SecretResolutionError, SecretResolver, SecretUseBinding,
};
use dekopon_broker_host::{
    BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry, Streams, asset::AssetInputs,
};
use dekopon_broker_protocol::{
    ChatScopeClaim, ChatTransportKind, CommandRunOutcome, Conversation, ConversationKind, Trigger,
    gateway_control::{SPAWN_OPERATION, SUBAGENT_MAX_REQUEST_BYTES, Scope, Signer},
};
use dekopon_capability::{ExecutionConstraints, HttpConstraints, HttpPathRule, InvocationOutcome};
use dekopon_config::LocalCatalog;
use dekopon_core::{Actor, AttestedSubject, CapabilityId, PrincipalId, SecretDrn, SecretSinkKind};
use dekopon_http_host::LoopbackHttpsPin;
use ring::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair as _},
};
use serde_json::json;

use super::*;

pub(super) const ISSUER: &str = "https://broker.example";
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
        transport_kind: Some(ChatTransportKind::Local),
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
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let public = Ed25519KeyPair::from_pkcs8(key.as_ref())
        .unwrap()
        .public_key()
        .as_ref()
        .try_into()
        .unwrap();
    let audience = "https://gateway.example";
    let signer = Signer::from_pkcs8(key.as_ref(), ISSUER.to_owned(), audience.to_owned()).unwrap();
    let now = unix_seconds();
    let router = router(
        routes().await,
        Verifier::new(ISSUER.to_owned(), audience.to_owned(), public),
        None,
        crate::children::tests::idle(),
    );
    for (agent, conversation, model) in [
        ("reviewer", "first", "local-qwen"),
        ("writer", "second", "second-model"),
    ] {
        let token = signer
            .sign(INSPECT_OPERATION, scope(agent, conversation), now, now + 15)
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
    let valid = signer
        .sign(INSPECT_OPERATION, scope("reviewer", "first"), now, now + 15)
        .unwrap();
    let mismatched = signer
        .sign(
            INSPECT_OPERATION,
            scope("reviewer", "second"),
            now,
            now + 15,
        )
        .unwrap();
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

    let wrong_audience = Signer::from_pkcs8(
        key.as_ref(),
        ISSUER.to_owned(),
        "https://other.example".to_owned(),
    )
    .unwrap();
    let other = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let wrong_key =
        Signer::from_pkcs8(other.as_ref(), ISSUER.to_owned(), audience.to_owned()).unwrap();
    let expired = signer
        .sign(
            INSPECT_OPERATION,
            scope("reviewer", "first"),
            now - 10,
            now - 1,
        )
        .unwrap();
    for token in [
        wrong_audience
            .sign(INSPECT_OPERATION, scope("reviewer", "first"), now, now + 15)
            .unwrap(),
        wrong_key
            .sign(INSPECT_OPERATION, scope("reviewer", "first"), now, now + 15)
            .unwrap(),
        expired,
        signed_variant(
            &key,
            valid.expose(),
            "agent.write",
            "dekopon-control+jwt",
            "EdDSA",
        ),
        signed_variant(&key, valid.expose(), "agent.inspect", "JWT", "EdDSA"),
        signed_variant(
            &key,
            valid.expose(),
            "agent.inspect",
            "dekopon-control+jwt",
            "RS256",
        ),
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
    key: &ring::pkcs8::Document,
    token: &str,
    operation: &str,
    profile: &str,
    algorithm: &str,
) -> dekopon_core::Redacted<String> {
    let body = token.split('.').nth(1).unwrap();
    let mut claims: serde_json::Value =
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(body).unwrap()).unwrap();
    claims["operation"] = json!(operation);
    let header = json!({"alg":algorithm,"typ":profile});
    let mut message = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap()),
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap())
    );
    let key = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
    let signature = key.sign(message.as_bytes());
    message.push('.');
    URL_SAFE_NO_PAD.encode_string(signature.as_ref(), &mut message);
    dekopon_core::Redacted::new(message)
}

struct FixtureResolver(Arc<Signer>);

impl std::fmt::Debug for FixtureResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FixtureResolver")
    }
}

#[async_trait]
impl SecretResolver for FixtureResolver {
    async fn resolve(&self, secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        assert_eq!(secret.as_str(), SECRET);
        Ok(SecretMaterial::http_assertion(
            Arc::clone(&self.0),
            INSPECT_OPERATION.into(),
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
        if matches!(expected, Expected::Redirect | Expected::Echo) {
            let observed = observed.lock();
            let bearer = observed[before].strip_prefix("Bearer ").unwrap();
            assert_assertion_is_hidden(&capture, &result, bearer);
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
            (InvocationOutcome::Failed, Some("denied"))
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
            (InvocationOutcome::Failed, Some("denied"))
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

    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
    let public = Ed25519KeyPair::from_pkcs8(key.as_ref())
        .unwrap()
        .public_key()
        .as_ref()
        .try_into()
        .unwrap();
    let signer = Signer::from_pkcs8(key.as_ref(), ISSUER.to_owned(), origin.clone()).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&count);
    let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let observed_tokens = Arc::clone(&observed);
    let app = router(
        routes().await,
        Verifier::new(ISSUER.to_owned(), origin.clone(), public),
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
    signer: Signer,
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
            default_secret_use: Some(DefaultSecretUse {
                drn: secret.clone(),
                sink: DefaultSecretSink::HttpBearer,
            }),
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
    .unwrap();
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
            Arc::new(FixtureResolver(Arc::new(signer))),
        )
        .unwrap(),
    )
    .unwrap()
}

struct Subagents {
    router: Router,
    client: reqwest::Client,
    origin: String,
    signer: Signer,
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
        let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let public = Ed25519KeyPair::from_pkcs8(key.as_ref())
            .unwrap()
            .public_key()
            .as_ref()
            .try_into()
            .unwrap();
        let signer = Signer::from_pkcs8(key.as_ref(), ISSUER.to_owned(), origin.clone()).unwrap();
        let router = router(
            routes().await,
            Verifier::new(ISSUER.to_owned(), origin.clone(), public),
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
            .sign_http(SPAWN_OPERATION, scope, now, now + 15, Some(digest))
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
