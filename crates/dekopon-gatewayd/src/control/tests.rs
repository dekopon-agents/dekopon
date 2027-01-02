use std::{
    collections::BTreeMap,
    path::Path,
    sync::atomic::{AtomicUsize, Ordering},
};

use async_trait::async_trait;
use dekopon_broker::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerLimits, ConstraintCatalog,
    ConstraintSet, IdentityDirectory, InvocationRequest, PolicyEngine, PolicyWorld, SecretCatalog,
    SecretMaterial, SecretResolutionError, SecretResolver, SecretUseBinding, SignedLogin,
};
use dekopon_broker_host::{
    BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry, Streams, asset::AssetInputs,
};
use dekopon_broker_protocol::{
    ChatScopeClaim, ChatTransportKind, CommandRunOutcome, Conversation, ConversationKind, Trigger,
    gateway_control::{
        ConfirmedKey, ControlKey, LOGS_OPERATION, MESSAGE_OPERATION, MODELS_OPERATION,
        SPAWN_OPERATION, SUBAGENT_MAX_REQUEST_BYTES, Scope, thumbprint,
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

pub(super) async fn signing_fixture(root: &Path, audience: &str) -> (ConfirmedKey, Verifier) {
    let path = key_list(root);
    let keys = PublishedKeys::new(Location::File(path.clone()), reqwest::Client::new());
    let signer = Arc::new(ControlKey::new(rsa(), ISSUER.to_owned()))
        .confirmed(&keys)
        .await
        .unwrap();
    (signer, verifier(&path, audience))
}

const SECOND: &str = "drn:slack:user:t0123abc:usecond";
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
    document["models"]["second-model"] = document["models"]["local-qwen"].clone();
    document["routes"] = json!({
        "/slack/dev":{"agent":"reviewer","model":"local-qwen","wakeOnThumbsUp":true,"menu":["second-model"]},
        "/slack/dev/dm/inherited":{"id":"uinherited"},
        "/slack/dev/dm/custom":{"id":"ucustom","menu":["local-qwen","local-qwen"]},
        "/slack/dev/dm/second":{"agent":"writer","model":"second-model","id":"usecond","menu":[]}
    });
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
        subject: if conversation == "second" {
            SECOND
        } else {
            SUBJECT
        }
        .parse()
        .unwrap(),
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
        provider: None,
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

pub(crate) fn stores(durable: Option<Arc<crate::store::DurableStore>>) -> Stores {
    Stores {
        durable,
        templates: Arc::new(crate::progress::FooterTemplates::new(8)),
    }
}

pub(crate) async fn inspect_config(
    root: &Path,
    generation: CurrentGeneration,
) -> dekopon_broker_protocol::gateway_control::ServingConfig {
    let (signer, verifier) = signing_fixture(root, AUDIENCE).await;
    let router = router(
        generation,
        verifier,
        stores(None),
        crate::session::MailRoom::idle(),
        crate::children::tests::idle(),
    );
    let now = unix_seconds();
    let token = signer
        .sign_http(
            AUDIENCE,
            INSPECT_OPERATION,
            &scope("reviewer", "first"),
            now..now + 15,
            None,
        )
        .unwrap();
    let result = response(&router, token.expose(), INSPECT_PATH, false).await;
    assert_eq!(result.status(), StatusCode::OK);
    let body = axum::body::to_bytes(result.into_body(), 65536)
        .await
        .unwrap();
    serde_json::from_slice::<AgentInspection>(&body)
        .unwrap()
        .config
}

#[tokio::test]
async fn an_inspection_resolves_only_the_attested_route_and_refuses_bad_authorization() {
    let directory = tempfile::tempdir().unwrap();
    let (signer, verifier) = signing_fixture(directory.path(), AUDIENCE).await;
    let now = unix_seconds();
    let router = router(
        routes().await,
        verifier,
        stores(None),
        crate::session::MailRoom::idle(),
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
    let fields = &schema["paths"][INSPECT_PATH]["get"]["responses"]["200"]["content"]["application/json"]
        ["schema"]["properties"];
    assert!(fields["configuredModel"].is_object());
    for daemon in ["gateway", "broker"] {
        assert_eq!(
            fields["config"]["properties"][daemon]["items"]["required"],
            json!(["path", "blob"])
        );
    }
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
        Ok(SecretMaterial::signed(
            self.0.clone(),
            SignedLogin {
                operations: Arc::new(BTreeMap::from([(
                    "control".into(),
                    INSPECT_OPERATION.into(),
                )])),
                exchange: None,
            },
        ))
    }
}

#[tokio::test]
async fn the_mounted_inspect_command_uses_broker_authorization_and_the_attested_gateway_route() {
    let artifact = dekopon_test_support::provider_fixture("gateway-control-provider.wasm");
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
        ("reviewer", "first", Expected::Config),
    ];
    for (ordinal, (agent, conversation, expected)) in cases.into_iter().enumerate() {
        let mut scope = scope(agent, conversation);
        scope.invocation = format!("inspect-{ordinal}").parse().unwrap();
        let invocation = scope.invocation.clone();
        let attested = inspect_attestation(scope, conversation);
        let mut args = vec!["agent".to_owned(), "inspect".to_owned()];
        if matches!(expected, Expected::Config) {
            args.push("--config".to_owned());
        }
        let outcome = broker
            .run_command(
                &peer,
                Some(&grant),
                Some(&attested),
                "dekopon",
                &args,
                false,
            )
            .await
            .unwrap();
        let (input, secret_use) = match outcome {
            CommandRunOutcome::Proposed {
                capability: proposed,
                input,
                memory,
                secret_use,
            } => {
                assert_eq!(memory, None);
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
                    stderr.contains(
                        "nothing in dekopon is granted in this chat. `cap --list` shows what is."
                    ),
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
                    memory: None,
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
            Expected::View(_) | Expected::Config | Expected::Redirect | Expected::Echo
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
    Config,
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
            let view: serde_json::Value = serde_json::from_slice(bytes).unwrap();
            assert_eq!(view.as_object().unwrap().len(), 4);
            assert_eq!(view["agent"], agent);
            assert_eq!(view["configuredModel"], model);
            assert!(view["maxSteps"].is_number());
            assert!(view["maxCapabilityCalls"].is_number());
            assert_eq!(result.exit_status, None, "{result:?}");
            (InvocationOutcome::Succeeded, None)
        }
        Expected::Config => {
            assert_eq!(bytes, b"gateway abc routes.yaml\nbroker def policy.cedar\n");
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
            let records = capture.events_where(
                "dekopon_broker::audit",
                &[
                    ("audit.event", "broker.execution"),
                    ("invocation.id", result.invocation.as_str()),
                ],
            );
            assert_eq!(records.len(), 1, "{records:?}");
            let calls: Vec<serde_json::Value> =
                serde_json::from_str(records[0].field("http.calls").unwrap()).unwrap();
            assert_eq!(calls.len(), 1, "{calls:?}");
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

    let (signer, verifier) = signing_fixture(directory.path(), &origin).await;
    let count = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&count);
    let observed = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let observed_tokens = Arc::clone(&observed);
    let app = router(
        routes().await,
        verifier,
        stores(None),
        crate::session::MailRoom::idle(),
        crate::children::tests::idle(),
    )
    .layer(axum::middleware::from_fn(
        move |req: Request<Body>, next: axum::middleware::Next| {
            let ordinal = calls.fetch_add(1, Ordering::Relaxed);
            let observed = Arc::clone(&observed_tokens);
            async move {
                assert_eq!(req.method(), Method::GET);
                assert_eq!(req.uri(), INSPECT_PATH);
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
                        config: Default::default(),
                    })
                    .into_response(),
                    4 => axum::Json(json!({"config": {
                        "gateway": [{"path":"routes.yaml", "blob":"abc"}],
                        "broker": [{"path":"policy.cedar", "blob":"def"}]
                    }}))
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
    dekopon_broker_host::enable_test_component_memoization();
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
            provider,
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
        IdentityDirectory::new([
            (SUBJECT.parse().unwrap(), actor.clone()),
            (SECOND.parse().unwrap(), actor),
        ])
        .unwrap(),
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
                header: None,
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

pub(crate) struct Subagents {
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

async fn job_routes(mounts: &[&str]) -> Arc<crate::routes::RoutingTable> {
    crate::children::tests::routes_with(|doc| {
        doc["transports"][0] = json!({
            "name":"dev", "kind":"slackSocketMode", "appTokenEnv":"APP", "botTokenEnv":"BOT"
        });
        doc["models"]["local-qwen"]["mount"] = json!(false);
        doc["routes"] = json!({
            "/slack/dev":{"agent":"writer","model":"second-model"},
            "/slack/dev/dm/owner":{"id":"u9xyz","models":mounts},
            "/slack/dev/dm/other":{"id":"uother","models":["local-qwen"]}
        });
    })
    .await
}

impl Subagents {
    pub(crate) async fn serve(fixture: &crate::children::tests::Fixture) -> Self {
        Self::serve_generation(
            fixture,
            CurrentGeneration::boot(job_routes(&["local-qwen"]).await, Arc::default()),
        )
        .await
    }

    async fn serve_generation(
        fixture: &crate::children::tests::Fixture,
        generation: CurrentGeneration,
    ) -> Self {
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
        let (signer, verifier) = signing_fixture(directory.path(), &origin).await;
        let router = router(
            generation,
            verifier,
            stores(None),
            crate::session::MailRoom::idle(),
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

    fn token(&self, operation: &str, scope: Scope, signed: &[u8]) -> String {
        let now = unix_seconds();
        let digest = <[u8; 32]>::from(<sha2::Sha256 as sha2::Digest>::digest(signed));
        self.signer
            .sign_http(&self.origin, operation, &scope, now..now + 15, Some(digest))
            .unwrap()
            .expose()
            .clone()
    }

    fn spawn_request(
        &self,
        scope: Scope,
        model: &str,
        body: &[u8],
        signed: &[u8],
    ) -> reqwest::RequestBuilder {
        self.client
            .post(format!("{}{SUBAGENTS_PATH}/{model}", self.origin))
            .bearer_auth(self.token(SPAWN_OPERATION, scope, signed))
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(body.to_vec())
    }

    pub(crate) async fn post(
        &self,
        scope: Scope,
        model: &str,
        body: &[u8],
        signed: &[u8],
    ) -> (u16, String) {
        let response = self
            .spawn_request(scope, model, body, signed)
            .send()
            .await
            .unwrap();
        (response.status().as_u16(), response.text().await.unwrap())
    }

    async fn traced_message(&self, scope: &Scope, id: &str, text: &str) -> (u16, String) {
        self.traced_body(scope, id, json!({"text":text})).await
    }

    async fn traced_body(&self, scope: &Scope, id: &str, body: serde_json::Value) -> (u16, String) {
        let bytes = serde_json::to_vec(&body).unwrap();
        let token = self.token(MESSAGE_OPERATION, scope.clone(), &bytes);
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("{MESSAGE_PATH}/{id}"))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .body(Body::from(bytes))
            .unwrap();
        let response = tower_service::Service::call(&mut self.router.clone(), request)
            .await
            .unwrap();
        (
            response.status().as_u16(),
            String::from_utf8(
                axum::body::to_bytes(response.into_body(), 8192)
                    .await
                    .unwrap()
                    .to_vec(),
            )
            .unwrap(),
        )
    }

    fn read_request(&self, scope: &Scope, body: serde_json::Value) -> reqwest::RequestBuilder {
        let bytes = serde_json::to_vec(&body).unwrap();
        self.client
            .post(format!("{}{LOGS_PATH}", self.origin))
            .bearer_auth(self.token(LOGS_OPERATION, scope.clone(), &bytes))
            .header("content-type", "application/json")
            .body(bytes)
    }

    async fn read(&self, scope: &Scope, body: serde_json::Value) -> (u16, String) {
        let response = self.read_request(scope, body).send().await.unwrap();
        (response.status().as_u16(), response.text().await.unwrap())
    }

    pub(crate) async fn message(
        &self,
        scope: &Scope,
        job: &str,
        body: serde_json::Value,
    ) -> (u16, String) {
        let bytes = serde_json::to_vec(&body).unwrap();
        let response = self
            .client
            .post(format!("{}{MESSAGE_PATH}/{job}", self.origin))
            .bearer_auth(self.token(MESSAGE_OPERATION, scope.clone(), &bytes))
            .header("content-type", "application/json")
            .body(bytes)
            .send()
            .await
            .unwrap();
        (response.status().as_u16(), response.text().await.unwrap())
    }

    async fn models(&self, mut scope: Scope) -> Vec<String> {
        scope.provider = Some("gateway-control".parse().unwrap());
        let now = unix_seconds();
        let token = self
            .signer
            .sign_http(&self.origin, MODELS_OPERATION, &scope, now..now + 15, None)
            .unwrap();
        let response = self
            .client
            .get(format!("{}{SUBAGENTS_PATH}", self.origin))
            .bearer_auth(token.expose())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let listing: serde_json::Value =
            serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        listing["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["name"].as_str().unwrap().to_owned())
            .collect()
    }

    async fn spawn(&self, scope: Scope, model: &str, task: &str) -> (u16, String) {
        let body = serde_json::to_vec(&json!({"task": task, "input": ""})).unwrap();
        self.post(scope, model, &body, &body).await
    }
}

fn parent_scope(agent: &str, parent: &crate::children::tests::Parent) -> Scope {
    crate::children::tests::scope_of(&local_claim(agent), "alice", &parent.invocation)
}

fn local_claim(agent: &str) -> dekopon_broker_protocol::Attestation {
    let mut chat =
        crate::children::tests::direct(if agent == "writer" { "second" } else { "first" });
    if agent == "reviewer" {
        chat.kind = ConversationKind::Channel;
    }
    crate::children::tests::claim(agent, ChatTransportKind::Local, chat, None)
}

#[tokio::test]
async fn control_posts_that_decode_a_body_require_strict_objects_even_for_patch_media() {
    use dekopon_broker_protocol::gateway_control::{
        MAIL_SEND_ACROSS_OPERATION, MAIL_SEND_OPERATION, MAIL_WHO_OPERATION,
    };

    let fixture = crate::children::tests::Fixture::new(false, vec![], 1).await;
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let sender = Scope {
        provider: Some("mail".parse().unwrap()),
        ..parent_scope("writer", &parent)
    };
    let text = r#"{"text":"first","text":"second"}"#;
    let send = r#"{"capability":"mail.send","method":"POST","url":"https://mail.example","headers":{"x":"a","x":"b"},"body":"hello"}"#;
    let who = format!(r#"{{"samePerson":{send},"across":{send}}}"#);
    for (operation, path, duplicate) in [
        (
            SPAWN_OPERATION,
            format!("{SUBAGENTS_PATH}/local-qwen"),
            r#"{"task":"a","task":"b","input":""}"#,
        ),
        (
            LOGS_OPERATION,
            LOGS_PATH.to_owned(),
            r#"{"view":"list","view":"list"}"#,
        ),
        (MESSAGE_OPERATION, format!("{MESSAGE_PATH}/s7"), text),
        (
            MAIL_SEND_OPERATION,
            format!("{MAIL_SEND_PATH}/reviewer"),
            text,
        ),
        (
            MAIL_SEND_ACROSS_OPERATION,
            format!("{MAIL_SEND_ACROSS_PATH}/reviewer@bob"),
            text,
        ),
        (MAIL_WHO_OPERATION, MAIL_WHO_PATH.to_owned(), &who),
    ] {
        for body in [duplicate, r#"["hello"]"#] {
            let response = listener
                .client
                .post(format!("{}{path}", listener.origin))
                .bearer_auth(listener.token(operation, sender.clone(), body.as_bytes()))
                .header(CONTENT_TYPE, "application/json-patch+json")
                .body(body.to_owned())
                .send()
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "{operation} {body}"
            );
        }
    }
}

#[tokio::test]
async fn the_spawn_command_accepts_the_same_effort_levels_as_the_listener() {
    dekopon_broker_host::enable_test_component_memoization();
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
    let parent = fixture.register(&local_claim("writer"), &tree);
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
                memory,
                secret_use,
                capability,
            } => {
                assert_eq!(memory, None);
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

fn bad_request(message: &str) -> Vec<u8> {
    let body = json!({"error":{"message":message}}).to_string();
    format!(
        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ).into_bytes()
}

fn unsupported_level() -> String {
    format!("unsupported\nlevel {}: choose medium", "€".repeat(1500))
}

#[tokio::test]
async fn pickup_keeps_the_saved_effort_and_suggests_switching_models_if_refused() {
    let vendor =
        dekopon_test_support::LoopbackServer::until_stopped(&bad_request(&unsupported_level()));
    let fixture = crate::children::tests::Fixture::with_vendor(&vendor.url()).await;
    fixture.broker.messaging.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let body = br#"{"task":"Review","input":"","effort":"max"}"#;
    let (status, spawn) = listener
        .post(parent.scope.clone(), "local-qwen", body, body)
        .await;
    assert_eq!(status, 502, "{spawn}");
    let (id, _) = helper_failure(&spawn);
    let (status, pickup) = listener
        .message(&parent.scope, id, json!({"text":"Finish"}))
        .await;
    assert_eq!(status, 502, "{pickup}");

    let requests = vendor.stop();
    assert_eq!(requests.len(), 2);
    for request in requests {
        let wire = std::str::from_utf8(&request).unwrap();
        let body = wire.split_once("\r\n\r\n").unwrap().1;
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap()["reasoning_effort"],
            "max"
        );
    }
    for line in [&spawn, &pickup] {
        assert!(line.len() <= 512);
        assert_eq!(line.lines().count(), 1);
        assert!(
            line.starts_with(&format!(
                "{id}: local-qwen failed at effort max: HTTP 400: unsupported level €"
            )),
            "{line}"
        );
    }
    assert!(spawn.ends_with("…; if that is about the level, try another or leave out --effort"));
    assert!(!pickup.contains("--effort"), "{pickup}");
    assert!(pickup.ends_with(&format!(
        "… — the same model keeps max. If the level is the problem and another model is allowed, try `dekopon agent message {id} --model NAME 'Finish'`."
    )), "{pickup}");
}

#[tokio::test]
async fn each_spawn_sends_and_reports_its_own_effort_and_only_an_override_gets_advice() {
    use dekopon_test_support::{CaptureLayer, LoopbackServer, Record};
    use tracing_subscriber::prelude::*;

    let diagnostic = unsupported_level();
    let vendor = LoopbackServer::sequence([
        bad_request("task\n too\tlong"),
        bad_request(&diagnostic),
        bad_request("task too long"),
    ]);
    let fixture = crate::children::tests::Fixture::with_vendor(&vendor.url()).await;
    fixture
        .broker
        .messaging
        .store(true, std::sync::atomic::Ordering::Release);
    fixture.broker.logs.store(true, Ordering::Release);
    let capture = CaptureLayer::new();
    let _subscriber = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let scope = parent_scope("writer", &parent);
    let advice = "; if that is about the level, try another or leave out --effort";
    for effort in ["none", "max"] {
        let body =
            serde_json::to_vec(&json!({"task":"review", "input":"", "effort":effort})).unwrap();
        let (status, line) = listener
            .post(scope.clone(), "local-qwen", &body, &body)
            .await;
        assert_eq!(status, 502, "{line}");
        assert!(line.len() <= 512);
        let (id, line) = helper_failure(&line);
        let (status, log) = listener.read(&scope, json!({"view":"logs","id":id})).await;
        assert_eq!(status, 200, "{log}");
        assert!(log.contains("failed after"), "{log}");
        if effort == "none" {
            assert_eq!(
                line,
                format!("local-qwen failed at effort none: HTTP 400: task too long{advice}")
            );
        } else {
            assert!(log.ends_with(&diagnostic), "{log}");
            assert!(line.len() <= 512);
            assert_eq!(line.lines().count(), 1);
            assert!(
                line.starts_with("local-qwen failed at effort max: HTTP 400: unsupported level €")
            );
            assert!(line.ends_with(&format!("…{advice}")));
        }
    }
    let (status, line) = listener.spawn(scope, "local-qwen", "review").await;
    assert_eq!(status, 502);
    assert_eq!(
        helper_failure(&line).1,
        "model request failed: HTTP 400: task too long"
    );
    let runs = fixture.call(&parent).origin.notes.lock().runs.snapshot();
    let line = runs[1].to_string();
    let id = &runs[1].details.id;
    assert_eq!(line.lines().count(), 1);
    assert!(
        line.starts_with(&format!("[{id} failed: unsupported level €")),
        "{line}"
    );
    assert!(line.contains("… · local-qwen max · "), "{line}");
    assert!(
        line.ends_with(&format!(
            r#"tokens unknown · dekopon agent message {id} "..." goes on from here]"#
        )),
        "{line}"
    );
    assert!(runs[2].to_string().contains(" · local-qwen medium · "));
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
    let charges = capture.events_where("meter", &[("message", "model.call.charged")]);
    for efforts in [
        spans
            .map(|r| r.field("gen_ai.request.reasoning.level"))
            .collect::<Vec<_>>(),
        charges.iter().map(|r| r.field("model.effort")).collect(),
    ] {
        assert_eq!(efforts, expected.map(Some));
    }
}

const NO_LIST: &str = "Do the work yourself or ask for another model.";
const LIST: &str = "run `dekopon agent models` to see what you can use";

#[tokio::test(flavor = "multi_thread")]
async fn listing_needs_its_own_empty_signed_get_and_a_live_call() {
    use dekopon_model_token_governor::{Budget, MeterSpec, Tokens, UnixMillis};
    let now = UnixMillis::now();
    let agent = "reviewer".parse::<dekopon_core::AgentId>().unwrap();
    let budget = Budget::new(
        agent,
        Some(["second-model".to_owned()].into()),
        &[MeterSpec::Rolling {
            limit: Tokens(1_000_000),
            period: Duration::from_secs(5 * 3600),
        }],
        now,
    );
    let fixture = crate::children::tests::Fixture::new(false, vec![budget], 1).await;
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let reviewer = fixture.register(&local_claim("reviewer"), &tree);
    let mut scope = parent_scope("reviewer", &reviewer);
    scope.provider = Some("gateway-control".parse().unwrap());
    let url = format!("{}{SUBAGENTS_PATH}", listener.origin);
    let request = |method, operation: &str, hash| {
        let now = unix_seconds();
        let signed = listener
            .signer
            .sign_http(&listener.origin, operation, &scope, now..now + 15, hash)
            .unwrap();
        listener
            .client
            .request(method, &url)
            .bearer_auth(signed.expose())
    };
    let get = || request(Method::GET, MODELS_OPERATION, None);
    for (request, expected) in [
        (
            request(Method::GET, SPAWN_OPERATION, None),
            StatusCode::UNAUTHORIZED,
        ),
        (
            request(Method::GET, MODELS_OPERATION, Some([1; 32])),
            StatusCode::UNAUTHORIZED,
        ),
        (
            request(Method::POST, MODELS_OPERATION, None),
            StatusCode::METHOD_NOT_ALLOWED,
        ),
        (
            request(Method::HEAD, MODELS_OPERATION, None),
            StatusCode::BAD_REQUEST,
        ),
        (get().body("unexpected"), StatusCode::BAD_REQUEST),
        (get().query(&[("foo", "bar")]), StatusCode::BAD_REQUEST),
    ] {
        assert_eq!(request.send().await.unwrap().status(), expected);
    }
    let response = get().send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let listing: serde_json::Value =
        serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    assert_eq!(
        listing,
        json!({"you": null, "models": [
            {"name":"second-model","upstream":"qwen3","description":"quick lookups"}
        ]})
    );
    for name in ["local-qwen", "missing-model"] {
        let (status, reason) = listener.spawn(scope.clone(), name, "say hi").await;
        let (expected, prefix) = if name == "local-qwen" {
            (409, "unbudgeted")
        } else {
            (404, "unknown")
        };
        assert_eq!(status, expected);
        assert_eq!(reason, format!("{prefix} model {name}. {NO_LIST}"));
    }
    for model in listing["models"].as_array().unwrap() {
        assert_eq!(
            listener
                .spawn(scope.clone(), model["name"].as_str().unwrap(), "say hi")
                .await,
            (200, "child answer".to_owned())
        );
    }
    assert!(openapi()["paths"][SUBAGENTS_PATH]["get"]["responses"]["200"]["content"]["application/json"]["schema"]["properties"]["models"].is_object());
    std::fs::remove_file(&fixture.broker.socket).unwrap();
    let unasked = get().send().await.unwrap();
    assert_eq!(unasked.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        unasked.text().await.unwrap(),
        "the models you can start could not be checked; try again later"
    );
    drop(reviewer);
    let missing = get().send().await.unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        missing.text().await.unwrap(),
        "list models from a turn or a job"
    );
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
    let writer = fixture.register(&local_claim("writer"), &long);
    let reviewer = fixture.register(&local_claim("reviewer"), &long);
    let late = fixture.register(&local_claim("writer"), &short);
    let writer_scope = parent_scope("writer", &writer);

    assert_eq!(
        subagents
            .spawn(writer_scope.clone(), "local-qwen", "say hi")
            .await,
        (200, "child answer".to_owned())
    );
    for (model, reason) in [
        ("missing-model", "unknown model missing-model"),
        ("local%2Dqwen", "unknown model"),
    ] {
        assert_eq!(
            subagents.spawn(writer_scope.clone(), model, "say hi").await,
            (404, format!("{reason}. {NO_LIST}"))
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
            (404, "spawn a subagent from a turn or a job".to_owned())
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
        (409, format!("unbudgeted model second-model. {NO_LIST}"))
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
    let token = subagents.token(SPAWN_OPERATION, writer_scope, &oversized);
    let request = Request::builder()
        .method(Method::POST)
        .uri(format!("{SUBAGENTS_PATH}/local-qwen"))
        .header(AUTHORIZATION, format!("Bearer {token}"))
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
    let writer = fixture.register(&local_claim("writer"), &tree);
    let scope = parent_scope("writer", &writer);

    let waiting = subagents.spawn(scope.clone(), "local-qwen", "[wait]");
    let refused = async {
        fixture.script.entered().await;
        let refused = subagents.spawn(scope.clone(), "local-qwen", "say hi").await;
        cancel.cancel();
        refused
    };
    let (waiting, refused) = tokio::join!(waiting, refused);

    assert_eq!(refused, (429, "the gateway has no room for another subagent right now, so this one didn't start. `jobs` shows your background work".to_owned()));
    assert_eq!(waiting, (502, "cancelled".to_owned()));
}

#[tokio::test]
async fn check_and_control_start_accept_an_issuer_path_without_contacting_the_key_list() {
    let directory = crate::tests::catalog_root();
    let root = directory.path();
    let tls = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    std::fs::write(root.join("cert.pem"), tls.cert.pem()).unwrap();
    std::fs::write(root.join("key.pem"), tls.signing_key.serialize_pem()).unwrap();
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
            stores(None),
            crate::session::MailRoom::idle(),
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

#[tokio::test]
async fn a_second_verification_waits_for_and_reuses_the_jwks_fetch() {
    use dekopon_test_support::{CaptureLayer, Record};
    use tokio::io::AsyncWriteExt as _;
    use tracing_subscriber::prelude::*;

    let directory = tempfile::tempdir().unwrap();
    let (signer, _) = signing_fixture(directory.path(), AUDIENCE).await;
    let keys = std::fs::read_to_string(directory.path().join("jwks.json")).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/keys", listener.local_addr().unwrap());
    let verifier = Verifier::new(
        ISSUER.to_owned(),
        AUDIENCE.to_owned(),
        PublishedKeys::new(Location::parse(&url).unwrap(), reqwest::Client::new()),
    );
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
    drop(dekopon_concurrency::report());
    let capture = CaptureLayer::new();
    let _subscriber = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let second = async {
        let (mut stream, _) = listener.accept().await.unwrap();
        drop(listener);
        let (path, _, _) = crate::tests::read_http_request_parts(&mut stream)
            .await
            .unwrap();
        assert_eq!(path, "/keys");
        let respond = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{keys}",
                keys.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        };
        tokio::join!(biased; verify(), respond).0
    };
    let (first, second) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(verify(), second)
    })
    .await
    .unwrap();
    assert_eq!(first.unwrap().expires_at, now + 15);
    assert_eq!(second.unwrap().expires_at, now + 15);
    let records = capture.records();
    let waits: Vec<_> = records
        .iter()
        .filter(|r| {
            matches!(
                r,
                Record::Span {
                    name: "sync.wait",
                    ..
                }
            ) && r.field("sync.name") == Some("jwks.refresh")
        })
        .collect();
    if tracing::level_filters::STATIC_MAX_LEVEL == tracing::level_filters::LevelFilter::TRACE {
        assert_eq!(waits.len(), 1);
        assert_eq!(waits[0].field("sync.kind"), Some("async_mutex"));
        let holder = waits[0].field("sync.blocked_by").unwrap();
        assert!(holder.contains("gateway_control/jwks.rs:"));
        assert_ne!(waits[0].field("sync.site"), Some(holder));
    } else {
        assert!(waits.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn verification_keeps_the_last_list_through_outages_and_honors_removal() {
    use tracing_subscriber::layer::SubscriberExt as _;

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let (signer, gateway) = signing_fixture(root, AUDIENCE).await;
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
    let verify = || gateway.verify_http(token.expose(), INSPECT_OPERATION, RequestBody::Empty);
    std::fs::write(&path, br#"{"keys":[]}"#).unwrap();
    assert_eq!(verify().await.err(), Some(Refusal::UnknownKey));
    key_list(root);
    assert_eq!(verify().await.err(), Some(Refusal::UnknownKey));
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(verify().await.unwrap().expires_at, now + 15);
    let offline = root.join("offline");
    std::fs::rename(&path, &offline).unwrap();
    assert_eq!(
        verifier(&path, AUDIENCE)
            .verify_http(token.expose(), INSPECT_OPERATION, RequestBody::Empty)
            .await
            .err(),
        Some(Refusal::Unreachable)
    );

    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let events = |name: &str| {
        capture.events_where(
            "dekopon_broker_protocol::gateway_control::jwks",
            &[("message", name)],
        )
    };
    tokio::time::advance(Duration::from_secs(299)).await;
    assert!(verify().await.is_ok());
    assert!(events("gateway.control.jwks.outage").is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(verify().await.is_ok());
    let outage = events("gateway.control.jwks.outage");
    assert_eq!(outage.len(), 1);
    assert_eq!(outage[0].field("error.type"), Some("jwks-unreachable"));
    assert_eq!(outage[0].field("jwks.age_seconds"), Some("300"));

    std::fs::write(&path, br#"{"keys":[]}"#).unwrap();
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(verify().await.is_ok());
    assert!(events("gateway.control.jwks.recovered").is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(verify().await.err(), Some(Refusal::UnknownKey));
    assert_eq!(verify().await.err(), Some(Refusal::UnknownKey));
    assert_eq!(events("gateway.control.jwks.recovered").len(), 1);
    std::fs::rename(&path, root.join("removed")).unwrap();
    tokio::time::advance(Duration::from_secs(300)).await;
    assert_eq!(verify().await.err(), Some(Refusal::UnknownKey));
    assert_eq!(events("gateway.control.jwks.outage").len(), 2);
    std::fs::rename(offline, &path).unwrap();
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(verify().await.is_ok());
    assert_eq!(events("gateway.control.jwks.recovered").len(), 2);
}

#[tokio::test]
async fn verification_distinguishes_bad_signatures_issuers_times_and_digests() {
    let directory = tempfile::tempdir().unwrap();
    let (key, verifier) = signing_fixture(directory.path(), AUDIENCE).await;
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

#[tokio::test(flavor = "multi_thread")]
async fn a_signed_message_needs_its_owners_call_and_a_steer_interrupts_only_its_target() {
    let (job, parent) = crate::jobs::tests::Job::with_call().await;
    job.fixture.broker.messaging.store(true, Ordering::SeqCst);
    let listener = Subagents::serve(&job.fixture).await;
    let script = &job.fixture.script;
    let (reply, ()) = tokio::join!(
        listener.spawn(parent.clone(), "local-qwen", "[wait]"),
        async {
            script.entered().await;
            let id = job.fixture.call_id(&parent);
            let message = json!({"text":"first"});
            for foreign in [
                Scope {
                    subject: "drn:slack:user:t0123abc:u0other".parse().unwrap(),
                    ..parent.clone()
                },
                Scope {
                    transport: "elsewhere".parse().unwrap(),
                    ..parent.clone()
                },
                scope("writer", "elsewhere"),
            ] {
                assert_eq!(
                    listener.message(&foreign, &id, message.clone()).await.0,
                    404
                );
                assert_eq!(listener.message(&foreign, "1", message.clone()).await,
                (400, "use `dekopon agent message s7 \"...\"` with the ID from `jobs` or the question, or use `parent`".into()));
            }
            assert_eq!(listener.message(&parent, &id, message).await.0, 200);
            assert_eq!(
                listener
                    .message(&parent, &id, json!({"text":"wrap it up","steer":true}))
                    .await
                    .0,
                200
            );
        }
    );
    assert_eq!(reply, (200, "child answer".into()));
    assert!(script.stopped());
    {
        let prompts = script.prompts.lock();
        assert_eq!(prompts.len(), 2);
        let first = prompts[1].find(r"]\nfirst").unwrap();
        let second = prompts[1].find(r"]\nwrap it up").unwrap();
        assert!(first < second);
    }
    job.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_racing_the_final_reply_is_read_or_refused() {
    let (job, parent) = crate::jobs::tests::Job::with_call().await;
    job.fixture.broker.messaging.store(true, Ordering::SeqCst);
    let listener = Subagents::serve(&job.fixture).await;
    let script = &job.fixture.script;
    let (reply, (status, line)) = tokio::join!(
        listener.spawn(parent.clone(), "local-qwen", "[pause]"),
        async {
            script.entered().await;
            let id = job.fixture.call_id(&parent);
            let (result, ()) = tokio::join!(
                listener.message(&parent, &id, json!({"text":"race", "steer":true})),
                async {
                    script.release.notify_one();
                }
            );
            result
        }
    );
    match status {
        200 => {
            assert_eq!(reply, (200, "first\n\nchild answer".into()));
            assert!(script.prompts.lock()[1].contains(r"]\nrace"));
        }
        400 | 409 => {
            assert_eq!(reply, (200, "first".into()));
            assert_eq!(script.prompts.lock().len(), 1);
            assert_eq!(
                line,
                if status == 400 {
                    "the subagent has stopped. Send the message without --steer"
                } else {
                    "the subagent is finishing. Send the message again when it ends"
                }
            );
        }
        _ => panic!("unexpected reply {status} {line}"),
    }
    job.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn obsolete_addresses_never_deliver_and_a_full_mailbox_does_not_block_its_sibling() {
    let (job, parent) = crate::jobs::tests::Job::with_call().await;
    job.fixture.broker.messaging.store(true, Ordering::SeqCst);
    let listener = Subagents::serve(&job.fixture).await;
    let script = &job.fixture.script;
    let (first, second) = tokio::join!(
        listener.spawn(parent.clone(), "local-qwen", "[pause] docs"),
        async {
            script.entered().await;
            let first = job.fixture.call_id(&parent);
            let (second, ()) = tokio::join!(
                listener.spawn(parent.clone(), "second-model", "[pause] tests"),
                async {
                    script.entered().await;
                    let second = job.fixture.call_id(&parent);
                    assert_ne!(first, second);
                    for (to, reason) in [
                        ("1", format!("job 1 has {first} \"[pause] docs\" and {second} \"[pause] tests\"; message one by its ID")),
                        ("3", "use `dekopon agent message s7 \"...\"` with a subagent ID from `jobs` or the question".to_owned()),
                        ("3.1", "use `dekopon agent message s7 \"...\"` with the ID from `jobs` or the question, or use `parent`".to_owned()),
                        ("0", "to ask the agent that started you, use `dekopon agent message parent \"...\"`".to_owned()),
                    ] {
                        assert_eq!(listener.message(&parent, to, json!({"text":"obsolete"})).await, (400, reason));
                    }
                    for _ in 0..crate::session::MAILBOX_CAPACITY {
                        assert_eq!(
                            listener
                                .message(&parent, &first, json!({"text":"queued"}))
                                .await
                                .0,
                            200
                        );
                    }
                    assert_eq!(listener.message(&parent, &first, json!({"text":"full"})).await,
                        (429, "the subagent has no room for another message. Try again after its next step".into()));
                    assert_eq!(
                        listener
                            .message(&parent, &second, json!({"text":"other"}))
                            .await
                            .0,
                        200
                    );
                    script.release.notify_waiters();
                }
            );
            second
        }
    );
    assert_eq!(first, (200, "first\n\nchild answer".into()));
    assert_eq!(second, first);
    {
        let prompts = script.prompts.lock();
        assert_eq!(prompts.len(), 4);
        for prompt in &prompts[2..] {
            assert!(!prompt.contains("obsolete"));
            assert_eq!(
                prompt.contains(r"]\nqueued"),
                prompt.contains("[pause] docs")
            );
            assert_eq!(
                prompt.contains(r"]\nother"),
                prompt.contains("[pause] tests")
            );
        }
    }
    job.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_reports_where_it_landed_and_each_dead_end_is_refused() {
    use crate::jobs::Landed;
    use crate::transport::MessageId;

    let waiting =
        "the script that started you is waiting for you to finish; put this in your final answer";
    let busy = "your parent agent is not taking messages now; put this in your final answer";
    let hint =
        r#"use `dekopon agent message s7 "..."` with a subagent ID from `jobs` or the question"#;
    let nobody = "no agent started you; use a subagent ID from jobs";
    let (job, parent) = crate::jobs::tests::Job::with_call().await;
    let mut questions = job.fixture.children.jobs.take_notices();
    let listener = Subagents::serve(&job.fixture).await;
    let ask = json!({"text":"which release?"});
    let child = job.fixture.subagent_of(&parent);
    let nested = job.fixture.subagent_of(&child.scope);
    let tree = job.fixture.tree(Duration::from_secs(60));
    let turn = job.fixture.register(&local_claim("writer"), &tree);
    let foreground = job.fixture.subagent_of(&turn.scope);

    for (landed, report) in [
        (
            Landed::NextStep,
            "question queued for your parent agent's next step (after any running script ends). If you finish before your parent reads it, the question is withdrawn. Put anything unresolved in your final answer.",
        ),
        (
            Landed::NextTurn,
            "question queued for your parent agent's next turn. If you finish before your parent reads it, the question is withdrawn. Put anything unresolved in your final answer.",
        ),
        (
            Landed::NewTurn,
            "your parent agent is starting a turn with this",
        ),
    ] {
        let (reply, ()) = tokio::join!(
            listener.message(&child.scope, "parent", ask.clone()),
            async {
                let question = questions.question().await;
                assert_eq!(question.message.text, "which release?");
                assert_eq!(question.message.subject.name(), &child.scope.subject);
                assert!(matches!(
                    &question.message.message_id,
                    MessageId::Subagent { asker, agent, .. }
                        if asker.job().get() == 1 && *agent == child.scope.agent
                ));
                question.landed.send(landed).unwrap();
            }
        );
        assert_eq!(reply, (200, report.to_owned()));
    }
    let (reply, ()) = tokio::join!(
        listener.message(&child.scope, "parent", ask.clone()),
        async {
            drop(questions.question().await);
        }
    );
    assert_eq!(reply, (429, busy.to_owned()));

    let steer = json!({"text":"which release?", "steer":true});
    for (sender, to, body, status, reason) in [
        (
            &child.scope,
            "parent",
            &steer,
            400,
            "--steer reaches only a subagent; send this to parent without it",
        ),
        (
            &child.scope,
            "parent",
            &json!({"text":" "}),
            400,
            "the message is empty; include text after the target",
        ),
        (&child.scope, "1", &ask, 400, hint),
        (&nested.scope, "parent", &ask, 409, waiting),
        (&nested.scope, "parent", &steer, 409, waiting),
        (&nested.scope, "1", &ask, 400, hint),
        (&foreground.scope, "parent", &ask, 409, waiting),
        (&turn.scope, "parent", &ask, 404, nobody),
        (&parent, "parent", &ask, 404, nobody),
        (&scope("writer", "second"), "parent", &ask, 404, nobody),
    ] {
        assert_eq!(
            listener.message(sender, to, body.clone()).await,
            (status, reason.to_owned())
        );
    }
    job.while_waited_for(async {
        for (to, status, reason) in [("parent", 409, waiting), ("1", 400, hint)] {
            assert_eq!(
                listener.message(&child.scope, to, ask.clone()).await,
                (status, reason.to_owned())
            );
        }
    })
    .await;
    assert!(questions.try_recv().is_err());
    drop(questions);
    assert_eq!(
        listener.message(&child.scope, "parent", ask).await,
        (429, busy.to_owned())
    );
    job.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ended_subagent_takes_its_question_with_it_and_its_answer_reaches_no_other() {
    use crate::transport::MessageId;

    let (job, parent) = crate::jobs::tests::Job::with_call().await;
    let mut questions = job.fixture.children.jobs.take_notices();
    let listener = Subagents::serve(&job.fixture).await;
    let (first, second) = (
        job.fixture.subagent_of(&parent),
        job.fixture.subagent_of(&parent),
    );
    let mut asked = Vec::new();
    for child in [&first, &second] {
        let ask = json!({"text":"which release?"});
        let (reply, question) =
            tokio::join!(listener.message(&child.scope, "parent", ask), async {
                let question = questions.question().await;
                question.landed.send(crate::jobs::Landed::NextTurn).unwrap();
                question.message.message_id
            });
        assert_eq!(reply.0, 200);
        asked.push(question);
    }
    let [first_id, second_id] = [0, 1].map(|index| {
        let MessageId::Subagent { asker, .. } = &asked[index] else {
            panic!("{} is not a question", asked[index])
        };
        *asker
    });
    assert_ne!(first_id, second_id);
    let withdrawn = || asked.iter().map(|id| id.withdrawn()).collect::<Vec<_>>();
    assert_eq!(withdrawn(), [false, false]);
    drop(first);
    assert_eq!(withdrawn(), [true, false]);

    let answer = json!({"text":"r-7313"});
    assert_eq!(
        listener
            .message(&parent, &first_id.to_string(), answer)
            .await
            .0,
        404
    );
    assert!(!asked[1].withdrawn());
    drop(second);
    job.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_send_is_recorded_with_who_sent_it_and_why_it_was_refused() {
    use crate::tests::{Messages, attribute, exporting_provider};
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    const TEXT: &str = "marker-7f3a";
    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("message-test")))
        .set_default();
    let (job, parent) = crate::jobs::tests::Job::with_call().await;
    let mut questions = job.fixture.children.jobs.take_notices();
    let listener = Subagents::serve(&job.fixture).await;
    let tree = job.fixture.tree(Duration::from_secs(60));
    let turn = job.fixture.register(&local_claim("writer"), &tree);
    let foreground = job.fixture.subagent_of(&turn.scope);
    let [first, second] = [(); 2].map(|()| job.fixture.subagent_of(&parent));
    let nested = job.fixture.subagent_of(&first.scope);
    let Some(crate::calls::Caller::Subagent(crate::calls::Parent::Free(first_id))) = job
        .fixture
        .live
        .parent(&first.scope)
        .map(|call| call.origin.caller)
    else {
        panic!("a job's subagent has a number")
    };
    let first_address = first_id.to_string();

    let next = json!({ "text": TEXT });
    let steer = json!({"text": TEXT, "steer": true});
    let long = json!({"text": TEXT.repeat(800)});
    let blank = json!({"text": " "});
    let quoted_back = json!({"text": TEXT, "steer": TEXT});
    let cases = [
        (&first.scope, "parent", &next, "accepted"),
        (&first.scope, "parent", &steer, "steered-parent"),
        (&first.scope, "1", &next, "invalid-address"),
        (&nested.scope, "parent", &next, "parent-waiting"),
        (&nested.scope, "1", &next, "invalid-address"),
        (&foreground.scope, "parent", &next, "parent-waiting"),
        (&parent, "parent", &next, "no-parent"),
        (&parent, "7", &next, "invalid-address"),
        (&parent, "s7", &next, "unavailable"),
        (&parent, "s7", &blank, "missing-text"),
        (&parent, "1", &long, "too-long"),
        (&parent, "1", &quoted_back, "invalid-body"),
        (&parent, TEXT, &next, "invalid-address"),
    ];
    for (sender, address, body, outcome) in cases {
        let bytes = serde_json::to_vec(body).unwrap();
        let token = listener.token(MESSAGE_OPERATION, sender.clone(), &bytes);
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("{MESSAGE_PATH}/{address}"))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header(axum::http::header::CONTENT_TYPE, "application/json")
            .header(
                "traceparent",
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            )
            .body(Body::from(bytes))
            .unwrap();
        let mut router = listener.router.clone();
        let answer = async {
            if (address, outcome) == ("parent", "accepted") {
                let question = questions.question().await;
                question.landed.send(crate::jobs::Landed::NewTurn).unwrap();
            }
        };
        let (response, ()) =
            tokio::join!(tower_service::Service::call(&mut router, request), answer);
        assert_eq!(
            response.unwrap().status().is_success(),
            outcome == "accepted",
            "{address} {outcome}"
        );
    }
    drop((nested, first, second));
    provider.force_flush().unwrap();

    let messages = Messages::of(std::mem::take(&mut *exported.0.lock()));
    let recorded: Vec<_> = messages
        .sends()
        .into_iter()
        .map(|send| {
            assert_eq!(
                send.span_context.trace_id().to_string(),
                "0af7651916cd43dd8448eb211c80319c"
            );
            assert_eq!(send.parent_span_id.to_string(), "b7ad6b7169203331");
            assert_eq!(attribute(send, "agent.message.route").unwrap(), "live");
            [
                "agent.message.from",
                "agent.message.to",
                "agent.message.bytes",
                "agent.message.steer",
                "agent.message.receivers",
                "agent.message.outcome",
            ]
            .map(|name| attribute(send, name).unwrap_or_default())
        })
        .collect();
    let asker = first_address.as_str();
    assert_eq!(
        recorded,
        [
            [asker, "parent", "11", "false", "1", "accepted"],
            [asker, "parent", "11", "true", "0", "steered-parent"],
            [asker, "job 1", "11", "false", "0", "invalid-address"],
            ["job 1", "parent", "11", "false", "0", "parent-waiting"],
            ["job 1", "job 1", "11", "false", "0", "invalid-address"],
            ["", "parent", "11", "false", "0", "parent-waiting"],
            ["job 1", "parent", "11", "false", "0", "no-parent"],
            ["job 1", "job 7", "11", "false", "0", "invalid-address"],
            ["job 1", "s7", "11", "false", "0", "unavailable"],
            ["job 1", "s7", "1", "false", "0", "missing-text"],
            ["job 1", "job 1", "8800", "false", "0", "too-long"],
            ["job 1", "job 1", "", "", "0", "invalid-body"],
            ["job 1", "", "", "", "0", "invalid-address"],
        ]
    );
    for send in messages.sends() {
        assert_eq!(messages.reads(send), []);
    }
    messages.assert_leave_out(TEXT);
    job.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_after_the_invitation_ends_is_refused() {
    let (job, parent, withdraw) = crate::jobs::tests::Job::invited().await;
    let listener = Subagents::serve(&job.fixture).await;
    let child = job.fixture.subagent_of(&parent);
    withdraw.cancel();
    assert_eq!(
        listener
            .message(&child.scope, "parent", json!({"text":"which release?"}))
            .await,
        (
            403,
            "the invitation your parent agent worked under has ended; put this in your final answer"
                .to_owned()
        )
    );
    job.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_opening_note_offers_a_question_only_while_an_answer_can_come() {
    let (job, parent) = crate::jobs::tests::Job::with_call().await;
    let listener = Subagents::serve(&job.fixture).await;
    let child = job.fixture.subagent_of(&parent);
    let tree = job.fixture.tree(Duration::from_secs(60));
    let turn = job.fixture.register(&local_claim("writer"), &tree);
    let offered = async |sender: &Scope| {
        assert_eq!(
            listener.spawn(sender.clone(), "local-qwen", "say hi").await,
            (200, "child answer".to_owned())
        );
        let prompts = job.fixture.script.prompts.lock();
        prompts
            .last()
            .unwrap()
            .contains("dekopon agent message parent")
    };
    assert!(!offered(&parent).await, "without the capability");
    let messaging = &job.fixture.broker.messaging;
    messaging.store(true, Ordering::SeqCst);
    assert!(offered(&parent).await);
    assert!(!offered(&turn.scope).await, "a turn waits in its script");
    assert!(
        !offered(&child.scope).await,
        "a subagent waits in its script"
    );
    assert!(
        !job.while_waited_for(offered(&parent)).await,
        "a script waits for the job"
    );
    let call = job.fixture.live.parent(&parent).unwrap();
    while call.tree.calls().charge().is_ok() {}
    assert!(!offered(&parent).await, "no call is left to ask with");
    job.stop().await;
}

#[tokio::test]
async fn a_message_requires_its_own_signature_one_target_and_bounded_json_text() {
    let fixture = crate::children::tests::Fixture::new(false, vec![], 1).await;
    let listener = Subagents::serve(&fixture).await;
    let sender = scope("writer", "second");
    let valid = br#"{"text":"hello"}"#;
    for (operation, signed, body, status) in [
        (SPAWN_OPERATION, valid.as_slice(), valid.as_slice(), 401),
        (MESSAGE_OPERATION, b"{}", valid, 401),
        (
            MESSAGE_OPERATION,
            br#"{"text":"a","text":"b"}"#,
            br#"{"text":"a","text":"b"}"#,
            400,
        ),
    ] {
        let result = listener
            .client
            .post(format!("{}{MESSAGE_PATH}/s7", listener.origin))
            .bearer_auth(listener.token(operation, sender.clone(), signed))
            .body(body.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(result.status().as_u16(), status);
    }
    for id in [
        "s", "s0", "s01", "s+1", "s3.1", "00", "01", "%30", "%31", "+1", "invalid", "0.1", "1.",
        ".1", "1.0", "1.01", "1.1.1",
    ] {
        assert_eq!(
            listener
                .message(&sender, id, json!({"text":"test"}))
                .await
                .0,
            400
        );
    }
    for body in [
        json!({"text":" \t"}),
        json!({"text":"hi","steer":"true"}),
        json!({"text":"hi","job":2}),
        json!(["text", true]),
    ] {
        assert_eq!(listener.message(&sender, "s7", body).await.0, 400);
    }
    let escaped = "\"".repeat(4095);
    assert_eq!(
        listener
            .message(&sender, "s7", json!({"text":escaped}))
            .await
            .0,
        404
    );
    assert_eq!(
        listener
            .message(&sender, "s7", json!({"text":escaped + "a"}))
            .await,
        (
            400,
            "the message is over 8192 bytes as JSON; shorten it".into()
        )
    );
    let api = openapi();
    let post = &api["paths"][format!("{MESSAGE_PATH}/{{job}}")]["post"];
    assert_eq!(
        post["requestBody"]["content"]["application/json"]["schema"]["properties"]["steer"]["type"],
        "boolean"
    );
    assert!(post["responses"]["429"].is_object());
}

fn helper_failure(line: &str) -> (&str, &str) {
    let (id, reason) = line.split_once(": ").unwrap();
    assert!(id.strip_prefix('s').unwrap().parse::<u64>().unwrap() > 0);
    (id, reason)
}

#[tokio::test(flavor = "multi_thread")]
async fn pickup_after_retries_keeps_the_exact_request_and_never_replays_commands() {
    use crate::tests::failover::{answer_events, dropped_after};
    let dropped = dropped_after(&answer_events("discard this partial stream"));
    pickup_after_settled_calls([dropped.clone(), dropped]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pickup_after_an_empty_completion_keeps_one_read_and_one_create() {
    let reason = pickup_after_settled_calls([crate::tests::failover::streamed("")]).await;
    assert_eq!(
        reason,
        "model returned neither tool calls nor a final answer"
    );
}

async fn pickup_after_settled_calls<const N: usize>(failures: [Vec<u8>; N]) -> String {
    use crate::tests::failover::{answer_events, streamed};
    use dekopon_broker_protocol::{Arg, BrokerRequest};
    use dekopon_test_support::LoopbackServer;

    let call = |index, id: &str, script: &str| {
        json!({
            "index":index, "id":id, "type":"function",
            "function":{"name":"bash","arguments":json!({"command":script}).to_string()}
        })
    };
    let calls = [
        call(0, "read-7", "probe read"),
        call(
            1,
            "post-8",
            "probe create 'test comment'; echo issue >&2; false",
        ),
        call(
            2,
            "large-9",
            r#"awk 'BEGIN { for (i=0; i<300; i++) printf "%01023d\n", i }'"#,
        ),
    ];
    let delta = json!({"choices":[{"delta":{"content":"checking now", "tool_calls":calls}}]});
    let vendor = LoopbackServer::sequence(
        [streamed(&format!("data: {delta}\n\n"))]
            .into_iter()
            .chain(failures)
            .chain([streamed(&answer_events("value-9572, comment 81"))]),
    );
    let fixture = crate::children::tests::Fixture::with_vendor(&vendor.url()).await;
    fixture.broker.messaging.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let body = br#"{"task":"Review this","input":"piped lines","effort":"high"}"#;
    let (status, line) = listener
        .post(parent.scope.clone(), "local-qwen", body, body)
        .await;
    assert_eq!(status, 502, "{line}");
    let (id, reason) = helper_failure(&line);
    assert!(!line.contains("value-9572") && !line.contains("discard this"));
    assert_eq!(
        listener
            .message(&parent.scope, id, json!({"text":"Finish."}))
            .await,
        (200, "value-9572, comment 81".into())
    );
    let requests: Vec<serde_json::Value> = (0..N + 2)
        .map(|_| {
            let wire = vendor.request_text();
            serde_json::from_str(wire.split_once("\r\n\r\n").unwrap().1).unwrap()
        })
        .collect();
    vendor.join();
    let mut expected = requests[1].clone();
    for retry in &requests[2..=N] {
        assert_eq!(retry, &expected);
    }
    assert_eq!(expected["reasoning_effort"], "high");
    assert_eq!(expected["tools"], requests[0]["tools"]);
    let messages = expected["messages"].as_array_mut().unwrap();
    let opening = requests[0]["messages"].as_array().unwrap();
    assert_eq!(&messages[..opening.len()], opening);
    assert!(
        opening.last().unwrap()["content"]
            .as_str()
            .unwrap()
            .contains("Review this\n\n[gateway: input]\npiped lines")
    );
    let tail = &messages[opening.len()..];
    assert_eq!(tail.len(), 4);
    assert_eq!(tail[0]["content"], "checking now");
    for (i, mut call) in calls.into_iter().enumerate() {
        call.as_object_mut().unwrap().remove("index");
        assert_eq!(tail[0]["tool_calls"][i], call);
        assert_eq!(tail[i + 1]["tool_call_id"], call["id"]);
    }
    assert_eq!(tail[1]["content"], "value-9572\n[exit code: 0]");
    assert_eq!(tail[2]["content"], "comment 81\nissue\n[exit code: 1]");
    let clipped = tail[3]["content"].as_str().unwrap();
    assert!(
        clipped.contains("[incomplete: ")
            && clipped.contains("307,200 bytes, 300 lines")
            && clipped.ends_with("[exit code: 0]"),
        "{}",
        &clipped[clipped.len().saturating_sub(400)..]
    );
    messages.push(json!({"role":"user","content":"[message from your parent agent]\nFinish."}));
    assert_eq!(requests[N + 1], expected);
    assert_eq!(fixture.broker.comments.lock().as_slice(), ["test comment"]);
    let observed = fixture.broker.requests.lock();
    let mut commands = Vec::new();
    let mut checks = Vec::new();
    for envelope in observed.iter() {
        match &envelope.request {
            BrokerRequest::Run { word, argv, .. } => commands.push((word.as_str(), argv.clone())),
            BrokerRequest::WouldPass {
                question,
                invocation,
                ..
            } => checks.push((question, invocation)),
            BrokerRequest::Capabilities { .. } => {}
            BrokerRequest::Invoke { .. }
            | BrokerRequest::CarryWorkspace { .. }
            | BrokerRequest::SpoolOutput { .. }
            | BrokerRequest::UpcallResult { .. }
            | BrokerRequest::ObserveGeneration
            | BrokerRequest::ResolveWriter { .. }
            | BrokerRequest::SignAwsPost { .. }
            | BrokerRequest::ManageSpools { .. } => panic!("unexpected broker request"),
        }
    }
    assert_eq!(
        commands,
        [
            ("probe", vec![Arg::Text("read".into())]),
            (
                "probe",
                vec![Arg::Text("create".into()), Arg::Text("test comment".into())]
            )
        ]
    );
    let [(question, invocation)] = checks.as_slice() else {
        panic!("one authorization")
    };
    assert_eq!(*invocation, &parent.invocation);
    assert_eq!(question.capability.as_str(), "gateway-control.agent.spawn");
    assert_eq!(question.requests.len(), 1);
    let request = &question.requests[0];
    assert_eq!(request.method, "POST");
    assert_eq!(
        request.url,
        format!("{}{SUBAGENTS_PATH}/local-qwen", listener.origin)
    );
    assert_eq!(request.body.as_bytes(), body);
    reason.to_owned()
}

#[test]
fn pickup_after_a_token_refusal_keeps_stdin_and_every_direction() {
    use crate::tests::{Messages, attribute, traced};

    let messages = Messages::of(traced(assert_pickup_after_token_refusal()));
    let sends = messages.sends();
    assert_eq!(sends.len(), 4);
    for (send, count) in sends.into_iter().zip([0, 0, 1, 1]) {
        assert_eq!(
            attribute(send, "agent.message.receivers").unwrap(),
            count.to_string()
        );
        let reads = messages.reads(send);
        assert_eq!(reads.len(), count);
        assert!(reads.iter().all(|(outcome, _)| outcome == "read"));
    }
}

async fn assert_pickup_after_token_refusal() {
    use dekopon_model_token_governor::{
        Budget, Call, Estimate, MeterSpec, Metering, Outcome, Tokens, Via,
    };

    let limit = Tokens(1_000_000);
    let budget = Budget::new(
        "writer".parse().unwrap(),
        None,
        &[MeterSpec::Session {
            limit,
            length: Duration::from_secs(3600),
        }],
        (Metering::system_clock())(),
    );
    let mut fixture = crate::children::tests::Fixture::new(false, vec![budget], 1).await;
    fixture.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
    fixture.broker.messaging.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let body = br#"{"task":"[fail] review","input":"only copy of the input"}"#;
    let (status, line) = listener
        .post(parent.scope.clone(), "local-qwen", body, body)
        .await;
    assert_eq!(status, 502);
    let id = helper_failure(&line).0;
    fixture.drain().await;
    let held = fixture
        .metering()
        .admit_past_limit(
            Call {
                agent: parent.scope.agent.clone(),
                model: "local-qwen".into(),
                backend: "openai-compatible",
                via: Via::Agent,
                effort: None,
            },
            Estimate {
                input: limit,
                output_reserve: Tokens(0),
            },
        )
        .unwrap();
    drop(parent);
    let later = fixture.register(
        &local_claim("writer"),
        &fixture.tree(Duration::from_secs(60)),
    );
    let other = fixture.subagent_of(&later.scope);
    assert_eq!(
        listener.traced_message(&other.scope, id, "sibling").await.0,
        404
    );
    fixture.broker.deny_spawn.store(true, Ordering::Release);
    assert_eq!(
        listener.traced_message(&later.scope, id, "denied").await.0,
        403
    );
    fixture.broker.deny_spawn.store(false, Ordering::Release);
    let (status, refusal) = listener
        .traced_message(&later.scope, id, "Refused direction")
        .await;
    assert_eq!(status, 502, "{refusal}");
    assert!(
        refusal.starts_with("message kept; the model request was refused:")
            && refusal.contains("token budget"),
        "{refusal}"
    );
    assert_eq!(fixture.script.calls(), 1);
    fixture.drain().await;
    held.settle(Outcome::NotSent);
    assert_eq!(
        listener
            .traced_message(&later.scope, id, "[fail again]")
            .await
            .0,
        502
    );
    fixture.drain().await;
    let prompts = fixture.script.prompts.lock();
    assert_eq!(prompts.len(), 2);
    assert!(prompts[0].contains("only copy of the input"));
    let mut expected: Vec<serde_json::Value> = serde_json::from_str(&prompts[0]).unwrap();
    expected.push(json!(dekopon_model::model::ModelMessage::user(
        "[message from your parent agent]\nRefused direction"
    )));
    expected.push(json!(dekopon_model::model::ModelMessage::user(
        "[message from your parent agent]\n[fail again]"
    )));
    assert_eq!(
        serde_json::from_str::<Vec<serde_json::Value>>(&prompts[1]).unwrap(),
        expected
    );
    assert!(fixture.live.histories.retained.load(Ordering::Relaxed) > 0);
}

#[tokio::test]
async fn a_failed_access_check_never_reports_a_missing_subagent() {
    let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 1).await;
    let listener = Subagents::serve(&fixture).await;
    fixture.broker.messaging.store(true, Ordering::Release);
    let tree = fixture.tree(Duration::from_secs(60));
    let (cancel, signal) = dekopon_process::CancelSignal::pair();
    let parent = fixture.register(
        &local_claim("writer"),
        &tree.clone().with_cancel(vec![signal]),
    );
    let (_, failure) = listener
        .spawn(parent.scope.clone(), "local-qwen", "[fail]")
        .await;
    let id = helper_failure(&failure).0;
    fixture.broker.requests.lock().clear();
    let mut send = std::pin::pin!(listener.traced_message(&parent.scope, id, "Finish."));
    let reply = std::future::poll_fn(|cx| {
        if fixture.broker.requests.lock().iter().any(|r| {
            matches!(
                r.request,
                dekopon_broker_protocol::BrokerRequest::WouldPass { .. }
            )
        }) {
            cancel.cancel();
        }
        send.as_mut().poll(cx)
    })
    .await;
    assert_eq!(
        reply,
        (408, "the turn ended before the message was sent".into())
    );
    assert_eq!(fixture.script.calls(), 1);
    std::fs::remove_file(&fixture.broker.socket).unwrap();
    let parent = fixture.register(&local_claim("writer"), &tree);
    assert_eq!(
        listener
            .traced_message(&parent.scope, "s7", "Finish.")
            .await,
        (
            502,
            "could not check access to subagent s7, so the message was not sent. Try again".into()
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn pickup_belongs_to_one_parent_and_only_one_authorized_sender_wins() {
    let mut fixture = crate::children::tests::Fixture::new(false, Vec::new(), 4).await;
    fixture.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
    fixture.broker.messaging.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let root = fixture.register(&local_claim("writer"), &tree);
    let nested = fixture.subagent_of(&root.scope);
    for (parent, other) in [(&root, &nested), (&nested, &root)] {
        let (status, line) = listener
            .spawn(parent.scope.clone(), "local-qwen", "[fail]")
            .await;
        assert_eq!(status, 502);
        let id = helper_failure(&line).0;
        let send = |caller| listener.message(caller, id, json!({"text":"Finish."}));
        let unknown = listener
            .message(&parent.scope, "s7", json!({"text":"Finish."}))
            .await;
        assert_eq!(unknown.0, 404);
        let unknown = (
            404,
            format!(
                "no subagent {id} of yours in this chat. Find the ID under the answer or in jobs"
            ),
        );
        assert_eq!(send(&other.scope).await, unknown);
        let sibling = fixture.subagent_of(&root.scope);
        assert_eq!(send(&sibling.scope).await, unknown);
        let mut stranger = local_claim("writer");
        stranger.subjects =
            dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u0other".parse().unwrap())
                .unwrap();
        let another = fixture.register(&stranger, &tree);
        assert_eq!(send(&another.scope).await, unknown);
        let mut chat = local_claim("writer");
        chat.scope.as_mut().unwrap().conversation = crate::children::tests::direct("elsewhere");
        let another = fixture.register(&chat, &tree);
        assert_eq!(send(&another.scope).await, unknown);
        let mut agent = local_claim("writer");
        agent.agent = "reviewer".parse().unwrap();
        let another = fixture.register(&agent, &tree);
        assert_eq!(send(&another.scope).await, unknown);
        let foreign = Scope {
            principal: "bob".parse().unwrap(),
            ..parent.scope.clone()
        };
        assert_eq!(send(&foreign).await, unknown);
        assert_eq!(
            listener
                .message(&parent.scope, id, json!({"text":"Finish.", "steer":true}))
                .await
                .0,
            400
        );
        fixture.broker.deny_spawn.store(true, Ordering::Release);
        assert_eq!(
            send(&parent.scope).await,
            (
                403,
                format!("you can't start this subagent's model. {NO_LIST}")
            )
        );
        fixture.broker.deny_spawn.store(false, Ordering::Release);
        let (first, second) = tokio::join!(
            listener.message(
                &parent.scope,
                id,
                json!({"text":"[wait on pickup]", "model":"second-model"}),
            ),
            async {
                fixture.script.entered().await;
                let switch = listener
                    .message(
                        &parent.scope,
                        id,
                        json!({"model":"local-qwen","text":"blocked"}),
                    )
                    .await;
                assert_eq!(switch, (400, "only a finished subagent can switch models. Omit --model or wait until it ends".into()));
                listener
                    .message(&parent.scope, id, json!({"text":"correction","steer":true}))
                    .await
            }
        );
        assert_eq!(first, (200, "child answer".into()));
        assert_eq!(
            second,
            (200, format!("{id} accepted the message for its next step"))
        );
        let prompts = fixture.script.prompts.lock();
        assert!(prompts.last().unwrap().contains("correction"));
        assert!(prompts.iter().all(|prompt| !prompt.contains("blocked")));
    }
    assert_eq!(fixture.script.calls(), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_handoffs_neither_start_a_model_nor_deliver_the_direction() {
    use crate::children::tests::{Fixture, routes_with};
    use dekopon_model_token_governor::{Budget, MeterSpec, Tokens, UnixMillis};

    let budget = Budget::new(
        "writer".parse().unwrap(),
        Some(["local-qwen".to_owned(), "tiny".to_owned()].into()),
        &[MeterSpec::Rolling {
            limit: Tokens(1_000_000),
            period: Duration::from_secs(5 * 3600),
        }],
        UnixMillis::now(),
    );
    let mut fixture = Fixture::new(false, vec![budget], 2).await;
    fixture.routes = routes_with(|doc| {
        doc["models"]["tiny"] = doc["models"]["local-qwen"].clone();
        doc["routes"]["/fauxlack/dev/channel"]["models"] = json!(["hidden"]);
    })
    .await;
    fixture.broker.messaging.store(true, Ordering::Release);
    fixture.broker.workspace.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let (_, line) = listener
        .spawn(parent.scope.clone(), "local-qwen", "[write] [fail]")
        .await;
    let id = helper_failure(&line).0;
    let send =
        |scope, model: &str| listener.message(scope, id, json!({"model":model, "text":"blocked"}));
    let other = fixture.subagent_of(&parent.scope);
    assert_eq!(send(&other.scope, "tiny").await.0, 404);
    fixture.broker.workspace.store(false, Ordering::Release);
    assert_eq!(
        send(&parent.scope, "tiny").await,
        (
            403,
            "the subagent's access changed. Check its work before starting again".into()
        )
    );
    fixture.broker.workspace.store(true, Ordering::Release);
    for (model, status, reason) in [
        ("hidden", 409, "model hidden is unavailable in this chat"),
        ("absent", 404, "unknown model absent"),
        ("second-model", 409, "unbudgeted model second-model"),
    ] {
        assert_eq!(
            send(&parent.scope, model).await,
            (status, format!("{reason}. {NO_LIST}"))
        );
    }
    for (caller, target, body) in [
        (
            &parent.scope,
            id,
            json!({"model":"bad/name","text":"blocked"}),
        ),
        (&parent.scope, id, json!({"model":null,"text":"blocked"})),
        (
            &other.scope,
            "parent",
            json!({"model":"tiny","text":"blocked"}),
        ),
        (
            &parent.scope,
            id,
            json!({"model":"tiny","text":"blocked","steer":true}),
        ),
    ] {
        assert_eq!(listener.message(caller, target, body).await.0, 400);
    }
    assert_eq!(fixture.script.calls(), 2);
    let answer = listener
        .message(&parent.scope, id, json!({"text":"Finish.", "model":"tiny"}))
        .await;
    assert_eq!(answer, (200, "comment already posted".into()));
    assert_eq!(fixture.script.calls(), 3);
    assert_eq!(fixture.broker.comments.lock().as_slice(), ["unique-write"]);
    let prompts = fixture.script.prompts.lock();
    assert!(prompts.iter().all(|prompt| !prompt.contains("blocked")));
    assert!(prompts[2].contains("Finish."));
}

#[tokio::test(flavor = "multi_thread")]
async fn paranoid_checks_shared_access_before_reporting_a_helpers_model_or_state() {
    use crate::children::tests::{Fixture, group_claim};

    let mut fixture = Fixture::new(false, Vec::new(), 2).await;
    fixture.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
    fixture.broker.messaging.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let first = fixture.register(&group_claim(SUBJECT), &tree);
    let (_, line) = listener
        .spawn(first.scope.clone(), "local-qwen", "[fail]")
        .await;
    let id = helper_failure(&line).0;
    drop(first);
    fixture.drain().await;
    fixture.broker.workspace.store(true, Ordering::Release);
    let other = group_claim("drn:slack:user:t0123abc:u8xyz");
    let later = fixture.register(&other, &tree);
    let steer = listener
        .message(&later.scope, id, json!({"text":"Finish.", "steer":true}))
        .await;
    drop(later);
    fixture.routes = crate::children::tests::routes_with(|doc| {
        doc["models"]["local-qwen"]["mount"] = json!(false);
        doc["routes"]["/fauxlack/dev/channel"]["models"] = json!(["local-qwen"]);
    })
    .await;
    let later = fixture.register(&other, &tree);
    let resume = listener
        .message(&later.scope, id, json!({"text":"Finish."}))
        .await;
    let denied = (
        403,
        "the subagent's access changed. Check its work before starting again".into(),
    );
    assert_eq!([resume, steer], [denied.clone(), denied]);
    assert_eq!(fixture.script.calls(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn paranoid_refuses_changed_tool_access_and_one_shot_cannot_continue_next_turn() {
    let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 4).await;
    fixture.broker.messaging.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let fail = || listener.spawn(parent.scope.clone(), "local-qwen", "[fail]");
    let send = |id| listener.message(&parent.scope, id, json!({"text":"Finish."}));
    let (_, line) = fail().await;
    fixture.broker.workspace.store(true, Ordering::Release);
    assert_eq!(
        send(helper_failure(&line).0).await,
        (
            403,
            "the subagent's access changed. Check its work before starting again".into()
        )
    );
    assert!(fixture.live.histories.retained.load(Ordering::Relaxed) > 0);
    let (_, ended) = fail().await;
    let scope = parent.scope.clone();
    assert!(fixture.live.histories.retained.load(Ordering::Relaxed) > 0);
    drop(parent);
    assert_eq!(fixture.live.histories.retained.load(Ordering::Relaxed), 0);
    let id = helper_failure(&ended).0;
    let later = fixture.register(&local_claim("writer"), &tree);
    for caller in [&scope, &later.scope] {
        assert_eq!(
            listener
                .message(caller, id, json!({"text":"Finish."}))
                .await
                .0,
            404
        );
    }
    assert_eq!(fixture.script.calls(), 2);
}

#[tokio::test]
async fn model_pickup_and_mail_questions_follow_the_request_span_or_the_origin() {
    use dekopon_broker_protocol::{
        BrokerRequest, TraceParent, gateway_control::MAIL_WHO_OPERATION,
    };

    let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 1).await;
    fixture.broker.messaging.store(true, Ordering::Release);
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let mut scope = parent.scope.clone();
    scope.provider = Some("gateway-control".parse().unwrap());
    let generation = routes().await;
    generation.replace_people_for_test([scope.principal.clone()].into());
    let listener = Subagents::serve_generation(&fixture, generation).await;
    let origin = parent.identifiers.trace_parent();
    let incoming = TraceParent::new(origin.trace_id(), [2; 8], 1).unwrap();
    let template = json!({
        "capability": "gateway-control.mail.send",
        "method": "POST", "url": "https://gateway.example/send/{agent}", "body": ""
    });
    let post = |path: &str, operation: &str, body: serde_json::Value| {
        let bytes = serde_json::to_vec(&body).unwrap();
        listener
            .client
            .post(format!("{}{path}", listener.origin))
            .bearer_auth(listener.token(operation, scope.clone(), &bytes))
            .header("content-type", "application/json")
            .body(bytes)
    };
    for (header, expected) in [
        (None, origin),
        (Some("malformed".to_owned()), origin),
        (Some(incoming.to_string()), incoming),
    ] {
        let (status, line) = listener
            .spawn(parent.scope.clone(), "local-qwen", "[fail]")
            .await;
        assert_eq!(status, 502, "{line}");
        fixture.drain().await;
        let id = helper_failure(&line).0;
        let now = unix_seconds();
        let token = listener
            .signer
            .sign_http(
                &listener.origin,
                MODELS_OPERATION,
                &scope,
                now..now + 15,
                None,
            )
            .unwrap();
        let models = listener
            .client
            .get(format!("{}{SUBAGENTS_PATH}", listener.origin))
            .bearer_auth(token.expose());
        let mail = post(
            MAIL_WHO_PATH,
            MAIL_WHO_OPERATION,
            json!({"samePerson":template,"across":template}),
        );
        let pickup = post(
            &format!("{MESSAGE_PATH}/{id}"),
            MESSAGE_OPERATION,
            json!({"text":"Finish."}),
        );
        for (operation, mut request) in [
            (MODELS_OPERATION, models),
            (MAIL_WHO_OPERATION, mail),
            (MESSAGE_OPERATION, pickup),
        ] {
            if let Some(value) = &header {
                request = request.header("traceparent", value);
            }
            fixture.broker.requests.lock().clear();
            let response = request.send().await.unwrap();
            assert_eq!(
                response.status(),
                StatusCode::OK,
                "{operation}: {}",
                response.text().await.unwrap()
            );
            let requests = fixture.broker.requests.lock();
            let questions = requests
                .iter()
                .filter_map(|envelope| {
                    if let BrokerRequest::WouldPass {
                        trace_parent,
                        invocation,
                        ..
                    } = &envelope.request
                    {
                        Some((*trace_parent, invocation))
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            assert_eq!(questions, [(expected, &parent.invocation)], "{operation}");
        }
        fixture.drain().await;
    }
}

#[test]
fn a_jobs_log_grant_checks_follow_the_request_trace_or_the_registered_parent() {
    use dekopon_broker_protocol::{BrokerRequest, TraceParent};

    crate::tests::traced(async {
        let (job, scope) = crate::jobs::tests::Job::with_call().await;
        let listener = Subagents::serve(&job.fixture).await;
        let broker = &job.fixture.broker;
        broker.logs.store(true, Ordering::Release);
        let parent = job.fixture.live.parent(&scope).unwrap();
        let incoming = TraceParent::new([1; 16], [2; 8], 1).unwrap();
        let (status, line) = listener.spawn(scope.clone(), "local-qwen", "[fail]").await;
        assert_eq!(status, 502, "{line}");
        let id = helper_failure(&line).0;
        broker.requests.lock().clear();
        for granted in [true, false] {
            broker.logs.store(granted, Ordering::Release);
            for body in [json!({"view":"list"}), json!({"view":"logs","id":id})] {
                let request = listener.read_request(&scope, body);
                let (request, trace) = if granted {
                    (request, parent.origin.identifiers.trace())
                } else {
                    (
                        request.header("traceparent", incoming.to_string()),
                        incoming.trace(),
                    )
                };
                let response = request.send().await.unwrap();
                assert_eq!(response.status().as_u16(), if granted { 200 } else { 403 });
                let requests = std::mem::take(&mut *broker.requests.lock());
                assert_eq!(requests.len(), 1);
                let BrokerRequest::Capabilities { trace_parent, .. } = requests[0].request else {
                    panic!("expected a grant check")
                };
                assert_eq!(trace_parent.map(|p| p.trace()), Some(trace));
            }
        }
        drop(parent);
        job.stop().await;
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn signed_log_reads_require_the_current_grant_and_direct_parent() {
    let mut fixture = crate::children::tests::Fixture::new(false, Vec::new(), 4).await;
    fixture.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
    fixture.broker.logs.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let root = fixture.register(&local_claim("writer"), &tree);
    let nested = fixture.subagent_of(&root.scope);
    let sibling = fixture.subagent_of(&root.scope);
    let (_, line) = listener
        .spawn(nested.scope.clone(), "local-qwen", "[fail]")
        .await;
    let id = helper_failure(&line).0;
    let list = json!({"view":"list"});
    let read = json!({"view":"logs","id":id});
    let missing = (
        404,
        format!(
            "no log for {id} under your current access. Choose a subagent you ran from `dekopon agent list`"
        ),
    );
    for other in [&root, &sibling] {
        assert_eq!(
            listener.read(&other.scope, list.clone()).await,
            (200, "No subagents of yours in this chat.".into())
        );
        assert_eq!(listener.read(&other.scope, read.clone()).await, missing);
    }
    let scope = &nested.scope;
    for invalid in [
        json!({"view":"list","id":id}),
        json!({"view":"logs","id":"0"}),
        json!({"view":"logs","id":id,"before":0}),
        json!({"view":"logs","id":id,"next":2}),
    ] {
        assert_eq!(listener.read(scope, invalid).await.0, 400);
    }
    let original = listener.read(scope, read.clone()).await;
    assert_eq!(original.0, 200);
    assert!(original.1.contains("timed out after"), "{original:?}");
    fixture.broker.workspace.store(true, Ordering::Release);
    assert_eq!(listener.read(scope, read.clone()).await, missing);
    assert_eq!(
        listener.read(scope, list.clone()).await,
        (200, "No subagents of yours in this chat.".into())
    );
    fixture.broker.relaxed.store(true, Ordering::Release);
    assert_eq!(listener.read(scope, read.clone()).await, original);
    fixture.broker.logs.store(false, Ordering::Release);
    for body in [list, read] {
        assert_eq!(listener.read(scope, body).await.0, 403);
    }
}

#[test]
fn a_helpers_trace_keeps_its_original_task_head_on_pickup() {
    use crate::tests::{Messages, attribute, traced};

    let caller = dekopon_broker_protocol::TraceParent::new([1; 16], [2; 8], 1).unwrap();
    let task = format!("  [fail] {}tail", "界".repeat(80));
    let messages = Messages::of(traced(async {
        let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 1).await;
        fixture.broker.messaging.store(true, Ordering::Release);
        let listener = Subagents::serve(&fixture).await;
        let tree = fixture.tree(Duration::from_secs(60));
        let parent = fixture.register(&local_claim("writer"), &tree);
        let body = serde_json::to_vec(&json!({"task": task, "input": ""})).unwrap();
        let response = listener
            .spawn_request(parent.scope.clone(), "local-qwen", &body, &body)
            .header("traceparent", caller.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 502);
        let line = response.text().await.unwrap();
        fixture.drain().await;
        let id = helper_failure(&line).0;
        assert_eq!(
            listener
                .traced_message(&parent.scope, id, "finish the review")
                .await,
            (200, "child answer".into())
        );
        fixture.drain().await;
    }));
    let runs = messages.named("gateway.subagent");
    assert_eq!(runs.len(), 2);
    assert_eq!(
        runs[0].span_context.trace_id().to_bytes(),
        caller.trace_id()
    );
    assert_eq!(runs[0].parent_span_id.to_bytes(), caller.parent_id());
    for (span, word, red) in [(runs[0], "failed", true), (runs[1], "succeeded", false)] {
        assert_eq!(attribute(span, "outcome").as_deref(), Some(word));
        assert_eq!(
            matches!(span.status, opentelemetry::trace::Status::Error { .. }),
            red
        );
    }
    let head = crate::gateway::stop::task_head(&task);
    for span in &runs {
        assert_eq!(attribute(span, "gen_ai.conversation.id"), None);
        assert_eq!(
            attribute(span, "gen_ai.agent.name").as_deref(),
            Some("writer")
        );
        assert_eq!(
            attribute(span, "gen_ai.operation.name").as_deref(),
            Some("invoke_agent")
        );
        assert_eq!(
            attribute(span, "subagent.task").as_deref(),
            Some(head.as_ref())
        );
    }
    let sends = messages.sends();
    let [send] = sends.as_slice() else {
        panic!("one pickup")
    };
    assert_eq!(runs[1].parent_span_id, send.span_context.span_id());
    assert_eq!(
        runs[1].span_context.trace_id(),
        send.span_context.trace_id()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_cancels_a_pickup_but_a_later_turn_continues_it() {
    stopped_pickup(AfterStop::Resume).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn forgetting_a_stopped_pickup_records_unread_under_the_original_reader() {
    stopped_pickup(AfterStop::Forget).await;
}

enum AfterStop {
    Resume,
    Forget,
}

async fn stopped_pickup(after: AfterStop) {
    use crate::tests::{Messages, attribute, exporting_provider};
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    const DETAIL: &str = "unread detail";
    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("message-test")))
        .set_default();
    let snapshot = || {
        provider.force_flush().unwrap();
        Messages::of(exported.0.lock().clone())
    };
    let mut fixture = crate::children::tests::Fixture::new(false, Vec::new(), 4).await;
    fixture.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
    fixture.broker.messaging.store(true, Ordering::Release);
    fixture.broker.logs.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let (cancel, signal) = dekopon_process::CancelSignal::pair();
    let tree = fixture
        .tree(Duration::from_secs(60))
        .with_cancel(vec![signal]);
    let parent = fixture.register(&local_claim("writer"), &tree);
    let fail = || listener.spawn(parent.scope.clone(), "local-qwen", "[fail]");
    let (_, first) = fail().await;
    let (_, second) = fail().await;
    let send =
        |line| listener.traced_message(&parent.scope, helper_failure(line).0, "[wait on pickup]");
    let stop = async {
        fixture.script.entered().await;
        let sent = listener
            .traced_message(&parent.scope, helper_failure(&first).0, DETAIL)
            .await;
        assert_eq!(sent.0, 200, "{sent:?}");
        cancel.cancel();
    };
    let (result, ()) = tokio::join!(send(&first), stop);
    assert_eq!(result, (502, "cancelled".into()));
    assert_eq!(
        send(&second).await,
        (408, "the turn ended before the message was sent".into())
    );
    assert_eq!(fixture.script.calls(), 3);
    let notes = Arc::clone(&fixture.call(&parent).origin.notes);
    drop(parent);
    fixture.drain().await;
    let runs = notes.lock().runs.snapshot();
    assert_eq!(runs.len(), 3);
    let stopped = runs
        .iter()
        .rfind(|run| run.details.id == helper_failure(&first).0)
        .unwrap();
    assert_eq!(stopped.details.unread, 1);
    assert!(stopped.to_string().contains("1 message unread"));
    let tree = fixture.tree(Duration::from_secs(60));
    let later = fixture.register(&local_claim("writer"), &tree);
    let read = json!({"view":"logs","id":stopped.details.id});
    let (status, log) = listener.read(&later.scope, read.clone()).await;
    assert_eq!(status, 200, "{log}");
    assert!(
        log.contains(DETAIL) && log.contains("stopped after"),
        "{log}"
    );
    let pending = snapshot();
    let run = |messages: &Messages, outcome: &str, word: &str| {
        let runs = messages.named("gateway.subagent");
        let mut matching = runs
            .iter()
            .filter(|span| attribute(span, "subagent.outcome").as_deref() == Some(outcome));
        let reader = matching.next().expect("the ended run was exported");
        assert_eq!(attribute(reader, "outcome").as_deref(), Some(word));
        assert_eq!(reader.status, opentelemetry::trace::Status::Unset);
        assert!(matching.next().is_none());
        reader.span_context.clone()
    };
    let original = run(&pending, "stopped", "cancelled");
    let sends = pending.sends();
    let send = sends
        .iter()
        .find(|send| attribute(send, "agent.message.outcome").as_deref() == Some("accepted"))
        .unwrap();
    assert_eq!(
        attribute(send, "agent.message.to").as_deref(),
        Some(stopped.details.id.as_str())
    );
    assert_eq!(
        attribute(send, "agent.message.receivers").as_deref(),
        Some("1")
    );
    assert!(pending.receipts(send).is_empty());
    pending.assert_leave_out(DETAIL);

    let (outcome, reader) = match after {
        AfterStop::Forget => ("unread", original),
        AfterStop::Resume => {
            let response = listener
                .traced_body(
                    &later.scope,
                    &stopped.details.id,
                    json!({"model":"second-model", "text":"correction"}),
                )
                .await;
            assert_eq!(response, (200, "child answer".into()));
            fixture.drain().await;
            let (_, continued) = listener.read(&later.scope, read).await;
            assert!(
                continued.starts_with(log.split_once("stopped after").unwrap().0),
                "{continued}"
            );
            assert_eq!(continued.matches(DETAIL).count(), 1);
            let prompts = fixture.script.prompts.lock();
            assert_eq!(prompts[3].matches("[wait on pickup]").count(), 1);
            assert_eq!(prompts[3].matches(DETAIL).count(), 1);
            assert_eq!(prompts[3].matches("correction").count(), 1);
            assert!(prompts[3].find(DETAIL).unwrap() < prompts[3].find("correction").unwrap());
            let resumed = snapshot();
            let reader = run(&resumed, "completed", "succeeded");
            assert_eq!(resumed.receipts(send).len(), 1);
            ("read", reader)
        }
    };
    fixture
        .live
        .histories
        .forget(&fixture.call(&later).origin.turn.memory);
    assert_eq!(fixture.live.histories.retained.load(Ordering::Relaxed), 0);
    let forgotten = snapshot();
    let receipts = forgotten.receipts(send);
    assert_eq!(receipts.len(), 1);
    let receipt = receipts[0];
    assert_eq!(
        attribute(receipt, "agent.message.outcome").as_deref(),
        Some(outcome)
    );
    assert_eq!(receipt.parent_span_id, reader.span_id());
    assert_eq!(receipt.span_context.trace_id(), reader.trace_id());
    forgotten.assert_leave_out(DETAIL);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_busy_gateway_leaves_the_helper_available_for_pickup() {
    let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 1).await;
    fixture.broker.messaging.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let spawn = |task| listener.spawn(parent.scope.clone(), "local-qwen", task);
    let (_, failure) = spawn("[fail]").await;
    fixture.drain().await;
    let id = helper_failure(&failure).0;
    let send = || listener.message(&parent.scope, id, json!({"text":"Finish."}));
    let busy = async {
        fixture.script.entered().await;
        let result = send().await;
        fixture.script.release.notify_one();
        result
    };
    let (other, refused) = tokio::join!(spawn("[pause]"), busy);
    assert_eq!(other.0, 200);
    assert_eq!(refused.0, 429);
    fixture.drain().await;
    assert_eq!(send().await, (200, "child answer".into()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signed_pickup_with_spawn_access_still_needs_the_message_grant() {
    let fixture = crate::children::tests::Fixture::new(false, Vec::new(), 1).await;
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(&local_claim("writer"), &tree);
    let (_, failure) = listener
        .spawn(parent.scope.clone(), "local-qwen", "[fail]")
        .await;
    fixture.drain().await;
    let id = helper_failure(&failure).0;
    let refused = listener
        .message(&parent.scope, id, json!({"text":"Finish."}))
        .await;
    assert_eq!(refused.0, 403);
    assert_eq!(fixture.script.calls(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn relaxed_continues_across_grants_and_refreshed_tools_but_names_a_changed_model() {
    let mut fixture = crate::children::tests::Fixture::new(false, Vec::new(), 2).await;
    fixture.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
    fixture.broker.messaging.store(true, Ordering::Release);
    fixture.broker.relaxed.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let parent = || {
        fixture.register(
            &local_claim("writer"),
            &fixture.tree(Duration::from_secs(60)),
        )
    };
    let first = parent();
    let (_, line) = listener
        .spawn(first.scope.clone(), "local-qwen", "[fail]")
        .await;
    let id = helper_failure(&line).0;
    drop(first);
    for workspace in [true, false] {
        fixture.broker.workspace.store(workspace, Ordering::Release);
        let later = parent();
        assert_eq!(
            listener
                .message(&later.scope, id, json!({"text":"Finish."}))
                .await,
            (200, "child answer".into())
        );
    }
    {
        let tools = fixture.script.descriptions.lock();
        assert_ne!(tools[0], tools[1]);
        assert_eq!(tools[0], tools[2]);
        let prompts = fixture.script.prompts.lock();
        assert!(!prompts[0].contains("including unpushed changes"));
        assert!(prompts[1].contains("including unpushed changes"));
        assert!(!prompts[2].contains("including unpushed changes"));
        assert_eq!(prompts[2].matches("Finish.").count(), 2);
        assert_eq!(prompts[2].matches("child answer").count(), 1);
    }
    for missing in [false, true] {
        fixture.routes = crate::children::tests::routes_with(|doc| {
            if missing {
                doc["routes"]
                    .as_object_mut()
                    .unwrap()
                    .remove("/fauxlack/dev/channel");
                doc["models"].as_object_mut().unwrap().remove("local-qwen");
            } else {
                doc["models"]["local-qwen"]["model"] = json!("changed");
            }
        })
        .await;
        let later = fixture.register(
            &local_claim("writer"),
            &fixture.tree(Duration::from_secs(60)),
        );
        let (code, reason) = listener
            .message(&later.scope, id, json!({"text":"Finish."}))
            .await;
        assert_eq!(code, 409);
        assert_eq!(
            reason,
            format!(
                "model local-qwen changed or is missing. Use `dekopon agent message {id} --model NAME 'Finish.'` to continue on another model. {NO_LIST}"
            )
        );
    }
    assert_eq!(fixture.script.calls(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_background_resumption_keeps_the_opening_and_steer_on_budget_refusal() {
    use dekopon_model_token_governor::{
        Budget, Call, Estimate, MeterSpec, Metering, Outcome, Tokens, Via,
    };

    let limit = Tokens(1_000_000);
    let budget = Budget::new(
        "writer".parse().unwrap(),
        None,
        &[MeterSpec::Session {
            limit,
            length: Duration::from_secs(3600),
        }],
        (Metering::system_clock())(),
    );
    let (job, scope) = crate::jobs::tests::Job::budgeted(budget).await;
    let fixture = &job.fixture;
    fixture.broker.messaging.store(true, Ordering::Release);
    let listener = Subagents::serve(fixture).await;
    let (_, line) = listener.spawn(scope.clone(), "local-qwen", "[fail]").await;
    let id = helper_failure(&line).0;
    let (response, held) = tokio::join!(
        listener.message(&scope, id, json!({"text":"[wait on pickup]"})),
        async {
            fixture.script.entered().await;
            let held = fixture
                .metering()
                .admit_past_limit(
                    Call {
                        agent: scope.agent.clone(),
                        model: "local-qwen".into(),
                        backend: "openai-compatible",
                        via: Via::Agent,
                        effort: None,
                    },
                    Estimate {
                        input: limit,
                        output_reserve: Tokens(0),
                    },
                )
                .unwrap();

            let steer = listener
                .message(&scope, id, json!({"text":"correction","steer":true}))
                .await;
            assert_eq!(
                steer,
                (200, format!("{id} accepted the message for its next step"))
            );
            held
        }
    );
    assert_eq!(response.0, 502, "{response:?}");
    assert!(
        response
            .1
            .starts_with("message kept; the model request was refused:"),
        "{response:?}"
    );
    held.settle(Outcome::NotSent);
    assert_eq!(
        listener
            .message(&scope, id, json!({"text":"next direction"}))
            .await,
        (200, "child answer".into())
    );
    {
        let prompts = fixture.script.prompts.lock();
        assert_eq!(prompts.len(), 3);
        let last = &prompts[2];
        let mut start = 0;
        for text in ["[fail]", "[wait on pickup]", "correction", "next direction"] {
            assert_eq!(last.matches(text).count(), 1, "{last}");
            let position = last.find(text).unwrap();
            assert!(position > start);
            start = position;
        }
    }
    job.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn turns_and_jobs_only_list_and_start_mounted_models() {
    let (job, job_scope) = crate::jobs::tests::Job::with_call().await;
    let fixture = &job.fixture;
    let listener = Subagents::serve(fixture).await;
    let parent = fixture.register(
        &local_claim("writer"),
        &fixture.tree(Duration::from_secs(60)),
    );
    for (granted, scope) in [(true, parent.scope.clone()), (false, job_scope)] {
        fixture.broker.listing.store(granted, Ordering::Release);
        assert_eq!(
            listener.models(scope.clone()).await,
            ["local-qwen", "second-model"]
        );
        let before = fixture.script.calls();
        let advice = if granted { LIST } else { NO_LIST };
        for (model, status, reason) in [
            ("hidden", 409, "model hidden is unavailable in this chat"),
            ("absent", 404, "unknown model absent"),
        ] {
            assert_eq!(
                listener.spawn(scope.clone(), model, "say hi").await,
                (status, format!("{reason}. {advice}"))
            );
        }
        assert_eq!(fixture.script.calls(), before);
        assert_eq!(
            listener.spawn(scope, "local-qwen", "say hi").await,
            (200, "child answer".into())
        );
        assert_eq!(fixture.script.calls(), before + 1);
    }
    drop(parent);
    job.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pickup_checks_the_receiving_mount_for_live_and_finished_helpers() {
    use crate::children::tests::{Fixture, routes_with};
    let mut fixture = Fixture::new(false, Vec::new(), 2).await;
    fixture.memory = crate::config::MemoryPolicy::Persistent(crate::tests::window());
    fixture.broker.messaging.store(true, Ordering::Release);
    fixture.broker.listing.store(true, Ordering::Release);
    let listener = Subagents::serve(&fixture).await;
    let tree = fixture.tree(Duration::from_secs(60));
    let register = |fixture: &Fixture| fixture.register(&local_claim("writer"), &tree);
    let original = register(&fixture);
    let (_, line) = listener
        .spawn(original.scope.clone(), "local-qwen", "[fail]")
        .await;
    let id = helper_failure(&line).0;
    let restrict = |doc: &mut serde_json::Value| {
        doc["models"]["local-qwen"]["mount"] = json!(false);
        doc["routes"]["/fauxlack/dev/channel"]["models"] = json!(["local-qwen"]);
    };
    fixture.routes = routes_with(restrict).await;
    let restricted = register(&fixture);
    let sibling = fixture.subagent_of(&restricted.scope);
    assert_eq!(
        listener
            .message(&sibling.scope, id, json!({"text":"blocked"}))
            .await,
        (
            404,
            format!(
                "no subagent {id} of yours in this chat. Find the ID under the answer or in jobs"
            )
        )
    );
    let refused = (
        409,
        format!("model local-qwen is unavailable in this chat. {LIST}"),
    );
    let (answer, (live, steer)) = tokio::join!(
        listener.message(&original.scope, id, json!({"text":"[wait on pickup]"})),
        async {
            fixture.script.entered().await;
            let live = listener
                .message(
                    &restricted.scope,
                    id,
                    json!({"text":"blocked","steer":true}),
                )
                .await;
            let steer = listener
                .message(
                    &original.scope,
                    id,
                    json!({"text":"correction","steer":true}),
                )
                .await;
            (live, steer)
        }
    );
    assert_eq!((answer.0, steer.0), (200, 200));
    let finished = listener
        .message(&restricted.scope, id, json!({"text":"blocked"}))
        .await;
    assert_eq!(live, refused);
    assert_eq!(
        finished,
        (
            409,
            format!(
                "model local-qwen is unavailable in this chat. Use `dekopon agent message {id} --model NAME 'Finish.'` to continue on another model. {LIST}"
            )
        )
    );
    assert_eq!(fixture.script.calls(), 3);
    fixture.routes = routes_with(|doc| {
        restrict(doc);
        doc["routes"]["/fauxlack/dev/dm"]["models"] = json!(["local-qwen"]);
    })
    .await;
    let restored = register(&fixture);
    assert_eq!(
        listener
            .message(&restored.scope, id, json!({"text":"Finish."}))
            .await,
        (200, "child answer".into())
    );
    assert_eq!(fixture.script.calls(), 4);
    let prompts = fixture.script.prompts.lock();
    assert!(prompts.iter().all(|prompt| !prompt.contains("blocked")));
    assert!(prompts[3].contains("correction"));
    assert!(prompts[3].contains("Finish."));
}

#[test]
fn a_job_and_its_nested_calls_recheck_chat_mounts_after_reload() {
    use crate::tests::{Messages, attribute, traced};

    let messages = Messages::of(traced(assert_job_mounts_after_reload()));
    let sends = messages.sends();
    assert_eq!(sends.len(), 6);
    for (send, outcome) in sends.into_iter().zip([
        "unmounted-model",
        "unmounted-model",
        "accepted",
        "model-changed",
        "accepted",
        "accepted",
    ]) {
        assert_eq!(
            attribute(send, "agent.message.outcome").as_deref(),
            Some(outcome)
        );
        if outcome != "accepted" {
            assert_eq!(
                attribute(send, "agent.message.receivers").as_deref(),
                Some("0")
            );
            assert!(messages.reads(send).is_empty());
        }
    }
}

async fn assert_job_mounts_after_reload() {
    let (job, scope) = crate::jobs::tests::Job::with_call().await;
    let fixture = &job.fixture;
    fixture.broker.messaging.store(true, Ordering::Release);
    let generation = CurrentGeneration::boot(job_routes(&["local-qwen"]).await, Arc::default());
    let listener = Subagents::serve_generation(fixture, generation.clone()).await;
    let child = fixture.subagent_of(&scope);
    let nested = fixture.subagent_of(&child.scope);
    assert_eq!(
        listener.models(scope.clone()).await,
        ["local-qwen", "second-model"]
    );
    let removed = job_routes(&["hidden"]).await;
    let (reply, (id, live)) = tokio::join!(
        listener.spawn(scope.clone(), "local-qwen", "[pause]"),
        async {
            fixture.script.entered().await;
            let id = fixture.call_id(&scope);
            generation.replace_routes_for_test(removed);
            let live = listener
                .message(&scope, &id, json!({"text":"blocked"}))
                .await;
            fixture.script.release.notify_one();
            (id, live)
        }
    );
    let refused = (
        409,
        format!("model local-qwen is unavailable in this chat. {NO_LIST}"),
    );
    assert_eq!(reply, (200, "first".into()));
    let finished = listener
        .message(&scope, &id, json!({"text":"blocked"}))
        .await;
    assert_eq!(live, refused);
    assert_eq!(
        finished,
        (
            409,
            format!(
                "model local-qwen is unavailable in this chat. Use `dekopon agent message {id} --model NAME 'Finish.'` to continue on another model. {NO_LIST}"
            )
        )
    );
    for caller in [&scope, &child.scope, &nested.scope] {
        assert_eq!(
            listener.models(caller.clone()).await,
            ["hidden", "second-model"]
        );
        assert_eq!(
            listener
                .spawn(caller.clone(), "local-qwen", "blocked")
                .await,
            refused
        );
    }
    assert_eq!(fixture.script.calls(), 1);
    let (_, failure) = listener.spawn(scope.clone(), "hidden", "[fail]").await;
    let hidden = helper_failure(&failure).0;
    assert_eq!(
        listener
            .message(&scope, hidden, json!({"text":"finish"}))
            .await,
        (200, "child answer".into())
    );
    assert_eq!(fixture.script.calls(), 3);
    generation.replace_routes_for_test(Arc::default());
    assert!(listener.models(scope.clone()).await.is_empty());
    assert_eq!(
        listener
            .message(&scope, &id, json!({"text":"blocked"}))
            .await,
        (
            409,
            format!(
                "model local-qwen changed or is missing. Use `dekopon agent message {id} --model NAME 'Finish.'` to continue on another model. {NO_LIST}"
            )
        )
    );
    assert_eq!(
        listener
            .spawn(scope.clone(), "second-model", "blocked")
            .await
            .0,
        404
    );
    assert_eq!(fixture.script.calls(), 3);
    generation.replace_routes_for_test(job_routes(&["local-qwen"]).await);
    assert_eq!(
        listener
            .message(
                &scope,
                hidden,
                json!({"text":"again", "model":"local-qwen"})
            )
            .await,
        (200, "child answer".into())
    );
    assert_eq!(
        listener
            .message(&scope, &id, json!({"text":"continue"}))
            .await,
        (200, "child answer".into())
    );
    assert_eq!(fixture.script.calls(), 5);
    {
        let prompts = fixture.script.prompts.lock();
        assert!(prompts.iter().all(|prompt| !prompt.contains("blocked")));
        assert!(prompts[3].contains("finish"));
        assert!(prompts[3].contains("again"));
        assert!(prompts[4].contains("[pause]"));
    }
    drop((nested, child));
    job.stop().await;
}
