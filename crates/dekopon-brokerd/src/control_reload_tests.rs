use std::{
    net::SocketAddr,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    time::Duration,
};

use crate::secrets::signed_jwt_tests::{KEY, published};
use dekopon_broker::{Broker, InvocationRequest};
use dekopon_broker_protocol::gateway_control::jwks::{Location, PublishedKeys};
use dekopon_broker_protocol::{
    Attestation, ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind,
    GenerationOutcome, Trigger,
    gateway_control::{
        INSPECT_OPERATION, INSPECT_PATH, RequestBody, SETTINGS_PATCH_OPERATION, SETTINGS_PATH,
        Verifier,
    },
};
use dekopon_capability::{InvocationOutcome, InvocationResult};
use dekopon_core::{AttestedSubject, InvocationId};
use dekopon_http_host::LoopbackHttpsPin;
use serde_json::json;
use sha2::{Digest as _, Sha256};

use crate::{
    CONTROL_RELOAD_HTTPS_PIN, Coordination, Mode, RECONCILIATION_OWNER, current_uid,
    server::MappedPeer,
    test_tls::{TestTls, TokenApi, response},
    tests::{candidate_or_refusal, write_config, write_owner_only},
};

#[derive(Clone, Copy)]
struct Operation {
    capability: &'static str,
    claim: &'static str,
    method: &'static str,
    path: &'static str,
    body: Option<&'static str>,
}

const INSPECT: Operation = Operation {
    capability: "gateway-control.agent.inspect",
    claim: INSPECT_OPERATION,
    method: "GET",
    path: INSPECT_PATH,
    body: None,
};

const PATCH: Operation = Operation {
    capability: "gateway-control.settings.patch",
    claim: SETTINGS_PATCH_OPERATION,
    method: "PATCH",
    path: SETTINGS_PATH,
    body: Some(r#"{"set":{"progressDetail":"off"}}"#),
};

const SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";
const ISSUER: &str = "https://broker.example/identity";
const POLICIES: &str = r#"
@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
@id("inspect") permit(principal, action == Dekopon::Action::"CAPABILITY", resource);
@id("secret") permit(principal, action == Dekopon::Action::"secret.use", resource);
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admitted_gateway_inspection_finishes_while_new_calls_use_the_reloaded_policy() {
    assert_policy_reload(INSPECT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admitted_settings_patch_finishes_while_fresh_writes_use_the_reloaded_policy() {
    assert_policy_reload(PATCH).await;
}

async fn assert_policy_reload(operation: Operation) {
    let policy = POLICIES.replace("CAPABILITY", operation.capability);
    let tls = TestTls::new();
    let (release, released) = mpsc::channel();
    let api = TokenApi::serving_with(
        &tls,
        vec![move || {
            if released.recv_timeout(Duration::from_secs(10)).is_err() {
                return response("503 Service Unavailable", "{}");
            }
            response(
                "200 OK",
                r#"{"agent":"reviewer","configuredModel":"example","maxSteps":4,"maxCapabilityCalls":1}"#,
            )
        }],
    );
    let address: SocketAddr = api
        .endpoint
        .strip_prefix("https://")
        .unwrap()
        .parse()
        .unwrap();
    let authority = format!("localhost:{}", address.port());
    let audience = format!("https://{authority}");
    let pin = LoopbackHttpsPin::new(&authority, address, tls.ca_pem.into_bytes()).unwrap();

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    let jwks = root.join("jwks.json");
    write_owner_only(&jwks, published().1.to_string().as_bytes());
    let path = configure_broker(&root, &authority, &audience, &jwks, operation, &policy);
    let uid = current_uid();
    let (loaded, report) = CONTROL_RELOAD_HTTPS_PIN
        .scope(pin, candidate_or_refusal(&path, Mode::Boot))
        .await;
    assert!(report.problems.is_empty(), "{report:?}");
    let loaded = loaded.unwrap();
    let old_digest = loaded.digest.clone();
    let owner = Coordination::new(path, loaded);
    let peer = owner.active().ready.identities[&uid].clone();
    let old = tokio::spawn(inspect(
        Arc::clone(&owner.active().ready.broker),
        peer.clone(),
        "old",
        operation,
    ));

    let request = api.requests.recv_timeout(Duration::from_secs(5)).unwrap();
    let request = std::str::from_utf8(&request).unwrap();
    assert!(request.starts_with(&format!(
        "{} {} HTTP/1.1\r\n",
        operation.method, operation.path
    )));
    let (headers, body) = request.split_once("\r\n\r\n").unwrap();
    assert_eq!(body, operation.body.unwrap_or(""));
    let token = headers
        .lines()
        .filter_map(|line| line.split_once(": "))
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .and_then(|(_, value)| value.strip_prefix("Bearer "))
        .unwrap();
    let request_body = if operation.body.is_some() {
        RequestBody::Sha256
    } else {
        RequestBody::Empty
    };
    let proof = Verifier::new(
        ISSUER.to_owned(),
        audience,
        PublishedKeys::new(Location::File(jwks), reqwest::Client::new()),
    )
    .verify_http(token, operation.claim, request_body)
    .await
    .unwrap();
    assert_eq!(proof.scope.invocation.as_str(), "old");
    assert_eq!(proof.scope.principal.as_str(), "alice");
    assert_eq!(proof.scope.agent.as_str(), "reviewer");
    assert_eq!(
        proof.body_sha256,
        operation
            .body
            .map(|body| <[u8; 32]>::from(Sha256::digest(body)))
    );
    assert!(!old.is_finished());

    write_owner_only(
        &root.join("policies.cedar"),
        format!("{policy}\n@id(\"deny-operation\") forbid(principal, action == Dekopon::Action::\"{}\", resource);\n", operation.capability).as_bytes(),
    );
    let (next_digest, prepared) =
        crate::tests::digest_outcome(owner.prepare(&old_digest, uid).await);
    assert_eq!(prepared, GenerationOutcome::Prepared);
    assert_eq!(
        owner.commit(&next_digest, uid).outcome,
        GenerationOutcome::Applied
    );

    let fresh = inspect(
        Arc::clone(&owner.active().ready.broker),
        peer,
        "fresh",
        operation,
    )
    .await;
    assert_eq!(fresh.outcome, InvocationOutcome::Denied, "{fresh:?}");
    assert_eq!(fresh.error.as_deref(), Some("policy-denied"));
    assert!(api.requests.try_recv().is_err());
    assert!(!old.is_finished());

    release.send(()).unwrap();
    let old = old.await.unwrap();
    assert_eq!(old.outcome, InvocationOutcome::Succeeded, "{old:?}");
}

fn configure_broker(
    root: &Path,
    authority: &str,
    audience: &str,
    jwks: &Path,
    operation: Operation,
    policy: &str,
) -> PathBuf {
    let Operation {
        capability,
        claim,
        method,
        path: endpoint,
        ..
    } = operation;
    let component = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/providers/gateway-control-provider.wasm");
    write_owner_only(
        &root.join("gateway-control.wasm"),
        &std::fs::read(component).unwrap(),
    );
    write_owner_only(&root.join("policies.cedar"), policy.as_bytes());
    let secret = "drn:secret:control/assertion";
    let key = root.join("signing-key.pem");
    write_owner_only(&key, KEY);
    write_owner_only(
        &root.join("secrets.yaml"),
        format!(
            r#"apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: reload-test
secrets:
  - drn: {secret}
    source:
      kind: signedJwt
      privateKey: {}
      iss: {ISSUER}
      jwksUri: {}
    destinations: [{authority}]
    bindings:
      - id: inspect
        operation: {claim}
        capabilities: [{capability}]
        sink: httpBearer
        allowedHosts: [{authority}]
        allowedMethods: [{method}]
        allowedPaths: [{{ match: exact, path: {endpoint} }}]
"#,
            key.display(),
            jwks.display()
        )
        .as_bytes(),
    );
    let path = root.join("broker.yaml");
    write_config(
        &path,
        &json!({
            "apiVersion": crate::config::CONFIG_API_VERSION,
            "socketPath": "broker.sock",
            "policiesPath": "policies.cedar",
            "providers": ["gateway-control.wasm"],
            "providerSettings": {"gateway-control": {"origin": audience}},
            "secretMapPath": "secrets.yaml",
            "identities": [{
                "uid": current_uid(),
                "principal": RECONCILIATION_OWNER,
                "actor": {"type": "service", "principal": RECONCILIATION_OWNER},
                "attestor": {}
            }],
            "principals": {"alice": {"subjects": [SUBJECT]}},
            "agents": {"reviewer": {"credentials": {"gateway-control": [secret]}}},
            "capabilities": {
                "gateway-control": {
                    "constraints": {
                        "timeoutMs": 15_000,
                        "http": {"allowedHosts": [authority], "allowedMethods": [method],
                                 "maxRequests": 1, "maxRequestBytes": 4096, "maxResponseBytes": 4096}
                    },
                    "capabilities": {(capability): {}}
                }
            }
        }),
    );
    path
}

async fn inspect(
    broker: Arc<Broker>,
    peer: MappedPeer,
    id: &str,
    operation: Operation,
) -> InvocationResult {
    let invocation = id.parse::<InvocationId>().unwrap();
    let attestation = Attestation::for_chat(
        AttestedSubject::one(SUBJECT.parse().unwrap()).unwrap(),
        "reviewer".parse().unwrap(),
        ChatScopeClaim {
            level: None,
            kind: ChatTransportKind::Slack,
            transport: "dev".parse().unwrap(),
            conversation: Conversation {
                kind: ConversationKind::DirectMessage,
                container: Some("t0123abc".to_owned()),
                id: "first".to_owned(),
                thread: None,
            },
            trigger: Trigger::Message,
            delivery: None,
            participant: None,
            github: None,
        },
    )
    .bound_to(invocation.clone());
    let (stdout, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
    broker
        .invoke(
            &peer.context,
            peer.attestor.as_ref(),
            Some(&attestation),
            InvocationRequest {
                id: invocation,
                trace_parent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                    .parse()
                    .unwrap(),
                capability: operation.capability.parse().unwrap(),
                input: operation
                    .body
                    .map_or_else(|| json!({}), |body| json!({"json": body})),
                secret_use: None,
            },
            dekopon_broker_host::asset::AssetInputs {
                streams: Some(dekopon_broker_host::Streams {
                    stdin: None,
                    stdout: stdout.into(),
                }),
                ..dekopon_broker_host::asset::AssetInputs::default()
            },
        )
        .await
        .unwrap()
        .result
}
