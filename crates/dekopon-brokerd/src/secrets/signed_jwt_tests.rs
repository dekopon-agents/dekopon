use std::{io::Read as _, os::unix::fs::PermissionsExt as _, path::Path};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_broker::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerLimits, ConstraintCatalog,
    ConstraintSet, IdentityDirectory, PolicyEngine, PolicyWorld,
};
use dekopon_broker_host::{
    BrokerHostLimits, BrokerProviderRegistry, CommandRunOutcome, Streams, asset::AssetInputs,
};
use dekopon_broker_protocol::InvocationRequest;
use dekopon_capability::{EffectKind, ExecutionConstraints, HttpConstraints, InvocationOutcome};
use dekopon_core::{Actor, AttestedSubject, FileHygieneError, FileTier, RiskLevel};
use dekopon_http_host::{Response, test_transport::Transport};
use dekopon_test_support::{CaptureLayer, LoopbackServer};
use ring::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::layer::SubscriberExt as _;

use super::{SecretMapError, SignedJwtConfigError, load, test_support::write};
use crate::{
    github_app::GithubAppKey,
    token_issuer::{IssueError, SelfSignedIssuer, SignedJwtConfig, thumbprint},
};

pub(crate) const KEY: &[u8] = include_bytes!("../../tests/fixture/github-app-test-only.pem");
const RUNNER: &str = "runner.example.test";
const ISSUER: &str = "https://issuer.example.test";
const SECOND_ISSUER: &str = "https://issuer.example.test/alternate";
const RUNNER_BEARER: &str = "fixture-runner-bearer";
const PERSONA: &str = "drn:secret:login/alpha";
const SECOND_PERSONA: &str = "drn:secret:login/beta";
const RUNNER_DRN: &str = "drn:secret:login/runner";
const SESSION: &str = "fixture-session";
const UNREACHABLE_JWKS: &str = "http://127.0.0.1:1/jwks";
const OK: &str =
    r#"{"outcome":"executed","stdout":"ok","stderr":"","exitCode":0,"truncated":false}"#;

pub(crate) fn published() -> (String, Value) {
    let key = GithubAppKey::from_pem(KEY).expect("fixture key");
    let components = key.components();
    let n = URL_SAFE_NO_PAD.encode(&components.n);
    let e = URL_SAFE_NO_PAD.encode(&components.e);
    let kid = thumbprint(&n, &e);
    let jwks = json!({"keys": [{"kty": "RSA", "kid": kid, "n": n, "e": e, "use": "sig"}]});
    (kid, jwks)
}

fn http_json(body: &Value) -> Vec<u8> {
    let body = body.to_string();
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

async fn secret_map(directory: &Path, ttl: u32, aud: &str, mode: u32) -> std::path::PathBuf {
    secret_map_with(directory, ttl, aud, mode, UNREACHABLE_JWKS).await
}

async fn secret_map_with(
    directory: &Path,
    ttl: u32,
    aud: &str,
    mode: u32,
    jwks_uri: &str,
) -> std::path::PathBuf {
    let key = directory.join("signing.pem");
    write(&key, KEY).await;
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(mode)).unwrap();
    let runner = directory.join("runner");
    write(&runner, RUNNER_BEARER.as_bytes()).await;
    let persona = |drn, id, iss, aud| {
        format!(
            r#"  - drn: {drn}
    destinations: [{RUNNER}]
    source:
      kind: signedJwt
      privateKey: {key}
      jwksUri: "{jwks_uri}"
      iss: "{iss}"
      aud: "{aud}"
      ttl: {ttl}
      claims: {{ sub: user-fixture, org: org-fixture, role: reviewer-fixture, email: email-fixture@example.test }}
    bindings:
      - id: {id}
        capabilities: [vm.exec]
        sink: vmPrecondition
        allowedHosts: [{RUNNER}]
        allowedMethods: [POST]
        allowedPaths: [{{ match: exact, path: /prefix/v1/sessions/{SESSION}/exec }}]
"#,
            key = key.display(),
        )
    };
    let document = format!(
        r#"apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: signed-jwt-fixture
secrets:
  - drn: {RUNNER_DRN}
    destinations: [{RUNNER}]
    source: {{ kind: secureFile, path: {runner} }}
    projection: {{ format: utf8 }}
    bindings:
      - id: runner
        capabilities: [vm.exec]
        sink: httpBearer
        allowedHosts: [{RUNNER}]
        allowedMethods: [POST]
        allowedPaths: [{{ match: segmentPrefix, path: /prefix/v1/sessions }}]
        maxInjections: 2
{alpha}{beta}"#,
        runner = runner.display(),
        alpha = persona(PERSONA, "alpha", ISSUER, aud),
        beta = persona(
            SECOND_PERSONA,
            "beta",
            SECOND_ISSUER,
            "https://beta.example.test"
        ),
    );
    let path = directory.join("map.yaml");
    write(&path, document.as_bytes()).await;
    path
}

#[tokio::test]
async fn signed_jwt_boot_reports_invalid_ttl_audience_and_private_key_together() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 301, "", 0o640).await;
    let error = load(&path, rustix::process::geteuid().as_raw())
        .await
        .unwrap_err();
    let SecretMapError::SignedJwtValidation { jwt_problems, .. } = error else {
        panic!("expected typed signedJwt conflicts: {error}");
    };
    let mut problems = jwt_problems
        .iter()
        .filter(|problem| problem.secret.as_str() == PERSONA);
    assert!(matches!(
        problems.next().map(|problem| &problem.source),
        Some(SignedJwtConfigError::Ttl)
    ));
    assert!(matches!(
        problems.next().map(|problem| &problem.source),
        Some(SignedJwtConfigError::Audience)
    ));
    assert!(matches!(
        problems.next().map(|problem| &problem.source),
        Some(SignedJwtConfigError::KeyRead(
            FileHygieneError::InsecureMode {
                tier: FileTier::Private,
                mode: 0o640,
                forbidden: 0o077,
                ..
            }
        ))
    ));
    assert!(problems.next().is_none());
}

#[tokio::test]
async fn materialized_check_validates_persona_keys() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 300, "https://alpha.example.test", 0o640).await;
    let uid = rustix::process::geteuid().as_raw();

    super::load_shapes(&path, uid, None, &mut Vec::new())
        .await
        .unwrap();
    let mut material_problems = Vec::new();
    super::load_shapes(&path, uid, Some(&mut material_problems), &mut Vec::new())
        .await
        .unwrap();

    assert_eq!(material_problems.len(), 2);
    for (problem, persona) in material_problems.iter().zip([PERSONA, SECOND_PERSONA]) {
        let SecretMapError::SignedJwtValidation { jwt_problems, .. } = problem else {
            panic!("expected typed signedJwt conflicts: {problem}");
        };
        assert!(matches!(
            jwt_problems.as_slice(),
            [super::SignedJwtProblem {
                secret,
                source: SignedJwtConfigError::KeyRead(FileHygieneError::InsecureMode {
                    tier: FileTier::Private,
                    ..
                }),
            }] if secret.as_str() == persona
        ));
    }
}

#[tokio::test]
async fn duplicate_personas_report_every_signed_jwt_conflict() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 301, "", 0o600).await;
    let document = tokio::fs::read_to_string(&path).await.unwrap();
    let document = document.replace(SECOND_PERSONA, PERSONA);
    write(&path, document.as_bytes()).await;

    let error = load(&path, rustix::process::geteuid().as_raw())
        .await
        .unwrap_err();
    let SecretMapError::SignedJwtValidation {
        problems,
        jwt_problems,
    } = error
    else {
        panic!("expected typed signedJwt conflicts: {error}");
    };
    assert!(problems.contains(&format!("duplicate DRN {PERSONA}")));
    assert_eq!(
        jwt_problems
            .iter()
            .filter(|problem| matches!(problem.source, SignedJwtConfigError::Ttl))
            .count(),
        2
    );
    assert!(jwt_problems.iter().any(|problem| {
        problem.secret.as_str() == PERSONA
            && matches!(problem.source, SignedJwtConfigError::Audience)
    }));
}

#[tokio::test]
async fn signed_jwt_boot_requires_an_absolute_https_issuer() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 300, "https://alpha.example.test", 0o600).await;
    let document = tokio::fs::read_to_string(&path).await.unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let issuer_line = format!("      iss: \"{ISSUER}\"\n");
    let missing = document.replacen(&issuer_line, "", 1);
    write(&path, missing.as_bytes()).await;
    let error = load(&path, uid).await.unwrap_err();
    assert!(matches!(
        error,
        SecretMapError::Decode { diagnostic }
            if diagnostic.starts_with("missing field") && diagnostic.ends_with("(iss)")
    ));

    for invalid in ["http://issuer.example.test", "../issuer"] {
        let invalid = document.replacen(ISSUER, invalid, 1);
        write(&path, invalid.as_bytes()).await;
        let error = load(&path, uid).await.unwrap_err();
        let SecretMapError::SignedJwtValidation { jwt_problems, .. } = error else {
            panic!("expected a typed issuer error: {error}");
        };
        assert!(matches!(
            jwt_problems.as_slice(),
            [problem] if problem.secret.as_str() == PERSONA
                && matches!(problem.source, SignedJwtConfigError::Issuer)
        ));
    }
}

#[tokio::test]
async fn obsolete_login_settings_are_all_named_on_load_and_check() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 300, "https://alpha.example.test", 0o600).await;
    let text = tokio::fs::read_to_string(&path).await.unwrap();
    let uid = rustix::process::geteuid().as_raw();
    for key in ["runnerSecret", "helper", "vmExecStdin"] {
        let invalid = if key == "vmExecStdin" {
            text.replace("vmPrecondition", key)
        } else {
            text.replace(
                "kind: signedJwt",
                &format!("kind: signedJwt\n      {key}: null"),
            )
        };
        write(&path, invalid.as_bytes()).await;
        for error in [
            load(&path, uid).await.unwrap_err(),
            super::load_shapes(&path, uid, None, &mut Vec::new())
                .await
                .unwrap_err(),
        ] {
            let SecretMapError::SignedJwtValidation { jwt_problems, .. } = error else {
                panic!("expected login diagnostics")
            };
            assert_eq!(jwt_problems.len(), 2);
            for problem in jwt_problems {
                assert!(matches!(
                    (key, problem.source),
                    ("runnerSecret", SignedJwtConfigError::RunnerRemoved)
                        | ("helper", SignedJwtConfigError::HelperRemoved)
                        | ("vmExecStdin", SignedJwtConfigError::StdinRemoved)
                ));
            }
        }
    }
}

async fn issuer(directory: &Path, jwks_uri: &str) -> SelfSignedIssuer {
    let key = directory.join("signing.pem");
    write(&key, KEY).await;
    std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    let config: SignedJwtConfig = serde_json::from_value(json!({
        "privateKey": key, "jwksUri": jwks_uri,
        "iss": ISSUER, "aud": "https://alpha.example.test", "ttl": 300,
        "claims": {"sub": "user-fixture", "org": "org-fixture", "role": "reviewer-fixture", "email": "email-fixture@example.test"},
    }))
    .unwrap();
    SelfSignedIssuer::open(
        config,
        rustix::process::geteuid().as_raw(),
        &mut Sha256::new(),
    )
    .unwrap()
}

async fn sign(issuer: &SelfSignedIssuer) -> Result<dekopon_broker::IssuedToken, IssueError> {
    let site = issuer.site(&PERSONA.parse().unwrap(), None).unwrap();
    issuer
        .issue(
            site,
            &"caller".parse().unwrap(),
            &"agent".parse().unwrap(),
            None,
        )
        .await
}

#[test]
fn the_kid_is_the_rfc_7638_thumbprint() {
    let n = "0vx7agoebGcQSuuPiLJXZptN9nndrQmbXEps2aiAFbWhM78LhWx4cbbfAAtVT86zwu1RK7aPFFxuhDR1L6tSoc_BJECPebWKRXjBZCiFV4n3oknjhMstn64tZ_2W-5JsGY4Hc5n9yBXArwl93lqt7_RN5w6Cf0h4QyQ5v-65YGjQR0_FDW2QvzqY368QQMicAtaSqzs8KJZgnYb9c7d0zgdAZHzu6qMQvRL5hajrn1n91CbOpbISD08qNLyrdkt-bFTWhAI4vMQFh6WeZu0fM4lFd2NcRwr3XPksINHaQ-G_xBniIqbw0Ls1jF44-csFCur-kEgU8awapJzKnqDKgw";
    assert_eq!(
        thumbprint(n, "AQAB"),
        "NzbLsXh8uDCcd-6MNwXF4W_7noWXFZAfHkxZsRGC9Xs"
    );
}

#[tokio::test]
async fn removed_signed_jwt_fields_are_refused_before_new_required_fields() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 300, "https://alpha.example.test", 0o600).await;
    let document = tokio::fs::read_to_string(&path).await.unwrap();
    let document: serde_yaml::Value = serde_yaml::from_str(&document).unwrap();
    let config = directory.path().join("broker.yaml");
    let provider = directory.path().join("cli-probe.wasm");
    write(
        &provider,
        include_bytes!("../../../../examples/providers/cli-probe-provider.wasm"),
    )
    .await;
    crate::tests::write_config(
        &config,
        &json!({
            "apiVersion": crate::config::CONFIG_API_VERSION,
            "socketPath": "broker.sock",
            "secretMapPath": path,
            "providers": [provider],
        }),
    );
    let uid = rustix::process::geteuid().as_raw();
    let reports_removal = |error: &SecretMapError| {
        matches!(
            error,
            SecretMapError::SignedJwtValidation { jwt_problems, .. }
                if matches!(jwt_problems.as_slice(),
                    [
                        super::SignedJwtProblem { secret: first, source: SignedJwtConfigError::KidRemoved },
                        super::SignedJwtProblem { secret: second, source: SignedJwtConfigError::KidRemoved },
                    ] if first.as_str() == PERSONA && second.as_str() == SECOND_PERSONA
                )
        )
    };

    for kid in [
        serde_yaml::Value::from("receipt-key"),
        serde_yaml::Value::Null,
    ] {
        for missing in [&[][..], &["jwksUri"]] {
            let mut candidate = document.clone();
            for persona in &mut candidate["secrets"].as_sequence_mut().unwrap()[1..] {
                let source = persona["source"].as_mapping_mut().unwrap();
                source.insert("kid".into(), kid.clone());
                for field in missing {
                    source.remove(*field);
                }
            }
            let yaml = serde_yaml::to_string(&candidate).unwrap();
            write(&path, yaml.as_bytes()).await;
            let error = load(&path, uid).await.unwrap_err();
            let report = crate::check(&config, None, None).await;
            assert!(
                reports_removal(&error),
                "boot with kid {kid:?} and missing {missing:?}: {error}"
            );
            assert!(
                report.problems.iter().any(|error| matches!(
                    error, crate::BrokerdError::Secrets(source) if reports_removal(source)
                )),
                "check with kid {kid:?} and missing {missing:?}: {report:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_signer_without_jwks_uri_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 300, "https://alpha.example.test", 0o600).await;
    let document = tokio::fs::read_to_string(&path).await.unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let prefix = "      jwksUri:";
    let line = document
        .lines()
        .find(|line| line.starts_with(prefix))
        .unwrap();
    let missing = document.replacen(&format!("{line}\n"), "", 2);
    write(&path, missing.as_bytes()).await;
    let error = load(&path, uid).await.unwrap_err();
    assert!(matches!(
        error,
        SecretMapError::Decode { diagnostic }
            if diagnostic.starts_with("missing field") && diagnostic.ends_with("(jwksUri)")
    ));
}

#[tokio::test]
async fn an_unusable_jwks_uri_is_a_typed_config_error() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 300, "https://alpha.example.test", 0o600).await;
    let document = tokio::fs::read_to_string(&path).await.unwrap();
    let uid = rustix::process::geteuid().as_raw();
    for to in ["http://jwks.example.test/jwks", "/jwks"] {
        let invalid = document.replace(UNREACHABLE_JWKS, to);
        write(&path, invalid.as_bytes()).await;
        let error = load(&path, uid).await.unwrap_err();
        let SecretMapError::SignedJwtValidation { jwt_problems, .. } = error else {
            panic!("expected a typed config error: {error}");
        };
        assert!(
            jwt_problems
                .iter()
                .any(|problem| matches!(problem.source, SignedJwtConfigError::VmJwksUri))
        );
    }
}

#[tokio::test]
async fn signing_is_refused_while_the_jwks_is_unreachable() {
    let directory = tempfile::tempdir().unwrap();
    let capture = CaptureLayer::new();
    let unreachable = issuer(directory.path(), UNREACHABLE_JWKS).await;
    let error = sign(&unreachable)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert!(matches!(error, Err(IssueError::JwksUnreachable)));
    assert_eq!(
        capture
            .events_where(
                "dekopon_brokerd::secrets",
                &[
                    ("category", "jwks-unreachable"),
                    ("error.connect", "true"),
                    ("error.timeout", "false"),
                ],
            )
            .len(),
        1
    );
    let missing = LoopbackServer::once(
        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    );
    let not_found = issuer(directory.path(), &format!("{}/jwks", missing.url())).await;
    let error = sign(&not_found)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert!(matches!(error, Err(IssueError::JwksUnreachable)));
    assert_eq!(
        capture
            .events_where(
                "dekopon_brokerd::token_issuer",
                &[
                    ("category", "jwks-unreachable"),
                    ("http.response.status_code", "404"),
                ],
            )
            .len(),
        1
    );
}

#[tokio::test]
async fn signing_is_refused_while_the_jwks_serves_another_kid() {
    let directory = tempfile::tempdir().unwrap();
    let (_, ours) = published();
    let mut jwks = ours.clone();
    jwks["keys"][0]["kid"] = json!("stale-kid");
    let stale = LoopbackServer::once(&http_json(&jwks));
    let issuer_stale = issuer(directory.path(), &format!("{}/jwks", stale.url())).await;
    assert!(matches!(
        sign(&issuer_stale).await,
        Err(IssueError::JwksKidNotServed)
    ));

    let mut forged = ours;
    forged["keys"][0]["n"] = json!("AQAB");
    let forged = LoopbackServer::once(&http_json(&forged));
    let issuer_forged = issuer(directory.path(), &format!("{}/jwks", forged.url())).await;
    assert!(matches!(
        sign(&issuer_forged).await,
        Err(IssueError::JwksKidNotServed)
    ));

    let empty = LoopbackServer::once(&http_json(&json!({"keys": []})));
    let issuer_empty = issuer(directory.path(), &format!("{}/jwks", empty.url())).await;
    assert!(matches!(
        sign(&issuer_empty).await,
        Err(IssueError::JwksKidNotServed)
    ));
}

#[tokio::test]
async fn signing_is_refused_on_a_malformed_jwks() {
    let directory = tempfile::tempdir().unwrap();
    let server = LoopbackServer::once(&http_json(&json!({"not": "a key set"})));
    let issuer = issuer(directory.path(), &format!("{}/jwks", server.url())).await;
    let capture = CaptureLayer::new();
    let error = sign(&issuer)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert!(matches!(error, Err(IssueError::JwksMalformed)));
    assert_eq!(
        capture
            .events_where(
                "dekopon_brokerd::secrets",
                &[("category", "jwks-malformed"), ("error.class", "Data")],
            )
            .len(),
        1
    );
}

#[tokio::test]
async fn a_rotation_signs_only_after_the_new_kid_is_published() {
    let directory = tempfile::tempdir().unwrap();
    let (kid, jwks) = published();
    let mut previous = jwks.clone();
    previous["keys"][0]["kid"] = json!("previous-kid");
    let server = LoopbackServer::sequence([http_json(&previous), http_json(&jwks)]);
    let issuer = issuer(directory.path(), &format!("{}/jwks", server.url())).await;
    assert!(matches!(
        sign(&issuer).await,
        Err(IssueError::JwksKidNotServed)
    ));
    let issued = sign(&issuer).await.ok().unwrap();
    assert_jwt(
        std::str::from_utf8(issued.token.expose()).unwrap(),
        "https://alpha.example.test",
        ISSUER,
        &kid,
    );
}

fn assert_jwt(token: &str, aud: &str, iss: &str, kid: &str) -> Value {
    let claims = verified_claims(token, kid);
    assert_eq!(
        claims,
        json!({
            "iss": iss,
            "iat": claims["iat"], "exp": claims["exp"], "aud": aud, "jti": claims["jti"],
            "sub": "user-fixture", "org": "org-fixture", "role": "reviewer-fixture", "email": "email-fixture@example.test"
        })
    );
    claims
}

fn verified_claims(token: &str, kid: &str) -> Value {
    let (input, signature) = token.rsplit_once('.').expect("JWT signature");
    let key = GithubAppKey::from_pem(KEY).expect("fixture key");
    UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, key.public_key())
        .verify(
            input.as_bytes(),
            &URL_SAFE_NO_PAD.decode(signature).unwrap(),
        )
        .expect("the public key verifies RS256");
    let (header, claims) = input.split_once('.').expect("JWT header and claims");
    let decode =
        |part| serde_json::from_slice::<Value>(&URL_SAFE_NO_PAD.decode(part).unwrap()).unwrap();
    assert_eq!(decode(header), json!({"alg":"RS256","typ":"JWT","kid":kid}));
    let claims = decode(claims);
    let iat = claims["iat"].as_u64().unwrap();
    let exp = claims["exp"].as_u64().unwrap();
    let jti = claims["jti"].as_str().unwrap();
    assert!(!jti.is_empty());
    assert!((1..=300).contains(&(exp - iat)));
    claims
}

const SECOND_RUNNER: &str = "drn:secret:login/other-runner";
const SECOND_BEARER: &str = "other-fixture-bearer";

async fn vm_broker(directory: &Path, jwks_uri: &str, policy_suffix: &str) -> (Broker, Transport) {
    vm_broker_with(directory, jwks_uri, policy_suffix, |_| {}).await
}

async fn vm_broker_with(
    directory: &Path,
    jwks_uri: &str,
    policy_suffix: &str,
    configure: impl FnOnce(&mut Value),
) -> (Broker, Transport) {
    let map = secret_map_with(
        directory,
        300,
        "https://alpha.example.test",
        0o600,
        jwks_uri,
    )
    .await;
    let other = directory.join("other-runner");
    write(&other, SECOND_BEARER.as_bytes()).await;
    let mut document: Value =
        serde_yaml::from_slice(&tokio::fs::read(&map).await.unwrap()).unwrap();
    configure(&mut document["secrets"]);
    let mut binding = document["secrets"][0].clone();
    binding["drn"] = json!(SECOND_RUNNER);
    binding["source"]["path"] = json!(other);
    binding["bindings"][0]["id"] = json!("other-runner");
    document["secrets"].as_array_mut().unwrap().push(binding);
    write(&map, &serde_json::to_vec(&document).unwrap()).await;
    let catalog = load(&map, rustix::process::geteuid().as_raw())
        .await
        .unwrap();
    let replies = [
        Response {
            status: 201,
            headers: Vec::new(),
            body: json!({"sessionId": SESSION}).to_string().into_bytes(),
        },
        Response {
            status: 200,
            headers: Vec::new(),
            body: OK.as_bytes().to_vec(),
        },
    ];
    let transport = Transport::api_only(
        (
            RUNNER.to_owned(),
            replies.iter().cycle().take(4).cloned().collect(),
        ),
        4,
    );
    let component = directory.join("vm.wasm");
    std::fs::write(&component, vm_component()).unwrap();
    let registry = BrokerProviderRegistry::load([component], BrokerHostLimits::default())
        .await
        .unwrap()
        .with_test_http_transport(transport.clone());
    let capability = "vm.exec".parse().unwrap();
    let provider = "vm".parse().unwrap();
    let caller: dekopon_core::PrincipalId = "caller".parse().unwrap();
    let other: dekopon_core::PrincipalId = "other".parse().unwrap();
    let world = PolicyWorld::new([caller.clone(), other.clone()], [(capability, provider)])
        .unwrap()
        .with_secrets(catalog.drns().cloned());
    let policy = PolicyEngine::new(
            &format!(r#"
            @id("allow-agent")
            permit(principal, action == Dekopon::Action::"agent.prompt",
                   resource);
            @id("allow-exec")
            permit(principal, action == Dekopon::Action::"vm.exec",
                   resource == Dekopon::Provider::"vm");
            @id("allow-login")
            permit(principal, action == Dekopon::Action::"secret.use",
                   resource in Dekopon::Secret::"drn:secret:login")
            when {{ context.sink == "vmPrecondition" }};
            @id("caller-runner")
            permit(principal == Dekopon::Principal::"caller", action == Dekopon::Action::"secret.use",
                   resource == Dekopon::Secret::"{RUNNER_DRN}");
            @id("other-runner")
            permit(principal == Dekopon::Principal::"other", action == Dekopon::Action::"secret.use",
                   resource == Dekopon::Secret::"{SECOND_RUNNER}");
            {policy_suffix}
        "#),
            &world,
        )
        .unwrap();
    let credentials = json!({"vm": {"default": [RUNNER_DRN], "pick": [
        document["secrets"][1]["drn"], document["secrets"][2]["drn"], SECOND_RUNNER
    ]}});
    let constraints = ConstraintCatalog::new([(
        "vm.exec".parse().unwrap(),
        ConstraintSet {
            egress_profile: None,
            provider: "vm".parse().unwrap(),
            effect: EffectKind::ExternalWrite,
            risk: RiskLevel::High,
            constraints: ExecutionConstraints {
                http: Some(HttpConstraints {
                    allowed_hosts: vec![RUNNER.to_owned(), "other.example.test".into()],
                    allowed_methods: vec!["POST".to_owned()],
                    max_requests: 2,
                    max_request_bytes: 64 * 1024,
                    max_response_bytes: 4096,
                    propagate_trace: false,
                    allow_plaintext_loopback: false,
                    request_templates: Vec::new(),
                    web_socket: None,
                    signed_download: None,
                }),
                ..ExecutionConstraints::default()
            },
        },
    )])
    .unwrap()
    .with_agent_credentials(
        serde_json::from_value(json!({"agent": credentials, "builder": credentials})).unwrap(),
    );
    let broker = Broker::new(
        registry,
        "broker-test".parse().unwrap(),
        policy,
        constraints,
        IdentityDirectory::new([(subject("u123"), caller), (subject("u456"), other)]).unwrap(),
        BrokerLimits::default(),
    )
    .unwrap();
    (broker.with_secret_catalog(catalog).unwrap(), transport)
}

fn subject(user: &str) -> dekopon_core::Subject {
    format!("drn:slack:user:t0123abc:{user}").parse().unwrap()
}

async fn boot(
    broker: &Broker,
    user: &str,
    runner: &str,
    change: impl FnOnce(&mut Vec<dekopon_core::VmPrecondition>),
) -> (dekopon_capability::InvocationResult, Vec<u8>) {
    boot_proposing(broker, user, "agent", |secret_use| {
        let dekopon_core::SecretUseProposal::VmPreconditions {
            secret,
            preconditions,
        } = secret_use
        else {
            panic!("expected VM preconditions")
        };
        assert_eq!(secret.as_str(), RUNNER_DRN);
        *secret = runner.parse().unwrap();
        change(preconditions);
    })
    .await
}

async fn boot_proposing(
    broker: &Broker,
    user: &str,
    agent: &str,
    change: impl FnOnce(&mut dekopon_core::SecretUseProposal),
) -> (dekopon_capability::InvocationResult, Vec<u8>) {
    let actor = AuthenticatedContext::new(
        "gateway".parse().unwrap(),
        Actor::Service {
            principal: "gateway".parse().unwrap(),
        },
    )
    .unwrap();
    let attestor = AttestorGrant { namespaces: None };
    let attestation = Attestation::for_subject(
        AttestedSubject::one(subject(user)).unwrap(),
        agent.parse().unwrap(),
    );
    let CommandRunOutcome::Proposed {
        capability,
        input,
        memory: None,
        secret_use: Some(mut secret_use),
    } = broker
        .run_command(
            &actor,
            Some(&attestor),
            Some(&attestation),
            "ssh",
            &["true".into()],
            false,
        )
        .await
        .unwrap()
    else {
        panic!("expected the vm proposal")
    };
    let (host, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
    change(&mut secret_use);
    let invocation = format!("vm-boot-{user}")
        .parse::<dekopon_core::InvocationId>()
        .unwrap();
    let claim = attestation.bound_to(invocation.clone());
    let request = InvocationRequest {
        id: invocation,
        capability,
        trace_parent: "00-0000000000000000000000000000f1c7-00000000000000f1-00"
            .parse()
            .unwrap(),
        input,
        memory: None,
        secret_use: Some(secret_use),
    };
    let outcome = broker
        .invoke(
            &actor,
            Some(&attestor),
            Some(&claim),
            request,
            AssetInputs {
                streams: Some(Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..AssetInputs::default()
            },
        )
        .await
        .unwrap();
    let mut stdout = Vec::new();
    reader.read_to_end(&mut stdout).unwrap();

    (outcome.result, stdout)
}

#[test]
fn vm_proposals_accept_only_login_references_and_reject_the_removed_sink() {
    for proposal in [
        json!({"kind":"vmExecStdin","secret":PERSONA}),
        json!({"kind":"vmPreconditions","secret":RUNNER_DRN,"preconditions":[
            {"name":"site","secret":ROLES}
        ]}),
        json!({"kind":"vmPreconditions","secret":RUNNER_DRN,"preconditions":[
            {"name":"site","secret":PERSONA,"value":"inline"}
        ]}),
    ] {
        assert!(serde_json::from_value::<dekopon_core::SecretUseProposal>(proposal).is_err());
    }
}

fn vm_component() -> Vec<u8> {
    let manifest = json!({
        "apiVersion": "dekopon.dev/provider/v1alpha1", "id": "vm",
        "description": "VM exec fixture", "commandWords": ["ssh"],
        "capabilities": [{
            "id": "vm.exec", "description": "Send an exec to the fixture", "effect": "external-write",
            "risk": "High", "inputSchema": { "type": "object" }
        }]
    }).to_string();
    let proposal = json!({
        "outcome": "proposed", "capability": "vm.exec",
        "input": {"profile":"fixture","name":"default","argv":["true"],"deadlineMs":25000},
        "secretUse": {"kind":"vmPreconditions","secret": RUNNER_DRN, "preconditions":[
            {"name":"site","secret":PERSONA}, {"name":"admin","secret":SECOND_PERSONA}
        ]}
    })
    .to_string();
    let help =
        json!({"outcome":"rendered","stdout":"Usage: ssh\n","stderr":"","status":0}).to_string();
    let create_uri = format!("https://{RUNNER}/prefix/v1/sessions");
    let exec_uri = format!("{create_uri}/{SESSION}/exec");
    let create = r#"{"profile":"fixture","name":"default"}"#;
    let exec = json!({"argv":["true"],"deadlineMs":25000}).to_string();
    let hex = |bytes: &[u8]| {
        bytes
            .iter()
            .map(|byte| format!("\\{byte:02x}"))
            .collect::<String>()
    };
    let manifest_ptr =
        hex(&[256_u32.to_le_bytes(), (manifest.len() as u32).to_le_bytes()].concat());
    let proposal_ptr = hex(&[
        2048_u32.to_le_bytes(),
        (proposal.len() as u32).to_le_bytes(),
    ]
    .concat());
    let help_ptr = hex(&[6144_u32.to_le_bytes(), (help.len() as u32).to_le_bytes()].concat());
    let header = hex(&[
        5332_u32.to_le_bytes(),
        12_u32.to_le_bytes(),
        5350_u32.to_le_bytes(),
        16_u32.to_le_bytes(),
    ]
    .concat());
    wat::parse_str(format!(r#"(component
    (import "dekopon:http/client@1.1.0" (instance $http
        (type $header-record (record (field "name" string) (field "value" (list u8))))
        (export "header" (type $header (eq $header-record)))
        (type $request-record (record (field "method" string) (field "uri" string) (field "headers" (list $header)) (field "body" (list u8))))
        (export "request" (type $request (eq $request-record)))
        (type $response-record (record (field "status" u16) (field "headers" (list $header)) (field "body" (list u8))))
        (export "response" (type $response (eq $response-record)))
        (type $code-enum (enum "invalid-method" "invalid-uri" "invalid-header" "request-too-large" "denied" "host-call-limit" "dns" "connect" "tls" "timeout" "protocol" "response-too-large" "internal"))
        (export "error-code" (type $code (eq $code-enum)))
        (type $error-record (record (field "code" $code) (field "message" string)))
        (export "http-error" (type $error (eq $error-record)))
        (export "send" (func (param "request" $request) (result (result $response (error $error)))))
    ))
    (import "dekopon:stdio/streams@0.1.0" (instance $stdio
        (type $error (enum "closed"))
        (export "write-error" (type $write-error (eq $error)))
        (export "writer" (type $writer (sub resource)))
        (export "stdout" (func (result (own $writer))))
        (export "[method]writer.write" (func (param "self" (borrow $writer)) (param "bytes" (list u8)) (result (result (error $write-error)))))
    ))
    (core module $mem (memory (export "memory") 2)
        (func (export "realloc") (param i32 i32 i32 i32) (result i32) i32.const 65536))
    (core instance $mem (instantiate $mem))
    (alias core export $mem "memory" (core memory $memory))
    (alias core export $mem "realloc" (core func $realloc))
    (core func $send (canon lower (func $http "send") (memory $memory) (realloc $realloc)))
    (core func $stdout (canon lower (func $stdio "stdout")))
    (core func $write (canon lower (func $stdio "[method]writer.write") (memory $memory)))
    (core module $guest
        (import "mem" "memory" (memory 2))
        (import "host" "send" (func $send (param i32 i32 i32 i32 i32 i32 i32 i32 i32)))
        (import "host" "stdout" (func $stdout (result i32)))
        (import "host" "write" (func $write (param i32 i32 i32 i32)))
        (data (i32.const 0) "{manifest_ptr}{proposal_ptr}")
        (data (i32.const 24) "{help_ptr}")
        (data (i32.const 256) "{manifest}")
        (data (i32.const 2048) "{proposal}")
        (data (i32.const 4096) "{create_uri}")
        (data (i32.const 4352) "{exec_uri}")
        (data (i32.const 4608) "{create}")
        (data (i32.const 4864) "{exec}")
        (data (i32.const 5120) "POST")
        (data (i32.const 5312) "{header}")
        (data (i32.const 5332) "content-type")
        (data (i32.const 5350) "application/json")
        (data (i32.const 6144) "{help}")
        (func (export "describe") (result i32) i32.const 0)
        (func (export "run-command") (param i32 i32 i32) (result i32)
            i32.const 24 i32.const 8 local.get 0 i32.load offset=4 i32.const {help_flag_len} i32.eq select)
        (func (export "invoke") (param i32 i32 i32 i32) (result i32)
            i32.const 5120 i32.const 4 i32.const 4096 i32.const {create_uri_len}
            i32.const 5312 i32.const 1 i32.const 4608 i32.const {create_len} i32.const 5504 call $send
            i32.const 5504 i32.load8_u if unreachable end
            i32.const 5120 i32.const 4 i32.const 4352 i32.const {exec_uri_len}
            i32.const 5312 i32.const 1 i32.const 4864 i32.const {exec_len} i32.const 5504 call $send
            i32.const 5504 i32.load8_u if unreachable end
            call $stdout i32.const 5520 i32.load i32.const 5524 i32.load i32.const 5552 call $write
            i32.const 16 i32.const 0 i32.store16
            i32.const 16))
    (core instance $guest (instantiate $guest (with "mem" (instance $mem))
        (with "host" (instance (export "send" (func $send)) (export "stdout" (func $stdout)) (export "write" (func $write))))))
    (func (export "describe") (result string) (canon lift (core func $guest "describe") (memory $memory)))
    (func (export "run-command") (param "argv" (list string)) (param "stdin-piped" bool) (result string)
        (canon lift (core func $guest "run-command") (memory $memory) (realloc $realloc)))
    (func (export "invoke") (param "capability" string) (param "input-json" string) (result (result (error u8)))
        (canon lift (core func $guest "invoke") (memory $memory) (realloc $realloc)))
)"#,
        manifest = hex(manifest.as_bytes()), proposal = hex(proposal.as_bytes()),
        create_uri = hex(create_uri.as_bytes()), exec_uri = hex(exec_uri.as_bytes()),
        help = hex(help.as_bytes()), help_flag_len = "--help".len(),
        create = hex(create.as_bytes()), exec = hex(exec.as_bytes()),
        create_uri_len = create_uri.len(), exec_uri_len = exec_uri.len(),
        create_len = create.len(), exec_len = exec.len(),
    )).unwrap()
}

async fn typed_help(broker: &Broker, user: &str) -> String {
    let attestation = Attestation::for_subject(
        AttestedSubject::one(subject(user)).unwrap(),
        "agent".parse().unwrap(),
    );
    let gateway = AuthenticatedContext::new(
        "gateway".parse().unwrap(),
        Actor::Service {
            principal: "gateway".parse().unwrap(),
        },
    )
    .unwrap();
    let outcome = broker
        .run_command(
            &gateway,
            Some(&AttestorGrant { namespaces: None }),
            Some(&attestation),
            "ssh",
            &["--help".into()],
            false,
        )
        .await
        .unwrap();
    let CommandRunOutcome::Rendered { stdout, .. } = outcome else {
        panic!("expected the help page")
    };
    stdout
}

#[tokio::test]
async fn help_says_which_sites_a_vm_login_is_for_and_shows_no_other_persons_runner() {
    let directory = tempfile::tempdir().unwrap();
    let exact = vm_broker(
        directory.path(),
        UNREACHABLE_JWKS,
        &format!(
            r#"@id("one-site") forbid(principal, action == Dekopon::Action::"secret.use",
                resource == Dekopon::Secret::"{SECOND_PERSONA}");"#
        ),
    )
    .await
    .0;
    let family_directory = tempfile::tempdir().unwrap();
    let family = family_broker(family_directory.path(), UNREACHABLE_JWKS)
        .await
        .0;
    let row = |secret: &str, use_it: &str| {
        let width = RUNNER_DRN.len().max(PERSONA.len());
        format!("  {secret:<width$}  {use_it}\n")
    };
    let runner = format!("used when you name none    POST {RUNNER}/prefix/v1/sessions");
    let mine = format!(
        "Usage: ssh\nLogins you hold for `ssh`. The broker sends them; you never see a key.\n{}",
        row(RUNNER_DRN, &runner)
    );
    assert_eq!(
        typed_help(&exact, "u123").await,
        format!(
            "{mine}{}",
            row(
                PERSONA,
                "put in a VM when it starts, for https://alpha.example.test"
            )
        )
    );
    let page = typed_help(&family, "u123").await;
    assert!(page.starts_with(&mine), "{page}");
    assert!(
        page.contains(&row(
            PERSONA,
            "put in a VM when it starts, for one site of https://*.site.example"
        )),
        "{page}"
    );
    assert!(!page.contains(SECOND_RUNNER), "{page}");
}

#[tokio::test]
async fn two_callers_boot_with_their_own_bearers_and_the_same_two_logins() {
    let (kid, jwks) = published();
    let server = LoopbackServer::sequence(vec![http_json(&jwks); 4]);
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) =
        vm_broker(directory.path(), &format!("{}/jwks", server.url()), "").await;
    let mut receipts = std::collections::BTreeSet::new();
    for (index, (user, runner, bearer)) in [
        ("u123", RUNNER_DRN, RUNNER_BEARER),
        ("u456", SECOND_RUNNER, SECOND_BEARER),
    ]
    .into_iter()
    .enumerate()
    {
        let captured = CaptureLayer::workspace();
        let (result, stdout) = boot(&broker, user, runner, |_| {})
            .with_subscriber(tracing_subscriber::registry().with(captured.clone()))
            .await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        assert_eq!(stdout, OK.as_bytes());
        let requests = transport.requests();
        assert_eq!(requests.len(), (index + 1) * 2);
        let [create, exec] = &requests[index * 2..] else {
            panic!("expected a reservation and an exec")
        };
        assert_eq!(
            create.sent.uri,
            format!("https://{RUNNER}/prefix/v1/sessions")
        );
        assert_eq!(
            exec.sent.uri,
            format!("https://{RUNNER}/prefix/v1/sessions/{SESSION}/exec")
        );
        let header = "x-dekopon-vm-precondition";
        for request in [create, exec] {
            assert_eq!(request.sent.method, "POST");
            assert_eq!(request.sent.body, request.guest.body);
            assert!(
                request
                    .guest
                    .headers
                    .iter()
                    .all(|h| h.name != "authorization" && h.name != header)
            );
            let mut auth = request
                .sent
                .headers
                .iter()
                .filter(|h| h.name == "authorization");
            assert!(
                auth.next()
                    .is_some_and(|h| h.value == format!("Bearer {bearer}").as_bytes())
            );
            assert!(auth.next().is_none());
        }
        assert!(create.sent.headers.iter().all(|h| h.name != header));
        let mut values = exec.sent.headers.iter().filter(|h| h.name == header);
        let encoded = std::str::from_utf8(&values.next().unwrap().value).unwrap();
        assert!(values.next().is_none());
        assert!(encoded.len() <= 16_384);
        let decoded = URL_SAFE_NO_PAD
            .decode(encoded.strip_prefix("v1.").unwrap())
            .unwrap();
        let entries: Vec<Value> = serde_json::from_slice(&decoded).unwrap();
        assert_eq!(entries.len(), 2);
        let seen = format!(
            "{}{result:?}{}{:?}{:?}",
            captured.text(),
            String::from_utf8(stdout).unwrap(),
            create.guest,
            exec.guest
        );
        assert!(!seen.contains(encoded) && !seen.contains(bearer));
        for (entry, (name, aud, iss, drn)) in entries.iter().zip([
            ("site", "https://alpha.example.test", ISSUER, PERSONA),
            (
                "admin",
                "https://beta.example.test",
                SECOND_ISSUER,
                SECOND_PERSONA,
            ),
        ]) {
            assert!(captured.records().iter().any(|record| {
                record.field("slot") == Some(name) && record.field("secret") == Some(drn)
            }));
            assert_eq!(entry.as_object().unwrap().len(), 5);
            assert_eq!(entry["name"], name);
            assert_eq!(entry["kind"], "jwt");
            let token = entry["value"].as_str().unwrap();
            let claims = assert_jwt(token, aud, iss, &kid);
            assert_eq!(entry["id"], claims["jti"]);
            assert_eq!(entry["expiresAt"], claims["exp"]);
            let id = entry["id"].as_str().unwrap();
            assert!(receipts.insert(id.to_owned()));
            assert!(captured.text().contains(id));
            assert!(!seen.contains(token));
        }
    }
    assert_eq!(server.recorded().len(), 4);
    server.join();
}

#[tokio::test]
async fn a_left_out_runner_sends_what_naming_the_default_runner_sends() {
    let (_, jwks) = published();
    let server = LoopbackServer::sequence(vec![http_json(&jwks); 2]);
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) =
        vm_broker(directory.path(), &format!("{}/jwks", server.url()), "").await;
    let site = json!([{ "name": "site", "secret": PERSONA }]);
    let mut seen = Vec::new();
    for proposal in [
        json!({ "kind": "vmPreconditions", "preconditions": site }),
        json!({ "kind": "vmPreconditions", "secret": RUNNER_DRN, "preconditions": site }),
    ] {
        let captured = CaptureLayer::workspace();
        let (result, _) = boot_proposing(&broker, "u123", "agent", |secret_use| {
            *secret_use = serde_json::from_value(proposal).unwrap();
        })
        .with_subscriber(tracing_subscriber::registry().with(captured.clone()))
        .await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        let decisions = captured.events_where(
            "dekopon_broker::audit",
            &[("decision.point", "invocation"), ("secret", RUNNER_DRN)],
        );
        assert_eq!(decisions.len(), 1, "{}", captured.events_text());
        assert!(captured.records().iter().any(|record| {
            record.field("slot") == Some("site") && record.field("secret") == Some(PERSONA)
        }));
        let sent = transport
            .requests()
            .into_iter()
            .skip(seen.len() * 2)
            .map(|request| {
                let headers = request
                    .sent
                    .headers
                    .iter()
                    .map(|header| {
                        let value = String::from_utf8(header.value.clone()).unwrap();
                        let Some(encoded) = value.strip_prefix("v1.") else {
                            return (header.name.clone(), json!(value));
                        };
                        let mut logins: Value =
                            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(encoded).unwrap())
                                .unwrap();
                        // Each signing mints its own token, id and expiry.
                        for login in logins.as_array_mut().unwrap() {
                            for minted in ["value", "id", "expiresAt"] {
                                assert!(login.as_object_mut().unwrap().remove(minted).is_some());
                            }
                        }
                        (header.name.clone(), logins)
                    })
                    .collect::<Vec<_>>();
                (
                    request.sent.method,
                    request.sent.uri,
                    headers,
                    request.sent.body,
                )
            })
            .collect::<Vec<_>>();
        let [(_, _, create, _), (_, _, exec, _)] = sent.as_slice() else {
            panic!("expected a reservation and an exec: {sent:?}")
        };
        let bearer = (
            "authorization".to_owned(),
            json!(format!("Bearer {RUNNER_BEARER}")),
        );
        assert!(create.contains(&bearer) && exec.contains(&bearer));
        assert!(exec.contains(&(
            "x-dekopon-vm-precondition".to_owned(),
            json!([{ "name": "site", "kind": "jwt" }])
        )));
        seen.push(sent);
    }
    assert_eq!(seen[0], seen[1]);
    server.join();
}

#[tokio::test]
async fn disjoint_login_scopes_stop_before_reserving_a_session() {
    let (_, jwks) = published();
    let server = LoopbackServer::once(&http_json(&jwks));
    for (field, scope, names) in [
        ("allowedHosts", json!(["other.example.test"]), "admin"),
        (
            "allowedPaths",
            json!([{"match":"segmentPrefix","path":"/prefix/v1/sessions-other"}]),
            "admin",
        ),
        (
            "allowedPaths",
            json!([{"match":"exact","path":"/prefix/v1/sessions"}]),
            "admin",
        ),
        (
            "allowedPaths",
            json!([{"match":"exact","path":"/prefix/v1/sessions/another/exec"}]),
            "site, admin",
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let (broker, transport) = vm_broker_with(
            directory.path(),
            &format!("{}/jwks", server.url()),
            "",
            |secrets| {
                let admin = &mut secrets[2];
                if field == "allowedHosts" {
                    admin["destinations"] = scope.clone();
                }
                admin["bindings"][0][field] = scope;
            },
        )
        .await;
        let (result, stdout) = boot(&broker, "u123", RUNNER_DRN, |_| {}).await;
        assert!(transport.requests().is_empty(), "{field}");
        assert!(server.recorded().is_empty());
        assert!(stdout.is_empty());
        assert_eq!(result.outcome, InvocationOutcome::Failed);
        assert_eq!(
            result.detail.unwrap().message,
            format!("{names}: no shared exec scope with runner bearer (retryable=false)")
        );
    }
}

#[tokio::test]
async fn a_slow_second_key_lookup_names_only_the_expired_login() {
    let (_, jwks) = published();
    for (second_keys, expected) in [
        (
            jwks.clone(),
            "site: login expired before exec (retryable=true)",
        ),
        (
            json!({"keys":[]}),
            "admin: jwks-kid-not-served (retryable=false); site: login expired before exec (retryable=true)",
        ),
    ] {
        let mut first = Some(http_json(&jwks));
        let server = LoopbackServer::answering(2, move |_| {
            first.take().unwrap_or_else(|| {
                std::thread::sleep(std::time::Duration::from_secs(1));
                http_json(&second_keys)
            })
        });
        let directory = tempfile::tempdir().unwrap();
        let (broker, transport) = vm_broker_with(
            directory.path(),
            &format!("{}/jwks", server.url()),
            "",
            |secrets| {
                secrets[1]["source"]["ttl"] = json!(1);
            },
        )
        .await;
        let (result, stdout) = boot(&broker, "u123", RUNNER_DRN, |_| {}).await;
        assert!(transport.requests().is_empty());
        assert!(stdout.is_empty());
        assert_eq!(result.outcome, InvocationOutcome::Failed);
        assert_eq!(result.detail.unwrap().message, expected);
        server.join();
    }
}

#[tokio::test]
async fn exec_names_only_the_login_outside_the_actual_session() {
    let (_, jwks) = published();
    let server = LoopbackServer::serving(&http_json(&jwks), 2);
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) = vm_broker_with(
        directory.path(),
        &format!("{}/jwks", server.url()),
        "",
        |secrets| {
            secrets[1]["bindings"][0]["allowedPaths"] =
                json!([{"match":"segmentPrefix","path":"/prefix/v1/sessions"}]);
            secrets[2]["bindings"][0]["allowedPaths"][0]["path"] =
                json!("/prefix/v1/sessions/another/exec");
        },
    )
    .await;
    let (result, stdout) = boot(&broker, "u123", RUNNER_DRN, |_| {}).await;
    assert_eq!(transport.requests().len(), 1);
    assert!(stdout.is_empty());
    assert_eq!(result.outcome, InvocationOutcome::Denied);
    assert_eq!(
        result.detail.unwrap().message,
        format!(
            "POST /prefix/v1/sessions/{SESSION}/exec: admin: exec outside login binding (retryable=false)"
        )
    );
    server.join();
}

#[tokio::test]
async fn a_denied_bearer_or_login_and_duplicate_slots_stop_before_signing() {
    let (_, jwks) = published();
    let server = LoopbackServer::once(&http_json(&jwks));
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) = vm_broker(directory.path(), &format!("{}/jwks", server.url()), r#"
        @id("deny-admin")
        forbid(principal, action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"drn:secret:login/beta");"#).await;
    let captured = CaptureLayer::workspace();
    let (result, stdout) = boot(&broker, "u123", RUNNER_DRN, |_| {})
        .with_subscriber(tracing_subscriber::registry().with(captured.clone()))
        .await;
    let refusals = captured.events_where(
        "dekopon_broker::audit",
        &[("decision.reason", "secret-denied")],
    );
    let [refusal] = refusals.as_slice() else {
        panic!("one refusal record: {}", captured.events_text());
    };
    assert_eq!(refusal.field("secret"), Some(SECOND_PERSONA));
    assert_eq!(result.outcome, InvocationOutcome::Denied);
    assert_eq!(
        result.detail.unwrap().message,
        "admin: this login can't be used here (retryable=false)"
    );
    assert!(stdout.is_empty());
    let (result, _) = boot(&broker, "u123", SECOND_RUNNER, |slots| {
        slots[1].name = "site".into()
    })
    .await;
    assert_eq!(result.outcome, InvocationOutcome::Denied);
    assert_eq!(
        result.detail.unwrap().message,
        "runner bearer: drn:secret:login/other-runner can't be used here. Leave out --secret: this chat has a login for ssh (retryable=false); site: duplicate slot (retryable=false); site: this login can't be used here (retryable=false)"
    );
    let (long, _) = boot(&broker, "u123", RUNNER_DRN, |slots| {
        slots.clear();
        for index in 1..=200 {
            slots.push(dekopon_core::VmPrecondition {
                name: format!("admin-{index}"),
                secret: SECOND_PERSONA.parse().unwrap(),
                site: None,
            });
        }
    })
    .await;
    assert_eq!(
        long.detail.unwrap().message,
        "this login can't be used here (retryable=false): #1-#200"
    );
    assert!(transport.requests().is_empty());
    assert!(server.recorded().is_empty());
}

#[tokio::test]
async fn an_unpublished_key_stops_the_whole_boot_and_names_every_failed_login() {
    let (_, jwks) = published();
    let missing = http_json(&json!({"keys":[]}));
    let server = LoopbackServer::sequence([
        http_json(&jwks),
        missing.clone(),
        missing,
        b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_vec(),
    ]);
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) =
        vm_broker(directory.path(), &format!("{}/jwks", server.url()), "").await;
    for expected in [
        "admin: jwks-kid-not-served (retryable=false)",
        "site: jwks-kid-not-served (retryable=false); admin: jwks-unreachable (retryable=true)",
    ] {
        let (result, stdout) = boot(&broker, "u123", RUNNER_DRN, |_| {}).await;
        assert_eq!(result.outcome, InvocationOutcome::Failed);
        assert_eq!(result.detail.unwrap().message, expected);
        assert!(stdout.is_empty());
        assert!(transport.requests().is_empty());
    }
    server.join();
}

#[tokio::test]
async fn invalid_or_duplicate_slots_and_a_foreign_bearer_each_block_an_otherwise_allowed_boot() {
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) = vm_broker(directory.path(), UNREACHABLE_JWKS, "").await;
    let (foreign, _) = boot(&broker, "u123", SECOND_RUNNER, |_| {}).await;
    assert_eq!(foreign.outcome, InvocationOutcome::Denied);
    assert_eq!(
        foreign.detail.unwrap().message,
        "runner bearer: drn:secret:login/other-runner can't be used here. Leave out --secret: this chat has a login for ssh (retryable=false)"
    );
    let (unknown, _) = boot(&broker, "u123", RUNNER_DRN, |slots| {
        slots[1].secret = "drn:secret:login/nowhere".parse().unwrap();
    })
    .await;
    assert_eq!(
        unknown.detail.unwrap().message,
        "admin: this login can't be used here (retryable=false)"
    );
    for (name, reason) in [
        ("site", "site: duplicate slot (retryable=false)"),
        (
            "bad slot",
            "#2: use 1-255 ASCII letters, digits, - or _ (retryable=false)",
        ),
    ] {
        let (result, _) = boot(&broker, "u123", RUNNER_DRN, |slots| {
            slots[1].name = name.into()
        })
        .await;
        assert_eq!(result.outcome, InvocationOutcome::Denied);
        assert_eq!(result.detail.unwrap().message, reason);
    }
    let (empty, _) = boot(&broker, "u123", RUNNER_DRN, Vec::clear).await;
    assert_eq!(empty.outcome, InvocationOutcome::Denied);
    assert_eq!(
        empty.detail.unwrap().message,
        "specify at least one VM login (retryable=false)"
    );
    assert!(transport.requests().is_empty());
}

#[tokio::test]
async fn an_oversized_login_set_never_reaches_the_runner() {
    let directory = tempfile::tempdir().unwrap();
    let (_, jwks) = published();
    let server = LoopbackServer::serving(&http_json(&jwks), 24);
    let (broker, transport) =
        vm_broker(directory.path(), &format!("{}/jwks", server.url()), "").await;
    let (result, _) = boot(&broker, "u123", RUNNER_DRN, |slots| {
        for index in 2..24 {
            slots.push(dekopon_core::VmPrecondition {
                name: format!("test-{index}"),
                secret: PERSONA.parse().unwrap(),
                site: None,
            });
        }
    })
    .await;
    assert_eq!(result.outcome, InvocationOutcome::Failed);
    assert_eq!(
        result.detail.unwrap().message,
        "reduce VM logins to fit the 16384-byte header (retryable=false)"
    );
    assert!(transport.requests().is_empty());
}

#[tokio::test]
async fn an_unusable_bearer_and_failed_logins_reach_the_caller_together() {
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) = vm_broker(directory.path(), UNREACHABLE_JWKS, "").await;
    write(&directory.path().join("runner"), b"short").await;
    let captured = CaptureLayer::new();
    let (result, output) = boot(&broker, "u123", RUNNER_DRN, |_| {})
        .with_subscriber(tracing_subscriber::registry().with(captured.clone()))
        .await;
    let malformed = [
        ("event", "broker_secret_credential_failed"),
        ("secret", RUNNER_DRN),
    ];
    assert_eq!(captured.events_where("dekopon_broker", &malformed).len(), 1);
    assert_eq!(result.outcome, InvocationOutcome::Failed);
    assert_eq!(
        result.detail.unwrap().message,
        "runner bearer: This login needs the operator. Trying again won't help.; site, admin: jwks-unreachable (retryable=true)"
    );
    assert!(output.is_empty());
    assert!(transport.requests().is_empty());
}

type EventArrays = std::collections::BTreeMap<&'static str, Vec<String>>;

#[derive(Clone, Default)]
struct Decisions(std::sync::Arc<std::sync::Mutex<Vec<EventArrays>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Decisions {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() != "dekopon_broker::audit"
            || event.metadata().fields().field("decision.id").is_none()
            || event.metadata().fields().field("secret.sink").is_none()
        {
            return;
        }
        let arrays = opentelemetry::Context::current()
            .get::<Vec<dekopon_telemetry::EventStringArray<opentelemetry::Value>>>()
            .into_iter()
            .flatten()
            .map(|array| {
                let values = array.values.iter().map(ToString::to_string).collect();
                (array.name, values)
            })
            .collect();
        self.0.lock().unwrap().push(arrays);
    }
}

const FAMILY: &str = "https://*.site.example";

async fn family_broker(directory: &Path, jwks_uri: &str) -> (Broker, Transport) {
    vm_broker_with(directory, jwks_uri, "", |secrets| {
        secrets[1]["source"]["aud"] = json!(FAMILY);
    })
    .await
}

fn sent_logins(transport: &Transport) -> Vec<Value> {
    let requests = transport.requests();
    let header = requests
        .last()
        .unwrap()
        .sent
        .headers
        .iter()
        .find(|header| header.name == "x-dekopon-vm-precondition")
        .unwrap();
    let encoded = std::str::from_utf8(&header.value).unwrap();
    let decoded = URL_SAFE_NO_PAD
        .decode(encoded.strip_prefix("v1.").unwrap())
        .unwrap();
    serde_json::from_slice(&decoded).unwrap()
}

#[tokio::test]
async fn one_family_entry_signs_each_site_a_token_of_its_own() {
    let (kid, jwks) = published();
    let server = LoopbackServer::serving(&http_json(&jwks), 2);
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) =
        family_broker(directory.path(), &format!("{}/jwks", server.url())).await;
    let sites = ["https://pr-1.site.example", "https://api.pr-2.site.example"];
    let captured = CaptureLayer::workspace();
    let decisions = Decisions::default();
    let (result, _) = boot(&broker, "u123", RUNNER_DRN, |slots| {
        for (slot, site) in slots.iter_mut().zip(sites) {
            slot.secret = PERSONA.parse().unwrap();
            slot.site = Some(site.to_owned());
        }
    })
    .with_subscriber(
        tracing_subscriber::registry()
            .with(captured.clone())
            .with(decisions.clone()),
    )
    .await;
    assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
    let entries = sent_logins(&transport);
    assert_eq!(entries.len(), 2);
    for (entry, site) in entries.iter().zip(sites) {
        assert_jwt(entry["value"].as_str().unwrap(), site, ISSUER, &kid);
        assert!(captured.records().iter().any(|record| {
            record.field("secret") == Some(PERSONA)
                && record.field("site") == Some(site)
                && record.field("slot") == entry["name"].as_str()
        }));
    }
    server.join();
    let (denied, _) = boot(&broker, "u123", SECOND_RUNNER, |slots| {
        slots[0].site = Some(sites[0].to_owned());
    })
    .with_subscriber(tracing_subscriber::registry().with(decisions.clone()))
    .await;
    assert_eq!(denied.outcome, InvocationOutcome::Denied);
    let decisions = decisions.0.lock().unwrap();
    let [allowed, .., denied] = decisions.as_slice() else {
        panic!("a record for each boot: {decisions:?}")
    };
    assert_eq!(allowed["vm_login.secret"], [PERSONA, PERSONA]);
    assert_eq!(allowed["vm_login.site"], sites);
    assert_eq!(denied["vm_login.secret"], [PERSONA]);
    assert_eq!(denied["vm_login.site"], [sites[0]]);
}

#[tokio::test]
async fn a_site_is_recorded_when_the_runner_is_left_out() {
    let (kid, jwks) = published();
    let server = LoopbackServer::once(&http_json(&jwks));
    let site = "https://pr-1.site.example";
    for (runner_sink, outcome) in [
        ("httpBearer", InvocationOutcome::Succeeded),
        ("httpBot", InvocationOutcome::Denied),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let (broker, transport) = vm_broker_with(
            directory.path(),
            &format!("{}/jwks", server.url()),
            "",
            |secrets| {
                secrets[0]["bindings"][0]["sink"] = json!(runner_sink);
                secrets[1]["source"]["aud"] = json!(FAMILY);
            },
        )
        .await;
        let decisions = Decisions::default();
        let (result, _) = boot_proposing(&broker, "u123", "agent", |secret_use| {
            *secret_use = serde_json::from_value(json!({
                "kind": "vmPreconditions",
                "preconditions": [{ "name": "site", "secret": PERSONA, "site": site }],
            }))
            .unwrap();
        })
        .with_subscriber(tracing_subscriber::registry().with(decisions.clone()))
        .await;
        assert_eq!(result.outcome, outcome, "{runner_sink}: {result:?}");
        if outcome == InvocationOutcome::Succeeded {
            let entries = sent_logins(&transport);
            assert_jwt(entries[0]["value"].as_str().unwrap(), site, ISSUER, &kid);
        } else {
            assert!(transport.requests().is_empty());
        }
        let decisions = decisions.0.lock().unwrap();
        let [decision, ..] = decisions.as_slice() else {
            panic!("a record for {runner_sink}")
        };
        assert_eq!(decision["vm_login.secret"], [PERSONA]);
        assert_eq!(decision["vm_login.site"], [site]);
    }
    server.join();
}

#[tokio::test]
async fn a_site_outside_the_family_stops_the_boot_before_any_login_is_signed() {
    let (_, jwks) = published();
    let server = LoopbackServer::once(&http_json(&jwks));
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) =
        family_broker(directory.path(), &format!("{}/jwks", server.url())).await;
    for site in [
        None,
        Some("https://pr-1.other.example"),
        Some("https://site.example"),
        Some("https://a.site.example.evil.example"),
        Some("https://evilsite.example"),
        Some("https://evil.example/.site.example"),
        Some("https://evil.example#.site.example"),
        Some("https://evil.example@a.site.example"),
        Some("http://a.site.example"),
        Some("https://a.site.example:8443"),
        Some("https://a.site.example:443"),
        Some("https://a.site.example/"),
        Some("https://a.site.example/path"),
        Some("https://A.site.example"),
        Some("https://a.site.example."),
        Some("https://.site.example"),
        Some("https://a..site.example"),
        Some("https://b,a.site.example"),
        Some(FAMILY),
        Some("a.site.example"),
        Some(" https://a.site.example"),
        Some(""),
    ] {
        let (result, stdout) = boot(&broker, "u123", RUNNER_DRN, |slots| {
            slots.swap(0, 1);
            slots[1].site = site.map(str::to_owned);
        })
        .await;
        assert_eq!(result.outcome, InvocationOutcome::Failed, "{site:?}");
        let sentence = match site {
            None => format!(
                "site: {PERSONA} is good for one site of {FAMILY} at a time. Name it: {PERSONA}@https://NAME.site.example"
            ),
            Some(_) => format!(
                "site: {PERSONA} is good only for a site of {FAMILY}. Name one, with no port or path: {PERSONA}@https://NAME.site.example"
            ),
        };
        assert_eq!(result.detail.unwrap().message, sentence, "{site:?}");
        assert!(stdout.is_empty());
    }
    assert!(server.recorded().is_empty());
    assert!(transport.requests().is_empty());
    let (result, _) = boot(&broker, "u123", RUNNER_DRN, |slots| {
        slots.truncate(1);
        slots[0].site = Some("https://a.site.example".into());
    })
    .await;
    assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
    server.join();
}

#[tokio::test]
async fn a_url_given_as_a_site_leaves_no_token_in_the_records() {
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) = family_broker(directory.path(), UNREACHABLE_JWKS).await;
    let good = "https://pr-1.site.example";
    for (runner, outcome) in [
        (RUNNER_DRN, InvocationOutcome::Failed),
        (SECOND_RUNNER, InvocationOutcome::Denied),
    ] {
        for site in [
            "https://pr-2.site.example/?token=synthetic-token",
            "https://pr-2.site.example?token=synthetic-token",
            "https://pr-2.site.example#synthetic-token",
            "https://user:synthetic-token@pr-2.site.example",
            "https://synthetic-token@pr-2.site.example",
            "synthetic-token",
        ] {
            let captured = CaptureLayer::workspace();
            let decisions = Decisions::default();
            let (result, _) = boot(&broker, "u123", runner, |slots| {
                for (slot, site) in slots.iter_mut().zip([site, good]) {
                    slot.secret = PERSONA.parse().unwrap();
                    slot.site = Some(site.to_owned());
                }
            })
            .with_subscriber(
                tracing_subscriber::registry()
                    .with(captured.clone())
                    .with(decisions.clone()),
            )
            .await;
            assert_eq!(result.outcome, outcome, "{site}");
            assert!(!format!("{result:?}").contains("synthetic-token"), "{site}");
            assert!(!captured.text().contains("synthetic-token"), "{site}");
            let decisions = decisions.0.lock().unwrap();
            let [decision, ..] = decisions.as_slice() else {
                panic!("a record for {site}: {decisions:?}")
            };
            assert_eq!(decision["vm_login.secret"], [PERSONA, PERSONA]);
            assert_eq!(
                decision["vm_login.site"],
                ["[not an exact HTTPS origin]", good],
                "{site}"
            );
        }
    }
    assert!(transport.requests().is_empty());
}

#[tokio::test]
async fn an_exact_audience_takes_no_site_or_its_own() {
    let (kid, jwks) = published();
    let server = LoopbackServer::serving(&http_json(&jwks), 4);
    let directory = tempfile::tempdir().unwrap();
    let aud = "https://alpha.example.test:8443";
    let (broker, transport) = vm_broker_with(
        directory.path(),
        &format!("{}/jwks", server.url()),
        "",
        |secrets| secrets[1]["source"]["aud"] = json!(aud),
    )
    .await;
    for (site, recorded) in [(None, None), (Some(aud), Some(vec![aud.to_owned()]))] {
        let decisions = Decisions::default();
        let (result, _) = boot(&broker, "u123", RUNNER_DRN, |slots| {
            slots[0].site = site.map(str::to_owned);
        })
        .with_subscriber(tracing_subscriber::registry().with(decisions.clone()))
        .await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        let entries = sent_logins(&transport);
        assert_jwt(entries[0]["value"].as_str().unwrap(), aud, ISSUER, &kid);
        assert_eq!(
            decisions.0.lock().unwrap()[0].get("vm_login.site"),
            recorded.as_ref()
        );
    }
    server.join();
    let sent = transport.requests().len();
    let (result, _) = boot(&broker, "u123", RUNNER_DRN, |slots| {
        slots[0].site = Some("https://alpha.example.test".into());
    })
    .await;
    assert_eq!(
        result.detail.unwrap().message,
        format!("site: {PERSONA} is good only for {aud}. Leave the site out: {PERSONA}")
    );
    assert_eq!(transport.requests().len(), sent);
}

#[tokio::test]
async fn load_and_check_take_a_family_and_refuse_every_other_wildcard() {
    let directory = tempfile::tempdir().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    for (aud, accepted) in [
        (FAMILY, true),
        ("https://*.pr.site.example", true),
        ("https://alpha.example.test:8443", true),
        ("https://*", false),
        ("https://*.", false),
        ("https://a.*.example", false),
        ("https://a*.site.example", false),
        ("https://*.*.example", false),
        ("https://*..example", false),
        ("https://*.site.example.", false),
        ("https://*.site.example:8443", false),
        ("https://*.site.example/", false),
        ("https://*.192.0.2.1", false),
        ("https://*.Site.example", false),
        ("http://*.site.example", false),
        ("*.site.example", false),
    ] {
        let path = secret_map(directory.path(), 300, aud, 0o600).await;
        for outcome in [
            load(&path, uid).await.map(drop),
            super::load_shapes(&path, uid, None, &mut Vec::new())
                .await
                .map(drop),
        ] {
            if accepted {
                assert!(outcome.is_ok(), "{aud}: {outcome:?}");
                continue;
            }
            let Err(SecretMapError::SignedJwtValidation { jwt_problems, .. }) = outcome else {
                panic!("{aud}: {outcome:?}");
            };
            assert!(
                matches!(
                    jwt_problems.as_slice(),
                    [super::SignedJwtProblem { secret, source: SignedJwtConfigError::Audience }]
                        if secret.as_str() == PERSONA
                ),
                "{aud}: {jwt_problems:?}"
            );
        }
    }
}

const ROLES: &str = "drn:secret:shop/login/*";
const SHOP: &str = r#"
    @id("shop")
    permit(principal, action == Dekopon::Action::"secret.use",
           resource in Dekopon::Secret::"drn:secret:shop/login");
    @id("staff")
    forbid(principal, action == Dekopon::Action::"secret.use",
           resource in Dekopon::Secret::"drn:secret:shop/login/staff");"#;

fn role_entries(entries: &mut Value) {
    entries[1]["drn"] = json!(ROLES);
    let source = &mut entries[1]["source"];
    source.as_object_mut().unwrap().remove("claims");
    source["aud"] = json!(FAMILY);
    source["menu"] = json!("/.well-known/logins");
    entries[2]["drn"] = json!("drn:secret:shop/login/fixed");
}

#[test]
fn a_tool_set_can_grant_one_concrete_role_without_granting_its_descendants() {
    use crate::tools::{Check, ToolProblem, check};
    use dekopon_core::{SecretDrn, SecretSinkKind};
    use dekopon_policy::{Handling, PolicyContext, PolicyRequest, PolicyTarget, SecretSelection};

    let world = PolicyWorld::new(
        ["caller".parse().unwrap()],
        [("vm.exec".parse().unwrap(), "vm".parse().unwrap())],
    )
    .unwrap()
    .with_secrets([SecretDrn::parse_entry(ROLES.into()).unwrap()]);
    let principals = serde_json::from_value(json!({"caller":{"use":["buy"]}})).unwrap();
    let permits = |world: &PolicyWorld, login: &str, mode| {
        let sets = serde_json::from_value(json!({
            "buy":{"agents":["agent"],"actions":["vm.exec"],"login":login}
        }))
        .unwrap();
        check(&principals, &sets, &Default::default(), world, mode)
    };
    for login in ["drn:secret:shop/login", "drn:secret:shop/loginx/buyer"] {
        let bound = world.clone().with_secrets([login.parse().unwrap()]);
        for mode in [Check::Local, Check::GeneratePermits] {
            assert!(matches!(permits(&world, login, mode),
                Err(crate::ConfigError::Tools { problems })
                if matches!(problems.as_slice(), [ToolProblem::UnknownLogin { login: bad, .. }] if bad.as_str() == login)
            ));
        }
        permits(&bound, login, Check::GeneratePermits).unwrap();
    }
    let buyer = "drn:secret:shop/login/buyer";
    permits(&world, buyer, Check::Local).unwrap();
    let generated = permits(&world, buyer, Check::GeneratePermits).unwrap();
    let (policy, _) = PolicyEngine::build("", &generated, &world, Handling::Refuse).unwrap();
    for role in ["buyer", "buyer/admin", "supplier"] {
        let decision = policy.authorize(PolicyRequest {
            principal: "caller".parse().unwrap(),
            target: PolicyTarget::SecretUse {
                secret: format!("drn:secret:shop/login/{role}").parse().unwrap(),
                capability: "vm.exec".parse().unwrap(),
                provider: "vm".parse().unwrap(),
                sink: SecretSinkKind::VmPrecondition,
                selection: SecretSelection::Proposed,
            },
            context: PolicyContext {
                via: Some("dekopon-gatewayd".into()),
                agent: Some("agent".into()),
                ..PolicyContext::default()
            },
        });
        assert!(!decision.errors_present, "{decision:?}");
        assert_eq!(decision.allowed, role == "buyer", "{role}");
    }
}

#[test]
fn role_families_can_only_be_listed_as_picks() {
    for credentials in [
        json!([ROLES]),
        json!({"default":[ROLES]}),
        json!({"egress":[ROLES]}),
    ] {
        assert!(
            serde_json::from_value::<dekopon_broker::ProviderCredentials>(credentials).is_err()
        );
    }
    let short: dekopon_broker::ProviderCredentials =
        serde_json::from_value(json!([RUNNER_DRN, ROLES])).unwrap();
    assert_eq!(short.pick.first().unwrap().as_str(), ROLES);
}

#[tokio::test]
async fn a_pending_pick_does_not_hide_a_family_role_or_its_permit() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 300, FAMILY, 0o600).await;
    let mut doc: Value = serde_yaml::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
    role_entries(&mut doc["secrets"]);
    write(&path, &serde_json::to_vec(&doc).unwrap()).await;
    let catalog = load(&path, crate::current_uid()).await.unwrap();
    let buyer = "drn:secret:shop/login/buyer";
    let agents = serde_json::from_value(json!({
        "agent":{"credentials":{"vm":{"pick":[ROLES]}}},
        "builder":{"credentials":{"vm":{"pick":[buyer]}}}
    }))
    .unwrap();
    let world = crate::policy_world(
        &[],
        &Default::default(),
        &agents,
        &crate::Secrets::Shapes(catalog),
        None,
    )
    .unwrap();
    let policy = PolicyEngine::new(
        r#"@id("buy") permit(principal, action == Dekopon::Action::"secret.use",
            resource == Dekopon::Secret::"drn:secret:shop/login/buyer");"#,
        &world,
    )
    .unwrap();
    let family = dekopon_core::SecretDrn::parse_entry(ROLES.into()).unwrap();
    assert!(
        policy
            .secret_resources(&family)
            .contains(&buyer.parse().unwrap())
    );
    assert!(
        policy
            .secret_use_policies(&family)
            .iter()
            .any(|p| p.id == "buy")
    );
}

async fn check_and_load(path: &Path, document: &Value) -> [Result<(), SecretMapError>; 2] {
    write(path, &serde_json::to_vec(document).unwrap()).await;
    let uid = rustix::process::geteuid().as_raw();
    [
        super::load_shapes(path, uid, None, &mut Vec::new())
            .await
            .map(drop),
        load(path, uid).await.map(drop),
    ]
}

#[tokio::test]
async fn check_and_load_require_whole_final_stars_and_optional_local_menu_paths() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 300, FAMILY, 0o600).await;
    let mut doc: Value = serde_yaml::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
    role_entries(&mut doc["secrets"]);
    doc["secrets"][1]["source"]
        .as_object_mut()
        .unwrap()
        .remove("menu");
    for result in check_and_load(&path, &doc).await {
        result.unwrap();
    }
    for name in [
        "*",
        "shop/*/login",
        "shop/login*",
        "shop/*/*",
        "shop/%2A",
        "shop//login/*",
    ] {
        doc["secrets"][1]["drn"] = json!(format!("drn:secret:{name}"));
        for result in check_and_load(&path, &doc).await {
            assert!(
                matches!(result, Err(SecretMapError::Decode { .. })),
                "{name}: {result:?}"
            );
        }
    }
    doc["secrets"][1]["drn"] = json!(ROLES);
    for value in [
        Value::Null,
        json!([]),
        json!(""),
        json!("//elsewhere"),
        json!("https://site.example"),
        json!("/a/%2f"),
    ] {
        doc["secrets"][1]["source"]["menu"] = value.clone();
        for result in check_and_load(&path, &doc).await {
            if value.is_string() {
                assert!(
                    matches!(result, Err(SecretMapError::SignedJwtValidation {ref jwt_problems,..})
                    if matches!(jwt_problems.as_slice(), [super::SignedJwtProblem { source: SignedJwtConfigError::Menu, .. }])),
                    "{value}: {result:?}"
                );
            } else {
                assert!(
                    matches!(result, Err(SecretMapError::Decode { .. })),
                    "{value}: {result:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn check_and_load_report_wrong_sources_overlaps_and_claim_conflicts_together() {
    let directory = tempfile::tempdir().unwrap();
    let path = secret_map(directory.path(), 300, FAMILY, 0o600).await;
    let mut doc: Value = serde_yaml::from_slice(&tokio::fs::read(&path).await.unwrap()).unwrap();
    role_entries(&mut doc["secrets"]);
    let mut invalid = doc.clone();
    invalid["secrets"][0]["drn"] = json!("drn:secret:runner/*");
    invalid["secrets"][2]["drn"] = json!("drn:secret:shop/login/staff/*");
    for result in check_and_load(&path, &invalid).await {
        let Err(SecretMapError::SignedJwtValidation { jwt_problems, .. }) = result else {
            panic!("{result:?}");
        };
        assert!(
            jwt_problems
                .iter()
                .any(|p| matches!(p.source, SignedJwtConfigError::RoleSource))
        );
        assert!(jwt_problems.iter().any(|p| matches!(&p.source, SignedJwtConfigError::Overlap(parent) if parent.as_str() == ROLES)));
        assert!(
            jwt_problems
                .iter()
                .any(|p| matches!(p.source, SignedJwtConfigError::RoleClaims))
        );
    }
    let claims = doc["secrets"][2]["source"]
        .as_object_mut()
        .unwrap()
        .remove("claims")
        .unwrap();
    for result in check_and_load(&path, &doc).await {
        assert!(
            matches!(result, Err(SecretMapError::SignedJwtValidation {ref jwt_problems,..})
            if jwt_problems.iter().any(|p| matches!(p.source, SignedJwtConfigError::RoleClaims)))
        );
    }
    doc["secrets"][2]["source"]["claims"] = claims;
    doc["secrets"][1]["source"]["ttl"] = json!("{{ .ttl }}");
    let [check, _] = check_and_load(&path, &doc).await;
    check.unwrap();
    doc["secrets"][1]["source"]["claims"] = doc["secrets"][2]["source"]["claims"].clone();
    let [check, _] = check_and_load(&path, &doc).await;
    assert!(matches!(
        check,
        Err(SecretMapError::SignedJwtValidation { .. })
    ));
}

#[tokio::test]
async fn role_tokens_bind_the_caller_agent_site_and_full_suffix_and_exact_entries_win() {
    let (kid, jwks) = published();
    let server = LoopbackServer::serving(&http_json(&jwks), 6);
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) = vm_broker_with(
        directory.path(),
        &format!("{}/jwks", server.url()),
        SHOP,
        role_entries,
    )
    .await;
    let mut ids = std::collections::BTreeSet::new();
    for (user, principal, agent, runner, site) in [
        ("u123", "caller", "agent", None, "https://a.site.example"),
        (
            "u456",
            "other",
            "builder",
            Some(SECOND_RUNNER),
            "https://b.site.example",
        ),
    ] {
        let (result, stdout) = boot_proposing(&broker, user, agent, |proposal| {
            *proposal = serde_json::from_value(json!({
                "kind":"vmPreconditions", "secret":runner, "preconditions":[
                    {"name":"one","secret":"drn:secret:shop/login/buyer","site":site},
                    {"name":"two","secret":"drn:secret:shop/login/vendor/admin","site":site},
                    {"name":"three","secret":"drn:secret:shop/login/fixed"}
                ]
            }))
            .unwrap();
        })
        .await;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        assert_eq!(stdout, OK.as_bytes());
        let entries = sent_logins(&transport);
        assert_eq!(entries.len(), 3);
        for (entry, role) in entries.iter().zip(["buyer", "vendor/admin"]) {
            let claims = verified_claims(entry["value"].as_str().unwrap(), &kid);
            let iat = claims["iat"].as_u64().unwrap();
            assert_eq!(
                claims,
                json!({
                    "iss":ISSUER, "iat":iat, "exp":iat+300, "jti":entry["id"], "aud":site,
                    "sub":format!("drn:principal:{principal}"),
                    "act":{"sub":format!("drn:agent:{agent}")}, "role":role
                })
            );
            assert!(ids.insert(entry["id"].as_str().unwrap().to_owned()));
        }
        assert_jwt(
            entries[2]["value"].as_str().unwrap(),
            "https://beta.example.test",
            SECOND_ISSUER,
            &kid,
        );
    }
    assert_eq!(transport.requests().len(), 4);
    server.join();
}

#[tokio::test]
async fn a_denied_role_stops_all_signing_and_the_report_keeps_the_narrower_forbid() {
    let (_, jwks) = published();
    let server = LoopbackServer::once(&http_json(&jwks));
    let directory = tempfile::tempdir().unwrap();
    let (broker, transport) = vm_broker_with(
        directory.path(),
        &format!("{}/jwks", server.url()),
        SHOP,
        role_entries,
    )
    .await;
    let access = broker.credential_access();
    let row = access
        .credentials
        .iter()
        .find(|row| row.secret.as_str() == ROLES)
        .unwrap();
    assert_eq!(
        row.policies
            .iter()
            .map(|p| p.id.as_str())
            .collect::<Vec<_>>(),
        ["shop", "staff"]
    );
    assert!(row.policies.iter().all(|p| p.flags.is_empty()));
    for path in [
        "login/staff/admin",
        "login/staff/x/y",
        "login",
        "loginx/buyer",
    ] {
        let drn = format!("drn:secret:shop/{path}");
        let (result, _) = boot(&broker, "u123", RUNNER_DRN, |slots| {
            slots[0].secret = "drn:secret:shop/login/buyer".parse().unwrap();
            slots[1].secret = drn.parse().unwrap();
            for slot in slots {
                slot.site = Some("https://a.site.example".into());
            }
        })
        .await;
        assert_eq!(result.outcome, InvocationOutcome::Denied, "{path}");
        if path.starts_with("login/staff/") {
            assert_eq!(
                result.detail.unwrap().message,
                format!(
                    "{drn}: this role can't be used here. Try another role or see --help (retryable=false)"
                )
            );
        }
    }
    assert!(server.recorded().is_empty());
    assert!(transport.requests().is_empty());
}

#[tokio::test]
async fn only_a_caller_with_an_open_role_sees_the_menu() {
    let directory = tempfile::tempdir().unwrap();
    let (broker, _) = vm_broker_with(
        directory.path(),
        UNREACHABLE_JWKS,
        r#"
        @id("branch")
        permit(principal == Dekopon::Principal::"caller", action == Dekopon::Action::"secret.use",
               resource in Dekopon::Secret::"drn:secret:shop/login/staff");
        @id("children-only")
        forbid(principal, action == Dekopon::Action::"secret.use",
               resource == Dekopon::Secret::"drn:secret:shop/login/staff");
        @id("only-fixed")
        permit(principal == Dekopon::Principal::"other", action == Dekopon::Action::"secret.use",
               resource == Dekopon::Secret::"drn:secret:shop/login/fixed");"#,
        role_entries,
    )
    .await;
    let help = typed_help(&broker, "u123").await;
    assert_eq!(
        help.lines()
            .filter(|line| line.contains("shop/login"))
            .collect::<Vec<_>>(),
        [
            "  drn:secret:shop/login/ROLE  for one site of https://*.site.example  roles: https://SITE/.well-known/logins"
        ]
    );
    let other = typed_help(&broker, "u456").await;
    assert!(other.contains("drn:secret:shop/login/fixed"));
    assert!(!other.contains("ROLE") && !other.contains("roles:"));
}
