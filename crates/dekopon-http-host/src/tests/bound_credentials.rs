use std::time::Duration;

use dekopon_capability::{HttpPathRule, SecretUseGrantError};
use dekopon_core::{Redacted, SecretBytes, SecretSinkKind};
use dekopon_test_support::LoopbackServer;

use super::support::{credential_for, grant, header_grant, secret_grant};
use crate::{
    BoundCredential, BufferedHttpClient, ConfigurationError, ErrorCode, Header, HttpCallEvidence,
    HttpHostCeilings, MIN_CREDENTIAL_BYTES, PolicyViolation, Request,
};

#[test]
fn bound_credentials_fail_closed_on_structural_problems() {
    let secret = || Redacted::new("fixture-secret-value".to_owned());
    let destinations = || vec!["api.example.test".to_owned()];
    for (scheme, secret, destinations) in [
        ("", secret(), destinations()),
        ("Bea rer", secret(), destinations()),
        ("Bearer", Redacted::new(String::new()), destinations()),
        ("Bearer", Redacted::new("x".repeat(15)), destinations()),
        (
            "Bearer",
            Redacted::new("phrase shaped secret".to_owned()),
            destinations(),
        ),
        (
            "Bearer",
            Redacted::new("tab\tseparated-secret".to_owned()),
            destinations(),
        ),
        ("Bearer", Redacted::new("x".repeat(4097)), destinations()),
        (
            "Bearer",
            Redacted::new("bad\r\nheader-value-here".to_owned()),
            destinations(),
        ),
        ("Bearer", secret(), Vec::new()),
        (
            "Bearer",
            secret(),
            vec!["https://api.example.test/path".to_owned()],
        ),
        ("Bearer", secret(), vec!["*.example.test".to_owned()]),
    ] {
        assert!(matches!(
            BoundCredential::bearer(scheme, secret, destinations),
            Err(ConfigurationError::InvalidCredential { .. })
        ));
    }
    BoundCredential::bearer(
        "Bearer",
        Redacted::new("x".repeat(MIN_CREDENTIAL_BYTES)),
        destinations(),
    )
    .expect("a minimum-length secret is a valid credential");
    let error = BoundCredential::bearer(
        "Bearer",
        Redacted::new("tell-nobody-not-even-once\n".to_owned()),
        destinations(),
    )
    .expect_err("control bytes are refused");
    assert!(!error.to_string().contains("tell-nobody"), "{error}");
}

#[test]
fn only_bearer_and_anonymous_grants_can_name_subdomains() {
    let host = "*.example.com";
    for sink in [
        SecretSinkKind::HttpBot,
        SecretSinkKind::HttpHeader,
        SecretSinkKind::HttpBasic,
        SecretSinkKind::VmEgressProfile,
        SecretSinkKind::VmPrecondition,
    ] {
        assert_eq!(
            secret_grant(host, sink, None, "/").validate(),
            Err(SecretUseGrantError::InvalidHosts {
                hosts: vec![host.into()]
            }),
            "{sink:?}"
        );
    }
    for sink in [SecretSinkKind::Nothing, SecretSinkKind::HttpBearer] {
        assert_eq!(secret_grant(host, sink, None, "/").validate(), Ok(()));
    }
    let grant = secret_grant(host, SecretSinkKind::HttpBearer, None, "/");
    let stored =
        BoundCredential::secret_bearer(SecretBytes::new(b"fixture-bearer-token".to_vec()), &grant)
            .unwrap();
    assert!(!stored.matches("a.example.com", 443, "https"));
}

#[test]
fn drn_credential_identity_commits_the_complete_effective_scope() {
    let original = secret_grant(
        "api.example.test",
        SecretSinkKind::HttpBearer,
        None,
        "/v1/allowed",
    );
    let credential = BoundCredential::secret_bearer(
        SecretBytes::new(b"fixture-bearer-token".to_vec()),
        &original,
    )
    .expect("credential");
    let mut swapped = original;
    swapped.allowed_paths = vec![HttpPathRule::Exact {
        path: "/v1/other".to_owned(),
    }];
    let error = BufferedHttpClient::authorized_with_secret_credential(
        grant("api.example.test".to_owned(), "GET"),
        swapped,
        credential,
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect_err("same DRN and binding id cannot hide a swapped scope");
    assert!(matches!(
        error,
        ConfigurationError::InvalidCredential { .. }
    ));
}

#[test]
fn bound_credentials_never_render_their_value() {
    let credential = credential_for("api.example.test");
    let debug = format!("{credential:?}");
    assert!(!debug.contains("fixture-secret-value"), "{debug}");
    assert!(debug.contains("api.example.test"), "{debug}");
}

#[tokio::test(flavor = "multi_thread")]
async fn injects_a_destination_bound_credential_after_guest_checks() {
    let response: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
    let plain_server = LoopbackServer::once(response);
    let plain_authority = plain_server.authority().to_owned();
    let server = LoopbackServer::once(response);
    let authority = server.authority().to_owned();

    let request_to = |authority: &str| Request {
        method: "GET".to_owned(),
        uri: format!("http://{authority}/pulls/7"),
        headers: vec![Header {
            name: "x-probe".to_owned(),
            value: b"one".to_vec(),
        }],
        body: Vec::new(),
    };

    let mut plain = BufferedHttpClient::authorized(
        grant(plain_authority.clone(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization");
    plain
        .send(request_to(&plain_authority))
        .await
        .expect("uncredentialed request succeeds");

    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let facts = std::sync::Arc::clone(&seen);
    let mut credentialed = BufferedHttpClient::authorized_with_credential(
        grant(authority.clone(), "GET"),
        Some(credential_for(&authority)),
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization")
    .with_request_authorizer(std::sync::Arc::new(move |request| {
        facts.lock().expect("facts").push(request);
        Ok(())
    }));
    credentialed
        .send(request_to(&authority))
        .await
        .expect("credentialed request succeeds");

    let plain_request =
        String::from_utf8(plain_server.request()).expect("fixture request is UTF-8");
    assert!(
        !plain_request.to_ascii_lowercase().contains("authorization"),
        "{plain_request}"
    );
    let request = String::from_utf8(server.request()).expect("fixture request is UTF-8");
    assert!(
        request.contains("authorization: Bearer fixture-secret-value"),
        "{request}"
    );

    let seen = seen.lock().expect("facts");
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].headers,
        vec![("x-probe".to_owned(), b"one".to_vec())]
    );
    let plain_evidence = plain.into_evidence();
    let evidence = credentialed.into_evidence();
    assert!(!plain_evidence[0].credential_injected);
    assert!(evidence[0].credential_injected);
    let authority_delta = authority.len() as i64 - plain_authority.len() as i64;
    assert_eq!(
        evidence[0].request_bytes as i64 - authority_delta,
        plain_evidence[0].request_bytes as i64
    );

    plain_server.join();
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn drn_bound_basic_auth_is_rendered_only_for_the_exact_path() {
    let response: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
    let server = LoopbackServer::once(response);
    let authority = server.authority().to_owned();
    let secret = secret_grant(
        &authority,
        SecretSinkKind::HttpBasic,
        Some("userA"),
        "/api/v1/thing",
    );
    let credential =
        BoundCredential::secret_basic(SecretBytes::new(b"fixture-password".to_vec()), &secret)
            .expect("valid Basic credential");
    let mut client = BufferedHttpClient::authorized_with_secret_credential(
        grant(authority.clone(), "GET"),
        secret,
        credential,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid secret authorization");
    let request = || Request {
        method: "GET".to_owned(),
        uri: format!("http://{authority}/api/v1/thing"),
        headers: Vec::new(),
        body: Vec::new(),
    };
    client.send(request()).await.expect("exact path succeeds");
    assert_eq!(
        client.send(request()).await.unwrap_err().code,
        ErrorCode::HostCallLimit
    );
    assert_eq!(
        client.policy_violation(),
        Some(&PolicyViolation::HostCallLimit { max_requests: None })
    );
    assert_eq!(
        client.send(request()).await.unwrap_err().code,
        ErrorCode::HostCallLimit
    );
    assert_eq!(
        client.policy_violation(),
        Some(&PolicyViolation::HostCallLimit {
            max_requests: Some(2)
        })
    );
    let request = String::from_utf8(server.request()).expect("request is UTF-8");
    assert!(
        request.contains("authorization: Basic dXNlckE6Zml4dHVyZS1wYXNzd29yZA=="),
        "{request}"
    );
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn secret_scope_denies_path_prefix_confusion_and_queries_before_connection() {
    let secret = secret_grant(
        "127.0.0.1:9",
        SecretSinkKind::HttpBearer,
        None,
        "/api/v1/thing",
    );
    for uri in [
        "http://127.0.0.1:9/api/v1/things",
        "http://127.0.0.1:9/api/v1/thing?reflect=authorization",
        "http://127.0.0.1:9/api/v1/other",
        "http://127.0.0.1:9/api/v1/%74hing",
        "http://127.0.0.1:9\\api\\v1\\thing",
        "http://127.0.0.1:9/api/v1/x/../thing",
        "http://127.0.0.1:9/api//v1/thing",
    ] {
        let credential = BoundCredential::secret_bearer(
            SecretBytes::new(b"fixture-bearer-token".to_vec()),
            &secret,
        )
        .expect("credential");
        let mut client = BufferedHttpClient::authorized_with_secret_credential(
            grant("127.0.0.1:9".to_owned(), "GET"),
            secret.clone(),
            credential,
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .expect("context");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: uri.to_owned(),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("scope confusion is denied");
        assert_eq!(error.code, ErrorCode::Denied, "{uri}");
    }
}

#[test]
fn a_drn_bound_bearer_secret_below_the_floor_is_refused() {
    let grant = secret_grant("api.example.test", SecretSinkKind::HttpBearer, None, "/v1");
    let error = BoundCredential::secret_bearer(
        SecretBytes::new(vec![b'x'; MIN_CREDENTIAL_BYTES - 1]),
        &grant,
    )
    .expect_err("a short resolved secret is refused");
    assert!(error.to_string().contains("16-byte minimum"), "{error}");
    assert!(!error.to_string().contains('x'), "{error}");
    BoundCredential::secret_bearer(SecretBytes::new(vec![b'x'; MIN_CREDENTIAL_BYTES]), &grant)
        .expect("a minimum-length resolved secret is a valid credential");
}

#[test]
fn a_drn_bound_basic_secret_below_the_floor_is_refused() {
    let grant = secret_grant(
        "api.example.test",
        SecretSinkKind::HttpBasic,
        Some("userA"),
        "/v1",
    );
    let error = BoundCredential::secret_basic(
        SecretBytes::new(vec![b'x'; MIN_CREDENTIAL_BYTES - 1]),
        &grant,
    )
    .expect_err("a short resolved password is refused");
    assert!(error.to_string().contains("16-byte minimum"), "{error}");
    assert!(!error.to_string().contains('x'), "{error}");
    BoundCredential::secret_basic(SecretBytes::new(vec![b'x'; MIN_CREDENTIAL_BYTES]), &grant)
        .expect("a minimum-length resolved password is a valid credential");
}

#[test]
fn a_header_secret_passes_the_bearer_shape_checks() {
    let grant = header_grant("api.example.test");
    for secret in [
        "too-short",
        "sixteen bytes with spaces",
        "sixteen-bytes\r\nx: y",
    ] {
        let error = BoundCredential::secret_header(SecretBytes::new(secret.into()), &grant)
            .expect_err("a malformed key is refused");
        assert!(!error.to_string().contains(secret), "{error}");
    }
    BoundCredential::secret_header(SecretBytes::new(b"fixture-header-key".to_vec()), &grant)
        .expect("a token-shaped key is accepted");
}

#[tokio::test(flavor = "multi_thread")]
async fn refuses_destinations_outside_the_credential_binding() {
    let mut client = BufferedHttpClient::authorized_with_credential(
        grant("127.0.0.1:9".to_owned(), "GET"),
        Some(credential_for("other.example.test")),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("valid fixture authorization");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: "http://127.0.0.1:9/".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("unbound destinations are refused, not sent unauthenticated");
    assert_eq!(error.code, ErrorCode::Denied);
    assert!(matches!(
        client.policy_violation(),
        Some(PolicyViolation::Denied(_))
    ));
    let evidence = client.into_evidence();
    assert_eq!(evidence.len(), 1);
    assert_eq!(evidence[0].authority, "127.0.0.1:9");
    assert_eq!(evidence[0].status, None);
    assert!(!evidence[0].credential_injected);
}

#[tokio::test(flavor = "multi_thread")]
async fn guest_authorization_is_rejected_not_overwritten_when_a_credential_exists() {
    let mut client = BufferedHttpClient::authorized_with_credential(
        grant("127.0.0.1:9".to_owned(), "GET"),
        Some(credential_for("127.0.0.1:9")),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("valid fixture authorization");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: "http://127.0.0.1:9/".to_owned(),
            headers: vec![Header {
                name: "authorization".to_owned(),
                value: b"Bearer guest-supplied".to_vec(),
            }],
            body: Vec::new(),
        })
        .await
        .expect_err("guest authorization must still be rejected");
    assert_eq!(error.code, ErrorCode::InvalidHeader);
}

#[test]
fn credential_evidence_flag_defaults_for_old_records_and_serializes_compactly() {
    let old_record = r#"{"method":"GET","authority":"api.example.test:443","requestBytes":10,"responseBytes":20}"#;
    let evidence =
        serde_json::from_str::<HttpCallEvidence>(old_record).expect("old records still parse");
    assert!(!evidence.credential_injected);
    let serialized = serde_json::to_string(&evidence).expect("serializes");
    assert!(!serialized.contains("credentialInjected"), "{serialized}");

    let injected = HttpCallEvidence {
        credential_injected: true,
        ..evidence
    };
    let serialized = serde_json::to_string(&injected).expect("serializes");
    assert!(
        serialized.contains("\"credentialInjected\":true"),
        "{serialized}"
    );
}
