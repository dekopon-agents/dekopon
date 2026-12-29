use std::time::Duration;

use dekopon_capability::{HttpConstraints, HttpPathRule, SecretUseGrant};
use dekopon_core::{Redacted, SecretBytes, SecretSinkKind};
use dekopon_test_support::LoopbackServer;

use super::support::{grant, secret_grant};
use crate::{
    BoundCredential, BufferedHttpClient, EGRESS_PUSH_HEADER, EGRESS_RETURN_HEADER,
    EgressPushHeaders, ErrorCode, Header, HttpHostCeilings, Request,
};

#[tokio::test(flavor = "multi_thread")]
async fn a_vm_session_response_header_reaches_evidence_only_in_canonical_form() {
    const SESSION: &str = "019a3c2e-7b4d-7c1a-9e2f-0123456789ab";
    let cases = [
        (Some(SESSION), Some(SESSION)),
        (Some("019A3C2E-7B4D-7C1A-9E2F-0123456789AB"), None),
        (Some("019a3c2e-7b4d-4c1a-9e2f-0123456789ab"), None),
        (None, None),
    ];
    for (header, recorded) in cases {
        let session = header
            .map(|value| format!("x-dekopon-vm-session: {value}\r\n"))
            .unwrap_or_default();
        let server = LoopbackServer::once(
            format!("HTTP/1.1 201 Created\r\n{session}Content-Length: 2\r\nConnection: close\r\n\r\n{{}}")
                .as_bytes(),
        );
        let authority = server.authority().to_owned();
        let mut client = BufferedHttpClient::authorized(
            grant(authority.clone(), "POST"),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        let response = client
            .send(Request {
                method: "POST".to_owned(),
                uri: format!("http://{authority}/v1/sessions"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect("bounded request succeeds");
        let returned = response
            .headers
            .iter()
            .find(|header| header.name == "x-dekopon-vm-session")
            .map(|header| header.value.as_slice());
        assert_eq!(returned, header.map(str::as_bytes));
        let evidence = client.into_evidence();
        assert_eq!(
            evidence[0]
                .vm_session
                .as_ref()
                .map(dekopon_core::VmSession::as_str),
            recorded
        );
        server.join();
    }
}

fn generated(label: &str) -> String {
    use std::hash::{BuildHasher as _, RandomState};
    let state = RandomState::new();
    format!(
        "{label}-{:016x}{:016x}",
        state.hash_one(1_u8),
        state.hash_one(2_u8)
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn the_egress_push_rides_each_vm_call_and_its_return_never_reaches_the_guest() {
    let returned = "v1.eyJhcHBsaWVkIjp0cnVlfQ";
    let server = LoopbackServer::serving(
        format!(
            "HTTP/1.1 200 OK\r\n{EGRESS_RETURN_HEADER}: {returned}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
        )
        .as_bytes(),
        2,
    );
    let authority = server.authority().to_owned();
    let secret = SecretUseGrant {
        allowed_methods: vec!["POST".to_owned()],
        allowed_paths: vec![HttpPathRule::SegmentPrefix {
            path: "/v1/sessions".to_owned(),
        }],
        max_injections: 2,
        ..secret_grant(&authority, SecretSinkKind::HttpBearer, None, "/v1/sessions")
    };
    let every = generated("v1.every");
    let exec = generated("v1.exec");
    let credential =
        BoundCredential::secret_bearer(SecretBytes::new(generated("runner").into_bytes()), &secret)
            .expect("valid runner credential")
            .with_egress_push(
                EgressPushHeaders {
                    every: Redacted::new(every.clone()),
                    exec: Redacted::new(exec.clone()),
                },
                vec![SecretBytes::new(generated("pushed").into_bytes())],
            )
            .expect("valid push");
    let mut client = BufferedHttpClient::authorized_with_secret_credential(
        HttpConstraints {
            max_requests: 3,
            ..grant(authority.clone(), "POST")
        },
        secret,
        credential,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid secret authorization");

    let forged = client
        .send(Request {
            method: "POST".to_owned(),
            uri: format!("http://{authority}/v1/sessions"),
            headers: vec![Header {
                name: EGRESS_PUSH_HEADER.to_owned(),
                value: b"v1.guest".to_vec(),
            }],
            body: Vec::new(),
        })
        .await
        .expect_err("the guest cannot set the push header");
    assert_eq!(forged.code, ErrorCode::InvalidHeader);

    for (path, push) in [("/v1/sessions", &every), ("/v1/sessions/s-1/exec", &exec)] {
        let response = client
            .send(Request {
                method: "POST".to_owned(),
                uri: format!("http://{authority}{path}"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect("bounded request succeeds");
        assert!(
            response
                .headers
                .iter()
                .all(|header| header.name != EGRESS_RETURN_HEADER)
        );
        let request = String::from_utf8(server.request()).expect("request is UTF-8");
        let pushes = request
            .lines()
            .filter(|line| line.starts_with(EGRESS_PUSH_HEADER))
            .collect::<Vec<_>>();
        assert_eq!(
            pushes,
            [format!("{EGRESS_PUSH_HEADER}: {push}")],
            "{request}"
        );
    }
    let captured = client.take_egress_returns();
    assert_eq!(
        captured
            .iter()
            .map(|capture| (capture.call, capture.value.expose()))
            .collect::<Vec<_>>(),
        [(0, returned.as_bytes()), (1, returned.as_bytes())]
    );
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_response_reflecting_the_egress_push_is_refused() {
    let push = &generated("v1.reflected");
    let server = LoopbackServer::once(
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{push}",
            push.len()
        )
        .as_bytes(),
    );
    let authority = server.authority().to_owned();
    let secret = SecretUseGrant {
        allowed_methods: vec!["POST".to_owned()],
        ..secret_grant(&authority, SecretSinkKind::HttpBearer, None, "/v1/sessions")
    };
    let credential =
        BoundCredential::secret_bearer(SecretBytes::new(generated("runner").into_bytes()), &secret)
            .expect("valid runner credential")
            .with_egress_push(
                EgressPushHeaders {
                    every: Redacted::new(push.clone()),
                    exec: Redacted::new(push.clone()),
                },
                Vec::new(),
            )
            .expect("valid push");
    let mut client = BufferedHttpClient::authorized_with_secret_credential(
        grant(authority.clone(), "POST"),
        secret,
        credential,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid secret authorization");

    let error = client
        .send(Request {
            method: "POST".to_owned(),
            uri: format!("http://{authority}/v1/sessions"),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("a reflected push is refused");
    assert_eq!(error.code, ErrorCode::Denied);
    assert!(!error.message.contains(push));
    server.join();
}

const EXEC: &str = "/v1/sessions/fixture/exec";

fn vm_client(
    authority: &str,
    header: &str,
    secrets: &[String; 3],
    expires_at: u64,
) -> BufferedHttpClient {
    let bearer = SecretUseGrant {
        allowed_methods: vec!["POST".into()],
        allowed_paths: vec![HttpPathRule::SegmentPrefix {
            path: "/v1/sessions".into(),
        }],
        max_injections: 2,
        ..secret_grant(authority, SecretSinkKind::HttpBearer, None, EXEC)
    };
    let logins = secrets[1..]
        .iter()
        .zip(["site", "admin"])
        .map(|(value, name)| {
            let grant = SecretUseGrant {
                allowed_methods: vec!["POST".into()],
                ..secret_grant(authority, SecretSinkKind::VmPrecondition, None, EXEC)
            };
            (
                super::VmLogin {
                    name: name.into(),
                    grant,
                    expires_at: if name == "site" { expires_at } else { u64::MAX },
                },
                SecretBytes::new(value.as_bytes().to_vec()),
            )
        })
        .collect();
    let credential =
        BoundCredential::secret_bearer(SecretBytes::new(secrets[0].as_bytes().to_vec()), &bearer)
            .unwrap()
            .with_vm_preconditions(SecretBytes::new(header.as_bytes().to_vec()), logins)
            .unwrap();
    BufferedHttpClient::authorized_with_secret_credential(
        grant(authority.to_owned(), "POST"),
        bearer,
        credential,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .unwrap()
}

fn vm_request(authority: &str, path: &str) -> Request {
    Request {
        method: "POST".into(),
        uri: format!("http://{authority}{path}"),
        headers: Vec::new(),
        body: Vec::new(),
    }
}

#[tokio::test]
async fn boot_refuses_echoes_of_the_bearer_each_login_and_the_encoded_header() {
    let secrets = ["runner", "site", "admin"].map(generated);
    let header = generated("v1.header");
    for reflected in secrets.iter().chain([&header]) {
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reflected}",
            reflected.len()
        );
        let server = LoopbackServer::once(response.as_bytes());
        let authority = server.authority();
        let mut client = vm_client(authority, &header, &secrets, u64::MAX);
        let error = client.send(vm_request(authority, EXEC)).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Denied);
        assert!(
            server
                .request_text()
                .contains(&format!("x-dekopon-vm-precondition: {header}"))
        );
        assert!(!format!("{error:?}{:?}", client.into_evidence()).contains(reflected));
        server.join();
    }
}

#[tokio::test]
async fn a_later_request_neither_sends_nor_searches_for_a_boot_login() {
    let secrets = ["runner", "site", "admin"].map(generated);
    let header = generated("v1.header");
    let server = LoopbackServer::sequence(["ok", secrets[1].as_str()].map(|body| {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }));
    let authority = server.authority();
    let mut client = vm_client(authority, &header, &secrets, u64::MAX);
    client.send(vm_request(authority, EXEC)).await.unwrap();
    let later = client.send(vm_request(authority, EXEC)).await.unwrap();
    assert_eq!(later.body, secrets[1].as_bytes());
    assert!(server.request_text().contains(&header));
    assert!(!server.request_text().contains("x-dekopon-vm-precondition"));
    server.join();
}

#[tokio::test]
async fn a_bad_scope_or_expired_login_cannot_fall_through_to_a_bare_exec() {
    let secrets = ["runner", "site", "admin"].map(generated);
    let header = generated("v1.header");
    let authority = "127.0.0.1:9";
    for (path, expires_at, expected) in [
        (
            "/v1/sessions/other/exec",
            u64::MAX,
            "site, admin: exec outside login binding (retryable=false)",
        ),
        (EXEC, 0, "site: login expired before exec (retryable=true)"),
        (
            "/v1/sessions/other/exec",
            0,
            "site: login expired before exec (retryable=true); site, admin: exec outside login binding (retryable=false)",
        ),
    ] {
        let mut client = vm_client(authority, &header, &secrets, expires_at);
        for _ in 0..2 {
            let error = client.send(vm_request(authority, path)).await.unwrap_err();
            assert_eq!(error.code, ErrorCode::Denied);
            assert_eq!(error.message, expected);
        }
    }
}

#[test]
fn an_egress_push_cannot_use_a_site_bearers_wildcard() {
    let mut secret = secret_grant("*.site.example", SecretSinkKind::HttpBearer, None, "/");
    secret.allowed_hosts.push("runner.example".into());
    let credential = BoundCredential::site_bearer(
        &secret,
        std::sync::Arc::new(|_| panic!("matching must precede signing")),
    )
    .unwrap();
    assert!(credential.matches("a.site.example", 443, "https"));
    let pushed = credential
        .with_egress_push(
            EgressPushHeaders {
                every: Redacted::new(generated("v1.every")),
                exec: Redacted::new(generated("v1.exec")),
            },
            Vec::new(),
        )
        .unwrap();
    assert!(pushed.matches("runner.example", 443, "https"));
    assert!(!pushed.matches("a.site.example", 443, "https"));
}
