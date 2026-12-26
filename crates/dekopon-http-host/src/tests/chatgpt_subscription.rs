use std::time::Duration;

use dekopon_core::{SecretBytes, SecretSinkKind};
use dekopon_test_support::LoopbackServer;

use super::support::{credential_for, grant, secret_grant};
use crate::{BoundCredential, BufferedHttpClient, ErrorCode, Header, HttpHostCeilings, Request};

fn chatgpt_client(authority: &str, secret_host: &str) -> BufferedHttpClient {
    let secret = secret_grant(
        secret_host,
        SecretSinkKind::HttpBearer,
        None,
        "/images/generations",
    );
    let credential =
        BoundCredential::secret_bearer(SecretBytes::new(b"fixture-access-token".to_vec()), &secret)
            .and_then(|credential| credential.with_chatgpt_account("acct-fixture"))
            .expect("valid fixture credential");
    BufferedHttpClient::authorized_with_secret_credential(
        grant(authority.to_owned(), "GET"),
        secret,
        credential,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chatgpt_subscription_credential_injects_both_headers_outside_accounted_bytes() {
    let response: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
    let plain_server = LoopbackServer::once(response);
    let plain_authority = plain_server.authority().to_owned();
    let server = LoopbackServer::once(response);
    let authority = server.authority().to_owned();
    let request_to = |authority: &str| Request {
        method: "GET".to_owned(),
        uri: format!("http://{authority}/images/generations"),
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

    let mut client = chatgpt_client(&authority, &authority);
    client
        .send(request_to(&authority))
        .await
        .expect("credentialed request succeeds");

    let request = String::from_utf8(server.request()).expect("fixture request is UTF-8");
    assert!(
        request.contains("authorization: Bearer fixture-access-token"),
        "{request}"
    );
    assert!(
        request.contains("chatgpt-account-id: acct-fixture"),
        "{request}"
    );

    let plain_evidence = plain.into_evidence();
    let evidence = client.into_evidence();
    assert!(evidence[0].credential_injected);
    let authority_delta = authority.len() as i64 - plain_authority.len() as i64;
    assert_eq!(
        evidence[0].request_bytes as i64 - authority_delta,
        plain_evidence[0].request_bytes as i64
    );
    let serialized = serde_json::to_string(&evidence).expect("evidence serializes");
    assert!(!serialized.contains("acct-fixture"), "{serialized}");
    assert!(!serialized.contains("fixture-access-token"), "{serialized}");
    assert!(!serialized.contains("chatgpt"), "{serialized}");

    plain_server.join();
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_guest_chatgpt_account_header_is_refused_with_or_without_a_credential() {
    let forged = || Request {
        method: "GET".to_owned(),
        uri: "http://127.0.0.1:9/images/generations".to_owned(),
        headers: vec![Header {
            name: "chatgpt-account-id".to_owned(),
            value: b"acct-guest-forged".to_vec(),
        }],
        body: Vec::new(),
    };

    let mut client = chatgpt_client("127.0.0.1:9", "127.0.0.1:9");
    let error = client
        .send(forged())
        .await
        .expect_err("a guest-set companion header must be rejected");
    assert_eq!(error.code, ErrorCode::InvalidHeader);

    let mut uncompanioned = BufferedHttpClient::authorized_with_credential(
        grant("127.0.0.1:9".to_owned(), "GET"),
        Some(credential_for("127.0.0.1:9")),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("valid fixture authorization");
    let error = uncompanioned
        .send(forged())
        .await
        .expect_err("a guest account header is refused beside any credential");
    assert_eq!(error.code, ErrorCode::InvalidHeader);

    let mut unauthenticated = BufferedHttpClient::authorized(
        grant("127.0.0.1:9".to_owned(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("valid fixture authorization");
    let error = unauthenticated
        .send(forged())
        .await
        .expect_err("a guest account header is refused without a credential");
    assert_eq!(error.code, ErrorCode::InvalidHeader);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chatgpt_subscription_credential_refuses_destinations_outside_its_binding() {
    let mut client = chatgpt_client("127.0.0.1:9", "other.example.test");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: "http://127.0.0.1:9/images/generations".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("unbound destinations are refused, not sent unauthenticated");
    assert_eq!(error.code, ErrorCode::Denied);
    assert!(
        client
            .into_evidence()
            .iter()
            .all(|call| !call.credential_injected)
    );
}

#[test]
fn a_chatgpt_account_accompanies_only_a_secret_bearer_and_fails_closed_when_malformed() {
    let bearer = secret_grant("chatgpt.com", SecretSinkKind::HttpBearer, None, "/");
    let token = || SecretBytes::new(b"fixture-access-token".to_vec());
    for account in ["", "acct with space", "acct\u{7f}control"] {
        let error = BoundCredential::secret_bearer(token(), &bearer)
            .and_then(|credential| credential.with_chatgpt_account(account))
            .expect_err("a structurally invalid account identifier is refused");
        let rendered = error.to_string();
        assert!(rendered.contains("account identifier"), "{rendered}");
        assert!(!rendered.contains("fixture-access-token"), "{rendered}");
    }
    let bot = secret_grant("chatgpt.com", SecretSinkKind::HttpBot, None, "/");
    BoundCredential::secret_bot(token(), &bot)
        .and_then(|credential| credential.with_chatgpt_account("acct-fixture"))
        .expect_err("a Bot credential carries no ChatGPT account");
    credential_for("chatgpt.com")
        .with_chatgpt_account("acct-fixture")
        .expect_err("an unbound credential carries no ChatGPT account");
}
