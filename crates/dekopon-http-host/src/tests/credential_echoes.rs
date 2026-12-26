use std::time::Duration;

use dekopon_core::{SecretBytes, SecretSinkKind};
use dekopon_test_support::LoopbackServer;

use super::support::{credential_for, grant, header_grant, secret_grant};
use crate::{BoundCredential, BufferedHttpClient, ErrorCode, HttpHostCeilings, Request};

#[tokio::test(flavor = "multi_thread")]
async fn direct_credential_echo_is_discarded() {
    let response: &[u8] =
        b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\nConnection: close\r\n\r\nfixture-bearer-token";
    let server = LoopbackServer::once(response);
    let authority = server.authority().to_owned();
    let secret = secret_grant(&authority, SecretSinkKind::HttpBearer, None, "/echo");
    let credential =
        BoundCredential::secret_bearer(SecretBytes::new(b"fixture-bearer-token".to_vec()), &secret)
            .expect("credential");
    let mut client = BufferedHttpClient::authorized_with_secret_credential(
        grant(authority.clone(), "GET"),
        secret,
        credential,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("context");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}/echo"),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("an echoed token is never returned");
    assert_eq!(error.code, ErrorCode::Denied);
    assert!(!error.message.contains("fixture-bearer-token"), "{error}");
    let evidence = client.into_evidence();
    assert_eq!(evidence[0].status, Some(200));
    assert!(evidence[0].response_bytes > 0);
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_echoed_header_secret_is_discarded() {
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nContent-Length: 18\r\nConnection: close\r\n\r\nfixture-header-key",
    );
    let authority = server.authority().to_owned();
    let secret = header_grant(&authority);
    let credential =
        BoundCredential::secret_header(SecretBytes::new(b"fixture-header-key".to_vec()), &secret)
            .expect("valid fixture credential");
    let mut client = BufferedHttpClient::authorized_with_secret_credential(
        grant(authority.clone(), "GET"),
        secret,
        credential,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}/echo"),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("an echoed key is never returned");
    assert_eq!(error.code, ErrorCode::Denied);
    assert!(!error.message.contains("fixture-header-key"), "{error}");
    assert!(
        server
            .request_text()
            .contains("x-api-key: fixture-header-key")
    );
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn legacy_credential_echo_is_discarded() {
    for body in ["fixture-secret-value", "Bearer fixture-secret-value"] {
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let server = LoopbackServer::once(response.as_bytes());
        let authority = server.authority().to_owned();
        let mut client = BufferedHttpClient::authorized_with_credential(
            grant(authority.clone(), "GET"),
            Some(credential_for(&authority)),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/echo"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect_err("an echoed legacy credential is never returned");
        assert_eq!(error.code, ErrorCode::Denied);
        assert!(!error.message.contains("fixture-secret-value"), "{error}");
        let evidence = client.into_evidence();
        assert_eq!(evidence[0].status, Some(200));
        assert!(evidence[0].credential_injected);
        server.join();
    }
}
