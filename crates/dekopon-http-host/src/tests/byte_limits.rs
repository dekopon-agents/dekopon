use std::time::Duration;

use dekopon_test_support::LoopbackServer;

use super::support::grant;
use crate::{BufferedHttpClient, ErrorCode, HttpHostCeilings, PolicyViolation, Request};

#[tokio::test]
async fn an_oversized_request_names_max_request_bytes_and_its_least_size() {
    let mut limited = grant("127.0.0.1:9".to_owned(), "POST");
    limited.max_request_bytes = 64;
    let mut client = BufferedHttpClient::authorized(
        limited,
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("valid fixture authorization");
    let error = client
        .send(Request {
            method: "POST".to_owned(),
            uri: "http://127.0.0.1:9/upload".to_owned(),
            headers: Vec::new(),
            body: vec![b'x'; 128],
        })
        .await
        .expect_err("the request bound refuses before sending");
    assert!(matches!(
        error.byte_limit,
        Some(super::ByteLimitExceeded {
            key: super::ByteLimitKey::MaxRequestBytes,
            limit: 64,
            observed,
        }) if observed > 128
    ));
    assert_eq!(
        client.policy_violation(),
        Some(&PolicyViolation::ByteLimit(error.byte_limit))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_later_read_keeps_the_target_of_the_write_whose_reply_was_too_large() {
    let wire = format!(
        "HTTP/1.1 200 OK\r\nx-pad: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        "p".repeat(256)
    );
    let write = LoopbackServer::once(wire.as_bytes());
    let read =
        LoopbackServer::once(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let mut limited = grant(write.authority().to_owned(), "POST");
    limited.allowed_hosts.push(read.authority().to_owned());
    limited.allowed_methods.push("GET".into());
    limited.max_response_bytes = 128;
    let mut client = BufferedHttpClient::authorized(
        limited,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .unwrap();
    let request = |method: &str, server: &LoopbackServer| Request {
        method: method.to_owned(),
        uri: format!("http://{}/items", server.authority()),
        headers: Vec::new(),
        body: Vec::new(),
    };
    let error = client.send(request("POST", &write)).await.unwrap_err();
    client.send(request("GET", &read)).await.unwrap();
    assert_eq!(
        client.policy_violation(),
        Some(&PolicyViolation::WriteResponseTooLarge {
            exceeded: error.byte_limit.unwrap(),
            target: format!("POST to {}", write.authority()),
        })
    );
    for (method, server) in [("POST", write), ("GET", read)] {
        let wire = server.request_text();
        assert_eq!(
            wire.lines().next().unwrap(),
            format!("{method} /items HTTP/1.1")
        );
        assert!(!wire.to_ascii_lowercase().contains("authorization:"));
        assert!(server.recorded().is_empty());
        server.join();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn response_headers_over_max_response_bytes_name_the_key() {
    let wire = format!(
        "HTTP/1.1 200 OK\r\nx-pad: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        "p".repeat(256)
    );
    let server = LoopbackServer::once(wire.as_bytes());
    let authority = server.authority().to_owned();
    let mut limited = grant(authority.clone(), "GET");
    limited.max_response_bytes = 128;
    let mut client = BufferedHttpClient::authorized(
        limited,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}/headers"),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("the head alone exceeds the response bound");
    assert_eq!(error.code, ErrorCode::ResponseTooLarge);
    assert!(matches!(
        error.byte_limit,
        Some(super::ByteLimitExceeded {
            key: super::ByteLimitKey::MaxResponseBytes,
            limit: 128,
            observed,
        }) if observed > 128
    ));
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_into_response_bound_and_never_follows_redirects() {
    let body = "x".repeat(512);
    let oversized = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let server = LoopbackServer::once(oversized.as_bytes());
    let authority = server.authority().to_owned();
    let mut limited_grant = grant(authority.clone(), "GET");
    limited_grant.max_response_bytes = 128;
    let mut client = BufferedHttpClient::authorized(
        limited_grant,
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization");
    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}/large"),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("response bound must stop buffering");
    assert_eq!(error.code, ErrorCode::ResponseTooLarge);
    assert!(matches!(
        client.policy_violation(),
        Some(&PolicyViolation::ByteLimit(Some(super::ByteLimitExceeded {
            key: super::ByteLimitKey::MaxResponseBytes,
            limit: 128,
            observed,
        }))) if observed > 128
    ));
    server.join();

    let server = LoopbackServer::once(
        b"HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/latest\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    );
    let authority = server.authority().to_owned();
    let mut client = BufferedHttpClient::authorized(
        grant(authority.clone(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization");
    let response = client
        .send(Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}/redirect"),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect("redirect response is returned without following");
    assert_eq!(response.status, 302);
    assert_eq!(client.into_evidence().len(), 1);
    server.join();
}

#[test]
fn s3_checks_the_literal_key_and_charges_the_escaped_url() {
    use crate::{AssertionScope, RequestAuthorizer, RequestRules, encoded_request_bytes};
    use dekopon_core::SecretSinkKind;

    let host = "bucket.example.com";
    let key = "/items/date=2026-12-01/a+b~._-$";
    let secret = super::support::secret_grant(host, SecretSinkKind::AwsSigV4, None, key);
    let grant = grant(host.into(), "GET");
    let mut request = Request {
        method: "GET".into(),
        uri: format!("https://{host}{key}"),
        headers: vec![],
        body: vec![],
    };
    let authorize: RequestAuthorizer = std::sync::Arc::new(move |facts| {
        assert_eq!(facts.path, key);
        Ok(())
    });
    let wire = "https://bucket.example.com/items/date%3D2026-12-01/a%2Bb~._-%24";
    let size = encoded_request_bytes("GET", wire, 0, 0).unwrap();
    let rules = RequestRules {
        grant: &grant,
        secret: Some(&secret),
        logins: &[],
        assertion: Some(&AssertionScope::aws("s3", "us-east-1").unwrap()),
        slots: &Default::default(),
        ceilings: &HttpHostCeilings::default(),
        authorizer: Some(&authorize),
    };
    let prepared = rules.prepare(&mut request, None, &mut None).unwrap();
    assert_eq!(prepared.url.as_str(), wire);
    assert_eq!(prepared.request_bytes, size);

    let mut limited_grant = grant.clone();
    limited_grant.max_request_bytes = encoded_request_bytes("GET", &request.uri, 0, 0).unwrap();
    let limited = RequestRules {
        grant: &limited_grant,
        ..rules
    };
    let error = limited.check(request).unwrap_err();
    assert_eq!(error.code, ErrorCode::RequestTooLarge);
    assert_eq!(error.byte_limit.unwrap().observed, size);
}
