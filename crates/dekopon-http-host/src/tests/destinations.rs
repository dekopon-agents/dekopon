use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use dekopon_capability::HttpConstraints;
use dekopon_test_support::LoopbackServer;

use super::support::{address, grant, header_grant, json_request, secret_grant};
use crate::{
    BufferedHttpClient, ErrorCode, Header, HttpHostCeilings, MAX_RESOLVED_ADDRESSES,
    PolicyViolation, Request, RequestRules, authority_matches, bounded_addresses,
    is_forbidden_public_destination,
};

#[test]
fn unstarred_authorities_match_only_exact_hosts() {
    assert!(authority_matches(
        "api.example.test",
        "api.example.test",
        443,
        "https"
    ));
    assert!(authority_matches(
        "api.example.test:8443",
        "api.example.test",
        8443,
        "https"
    ));
    assert!(!authority_matches(
        "example.test",
        "api.example.test",
        443,
        "https"
    ));
    assert!(!authority_matches("127.0.0.1", "127.0.0.1", 80, "http"));
    assert!(authority_matches("127.0.0.1:80", "127.0.0.1", 80, "http"));
}

#[test]
fn subdomains_require_complete_labels_and_default_https() {
    let rules = RequestRules {
        grant: &grant("*.EXAMPLE.com".into(), "GET"),
        secret: None,
        logins: &[],
        assertion: None,
        slots: &Default::default(),
        ceilings: &HttpHostCeilings::default(),
        authorizer: None,
    };
    for uri in ["https://a.example.com/", "https://A.b.Example.com:443/"] {
        rules.check(json_request("GET", uri, b"")).unwrap();
    }
    for uri in [
        "https://example.com/",
        "https://badexample.com/",
        "https://a.example.com.evil.test/",
        "https://a.example.com%2eevil.test/",
        "https://a..example.com/",
        "https://%2a.example.com/",
        "https://a.example.com:8443/",
        "http://a.example.com/",
        "http://a.example.com:443/",
    ] {
        let error = rules.check(json_request("GET", uri, b"")).unwrap_err();
        assert_eq!(error.code, ErrorCode::Denied, "{uri}");
    }
}

#[test]
fn a_wildcard_cannot_hide_the_exact_logins_reserved_header() {
    let mut grant = grant("*.example.com".into(), "GET");
    grant.allowed_hosts.push("api.example.com".into());
    let rules = RequestRules {
        grant: &grant,
        secret: None,
        logins: &[
            secret_grant(
                "*.example.com",
                dekopon_core::SecretSinkKind::Nothing,
                None,
                "/echo",
            ),
            header_grant("api.example.com"),
        ],
        assertion: None,
        slots: &Default::default(),
        ceilings: &HttpHostCeilings::default(),
        authorizer: None,
    };
    let forged = |uri| Request {
        headers: vec![Header {
            name: "x-api-key".into(),
            value: b"forged".to_vec(),
        }],
        ..json_request("GET", uri, b"")
    };
    rules.check(forged("https://a.example.com/echo")).unwrap();
    let error = rules
        .check(forged("https://api.example.com/echo"))
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidHeader);
}

#[tokio::test]
async fn a_dns_failure_supersedes_a_404_without_adding_a_sent_request() {
    use dekopon_core::SpanOutcome;
    let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
    let server = LoopbackServer::once(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
    let mut limits = grant(server.authority().to_owned(), "GET");
    limits
        .allowed_hosts
        .push("unresolved.example.test".to_owned());
    let mut client =
        BufferedHttpClient::authorized(limits, HttpHostCeilings::default(), Duration::from_secs(5))
            .unwrap();
    let response = client
        .send(json_request("GET", &server.url(), b""))
        .await
        .unwrap();
    assert_eq!(response.status, 404);
    server.join();
    assert_eq!(client.last_outcome(), Some(SpanOutcome::NotFound));
    spans.assert_outcome("http.request", "not_found");
    client.resolver_answer = Some(vec![]);
    let error = client
        .send(json_request("GET", "https://unresolved.example.test/", b""))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Dns);
    spans.assert_outcome("http.request", "failed");
    assert_eq!(client.last_outcome(), Some(SpanOutcome::Failed));
    let calls = client.into_evidence();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].status, Some(404));
}

#[tokio::test]
async fn a_subdomain_grant_still_refuses_private_dns_answers() {
    let mut client = BufferedHttpClient::authorized(
        grant("*.example.com".into(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .unwrap();
    client.resolver_answer = Some(vec![address("10.0.0.1", 443)]);
    let error = client
        .send(json_request("GET", "https://a.example.com/", b""))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Denied);
    assert_eq!(
        error.message,
        "destination resolved to a non-public address"
    );
}

#[test]
fn renders_ipv6_literal_authorities_with_exactly_one_pair_of_brackets() {
    assert!(authority_matches("[::1]:8080", "::1", 8080, "http"));
    assert!(authority_matches(
        "[2606:4700:4700::1111]",
        "2606:4700:4700::1111",
        443,
        "https"
    ));
    assert!(!authority_matches("[[::1]]:8080", "::1", 8080, "http"));
    assert!(!authority_matches("::1:8080", "::1", 8080, "http"));
}

#[test]
fn rejects_private_and_special_addresses() {
    let ranges = [
        ("0.0.0.0", "0.255.255.255"),
        ("10.0.0.0", "10.255.255.255"),
        ("100.64.0.0", "100.127.255.255"),
        ("127.0.0.0", "127.255.255.255"),
        ("169.254.0.0", "169.254.255.255"),
        ("172.16.0.0", "172.31.255.255"),
        ("192.0.0.0", "192.0.0.255"),
        ("192.0.2.0", "192.0.2.255"),
        ("192.88.99.0", "192.88.99.255"),
        ("192.168.0.0", "192.168.255.255"),
        ("198.18.0.0", "198.19.255.255"),
        ("198.51.100.0", "198.51.100.255"),
        ("203.0.113.0", "203.0.113.255"),
        ("224.0.0.0", "255.255.255.255"),
        ("::", "1fff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"),
        ("2001::", "2001:1ff:ffff:ffff:ffff:ffff:ffff:ffff"),
        ("2001:db8::", "2001:db8:ffff:ffff:ffff:ffff:ffff:ffff"),
        ("2002::", "2002:ffff:ffff:ffff:ffff:ffff:ffff:ffff"),
        ("3fff::", "3fff:fff:ffff:ffff:ffff:ffff:ffff:ffff"),
        ("4000::", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"),
    ]
    .map(|(first, last)| first.parse::<IpAddr>().unwrap()..=last.parse().unwrap());

    for range in &ranges {
        for (ip, step) in [(*range.start(), -1_i32), (*range.end(), 1)] {
            assert!(is_forbidden_public_destination(ip), "{ip}");
            let neighbor = match ip {
                IpAddr::V4(v4) => v4
                    .to_bits()
                    .checked_add_signed(step)
                    .map(|bits| IpAddr::V4(bits.into())),
                IpAddr::V6(v6) => v6
                    .to_bits()
                    .checked_add_signed(step.into())
                    .map(|bits| IpAddr::V6(bits.into())),
            };
            if let Some(neighbor) = neighbor {
                assert_eq!(
                    is_forbidden_public_destination(neighbor),
                    ranges.iter().any(|other| other.contains(&neighbor)),
                    "{neighbor}"
                );
            }
        }
    }
}

#[test]
fn truncates_resolver_fan_out_instead_of_refusing_it() {
    let addresses = (1..=17).map(|last| SocketAddr::from(([192, 0, 2, last], 443)));
    let bounded = bounded_addresses(addresses).expect("a large fan-out is truncated, not refused");
    assert_eq!(bounded.len(), MAX_RESOLVED_ADDRESSES);

    let duplicated = (1..=20).map(|_| SocketAddr::from(([192, 0, 2, 1], 443)));
    let bounded = bounded_addresses(duplicated).expect("duplicates collapse before the bound");
    assert_eq!(bounded.len(), 1);

    let error = bounded_addresses(Vec::new()).expect_err("an empty answer is still a failure");
    assert_eq!(error.code, ErrorCode::Dns);
}

#[tokio::test]
async fn a_host_refusal_names_a_port_the_open_hosts_exclude_and_keeps_the_message_limit() {
    let many: Vec<String> = (0..40).map(|n| format!("host-{n}.example")).collect();
    for (uri, hosts, expected) in [
        (
            "https://example.com/",
            vec!["*.example.com".to_owned()],
            "example.com isn't open to this command here. Open: *.example.com".to_owned(),
        ),
        (
            "http://a.example/",
            vec!["a.example".to_owned()],
            "a.example:80 isn't open to this command here. Open: a.example".to_owned(),
        ),
        (
            "https://a.example:8443/",
            vec!["a.example".to_owned()],
            "a.example:8443 isn't open to this command here. Open: a.example".to_owned(),
        ),
        (
            "https://a.example/",
            many.clone(),
            format!(
                "a.example isn't open to this command here. Open: {}",
                many.join(", ")
            )[..super::MAX_ERROR_MESSAGE_BYTES]
                .to_owned(),
        ),
    ] {
        let mut client = BufferedHttpClient::authorized(
            HttpConstraints {
                allowed_hosts: hosts,
                ..grant("unused.example".to_owned(), "GET")
            },
            HttpHostCeilings::default(),
            Duration::from_secs(1),
        )
        .unwrap();
        let error = client
            .send(json_request("GET", uri, b""))
            .await
            .unwrap_err();
        assert_eq!(error.message, expected);
        let Some(PolicyViolation::Denied(denial)) = client.take_policy_violation("") else {
            panic!("expected an HTTP denial");
        };
        assert_eq!(denial.detail("").message, format!("GET /: {expected}"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn denies_other_destinations_and_sensitive_request_headers() {
    let mut client = BufferedHttpClient::authorized(
        grant("127.0.0.1:10".to_owned(), "GET"),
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
        .expect_err("different authority must fail before connection");
    assert_eq!(error.code, ErrorCode::Denied);
    assert!(matches!(
        client.policy_violation(),
        Some(PolicyViolation::Denied(_))
    ));

    let mut client = BufferedHttpClient::authorized(
        grant("127.0.0.1:9".to_owned(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("valid fixture authorization");
    for name in ["authorization", "X-Dekopon-VM-Precondition"] {
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: "http://127.0.0.1:9/".to_owned(),
                headers: vec![Header {
                    name: name.to_owned(),
                    value: b"Bearer secret".to_vec(),
                }],
                body: Vec::new(),
            })
            .await
            .expect_err("guest authorization header must fail before connection");
        assert_eq!(error.code, ErrorCode::InvalidHeader);
        assert_eq!(
            client.policy_violation(),
            Some(&PolicyViolation::InvalidHttpRequest)
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_uris_name_the_rule_they_broke() {
    let mut client = BufferedHttpClient::authorized(
        grant("api.example.test".to_owned(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(1),
    )
    .expect("valid fixture authorization");

    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: "/relative/only".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("a relative reference is not an absolute URL");
    assert_eq!(error.code, ErrorCode::InvalidUri);
    assert!(
        error.message.contains("relative URL without a base"),
        "{error}"
    );

    let error = client
        .send(Request {
            method: "GET".to_owned(),
            uri: "https://api.example.test:notaport/".to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect_err("a malformed port is not an absolute URL");
    assert_eq!(error.code, ErrorCode::InvalidUri);
    assert!(error.message.contains("invalid port number"), "{error}");
    assert!(!error.message.contains("api.example.test"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn reaches_ipv6_literal_loopback_destinations() {
    let Some(server) = LoopbackServer::bound(
        "[::1]:0",
        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
    ) else {
        return;
    };
    let authority = server.authority().to_owned();
    assert!(authority.starts_with("[::1]:"), "{authority}");

    let mut client = BufferedHttpClient::authorized(
        grant(authority.clone(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization");
    let response = client
        .send(Request {
            method: "GET".to_owned(),
            uri: format!("http://{authority}/items"),
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .expect("an IPv6 literal loopback destination is reachable");

    assert_eq!(response.status, 200);
    let request = server.request();
    assert!(request.starts_with(b"GET /items HTTP/1.1\r\n"));
    let evidence = client.into_evidence();
    assert_eq!(evidence[0].authority, authority);
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn reuses_one_pinned_client_across_calls_to_the_same_authority() {
    // Client-level pinning is deterministic, but whether hyper's connection pool reuses one TCP
    // connection is a background-task race this crate doesn't control, so the fixture tolerates
    // it without requiring it.
    let server = LoopbackServer::pooled(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok", 2);
    let authority = server.authority().to_owned();
    let mut client = BufferedHttpClient::authorized(
        grant(authority.clone(), "GET"),
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization");
    for _ in 0..2 {
        let response = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/items"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect("both calls share one pooled connection");
        assert_eq!(response.status, 200);
    }
    assert_eq!(client.into_evidence().len(), 2);
    server.join();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_pin_set_builds_a_new_client() {
    let response: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok";
    let first_server = LoopbackServer::once(response);
    let first = first_server.authority().to_owned();
    let second_server = LoopbackServer::once(response);
    let second = second_server.authority().to_owned();

    let mut grant = grant(first.clone(), "GET");
    grant.allowed_hosts.push(second.clone());
    let mut client =
        BufferedHttpClient::authorized(grant, HttpHostCeilings::default(), Duration::from_secs(5))
            .expect("valid fixture authorization");
    for (authority, path) in [(&first, "/first"), (&second, "/second")] {
        let response = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}{path}"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .expect("each destination is reachable");
        assert_eq!(response.status, 200);
    }

    assert!(
        first_server
            .request()
            .starts_with(b"GET /first HTTP/1.1\r\n")
    );
    assert!(
        second_server
            .request()
            .starts_with(b"GET /second HTTP/1.1\r\n")
    );
    let evidence = client.into_evidence();
    assert_eq!(evidence[0].authority, first);
    assert_eq!(evidence[1].authority, second);
    first_server.join();
    second_server.join();
}
