use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use dekopon_capability::HttpConstraints;
use dekopon_test_support::LoopbackServer;

use super::support::{grant, json_request};
use crate::{
    BufferedHttpClient, ErrorCode, Header, HttpHostCeilings, MAX_RESOLVED_ADDRESSES,
    PolicyViolation, Request, authority_matches, bounded_addresses,
    is_forbidden_public_destination,
};

#[test]
fn matches_only_exact_authorities() {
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
    for ip in [
        IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
        IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)),
        IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)),
        IpAddr::V6(Ipv6Addr::LOCALHOST),
        "fd00::1".parse().expect("valid fixture"),
        "2001:db8::1".parse().expect("valid fixture"),
        "2002:7f00:1::1".parse().expect("valid fixture"),
        "3fff::1".parse().expect("valid fixture"),
        "64:ff9b::127.0.0.1".parse().expect("valid fixture"),
    ] {
        assert!(is_forbidden_public_destination(ip), "{ip}");
    }
    assert!(!is_forbidden_public_destination(
        "93.184.216.34".parse().expect("valid fixture")
    ));
    assert!(!is_forbidden_public_destination(
        "2606:4700:4700::1111".parse().expect("valid fixture")
    ));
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
