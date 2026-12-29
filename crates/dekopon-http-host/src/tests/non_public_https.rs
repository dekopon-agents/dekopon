use std::net::SocketAddr;
use std::time::Duration;

use super::support::{ListedLoopback, address, grant};
use crate::{BufferedHttpClient, ErrorCode, HttpHostCeilings, Request};

#[test]
fn a_host_ca_is_keyed_by_the_exact_https_authority() {
    for (host, expected) in [
        ("API.example", "api.example:443"),
        ("api.example:443", "api.example:443"),
        ("api.example:8443", "api.example:8443"),
        ("[::1]", "[::1]:443"),
    ] {
        assert_eq!(crate::https_authority(host).unwrap(), expected);
    }
    for host in [
        "",
        "*.example",
        "api.example:0",
        "api.example:65536",
        "api.example:0443",
        "user@api.example",
        "api.example/path",
        "api.example?foo",
        "api%2eexample",
        "api.example\\other",
    ] {
        assert!(crate::https_authority(host).is_err(), "{host}");
    }
}

#[tokio::test]
async fn a_host_ca_leaves_public_https_open() {
    let private = ListedLoopback::bind("127.0.0.1:0").await.unwrap();
    let ceilings = HttpHostCeilings {
        host_ca_bundles: std::sync::Arc::new(
            [(
                private.authority,
                private.ceilings.extra_ca_bundles[0].clone(),
            )]
            .into(),
        ),
        ..HttpHostCeilings::default()
    };
    let grant = grant("public.example".to_owned(), "GET");
    let mut client =
        BufferedHttpClient::authorized(grant.clone(), ceilings, Duration::from_secs(5)).unwrap();
    client.resolver_answer = Some(vec![address("93.184.216.34", 443)]);
    let mut request = super::support::json_request("GET", "https://public.example/", b"");
    let prepared = client
        .prepare(&mut request, &grant, crate::RequestKind::Buffered)
        .await
        .unwrap();
    client
        .pinned_client(&prepared, Duration::from_secs(5))
        .unwrap();
}

#[test]
fn non_public_https_requires_exact_authority_independent_of_trust() {
    let profile =
        super::NonPublicHttpsAuthority::new("OpenObserve-TLS.openobserve.svc.cluster.local:5443")
            .expect("valid exact authority");
    assert_eq!(
        profile.authority,
        "openobserve-tls.openobserve.svc.cluster.local:5443"
    );
    for authority in [
        "openobserve-tls.openobserve.svc.cluster.local",
        "openobserve-tls.openobserve.svc.cluster.local:5443/path",
        "*.openobserve.svc.cluster.local:5443",
        "169.254.169.254:5443",
        "openobserve-tls.openobserve.svc.cluster.local:5443@evil.example:443",
        "mail.internal.example",
        "mail.internal.example:",
        "mail.internal.example:0443",
        "user@mail.internal.example:443",
        "mail.internal.example:443/path",
        "10.43.0.1:443",
        "[fd00::1]:443",
    ] {
        assert!(
            super::NonPublicHttpsAuthority::new(authority).is_err(),
            "{authority}"
        );
    }
    for address in ["10.43.0.1", "172.16.0.2", "192.168.1.1", "fd00::1"] {
        assert!(
            super::is_private_unicast(address.parse().unwrap()),
            "{address}"
        );
    }
    for address in [
        "127.0.0.1",
        "169.254.169.254",
        "8.8.8.8",
        "::1",
        "fe80::1",
        "2001:db8::1",
    ] {
        assert!(
            !super::is_private_unicast(address.parse().unwrap()),
            "{address}"
        );
    }
    let private = ["10.43.0.1:5443".parse().unwrap()];
    let mixed = [
        "10.43.0.1:5443".parse().unwrap(),
        "8.8.8.8:5443".parse().unwrap(),
    ];
    let public = ["8.8.8.8:443".parse().unwrap()];
    assert!(super::https_addresses_permitted(true, &private));
    assert!(!super::https_addresses_permitted(false, &private));
    assert!(!super::https_addresses_permitted(true, &mixed));
    assert!(!super::https_addresses_permitted(true, &public));
    assert!(super::https_addresses_permitted(false, &public));
}

async fn a_listed_loopback_answers(listed: ListedLoopback) {
    let uri = format!("https://{}/v1/agent", listed.authority);
    let mut client = BufferedHttpClient::authorized(
        grant(listed.authority.clone(), "GET"),
        listed.ceilings.clone(),
        Duration::from_secs(5),
    )
    .unwrap();
    listed.resolving_to_itself(&mut client);
    let server = tokio::spawn(listed.answer_once());
    let response = client
        .send(Request {
            method: "GET".to_owned(),
            uri,
            headers: Vec::new(),
            body: Vec::new(),
        })
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(server.await.unwrap().0.uri.path(), "/v1/agent");
}

#[tokio::test]
async fn a_listed_https_authority_reaches_ipv4_and_ipv6_loopback() {
    a_listed_loopback_answers(ListedLoopback::bind("127.0.0.1:0").await.unwrap()).await;
    if let Some(listed) = ListedLoopback::bind("[::1]:0").await {
        a_listed_loopback_answers(listed).await;
    }
}

#[tokio::test]
async fn loopback_https_needs_a_listed_authority_and_an_answer_with_no_public_address() {
    let authority = "localhost:8443";
    let listed = HttpHostCeilings {
        non_public_https: std::sync::Arc::new(vec![
            super::NonPublicHttpsAuthority::new(authority).unwrap(),
        ]),
        ..HttpHostCeilings::default()
    };
    let loopback = address("127.0.0.1", 8443);
    let public = address("93.184.216.34", 8443);
    let beyond_the_dialed_sixteen = (1..=16)
        .map(|last| SocketAddr::from(([127, 0, 0, last], 8443)))
        .chain([public])
        .collect::<Vec<_>>();
    for (label, ceilings, answer) in [
        ("unlisted", HttpHostCeilings::default(), vec![loopback]),
        ("mixed", listed.clone(), vec![loopback, public]),
        ("seventeenth", listed, beyond_the_dialed_sixteen),
    ] {
        let mut client = BufferedHttpClient::authorized(
            grant(authority.to_owned(), "GET"),
            ceilings,
            Duration::from_secs(5),
        )
        .unwrap();
        client.resolver_answer = Some(answer);
        let error = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("https://{authority}/v1/agent"),
                headers: Vec::new(),
                body: Vec::new(),
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Denied, "{label}");
    }
}

#[tokio::test]
async fn a_listed_port_443_opens_a_private_address_on_that_port_only() {
    let ceilings = HttpHostCeilings {
        non_public_https: std::sync::Arc::new(vec![
            super::NonPublicHttpsAuthority::new("mail.internal.example:443").unwrap(),
        ]),
        ..HttpHostCeilings::default()
    };
    for (allowed, uri, port, refused) in [
        (
            "mail.internal.example",
            "https://mail.internal.example/",
            443,
            None,
        ),
        (
            "mail.internal.example:443",
            "https://mail.internal.example:443/",
            443,
            None,
        ),
        (
            "mail.internal.example:8443",
            "https://mail.internal.example:8443/",
            8443,
            Some(ErrorCode::Denied),
        ),
    ] {
        let grant = grant(allowed.to_owned(), "GET");
        let mut client =
            BufferedHttpClient::authorized(grant.clone(), ceilings.clone(), Duration::from_secs(5))
                .unwrap();
        client.resolver_answer = Some(vec![address("10.43.0.1", port)]);
        let mut request = Request {
            method: "GET".to_owned(),
            uri: uri.to_owned(),
            headers: Vec::new(),
            body: Vec::new(),
        };
        let error = client
            .prepare(&mut request, &grant, crate::RequestKind::Buffered)
            .await
            .err();
        assert_eq!(error.map(|error| error.code), refused, "{uri}");
    }
}
