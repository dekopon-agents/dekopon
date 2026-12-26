use std::time::Duration;

use dekopon_capability::HttpConstraints;
use dekopon_test_support::LoopbackServer;

use super::support::grant;
use crate::{BufferedHttpClient, ErrorCode, Header, HttpHostCeilings, Request};

#[tokio::test(flavor = "multi_thread")]
async fn sends_extension_methods_duplicate_headers_and_buffered_bodies() {
    let server = LoopbackServer::once(
        b"HTTP/1.1 200 OK\r\nX-Value: one\r\nX-Value: two\r\nSet-Cookie: secret=session\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
    );
    let authority = server.authority().to_owned();
    let mut client = BufferedHttpClient::authorized(
        grant(authority.clone(), "PROPFIND"),
        HttpHostCeilings::default(),
        Duration::from_secs(5),
    )
    .expect("valid fixture authorization");
    let response = client
        .send(Request {
            method: "PROPFIND".to_owned(),
            uri: format!("http://{authority}/items?private=no"),
            headers: vec![
                Header {
                    name: "x-probe".to_owned(),
                    value: b"one".to_vec(),
                },
                Header {
                    name: "x-probe".to_owned(),
                    value: b"two".to_vec(),
                },
            ],
            body: b"payload".to_vec(),
        })
        .await
        .expect("bounded request succeeds");

    assert_eq!(response.status, 200);
    assert_eq!(response.body, b"ok");
    assert_eq!(
        response
            .headers
            .iter()
            .filter(|header| header.name == "x-value")
            .count(),
        2
    );
    assert!(
        response
            .headers
            .iter()
            .all(|header| header.name != "set-cookie")
    );
    let request = server.request();
    assert!(request.starts_with(b"PROPFIND /items?private=no HTTP/1.1\r\n"));
    assert!(request.ends_with(b"\r\n\r\npayload"));
    let evidence = client.into_evidence();
    assert_eq!(evidence.len(), 1);
    assert_eq!(evidence[0].authority, authority);
    server.join();
}

#[tokio::test]
async fn every_request_carries_one_user_agent_ending_in_the_host_suffix() {
    for (sent, expected) in [
        (vec![], crate::USER_AGENT_SUFFIX.to_owned()),
        (
            vec!["probe/1"],
            format!("probe/1 {}", crate::USER_AGENT_SUFFIX),
        ),
        (
            vec!["probe/1", "extra/2"],
            format!("probe/1 extra/2 {}", crate::USER_AGENT_SUFFIX),
        ),
    ] {
        let server = LoopbackServer::once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        );
        let authority = server.authority().to_owned();
        let mut client = BufferedHttpClient::authorized(
            grant(authority.clone(), "GET"),
            HttpHostCeilings::default(),
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/agent"),
                headers: sent
                    .into_iter()
                    .map(|value| Header {
                        name: "user-agent".to_owned(),
                        value: value.as_bytes().to_vec(),
                    })
                    .collect(),
                body: vec![],
            })
            .await
            .expect("bounded request succeeds");
        let request = server.request_text();
        let agents = request
            .lines()
            .filter_map(|line| {
                line.split_once(':')
                    .filter(|(name, _)| name.eq_ignore_ascii_case("user-agent"))
                    .map(|(_, value)| value.trim())
            })
            .collect::<Vec<_>>();
        assert_eq!(agents, [expected.as_str()]);
        server.join();
    }
}

#[tokio::test]
async fn a_header_map_without_room_for_later_headers_is_refused_and_the_largest_fits() {
    let refused = 24576 - 3;
    let fits = 24576 - 1 - crate::LATER_HEADERS;
    for (count, admitted) in [(24576, false), (refused, false), (fits, true)] {
        let server = LoopbackServer::once(
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
        );
        let authority = server.authority().to_owned();
        let mut client = BufferedHttpClient::authorized(
            HttpConstraints {
                max_request_bytes: 1048576,
                ..grant(authority.clone(), "GET")
            },
            HttpHostCeilings {
                max_headers: 24576,
                max_header_bytes: 1048576,
                ..HttpHostCeilings::default()
            },
            Duration::from_secs(5),
        )
        .expect("valid fixture authorization");
        let result = client
            .send(Request {
                method: "GET".to_owned(),
                uri: format!("http://{authority}/agent"),
                headers: (0..count)
                    .map(|index| Header {
                        name: format!("x-{index}"),
                        value: b"x".to_vec(),
                    })
                    .collect(),
                body: vec![],
            })
            .await;
        if admitted {
            assert_eq!(
                result.expect("the largest admitted map is sent").status,
                200
            );
            assert!(
                server
                    .request_text()
                    .contains(&format!("\r\nx-{}: x\r\n", count - 1))
            );
            server.join();
        } else {
            assert_eq!(
                result.expect_err("no room for later headers").code,
                ErrorCode::RequestTooLarge
            );
        }
    }
}
