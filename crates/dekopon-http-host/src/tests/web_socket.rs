use super::support::{ListedLoopback, grant};
use crate::{
    BufferedHttpClient, ErrorCode, Header, HttpError,
    web_socket::{OpenError, Opening},
};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::handshake::server::{Request, Response},
};

async fn fixture() -> (ListedLoopback, BufferedHttpClient) {
    let peer = ListedLoopback::with_protocol("127.0.0.1:0", b"http/1.1")
        .await
        .unwrap();
    let mut http = grant(peer.authority.clone(), "GET");
    http.web_socket = Some(Default::default());
    http.max_requests = 1;
    let mut client =
        BufferedHttpClient::authorized(http, peer.ceilings.clone(), Duration::from_secs(5))
            .unwrap();
    peer.resolving_to_itself(&mut client);
    (peer, client)
}

fn opening(peer: &ListedLoopback) -> Opening {
    Opening {
        uri: format!("https://{}/echo", peer.authority),
        headers: vec![],
        subprotocols: vec!["echo".into()],
    }
}

async fn answer(peer: &ListedLoopback, status: u16, text: &str) {
    let mut wire = peer.tls().await;
    if status == 101 {
        accept_hdr_async(wire, |_: &Request, mut response: Response| {
            response
                .headers_mut()
                .insert("sec-websocket-protocol", text.parse().unwrap());
            Ok(response)
        })
        .await
        .unwrap();
    } else {
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(wire.read_u8().await.unwrap());
        }
        wire.write_all(
            format!(
                "HTTP/1.1 {status} reply\r\nContent-Length: {}\r\n\r\n{text}",
                text.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn a_403_a_200_and_another_subprotocol_are_three_errors_with_their_status() {
    for (status, expected) in [
        (
            403,
            OpenError::Refused {
                status: 403,
                body: b"no".to_vec(),
            },
        ),
        (200, OpenError::NotUpgraded { status: 200 }),
        (
            101,
            OpenError::WrongSubprotocol {
                status: 101,
                chosen: Some("other".into()),
            },
        ),
    ] {
        let (peer, mut client) = fixture().await;
        let serve = answer(&peer, status, if status == 101 { "other" } else { "no" });
        let (result, ()) = tokio::join!(client.open_socket(opening(&peer)), serve);
        assert_eq!(result, Err(expected));
    }
}

#[tokio::test]
async fn a_101_with_the_wrong_accept_key_is_a_protocol_failure() {
    let (peer, mut client) = fixture().await;
    let serve = async {
        accept_hdr_async(peer.tls().await, |_: &Request, mut response: Response| {
            response
                .headers_mut()
                .insert("sec-websocket-accept", "bad".parse().unwrap());
            Ok(response)
        })
        .await
        .unwrap()
    };
    let (result, _) = tokio::join!(client.open_socket(opening(&peer)), serve);
    assert!(matches!(
        result,
        Err(OpenError::Failed(HttpError {
            code: ErrorCode::Protocol,
            ..
        }))
    ));
}

#[tokio::test]
async fn a_guest_sec_websocket_header_is_refused() {
    let header = |name: &str, value: &[u8]| Header {
        name: name.into(),
        value: value.to_vec(),
    };
    for headers in [
        vec![header("Sec-WebSocket-Key", b"x")],
        vec![header("X-Test", b"x"), header("x-test", b"y")],
        vec![header("X-Test", &[255])],
    ] {
        let (peer, mut client) = fixture().await;
        let result = client
            .open_socket(Opening {
                headers,
                ..opening(&peer)
            })
            .await;
        assert!(matches!(
            result,
            Err(OpenError::Failed(HttpError {
                code: ErrorCode::InvalidHeader,
                ..
            }))
        ));
    }
}

#[tokio::test]
async fn an_opening_spends_one_request_and_a_busy_one_spends_none() {
    let (peer, mut client) = fixture().await;
    let serve = accept(&peer);
    let (result, _wire) = tokio::join!(client.open_socket(opening(&peer)), serve);
    assert_eq!(result, Ok(Some("echo".into())));
    assert_eq!(
        client.open_socket(opening(&peer)).await,
        Err(OpenError::Busy)
    );
    client.end_socket().await;
    assert_eq!(client.evidence.len(), 1);
    assert!(matches!(
        client.open_socket(opening(&peer)).await,
        Err(OpenError::Failed(HttpError {
            code: ErrorCode::HostCallLimit,
            ..
        }))
    ));
}

#[tokio::test]
async fn an_echoed_login_cannot_leave_in_a_refusal_or_a_subprotocol() {
    for status in [101, 403] {
        let (peer, mut client) = fixture().await;
        client.credential = Some(super::support::credential_for(&peer.authority));
        let serve = answer(&peer, status, "fixture-secret-value");
        let (result, ()) = tokio::join!(client.open_socket(opening(&peer)), serve);
        assert_eq!(result, Err(OpenError::Failed(crate::stream::echoed())));
        assert!(client.policy_violation().is_some());
    }
}

async fn accept(
    peer: &ListedLoopback,
) -> tokio_tungstenite::WebSocketStream<tokio_rustls::server::TlsStream<tokio::net::TcpStream>> {
    accept_hdr_async(peer.tls().await, |_: &Request, mut response: Response| {
        response
            .headers_mut()
            .insert("sec-websocket-protocol", "echo".parse().unwrap());
        Ok(response)
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn an_open_stream_checks_logins_sent_by_later_requests() {
    use crate::web_socket::{Ended, Event};
    use futures_util::SinkExt as _;
    let (peer, mut client) = fixture().await;
    client.grant.as_mut().unwrap().max_requests = 2;
    let (opened, mut wire) = tokio::join!(client.open_socket(opening(&peer)), accept(&peer));
    opened.unwrap();
    client.credential = Some(super::support::credential_for(&peer.authority));
    let request = crate::Request {
        method: "GET".into(),
        uri: opening(&peer).uri,
        headers: vec![],
        body: vec![],
    };
    let (answer, ()) = tokio::join!(client.send(request), answer(&peer, 200, "ok"));
    answer.unwrap();
    wire.send(tokio_tungstenite::tungstenite::Message::text(
        "fixture-secret-value",
    ))
    .await
    .unwrap();
    let event = client
        .socket()
        .unwrap()
        .next(std::future::pending::<Result<_, ()>>())
        .await
        .unwrap();
    assert_eq!(event, Event::Ended(Ended::LoginEchoed));
    client.end_socket().await;
    assert!(client.policy_violation().is_some());
}
