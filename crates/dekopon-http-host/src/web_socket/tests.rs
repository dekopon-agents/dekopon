use super::*;
use std::future::pending;
use tokio::io::{DuplexStream, duplex};
use ws::Message as Frame;

type Peer = WebSocketStream<DuplexStream>;

async fn pair(limits: WebSocketLimits) -> (Socket, Peer) {
    let (client, server) = duplex(64);
    (
        Socket::start(
            client,
            limits,
            0,
            "https://api.example/echo".into(),
            Arc::from([SecretBytes::new(b"private".to_vec())]),
        )
        .await,
        WebSocketStream::from_raw_socket(server, Role::Server, None).await,
    )
}

async fn next(socket: &mut Socket) -> Event {
    socket.next(pending::<Result<_, ()>>()).await.unwrap()
}

#[tokio::test(start_paused = true)]
async fn each_limit_closes_the_stream_with_its_name() {
    for (key, limit) in [
        ("maxOpenMs", Limit::OpenMs),
        ("maxSilentMs", Limit::SilentMs),
        ("maxSentBytes", Limit::SentBytes),
        ("maxReceivedBytes", Limit::ReceivedBytes),
        ("maxMessageBytes", Limit::MessageBytes),
    ] {
        let limits = serde_json::from_value(serde_json::json!({(key):3})).unwrap();
        let (mut socket, mut peer) = pair(limits).await;
        let expected = Ended::Limit(limit);
        match limit {
            Limit::OpenMs | Limit::SilentMs => (),
            Limit::SentBytes => {
                socket.send(Message::Text("ab".into())).await.unwrap();
                assert_eq!(peer.next().await.unwrap().unwrap(), Frame::text("ab"));
                assert_eq!(
                    socket.send(Message::Binary(vec![1, 2])).await,
                    Err(expected.clone())
                );
            }
            Limit::ReceivedBytes => {
                peer.send(Frame::text("ab")).await.unwrap();
                assert_eq!(
                    next(&mut socket).await,
                    Event::Message(Message::Text("ab".into()))
                );
                peer.send(Frame::binary(vec![1, 2])).await.unwrap();
            }
            Limit::MessageBytes => peer.send(Frame::text("four")).await.unwrap(),
        }
        assert_eq!(next(&mut socket).await, Event::Ended(expected));
        assert_eq!(socket.finished.unwrap().evidence.end.label(), key);
        assert!(!matches!(peer.next().await, Some(Ok(_))));
    }
}

#[tokio::test(start_paused = true)]
async fn limits_run_while_the_provider_makes_no_call() {
    let (mut socket, mut peer) = pair(Default::default()).await;
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(!matches!(peer.next().await, Some(Ok(_))));
    assert_eq!(socket.join().await, Ended::Limit(Limit::SilentMs));
}

#[tokio::test(start_paused = true)]
async fn pings_are_answered_and_do_not_break_the_silence() {
    let (mut socket, mut peer) = pair(Default::default()).await;
    tokio::time::advance(Duration::from_secs(40)).await;
    peer.send(Frame::Ping(b"hi"[..].to_vec().into()))
        .await
        .unwrap();
    assert_eq!(
        peer.next().await.unwrap().unwrap(),
        Frame::Pong(b"hi"[..].to_vec().into())
    );
    assert_eq!(socket.join().await, Ended::Limit(Limit::SilentMs));
    assert_eq!(socket.finished.unwrap().evidence.open_ms, 60000);
}

async fn blocked() -> (Socket, Peer) {
    let (mut socket, peer) = pair(Default::default()).await;
    for _ in 0..2 {
        assert_eq!(
            socket.send(Message::Binary(vec![0; 256])).await,
            Ok(Sent::Accepted)
        );
    }
    (socket, peer)
}

#[tokio::test(start_paused = true)]
async fn a_server_that_never_reads_holds_a_bounded_number_of_messages() {
    let (mut socket, _peer) = blocked().await;
    assert!(
        timeout(
            Duration::from_secs(1),
            socket.send(Message::Text("third".into()))
        )
        .await
        .is_err()
    );
    assert_eq!(socket.join().await, Ended::Limit(Limit::SilentMs));
    assert_eq!(socket.finished.unwrap().evidence.sent_bytes, 0);
}

#[tokio::test(start_paused = true)]
async fn a_blocked_send_with_a_message_waiting_says_receive_first() {
    let (mut socket, mut peer) = blocked().await;
    peer.send(Frame::text("first")).await.unwrap();
    assert_eq!(
        socket.send(Message::Text("third".into())).await,
        Ok(Sent::ReceiveFirst)
    );
    assert_eq!(
        next(&mut socket).await,
        Event::Message(Message::Text("first".into()))
    );
    socket.stop(Stop::CallEnded);
    assert_eq!(socket.join().await, Ended::Lost);
}

#[tokio::test(start_paused = true)]
async fn received_messages_come_before_the_end() {
    let (mut socket, mut peer) = pair(Default::default()).await;
    peer.send(Frame::text("one")).await.unwrap();
    peer.send(Frame::binary(vec![2])).await.unwrap();
    peer.close(None).await.unwrap();
    for event in [
        Event::Message(Message::Text("one".into())),
        Event::Message(Message::Binary(vec![2])),
        Event::Ended(Ended::Peer(None)),
        Event::Ended(Ended::Peer(None)),
    ] {
        assert_eq!(next(&mut socket).await, event);
    }
}

#[tokio::test(start_paused = true)]
async fn a_login_split_across_two_messages_ends_the_stream() {
    let (mut socket, mut peer) = pair(Default::default()).await;
    peer.send(Frame::text("pri")).await.unwrap();
    peer.send(Frame::binary(b"vate".to_vec())).await.unwrap();
    assert_eq!(
        next(&mut socket).await,
        Event::Message(Message::Text("pri".into()))
    );
    assert_eq!(next(&mut socket).await, Event::Ended(Ended::LoginEchoed));
}

#[tokio::test(start_paused = true)]
async fn a_login_in_a_close_reason_never_reaches_the_provider() {
    let (mut socket, mut peer) = pair(Default::default()).await;
    peer.close(Some(ws::protocol::CloseFrame {
        code: 1000.into(),
        reason: "private".into(),
    }))
    .await
    .unwrap();
    assert_eq!(next(&mut socket).await, Event::Ended(Ended::LoginEchoed));
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_vanishes_ends_as_lost() {
    let (mut socket, peer) = pair(Default::default()).await;
    drop(peer);
    assert_eq!(next(&mut socket).await, Event::Ended(Ended::Lost));
}

#[tokio::test(start_paused = true)]
async fn an_oversized_outgoing_message_never_reaches_the_peer() {
    let limits = serde_json::from_value(serde_json::json!({"maxMessageBytes": 3})).unwrap();
    let (mut socket, mut peer) = pair(limits).await;
    assert_eq!(
        socket.send(Message::Text("four".into())).await,
        Err(Ended::Limit(Limit::MessageBytes))
    );
    assert!(!matches!(peer.next().await, Some(Ok(_))));
    assert_eq!(socket.finished.unwrap().evidence.sent_bytes, 0);
}

#[tokio::test(start_paused = true)]
async fn provider_close_flushes_accepted_messages_before_normal_close() {
    let (mut socket, mut peer) = pair(Default::default()).await;
    assert_eq!(
        socket.send(Message::Text("last".into())).await,
        Ok(Sent::Accepted)
    );
    socket.stop(Stop::Provider);
    assert_eq!(peer.next().await.unwrap().unwrap(), Frame::text("last"));
    let Frame::Close(Some(frame)) = peer.next().await.unwrap().unwrap() else {
        panic!("expected close")
    };
    assert_eq!(u16::from(frame.code), 1000);
    peer.flush().await.unwrap();
    assert!(matches!(socket.join().await, Ended::Peer(Some(frame)) if frame.code == 1000));
    let evidence = socket.finished.unwrap().evidence;
    assert_eq!(evidence.sent_bytes, 4);
    assert_eq!(evidence.end, End::ProviderClosed);
}
