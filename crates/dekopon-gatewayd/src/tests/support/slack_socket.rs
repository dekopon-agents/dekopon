use crate::tests::*;

pub(crate) struct SocketMock {
    pub(crate) url: String,
    pub(crate) acks: mpsc::UnboundedReceiver<String>,
}

pub(crate) fn spawn_socket_mock(frames: Vec<Value>) -> SocketMock {
    let (mock, feed) = spawn_fed_socket_mock();
    for frame in frames {
        feed.send(frame).expect("the socket mock takes frames");
    }
    mock
}

pub(crate) fn spawn_fed_socket_mock() -> (SocketMock, mpsc::UnboundedSender<Value>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("socket mock binds");
    let address = listener.local_addr().expect("socket mock address");
    listener
        .set_nonblocking(true)
        .expect("socket mock is pollable");
    let listener = tokio::net::TcpListener::from_std(listener).expect("socket mock adopts");
    let (acks, receiver) = mpsc::unbounded_channel();
    let (feed, mut frames) = mpsc::unbounded_channel::<Value>();
    tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else {
            return;
        };
        use futures_util::{SinkExt as _, StreamExt as _};
        use tokio_tungstenite::tungstenite::Message;
        let hello = json!({"type": "hello", "num_connections": 1}).to_string();
        if socket.send(Message::text(hello)).await.is_err() {
            return;
        }
        loop {
            let message = tokio::select! {
                biased;
                Some(frame) = frames.recv() => {
                    if socket.send(Message::text(frame.to_string())).await.is_err() {
                        return;
                    }
                    continue;
                }
                message = socket.next() => message,
            };
            let Some(Ok(message)) = message else {
                return;
            };
            if let Message::Text(text) = message {
                #[allow(
                    clippy::let_underscore_must_use,
                    reason = "the acknowledgement channel is unbounded, so a send fails only once \
                              the test dropped its receiver and stopped caring"
                )]
                let _ = acks.send(text.to_string());
            }
        }
    });

    let mock = SocketMock {
        url: format!("ws://{address}"),
        acks: receiver,
    };
    (mock, feed)
}

pub(crate) const BOT_USER: &str = "u0botbot";

pub(crate) const TEAM: &str = "t0123abc";

pub(crate) fn events_envelope(envelope_id: &str, event: Value) -> Value {
    json!({
        "envelope_id": envelope_id,
        "type": "events_api",
        "accepts_response_payload": false,
        "payload": { "team_id": TEAM, "event": event }
    })
}

pub(crate) fn direct_message(user: &str, ts: &str, text: &str) -> Value {
    json!({
        "type": "message",
        "channel": "d0123abc",
        "channel_type": "im",
        "user": user,
        "ts": ts,
        "text": text
    })
}

pub(crate) fn channel_message(user: &str, ts: &str, thread_ts: Option<&str>, text: &str) -> Value {
    let mut event = json!({
        "type": "message",
        "channel": "c0123abc",
        "channel_type": "channel",
        "user": user,
        "ts": ts,
        "text": text
    });
    if let Some(thread_ts) = thread_ts {
        event["thread_ts"] = json!(thread_ts);
    }
    event
}

pub(crate) fn app_mention(user: &str, ts: &str, thread_ts: Option<&str>, text: &str) -> Value {
    let mut event = channel_message(user, ts, thread_ts, text);
    event["type"] = json!("app_mention");
    event
        .as_object_mut()
        .expect("a message event is an object")
        .remove("channel_type");
    event
}

pub(crate) fn slack(endpoint: &str) -> crate::transport::slack::SlackTransport {
    slack_with(
        endpoint,
        SlackExperience::Classic,
        LivenessConfig::default(),
    )
}

pub(crate) fn slack_with(
    endpoint: &str,
    experience: SlackExperience,
    _liveness: LivenessConfig,
) -> crate::transport::slack::SlackTransport {
    crate::transport::slack::SlackTransport::new(
        "scientist-slack".to_owned(),
        endpoint.to_owned(),
        "xapp-test-app-token".to_owned(),
        "xoxb-test-bot-token".to_owned(),
        experience,
    )
    .expect("slack transport builds")
}

pub(crate) fn slack_handler(
    sockets: Vec<String>,
) -> impl Fn(&str, &str) -> Value + Send + Sync + 'static {
    let sockets = Mutex::new(VecDeque::from(sockets));
    move |path, body| match path {
        "/api/auth.test" => {
            json!({"ok": true, "user_id": BOT_USER, "team_id": TEAM, "url": "https://example.slack.com/"})
        }
        "/api/apps.connections.open" => {
            let url = sockets.lock().pop_front().unwrap_or_default();
            json!({"ok": true, "url": url})
        }
        "/api/chat.postMessage" | "/api/chat.update" => {
            let post: Value = serde_json::from_str(body).unwrap();
            if let Some(code) = slack_size_error(path.trim_start_matches("/api/"), &post) {
                return json!({"ok": false, "error": code});
            }
            json!({"ok": true, "channel": post["channel"], "ts": "1700000000.000100"})
        }
        _ if let Some(user) = path.strip_prefix("/api/users.info?user=") => {
            json!({"ok":true, "user": {"id": user, "is_bot": matches!(user, "urobot" | "uotherbot"),
                "is_app_user": user == "uapp"}})
        }
        _ if path.starts_with("/api/conversations.info?channel=") => {
            let channel = path.rsplit('=').next().unwrap_or_default();
            json!({"ok": true, "channel": {
                "id": channel,
                "is_im": channel.starts_with('d'),
                "is_mpim": channel.starts_with('g'),
                "is_channel": channel.starts_with('c'),
                "is_group": false,
            }})
        }
        _ => json!({"ok": false, "error": "unknown_method"}),
    }
}

pub(crate) fn unfurled_forward(permalink: &str) -> Value {
    json!({
        "type": "message", "subtype": "message_changed", "hidden": true,
        "channel": "d0123abc", "channel_type": "im", "ts": "1700000000.000009",
        "message": {
            "type": "message", "user": "u9xyz", "ts": "1700000000.000001",
            "thread_ts": "1700000000.000001", "text": permalink,
            "attachments": [{
                "id": 1, "fallback": "[forwarded]", "is_msg_unfurl": true,
                "is_reply_unfurl": false,
                "from_url": "https://example.slack.com/archives/d0123abc/p1700000000000100",
                "original_url": "https://example.slack.com/archives/d0123abc/p1700000000000100",
                "author_id": "UBOT123", "author_name": "dekopon", "author_subname": "dekopon",
                "author_link": "https://example.slack.com/team/UBOT123",
                "author_icon": "https://example.invalid/avatar.png",
                "channel_id": "d0123abc", "channel_team": "T0123ABC",
                "ts": "1700000000.000100", "footer": "Direct message",
                "mrkdwn_in": ["text"], "text": "the original answer",
                "blocks": [{"type": "rich_text", "elements": []}],
                "files": [{"id": "F-FORWARD", "name": "scene.png", "mimetype": "image/png",
                    "size": 24, "url_private_download": "https://files.slack.com/f/F-FORWARD/scene.png"}]
            }]
        }
    })
}
