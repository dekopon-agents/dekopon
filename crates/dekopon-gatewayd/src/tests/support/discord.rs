use crate::tests::*;

pub(crate) const DISCORD_BOT: &str = "111111111111111111";

pub(crate) const DISCORD_USER: &str = "999999999999999999";

pub(crate) const DISCORD_CHANNEL: &str = "222222222222222222";

pub(crate) const DISCORD_GUILD: &str = "777777777777777777";

pub(crate) const DISCORD_MESSAGE: &str = "333333333333333333";

pub(crate) struct DiscordSocketMock {
    pub(crate) url: String,
    pub(crate) sent: mpsc::UnboundedReceiver<Value>,
    pub(crate) opened: Arc<Mutex<Vec<tokio::time::Instant>>>,
    pub(crate) push: mpsc::UnboundedSender<Value>,
}

pub(crate) fn spawn_discord_socket_mock(
    frames: Vec<Value>,
    resume_gateway_url: Option<String>,
) -> DiscordSocketMock {
    spawn_discord_socket_mock_with_heartbeat(frames, resume_gateway_url, 60_000, true)
}

pub(crate) fn spawn_discord_socket_mock_with_heartbeat(
    frames: Vec<Value>,
    resume_gateway_url: Option<String>,
    heartbeat_interval_ms: u64,
    acknowledge_heartbeats: bool,
) -> DiscordSocketMock {
    spawn_discord_connections_mock(
        vec![frames],
        resume_gateway_url,
        heartbeat_interval_ms,
        acknowledge_heartbeats,
    )
}

pub(crate) fn spawn_discord_connections_mock(
    connections: Vec<Vec<Value>>,
    resume_gateway_url: Option<String>,
    heartbeat_interval_ms: u64,
    acknowledge_heartbeats: bool,
) -> DiscordSocketMock {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("Discord socket mock binds");
    let address = listener.local_addr().expect("Discord socket mock address");
    listener
        .set_nonblocking(true)
        .expect("Discord socket mock is pollable");
    let listener = tokio::net::TcpListener::from_std(listener).expect("Discord socket mock adopts");
    let url = format!("ws://{address}");
    let ready_resume_url = resume_gateway_url.unwrap_or_else(|| url.clone());
    let (sent, receiver) = mpsc::unbounded_channel();
    let (push, mut pushed) = mpsc::unbounded_channel();
    let opened = Arc::new(Mutex::new(Vec::new()));
    let accepted = Arc::clone(&opened);
    tokio::spawn(async move {
        for frames in connections {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            accepted.lock().push(tokio::time::Instant::now());
            serve_discord_connection(
                stream,
                frames,
                &ready_resume_url,
                heartbeat_interval_ms,
                acknowledge_heartbeats,
                (&sent, &mut pushed),
            )
            .await;
        }
    });
    DiscordSocketMock {
        url,
        sent: receiver,
        opened,
        push,
    }
}

#[allow(
    clippy::let_underscore_must_use,
    reason = "the observation channel is unbounded and the heartbeat acknowledgement goes back \
              over a socket the transport under test is reading; a test that needed either one \
              fails waiting for it"
)]
async fn serve_discord_connection(
    stream: tokio::net::TcpStream,
    frames: Vec<Value>,
    ready_resume_url: &str,
    heartbeat_interval_ms: u64,
    acknowledge_heartbeats: bool,
    (sent, pushed): (
        &mpsc::UnboundedSender<Value>,
        &mut mpsc::UnboundedReceiver<Value>,
    ),
) {
    let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    use futures_util::{SinkExt as _, StreamExt as _};
    use tokio_tungstenite::tungstenite::Message;
    if socket
        .send(Message::text(
            json!({"op": 10, "d": {"heartbeat_interval": heartbeat_interval_ms}}).to_string(),
        ))
        .await
        .is_err()
    {
        return;
    }
    let Some(Ok(Message::Text(handshake))) = socket.next().await else {
        return;
    };
    let Ok(handshake) = serde_json::from_str::<Value>(&handshake) else {
        return;
    };
    let _ = sent.send(handshake.clone());
    let resuming = handshake["op"] == 6;
    let established = if resuming {
        for frame in &frames {
            if socket.send(Message::text(frame.to_string())).await.is_err() {
                return;
            }
        }
        let sequence = frames
            .last()
            .and_then(|frame| frame["s"].as_u64())
            .unwrap_or(2);
        json!({"op": 0, "s": sequence, "t": "RESUMED", "d": {}})
    } else {
        json!({
            "op": 0,
            "s": 1,
            "t": "READY",
            "d": {
                "session_id": "discord-session-1",
                "resume_gateway_url": ready_resume_url,
                "user": {"id": DISCORD_BOT, "username": "dekopon"}
            }
        })
    };
    if socket
        .send(Message::text(established.to_string()))
        .await
        .is_err()
    {
        return;
    }
    if !resuming {
        for frame in frames {
            if socket.send(Message::text(frame.to_string())).await.is_err() {
                return;
            }
        }
    }
    loop {
        let message = tokio::select! {
            result = socket.next() => match result {
                Some(Ok(message)) => message,
                Some(Err(_)) | None => return,
            },
            Some(frame) = pushed.recv() => {
                if socket.send(Message::text(frame.to_string())).await.is_err() {
                    return;
                }
                continue;
            }
        };
        let Message::Text(text) = message else {
            continue;
        };
        let Ok(payload) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        let _ = sent.send(payload.clone());
        if acknowledge_heartbeats && payload["op"] == 1 {
            let _ = socket
                .send(Message::text(json!({"op": 11, "d": null}).to_string()))
                .await;
        }
    }
}

pub(crate) fn discord_dispatch(sequence: u64, event: &str, data: Value) -> Value {
    json!({"op": 0, "s": sequence, "t": event, "d": data})
}

pub(crate) fn discord_message(
    id: &str,
    channel: &str,
    guild: Option<&str>,
    author: &str,
    bot: bool,
    content: &str,
) -> Value {
    json!({
        "id": id,
        "channel_id": channel,
        "guild_id": guild,
        "author": {"id": author, "bot": bot},
        "content": content,
        "mentions": [],
        "attachments": [],
        "type": 0
    })
}

pub(crate) fn discord_handler(
    gateway_url: String,
) -> impl Fn(&str, &str) -> Value + Send + Sync + 'static {
    move |path, _body| match path {
        "/api/v10/gateway/bot" => json!({
            "url": gateway_url,
            "shards": 1,
            "session_start_limit": {
                "total": 1000,
                "remaining": 999,
                "reset_after": 60_000,
                "max_concurrency": 1
            }
        }),
        path if path
            .strip_prefix("/api/v10/channels/")
            .is_some_and(|rest| !rest.trim_end_matches('/').contains('/')) =>
        {
            json!({ "id": DISCORD_CHANNEL, "type": 0, "guild_id": DISCORD_GUILD })
        }
        path if path.starts_with("/api/v10/channels/") => json!({
            "id": "444444444444444444",
            "channel_id": DISCORD_CHANNEL,
        }),
        _ => json!({"code": 10002, "message": "Unknown Application"}),
    }
}

pub(crate) fn discord_handler_with_logins_left(
    gateway_url: String,
    left: u64,
    reset: tokio::time::Instant,
) -> impl Fn(&str, &str) -> Value + Send + Sync + 'static {
    let discord = discord_handler(gateway_url);
    move |path, body| {
        let mut answer = discord(path, body);
        if path == "/api/v10/gateway/bot"
            && let Some(wait) = reset.checked_duration_since(tokio::time::Instant::now())
        {
            answer["session_start_limit"]["remaining"] = json!(left);
            answer["session_start_limit"]["reset_after"] = json!(wait.as_millis() as u64);
        }
        answer
    }
}

pub(crate) fn discord(endpoint: &str) -> crate::transport::discord::DiscordTransport {
    discord_with(
        endpoint,
        MessageContent::Withheld,
        LivenessSettings::default(),
    )
}

pub(crate) fn discord_with(
    endpoint: &str,
    content: MessageContent,
    liveness: LivenessSettings,
) -> crate::transport::discord::DiscordTransport {
    crate::transport::discord::DiscordTransport::new(
        "community-discord".to_owned(),
        endpoint.to_owned(),
        "discord-test-bot-token".to_owned(),
        content,
        liveness,
    )
    .expect("Discord transport builds")
}
