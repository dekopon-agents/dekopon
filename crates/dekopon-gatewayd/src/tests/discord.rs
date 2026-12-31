use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn discord_routes_photos_and_files_and_posts_a_no_ping_reply() {
    let assets = spawn_raw_http_mock(|_path| {
        (
            200,
            "application/octet-stream",
            b"attachment bytes".to_vec(),
        )
    });
    let mut event = discord_message(
        DISCORD_MESSAGE,
        DISCORD_CHANNEL,
        Some(DISCORD_GUILD),
        DISCORD_USER,
        false,
        "please inspect both attachments",
    );
    event["mentions"] = json!([{"id": DISCORD_BOT, "username": "dekopon"}]);
    event["attachments"] = json!([
        {
            "id": "444444444444444444",
            "filename": "screenshot.png",
            "content_type": "image/png",
            "size": 2048,
            "url": format!("{}/attachments/photo", assets.base)
        },
        {
            "id": "555555555555555555",
            "filename": "spec.pdf",
            "content_type": "Application/PDF; charset=binary",
            "size": 4096,
            "url": format!("{}/attachments/document", assets.base)
        }
    ]);
    let mut socket =
        spawn_discord_socket_mock(vec![discord_dispatch(2, "MESSAGE_CREATE", event)], None);
    let http = spawn_http_mock(discord_handler(socket.url.clone()));
    let mut transport = discord(&http.base);
    let identity = transport
        .connect()
        .await
        .expect("Discord transport connects");
    assert_eq!(identity.user_id.as_deref(), Some(DISCORD_BOT));

    let identify = tokio::time::timeout(Duration::from_secs(5), socket.sent.recv())
        .await
        .expect("Identify arrives")
        .expect("Gateway recorded Identify");
    assert_eq!(identify["op"], 2);
    assert_eq!(identify["d"]["intents"], 4_608);
    assert_eq!(
        identify["d"]["intents"].as_u64().unwrap_or_default() & (1 << 15),
        0
    );

    let message = next_message(&mut transport).await;
    assert_eq!(
        message.subject.name().canonical(),
        format!("drn:discord:user::{DISCORD_USER}")
    );
    assert_eq!(
        message.addressed,
        Some(true),
        "the structured mention is the wakeup"
    );
    assert_eq!(message.assets.len(), 2);
    assert_eq!(message.assets[0].name, "screenshot.png");
    assert_eq!(message.assets[0].mime, "image/png");
    assert_eq!(message.assets[1].name, "spec.pdf");
    assert_eq!(message.assets[1].mime, "application/pdf");

    let fetcher = transport
        .asset_fetcher()
        .expect("Discord messages can carry assets");
    for asset in &message.assets {
        let bytes = fetcher
            .fetch(
                asset.source.as_ref().expect("attachment has a source"),
                8 * 1024,
            )
            .await
            .expect("attachment downloads within the bound");
        assert!(!bytes.is_empty());
    }
    assert_eq!(
        assets.calls().len(),
        2,
        "the image and file were both fetched"
    );
    assert!(
        assets
            .calls()
            .iter()
            .all(|(_, headers)| !headers.to_ascii_lowercase().contains("authorization:")),
        "Discord CDN requests must never carry the bot token"
    );

    transport
        .driver()
        .reply(&message.reply, OutboundReply::text("@everyone **done**"))
        .await
        .expect("Discord answer posts");
    let posted = http
        .calls()
        .into_iter()
        .find(|(path, _)| path == "/api/v10/channels/222222222222222222/messages")
        .expect("Create Message was called");
    let body = serde_json::from_str::<Value>(&posted.1).expect("reply body is JSON");
    assert_eq!(body["content"], "@everyone **done**");
    assert_eq!(body["allowed_mentions"]["parse"], json!([]));
    assert_eq!(body["allowed_mentions"]["replied_user"], false);
    assert_eq!(body["message_reference"]["message_id"], DISCORD_MESSAGE);
    assert_eq!(body["message_reference"]["fail_if_not_exists"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn requested_message_content_identifies_privileged_and_only_the_bots_role_addresses_it() {
    const MANAGED_ROLE: &str = "555555555555555555";
    const BOTS_ROLE: &str = "666666666666666666";
    let managed = {
        let mut event = discord_message(
            DISCORD_MESSAGE,
            DISCORD_CHANNEL,
            Some(DISCORD_GUILD),
            DISCORD_USER,
            false,
            &format!("<@&{MANAGED_ROLE}> stop"),
        );
        event["mention_roles"] = json!([MANAGED_ROLE]);
        event
    };
    let bots = {
        let mut event = discord_message(
            "333333333333333334",
            DISCORD_CHANNEL,
            Some(DISCORD_GUILD),
            DISCORD_USER,
            false,
            &format!("<@&{BOTS_ROLE}> hello"),
        );
        event["mention_roles"] = json!([BOTS_ROLE]);
        event
    };
    let mut socket = spawn_discord_socket_mock(
        vec![
            discord_dispatch(2, "MESSAGE_CREATE", managed),
            discord_dispatch(3, "MESSAGE_CREATE", bots),
        ],
        None,
    );
    let gateway = socket.url.clone();
    let channels = discord_handler(gateway);
    let http = spawn_http_mock(move |path, body| {
        if path == format!("/api/v10/guilds/{DISCORD_GUILD}/roles") {
            json!([
                { "id": DISCORD_GUILD, "name": "@everyone" },
                { "id": BOTS_ROLE, "name": "bots", "managed": false },
                {
                    "id": "888888888888888888",
                    "name": "Other Bot",
                    "managed": true,
                    "tags": { "bot_id": "121212121212121212" }
                },
                {
                    "id": MANAGED_ROLE,
                    "name": "Dekopon",
                    "managed": true,
                    "tags": { "bot_id": DISCORD_BOT }
                }
            ])
        } else {
            channels(path, body)
        }
    });
    let mut transport = discord_with(&http.base, MessageContent::Requested);
    transport.connect().await.expect("Discord connects");
    let identify = tokio::time::timeout(Duration::from_secs(5), socket.sent.recv())
        .await
        .expect("Identify arrives")
        .expect("Gateway recorded Identify");
    assert_eq!(identify["op"], 2);
    assert_eq!(
        identify["d"]["intents"],
        4_608 | (1 << 15),
        "requested message content adds the privileged intent"
    );

    let managed = next_message(&mut transport).await;
    assert_eq!(managed.addressed, Some(true));
    assert_eq!(managed.text, format!("<@{DISCORD_BOT}> stop"));

    let bots = next_message(&mut transport).await;
    assert_eq!(bots.addressed, Some(false));

    let lookups = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path.ends_with("/roles"))
        .count();
    assert_eq!(lookups, 1, "the guild's roles are read once and cached");
}

#[tokio::test(flavor = "multi_thread")]
async fn discord_sends_each_answer_file_once_before_split_text() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&attempts);
    let http = spawn_http_mock(move |path, _body| {
        assert_eq!(path, "/api/v10/channels/222222222222222222/messages");
        match observed.fetch_add(1, Ordering::SeqCst) {
            0 | 1 => json!({
                "id": "444444444444444444", "channel_id": DISCORD_CHANNEL,
                "attachments": [{"id": "555555555555555555"}]
            }),
            2 => json!({"id": "444444444444444444", "channel_id": DISCORD_CHANNEL}),
            _ => json!({}),
        }
    });
    let transport = discord(&http.base);

    let reply = OutboundReply::with_images(
        "x".repeat(5_000),
        vec![generated_image(), generated_video()],
    );
    let mut receipt = crate::transport::receipt::Receipt::of(&reply);
    receipt.answer_until(crate::session::SessionCancellation::new());
    let error = transport
        .driver()
        .send(
            &ReplyTarget::Discord {
                channel_id: DISCORD_CHANNEL.to_owned(),
                reply_to: Some(DISCORD_MESSAGE.to_owned()),
            },
            reply,
            &mut receipt,
        )
        .await
        .expect_err("the second chunk fails after the attachments were accepted");
    assert!(matches!(error, TransportError::Response));
    assert!(receipt.confirmed() > 0);
    assert_eq!(
        receipt.files(),
        [dekopon_agent::attachment::Attempt::Confirmed; 2]
    );

    let calls = http.calls();
    assert_eq!(calls.len(), 4);
    for ((_, body), (filename, bytes)) in calls.iter().zip([
        ("asset-1.png", "kitty pixels"),
        ("asset-2.mp4", "mp4\0frames"),
    ]) {
        assert!(body.contains("name=\"payload_json\""));
        assert!(body.contains("name=\"files[0]\""));
        assert!(!body.contains("name=\"files[1]\""));
        assert!(body.contains(&format!("filename=\"{filename}\"")));
        assert!(body.contains(bytes));
    }
    assert!(calls[0].1.contains(DISCORD_MESSAGE));
    assert!(
        calls[1..]
            .iter()
            .all(|(_, body)| !body.contains(DISCORD_MESSAGE))
    );
    assert!(
        calls[2..]
            .iter()
            .all(|(_, body)| !body.contains("name=\"files["))
    );
}

#[tokio::test]
async fn discord_keeps_explicit_posts_in_one_message() {
    let single = spawn_http_mock(|_path, _body| {
        json!({
            "id": "444444444444444444",
            "channel_id": DISCORD_CHANNEL,
            "attachments": [
                {"id": "555555555555555555", "filename": "asset-1.png"},
                {"id": "555555555555555556", "filename": "asset-2.mp4"}
            ]
        })
    });
    discord(&single.base)
        .driver()
        .reply(
            &ReplyTarget::Discord {
                channel_id: DISCORD_CHANNEL.to_owned(),
                reply_to: None,
            },
            OutboundReply::with_images("Two kittens.", vec![generated_image(), generated_video()]),
        )
        .await
        .expect("one multipart post carries both attachments");
    assert_eq!(
        single.calls().len(),
        1,
        "two attachments are still one message"
    );
}

async fn fetch_forwarded_photo(
    quoted: bool,
    refreshed: impl FnOnce(&str) -> Value,
    downloads: &[&str],
) -> Result<Vec<u8>, TransportError> {
    const FORWARD: &str = "/api/v10/channels/100/messages/200";
    let cdn = spawn_raw_http_mock(|path| match path {
        "/fresh" => (200, "image/png", b"pixels".to_vec()),
        _ => (403, "application/json", Vec::new()),
    });
    let mut forward = discord_message("200", "100", None, "42", false, "");
    forward["message_reference"] = json!({"type": 1, "channel_id": "101", "message_id": "198"});
    forward["message_snapshots"] = json!([{"message": {"content": "", "attachments": [{
        "id": "600", "filename": "photo.png", "content_type": "image/png",
        "size": 6, "url": format!("{}/expired", cdn.base)
    }]}}]);
    let event = if quoted {
        let mut reply = discord_message("201", "100", None, "43", false, "Compare these");
        reply["type"] = json!(19);
        reply["attachments"] = discord_photo(&cdn.base);
        reply["referenced_message"] = forward.clone();
        reply
    } else {
        forward.clone()
    };
    forward["message_snapshots"][0]["message"]["attachments"] = refreshed(&cdn.base);
    let socket =
        spawn_discord_socket_mock(vec![discord_dispatch(2, "MESSAGE_CREATE", event)], None);
    let gateway = discord_handler(socket.url.clone());
    let http = spawn_http_mock(move |path, body| match path {
        FORWARD => forward.clone(),
        _ => gateway(path, body),
    });
    let mut transport = discord(&http.base);
    transport.connect().await.expect("Discord connects");
    let message = next_message(&mut transport).await;
    assert_eq!(message.assets.len(), if quoted { 2 } else { 1 });
    let photo = message.assets.last().expect("forwarded file");
    assert_eq!(photo.name, "photo.png");
    let result = transport
        .asset_fetcher()
        .expect("Discord has an asset fetcher")
        .fetch(photo.source.as_ref().expect("photo has a source"), 6)
        .await;
    let paths =
        |calls: Vec<(String, String)>| calls.into_iter().map(|(path, _)| path).collect::<Vec<_>>();
    assert_eq!(paths(http.calls()), ["/api/v10/gateway/bot", FORWARD]);
    assert_eq!(paths(cdn.calls()), downloads);
    result
}

async fn check_forwarded_photo(quoted: bool) {
    let bytes = fetch_forwarded_photo(
        quoted,
        |cdn| json!([{"id": "600", "url": format!("{cdn}/fresh")}]),
        &["/expired", "/fresh"],
    )
    .await
    .expect("the visible forward supplies the fresh link");
    assert_eq!(bytes, b"pixels");
}

#[tokio::test]
async fn expired_forwarded_photo_refreshes_from_the_snapshot() {
    check_forwarded_photo(false).await;
}

#[tokio::test]
async fn expired_forwarded_photo_in_a_reply_refreshes_from_the_forward() {
    check_forwarded_photo(true).await;
}

#[tokio::test]
async fn expired_forwarded_photo_requires_the_same_file_and_an_allowed_url() {
    for refreshed in [
        |cdn: &str| json!([{"id": "601", "url": format!("{cdn}/other")}]),
        |_: &str| json!([{"id": "600", "url": "https://example.invalid/photo"}]),
    ] {
        let result = fetch_forwarded_photo(false, refreshed, &["/expired"]).await;
        assert!(matches!(result, Err(TransportError::Response)));
    }
}

#[tokio::test]
async fn expired_forwarded_photo_refreshes_only_once() {
    let result = fetch_forwarded_photo(
        false,
        |cdn| json!([{"id": "600", "url": format!("{cdn}/still-expired")}]),
        &["/expired", "/still-expired"],
    )
    .await;
    assert!(matches!(result, Err(TransportError::Service { code }) if code == "http-403"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discord_rate_limit_wait_releases_the_rest_lock() {
    let cdn = spawn_raw_http_mock(|path| match path {
        "/fresh/document" => (200, "application/pdf", b"fresh pdf bytes".to_vec()),
        _ => (404, "application/json", br#"{"code":404}"#.to_vec()),
    });
    let channel_id = "200000000000000007";
    let message_id = "300000000000000007";
    let attachment_id = "400000000000000007";
    let mut event = discord_message(
        message_id,
        channel_id,
        None,
        DISCORD_USER,
        false,
        "read this",
    );
    event["attachments"] = json!([{
        "id": attachment_id,
        "filename": "retained.pdf",
        "content_type": "application/pdf",
        "size": 15,
        "url": format!("{}/expired/document", cdn.base)
    }]);
    let socket =
        spawn_discord_socket_mock(vec![discord_dispatch(2, "MESSAGE_CREATE", event)], None);
    let gateway = discord_handler(socket.url.clone());
    let fresh_url = format!("{}/fresh/document", cdn.base);
    let posts = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&posts);
    let http = spawn_raw_http_mock(move |path| match path {
        "/api/v10/gateway/bot" => (
            200,
            "application/json",
            serde_json::to_vec(&gateway(path, "")).expect("Gateway response serializes"),
        ),
        "/api/v10/channels/200000000000000007/messages" => {
            if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                (
                    429,
                    "application/json",
                    br#"{"retry_after":1.0,"global":false}"#.to_vec(),
                )
            } else {
                (
                    200,
                    "application/json",
                    serde_json::to_vec(&json!({
                        "id": "444444444444444444",
                        "channel_id": "200000000000000007",
                    }))
                    .expect("Create Message response serializes"),
                )
            }
        }
        "/api/v10/channels/200000000000000007/messages/300000000000000007" => (
            200,
            "application/json",
            serde_json::to_vec(&json!({
                "id": "300000000000000007",
                "attachments": [{"id": "400000000000000007", "url": fresh_url}]
            }))
            .expect("message response serializes"),
        ),
        _ => (404, "application/json", br#"{"code":10008}"#.to_vec()),
    });
    let mut transport = discord(&http.base);
    transport.connect().await.expect("Discord connects");
    let message = next_message(&mut transport).await;
    let source = message.assets[0]
        .source
        .clone()
        .expect("attachment has a source");
    let driver = transport.driver();
    let fetcher = transport
        .asset_fetcher()
        .expect("Discord has an asset fetcher");

    let reply = tokio::spawn(async move {
        driver
            .reply(
                &ReplyTarget::Discord {
                    channel_id: "200000000000000007".to_owned(),
                    reply_to: None,
                },
                OutboundReply::text("throttled"),
            )
            .await
            .expect("the bounded retry still succeeds");
        Instant::now()
    });
    while posts.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let bytes = fetcher
        .fetch(&source, 1024)
        .await
        .expect("the expired URL is refreshed while the reply is waiting out its rate limit");
    let refreshed = Instant::now();
    assert_eq!(bytes, b"fresh pdf bytes");
    assert_eq!(
        cdn.calls()
            .iter()
            .map(|(path, _)| path.as_str())
            .collect::<Vec<_>>(),
        vec!["/expired/document", "/fresh/document"]
    );
    assert!(http.calls().iter().any(|(path, _)| {
        path == "/api/v10/channels/200000000000000007/messages/300000000000000007"
    }));
    let replied = reply.await.expect("the reply task finishes");
    assert!(
        refreshed < replied,
        "the attachment refresh must not queue behind the reply's rate-limit sleep"
    );
    assert_eq!(
        posts.load(Ordering::SeqCst),
        2,
        "the reply was retried once"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn discord_drops_bots_webhooks_and_system_messages_before_routing_a_dm() {
    let bot = discord_message(
        "300000000000000001",
        DISCORD_CHANNEL,
        Some(DISCORD_GUILD),
        "888888888888888888",
        true,
        "another bot",
    );
    let mut webhook = discord_message(
        "300000000000000002",
        DISCORD_CHANNEL,
        Some(DISCORD_GUILD),
        DISCORD_USER,
        false,
        "a webhook",
    );
    webhook["webhook_id"] = json!("666666666666666666");
    let mut system = discord_message(
        "300000000000000003",
        DISCORD_CHANNEL,
        Some(DISCORD_GUILD),
        DISCORD_USER,
        false,
        "joined",
    );
    system["type"] = json!(7);
    let direct = discord_message(
        "300000000000000004",
        "200000000000000004",
        None,
        DISCORD_USER,
        false,
        "a private question",
    );
    let socket = spawn_discord_socket_mock(
        vec![
            discord_dispatch(2, "MESSAGE_CREATE", bot),
            discord_dispatch(3, "MESSAGE_CREATE", webhook),
            discord_dispatch(4, "MESSAGE_CREATE", system),
            discord_dispatch(5, "MESSAGE_CREATE", direct),
        ],
        None,
    );
    let http = spawn_http_mock(discord_handler(socket.url.clone()));
    let mut transport = discord(&http.base);
    transport.connect().await.expect("Discord connects");

    let message = next_message(&mut transport).await;
    assert_eq!(message.text, "a private question");
    assert_eq!(message.conversation.kind, ConversationKind::DirectMessage);
    assert_eq!(
        message.addressed,
        Some(true),
        "a direct message is addressed by definition"
    );
    assert_eq!(message.conversation.key(), "200000000000000004");
    assert_eq!(
        message.reply,
        ReplyTarget::Discord {
            channel_id: "200000000000000004".to_owned(),
            reply_to: None,
        }
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn discord_resumes_after_a_reconnect_request_or_an_unacknowledged_heartbeat() {
    for (case, frames, heartbeat_ms, acknowledged) in [
        (
            "reconnect request",
            vec![json!({"op": 7, "d": null})],
            60_000,
            true,
        ),
        ("unacknowledged heartbeat", Vec::new(), 20, false),
    ] {
        let resumed = discord_message(
            "300000000000000005",
            "200000000000000005",
            None,
            DISCORD_USER,
            false,
            "after resume",
        );
        let mut second =
            spawn_discord_socket_mock(vec![discord_dispatch(3, "MESSAGE_CREATE", resumed)], None);
        let mut first = spawn_discord_socket_mock_with_heartbeat(
            frames,
            Some(second.url.clone()),
            heartbeat_ms,
            acknowledged,
        );
        let http = spawn_http_mock(discord_handler(first.url.clone()));
        let mut transport =
            crate::transport::recovery::RecoveringTransport::new(Box::new(discord(&http.base)));
        transport.connect().await.expect("Discord connects");

        let opened = tokio::time::timeout(Duration::from_secs(10), transport.next())
            .await
            .unwrap_or_else(|_| panic!("{case}: the transport resumes on its own"))
            .expect("Discord reconnects");
        assert!(matches!(opened, TransportEvent::Connected { .. }));
        let message = next_message(&mut transport).await;
        assert_eq!(message.text, "after resume", "{case}");

        if !acknowledged {
            let mut first_ops = Vec::new();
            while let Ok(payload) = first.sent.try_recv() {
                first_ops.push(payload["op"].as_u64());
            }
            assert!(
                first_ops.contains(&Some(1)),
                "a heartbeat was sent: {first_ops:?}"
            );
        }
        let resume = tokio::time::timeout(Duration::from_secs(5), second.sent.recv())
            .await
            .expect("Resume arrives")
            .expect("Gateway recorded Resume");
        assert_eq!(resume["op"], 6, "{case}");
        assert_eq!(resume["d"]["session_id"], "discord-session-1", "{case}");
        assert_eq!(resume["d"]["seq"], 1, "{case}");
    }
}

async fn connections_and_reset_around_a_used_up_login_limit(
    left: u64,
    reset_in: Duration,
    mut connections: Vec<Vec<Value>>,
) -> (Vec<tokio::time::Instant>, tokio::time::Instant) {
    let question = discord_message(
        "300000000000000006",
        "200000000000000006",
        None,
        DISCORD_USER,
        false,
        "after the reset",
    );
    connections.push(vec![discord_dispatch(2, "MESSAGE_CREATE", question)]);
    let logins = connections.len();
    let mut socket = spawn_discord_connections_mock(connections, None, 60_000, true);
    let reset = tokio::time::Instant::now() + reset_in;
    let http = spawn_http_mock(discord_handler_with_logins_left(
        socket.url.clone(),
        left,
        reset,
    ));
    let mut transport =
        crate::transport::recovery::RecoveringTransport::new(Box::new(discord(&http.base)));

    let message = tokio::time::timeout(Duration::from_secs(25), async {
        transport
            .connect()
            .await
            .expect("a used-up login limit is waited out");
        if logins > 1 {
            assert!(matches!(
                transport.next().await.expect("a lost session is replaced"),
                TransportEvent::Connected { .. }
            ));
        }
        next_message(&mut transport).await
    })
    .await
    .expect("Discord comes back after the reset");
    assert_eq!(message.text, "after the reset");
    for _ in 0..logins {
        let handshake = socket.sent.try_recv().expect("one handshake a connection");
        assert_eq!(handshake["op"], 2, "each connection was a login");
    }
    let opened = socket.opened.lock().clone();
    (opened, reset)
}

#[tokio::test(flavor = "multi_thread")]
async fn discord_starts_after_the_reset_when_one_login_is_left() {
    let (opened, reset) = connections_and_reset_around_a_used_up_login_limit(
        1,
        Duration::from_millis(1_500),
        Vec::new(),
    )
    .await;
    assert_eq!(opened.len(), 1);
    assert!(opened[0] >= reset, "the last login was spent");
}

#[tokio::test(flavor = "multi_thread")]
async fn discord_that_lost_its_session_returns_after_the_reset_when_one_login_is_left() {
    // The reset is later than any first retry: a sleep of up to 5 s, then under 1 s of backoff.
    let (opened, reset) = connections_and_reset_around_a_used_up_login_limit(
        2,
        Duration::from_secs(7),
        vec![vec![json!({"op": 9, "d": false})]],
    )
    .await;
    assert_eq!(opened.len(), 2);
    assert!(opened[0] < reset);
    assert!(opened[1] >= reset, "the last login was spent");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_discord_token_ends_the_retries() {
    for status in [401, 403] {
        for (body, expected) in [
            (r#"{"code":12345,"message":"private detail"}"#, Some(12345)),
            ("{}", None),
            ("", None),
            ("private detail", None),
        ] {
            let http = spawn_raw_http_mock(move |_| (status, "application/json", body.into()));
            let mut transport =
                crate::transport::recovery::RecoveringTransport::new(Box::new(discord(&http.base)));
            let error = tokio::time::timeout(Duration::from_secs(5), transport.connect())
                .await
                .expect("a refused token is final")
                .expect_err("a refused token does not connect");
            assert!(
                matches!(error, TransportError::LoginRefused { status: actual, service_code }
                if actual == status && service_code == expected),
                "{error:?}"
            );
            assert!(error.to_string().contains(&format!("HTTP {status}")));
            assert!(!dekopon_core::error_chain(&error).contains("private detail"));
            let calls = http.calls();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, "/api/v10/gateway/bot");
        }
    }
}

fn discord_photo(assets: &str) -> Value {
    json!([{
        "id": "444444444444444444", "filename": "harbour.png", "content_type": "image/png",
        "size": 16, "url": format!("{assets}/harbour.png")
    }])
}

async fn discord_turns(events: Vec<Value>) -> (Vec<String>, Vec<String>) {
    let count = events.len();
    let directory = temporary();
    let mut document = document(directory.path());
    document["transports"][0] = json!({"name": "community-discord", "kind": "discordGateway", "botTokenEnv": "DEKOPON_GATEWAYD_DISCORD_BOT_TOKEN", "messageContent": true});
    document["routes"] =
        json!({"/discord/community-discord": document["routes"]["/fauxlack/dev/dm"]});
    let config = resolved(directory.path(), &document).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let (broker, _observed) =
        stub_broker(directory.path(), listings(count, &["cli-probe.upper"])).await;
    let models = ModelScript::new(std::iter::repeat_with(|| answer("done")).take(count));
    let runner = runner(broker, Arc::clone(&models), 4);

    let frames = (2_u64..)
        .zip(events)
        .map(|(sequence, event)| discord_dispatch(sequence, "MESSAGE_CREATE", event))
        .collect();
    let socket = spawn_discord_socket_mock(frames, None);
    let http = spawn_http_mock(discord_handler(socket.url.clone()));
    let mut transport = discord_with(&http.base, MessageContent::Requested);
    let identity = transport.connect().await.expect("Discord connects");
    let driver = Arc::new(RecordingDriver::default());
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_identities(BTreeMap::from([("community-discord".to_owned(), identity)]))
        .with_drivers(BTreeMap::from([(
            "community-discord".to_owned(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )]));
    for _ in 0..count {
        let message = next_message(&mut transport).await;
        dispatcher.dispatch(&["stop".to_owned()], message);
        while let Some(session) = dispatcher.sessions.join_next().await {
            session.expect("the session completes");
        }
    }
    let prompts = (0..models.requests())
        .map(|turn| {
            let (role, text) = models.prompt(turn).pop().expect("a prompt");
            assert_eq!(role, "user");
            text
        })
        .collect();
    (prompts, driver.replies())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discord_reply_that_mentions_the_agent_brings_the_message_it_answers() {
    let channel = |id, content: &str| {
        discord_message(
            id,
            DISCORD_CHANNEL,
            Some(DISCORD_GUILD),
            DISCORD_USER,
            false,
            content,
        )
    };
    let reply = |original: &Value, content: &str| {
        let mut event = channel(DISCORD_MESSAGE, content);
        event["type"] = json!(19);
        event["message_reference"] = json!({
            "type": 0, "message_id": original["id"],
            "channel_id": DISCORD_CHANNEL, "guild_id": DISCORD_GUILD
        });
        event["referenced_message"] = original.clone();
        if content.contains(DISCORD_BOT) {
            event["mentions"] = json!([{"id": DISCORD_BOT, "username": "dekopon"}]);
        }
        event
    };
    let mention = |words: &str| format!("<@{DISCORD_BOT}> {words}");
    let assets = spawn_raw_http_mock(|_path| (200, "image/png", b"harbour pixels".to_vec()));

    let mut photo = channel("333333333333333330", "");
    photo["author"] = json!({"id": "888888888888888888", "username": "alice"});
    photo["attachments"] = discord_photo(&assets.base);
    let asked = reply(&photo, &mention("make this a cartoon"));
    let (prompts, replies) = discord_turns(vec![photo, asked]).await;
    assert_eq!(replies, ["done"]);
    for part in ["make this a cartoon", "\"alice\"", "harbour.png"] {
        assert!(prompts[0].contains(part), "{part}: {}", prompts[0]);
    }

    let stop = channel("333333333333333330", "stop");
    let (prompts, replies) =
        discord_turns(vec![reply(&stop, &mention("what does this mean?"))]).await;
    assert_eq!(replies, ["done"]);
    assert!(prompts[0].contains("]\nstop\n[/"), "{}", prompts[0]);

    let mut mentioned = channel("333333333333333330", &mention("hello"));
    mentioned["mentions"] = json!([{"id": DISCORD_BOT, "username": "dekopon"}]);
    let (prompts, replies) = discord_turns(vec![reply(&mentioned, "I agree")]).await;
    assert!(prompts.is_empty() && replies.is_empty(), "{prompts:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discord_direct_message_is_answered_whatever_it_holds() {
    let direct = |field: &str, value: Value| {
        let mut event = discord_message(
            DISCORD_MESSAGE,
            "200000000000000004",
            None,
            DISCORD_USER,
            false,
            "",
        );
        event[field] = value;
        event
    };
    let forward = |content: &str, attachments: Value| {
        let mut event = direct(
            "message_snapshots",
            json!([{"message": {
                "type": 0, "content": content, "attachments": attachments, "embeds": [],
                "timestamp": "2026-01-01T00:00:00.000000+00:00", "edited_timestamp": null,
                "flags": 0, "mentions": [], "mention_roles": [], "components": []
            }}]),
        );
        event["message_reference"] = json!({
            "type": 1, "message_id": "333333333333333330", "channel_id": DISCORD_CHANNEL
        });
        event["flags"] = json!(1 << 14);
        event
    };
    let assets = spawn_raw_http_mock(|_path| (200, "image/png", b"harbour pixels".to_vec()));
    for (event, part) in [
        (
            forward("the ferry leaves at noon", json!([])),
            "the ferry leaves at noon",
        ),
        (forward("", discord_photo(&assets.base)), "harbour.png"),
    ] {
        let (prompts, replies) = discord_turns(vec![event]).await;
        assert_eq!(replies, ["done"], "{part}");
        assert!(prompts[0].contains(part), "{part}: {}", prompts[0]);
        assert!(
            prompts[0].contains("[quoted Discord forward"),
            "{}",
            prompts[0]
        );
    }

    let sticker = json!([{"id": "555555555555555555", "name": "wave", "format_type": 1}]);
    let mut answered = direct("sticker_items", sticker.clone());
    answered["type"] = json!(19);
    answered["referenced_message"] =
        json!({"author": {"id": DISCORD_USER}, "content": "readable", "attachments": []});
    for unreadable in [
        direct("sticker_items", sticker),
        direct("poll", json!({"question": {"text": "Lunch?"}})),
        forward("", json!([])),
        answered,
    ] {
        let (prompts, replies) = discord_turns(vec![unreadable]).await;
        assert!(prompts.is_empty(), "{prompts:?}");
        assert_eq!(replies, ["Please resend as text or attach a photo."]);
    }
}
