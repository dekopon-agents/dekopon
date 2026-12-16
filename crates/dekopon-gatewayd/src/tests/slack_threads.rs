use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_thread_or_direct_message_is_one_conversation_across_its_messages() {
    let socket = spawn_socket_mock(vec![
        events_envelope(
            "envelope-1",
            channel_message(
                "u9xyz",
                "1700000000.000001",
                None,
                "<@u0botbot> what broke?",
            ),
        ),
        events_envelope(
            "envelope-2",
            channel_message(
                "u9xyz",
                "1700000000.000002",
                Some("1700000000.000001"),
                "<@u0botbot> and since when?",
            ),
        ),
        events_envelope(
            "envelope-3",
            channel_message(
                "u9xyz",
                "1700000000.000003",
                Some("1699999999.000009"),
                "<@u0botbot> different subject entirely",
            ),
        ),
        events_envelope(
            "envelope-4",
            direct_message("u9xyz", "1700000000.000004", "how are things?"),
        ),
        events_envelope(
            "envelope-5",
            direct_message("u9xyz", "1700000000.000005", "and one more thing"),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base);
    transport.connect().await.expect("slack transport connects");

    let opening = next_message(&mut transport).await;
    let reply = next_message(&mut transport).await;
    let elsewhere = next_message(&mut transport).await;
    let first = next_message(&mut transport).await;
    let second = next_message(&mut transport).await;

    assert_eq!(opening.conversation.kind, ConversationKind::Channel);
    assert_eq!(reply.conversation.kind, ConversationKind::Thread);
    assert_eq!(
        opening.conversation.key(),
        reply.conversation.key(),
        "the message that opened a thread and a reply inside it are one conversation"
    );
    assert_eq!(opening.conversation.key(), "c0123abc:1700000000.000001");
    assert_ne!(
        opening.conversation.key(),
        elsewhere.conversation.key(),
        "two threads in one channel are two conversations"
    );
    assert_eq!(
        opening.reply,
        ReplyTarget::Slack {
            channel: "c0123abc".to_owned(),
            thread_ts: Some("1700000000.000001".to_owned()),
        }
    );

    assert_eq!(first.conversation.key(), "d0123abc");
    assert_eq!(
        first.conversation.key(),
        second.conversation.key(),
        "a direct message is one conversation across its messages"
    );
    assert_eq!(
        first.reply,
        ReplyTarget::Slack {
            channel: "d0123abc".to_owned(),
            thread_ts: None,
        }
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_agent_continues_only_an_exact_claimed_sender_thread() {
    let root = "1700000000.000001";
    let socket = spawn_socket_mock(vec![
        events_envelope(
            "envelope-ambient",
            channel_message("u9xyz", "1700000000.000000", None, "ambient"),
        ),
        events_envelope(
            "envelope-opening",
            app_mention("u9xyz", root, None, "<@u0botbot> start here"),
        ),
        events_envelope(
            "envelope-owned",
            channel_message("u9xyz", "1700000000.000002", Some(root), "and then?"),
        ),
        events_envelope(
            "envelope-revoked",
            channel_message("u9xyz", "1700000000.000003", Some(root), "still there?"),
        ),
        events_envelope(
            "envelope-other-user",
            channel_message("u8other", "1700000000.000004", Some(root), "I am chatting"),
        ),
        events_envelope(
            "envelope-other-thread",
            channel_message(
                "u9xyz",
                "1700000000.000005",
                Some("1699999999.000009"),
                "another thread",
            ),
        ),
        events_envelope(
            "envelope-explicit",
            app_mention(
                "u9xyz",
                "1700000000.000006",
                Some(root),
                "<@u0botbot> explicit again",
            ),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack_with(
        &http.base,
        SlackExperience::Agent,
        LivenessConfig::default(),
    );
    transport.connect().await.expect("Slack Agent connects");

    let opening = next_message(&mut transport).await;
    let opening_continuation = opening
        .thread_continuation
        .expect("an explicit Agent channel message proposes a claim");
    assert!(!opening_continuation.inherited);
    assert_eq!(opening.addressed, Some(true));

    let ownership = transport
        .thread_ownership()
        .expect("Agent transport owns a bounded thread registry");
    ownership.claim(opening_continuation.claim.clone());
    let inherited = next_message(&mut transport).await;
    assert_eq!(inherited.text, "and then?");
    assert_eq!(inherited.addressed, Some(false));
    assert!(
        inherited
            .thread_continuation
            .as_ref()
            .is_some_and(|continuation| continuation.inherited)
    );

    ownership.revoke(&opening_continuation.claim);
    let explicit = next_message(&mut transport).await;
    assert_eq!(explicit.text, "<@u0botbot> explicit again");
    assert_eq!(explicit.addressed, Some(true));
    assert!(
        explicit
            .thread_continuation
            .as_ref()
            .is_some_and(|continuation| !continuation.inherited)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_agent_status_uses_thread_sessions_and_explicit_lifecycle_states() {
    let socket = spawn_socket_mock(vec![events_envelope(
        "envelope-1",
        direct_message("u9xyz", "1700000000.000001", "handle this"),
    )]);
    let socket_url = socket.url.clone();
    let http = spawn_http_mock(move |path, _body| match path {
        "/api/auth.test" => json!({"ok": true, "user_id": BOT_USER, "team_id": TEAM}),
        "/api/apps.connections.open" => json!({"ok": true, "url": socket_url.clone()}),
        "/api/agents.sessions.setStatus" => json!({"ok": true, "status": "processing"}),
        _ => json!({"ok": false, "error": "unknown_method"}),
    });
    let mut transport = slack_with(
        &http.base,
        SlackExperience::Agent,
        LivenessConfig::default(),
    );
    transport.connect().await.expect("Slack Agent connects");
    let message = next_message(&mut transport).await;

    assert_eq!(
        message.conversation.thread.as_deref(),
        Some("1700000000.000001")
    );
    assert_eq!(message.conversation.key(), "d0123abc:1700000000.000001");
    assert_eq!(
        message.reply,
        ReplyTarget::Slack {
            channel: "d0123abc".to_owned(),
            thread_ts: Some("1700000000.000001".to_owned()),
        }
    );
    let target = message.liveness.expect("Agent liveness target");
    let driver = transport.driver();
    let status = driver
        .status()
        .expect("the Agent experience publishes native status");
    status
        .set(&target, Status::Working)
        .await
        .expect("processing status succeeds");
    status
        .set(&target, Status::Idle)
        .await
        .expect("active status succeeds");

    let status_calls = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path == "/api/agents.sessions.setStatus")
        .map(|(_, body)| serde_json::from_str::<Value>(&body).expect("status body is JSON"))
        .collect::<Vec<_>>();
    assert_eq!(status_calls.len(), 2);
    assert_eq!(status_calls[0]["status"], "processing");
    assert_eq!(status_calls[0]["channel_id"], "d0123abc");
    assert_eq!(status_calls[0]["thread_ts"], "1700000000.000001");
    assert_eq!(status_calls[0]["initiator_user_id"], "u9xyz");
    assert_eq!(status_calls[1]["status"], "active");
    assert!(status_calls[1].get("initiator_user_id").is_none());
}
