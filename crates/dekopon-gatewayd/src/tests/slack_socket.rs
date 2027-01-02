use super::*;

#[tokio::test]
async fn slack_receipts_share_the_first_read_per_socket_and_keep_retries_per_envelope() {
    use opentelemetry::{Value as Attribute, trace::TracerProvider as _};
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("slack-ingress-test")))
        .set_default();
    let envelope = |ts| events_envelope(ts, direct_message("u9xyz", ts, "hello"));
    let mut retried = envelope("1700000000.000002");
    retried["retry_attempt"] = json!(2);
    retried["retry_reason"] = json!("timeout");
    let first = spawn_socket_mock(vec![envelope("1700000000.000001"), retried]);
    let mut fresh = envelope("1700000000.000003");
    fresh["retry_attempt"] = json!(0);
    let second = spawn_socket_mock(vec![fresh]);
    let http = spawn_http_mock(slack_handler(vec![first.url, second.url]));
    let mut transport = slack(&http.base);
    transport.connect().await.unwrap();
    let now = || crate::store::millis(SystemTime::now());
    tokio::time::sleep(Duration::from_millis(1)).await;
    let before = now();
    drop(next_message(&mut transport).await);
    let first_read = before..=now();
    tokio::time::sleep(Duration::from_millis(1)).await;
    drop(next_message(&mut transport).await);
    transport.reconnect().await.unwrap();
    let before = now();
    drop(next_message(&mut transport).await);
    let next_read = before..=now();
    provider.shutdown().unwrap();

    let spans = exported.0.lock();
    let receipts: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "transport.receive")
        .collect();
    assert_eq!(receipts.len(), 3);
    let field = |index: usize, key: &str| {
        receipts[index]
            .attributes
            .iter()
            .find(|attr| attr.key.as_str() == key)
            .map(|attr| &attr.value)
    };
    let first_ms = |index| match field(index, "slack.connection.first_envelope_unix_ms") {
        Some(Attribute::I64(ms)) => u64::try_from(*ms).unwrap(),
        value => panic!("expected a numeric first receipt time, got {value:?}"),
    };
    assert!(first_read.contains(&first_ms(0)));
    assert_eq!(first_ms(1), first_ms(0));
    assert!(next_read.contains(&first_ms(2)));
    assert_eq!(field(0, "slack.retry_attempt"), None);
    assert_eq!(field(0, "slack.retry_reason"), None);
    assert_eq!(field(1, "slack.retry_attempt"), Some(&Attribute::I64(2)));
    assert_eq!(
        field(1, "slack.retry_reason"),
        Some(&Attribute::from("timeout"))
    );
    assert_eq!(field(2, "slack.retry_attempt"), Some(&Attribute::I64(0)));
    assert_eq!(field(2, "slack.retry_reason"), None);
}

#[tokio::test]
async fn duplicate_slack_envelopes_keep_one_sender_trace_and_route_one_message() {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::prelude::*;

    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("slack-ingress-test")))
        .set_default();
    let ts = "1700000000.000001";
    let mut event = channel_message("u9xyz", ts, None, "<@u0botbot> hello");
    event["channel_type"] = json!("mpim");
    let edit = json!({
        "type": "message", "subtype": "message_changed", "hidden": true,
        "channel": event["channel"], "channel_type": "mpim", "ts": "1700000000.000009",
        "message": {"type": "message", "user": event["user"], "ts": ts, "text": "edited"},
    });
    let socket = spawn_socket_mock(vec![
        events_envelope("envelope-1", event),
        events_envelope("edit", edit),
        events_envelope(
            "envelope-2",
            app_mention("u9xyz", ts, None, "<@u0botbot> hello"),
        ),
        events_envelope(
            "envelope-3",
            direct_message("u9xyz", "1700000000.000002", "next"),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base);
    transport.connect().await.expect("slack transport connects");
    let first = next_message(&mut transport).await;
    assert_eq!(
        first.conversation.kind,
        ConversationKind::GroupDirectMessage
    );
    let subject = first.subject.name().canonical();
    drop(first);
    let next = next_message(&mut transport).await;
    assert_eq!(next.text, "next");
    drop(next);
    provider.force_flush().unwrap();
    {
        let spans = exported.0.lock();
        let receipts: Vec<_> = spans
            .iter()
            .filter(|span| span.name == "transport.receive")
            .collect();
        let [first, edit, duplicate, next] = receipts.as_slice() else {
            panic!("expected four receipts, got {}", receipts.len());
        };
        let original = first.span_context.trace_id();
        assert_ne!(edit.span_context.trace_id(), original);
        assert_eq!(duplicate.span_context.trace_id(), original);
        assert_ne!(next.span_context.trace_id(), original);
        assert_ne!(edit.span_context.trace_id(), next.span_context.trace_id());
        for receipt in receipts {
            assert!(receipt.attributes.iter().any(|attr| attr.key.as_str() == "subject" && attr.value.to_string() == subject));
        }
    }
    provider.shutdown().unwrap();
}

#[test]
fn an_ignored_slack_edit_leaves_the_original_trace_for_one_late_forward() {
    let spans = Messages::of(traced(async {
        let permalink = "<https://example.slack.com/archives/d0123abc/p1700000000000100>";
        let forward = unfurled_forward(permalink);
        let mut edit = forward.clone();
        edit["message"]["attachments"] = json!([]);
        edit["message"]["text"] = json!("edited");
        let socket = spawn_socket_mock(vec![
            events_envelope(
                "original",
                direct_message("u9xyz", "1700000000.000001", permalink),
            ),
            events_envelope("edit", edit),
            events_envelope("forward", forward.clone()),
            events_envelope("repeat", forward),
            events_envelope("next", direct_message("u9xyz", "1700000000.000002", "next")),
        ]);
        let http = spawn_http_mock(slack_handler(vec![socket.url]));
        let mut transport = slack(&http.base);
        transport.connect().await.unwrap();
        let original = next_message(&mut transport).await;
        assert!(original.assets.is_empty());
        assert!(!original.text.contains("[quoted Slack forward"));
        let TransportEvent::LateForward(late) =
            tokio::time::timeout(Duration::from_secs(5), transport.next())
                .await
                .expect("the forward arrives")
                .expect("a routable event")
        else {
            panic!("expected a late forward");
        };
        assert_eq!(late.message_id, original.message_id);
        assert_eq!(late.subject, original.subject);
        assert_eq!(late.conversation, original.conversation);
        assert_eq!(late.reply, original.reply);
        assert_eq!(late.liveness, original.liveness);
        assert!(late.text.contains("the original answer"));
        assert_eq!(late.assets.len(), 1);
        assert_eq!(late.assets[0].name, "scene.png");
        assert_eq!(next_message(&mut transport).await.text, "next");
    }));
    let receipts = spans.named("transport.receive");
    let [original, edit, forward, _, next] = receipts.as_slice() else {
        panic!("expected five receipts, got {}", receipts.len());
    };
    let trace = original.span_context.trace_id();
    assert_ne!(edit.span_context.trace_id(), trace);
    assert_eq!(forward.span_context.trace_id(), trace);
    assert_ne!(next.span_context.trace_id(), trace);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_verified_slack_conversations_reach_the_dispatcher_when_lookup_lacks_scope() {
    const FIRST: &str = "1700000000.000001";
    const SECOND: &str = "1700000000.000002";
    const LOOKUP: &str = "/api/conversations.info?channel=";
    let mut addressed = channel_message("u9xyz", SECOND, None, "<@u0botbot> second question");
    addressed["channel"] = json!("c0789abc");
    addressed.as_object_mut().unwrap().remove("channel_type");
    let mut unaddressed = channel_message("u9xyz", "1700000000.000003", None, "just chatting");
    unaddressed["channel"] = json!("c0456def");
    unaddressed.as_object_mut().unwrap().remove("channel_type");
    let socket = spawn_socket_mock(vec![
        events_envelope("first", app_mention("u9xyz", FIRST, None, "first question")),
        events_envelope("second", addressed),
        events_envelope("unaddressed", unaddressed),
        events_envelope(
            "dm",
            direct_message("u9xyz", "1700000000.000004", "direct question"),
        ),
    ]);
    let handler = slack_handler(vec![socket.url.clone()]);
    let http = spawn_http_mock(move |path, body| {
        if path == "/api/conversations.info?channel=c0123abc" {
            json!({"ok": false, "error": "missing_scope", "needed": "channels:read"})
        } else if path.starts_with(LOOKUP) {
            json!({"ok": false, "error": "missing_scope"})
        } else {
            handler(path, body)
        }
    });
    let mut transport = slack(&http.base);
    let identity = transport.connect().await.expect("Slack connects");

    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"] = json!({"/slack/workspace-slack": doc["routes"]["/fauxlack/dev/dm"]});
    doc["routes"]["/slack/workspace-slack"]["memory"] = json!({"mode": "oneShot"});
    doc["transports"][0] = json!({
        "name": "workspace-slack", "kind": "slackSocketMode", "appTokenEnv": "APP", "botTokenEnv": "BOT",
    });
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Direct answer.")]);
    let runner = runner(broker, models, 1);
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_identities(BTreeMap::from([("workspace-slack".to_owned(), identity)]))
        .with_drivers(BTreeMap::from([(
            "workspace-slack".to_owned(),
            transport.driver(),
        )]));
    let (capture, _guard) = capture_spans();

    let lookups = || {
        http.calls()
            .into_iter()
            .filter_map(|(path, _)| path.starts_with(LOOKUP).then_some(path))
            .collect::<Vec<_>>()
    };

    let dm = next_message(&mut transport).await;
    assert_eq!(dm.conversation.kind, ConversationKind::DirectMessage);
    dispatcher.dispatch(NO_STOP_WORDS, dm);
    dispatcher
        .sessions
        .join_next()
        .await
        .expect("the DM starts a gateway session")
        .expect("the session completes");
    assert_eq!(
        lookups(),
        [
            "/api/conversations.info?channel=c0123abc",
            "/api/conversations.info?channel=c0789abc",
            "/api/conversations.info?channel=c0456def"
        ],
    );

    assert_slack_lookup_drops(&capture, transport.name(), FIRST, SECOND);

    let replies = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path == "/api/chat.postMessage")
        .map(|(_, body)| serde_json::from_str::<Value>(&body).expect("reply body is JSON"))
        .collect::<Vec<_>>();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0]["channel"], "d0123abc");
    assert_eq!(replies[0]["text"], "Direct answer.");
}

fn assert_slack_lookup_drops(
    capture: &dekopon_test_support::CaptureLayer,
    transport: &str,
    first_ts: &str,
    second_ts: &str,
) {
    use dekopon_test_support::Record;

    let unresolved = capture.events_where(
        "dekopon_gatewayd::transport::slack",
        &[("message", "gateway.conversation.unresolved")],
    );
    let [first, second, chatter] = unresolved.as_slice() else {
        panic!("expected one drop per unresolved message: {unresolved:?}");
    };
    for (record, channel, ts) in [
        (first, "c0123abc", first_ts),
        (second, "c0789abc", second_ts),
    ] {
        assert!(matches!(record, Record::Event { level: "WARN", .. }));
        assert_eq!(record.field("transport"), Some(transport));
        assert_eq!(record.field("conversation.container"), Some(TEAM));
        assert_eq!(record.field("conversation.id"), Some(channel));
        assert_eq!(record.field("message.id"), Some(ts));
        assert_eq!(record.field("error.type"), Some("response"));
        assert_eq!(record.field("slack.error"), Some("missing_scope"));
    }
    assert_eq!(first.field("slack.needed"), Some("channels:read"));
    assert_eq!(first.field("hint"), None);
    assert_eq!(second.field("slack.needed"), None);
    assert_eq!(
        second.field("hint"),
        Some("For private channels, check the groups:read bot scope")
    );
    assert!(matches!(chatter, Record::Event { level: "DEBUG", .. }));
    assert_eq!(chatter.field("cause"), Some("response"));
    assert_eq!(
        capture
            .records()
            .iter()
            .filter(|record| {
                matches!(
                    record,
                    Record::Span {
                        name: "transport.receive",
                        ..
                    }
                ) && record.field("drop.reason") == Some("conversation-unresolved")
            })
            .count(),
        3,
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_envelope_is_acknowledged_before_its_session_posts_a_markdown_answer() {
    // Slack redelivers an unacknowledged event in about three seconds, far sooner than a session
    // can finish.
    let directory = temporary();
    let mut socket = spawn_socket_mock(vec![events_envelope(
        "envelope-1",
        direct_message("u9xyz", "1700000000.000001", "how are things?"),
    )]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base);
    transport.connect().await.expect("slack transport connects");

    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let answer_text = "**Puñeta** is *vulgar*.\n\n| a | b |\n|---|---|\n| 1 | 2 |";
    let model = BlockedModel::new(answer_text);
    let driver = transport.driver();
    let message = expect_message(
        transport
            .next()
            .await
            .expect("one routable message arrives"),
    );

    let session = tokio::spawn(run_session(
        runner_with(
            broker,
            Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
            4,
        ),
        route(model_config()),
        message,
        driver,
    ));

    model.wait_until_entered().await;
    let ack = tokio::time::timeout(Duration::from_secs(5), socket.acks.recv())
        .await
        .expect("the envelope is acknowledged while the session is still running")
        .expect("the mock received an ack");
    assert_eq!(
        serde_json::from_str::<Value>(&ack).expect("ack is JSON")["envelope_id"],
        "envelope-1"
    );

    model.release();
    session.await.expect("the session completes");
    let posted = http
        .calls()
        .into_iter()
        .find(|(path, _)| path == "/api/chat.postMessage")
        .expect("the answer was posted to chat");
    let body = serde_json::from_str::<Value>(&posted.1).expect("post body is JSON");
    assert_eq!(body["blocks"][0]["type"], "markdown");
    assert_eq!(body["blocks"][0]["text"], "**Puñeta** is *vulgar*.\n\n");
    assert_eq!(body["blocks"][1]["type"], "table");
    assert_eq!(body["text"], answer_text);
    assert_eq!(body["channel"], "d0123abc");
    assert_eq!(body["thread_ts"], "1700000000.000001", "{body}");
}

fn spawn_mute_socket_mock() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("socket mock binds");
    let address = listener.local_addr().expect("socket mock address");
    listener
        .set_nonblocking(true)
        .expect("socket mock is pollable");
    let listener = tokio::net::TcpListener::from_std(listener).expect("socket mock adopts");
    tokio::spawn(async move {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(_socket) = tokio_tungstenite::accept_async(stream).await else {
            return;
        };
        std::future::pending::<()>().await;
    });
    format!("ws://{address}")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disconnected_or_silent_slack_socket_is_replaced_by_a_fresh_one() {
    for (case, first_frames, deadline) in [
        (
            "disconnect",
            vec![json!({"type": "disconnect", "reason": "refresh_requested"})],
            None,
        ),
        ("silent", Vec::new(), Some(Duration::from_millis(100))),
    ] {
        let second = spawn_socket_mock(vec![events_envelope(
            "envelope-2",
            direct_message("u9xyz", "1700000000.000002", "after reconnect"),
        )]);
        let first = spawn_socket_mock(first_frames);
        let http = spawn_http_mock(slack_handler(vec![first.url.clone(), second.url.clone()]));
        let mut transport = slack(&http.base);
        if let Some(deadline) = deadline {
            transport = transport.with_deadline(deadline);
        }
        let mut transport =
            crate::transport::recovery::RecoveringTransport::new(Box::new(transport));
        transport.connect().await.expect("slack transport connects");
        let connection = tokio::time::timeout(Duration::from_secs(10), transport.next())
            .await
            .expect("Slack reconnects")
            .expect("Slack announces the connection");
        assert!(matches!(connection, TransportEvent::Connected { .. }));

        let message = expect_message(
            tokio::time::timeout(Duration::from_secs(10), transport.next())
                .await
                .unwrap_or_else(|_| panic!("{case}: the transport reconnects on its own"))
                .expect("a message arrives on the second socket"),
        );
        assert_eq!(message.text, "after reconnect", "{case}");
        assert_eq!(
            http.calls()
                .iter()
                .filter(|(path, _)| path == "/api/apps.connections.open")
                .count(),
            2,
            "{case}: the first socket must be replaced rather than held"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_reconnect_stops_when_the_bot_token_was_revoked() {
    let first = spawn_socket_mock(vec![
        json!({"type": "disconnect", "reason": "refresh_requested"}),
    ]);
    let healthy = slack_handler(vec![first.url.clone()]);
    let logins = std::sync::atomic::AtomicUsize::new(0);
    let http = spawn_http_mock(move |path, body| {
        if path == "/api/auth.test" && logins.fetch_add(1, Ordering::SeqCst) > 0 {
            return json!({"ok": false, "error": "account_inactive"});
        }
        healthy(path, body)
    });
    let mut transport =
        crate::transport::recovery::RecoveringTransport::new(Box::new(slack(&http.base)));
    transport.connect().await.expect("slack transport connects");

    let error = tokio::time::timeout(Duration::from_secs(10), transport.next())
        .await
        .expect("a revoked bot token is not retried")
        .expect_err("the app token alone does not make a connection");
    assert!(
        matches!(&error, TransportError::Service { code } if code == "account_inactive"),
        "{error:?}"
    );
}

#[tokio::test]
async fn only_a_refused_token_is_final() {
    let slack = slack("http://127.0.0.1:9");
    for (code, retryable) in [
        ("account_inactive", false),
        ("invalid_auth", false),
        ("not_allowed_token_type", false),
        ("not_authed", false),
        ("token_expired", false),
        ("token_revoked", false),
        ("ratelimited", true),
        ("internal_error", true),
        ("http-503", true),
    ] {
        let error = TransportError::Service { code: code.into() };
        assert_eq!(slack.retryable(&error), retryable, "Slack: {code}");
    }
    for (status, retryable) in [
        (200, true),
        (401, false),
        (403, true),
        (404, false),
        (409, true),
        (429, true),
        (502, true),
    ] {
        let http = spawn_raw_http_mock(move |_| {
            (
                status,
                "application/json",
                br#"{"ok":false,"description":"http-401"}"#.to_vec(),
            )
        });
        let mut transport = telegram(&http.base);
        let error = transport.connect().await.expect_err("getMe failed");
        assert_eq!(transport.retryable(&error), retryable, "Telegram: {status}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_socket_that_never_greets_fails_inside_open() {
    let http = spawn_http_mock(slack_handler(vec![spawn_mute_socket_mock()]));
    let mut transport = slack(&http.base).with_deadline(Duration::from_millis(100));

    let error = tokio::time::timeout(Duration::from_secs(10), transport.connect())
        .await
        .expect("open bounds the greeting it waits for")
        .expect_err("a socket that never greets is not a connected transport");

    assert_eq!(
        error.category(),
        "closed",
        "an expired deadline takes the reconnect path the backoff loop already owns"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_events_that_are_not_a_persons_request_are_never_routed() {
    let dm = |ts: &str, extra: Value| {
        let mut event = direct_message("u9xyz", ts, "not a request");
        event
            .as_object_mut()
            .expect("a message event is an object")
            .extend(extra.as_object().expect("extra fields").clone());
        event
    };
    let socket = spawn_socket_mock(vec![
        events_envelope(
            "own-answer",
            direct_message(BOT_USER, "1700000000.000001", "my own answer"),
        ),
        events_envelope(
            "other-app",
            dm("1700000000.000002", json!({"bot_id": "B0OTHER"})),
        ),
        events_envelope(
            "edit",
            dm("1700000000.000003", json!({"subtype": "message_changed"})),
        ),
        events_envelope(
            "deletion",
            dm("1700000000.000004", json!({"subtype": "message_deleted"})),
        ),
        events_envelope(
            "join",
            dm("1700000000.000005", json!({"subtype": "channel_join"})),
        ),
        events_envelope("blank", dm("1700000000.000006", json!({"text": "   "}))),
        events_envelope(
            "question",
            direct_message("u9xyz", "1700000000.000007", "a real question"),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base);
    transport.connect().await.expect("slack transport connects");

    let message = next_message(&mut transport).await;
    assert_eq!(message.text, "a real question");
    assert_eq!(
        message.subject.name().canonical(),
        "drn:slack:user:t0123abc:u9xyz"
    );
}
