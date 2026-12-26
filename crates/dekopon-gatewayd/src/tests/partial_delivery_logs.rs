use super::*;

async fn partial_reply_event(
    driver: Arc<dyn ChatDriver>,
    reply: ReplyTarget,
) -> dekopon_test_support::Record {
    use crate::progress::{
        Delivery, ProgressInputs, ProgressPolicy, Terminal, UnsentFiles, Visibility,
    };

    let (capture, _guard) = capture_spans();
    let (mut policy, _sink) = ProgressPolicy::start(ProgressInputs {
        driver,
        target: None,
        reply,
        transport: "chat".into(),
        conversation: dekopon_broker_protocol::ConversationKind::DirectMessage,
        detail: ProgressDetail::Plain,
        settings: LivenessSettings::default(),
        keep_alive: KeepAlive::default(),
        liveness: Arc::new(ResolvedLiveness::default()),
        cancellation: crate::session::SessionCancellation::new(),
        max_duration: None,
        visibility: Visibility::Normal,
        answer: crate::progress::AnswerPlace::Progress,
        sign: None,
    });
    let answer = OutboundReply::text("private-answer".repeat(300));
    let delivery = policy.terminal(Terminal::Answered(answer)).await;
    assert!(
        matches!(&delivery, Delivery::Undelivered { confirmed: 1.., files: UnsentFiles::Only(failed), .. } if failed.is_empty()),
        "{delivery:?}"
    );
    let mut failures = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("event", "gateway_reply_failed"),
            ("error.type", "partial-delivery"),
        ],
    );
    assert_eq!(failures.len(), 1);
    assert!(
        capture
            .events_where("dekopon_gatewayd", &[("event", "gateway_reply_refused")])
            .is_empty()
    );
    let log = capture.events_text();
    for forbidden in [
        "private-answer",
        "private-body",
        "chat_id",
        "test-token",
        "discord-test-bot-token",
        "http://",
        "https://",
    ] {
        assert!(!log.contains(forbidden), "logged {forbidden}");
    }
    failures.pop().unwrap()
}

#[tokio::test]
async fn discord_partial_delivery_logs_the_second_posts_service_code() {
    for (status, code) in [(403, 50013), (429, 20028), (400, 0)] {
        let calls = AtomicUsize::new(0);
        let http = spawn_raw_http_mock(move |_| {
            let (status, body) = if calls.fetch_add(1, Ordering::SeqCst) != 1 {
                (
                    200,
                    json!({"id": DISCORD_MESSAGE, "channel_id": DISCORD_CHANNEL}),
                )
            } else {
                (
                    status,
                    json!({"code":code, "retry_after":60, "message":"private-body https://example.invalid"}),
                )
            };
            (status, "application/json", body.to_string().into_bytes())
        });
        let event = partial_reply_event(
            discord(&http.base).driver(),
            ReplyTarget::Discord {
                channel_id: DISCORD_CHANNEL.into(),
                reply_to: None,
            },
        )
        .await;
        // The rate limit holds the line back too.
        assert_eq!(http.calls().len(), if status == 429 { 2 } else { 3 });
        assert_eq!(event.field("cause"), Some("service"));
        assert_eq!(event.field("service_code"), Some(code.to_string().as_str()));
        assert_eq!(
            event.field("http.response.status_code"),
            Some(status.to_string().as_str())
        );
    }
}

#[tokio::test]
async fn discord_partial_delivery_logs_a_dropped_request_without_its_url() {
    let calls = AtomicUsize::new(0);
    let endpoint = serve_http(move |_, _, _| {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            let body = json!({"id": DISCORD_MESSAGE, "channel_id": DISCORD_CHANNEL});
            format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{body}").into_bytes()
        } else {
            Vec::new()
        }
    });
    let event = partial_reply_event(
        discord(&endpoint).driver(),
        ReplyTarget::Discord {
            channel_id: DISCORD_CHANNEL.into(),
            reply_to: None,
        },
    )
    .await;
    assert_eq!(event.field("cause"), Some("request"));
    assert_eq!(event.field("service_code"), None);
    assert_eq!(
        event.field("error"),
        Some(
            "chat service accepted only part of the reply: chat service request failed: error sending request: client error (SendRequest): connection closed before message completed"
        )
    );
}

#[tokio::test]
async fn telegram_logs_the_last_refusal_even_after_partial_delivery() {
    let calls = AtomicUsize::new(0);
    let http = spawn_http_mock(move |_, body| match calls.fetch_add(1, Ordering::SeqCst) {
        0 | 3 => json!({"ok":true,"result":{"message_id":7,"chat":{"id":-1001}}}),
        1 => json!({"ok":false,"parameters":{"retry_after":0}}),
        _ => {
            json!({"ok":false,"error_code":429,
                "description":format!("chat flooded 12345:test-token https://example.invalid/private-body {body}")})
        }
    });
    let event = partial_reply_event(
        telegram(&http.base).driver(),
        ReplyTarget::Telegram {
            chat_id: -1001,
            reply_to: Some(21),
            message_thread_id: None,
        },
    )
    .await;
    assert_eq!(http.calls().len(), 4);
    assert_eq!(event.field("cause"), Some("service"));
    assert_eq!(event.field("service_code"), Some("429"));
    assert_eq!(event.field("reason"), None);
}

#[tokio::test]
async fn telegram_first_part_refusals_log_the_code_and_not_the_description() {
    let http = spawn_http_mock(|path, _| {
        let echo = if path.contains("sendPhoto") {
            "private-answer"
        } else {
            "private-answer{}"
        };
        json!({"ok":false,"error_code":400,
            "description":format!("Bad Request: message thread not found 12345:test-token {echo} {}", "é".repeat(300))})
    });
    let driver = telegram(&http.base).driver();
    let target = ReplyTarget::Telegram {
        chat_id: -1001,
        reply_to: None,
        message_thread_id: None,
    };
    for reply in [
        OutboundReply::text("private-answer{}"),
        OutboundReply::with_images("private-answer", generated_images(1)),
    ] {
        let (capture, _guard) = capture_spans();
        driver.reply(&target, reply).await.expect_err("refused");
        let events =
            capture.events_where("dekopon_gatewayd", &[("event", "gateway_reply_refused")]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].field("service_code"), Some("400"));
        assert_eq!(events[0].field("reason"), None);
        let log = capture.events_text();
        assert!(!log.contains("test-token"));
        assert!(!log.contains("private-answer"));
        assert!(!log.contains("message thread not found"));
    }
    assert_eq!(http.calls().len(), 2);
}

#[tokio::test]
async fn telegram_refusal_logs_omit_the_request_token_for_each_line_ending() {
    let mut leaks = Vec::new();
    for loaded in [
        "12345:test-token\n",
        "12345:test-token\r\n",
        "\n12345:test-token",
        "\r\n12345:test-token",
        "12345:test\n-token",
        "12345:test\r\n-token",
        "12345:test\t-token",
    ] {
        let http = spawn_http_mock(|path, body| {
            let request: Value = serde_json::from_str(body).unwrap();
            if request["text"].as_str().unwrap().len() == 4096 {
                return json!({"ok":true,"result":{"message_id":7,"chat":{"id":-1001}}});
            }
            let echo = path
                .strip_prefix("/bot")
                .unwrap()
                .strip_suffix("/sendMessage")
                .unwrap();
            assert!(echo == "12345:test-token");
            json!({"ok":false,"error_code":400,
                "description":format!("Bad Request: message thread not found {echo}")})
        });
        let driver = crate::transport::telegram::TelegramTransport::new(
            "tg".into(),
            http.base.clone(),
            credential_value("BOT", loaded.into()).unwrap(),
            liveness_settings(LivenessMode::Off),
        )
        .unwrap()
        .driver();
        let mut notice = message("hello");
        notice.reply = ReplyTarget::Telegram {
            chat_id: -1001,
            reply_to: None,
            message_thread_id: None,
        };
        for (length, event, category) in [
            (10, "gateway_reply_refused", "service"),
            (4100, "gateway_reply_failed", "partial-delivery"),
        ] {
            let (capture, _guard) = capture_spans();
            crate::session::answer_outside_session(&driver, &notice, &"x".repeat(length)).await;
            let events = capture.events_where("dekopon_gatewayd", &[("event", event)]);
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].field("error.type"), Some(category));
            assert_eq!(events[0].field("service_code"), Some("400"));
            assert_eq!(events[0].field("reason"), None);
            if capture.events_text().contains("test-token") {
                leaks.push((loaded, event));
            }
        }
        assert_eq!(http.calls().len(), 3);
    }
    assert!(leaks.is_empty(), "{leaks:?}");
}

#[tokio::test]
async fn telegram_refusal_logs_omit_an_answer_quoted_without_its_footer() {
    let cause = "not enough rights to send text messages to the chat";
    let http = spawn_http_mock(move |path, _| {
        let echo = if path.ends_with("/sendPhoto") {
            "'private answer' and 'private footer'"
        } else {
            "'private answer'"
        };
        json!({"ok":false,"error_code":400,
            "description":format!("Bad Request: {cause} {echo}")})
    });
    let target = ReplyTarget::Telegram {
        chat_id: -1001,
        reply_to: None,
        message_thread_id: None,
    };
    let driver = telegram(&http.base).driver();
    let (capture, _guard) = capture_spans();
    for reply in [
        OutboundReply::text("private answer"),
        OutboundReply::with_images("private answer", generated_images(1)),
    ] {
        let reply = reply.with_footer(Some(crate::progress::Footer::Custom(
            "private footer".into(),
        )));
        driver.reply(&target, reply).await.expect_err("refused");
    }
    let calls = http.calls();
    assert_eq!(calls.len(), 2);
    assert!(calls[0].1.contains(r"private answer\n\nprivate footer"));
    assert!(calls[1].1.contains("private answer\n\nprivate footer"));
    let events = capture.events_where("dekopon_gatewayd", &[("event", "gateway_reply_refused")]);
    assert_eq!(events.len(), 2);
    for event in events {
        assert_eq!(event.field("service_code"), Some("400"));
        assert_eq!(event.field("reason"), None);
    }
    let log = capture.events_text();
    assert!(!log.contains(cause));
    assert!(!log.contains("private answer"));
    assert!(!log.contains("private footer"));
}

#[tokio::test]
async fn telegram_logs_the_refusal_of_a_partial_notice_outside_a_session() {
    let calls = AtomicUsize::new(0);
    let http = spawn_http_mock(move |_, _| {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            json!({"ok":true,"result":{"message_id":7,"chat":{"id":-1001}}})
        } else {
            json!({"ok":false,"error_code":400,"description":"Bad Request: message thread not found"})
        }
    });
    let mut notice = message("hello");
    notice.reply = ReplyTarget::Telegram {
        chat_id: -1001,
        reply_to: None,
        message_thread_id: None,
    };
    let (capture, _guard) = capture_spans();
    crate::session::answer_outside_session(
        &telegram(&http.base).driver(),
        &notice,
        &"x".repeat(4100),
    )
    .await;
    assert_eq!(http.calls().len(), 2);
    let events = capture.events_where("dekopon_gatewayd", &[("error.type", "partial-delivery")]);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("service_code"), Some("400"));
    assert_eq!(events[0].field("reason"), None);
}
