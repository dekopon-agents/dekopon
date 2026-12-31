use super::*;

#[tokio::test]
async fn a_refused_telegram_token_ends_startup_or_polling_without_reconnecting() {
    for status in [401, 404] {
        for (body, expected) in [
            ("", None),
            ("private detail", None),
            (
                r#"{"error_code":12345,"description":"private detail"}"#,
                Some(12345),
            ),
        ] {
            for connected in [false, true] {
                let http = spawn_raw_http_mock(move |path| {
                    if connected && path.ends_with("/getMe") {
                        return (
                            200,
                            "application/json",
                            telegram_handler(vec![])(path, "").to_string().into_bytes(),
                        );
                    }
                    (status, "application/json", body.into())
                });
                let mut transport = crate::transport::recovery::RecoveringTransport::new(Box::new(
                    telegram(&http.base),
                ));
                let error = tokio::time::timeout(Duration::from_secs(5), async {
                    if connected {
                        transport.connect().await.expect("getMe succeeds");
                        transport.next().await.expect_err("getUpdates is refused")
                    } else {
                        transport.connect().await.expect_err("getMe is refused")
                    }
                })
                .await
                .expect("a refused token is final");
                assert!(
                    matches!(error, TransportError::LoginRefused { status: actual, service_code }
                    if actual == status && service_code == expected),
                    "{error:?}"
                );
                assert!(error.to_string().contains(&format!("HTTP {status}")));
                assert!(!dekopon_core::error_chain(&error).contains("private detail"));
                let calls = http.calls();
                assert_eq!(calls.len(), if connected { 2 } else { 1 });
                assert!(calls[0].0.ends_with("/getMe"));
                if connected {
                    assert!(calls[1].0.contains("/getUpdates?"));
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_group_messages_for_another_bot_neither_start_nor_stop_a_turn() {
    let group = |id, text| telegram_chat_message(-42, "supergroup", 7, false, id, text);
    let other = "@dekopon_bot_testbot count these";
    let mut caption = group(2, other);
    caption["caption"] = caption.as_object_mut().unwrap().remove("text").unwrap();
    caption["is_topic_message"] = json!(true);
    caption["message_thread_id"] = json!(99);
    let http = spawn_http_mock(telegram_handler(vec![
        json!({"update_id": 1, "message": group(1, other)}),
        json!({"update_id": 2, "message": caption}),
        json!({"update_id": 3, "message": group(3, "@Dekopon_Bot, count these")}),
        json!({"update_id": 4, "message": group(4, "@dekopon_botstop")}),
        json!({"update_id": 5, "message": telegram_message(7, false, 5, "hello")}),
    ]));
    let mut transport = telegram(&http.base);
    let identity = transport.connect().await.expect("Telegram connects");
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["transports"] = json!([{"name":"tg","kind":"telegramLongPoll","botTokenEnv":"BOT"}]);
    doc["routes"] = json!({
        "/telegram/tg/channel/team":{"id":"-42","agent":"reviewer"},
        "/telegram/tg/dm":{"agent":"reviewer"}
    });
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("routes bind"),
    );
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing(); 2]).await;
    let model = InterruptibleModel::new([answer("counted"), answer("hi")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 4);
    let driver = Arc::new(RecordingDriver::default());
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_identities(BTreeMap::from([("tg".into(), identity)]))
        .with_drivers(BTreeMap::from([(
            "tg".into(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )]));
    let stop = ["stop".to_owned()];
    for source in ["text", "caption"] {
        let message = next_message(&mut transport).await;
        assert_eq!(message.text, other, "{source}");
        assert!(routes.route(&message).is_some(), "{source}");
        dispatcher.dispatch(&stop, message);
        assert!(dispatcher.sessions.is_empty(), "{source}");
    }
    assert_eq!(model.requests(), 0);

    dispatcher.dispatch(&stop, next_message(&mut transport).await);
    model.wait_until_entered().await;
    dispatcher.dispatch(&stop, next_message(&mut transport).await);
    model.release();
    dispatcher.finish_sessions().await;
    assert_eq!(model.requests(), 1);
    assert_eq!(driver.replies(), ["counted"]);

    dispatcher.dispatch(&stop, next_message(&mut transport).await);
    dispatcher.finish_sessions().await;
    assert_eq!(model.requests(), 2);
    assert_eq!(driver.replies(), ["counted", "hi"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_acknowledges_by_advancing_its_offset() {
    // Telegram has no separate acknowledgment call; the next poll's offset is the acknowledgment
    // and must advance past every update, including ones the daemon chose not to route.
    let mut group = telegram_chat_message(-10, "group", 42, false, 1, "");
    group["poll"] = json!({"question": "Lunch?"});
    let mut service = telegram_message(42, false, 2, "");
    service["pinned_message"] = json!({"message_id": 1});
    let mut bot = telegram_message(7, true, 3, "");
    bot["sticker"] = json!({"file_id": "wave"});
    let http = spawn_http_mock(telegram_handler(vec![
        json!({"update_id": 97, "message": group}),
        json!({"update_id": 98, "message": service}),
        json!({"update_id": 99, "message": bot}),
        json!({"update_id": 100, "message": telegram_message(7, true, 1, "a bot said this")}),
        json!({"update_id": 101, "message": telegram_message(16034700182_i64, false, 2, "a person asked this")}),
    ]));

    let mut transport = telegram(&http.base);
    let identity = transport
        .connect()
        .await
        .expect("telegram transport connects");
    assert_eq!(identity.handle.as_deref(), Some("dekopon_bot"));

    let message = expect_message(
        tokio::time::timeout(Duration::from_secs(5), transport.next())
            .await
            .expect("one update routes")
            .expect("a routable message"),
    );
    assert_eq!(message.text, "a person asked this");
    assert_eq!(
        message.subject.name().canonical(),
        "drn:telegram:user::16034700182"
    );

    assert!(
        tokio::time::timeout(Duration::from_millis(400), transport.next())
            .await
            .is_err(),
        "an empty poll produces no message"
    );
    assert!(
        http.calls()
            .iter()
            .any(|(path, _)| path.contains("offset=102")),
        "{:?}",
        http.calls()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_refuses_unreadable_dms_only_when_routed_and_advances_past_the_batch() {
    let mut sticker = telegram_message(42, false, 1, "");
    sticker["sticker"] = json!({"file_id": "wave"});
    let mut poll = telegram_message(42, false, 2, "");
    poll["poll"] = json!({"question": "Lunch?"});
    let http = spawn_http_mock(telegram_handler(vec![
        json!({"update_id": 200, "message": sticker}),
        json!({"update_id": 201, "message": poll}),
        json!({"update_id": 202, "message": telegram_message(42, false, 3, "hello")}),
    ]));
    let mut transport = telegram(&http.base);
    transport.connect().await.expect("Telegram connects");

    let directory = temporary();
    let mut doc = document(directory.path());
    doc["transports"][0] = json!({"name":"tg", "kind":"telegramLongPoll", "botTokenEnv":"BOT"});
    doc["routes"] = json!({"/telegram/tg/dm": doc["routes"]["/fauxlack/dev/dm"]});
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("done")]);
    let runner = runner(broker, Arc::clone(&models), 4);
    let driver = Arc::new(RecordingDriver::default());
    let drivers = BTreeMap::from([("tg".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let empty = Arc::new(RoutingTable::default());
    let mut unrouted = Dispatcher::new(&runner, &empty).with_drivers(drivers.clone());
    let mut routed = Dispatcher::new(&runner, &routes).with_drivers(drivers);

    let refusal = "Please resend as text or attach a photo.";
    for count in 1..=2 {
        let message = next_message(&mut transport).await;
        assert_eq!(message.message_id, MessageId::Native(count.to_string()));
        unrouted.dispatch(&[], message.clone());
        unrouted.finish_sessions().await;
        assert_eq!(driver.replies().len(), count - 1);
        routed.dispatch(&[], message);
        routed.finish_sessions().await;
        assert_eq!(driver.replies(), vec![refusal; count]);
        assert_eq!(models.requests(), 0);
        assert!(observed.try_recv().is_err());
    }
    routed.dispatch(&[], next_message(&mut transport).await);
    routed.finish_sessions().await;
    assert_eq!(driver.replies(), [refusal, refusal, "done"]);
    assert_eq!(models.requests(), 1);
    assert!(models.prompt(0).last().unwrap().1.contains("hello"));
    transport.poll_once().await.expect("next poll succeeds");
    assert!(http.calls().last().unwrap().0.ends_with("offset=203"));
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_photos_and_documents_are_routed_as_assets() {
    let http = spawn_http_mock(telegram_handler(vec![
        json!({"update_id": 300, "message": {
            "message_id": 9, "from": {"id": 16034700182_i64, "is_bot": false},
            "chat": {"id": 4242, "type": "private"},
            "caption": "what does this say?",
            "photo": [{"file_id": "thumb", "file_size": 900}, {"file_id": "full", "file_size": 214_000}]
        }}),
        json!({"update_id": 301, "message": {
            "message_id": 10, "from": {"id": 16034700182_i64, "is_bot": false},
            "chat": {"id": 4242, "type": "private"},
            "document": {"file_id": "doc-1", "file_name": "spec.pdf",
                "mime_type": "application/pdf", "file_size": 5000}
        }}),
    ]));
    let mut transport = telegram(&http.base);
    transport.connect().await.expect("telegram connects");

    let photo = next_message(&mut transport).await;
    assert_eq!(photo.refusal(), None);
    assert_eq!(photo.text, "what does this say?");
    assert_eq!(
        photo.assets,
        vec![PendingAsset {
            name: "photo.jpg".to_owned(),
            mime: "image/jpeg".to_owned(),
            size: Some(214_000),
            source: Some(AssetSourceRef::Telegram {
                file_id: "full".to_owned(),
            }),
        }],
        "a photo is routed with its largest size"
    );
    let document = next_message(&mut transport).await;
    assert_eq!(document.refusal(), None);
    assert!(document.text.is_empty());
    assert_eq!(document.assets[0].name, "spec.pdf");
    assert_eq!(document.assets[0].mime, "application/pdf");
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_liveness_and_replies_stay_inside_the_inbound_topic() {
    let polls = telegram_handler(vec![json!({"update_id": 350, "message": {
        "message_id": 11, "message_thread_id": 99, "is_topic_message": true,
        "from": {"id": 16034700182_i64, "is_bot": false},
        "chat": {"id": -1001, "type": "supergroup"}, "text": "topic work"
    }})]);
    let http = spawn_http_mock(move |path, body| {
        if path.contains("sendChatAction") {
            return json!({"ok": true, "result": true});
        }
        if path.contains("sendMessage") {
            return json!({"ok": true, "result": {"message_id": 12, "message_thread_id": 99, "is_topic_message": true, "chat": {"id": -1001}}});
        }
        polls(path, body)
    });
    let mut transport = telegram(&http.base);
    transport.connect().await.expect("Telegram connects");
    let message = next_message(&mut transport).await;

    assert_eq!(message.conversation.thread.as_deref(), Some("99"));
    assert_eq!(message.conversation.key(), "-1001:99");
    assert_eq!(
        message.reply.clone(),
        ReplyTarget::Telegram {
            chat_id: -1001,
            reply_to: Some(11),
            message_thread_id: Some(99),
        }
    );
    let target = message.liveness.clone().expect("topic liveness target");
    let driver = transport.driver();
    let typing = driver.typing().expect("Telegram leases a typing indicator");
    assert_eq!(typing.renew_every(), Duration::from_secs(4));
    typing.renew(&target).await.expect("chat action succeeds");
    transport
        .driver()
        .reply(&message.reply, OutboundReply::text("done"))
        .await
        .expect("topic reply succeeds");

    let calls = http.calls();
    let action = calls
        .iter()
        .find(|(path, _)| path.contains("sendChatAction"))
        .expect("typing action was sent");
    let action = serde_json::from_str::<Value>(&action.1).expect("action body is JSON");
    assert_eq!(action["action"], "typing");
    assert_eq!(action["chat_id"], -1001);
    assert_eq!(action["message_thread_id"], 99);
    let reply = calls
        .iter()
        .find(|(path, _)| path.contains("sendMessage"))
        .expect("reply was sent");
    let reply = serde_json::from_str::<Value>(&reply.1).expect("reply body is JSON");
    assert_eq!(reply["chat_id"], -1001);
    assert_eq!(reply["message_thread_id"], 99);
    assert_eq!(reply["reply_to_message_id"], 11);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_telegram_answer_is_split_instead_of_being_rejected_whole() {
    let http = spawn_http_mock(
        |_path, _body| json!({"ok": true, "result": {"message_id": 7, "message_thread_id": 21, "chat": {"id": -1001}}}),
    );
    let transport = telegram(&http.base);
    let reply = ReplyTarget::Telegram {
        chat_id: -1001,
        reply_to: Some(21),
        message_thread_id: None,
    };

    let long = format!("{}\n{}", "a".repeat(2_000), "🦀".repeat(3_000));
    transport
        .driver()
        .reply(&reply, OutboundReply::text(long.clone()))
        .await
        .expect("a long answer is delivered");

    let sent = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path.contains("sendMessage"))
        .map(|(_, body)| serde_json::from_str::<Value>(&body).expect("reply body is JSON"))
        .collect::<Vec<_>>();
    assert_eq!(sent.len(), 3);
    assert!(
        sent.iter().all(|body| body["text"]
            .as_str()
            .expect("each chunk carries text")
            .encode_utf16()
            .count()
            <= 4_096),
        "every chunk is inside Telegram's UTF-16 ceiling"
    );
    let rejoined = sent
        .iter()
        .map(|body| body["text"].as_str().unwrap_or_default())
        .collect::<String>();
    assert_eq!(
        rejoined, long,
        "splitting loses nothing and reorders nothing"
    );
    assert_eq!(
        sent[0]["reply_to_message_id"], 21,
        "the first chunk quotes the message it answers"
    );
    assert!(
        sent[1..]
            .iter()
            .all(|body| body["reply_to_message_id"].is_null()),
        "a continuation must not draw a second reply arrow"
    );
}

#[tokio::test]
async fn telegram_rejects_a_reply_in_an_unexpected_topic() {
    for (message_thread_id, is_topic) in [(Some(22), true), (None, true), (Some(21), false)] {
        let http = spawn_http_mock(move |_, _| {
            json!({"ok": true, "result": {
                "message_id": 7, "chat": {"id": -1001}, "message_thread_id": 21,
                "is_topic_message": is_topic, "photo": [{"file_id":"photo"}]
            }})
        });
        let target = ReplyTarget::Telegram {
            chat_id: -1001,
            reply_to: Some(21),
            message_thread_id,
        };
        for reply in [
            OutboundReply::text("text"),
            OutboundReply::with_images("photo", generated_images(1)),
        ] {
            let error = telegram(&http.base)
                .driver()
                .reply(&target, reply)
                .await
                .expect_err("wrong topic");
            assert!(matches!(error, TransportError::Response));
        }
        assert_eq!(http.calls().len(), 2);
    }
}

#[tokio::test]
async fn telegram_retries_only_the_rate_limited_photo_or_text_part() {
    use crate::transport::whatsapp::tests_media::{MediaPeer, json_reply};
    use axum::{http::StatusCode, response::IntoResponse as _};

    let peer = MediaPeer::new(|_, index| match index {
        0 => (StatusCode::TOO_MANY_REQUESTS, json_reply(json!({
            "ok":false, "parameters":{"retry_after":0}
        }))).into_response(),
        1 => json_reply(json!({"ok":true, "result":{
            "message_id":7, "chat":{"id":-1001}, "message_thread_id":21, "photo":[{"file_id":"photo"}]
        }})),
        3 => json_reply(json!({"ok":false, "error_code":429})),
        _ => json_reply(json!({"ok":true,"result":{"message_id":8,"chat":{"id":-1001}}})),
    }).await;
    let text = format!("{}tail", "a".repeat(4096));
    telegram(&peer.origin)
        .driver()
        .reply(
            &ReplyTarget::Telegram {
                chat_id: -1001,
                reply_to: Some(21),
                message_thread_id: None,
            },
            OutboundReply::with_images(text.clone(), generated_images(1)),
        )
        .await
        .expect("accepted after each refusal");
    {
        let requests = peer.requests.lock();
        assert_eq!(requests.len(), 5);
        for request in &requests[..2] {
            assert!(request.path.ends_with("/sendPhoto"));
            let form = String::from_utf8_lossy(&request.body);
            assert!(form.contains("kitty pixels") && form.contains(r#""message_id":21"#));
        }
        let parts = requests[2..]
            .iter()
            .map(|request| {
                assert!(request.path.ends_with("/sendMessage"));
                serde_json::from_slice::<Value>(&request.body).expect("text message")
            })
            .collect::<Vec<_>>();
        assert_eq!(parts[1], parts[2]);
        assert_eq!(parts[0]["text"], &text[..4096]);
        assert_eq!(parts[2]["text"], "tail");
        assert!(
            parts
                .iter()
                .all(|part| part.get("reply_to_message_id").is_none())
        );
    }
    peer.finish().await;
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn telegram_call_failures_never_render_bot_tokens() {
    use std::error::Error as _;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    const TOKEN: &str = "synthetic-telegram-token-every-call";
    const FILE_PATH: &str = "documents/report.pdf";

    let described = format!(r#"{{"ok":true,"result":{{"file_path":"{FILE_PATH}"}}}}"#);
    let answered = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{described}",
        described.len()
    );
    let truncated = "HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{";
    let script: Vec<(String, Option<String>)> = vec![
        (format!("GET /bot{TOKEN}/getMe "), None),
        (
            format!("GET /bot{TOKEN}/getMe "),
            Some(truncated.to_owned()),
        ),
        (format!("GET /bot{TOKEN}/getUpdates?"), None),
        (format!("GET /bot{TOKEN}/getFile?"), None),
        (format!("GET /bot{TOKEN}/getFile?"), Some(answered.clone())),
        (format!("GET /file/bot{TOKEN}/{FILE_PATH} "), None),
        (format!("GET /bot{TOKEN}/getFile?"), Some(answered)),
        (
            format!("GET /file/bot{TOKEN}/{FILE_PATH} "),
            Some(truncated.to_owned()),
        ),
        (format!("POST /bot{TOKEN}/sendChatAction "), None),
        (
            format!("POST /bot{TOKEN}/sendChatAction "),
            Some(truncated.to_owned()),
        ),
        (format!("POST /bot{TOKEN}/sendMessage "), None),
        (format!("POST /bot{TOKEN}/sendPhoto "), None),
    ];

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback peer");
    let endpoint = format!("http://{}", listener.local_addr().expect("bound address"));
    let peer = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(10), async {
            for (expected, answer) in script {
                let (mut stream, _) = listener.accept().await.expect("accept Bot API call");
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    assert!(request.len() < 8192, "bounded request headers");
                    request.push(stream.read_u8().await.expect("read request byte"));
                }
                let request = String::from_utf8(request).expect("ASCII headers");
                assert!(
                    request.starts_with(&expected),
                    "the credential is on the wire: expected {expected:?}"
                );
                if let Some(answer) = answer {
                    stream
                        .write_all(answer.as_bytes())
                        .await
                        .expect("send scripted answer");
                }
            }
        })
        .await
        .expect("peer lifetime is bounded");
    });

    let mut transport = crate::transport::telegram::TelegramTransport::new(
        "token-bearing-telegram".to_owned(),
        endpoint,
        TOKEN.to_owned(),
    )
    .expect("build token-owning transport");
    let fetcher = transport
        .asset_fetcher()
        .expect("Telegram fetches its own attachments");
    let driver = transport.driver();
    let typing = driver.typing().expect("Telegram leases a typing indicator");
    let asset = AssetSourceRef::Telegram {
        file_id: "synthetic-file-id".to_owned(),
    };
    let showing = LivenessTarget::Telegram {
        chat_id: 4242,
        message_thread_id: None,
        message_id: 77,
    };
    let answering = ReplyTarget::Telegram {
        chat_id: 4242,
        reply_to: None,
        message_thread_id: None,
    };

    let failures = tokio::time::timeout(Duration::from_secs(10), async {
        vec![
            (
                "connect",
                transport.connect().await.expect_err("broken peer"),
            ),
            (
                "connect: response body",
                transport.connect().await.expect_err("broken peer"),
            ),
            (
                "poll",
                transport.poll_once().await.expect_err("broken peer"),
            ),
            (
                "fetch: getFile",
                fetcher.fetch(&asset, 1024).await.expect_err("broken peer"),
            ),
            (
                "fetch: download",
                fetcher.fetch(&asset, 1024).await.expect_err("broken peer"),
            ),
            (
                "fetch: download body",
                fetcher.fetch(&asset, 1024).await.expect_err("broken peer"),
            ),
            (
                "typing",
                typing.renew(&showing).await.expect_err("broken peer"),
            ),
            (
                "typing: response body",
                typing.renew(&showing).await.expect_err("broken peer"),
            ),
            (
                "send_text",
                driver
                    .reply(&answering, OutboundReply::text("an answer"))
                    .await
                    .expect_err("broken peer"),
            ),
            (
                "send_photo",
                driver
                    .reply(
                        &answering,
                        OutboundReply::with_images("a caption", generated_images(1)),
                    )
                    .await
                    .expect_err("broken peer"),
            ),
        ]
    })
    .await
    .expect("every call fails promptly");
    peer.await.expect("peer completed");

    for (call, error) in &failures {
        let TransportError::Request(cause) = error else {
            panic!("{call}: expected a typed request failure, got {error:?}");
        };
        let request = cause
            .downcast_ref::<reqwest::Error>()
            .expect("reqwest cause preserved");
        assert!(
            request.is_request() || request.is_body() || request.is_decode(),
            "{call}: a send or a read of the answer failed"
        );
        assert!(
            request.url().is_none(),
            "{call}: credential-bearing URL is removed"
        );
        assert!(
            request.source().is_some(),
            "{call}: underlying failure remains inspectable"
        );
        for rendered in [
            error.to_string(),
            format!("{error:?}"),
            dekopon_core::error_chain(error),
        ] {
            assert!(
                !rendered.contains(TOKEN),
                "{call}: bot token must never be rendered: {rendered}"
            );
        }
        assert_eq!(error.category(), "request");
    }
}
