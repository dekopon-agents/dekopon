use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn telegram_acknowledges_by_advancing_its_offset() {
    // Telegram has no separate acknowledgment call; the next poll's offset is the acknowledgment
    // and must advance past every update, including ones the daemon chose not to route.
    let http = spawn_http_mock(telegram_handler(vec![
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
async fn telegram_photos_and_documents_are_routed_as_assets() {
    let http = spawn_http_mock(telegram_handler(vec![
        json!({"update_id": 300, "message": {
            "message_id": 9, "from": {"id": 16034700182_i64, "is_bot": false},
            "chat": {"id": 4242, "type": "private"},
            "caption": "what does this say?", "media_group_id": "native-album-1",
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
    assert_eq!(photo.text, "what does this say?");
    assert_eq!(photo.native_group.as_deref(), Some("native-album-1"));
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
    assert!(document.text.is_empty());
    assert_eq!(document.assets[0].name, "spec.pdf");
    assert_eq!(document.assets[0].mime, "application/pdf");
}

#[test]
fn an_asset_note_numbers_what_the_model_cannot_fetch() {
    let pdf = PendingAsset {
        name: "spec.pdf".to_owned(),
        mime: "application/pdf".to_owned(),
        size: Some(5000),
        source: Some(AssetSourceRef::Telegram {
            file_id: "doc-1".to_owned(),
        }),
    };
    for (case, assets, inputs, any_fetchable, present, absent) in [
        (
            "a document without the image modality",
            vec![pdf, pending("shot.png", "image/png", 2048)],
            asset::NativeInputs {
                images: false,
                documents: true,
            },
            true,
            &[
                "chat-asset:1 — spec.pdf",
                "chat-asset:2",
                "cannot be shown images",
            ][..],
            &[][..],
        ),
        (
            "an unsupported media type",
            vec![pending("clip.mp4", "video/mp4", 1024)],
            asset::NativeInputs::ALL,
            false,
            &["video (video/mp4, 1 KB)", "chat-asset:"][..],
            &["fetch_chat_asset"][..],
        ),
    ] {
        let store = asset_store();
        let registered = store.assets_for(
            &private_conversation_key("dev", "c1", SUBJECT),
            assets,
            Instant::now(),
        );
        let note = asset::reference_note(
            &registered,
            inputs,
            crate::asset::TextReader::AssetCat,
            crate::transport::MAX_INBOUND_TEXT_BYTES,
        )
        .text;

        assert_eq!(fetchable(&registered, inputs), any_fetchable, "{case}");
        assert!(
            !registered
                .inventory
                .last()
                .expect("a registered asset")
                .is_fetchable(inputs),
            "{case}"
        );
        for text in present {
            assert!(note.contains(text), "{case}: {note}");
        }
        for text in absent {
            assert!(!note.contains(text), "{case}: {note}");
        }
    }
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
    let mut transport = telegram_with(&http.base, LivenessMode::Native);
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
    transport
        .driver()
        .typing()
        .expect("Telegram leases a typing indicator")
        .renew(&target)
        .await
        .expect("chat action succeeds");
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
    // Telegram's send-message call refuses text over 4,096 UTF-16 units, which is half the
    // gateway's own outbound bound.
    let http = spawn_http_mock(
        |_path, _body| json!({"ok": true, "result": {"message_id": 7, "message_thread_id": 21, "chat": {"id": -1001}}}),
    );
    let transport = telegram(&http.base);
    let reply = ReplyTarget::Telegram {
        chat_id: -1001,
        reply_to: Some(21),
        message_thread_id: None,
    };

    // Counting Unicode scalar values instead of UTF-16 code units undercounts astral characters
    // like emoji, which could produce a message Telegram still refuses as too long.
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
    }
    peer.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_telegram_chat_is_one_conversation_and_another_chat_is_another() {
    let http = spawn_http_mock(telegram_handler(vec![
        json!({"update_id": 200, "message": telegram_message(16034700182_i64, false, 1, "first")}),
        json!({"update_id": 201, "message": telegram_message(16034700182_i64, false, 2, "second")}),
        json!({"update_id": 202, "message": telegram_chat_message(-1001, "supergroup", 16034700182_i64, false, 3, "over here")}),
    ]));

    let mut transport = telegram(&http.base);
    transport
        .connect()
        .await
        .expect("telegram transport connects");

    let first = next_message(&mut transport).await;
    let second = next_message(&mut transport).await;
    let group = next_message(&mut transport).await;

    assert_eq!(first.conversation.key(), "42");
    assert_eq!(
        first.conversation.key(),
        second.conversation.key(),
        "two messages in one chat are one conversation"
    );
    assert_eq!(group.conversation.key(), "-1001");
    assert_ne!(first.conversation.key(), group.conversation.key());
}
