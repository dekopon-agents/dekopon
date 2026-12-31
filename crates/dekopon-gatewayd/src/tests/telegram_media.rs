use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn the_first_prompt_explains_why_an_oversized_telegram_clip_cannot_transfer() {
    let http = spawn_http_mock(telegram_handler(vec![
        json!({"update_id": 300, "message": {
            "message_id": 9, "from": {"id": 123, "is_bot": false},
            "chat": {"id": 42, "type": "private"}, "caption": "Inspect this clip.",
            "video": {"file_id": "clip", "file_name": "clip.mp4",
                      "mime_type": "video/mp4", "file_size": 9437184}
        }}),
    ]));
    let mut transport = telegram(&http.base);
    transport.connect().await.unwrap();
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Please send a smaller clip.")]);
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        next_message(&mut transport).await,
        Arc::new(RecordingDriver::default()),
    )
    .await;
    let prompt = &models.prompt(0)[1].1;
    assert!(prompt.contains("Inspect this clip."), "{prompt}");
    assert!(prompt.contains("clip.mp4 (video/mp4, 9437184 bytes) — attached to this message — exceeds the 8388608-byte transfer limit"), "{prompt}");
    assert!(!prompt.contains("a command can take"), "{prompt}");
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_voice_audio_video_and_animation_become_assets() {
    let cases: [(&str, &str, &str, &[u8]); 4] = [
        (
            "voice",
            "Audio/Ogg; codecs=opus",
            "audio/ogg",
            include_bytes!("../../tests/fixtures/media/cat-meow-opus.ogg"),
        ),
        (
            "audio",
            "audio/mp4",
            "audio/mp4",
            include_bytes!("../../tests/fixtures/media/cat-meow.m4a"),
        ),
        (
            "video",
            "video/mp4",
            "video/mp4",
            include_bytes!("../../tests/fixtures/media/cat-gallop.mp4"),
        ),
        (
            "animation",
            "image/gif",
            "image/gif",
            include_bytes!("../../tests/fixtures/media/cat-gallop-animated.gif"),
        ),
    ];
    let updates = cases
        .iter()
        .enumerate()
        .map(|(index, (field, raw, _, bytes))| {
            let mut message = json!({
                "message_id": 20 + index, "from": {"id": 16034700182_i64, "is_bot": false},
                "chat": {"id": 4242, "type": "private"}
            });
            message[*field] = json!({"file_id": field, "mime_type": raw, "file_size": bytes.len()});
            if *field == "animation" {
                message["document"] =
                    json!({"file_id":"duplicate", "mime_type":"application/octet-stream"});
            }
            json!({"update_id": 300 + index, "message": message})
        })
        .collect();
    let handler = telegram_handler(updates);
    let http = spawn_raw_http_mock(move |path| {
        if path.starts_with("/file/") {
            let field = path.rsplit('/').next().unwrap();
            let (_, _, mime, bytes) = cases.iter().find(|(key, _, _, _)| *key == field).unwrap();
            return (200, *mime, bytes.to_vec());
        }
        let body = if let Some(file_id) = path.split("file_id=").nth(1) {
            json!({"ok":true, "result":{"file_path":format!("media/{file_id}")}})
        } else {
            handler(path, "")
        };
        (200, "application/json", serde_json::to_vec(&body).unwrap())
    });
    let mut transport = telegram(&http.base);
    transport.connect().await.expect("telegram connects");
    let fetcher = transport.asset_fetcher().unwrap();

    for (field, _, mime, bytes) in cases {
        let message = next_message(&mut transport).await;
        let [asset] = message.assets.as_slice() else {
            panic!("one {field} asset");
        };
        assert_eq!(asset.mime, mime);
        assert_eq!(asset.size, Some(bytes.len() as u64));
        let source = AssetSourceRef::Telegram {
            file_id: field.to_owned(),
        };
        assert_eq!(asset.source, Some(source.clone()));
        let fetched = fetcher
            .fetch(&source, dekopon_core::asset::MAX_DECODED_ASSET_BYTES as u64)
            .await
            .expect("getFile and download return the fixture");
        assert_eq!(fetched, bytes);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_selects_the_bot_api_method_and_multipart_field_for_each_media_label() {
    let cases: [(&str, &str, &str, &str, &[u8]); 6] = [
        ("image/png", "sendPhoto", "photo", "png", b"png pixels"),
        ("image/jpeg", "sendPhoto", "photo", "jpg", b"jpeg pixels"),
        (
            "image/gif",
            "sendAnimation",
            "animation",
            "gif",
            include_bytes!("../../tests/fixtures/media/cat-gallop-animated.gif"),
        ),
        (
            "audio/ogg",
            "sendVoice",
            "voice",
            "ogg",
            include_bytes!("../../tests/fixtures/media/cat-meow-opus.ogg"),
        ),
        (
            "audio/mp4",
            "sendAudio",
            "audio",
            "m4a",
            include_bytes!("../../tests/fixtures/media/cat-meow.m4a"),
        ),
        (
            "video/mp4",
            "sendVideo",
            "video",
            "mp4",
            include_bytes!("../../tests/fixtures/media/cat-gallop.mp4"),
        ),
    ];
    for (label, method, field, extension, bytes) in cases {
        let http = spawn_http_mock(move |path, _| {
            assert!(path.ends_with(&format!("/{method}")));
            let mut result = json!({"message_id":12, "message_thread_id":77, "is_topic_message":true, "chat":{"id":-1001}});
            result[field] = if field == "photo" {
                json!([{"file_id":"small"}, {"file_id":"large"}])
            } else {
                json!({"file_id":"media"})
            };
            json!({"ok":true, "result":result})
        });
        let image = GeneratedImage::new(
            dekopon_model::asset::DiskBlob::from_bytes(bytes).unwrap(),
            label.to_owned(),
            dekopon_broker_protocol::AssetEncoding::Identity,
        );
        telegram(&http.base)
            .driver()
            .reply(
                &ReplyTarget::Telegram {
                    chat_id: -1001,
                    reply_to: Some(3),
                    message_thread_id: Some(77),
                },
                OutboundReply::with_images("Cat media", vec![image]),
            )
            .await
            .expect("Bot API accepted the attachment");
        let calls = http.calls();
        let [(path, multipart)] = calls.as_slice() else {
            panic!("expected one Bot API call for {label}");
        };
        assert!(path.ends_with(&format!("/{method}")));
        for expected in [
            format!("name=\"{field}\""),
            format!("filename=\"asset-1.{extension}\""),
            format!("Content-Type: {label}"),
            "name=\"chat_id\"\r\n\r\n-1001\r\n".to_owned(),
            "name=\"reply_parameters\"".to_owned(),
            "\"message_id\":3".to_owned(),
            "name=\"message_thread_id\"\r\n\r\n77\r\n".to_owned(),
            "Cat media".to_owned(),
            String::from_utf8_lossy(bytes).into_owned(),
        ] {
            assert!(
                multipart.contains(&expected),
                "expected multipart part for {label}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_refuses_unsupported_media_with_the_supported_formats_before_calling_the_bot_api()
{
    use dekopon_agent::attachment::{AttachmentReference, MediaSendRefusal};
    let http = spawn_http_mock(|_, _| panic!("no Bot API calls for refused media"));
    let image = GeneratedImage::new(
        dekopon_model::asset::DiskBlob::from_bytes(include_bytes!(
            "../../tests/fixtures/media/cat-gallop-animated.webp"
        ))
        .unwrap(),
        "image/webp".into(),
        dekopon_broker_protocol::AssetEncoding::Identity,
    );
    let error = telegram(&http.base)
        .driver()
        .reply(
            &ReplyTarget::Telegram {
                chat_id: 42,
                reply_to: None,
                message_thread_id: None,
            },
            OutboundReply::with_images("Cat media", vec![image]),
        )
        .await
        .expect_err("Telegram refuses WebP");
    assert!(matches!(
        error,
        TransportError::MediaSend(MediaSendRefusal::UnsupportedType {
            asset: AttachmentReference::ReplyAttachment(1),
            platform: "Telegram",
            ..
        }),
    ));
    assert_eq!(
        error.to_string(),
        "Telegram cannot send attachment 1 with this MIME type. Ask the user for a copy in one of these formats (image/png, image/jpeg, image/gif, audio/ogg, audio/mpeg, audio/mp4, video/mp4)."
    );
    assert!(http.calls().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_sends_one_photo_per_attachment_and_captions_the_first() {
    let http = spawn_http_mock(|path, _body| {
        assert!(path.contains("sendPhoto"));
        json!({
            "ok": true,
            "result": {
                "message_id": 12,
                "chat": {"id": -1001},
                "photo": [{"file_id": "photo-large"}]
            }
        })
    });
    let transport = telegram(&http.base);

    transport
        .driver()
        .reply(
            &ReplyTarget::Telegram {
                chat_id: -1001,
                reply_to: None,
                message_thread_id: None,
            },
            OutboundReply::with_images("Two kittens.", generated_images(2)),
        )
        .await
        .expect("both photos are accepted");

    let calls = http.calls();
    assert_eq!(calls.len(), 2);
    assert!(calls[0].1.contains("filename=\"asset-1.png\""));
    assert!(calls[0].1.contains("Two kittens."));
    assert!(calls[1].1.contains("filename=\"asset-2.png\""));
    assert!(
        !calls[1].1.contains("Two kittens."),
        "the caption is written once: {}",
        calls[1].1
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_reports_partial_delivery_when_long_image_text_fails_after_the_photo() {
    let http = spawn_http_mock(|path, _body| {
        if path.contains("sendPhoto") {
            json!({
                "ok": true,
                "result": {
                    "message_id": 12,
                    "chat": {"id": 42},
                    "photo": [{"file_id": "photo"}]
                }
            })
        } else {
            json!({"ok": false, "description": "message rejected"})
        }
    });
    let transport = telegram(&http.base);

    let reply = OutboundReply::with_images("x".repeat(1_025), generated_images(1));
    let mut receipt = crate::transport::receipt::Receipt::of(&reply);
    let error = transport
        .driver()
        .send(
            &ReplyTarget::Telegram {
                chat_id: 42,
                reply_to: None,
                message_thread_id: None,
            },
            reply,
            &mut receipt,
        )
        .await
        .expect_err("the photo succeeded before the text failed");
    assert!(matches!(error, TransportError::ReplyRefused { .. }));
    assert_eq!(
        receipt.files(),
        [dekopon_agent::attachment::Attempt::Confirmed]
    );
    assert_eq!(receipt.confirmed(), 0);
    assert_eq!(http.calls().len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_names_the_unsent_photos_when_one_fails_after_an_earlier_photo() {
    use crate::progress::Delivery;
    use dekopon_agent::attachment::Attempt::{Confirmed, Held, Refused};

    let photos = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let http = spawn_http_mock(move |path, _body| {
        let photo = photos.fetch_add(
            usize::from(path.contains("sendPhoto")),
            std::sync::atomic::Ordering::SeqCst,
        );
        if path.contains("sendPhoto") && photo == 0 {
            json!({
                "ok": true,
                "result": {"message_id": 12, "chat": {"id": 42}, "photo": [{"file_id": "photo"}]}
            })
        } else {
            json!({"ok": false, "error_code": 400, "description": "photo rejected"})
        }
    });
    let (capture, _guard) = capture_spans();
    let delivery = Delivery::send(
        &*telegram(&http.base).driver(),
        &ReplyTarget::Telegram {
            chat_id: 42,
            reply_to: None,
            message_thread_id: None,
        },
        OutboundReply::with_images("three kittens", generated_images(3)),
    )
    .await;
    assert!(delivery.accepted());
    assert_eq!(delivery.files, [Confirmed, Refused, Held]);
    assert_eq!(
        delivery.owed.as_deref(),
        Some("Not attached: asset-2.png, asset-3.png")
    );
    let events = capture.events_where("dekopon_gatewayd", &[("error.type", "partial-delivery")]);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("service_code"), Some("400"));
    assert_eq!(events[0].field("reason"), None);
    assert!(!capture.events_text().contains("photo rejected"));
    assert_eq!(
        http.calls().len(),
        2,
        "no photo is attempted after the failure"
    );
}
