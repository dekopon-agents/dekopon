use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn slack_uploads_each_attachment_then_shares_them_once_without_sending_the_token_to_the_upload_url()
 {
    let base = Arc::new(Mutex::new(String::new()));
    let response_base = Arc::clone(&base);
    let api = spawn_http_mock(move |path, _body| match path {
        "/api/files.getUploadURLExternal" => json!({
            "ok": true,
            "upload_url": format!("{}/upload", response_base.lock()),
            "file_id": "f-generated"
        }),
        "/upload" => json!({"uploaded": true}),
        "/api/files.completeUploadExternal" => {
            json!({"ok": true, "files": [{"id": "f-generated"}]})
        }
        "/api/files.info?file=f-generated" => {
            json!({"ok": true, "file": {"shares": {"private": {
                "d0123abc": [{"ts": "1712345678.000101", "thread_ts": "1712345678.000100"}]
            }}}})
        }
        other => panic!("unexpected Slack image call: {other}"),
    });
    *base.lock() = api.base.clone();
    let driver = slack(&api.base).driver();

    driver
        .reply(
            &ReplyTarget::Slack {
                channel: "d0123abc".to_owned(),
                thread_ts: Some("1712345678.000100".to_owned()),
            },
            OutboundReply::with_images(
                "Here is your kitty.",
                vec![generated_image(), generated_video()],
            ),
        )
        .await
        .expect("the file share is accepted");

    let calls = api.calls();
    assert_eq!(
        calls.len(),
        6,
        "two uploads, then one share and the lookup of its ts"
    );
    assert!(calls[0].1.contains("filename=asset-1.png"));
    assert!(calls[0].1.contains("length=20"));
    assert!(calls[1].1.contains("kitty pixels"));
    assert!(calls[2].1.contains("filename=asset-2.mp4"));
    assert_eq!(calls[3].1.as_bytes(), b"mp4\0frames");
    assert_eq!(calls[4].0, "/api/files.completeUploadExternal");
    let share: Value = serde_json::from_str(&calls[4].1).expect("completion JSON");
    assert_eq!(share["channel_id"], "d0123abc");
    assert_eq!(share["thread_ts"], "1712345678.000100");
    assert_eq!(share["initial_comment"], "Here is your kitty.");
    assert_eq!(
        share["files"],
        json!([
            {"id": "f-generated", "title": "asset-1.png"},
            {"id": "f-generated", "title": "asset-2.mp4"}
        ])
    );
    let headers = api.headers();
    assert_eq!(headers.len(), 6);
    for upload in [&headers[1], &headers[3]] {
        assert!(
            !upload.to_ascii_lowercase().contains("authorization:"),
            "the service-selected upload URL must never receive the bot token"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_reply_whose_every_upload_fails_posts_its_text_and_shares_nothing() {
    let api = spawn_http_mock(|path, _body| match path {
        "/api/files.getUploadURLExternal" => json!({"ok": false, "error": "internal_error"}),
        "/api/chat.postMessage" => {
            json!({"ok": true, "channel": "d0123abc", "ts": "1712345678.000101"})
        }
        other => panic!("nothing is shared after every upload failed: {other}"),
    });
    let error = slack(&api.base)
        .driver()
        .reply(
            &ReplyTarget::Slack {
                channel: "d0123abc".to_owned(),
                thread_ts: None,
            },
            OutboundReply::with_images("two kittens", generated_images(2)),
        )
        .await
        .expect_err("no upload succeeded");
    assert!(
        matches!(&error, TransportError::AttachmentsMissing { failed } if *failed == [0, 1]),
        "{error:?}"
    );
    let calls = api.calls();
    assert_eq!(calls.len(), 3, "each upload once, then the text once");
    let post: Value = serde_json::from_str(&calls[2].1).unwrap();
    assert_eq!(
        post["text"],
        "two kittens\n\nNot attached: asset-1.png, asset-2.png"
    );
}

#[tokio::test]
async fn a_refused_slack_upload_logs_slacks_code_and_not_text_slack_echoed() {
    let (capture, _guard) = capture_spans();
    let echoed = "invalid_arguments: 'meet me at noon' for xoxb-test-token";
    let calls = Arc::new(AtomicUsize::new(0));
    let api = spawn_http_mock(move |path, _body| match path {
        "/api/files.getUploadURLExternal" => {
            let error = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                echoed
            } else {
                "internal_error"
            };
            json!({"ok": false, "error": error})
        }
        "/api/chat.postMessage" => {
            json!({"ok": true, "channel": "d0123abc", "ts": "1712345678.000101"})
        }
        other => panic!("nothing is shared after every upload failed: {other}"),
    });
    slack(&api.base)
        .driver()
        .reply(
            &ReplyTarget::Slack {
                channel: "d0123abc".to_owned(),
                thread_ts: None,
            },
            OutboundReply::with_images("two kittens", generated_images(2)),
        )
        .await
        .expect_err("no upload succeeded");
    let logged = |index: &str| {
        let failed = capture.events_where(
            "dekopon_gatewayd",
            &[
                ("event", "gateway_reply_attachment_failed"),
                ("error.type", "service"),
                ("attachment.index", index),
            ],
        );
        assert_eq!(failed.len(), 1, "{}", capture.events_text());
        failed[0].field("error").map(str::to_owned)
    };
    assert_eq!(
        logged("0"),
        Some(format!(
            "chat service returned an error: [{} bytes of remote text]",
            echoed.len()
        ))
    );
    assert_eq!(
        logged("1").as_deref(),
        Some("chat service returned an error: internal_error")
    );
    let log = capture.text();
    for echo in ["meet me at noon", "xoxb-test-token", "invalid_arguments"] {
        assert!(!log.contains(echo), "{echo} in {log}");
    }
}

#[tokio::test]
async fn a_dropped_slack_upload_logs_its_cause_and_not_the_signed_address() {
    let (capture, _guard) = capture_spans();
    let base = Arc::new(std::sync::OnceLock::new());
    let upload_base = Arc::clone(&base);
    let endpoint = serve_http(move |path, _, _| {
        if path != "/api/files.getUploadURLExternal" {
            return Vec::new();
        }
        let upload_url = format!(
            "{}/upload/v1/signed-secret",
            upload_base.get().expect("the endpoint is bound")
        );
        let body = json!({"ok": true, "upload_url": upload_url, "file_id": "F0123"});
        format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{body}").into_bytes()
    });
    base.set(endpoint.clone()).expect("bound once");
    slack(&endpoint)
        .driver()
        .reply(
            &ReplyTarget::Slack {
                channel: "d0123abc".to_owned(),
                thread_ts: None,
            },
            OutboundReply::with_images("a kitten", generated_images(1)),
        )
        .await
        .expect_err("the upload connection was dropped");
    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[("event", "gateway_reply_attachment_failed")],
    );
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("error.type"), Some("request"));
    assert_eq!(
        failed[0].field("error"),
        Some(
            "chat service request failed: error sending request: client error (SendRequest): connection closed before message completed"
        )
    );
    let log = capture.events_text();
    assert!(!log.contains("signed-secret"), "{log}");
    assert!(!log.contains(&endpoint), "{log}");
}

#[test]
fn slack_generated_upload_urls_are_origin_bounded() {
    use crate::transport::slack::is_slack_upload_url;

    assert!(is_slack_upload_url(
        "https://files.slack.com/upload/v1/abc",
        config::SLACK_ENDPOINT
    ));
    assert!(!is_slack_upload_url(
        "https://files.slack.com.evil.test/upload/v1/abc",
        config::SLACK_ENDPOINT
    ));
    assert!(!is_slack_upload_url(
        "https://files.slack.com@evil.test/upload/v1/abc",
        config::SLACK_ENDPOINT
    ));
    assert!(is_slack_upload_url(
        "http://127.0.0.1:9000/upload",
        "http://127.0.0.1:9000"
    ));
    assert!(!is_slack_upload_url(
        "http://127.0.0.1:9001/upload",
        "http://127.0.0.1:9000"
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_uploads_are_routed_and_described_for_numbering() {
    let upload = |ts: &str, text: &str, file: Value| {
        let mut event = direct_message("u9xyz", ts, text);
        event["subtype"] = json!("file_share");
        event["files"] = json!([file]);
        events_envelope(ts, event)
    };
    let socket = spawn_socket_mock(vec![
        upload(
            "1700000000.000001",
            "Can you see my attached screenshot?",
            json!({"id": "F0123", "name": "image.png", "mimetype": "image/png", "size": 2048,
                "url_private_download": "https://files.slack.com/f/F0123/image.png"}),
        ),
        upload(
            "1700000000.000002",
            "",
            json!({"id": "F0124", "name": "one.png", "mimetype": "image/png", "size": 10,
                "url_private_download": "https://files.slack.com/f/F0124/one.png"}),
        ),
        upload(
            "1700000000.000003",
            "have a look",
            json!({"file_access": "check_file_info"}),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base);
    transport.connect().await.expect("slack transport connects");

    let described = next_message(&mut transport).await;
    assert_eq!(described.text, "Can you see my attached screenshot?");
    assert_eq!(
        described.assets,
        vec![PendingAsset {
            name: "image.png".to_owned(),
            mime: "image/png".to_owned(),
            size: Some(2048),
            source: Some(AssetSourceRef::Slack {
                file_id: "F0123".to_owned(),
                url: "https://files.slack.com/f/F0123/image.png".to_owned(),
            }),
        }]
    );
    let uncommented = next_message(&mut transport).await;
    assert!(
        uncommented.text.is_empty(),
        "an upload with no comment is still a request"
    );
    assert_eq!(uncommented.assets.len(), 1);
    let unseen = next_message(&mut transport).await;
    assert_eq!(unseen.text, "have a look");
    assert_eq!(unseen.assets.len(), 1);
    assert!(
        unseen.assets[0].source.is_none(),
        "a file the app cannot see has no source"
    );
}
