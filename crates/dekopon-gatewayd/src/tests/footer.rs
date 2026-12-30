use super::*;
use dekopon_broker_protocol::ChatTransportKind;

pub(super) fn three_scripts() -> AssistantTurn {
    let mut batch = script_call("printf one; printf two");
    for id in ["second", "third"] {
        batch
            .tool_calls
            .extend(tool_call(id, "bash", json!({"command": "printf done"})).tool_calls);
    }
    batch
}

const REPLIES: [(&str, &str); 2] = [
    ("First answer.", "portable"),
    ("Second answer.", "portable · 3 steps"),
];

async fn exchange(driver: Arc<dyn ChatDriver>, target: ReplyTarget) {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        answer("First answer."),
        three_scripts(),
        answer("Second answer."),
    ]);
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = persistent_route(model_config(), window());
    for (index, text) in ["first question", "second question"]
        .into_iter()
        .enumerate()
    {
        let mut incoming = message(text);
        incoming.message_id = MessageId::Native(format!("footer-{index}"));
        incoming.reply = target.clone();
        run_session(
            Arc::clone(&runner),
            route.clone(),
            incoming,
            Arc::clone(&driver),
        )
        .await;
    }
    assert_eq!(models.requests(), 3);
    let prompt = models.prompt(1);
    assert_eq!(
        prompt
            .iter()
            .filter(|(role, _)| role == "assistant")
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        ["First answer."]
    );
    assert!(prompt.iter().all(|(_, text)| !text.contains(" · ")));
}

fn assert_footer(line: &str, prefix: &str) {
    let seconds = line
        .strip_prefix(&format!("{prefix} · "))
        .unwrap()
        .strip_suffix(" s")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert_eq!(line, format!("{prefix} · {seconds} s"));
}

fn assert_slack_footer_block(block: &Value, line: &str) {
    let id = block["block_id"]
        .as_str()
        .and_then(|id| id.strip_prefix("dekopon-footer:"))
        .expect("marked footer block");
    let groups = id.split('-').map(str::len).collect::<Vec<_>>();
    assert_eq!(groups, [8, 4, 4, 4, 12], "{id}");
    assert!(id.chars().all(|c| c == '-' || c.is_ascii_hexdigit()));
    assert_eq!(&id[14..15], "4", "version 4: {id}");
    assert!("89ab".contains(&id[19..20]), "RFC 4122 variant: {id}");
    let mut unmarked = block.clone();
    unmarked.as_object_mut().unwrap().remove("block_id");
    assert_eq!(
        unmarked,
        json!({"type":"context","elements":[{"type":"plain_text","text":format!("\u{203a} {line}")}]})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_posts_the_exact_footer_and_the_next_prompt_has_none() {
    let http = spawn_http_mock(slack_handler(Vec::new()));
    exchange(
        slack(&http.base).driver(),
        ReplyTarget::Slack {
            channel: "d0123abc".into(),
            thread_ts: None,
        },
    )
    .await;
    let posts = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path == "/api/chat.postMessage")
        .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 2);
    for (post, (answer, prefix)) in posts.iter().zip(REPLIES) {
        assert_eq!(post["text"], answer);
        assert_eq!(post["blocks"][0]["text"], answer);
        assert_eq!(post["blocks"].as_array().unwrap().len(), 2);
        let line = post["blocks"][1]["elements"][0]["text"]
            .as_str()
            .unwrap()
            .strip_prefix("\u{203a} ")
            .unwrap();
        assert_footer(line, prefix);
        assert_slack_footer_block(&post["blocks"][1], line);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn telegram_posts_the_exact_italic_footer_and_the_next_prompt_has_none() {
    let http =
        spawn_http_mock(|_, _| json!({"ok":true,"result":{"message_id":12,"chat":{"id":42}}}));
    exchange(
        telegram(&http.base).driver(),
        ReplyTarget::Telegram {
            chat_id: 42,
            reply_to: None,
            message_thread_id: None,
        },
    )
    .await;
    let posts = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path.contains("sendMessage"))
        .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 2);
    for (post, (answer, prefix)) in posts.iter().zip(REPLIES) {
        let content = post["text"].as_str().unwrap();
        let (body, line) = content.rsplit_once("\n\n").unwrap();
        assert_eq!(body, answer);
        assert_footer(line, prefix);
        assert_eq!(content, format!("{answer}\n\n{line}"));
        assert_eq!(
            post["entities"],
            json!([{"type":"italic", "offset":answer.encode_utf16().count()+2,"length":line.encode_utf16().count()}])
        );
        assert!(post.get("parse_mode").is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn whatsapp_posts_the_exact_italic_footer_and_the_next_prompt_has_none() {
    let http = spawn_http_mock(
        |_, _| json!({"messaging_product":"whatsapp","messages":[{"id":"wamid.reply"}]}),
    );
    let transport = whatsapp_transport(
        "wa",
        "127.0.0.1:0".parse().unwrap(),
        &http.base,
        "app-fixture",
    );
    exchange(
        transport.driver(),
        ReplyTarget::WhatsApp {
            recipient: "16034700182".into(),
        },
    )
    .await;
    let posts = http
        .calls()
        .into_iter()
        .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 2);
    for (post, (answer, prefix)) in posts.iter().zip(REPLIES) {
        let content = post["text"]["body"].as_str().unwrap();
        let (body, line) = content.rsplit_once("\n\n_").unwrap();
        let line = line.strip_suffix('_').unwrap();
        assert_eq!(body, answer);
        assert_footer(line, prefix);
        assert_eq!(content, format!("{answer}\n\n_{line}_"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn github_and_check_webhook_answers_carry_no_footer() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Webhook answer."), answer("Check answer.")]);
    let runner = runner(broker, models, 4);
    let driver = Arc::new(RecordingDriver::default());
    for target in [ReplyTarget::GithubTrace, ReplyTarget::Check] {
        let mut incoming = message("answer");
        incoming.reply = target;
        run_session(
            Arc::clone(&runner),
            route(model_config()),
            incoming,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.replies(), ["Webhook answer.", "Check answer."]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_chat_answer_carries_no_footer() {
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::results([Err(InferenceError::Protocol(
        dekopon_model::error::ProtocolFailure::NoChoices,
    ))]);
    let mut incoming = message("answer");
    incoming.reply = ReplyTarget::Slack {
        channel: "d0123abc".into(),
        thread_ts: None,
    };
    run_session(
        runner(broker, models, 4),
        route(model_config()),
        incoming,
        slack(&http.base).driver(),
    )
    .await;
    let posts = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path == "/api/chat.postMessage")
        .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 1);
    assert_eq!(
        posts[0]["blocks"],
        json!([{"type":"markdown", "text":FAILURE_REPLY}])
    );
    assert_eq!(posts[0]["text"], FAILURE_REPLY);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_slack_image_answer_is_one_file_share_ending_with_its_footer() {
    let base = Arc::new(Mutex::new(String::new()));
    let response_base = Arc::clone(&base);
    let http = spawn_http_mock(move |path, _| match path {
        "/api/files.getUploadURLExternal" => json!({
            "ok":true,"upload_url":format!("{}/upload", response_base.lock()),"file_id":"f-generated"
        }),
        "/upload" => json!({"uploaded":true}),
        "/api/files.completeUploadExternal" => json!({"ok":true,"files":[{"id":"f-generated"}]}),
        "/api/files.info?file=f-generated" => {
            json!({"ok":true,"file":{"shares":{"private":{"d0123abc":[{"thread_ts":"1712345678.000100","ts":"1712345678.000101"}]}}}})
        }
        _ => json!({"ok":true,"channel":"d0123abc","ts":"1712345678.000101"}),
    });
    *base.lock() = http.base.clone();
    let delivery = crate::progress::Delivery::send(
        slack(&http.base).driver().as_ref(),
        &ReplyTarget::Slack {
            channel: "d0123abc".into(),
            thread_ts: Some("1712345678.000100".into()),
        },
        OutboundReply::with_images("Here is your kitty.", generated_images(1)).with_footer(Some(
            crate::progress::Footer::new(&["model-a".into()], 1, Duration::from_secs(7)),
        )),
    )
    .await;
    assert!(delivery.accepted());
    assert_eq!(delivery.reply_id.as_deref(), Some("1712345678.000101"));
    let calls = http.calls();
    assert_eq!(
        calls.len(),
        4,
        "one upload, one file share and the lookup of its ts, with no separate answer post"
    );
    assert_eq!(calls[3].0, "/api/files.info?file=f-generated");
    assert_eq!(
        calls
            .iter()
            .filter(|(path, _)| path == "/api/files.completeUploadExternal")
            .count(),
        1
    );
    assert_eq!(calls[2].0, "/api/files.completeUploadExternal");
    let mut posted: Value = serde_json::from_str(&calls[2].1).unwrap();
    let blocks: Value =
        serde_json::from_str(posted["blocks"].as_str().expect("blocks string")).unwrap();
    assert_eq!(blocks.as_array().unwrap().len(), 2);
    assert_eq!(
        blocks[0],
        json!({"type":"markdown","text":"Here is your kitty."})
    );
    assert_slack_footer_block(&blocks[1], "model-a · 1 step · 7 s");
    posted.as_object_mut().unwrap().remove("blocks");
    assert_eq!(
        posted,
        json!({
            "files": [{"id": "f-generated", "title": "asset-1.png"}],
            "channel_id": "d0123abc",
            "thread_ts": "1712345678.000100",
        }),
        "the documented upload fields only: no text and no initial_comment"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_telegram_image_answer_is_one_captioned_message_ending_with_its_footer() {
    let http = spawn_http_mock(|_, _| {
        json!({"ok":true,"result":{
            "message_id":12,"chat":{"id":-1001},"message_thread_id":77,"is_topic_message":true,
            "photo":[{"file_id":"photo"}]
        }})
    });
    telegram(&http.base)
        .driver()
        .reply(
            &ReplyTarget::Telegram {
                chat_id: -1001,
                reply_to: Some(3),
                message_thread_id: Some(77),
            },
            OutboundReply::with_images("Here is your kitty. 🐈", generated_images(1)).with_footer(
                Some(crate::progress::Footer::new(
                    &["model-a".into()],
                    1,
                    Duration::from_secs(7),
                )),
            ),
        )
        .await
        .unwrap();
    let calls = http.calls();
    assert_eq!(
        calls.len(),
        1,
        "the photo, answer and footer arrive together"
    );
    assert!(calls[0].0.ends_with("/sendPhoto"));
    let multipart = &calls[0].1;
    assert!(
        multipart.contains(
            "name=\"caption\"\r\n\r\nHere is your kitty. 🐈\n\nmodel-a · 1 step · 7 s\r\n"
        )
    );
    assert!(multipart.contains(&format!("name=\"caption_entities\"\r\n\r\n{}\r\n", json!([
        {"type":"italic","offset":"Here is your kitty. 🐈\n\n".encode_utf16().count(),"length":"model-a · 1 step · 7 s".encode_utf16().count()}
    ]))));
    assert!(multipart.contains("name=\"reply_parameters\"\r\n\r\n{\"message_id\":3}\r\n"));
    assert!(multipart.contains("name=\"message_thread_id\"\r\n\r\n77\r\n"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_short_whatsapp_image_answer_is_one_captioned_message_ending_with_its_footer() {
    let http = spawn_http_mock(|path, _| match path {
        "/v23.0/456/media" => json!({"id":"987"}),
        "/v23.0/456/messages" => {
            json!({"messaging_product":"whatsapp","messages":[{"id":"wamid.reply"}]})
        }
        other => panic!("unexpected WhatsApp image call: {other}"),
    });
    let transport = whatsapp_transport(
        "wa",
        "127.0.0.1:0".parse().unwrap(),
        &http.base,
        "app-fixture",
    );
    transport
        .driver()
        .reply(
            &ReplyTarget::WhatsApp {
                recipient: "16034700182".into(),
            },
            OutboundReply::with_images("Here is your kitty.", generated_images(1)).with_footer(
                Some(crate::progress::Footer::new(
                    &["model-a".into()],
                    1,
                    Duration::from_secs(7),
                )),
            ),
        )
        .await
        .unwrap();
    let calls = http.calls();
    assert_eq!(
        calls.len(),
        2,
        "one media upload and one captioned image send"
    );
    assert_eq!(calls[1].0, "/v23.0/456/messages");
    let posted: Value = serde_json::from_str(&calls[1].1).unwrap();
    assert_eq!(posted["type"], "image");
    assert_eq!(
        posted["image"],
        json!({"id":"987","caption":"Here is your kitty.\n\n_model-a · 1 step · 7 s_"})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_telegram_footer_that_outgrows_the_caption_leaves_the_answer_on_the_image() {
    let http = spawn_http_mock(|_, _| {
        json!({"ok":true,"result":{
            "message_id":12,"chat":{"id":42},"photo":[{"file_id":"photo"}]
        }})
    });
    let text = "🐈".repeat(510);
    telegram(&http.base)
        .driver()
        .reply(
            &ReplyTarget::Telegram {
                chat_id: 42,
                reply_to: Some(3),
                message_thread_id: None,
            },
            OutboundReply::with_images(&text, generated_images(1)).with_footer(Some(
                crate::progress::Footer::new(&["model-a".into()], 1, Duration::from_secs(7)),
            )),
        )
        .await
        .unwrap();
    let calls = http.calls();
    assert_eq!(calls.len(), 2);
    assert!(calls[0].0.ends_with("/sendPhoto"));
    assert!(
        calls[0]
            .1
            .contains(&format!("name=\"caption\"\r\n\r\n{text}\r\n"))
    );
    assert!(!calls[0].1.contains("caption_entities"));
    assert!(calls[1].0.ends_with("/sendMessage"));
    let footer: Value = serde_json::from_str(&calls[1].1).unwrap();
    assert_eq!(footer["text"], "model-a · 1 step · 7 s");
    assert_eq!(
        footer["entities"],
        json!([{"type":"italic","offset":0,"length":22}])
    );
}

const PRIVATE_FOOTER: &str = "private-footer";

fn refuse_after_first_message() -> HttpMock {
    let messages = AtomicUsize::new(0);
    spawn_http_mock(move |path, body| {
        if path.ends_with("/media") {
            return json!({"id":"987"});
        }
        let refused = messages.fetch_add(1, Ordering::SeqCst) > 0;
        if path.ends_with("/messages") {
            if refused {
                return json!({"error":{"code":130429,"retry_after":0,"message":format!("private-body {body}")}});
            }
            return json!({"messaging_product":"whatsapp","messages":[{"id":"wamid.reply"}]});
        }
        if refused {
            return json!({"ok":false,"error_code":429,"parameters":{"retry_after":0},
                "description":format!("private-body {body}")});
        }
        json!({"ok":true,"result":{"message_id":12,"chat":{"id":42},"photo":[{"file_id":"photo"}]}})
    })
}

fn footer_chat(kind: ChatTransportKind, base: &str) -> (Arc<dyn ChatDriver>, ReplyTarget) {
    match kind {
        ChatTransportKind::Telegram => (
            telegram(base).driver(),
            ReplyTarget::Telegram {
                chat_id: 42,
                reply_to: None,
                message_thread_id: None,
            },
        ),
        ChatTransportKind::Whatsapp => (
            whatsapp_transport("wa", "127.0.0.1:0".parse().unwrap(), base, "app-fixture").driver(),
            ReplyTarget::WhatsApp {
                recipient: "15555550123".into(),
            },
        ),
        ChatTransportKind::Slack
        | ChatTransportKind::Fauxlack
        | ChatTransportKind::Discord
        | ChatTransportKind::Github
        | ChatTransportKind::Local => panic!("unexpected footer transport {kind:?}"),
    }
}

async fn deliver_with_failed_footer(
    kind: ChatTransportKind,
    answer: OutboundReply,
    http: HttpMock,
) -> dekopon_test_support::Record {
    use crate::progress::{Footer, ProgressInputs, ProgressPolicy, Terminal, Visibility};

    let (driver, reply) = footer_chat(kind, &http.base);
    let (capture, _guard) = capture_spans();
    let (mut policy, _sink) = ProgressPolicy::start(ProgressInputs {
        turn: Arc::default(),
        driver,
        target: None,
        reply,
        transport: "chat".into(),
        detail: ProgressDetail::Plain,
        settings: LivenessSettings::default(),
        cancellation: crate::session::SessionCancellation::new(),
        max_duration: None,
        visibility: Visibility::Normal,
        sign: None,
    });
    let text = answer.text.clone();
    let captioned = !answer.images.is_empty();
    let answer = answer.with_footer(Some(Footer::Custom(PRIVATE_FOOTER.into())));
    let delivery = policy.terminal(Terminal::Answered(answer)).await;
    assert!(delivery.accepted());
    let calls = http.calls();
    let whatsapp = kind == ChatTransportKind::Whatsapp;
    assert_eq!(calls.len(), 2 + usize::from(whatsapp && captioned));
    let first = &calls[calls.len() - 2].1;
    assert!(first.contains(&text));
    assert!(!first.contains(PRIVATE_FOOTER));
    assert_eq!(first.contains("caption"), captioned);
    let last: Value = serde_json::from_str(&calls.last().unwrap().1).unwrap();
    if whatsapp {
        assert_eq!(last["text"]["body"], "_private-footer_");
    } else {
        assert_eq!(last["text"], PRIVATE_FOOTER);
        assert_eq!(
            last["entities"],
            json!([{"type":"italic","offset":0,"length":PRIVATE_FOOTER.len()}])
        );
    }
    footer_failure_event(&capture)
}

fn footer_failure_event(
    capture: &dekopon_test_support::CaptureLayer,
) -> dekopon_test_support::Record {
    use dekopon_test_support::Record;

    let mut events =
        capture.events_where("dekopon_gatewayd", &[("message", "gateway.footer.failed")]);
    assert_eq!(events.len(), 1);
    assert!(!capture.records().iter().any(|record| matches!(
        record,
        Record::Event {
            level: "WARN" | "ERROR",
            ..
        }
    )));
    let log = capture.events_text();
    assert!(!log.contains(TELEGRAM_BOT_TOKEN));
    let (_, telegram_suffix) = TELEGRAM_BOT_TOKEN.split_once(':').unwrap();
    assert!(!log.contains(telegram_suffix));
    assert!(!log.contains(WHATSAPP_ACCESS_TOKEN));
    for forbidden in [
        "private-answer",
        PRIVATE_FOOTER,
        "private-body",
        "http://",
        "rate.limit.wait",
        "gateway.reply.failed",
        "gateway.reply.refused",
        "gateway.whatsapp.reply.partial",
        "gateway.whatsapp.media.refused",
    ] {
        assert!(!log.contains(forbidden), "logged {forbidden}");
    }
    events.pop().unwrap()
}

#[tokio::test]
async fn refusing_a_separate_footer_keeps_the_text_and_caption_delivered() {
    for (kind, code) in [
        (ChatTransportKind::Telegram, "429"),
        (ChatTransportKind::Whatsapp, "130429"),
    ] {
        for answer in [
            OutboundReply::text("private-answer".repeat(292)),
            OutboundReply::with_images("private-answer".repeat(73), generated_images(1)),
        ] {
            let event =
                deliver_with_failed_footer(kind, answer, refuse_after_first_message()).await;
            assert_eq!(event.field("error.type"), Some("service"));
            assert_eq!(event.field("service_code"), Some(code));
            assert_eq!(event.field("http.response.status_code"), Some("200"));
        }
    }
}

#[tokio::test]
async fn an_unreadable_whatsapp_footer_acceptance_keeps_the_answer_delivered() {
    let http = spawn_http_mock(|_, body| {
        if body.contains(PRIVATE_FOOTER) {
            json!({"messaging_product":"whatsapp","messages":[{"detail":"private-body"}]})
        } else {
            json!({"messaging_product":"whatsapp","messages":[{"id":"wamid.reply"}]})
        }
    });
    let answer = OutboundReply::text("private-answer".repeat(292));
    let event = deliver_with_failed_footer(ChatTransportKind::Whatsapp, answer, http).await;
    assert_eq!(event.field("error.type"), Some("response"));
}

#[tokio::test]
async fn losing_the_footer_response_after_multiple_chunks_keeps_the_answer_delivered() {
    for kind in [ChatTransportKind::Telegram, ChatTransportKind::Whatsapp] {
        let calls = Arc::new(AtomicUsize::new(0));
        let requests = Arc::clone(&calls);
        let base = serve_http(move |path, _, _| {
            if requests.fetch_add(1, Ordering::SeqCst) >= 2 {
                return Vec::new();
            }
            let body = if path.ends_with("/messages") {
                json!({"messaging_product":"whatsapp","messages":[{"id":"wamid.reply"}]})
            } else {
                json!({"ok":true,"result":{"message_id":12,"chat":{"id":42}}})
            };
            format!("HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{body}").into_bytes()
        });
        let (driver, target) = footer_chat(kind, &base);
        let (capture, _guard) = capture_spans();
        let reply = OutboundReply::text("x".repeat(8192))
            .with_footer(Some(crate::progress::Footer::Custom(PRIVATE_FOOTER.into())));
        driver.reply(&target, reply).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        let event = footer_failure_event(&capture);
        assert_eq!(event.field("error.type"), Some("request"));
    }
}

#[tokio::test]
async fn refusing_answer_text_with_an_inline_or_pending_footer_still_fails_delivery() {
    for kind in [ChatTransportKind::Telegram, ChatTransportKind::Whatsapp] {
        for tail in [PRIVATE_FOOTER.to_owned(), "x".repeat(4096)] {
            let http = refuse_after_first_message();
            let (driver, target) = footer_chat(kind, &http.base);
            let text = format!("{}{tail}", "é".repeat(4096));
            let answer = OutboundReply::text(text)
                .with_footer(Some(crate::progress::Footer::Custom(PRIVATE_FOOTER.into())));
            let mut receipt = crate::transport::receipt::Receipt::of(&answer);
            let error = driver
                .send(&target, answer, &mut receipt)
                .await
                .unwrap_err();
            assert!(matches!(error, TransportError::ReplyRefused { .. }));
            assert_eq!(receipt.confirmed(), 8192);
            assert!(receipt.files().is_empty());
            let calls = http.calls();
            assert_eq!(calls.len(), 3);
            assert_eq!(calls[1], calls[2]);
            let sent: Value = serde_json::from_str(&calls[1].1).unwrap();
            let (body, suffix) = if kind == ChatTransportKind::Whatsapp {
                (&sent["text"]["body"], "_private-footer_")
            } else {
                (&sent["text"], PRIVATE_FOOTER)
            };
            if tail.len() == 4096 {
                assert_eq!(body, &tail);
            } else {
                assert_eq!(body, &format!("{tail}\n\n{suffix}"));
            }
        }
    }
}

fn footer_store(directory: &Path) -> Arc<crate::store::DurableStore> {
    crate::store::DurableStore::acquire(&crate::store::DurableSettings {
        path: directory.join("settings.sqlite"),
        sync: crate::store::SyncMode::Normal,
    })
    .unwrap()
    .store
}

#[tokio::test(flavor = "multi_thread")]
async fn steering_a_pending_call_does_not_count_as_a_failed_model_attempt() {
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let directory = temporary();
    let store = footer_store(directory.path());
    let patch = json!({"set":{"footer":["retries","failedAttempts","cache","tokens","steps"]}});
    store
        .patch_settings(
            &"alice".parse().unwrap(),
            &"reviewer".parse().unwrap(),
            serde_json::from_value(patch).unwrap(),
        )
        .unwrap();
    let (broker, _requests) = stub_broker(directory.path(), principal_listings(&["alice"])).await;
    let mut reply = answer("final");
    reply.usage = Some(dekopon_model_token_governor::ModelUsage {
        total_tokens: Some(45),
        cached_input_tokens: Some(20),
        ..Default::default()
    });
    let models = InterruptibleModel::new([reply]);
    let mut runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    Arc::get_mut(&mut runner).unwrap().durable = Some(store);
    let route = route(model_config());
    let driver = slack(&http.base).driver();
    let running = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        wakes::slack_message("first"),
        Arc::clone(&driver),
    ));
    models.wait_until_entered().await;
    let mut follow_up = wakes::slack_message("second");
    follow_up.message_id = MessageId::Native("second".into());
    run_session(runner, route, follow_up, driver).await;
    running.await.unwrap();
    assert_eq!(models.interrupted.load(Ordering::SeqCst), 1);
    assert_eq!(models.requests(), 2);
    let posts = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path == "/api/chat.postMessage")
        .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0]["text"], "final");
    assert_eq!(
        posts[0]["blocks"][1]["elements"][0]["text"],
        "› retries 0 · failed 0 · ? · ? tokens"
    );
}

async fn serve_footer_turns(
    listener: tokio::net::TcpListener,
    kind: ChatTransportKind,
    capture: &dekopon_test_support::CaptureLayer,
) {
    use tokio::{io::AsyncWriteExt as _, time::advance};
    let mut requests = Vec::new();
    for (status, delay, text) in [
        (200, 180, "first"),
        (503, 0, ""),
        (200, 8, "answer"),
        (200, 0, "reset"),
    ] {
        let (mut stream, _) = listener.accept().await.unwrap();
        let (path, _, body) = read_http_request_parts(&mut stream).await.unwrap();
        assert_eq!(path, "/v1/chat/completions");
        requests.push(body);
        advance(Duration::from_secs(delay)).await;
        let body = json!({"choices":[{"message":answer(text),"finish_reason":"stop"}],
                    "usage":{"prompt_tokens":40,"completion_tokens":5,"total_tokens":45,"prompt_tokens_details":{"cached_tokens":0}}});
        let body = if status == 503 {
            capture.clear();
            "{}".to_owned()
        } else {
            body.to_string()
        };
        let response = format!(
            "HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        if status == 503 {
            // The retry notification precedes the model thread taking its wait timestamp.
            loop {
                let waits =
                    capture.events_where("dekopon_model", &[("message", "model.retry.wait")]);
                if let Some(wait) = waits.first() {
                    assert_eq!(wait.field("delay_ms"), Some("2000"));
                    advance(Duration::from_millis(2001)).await;
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
    }
    assert_eq!(requests[1], requests[2]);
    assert_eq!(
        serde_json::from_str::<Value>(&requests[1]).unwrap()["reasoning_effort"],
        "minimal"
    );
    assert!(requests[1].contains("queued"));
    assert_eq!(
        requests[1].contains("Slack DM only"),
        kind == ChatTransportKind::Slack
    );
}

#[tokio::test(start_paused = true)]
async fn slack_and_discord_show_admission_wait_work_and_the_retried_model_request() {
    use tokio::time::advance;

    for (kind, target, http) in [
        (
            ChatTransportKind::Slack,
            ReplyTarget::Slack {
                channel: "d0123abc".into(),
                thread_ts: None,
            },
            spawn_http_mock(slack_handler(Vec::new())),
        ),
        (
            ChatTransportKind::Discord,
            ReplyTarget::Discord {
                channel_id: DISCORD_CHANNEL.into(),
                reply_to: None,
            },
            spawn_http_mock(discord_handler(String::new())),
        ),
    ] {
        let driver = if kind == ChatTransportKind::Slack {
            slack(&http.base).driver()
        } else {
            discord(&http.base).driver()
        };
        let directory = temporary();
        let owner = "alice".parse().unwrap();
        let agent = "reviewer".parse().unwrap();
        let patch = json!({"set":{"footer":["queueWait","workTime","retries","failedAttempts","retryWait","cache","tokens","effort"],"promptInstructions":"Slack DM only"}});
        footer_store(directory.path())
            .patch_settings(&owner, &agent, serde_json::from_value(patch).unwrap())
            .unwrap();
        let store = footer_store(directory.path());
        let (broker, _requests) = stub_broker(
            directory.path(),
            principal_listings(&["bob", "alice", "alice"]),
        )
        .await;
        let mut runner = runner_with(
            broker,
            Arc::new(crate::session::ConfiguredModels::default()),
            4,
        );
        Arc::get_mut(&mut runner).unwrap().durable = Some(Arc::clone(&store));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model = serde_json::from_value(json!({
            "kind": "openaiCompatible", "name": "local", "model": "fixture",
            "endpoint": format!("http://{}/v1", listener.local_addr().unwrap()),
            "stream": false, "timeoutMs": 300_000, "effort": "minimal"
        }))
        .unwrap();
        let mut route = route(model);
        route.private_prompt_overrides = true;
        route.steering = crate::config::Steering::Queue;
        let incoming = |name: &str| {
            let mut inbound = message(name);
            inbound.transport_kind = kind;
            inbound.reply = target.clone();
            inbound.message_id = MessageId::Native(name.to_owned());
            inbound.received_at -= Duration::from_secs(30);
            inbound
        };
        let mut first = incoming("first");
        first.subject =
            dekopon_core::AttestedSubject::one("drn:tel:number::16035550101".parse().unwrap())
                .unwrap();
        let running = run_session(
            Arc::clone(&runner),
            route.clone(),
            first,
            Arc::clone(&driver),
        );
        advance(Duration::from_secs(60)).await;
        run_session(
            Arc::clone(&runner),
            route.clone(),
            incoming("queued"),
            Arc::clone(&driver),
        )
        .await;
        let sessions = async {
            running.await;
            store
                .patch_settings(
                    &owner,
                    &agent,
                    serde_json::from_value(json!({"reset":["footer"]})).unwrap(),
                )
                .unwrap();
            run_session(runner, route, incoming("reset"), driver).await;
        };
        let (capture, _guard) = capture_spans();
        let provider = serve_footer_turns(listener, kind, &capture);
        let mut exchange = std::pin::pin!(async { tokio::join!(sessions, provider) });
        let start = Instant::now();
        while futures_util::poll!(&mut exchange).is_pending() {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "{kind:?} footer exchange stalled, retry waits {:?}, chat requests {:?}",
                capture.events_where("dekopon_model", &[("message", "model.retry.wait")]),
                http.calls()
            );
            tokio::task::yield_now().await;
        }
        let posts = http
            .calls()
            .into_iter()
            .filter(|(path, _)| path.ends_with("/messages") || path.ends_with("/chat.postMessage"))
            .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(posts.len(), 3, "{posts:?}");
        let line = "queue 180 s · 10 s · retries 1 · failed 1 · retry wait 2 s · ? (retry ☃️) · ? tokens · effort minimal";
        if kind == ChatTransportKind::Slack {
            assert_eq!(
                posts[1]["blocks"][1]["elements"][0]["text"],
                format!("› {line}")
            );
            assert!(
                posts[1]["blocks"][1]["block_id"]
                    .as_str()
                    .unwrap()
                    .starts_with("dekopon-footer:v2:")
            );
            assert_slack_footer_block(&posts[2]["blocks"][1], "fixture · 0 s");
        } else {
            assert_eq!(
                posts[1]["content"],
                format!("answer\n\n-# \u{2063}{line}\u{2063}")
            );
            assert_eq!(posts[2]["content"], "reset\n\n-# fixture · 0 s");
        }
    }
}
