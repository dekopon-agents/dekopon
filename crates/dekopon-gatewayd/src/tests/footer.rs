use super::*;
use dekopon_broker_protocol::ChatTransportKind;

async fn exchange(driver: Arc<dyn ChatDriver>, target: ReplyTarget) {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("First answer."), answer("Second answer.")]);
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

fn assert_footer(line: &str) {
    let seconds = line
        .strip_prefix("portable · 1 step · ")
        .unwrap()
        .strip_suffix(" s")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert_eq!(line, format!("portable · 1 step · {seconds} s"));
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
    for (post, answer) in posts.iter().zip(["First answer.", "Second answer."]) {
        assert_eq!(post["text"], answer);
        assert_eq!(post["blocks"][0]["text"], answer);
        assert_eq!(post["blocks"].as_array().unwrap().len(), 2);
        let line = post["blocks"][1]["elements"][0]["text"]
            .as_str()
            .unwrap()
            .strip_prefix("\u{203a} ")
            .unwrap();
        assert_footer(line);
        assert_slack_footer_block(&post["blocks"][1], line);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn discord_posts_the_exact_footer_and_the_next_prompt_has_none() {
    let http = spawn_http_mock(discord_handler(String::new()));
    exchange(
        discord(&http.base).driver(),
        ReplyTarget::Discord {
            channel_id: DISCORD_CHANNEL.into(),
            reply_to: None,
        },
    )
    .await;
    let posts = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path.ends_with("/messages"))
        .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 2);
    for (post, answer) in posts.iter().zip(["First answer.", "Second answer."]) {
        let content = post["content"].as_str().unwrap();
        let (body, line) = content.rsplit_once("\n\n-# ").unwrap();
        assert_eq!(body, answer);
        assert_footer(line);
        assert_eq!(content, format!("{answer}\n\n-# {line}"));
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
    for (post, answer) in posts.iter().zip(["First answer.", "Second answer."]) {
        let content = post["text"].as_str().unwrap();
        let (body, line) = content.rsplit_once("\n\n").unwrap();
        assert_eq!(body, answer);
        assert_footer(line);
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
        LivenessSettings::default(),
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
    for (post, answer) in posts.iter().zip(["First answer.", "Second answer."]) {
        let content = post["text"]["body"].as_str().unwrap();
        let (body, line) = content.rsplit_once("\n\n_").unwrap();
        let line = line.strip_suffix('_').unwrap();
        assert_eq!(body, answer);
        assert_footer(line);
        assert_eq!(content, format!("{answer}\n\n_{line}_"));
    }
}

async fn cold_recall(
    transport_kind: ChatTransportKind,
    prior: Vec<crate::transport::PastMessage>,
) -> Vec<(String, String)> {
    let directory = temporary();
    let (broker, _asked) = naming_broker(directory.path(), &[(SUBJECT, "xavier")]).await;
    let models = ModelScript::new([answer("done")]);
    let driver = HistoryDriver::new(Ok(prior));
    let mut incoming = message("continue");
    incoming.transport_kind = transport_kind;
    run_session(
        runner(broker, Arc::clone(&models), 4),
        persistent_route(model_config(), recall_window(RecallSource::Platform)),
        incoming,
        driver as Arc<dyn ChatDriver>,
    )
    .await;
    models.prompt(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn native_history_drops_the_bot_footer_before_the_model_sees_it() {
    let user = "literal\n\n-# model · 1 step · 7 s";
    let prompt = cold_recall(
        ChatTransportKind::Discord,
        vec![
            past("0000000001", "U1", "drn:tel:number::16035550101", user),
            bot_past("0000000002", "Earlier answer.\n\n-# model · 1 step · 7 s"),
            bot_past("0000000003", "-# model · 1 step · 7 s"),
        ],
    )
    .await;
    assert_eq!(
        prompt
            .iter()
            .filter(|(role, _)| role == "assistant")
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        ["Earlier answer."]
    );
    assert!(
        prompt
            .iter()
            .any(|(role, text)| role == "user" && text.ends_with(user))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discord_subtext_answer_keeps_its_text_without_the_footer_on_cold_recall() {
    let prompt = cold_recall(
        ChatTransportKind::Discord,
        vec![bot_past(
            "0000000001",
            "-# brief answer\n\n-# model-a · 1 step · 7 s",
        )],
    )
    .await;
    assert_eq!(
        prompt
            .iter()
            .filter(|(role, _)| role == "assistant")
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        ["-# brief answer"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_cold_recall_preserves_footer_shaped_answer_text() {
    let answer = "Example footer:\n\n-# model-a · 1 step · 7 s";
    let prompt = cold_recall(
        ChatTransportKind::Slack,
        vec![bot_past("0000000001", answer)],
    )
    .await;
    assert_eq!(
        prompt
            .iter()
            .filter(|(role, _)| role == "assistant")
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        [answer]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn github_webhook_and_local_answers_carry_no_footer() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Webhook answer."), answer("Local answer.")]);
    let runner = runner(broker, models, 4);
    let driver = Arc::new(RecordingDriver::default());
    for target in [
        ReplyTarget::GithubTrace,
        ReplyTarget::Local { connection: 1 },
    ] {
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
    assert_eq!(driver.replies(), ["Webhook answer.", "Local answer."]);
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
async fn a_cancelled_chat_answer_carries_no_footer() {
    let http = spawn_http_mock(slack_handler(Vec::new()));
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([answer("must not be posted")]);
    let runner = runner_with(
        broker,
        Arc::new(Arc::clone(&models)) as Arc<dyn ModelFactory>,
        4,
    );
    let mut incoming = message("answer");
    incoming.reply = ReplyTarget::Slack {
        channel: "d0123abc".into(),
        thread_ts: None,
    };
    let running = tokio::spawn(run_session(
        Arc::clone(&runner),
        route(model_config()),
        incoming,
        slack(&http.base).driver(),
    ));
    models.wait_until_entered().await;
    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::NativeStop))
            .running,
        CancelOutcome::Cancelled
    );
    running.await.unwrap();
    let posts = http
        .calls()
        .into_iter()
        .filter(|(path, _)| path == "/api/chat.postMessage")
        .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 1);
    assert_eq!(
        posts[0]["blocks"],
        json!([{"type":"markdown", "text":crate::session::STOPPED_REPLY}])
    );
    assert_eq!(posts[0]["text"], crate::session::STOPPED_REPLY);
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
        _ => json!({"ok":true,"channel":"d0123abc","ts":"1712345678.000101"}),
    });
    *base.lock() = http.base.clone();
    slack(&http.base)
        .driver()
        .reply(
            &ReplyTarget::Slack {
                channel: "d0123abc".into(),
                thread_ts: Some("1712345678.000100".into()),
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
        3,
        "one upload and file share, with no separate answer post"
    );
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
        LivenessSettings::default(),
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

fn footer_store(directory: &Path) -> Arc<crate::store::DurableStore> {
    crate::store::DurableStore::acquire(
        &crate::store::DurableSettings {
            path: directory.join("settings.sqlite"),
            sync: crate::store::SyncMode::Normal,
        },
        &crate::store::LegacyInputs::default(),
    )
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
        "› retries 0 · failed 0 · ? · ? tokens · 1 step"
    );
}

async fn serve_footer_turns(listener: tokio::net::TcpListener, kind: ChatTransportKind) {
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
            "{}".to_owned()
        } else {
            body.to_string()
        };
        let response = format!(
            "HTTP/1.1 {status} Response\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    }
    assert_eq!(requests[1], requests[2]);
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
            "stream": false, "timeoutMs": 300_000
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
        let provider = serve_footer_turns(listener, kind);
        let mut exchange = std::pin::pin!(async { tokio::join!(sessions, provider) });
        let start = tokio::time::Instant::now();
        while futures_util::poll!(&mut exchange).is_pending() {
            assert!(
                start.elapsed() < Duration::from_secs(205),
                "{:?}",
                http.calls()
            );
            advance(Duration::from_micros(100)).await;
        }
        let posts = http
            .calls()
            .into_iter()
            .filter(|(path, _)| path.ends_with("/messages") || path.ends_with("/chat.postMessage"))
            .map(|(_, body)| serde_json::from_str::<Value>(&body).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(posts.len(), 3, "{posts:?}");
        let line = "queue 180 s · 10 s · retries 1 · failed 1 · retry wait 2 s · ? (retry ☃️) · ? tokens · effort ?";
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
            assert_slack_footer_block(&posts[2]["blocks"][1], "fixture · 1 step · 0 s");
        } else {
            assert_eq!(
                posts[1]["content"],
                format!("answer\n\n-# \u{2063}{line}\u{2063}")
            );
            assert_eq!(posts[2]["content"], "reset\n\n-# fixture · 1 step · 0 s");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn discord_recall_keeps_answer_subtext_and_files_across_footer_changes() {
    use crate::progress::Footer;
    let custom = Footer::Custom("☃️ · queue 180 s".to_owned());
    let reset = Footer::new(&["model-a".into()], 2, Duration::from_secs(7));
    let answer = "answer\n\n-# literal subtext";
    for footer in [custom, reset] {
        let suffix = footer.discord_suffix();
        let mut prior = bot_past("0000000002", &format!("{answer}\n\n{suffix}"));
        prior.assets.push(pending("chart.png", "image/png", 12));
        let mut image = bot_past("0000000003", &suffix);
        image.assets.push(pending("graph.png", "image/png", 12));
        let prompt = cold_recall(
            ChatTransportKind::Discord,
            vec![
                past("0000000001", "U1", "drn:tel:number::16035550101", &suffix),
                prior,
                image,
            ],
        )
        .await;
        assert!(
            prompt
                .iter()
                .any(|(role, text)| role == "user" && text.ends_with(&suffix))
        );
        let answers = prompt
            .iter()
            .filter(|(role, _)| role == "assistant")
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            answers,
            [
                "answer\n\n-# literal subtext\n[gateway: attached chat-asset:1 — chart.png]",
                "\n[gateway: attached chat-asset:2 — graph.png]"
            ]
        );
    }
}
