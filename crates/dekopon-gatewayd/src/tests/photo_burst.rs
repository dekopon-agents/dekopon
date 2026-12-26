use super::*;
use crate::transport::whatsapp::tests_media::{PNG, SignedCallback, message_webhook};

const TOO_MUCH: &str = "That's more than I can take in one go: too many files or messages, or too much text. Send a smaller piece.";

struct PhotoFetcher(Mutex<Vec<String>>);

impl AssetFetcher for PhotoFetcher {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        _max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        let AssetSourceRef::WhatsApp { media_id, .. } = source else {
            panic!("a WhatsApp photo is fetched from WhatsApp: {source:?}");
        };
        self.0.lock().push(media_id.clone());
        Box::pin(async { Ok(PNG.to_vec()) })
    }
}

async fn whatsapp_routes(directory: &Path) -> Arc<RoutingTable> {
    let mut doc = document(directory);
    doc["transports"][0] = json!({
        "name": "wa", "kind": "whatsappCloudApi", "appSecretEnv": "APP",
        "verifyTokenEnv": "VERIFY", "accessTokenEnv": "ACCESS", "bind": "127.0.0.1:9080",
        "callbackPath": "/wa", "wabaId": "123", "phoneNumberId": "456", "graphApiVersion": "v25.0"
    });
    doc["routes"][0]["transport"] = json!("wa");
    doc["models"][0]["modalities"] = json!(["image"]);
    let config = resolved(directory, &doc).await;
    Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap())
}

fn speak_from(message: &mut InboundMessage, kind: dekopon_broker_protocol::ChatTransportKind) {
    message.transport_kind = kind;
    if kind == dekopon_broker_protocol::ChatTransportKind::Telegram {
        message.subject =
            dekopon_core::AttestedSubject::one(Subject::telegram_user("123").unwrap()).unwrap();
        message.conversation.id = "123".into();
        message.message_id = MessageId::Native("7".into());
    }
}

fn webhook(id: &str, kind: &str, body: serde_json::Value) -> serde_json::Value {
    let mut webhook = message_webhook(kind, body);
    webhook["entry"][0]["changes"][0]["value"]["messages"][0]["id"] = json!(id);
    webhook
}

#[tokio::test(start_paused = true)]
async fn three_signed_photos_and_a_question_share_one_turn_that_fetches_every_file() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let routes = whatsapp_routes(directory.path()).await;
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([
        answer("What about it?"),
        fetch_asset_call(1),
        fetch_asset_call(2),
        fetch_asset_call(3),
        answer("They match."),
    ]);
    let fetcher = Arc::new(PhotoFetcher(Mutex::new(Vec::new())));
    let mut runner =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 4)).unwrap();
    runner.asset_fetchers.insert(
        "wa".to_owned(),
        Arc::clone(&fetcher) as Arc<dyn AssetFetcher>,
    );
    let driver = Arc::new(RecordingDriver::default());
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 8);
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let service = tokio::spawn(crate::serve(
        Arc::new(runner),
        routes,
        Arc::default(),
        Arc::new(BTreeMap::from([(
            "wa".to_owned(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )])),
        Arc::default(),
        receiver,
        async move {
            stopped.await.unwrap();
        },
        Duration::from_secs(5),
    ));
    let steered = || {
        capture
            .events_where(
                "dekopon_gatewayd::audit",
                &[("audit.event", "gateway.admission"), ("outcome", "steered")],
            )
            .len()
    };
    let mut callback = SignedCallback::new();
    for index in 0..4 {
        let id = format!("wamid.{index}");
        let webhook = if index < 3 {
            let media = json!({"id": format!("{}", index + 1), "mime_type": "image/png"});
            webhook(&id, "image", media)
        } else {
            webhook(&id, "text", json!({"body": "do these match?"}))
        };
        let message = callback.deliver(&webhook).await;
        sender
            .send(TransportEvent::Message(Box::new(message)))
            .await
            .unwrap();
        if index == 0 {
            yield_until("the first photo reaches the model", || {
                models.requests() == 1
            })
            .await;
        } else {
            yield_until("the message joins the running turn", || steered() == index).await;
        }
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    assert_eq!(models.requests(), 1, "the model is still held");
    models.release();
    yield_until("the turn answers", || !driver.replies().is_empty()).await;
    shutdown.send(()).unwrap();
    assert!(matches!(
        service.await.unwrap(),
        crate::ServeOutcome::Shutdown
    ));
    assert_eq!(driver.replies(), ["What about it?\n\nThey match."]);
    assert_eq!(models.requests(), 5);
    assert_eq!(*fetcher.0.lock(), ["1", "2", "3"]);
    let joined = models.prompt(1);
    for needle in [
        "chat-asset:1",
        "chat-asset:2",
        "chat-asset:3",
        "do these match?",
    ] {
        assert!(
            joined.iter().any(|(_, text)| text.contains(needle)),
            "missing {needle}: {joined:?}"
        );
    }
}

async fn telegram_album_photo() -> InboundMessage {
    let http = spawn_http_mock(telegram_handler(vec![
        json!({"update_id": 300, "message": {
            "message_id": 9, "media_group_id": "album-1",
            "from": {"id": 123, "is_bot": false},
            "chat": {"id": 123, "type": "private"},
            "photo": [{"file_id": "full", "file_size": 12}]
        }}),
    ]));
    let mut transport = telegram(&http.base);
    transport.connect().await.unwrap();
    next_message(&mut transport).await
}

#[tokio::test]
async fn a_photo_alone_is_answered_without_the_clock_moving() {
    let photos = [burst_photo(""), telegram_album_photo().await];
    tokio::time::pause();
    for mut photo in photos {
        let kind = photo.transport_kind;
        photo.transport = "dev".to_owned();
        let directory = temporary();
        let config = resolved(directory.path(), &document(directory.path())).await;
        let routes =
            Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([answer("A cat.")]);
        let driver = Arc::new(RecordingDriver::default());
        let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 8);
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let service = tokio::spawn(crate::serve(
            runner(broker, Arc::clone(&models), 4),
            routes,
            Arc::default(),
            Arc::new(BTreeMap::from([(
                "dev".to_owned(),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )])),
            Arc::default(),
            receiver,
            async move {
                stopped.await.unwrap();
            },
            Duration::from_secs(5),
        ));
        let arrived = tokio::time::Instant::now();
        sender
            .send(TransportEvent::Message(Box::new(photo)))
            .await
            .unwrap();
        yield_until("the photo is answered", || !driver.replies().is_empty()).await;
        assert_eq!(arrived.elapsed(), Duration::ZERO, "{kind:?}");
        assert_eq!(driver.replies(), ["A cat."]);
        shutdown.send(()).unwrap();
        assert!(matches!(
            service.await.unwrap(),
            crate::ServeOutcome::Shutdown
        ));
    }
}

struct Outcome {
    replies: Vec<String>,
    prompts: Vec<String>,
    received: usize,
    dispositions: Vec<String>,
}

async fn dispatched(
    capture: &dekopon_test_support::CaptureLayer,
    mut message: InboundMessage,
) -> Outcome {
    let received = || {
        capture
            .events_where(
                "dekopon_gatewayd::audit",
                &[("audit.event", "gateway.message.received")],
            )
            .len()
    };
    let dispositions = || {
        capture.events_where(
            "dekopon_gatewayd",
            &[("event", "gateway_input_disposition")],
        )
    };
    let (received_before, disposed_before) = (received(), dispositions().len());
    let directory = temporary();
    let config = resolved(directory.path(), &document(directory.path())).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Seen.")]);
    let runner = runner(broker, Arc::clone(&models), 4);
    let driver = Arc::new(RecordingDriver::default());
    let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(BTreeMap::from([(
        "dev".to_owned(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )]));
    message.transport = "dev".to_owned();
    dispatcher.dispatch(NO_STOP_WORDS, message);
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.unwrap();
    }
    Outcome {
        replies: driver.replies(),
        prompts: (0..models.requests())
            .map(|index| {
                models
                    .prompt(index)
                    .into_iter()
                    .map(|(_, text)| text)
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .collect(),
        received: received() - received_before,
        dispositions: dispositions()
            .iter()
            .skip(disposed_before)
            .filter_map(|event| event.field("outcome").map(str::to_owned))
            .collect(),
    }
}

fn assert_refused(outcome: &Outcome) {
    assert_eq!(outcome.replies, [TOO_MUCH]);
    assert!(outcome.prompts.is_empty());
    assert_eq!(outcome.received, 1);
    assert_eq!(outcome.dispositions, ["input-limit"]);
}

#[tokio::test]
async fn a_thirty_third_attachment_in_one_message_is_refused_input_limit() {
    let (capture, _guard) = capture_spans();
    let mut message = burst_photo("files");
    message.assets = vec![pending("photo.png", "image/png", 12); 33];
    assert_refused(&dispatched(&capture, message).await);
}

#[tokio::test]
async fn truncated_text_is_answered_with_or_without_files_but_never_excuses_native_overflow() {
    let (capture, _guard) = capture_spans();
    let text = bound_inbound(&"é".repeat(crate::transport::MAX_INBOUND_TEXT_BYTES));
    for kind in [
        dekopon_broker_protocol::ChatTransportKind::Local,
        dekopon_broker_protocol::ChatTransportKind::Fauxlack,
        dekopon_broker_protocol::ChatTransportKind::Slack,
        dekopon_broker_protocol::ChatTransportKind::Discord,
        dekopon_broker_protocol::ChatTransportKind::Telegram,
        dekopon_broker_protocol::ChatTransportKind::Whatsapp,
    ] {
        for files in [0, 3] {
            let mut message = burst_photo(&text);
            speak_from(&mut message, kind);
            message.assets = vec![pending("photo.png", "image/png", 12); files];
            let outcome = dispatched(&capture, message.clone()).await;
            assert_eq!(outcome.replies, ["Seen."], "{kind:?} with {files} files");
            assert_eq!(outcome.received, 1);
            assert_eq!(outcome.dispositions, ["answered"]);
            assert!(outcome.prompts[0].contains("[message truncated by the gateway]"));

            message.asset_overflow = true;
            assert_refused(&dispatched(&capture, message).await);
        }
    }
}

#[tokio::test]
async fn photo_burst_native_slack_and_discord_arrays_are_atomic_or_wholly_refused() {
    let (capture, _guard) = capture_spans();
    for count in [3, 11] {
        let files: Vec<_> = (0..count).map(|index| json!({
            "id": format!("F{index}"), "name": format!("reference-{index}.png"), "mimetype":"image/png", "size":12,
            "url_private_download": format!("https://files.slack.com/f/F{index}/image.png")
        })).collect();
        let socket = spawn_socket_mock(vec![events_envelope(
            "array",
            json!({
                "type":"message", "subtype":"file_share", "channel":"d0123abc", "channel_type":"im",
                "user":"u9xyz", "ts":"1700000000.000001", "text":"edit references", "files":files
            }),
        )]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut slack = slack(&http.base);
        slack.connect().await.unwrap();
        let from_slack = next_message(&mut slack).await;

        let mut event = discord_message(
            "300000000000000099",
            "200000000000000099",
            None,
            DISCORD_USER,
            false,
            "edit references",
        );
        event["attachments"] = json!((0..count).map(|index| json!({
            "id": format!("4000000000000000{index:02}"), "filename":format!("reference-{index}.png"),
            "content_type":"image/png", "size":12, "url":format!("https://cdn.discordapp.com/attachments/200000000000000099/4000000000000000{index:02}/image.png")
        })).collect::<Vec<_>>());
        let socket =
            spawn_discord_socket_mock(vec![discord_dispatch(2, "MESSAGE_CREATE", event)], None);
        let http = spawn_http_mock(discord_handler(socket.url.clone()));
        let mut discord = crate::transport::discord::DiscordTransport::new(
            "discord".into(),
            http.base.clone(),
            "test-token".into(),
            MessageContent::Withheld,
            liveness_settings(LivenessMode::Off),
        )
        .unwrap();
        discord.connect().await.unwrap();
        let from_discord = next_message(&mut discord).await;

        for message in [from_slack, from_discord] {
            let outcome = dispatched(&capture, message).await;
            if count == 3 {
                assert_eq!(outcome.replies, ["Seen."]);
                assert_eq!(outcome.prompts.len(), 1);
                for index in 0..count {
                    assert!(outcome.prompts[0].contains(&format!("reference-{index}.png")));
                }
            } else {
                assert_refused(&outcome);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_busy_gateway_answers_a_photo_only_when_reply_on_busy_is_set() {
    for reply_on_busy in [true, false] {
        let directory = temporary();
        let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
        let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
        runner.reply_on_busy = reply_on_busy;
        let _held = runner
            .gate
            .admit_probe(("other".to_owned(), "other".to_owned()))
            .expect("the only place is taken");
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            Arc::new(runner),
            route(model_config()),
            burst_photo(""),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(driver.replies().len(), usize::from(reply_on_busy));
    }
}
