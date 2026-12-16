use super::*;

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

#[tokio::test(flavor = "multi_thread")]
async fn a_live_slack_forward_keeps_its_image_for_an_authorized_follow_up() {
    live_forward_keeps_its_image_for_an_authorized_follow_up(json!({
        "is_share": true, "is_msg_unfurl": true,
        "author_id": "UORIGINAL", "channel_id": "CORIGINAL",
        "ts": "1700000000.000100", "text": "the original question",
        "files": [{"id": "F-FORWARD", "name": "scene.png", "mimetype": "image/png",
            "size": 24, "url_private_download": "https://files.slack.com/f/F-FORWARD/scene.png"}]
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_slack_message_unfurl_forward_without_is_share_keeps_its_image_for_an_authorized_follow_up()
 {
    live_forward_keeps_its_image_for_an_authorized_follow_up(json!({
        "is_msg_unfurl": true, "is_reply_unfurl": false,
        "from_url": "https://example.slack.com/archives/CORIGINAL/p1700000000000100",
        "original_url": "https://example.slack.com/archives/CORIGINAL/p1700000000000100",
        "author_id": "UORIGINAL", "author_subname": "Original Author", "channel_id": "CORIGINAL",
        "channel_team": "T0123ABC", "ts": "1700000000.000100", "text": "the original question",
        "files": [{"id": "F-FORWARD", "name": "scene.png", "mimetype": "image/png",
            "size": 24, "url_private_download": "https://files.slack.com/f/F-FORWARD/scene.png"}]
    }))
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_captured_late_forward_sequence_reaches_one_turn_through_the_serving_gateway() {
    let permalink = "<https://example.slack.com/archives/d0123abc/p1700000000000100?thread_ts=1700000000.000100&amp;cid=d0123abc> What is in this image?";
    let unfurled = unfurled_forward(permalink);
    let socket = spawn_socket_mock(vec![
        events_envelope(
            "forward",
            json!({
                "type": "message", "channel": "d0123abc", "channel_type": "im",
                "user": "u9xyz", "ts": "1700000000.000001", "text": permalink,
            }),
        ),
        events_envelope("unfurl", unfurled),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base);
    transport
        .connect()
        .await
        .expect("connected Slack transport");
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"][0]["transport"] = json!("scientist-slack");
    doc["routes"][0]["conversation"] = json!({"kind": ["directMessage"]});
    doc["routes"][0]["memory"] = json!({"mode": "oneShot"});
    doc["transports"][0] = json!({"name": "scientist-slack", "kind": "slackSocketMode", "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([answer("The forward is a picture.")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&models)), 1);
    let driver = Arc::new(RecordingDriver::default());
    let mut drivers: BTreeMap<String, Arc<dyn ChatDriver>> = BTreeMap::new();
    drivers.insert(
        "scientist-slack".into(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    );
    let (sender, receiver) = mpsc::channel(4);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(serve(
        runner,
        routes,
        Arc::default(),
        Arc::new(drivers),
        Arc::default(),
        receiver,
        async move {
            stopped.await.expect("shutdown sender stays alive");
        },
        Duration::from_secs(2),
        crate::collection::Collector::new(&[], 4),
    ));

    let original = transport.next().await.expect("the forward message");
    assert!(matches!(original, TransportEvent::Message(_)));
    sender.send(original).await.expect("gateway receives");
    models.wait_until_entered().await;
    let late = transport.next().await.expect("the unfurl");
    assert!(matches!(late, TransportEvent::LateForward(_)));
    sender.send(late).await.expect("gateway receives");
    tokio::time::timeout(Duration::from_secs(10), async {
        while driver.replies().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn answers");
    stop.send(()).expect("gateway still serving");
    serving.await.expect("gateway stops");

    assert_eq!(driver.replies(), ["The forward is a picture."]);
    assert_eq!(models.interrupted.load(Ordering::SeqCst), 1);
    assert_eq!(models.requests(), 2);
    let answered = models
        .prompt(1)
        .iter()
        .filter(|(role, _)| role == "user")
        .map(|(_, text)| text.clone())
        .collect::<String>();
    assert!(
        answered.contains("Slack added a link preview to the opening post (1700000000.000001)")
    );
    assert!(!answered.contains("sent while you were working"));
    assert_eq!(
        answered
            .matches("[quoted Slack forward — author: \"UBOT123\"; channel: \"d0123abc\"; time: \"1700000000.000100\"]\nthe original answer")
            .count(),
        1,
        "{answered}"
    );
    assert_eq!(answered.matches("chat-asset:1").count(), 1, "{answered}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_slack_forward_whose_unfurl_arrives_late_reaches_the_original_turn_once() {
    struct ForwardImage(Arc<AtomicUsize>);
    impl AssetFetcher for ForwardImage {
        fn fetch(
            &self,
            source: &AssetSourceRef,
            _max_bytes: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            assert!(
                matches!(source, AssetSourceRef::Slack { file_id, .. } if file_id == "F-FORWARD")
            );
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(b"\x89PNG\r\n\x1a\nforwarded pixels".to_vec()) })
        }
    }

    let permalink = "<https://example.slack.com/archives/d0123abc/p1700000000000100?thread_ts=1700000000.000100&amp;cid=d0123abc> What is in this image?";
    let unfurled = unfurled_forward(permalink);
    let socket = spawn_socket_mock(vec![
        events_envelope(
            "forward",
            json!({
                "type": "message", "channel": "d0123abc", "channel_type": "im",
                "user": "u9xyz", "ts": "1700000000.000001", "text": permalink,
            }),
        ),
        events_envelope("unfurl", unfurled.clone()),
        events_envelope("unfurl-again", unfurled),
        events_envelope(
            "next",
            direct_message("u9xyz", "1700000000.000002", "thanks"),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base);
    transport
        .connect()
        .await
        .expect("connected Slack transport");
    let original = next_message(&mut transport).await;
    let TransportEvent::LateForward(late) =
        tokio::time::timeout(Duration::from_secs(5), transport.next())
            .await
            .expect("the unfurl arrives")
            .expect("a routable event")
    else {
        panic!("expected a late forward");
    };
    let after = next_message(&mut transport).await;
    assert_eq!(
        after.message_id,
        MessageId::Native("1700000000.000002".into()),
        "the repeated unfurl produced nothing"
    );
    assert!(original.assets.is_empty());
    assert_eq!(late.message_id, original.message_id);

    let mut route = persistent_route(
        {
            let mut model = model_config();
            if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
                *modalities = vec![crate::config::Modality::Image];
            }
            model
        },
        window(),
    );
    route.transport = original.transport.clone();
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        AssistantTurn::new(
            None,
            vec![ModelToolCall {
                id: "forward-fetch".into(),
                kind: "function".into(),
                function: ModelFunctionCall {
                    name: "fetch_chat_asset".into(),
                    arguments: "{\"id\":1}".into(),
                },
            }],
            None,
        ),
        answer("The image was inspected."),
    ]);
    models.capture_images.store(true, Ordering::SeqCst);
    let mut runner = runner(broker, Arc::clone(&models), 4);
    let fetches = Arc::new(AtomicUsize::new(0));
    Arc::get_mut(&mut runner)
        .expect("unique runner")
        .asset_fetchers
        .insert(
            original.transport.clone(),
            Arc::new(ForwardImage(Arc::clone(&fetches))) as Arc<dyn AssetFetcher>,
        );
    let driver = Arc::new(RecordingDriver::default());
    let session = run_session(
        Arc::clone(&runner),
        route,
        original,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    );
    runner
        .gate
        .enrich(late)
        .expect("the admitted turn holds the forwarded message");
    tokio::time::timeout(Duration::from_secs(5), session)
        .await
        .expect("turn completed");

    assert_eq!(driver.replies(), ["The image was inspected."]);
    let first = models
        .prompt(0)
        .iter()
        .map(|(_, text)| text.as_str())
        .collect::<String>();
    assert!(
        first.contains("[quoted Slack forward — author: \"UBOT123\"; channel: \"d0123abc\"; time: \"1700000000.000100\"]\nthe original answer"),
        "{first}"
    );
    assert!(first.contains("chat-asset:1"), "{first}");
    let last = models
        .prompt(1)
        .iter()
        .map(|(_, text)| text.as_str())
        .collect::<String>();
    assert_eq!(last.matches("[quoted Slack forward").count(), 1, "{last}");
    assert_eq!(fetches.load(Ordering::SeqCst), 1);
    assert_eq!(
        models.image_bytes.lock().as_slice(),
        [b"\x89PNG\r\n\x1a\nforwarded pixels"]
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "one live forward scenario across private, shared and inaccessible fetches"
)]
async fn live_forward_keeps_its_image_for_an_authorized_follow_up(forward: Value) {
    struct ForwardImage(Arc<AtomicUsize>, bool);
    impl AssetFetcher for ForwardImage {
        fn fetch(
            &self,
            source: &AssetSourceRef,
            _max_bytes: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            assert!(
                matches!(source, AssetSourceRef::Slack { file_id, .. } if file_id == "F-FORWARD")
            );
            self.0.fetch_add(1, Ordering::SeqCst);
            if self.1 {
                Box::pin(async { Err(TransportError::Response) })
            } else {
                Box::pin(async { Ok(b"\x89PNG\r\n\x1a\nforwarded pixels".to_vec()) })
            }
        }
    }

    let socket = spawn_socket_mock(vec![events_envelope(
        "forward",
        json!({
            "type": "message", "channel": "d0123abc", "channel_type": "im",
            "user": "u9xyz", "ts": "1700000000.000001", "text": "What is in this image?",
            "attachments": [forward]
        }),
    )]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base);
    transport
        .connect()
        .await
        .expect("connected Slack transport");
    let inbound = next_message(&mut transport).await;
    let transport_name = inbound.transport.clone();
    let slack_route = |model, memory| {
        let mut route = persistent_route(model, memory);
        route.transport = transport_name.clone();
        route
    };
    let image_model = || {
        let mut model = model_config();
        if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
            *modalities = vec![crate::config::Modality::Image];
        }
        model
    };
    let fetching_runner = |broker, models: &Arc<ModelScript>, fails| {
        let mut runner = self::runner(broker, Arc::clone(models), 4);
        let fetches = Arc::new(AtomicUsize::new(0));
        Arc::get_mut(&mut runner)
            .expect("unique runner")
            .asset_fetchers
            .insert(
                transport_name.clone(),
                Arc::new(ForwardImage(Arc::clone(&fetches), fails)) as Arc<dyn AssetFetcher>,
            );
        (runner, fetches)
    };
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(6, &["cli-probe.upper"])).await;
    let fetch_call = || {
        AssistantTurn::new(
            None,
            vec![ModelToolCall {
                id: "forward-fetch".into(),
                kind: "function".into(),
                function: ModelFunctionCall {
                    name: "fetch_chat_asset".into(),
                    arguments: "{\"id\":1}".into(),
                },
            }],
            None,
        )
    };
    let models = ModelScript::new([
        answer("I can inspect it."),
        fetch_call(),
        answer("The image was inspected."),
        fetch_call(),
        answer("That image is not in your conversation."),
    ]);
    models.capture_images.store(true, Ordering::SeqCst);
    let (runner, fetches) = fetching_runner(broker, &models, false);
    let route = slack_route(image_model(), window());
    let driver = Arc::new(RecordingDriver::default());
    let inaccessible = inbound.clone();
    let mut shared_first = inbound.clone();
    shared_first.conversation.kind = ConversationKind::Channel;
    let mut follow_up = inbound.clone();
    follow_up.message_id = MessageId::Native("1700000000.000002".into());
    follow_up.text = "Please inspect the earlier image".into();
    follow_up.assets.clear();
    let mut other_speaker = follow_up.clone();
    other_speaker.subject = dekopon_core::AttestedSubject::one(
        "drn:slack:user:t0123abc:u8xyz".parse().expect("subject"),
    )
    .expect("other Slack user");
    other_speaker.message_id = MessageId::Native("1700000000.000003".into());
    let mut shared_second = other_speaker.clone();
    shared_second.conversation.kind = ConversationKind::Channel;
    for (inbound, label) in [
        (inbound, "first"),
        (follow_up, "follow-up"),
        (other_speaker, "other speaker"),
    ] {
        tokio::time::timeout(
            Duration::from_secs(5),
            run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{label} session completed"));
    }

    let initial = models.prompt(0);
    let question = &initial.last().expect("question").1;
    assert!(question.contains("What is in this image?"), "{initial:?}");
    assert!(question.contains("the original question"), "{initial:?}");
    assert!(
        initial.last().expect("question").1.contains("chat-asset:1"),
        "{initial:?}"
    );
    let follow = models.prompt(1);
    assert!(
        follow
            .last()
            .expect("follow-up")
            .1
            .contains("Please inspect the earlier image"),
        "{follow:?}"
    );
    assert!(
        models
            .tool_names(1)
            .contains(&"fetch_chat_asset".to_owned())
    );
    {
        let fetched = models.prompts.lock();
        assert!(
            fetched[2]
                .iter()
                .filter_map(ModelMessage::parts)
                .flatten()
                .any(|part| matches!(part, dekopon_model::model::ContentPart::Image { .. })),
            "model received forwarded image as an image part"
        );
    }
    assert_eq!(fetches.load(Ordering::SeqCst), 1);
    assert_eq!(
        models.image_bytes.lock().as_slice(),
        [b"\x89PNG\r\n\x1a\nforwarded pixels"]
    );
    assert!(tool_message(&models, 4).contains("There is no chat-asset:1"));
    assert_eq!(
        driver.replies(),
        [
            "I can inspect it.",
            "The image was inspected.",
            "That image is not in your conversation."
        ]
    );

    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        answer("Shared image ready."),
        fetch_call(),
        answer("Shared image inspected."),
    ]);
    models.capture_images.store(true, Ordering::SeqCst);
    let (shared_runner, shared_fetches) = fetching_runner(broker, &models, false);
    let shared_route = slack_route(image_model(), window());
    let shared_driver = Arc::new(RecordingDriver::default());
    for inbound in [shared_first, shared_second] {
        tokio::time::timeout(
            Duration::from_secs(5),
            run_session(
                Arc::clone(&shared_runner),
                shared_route.clone(),
                inbound,
                Arc::clone(&shared_driver) as Arc<dyn ChatDriver>,
            ),
        )
        .await
        .expect("shared turn completed");
    }
    assert!(
        models
            .tool_names(1)
            .contains(&"fetch_chat_asset".to_owned())
    );
    assert!(!tool_message(&models, 2).contains("There is no chat-asset"));
    assert_eq!(shared_fetches.load(Ordering::SeqCst), 1);
    assert_eq!(
        models.image_bytes.lock().as_slice(),
        [b"\x89PNG\r\n\x1a\nforwarded pixels"]
    );

    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([fetch_call(), answer("Image unavailable.")]);
    let (failed_runner, failed_fetches) = fetching_runner(broker, &models, true);
    let gated_forward = inaccessible.clone();
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        failed_runner,
        slack_route(image_model(), window()),
        inaccessible,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(failed_fetches.load(Ordering::SeqCst), 1);
    let prompt = models.prompt(0);
    assert!(
        !prompt
            .last()
            .expect("forward question")
            .1
            .contains("unavailable"),
        "{prompt:?}"
    );
    assert!(tool_message(&models, 1).contains("could not be read (response)"));

    for (index, broker) in [
        {
            let directory = temporary();
            let (broker, _observed) = stub_broker(
                directory.path(),
                vec![ResponseEnvelope::capabilities(
                    Vec::new(),
                    Vec::new(),
                    BTreeMap::new(),
                )],
            )
            .await;
            (directory, broker)
        },
        {
            let directory = temporary();
            let broker = ResolvedBroker {
                socket_path: directory.path().join("absent.sock"),
                server_uid: crate::current_uid(),
                frame: FrameLimits::default(),
            };
            (directory, broker)
        },
    ]
    .into_iter()
    .enumerate()
    {
        let models = ModelScript::forbidden();
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            self::runner(broker.1, Arc::clone(&models), 4),
            slack_route(model_config(), window()),
            gated_forward.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(
            driver.replies(),
            [if index == 0 {
                UNAUTHORIZED_REPLY
            } else {
                FAILURE_REPLY
            }]
        );
        assert_eq!(models.requests(), 0);
    }

    let mut sealed_forward = gated_forward;
    sealed_forward.conversation.kind = ConversationKind::Thread;
    sealed_forward.conversation.thread = Some("1700000000.000001".to_owned());
    let route = slack_route(model_config(), window());
    let key = ConversationKey::of(
        &route.agent,
        &route.transport,
        &sealed_forward.conversation,
        None,
    );
    let directory = temporary();
    let broker = ResolvedBroker {
        socket_path: directory.path().join("absent.sock"),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
    };
    let models = ModelScript::forbidden();
    let runner = self::runner(broker, Arc::clone(&models), 4);
    assert!(crate::session::seal_conversation(&runner, &route, &sealed_forward, &key).await);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        route,
        sealed_forward,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), [crate::session::SEALED_THREAD_REPLY]);
    assert_eq!(models.requests(), 0);
}
