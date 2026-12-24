use super::*;

#[test]
fn whatsapp_debounce_is_unsigned_strict_and_defaults_to_five_seconds() {
    use crate::collection::Offered;
    for (configured, expected) in [(None, 5000), (Some(900), 900), (Some(0), 0)] {
        let mut collector = burst_collector(configured);
        let photo = burst_photo("");
        let start = photo.received_at;
        let result = collector.offer(crate::collection::tests::route("a"), photo);
        if expected == 0 {
            assert!(matches!(result, Offered::Immediate(_)));
            assert!(collector.deadline().is_none());
        } else {
            assert!(matches!(result, Offered::Pending));
            assert_eq!(
                collector.deadline(),
                Some(start + Duration::from_millis(expected))
            );
        }
    }
    for malformed in [
        json!(-1),
        json!(1.5),
        json!("3000"),
        json!(null),
        json!(u64::from(u32::MAX) + 1),
        json!(u64::MAX),
    ] {
        let value = json!({"kind":"whatsappCloudApi", "name":"wa", "appSecretEnv":"APP", "verifyTokenEnv":"VERIFY", "accessTokenEnv":"ACCESS", "bind":"127.0.0.1:9080", "callbackPath":"/wa", "wabaId":"123", "phoneNumberId":"456", "graphApiVersion":"v25.0", "debounceMs":malformed});
        assert!(serde_json::from_value::<crate::TransportConfig>(value).is_err());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn photo_burst_three_references_and_edit_prompt_make_one_authorized_model_turn() {
    let directory = temporary();
    let (broker, mut observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Edited together.")]);
    let driver = Arc::new(RecordingDriver::default());
    let mut collector = burst_collector(None);
    for (index, caption) in ["first reference", "", "third reference"]
        .into_iter()
        .enumerate()
    {
        let mut photo = burst_photo(caption);
        photo.assets = vec![pending(&format!("reference-{index}.png"), "image/png", 12)];
        assert!(matches!(
            collector.offer(crate::collection::tests::route("a"), photo),
            crate::collection::Offered::Pending
        ));
    }
    let mut prompt = burst_photo("edit these three together");
    prompt.assets.clear();
    assert!(matches!(
        collector.offer(crate::collection::tests::route("a"), prompt),
        crate::collection::Offered::Pending
    ));
    assert_eq!(models.requests(), 0);
    assert!(
        observed.try_recv().is_err(),
        "collection performs no broker work"
    );
    let ready = collector.take_due(collector.deadline().unwrap());
    assert_eq!(ready.len(), 1);
    let mut model = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
        *modalities = vec![crate::config::Modality::Image];
    }
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model),
        ready.into_iter().next().unwrap(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(models.requests(), 1);
    assert_eq!(driver.replies(), ["Edited together."]);
    let prompt = models
        .prompt(0)
        .into_iter()
        .map(|(_, text)| text)
        .collect::<Vec<_>>()
        .join("\n");
    for needle in [
        "chat-asset:1 — reference-0.png (image/png, 12 B) — attached to this message\n  chat-asset:2 — reference-1.png (image/png, 12 B) — attached to this message\n  chat-asset:3 — reference-2.png (image/png, 12 B) — attached to this message\n",
        "edit these three together",
        "first reference",
        "third reference",
    ] {
        assert!(prompt.contains(needle), "missing {needle}: {prompt}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn photo_burst_refreshes_authorization_at_admission_and_registers_no_refused_assets() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![ResponseEnvelope::capabilities(
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
        )],
    )
    .await;
    let models = ModelScript::forbidden();
    let runner = runner(broker, Arc::clone(&models), 4);
    let mut collector = burst_collector(None);
    assert!(matches!(
        collector.offer(crate::collection::tests::route("a"), burst_photo("edit")),
        crate::collection::Offered::Pending
    ));
    assert!(observed.try_recv().is_err());
    let ready = collector.take_due(collector.deadline().unwrap()).remove(0);
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        runner,
        route(model_config()),
        ready,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), [UNAUTHORIZED_REPLY]);
    assert_eq!(models.requests(), 0);
    assert!(matches!(
        observed.recv().await.unwrap().request,
        BrokerRequest::Capabilities { .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn photo_burst_serve_flushes_after_quiet_interval_with_one_lead_reply() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["models"][0]["modalities"] = json!(["image"]);
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("One answer.")]);
    let driver = Arc::new(RecordingDriver::default());
    let drivers = Arc::new(BTreeMap::from([(
        "dev".to_owned(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )]));
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 8);
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let service = tokio::spawn(crate::serve(
        runner(broker, Arc::clone(&models), 4),
        routes,
        Arc::new(BTreeMap::new()),
        drivers,
        Arc::new(vec!["stop".into()]),
        receiver,
        async move {
            stopped.await.unwrap();
        },
        Duration::from_secs(5),
        burst_collector(None),
    ));
    for index in 0..3 {
        let mut photo = burst_photo("");
        photo.assets = vec![pending(&format!("reference-{index}.png"), "image/png", 12)];
        sender
            .send(TransportEvent::Message(Box::new(photo)))
            .await
            .unwrap();
    }
    while sender.capacity() != 8 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_millis(4999)).await;
    let mut prompt = burst_photo("please edit all three");
    prompt.assets.clear();
    sender
        .send(TransportEvent::Message(Box::new(prompt)))
        .await
        .unwrap();
    while sender.capacity() != 8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(models.requests(), 0);
    tokio::time::advance(Duration::from_millis(4999)).await;
    assert_eq!(models.requests(), 0);
    tokio::time::advance(Duration::from_millis(1)).await;
    let bound = std::time::Instant::now() + Duration::from_secs(10);
    while driver.replies().is_empty() {
        assert!(
            std::time::Instant::now() < bound,
            "shared session did not answer"
        );
        tokio::task::yield_now().await;
    }
    shutdown.send(()).unwrap();
    assert!(matches!(
        service.await.unwrap(),
        crate::ServeOutcome::Shutdown
    ));
    assert_eq!(models.requests(), 1);
    assert_eq!(driver.replies(), ["One answer."]);
    let prompt = models
        .prompt(0)
        .into_iter()
        .map(|(_, text)| text)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(prompt.contains("chat-asset:3"));
    assert!(prompt.contains("please edit all three"));
}

#[tokio::test(flavor = "multi_thread")]
async fn photo_burst_dispatch_stop_disposes_owned_pending_input_without_starting_a_session() {
    let directory = temporary();
    let (runner, routes) = halting_routing_loop(directory.path()).await;
    let driver = Arc::new(RecordingDriver::default());
    let drivers = BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_drivers(drivers)
        .with_collector(burst_collector(None));
    let stop_words = vec!["stop".to_owned()];
    dispatcher.dispatch(&stop_words, burst_photo(""));
    assert!(dispatcher.collector.deadline().is_some());
    assert!(dispatcher.sessions.is_empty());
    let mut stop = burst_photo("stop");
    stop.assets.clear();
    dispatcher.dispatch(&stop_words, stop);
    assert!(dispatcher.collector.deadline().is_none());
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.unwrap();
    }
    assert_eq!(driver.replies(), [HALTED]);
    assert!(
        dispatcher
            .collector
            .take_due(tokio::time::Instant::now() + Duration::from_secs(60))
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn pending_batch_stop_acknowledges_normal_completion_but_not_an_owned_stopped_ending() {
    for already_cancelled in [false, true] {
        let directory = temporary();
        let config = resolved(directory.path(), &document(directory.path())).await;
        let routes =
            Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let model = BlockedModel::new("the earlier answer");
        let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 4);
        let earlier = Arc::new(ParkedReplyDriver::default());
        let session = tokio::spawn(run_session(
            Arc::clone(&runner),
            route(model_config()),
            message("answer me"),
            Arc::clone(&earlier) as Arc<dyn ChatDriver>,
        ));
        model.wait_until_entered().await;
        if already_cancelled {
            assert_eq!(
                runner
                    .gate
                    .cancel(&cancel(SUBJECT, CancelVia::StopReply))
                    .running,
                CancelOutcome::Cancelled
            );
        } else {
            model.release();
        }
        tokio::time::timeout(Duration::from_secs(10), earlier.delivering.notified())
            .await
            .expect("earlier terminal delivery is blocked");

        let acknowledgments = Arc::new(RecordingDriver::default());
        let drivers = BTreeMap::from([(
            "dev".to_owned(),
            Arc::clone(&acknowledgments) as Arc<dyn ChatDriver>,
        )]);
        let mut dispatcher = Dispatcher::new(&runner, &routes)
            .with_drivers(drivers)
            .with_collector(burst_collector(None));
        for text in ["", "stop", "stop"] {
            let mut input = burst_photo(text);
            if !text.is_empty() {
                input.assets.clear();
            }
            dispatcher.dispatch(&["stop".into()], input);
        }
        assert!(dispatcher.collector.deadline().is_none());
        while let Some(result) = dispatcher.sessions.join_next().await {
            result.unwrap();
        }
        assert_eq!(
            acknowledgments.replies(),
            if already_cancelled {
                vec![]
            } else {
                vec![crate::session::STOPPED_REPLY]
            }
        );
        if already_cancelled {
            model.release();
        }
        earlier.release.notify_one();
        tokio::time::timeout(Duration::from_secs(10), session)
            .await
            .expect("earlier session drains")
            .unwrap();
        assert_eq!(
            wait_for_delivery(&earlier).await,
            [if already_cancelled {
                crate::session::STOPPED_REPLY
            } else {
                "the earlier answer"
            }]
        );
        assert!(
            dispatcher
                .collector
                .take_due(tokio::time::Instant::now() + Duration::from_secs(60))
                .is_empty()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn photo_burst_native_slack_and_discord_arrays_are_atomic_or_wholly_refused() {
    use crate::collection::Offered;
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
        let message = next_message(&mut slack).await;
        let mut collector = burst_collector(None);
        match collector.offer(crate::collection::tests::route("a"), message) {
            Offered::Immediate(message) if count == 3 => assert_eq!(message.assets.len(), 3),
            Offered::Refused(_, "input-limit") if count == 11 => {}
            _ => panic!("Slack native array was split or queued"),
        }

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
        let message = next_message(&mut discord).await;
        match collector.offer(crate::collection::tests::route("a"), message) {
            Offered::Immediate(message) if count == 3 => assert_eq!(message.assets.len(), 3),
            Offered::Refused(_, "input-limit") if count == 11 => {}
            _ => panic!("Discord native array was split or queued"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn photo_burst_telegram_topic_members_continue_only_their_addressed_native_lead() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["transports"][0] =
        json!({"kind":"telegramLongPoll", "name":"dev", "botTokenEnv":"TELEGRAM_TEST_TOKEN"});
    doc["routes"][0]["conversation"]["kind"] = json!(["channel"]);
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 4);
    let drivers = BTreeMap::from([(
        "dev".to_owned(),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )]);
    let identities = BTreeMap::from([(
        "dev".to_owned(),
        TransportIdentity {
            user_id: Some("123".into()),
            handle: Some("test_bot".into()),
        },
    )]);
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_identities(identities)
        .with_drivers(drivers);
    let mut member = burst_photo("");
    member.transport_kind = dekopon_broker_protocol::ChatTransportKind::Telegram;
    member.subject = dekopon_core::AttestedSubject::one(Subject::telegram_user("123456").unwrap())
        .expect("one-form subject");
    member.conversation = Conversation {
        kind: ConversationKind::Thread,
        container: None,
        id: "-100123".into(),
        thread: Some("42".into()),
    };
    member.native_group = Some("native-group".into());
    member.reply = ReplyTarget::Telegram {
        chat_id: -100123,
        reply_to: Some(1),
        message_thread_id: Some(42),
    };
    dispatcher.dispatch(&[], member.clone());
    assert!(dispatcher.collector.deadline().is_none());
    let mut lead = member.clone();
    lead.text = "@test_bot edit these references".into();
    dispatcher.dispatch(&[], lead);
    assert!(dispatcher.collector.deadline().is_some());
    let route = routes.route(&member).expect("bound topic route").clone();
    let identity = |message: &InboundMessage| crate::collection::RouteIdentity::of(&route, message);
    assert!(
        dispatcher
            .collector
            .is_native_continuation(&identity(&member), &member)
    );
    let mut other = route.clone();
    other.agent = "other".parse().unwrap();
    assert!(
        !dispatcher.collector.is_native_continuation(
            &crate::collection::RouteIdentity::of(&other, &member),
            &member
        ),
        "different bound route"
    );
    for axis in 0..3 {
        let mut outsider = member.clone();
        match axis {
            0 => {
                outsider.subject =
                    dekopon_core::AttestedSubject::one(Subject::telegram_user("654321").unwrap())
                        .expect("one-form subject")
            }
            1 => outsider.native_group = Some("other-group".into()),
            _ => outsider.conversation.thread = Some("43".into()),
        }
        assert!(
            !dispatcher
                .collector
                .is_native_continuation(&identity(&outsider), &outsider)
        );
        dispatcher.dispatch(&[], outsider);
    }
    for id in [2, 3] {
        member.message_id = MessageId::Native(id.to_string());
        member.reply = ReplyTarget::Telegram {
            chat_id: -100123,
            reply_to: Some(id),
            message_thread_id: Some(42),
        };
        dispatcher.dispatch(&[], member.clone());
    }
    assert!(
        dispatcher.sessions.is_empty(),
        "collection starts no effects"
    );
    let ready = dispatcher
        .collector
        .take_due(dispatcher.collector.deadline().unwrap());
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].assets.len(), 3);
    assert_eq!(ready[0].constituents.len(), 3);
    assert_eq!(
        ready[0].reply,
        ReplyTarget::Telegram {
            chat_id: -100123,
            reply_to: Some(1),
            message_thread_id: Some(42)
        }
    );
    assert!(
        !dispatcher
            .collector
            .is_native_continuation(&identity(&member), &member),
        "sealed group cannot lend addressing"
    );
}
