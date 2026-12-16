use super::*;

async fn dispatch_notice(inbound: InboundMessage) -> (dekopon_test_support::CaptureLayer, usize) {
    let directory = temporary();
    let mut document = document(directory.path());
    document["routes"][0]["conversation"] = json!({"kind": ["channel"], "ids": ["c0123abc"]});
    let config = resolved(directory.path(), &document).await;
    let routes = Arc::new(
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds"),
    );
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 4);
    let identities = BTreeMap::from([(
        "dev".to_owned(),
        TransportIdentity {
            user_id: Some("U0BOTBOT".to_owned()),
            handle: None,
        },
    )]);
    let drivers = BTreeMap::from([(
        "dev".to_owned(),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )]);
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_identities(identities)
        .with_drivers(drivers);
    let capture = {
        let (capture, _guard) = capture_spans();
        dispatcher.dispatch(NO_STOP_WORDS, inbound);
        capture
    };
    let session_count = dispatcher.sessions.len();
    dispatcher.sessions.abort_all();
    while dispatcher.sessions.join_next().await.is_some() {}
    (capture, session_count)
}

fn unrouted_channel(text: &str) -> InboundMessage {
    InboundMessage {
        conversation: Conversation {
            kind: ConversationKind::Channel,
            container: Some("T0123ABC".to_owned()),
            id: "c9999zzz".to_owned(),
            thread: None,
        },
        ..message(text)
    }
}

fn unrouted_info(capture: &dekopon_test_support::CaptureLayer) -> dekopon_test_support::Record {
    let mut records =
        capture.events_where("dekopon_gatewayd", &[("event", "gateway_message_ignored")]);
    assert_eq!(records.len(), 1, "one ignored-message record");
    let record = records.pop().expect("ignored-message record");
    assert!(matches!(
        record,
        dekopon_test_support::Record::Event { level: "INFO", .. }
    ));
    for (name, value) in [
        ("reason", "unrouted"),
        ("transport", "dev"),
        ("message", "gateway.message.ignored"),
    ] {
        assert_eq!(record.field(name), Some(value), "{name}");
    }
    for name in [
        "text",
        "sender.display_name",
        "subject",
        "mention",
        "direct_message",
    ] {
        assert_eq!(record.field(name), None, "{name}");
    }
    record
}

#[tokio::test]
async fn an_unrouted_mention_emits_one_info_record_without_text() {
    for (text, addressed) in [
        ("<@U0BOTBOT> private message text", None),
        ("private message text", Some(true)),
    ] {
        let mut inbound = unrouted_channel(text);
        inbound.addressed = addressed;
        let (capture, sessions) = dispatch_notice(inbound).await;
        assert_eq!(sessions, 0);
        let record = unrouted_info(&capture);
        assert_eq!(record.field("conversation.kind"), Some("channel"));
        assert_eq!(record.field("conversation.container"), Some("T0123ABC"));
        assert_eq!(record.field("addressing_cause"), Some("mention"));
    }
}

#[tokio::test]
async fn an_unrouted_direct_message_emits_one_info_record_without_text() {
    for addressed in [None, Some(true)] {
        let mut inbound = message("private message text");
        inbound.addressed = addressed;
        let (capture, sessions) = dispatch_notice(inbound).await;
        assert_eq!(sessions, 0);
        let record = unrouted_info(&capture);
        assert_eq!(record.field("conversation.kind"), Some("directMessage"));
        assert_eq!(record.field("conversation.container"), Some(""));
        assert_eq!(record.field("addressing_cause"), Some("direct_message"));
    }
}

#[tokio::test]
async fn an_unaddressed_unrouted_channel_message_stays_at_debug() {
    for (text, addressed) in [
        ("private message text", None),
        ("<@U0BOTBOT> private message text", Some(false)),
    ] {
        let mut inbound = unrouted_channel(text);
        inbound.addressed = addressed;
        let (capture, sessions) = dispatch_notice(inbound).await;
        assert_eq!(sessions, 0);
        let records =
            capture.events_where("dekopon_gatewayd", &[("event", "gateway_message_ignored")]);
        assert_eq!(records.len(), 1);
        assert!(matches!(
            records[0],
            dekopon_test_support::Record::Event { level: "DEBUG", .. }
        ));
        assert_eq!(records[0].field("reason"), Some("unrouted"));
    }
}

#[tokio::test]
async fn a_routed_mention_still_starts_a_session_without_an_ignored_record() {
    let mut inbound = unrouted_channel("<@U0BOTBOT> private message text");
    inbound.conversation.id = "c0123abc".to_owned();
    let (capture, sessions) = dispatch_notice(inbound).await;
    assert_eq!(sessions, 1);
    assert!(
        capture
            .events_where("dekopon_gatewayd", &[("event", "gateway_message_ignored")])
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ambient_channel_traffic_is_ignored_unless_it_names_the_bot() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["routes"][0]["conversation"] = json!({"kind": ["channel"], "ids": ["c0123abc"]});
    let config = resolved(directory.path(), &document).await;
    let routes = Arc::new(
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds"),
    );

    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let models = ModelScript::forbidden();
    let runner = runner(broker, Arc::clone(&models), 4);
    let driver = Arc::new(RecordingDriver::default());
    let mut identities = BTreeMap::new();
    identities.insert(
        "dev".to_owned(),
        TransportIdentity {
            user_id: Some("U0BOTBOT".to_owned()),
            handle: None,
        },
    );
    let mut repliers: BTreeMap<String, Arc<dyn ChatDriver>> = BTreeMap::new();
    repliers.insert("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>);
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_identities(identities)
        .with_drivers(repliers);

    let mut ambient = message("just chatting with my colleagues");
    ambient.conversation = Conversation {
        kind: ConversationKind::Channel,
        container: None,
        id: "c0123abc".to_owned(),
        thread: None,
    };
    dispatcher.dispatch(NO_STOP_WORDS, ambient);
    assert_eq!(
        dispatcher.sessions.len(),
        0,
        "ambient traffic must not start a session"
    );

    let mut structurally_unaddressed = message("<@U0BOTBOT> presentation text");
    structurally_unaddressed.conversation = Conversation {
        kind: ConversationKind::Channel,
        container: None,
        id: "c0123abc".to_owned(),
        thread: None,
    };
    structurally_unaddressed.addressed = Some(false);
    dispatcher.dispatch(NO_STOP_WORDS, structurally_unaddressed);
    assert_eq!(
        dispatcher.sessions.len(),
        0,
        "structured addressing must win"
    );

    let mut elsewhere = message("<@U0BOTBOT> hello");
    elsewhere.conversation = Conversation {
        kind: ConversationKind::Channel,
        container: None,
        id: "c9999zzz".to_owned(),
        thread: None,
    };
    dispatcher.dispatch(NO_STOP_WORDS, elsewhere);
    assert_eq!(
        dispatcher.sessions.len(),
        0,
        "an unrouted channel must not start a session"
    );

    let mut addressed = message("<@U0BOTBOT> what is the status?");
    addressed.conversation = Conversation {
        kind: ConversationKind::Channel,
        container: None,
        id: "c0123abc".to_owned(),
        thread: None,
    };
    dispatcher.dispatch(NO_STOP_WORDS, addressed);
    assert_eq!(
        dispatcher.sessions.len(),
        1,
        "an addressed message starts one session"
    );
    dispatcher.sessions.abort_all();
    while dispatcher.sessions.join_next().await.is_some() {}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transport_owned_thread_continuation_bypasses_only_the_repeat_mention() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["routes"][0]["conversation"] = json!({"kind": ["channel"], "ids": ["c0123abc"]});
    let config = resolved(directory.path(), &document).await;
    let routes = Arc::new(
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds"),
    );
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Useful follow-up.")]);
    let runner = runner(broker, Arc::clone(&models), 4);
    let driver = Arc::new(RecordingDriver::default());
    let identities = BTreeMap::from([(
        "dev".to_owned(),
        TransportIdentity {
            user_id: Some("U0BOTBOT".to_owned()),
            handle: None,
        },
    )]);
    let repliers = BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_identities(identities)
        .with_drivers(repliers);
    let mut continuation = message("and then?");
    continuation.conversation = Conversation {
        kind: ConversationKind::Channel,
        container: None,
        id: "c0123abc".to_owned(),
        thread: None,
    };
    continuation.addressed = Some(false);
    continuation.thread_continuation = Some(slack_thread_continuation(true));

    dispatcher.dispatch(NO_STOP_WORDS, continuation);
    assert_eq!(
        dispatcher.sessions.len(),
        1,
        "the owned continuation starts one session"
    );
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.expect("continuation session completes");
    }

    assert_eq!(models.requests(), 1);
    assert_eq!(driver.replies(), ["Useful follow-up."]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_catch_all_channel_route_still_waits_to_be_summoned() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["routes"][0]["conversation"] = json!({"kind": ["channel"]});
    let config = resolved(directory.path(), &document).await;
    let routes = Arc::new(
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds"),
    );

    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 4);
    let driver = Arc::new(RecordingDriver::default());
    let identities = BTreeMap::from([(
        "dev".to_owned(),
        TransportIdentity {
            user_id: Some("U0BOTBOT".to_owned()),
            handle: None,
        },
    )]);
    let repliers = BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_identities(identities)
        .with_drivers(repliers);

    let mut ambient = message("just chatting with my colleagues");
    ambient.conversation = Conversation {
        kind: ConversationKind::Channel,
        container: None,
        id: "c9999zzz".to_owned(),
        thread: None,
    };
    dispatcher.dispatch(NO_STOP_WORDS, ambient);
    assert_eq!(
        dispatcher.sessions.len(),
        0,
        "a matched channel is not a wakeup on its own"
    );

    let mut addressed = message("what is the status?");
    addressed.conversation = Conversation {
        kind: ConversationKind::Channel,
        container: None,
        id: "c9999zzz".to_owned(),
        thread: None,
    };
    addressed.addressed = Some(true);
    dispatcher.dispatch(NO_STOP_WORDS, addressed);
    assert_eq!(dispatcher.sessions.len(), 1, "and being summoned in one is");
    dispatcher.sessions.abort_all();
    while dispatcher.sessions.join_next().await.is_some() {}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_local_channel_line_reaches_its_route_without_a_mention() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["routes"][0]["conversation"] = json!({"kind": ["channel"], "ids": ["ops"]});
    let config = resolved(directory.path(), &document).await;
    let routes = Arc::new(
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("route binds"),
    );
    let socket_path = directory.path().join("dispatch.sock");
    let mut transport = crate::transport::local::LocalTransport::new(
        "dev".to_owned(),
        socket_path.clone(),
        [subject()].into(),
        LivenessSettings::default(),
    );
    transport
        .connect()
        .await
        .expect("the development transport binds");
    use tokio::io::AsyncWriteExt as _;
    let mut client = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("a local caller connects");
    client
        .write_all(
            format!(
                "{}\n",
                json!({
                    "subject": SUBJECT,
                    "conversation": {"kind": "channel", "id": "ops"},
                    "text": "what is the status?"
                })
            )
            .as_bytes(),
        )
        .await
        .expect("the request is written");

    let message = next_message(&mut transport).await;
    assert_eq!(message.conversation.kind, ConversationKind::Channel);

    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let runner = runner(broker, ModelScript::forbidden(), 4);
    let driver = Arc::new(RecordingDriver::default());
    let identities = BTreeMap::from([(
        "dev".to_owned(),
        TransportIdentity {
            user_id: Some("U0BOTBOT".to_owned()),
            handle: None,
        },
    )]);
    let repliers = BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut dispatcher = Dispatcher::new(&runner, &routes)
        .with_identities(identities)
        .with_drivers(repliers);
    dispatcher.dispatch(NO_STOP_WORDS, message);

    assert_eq!(
        dispatcher.sessions.len(),
        1,
        "the private socket is the authentication a mention stands in for elsewhere"
    );
    dispatcher.sessions.abort_all();
    while dispatcher.sessions.join_next().await.is_some() {}
}
