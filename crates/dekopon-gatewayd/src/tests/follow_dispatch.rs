use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn unmentioned_follow_uses_the_dispatch_filter_only_with_a_resident_ticket() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["transports"][0] = json!({"name": "discord", "kind": "discordGateway", "botTokenEnv": "DEKOPON_GATEWAYD_DISCORD_BOT_TOKEN", "messageContent": true});
    document["routes"][0]["transport"] = json!("discord");
    document["routes"][0]["conversation"] = json!({"kind": ["channel"]});
    document["sessions"] = json!({"memory": {"path": directory.path().join("journal")}, "assets": {"path": directory.path().join("assets")}});
    let config = resolved(directory.path(), &document).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let route = &config.routes[0];
    let key = crate::follow::follow_key(&route.transport, route.agent.as_str(), None, "c0123abc");
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    let (broker, _observed) = stub_broker(directory.path(), Vec::new()).await;
    let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 4)).unwrap();
    runner.follow = Some(Arc::clone(&table));
    let runner = Arc::new(runner);
    let mut dispatcher = Dispatcher::new(&runner, &routes);
    let mut incoming = message("first");
    incoming.transport = "discord".into();
    incoming.conversation.kind = ConversationKind::Channel;
    incoming.conversation.id = "c0123abc".into();
    incoming.addressed = Some(false);
    incoming.transport_kind = dekopon_broker_protocol::ChatTransportKind::Discord;
    incoming.reply = ReplyTarget::Discord {
        channel_id: "c0123abc".into(),
        reply_to: None,
    };
    dispatcher.dispatch(NO_STOP_WORDS, incoming.clone());
    assert!(
        dispatcher.pending.deadline().is_none(),
        "without a ticket the not-addressed filter drops it"
    );
    table
        .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
        .unwrap();
    dispatcher.dispatch(NO_STOP_WORDS, incoming.clone());
    assert!(
        dispatcher.pending.deadline().is_some(),
        "dispatch consults resident memory, not disk"
    );
    let fired = dispatcher
        .pending
        .due(tokio::time::Instant::now() + Duration::from_secs(30));
    assert!(matches!(fired[0].message_id, MessageId::Follow(..)));
    assert!(
        dispatcher.sessions.is_empty(),
        "follow waits for the debounce deadline"
    );
    let mut other = incoming.clone();
    other.subject =
        dekopon_core::AttestedSubject::one(Subject::discord_user("123456789012345678").unwrap())
            .expect("one-form subject");
    other.text = "newest".into();
    dispatcher.dispatch(NO_STOP_WORDS, other.clone());
    let mut addressed = other.clone();
    addressed.addressed = Some(true);
    dispatcher.dispatch(NO_STOP_WORDS, addressed);
    assert!(
        dispatcher.pending.deadline().is_none(),
        "an addressed message cancels only that speaker's pending follow"
    );
    let active = runner.gate.admit(
        routes.route(&incoming).unwrap(),
        incoming.clone(),
        crate::collection::Dispositions::new(vec![]),
    );
    let crate::session::Admit::Admitted(admission, _, _) = active else {
        panic!("active session admitted")
    };
    other.text = "stop".into();
    dispatcher.dispatch(&["stop".into()], other);
    assert!(matches!(
        table.ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    ));
    let own_stop = crate::transport::CancelRequest {
        transport: "discord".into(),
        place: crate::transport::StopPlace::Conversation(incoming.conversation.clone()),
        subject: incoming.subject.name().canonical(),
        via: dekopon_agent::CancelVia::StopReply,
    };
    assert!(matches!(
        runner.gate.cancel(&own_stop).running,
        crate::session::CancelOutcome::Cancelled
    ));
    drop(admission);
    while dispatcher.sessions.join_next().await.is_some() {}
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_word_dispatch_banishes_during_a_stalled_follow_write() {
    let directory = temporary();
    let mut config = document(directory.path());
    config["transports"][0] = json!({"name": "discord", "kind": "discordGateway", "botTokenEnv": "DEKOPON_GATEWAYD_DISCORD_BOT_TOKEN", "messageContent": true});
    config["routes"][0]["transport"] = json!("discord");
    config["routes"][0]["conversation"] = json!({"kind": ["channel"]});
    config["sessions"] = json!({"memory": {"path": directory.path().join("journal")}, "assets": {"path": directory.path().join("assets")}});
    let config = resolved(directory.path(), &config).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let store = durable_store(directory.path());
    let table = Arc::new(crate::follow::FollowTable::restored(
        Some(Arc::clone(&store)),
        Vec::new(),
        SystemTime::now(),
    ));
    let (broker, _) = stub_broker(directory.path(), Vec::new()).await;
    let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 4)).unwrap();
    runner.follow = Some(Arc::clone(&table));
    let runner = Arc::new(runner);
    let mut stop = message("stop");
    stop.transport = "discord".into();
    stop.transport_kind = dekopon_broker_protocol::ChatTransportKind::Discord;
    stop.conversation.kind = ConversationKind::Channel;
    stop.conversation.id = "c0123abc".into();
    stop.addressed = Some(false);
    stop.reply = ReplyTarget::Discord {
        channel_id: "c0123abc".into(),
        reply_to: None,
    };
    let route = routes.route(&stop).unwrap();
    let key = crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        stop.conversation.container.as_deref(),
        &stop.conversation.key(),
    );
    let stop_home = follow_home(&stop);
    table
        .stay_and_write(&key, stop_home.clone(), SystemTime::now())
        .unwrap();

    let (locked, ready) = tokio::sync::oneshot::channel();
    let (release, unblock) = std::sync::mpsc::sync_channel::<()>(1);
    let held_store = Arc::clone(&store);
    let blocker = tokio::task::spawn_blocking(move || {
        let _held = held_store.hold_for_test();
        locked.send(()).unwrap();
        unblock
            .recv_timeout(Duration::from_secs(8))
            .expect("journal lock released");
    });
    tokio::time::timeout(Duration::from_secs(2), ready)
        .await
        .expect("lock held")
        .unwrap();
    let writing = Arc::clone(&table);
    let writing_key = key.clone();
    let refresh =
        tokio::task::spawn_blocking(move || writing.refresh(&writing_key, SystemTime::now(), None));
    tokio::time::timeout(Duration::from_secs(2), async {
        while !table.writing_for_test() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("refresh entered the disk stage");

    let dispatch_runner = Arc::clone(&runner);
    let dispatch_routes = Arc::clone(&routes);
    let dispatch_table = Arc::clone(&table);
    let dispatch_key = key.clone();
    let mut dispatch = tokio::task::spawn_blocking(move || {
        let mut dispatcher = Dispatcher::new(&dispatch_runner, &dispatch_routes);
        dispatcher.dispatch(&["stop".into()], stop);
        let absent = matches!(
            dispatch_table.ticket(&dispatch_key, SystemTime::now()),
            crate::follow::FollowTicket::Absent
        );
        (dispatcher.sessions, absent)
    });
    let dispatched = tokio::time::timeout(Duration::from_secs(2), &mut dispatch).await;
    let returned_without_disk = dispatched.is_ok();
    release.send(()).expect("release blocked writer");
    tokio::time::timeout(Duration::from_secs(3), blocker)
        .await
        .expect("blocker ends")
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(3), refresh)
        .await
        .expect("refresh completes")
        .unwrap();
    let (mut sessions, absent) = match dispatched {
        Ok(result) => result.expect("dispatch completes"),
        Err(_) => tokio::time::timeout(Duration::from_secs(3), dispatch)
            .await
            .expect("dispatch completes after disk release")
            .expect("dispatch task succeeds"),
    };
    assert!(
        returned_without_disk,
        "dispatch must not wait on the writer's disk lock"
    );
    assert!(absent, "banish hides the resident ticket immediately");
    // The disk lock is taken one statement before the writer check, so the banish can land on
    // either side of it: absent before, leaving after the marker write.
    assert!(matches!(
        result,
        Err(crate::follow::FollowError::Absent | crate::follow::FollowError::Leaving)
    ));
    while let Some(done) = tokio::time::timeout(Duration::from_secs(3), sessions.join_next())
        .await
        .expect("leave finishes")
    {
        done.unwrap();
    }
    assert!(matches!(
        table.ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    ));
    let crate::follow::FollowHome::Conversation(home) = stop_home else {
        unreachable!("a parsed transport has a conversation home")
    };
    assert!(
        store
            .snapshot_for_test(&home)
            .is_none_or(|snapshot| snapshot.follows.is_empty()),
        "the spawned leave removes the marker after the stalled write"
    );
}
