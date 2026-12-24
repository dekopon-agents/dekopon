use super::*;

fn slack_follow_conversation() -> crate::store::ConversationKey {
    crate::store::ConversationKey::of(
        &"scientist-slack".parse().unwrap(),
        &dekopon_broker_protocol::Conversation {
            kind: ConversationKind::Thread,
            container: None,
            id: "c0123abc".to_owned(),
            thread: Some("1700000000.000001".to_owned()),
        },
    )
}

#[tokio::test(flavor = "current_thread")]
async fn worked_follow_final_step_decline_warns_without_leaving_or_refreshing() {
    let directory = temporary();
    let journal_dir = temporary();
    let (capture, _guard) = capture_spans();
    let leaving: AvailableCapability = serde_json::from_value(json!({
        "provider": "dekopon-provider-follow",
        "capability": {
            "id": "dekopon-provider-follow.leave",
            "description": "Leave the followed conversation",
            "effect": "local-write", "risk": "Low",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false}
        }
    }))
    .expect("test-only provider declaration");
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper"), leaving],
                vec!["probe".into(), "follow".into()],
                BTreeMap::new(),
            ),
            upper_proposal("hi"),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            ResponseEnvelope::command_run(serde_json::from_value(json!({
                "outcome": "proposed", "capability": "dekopon-provider-follow.leave", "input": {}
            })).unwrap()),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call("probe upper --text hi; follow leave"),
        decline_reply(),
    ]);
    let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
    let store = durable_store(journal_dir.path());
    let table = Arc::new(crate::follow::FollowTable::restored(
        Some(Arc::clone(&store)),
        Vec::new(),
        SystemTime::now(),
    ));
    let mut route = route(model_config());
    route.follow = true;
    route.limits.max_steps = 2;
    let mut inbound = message("work and leave");
    inbound.message_id = MessageId::Follow("native-id".into(), 0);
    let key = crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        inbound.conversation.container.as_deref(),
        &inbound.conversation.key(),
    );
    let home = follow_home(&inbound);
    table
        .stay_and_write(
            &key,
            home.clone(),
            SystemTime::now() - Duration::from_secs(3600),
        )
        .unwrap();
    let crate::follow::FollowHome::Conversation(home) = home else {
        unreachable!("a parsed transport has a conversation home")
    };
    let persisted = |store: &crate::store::DurableStore| {
        store
            .snapshot_for_test(&home)
            .map(|snapshot| serde_json::to_value(snapshot.follows).unwrap())
    };
    let original = persisted(&store);
    runner.follow = Some(Arc::clone(&table));
    let driver = Arc::new(FarewellOrderDriver {
        table: Arc::clone(&table),
        key: key.clone(),
        delivered: Mutex::new(Vec::new()),
    });
    tokio::time::timeout(
        Duration::from_secs(5),
        run_session(
            Arc::new(runner),
            route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ),
    )
    .await
    .expect("follow session completes");
    {
        let delivered = driver.delivered.lock();
        assert!(
            matches!(delivered.as_slice(), [(text, crate::follow::FollowTicket::Active { .. })]
            if text == UNREPORTED_WORK_REPLY),
            "one fixed warning while the ticket is active: {delivered:?}"
        );
    }
    assert_eq!(
        persisted(&store),
        original,
        "a failed turn cannot refresh its ticket"
    );
    assert!(matches!(
        table.ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Active { .. }
    ));
    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("event", "gateway_session_failed"),
            ("error.type", "unreported-capability-work"),
        ],
    );
    assert_eq!(failed.len(), 1, "the worked turn remains failed");
    assert!(capture.records().iter().any(|record| matches!(record,
        dekopon_test_support::Record::Span { name: "gateway.message", .. }
        if record.field("outcome") == Some("failed"))));
    let mut requests = Vec::new();
    for _ in 0..3 {
        requests.push(
            tokio::time::timeout(Duration::from_secs(3), observed.recv())
                .await
                .expect("broker request arrives")
                .expect("broker request is recorded"),
        );
    }
    assert!(matches!(&requests[1].request, BrokerRequest::Run { word, .. } if word == "probe"));
    assert!(matches!(&requests[2].request, BrokerRequest::Run { word, .. } if word == "follow"));
    assert!(observed.try_recv().is_err());
}

struct FarewellOrderDriver {
    table: Arc<crate::follow::FollowTable>,
    key: String,
    delivered: Mutex<Vec<(String, crate::follow::FollowTicket)>>,
}

#[async_trait]
impl ChatDriver for FarewellOrderDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    async fn reply(
        &self,
        _target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        self.delivered
            .lock()
            .push((reply.text, self.table.ticket(&self.key, SystemTime::now())));
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn successful_leave_removes_the_ticket_only_after_the_farewell_is_delivered() {
    let directory = temporary();
    let journal_dir = temporary();
    let leaving: AvailableCapability = serde_json::from_value(json!({
        "provider": "dekopon-provider-follow",
        "capability": {
            "id": "dekopon-provider-follow.leave",
            "description": "Leave the followed conversation",
            "effect": "local-write", "risk": "Low",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false}
        }
    }))
    .expect("test-only provider declaration");
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
        ResponseEnvelope::capabilities(vec![leaving], vec!["follow".into()], BTreeMap::new()),
        ResponseEnvelope::command_run(serde_json::from_value(json!({
            "outcome": "proposed", "capability": "dekopon-provider-follow.leave", "input": {}
        })).unwrap()),
        ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
    ],
    )
    .await;
    let models = ModelScript::new([script_call("follow leave"), answer("Farewell.")]);
    let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    let mut route = route(model_config());
    route.follow = true;
    let mut inbound = message("leaving");
    inbound.message_id = MessageId::Follow("native-id".into(), 0);
    let key = crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        inbound.conversation.container.as_deref(),
        &inbound.conversation.key(),
    );
    table
        .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
        .unwrap();
    runner.follow = Some(Arc::clone(&table));
    let driver = Arc::new(FarewellOrderDriver {
        table: Arc::clone(&table),
        key: key.clone(),
        delivered: Mutex::new(Vec::new()),
    });
    tokio::time::timeout(
        Duration::from_secs(5),
        run_session(
            Arc::new(runner),
            route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ),
    )
    .await
    .expect("farewell session completes");
    {
        let delivered = driver.delivered.lock();
        assert!(
            matches!(delivered.as_slice(), [(text, crate::follow::FollowTicket::Active { .. })] if text == "Farewell."),
            "transport sees the farewell while the ticket still exists: {delivered:?}"
        );
    }
    assert_eq!(
        table.ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    );
    assert!(!journal_dir.path().join(format!("{key}.followed")).exists());
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(3), observed.recv())
            .await
            .unwrap()
            .unwrap()
            .request,
        BrokerRequest::Capabilities { .. }
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(3), observed.recv())
            .await
            .unwrap()
            .unwrap()
            .request,
        BrokerRequest::Run { .. }
    ));
    assert!(observed.try_recv().is_err());
}

#[tokio::test]
async fn sealing_one_private_speaker_ends_the_shared_follow_marker() {
    let directory = temporary();
    let journal_dir = temporary();
    let broker = ResolvedBroker {
        socket_path: directory.path().join("unused.sock"),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    let mut runner = journaled_runner(
        broker,
        Arc::new(ModelScript::new([answer("unused")])),
        journal_dir.path(),
    );
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    Arc::get_mut(&mut runner).unwrap().follow = Some(Arc::clone(&table));
    let mut route = route(model_config());
    route.follow = true;
    let first = message("hello");
    let mut second = message("hello from another speaker");
    second.subject =
        dekopon_core::AttestedSubject::one("drn:tel:number::16034700183".parse().expect("subject"))
            .unwrap();
    let key = crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        first.conversation.container.as_deref(),
        &first.conversation.key(),
    );
    table
        .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
        .unwrap();
    assert!(matches!(
        table.ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Active { .. }
    ));
    let private_key = ConversationKey::of(
        &route.agent,
        &route.transport,
        &second.conversation,
        Some(second.subject.name()),
    );
    assert!(crate::session::seal_conversation(&runner, &route, &second, &private_key).await);
    assert_eq!(
        table.ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    );
    assert!(!journal_dir.path().join(format!("{key}.followed")).exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_follow_mute_and_lapse_close_the_ticket_without_a_model_call() {
    let mentioned = format!("<@{BOT_USER}> mute");
    let escaped = format!("&lt;@{BOT_USER}&gt; mute");
    for (text, age, cause) in [
        ("mute", 0, Some("mute")),
        (mentioned.as_str(), 0, Some("mute")),
        (escaped.as_str(), 0, None),
        ("later", 86400, Some("lapse")),
    ] {
        let fixture = SlackFollowFixture::new().await;
        fixture
            .table
            .stay_and_write(
                &fixture.key,
                crate::follow::FollowHome::Memory,
                SystemTime::now() - Duration::from_secs(age),
            )
            .unwrap();
        let socket = spawn_socket_mock(vec![events_envelope(
            "signal",
            channel_message(
                "u8other",
                "1700000000.000002",
                Some("1700000000.000001"),
                text,
            ),
        )]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack(&http.base).with_generation(fixture.generation.clone());
        let identity = transport.connect().await.unwrap();
        let inbound = next_message(&mut transport).await;
        let (broker, _observed) = stub_broker(fixture.directory.path(), vec![]).await;
        let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 4)).unwrap();
        running.follow = Some(Arc::clone(&fixture.table));
        let gateway = crate::gateway::Gateway::new(
            Arc::new(running),
            Arc::clone(&fixture.routes),
            Arc::new(BTreeMap::from([("scientist-slack".into(), identity)])),
            Arc::default(),
            Arc::default(),
        );
        let mut sessions = tokio::task::JoinSet::new();
        let (capture, _guard) = capture_spans();
        gateway.dispatch(
            &mut sessions,
            &mut crate::follow::Debounce::default(),
            inbound,
        );
        while let Some(result) = sessions.join_next().await {
            result.unwrap();
        }
        let Some(cause) = cause else {
            assert!(matches!(
                fixture.table.ticket(&fixture.key, SystemTime::now()),
                crate::follow::FollowTicket::Active { .. }
            ));
            assert!(
                capture
                    .events_where("dekopon_gatewayd", &[("audit.event", "gateway.follow")])
                    .is_empty()
            );
            continue;
        };
        assert_eq!(
            fixture.table.ticket(&fixture.key, SystemTime::now()),
            crate::follow::FollowTicket::Absent
        );
        assert!(
            !fixture
                .directory
                .path()
                .join("journal")
                .join(format!("{}.followed", fixture.key))
                .exists()
        );
        let events = capture.events_where(
            "dekopon_gatewayd",
            &[("audit.event", "gateway.follow"), ("cause", cause)],
        );
        assert_eq!(events.len(), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_follow_human_thumbs_down_leaves_once_ignoring_bots_and_other_authors() {
    let before = tokio::time::Instant::now();
    let fixture = SlackFollowFixture::new().await;
    fixture
        .table
        .stay_and_write(
            &fixture.key,
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
        )
        .unwrap();
    let reaction = |user: &str, author: &str, name: &str| {
        json!({
            "type": "reaction_added", "user": user, "item_user": author, "reaction": name,
            "item": {"type": "message", "channel": "c0123abc", "ts": "1700000000.000100"}
        })
    };
    let socket = spawn_socket_mock(vec![
        events_envelope("other-author", reaction("u8other", "u9xyz", "-1")),
        events_envelope("bot", reaction("uotherbot", BOT_USER, "-1")),
        events_envelope("human", reaction("u8other", BOT_USER, "thumbsdown")),
        events_envelope("duplicate", reaction("u8other", BOT_USER, "-1")),
        events_envelope(
            "mention",
            app_mention(
                "u8other",
                "1700000000.000004",
                Some("1700000000.000001"),
                "<@u0botbot> return",
            ),
        ),
    ]);
    let standard = slack_handler(vec![socket.url.clone()]);
    let http = spawn_http_mock(move |path, body| match path {
        "/api/reactions.get?channel=c0123abc&timestamp=1700000000.000100" => {
            json!({"ok": true, "type": "message", "channel": "c0123abc", "message": {
                "user": BOT_USER, "ts": "1700000000.000100", "thread_ts": "1700000000.000001"
            }})
        }
        _ => standard(path, body),
    });
    let mut transport = slack(&http.base).with_generation(fixture.generation.clone());
    transport.connect().await.unwrap();
    let first = transport.next().await.unwrap();
    let second = transport.next().await.unwrap();
    for event in [&first, &second] {
        assert!(
            matches!(event, TransportEvent::FollowLeave { transport, conversation, .. }
            if transport == "scientist-slack" && conversation.key() == "c0123abc:1700000000.000001")
        );
    }
    let calls = http.calls();
    let lookups: Vec<_> = calls
        .iter()
        .filter_map(|(path, _)| path.strip_prefix("/api/users.info?user="))
        .collect();
    assert_eq!(lookups, ["uotherbot", "u8other", "u8other"]);
    assert!(http.headers().iter().any(|headers| {
        headers.starts_with(
            "GET /api/reactions.get?channel=c0123abc&timestamp=1700000000.000100 HTTP/",
        )
    }));
    let (broker, _observed) = stub_broker(fixture.directory.path(), vec![]).await;
    let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 4)).unwrap();
    running.follow = Some(Arc::clone(&fixture.table));
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    sender.send(first).await.unwrap();
    sender.send(second).await.unwrap();
    drop(sender);
    let (capture, _guard) = capture_spans();
    serve(
        Arc::new(running),
        Arc::clone(&fixture.routes),
        Arc::default(),
        Arc::default(),
        Arc::default(),
        receiver,
        std::future::pending(),
        Duration::from_secs(2),
    )
    .await;
    assert_eq!(
        fixture.table.ticket(&fixture.key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    );
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("audit.event", "gateway.follow"), ("cause", "reaction")]
            )
            .len(),
        1
    );
    let mention = next_message(&mut transport).await;
    assert_eq!(mention.addressed, Some(true));
    let answered = |asked| {
        fixture.table.stay(
            &fixture.key,
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
            0,
            crate::follow::StayBasis::Answer { asked },
        )
    };
    assert!(matches!(
        answered(before),
        Err(crate::follow::FollowError::Stopped)
    ));
    assert!(answered(mention.received_at).is_ok());
    assert_eq!(
        mention.subject,
        dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, "u8other").unwrap())
            .expect("one-form subject")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_successful_leave_releases_the_agent_thread_for_every_sender() {
    let directory = temporary();
    let leaving: AvailableCapability = serde_json::from_value(json!({
        "provider": "dekopon-provider-follow",
        "capability": {
            "id": "dekopon-provider-follow.leave",
            "description": "Leave the followed conversation",
            "effect": "local-write", "risk": "Low",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false}
        }
    }))
    .expect("test-only provider declaration");
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(vec![leaving], vec!["follow".into()], BTreeMap::new()),
            ResponseEnvelope::command_run(serde_json::from_value(json!({
                "outcome": "proposed", "capability": "dekopon-provider-follow.leave", "input": {}
            })).unwrap()),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
        ],
    )
    .await;
    let models = ModelScript::new([script_call("follow leave"), answer("Bye.")]);
    let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    let mut route = route(model_config());
    route.follow = true;
    let message = owned_slack_message("<@u0botbot> leave", false);
    let claim = message
        .thread_continuation
        .as_ref()
        .expect("Agent claim")
        .claim
        .clone();
    let key = crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        message.conversation.container.as_deref(),
        &message.conversation.key(),
    );
    table
        .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
        .unwrap();
    runner.follow = Some(Arc::clone(&table));
    let ownership = Arc::new(RecordingThreadOwnership::default());
    runner.thread_ownership.insert(
        "scientist-slack".to_owned(),
        Arc::clone(&ownership) as Arc<dyn ThreadOwnership>,
    );
    let driver = Arc::new(RecordingDriver::default());

    tokio::time::timeout(
        Duration::from_secs(5),
        run_session(
            Arc::new(runner),
            route,
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ),
    )
    .await
    .expect("leave session completes");

    assert_eq!(driver.replies(), ["Bye."]);
    assert_eq!(*ownership.claimed.lock(), std::slice::from_ref(&claim));
    assert_eq!(*ownership.released.lock(), [claim]);
    assert_eq!(
        table.ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn leaving_a_private_thread_without_an_invitation_revokes_the_sender_claim() {
    let directory = temporary();
    let leaving: AvailableCapability = serde_json::from_value(json!({
        "provider": "dekopon-provider-follow",
        "capability": {
            "id": "dekopon-provider-follow.leave",
            "description": "Leave the followed conversation",
            "effect": "local-write", "risk": "Low",
            "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false}
        }
    }))
    .expect("test-only provider declaration");
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(vec![leaving], vec!["follow".into()], BTreeMap::new()),
            ResponseEnvelope::command_run(serde_json::from_value(json!({
                "outcome": "proposed", "capability": "dekopon-provider-follow.leave", "input": {}
            })).unwrap()),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
        ],
    )
    .await;
    let models = ModelScript::new([script_call("follow leave"), answer("Bye.")]);
    let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    let mut route = route(model_config());
    route.follow = true;
    let mut message = owned_slack_message("<@u0botbot> answer once and leave", false);
    message.slack_private_follow = true;
    let claim = message
        .thread_continuation
        .as_ref()
        .expect("Agent claim")
        .claim
        .clone();
    let key = crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        message.conversation.container.as_deref(),
        &message.conversation.key(),
    );
    runner.follow = Some(Arc::clone(&table));
    let ownership = Arc::new(RecordingThreadOwnership::default());
    runner.thread_ownership.insert(
        "scientist-slack".to_owned(),
        Arc::clone(&ownership) as Arc<dyn ThreadOwnership>,
    );
    let driver = Arc::new(RecordingDriver::default());

    tokio::time::timeout(
        Duration::from_secs(5),
        run_session(
            Arc::new(runner),
            route,
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ),
    )
    .await
    .expect("leave session completes");

    assert_eq!(driver.replies(), ["Bye."]);
    assert_eq!(*ownership.claimed.lock(), std::slice::from_ref(&claim));
    assert_eq!(*ownership.revoked.lock(), [claim]);
    assert!(ownership.released.lock().is_empty());
    assert_eq!(
        table.ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn dispatch_racing_an_expiry_sweep_records_exactly_one_follow_leave() {
    let fixture = SlackFollowFixture::new().await;
    fixture
        .table
        .stay_and_write(
            &fixture.key,
            crate::follow::FollowHome::Conversation(slack_follow_conversation()),
            SystemTime::now() - Duration::from_secs(86400),
        )
        .unwrap();
    let (broker, _) = stub_broker(fixture.directory.path(), vec![]).await;
    let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 4)).unwrap();
    running.follow = Some(Arc::clone(&fixture.table));
    let gateway = crate::gateway::Gateway::new(
        Arc::new(running),
        Arc::clone(&fixture.routes),
        Arc::default(),
        Arc::default(),
        Arc::default(),
    );
    let (capture, _guard) = capture_spans();
    let (locked, ready) = tokio::sync::oneshot::channel();
    let (release, unblock) = std::sync::mpsc::sync_channel::<()>(1);
    let held = Arc::clone(&fixture.store);
    let blocker = tokio::task::spawn_blocking(move || {
        let _lock = held.hold_for_test();
        locked.send(()).unwrap();
        unblock
            .recv_timeout(Duration::from_secs(8))
            .expect("release journal I/O");
    });
    ready.await.unwrap();
    let sweeping = Arc::clone(&fixture.table);
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    let sweep = tokio::task::spawn_blocking(move || {
        tracing::dispatcher::with_default(&dispatch, || {
            sweeping.stay_and_write(
                &"f".repeat(64),
                crate::follow::FollowHome::Memory,
                SystemTime::now(),
            )
        })
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !fixture.table.sweeping_for_test() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the sweep collected the expired key and reached journal removal");
    let mut incoming = owned_slack_message("later", true);
    incoming.transport = "scientist-slack".to_owned();
    let mut sessions = tokio::task::JoinSet::new();
    gateway.dispatch(
        &mut sessions,
        &mut crate::follow::Debounce::default(),
        incoming,
    );
    assert_eq!(
        fixture.table.ticket(&fixture.key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    );
    release.send(()).unwrap();
    blocker.await.unwrap();
    sweep.await.unwrap().unwrap();
    while let Some(result) = sessions.join_next().await {
        result.unwrap();
    }
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("audit.event", "gateway.follow"), ("cause", "lapse")]
            )
            .len(),
        1
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn recall_then_dispatch_records_exactly_one_follow_leave() {
    let fixture = SlackFollowFixture::new().await;
    fixture
        .table
        .stay_and_write(
            &fixture.key,
            crate::follow::FollowHome::Memory,
            SystemTime::now() - Duration::from_secs(86400),
        )
        .unwrap();
    let (broker, _) = stub_broker(fixture.directory.path(), vec![]).await;
    let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 4)).unwrap();
    running.follow = Some(Arc::clone(&fixture.table));
    let gateway = crate::gateway::Gateway::new(
        Arc::new(running),
        Arc::clone(&fixture.routes),
        Arc::default(),
        Arc::default(),
        Arc::default(),
    );
    let (capture, _guard) = capture_spans();
    fixture
        .journal
        .maintain(&"e".repeat(64), SystemTime::now(), 1, &mut |_| {});
    assert_eq!(
        fixture.table.ticket(&fixture.key, SystemTime::now()),
        crate::follow::FollowTicket::Lapsed
    );
    let mut incoming = owned_slack_message("later", true);
    incoming.transport = "scientist-slack".to_owned();
    let mut sessions = tokio::task::JoinSet::new();
    gateway.dispatch(
        &mut sessions,
        &mut crate::follow::Debounce::default(),
        incoming,
    );
    assert_eq!(
        fixture.table.ticket(&fixture.key, SystemTime::now()),
        crate::follow::FollowTicket::Absent
    );
    while let Some(result) = sessions.join_next().await {
        result.unwrap();
    }
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[("audit.event", "gateway.follow"), ("cause", "lapse")]
            )
            .len(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn a_debounce_expiry_records_the_leave_on_the_originating_message_trace() {
    use opentelemetry::trace::{TraceContextExt as _, TracerProvider as _};
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;
    use tracing_subscriber::prelude::*;
    let (provider, exported) = exporting_provider();
    let _subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("follow-expiry-test")))
        .set_default();
    let fixture = SlackFollowFixture::new().await;
    fixture
        .table
        .stay_and_write(
            &fixture.key,
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
        )
        .unwrap();
    let (broker, _) = stub_broker(fixture.directory.path(), vec![]).await;
    let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 4)).unwrap();
    running.follow = Some(Arc::clone(&fixture.table));
    let received =
        crate::transport::receive_span(dekopon_broker_protocol::ChatTransportKind::Slack);
    let expected = received.context().span().span_context().clone();
    assert!(expected.is_valid());
    let mut incoming = owned_slack_message("later", true);
    incoming.transport = "scientist-slack".to_owned();
    incoming.thread_continuation = Some(slack_thread_continuation(false));
    incoming.receive_span = received.clone();
    let (sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 1);
    sender
        .send(TransportEvent::Message(Box::new(incoming)))
        .await
        .unwrap();
    let shutdown = async {
        while sender.capacity() != 1 {
            tokio::task::yield_now().await;
        }
        fixture
            .table
            .stay_and_write(
                &fixture.key,
                crate::follow::FollowHome::Memory,
                SystemTime::now() - Duration::from_secs(86400),
            )
            .unwrap();
        tokio::time::sleep(Duration::from_secs(31)).await;
        assert_eq!(
            fixture.table.ticket(&fixture.key, SystemTime::now()),
            crate::follow::FollowTicket::Absent
        );
    };
    serve(
        Arc::new(running),
        Arc::clone(&fixture.routes),
        Arc::default(),
        Arc::default(),
        Arc::default(),
        receiver,
        shutdown,
        Duration::from_secs(2),
    )
    .await;
    drop(received);
    provider.force_flush().unwrap();
    {
        let spans = exported.0.lock();
        let leaves: Vec<_> = spans
            .iter()
            .flat_map(|span| {
                span.events
                    .events
                    .iter()
                    .filter(|event| {
                        event.attributes.iter().any(|item| {
                            item.key.as_str() == "audit.event"
                                && item.value.to_string() == "gateway.follow"
                        })
                    })
                    .map(move |_| span.span_context.clone())
            })
            .collect();
        assert_eq!(leaves, [expected]);
    }
    provider.shutdown().unwrap();
}
