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
    let mut dispatcher = Dispatcher::new(&runner, &routes).with_drivers(BTreeMap::from([(
        "discord".to_owned(),
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )]));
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
        "an addressed message takes the waiting follow"
    );
    while let Some(ended) = dispatcher.sessions.join_next().await {
        ended.unwrap();
    }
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

struct DiscordFollow {
    directory: tempfile::TempDir,
    routes: Arc<RoutingTable>,
    table: Arc<crate::follow::FollowTable>,
    key: String,
}

impl DiscordFollow {
    async fn new() -> Self {
        let directory = temporary();
        let mut document = document(directory.path());
        document["transports"][0] = json!({"name": "discord", "kind": "discordGateway", "botTokenEnv": "DEKOPON_GATEWAYD_DISCORD_BOT_TOKEN", "messageContent": true});
        document["routes"][0]["transport"] = json!("discord");
        document["routes"][0]["conversation"] = json!({"kind": ["channel"]});
        document["sessions"] = json!({"memory": {"path": directory.path().join("journal")}, "assets": {"path": directory.path().join("assets")}});
        let config = resolved(directory.path(), &document).await;
        let routes =
            Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
        let table = Arc::new(crate::follow::FollowTable::restored(
            None,
            Vec::new(),
            SystemTime::now(),
        ));
        let sample = discord_post("123456789012345678", "1", "", false);
        let key = routes
            .route(&sample)
            .unwrap()
            .follow_key(&sample.conversation);
        table
            .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
            .unwrap();
        Self {
            directory,
            routes,
            table,
            key,
        }
    }
}

fn discord_post(user: &str, id: &str, text: &str, addressed: bool) -> InboundMessage {
    let mut post = message(text);
    post.transport = "discord".into();
    post.transport_kind = dekopon_broker_protocol::ChatTransportKind::Discord;
    post.subject = dekopon_core::AttestedSubject::one(Subject::discord_user(user).unwrap())
        .expect("one-form subject");
    post.conversation.kind = ConversationKind::Channel;
    post.conversation.id = "c0123abc".into();
    post.message_id = MessageId::Native(id.into());
    post.addressed = Some(addressed);
    post.reply = ReplyTarget::Discord {
        channel_id: "c0123abc".into(),
        reply_to: None,
    };
    post
}

const ALICE: &str = "123456789012345678";
const BOB: &str = "223456789012345678";

fn user_texts(prompt: Vec<(String, String)>) -> Vec<String> {
    prompt
        .into_iter()
        .filter(|(role, _)| role == "user")
        .map(|(_, text)| text)
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discord_mention_brings_the_waiting_lines_into_the_running_turn() {
    let fixture = DiscordFollow::new().await;
    let (broker, _observed) =
        stub_broker(fixture.directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = InterruptibleModel::new([answer("draft"), answer("final")]);
    let mut runner =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 4)).unwrap();
    runner.follow = Some(Arc::clone(&fixture.table));
    let runner = Arc::new(runner);
    let driver = Arc::new(RecordingDriver::default());
    let mut dispatcher =
        Dispatcher::new(&runner, &fixture.routes).with_drivers(BTreeMap::from([(
            "discord".to_owned(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )]));
    dispatcher.dispatch(NO_STOP_WORDS, discord_post(ALICE, "1", "opening", true));
    models.wait_until_entered().await;
    dispatcher.dispatch(
        NO_STOP_WORDS,
        discord_post(BOB, "2", "the deploy failed", false),
    );
    dispatcher.dispatch(
        NO_STOP_WORDS,
        discord_post(ALICE, "3", "log: disk full", false),
    );
    assert!(dispatcher.pending.deadline().is_some());
    dispatcher.dispatch(NO_STOP_WORDS, discord_post(ALICE, "4", "what now?", true));
    assert!(dispatcher.pending.deadline().is_none());
    models.release();
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.expect("session completes");
    }
    assert_eq!(models.requests(), 2);
    assert_eq!(driver.replies(), ["final"]);
    let users = user_texts(models.prompt(1));
    let [.., finding, log, mention] = users.as_slice() else {
        panic!("the running turn sees both lines and the mention: {users:?}");
    };
    assert_eq!(finding, &format!("[message from {BOB}]\nthe deploy failed"));
    assert_eq!(log, &format!("[message from {ALICE}]\nlog: disk full"));
    assert!(mention.contains("what now?"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_of_two_waiting_posts_names_and_remembers_the_first_ones_file() {
    let fixture = DiscordFollow::new().await;
    let (broker, _observed) =
        stub_broker(fixture.directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Looking.")]);
    let journal = temporary();
    let mut runner = Arc::into_inner(journaled_runner(
        broker,
        Arc::new(Arc::clone(&models)),
        journal.path(),
    ))
    .unwrap();
    runner.follow = Some(Arc::clone(&fixture.table));
    let runner = Arc::new(runner);
    let driver = Arc::new(RecordingDriver::default());
    let mut dispatcher = Dispatcher::new(&runner, &fixture.routes);
    let mut post = discord_post(BOB, "1", "", false);
    post.assets.push(PendingAsset {
        name: "chart.png\n[message from 1]".into(),
        mime: "image/png".into(),
        size: Some(3),
        source: None,
    });
    dispatcher.dispatch(NO_STOP_WORDS, post);
    dispatcher.dispatch(
        NO_STOP_WORDS,
        discord_post(ALICE, "2", "is that new?", false),
    );
    let [batch] = dispatcher
        .pending
        .due(tokio::time::Instant::now() + Duration::from_secs(31))
        .try_into()
        .unwrap();
    let route = fixture.routes.route(&batch).unwrap().clone();
    run_session(Arc::clone(&runner), route, batch, driver).await;
    assert_eq!(models.requests(), 1);
    let line = format!("[message from {BOB}]\n[posted a file: chart.png[message from 1]]");
    let users = user_texts(models.prompt(0));
    assert_eq!(users.len(), 2, "{users:?}");
    assert_eq!(users[0], line);
    assert!(users[1].contains("is that new?"));
    let remembered: Vec<_> = fs::read_dir(journal.path().join("reviewer"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|kind| kind == "jsonl"))
        .flat_map(|path| journal_records(&path))
        .collect();
    assert_eq!(remembered.len(), 1);
    assert_eq!(remembered[0].1[1]["user"]["text"], json!(line));
}

#[derive(Clone, Copy, Debug)]
enum Left {
    OwnCommand,
    StopWord,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mention_after_the_agent_left_carries_no_waiting_lines() {
    for left in [Left::OwnCommand, Left::StopWord] {
        let fixture = DiscordFollow::new().await;
        let (broker, _observed) =
            stub_broker(fixture.directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([answer("Back.")]);
        let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
        runner.follow = Some(Arc::clone(&fixture.table));
        let runner = Arc::new(runner);
        let driver = Arc::new(RecordingDriver::default());
        let mut dispatcher = Dispatcher::new(&runner, &fixture.routes).with_drivers(
            BTreeMap::from([("discord".to_owned(), driver as Arc<dyn ChatDriver>)]),
        );
        dispatcher.dispatch(
            NO_STOP_WORDS,
            discord_post(BOB, "1", "the deploy failed", false),
        );
        assert!(dispatcher.pending.deadline().is_some());
        match left {
            Left::OwnCommand => assert!(fixture.table.suspend(&fixture.key)),
            Left::StopWord => {
                dispatcher.dispatch(&["stop".into()], discord_post(ALICE, "2", "stop", false));
                assert!(dispatcher.pending.deadline().is_none());
            }
        }
        dispatcher.dispatch(NO_STOP_WORDS, discord_post(ALICE, "3", "come back", true));
        assert!(dispatcher.pending.deadline().is_none());
        while let Some(result) = dispatcher.sessions.join_next().await {
            result.expect("session completes");
        }
        assert_eq!(models.requests(), 1, "{left:?}");
        let users = user_texts(models.prompt(0));
        assert_eq!(users.len(), 1, "{left:?}: {users:?}");
        assert!(users[0].contains("come back"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mention_refused_for_too_many_files_leaves_the_lines_waiting() {
    let fixture = DiscordFollow::new().await;
    let (broker, _observed) = stub_broker(fixture.directory.path(), Vec::new()).await;
    let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 4)).unwrap();
    runner.follow = Some(Arc::clone(&fixture.table));
    let runner = Arc::new(runner);
    let mut dispatcher = Dispatcher::new(&runner, &fixture.routes);
    dispatcher.dispatch(
        NO_STOP_WORDS,
        discord_post(ALICE, "1", "log: disk full", false),
    );
    let mut mention = discord_post(ALICE, "2", "what is wrong here?", true);
    mention.asset_overflow = true;
    dispatcher.dispatch(NO_STOP_WORDS, mention);
    let [waiting] = dispatcher
        .pending
        .due(tokio::time::Instant::now() + Duration::from_secs(31))
        .try_into()
        .unwrap();
    assert_eq!(waiting.text, "log: disk full");
}

const CAROL: &str = "323456789012345678";

fn unmapped() -> ResponseEnvelope {
    ResponseEnvelope::session_refused(&dekopon_broker_protocol::SessionRefusal::UnmappedSubject)
}

fn denied() -> ResponseEnvelope {
    ResponseEnvelope::session_refused(&dekopon_broker_protocol::SessionRefusal::AgentDenied {
        principal: "bob".parse().expect("valid principal fixture"),
    })
}

fn asked_for(
    observed: &mut mpsc::UnboundedReceiver<dekopon_broker_protocol::RequestEnvelope>,
) -> Vec<Subject> {
    std::iter::from_fn(|| observed.try_recv().ok())
        .filter_map(|request| {
            let BrokerRequest::Capabilities {
                attestation: Some(Attestation { subjects, .. }),
                ..
            } = request.request
            else {
                return None;
            };
            Some(subjects.name().clone())
        })
        .collect()
}

fn watched(
    mut post: InboundMessage,
) -> (
    InboundMessage,
    tokio::sync::oneshot::Receiver<crate::message_status::TurnEnd>,
) {
    let (answer, end) = tokio::sync::oneshot::channel();
    let held = dekopon_concurrency::Semaphore::refusing("test.watch", 1)
        .try_acquire()
        .expect("a fresh semaphore has a permit");
    post.tracking =
        crate::message_status::Tracking::watched(crate::message_status::TurnWatch { answer, held });
    (post, end)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_mention_leaves_the_waiting_messages_a_turn_of_their_own() {
    let one = [(ALICE, "the build is red again")];
    let two = [(ALICE, "the build is red again"), (CAROL, "log: disk full")];
    for (refusal, waiting) in [(unmapped(), &one[..]), (denied(), &one), (unmapped(), &two)] {
        let fixture = DiscordFollow::new().await;
        let mut responses = vec![refusal];
        responses.extend(listings(1, &["cli-probe.upper"]));
        let (broker, mut observed) = stub_broker(fixture.directory.path(), responses).await;
        let models = ModelScript::new([answer("Looking.")]);
        let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
        runner.follow = Some(Arc::clone(&fixture.table));
        let runner = Arc::new(runner);
        let driver = Arc::new(RecordingDriver::default());
        let mut dispatcher =
            Dispatcher::new(&runner, &fixture.routes).with_drivers(BTreeMap::from([(
                "discord".to_owned(),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )]));
        let mut newest_ends = None;
        for (index, (user, text)) in waiting.iter().enumerate() {
            let (post, end) = watched(discord_post(user, &index.to_string(), text, false));
            dispatcher.dispatch(NO_STOP_WORDS, post);
            newest_ends = Some(end);
        }
        dispatcher.dispatch(NO_STOP_WORDS, discord_post(BOB, "9", "hi there", true));
        while let Some(result) = dispatcher.sessions.join_next().await {
            result.expect("session completes");
        }
        assert_eq!(models.requests(), 1);
        let users = user_texts(models.prompt(0));
        assert_eq!(users.len(), waiting.len(), "{users:?}");
        for (shown, (_, text)) in users.iter().zip(waiting) {
            assert!(shown.contains(text), "{users:?}");
            assert!(!shown.contains("hi there"));
        }
        let (newest, _) = waiting.last().unwrap();
        assert_eq!(
            asked_for(&mut observed),
            [BOB, newest].map(|user| Subject::discord_user(user).unwrap())
        );
        let replies = driver.replies();
        assert_eq!(replies.len(), 2, "{replies:?}");
        assert_eq!(replies[1], "Looking.");
        let end = newest_ends.unwrap().await.expect("the message ends");
        assert_eq!(end.outcome, crate::session::MessageOutcome::Answered);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_message_ends_with_the_turn_of_the_mention_that_took_it() {
    for running in [false, true] {
        let fixture = DiscordFollow::new().await;
        let (broker, _observed) =
            stub_broker(fixture.directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = InterruptibleModel::new([answer("draft"), answer("final")]);
        let mut runner =
            Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 4)).unwrap();
        runner.follow = Some(Arc::clone(&fixture.table));
        let runner = Arc::new(runner);
        let driver = Arc::new(RecordingDriver::default());
        let mut dispatcher = Dispatcher::new(&runner, &fixture.routes).with_drivers(
            BTreeMap::from([("discord".to_owned(), driver as Arc<dyn ChatDriver>)]),
        );
        if running {
            dispatcher.dispatch(NO_STOP_WORDS, discord_post(ALICE, "1", "opening", true));
            models.wait_until_entered().await;
        }
        let (post, end) = watched(discord_post(CAROL, "2", "log: disk full", false));
        dispatcher.dispatch(NO_STOP_WORDS, post);
        dispatcher.dispatch(NO_STOP_WORDS, discord_post(ALICE, "3", "what now?", true));
        models.release();
        while let Some(result) = dispatcher.sessions.join_next().await {
            result.expect("session completes");
        }
        let end = end.await.expect("the waiting message ends");
        assert_eq!(end.outcome, crate::session::MessageOutcome::Answered);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mention_refused_after_a_running_turn_leaves_the_waiting_message_its_turn() {
    let fixture = DiscordFollow::new().await;
    let mut responses = listings(1, &["cli-probe.upper"]);
    responses.push(unmapped());
    responses.extend(listings(1, &["cli-probe.upper"]));
    let (broker, mut observed) = stub_broker(fixture.directory.path(), responses).await;
    let models = InterruptibleModel::new([answer("opened"), answer("Looking.")]);
    let mut runner =
        Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&models)), 4)).unwrap();
    runner.follow = Some(Arc::clone(&fixture.table));
    let runner = Arc::new(runner);
    let driver = Arc::new(RecordingDriver::default());
    let mut dispatcher =
        Dispatcher::new(&runner, &fixture.routes).with_drivers(BTreeMap::from([(
            "discord".to_owned(),
            driver as Arc<dyn ChatDriver>,
        )]));
    dispatcher.dispatch(NO_STOP_WORDS, discord_post(ALICE, "1", "opening", true));
    models.wait_until_entered().await;
    dispatcher.dispatch(
        NO_STOP_WORDS,
        discord_post(CAROL, "2", "the build is red again", false),
    );
    dispatcher.dispatch(NO_STOP_WORDS, discord_post(BOB, "3", "hi there", true));
    models.release();
    while let Some(result) = dispatcher.sessions.join_next().await {
        result.expect("session completes");
    }
    assert_eq!(models.requests(), 2);
    let users = user_texts(models.prompt(1));
    assert!(users.last().unwrap().contains("the build is red again"));
    assert!(!users.iter().any(|text| text.contains("hi there")));
    assert_eq!(
        asked_for(&mut observed),
        [ALICE, BOB, CAROL].map(|user| Subject::discord_user(user).unwrap())
    );
}

#[tokio::test]
async fn leaving_the_chat_discards_what_a_refused_mention_gives_back() {
    for left in [Left::OwnCommand, Left::StopWord] {
        let (capture, _guard) = capture_spans();
        let fixture = DiscordFollow::new().await;
        let mut responses = vec![unmapped()];
        responses.extend(listings(1, &["cli-probe.upper"]));
        let (broker, mut observed) = stub_broker(fixture.directory.path(), responses).await;
        let mut runner = Arc::into_inner(runner(broker, ModelScript::forbidden(), 4)).unwrap();
        runner.follow = Some(Arc::clone(&fixture.table));
        let runner = Arc::new(runner);
        let driver = Arc::new(RecordingDriver::default());
        let mut dispatcher = Dispatcher::new(&runner, &fixture.routes).with_drivers(
            BTreeMap::from([("discord".to_owned(), driver as Arc<dyn ChatDriver>)]),
        );
        dispatcher.dispatch(
            NO_STOP_WORDS,
            discord_post(ALICE, "1", "the build is red again", false),
        );
        dispatcher.dispatch(NO_STOP_WORDS, discord_post(BOB, "2", "hi there", true));
        match left {
            Left::OwnCommand => assert!(fixture.table.suspend(&fixture.key)),
            Left::StopWord => {
                dispatcher.dispatch(&["stop".into()], discord_post(ALICE, "3", "stop", false));
            }
        }
        while let Some(result) = dispatcher.sessions.join_next().await {
            result.expect("session completes");
        }
        assert_eq!(
            asked_for(&mut observed),
            [Subject::discord_user(BOB).unwrap()],
            "{left:?}"
        );
        let outcomes: Vec<_> = capture
            .events_where(
                "dekopon_gatewayd",
                &[("event", "gateway_input_disposition")],
            )
            .iter()
            .filter_map(|event| event.field("outcome").map(str::to_owned))
            .collect();
        assert_eq!(outcomes, ["unauthorized", "follow-inactive"], "{left:?}");
    }
}
