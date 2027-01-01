use super::*;

type Saved<'a> = &'a dyn Fn(&WakeStore);

const AFTER: Duration = Duration::from_millis(700);

fn save(directory: &Path, schedule: impl FnOnce(&WakeStore)) {
    let acquired = acquire(&directory.join("state").join("state.sqlite"));
    schedule(&restored(&acquired, SystemTime::now()).0);
}

fn routed_to(directory: &Path, agent: &str) -> Value {
    let mut input = room_document(directory);
    input["routes"]["/slack/dev"]["agent"] = json!(agent);
    input["routes"]["/slack/dev"]["memory"] = json!({"mode": "persistent", "summaries": "off"});
    input
}

fn reader_dm(directory: &Path) -> Value {
    let mut document = routed_to(directory, "reviewer");
    document["routes"] = json!({"/slack/dev/dm/reader": document["routes"]["/slack/dev"]});
    document["routes"]["/slack/dev/dm/reader"]["id"] = json!("u9xyz");
    document
}

fn comment_in_dm() -> InboundMessage {
    let mut message = owned_slack_message("remind me", false);
    message.transport = "dev".into();
    message.conversation.kind = ConversationKind::DirectMessage;
    message.conversation.id = "d0123abc".into();
    message.conversation.thread = None;
    message.thread_continuation = None;
    message.reply = ReplyTarget::Slack {
        channel: message.conversation.id.clone(),
        thread_ts: None,
    };
    message.comment = Some(Box::new(dekopon_broker_protocol::CommentOrigin {
        destination: message.subject,
        principal: "writer".parse().unwrap(),
        target: subscriptions::subscription_target("acme/widget", 17),
    }));
    message.subject = dekopon_core::AttestedSubject::github_user("orchard", 42).unwrap();
    message
}

async fn restart(
    directory: tempfile::TempDir,
    document: Value,
    broker: ResolvedBroker,
    models: &Arc<ModelScript>,
) -> Room {
    let config = resolved(directory.path(), &document).await;
    let routes = RoutingTable::bind(&config, &reviewer_and_planner()).unwrap();
    restore_room(directory, document, broker, models, &config, &routes).await
}

async fn restore_room(
    directory: tempfile::TempDir,
    document: Value,
    broker: ResolvedBroker,
    models: &Arc<ModelScript>,
    config: &crate::ResolvedConfig,
    routes: &RoutingTable,
) -> Room {
    let (durable, _, saved) = crate::acquire_store(config, routes).await.unwrap();
    let durable = durable.unwrap();
    let wakes = WakeStore::restored(
        Some(&durable),
        saved.wakes,
        saved.reserved,
        saved.jobs,
        bounds(),
    );
    let runner = runner_with(broker, Arc::new(Arc::clone(models)), 4);
    Room::holding((directory, document), durable, wakes, runner, 16)
}

fn personal(kind: ConversationKind) -> Anchor {
    let mut inbound = owned_slack_message("remind me", false);
    inbound.transport = "dev".to_owned();
    inbound.conversation.kind = kind;
    Anchor::from_inbound(&inbound, &journal_route()).unwrap()
}

fn later(store: &WakeStore, anchor: Anchor) {
    let after = Schedule::Once { after: AFTER };
    store
        .register(anchor, "standup".to_owned(), SystemTime::now(), after)
        .unwrap();
}

fn denied() -> ResponseEnvelope {
    ResponseEnvelope::invocation(
        record_result(InvocationOutcome::Denied, Some("not granted")),
        vec![],
        vec![],
        vec![],
    )
}

#[tokio::test]
async fn a_watch_without_history_remembers_runs_and_owes_only_the_failed_post_across_restarts() {
    let directory = temporary();
    save(directory.path(), |store| {
        let anchor =
            Anchor::from_inbound(&wakes::slack_message("follow"), &route(model_config())).unwrap();
        let now = SystemTime::now();
        subscriptions::follow(store, anchor, now);
        store.hear(&subscriptions::finished(1, 1), now).unwrap();
    });
    let broker = broker_back(directory.path(), Vec::new());
    let mut document = room_document(directory.path());
    document["routes"]["/slack/dev"]["memory"] = json!({"mode":"oneShot"});
    let models = ModelScript::new([answer("checked"), answer("closed")]);
    let mut room = restart(directory, document.clone(), broker, &models).await;
    let serving = room.serve().await;
    room.posted_once_and_settled(&["checked"]).await;
    serving.stop().await;
    let row = &wakes::stored_wakes(&room.store)[0];
    assert!(row.get("pending").is_none());
    assert_eq!(row["kind"]["heard"], json!([{"id":1,"attempt":1}]));
    assert!(!row.to_string().contains("ci.yml"));

    let directory = room.into_directory();
    let broker = socket(directory.path());
    let mut room = restart(directory, document.clone(), broker, &models).await;
    let now = SystemTime::now();
    assert!(room.store.follows(&subscriptions::finished(2, 1), now));
    room.store
        .hear(&subscriptions::finished(1, 1), now)
        .unwrap();
    assert!(room.store.take_due(now).unwrap().fired.is_empty());
    let closing = subscriptions::report(crate::pr_subscription::News::Closed { merged: true });
    room.store.hear(&closing, now).unwrap();
    room.chat.refusals.store(usize::MAX, Ordering::SeqCst);
    let serving = room.serve().await;
    room.offered(4).await;
    serving.stop().await;
    assert_eq!(models.requests(), 2);
    let prompt = models.prompt(1);
    assert!(prompt.iter().all(|(_, line)| !line.contains("ci.yml")));
    assert!(prompt.last().unwrap().1.contains("It was merged"));

    let directory = room.into_directory();
    let broker = socket(directory.path());
    let mut room = restart(directory, document, broker, &models).await;
    let serving = room.serve().await;
    room.posted_once_and_settled(&["Reminder: say how it went\n\nI couldn't deliver my answer."])
        .await;
    serving.stop().await;
    assert_eq!(models.requests(), 2);
    assert!(wakes::stored_wakes(&room.store).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_whose_chat_got_another_agent_posts_its_note_when_due_and_starts_no_turn() {
    for anchor in [
        anchor(),
        Anchor::from_inbound(&comment_in_dm(), &journal_route()).unwrap(),
        channel_anchor(),
        personal(ConversationKind::Thread),
        personal(ConversationKind::Channel),
        personal(ConversationKind::GroupDirectMessage),
    ] {
        let directory = temporary();
        save(directory.path(), |store| later(store, anchor));
        let broker = broker_back(directory.path(), Vec::new());
        let document = routed_to(directory.path(), "planner");
        let models = ModelScript::forbidden();
        let mut room = restart(directory, document, broker, &models).await;
        let due = room.store.next_at().expect("the reminder waits");
        let serving = room.serve().await;
        room.until(|| !room.chat.posted().is_empty()).await;
        assert!(SystemTime::now() >= due);
        room.posted_once_and_settled(&["Reminder set before this chat got another agent: standup"])
            .await;
        assert_eq!(models.requests(), 0);
        assert!(wakes::stored_wakes(&room.store).is_empty());
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_whose_agent_has_the_chat_again_before_it_is_due_starts_that_agents_turn() {
    let directory = temporary();
    save(directory.path(), |store| {
        store
            .register(
                anchor(),
                "standup".to_owned(),
                SystemTime::now(),
                Schedule::Once { after: DAY },
            )
            .unwrap();
    });
    let document = routed_to(directory.path(), "planner");
    let broker = socket(directory.path());
    let models = ModelScript::forbidden();
    let mut room = restart(directory, document, broker, &models).await;
    let serving = room.serve().await;
    serving.stop().await;
    assert!(room.chat.posted().is_empty());

    let directory = room.into_directory();
    let document = routed_to(directory.path(), "reviewer");
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::new([answer("standup now"), answer("twice")]);
    let mut room = restart(directory, document, broker, &models).await;
    drop(room.store.take_due(SystemTime::now() + DAY * 2).unwrap());
    let serving = room.serve().await;
    room.posted_once_and_settled(&["standup now"]).await;
    assert_eq!(models.requests(), 1);
    serving.stop().await;
}

fn repeat(store: &WakeStore) {
    store
        .register(
            anchor(),
            "drink water".to_owned(),
            Room::past() - DAY,
            Schedule::Repeat {
                probe: None,
                first: None,
                every_seconds: std::num::NonZeroU32::new(86_400).unwrap(),
            },
        )
        .unwrap();
}

fn owe(store: &WakeStore) {
    let delivery = store.take_due(SystemTime::now()).unwrap().fired.remove(0);
    let owed = DeliveryDisposition::Unposted("Reminder: owed".to_owned());
    delivery.ticket.settle(owed).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wake_that_cannot_go_on_under_another_agent_posts_once_at_the_start() {
    let watched = |store: &WakeStore| {
        watch(store, "echo ready");
    };
    let fired_watch = |store: &WakeStore| {
        watch(store, "echo ready");
        let tick = store.take_due(SystemTime::now()).unwrap().ticks.remove(0);
        let verdict = Verdict::Fire {
            output: "build is green".to_owned(),
        };
        drop(tick.resolve(store, verdict, SystemTime::now()).unwrap());
    };
    let found = |store: &WakeStore| {
        let schedule = posts::every_minute("echo ready");
        posts::found(store, anchor(), schedule, "build is green");
    };
    let daily = |store: &WakeStore| {
        store
            .register(
                channel_anchor(),
                "open reviews".to_owned(),
                SystemTime::now(),
                Schedule::Watch {
                    probe: Probe::scripted_for_test("echo changed").into_digest(),
                    every: DAY,
                    until: DAY * 3,
                },
            )
            .unwrap();
    };
    let owed_reminder = |store: &WakeStore| {
        once(store, anchor(), "call mom", Room::past());
        owe(store);
    };
    let owed_repeat = |store: &WakeStore| {
        repeat(store);
        owe(store);
    };
    let waiting_news = |store: &WakeStore| {
        let now = SystemTime::now();
        subscriptions::follow(store, anchor(), now);
        store.hear(&subscriptions::finished(1, 1), now).unwrap();
    };
    let news = format!(
        "This GitHub watch has ended because this chat got another agent: say how it went\n\n- https://github.com/acme/widget/pull/17: ci.yml #1 finished: failure on commit {} (run id 1)",
        "a".repeat(40)
    );
    let cases: [(Saved, &str); 8] = [
        (&waiting_news, &news),
        (
            &watched,
            "This watch has ended because this chat got another agent: tell me",
        ),
        (
            &fired_watch,
            "Reminder set before this chat got another agent: tell me\n\nbuild is green",
        ),
        (
            &found,
            "It answers again.\n\nbuild is green\n\nThis reminder repeated, and has ended because this chat got another agent.",
        ),
        (
            &repeat,
            "This reminder repeated, and has ended because this chat got another agent: drink water",
        ),
        (
            &daily,
            "This daily digest has ended because this chat got another agent: open reviews",
        ),
        (&owed_reminder, "Reminder: owed"),
        (
            &owed_repeat,
            "Reminder: owed\n\nThis reminder repeated, and has ended because this chat got another agent.",
        ),
    ];
    for (schedule, told) in cases {
        let directory = temporary();
        save(directory.path(), schedule);
        let broker = broker_back(directory.path(), Vec::new());
        let document = routed_to(directory.path(), "planner");
        let models = ModelScript::forbidden();
        let mut room = restart(directory, document, broker, &models).await;
        let serving = room.serve().await;
        room.posted_once_and_settled(&[told]).await;
        assert_eq!(models.requests(), 0);
        assert!(wakes::stored_wakes(&room.store).is_empty());
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_finding_is_one_message_under_another_agent_and_a_repeats_ending_is_kept() {
    let ended = "\n\nThis reminder repeated, and has ended because this chat got another agent.";
    for (repeats, ending) in [(false, "x"), (true, ended)] {
        let directory = temporary();
        save(directory.path(), |store| {
            let schedule = if repeats {
                posts::every_minute("exit 1")
            } else {
                posts::until_ready("exit 1")
            };
            posts::found(store, anchor(), schedule, &"x".repeat(4096));
        });
        let broker = broker_back(directory.path(), Vec::new());
        let document = routed_to(directory.path(), "planner");
        let mut room = restart(directory, document, broker, &ModelScript::forbidden()).await;
        let serving = room.serve().await;
        room.until(|| !room.chat.posted().is_empty()).await;
        let posted = room.chat.posted().remove(0);
        room.posted_once_and_settled(&[&posted]).await;
        assert!(posted.len() <= 4096, "{}", posted.len());
        assert!(posted.starts_with("It answers again.\n\nx"), "{posted}");
        assert_eq!(posted.matches("truncated by the gateway").count(), 1);
        assert!(posted.ends_with(ending), "{posted}");
        serving.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_settled_closing_post_ends_the_original_schedule() {
    let Some((guard, logs, _)) = traces::capture() else {
        return;
    };
    let watched = |store: &WakeStore| {
        watch(store, "echo ready");
    };
    let pending = |store: &WakeStore| {
        repeat(store);
        owe(store);
    };
    let cases: [(Saved, &str, usize); 3] = [
        (&repeat, "repeat", 0),
        (&watched, "watch", 1),
        (&pending, "repeat", 1),
    ];
    for (schedule, kind, refusals) in cases {
        let directory = temporary();
        save(directory.path(), schedule);
        let broker = broker_back(directory.path(), Vec::new());
        let document = routed_to(directory.path(), "planner");
        let mut room = restart(directory, document, broker, &ModelScript::forbidden()).await;
        let row = &wakes::stored_wakes(&room.store)[0];
        room.chat.refusals.store(refusals, Ordering::SeqCst);
        let serving = room.serve().await;
        room.until(|| wakes::stored_wakes(&room.store).is_empty())
            .await;
        serving.stop().await;
        assert_eq!(room.chat.posted().len(), 1);
        let mut expected = vec![("created", None)];
        let due = if let Some(pending) = row.get("pending") {
            expected.push(("triggered", Some("due")));
            &pending["due"]["atMs"]
        } else {
            &row["nextAtMs"]
        };
        expected.push(("ended", Some("agent-changed")));
        let records = logs.history(kind, &expected);
        assert_eq!(
            traces::field(records.last().unwrap(), "wake.due_unix_ms"),
            Some(&due.as_i64().unwrap().into())
        );
    }
    guard.shutdown().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ending_that_never_reached_the_chat_is_undone_when_its_agent_is_back() {
    let Some((guard, logs, _)) = traces::capture() else {
        return;
    };
    let directory = temporary();
    save(directory.path(), |store| {
        watch(store, "exit 3");
    });
    let broker = broker_back(directory.path(), Vec::new());
    let document = routed_to(directory.path(), "planner");
    let mut room = restart(directory, document, broker, &ModelScript::forbidden()).await;
    room.chat.refusals.store(usize::MAX, Ordering::SeqCst);
    let serving = room.serve().await;
    room.until(|| room.chat.refusals.load(Ordering::SeqCst) < usize::MAX - 2)
        .await;
    serving.stop().await;

    let directory = room.into_directory();
    let document = routed_to(directory.path(), "reviewer");
    fs::remove_file(directory.path().join("broker.sock")).unwrap();
    let broker = broker_back(directory.path(), Vec::new());
    let models = ModelScript::new([answer("it broke"), answer("twice")]);
    let mut room = restart(directory, document, broker, &models).await;
    let serving = room.serve().await;
    room.posted_once_and_settled(&["it broke"]).await;
    let (_, fired) = models.prompt(0).pop().unwrap();
    assert!(fired.contains("exited 3"), "{fired}");
    serving.stop().await;
    guard.shutdown().unwrap();
    logs.history(
        "watch",
        &[
            ("created", None),
            ("triggered", Some("check-failed")),
            ("started", None),
        ],
    );
}

fn writer_claim(request: RequestEnvelope, message: &InboundMessage) -> Attestation {
    let BrokerRequest::Capabilities {
        attestation: Some(claim),
        ..
    } = request.request
    else {
        panic!("expected a writer claim");
    };
    assert_eq!(claim.subjects, message.subject);
    assert_eq!(claim.comment, message.comment);
    assert_eq!(claim.agent.as_str(), "reviewer");
    let scope = claim.scope.as_ref().unwrap();
    assert_eq!(scope.trigger, Trigger::Wake);
    assert_eq!(scope.transport.as_str(), message.transport);
    assert_eq!(scope.conversation, message.conversation);
    claim
}

#[tokio::test]
async fn a_comment_reminder_runs_as_the_writer_in_the_readers_dm_with_or_without_restart() {
    let message = comment_in_dm();
    for interrupted in [false, true] {
        let directory = temporary();
        let document = reader_dm(directory.path());
        let writer = slack_room_journal::mapped("writer", "gateway-actions.deliver-wake");
        let allowed = ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]);
        let (broker, mut observed) = stub_broker(directory.path(), vec![writer, allowed]).await;
        let models = ModelScript::new([answer("standup now")]);
        let mut room = restart(directory, document.clone(), broker.clone(), &models).await;
        later(
            &room.store,
            Anchor::from_inbound(&message, &journal_route()).unwrap(),
        );
        if interrupted {
            let (capture, _guard) = capture_spans();
            room = restart(
                room.into_directory(),
                document.clone(),
                broker.clone(),
                &models,
            )
            .await;
            let skipped = capture.events_where(
                "dekopon_gatewayd",
                &[("message", "gateway.wake.restore.skipped")],
            );
            assert!(skipped.is_empty(), "{skipped:?}");
            let restored = [
                ("message", "gateway.store.restored"),
                ("store.wakes", "1"),
                ("store.skipped", "0"),
            ];
            assert_eq!(capture.events_where("dekopon_gatewayd", &restored).len(), 1);
        }
        let serving = room.serve().await;
        room.posted_once_and_settled(&["standup now"]).await;
        serving.stop().await;
        assert_eq!(room.chat.posted.lock()[0].0, message.reply);
        assert!(wakes::stored_wakes(&room.store).is_empty());
        let mut opening = writer_claim(observed.try_recv().unwrap(), &message);
        let BrokerRequest::Invoke {
            attestation: Some(claim),
            invocation,
            ..
        } = observed.try_recv().unwrap().request
        else {
            panic!("expected attested delivery");
        };
        assert_eq!(
            invocation.capability.as_str(),
            "gateway-actions.deliver-wake"
        );
        opening.invocation = Some(invocation.id);
        assert_eq!(claim, opening);

        let mut settled = restart(room.into_directory(), document, broker, &models).await;
        assert!(settled.store.next_at().is_none());
        let serving = settled.serve().await;
        settled.posted_once_and_settled(&[]).await;
        serving.stop().await;
        assert_eq!(models.requests(), 1);
    }
}

#[tokio::test]
async fn a_restored_comment_reminder_stays_silent_when_the_writer_no_longer_resolves() {
    let directory = temporary();
    let message = comment_in_dm();
    save(directory.path(), |store| {
        let anchor = Anchor::from_inbound(&message, &journal_route()).unwrap();
        once(store, anchor, "standup", Room::past());
    });
    let refused =
        ResponseEnvelope::session_refused(&dekopon_broker_protocol::SessionRefusal::Other);
    let (broker, mut observed) = stub_broker(directory.path(), vec![refused]).await;
    let document = reader_dm(directory.path());
    let models = ModelScript::forbidden();
    let (capture, _guard) = capture_spans();
    let mut room = restart(directory, document, broker, &models).await;
    assert!(room.store.next_at().is_some());
    let serving = room.serve().await;
    room.until(|| wakes::stored_wakes(&room.store).is_empty())
        .await;
    room.posted_once_and_settled(&[]).await;
    serving.stop().await;
    writer_claim(observed.try_recv().unwrap(), &message);
    let rejected = [
        ("message", "gateway.turn.rejected"),
        ("reason", "comment-delivery-attestation-refused"),
    ];
    assert_eq!(capture.events_where("dekopon_gatewayd", &rejected).len(), 1);
    assert_eq!(models.requests(), 0);
}

#[tokio::test]
async fn a_reminder_whose_person_has_no_route_there_is_named_in_the_log_and_not_posted() {
    for anchor in [
        anchor(),
        Anchor::from_inbound(&comment_in_dm(), &journal_route()).unwrap(),
    ] {
        let directory = temporary();
        save(directory.path(), |store| {
            once(store, anchor, "call mom", Room::past());
        });
        let broker = broker_back(directory.path(), Vec::new());
        let mut document = reader_dm(directory.path());
        document["routes"]["/slack/dev/dm/reader"]["id"] = json!("u8xyz");
        let (capture, _guard) = capture_spans();
        let mut room = restart(directory, document, broker, &ModelScript::forbidden()).await;
        let parent: dekopon_broker_protocol::TraceParent = serde_json::from_value(
            wakes::stored_wakes(&room.store)[0]["anchor"]["scheduledIn"].clone(),
        )
        .unwrap();
        let trace_id = parent.trace().to_string();
        let named = [
            ("message", "gateway.wake.restore.skipped"),
            ("wake.schedule.trace_id", trace_id.as_str()),
            ("error.type", "no-route"),
            ("wake.id", "1"),
        ];
        assert_eq!(capture.events_where("dekopon_gatewayd", &named).len(), 1);
        let counted = [
            ("message", "gateway.store.restored"),
            ("store.skipped", "1"),
        ];
        assert_eq!(capture.events_where("dekopon_gatewayd", &counted).len(), 1);
        let serving = room.serve().await;
        room.posted_once_and_settled(&[]).await;
        assert_eq!(wakes::stored_wakes(&room.store).len(), 1);
        serving.stop().await;
    }
}

#[tokio::test]
async fn a_reminder_the_new_agent_may_not_deliver_is_named_in_the_log() {
    let directory = temporary();
    save(directory.path(), |store| {
        once(store, anchor(), "call mom", Room::past());
    });
    let broker = broker_back(
        directory.path(),
        vec![("gateway-actions.deliver-wake", denied())],
    );
    let document = routed_to(directory.path(), "planner");
    let (capture, _guard) = capture_spans();
    let mut room = restart(directory, document, broker, &ModelScript::forbidden()).await;
    let counted = [
        ("message", "gateway.store.restored"),
        ("store.skipped", "0"),
    ];
    assert_eq!(capture.events_where("dekopon_gatewayd", &counted).len(), 1);
    let serving = room.serve().await;
    room.until(|| wakes::stored_wakes(&room.store).is_empty())
        .await;
    room.posted_once_and_settled(&[]).await;
    let named = [
        ("message", "gateway.wake.refused"),
        ("agent", "planner"),
        ("wake.id", "1"),
    ];
    assert_eq!(capture.events_where("dekopon_gatewayd", &named).len(), 1);
    serving.stop().await;
}

pub(super) async fn with_settings(
    directory: tempfile::TempDir,
    broker: ResolvedBroker,
    models: &Arc<ModelScript>,
    enabled: bool,
) -> (Room, Gateway) {
    write_source(
        directory.path().join("dekopon.yaml"),
        catalog_text(enabled, Some("reasoning")),
    );
    let mut document = routed_to(directory.path(), "reviewer");
    document["broker"]["serverUid"] = json!(crate::current_uid());
    let config = resolved(directory.path(), &document).await;
    let routes = active_routes(&config);
    let mut room = restore_room(directory, document, broker, models, &config, &routes).await;
    room.remembers();
    Arc::get_mut(&mut room.runner).unwrap().running =
        crate::session::Folder::new(Some(Arc::clone(&room.durable)));
    let cut = Serving::recover(&room.runner, &routes);
    let path = config.source.clone();
    let candidate = crate::Candidate {
        sources: gateway_sources(&config).await,
        config,
        routes,
        files: Vec::new(),
        prepared: None,
    };
    let driver = Arc::clone(&room.chat) as Arc<dyn ChatDriver>;
    let gateway = reloading_gateway(
        Arc::clone(&room.runner),
        path,
        candidate,
        BTreeMap::from([("dev".to_owned(), driver)]),
    )
    .with_durable(None, None, room.replay.take())
    .with_cut_turns(cut);
    (room, gateway)
}

pub(super) fn set_enabled(room: &Room, enabled: bool) {
    publish_file(
        &room.directory.path().join("dekopon.yaml"),
        catalog_text(enabled, Some("reasoning")).as_bytes(),
    );
}

async fn waiting(room: &Room, original: &Value, models: &ModelScript, serving: &Serving) {
    serving.send(wakes::slack_message("here")).await;
    room.until(|| {
        wakes::stored_wakes(&room.store)
            .first()
            .is_some_and(|row| row["kind"]["state"] == "waitingForAgent")
    })
    .await;
    let (capture, _guard) = capture_spans();
    let at = original_due(original);
    for count in 1..=2 {
        assert!(room.store.next_at().is_none());
        assert!(due(&room.store, SystemTime::now() + DAY).is_empty());
        assert!(
            std::process::Command::new("kill")
                .args(["-USR1", &std::process::id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        wait_for_events(
            &capture,
            &[
                ("message", "gateway.reminder.waiting.count"),
                ("wake.count", "1"),
            ],
            count,
        )
        .await;
    }
    let entries = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("message", "gateway.reminder.waiting"),
            ("wake.id", "1"),
            ("agent", "reviewer"),
            ("reason", "agent-disabled"),
            ("due", &humantime::format_rfc3339_millis(at).to_string()),
        ],
    );
    assert_eq!(entries.len(), 2);
    assert!(!format!("{entries:?}").contains("standup"));
    let rows = wakes::stored_wakes(&room.store);
    assert_eq!(rows.len(), 1);
    for field in ["id", "anchor", "note", "nextAtMs", "pending"] {
        assert_eq!(rows[0][field], original[field]);
    }
    assert!(room.chat.posted().is_empty());
    assert_eq!(models.requests(), 0);
}

fn original_due(row: &Value) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_millis(row["nextAtMs"].as_u64().unwrap())
}

#[tokio::test]
async fn a_disabled_reminder_resumes_once_on_reload_or_enabled_restart() {
    for (off_at_boot, restart_enabled) in
        [(true, false), (false, true), (false, false), (true, true)]
    {
        let directory = temporary();
        let mut original = Value::Null;
        save(directory.path(), |store| {
            once(store, anchor(), "standup", Room::past());
            if restart_enabled && !off_at_boot {
                assert_eq!(due(store, SystemTime::now()).len(), 1);
            }
            original = wakes::stored_wakes(store).remove(0);
        });
        let broker = broker_back(directory.path(), Vec::new());
        let models = ModelScript::new([answer("standup now"), answer("twice")]);
        let (mut room, mut gateway) =
            with_settings(directory, broker.clone(), &models, !off_at_boot).await;
        if !off_at_boot {
            set_enabled(&room, false);
            gateway.reconcile().await;
        }
        assert!(
            gateway
                .route_for_test(&wakes::slack_message("here"))
                .is_none()
        );
        let mut serving = Serving::serve(gateway, std::future::pending());
        waiting(&room, &original, &models, &serving).await;
        if off_at_boot || restart_enabled {
            serving.stop().await;
            (room, gateway) =
                with_settings(room.into_directory(), broker.clone(), &models, false).await;
            serving = Serving::serve(gateway, std::future::pending());
            waiting(&room, &original, &models, &serving).await;
        }
        let (capture, _guard) = capture_spans();
        if restart_enabled {
            serving.stop().await;
            (room, gateway) =
                with_settings(room.into_directory(), broker.clone(), &models, true).await;
            serving = Serving::serve(gateway, std::future::pending());
        } else {
            set_enabled(&room, true);
            wait_for_events(&capture, &[("message", "gateway.reload.applied")], 1).await;
        }
        let at = original_due(&original);
        let label = format!(
            "Late reminder (due at {}, agent was disabled)",
            humantime::format_rfc3339_millis(at)
        );
        let expected = format!("{label}\nstandup now");
        room.posted_once_and_settled(&[&expected]).await;
        assert_eq!(
            room.chat.posted.lock()[0].0,
            wakes::slack_message("here").reply
        );
        let prompt = models.prompt(0).pop().unwrap().1;
        assert!(
            prompt.contains(&label)
                && prompt.contains("standup")
                && !prompt.contains("token budget"),
            "{prompt}"
        );
        assert!(wakes::stored_wakes(&room.store).is_empty());
        room.store.report_waiting();
        assert_eq!(
            capture
                .events_where(
                    "dekopon_gatewayd",
                    &[
                        ("message", "gateway.reminder.waiting.count"),
                        ("wake.count", "0")
                    ]
                )
                .len(),
            1
        );
        publish_file(
            &room.directory.path().join("dekopon.yaml"),
            catalog_text(true, Some("reasoning"))
                .replace("briefly", "clearly")
                .as_bytes(),
        );
        wait_for_events(
            &capture,
            &[("message", "gateway.reload.applied")],
            if restart_enabled { 1 } else { 2 },
        )
        .await;
        assert!(due(&room.store, SystemTime::now() + DAY).is_empty());
        serving.stop().await;
        assert_eq!(room.chat.posted(), [expected]);
        let document = room.document.clone();
        let mut settled = restart(room.into_directory(), document, broker, &models).await;
        assert!(settled.replay.as_ref().unwrap().wakes.is_empty());
        assert!(settled.store.next_at().is_none());
        let serving = settled.serve().await;
        serving.stop().await;
        assert!(settled.chat.posted().is_empty());
        assert_eq!(models.requests(), 1);
    }
}

#[tokio::test]
async fn enabling_before_the_deadline_delivers_an_ordinary_reminder_on_time() {
    let directory = temporary();
    save(directory.path(), |store| {
        once(store, anchor(), "standup", SystemTime::now() + DAY);
    });
    let models = ModelScript::new([answer("standup now")]);
    let broker = broker_back(directory.path(), Vec::new());
    let (room, mut gateway) = with_settings(directory, broker, &models, false).await;
    let due = room.store.next_at().unwrap();
    set_enabled(&room, true);
    gateway.reconcile().await;
    assert!(
        gateway
            .route_for_test(&wakes::slack_message("here"))
            .is_some()
    );
    let generation = gateway.generation_for_test();
    let take = |now| {
        room.store
            .take_due_for(now, generation.routes_for_test())
            .unwrap()
            .fired
    };
    assert!(take(due - Duration::from_millis(1)).is_empty());
    let wakes = take(due);
    assert_eq!(wakes.len(), 1);
    let gateway = gateway.with_durable(
        None,
        None,
        Some(Replay {
            wakes,
            jobs: Vec::new(),
        }),
    );
    let serving = Serving::serve(gateway, std::future::pending());
    room.posted_once_and_settled(&["standup now"]).await;
    serving.stop().await;
    assert_eq!(models.requests(), 1);
    assert!(wakes::stored_wakes(&room.store).is_empty());
}

#[tokio::test]
async fn only_the_disabled_readers_reminder_survives_the_stale_row_sweep() {
    let directory = temporary();
    let mut document = reader_dm(directory.path());
    document["routes"]["/slack/dev"] =
        json!({"agent":"planner","memory":{"mode":"persistent","summaries":"off"}});
    let config = resolved(directory.path(), &document).await;
    let reviewer = catalog_text(false, Some("reasoning"));
    let planner = catalog_text(true, Some("reasoning")).replace("reviewer", "planner");
    write_source(&config.catalog_path, format!("{reviewer}---\n{planner}"));
    let off = active_routes(&config);
    let on = RoutingTable::bind(&config, &reviewer_and_planner()).unwrap();
    let message = comment_in_dm();
    let now = Room::past();
    let acquired = acquire(&directory.path().join("state").join("state.sqlite"));
    let (store, _) = restored(&acquired, now);
    let id = once(
        &store,
        Anchor::from_inbound(&message, &journal_route()).unwrap(),
        "standup",
        now,
    );
    once(&store, anchor_in("another"), "expired", now);
    drop(store);
    assert!(off.route(&message).is_none());
    for (days, routes) in [(31, &off), (62, &off), (63, &on), (64, &on)] {
        let saved = acquired
            .store
            .restore_for(now + DAY * days, Some(routes))
            .unwrap();
        assert_eq!(saved.wakes.len(), 1);
        assert_eq!(saved.wakes[0].1.id, id);
    }
    drop(acquired);
    let writer = slack_room_journal::mapped("writer", "gateway-actions.deliver-wake");
    let (broker, mut observed) = stub_broker(directory.path(), vec![writer, denied()]).await;
    let models = ModelScript::forbidden();
    let mut room = restart(directory, document, broker, &models).await;
    let serving = room.serve().await;
    room.until(|| wakes::stored_wakes(&room.store).is_empty())
        .await;
    serving.stop().await;
    writer_claim(observed.try_recv().unwrap(), &message);
    let BrokerRequest::Invoke { invocation, .. } = observed.try_recv().unwrap().request else {
        panic!("expected delivery authorization");
    };
    assert_eq!(
        invocation.capability.as_str(),
        "gateway-actions.deliver-wake"
    );
    assert!(room.chat.posted().is_empty());
    assert_eq!(models.requests(), 0);
}

#[tokio::test]
async fn cancelling_before_or_after_the_disabled_wait_stays_final_on_reload() {
    let directory = temporary();
    let config = resolved(directory.path(), &routed_to(directory.path(), "reviewer")).await;
    let routes = RoutingTable::bind(&config, &reviewer_and_planner()).unwrap();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, _) = restored(&acquired, SystemTime::now());
    for cancel_first in [true, false] {
        let id = once(&store, anchor(), "standup", Room::past());
        let ticket = due(&store, SystemTime::now()).remove(0).ticket;
        if cancel_first {
            store.cancel_for(&anchor(), None, id).unwrap();
            ticket.wait_for_agent().unwrap();
        } else {
            ticket.wait_for_agent().unwrap();
            store.cancel_for(&anchor(), None, id).unwrap();
        }
        store.resume_reminders(&routes);
        assert!(store.next_at().is_none());
        assert!(wakes::stored_wakes(&store).is_empty());
    }
}

mod control {
    use super::*;
    use axum::{
        Router,
        body::Body,
        http::{Method, Request, StatusCode},
        response::Response,
    };
    use dekopon_agent::{CallStart, IdSequence};
    use dekopon_broker_protocol::gateway_control::{
        ConfirmedKey, INSPECT_OPERATION, INSPECT_PATH, SETTINGS_PATCH_OPERATION, SETTINGS_PATH,
        SETTINGS_READ_OPERATION, Scope,
    };
    use sha2::{Digest as _, Sha256};

    use crate::{
        calls::TurnCalls,
        children::tests::{idle, scope_of},
        control::{
            router,
            tests::{AUDIENCE, signing_fixture, stores},
        },
        gateway::CurrentGeneration,
    };

    const PATCH: &[u8] = br#"{"set":{"progressDetail":"off"}}"#;

    struct Client {
        app: Router,
        signer: ConfirmedKey,
    }

    impl Client {
        async fn request(&self, scope: &Scope, operation: &str) -> Response {
            let (method, path, body) = match operation {
                INSPECT_OPERATION => (Method::GET, INSPECT_PATH, None),
                SETTINGS_READ_OPERATION => (Method::GET, SETTINGS_PATH, None),
                SETTINGS_PATCH_OPERATION => (Method::PATCH, SETTINGS_PATH, Some(PATCH)),
                _ => panic!("unexpected operation"),
            };
            let now = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let digest = body.map(|bytes| Sha256::digest(bytes).into());
            let token = self
                .signer
                .sign_http(AUDIENCE, operation, scope, now..now + 15, digest)
                .unwrap();
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header("authorization", format!("Bearer {}", token.expose()))
                .header("content-type", "application/json")
                .body(Body::from(body.unwrap_or_default()))
                .unwrap();
            tower_service::Service::call(&mut self.app.clone(), request)
                .await
                .unwrap()
        }

        async fn view(&self, scope: &Scope, operation: &str) -> Value {
            let response = self.request(scope, operation).await;
            assert_eq!(response.status(), StatusCode::OK, "{operation}");
            let bytes = axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
            serde_json::from_slice(&bytes).unwrap()
        }

        async fn refused(&self, scope: &Scope) {
            for operation in [
                INSPECT_OPERATION,
                SETTINGS_READ_OPERATION,
                SETTINGS_PATCH_OPERATION,
            ] {
                assert_eq!(
                    self.request(scope, operation).await.status(),
                    StatusCode::NOT_FOUND,
                    "{operation}"
                );
            }
        }
    }

    async fn routes(root: &Path, document: &Value) -> Arc<RoutingTable> {
        Arc::new(
            RoutingTable::bind(&resolved(root, document).await, &reviewer_and_planner()).unwrap(),
        )
    }

    #[tokio::test]
    async fn comment_and_restored_reminder_use_the_watching_dm_and_the_writers_settings() {
        let directory = temporary();
        let root = directory.path();
        let mut document = reader_dm(root);
        document["models"]["dm-model"] = document["models"]["local-qwen"].clone();
        let dm = &mut document["routes"]["/slack/dev/dm/reader"];
        dm["model"] = json!("dm-model");
        dm["limits"] = json!({"maxSteps":7, "maxCapabilityCalls":19});
        dm["progressDetail"] = json!("detailed");
        let only_dm = routes(root, &document).await;
        let mut with_parent = document.clone();
        with_parent["routes"]["/slack/dev"] = json!({
            "agent":"reviewer", "model":"local-qwen", "progressDetail":"plain",
            "limits":{"maxSteps":3, "maxCapabilityCalls":8}
        });
        let both = routes(root, &with_parent).await;
        with_parent["routes"]["/slack/dev/dm/reader"]["agent"] = json!("planner");
        let reassigned = routes(root, &with_parent).await;
        let message = comment_in_dm();
        let route = both.route(&message).unwrap();
        let anchor = Anchor::from_inbound(&message, route).unwrap();
        let comment = anchor.claim(Trigger::Wake);
        save(root, |store| later(store, anchor));
        let acquired = acquire(&root.join("state/state.sqlite"));
        let now = SystemTime::now();
        let (store, _) = restored(&acquired, now);
        let reminder = due(&store, now + AFTER)
            .pop()
            .unwrap()
            .fired
            .anchor()
            .claim(Trigger::Wake);
        let generation = CurrentGeneration::boot(Arc::clone(&both), Arc::default());
        let (live, children) = idle();
        let calls = TurnCalls::new(Arc::clone(&live), Arc::clone(&both)).bound(
            &IdSequence::for_session(),
            route,
            None,
        );
        let (signer, verifier) = signing_fixture(root, AUDIENCE).await;
        let client = Client {
            app: router(
                generation.clone(),
                verifier,
                stores(Some(Arc::clone(&acquired.store))),
                crate::session::MailRoom::idle(),
                (live, children),
            ),
            signer,
        };
        let tree = wakes::probe_tree();
        for (name, claim) in [("comment", comment), ("reminder", reminder)] {
            let writer = scope_of(&claim, "writer", &name.parse().unwrap());
            let registered = calls.begin(CallStart {
                invocation: &writer.invocation,
                tree: &tree,
                claim: Some(&claim),
                principal: Some(&writer.principal),
            });
            for table in [&both, &only_dm] {
                generation.replace_routes_for_test(Arc::clone(table));
                let inspection = client.view(&writer, INSPECT_OPERATION).await;
                let settings = client.view(&writer, SETTINGS_READ_OPERATION).await;
                assert_eq!(
                    json!([
                        inspection["configuredModel"],
                        inspection["maxSteps"],
                        inspection["maxCapabilityCalls"],
                        settings["defaults"]["progressDetail"]
                    ]),
                    json!(["dm-model", 7, 19, "detailed"]),
                    "{name}"
                );
            }
            let mut other = writer.clone();
            other.subject = dekopon_core::AttestedSubject::github_user("u9xyz", 43)
                .unwrap()
                .name()
                .clone();
            client.refused(&other).await;
            let mut other = writer.clone();
            other.invocation = "other".parse().unwrap();
            client.refused(&other).await;
            let mut other = writer.clone();
            other.conversation.id = "dother".into();
            client.refused(&other).await;
            generation.replace_routes_for_test(Arc::clone(&reassigned));
            client.refused(&writer).await;
            generation.replace_routes_for_test(Arc::clone(&only_dm));
            assert_eq!(
                client.view(&writer, SETTINGS_READ_OPERATION).await["effective"]["progressDetail"],
                "detailed"
            );
            let patched = client.view(&writer, SETTINGS_PATCH_OPERATION).await;
            assert_eq!(patched["defaults"]["progressDetail"], "detailed");
            assert_eq!(patched["effective"]["progressDetail"], "off");
            assert_eq!(
                client.view(&writer, SETTINGS_READ_OPERATION).await["effective"]["progressDetail"],
                "off"
            );
            let mut reader = writer.clone();
            reader.principal = "reader".parse().unwrap();
            reader.subject = message.comment.as_ref().unwrap().destination.name().clone();
            assert_eq!(
                client.view(&reader, SETTINGS_READ_OPERATION).await["effective"]["progressDetail"],
                "detailed"
            );
            drop(registered);
            client.refused(&writer).await;
            let patch = serde_json::from_value(json!({"reset":["progressDetail"]})).unwrap();
            acquired
                .store
                .patch_settings(&writer.principal, &writer.agent, patch)
                .unwrap();
        }
    }
}
