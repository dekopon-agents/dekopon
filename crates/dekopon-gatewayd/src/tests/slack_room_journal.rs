use super::*;
use crate::memory::journal::{JournalMemoryTools, records::Audience, tools::Admission};
use dekopon_agent::memory_tools::{MemoryTools as _, Target};
use dekopon_broker_protocol::SessionRefusal;

#[derive(Default)]
struct RoomDriver(Mutex<Vec<(ReplyTarget, String)>>);

#[async_trait]
impl ChatDriver for RoomDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        RecordingDriver::default().attachments_per_reply()
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        self.0.lock().push((target.clone(), reply.text));
        Ok(())
    }
}

fn room_message(user: &str, id: &str, root: &str, text: &str) -> InboundMessage {
    let mut inbound = group_turn(user, id);
    inbound.conversation.id = "groom".into();
    inbound.conversation.thread = Some(root.into());
    inbound.reply = ReplyTarget::Slack {
        channel: "GROOM".into(),
        thread_ts: Some(root.into()),
    };
    inbound.slack_room_text = Some(text.into());
    inbound.text = text.into();
    inbound
}

fn mapped(principal: &str, grant: &str) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        vec![capability(grant)],
        Vec::new(),
        BTreeMap::new(),
        None,
        Some(principal.parse().unwrap()),
    )
}

fn room_route() -> crate::routes::BoundRoute {
    let mut route = persistent_route(
        model_config(),
        MemoryWindow {
            recall: RecallSource::Journal,
            ..shared_window()
        },
    );
    route.conversation.kind =
        ConversationKindMatch::Kinds(vec![ConversationKind::GroupDirectMessage]);
    route
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one ordered replay checks persisted records and reply targets together"
)]
async fn a_slack_room_journals_ordered_mapped_text_across_roots_and_grants() {
    let directory = temporary();
    let journal = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.reverse"),
            ResponseEnvelope::session_refused(&SessionRefusal::UnmappedSubject),
            mapped("alice", "cli-probe.upper"),
            mapped("carol", "cli-probe.count"),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call("printf %s%s ROOM-TOOL- OUTPUT"),
        answer("Public answer naming a kumquat"),
        decline_reply(),
        answer("third reply"),
    ]);
    let mut runner = journaled_runner(
        broker.clone(),
        Arc::new(Arc::clone(&models)),
        journal.path(),
    );
    let follow = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    Arc::get_mut(&mut runner).unwrap().follow = Some(Arc::clone(&follow));
    let mut route = room_route();
    route.follow = true;

    let mut first = room_message(
        "u1",
        "1700000000.000001",
        "1700000000.000001",
        "first room message",
    );
    first.text.push_str("\nPRIVATE-FORWARDED-TEXT");
    first.assets = vec![pending("private-asset.txt", "text/plain", 8)];
    let second_id = "1700000000.000003";
    let mut second = room_message("u2", second_id, "1700000000.000002", "silent room message");
    let follow_key = route.follow_key(&second.conversation);
    follow
        .stay_and_write(
            &follow_key,
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
        )
        .unwrap();
    let crate::follow::FollowTicket::Active { invitation, .. } =
        follow.ticket(&follow_key, SystemTime::now())
    else {
        panic!("group invitation is active");
    };
    second.message_id = MessageId::Follow(second_id.into(), invitation);
    let stranger = room_message(
        "u3",
        "1700000000.000004",
        "1700000000.000004",
        "UNMAPPED-TEXT",
    );
    let third = room_message(
        "u4",
        "1700000000.000006",
        "1700000000.000005",
        "third room message",
    );
    let driver = Arc::new(RoomDriver::default());
    let run = |inbound: InboundMessage| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    // Admission happens when the futures are created, before the first turn is polled.
    let ((), (), ()) = tokio::join!(
        run(first.clone()),
        run(second.clone()),
        run(stranger.clone())
    );
    assert_eq!(models.requests(), 3);

    let restarted = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    run_session(
        Arc::clone(&restarted),
        route.clone(),
        first.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        models.requests(),
        3,
        "Slack redelivery after restart runs no new turn"
    );
    run_session(
        Arc::clone(&restarted),
        route.clone(),
        third.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(models.requests(), 4);
    let messages = models.prompt(3);
    let (role, current) = messages.last().unwrap();
    assert_eq!(role, "user");
    assert!(current.starts_with("[gateway: current Slack message]"));
    assert!(current.contains("third room message"));
    for (role, text) in &messages[..messages.len() - 1] {
        if role == "user" {
            assert!(!text.starts_with("[gateway: current Slack message]"));
        }
    }
    let prompt = messages
        .into_iter()
        .map(|(_, text)| text)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        prompt.contains("[gateway: authenticated participant: alice]\nfirst room message"),
        "{prompt}"
    );
    assert!(
        prompt.contains("[gateway: authenticated participant: bob]\nsilent room message"),
        "{prompt}"
    );
    assert!(
        prompt.contains("ROOM-TOOL-OUTPUT")
            && !prompt.contains("PRIVATE-")
            && !prompt.contains("UNMAPPED-TEXT"),
        "{prompt}"
    );
    assert!(
        prompt.contains("Public answer naming a kumquat"),
        "{prompt}"
    );
    assert!(!prompt.contains("private-asset.txt"), "{prompt}");
    let replies = driver.0.lock();
    assert_eq!(
        replies[0],
        (first.reply.clone(), "Public answer naming a kumquat".into())
    );
    assert_eq!(
        replies.last().unwrap(),
        &(third.reply.clone(), "third reply".into())
    );
    assert!(!replies.iter().any(|(target, _)| *target == second.reply));

    let stem = ConversationKey::of(&route.agent, &route.transport, &first.conversation, None)
        .slack_room(None)
        .journal_stem();
    let path = journal.path().join(&stem).with_extension("jsonl");
    let records = journal_records(&path);
    assert_eq!(records.len(), 4);
    for (i, ((header, body), inbound)) in records
        .iter()
        .zip([&first, &second, &stranger, &third])
        .enumerate()
    {
        assert_eq!(header["id"], json!(i + 1));
        assert_eq!(
            header["roomMessage"]["author"],
            json!(inbound.subject.name())
        );
        assert_eq!(
            header["roomMessage"]["nativeRoot"],
            json!(inbound.conversation.thread)
        );
        assert_eq!(
            header["roomMessage"]["messageId"],
            json!(inbound.message_id.to_string())
        );
        assert_eq!(header["assets"], json!([]));
        let items = body.as_array().unwrap();
        match i {
            0 => {
                assert_eq!(
                    items[1]["exchange"]["result"]["text"]["text"],
                    "ROOM-TOOL-OUTPUT\n[exit code: 0]"
                );
                assert_eq!(
                    items[2]["assistant"]["text"],
                    "Public answer naming a kumquat"
                );
            }
            1 => assert_eq!(items.len(), 1, "silent turn contains only the question"),
            2 => {
                assert_eq!(items.len(), 1);
                assert_eq!(
                    items[0]["user"]["text"],
                    "[ message from unregistered user, ignore ]"
                );
                assert!(prompt.contains("[ message from unregistered user, ignore ]"));
                continue;
            }
            3 => assert_eq!(items[1]["assistant"]["text"], "third reply"),
            _ => unreachable!(),
        }
        assert!(
            body[0]["user"]["text"]
                .as_str()
                .unwrap()
                .ends_with(inbound.slack_room_text.as_deref().unwrap())
        );
    }
    assert_ne!(records[0].0["grant"], records[1].0["grant"]);
    let tools = JournalMemoryTools::new(
        restarted.journal.as_ref().unwrap(),
        stem,
        Admission {
            audience: Audience::SlackRoom,
            horizon_ms: 0,
            sealed_at_ms: None,
        },
    );
    assert!(
        tools
            .read(Target::Record(1), "native", None)
            .unwrap()
            .contains("first room message")
    );
    for inbound in [&first, &second, &stranger, &first, &third] {
        let BrokerRequest::Capabilities {
            attestation: Some(claim),
        } = observed.try_recv().unwrap().request
        else {
            panic!("expected fresh broker authorization for the current sender");
        };
        assert_eq!(claim.subjects, inbound.subject);
        assert_eq!(claim.scope.unwrap().conversation, inbound.conversation);
    }
    assert!(observed.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_slack_delivery_keeps_the_completed_exchange_and_omits_the_draft() {
    struct Offline;
    #[async_trait]
    impl ChatDriver for Offline {
        fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
            RecordingDriver::default().attachments_per_reply()
        }

        async fn reply(&self, _: &ReplyTarget, _: OutboundReply) -> Result<(), TransportError> {
            Err(TransportError::Closed)
        }
    }

    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), vec![mapped("alice", "cli-probe.upper")]).await;
    let models = ModelScript::new([
        script_call("printf %s%s kum quat"),
        answer("undelivered draft"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let route = room_route();
    let msg = room_message(
        "u1",
        "1700000000.000001",
        "1700000000.000001",
        "original question",
    );
    let stem = ConversationKey::of(&route.agent, &route.transport, &msg.conversation, None)
        .slack_room(None)
        .journal_stem();
    run_session(runner, route, msg, Arc::new(Offline)).await;
    let records = journal_records(&journal.path().join(stem).with_extension("jsonl"));
    assert_eq!(records.len(), 1);
    let items = records[0].1.as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(
        items[1]["exchange"]["result"]["text"]["text"],
        "kumquat\n[exit code: 0]"
    );
    assert!(
        items[0]["user"]["text"]
            .as_str()
            .unwrap()
            .ends_with("original question")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_room_turn_preserves_its_completed_exchange_across_restart() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.reverse"),
        ],
    )
    .await;
    let model = InterruptibleModel::at_request([script_call("printf %s%s kum quat")], 2);
    let runner = journaled_runner(broker.clone(), Arc::new(Arc::clone(&model)), journal.path());
    let route = room_route();
    let driver = Arc::new(RoomDriver::default());
    let msg = room_message("u1", "1.000001", "1.000001", "first question");
    let stop = crate::transport::CancelRequest {
        transport: msg.transport.clone(),
        conversation_id: msg.conversation.key(),
        subject: msg.subject.name().canonical().to_owned(),
        via: CancelVia::NativeStop,
    };
    let stem = ConversationKey::of(&route.agent, &route.transport, &msg.conversation, None)
        .slack_room(None)
        .journal_stem();
    let turn = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        msg,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.wait_until_entered().await;
    assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
    turn.await.unwrap();
    assert_eq!(model.interrupted.load(Ordering::SeqCst), 1);
    drop(runner);
    let replies = driver.0.lock().clone();
    assert_eq!(replies.len(), 1, "one stop notice: {replies:?}");
    assert!(
        replies[0].1.contains(crate::session::STOPPED_REPLY),
        "{replies:?}"
    );
    let records = journal_records(&journal.path().join(stem).with_extension("jsonl"));
    assert_eq!(records.len(), 1);
    let items = records[0].1.as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[2]["assistant"]["text"], replies[0].1);
    let exchange = &items[1]["exchange"];
    assert!(
        exchange["call"]["arguments"]["text"]
            .as_str()
            .unwrap()
            .contains("printf %s%s kum quat")
    );
    assert_eq!(
        exchange["result"]["text"]["text"],
        "kumquat\n[exit code: 0]"
    );

    let next = ModelScript::new([answer("recalled")]);
    let restarted = journaled_runner(broker, Arc::new(Arc::clone(&next)), journal.path());
    run_session(
        restarted,
        route,
        room_message("u2", "2.000001", "2.000001", "what was the result?"),
        driver,
    )
    .await;
    assert_eq!(next.requests(), 1);
    assert!(
        next.prompt(0)
            .iter()
            .any(|(_, text)| text.contains("kumquat"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_turn_at_its_step_limit_keeps_the_completed_exchange() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![mapped("alice", "cli-probe.upper")]).await;
    let model = ModelScript::new([script_call("printf %s%s kum quat")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let mut route = room_route();
    route.limits.max_steps = 1;
    let msg = room_message("u1", "1.000001", "1.000001", "first question");
    let stem = ConversationKey::of(&route.agent, &route.transport, &msg.conversation, None)
        .slack_room(None)
        .journal_stem();
    let driver = Arc::new(RoomDriver::default());
    run_session(
        runner,
        route,
        msg,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let replies = driver.0.lock().clone();
    assert_eq!(replies.len(), 1, "{replies:?}");
    let records = journal_records(&journal.path().join(stem).with_extension("jsonl"));
    assert_eq!(records.len(), 1);
    let items = records[0].1.as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(
        items[1]["exchange"]["result"]["text"]["text"],
        "kumquat\n[exit code: 0]"
    );
    assert_eq!(items[2]["assistant"]["text"], replies[0].1);
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_room_identity_lookup_allows_a_later_authenticated_redelivery() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            ResponseEnvelope::error("unavailable", "fixture identity lookup unavailable"),
            mapped("alice", "cli-probe.upper"),
        ],
    )
    .await;
    let model = ModelScript::new([answer("ok")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
    let route = room_route();
    let msg = room_message("u1", "1.000001", "1.000001", "question");
    let stem = ConversationKey::of(&route.agent, &route.transport, &msg.conversation, None)
        .slack_room(None)
        .journal_stem();
    let path = journal.path().join(stem).with_extension("jsonl");
    let driver = Arc::new(RoomDriver::default());
    run_session(
        Arc::clone(&runner),
        route.clone(),
        msg.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(model.requests(), 0);
    assert!(!path.exists());
    run_session(runner, route, msg, driver).await;
    assert_eq!(model.requests(), 1);
    let records = journal_records(&path);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].1[0]["user"]["text"],
        "[gateway: authenticated participant: alice]\nquestion"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn invited_private_threads_share_tool_exchanges_only_within_the_native_root() {
    for mode in [
        crate::config::memory::JournalProjection::Ladder,
        crate::config::memory::JournalProjection::NativeOnly,
    ] {
        verify_invited_private_thread_audience(mode).await;
    }
}

async fn verify_invited_private_thread_audience(mode: crate::config::memory::JournalProjection) {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.reverse"),
            mapped("bob", "cli-probe.reverse"),
        ],
    )
    .await;
    let models = ModelScript::new([
        script_call("printf %s%s kum quat"),
        answer("done"),
        answer("neighbor"),
        answer("recalled"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let mut route = room_route();
    route.memory_knobs.as_mut().unwrap().journal_projection = mode;
    route.follow = true;
    route.conversation.kind = ConversationKindMatch::Kinds(vec![ConversationKind::Thread]);
    let driver = Arc::new(RoomDriver::default());
    for (sender, id, root) in [
        ("u1", "1700000000.000001", "1700000000.000001"),
        ("u2", "1700000000.000002", "1700000000.000002"),
        ("u2", "1700000000.000003", "1700000000.000001"),
    ] {
        let mut inbound = room_message(sender, id, root, "question");
        inbound.conversation.kind = ConversationKind::Thread;
        inbound.slack_private_follow = true;
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert!(
        !models
            .prompt(2)
            .iter()
            .any(|(_, text)| text.contains("kumquat"))
    );
    assert!(
        models
            .prompt(3)
            .iter()
            .any(|(_, text)| text.contains("kumquat"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn room_journals_are_isolated_from_other_rooms_and_direct_messages() {
    for mode in [
        crate::config::memory::JournalProjection::Ladder,
        crate::config::memory::JournalProjection::NativeOnly,
    ] {
        verify_room_and_dm_audiences(mode).await;
    }
}

async fn verify_room_and_dm_audiences(mode: crate::config::memory::JournalProjection) {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            mapped("alice", "cli-probe.upper"),
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.reverse"),
            mapped("bob", "cli-probe.reverse"),
            mapped("bob", "cli-probe.reverse"),
            mapped("alice", "cli-probe.upper"),
        ],
    )
    .await;
    let models = ModelScript::new((0..7).map(|_| answer("ok")));
    let driver = Arc::new(RecordingDriver::default());
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let mut room_route = room_route();
    room_route.memory_knobs.as_mut().unwrap().journal_projection = mode;
    let mut dm_route = persistent_route(model_config(), recall_window(RecallSource::Journal));
    dm_route.memory_knobs.as_mut().unwrap().journal_projection = mode;
    let private_room_route = persistent_route(model_config(), recall_window(RecallSource::None));
    let dm = |user, channel: &str, text| {
        let mut inbound = room_message(user, "1700000000.000001", "1700000000.000001", text);
        inbound.conversation.id = channel.into();
        inbound.conversation.kind = ConversationKind::DirectMessage;
        inbound.conversation.thread = None;
        inbound.reply = ReplyTarget::Slack {
            channel: channel.into(),
            thread_ts: None,
        };
        inbound.slack_room_text = None;
        inbound
    };
    let mut other_room = room_message(
        "u2",
        "1700000000.000001",
        "1700000000.000001",
        "other room only",
    );
    other_room.conversation.id = "gother".into();
    other_room.reply = ReplyTarget::Slack {
        channel: "GOTHER".into(),
        thread_ts: other_room.conversation.thread.clone(),
    };
    for (route, inbound) in [
        (
            &private_room_route,
            room_message(
                "u1",
                "1700000000.000000",
                "1700000000.000001",
                "before shared journal opt-in",
            ),
        ),
        (
            &room_route,
            room_message(
                "u1",
                "1700000000.000001",
                "1700000000.000001",
                "first room only",
            ),
        ),
        (&dm_route, dm("u1", "dalice", "Alice DM only")),
        (&dm_route, dm("u2", "dbob", "Bob DM only")),
        (&room_route, other_room),
        (
            &room_route,
            room_message(
                "u2",
                "1700000000.000002",
                "1700000000.000002",
                "recall the room",
            ),
        ),
        (&dm_route, dm("u1", "dalice", "recall the DM")),
    ] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let history_at = |index| {
        models
            .prompt(index)
            .into_iter()
            .map(|(_, text)| text)
            .collect::<Vec<_>>()
            .join("\n")
    };
    let markers = [
        "first room only",
        "Alice DM only",
        "Bob DM only",
        "other room only",
        "before shared journal opt-in",
    ];
    for (index, expected) in [4, 0, 1, 2, 3, 0, 1].into_iter().enumerate() {
        let prompt = history_at(index);
        for (i, marker) in markers.iter().enumerate() {
            assert_eq!(prompt.contains(marker), i == expected, "{prompt}");
        }
    }
}

struct PauseAfterFirstExchange {
    script: ScriptedModel,
    parked: tokio::sync::Notify,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl ModelFactory for Arc<PauseAfterFirstExchange> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::clone(self) as SharedModel)
    }
}

impl ChatModel for PauseAfterFirstExchange {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        if self.script.0.requests() == 1 {
            self.parked.notify_one();
            self.release
                .lock()
                .recv_timeout(Duration::from_secs(10))
                .expect("queue supplied while the model was parked");
        }
        self.script.complete(messages, tools, options, on_event)
    }
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one replay observes the broker, Slack targets and journal"
)]
async fn a_blocked_slack_group_keeps_stale_text_and_failed_work_without_a_reply_burst() {
    let directory = temporary();
    let journal = temporary();
    let owner_grant = ResponseEnvelope::chat_capabilities(
        vec![capability("cli-probe.upper")],
        vec!["probe".into()],
        BTreeMap::new(),
        None,
        Some("alice".parse().unwrap()),
    );
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            owner_grant,
            upper_proposal("first"),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            upper_proposal("after-objection"),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            mapped("bob", "cli-probe.reverse"),
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.reverse"),
            mapped("alice", "cli-probe.upper"),
        ],
    )
    .await;
    let models = ModelScript::results([
        Ok(script_call("probe upper --text first")),
        Ok(script_call(
            "probe upper --text after-objection; printf %s LATER-TOOL-RESULT",
        )),
        Err(InferenceError::Provider(
            dekopon_model::error::ProviderFailure::new(
                502,
                "reading the synthetic response body failed",
            ),
        )),
        Ok(answer("Only the latest ambient message gets an answer.")),
        Ok(answer("The explicit request gets its own answer.")),
        Ok(answer("An unwanted stale reply.")),
        Ok(answer("Another unwanted stale reply.")),
    ]);
    let (unblock, release) = std::sync::mpsc::channel();
    let parked = Arc::new(PauseAfterFirstExchange {
        script: ScriptedModel(Arc::clone(&models)),
        parked: tokio::sync::Notify::new(),
        release: Mutex::new(release),
    });
    let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&parked)), journal.path());
    let follow = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    Arc::get_mut(&mut runner).unwrap().follow = Some(Arc::clone(&follow));
    let mut route = room_route();
    route.follow = true;

    let root = "1700000000.000001";
    let mut first = room_message("u1", root, root, "Run the synthetic lookup.");
    first.addressed = Some(false);
    first.assets.clear();
    let follow_key = route.follow_key(&first.conversation);
    follow
        .stay_and_write(
            &follow_key,
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
        )
        .unwrap();
    let invitation = follow
        .ticket(&follow_key, SystemTime::now())
        .invitation()
        .unwrap();
    first.message_id = MessageId::Follow(root.into(), invitation);

    let ambient = |user, id: &str, text, old| {
        let mut msg = room_message(user, id, root, text);
        msg.addressed = Some(false);
        msg.assets.clear();
        msg.message_id = MessageId::Follow(id.into(), invitation);
        if old {
            msg.received_at -= Duration::from_secs(45);
        }
        msg
    };
    let objection = ambient("u2", "1700000000.000002", "I object to that search.", true);
    let stale = ambient(
        "u1",
        "1700000000.000003",
        "Disregard my earlier suggestion.",
        true,
    );
    let newest = ambient("u2", "1700000000.000004", "What actually ran?", false);
    let other_root = "1700000000.000005";
    let mut addressed = room_message("u1", other_root, other_root, "A separate explicit request");
    addressed.addressed = Some(true);
    addressed.assets.clear();
    addressed.received_at -= Duration::from_secs(45);

    let driver = Arc::new(RoomDriver::default());
    let run = |message| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    let active = tokio::spawn(run(first.clone()));
    tokio::time::timeout(Duration::from_secs(10), parked.parked.notified())
        .await
        .expect("turn reached second model call");
    tokio::join!(
        run(objection.clone()),
        run(stale.clone()),
        run(newest.clone()),
        run(addressed.clone())
    );
    assert_eq!(
        models.requests(),
        1,
        "queued speakers do not borrow the active leg"
    );
    assert!(driver.0.lock().is_empty());
    unblock.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), active)
        .await
        .unwrap()
        .unwrap();

    let replies = driver.0.lock();
    assert_eq!(replies.len(), 3, "{replies:?}");
    assert_eq!(replies[0].0, first.reply);
    assert!(
        replies[0]
            .1
            .contains("Anything I already did was not undone.")
    );
    assert_eq!(
        replies[1],
        (
            newest.reply.clone(),
            "Only the latest ambient message gets an answer.".into()
        )
    );
    assert_eq!(
        replies[2],
        (
            addressed.reply.clone(),
            "The explicit request gets its own answer.".into()
        )
    );
    assert_eq!(models.requests(), 5);
    assert_eq!(
        follow.ticket(&follow_key, SystemTime::now()).invitation(),
        Some(invitation)
    );

    let prompt = models
        .prompt(3)
        .into_iter()
        .map(|(_, text)| text)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(prompt.contains("LATER-TOOL-RESULT"), "{prompt}");
    assert!(
        prompt.contains("Messages can arrive during an earlier turn."),
        "{prompt}"
    );
    assert!(
        prompt.contains("Anything I already did was not undone."),
        "{prompt}"
    );
    assert_eq!(
        prompt
            .matches("was kept as context; it did not start a turn")
            .count(),
        2,
        "{prompt}"
    );
    assert!(prompt.contains("[gateway: authenticated participant: bob]\nI object to that search."));
    assert!(
        prompt.contains(
            "[gateway: authenticated participant: alice]\nDisregard my earlier suggestion."
        )
    );

    let mut claims = Vec::new();
    let mut runs = 0;
    while let Ok(observed) = observed.try_recv() {
        match observed.request {
            BrokerRequest::Capabilities {
                attestation: Some(claim),
            } => claims.push(claim.subjects),
            BrokerRequest::Run {
                attestation: Some(claim),
                ..
            } => {
                runs += 1;
                assert_eq!(claim.subjects, first.subject);
            }
            BrokerRequest::Capabilities { attestation: None }
            | BrokerRequest::Run {
                attestation: None, ..
            }
            | BrokerRequest::Invoke { .. }
            | BrokerRequest::RecordDeliveredTurn { .. }
            | BrokerRequest::UpcallResult { .. }
            | BrokerRequest::PrepareGeneration { .. }
            | BrokerRequest::CommitGeneration { .. }
            | BrokerRequest::AbortGeneration { .. }
            | BrokerRequest::ObserveGeneration => panic!("unexpected broker request {observed:?}"),
        }
    }
    assert_eq!(runs, 2, "both provider commands used the active speaker");
    assert_eq!(
        claims,
        [
            first.subject.clone(),
            objection.subject.clone(),
            stale.subject.clone(),
            newest.subject.clone(),
            addressed.subject.clone()
        ]
    );
    let stem = ConversationKey::of(&route.agent, &route.transport, &first.conversation, None)
        .slack_room(None)
        .journal_stem();
    let rows = journal_records(&journal.path().join(stem).with_extension("jsonl"));
    assert_eq!(rows.len(), 5);
    for ((header, _), inbound) in rows
        .iter()
        .zip([&first, &objection, &stale, &newest, &addressed])
    {
        assert_eq!(
            header["roomMessage"]["messageId"],
            json!(inbound.message_id.to_string())
        );
    }
    let failed = rows[0].1.as_array().unwrap();
    assert_eq!(
        failed[2]["exchange"]["result"]["outcome"],
        json!({"Exit": 0})
    );
    assert_eq!(failed[3]["assistant"]["text"], replies[0].1);
    assert_eq!(rows[1].1.as_array().unwrap().len(), 1);
    assert_eq!(rows[2].1.as_array().unwrap().len(), 1);
}

fn followed_room(
    runner: &mut Arc<SessionRunner>,
    text: &str,
) -> (crate::routes::BoundRoute, InboundMessage) {
    let follow = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    Arc::get_mut(runner).unwrap().follow = Some(Arc::clone(&follow));
    let mut route = room_route();
    route.follow = true;
    let root = "1700000000.000001";
    let mut msg = room_message("u1", root, root, text);
    msg.addressed = Some(false);
    msg.assets.clear();
    let key = route.follow_key(&msg.conversation);
    follow
        .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
        .unwrap();
    let invitation = follow.ticket(&key, SystemTime::now()).invitation().unwrap();
    msg.message_id = MessageId::Follow(root.into(), invitation);
    (route, msg)
}

fn room_rows(
    journal: &Path,
    route: &crate::routes::BoundRoute,
    msg: &InboundMessage,
) -> Vec<(Value, Value)> {
    let stem = ConversationKey::of(&route.agent, &route.transport, &msg.conversation, None)
        .slack_room(None)
        .journal_stem();
    journal_records(&journal.join(stem).with_extension("jsonl"))
}

fn assert_kept_reply(rows: &[(Value, Value)], msg: &InboundMessage, text: &str, reply: &str) {
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(
        rows[0].0["roomMessage"]["messageId"],
        json!(msg.message_id.to_string())
    );
    let items = rows[0].1.as_array().unwrap();
    assert!(
        items[0]["user"]["text"].as_str().unwrap().ends_with(text),
        "{items:?}"
    );
    assert_eq!(
        items.last().unwrap()["assistant"]["text"],
        reply,
        "{items:?}"
    );
}

fn corrupt_room(journal: &Path, route: &crate::routes::BoundRoute, msg: &InboundMessage) {
    let stem = ConversationKey::of(&route.agent, &route.transport, &msg.conversation, None)
        .slack_room(None)
        .journal_stem();
    let path = journal.join(stem).with_extension("jsonl");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, "broken\n").unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_room_failure_before_the_model_starts_is_kept_once() {
    for corrupt in [false, true] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) =
            stub_broker(directory.path(), vec![mapped("alice", "cli-probe.upper")]).await;
        let mut runner = journaled_runner(broker, Arc::new(UnbuildableModel), journal.path());
        let (route, msg) = followed_room(&mut runner, "Anyone know the answer?");
        if corrupt {
            corrupt_room(journal.path(), &route, &msg);
        }
        let driver = Arc::new(RoomDriver::default());
        run_session(
            runner,
            route.clone(),
            msg.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let replies = driver.0.lock().clone();
        assert_eq!(replies.len(), 1, "{replies:?}");
        assert!(replies[0].1.contains(FAILURE_REPLY), "{replies:?}");
        let rows = room_rows(journal.path(), &route, &msg);
        assert_kept_reply(&rows, &msg, "Anyone know the answer?", &replies[0].1);
        assert_eq!(rows[0].1.as_array().unwrap().len(), 2);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_turn_refused_at_the_thread_budget_keeps_its_notice_once() {
    for corrupt in [false, true] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) =
            stub_broker(directory.path(), vec![mapped("alice", "cli-probe.upper")]).await;
        let models = ModelScript::new([answer("must not run")]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let mut runner = Arc::into_inner(runner).expect("fresh runner");
        runner.shell_threads =
            dekopon_process::ShellThreads::new(1, tokio::runtime::Handle::current());
        runner.thread_owner = crate::threads::Owner::new(1);
        let runner = Arc::new(runner);
        let held = runner.shell_threads.reserve::<1>().unwrap();
        let route = room_route();
        let msg = room_message("u1", "1.000001", "1.000001", "first question");
        if corrupt {
            corrupt_room(journal.path(), &route, &msg);
        }
        let driver = Arc::new(RoomDriver::default());
        run_session(
            Arc::clone(&runner),
            route.clone(),
            msg.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        drop(held);
        assert_eq!(models.requests(), 0);
        let replies = driver.0.lock().clone();
        assert_eq!(replies.len(), 1, "{replies:?}");
        let rows = room_rows(journal.path(), &route, &msg);
        assert_kept_reply(&rows, &msg, "first question", &replies[0].1);
        runner.thread_owner.shutdown().await;
    }
}

struct CancelledBuild(Mutex<Option<std::sync::mpsc::Sender<()>>>);

impl ModelFactory for CancelledBuild {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        if let Some(entered) = self.0.lock().take() {
            entered.send(()).unwrap();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !*cancel.borrow() {
            assert!(std::time::Instant::now() < deadline, "the turn was stopped");
            std::thread::sleep(Duration::from_millis(5));
        }
        Err(SessionError::Prompt(
            dekopon_agent::prompt::PromptError::Cancelled,
        ))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_turn_stopped_before_capture_keeps_its_notice_once() {
    for corrupt in [false, true] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) =
            stub_broker(directory.path(), vec![mapped("alice", "cli-probe.upper")]).await;
        let (entered, building) = std::sync::mpsc::channel();
        let factory = CancelledBuild(Mutex::new(Some(entered)));
        let runner = journaled_runner(broker, Arc::new(factory), journal.path());
        let route = room_route();
        let msg = room_message("u1", "1.000001", "1.000001", "first question");
        if corrupt {
            corrupt_room(journal.path(), &route, &msg);
        }
        let stop = crate::transport::CancelRequest {
            transport: msg.transport.clone(),
            conversation_id: msg.conversation.key(),
            subject: msg.subject.name().canonical().to_owned(),
            via: CancelVia::NativeStop,
        };
        let driver = Arc::new(RoomDriver::default());
        let turn = tokio::spawn(run_session(
            Arc::clone(&runner),
            route.clone(),
            msg.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        tokio::task::block_in_place(|| building.recv_timeout(Duration::from_secs(10)))
            .expect("the turn reaches its model build");
        assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
        turn.await.unwrap();
        let replies = driver.0.lock().clone();
        assert_eq!(replies.len(), 1, "{replies:?}");
        assert!(
            replies[0].1.contains(crate::session::STOPPED_REPLY),
            "{replies:?}"
        );
        let rows = room_rows(journal.path(), &route, &msg);
        assert_kept_reply(&rows, &msg, "first question", &replies[0].1);
        assert_eq!(rows[0].1.as_array().unwrap().len(), 2);
    }
}
