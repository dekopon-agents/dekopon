use super::*;
use crate::config::MemoryLevel;
use crate::memory::journal::{JournalMemoryTools, records::Audience, tools::Admission};
use dekopon_agent::memory_tools::{MemoryTools as _, Target};
use dekopon_broker_protocol::SessionRefusal;
use dekopon_test_support::LoopbackServer;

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
            level: MemoryLevel::Channel,
            ..window()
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
    assert!(!current.contains("[gateway: current Slack message]"));
    assert!(current.contains("third room message"));
    for (role, text) in &messages[..messages.len() - 1] {
        if role == "user" {
            assert!(!text.starts_with("[gateway: current Slack message]"));
            assert!(
                text.starts_with("[gateway: memory]")
                    || !text.contains("This conversation is a Slack group DM")
            );
        }
    }
    assert!(!current.contains("This conversation is a Slack group DM"));
    assert!(messages.iter().any(|(_, text)| {
        text.starts_with("[gateway: memory]")
            && text.contains("This conversation is a Slack group DM.\n")
    }));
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
    assert!(
        !models
            .prompt(3)
            .iter()
            .any(|(_, text)| text.contains("Slack group DM"))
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
    assert!(!history_at(0).contains("Slack group DM"));
    assert!(history_at(1).contains("This conversation is a Slack group DM."));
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
            .matches("was kept as context; it is unanswered unless this turn answers it")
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
        failed[3]["exchange"]["result"]["outcome"],
        json!({"Exit": 0})
    );
    assert_eq!(failed[4]["assistant"]["text"], replies[0].1);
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
async fn a_rate_limited_followed_group_dm_turn_posts_its_cause() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![mapped("alice", "cli-probe.upper")]).await;
    let model = ModelScript::results([Err(InferenceError::RateLimited(
        dekopon_model::error::RateLimitError(dekopon_model::error::ProviderFailure::new(
            429,
            "Provider returned error",
        )),
    ))]);
    let mut runner = journaled_runner(broker, Arc::new(model), journal.path());
    let (route, msg) = followed_room(&mut runner, "Anyone know the answer?");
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
    assert!(
        replies[0]
            .1
            .starts_with(crate::session::MODEL_RATE_LIMITED_REPLY),
        "{replies:?}"
    );
    assert!(
        replies[0]
            .1
            .ends_with("Mention me if you still need a reply."),
        "{replies:?}"
    );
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

fn level_route(level: MemoryLevel) -> crate::routes::BoundRoute {
    let mut route = room_route();
    if let MemoryPolicy::Persistent(window) = &mut route.memory {
        window.level = level;
    }
    route
}

fn room_stem(
    route: &crate::routes::BoundRoute,
    msg: &InboundMessage,
    root: Option<&str>,
) -> String {
    ConversationKey::of(&route.agent, &route.transport, &msg.conversation, None)
        .slack_room(root)
        .journal_stem()
}

fn joined(prompt: &[(String, String)]) -> String {
    prompt
        .iter()
        .map(|(_, text)| text.as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

#[derive(Default)]
struct Requests(Mutex<Vec<(Vec<String>, Option<usize>)>>);

struct RecordingModel {
    script: ScriptedModel,
    requests: Arc<Requests>,
}

impl ModelFactory for Arc<RecordingModel> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::clone(self) as SharedModel)
    }
}

impl ChatModel for RecordingModel {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.requests.0.lock().push((
            messages
                .iter()
                .map(|message| {
                    let (role, text) = message_text(message);
                    format!("{role}\n{text}")
                })
                .collect(),
            options.stable_system(),
        ));
        self.script.complete(messages, tools, options, on_event)
    }
}

async fn prefix_scenario(level: MemoryLevel) -> Vec<(Vec<String>, Option<usize>)> {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        (0..4).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let requests = Arc::new(Requests::default());
    let model = Arc::new(RecordingModel {
        script: ScriptedModel(ModelScript::new([
            answer("A1-REPLY"),
            answer("A2-REPLY"),
            answer("B-REPLY"),
            answer("A3-REPLY"),
        ])),
        requests: Arc::clone(&requests),
    });
    let runner = journaled_runner(broker, Arc::new(model), journal.path());
    let mut route = level_route(level);
    if let MemoryPolicy::Persistent(window) = &mut route.memory {
        window.limits.max_turns = 3;
    }
    let knobs = route.memory_knobs.as_mut().unwrap();
    knobs.journal_projection = crate::config::memory::JournalProjection::Ladder;
    knobs.hot_turns = std::num::NonZeroUsize::new(2).unwrap();
    knobs.summaries = Some(crate::config::memory::ResolvedSummaries {
        model: crate::config::memory::SummaryModel::Named("summary".to_owned()),
        parts: vec![std::num::NonZeroU32::new(64).unwrap()],
        max_input_bytes: std::num::NonZeroU32::new(2 * 1024 * 1024).unwrap(),
        attachments: Default::default(),
    });
    let a = "1700000000.000001";
    let b = "1700000000.000003";
    let turns = [
        room_message("u1", a, a, "A1-QUESTION"),
        room_message("u1", "1700000000.000002", a, "A2-QUESTION"),
        room_message("u1", b, b, "B-QUESTION"),
        room_message("u1", "1700000000.000004", a, "A3-QUESTION"),
    ];
    let first_stem = room_stem(
        &route,
        &turns[0],
        (level == MemoryLevel::Thread).then_some(a),
    );
    let driver = Arc::new(RoomDriver::default());
    for (index, inbound) in turns.into_iter().enumerate() {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        if index == 0 {
            assert!(
                runner
                    .journal
                    .as_ref()
                    .unwrap()
                    .write_slot(
                        &first_stem,
                        crate::memory::record::SlotLine {
                            at_ms: 1,
                            record: crate::memory::record::RecordId(std::num::NonZeroU64::MIN),
                            part: std::num::NonZeroU8::MIN,
                            slot: crate::memory::record::Slot::Generated("A1-SUMMARY".to_owned()),
                            subject: crate::memory::record::Subject::Record,
                        },
                    )
                    .unwrap()
            );
        }
    }
    let recorded = requests.0.lock().clone();
    assert_eq!(recorded.len(), 4);
    recorded
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_level_group_turn_extends_its_own_prefix_byte_for_byte() {
    let recorded = prefix_scenario(MemoryLevel::Thread).await;
    let (second, _) = &recorded[1];
    let (third, _) = &recorded[3];
    let history = second.len() - 2;
    assert!(
        second[history]
            .starts_with("system\n[gateway: memory]\nThis conversation is a Slack group DM.")
    );
    assert!(second[..history].join("").contains("A1-QUESTION"));
    assert_eq!(third[..history], second[..history]);
    let third = third.join("");
    assert!(third.contains("A2-QUESTION"), "{third}");
    assert!(
        !third.contains("B-QUESTION") && !third.contains("A1-SUMMARY"),
        "{third}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_level_group_turn_loses_its_prefix_when_a_sibling_moves_the_hot_boundary() {
    let recorded = prefix_scenario(MemoryLevel::Channel).await;
    let (second, second_stable) = &recorded[1];
    let (third, third_stable) = &recorded[3];
    let stable = second_stable.expect("a stable system breakpoint");
    assert_eq!(*third_stable, Some(stable));
    assert_eq!(third[..stable], second[..stable]);
    let history = second.len() - 2;
    assert!(second[..history].join("").contains("A1-QUESTION"));
    assert_ne!(third[..history], second[..history]);
    // Ordered A1, A2, B: A3 recalls A1 as its summary, then A2 and B native.
    let recalled = third[..third.len() - 1].join("");
    let at = |marker: &str| {
        recalled
            .find(marker)
            .unwrap_or_else(|| panic!("{marker} in {recalled}"))
    };
    assert!(!recalled.contains("A1-QUESTION"), "{recalled}");
    assert!(at("A1-SUMMARY") < at("A2-QUESTION"));
    assert!(at("A2-QUESTION") < at("B-QUESTION"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_follow_rooms_turns_share_tools_and_the_head_before_history() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        (0..4).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let script = ModelScript::new([
        answer("SEED-REPLY"),
        answer("A1-REPLY"),
        answer("F-REPLY"),
        answer("A2-REPLY"),
    ]);
    let requests = Arc::new(Requests::default());
    let model = Arc::new(RecordingModel {
        script: ScriptedModel(Arc::clone(&script)),
        requests: Arc::clone(&requests),
    });
    let mut runner = journaled_runner(broker, Arc::new(model), journal.path());
    let (route, followed) = followed_room(&mut runner, "FOLLOW-ROOT");
    let MessageId::Follow(root, invitation) = followed.message_id else {
        panic!("the followed room starts from a follow turn");
    };
    let addressed = |id: &str, text: &str| {
        let mut msg = room_message("u1", id, &root, text);
        msg.addressed = Some(true);
        msg.assets.clear();
        msg
    };
    let follow_id = "1700000000.000004";
    let mut follow = room_message("u1", follow_id, &root, "F-QUESTION");
    follow.addressed = Some(false);
    follow.assets.clear();
    follow.message_id = MessageId::Follow(follow_id.into(), invitation);
    let driver = Arc::new(RoomDriver::default());
    for inbound in [
        addressed("1700000000.000002", "SEED-QUESTION"),
        addressed("1700000000.000003", "A1-QUESTION"),
        follow,
        addressed("1700000000.000005", "A2-QUESTION"),
    ] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let recorded = requests.0.lock().clone();
    assert_eq!(recorded.len(), 4);
    let tools = script.tools.lock().clone();
    let heads = recorded[1..]
        .iter()
        .map(|(messages, _)| {
            messages
                .iter()
                .take_while(|message| message.starts_with("system\n"))
                .cloned()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(heads[0].len(), 2, "the system prompt and the memory notice");
    for measured in 2..=3 {
        assert_eq!(tools[measured], tools[1], "tools of request {measured}");
        assert_eq!(heads[measured - 1], heads[0], "head of request {measured}");
    }
}

fn router_answer() -> Vec<u8> {
    let body = concat!(
        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    );
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn automatic_router(server: &LoopbackServer) -> Arc<dyn ModelFactory> {
    use dekopon_model::{
        inference::ModelClient,
        openrouter::{
            OpenRouterClient,
            settings::{Cache, CacheStyle, Settings},
        },
    };
    let client = OpenRouterClient::new(
        "anthropic/test",
        "synthetic-key".into(),
        Duration::from_secs(5),
        Settings {
            cache: Some(Cache {
                style: CacheStyle::Automatic,
                ttl: None,
            }),
            ..Settings::default()
        },
        &[],
    )
    .unwrap()
    .with_loopback_endpoint(&format!("{}/router/chat/completions", server.url()))
    .unwrap();
    Arc::new(super::task_time::WireModels(Arc::new(
        ModelClient::OpenRouter(client),
    )))
}

#[derive(serde::Deserialize)]
struct WireRequest {
    messages: Vec<Box<serde_json::value::RawValue>>,
    tools: Box<serde_json::value::RawValue>,
}

fn wire_requests(server: LoopbackServer) -> Vec<WireRequest> {
    let requests = server
        .recorded()
        .iter()
        .map(|request| {
            let text = std::str::from_utf8(request).unwrap();
            serde_json::from_str(text.split_once("\r\n\r\n").unwrap().1).unwrap()
        })
        .collect();
    server.join();
    requests
}

fn assert_each_turn_starts_with_the_last(measured: &[WireRequest]) {
    for (turn, pair) in measured.windows(2).enumerate() {
        let [previous, next] = pair else {
            unreachable!("windows of two")
        };
        assert_eq!(
            previous.tools.get(),
            next.tools.get(),
            "tools of turn {turn}"
        );
        assert!(next.messages.len() > previous.messages.len());
        for (index, message) in previous.messages.iter().enumerate() {
            assert_eq!(
                message.get(),
                next.messages[index].get(),
                "message {index} of turn {turn}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_request_journal_turn_starts_the_next_turns_first_request() {
    let directory = temporary();
    let journal = temporary();
    let server = LoopbackServer::sequence(std::iter::repeat_n(router_answer(), 4));
    let (broker, _) = stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
    let runner = journaled_runner(broker, automatic_router(&server), journal.path());
    let route = persistent_route(model_config(), recall_window(RecallSource::Journal));
    let driver = Arc::new(RecordingDriver::default());
    for text in ["SEED", "FIRST", "SECOND", "THIRD"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.replies(), ["done"; 4]);
    assert_each_turn_starts_with_the_last(&wire_requests(server)[1..]);

    let directory = temporary();
    let journal = temporary();
    let rate_limited =
        b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let server = LoopbackServer::sequence([
        router_answer(),
        rate_limited.to_vec(),
        router_answer(),
        router_answer(),
        router_answer(),
    ]);
    let (broker, _) = stub_broker(
        directory.path(),
        (0..5).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let mut runner = journaled_runner(broker, automatic_router(&server), journal.path());
    let (route, followed) = followed_room(&mut runner, "FOLLOW-ROOT");
    let MessageId::Follow(root, invitation) = followed.message_id else {
        panic!("the followed room starts from a follow turn");
    };
    let addressed = |id: &str, text: &str| {
        let mut msg = room_message("u1", id, &root, text);
        msg.addressed = Some(true);
        msg.assets.clear();
        msg
    };
    let follow_id = "1700000000.000005";
    let mut follow = addressed(follow_id, "FOLLOW-QUESTION");
    follow.addressed = Some(false);
    follow.message_id = MessageId::Follow(follow_id.into(), invitation);
    let driver = Arc::new(RoomDriver::default());
    for inbound in [
        addressed("1700000000.000002", "SEED-QUESTION"),
        addressed("1700000000.000003", "FAILED-QUESTION"),
        addressed("1700000000.000004", "FIRST-QUESTION"),
        follow,
        addressed("1700000000.000006", "THIRD-QUESTION"),
    ] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let requests = wire_requests(server);
    assert_eq!(requests.len(), 5);
    assert!(
        requests[2]
            .messages
            .last()
            .unwrap()
            .get()
            .contains("the previous turn stopped before answering")
    );
    assert_each_turn_starts_with_the_last(&requests[2..]);
}

fn before_the_message(request: &WireRequest) -> (usize, Value) {
    let at = request.messages.len() - 2;
    (
        at,
        serde_json::from_str(request.messages[at].get()).unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn the_memory_notice_keeps_each_request_a_prefix_of_the_next_from_the_first_turn() {
    let directory = temporary();
    let journal = temporary();
    let server = LoopbackServer::sequence(std::iter::repeat_n(router_answer(), 2));
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let runner = journaled_runner(broker, automatic_router(&server), journal.path());
    let route = persistent_route(model_config(), recall_window(RecallSource::Journal));
    let driver = Arc::new(RecordingDriver::default());
    for text in ["FIRST", "SECOND"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.replies(), ["done"; 2]);
    assert_each_turn_starts_with_the_last(&wire_requests(server));

    let directory = temporary();
    let journal = temporary();
    let server = LoopbackServer::sequence(std::iter::repeat_n(router_answer(), 2));
    let (broker, _) = stub_broker(
        directory.path(),
        (0..2).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let mut runner = journaled_runner(broker, automatic_router(&server), journal.path());
    let (mut route, followed) = followed_room(&mut runner, "FOLLOW-ROOT");
    if let MemoryPolicy::Persistent(window) = &mut route.memory {
        window.level = MemoryLevel::Thread;
    }
    let root = followed.conversation.thread.unwrap();
    let driver = Arc::new(RoomDriver::default());
    for (id, text) in [
        ("1700000000.000002", "FIRST-QUESTION"),
        ("1700000000.000003", "SECOND-QUESTION"),
    ] {
        let mut msg = room_message("u1", id, &root, text);
        msg.addressed = Some(true);
        msg.assets.clear();
        run_session(
            Arc::clone(&runner),
            route.clone(),
            msg,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let requests = wire_requests(server);
    assert_eq!(requests.len(), 2);
    let missing = "none are in your memory";
    let (at, note) = before_the_message(&requests[0]);
    assert_eq!(note["role"], "system");
    assert!(requests[0].messages[at].get().contains(missing));
    assert!(!requests[0].messages[1].get().contains(missing));
    assert_eq!(
        requests[1].messages[at].get(),
        requests[0].messages[at].get()
    );
    assert_each_turn_starts_with_the_last(&requests);

    let directory = temporary();
    let journal = temporary();
    let server = LoopbackServer::sequence(std::iter::repeat_n(router_answer(), 2));
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let runner = journaled_runner(broker, automatic_router(&server), journal.path());
    let mut window = recall_window(RecallSource::Journal);
    window.limits.max_turns = 2;
    let route = persistent_route(model_config(), window);
    let first = message("FIRST");
    let stem = ConversationKey::of(
        &route.agent,
        &route.transport,
        &first.conversation,
        Some(first.subject.name()),
    )
    .journal_stem();
    for record in 1..=5 {
        append_captured(
            runner.journal.as_ref().unwrap(),
            &stem,
            &["cli-probe.upper"],
            &captured(&format!("OLD-{record}"), Some("old answer")),
        );
    }
    let driver = Arc::new(RecordingDriver::default());
    for inbound in [first, message("SECOND")] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let requests = wire_requests(server);
    assert_eq!(requests.len(), 2);
    let notices: Vec<_> = requests
        .iter()
        .map(|request| before_the_message(request).1)
        .collect();
    assert!(
        notices
            .iter()
            .all(|note| note["content"].to_string().contains("Turns before record"))
    );
    assert_ne!(notices[0], notices[1]);
    assert_each_turn_starts_with_the_last(&requests);
}

#[tokio::test(flavor = "current_thread")]
async fn a_group_dm_turn_reports_its_notice_kinds_in_fact_order() {
    use tracing_subscriber::layer::SubscriberExt as _;
    let notices = super::memory_notice::Notices::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(notices.clone()));
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        (0..2).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let models = ModelScript::new([answer("one"), answer("two")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let route = room_route();
    let root = "1700000000.000001";
    let driver = Arc::new(RoomDriver::default());
    for (id, text) in [(root, "FIRST"), ("1700000000.000002", "SECOND")] {
        let mut msg = room_message("u1", id, root, text);
        msg.assets.clear();
        run_session(
            Arc::clone(&runner),
            route.clone(),
            msg,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert!(joined(&models.prompt(1)).contains("FIRST"));
    let events = notices.0.lock();
    assert_eq!(events.len(), 2);
    for event in events.iter() {
        assert_eq!(
            event["memory.notice.kinds"],
            json!(["fidelity", "slack-group-dm"])
        );
    }
}

fn router_step(delta: serde_json::Value) -> Vec<u8> {
    let body = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"index":0,"delta":delta,"finish_reason":"tool_calls"}]})
    );
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn router_call(id: &str, name: &str, command: &str) -> serde_json::Value {
    json!({"index":0,"id":id,"type":"function","function":{
        "name":name,"arguments":json!({"command":command}).to_string()
    }})
}

#[tokio::test(flavor = "multi_thread")]
async fn a_multi_step_journal_turn_starts_the_next_turns_first_request() {
    let directory = temporary();
    let journal = temporary();
    let long_id = "c".repeat(1025);
    let mut future_call = router_call(&long_id, "bash", "printf third");
    future_call["future"] = json!({"keep":3});
    let second = router_call("call-bash", "bash", "printf bash");
    let mut unknown = router_call("call-unknown-2", "nope", "x");
    unknown["index"] = json!(1);
    let server = LoopbackServer::sequence([
        router_answer(),
        router_step(json!({"tool_calls":[router_call("call-1", "bash", "printf one")]})),
        router_step(json!({"tool_calls":[router_call("call-2", "bash", "printf two")]})),
        router_step(json!({
            "content":"thinking aloud",
            "reasoning_details":[{"index":0,"type":"reasoning.encrypted","id":"r0","format":"opaque","data":"cipher"}],
            "tool_calls":[future_call]
        })),
        router_answer(),
        router_step(json!({"tool_calls":[router_call("call-unknown-1", "nope", "x")]})),
        router_step(json!({"tool_calls":[second, unknown]})),
        router_answer(),
    ]);
    let (broker, _) = stub_broker(directory.path(), listings(16, &["cli-probe.upper"])).await;
    let runner = journaled_runner(broker, automatic_router(&server), journal.path());
    let route = persistent_route(model_config(), recall_window(RecallSource::Journal));
    let driver = Arc::new(RecordingDriver::default());
    for text in ["SEED", "FIRST", "SECOND", "THIRD"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message(text),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let requests = <[WireRequest; 8]>::try_from(wire_requests(server));
    let Ok([.., first_last, second_first, second_last, third_first]) = requests else {
        panic!("eight requests");
    };
    assert_each_turn_starts_with_the_last(&[first_last, second_first]);
    let after = second_last.messages.len();
    let replayed: serde_json::Value =
        serde_json::from_str(third_first.messages[after].get()).unwrap();
    assert_eq!(replayed["role"], "assistant");
    assert_eq!(
        replayed["tool_calls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|call| call["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["call-bash"]
    );
    let result: serde_json::Value =
        serde_json::from_str(third_first.messages[after + 1].get()).unwrap();
    assert_eq!(result["role"], "tool");
    assert_eq!(result["tool_call_id"], "call-bash");
    assert_each_turn_starts_with_the_last(&[second_last, third_first]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rule_from_one_group_post_stays_in_its_thread_unless_the_route_pools_the_channel() {
    for level in [MemoryLevel::Thread, MemoryLevel::Channel] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            (0..4).map(|_| mapped("alice", "cli-probe.upper")).collect(),
        )
        .await;
        let models = ModelScript::new((0..4).map(|_| answer("ok")));
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let route = level_route(level);
        let first = "1700000000.000001";
        let second = "1700000000.000002";
        let driver = Arc::new(RoomDriver::default());
        for inbound in [
            room_message("u1", first, first, "RULE-MARKER: answer in haiku"),
            room_message("u1", second, second, "a second top-level post"),
            room_message("u1", "1700000000.000003", first, "a reply under the rule"),
            room_message("u1", "1700000000.000004", second, "a reply elsewhere"),
        ] {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        assert_eq!(models.requests(), 4);
        let recalls = (1..4)
            .map(|index| joined(&models.prompt(index)).contains("RULE-MARKER"))
            .collect::<Vec<_>>();
        let expected = match level {
            MemoryLevel::Thread => [false, true, false],
            MemoryLevel::Channel => [true, true, true],
        };
        assert_eq!(recalls, expected, "{level:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn group_threads_write_one_room_journal_each_unless_the_route_pools_the_channel() {
    for (level, files) in [(MemoryLevel::Thread, 2), (MemoryLevel::Channel, 1)] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            (0..2).map(|_| mapped("alice", "cli-probe.upper")).collect(),
        )
        .await;
        let models = ModelScript::new((0..2).map(|_| answer("ok")));
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let route = level_route(level);
        let driver = Arc::new(RoomDriver::default());
        for root in ["1700000000.000001", "1700000000.000002"] {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                room_message("u1", root, root, "question"),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        let rooms = std::fs::read_dir(journal.path().join(route.agent.as_str()))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| {
                name.starts_with(crate::conversation::ROOM_JOURNAL_PREFIX)
                    && name.ends_with(".jsonl")
            })
            .count();
        assert_eq!(rooms, files, "{level:?}");
    }
}

fn read_record(id: &str, record: u64) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: id.into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: "read_memory_record".to_owned(),
                arguments: json!({"recordId": record, "representationId": "native"}).to_string(),
            },
        }],
        None,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_tools_on_a_group_thread_cannot_read_a_sibling_thread_record() {
    for level in [MemoryLevel::Thread, MemoryLevel::Channel] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            (0..2).map(|_| mapped("alice", "cli-probe.upper")).collect(),
        )
        .await;
        let models =
            ModelScript::new([answer("ok"), read_record("memory-call", 1), answer("done")]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let route = level_route(level);
        let driver = Arc::new(RoomDriver::default());
        for root in ["1700000000.000001", "1700000000.000002"] {
            let text = if root.ends_with('1') {
                "SIBLING-MARKER"
            } else {
                "read record one"
            };
            run_session(
                Arc::clone(&runner),
                route.clone(),
                room_message("u1", root, root, text),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        assert_eq!(models.requests(), 3);
        let prompt = models.prompt(2);
        let (role, result) = prompt.last().unwrap();
        assert_eq!(role, "tool");
        match level {
            MemoryLevel::Thread => assert!(
                result.contains(
                    &dekopon_agent::memory_tools::MemoryRefusal::RecordUnknown.to_string()
                ),
                "{result}"
            ),
            MemoryLevel::Channel => assert!(result.contains("SIBLING-MARKER"), "{result}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unregistered_group_row_lands_and_dedupes_in_its_own_thread_stem() {
    for level in [MemoryLevel::Thread, MemoryLevel::Channel] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            (0..2)
                .map(|_| ResponseEnvelope::session_refused(&SessionRefusal::UnmappedSubject))
                .collect(),
        )
        .await;
        let models = ModelScript::forbidden();
        let route = level_route(level);
        let id = "1700000000.000003";
        let (first, second) = ("1700000000.000001", "1700000000.000002");
        let driver = Arc::new(RoomDriver::default());
        for root in [first, second] {
            let runner = journaled_runner(
                broker.clone(),
                Arc::new(Arc::clone(&models)),
                journal.path(),
            );
            run_session(
                runner,
                route.clone(),
                room_message("u3", id, root, "UNMAPPED-TEXT"),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        let msg = room_message("u3", id, first, "");
        let rows = |root| {
            let path = journal
                .path()
                .join(room_stem(&route, &msg, root))
                .with_extension("jsonl");
            if path.exists() {
                journal_records(&path).len()
            } else {
                0
            }
        };
        match level {
            MemoryLevel::Thread => {
                assert_eq!(rows(Some(first)), 1);
                assert_eq!(rows(Some(second)), 1);
                assert_eq!(rows(None), 0);
            }
            MemoryLevel::Channel => {
                assert_eq!(rows(None), 1);
                assert_eq!(rows(Some(first)), 0);
            }
        }
    }
}

const MOVED_AT: &str = "1700000000.000050";
const MOVE_HEADER: &str =
    "[gateway: earlier messages visible in this Slack group when membership changed]";

struct MovedDriver {
    replies: RoomDriver,
    threads: Vec<(&'static str, Vec<crate::transport::PastMessage>)>,
    dropped: usize,
    reads: Mutex<Vec<Option<String>>>,
}

impl MovedDriver {
    fn new(
        threads: Vec<(&'static str, Vec<crate::transport::PastMessage>)>,
        dropped: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            replies: RoomDriver::default(),
            threads,
            dropped,
            reads: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl ChatDriver for MovedDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        self.replies.attachments_per_reply()
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        self.replies.reply(target, reply).await
    }

    fn history(&self) -> Option<&dyn crate::transport::ChatHistory> {
        Some(self)
    }
}

#[async_trait]
impl crate::transport::ChatHistory for MovedDriver {
    async fn recent(
        &self,
        _conversation: &Conversation,
        _after: Option<&str>,
        _before: Option<&str>,
        _limit: usize,
    ) -> Result<Vec<crate::transport::PastMessage>, TransportError> {
        Ok(Vec::new())
    }

    async fn shared_at_group_move(
        &self,
        conversation: &Conversation,
        _after: SystemTime,
        _before: &str,
        _known_roots: &std::collections::HashSet<String>,
        _limit: usize,
    ) -> Result<Option<crate::transport::GroupMove>, TransportError> {
        let thread = conversation.thread.as_deref();
        self.reads.lock().push(thread.map(str::to_owned));
        if thread.is_some_and(|root| root > MOVED_AT) {
            return Ok(None);
        }
        Ok(Some(crate::transport::GroupMove {
            at: MOVED_AT.to_owned(),
            messages: self
                .threads
                .iter()
                .filter(|(root, _)| thread.is_none_or(|thread| thread == *root))
                .flat_map(|(_, rows)| rows.iter().cloned())
                .collect(),
            existing_members: 3,
            new_members: 1,
            dropped: self.dropped,
            capped: false,
        }))
    }
}

async fn moved_turns(
    level: MemoryLevel,
    driver: &Arc<MovedDriver>,
    turns: Vec<InboundMessage>,
) -> Vec<String> {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        turns
            .iter()
            .map(|_| mapped("alice", "cli-probe.upper"))
            .collect(),
    )
    .await;
    let models = ModelScript::new(turns.iter().map(|_| answer("ok")));
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let mut route = level_route(level);
    if let MemoryPolicy::Persistent(window) = &mut route.memory {
        window.limits.max_bytes = 8 * 1024;
    }
    let count = turns.len();
    for inbound in turns {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    (0..count)
        .map(|index| joined(&models.prompt(index)))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn each_moved_thread_sees_only_its_own_moved_rows_unless_the_route_pools_the_channel() {
    let (a, b) = ("1700000000.000010", "1700000000.000020");
    for level in [MemoryLevel::Thread, MemoryLevel::Channel] {
        let driver = MovedDriver::new(
            vec![
                (
                    a,
                    vec![
                        bot_past(a, "A-MOVED"),
                        bot_past("1700000000.000011", "A-REPLY"),
                    ],
                ),
                (b, vec![bot_past(b, "B-MOVED")]),
            ],
            0,
        );
        let prompts = moved_turns(
            level,
            &driver,
            vec![
                room_message("u1", "1700000000.000060", a, "in thread a"),
                room_message("u1", "1700000000.000061", b, "in thread b"),
            ],
        )
        .await;
        let shown =
            |prompt: &str| ["A-MOVED", "A-REPLY", "B-MOVED"].map(|text| prompt.contains(text));
        match level {
            MemoryLevel::Thread => {
                assert_eq!(shown(&prompts[0]), [true, true, false], "{}", prompts[0]);
                assert_eq!(shown(&prompts[1]), [false, false, true], "{}", prompts[1]);
                assert_eq!(
                    *driver.reads.lock(),
                    [Some(a.to_owned()), Some(b.to_owned())]
                );
            }
            MemoryLevel::Channel => {
                assert_eq!(shown(&prompts[0]), [true, true, true], "{}", prompts[0]);
                assert_eq!(*driver.reads.lock(), [None, None]);
            }
        }
        let posted = driver.replies.0.lock();
        assert!(posted.iter().all(|(_, text)| text == "ok"), "{posted:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_post_move_top_level_post_gets_the_moved_block_only_when_the_route_pools_the_channel() {
    for level in [MemoryLevel::Thread, MemoryLevel::Channel] {
        let driver = MovedDriver::new(
            vec![(
                "1700000000.000010",
                vec![bot_past("1700000000.000010", "MOVED-MARKER")],
            )],
            0,
        );
        let post = "1700000000.000070";
        let prompts = moved_turns(
            level,
            &driver,
            vec![room_message("u1", post, post, "after the move")],
        )
        .await;
        let pooled = level == MemoryLevel::Channel;
        assert_eq!(prompts[0].contains(MOVE_HEADER), pooled, "{}", prompts[0]);
        assert_eq!(
            prompts[0].contains("MOVED-MARKER"),
            pooled,
            "{}",
            prompts[0]
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_moved_reply_over_the_budget_keeps_the_oldest_moved_rows_and_logs_the_splice() {
    let (capture, _guard) = crate::tests::capture_spans();
    let root = "1700000000.000010";
    let essay = "E".repeat(6 * 1024);
    let driver = MovedDriver::new(
        vec![(
            root,
            vec![
                bot_past(root, "OLDEST-ROOT"),
                bot_past("1700000000.000011", "OLDEST-REPLY"),
                bot_past("1700000000.000012", &essay),
                bot_past("1700000000.000013", "NEWER-REPLY"),
            ],
        )],
        2,
    );
    let prompts = moved_turns(
        MemoryLevel::Thread,
        &driver,
        vec![room_message(
            "u1",
            "1700000000.000060",
            root,
            "in the thread",
        )],
    )
    .await;
    let prompt = &prompts[0];
    assert!(
        prompt.contains("OLDEST-ROOT") && prompt.contains("OLDEST-REPLY"),
        "{prompt}"
    );
    assert!(
        !prompt.contains(&essay) && !prompt.contains("NEWER-REPLY"),
        "{prompt}"
    );
    assert!(
        prompt.contains("[gateway: newest of these messages left out: 4]"),
        "{prompt}"
    );
    let events = capture.events_where("dekopon_gatewayd", &[("event", "gateway_room_moved")]);
    assert_eq!(events.len(), 1);
    for (field, value) in [
        ("moved.ts", MOVED_AT),
        ("moved.members.existing", "3"),
        ("moved.members.new", "1"),
        ("moved.rows.seen", "6"),
        ("moved.rows.injected", "2"),
        ("moved.rows.dropped.limit", "2"),
        ("moved.rows.dropped.budget", "2"),
        ("moved.capped", "false"),
    ] {
        assert_eq!(events[0].field(field), Some(value), "{field}");
    }
    let recorded = format!("{:?}", events[0]);
    assert!(!recorded.contains("OLDEST"), "{recorded}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_thread_on_a_journal_route_is_a_room_only_when_invited_or_followed() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"][0]["transport"] = json!("scientist-slack");
    doc["routes"][0]["conversation"] = json!({"kind": ["thread"]});
    doc["routes"][0]["memory"] = json!({"mode": "persistent", "recall": "journal"});
    doc["transports"][0] = json!({"name": "scientist-slack", "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"journal": {"path": directory.path().join("journal")},
        "assets": {"path": directory.path().join("assets")}});
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    let invited_root = "1700000000.000002";
    let invited_thread = Conversation {
        kind: ConversationKind::Thread,
        container: Some(TEAM.to_owned()),
        id: "g0123abc".to_owned(),
        thread: Some(invited_root.to_owned()),
    };
    table
        .stay_and_write(
            &routes.routes()[0].follow_key(&invited_thread),
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
        )
        .unwrap();
    let generation = crate::gateway::CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    generation.set_follow(Some(table));
    let event = |ts: &str, root: &str| {
        let mut event = channel_message("u9xyz", ts, Some(root), "<@u0botbot> hello");
        event["channel"] = json!("g0123abc");
        event["channel_type"] = json!("group");
        event
    };
    let socket = spawn_socket_mock(vec![
        events_envelope("uninvited", event("1700000000.000011", "1700000000.000001")),
        events_envelope("invited", event("1700000000.000012", invited_root)),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base).with_generation(generation);
    transport.connect().await.unwrap();
    let uninvited = next_message(&mut transport).await;
    let invited = next_message(&mut transport).await;
    assert!(!uninvited.slack_private_follow);
    assert!(uninvited.slack_room_text.is_none());
    assert!(invited.slack_private_follow);
    assert!(invited.slack_room_text.is_some());

    let broker_directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        broker_directory.path(),
        (0..2).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let models = ModelScript::new((0..2).map(|_| answer("ok")));
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let mut route = persistent_route(model_config(), recall_window(RecallSource::Journal));
    route.transport = "scientist-slack".to_owned();
    let shared = ConversationKey::of(
        &route.agent,
        &route.transport,
        &uninvited.conversation,
        None,
    )
    .journal_stem();
    for inbound in [uninvited, invited] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::new(RoomDriver::default()) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let files = journal_files(journal.path(), &route);
    assert_eq!(files.len(), 2, "{files:?}");
    assert!(files.contains(&format!("{}.jsonl", shared.split_once('/').unwrap().1)));
    assert_eq!(
        files
            .iter()
            .filter(|name| name.starts_with(crate::conversation::ROOM_JOURNAL_PREFIX))
            .count(),
        1,
        "{files:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn another_group_speaker_recalls_nothing_from_before_a_room_timeout() {
    let root = "1700000000.000001";
    for (level, bob_root) in [
        (MemoryLevel::Thread, root),
        (MemoryLevel::Channel, "1700000000.000009"),
    ] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            vec![
                mapped("alice", "cli-probe.upper"),
                mapped("alice", "cli-probe.upper"),
                mapped("bob", "cli-probe.upper"),
            ],
        )
        .await;
        let mut runner = journaled_runner(
            broker,
            Arc::new(ModelScript::new([answer("FIRST-ANSWER")])),
            journal.path(),
        );
        let mut route = level_route(level);
        route.max_duration = Some(Duration::from_secs(30));
        let driver = Arc::new(RoomDriver::default());
        run_session(
            Arc::clone(&runner),
            route.clone(),
            room_message("u1", root, root, "FIRST-QUESTION"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let (model, session) = begin_parked_turn(
            &mut runner,
            route.clone(),
            room_message("u1", "1700000000.000002", root, "LONG-QUESTION"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        finish_wall_clock_turn(&model, session).await;
        let next = ModelScript::new([answer("fresh")]);
        Arc::get_mut(&mut runner).unwrap().models =
            Arc::new(ModelCache::new(Arc::new(Arc::clone(&next))));
        run_session(
            runner,
            route,
            room_message("u2", "1700000000.000003", bob_root, "BOB-QUESTION"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let prompt = joined(&next.prompt(0));
        assert!(prompt.contains("BOB-QUESTION"), "{level:?}: {prompt}");
        assert!(
            ["FIRST-QUESTION", "FIRST-ANSWER", "LONG-QUESTION"]
                .iter()
                .all(|text| !prompt.contains(text)),
            "{level:?}: {prompt}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn another_speaker_in_a_timed_out_private_thread_hits_the_seal() {
    for still_followed in [false, true] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            vec![
                mapped("alice", "cli-probe.upper"),
                mapped("bob", "cli-probe.upper"),
            ],
        )
        .await;
        let mut runner =
            journaled_runner(broker, Arc::new(ModelScript::forbidden()), journal.path());
        let mut route = room_route();
        route.conversation.kind = ConversationKindMatch::Kinds(vec![ConversationKind::Thread]);
        route.max_duration = Some(Duration::from_secs(30));
        let root = "1700000000.000001";
        let in_thread = |user: &str, id: &str, followed: bool| {
            let mut inbound = room_message(user, id, root, "question");
            inbound.conversation.kind = ConversationKind::Thread;
            inbound.slack_private_follow = followed;
            inbound
        };
        let driver = Arc::new(RoomDriver::default());
        let (model, session) = begin_parked_turn(
            &mut runner,
            route.clone(),
            in_thread("u1", root, true),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        finish_wall_clock_turn(&model, session).await;
        let next = ModelScript::new([answer("LEAKED")]);
        Arc::get_mut(&mut runner).unwrap().models =
            Arc::new(ModelCache::new(Arc::new(Arc::clone(&next))));
        run_session(
            runner,
            route,
            in_thread("u2", "1700000000.000002", still_followed),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert_eq!(next.requests(), 0, "still followed: {still_followed}");
        assert_eq!(
            driver.0.lock().last().unwrap().1,
            crate::session::SEALED_THREAD_REPLY
        );
    }
}

const ALICE_SENT: &[u8] = b"\x89PNG\r\n\x1a\nalice-sent";
const BOB_SENT: &[u8] = b"\x89PNG\r\n\x1a\nbob-sent";
const BOB_KEPT: &[u8] = b"\x89PNG\r\n\x1a\nbob-kept";
const LATER: &[u8] = b"\x89PNG\r\n\x1a\nlater";
const PHOTO: &[u8] = b"\x89PNG\r\n\x1a\nphoto";
const FIRST_ROOT_FILE: &[u8] = b"\x89PNG\r\n\x1a\nfirst-root";
const SECOND_ROOT_FILE: &[u8] = b"\x89PNG\r\n\x1a\nsecond-root";
const ROOT: &str = "1700000000.000001";

type Reply = (ResponseEnvelope, Vec<std::os::fd::OwnedFd>);

fn read_input(descriptor: std::os::fd::OwnedFd) -> Vec<u8> {
    use std::os::unix::fs::FileExt as _;
    let file = fs::File::from(descriptor);
    let mut bytes = vec![0; usize::try_from(file.metadata().unwrap().len()).unwrap()];
    file.read_exact_at(&mut bytes, 0).unwrap();
    bytes
}

async fn input_broker(
    directory: &Path,
    replies: Vec<Reply>,
) -> (ResolvedBroker, mpsc::UnboundedReceiver<(u64, Vec<u8>)>) {
    use std::os::fd::AsFd as _;
    let socket = directory.join("broker.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
    let (observed, inputs) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut replies = replies.into_iter().collect();
        while !VecDeque::is_empty(&replies) {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = DescriptorStream::new(stream);
            let (request, descriptors) = stream
                .read_frame::<RequestEnvelope>(FrameLimits::default())
                .await
                .unwrap();
            if let BrokerRequest::Run { assets, .. } = &request.request {
                for (row, descriptor) in assets.iter().zip(descriptors) {
                    observed.send((row.id, read_input(descriptor))).unwrap();
                }
            }
            let (response, attached) =
                dekopon_test_support::next_broker_reply(&request, &mut replies).unwrap();
            let passed: Vec<_> = attached.iter().map(|fd| fd.as_fd()).collect();
            stream
                .write_frame(&response, &passed, FrameLimits::default())
                .await
                .unwrap();
        }
    });
    (
        ResolvedBroker {
            socket_path: socket,
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
        },
        inputs,
    )
}

fn editor(principal: &str, distinct: &str) -> Reply {
    plain_response(ResponseEnvelope::chat_capabilities(
        vec![capability("gpt-image.edit"), capability(distinct)],
        vec!["gpt-image".to_owned()],
        BTreeMap::new(),
        None,
        Some(principal.parse().unwrap()),
    ))
}

fn alice() -> Reply {
    editor("alice", "cli-probe.upper")
}

fn bob() -> Reply {
    editor("bob", "cli-probe.reverse")
}

fn proposal(input: Value) -> Reply {
    plain_response(ResponseEnvelope::command_run(
        serde_json::from_value(
            json!({"outcome": "proposed", "capability": "gpt-image.edit", "input": input}),
        )
        .unwrap(),
    ))
}

fn edit(output: &[u8]) -> [Reply; 2] {
    [
        proposal(json!({"prompt": "edit"})),
        asset_response(output, "image/png"),
    ]
}

fn send(id: u64) -> [Reply; 2] {
    [proposal(json!({})), queued_response(id)]
}

fn edit_call(base: Option<u64>) -> AssistantTurn {
    script_call(&match base {
        Some(id) => format!("gpt-image edit --prompt edit --image chat-asset:{id}"),
        None => "gpt-image edit --prompt edit".to_owned(),
    })
}

fn said(user: &str, id: &str, root: &str, text: &str) -> InboundMessage {
    let mut inbound = room_message(user, id, root, text);
    inbound.assets.clear();
    inbound
}

fn upload(user: &str, id: &str, root: &str, file: &str) -> InboundMessage {
    let mut inbound = room_message(user, id, root, "here is a file");
    inbound.assets = vec![pending(file, "image/png", 9)];
    inbound
}

fn listed(prompt: &[(String, String)]) -> Vec<u64> {
    let (_, current) = prompt
        .iter()
        .rev()
        .find(|(role, _)| role == "user")
        .unwrap();
    let mut ids: Vec<u64> = current
        .lines()
        .filter_map(|line| {
            line.strip_prefix("  chat-asset:")?
                .split_once(' ')?
                .0
                .parse()
                .ok()
        })
        .collect();
    ids.sort_unstable();
    ids
}

fn minted(models: &ModelScript, request: usize, id: u64) -> bool {
    tool_message(models, request).contains(&format!("chat-asset:{id} ("))
}

fn unknown_asset(models: &ModelScript, request: usize) -> bool {
    tool_message(models, request)
        .contains(&dekopon_agent::attachment::ChatAssetRefusal::UnknownAsset.note())
}

struct Uploads {
    files: BTreeMap<String, &'static [u8]>,
    fetches: AtomicUsize,
}

impl Uploads {
    fn new(files: &[(&str, &'static [u8])]) -> Arc<Self> {
        Arc::new(Self {
            files: files
                .iter()
                .map(|(name, bytes)| (format!("F-{name}"), *bytes))
                .collect(),
            fetches: AtomicUsize::new(0),
        })
    }
}

impl AssetFetcher for Uploads {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        _: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        let bytes = if let AssetSourceRef::Slack { file_id, .. } = source {
            self.files.get(file_id).copied()
        } else {
            None
        };
        Box::pin(async move { bytes.map(<[u8]>::to_vec).ok_or(TransportError::Closed) })
    }
}

struct SharedRoom {
    _directory: tempfile::TempDir,
    journal: tempfile::TempDir,
    broker: ResolvedBroker,
    inputs: mpsc::UnboundedReceiver<(u64, Vec<u8>)>,
    models: Arc<ModelScript>,
    runner: Arc<SessionRunner>,
    route: crate::routes::BoundRoute,
    driver: Arc<RoomDriver>,
}

impl SharedRoom {
    async fn new(
        route: crate::routes::BoundRoute,
        replies: Vec<Reply>,
        turns: Vec<AssistantTurn>,
    ) -> Self {
        let directory = temporary();
        let journal = temporary();
        let (broker, inputs) = input_broker(directory.path(), replies).await;
        let models = ModelScript::new(turns);
        let runner = journaled_runner(
            broker.clone(),
            Arc::new(Arc::clone(&models)),
            journal.path(),
        );
        Self {
            _directory: directory,
            journal,
            broker,
            inputs,
            models,
            runner,
            route,
            driver: Arc::new(RoomDriver::default()),
        }
    }

    async fn with_three_outputs(replies: Vec<Reply>, turns: Vec<AssistantTurn>) -> Self {
        let room = Self::new(
            room_route(),
            [alice()]
                .into_iter()
                .chain(edit(ALICE_SENT))
                .chain(send(1002))
                .chain([bob()])
                .chain(edit(BOB_SENT))
                .chain(send(1003))
                .chain(edit(BOB_KEPT))
                .chain(replies)
                .collect(),
            [
                edit_call(None),
                script_call("gpt-image send"),
                answer("alice sent one"),
                edit_call(None),
                script_call("gpt-image send"),
                edit_call(None),
                answer("bob sent one and kept one"),
            ]
            .into_iter()
            .chain(turns)
            .collect(),
        )
        .await;
        room.turn(upload("u1", ROOT, ROOT, "photo.png")).await;
        room.turn(said("u2", "1700000000.000002", ROOT, "make two"))
            .await;
        room
    }

    async fn turn(&self, inbound: InboundMessage) {
        self.turn_on(&self.runner, &self.route, inbound).await;
    }

    async fn turn_on(
        &self,
        runner: &Arc<SessionRunner>,
        route: &crate::routes::BoundRoute,
        inbound: InboundMessage,
    ) {
        run_session(
            Arc::clone(runner),
            route.clone(),
            inbound,
            Arc::clone(&self.driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }

    fn inputs(&mut self) -> Vec<(u64, Vec<u8>)> {
        std::iter::from_fn(|| self.inputs.try_recv().ok()).collect()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_room_participant_draws_numbers_from_one_sequence_starting_at_1001() {
    let room = SharedRoom::with_three_outputs(Vec::new(), Vec::new()).await;
    assert_eq!(listed(&room.models.prompt(0)), [1001]);
    assert!(minted(&room.models, 1, 1002));
    assert!(minted(&room.models, 4, 1003));
    assert!(minted(&room.models, 6, 1004));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_participant_edits_another_participants_sent_or_unsent_output_by_its_bytes() {
    let mut room = SharedRoom::with_three_outputs(
        [alice()]
            .into_iter()
            .chain(edit(LATER))
            .chain([bob()])
            .chain(edit(LATER))
            .collect(),
        vec![
            edit_call(Some(1004)),
            answer("alice edited bob's kept output"),
            edit_call(Some(1002)),
            answer("bob edited alice's sent output"),
        ],
    )
    .await;
    room.turn(said("u1", "1700000000.000003", ROOT, "edit bob's"))
        .await;
    room.turn(said("u2", "1700000000.000004", ROOT, "edit alice's"))
        .await;
    assert_eq!(listed(&room.models.prompt(7)), [1001, 1002, 1003, 1004]);
    assert_eq!(
        room.inputs(),
        [(1004, BOB_KEPT.to_vec()), (1002, ALICE_SENT.to_vec())]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_participant_whose_slot_idled_out_rejoins_the_live_room_list() {
    let room = SharedRoom::with_three_outputs(
        [alice()].into_iter().chain(edit(LATER)).collect(),
        vec![edit_call(None), answer("alice is back")],
    )
    .await;
    let mut idle = room.route.clone();
    if let MemoryPolicy::Persistent(window) = &mut idle.memory {
        window.idle_timeout = Duration::ZERO;
    }
    let (capture, _guard) = capture_spans();
    room.turn_on(
        &room.runner,
        &idle,
        said("u1", "1700000000.000003", ROOT, "one more"),
    )
    .await;
    let idled = capture.events_where(
        "dekopon_gatewayd::conversation",
        &[
            ("event", "gateway_conversation_evicted"),
            ("reason", "idle"),
        ],
    );
    assert_eq!(idled.len(), 1);
    assert_eq!(listed(&room.models.prompt(7)), [1001, 1002, 1003, 1004]);
    assert!(minted(&room.models, 8, 1005));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_ends_the_room_and_numbering_starts_again_at_1001() {
    let mut room = SharedRoom::with_three_outputs(
        [alice()].into_iter().chain(edit(LATER)).collect(),
        vec![
            edit_call(None),
            edit_call(Some(1003)),
            answer("after restart"),
        ],
    )
    .await;
    room.inputs();
    let restarted = journaled_runner(
        room.broker.clone(),
        Arc::new(Arc::clone(&room.models)),
        room.journal.path(),
    );
    room.turn_on(
        &restarted,
        &room.route,
        said("u1", "1700000000.000003", ROOT, "after restart"),
    )
    .await;
    assert!(listed(&room.models.prompt(7)).is_empty());
    assert!(minted(&room.models, 8, 1001));
    assert!(unknown_asset(&room.models, 9));
    assert!(room.inputs().is_empty());
}

fn legacy_room(
    runner: &SessionRunner,
    route: &crate::routes::BoundRoute,
    inbound: &InboundMessage,
) {
    use dekopon_agent::memory::{CapturedTurn, Kept};
    let stem = room_stem(route, inbound, None);
    for number in 1..=9 {
        let id = format!("1600000000.00000{number}");
        runner
            .journal
            .as_ref()
            .unwrap()
            .append(
                &stem,
                &crate::journal::Entry {
                    at: SystemTime::now(),
                    grant: &crate::memory::record::GrantDigest::of(&[]),
                    captured: &CapturedTurn {
                        model: dekopon_model::model::ModelKey::new(
                            dekopon_model::model::Backend::OpenAiCompatible,
                            route.model.vendor_model(),
                        ),
                        original: Vec::new(),
                    },
                    keep: crate::journal::Keep::SlackRoom {
                        message: crate::memory::record::RoomMessage {
                            author: inbound.subject.name().clone(),
                            message_id: id.clone(),
                            native_root: id,
                        },
                        text: Kept::new(
                            &format!(
                                "[gateway: authenticated participant: alice]\nedit chat-asset:{number}"
                            ),
                            4096,
                        ),
                        steers: Vec::new(),
                        delivered_reply: Some(Kept::new(
                            &format!("Edited chat-asset:{number}."),
                            4096,
                        )),
                    },
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[],
                    inventory: &[],
                    next_asset_id: 1,
                },
            )
            .unwrap()
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_legacy_room_journal_naming_low_numbers_starts_at_1001_and_resolves_none() {
    let mut room = SharedRoom::new(
        room_route(),
        [alice()].into_iter().chain(edit(LATER)).collect(),
        vec![
            edit_call(None),
            edit_call(Some(3)),
            answer("after the upgrade"),
        ],
    )
    .await;
    let inbound = said("u1", ROOT, ROOT, "edit number three");
    legacy_room(&room.runner, &room.route, &inbound);
    room.turn(inbound).await;
    let prompt = room.models.prompt(0);
    assert!(joined(&prompt).contains("Edited chat-asset:9."));
    assert!(listed(&prompt).is_empty());
    assert!(minted(&room.models, 1, 1001));
    assert!(unknown_asset(&room.models, 2));
    assert!(room.inputs().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn sibling_group_threads_number_their_own_files_and_share_each_threads_list() {
    let mut room = SharedRoom::new(
        level_route(MemoryLevel::Thread),
        [alice(), bob(), alice()]
            .into_iter()
            .chain(edit(LATER))
            .collect(),
        vec![
            answer("one"),
            answer("two"),
            edit_call(Some(1001)),
            answer("edited the second root's file"),
        ],
    )
    .await;
    let uploads = Uploads::new(&[("one.png", FIRST_ROOT_FILE), ("two.png", SECOND_ROOT_FILE)]);
    Arc::get_mut(&mut room.runner)
        .unwrap()
        .asset_fetchers
        .insert("dev".to_owned(), uploads);
    let second = "1700000000.000002";
    room.turn(upload("u1", ROOT, ROOT, "one.png")).await;
    room.turn(upload("u2", second, second, "two.png")).await;
    room.turn(said("u1", "1700000000.000003", second, "edit that"))
        .await;
    assert_eq!(listed(&room.models.prompt(0)), [1001]);
    for request in [1, 2] {
        let prompt = room.models.prompt(request);
        assert_eq!(listed(&prompt), [1001]);
        let current = &prompt
            .iter()
            .rev()
            .find(|(role, _)| role == "user")
            .unwrap()
            .1;
        assert!(current.contains("two.png") && !current.contains("one.png"));
    }
    assert_eq!(room.inputs(), [(1001, SECOND_ROOT_FILE.to_vec())]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_job_wake_registers_its_file_outside_the_room() {
    let room = SharedRoom::new(
        room_route(),
        [alice(), alice()]
            .into_iter()
            .chain(edit(LATER))
            .chain([alice()])
            .chain(edit(LATER))
            .collect(),
        vec![
            answer("got it"),
            edit_call(None),
            answer("job done"),
            edit_call(None),
            answer("next"),
        ],
    )
    .await;
    room.turn(upload("u1", ROOT, ROOT, "photo.png")).await;
    let mut wake = said("u1", "1700000000.000002", ROOT, "job finished");
    wake.slack_room_text = None;
    wake.message_id = MessageId::Job {
        id: dekopon_process::JobId::new(1),
        agent: room.route.agent.clone(),
    };
    room.turn(wake).await;
    room.turn(said("u1", "1700000000.000003", ROOT, "and now"))
        .await;
    assert!(minted(&room.models, 2, 1));
    assert_eq!(listed(&room.models.prompt(3)), [1001]);
    assert!(minted(&room.models, 4, 1002));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_upload_used_in_its_own_turn_stays_on_disk_for_the_next_participant() {
    let mut room = SharedRoom::new(
        room_route(),
        [alice()]
            .into_iter()
            .chain(edit(LATER))
            .chain([bob()])
            .chain(edit(LATER))
            .collect(),
        vec![
            edit_call(Some(1001)),
            answer("alice edited the upload"),
            edit_call(Some(1001)),
            answer("bob edited the upload"),
        ],
    )
    .await;
    let assets = temporary();
    let uploads = Uploads::new(&[("photo.png", PHOTO)]);
    {
        let runner = Arc::get_mut(&mut room.runner).unwrap();
        let store = AssetStore::with_retention(
            1024,
            Duration::from_secs(3600),
            crate::config::DEFAULT_ASSET_RETENTION_BYTES,
        )
        .with_storage(assets.path())
        .unwrap();
        store
            .attach_journal(runner.journal.as_ref().unwrap())
            .unwrap();
        runner.assets = Arc::new(store);
        runner.asset_fetchers.insert(
            "dev".to_owned(),
            Arc::clone(&uploads) as Arc<dyn AssetFetcher>,
        );
    }
    room.turn(upload("u1", ROOT, ROOT, "photo.png")).await;
    room.turn(said("u2", "1700000000.000002", ROOT, "edit it too"))
        .await;
    assert_eq!(
        room.inputs(),
        [(1001, PHOTO.to_vec()), (1001, PHOTO.to_vec())]
    );
    assert_eq!(uploads.fetches.load(Ordering::SeqCst), 1);
}

struct ParkFirstCall {
    script: ScriptedModel,
    armed: AtomicBool,
    parked: tokio::sync::Notify,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl ParkFirstCall {
    fn new(models: &Arc<ModelScript>) -> (Arc<Self>, std::sync::mpsc::Sender<()>) {
        let (unblock, release) = std::sync::mpsc::channel();
        let parked = Arc::new(Self {
            script: ScriptedModel(Arc::clone(models)),
            armed: AtomicBool::new(true),
            parked: tokio::sync::Notify::new(),
            release: Mutex::new(release),
        });
        (parked, unblock)
    }
}

impl ModelFactory for Arc<ParkFirstCall> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::clone(self) as SharedModel)
    }
}

impl ChatModel for ParkFirstCall {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.parked.notify_one();
            self.release
                .lock()
                .recv_timeout(Duration::from_secs(10))
                .expect("the parked call is released");
        }
        self.script.complete(messages, tools, options, on_event)
    }
}

#[derive(Clone, Default)]
struct Fates(Arc<Mutex<FateBook>>);

#[derive(Default)]
struct FateBook {
    arrivals: HashMap<tracing::span::Id, String>,
    messages: HashMap<tracing::span::Id, (String, usize)>,
    spans: BTreeMap<String, Vec<Vec<String>>>,
    receipts: BTreeMap<String, Vec<String>>,
    sequence: Vec<String>,
}

impl Fates {
    fn spans(&self, message: &str) -> Vec<Vec<String>> {
        self.0
            .lock()
            .spans
            .get(message)
            .cloned()
            .unwrap_or_default()
    }

    fn sequence(&self) -> Vec<String> {
        self.0.lock().sequence.clone()
    }

    fn receipts(&self, message: &str) -> Vec<String> {
        self.0
            .lock()
            .receipts
            .get(message)
            .cloned()
            .unwrap_or_default()
    }
}

struct FieldValue<'a>(&'a str, Option<String>);

impl tracing::field::Visit for FieldValue<'_> {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == self.0 {
            self.1 = Some(value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == self.0 {
            self.1 = Some(format!("{value:?}"));
        }
    }
}

impl<S> tracing_subscriber::Layer<S> for Fates
where
    S: tracing::Subscriber + for<'lookup> tracing_subscriber::registry::LookupSpan<'lookup>,
{
    fn on_new_span(
        &self,
        attributes: &tracing::span::Attributes<'_>,
        id: &tracing::span::Id,
        context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut book = self.0.lock();
        match attributes.metadata().name() {
            "transport.receive" => {
                let mut message = FieldValue("message.id", None);
                attributes.record(&mut message);
                if let Some(message) = message.1 {
                    book.arrivals.insert(id.clone(), message);
                }
            }
            "gateway.message" => {
                let Some(message) = context
                    .span(id)
                    .and_then(|span| span.parent())
                    .and_then(|parent| book.arrivals.get(&parent.id()).cloned())
                else {
                    return;
                };
                let spans = book.spans.entry(message.clone()).or_default();
                spans.push(Vec::new());
                let index = spans.len() - 1;
                book.sequence.push(format!("open:{message}"));
                book.messages.insert(id.clone(), (message, index));
            }
            _ => {}
        }
    }

    fn on_record(
        &self,
        id: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        _context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut outcome = FieldValue("outcome", None);
        values.record(&mut outcome);
        let Some(outcome) = outcome.1 else {
            return;
        };
        let mut book = self.0.lock();
        if let Some((message, index)) = book.messages.get(id).cloned() {
            book.sequence.push(format!("{message}:{outcome}"));
            book.spans.get_mut(&message).unwrap()[index].push(outcome);
        }
    }

    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut name = FieldValue("event", None);
        event.record(&mut name);
        if name.1.as_deref() != Some("gateway_input_disposition") {
            return;
        }
        let mut outcome = FieldValue("outcome", None);
        event.record(&mut outcome);
        let Some(span) = context.event_span(event) else {
            return;
        };
        let mut book = self.0.lock();
        if let Some(message) = book.arrivals.get(&span.id()).cloned() {
            book.receipts
                .entry(message)
                .or_default()
                .push(outcome.1.unwrap_or_default());
        }
    }

    fn on_close(&self, id: tracing::span::Id, _context: tracing_subscriber::layer::Context<'_, S>) {
        let mut book = self.0.lock();
        book.arrivals.remove(&id);
        book.messages.remove(&id);
    }
}

fn record_fates() -> (Fates, tracing::subscriber::DefaultGuard) {
    use tracing_subscriber::prelude::*;

    let fates = Fates::default();
    let guard = tracing_subscriber::registry()
        .with(fates.clone())
        .set_default();
    (fates, guard)
}

#[derive(Default)]
struct MarkingDriver(Mutex<Vec<String>>, Option<Fates>, bool);

impl MarkingDriver {
    fn log(&self) -> Vec<String> {
        self.0.lock().clone()
    }

    fn marks(&self, kind: &str) -> Vec<String> {
        self.log()
            .into_iter()
            .filter_map(|entry| entry.strip_prefix(kind).map(str::to_owned))
            .collect()
    }

    fn slack_ts(target: &LivenessTarget) -> String {
        match target {
            LivenessTarget::Slack { message_ts, .. } => message_ts.clone(),
            other @ (LivenessTarget::Fauxlack { .. }
            | LivenessTarget::Discord { .. }
            | LivenessTarget::Telegram { .. }
            | LivenessTarget::WhatsApp { .. }
            | LivenessTarget::Local { .. }) => panic!("unexpected target {other:?}"),
        }
    }
}

#[async_trait]
impl ChatDriver for MarkingDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        RecordingDriver::default().attachments_per_reply()
    }

    async fn reply(
        &self,
        _target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        self.0.lock().push(format!("reply:{}", reply.text));
        Ok(())
    }

    fn steer_ack(&self) -> Option<&dyn SteerAck> {
        Some(self)
    }

    fn kept_mark(&self) -> Option<&dyn crate::transport::KeptMark> {
        Some(self)
    }
}

#[async_trait]
impl SteerAck for MarkingDriver {
    async fn seen(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        self.0
            .lock()
            .push(format!("seen:{}", Self::slack_ts(target)));
        Ok(())
    }
}

#[async_trait]
impl crate::transport::KeptMark for MarkingDriver {
    async fn kept(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        let mark = format!("kept:{}", Self::slack_ts(target));
        if let Some(fates) = &self.1 {
            fates.0.lock().sequence.push(mark.clone());
        }
        self.0.lock().push(mark);
        if self.2 {
            return Err(TransportError::Service {
                code: "ratelimited".to_owned(),
            });
        }
        Ok(())
    }
}

fn followed_route(
    level: MemoryLevel,
    mode: crate::config::LivenessMode,
    seen: crate::config::SeenReaction,
) -> crate::routes::BoundRoute {
    let mut route = level_route(level);
    route.follow = true;
    if let MemoryPolicy::Persistent(window) = &mut route.memory {
        window.limits.max_turns = 64;
    }
    if let Some(knobs) = &mut route.memory_knobs {
        knobs.hot_turns = std::num::NonZeroUsize::new(64).unwrap();
    }
    route.indicators.insert(
        ConversationKind::GroupDirectMessage,
        Arc::new(ResolvedLiveness {
            settings: crate::config::LivenessSettings {
                mode,
                seen,
                ..Default::default()
            },
            ..ResolvedLiveness::default()
        }),
    );
    route
}

struct FollowedRoom {
    runner: Arc<SessionRunner>,
    route: crate::routes::BoundRoute,
    follow: Arc<crate::follow::FollowTable>,
    follow_key: String,
    invitation: u64,
}

impl FollowedRoom {
    fn new(
        broker: ResolvedBroker,
        models: Arc<dyn ModelFactory>,
        journal: &Path,
        route: crate::routes::BoundRoute,
    ) -> Self {
        let mut runner = journaled_runner(broker, models, journal);
        let follow = Arc::new(crate::follow::FollowTable::restored(
            None,
            Vec::new(),
            SystemTime::now(),
        ));
        Arc::get_mut(&mut runner).unwrap().follow = Some(Arc::clone(&follow));
        let follow_key = route.follow_key(&room_message("u1", "0", "0", "").conversation);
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
        Self {
            runner,
            route,
            follow,
            follow_key,
            invitation,
        }
    }

    fn ambient(&self, user: &str, id: &str, root: &str, text: &str, old: bool) -> InboundMessage {
        let mut msg = room_message(user, id, root, text);
        msg.addressed = Some(false);
        msg.assets.clear();
        msg.message_id = MessageId::Follow(id.into(), self.invitation);
        msg.receive_span = tracing::info_span!("transport.receive", message.id = id);
        msg.liveness = Some(LivenessTarget::Slack {
            channel_id: "GROOM".into(),
            thread_ts: root.into(),
            message_ts: id.into(),
            initiator_user_id: user.into(),
            conversation_id: msg.conversation.key(),
        });
        if old {
            msg.received_at -= Duration::from_secs(45);
        }
        msg
    }

    fn run(
        &self,
        message: InboundMessage,
        driver: &Arc<impl ChatDriver + 'static>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        use tracing::instrument::WithSubscriber as _;
        run_session(
            Arc::clone(&self.runner),
            self.route.clone(),
            message,
            Arc::clone(driver) as Arc<dyn ChatDriver>,
        )
        .with_current_subscriber()
    }
}

const THREAD_ONE: &str = "1700000000.000001";

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_level_group_dm_answers_another_thread_while_a_burst_queues_behind_a_parked_turn()
{
    let (fates, _guard) = record_fates();
    let directory = temporary();
    let journal = temporary();
    let mut grants = vec![
        mapped("alice", "cli-probe.upper"),
        mapped("bob", "cli-probe.reverse"),
    ];
    grants.extend((0..50).map(|_| mapped("alice", "cli-probe.upper")));
    let (broker, _observed) = stub_broker(directory.path(), grants).await;
    let models = ModelScript::new([
        answer("Thread two answer."),
        answer("Thread one first answer."),
        answer("Thread one burst answer."),
    ]);
    let (parked, unblock) = ParkFirstCall::new(&models);
    let room = FollowedRoom::new(
        broker,
        Arc::new(Arc::clone(&parked)),
        journal.path(),
        followed_route(
            MemoryLevel::Thread,
            crate::config::LivenessMode::Native,
            crate::config::SeenReaction::Off,
        ),
    );
    let driver = Arc::new(RoomDriver::default());

    let first = room.ambient("u1", THREAD_ONE, THREAD_ONE, "Start a long job.", false);
    let active = tokio::spawn(room.run(first, &driver));
    tokio::time::timeout(Duration::from_secs(10), parked.parked.notified())
        .await
        .expect("thread one's turn is parked");

    let burst: Vec<(String, String)> = (1..=50)
        .map(|index| {
            (
                format!("1700000001.{index:06}"),
                format!("alice burst #{index:02}"),
            )
        })
        .collect();
    let other_root = "1700000002.000001";
    for (index, (id, text)) in burst.iter().enumerate() {
        room.run(room.ambient("u1", id, THREAD_ONE, text, true), &driver)
            .await;
        if index == 24 {
            let other = room.ambient("u2", other_root, other_root, "bob in thread two", false);
            tokio::time::timeout(Duration::from_secs(2), room.run(other, &driver))
                .await
                .expect("thread two is answered within 2 s");
            assert_eq!(
                driver.0.lock().last().map(|(_, text)| text.as_str()),
                Some("Thread two answer.")
            );
            assert_eq!(models.requests(), 1, "thread one is still parked");
        }
    }
    unblock.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(20), active)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(models.requests(), 3);
    assert_eq!(fates.spans(THREAD_ONE), [["answered"]]);
    assert_eq!(fates.spans(other_root), [["answered"]]);
    for (index, (id, _)) in burst.iter().enumerate() {
        let terminal = if index == 49 {
            "answered"
        } else {
            "context-only"
        };
        assert_eq!(fates.spans(id), [["queued"], [terminal]], "{id}");
    }

    let thread_two = joined(&models.prompt(0));
    assert!(thread_two.contains("bob in thread two"), "{thread_two}");
    assert!(!thread_two.contains("alice burst"), "{thread_two}");
    let thread_one = joined(&models.prompt(2));
    for (_, text) in &burst[..49] {
        assert!(
            thread_one.contains(&format!(
                "unanswered unless this turn answers it]\n[gateway: authenticated participant: alice]\n{text}"
            )),
            "{text}: {thread_one}"
        );
    }
    assert!(thread_one.contains(&burst[49].1));
    assert!(!thread_one.contains("bob in thread two"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_level_group_dm_holds_another_threads_message_behind_the_parked_turn() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.reverse"),
        ],
    )
    .await;
    let models = ModelScript::new([answer("Thread one answer."), answer("Thread two answer.")]);
    let (parked, unblock) = ParkFirstCall::new(&models);
    let room = FollowedRoom::new(
        broker,
        Arc::new(Arc::clone(&parked)),
        journal.path(),
        followed_route(
            MemoryLevel::Channel,
            crate::config::LivenessMode::Native,
            crate::config::SeenReaction::Off,
        ),
    );
    let driver = Arc::new(RoomDriver::default());
    let first = room.ambient("u1", THREAD_ONE, THREAD_ONE, "Start a long job.", false);
    let active = tokio::spawn(room.run(first, &driver));
    tokio::time::timeout(Duration::from_secs(10), parked.parked.notified())
        .await
        .expect("thread one's turn is parked");

    let other_root = "1700000002.000001";
    let other = room.ambient("u2", other_root, other_root, "bob in thread two", false);
    tokio::time::timeout(Duration::from_secs(2), room.run(other, &driver))
        .await
        .expect("the other thread queues at once");
    assert!(driver.0.lock().is_empty(), "thread two waits for the room");
    unblock.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), active)
        .await
        .unwrap()
        .unwrap();
    let replies: Vec<_> = driver
        .0
        .lock()
        .iter()
        .map(|(_, text)| text.clone())
        .collect();
    assert_eq!(replies, ["Thread one answer.", "Thread two answer."]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_ambient_group_message_gets_one_seen_attempt_only_when_seen_is_on() {
    for seen in [
        crate::config::SeenReaction::On,
        crate::config::SeenReaction::Off,
    ] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _observed) = stub_broker(
            directory.path(),
            (0..4).map(|_| mapped("alice", "cli-probe.upper")).collect(),
        )
        .await;
        let models = ModelScript::new((0..4).map(|_| answer("ok")));
        let (parked, unblock) = ParkFirstCall::new(&models);
        let room = FollowedRoom::new(
            broker,
            Arc::new(Arc::clone(&parked)),
            journal.path(),
            followed_route(
                MemoryLevel::Thread,
                crate::config::LivenessMode::Native,
                seen,
            ),
        );
        let driver = Arc::new(MarkingDriver::default());
        let first = room.ambient("u1", THREAD_ONE, THREAD_ONE, "Start a long job.", false);
        let active = tokio::spawn(room.run(first, &driver));
        tokio::time::timeout(Duration::from_secs(10), parked.parked.notified())
            .await
            .expect("thread one's turn is parked");
        let queued = [
            "1700000001.000001",
            "1700000001.000002",
            "1700000001.000003",
        ];
        for id in queued {
            room.run(room.ambient("u1", id, THREAD_ONE, id, false), &driver)
                .await;
        }
        let expected: &[&str] = match seen {
            crate::config::SeenReaction::On => &queued,
            crate::config::SeenReaction::Off => &[],
        };
        assert_eq!(driver.marks("seen:"), expected);
        unblock.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), active)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(driver.marks("seen:"), expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_message_kept_as_context_is_marked_once_when_its_carrying_turn_starts_if_seen_is_on() {
    let (_fates, _guard) = record_fates();
    for (mode, seen) in [
        (
            crate::config::LivenessMode::Off,
            crate::config::SeenReaction::On,
        ),
        (
            crate::config::LivenessMode::Native,
            crate::config::SeenReaction::Off,
        ),
    ] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _observed) = stub_broker(
            directory.path(),
            vec![
                mapped("alice", "cli-probe.upper"),
                mapped("alice", "cli-probe.upper"),
                mapped("bob", "cli-probe.reverse"),
                mapped("alice", "cli-probe.upper"),
            ],
        )
        .await;
        let models = ModelScript::new([answer("First answer."), answer("Carrying answer.")]);
        let (parked, unblock) = ParkFirstCall::new(&models);
        let room = FollowedRoom::new(
            broker,
            Arc::new(Arc::clone(&parked)),
            journal.path(),
            followed_route(MemoryLevel::Thread, mode, seen),
        );
        let driver = Arc::new(MarkingDriver::default());
        let first = room.ambient("u1", THREAD_ONE, THREAD_ONE, "Start a long job.", false);
        let active = tokio::spawn(room.run(first, &driver));
        tokio::time::timeout(Duration::from_secs(10), parked.parked.notified())
            .await
            .expect("thread one's turn is parked");
        let (kept_one, kept_two, carrier) = (
            "1700000001.000001",
            "1700000001.000002",
            "1700000001.000003",
        );
        for message in [
            room.ambient(
                "u1",
                kept_one,
                THREAD_ONE,
                "Change explore to explode.",
                true,
            ),
            room.ambient("u2", kept_two, THREAD_ONE, "Also make it blue.", true),
            room.ambient("u1", carrier, THREAD_ONE, "And ship it.", false),
        ] {
            room.run(message, &driver).await;
        }
        unblock.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), active)
            .await
            .unwrap()
            .unwrap();

        let marks = match seen {
            crate::config::SeenReaction::On => {
                vec![format!("kept:{kept_one}"), format!("kept:{kept_two}")]
            }
            crate::config::SeenReaction::Off => Vec::new(),
        };
        let expected: Vec<String> = std::iter::once("reply:First answer.".to_owned())
            .chain(marks)
            .chain(std::iter::once("reply:Carrying answer.".to_owned()))
            .collect();
        assert_eq!(driver.log(), expected);
        let carrying = joined(&models.prompt(1));
        for (sender, text) in [
            ("alice", "Change explore to explode."),
            ("bob", "Also make it blue."),
        ] {
            assert!(
                carrying.contains(&format!(
                    "[gateway: this Slack message arrived while you were busy and was kept as context; it is unanswered unless this turn answers it]\n[gateway: authenticated participant: {sender}]\n{text}"
                )),
                "{carrying}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_kept_as_context_is_marked_when_its_successor_finds_the_follow_expired() {
    let (fates, _guard) = record_fates();
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        (0..3).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let models = ModelScript::new([answer("First answer."), answer("Addressed answer.")]);
    let (parked, unblock) = ParkFirstCall::new(&models);
    let room = FollowedRoom::new(
        broker,
        Arc::new(Arc::clone(&parked)),
        journal.path(),
        followed_route(
            MemoryLevel::Thread,
            crate::config::LivenessMode::Off,
            crate::config::SeenReaction::On,
        ),
    );
    let driver = Arc::new(MarkingDriver(Mutex::default(), Some(fates.clone()), false));
    let (kept, successor, addressed) = (
        "1700000001.000001",
        "1700000001.000002",
        "1700000001.000003",
    );
    let follow = Arc::clone(&room.follow);
    let follow_key = room.follow_key.clone();
    let expire_before_successor =
        move |message: &InboundMessage, queued: &crate::routes::BoundRoute| {
            if message.message_id.native_id() == Some(successor) {
                follow.suspend(&follow_key);
            }
            Some((queued.clone(), String::new()))
        };
    let first = room.ambient("u1", THREAD_ONE, THREAD_ONE, "Start a long job.", false);
    let active = tokio::spawn({
        use tracing::instrument::WithSubscriber as _;
        crate::session::run_session_resolving(
            Arc::clone(&room.runner),
            room.route.clone(),
            first,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (String::new(), None, None),
            expire_before_successor,
        )
        .with_current_subscriber()
    });
    tokio::time::timeout(Duration::from_secs(10), parked.parked.notified())
        .await
        .expect("thread one's turn is parked");
    room.run(
        room.ambient("u1", kept, THREAD_ONE, "Change it.", true),
        &driver,
    )
    .await;
    room.run(
        room.ambient("u1", successor, THREAD_ONE, "Then ship it.", false),
        &driver,
    )
    .await;
    let mut later = room.ambient("u1", addressed, THREAD_ONE, "Are you there?", false);
    later.addressed = Some(true);
    later.message_id = MessageId::Native(addressed.into());
    room.run(later, &driver).await;
    unblock.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), active)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(fates.spans(kept), [["queued"], ["context-only"]]);
    assert_eq!(fates.spans(successor), [["queued"], ["follow-inactive"]]);
    assert_eq!(fates.spans(addressed), [["queued"], ["answered"]]);
    assert_eq!(
        driver.log(),
        [
            "reply:First answer.".to_owned(),
            format!("kept:{kept}"),
            "reply:Addressed answer.".to_owned()
        ]
    );
    let sequence = fates.sequence();
    let at = |entry: String| sequence.iter().rposition(|seen| *seen == entry).unwrap();
    assert!(
        at(format!("{kept}:context-only")) < at(format!("{successor}:follow-inactive")),
        "{sequence:?}"
    );
    assert_eq!(
        at(format!("{successor}:follow-inactive")) + 1,
        at(format!("kept:{kept}")),
        "{sequence:?}"
    );
}

#[test]
fn a_queued_ambient_group_message_settles_stopped_or_route_lost_on_its_arrival_span() {
    let (fates, _guard) = record_fates();
    for (exit, expected) in [("stop", "stopped"), ("route", "route-lost")] {
        let gate = SessionGate::new(2);
        let route = followed_route(
            MemoryLevel::Thread,
            crate::config::LivenessMode::Native,
            crate::config::SeenReaction::Off,
        );
        let ambient = |id: &str| {
            let mut msg = room_message("u1", id, THREAD_ONE, id);
            msg.addressed = Some(false);
            msg.message_id = MessageId::Follow(id.into(), 1);
            msg.receive_span = tracing::info_span!("transport.receive", message.id = id);
            msg
        };
        let admit = |msg| {
            gate.admit(
                &route,
                msg,
                crate::collection::Dispositions::new(Vec::new()),
            )
        };
        let crate::session::Admit::Admitted(holder, _, _) = admit(ambient(THREAD_ONE)) else {
            panic!("the first message runs");
        };
        let queued_id = format!("1700000001.00000{}", usize::from(exit == "route"));
        let queued = ambient(&queued_id);
        let stop = crate::transport::CancelRequest {
            transport: queued.transport.clone(),
            conversation_id: queued.conversation.key(),
            subject: queued.subject.name().canonical(),
            via: dekopon_agent::CancelVia::StopReply,
        };
        assert!(matches!(admit(queued), crate::session::Admit::Queued));
        if exit == "stop" {
            assert!(gate.cancel(&stop).dropped);
            assert!(holder.next_or_release().is_none());
        } else {
            assert!(holder.next_or_release_resolving(|_, _| None).is_none());
        }
        assert_eq!(fates.receipts(&queued_id), [expected], "{exit}");
    }
}

fn admit_on(
    gate: &SessionGate,
    route: &crate::routes::BoundRoute,
    message: InboundMessage,
) -> crate::session::Admit {
    gate.admit(
        route,
        message,
        crate::collection::Dispositions::new(Vec::new()),
    )
}

fn reload_routes() -> (crate::routes::BoundRoute, crate::routes::BoundRoute) {
    let native = crate::config::LivenessMode::Native;
    let off = crate::config::SeenReaction::Off;
    (
        followed_route(MemoryLevel::Thread, native, off),
        followed_route(MemoryLevel::Channel, native, off),
    )
}

fn drain_ids(
    holder: crate::session::SessionAdmission,
    route: &crate::routes::BoundRoute,
) -> Vec<String> {
    let mut ids = Vec::new();
    let mut holder = Some(holder);
    while let Some((next, followup)) = holder
        .take()
        .and_then(|held| held.next_or_release_resolving(|_, _| Some(route.clone())))
    {
        ids.push(followup.message.message_id.native_id().unwrap().to_owned());
        holder = Some(next);
    }
    ids
}

#[test]
fn a_channel_to_thread_reload_drains_the_room_queue_before_any_thread_overtakes_it() {
    let (thread, channel) = reload_routes();
    let gate = SessionGate::new(4);
    let (thread_two, a, b, e, f) = (
        "1700000002.000001",
        "1700000002.000002",
        "1700000001.000002",
        "1700000001.000003",
        "1700000003.000001",
    );
    let crate::session::Admit::Admitted(room, _, _) = admit_on(
        &gate,
        &channel,
        room_message("u1", THREAD_ONE, THREAD_ONE, "m0"),
    ) else {
        panic!("the room turn runs");
    };
    for message in [
        room_message("u2", a, thread_two, "a"),
        room_message("u1", b, THREAD_ONE, "b"),
    ] {
        assert!(matches!(
            admit_on(&gate, &channel, message),
            crate::session::Admit::Queued
        ));
    }
    let (room, next) = room
        .next_or_release_resolving(|_, _| Some(thread.clone()))
        .unwrap();
    assert_eq!(next.message.message_id.native_id(), Some(a));
    assert_eq!(
        gate.turn_ids_for_test(&(
            next.message.transport.clone(),
            next.message.conversation.key()
        )),
        [a],
        "the dequeued turn runs under its thread scope"
    );
    for message in [
        room_message("u1", e, THREAD_ONE, "e"),
        room_message("u3", f, f, "f"),
    ] {
        assert!(
            matches!(
                admit_on(&gate, &thread, message),
                crate::session::Admit::Queued
            ),
            "a fresh thread message waits behind the room's older work"
        );
    }
    assert_eq!(drain_ids(room, &thread), [b, e, f]);
    assert!(matches!(
        admit_on(
            &gate,
            &thread,
            room_message("u1", "1700000009.000001", THREAD_ONE, "g")
        ),
        crate::session::Admit::Admitted(..)
    ));
}

#[test]
fn a_thread_to_channel_reload_moves_older_thread_work_ahead_of_newer_room_work() {
    let (thread, channel) = reload_routes();
    let gate = SessionGate::new(4);
    let thread_two = "1700000002.000001";
    let (y1, y2, s) = (
        "1700000001.000002",
        "1700000002.000002",
        "1700000002.000003",
    );
    let crate::session::Admit::Admitted(first, _, _) = admit_on(
        &gate,
        &thread,
        room_message("u1", THREAD_ONE, THREAD_ONE, "m1"),
    ) else {
        panic!("thread one runs");
    };
    let crate::session::Admit::Admitted(second, _, _) = admit_on(
        &gate,
        &thread,
        room_message("u2", thread_two, thread_two, "m2"),
    ) else {
        panic!("thread two runs beside it");
    };
    for message in [
        room_message("u1", y1, THREAD_ONE, "y1"),
        room_message("u4", y2, thread_two, "y2"),
    ] {
        assert!(matches!(
            admit_on(&gate, &thread, message),
            crate::session::Admit::Queued
        ));
    }
    let parked = room_message("u2", s, thread_two, "s");
    let stop = crate::transport::CancelRequest {
        transport: parked.transport.clone(),
        conversation_id: parked.conversation.key(),
        subject: parked.subject.name().canonical(),
        via: dekopon_agent::CancelVia::StopReply,
    };
    assert!(matches!(
        admit_on(&gate, &channel, parked.clone()),
        crate::session::Admit::Queued
    ));
    assert!(
        gate.enrich(Box::new(room_message("u2", s, thread_two, "late")))
            .is_ok(),
        "a late forward finds the parked message"
    );
    assert!(gate.cancel(&stop).dropped, "stop finds the parked message");
    assert!(matches!(
        admit_on(&gate, &channel, parked),
        crate::session::Admit::Queued
    ));
    let (first, next) = first
        .next_or_release_resolving(|_, _| Some(channel.clone()))
        .unwrap();
    assert_eq!(next.message.message_id.native_id(), Some(y1));
    assert!(
        second
            .next_or_release_resolving(|_, _| Some(channel.clone()))
            .is_none(),
        "thread two's queued work moves to the room holder"
    );
    assert_eq!(drain_ids(first, &channel), [y2, s]);
}

#[test]
fn a_reload_transfer_into_a_full_room_is_refused_and_the_room_stays_capped() {
    let (_fates, _guard) = record_fates();
    let (thread, channel) = reload_routes();
    let gate = SessionGate::new(4);
    let thread_two = "1700000002.000001";
    let crate::session::Admit::Admitted(first, _, _) = admit_on(
        &gate,
        &thread,
        room_message("u1", THREAD_ONE, THREAD_ONE, "m1"),
    ) else {
        panic!("thread one runs");
    };
    let crate::session::Admit::Admitted(second, _, _) = admit_on(
        &gate,
        &thread,
        room_message("u2", thread_two, thread_two, "m2"),
    ) else {
        panic!("thread two runs");
    };
    assert!(matches!(
        admit_on(
            &gate,
            &thread,
            room_message("u2", "1700000002.000002", thread_two, "y2")
        ),
        crate::session::Admit::Queued
    ));
    for index in 0..100 {
        let id = format!("1700000005.{index:06}");
        assert!(matches!(
            admit_on(&gate, &channel, room_message("u3", &id, &id, "fill")),
            crate::session::Admit::Queued
        ));
    }
    assert!(matches!(
        admit_on(
            &gate,
            &channel,
            room_message("u3", "1700000006.000001", "1700000006.000001", "over")
        ),
        crate::session::Admit::Full(..)
    ));
    assert!(
        second
            .next_or_release_resolving(|_, _| Some(channel.clone()))
            .is_none()
    );
    assert_eq!(drain_ids(first, &channel).len(), 100);
}

#[test]
fn a_late_forward_finds_its_group_dm_message_under_either_admission_scope() {
    let native = crate::config::LivenessMode::Native;
    let off = crate::config::SeenReaction::Off;
    let thread = followed_route(MemoryLevel::Thread, native, off);
    let gate = SessionGate::new(4);
    let crate::session::Admit::Admitted(_running, _, _) = admit_on(
        &gate,
        &thread,
        room_message("u1", THREAD_ONE, THREAD_ONE, "first"),
    ) else {
        panic!("the thread-scope turn runs");
    };
    assert!(
        gate.enrich(Box::new(room_message("u1", THREAD_ONE, THREAD_ONE, "late")))
            .is_ok()
    );

    let channel = followed_route(MemoryLevel::Channel, native, off);
    let gate = SessionGate::new(4);
    let other = "1700000002.000001";
    let crate::session::Admit::Admitted(_running, _, _) = admit_on(
        &gate,
        &channel,
        room_message("u2", other, other, "room turn"),
    ) else {
        panic!("the room-scope turn runs");
    };
    assert!(matches!(
        admit_on(
            &gate,
            &thread,
            room_message("u1", THREAD_ONE, THREAD_ONE, "queued")
        ),
        crate::session::Admit::Queued
    ));
    assert!(
        gate.enrich(Box::new(room_message("u1", THREAD_ONE, THREAD_ONE, "late")))
            .is_ok()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn every_kept_mark_is_attempted_once_even_when_slack_rate_limits() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        (0..8).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let models = ModelScript::new([answer("First answer."), answer("Carrying answer.")]);
    let (parked, unblock) = ParkFirstCall::new(&models);
    let room = FollowedRoom::new(
        broker,
        Arc::new(Arc::clone(&parked)),
        journal.path(),
        followed_route(
            MemoryLevel::Thread,
            crate::config::LivenessMode::Native,
            crate::config::SeenReaction::On,
        ),
    );
    let driver = Arc::new(MarkingDriver(Mutex::default(), None, true));
    let first = room.ambient("u1", THREAD_ONE, THREAD_ONE, "Start a long job.", false);
    let active = tokio::spawn(room.run(first, &driver));
    tokio::time::timeout(Duration::from_secs(10), parked.parked.notified())
        .await
        .expect("thread one's turn is parked");
    let kept: Vec<String> = (1..=6)
        .map(|index| format!("1700000001.{index:06}"))
        .collect();
    for id in &kept {
        room.run(room.ambient("u1", id, THREAD_ONE, id, true), &driver)
            .await;
    }
    room.run(
        room.ambient("u1", "1700000001.000007", THREAD_ONE, "carrier", false),
        &driver,
    )
    .await;
    unblock.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), active)
        .await
        .unwrap()
        .unwrap();
    let mut marked = driver.marks("kept:");
    marked.sort();
    assert_eq!(marked, kept);
}
