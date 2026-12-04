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
async fn a_failed_slack_delivery_leaves_only_the_question_in_the_room_journal() {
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
    let models = ModelScript::new([answer("undelivered draft")]);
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
    assert_eq!(items.len(), 1);
    assert!(
        items[0]["user"]["text"]
            .as_str()
            .unwrap()
            .ends_with("original question")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn invited_private_threads_share_tool_exchanges_only_within_the_native_root() {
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
    let room_route = room_route();
    let dm_route = persistent_route(model_config(), recall_window(RecallSource::Journal));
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
