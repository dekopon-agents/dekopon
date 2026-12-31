use super::*;
use crate::config::MemoryLevel;
use crate::memory::journal::{JournalMemoryTools, records::Audience, tools::Admission};
use dekopon_agent::memory_tools::{MemoryRead, MemoryTools as _, Target};
use dekopon_broker_protocol::SessionRefusal;
use dekopon_test_support::LoopbackServer;

#[derive(Default)]
pub(super) struct RoomDriver(pub(super) Mutex<Vec<(ReplyTarget, String)>>);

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

pub(super) fn room_message(user: &str, id: &str, root: &str, text: &str) -> InboundMessage {
    let mut inbound = group_turn(user, id);
    inbound.conversation.id = "groom".into();
    inbound.conversation.thread = Some(root.into());
    inbound.reply = ReplyTarget::Slack {
        channel: "GROOM".into(),
        thread_ts: Some(root.into()),
    };
    inbound.slack_room_text = Some(crate::transport::SlackRoomText::Authored(text.into()));
    inbound.text = text.into();
    inbound
}

pub(super) fn mapped(principal: &str, grant: &str) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        vec![capability(grant)],
        Vec::new(),
        BTreeMap::new(),
        Some(principal.parse().unwrap()),
    )
}

pub(super) fn room_route() -> crate::routes::BoundRoute {
    let mut route = persistent_route(
        model_config(),
        MemoryWindow {
            level: MemoryLevel::Channel,
            ..window()
        },
    );
    route.path = "/slack/dev/group".parse().unwrap();
    route
}

#[test]
fn conversation_ids_follow_the_room_journal_across_speakers_and_threads() {
    const OTHER: &str = "1700000000.000003";
    let messages = [
        said("u1", ROOT, ROOT, "first"),
        said("u2", "1700000000.000002", ROOT, "second"),
        said("u1", OTHER, OTHER, "third"),
    ];
    for level in [MemoryLevel::Thread, MemoryLevel::Channel] {
        let route = level_route(level);
        let journal = temporary();
        let spans = Messages::of(traced(async {
            let directory = temporary();
            let (broker, _) = stub_broker(
                directory.path(),
                principal_listings(&["alice", "bob", "alice"]),
            )
            .await;
            let vendor = memory::vendor(vec![memory::router_answer("ok"); 3]).await;
            let runner = journaled_runner(
                broker,
                Arc::new(memory::Router::new(&vendor)),
                journal.path(),
            );
            for message in &messages {
                run_settled(
                    Arc::clone(&runner),
                    route.clone(),
                    message.clone(),
                    Arc::new(RoomDriver::default()),
                )
                .await;
            }
        }));
        let turns = spans.named("gateway.turn");
        let calls = spans.named("model.complete");
        assert_eq!(turns.len(), messages.len());
        assert_eq!(calls.len(), messages.len());
        for ((turn, call), message) in turns.iter().zip(calls).zip(&messages) {
            let place = &message.conversation;
            let stem = room_stem(&route, message, route.session_thread(place));
            let rows = journal_records(&journal.path().join(&stem).with_extension("jsonl"));
            assert!(
                rows.iter()
                    .any(|(header, _)| header["roomMessage"]["messageId"]
                        == message.message_id.to_string())
            );
            assert_eq!(turn.span_context.trace_id(), call.span_context.trace_id());
            for span in [*turn, call] {
                for (field, expected) in [
                    ("gen_ai.conversation.id", stem.as_str()),
                    ("conversation.id", place.id.as_str()),
                    ("conversation.thread", place.thread.as_deref().unwrap()),
                    ("conversation.kind", place.kind.as_str()),
                    (
                        "conversation.container",
                        place.container.as_deref().unwrap(),
                    ),
                ] {
                    assert_eq!(attribute(span, field).as_deref(), Some(expected), "{field}");
                }
            }
        }
        let id = |index: usize| attribute(turns[index], "gen_ai.conversation.id");
        assert_eq!(id(0), id(1));
        assert_eq!(id(0) == id(2), level == MemoryLevel::Channel);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_answers_another_thread_while_two_replies_wait_unless_history_is_pooled() {
    for level in [MemoryLevel::Thread, MemoryLevel::Channel] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            (0..4).map(|_| mapped("alice", "cli-probe.upper")).collect(),
        )
        .await;
        let models = InterruptibleModel::new([
            answer("one"),
            answer("two"),
            answer("three"),
            answer("four"),
        ]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let driver = Arc::new(RoomDriver::default());
        let mut route = level_route(level);
        route.steering = crate::config::Steering::Queue;
        let run = |message| {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };
        let first = said("u1", ROOT, ROOT, "Hold this.");
        let sibling = said(
            "u1",
            "1700000000.000004",
            "1700000000.000004",
            "Independent request.",
        );
        let active = tokio::spawn(run(first.clone()));
        models.wait_until_entered().await;
        run(said("u1", "1700000000.000002", ROOT, "First correction.")).await;
        run(said("u1", "1700000000.000003", ROOT, "Second correction.")).await;
        run(sibling.clone()).await;
        let (start, last) = match level {
            MemoryLevel::Thread => {
                assert_eq!(*driver.0.lock(), [(sibling.reply.clone(), "one".into())]);
                (2, &first.reply)
            }
            MemoryLevel::Channel => {
                assert!(driver.0.lock().is_empty());
                (1, &sibling.reply)
            }
        };
        models.release();
        active.await.unwrap();
        assert_eq!(models.requests(), 4);
        for (offset, text) in ["First correction.", "Second correction."]
            .iter()
            .enumerate()
        {
            let prompt = models.prompt(start + offset);
            assert!(
                prompt
                    .iter()
                    .rev()
                    .find(|(role, _)| role == "user")
                    .unwrap()
                    .1
                    .contains(text)
            );
        }
        let replies = driver.0.lock();
        assert_eq!(replies.len(), 4);
        assert_eq!(replies[1].0, first.reply);
        assert_eq!(replies[2].0, first.reply);
        assert_eq!(&replies[3].0, last);
    }
}

fn job_notice(root: &str, route: &crate::routes::BoundRoute) -> InboundMessage {
    let starter = said("u2", root, root, "start");
    crate::wake::Anchor::for_job(&starter, route)
        .unwrap()
        .job_inbound(dekopon_process::JobId::new(1), "job finished".into(), None)
}

#[test]
fn concurrent_group_steers_stops_and_late_files_stay_in_their_native_threads() {
    use crate::session::{Admit, CancelOutcome, Taken};
    let gate = SessionGate::new(2);
    let route = level_route(MemoryLevel::Thread);
    let admit = |msg| {
        gate.admit(
            &route,
            msg,
            crate::collection::Dispositions::new(Vec::new()),
        )
    };
    let other = "1700000000.000002";
    let first = said("u1", ROOT, ROOT, "A");
    let second = said("u1", other, other, "B");
    let key = (
        first.transport.clone(),
        crate::transport::slack::group_scope(
            first.conversation.container.as_deref().unwrap(),
            &first.conversation.id,
        ),
    );
    let Admit::Admitted(a, ..) = admit(first.clone()) else {
        panic!("first root")
    };
    let Admit::Admitted(b, ..) = admit(second.clone()) else {
        panic!("second root")
    };
    assert!(matches!(
        admit(said("u1", "1700000000.000003", ROOT, "stop this")),
        Admit::Steered
    ));
    assert!(matches!(
        admit(said("u1", "1700000000.000004", other, "keep this")),
        Admit::Steered
    ));
    let late = upload("u1", other, other, "photo.png");
    gate.enrich(Box::new(late.clone())).unwrap();
    let stop = gate.cancel(&crate::transport::CancelRequest {
        transport: first.transport,
        place: crate::transport::StopPlace::Conversation(first.conversation.clone()),
        subject: first.subject.name().canonical(),
        via: dekopon_agent::CancelVia::StopReply,
    });
    assert!(!stop.dropped.is_empty());
    assert_eq!(stop.running, CancelOutcome::Cancelled);
    assert!(a.cancellation().signal().is_cancelled());
    assert!(a.next_or_release().is_none());
    let Taken::Steers(steers) = gate.seal_or_take(&key, &b.cancellation()) else {
        panic!("sibling still running")
    };
    assert_eq!(steers.len(), 2);
    assert_eq!(steers[0].message().text, "keep this");
    assert_eq!(steers[1].message().assets, late.assets);
    assert!(
        steers
            .iter()
            .all(|queued| queued.message().conversation == second.conversation)
    );
    assert!(b.next_or_release().is_none());
}

#[test]
fn pooling_active_threads_drains_the_room_in_admission_order_after_both_finish() {
    use crate::session::Admit;
    for oldest_finishes_first in [true, false] {
        let gate = SessionGate::new(2);
        let threads = level_route(MemoryLevel::Thread);
        let channel = room_route();
        let admit =
            |route, msg| gate.admit(route, msg, crate::collection::Dispositions::new(Vec::new()));
        let other = "1700000000.000002";
        let Admit::Admitted(a, ..) = admit(&threads, said("u1", ROOT, ROOT, "A")) else {
            panic!("first root")
        };
        let Admit::Admitted(b, ..) = admit(&threads, said("u1", other, other, "B")) else {
            panic!("second root")
        };
        let job = job_notice(other, &threads);
        let mut oldest = said("u2", "1700000000.000003", ROOT, "older");
        oldest.received_at = job.received_at;
        assert!(matches!(admit(&threads, oldest.clone()), Admit::Queued));
        let mut steer = said("u1", "1700000000.000004", other, "unread correction");
        steer.received_at = job.received_at;
        assert!(matches!(admit(&threads, steer.clone()), Admit::Steered));
        assert!(matches!(admit(&threads, job.clone()), Admit::Queued));
        let (first, last) = if oldest_finishes_first {
            (a, b)
        } else {
            (b, a)
        };
        let reload = |_: &mut InboundMessage, _: &crate::routes::BoundRoute| Some(channel.clone());
        assert!(first.next_or_release_resolving(reload).is_none());
        let newest = said("u1", "1700000000.000006", other, "newer");
        assert!(matches!(admit(&channel, newest.clone()), Admit::Queued));
        let mut current = last;
        for expected in [oldest, steer, job, newest] {
            let (next, turn) = current.next_or_release_resolving(reload).unwrap();
            assert_eq!(turn.route.memory, channel.memory);
            assert_eq!(turn.message.message_id, expected.message_id);
            assert_eq!(turn.message.reply, expected.reply);
            current = next;
        }
        assert!(current.next_or_release_resolving(reload).is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn splitting_a_pooled_queue_runs_the_waiting_job_and_message_concurrently() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            mapped("alice", "cli-probe.upper"),
            mapped("alice", "cli-probe.upper"),
        ],
    )
    .await;
    let models =
        InterruptibleModel::at_request([answer("first"), answer("free"), answer("held")], 2);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let driver = Arc::new(RoomDriver::default());
    let mut route = room_route();
    route.steering = crate::config::Steering::Queue;
    let current = Arc::new(arc_swap::ArcSwap::from_pointee(route.clone()));
    let run = |msg| {
        let selected = Arc::clone(&current);
        crate::session::run_session_resolving(
            Arc::clone(&runner),
            route.clone(),
            msg,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            (String::new(), None, None),
            move |_, _| Some(((*selected.load_full()).clone(), String::new())),
        )
    };
    let first = said("u1", ROOT, ROOT, "first");
    let active = run(first);
    let waiting = said("u1", "1700000000.000002", ROOT, "waiting");
    run(waiting.clone()).await;
    let notice = job_notice("1700000000.000003", &route);
    run(notice.clone()).await;
    assert_eq!(models.requests(), 0);
    current.store(Arc::new(level_route(MemoryLevel::Thread)));
    let task = tokio::spawn(active);
    models.wait_until_entered().await;
    tokio::time::timeout(Duration::from_secs(5), async {
        while driver.0.lock().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the unblocked turn delivers while its sibling waits");
    let (held, free) = if joined(&models.prompt(1)).contains(&notice.text) {
        (notice, waiting)
    } else {
        (waiting, notice)
    };
    assert!(joined(&models.prompt(1)).contains(&held.text));
    assert!(joined(&models.prompt(2)).contains(&free.text));
    assert_eq!(driver.0.lock()[1], (free.reply, "free".into()));
    models.release();
    task.await.unwrap();
    assert_eq!(models.requests(), 3);
    let replies = driver.0.lock();
    assert_eq!(replies.len(), 3);
    assert_eq!(replies[2], (held.reply, "held".into()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_preview_cut_from_the_live_prompt_leaves_no_room_marker() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![mapped("alice", "cli-probe.upper")]).await;
    let models = ModelScript::new([answer("done")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let route = room_route();
    let text = "x".repeat(crate::transport::MAX_INBOUND_TEXT_BYTES - 24);
    let mut post = said("u1", ROOT, ROOT, &text);
    post.absorb(said(
        "u1",
        ROOT,
        ROOT,
        "[quoted Slack forward]\nPRIVATE-TITLE",
    ));
    assert!(post.text.contains("[quoted Slack forward]"));
    run_session(
        runner,
        route.clone(),
        post.clone(),
        Arc::new(RoomDriver::default()),
    )
    .await;
    assert!(!joined(&models.prompt(0)).contains("[quoted Slack forward]"));
    let rows = room_rows(journal.path(), &route, &post);
    assert!(
        !rows[0]
            .1
            .to_string()
            .contains("Slack supplied a link preview")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_preview_sent_to_the_model_marks_its_room_post_after_restart() {
    const LINK: &str = "<https://example.slack.com/archives/C0123ABC/p1700000000000100>";
    const MARKER: &str = "[gateway: Slack supplied a link preview]";
    const QUOTE: &str = "[quoted Slack forward]\nPRIVATE-TITLE\n[/quoted Slack forward]";
    for steps in [3, 2] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            vec![
                mapped("alice", "cli-probe.upper"),
                mapped("bob", "cli-probe.reverse"),
                mapped("alice", "cli-probe.upper"),
            ],
        )
        .await;
        let driver = Arc::new(RoomDriver::default());
        let mut route = room_route();
        route.steering = crate::config::Steering::Boundary;
        route.limits.max_steps = steps;
        let first = said("u1", ROOT, ROOT, LINK);
        let mut late = first.clone();
        late.text = QUOTE.into();
        late.slack_room_text = None;
        let active = Arc::new(std::sync::OnceLock::<Arc<SessionRunner>>::new());
        let session = Arc::clone(&active);
        let preview = late.clone();
        let mut step = 0;
        let server = LoopbackServer::answering(steps as usize, move |_| {
            step += 1;
            match step {
                1 => router_step(json!({
                    "tool_calls": [router_call("call-0", "bash", "printf ran")],
                    "reasoning_details": [{"index":0,"type":"reasoning.encrypted","id":"r0",
                        "format":"opaque","data":"private-reasoning-0"}]
                })),
                2 => {
                    session
                        .get()
                        .unwrap()
                        .gate
                        .enrich(Box::new(preview.clone()))
                        .unwrap();
                    if steps == 3 {
                        router_step(
                            json!({"tool_calls": [router_call("call-1", "bash", "printf done")]}),
                        )
                    } else {
                        router_response(json!({"content":"draft"}), "stop")
                    }
                }
                _ => router_answer(),
            }
        });
        let runner = active.get_or_init(|| {
            journaled_runner(broker.clone(), automatic_router(&server), journal.path())
        });
        run_session(
            Arc::clone(runner),
            route.clone(),
            first.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert!(runner.gate.enrich(Box::new(late)).is_err());
        let sent = steps == 3;
        let requests = wire_requests(server);
        assert_eq!(requests.len(), steps as usize);
        assert_eq!(
            requests.last().unwrap().messages.iter().any(|message| {
                let message: Value = serde_json::from_str(message.get()).unwrap();
                message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains(QUOTE))
            }),
            sent
        );
        let rows = room_rows(journal.path(), &route, &first);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0["roomMessage"]["messageId"], ROOT);
        let body = &rows[0].1;
        let post = body
            .as_array()
            .unwrap()
            .iter()
            .find_map(|item| item["user"]["text"].as_str())
            .unwrap();
        assert!(post.contains(LINK));
        assert_eq!(post.contains(MARKER), sent, "{post}");
        assert!(!body.to_string().contains("PRIVATE-TITLE"));
        assert_eq!(body.to_string().contains("private-reasoning-0"), !sent);
        drop(active);
        let models = ModelScript::new([answer("next")]);
        let restarted = journaled_runner(
            broker.clone(),
            Arc::new(Arc::clone(&models)),
            journal.path(),
        );
        run_session(
            restarted,
            route.clone(),
            said("u2", "1700000000.000002", ROOT, "How did you know?"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let replay = joined(&models.prompt(0));
        assert!(replay.contains(LINK), "{replay}");
        assert_eq!(
            replay.matches(MARKER).count(),
            usize::from(sent),
            "{replay}"
        );
        assert!(!replay.contains("PRIVATE-TITLE") && !replay.contains("quoted Slack forward"));
        let server = LoopbackServer::once(&router_answer());
        run_session(
            journaled_runner(broker, automatic_router(&server), journal.path()),
            route,
            said("u1", "1700000000.000003", ROOT, "Continue"),
            driver,
        )
        .await;
        let requests = wire_requests(server);
        assert_eq!(reasoning_steps(&requests[0]), usize::from(!sent));
    }
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one ordered replay checks persisted records and reply targets together"
)]
async fn a_slack_room_journals_ordered_mapped_text_across_roots_and_grants() {
    let directory = temporary();
    let journal = temporary();
    let alice = mapped("alice", "cli-probe.upper").with_github_login(Some(
        dekopon_core::github::GithubLogin::new("alice-dev").unwrap(),
    ));
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            alice.clone(),
            mapped("bob", "cli-probe.reverse"),
            super::follow_dispatch::unmapped(),
            super::follow_dispatch::unmapped(),
            alice,
            mapped("carol", "cli-probe.count"),
        ],
    )
    .await;
    let partial = script_call("record read 3 native --range 1 5");
    let models = ModelScript::new([
        script_call("printf %s%s ROOM-TOOL- OUTPUT"),
        answer("Public answer naming a kumquat"),
        decline_reply(),
        partial,
        read_record("read-quote", 3),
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
    first.assets = vec![pending("shared-asset.txt", "text/plain", 8)];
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
    let stranger_id = "1700000000.000004";
    let mut stranger = room_message("u3", stranger_id, stranger_id, "Jetty");
    stranger.text.push_str("\nPRIVATE-PREVIEW");
    stranger.slack_room_text = Some(crate::transport::SlackRoomText::WithPreview {
        authored: "Jetty".into(),
        uploads: 0,
    });
    stranger.assets = vec![pending("PRIVATE-FILE", "text/plain", 10)];
    let quoted = "[gateway: untagged room post from u3, not registered here]\n\"Jetty\"";
    stranger.message_id = MessageId::Follow(stranger_id.into(), invitation);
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

    let mut restarted = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    Arc::get_mut(&mut restarted).unwrap().follow = Some(follow);
    run_session(
        Arc::clone(&restarted),
        route.clone(),
        stranger.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(models.requests(), 3);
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
    assert_eq!(models.requests(), 6);
    assert!(models.prompt(4).last().unwrap().1.contains(&format!(
        "Read the entire quoted contribution with --range 0 {} to keep its source.",
        quoted.len()
    )));
    assert!(models.prompt(5).last().unwrap().1.starts_with(quoted));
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
        prompt.contains("[gateway: authenticated participant: alice, GitHub login: alice-dev]\nfirst room message"),
        "{prompt}"
    );
    assert!(
        prompt.contains("[gateway: authenticated participant: bob]\nsilent room message"),
        "{prompt}"
    );
    assert!(
        prompt.contains("ROOM-TOOL-OUTPUT")
            && !prompt.contains("PRIVATE-")
            && prompt.matches("Jetty").count() == 1
            && prompt.matches(quoted).count() == 1,
        "{prompt}"
    );
    assert!(
        prompt.contains("Public answer naming a kumquat"),
        "{prompt}"
    );
    assert!(
        prompt.contains("chat-asset:1001 — shared-asset.txt"),
        "{prompt}"
    );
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
        let files = header["assets"].as_array().unwrap();
        let files: Vec<_> = files.iter().map(|file| &file["name"]).collect();
        let posted = ["shared-asset.txt", second_id, "1700000000.000006"];
        assert_eq!(files, posted[..[1, 2, 2, 3][i]]);
        assert!(header.get("arrived").is_none());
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
                assert_eq!(items[0]["user"]["text"], quoted);
                assert!(prompt.find("silent room message") < prompt.find(quoted));
                assert!(prompt.find(quoted) < prompt.find("third room message"));
                continue;
            }
            3 => {
                assert_eq!(items[2], "step");
                assert_eq!(
                    items[3]["exchange"]["result"]["text"]["text"],
                    "[gateway: read the original record for the quoted post]"
                );
                assert_eq!(items[4]["assistant"]["text"], "third reply");
            }
            _ => unreachable!(),
        }
        assert!(
            body[0]["user"]["text"]
                .as_str()
                .unwrap()
                .ends_with(inbound.slack_authored().unwrap())
        );
    }
    assert_ne!(records[0].0["grant"], records[1].0["grant"]);
    let tools = JournalMemoryTools::new(
        restarted.journal.as_ref().unwrap(),
        stem,
        Admission {
            audience: Audience::SlackRoom(crate::memory::record::GrantDigest::of(&granted(&[
                "cli-probe.count",
            ]))),
            horizon_ms: 0,
        },
    );
    assert!(
        matches!(tools.read(Target::Record(1), "native", None).unwrap(), MemoryRead::Replay(text) if text.contains("first room message"))
    );
    assert_eq!(
        tools.read(Target::Record(3), "native", None).unwrap(),
        MemoryRead::Quoted(quoted.into())
    );
    assert!(matches!(
        tools.read(
            Target::Record(3),
            "native",
            Some((quoted.len() as u64 - 6, quoted.len() as u64 - 1))
        ),
        Err(dekopon_agent::memory_tools::MemoryRefusal::SplitQuote { start: 0, end }) if end == quoted.len() as u64
    ));
    assert_eq!(replies.len(), 2);
    for inbound in [&first, &second, &stranger, &stranger, &first, &third] {
        let BrokerRequest::Capabilities {
            attestation: Some(claim),
            ..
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
        place: crate::transport::StopPlace::Conversation(msg.conversation.clone()),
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
            super::follow_dispatch::unmapped(),
            super::follow_dispatch::denied(),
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
    route.path = "/slack/dev/channel".parse().unwrap();
    let driver = Arc::new(RoomDriver::default());
    for (sender, id, root) in [
        ("u1", "1700000000.000001", "1700000000.000001"),
        ("u3", "1700000000.000002", "1700000000.000001"),
        ("u4", "1700000000.000003", "1700000000.000001"),
        ("u2", "1700000000.000004", "1700000000.000004"),
        ("u2", "1700000000.000005", "1700000000.000001"),
    ] {
        let text = match sender {
            "u3" => "Private ferry time",
            "u4" => "Mapped but denied",
            _ => "question",
        };
        let mut inbound = room_message(sender, id, root, text);
        inbound.addressed = Some(true);
        inbound.assets.clear();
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
    assert_eq!(models.requests(), 4);
    let sibling = joined(&models.prompt(2));
    assert!(!sibling.contains("Private ferry time") && !sibling.contains("Mapped but denied"));
    let same = joined(&models.prompt(3));
    assert!(
        same.contains(
            "[gateway: tagged room post from u3, not registered here]\n\"Private ferry time\""
        ),
        "{same}"
    );
    assert!(
        same.contains("[gateway: authenticated participant: bob]\nMapped but denied"),
        "{same}"
    );
    assert_eq!(same.matches("not registered here").count(), 1);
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
    let mut dm_route = persistent_route(model_config(), window());
    dm_route.memory_knobs.as_mut().unwrap().journal_projection = mode;
    let private_room_route = route(model_config());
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
                "one-shot message",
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
        "one-shot message",
    ];
    for (index, expected) in [4, 0, 1, 2, 3, 0, 1].into_iter().enumerate() {
        let prompt = history_at(index);
        for (i, marker) in markers.iter().enumerate() {
            assert_eq!(prompt.contains(marker), i == expected, "{prompt}");
        }
    }
}

fn owner_grant() -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        vec![capability("cli-probe.upper")],
        vec!["probe".into()],
        BTreeMap::new(),
        Some("alice".parse().unwrap()),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_group_keeps_a_job_notice_before_authored_steers_without_forwarded_text() {
    for steering in [
        crate::config::Steering::Abort,
        crate::config::Steering::Boundary,
    ] {
        let directory = temporary();
        let journal = temporary();
        let hold = Arc::new(HeldRun::default());
        let (broker, mut observed) = scripted_broker(
            directory.path(),
            [
                owner_grant(),
                upper_proposal("first"),
                ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
                mapped("alice", "cli-probe.upper"),
            ]
            .into_iter()
            .map(|response| (response, vec![]))
            .collect(),
            &[],
            Some(Arc::clone(&hold)),
        )
        .await;
        let models = ModelScript::new([
            script_call("probe upper --text first"),
            answer("Corrected."),
            answer("Separate."),
        ]);
        let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let (mut route, first) = followed_room(&mut runner, "Run the lookup.");
        route.steering = steering;
        let MessageId::Follow(root, invitation) = &first.message_id else {
            panic!("followed root")
        };
        let follow = |id: &str, thread: &str, text| {
            let mut msg = room_message("u1", id, thread, text);
            msg.message_id = MessageId::Follow(id.into(), *invitation);
            msg.addressed = Some(false);
            msg
        };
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
        tokio::time::timeout(Duration::from_secs(10), hold.reached.notified())
            .await
            .unwrap();
        let notice = jobs_e2e::notice_for(&first, 8);
        let notice_text = notice.text.clone();
        run(notice).await;
        let corrections = [
            ("1700000000.000002", "Change the month."),
            ("1700000000.000003", "Change the year."),
        ];
        for (id, text) in corrections {
            run(follow(id, root, text)).await;
        }
        let mut late = said(
            "u1",
            corrections[0].0,
            root,
            "[quoted Slack forward]\nPRIVATE-TITLE\n[/quoted Slack forward]",
        );
        late.slack_room_text = None;
        runner.gate.enrich(Box::new(late)).unwrap();
        let other = "1700000000.000004";
        let sibling = follow(other, other, "Another thread.");
        run(sibling.clone()).await;
        hold.release.notify_one();
        tokio::time::timeout(Duration::from_secs(10), active)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(models.requests(), 3);
        let prompt = models.prompt(1);
        assert!(!joined(&prompt).contains(&sibling.text));
        assert!(prompt.iter().any(|(_, text)| {
            text.contains("link preview to Slack post 1700000000.000002")
                && text.contains("PRIVATE-TITLE")
        }));
        let fresh = prompt
            .iter()
            .filter(|(role, text)| role == "user" && text.contains("sent while you were working"))
            .collect::<Vec<_>>();
        assert_eq!(fresh.len(), 2, "{prompt:?}");
        for ((_, input), (file, text)) in fresh.into_iter().zip(corrections) {
            assert!(input.starts_with("[gateway: authenticated participant: alice]"));
            assert!(input.contains(text));
            let attached = input
                .lines()
                .filter(|line| line.contains("attached to this message"))
                .collect::<Vec<_>>();
            assert_eq!(attached.len(), 1, "{input}");
            assert!(attached[0].contains(file));
        }
        let rows = room_rows(journal.path(), &route, &first);
        assert_eq!(rows.len(), 2);
        let kept = rows[0]
            .1
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|item| item["steer"]["text"].as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            kept,
            [
                notice_text.as_str(),
                "[gateway: Slack supplied a link preview]\n[gateway: authenticated participant: alice]\nChange the month.",
                "[gateway: authenticated participant: alice]\nChange the year."
            ]
        );
        let replay = joined(&models.prompt(2));
        assert_eq!(replay.matches(&notice_text).count(), 1);
        assert_eq!(replay.matches("Slack supplied a link preview").count(), 1);
        assert!(!replay.contains("PRIVATE-TITLE"));
        for (_, text) in corrections {
            assert_eq!(replay.matches(text).count(), 1, "{replay}");
        }
        assert_eq!(
            driver.0.lock().as_slice(),
            [
                (first.reply, "Corrected.".into()),
                (sibling.reply, "Separate.".into())
            ]
        );
        assert!(matches!(
            observed.try_recv().unwrap().request,
            BrokerRequest::Capabilities { .. }
        ));
        assert!(
            matches!(observed.try_recv().unwrap().request, BrokerRequest::Run { attestation: Some(claim), .. } if claim.subjects == first.subject)
        );
        assert_eq!(capability_listings(&mut observed), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one replay observes the broker, Slack targets and journal"
)]
async fn waiting_room_lines_share_one_turn_after_a_long_tool_wait_and_a_failed_turn() {
    let directory = temporary();
    let journal = temporary();
    let hold = Arc::new(HeldRun::default());
    let (broker, mut observed) = scripted_broker(
        directory.path(),
        [
            owner_grant(),
            upper_proposal("first"),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            upper_proposal("after-objection"),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.reverse"),
            mapped("alice", "cli-probe.upper"),
        ]
        .into_iter()
        .map(|response| (response, vec![]))
        .collect(),
        &[],
        Some(Arc::clone(&hold)),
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
        Ok(answer("The explicit request gets its own answer.")),
        Ok(answer("Here is what ran.")),
    ]);
    let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let (mut route, first) = followed_room(&mut runner, "Run the synthetic lookup.");
    route.steering = crate::config::Steering::Queue;
    let MessageId::Follow(root, invitation) = &first.message_id else {
        panic!("followed root")
    };
    let follow = runner.follow.as_ref().unwrap();
    let follow_key = route.follow_key(&first.conversation);
    let ambient = |user, id: &str, text| {
        let mut msg = room_message(user, id, root, text);
        msg.addressed = Some(false);
        msg.assets.clear();
        msg.message_id = MessageId::Follow(id.into(), *invitation);
        msg.received_at -= Duration::from_secs(45);
        msg
    };
    let objection = ambient("u1", "1700000000.000002", "I object to that search.");
    let correction = ambient(
        "u1",
        "1700000000.000003",
        "Disregard my earlier suggestion.",
    );
    let newest = ambient("u2", "1700000000.000004", "What actually ran?");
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
    tokio::time::timeout(Duration::from_secs(10), hold.reached.notified())
        .await
        .expect("turn reached the first tool");
    tokio::join!(
        run(objection.clone()),
        run(correction.clone()),
        run(newest.clone()),
        run(addressed.clone())
    );
    assert_eq!(
        models.requests(),
        1,
        "queued speakers do not borrow the active leg"
    );
    assert!(driver.0.lock().is_empty());
    hold.release.notify_one();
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
    assert_eq!(models.requests(), 5);
    for (index, (inbound, answer)) in [
        (&addressed, "The explicit request gets its own answer."),
        (&newest, "Here is what ran."),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            replies[index + 1],
            (inbound.reply.clone(), answer.to_owned())
        );
        let prompt = models.prompt(index + 3);
        assert!(
            prompt
                .iter()
                .rev()
                .find(|(role, _)| role == "user")
                .unwrap()
                .1
                .contains(&inbound.text)
        );
    }
    assert_eq!(
        follow.ticket(&follow_key, SystemTime::now()).invitation(),
        Some(*invitation)
    );
    let prompt = joined(&models.prompt(4));
    assert!(prompt.contains("LATER-TOOL-RESULT"), "{prompt}");
    assert!(
        prompt.contains("Messages can arrive during an earlier turn."),
        "{prompt}"
    );
    assert!(
        prompt.contains("Anything I already did was not undone."),
        "{prompt}"
    );
    assert!(
        prompt.contains(
            "[message from u1]\nI object to that search.\n[message from u1]\nDisregard my earlier suggestion."
        ),
        "{prompt}"
    );

    let mut claims = Vec::new();
    let mut runs = 0;
    while let Ok(observed) = observed.try_recv() {
        match observed.request {
            BrokerRequest::Capabilities {
                attestation: Some(claim),
                ..
            } => claims.push(claim.subjects),
            BrokerRequest::Run {
                attestation: Some(claim),
                ..
            } => {
                runs += 1;
                assert_eq!(claim.subjects, first.subject);
            }
            BrokerRequest::Capabilities {
                attestation: None, ..
            }
            | BrokerRequest::Run {
                attestation: None, ..
            }
            | BrokerRequest::Invoke { .. }
            | BrokerRequest::CarryWorkspace { .. }
            | BrokerRequest::ManageSpools { .. }
            | BrokerRequest::SpoolOutput { .. }
            | BrokerRequest::ResolveWriter { .. }
            | BrokerRequest::SignAwsPost { .. }
            | BrokerRequest::WouldPass { .. }
            | BrokerRequest::UpcallResult { .. }
            | BrokerRequest::ObserveGeneration => panic!("unexpected broker request {observed:?}"),
        }
    }
    assert_eq!(runs, 2, "both provider commands used the active speaker");
    assert_eq!(
        claims,
        [
            first.subject.clone(),
            addressed.subject.clone(),
            newest.subject.clone(),
            objection.subject.clone(),
        ]
    );
    let rows = room_rows(journal.path(), &route, &first);
    assert_eq!(rows.len(), 3);
    for ((header, _), inbound) in rows.iter().zip([&first, &addressed, &newest]) {
        assert_eq!(
            header["roomMessage"]["messageId"],
            json!(inbound.message_id.to_string())
        );
    }
    let failed = rows[0].1.as_array().unwrap();
    assert_eq!(failed[3], "step");
    assert_eq!(
        failed[4]["exchange"]["result"]["outcome"],
        json!({"Exit": 0})
    );
    assert_eq!(failed[5]["assistant"]["text"], replies[0].1);
    let said: Vec<&str> = rows[2]
        .1
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| {
            item["user"]["text"]
                .as_str()
                .or_else(|| item["steer"]["text"].as_str())
        })
        .collect();
    let [heard @ .., lead] = said.as_slice() else {
        panic!("the turn's record keeps what it read");
    };
    assert_eq!(
        heard,
        [
            "[gateway: authenticated participant: alice]\nI object to that search.",
            "[gateway: authenticated participant: alice]\nDisregard my earlier suggestion.",
        ]
    );
    assert!(lead.starts_with("[gateway: authenticated participant: bob]\nWhat actually ran?"));
    for (row, reply) in rows[1..].iter().zip(&replies[1..]) {
        assert_eq!(
            row.1.as_array().unwrap().last().unwrap()["assistant"]["text"],
            reply.1
        );
    }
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
        let (route, mut msg) = followed_room(&mut runner, "Anyone know the answer?");
        msg.absorb(said(
            "u1",
            ROOT,
            ROOT,
            "[quoted Slack forward]\nPRIVATE-TITLE",
        ));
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
        assert!(
            !rows[0]
                .1
                .to_string()
                .contains("Slack supplied a link preview")
        );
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

#[tokio::test(flavor = "multi_thread")]
async fn a_rooms_job_notice_that_got_no_thread_still_has_its_turn_when_offered_again() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![mapped("alice", "cli-probe.upper"); 2],
    )
    .await;
    let models = ModelScript::new([answer("The job is done.")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let route = room_route();
    let notice = job_notice(ROOT, &route);
    let driver = Arc::new(RoomDriver::default());
    let offer = || {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            notice.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    let held: Vec<_> =
        std::iter::from_fn(|| runner.thread_owner.reserve(&runner.shell_threads).ok()).collect();
    offer().await;
    drop(held);
    assert_eq!(models.requests(), 0);
    assert!(driver.0.lock().is_empty());
    offer().await;
    assert_eq!(models.requests(), 1);
    assert_eq!(driver.0.lock()[0].1, "The job is done.");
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
            place: crate::transport::StopPlace::Conversation(msg.conversation.clone()),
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

#[tokio::test(flavor = "multi_thread")]
async fn a_decline_shows_the_next_room_speaker_only_confirmed_posts() {
    for post in [false, true] {
        let directory = temporary();
        let journal = temporary();
        let mut responses = vec![ResponseEnvelope::chat_capabilities(
            vec![capability("chat.slack.message.post")],
            vec!["chat".into()],
            BTreeMap::new(),
            Some("alice".parse().unwrap()),
        )];
        let mut turns = Vec::new();
        if post {
            responses.extend(
                ["first", "second", "refused"].map(super::reply_attachments::post_proposal),
            );
            turns.push(script_call("chat slack message post first; chat slack message post second; chat slack message post refused"));
        }
        responses.push(mapped("bob", "cli-probe.reverse"));
        let (broker, _) = stub_broker(directory.path(), responses).await;
        turns.extend([decline_reply(), answer("ok")]);
        let models = ModelScript::new(turns);
        let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let (route, first) = followed_room(&mut runner, "any news?");
        let http = spawn_http_mock(|_, body| {
            if body.contains("refused") {
                return json!({"ok": false, "error": "access_denied"});
            }
            let ts = if body.contains("first") {
                "1700000000.000002"
            } else {
                "1700000000.000003"
            };
            json!({"ok": true, "channel": "GROOM", "ts": ts})
        });
        let driver = slack(&http.base).driver();
        run_session(
            Arc::clone(&runner),
            route.clone(),
            first,
            Arc::clone(&driver),
        )
        .await;
        let sent = http
            .calls()
            .into_iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .count();
        assert_eq!(sent, if post { 3 } else { 0 });
        if post {
            assert!(tool_message(&models, 1).contains("access_denied"));
        }
        let next = said("u2", "1700000000.000004", ROOT, "and now?");
        run_session(runner, route, next, driver).await;
        let prompt = models.prompt(1 + usize::from(post));
        let replies: Vec<_> = prompt
            .iter()
            .filter_map(|(role, text)| (role == "assistant").then_some(text.as_str()))
            .collect();
        if post {
            assert_eq!(replies, ["", "first\n\nsecond"]);
        } else {
            assert!(replies.is_empty(), "{replies:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn unanswered_room_messages_reset_the_pause_even_when_the_resumed_turn_is_silent() {
    for (quiet_minutes, expected) in [(35, None), (60, Some("1 hour"))] {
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
        let models = ModelScript::new([decline_reply(), answer("ok")]);
        let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let (route, first) = followed_room(&mut runner, "any news?");
        let stem = room_stem(&route, &first, None);
        let last = SystemTime::now() - Duration::from_secs(15 * 60);
        for (minutes_before, id, text, reply) in [
            (35, "1699999999.000001", "status?", Some("pending")),
            (0, "1699999999.000002", "checking", None),
            (30, "1699999999.000003", "still waiting", None),
        ] {
            append_captured_at(
                runner.journal.as_ref().unwrap(),
                &stem,
                &[],
                &captured(text, reply),
                last - Duration::from_secs(minutes_before * 60),
                Some(crate::memory::record::RoomMessage {
                    author: Subject::slack_user(TEAM, "u2").unwrap(),
                    message_id: id.into(),
                    native_root: id.into(),
                    others: Vec::new(),
                }),
            );
        }
        let now = i64::try_from(crate::journal::millis(last)).unwrap() + quiet_minutes * 60_000;
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(now));
        let runner = task_time::clocked(runner, &clock);
        let driver = Arc::new(RoomDriver::default());
        run_settled(
            Arc::clone(&runner),
            route.clone(),
            first,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        task_time::assert_pause(&models.prompts.lock()[0], expected);
        assert!(driver.0.lock().is_empty());
        clock.store(now + 1000, Ordering::SeqCst);
        let next = said("u2", "1700000000.000002", "1700000000.000001", "and now?");
        run_settled(runner, route, next, driver).await;
        task_time::assert_pause(&models.prompts.lock()[1], None);
        let rows = journal_records(&journal.path().join(&stem).with_extension("jsonl"));
        assert_eq!(rows.len(), 5);
        assert!(
            rows.iter()
                .all(|(_, body)| !body.to_string().contains("This thread resumed"))
        );
    }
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

async fn prefix_scenario() -> Vec<(Vec<String>, Option<usize>)> {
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
    let mut route = level_route(MemoryLevel::Channel);
    if let MemoryPolicy::Persistent(window) = &mut route.memory {
        window.limits.max_turns = 3;
    }
    let knobs = route.memory_knobs.as_mut().unwrap();
    knobs.journal_projection = crate::config::memory::JournalProjection::Ladder;
    knobs.hot_turns = 2;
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
    let first_stem = room_stem(&route, &turns[0], None);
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
async fn a_channel_level_group_turn_loses_its_prefix_when_a_sibling_moves_the_hot_boundary() {
    let recorded = prefix_scenario().await;
    let (second, second_stable) = &recorded[1];
    let (third, third_stable) = &recorded[3];
    let stable = second_stable.expect("a stable system breakpoint");
    assert_eq!(*third_stable, Some(stable));
    assert_eq!(third[..stable], second[..stable]);
    let history = second.len() - 2;
    assert!(second[..history].join("").contains("A1-QUESTION"));
    assert_ne!(third[..history], second[..history]);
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
        principal_listings(&["alice", "alice", "alice", "bob"]),
    )
    .await;
    let script = ModelScript::new([
        answer("SEED-REPLY"),
        answer("A1-REPLY"),
        answer("F-REPLY"),
        answer("A2-REPLY"),
    ]);
    let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&script)), journal.path());
    let store = durable_store(directory.path());
    Arc::get_mut(&mut runner).unwrap().durable = Some(Arc::clone(&store));
    let (mut route, followed) = followed_room(&mut runner, "FOLLOW-ROOT");
    route.indicators.insert(
        ConversationKind::GroupDirectMessage,
        super::slack_card::liveness_with(ProgressSurface::Card),
    );
    let MessageId::Follow(root, invitation) = followed.message_id else {
        panic!("the followed room starts from a follow turn");
    };
    let inbound = |user: &str, id: &str, text: &str, addressed: bool| {
        let mut msg = said(user, id, &root, text);
        msg.addressed = Some(addressed);
        msg.liveness = Some(LivenessTarget::Slack {
            channel_id: "GROOM".into(),
            thread_ts: root.clone(),
            message_ts: id.into(),
            initiator_user_id: user.to_ascii_uppercase(),
            initiator_team_id: "T0123ABC".to_owned(),
            conversation_id: msg.conversation.key(),
        });
        msg
    };
    let follow_id = "1700000000.000004";
    let mut follow = inbound("u1", follow_id, "F-QUESTION", false);
    follow.message_id = MessageId::Follow(follow_id.into(), invitation);
    let http =
        spawn_http_mock(|_, _| json!({"ok": true, "channel": "GROOM", "ts": "1700000000.000009"}));
    let driver = slack(&http.base).driver();
    for message in [
        inbound("u1", "1700000000.000002", "SEED-QUESTION", true),
        inbound("u1", "1700000000.000003", "A1-QUESTION", true),
        follow,
    ] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver),
        )
        .await;
    }
    let last = inbound("u2", "1700000000.000005", "A2-QUESTION", true);
    let owner = crate::settings::Owner::of(&last.transport, &last.conversation, None).unwrap();
    store
        .patch_settings(
            owner,
            &route.agent,
            serde_json::from_value(json!({"set":{"progressDetail":"detailed"}})).unwrap(),
        )
        .unwrap();
    run_session(runner, route, last, driver).await;
    assert_eq!(script.requests(), 4);
    super::slack_card::assert_shared_card_prefix(&script, 1);
    let first = script.prompt(1);
    assert_eq!(
        first
            .iter()
            .take_while(|(role, _)| role == "system")
            .count(),
        2,
        "the system prompt and the memory notice"
    );
    let tools = script.tools.lock();
    assert!(
        tools[1]
            .iter()
            .all(|tool| tool.name != "ask_question" && tool.name != "wake")
    );
    let bash = tools[1].iter().find(|tool| tool.name == "bash").unwrap();
    assert!(bash.description.contains("`wake`, `ask`"));
}

pub(super) async fn assert_room_card_instructions(
    server: LoopbackServer,
    models: Arc<dyn ModelFactory>,
) {
    use crate::transport::slack::SlackTrigger;
    use serde_json::value::RawValue;

    #[derive(serde::Deserialize)]
    struct Request {
        #[serde(alias = "system")]
        instructions: Box<RawValue>,
        #[serde(alias = "toolConfig")]
        tools: Box<RawValue>,
        #[serde(alias = "messages")]
        input: Box<RawValue>,
    }

    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        principal_listings(&["alice", "alice", "bob", "alice"]),
    )
    .await;
    let mut runner = journaled_runner(broker, models, journal.path());
    let (mut route, mut follow) = followed_room(&mut runner, "Follow up");
    route.indicators.insert(
        ConversationKind::GroupDirectMessage,
        super::slack_card::liveness_with(ProgressSurface::Card),
    );
    route.wake_on_thumbs_up = true;
    let mut first = said("u1", ROOT, ROOT, "Opening question");
    first.addressed = Some(true);
    let MessageId::Follow(id, _) = &mut follow.message_id else {
        panic!("expected a followed message");
    };
    *id = "1700000000.000002".into();
    let mut revisit = said("u2", "1700000000.000003", ROOT, "Thumbs-up on Slack reply");
    revisit.addressed = Some(true);
    revisit.trigger_instructions = Some(SlackTrigger::ThumbsUp(route.agent.clone()));
    let mut next = said("u1", "1700000000.000004", ROOT, "Next question");
    next.addressed = Some(true);
    let driver = Arc::new(RoomDriver::default());
    for inbound in [first, follow, revisit, next] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let requests = request_bodies::<Request>(server);
    assert_eq!(requests.len(), 4);
    let head = requests[0].instructions.get();
    assert!(head.contains("Answer briefly."));
    assert!(head.contains("Shared Slack history"));
    for (index, request) in requests.iter().enumerate() {
        assert_eq!(request.instructions.get(), head);
        assert_eq!(request.tools.get(), requests[0].tools.get());
        let input = request.input.get();
        assert!(input.contains("This conversation is a Slack group DM."));
        let (_, after_opening) = input.split_once("Opening question").unwrap();
        for (turn, notice) in [(1, "This message carries no tag"), (2, "A thumbs-up asks")] {
            assert_eq!(input.matches(notice).count(), usize::from(index == turn));
            assert_eq!(after_opening.contains(notice), index == turn);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dm_and_its_repeating_check_share_the_prefix_but_only_the_check_can_decline() {
    for (detail, asks) in [("plain", true), ("detailed", false), ("off", false)] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = host_action_responses(
            directory.path(),
            principal_listings(&["alice", "alice"]),
            &[crate::wake::DELIVER_WAKE_CAPABILITY],
        )
        .await;
        let script = ModelScript::new([decline_reply(), answer("Checking."), decline_reply()]);
        let requests = Arc::new(Requests::default());
        let model = Arc::new(RecordingModel {
            script: ScriptedModel(Arc::clone(&script)),
            requests: Arc::clone(&requests),
        });
        let mut runner = journaled_runner(broker, Arc::new(model), journal.path());
        let mut route = journal_route();
        route.indicators.insert(
            ConversationKind::DirectMessage,
            super::slack_card::liveness_with(ProgressSurface::Card),
        );
        let store = durable_store(directory.path());
        store
            .patch_settings(
                &"alice".parse().unwrap(),
                &route.agent,
                serde_json::from_value(json!({"set":{"progressDetail":detail}})).unwrap(),
            )
            .unwrap();
        Arc::get_mut(&mut runner).unwrap().durable = Some(store);
        let mut dm =
            super::main_box_stop::direct(("u9xyz", "d0123abc"), ROOT, ROOT, "Check the build.");
        dm.liveness = Some(super::slack_removals::target(&dm.conversation.id));
        let check = crate::wake::Anchor::from_inbound(&dm, &route)
            .unwrap()
            .inbound(
                (dekopon_agent::wake::WakeId(1), SystemTime::now()),
                "Check again.".into(),
                (String::new(), crate::wake::Owed::Turn),
                crate::wake::WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)),
                crate::wake::WakeTurn::default(),
            );
        let chat =
            super::slack_removals::ScriptedSlack::start(|_, _| super::slack_removals::Reply::Taken);
        let driver = slack(&chat.base).driver();
        run_session(Arc::clone(&runner), route.clone(), dm, Arc::clone(&driver)).await;
        let posted = chat.of("chat.postMessage");
        assert_eq!(
            posted.last().unwrap()["text"],
            "Checking.",
            "{detail}: {posted:?}"
        );
        run_session(runner, route, check, driver).await;
        assert_eq!(chat.of("chat.postMessage"), posted, "{detail}");

        let recorded = requests.0.lock();
        assert_eq!(recorded.len(), 3);
        let (first, stable) = &recorded[0];
        let (repeat, next) = &recorded[2];
        let head = stable.unwrap();
        assert!(head > 0);
        assert_eq!(*next, Some(head));
        assert_eq!(first[..head], repeat[..head]);
        let tools = script.tools.lock();
        assert_eq!(
            serde_json::to_string(&tools[0]).unwrap(),
            serde_json::to_string(&tools[2]).unwrap()
        );
        let bash = tools[0].iter().find(|tool| tool.name == "bash").unwrap();
        assert_eq!(bash.parameters["properties"]["doing"].is_object(), asks);
        assert!(
            tools[0]
                .iter()
                .any(|tool| tool.name == DECLINE_REPLY_TOOL_NAME)
        );
        assert_eq!(
            recorded[1].0.last().unwrap(),
            "tool\nThis turn requires a reply. No tool calls from this step ran."
        );
        let history = repeat
            .iter()
            .position(|line| line == "assistant\nChecking.")
            .unwrap();
        assert!(
            repeat[history + 1..]
                .iter()
                .any(|line| line.contains("This is a repeating check."))
        );
    }
}

const ROUTER_MODEL: &str = "anthropic/test";

fn router_answer() -> Vec<u8> {
    router_response(json!({"content":"done"}), "stop")
}

fn automatic_router(server: &LoopbackServer) -> Arc<dyn ModelFactory> {
    automatic_model(&server.url(), ROUTER_MODEL)
}

fn automatic_model(url: &str, model: &str) -> Arc<dyn ModelFactory> {
    use dekopon_model::{
        inference::ModelClient,
        openrouter::{
            OpenRouterClient,
            settings::{Cache, CacheStyle, Settings},
        },
    };
    let client = OpenRouterClient::new(
        model,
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
    .with_loopback_endpoint(&format!("{url}/router/chat/completions"))
    .unwrap();
    Arc::new(super::task_time::WireModels(Arc::new(
        ModelClient::OpenRouter(client),
    )))
}

#[derive(serde::Deserialize)]
struct WireRequest {
    model: String,
    messages: Vec<Box<serde_json::value::RawValue>>,
    tools: Box<serde_json::value::RawValue>,
}

fn wire_requests(server: LoopbackServer) -> Vec<WireRequest> {
    request_bodies(server)
}

fn request_bodies<T: serde::de::DeserializeOwned>(server: LoopbackServer) -> Vec<T> {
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

struct AutomaticModels(String);

impl ModelFactory for AutomaticModels {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        automatic_model(&self.0, model.vendor_model()).build_bound(model, runtime, cancel)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_notes_extend_the_wire_history_across_failures_restart_and_failover() {
    use std::sync::atomic::AtomicI64;

    for restart in [false, true] {
        let directory = temporary();
        let journal = temporary();
        let server = LoopbackServer::sequence([
            router_answer(),
            router_answer(),
            super::failover::response(400, json!({})),
            router_response(json!({"content":"unsent draft"}), "stop"),
            router_answer(),
            super::failover::response(402, json!({})),
            router_answer(),
            router_answer(),
            router_answer(),
        ]);
        let (broker, _) = stub_broker(directory.path(), listings(8, &["cli-probe.upper"])).await;
        let clock = Arc::new(AtomicI64::new(0));
        let build = || {
            super::task_time::clocked(
                journaled_runner(
                    broker.clone(),
                    Arc::new(AutomaticModels(server.url().to_owned())),
                    journal.path(),
                ),
                &clock,
            )
        };
        let mut runner = build();
        let configured = |id: &str| {
            let mut config = model_config();
            if let ModelConfig::OpenaiCompatible { name, model, .. } = &mut config {
                *name = id.into();
                *model = id.into();
            }
            config
        };
        let mut route = persistent_route(configured("first"), window());
        route.failover = Some(Arc::new(crate::session::Failover::new(
            vec![route.model.clone(), configured("second").into()],
            Some(crate::config::FailoverSticky::Conversation),
            1,
        )));
        let mut file = message("describe");
        file.assets = vec![pending("new.png", "image/png", 12)];
        let mut job = message("job finished");
        job.message_id = MessageId::Job {
            withdrawn: dekopon_process::CancelSignal::never(),
            origin: crate::session::JobOrigin::live(&route, &job),
            receipt: None,
            id: dekopon_process::JobId::new(1),
            agent: route.agent.clone(),
            ended: SystemTime::now(),
            owed: crate::wake::Owed::Turn,
        };
        let api = serve_http(|_, _, body| {
            let response = if body.contains("unsent draft") {
                json!({"ok":false,"error":"msg_too_long"})
            } else {
                json!({"ok":true,"channel":"D1","ts":"1700000000.000001"})
            };
            super::failover::response(200, response)
        });
        let driver = slack(&api).driver();
        for (turn, mut inbound) in [
            file,
            job,
            message("stop here"),
            message("retry"),
            message("resume"),
            message("switch"),
            message("continue"),
            message("finish"),
        ]
        .into_iter()
        .enumerate()
        {
            if restart && matches!(turn, 3 | 4) {
                drop(runner);
                runner = build();
            }
            let now = crate::journal::millis(SystemTime::now());
            clock.store(
                i64::try_from(now).unwrap() + if turn == 4 { 3_600_000 } else { 0 },
                Ordering::SeqCst,
            );
            inbound.reply = ReplyTarget::Slack {
                channel: "D1".into(),
                thread_ts: None,
            };
            run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::clone(&driver),
            )
            .await;
        }
        let mut requests = wire_requests(server);
        assert_eq!(requests.len(), 9);
        let retry = requests.remove(5);
        assert_eq!(retry.model, "first");
        assert_eq!(requests[5].model, "second");
        assert_eq!(requests[6].model, "second");
        assert_eq!(retry.tools.get(), requests[5].tools.get());
        assert!(
            retry
                .messages
                .iter()
                .map(|m| m.get())
                .eq(requests[5].messages.iter().map(|m| m.get()))
        );
        assert_each_turn_starts_with_the_last(&requests);
        for (turn, note) in [
            (0, "new.png"),
            (1, "job finished"),
            (3, "the previous turn stopped before answering"),
            (4, "Your previous answer was not delivered"),
            (4, "resumed after about 1 hour"),
            (6, "second (switched from first)"),
        ] {
            assert!(
                requests[turn].messages.last().unwrap().get().contains(note),
                "{turn} {note}"
            );
        }
        let last = &requests[7].messages;
        for note in [
            "new.png",
            "Replayed turns keep",
            "the previous turn stopped",
            "Your previous answer",
            "resumed after",
        ] {
            assert_eq!(
                last.iter()
                    .filter(|message| message.get().contains(note))
                    .count(),
                1,
                "{note}"
            );
        }
        assert!(
            last.iter()
                .all(|message| !message.get().contains("unsent draft"))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_one_request_journal_turn_starts_the_next_turns_first_request() {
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

#[derive(Clone, Copy, Debug)]
enum Between {
    Nothing,
    Restart,
    IdleEviction,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_is_listed_once_and_its_request_replays_in_dms_and_channels() {
    let cases = [ConversationKind::DirectMessage, ConversationKind::Channel]
        .into_iter()
        .flat_map(|kind| {
            [Between::Nothing, Between::Restart, Between::IdleEviction]
                .map(|between| (kind, between))
        });
    for (kind, between) in cases {
        let at = |text: &str| {
            let mut inbound = message(text);
            inbound.conversation.kind = kind;
            inbound
        };
        let directory = temporary();
        let journal = temporary();
        let server = LoopbackServer::sequence(std::iter::repeat_n(router_answer(), 4));
        let (broker, _) = stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
        let idle_timeout = match between {
            Between::Nothing | Between::Restart => window().idle_timeout,
            Between::IdleEviction => Duration::from_millis(1),
        };
        let route = persistent_route(
            model_config(),
            MemoryWindow {
                idle_timeout,
                ..window()
            },
        );
        let driver = Arc::new(RecordingDriver::default());
        let mut runner =
            journaled_runner(broker.clone(), automatic_router(&server), journal.path());
        let mut file = at("what is this?");
        file.assets = vec![pending("shot.png", "image/png", 10)];
        for inbound in [at("SEED"), file, at("and now?"), at("and later?")] {
            match between {
                Between::Nothing => {}
                Between::Restart => {
                    runner =
                        journaled_runner(broker.clone(), automatic_router(&server), journal.path());
                }
                Between::IdleEviction => tokio::time::sleep(Duration::from_millis(5)).await,
            }
            run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        let requests = wire_requests(server);
        assert_eq!(requests.len(), 4, "{kind:?} {between:?}");
        let newest = |turn: usize| requests[turn].messages.last().unwrap().get().to_owned();
        let (with_file, follow_up) = (newest(1), newest(2));
        assert!(
            with_file.contains("shot.png") && with_file.contains("attached to this message"),
            "{kind:?} {between:?}: {with_file}"
        );
        assert!(
            !follow_up.contains("shot.png"),
            "{kind:?} {between:?}: {follow_up}"
        );
        assert_each_turn_starts_with_the_last(&requests);
        assert_eq!(
            requests[3]
                .messages
                .iter()
                .filter(|m| m.get().contains("shot.png"))
                .count(),
            1
        );
    }
}

fn before_the_message(request: &WireRequest) -> (usize, Value) {
    let at = request.messages.len() - 2;
    (
        at,
        serde_json::from_str(request.messages[at].get()).unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_granted_thread_reader_keeps_the_openrouter_request_prefix() {
    use dekopon_broker_protocol::ChatTransportKind;

    for (kind, grant, command) in [
        (
            ChatTransportKind::Slack,
            "chat.slack.history.read",
            "chat slack get last 20",
        ),
        (
            ChatTransportKind::Discord,
            "chat.discord.history.read",
            "chat discord get last 20",
        ),
    ] {
        let directory = temporary();
        let journal = temporary();
        let server = LoopbackServer::sequence(std::iter::repeat_n(router_answer(), 4));
        let (broker, _) = stub_broker(
            directory.path(),
            vec![super::memory_notice::chat_listing(grant, "alice"); 4],
        )
        .await;
        let runner = journaled_runner(broker, automatic_router(&server), journal.path());
        let route = persistent_route(model_config(), window());
        let driver = Arc::new(RecordingDriver::default());
        for id in ["101", "102", "103", "job"] {
            let mut inbound = message(id);
            inbound.transport_kind = kind;
            inbound.conversation.thread = Some("100".into());
            inbound.message_id = if id == "job" {
                MessageId::Job {
                    withdrawn: dekopon_process::CancelSignal::never(),
                    origin: crate::session::JobOrigin::live(&route, &inbound),
                    receipt: None,
                    id: dekopon_process::JobId::new(1),
                    agent: route.agent.clone(),
                    ended: SystemTime::now(),
                    owed: crate::wake::Owed::Turn,
                }
            } else {
                MessageId::Native(id.into())
            };
            run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        let requests = wire_requests(server);
        assert_eq!(requests.len(), 4);
        assert!(
            !before_the_message(&requests[2]).1["content"]
                .as_str()
                .unwrap()
                .contains(command)
        );
        for request in &requests[..2] {
            assert!(
                before_the_message(request).1["content"]
                    .as_str()
                    .unwrap()
                    .contains(command)
            );
        }
        assert_each_turn_starts_with_the_last(&requests);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pooled_room_replays_the_reader_only_for_the_current_thread() {
    let directory = temporary();
    let journal = temporary();
    let server = LoopbackServer::sequence(std::iter::repeat_n(router_answer(), 3));
    let (broker, _) = stub_broker(
        directory.path(),
        vec![super::memory_notice::chat_listing("chat.slack.history.read", "alice"); 3],
    )
    .await;
    let first = "1700000000.000001";
    let other = "1700000000.000002";
    for inbound in [
        said("u1", "1700000000.000003", first, "first question"),
        said("u1", "1700000000.000004", other, "other question"),
        said("u1", "1700000000.000005", first, "follow up"),
    ] {
        run_settled(
            journaled_runner(broker.clone(), automatic_router(&server), journal.path()),
            level_route(MemoryLevel::Channel),
            inbound,
            Arc::new(RoomDriver::default()),
        )
        .await;
    }
    let requests = wire_requests(server);
    assert_eq!(requests.len(), 3);
    let hints = |request: &WireRequest| {
        request
            .messages
            .iter()
            .filter(|item| item.get().contains("chat slack get last 20"))
            .count()
    };
    assert_eq!(hints(&requests[1]), 1);
    assert_eq!(hints(&requests[2]), 2);
    let (at, _) = before_the_message(&requests[0]);
    assert_eq!(
        requests[2].messages[at].get(),
        requests[0].messages[at].get()
    );
    assert!(
        requests[2]
            .messages
            .iter()
            .any(|item| item.get().contains("other question"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_warns_when_the_root_leaves_the_replay_window() {
    let responses = (0..4).map(|_| mapped("alice", "cli-probe.upper")).collect();
    let mut room = Lineage::new(MemoryLevel::Thread, responses).await;
    if let MemoryPolicy::Persistent(window) = &mut room.route.memory {
        window.limits.max_turns = 1;
    }
    room.post(SOURCE, S1, S1, "opening question").await;
    room.post(SOURCE, S2, S1, "first reply").await;
    room.post(SOURCE, S3, S1, "second reply").await;
    room.post(SOURCE, S4, S1, "follow up").await;

    let first = joined(&room.models.prompt(1));
    assert!(first.contains("opening question"));
    assert!(!first.contains("Some earlier messages"));
    let last = joined(&room.models.prompt(3));
    assert!(!last.contains("opening question"));
    assert!(last.contains("second reply"));
    assert!(last.contains("Some earlier messages"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_replays_the_room_gap_without_the_previous_speakers_reader() {
    let directory = temporary();
    let journal = temporary();
    let server = LoopbackServer::sequence(std::iter::repeat_n(router_answer(), 2));
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            super::memory_notice::chat_listing("chat.slack.history.read", "alice"),
            super::memory_notice::chat_listing("chat.slack.asset.import", "bob"),
        ],
    )
    .await;
    let root = "1700000000.000001";
    for inbound in [
        said("u1", "1700000000.000002", root, "first question"),
        said("u2", "1700000000.000003", root, "second question"),
    ] {
        run_settled(
            journaled_runner(broker.clone(), automatic_router(&server), journal.path()),
            level_route(MemoryLevel::Thread),
            inbound,
            Arc::new(RoomDriver::default()),
        )
        .await;
    }
    assert_eq!(capability_listings(&mut observed), 2);
    let requests = wire_requests(server);
    assert_eq!(requests.len(), 2);
    assert!(
        before_the_message(&requests[0]).1["content"]
            .as_str()
            .unwrap()
            .contains("chat slack get last 20")
    );
    assert!(
        before_the_message(&requests[1]).1["content"]
            .as_str()
            .unwrap()
            .contains("Some earlier messages")
    );
    let replay = &requests[1].messages;
    assert!(
        replay
            .iter()
            .any(|item| item.get().contains("first question"))
    );
    assert!(
        replay
            .iter()
            .any(|item| item.get().contains("none are in your memory"))
    );
    assert!(
        !replay
            .iter()
            .any(|item| item.get().contains("chat slack get"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_memory_notice_keeps_each_request_a_prefix_of_the_next_from_the_first_turn() {
    let directory = temporary();
    let journal = temporary();
    let server = LoopbackServer::sequence(std::iter::repeat_n(router_answer(), 2));
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let runner = journaled_runner(broker, automatic_router(&server), journal.path());
    let route = persistent_route(model_config(), window());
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
    let mut window = window();
    window.limits.max_turns = 2;
    let route = persistent_route(model_config(), window);
    let first = message("FIRST");
    let stem = ConversationKey::of(
        &route.agent,
        &route.transport,
        &first.conversation,
        Some(first.state_owner()),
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

fn router_step(delta: serde_json::Value) -> Vec<u8> {
    router_response(delta, "tool_calls")
}

fn router_response(delta: serde_json::Value, finish_reason: &str) -> Vec<u8> {
    let body = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({"model": ROUTER_MODEL, "choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]})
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
async fn a_shared_turn_keeps_each_tool_batch_across_restart() {
    for room in [SharedTurn::GroupDm, SharedTurn::PrivateThread] {
        let requests = shared_tool_batches(room).await;
        assert_each_turn_starts_with_the_last(&requests[4..6]);
        assert_eq!(reasoning_steps(&requests[7]), 4);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shared_turn_keeps_the_boundary_where_private_assistant_content_was_removed() {
    let requests = shared_tool_batches(SharedTurn::Draft).await;
    let first_changed = requests[4]
        .messages
        .iter()
        .zip(&requests[5].messages)
        .position(|(live, replay)| live.get() != replay.get());
    assert_eq!(first_changed, Some(requests[2].messages.len()));
    assert_eq!(reasoning_steps(&requests[5]), 2);
    assert!(
        requests[4]
            .messages
            .iter()
            .any(|m| m.get().contains("unsent-draft"))
    );
    for request in &requests[5..] {
        assert!(
            !request
                .messages
                .iter()
                .any(|m| m.get().contains("unsent-draft"))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn removing_a_slack_forward_omits_reasoning_for_the_whole_turn() {
    let authored = shared_tool_batches(SharedTurn::GroupDm).await;
    assert_eq!(reasoning_steps(&authored[5]), 4);
    let requests = shared_tool_batches(SharedTurn::Forward).await;
    assert!(
        requests[4]
            .messages
            .iter()
            .any(|m| m.get().contains("PRIVATE-TITLE"))
    );
    for request in &requests[5..] {
        assert_eq!(reasoning_steps(request), 0);
        assert!(
            !request
                .messages
                .iter()
                .any(|m| m.get().contains("PRIVATE-TITLE"))
        );
    }
}

fn reasoning_steps(request: &WireRequest) -> usize {
    request
        .messages
        .iter()
        .filter(|m| m.get().contains("private-reasoning-"))
        .count()
}

enum SharedTurn {
    GroupDm,
    PrivateThread,
    Draft,
    Forward,
}

async fn shared_tool_batches(turn: SharedTurn) -> Vec<WireRequest> {
    let directory = temporary();
    let journal = temporary();
    let batches = [7, 9, 1, 1];
    let steps = batches.into_iter().enumerate().map(|(step, count)| {
        let calls = (0..count)
            .map(|index| {
                let id = format!("call-{step}-{index}");
                let mut call = router_call(&id, "bash", &format!("printf {id}"));
                call["index"] = json!(index);
                call
            })
            .collect::<Vec<_>>();
        let mut delta = json!({
            "tool_calls": calls,
            "reasoning_details": [{"index":0,"type":"reasoning.encrypted","id":format!("r{step}"),
                "format":"opaque","data":format!("private-reasoning-{step}")}]
        });
        if matches!(turn, SharedTurn::Draft) && step == 2 {
            delta["content"] = json!("unsent-draft");
        }
        router_step(delta)
    });
    let server = LoopbackServer::sequence(steps.chain(std::iter::repeat_n(router_answer(), 4)));
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.reverse"),
            mapped("carol", "cli-probe.upper"),
        ],
    )
    .await;
    let mut route = level_route(MemoryLevel::Thread);
    route.limits.max_steps = 6;
    route.limits.max_capability_calls = 40;
    let root = "1700000000.000001";
    let mut first = room_message("u1", root, root, "Review");
    if matches!(turn, SharedTurn::Forward) {
        first.absorb(said(
            "u1",
            root,
            root,
            "[quoted Slack forward]\nPRIVATE-TITLE",
        ));
    }
    if matches!(turn, SharedTurn::PrivateThread) {
        route.follow = true;
        route.path = "/slack/dev/channel".parse().unwrap();
    }
    let mut messages = [
        first,
        room_message("u1", "1700000000.000002", root, "Follow up"),
        room_message("u2", "1700000000.000003", root, "Different grant"),
        room_message("u3", "1700000000.000004", root, "Same grant"),
    ];
    for inbound in &mut messages {
        if matches!(turn, SharedTurn::PrivateThread) {
            inbound.conversation.kind = ConversationKind::Thread;
            inbound.slack_private_follow = true;
        }
        inbound.assets.clear();
        inbound.addressed = Some(true);
    }
    let stem = room_stem(&route, &messages[0], Some(root));
    for inbound in messages {
        run_session(
            journaled_runner(broker.clone(), automatic_router(&server), journal.path()),
            route.clone(),
            inbound,
            Arc::new(RoomDriver::default()),
        )
        .await;
    }
    let requests = wire_requests(server);
    assert_eq!(requests.len(), 8);
    assert_eq!(reasoning_steps(&requests[4]), batches.len());
    let rows = journal_records(&journal.path().join(stem).with_extension("jsonl"));
    assert_eq!(rows.len(), 4);
    let counts = rows[0]
        .1
        .as_array()
        .unwrap()
        .split(|item| item.get("exchange").is_none())
        .filter(|step| !step.is_empty())
        .map(<[_]>::len)
        .collect::<Vec<_>>();
    assert_eq!(counts, batches);
    let stored = rows[0].1.to_string();
    assert!(!stored.contains("unsent-draft"));
    assert!(!stored.contains("PRIVATE-TITLE"));
    match turn {
        SharedTurn::Forward => assert!(!stored.contains("private-reasoning-")),
        SharedTurn::Draft => assert!(!stored.contains("private-reasoning-2")),
        SharedTurn::GroupDm | SharedTurn::PrivateThread => {
            assert!(stored.contains("private-reasoning-0"))
        }
    }
    assert_eq!(reasoning_steps(&requests[6]), 0);
    for request in &requests[5..] {
        let replayed = request
            .messages
            .iter()
            .map(|message| serde_json::from_str::<Value>(message.get()).unwrap())
            .filter_map(|message| message["tool_calls"].as_array().map(Vec::len))
            .collect::<Vec<_>>();
        assert_eq!(replayed, batches);
        assert!(request.messages.iter().any(|m| m.get().contains("Review")));
        assert!(request.messages.iter().any(|m| m.get().contains("done")));
        assert_eq!(
            request
                .messages
                .iter()
                .filter(|m| m.get().contains("[exit code: 0]"))
                .count(),
            batches.iter().sum::<usize>()
        );
    }
    requests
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
        router_answer(),
    ]);
    let (broker, _) = stub_broker(directory.path(), listings(16, &["cli-probe.upper"])).await;
    let runner = journaled_runner(broker, automatic_router(&server), journal.path());
    let route = persistent_route(model_config(), window());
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
    let requests = wire_requests(server);
    let [_, _, _, _, _, _, second_batch, _, third_first] = requests.as_slice() else {
        panic!("expected nine requests, got {}", requests.len());
    };
    assert_each_turn_starts_with_the_last(&requests[4..]);
    let after = second_batch.messages.len();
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
        ["call-bash", "call-unknown-2"]
    );
    for (offset, id) in [(1, "call-bash"), (2, "call-unknown-2")] {
        let result: Value =
            serde_json::from_str(third_first.messages[after + offset].get()).unwrap();
        assert_eq!(result["role"], "tool");
        assert_eq!(result["tool_call_id"], id);
    }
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
async fn a_narrower_grant_keeps_shared_results_but_cannot_repeat_the_call() {
    for (sender, principal) in [("u1", "alice"), ("u2", "bob")] {
        let directory = temporary();
        let journal = temporary();
        let listing = |principal: &str, grant: &str| {
            ResponseEnvelope::chat_capabilities(
                vec![capability(grant)],
                vec!["probe".into()],
                BTreeMap::new(),
                Some(principal.parse().unwrap()),
            )
        };
        let (broker, mut observed) = stub_broker(
            directory.path(),
            vec![
                listing("alice", "cli-probe.upper"),
                upper_proposal("first"),
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
                listing(principal, "cli-probe.reverse"),
                refused_command("dekopon-shell: probe: cli-probe.upper isn't granted in this chat. Granted here: cli-probe.reverse. `probe --help` shows command syntax.\n"),
            ],
        )
        .await;
        let models = ModelScript::new([
            script_call("probe upper --text first && printf %s%s SAVED- RESULT"),
            answer("Delivered reply"),
            read_record("lookup", 1),
            script_call("probe upper --text again"),
            answer("Refused"),
        ]);
        let root = "1700000000.000001";
        let first = room_message("u1", root, root, "First question");
        let next = room_message(sender, "1700000000.000002", root, "Check again");
        for message in [&first, &next] {
            run_session(
                journaled_runner(
                    broker.clone(),
                    Arc::new(Arc::clone(&models)),
                    journal.path(),
                ),
                level_route(MemoryLevel::Thread),
                message.clone(),
                Arc::new(RoomDriver::default()),
            )
            .await;
        }
        let prior = joined(&models.prompt(2));
        assert!(
            prior.contains("SAVED-RESULT") && prior.contains("Delivered reply"),
            "{prior}"
        );
        assert!(!prior.contains("different capability grant"));
        assert!(models.prompt(3).last().unwrap().1.contains("SAVED-RESULT"));
        let refused = models.prompt(4);
        let (role, result) = refused.last().unwrap();
        assert_eq!(role, "tool");
        assert!(result.contains("isn't granted in this chat"), "{result}");
        for message in [&first, &next] {
            let BrokerRequest::Capabilities {
                attestation: Some(claim),
                ..
            } = observed.try_recv().unwrap().request
            else {
                panic!("expected a fresh grant")
            };
            assert_eq!(claim.subjects, message.subject);
            let BrokerRequest::Run {
                attestation: Some(claim),
                ..
            } = observed.try_recv().unwrap().request
            else {
                panic!("expected the current speaker's command")
            };
            assert_eq!(claim.subjects, message.subject);
        }
        assert!(observed.try_recv().is_err());
    }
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
            (0..3)
                .map(|_| ResponseEnvelope::session_refused(&SessionRefusal::UnmappedSubject))
                .collect(),
        )
        .await;
        let models = ModelScript::forbidden();
        let mut route = level_route(level);
        let id = "1700000000.000003";
        let (first, second) = ("1700000000.000001", "1700000000.000002");
        let driver = Arc::new(RoomDriver::default());
        let quoted = "[gateway: room post from u3, not registered here]\n\"09:20\\n\\\"west\\\"\"\n[message truncated by the gateway]";
        route.memory_knobs.as_mut().unwrap().capture_max_item_bytes =
            quoted.len().try_into().unwrap();
        for (attempt, root) in [first, first, second].into_iter().enumerate() {
            let runner = journaled_runner(
                broker.clone(),
                Arc::new(Arc::clone(&models)),
                journal.path(),
            );
            let post = said(
                "u3",
                id,
                root,
                "09:20\n\"west\"🛳extra entries from the rest of the day",
            );
            let stem = room_stem(&route, &post, route.session_thread(&post.conversation));
            run_session(
                runner,
                route.clone(),
                post,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
            if attempt == 0 {
                let path = journal.path().join(stem).with_extension("jsonl");
                let bytes = std::fs::read(&path).unwrap();
                let body = bytes.iter().position(|byte| *byte == b'\n').unwrap() + 1;
                std::fs::write(path, &bytes[..body]).unwrap();
            }
        }
        assert!(driver.0.lock().is_empty());
        let msg = room_message("u3", id, first, "");
        let rows = |root| {
            let path = journal
                .path()
                .join(room_stem(&route, &msg, root))
                .with_extension("jsonl");
            if path.exists() {
                let records = journal_records(&path);
                for (_, body) in &records {
                    assert_eq!(body[0]["user"]["text"], quoted);
                }
                records.len()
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

#[tokio::test(flavor = "multi_thread")]
async fn a_private_thread_on_a_journal_route_is_a_room_only_when_invited_or_followed() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"] = json!({"/slack/workspace-slack/channel": doc["routes"]["/fauxlack/dev/dm"]});
    doc["routes"]["/slack/workspace-slack/channel"]["memory"] = json!({"mode": "persistent"});
    doc["transports"][0] = json!({"name": "workspace-slack", "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"memory": {"path": directory.path().join("journal")},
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
            &routes.first_route().follow_key(&invited_thread),
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
        )
        .unwrap();
    let generation = crate::gateway::CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    generation.set_follow(Some(Arc::clone(&table)));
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
    assert!(uninvited.slack_room_text.is_some());
    assert!(invited.slack_room_text.is_some());

    let broker_directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        broker_directory.path(),
        (0..2).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let models = ModelScript::new((0..2).map(|_| answer("ok")));
    let mut runner = Arc::into_inner(journaled_runner(
        broker,
        Arc::new(Arc::clone(&models)),
        journal.path(),
    ))
    .unwrap();
    runner.follow = Some(table);
    let runner = Arc::new(runner);
    let mut route = persistent_route(model_config(), window());
    route.transport = "workspace-slack".to_owned();
    route.follow = true;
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

async fn private_channel_message(
    generation: &crate::gateway::CurrentGeneration,
    ts: &str,
    mut event: Value,
) -> InboundMessage {
    event["channel"] = json!("g0123abc");
    event["channel_type"] = json!("group");
    let socket = spawn_socket_mock(vec![events_envelope(ts, event)]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base).with_generation(generation.clone());
    transport.connect().await.unwrap();
    next_message(&mut transport).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_private_thread_followed_from_its_root_recalls_the_root_in_its_first_room_turn() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"] = json!({"/slack/workspace-slack": doc["routes"]["/fauxlack/dev/dm"]});
    doc["routes"]["/slack/workspace-slack"]["memory"] = json!({"mode": "persistent"});
    doc["transports"][0] = json!({"name": "workspace-slack", "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"memory": {"path": directory.path().join("journal")},
        "assets": {"path": directory.path().join("assets")}});
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    for (fetch, stay) in [(true, true), (false, true), (true, false)] {
        let generation =
            crate::gateway::CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        let mut replies = vec![
            ResponseEnvelope::chat_capabilities(
                vec![capability(STAY)],
                vec!["follow".to_owned()],
                BTreeMap::new(),
                Some("alice".parse().unwrap()),
            )
            .with_memories(vec![dekopon_broker_protocol::OpenMemory {
                name: "house".parse().unwrap(),
                about: "how the house runs".to_owned(),
                access: dekopon_broker_protocol::StorageAccess::ReadOnly,
            }]),
        ];
        let mut turns = Vec::new();
        if fetch {
            turns.push(fetch_asset_call(1));
        }
        if stay {
            replies.extend([
                invoked(STAY, json!({})),
                ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
            ]);
            turns.push(script_call("follow stay"));
        }
        turns.extend([
            answer("Noted PINEAPPLE."),
            fetch_asset_call(1001),
            tool_call("preview", "fetch_chat_asset", json!({"id":1002})),
            answer("PINEAPPLE."),
        ]);
        let mut room = SharedRoom::new(
            private_image_route("workspace-slack"),
            replies
                .into_iter()
                .map(plain_response)
                .chain([alice()])
                .collect(),
            turns,
        )
        .await;
        generation.set_follow(Some(follow_nobody_yet(&mut room.runner)));
        let uploads = Uploads::new(&[("photo.png", PHOTO)]);
        room.serve(Arc::<Uploads>::clone(&uploads));
        let mut event = channel_message(
            "u9xyz",
            ROOT,
            None,
            "<@u0botbot> remember PINEAPPLE and follow along",
        );
        let file = |name: &str| {
            json!({"name": name, "id": format!("F-{name}"),
            "url_private": format!("https://files.slack.com/f/{name}"),
            "mimetype": "image/png", "size": PHOTO.len()})
        };
        event["files"] = json!([file("photo.png")]);
        if fetch {
            event["attachments"] = json!([{"is_msg_unfurl": true, "is_share": true,
                "text": "PRIVATE-TITLE", "files": [file("private.png")]}]);
        }
        let mut root = private_channel_message(&generation, ROOT, event).await;
        assert!(!root.slack_private_follow);
        if !fetch {
            let mut preview = root.clone();
            preview.text = "[quoted Slack forward]\nPRIVATE-TITLE\n[/quoted Slack forward]".into();
            preview.assets = vec![pending("private.png", "image/png", PHOTO.len() as u64)];
            root.absorb(preview);
        }
        room.turn(root).await;
        let models = &room.models;
        assert!(joined(&models.prompt(0)).contains("PRIVATE-TITLE"));
        assert!(joined(&models.prompt(0)).contains("private.png"));
        assert_eq!(uploads.fetches.load(Ordering::SeqCst), usize::from(fetch));
        if fetch {
            assert_picture(models, 1, 1, PHOTO);
        }
        let next = models.requests();
        let ts = "1700000000.000002";
        let event = channel_message(
            "u9xyz",
            ts,
            Some(ROOT),
            "<@u0botbot> which fruit did I name?",
        );
        let reply = private_channel_message(&generation, ts, event).await;
        room.turn(reply).await;
        let prompt = models.prompt(next);
        assert_eq!(listed(&prompt), [1001]);
        if fetch {
            assert!(prompt.contains(&(
                "tool".into(),
                dekopon_model::model::history::refetch_notice(1001)
            )));
            assert_eq!(replayed_fetch(models, next), json!({"id": 1001}));
        }
        assert!(!joined(&prompt).contains("private.png"));
        assert!(tool_message(models, next + 2).contains("There is no chat-asset:1002"));
        assert_picture(models, next + 1, 1001, PHOTO);
        assert_eq!(
            uploads.fetches.load(Ordering::SeqCst),
            usize::from(fetch) + 1
        );
        assert!(joined(&prompt).contains("[gateway: Slack supplied a link preview]"));
        assert!(!joined(&prompt).contains("PRIVATE-TITLE"));
        assert!(
            prompt
                .iter()
                .any(|(role, text)| role == "user" && text.contains("remember PINEAPPLE")),
            "{prompt:?}"
        );
        assert!(
            prompt.iter().any(|(role, text)| role == "user"
                && text.starts_with(
                    "[gateway: Shown with the message above, for the person who sent it.]"
                )
                && text.ends_with("\n- house (read-only): how the house runs")),
            "{prompt:?}"
        );
        assert!(
            prompt
                .iter()
                .any(|(role, text)| role == "assistant" && text.contains("Noted PINEAPPLE.")),
            "{prompt:?}"
        );
        assert!(
            !prompt
                .iter()
                .any(|(_, text)| text.contains("none are in your memory")),
            "{prompt:?}"
        );
    }
}

fn replayed_fetch(models: &ModelScript, request: usize) -> Value {
    let [call]: [Value; 1] = replayed_fetches(models, request).try_into().unwrap();
    call
}

fn replayed_fetches(models: &ModelScript, request: usize) -> Vec<Value> {
    models.prompts.lock()[request]
        .iter()
        .filter_map(|message| {
            if let ModelMessage::Journal {
                message: dekopon_model::replay::ReplayMessage::Assistant { calls, .. },
            } = message
            {
                Some(calls)
            } else {
                None
            }
        })
        .flatten()
        .filter(|call| call.name == "fetch_chat_asset")
        .map(|call| serde_json::from_str(&text_of(&call.arguments)).unwrap())
        .collect()
}

async fn opening_room(
    route: crate::routes::BoundRoute,
    mut turns: Vec<AssistantTurn>,
) -> SharedRoom {
    turns.extend([
        script_call("follow stay"),
        answer("following"),
        answer("again"),
    ]);
    let mut room = SharedRoom::new(
        route,
        vec![
            plain_response(ResponseEnvelope::chat_capabilities(
                vec![capability(STAY), capability("asset.cat")],
                vec!["follow".into(), "asset".into()],
                BTreeMap::new(),
                Some("alice".parse().unwrap()),
            )),
            plain_response(invoked(STAY, json!({}))),
            plain_response(ResponseEnvelope::invocation(
                record_success(),
                vec![],
                vec![],
                vec![],
            )),
            bob(),
        ],
        turns,
    )
    .await;
    follow_nobody_yet(&mut room.runner);
    room
}

async fn follow_and_ask_again(room: &SharedRoom, mut first: InboundMessage) {
    first.conversation.kind = ConversationKind::Thread;
    room.turn(first).await;
    ask_again(room).await;
}

async fn ask_again(room: &SharedRoom) {
    let mut next = said("u2", "1700000000.000002", ROOT, "again");
    next.conversation.kind = ConversationKind::Thread;
    room.turn(next).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_preview_fetches_stay_out_of_another_speakers_replay() {
    const PRIVATE: &[u8] = b"private preview contents";
    for late in [false, true] {
        let id = if late { 1 } else { 2 };
        let mut room = opening_room(
            private_image_route("dev"),
            vec![fetch_asset_call(id), fetch_asset_call(id + 1)],
        )
        .await;
        room.serve(Uploads::new(&[
            ("private.txt", PRIVATE),
            ("private.png", PHOTO),
        ]));
        let files = vec![
            pending("private.txt", "text/plain", PRIVATE.len() as u64),
            pending("private.png", "image/png", PHOTO.len() as u64),
        ];
        if late {
            let mut first = said("u1", ROOT, ROOT, "look");
            first.conversation.kind = ConversationKind::Thread;
            let mut preview = first.clone();
            preview.text = "private preview".into();
            preview.assets = files;
            let session = run_session(
                Arc::clone(&room.runner),
                room.route.clone(),
                first,
                Arc::clone(&room.driver) as Arc<dyn ChatDriver>,
            );
            room.runner.gate.enrich(Box::new(preview)).unwrap();
            session.await;
            ask_again(&room).await;
        } else {
            let mut first = quoting_post("u1", ROOT, ROOT, "look");
            first.slack_room_text = Some(crate::transport::SlackRoomText::WithPreview {
                authored: "look".into(),
                uploads: 1,
            });
            first.assets = vec![pending("direct.png", "image/png", PHOTO.len() as u64)];
            first.assets.extend(files);
            follow_and_ask_again(&room, first).await;
        }
        assert_eq!(tool_message(&room.models, 1).as_bytes(), PRIVATE);
        assert_picture(&room.models, 2, id + 1, PHOTO);
        let prompt = room.models.prompt(4);
        assert_eq!(listed(&prompt), if late { vec![] } else { vec![1001] });
        assert!(joined(&prompt).contains("following"));
        assert!(!joined(&prompt).contains("private preview contents"));
        assert!(!joined(&prompt).contains(&dekopon_model::model::history::refetch_notice(id + 1)));
        assert!(replayed_fetches(&room.models, 4).is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_fetch_refusal_and_retry_each_use_the_room_number_before_capture() {
    struct Retry(AtomicUsize);
    impl AssetFetcher for Retry {
        fn fetch(
            &self,
            _: &AssetSourceRef,
            _: u64,
        ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
            let attempt = self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if attempt == 0 {
                    Err(TransportError::Closed)
                } else {
                    Ok(PHOTO.to_vec())
                }
            })
        }
    }
    let mut route = private_image_route("dev");
    let cap = 40;
    route.memory_knobs.as_mut().unwrap().capture_max_item_bytes = cap;
    let mut room = opening_room(route, vec![fetch_asset_call(1), fetch_asset_call(1)]).await;
    room.serve(Arc::new(Retry(AtomicUsize::new(0))));
    follow_and_ask_again(&room, upload("u1", ROOT, ROOT, "photo.png")).await;
    let refusal = tool_message(&room.models, 1);
    assert!(
        refusal.starts_with("chat-asset:1 could not be read"),
        "{refusal}"
    );
    assert_picture(&room.models, 2, 1, PHOTO);
    let prompt = room.models.prompt(4);
    assert_eq!(listed(&prompt), [1001]);
    assert_eq!(
        replayed_fetches(&room.models, 4),
        [json!({"id":1001}), json!({"id":1001})]
    );
    let results: Vec<_> = prompt
        .iter()
        .filter(|(role, _)| role == "tool")
        .map(|(_, text)| text.as_str())
        .collect();
    let shorten =
        |text: &str| dekopon_shell::context_slice(&room.route.tool_output, text, cap as usize);
    assert_eq!(
        results[0],
        shorten("chat-asset:1001 could not be read (closed).")
    );
    assert_eq!(
        results[1],
        shorten(&dekopon_model::model::history::refetch_notice(1001))
    );
}

async fn replay_opening_fetch(
    mime: &str,
    bytes: &'static [u8],
    route: crate::routes::BoundRoute,
) -> (Value, String) {
    let mut room = opening_room(
        route,
        vec![tool_call(
            "opening",
            "fetch_chat_asset",
            json!({"id":"chat-asset:1"}),
        )],
    )
    .await;
    room.serve(Uploads::new(&[("upload", bytes)]));
    let mut first = said("u1", ROOT, ROOT, "look");
    first.assets = vec![pending("upload", mime, bytes.len() as u64)];
    follow_and_ask_again(&room, first).await;
    let prompt = room.models.prompt(3);
    assert_eq!(listed(&prompt), [1001]);
    let result = prompt
        .into_iter()
        .find(|(role, _)| role == "tool")
        .unwrap()
        .1;
    (replayed_fetch(&room.models, 3), result)
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_text_fetch_renumbers_read_advice_without_rewriting_file_contents() {
    use dekopon_core::tool_output::{Form, Unit};
    let mut route = private_image_route("dev");
    let strategy = Arc::make_mut(&mut route.tool_output);
    strategy.budget = [(Unit::Bytes, 48)].into();
    strategy.keep.head = [(Unit::Bytes, 32)].into();
    strategy.keep.tail = [(Unit::Bytes, 16)].into();
    strategy.text.header = Some(Form::Conditional {
        whole: "Read {path}".into(),
        otherwise: "No reader".into(),
    });
    let (call, result) = replay_opening_fetch(
        "text/plain",
        b"literal chat-asset:1 in the log\nmore data that will be cut here\nend chat-asset:1",
        route,
    )
    .await;
    assert_eq!(call, json!({"id": 1001}));
    assert!(
        result.starts_with("Read chat-asset:1001\nliteral chat-asset:1"),
        "{result}"
    );
    assert!(
        result.contains("end chat-asset:1\n[incomplete:"),
        "{result}"
    );
    assert!(result.ends_with("the whole output is in chat-asset:1001; read it with asset cat chat-asset:1001 | head or asset cat chat-asset:1001 | tail]"), "{result}");
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_image_fetch_uses_the_room_number_before_capture_shortens_its_notice() {
    let mut route = private_image_route("dev");
    route.memory_knobs.as_mut().unwrap().capture_max_item_bytes = 80;
    let notice = dekopon_model::model::history::refetch_notice(1001);
    let expected = dekopon_shell::context_slice(&route.tool_output, &notice, 80);
    let (call, result) = replay_opening_fetch("image/png", PHOTO, route).await;
    assert_eq!(call, json!({"id": 1001}));
    assert!(result.starts_with("chat-asset:1001 "), "{result}");
    assert!(result.len() < notice.len());
    assert_eq!(result, expected);
}

fn private_image_route(transport: &str) -> crate::routes::BoundRoute {
    let mut model = model_config();
    if let ModelConfig::OpenaiCompatible { modalities, .. } = &mut model {
        *modalities = vec![crate::config::Modality::Image];
    }
    let mut route = persistent_route(model, window());
    route.transport = transport.into();
    route.follow = true;
    route
}

fn assert_picture(models: &ModelScript, request: usize, id: u64, bytes: &[u8]) {
    use dekopon_model::model::ContentPart;
    let picture = models.prompts.lock()[request]
        .iter()
        .filter_map(ModelMessage::parts)
        .flatten()
        .find_map(|part| match part {
            ContentPart::Image { data, .. } if data.id() == id => Some(data.read().unwrap()),
            ContentPart::Text(_)
            | ContentPart::Image { .. }
            | ContentPart::File { .. }
            | ContentPart::Audio { .. } => None,
        });
    assert_eq!(
        picture.as_deref(),
        Some(bytes),
        "{:?}",
        models.prompt(request)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_files_survive_idle_and_restart_but_stay_in_the_invited_thread() {
    let opener = || {
        ResponseEnvelope::chat_capabilities(
            vec![capability(STAY)],
            vec!["follow".into()],
            BTreeMap::new(),
            Some("alice".parse().unwrap()),
        )
    };
    let mut room = SharedRoom::new(
        private_image_route("dev"),
        [
            opener(),
            invoked(STAY, json!({})),
            ResponseEnvelope::invocation(
                record_result(InvocationOutcome::Denied, Some("not granted")),
                vec![],
                vec![],
                vec![],
            ),
            opener(),
            invoked(STAY, json!({})),
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
        ]
        .into_iter()
        .map(plain_response)
        .chain([alice(), bob(), bob(), bob(), bob()])
        .collect(),
        vec![
            script_call("follow stay"),
            answer("could not follow"),
            fetch_asset_call(3),
            script_call("follow stay"),
            answer("following"),
            answer("later upload"),
            fetch_asset_call(1002),
            answer("after idle"),
            fetch_asset_call(1003),
            tool_call("later", "fetch_chat_asset", json!({"id":1005})),
            answer("after restart"),
            answer("another thread"),
            edit_call(Some(1004)),
            answer("gone"),
        ],
    )
    .await;
    let table = follow_nobody_yet(&mut room.runner);
    let uploads = Uploads::new(&[
        ("one.png", FIRST_ROOT_FILE),
        ("two.png", SECOND_ROOT_FILE),
        ("later.png", LATER),
    ]);
    room.serve(Arc::<Uploads>::clone(&uploads));
    let post = |user, ts, root, files: &[&str]| {
        let mut message = said(user, ts, root, "take a look");
        message.conversation.kind = ConversationKind::Thread;
        message.assets = files
            .iter()
            .map(|name| pending(name, "image/png", 9))
            .collect();
        message
    };
    let earlier = post("u1", ROOT, ROOT, &["unrelated.png"]);
    let follow = room.route.follow_key(&earlier.conversation);
    let key = ConversationKey::of(
        &room.route.agent,
        &room.route.transport,
        &earlier.conversation,
        None,
    );
    let participant = key.clone().slack_room_participant(earlier.state_owner());
    room.turn(earlier).await;
    assert!(table.invited(&follow).is_none());
    let live = room.runner.conversations.begin_in(
        &participant,
        Some(&key.slack_room(Some(ROOT))),
        &[],
        dekopon_broker_protocol::ContinuityPolicy::Paranoid,
        window(),
        crate::conversation::Seed::Journal,
        Instant::now(),
    );
    let imported = room.runner.assets.assets_for_access(
        &live.assets,
        vec![pending("import.png", "image/png", 9)],
        Instant::now(),
    );
    assert_eq!(imported.arrived, [1001]);
    room.turn(post(
        "u1",
        "1700000000.000002",
        ROOT,
        &["one.png", "two.png", "gone.png"],
    ))
    .await;
    assert_picture(&room.models, 3, 3, SECOND_ROOT_FILE);
    assert!(table.invited(&follow).is_some());
    assert_eq!(room.runner.assets.inventory(&live.assets).len(), 4);
    drop(live);
    room.turn(post("u1", "1700000000.000003", ROOT, &["later.png"]))
        .await;
    let prompt = room.models.prompt(5);
    assert_eq!(listed(&prompt), [1001, 1002, 1003, 1004, 1005]);
    assert!(joined(&prompt).contains("import.png"));
    assert!(!joined(&prompt).contains("unrelated.png"));
    assert!(!joined(&prompt).contains("could not follow"));
    assert!(prompt.contains(&(
        "tool".into(),
        dekopon_model::model::history::refetch_notice(1003)
    )));
    assert!(
        room.runner
            .conversations
            .remove(&participant, EvictionReason::Idle)
    );
    room.turn(post("u2", "1700000000.000004", ROOT, &[])).await;
    assert_picture(&room.models, 7, 1002, FIRST_ROOT_FILE);
    room.restart();
    Arc::get_mut(&mut room.runner).unwrap().follow = Some(Arc::clone(&table));
    room.serve(uploads);
    room.turn(post("u2", "1700000000.000005", ROOT, &[])).await;
    assert_eq!(
        listed(&room.models.prompt(8)),
        [1001, 1002, 1003, 1004, 1005]
    );
    assert_picture(&room.models, 9, 1003, SECOND_ROOT_FILE);
    assert_picture(&room.models, 10, 1005, LATER);
    let mut other = post("u2", "1700000000.000006", "1700000000.000006", &[]);
    other.slack_private_follow = true;
    room.turn(other).await;
    assert!(listed(&room.models.prompt(11)).is_empty());
    room.restart();
    Arc::get_mut(&mut room.runner).unwrap().follow = Some(table);
    room.serve(Arc::new(Deleted));
    room.turn(post("u2", "1700000000.000007", ROOT, &[])).await;
    let reason = dekopon_agent::attachment::ChatAssetRefusal::Unavailable;
    let refusal = tool_message(&room.models, 13);
    assert!(
        refusal.contains(&format!("chat-asset:1004: {reason}")),
        "{refusal}"
    );
    assert!(room.inputs().is_empty());
}

#[tokio::test(start_paused = true)]
async fn another_group_speaker_recalls_the_chat_from_before_a_room_timeout() {
    let root = "1700000000.000001";
    for (level, bob_root, restart) in [
        (MemoryLevel::Thread, root, false),
        (MemoryLevel::Thread, root, true),
        (MemoryLevel::Channel, "1700000000.000009", false),
        (MemoryLevel::Channel, "1700000000.000009", true),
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
            broker.clone(),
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
        if restart {
            drop(runner);
            runner = journaled_runner(broker, Arc::new(Arc::clone(&next)), journal.path());
        } else {
            Arc::get_mut(&mut runner).unwrap().models =
                Arc::new(ModelCache::new(Arc::new(Arc::clone(&next))));
        }
        run_session(
            runner,
            route,
            room_message("u2", "1700000000.000003", bob_root, "BOB-QUESTION"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let prompt = joined(&next.prompt(0));
        for kept in [
            "FIRST-QUESTION",
            "FIRST-ANSWER",
            "LONG-QUESTION",
            crate::session::WALL_CLOCK_REPLY,
            "BOB-QUESTION",
        ] {
            assert!(
                prompt.contains(kept),
                "{level:?}, restart {restart}, {kept}: {prompt}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn another_speaker_carries_on_a_private_thread_that_ran_out_of_time() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.upper"),
            mapped("alice", "cli-probe.upper"),
        ],
    )
    .await;
    let mut runner = journaled_runner(broker, Arc::new(ModelScript::forbidden()), journal.path());
    let mut route = room_route();
    route.path = "/slack/dev/channel".parse().unwrap();
    route.max_duration = Some(Duration::from_secs(30));
    let root = "1700000000.000001";
    let in_thread = |user: &str, id: &str, text: &str| {
        let mut inbound = room_message(user, id, root, text);
        inbound.conversation.kind = ConversationKind::Thread;
        inbound.slack_private_follow = true;
        inbound
    };
    let driver = Arc::new(RoomDriver::default());
    let (model, session) = begin_parked_turn(
        &mut runner,
        route.clone(),
        in_thread("u1", root, "LONG-QUESTION"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_wall_clock_turn(&model, session).await;
    let next = ModelScript::new([answer("carried on"), answer("and again")]);
    Arc::get_mut(&mut runner).unwrap().models =
        Arc::new(ModelCache::new(Arc::new(Arc::clone(&next))));
    for inbound in [
        in_thread("u2", "1700000000.000002", "continue"),
        in_thread("u1", "1700000000.000003", "one more"),
    ] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(driver.0.lock().last().unwrap().1, "and again");
    let told = joined(&next.prompt(0));
    assert!(told.contains("LONG-QUESTION"), "{told}");
    assert!(told.contains(TIMED_OUT), "{told}");
    let later = joined(&next.prompt(1));
    assert!(later.contains("carried on"), "{later}");
    assert!(!later.contains(TIMED_OUT), "{later}");
}

const TIMED_OUT: &str = "the previous turn stopped before answering: it reached its time limit";

#[tokio::test]
async fn a_private_thread_followed_by_a_turn_that_ran_out_of_time_keeps_its_finished_steps() {
    let stay = "dekopon-provider-follow.stay";
    let root = "1700000000.000001";
    for (speaker, restart) in [("u1", false), ("u2", false), ("u1", true)] {
        let directory = temporary();
        let journal = temporary();
        let person = if speaker == "u1" { "alice" } else { "bob" };
        let (broker, _) = stub_broker(
            directory.path(),
            vec![
                mapped("alice", "cli-probe.upper"),
                ResponseEnvelope::chat_capabilities(
                    vec![capability(stay)],
                    vec!["follow".to_owned()],
                    BTreeMap::new(),
                    Some("alice".parse().unwrap()),
                ),
                invoked(stay, json!({})),
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
                mapped(person, "cli-probe.upper"),
            ],
        )
        .await;
        let model = InterruptibleModel::at_request(
            [
                answer("EARLIER-ANSWER"),
                script_call("follow stay"),
                script_call("printf %s%s kum quat"),
                answer("carried on"),
            ],
            4,
        );
        let table = Arc::new(crate::follow::FollowTable::restored(
            None,
            Vec::new(),
            SystemTime::now(),
        ));
        let start = || {
            let mut runner =
                journaled_runner(broker.clone(), Arc::new(Arc::clone(&model)), journal.path());
            Arc::get_mut(&mut runner).unwrap().follow = Some(Arc::clone(&table));
            runner
        };
        let mut runner = start();
        let mut route = persistent_route(model_config(), window());
        route.follow = true;
        route.max_duration = Some(Duration::from_secs(5));
        let driver = Arc::new(RoomDriver::default());
        let ask = |runner: &Arc<SessionRunner>, user: &str, id: &str, text: &str, followed| {
            let mut inbound = room_message(user, id, root, text);
            inbound.conversation.kind = ConversationKind::Thread;
            inbound.slack_private_follow = followed;
            run_session(
                Arc::clone(runner),
                route.clone(),
                inbound,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };
        ask(&runner, "u1", root, "EARLIER-QUESTION", false).await;
        let cut = tokio::spawn(ask(
            &runner,
            "u1",
            "1700000000.000002",
            "LONG-QUESTION",
            false,
        ));
        model.wait_until_entered().await;
        tokio::time::pause();
        cut.await.unwrap();
        tokio::time::resume();
        if restart {
            drop(runner);
            runner = start();
        }
        ask(&runner, speaker, "1700000000.000003", "continue", true).await;

        assert_eq!(driver.0.lock().last().unwrap().1, "carried on");
        let prompt = model.prompt(4);
        let mut rest = prompt.iter();
        for (role, text) in [
            ("user", "LONG-QUESTION"),
            ("tool", ""),
            ("tool", "kumquat"),
            ("assistant", crate::session::WALL_CLOCK_REPLY),
            ("user", "continue"),
        ] {
            assert!(
                rest.any(|(seen, said)| seen == role && said.contains(text)),
                "{speaker}, restart {restart}, {text}: {prompt:?}"
            );
        }
        let prompt = joined(&prompt);
        assert!(!prompt.contains("EARLIER-"), "{prompt}");
        assert_eq!(prompt.contains(TIMED_OUT), !restart, "{prompt}");
    }
}

const SOURCE: &str = "gsource";
const SOURCE_B: &str = "gsourceb";

const STAY: &str = "dekopon-provider-follow.stay";
const FIRST_INVITATION: u64 = 0;

fn space_follower(principal: &str) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        vec![capability(STAY)],
        vec!["follow".to_owned()],
        BTreeMap::new(),
        Some(principal.parse().unwrap()),
    )
    .with_space(Some(vec![STAY.parse().unwrap()]))
}

fn quoting_post(user: &str, id: &str, root: &str, typed: &str) -> InboundMessage {
    let mut inbound = room_message(user, id, root, typed);
    inbound.conversation.kind = ConversationKind::Thread;
    inbound.text = format!("{typed}\n[quoted Slack forward]\nQUOTED-TEXT\n[/quoted Slack forward]");
    inbound.slack_room_text = Some(crate::transport::SlackRoomText::WithPreview {
        authored: typed.into(),
        uploads: 0,
    });
    inbound
}

fn follow_nobody_yet(runner: &mut Arc<SessionRunner>) -> Arc<crate::follow::FollowTable> {
    let table = crate::follow::FollowTable::restored(None, Vec::new(), SystemTime::now());
    let table = Arc::new(table);
    Arc::get_mut(runner).unwrap().follow = Some(Arc::clone(&table));
    table
}

fn said_in_order<'a>(
    prompt: &[(String, String)],
    expected: impl IntoIterator<Item = (&'a str, &'a str)>,
    case: &str,
) {
    let mut rest = prompt.iter();
    for (role, words) in expected {
        assert!(
            rest.any(|(seen, said)| seen == role && said.contains(words)),
            "{case}, {words}: {prompt:?}"
        );
    }
}

#[tokio::test]
async fn a_third_speaker_in_a_newly_followed_private_thread_reads_each_post_once_as_typed() {
    let root = "1700000000.000001";
    for (bob_posts, dan_untagged, job_ends, cut) in [
        (false, false, false, false),
        (true, false, false, false),
        (true, true, false, false),
        (false, false, true, false),
        (true, false, false, true),
    ] {
        let case = format!(
            "bob posts {bob_posts}, dan untagged {dan_untagged}, job ends {job_ends}, cut {cut}"
        );
        let directory = temporary();
        let journal = temporary();
        let hold = Arc::new(HeldRun::default());
        let asker =
            space_follower("alice").with_memories(vec![dekopon_broker_protocol::OpenMemory {
                name: "house".parse().unwrap(),
                about: "how the house runs".to_owned(),
                access: dekopon_broker_protocol::StorageAccess::ReadOnly,
            }]);
        let (broker, _) = scripted_broker(
            directory.path(),
            [
                asker,
                invoked(STAY, json!({})),
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            ]
            .into_iter()
            .chain(bob_posts.then(|| space_follower("bob")))
            .chain(dan_untagged.then(|| space_follower("dan")))
            .chain([space_follower("carol")])
            .map(plain_response)
            .collect(),
            &[],
            Some(Arc::clone(&hold)),
        )
        .await;
        let ending = (!cut).then(|| answer("SETTLED"));
        let model = InterruptibleModel::at_request(
            [
                script_call("follow stay"),
                script_call("printf %s%s kum quat"),
            ]
            .into_iter()
            .chain(ending)
            .chain(dan_untagged.then(|| answer("hello dan")))
            .chain([answer("hello carol")]),
            if cut { 3 } else { 0 },
        );
        let mut runner = journaled_runner(broker, Arc::new(Arc::clone(&model)), journal.path());
        let table = follow_nobody_yet(&mut runner);
        let mut route = persistent_route(model_config(), window());
        route.follow = true;
        if cut {
            route.max_duration = Some(Duration::from_secs(5));
        }
        let driver = Arc::new(RoomDriver::default());
        let run = |inbound| {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };
        let first = quoting_post("u1", root, root, "ALICE-WORDS");
        let notice = jobs_e2e::notice_for(&first, 8);
        let notice_text = notice.text.clone();
        let turn = tokio::spawn(run(first));
        tokio::time::timeout(Duration::from_secs(10), hold.reached.notified())
            .await
            .unwrap();
        if bob_posts {
            run(quoting_post("u2", "1700000000.000002", root, "BOB-WORDS")).await;
        }
        if dan_untagged {
            let mut line = quoting_post("u4", "1700000000.000004", root, "DAN-WORDS");
            line.message_id = MessageId::Follow("1700000000.000004".into(), FIRST_INVITATION);
            line.slack_private_follow = true;
            run(line).await;
        }
        if job_ends {
            run(notice).await;
        }
        hold.release.notify_one();
        if cut {
            model.wait_until_entered().await;
            tokio::time::pause();
        }
        turn.await.unwrap();
        if cut {
            tokio::time::resume();
        }
        let mut third = room_message("u3", "1700000000.000005", root, "CAROL-WORDS");
        third.conversation.kind = ConversationKind::Thread;
        third.slack_private_follow = true;
        let follow = table.ticket(&route.follow_key(&third.conversation), SystemTime::now());
        assert_eq!(follow.invitation(), Some(FIRST_INVITATION), "{case}");
        run(third).await;
        let last = 3 + usize::from(dan_untagged);
        assert_eq!(model.requests(), last + 1, "{case}");
        assert_eq!(driver.0.lock().last().unwrap().1, "hello carol", "{case}");

        let asked = joined(&model.prompt(0));
        assert!(asked.contains("[gateway: participant joined"), "{asked}");
        assert!(asked.contains("QUOTED-TEXT"), "{asked}");
        let during = joined(&model.prompt(1));
        assert_eq!(during.contains("BOB-WORDS"), bob_posts, "{during}");
        assert_eq!(during.contains(&notice_text), job_ends, "{during}");

        let prompt = model.prompt(last);
        let text = joined(&prompt);
        assert!(!text.contains("QUOTED-TEXT"), "{case}: {prompt:?}");
        assert!(!text.contains("participant joined"), "{case}: {prompt:?}");
        for (words, times) in [
            ("ALICE-WORDS", 1),
            ("BOB-WORDS", usize::from(bob_posts)),
            ("DAN-WORDS", usize::from(dan_untagged)),
            (notice_text.as_str(), usize::from(job_ends)),
            ("CAROL-WORDS", 1),
        ] {
            assert_eq!(text.matches(words).count(), times, "{case}: {prompt:?}");
        }
        let reply = if cut {
            crate::session::WALL_CLOCK_REPLY
        } else {
            "SETTLED"
        };
        let expected = [
            (
                "user",
                "[gateway: authenticated participant: alice]\nALICE-WORDS",
            ),
            ("user", "- house (read-only): how the house runs"),
            ("tool", ""),
        ]
        .into_iter()
        .chain(bob_posts.then_some((
            "user",
            "[gateway: authenticated participant: bob]\nBOB-WORDS",
        )))
        .chain(job_ends.then_some(("user", notice_text.as_str())))
        .chain([("tool", "kumquat"), ("assistant", reply)])
        .chain(dan_untagged.then_some((
            "user",
            "[gateway: authenticated participant: dan]\nDAN-WORDS",
        )))
        .chain([("user", "CAROL-WORDS")]);
        said_in_order(&prompt, expected, &case);
    }
}

fn in_group(mut inbound: InboundMessage, channel: &str) -> InboundMessage {
    inbound.conversation.id = channel.into();
    inbound.reply = ReplyTarget::Slack {
        channel: channel.to_ascii_uppercase(),
        thread_ts: inbound.conversation.thread.clone(),
    };
    inbound
}

fn slack_ts(at: SystemTime) -> String {
    let since = at.duration_since(std::time::UNIX_EPOCH).unwrap();
    format!("{}.{:06}", since.as_secs(), since.subsec_micros())
}

// Waits past the millisecond the last record was written in, so the marker sorts after it.
async fn marker_now() -> (String, u64) {
    tokio::time::sleep(Duration::from_millis(3)).await;
    let at = SystemTime::now();
    tokio::time::sleep(Duration::from_millis(3)).await;
    let micros = at
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros();
    (slack_ts(at), u64::try_from(micros).unwrap())
}

struct Moved {
    marker: crate::transport::MoveMarker,
    source: Option<(&'static str, Vec<&'static str>, Vec<&'static str>)>,
}

fn moved(
    at: &str,
    history: crate::transport::MoveHistory,
    source: Option<(&'static str, Vec<&'static str>, Vec<&'static str>)>,
) -> Moved {
    Moved {
        marker: crate::transport::MoveMarker {
            at: at.to_owned(),
            actor: "U1".to_owned(),
            history,
            existing: vec!["U1".to_owned(), "U2".to_owned(), "UBOT".to_owned()],
            new: vec!["U4".to_owned()],
        },
        source,
    }
}

struct LineageDriver {
    replies: RoomDriver,
    moves: Vec<Moved>,
    pause_scan: Option<tokio::sync::Barrier>,
    scans: Mutex<Vec<Option<String>>>,
    resolved: Mutex<Vec<String>>,
    unanswered: std::sync::atomic::AtomicUsize,
    refusal: Mutex<dekopon_core::RemoteText>,
}

impl LineageDriver {
    fn new(moves: Vec<Moved>) -> Arc<Self> {
        Arc::new(Self {
            replies: RoomDriver::default(),
            moves,
            pause_scan: None,
            scans: Mutex::new(Vec::new()),
            resolved: Mutex::new(Vec::new()),
            unanswered: std::sync::atomic::AtomicUsize::new(0),
            refusal: Mutex::new("internal_error".into()),
        })
    }
}

#[async_trait]
impl ChatDriver for LineageDriver {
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
impl crate::transport::ChatHistory for LineageDriver {
    async fn group_moves(
        &self,
        conversation: &Conversation,
        _after: SystemTime,
        through: Option<&str>,
        before: &str,
    ) -> Result<crate::transport::MoveScan, TransportError> {
        assert_eq!(conversation.thread, None, "markers are read channel-wide");
        self.scans.lock().push(through.map(str::to_owned));
        if let Some(pause) = &self.pause_scan {
            pause.wait().await;
        }
        Ok(crate::transport::MoveScan {
            markers: self
                .moves
                .iter()
                .map(|moved| moved.marker.clone())
                .filter(|marker| {
                    through.is_none_or(|through| marker.at.as_str() > through)
                        && marker.at.as_str() < before
                })
                .collect(),
            capped: false,
        })
    }

    async fn moved_from(
        &self,
        _conversation: &Conversation,
        marker: &crate::transport::MoveMarker,
        _after: SystemTime,
        _deadline: tokio::time::Instant,
    ) -> Result<crate::transport::MoveLookup, TransportError> {
        self.resolved.lock().push(marker.at.clone());
        if self
            .unanswered
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(TransportError::Service {
                code: self.refusal.lock().clone(),
            });
        }
        let found = self
            .moves
            .iter()
            .find(|moved| moved.marker.at == marker.at)
            .and_then(|moved| moved.source.as_ref());
        Ok(found.map_or_else(
            || crate::transport::MoveLookup::Unconfirmed("no-source".to_owned()),
            |(source, messages, roots)| {
                crate::transport::MoveLookup::Moved(crate::transport::MovedFrom {
                    source: (*source).to_owned(),
                    messages: messages.iter().map(|id| (*id).to_owned()).collect(),
                    roots: roots.iter().map(|id| (*id).to_owned()).collect(),
                    capped: false,
                })
            },
        ))
    }
}

struct Lineage {
    runner: Arc<SessionRunner>,
    models: Arc<ModelScript>,
    requests: tokio::sync::mpsc::UnboundedReceiver<RequestEnvelope>,
    route: crate::routes::BoundRoute,
    journal: tempfile::TempDir,
    _broker: tempfile::TempDir,
    turns: usize,
}

impl Lineage {
    async fn new(level: MemoryLevel, responses: Vec<ResponseEnvelope>) -> Self {
        let directory = temporary();
        let journal = temporary();
        let answers = responses
            .iter()
            .filter(|response| {
                matches!(
                    response.response,
                    dekopon_broker_protocol::BrokerResponse::Capabilities { .. }
                )
            })
            .count();
        let (broker, requests) = stub_broker(directory.path(), responses).await;
        let models = ModelScript::new((0..answers).map(|_| answer("ok")));
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        Self {
            runner,
            models,
            requests,
            route: level_route(level),
            journal,
            _broker: directory,
            turns: 0,
        }
    }

    async fn turn(&mut self, driver: Arc<dyn ChatDriver>, inbound: InboundMessage) -> String {
        run_session(
            Arc::clone(&self.runner),
            self.route.clone(),
            inbound,
            driver,
        )
        .await;
        self.turns += 1;
        joined(&self.models.prompt(self.turns - 1))
    }

    async fn post(&mut self, channel: &str, id: &str, root: &str, text: &str) {
        let driver = Arc::new(RoomDriver::default());
        self.turn(
            driver,
            in_group(room_message("u1", id, root, text), channel),
        )
        .await;
    }

    fn ids(&self, channel: &str, root: Option<&str>) -> Vec<String> {
        let probe = in_group(
            room_message("u1", "1700000000.000001", "1700000000.000001", ""),
            channel,
        );
        let path = self
            .journal
            .path()
            .join(room_stem(&self.route, &probe, root))
            .with_extension("jsonl");
        if !path.exists() {
            return Vec::new();
        }
        let records = journal_records(&path);
        let numbered = records
            .iter()
            .map(|(header, _)| header["id"].as_u64().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            numbered,
            (1..=records.len() as u64).collect::<Vec<_>>(),
            "record ids stay contiguous"
        );
        records
            .iter()
            .map(|(header, _)| {
                header["roomMessage"]["messageId"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect()
    }

    fn completions(&self, channel: &str) -> Vec<u64> {
        let probe = in_group(
            room_message("u1", "1700000000.000001", "1700000000.000001", ""),
            channel,
        );
        let path = self
            .journal
            .path()
            .join(room_stem(&self.route, &probe, None))
            .with_extension("jsonl");
        journal_records(&path)
            .iter()
            .map(|(header, _)| header["atMs"].as_u64().unwrap())
            .collect()
    }

    fn carries(&mut self) -> Vec<(String, u64, Vec<String>)> {
        let mut carries = Vec::new();
        while let Ok(observed) = self.requests.try_recv() {
            if let BrokerRequest::CarryWorkspace {
                from,
                moved_at_micros,
                threads,
                attestation,
                ..
            } = observed.request
            {
                let scope = attestation.scope.unwrap();
                assert_eq!(scope.conversation.id, "groom");
                carries.push((from, moved_at_micros, threads));
            }
        }
        carries
    }
}

fn texts_in(prompt: &str, texts: &[&str]) -> Vec<bool> {
    texts.iter().map(|text| prompt.contains(text)).collect()
}

const S1: &str = "1700000000.000010";
const S2: &str = "1700000000.000011";
const S3: &str = "1700000000.000020";
const S4: &str = "1700000000.000021";
const S5: &str = "1700000000.000030";

async fn seed_source(room: &mut Lineage) -> (String, u64) {
    room.post(SOURCE, S1, S1, "S1-TEXT").await;
    room.post(SOURCE, S2, S1, "S2-TEXT").await;
    room.post(SOURCE, S3, S3, "S3-TEXT").await;
    room.post(SOURCE, S4, S3, "S4-DELETED").await;
    let marker = marker_now().await;
    room.post(SOURCE, S5, S5, "S5-AFTER").await;
    marker
}

fn all_history(at: &str) -> Moved {
    moved(
        at,
        crate::transport::MoveHistory::All,
        Some((SOURCE, vec![S1, S2, S3, S5], vec![S1, S3, S5])),
    )
}

#[tokio::test]
async fn the_move_scan_overlaps_capabilities_but_a_refused_turn_carries_nothing() {
    let (directory, journal) = (temporary(), temporary());
    let (broker, reached, release) = parked_broker(
        directory.path(),
        vec![],
        ResponseEnvelope::chat_capabilities(
            vec![],
            vec![],
            BTreeMap::new(),
            Some("alice".parse().unwrap()),
        ),
    )
    .await;
    let models = ModelScript::new([]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let mut driver = LineageDriver::new(vec![all_history(S1)]);
    Arc::get_mut(&mut driver).unwrap().pause_scan = Some(tokio::sync::Barrier::new(2));
    let inbound = room_message("u1", S2, S2, "hello");
    let stem = room_stem(&room_route(), &inbound, None);
    let turn = run_session(
        Arc::clone(&runner),
        room_route(),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    );
    tokio::join!(turn, async {
        tokio::time::timeout(Duration::from_secs(3), async {
            reached.notified().await;
            driver.pause_scan.as_ref().unwrap().wait().await;
        })
        .await
        .expect("both requests arrive before either answers");
        release.notify_one();
    });
    assert!(driver.resolved.lock().is_empty());
    assert_eq!(
        runner
            .journal
            .as_ref()
            .unwrap()
            .moved_through(&stem)
            .unwrap(),
        None
    );
    assert_eq!(models.requests(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_confirmed_move_copies_each_moved_thread_into_its_own_destination_stem() {
    let mut responses = (0..6)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    responses.insert(6, ResponseEnvelope::carried());
    responses.push(mapped("alice", "cli-probe.upper"));
    let mut room = Lineage::new(MemoryLevel::Thread, responses).await;
    let (at, at_us) = seed_source(&mut room).await;
    let driver = LineageDriver::new(vec![all_history(&at)]);
    let fresh = slack_ts(SystemTime::now() + Duration::from_secs(60));
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(room_message("u1", &fresh, &fresh, "a new thread"), "groom"),
    )
    .await;

    assert_eq!(room.ids("groom", Some(S1)), [S1, S2]);
    assert_eq!(room.ids("groom", Some(S3)), [S3]);
    assert_eq!(room.ids("groom", Some(S5)), Vec::<String>::new());
    assert_eq!(room.ids("groom", Some(&fresh)), [fresh.as_str()]);
    assert_eq!(
        room.ids(SOURCE, Some(S1)),
        [S1, S2],
        "the source keeps its records"
    );
    assert_eq!(room.ids(SOURCE, Some(S5)), [S5]);
    assert_eq!(
        room.carries(),
        [(
            SOURCE.to_owned(),
            at_us,
            vec![S1.to_owned(), S3.to_owned(), S5.to_owned()]
        )]
    );

    let later = slack_ts(SystemTime::now() + Duration::from_secs(61));
    let prompt = room
        .turn(
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            in_group(
                room_message("u1", &later, S1, "back in the moved thread"),
                "groom",
            ),
        )
        .await;
    assert_eq!(
        texts_in(
            &prompt,
            &["S1-TEXT", "S2-TEXT", "S3-TEXT", "S4-DELETED", "S5-AFTER"]
        ),
        [true, true, false, false, false],
        "{prompt}"
    );
    assert_eq!(room.ids("groom", Some(S1)), [S1, S2, later.as_str()]);
    assert!(room.carries().is_empty(), "a second turn carries nothing");
    assert_eq!(*driver.resolved.lock(), [at]);
    assert_eq!(*driver.scans.lock(), [None, Some(fresh)]);
    let posted = driver.replies.0.lock();
    assert!(posted.iter().all(|(_, text)| text == "ok"), "{posted:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_confirmed_move_merges_the_source_room_into_the_destination_stream_once_per_ts() {
    let mut responses = (0..8)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    responses.push(ResponseEnvelope::carried());
    let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
    room.post("groom", S2, S1, "DEST-HELD-S2").await;
    room.post(
        "groom",
        "1700000000.000015",
        "1700000000.000015",
        "DEST-OWN",
    )
    .await;
    let (at, at_us) = seed_source(&mut room).await;
    let driver = LineageDriver::new(vec![all_history(&at)]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    let prompt = room
        .turn(
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            in_group(room_message("u1", &next, &next, "after the move"), "groom"),
        )
        .await;

    assert_eq!(
        room.ids("groom", None),
        [S1, S2, "1700000000.000015", S3, next.as_str()]
    );
    assert_eq!(
        texts_in(
            &prompt,
            &[
                "S1-TEXT",
                "DEST-HELD-S2",
                "DEST-OWN",
                "S3-TEXT",
                "S2-TEXT",
                "S4-DELETED",
                "S5-AFTER"
            ]
        ),
        [true, true, true, true, false, false, false],
        "{prompt}"
    );
    assert_eq!(room.carries(), [(SOURCE.to_owned(), at_us, Vec::new())]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unconfirmed_move_copies_nothing_posts_nothing_and_keeps_the_destination() {
    let (capture, _guard) = crate::tests::capture_spans();
    let responses = (0..5)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
    room.post(
        "groom",
        "1700000000.000015",
        "1700000000.000015",
        "DEST-OWN",
    )
    .await;
    room.post(SOURCE, S1, S1, "S1-TEXT").await;
    room.post(SOURCE, S2, S1, "S2-TEXT").await;
    room.post(SOURCE, S3, S3, "S3-TEXT").await;
    let (at, _) = marker_now().await;
    let driver = LineageDriver::new(vec![moved(&at, crate::transport::MoveHistory::All, None)]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    let prompt = room
        .turn(
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            in_group(room_message("u1", &next, &next, "after the move"), "groom"),
        )
        .await;

    assert_eq!(
        room.ids("groom", None),
        ["1700000000.000015", next.as_str()]
    );
    assert!(!prompt.contains("S1-TEXT"), "{prompt}");
    assert!(room.carries().is_empty());
    assert_eq!(
        driver
            .replies
            .0
            .lock()
            .iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        ["ok"]
    );
    let events = capture.events_where("dekopon_gatewayd", &[("message", "gateway.room.lineage")]);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("lineage.outcome"), Some("unconfirmed"));
    assert_eq!(events[0].field("lineage.reason"), Some("no-source"));
    assert_eq!(events[0].field("moved.ts"), Some(at.as_str()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partial_move_copies_only_the_records_the_destination_shows_and_no_pool() {
    let responses = (0..6)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
    let (at, _) = seed_source(&mut room).await;
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::Partial,
        Some((SOURCE, vec![S3], vec![S3])),
    )]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(room_message("u1", &next, &next, "after the move"), "groom"),
    )
    .await;

    assert_eq!(room.ids("groom", None), [S3, next.as_str()]);
    assert!(room.carries().is_empty(), "a partial move leaves the pool");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partial_move_leaves_a_record_that_holds_a_post_the_destination_hides() {
    let mut room = Lineage::new(
        MemoryLevel::Channel,
        vec![mapped("alice", "cli-probe.upper")],
    )
    .await;
    let source = in_group(room_message("u1", S1, S1, ""), SOURCE);
    let stem = room_stem(&room.route, &source, None);
    for (id, others, text) in [
        (S2, vec![S1], "HIDDEN-BEFORE"),
        (S3, vec![S4, S1], "HIDDEN-AMONG"),
        (S5, vec![S4], "ALL-SHOWN"),
    ] {
        append_captured_at(
            room.runner.journal.as_ref().unwrap(),
            &stem,
            &[],
            &captured(text, Some("noted")),
            SystemTime::now() - Duration::from_secs(60),
            Some(
                serde_json::from_value(json!({
                    "author": source.subject.name(), "messageId": id, "nativeRoot": id,
                    "others": others
                }))
                .unwrap(),
            ),
        );
    }
    let (at, _) = marker_now().await;
    let shown = vec![S2, S3, S4, S5];
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::Partial,
        Some((SOURCE, shown.clone(), shown)),
    )]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    let prompt = room
        .turn(
            driver as Arc<dyn ChatDriver>,
            in_group(room_message("u4", &next, &next, "after the move"), "groom"),
        )
        .await;

    assert_eq!(
        texts_in(&prompt, &["HIDDEN-BEFORE", "HIDDEN-AMONG", "ALL-SHOWN"]),
        [false, false, true]
    );
    assert_eq!(room.ids("groom", None), [S5, next.as_str()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_moves_before_one_turn_are_each_carried_once_oldest_first() {
    let mut responses = (0..3)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    responses.extend([ResponseEnvelope::carried(), ResponseEnvelope::carried()]);
    responses.push(mapped("alice", "cli-probe.upper"));
    let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
    room.post(SOURCE, S1, S1, "FROM-A").await;
    room.post(SOURCE_B, S3, S3, "FROM-B").await;
    let (first, first_us) = marker_now().await;
    let (second, second_us) = marker_now().await;
    let driver = LineageDriver::new(vec![
        moved(
            &second,
            crate::transport::MoveHistory::All,
            Some((SOURCE_B, vec![S3], vec![S3])),
        ),
        moved(
            &first,
            crate::transport::MoveHistory::All,
            Some((SOURCE, vec![S1], vec![S1])),
        ),
    ]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(
            room_message("u1", &next, &next, "after both moves"),
            "groom",
        ),
    )
    .await;
    let later = slack_ts(SystemTime::now() + Duration::from_secs(61));
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(room_message("u1", &later, &later, "and again"), "groom"),
    )
    .await;

    assert_eq!(
        room.ids("groom", None),
        [S1, S3, next.as_str(), later.as_str()]
    );
    assert_eq!(*driver.resolved.lock(), [first, second]);
    assert_eq!(
        room.carries(),
        [
            (SOURCE.to_owned(), first_us, Vec::new()),
            (SOURCE_B.to_owned(), second_us, Vec::new())
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_carry_stopped_at_the_quota_still_answers_the_turn() {
    let (capture, _guard) = crate::tests::capture_spans();
    let limit = "workspace carry stopped at storage.fs perPool.maxBytes: 3145728 against 3145728, needed 2097152 more";
    let mut responses = (0..2)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    responses.push(ResponseEnvelope::error(
        dekopon_broker_protocol::ERROR_STORAGE_QUOTA,
        limit,
    ));
    let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
    room.post(SOURCE, S1, S1, "S1-TEXT").await;
    let (at, _) = marker_now().await;
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::All,
        Some((SOURCE, vec![S1], vec![S1])),
    )]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    let prompt = room
        .turn(
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            in_group(room_message("u1", &next, &next, "after the move"), "groom"),
        )
        .await;

    assert!(prompt.contains("S1-TEXT"), "{prompt}");
    assert_eq!(room.ids("groom", None), [S1, next.as_str()]);
    assert_eq!(driver.replies.0.lock().last().unwrap().1, "ok");
    let events = capture.events_where("dekopon_gatewayd", &[("message", "gateway.room.lineage")]);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("lineage.pool"), Some("quota"));
    assert_eq!(events[0].field("lineage.records.copied"), Some("1"));
    let stopped = capture.events_where(
        "dekopon_gatewayd",
        &[("message", "gateway.room.lineage.pool.stopped")],
    );
    assert_eq!(stopped.len(), 1);
    assert!(format!("{:?}", stopped[0]).contains("perPool.maxBytes"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_ending_in_the_markers_millisecond_stays_and_the_pool_cutoff_keeps_microseconds() {
    let mut responses = (0..2)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    responses.push(ResponseEnvelope::carried());
    let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
    room.post(SOURCE, S1, S1, "S1-TEXT").await;
    let [completed] = room.completions(SOURCE)[..] else {
        panic!("one source record");
    };
    let at = format!("{}.{:06}", completed / 1000, completed % 1000 * 1000 + 999);
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::All,
        Some((SOURCE, vec![S1], vec![S1])),
    )]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(room_message("u1", &next, &next, "after the move"), "groom"),
    )
    .await;

    assert_eq!(room.ids("groom", None), [next.as_str()]);
    assert_eq!(
        room.carries(),
        [(SOURCE.to_owned(), completed * 1000 + 999, Vec::new())]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_level_move_asks_for_every_moved_roots_pool() {
    let mut responses = vec![mapped("alice", "cli-probe.upper")];
    responses.push(ResponseEnvelope::carried());
    let mut room = Lineage::new(MemoryLevel::Thread, responses).await;
    let roots = (0..300)
        .map(|second| &*format!("1600000{second:03}.000001").leak())
        .collect::<Vec<&'static str>>();
    let (at, at_us) = marker_now().await;
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::All,
        Some((SOURCE, roots.clone(), roots.clone())),
    )]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(room_message("u1", &next, &next, "after the move"), "groom"),
    )
    .await;

    assert_eq!(
        room.carries(),
        [(
            SOURCE.to_owned(),
            at_us,
            roots.iter().map(|root| (*root).to_owned()).collect()
        )]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_carry_answer_that_cannot_pass_is_final_and_names_its_cause() {
    let (capture, _guard) = crate::tests::capture_spans();
    let answers = [
        (
            dekopon_broker_protocol::ERROR_UNAUTHENTICATED,
            "the attestation does not admit this workspace carry: not a group DM",
        ),
        (
            dekopon_broker_protocol::ERROR_STORAGE_CORRUPT,
            "workspace carry failed: InvalidPath",
        ),
        (
            dekopon_broker_protocol::ERROR_BROKER_UNAVAILABLE,
            "broker could not durably complete the request",
        ),
    ];
    for (index, (code, message)) in answers.into_iter().enumerate() {
        let mut responses = (0..2)
            .map(|_| mapped("alice", "cli-probe.upper"))
            .collect::<Vec<_>>();
        responses.push(ResponseEnvelope::error(code, message));
        let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
        room.post(SOURCE, S1, S1, "S1-TEXT").await;
        let (at, _) = marker_now().await;
        let driver = LineageDriver::new(vec![moved(
            &at,
            crate::transport::MoveHistory::All,
            Some((SOURCE, vec![S1], vec![S1])),
        )]);
        let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
        room.turn(
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            in_group(room_message("u1", &next, &next, "after the move"), "groom"),
        )
        .await;

        assert_eq!(room.ids("groom", None), [S1, next.as_str()], "{code}");
        let events =
            capture.events_where("dekopon_gatewayd", &[("message", "gateway.room.lineage")]);
        assert_eq!(events.len(), index + 1, "{code}");
        assert_eq!(
            events[index].field("lineage.pool"),
            Some("failed"),
            "{code}"
        );
        let failed = capture.events_where(
            "dekopon_gatewayd",
            &[("message", "gateway.room.lineage.pool.failed")],
        );
        assert_eq!(failed.len(), index + 1, "{code}");
        assert_eq!(failed[index].field("error.type"), Some(code));
        assert_eq!(
            failed[index].field("lineage.retry"),
            Some("false"),
            "{code}"
        );
        assert!(format!("{:?}", failed[index]).contains(message), "{code}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_source_journal_settles_and_the_workspace_still_moves() {
    let (capture, _guard) = crate::tests::capture_spans();
    let mut responses = (0..2)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    responses.push(ResponseEnvelope::carried());
    responses.push(mapped("alice", "cli-probe.upper"));
    let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
    room.post(SOURCE, S1, S1, "S1-TEXT").await;
    let probe = in_group(room_message("u1", S1, S1, ""), SOURCE);
    std::fs::write(
        room.journal
            .path()
            .join(room_stem(&room.route, &probe, None))
            .with_extension("jsonl"),
        b"{\"x\":1}\n",
    )
    .unwrap();
    let (at, at_us) = marker_now().await;
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::All,
        Some((SOURCE, vec![S1], vec![S1])),
    )]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    let later = slack_ts(SystemTime::now() + Duration::from_secs(61));
    for id in [&next, &later] {
        room.turn(
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            in_group(room_message("u1", id, id, "after the move"), "groom"),
        )
        .await;
    }

    assert_eq!(room.ids("groom", None), [next.as_str(), later.as_str()]);
    assert_eq!(*driver.resolved.lock(), [at]);
    assert_eq!(room.carries(), [(SOURCE.to_owned(), at_us, Vec::new())]);
    let dropped = capture.events_where(
        "dekopon_gatewayd",
        &[("message", "gateway.room.lineage.records.dropped")],
    );
    assert_eq!(dropped.len(), 1);
    assert_eq!(dropped[0].field("error.type"), Some("corrupt"));
    let events = capture.events_where("dekopon_gatewayd", &[("message", "gateway.room.lineage")]);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("lineage.outcome"), Some("carried"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_copied_before_a_later_one_fails_still_queues_its_summaries() {
    let (capture, _guard) = crate::tests::capture_spans();
    let responses = (0..3)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    let mut room = Lineage::new(MemoryLevel::Thread, responses).await;
    let counts = Arc::new(crate::memory::engine::Counts::default());
    let (sender, _dispatcher) = crate::memory::engine::channel(
        Arc::clone(room.runner.journal.as_ref().unwrap()),
        Arc::clone(&room.runner.assets),
        Arc::clone(&counts),
        16.try_into().unwrap(),
        1.try_into().unwrap(),
    );
    Arc::get_mut(&mut room.runner).unwrap().summaries = Some(sender);
    room.route.memory_knobs.as_mut().unwrap().summaries =
        Some(crate::config::memory::ResolvedSummaries {
            model: crate::config::memory::SummaryModel::Named("summary".to_owned()),
            parts: vec![std::num::NonZeroU32::new(64).unwrap()],
            max_input_bytes: std::num::NonZeroU32::new(2 * 1024 * 1024).unwrap(),
            attachments: Default::default(),
        });
    room.post(SOURCE, S1, S1, "S1-TEXT").await;
    room.post(SOURCE, S3, S3, "S3-TEXT").await;
    room.route.memory_knobs.as_mut().unwrap().summaries = None;
    let probe = in_group(room_message("u1", S1, S1, ""), "groom");
    std::fs::create_dir(
        room.journal
            .path()
            .join(room_stem(&room.route, &probe, Some(S3)))
            .with_extension("tmp"),
    )
    .unwrap();
    let posted = counts.enqueued.load(std::sync::atomic::Ordering::Relaxed);
    let (at, _) = marker_now().await;
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::All,
        Some((SOURCE, vec![S1, S3], vec![S1, S3])),
    )]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(room_message("u1", &next, &next, "after the move"), "groom"),
    )
    .await;

    assert_eq!(posted, 2);
    assert_eq!(room.ids("groom", Some(S1)), [S1]);
    assert_eq!(room.ids("groom", Some(S3)), Vec::<String>::new());
    assert_eq!(
        counts.enqueued.load(std::sync::atomic::Ordering::Relaxed) - posted,
        1,
        "the copied thread's pending summary is queued under its new stem"
    );
    assert!(room.carries().is_empty());
    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[("message", "gateway.room.lineage.failed")],
    );
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("error.type"), Some("io"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_carry_that_may_pass_leaves_the_move_for_the_next_turn() {
    let (capture, _guard) = crate::tests::capture_spans();
    let mut responses = (0..2)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    responses.push(ResponseEnvelope::error(
        dekopon_broker_protocol::ERROR_STORAGE_IO,
        "workspace carry failed: Io",
    ));
    responses.push(mapped("alice", "cli-probe.upper"));
    responses.push(ResponseEnvelope::carried());
    let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
    room.post(SOURCE, S1, S1, "S1-TEXT").await;
    let (at, at_us) = marker_now().await;
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::All,
        Some((SOURCE, vec![S1], vec![S1])),
    )]);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    let later = slack_ts(SystemTime::now() + Duration::from_secs(61));
    for id in [&next, &later] {
        room.turn(
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
            in_group(room_message("u1", id, id, "after the move"), "groom"),
        )
        .await;
    }

    assert_eq!(room.ids("groom", None), [S1, next.as_str(), later.as_str()]);
    assert_eq!(*driver.resolved.lock(), [at.clone(), at]);
    assert_eq!(
        room.carries(),
        [
            (SOURCE.to_owned(), at_us, Vec::new()),
            (SOURCE.to_owned(), at_us, Vec::new())
        ]
    );
    let events = capture.events_where("dekopon_gatewayd", &[("message", "gateway.room.lineage")]);
    let outcomes = events
        .iter()
        .map(|event| {
            (
                event.field("lineage.outcome"),
                event.field("lineage.records.copied"),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        outcomes,
        [(Some("retry"), Some("1")), (Some("carried"), Some("0"))]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_answer_that_may_pass_leaves_the_move_for_the_next_turn() {
    let (capture, _guard) = crate::tests::capture_spans();
    let mut responses = (0..3)
        .map(|_| mapped("alice", "cli-probe.upper"))
        .collect::<Vec<_>>();
    responses.push(ResponseEnvelope::carried());
    let mut room = Lineage::new(MemoryLevel::Channel, responses).await;
    room.post(SOURCE, S1, S1, "S1-TEXT").await;
    let (at, _) = marker_now().await;
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::All,
        Some((SOURCE, vec![S1], vec![S1])),
    )]);
    driver.unanswered.store(1, Ordering::SeqCst);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    let later = slack_ts(SystemTime::now() + Duration::from_secs(61));
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(room_message("u1", &next, &next, "after the move"), "groom"),
    )
    .await;
    assert_eq!(room.ids("groom", None), [next.as_str()]);
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(room_message("u1", &later, &later, "again"), "groom"),
    )
    .await;

    assert_eq!(room.ids("groom", None), [S1, next.as_str(), later.as_str()]);
    assert_eq!(*driver.resolved.lock(), [at.clone(), at]);
    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[("message", "gateway.room.lineage.failed")],
    );
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("error.type"), Some("internal_error"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_error_slack_does_not_document_stays_out_of_the_lineage_warning() {
    let (capture, _guard) = crate::tests::capture_spans();
    let mut room = Lineage::new(
        MemoryLevel::Channel,
        (0..2).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    room.post(SOURCE, S1, S1, "S1-TEXT").await;
    let (at, _) = marker_now().await;
    let driver = LineageDriver::new(vec![moved(
        &at,
        crate::transport::MoveHistory::All,
        Some((SOURCE, vec![S1], vec![S1])),
    )]);
    *driver.refusal.lock() = dekopon_core::RemoteText::from("lunch".to_owned());
    driver.unanswered.store(1, Ordering::SeqCst);
    let next = slack_ts(SystemTime::now() + Duration::from_secs(60));
    room.turn(
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        in_group(room_message("u1", &next, &next, "after the move"), "groom"),
    )
    .await;

    let failed = capture.events_where(
        "dekopon_gatewayd",
        &[("message", "gateway.room.lineage.failed")],
    );
    assert_eq!(failed.len(), 1);
    assert_eq!(
        failed[0].field("error.type"),
        Some("[5 bytes of remote text]")
    );
    let log = capture.text();
    assert!(!log.contains("lunch"), "{log}");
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
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        inputs,
    )
}

fn editor(principal: &str, distinct: &str) -> Reply {
    plain_response(ResponseEnvelope::chat_capabilities(
        vec![capability("gpt-image.edit"), capability(distinct)],
        vec!["gpt-image".to_owned()],
        BTreeMap::new(),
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
    plain_response(invoked("gpt-image.edit", input))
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

pub(super) fn said(user: &str, id: &str, root: &str, text: &str) -> InboundMessage {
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

struct Deleted;

impl AssetFetcher for Deleted {
    fn fetch(&self, _: &AssetSourceRef, _: u64) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        Box::pin(async {
            Err(TransportError::Service {
                code: dekopon_core::RemoteText::numbered("", 404),
            })
        })
    }
}

struct SharedRoom {
    directory: tempfile::TempDir,
    journal: tempfile::TempDir,
    broker: ResolvedBroker,
    inputs: mpsc::UnboundedReceiver<(u64, Vec<u8>)>,
    models: Arc<ModelScript>,
    runner: Arc<SessionRunner>,
    route: crate::routes::BoundRoute,
    driver: Arc<RoomDriver>,
}

impl SharedRoom {
    fn open(
        broker: &ResolvedBroker,
        models: &Arc<ModelScript>,
        journal: &Path,
        directory: &Path,
    ) -> Arc<SessionRunner> {
        let mut runner = journaled_runner(broker.clone(), Arc::new(Arc::clone(models)), journal);
        let store = AssetStore::new(1024, Duration::from_secs(3600))
            .with_storage(&directory.join("assets"))
            .unwrap();
        store
            .attach_journal(runner.journal.as_ref().unwrap())
            .unwrap();
        Arc::get_mut(&mut runner).unwrap().assets = Arc::new(store);
        runner
    }

    fn restart(&mut self) {
        self.runner = Self::open(
            &self.broker,
            &self.models,
            self.journal.path(),
            self.directory.path(),
        );
    }

    fn serve(&mut self, files: Arc<dyn AssetFetcher>) {
        Arc::get_mut(&mut self.runner)
            .unwrap()
            .asset_fetchers
            .insert(self.route.transport.clone(), files);
    }

    async fn new(
        route: crate::routes::BoundRoute,
        replies: Vec<Reply>,
        turns: Vec<AssistantTurn>,
    ) -> Self {
        let directory = temporary();
        let journal = temporary();
        let (broker, inputs) = input_broker(directory.path(), replies).await;
        let models = ModelScript::new(turns);
        let runner = Self::open(&broker, &models, journal.path(), directory.path());
        Self {
            directory,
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
async fn a_job_notice_sends_its_images_under_the_rooms_numbers() {
    for kind in [
        ConversationKind::GroupDirectMessage,
        ConversationKind::Thread,
    ] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker_assets(
            directory.path(),
            [alice()]
                .into_iter()
                .chain(edit(ALICE_SENT))
                .chain([alice()])
                .chain(edit(BOB_SENT))
                .chain(edit(LATER))
                .chain([alice()])
                .chain(edit(LATER))
                .chain(send(1002))
                .chain(send(1003))
                .collect(),
        )
        .await;
        let models = ModelScript::new([
            edit_call(None),
            script_call("sleep 1 && gpt-image edit && gpt-image edit &"),
            answer("started"),
            script_call("jobs --result 1; jobs --result 1"),
            edit_call(Some(1001)),
            script_call("gpt-image send chat-asset:1002; gpt-image send chat-asset:1003"),
            answer("collected"),
        ]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let mut notices = runner.jobs.take_notices();
        let mut route = room_route();
        route.limits.max_capability_calls = 16;
        route.background_job_max_runtime = Duration::from_secs(10);
        let mut start = said("u1", ROOT, ROOT, "draw");
        if kind == ConversationKind::Thread {
            route.follow = true;
            route.path = "/slack/dev/channel".parse().unwrap();
            start.conversation.kind = kind;
            start.slack_private_follow = true;
        }
        let driver = Arc::new(RecordingDriver::default());
        let turn = |message| {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };
        turn(start).await;
        assert!(minted(&models, 1, 1001));
        let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
            .await
            .unwrap()
            .unwrap();
        turn(notice).await;
        let output = tool_message(&models, 4);
        let results = output
            .lines()
            .take(2)
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(results[0], results[1]);
        assert_eq!(
            results[0]["assets"],
            json!(["chat-asset:1002", "chat-asset:1003"]),
            "{kind} {output}"
        );
        assert!(minted(&models, 5, 1004));
        assert_eq!(
            driver.image_bytes(),
            [vec![], vec![BOB_SENT.len(), LATER.len()]]
        );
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
            ("message", "gateway.conversation.evicted"),
            ("reason", "idle"),
        ],
    );
    assert_eq!(idled.len(), 1);
    assert_eq!(listed(&room.models.prompt(7)), [1001, 1002, 1003, 1004]);
    assert!(minted(&room.models, 8, 1005));
}

#[tokio::test(flavor = "multi_thread")]
async fn private_edits_receive_the_original_generated_bytes_after_idle_and_restart() {
    let mut chat = SharedRoom::new(
        persistent_route(
            model_config(),
            MemoryWindow {
                idle_timeout: Duration::ZERO,
                ..window()
            },
        ),
        [alice()]
            .into_iter()
            .chain(edit(ALICE_SENT))
            .chain(send(1))
            .chain([alice()])
            .chain(edit(BOB_KEPT))
            .chain([alice()])
            .chain(edit(LATER))
            .collect(),
        vec![
            edit_call(None),
            script_call("gpt-image send"),
            answer("made one"),
            edit_call(Some(1)),
            answer("edited after idle"),
            edit_call(Some(1)),
            answer("edited after restart"),
        ],
    )
    .await;
    chat.turn(message("make one")).await;
    chat.turn(message("edit it")).await;
    assert_eq!(chat.inputs(), [(1, ALICE_SENT.to_vec())]);
    assert!(minted(&chat.models, 4, 2));
    chat.restart();
    chat.turn(message("edit the original again")).await;
    assert_eq!(chat.inputs(), [(1, ALICE_SENT.to_vec())]);
    assert!(minted(&chat.models, 6, 3));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_speaker_edits_unsent_work_after_the_last_room_slot_expires() {
    let mut room = SharedRoom::new(
        room_route(),
        [bob()]
            .into_iter()
            .chain(edit(BOB_KEPT))
            .chain([alice()])
            .chain(edit(LATER))
            .collect(),
        vec![
            edit_call(None),
            answer("kept one"),
            edit_call(Some(1001)),
            answer("edited"),
        ],
    )
    .await;
    let first = said("u2", ROOT, ROOT, "make one");
    let key = ConversationKey::of(
        &room.route.agent,
        &room.route.transport,
        &first.conversation,
        None,
    )
    .slack_room_participant(first.state_owner());
    room.turn(first).await;
    assert!(
        room.runner
            .conversations
            .remove(&key, crate::conversation::EvictionReason::Idle)
    );
    room.turn(said("u1", "1700000000.000002", ROOT, "edit it"))
        .await;
    assert_eq!(listed(&room.models.prompt(2)), [1001]);
    assert_eq!(room.inputs(), [(1001, BOB_KEPT.to_vec())]);
    assert!(minted(&room.models, 3, 1002));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_room_keeps_every_number_across_speakers_and_refetches_uploads() {
    let mut room = SharedRoom::with_three_outputs(
        [
            plain_response(ResponseEnvelope::session_refused(
                &SessionRefusal::UnmappedSubject,
            )),
            alice(),
        ]
        .into_iter()
        .chain(edit(LATER))
        .chain([bob()])
        .chain(edit(LATER))
        .chain(edit(LATER))
        .chain([bob()])
        .collect(),
        vec![
            edit_call(Some(1004)),
            answer("after restart"),
            edit_call(Some(1002)),
            edit_call(Some(1001)),
            answer("more edits"),
            edit_call(Some(1001)),
            answer("no such file here"),
        ],
    )
    .await;
    room.turn(said("u3", "1700000000.000003", ROOT, "unregistered"))
        .await;
    room.restart();
    room.serve(Uploads::new(&[("photo.png", PHOTO)]));
    room.turn(said("u1", "1700000000.000004", ROOT, "edit the draft"))
        .await;
    assert_eq!(listed(&room.models.prompt(7)), [1001, 1002, 1003, 1004]);
    assert!(minted(&room.models, 8, 1005));
    room.turn(said(
        "u2",
        "1700000000.000005",
        ROOT,
        "edit the sent picture and the photo",
    ))
    .await;
    assert_eq!(
        listed(&room.models.prompt(9)),
        [1001, 1002, 1003, 1004, 1005]
    );
    assert_eq!(
        room.inputs(),
        [
            (1004, BOB_KEPT.to_vec()),
            (1002, ALICE_SENT.to_vec()),
            (1001, PHOTO.to_vec())
        ]
    );
    room.turn(in_group(
        said("u2", "1700000000.000006", ROOT, "edit it from outside"),
        SOURCE,
    ))
    .await;
    assert!(listed(&room.models.prompt(12)).is_empty());
    assert!(unknown_asset(&room.models, 13));
    assert!(room.inputs().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_followed_private_thread_keeps_a_posted_file_after_idle_and_restart() {
    let mut route = room_route();
    route.follow = true;
    route.path = "/slack/dev/channel".parse().unwrap();
    let mut room = SharedRoom::new(
        route,
        [alice(), bob()]
            .into_iter()
            .chain(edit(LATER))
            .chain([bob()])
            .chain(edit(LATER))
            .collect(),
        vec![
            answer("got it"),
            edit_call(Some(1001)),
            answer("after idle"),
            edit_call(Some(1001)),
            answer("after restart"),
        ],
    )
    .await;
    let private = |mut message: InboundMessage| {
        message.conversation.kind = ConversationKind::Thread;
        message.slack_private_follow = true;
        message
    };
    let uploads = Uploads::new(&[("photo.png", PHOTO)]);
    room.serve(Arc::<Uploads>::clone(&uploads));
    let first = private(upload("u1", ROOT, ROOT, "photo.png"));
    let key = ConversationKey::of(
        &room.route.agent,
        &room.route.transport,
        &first.conversation,
        None,
    )
    .slack_room_participant(first.state_owner());
    room.turn(first).await;
    assert!(
        room.runner
            .conversations
            .remove(&key, crate::conversation::EvictionReason::Idle)
    );
    room.turn(private(said("u2", "1700000000.000002", ROOT, "shorter")))
        .await;
    assert_eq!(room.inputs(), [(1001, PHOTO.to_vec())]);
    room.restart();
    room.serve(uploads);
    room.turn(private(said("u2", "1700000000.000003", ROOT, "again")))
        .await;
    assert_eq!(room.inputs(), [(1001, PHOTO.to_vec())]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_deleted_from_slack_is_refused_alike_in_a_room_and_a_private_chat() {
    let reason = dekopon_agent::attachment::ChatAssetRefusal::Unavailable;
    for shared in [true, false] {
        let route = if shared {
            room_route()
        } else {
            persistent_route(model_config(), window())
        };
        let id = if shared { 1001 } else { 1 };
        let mut chat = SharedRoom::new(
            route,
            vec![alice(), alice()],
            vec![answer("got it"), edit_call(Some(id)), answer("it is gone")],
        )
        .await;
        let ask = |ts: &str, assets: Vec<PendingAsset>| {
            let mut inbound = if shared {
                said("u1", ts, ROOT, "use it")
            } else {
                message("use it")
            };
            inbound.message_id = MessageId::Native(ts.to_owned());
            inbound.assets = assets;
            inbound
        };
        chat.turn(ask(ROOT, vec![pending("budget.csv", "text/csv", 9)]))
            .await;
        chat.restart();
        chat.serve(Arc::new(Deleted));
        chat.turn(ask("1700000000.000002", Vec::new())).await;
        assert!(chat.inputs().is_empty());
        assert_eq!(
            tool_message(&chat.models, 2),
            format!(
                "gpt-image: denied: the gateway refused this call before it reached the broker: \
                 chat-asset:{id}: {reason}\n[exit code: 126]"
            )
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_import_hands_a_command_the_bytes_of_an_older_document() {
    const REPORT: &[u8] = b"%PDF-1.7 report";
    let slack_api = spawn_http_mock(|_, _| {
        json!({"ok": true, "ts": "1700000000.000009", "messages": [{
            "ts": ROOT,
            "files": [{
                "id": "F0199",
                "name": "report.pdf",
                "mimetype": "application/pdf",
                "size": REPORT.len(),
                "url_private_download": "https://files.slack.com/files-pri/report.pdf"
            }]
        }]})
    });
    let import = |file_id: &str| {
        [
            plain_response(invoked(
                "chat.slack.asset.import",
                json!({"message_ts": ROOT, "file_id": file_id}),
            )),
            plain_response(ResponseEnvelope::invocation(
                record_success(),
                vec![],
                vec![],
                vec![],
            )),
        ]
    };
    let mut room = SharedRoom::new(
        room_route(),
        [plain_response(ResponseEnvelope::chat_capabilities(
            vec![
                capability("gpt-image.edit"),
                capability("chat.slack.asset.import"),
            ],
            vec!["gpt-image".to_owned(), "chat".to_owned()],
            BTreeMap::new(),
            Some("alice".parse().unwrap()),
        ))]
        .into_iter()
        .chain(import("F0000"))
        .chain(import("F0199"))
        .chain(edit(LATER))
        .collect(),
        vec![
            script_call(&format!("chat slack import {ROOT} F0000")),
            script_call(&format!("chat slack import {ROOT} F0199")),
            edit_call(Some(1001)),
            answer("done"),
        ],
    )
    .await;
    room.serve(Arc::new(Uploads {
        files: BTreeMap::from([("F0199".to_owned(), REPORT)]),
        fetches: AtomicUsize::new(0),
    }));
    run_session(
        Arc::clone(&room.runner),
        room.route.clone(),
        said("u1", "1700000000.000002", ROOT, "summarize the report"),
        slack(&slack_api.base).driver(),
    )
    .await;
    let refused = tool_message(&room.models, 1);
    assert!(
        refused.contains("the file is unavailable in this Slack thread. Check that"),
        "{refused}"
    );
    assert_eq!(room.inputs(), [(1001, REPORT.to_vec())]);
}

fn legacy_room(
    runner: &SessionRunner,
    route: &crate::routes::BoundRoute,
    inbound: &InboundMessage,
) {
    use dekopon_agent::memory::{CapturedTurn, Kept};
    let stem = room_stem(route, inbound, None);
    for number in [3, 1001] {
        let id = format!("1600000000.{number:06}");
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
                        original: vec![
                            dekopon_agent::memory::Item::User(Kept::new(
                                &format!("[gateway: authenticated participant: alice]\nedit chat-asset:{number}"),
                                4096,
                            )),
                            dekopon_agent::memory::Item::Assistant(Kept::new(
                                &format!("Edited chat-asset:{number}."), 4096,
                            )),
                        ],
                    },
                    room_message: Some(crate::memory::record::RoomMessage {
                        author: inbound.subject.name().clone(),
                        message_id: id.clone(),
                        native_root: id,
                        others: Vec::new(),
                    }),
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
async fn legacy_room_numbers_never_select_a_new_picture() {
    let mut room = SharedRoom::new(
        room_route(),
        [alice()]
            .into_iter()
            .chain(edit(LATER))
            .chain(edit(BOB_KEPT))
            .collect(),
        vec![
            edit_call(None),
            edit_call(Some(3)),
            edit_call(Some(1001)),
            answer("after the upgrade"),
        ],
    )
    .await;
    let inbound = said("u1", ROOT, ROOT, "edit number three");
    legacy_room(&room.runner, &room.route, &inbound);
    room.turn(inbound).await;
    let prompt = room.models.prompt(0);
    assert!(joined(&prompt).contains("Edited chat-asset:1001."));
    assert!(listed(&prompt).is_empty());
    assert!(unknown_asset(&room.models, 2));
    assert!(room.inputs().is_empty());
    assert!(unknown_asset(&room.models, 3));
    assert!(minted(&room.models, 1, 1 << 32));
}

#[tokio::test(flavor = "multi_thread")]
async fn copied_legacy_turns_raise_the_next_number_in_a_live_room() {
    let mut room = SharedRoom::new(
        room_route(),
        [alice(), alice()]
            .into_iter()
            .chain(edit(LATER))
            .chain(edit(BOB_KEPT))
            .collect(),
        vec![
            answer("ready"),
            edit_call(None),
            edit_call(Some(1001)),
            answer("after the move"),
        ],
    )
    .await;
    room.turn(said("u1", ROOT, ROOT, "hello")).await;
    let inbound = said("u1", "1700000000.000002", ROOT, "edit the original");
    let source = in_group(inbound.clone(), SOURCE);
    legacy_room(&room.runner, &room.route, &source);
    let journal = room.runner.journal.as_ref().unwrap();
    journal
        .adopt(
            &room_stem(&room.route, &source, None),
            &room_stem(&room.route, &inbound, None),
            |_| true,
            &mut |_| {},
        )
        .unwrap();
    room.turn(inbound).await;
    assert!(joined(&room.models.prompt(1)).contains("Edited chat-asset:1001."));
    assert!(room.inputs().is_empty());
    assert!(unknown_asset(&room.models, 3));
    assert!(minted(&room.models, 2, 1 << 32));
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
async fn a_group_jobs_turn_numbers_its_file_in_the_room() {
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
    let started = said("u1", "1700000000.000002", ROOT, "start");
    let notice = crate::wake::Anchor::for_job(&started, &room.route)
        .unwrap()
        .job_inbound(dekopon_process::JobId::new(1), "job finished".into(), None);
    room.turn(notice).await;
    room.turn(said("u1", "1700000000.000003", ROOT, "and now"))
        .await;
    assert!(minted(&room.models, 2, 1002));
    assert_eq!(listed(&room.models.prompt(3)), [1001, 1002]);
    assert!(minted(&room.models, 4, 1003));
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
    let uploads = Uploads::new(&[("photo.png", PHOTO)]);
    {
        let runner = Arc::get_mut(&mut room.runner).unwrap();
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

const THROTTLE: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, PartialEq)]
enum Interruption {
    Stop,
    RateLimit,
    SingleRateLimit,
    Reject,
}

#[tokio::test]
async fn slack_agent_posts_an_interruption_notice_in_the_original_thread() {
    for interruption in [
        Interruption::Reject,
        Interruption::Stop,
        Interruption::RateLimit,
        Interruption::SingleRateLimit,
    ] {
        tokio::time::timeout(
            THROTTLE + Duration::from_secs(10),
            check_interrupted_answer(room_route(), interruption),
        )
        .await
        .expect("native Stop interrupts the retry wait");
    }
}

#[tokio::test]
async fn slack_remembers_only_confirmed_text_after_stop_or_rejection() {
    for interruption in [
        Interruption::Stop,
        Interruption::Reject,
        Interruption::RateLimit,
    ] {
        let mut resident_route = persistent_route(model_config(), window());
        resident_route.memory_knobs = None;
        for route in [
            resident_route,
            persistent_route(model_config(), window()),
            room_route(),
        ] {
            tokio::time::timeout(
                THROTTLE + Duration::from_secs(10),
                check_interrupted_answer(route, interruption),
            )
            .await
            .expect("Stop interrupts the retry wait");
        }
    }
}

#[tokio::test]
async fn an_answer_stopped_before_any_part_lands_leaves_only_its_note_to_the_next_turn() {
    let mut resident_route = persistent_route(model_config(), window());
    resident_route.memory_knobs = None;
    for route in [resident_route, persistent_route(model_config(), window())] {
        tokio::time::timeout(
            THROTTLE + Duration::from_secs(10),
            check_interrupted_answer(route, Interruption::SingleRateLimit),
        )
        .await
        .expect("native Stop interrupts the retry wait");
    }
}

async fn check_interrupted_answer(route: crate::routes::BoundRoute, interruption: Interruption) {
    let via = CancelVia::NativeStop;
    let shared = route.memory.window().unwrap().level == MemoryLevel::Channel;
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            if shared {
                mapped("bob", "cli-probe.reverse")
            } else {
                mapped("alice", "cli-probe.upper")
            },
        ],
    )
    .await;
    let first = format!("{}FIRST-END\n", "a".repeat(11_980));
    let full = if interruption == Interruption::SingleRateLimit {
        "NEVER-SENT".to_owned()
    } else {
        format!("{first}NEVER-SENT{}", "b".repeat(14_000))
    };
    let models = ModelScript::new([answer(&full), answer("continued")]);
    let runner = if route.stores_memory() {
        journaled_runner(
            broker.clone(),
            Arc::new(Arc::clone(&models)),
            journal.path(),
        )
    } else {
        runner(broker.clone(), Arc::clone(&models), 4)
    };
    let root = "1700000000.000001";
    let inbound = |user, id, text| {
        let mut msg = room_message(user, id, root, text);
        msg.assets.clear();
        if !shared {
            msg.conversation.kind = ConversationKind::DirectMessage;
            msg.slack_room_text = None;
        }
        msg
    };
    let mut msg = inbound("u1", root, "write a lot");
    let stop = crate::transport::CancelRequest {
        transport: msg.transport.clone(),
        place: crate::transport::StopPlace::Conversation(msg.conversation.clone()),
        subject: msg.subject.name().canonical(),
        via,
    };
    msg.liveness = Some(LivenessTarget::Slack {
        channel_id: "GROOM".into(),
        thread_ts: root.into(),
        message_ts: root.into(),
        initiator_user_id: "U1".into(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: msg.conversation.key(),
    });
    let (capture, _subscriber) = capture_spans();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let endpoint = interrupted_slack(
        Arc::clone(&calls),
        runner.gate.clone(),
        stop.clone(),
        interruption,
    );
    let turn = run_session(
        Arc::clone(&runner),
        route.clone(),
        msg,
        slack(&endpoint).driver(),
    );
    let during_backoff = async {
        if interruption == Interruption::RateLimit || interruption == Interruption::SingleRateLimit
        {
            while !capture.text().contains("gateway.reply.rate.limited") {
                tokio::task::yield_now().await;
            }
            assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
            let posts = || {
                let calls = calls.lock();
                let posts = calls
                    .iter()
                    .filter(|(path, _)| path == "/api/chat.postMessage");
                posts.count()
            };
            let sent = posts();
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(posts(), sent, "the notice waits out the pause");
            step_clock(THROTTLE).await;
        }
    };
    tokio::join!(turn, during_backoff);
    check_interruption_trace(&capture.text(), interruption);
    assert_eq!(models.requests(), 1);
    check_interrupted_posts(&calls.lock(), &first, interruption);
    let next = if route.stores_memory() {
        journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path())
    } else {
        runner
    };
    run_session(
        next,
        route,
        inbound(
            if shared { "u2" } else { "u1" },
            "1700000000.000005",
            "continue",
        ),
        Arc::new(RoomDriver::default()),
    )
    .await;
    let prompt = models.prompt(1);
    assert!(prompt.iter().all(|(_, text)| !text.contains("NEVER-SENT")));
    let answers: Vec<_> = prompt
        .iter()
        .filter(|(role, _)| role == "assistant")
        .map(|(_, text)| text.as_str())
        .collect();
    if interruption == Interruption::SingleRateLimit {
        assert!(answers.is_empty());
    } else {
        assert_eq!(answers, [first.as_str()]);
    }
    let note = match interruption {
        Interruption::Stop | Interruption::RateLimit => {
            "[gateway: your previous answer was stopped partway: the person stopped it. The person saw only the part kept above.]"
        }
        Interruption::SingleRateLimit => {
            "[gateway: your previous answer was stopped before any of it was delivered: the person stopped it. The person has not seen it.]"
        }
        Interruption::Reject => {
            "[gateway: The rest of your previous answer was not delivered (Slack said msg_too_long). The person has not seen it.]"
        }
    };
    if !shared {
        let (role, opening) = prompt.last().unwrap();
        assert_eq!(role, "user");
        assert_eq!(opening.matches(note).count(), 1, "{opening}");
        assert!(!opening.contains("stopped before answering"), "{opening}");
    }
}

fn check_interruption_trace(trace: &str, interruption: Interruption) {
    let expected = if interruption == Interruption::Reject {
        "reply-failed"
    } else {
        "cancelled"
    };
    assert!(
        trace.contains(&format!("outcome=\"{expected}\"")),
        "{trace}"
    );
    assert!(!trace.contains("terminal_answered"));
    if interruption == Interruption::Reject {
        assert!(trace.contains("error.type=partial-delivery"));
        assert!(trace.contains("cause=\"service\""));
    }
}

fn interrupted_slack(
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    gate: SessionGate,
    stop: crate::transport::CancelRequest,
    interruption: Interruption,
) -> String {
    let parts = AtomicUsize::new(0);
    serve_http(move |path, _, body| {
        let post: Value = if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(body).unwrap()
        };
        let answer = path == "/api/chat.postMessage";
        calls.lock().push((path.to_owned(), post));
        let mut response = json!({"ok":true, "channel":"GROOM", "ts":"1700000000.000002"});
        if path.starts_with("/api/conversations.") {
            response = json!({"ok":true, "messages":[]});
        }
        if answer {
            let part = parts.fetch_add(1, Ordering::SeqCst);
            response["ts"] = json!(format!("1700000000.{:06}", part + 3));
            if part == 0 && interruption == Interruption::Stop {
                assert_eq!(gate.cancel(&stop).running, CancelOutcome::Cancelled);
            } else if (part == 1 && interruption == Interruption::RateLimit)
                || (part == 0 && interruption == Interruption::SingleRateLimit)
            {
                return format!(
                    "HTTP/1.1 429 Too Many Requests\r\nRetry-After: {}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    THROTTLE.as_secs()
                )
                .into_bytes();
            } else if part == 1 && interruption == Interruption::Reject {
                response = json!({"ok":false, "error":"msg_too_long"});
            }
        }
        let body = response.to_string();
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    })
}

fn check_interrupted_posts(calls: &[(String, Value)], first: &str, interruption: Interruption) {
    let mut chat = calls
        .iter()
        .filter(|(path, _)| path.starts_with("/api/chat."));
    let parts = match interruption {
        Interruption::Stop | Interruption::SingleRateLimit => 1,
        Interruption::RateLimit | Interruption::Reject => 2,
    };
    for index in 0..parts {
        let (path, post) = chat.next().unwrap();
        assert_eq!(path, "/api/chat.postMessage");
        if interruption == Interruption::SingleRateLimit {
            assert_eq!(post["text"], "NEVER-SENT");
            continue;
        }
        assert_eq!(post["blocks"].as_array().unwrap().len(), 1);
        if index == 0 {
            assert_eq!(post["text"], first);
        }
    }
    let line = if interruption == Interruption::Reject {
        "I couldn't deliver the rest of my answer."
    } else {
        crate::session::STOPPED_REPLY
    };
    let (path, post) = chat.next().expect("separate interruption notice");
    assert_eq!(path, "/api/chat.postMessage");
    assert_eq!(post["channel"], "GROOM");
    assert_eq!(post["thread_ts"], "1700000000.000001");
    assert_eq!(post["text"], line);
    assert_eq!(post["blocks"].as_array().unwrap().len(), 1);
    assert!(chat.next().is_none());
    let events: Vec<_> = calls
        .iter()
        .filter_map(|(path, body)| match path.as_str() {
            "/api/agents.sessions.setStatus" => Some(body["status"].as_str().unwrap()),
            "/api/chat.postMessage" => Some("post"),
            _ => None,
        })
        .collect();
    assert_eq!(events.first(), Some(&"processing"));
    assert_eq!(events.last(), Some(&"active"));
    assert!(
        events[1..events.len() - 1]
            .iter()
            .all(|&event| event == "post")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_forgotten_in_one_thread_no_longer_replays_in_a_sibling_thread() {
    use dekopon_agent::memory_tools::Forgetting;
    const DECISION: &str = "the Friday deploy is approved";
    const SIBLING: &str = "1700000000.000009";
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        (0..4).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let models = ModelScript::new([
        answer("noted"),
        answer("noted"),
        script_call("record find deploy"),
        script_call("record forget --topic 'the Friday deploy decision' 1"),
        answer("forgotten"),
        answer("hello"),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let mut route = level_route(MemoryLevel::Channel);
    if let Some(knobs) = route.memory_knobs.as_mut() {
        knobs.forgetting = Forgetting::On;
    }
    let driver = Arc::new(RoomDriver::default());
    for message in [
        said("u1", ROOT, ROOT, DECISION),
        said("u1", SIBLING, SIBLING, "lunch is at noon"),
        said(
            "u1",
            "1700000000.000010",
            ROOT,
            "forget the Friday deploy decision",
        ),
        said("u1", "1700000000.000011", SIBLING, "what is new?"),
    ] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    let removal = models.prompt(4);
    assert!(
        removal.last().unwrap().1.contains("Removed 1 records"),
        "{removal:?}"
    );
    let sibling = models.prompt(5);
    assert!(
        sibling
            .iter()
            .any(|(_, text)| text.contains("lunch is at noon"))
    );
    assert!(
        sibling.iter().all(|(_, text)| !text.contains(DECISION)),
        "{sibling:?}"
    );
}

#[path = "slack_room_journal/reasoning.rs"]
mod reasoning;

#[tokio::test(flavor = "multi_thread")]
async fn a_group_keeps_authored_messages_and_the_reply_as_delivered_without_the_notice() {
    for (steps, note, delivered) in [
        (
            vec![answer("Finished first.")],
            steering_e2e::KEPT,
            "Finished first.\n\nDelivered.",
        ),
        (
            vec![
                answer("Finished first."),
                tool_call("drop", "drop_unsent_reply", json!({})),
            ],
            steering_e2e::KEPT,
            "Delivered.",
        ),
        (
            vec![script_call("ask Decide Yes No")],
            steering_e2e::WITHHELD,
            "Delivered.",
        ),
    ] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = host_action_responses(
            directory.path(),
            vec![mapped("alice", "cli-probe.upper")],
            &["gateway-actions.ask"],
        )
        .await;
        let models = InterruptibleModel::new(steps.into_iter().chain([answer("Delivered.")]));
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let mut route = room_route();
        route.steering = crate::config::Steering::Boundary;
        let mut first = said("u1", ROOT, ROOT, "Choose.");
        first.liveness = Some(LivenessTarget::Slack {
            channel_id: "GROOM".into(),
            thread_ts: ROOT.into(),
            message_ts: ROOT.into(),
            initiator_user_id: "U1".into(),
            initiator_team_id: "T0123ABC".to_owned(),
            conversation_id: first.conversation.key(),
        });
        let http =
            spawn_http_mock(|_, _| json!({"ok":true, "channel":"GROOM", "ts":"1700000000.000009"}));
        let driver = slack(&http.base).driver();
        let run = |message| {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message,
                Arc::clone(&driver),
            )
        };
        let active = tokio::spawn(run(first.clone()));
        models.wait_until_entered().await;
        run(said("u1", "1700000000.000002", ROOT, "Yes.")).await;
        run(said("u1", "1700000000.000003", ROOT, "Today.")).await;
        models.release();
        active.await.unwrap();

        let prompt = models.prompt(1);
        let [.., (yes_role, yes), (today_role, today)] = prompt.as_slice() else {
            panic!("missing arrivals: {prompt:?}");
        };
        assert_eq!(yes_role, "user");
        assert!(yes.ends_with("Yes."), "{yes}");
        assert_eq!(today_role, "user");
        assert!(today.ends_with(&format!("Today.\n\n{note}")), "{today}");
        assert!(
            http.calls()
                .iter()
                .all(|(_, body)| !body.contains("dekopon-answer-"))
        );
        let [(_, body)] = room_rows(journal.path(), &route, &first)
            .try_into()
            .unwrap();
        let items = body.as_array().unwrap();
        let texts = |kind: &str| {
            items
                .iter()
                .filter_map(|item| item[kind]["text"].as_str())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            texts("steer"),
            [
                "[gateway: authenticated participant: alice]\nYes.",
                "[gateway: authenticated participant: alice]\nToday."
            ]
        );
        assert_eq!(texts("assistant"), [delivered]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn granted_questions_post_buttons_on_follows_and_trigger_matches() {
    let mut posted = Vec::new();
    for trigger in [false, true] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = host_action_responses(
            directory.path(),
            vec![mapped("alice", "cli-probe.upper")],
            &["gateway-actions.ask"],
        )
        .await;
        let models = ModelScript::new([script_call("ask Decide Yes No"), answer("no buttons")]);
        let mut runner = journaled_runner(broker, Arc::new(models), journal.path());
        let (route, mut inbound) = followed_room(&mut runner, "Decide");
        let root = inbound.conversation.thread.clone().unwrap();
        if trigger {
            inbound.message_id = MessageId::Native(root.clone());
            inbound.trigger_instructions = Some(crate::transport::slack::SlackTrigger::Message(
                "trigger".into(),
            ));
        }
        inbound.liveness = Some(LivenessTarget::Slack {
            channel_id: "GROOM".into(),
            thread_ts: root.clone(),
            message_ts: root,
            initiator_user_id: "U1".into(),
            initiator_team_id: "T0123ABC".to_owned(),
            conversation_id: inbound.conversation.key(),
        });
        let http =
            spawn_http_mock(|_, _| json!({"ok":true, "channel":"GROOM", "ts":"1700000000.000009"}));
        run_session(runner, route, inbound, slack(&http.base).driver()).await;
        posted.push(
            http.calls()
                .iter()
                .filter(|(_, body)| {
                    body.contains("dekopon-answer-0") && body.contains("dekopon-answer-1")
                })
                .count(),
        );
    }
    assert_eq!(posted, [1, 1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_speakers_waiting_group_posts_start_one_turn_as_separate_messages() {
    let directory = temporary();
    let journal = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            mapped("alice", "cli-probe.upper"),
            mapped("bob", "cli-probe.upper"),
        ],
    )
    .await;
    let models = InterruptibleModel::new([answer("One."), answer("Two.")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let driver = Arc::new(RoomDriver::default());
    let route = room_route();
    let run = |message| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    let first = said("u1", ROOT, ROOT, "First request.");
    let active = tokio::spawn(run(first.clone()));
    models.wait_until_entered().await;
    run(said("u2", "1700000000.000002", ROOT, "Second request.")).await;
    run(said("u2", "1700000000.000003", ROOT, "Second detail.")).await;
    models.release();
    active.await.unwrap();
    assert_eq!(capability_listings(&mut observed), 2);
    assert_eq!(models.requests(), 2);
    assert!(!joined(&models.prompt(0)).contains("Second"));
    let prompts = models.prompt(1);
    let posts = prompts
        .iter()
        .filter(|(role, text)| role == "user" && text.contains("Second "))
        .map(|(_, text)| text)
        .collect::<Vec<_>>();
    assert_eq!(posts.len(), 2, "{prompts:?}");
    assert!(posts[0].contains("Second request.") && posts[1].contains("Second detail."));
    assert!(
        posts
            .iter()
            .all(|text| text.contains("authenticated participant: bob"))
    );
    let rows = room_rows(journal.path(), &route, &first);
    assert_eq!(rows.len(), 2);
    let kept = rows[1].1.to_string();
    for text in ["Second request.", "Second detail."] {
        assert_eq!(kept.matches(text).count(), 1, "{kept}");
    }
}

pub(super) const SHARED_ROOMS: [(ConversationKind, MemoryLevel); 3] = [
    (ConversationKind::GroupDirectMessage, MemoryLevel::Channel),
    (ConversationKind::GroupDirectMessage, MemoryLevel::Thread),
    (ConversationKind::Thread, MemoryLevel::Thread),
];

pub(super) fn shared_room<const N: usize>(
    (kind, level): (ConversationKind, MemoryLevel),
    mut posts: [InboundMessage; N],
) -> (crate::routes::BoundRoute, [InboundMessage; N]) {
    let mut route = level_route(level);
    if kind == ConversationKind::Thread {
        route.follow = true;
        route.path = "/slack/dev/channel".parse().unwrap();
        for post in &mut posts {
            post.conversation.kind = kind;
            post.slack_private_follow = true;
        }
    }
    (route, posts)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_post_behind_a_job_in_a_shared_room_opens_its_own_record_and_replays() {
    for room in SHARED_ROOMS {
        post_behind_a_job(room).await;
    }
}

async fn post_behind_a_job(room: (ConversationKind, MemoryLevel)) {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        (0..3).map(|_| mapped("alice", "cli-probe.upper")).collect(),
    )
    .await;
    let models = InterruptibleModel::new([
        answer("Job done."),
        answer("Post reply."),
        answer("Replay."),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let driver = Arc::new(RoomDriver::default());
    let (mut route, [post, recall]) = shared_room(
        room,
        [
            said("u1", "1700000000.000002", ROOT, "Remember this post."),
            said("u1", "1700000000.000003", ROOT, "Recall it."),
        ],
    );
    route.steering = crate::config::Steering::Boundary;
    let run = |message| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    let notice = jobs_e2e::notice_for(&post, 1);
    let active = tokio::spawn(run(notice.clone()));
    models.wait_until_entered().await;
    run(post.clone()).await;
    models.release();
    active.await.unwrap();
    assert_eq!(driver.0.lock().len(), 2);
    let root = match room.1 {
        MemoryLevel::Thread => Some(ROOT),
        MemoryLevel::Channel => None,
    };
    let stem = room_stem(&route, &post, root);
    let rows = journal_records(&journal.path().join(stem).with_extension("jsonl"));
    let turns = [
        (&notice, notice.message_id.room_id(), "Job done."),
        (&post, post.message_id.room_id(), "Post reply."),
    ];
    assert_eq!(rows.len(), turns.len());
    for ((head, body), (message, id, reply)) in rows.iter().zip(&turns) {
        assert_eq!(head["roomMessage"]["messageId"], json!(id));
        let items = body.as_array().unwrap();
        assert!(
            items.iter().any(|item| item["user"]["text"]
                .as_str()
                .is_some_and(|text| text.contains(&message.text))),
            "{items:?}"
        );
        assert_eq!(items.last().unwrap()["assistant"]["text"], *reply);
    }
    run(recall).await;
    let replay = joined(&models.prompt(2));
    let places = turns
        .iter()
        .flat_map(|(message, _, reply)| [message.text.as_str(), *reply])
        .map(|text| {
            assert_eq!(replay.matches(text).count(), 1, "{replay}");
            replay.find(text)
        })
        .collect::<Vec<_>>();
    assert!(places.is_sorted(), "{replay}");
}

#[derive(Clone, Copy, Debug)]
enum Starter {
    Post,
    JobResult,
}

#[tokio::test(flavor = "multi_thread")]
async fn a_question_that_opens_a_room_turn_recalls_the_room_and_is_recorded_in_it() {
    for (room, starter) in SHARED_ROOMS
        .into_iter()
        .flat_map(|room| [Starter::Post, Starter::JobResult].map(|starter| (room, starter)))
    {
        let case = format!("{room:?} {starter:?}");
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            ["alice", "alice", "bob"]
                .map(|who| mapped(who, "cli-probe.upper"))
                .into(),
        )
        .await;
        let models = InterruptibleModel::at_request(
            [
                answer("Started."),
                script_call("printf %s%s kum quat"),
                answer("Told it."),
                answer("It asked."),
            ],
            2,
        );
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let (mut route, [started, steer, later]) = shared_room(
            room,
            [
                said("u1", ROOT, ROOT, "Write the notes. The release is r-7313."),
                said("u1", "1700000000.000002", ROOT, "Mention the new flag."),
                said("u2", "1700000000.000003", ROOT, "Did it ask anything?"),
            ],
        );
        route.steering = crate::config::Steering::Boundary;
        let posted = crate::wake::Anchor::for_job(&started, &route).unwrap();
        let anchor = match starter {
            Starter::Post => posted,
            Starter::JobResult => {
                let result =
                    posted.job_inbound(dekopon_process::JobId::new(1), "job finished".into(), None);
                crate::wake::Anchor::for_job(&result, &route).unwrap()
            }
        };
        let question = anchor.question_inbound(
            dekopon_process::SubagentId::new(dekopon_process::JobId::new(1), 1),
            "which release?".into(),
            None,
            None,
            CancelSignal::never(),
        );
        let driver = Arc::new(RoomDriver::default());
        let run = |message| {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };
        run(started.clone()).await;
        let asked = tokio::spawn(run(question));
        models.wait_until_entered().await;
        run(steer).await;
        models.release();
        asked.await.unwrap();
        run(later).await;

        let shown = "[message from your subagent s1; answer with `dekopon agent message s1 \"...\"`]\nwhich release?";
        let recalled = joined(&models.prompt(1));
        assert!(recalled.contains("r-7313"), "{case}: {recalled}");
        assert!(recalled.contains(shown), "{case}: {recalled}");
        let stored = joined(&models.prompt(3));
        for part in [shown, "kumquat", "Mention the new flag.", "Told it."] {
            assert!(stored.contains(part), "{case} {part}: {stored}");
        }
        assert_eq!(
            stored.matches("which release?").count(),
            1,
            "{case}: {stored}"
        );
        assert_eq!(driver.0.lock()[1], (started.reply, "Told it.".into()));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finished_jobs_turn_recalls_the_room_and_is_recorded_in_it() {
    for room in SHARED_ROOMS {
        let posts = [
            said("u1", ROOT, ROOT, "The release is r-7313. Count."),
            said("u2", "1700000000.000003", ROOT, "Fix the second one."),
        ];
        let (route, posts) = shared_room(room, posts);
        job_turn_is_remembered(&format!("{room:?}"), route, posts).await;
    }
}

fn output_lines(text: &str) -> Vec<String> {
    text.lines()
        .filter_map(|line| line.rfind("line ").map(|at| line[at..].to_owned()))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_job_result_replays_only_the_lines_its_turn_was_shown() {
    for (room, answered) in SHARED_ROOMS
        .into_iter()
        .flat_map(|room| [true, false].map(|answered| (room, answered)))
    {
        let case = format!("{room:?} answered: {answered}");
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            ["alice", "alice", "alice", "bob"]
                .map(|who| mapped(who, "cli-probe.upper"))
                .into(),
        )
        .await;
        let models = ModelScript::scripted([
            Some(script_call(
                "n=1000; while [ $n -lt 2620 ]; do echo \"line $n\"; n=$((n+1)); done &",
            )),
            Some(answer("Counting.")),
            answered.then(|| answer("Two problems found.")),
            Some(answer("Fixed.")),
        ]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let mut notices = runner.jobs.take_notices();
        let (mut route, [started, later]) = shared_room(
            room,
            [
                upload("u1", ROOT, ROOT, "photo.png"),
                said("u2", "1700000000.000003", ROOT, "Fix the second one."),
            ],
        );
        route.background_job_max_runtime = Duration::from_secs(10);
        let driver = Arc::new(RoomDriver::default());
        let run = |message| {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                message,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
        };
        run(started).await;
        let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
            .await
            .unwrap()
            .unwrap();
        let sent = output_lines(&notice.text);
        run(notice).await;
        run(later).await;

        let shown = joined(&models.prompt(2));
        assert_eq!(listed(&models.prompt(2)), [1001], "{case}");
        let replayed = joined(&models.prompt(3));
        assert!(output_lines(&shown).len() < sent.len(), "{case}");
        assert!(output_lines(&replayed) == output_lines(&shown), "{case}");
        assert!(replayed.contains("Warning: truncated output"), "{case}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finished_jobs_turn_is_remembered_outside_shared_rooms() {
    for kind in [
        ConversationKind::Channel,
        ConversationKind::Thread,
        ConversationKind::DirectMessage,
    ] {
        let mut route = level_route(MemoryLevel::Thread);
        route.path = "/slack/dev".parse().unwrap();
        let posts = [
            said("u1", ROOT, ROOT, "The release is r-7313. Count."),
            said("u1", "1700000000.000003", ROOT, "Fix the second one."),
        ]
        .map(|mut post| {
            post.conversation.kind = kind;
            if kind != ConversationKind::Thread {
                post.slack_room_text = None;
            }
            post
        });
        job_turn_is_remembered(&kind.to_string(), route, posts).await;
    }
}

async fn job_turn_is_remembered(
    case: &str,
    mut route: crate::routes::BoundRoute,
    [started, later]: [InboundMessage; 2],
) {
    let principal = if later.subject == started.subject {
        "alice"
    } else {
        "bob"
    };
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(
        directory.path(),
        ["alice", "alice", "alice", principal]
            .map(|who| mapped(who, "cli-probe.upper"))
            .into(),
    )
    .await;
    let models = ModelScript::new([
        script_call("printf %s%s kum quat &"),
        answer("Counting."),
        answer("Two problems found."),
        answer("Fixed."),
    ]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let mut notices = runner.jobs.take_notices();
    route.background_job_max_runtime = Duration::from_secs(10);
    let driver = Arc::new(RoomDriver::default());
    let run = |message| {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            message,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
    };
    run(started.clone()).await;
    let notice = tokio::time::timeout(Duration::from_secs(10), notices.recv())
        .await
        .unwrap()
        .unwrap();
    run(notice).await;
    run(later).await;

    let recalled = joined(&models.prompt(2));
    assert!(recalled.contains("r-7313"), "{case}: {recalled}");
    let stored = joined(&models.prompt(3));
    for part in ["[gateway: job 1 finished", "kumquat", "Two problems found."] {
        assert_eq!(stored.matches(part).count(), 1, "{case} {part}: {stored}");
    }
    assert_eq!(
        driver.0.lock()[1],
        (started.reply, "Two problems found.".into())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_waited_for_the_budget_is_answered_and_recorded_once_in_a_shared_room() {
    use dekopon_model_token_governor::{MeterKind, Refusal, Retry, Tokens};
    for room in SHARED_ROOMS {
        let (mut route, [started, later]) = shared_room(
            room,
            [
                said("u1", ROOT, ROOT, "Count."),
                said("u2", "1700000000.000003", ROOT, "Fix the second one."),
            ],
        );
        route.background_job_max_runtime = Duration::from_secs(10);
        let directory = temporary();
        let journal = temporary();
        let (broker, _) = stub_broker(
            directory.path(),
            ["alice", "alice", "alice", "alice", "bob"]
                .map(|who| mapped(who, "cli-probe.upper"))
                .into(),
        )
        .await;
        let models = ModelScript::results([
            Ok(script_call("printf %s%s kum quat &")),
            Ok(answer("Counting.")),
            Err(InferenceError::OverBudget(Refusal {
                owner: dekopon_model_token_governor::BudgetOwner::Agent(route.agent.clone()),
                meter: MeterKind::Credit,
                limit: Tokens(1_000),
                remaining: -10,
                requested: Tokens(100),
                retry: Retry::After(Duration::ZERO),
            })),
            Ok(answer("Two problems found.")),
            Ok(answer("Fixed.")),
        ]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let mut runner = Arc::into_inner(runner).unwrap();
        let store = crate::wake::WakeStore::in_memory(crate::config::WakeBounds::default());
        store.reoffer_after.set(Duration::ZERO).unwrap();
        runner.jobs = Arc::new(
            crate::jobs::Jobs::new(4, Arc::clone(&runner.thread_owner))
                .with_ended_jobs(Arc::clone(&store)),
        );
        let runner = Arc::new(runner);
        let mut notices = runner.jobs.take_notices();
        let driver = Arc::new(RoomDriver::default());
        let run = |message, ticket| {
            crate::session::run_session_resolving(
                Arc::clone(&runner),
                route.clone(),
                message,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
                (String::new(), None, ticket),
                |_, _| None,
            )
        };
        run(started, None).await;
        drop(
            tokio::time::timeout(Duration::from_secs(10), notices.recv())
                .await
                .unwrap(),
        );
        for _ in 0..2 {
            let crate::wake::JobNotice {
                report: crate::wake::JobReport::Finished(job),
                due,
                ticket,
                ..
            } = store.take_due(SystemTime::now()).unwrap().jobs.remove(0)
            else {
                panic!("the job ended in this process");
            };
            let late = crate::wake::late_note(Some(due), SystemTime::now());
            run(job.message(&late), Some(ticket)).await;
        }
        assert!(store.next_at().is_none(), "{room:?}");
        run(later, None).await;
        let replies: Vec<_> = driver
            .0
            .lock()
            .iter()
            .map(|(_, text)| text.clone())
            .collect();
        assert_eq!(replies.len(), 4, "{replies:?}");
        assert!(replies[1].starts_with("Job 1 ended."), "{replies:?}");
        assert_eq!(replies[2], "Two problems found.");
        let stored = joined(&models.prompt(4));
        for part in ["[gateway: job 1 finished", "kumquat", "Two problems found."] {
            assert_eq!(stored.matches(part).count(), 1, "{room:?} {part}: {stored}");
        }
    }
}

#[test]
fn a_jobs_question_and_its_end_sort_among_the_posts_around_them() {
    let started = said("u1", ROOT, ROOT, "start");
    let anchor = crate::wake::Anchor::for_job(&started, &room_route()).unwrap();
    let job = dekopon_process::JobId::new(1);
    let asked = anchor.question_inbound(
        dekopon_process::SubagentId::new(job, 1),
        "which release?".into(),
        None,
        None,
        CancelSignal::never(),
    );
    let ended = anchor.job_inbound(job, "job finished".into(), None);
    let ids = [asked, ended].map(|message| message.message_id.room_id().unwrap());
    let after = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    assert!(ids[0].as_str() > ROOT);
    assert!(ids[0] <= ids[1]);
    assert!(ids[1] < format!("{}.{:06}", after.as_secs() + 1, 0));
    assert!(ids.iter().all(|id| id.ends_with("-job-1")));
}
