use super::*;
use crate::{
    follow::{FollowHome, FollowTable, FollowTicket, LEAVE},
    gateway::{CurrentGeneration, Gateway},
};
use dekopon_broker_protocol::ChatTransportKind;

const TRANSPORT: &str = "fixture-slack";
const ROOM: &str = "g0123abc";
const FIRST: &str = "1700000000.000001";
const SECOND: &str = "1700000000.000002";
const STOP: &str = "1700000000.000003";
const NEXT: &str = "1700000000.000004";
const LATER: &str = "1700000000.000005";
const ALICE: &str = "u0alice";
const BOB: &str = "u0bob";
const CAROL: &str = "u0carol";
const TIMEOUT: Duration = Duration::from_secs(5);

async fn room_config(
    directory: &Path,
    watch_jobs: bool,
) -> (crate::ResolvedConfig, Arc<RoutingTable>) {
    followed_config(directory, watch_jobs, "group", "oneShot").await
}

async fn followed_config(
    directory: &Path,
    watch_jobs: bool,
    kind: &str,
    memory: &str,
) -> (crate::ResolvedConfig, Arc<RoutingTable>) {
    let mut doc = document(directory);
    doc["routes"] =
        json!({(format!("/slack/{TRANSPORT}/{kind}")): doc["routes"]["/fauxlack/dev/dm"]});
    doc["routes"][format!("/slack/{TRANSPORT}/{kind}")]["memory"] = json!({"mode": memory});
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"memory": {"path": directory.join("journal")},
        "assets": {"path": directory.join("assets")},
        "durable": {"path": directory.join("state").join("state.sqlite")}});
    if watch_jobs {
        doc["routes"][format!("/slack/{TRANSPORT}/{kind}")]["limits"] =
            json!({"backgroundJobMaxRuntimeMs": 10000});
        doc["sessions"]["wakes"] = json!({});
    }
    let config = resolved(directory, &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    (config, routes)
}

fn native_message(user: &str, ts: &str, root: &str, text: &str) -> InboundMessage {
    let mut msg = message(text);
    msg.transport = TRANSPORT.to_owned();
    msg.transport_kind = ChatTransportKind::Slack;
    msg.subject =
        dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, user).unwrap()).unwrap();
    msg.conversation = Conversation {
        kind: ConversationKind::GroupDirectMessage,
        container: Some(TEAM.to_ascii_lowercase()),
        id: ROOM.to_owned(),
        thread: Some(root.to_owned()),
    };
    msg.message_id = MessageId::Native(ts.to_owned());
    msg.addressed = Some(true);
    msg.reply = ReplyTarget::Slack {
        channel: ROOM.to_owned(),
        thread_ts: Some(root.to_owned()),
    };
    msg
}

fn followed(mut msg: InboundMessage, invitation: u64) -> InboundMessage {
    let MessageId::Native(id) = msg.message_id else {
        panic!("expected a native Slack message");
    };
    msg.message_id = MessageId::Follow(id, invitation);
    msg.addressed = Some(false);
    msg
}

fn untagged(mut msg: InboundMessage) -> InboundMessage {
    msg.slack_private_follow = false;
    msg.addressed = Some(false);
    msg.received_at = tokio::time::Instant::now();
    msg
}

async fn quiet(gate: &crate::session::SessionGate) {
    until("the line waits", || gate.untagged_for_test() == 1).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::time::resume();
}

fn invitation(table: &FollowTable, key: &str) -> u64 {
    let FollowTicket::Active { invitation, .. } = table.ticket(key, SystemTime::now()) else {
        panic!("the room has an active invitation");
    };
    invitation
}

#[tokio::test]
async fn invitation_stop_cancels_follow_turn_but_not_an_explicit_turn() {
    let directory = temporary();
    let (_, routes) = room_config(directory.path(), false).await;
    let route = routes.first_route();
    let stop = crate::transport::CancelRequest::of(&native_message(ALICE, STOP, STOP, "stop"));
    for explicit in [false, true] {
        let gate = crate::session::SessionGate::new(1);
        let message = native_message(BOB, FIRST, FIRST, "A request.");
        let key = route.follow_key(&message.conversation);
        let message = if explicit {
            message
        } else {
            followed(message, 17)
        };
        let crate::session::Admit::Admitted(admission, _, _) = gate.admit(
            route,
            message,
            crate::collection::Dispositions::new(Vec::new()),
        ) else {
            panic!("turn should be admitted");
        };
        gate.cancel_invitation(&key, 18, &stop);
        assert!(!admission.cancellation().signal().is_cancelled());
        gate.cancel_invitation(&key, 17, &stop);
        assert_eq!(admission.cancellation().signal().is_cancelled(), !explicit);
    }
}

#[tokio::test]
async fn stopped_invitation_cancels_its_jobs_and_rejects_new_children() {
    let directory = temporary();
    let (_, routes) = room_config(directory.path(), true).await;
    let route = routes.first_route();
    let msg = native_message(BOB, FIRST, FIRST, "request");
    let key = route.follow_key(&msg.conversation);
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    table
        .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    let old = invitation(&table, &key);
    let followed = followed(msg.clone(), old);
    let scope = table.running_invitation(key.clone(), old).unwrap();
    let jobs = Arc::new(crate::jobs::Jobs::new(3, crate::threads::Owner::new(16)));
    let anchor = crate::wake::Anchor::for_job(&followed, route).unwrap();
    let threads = dekopon_test_support::shell_threads();
    let tree = dekopon_process::TreeContext::new(
        dekopon_process::Limits::default(),
        dekopon_process::CallBudget::new(1),
        threads.clone(),
    );
    let starter = || crate::jobs::Starter {
        trace: None,
        tree: &tree,
        job: None,
        invitation: Some(&scope),
        history: None,
    };
    let child = jobs
        .admit_from(
            starter(),
            (
                crate::jobs::JobOwner::of(&followed),
                followed.received_at.into_std(),
            ),
            anchor.clone(),
            (Arc::from("follow child"), Default::default()),
        )
        .unwrap();
    let explicit = jobs
        .admit(
            (crate::jobs::JobOwner::of(&msg), msg.received_at.into_std()),
            anchor.clone(),
            None,
            Arc::from("explicit child"),
            &threads,
        )
        .unwrap();
    assert!(table.suspend_invitation(&key, old));
    let stop = crate::transport::CancelRequest::of(&native_message(ALICE, STOP, STOP, "stop"));
    jobs.cancel_invitation(&key, old, &stop);
    assert!(child.signal.is_cancelled());
    assert!(!explicit.signal.is_cancelled());
    assert!(matches!(
        jobs.admit_from(
            starter(),
            (
                crate::jobs::JobOwner::of(&followed),
                followed.received_at.into_std()
            ),
            anchor,
            (Arc::from("late child"), Default::default()),
        ),
        Err(dekopon_shell::JobRefusal::Limit(
            dekopon_process::LimitExceeded::Cancelled
        ))
    ));
    table.finish_group_stop(&key, old).unwrap();
    table
        .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    assert_ne!(invitation(&table, &key), old);
    assert!(scope.signal.is_cancelled());
}

#[tokio::test(flavor = "multi_thread")]
async fn another_sender_stop_distinguishes_follow_and_explicit_turns() {
    for explicit in [false, true] {
        let directory = temporary();
        let (_, routes) = room_config(directory.path(), false).await;
        let socket_path = directory.path().join("broker.sock");
        let listener = UnixListener::bind(&socket_path).unwrap();
        fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)).unwrap();
        let broker = ResolvedBroker {
            socket_path,
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        };
        let models = ModelScript::new([
            script_call("probe upper --text first; probe upper --text second"),
            answer("Done."),
        ]);
        let mut running = Arc::into_inner(runner(broker, Arc::clone(&models), 2)).unwrap();
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let lead = native_message(BOB, FIRST, FIRST, "Two calls.");
        let key = routes.first_route().follow_key(&lead.conversation);
        table
            .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
            .unwrap();
        let old = invitation(&table, &key);
        running.follow = Some(Arc::clone(&table));
        let (sender, task) = start_gateway(
            Arc::new(running),
            CurrentGeneration::boot(routes, Arc::new(vec!["stop".into()])),
            None,
            Arc::new(RecordingDriver::default()),
        );
        send(&sender, if explicit { lead } else { untagged(lead) });
        let listing_request = Exchange::accept(&listener).await;
        listing_request
            .answer(ResponseEnvelope::chat_capabilities(
                vec![capability("cli-probe.upper")],
                vec!["probe".into()],
                BTreeMap::new(),
                Some("bob".parse().unwrap()),
            ))
            .await;
        let first = Exchange::accept(&listener).await;
        assert!(
            matches!(&first.request.request, BrokerRequest::Run { attestation: Some(claim), .. } if claim.subjects.name() == &Subject::slack_user(TEAM, BOB).unwrap())
        );
        send(
            &sender,
            untagged(native_message(BOB, SECOND, SECOND, "Old queued work.")),
        );
        send(&sender, untagged(native_message(ALICE, STOP, STOP, "stop")));
        until_left(&table, &key).await;
        table
            .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
            .unwrap();
        assert_ne!(invitation(&table, &key), old);
        let mut replies = VecDeque::from([
            (upper_proposal("first"), Vec::new()),
            (
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
                Vec::new(),
            ),
        ]);
        let (reply, _) =
            dekopon_test_support::next_broker_reply(&first.request, &mut replies).unwrap();
        let mut peer = first.peer;
        drop(peer.write_frame(&reply, &[], FrameLimits::default()).await);
        if explicit {
            let second = Exchange::accept(&listener).await;
            assert!(
                matches!(&second.request.request, BrokerRequest::Run { attestation: Some(claim), .. } if claim.subjects.name() == &Subject::slack_user(TEAM, BOB).unwrap())
            );
            let mut replies = VecDeque::from([
                (upper_proposal("second"), Vec::new()),
                (
                    ResponseEnvelope::invocation(
                        record_success(),
                        Vec::new(),
                        Vec::new(),
                        Vec::new(),
                    ),
                    Vec::new(),
                ),
            ]);
            let (reply, _) =
                dekopon_test_support::next_broker_reply(&second.request, &mut replies).unwrap();
            second.answer(reply).await;
        }
        finish_gateway(sender, task).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "old queued follow work must stay canceled"
        );
    }
}

#[derive(Clone, Copy, Debug)]
enum Said {
    Word(&'static str),
    ThumbsDown,
}

#[tokio::test]
async fn another_persons_stop_ends_the_chats_turn_and_job_while_the_broker_is_silent() {
    for (kind, private) in [
        (ConversationKind::GroupDirectMessage, false),
        (ConversationKind::Thread, true),
        (ConversationKind::Thread, false),
    ] {
        for said in [Said::Word("stop"), Said::Word("mute"), Said::ThumbsDown] {
            let case = format!("{kind:?}, private: {private}, {said:?}");
            let in_chat = |user, ts, text| {
                let mut msg = native_message(user, ts, FIRST, text);
                msg.conversation.kind = kind;
                msg.slack_private_follow = private;
                msg.slack_room_text = msg
                    .is_slack_room()
                    .then(|| crate::transport::SlackRoomText::Authored(text.to_owned()));
                msg
            };
            let directory = temporary();
            let route_kind = if kind == ConversationKind::Thread {
                "channel"
            } else {
                "group"
            };
            let (_, routes) =
                followed_config(directory.path(), true, route_kind, "persistent").await;
            let path = directory.path().join("broker.sock");
            let listener = listen(&path);
            let models = ModelScript::new([
                script_call(
                    "probe upper --text job & probe upper --text turn; probe upper --text late",
                ),
                answer("Back."),
            ]);
            let mut running =
                Arc::into_inner(runner(served_by(path), Arc::clone(&models), 2)).unwrap();
            let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
            let lead = in_chat(BOB, FIRST, "Work here and in the background.");
            let owner = crate::jobs::JobOwner::of(&lead);
            let key = routes.first_route().follow_key(&lead.conversation);
            table
                .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
                .unwrap();
            let id = invitation(&table, &key);
            running.follow = Some(Arc::clone(&table));
            let jobs = Arc::clone(&running.jobs);
            let gate = running.gate.clone();
            let driver = Arc::new(RecordingDriver::default());
            let (sender, task) = start_gateway(
                Arc::new(running),
                CurrentGeneration::boot(routes, Arc::new(vec!["stop".into()])),
                None,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            );
            send(&sender, untagged(lead));
            if kind == ConversationKind::Thread && !private {
                quiet(&gate).await;
            }
            let mut unanswered = Vec::new();
            while unanswered.len() < 2 {
                let asked = Exchange::accept(&listener).await;
                if matches!(asked.request.request, BrokerRequest::Capabilities { .. }) {
                    asked.answer(probes("bob")).await;
                } else {
                    unanswered.push(asked);
                }
            }
            match said {
                Said::Word(word) => send(&sender, untagged(in_chat(ALICE, STOP, word))),
                Said::ThumbsDown => {
                    let reaction = in_chat(ALICE, STOP, "");
                    sender
                        .try_send(TransportEvent::FollowLeave {
                            subject: Box::new(reaction.subject),
                            transport: TRANSPORT.to_owned(),
                            conversation: reaction.conversation,
                            invitation: Some(id),
                            received_at: reaction.received_at,
                            received: tracing::Span::none(),
                        })
                        .unwrap();
                }
            }
            until_left(&table, &key).await;
            tokio::time::timeout(TIMEOUT, async {
                while !jobs.list(&owner).iter().all(|job| {
                    matches!(
                        job.state,
                        dekopon_process::JobState::Finished {
                            outcome: dekopon_process::JobOutcome::Cancelled,
                            ..
                        }
                    )
                }) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{case}: the stop ended the job"));
            assert_eq!(jobs.list(&owner).len(), 1, "{case}");

            let mut question = in_chat(ALICE, NEXT, "What happened?");
            question.slack_private_follow = false;
            send(&sender, question);
            let next = Exchange::accept(&listener).await;
            assert!(
                matches!(next.request.request, BrokerRequest::Capabilities { .. }),
                "{case}: the stopped turn made another call"
            );
            next.answer(probes("alice")).await;
            finish_gateway(sender, task).await;
            drop(unanswered);
            assert_eq!(driver.replies(), ["Back."], "{case}");
            assert_eq!(models.requests(), 2, "{case}");
            let heard = models.prompt(1).pop().unwrap().1;
            assert!(
                heard.contains("the person stopped job 1"),
                "{case}: {heard}"
            );
            let shares_history = kind == ConversationKind::Thread && !private;
            assert_eq!(
                heard.contains(r#"stopped job 1 ("probe upper --text job")"#),
                shares_history,
                "{case}: {heard}"
            );
        }
    }
}

struct Chat {
    _directory: tempfile::TempDir,
    generation: CurrentGeneration,
    table: Arc<FollowTable>,
    key: String,
    jobs: Arc<crate::jobs::Jobs>,
    gate: crate::session::SessionGate,
    driver: Arc<RecordingDriver>,
    sender: dekopon_concurrency::Sender<TransportEvent, dekopon_concurrency::Refuse>,
    serving: tokio::task::JoinHandle<crate::ServeOutcome>,
    runs: mpsc::UnboundedReceiver<Exchange>,
    broker: tokio::task::JoinHandle<()>,
}

impl Chat {
    async fn followed(models: &Arc<ModelScript>) -> Self {
        let room = native_message(BOB, FIRST, FIRST, "").conversation;
        Self::followed_in(models, "group", &room).await
    }

    async fn followed_in(models: &Arc<ModelScript>, kind: &str, chat: &Conversation) -> Self {
        let directory = temporary();
        let (_, routes) = followed_config(directory.path(), true, kind, "oneShot").await;
        let path = directory.path().join("broker.sock");
        let listener = listen(&path);
        let (forward, runs) = mpsc::unbounded_channel();
        let broker = tokio::spawn(async move {
            loop {
                let mut peer = DescriptorStream::new(listener.accept().await.unwrap().0);
                let (request, _descriptors) =
                    peer.read_frame(FrameLimits::default()).await.unwrap();
                let asked = Exchange { request, peer };
                if matches!(asked.request.request, BrokerRequest::Capabilities { .. }) {
                    asked.answer(probes("bob")).await;
                } else if forward.send(asked).is_err() {
                    return;
                }
            }
        });
        let mut running = Arc::into_inner(runner(served_by(path), Arc::clone(models), 4)).unwrap();
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let key = routes.first_route().follow_key(chat);
        table
            .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
            .unwrap();
        running.follow = Some(Arc::clone(&table));
        let generation = CurrentGeneration::boot(routes, Arc::new(vec!["stop".into()]));
        generation.set_follow(Some(Arc::clone(&table)));
        let jobs = Arc::clone(&running.jobs);
        let gate = running.gate.clone();
        let driver = Arc::new(RecordingDriver::default());
        let (sender, serving) = start_gateway(
            Arc::new(running),
            generation.clone(),
            None,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        );
        Self {
            _directory: directory,
            generation,
            table,
            key,
            jobs,
            gate,
            driver,
            sender,
            serving,
            runs,
            broker,
        }
    }

    fn say_followed(&self, user: &str, ts: &str, text: &str) {
        send(
            &self.sender,
            untagged(native_message(user, ts, FIRST, text)),
        );
    }

    async fn next_run(&mut self) -> Exchange {
        tokio::time::timeout(TIMEOUT, self.runs.recv())
            .await
            .expect("a script called the broker")
            .unwrap()
    }

    async fn finish(self) -> Vec<String> {
        finish_gateway(self.sender, self.serving).await;
        self.broker.abort();
        self.driver.replies()
    }
}

async fn until(what: &str, mut reached: impl FnMut() -> bool) {
    tokio::time::timeout(TIMEOUT, async {
        while !reached() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

fn job_state(
    jobs: &crate::jobs::Jobs,
    owner: &crate::jobs::JobOwner,
    id: u64,
) -> dekopon_process::JobState {
    jobs.list(owner)
        .into_iter()
        .find(|job| job.id == dekopon_process::JobId::new(id))
        .expect("the job started")
        .state
}

fn public_thread() -> InboundMessage {
    let mut msg = native_message(BOB, FIRST, FIRST, "Work in the background.");
    msg.conversation.kind = ConversationKind::Thread;
    msg.conversation.id = "c0123abc".to_owned();
    msg.reply = ReplyTarget::Slack {
        channel: "c0123abc".to_owned(),
        thread_ts: Some(FIRST.to_owned()),
    };
    msg
}

async fn retried_stop(
    generation: CurrentGeneration,
    between: Value,
) -> crate::transport::slack::SlackTransport {
    let mut stop = channel_message(BOB, STOP, Some(FIRST), "stop");
    stop.as_object_mut().unwrap().remove("channel_type");
    let socket = spawn_socket_mock(vec![
        events_envelope("lost", stop.clone()),
        events_envelope("between", between),
        events_envelope("redelivered", stop),
    ]);
    let standard = slack_handler(vec![socket.url]);
    let lookups = AtomicUsize::new(0);
    let http = spawn_http_mock(move |path, body| {
        if path == "/api/conversations.info?channel=c0123abc"
            && lookups.fetch_add(1, Ordering::SeqCst) == 0
        {
            json!({"ok": false, "error": "internal_error"})
        } else {
            standard(path, body)
        }
    });
    let mut slack = crate::transport::slack::SlackTransport::new(
        TRANSPORT.to_owned(),
        http.base,
        "xapp-fixture".to_owned(),
        "xoxb-fixture".to_owned(),
    )
    .unwrap()
    .with_generation(generation);
    slack.connect().await.unwrap();
    slack
}

#[tokio::test]
async fn a_redelivered_stop_ends_only_what_its_sender_asked_before_it() {
    for still_followed in [true, false] {
        let models = ModelScript::new([
            script_call("probe upper --text old &"),
            answer("Started."),
            script_call("probe upper --text new & probe upper --text question"),
            answer("Your answer."),
        ]);
        let first = public_thread();
        let owner = crate::jobs::JobOwner::of(&first);
        let mut chat = Chat::followed_in(&models, "channel", &first.conversation).await;
        let id = invitation(&chat.table, &chat.key);
        send(&chat.sender, untagged(first));
        quiet(&chat.gate).await;
        let _old = chat.next_run().await;
        until("the first turn answered", || {
            chat.driver.replies() == ["Started."]
        })
        .await;
        if !still_followed {
            assert!(chat.table.suspend_invitation(&chat.key, id));
            chat.table.finish_group_stop(&chat.key, id).unwrap();
        }

        let mut slack = retried_stop(
            chat.generation.clone(),
            channel_message(BOB, NEXT, Some(FIRST), "<@u0botbot> Something new."),
        )
        .await;
        let question = next_message(&mut slack).await;
        assert_eq!(question.message_id, MessageId::Native(NEXT.to_owned()));
        send(&chat.sender, question);
        let asked = [chat.next_run().await, chat.next_run().await];
        let stop = next_message(&mut slack).await;
        assert_eq!(stop.message_id, MessageId::Native(STOP.to_owned()));
        send(&chat.sender, stop);
        until("the late stop ended the older job", || {
            matches!(
                job_state(&chat.jobs, &owner, 1),
                dekopon_process::JobState::Finished {
                    outcome: dekopon_process::JobOutcome::Cancelled,
                    ..
                }
            )
        })
        .await;
        until_left(&chat.table, &chat.key).await;

        let mut job = None;
        for run in asked {
            if format!("{:?}", run.request.request).contains("question") {
                run.answer_upper("question").await;
            } else {
                job = Some(run);
            }
        }
        until("the new question was answered", || {
            chat.driver.replies().contains(&"Your answer.".to_owned())
        })
        .await;
        assert!(
            matches!(
                job_state(&chat.jobs, &owner, 2),
                dekopon_process::JobState::Running { .. }
            ),
            "still followed: {still_followed}"
        );
        drop(job);
        chat.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_redelivered_stop_ends_the_turn_of_a_job_asked_for_before_it() {
    let models = ModelScript::new([
        script_call("probe upper --text old &"),
        answer("Started."),
        script_call("probe upper --text report"),
    ]);
    let first = public_thread();
    let mut chat = Chat::followed_in(&models, "channel", &first.conversation).await;
    let id = invitation(&chat.table, &chat.key);
    assert!(chat.table.suspend_invitation(&chat.key, id));
    chat.table.finish_group_stop(&chat.key, id).unwrap();
    send(&chat.sender, first);
    let old = chat.next_run().await;
    until("the first turn answered", || {
        chat.driver.replies() == ["Started."]
    })
    .await;

    let mut other_thread = channel_message(CAROL, NEXT, Some(NEXT), "<@u0botbot> hello");
    other_thread["thread_ts"] = json!(SECOND);
    let mut slack = retried_stop(chat.generation.clone(), other_thread).await;
    next_message(&mut slack).await;
    old.answer_upper("old").await;
    let _report = chat.next_run().await;
    let stop = next_message(&mut slack).await;
    send(&chat.sender, stop);
    until("the late stop ended the report's turn", || {
        chat.driver.replies()
            == [
                "Started.",
                "Stopped. Anything I already did was not undone.",
            ]
    })
    .await;
    assert_eq!(models.requests(), 3);
    chat.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_ends_the_job_a_finished_jobs_own_turn_started() {
    let models = ModelScript::new([
        script_call("probe upper --text first &"),
        answer("Started."),
        script_call("sleep 3600 &"),
        answer("Went on."),
    ]);
    let mut chat = Chat::followed(&models).await;
    let owner = crate::jobs::JobOwner::of(&native_message(BOB, FIRST, FIRST, ""));
    chat.say_followed(BOB, FIRST, "Work in the background.");
    let first = chat.next_run().await;
    until("the first turn answered", || {
        chat.driver.replies() == ["Started."]
    })
    .await;
    first.answer_upper("first").await;
    until("the finished job's turn answered", || {
        chat.driver.replies() == ["Started.", "Went on."]
    })
    .await;
    assert!(matches!(
        job_state(&chat.jobs, &owner, 2),
        dekopon_process::JobState::Running { .. }
    ));
    chat.say_followed(ALICE, STOP, "stop");
    until("the stop ended the second job", || {
        matches!(
            job_state(&chat.jobs, &owner, 2),
            dekopon_process::JobState::Finished {
                outcome: dekopon_process::JobOutcome::Cancelled,
                ..
            }
        )
    })
    .await;
    assert_eq!(chat.finish().await, ["Started.", "Went on."]);
    assert_eq!(models.requests(), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finished_job_that_waited_behind_another_turn_starts_nothing_after_the_stop() {
    let models = ModelScript::new([
        script_call("probe upper --text job &"),
        answer("Started."),
        script_call("probe upper --text mine"),
        answer("Your answer."),
    ]);
    let mut chat = Chat::followed(&models).await;
    chat.say_followed(BOB, FIRST, "Work in the background.");
    let job = chat.next_run().await;
    until("the first turn answered", || {
        chat.driver.replies() == ["Started."]
    })
    .await;
    let asked = native_message(ALICE, SECOND, FIRST, "A question of my own.");
    send(&chat.sender, asked.clone());
    let mine = chat.next_run().await;
    job.answer_upper("job").await;
    until("the finished job waits behind the question", || {
        chat.gate.has_waiting(&asked)
    })
    .await;
    chat.say_followed(CAROL, STOP, "stop");
    until_left(&chat.table, &chat.key).await;
    mine.answer_upper("mine").await;
    assert_eq!(chat.finish().await, ["Started.", "Your answer."]);
    assert_eq!(models.requests(), 4);
}

async fn report_runner(
    config: &crate::ResolvedConfig,
    routes: &RoutingTable,
    broker: ResolvedBroker,
    models: Arc<dyn ModelFactory>,
) -> Arc<SessionRunner> {
    let (store, _, restored) = crate::acquire_store(config, routes).await.unwrap();
    let (offers, _) = crate::wake::WakeStore::restored(
        store.as_ref(),
        restored.wakes,
        restored.reserved,
        restored.jobs,
        config.wakes.as_ref().unwrap().bounds,
    );
    let journal = &config.journal.as_ref().unwrap().dir;
    let mut runner = Arc::into_inner(journaled_runner(broker, models, journal)).unwrap();
    runner.follow = Some(Arc::new(FollowTable::restored(
        store,
        restored.follows,
        SystemTime::now(),
    )));
    runner.running = crate::session::Folder::new(offers.durable_for_test().cloned());
    runner.jobs = Arc::new(
        crate::jobs::Jobs::new(4, Arc::clone(&runner.thread_owner))
            .with_folder(Arc::clone(&runner.running), offers.reserved_job_ids())
            .with_ended_jobs(offers),
    );
    Arc::new(runner)
}

#[derive(Clone, Copy)]
enum ReportStop {
    Word(&'static str),
    ThumbsDown,
    SettleBeforeWithdrawal,
}

async fn settle_before_withdrawal(running: &SessionRunner, key: &str, id: u64) {
    let table = running.follow.as_ref().unwrap();
    let request = crate::transport::CancelRequest::of(&native_message(ALICE, STOP, FIRST, "stop"));
    assert!(table.suspend_invitation(key, id));
    running.gate.cancel_invitation(key, id, &request);
    until("the cancelled report settled before withdrawal", || {
        running.gate.activity().running == 0
    })
    .await;
    running.jobs.cancel_invitation(key, id, &request);
    table.finish_group_stop(key, id).unwrap();
}

async fn restart_during_report(stopper: Option<ReportStop>) {
    let directory = temporary();
    let dir = directory.path();
    let (kind, route_kind) = match stopper {
        Some(ReportStop::ThumbsDown) => (ConversationKind::Thread, "channel"),
        Some(ReportStop::Word(_) | ReportStop::SettleBeforeWithdrawal) | None => {
            (ConversationKind::GroupDirectMessage, "group")
        }
    };
    let (config, routes) = followed_config(dir, true, route_kind, "persistent").await;
    let open = |broker, models| report_runner(&config, &routes, broker, models);
    let serve = |runner: &Arc<SessionRunner>, driver: &Arc<RecordingDriver>| {
        start_gateway(
            Arc::clone(runner),
            CurrentGeneration::boot(Arc::clone(&routes), Arc::new(vec!["stop".into()])),
            None,
            Arc::clone(driver) as Arc<dyn ChatDriver>,
        )
    };
    let mut lead = native_message(BOB, FIRST, FIRST, "Run a job.");
    lead.conversation.kind = kind;
    lead.slack_room_text = Some(crate::transport::SlackRoomText::Authored(lead.text.clone()));
    let route = routes.first_route();
    let key = route.follow_key(&lead.conversation);
    let stored = || running_rows(&dir.join("state")).contains_key("job-1.jsonl");
    let mut other = native_message(CAROL, SECOND, SECOND, "Separate job.");
    other.conversation.kind = kind;
    let owner = crate::jobs::JobOwner::of(&other);
    {
        let path = dir.join("first.sock");
        let listener = listen(&path);
        let model = InterruptibleModel::at_request(
            [script_call("probe upper --text job &"), answer("Started.")],
            3,
        );
        let running = open(served_by(path), Arc::new(Arc::clone(&model))).await;
        let table = running.follow.as_ref().unwrap();
        table
            .stay_and_write(&key, FollowHome::Retained, SystemTime::now())
            .unwrap();
        let id = invitation(table, &key);
        let driver = Arc::new(RecordingDriver::default());
        let (sender, task) = serve(&running, &driver);
        send(&sender, untagged(lead.clone()));
        for _ in 0..2 {
            Exchange::accept(&listener)
                .await
                .answer(probes("bob"))
                .await;
        }
        let job = Exchange::accept(&listener).await;
        until("the starting turn answered", || {
            driver.replies() == ["Started."]
        })
        .await;
        job.answer_upper("job").await;
        Exchange::accept(&listener)
            .await
            .answer(probes("bob"))
            .await;
        model.wait_until_entered().await;
        let heard = model.prompt(2).pop().unwrap().1;
        assert!(heard.contains("[gateway: job 1 finished"), "{heard}");
        assert!(stored());
        if let Some(stop) = stopper {
            let separate = running
                .jobs
                .admit(
                    (owner.clone(), other.received_at.into_std()),
                    crate::wake::Anchor::for_job(&other, route).unwrap(),
                    None,
                    Arc::from("echo separate"),
                    &running.shell_threads,
                )
                .unwrap();
            drop(separate);
            Exchange::accept(&listener)
                .await
                .answer(ResponseEnvelope::session_refused(
                    &dekopon_broker_protocol::SessionRefusal::Other,
                ))
                .await;
            until("the separate report awaits another offer", || {
                running.offers().unwrap().next_at().is_some()
            })
            .await;
            match stop {
                ReportStop::Word(user) => {
                    send(&sender, untagged(native_message(user, STOP, FIRST, "stop")));
                }
                ReportStop::ThumbsDown => sender
                    .try_send(TransportEvent::FollowLeave {
                        subject: Box::new(native_message(ALICE, STOP, FIRST, "").subject),
                        transport: TRANSPORT.to_owned(),
                        conversation: lead.conversation,
                        invitation: Some(id),
                        received_at: tokio::time::Instant::now(),
                        received: tracing::Span::none(),
                    })
                    .unwrap(),
                ReportStop::SettleBeforeWithdrawal => {
                    settle_before_withdrawal(&running, &key, id).await;
                }
            }
            until_left(table, &key).await;
            until("the stop interrupted the report", || {
                model.interrupted.load(Ordering::SeqCst) == 1
            })
            .await;
            assert!(!stored());
        } else {
            assert!(running.gate.stop_for_shutdown().is_empty());
        }
        finish_gateway(sender, task).await;
        assert_eq!(model.interrupted.load(Ordering::SeqCst), 1);
        assert_eq!(stored(), stopper.is_none());
    }

    let expected = if stopper.is_some() { "carol" } else { "bob" };
    let (broker, requests) = stub_broker(dir, vec![probes(expected), probes("bob")]).await;
    let models = ModelScript::new([answer("Recovered."), answer("Unexpected.")]);
    let running = open(broker, Arc::new(Arc::clone(&models))).await;
    let driver = Arc::new(RecordingDriver::default());
    let (sender, task) = serve(&running, &driver);
    until("the outstanding report was answered", || {
        !driver.replies().is_empty()
    })
    .await;
    finish_gateway(sender, task).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(models.requests(), 1);
    assert_eq!(driver.replies(), ["Recovered."]);
    let heard = models.prompt(0).pop().unwrap().1;
    assert_eq!(
        heard.contains("job 1, ended before that"),
        stopper.is_none(),
        "{heard}"
    );
    if stopper.is_some() {
        assert!(heard.contains("job 2, ended before that"), "{heard}");
        assert!(matches!(
            running.jobs.result(&owner, dekopon_process::JobId::new(2), None),
            Ok(dekopon_shell::JobRead::Recovered { script, .. }) if &*script == "echo separate"
        ));
    }
}

#[tokio::test]
async fn a_room_stop_retires_only_the_interrupted_report_across_restart() {
    restart_during_report(Some(ReportStop::Word(ALICE))).await;
}

#[tokio::test]
async fn a_stopped_report_that_settles_before_withdrawal_stays_gone_after_restart() {
    restart_during_report(Some(ReportStop::SettleBeforeWithdrawal)).await;
}

#[tokio::test]
async fn the_owners_room_stop_retires_the_interrupted_report_across_restart() {
    restart_during_report(Some(ReportStop::Word(BOB))).await;
}

#[tokio::test]
async fn a_private_thread_thumbs_down_retires_the_interrupted_report_across_restart() {
    restart_during_report(Some(ReportStop::ThumbsDown)).await;
}

#[tokio::test]
async fn an_unstopped_report_returns_on_restart_before_the_first_response() {
    restart_during_report(None).await;
}

#[tokio::test]
async fn whoever_speaks_next_in_a_followed_chat_hears_once_of_the_report_its_stop_dropped() {
    let readable = "`jobs --result 1` shows the result.";
    let kept = "Its result is kept for the person who started it, where they started it.";
    for (kind, stopper, speaker, result) in [
        (ConversationKind::GroupDirectMessage, ALICE, BOB, readable),
        (ConversationKind::GroupDirectMessage, CAROL, ALICE, kept),
        (ConversationKind::Thread, ALICE, ALICE, kept),
        (ConversationKind::Thread, BOB, ALICE, kept),
        (ConversationKind::Thread, BOB, BOB, readable),
    ] {
        let case = format!("{kind:?}, {stopper} stops, {speaker} speaks next");
        let in_chat = |user, ts, text| {
            let mut msg = if kind == ConversationKind::Thread {
                public_thread()
            } else {
                native_message(BOB, FIRST, FIRST, "")
            };
            let said = native_message(user, ts, FIRST, text);
            msg.subject = said.subject;
            msg.message_id = said.message_id;
            msg.text = said.text;
            msg
        };
        let models = ModelScript::new([
            script_call("probe upper --text job & probe upper --text turn"),
            answer("Back."),
            answer("Again."),
        ]);
        let lead = in_chat(BOB, FIRST, "Work here and in the background.");
        let route_kind = if kind == ConversationKind::Thread {
            "channel"
        } else {
            "group"
        };
        let mut chat = Chat::followed_in(&models, route_kind, &lead.conversation).await;
        send(&chat.sender, untagged(lead.clone()));
        if kind == ConversationKind::Thread {
            quiet(&chat.gate).await;
        }
        let mut turn = None;
        for run in [chat.next_run().await, chat.next_run().await] {
            if format!("{:?}", run.request.request).contains("turn") {
                turn = Some(run);
            } else {
                run.answer_upper("job").await;
            }
        }
        until("the finished job waits behind the turn", || {
            chat.gate.has_waiting(&lead)
        })
        .await;
        send(&chat.sender, untagged(in_chat(stopper, STOP, "stop")));
        until_left(&chat.table, &chat.key).await;
        drop(turn);
        send(&chat.sender, in_chat(speaker, NEXT, "What happened?"));
        until("the next speaker is answered", || {
            chat.driver.replies().contains(&"Back.".to_owned())
        })
        .await;
        send(&chat.sender, in_chat(speaker, LATER, "And now?"));
        until("the speaker is answered again", || {
            chat.driver.replies().contains(&"Again.".to_owned())
        })
        .await;
        chat.finish().await;
        let heard = models.prompt(1).pop().unwrap().1;
        let told = format!(
            "[gateway: job 1 had already ended when the person said stop, and the stop dropped its report. {result}]"
        );
        assert_eq!(heard.matches(&told).count(), 1, "{case}: {heard}");
        assert!(!heard.contains("the person stopped job"), "{case}: {heard}");
        let heard = models.prompt(2).pop().unwrap().1;
        assert!(!heard.contains("had already ended"), "{case}: {heard}");
    }
}

#[tokio::test]
async fn an_answered_follow_reports_the_refresh_outcome_after_delivery() {
    enum DuringReply {
        Expire,
        Remove,
        Replace,
        DenyWrite,
        Keep,
    }
    use DuringReply::*;

    for (change, operation, reason) in [
        (Expire, "refused", Some("inactive")),
        (Remove, "refused", Some("inactive")),
        (Replace, "refused", Some("inactive")),
        (DenyWrite, "refused", Some("persistence")),
        (Keep, "refreshed", None),
    ] {
        let dir = temporary();
        let (_, routes) = room_config(dir.path(), false).await;
        let route = routes.first_route().clone();
        let folder = route.path.to_string();
        let (broker, _requests) = stub_broker(dir.path(), principal_listings(&["bob"])).await;
        let models = ModelScript::new([answer("Done.")]);
        let mut runner = Arc::into_inner(runner(broker, models, 4)).unwrap();
        let store = durable_store(dir.path());
        let now = SystemTime::now();
        let table = Arc::new(FollowTable::restored(Some(Arc::clone(&store)), vec![], now));
        runner.follow = Some(Arc::clone(&table));
        let msg = native_message(BOB, FIRST, FIRST, "Ready?");
        let key = route.follow_key(&msg.conversation);
        let home = follow_home(&msg);
        let earlier = now - Duration::from_secs(60);
        table.stay_and_write(&key, home.clone(), earlier).unwrap();
        let id = invitation(&table, &key);
        let (msg, end) = follow_dispatch::watched(followed(msg, id));
        let driver = Arc::new(ParkedReplyDriver::default());
        let (capture, _guard) = capture_spans();
        let turn = run_session(
            Arc::new(runner),
            route,
            msg,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        );
        let during_reply = async {
            driver.delivering.notified().await;
            assert_eq!(invitation(&table, &key), id);
            match change {
                Expire => table.lapse_for_test(&key),
                Remove => table.leave(&key).unwrap(),
                Replace => {
                    table.leave(&key).unwrap();
                    table.stay_and_write(&key, home, earlier).unwrap();
                    assert_ne!(invitation(&table, &key), id);
                }
                DenyWrite => store.deny_writes_for_test(true),
                Keep => {}
            }
            let ticket = table.ticket(&key, SystemTime::now());
            driver.release.notify_one();
            ticket
        };
        let ((), before) =
            tokio::time::timeout(TIMEOUT, async { tokio::join!(turn, during_reply) })
                .await
                .unwrap();
        assert_eq!(driver.delivered(), ["Done."]);
        assert_eq!(
            end.await.unwrap().outcome,
            crate::session::MessageOutcome::Answered
        );
        let after = table.ticket(&key, SystemTime::now());
        match change {
            Expire => assert_eq!(after, FollowTicket::Lapsed),
            Replace => assert_eq!(after, before),
            Remove | DenyWrite => assert_eq!(after, FollowTicket::Absent),
            Keep => {
                let FollowTicket::Active { until_ms, .. } = before else {
                    panic!("expected a live ticket");
                };
                let old_deadline = SystemTime::UNIX_EPOCH + Duration::from_millis(until_ms);
                assert_eq!(table.ticket(&key, old_deadline).invitation(), Some(id));
            }
        }
        let events = capture.events_where("dekopon_gatewayd", &[("audit.event", "gateway.follow")]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].field("folder"), Some(folder.as_str()));
        assert_eq!(events[0].field("operation"), Some(operation));
        assert_eq!(events[0].field("reason"), reason);
    }
}

#[tokio::test]
async fn an_agent_leaves_a_room_only_once_its_farewell_is_delivered() {
    struct Farewell {
        table: Arc<FollowTable>,
        key: String,
        deliver: bool,
    }
    #[async_trait]
    impl ChatDriver for Farewell {
        fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
            RecordingDriver::default().attachments_per_reply()
        }

        async fn reply(&self, _: &ReplyTarget, reply: OutboundReply) -> Result<(), TransportError> {
            assert!(matches!(
                self.table.ticket(&self.key, SystemTime::now()),
                FollowTicket::Active { .. }
            ));
            if self.deliver {
                assert_eq!(reply.text, "Farewell.");
                Ok(())
            } else {
                Err(TransportError::Response)
            }
        }
    }
    for (home, deliver) in [
        (FollowHome::Retained, true),
        (FollowHome::Retained, false),
        (FollowHome::Memory, true),
        (FollowHome::Memory, false),
    ] {
        let dir = temporary();
        let (_, routes) = room_config(dir.path(), false).await;
        let route = routes.first_route().clone();
        let (broker, _requests) = stub_broker(
            dir.path(),
            vec![
                ResponseEnvelope::chat_capabilities(
                    vec![capability(LEAVE)],
                    vec!["follow".into()],
                    BTreeMap::new(),
                    Some("bob".parse().unwrap()),
                ),
                invoked(LEAVE, json!({})),
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            ],
        )
        .await;
        let models = ModelScript::new([script_call("follow leave"), answer("Farewell.")]);
        let mut runner = Arc::into_inner(runner(broker, models, 4)).unwrap();
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let msg = native_message(BOB, FIRST, FIRST, "leave");
        let key = route.follow_key(&msg.conversation);
        table.stay_and_write(&key, home, SystemTime::now()).unwrap();
        let id = invitation(&table, &key);
        let signal = table.running_invitation(key.clone(), id).unwrap().signal;
        runner.follow = Some(Arc::clone(&table));
        let driver = Arc::new(Farewell {
            table: Arc::clone(&table),
            key: key.clone(),
            deliver,
        });
        tokio::time::timeout(
            TIMEOUT,
            run_session(
                Arc::new(runner),
                route,
                followed(msg, id),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            ),
        )
        .await
        .unwrap();
        assert_eq!(signal.is_cancelled(), deliver);
        assert_eq!(
            table.ticket(&key, SystemTime::now()).invitation(),
            (!deliver).then_some(id)
        );
    }
}

fn served_by(socket_path: PathBuf) -> ResolvedBroker {
    ResolvedBroker {
        socket_path,
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    }
}

fn listen(path: &Path) -> UnixListener {
    let listener = UnixListener::bind(path).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    listener
}

async fn until_left(table: &FollowTable, key: &str) {
    tokio::time::timeout(TIMEOUT, async {
        while table.ticket(key, SystemTime::now()) != FollowTicket::Absent {
            tokio::task::yield_now().await;
        }
        table.wait_for_group_stop(key).await;
    })
    .await
    .expect("the agent left the chat");
}

fn send(
    sender: &dekopon_concurrency::Sender<TransportEvent, dekopon_concurrency::Refuse>,
    msg: InboundMessage,
) {
    sender
        .try_send(TransportEvent::Message(Box::new(msg)))
        .unwrap();
}

fn start_gateway(
    running: Arc<SessionRunner>,
    generation: CurrentGeneration,
    identity: Option<TransportIdentity>,
    driver: Arc<dyn ChatDriver>,
) -> (
    dekopon_concurrency::Sender<TransportEvent, dekopon_concurrency::Refuse>,
    tokio::task::JoinHandle<crate::ServeOutcome>,
) {
    let cut = crate::session::Start {
        assets: &running.assets,
        histories: &crate::children::Histories::default(),
        folder: &running.running,
        journal: running.journal.as_deref(),
        follow: running.follow.as_ref(),
        routes: &generation.load().routes,
        now: SystemTime::now(),
    }
    .recover(&BTreeMap::new())
    .unwrap();
    let gateway = Gateway::serving(
        running,
        generation,
        Arc::new(
            identity
                .into_iter()
                .map(|identity| (TRANSPORT.to_owned(), identity))
                .collect(),
        ),
        Arc::new(BTreeMap::from([(TRANSPORT.to_owned(), driver)])),
    )
    .with_cut_turns(cut);
    let (sender, receiver) = dekopon_concurrency::Queue::refusing("gateway.inbound", 8);
    let task = tokio::spawn(gateway.serve(receiver, std::future::pending(), TIMEOUT));
    (sender, task)
}

async fn finish_gateway(
    sender: dekopon_concurrency::Sender<TransportEvent, dekopon_concurrency::Refuse>,
    task: tokio::task::JoinHandle<crate::ServeOutcome>,
) {
    drop(sender);
    assert!(matches!(
        tokio::time::timeout(TIMEOUT, task).await.unwrap().unwrap(),
        crate::ServeOutcome::TransportsLost
    ));
}

struct Exchange {
    request: RequestEnvelope,
    peer: DescriptorStream,
}

impl Exchange {
    async fn accept(listener: &UnixListener) -> Self {
        tokio::time::timeout(TIMEOUT, async {
            let mut peer = DescriptorStream::new(listener.accept().await.unwrap().0);
            let (request, _descriptors) = peer.read_frame(FrameLimits::default()).await.unwrap();
            Self { request, peer }
        })
        .await
        .expect("the gateway contacted the broker")
    }

    async fn answer(mut self, reply: ResponseEnvelope) {
        self.peer
            .write_frame(&reply, &[], FrameLimits::default())
            .await
            .unwrap();
    }

    async fn answer_upper(mut self, text: &str) {
        let mut replies = VecDeque::from([
            (upper_proposal(text), Vec::new()),
            (
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
                Vec::new(),
            ),
        ]);
        let (reply, _) =
            dekopon_test_support::next_broker_reply(&self.request, &mut replies).unwrap();
        self.peer
            .write_frame(&reply, &[], FrameLimits::default())
            .await
            .unwrap();
    }
}

fn probes(who: &str) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        vec![capability("cli-probe.upper")],
        vec!["probe".into()],
        BTreeMap::new(),
        Some(who.parse().unwrap()),
    )
}

fn listing(who: &str, capabilities: Vec<AvailableCapability>) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        capabilities,
        Vec::new(),
        BTreeMap::new(),
        Some(who.parse().unwrap()),
    )
}

#[tokio::test]
async fn a_pending_group_stop_cannot_cancel_a_reinvitation_after_expiry() {
    let directory = temporary();
    let (_, routes) = room_config(directory.path(), false).await;
    let path = directory.path().join("broker.sock");
    let listener = listen(&path);
    let models = ModelScript::new([answer("Followed.")]);
    let driver = Arc::new(RecordingDriver::default());
    let mut running = Arc::into_inner(runner(served_by(path), models, 1)).unwrap();
    let now = SystemTime::now();
    let table = Arc::new(FollowTable::restored(None, Vec::new(), now));
    let first = native_message(BOB, FIRST, FIRST, "After a new invitation.");
    let key = routes.first_route().follow_key(&first.conversation);
    table.stay_and_write(&key, FollowHome::Memory, now).unwrap();
    let old = invitation(&table, &key);
    let stop = untagged(native_message(ALICE, STOP, FIRST, "stop"));
    let later = now + Duration::from_secs(25 * 60 * 60);
    table
        .stay_and_write(&key, FollowHome::Memory, later)
        .unwrap();
    let new = invitation(&table, &key);
    assert_ne!(old, new);
    running.follow = Some(Arc::clone(&table));
    let (sender, task) = start_gateway(
        Arc::new(running),
        CurrentGeneration::boot(routes, Arc::new(vec!["stop".into()])),
        None,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    );
    send(&sender, stop);
    send(&sender, untagged(first));
    Exchange::accept(&listener)
        .await
        .answer(listing("bob", vec![capability("cli-probe.upper")]))
        .await;
    finish_gateway(sender, task).await;
    assert_eq!(invitation(&table, &key), new);
    assert_eq!(driver.replies(), ["Followed."]);
}

fn group_event(user: &str, ts: &str, root: Option<&str>, text: &str) -> Value {
    let mut event = channel_message(user, ts, root, text);
    event["channel"] = json!(ROOM);
    event["channel_type"] = json!("mpim");
    event
}

#[tokio::test]
async fn a_public_threads_redelivered_stop_cannot_end_a_newer_invitation() {
    const PUBLIC: &str = "c0123abc";
    let directory = temporary();
    let (_, routes) = followed_config(directory.path(), false, "channel", "persistent").await;
    let mut thread = native_message(ALICE, FIRST, FIRST, "");
    thread.conversation.kind = ConversationKind::Thread;
    thread.conversation.id = PUBLIC.to_owned();
    let key = routes.first_route().follow_key(&thread.conversation);
    for said in [Said::Word("stop"), Said::Word("mute"), Said::ThumbsDown] {
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let invite = || {
            table
                .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
                .unwrap();
            invitation(&table, &key)
        };
        let old = invite();
        let generation =
            CurrentGeneration::boot(Arc::clone(&routes), Arc::new(vec!["stop".into()]));
        generation.set_follow(Some(Arc::clone(&table)));
        let event = |ts: &str| match said {
            Said::Word(word) => {
                let mut event = channel_message(BOB, ts, Some(FIRST), word);
                event.as_object_mut().unwrap().remove("channel_type");
                event
            }
            Said::ThumbsDown => json!({
                "type": "reaction_added", "user": BOB, "item_user": BOT_USER, "reaction": "-1",
                "event_ts": ts, "item": {"type": "message", "channel": PUBLIC, "ts": SECOND}
            }),
        };
        let mut other_thread = channel_message(BOB, NEXT, Some(NEXT), "<@u0botbot> hello");
        other_thread["thread_ts"] = json!(SECOND);
        let frames = vec![
            events_envelope("lost", event(STOP)),
            events_envelope("received", other_thread),
            events_envelope("redelivered", event(STOP)),
            events_envelope("new", event("1700000000.000005")),
        ];
        let socket = spawn_socket_mock(frames);
        let standard = slack_handler(vec![socket.url]);
        let lookups = AtomicUsize::new(0);
        let http = spawn_http_mock(move |path, body| {
            let lost = || lookups.fetch_add(1, Ordering::SeqCst) == 0;
            match path {
                "/api/conversations.info?channel=c0123abc"
                | "/api/reactions.get?channel=c0123abc&timestamp=1700000000.000002"
                    if lost() =>
                {
                    json!({"ok": false, "error": "internal_error"})
                }
                "/api/reactions.get?channel=c0123abc&timestamp=1700000000.000002" => {
                    json!({"ok": true, "type": "message", "channel": PUBLIC,
                    "message": {"user": BOT_USER, "ts": SECOND, "thread_ts": FIRST}})
                }
                _ => standard(path, body),
            }
        });
        let mut slack = crate::transport::slack::SlackTransport::new(
            TRANSPORT.to_owned(),
            http.base,
            "xapp-fixture".to_owned(),
            "xoxb-fixture".to_owned(),
        )
        .unwrap()
        .with_generation(generation.clone());
        slack.connect().await.unwrap();
        let other = next_message(&mut slack).await;
        assert_eq!(other.message_id, MessageId::Native(NEXT.to_owned()));

        assert!(table.suspend_invitation(&key, old));
        table.finish_group_stop(&key, old).unwrap();
        let new = invite();
        assert_ne!(new, old);
        let (broker, _requests) = stub_broker(temporary().path(), Vec::new()).await;
        let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
        running.follow = Some(Arc::clone(&table));
        let gate = running.gate.clone();
        let gateway = Gateway::serving(
            Arc::new(running),
            generation,
            Arc::default(),
            Arc::default(),
        );
        let mut sessions = tokio::task::JoinSet::new();
        for left in [Some(new), None] {
            let event = tokio::time::timeout(TIMEOUT, slack.next())
                .await
                .unwrap()
                .unwrap();
            match event {
                TransportEvent::Message(stop) => gateway.dispatch(&mut sessions, *stop),
                TransportEvent::FollowLeave {
                    transport,
                    conversation,
                    subject,
                    invitation,
                    received_at,
                    ..
                } => gateway.thumbs_down(
                    &mut sessions,
                    (&transport, &conversation, &subject),
                    invitation,
                    received_at,
                ),
                TransportEvent::Connected { .. }
                | TransportEvent::Catchup { .. }
                | TransportEvent::LateForward(_)
                | TransportEvent::Delivery(..)
                | TransportEvent::CancelRequested(_)
                | TransportEvent::Probe(_)
                | TransportEvent::Question(_) => panic!("{said:?}: neither a stop nor a reaction"),
            }
            assert_eq!(
                table.ticket(&key, SystemTime::now()).invitation(),
                left,
                "{said:?}"
            );
            assert_eq!(
                gate.untagged_for_test(),
                0,
                "{said:?}: a stop is not chatter for the new invitation"
            );
        }
        while let Some(saved) = sessions.join_next().await {
            saved.unwrap();
        }
    }
}

async fn slack_events(
    generation: CurrentGeneration,
    frames: Vec<Value>,
) -> (crate::transport::slack::SlackTransport, TransportIdentity) {
    let socket = spawn_socket_mock(frames);
    let standard = slack_handler(vec![socket.url]);
    let http = spawn_http_mock(move |path, body| match path {
        "/api/conversations.info?channel=g0123abc" => {
            json!({"ok": true, "channel": {"id": ROOM, "is_group": true, "is_private": true}})
        }
        "/api/reactions.get?channel=g0123abc&timestamp=1700000000.000004" => {
            json!({"ok": true, "type": "message", "channel": ROOM,
            "message": {"user": BOT_USER, "ts": NEXT, "thread_ts": SECOND}})
        }
        _ => standard(path, body),
    });
    let mut transport = crate::transport::slack::SlackTransport::new(
        TRANSPORT.to_owned(),
        http.base,
        "xapp-fixture".to_owned(),
        "xoxb-fixture".to_owned(),
    )
    .unwrap()
    .with_generation(generation);
    let identity = transport.connect().await.unwrap();
    (transport, identity)
}

#[tokio::test]
async fn a_bare_room_stop_cancels_its_senders_explicit_turn_with_or_without_an_invitation() {
    for invited in [false, true] {
        let directory = temporary();
        let (_, routes) = room_config(directory.path(), false).await;
        let route = routes.first_route();
        let path = directory.path().join("broker.sock");
        let listener = listen(&path);
        let broker = ResolvedBroker {
            socket_path: path,
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        };
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let explicit = native_message(ALICE, FIRST, FIRST, "own explicit turn");
        let key = route.follow_key(&explicit.conversation);
        if invited {
            table
                .stay_and_write(&key, FollowHome::Retained, SystemTime::now())
                .unwrap();
        }
        let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
        running.follow = Some(Arc::clone(&table));
        let crate::session::Admit::Admitted(admission, _, _) = running.gate.admit(
            route,
            explicit,
            crate::collection::Dispositions::new(Vec::new()),
        ) else {
            panic!("explicit turn must start");
        };
        let generation =
            CurrentGeneration::boot(Arc::clone(&routes), Arc::new(vec!["stop".into()]));
        generation.set_follow(Some(Arc::clone(&table)));
        let (mut slack, identity) = slack_events(
            generation.clone(),
            vec![events_envelope(
                "own-stop",
                group_event(ALICE, STOP, Some(FIRST), "stop"),
            )],
        )
        .await;
        let msg = tokio::time::timeout(TIMEOUT, next_message(&mut slack))
            .await
            .expect("bare stop reaches dispatch");
        assert_eq!(msg.message_id, MessageId::Native(STOP.to_owned()));
        assert_eq!(msg.addressed, Some(false));
        let (sender, task) = start_gateway(
            Arc::new(running),
            generation,
            Some(identity),
            Arc::new(RecordingDriver::default()),
        );
        send(&sender, msg);
        tokio::time::timeout(TIMEOUT, admission.cancellation().cancelled())
            .await
            .expect("a sender can cancel their explicit turn");
        finish_gateway(sender, task).await;
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
        let next = listener.accept();
        tokio::pin!(next);
        assert!(futures_util::poll!(next.as_mut()).is_pending());
    }
}

#[tokio::test]
async fn private_thread_follow_keeps_neighbor_quiet_and_explicit_turn_native() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"] = json!({"/slack/fixture-slack/channel": doc["routes"]["/fauxlack/dev/dm"]});
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode", "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"memory": {"path": directory.path().join("journal")},
        "assets": {"path": directory.path().join("assets")},
        "durable": {"path": directory.path().join("state").join("state.sqlite")}});
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let mut thread = native_message(ALICE, FIRST, FIRST, "invite");
    thread.conversation.kind = ConversationKind::Thread;
    let key = routes.first_route().follow_key(&thread.conversation);
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    table
        .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    generation.set_follow(Some(Arc::clone(&table)));
    let (broker, _requests) = stub_broker(directory.path(), Vec::new()).await;
    let mut running = Arc::into_inner(runner(broker, ModelScript::forbidden(), 1)).unwrap();
    running.follow = Some(Arc::clone(&table));
    let gate = running.gate.clone();
    let _held = gate
        .admit_probe(("other".to_owned(), "other".to_owned()))
        .expect("the only place is free");
    let gateway = Gateway::serving(
        Arc::new(running),
        generation.clone(),
        Arc::default(),
        Arc::new(BTreeMap::from([(
            TRANSPORT.to_owned(),
            Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
        )])),
    );
    let mut sessions = tokio::task::JoinSet::new();
    let event = |user, ts, root, text| {
        let mut event = group_event(user, ts, Some(root), text);
        event["channel_type"] = json!("group");
        event
    };
    let mut lookup = event(BOB, SECOND, FIRST, "hello");
    lookup.as_object_mut().unwrap().remove("channel_type");
    let (mut slack, _) = slack_events(
        generation,
        vec![
            events_envelope("follow", lookup),
            events_envelope("neighbor", event(BOB, STOP, STOP, "quiet")),
            events_envelope("explicit", event(BOB, NEXT, FIRST, "<@u0botbot> hello")),
            events_envelope(
                "reaction",
                json!({
                    "type": "reaction_added", "user": BOB, "item_user": BOT_USER, "reaction": "-1",
                    "item": {"type": "message", "channel": ROOM, "ts": NEXT}
                }),
            ),
        ],
    )
    .await;
    let followed = next_message(&mut slack).await;
    assert_eq!(followed.conversation.thread.as_deref(), Some(FIRST));
    gateway.dispatch(&mut sessions, followed);
    assert_eq!(gate.untagged_for_test(), 1);
    let explicit = next_message(&mut slack).await;
    assert!(matches!(explicit.message_id, MessageId::Native(ref id) if id == NEXT));
    assert_eq!(explicit.conversation.thread.as_deref(), Some(FIRST));
    thread.conversation.thread = Some(SECOND.to_owned());
    let second_key = routes.first_route().follow_key(&thread.conversation);
    table
        .stay_and_write(&second_key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    let second = invitation(&table, &second_key);
    let reaction = tokio::time::timeout(TIMEOUT, slack.next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(reaction, TransportEvent::FollowLeave { invitation, conversation, .. }
        if invitation == Some(second) && conversation.thread.as_deref() == Some(SECOND))
    );
}

#[tokio::test]
async fn a_private_root_carries_room_text_but_no_follow_and_a_redelivered_root_no_invitation() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"] = json!({"/slack/fixture-slack": doc["routes"]["/fauxlack/dev/dm"]});
    doc["routes"]["/slack/fixture-slack"]["memory"] = json!({"mode": "persistent"});
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode", "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"memory": {"path": directory.path().join("journal")},
        "assets": {"path": directory.path().join("assets")},
        "durable": {"path": directory.path().join("state").join("state.sqlite")}});
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let mut thread = native_message(ALICE, FIRST, FIRST, "");
    thread.conversation.kind = ConversationKind::Thread;
    let key = routes.first_route().follow_key(&thread.conversation);
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    table
        .stay_and_write(&key, FollowHome::Retained, SystemTime::now())
        .unwrap();
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    generation.set_follow(Some(Arc::clone(&table)));
    let root = |ts, channel_type| {
        let mut event = group_event(ALICE, ts, None, "<@u0botbot> hello");
        event["channel_type"] = json!(channel_type);
        event
    };
    let mut public = root(NEXT, "channel");
    public["channel"] = json!("c0123abc");
    let (mut slack, _) = slack_events(
        generation,
        vec![
            events_envelope("private", root(SECOND, "group")),
            events_envelope("public", public),
            events_envelope("redelivered", root(FIRST, "group")),
        ],
    )
    .await;
    let private = next_message(&mut slack).await;
    assert_eq!(private.conversation.kind, ConversationKind::Channel);
    assert!(!private.slack_private_follow);
    assert!(private.slack_room_text.is_some());
    let public = next_message(&mut slack).await;
    assert!(!public.slack_private_follow);
    assert!(public.slack_room_text.is_none());
    let redelivered = next_message(&mut slack).await;
    assert_eq!(redelivered.conversation.thread.as_deref(), Some(FIRST));
    assert!(!redelivered.slack_private_follow);
    assert!(matches!(redelivered.message_id, MessageId::Native(ref id) if id == FIRST));
}

async fn invite_restart_stop(directory: &Path, broker: ResolvedBroker) {
    let (config, routes) = room_config(directory, false).await;
    let key = routes
        .first_route()
        .follow_key(&native_message(ALICE, FIRST, FIRST, "").conversation);
    {
        let (store, _, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        let table = Arc::new(FollowTable::restored(
            store,
            restored.follows,
            SystemTime::now(),
        ));
        let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        generation.set_follow(Some(Arc::clone(&table)));
        let (mut slack, identity) = slack_events(
            generation.clone(),
            vec![events_envelope(
                "invite",
                group_event(ALICE, FIRST, None, "<@u0botbot> follow this room"),
            )],
        )
        .await;
        let driver = Arc::new(RecordingDriver::default());
        let models = ModelScript::new([script_call("follow stay"), answer("Invited.")]);
        let mut running = Arc::into_inner(runner(broker.clone(), models, 4)).unwrap();
        running.follow = Some(Arc::clone(&table));
        let (sender, task) = start_gateway(
            Arc::new(running),
            generation,
            Some(identity),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        );
        let invite = next_message(&mut slack).await;
        assert_eq!(invite.addressed, Some(true));
        send(&sender, invite);
        finish_gateway(sender, task).await;
        assert_eq!(driver.replies(), ["Invited."]);
        assert!(matches!(
            table.ticket(&key, SystemTime::now()),
            FollowTicket::Active { .. }
        ));
    }
    {
        let (store, _, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        let [(home, row)] = restored.follows.as_slice() else {
            panic!("the invitation survived reopening the store");
        };
        assert_eq!(home, &FollowHome::Retained);
        assert_eq!(row.key, key);
        let table = Arc::new(FollowTable::restored(
            store,
            restored.follows,
            SystemTime::now(),
        ));
        let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
        generation.set_follow(Some(Arc::clone(&table)));
        let (mut slack, identity) = slack_events(
            generation.clone(),
            vec![
                events_envelope("other-root", group_event(BOB, SECOND, None, "A fresh root.")),
                events_envelope("stop", json!({
                    "type": "reaction_added", "user": BOB, "item_user": BOT_USER, "reaction": "-1",
                    "item": {"type": "message", "channel": ROOM, "ts": NEXT}
                })),
            ],
        )
        .await;
        let driver = Arc::new(RecordingDriver::default());
        let models = ModelScript::new([answer("Followed.")]);
        let mut running = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
        running.follow = Some(Arc::clone(&table));
        let (sender, task) = start_gateway(
            Arc::new(running),
            generation,
            Some(identity),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        );
        let other_root = next_message(&mut slack).await;
        assert_eq!(other_root.addressed, Some(false));
        assert_eq!(other_root.conversation.thread.as_deref(), Some(SECOND));
        send(&sender, other_root);
        tokio::time::timeout(TIMEOUT, async {
            while driver.replies().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the reopened room answers on the new root");
        let stop = tokio::time::timeout(TIMEOUT, slack.next())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(&stop, TransportEvent::FollowLeave { conversation, subject, invitation: stamped, .. }
            if conversation.thread.as_deref() == Some(SECOND)
                && subject.name() == &Subject::slack_user(TEAM, BOB).unwrap()
                && *stamped == Some(invitation(&table, &key)))
        );
        sender.try_send(stop).unwrap();
        finish_gateway(sender, task).await;
        assert_eq!(driver.replies(), ["Followed."]);
        assert_eq!(models.requests(), 1);
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
    }
    let (_store, _, restored) = crate::acquire_store(&config, &routes).await.unwrap();
    assert!(
        restored.follows.is_empty(),
        "the stop survived reopening the store"
    );
}

#[tokio::test]
async fn raw_group_invite_survives_restart_and_another_participants_reply_reaction_removes_it() {
    let directory = temporary();
    let stay = "dekopon-provider-follow.stay";
    let mut broker = dekopon_test_support::BrokerFixture::answering(
        directory.path(),
        [
            ResponseEnvelope::chat_capabilities(
                vec![capability(stay)],
                vec!["follow".to_owned()],
                BTreeMap::new(),
                Some("alice".parse().unwrap()),
            ),
            invoked(stay, json!({})),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            listing("bob", vec![capability(LEAVE)]),
        ],
    );
    invite_restart_stop(
        directory.path(),
        ResolvedBroker {
            socket_path: broker.socket().to_owned(),
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
    )
    .await;
    let [invite, stay, followed]: [RequestEnvelope; 3] = broker.recorded().try_into().unwrap();
    assert!(matches!(invite.request, BrokerRequest::Capabilities { .. }));
    assert!(matches!(stay.request, BrokerRequest::Run { word, .. } if word == "follow"));
    assert!(matches!(
        followed.request,
        BrokerRequest::Capabilities { .. }
    ));
}

async fn answer_stay(listener: &UnixListener) {
    let stay = "dekopon-provider-follow.stay";
    let list = Exchange::accept(listener).await;
    assert!(matches!(
        list.request.request,
        BrokerRequest::Capabilities { .. }
    ));
    list.answer(ResponseEnvelope::chat_capabilities(
        vec![capability(stay)],
        vec!["follow".into()],
        BTreeMap::new(),
        Some("alice".parse().unwrap()),
    ))
    .await;
    let run = Exchange::accept(listener).await;
    assert!(matches!(&run.request.request, BrokerRequest::Run { word, .. } if word == "follow"));
    let mut responses = VecDeque::from([
        (invoked(stay, json!({})), Vec::new()),
        (
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            Vec::new(),
        ),
    ]);
    let (reply, _) = dekopon_test_support::next_broker_reply(&run.request, &mut responses).unwrap();
    run.answer(reply).await;
}

#[tokio::test]
async fn an_immediate_same_sender_same_root_reinvite_waits_for_the_stop_to_be_saved() {
    for (kind, route_kind, memory) in [
        (ConversationKind::GroupDirectMessage, "group", "oneShot"),
        (ConversationKind::Thread, "channel", "persistent"),
    ] {
        let room = kind == ConversationKind::GroupDirectMessage;
        let dir = temporary();
        let (config, routes) = followed_config(dir.path(), false, route_kind, memory).await;
        let (store, _, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        let store = store.unwrap();
        let table = Arc::new(FollowTable::restored(
            Some(Arc::clone(&store)),
            restored.follows,
            SystemTime::now(),
        ));
        let in_chat = |ts, text| {
            let mut msg = native_message(ALICE, ts, FIRST, text);
            msg.conversation.kind = kind;
            msg
        };
        let mut stop = in_chat(STOP, "stop");
        let key = routes.first_route().follow_key(&stop.conversation);
        table
            .stay_and_write(&key, FollowHome::Retained, SystemTime::now())
            .unwrap();
        let old = invitation(&table, &key);
        let path = dir.path().join("broker.sock");
        let listener = listen(&path);
        let driver = Arc::new(RecordingDriver::default());
        let models = ModelScript::new([script_call("follow stay"), answer("Invited.")]);
        let mut running = Arc::into_inner(runner(served_by(path), Arc::clone(&models), 2)).unwrap();
        running.follow = Some(Arc::clone(&table));
        let (sender, task) = start_gateway(
            Arc::new(running),
            CurrentGeneration::boot(Arc::clone(&routes), Arc::new(vec!["stop".into()])),
            None,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        );
        let (locked, ready) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::sync_channel(1);
        let db = Arc::clone(&store);
        let blocker = tokio::task::spawn_blocking(move || {
            let _guard = db.hold_for_test();
            locked.send(()).unwrap();
            held.recv_timeout(TIMEOUT).unwrap();
        });
        ready.await.unwrap();
        stop.received_at = tokio::time::Instant::now();
        send(&sender, if room { untagged(stop) } else { stop });
        send(&sender, in_chat(NEXT, "Please follow again."));
        tokio::time::timeout(TIMEOUT, async {
            while !table.waiting_for_group_stop_for_test(&key) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the invitation waits while the stop is being saved");
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
        assert_eq!(models.requests(), 0);
        release.send(()).unwrap();
        blocker.await.unwrap();
        answer_stay(&listener).await;
        finish_gateway(sender, task).await;
        assert_eq!(driver.replies(), ["Invited."]);
        assert_ne!(invitation(&table, &key), old);
        drop(table);
        drop(store);
        let (_, _, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        let [(home, row)] = restored.follows.as_slice() else {
            panic!("{kind:?}: the new invitation was saved");
        };
        assert_eq!(*home == FollowHome::Retained, room);
        assert_eq!(row.key, key);
    }
}

#[tokio::test]
async fn a_stop_cancels_a_job_started_by_an_earlier_turns_initial_watch_probe() {
    let (capture, _guard) = capture_spans();
    let dir = temporary();
    let (_, routes) = room_config(dir.path(), true).await;
    let socket_path = dir.path().join("broker.sock");
    let listener = UnixListener::bind(&socket_path).unwrap();
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)).unwrap();
    let broker = ResolvedBroker {
        socket_path,
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    let models = ModelScript::new([
        script_call("wake when 'true & wait $!; exit 1' --every 1m --for 1h report"),
        answer("Registered."),
    ]);
    let mut running = Arc::into_inner(runner(broker, models, 2)).unwrap();
    running.wakes = Some(super::wakes::wake_store(dir.path()));
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    let message = native_message(ALICE, FIRST, FIRST, "Register a watch.");
    let key = routes.first_route().follow_key(&message.conversation);
    table
        .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    running.follow = Some(Arc::clone(&table));
    let jobs = Arc::clone(&running.jobs);
    let owner = crate::jobs::JobOwner::of(&message);
    let (sender, task) = start_gateway(
        Arc::new(running),
        CurrentGeneration::boot(routes, Arc::new(vec!["stop".into()])),
        None,
        Arc::new(RecordingDriver::default()),
    );
    send(&sender, message);
    let lead = Exchange::accept(&listener).await;
    lead.answer(listing(
        "alice",
        vec![
            capability("cli-probe.upper"),
            capability(dekopon_agent::wake::WATCH_CAPABILITY),
        ],
    ))
    .await;
    let watch = Exchange::accept(&listener).await;
    assert!(
        matches!(&watch.request.request, BrokerRequest::Invoke { invocation, .. } if invocation.capability.as_str() == dekopon_agent::wake::WATCH_CAPABILITY)
    );
    watch
        .answer(ResponseEnvelope::invocation(
            record_success(),
            vec![],
            vec![],
            vec![],
        ))
        .await;
    let baseline = Exchange::accept(&listener).await;
    baseline.answer(probe_listing()).await;
    let child = Exchange::accept(&listener).await;
    assert!(
        matches!(&child.request.request, BrokerRequest::Capabilities {attestation: Some(claim), ..}
        if claim.scope.as_ref().is_some_and(|scope| scope.trigger == dekopon_broker_protocol::Trigger::Probe))
    );
    let slots = jobs.free_permits();
    assert!(jobs.list(&owner).is_empty(), "the check's job is not hers");
    send(
        &sender,
        untagged(native_message(ALICE, STOP, FIRST, "stop")),
    );
    until_left(&table, &key).await;
    child.answer(probe_listing()).await;
    tokio::time::timeout(TIMEOUT, async {
        while capture
            .events_where(
                "job",
                &[("message", "job.finished"), ("job.outcome", "cancelled")],
            )
            .is_empty()
            || jobs.free_permits() == slots
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the stop cancelled the baseline probe job");
    finish_gateway(sender, task).await;
}

fn room_job(
    runner: &SessionRunner,
    route: &crate::routes::BoundRoute,
    msg: &InboundMessage,
    invitation: Option<&crate::follow::RunningInvitation>,
) -> crate::jobs::Admitted {
    let tree = dekopon_process::TreeContext::new(
        dekopon_process::Limits::default(),
        dekopon_process::CallBudget::new(1),
        runner.shell_threads.clone(),
    );
    runner
        .jobs
        .admit_from(
            crate::jobs::Starter {
                trace: None,
                tree: &tree,
                job: None,
                invitation,
                history: None,
            },
            (crate::jobs::JobOwner::of(msg), msg.received_at.into_std()),
            crate::wake::Anchor::for_job(msg, route).unwrap(),
            (Arc::from("check"), Default::default()),
        )
        .unwrap()
}

fn turn_progress(
    turn: &crate::session::SessionAdmission,
    msg: InboundMessage,
    driver: Arc<dyn ChatDriver>,
) -> (
    crate::progress::ProgressPolicy,
    Arc<crate::progress::ProgressAdapter>,
) {
    crate::progress::ProgressPolicy::start(crate::progress::ProgressInputs {
        turn: Arc::default(),
        driver,
        target: None,
        reply: msg.reply,
        transport: msg.transport,
        detail: ProgressDetail::Plain,
        settings: Default::default(),
        cancellation: turn.cancellation(),
        max_duration: None,
        visibility: crate::progress::Visibility::Normal,
        sign: None,
    })
}

#[tokio::test]
async fn group_stop_owns_the_removal_even_when_the_job_finishes_during_cancellation() {
    let dir = temporary();
    let (config, routes) = followed_config(dir.path(), true, "group", "persistent").await;
    let (broker, _) = stub_broker(dir.path(), Vec::new()).await;
    let runner = report_runner(&config, &routes, broker, Arc::new(ModelScript::forbidden())).await;
    let store = runner.offers().unwrap().durable_for_test().unwrap();
    let table = runner.follow.as_ref().unwrap();
    let route = routes.first_route();
    let msg = native_message(BOB, FIRST, FIRST, "check");
    let key = route.follow_key(&msg.conversation);
    table
        .stay_and_write(&key, FollowHome::Retained, SystemTime::now())
        .unwrap();
    let id = invitation(table, &key);
    let scope = table.running_invitation(key.clone(), id).unwrap();
    let job = room_job(&runner, route, &followed(msg, id), Some(&scope));
    let request = crate::transport::CancelRequest::of(&native_message(ALICE, STOP, FIRST, "stop"));
    let (ending, retired) = while_locked(store, crate::store::DurableStore::hold_for_test, async {
        assert!(table.suspend_invitation(&key, id));
        let ending = tokio::task::spawn_blocking(move || drop(job.run));
        until("the job saw the suspended invitation", || {
            job.signal.is_cancelled()
        })
        .await;
        let stops = runner.jobs.cancel_invitation(&key, id, &request);
        (ending, runner.jobs.keep_untold_stops(stops))
    })
    .await;
    ending.await.unwrap();
    assert_eq!(store.names("job-*"), ["job-1.jsonl"]);
    drop(retired);
    assert!(store.names("job-*").is_empty());
}

#[tokio::test]
async fn group_stop_holds_the_reply_and_queued_checkpoint_until_the_invitation_is_gone() {
    #[derive(PartialEq)]
    enum Stop {
        Missed,
        Silent,
        Answered,
        Reaction,
    }
    for via in [Stop::Missed, Stop::Silent, Stop::Answered, Stop::Reaction] {
        let dir = temporary();
        let (config, routes) = followed_config(dir.path(), true, "group", "persistent").await;
        let (broker, _) = stub_broker(dir.path(), Vec::new()).await;
        let runner =
            report_runner(&config, &routes, broker, Arc::new(ModelScript::forbidden())).await;
        let store = runner.offers().unwrap().durable_for_test().unwrap();
        let table = runner.follow.as_ref().unwrap();
        let route = routes.first_route();
        let msg = native_message(BOB, FIRST, FIRST, "check");
        let key = route.follow_key(&msg.conversation);
        table
            .stay_and_write(&key, FollowHome::Retained, SystemTime::now())
            .unwrap();
        let id = invitation(table, &key);
        let scope = table.running_invitation(key.clone(), id).unwrap();
        let msg = followed(msg, id);
        let job = room_job(&runner, route, &msg, Some(&scope));
        let own = (via == Stop::Answered).then(|| {
            room_job(
                &runner,
                route,
                &native_message(ALICE, SECOND, FIRST, "own check"),
                None,
            )
        });
        assert!(!store.names("job-*").is_empty());
        let generation =
            CurrentGeneration::boot(Arc::clone(&routes), Arc::new(vec!["stop".into()]));
        generation.set_follow(Some(Arc::clone(table)));
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap();
        let ts = format!("{}.{:06}", now.as_secs(), now.subsec_micros());
        let (mut slack, identity) = slack_events(
            generation.clone(),
            vec![events_envelope(
                "stop",
                group_event(ALICE, &ts, Some(FIRST), "stop"),
            )],
        )
        .await;
        let marks = Arc::clone(slack.driver().catchup_marks().unwrap());
        marks.restore(Arc::clone(store)).await.unwrap();
        let stop = next_message(&mut slack).await;
        if via == Stop::Missed {
            stop.tracking
                .missed_at(crate::transport::marks::Service::Slack, SystemTime::now());
        }
        let driver = Arc::new(RecordingDriver::default());
        let reaction = (via == Stop::Reaction).then(|| {
            let crate::session::Admit::Admitted(turn, ..) = runner.gate.admit(
                route,
                msg.clone(),
                crate::collection::Dispositions::new(Vec::new()),
            ) else {
                panic!("followed turn should start")
            };
            let worker = turn_progress(&turn, msg, Arc::clone(&driver) as Arc<dyn ChatDriver>);
            (turn, worker)
        });
        let gateway = Gateway::serving(
            Arc::clone(&runner),
            generation,
            Arc::new(BTreeMap::from([(TRANSPORT.to_owned(), identity)])),
            Arc::new(BTreeMap::from([(
                TRANSPORT.to_owned(),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )])),
        );
        let mut tasks = tokio::task::JoinSet::new();
        let mark = || {
            store
                .read_meta::<Value>("slack-marks/fixture-slack")
                .unwrap()
                .unwrap()["chats"][ROOM]["threads"][FIRST]
                .clone()
        };
        while_locked(table, FollowTable::hold_writes_for_test, async {
            let mut flush = std::pin::pin!(marks.checkpoint());
            {
                let _guard = store.hold_for_test();
                assert!(futures_util::FutureExt::now_or_never(flush.as_mut()).is_none());
                if via == Stop::Reaction {
                    gateway.thumbs_down(
                        &mut tasks,
                        (TRANSPORT, &stop.conversation, &stop.subject),
                        Some(id),
                        stop.received_at,
                    );
                } else {
                    gateway.dispatch(&mut tasks, stop);
                }
                assert!(job.signal.is_cancelled());
                if let Some(own) = &own {
                    assert!(own.signal.is_cancelled());
                }
            }
            flush.await.unwrap();
            until("jobs have been removed", || store.names("job-*").is_empty()).await;
            assert_eq!(store.restore(SystemTime::now()).unwrap().follows.len(), 1);
            if via != Stop::Reaction {
                assert!(mark().as_str().unwrap() < ts.as_str());
                marks.checkpoint().await.unwrap();
                assert_ne!(mark(), ts);
            }
            if let Some((turn, _)) = &reaction {
                assert!(turn.cancellation().signal().is_cancelled());
            }
            assert!(driver.replies().is_empty());
        })
        .await;
        tasks.join_all().await;
        marks.checkpoint().await.unwrap();
        if via != Stop::Reaction {
            assert_eq!(mark(), ts);
        }
        if let Some((_turn, (mut policy, _sink))) = reaction {
            until("the cancelled turn replies", || {
                !driver.replies().is_empty()
            })
            .await;
            policy.terminal(crate::progress::Terminal::Silent).await;
        }
        if via == Stop::Answered || via == Stop::Reaction {
            assert_eq!(driver.replies(), [crate::session::STOPPED_REPLY]);
        } else {
            assert!(driver.replies().is_empty());
        }
        let restored = store.restore(SystemTime::now()).unwrap();
        assert!(restored.follows.is_empty());
        assert!(restored.interrupted_jobs.is_empty());
        assert!(store.names("job-*").is_empty());
    }
}
