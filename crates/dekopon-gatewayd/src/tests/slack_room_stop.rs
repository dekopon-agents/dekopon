use super::*;
use crate::{
    collection::Collector,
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
const ALICE: &str = "u0alice";
const BOB: &str = "u0bob";
const TIMEOUT: Duration = Duration::from_secs(5);

async fn room_config(
    directory: &Path,
    watch_jobs: bool,
) -> (crate::ResolvedConfig, Arc<RoutingTable>) {
    let mut doc = document(directory);
    doc["routes"][0]["transport"] = json!(TRANSPORT);
    doc["routes"][0]["conversation"] = json!({"kind": ["groupDirectMessage"]});
    doc["routes"][0]["memory"] = json!({"mode": "oneShot"});
    doc["routes"][0]["follow"] = json!(true);
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"journal": {"path": directory.join("journal")},
        "assets": {"path": directory.join("assets")},
        "durable": {"path": directory.join("state").join("state.sqlite")}});
    if watch_jobs {
        doc["routes"][0]["wakes"] = json!(true);
        doc["routes"][0]["limits"] = json!({"jobTimeoutMs": 10000});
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

fn invitation(table: &FollowTable, key: &str) -> u64 {
    let FollowTicket::Active { invitation, .. } = table.ticket(key, SystemTime::now()) else {
        panic!("the room has an active invitation");
    };
    invitation
}

fn send(sender: &mpsc::Sender<TransportEvent>, msg: InboundMessage) {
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
    mpsc::Sender<TransportEvent>,
    tokio::task::JoinHandle<crate::ServeOutcome>,
) {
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
    );
    let (sender, receiver) = mpsc::channel(8);
    let task = tokio::spawn(gateway.serve(
        receiver,
        std::future::pending(),
        TIMEOUT,
        Collector::new(&[], 4),
    ));
    (sender, task)
}

async fn finish_gateway(
    sender: mpsc::Sender<TransportEvent>,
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
}

fn listing(who: &str, capabilities: Vec<AvailableCapability>) -> ResponseEnvelope {
    ResponseEnvelope::chat_capabilities(
        capabilities,
        Vec::new(),
        BTreeMap::new(),
        None,
        Some(who.parse().unwrap()),
    )
}

fn assert_leave(request: &RequestEnvelope, who: &str, root: &str) {
    let BrokerRequest::Invoke {
        attestation: Some(claim),
        invocation,
        ..
    } = &request.request
    else {
        panic!(
            "expected an authenticated leave invocation, got {:?}",
            request.request
        );
    };
    assert_eq!(invocation.capability.as_str(), LEAVE);
    assert_eq!(invocation.input, json!({}));
    assert!(invocation.secret_use.is_none());
    assert!(claim.binds(&invocation.id));
    assert_eq!(
        claim.subjects.name(),
        &Subject::slack_user(TEAM, who).unwrap()
    );
    assert_eq!(claim.agent.as_str(), "reviewer");
    let scope = claim.scope.as_ref().unwrap();
    assert_eq!(scope.kind, ChatTransportKind::Slack);
    assert_eq!(scope.transport.as_str(), TRANSPORT);
    assert_eq!(
        scope.conversation.kind,
        ConversationKind::GroupDirectMessage
    );
    assert_eq!(
        scope.conversation.container.as_deref(),
        Some(TEAM.to_ascii_lowercase().as_str())
    );
    assert_eq!(scope.conversation.id, ROOM);
    assert_eq!(scope.conversation.thread.as_deref(), Some(root));
}

#[derive(Clone, Copy)]
enum Stop {
    Authorized,
    Denied,
    Expired,
}

async fn pending_room_stop(stop: Stop) {
    let directory = temporary();
    let (_, routes) = room_config(directory.path(), false).await;
    let socket_path = directory.path().join("broker.sock");
    let listener = UnixListener::bind(&socket_path).unwrap();
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)).unwrap();
    let broker = ResolvedBroker {
        socket_path,
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
    };
    let models = ModelScript::new([answer("First."), answer("Next."), answer("Same root.")]);
    let driver = Arc::new(RecordingDriver::default());
    let mut running = Arc::into_inner(runner(broker, Arc::clone(&models), 1)).unwrap();
    let now = SystemTime::now();
    let table = Arc::new(FollowTable::restored(None, Vec::new(), now));
    let first = native_message(ALICE, FIRST, FIRST, "Start the first turn.");
    let key = routes.routes()[0].follow_key(&first.conversation);
    table.stay_and_write(&key, FollowHome::Memory, now).unwrap();
    let old = invitation(&table, &key);
    running.follow = Some(Arc::clone(&table));
    let _refusals_full = running.gate.refusal().unwrap();
    let generation = CurrentGeneration::boot(routes, Arc::new(vec!["stop".to_owned()]));
    let (sender, task) = start_gateway(
        Arc::new(running),
        generation,
        None,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    );
    send(&sender, first);
    let lead = Exchange::accept(&listener).await;
    assert!(matches!(
        lead.request.request,
        BrokerRequest::Capabilities { .. }
    ));
    send(
        &sender,
        followed(
            native_message(BOB, SECOND, SECOND, "From another root."),
            old,
        ),
    );
    if matches!(stop, Stop::Denied) {
        send(
            &sender,
            followed(
                native_message(ALICE, NEXT, FIRST, "From the stopping author's root."),
                old,
            ),
        );
    }
    let stop_root = match stop {
        Stop::Authorized => STOP,
        Stop::Denied | Stop::Expired => FIRST,
    };
    send(
        &sender,
        followed(native_message(ALICE, STOP, stop_root, "stop"), old),
    );
    let leave = Exchange::accept(&listener).await;
    assert_leave(&leave.request, ALICE, stop_root);
    lead.answer(listing("alice", vec![capability("cli-probe.upper")]))
        .await;
    tokio::time::timeout(TIMEOUT, async {
        while !table.waiting_for_group_stop_for_test(&key) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the other root must wait for the broker's leave decision");
    assert_eq!(driver.replies(), ["First."]);
    assert_eq!(models.requests(), 1);

    let (outcome, latest) = match stop {
        Stop::Authorized => (InvocationOutcome::Succeeded, None),
        Stop::Denied => (InvocationOutcome::Denied, Some(old)),
        Stop::Expired => {
            let later = now + Duration::from_secs(25 * 60 * 60);
            table
                .stay_and_write(&key, FollowHome::Memory, later)
                .unwrap();
            let new = invitation(&table, &key);
            assert_ne!(old, new);
            send(
                &sender,
                followed(
                    native_message(ALICE, NEXT, FIRST, "After a new invitation."),
                    new,
                ),
            );
            let next = Exchange::accept(&listener).await;
            assert!(matches!(
                next.request.request,
                BrokerRequest::Capabilities { .. }
            ));
            leave
                .answer(ResponseEnvelope::invocation(
                    record_success(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                ))
                .await;
            next.answer(listing("alice", vec![capability("cli-probe.upper")]))
                .await;
            finish_gateway(sender, task).await;
            assert_eq!(invitation(&table, &key), new);
            assert_eq!(driver.replies(), ["First.", "Next."]);
            return;
        }
    };
    leave
        .answer(ResponseEnvelope::invocation(
            record_result(outcome, None),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ))
        .await;
    if let Some(latest) = latest {
        for who in ["bob", "alice"] {
            let queued = Exchange::accept(&listener).await;
            assert!(matches!(
                queued.request.request,
                BrokerRequest::Capabilities { .. }
            ));
            queued
                .answer(listing(who, vec![capability("cli-probe.upper")]))
                .await;
        }
        assert_eq!(invitation(&table, &key), latest);
    }
    finish_gateway(sender, task).await;
    match stop {
        Stop::Authorized => {
            assert_eq!(driver.replies(), ["First."]);
            assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
        }
        Stop::Denied => assert_eq!(driver.replies(), ["First.", "Next.", "Same root."]),
        Stop::Expired => unreachable!("expiry branch checks the new invitation"),
    }
}

#[tokio::test]
async fn an_authorized_group_stop_precedes_waiting_work_despite_full_refusal_replies() {
    pending_room_stop(Stop::Authorized).await;
}

#[tokio::test]
async fn an_unauthorized_group_stop_releases_the_other_root_and_its_own_root() {
    pending_room_stop(Stop::Denied).await;
}

#[tokio::test]
async fn a_pending_group_stop_cannot_cancel_a_reinvitation_after_expiry() {
    pending_room_stop(Stop::Expired).await;
}

fn group_event(user: &str, ts: &str, root: Option<&str>, text: &str) -> Value {
    let mut event = channel_message(user, ts, root, text);
    event["channel"] = json!(ROOM);
    event["channel_type"] = json!("mpim");
    event
}

async fn slack_events(
    generation: CurrentGeneration,
    frames: Vec<Value>,
) -> (crate::transport::slack::SlackTransport, TransportIdentity) {
    let socket = spawn_socket_mock(frames);
    let standard = slack_handler(vec![socket.url]);
    let http = spawn_http_mock(move |path, body| match path {
        "/api/reactions.get" => json!({"ok": true, "type": "message", "channel": ROOM,
            "message": {"user": BOT_USER, "ts": NEXT, "thread_ts": SECOND}}),
        "/api/users.info" => json!({"ok": true, "user": {"id": BOB, "is_bot": false}}),
        _ => standard(path, body),
    });
    let mut transport = crate::transport::slack::SlackTransport::new(
        TRANSPORT.to_owned(),
        http.base,
        "xapp-fixture".to_owned(),
        "xoxb-fixture".to_owned(),
        SlackExperience::Classic,
    )
    .unwrap()
    .with_generation(generation);
    let identity = transport.connect().await.unwrap();
    (transport, identity)
}

async fn invite_restart_stop(directory: &Path, broker: ResolvedBroker) {
    let (config, routes) = room_config(directory, false).await;
    let key = routes.routes()[0].follow_key(&native_message(ALICE, FIRST, FIRST, "").conversation);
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
                && *stamped == invitation(&table, &key))
        );
        sender.send(stop).await.unwrap();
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
                None,
                Some("alice".parse().unwrap()),
            ),
            ResponseEnvelope::command_run(
                serde_json::from_value(
                    json!({"outcome": "proposed", "capability": stay, "input": {}}),
                )
                .unwrap(),
            ),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            listing("bob", vec![capability(LEAVE)]),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
        ],
    );
    invite_restart_stop(
        directory.path(),
        ResolvedBroker {
            socket_path: broker.socket().to_owned(),
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
        },
    )
    .await;
    let [invite, stay, followed, stop]: [RequestEnvelope; 4] =
        broker.recorded().try_into().unwrap();
    assert!(matches!(invite.request, BrokerRequest::Capabilities { .. }));
    assert!(matches!(stay.request, BrokerRequest::Run { word, .. } if word == "follow"));
    assert!(matches!(
        followed.request,
        BrokerRequest::Capabilities { .. }
    ));
    assert_leave(&stop, BOB, SECOND);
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
        None,
        Some("alice".parse().unwrap()),
    ))
    .await;
    let run = Exchange::accept(listener).await;
    assert!(matches!(&run.request.request, BrokerRequest::Run { word, .. } if word == "follow"));
    let mut responses = VecDeque::from([
        (
            ResponseEnvelope::command_run(
                serde_json::from_value(json!({"outcome":"proposed","capability":stay,"input":{}}))
                    .unwrap(),
            ),
            Vec::new(),
        ),
        (
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            Vec::new(),
        ),
    ]);
    let (reply, _) = dekopon_test_support::next_broker_reply(&run.request, &mut responses).unwrap();
    run.answer(reply).await;
}

#[tokio::test]
async fn an_immediate_same_sender_same_root_reinvite_waits_for_stop_authorization_and_storage() {
    for approved in [true, false] {
        let dir = temporary();
        let (config, routes) = room_config(dir.path(), false).await;
        let (store, _, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        let store = store.unwrap();
        let table = Arc::new(FollowTable::restored(
            Some(Arc::clone(&store)),
            restored.follows,
            SystemTime::now(),
        ));
        let previous = native_message(ALICE, FIRST, FIRST, "Earlier work.");
        let stop = native_message(ALICE, STOP, FIRST, "stop");
        let key = routes.routes()[0].follow_key(&stop.conversation);
        table
            .stay_and_write(&key, FollowHome::Retained, SystemTime::now())
            .unwrap();
        let old = invitation(&table, &key);
        let socket_path = dir.path().join("broker.sock");
        let listener = UnixListener::bind(&socket_path).unwrap();
        fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)).unwrap();
        let broker = ResolvedBroker {
            socket_path,
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
        };
        let driver = Arc::new(RecordingDriver::default());
        let models = ModelScript::new([script_call("follow stay"), answer("Invited.")]);
        let mut running = Arc::into_inner(runner(broker, Arc::clone(&models), 2)).unwrap();
        let jobs = Arc::clone(&running.jobs);
        running.follow = Some(Arc::clone(&table));
        let (sender, task) = start_gateway(
            Arc::new(running),
            CurrentGeneration::boot(Arc::clone(&routes), Arc::new(vec!["stop".into()])),
            None,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        );
        send(&sender, followed(stop, old));
        let leave = Exchange::accept(&listener).await;
        assert_leave(&leave.request, ALICE, FIRST);
        // The earlier turn starts a job while the broker is deciding its stop.
        let job = jobs
            .admit(
                (
                    crate::jobs::JobOwner::of(&previous),
                    previous.received_at.into_std(),
                ),
                crate::wake::Anchor::for_job(&previous, &routes.routes()[0]).unwrap(),
                None,
                Arc::from("pending job"),
                &dekopon_test_support::shell_threads(),
            )
            .unwrap();
        send(
            &sender,
            native_message(ALICE, NEXT, FIRST, "Please follow again."),
        );
        tokio::time::timeout(TIMEOUT, async {
            while !table.waiting_for_group_stop_for_test(&key) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the later invite is waiting before model or broker access");

        let (locked, ready) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::sync_channel(1);
        let db = Arc::clone(&store);
        let blocker = tokio::task::spawn_blocking(move || {
            let _guard = db.hold_for_test();
            locked.send(()).unwrap();
            held.recv_timeout(TIMEOUT).unwrap();
        });
        ready.await.unwrap();
        let outcome = if approved {
            InvocationOutcome::Succeeded
        } else {
            InvocationOutcome::Denied
        };
        leave
            .answer(ResponseEnvelope::invocation(
                record_result(outcome, None),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ))
            .await;
        if approved {
            tokio::time::timeout(TIMEOUT, async {
                while !table.writing_for_test() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the old invitation is still being removed from storage");
            assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
            assert_eq!(models.requests(), 0);
        }
        release.send(()).unwrap();
        blocker.await.unwrap();
        answer_stay(&listener).await;
        assert_eq!(job.signal.is_cancelled(), approved);
        drop(job);
        finish_gateway(sender, task).await;
        assert_eq!(driver.replies(), ["Invited."]);
        assert_eq!(invitation(&table, &key) != old, approved);
        drop(table);
        drop(store);
        let (_, _, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        assert!(
            matches!(restored.follows.as_slice(), [(FollowHome::Retained, row)] if row.key == key)
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_cancels_a_job_started_by_an_earlier_turns_initial_watch_probe() {
    let dir = temporary();
    let (_, routes) = room_config(dir.path(), true).await;
    let socket_path = dir.path().join("broker.sock");
    let listener = UnixListener::bind(&socket_path).unwrap();
    fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)).unwrap();
    let broker = ResolvedBroker {
        socket_path,
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
    };
    let models = ModelScript::new([
        super::wakes::wake_call(
            &json!({"action":"watch", "note":"report", "script":"true & wait $!; exit 1",
            "everySeconds":60,"forSeconds":3600}),
        ),
        answer("Registered."),
    ]);
    let mut running = Arc::into_inner(runner(broker, models, 2)).unwrap();
    running.wakes = Some(super::wakes::wake_store(dir.path()));
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    let message = native_message(ALICE, FIRST, FIRST, "Register a watch.");
    let key = routes.routes()[0].follow_key(&message.conversation);
    table
        .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    let old = invitation(&table, &key);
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
    send(
        &sender,
        followed(native_message(ALICE, STOP, FIRST, "stop"), old),
    );
    let leave = Exchange::accept(&listener).await;
    assert_leave(&leave.request, ALICE, FIRST);
    lead.answer(listing("alice", vec![capability("cli-probe.upper")]))
        .await;
    let baseline = Exchange::accept(&listener).await;
    baseline.answer(probe_listing()).await;
    let child = Exchange::accept(&listener).await;
    assert!(
        matches!(&child.request.request, BrokerRequest::Capabilities {attestation: Some(claim), ..}
        if claim.scope.as_ref().is_some_and(|scope| scope.trigger == dekopon_broker_protocol::Trigger::Probe))
    );
    assert_eq!(jobs.list(&owner).len(), 1);
    leave
        .answer(ResponseEnvelope::invocation(
            record_success(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ))
        .await;
    tokio::time::timeout(TIMEOUT, table.wait_for_group_stop(&key))
        .await
        .expect("the broker's stop decision was applied");
    assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
    child.answer(probe_listing()).await;
    tokio::time::timeout(TIMEOUT, async {
        loop {
            let rows = jobs.list(&owner);
            if let dekopon_process::JobState::Finished { outcome, .. } = rows[0].state {
                assert_eq!(outcome, dekopon_process::JobOutcome::Cancelled);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("approved stop cancelled the baseline probe job");
    finish_gateway(sender, task).await;
}
