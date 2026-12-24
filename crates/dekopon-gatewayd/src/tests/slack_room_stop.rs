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
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"memory": {"path": directory.join("journal")},
        "assets": {"path": directory.join("assets")},
        "durable": {"path": directory.join("state").join("state.sqlite")}});
    if watch_jobs {
        doc["routes"][0]["limits"] = json!({"backgroundJobMaxRuntimeMs": 10000});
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

#[tokio::test]
async fn invitation_stop_cancels_follow_turn_but_not_an_explicit_turn() {
    let directory = temporary();
    let (_, routes) = room_config(directory.path(), false).await;
    let route = &routes.routes()[0];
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
    let route = &routes.routes()[0];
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
    let child = jobs
        .admit_with_invitation(
            (
                crate::jobs::JobOwner::of(&followed),
                followed.received_at.into_std(),
            ),
            anchor.clone(),
            None,
            (Arc::from("follow child"), Default::default()),
            &threads,
            Some(&scope),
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
        jobs.admit_with_invitation(
            (
                crate::jobs::JobOwner::of(&followed),
                followed.received_at.into_std()
            ),
            anchor,
            None,
            (Arc::from("late child"), Default::default()),
            &threads,
            Some(&scope),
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
        let key = routes.routes()[0].follow_key(&lead.conversation);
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
        send(&sender, if explicit { lead } else { followed(lead, old) });
        let listing_request = Exchange::accept(&listener).await;
        listing_request
            .answer(ResponseEnvelope::chat_capabilities(
                vec![capability("cli-probe.upper")],
                vec!["probe".into()],
                BTreeMap::new(),
                None,
                Some("bob".parse().unwrap()),
            ))
            .await;
        let first = Exchange::accept(&listener).await;
        assert!(
            matches!(&first.request.request, BrokerRequest::Run { attestation: Some(claim), .. } if claim.subjects.name() == &Subject::slack_user(TEAM, BOB).unwrap())
        );
        send(
            &sender,
            followed(native_message(BOB, SECOND, SECOND, "Old queued work."), old),
        );
        send(
            &sender,
            followed(native_message(ALICE, STOP, STOP, "stop"), old),
        );
        let leave = Exchange::accept(&listener).await;
        assert_leave(&leave.request, ALICE, STOP);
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
            .unwrap();
        assert_eq!(table.ticket(&key, SystemTime::now()), FollowTicket::Absent);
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

#[tokio::test]
async fn room_self_leave_holds_sends_during_farewell_and_releases_them_on_delivery_failure() {
    struct Farewell {
        table: Arc<FollowTable>,
        key: String,
        deliver: bool,
        attempted: tokio::sync::Notify,
    }
    #[async_trait]
    impl ChatDriver for Farewell {
        fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
            RecordingDriver::default().attachments_per_reply()
        }

        async fn reply(&self, _: &ReplyTarget, reply: OutboundReply) -> Result<(), TransportError> {
            assert_eq!(reply.text, "Farewell.");
            assert!(matches!(
                self.table.ticket(&self.key, SystemTime::now()),
                FollowTicket::Active { .. }
            ));
            let wait = self.table.wait_for_group_stop(&self.key);
            tokio::pin!(wait);
            assert!(futures_util::poll!(wait.as_mut()).is_pending());
            self.attempted.notify_one();
            if self.deliver {
                Ok(())
            } else {
                Err(TransportError::Response)
            }
        }
    }
    for deliver in [true, false] {
        let dir = temporary();
        let (_, routes) = room_config(dir.path(), false).await;
        let route = routes.routes()[0].clone();
        let (broker, _requests) = stub_broker(
            dir.path(),
            vec![
                ResponseEnvelope::chat_capabilities(
                    vec![capability(LEAVE)],
                    vec!["follow".into()],
                    BTreeMap::new(),
                    None,
                    Some("bob".parse().unwrap()),
                ),
                ResponseEnvelope::command_run(
                    serde_json::from_value(
                        json!({"outcome":"proposed","capability":LEAVE,"input":{}}),
                    )
                    .unwrap(),
                ),
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
            ],
        )
        .await;
        let models = ModelScript::new([script_call("follow leave"), answer("Farewell.")]);
        let mut runner = Arc::into_inner(runner(broker, models, 4)).unwrap();
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let msg = native_message(BOB, FIRST, FIRST, "leave");
        let key = route.follow_key(&msg.conversation);
        table
            .stay_and_write(&key, FollowHome::Retained, SystemTime::now())
            .unwrap();
        let id = invitation(&table, &key);
        let signal = table.running_invitation(key.clone(), id).unwrap().signal;
        runner.follow = Some(Arc::clone(&table));
        let driver = Arc::new(Farewell {
            table: Arc::clone(&table),
            key: key.clone(),
            deliver,
            attempted: tokio::sync::Notify::new(),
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
        tokio::time::timeout(TIMEOUT, driver.attempted.notified())
            .await
            .unwrap();
        assert_eq!(signal.is_cancelled(), deliver);
        assert_eq!(
            table.ticket(&key, SystemTime::now()).invitation(),
            (!deliver).then_some(id)
        );
        tokio::time::timeout(TIMEOUT, table.wait_for_group_stop(&key))
            .await
            .unwrap();
    }
}

#[expect(clippy::too_many_lines, reason = "one long test scenario")]
#[tokio::test(flavor = "multi_thread")]
async fn pending_stop_holds_the_next_call_until_the_broker_decides() {
    for (authorized, child) in [(false, false), (true, false), (false, true), (true, true)] {
        let directory = temporary();
        let (_, routes) = room_config(directory.path(), child).await;
        let socket_path = directory.path().join("broker.sock");
        let listener = UnixListener::bind(&socket_path).unwrap();
        fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)).unwrap();
        let broker = ResolvedBroker {
            socket_path,
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        };
        let script = if child {
            "{ probe upper --text first; probe upper --text second; } & sleep 1"
        } else {
            "probe upper --text first; probe upper --text second"
        };
        let models = ModelScript::new([script_call(script), answer("Done.")]);
        let mut running = Arc::into_inner(runner(broker, models, 2)).unwrap();
        let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
        let lead = native_message(BOB, FIRST, FIRST, "Two calls.");
        let key = routes.routes()[0].follow_key(&lead.conversation);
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
        send(&sender, followed(lead, old));
        Exchange::accept(&listener)
            .await
            .answer(ResponseEnvelope::chat_capabilities(
                vec![
                    capability("cli-probe.upper"),
                    capability("gateway-actions.start-job"),
                ],
                vec!["probe".into()],
                BTreeMap::new(),
                None,
                Some("bob".parse().unwrap()),
            ))
            .await;
        if child {
            let start = Exchange::accept(&listener).await;
            assert!(
                matches!(&start.request.request, BrokerRequest::Invoke { invocation, .. } if invocation.capability.as_str() == "gateway-actions.start-job")
            );
            start
                .answer(ResponseEnvelope::invocation(
                    record_success(),
                    vec![],
                    vec![],
                    vec![],
                ))
                .await;
            Exchange::accept(&listener)
                .await
                .answer(ResponseEnvelope::chat_capabilities(
                    vec![capability("cli-probe.upper")],
                    vec!["probe".into()],
                    BTreeMap::new(),
                    None,
                    Some("bob".parse().unwrap()),
                ))
                .await;
        }
        let first = Exchange::accept(&listener).await;
        send(
            &sender,
            followed(native_message(ALICE, STOP, STOP, "stop"), old),
        );
        let leave = Exchange::accept(&listener).await;
        assert_leave(&leave.request, ALICE, STOP);
        let mut replies = VecDeque::from([
            (upper_proposal("first"), Vec::new()),
            (
                ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
                Vec::new(),
            ),
        ]);
        let (reply, _) =
            dekopon_test_support::next_broker_reply(&first.request, &mut replies).unwrap();
        first.answer(reply).await;
        let (mut waiting, _) = tokio::time::timeout(TIMEOUT, listener.accept())
            .await
            .unwrap()
            .unwrap();
        wait_for_blocked_send(&table, &key).await;
        let mut first_byte = [0u8; 1];
        assert_eq!(
            waiting.try_read(&mut first_byte).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        let outcome = if authorized {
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
        if authorized {
            use tokio::io::AsyncReadExt as _;
            assert_eq!(
                tokio::time::timeout(TIMEOUT, waiting.read(&mut first_byte))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
        } else {
            let mut peer = dekopon_broker_protocol::DescriptorStream::new(waiting);
            let (request, _) = peer.read_frame(FrameLimits::default()).await.unwrap();
            let second = Exchange { request, peer };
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
            assert_eq!(invitation(&table, &key), old);
        }
        finish_gateway(sender, task).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
    }
}

async fn wait_for_blocked_send(table: &FollowTable, key: &str) {
    tokio::time::timeout(TIMEOUT, async {
        while !table.waiting_for_group_stop_for_test(key) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a send subscribed to the pending decision");
}

fn gated_client(
    path: &Path,
    key: &str,
) -> (dekopon_broker_protocol::BrokerClient, Arc<FollowTable>, u64) {
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    table
        .stay_and_write(key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    let id = invitation(&table, key);
    let mut client = dekopon_broker_protocol::BrokerClient::new(
        path,
        crate::current_uid(),
        FrameLimits::default(),
    )
    .unwrap();
    client.set_send_gate(table.running_invitation(key.to_owned(), id).unwrap().gate);
    (client, table, id)
}

fn listen(path: &Path) -> UnixListener {
    let listener = UnixListener::bind(path).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    listener
}

#[tokio::test]
async fn a_group_stop_releases_the_traced_send_and_turn_waits() {
    use dekopon_broker_protocol::{ClientError, InvocationRequest};

    let directory = temporary();
    let (_, routes) = room_config(directory.path(), false).await;
    let route = &routes.routes()[0];
    let message = native_message(BOB, NEXT, SECOND, "Next turn.");
    let key = route.follow_key(&message.conversation);
    let path = directory.path().join("broker.sock");
    let _listener = listen(&path);
    let (client, table, id) = gated_client(&path, &key);
    let broker = ResolvedBroker {
        socket_path: path,
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    let mut running = runner(broker, ModelScript::new([]), 1);
    Arc::get_mut(&mut running).unwrap().follow = Some(Arc::clone(&table));
    let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
    let stop = table.begin_group_stop(&key, id, SystemTime::now()).unwrap();
    let ids = dekopon_agent::IdSequence::for_session();
    let request = InvocationRequest {
        id: ids.next_invocation(),
        trace_parent: ids.trace_parent(),
        capability: "cli-probe.upper".parse().unwrap(),
        secret_use: None,
        input: json!({}),
    };
    let send = client.invoke(None, request, Default::default(), async |_| unreachable!());
    tokio::pin!(send);
    tokio::select! {
        _ = &mut send => panic!("send ended before the stop"),
        () = wait_for_blocked_send(&table, &key) => {}
    }
    let turn = run_settled(
        running,
        route.clone(),
        followed(message, id),
        Arc::new(RecordingDriver::default()),
    );
    tokio::pin!(turn);
    tokio::time::pause();
    assert!(futures_util::poll!(&mut turn).is_pending());
    tokio::time::advance(Duration::from_millis(10)).await;
    drop(stop.suspend(&table, &key).await.unwrap());
    table.finish_group_stop(&key, id).unwrap();
    drop(stop);
    assert!(matches!(send.await, Err(ClientError::AdmissionEnded)));
    tokio::time::timeout(TIMEOUT, turn).await.unwrap();
    for name in ["room.send_pending", "follow.group_stop"] {
        assert!(
            spans
                .find(
                    "sync.wait",
                    &[("sync.name", name), ("sync.outcome", "acquired")]
                )
                .is_some(),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_connected_run_or_invoke_waiting_at_stop_sends_no_bytes_after_reinvitation() {
    use dekopon_broker_protocol::{
        ClientError, InvocationRequest, InvokeAssets, RunRequest, Streams,
    };
    use tokio::io::AsyncReadExt as _;

    for run in [true, false] {
        let dir = temporary();
        let path = dir.path().join("broker.sock");
        let (client, table, id) = gated_client(&path, ROOM);
        let ids = dekopon_agent::IdSequence::for_session();
        let call = async {
            if run {
                let request = RunRequest {
                    invocation: ids.next_invocation(),
                    trace_parent: ids.trace_parent(),
                    word: "probe".into(),
                    argv: vec![],
                };
                let assets = InvokeAssets {
                    streams: Some(Streams {
                        stdin: None,
                        stdout: tempfile::tempfile().unwrap().into(),
                    }),
                    ..Default::default()
                };
                client
                    .run(None, request, assets, async |_| unreachable!())
                    .await
                    .map(|_| ())
            } else {
                let request = InvocationRequest {
                    id: ids.next_invocation(),
                    trace_parent: ids.trace_parent(),
                    capability: "cli-probe.upper".parse().unwrap(),
                    secret_use: None,
                    input: json!({}),
                };
                client
                    .invoke(
                        None,
                        request,
                        InvokeAssets::default(),
                        async |_| unreachable!(),
                    )
                    .await
                    .map(|_| ())
            }
        };
        tokio::pin!(call);
        let listener = listen(&path);
        let stop = table.begin_group_stop(ROOM, id, SystemTime::now()).unwrap();
        let mut peer = tokio::select! {
            biased;
            _ = &mut call => panic!("call ended before the decision"),
            peer = async {
                let (peer, _) = listener.accept().await.unwrap();
                wait_for_blocked_send(&table, ROOM).await;
                peer
            } => peer,
        };
        drop(stop.suspend(&table, ROOM).await.unwrap());
        table.finish_group_stop(ROOM, id).unwrap();
        drop(stop);
        table
            .stay_and_write(ROOM, FollowHome::Memory, SystemTime::now())
            .unwrap();
        assert_ne!(invitation(&table, ROOM), id);
        let result = tokio::time::timeout(TIMEOUT, call).await.unwrap();
        assert_eq!(peer.read(&mut [0; 1]).await.unwrap(), 0);
        assert!(matches!(result, Err(ClientError::AdmissionEnded)));
    }
}

#[tokio::test]
async fn stop_waits_for_the_complete_request_frame_and_finishes_before_the_reply() {
    use dekopon_broker_protocol::{InvocationRequest, InvokeAssets};
    let dir = temporary();
    let path = dir.path().join("broker.sock");
    let listener = listen(&path);
    let (client, table, id) = gated_client(&path, ROOM);
    let ids = dekopon_agent::IdSequence::for_session();
    let payload = "a".repeat(FrameLimits::default().max_frame_bytes / 2);
    let request = InvocationRequest {
        id: ids.next_invocation(),
        trace_parent: ids.trace_parent(),
        capability: "cli-probe.upper".parse().unwrap(),
        secret_use: None,
        input: json!({"text": payload}),
    };
    let call = client.invoke(
        None,
        request,
        InvokeAssets::default(),
        async |_| unreachable!(),
    );
    tokio::pin!(call);
    let peer = tokio::select! {
        biased;
        _ = &mut call => panic!("call completed before a broker response"),
        peer = async {
            let (peer, _) = listener.accept().await.unwrap();
            peer.readable().await.unwrap();
            peer
        } => peer,
    };
    let stop = table.begin_group_stop(ROOM, id, SystemTime::now()).unwrap();
    let commit = stop.suspend(&table, ROOM);
    tokio::pin!(commit);
    assert!(
        futures_util::poll!(&mut commit).is_pending(),
        "the peer has only part of the request"
    );
    let mut peer = DescriptorStream::new(peer);
    let received = tokio::select! {
        biased;
        _ = &mut call => panic!("call completed before a broker response"),
        frame = peer.read_frame::<RequestEnvelope>(FrameLimits::default()) => frame.unwrap().0,
    };
    assert!(
        matches!(received.request, BrokerRequest::Invoke { invocation, .. } if invocation.input["text"] == payload)
    );
    tokio::select! {
        biased;
        _ = &mut call => panic!("call completed before a broker response"),
        exclusive = &mut commit => drop(exclusive.unwrap()),
    }
    table.finish_group_stop(ROOM, id).unwrap();
    assert_eq!(table.ticket(ROOM, SystemTime::now()), FollowTicket::Absent);
    peer.write_frame(
        &ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
        &[],
        FrameLimits::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        call.await.unwrap().result.outcome,
        InvocationOutcome::Succeeded
    );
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
    let (sender, receiver) = dekopon_concurrency::Queue::refusing("gateway.inbound", 8);
    let task = tokio::spawn(gateway.serve(
        receiver,
        std::future::pending(),
        TIMEOUT,
        Collector::new(&[], 4),
    ));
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
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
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
    // This case tests the denied room leave independently of a speaker stopping explicit work.
    send(&sender, followed(first, old));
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
        SlackExperience::Classic,
    )
    .unwrap()
    .with_generation(generation);
    let identity = transport.connect().await.unwrap();
    (transport, identity)
}

#[tokio::test]
async fn a_bare_room_stop_cancels_its_senders_explicit_turn_independently_of_leave() {
    for invited in [false, true] {
        let directory = temporary();
        let (_, routes) = room_config(directory.path(), false).await;
        let route = &routes.routes()[0];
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
        let original = table.ticket(&key, SystemTime::now());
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
        assert_eq!(matches!(msg.message_id, MessageId::Follow(..)), invited);
        let (sender, task) = start_gateway(
            Arc::new(running),
            generation,
            Some(identity),
            Arc::new(RecordingDriver::default()),
        );
        send(&sender, msg);
        tokio::time::timeout(TIMEOUT, admission.cancellation().cancelled())
            .await
            .expect("a sender can cancel their explicit turn before the leave decision");
        if invited {
            let leave = Exchange::accept(&listener).await;
            assert_leave(&leave.request, ALICE, FIRST);
            leave
                .answer(ResponseEnvelope::invocation(
                    record_result(InvocationOutcome::Denied, None),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                ))
                .await;
        }
        finish_gateway(sender, task).await;
        assert_eq!(table.ticket(&key, SystemTime::now()), original);
        let next = listener.accept();
        tokio::pin!(next);
        assert!(futures_util::poll!(next.as_mut()).is_pending());
    }
}

#[tokio::test]
async fn private_thread_follow_keeps_neighbor_quiet_and_explicit_turn_native() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"][0]["transport"] = json!(TRANSPORT);
    doc["routes"][0]["conversation"] = json!({"kind": ["channel"]});
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode", "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"memory": {"path": directory.path().join("journal")},
        "assets": {"path": directory.path().join("assets")},
        "durable": {"path": directory.path().join("state").join("state.sqlite")}});
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let mut thread = native_message(ALICE, FIRST, FIRST, "invite");
    thread.conversation.kind = ConversationKind::Thread;
    let key = routes.routes()[0].follow_key(&thread.conversation);
    let table = Arc::new(FollowTable::restored(None, Vec::new(), SystemTime::now()));
    table
        .stay_and_write(&key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    let old = invitation(&table, &key);
    let generation = CurrentGeneration::boot(Arc::clone(&routes), Arc::default());
    generation.set_follow(Some(Arc::clone(&table)));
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
    assert!(matches!(followed.message_id, MessageId::Follow(_, id) if id == old));
    assert_eq!(followed.conversation.thread.as_deref(), Some(FIRST));
    let explicit = next_message(&mut slack).await;
    assert!(matches!(explicit.message_id, MessageId::Native(ref id) if id == NEXT));
    assert_eq!(explicit.conversation.thread.as_deref(), Some(FIRST));
    thread.conversation.thread = Some(SECOND.to_owned());
    let second_key = routes.routes()[0].follow_key(&thread.conversation);
    table
        .stay_and_write(&second_key, FollowHome::Memory, SystemTime::now())
        .unwrap();
    let second = invitation(&table, &second_key);
    let reaction = tokio::time::timeout(TIMEOUT, slack.next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(reaction, TransportEvent::FollowLeave { private_thread: true, invitation, conversation, .. }
        if invitation == second && conversation.thread.as_deref() == Some(SECOND))
    );
}

#[tokio::test]
async fn a_private_root_carries_room_text_but_no_follow_and_a_redelivered_root_no_invitation() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"][0]["transport"] = json!(TRANSPORT);
    doc["routes"][0]["conversation"] = json!({"kind": "any"});
    doc["routes"][0]["memory"] = json!({"mode": "persistent"});
    doc["transports"][0] = json!({"name": TRANSPORT, "kind": "slackSocketMode", "appTokenEnv": "APP", "botTokenEnv": "BOT"});
    doc["sessions"] = json!({"memory": {"path": directory.path().join("journal")},
        "assets": {"path": directory.path().join("assets")},
        "durable": {"path": directory.path().join("state").join("state.sqlite")}});
    let config = resolved(directory.path(), &doc).await;
    let routes = Arc::new(RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap());
    let mut thread = native_message(ALICE, FIRST, FIRST, "");
    thread.conversation.kind = ConversationKind::Thread;
    let key = routes.routes()[0].follow_key(&thread.conversation);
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
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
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
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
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
        assert!(
            job.signal.is_cancelled(),
            "the stopping sender owns the explicit parent"
        );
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
    let mut configured = probe_listing();
    if let dekopon_broker_protocol::BrokerResponse::Capabilities { capabilities, .. } =
        &mut configured.response
    {
        capabilities.push(capability("gateway-actions.start-read-only-probe-job"));
    }
    baseline.answer(configured).await;
    let start = Exchange::accept(&listener).await;
    assert!(
        matches!(&start.request.request, BrokerRequest::Invoke { invocation, .. } if invocation.capability.as_str() == "gateway-actions.start-read-only-probe-job")
    );
    start
        .answer(ResponseEnvelope::invocation(
            record_success(),
            vec![],
            vec![],
            vec![],
        ))
        .await;
    let child = Exchange::accept(&listener).await;
    assert!(
        matches!(&child.request.request, BrokerRequest::Capabilities {attestation: Some(claim), ..}
        if claim.scope.as_ref().is_some_and(|scope| scope.trigger == dekopon_broker_protocol::Trigger::Probe))
    );
    assert_eq!(jobs.list(&owner).len(), 1);
    send(
        &sender,
        followed(native_message(ALICE, STOP, FIRST, "stop"), old),
    );
    let leave = Exchange::accept(&listener).await;
    assert_leave(&leave.request, ALICE, FIRST);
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
