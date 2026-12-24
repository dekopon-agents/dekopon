use super::*;
use dekopon_agent::progress::FOLLOW_ACTIVITY_DELAY;

fn start_native_follow(
    kind: ConversationKind,
    broker: ResolvedBroker,
    model: Arc<InterruptibleModel>,
    http: &HttpMock,
    mail_notices: crate::config::MailNotices,
) -> tokio::task::JoinHandle<()> {
    let mut runner = runner_with(broker, Arc::new(model), 4);
    let mut route = route(model_config());
    route.mail_notices = mail_notices;
    route.follow = true;
    route.indicators.insert(
        kind,
        Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                mode: LivenessMode::Native,
                progress: ProgressSurface::Message,
                ..LivenessSettings::default()
            },
            ..ResolvedLiveness::default()
        }),
    );
    let root = "1700000000.000001";
    let mut inbound = group_turn("u1", root);
    inbound.assets.clear();
    inbound.conversation.kind = kind;
    inbound.conversation.thread = Some(root.into());
    inbound.slack_private_follow = kind == ConversationKind::Thread;
    inbound.addressed = Some(false);
    inbound.reply = ReplyTarget::Slack {
        channel: "DEV".into(),
        thread_ts: Some(root.into()),
    };
    inbound.liveness = Some(LivenessTarget::Slack {
        channel_id: "DEV".into(),
        thread_ts: root.into(),
        message_ts: root.into(),
        initiator_user_id: "U1".into(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: inbound.conversation.key(),
    });
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        vec![],
        SystemTime::now(),
    ));
    let key = route.follow_key(&inbound.conversation);
    table
        .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
        .unwrap();
    inbound.message_id = MessageId::Follow(
        root.into(),
        table.ticket(&key, SystemTime::now()).invitation().unwrap(),
    );
    Arc::get_mut(&mut runner).unwrap().follow = Some(table);

    let transport = slack_with(
        &http.base,
        SlackExperience::Agent,
        LivenessConfig::default(),
    );
    tokio::spawn(run_session(runner, route, inbound, transport.driver()))
}

#[tokio::test(flavor = "multi_thread")]
async fn quick_broker_help_followed_by_decline_keeps_native_slack_quiet() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            ResponseEnvelope::command_run(dekopon_broker_protocol::CommandRunOutcome::Rendered {
                stdout: "Usage: probe upper --text TEXT".into(),
                stderr: String::new(),
                status: 0,
            }),
        ],
    )
    .await;
    let model =
        InterruptibleModel::at_request([script_call("probe upper --help"), decline_reply()], 2);
    let http = spawn_http_mock(|_, _| json!({"ok":true}));
    let session = start_native_follow(
        ConversationKind::Thread,
        broker,
        Arc::clone(&model),
        &http,
        crate::config::MailNotices::Gateway,
    );
    model.wait_until_entered().await;
    model.release();
    session.await.unwrap();
    assert!(matches!(
        observed.try_recv().unwrap().request,
        BrokerRequest::Capabilities { .. }
    ));
    assert!(matches!(
        observed.try_recv().unwrap().request,
        BrokerRequest::Run { .. }
    ));
    assert!(http.calls().is_empty(), "{:?}", http.calls());
}

#[tokio::test(flavor = "multi_thread")]
async fn counting_mail_before_a_declined_follow_keeps_native_slack_quiet() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            super::mail_count::mail_listing(&["mail.list"]),
            super::mail_count::listed(record_success()),
        ],
    )
    .await;
    let model = InterruptibleModel::new([decline_reply()]);
    let http = spawn_http_mock(|_, _| json!({"ok":true}));
    let session = start_native_follow(
        ConversationKind::Thread,
        broker,
        Arc::clone(&model),
        &http,
        crate::config::MailNotices::Command,
    );
    model.wait_until_entered().await;
    model.release();
    session.await.unwrap();
    assert!(matches!(
        observed.try_recv().unwrap().request,
        BrokerRequest::Capabilities { .. }
    ));
    assert!(matches!(
        observed.try_recv().unwrap().request,
        BrokerRequest::Run { .. }
    ));
    assert!(http.calls().is_empty(), "{:?}", http.calls());
}

#[tokio::test]
async fn slack_agent_follows_open_native_stop_on_capability_work_without_a_progress_grant() {
    for kind in [
        ConversationKind::GroupDirectMessage,
        ConversationKind::Thread,
    ] {
        let directory = temporary();
        let (broker, reached, release) = parked_broker(
            directory.path(),
            vec![probe_listing(), upper_proposal("hi")],
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
        )
        .await;
        let model = InterruptibleModel::at_request(
            [script_call("probe upper --text hi"), answer("done")],
            2,
        );
        let root = "1700000000.000001";
        let working = Arc::new(tokio::sync::Notify::new());
        let signal = Arc::clone(&working);
        let http = spawn_http_mock(move |path, _| {
            if path == "/api/agents.sessions.setStatus" {
                signal.notify_one();
            }
            json!({"ok":true, "channel":"DEV", "ts":"1700000000.000002"})
        });
        let session = start_native_follow(
            kind,
            broker,
            Arc::clone(&model),
            &http,
            crate::config::MailNotices::Gateway,
        );
        tokio::time::timeout(Duration::from_secs(10), reached.notified())
            .await
            .expect("the first command reached the broker");
        step_clock(FOLLOW_ACTIVITY_DELAY).await;
        let opened = tokio::time::timeout(Duration::from_secs(4), working.notified()).await;
        let before_reply = http.calls();
        release.notify_one();
        model.wait_until_entered().await;
        model.release();
        session.await.unwrap();
        opened.expect("Working while the first command is still running");
        let calls = http.calls();
        assert_eq!(calls.len(), 3, "{kind:?}: {calls:?}");
        assert_eq!(before_reply, calls[..1]);
        assert_eq!(calls[0].0, "/api/agents.sessions.setStatus");
        assert_eq!(
            serde_json::from_str::<Value>(&calls[0].1).unwrap(),
            json!({
                "status": "processing", "channel_id":"DEV", "thread_ts":root, "initiator_user_id":"U1"
            })
        );
        assert_eq!(calls[1].0, "/api/chat.postMessage");
        assert_eq!(
            serde_json::from_str::<Value>(&calls[1].1).unwrap()["text"],
            "done"
        );
        assert_eq!(calls[2].0, "/api/agents.sessions.setStatus");
        assert_eq!(
            serde_json::from_str::<Value>(&calls[2].1).unwrap()["status"],
            "active"
        );
    }
}

#[tokio::test]
async fn slack_agent_keeps_native_stop_through_retry_and_every_answer_part() {
    use crate::progress::{ProgressInputs, ProgressPolicy, Terminal, Visibility};
    use dekopon_agent::{ProgressEvent, ProgressSink};

    for retry in [false, true] {
        let shown = Arc::new(tokio::sync::Notify::new());
        let notify = Arc::clone(&shown);
        let http = spawn_http_mock(move |path, _| {
            if path == "/api/assistant.threads.setStatus" {
                notify.notify_one();
            }
            json!({"ok":true, "channel":"C1", "ts":"1700000000.000002"})
        });
        let root = "1700000000.000001";
        let transport = slack_with(
            &http.base,
            SlackExperience::Agent,
            LivenessConfig::default(),
        );
        let (mut policy, sink) = ProgressPolicy::start(ProgressInputs {
            tracking: Default::default(),
            driver: transport.driver(),
            target: Some(LivenessTarget::Slack {
                channel_id: "C1".into(),
                thread_ts: root.into(),
                message_ts: root.into(),
                initiator_user_id: "U1".into(),
                initiator_team_id: "T0123ABC".to_owned(),
                conversation_id: format!("C1:{root}"),
            }),
            reply: ReplyTarget::Slack {
                channel: "C1".into(),
                thread_ts: Some(root.into()),
            },
            transport: "slack".into(),
            detail: ProgressDetail::Plain,
            settings: LivenessSettings {
                mode: LivenessMode::Native,
                status_text: true,
                ..LivenessSettings::default()
            },
            keep_alive: KeepAlive::default(),
            liveness: Arc::new(ResolvedLiveness::default()),
            cancellation: crate::session::SessionCancellation::new(),
            max_duration: None,
            visibility: Visibility::Normal,
            answer: crate::progress::AnswerPlace::Progress,
            sign: None,
        });
        if retry {
            sink.emit(ProgressEvent::Started {
                agent: "tester".into(),
                max_steps: 8,
            });
            sink.emit(ProgressEvent::Retrying {
                deadline: tokio::time::Instant::now() + Duration::from_secs(60),
            });
            tokio::time::timeout(Duration::from_secs(5), shown.notified())
                .await
                .expect("retry shows status text");
        }
        let answer = OutboundReply::text("x".repeat(15_000));
        assert!(policy.terminal(Terminal::Answered(answer)).await.accepted());
        let calls = http.calls();
        let events: Vec<_> = calls
            .iter()
            .map(|(path, body)| match path.as_str() {
                "/api/chat.postMessage" => "post".to_owned(),
                "/api/agents.sessions.setStatus" => {
                    serde_json::from_str::<Value>(body).unwrap()["status"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                }
                "/api/assistant.threads.setStatus" => "status text".to_owned(),
                other => panic!("unexpected call {other}"),
            })
            .collect();
        let mut expected = vec!["processing"];
        if retry {
            expected.extend(["status text", "status text"]);
        }
        expected.extend(["post", "post", "active"]);
        assert_eq!(events, expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_auto_posts_only_the_answer_and_uses_same_session_native_refusal_fallback() {
    use crate::progress::{ProgressInputs, ProgressPolicy, Terminal};
    use dekopon_agent::{ProgressEvent, ProgressSink};

    for refused in [false, true] {
        let socket = spawn_socket_mock(vec![events_envelope(
            "envelope-1",
            direct_message("u9xyz", "1700000000.000001", "handle this"),
        )]);
        let socket_url = socket.url.clone();
        let http = spawn_http_mock(move |path, _body| match path {
            "/api/auth.test" => json!({"ok": true, "user_id": BOT_USER, "team_id": TEAM}),
            "/api/apps.connections.open" => json!({"ok": true, "url": socket_url.clone()}),
            "/api/agents.sessions.setStatus" if refused => {
                json!({"ok": false, "error": "feature_disabled"})
            }
            "/api/agents.sessions.setStatus" | "/api/reactions.add" | "/api/reactions.remove" => {
                json!({"ok": true})
            }
            "/api/chat.postMessage" => {
                json!({"ok": true, "channel": "d0123abc", "ts": "1700000000.000002"})
            }
            _ => json!({"ok": false, "error": "unknown_method"}),
        });
        let settings = LivenessConfig {
            mode: Some(LivenessMode::Native),
            reaction: Some(crate::config::ReactionConfig {
                working: Some(WorkingReaction::Auto),
                ..Default::default()
            }),
            ..LivenessConfig::default()
        };
        let mut transport = slack_with(&http.base, SlackExperience::Agent, settings.clone());
        transport.connect().await.expect("Slack connects");
        let message = next_message(&mut transport).await;
        let keep_alive = KeepAlive {
            at: vec![Duration::from_millis(20)],
            every: Duration::from_millis(20),
            max: 2,
        };
        let liveness = Arc::new(ResolvedLiveness {
            settings: settings.settings(),
            keep_alive: keep_alive.clone(),
            ..ResolvedLiveness::default()
        });
        let (mut policy, sink) = ProgressPolicy::start(ProgressInputs {
            tracking: Default::default(),
            driver: transport.driver(),
            target: message.liveness,
            reply: message.reply,
            transport: "slack".to_owned(),
            detail: ProgressDetail::Plain,
            settings: settings.settings(),
            keep_alive,
            liveness,
            cancellation: crate::session::SessionCancellation::new(),
            max_duration: None,
            visibility: crate::progress::Visibility::Normal,
            answer: crate::progress::AnswerPlace::Progress,
            sign: None,
        });
        sink.emit(ProgressEvent::Started {
            agent: "tester".to_owned(),
            max_steps: 8,
        });
        for turn in 1..=4 {
            sink.emit(ProgressEvent::Answered {
                turn,
                tool_calls: 1,
                duration: Duration::from_millis(1),
                first_delta: None,
            });
        }
        let established = if refused {
            "/api/reactions.add"
        } else {
            "/api/agents.sessions.setStatus"
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            while !http.calls().iter().any(|(path, _)| path == established) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("native indicator or configured fallback starts in this session");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !http
                .calls()
                .iter()
                .any(|(path, _)| path == "/api/chat.postMessage")
        );
        assert!(
            policy
                .terminal(Terminal::Answered(OutboundReply::text("complete answer")))
                .await
                .accepted()
        );
        let cleaned = if refused {
            "/api/reactions.remove"
        } else {
            "/api/agents.sessions.setStatus"
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let count = http
                    .calls()
                    .iter()
                    .filter(|(path, _)| path == cleaned)
                    .count();
                if count == if refused { 1 } else { 2 } {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("indicator cleanup completes");
        let calls = http.calls();
        let posts = calls
            .iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .collect::<Vec<_>>();
        assert_eq!(posts.len(), 1, "{calls:?}");
        let answer: Value = serde_json::from_str(&posts[0].1).expect("JSON answer");
        assert_eq!(answer["text"], "complete answer");
        assert_eq!(answer["thread_ts"], "1700000000.000001");
        assert!(!calls.iter().any(|(path, _)| path == "/api/chat.update"));
        if refused {
            assert_eq!(
                calls
                    .iter()
                    .filter(|(path, _)| path == "/api/agents.sessions.setStatus")
                    .count(),
                1
            );
            assert!(transport.driver().status().is_none());
        } else {
            assert!(
                !calls
                    .iter()
                    .any(|(path, _)| path.starts_with("/api/reactions."))
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_permanently_degrades_agent_status_to_owned_tangerine_reactions() {
    let socket = spawn_socket_mock(vec![
        events_envelope(
            "envelope-1",
            direct_message("u9xyz", "1700000000.000001", "first"),
        ),
        events_envelope(
            "envelope-2",
            direct_message("u9xyz", "1700000000.000002", "second"),
        ),
    ]);
    let socket_url = socket.url.clone();
    let http = spawn_http_mock(move |path, _body| match path {
        "/api/auth.test" => json!({"ok": true, "user_id": BOT_USER, "team_id": TEAM}),
        "/api/apps.connections.open" => json!({"ok": true, "url": socket_url.clone()}),
        "/api/agents.sessions.setStatus" => json!({"ok": false, "error": "feature_disabled"}),
        "/api/reactions.add" | "/api/reactions.remove" => json!({"ok": true}),
        _ => json!({"ok": false, "error": "unknown_method"}),
    });
    let mut transport = slack_with(
        &http.base,
        SlackExperience::Agent,
        LivenessConfig::default(),
    );
    transport.connect().await.expect("Slack connects");
    let driver = transport.driver();

    for session in 0..2 {
        let target = next_message(&mut transport)
            .await
            .liveness
            .expect("liveness target");
        match driver.status() {
            Some(status) => {
                assert_eq!(session, 0, "the refusal is remembered across sessions");
                assert!(
                    driver.reaction().is_some(),
                    "the policy selects fallback or additive reactions"
                );
                let refused = status
                    .set(&target, Status::Working)
                    .await
                    .expect_err("an installation without Agent sessions refuses the status");
                assert!(
                    matches!(&refused, TransportError::Service { code } if code == "feature_disabled"),
                    "{refused:?}"
                );
            }
            None => assert_eq!(session, 1, "the first session must still try the status"),
        }
        let reaction = driver
            .reaction()
            .expect("the refused installation falls back to the reaction");
        reaction
            .set(&target, true)
            .await
            .expect("reaction fallback succeeds");
        reaction
            .set(&target, false)
            .await
            .expect("owned reaction is removed");
    }

    let calls = http.calls();
    assert_eq!(
        calls
            .iter()
            .filter(|(path, _)| path == "/api/agents.sessions.setStatus")
            .count(),
        1,
        "feature_disabled trips one installation-wide breaker"
    );
    assert_eq!(
        calls
            .iter()
            .filter(|(path, _)| path == "/api/reactions.add")
            .count(),
        2
    );
    assert_eq!(
        calls
            .iter()
            .filter(|(path, _)| path == "/api/reactions.remove")
            .count(),
        2
    );
    for (_, body) in calls
        .iter()
        .filter(|(path, _)| path.starts_with("/api/reactions."))
    {
        let body = serde_json::from_str::<Value>(body).expect("reaction body is JSON");
        assert_eq!(body["name"], "tangerine");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_cleanup_removes_only_a_reaction_this_generation_confirmed_adding() {
    for (case, add_response, added) in [
        (
            "already reacted",
            &br#"{"ok":false,"error":"already_reacted"}"#[..],
            true,
        ),
        ("unreadable add response", &b"not-json"[..], false),
    ] {
        let socket = spawn_socket_mock(vec![events_envelope(
            "envelope-1",
            direct_message("u9xyz", "1700000000.000001", "already marked"),
        )]);
        let socket_url = socket.url.clone();
        let http = spawn_raw_http_mock(move |path| {
            let body = match path {
                "/api/auth.test" => json!({"ok": true, "user_id": BOT_USER, "team_id": TEAM}),
                "/api/apps.connections.open" => json!({"ok": true, "url": socket_url.clone()}),
                "/api/reactions.add" => return (200, "application/json", add_response.to_vec()),
                "/api/reactions.remove" => json!({"ok": true}),
                _ => json!({"ok": false, "error": "unknown_method"}),
            };
            (
                200,
                "application/json",
                serde_json::to_vec(&body).expect("mock response serializes"),
            )
        });
        let mut transport = slack(&http.base);
        transport.connect().await.expect("classic Slack connects");
        let target = next_message(&mut transport)
            .await
            .liveness
            .expect("reaction target");
        let driver = transport.driver();
        let reaction = driver.reaction().expect("the classic fallback reacts");
        let set = reaction.set(&target, true).await;
        assert_eq!(set.is_ok(), added, "{case}: {set:?}");
        reaction
            .set(&target, false)
            .await
            .expect("there is nothing owned to clear");

        assert!(
            !http
                .calls()
                .iter()
                .any(|(path, _)| path == "/api/reactions.remove"),
            "{case}: cleanup ownership comes only from a successful add"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_agent_stop_events_are_acknowledged_and_decoded_as_control_not_prompts() {
    let mut socket = spawn_socket_mock(vec![
        events_envelope(
            "stop-envelope",
            json!({
                "type": "agent_session_stopped",
                "channel": "d0123abc",
                "thread_ts": "1700000000.000001",
                "message_ts": "1700000000.000002",
                "user": "u9xyz"
            }),
        ),
        events_envelope(
            "stop-envelope-alias",
            json!({
                "type": "agent_session_stopped",
                "channel_id": "d0123abc",
                "thread_ts": "1700000000.000003",
                "message_ts": "1700000000.000004",
                "user_id": "u9xyz"
            }),
        ),
    ]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack_with(
        &http.base,
        SlackExperience::Agent,
        LivenessConfig::default(),
    );
    transport.connect().await.expect("Slack Agent connects");

    for (case, thread) in [
        ("native", "1700000000.000001"),
        ("aliased", "1700000000.000003"),
    ] {
        let event = tokio::time::timeout(Duration::from_secs(5), transport.next())
            .await
            .expect("control event arrives")
            .expect("control event decodes");
        let TransportEvent::CancelRequested(stopped) = event else {
            panic!("a {case} native Stop is a session-control event, not a routable message");
        };
        assert_eq!(
            stopped,
            crate::transport::CancelRequest {
                transport: "scientist-slack".to_owned(),
                place: crate::transport::StopPlace::Key(format!("d0123abc:{thread}")),
                subject: "drn:slack:user:t0123abc:u9xyz".to_owned(),
                via: CancelVia::NativeStop,
            },
            "{case}"
        );
    }

    let mut acknowledged = Vec::new();
    for _ in 0..2 {
        let ack = tokio::time::timeout(Duration::from_secs(5), socket.acks.recv())
            .await
            .expect("Stop envelope was acknowledged")
            .expect("mock received the ack");
        acknowledged.push(
            serde_json::from_str::<Value>(&ack).expect("ack is JSON")["envelope_id"]
                .as_str()
                .expect("ack id")
                .to_owned(),
        );
    }
    assert_eq!(acknowledged, ["stop-envelope", "stop-envelope-alias"]);
}
