use super::*;

#[tokio::test(start_paused = true)]
async fn an_empty_answer_with_a_progress_message_posts_a_fresh_reply() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let mut runner = runner(broker, ModelScript::forbidden(), 4);
    let mut route = route(model_config());
    route.indicators.insert(
        ConversationKind::DirectMessage,
        Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                mode: LivenessMode::Native,
                progress: ProgressSurface::Message,
                ..LivenessSettings::default()
            },
            ..ResolvedLiveness::default()
        }),
    );
    let driver = Arc::new(RecordingDriver::default().with_progress(4000, Duration::ZERO));
    let mut inbound = message("question");
    inbound.liveness = Some(pretend_target(1));
    let (model, session) = begin_parked_turn_with_answer(
        &mut runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
        answer(""),
    )
    .await;
    tokio::time::advance(Duration::from_secs(16)).await;
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    assert!(
        driver
            .calls()
            .iter()
            .any(|call| matches!(call, DriverCall::Progress(ProgressCall::Post { .. }))),
        "{:?}",
        driver.calls()
    );
    model.release_next();
    session.await.expect("the empty turn unwinds");
    let calls = driver.calls();
    let deleted = calls
        .iter()
        .position(|call| matches!(call, DriverCall::Progress(ProgressCall::Delete { .. })))
        .expect("the progress surface was removed");
    let replied = calls
        .iter()
        .position(|call| {
            matches!(
                call,
                DriverCall::Reply { text, .. } if text == crate::session::EMPTY_ANSWER_REPLY
            )
        })
        .expect("the stop line was a fresh reply");
    assert!(deleted < replied, "{calls:?}");
    assert!(
        !calls
            .iter()
            .any(|call| matches!(call, DriverCall::Progress(ProgressCall::Finalize { .. })))
    );
    assert_eq!(driver.replies(), [crate::session::EMPTY_ANSWER_REPLY]);
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_progress_finalizes_with_the_rejected_batch_count_and_limit() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![probe_listing(), upper_proposal("unexpected")],
    )
    .await;
    let mut runner = runner(broker, ModelScript::forbidden(), 4);
    let mut route = route(model_config());
    route.follow = true;
    route.indicators.insert(
        ConversationKind::GroupDirectMessage,
        Arc::new(ResolvedLiveness {
            settings: LivenessSettings {
                mode: LivenessMode::Native,
                progress: ProgressSurface::Message,
                ..LivenessSettings::default()
            },
            ..ResolvedLiveness::default()
        }),
    );
    let mut inbound = group_turn("u9xyz", "1700000000.000001");
    inbound.assets.clear();
    inbound.message_id = MessageId::Follow("1700000000.000001".into(), 0);
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    table
        .stay_and_write(
            &route.follow_key(&inbound.conversation),
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
        )
        .expect("follow is active");
    Arc::get_mut(&mut runner)
        .expect("test owns the runner")
        .follow = Some(table);
    inbound.reply = ReplyTarget::Slack {
        channel: "d0123abc".into(),
        thread_ts: Some("1700000000.000001".into()),
    };
    inbound.liveness = Some(LivenessTarget::Slack {
        channel_id: "d0123abc".into(),
        thread_ts: "1700000000.000001".into(),
        message_ts: "1700000000.000001".into(),
        initiator_user_id: "u9xyz".into(),
        initiator_team_id: "T0123ABC".to_owned(),
        conversation_id: inbound.conversation.key(),
    });
    let posted = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&posted);
    let mock = spawn_http_mock(move |path, _| {
        if path == "/api/chat.postMessage" {
            signal.notify_one();
        }
        json!({"ok":true,"channel":"d0123abc","ts":"1700000000.000002"})
    });
    let calls = (0..11)
        .map(|i| ModelToolCall {
            id: format!("call-{i}").into(),
            kind: "function".into(),
            function: ModelFunctionCall {
                name: "bash".into(),
                arguments: json!({"command": "probe upper --text nope"}).to_string(),
            },
        })
        .collect();
    let (model, session) = begin_parked_turn_with_answer(
        &mut runner,
        route,
        inbound,
        slack(&mock.base).driver(),
        AssistantTurn::new(None, calls, None),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), posted.notified())
        .await
        .expect("one Slack progress post");
    model.release_next();
    session.await.expect("the rejected turn unwinds");
    let calls = mock.calls();
    assert_eq!(
        calls
            .iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .count(),
        1
    );
    let edits = calls
        .iter()
        .filter(|(path, _)| path == "/api/chat.update")
        .collect::<Vec<_>>();
    let [(_, edit)] = edits.as_slice() else {
        panic!("one terminal edit: {calls:?}")
    };
    let edit: Value = serde_json::from_str(edit).expect("Slack update body");
    assert_eq!(edit["ts"], "1700000000.000002");
    assert_eq!(
        edit["text"],
        "I proposed 11 tool calls in one model turn, but the limit is 10. None of those calls ran."
    );
    assert!(
        observed.try_recv().is_ok(),
        "the broker listed capabilities"
    );
    assert!(
        matches!(
            observed.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ),
        "the live broker received no rejected tool"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_opted_in_script_note_posts_with_automatic_progress_off() {
    let directory = temporary();
    let (broker, reached, release) = parked_broker(
        directory.path(),
        vec![
            ResponseEnvelope::capabilities(
                vec![
                    capability("gateway-actions.progress"),
                    capability("probe.upper"),
                ],
                vec!["chat-progress".into(), "probe".into()],
                BTreeMap::new(),
            ),
            invoked(
                "gateway-actions.progress",
                json!({"text": "rendering the image", "eta": 40}),
            ),
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
            upper_proposal("hi"),
        ],
        ResponseEnvelope::invocation(
            record_result(InvocationOutcome::Succeeded, None),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        ),
    )
    .await;
    let models = ModelScript::new([
        script_call("chat-progress \"rendering the image\" --eta 40; probe upper --text hi"),
        answer("done"),
    ]);
    let runner = runner(broker, models, 4);
    let settings = LivenessSettings {
        mode: LivenessMode::Native,
        progress: ProgressSurface::Off,
        ..LivenessSettings::default()
    };
    let mut route = route(model_config());
    route.progress_detail = ProgressDetail::Off;
    route.indicators.insert(
        ConversationKind::DirectMessage,
        Arc::new(ResolvedLiveness {
            settings,
            ..ResolvedLiveness::default()
        }),
    );
    let driver = Arc::new(RecordingDriver::default().with_progress(4000, Duration::ZERO));
    let mut inbound = message("render an image");
    inbound.liveness = Some(pretend_target(1));
    let session = tokio::spawn(run_session(
        runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    tokio::time::timeout(Duration::from_secs(10), reached.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !driver.calls().iter().any(|call| matches!(call, DriverCall::Progress(ProgressCall::Post { text, .. }) if text == "rendering the image (~40 s)…")) {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(10), session)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn one_run_renders_at_off_plain_and_detailed_without_invented_capability_names() {
    for detail in [
        ProgressDetail::Off,
        ProgressDetail::Plain,
        ProgressDetail::Detailed,
    ] {
        let directory = temporary();
        let (broker, _observed) = stub_broker(
            directory.path(),
            vec![
                probe_listing(),
                refused_command("unknown command"),
                upper_proposal("hi"),
                ResponseEnvelope::invocation(
                    record_result(InvocationOutcome::Succeeded, None),
                    vec![],
                    vec![],
                    vec![],
                ),
            ],
        )
        .await;
        let models = ModelScript::new([
            script_call("zarquon-ungranted --text hi; probe upper --text hi"),
            answer("done"),
        ]);
        let mut route = route(model_config());
        route.progress_detail = detail;
        route.indicators.insert(
            ConversationKind::DirectMessage,
            Arc::new(ResolvedLiveness {
                settings: LivenessSettings {
                    mode: LivenessMode::Native,
                    progress: ProgressSurface::Message,
                    ..LivenessSettings::default()
                },
                ..ResolvedLiveness::default()
            }),
        );
        let driver = Arc::new(RecordingDriver::default().with_progress(4000, Duration::ZERO));
        let mut inbound = message("try the commands");
        inbound.liveness = Some(pretend_target(1));
        run_session(
            runner(broker, models, 4),
            route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        let calls = driver.calls();
        let lines: Vec<_> = calls
            .iter()
            .filter_map(|call| match call {
                DriverCall::Progress(
                    ProgressCall::Post { text, .. } | ProgressCall::Edit { text, .. },
                ) => Some(text.as_str()),
                DriverCall::Progress(
                    ProgressCall::Delete { .. } | ProgressCall::Finalize { .. },
                )
                | DriverCall::Reply { .. }
                | DriverCall::Typing { .. }
                | DriverCall::Status { .. }
                | DriverCall::Stream(_)
                | DriverCall::Reaction { .. }
                | DriverCall::Seen { .. }
                | DriverCall::CancelAck { .. } => None,
            })
            .collect();
        assert!(
            lines.iter().all(|text| !text.contains("zarquon")),
            "{calls:?}"
        );
        match detail {
            ProgressDetail::Off => assert!(lines.is_empty(), "{calls:?}"),
            ProgressDetail::Plain | ProgressDetail::Detailed => {
                assert!(
                    lines.iter().any(|text| text.contains("Working")),
                    "{calls:?}"
                );
                assert!(
                    lines.iter().any(|text| text.contains("Running")),
                    "{calls:?}"
                );
                assert_eq!(
                    lines
                        .iter()
                        .any(|text| text.contains("turn ") || text.contains("of 4")),
                    detail == ProgressDetail::Detailed,
                    "{calls:?}"
                );
                assert!(
                    matches!(calls.last(), Some(DriverCall::Progress(ProgressCall::Finalize { text, .. })) if text == "done"),
                    "{calls:?}"
                );
            }
        }
    }
}
