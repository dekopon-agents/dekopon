use super::*;

#[tokio::test(start_paused = true)]
async fn an_empty_answer_posts_only_the_failure_reply() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let mut runner = runner(broker, ModelScript::forbidden(), 4);
    let route = route(model_config());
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
    model.release_next();
    session.await.expect("the empty turn unwinds");
    assert!(
        !driver
            .calls()
            .iter()
            .any(|call| matches!(call, DriverCall::Progress(_)))
    );
    assert_eq!(driver.replies(), [crate::session::EMPTY_ANSWER_REPLY]);
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_replies_with_the_rejected_batch_count_and_limit() {
    let (capture, _guard) = capture_spans();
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
                progress: ProgressSurface::Off,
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
    let mock =
        spawn_http_mock(|_, _| json!({"ok":true,"channel":"d0123abc","ts":"1700000000.000002"}));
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
    model.release_next();
    session.await.expect("the rejected turn unwinds");
    let failed = capture.events_where("dekopon_gatewayd", &[("message", "gateway.turn.failed")]);
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("error.type"), Some("too-many-tool-calls"));
    assert_eq!(
        failed[0].field("error"),
        Some("model returned 11 tool calls in one step; the maximum is 10")
    );
    let calls = mock.calls();
    assert_eq!(
        calls
            .iter()
            .filter(|(path, _)| path == "/api/chat.postMessage")
            .count(),
        1
    );
    let (_, body) = calls
        .iter()
        .find(|(path, _)| path == "/api/chat.postMessage")
        .unwrap();
    let edit: Value = serde_json::from_str(body).unwrap();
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
async fn no_detail_level_posts_a_tool_message() {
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
                    progress: ProgressSurface::Off,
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
        assert!(
            !calls
                .iter()
                .any(|call| matches!(call, DriverCall::Progress(_))),
            "{calls:?}"
        );
        assert_eq!(driver.replies(), ["done"]);
    }
}
