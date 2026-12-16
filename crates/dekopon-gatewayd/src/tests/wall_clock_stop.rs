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
    inbound.liveness = Some(LivenessTarget::Local { connection: 1 });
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
        driver.calls().iter().any(|call| matches!(
            call,
            dekopon_test_support::DriverCall::Progress(ProgressCall::Post { .. })
        )),
        "{:?}",
        driver.calls()
    );
    model.release_next();
    session.await.expect("the empty turn unwinds");
    let calls = driver.calls();
    let deleted = calls
        .iter()
        .position(|call| {
            matches!(
                call,
                dekopon_test_support::DriverCall::Progress(ProgressCall::Delete { .. })
            )
        })
        .expect("the progress surface was removed");
    let replied = calls.iter().position(|call| matches!(
        call,
        dekopon_test_support::DriverCall::Reply { text, .. } if text == crate::session::EMPTY_ANSWER_REPLY
    )).expect("the stop line was a fresh reply");
    assert!(deleted < replied, "{calls:?}");
    assert!(!calls.iter().any(|call| matches!(
        call,
        dekopon_test_support::DriverCall::Progress(ProgressCall::Finalize { .. })
    )));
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

#[tokio::test(start_paused = true)]
async fn a_wall_clock_stop_names_its_cause_in_chat() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let mut runner = runner(broker, ModelScript::forbidden(), 4);
    let driver = Arc::new(RecordingDriver::default());
    let (model, session) = begin_parked_turn(
        &mut runner,
        timed_route(model_config(), Duration::from_secs(30)),
        message("question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_wall_clock_turn(&model, session).await;
    assert_eq!(driver.replies(), [crate::session::WALL_CLOCK_REPLY]);
}

#[tokio::test(start_paused = true)]
async fn a_wall_clock_stop_seals_the_thread() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _asked) = naming_broker(
        directory.path(),
        &[
            (SUBJECT, "xavier"),
            ("drn:tel:number::16035550100", "other"),
        ],
    )
    .await;
    let mut runner = runner(broker, ModelScript::forbidden(), 4);
    let mut route = persistent_route(model_config(), window());
    route.max_duration = Some(Duration::from_secs(30));
    let mut inbound = message("the long question");
    inbound.conversation.kind = ConversationKind::Thread;
    let driver = Arc::new(RecordingDriver::default());
    let (model, session) = begin_parked_turn(
        &mut runner,
        route.clone(),
        inbound.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let mut queued = inbound.clone();
    queued.subject =
        dekopon_core::AttestedSubject::one("drn:tel:number::16035550100".parse().expect("subject"))
            .unwrap();
    queued.text = "queued question".to_owned();
    run_session(
        Arc::clone(&runner),
        route.clone(),
        queued,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_wall_clock_turn(&model, session).await;
    assert!(runner.pending_notices.lock().is_empty());
    inbound.text = "another question".to_owned();
    run_session(
        runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        driver.replies(),
        [
            crate::session::WALL_CLOCK_REPLY,
            crate::session::SEALED_THREAD_REPLY,
            crate::session::SEALED_THREAD_REPLY
        ]
    );
    assert_eq!(
        capture
            .spans()
            .iter()
            .filter(|(name, fields)| *name == "gateway.message"
                && fields.contains("outcome=\"sealed\""))
            .count(),
        2
    );
    assert_eq!(
        capture
            .events()
            .iter()
            .filter(|(fields, _)| fields.contains("audit.event=\"agent.model.prompt\""))
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn a_sealed_thread_relinquishes_its_claim_and_answers_only_addressed_messages() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let ownership = Arc::new(RecordingThreadOwnership::default());
    let mut runner = runner(broker, ModelScript::forbidden(), 4);
    Arc::get_mut(&mut runner)
        .expect("fixture owns its runner")
        .thread_ownership
        .insert(
            "scientist-slack".to_owned(),
            Arc::clone(&ownership) as Arc<dyn ThreadOwnership>,
        );
    let mut route = route(model_config());
    route.max_duration = Some(Duration::from_secs(30));
    let initial = owned_slack_message("<@u0botbot> question", false);
    let claim = initial.thread_continuation.as_ref().unwrap().claim.clone();
    let driver = Arc::new(RecordingDriver::default());
    let (model, session) = begin_parked_turn(
        &mut runner,
        route.clone(),
        initial,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        ownership.claimed.lock().as_slice(),
        std::slice::from_ref(&claim)
    );
    finish_wall_clock_turn(&model, session).await;
    assert_eq!(*ownership.revoked.lock(), [claim]);
    run_session(
        Arc::clone(&runner),
        route.clone(),
        owned_slack_message("unaddressed follow-up", true),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), [crate::session::WALL_CLOCK_REPLY]);
    run_session(
        runner,
        route,
        owned_slack_message("<@u0botbot> addressed follow-up", false),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        driver.replies().last().unwrap(),
        crate::session::SEALED_THREAD_REPLY
    );
}

async fn fresh_after_wall_clock(kind: ConversationKind) {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let mut runner = runner(broker, ModelScript::new([answer("old answer")]), 4);
    let mut route = persistent_route(model_config(), window());
    route.max_duration = Some(Duration::from_secs(30));
    let mut inbound = message("old question");
    inbound.conversation.kind = kind;
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        route.clone(),
        inbound.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    inbound.text = "long question".to_owned();
    let (model, session) = begin_parked_turn(
        &mut runner,
        route.clone(),
        inbound.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_wall_clock_turn(&model, session).await;
    let next = ModelScript::new([answer("fresh answer")]);
    Arc::get_mut(&mut runner).unwrap().models =
        Arc::new(ModelCache::new(Arc::new(Arc::clone(&next))));
    inbound.text = "new question".to_owned();
    run_session(
        runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies().last().unwrap(), "fresh answer");
    let prompt = next.prompt(0);
    assert_eq!(prompt.len(), 2);
    assert_eq!(prompt[1], ("user".to_owned(), "[gateway: unmapped participant]\n[gateway: the previous turn stopped before answering: it reached its time limit. Capability calls already made were not undone.]\nnew question".to_owned()));
}

#[tokio::test(start_paused = true)]
async fn a_wall_clock_stop_in_a_channel_starts_fresh_and_is_never_refused() {
    fresh_after_wall_clock(ConversationKind::Channel).await;
}

#[tokio::test(start_paused = true)]
async fn a_dm_after_a_wall_clock_stop_starts_fresh_with_a_notice() {
    fresh_after_wall_clock(ConversationKind::DirectMessage).await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_seal_leaves_the_stop_notice_for_the_next_turn() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let mut runner = journaled_runner(broker, Arc::new(ModelScript::forbidden()), journal.path());
    let mut route = persistent_route(model_config(), window());
    route.max_duration = Some(Duration::from_secs(30));
    let mut inbound = message("long question");
    inbound.conversation.kind = ConversationKind::Thread;
    let stem = ConversationKey::of(&route.agent, &route.transport, &inbound.conversation, None)
        .journal_stem();
    let marker = journal.path().join(format!(
        "{}.sealed",
        stem.split_once('/').expect("agent stem").1
    ));
    let driver = Arc::new(RecordingDriver::default());
    let (model, session) = begin_parked_turn(
        &mut runner,
        route.clone(),
        inbound.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    std::fs::create_dir(&marker).unwrap();
    finish_wall_clock_turn(&model, session).await;
    std::fs::remove_dir(&marker).unwrap();
    let next = ModelScript::new([answer("fresh answer")]);
    Arc::get_mut(&mut runner).unwrap().models =
        Arc::new(ModelCache::new(Arc::new(Arc::clone(&next))));
    inbound.text = "next question".to_owned();
    run_session(
        runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies().last().unwrap(), "fresh answer");
    assert!(next.prompt(0).iter().any(|(_, text)| text.ends_with("[gateway: the previous turn stopped before answering: it reached its time limit. Capability calls already made were not undone.]\nnext question")));
}

#[tokio::test(start_paused = true)]
async fn a_sealed_conversation_stays_sealed_after_a_restart() {
    for kind in [ConversationKind::Thread, ConversationKind::DirectMessage] {
        let directory = temporary();
        let journal = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
        let first = ModelScript::new([answer("old answer")]);
        let mut runner = journaled_runner(broker.clone(), Arc::new(first), journal.path());
        let mut route = persistent_route(model_config(), window());
        route.max_duration = Some(Duration::from_secs(30));
        let mut inbound = message("old question");
        inbound.conversation.kind = kind;
        let driver = Arc::new(RecordingDriver::default());
        run_session(
            Arc::clone(&runner),
            route.clone(),
            inbound.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        inbound.text = "long question".to_owned();
        let (model, session) = begin_parked_turn(
            &mut runner,
            route.clone(),
            inbound.clone(),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        finish_wall_clock_turn(&model, session).await;
        drop(runner);
        let next = match kind {
            ConversationKind::Thread => ModelScript::forbidden(),
            ConversationKind::DirectMessage => ModelScript::new([answer("fresh answer")]),
            ConversationKind::GroupDirectMessage | ConversationKind::Channel => unreachable!(),
        };
        let restarted = journaled_runner(broker, Arc::new(Arc::clone(&next)), journal.path());
        inbound.text = "after restart".to_owned();
        run_session(
            restarted,
            route,
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        match kind {
            ConversationKind::Thread => {
                assert_eq!(
                    driver.replies().last().unwrap(),
                    crate::session::SEALED_THREAD_REPLY
                );
                assert_eq!(next.requests(), 0);
            }
            ConversationKind::DirectMessage => {
                assert_eq!(next.prompt(0).len(), 3);
                assert_eq!(
                    next.prompt(0)[2],
                    (
                        "user".to_owned(),
                        "[gateway: unmapped participant]\nafter restart".to_owned()
                    )
                );
            }
            ConversationKind::GroupDirectMessage | ConversationKind::Channel => unreachable!(),
        }
    }
}
