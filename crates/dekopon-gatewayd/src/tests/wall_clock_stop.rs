use super::*;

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

#[derive(Clone, Copy, Debug)]
enum Kept {
    InMemory,
    Journaled,
    Restarted,
}

const TIMED_OUT: &str = "[gateway: the previous turn stopped before answering: it reached its time limit. Capability calls already made were not undone.]";

#[tokio::test]
async fn a_chat_keeps_its_history_and_the_cut_request_after_a_wall_clock_stop() {
    for kind in [
        ConversationKind::DirectMessage,
        ConversationKind::GroupDirectMessage,
        ConversationKind::Channel,
    ] {
        for kept in [Kept::InMemory, Kept::Journaled, Kept::Restarted] {
            let directory = temporary();
            let journal = temporary();
            let (broker, _) =
                stub_broker(directory.path(), listings(4, &["cli-probe.upper"])).await;
            let model = InterruptibleModel::at_request(
                [
                    answer("old answer"),
                    script_call("printf %s%s kum quat"),
                    answer("carried on"),
                    answer("again"),
                ],
                3,
            );
            let start = || -> Arc<SessionRunner> {
                let models = Arc::new(Arc::clone(&model));
                match kept {
                    Kept::InMemory => runner_with(broker.clone(), models, 4),
                    Kept::Journaled | Kept::Restarted => {
                        journaled_runner(broker.clone(), models, journal.path())
                    }
                }
            };
            let mut runner = start();
            let mut route = persistent_route(model_config(), window());
            route.max_duration = Some(Duration::from_secs(5));
            let driver = Arc::new(RecordingDriver::default());
            let ask = |runner: &Arc<SessionRunner>, text: &str| {
                let mut inbound = message(text);
                inbound.conversation.kind = kind;
                run_session(
                    Arc::clone(runner),
                    route.clone(),
                    inbound,
                    Arc::clone(&driver) as Arc<dyn ChatDriver>,
                )
            };
            ask(&runner, "old question").await;
            let cut = tokio::spawn(ask(&runner, "long question"));
            model.wait_until_entered().await;
            tokio::time::pause();
            cut.await.unwrap();
            tokio::time::resume();
            match kept {
                Kept::InMemory | Kept::Journaled => {}
                Kept::Restarted => {
                    drop(runner);
                    runner = start();
                }
            }
            ask(&runner, "carry on").await;
            ask(&runner, "one more").await;

            assert_eq!(
                driver.replies(),
                [
                    "old answer",
                    crate::session::CHAT_WALL_CLOCK_REPLY,
                    "carried on",
                    "again"
                ],
                "{kind:?} {kept:?}"
            );
            let prompt = model.prompt(3);
            let finished_step = match kept {
                Kept::InMemory => None,
                Kept::Journaled | Kept::Restarted => Some(("tool", "kumquat")),
            };
            let told = format!("{TIMED_OUT}\ncarry on");
            let mut rest = prompt.iter();
            for (role, text) in [
                ("user", "old question"),
                ("assistant", "old answer"),
                ("user", "long question"),
            ]
            .into_iter()
            .chain(finished_step)
            .chain([
                ("assistant", crate::session::CHAT_WALL_CLOCK_REPLY),
                ("user", told.as_str()),
            ]) {
                assert!(
                    rest.any(|(seen, said)| seen == role && said.contains(text)),
                    "{kind:?} {kept:?} {text}: {prompt:?}"
                );
            }
            assert!(
                !model.prompt(4).last().unwrap().1.contains(TIMED_OUT),
                "{kind:?} {kept:?}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_followed_chat_stays_followed_after_a_wall_clock_stop() {
    for kind in [
        ConversationKind::GroupDirectMessage,
        ConversationKind::Channel,
    ] {
        let directory = temporary();
        let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let mut runner = runner(broker, ModelScript::forbidden(), 4);
        let table = Arc::new(crate::follow::FollowTable::restored(
            None,
            Vec::new(),
            SystemTime::now(),
        ));
        Arc::get_mut(&mut runner).unwrap().follow = Some(Arc::clone(&table));
        let mut route = persistent_route(model_config(), window());
        route.follow = true;
        route.max_duration = Some(Duration::from_secs(30));
        let mut inbound = message("long question");
        inbound.conversation.kind = kind;
        let key = route.follow_key(&inbound.conversation);
        table
            .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
            .unwrap();
        let (model, session) = begin_parked_turn(
            &mut runner,
            route,
            inbound,
            Arc::new(RecordingDriver::default()),
        )
        .await;
        finish_wall_clock_turn(&model, session).await;
        assert!(
            matches!(
                table.ticket(&key, SystemTime::now()),
                crate::follow::FollowTicket::Active { .. }
            ),
            "{kind:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_watchs_check_that_runs_out_of_time_hides_nothing_said_before_it() {
    let directory = temporary();
    let journal = temporary();
    let listing = || slack_room_journal::mapped("alice", "cli-probe.upper");
    let (broker, _) =
        jobs_e2e::host_stub_broker(directory.path(), vec![listing(), listing(), listing()]).await;
    let mut runner = journaled_runner(
        broker,
        Arc::new(ModelScript::new([answer("old answer")])),
        journal.path(),
    );
    let mut route = persistent_route(model_config(), window());
    route.max_duration = Some(Duration::from_secs(30));
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::clone(&runner),
        route.clone(),
        message("old question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let mut check = message("check the build");
    check.message_id = MessageId::Wake {
        due: std::time::SystemTime::now(),
        id: dekopon_agent::wake::WakeId(1),
        notice: String::new(),
        origin: crate::wake::WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)),
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
    };
    let (model, session) = begin_parked_turn(
        &mut runner,
        route.clone(),
        check,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_wall_clock_turn(&model, session).await;
    let next = ModelScript::new([answer("carried on")]);
    Arc::get_mut(&mut runner).unwrap().models =
        Arc::new(ModelCache::new(Arc::new(Arc::clone(&next))));
    run_session(
        runner,
        route,
        message("new question"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["old answer", "carried on"]);
    let prompt = next.prompt(0);
    for (role, text) in [("user", "old question"), ("assistant", "old answer")] {
        assert!(
            prompt
                .iter()
                .any(|(seen, said)| seen == role && said.contains(text)),
            "{prompt:?}"
        );
    }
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
async fn a_sealed_thread_stays_closed_after_a_restart() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let first = ModelScript::new([answer("old answer")]);
    let mut runner = journaled_runner(broker.clone(), Arc::new(first), journal.path());
    let mut route = persistent_route(model_config(), window());
    route.max_duration = Some(Duration::from_secs(30));
    let mut inbound = message("old question");
    inbound.conversation.kind = ConversationKind::Thread;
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
    let next = ModelScript::forbidden();
    inbound.text = "after restart".to_owned();
    run_session(
        journaled_runner(broker, Arc::new(Arc::clone(&next)), journal.path()),
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        driver.replies(),
        [
            "old answer",
            crate::session::WALL_CLOCK_REPLY,
            crate::session::SEALED_THREAD_REPLY
        ]
    );
    assert_eq!(next.requests(), 0);
}
