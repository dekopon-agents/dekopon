use super::*;

#[tokio::test]
async fn a_message_that_waited_in_a_thread_that_ran_out_of_time_gets_its_turn() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _) = naming_broker(
        directory.path(),
        &[(SUBJECT, "alice"), ("drn:tel:number::16035550100", "bob")],
    )
    .await;
    let model = InterruptibleModel::new([answer("queued answer")]);
    let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 4);
    let budget = Duration::from_secs(5);
    let mut route = persistent_route(model_config(), window());
    route.max_duration = Some(budget);
    let mut inbound = message("the long question");
    inbound.conversation.kind = ConversationKind::Thread;
    let driver = Arc::new(RecordingDriver::default());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        inbound.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.wait_until_entered().await;
    inbound.subject =
        dekopon_core::AttestedSubject::one("drn:tel:number::16035550100".parse().expect("subject"))
            .unwrap();
    inbound.text = "queued question".to_owned();
    run_session(
        runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(model.requests(), 1);
    step_clock(budget).await;
    session.await.expect("both turns finish");
    assert_eq!(
        driver.replies(),
        [crate::session::WALL_CLOCK_REPLY, "queued answer"]
    );
    assert!(
        model
            .prompt(1)
            .iter()
            .any(|(role, text)| role == "user" && text.contains("queued question"))
    );
    assert_eq!(
        capture
            .events()
            .iter()
            .filter(|(fields, _)| fields.contains("audit.event=\"agent.model.prompt\""))
            .count(),
        2
    );
}

#[tokio::test(start_paused = true)]
async fn a_thread_that_ran_out_of_time_keeps_its_claim_and_hears_an_untagged_continue() {
    let directory = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let ownership = Arc::new(RecordingThreadOwnership::default());
    let mut runner = runner(broker, ModelScript::forbidden(), 4);
    Arc::get_mut(&mut runner)
        .expect("fixture owns its runner")
        .thread_ownership
        .insert(
            "workspace-slack".to_owned(),
            Arc::clone(&ownership) as Arc<dyn ThreadOwnership>,
        );
    let mut route = route(model_config());
    route.max_duration = Some(Duration::from_secs(30));
    let question = owned_slack_message("<@u0botbot> question", false);
    let claim = question
        .thread_continuation
        .as_ref()
        .expect("Agent claim")
        .claim
        .clone();
    let driver = Arc::new(RecordingDriver::default());
    let (model, session) = begin_parked_turn(
        &mut runner,
        route.clone(),
        question,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_wall_clock_turn(&model, session).await;
    assert_eq!(*ownership.claimed.lock(), [claim]);
    assert!(ownership.revoked.lock().is_empty());
    assert!(ownership.released.lock().is_empty());
    Arc::get_mut(&mut runner).unwrap().models = Arc::new(ModelCache::new(Arc::new(
        ModelScript::new([answer("carried on")]),
    )));
    run_session(
        runner,
        route,
        owned_slack_message("continue", true),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        driver.replies(),
        [crate::session::WALL_CLOCK_REPLY, "carried on"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_reminder_and_a_job_ending_run_their_turns_in_a_thread_that_ran_out_of_time() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) =
        jobs_e2e::host_stub_broker(directory.path(), listings(3, &["cli-probe.upper"])).await;
    let mut runner = journaled_runner(broker, Arc::new(ModelScript::forbidden()), journal.path());
    let mut route = persistent_route(model_config(), window());
    route.max_duration = Some(Duration::from_secs(30));
    let mut inbound = message("long question");
    inbound.conversation.kind = ConversationKind::Thread;
    let driver = Arc::new(RecordingDriver::default());
    let (model, session) = begin_parked_turn(
        &mut runner,
        route.clone(),
        inbound.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    finish_wall_clock_turn(&model, session).await;
    Arc::get_mut(&mut runner).unwrap().models =
        Arc::new(ModelCache::new(Arc::new(ModelScript::new([
            answer("standup now"),
            answer("the build passed"),
        ]))));
    let reminder = MessageId::Wake {
        id: dekopon_agent::wake::WakeId(1),
        notice: String::new(),
        origin: crate::wake::WakeOrigin::Scheduled,
        owed: crate::wake::Owed::Turn,
        turn: crate::wake::WakeTurn::default(),
        due: SystemTime::now(),
    };
    let job = MessageId::Job {
        owed: crate::wake::Owed::Turn,
        withdrawn: dekopon_process::CancelSignal::never(),
        origin: crate::session::JobOrigin::live(&route, &inbound),
        receipt: None,
        id: dekopon_process::JobId::new(1),
        agent: route.agent.clone(),
        ended: SystemTime::now(),
    };
    for (id, text) in [(reminder, "standup"), (job, "job finished")] {
        let mut due = inbound.clone();
        due.message_id = id;
        due.text = text.to_owned();
        run_session(
            Arc::clone(&runner),
            route.clone(),
            due,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert_eq!(
        driver.replies(),
        [
            crate::session::WALL_CLOCK_REPLY,
            "standup now",
            "the build passed"
        ]
    );
}

#[tokio::test]
async fn a_thread_with_an_old_sealed_file_answers_again_with_its_history() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(2, &["cli-probe.upper"])).await;
    let route = persistent_route(model_config(), window());
    let mut inbound = message("old question");
    inbound.conversation.kind = ConversationKind::Thread;
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        journaled_runner(
            broker.clone(),
            Arc::new(ModelScript::new([answer("old answer")])),
            journal.path(),
        ),
        route.clone(),
        inbound.clone(),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    let stem = ConversationKey::of(&route.agent, &route.transport, &inbound.conversation, None)
        .journal_stem();
    let marker = journal.path().join(format!(
        "{}.sealed",
        stem.split_once('/').expect("agent stem").1
    ));
    let closed_at = crate::journal::millis(SystemTime::now());
    std::fs::write(&marker, json!({"atMs": closed_at}).to_string()).unwrap();
    let next = ModelScript::new([answer("open again")]);
    inbound.text = "continue".to_owned();
    run_session(
        journaled_runner(broker, Arc::new(Arc::clone(&next)), journal.path()),
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["old answer", "open again"]);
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

#[derive(Clone, Copy, Debug)]
enum Kept {
    InMemory,
    Journaled,
    Restarted,
}

const TIMED_OUT: &str = "[gateway: the previous turn stopped before answering: it reached its time limit. Capability calls already made were not undone.]";

#[tokio::test]
async fn a_chat_keeps_its_history_and_the_cut_request_after_a_wall_clock_stop() {
    let budget = Duration::from_secs(5);
    for kind in [
        ConversationKind::DirectMessage,
        ConversationKind::GroupDirectMessage,
        ConversationKind::Channel,
        ConversationKind::Thread,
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
            route.max_duration = Some(budget);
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
            step_clock(budget).await;
            tokio::time::timeout(Duration::from_secs(10), cut)
                .await
                .expect("the stopped turn unwinds")
                .expect("the session finishes");
            assert_eq!(
                model.interrupted.load(Ordering::SeqCst),
                1,
                "{kind:?} {kept:?}"
            );
            match kept {
                Kept::InMemory | Kept::Journaled => {}
                Kept::Restarted => {
                    drop(runner);
                    runner = start();
                }
            }
            ask(&runner, "continue").await;
            ask(&runner, "one more").await;

            assert_eq!(
                driver.replies(),
                [
                    "old answer",
                    crate::session::WALL_CLOCK_REPLY,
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
            let told = format!("{TIMED_OUT}\ncontinue");
            let mut rest = prompt.iter();
            for (role, text) in [
                ("user", "old question"),
                ("assistant", "old answer"),
                ("user", "long question"),
            ]
            .into_iter()
            .chain(finished_step)
            .chain([
                ("assistant", crate::session::WALL_CLOCK_REPLY),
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
        ConversationKind::Thread,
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
