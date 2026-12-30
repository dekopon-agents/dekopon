use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn space_shared_replay_keeps_the_window_when_speakers_grants_differ() {
    for space in [true, false] {
        let directory = temporary();
        let responses = ["cli-probe.upper", "cli-probe.reverse"].map(|id| {
            let response = listings(1, &[id]).remove(0);
            response.with_space(space.then(|| {
                ["cli-probe.reverse", "cli-probe.upper"]
                    .map(|id| id.parse().expect("capability"))
                    .into()
            }))
        });
        let (broker, _observed) = stub_broker(directory.path(), responses.into()).await;
        let models = ModelScript::new([answer("first answer"), answer("second answer")]);
        let driver = Arc::new(RecordingDriver::default());
        let runner = runner(broker, Arc::clone(&models), 4);
        let mut route = persistent_route(model_config(), window());
        route.transport = "scientist-slack".to_owned();
        let (capture, _guard) = capture_spans();
        let first = owned_slack_message("first question", false);
        let mut second = owned_slack_message("second question", false);
        second.subject = dekopon_core::AttestedSubject::one(
            "drn:slack:user:t0123abc:u8xyz".parse().expect("subject"),
        )
        .expect("second speaker");
        second.thread_continuation = None;
        for inbound in [first, second] {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        assert_eq!(
            models
                .prompt(1)
                .iter()
                .any(|(_, text)| text == "first answer"),
            space
        );
        let grant_changes = capture.events_where(
            "dekopon_gatewayd::conversation",
            &[
                ("message", "gateway.conversation.evicted"),
                ("reason", "grant-changed"),
            ],
        );
        assert_eq!(grant_changes.len(), usize::from(!space));
        assert_eq!(models.cache_key(0), models.cache_key(1));
        assert_eq!(runner.conversations.tracked(), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_message_keeps_its_senders_journal_stem() {
    let directory = temporary();
    let journal = temporary();
    let (broker, _) = stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("ok")]);
    let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
    let mut route = persistent_route(model_config(), window());
    route.transport = "scientist-slack".to_owned();
    let mut inbound = owned_slack_message("question", false);
    inbound.conversation.kind = ConversationKind::DirectMessage;
    inbound.conversation.id = "d0123abc".to_owned();
    run_session(
        runner,
        route.clone(),
        inbound,
        Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        journal_files(journal.path(), &route),
        ["caa35952f392e5650b91e28ac0688094d289949d453cdcac3f235a0313ff182e.jsonl"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn two_senders_in_a_thread_share_one_journal_and_replay_only_under_matching_grants() {
    for same_grants in [true, false] {
        let directory = temporary();
        let journal = temporary();
        let second_grant = if same_grants {
            "cli-probe.upper"
        } else {
            "cli-probe.reverse"
        };
        let (broker, _) = stub_broker(
            directory.path(),
            vec![
                listings(1, &["cli-probe.upper"]).remove(0),
                listings(1, &[second_grant]).remove(0),
            ],
        )
        .await;
        let models = ModelScript::new([answer("first answer"), answer("second answer")]);
        let runner = journaled_runner(broker, Arc::new(Arc::clone(&models)), journal.path());
        let mut route = persistent_route(model_config(), window());
        route.transport = "scientist-slack".to_owned();
        let first = owned_slack_message("first question", false);
        let mut second = owned_slack_message("second question", false);
        second.subject = dekopon_core::AttestedSubject::one(
            "drn:slack:user:t0123abc:u8xyz".parse().expect("subject"),
        )
        .expect("second speaker");
        second.message_id = MessageId::Native("1700000000.000003".to_owned());
        second.thread_continuation = None;
        let shared = ConversationKey::of(&route.agent, &route.transport, &first.conversation, None)
            .journal_stem();
        for inbound in [first, second] {
            run_session(
                Arc::clone(&runner),
                route.clone(),
                inbound,
                Arc::new(RecordingDriver::default()) as Arc<dyn ChatDriver>,
            )
            .await;
        }
        assert_eq!(
            journal_files(journal.path(), &route),
            [format!("{}.jsonl", shared.split_once('/').unwrap().1)]
        );
        let replayed = models.prompt(1);
        for earlier in ["first question", "first answer"] {
            assert_eq!(
                replayed.iter().any(|(_, text)| text.contains(earlier)),
                same_grants,
                "{replayed:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_asker_grant_does_not_evict_the_space_window() {
    let directory = temporary();
    let responses = [vec!["cli-probe.upper"], vec![], vec!["cli-probe.reverse"]].map(|ids| {
        listings(1, &ids).remove(0).with_space(Some(
            ["cli-probe.reverse", "cli-probe.upper"]
                .map(|id| id.parse().expect("capability"))
                .into(),
        ))
    });
    let (broker, _observed) = stub_broker(directory.path(), responses.into()).await;
    let models = ModelScript::new([answer("retained answer"), answer("continued answer")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let mut route = persistent_route(model_config(), window());
    route.transport = "scientist-slack".to_owned();
    let (capture, _guard) = capture_spans();
    for text in ["first question", "refused question", "next question"] {
        run_session(
            Arc::clone(&runner),
            route.clone(),
            owned_slack_message(text, false),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
    }
    assert!(
        models
            .prompt(1)
            .iter()
            .any(|(_, text)| text == "retained answer")
    );
    assert!(
        capture
            .events_where(
                "dekopon_gatewayd::conversation",
                &[
                    ("message", "gateway.conversation.evicted"),
                    ("reason", "grant-changed")
                ]
            )
            .is_empty()
    );
    assert_eq!(driver.replies().len(), 3);
}
