use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_follow_batch_keeps_both_speakers_and_authorizes_only_the_newest() {
    for experience in [SlackExperience::Classic, SlackExperience::Agent] {
        let fixture = SlackFollowFixture::new().await;
        fixture
            .table
            .stay_and_write(
                &fixture.key,
                crate::follow::FollowHome::Memory,
                SystemTime::now(),
            )
            .unwrap();
        let socket = spawn_socket_mock(vec![
            events_envelope(
                "first",
                channel_message(
                    "u9xyz",
                    "1700000000.000002",
                    Some("1700000000.000001"),
                    "first text",
                ),
            ),
            events_envelope(
                "second",
                channel_message(
                    "u8other",
                    "1700000000.000003",
                    Some("1700000000.000001"),
                    "second text",
                ),
            ),
        ]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack_with(&http.base, experience, LivenessConfig::default())
            .with_generation(fixture.generation.clone());
        transport.connect().await.unwrap();
        if let Some(ownership) = transport.thread_ownership() {
            ownership.claim(ThreadClaim::Slack {
                team_id: TEAM.to_owned(),
                channel_id: "c0123abc".to_owned(),
                thread_ts: "1700000000.000001".to_owned(),
                user_id: "u9xyz".to_owned(),
            });
        }
        let first = next_message(&mut transport).await;
        let second = next_message(&mut transport).await;
        assert_eq!(
            second.subject,
            dekopon_core::AttestedSubject::one(Subject::slack_user(TEAM, "u8other").unwrap())
                .expect("one-form subject")
        );
        let (broker, mut observed) = stub_broker(
            fixture.directory.path(),
            vec![ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper")],
                vec![],
                BTreeMap::new(),
            )],
        )
        .await;
        let models = ModelScript::new([decline_reply()]);
        let mut running = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
        running.follow = Some(Arc::clone(&fixture.table));
        let running = Arc::new(running);
        let gateway = crate::gateway::Gateway::new(
            Arc::clone(&running),
            Arc::clone(&fixture.routes),
            Arc::default(),
            Arc::default(),
            Arc::default(),
        );
        let mut pending = crate::follow::Debounce::default();
        let mut sessions = tokio::task::JoinSet::new();
        let mut collector = crate::collection::Collector::new(&[], 4);
        gateway.dispatch(&mut sessions, &mut collector, &mut pending, first);
        gateway.dispatch(&mut sessions, &mut collector, &mut pending, second.clone());
        assert!(sessions.is_empty(), "follow text waits instead of steering");
        let [batch] = pending
            .due(tokio::time::Instant::now() + Duration::from_secs(31))
            .try_into()
            .unwrap();
        assert_eq!(batch.subject, second.subject);
        assert_eq!(batch.earlier, ["[message from u9xyz]\nfirst text"]);
        assert_eq!(batch.text, "second text");
        let driver = Arc::new(RecordingDriver::default());
        let route = fixture.routes.route(&batch).unwrap().clone();
        run_session(
            running,
            route,
            batch,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        assert!(driver.replies().is_empty());
        assert_eq!(models.requests(), 1);
        let prompt = models.prompt(0);
        let users: Vec<_> = prompt.iter().filter(|(role, _)| role == "user").collect();
        assert_eq!(users.len(), 2);
        assert_eq!(users[0].1, "[message from u9xyz]\nfirst text");
        assert!(users[1].1.contains("second text"));
        let request = observed.recv().await.unwrap();
        assert!(
            matches!(request.request, BrokerRequest::Capabilities { attestation: Some(Attestation { subjects, .. }), .. } if subjects == second.subject)
        );
    }
}

fn owned_follow_claim() -> ThreadClaim {
    ThreadClaim::Slack {
        team_id: TEAM.to_owned(),
        channel_id: "c0123abc".to_owned(),
        thread_ts: FOLLOW_ROOT.to_owned(),
        user_id: "u9xyz".to_owned(),
    }
}

fn follow_gateway(
    fixture: &SlackFollowFixture,
    broker: ResolvedBroker,
    models: &Arc<ModelScript>,
    driver: &Arc<RecordingDriver>,
) -> crate::gateway::Gateway {
    let mut running = Arc::into_inner(runner(broker, Arc::clone(models), 4)).unwrap();
    running.follow = Some(Arc::clone(&fixture.table));
    crate::gateway::Gateway::new(
        Arc::new(running),
        Arc::clone(&fixture.routes),
        Arc::default(),
        Arc::new(BTreeMap::from([(
            "scientist-slack".to_owned(),
            Arc::clone(driver) as Arc<dyn ChatDriver>,
        )])),
        Arc::default(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_mention_takes_the_waiting_lines_whoever_sends_it() {
    for mentioner in ["u8other", "u9xyz", "u7third"] {
        let fixture = SlackFollowFixture::new().await;
        fixture
            .table
            .stay_and_write(
                &fixture.key,
                crate::follow::FollowHome::Memory,
                SystemTime::now(),
            )
            .unwrap();
        let socket = spawn_socket_mock(vec![
            events_envelope(
                "finding",
                channel_message(
                    "u9xyz",
                    "1700000000.000002",
                    Some(FOLLOW_ROOT),
                    "the deploy failed",
                ),
            ),
            events_envelope(
                "log",
                channel_message(
                    "u8other",
                    "1700000000.000003",
                    Some(FOLLOW_ROOT),
                    "log: disk full",
                ),
            ),
            events_envelope(
                "mention",
                app_mention(
                    mentioner,
                    "1700000000.000004",
                    Some(FOLLOW_ROOT),
                    "<@u0botbot> what is wrong here?",
                ),
            ),
        ]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack(&http.base).with_generation(fixture.generation.clone());
        transport.connect().await.unwrap();
        let (broker, mut observed) =
            stub_broker(fixture.directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([answer("The disk is full.")]);
        let driver = Arc::new(RecordingDriver::default());
        let gateway = follow_gateway(&fixture, broker, &models, &driver);
        let mut pending = crate::follow::Debounce::default();
        let mut sessions = tokio::task::JoinSet::new();
        let mut collector = crate::collection::Collector::new(&[], 4);
        for _ in 0..2 {
            let line = next_message(&mut transport).await;
            gateway.dispatch(&mut sessions, &mut collector, &mut pending, line);
        }
        assert!(sessions.is_empty());
        let mention = next_message(&mut transport).await;
        let asker = mention.subject.clone();
        gateway.dispatch(&mut sessions, &mut collector, &mut pending, mention);
        assert_eq!(sessions.len(), 1);
        assert!(
            pending.deadline().is_none(),
            "no second turn waits, {mentioner}"
        );
        while let Some(result) = sessions.join_next().await {
            result.expect("mention session completes");
        }
        assert_eq!(models.requests(), 1);
        assert_eq!(driver.replies(), ["The disk is full."]);
        let prompt = models.prompt(0);
        let users: Vec<_> = prompt
            .iter()
            .filter(|(role, _)| role == "user")
            .map(|(_, text)| text.as_str())
            .collect();
        assert_eq!(users.len(), 3);
        assert_eq!(
            users[..2],
            [
                "[message from u9xyz]\nthe deploy failed",
                "[message from u8other]\nlog: disk full"
            ]
        );
        assert!(users[2].contains("what is wrong here?"));
        assert!(!users[2].contains("the deploy failed"));
        assert!(!users[2].contains("log: disk full"));
        let request = observed.recv().await.unwrap();
        assert!(
            matches!(request.request, BrokerRequest::Capabilities { attestation: Some(Attestation { subjects, .. }), .. } if subjects == asker)
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_mention_names_the_files_of_the_post_it_takes() {
    const CHART: &str = "[posted a file: chart.png; Slack message 1700000000.000002, file F0199]";
    let chart = json!({
        "id": "F0199",
        "name": "chart.png",
        "mimetype": "image/png",
        "size": 3,
        "url_private_download": "https://files.slack.com/files-pri/chart.png"
    });
    let nameless = json!({"id": "F0200", "mimetype": "image/png"});
    for (text, files, shown) in [
        ("", json!([chart]), CHART.to_owned()),
        (
            "from last night",
            json!([chart]),
            format!("{CHART}\nfrom last night"),
        ),
        (
            "",
            json!([chart, nameless]),
            format!("{CHART}\n[posted a file: unnamed (image)]"),
        ),
    ] {
        let fixture = SlackFollowFixture::new().await;
        fixture
            .table
            .stay_and_write(
                &fixture.key,
                crate::follow::FollowHome::Memory,
                SystemTime::now(),
            )
            .unwrap();
        let mut post = channel_message("u9xyz", "1700000000.000002", Some(FOLLOW_ROOT), text);
        post["subtype"] = json!("file_share");
        post["files"] = files;
        let socket = spawn_socket_mock(vec![
            events_envelope("post", post),
            events_envelope(
                "mention",
                app_mention(
                    "u8other",
                    "1700000000.000003",
                    Some(FOLLOW_ROOT),
                    "<@u0botbot> what does this show?",
                ),
            ),
        ]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack(&http.base).with_generation(fixture.generation.clone());
        transport.connect().await.unwrap();
        let (broker, _observed) =
            stub_broker(fixture.directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([answer("Let me look.")]);
        let driver = Arc::new(RecordingDriver::default());
        let gateway = follow_gateway(&fixture, broker, &models, &driver);
        let mut pending = crate::follow::Debounce::default();
        let mut sessions = tokio::task::JoinSet::new();
        let mut collector = crate::collection::Collector::new(&[], 4);
        for _ in 0..2 {
            let message = next_message(&mut transport).await;
            gateway.dispatch(&mut sessions, &mut collector, &mut pending, message);
        }
        while let Some(result) = sessions.join_next().await {
            result.expect("mention session completes");
        }
        assert_eq!(models.requests(), 1);
        let prompt = models.prompt(0);
        let users: Vec<_> = prompt
            .iter()
            .filter(|(role, _)| role == "user")
            .map(|(_, text)| text.as_str())
            .collect();
        assert_eq!(users.len(), 2, "{users:?}");
        assert_eq!(users[0], format!("[message from u9xyz]\n{shown}"));
        assert!(users[1].contains("what does this show?"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_follow_route_admits_an_owned_unmentioned_continuation_without_a_ticket() {
    for (experience, ticket, admitted) in [
        (
            SlackExperience::Agent,
            false,
            &["1700000000.000004", "1700000000.000005"][..],
        ),
        (
            SlackExperience::Agent,
            true,
            &[
                "1700000000.000002",
                "1700000000.000004",
                "1700000000.000005",
            ][..],
        ),
        (SlackExperience::Classic, false, &["1700000000.000005"][..]),
    ] {
        let fixture = SlackFollowFixture::new().await;
        if ticket {
            fixture
                .table
                .stay_and_write(
                    &fixture.key,
                    crate::follow::FollowHome::Memory,
                    SystemTime::now(),
                )
                .unwrap();
        }
        let socket = spawn_socket_mock(vec![
            events_envelope(
                "ambient",
                channel_message("u9xyz", "1700000000.000010", None, "top-level chatter"),
            ),
            events_envelope(
                "unowned",
                channel_message("u8other", "1700000000.000002", Some(FOLLOW_ROOT), "me too"),
            ),
            events_envelope(
                "unclaimed",
                channel_message(
                    "u9xyz",
                    "1700000000.000003",
                    Some("1700000000.000006"),
                    "another thread",
                ),
            ),
            events_envelope(
                "owned",
                channel_message(
                    "u9xyz",
                    "1700000000.000004",
                    Some(FOLLOW_ROOT),
                    "now edit it",
                ),
            ),
            events_envelope(
                "sentinel",
                channel_message(
                    "u7third",
                    "1700000000.000005",
                    Some("1700000000.000007"),
                    "<@u0botbot> done",
                ),
            ),
        ]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack_with(&http.base, experience, LivenessConfig::default())
            .with_generation(fixture.generation.clone());
        transport.connect().await.unwrap();
        if let Some(ownership) = transport.thread_ownership() {
            ownership.claim(owned_follow_claim());
        }
        let mut received = Vec::new();
        for _ in admitted {
            received.push(next_message(&mut transport).await);
        }
        assert_eq!(
            received
                .iter()
                .map(|message| message.message_id.clone())
                .collect::<Vec<_>>(),
            admitted
                .iter()
                .map(|ts| MessageId::Native((*ts).to_owned()))
                .collect::<Vec<_>>(),
            "{experience:?}, ticket {ticket}"
        );
        if experience == SlackExperience::Classic {
            continue;
        }
        let owned = received
            .into_iter()
            .find(|message| message.message_id == MessageId::Native("1700000000.000004".into()))
            .expect("owned continuation admitted");
        assert!(
            owned
                .thread_continuation
                .as_ref()
                .is_some_and(|continuation| continuation.inherited)
        );
        let (broker, _observed) =
            stub_broker(fixture.directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ModelScript::new([answer("Edited.")]);
        let driver = Arc::new(RecordingDriver::default());
        let gateway = follow_gateway(&fixture, broker, &models, &driver);
        let mut pending = crate::follow::Debounce::default();
        let mut sessions = tokio::task::JoinSet::new();
        let mut collector = crate::collection::Collector::new(&[], 4);
        gateway.dispatch(&mut sessions, &mut collector, &mut pending, owned);
        if ticket {
            assert!(sessions.is_empty(), "an Active ticket still debounces");
            assert!(pending.deadline().is_some());
            continue;
        }
        assert_eq!(sessions.len(), 1);
        assert!(pending.deadline().is_none());
        while let Some(result) = sessions.join_next().await {
            result.expect("owned continuation session completes");
        }
        assert_eq!(models.requests(), 1);
        assert_eq!(driver.replies(), ["Edited."]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_follow_dispatch_without_a_ticket_starts_only_an_inherited_continuation() {
    for inherited in [true, false] {
        let fixture = SlackFollowFixture::new().await;
        let socket = spawn_socket_mock(vec![events_envelope(
            "mentioned",
            channel_message(
                "u9xyz",
                "1700000000.000004",
                Some(FOLLOW_ROOT),
                "<@u0botbot> now edit it",
            ),
        )]);
        let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
        let mut transport = slack_with(
            &http.base,
            SlackExperience::Agent,
            LivenessConfig::default(),
        )
        .with_generation(fixture.generation.clone());
        transport.connect().await.unwrap();
        let mut message = next_message(&mut transport).await;
        message.addressed = Some(false);
        message.thread_continuation = Some(ThreadContinuation {
            claim: owned_follow_claim(),
            inherited,
        });
        let (broker, _observed) =
            stub_broker(fixture.directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = if inherited {
            ModelScript::new([answer("Edited.")])
        } else {
            ModelScript::forbidden()
        };
        let driver = Arc::new(RecordingDriver::default());
        let gateway = follow_gateway(&fixture, broker, &models, &driver);
        let mut pending = crate::follow::Debounce::default();
        let mut sessions = tokio::task::JoinSet::new();
        let mut collector = crate::collection::Collector::new(&[], 4);
        gateway.dispatch(&mut sessions, &mut collector, &mut pending, message);
        assert_eq!(sessions.len(), usize::from(inherited));
        assert!(pending.deadline().is_none());
        while let Some(result) = sessions.join_next().await {
            result.expect("inherited continuation session completes");
        }
        assert_eq!(models.requests(), usize::from(inherited));
    }
}

#[tokio::test]
async fn a_journal_initializes_follow_state_before_the_first_route_is_enabled() {
    let fixture = SlackFollowFixture::new().await;
    let table = crate::follow_table(false, true, None, Vec::new())
        .expect("journal-backed gateways retain follow state even when all routes start disabled");
    table
        .stay_and_write(
            &fixture.key,
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
        )
        .unwrap();
    assert!(matches!(
        table.ticket(&fixture.key, SystemTime::now()),
        crate::follow::FollowTicket::Active { .. }
    ));
}
