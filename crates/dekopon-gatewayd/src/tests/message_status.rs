use super::*;
use tokio::task::JoinSet;
use tracing::instrument::WithSubscriber as _;

static PID_SOCKET: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn link(suffix: u32) -> String {
    format!(
        "https://example.slack.com/archives/C0123ABC/p1700000000{suffix:06}?thread_ts={FOLLOW_ROOT}&cid=C0123ABC"
    )
}

async fn lookup(suffix: u32) -> String {
    crate::message_status(&link(suffix), Some(std::process::id()))
        .await
        .unwrap()
}

async fn growing(suffix: u32, stage: &str) {
    let elapsed = |answer: &str| {
        assert!(answer.starts_with(stage), "{answer}");
        let (at, duration) = answer
            .strip_prefix(stage)
            .unwrap()
            .strip_prefix(" since ")
            .unwrap()
            .split_once(" (")
            .unwrap();
        (
            humantime::parse_rfc3339(at).unwrap(),
            humantime::parse_duration(duration.strip_suffix(" elapsed)").unwrap()).unwrap(),
        )
    };
    let (since, first) = elapsed(&lookup(suffix).await);
    tokio::time::sleep(Duration::from_millis(10)).await;
    let (again, second) = elapsed(&lookup(suffix).await);
    assert_eq!(again, since);
    assert!(second > first);
}

fn stop_request(message: &InboundMessage) -> crate::transport::CancelRequest {
    crate::transport::CancelRequest {
        transport: message.transport.clone(),
        place: crate::transport::StopPlace::Conversation(message.conversation.clone()),
        subject: message.subject.name().canonical(),
        via: CancelVia::StopReply,
    }
}

async fn incoming(
    fixture: &SlackFollowFixture,
    followed: bool,
    second_sender: &str,
    tasks: &mut JoinSet<()>,
) -> crate::transport::slack::SlackTransport {
    if followed {
        fixture
            .table
            .stay_and_write(
                &fixture.key,
                crate::follow::FollowHome::Memory,
                SystemTime::now(),
            )
            .unwrap();
    }
    let first = if followed {
        channel_message(
            "u9xyz",
            "1700000000.000002",
            Some(FOLLOW_ROOT),
            "follow this",
        )
    } else {
        app_mention(
            "u9xyz",
            "1700000000.000002",
            Some(FOLLOW_ROOT),
            "please check",
        )
    };
    let mut frames = vec![
        events_envelope(
            "ignored",
            channel_message("u9xyz", "1700000000.000004", None, "unaddressed"),
        ),
        events_envelope("first", first.clone()),
    ];
    if followed {
        frames.push(events_envelope(
            "also-followed",
            channel_message("u9xyz", "1700000000.000006", Some(FOLLOW_ROOT), "and this"),
        ));
    }
    frames.push(events_envelope("retry", first));
    frames.push(events_envelope(
        "second",
        app_mention(
            second_sender,
            "1700000000.000003",
            Some(FOLLOW_ROOT),
            "second",
        ),
    ));
    let socket = spawn_socket_mock(frames);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack_with(
        &http.base,
        SlackExperience::Classic,
        LivenessConfig::default(),
    )
    .with_generation(fixture.generation.clone());
    transport.connect().await.unwrap();
    let directory = crate::message_status::directory().unwrap();
    let history = Arc::clone(fixture.generation.messages());
    crate::message_status::listen(directory.path(), history, tasks).unwrap();
    tasks.spawn(async move {
        let _directory = directory;
        std::future::pending::<()>().await;
    });
    transport
}

#[tokio::test(flavor = "multi_thread")]
async fn slack_links_track_mentions_and_follows_while_the_only_session_is_busy() {
    let _socket = PID_SOCKET.lock().await;
    for followed in [false, true] {
        let fixture = SlackFollowFixture::new().await;
        let mut tasks = JoinSet::new();
        let mut transport = incoming(&fixture, followed, "u8other", &mut tasks).await;
        let first = next_message(&mut transport).await;
        let (broker, reached, release) = parked_broker(
            fixture.directory.path(),
            vec![probe_listing(), upper_proposal("hi")],
            ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
        )
        .await;
        let model = InterruptibleModel::new([script_call("probe upper --text hi"), answer("done")]);
        let mut runner =
            Arc::into_inner(runner_with(broker, Arc::new(Arc::clone(&model)), 1)).unwrap();
        runner.follow = Some(Arc::clone(&fixture.table));
        let runner = Arc::new(runner);
        let first = if followed {
            let mut dispatcher = Dispatcher::new(&runner, &fixture.routes);
            dispatcher.dispatch(&[], first);
            dispatcher.dispatch(&[], next_message(&mut transport).await);
            assert!(lookup(2).await.starts_with("waiting its turn since "));
            let [batch] = dispatcher
                .pending
                .due(tokio::time::Instant::now() + Duration::from_secs(31))
                .try_into()
                .unwrap();
            assert!(matches!(batch.message_id, MessageId::Follow(..)));
            batch
        } else {
            assert_eq!(first.addressed, Some(true));
            first
        };
        let mut route = fixture.routes.route(&first).unwrap().clone();
        route.steering = config::Steering::Queue;
        let driver = Arc::new(ParkedReplyDriver::default());
        let session = tokio::spawn(run_session(
            Arc::clone(&runner),
            route.clone(),
            first,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        model.wait_until_entered().await;
        assert!(
            runner
                .gate
                .admit_probe(("other".into(), "other".into()))
                .is_none()
        );
        let second = next_message(&mut transport).await;
        let stop = stop_request(&second);
        run_session(
            Arc::clone(&runner),
            route,
            second,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        )
        .await;
        growing(2, "waiting for the model").await;
        growing(3, "waiting its turn").await;
        assert!(lookup(4).await.starts_with("ignored since "));
        let unknown = lookup(5).await;
        humantime::parse_rfc3339(
            unknown
                .strip_prefix("no record of this message (gateway started ")
                .unwrap()
                .strip_suffix(')')
                .unwrap(),
        )
        .unwrap();
        assert!(!runner.gate.cancel(&stop).dropped.is_empty());
        assert!(lookup(3).await.starts_with("finished (cancelled) since "));
        assert_eq!(model.requests(), 1);
        model.release();
        tokio::time::timeout(Duration::from_secs(10), reached.notified())
            .await
            .expect("command reached the broker");
        growing(2, "running a command").await;
        if followed {
            assert!(lookup(6).await.starts_with("running a command since "));
        }
        assert_eq!(model.requests(), 1);
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(10), driver.delivering.notified())
            .await
            .expect("reply reached the driver");
        growing(2, "sending the reply").await;
        driver.release.notify_one();
        session.await.unwrap();
        assert!(lookup(2).await.starts_with("finished (answered) since "));
        assert_eq!(model.requests(), 2);
        assert_eq!(driver.delivered(), ["done"]);
        tasks.shutdown().await;
        assert!(matches!(
            crate::message_status(&link(2), Some(std::process::id())).await,
            Err(crate::LookupError::Unavailable)
        ));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn steered_slack_links_share_the_next_model_call_command_and_outcome() {
    let _socket = PID_SOCKET.lock().await;
    let fixture = SlackFollowFixture::new().await;
    let mut tasks = JoinSet::new();
    let mut transport = incoming(&fixture, false, "u9xyz", &mut tasks).await;
    let first = next_message(&mut transport).await;
    let route = fixture.routes.route(&first).unwrap().clone();
    assert_eq!(route.steering, config::Steering::Boundary);
    let (broker, reached, release) = parked_broker(
        fixture.directory.path(),
        vec![probe_listing(), upper_proposal("hi")],
        ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
    )
    .await;
    let model = InterruptibleModel::at_request(
        [
            script_call("probe upper --text hi"),
            script_call("sleep 300"),
        ],
        2,
    );
    let runner = runner_with(broker, Arc::new(Arc::clone(&model)), 1);
    let driver = Arc::new(ParkedReplyDriver::default());
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route.clone(),
        first,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    tokio::time::timeout(Duration::from_secs(10), reached.notified())
        .await
        .unwrap();
    let second = next_message(&mut transport).await;
    let stop = stop_request(&second);
    run_session(
        Arc::clone(&runner),
        route,
        second,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    growing(3, "waiting its turn").await;
    release.notify_one();
    model.wait_until_entered().await;
    assert!(
        model
            .prompt(1)
            .iter()
            .any(|(_, text)| text.contains("second"))
    );
    for id in [2, 3] {
        growing(id, "waiting for the model").await;
    }
    model.release();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !lookup(2).await.starts_with("running a command") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    for id in [2, 3] {
        growing(id, "running a command").await;
    }
    assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
    tokio::time::timeout(Duration::from_secs(10), driver.delivering.notified())
        .await
        .unwrap();
    for id in [2, 3] {
        growing(id, "sending the reply").await;
    }
    driver.release.notify_one();
    session.await.unwrap();
    for id in [2, 3] {
        assert!(lookup(id).await.starts_with("finished (cancelled) since "));
    }
    assert_eq!(model.requests(), 2);
    tasks.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pipeline_stays_running_after_its_provider_finishes() {
    let _socket = PID_SOCKET.lock().await;
    let (capture, _subscriber) = capture_spans();
    let fixture = SlackFollowFixture::new().await;
    let mut tasks = JoinSet::new();
    let mut transport = incoming(&fixture, false, "u9xyz", &mut tasks).await;
    let first = next_message(&mut transport).await;
    let stop = stop_request(&first);
    let (broker, reached, release) = parked_broker(
        fixture.directory.path(),
        vec![probe_listing(), upper_proposal("hi")],
        ResponseEnvelope::invocation(record_success(), vec![], vec![], vec![]),
    )
    .await;
    let model = ModelScript::new([script_call("probe upper --text hi | sleep 300")]);
    let runner = runner(broker, Arc::clone(&model), 1);
    let session = tokio::spawn(
        run_session(
            Arc::clone(&runner),
            fixture.routes.route(&first).unwrap().clone(),
            first,
            Arc::new(RecordingDriver::default()),
        )
        .with_current_subscriber(),
    );
    tokio::time::timeout(Duration::from_secs(10), reached.notified())
        .await
        .unwrap();
    let before = lookup(2).await;
    growing(2, "running a command").await;
    release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), async {
        while capture
            .events_where(
                "dekopon_gatewayd::audit",
                &[
                    ("audit.event", "gateway.progress"),
                    ("kind", "tool_finished"),
                ],
            )
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("provider finished while sleep was still running");
    let after = lookup(2).await;
    assert_eq!(runner.gate.cancel(&stop).running, CancelOutcome::Cancelled);
    session.await.unwrap();
    assert!(before.starts_with("running a command since "), "{before}");
    assert_eq!(
        before.split_once(" (").unwrap().0,
        after.split_once(" (").unwrap().0
    );
    assert_eq!(model.requests(), 1);
    tasks.shutdown().await;
}
