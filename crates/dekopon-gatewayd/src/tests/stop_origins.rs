use super::*;

struct FailingStreamModel(Arc<dekopon_test_support::ScriptedStreamModel>);

impl ChatModel for FailingStreamModel {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.0.complete(messages, tools, options, on_event)?;
        Err(InferenceError::Protocol(
            dekopon_model::error::ProtocolFailure::NoChoices,
        ))
    }
}

impl ModelFactory for Arc<FailingStreamModel> {
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        Ok(Arc::clone(self) as SharedModel)
    }
}

const WALL_CLOCK: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug)]
enum CancelOrigin {
    User(CancelVia),
    Operator,
    WallClock,
}

impl CancelOrigin {
    const EVERY: [Self; 5] = [
        Self::User(CancelVia::NativeStop),
        Self::User(CancelVia::Button),
        Self::User(CancelVia::StopReply),
        Self::Operator,
        Self::WallClock,
    ];

    fn route(self) -> crate::routes::BoundRoute {
        match self {
            Self::User(_) | Self::Operator => route(model_config()),
            Self::WallClock => timed_route(model_config(), WALL_CLOCK),
        }
    }

    fn deliver(
        self,
        runner: &SessionRunner,
        session: &tokio::task::JoinHandle<()>,
    ) -> Option<CancelOutcome> {
        match self {
            Self::User(via) => Some(runner.gate.cancel(&cancel(SUBJECT, via)).running),
            Self::Operator => {
                session.abort();
                None
            }
            Self::WallClock => None,
        }
    }

    async fn landed(self, session: &tokio::task::JoinHandle<()>) {
        if !matches!(self, Self::Operator) {
            return;
        }
        for _ in 0..600 {
            if session.is_finished() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the aborted session task never unwound");
    }

    const fn reply(self) -> &'static str {
        match self {
            Self::User(_) | Self::Operator => crate::session::STOPPED_REPLY,
            Self::WallClock => crate::session::WALL_CLOCK_REPLY,
        }
    }

    const fn renders_the_ending(self) -> bool {
        !matches!(self, Self::Operator)
    }

    async fn joined(self, session: tokio::task::JoinHandle<()>) {
        match session.await {
            Ok(()) => {}
            Err(error) if error.is_cancelled() && matches!(self, Self::Operator) => {}
            Err(error) => panic!("the session task failed under {self:?}: {error}"),
        }
    }
}

async fn told_it_stopped(driver: &RecordingDriver, origin: CancelOrigin) -> bool {
    for _ in 0..600 {
        if driver
            .rendered()
            .iter()
            .any(|line| line.contains(origin.reply()))
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

struct ParkedBuild {
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    entered_signal: tokio::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    release: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release_signal: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    requests: AtomicUsize,
}

impl ParkedBuild {
    fn new() -> Arc<Self> {
        let (entered, entered_signal) = std::sync::mpsc::channel();
        let (release, release_signal) = std::sync::mpsc::channel();
        Arc::new(Self {
            entered: Mutex::new(Some(entered)),
            entered_signal: tokio::sync::Mutex::new(entered_signal),
            release: Mutex::new(Some(release)),
            release_signal: Mutex::new(Some(release_signal)),
            requests: AtomicUsize::new(0),
        })
    }

    async fn wait_until_building(&self) {
        let guard = self.entered_signal.lock().await;
        tokio::task::block_in_place(|| {
            guard
                .recv_timeout(Duration::from_secs(10))
                .expect("the session reaches its model client");
        });
    }

    fn release(&self) {
        if let Some(sender) = self.release.lock().take() {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "a parked build that already gave up on being released fails the test at \
                          its own recv_timeout, not here"
            )]
            let _ = sender.send(());
        }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

impl ModelFactory for Arc<ParkedBuild> {
    #[allow(
        clippy::let_underscore_must_use,
        reason = "both halves are the test's own rendezvous: an unobserved entry signal fails \
                  wait_until_building, and a release that never arrives is bounded by the timeout"
    )]
    fn build_bound(
        &self,
        _model: &Arc<ModelConfig>,
        _runtime: tokio::runtime::Handle,
        _cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        if let Some(sender) = self.entered.lock().take() {
            let _ = sender.send(());
        }
        if let Some(receiver) = self.release_signal.lock().take() {
            let _ = receiver.recv_timeout(Duration::from_secs(30));
        }
        Ok(Arc::new(ParkedBuildHandle(Arc::clone(self))))
    }
}

struct ParkedBuildHandle(Arc<ParkedBuild>);

impl ChatModel for ParkedBuildHandle {
    fn complete(
        &self,
        _messages: &[ModelMessage],
        _tools: &[ModelTool],
        _options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.0.requests.fetch_add(1, Ordering::SeqCst);
        Ok(answer("the turn nobody asked for"))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_parked_on_its_capability_listing_is_stoppable_before_its_grant() {
    for via in [
        CancelVia::NativeStop,
        CancelVia::Button,
        CancelVia::StopReply,
    ] {
        let directory = temporary();
        let (broker, reached, release) = parked_broker(
            directory.path(),
            Vec::new(),
            ResponseEnvelope::capabilities(
                vec![capability("cli-probe.upper")],
                Vec::new(),
                BTreeMap::new(),
            ),
        )
        .await;
        let models = ModelScript::forbidden();
        let driver = Arc::new(RecordingDriver::default().with_status());
        let runner = runner(broker, Arc::clone(&models), 4);
        let session = tokio::spawn(run_session(
            Arc::clone(&runner),
            route(model_config()),
            message("stop before you start"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        tokio::time::timeout(Duration::from_secs(5), reached.notified())
            .await
            .expect("the session parks on its capability listing");

        assert_eq!(
            runner.gate.cancel(&cancel(SUBJECT, via)).running,
            CancelOutcome::Cancelled,
            "{via:?} found no session to stop"
        );
        release.notify_one();
        session.await.expect("the cancelled session exits");

        assert_eq!(
            models.requests(),
            0,
            "a cancel before the grant must not buy a model turn: {via:?}"
        );
        assert!(
            driver
                .replies()
                .contains(&crate::session::STOPPED_REPLY.to_owned()),
            "{via:?} left the person with no answer at all: {:?}",
            driver.rendered()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_origin_stops_a_session_before_its_first_model_turn() {
    for origin in CancelOrigin::EVERY {
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let models = ParkedBuild::new();
        let driver = Arc::new(RecordingDriver::default().with_status());
        let runner = runner_with(
            broker,
            Arc::new(Arc::clone(&models)) as Arc<dyn ModelFactory>,
            4,
        );
        let session = tokio::spawn(run_session(
            Arc::clone(&runner),
            origin.route(),
            message("stop before you ask"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        models.wait_until_building().await;

        if let Some(outcome) = origin.deliver(&runner, &session) {
            assert_eq!(
                outcome,
                CancelOutcome::Cancelled,
                "{origin:?} found no session to stop"
            );
        }
        origin.landed(&session).await;
        assert!(
            !origin.renders_the_ending() || told_it_stopped(&driver, origin).await,
            "{origin:?} left the person watching a run that had already ended: {:?}",
            driver.rendered()
        );
        models.release();
        origin.joined(session).await;

        assert_eq!(
            models.requests(),
            0,
            "a stop before turn 1 must not buy a model turn: {origin:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_follow_delta_then_model_failure_never_reaches_the_chat_surface() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let first_delta = dekopon_model::events_from_transcript(
        dekopon_test_support::OPENAI_CHAT_COMPLETIONS_TWO_DELTAS,
        dekopon_model::TranscriptDialect::ChatCompletions,
    )
    .expect("model fixture parses")
    .into_iter()
    .find(|event| matches!(event, TurnEvent::TextDelta(_)))
    .expect("fixture emits a text delta");
    let stream = Arc::new(dekopon_test_support::ScriptedStreamModel::scripted(
        vec![first_delta],
        answer("ignored"),
    ));
    let model = Arc::new(FailingStreamModel(Arc::clone(&stream)));
    let mut runner = Arc::into_inner(runner_with(
        broker,
        Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
        4,
    ))
    .expect("one runner owner");
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    let mut route = route(model_config());
    route.follow = true;
    let mut inbound = message("ambient");
    inbound.message_id = MessageId::Follow("native-id".into(), 0);
    inbound.liveness = Some(LivenessTarget::Discord {
        channel_id: "200000000000000001".into(),
        message_id: "300000000000000002".into(),
        conversation_id: inbound.conversation.key(),
    });
    let key = crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        inbound.conversation.container.as_deref(),
        &inbound.conversation.key(),
    );
    table
        .stay_and_write(&key, crate::follow::FollowHome::Memory, SystemTime::now())
        .unwrap();
    runner.follow = Some(table);
    let driver = Arc::new(
        RecordingDriver::default()
            .with_stream(2_000, Duration::from_millis(10))
            .with_progress(2_000, Duration::from_millis(10)),
    );
    let task = tokio::spawn(run_session(
        Arc::new(runner),
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    stream.release_next();
    tokio::time::timeout(Duration::from_secs(5), stream.wait_for_event())
        .await
        .expect("delta emitted");
    let surface = driver.stream_object().expect("streaming driver");
    let posted_before_failure =
        tokio::time::timeout(Duration::from_millis(200), surface.wait_for_calls(1))
            .await
            .is_ok();
    stream.release_next();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("turn ended")
        .expect("task joined");
    assert_eq!(stream.emitted(), 1, "the failing model emitted a delta");
    assert!(
        !posted_before_failure,
        "a streamed partial must not reach the surface"
    );
    assert!(
        driver.calls().is_empty(),
        "no partial, status, progress, or failure post is sent"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn every_origin_stops_a_session_between_the_deltas_of_a_stream() {
    for origin in CancelOrigin::EVERY {
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let model = Arc::new(
            dekopon_test_support::ScriptedStreamModel::from_transcript(
                dekopon_test_support::OPENAI_CHAT_COMPLETIONS_TWO_DELTAS,
                dekopon_model::TranscriptDialect::ChatCompletions,
                answer("Echoed hello."),
            )
            .expect("the recorded transcript parses"),
        );
        let driver =
            Arc::new(RecordingDriver::default().with_stream(2_000, Duration::from_millis(10)));
        let runner = runner_with(
            broker,
            Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
            4,
        );
        let mut inbound = message("stream then stop");
        inbound.liveness = Some(LivenessTarget::Discord {
            channel_id: "200000000000000001".to_owned(),
            message_id: "300000000000000002".to_owned(),
            conversation_id: inbound.conversation.key(),
        });
        let session = tokio::spawn(run_session(
            Arc::clone(&runner),
            origin.route(),
            inbound,
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));

        model.release_next();
        tokio::time::timeout(Duration::from_secs(5), model.wait_for_event())
            .await
            .expect("the first delta reaches the loop");
        let stream = driver.stream_object().expect("the driver streams");
        tokio::time::timeout(Duration::from_secs(5), stream.wait_for_calls(1))
            .await
            .expect("the first delta reaches the surface");

        if let Some(outcome) = origin.deliver(&runner, &session) {
            assert_eq!(
                outcome,
                CancelOutcome::Cancelled,
                "{origin:?} found no session to stop"
            );
        }
        origin.landed(&session).await;
        assert!(
            !origin.renders_the_ending() || told_it_stopped(&driver, origin).await,
            "{origin:?} left the stream saying it was still writing: {:?}",
            driver.rendered()
        );
        model.release_next();
        tokio::time::timeout(Duration::from_secs(5), model.wait_for_event())
            .await
            .expect("the stream hands over the event the stop lands on");
        origin.joined(session).await;

        assert_eq!(
            model.emitted(),
            2,
            "the stream stops at the first event after the stop, not before it: {origin:?}"
        );
        let shown = driver
            .calls()
            .into_iter()
            .filter_map(|call| match call {
                dekopon_test_support::DriverCall::Stream(StreamCall::Show { text, .. }) => {
                    Some(text)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert!(
            shown.iter().any(|text| text.starts_with("Echoed")),
            "the text already delivered stays on screen under {origin:?}: {shown:?}"
        );
        assert!(
            !shown.iter().any(|text| text.contains("hello.")),
            "nothing after the stop may be rendered under {origin:?}: {shown:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_origin_stops_a_session_inside_a_parked_capability_call() {
    for origin in CancelOrigin::EVERY {
        let directory = temporary();
        let (broker, reached, release) = parked_broker(
            directory.path(),
            vec![probe_listing(), upper_proposal("hi")],
            ResponseEnvelope::invocation(
                record_result(InvocationOutcome::Succeeded, None),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
        )
        .await;
        let models = ModelScript::new([script_call("probe upper --text hi")]);
        let driver = Arc::new(RecordingDriver::default().with_status());
        let runner = runner(broker, Arc::clone(&models), 4);
        let session = tokio::spawn(run_session(
            Arc::clone(&runner),
            origin.route(),
            message("run the tool then stop"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        tokio::time::timeout(Duration::from_secs(10), reached.notified())
            .await
            .expect("the session parks inside its capability call");

        if let Some(outcome) = origin.deliver(&runner, &session) {
            assert_eq!(
                outcome,
                CancelOutcome::Cancelled,
                "{origin:?} found no session to stop"
            );
        }
        origin.landed(&session).await;
        assert!(
            !origin.renders_the_ending() || told_it_stopped(&driver, origin).await,
            "{origin:?} made the person wait out a call nobody was going to read: {:?}",
            driver.rendered()
        );
        release.notify_one();
        origin.joined(session).await;

        assert!(
            driver.replies().iter().all(|reply| reply == origin.reply()),
            "a stopped session answered anyway under {origin:?}: {:?}",
            driver.replies()
        );
    }
}

async fn wall_clock_stops_after(
    capture: &dekopon_test_support::CaptureLayer,
    elapsed: Duration,
) -> usize {
    tokio::time::advance(elapsed).await;
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    capture
        .events()
        .into_iter()
        .filter(|(fields, _)| {
            fields.contains(" kind=\"terminal_cancelled\"")
                && fields.contains(" by=\"budget:wall-clock\"")
        })
        .count()
}

#[tokio::test(start_paused = true)]
async fn a_steer_keeps_the_original_wall_clock_deadline() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = Arc::new(dekopon_test_support::ScriptedStreamModel::parked(
        answer("too late"),
        Duration::from_secs(30),
    ));
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner_with(
        broker,
        Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
        4,
    );
    let budget = Duration::from_secs(30);
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        timed_route(model_config(), budget),
        message("take your time"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.wait_until_asked().await;

    assert_eq!(
        wall_clock_stops_after(&capture, Duration::from_secs(10)).await,
        0
    );
    run_session(
        Arc::clone(&runner),
        timed_route(model_config(), budget),
        InboundMessage {
            message_id: MessageId::Native("0123456789abcdef0123456789abcdef-1-2".to_owned()),
            ..message("and one more thing")
        },
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    model.release_next();
    model.wait_until_asked().await;

    assert_eq!(
        wall_clock_stops_after(&capture, Duration::from_millis(19_999)).await,
        0,
        "the session runs until its original deadline"
    );
    assert_eq!(
        wall_clock_stops_after(&capture, Duration::from_millis(1)).await,
        1,
        "the steer moved nothing: the stop lands at the original deadline"
    );
    model.release_next();
    session.await.expect("the stopped session unwinds");
    assert!(
        capture.events().into_iter().any(|(fields, _)| {
            fields.contains(" audit.event=\"agent.model.prompt\"")
                && fields.contains(" model.turn=2")
                && fields.contains("and one more thing")
        }),
        "the steer is taken into the running session before its deadline: {}",
        capture.events_text()
    );
}

#[tokio::test(start_paused = true)]
async fn a_follow_up_after_a_wall_clock_stop_gets_its_full_budget() {
    let (capture, _guard) = capture_spans();
    let directory = temporary();
    let listing = || {
        ResponseEnvelope::capabilities(
            vec![capability("cli-probe.upper")],
            Vec::new(),
            BTreeMap::new(),
        )
    };
    let (broker, _observed) = stub_broker(directory.path(), vec![listing(), listing()]).await;
    let model = Arc::new(dekopon_test_support::ScriptedStreamModel::parked(
        answer("too late"),
        Duration::from_secs(30),
    ));
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner_with(
        broker,
        Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
        4,
    );
    let budget = Duration::from_secs(30);
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        timed_route(model_config(), budget),
        message("take your time"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.wait_until_asked().await;

    assert_eq!(
        wall_clock_stops_after(&capture, Duration::from_secs(10)).await,
        0
    );
    run_session(
        Arc::clone(&runner),
        timed_route(model_config(), budget),
        message_from("drn:tel:number::16035550100", "my turn next"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(
        wall_clock_stops_after(&capture, Duration::from_secs(20)).await,
        1,
        "the first session stops at its own deadline with the follow-up queued"
    );

    model.release_next();
    model.wait_until_asked().await;
    assert_eq!(
        wall_clock_stops_after(&capture, Duration::from_millis(29_999)).await,
        1,
        "the follow-up's budget runs from its own start, not from the first session or its receipt"
    );
    assert_eq!(
        wall_clock_stops_after(&capture, Duration::from_millis(1)).await,
        2,
        "the follow-up stops at its own deadline"
    );
    model.release_next();
    session.await.expect("both sessions unwind");
}

#[tokio::test(flavor = "multi_thread")]
async fn no_origin_takes_back_an_answer_that_is_already_being_delivered() {
    for origin in CancelOrigin::EVERY {
        let directory = temporary();
        let (broker, _observed) =
            stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
        let driver = Arc::new(ParkedReplyDriver::default());
        let runner = runner(broker, ModelScript::new([answer("the real answer")]), 4);
        let session = tokio::spawn(run_session(
            Arc::clone(&runner),
            origin.route(),
            message("answer me"),
            Arc::clone(&driver) as Arc<dyn ChatDriver>,
        ));
        tokio::time::timeout(Duration::from_secs(10), driver.delivering.notified())
            .await
            .expect("the session reaches delivery");
        if matches!(origin, CancelOrigin::WallClock) {
            tokio::time::sleep(WALL_CLOCK + Duration::from_millis(500)).await;
        }

        if let Some(outcome) = origin.deliver(&runner, &session) {
            assert_eq!(
                outcome,
                CancelOutcome::Completing,
                "completion already claimed the one decision a session gets: {origin:?}"
            );
        }
        driver.release.notify_one();
        origin.joined(session).await;

        assert_eq!(
            wait_for_delivery(&driver).await,
            ["the real answer"],
            "{origin:?} took back an answer the person was already being shown"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn another_subjects_press_is_acknowledged_and_ignored() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = BlockedModel::new("the answer stands");
    let driver = Arc::new(RecordingDriver::default().with_cancel_button());
    let runner = runner_with(
        broker,
        Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
        4,
    );
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route(model_config()),
        message("mine, not theirs"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.wait_until_entered().await;

    let press = CancelPress {
        target: LivenessTarget::Local { connection: 1 },
        subject: "drn:tel:number::16035550100".to_owned(),
        ack: crate::transport::AckToken::Local,
    };
    driver
        .cancel_button()
        .expect("the driver offers a cancel control")
        .ack(&press)
        .await
        .expect("a bystander's press is still acknowledged");
    assert_eq!(
        runner
            .gate
            .cancel(&cancel("drn:tel:number::16035550100", CancelVia::Button))
            .running,
        CancelOutcome::OtherSubject,
        "a bystander cannot stop this session"
    );
    model.release();
    session.await.expect("the session completes");

    assert!(
        driver
            .rendered()
            .contains(&"reply:the answer stands".to_owned()),
        "{:?}",
        driver.rendered()
    );
    assert!(
        driver
            .rendered()
            .contains(&"cancel.ack:drn:tel:number::16035550100".to_owned()),
        "the press was acknowledged inside the service deadline: {:?}",
        driver.rendered()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_with_no_liveness_surface_is_still_registered_and_stoppable() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let model = BlockedModel::new("stale answer");
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner_with(
        broker,
        Arc::new(Arc::clone(&model)) as Arc<dyn ModelFactory>,
        4,
    );
    let mut inbound = message("stop me");
    inbound.liveness = None;
    let session = tokio::spawn(run_session(
        Arc::clone(&runner),
        route(model_config()),
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    ));
    model.wait_until_entered().await;

    assert_eq!(
        runner
            .gate
            .cancel(&cancel(SUBJECT, CancelVia::StopReply))
            .running,
        CancelOutcome::Cancelled,
        "a session with no liveness surface is registered like any other"
    );
    model.release();
    session.await.expect("the cancelled session exits");

    assert_eq!(driver.replies(), [crate::session::STOPPED_REPLY]);
}
