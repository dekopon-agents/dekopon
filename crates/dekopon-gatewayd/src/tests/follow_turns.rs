use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_slack_mention_resumes_with_authorized_stay_and_survives_restart() {
    use dekopon_shell::CapabilityInvoker as _;
    let fixture = SlackFollowFixture::new().await;
    fixture
        .table
        .stay_and_write(
            &fixture.key,
            crate::follow::FollowHome::Memory,
            SystemTime::now(),
        )
        .unwrap();
    fixture.table.leave(&fixture.key).unwrap();
    let directory = &fixture.directory;
    let mut broker = dekopon_test_support::BrokerFixture::answering(
        directory.path(),
        [
            ResponseEnvelope::chat_capabilities(
                vec![capability("dekopon-provider-follow.stay")],
                Vec::new(),
                BTreeMap::new(),
                Some("speaker".parse().unwrap()),
            ),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
        ],
    );
    let socket = spawn_socket_mock(vec![events_envelope(
        "resume",
        app_mention(
            "u8other",
            "1700000000.000002",
            Some("1700000000.000001"),
            "<@u0botbot> follow again",
        ),
    )]);
    let http = spawn_http_mock(slack_handler(vec![socket.url.clone()]));
    let mut transport = slack(&http.base).with_generation(fixture.generation.clone());
    transport.connect().await.unwrap();
    let message = next_message(&mut transport).await;
    assert_eq!(message.addressed, Some(true));
    let route = fixture.routes.route(&message).unwrap();
    let claim = Attestation::for_chat(
        message.subject.clone(),
        route.agent.clone(),
        dekopon_broker_protocol::ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: message.transport.parse().unwrap(),
            kind: message.transport_kind,
            conversation: message.conversation.clone(),
            delivery: None,
            trigger: message.message_id.trigger(),
        },
    );
    let client = dekopon_broker_protocol::BrokerClient::new(
        broker.socket(),
        crate::current_uid(),
        FrameLimits::default(),
    )
    .unwrap();
    let leg = dekopon_agent::BrokerLeg::connect(client, Some(claim.clone()))
        .await
        .unwrap();
    let table = Arc::clone(&fixture.table);
    let key = crate::follow::follow_key(
        &route.transport,
        route.agent.as_str(),
        message.conversation.container.as_deref(),
        &message.conversation.key(),
    );
    let home = follow_home(&message);
    let invoker = crate::follow::FollowInvoker::new(
        leg,
        Some((
            Arc::clone(&table),
            key.clone(),
            home.clone(),
            "/slack/dev/channel".parse().unwrap(),
        )),
    );
    let pending = invoker.pending_follows();
    let result = tokio::task::spawn_blocking(move || {
        let (stdout, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
        let calls = dekopon_process::CallBudget::new(2);
        invoker.invoke(
            dekopon_shell::CommandProposal::new("dekopon-provider-follow.stay", json!({}), None),
            dekopon_shell::Streams {
                stdin: None,
                stdout: std::os::fd::OwnedFd::from(stdout),
            },
            &dekopon_process::TreeContext::new(
                dekopon_process::Limits::default(),
                calls,
                dekopon_test_support::shell_threads(),
            ),
        )
    })
    .await
    .unwrap();
    assert!(matches!(
        result,
        dekopon_shell::CapabilityCallResult::Succeeded
    ));
    let requested = broker.request().await;
    assert!(
        matches!(requested.request, BrokerRequest::Capabilities { attestation: Some(ref actual), .. } if actual == &claim)
    );
    let invoked = broker.request().await;
    let BrokerRequest::Invoke {
        attestation,
        invocation,
        ..
    } = invoked.request
    else {
        panic!("broker did not receive an invocation")
    };
    let actual = attestation.expect("invocation carries its chat attestation");
    assert_eq!(actual.subjects.name(), claim.subjects.name());
    assert_eq!(actual.agent, claim.agent);
    assert_eq!(actual.scope, claim.scope);
    assert!(actual.binds(&invocation.id));
    assert_eq!(
        invocation.capability.to_string(),
        "dekopon-provider-follow.stay"
    );
    assert_eq!(invocation.input, json!({}));
    for follow in std::mem::take(&mut *pending.lock()) {
        follow.write();
    }
    let crate::follow::FollowHome::Conversation(home) = home else {
        unreachable!("a parsed transport has a conversation home")
    };
    let persisted = fixture
        .store
        .snapshot_for_test(&home)
        .expect("the follow persisted");
    let follows = persisted
        .follows
        .into_iter()
        .map(|row| (crate::follow::FollowHome::Conversation(home.clone()), row))
        .collect();
    assert!(matches!(
        crate::follow::FollowTable::restored(None, follows, SystemTime::now())
            .ticket(&key, SystemTime::now()),
        crate::follow::FollowTicket::Active { .. }
    ));
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one follow witness spans two speakers and their ordered broker requests"
)]
async fn a_followed_non_owner_invokes_only_its_fresh_named_capability() {
    let directory = temporary();
    let mut broker = dekopon_test_support::BrokerFixture::answering(
        directory.path(),
        [
            ResponseEnvelope::chat_capabilities(
                vec![capability("cli-probe.reverse")],
                vec!["probe".into()],
                BTreeMap::new(),
                Some("owner".parse().unwrap()),
            ),
            ResponseEnvelope::chat_capabilities(
                vec![capability("cli-probe.upper")],
                vec!["probe".into()],
                BTreeMap::new(),
                Some("non-owner".parse().unwrap()),
            ),
            refused_command(
                "dekopon-shell: probe: cli-probe.reverse isn't granted in this chat. Granted here: cli-probe.upper. `probe --help` shows command syntax.\n",
            ),
            upper_proposal("hello"),
            ResponseEnvelope::invocation(record_success(), Vec::new(), Vec::new(), Vec::new()),
        ],
    );
    let models = ModelScript::new([
        answer("Owner replied."),
        script_call("probe reverse --text secret"),
        script_call("probe upper --text hello"),
        answer("The probe answered HELLO."),
    ]);
    let mut runner = Arc::into_inner(runner(
        ResolvedBroker {
            socket_path: broker.socket().to_path_buf(),
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        Arc::clone(&models),
        4,
    ))
    .unwrap();
    let table = Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    ));
    let mut route = route(model_config());
    route.follow = true;
    let mut inbound = message_from("drn:tel:number::16034700183", "check hello");
    inbound.message_id = MessageId::Follow("native-id".into(), 0);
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
    let driver = Arc::new(RecordingDriver::default());
    let runner = Arc::new(runner);
    let mut owner = message_from(
        "drn:tel:number::16034700182",
        "owner invites another speaker",
    );
    owner.message_id = MessageId::Follow("owner-id".into(), 0);
    for speaker in [owner.clone(), inbound.clone()] {
        tokio::time::timeout(
            Duration::from_secs(5),
            run_session(
                Arc::clone(&runner),
                route.clone(),
                speaker,
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            ),
        )
        .await
        .expect("follow turn completes");
    }
    assert_eq!(
        driver.replies(),
        ["Owner replied.", "The probe answered HELLO."]
    );
    assert_eq!(models.requests(), 4);
    let previous = broker.request().await;
    let BrokerRequest::Capabilities {
        attestation: Some(owner_claim),
        ..
    } = previous.request
    else {
        panic!("owner turn must open its own leg: {previous:?}");
    };
    assert_eq!(owner_claim.subjects, owner.subject);
    assert_eq!(
        owner_claim.scope.as_ref().unwrap().trigger,
        dekopon_broker_protocol::Trigger::Message
    );
    let capabilities = broker.request().await;
    let BrokerRequest::Capabilities {
        attestation: Some(claim),
        ..
    } = capabilities.request
    else {
        panic!("first request must open the speaker's leg: {capabilities:?}");
    };
    assert_eq!(claim.subjects, inbound.subject);
    assert_eq!(
        claim.scope.as_ref().unwrap().trigger,
        dekopon_broker_protocol::Trigger::Message
    );
    let unlisted = broker.request().await;
    let BrokerRequest::Run {
        attestation: Some(unlisted_claim),
        word: unlisted_word,
        argv: unlisted_argv,
        ..
    } = unlisted.request
    else {
        panic!("unlisted command is resolved without invocation: {unlisted:?}");
    };
    assert_eq!(unlisted_claim.subjects, inbound.subject);
    assert_eq!(
        unlisted_claim.scope.as_ref().unwrap().trigger,
        dekopon_broker_protocol::Trigger::Message
    );
    assert_eq!(unlisted_word, "probe");
    assert_eq!(
        unlisted_argv,
        ["reverse", "--text", "secret"]
            .map(|text| dekopon_broker_protocol::Arg::Text(text.to_owned()))
    );
    let command = broker.request().await;
    let BrokerRequest::Run {
        attestation: Some(claim),
        word,
        argv,
        invocation,
        ..
    } = command.request
    else {
        panic!("second request must resolve the named command: {command:?}");
    };
    assert_eq!(claim.subjects, inbound.subject);
    assert_eq!(
        claim.scope.as_ref().unwrap().trigger,
        dekopon_broker_protocol::Trigger::Message
    );
    assert_eq!(word, "probe");
    assert_eq!(
        argv,
        ["upper", "--text", "hello"]
            .map(|text| dekopon_broker_protocol::Arg::Text(text.to_owned()))
    );
    assert!(claim.binds(&invocation));
    assert!(
        broker.recorded().is_empty(),
        "two fresh capabilities requests, one permitted invocation and no unlisted invocation"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_follow_refused_or_empty_fresh_leg_never_spends_a_model_call_or_posts() {
    for (label, response) in [
        (
            "unmapped",
            ResponseEnvelope::error(dekopon_broker_protocol::ERROR_UNAUTHENTICATED, "unmapped"),
        ),
        (
            "forbidden",
            ResponseEnvelope::error(dekopon_broker_protocol::ERROR_UNAUTHENTICATED, "forbidden"),
        ),
        (
            "empty-or-revoked",
            ResponseEnvelope::capabilities(Vec::new(), Vec::new(), BTreeMap::new()),
        ),
    ] {
        let directory = temporary();
        let mut broker =
            dekopon_test_support::BrokerFixture::answering(directory.path(), [response]);
        let resolved = ResolvedBroker {
            socket_path: broker.socket().to_path_buf(),
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        };
        let models = ModelScript::forbidden();
        let mut runner = Arc::into_inner(runner(resolved, Arc::clone(&models), 4)).unwrap();
        let table = Arc::new(crate::follow::FollowTable::restored(
            None,
            Vec::new(),
            SystemTime::now(),
        ));
        let mut route = route(model_config());
        route.follow = true;
        let mut inbound = message_from("drn:tel:number::16034700183", "ambient sentinel");
        inbound.message_id = MessageId::Follow("native-id".into(), 0);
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
        let driver = Arc::new(RecordingDriver::default());
        tokio::time::timeout(
            Duration::from_secs(5),
            run_session(
                Arc::new(runner),
                route,
                inbound.clone(),
                Arc::clone(&driver) as Arc<dyn ChatDriver>,
            ),
        )
        .await
        .expect("refused turn completes");
        assert_eq!(models.requests(), 0, "{label}");
        assert!(driver.replies().is_empty(), "{label}");
        let request = broker.request().await;
        assert!(
            matches!(request.request, BrokerRequest::Capabilities { attestation: Some(ref claim), .. }
                if claim.subjects == inbound.subject
                    && claim.scope.as_ref().is_some_and(|scope| scope.trigger == dekopon_broker_protocol::Trigger::Message)),
            "{label}"
        );
        assert!(
            broker.recorded().is_empty(),
            "{label}: no capability invocation"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_inactive_follow_or_its_question_records_only_category_metadata() {
    for asked in [false, true] {
        an_inactive_invitation_runs_nothing(asked).await;
    }
}

async fn an_inactive_invitation_runs_nothing(asked: bool) {
    let directory = temporary();
    let (capture, _guard) = capture_spans();
    let mut broker = dekopon_test_support::BrokerFixture::answering(directory.path(), []);
    let resolved = ResolvedBroker {
        socket_path: broker.socket().to_path_buf(),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    let models = ModelScript::forbidden();
    let mut runner = Arc::into_inner(runner(resolved, Arc::clone(&models), 4)).unwrap();
    runner.follow = Some(Arc::new(crate::follow::FollowTable::restored(
        None,
        Vec::new(),
        SystemTime::now(),
    )));
    let mut route = route(model_config());
    route.follow = true;
    let mut inbound = message_from("drn:tel:number::16034700183", "private payload sentinel");
    inbound.message_id = MessageId::Follow("native-id".into(), 0);
    if asked {
        let anchor = crate::wake::Anchor::for_job(&inbound, &route).unwrap();
        let id = dekopon_process::SubagentId::new(dekopon_process::JobId::new(1), 1);
        inbound = anchor.question_inbound(id, inbound.text, None, None, CancelSignal::never());
    }
    let driver = Arc::new(RecordingDriver::default());
    run_session(
        Arc::new(runner),
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;
    assert_eq!(models.requests(), 0);
    assert!(broker.recorded().is_empty());
    assert!(driver.replies().is_empty());
    let events = capture.events_where("dekopon_gatewayd", &[("audit.event", "gateway.follow")]);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("operation"), Some("refused"));
    assert_eq!(events[0].field("reason"), Some("inactive"));
    for forbidden in [
        "subject",
        "principal",
        "conversation",
        "text",
        "payload",
        "capabilities",
    ] {
        assert_eq!(events[0].field(forbidden), None);
    }
}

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

const NESTED_FOLLOW: &str = "follow: only the main script of the agent that was asked can follow or leave this chat. Nothing changed.";
const NESTED_SCRIPT: &str = "follow stay >/dev/null; echo $?; follow leave >/dev/null; echo $?; chat-progress reading >/dev/null; echo $?; chat slack import";

fn nested_responses() -> Vec<ResponseEnvelope> {
    use crate::follow::{LEAVE, STAY};
    let actions = [
        STAY,
        LEAVE,
        "gateway-actions.progress",
        "chat.slack.asset.import",
    ];
    vec![
        ResponseEnvelope::capabilities(
            actions.into_iter().map(capability).collect(),
            vec!["follow".into(), "chat-progress".into(), "chat".into()],
            BTreeMap::new(),
        ),
        invoked(STAY, json!({})),
        invoked(LEAVE, json!({})),
        invoked("gateway-actions.progress", json!({"text":"reading"})),
        invoked("chat.slack.asset.import", json!({})),
    ]
}

fn check_nested_output(output: &str, import: &str, notice: &str) {
    let expected = format!(
        "{NESTED_FOLLOW}\n126\n{NESTED_FOLLOW}\n126\nnot shown: a note from a subagent or a background job doesn't reach the chat\n0\nchat.slack.asset.import: failed: {import}\n{notice}[exit code: 1]"
    );
    assert!(output.ends_with(&expected), "{output}");
    assert_eq!(
        output.matches("[failed, script continued:").count(),
        usize::from(!notice.is_empty()),
        "{output}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subagent_cannot_follow_or_show_notes_and_can_ask_its_parent_for_files() {
    use crate::children::tests::{Fixture, claim, direct, task};
    let directory = temporary();
    let (broker, _requests) = stub_broker(directory.path(), nested_responses()).await;
    let model = ModelScript::new([script_call(NESTED_SCRIPT), answer("done")]);
    let fixture = Fixture::new(false, vec![], 1).await;
    let child = crate::children::Children::new(
        Arc::clone(&fixture.live),
        &runner(broker, Arc::clone(&model), 4),
    );
    let tree = fixture.tree(Duration::from_secs(60));
    let parent = fixture.register(
        &claim(
            "writer",
            dekopon_broker_protocol::ChatTransportKind::Local,
            direct("second"),
            None,
        ),
        &tree,
    );
    child
        .run(fixture.call(&parent), "local-qwen", task("test"))
        .await
        .unwrap();
    check_nested_output(
        &tool_message(&model, 1),
        "a subagent can't import files from the chat; ask the agent that started you to share it",
        "[failed, script continued: follow exit 126 ×2]\n",
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_cannot_follow_or_show_notes_and_needs_slack_for_import() {
    let directory = temporary();
    let mut replies = nested_responses();
    replies.insert(0, replies[0].clone());
    let (broker, _requests) = super::jobs_e2e::host_stub_broker(directory.path(), replies).await;
    let model = ModelScript::new([
        script_call(&format!("{{ {NESTED_SCRIPT}; }} & wait $!")),
        answer("done"),
    ]);
    run_session(
        super::jobs_e2e::runner_with_jobs(broker, Arc::clone(&model), 1, 2),
        route(model_config()),
        message("test"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    check_nested_output(
        &tool_message(&model, 1),
        "attachment import requires a Slack conversation",
        "[failed, script continued: job 1: follow exit 126 ×2]\n",
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_script_cannot_follow_or_leave() {
    let directory = temporary();
    let (broker, _requests) = stub_broker(directory.path(), nested_responses()).await;
    let leg = dekopon_agent::BrokerLeg::connect(broker.leg_client().unwrap(), None)
        .await
        .unwrap();
    let threads = serving_threads();
    tokio::task::spawn_blocking(move || {
        let tree = dekopon_process::TreeContext::new(
            Default::default(),
            dekopon_process::CallBudget::new(4),
            threads.clone(),
        );
        let shell = dekopon_shell::Interpreter::new(*tree.limits(), threads);
        for script in ["follow stay >/dev/null", "follow leave >/dev/null"] {
            let outcome = shell.run_child(script, None, &leg, &tree);
            assert_eq!(outcome.exit_code.get(), 126);
            assert!(outcome.output.is_empty());
            assert_eq!(outcome.stderr, format!("{NESTED_FOLLOW}\n"));
        }
    })
    .await
    .unwrap();
}
