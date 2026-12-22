use super::*;

fn read_skill(name: &str) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: format!("skill-{name}").into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: SKILL_TOOL_NAME.to_owned(),
                arguments: json!({"name": name}).to_string(),
            },
        }],
        None,
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn chat_reminder_and_job_turns_offer_the_same_base_tools() {
    for message_id in [
        message("chat").message_id,
        MessageId::Wake {
            id: dekopon_agent::wake::WakeId(42),
            notice: "scheduled".into(),
            origin: crate::wake::WakeOrigin::Scheduled,
        },
        MessageId::Job {
            receipt: None,
            id: dekopon_process::JobId::new(9),
            agent: "reviewer".parse().unwrap(),
        },
    ] {
        let directory = temporary();
        let (broker, _observed) = host_action_responses(
            directory.path(),
            listings(1, &["cli-probe.upper"]),
            &[crate::wake::DELIVER_WAKE_CAPABILITY],
        )
        .await;
        let models = ModelScript::new([answer("done")]);
        run_session(
            runner(broker, Arc::clone(&models), 1),
            route(model_config()),
            InboundMessage {
                message_id,
                ..message("hello")
            },
            Arc::new(RecordingDriver::default()),
        )
        .await;
        assert_eq!(
            models.tool_names(0),
            ["bash", IMPROVEMENT_TOOL_NAME, "fetch_chat_asset"]
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rendered_command_word_reaches_the_model_through_the_broker_leg() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = ModelScript::new([script_call("probe --help"), answer("done")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);

    run_session(
        runner,
        route(model_config()),
        message("show me the help"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["done"]);
    assert!(matches!(
        observed
            .recv()
            .await
            .expect("authorization request")
            .request,
        BrokerRequest::Capabilities { .. }
    ));
    assert!(
        observed.try_recv().is_err(),
        "literal help uses only the cached page"
    );
    let tool = tool_message(&models, 1);
    assert!(tool.contains("Usage: probe <COMMAND>"), "{tool}");
    assert!(tool.contains("[exit code: 0]"), "{tool}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_routes_script_deadline_is_what_the_shell_runs_under() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(directory.path(), vec![probe_listing()]).await;
    let models = ModelScript::new([script_call("while true; do :; done"), answer("done")]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let route = crate::routes::BoundRoute {
        script_timeout: Duration::from_millis(1),
        ..route(model_config())
    };

    run_session(
        runner,
        route,
        message("loop forever"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), ["done"]);
    let tool = tool_message(&models, 1);
    assert!(
        tool.contains("dekopon-shell: script exceeded its 1ms deadline"),
        "the route's number is the one the script ended on: {tool}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_final_turn_decline_after_capability_work_warns_against_blind_retry() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        vec![
            probe_listing(),
            upper_proposal("maybe"),
            ResponseEnvelope::invocation(
                record_result(InvocationOutcome::Succeeded, None),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
        ],
    )
    .await;
    let models = ModelScript::new([script_call("probe upper --text maybe"), decline_reply()]);
    let driver = Arc::new(RecordingDriver::default());
    let runner = runner(broker, Arc::clone(&models), 4);
    let mut route = persistent_route(model_config(), window());
    route.limits.max_steps = 2;

    run_session(
        runner,
        route,
        owned_slack_message("maybe do this", true),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), [UNREPORTED_WORK_REPLY]);
    assert!(matches!(
        observed
            .recv()
            .await
            .expect("authorization request")
            .request,
        BrokerRequest::Capabilities {
            attestation: Some(Attestation { scope: Some(_), .. }),
            ..
        }
    ));
    let run = observed.recv().await.expect("the command run").request;
    assert!(
        matches!(
            &run,
            BrokerRequest::Run { word, argv, .. }
                if word == "probe" && argv == &["upper", "--text", "maybe"].map(|text| dekopon_broker_protocol::Arg::Text(text.to_owned()))
        ),
        "{run:?}"
    );
    assert!(
        observed.try_recv().is_err(),
        "the warning is not a delivered model answer and must not be durably recorded"
    );
}

#[tokio::test]
async fn a_bound_route_carries_the_skills_its_agent_mounts() {
    let directory = temporary();
    let _skill = mounted_skill(&directory.path().join("skills"), "counting");
    let text = format!(
        "{}  skills:\n    - skills/counting\n",
        catalog_text(true, Some("reasoning"))
    );
    let catalog = LocalCatalog::from_str(directory.path().join("dekopon.yaml"), &text)
        .expect("catalog with a skill parses");
    let resolved = load(directory.path(), &document(directory.path()))
        .await
        .expect("configuration resolves");

    let routes = RoutingTable::bind(&resolved, &catalog).expect("route binds");
    let route = routes
        .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
        .expect("route matches");

    assert_eq!(route.skills.len(), 1);
    assert_eq!(route.skills[0].name().as_str(), "counting");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_lists_mounted_skills_by_summary_and_reads_one_on_demand() {
    let directory = temporary();
    let skill = mounted_skill(directory.path(), "counting");
    let (broker, _observed) = stub_broker(
        directory.path(),
        inspection_responses(InvocationOutcome::Succeeded),
    )
    .await;
    let models = ModelScript::new([
        read_skill("counting"),
        inspect_agent_config(),
        answer("Counted twice."),
    ]);
    let driver = Arc::new(RecordingDriver::default());
    let route = crate::routes::BoundRoute {
        skills: Arc::from(vec![skill]),
        ..route(model_config())
    };

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route,
        message("count the posts"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), vec!["Counted twice.".to_owned()]);
    assert_eq!(models.requests(), 3);
    let tools = models.tool_names(0);
    assert!(tools.contains(&SKILL_TOOL_NAME.to_owned()), "{tools:?}");
    assert!(
        tools.contains(&IMPROVEMENT_TOOL_NAME.to_owned()),
        "suggestions are offered on every session: {tools:?}"
    );
    let listing = models
        .prompt(0)
        .into_iter()
        .filter(|(role, _)| role == "system")
        .map(|(_, content)| content)
        .find(|content| content.contains("- counting: Counts things carefully."))
        .expect("the skills listing is a system message");
    assert!(listing.contains("counting"), "{listing}");
    assert!(listing.contains("Counts things carefully."), "{listing}");
    assert!(
        !listing.contains("Always count twice."),
        "the body is read on demand, not listed: {listing}"
    );
    let body = tool_message(&models, 1);
    assert!(body.contains("Always count twice."), "{body}");

    let view: Value =
        serde_json::from_str(&tool_message(&models, 2)).expect("the meta result is JSON");
    assert_eq!(view["skills"][0]["name"], "counting");
    assert_eq!(view["skills"][0]["description"], "Counts things carefully.");
    assert_eq!(
        view["skills"][0]["resources"],
        json!(["references/table.md"])
    );
    assert!(!view.to_string().contains("Always count twice."));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_suggestion_tool_is_offered_on_every_route() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([suggest_improvement(), answer("Noted.")]);
    let driver = Arc::new(RecordingDriver::default());
    let route = route(model_config());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route,
        message("how could this go better?"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(driver.replies(), vec!["Noted.".to_owned()]);
    assert_eq!(models.requests(), 2);
    let tools = models.tool_names(0);
    assert!(
        tools.contains(&IMPROVEMENT_TOOL_NAME.to_owned()),
        "{tools:?}"
    );
    assert!(
        !tools.contains(&SKILL_TOOL_NAME.to_owned()),
        "no skill is mounted, so nothing offers to read one: {tools:?}"
    );
    let recorded = tool_message(&models, 1);
    assert!(
        recorded == "Recorded suggestion for the operator. Continue with the task, or finish.",
        "{recorded}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_with_no_assets_keeps_the_fetch_tool_on_every_turn_and_refuses_the_call() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([
        AssistantTurn::new(
            None,
            vec![ModelToolCall {
                id: "fetch-call".into(),
                kind: "function".to_owned(),
                function: ModelFunctionCall {
                    name: "fetch_chat_asset".to_owned(),
                    arguments: json!({"id": 1}).to_string(),
                },
            }],
            None,
        ),
        answer("There is nothing to look at."),
    ]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("look at my photo"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(models.requests(), 2);
    assert!(
        models
            .tool_names(0)
            .contains(&"fetch_chat_asset".to_owned())
    );
    assert_eq!(models.tool_names(0), models.tool_names(1));
    assert_eq!(
        tool_message(&models, 1),
        "There is no chat-asset:1 in this conversation. The reference lines in the messages above name the ones there are."
    );
    assert!(
        !models
            .prompts
            .lock()
            .iter()
            .flatten()
            .filter_map(ModelMessage::parts)
            .flatten()
            .any(|part| !matches!(part, dekopon_model::model::ContentPart::Text(_)))
    );
    assert_eq!(driver.replies(), ["There is nothing to look at."]);
}
