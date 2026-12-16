use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn agent_config_inspection_shows_the_instructions_the_turn_received() {
    const AUTHORED: &str = "Use the authored instructions.";
    const PRIVATE: &str = "Use this private instruction.";
    for (enabled, expected) in [(true, PRIVATE), (false, AUTHORED)] {
        let directory = temporary();
        let store = crate::store::DurableStore::acquire(
            &crate::store::DurableSettings {
                path: directory.path().join("settings.sqlite"),
                sync: crate::store::SyncMode::Normal,
            },
            &crate::store::LegacyInputs::default(),
        )
        .unwrap()
        .store;
        store
            .patch_settings(
                &"alice".parse().unwrap(),
                &"reviewer".parse().unwrap(),
                serde_json::from_value(json!({"set": {"promptInstructions": PRIVATE}})).unwrap(),
            )
            .unwrap();
        let (broker, _observed) = stub_broker(
            directory.path(),
            vec![
                ResponseEnvelope::chat_capabilities(
                    vec![
                        capability("cli-probe.upper"),
                        capability(dekopon_agent::prompt::INSPECT_AGENT_CONFIG_CAPABILITY),
                    ],
                    Vec::new(),
                    BTreeMap::new(),
                    None,
                    Some("alice".parse().unwrap()),
                ),
                ResponseEnvelope::invocation(
                    record_result(InvocationOutcome::Succeeded, None),
                    vec![],
                    vec![],
                    vec![],
                ),
            ],
        )
        .await;
        let models = ModelScript::new([inspect_agent_config(), answer("Done.")]);
        let mut runner = Arc::into_inner(runner(broker, Arc::clone(&models), 4)).unwrap();
        runner.durable = Some(store);
        let mut route = route(model_config());
        route.instructions = Some(AUTHORED.to_owned());
        route.private_prompt_overrides = enabled;
        let mut message = owned_slack_message("inspect", false);
        message.conversation.kind = ConversationKind::DirectMessage;
        message.conversation.id = "d0123abc".to_owned();
        message.conversation.thread = None;
        message.reply = ReplyTarget::Slack {
            channel: "d0123abc".to_owned(),
            thread_ts: None,
        };
        message.thread_continuation = None;
        run_session(
            Arc::new(runner),
            route,
            message,
            Arc::new(RecordingDriver::default()),
        )
        .await;
        let result: Value = serde_json::from_str(&tool_message(&models, 1)).unwrap();
        assert_eq!(
            result["prompt"]["instructions"], expected,
            "enabled {enabled}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn broker_refusal_prevents_config_disclosure_even_after_a_positive_listing() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        inspection_responses(InvocationOutcome::Denied),
    )
    .await;
    let models = ModelScript::new([inspect_agent_config(), answer("Unavailable.")]);
    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("inspect"),
        Arc::new(RecordingDriver::default()),
    )
    .await;
    assert_eq!(
        tool_message(&models, 1),
        "Configuration inspection is not authorized."
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_authorized_agent_can_inspect_its_credential_free_effective_configuration() {
    let directory = temporary();
    let (broker, mut observed) = stub_broker(
        directory.path(),
        inspection_responses(InvocationOutcome::Succeeded),
    )
    .await;
    let models = ModelScript::new([
        inspect_agent_config(),
        answer("I have prepared the configuration table."),
    ]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route(model_config()),
        message("what is this agent's configuration?"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    assert_eq!(
        driver.replies(),
        vec!["I have prepared the configuration table.".to_owned()]
    );
    assert_eq!(models.requests(), 2);
    assert_eq!(
        models.tool_names(0),
        vec![
            "bash".to_owned(),
            IMPROVEMENT_TOOL_NAME.to_owned(),
            AGENT_CONFIG_TOOL_NAME.to_owned(),
            "wake_reason".to_owned(),
            "fetch_chat_asset".to_owned()
        ]
    );

    let result = models
        .prompt(1)
        .into_iter()
        .find_map(|(role, content)| (role == "tool").then_some(content))
        .expect("second request carries the meta result");
    let encoded = result;
    let result: Value = serde_json::from_str(&encoded).expect("meta result is JSON");
    assert_eq!(result["agent"]["id"], "reviewer");
    assert_eq!(result["agent"]["description"], "Reviews things");
    assert_eq!(result["agent"]["modelClass"], "reasoning");
    assert_eq!(result["prompt"]["instructions"], "Answer briefly.");
    assert_eq!(result["session"]["maxSteps"], 4);
    assert_eq!(result["session"]["maxCapabilityCalls"], 8);
    assert_eq!(
        result["session"]["memory"],
        json!({"mode": "oneShot"}),
        "one-shot inspection stays exactly mode-only"
    );
    assert_eq!(result["effectiveAuthorization"]["engine"], "Cedar");
    assert_eq!(
        result["effectiveAuthorization"]["capabilities"][0]["id"],
        "cli-probe.upper"
    );
    assert_eq!(
        result["effectiveAuthorization"]["capabilities"][0]["effect"],
        "read-only"
    );
    assert_eq!(result["security"]["credentialsIncluded"], false);
    assert_eq!(result["security"]["rawCedarIncluded"], false);
    assert_eq!(result["security"]["identityIncluded"], false);
    assert!(result.get("principal").is_none());
    assert!(result.get("subject").is_none());
    assert!(!encoded.contains("http://127.0.0.1:1/v1"));
    assert!(!encoded.contains("qwen3"));
    assert!(!encoded.contains(SUBJECT));
    assert!(!encoded.contains(&directory.path().display().to_string()));

    let request = observed.recv().await.expect("one capability listing");
    assert!(matches!(
        request.request,
        BrokerRequest::Capabilities {
            attestation: Some(Attestation { scope: Some(_), .. }),
            ..
        }
    ));
    let request = observed
        .recv()
        .await
        .expect("fresh broker invocation for inspection");
    assert!(matches!(request.request, BrokerRequest::Invoke { .. }));
    assert!(observed.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn memory_level_is_visible_in_effective_configuration_without_identity() {
    let directory = temporary();
    let (broker, _observed) = stub_broker(
        directory.path(),
        inspection_responses(InvocationOutcome::Succeeded),
    )
    .await;
    let models = ModelScript::new([inspect_agent_config(), answer("Configured.")]);
    let driver = Arc::new(RecordingDriver::default());

    run_session(
        runner(broker, Arc::clone(&models), 4),
        persistent_route(
            model_config(),
            MemoryWindow {
                level: config::MemoryLevel::Channel,
                ..window()
            },
        ),
        message("what is this agent's configuration?"),
        driver as Arc<dyn ChatDriver>,
    )
    .await;

    let encoded = models
        .prompt(1)
        .into_iter()
        .find_map(|(role, content)| (role == "tool").then_some(content))
        .expect("second request carries the meta result");
    let result: Value = serde_json::from_str(&encoded).expect("meta result is JSON");
    assert_eq!(
        result["session"]["memory"],
        json!({
            "mode": "persistent",
            "level": "channel",
            "idle_timeout_ms": 900_000,
            "max_turns": 12,
            "max_bytes": 65_536
        })
    );
    assert!(result["session"]["memory"].get("scope").is_none());
    assert!(result.get("subject").is_none());
    assert!(result.get("principal").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_route_that_withholds_self_inspection_offers_no_such_tool() {
    let directory = temporary();
    let (broker, _observed) =
        stub_broker(directory.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("Nothing to show.")]);
    let driver = Arc::new(RecordingDriver::default());
    let route = crate::routes::BoundRoute {
        ..route(model_config())
    };

    run_session(
        runner(broker, Arc::clone(&models), 4),
        route,
        message("what is this agent's configuration?"),
        Arc::clone(&driver) as Arc<dyn ChatDriver>,
    )
    .await;

    let tools = models.tool_names(0);
    assert!(
        !tools.contains(&dekopon_agent::prompt::AGENT_CONFIG_TOOL_NAME.to_owned()),
        "the withheld tool is absent from the model's list: {tools:?}"
    );
    assert_eq!(driver.replies(), vec!["Nothing to show.".to_owned()]);
}
