use super::*;

#[tokio::test]
async fn telemetry_transport_defaults_to_http_and_refuses_grpc() {
    let directory = temporary();
    let mut input = document(directory.path());
    input["telemetry"] = json!({
        "endpoint": "http://openobserve:5080/api/default",
        "serviceName": "dekopon-gatewayd",
        "exportTimeoutMs": 5000
    });
    let resolved = load(directory.path(), &input)
        .await
        .expect("telemetry without a transport resolves");
    assert!(resolved.telemetry.is_some());

    input["telemetry"]["transport"] = json!("grpc");
    let error = load(directory.path(), &input)
        .await
        .expect_err("the grpc transport is refused");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::Telemetry {
            source: dekopon_telemetry::TelemetryError::GrpcTransport
        }
    )));
}

#[tokio::test]
async fn a_complete_configuration_resolves_with_documented_defaults() {
    let directory = temporary();
    let resolved = load(directory.path(), &document(directory.path()))
        .await
        .expect("a complete configuration resolves");

    assert_eq!(resolved.transports.len(), 1);
    assert_eq!(resolved.routes.len(), 1);
    assert_eq!(resolved.sessions.max_concurrent, 4);
    assert!(resolved.sessions.reply_on_busy);
    assert_eq!(resolved.shutdown_grace, Duration::from_secs(120));
    assert_eq!(resolved.broker.server_uid, 501);
    assert!(resolved.telemetry.is_none());
    assert_eq!(resolved.sessions.max_conversations, 1024);
    assert!(matches!(
        resolved.routes[0].memory,
        MemoryPolicy::Persistent(_)
    ));
}

#[tokio::test]
async fn a_route_without_limits_binds_the_documented_ones() {
    let directory = temporary();
    let config = resolved(directory.path(), &document(directory.path())).await;
    let table = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    let route = table.first_route();
    assert_eq!(route.limits.max_steps, 100);
    assert_eq!(route.limits.max_capability_calls, 256);
    assert_eq!(route.script_timeout, Duration::from_secs(330));
    assert_eq!(route.max_duration, Some(Duration::from_secs(1800)));
}

#[tokio::test]
async fn steering_defaults_to_boundary_and_each_mode_survives_route_binding() {
    let directory = temporary();
    for (value, expected) in [
        (None, crate::config::Steering::Boundary),
        (Some("abort"), crate::config::Steering::Abort),
        (Some("boundary"), crate::config::Steering::Boundary),
        (Some("queue"), crate::config::Steering::Queue),
    ] {
        let mut document = document(directory.path());
        if let Some(value) = value {
            document["routes"]["/fauxlack/dev/dm"]["steering"] = json!(value);
        }
        let resolved = load(directory.path(), &document)
            .await
            .expect("steering configuration");
        assert_eq!(resolved.routes[0].steering, expected);
        let routes =
            RoutingTable::bind(&resolved, &catalog(true, Some("reasoning"))).expect("routes");
        assert_eq!(
            routes.route(&message("hello")).expect("route").steering,
            expected
        );
    }
    for value in ["Abort", "unknown"] {
        let mut document = document(directory.path());
        document["routes"]["/fauxlack/dev/dm"]["steering"] = json!(value);
        assert!(matches!(
            load(directory.path(), &document).await,
            Err(ConfigError::Decode { .. })
        ));
    }
}

#[tokio::test]
async fn persistent_memory_defaults_survive_route_binding() {
    let directory = temporary();
    for path in ["/fauxlack/dev/dm", "/fauxlack/dev"] {
        let mut document = document(directory.path());
        document["routes"]["/fauxlack/dev/dm"]["memory"] = json!({"mode": "persistent"});
        document["routes"] = json!({(path):document["routes"]["/fauxlack/dev/dm"]});
        let resolved = load(directory.path(), &document)
            .await
            .expect("persistent route");
        let expected = MemoryPolicy::Persistent(MemoryWindow {
            level: config::MemoryLevel::Thread,
            idle_timeout: Duration::from_secs(900),
            limits: HistoryLimits {
                max_turns: 12,
                max_bytes: 64 * 1024,
            },
            forget_after: DEFAULT_FORGET_AFTER,
        });
        assert_eq!(resolved.routes[0].memory, expected);
        let routes = RoutingTable::bind(&resolved, &catalog(true, Some("reasoning")))
            .expect("persistent route binds");
        assert_eq!(
            routes
                .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
                .expect("route matches")
                .memory,
            expected,
            "effective memory must survive into bound route state"
        );
    }
}

#[tokio::test]
async fn journal_less_persistent_memory_warns_once_and_has_no_durable_policy() {
    let directory = temporary();
    let mut input = document(directory.path());
    input["routes"]["/fauxlack/dev/dm"]["memory"] = json!({"forgetAfterMs":100,"forgetting":"on"});
    input["routes"]["/fauxlack/dev/dm"]["limits"] =
        json!({"maxDurationMs":100,"scriptTimeoutMs":200});
    let second_route = input["routes"]["/fauxlack/dev/dm"].clone();
    input["routes"]["/fauxlack/dev/channel"] = second_route;
    let resolved = load(directory.path(), &input)
        .await
        .expect("window-only configuration");
    assert!(resolved.warnings.is_empty());
    assert_eq!(
        resolved.routes[0].limits.script_timeout(),
        Duration::from_millis(200)
    );
    assert!(
        resolved
            .routes
            .iter()
            .all(|route| route.memory_knobs.is_none())
    );
    let catalog_path = directory.path().join("dekopon.yaml");
    fs::write(&catalog_path, catalog_text(true, Some("reasoning"))).expect("catalog fixture");
    fs::set_permissions(&catalog_path, fs::Permissions::from_mode(0o600)).expect("private catalog");
    let warnings = async |input: &Value| {
        let report = crate::check(write_config(directory.path(), input), None, None).await;
        assert!(report.problems.is_empty(), "{:?}", report.problems);
        report
            .warnings
            .iter()
            .map(|warning| dekopon_core::error_chain(warning))
            .collect::<Vec<_>>()
    };
    let base = "sessions.memory.path is unset. Chat history expires on idle or restart and memory tools are unavailable.";
    assert_eq!(warnings(&input).await, [base]);

    input["sessions"]["durable"] = json!({"path": directory.path().join("state.sqlite")});
    assert_eq!(
        warnings(&input).await,
        [format!(
            "{base} On persistent routes, sessions.durable.path can still hold unencrypted subagent conversations and tool results across restarts."
        )]
    );

    let mut journaled = input.clone();
    journaled["sessions"]["memory"] = json!({"path": "journal"});
    journaled["sessions"]["assets"] = json!({"path": "assets"});
    assert!(warnings(&journaled).await.is_empty());

    for path in ["/fauxlack/dev/dm", "/fauxlack/dev/channel"] {
        input["routes"][path]["memory"] = json!({"mode": "oneShot"});
    }
    assert!(warnings(&input).await.is_empty());
}

#[tokio::test]
async fn memory_knobs_resolve_on_routes_with_agent_retention() {
    let directory = temporary();
    let mut input = document(directory.path());
    input["sessions"] = json!({"assets": {"path": "assets"}, "memory": {"path":"journal",
        "agents": {"reviewer": {"retention": {"maxBytes": 4096}}}
    }});
    input["routes"]["/fauxlack/dev/dm"]["memory"] = json!({"hotTurns": 3, "summaries": {"parts": [100, 400]},
            "capture": {"maxItemBytes": 4096}});
    let config = load(directory.path(), &input).await.unwrap();
    assert_eq!(
        config.memory.agents[&config.routes[0].agent]
            .max_bytes
            .get(),
        4096
    );
    let knobs = config.routes[0].memory_knobs.clone().expect("knobs");
    assert_eq!(knobs.hot_turns, 3);
    assert_eq!(knobs.capture_max_item_bytes, 4096);
    assert_eq!(
        knobs
            .summaries
            .as_ref()
            .expect("summaries")
            .parts
            .iter()
            .map(|part| part.get())
            .collect::<Vec<_>>(),
        [100, 400]
    );
    assert_eq!(knobs.selection, crate::config::memory::Selection::Ladder);
    assert_eq!(
        knobs.forgetting,
        dekopon_agent::memory_tools::Forgetting::Off
    );
    match config.routes[0].memory {
        MemoryPolicy::Persistent(window) => {
            assert_eq!(window.limits.max_bytes, 512 * 1024);
        }
        MemoryPolicy::OneShot => panic!("persistent route"),
    }
    input["routes"]["/fauxlack/dev/dm"]["memory"] = json!({"mode": "persistent", "hotTurns": 2, "summaries": "off",
        "forgetting": "on", "selection": {"decider": {"capability": "decide.choose", "backend": "openrouter-luna",
            "model": "openai/gpt-6-luna-decisions", "requireProbabilities": false}}});
    let config = load(directory.path(), &input)
        .await
        .expect("route knobs resolve");
    let knobs = config.routes[0].memory_knobs.clone().expect("knobs");
    assert_eq!(knobs.hot_turns, 2);
    assert!(knobs.summaries.is_none());
    assert_eq!(
        knobs.forgetting,
        dekopon_agent::memory_tools::Forgetting::On
    );
    assert!(matches!(
        knobs.selection,
        crate::config::memory::Selection::Decider(_)
    ));
    let routes =
        RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).expect("bound knobs");
    assert!(
        routes
            .route(&routed("dev", ConversationKind::DirectMessage, "dev"))
            .expect("route")
            .memory_knobs
            .as_ref()
            .is_some_and(|knobs| knobs.summaries.is_none())
    );
    input["routes"]["/fauxlack/dev/dm"]["memory"] = json!({"mode": "oneShot"});
    let config = load(directory.path(), &input)
        .await
        .expect("one-shot route");
    assert!(config.routes[0].memory_knobs.is_none());
}

#[test]
fn a_model_api_key_variable_is_absent_or_usable_and_never_silently_empty() {
    let variable = "DEKOPON_GATEWAYD_TEST_MODEL_KEY_4F1A62";
    let model = |api_key_env: Option<&str>| ModelConfig::OpenaiCompatible {
        description: None,
        effort: None,
        ca_bundles: Default::default(),
        name: "fast".to_owned(),
        endpoint: "http://127.0.0.1:8080/v1/chat/completions".to_owned(),
        model: "qwen3".to_owned(),
        api_key_env: api_key_env.map(ToOwned::to_owned),
        timeout_ms: 60_000,
        stream: true,
        generation: None,
        classes: vec!["fast".to_owned()],
        modalities: Vec::new(),
    };

    assert!(
        model_bearer_token(&model(None))
            .expect("an endpoint that needs no key is not a startup failure")
            .is_none()
    );

    assert_eq!(
        model_credential("fast", variable, Some(OsString::from("sk-live-1")))
            .expect("a set variable is the token"),
        "sk-live-1"
    );

    for (value, problem) in [
        (None, "is not set"),
        (Some(OsString::from("   ")), "is set to an empty value"),
    ] {
        let error = model_credential("fast", variable, value)
            .expect_err("a model that cannot present its key must not start");
        let rendered = error.to_string();
        assert!(rendered.contains(variable), "{rendered}");
        assert!(rendered.contains("fast"), "{rendered}");
        let cause = std::error::Error::source(&error).expect("the credential problem is the cause");
        assert!(cause.to_string().contains(problem), "{cause}");
    }

    assert!(
        std::env::var_os(variable).is_none(),
        "fixture must stay unset"
    );
    let error = model_bearer_token(&model(Some(variable)))
        .expect_err("a named but unset variable is a startup refusal");
    assert!(error.to_string().contains(variable));
}

#[tokio::test]
async fn foreground_script_and_job_deadlines_do_not_set_the_watch_probe_deadline() {
    let directory = temporary();
    let mut config = document(directory.path());
    config["routes"]["/fauxlack/dev/dm"]["limits"] = json!({
        "scriptTimeoutMs": 330_000,
        "backgroundJobMaxRuntimeMs": 600_000
    });
    config["sessions"]["wakes"] = json!({
        "minWatchIntervalMs": 1000,
        "watchProbeMaxRuntimeMs": 800
    });
    let loaded = load(directory.path(), &config).await.unwrap();
    assert_eq!(
        loaded.wakes.unwrap().bounds.watch_probe_max_runtime,
        Duration::from_millis(800)
    );

    config["sessions"]["wakes"]["watchProbeMaxRuntimeMs"] = json!(2000);
    let loaded = load(directory.path(), &config).await.unwrap();
    assert_eq!(
        loaded.wakes.unwrap().bounds.watch_probe_max_runtime,
        Duration::from_millis(1000)
    );
}

#[tokio::test]
async fn a_memory_path_enables_stored_turns_and_resolves_relative_to_the_config() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["sessions"] = json!({"memory": {"path": "journal"}, "assets": {"path": "assets"}});
    document["routes"]["/fauxlack/dev/dm"]["memory"] =
        json!({"mode": "persistent", "forgetAfterMs": 86_400_000});
    let resolved = load(directory.path(), &document)
        .await
        .expect("a journaled persistent route resolves");

    let window = resolved.routes[0].memory.window().expect("persistent");
    assert_eq!(window.forget_after, Duration::from_secs(86_400));
    let journal = resolved.journal.expect("journal");
    assert_eq!(journal.retention, Duration::from_secs(7 * 86_400));
    assert!(journal.dir.is_absolute() && journal.dir.ends_with("journal"));
    let knobs = resolved.routes[0]
        .memory_knobs
        .as_ref()
        .expect("journal defaults");
    assert_eq!(knobs.hot_turns, 10);
    assert_eq!(knobs.capture_max_item_bytes, 256 * 1024);
    assert!(knobs.summaries.is_none());
    assert_eq!(knobs.selection, crate::config::memory::Selection::Ladder);

    document["routes"]["/fauxlack/dev/dm"]["memory"]["summaries"] = json!({});
    let resolved = load(directory.path(), &document)
        .await
        .expect("route opts into summaries");
    let knobs = resolved.routes[0].memory_knobs.as_ref().expect("knobs");
    let summaries = knobs.summaries.as_ref().expect("default summary parts");
    assert_eq!(
        summaries
            .parts
            .iter()
            .map(|part| part.get())
            .collect::<Vec<_>>(),
        [200, 1024, 4096]
    );
}

#[test]
fn the_broker_socket_falls_back_to_the_documented_discovery_default() {
    let mut document = serde_json::from_value::<crate::GatewaydConfig>(document(Path::new("/tmp")))
        .expect("fixture decodes");
    document.broker.socket_path = None;

    let resolved = config::resolve(
        document,
        PathBuf::from("/tmp/dekopon-gatewayd.json"),
        &BrokerSocketDiscovery::new(None, None, Some(PathBuf::from("/run/user/1000")), None),
        501,
        crate::config::LoadMode::Boot,
    )
    .expect("discovery resolves");

    assert_eq!(
        resolved.broker.socket_path,
        PathBuf::from("/run/user/1000/dekopon/broker.sock")
    );
}

#[tokio::test]
async fn one_shot_routes_warn_only_about_written_history_settings() {
    let root = temporary();
    let mut doc = document(root.path());
    doc["routes"]["/fauxlack/dev/dm"]["memory"] =
        json!({"mode":"oneShot","idleTimeoutMs":100,"summaries":{}});
    let config = resolved(root.path(), &doc).await;
    assert_eq!(config.routes[0].memory, MemoryPolicy::OneShot);
    assert!(matches!(
        config.warnings.into_iter().collect::<Vec<_>>().as_slice(),
        [
            crate::FolderWarning::Unused {
                key: "memory.idleTimeoutMs",
                ..
            },
            crate::FolderWarning::Unused {
                key: "memory.summaries",
                ..
            }
        ]
    ));
}
