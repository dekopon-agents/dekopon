use super::*;

#[tokio::test]
async fn model_fragments_keep_their_sources_and_report_every_overlap() {
    use dekopon_core::fragments::FragmentError;

    let root = temporary();
    let model = document(root.path())["models"]["local-qwen"].take();
    let directory = check_fixture(
        root.path(),
        "reviewer",
        &[("extra.yaml", json!({"models": {"spare": model}}))],
    );
    let config = config::load(&directory, crate::current_uid())
        .await
        .unwrap();
    assert_eq!(
        config.model_files["local-qwen"],
        directory.join("host.yaml")
    );
    assert_eq!(config.model_files["spare"], directory.join("extra.yaml"));
    assert_eq!(config.models.len(), 2);

    let third = directory.join("third.yaml");
    write_source(
        &third,
        json!({"models": {"local-qwen": model, "spare": model}}).to_string(),
    );
    let Err(ConfigError::Fragments(FragmentError::Conflicts { conflicts })) =
        config::load(&directory, crate::current_uid()).await
    else {
        panic!("duplicate models must prevent startup");
    };
    assert_eq!(conflicts.len(), 2);
    for (conflict, (key, file)) in conflicts.iter().zip([
        ("models.local-qwen", "host.yaml"),
        ("models.spare", "extra.yaml"),
    ]) {
        assert_eq!(conflict.key, key);
        assert_eq!(conflict.files, [directory.join(file), third.clone()]);
    }
}

async fn check_timeouts(directory: &Path, expected_path: &Path, models: &[&str]) -> String {
    let report = crate::check(directory, None, None).await;
    let [problem @ crate::GatewaydError::Config(ConfigError::Invalid { path, problems })] =
        report.problems.as_slice()
    else {
        panic!("{report:?}");
    };
    let message = dekopon_core::error_chain(problem);
    assert_eq!(path, expected_path, "{message}");
    assert!(
        message.contains(&expected_path.display().to_string()),
        "{message}"
    );
    assert!(!message.contains("chat.yaml"), "{message}");
    assert_eq!(problems.len(), models.len());
    for &model in models {
        assert!(problems.iter().any(|problem| matches!(
            problem, ConfigProblem::InvalidModelTimeout { name } if name == model
        )));
        assert_eq!(
            message.matches(&format!("model {model:?}")).count(),
            1,
            "{message}"
        );
    }
    assert_eq!(
        message.matches("timeout greater than zero").count(),
        models.len(),
        "{message}"
    );
    message
}

#[tokio::test]
async fn check_names_the_model_fragment_regardless_of_file_order() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let host = directory.join("host.yaml");
    let mut settings: Value = serde_json::from_slice(&fs::read(&host).unwrap()).unwrap();
    let timeout = settings["models"]["local-qwen"]["timeoutMs"].take();
    settings["models"]["local-qwen"]["timeoutMs"] = json!(0);
    write_source(&host, settings.to_string());

    let message = check_timeouts(&directory, &host, &["local-qwen"]).await;
    fs::rename(directory.join("chat.yaml"), directory.join("z-chat.yaml")).unwrap();
    assert_eq!(
        check_timeouts(&directory, &host, &["local-qwen"]).await,
        message
    );

    settings["models"]["local-qwen"]["timeoutMs"] = timeout;
    settings["catalogPath"] = json!("../dekopon.yaml");
    write_source(host, settings.to_string());
    let config = config::load(&directory, crate::current_uid())
        .await
        .unwrap();
    assert_eq!(config.catalog_path, directory.join("../dekopon.yaml"));
}

#[tokio::test]
async fn check_reports_each_invalid_model_once_across_fragments() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let host = directory.join("host.yaml");
    let mut settings: Value = serde_json::from_slice(&fs::read(&host).unwrap()).unwrap();
    settings["models"]["local-qwen"]["timeoutMs"] = json!(0);
    write_source(host, settings.to_string());
    write_source(
        directory.join("spare.yaml"),
        json!({"models": {"spare": settings["models"]["local-qwen"]}}).to_string(),
    );

    check_timeouts(&directory, &directory, &["local-qwen", "spare"]).await;
}

#[tokio::test]
async fn check_distinguishes_model_and_transport_environment_errors() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let host = directory.join("host.yaml");
    let mut settings: Value = serde_json::from_slice(&fs::read(&host).unwrap()).unwrap();
    settings["models"]["local-qwen"]["apiKeyEnv"] = json!("invalid name");
    write_source(&host, settings.to_string());

    let check = async |expected: &Path, count| {
        let report = crate::check(&directory, None, None).await;
        let [crate::GatewaydError::Config(ConfigError::Invalid { path, problems })] =
            report.problems.as_slice()
        else {
            panic!("{report:?}");
        };
        assert_eq!(path, expected);
        assert_eq!(problems.len(), count);
        assert!(
            problems
                .iter()
                .all(|p| matches!(p, ConfigProblem::InvalidEnvironmentName))
        );
    };
    check(&host, 1).await;
    let chat = directory.join("chat.yaml");
    let mut settings: Value = serde_json::from_slice(&fs::read(&chat).unwrap()).unwrap();
    settings["transports"][0]["botTokenEnv"] = json!("invalid name");
    write_source(chat, settings.to_string());
    check(&directory, 2).await;
}

#[tokio::test]
async fn a_duplicate_model_key_names_the_file_and_model() {
    let root = temporary();
    let path = root.path().join("gateway.yaml");
    let mut doc = document(root.path());
    let models = doc.as_object_mut().unwrap().remove("models").unwrap();
    let model = &models["local-qwen"];
    write_source(
        &path,
        format!(
            "{}models:\n  local: {model}\n  'local': {model}\n",
            serde_yaml::to_string(&doc).unwrap()
        ),
    );
    for source in [&path, root.path()] {
        let error = config::load(source, crate::current_uid())
            .await
            .unwrap_err();
        let (ConfigError::Decode {
            path: Some(file),
            source: cause,
        }
        | ConfigError::DecodeFragment {
            path: file,
            source: cause,
        }) = &error
        else {
            panic!("expected duplicate key refusal, got {error:?}");
        };
        assert_eq!(file, &path);
        assert!(
            cause
                .to_string()
                .contains("duplicate entry with key \"local\""),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn model_decode_errors_identify_every_invalid_entry() {
    let root = temporary();
    let mut doc = document(root.path());
    doc["models"]["local-qwen"]["name"] = json!("local-qwen");
    doc["models"]["spare"] = doc["models"]["local-qwen"].clone();
    doc["models"]["incomplete"] = json!({"model": "qwen"});
    doc["models"]["spare"]["mount"] = json!("false");
    let Err(ConfigError::Decode { source, .. }) = load(root.path(), &doc).await else {
        panic!("invalid model settings must not decode");
    };
    let message = source.to_string();
    for detail in [
        "model \"local-qwen\": remove the name field",
        "model \"spare\": remove the name field",
        "model \"spare\": mount must be true or false",
        "model \"incomplete\": missing field `kind`",
    ] {
        assert!(message.contains(detail), "{message}");
    }
}

#[tokio::test]
async fn model_lists_are_refused_with_a_working_map_example() {
    let root = temporary();
    let mut doc = document(root.path());
    let mut model = doc["models"]["local-qwen"].take();
    model["name"] = json!("local");
    let mut other = model.clone();
    other["name"] = json!("other");
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let fragment = directory.join("more.yaml");
    for list in [json!([model]), json!([model, other])] {
        doc["models"] = list;
        let Err(ConfigError::Decode { source, .. }) = load(root.path(), &doc).await else {
            panic!("a model list must not decode");
        };
        let message = source.to_string();
        let (_, example) = message.split_once("e.g. ").expect("migration example");
        let example = example.split(" at line ").next().unwrap();
        write_source(&fragment, json!({"models":doc["models"]}).to_string());
        let Err(ConfigError::DecodeFragment { path, source }) =
            config::load(&directory, crate::current_uid()).await
        else {
            panic!("a list mixed with a model map must not decode");
        };
        assert_eq!(path, fragment);
        assert!(source.to_string().contains(example));
        let replacement: Value = serde_yaml::from_str(example).unwrap();
        doc["models"] = replacement["models"].clone();
        let config = resolved(root.path(), &doc).await;
        assert_eq!(config.models[0].name(), "local");
    }
}

#[tokio::test]
async fn private_thread_models_are_refused_with_a_working_folder_example() {
    let root = temporary();
    let mut doc = document(root.path());
    doc["transports"][0] = json!({
        "name":"dev","kind":"slackSocketMode","appTokenEnv":"APP","botTokenEnv":"BOT"
    });
    doc["routes"] = json!({"/slack/dev":{"agent":"reviewer"}});
    assert!(
        resolved(root.path(), &doc).await.routes[0]
            .thread_models
            .is_empty()
    );
    let fragments = check_fixture(root.path(), "reviewer", &[]);
    let path = fragments.join("chat.yaml");
    doc["privateThreadModels"] = json!({"reviewer":["local-qwen"]});
    write_source(
        &path,
        json!({
            "transports": doc["transports"], "routes": doc["routes"],
            "privateThreadModels": doc["privateThreadModels"]
        })
        .to_string(),
    );
    let Err(ConfigError::Decode { source, .. }) = load(root.path(), &doc).await else {
        panic!("expected migration advice");
    };
    let message = source.to_string();
    assert!(message.contains("privateThreadModels"), "{message}");
    let (_, example) = message.split_once("e.g. ").expect("migration example");
    let Err(ConfigError::DecodeFragment { path, source }) =
        config::load(&fragments, crate::current_uid()).await
    else {
        panic!("expected migration advice in the fragment");
    };
    assert_eq!(path, fragments.join("chat.yaml"));
    assert_eq!(source.to_string(), message);
    let replacement: Value = serde_yaml::from_str(example).unwrap();
    doc.as_object_mut().unwrap().remove("privateThreadModels");
    doc["routes"] = replacement["routes"].clone();
    let config = resolved(root.path(), &doc).await;
    assert_eq!(config.routes[0].thread_models, ["local-qwen"]);
    doc["routes"]["/slack/dev"]["menu"] = json!(["local-qwen", "local-qwen", "local-qwen"]);
    doc["routes"]["/slack/dev/dm/other"] = json!({"agent":"writer","id":"uother"});
    write_source(
        &path,
        json!({"transports":doc["transports"],"routes":doc["routes"]}).to_string(),
    );
    let config = config::load(&fragments, crate::current_uid())
        .await
        .unwrap();
    let other = config
        .routes
        .iter()
        .find(|r| r.agent.as_str() == "writer")
        .unwrap();
    assert_eq!(other.thread_models, ["local-qwen"]);
}

#[tokio::test]
async fn folders_can_live_in_other_fragments_but_only_once() {
    let root = temporary();
    let fragments = root.path().join("gatewayd.d");
    fs::create_dir(&fragments).expect("create gatewayd.d");
    fs::set_permissions(&fragments, fs::Permissions::from_mode(0o700)).expect("private gatewayd.d");
    let whole = document(root.path());
    let write = |name: &str, keys: &[&str]| {
        let mut fragment = json!({"apiVersion": config::CONFIG_API_VERSION});
        for key in keys {
            fragment[*key] = whole[*key].clone();
        }
        let path = fragments.join(name);
        fs::write(
            &path,
            serde_json::to_vec(&fragment).expect("fragment serializes"),
        )
        .expect("write fragment");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("secure fragment");
    };
    write("host.yaml", &["catalogPath", "broker", "fauxlack"]);
    write("models.yaml", &["models"]);
    write("dev.yaml", &["transports", "routes"]);
    let resolved = config::load(&fragments, crate::current_uid())
        .await
        .expect("a transport and its routes in one fragment resolve");
    assert_eq!(resolved.routes.len(), 1);

    write("dev.yaml", &["transports"]);
    write("models.yaml", &["models", "routes"]);
    let resolved = config::load(&fragments, crate::current_uid())
        .await
        .unwrap();
    assert_eq!(resolved.routes.len(), 1);
    write("dev.yaml", &["transports", "routes"]);
    let error = config::load(&fragments, crate::current_uid())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("/fauxlack/dev/dm"), "{error}");
}

#[tokio::test]
async fn check_passes_a_directory_whose_transport_token_variable_is_unset() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);

    let report = crate::check(&directory, None, None).await;

    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert!(report.warnings.iter().any(|warning| matches!(
        warning,
        crate::CheckWarning::TransportCredential { transport, variable }
            if transport == "chat" && variable == "DEKOPON_GATEWAYD_CHECK_NEVER_SET"
    )));
}

#[tokio::test]
async fn run_refuses_with_exactly_the_problem_check_reports() {
    let root = temporary();
    let directory = check_fixture(root.path(), "nobody", &[]);

    let report = crate::check(&directory, None, None).await;
    let error = crate::run(
        &directory,
        futures_util::stream::pending(),
        Duration::ZERO,
        32,
    )
    .await
    .expect_err("a route naming an absent agent cannot serve");

    let [problem] = report.problems.as_slice() else {
        panic!("one problem: {:?}", report.problems);
    };
    assert!(matches!(error, crate::GatewaydError::Route(_)), "{error:?}");
    assert_eq!(
        dekopon_core::error_chain(&error),
        dekopon_core::error_chain(problem)
    );
    assert!(report.warnings.iter().any(|warning| matches!(
        warning,
        crate::CheckWarning::Skipped {
            stage: crate::Stage::Credentials
        }
    )));
}

#[tokio::test]
async fn check_and_startup_name_the_session_directory_that_is_a_file() {
    let root = temporary();
    let file = root.path().join("state.sqlite");
    write_source(&file, "");
    let dir = root.path().join("data");
    create_source_dir(&dir);
    for (memory, assets, failed, valid) in [
        (&file, &dir, "sessions.memory.path", "sessions.assets.path"),
        (&dir, &file, "sessions.assets.path", "sessions.memory.path"),
    ] {
        let directory = check_fixture(
            root.path(),
            "reviewer",
            &[(
                "sessions.yaml",
                json!({
                    "apiVersion": config::CONFIG_API_VERSION,
                    "sessions": {"memory": {"path": memory}, "assets": {"path": assets}}
                }),
            )],
        );
        let report = crate::check(&directory, None, None).await;
        let [problem] = report.problems.as_slice() else {
            panic!("one problem: {:?}", report.problems);
        };
        let chain = dekopon_core::error_chain(problem);
        let error = crate::run(
            &directory,
            futures_util::stream::pending(),
            Duration::ZERO,
            32,
        )
        .await
        .expect_err("a file cannot serve as a session directory");
        assert_eq!(dekopon_core::error_chain(&error), chain);
        assert!(chain.contains(failed), "{chain}");
        assert!(chain.contains("NotADirectory"), "{chain}");
        assert!(!chain.contains(valid), "{chain}");
    }
}

#[tokio::test]
async fn unused_indicators_warn_in_merged_fragments() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let path = directory.join("chat.yaml");
    let mut chat: Value =
        serde_json::from_slice(&fs::read(&path).expect("chat fragment")).expect("json fragment");
    chat["routes"]["/discord/chat/dm"]["indicators"] = json!({"progress":"card"});
    chat["transports"][0]["botTokenEnv"] = json!("PATH");
    fs::write(
        &path,
        serde_json::to_vec(&chat).expect("serialize fragment"),
    )
    .expect("write fragment");
    let report = crate::check(&directory, None, None).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(report.warnings.iter().any(|w| matches!(
        w,
        crate::CheckWarning::Route(crate::FolderWarning::Unused {
            folder: _,
            key: "indicators.progress",
            ..
        })
    )));
    let (boot, _) = crate::boot_candidate(&directory).await.unwrap();
    assert_eq!(boot.config.warnings.len(), 1);
}

#[tokio::test]
async fn unknown_indicator_value_produces_only_a_file_parse_diagnostic() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let path = directory.join("chat.yaml");
    let mut chat: Value =
        serde_json::from_slice(&fs::read(&path).expect("chat fragment")).expect("json fragment");
    chat["routes"]["/discord/chat/dm"]["indicators"] = json!({"reaction": {"seen": "maybe"}});
    fs::write(
        &path,
        serde_json::to_vec(&chat).expect("serialize fragment"),
    )
    .expect("write fragment");
    let report = crate::check(&directory, None, None).await;
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        crate::GatewaydError::Config(ConfigError::Decode { .. })
    )));
    assert!(!report.problems.iter().any(|problem| matches!(
        problem,
        crate::GatewaydError::Config(ConfigError::Invalid { .. })
    )));
    let boot = crate::run(
        &directory,
        futures_util::stream::pending(),
        Duration::ZERO,
        32,
    )
    .await
    .expect_err("parse failure refuses boot");
    assert!(matches!(
        boot,
        crate::GatewaydError::Config(ConfigError::Decode { .. })
    ));
}

#[tokio::test]
async fn deployed_liveness_fragment_refuses_in_check_and_boot() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let path = directory.join("chat.yaml");
    let mut chat: Value =
        serde_json::from_slice(&fs::read(&path).expect("chat fragment")).expect("json fragment");
    chat["transports"][0]["liveness"] = json!({"mode": "native", "classicFallback": "reaction"});
    fs::write(
        &path,
        serde_json::to_vec(&chat).expect("serialize fragment"),
    )
    .expect("write fragment");
    let report = crate::check(&directory, None, None).await;
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        crate::GatewaydError::Config(ConfigError::Decode { .. })
    )));
    let boot = crate::run(
        &directory,
        futures_util::stream::pending(),
        Duration::ZERO,
        32,
    )
    .await
    .expect_err("legacy key refuses boot");
    assert!(matches!(
        boot,
        crate::GatewaydError::Config(ConfigError::Decode { .. })
    ));
}

#[tokio::test]
async fn check_groups_route_decode_errors_by_file_in_path_order() {
    use crate::GatewaydError::Config;
    use dekopon_core::fragments::FragmentError;

    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let a = directory.join("a.yaml");
    let b = directory.join("b.yaml");
    write_source(&b, "routes: {/fauxlack/beta: {agnt: helper}}");
    write_source(&a, "routes: {/fauxlack/alpha: {agnt: helper}}");

    let assert_decode = |problem: &crate::GatewaydError, file: &Path, details: &[&str]| {
        let Config(ConfigError::Decode {
            path: Some(path),
            source,
        }) = problem
        else {
            panic!("{problem:?}");
        };
        assert_eq!(path, file);
        let cause = source.to_string();
        assert_eq!(
            cause.matches("unknown field").count(),
            details.len(),
            "{cause}"
        );
        for detail in details {
            assert_eq!(cause.matches(detail).count(), 1, "{cause}");
        }
    };
    let alpha = "/fauxlack/alpha: unknown field `agnt`";
    let beta = "/fauxlack/beta: unknown field `agnt`";
    let gamma = "/fauxlack/gamma: unknown field `agnt`";
    let report = crate::check(&directory, None, None).await;
    let [first, second] = report.problems.as_slice() else {
        panic!("{report:?}");
    };
    assert_decode(first, &a, &[alpha]);
    assert_decode(second, &b, &[beta]);

    write_source(&a, "routes: {/fauxlack/alpha: {agent: helper}}");
    let report = crate::check(&directory, None, None).await;
    let [only] = report.problems.as_slice() else {
        panic!("{report:?}");
    };
    assert_decode(only, &b, &[beta]);

    let bad_routes = "routes: {/fauxlack/beta: {agnt: helper}, /fauxlack/gamma: {agnt: helper}}";
    let bad_root = "routes: {/fauxlack/beta: {agent: helper}, /fauxlack/gamma: {agent: helper}}\nbadTopLevel: true";
    for (contents, path, details) in [
        (bad_routes, &b, &[beta, gamma][..]),
        (bad_root, &directory, &["unknown field `badTopLevel`"][..]),
    ] {
        write_source(&b, contents);
        let report = crate::check(&directory, None, None).await;
        let [only] = report.problems.as_slice() else {
            panic!("{report:?}");
        };
        assert_decode(only, path, details);

        write_source(&b, format!("{contents}\ncatalogPath: elsewhere.yaml"));
        let report = crate::check(&directory, None, None).await;
        let [
            Config(ConfigError::Fragments(FragmentError::Conflicts { conflicts })),
            decode,
        ] = report.problems.as_slice()
        else {
            panic!("{report:?}");
        };
        assert_eq!(conflicts[0].key, "catalogPath");
        assert_decode(decode, path, details);
    }
}

#[tokio::test]
async fn check_reports_an_unknown_route_agent_beside_a_fragment_collision() {
    let root = temporary();
    let directory = check_fixture(
        root.path(),
        "nobody",
        &[(
            "twice.yaml",
            json!({"apiVersion": config::CONFIG_API_VERSION, "catalogPath": "/elsewhere.yaml"}),
        )],
    );

    let report = crate::check(&directory, None, None).await;

    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        crate::GatewaydError::Config(ConfigError::Fragments(
            dekopon_core::fragments::FragmentError::Conflicts { conflicts }
        )) if conflicts.iter().any(|conflict| conflict.key == "catalogPath")
    )));
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        crate::GatewaydError::Route(RouteError { problems })
            if problems.iter().any(|problem| matches!(
                problem,
                RouteProblem::UnknownAgent { .. }
            ))
    )));
}

#[tokio::test]
async fn malformed_single_file_names_the_file_without_model_or_route_diagnostics() {
    let root = temporary();
    let path = root.path().join("gateway.yaml");
    write_source(&path, "models: [\n");
    let report = crate::check(&path, None, Some(&crate::ProbeScope::Every)).await;
    assert!(
        matches!(report.problems.as_slice(), [crate::GatewaydError::Config(
        ConfigError::Decode { path: Some(failed), .. }
    )] if failed == &path)
    );
    assert!(report.warnings.iter().any(|warning| matches!(
        warning,
        crate::CheckWarning::Skipped {
            stage: crate::Stage::Routes
        }
    )));
}

#[tokio::test]
async fn a_fragment_conflict_and_resolve_refusal_are_both_reported() {
    let root = temporary();
    let directory = check_fixture(
        root.path(),
        "reviewer",
        &[(
            "collision.yaml",
            json!({"apiVersion": config::CONFIG_API_VERSION, "catalogPath": "/elsewhere.yaml", "models": {"": {"kind": "openaiCompatible", "endpoint": "http://127.0.0.1:11434/v1", "model": "qwen3", "timeoutMs": 120_000}}}),
        )],
    );
    let report = crate::check(&directory, None, None).await;
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        crate::GatewaydError::Config(ConfigError::Fragments(
            dekopon_core::fragments::FragmentError::Conflicts { .. }
        ))
    )));
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        crate::GatewaydError::Config(ConfigError::Invalid { problems, .. })
            if problems.iter().any(|problem| matches!(problem, ConfigProblem::UnnamedModel))
    )));
}

#[tokio::test]
async fn malformed_fragment_reports_only_its_file_without_inventing_model_or_route_ids() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let path = directory.join("broken.yaml");
    write_source(&path, "models: [\n");
    let report = crate::check(&directory, None, Some(&crate::ProbeScope::Every)).await;
    assert!(
        matches!(report.problems.as_slice(), [crate::GatewaydError::Config(
        ConfigError::DecodeFragment { path: failed, .. }
    )] if failed == &path)
    );
    assert!(report.warnings.iter().any(|warning| matches!(
        warning,
        crate::CheckWarning::Skipped {
            stage: crate::Stage::Routes
        }
    )));
    let bad = settings_sources(&directory).unwrap();
    assert_eq!(bad, settings_sources(&directory).unwrap());
    fs::write(
        &path,
        format!("apiVersion: {}\n", config::CONFIG_API_VERSION),
    )
    .unwrap();
    assert_ne!(bad, settings_sources(&directory).unwrap());
    let repaired = crate::check(&directory, None, None).await;
    assert!(repaired.problems.is_empty(), "{repaired:?}");
}

#[tokio::test]
async fn check_takes_a_declared_fauxlack_world_and_reports_every_fault_in_one() {
    let directory = catalog_root();
    let mut config = document(directory.path());
    let socket = directory.path().join("fauxlack.sock");
    config["fauxlack"] = json!({"socketPath": socket, "servers": [{
        "id": "acme",
        "users": [{"id": "ualice", "name": "alice"}, {"id": "udekopon", "name": "dekopon", "bot": true}],
        "directMessages": [{"id": "dalice", "members": ["ualice", "udekopon"]}]
    }]});
    let path = write_config(directory.path(), &config);
    let report = crate::check(&path, None, None).await;
    assert!(report.problems.is_empty(), "{report:?}");

    config["fauxlack"]["servers"][0]["directMessages"][0]["members"] = json!(["ualice", "unobody"]);
    config["transports"][0]["bot"] = json!("ualice");
    let path = write_config(directory.path(), &config);
    let error = crate::check(&path, None, None).await.problems.remove(0);
    let crate::GatewaydError::Config(ConfigError::Invalid { problems, .. }) = error else {
        panic!("aggregate config refusal: {error:?}");
    };
    assert!(problems.iter().any(|p| matches!(
        p,
        ConfigProblem::FauxlackWorld(crate::fauxlack::ManifestProblem::UnknownMember { .. })
    )));
    assert!(
        problems
            .iter()
            .any(|p| matches!(p, ConfigProblem::FauxlackNotBot { .. }))
    );
}

#[tokio::test]
async fn fauxlack_config_parses_but_check_refuses_it_without_a_service_in_every_build() {
    let directory = temporary();
    let mut config = document(directory.path());
    config["transports"] = json!([
        {"name": "chat", "kind": "fauxlack", "server": "acme", "bot": "udekopon"},
        {"name": "chat", "kind": "fauxlack", "server": "acme", "bot": "udekopon"}
    ]);
    config.as_object_mut().expect("settings").remove("fauxlack");
    let path = write_config(directory.path(), &config);
    let report = crate::check(&path, None, None).await;
    let problems = report
        .problems
        .iter()
        .find_map(|error| {
            if let crate::GatewaydError::Config(ConfigError::Invalid { problems, .. }) = error {
                Some(problems)
            } else {
                None
            }
        })
        .expect("aggregate config refusal");
    assert!(
        problems
            .iter()
            .any(|p| matches!(p, ConfigProblem::FauxlackService { .. }))
    );
    assert!(
        problems
            .iter()
            .any(|p| matches!(p, ConfigProblem::DuplicateTransport { .. }))
    );
    let reply: ReplyTarget = serde_json::from_value(
        json!({"kind": "fauxlack", "server": "acme", "container": "cteam", "thread": "m1", "asked": "m1"}),
    )
    .unwrap();
    assert_eq!(serde_json::to_value(reply).unwrap()["kind"], "fauxlack");
    let asset: crate::asset::AssetSourceRef =
        serde_json::from_value(json!({"kind": "fauxlack", "server": "acme", "file": "f1"}))
            .unwrap();
    assert_eq!(serde_json::to_value(asset).unwrap()["kind"], "fauxlack");
}

#[tokio::test]
async fn the_retired_socket_transport_is_an_unknown_kind() {
    let root = temporary();
    let mut config = document(root.path());
    config["transports"][0] = json!({"kind":"local","name":"dev","socketPath":"dev.sock"});
    let report = crate::check(&write_config(root.path(), &config), None, None).await;
    assert!(matches!(
        report.problems.as_slice(),
        [crate::GatewaydError::Config(ConfigError::Decode { .. })]
    ));
}

#[tokio::test]
async fn a_list_of_any_length_shows_the_replacement_in_files_and_fragments() {
    let root = temporary();
    let path = root.path().join("gateway.yaml");
    let mut doc = document(root.path());
    doc["transports"][0] = json!({
        "name":"dev", "kind":"slackSocketMode", "appTokenEnv":"APP", "botTokenEnv":"BOT",
        "indicators":{"reaction":{"working":"auto","seen":"off"}}
    });
    doc.as_object_mut().unwrap().remove("routes");
    let prefix = serde_yaml::to_string(&doc).unwrap();
    for count in 0..=2 {
        let routes = Value::Array(vec![json!({"transport":"dev","agent":"reviewer"}); count]);
        write_source(&path, format!("{prefix}routes: {routes}\n"));
        let Err(ConfigError::Decode { source, .. }) =
            config::load(&path, crate::current_uid()).await
        else {
            panic!("list accepted")
        };
        let message = source.to_string();
        let (_, example) = message.split_once("e.g. ").expect(&message);
        let example = example.split(" at line ").next().unwrap();
        let Err(ConfigError::DecodeFragment { source, .. }) =
            config::load(root.path(), crate::current_uid()).await
        else {
            panic!("fragment accepted")
        };
        assert!(source.to_string().contains(example));
        let replacement: Value = serde_yaml::from_str(example).unwrap();
        assert_eq!(replacement["routes"]["/slack/acme/dm"]["agent"], "helper");
    }

    write_source(
        &path,
        format!("{prefix}routes: {{/slack/dev/dm: {{agent: reviewer}}}}\n"),
    );
    for input in [&path, root.path()] {
        let Err(ConfigError::Decode { source, .. }) =
            config::load(input, crate::current_uid()).await
        else {
            panic!("transport indicators must still be refused")
        };
        assert!(
            source.to_string().contains("unknown field `indicators`"),
            "{source}"
        );
    }
}

#[tokio::test]
async fn folder_refusals_name_each_bad_path_and_both_claimants() {
    let root = temporary();
    let mut doc = document(root.path());
    doc["routes"] = json!({
        "relative":{}, "/unknown":{}, "/fauxlack/gone":{}, "/fauxlack/dev/room":{},
        "/fauxlack/dev/dm/missing":{}, "/fauxlack/dev/dm/bad":{"id":"U1"},
        "/fauxlack/dev/dm/first":{"id":"u2"}, "/fauxlack/dev/dm/second":{"id":"u2"},
        "/telegram/dev/group":{}, "/fauxlack/dev/dm/too/deep":{}
    });
    let error = load(root.path(), &doc).await.unwrap_err();
    let ConfigError::Invalid { problems, .. } = &error else {
        panic!("{error}")
    };
    assert_eq!(problems.len(), 9, "{error}");
    for folder in doc["routes"].as_object().unwrap().keys() {
        assert!(error.to_string().contains(folder), "{error}");
    }
    let path = write_config(root.path(), &document(root.path()));
    let mut text = serde_yaml::to_string(&document(root.path())).unwrap();
    text = text.replace(
        "  /fauxlack/dev/dm:",
        "  /fauxlack/dev/dm: {}\n  /fauxlack/dev/dm:",
    );
    write_source(&path, text);
    let Err(ConfigError::Decode { source, .. }) = config::load(&path, crate::current_uid()).await
    else {
        panic!("duplicate accepted")
    };
    assert!(source.to_string().contains("/fauxlack/dev/dm"), "{source}");
}
