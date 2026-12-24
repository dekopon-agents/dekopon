use super::*;

#[tokio::test(start_paused = true)]
async fn attachment_summaries_with_a_queue_below_two_refuse_at_load() {
    use crate::config::memory::PolicyProblem;
    let directory = temporary();
    let mut input = document(directory.path());
    input["models"][0]["modalities"] = json!(["image"]);
    input["routes"][0]["model"] = json!("local-qwen");
    input["routes"][0]["memory"] = json!({"mode":"persistent"});
    for attachments in [
        json!({"images":"summarize"}),
        json!({"documents":"summarize"}),
    ] {
        input["sessions"] = json!({"assets":{"path":"assets"},
            "memory":{"path":"journal","summaries":{"queue":1},"agents":{"reviewer":{"summaries":{"attachments":attachments}}}}});
        let error = load(directory.path(), &input)
            .await
            .expect_err("attachment queue has no share");
        assert!(reports(&error, |problem| matches!(
            problem,
            ConfigProblem::MemoryPolicy {
                problem: PolicyProblem::AttachmentSummariesNeedQueue { queue: 1 },
                ..
            }
        )));
        input["sessions"]["memory"]["summaries"]["queue"] = json!(2);
        load(directory.path(), &input)
            .await
            .expect("attachment queue has a share");
    }
}

#[tokio::test(start_paused = true)]
async fn an_image_summary_route_without_an_image_model_refuses_at_load() {
    use crate::config::memory::{AttachmentSummaries, PolicyProblem, Toggle};
    let directory = temporary();
    let mut input = document(directory.path());
    input["sessions"] = json!({"assets":{"path":"assets"},
        "memory":{"path":"journal","summaries":{"queue":1}}});
    input["routes"][0]["model"] = json!("local-qwen");
    input["routes"][0]["memory"] = json!({"mode":"persistent",
        "summaries":{"attachments":{"images":"summarize"}}});
    let error = load(directory.path(), &input)
        .await
        .expect_err("both attachment conflicts");
    assert!(reports(&error, |problem| matches!(problem,
        ConfigProblem::MemoryPolicy { problem: PolicyProblem::ImageSummariesNeedImageModel { model }, .. } if model == "local-qwen")));
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::MemoryPolicy {
            problem: PolicyProblem::AttachmentSummariesNeedQueue { queue: 1 },
            ..
        }
    )));
    input["sessions"]["memory"]["summaries"]["queue"] = json!(2);
    input["routes"][0].as_object_mut().unwrap().remove("model");
    let config = load(directory.path(), &input).await.unwrap();
    let error = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap_err();
    assert!(error.problems.iter().any(|problem| matches!(problem,
        crate::routes::RouteProblem::MemoryPolicy { problem: PolicyProblem::ImageSummariesNeedImageModel { model }, .. } if model == "local-qwen")));
    input["models"].as_array_mut().unwrap().push(json!({
        "name":"summary","kind":"openaiCompatible","endpoint":"http://127.0.0.1:9",
        "model":"summary","timeoutMs":1000,"modalities":["image"]}));
    input["routes"][0]["memory"]["summaries"]["model"] = json!("summary");
    let config = load(directory.path(), &input)
        .await
        .expect("only the summaries model needs images");
    RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    input["models"][0]["modalities"] = json!(["image"]);
    input["models"][1]["modalities"] = json!([]);
    let error = load(directory.path(), &input)
        .await
        .expect_err("reply modality cannot substitute");
    assert!(reports(&error, |problem| matches!(problem,
        ConfigProblem::MemoryPolicy { problem: PolicyProblem::ImageSummariesNeedImageModel { model }, .. } if model == "summary")));
    input["routes"][0]["memory"]["summaries"] = json!({});
    let config = load(directory.path(), &input).await.unwrap();
    assert_eq!(
        config.routes[0]
            .memory_knobs
            .as_ref()
            .unwrap()
            .summaries
            .as_ref()
            .unwrap()
            .attachments,
        AttachmentSummaries {
            images: Toggle::Off,
            documents: Toggle::Off
        }
    );
}

#[tokio::test]
async fn summaries_refuse_unknown_models_and_parts_past_a_rung() {
    let directory = temporary();
    let mut input = document(directory.path());
    input["sessions"] = json!({"memory": {"path": "journal"}, "assets": {"path": "assets"}});
    input["routes"][0]["memory"] =
        json!({"mode": "persistent", "summaries": {"model": "missing", "parts": [100, 200]}});
    let error = load(directory.path(), &input)
        .await
        .expect_err("unknown model");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::MemoryPolicy {
            problem: crate::config::memory::PolicyProblem::UnknownModel,
            ..
        }
    )));
    input["models"]
        .as_array_mut()
        .expect("models fixture")
        .push(json!({
            "name": "direct-claude", "kind": "anthropic", "model": "claude-sonnet-4-5",
            "apiKeyEnv": "ANTHROPIC_API_KEY"
        }));
    input["routes"][0]["memory"]["summaries"]["model"] = json!("direct-claude");
    assert!(
        load(directory.path(), &input).await.is_ok(),
        "known direct model resolves"
    );
    for parts in [
        json!([]),
        Value::Array((1..=256).map(|_| json!(10)).collect()),
    ] {
        input["routes"][0]["memory"]["summaries"]["parts"] = parts;
        let error = load(directory.path(), &input)
            .await
            .expect_err("parts outside 1..=255");
        assert!(reports(&error, |problem| matches!(
            problem,
            ConfigProblem::MemoryPolicy {
                problem: crate::config::memory::PolicyProblem::Parts,
                ..
            }
        )));
    }
}

#[tokio::test]
async fn a_summary_queue_past_the_channel_limit_refuses_at_config_load() {
    let directory = temporary();
    let mut input = document(directory.path());
    let limit = tokio::sync::Semaphore::MAX_PERMITS;
    input["sessions"] = json!({"memory": {"summaries": {"queue": limit}}});
    load(directory.path(), &input)
        .await
        .expect("the channel's own limit is accepted");
    input["sessions"] = json!({"memory": {"summaries": {"queue": limit + 1}}});
    let error = load(directory.path(), &input)
        .await
        .expect_err("past the channel limit");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::MemoryPolicy {
            problem: crate::config::memory::PolicyProblem::Bound("summaries.queue"),
            ..
        }
    )));
}

#[tokio::test]
async fn deleted_and_invalid_memory_keys_refuse_at_config_load() {
    let directory = temporary();
    let mut input = document(directory.path());
    input["sessions"] = json!({"memory": {"agents": {"nobody": {}}}});
    let error = load(directory.path(), &input)
        .await
        .expect_err("unknown agent");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::MemoryPolicy { .. }
    )));
    input["sessions"] = json!({"memory": {"retention": {"maxAgeMs": 0}}});
    assert!(matches!(
        load(directory.path(), &input).await,
        Err(ConfigError::Decode { .. })
    ));
    for sessions in [
        json!({"memory": {"arena": {"maxTransientBytes": 1024}}}),
        json!({"memory": {"agents": {"reviewer": {"routine": "original"}}}}),
        json!({"memory": {"agents": {"reviewer": {"policy": {}}}}}),
    ] {
        input["sessions"] = sessions;
        assert!(matches!(
            load(directory.path(), &input).await,
            Err(ConfigError::Decode { .. })
        ));
    }
    input["sessions"] = json!({"memory": {"path": "journal"}, "assets": {"path": "assets"}});
    input["routes"][0]["memory"] = json!({"mode": "persistent", "policy": {}});
    assert!(matches!(
        load(directory.path(), &input).await,
        Err(ConfigError::Decode { .. })
    ));
    input["routes"][0]["memory"] = json!({"mode": "persistent", "maxTurns": 4, "hotTurns": 5});
    let error = load(directory.path(), &input)
        .await
        .expect_err("hot window wider than the window");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::MemoryPolicy {
            problem: crate::config::memory::PolicyProblem::HotTurns {
                hot_turns: 5,
                max_turns: 4
            },
            ..
        }
    )));
    input["routes"][0]["memory"] = json!({"mode": "persistent", "selection": {"decider": {
        "capability": " ", "backend": "b", "model": "m", "requireProbabilities": true}}});
    let error = load(directory.path(), &input)
        .await
        .expect_err("empty decider capability");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::MemoryPolicy {
            problem: crate::config::memory::PolicyProblem::Decider("capability"),
            ..
        }
    )));
}

#[tokio::test]
async fn retired_asset_route_keys_refuse_even_explicit_empty_configuration() {
    let directory = temporary();
    for (key, value, replacement) in [
        (
            "providerAttachments",
            json!({"maxPerReply":2}),
            "asset.send",
        ),
        ("providerAttachments", Value::Null, "asset.send"),
        ("chatAssetInputs", json!([]), "automatically"),
        (
            "chatAssetInputs",
            json!(["cli-probe.upper"]),
            "automatically",
        ),
    ] {
        let mut document = document(directory.path());
        document["routes"][0][key] = value;
        let error = load(directory.path(), &document)
            .await
            .expect_err("retired key");
        let ConfigError::Decode { source, .. } = error else {
            panic!("decode refusal")
        };
        assert!(source.to_string().contains(key));
        assert!(source.to_string().contains(replacement));
    }
}

#[tokio::test]
async fn the_retired_wake_flag_points_operators_to_cedar() {
    let directory = temporary();
    let mut config = document(directory.path());
    config["routes"][0]["wakes"] = json!(false);
    let error = load(directory.path(), &config).await.unwrap_err();
    assert!(
        dekopon_core::error_chain(&error).contains("gateway-actions wake capabilities in Cedar")
    );
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn invalid_configurations_fail_closed_at_startup() {
    let directory = temporary();
    let mutate = |patch: &Value| {
        let mut document = document(directory.path());
        for (pointer, value) in patch.as_object().expect("patch object") {
            let (parent, key) = pointer.rsplit_once('/').expect("field pointer");
            document.pointer_mut(parent).expect("fixture parent")[key] = value.clone();
        }
        document
    };
    for patch in [
        json!({"/unexpected": true}),
        json!({"/transports/0/socketpath": "/tmp/typo.sock"}),
        json!({"/transports/0/kind": "carrierPigeon"}),
        json!({"/models/0/temperature": 0.7}),
        json!({"/routes/0/providerAttachments": {"maxPerReply": 1, "maxBytes": 8}}),
        json!({"/routes/0/providerAttachments": {"maxPerReply": 0}}),
        json!({"/routes/0/chatAssetInputs": ["Not A Capability"]}),
        json!({"/routes/0/conversation": {"kind": ["semaphore"]}}),
        // Serde's internally tagged unit variants silently accept and discard extra keys, so a
        // channel field beside directMessage would decode cleanly while being ignored.
        json!({"/routes/0/conversation": {"kind": ["directMessage"], "channel": "c0123abc"}}),
        json!({"/routes/0/conversation": {"kind": "channel"}}),
        json!({"/transports/0/liveness": {"conversations": {"channelish": {"stream": true}}}}),
        json!({"/routes/0/memory": {"mode": "amnesiac"}}),
        json!({"/routes/0/memory": {"mode": "oneShot", "maxTurns": 12}}),
        json!({"/routes/0/memory": {"mode": "oneShot", "scope": "privateConversation"}}),
        json!({"/routes/0/memory": {"mode": "oneShot", "idleTimeoutMs": 900_000}}),
    ] {
        let error = load(directory.path(), &mutate(&patch))
            .await
            .expect_err("strict config");
        assert!(
            matches!(error, ConfigError::Decode { .. }),
            "{patch}: {error:?}"
        );
    }
    for patch in [
        json!({"/imageGenerator": {
            "model": "gpt-image-1", "apiKeyEnv": "OPENAI_IMAGE_API_KEY", "timeoutMs": 120_000
        }}),
        json!({"/routes/0/imageGenerator": true}),
    ] {
        let error = load(directory.path(), &mutate(&patch))
            .await
            .expect_err("retired key");
        assert!(matches!(error, ConfigError::Decode { source, .. }
            if source.to_string().contains("imageGenerator")));
    }

    let fixture = document(directory.path());
    type InvalidCase = (Value, fn(&ConfigProblem) -> bool);
    let cases: Vec<InvalidCase> = vec![
        (
            json!({"/transports": [fixture["transports"][0], fixture["transports"][0]]}),
            |problem| matches!(problem, ConfigProblem::DuplicateTransport { .. }),
        ),
        (
            json!({"/models": [fixture["models"][0], fixture["models"][0]]}),
            |problem| matches!(problem, ConfigProblem::DuplicateModel { .. }),
        ),
        (json!({"/routes/0/transport": "nowhere"}), |problem| {
            matches!(problem, ConfigProblem::UnknownRouteTransport { .. })
        }),
        (json!({"/routes/0/model": "gpt-nonexistent"}), |problem| {
            matches!(problem, ConfigProblem::UnknownRouteModel { .. })
        }),
        (json!({"/routes/0/limits": {"maxSteps": 0}}), |problem| {
            matches!(problem, ConfigProblem::InvalidRouteLimits { .. })
        }),
        (json!({"/sessions": {"maxConcurrent": 0}}), |problem| {
            matches!(problem, ConfigProblem::InvalidSessionLimits)
        }),
        (
            json!({"/sessions": {"maxConcurrent": tokio::sync::Semaphore::MAX_PERMITS + 1}}),
            |problem| matches!(problem, ConfigProblem::MaxConcurrentTooLarge),
        ),
        (
            json!({"/routes/0/conversation": {"kind": ["channel"]},
            "/routes/0/subjects": ["drn:tel:number::16034700182"]}),
            |problem| matches!(problem, ConfigProblem::SubjectsOnNonDmRoute { .. }),
        ),
        (
            json!({"/routes/0/conversation": {"kind": ["directMessage"]},
            "/routes/0/subjects": ["drn:github:user-id::583231"]}),
            |problem| matches!(problem, ConfigProblem::IdFormRouteSubject { .. }),
        ),
        (
            json!({"/routes/0/memory": {"mode": "persistent", "forgetAfterMs": 60_000}}),
            |problem| matches!(problem, ConfigProblem::ForgetAfterWithoutStorage { .. }),
        ),
        (
            json!({"/routes/0/memory": {"mode": "persistent", "forgetting": "on"}}),
            |problem| matches!(problem, ConfigProblem::ForgettingWithoutStorage { .. }),
        ),
        (
            json!({"/sessions": {"memory": {"path": "journal"}, "assets": {"path": "assets"}},
            "/routes/0/memory": {"mode": "persistent", "forgetAfterMs": 0}}),
            |problem| matches!(problem, ConfigProblem::InvalidMemoryBounds { .. }),
        ),
        (
            json!({"/sessions": {"wakes": {"maxSubscriptionsPerAgent": 0, "subscriptionExpiryMs": 0}}}),
            |problem| matches!(problem, ConfigProblem::InvalidWakeBounds),
        ),
        (
            json!({"/routes/0/memory": {"mode": "persistent", "idleTimeoutMs": 0}}),
            |problem| matches!(problem, ConfigProblem::InvalidMemoryBounds { .. }),
        ),
        (
            json!({"/routes/0/memory": {"mode": "persistent", "maxTurns": 0}}),
            |problem| matches!(problem, ConfigProblem::InvalidMemoryBounds { .. }),
        ),
        (
            json!({"/routes/0/memory": {"mode": "persistent", "maxBytes": 0}}),
            |problem| matches!(problem, ConfigProblem::InvalidMemoryBounds { .. }),
        ),
        (json!({"/sessions": {"maxConversations": 0}}), |problem| {
            matches!(problem, ConfigProblem::InvalidMaxConversations)
        }),
        (json!({"/transports": []}), |problem| {
            matches!(problem, ConfigProblem::NoTransports)
        }),
        // A secret placed where a variable name belongs is read as an unset variable name,
        // hiding a plaintext credential inside the config file.
        (
            json!({"/transports": [{"name": "dev", "kind": "telegramLongPoll",
            "botTokenEnv": "12345:AAH-actual-secret-value"}]}),
            |problem| matches!(problem, ConfigProblem::InvalidEnvironmentName),
        ),
        (
            json!({"/models/0/apiKeyEnv": "sk-live-not-a-variable"}),
            |problem| matches!(problem, ConfigProblem::InvalidEnvironmentName),
        ),
        (
            json!({"/routes/0/indicators": {"mode": "native", "statusText": true}}),
            |problem| {
                matches!(
                    problem,
                    ConfigProblem::UnsupportedRouteIndicator {
                        route: 0,
                        surface: "statusText",
                        ..
                    }
                )
            },
        ),
        (
            json!({"/routes/0/indicators": {"mode": "native", "progress": "off", "cancelButton": true}}),
            |problem| {
                matches!(
                    problem,
                    ConfigProblem::UnsupportedRouteIndicator {
                        route: 0,
                        surface: "cancelButton",
                        ..
                    }
                )
            },
        ),
        (
            json!({"/transports": [{"name": "dev", "kind": "slackSocketMode",
            "appTokenEnv": "DEKOPON_GATEWAYD_SLACK_APP_TOKEN", "botTokenEnv": "DEKOPON_GATEWAYD_SLACK_BOT_TOKEN",
            "endpoint": "https://slack.evil.test"}]}),
            |problem| matches!(problem, ConfigProblem::UnsupportedEndpoint { .. }),
        ),
        (
            json!({"/transports": [{"name": "dev", "kind": "discordGateway",
            "botTokenEnv": "DEKOPON_GATEWAYD_DISCORD_BOT_TOKEN", "endpoint": "https://discord.evil.test"}]}),
            |problem| matches!(problem, ConfigProblem::UnsupportedEndpoint { .. }),
        ),
        // URL userinfo can make an authority read as loopback while the socket actually
        // connects elsewhere.
        (
            json!({"/transports": [{"name": "dev", "kind": "slackSocketMode",
            "appTokenEnv": "DEKOPON_GATEWAYD_SLACK_APP_TOKEN", "botTokenEnv": "DEKOPON_GATEWAYD_SLACK_BOT_TOKEN",
            "endpoint": "http://127.0.0.1@slack.evil.test"}]}),
            |problem| matches!(problem, ConfigProblem::UnsupportedEndpoint { .. }),
        ),
    ];
    for (patch, expected) in cases {
        let error = load(directory.path(), &mutate(&patch))
            .await
            .expect_err("invalid config");
        assert!(reports(&error, expected), "{patch}: {error:?}");
    }
    let invalid = mutate(&json!({"/routes/0/conversation": {"kind": [], "ids": []}}));
    let error = load(directory.path(), &invalid)
        .await
        .expect_err("empty match lists");
    let ConfigError::Invalid { problems, .. } = error else {
        panic!("semantic refusal: {error:?}");
    };
    assert!(problems.len() >= 2);
    assert!(
        problems
            .iter()
            .all(|problem| matches!(problem, ConfigProblem::InvalidRouteConversation { .. }))
    );
}

#[tokio::test]
async fn job_bounds_that_end_every_job_or_cannot_be_represented_fail_boot_together() {
    let directory = temporary();
    let mut document = document(directory.path());
    let mut second = document["routes"][0].clone();
    second["conversation"] = json!({"kind": ["channel"]});
    document["routes"][0]["limits"] = json!({"backgroundJobMaxRuntimeMs": 0});
    second["limits"] = json!({"backgroundJobMaxRuntimeMs": u64::MAX});
    document["routes"]
        .as_array_mut()
        .expect("routes")
        .push(second);
    document["sessions"] = json!({"maxJobs": 0});

    let error = load(directory.path(), &document)
        .await
        .expect_err("three job mistakes");
    let ConfigError::Invalid { problems, .. } = &error else {
        panic!("an aggregated refusal: {error:?}");
    };
    assert_eq!(problems.len(), 3, "{problems:?}");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::InvalidMaxJobs
    )));
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::InvalidJobTimeout { .. }
    )));
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::UnrepresentableJobTimeout { job_timeout_ms, .. } if *job_timeout_ms == u64::MAX
    )));
    assert!(
        error
            .to_string()
            .contains("limits.backgroundJobMaxRuntimeMs to 18446744073709551615")
    );

    let mut document = self::document(directory.path());
    document["routes"][0]["limits"] = json!({"backgroundJobMaxRuntimeMs": 21_600_000});
    let config = load(directory.path(), &document)
        .await
        .expect("a six-hour job deadline loads");
    assert_eq!(
        config.routes[0].limits.background_job_max_runtime_ms,
        Some(21_600_000)
    );
    assert_eq!(config.sessions.max_jobs, crate::config::DEFAULT_MAX_JOBS);
}

#[tokio::test]
async fn every_configuration_problem_is_reported_before_the_file_is_refused() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["models"][0]["timeoutMs"] = json!(0);
    document["routes"][0]["limits"] = json!({"maxSteps": 0});
    document["sessions"] = json!({"maxConcurrent": 0});

    let error = load(directory.path(), &document)
        .await
        .expect_err("three mistakes are three problems");
    let ConfigError::Invalid { problems, .. } = &error else {
        panic!("an aggregated refusal, not a first-error return: {error:?}");
    };
    assert_eq!(problems.len(), 3, "{problems:?}");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::InvalidModelTimeout { .. }
    )));
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::InvalidRouteLimits { .. }
    )));
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::InvalidSessionLimits
    )));

    let rendered = error.to_string();
    assert!(
        rendered.contains("3 validation problems found"),
        "{rendered}"
    );
    assert!(
        rendered.contains("must have a timeout greater than zero"),
        "{rendered}"
    );
    assert!(rendered.contains("at least one step"), "{rendered}");
    assert!(rendered.contains("session bounds"), "{rendered}");
}

#[tokio::test]
async fn a_loopback_endpoint_override_is_accepted_for_tests() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["transports"][0] = json!({
        "name": "dev",
        "kind": "slackSocketMode",
        "appTokenEnv": "DEKOPON_GATEWAYD_SLACK_APP_TOKEN",
        "botTokenEnv": "DEKOPON_GATEWAYD_SLACK_BOT_TOKEN",
        "endpoint": "http://127.0.0.1:8080"
    });

    load(directory.path(), &document)
        .await
        .expect("a literal loopback override is what a mock endpoint needs");
}

#[tokio::test]
async fn an_oversized_configuration_is_refused_before_it_is_parsed() {
    let directory = temporary();
    let path = directory.path().join("dekopon-gatewayd.json");
    let mut document = document(directory.path());
    document["routes"][0]["agent"] = json!("reviewer");
    let padding = "p".repeat(crate::HARD_MAX_CONFIG_BYTES + 16);
    document["models"][0]["model"] = json!(padding);
    fs::write(
        &path,
        serde_json::to_vec(&document).expect("config serializes"),
    )
    .expect("write oversized fixture");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("secure fixture");

    let error = config::load(&path, crate::current_uid())
        .await
        .expect_err("an oversized configuration must be refused");
    assert!(
        matches!(error, config::ConfigError::TooLarge { .. }),
        "{error}"
    );
}

#[tokio::test]
async fn a_group_writable_configuration_is_refused() {
    // A group-writable config file lets another user redirect which agents chat messages reach, the
    // same trust violation as rewriting broker policy.
    let directory = temporary();
    let path = directory.path().join("dekopon-gatewayd.json");
    fs::write(
        &path,
        serde_json::to_vec(&document(directory.path())).expect("config serializes"),
    )
    .expect("write fixture");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o662)).expect("loosen fixture");

    let error = config::load(&path, crate::current_uid())
        .await
        .expect_err("a group-writable configuration must be refused");
    assert!(
        matches!(error, config::ConfigError::InsecureFile { .. }),
        "{error}"
    );
}

#[test]
fn an_exported_but_blank_credential_is_refused_by_name() {
    for blank in ["", " ", "\n\t "] {
        let error = credential_value("DEKOPON_GATEWAYD_WHATSAPP_APP_SECRET", blank.to_owned())
            .expect_err("a blank credential is the absence of one");
        assert!(
            matches!(&error, TransportError::EmptyCredential { name }
                if name == "DEKOPON_GATEWAYD_WHATSAPP_APP_SECRET"),
            "{error:?}"
        );
        assert_eq!(error.category(), "empty-credential");
    }
    assert_eq!(
        credential_value("DEKOPON_GATEWAYD_WHATSAPP_APP_SECRET", " token ".to_owned())
            .expect("a credential with surrounding space is still a credential"),
        " token "
    );
}

#[tokio::test]
async fn obsolete_progress_notes_points_to_cedar() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["routes"][0]["progressNotes"] = json!(true);
    let error = load(directory.path(), &doc).await.unwrap_err();
    assert!(dekopon_core::error_chain(&error).contains("grant gateway-actions.progress in Cedar"));
}

#[tokio::test]
async fn a_leftover_improvement_suggestions_key_is_refused() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["routes"][0]["improvementSuggestions"] = json!(true);

    let error = load(directory.path(), &document)
        .await
        .expect_err("the retired route key is now unknown");
    assert!(
        matches!(error, ConfigError::Decode { .. }),
        "an unknown field is a decode refusal, not a later check: {error:?}"
    );
}

#[tokio::test]
async fn a_leftover_wake_limit_per_person_is_refused_by_name() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["sessions"]["wakes"] = json!({"maxPerSubject": 20});

    let error = load(directory.path(), &document)
        .await
        .expect_err("the retired wake key is now unknown");
    assert!(matches!(error, ConfigError::Decode { .. }), "{error:?}");
    assert!(dekopon_core::error_chain(&error).contains("unknown field `maxPerSubject`"));
}
