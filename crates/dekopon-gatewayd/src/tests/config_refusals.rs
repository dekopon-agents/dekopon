use super::*;

#[tokio::test(start_paused = true)]
async fn attachment_warnings_use_the_summary_model_and_queue_share() {
    use crate::Warning;
    use crate::config::memory::{AttachmentSummaries, Toggle};
    let directory = temporary();
    let mut input = document(directory.path());
    input["sessions"] = json!({"assets":{"path":"assets"},
        "memory":{"path":"journal","summaries":{"queue":1}}});
    input["routes"][0]["memory"] = json!({"mode":"persistent",
        "summaries":{"attachments":{"images":"summarize"}}});
    let config = load(directory.path(), &input).await.unwrap();
    let table = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    let doubts: Vec<_> = config.route_warnings(&table).collect();
    assert!(matches!(
        doubts.as_slice(),
        [
            Warning::Unused {
                key: "memory.summaries.attachments",
                ..
            },
            Warning::Unused {
                key: "memory.summaries.attachments.images",
                ..
            }
        ]
    ));
    input["routes"][0]["memory"]["summaries"]["attachments"] = json!({"documents":"summarize"});
    let config = load(directory.path(), &input).await.unwrap();
    assert!(matches!(
        config.warnings.first(),
        Some(Warning::Unused {
            key: "memory.summaries.attachments",
            ..
        })
    ));
    input["sessions"]["memory"]["summaries"]["queue"] = json!(2);
    input["routes"][0]["memory"]["summaries"]["attachments"] = json!({"images":"summarize"});
    input["models"]["summary"] = json!({"kind":"openaiCompatible","endpoint":"http://127.0.0.1:9",
        "model":"summary","timeoutMs":1000,"modalities":["image"]});
    input["routes"][0]["memory"]["summaries"]["model"] = json!("summary");
    let config = load(directory.path(), &input).await.unwrap();
    let table = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    assert_eq!(config.route_warnings(&table).count(), 0);
    input["models"]["local-qwen"]["modalities"] = json!(["image"]);
    input["models"]["summary"]["modalities"] = json!([]);
    let config = load(directory.path(), &input).await.unwrap();
    assert!(matches!(
        config.warnings.first(),
        Some(Warning::Unused {
            key: "memory.summaries.attachments.images",
            ..
        })
    ));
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
    input["models"]["direct-claude"] = json!({
        "kind": "anthropic", "model": "claude-sonnet-4-5",
        "apiKeyEnv": "ANTHROPIC_API_KEY"
    });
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
    let loaded = load(directory.path(), &input).await.unwrap();
    assert!(loaded.warnings.is_empty());
    assert_eq!(loaded.routes[0].memory_knobs.as_ref().unwrap().hot_turns, 4);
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
async fn retired_route_and_session_keys_are_unknown_even_when_null() {
    let directory = temporary();
    for (parent, keys) in [
        (
            "/routes/0",
            &[
                "providerAttachments",
                "chatAssetInputs",
                "ambient",
                "inspectAgentConfig",
                "progressNotes",
                "wakes",
                "follow",
            ][..],
        ),
        ("/routes/0/memory", &["scope", "recall"]),
        ("/routes/0/limits", &["jobTimeoutMs", "spoolOverBytes"]),
        ("/sessions", &["indicators"]),
        (
            "/sessions/memory/agents/reviewer",
            &["hotTurns", "summaries", "capture", "selection"],
        ),
    ] {
        for key in keys {
            let mut input = document(directory.path());
            input["routes"][0]["memory"] = json!({});
            input["routes"][0]["limits"] = json!({});
            input["sessions"] = json!({"memory":{"agents":{"reviewer":{}}}});
            input.pointer_mut(parent).unwrap()[key] = Value::Null;
            let error = load(directory.path(), &input).await.unwrap_err();
            assert!(
                matches!(error, ConfigError::Decode {source, ..} if source.to_string().contains(&format!("unknown field `{key}`")))
            );
        }
    }
}

#[tokio::test]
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
        json!({"/models/local-qwen/temperature": 0.7}),
        json!({"/models/local-qwen/name": "local-qwen"}),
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
        json!({"/routes/0/memory": {"mode": "oneShot", "scope": "privateConversation"}}),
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
        (json!({"/routes/0/transport": "nowhere"}), |problem| {
            matches!(problem, ConfigProblem::UnknownRouteTransport { .. })
        }),
        (json!({"/routes/0/model": "gpt-nonexistent"}), |problem| {
            matches!(problem, ConfigProblem::UnknownRouteModel { .. })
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
            json!({"/sessions": {"wakes": {"maxSubscriptionsPerAgent": 0, "subscriptionExpiryMs": 0}}}),
            |problem| matches!(problem, ConfigProblem::InvalidWakeBounds),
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
            json!({"/models/local-qwen/apiKeyEnv": "sk-live-not-a-variable"}),
            |problem| matches!(problem, ConfigProblem::InvalidEnvironmentName),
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
async fn an_unrepresentable_job_timeout_and_invalid_session_limit_fail_together() {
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
        .expect_err("two job mistakes");
    let ConfigError::Invalid { problems, .. } = &error else {
        panic!("an aggregated refusal: {error:?}");
    };
    assert_eq!(problems.len(), 2, "{problems:?}");
    assert!(reports(&error, |problem| matches!(
        problem,
        ConfigProblem::InvalidMaxJobs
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
async fn an_oversized_configuration_is_refused_before_it_is_parsed() {
    let directory = temporary();
    let path = directory.path().join("dekopon-gatewayd.json");
    let mut document = document(directory.path());
    document["routes"][0]["agent"] = json!("reviewer");
    let padding = "p".repeat(crate::HARD_MAX_CONFIG_BYTES + 16);
    document["models"]["local-qwen"]["model"] = json!(padding);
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

#[tokio::test]
async fn unused_memory_still_reports_every_bad_summary_and_decider_field() {
    use crate::config::memory::PolicyProblem;
    let root = temporary();
    let mut doc = document(root.path());
    doc["routes"][0]["memory"] = json!({"maxTurns":0,"summaries":{"parts":[],"model":"missing"},
        "selection":{"decider":{"model":"","backend":" ","capability":"","requireProbabilities":false}}});
    for sessions in [
        json!({}),
        json!({"memory":{"path":"journal"},"assets":{"path":"assets"}}),
    ] {
        doc["sessions"] = sessions;
        let ConfigError::Invalid { problems, .. } = load(root.path(), &doc).await.unwrap_err()
        else {
            panic!("expected memory conflicts")
        };
        let problems: Vec<_> = problems
            .iter()
            .filter_map(|p| {
                if let ConfigProblem::MemoryPolicy {
                    route: Some(0),
                    problem,
                } = p
                {
                    Some(problem)
                } else {
                    None
                }
            })
            .collect();
        assert!(matches!(
            problems.as_slice(),
            [
                PolicyProblem::Parts,
                PolicyProblem::UnknownModel,
                PolicyProblem::Decider("capability"),
                PolicyProblem::Decider("backend"),
                PolicyProblem::Decider("model")
            ]
        ));
    }
}
