use super::*;

type RefusalCase = (
    &'static str,
    &'static [&'static str],
    fn(&ConfigProblem) -> bool,
);

#[tokio::test]
async fn slack_liveness_and_experience_are_explicit_and_strict() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["transports"][0] = json!({
        "name": "workspace-slack",
        "kind": "slackSocketMode",
        "appTokenEnv": "DEKOPON_GATEWAYD_SLACK_APP_TOKEN",
        "botTokenEnv": "DEKOPON_GATEWAYD_SLACK_BOT_TOKEN",
        "experience": "agent",
        "indicators": {"mode": "native", "reaction": {"working": "auto"}}
    });
    document["routes"][0]["transport"] = json!("workspace-slack");

    let resolved = load(directory.path(), &document)
        .await
        .expect("the Agent profile resolves");
    assert!(matches!(
        resolved.transports.first(),
        Some(config::TransportConfig::SlackSocketMode {
            experience: SlackExperience::Agent,
            liveness: LivenessConfig {
                mode: Some(LivenessMode::Native),
                ..
            },
            ..
        })
    ));

    document["transports"][0]["indicators"]["unexpected"] = json!(true);
    let error = load(directory.path(), &document)
        .await
        .expect_err("unknown cosmetic settings still fail strict decoding");
    assert!(
        matches!(error, ConfigError::Decode { .. }),
        "an unknown field is a decode refusal, not a later check: {error:?}"
    );
}

#[tokio::test]
async fn whatsapp_collection_durations_validate_together_and_zero_bypasses() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["transports"][0] = json!({
        "name":"dev", "kind":"whatsappCloudApi", "appSecretEnv":"APP",
        "verifyTokenEnv":"VERIFY", "accessTokenEnv":"ACCESS", "bind":"127.0.0.1:9080",
        "callbackPath":"/wa", "wabaId":"123", "phoneNumberId":"456", "graphApiVersion":"v25.0"
    });
    for (quiet, maximum, valid) in [
        (5000, 15000, true),
        (900, 2400, true),
        (900, 900, true),
        (900, 899, false),
        (900, 0, false),
        (0, 0, true),
        (0, 1, true),
        (u32::MAX, u32::MAX, true),
    ] {
        doc["transports"][0]["debounceMs"] = json!(quiet);
        doc["transports"][0]["debounceMaxWaitMs"] = json!(maximum);
        let result = load(directory.path(), &doc).await;
        if valid {
            let config = result.unwrap();
            assert!(
                matches!(&config.transports[0], config::TransportConfig::WhatsappCloudApi {
                debounce_ms, debounce_max_wait_ms, ..
            } if *debounce_ms == quiet && *debounce_max_wait_ms == maximum)
            );
        } else {
            assert!(reports(&result.unwrap_err(), |problem| matches!(
                problem,
                ConfigProblem::InvalidWhatsappDebounce { .. }
            )));
        }
    }
    for field in ["debounceMs", "debounceMaxWaitMs"] {
        for invalid in [
            json!(-1),
            json!(1.5),
            json!("5000"),
            json!(null),
            json!(u64::from(u32::MAX) + 1),
        ] {
            doc["transports"][0][field] = invalid;
            assert!(matches!(
                load(directory.path(), &doc).await,
                Err(ConfigError::Decode { .. })
            ));
        }
        doc["transports"][0][field] = json!(0);
    }
}

#[tokio::test]
async fn whatsapp_configuration_is_explicit_strict_and_pinned() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["transports"][0] = json!({
        "name": "support-whatsapp",
        "kind": "whatsappCloudApi",
        "appSecretEnv": "DEKOPON_GATEWAYD_WHATSAPP_APP_SECRET",
        "verifyTokenEnv": "DEKOPON_GATEWAYD_WHATSAPP_VERIFY_TOKEN",
        "accessTokenEnv": "DEKOPON_GATEWAYD_WHATSAPP_ACCESS_TOKEN",
        "bind": "127.0.0.1:9080",
        "callbackPath": "/webhooks/whatsapp",
        "wabaId": "123456",
        "phoneNumberId": "789012",
        "graphApiVersion": "v23.0"
    });
    document["routes"][0]["transport"] = json!("support-whatsapp");

    let resolved = load(directory.path(), &document)
        .await
        .expect("explicit WhatsApp configuration resolves");
    assert!(matches!(
        resolved.transports.first(),
        Some(config::TransportConfig::WhatsappCloudApi {
            callback_path,
            debounce_ms: 5000,
            debounce_max_wait_ms: 15000,
            graph_endpoint: Some(endpoint),
            ..
        }) if callback_path == "/webhooks/whatsapp"
            && endpoint == config::WHATSAPP_GRAPH_ENDPOINT
    ));

    let invalid: [RefusalCase; 6] = [
        ("appSecretEnv", &["pasted secret"], |problem| {
            matches!(problem, ConfigProblem::InvalidEnvironmentName)
        }),
        ("bind", &["127.0.0.1:0"], |problem| {
            matches!(problem, ConfigProblem::InvalidWhatsappBind { .. })
        }),
        (
            "callbackPath",
            &[
                "relative",
                "/webhooks/{wildcard}",
                "/webhooks//whatsapp",
                "/webhooks/whatsapp/",
            ],
            |problem| matches!(problem, ConfigProblem::InvalidWhatsappCallback { .. }),
        ),
        ("wabaId", &["0123"], |problem| {
            matches!(problem, ConfigProblem::InvalidWhatsappScope { .. })
        }),
        (
            "graphApiVersion",
            &["latest", "v01.0", "v23.1"],
            |problem| matches!(problem, ConfigProblem::InvalidWhatsappGraphVersion { .. }),
        ),
        ("graphEndpoint", &["https://evil.example"], |problem| {
            matches!(problem, ConfigProblem::UnsupportedEndpoint { .. })
        }),
    ];
    for (field, values, expected) in invalid {
        for value in values {
            let mut invalid_document = document.clone();
            invalid_document["transports"][0][field] = json!(value);
            let error = load(directory.path(), &invalid_document)
                .await
                .expect_err(&format!("invalid {field} must fail closed"));
            assert!(
                reports(&error, expected),
                "invalid {field}={value} failed closed for the wrong reason: {error:?}"
            );
        }
    }

    load(directory.path(), &document)
        .await
        .expect("WhatsApp supports PNG replies");
}

#[tokio::test]
async fn webhook_mounts_are_distinct_by_bind_and_path() {
    let directory = temporary();
    let whatsapp = |name: &str, port: u16| {
        json!({
            "kind": "whatsappCloudApi", "name": name,
            "bind": format!("127.0.0.1:{port}"), "callbackPath": "/webhooks/whatsapp",
            "appSecretEnv": "PATH", "verifyTokenEnv": "PATH", "accessTokenEnv": "PATH",
            "wabaId": "123", "phoneNumberId": "456", "graphApiVersion": "v23.0"
        })
    };
    let github = |port: u16| {
        json!({
            "kind": "githubWebhook", "name": "github", "bind": format!("127.0.0.1:{port}"),
            "secretEnv": "PATH"
        })
    };
    let mut doc = document(directory.path());
    doc["transports"] = json!([
        doc["transports"][0],
        whatsapp("wa1", 9080),
        whatsapp("wa2", 9081)
    ]);
    load(directory.path(), &doc)
        .await
        .expect("two WhatsApp binds may use the same path");

    doc["transports"].as_array_mut().unwrap().push(github(9081));
    let resolved = load(directory.path(), &doc)
        .await
        .expect("GitHub may share either WhatsApp bind");
    let prepared = crate::prepare(&resolved, &crate::routes::RoutingTable::default())
        .expect("both WhatsApp listeners and the selected GitHub mount build");
    assert_eq!(prepared.transports.len(), 3);
    assert!(
        prepared
            .transports
            .iter()
            .any(|transport| transport.name() == "wa1")
    );
    let github_mount = prepared
        .transports
        .iter()
        .filter(|transport| transport.name() == "github")
        .collect::<Vec<_>>();
    assert_eq!(
        github_mount.len(),
        1,
        "one GitHub mount for its matching bind"
    );
    assert_eq!(
        github_mount[0]
            .sibling_driver()
            .as_ref()
            .map(|(name, _)| name.as_str()),
        Some("wa2")
    );
    assert!(github_mount[0].sibling_fetcher().is_some());

    doc["transports"][3]["secretEnv"] = json!("CC07_S2_ABSENT_SECRET");
    let resolved = load(directory.path(), &doc)
        .await
        .expect("structurally valid");
    let error = match crate::prepare(&resolved, &crate::routes::RoutingTable::default()) {
        Err(error) => error,
        Ok(_) => panic!("missing GitHub secret must be attributed to GitHub"),
    };
    assert!(matches!(error, crate::GatewaydError::Startup { problems }
        if matches!(problems.as_slice(), [crate::StartupProblem::Transport {
            transport, source: crate::transport::TransportError::MissingCredential { name }
        }] if transport == "github" && name == "CC07_S2_ABSENT_SECRET")));
    doc["transports"][3]["secretEnv"] = json!("PATH");

    doc["transports"] = json!([doc["transports"][0], github(9082), whatsapp("wa1", 9080)]);
    assert!(reports(
        &load(directory.path(), &doc).await.unwrap_err(),
        |problem| matches!(problem, ConfigProblem::GithubBindNotShared { name } if name == "github")
    ));

    doc["transports"] = json!([
        doc["transports"][0],
        whatsapp("wa1", 9080),
        whatsapp("wa2", 9080)
    ]);
    assert!(reports(
        &load(directory.path(), &doc).await.unwrap_err(),
        |problem| matches!(problem, ConfigProblem::ConflictingWebhookMount { name } if name == "wa2")
    ));
}

#[tokio::test]
async fn distinct_whatsapp_paths_on_one_bind_refuse_duplicate_github_mount() {
    let directory = temporary();
    let mut doc = document(directory.path());
    let whatsapp = json!({
        "kind": "whatsappCloudApi", "name": "wa1", "bind": "127.0.0.1:9080",
        "callbackPath": "/webhooks/whatsapp", "appSecretEnv": "PATH",
        "verifyTokenEnv": "PATH", "accessTokenEnv": "PATH", "wabaId": "123",
        "phoneNumberId": "456", "graphApiVersion": "v23.0"
    });
    let mut second = whatsapp.clone();
    second["name"] = json!("wa2");
    second["callbackPath"] = json!("/webhooks/whatsapp2");
    doc["transports"] = json!([
        doc["transports"][0], whatsapp, second,
        {"kind": "githubWebhook", "name": "github", "bind": "127.0.0.1:9080",
         "secretEnv": "PATH"}
    ]);
    let error = load(directory.path(), &doc)
        .await
        .expect_err("two listener-owning WhatsApp transports may not claim one bind");
    assert!(reports(&error, |problem| matches!(problem,
        ConfigProblem::SharedWhatsappBind { bind, transports }
            if bind.port() == 9080 && transports == &["wa1", "wa2"])));
    assert!(!reports(&error, |problem| matches!(problem,
        ConfigProblem::GithubBindNotShared { name }
        | ConfigProblem::ConflictingWebhookMount { name } if name == "github")));
}

#[tokio::test]
async fn a_discord_transport_defaults_to_reply_only_at_its_pinned_endpoint() {
    let directory = temporary();
    let mut document = document(directory.path());
    document["transports"][0] = json!({
        "name": "community-discord",
        "kind": "discordGateway",
        "botTokenEnv": "DEKOPON_GATEWAYD_DISCORD_BOT_TOKEN"
    });
    document["routes"][0]["transport"] = json!("community-discord");
    let resolved = load(directory.path(), &document)
        .await
        .expect("the default remains reply-only");
    assert!(matches!(
        &resolved.transports[0],
        config::TransportConfig::DiscordGateway {
            endpoint: Some(endpoint),
            message_content: false,
            ..
        } if endpoint == config::DISCORD_ENDPOINT
    ));
    assert!(matches!(
        resolved.transports.first(),
        Some(config::TransportConfig::DiscordGateway {
            liveness: LivenessConfig { mode: None, .. },
            ..
        })
    ));
}
