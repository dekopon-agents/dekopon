use super::*;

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
