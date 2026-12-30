use super::*;
use crate::ListenerOwner;

#[tokio::test]
async fn removed_progress_settings_refuse_startup() {
    let directory = temporary();
    let mut document = document(directory.path());
    let slack = json!({
        "name": "workspace-slack", "kind": "slackSocketMode",
        "appTokenEnv": "APP", "botTokenEnv": "BOT"
    });
    document["routes"] =
        json!({"/slack/workspace-slack/dm": document["routes"]["/fauxlack/dev/dm"]});
    document["transports"][0] = slack.clone();
    let config = load(directory.path(), &document).await.unwrap();
    for resolved in config.routes[0].indicators.values() {
        assert_eq!(resolved.settings, LivenessSettings::default());
        assert_eq!(resolved.settings.progress, ProgressSurface::Off);
        assert_eq!(resolved.settings.working, WorkingReaction::Off);
    }
    for (key, value) in [
        ("experience", json!("agent")),
        ("mode", json!("native")),
        ("status", json!("auto")),
        ("typing", json!("auto")),
        ("statusText", json!(true)),
        ("cancelButton", json!(false)),
        ("keepAlive", json!({})),
        ("templates", json!({})),
        ("conversations", json!({})),
        ("progress", json!("message")),
        ("progress", json!("auto")),
    ] {
        let mut transport = slack.clone();
        let reason = if key == "progress" {
            format!("unknown variant `{}`", value.as_str().unwrap())
        } else {
            format!("unknown field `{key}`")
        };
        if key == "experience" {
            transport[key] = value;
        } else {
            document["routes"]["/slack/workspace-slack/dm"]["indicators"] = json!({key:value});
        }
        document["transports"][0] = transport;
        let error = load(directory.path(), &document).await.expect_err(&reason);
        assert!(matches!(error, ConfigError::Decode { .. }), "{error:?}");
        assert!(
            dekopon_core::error_chain(&error).contains(&reason),
            "{error:?}"
        );
    }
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
        |problem| matches!(problem, ConfigProblem::ListenerClash { first, second }
            if matches!(&first.owner, ListenerOwner::WhatsappCloudApi { name, .. } if name == "wa1")
                && matches!(&second.owner, ListenerOwner::WhatsappCloudApi { name, .. } if name == "wa2"))
    ));

    let mut on_github_path = whatsapp("wa1", 9080);
    on_github_path["callbackPath"] = json!("/webhooks/github");
    doc["transports"] = json!([doc["transports"][0], github(9080), on_github_path]);
    assert!(reports(
        &load(directory.path(), &doc).await.unwrap_err(),
        |problem| matches!(problem, ConfigProblem::ConflictingWebhookMount { name } if name == "wa1")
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
    assert_eq!(
        clashes(&error),
        [
            r#"whatsappCloudApi transport "wa1" on 127.0.0.1:9080 and whatsappCloudApi transport "wa2" on 127.0.0.1:9080 cannot both listen; give one of them another port"#
        ]
    );
    assert!(!reports(&error, |problem| matches!(
        problem,
        ConfigProblem::GithubBindNotShared { .. } | ConfigProblem::ConflictingWebhookMount { .. }
    )));
}

fn clashes(error: &ConfigError) -> Vec<String> {
    let ConfigError::Invalid { problems, .. } = error else {
        panic!("semantic errors: {error:?}")
    };
    problems
        .iter()
        .filter(|problem| matches!(problem, ConfigProblem::ListenerClash { .. }))
        .map(ToString::to_string)
        .collect()
}

fn webhook(kind: &str, name: &str, bind: &str) -> Value {
    let mut transport = json!({"kind": kind, "name": name, "bind": bind});
    let extra = match kind {
        "githubWebhook" => json!({"secretEnv": "PATH"}),
        "checkWebhook" => {
            json!({"secretEnv": "PATH", "subject": "drn:slack:user:t0123abc:u0123abc"})
        }
        "whatsappCloudApi" => json!({
            "callbackPath": "/webhooks/whatsapp", "appSecretEnv": "PATH",
            "verifyTokenEnv": "PATH", "accessTokenEnv": "PATH", "wabaId": "123",
            "phoneNumberId": "456", "graphApiVersion": "v23.0"
        }),
        other => panic!("{other} opens no listener"),
    };
    transport
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    transport
}

fn proxy(bind: &str) -> Value {
    json!({
        "bind": bind, "jailIdentity": crate::proxy::tests::JAIL, "guests": {},
        "tls": {"certFile": "tls.crt", "keyFile": "tls.key", "clientCaFile": "ca.crt"}
    })
}

fn control(bind: &str) -> Value {
    json!({
        "bind": bind, "certFile": "tls.crt", "keyFile": "tls.key",
        "issuer": "https://issuer.example", "audience": "https://gateway.example",
        "jwksUri": "https://issuer.example/jwks"
    })
}

#[tokio::test]
async fn a_check_webhook_on_the_shared_github_and_whatsapp_bind_is_refused() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["transports"] = json!([
        doc["transports"][0],
        webhook("githubWebhook", "github", "0.0.0.0:9080"),
        webhook("whatsappCloudApi", "whatsapp", "0.0.0.0:9080"),
    ]);
    load(directory.path(), &doc)
        .await
        .expect("GitHub and WhatsApp share one listener");

    doc["transports"].as_array_mut().unwrap().push(webhook(
        "checkWebhook",
        "check",
        "0.0.0.0:9080",
    ));
    assert_eq!(
        clashes(&load(directory.path(), &doc).await.unwrap_err()),
        [
            r#"githubWebhook transport "github" on 0.0.0.0:9080 and checkWebhook transport "check" on 0.0.0.0:9080 cannot both listen; give one of them another port"#,
            r#"whatsappCloudApi transport "whatsapp" on 0.0.0.0:9080 and checkWebhook transport "check" on 0.0.0.0:9080 cannot both listen; give one of them another port"#,
        ]
    );

    doc["transports"][3] = webhook("githubWebhook", "github2", "0.0.0.0:9080");
    assert_eq!(
        clashes(&load(directory.path(), &doc).await.unwrap_err()),
        [
            r#"githubWebhook transport "github" on 0.0.0.0:9080 and githubWebhook transport "github2" on 0.0.0.0:9080 cannot both listen; give one of them another port"#
        ]
    );
}

#[tokio::test]
async fn the_proxy_and_control_endpoint_clash_with_a_transport_and_each_other() {
    let directory = temporary();
    let mut doc = document(directory.path());
    doc["transports"] = json!([
        doc["transports"][0],
        webhook("checkWebhook", "check", "127.0.0.1:9080")
    ]);
    doc["proxy"] = proxy("127.0.0.1:9080");
    doc["controlApi"] = control("127.0.0.1:9080");
    let error = load(directory.path(), &doc).await.unwrap_err();
    assert_eq!(
        clashes(&error),
        [
            r#"checkWebhook transport "check" on 127.0.0.1:9080 and proxy on 127.0.0.1:9080 cannot both listen; give one of them another port"#,
            r#"checkWebhook transport "check" on 127.0.0.1:9080 and controlApi on 127.0.0.1:9080 cannot both listen; give one of them another port"#,
            "proxy on 127.0.0.1:9080 and controlApi on 127.0.0.1:9080 cannot both listen; give one of them another port",
        ]
    );
    assert!(
        reports(&error, |problem| matches!(
            problem,
            ConfigProblem::ControlApi(_)
        )),
        "the unreadable certificate is reported in the same pass"
    );
}

#[tokio::test]
async fn listeners_on_three_ports_load() {
    let pki = crate::proxy::tests::pki();
    let mut doc = document(pki.directory.path());
    doc["transports"] = json!([
        doc["transports"][0],
        webhook("githubWebhook", "github", "0.0.0.0:9080"),
        webhook("whatsappCloudApi", "whatsapp", "0.0.0.0:9080"),
        webhook("checkWebhook", "check", "0.0.0.0:9081"),
    ]);
    doc["proxy"] = proxy("0.0.0.0:9082");
    doc["controlApi"] = control("127.0.0.1:9083");
    load(pki.directory.path(), &doc)
        .await
        .expect("each listener has a port of its own");
}

#[tokio::test]
async fn a_wildcard_address_clashes_with_every_address_it_covers() {
    let directory = temporary();
    let mut doc = document(directory.path());
    for (first, second, clash) in [
        ("0.0.0.0:9080", "127.0.0.1:9080", true),
        ("127.0.0.1:9080", "0.0.0.0:9080", true),
        ("[::]:9080", "127.0.0.1:9080", true),
        ("0.0.0.0:9080", "[::]:9080", true),
        ("[::]:9080", "[::1]:9080", true),
        ("0.0.0.0:9080", "[::ffff:127.0.0.1]:9080", true),
        ("0.0.0.0:9080", "[::1]:9080", false),
        ("127.0.0.1:9080", "127.0.0.2:9080", false),
        ("0.0.0.0:9080", "127.0.0.1:9081", false),
        ("127.0.0.1:0", "127.0.0.1:0", false),
    ] {
        doc["transports"] = json!([
            doc["transports"][0],
            webhook("checkWebhook", "one", first),
            webhook("checkWebhook", "two", second)
        ]);
        match load(directory.path(), &doc).await {
            Ok(_) => assert!(!clash, "{first} and {second}"),
            Err(error) => {
                assert!(clash, "{first} and {second}: {error}");
                assert_eq!(clashes(&error).len(), 1, "{first} and {second}: {error}");
            }
        }
    }
}
