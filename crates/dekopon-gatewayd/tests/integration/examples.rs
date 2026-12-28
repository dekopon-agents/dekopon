#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::path::PathBuf;

use dekopon_config::LocalCatalog;
use dekopon_gatewayd::{
    GatewaydConfig, LivenessConfig, LivenessMode, SlackExperience, WorkingReaction,
};

fn example(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("examples/conditional-write")
        .join(name)
}

fn read(name: &str) -> String {
    let path = example(name);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{} reads: {error}", path.display()))
}

#[test]
fn the_example_gateway_configuration_agrees_with_its_broker_and_its_catalog() {
    let config = serde_yaml::from_str::<GatewaydConfig>(&read("gatewayd.yaml"))
        .expect("the example gateway configuration decodes under the daemon's strict decoder");

    assert_eq!(config.catalog_path, PathBuf::from("dekopon.yaml"));

    let broker = serde_yaml::from_str::<dekopon_brokerd::BrokerdConfig>(&read("broker.yaml"))
        .expect("the example broker configuration decodes");
    assert_eq!(
        config.broker.socket_path.as_ref(),
        Some(&broker.socket_path),
        "the gateway must dial the socket the broker binds"
    );
    assert_eq!(
        config.broker.server_uid,
        broker.identities.first().map(|identity| identity.uid),
        "the client verifies the server UID before sending anything"
    );

    let transport = config.transports.first().expect("one transport");
    assert_eq!(transport.kind(), "slackSocketMode");
    assert!(matches!(
        transport,
        dekopon_gatewayd::TransportConfig::SlackSocketMode {
            experience: SlackExperience::Agent,
            liveness: LivenessConfig {
                mode: Some(LivenessMode::Native),
                reaction: Some(dekopon_gatewayd::ReactionConfig {
                    working: Some(WorkingReaction::Auto),
                    ..
                }),
                ..
            },
            ..
        }
    ));
    let route = config.routes.first().expect("one route");
    assert_eq!(route.transport, transport.name());
    assert_eq!(route.limits.max_steps, 100);
    assert_eq!(route.limits.max_capability_calls, 256);
    assert!(matches!(
        &route.memory,
        dekopon_gatewayd::MemoryConfig::Persistent {
            level: dekopon_gatewayd::MemoryLevel::Thread,
            idle_timeout_ms: 900_000,
            max_turns: 12,
            max_bytes: Some(65_536),
            forget_after_ms: None,
            hot_turns: None,
            summaries: None,
            capture: None,
            selection: None,
            ..
        }
    ));
    assert_eq!(config.sessions.max_conversations, 1024);

    let catalog = LocalCatalog::load(example("dekopon.yaml")).expect("the example catalog loads");
    let agent = catalog
        .agent(&route.agent)
        .expect("the routed agent exists in the catalog");
    assert!(agent.spec.enabled, "a disabled agent routes to nothing");
    let class = agent
        .spec
        .model_class
        .as_deref()
        .expect("the agent declares a model class");
    assert!(
        config
            .models
            .iter()
            .any(|model| model.classes().iter().any(|offered| offered == class)),
        "no configured model offers the {class} class the agent asks for"
    );
}

#[test]
fn both_slack_manifests_request_canvas_read_and_follow_events_while_only_agent_enables_agent_ui() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let load = |name: &str| {
        let path = root.join("examples/slack").join(name);
        let bytes = std::fs::read(&path)
            .unwrap_or_else(|error| panic!("{} reads: {error}", path.display()));
        serde_yaml::from_slice::<serde_yaml::Value>(&bytes)
            .unwrap_or_else(|error| panic!("{} decodes: {error}", path.display()))
    };
    let classic = load("manifest-legacy.yaml");
    let agent = load("manifest.yaml");

    assert!(classic["features"].get("agent_view").is_none());
    assert!(agent["features"].get("agent_view").is_some());
    let scopes = |manifest: &serde_yaml::Value| {
        manifest["oauth_config"]["scopes"]["bot"]
            .as_sequence()
            .expect("bot scopes are a sequence")
            .iter()
            .filter_map(serde_yaml::Value::as_str)
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let classic_scopes = scopes(&classic);
    let agent_scopes = scopes(&agent);
    assert!(
        classic_scopes
            .iter()
            .any(|scope| scope == "reactions:write")
    );
    assert!(
        !classic_scopes
            .iter()
            .any(|scope| scope == "assistant:write")
    );
    assert!(agent_scopes.iter().any(|scope| scope == "assistant:write"));
    assert!(agent_scopes.iter().any(|scope| scope == "channels:history"));
    assert!(agent_scopes.iter().any(|scope| scope == "groups:history"));
    assert!(agent_scopes.iter().any(|scope| scope == "reactions:write"));
    assert!(agent_scopes.iter().any(|scope| scope == "mpim:history"));
    assert!(
        classic_scopes
            .iter()
            .any(|scope| matches!(scope.as_str(), "channels:history" | "groups:history"))
    );
    for manifest in [&classic, &agent] {
        assert_eq!(manifest["settings"]["interactivity"]["is_enabled"], true);
        let scopes = scopes(manifest);
        assert!(
            scopes.iter().any(|scope| scope == "canvases:read"),
            "provider-slack canvas read requires canvases:read"
        );
        for required in [
            "channels:history",
            "groups:history",
            "reactions:read",
            "users:read",
        ] {
            assert!(
                scopes.iter().any(|scope| scope == required),
                "follow requires {required}"
            );
        }
        let events = manifest["settings"]["event_subscriptions"]["bot_events"]
            .as_sequence()
            .expect("bot events are a sequence");
        for required in ["message.channels", "message.groups", "reaction_added"] {
            assert!(
                events.iter().any(|event| event.as_str() == Some(required)),
                "follow requires {required}"
            );
        }
    }
    let agent_events = agent["settings"]["event_subscriptions"]["bot_events"]
        .as_sequence()
        .expect("Agent events are a sequence");
    assert!(
        agent_events
            .iter()
            .any(|event| event.as_str() == Some("message.mpim"))
    );
    assert!(
        agent_events
            .iter()
            .any(|event| event.as_str() == Some("agent_session_stopped"))
    );
    assert!(
        agent_events
            .iter()
            .any(|event| event.as_str() == Some("app_home_opened"))
    );
    assert_eq!(
        classic["display_information"]["background_color"],
        "#ff6a3d"
    );
    assert_eq!(agent["display_information"]["background_color"], "#ff6a3d");
}

#[test]
fn whatsapp_example_strictly_decodes() {
    let config: GatewaydConfig =
        serde_yaml::from_str(include_str!("../../../../examples/whatsapp/gatewayd.yaml"))
            .expect("WhatsApp example strictly decodes");
    assert!(matches!(
        &config.transports[0],
        dekopon_gatewayd::TransportConfig::WhatsappCloudApi { .. }
    ));
}

fn write_gateway_fixture(path: &std::path::Path, contents: &str) {
    use std::{fs, os::unix::fs::PermissionsExt as _};

    fs::write(path, contents).expect("write fixture");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure fixture");
}

#[test]
fn gateway_check_lists_retired_memory_keys_and_their_replacements() {
    use serde_json::json;

    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join("gatewayd.yaml");
    write_gateway_fixture(
        &temporary.path().join("dekopon.yaml"),
        &read("dekopon.yaml"),
    );
    for (mode, recall) in [
        ("persistent", json!("journal")),
        ("persistent", json!("platform")),
        ("persistent", json!("none")),
        ("oneShot", json!(null)),
    ] {
        let mut config: serde_json::Value = serde_yaml::from_str(&read("gatewayd.yaml")).unwrap();
        config["routes"][0]["memory"] = json!({"mode": mode, "recall": recall});
        config["sessions"]["journal"] = json!({"path": "journal"});
        write_gateway_fixture(&path, &config.to_string());
        let output = gateway_check(&path, None);
        assert!(!output.status.success());
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let problems = report["problems"].as_array().unwrap();
        for (key, replacement) in [
            ("sessions.journal", "sessions.memory.path"),
            ("memory.recall", "Omit recall"),
            ("memory.recall", "oneShot"),
        ] {
            assert!(
                problems.iter().any(|problem| problem
                    .as_str()
                    .is_some_and(|text| text.contains(key) && text.contains(replacement))),
                "{report}"
            );
        }
    }
}

#[test]
fn gateway_check_refuses_a_config_directory_whose_listeners_clash() {
    use serde_json::json;

    let temporary = tempfile::tempdir().unwrap();
    write_gateway_fixture(
        &temporary.path().join("dekopon.yaml"),
        &read("dekopon.yaml"),
    );
    let directory = temporary.path().join("gatewayd.d");
    std::fs::create_dir(&directory).unwrap();
    std::fs::set_permissions(
        &directory,
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    let mut config: serde_json::Value = serde_yaml::from_str(&read("gatewayd.yaml")).unwrap();
    config["catalogPath"] = json!(temporary.path().join("dekopon.yaml"));
    let check = |port: u16| {
        let mut config = config.clone();
        config["transports"].as_array_mut().unwrap().extend([
            json!({"kind": "githubWebhook", "name": "github", "bind": "0.0.0.0:9080",
                "secretEnv": "GITHUB_SECRET"}),
            json!({"kind": "checkWebhook", "name": "check", "bind": format!("0.0.0.0:{port}"),
                "secretEnv": "CHECK_SECRET", "subject": "drn:slack:user:t0123abc:u0123abc"}),
        ]);
        write_gateway_fixture(&directory.join("gatewayd.yaml"), &config.to_string());
        gateway_check(&directory, None)
    };

    let clash = check(9080);
    assert_eq!(clash.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&clash.stdout).unwrap();
    let problems = report["problems"].to_string();
    assert!(
        problems.contains("githubWebhook transport")
            && problems.contains("checkWebhook transport")
            && problems.contains("0.0.0.0:9080 cannot both listen"),
        "{report}"
    );

    let apart = check(9081);
    assert!(
        apart.status.success(),
        "{}",
        String::from_utf8_lossy(&apart.stdout)
    );
}

#[test]
fn gateway_check_refuses_a_repeated_budget_name_in_one_file() {
    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join("gatewayd.yaml");
    let agent = read("dekopon.yaml");
    let second = agent.replace("conditional-writer", "reviewer");
    write_gateway_fixture(
        &temporary.path().join("dekopon.yaml"),
        &format!("{agent}\n---\n{second}"),
    );
    let config = r#"apiVersion: dekopon.dev/gatewayd/v1alpha1
catalogPath: dekopon.yaml
systemInstructions: 12345
broker: {socketPath: broker.sock, serverUid: 501}
transports:
  - {name: chat, kind: discordGateway, botTokenEnv: CHAT_BOT_TOKEN}
models:
  - name: local
    kind: openaiCompatible
    endpoint: http://127.0.0.1:11434/v1
    model: "123"
    timeoutMs: 1000
    classes: [reasoning]
routes:
  - {transport: chat, conversation: {kind: [directMessage]}, agent: conditional-writer}
  - {transport: chat, conversation: {kind: [channel]}, agent: reviewer}
metering:
  budgets:
    reviewer: {meters: [{kind: fixed, limit: 100, period: 1d}]}
    "reviewer": {meters: [{kind: rolling, limit: 200, period: 5h}]}
"#;
    write_gateway_fixture(
        &path,
        &config.replace("\"reviewer\":", "conditional-writer:"),
    );
    assert_gateway_check_passes("distinct budgets", &path, None);

    write_gateway_fixture(&path, config);
    let output = gateway_check(&path, None);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let [problem] = report["problems"].as_array().unwrap().as_slice() else {
        panic!("expected one duplicate key error: {report}");
    };
    let problem = problem.as_str().unwrap();
    assert!(problem.contains(path.to_str().unwrap()), "{problem}");
    assert!(
        problem.contains("duplicate entry with key \"reviewer\""),
        "{problem}"
    );
    assert!(problem.contains("at line "), "{problem}");
}

fn gateway_check(
    config: &std::path::Path,
    catalog: Option<&std::path::Path>,
) -> std::process::Output {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"));
    command.arg("check").arg(config);
    if let Some(catalog) = catalog {
        command.arg("--catalog").arg(catalog);
    }
    command
        .args(["--output", "json"])
        .env_clear()
        .output()
        .expect("run gateway check")
}

fn assert_gateway_check_passes(
    name: &str,
    config: &std::path::Path,
    catalog: Option<&std::path::Path>,
) {
    let output = gateway_check(config, catalog);
    assert!(
        output.status.success(),
        "{name}: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).expect("json report");
    assert_eq!(report["problems"], serde_json::json!([]), "{name}");
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns and shuts down its current-thread runtime"
)]
async fn the_chart_sample_gateway_passes_check_and_opens_its_state_on_the_claim() {
    let chart = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../charts/dekopon");
    let load = |name: &str| -> serde_json::Value {
        let text = std::fs::read_to_string(chart.join(name)).expect("read chart values");
        serde_yaml::from_str(&text).expect("chart values")
    };
    let sample = load("values-pr-summarizer-linter.yaml");
    let inline = |file: &str| {
        sample["gateway"][file]["inline"]
            .as_str()
            .expect("the sample writes this file inline")
    };

    let sessions = serde_yaml::from_str::<GatewaydConfig>(inline("config"))
        .expect("the sample decodes under the daemon's strict decoder")
        .sessions;
    let defaults = load("values.yaml");
    for (switch, path) in [
        ("journal", sessions.memory.path),
        ("assets", sessions.assets.and_then(|assets| assets.path)),
        ("wakes", sessions.durable.map(|durable| durable.path)),
    ] {
        assert_eq!(sample["gateway"][switch]["enabled"], true, "{switch}");
        let mount = defaults["gateway"][switch]["mountPath"]
            .as_str()
            .map(PathBuf::from);
        let expected = if switch == "wakes" {
            mount.map(|mount| mount.join("state.sqlite"))
        } else {
            mount
        };
        assert_eq!(path, expected, "{switch}");
    }

    let temporary = tempfile::tempdir().expect("fixture root");
    let root = temporary.path().to_str().expect("UTF-8 fixture root");
    write_gateway_fixture(&temporary.path().join("dekopon.yaml"), inline("catalog"));
    let config = temporary.path().join("gatewayd.yaml");
    write_gateway_fixture(
        &config,
        &inline("config")
            .replace("/etc/dekopon-catalog", root)
            .replace("/run/dekopon", root)
            .replace("/var/lib/dekopon-gatewayd", root),
    );
    assert_gateway_check_passes(
        "charts/dekopon/values-pr-summarizer-linter.yaml",
        &config,
        None,
    );

    // `check` never opens the store; a start does, then stops at the absent broker. Starting reads
    // the credentials the sample names, so the pretend chat and a variable that is
    // always set stand in.
    let mut document: serde_json::Value =
        serde_yaml::from_str(&std::fs::read_to_string(&config).expect("read fixture"))
            .expect("the sample is a mapping");
    document["transports"] = serde_json::json!([{
        "name": document["transports"][0]["name"],
        "kind": "fauxlack",
        "server": "acme",
        "bot": "udekopon",
    }]);
    document["fauxlack"] = serde_json::json!({
        "socketPath": temporary.path().join("fauxlack.sock"),
        "servers": [{
            "id": "acme",
            "users": [{"id": "udekopon", "name": "dekopon", "bot": true}],
        }],
    });
    document["models"][0]["apiKeyEnv"] = serde_json::json!("PATH");
    write_gateway_fixture(&config, &document.to_string());
    for start in ["first start", "restart"] {
        let stopped = dekopon_gatewayd::run(
            &config,
            futures_util::stream::pending(),
            std::time::Duration::ZERO,
            1,
        )
        .await;
        assert!(
            matches!(
                stopped,
                Err(dekopon_gatewayd::GatewaydError::BrokerProbe(_))
            ),
            "{start}: {stopped:?}"
        );
    }
}

#[test]
fn the_message_trigger_fragment_passes_check_on_a_channel_route() {
    let fragment =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/slack/message-trigger.yaml");
    let fragment: serde_json::Map<String, serde_json::Value> =
        serde_yaml::from_str(&std::fs::read_to_string(fragment).expect("read fragment"))
            .expect("the fragment is a mapping");
    let mut config: serde_json::Value =
        serde_yaml::from_str(&read("gatewayd.yaml")).expect("example gateway config");
    let route = config["routes"][0]
        .as_object_mut()
        .expect("the example has a route");
    route.insert(
        "conversation".to_owned(),
        serde_json::json!({ "kind": ["channel"] }),
    );
    route.extend(fragment);

    let temporary = tempfile::tempdir().expect("fixture root");
    let path = temporary.path().join("gatewayd.yaml");
    write_gateway_fixture(&path, &config.to_string());
    assert_gateway_check_passes(
        "examples/slack/message-trigger.yaml",
        &path,
        Some(&example("dekopon.yaml")),
    );
}

#[test]
fn standalone_gateway_examples_pass_check_offline() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let catalog = root.join("examples/native-readonly/catalog.yaml");
    let temporary = tempfile::tempdir().expect("fixture root");
    let mut checked = 0;
    for entry in std::fs::read_dir(root.join("examples/standalone-gateways")).expect("examples") {
        let source = entry.expect("entry").path();
        let copy = temporary
            .path()
            .join(source.file_name().expect("file name"));
        write_gateway_fixture(
            &copy,
            &std::fs::read_to_string(&source).expect("read example"),
        );
        assert_gateway_check_passes(&source.display().to_string(), &copy, Some(&catalog));
        checked += 1;
    }
    assert_eq!(
        checked, 7,
        "one example per transport kind and one for Bedrock"
    );
}

fn gateway_diff(
    proposed: &std::path::Path,
    previous: &std::path::Path,
    options: &[&str],
) -> std::process::Output {
    std::process::Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"))
        .arg("check")
        .arg(proposed)
        .arg("--diff")
        .arg(previous)
        .args(options)
        .output()
        .expect("run gateway diff")
}

#[test]
fn gateway_diff_reports_model_swaps_and_slack_experience_restarts_in_directories() {
    use serde_json::{Value, json};
    use std::{fs, os::unix::fs::PermissionsExt as _};

    let temporary = tempfile::tempdir().expect("fixture root");
    let previous = temporary.path().join("previous");
    let proposed = temporary.path().join("proposed");
    for root in [&previous, &proposed] {
        let directory = root.join("gateway.d");
        fs::create_dir_all(&directory).expect("create config directory");
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
            .expect("secure config directory");
        write_gateway_fixture(&root.join("dekopon.yaml"), &read("dekopon.yaml"));
    }
    let agent = read("gatewayd.yaml")
        .replace("catalogPath: dekopon.yaml", "catalogPath: ../dekopon.yaml")
        .replace("mode: native", "mode: off");
    let classic = agent.replace("experience: agent", "experience: classic");
    let previous = previous.join("gateway.d");
    let proposed = proposed.join("gateway.d");
    write_gateway_fixture(&previous.join("gateway.yaml"), &classic);

    for (contents, status, expected) in [
        (
            classic.clone(),
            0,
            json!({"restart_required": [], "swap": []}),
        ),
        (
            classic.replace("model: qwen3", "model: qwen3-updated"),
            0,
            json!({"restart_required": [], "swap": ["models"]}),
        ),
        (
            classic
                .replace("seen: off", "seen: on")
                .replace("sessions:\n", "sessions:\n  indicators: { mode: off }\n"),
            0,
            json!({"restart_required": [], "swap": ["indicators"]}),
        ),
        (
            agent,
            3,
            json!({"restart_required": ["transports"], "swap": []}),
        ),
    ] {
        write_gateway_fixture(&proposed.join("gateway.yaml"), &contents);
        let output = gateway_diff(&proposed, &previous, &["--output", "json"]);
        assert_eq!(output.status.code(), Some(status), "{output:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).expect("diff JSON"),
            expected
        );
    }
    let output = gateway_diff(&proposed, &previous, &[]);
    assert_eq!(output.stdout, b"restart_required\ttransports\n");
}

#[test]
fn gateway_diff_loads_single_files_and_refuses_an_unloadable_input() {
    let temporary = tempfile::tempdir().expect("fixture root");
    let previous = temporary.path().join("previous.yaml");
    let proposed = temporary.path().join("proposed.yaml");
    let invalid = temporary.path().join("invalid.yaml");
    let gateway = read("gatewayd.yaml");
    write_gateway_fixture(
        &temporary.path().join("dekopon.yaml"),
        &read("dekopon.yaml"),
    );
    write_gateway_fixture(&previous, &gateway);
    write_gateway_fixture(
        &proposed,
        &gateway.replace("model: qwen3", "model: qwen3-updated"),
    );
    write_gateway_fixture(&invalid, "apiVersion: deliberately-invalid-version\n");

    let output = gateway_diff(&proposed, &previous, &[]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert_eq!(output.stdout, b"swap\tmodels\n");
    for (current, baseline) in [(&proposed, &invalid), (&invalid, &previous)] {
        let output = gateway_diff(current, baseline, &[]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty());
        assert!(
            !output
                .stderr
                .windows(b"deliberately-invalid-version".len())
                .any(|window| window == b"deliberately-invalid-version")
        );
    }
    for options in [&["--probe"][..], &["--against", "baseline.yaml"]] {
        assert_eq!(
            gateway_diff(&proposed, &previous, options).status.code(),
            Some(2),
            "{options:?}"
        );
    }
}

#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns and shuts down its current-thread runtime"
)]
async fn gateway_diff_keeps_catalog_path_and_cause_without_document_values() {
    use dekopon_config::{CatalogProblem, ConfigError};
    use dekopon_gatewayd::{GatewaydError, check_diff};
    use std::io::ErrorKind;

    let temporary = tempfile::tempdir().expect("fixture root");
    let previous = temporary.path().join("previous.yaml");
    let proposed = temporary.path().join("proposed.yaml");
    let catalog = temporary.path().join("proposed-catalog.yaml");
    let gateway = read("gatewayd.yaml");
    write_gateway_fixture(
        &temporary.path().join("dekopon.yaml"),
        &read("dekopon.yaml"),
    );
    write_gateway_fixture(&previous, &gateway);
    write_gateway_fixture(
        &proposed,
        &gateway.replace(
            "catalogPath: dekopon.yaml",
            "catalogPath: proposed-catalog.yaml",
        ),
    );

    let errors = check_diff(&proposed, &previous, None)
        .await
        .expect_err("missing catalog");
    assert!(matches!(
        errors.as_slice(),
        [GatewaydError::Catalog(ConfigError::Read { path, source })]
            if path == &catalog.to_string_lossy() && source.kind() == ErrorKind::NotFound
    ));
    let missing = gateway_diff(&proposed, &previous, &["--output", "json"]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(missing.stdout.is_empty());
    assert_eq!(
        String::from_utf8(missing.stderr).expect("catalog diagnostic"),
        format!(
            "dekopon-gatewayd: {}: could not read catalog ({})\n",
            catalog.display(),
            ErrorKind::NotFound
        ),
    );

    write_gateway_fixture(
        &catalog,
        &read("dekopon.yaml").replace("enabled: true", "enabled: sensitive-catalog-value"),
    );
    let errors = check_diff(&proposed, &previous, None)
        .await
        .expect_err("invalid catalog");
    assert!(matches!(
        errors.as_slice(),
        [GatewaydError::Catalog(ConfigError::Invalid { path, problems })]
            if path == &catalog.to_string_lossy()
                && matches!(problems.as_slice(), [CatalogProblem::Decode { .. }])
    ));
    let invalid = gateway_diff(&proposed, &previous, &["--output", "json"]);
    assert_eq!(invalid.status.code(), Some(1));
    assert!(invalid.stdout.is_empty());
    assert_eq!(
        String::from_utf8(invalid.stderr).expect("catalog diagnostic"),
        format!(
            "dekopon-gatewayd: {}: document 1: invalid Agent resource\n",
            catalog.display()
        ),
    );
}
