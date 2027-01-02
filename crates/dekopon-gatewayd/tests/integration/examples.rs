#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::path::PathBuf;

use dekopon_config::LocalCatalog;
use dekopon_gatewayd::{GatewaydConfig, WorkingReaction};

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
    let route = config
        .routes
        .get("/slack/workspace-slack/dm")
        .expect("one route");
    assert_eq!(
        route.indicators.reaction.working,
        Some(WorkingReaction::Auto)
    );
    assert_eq!(route.limits.max_steps, None);
    assert_eq!(route.limits.max_capability_calls, None);
    assert!(matches!(
        &route.memory,
        dekopon_gatewayd::MemoryConfig {
            mode: Some(dekopon_gatewayd::MemoryMode::Persistent),
            level: None,
            idle_timeout_ms: Some(900_000),
            max_turns: Some(12),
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
        .agent(route.agent.as_ref().unwrap())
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
fn slack_manifest_requests_canvas_read_follow_events_and_agent_ui() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let path = root.join("examples/slack/manifest.yaml");
    let bytes =
        std::fs::read(&path).unwrap_or_else(|error| panic!("{} reads: {error}", path.display()));
    let agent = serde_yaml::from_slice::<serde_yaml::Value>(&bytes)
        .unwrap_or_else(|error| panic!("{} decodes: {error}", path.display()));
    assert!(agent["features"].get("agent_view").is_some());
    assert_eq!(agent["settings"]["interactivity"]["is_enabled"], true);
    let scopes = agent["oauth_config"]["scopes"]["bot"]
        .as_sequence()
        .expect("bot scopes are a sequence");
    for required in [
        "assistant:write",
        "channels:history",
        "groups:history",
        "reactions:write",
        "mpim:history",
        "canvases:read",
        "reactions:read",
        "users:read",
    ] {
        assert!(
            scopes.iter().any(|scope| scope.as_str() == Some(required)),
            "missing {required}"
        );
    }
    let events = agent["settings"]["event_subscriptions"]["bot_events"]
        .as_sequence()
        .expect("bot events are a sequence");
    for required in [
        "message.channels",
        "message.groups",
        "reaction_added",
        "message.mpim",
        "agent_session_stopped",
        "app_home_opened",
    ] {
        assert!(
            events.iter().any(|event| event.as_str() == Some(required)),
            "missing {required}"
        );
    }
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
fn gateway_check_refuses_unknown_recall_and_keeps_the_journal_migration() {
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
        config["routes"]["/slack/workspace-slack/dm"]["memory"] =
            json!({"mode": mode, "recall": recall});
        write_gateway_fixture(&path, &config.to_string());
        let output = gateway_check(&path, None);
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("unknown field `recall`"));
    }
    let mut config: serde_json::Value = serde_yaml::from_str(&read("gatewayd.yaml")).unwrap();
    config["sessions"]["journal"] = json!({"path":"journal"});
    write_gateway_fixture(&path, &config.to_string());
    let output = gateway_check(&path, None);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("sessions.memory.path"));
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
  local:
    kind: openaiCompatible
    endpoint: http://127.0.0.1:11434/v1
    model: "123"
    timeoutMs: 1000
    classes: [reasoning]
routes:
  /discord/chat/dm: {agent: conditional-writer}
  /discord/chat/channel: {agent: reviewer}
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

    // `check` never opens the store, so this starts the gateway, which opens it and then stops at
    // the absent broker.
    let mut document: serde_json::Value =
        serde_yaml::from_str(&std::fs::read_to_string(&config).expect("read fixture"))
            .expect("the sample is a mapping");
    document["transports"] = serde_json::json!([{
        "name": document["transports"][0]["name"],
        "kind": "fauxlack",
        "server": "acme",
        "bot": "udekopon",
    }]);
    document["routes"] = serde_json::json!({"/fauxlack/workspace-slack/dm":document["routes"]["/slack/workspace-slack/dm"]});
    document["fauxlack"] = serde_json::json!({
        "socketPath": temporary.path().join("fauxlack.sock"),
        "servers": [{
            "id": "acme",
            "users": [{"id": "udekopon", "name": "dekopon", "bot": true}],
        }],
    });
    document["models"]["hosted-reasoning"]["apiKeyEnv"] = serde_json::json!("PATH");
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
    config["routes"] = serde_json::json!({"/slack/workspace-slack/channel": config["routes"]["/slack/workspace-slack/dm"]});
    config["routes"]["/slack/workspace-slack/channel"]
        .as_object_mut()
        .unwrap()
        .extend(fragment);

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

#[test]
fn check_warns_once_unless_a_connection_folder_or_descendant_has_an_effective_agent() {
    use serde_json::{Value, json};

    let mut config: Value = serde_yaml::from_str(include_str!(
        "../../../../examples/standalone-gateways/fauxlack.yaml"
    ))
    .unwrap();
    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join("gatewayd.yaml");
    write_gateway_fixture(
        &temporary.path().join("catalog.yaml"),
        &read("dekopon.yaml").replace("conditional-writer", "reviewer"),
    );
    let warning = dekopon_gatewayd::FolderWarning::NobodyAnswered.to_string();
    for (routes, expected) in [
        (json!({}), 1),
        (json!({"/":{"agent":"reviewer"}}), 1),
        (json!({"/fauxlack/pretend":{"limits":{"maxSteps":5}}}), 1),
        (json!({"/":{"agent":"reviewer"}, "/fauxlack/pretend":{}}), 0),
        (
            json!({"/fauxlack/pretend/dm/alice":{"id":"dalice","agent":"reviewer"}}),
            0,
        ),
    ] {
        config["routes"] = routes;
        write_gateway_fixture(&path, &config.to_string());
        let output = gateway_check(&path, None);
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(output.status.success(), "{report}");
        let count = report["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|w| w.as_str() == Some(&warning))
            .count();
        assert_eq!(count, expected, "{}: {report}", config["routes"]);
    }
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
fn gateway_diff_reports_model_swaps_and_slack_token_env_restarts_in_directories() {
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
    let agent =
        read("gatewayd.yaml").replace("catalogPath: dekopon.yaml", "catalogPath: ../dekopon.yaml");
    let previous = previous.join("gateway.d");
    let proposed = proposed.join("gateway.d");
    write_gateway_fixture(&previous.join("gateway.yaml"), &agent);

    for (contents, status, expected) in [
        (
            agent.clone(),
            0,
            json!({"restart_required": [], "swap": []}),
        ),
        (
            agent.replace("model: qwen3", "model: qwen3-updated"),
            0,
            json!({"restart_required": [], "swap": ["models"]}),
        ),
        (
            agent.replace("seen: off", "seen: on"),
            0,
            json!({"restart_required": [], "swap": ["routes"]}),
        ),
        (
            agent.replace("DEKOPON_GATEWAYD_SLACK_APP_TOKEN", "ANOTHER_APP_TOKEN"),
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

#[test]
fn check_prints_each_route_warning_once_and_exits_successfully() {
    use serde_json::json;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("gatewayd.yaml");
    write_gateway_fixture(&root.path().join("dekopon.yaml"), &read("dekopon.yaml"));
    let mut config: serde_json::Value = serde_yaml::from_str(&read("gatewayd.yaml")).unwrap();
    config["routes"] =
        json!({"/slack/workspace-slack/channel": config["routes"]["/slack/workspace-slack/dm"]});
    let route = &mut config["routes"]["/slack/workspace-slack/channel"];
    route["limits"] = json!({"maxSteps":0,"maxCapabilityCalls":0,"maxDurationMs":0,"scriptTimeoutMs":0,"backgroundJobMaxRuntimeMs":0});
    route["memory"] = json!({"maxTurns":0,"idleTimeoutMs":0,"maxBytes":0,"hotTurns":0,"forgetAfterMs":0,
        "capture":{"maxItemBytes":0},"summaries":{"parts":[0],"maxInputBytes":0}});
    route["trigger"] = json!({"match":"^"});
    route["githubEvents"] = json!(["pull_request"]);
    write_gateway_fixture(&path, &config.to_string());
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"))
        .arg("check")
        .arg(&path)
        .env_clear()
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(output.status.success(), "{stdout}");
    let lines: Vec<_> = stdout
        .lines()
        .filter(|line| line.starts_with("warning\t/slack/workspace-slack/channel"))
        .collect();
    let keys = [
        "limits.maxSteps",
        "limits.maxCapabilityCalls",
        "limits.maxDurationMs",
        "limits.scriptTimeoutMs",
        "limits.backgroundJobMaxRuntimeMs",
        "memory.maxTurns",
        "memory.idleTimeoutMs",
        "memory.maxBytes",
        "memory.hotTurns",
        "memory.forgetAfterMs",
        "memory.capture.maxItemBytes",
        "memory.summaries.parts",
        "memory.summaries.maxInputBytes",
        "trigger.match",
        "githubEvents",
    ];
    assert_eq!(lines.len(), keys.len(), "{stdout}");
    for key in keys {
        assert_eq!(
            lines.iter().filter(|line| line.contains(key)).count(),
            1,
            "{stdout}"
        );
    }
}

#[test]
fn check_shows_inherited_values_and_their_sources_in_both_formats() {
    use serde_json::json;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("gatewayd.yaml");
    write_gateway_fixture(&root.path().join("dekopon.yaml"), &read("dekopon.yaml"));
    let mut config: serde_json::Value = serde_yaml::from_str(&read("gatewayd.yaml")).unwrap();
    let agent = config["routes"]["/slack/workspace-slack/dm"]["agent"].take();
    let folder = "/slack/workspace-slack/dm";
    let connection = "/slack/workspace-slack";
    let cleared = "/slack/workspace-slack/dm/cleared";
    let channel = "/slack/workspace-slack/channel";
    let group = "/slack/workspace-slack/group";
    let faux = "/fauxlack/pretend";
    let faux_dm = "/fauxlack/pretend/dm";
    let faux_channel = "/fauxlack/pretend/channel";
    let faux_group = "/fauxlack/pretend/group";
    let mut pretend: serde_json::Value = serde_yaml::from_str(include_str!(
        "../../../../examples/standalone-gateways/fauxlack.yaml"
    ))
    .unwrap();
    config["transports"]
        .as_array_mut()
        .unwrap()
        .push(pretend["transports"][0].take());
    config["fauxlack"] = pretend["fauxlack"].take();
    config["models"]["fast"] = config["models"]["local-reasoning"].clone();
    config["models"]["fast"]["classes"] = json!([]);
    config["models"]["fast"]["mount"] = json!(false);
    config["routes"] = json!({
        "/": {"agent":agent,"limits":{"maxSteps":42},"githubEvents":["pull_request"]},
        (connection): {"id":"ignored","models":["fast"],"menu":["local-reasoning","fast","local-reasoning","local-reasoning"]},
        (folder): {"models":["fast","fast"],"limits":{"maxDurationMs":9000}},
        (cleared): {"id":"uclear","menu":[]},
        (channel): {"menu":["local-reasoning"]},
        (group): {"menu":["local-reasoning"]},
        (faux): {"menu":["local-reasoning"]},
        (faux_dm): {},
        (faux_channel): {},
        (faux_group): {"menu":[]}
    });
    write_gateway_fixture(&path, &config.to_string());
    let json = gateway_check(&path, None);
    assert!(json.status.success());
    let report: serde_json::Value = serde_json::from_slice(&json.stdout).unwrap();
    let warnings = report["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| w.as_str().unwrap())
        .filter(|w| w.starts_with('/'))
        .collect::<Vec<_>>();
    assert_eq!(warnings.len(), 6, "{report}");
    assert!(warnings.contains(&r#"/slack/workspace-slack/dm: model "fast" is already mounted"#));
    assert!(
        warnings
            .iter()
            .any(|w| w.starts_with("/slack/workspace-slack sets id"))
    );
    assert!(
        warnings.iter().any(
            |w| w.starts_with("/slack/workspace-slack: menu repeats model \"local-reasoning\"")
        )
    );
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_dekopon-gatewayd"))
        .arg("check")
        .arg(&path)
        .env_clear()
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    let table_warnings: Vec<_> = stdout
        .lines()
        .filter_map(|line| line.strip_prefix("warning\t"))
        .filter(|line| line.starts_with('/'))
        .collect();
    assert_eq!(table_warnings, warnings);
    for source in [channel, group, faux] {
        let expected = format!(
            "{source} sets menu, which does nothing there: only threads in one-to-one Slack DMs offer the model picker"
        );
        assert!(warnings.contains(&expected.as_str()), "{report}");
    }
    for (folder, key, value, source) in [
        (folder, "limits.maxSteps", json!(42), "/"),
        (folder, "limits.maxDurationMs", json!(9000), folder),
        (
            folder,
            "menu",
            json!(["fast", "local-reasoning"]),
            connection,
        ),
        (cleared, "menu", json!([]), cleared),
        (channel, "menu", json!(["local-reasoning"]), channel),
        (group, "menu", json!(["local-reasoning"]), group),
        (faux, "menu", json!(["local-reasoning"]), faux),
        (faux_dm, "menu", json!(["local-reasoning"]), faux),
        (faux_channel, "menu", json!(["local-reasoning"]), faux),
        (faux_group, "menu", json!([]), faux_group),
        (folder, "models", json!("local-reasoning"), "/"),
        (cleared, "models", json!("fast"), connection),
        (folder, "models", json!("fast"), connection),
    ] {
        assert!(report["settings"].as_array().unwrap().contains(&json!({
            "folder":folder,"key":key,"value":value,"setBy":source
        })));
        let expected = format!("setting\t{folder}\t{key}\t{value}\t{source}");
        assert_eq!(
            stdout.lines().filter(|line| *line == expected).count(),
            1,
            "{stdout}"
        );
    }
}
