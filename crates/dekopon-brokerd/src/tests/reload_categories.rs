use super::*;

#[test]
fn broker_categories_refuse_resident_changes_and_allow_authority_references() {
    let original = serde_yaml::from_str::<serde_yaml::Mapping>(
        "socketPath: broker.sock\nsecretMapPath: a\nproviders: [provider.wasm]\n",
    )
    .unwrap();
    let active = config::ConfigSnapshot::from_mapping(&original);
    for (key, value, expected) in [
        ("socketPath", "elsewhere.sock", "socketPath"),
        (
            "providerSettings",
            "{cli-probe: {key: changed}}",
            "providerSettings",
        ),
        (
            "telemetry",
            "{endpoint: http://localhost:4318}",
            "telemetry",
        ),
        ("http", "{plaintextHosts: [localhost]}", "http"),
        ("serverLimits", "{maxConnections: 12}", "serverLimits"),
        (
            "assets",
            "{rootPath: different, maxInFlightBytes: 12}",
            "assets",
        ),
        ("storage", "{rootPath: different}", "storage"),
        ("chatMemory", "{continuityPolicy: relaxed}", "chatMemory"),
    ] {
        let mut edited = original.clone();
        edited.insert(
            serde_yaml::Value::String(key.to_owned()),
            serde_yaml::from_str::<serde_yaml::Value>(value).unwrap(),
        );
        let next = config::ConfigSnapshot::from_mapping(&edited);
        assert_eq!(active.restart_required(&next), [expected], "{key}");
    }
    for key in [
        "apiVersion",
        "providers",
        "providerSet",
        "compileOnLoad",
        "hostLimits",
        "brokerLimits",
    ] {
        let mut edited = original.clone();
        edited.insert(
            serde_yaml::Value::String(key.to_owned()),
            serde_yaml::Value::String("changed".to_owned()),
        );
        let next = config::ConfigSnapshot::from_mapping(&edited);
        assert_eq!(active.restart_required(&next), [key], "{key}");
    }
    for key in [
        "secretMapPath",
        "strict",
        "identities",
        "principals",
        "agents",
        "policiesPath",
        "capabilities",
    ] {
        let mut edited = original.clone();
        edited.insert(
            serde_yaml::Value::String(key.to_owned()),
            serde_yaml::Value::String("changed".to_owned()),
        );
        let next = config::ConfigSnapshot::from_mapping(&edited);
        assert!(active.restart_required(&next).is_empty(), "{key}");
    }
}

#[test]
fn an_unlisted_config_category_refuses_in_either_direction() {
    let original =
        serde_yaml::from_str::<serde_yaml::Mapping>("socketPath: broker.sock\n").unwrap();
    let mut edited = original.clone();
    edited.insert(
        serde_yaml::Value::String("futureEffectiveInput".to_owned()),
        serde_yaml::Value::String("value".to_owned()),
    );
    let active = config::ConfigSnapshot::from_mapping(&original);
    let proposed = config::ConfigSnapshot::from_mapping(&edited);
    assert_eq!(active.restart_required(&proposed), ["futureEffectiveInput"]);
    assert_eq!(proposed.restart_required(&active), ["futureEffectiveInput"]);
    edited.insert(
        serde_yaml::Value::String("futureEffectiveInput".to_owned()),
        serde_yaml::Value::Null,
    );
    let omitted = config::ConfigSnapshot::from_mapping(&edited);
    assert!(active.restart_required(&omitted).is_empty());
}

#[test]
fn activation_digest_excludes_arbitrary_provider_setting_values() {
    let original: serde_yaml::Mapping = serde_yaml::from_str(
        "providerSettings: {cli-probe: {private: sentinel-secret-one}}\npoliciesPath: policy.cedar\n"
    ).unwrap();
    let changed: serde_yaml::Mapping = serde_yaml::from_str(
        "providerSettings: {cli-probe: {private: sentinel-secret-two}}\npoliciesPath: policy.cedar\n"
    ).unwrap();
    let old = config::ConfigSnapshot::from_mapping(&original);
    let new = config::ConfigSnapshot::from_mapping(&changed);
    assert_eq!(old.digest().unwrap(), new.digest().unwrap());
    assert_eq!(old.restart_required(&new), ["providerSettings"]);
}

#[tokio::test]
async fn reload_refuses_resident_category_and_invalid_authority_without_replacing_active() {
    use crate::{BrokerdError, Mode};
    use dekopon_broker::PolicyBuildError;

    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = root.path().join("broker.yaml");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    let cedar = root.path().join("policies.cedar");
    write_owner_only(&cedar, POLICIES.as_bytes());
    let mut document = attested_document(current_uid());
    document["identities"].as_array_mut().unwrap().truncate(1);
    write_config(&path, &document);
    let (active, report) = candidate_or_refusal(&path, Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.expect("boot candidate");
    let digest = active.ready.broker.policy_digest().to_owned();

    document["serverLimits"] = json!({"maxConnections": 12});
    write_config(&path, &document);
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(problem,
        BrokerdError::RestartRequired { categories } if categories == &["serverLimits"])));

    document.as_object_mut().unwrap().remove("serverLimits");
    write_config(&path, &document);
    write_owner_only(&root.path().join("cli-probe.wasm"), b"not a component");
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(problem,
        BrokerdError::RestartRequired { categories } if categories == &["providers"])));
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);

    write_owner_only(&cedar, b"not cedar");
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Policy {
            source: PolicyBuildError::Parse { .. },
            ..
        }
    )));

    write_owner_only(&cedar, format!("{POLICIES}\n@id(\"unrecognized\") permit(principal in Dekopon::Group::\"strangers\", action, resource);\n").as_bytes());
    document["capabilities"]["cli-probe"]["constraints"] = json!({});
    write_config(&path, &document);
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(problem,
        BrokerdError::Policy { source: PolicyBuildError::UnknownGroup { group, .. }, .. } if group == "strangers")));
    assert!(report.problems.iter().any(|problem| matches!(problem,
        BrokerdError::Capabilities { problems } if problems.iter().any(|problem| matches!(problem,
            crate::capabilities::CapabilityProblem::MissingField { field: "timeoutMs", .. })) )));

    document["capabilities"] = probe_capabilities();
    document["identities"][0]["attestor"] = json!({"namespaces": []});
    write_config(&path, &document);
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Config(config::ConfigError::Attestor { .. })
    )));

    document["identities"][0]
        .as_object_mut()
        .unwrap()
        .remove("attestor");
    write_config(&path, &document);
    write_owner_only(
        &cedar,
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;
    let capture = dekopon_test_support::CaptureLayer::new();
    let (next, report) = candidate_or_refusal(&path, Mode::Reload(&active))
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(
        capture
            .events_where("dekopon_broker_host", &[("provider", "cli-probe")])
            .is_empty()
    );
    assert_ne!(next.unwrap().ready.broker.policy_digest(), digest);
}
