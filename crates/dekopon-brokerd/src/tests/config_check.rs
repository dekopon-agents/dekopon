use super::*;

#[tokio::test]
async fn check_reports_a_fragment_collision_an_unknown_group_and_a_missing_field_together() {
    use crate::{BrokerdError, capabilities::CapabilityProblem};
    use dekopon_broker::PolicyBuildError;
    use dekopon_core::fragments::FragmentError;

    let uid = current_uid();
    let root = tempfile::tempdir().expect("create configuration fixture");
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).expect("create broker.d");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).expect("restrict broker.d");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm"))
        .expect("checked cli-probe component");
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_config(
        &directory.join("host.yaml"),
        &json!({
            "apiVersion": config::CONFIG_API_VERSION,
            "socketPath": "../run/broker.sock",
            "providers": ["../cli-probe.wasm"],
            "identities": [{
                "uid": uid,
                "principal": "gateway",
                "actor": {"type": "service", "principal": "gateway"},
                "attestor": {"namespaces": ["drn:slack:*:t0123abc:*"]}
            }],
            "principals": {"cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}}
        }),
    );
    write_config(
        &directory.join("probe.yaml"),
        &json!({
            "apiVersion": config::CONFIG_API_VERSION,
            "socketPath": "/elsewhere.sock",
            "capabilities": {"cli-probe": {"capabilities": {"cli-probe.upper": {}}}}
        }),
    );
    write_owner_only(
        &directory.join("probe.cedar"),
        format!(
            "{POLICIES}\n@id(\"strangers-upper\")\npermit(principal in Dekopon::Group::\"strangers\", \
             action == Dekopon::Action::\"cli-probe.upper\", resource);\n"
        )
        .as_bytes(),
    );

    let report = crate::check(&directory, None, None).await;

    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Config(config::ConfigError::Fragments(FragmentError::Conflicts { conflicts }))
            if conflicts.iter().any(|conflict| conflict.key == "socketPath")
    )));
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Policy { source: PolicyBuildError::UnknownGroup { group, .. }, .. }
            if group == "strangers"
    )));
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Capabilities { problems }
            if problems.iter().any(|problem| matches!(
                problem,
                CapabilityProblem::MissingField { field: "timeoutMs", .. }
            ))
    )));
}

#[tokio::test]
async fn check_keeps_going_past_a_collision_and_names_the_stage_it_could_not_run() {
    use crate::{BrokerdError, Stage, StartupWarning};
    use dekopon_core::fragments::FragmentError;

    let root = tempfile::tempdir().expect("create configuration fixture");
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).expect("create broker.d");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).expect("restrict broker.d");
    write_config(
        &directory.join("host.yaml"),
        &json!({
            "apiVersion": config::CONFIG_API_VERSION,
            "socketPath": "../run/broker.sock",
            "providerSet": {"lockPath": "../providers.lock.yaml", "storePath": "../store"}
        }),
    );
    write_config(
        &directory.join("other.yaml"),
        &json!({"apiVersion": config::CONFIG_API_VERSION, "socketPath": "/elsewhere.sock"}),
    );

    let report = crate::check(&directory, None, None).await;

    assert!(
        matches!(
            report.problems.as_slice(),
            [
                BrokerdError::Config(config::ConfigError::Fragments(
                    FragmentError::Conflicts { .. }
                )),
                BrokerdError::ProviderSetRequired,
            ]
        ),
        "{:?}",
        report.problems
    );
    assert!(report.warnings.iter().any(|warning| matches!(
        warning,
        StartupWarning::Skipped {
            stage: Stage::Providers
        }
    )));

    let materialized = crate::check(crate::CheckConfig::Materialized(&directory), None, None).await;
    assert!(matches!(
        materialized.problems.as_slice(),
        [
            BrokerdError::Config(config::ConfigError::Fragments(
                FragmentError::Conflicts { .. }
            )),
            BrokerdError::ProviderSetRequired,
            BrokerdError::CheckSkipped {
                stage: Stage::Providers
            },
        ]
    ));
    assert!(
        !materialized
            .warnings
            .iter()
            .any(|warning| matches!(warning, StartupWarning::Skipped { .. }))
    );
}

#[tokio::test]
async fn check_binds_no_socket_and_reports_the_digests_boot_serves() {
    use crate::StartupWarning;

    let directory = tempfile::tempdir().expect("create configuration fixture");
    let example = example_path("examples/conditional-write");
    let mut document = serde_yaml::from_str::<serde_json::Value>(
        &fs::read_to_string(example.join("broker.yaml")).expect("example broker.yaml"),
    )
    .expect("example decodes");
    let socket = directory.path().join("run/broker.sock");
    let secret_map = directory.path().join("secret-map.yaml");
    document["identities"][0]["uid"] = json!(current_uid());
    document["socketPath"] = json!(socket);
    document["secretMapPath"] = json!(secret_map);
    document["providers"] =
        json!([
            fs::canonicalize(example_path("examples/providers/http-probe-provider.wasm"))
                .expect("checked http-probe component")
        ]);
    let path = directory.path().join("broker.yaml");
    write_config(&path, &document);
    write_owner_only(
        &directory.path().join("policies.cedar"),
        &fs::read(example.join("policies.cedar")).expect("example policies"),
    );

    let unread = crate::check(&path, None, None).await;
    assert!(unread.problems.is_empty(), "{:?}", unread.problems);
    assert!(
        unread
            .warnings
            .iter()
            .any(|warning| matches!(warning, StartupWarning::CredentialsUnchecked))
    );
    let materialized = crate::check(crate::CheckConfig::Materialized(&path), None, None).await;
    assert!(matches!(
        materialized.problems.as_slice(),
        [
            crate::BrokerdError::Secrets(crate::SecretMapError::Read { path, .. }),
            crate::BrokerdError::CheckSkipped { stage: crate::Stage::Providers },
        ] if path == &secret_map
    ));
    assert!(
        !materialized
            .warnings
            .iter()
            .any(|warning| matches!(warning, StartupWarning::CredentialsUnchecked))
    );

    write_owner_only(
        &secret_map,
        fs::read_to_string(example.join("secret-map.yaml.example"))
            .expect("example secret map")
            .replace(
                "/home/you/.config/dekopon/api-token",
                &directory.path().join("api-token").display().to_string(),
            )
            .as_bytes(),
    );

    let report = crate::check(&path, None, None).await;

    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert!(
        !report
            .warnings
            .iter()
            .any(|warning| matches!(warning, StartupWarning::CredentialsUnchecked)),
        "{:?}",
        report.warnings
    );
    assert!(!socket.parent().expect("socket parent").exists());
    fs::create_dir(socket.parent().expect("socket parent")).expect("private socket parent");
    fs::set_permissions(
        socket.parent().expect("socket parent"),
        fs::Permissions::from_mode(0o700),
    )
    .expect("restrict socket parent");
    let (candidate, boot_report) = candidate_or_refusal(&path, crate::Mode::Boot).await;
    assert!(boot_report.problems.is_empty(), "{boot_report:?}");
    let candidate = candidate.expect("serving conditional-write configuration");
    assert_eq!(
        report.policy_digest.as_deref(),
        Some(candidate.ready.broker.policy_digest())
    );
    assert_eq!(
        report.identity_digest.as_deref(),
        Some(candidate.ready.identity_digest.as_str())
    );
}
