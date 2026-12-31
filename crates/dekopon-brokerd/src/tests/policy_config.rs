use dekopon_core::ProviderId;

use super::*;

#[tokio::test]
async fn policy_and_constraint_configuration_is_resolved_and_owner_only() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let policies = directory.path().join("policies.cedar");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(&policies, POLICIES.as_bytes());

    let document = attested_document(uid);
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("a complete attested path resolves");
    assert_eq!(resolved.principals.len(), 1);
    assert_eq!(
        resolved.principals[&"cpetersen".parse().expect("principal")].subjects[0].canonical(),
        "drn:slack:user:t0123abc:u9xyz"
    );
    assert!(
        resolved.identities[1].attestor.is_some(),
        "the gateway keeps its owner-configured grant"
    );
    assert_eq!(
        resolved.policies_path.as_deref(),
        Some(
            fs::canonicalize(&policies)
                .expect("canonical policy fixture")
                .as_path()
        )
    );
    assert!(resolved.policies.contains("agent.prompt"));
    assert_eq!(
        resolved.capabilities[&"cli-probe".parse::<ProviderId>().expect("provider")]
            .capabilities
            .keys()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        ["cli-probe.upper"]
    );

    let mut orphaned = document.clone();
    orphaned
        .as_object_mut()
        .expect("config object")
        .remove("policiesPath");
    write_config(&path, &orphaned);
    let error = config::load(&path, uid)
        .await
        .expect_err("constraint sets without a policy file are a configuration mistake");
    assert!(matches!(error, config::ConfigError::MissingPoliciesPath));

    write_config(&path, &document);
    fs::set_permissions(&policies, fs::Permissions::from_mode(0o666))
        .expect("loosen policy fixture");
    let error = config::load(&path, uid)
        .await
        .expect_err("a group/world-writable policy file must fail closed");
    assert!(matches!(error, config::ConfigError::InsecureFile { .. }));
    fs::set_permissions(&policies, fs::Permissions::from_mode(0o600))
        .expect("restore policy fixture");

    let hard_link = directory.path().join("policies-hard-link.cedar");
    fs::hard_link(&policies, &hard_link).expect("create policy hard-link fixture");
    let error = config::load(&path, uid)
        .await
        .expect_err("a multiply linked policy file must fail closed");
    assert!(matches!(error, config::ConfigError::InsecureFile { .. }));
    fs::remove_file(&hard_link).expect("remove policy hard-link fixture");
    config::load(&path, uid)
        .await
        .expect("the restored policy file loads");

    let mut document = provider_config(uid, json!(["cli-probe.wasm"]));
    document["policiesPath"] = json!("policies.cedar");
    document["capabilities"] = probe_capabilities();
    write_config(&path, &document);
    let resolved = config::load(&path, uid).await.expect("strict config loads");
    let canonical_directory =
        fs::canonicalize(directory.path()).expect("canonical fixture directory");
    assert_eq!(
        resolved.socket_path,
        canonical_directory.join("broker.sock")
    );
    assert_eq!(
        resolved.providers,
        [canonical_directory.join("cli-probe.wasm")]
    );

    let mut conflicting = document.clone();
    conflicting["policiesPath"] = json!("broker.yaml");
    write_config(&path, &conflicting);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::ConflictingPaths)
    ));

    let mut invalid = document;
    invalid["principal"] = json!("payload-forgery");
    fs::write(
        &path,
        serde_json::to_vec(&invalid).expect("invalid fixture serializes"),
    )
    .expect("replace config fixture");
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::Decode {
            line: Some(1),
            column: Some(_),
            ..
        })
    ));
}

#[tokio::test]
async fn check_and_boot_refuse_request_shapes_from_the_same_policy_file() {
    use crate::{BrokerdError, Mode};
    use dekopon_broker::PolicyBuildError;

    let root = tempfile::tempdir().expect("create configuration fixture");
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))
        .expect("private configuration directory");
    let config_path = root.path().join("broker.yaml");
    let mut document = attested_document(current_uid());
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm"))
        .expect("checked cli-probe component");
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_owner_only(
        &root.path().join("policies.cedar"),
        br#"@id("request-permit") permit(principal, action, resource)
            when { context.request.method == "POST" };
            @id("request-forbid") forbid(principal, action, resource)
            when { context.request has body };"#,
    );
    for strict in [true, false] {
        document["strict"] = json!(strict);
        write_config(&config_path, &document);
        for report in [
            crate::check(&config_path, None, None).await,
            candidate_or_refusal(&config_path, Mode::Boot).await.1,
        ] {
            assert!(
                report.problems.iter().any(|problem| matches!(
                    problem,
                    BrokerdError::Policy {
                        source: PolicyBuildError::InvalidRequestShapes { policies },
                        ..
                    } if policies == &["request-forbid", "request-permit"]
                )),
                "{report:?}"
            );
        }
    }
}

#[tokio::test]
async fn check_names_the_command_and_the_original_constraint_line_in_files_and_fragments() {
    use crate::{BrokerdError, capabilities::CapabilityProblem};
    use dekopon_broker::PolicyConstraintProblem;

    let fixture = WorkflowFixture::new();
    let root = fixture._root.path();
    let settings = r#"capabilities:
  cli-probe:
    constraints:
      timeoutMs: 0
    capabilities:
      cli-probe.reverse: {constraints: {timeoutMs: 500}}
      cli-probe.upper:
        constraints:
          secretUse:
            secret: drn:secret:example/login
            sink: httpBearer
            allowedHosts: []
            allowedMethods: []
            allowedPaths: []
            maxInjections: 1
            bindingId: login
"#;
    let mut host = attested_document(current_uid());
    host.as_object_mut()
        .expect("fixture config")
        .remove("capabilities");
    let single = format!(
        "{settings}{}",
        serde_yaml::to_string(&host).expect("fixture config")
    );
    write_owner_only(&fixture.config, single.as_bytes());
    write_owner_only(&root.join("policies.cedar"), POLICIES.as_bytes());
    let dir = root.join("broker.d");
    fs::create_dir(&dir).expect("private fixture directory");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
        .expect("private fixture directory");
    host.as_object_mut()
        .expect("fixture config")
        .remove("policiesPath");
    host["providers"] = json!(["../cli-probe.wasm"]);
    write_config(&dir.join("host.yaml"), &host);
    let fragment = dir.join("limits.yaml");
    write_owner_only(&fragment, format!("# limits\n{settings}").as_bytes());
    write_owner_only(&dir.join("policy.cedar"), POLICIES.as_bytes());

    for (path, source, offset) in [(&fixture.config, &fixture.config, 0), (&dir, &fragment, 1)] {
        let report = crate::check(path, None, None).await;
        let [BrokerdError::Capabilities { problems }] = report.problems.as_slice() else {
            panic!("{report:?}");
        };
        assert_eq!(
            *problems,
            [
                (PolicyConstraintProblem::ZeroTimeout, 4),
                (PolicyConstraintProblem::SecretUse, 9),
            ]
            .map(
                |(problem, line)| CapabilityProblem::InvalidPolicyConstraints {
                    capability: "cli-probe.upper".parse().expect("fixture capability"),
                    problem,
                    file: source.clone(),
                    line: Some(line + offset)
                }
            )
        );
    }
}

#[tokio::test]
async fn non_strict_check_refuses_undeclared_capabilities_but_warns_for_unloaded_providers() {
    use crate::{BrokerdError, StartupWarning, capabilities::CapabilityProblem};

    let root = tempfile::tempdir().expect("create configuration fixture");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm"))
        .expect("checked cli-probe component");
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_owner_only(&root.path().join("policies.cedar"), POLICIES.as_bytes());
    let mut document = attested_document(current_uid());
    document["strict"] = json!(false);
    document["capabilities"]["cli-probe"]["capabilities"]["cli-probe.nonexistent"] = json!({});
    document["capabilities"]["absent"] = json!({"capabilities": {}});
    let config = root.path().join("broker.yaml");
    write_config(&config, &document);
    let report = crate::check(&config, None, None).await;
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Capabilities { problems } if problems.iter().any(|problem| matches!(
            problem, CapabilityProblem::UnknownCapability { provider, capability }
                if provider.as_str() == "cli-probe" && capability.as_str() == "cli-probe.nonexistent"
        ))
    )), "{report:?}");
    assert!(
        report.warnings.iter().any(|warning| matches!(
            warning,
            StartupWarning::UnloadedCapability(CapabilityProblem::UnknownProvider { provider })
                if provider.as_str() == "absent"
        )),
        "{report:?}"
    );
}

#[tokio::test]
async fn check_passes_the_conditional_write_example_in_place() {
    let report = crate::check(
        example_path("examples/conditional-write/broker.yaml"),
        None,
        None,
    )
    .await;
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| matches!(warning, crate::StartupWarning::CredentialsUnchecked)),
        "the copied secret map is not in the checkout: {report:?}"
    );
    assert!(report.identity_digest.is_some());
    assert!(
        report.problems.is_empty(),
        "{:?}",
        report
            .problems
            .iter()
            .map(|problem| dekopon_core::error_chain(problem))
            .collect::<Vec<_>>()
    );
}
