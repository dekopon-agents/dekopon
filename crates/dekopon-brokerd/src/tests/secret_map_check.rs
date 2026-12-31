use super::*;

#[tokio::test]
async fn check_distinguishes_an_unreadable_secret_map_from_an_unset_key() {
    let mut fixture = ResidentFixture::boot().await;
    let secret = "drn:secret:api/token";
    write_owner_only(&fixture.cedar, format!(
        r#"{POLICIES}
        @id("checkout-secret") permit(principal, action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"{secret}");"#
    ).as_bytes());
    let identity_digest = fixture.active.ready.identity_digest.clone();
    drop(fixture.active);
    for map in [Some("chart-mounted-secrets.yaml"), None] {
        match map {
            Some(path) => fixture.document["secretMapPath"] = json!(path),
            None => {
                fixture
                    .document
                    .as_object_mut()
                    .unwrap()
                    .remove("secretMapPath");
            }
        }
        write_config(&fixture.path, &fixture.document);
        let report = crate::check(&fixture.path, None, None).await;
        assert!(report.policy_digest.is_none());
        assert_eq!(
            report.identity_digest.as_deref(),
            Some(identity_digest.as_str())
        );
        match map {
            Some(_) => {
                assert!(report.problems.is_empty(), "{report:?}");
                assert!(report.warnings.iter().any(|warning| matches!(warning,
                    crate::StartupWarning::SecretRequired { policy, secret: required }
                        if policy == "checkout-secret" && required == secret)));
            }
            None => {
                let boot_report = candidate_or_refusal(&fixture.path, crate::Mode::Boot)
                    .await
                    .1;
                for report in [report, boot_report] {
                    assert!(
                        matches!(report.problems.as_slice(),
                        [crate::BrokerdError::Policy { source: dekopon_broker::PolicyBuildError::UnknownSecret { policy, secret: unknown }, .. }]
                            if policy == "checkout-secret" && unknown == secret),
                        "{report:?}"
                    );
                    assert!(!report.warnings.iter().any(|warning| matches!(
                        warning,
                        crate::StartupWarning::SecretRequired { .. }
                    )));
                }
            }
        }
    }
}

#[tokio::test]
async fn check_and_boot_have_equal_digests_for_private_map_names_absent_from_policy() {
    let fixture = ResidentFixture::boot_with(|root, document| {
        document["secretMapPath"] = json!("bindings.yaml");
        document["agents"]["chat-agent"]["credentials"]["cli-probe"] =
            json!(["drn:secret:api/token"]);
        document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
            "allowedHosts": ["api.example.test"], "allowedMethods": ["GET"],
            "maxRequests": 1, "maxRequestBytes": 1024, "maxResponseBytes": 1024
        });
        write_owner_only(&root.join("token"), b"private-map-equality-fixture");
        write_owner_only(&root.join("bindings.yaml"), format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:api/token\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [api.example.test]\n    bindings:\n      - id: api-token\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [api.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            root.join("token").display()
        ).as_bytes());
    }).await;
    let reads = crate::private_read_witness::TrackedRead::new(&fixture.root.path().join("token"));
    let report = crate::check(&fixture.path, None, None).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert_eq!(
        report.policy_digest.as_deref(),
        Some(fixture.active.ready.broker.policy_digest())
    );
    assert_eq!(
        report.identity_digest.as_deref(),
        Some(fixture.active.ready.identity_digest.as_str())
    );
    assert_eq!(reads.count(), 0, "check never opens the secret source");
}

#[tokio::test]
async fn materialized_check_reports_each_failed_secret_without_exposing_material() {
    use crate::{BrokerdError, SecretMapError};

    let mut fixture = ResidentFixture::boot_with(|_, document| {
        document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
            "allowedHosts": ["api.example.test"], "allowedMethods": ["GET"],
            "maxRequests": 1, "maxRequestBytes": 1024, "maxResponseBytes": 1024
        });
    })
    .await;
    let missing = fixture.root.path().join("missing-token");
    let projected = fixture.root.path().join("token.json");
    let key = fixture.root.path().join("app.pem");
    let map = fixture.root.path().join("secret-map.yaml");
    let sentinel = "fixture-secret-material";
    write_owner_only(&projected, sentinel.as_bytes());
    write_owner_only(&key, sentinel.as_bytes());

    let binding = |id| {
        json!({
            "id": id,
            "capabilities": ["cli-probe.upper"],
            "sink": "httpBearer",
            "allowedHosts": ["api.example.test"],
            "allowedMethods": ["GET"],
            "allowedPaths": [{"match": "exact", "path": "/v1/thing"}]
        })
    };
    write_config(
        &map,
        &json!({
            "apiVersion": "dekopon.dev/secret-map/v1alpha1",
            "mapRevision": "test",
            "secrets": [
                {
                    "drn": "drn:secret:api/missing",
                    "source": {"kind": "secureFile", "path": missing},
                    "destinations": ["api.example.test"],
                    "bindings": [binding("missing")]
                },
                {
                    "drn": "drn:secret:api/projected",
                    "source": {"kind": "secureFile", "path": projected},
                    "projection": {"format": "json", "pointer": "/token"},
                    "destinations": ["api.example.test"],
                    "bindings": [binding("projected")]
                },
                {
                    "drn": "drn:secret:github/app",
                    "source": {
                        "kind": "githubApp", "appId": 1, "installationId": 2, "privateKey": key
                    },
                    "destinations": ["api.example.test"],
                    "bindings": [binding("app")]
                }
            ]
        }),
    );
    fixture.document["secretMapPath"] = json!(map);
    fixture.document["agents"]["chat-agent"]["credentials"]["cli-probe"] = json!({
        "pick": ["drn:secret:api/missing", "drn:secret:api/projected", "drn:secret:github/app"]
    });
    write_config(&fixture.path, &fixture.document);

    let flagless = crate::check(&fixture.path, None, None).await;
    assert!(flagless.problems.is_empty(), "{flagless:?}");

    let report = crate::check(crate::CheckConfig::Materialized(&fixture.path), None, None).await;
    let expected = [
        ("drn:secret:api/missing", "secureFile", &missing),
        ("drn:secret:api/projected", "secureFile", &projected),
        ("drn:secret:github/app", "privateKey", &key),
    ];
    assert_eq!(report.problems.len(), expected.len(), "{report:?}");
    for (problem, (expected_drn, expected_field, expected_path)) in
        report.problems.iter().zip(expected)
    {
        let BrokerdError::Secrets(SecretMapError::Material {
            drn, field, path, ..
        }) = problem
        else {
            panic!("expected a material problem, got {problem:?}");
        };
        assert_eq!(
            (drn.as_str(), *field, path),
            (expected_drn, expected_field, expected_path)
        );
        assert!(!dekopon_core::error_chain(problem).contains(sentinel));
        assert!(!format!("{problem:?}").contains(sentinel));
    }
    assert!(report.policy_digest.is_some());
}

#[tokio::test]
async fn check_refuses_a_malformed_secret_map_and_passes_one_that_binds_the_listed_default() {
    use crate::{BrokerdError, Mode};
    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = root.path().join("broker.yaml");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_owner_only(&root.path().join("policies.cedar"), POLICIES.as_bytes());
    let mut document = attested_document(current_uid());
    document["identities"].as_array_mut().unwrap().truncate(1);
    write_config(&path, &document);
    let (active, report) = candidate_or_refusal(&path, Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.unwrap();
    write_owner_only(&root.path().join("bad-secrets.yaml"), b"not-a-secret-map");
    document["secretMapPath"] = json!("bad-secrets.yaml");
    write_config(&path, &document);
    let checked = crate::check(&path, None, None).await;
    assert!(
        matches!(checked.problems.as_slice(), [BrokerdError::Secrets(_)]),
        "{checked:?}"
    );
    for report in [
        candidate_or_refusal(&path, Mode::Boot).await.1,
        candidate_or_refusal(&path, Mode::Reload(&active)).await.1,
    ] {
        assert!(
            report
                .problems
                .iter()
                .any(|problem| matches!(problem, BrokerdError::Secrets(_)))
        );
    }

    write_owner_only(
        &root.path().join("valid-secrets.yaml"),
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:present\n    destinations: [api.example.com]\n    source: {{ kind: secureFile, path: {} }}\n    bindings:\n      - id: present\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [api.example.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            root.path().join("token").display()
        )
        .as_bytes(),
    );
    document["secretMapPath"] = json!("valid-secrets.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["api.example.com"], "allowedMethods": ["GET"],
        "maxRequests": 1, "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    document["agents"] =
        json!({"chat-agent": {"credentials": {"cli-probe": ["drn:secret:present"]}}});
    write_config(&path, &document);
    let checked = crate::check(&path, None, None).await;
    assert!(checked.problems.is_empty(), "{checked:?}");
}

#[tokio::test]
async fn check_refuses_an_empty_secret_map_with_the_problem_boot_reports() {
    use crate::{BrokerdError, Mode, SecretMapError};
    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = root.path().join("broker.yaml");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_owner_only(&root.path().join("policies.cedar"), POLICIES.as_bytes());
    write_owner_only(
        &root.path().join("secrets.yaml"),
        b"apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets: []\n",
    );
    let mut document = attested_document(current_uid());
    document["secretMapPath"] = json!("secrets.yaml");
    write_config(&path, &document);
    let report = crate::check(&path, None, None).await;
    let [BrokerdError::Secrets(SecretMapError::Validation { problems: checked })] =
        report.problems.as_slice()
    else {
        panic!("{report:?}");
    };
    let (_, booted) = candidate_or_refusal(&path, Mode::Boot).await;
    assert!(
        booted.problems.iter().any(|problem| matches!(problem,
            BrokerdError::Secrets(SecretMapError::Validation { problems }) if problems == checked)),
        "{booted:?}"
    );
}
