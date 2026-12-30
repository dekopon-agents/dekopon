use std::os::unix::fs::PermissionsExt as _;

use super::{
    SecretMapError, SecretSource, load,
    test_support::{uid, write},
};

#[test]
fn private_map_camel_case_contract_decodes_every_current_source_variant() {
    let yaml = r#"
apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: all-sources
secrets:
  - { drn: drn:secret:file/value, source: { kind: secureFile, path: /run/value }, bindings: [] }
  - drn: drn:secret:projection/value
    source: { kind: kubernetesProjection, root: /run/projected, key: value, declaredOrigin: configMap, acknowledgeNonSecretSource: true }
    bindings: []
  - drn: drn:secret:op/value
    source: { kind: onePasswordConnect, endpoint: https://op.example, tokenFile: /run/op, vault: v, item: i, field: f, timeoutMs: 1000 }
    bindings: []
  - drn: drn:secret:vault1/value
    source: { kind: vaultKv1, endpoint: https://vault.example, tokenFile: /run/vault, mount: secret, path: app, key: value }
    bindings: []
  - drn: drn:secret:vault2/value
    source: { kind: vaultKv2, endpoint: https://vault.example, tokenFile: /run/vault, namespace: team, mount: secret, path: app, key: value, version: 2 }
    bindings: []
  - drn: drn:secret:aws/value
    source: { kind: awsSecretsManager, region: us-east-1, credentialsFile: /run/aws, secretId: arn:example, versionStage: AWSCURRENT }
    bindings: []
  - drn: drn:secret:ssm/value
    source: { kind: awsSsmParameter, region: us-east-1, credentialsFile: /run/aws, name: /app/value, selector: CURRENT }
    bindings: []
  - drn: drn:secret:gcp/value
    source: { kind: gcpSecretManager, endpoint: https://secretmanager.googleapis.com, tokenFile: /run/gcp, project: p, location: us-central1, secret: app, version: latest }
    bindings: []
  - drn: drn:secret:azure/value
    source: { kind: azureKeyVault, vaultUrl: https://vault.azure.net, tokenFile: /run/azure, secret: app, version: v1 }
    bindings: []
  - drn: drn:secret:token-request/value
    source: { kind: kubernetesTokenRequest, endpoint: https://kubernetes.default.svc, bootstrapRoot: /run/kube, tokenKey: token, caKey: ca.crt, namespace: dekopon, serviceAccount: gylmar-vm, audience: vm-runner, expirationSeconds: 600 }
    bindings: []
  - drn: drn:secret:kube/value
    source: { kind: kubernetesApi, endpoint: https://kubernetes.default.svc, tokenFile: /run/kube, namespace: default, objectKind: configMap, name: app, key: value, acknowledgeNonSecretSource: true }
    bindings: []
"#;
    let parsed = serde_yaml::from_str::<super::SecretMapFile>(yaml)
        .expect("documented camelCase source fields decode");
    assert_eq!(parsed.secrets.len(), 11);
}

#[test]
fn service_account_token_origin_parses_without_non_secret_acknowledgement() {
    let source: SecretSource = serde_yaml::from_str(
        "kind: kubernetesProjection\nroot: /run/projected\nkey: token\ndeclaredOrigin: serviceAccountToken\n",
    )
    .expect("projected token source");
    assert!(matches!(
        &source,
        SecretSource::KubernetesProjection {
            declared_origin: super::KubernetesProjectionOrigin::ServiceAccountToken,
            acknowledge_non_secret_source: false,
            ..
        }
    ));
    assert!(source.validate().is_ok());
}

#[tokio::test]
async fn config_map_projection_requires_non_secret_acknowledgement() {
    let yaml = r#"
apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: test
secrets:
  - drn: drn:secret:projection/value
    source: { kind: kubernetesProjection, root: /run/projected, key: value, declaredOrigin: configMap }
    destinations: [api.example.test]
    bindings:
      - id: api-token
        capabilities: [http-probe.fetch]
        sink: httpBearer
        allowedHosts: [api.example.test]
        allowedMethods: [GET]
        allowedPaths: [{ match: exact, path: /v1/thing }]
"#;
    let mut map: super::SecretMapFile = serde_yaml::from_str(yaml).expect("projection map");
    let path = std::path::Path::new("/run/map.yaml");
    assert!(matches!(
        super::validate_map(map.clone(), path, uid()).await,
        Err(SecretMapError::Validation { .. })
    ));
    let Some(SecretSource::KubernetesProjection {
        acknowledge_non_secret_source,
        ..
    }) = &mut map.secrets[0].source
    else {
        panic!("projection fixture");
    };
    *acknowledge_non_secret_source = true;
    assert!(super::validate_map(map, path, uid()).await.is_ok());
}

#[tokio::test]
async fn an_alias_bomb_secret_map_is_refused_as_expansion() {
    let directory = tempfile::tempdir().expect("tempdir");
    let map = directory.path().join("map.yaml");
    write(&map, crate::config::alias_bomb().as_bytes()).await;
    assert!(matches!(
        load(&map, uid()).await,
        Err(SecretMapError::Expansion { path, .. }) if path.ends_with("map.yaml")
    ));
}

#[tokio::test]
async fn a_templated_source_does_not_hide_another_entrys_mistake() {
    let directory = tempfile::tempdir().expect("tempdir");
    let map = directory.path().join("map.yaml");
    let document = |appended: &str| {
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:example/app\n    source: {{ kind: githubApp, appId: \"{{{{ .app }}}}\", installationId: 1, privateKey: /absent }}\n    destinations: [api.example.test]\n    bindings:\n      - id: app\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [api.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n{appended}"
        )
    };
    write(&map, document("").as_bytes()).await;
    super::load_shapes(&map, uid(), None, &mut Vec::new())
        .await
        .expect("a templated source passes check");
    let other =
        "  - drn: drn:secret:example/other\n    source: { kind: secureFile, path: /absent }\n";
    write(&map, document(other).as_bytes()).await;
    let Err(SecretMapError::Validation { problems }) =
        super::load_shapes(&map, uid(), None, &mut Vec::new()).await
    else {
        panic!("expected missing destinations and bindings")
    };
    assert_eq!(problems.len(), 2, "{problems:?}");
    for field in ["destinations", "binding"] {
        assert!(problems.iter().any(|issue| issue.starts_with("drn:secret:example/other") && issue.contains(field)));
    }
}

#[tokio::test]
async fn load_shapes_refuses_every_entry_count_serve_refuses() {
    let directory = tempfile::tempdir().expect("tempdir");
    let map = directory.path().join("map.yaml");
    let document = |count: usize| {
        let secrets = (0..count)
            .map(|index| {
                serde_json::json!({
                    "drn": format!("drn:secret:api/token-{index}"),
                    "source": {"kind": "secureFile", "path": format!("/run/token-{index}")},
                    "destinations": ["api.example.test"],
                    "bindings": [{
                        "id": format!("token-{index}"),
                        "capabilities": ["http-probe.fetch"],
                        "sink": "httpBearer",
                        "allowedHosts": ["api.example.test"],
                        "allowedMethods": ["GET"],
                        "allowedPaths": [{"match": "exact", "path": "/v1/thing"}]
                    }]
                })
            })
            .collect::<Vec<_>>();
        serde_json::to_vec(&serde_json::json!({
            "apiVersion": "dekopon.dev/secret-map/v1alpha1",
            "mapRevision": "test",
            "secrets": secrets
        }))
        .expect("map serializes")
    };
    for count in [0, super::HARD_MAX_SECRETS + 1] {
        write(&map, &document(count)).await;
        let Err(SecretMapError::Validation { problems: checked }) =
            super::load_shapes(&map, uid(), None, &mut Vec::new()).await
        else {
            panic!("check accepts {count} entries");
        };
        let Err(SecretMapError::Validation { problems: served }) =
            super::load_with_bytes(&map, uid()).await
        else {
            panic!("serve accepts {count} entries");
        };
        assert_eq!(checked, served);
    }
    write(&map, &document(super::HARD_MAX_SECRETS)).await;
    super::load_shapes(&map, uid(), None, &mut Vec::new())
        .await
        .expect("the largest map serve accepts passes check");
}

#[tokio::test]
async fn the_retired_assertion_source_names_the_new_binding() {
    let directory = tempfile::tempdir().unwrap();
    let map = directory.path().join("map.yaml");
    write(
        &map,
        br"apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: test
secrets:
  - drn: drn:secret:gateway/assertion
    source: {kind: httpAssertion}
    bindings: []
",
    )
    .await;
    let Err(SecretMapError::SignedJwtValidation { jwt_problems, .. }) = load(&map, uid()).await
    else {
        panic!("expected replacement diagnostic")
    };
    assert!(matches!(
        jwt_problems.as_slice(),
        [super::SignedJwtProblem {
            source: super::SignedJwtConfigError::AssertionRemoved,
            ..
        }]
    ));
}

#[tokio::test]
async fn map_and_backend_bootstrap_files_cannot_become_agent_selected_material() {
    let directory = tempfile::tempdir().expect("tempdir");
    let map = directory.path().join("map.yaml");
    let token = directory.path().join("bootstrap-token");
    write(&token, b"bootstrap").await;
    let document = format!(
        "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:map/value\n    source: {{ kind: secureFile, path: {} }}\n    bindings: []\n  - drn: drn:secret:bootstrap/value\n    source: {{ kind: secureFile, path: {} }}\n    bindings: []\n  - drn: drn:secret:remote/value\n    source:\n      kind: onePasswordConnect\n      endpoint: https://connect.example.test\n      tokenFile: {}\n      vault: vault\n      item: item\n      field: password\n    bindings: []\n",
        map.display(),
        token.display(),
        token.display()
    );
    write(&map, document.as_bytes()).await;
    let error = super::load(&map, uid())
        .await
        .expect_err("collisions refuse");
    let SecretMapError::Validation { problems } = error else {
        panic!("unexpected: {error:?}");
    };
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("map cannot be used")),
        "{problems:?}"
    );
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("bootstrap credential")),
        "{problems:?}"
    );
}

#[tokio::test]
async fn projected_map_loads_while_projected_credential_is_refused() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().expect("tempdir");
    let root = directory.path().join(".@live");
    let generation = root.join("..generation");
    tokio::fs::create_dir_all(&generation)
        .await
        .expect("generation");
    let material = directory.path().join("value");
    write(&material, b"fixture").await;
    let map = generation.join("secret-map.yaml");
    write(
        &map,
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: projected\nsecrets:\n  - drn: drn:secret:file/value\n    destinations: [example.com]\n    source: {{ kind: secureFile, path: {} }}\n    bindings:\n      - id: file\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [example.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1 }}]\n",
            material.display()
        )
        .as_bytes(),
    )
    .await;
    tokio::fs::set_permissions(&map, std::fs::Permissions::from_mode(0o444))
        .await
        .expect("projection mode");
    write(&generation.join("token"), b"fixture").await;
    symlink("..generation", root.join("..data")).expect("generation link");
    symlink("..data/secret-map.yaml", root.join("secret-map.yaml")).expect("map link");
    symlink("..data/token", root.join("token")).expect("credential link");
    let alias = directory.path().join("secret-map.yaml");
    symlink(".@live/secret-map.yaml", &alias).expect("chart path");

    let owner = uid();
    let loaded = super::load_with_bytes_resolving(&alias, owner, |path, owner| {
        dekopon_core::projection::Projection::verify(path, owner, true)
    })
    .await
    .expect("map loads through the projection");
    assert_eq!(loaded.catalog.drns().count(), 1);
    assert!(matches!(
        super::read_private_file(&root.join("token"), owner, 4096).await,
        Err(super::SourceError::File(
            super::FileHygieneError::NotRegular { .. }
        ))
    ));
}

#[tokio::test]
async fn private_map_rejects_symlinks_and_group_readability() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().expect("tempdir");
    let target = directory.path().join("map.yaml");
    write(
        &target,
        b"apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets: []\n",
    )
    .await;
    let link = directory.path().join("link.yaml");
    symlink(&target, &link).expect("symlink");
    assert!(super::load(&link, uid()).await.is_err());
    tokio::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640))
        .await
        .expect("chmod");
    assert!(super::load(&target, uid()).await.is_err());
}

#[tokio::test]
async fn validation_reports_multiple_conflicts_together() {
    let directory = tempfile::tempdir().expect("tempdir");
    let map = directory.path().join("map.yaml");
    let document = "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: ''\nsecrets:\n  - drn: drn:secret:a/value\n    source: { kind: secureFile, path: relative }\n    bindings: []\n  - drn: drn:secret:a/value\n    source: { kind: secureFile, path: also-relative }\n    bindings: []\n";
    write(&map, document.as_bytes()).await;
    let error = load(&map, uid()).await.expect_err("conflicts refuse");
    let SecretMapError::Validation { problems } = error else {
        panic!("unexpected error: {error:?}");
    };
    assert!(problems.len() >= 4, "{problems:?}");
}
