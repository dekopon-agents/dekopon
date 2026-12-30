use super::{
    DocumentFormat, Projection, SecretSource, load,
    test_support::{mock_json, resolver, uid, write},
};

#[test]
fn a_secret_file_that_cannot_be_opened_still_names_its_errno() {
    use std::{fs, os::unix::fs::OpenOptionsExt as _};

    use tracing_subscriber::{layer::SubscriberExt as _, registry};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime");
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("token");
    fs::write(&path, b"secret-bytes").expect("fixture file");
    let path = path.join("beneath");

    let expected = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)
        .expect_err("nothing opens beneath a regular file")
        .raw_os_error()
        .expect("an unreadable file fails with an errno");

    let capture = dekopon_test_support::CaptureLayer::workspace();
    let refused = tracing::subscriber::with_default(registry().with(capture.clone()), || {
        runtime
            .block_on(super::read_private_file(&path, uid(), 4096))
            .expect_err("an unreadable secret file is refused")
    });

    assert_eq!(refused.category(), "io", "{refused:?}");
    let records = capture.events_where(
        "dekopon_brokerd::secrets",
        &[("message", "secret.source.cause.classified")],
    );
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].field("cause_type"), Some("file-hygiene"));
    assert_eq!(records[0].field("error.check"), Some("io"));
    assert_eq!(
        records[0].field("error.errno"),
        Some(expected.to_string().as_str())
    );
    let events = capture.events_text();
    assert!(!events.contains("secret-bytes"), "{events}");
    assert!(!events.contains(&path.display().to_string()), "{events}");
}

#[test]
fn an_alias_bomb_source_document_is_refused_as_too_large() {
    assert!(matches!(
        super::source_yaml::<serde_yaml::Value>(crate::config::alias_bomb().as_bytes()),
        Err(super::SourceError::TooLarge)
    ));
}

#[tokio::test]
async fn secure_file_map_resolves_only_after_catalog_construction() {
    let directory = tempfile::tempdir().expect("tempdir");
    let secret = directory.path().join("secret");
    write(&secret, b"fixture-token").await;
    let map = directory.path().join("map.yaml");
    let document = format!(
        "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:api/token\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [api.example.test]\n    bindings:\n      - id: api-token\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [api.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
        secret.display()
    );
    write(&map, document.as_bytes()).await;
    let catalog = load(&map, uid()).await.expect("load map");
    assert_eq!(catalog.drns().count(), 1);
}

#[test]
fn only_the_final_newline_is_dropped_from_a_key() {
    let raw = Projection::default();
    let encoded = Projection {
        decode_base64: true,
        ..Projection::default()
    };
    for (document, projection, key) in [
        (&b"key"[..], &raw, &b"key"[..]),
        (b"key\n", &raw, b"key"),
        (b"key\r\n", &raw, b"key"),
        (b"key\n\n", &raw, b"key\n"),
        (b" key \n", &raw, b" key "),
        (b"a2V5Cg==\n", &encoded, b"key"),
    ] {
        assert_eq!(
            super::project(document.to_vec(), projection).expect("a key"),
            key
        );
    }
    assert!(matches!(
        super::project(b"\n".to_vec(), &raw),
        Err(super::SourceError::Empty)
    ));
}

#[tokio::test]
async fn aws_secret_reads_sign_the_body_and_session_headers() {
    use dekopon_test_support::{CaptureLayer, LoopbackServer};
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    use crate::{
        login_tests::aws::{ACCESS, SECRET, verify_post},
        test_tls::response,
    };

    let directory = tempfile::tempdir().expect("tempdir");
    let aws = directory.path().join("aws.yaml");
    write(
        &aws,
        format!(
            "accessKeyId: {ACCESS}\nsecretAccessKey: {SECRET}\nsessionToken: fixture-session\n"
        )
        .as_bytes(),
    )
    .await;
    let (resolver, client) = resolver();
    let server = LoopbackServer::sequence([
        response("200 OK", r#"{"SecretString":"aws-value"}"#),
        response("200 OK", r#"{"Parameter":{"Value":"ssm-value"}}"#),
    ]);
    for (source, service, target, expected) in [
        (
            SecretSource::AwsSecretsManager {
                endpoint: Some(server.url()),
                region: "us-east-1".to_owned(),
                credentials_file: aws.clone(),
                secret_id: "arn:aws:secretsmanager:us-east-1:123:secret:test".to_owned(),
                version_id: None,
                version_stage: Some("AWSCURRENT".to_owned()),
                timeout_ms: 5_000,
            },
            "secretsmanager",
            "secretsmanager.GetSecretValue",
            b"aws-value",
        ),
        (
            SecretSource::AwsSsmParameter {
                endpoint: Some(server.url()),
                region: "us-east-1".to_owned(),
                credentials_file: aws,
                name: "/prod/api/password".to_owned(),
                selector: Some("CURRENT".to_owned()),
                timeout_ms: 5_000,
            },
            "ssm",
            "AmazonSSM.GetParameter",
            b"ssm-value",
        ),
    ] {
        let capture = CaptureLayer::new();
        let value = resolver
            .resolve_source(&source, &client)
            .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
            .await
            .expect("AWS response");
        assert_eq!(value, expected);
        assert!(capture.events_where("aws_sigv4", &[]).is_empty());
        let request = server.request_text();
        let (head, body) = request.split_once("\r\n\r\n").unwrap();
        let mut lines = head.lines();
        assert_eq!(lines.next(), Some("POST / HTTP/1.1"));
        let headers = lines
            .map(|line| line.split_once(": ").unwrap())
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(headers["host"], server.authority());
        assert_eq!(headers["content-type"], "application/x-amz-json-1.1");
        assert_eq!(headers["x-amz-target"], target);
        assert!(headers["x-amz-security-token"] == "fixture-session");
        verify_post(
            &headers,
            body,
            ("/", ""),
            "content-type;host;x-amz-date;x-amz-security-token;x-amz-target",
            service,
            "us-east-1",
        );
    }
    server.join();
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
async fn remote_adapters_decode_their_native_response_shapes() {
    let directory = tempfile::tempdir().expect("tempdir");
    let token = directory.path().join("token");
    write(&token, b"bootstrap-token\n").await;
    let (resolver, client) = resolver();

    let (endpoint, request, server) =
        mock_json(r#"{"fields":[{"id":"password","label":"password","value":"op-value"}]}"#);
    let value = resolver
        .resolve_source(
            &SecretSource::OnePasswordConnect {
                endpoint,
                token_file: token.clone(),
                vault: "vault-id".to_owned(),
                item: "item-id".to_owned(),
                field: "password".to_owned(),
                timeout_ms: 5_000,
            },
            &client,
        )
        .await
        .expect("1Password response");
    assert_eq!(value, b"op-value");
    let request = request.recv().expect("request");
    assert!(
        request.starts_with("GET /v1/vaults/vault-id/items/item-id "),
        "{request}"
    );
    assert!(
        request.contains("authorization: Bearer bootstrap-token"),
        "{request}"
    );
    server.join().expect("server");

    let (endpoint, request, server) = mock_json(r#"{"data":{"data":{"password":"vault-value"}}}"#);
    let value = resolver
        .resolve_source(
            &SecretSource::VaultKv2 {
                endpoint,
                token_file: token.clone(),
                namespace: Some("tenant".to_owned()),
                mount: "secret".to_owned(),
                path: "apps/api".to_owned(),
                key: "password".to_owned(),
                version: Some(3),
                timeout_ms: 5_000,
            },
            &client,
        )
        .await
        .expect("Vault v2 response");
    assert_eq!(value, b"vault-value");
    let request = request.recv().expect("request");
    assert!(
        request.starts_with("GET /v1/secret/data/apps/api?version=3 "),
        "{request}"
    );
    assert!(
        request.contains("x-vault-token: bootstrap-token"),
        "{request}"
    );
    assert!(
        request
            .to_ascii_lowercase()
            .contains("x-vault-namespace: tenant"),
        "{request}"
    );
    server.join().expect("server");

    let (endpoint, request, server) = mock_json(r#"{"data":{"password":"vault1-value"}}"#);
    let value = resolver
        .resolve_source(
            &SecretSource::VaultKv1 {
                endpoint,
                token_file: token.clone(),
                namespace: None,
                mount: "secret".to_owned(),
                path: "apps/api".to_owned(),
                key: "password".to_owned(),
                timeout_ms: 5_000,
            },
            &client,
        )
        .await
        .expect("Vault v1 response");
    assert_eq!(value, b"vault1-value");
    let request = request.recv().expect("request");
    assert!(request.starts_with("GET /v1/secret/apps/api "), "{request}");
    assert!(
        request.contains("x-vault-token: bootstrap-token"),
        "{request}"
    );
    assert!(
        !request.to_ascii_lowercase().contains("x-vault-namespace"),
        "{request}"
    );
    server.join().expect("server");

    let (endpoint, request, server) =
        mock_json(r#"{"payload":{"data":"Z2NwLXZhbHVl","dataCrc32c":"1275512963"}}"#);
    let value = resolver
        .resolve_source(
            &SecretSource::GcpSecretManager {
                endpoint: Some(endpoint),
                token_file: token.clone(),
                project: "project-1".to_owned(),
                location: Some("us-central1".to_owned()),
                secret: "api".to_owned(),
                version: "latest".to_owned(),
                timeout_ms: 5_000,
            },
            &client,
        )
        .await
        .expect("GCP response");
    assert_eq!(value, b"gcp-value");
    let request = request.recv().expect("request");
    assert!(
        request.contains(
            "/projects/project-1/locations/us-central1/secrets/api/versions/latest:access"
        ),
        "{request}"
    );
    assert!(
        request.contains("authorization: Bearer bootstrap-token"),
        "{request}"
    );
    server.join().expect("server");

    let (endpoint, request, server) = mock_json(r#"{"value":"azure-value"}"#);
    let value = resolver
        .resolve_source(
            &SecretSource::AzureKeyVault {
                vault_url: endpoint,
                token_file: token.clone(),
                secret: "api".to_owned(),
                version: Some("version-1".to_owned()),
                timeout_ms: 5_000,
            },
            &client,
        )
        .await
        .expect("Azure response");
    assert_eq!(value, b"azure-value");
    let request = request.recv().expect("request");
    assert!(
        request.starts_with("GET /secrets/api/version-1?api-version=7.4 "),
        "{request}"
    );
    assert!(
        request.contains("authorization: Bearer bootstrap-token"),
        "{request}"
    );
    server.join().expect("server");

    let (endpoint, request, server) = mock_json(r#"{"data":{"password":"a3ViZS12YWx1ZQ=="}}"#);
    let value = resolver
        .resolve_source(
            &SecretSource::KubernetesApi {
                endpoint,
                token_file: token.clone(),
                namespace: "default".to_owned(),
                object_kind: super::KubernetesObjectKind::Secret,
                name: "api".to_owned(),
                key: "password".to_owned(),
                acknowledge_non_secret_source: false,
                timeout_ms: 5_000,
            },
            &client,
        )
        .await
        .expect("Kubernetes response");
    assert_eq!(value, b"kube-value");
    let request = request.recv().expect("request");
    assert!(
        request.starts_with("GET /api/v1/namespaces/default/secrets/api "),
        "{request}"
    );
    assert!(
        request.contains("authorization: Bearer bootstrap-token"),
        "{request}"
    );
    server.join().expect("server");

    for (body, expected) in [
        (
            r#"{"data":{"password":"config-text"}}"#,
            &b"config-text"[..],
        ),
        (
            r#"{"data":{},"binaryData":{"password":"Y29uZmlnLWJpbmFyeQ=="}}"#,
            &b"config-binary"[..],
        ),
    ] {
        let (endpoint, request, server) = mock_json(body);
        let value = resolver
            .resolve_source(
                &SecretSource::KubernetesApi {
                    endpoint,
                    token_file: token.clone(),
                    namespace: "default".to_owned(),
                    object_kind: super::KubernetesObjectKind::ConfigMap,
                    name: "api".to_owned(),
                    key: "password".to_owned(),
                    acknowledge_non_secret_source: true,
                    timeout_ms: 5_000,
                },
                &client,
            )
            .await
            .expect("ConfigMap response");
        assert_eq!(value, expected);
        let request = request.recv().expect("request");
        assert!(
            request.starts_with("GET /api/v1/namespaces/default/configmaps/api "),
            "{request}"
        );
        server.join().expect("server");
    }
}

#[test]
fn crc32c_matches_the_standard_check_vector() {
    assert_eq!(super::crc32c(b"123456789"), 0xe306_9283);
}

#[test]
fn backend_bootstrap_values_cannot_become_resolved_application_material() {
    let error = super::reject_bootstrap_reflection(
        b"prefix-bootstrap-token-suffix".to_vec(),
        &["bootstrap-token"],
    )
    .expect_err("bootstrap reflection refuses");
    assert_eq!(error.category(), "bootstrap-reflected");
}

#[test]
fn strict_document_projection_rejects_duplicate_json_and_yaml_keys() {
    for (format, bytes) in [
        (
            DocumentFormat::Json,
            br#"{"password":"one","password":"two"}"#.as_slice(),
        ),
        (
            DocumentFormat::Yaml,
            b"password: one\npassword: two\n".as_slice(),
        ),
        (
            DocumentFormat::Yaml,
            b"value: &shared one\npassword: *shared\n".as_slice(),
        ),
    ] {
        let error = super::project(
            bytes.to_vec(),
            &Projection {
                format,
                pointer: Some("/password".to_owned()),
                decode_base64: false,
            },
        )
        .expect_err("duplicate keys refuse");
        assert_eq!(error.category(), "malformed");
    }
}

#[tokio::test]
async fn service_account_token_projection_reads_one_atomic_writer_generation_per_resolution() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().expect("tempdir");
    let root = directory.path().join("projection");
    tokio::fs::create_dir(&root).await.expect("root");
    let first = b"eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJmaXh0dXJlLW9uZSJ9.c2lnbmF0dXJl";
    let second = b"eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJmaXh0dXJlLXR3byJ9.c2lnbmF0dXJl";
    for (generation, value) in [("..gen-one", first), ("..gen-two", second)] {
        let path = root.join(generation);
        tokio::fs::create_dir(&path).await.expect("generation");
        tokio::fs::write(path.join("token"), value)
            .await
            .expect("projected value");
    }
    symlink("..gen-one", root.join("..data")).expect("initial data link");
    symlink("..data/token", root.join("token")).expect("key link");
    let replacement = root.join("..data-next");
    let data_link = root.join("..data");
    let source = SecretSource::KubernetesProjection {
        root,
        key: "token".to_owned(),
        declared_origin: super::KubernetesProjectionOrigin::ServiceAccountToken,
        acknowledge_non_secret_source: false,
    };
    let (resolver, client) = resolver();
    assert_eq!(
        resolver
            .resolve_source(&source, &client)
            .await
            .expect("first snapshot"),
        first
    );
    symlink("..gen-two", &replacement).expect("replacement link");
    std::fs::rename(replacement, data_link).expect("atomic swap");
    assert_eq!(
        resolver
            .resolve_source(&source, &client)
            .await
            .expect("second snapshot"),
        second
    );
}
