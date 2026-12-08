use std::{io::Read as _, net::TcpListener, thread};

use base64::{Engine as _, engine::general_purpose::STANDARD};

use super::{
    MapResolver, SecretSource, SourceError, crc32c,
    tests::{mock_json, resolver, write},
};

const ENDPOINT: &str = "endpoint is not an absolute URL";
const NO_HOST: &str = "endpoint has no host";
const SCHEME: &str = "endpoint must be credential-free HTTPS or explicit literal loopback HTTP";
const ABSOLUTE: &str = "path must be canonical absolute with no dot segments";
const TEXT: &str = "locator parts must be nonempty bounded text without controls";
const SEGMENT: &str = "locator part must be one non-dot path segment";
const COMPONENT: &str = "value must be one relative path component";
const LOGICAL: &str = "logical path is not canonical";
const TIMEOUT: &str = "timeout must be between 1 and 120000 milliseconds";

const SECURE_FILE: &str = "{ kind: secureFile, path: /run/value }";
const CHATGPT: &str = "{ kind: chatgptSubscription, authFile: /run/auth }";
const HTTP_ASSERTION: &str = r#"{ kind: httpAssertion, privateKey: /run/key, issuer: "https://broker.example", audience: "https://gateway.example", operation: agent.inspect }"#;
const GITHUB_APP: &str = "{ kind: githubApp, appId: 1, installationId: 2, privateKey: /run/key }";
const OAUTH2: &str = r#"{ kind: oauth2Refresh, recordPath: /run/record, tokenEndpoint: "https://auth.example/token", clientId: client }"#;
const PROJECTION: &str =
    "{ kind: kubernetesProjection, root: /run/projected, key: value, declaredOrigin: secret }";
const ONE_PASSWORD: &str = r#"{ kind: onePasswordConnect, endpoint: "https://op.example", tokenFile: /run/op, vault: v, item: i, field: f }"#;
const VAULT_KV1: &str = r#"{ kind: vaultKv1, endpoint: "https://vault.example", tokenFile: /run/vault, namespace: team, mount: secret, path: apps/api, key: value }"#;
const VAULT_KV2: &str = r#"{ kind: vaultKv2, endpoint: "https://vault.example", tokenFile: /run/vault, namespace: team, mount: secret, path: apps/api, key: value, version: 2 }"#;
const AWS_SECRETS: &str = r#"{ kind: awsSecretsManager, endpoint: "https://aws.example", region: us-east-1, credentialsFile: /run/aws, secretId: "arn:example", versionId: v1 }"#;
const AWS_SSM: &str = r#"{ kind: awsSsmParameter, endpoint: "https://aws.example", region: us-east-1, credentialsFile: /run/aws, name: /app/value, selector: CURRENT }"#;
const GCP: &str = r#"{ kind: gcpSecretManager, endpoint: "https://gcp.example", tokenFile: /run/gcp, project: p, location: us-central1, secret: app, version: latest }"#;
const AZURE: &str = r#"{ kind: azureKeyVault, vaultUrl: "https://vault.azure.net", tokenFile: /run/azure, secret: app, version: v1 }"#;
const TOKEN_REQUEST: &str = r#"{ kind: kubernetesTokenRequest, endpoint: "https://kubernetes.default.svc", bootstrapRoot: /run/kube, tokenKey: token, caKey: ca.crt, namespace: dekopon, serviceAccount: gylmar-vm, audience: vm-runner, expirationSeconds: 600 }"#;
const KUBERNETES_API: &str = r#"{ kind: kubernetesApi, endpoint: "https://kubernetes.default.svc", tokenFile: /run/kube, namespace: default, objectKind: secret, name: app, key: value }"#;

const BASES: [&str; 16] = [
    SECURE_FILE,
    CHATGPT,
    HTTP_ASSERTION,
    GITHUB_APP,
    OAUTH2,
    PROJECTION,
    ONE_PASSWORD,
    VAULT_KV1,
    VAULT_KV2,
    AWS_SECRETS,
    AWS_SSM,
    GCP,
    AZURE,
    TOKEN_REQUEST,
    KUBERNETES_API,
    r#"{ kind: kubernetesApi, endpoint: "https://kubernetes.default.svc", tokenFile: /run/kube, namespace: default, objectKind: configMap, name: app, key: value, acknowledgeNonSecretSource: true }"#,
];

fn changed(base: &str, change: &str) -> SecretSource {
    let mut source: serde_yaml::Mapping = serde_yaml::from_str(base).expect("base source");
    let change: serde_yaml::Mapping = serde_yaml::from_str(change).expect("source change");
    source.extend(change);
    serde_yaml::from_value(serde_yaml::Value::Mapping(source)).expect("source shape")
}

const FAULTS: &[(&str, &str, &str)] = &[
    (SECURE_FILE, "{ path: run/value }", ABSOLUTE),
    (CHATGPT, "{ authFile: /run/../auth }", ABSOLUTE),
    (HTTP_ASSERTION, "{ privateKey: key }", ABSOLUTE),
    (
        HTTP_ASSERTION,
        r#"{ issuer: "https://broker.example/" }"#,
        "HTTP assertion issuer and audience must be exact HTTPS origins",
    ),
    (
        HTTP_ASSERTION,
        r#"{ audience: "http://gateway.example" }"#,
        "HTTP assertion issuer and audience must be exact HTTPS origins",
    ),
    (
        HTTP_ASSERTION,
        r#"{ operation: "agent inspect" }"#,
        "invalid HTTP assertion operation",
    ),
    (
        HTTP_ASSERTION,
        r#"{ issuer: "https://broker.example/", operation: "" }"#,
        "HTTP assertion issuer and audience must be exact HTTPS origins",
    ),
    (
        HTTP_ASSERTION,
        r#"{ privateKey: key, issuer: "https://broker.example/" }"#,
        ABSOLUTE,
    ),
    (GITHUB_APP, "{ privateKey: key }", ABSOLUTE),
    (
        GITHUB_APP,
        "{ repositories: [] }",
        "an empty repositories or permissions downscope; omit it to keep the installation's full grant",
    ),
    (
        GITHUB_APP,
        "{ permissions: {} }",
        "an empty repositories or permissions downscope; omit it to keep the installation's full grant",
    ),
    (
        GITHUB_APP,
        "{ privateKey: key, repositories: [] }",
        ABSOLUTE,
    ),
    (OAUTH2, "{ recordPath: record }", ABSOLUTE),
    (OAUTH2, "{ seedPath: seed }", ABSOLUTE),
    (OAUTH2, "{ tokenEndpoint: not-a-url }", ENDPOINT),
    (OAUTH2, r#"{ tokenEndpoint: "unix:/run/socket" }"#, NO_HOST),
    (OAUTH2, r#"{ clientId: "" }"#, TEXT),
    (OAUTH2, "{ timeoutMs: 0 }", TIMEOUT),
    (
        OAUTH2,
        r#"{ seedPath: seed, tokenEndpoint: "http://auth.example" }"#,
        ABSOLUTE,
    ),
    (PROJECTION, "{ root: projected }", ABSOLUTE),
    (PROJECTION, "{ key: a/b }", COMPONENT),
    (
        PROJECTION,
        "{ declaredOrigin: configMap }",
        "ConfigMap projection requires acknowledgeNonSecretSource: true",
    ),
    (
        PROJECTION,
        "{ key: a/b, declaredOrigin: configMap }",
        COMPONENT,
    ),
    (ONE_PASSWORD, r#"{ endpoint: "http://op.example" }"#, SCHEME),
    (ONE_PASSWORD, "{ tokenFile: op }", ABSOLUTE),
    (ONE_PASSWORD, r#"{ vault: "" }"#, TEXT),
    (ONE_PASSWORD, r#"{ item: " i" }"#, TEXT),
    (ONE_PASSWORD, r#"{ field: "f\x01" }"#, TEXT),
    (ONE_PASSWORD, "{ timeoutMs: 120001 }", TIMEOUT),
    (
        VAULT_KV1,
        r#"{ endpoint: "https://user@vault.example" }"#,
        SCHEME,
    ),
    (VAULT_KV1, "{ tokenFile: /run/../vault }", ABSOLUTE),
    (VAULT_KV1, r#"{ mount: "" }"#, TEXT),
    (VAULT_KV1, r#"{ path: " apps" }"#, TEXT),
    (VAULT_KV1, r#"{ key: "" }"#, TEXT),
    (VAULT_KV1, "{ mount: a/b }", SEGMENT),
    (VAULT_KV1, "{ path: a/./b }", LOGICAL),
    (VAULT_KV1, r#"{ namespace: " team" }"#, TEXT),
    (VAULT_KV1, "{ timeoutMs: 0 }", TIMEOUT),
    (VAULT_KV1, r#"{ mount: a/b, key: "" }"#, TEXT),
    (VAULT_KV1, r#"{ path: a//b, namespace: "" }"#, LOGICAL),
    (
        VAULT_KV2,
        r#"{ endpoint: "https://vault.example?x=1" }"#,
        SCHEME,
    ),
    (VAULT_KV2, "{ tokenFile: vault }", ABSOLUTE),
    (VAULT_KV2, r#"{ mount: "" }"#, TEXT),
    (VAULT_KV2, r#"{ path: "" }"#, TEXT),
    (VAULT_KV2, r#"{ key: "\t" }"#, TEXT),
    (VAULT_KV2, r#"{ mount: ".." }"#, SEGMENT),
    (VAULT_KV2, "{ path: a//b }", LOGICAL),
    (
        VAULT_KV2,
        "{ version: 0 }",
        "Vault KV v2 version must be greater than zero",
    ),
    (VAULT_KV2, r#"{ namespace: "" }"#, TEXT),
    (VAULT_KV2, "{ timeoutMs: 0 }", TIMEOUT),
    (
        VAULT_KV2,
        r#"{ version: 0, namespace: "" }"#,
        "Vault KV v2 version must be greater than zero",
    ),
    (VAULT_KV2, "{ version: 0, path: a//b }", LOGICAL),
    (
        AWS_SECRETS,
        "{ versionStage: AWSCURRENT }",
        "AWS versionId and versionStage are mutually exclusive",
    ),
    (
        AWS_SECRETS,
        "{ versionStage: AWSCURRENT, endpoint: not-a-url }",
        "AWS versionId and versionStage are mutually exclusive",
    ),
    (AWS_SECRETS, "{ endpoint: not-a-url }", ENDPOINT),
    (AWS_SECRETS, "{ credentialsFile: aws }", ABSOLUTE),
    (AWS_SECRETS, r#"{ region: "" }"#, TEXT),
    (AWS_SECRETS, r#"{ secretId: "" }"#, TEXT),
    (AWS_SECRETS, "{ region: us/east }", SEGMENT),
    (AWS_SECRETS, r#"{ versionId: "" }"#, TEXT),
    (
        AWS_SECRETS,
        r#"{ versionId: null, versionStage: " x" }"#,
        TEXT,
    ),
    (AWS_SECRETS, "{ timeoutMs: 0 }", TIMEOUT),
    (AWS_SECRETS, r#"{ region: us/east, secretId: "" }"#, TEXT),
    (AWS_SSM, "{ endpoint: not-a-url }", ENDPOINT),
    (AWS_SSM, "{ credentialsFile: aws }", ABSOLUTE),
    (AWS_SSM, r#"{ region: "" }"#, TEXT),
    (AWS_SSM, r#"{ name: "" }"#, TEXT),
    (AWS_SSM, "{ region: us/east }", SEGMENT),
    (AWS_SSM, r#"{ selector: "" }"#, TEXT),
    (AWS_SSM, "{ timeoutMs: 0 }", TIMEOUT),
    (
        GCP,
        "{ endpoint: null }",
        "regional GCP secrets require an explicit regional endpoint",
    ),
    (
        GCP,
        r#"{ endpoint: null, project: "" }"#,
        "regional GCP secrets require an explicit regional endpoint",
    ),
    (GCP, "{ endpoint: not-a-url }", ENDPOINT),
    (GCP, "{ tokenFile: gcp }", ABSOLUTE),
    (GCP, r#"{ project: "" }"#, TEXT),
    (GCP, r#"{ secret: "" }"#, TEXT),
    (GCP, r#"{ version: "" }"#, TEXT),
    (GCP, "{ project: a/b }", SEGMENT),
    (GCP, "{ secret: a/b }", SEGMENT),
    (GCP, r#"{ version: ".." }"#, SEGMENT),
    (GCP, r#"{ location: " us" }"#, TEXT),
    (GCP, "{ location: us/central1 }", SEGMENT),
    (GCP, "{ timeoutMs: 0 }", TIMEOUT),
    (GCP, r#"{ project: a/b, version: "" }"#, TEXT),
    (AZURE, "{ vaultUrl: not-a-url }", ENDPOINT),
    (AZURE, "{ tokenFile: azure }", ABSOLUTE),
    (AZURE, r#"{ secret: "" }"#, TEXT),
    (AZURE, "{ secret: a/b }", SEGMENT),
    (AZURE, r#"{ version: " v" }"#, TEXT),
    (AZURE, "{ version: a/b }", SEGMENT),
    (AZURE, "{ timeoutMs: 0 }", TIMEOUT),
    (AZURE, r#"{ secret: a/b, version: " v" }"#, SEGMENT),
    (TOKEN_REQUEST, "{ caKey: ../ca.crt }", COMPONENT),
    (
        TOKEN_REQUEST,
        r#"{ endpoint: "http://127.0.0.1:443", bootstrapRoot: kube }"#,
        SCHEME,
    ),
    (
        TOKEN_REQUEST,
        "{ expirationSeconds: 599, namespace: ../other }",
        SEGMENT,
    ),
    (KUBERNETES_API, r#"{ endpoint: "http://10.0.0.1" }"#, SCHEME),
    (KUBERNETES_API, "{ tokenFile: kube }", ABSOLUTE),
    (KUBERNETES_API, r#"{ namespace: "" }"#, TEXT),
    (KUBERNETES_API, r#"{ name: " app" }"#, TEXT),
    (KUBERNETES_API, r#"{ key: "" }"#, TEXT),
    (KUBERNETES_API, "{ namespace: a/b }", SEGMENT),
    (KUBERNETES_API, r#"{ name: ".." }"#, SEGMENT),
    (KUBERNETES_API, "{ key: a/b }", SEGMENT),
    (
        KUBERNETES_API,
        "{ objectKind: configMap }",
        "ConfigMap source requires acknowledgeNonSecretSource: true",
    ),
    (KUBERNETES_API, "{ timeoutMs: 0 }", TIMEOUT),
    (
        KUBERNETES_API,
        "{ objectKind: configMap, key: a/b }",
        SEGMENT,
    ),
    (KUBERNETES_API, r#"{ key: a/b, name: "" }"#, TEXT),
];

#[test]
fn every_source_reports_its_first_fault_in_row_order() {
    for base in BASES {
        assert_eq!(changed(base, "{}").validate(), Ok(()), "{base}");
    }
    for (base, change, expected) in FAULTS {
        assert_eq!(
            changed(base, change).validate(),
            Err(*expected),
            "{base} with {change}"
        );
    }
}

async fn resolved(
    resolver: &MapResolver,
    client: &reqwest::Client,
    body: &str,
    source: impl FnOnce(String) -> SecretSource,
) -> Result<Vec<u8>, SourceError> {
    let (endpoint, _request, server) = mock_json(body);
    let result = resolver.resolve_source(&source(endpoint), client).await;
    server.join().expect("server");
    result
}

#[tokio::test]
async fn token_get_rows_refuse_bad_material() {
    let directory = tempfile::tempdir().expect("tempdir");
    let token = directory.path().join("token");
    write(&token, b"bootstrap-token\n").await;
    let (resolver, client) = resolver();
    let gcp = |endpoint| SecretSource::GcpSecretManager {
        endpoint: Some(endpoint),
        token_file: token.clone(),
        project: "project-1".to_owned(),
        location: None,
        secret: "api".to_owned(),
        version: "latest".to_owned(),
        timeout_ms: 5_000,
    };
    let reflected = STANDARD.encode(b"bootstrap-token");
    let reflected_crc = crc32c(b"bootstrap-token");

    let wrong_crc = r#"{"payload":{"data":"Z2NwLXZhbHVl","dataCrc32c":"1"}}"#;
    let result = resolved(&resolver, &client, wrong_crc, gcp).await;
    assert!(matches!(result, Err(SourceError::Integrity)), "{result:?}");

    let echo_wrong_crc = format!(
        r#"{{"payload":{{"data":"{reflected}","dataCrc32c":"{}"}}}}"#,
        reflected_crc ^ 1
    );
    let result = resolved(&resolver, &client, &echo_wrong_crc, gcp).await;
    assert!(matches!(result, Err(SourceError::Integrity)), "{result:?}");

    let echo = format!(r#"{{"payload":{{"data":"{reflected}","dataCrc32c":"{reflected_crc}"}}}}"#);
    let result = resolved(&resolver, &client, &echo, gcp).await;
    assert!(
        matches!(result, Err(SourceError::BootstrapReflected)),
        "{result:?}"
    );

    let duplicate =
        r#"{"fields":[{"id":"password","value":"one"},{"label":"password","value":"two"}]}"#;
    let result = resolved(&resolver, &client, duplicate, |endpoint| {
        SecretSource::OnePasswordConnect {
            endpoint,
            token_file: token.clone(),
            vault: "vault-id".to_owned(),
            item: "item-id".to_owned(),
            field: "password".to_owned(),
            timeout_ms: 5_000,
        }
    })
    .await;
    assert!(matches!(result, Err(SourceError::Malformed)), "{result:?}");

    let result = resolved(
        &resolver,
        &client,
        r#"{"value":"prefix-bootstrap-token"}"#,
        |vault_url| SecretSource::AzureKeyVault {
            vault_url,
            token_file: token.clone(),
            secret: "api".to_owned(),
            version: None,
            timeout_ms: 5_000,
        },
    )
    .await;
    assert!(
        matches!(result, Err(SourceError::BootstrapReflected)),
        "{result:?}"
    );
}

fn connect_recorder() -> (reqwest::Client, thread::JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind proxy");
    let proxy = format!("http://{}", listener.local_addr().expect("address"));
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let mut bytes = vec![0_u8; 4096];
        let read = stream.read(&mut bytes).expect("read CONNECT");
        bytes.truncate(read);
        let request = String::from_utf8(bytes).expect("CONNECT text");
        request.lines().next().unwrap_or_default().to_owned()
    });
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .proxy(reqwest::Proxy::https(proxy).expect("proxy"))
        .build()
        .expect("client");
    (client, handle)
}

#[tokio::test]
async fn default_endpoints_dial_the_vendor_hosts() {
    let directory = tempfile::tempdir().expect("tempdir");
    let token = directory.path().join("token");
    write(&token, b"bootstrap-token\n").await;
    let aws = directory.path().join("aws.yaml");
    write(
        &aws,
        b"accessKeyId: AKIDEXAMPLE\nsecretAccessKey: fixture-secret-key\n",
    )
    .await;
    let (resolver, _) = resolver();
    for (source, host) in [
        (
            SecretSource::GcpSecretManager {
                endpoint: None,
                token_file: token,
                project: "project-1".to_owned(),
                location: None,
                secret: "api".to_owned(),
                version: "latest".to_owned(),
                timeout_ms: 5_000,
            },
            "secretmanager.googleapis.com:443",
        ),
        (
            SecretSource::AwsSecretsManager {
                endpoint: None,
                region: "eu-west-3".to_owned(),
                credentials_file: aws.clone(),
                secret_id: "api".to_owned(),
                version_id: None,
                version_stage: None,
                timeout_ms: 5_000,
            },
            "secretsmanager.eu-west-3.amazonaws.com:443",
        ),
        (
            SecretSource::AwsSsmParameter {
                endpoint: None,
                region: "eu-west-3".to_owned(),
                credentials_file: aws.clone(),
                name: "/app/value".to_owned(),
                selector: None,
                timeout_ms: 5_000,
            },
            "ssm.eu-west-3.amazonaws.com:443",
        ),
    ] {
        let (client, proxy) = connect_recorder();
        let result = resolver.resolve_source(&source, &client).await;
        assert!(result.is_err(), "{host}");
        assert_eq!(
            proxy.join().expect("proxy"),
            format!("CONNECT {host} HTTP/1.1")
        );
    }
}
