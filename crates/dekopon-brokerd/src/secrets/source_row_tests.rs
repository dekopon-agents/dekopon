use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read as _,
    net::{SocketAddr, TcpListener},
    path::Path,
    sync::Arc,
    thread,
    time::Duration,
};

use crate::secrets::signed_jwt_tests::{KEY, published};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use dekopon_broker_protocol::gateway_control::jwks::{Location, PublishedKeys};
use dekopon_broker_protocol::{
    ChatTransportKind, Conversation, ConversationKind,
    gateway_control::{RequestBody, Scope, Verifier},
};
use dekopon_capability::{HttpConstraints, SecretUseGrant};
use dekopon_http_host::{
    AssertionIssuer, AssertionScope, BoundCredential, BufferedHttpClient, ErrorCode, Header,
    HttpHostCeilings, LoopbackHttpsPin, Request,
};
use sha2::{Digest as _, Sha256};

use super::{
    MapResolver, Minted, SecretMapError, SecretMapFile, SecretSource, SourceError, crc32c, load,
    load_with_bytes,
    test_support::{mock_json, resolver, write},
};
use crate::test_tls::{TestTls, TokenApi, response};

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

const BASES: [&str; 15] = [
    SECURE_FILE,
    CHATGPT,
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
fn mounted_files_check_keeps_literal_paths_in_templated_sources() {
    use super::SourceShape;

    for (base, field, expected) in [
        (GITHUB_APP, "appId", "/run/key"),
        (ONE_PASSWORD, "timeoutMs", "/run/op"),
        (VAULT_KV1, "timeoutMs", "/run/vault"),
        (VAULT_KV2, "version", "/run/vault"),
        (AWS_SECRETS, "timeoutMs", "/run/aws"),
        (AWS_SSM, "timeoutMs", "/run/aws"),
        (GCP, "timeoutMs", "/run/gcp"),
        (AZURE, "timeoutMs", "/run/azure"),
        (KUBERNETES_API, "timeoutMs", "/run/kube"),
        (OAUTH2, "timeoutMs", "/run/seed"),
    ] {
        let mut source: serde_yaml::Value = serde_yaml::from_str(base).unwrap();
        if base == OAUTH2 {
            source["seedPath"] = "/run/seed".into();
        }
        let resolved: SourceShape = serde_yaml::from_value(source.clone()).unwrap();
        source[field] = "{{ .number }}".into();
        let template: SourceShape = serde_yaml::from_value(source).unwrap();
        assert_eq!(
            resolved.login_file().map(|(_, path)| path),
            Some(Path::new(expected)),
            "{base}"
        );
        assert_eq!(template.login_file(), resolved.login_file(), "{base}");
    }
    let chatgpt: SourceShape = serde_yaml::from_str(CHATGPT).unwrap();
    assert_eq!(
        chatgpt.login_file(),
        Some(("authFile", Path::new("/run/auth")))
    );
    for issuer in ["https://broker.example", "{{ .issuer }}"] {
        let source: SourceShape = serde_yaml::from_str(&format!(
            "kind: signedJwt\nprivateKey: /run/key\njwksUri: /run/keys.json\niss: {issuer}"
        ))
        .unwrap();
        assert_eq!(
            source.login_file(),
            Some(("privateKey", Path::new("/run/key")))
        );
        assert_eq!(source.control_jwks(), Some("/run/keys.json"));
    }
    let unresolved: SourceShape =
        serde_yaml::from_str("kind: secureFile\npath: '/run/{{ .file }}'").unwrap();
    assert_eq!(unresolved.login_file(), None);
}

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

const ASSERTION_DRN: &str = "drn:secret:gateway/assertion";
const ASSERTION_ISSUER: &str = "https://broker.example/identity";
const SPAWN_OPERATION: &str = "agent.spawn";
const SUBAGENTS_PREFIX: &str = "[{ match: segmentPrefix, path: /v1/subagents }]";

fn assertion_map(key: &Path, authority: &str, methods: &str, paths: &str) -> String {
    format!(
        r#"apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: subagents
secrets:
  - drn: {ASSERTION_DRN}
    source:
      kind: signedJwt
      privateKey: {}
      iss: {ASSERTION_ISSUER}
      jwksUri: {}.json
    destinations: [{authority}]
    bindings:
      - id: spawn
        operation: {SPAWN_OPERATION}
        capabilities: [gateway-control.agent.spawn]
        sink: httpBearer
        allowedHosts: [{authority}]
        allowedMethods: {methods}
        allowedPaths: {paths}
"#,
        key.display(),
        key.display()
    )
}

fn control_issuer(resolver: &MapResolver) -> &crate::token_issuer::HttpIssuer {
    let Some(Minted::SignedJwt(crate::token_issuer::Issuer::Http(issuer))) = resolver.entries
        [&ASSERTION_DRN.parse().unwrap()]
        .minted
        .as_deref()
    else {
        panic!("expected control issuer")
    };
    issuer
}

fn spawn_scope() -> Scope {
    Scope {
        principal: "alice".parse().unwrap(),
        subject: "drn:slack:user:t0123abc:u9xyz".parse().unwrap(),
        agent: "reviewer".parse().unwrap(),
        transport: "dev".parse().unwrap(),
        transport_kind: ChatTransportKind::Slack,
        conversation: Conversation {
            kind: ConversationKind::DirectMessage,
            container: Some("t0123abc".to_owned()),
            id: "first".to_owned(),
            thread: None,
        },
        invocation: "spawn".parse().unwrap(),
        provider: None,
    }
}

#[tokio::test]
async fn each_signed_post_up_to_the_binding_count_carries_its_own_token_for_its_own_body() {
    for (count, permitted) in [("", 1), ("\n        maxInjections: 3", 3)] {
        assert_signed_posts(count, permitted).await;
    }
}

async fn assert_signed_posts(count: &str, permitted: usize) {
    let tls = TestTls::new();
    let api = TokenApi::serving(&tls, vec![response("200 OK", "{}"); permitted + 1]);
    let address: SocketAddr = api
        .endpoint
        .strip_prefix("https://")
        .unwrap()
        .parse()
        .unwrap();
    let authority = format!("localhost:{}", address.port());
    let audience = format!("https://{authority}");
    let directory = tempfile::tempdir().unwrap();
    let key = directory.path().join("signing-key.pem");
    let map = directory.path().join("map.yaml");
    let jwks = key.with_extension("pem.json");
    write(&key, KEY).await;
    write(&jwks, published().1.to_string().as_bytes()).await;
    let config = assertion_map(
        &key,
        &authority,
        &format!("[GET, POST]{count}\n        allowQuery: true"),
        SUBAGENTS_PREFIX,
    );
    write(&map, config.as_bytes()).await;

    let loaded = load_with_bytes(&map, crate::current_uid()).await.unwrap();
    let resolver = loaded.scheduled.resolver.unwrap();
    let issuer = control_issuer(&resolver);
    let signer = issuer.confirmed().await.unwrap();
    let issue: AssertionIssuer = Arc::new(move |origin, window, body_sha256| {
        Some(
            signer
                .sign_http(origin, SPAWN_OPERATION, &spawn_scope(), window, body_sha256)
                .unwrap(),
        )
    });
    let file: SecretMapFile = serde_yaml::from_str(&config).unwrap();
    let binding = &file.secrets[0].bindings[0];
    let grant = SecretUseGrant {
        secret: file.secrets[0].drn.clone(),
        sink: binding.sink,
        basic_username: None,
        header: None,
        allowed_hosts: binding.allowed_hosts.clone(),
        allowed_methods: binding.allowed_methods.clone(),
        allowed_paths: binding.allowed_paths.clone(),
        allow_query: binding.allow_query,
        max_injections: binding.max_injections,
        binding_id: binding.id.clone(),
        map_revision: None,
    };
    let scope = AssertionScope::try_from(&grant).unwrap();
    let credential = BoundCredential::attested_bearer(&grant, scope, issue, None);
    let mut client = BufferedHttpClient::authorized_with_secret_credential(
        HttpConstraints {
            allowed_hosts: vec![authority.clone()],
            allowed_methods: binding.allowed_methods.clone(),
            max_requests: 8,
            max_request_bytes: 4096,
            max_response_bytes: 4096,
            allow_plaintext_loopback: false,
            propagate_trace: false,
            request_templates: Vec::new(),
            signed_download: None,
        },
        grant,
        credential,
        HttpHostCeilings {
            loopback_https_pin: Some(
                LoopbackHttpsPin::new(&authority, address, tls.ca_pem.clone().into_bytes())
                    .unwrap(),
            ),
            ..HttpHostCeilings::default()
        },
        Duration::from_secs(5),
    )
    .unwrap();
    let mut post = async |body: &str| {
        client
            .send(Request {
                method: "POST".to_owned(),
                uri: format!("{audience}/v1/subagents/kimi-k3.1-pro?mode=brief"),
                headers: vec![Header {
                    name: "content-type".to_owned(),
                    value: b"application/json".to_vec(),
                }],
                body: body.as_bytes().to_vec(),
            })
            .await
    };
    let verifier = Verifier::new(
        ASSERTION_ISSUER.to_owned(),
        audience.clone(),
        PublishedKeys::new(Location::File(jwks), reqwest::Client::new()),
    );
    let mut tokens = BTreeSet::new();

    for index in 0..permitted {
        let body = format!(r#"{{"input":"request {index}"}}"#);
        assert_eq!(post(&body).await.unwrap().status, 200);
        let request = api.requests.recv_timeout(Duration::from_secs(5)).unwrap();
        let request = std::str::from_utf8(&request).unwrap();
        assert!(request.starts_with("POST /v1/subagents/kimi-k3.1-pro?mode=brief HTTP/1.1\r\n"));
        let (headers, received) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(received, body);
        let token = headers
            .lines()
            .filter_map(|line| line.split_once(": "))
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .and_then(|(_, value)| value.strip_prefix("Bearer "))
            .unwrap();
        let proof = verifier
            .verify_http(token, SPAWN_OPERATION, RequestBody::Sha256)
            .await
            .unwrap();
        assert_eq!(proof.scope, spawn_scope());
        assert_eq!(
            proof.body_sha256,
            Some(<[u8; 32]>::from(Sha256::digest(&body)))
        );
        assert!(tokens.insert(token.to_owned()), "request {index}");
    }

    let refused = post(r#"{"input":"one too many"}"#).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::HostCallLimit);
    assert_eq!(
        refused.message,
        "the authorized secret injection limit is exhausted"
    );
    assert!(api.requests.try_recv().is_err());
}

#[tokio::test]
async fn a_signed_http_login_requires_an_operation_and_a_bearer_sink() {
    let directory = tempfile::tempdir().unwrap();
    let key = directory.path().join("signing-key.pem");
    let map = directory.path().join("map.yaml");
    write(&key, KEY).await;
    let valid = assertion_map(&key, "localhost:8443", "[GET, PATCH]", SUBAGENTS_PREFIX);
    for invalid in [
        valid.replace("operation: agent.spawn", ""),
        valid.replace("operation: agent.spawn", "operation: bad operation"),
        valid.replace("httpBearer", "httpBot"),
    ] {
        write(&map, invalid.as_bytes()).await;
        for result in [
            super::load_shapes(&map, crate::current_uid(), None, &mut Vec::new())
                .await
                .map(drop),
            load(&map, crate::current_uid()).await.map(drop),
        ] {
            let Err(SecretMapError::Validation { problems }) = result else {
                panic!("expected invalid signed binding");
            };
            assert_eq!(
                problems,
                [format!(
                    "{ASSERTION_DRN} binding #1 requires a signedJwt operation of [a-z0-9._-] and an httpBearer sink"
                )]
            );
        }
    }
}

fn assert_resolution_failure(capture: &dekopon_test_support::CaptureLayer, category: &str) {
    assert_eq!(
        capture
            .events_where(
                "dekopon_brokerd::secrets",
                &[
                    ("message", "secret.source.resolution.failed"),
                    ("error.type", category)
                ]
            )
            .len(),
        1
    );
}

fn assert_control_claims(kid: &str, sign: impl Fn() -> dekopon_core::Redacted<String>) {
    let decode = || {
        let token = sign();
        let mut parts = token.expose().split('.');
        let mut next = || {
            serde_json::from_slice::<serde_json::Value>(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(parts.next().unwrap())
                    .unwrap(),
            )
            .unwrap()
        };
        assert_eq!(
            next(),
            serde_json::json!({"alg":"RS256","typ":"dekopon-control+jwt","kid":kid})
        );
        next()
    };
    let first = decode();
    assert_eq!(first["sub"], "drn:principal:alice");
    assert_eq!(
        first["act"],
        serde_json::json!({"sub":"drn:agent:reviewer"})
    );
    assert_eq!(first["scope"]["transportKind"], "slack");
    assert_eq!(first["scope"]["conversation"]["id"], "first");
    assert_eq!(first["bodySha256"], serde_json::json!(vec![5; 32]));
    assert_eq!(first["exp"], 110);
    assert_eq!(first["scope"].as_object().unwrap().len(), 5);
    assert_ne!(first["jti"], decode()["jti"]);
}

#[tokio::test(start_paused = true)]
async fn control_signing_survives_outages_but_removal_also_stops_a_held_signer() {
    use dekopon_broker::SecretResolver as _;
    use dekopon_broker_protocol::gateway_control::AssertionError;
    use dekopon_test_support::CaptureLayer;
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let directory = tempfile::tempdir().unwrap();
    let key = directory.path().join("signing-key.pem");
    let jwks = key.with_extension("pem.json");
    let map = directory.path().join("map.yaml");
    write(&key, KEY).await;
    write(
        &map,
        assertion_map(&key, "localhost:8443", "[POST]", SUBAGENTS_PREFIX).as_bytes(),
    )
    .await;
    let loaded = load_with_bytes(&map, crate::current_uid()).await.unwrap();
    let resolver = loaded.scheduled.resolver.unwrap();
    let drn = ASSERTION_DRN.parse().unwrap();
    let issuer = control_issuer(&resolver);
    let (kid, keys) = published();
    write(&jwks, keys.to_string().as_bytes()).await;
    let signer = issuer.confirmed().await.unwrap();
    let sign = || {
        signer.sign_http(
            "https://localhost:8443",
            SPAWN_OPERATION,
            &spawn_scope(),
            100..110,
            Some([5; 32]),
        )
    };
    assert_control_claims(&kid, || sign().unwrap());
    std::fs::rename(&jwks, directory.path().join("offline")).unwrap();
    let capture = CaptureLayer::new();
    let resolve = || {
        resolver
            .resolve(&drn)
            .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    };
    let events = |name: &str| {
        capture.events_where(
            "dekopon_broker_protocol::gateway_control::jwks",
            &[("message", name)],
        )
    };
    tokio::time::advance(Duration::from_secs(299)).await;
    resolve().await.unwrap();
    assert!(sign().is_ok());
    assert!(events("gateway.control.jwks.outage").is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    resolve().await.unwrap();
    assert!(sign().is_ok());

    let fresh = load_with_bytes(&map, crate::current_uid()).await.unwrap();
    let fresh = fresh.scheduled.resolver.unwrap();
    let cold = CaptureLayer::new();
    let subscriber = tracing_subscriber::registry().with(cold.clone());
    let error = fresh
        .resolve(&drn)
        .with_subscriber(subscriber)
        .await
        .unwrap_err();
    assert_eq!(error.category, "jwks-unreachable");
    assert_resolution_failure(&cold, error.category);
    for body in [b"not a key list".as_slice(), &[b' '; 65_537]] {
        write(&jwks, body).await;
        tokio::time::advance(Duration::from_secs(3600)).await;
        resolve().await.unwrap();
        assert!(sign().is_ok());
        assert_eq!(
            fresh.resolve(&drn).await.unwrap_err().category,
            "jwks-malformed"
        );
    }
    write(&jwks, br#"{"keys":[]}"#).await;
    tokio::time::advance(Duration::from_secs(59)).await;
    resolve().await.unwrap();
    assert!(sign().is_ok());
    let outage = events("gateway.control.jwks.outage");
    assert_eq!(outage.len(), 1);
    assert_eq!(outage[0].field("error.type"), Some("jwks-unreachable"));
    assert_eq!(outage[0].field("jwks.age_seconds"), Some("300"));
    assert!(events("gateway.control.jwks.recovered").is_empty());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(resolve().await.unwrap_err().category, "jwks-kid-not-served");
    assert!(matches!(sign(), Err(AssertionError::Stale)));
    assert_eq!(events("gateway.control.jwks.recovered").len(), 1);
    assert_resolution_failure(&capture, "jwks-kid-not-served");
    std::fs::rename(&jwks, directory.path().join("removed")).unwrap();
    tokio::time::advance(Duration::from_secs(300)).await;
    assert_eq!(resolve().await.unwrap_err().category, "jwks-kid-not-served");
    assert!(matches!(sign(), Err(AssertionError::Stale)));
    assert_eq!(events("gateway.control.jwks.outage").len(), 2);
    write(&jwks, keys.to_string().as_bytes()).await;
    tokio::time::advance(Duration::from_secs(60)).await;
    resolve().await.unwrap();
    assert!(sign().is_ok());
    assert_eq!(events("gateway.control.jwks.recovered").len(), 2);
}

#[tokio::test]
async fn control_bindings_require_an_operation_and_take_no_owner_claims() {
    let directory = tempfile::tempdir().unwrap();
    let key = directory.path().join("signing-key.pem");
    let map = directory.path().join("map.yaml");
    write(&key, KEY).await;
    let config = assertion_map(&key, "localhost:8443", "[POST]", SUBAGENTS_PREFIX);
    for operation in [
        "",
        "operation: ''",
        "operation: Backstage.Read",
        "operation: backstage read",
        "operation: backstage/read",
    ] {
        write(
            &map,
            config
                .replace("operation: agent.spawn", operation)
                .as_bytes(),
        )
        .await;
        assert!(matches!(
            load(&map, crate::current_uid()).await,
            Err(SecretMapError::Validation { .. })
        ));
    }
    write(
        &map,
        config
            .replace(
                "operation: agent.spawn",
                "operation: agent.spawn\n        claims: {sub: other}",
            )
            .as_bytes(),
    )
    .await;
    assert!(matches!(
        load(&map, crate::current_uid()).await,
        Err(SecretMapError::Decode { .. })
    ));
}

#[tokio::test]
async fn an_operation_on_a_login_the_broker_does_not_sign_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let map = directory.path().join("map.yaml");
    write(
        &map,
        br#"apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: test
secrets:
  - drn: drn:secret:test/token
    source: { kind: secureFile, path: /run/token }
    destinations: [api.example.test]
    bindings:
      - id: read
        operation: agent.read
        capabilities: [http-probe.fetch]
        sink: httpBearer
        allowedHosts: [api.example.test]
        allowedMethods: [GET]
        allowedPaths: [{ match: exact, path: /v1/agent }]
"#,
    )
    .await;
    let Err(SecretMapError::Validation { problems }) = load(&map, crate::current_uid()).await
    else {
        panic!("a login the broker does not sign has no operation");
    };
    assert_eq!(
        problems,
        ["drn:secret:test/token binding #1 operation requires a control signedJwt"]
    );
}

#[tokio::test]
async fn any_operation_on_an_attested_shape_reaches_the_issuer() {
    let directory = tempfile::tempdir().unwrap();
    let key = directory.path().join("signing-key.pem");
    let map = directory.path().join("map.yaml");
    write(&key, KEY).await;
    for (operation, methods, paths) in [
        (
            "backstage.read",
            "[POST]",
            "[{ match: segmentPrefix, path: /api/knowledge/.backstage/actions/v1/actions }]",
        ),
        (
            "backstage.bedrock",
            "[POST]",
            "[{ match: segmentPrefix, path: /api/knowledge/.backstage/actions/v1/actions }]",
        ),
        ("agent.spawn", "[POST]", SUBAGENTS_PREFIX),
        (
            "agent.inspect",
            "[GET]",
            "[{ match: exact, path: /v1/agent }]",
        ),
        (
            "settings.read",
            "[GET]",
            "[{ match: exact, path: /v1/settings }]",
        ),
        (
            "settings.patch",
            "[PATCH]",
            "[{ match: exact, path: /v1/settings }]",
        ),
    ] {
        write(
            &map,
            assertion_map(&key, "localhost:8443", methods, paths)
                .replace(
                    &format!("operation: {SPAWN_OPERATION}"),
                    &format!("operation: {operation}"),
                )
                .as_bytes(),
        )
        .await;
        let loaded = load_with_bytes(&map, crate::current_uid()).await.unwrap();
        let resolver = loaded.scheduled.resolver.unwrap();
        let Some(Minted::SignedJwt(crate::token_issuer::Issuer::Http(issuer))) = resolver.entries
            [&ASSERTION_DRN.parse().unwrap()]
            .minted
            .as_deref()
        else {
            panic!("expected control issuer for {operation}");
        };
        assert_eq!(
            *issuer.login.operations,
            BTreeMap::from([("spawn".to_owned(), Arc::from(operation))]),
        );
    }
}
