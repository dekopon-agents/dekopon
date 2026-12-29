use std::{
    io::{Read as _, Write as _},
    net::TcpListener,
    os::unix::fs::PermissionsExt as _,
    path::Path,
    sync::{Arc, mpsc},
    thread,
};

use dekopon_broker::SecretCatalog;

use super::{MapResolver, SecretMapError, SecretSource, SourceError, load_with_bytes};

impl MapResolver {
    pub(super) async fn resolve_source(
        &self,
        source: &SecretSource,
        client: &reqwest::Client,
    ) -> Result<Vec<u8>, SourceError> {
        self.resolve_source_for(None, source, client).await
    }
}

pub(super) async fn load(path: &Path, expected_uid: u32) -> Result<SecretCatalog, SecretMapError> {
    load_with_bytes(path, expected_uid)
        .await
        .map(|loaded| loaded.catalog)
}

pub(super) fn uid() -> u32 {
    rustix::process::geteuid().as_raw()
}

pub(super) async fn write(path: &std::path::Path, bytes: &[u8]) {
    tokio::fs::write(path, bytes).await.expect("write fixture");
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .await
        .expect("chmod fixture");
}

pub(super) fn mock_json(body: &str) -> (String, mpsc::Receiver<String>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
    let authority = listener.local_addr().expect("address").to_string();
    let body = body.to_owned();
    let (sender, receiver) = mpsc::channel();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let mut bytes = vec![0_u8; 32 * 1024];
        let read = stream.read(&mut bytes).expect("read request");
        bytes.truncate(read);
        sender
            .send(String::from_utf8(bytes).expect("request text"))
            .expect("record request");
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        stream
            .write_all(response.as_bytes())
            .expect("write response");
    });
    (format!("http://{authority}"), receiver, handle)
}

pub(super) fn resolver() -> (MapResolver, reqwest::Client) {
    (
        MapResolver {
            entries: std::collections::BTreeMap::new(),
            expected_uid: uid(),
            rotations: Default::default(),
        },
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .expect("client"),
    )
}

pub(super) fn chatgpt_auth_document() -> String {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    let payload = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&serde_json::json!({
            "https://api.openai.com/auth": {"chatgpt_account_id": "acct-fixture"}
        }))
        .expect("serialize JWT fixture"),
    );
    serde_json::json!({
        "version": 1,
        "access": format!("header.{payload}.signature"),
        "refresh": "fixture-refresh-token",
        "expiresAt": 4_102_444_800_000_u64,
        "accountId": "acct-fixture",
    })
    .to_string()
}

pub(super) fn minted_map(entry: &str) -> String {
    format!(
        "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n{entry}    bindings:\n      - id: minted\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [chatgpt.com]\n        allowedMethods: [POST]\n        allowedPaths: [{{ match: exact, path: /backend-api/codex/responses }}]\n"
    )
}

impl super::GithubAppCredential {
    pub(crate) async fn from_test_map(pem: &[u8], limits: &str) -> Self {
        let directory = tempfile::tempdir().expect("temporary directory");
        let key = directory.path().join("github-app.pem");
        write(&key, pem).await;
        let map = directory.path().join("map.yaml");
        let document = format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: test
secrets:
  - drn: drn:secret:github/app
    destinations: [api.example.test]
    source: {{ kind: githubApp, appId: 1, installationId: 2, privateKey: {}{limits} }}
    bindings:
      - id: app
        capabilities: [http-probe.fetch]
        sink: httpBearer
        allowedHosts: [api.example.test]
        allowedMethods: [GET]
        allowedPaths: [{{ match: exact, path: /v1/thing }}]
",
            key.display()
        );
        write(&map, document.as_bytes()).await;
        let resolver = load_with_bytes(&map, uid())
            .await
            .expect("GitHub App map")
            .scheduled
            .resolver
            .expect("map resolver");
        let mut resolver = Arc::into_inner(resolver).expect("sole resolver");
        let (_, entry) = resolver.entries.pop_first().expect("map entry");
        let source = entry.minted.expect("minted source");
        match Arc::into_inner(source).expect("sole source") {
            super::Minted::GithubApp(app) => *app,
            super::Minted::Chatgpt(_) | super::Minted::SignedJwt(_) => {
                panic!("expected GitHub App")
            }
        }
    }
}
