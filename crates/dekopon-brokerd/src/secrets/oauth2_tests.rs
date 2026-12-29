use parking_lot::Mutex;
use std::{
    collections::BTreeMap,
    fs,
    io::{Read as _, Write as _},
    net::{TcpListener, TcpStream},
    os::unix::fs::PermissionsExt as _,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

use dekopon_broker::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, BrokerLimits, ConstraintCatalog,
    ConstraintSet, IdentityDirectory, InvocationRequest, PolicyEngine, PolicyWorld,
    SecretResolver as _,
};
use dekopon_broker_host::{BrokerHostLimits, BrokerProviderRegistry};
use dekopon_capability::{
    EffectKind, ExecutionConstraints, HttpConstraints, HttpPathRule, InvocationOutcome,
};
use dekopon_core::{Actor, AgentId, PrincipalId, RiskLevel, SecretDrn};
use dekopon_test_support::{
    CaptureLayer, LoopbackServer, Record, content_length, provider_fixture,
};
use serde_json::{Value, json};
use tracing::instrument::WithSubscriber as _;
use tracing_subscriber::layer::SubscriberExt as _;

use super::{
    MapResolver, Projection, ResolvedEntry, SecretMapError, SecretMapFile, SecretSource,
    SourceError, validate_map,
};

mod scheduler_tests;

const OLD_REFRESH: &str = "old-refresh-private-sentinel";
const NEW_REFRESH: &str = "new-refresh-private-sentinel";
const NEW_ACCESS: &str = "new-access-private-sentinel";

struct TokenApi {
    endpoint: String,
    requests: Arc<Mutex<Vec<String>>>,
    done: Arc<AtomicBool>,
    task: Option<thread::JoinHandle<()>>,
}

impl TokenApi {
    fn serving(reply: impl Fn(usize) -> (&'static str, String) + Send + 'static) -> Self {
        Self::serving_with_request(move |count, _| reply(count))
    }

    fn serving_with_request(
        mut reply: impl FnMut(usize, &str) -> (&'static str, String) + Send + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("API listener");
        let endpoint = format!("http://{}", listener.local_addr().expect("address"));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let done = Arc::new(AtomicBool::new(false));
        let recorded = Arc::clone(&requests);
        let stopping = Arc::clone(&done);
        let task = thread::spawn(move || {
            while let Ok((mut stream, _)) = listener.accept() {
                if stopping.load(Ordering::SeqCst) {
                    break;
                }
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .expect("read deadline");
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .expect("write deadline");
                let mut request = Vec::new();
                loop {
                    let mut chunk = [0; 4096];
                    let read = stream.read(&mut chunk).expect("read request");
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..read]);
                    assert!(request.len() <= 32 * 1024);
                    if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n")
                        && request.len() >= end + 4 + content_length(&request[..end])
                    {
                        break;
                    }
                }
                let mut all = recorded.lock();
                all.push(String::from_utf8(request).expect("HTTP request"));
                let (status, body) = reply(all.len(), all.last().expect("recorded request"));
                drop(all);
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).expect("response");
            }
        });
        Self {
            endpoint,
            requests,
            done,
            task: Some(task),
        }
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().clone()
    }
}

impl Drop for TokenApi {
    fn drop(&mut self) {
        self.done.store(true, Ordering::SeqCst);
        drop(TcpStream::connect(
            self.endpoint.trim_start_matches("http://"),
        ));
        self.task
            .take()
            .expect("API thread")
            .join()
            .expect("API join");
    }
}

fn drn(suffix: &str) -> SecretDrn {
    format!("drn:secret:oauth/{suffix}").parse().expect("DRN")
}

fn source(path: &Path, endpoint: &str) -> SecretSource {
    serde_json::from_value(source_value(path, endpoint)).expect("source")
}

fn source_value(path: &Path, endpoint: &str) -> Value {
    json!({"kind":"oauth2Refresh", "recordPath":path, "tokenEndpoint":endpoint, "clientId":"public-client-id"})
}

fn write_record(path: &Path, expires_at: u64) {
    fs::write(path, json!({"version":2, "state":"live", "access":"old-access-private-sentinel", "refresh":OLD_REFRESH, "expiresAt":expires_at, "lastRefresh":0}).to_string()).expect("record");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("private record");
}

fn expired(path: &Path) {
    write_record(path, 1);
}

fn resolver(path: &Path, endpoint: &str, suffixes: &[&str]) -> MapResolver {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .expect("client");
    MapResolver {
        entries: suffixes
            .iter()
            .map(|name| {
                (
                    drn(name),
                    ResolvedEntry {
                        source: source(path, endpoint),
                        projection: Projection::default(),
                        client: client.clone(),
                        minted: None,
                        record_invalid: Default::default(),
                    },
                )
            })
            .collect::<BTreeMap<_, _>>(),
        expected_uid: rustix::process::geteuid().as_raw(),
        rotations: Default::default(),
    }
}

fn success() -> (&'static str, String) {
    (
        "200 OK",
        json!({"access_token":NEW_ACCESS,"refresh_token":NEW_REFRESH,"expires_in":3600})
            .to_string(),
    )
}

fn seeded_resolver(path: &Path, seed: &Path, endpoint: &str) -> MapResolver {
    let mut resolver = resolver(path, endpoint, &["one"]);
    let mut value = source_value(path, endpoint);
    value["seedPath"] = json!(seed);
    resolver.entries.get_mut(&drn("one")).unwrap().source = serde_json::from_value(value).unwrap();
    resolver
}

fn write_seed(path: &Path, value: &str) {
    fs::write(path, value).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn content(request: &str) -> &str {
    request.split_once("\r\n\r\n").expect("request body").1
}

#[test]
fn a_busy_record_times_out_and_releases_the_only_blocking_thread() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    write_record(&path, u64::MAX);
    let (file, _) = dekopon_core::private_file::open_lock_file(&path).unwrap();
    let holder = dekopon_concurrency::FileLock::new("test.holder", Duration::ZERO, None)
        .try_acquire(file, None)
        .unwrap();
    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let api = TokenApi::serving(|_| success());
    let client = reqwest::Client::new();
    let resolve = || {
        super::oauth2::resolve_for(
            None,
            super::oauth2::OAuth2Source {
                path: &path,
                seed_path: None,
                endpoint: &api.endpoint,
                client_id: "public-client-id",
                timeout_ms: 30,
            },
            rustix::process::geteuid().as_raw(),
            &client,
            None,
        )
    };
    runtime.block_on(async {
        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(5), async {
            assert!(matches!(resolve().await, Err(SourceError::Io)));
            assert!(started.elapsed() >= Duration::from_millis(30));
            dekopon_concurrency::offload(|| ()).await.unwrap();
        })
        .await
        .expect("the resolver and its blocking thread finish with the lock still held");
        assert_eq!(
            capture
                .events_where(
                    "dekopon_brokerd::secrets",
                    &[
                        ("event", "secret_source_cause_classified"),
                        ("category", "io"),
                        (
                            "cause_type",
                            std::any::type_name::<dekopon_concurrency::Refused>()
                        ),
                    ]
                )
                .len(),
            1
        );
        drop(holder);
        assert!(resolve().await.is_ok());
        assert!(api.requests().is_empty());
    });
}

#[tokio::test]
async fn new_seed_is_adopted_only_once_and_a_changed_seed_replaces_a_live_family() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let seed = dir.path().join("seed");
    write_seed(&seed, "seed-one");
    let api = TokenApi::serving_with_request(|count, request| {
        assert!(content(request).contains(if count == 1 {
            "refresh_token=seed-one"
        } else {
            "refresh_token=seed-two"
        }));
        success()
    });
    let resolver = seeded_resolver(&path, &seed, &api.endpoint);
    for _ in 0..2 {
        assert!(resolver.resolve(&drn("one")).await.is_ok());
    }
    assert_eq!(api.requests().len(), 1);
    write_seed(&seed, "seed-two");
    assert!(resolver.resolve(&drn("one")).await.is_ok());
    assert_eq!(api.requests().len(), 2);
    let record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(record["refresh"], NEW_REFRESH);
    assert_ne!(record["adoptedSeedSha256"], Value::Null);
}

#[tokio::test]
async fn concurrent_first_adoption_spends_one_seed_and_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let seed = dir.path().join("seed");
    write_seed(&seed, "seed-once");
    let api = TokenApi::serving_with_request(|count, request| {
        assert_eq!(count, 1, "seed replayed");
        assert!(content(request).contains("refresh_token=seed-once"));
        success()
    });
    let resolver = Arc::new(seeded_resolver(&path, &seed, &api.endpoint));
    let tasks = (0..4)
        .map(|_| {
            let resolver = Arc::clone(&resolver);
            tokio::spawn(async move { resolver.resolve(&drn("one")).await })
        })
        .collect::<Vec<_>>();
    for task in tasks {
        assert!(
            tokio::time::timeout(Duration::from_secs(30), task)
                .await
                .unwrap()
                .unwrap()
                .is_ok()
        );
    }
    let restarted = seeded_resolver(&path, &seed, &api.endpoint);
    assert!(restarted.resolve(&drn("one")).await.is_ok());
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test]
async fn changed_seed_unseals_but_unchanged_seed_never_replays() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let seed = dir.path().join("seed");
    write_seed(&seed, "seed-one");
    let api = TokenApi::serving(|count| {
        if count == 1 {
            (
                "400 Bad Request",
                json!({"error":"invalid_grant"}).to_string(),
            )
        } else {
            success()
        }
    });
    let resolver = seeded_resolver(&path, &seed, &api.endpoint);
    assert_eq!(
        resolver.resolve(&drn("one")).await.unwrap_err().category,
        "reauthorization-required"
    );
    assert_eq!(
        resolver.resolve(&drn("one")).await.unwrap_err().category,
        "reauthorization-required"
    );
    assert_eq!(api.requests().len(), 1);
    write_seed(&seed, "seed-two");
    assert!(resolver.resolve(&drn("one")).await.is_ok());
    assert_eq!(api.requests().len(), 2);
}

#[tokio::test]
async fn sealed_and_malformed_records_refuse_without_affecting_another_secret() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let good = dir.path().join("good.json");
    write_record(&good, u64::MAX);
    let api = TokenApi::serving(|_| success());
    for invalid in [
        json!({"version": 1, "state": "live", "access": "old", "refresh": OLD_REFRESH, "expiresAt": 100, "lastRefresh": 1}),
        json!({"version": 2, "state": "live", "access": "old", "refresh": OLD_REFRESH, "expiresAt": 100}),
        json!({"version": 2, "state": "live", "access": "old", "refresh": OLD_REFRESH, "expiresAt": 100, "lastRefresh": 200}),
        json!({"version": 2, "state": "live", "access": "old", "refresh": OLD_REFRESH, "expiresAt": 100, "lastRefresh": 1, "adoptedSeedSha256": null}),
        json!({"version": 2, "state": "live", "access": "old", "refresh": OLD_REFRESH, "expiresAt": 100, "lastRefresh": 1, "extra": true}),
        json!({"version": 2, "state": "sealed", "since": 1, "cause": "reauthorization-required"}),
    ] {
        fs::write(&path, invalid.to_string()).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let result = super::oauth2::resolve_for(
            None,
            super::oauth2::OAuth2Source {
                path: &path,
                seed_path: None,
                endpoint: &api.endpoint,
                client_id: "public-client-id",
                timeout_ms: 1000,
            },
            rustix::process::geteuid().as_raw(),
            &reqwest::Client::new(),
            None,
        )
        .await;
        if invalid["state"] == "sealed" {
            assert!(matches!(result, Err(SourceError::ReauthorizationRequired)));
        } else {
            assert!(matches!(result, Err(SourceError::Malformed)));
        }
        let working = resolver(&good, &api.endpoint, &["good"]);
        let entry = working.entries.get(&drn("good")).unwrap();
        assert_eq!(
            working
                .resolve_source(&entry.source, &entry.client)
                .await
                .unwrap(),
            b"old-access-private-sentinel"
        );
    }
    assert!(api.requests().is_empty());
}

#[tokio::test]
async fn a_refresh_replaces_the_record_and_the_next_resolution_reuses_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let stale = dir.path().join("record.tmp-123");
    fs::write(&stale, b"abandoned-private-record").unwrap();
    let api = TokenApi::serving(|_| success());
    let resolver = resolver(&path, &api.endpoint, &["one"]);
    for _ in 0..2 {
        let entry = resolver.entries.get(&drn("one")).unwrap();
        assert_eq!(
            resolver
                .resolve_source(&entry.source, &entry.client)
                .await
                .unwrap(),
            NEW_ACCESS.as_bytes()
        );
    }
    let stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored["access"], NEW_ACCESS);
    assert_eq!(stored["refresh"], NEW_REFRESH);
    assert!(!stale.exists());
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let requests = api.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        content(&requests[0]),
        "grant_type=refresh_token&refresh_token=old-refresh-private-sentinel&client_id=public-client-id"
    );
}

#[tokio::test]
async fn an_omitted_replacement_refresh_token_keeps_the_predecessor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let api = TokenApi::serving(|_| {
        (
            "200 OK",
            json!({"access_token":NEW_ACCESS,"expires_in":3600}).to_string(),
        )
    });
    resolver(&path, &api.endpoint, &["one"])
        .resolve(&drn("one"))
        .await
        .unwrap();
    let stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored["refresh"], OLD_REFRESH);
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test]
async fn an_empty_replacement_refresh_token_is_malformed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let initial = fs::read(&path).unwrap();
    let api = TokenApi::serving(|_| {
        (
            "200 OK",
            json!({"access_token":NEW_ACCESS,"refresh_token":"","expires_in":3600}).to_string(),
        )
    });
    assert_eq!(
        resolver(&path, &api.endpoint, &["one"])
            .resolve(&drn("one"))
            .await
            .unwrap_err()
            .category,
        "malformed"
    );
    assert_eq!(fs::read(&path).unwrap(), initial);
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test]
async fn invalid_grant_needs_reauthorization_and_never_replays_the_old_token() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let api = TokenApi::serving(|_| {
        (
            "400 Bad Request",
            json!({"error":"invalid_grant"}).to_string(),
        )
    });
    let resolver = resolver(&path, &api.endpoint, &["one"]);
    let capture = CaptureLayer::new();
    for _ in 0..2 {
        assert_eq!(
            resolver
                .resolve(&drn("one"))
                .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
                .await
                .unwrap_err()
                .category,
            "reauthorization-required"
        );
    }
    assert_eq!(
        capture
            .events_where(
                "dekopon_brokerd::audit",
                &[
                    ("audit.event", "broker.credential.sealed"),
                    ("credential", drn("one").as_str()),
                    ("cause", "reauthorization-required")
                ]
            )
            .len(),
        1
    );
    let stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored["state"], "sealed");
    let requests = api.requests();
    assert_eq!(requests.len(), 1);
    assert!(
        requests
            .iter()
            .all(|request| content(request).contains(OLD_REFRESH))
    );
}

#[tokio::test]
async fn concurrent_resolutions_of_one_record_spend_one_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let mut used = std::collections::BTreeSet::new();
    let api = TokenApi::serving_with_request(move |_, request| {
        let token = url::form_urlencoded::parse(content(request).as_bytes())
            .find(|(key, _)| key == "refresh_token")
            .map(|(_, value)| value.into_owned())
            .expect("refresh_token form field");
        if used.insert(token) {
            success()
        } else {
            (
                "400 Bad Request",
                json!({"error":"invalid_grant"}).to_string(),
            )
        }
    });
    let resolver = Arc::new(resolver(&path, &api.endpoint, &["one"]));
    let tasks = (0..8)
        .map(|_| {
            let resolver = Arc::clone(&resolver);
            tokio::spawn(async move {
                let entry = resolver.entries.get(&drn("one")).unwrap();
                resolver.resolve_source(&entry.source, &entry.client).await
            })
        })
        .collect::<Vec<_>>();
    for task in tasks {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(30), task)
                .await
                .expect("resolution deadline")
                .expect("join")
                .expect("resolve"),
            NEW_ACCESS.as_bytes()
        );
    }
    assert_eq!(api.requests().len(), 1);
}

fn map(path: &Path, endpoint: &str, bootstrap: Option<&Path>) -> SecretMapFile {
    let mut secrets = vec![
        json!({"drn":drn("one"), "destinations":["runner.example"], "source":source_value(path,endpoint),"bindings":[{
            "id":"first","capabilities":["vm.session.create"],"sink":"httpBearer","allowedHosts":["runner.example"],"allowedMethods":["POST"],"allowedPaths":[{"match":"exact","path":"/v1/sessions"}]
        }]}),
    ];
    if let Some(bootstrap) = bootstrap {
        secrets.push(json!({"drn":drn("bootstrap"),"source":{"kind":"onePasswordConnect","endpoint":"https://example.org", "tokenFile":bootstrap,"vault":"a","item":"b","field":"c"},"bindings":[]}));
    } else {
        secrets.push(json!({"drn":drn("two"), "destinations":["runner.example"], "source":source_value(&path.with_file_name("record-two.json"),endpoint),"bindings":[{
            "id":"second","capabilities":["vm.session.create"],"sink":"httpBearer","allowedHosts":["runner.example"],"allowedMethods":["POST"],"allowedPaths":[{"match":"exact","path":"/v1/sessions"}]
        }]}));
    }
    serde_json::from_value(json!({"apiVersion":"dekopon.dev/secret-map/v1alpha1","mapRevision":"test","secrets":secrets})).unwrap()
}

#[tokio::test]
async fn refresh_modes_parse_strictly_and_semantic_errors_name_each_drn() {
    let dir = tempfile::tempdir().unwrap();
    let record = dir.path().join("record.json");
    let endpoint = "https://example.org/token";
    for refresh in [None, Some("lazy"), Some("scheduled")] {
        let mut value = source_value(&record, endpoint);
        if let Some(refresh) = refresh {
            value["refresh"] = json!(refresh);
        }
        let parsed: SecretSource = serde_json::from_value(value).unwrap();
        let mut map = map(&record, endpoint, None);
        map.secrets[0].source = Some(parsed);
        assert!(
            validate_map(
                map,
                &dir.path().join("map.json"),
                rustix::process::geteuid().as_raw()
            )
            .await
            .is_ok()
        );
    }
    for (field, value) in [("refresh", json!("unlisted")), ("cycle", json!("22h"))] {
        let mut source = source_value(&record, endpoint);
        source[field] = value;
        assert!(serde_json::from_value::<SecretSource>(source).is_err());
    }
    let mut map = map(&record, endpoint, None);
    for (index, name) in ["one", "two"].into_iter().enumerate() {
        map.secrets[index].source =
            serde_json::from_value(source_value(Path::new("relative-record"), endpoint)).unwrap();
        assert_eq!(map.secrets[index].drn, drn(name));
    }
    let Err(SecretMapError::Validation { problems }) = validate_map(
        map,
        &dir.path().join("map.json"),
        rustix::process::geteuid().as_raw(),
    )
    .await
    else {
        panic!("semantic validation required")
    };
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains(drn("one").as_str()))
    );
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains(drn("two").as_str()))
    );
}

#[tokio::test]
async fn unknown_source_fields_and_variants_fail_whole_map_parsing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("map.json");
    for (key, value, expected_field) in [
        ("cycle", json!("22h"), "cycle"),
        ("kind", json!("unlisted"), "kind"),
    ] {
        let mut source = source_value(&dir.path().join("record.json"), "https://example.org/token");
        source[key] = value;
        let bytes = serde_json::to_vec(&json!({"apiVersion":"dekopon.dev/secret-map/v1alpha1", "mapRevision":"test", "secrets":[{"drn":drn("one"), "source":source, "bindings":[]}]})).unwrap();
        fs::write(&path, bytes).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let error = super::load(&path, rustix::process::geteuid().as_raw())
            .await
            .unwrap_err();
        let SecretMapError::Decode { diagnostic } = error else {
            panic!("whole-map parsing must fail")
        };
        assert!(diagnostic.contains(expected_field), "{diagnostic}");
        assert!(!diagnostic.contains("unlisted"));
        assert!(!diagnostic.contains("22h"));
    }
}

#[test]
fn parse_diagnostics_never_repeat_invalid_values() {
    let bad = "private-token-shaped-value-sentinel";
    for field in ["refresh", "timeoutMs"] {
        let mut source = source_value(Path::new("/tmp/record"), "https://example.org/token");
        source[field] = json!(bad);
        let bytes = serde_json::to_vec(&json!({"apiVersion":"dekopon.dev/secret-map/v1alpha1", "mapRevision":"test", "secrets":[{"drn":drn("one"), "source":source, "bindings":[]}]})).unwrap();
        let error = serde_yaml::from_slice::<SecretMapFile>(&bytes).unwrap_err();
        let diagnostic = super::sanitized_yaml_diagnostic(&error, &bytes);
        assert!(!diagnostic.contains(bad));
        assert!(diagnostic.contains(field), "{diagnostic}");
    }
}

fn oauth_policy() -> PolicyEngine {
    let policy = format!(
        r#"@id("allow-fetch")
        permit(principal == Dekopon::Principal::"caller",
               action == Dekopon::Action::"http-probe.fetch",
               resource == Dekopon::Provider::"http-probe")
        when {{ context.via == "gateway" && context.agent == "agent" }};
        @id("allow-prompt")
        permit(principal == Dekopon::Principal::"caller",
               action == Dekopon::Action::"agent.prompt",
               resource == Dekopon::Agent::"agent")
        when {{ context.via == "gateway" }};
        @id("use-one")
        permit(principal == Dekopon::Principal::"caller",
               action == Dekopon::Action::"secret.use",
               resource == Dekopon::Secret::"{}")
        when {{ context.capability == "http-probe.fetch"
             && context.provider == "http-probe" && context.sink == "httpBearer" }};"#,
        drn("one")
    );
    let world = PolicyWorld::new(
        ["caller".parse::<PrincipalId>().unwrap()],
        [(
            "http-probe.fetch".parse().unwrap(),
            "http-probe".parse().unwrap(),
        )],
    )
    .unwrap()
    .with_secrets([drn("one")]);
    PolicyEngine::new(&policy, &world).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "one concurrent credential rotation scenario"
)]
async fn two_invocations_of_one_record_share_one_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let api = TokenApi::serving(|n| {
        if n == 1 {
            success()
        } else {
            (
                "400 Bad Request",
                json!({"error":"invalid_grant"}).to_string(),
            )
        }
    });
    let target = LoopbackServer::serving(
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}",
        2,
    );
    let authority = target.authority().to_owned();
    let mut file = map(&path, &api.endpoint, None);
    file.secrets.pop();
    for entry in &mut file.secrets {
        entry.destinations = vec![authority.clone()];
        for binding in &mut entry.bindings {
            binding.capabilities = ["http-probe.fetch".parse().unwrap()].into();
            binding.allowed_hosts = vec![authority.clone()];
            binding.allowed_methods = vec!["GET".to_owned()];
            binding.allowed_paths = vec![HttpPathRule::Exact {
                path: "/api/v1/thing".to_owned(),
            }];
        }
    }
    let catalog = validate_map(
        file,
        &dir.path().join("map.json"),
        rustix::process::geteuid().as_raw(),
    )
    .await
    .unwrap();
    let catalog = catalog.catalog;
    assert_eq!(catalog.drns().count(), 1);
    let registry = BrokerProviderRegistry::load(
        [provider_fixture("http-probe-provider.wasm")],
        BrokerHostLimits::default(),
    )
    .await
    .unwrap();
    let constraints = ConstraintCatalog::new([(
        "http-probe.fetch".parse().unwrap(),
        ConstraintSet {
            egress_profile: None,
            provider: "http-probe".parse().unwrap(),
            effect: EffectKind::ReadOnly,
            risk: RiskLevel::Low,
            constraints: ExecutionConstraints {
                asset: None,
                timeout_ms: 5_000,
                http: Some(HttpConstraints {
                    allowed_hosts: vec![authority.clone()],
                    propagate_trace: false,
                    allowed_methods: vec!["GET".to_owned()],
                    max_requests: 1,
                    max_request_bytes: 64 * 1024,
                    max_response_bytes: 64 * 1024,
                    allow_plaintext_loopback: true,
                    request_templates: Vec::new(),
                    web_socket: None,
                    signed_download: None,
                }),
                storage: None,
                secret_use: None,
            },
        },
    )])
    .unwrap()
    .with_agent_credentials(
        serde_json::from_value(
            json!({"agent": {"http-probe": {"pick": catalog.drns().collect::<Vec<_>>()}}}),
        )
        .unwrap(),
    );
    let broker = Arc::new(
        Broker::new(
            registry,
            "broker-test".parse().unwrap(),
            oauth_policy(),
            constraints,
            IdentityDirectory::new([(
                "drn:slack:user:t0123abc:u9xyz".parse().unwrap(),
                "caller".parse().unwrap(),
            )])
            .unwrap(),
            BrokerLimits::default(),
        )
        .unwrap()
        .with_secret_catalog(catalog)
        .unwrap(),
    );
    let invoke = |id: &'static str, secret: SecretDrn| {
        let broker = Arc::clone(&broker);
        let authority = authority.clone();
        tokio::spawn(async move {
            let id: dekopon_core::InvocationId = id.parse().unwrap();
            let request = InvocationRequest {
                id: id.clone(),
                capability: "http-probe.fetch".parse().unwrap(),
                trace_parent: "00-0000000000000000000000000000f1c7-00000000000000f1-00"
                    .parse()
                    .unwrap(),
                input: json!({"uri":format!("http://{authority}/api/v1/thing"),"method":"GET"}),
                memory: None,
                secret_use: Some(dekopon_core::SecretUseProposal::HttpBearer { secret }),
            };
            let context = AuthenticatedContext::new(
                "gateway".parse().unwrap(),
                Actor::Service {
                    principal: "gateway".parse().unwrap(),
                },
            )
            .unwrap();
            let attestation = Attestation::for_subject(
                dekopon_core::AttestedSubject::one(
                    "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
                )
                .unwrap(),
                "agent".parse::<AgentId>().unwrap(),
            )
            .bound_to(id);
            let (host, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
            let captured = std::thread::spawn(move || {
                let mut bytes = Vec::new();
                std::io::Read::read_to_end(&mut reader, &mut bytes).unwrap();
                bytes
            });
            let result = broker
                .invoke(
                    &context,
                    Some(&AttestorGrant { namespaces: None }),
                    Some(&attestation),
                    request,
                    dekopon_broker_host::asset::AssetInputs {
                        streams: Some(dekopon_broker_host::Streams {
                            stdin: None,
                            stdout: host.into(),
                        }),
                        ..Default::default()
                    },
                )
                .await;
            assert!(!captured.join().unwrap().is_empty());
            result
        })
    };
    let a = invoke("invoke-oauth-one", drn("one"));
    let b = invoke("invoke-oauth-two", drn("one"));
    for task in [a, b] {
        let result = tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("resolution deadline")
            .expect("join")
            .expect("invocation");
        assert_eq!(
            result.result.outcome,
            InvocationOutcome::Succeeded,
            "{:?}",
            result.result.error
        );
    }
    assert_eq!(api.requests().len(), 1);
    for _ in 0..2 {
        let request = target.request_text();
        assert!(request.contains(&format!("authorization: Bearer {NEW_ACCESS}")));
    }
    target.join();
}

fn block_record_save(path: &Path, backup: &Path) {
    fs::rename(path, backup).unwrap();
    fs::create_dir(path).unwrap();
}

#[tokio::test]
async fn a_rotation_whose_save_fails_refuses_unpersisted_access() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let backup = dir.path().join("record.backup");
    let record_path = path.clone();
    let saved_path = backup.clone();
    let api = TokenApi::serving(move |count| {
        if count == 1 {
            block_record_save(&record_path, &saved_path);
        }
        success()
    });
    let resolver = resolver(&path, &api.endpoint, &["one"]);
    let capture = CaptureLayer::new();
    let entry = resolver.entries.get(&drn("one")).unwrap();
    let result = resolver
        .resolve_source(&entry.source, &entry.client)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    fs::remove_dir(&path).unwrap();
    fs::rename(&backup, &path).unwrap();
    assert!(matches!(result, Err(SourceError::Io)));
    let errors = capture.events_where(
        "credential",
        &[("event", "broker_credential_refresh_save_failed")],
    );
    assert_eq!(errors.len(), 1);
    assert!(errors[0].field("error").is_some());
    let on_disk: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(on_disk["refresh"], OLD_REFRESH);
    assert_eq!(
        resolver
            .resolve_source(&entry.source, &entry.client)
            .await
            .unwrap(),
        NEW_ACCESS.as_bytes()
    );
    assert_eq!(api.requests().len(), 2);
    for token in [
        OLD_REFRESH,
        NEW_REFRESH,
        NEW_ACCESS,
        dir.path().to_str().unwrap(),
    ] {
        assert!(
            !capture.events_text().contains(token),
            "error event disclosed private value"
        );
    }
}

#[tokio::test]
async fn restart_after_failed_save_can_seal_a_spent_predecessor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let backup = dir.path().join("record.backup");
    let record_path = path.clone();
    let saved_path = backup.clone();
    let api = TokenApi::serving(move |count| {
        if count == 1 {
            block_record_save(&record_path, &saved_path);
            success()
        } else {
            (
                "400 Bad Request",
                json!({"error":"refresh_token_reused"}).to_string(),
            )
        }
    });
    let original = resolver(&path, &api.endpoint, &["one"]);
    assert_eq!(
        original.resolve(&drn("one")).await.unwrap_err().category,
        "io"
    );
    fs::remove_dir(&path).unwrap();
    fs::rename(&backup, &path).unwrap();
    let restarted = resolver(&path, &api.endpoint, &["one"]);
    assert_eq!(
        restarted.resolve(&drn("one")).await.unwrap_err().category,
        "reauthorization-required"
    );
    assert_eq!(
        restarted.resolve(&drn("one")).await.unwrap_err().category,
        "reauthorization-required"
    );
    assert_eq!(api.requests().len(), 2);
    let stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored["state"], "sealed");
}

#[tokio::test]
async fn a_group_readable_or_missing_record_fails_without_a_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
    let api = TokenApi::serving(|_| success());
    let resolver = resolver(&path, &api.endpoint, &["one"]);
    let capture = CaptureLayer::new();
    assert_eq!(
        resolver
            .resolve(&drn("one"))
            .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
            .await
            .unwrap_err()
            .category,
        "insecure-file"
    );
    assert!(capture.records().iter().any(|record| matches!(
        record,
        Record::Event { parent: Some(parent), .. }
            if parent == "broker.credential.refresh"
                && record.field("cause_type") == Some("file-hygiene")
    )));
    fs::remove_file(&path).unwrap();
    assert_eq!(
        resolver.resolve(&drn("one")).await.unwrap_err().category,
        "missing"
    );
    assert!(api.requests().is_empty());
}

#[tokio::test]
async fn no_token_or_oauth_error_body_reaches_the_trace() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let api = TokenApi::serving(|n| {
        match n {
        1 => success(),
        2 => (
            "400 Bad Request",
            json!({"error":"invalid_grant","error_description":"private-error-description-sentinel"}).to_string(),
        ),
        3 => (
            "200 OK",
            json!({"access_token":OLD_REFRESH,"refresh_token":NEW_REFRESH,"expires_in":3600}).to_string(),
        ),
        _ => (
            "200 OK",
            json!({"access_token":NEW_REFRESH,"refresh_token":NEW_REFRESH,"expires_in":3600}).to_string(),
        ),
    }
    });
    let resolver = resolver(&path, &api.endpoint, &["one"]);
    let capture = CaptureLayer::new();
    async {
        resolver.resolve(&drn("one")).await.unwrap();
        expired(&path);
        assert_eq!(
            resolver.resolve(&drn("one")).await.unwrap_err().category,
            "reauthorization-required"
        );
        assert_eq!(
            resolver.resolve(&drn("one")).await.unwrap_err().category,
            "reauthorization-required"
        );
        let stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(stored["state"], "sealed");
        assert_eq!(api.requests().len(), 2);
        for _ in 0..2 {
            assert_eq!(
                resolver.resolve(&drn("one")).await.unwrap_err().category,
                "reauthorization-required"
            );
        }
        assert_eq!(api.requests().len(), 2);
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    let recorded = format!("{} {}", capture.spans_text(), capture.events_text());
    for secret in [
        OLD_REFRESH,
        NEW_REFRESH,
        NEW_ACCESS,
        "old-access-private-sentinel",
        "private-error-description-sentinel",
        "public-client-id",
    ] {
        assert!(!recorded.contains(secret), "trace disclosed {secret}");
    }
    assert!(recorded.contains("reauth-required"), "{recorded}");
    assert_eq!(api.requests().len(), 2);
}

#[tokio::test]
async fn a_record_shared_by_three_entries_reports_all_three() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let mut file = map(&path, "https://one.example/token", None);
    file.secrets[1].source = Some(source(&path, "https://two.example/token"));
    let mut third = file.secrets[0].clone();
    third.drn = drn("three");
    third.source = serde_json::from_value(json!({
        "kind": "oauth2Refresh",
        "recordPath": path,
        "tokenEndpoint": "https://one.example/token",
        "clientId": "other-client-id"
    }))
    .unwrap();
    third.bindings[0].id = "third".to_owned();
    file.secrets.push(third);
    let Err(SecretMapError::Validation { problems }) = validate_map(
        file,
        &dir.path().join("map.json"),
        rustix::process::geteuid().as_raw(),
    )
    .await
    else {
        panic!("a record cannot serve multiple entries");
    };
    assert!(
        problems.iter().any(|problem| {
            problem.contains(&path.display().to_string())
                && ["one", "two", "three"]
                    .iter()
                    .all(|name| problem.contains(drn(name).as_str()))
        }),
        "{problems:?}"
    );
}

#[tokio::test]
async fn unsafe_present_seed_refuses_at_boot_but_missing_seed_allows_live_record() {
    let dir = tempfile::tempdir().unwrap();
    let record = dir.path().join("record.json");
    let seed = dir.path().join("seed");
    write_record(&record, u64::MAX);
    let mut file = map(&record, "https://example.org/token", None);
    let mut source = source_value(&record, "https://example.org/token");
    source["seedPath"] = json!(seed);
    file.secrets[0].source = serde_json::from_value(source).unwrap();
    let map_path = dir.path().join("map.json");
    assert!(
        validate_map(file.clone(), &map_path, rustix::process::geteuid().as_raw())
            .await
            .is_ok()
    );
    let api = TokenApi::serving(|_| success());
    let resolver = seeded_resolver(&record, &seed, &api.endpoint);
    let entry = resolver.entries.get(&drn("one")).unwrap();
    assert_eq!(
        resolver
            .resolve_source(&entry.source, &entry.client)
            .await
            .unwrap(),
        b"old-access-private-sentinel"
    );
    assert!(api.requests().is_empty());
    write_seed(&seed, "seed-one");
    fs::set_permissions(&seed, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(matches!(
        validate_map(file, &map_path, rustix::process::geteuid().as_raw()).await,
        Err(SecretMapError::Validation { .. })
    ));
}

#[tokio::test]
async fn every_listed_reauthorization_code_seals() {
    for code in [
        "invalid_grant",
        "refresh_token_reused",
        "refresh_token_invalidated",
        "refresh_token_expired",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("record.json");
        expired(&path);
        let api =
            TokenApi::serving(move |_| ("400 Bad Request", json!({"error":code}).to_string()));
        let resolver = resolver(&path, &api.endpoint, &["one"]);
        assert_eq!(
            resolver.resolve(&drn("one")).await.unwrap_err().category,
            "reauthorization-required"
        );
        assert_eq!(
            resolver.resolve(&drn("one")).await.unwrap_err().category,
            "reauthorization-required"
        );
        assert_eq!(api.requests().len(), 1);
    }
}

#[tokio::test]
async fn a_refused_refresh_logs_status_and_only_known_error_codes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let api = TokenApi::serving(|n| {
        let (status, code) = match n {
            1 => ("429 Too Many Requests", "too_many_requests"),
            2 => ("401 Unauthorized", "invalid_client"),
            _ => ("400 Bad Request", NEW_ACCESS),
        };
        (
            status,
            json!({"error":code, "access_token":NEW_ACCESS,
            "error_description":"private-description", "refresh_token":OLD_REFRESH})
            .to_string(),
        )
    });
    let resolver = resolver(&path, &api.endpoint, &["one"]);
    let capture = CaptureLayer::new();
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::registry()
            .with(tracing_subscriber::filter::LevelFilter::INFO)
            .with(capture.clone()),
    );
    for (status, code) in [
        ("429", Some("too_many_requests")),
        ("401", Some("invalid_client")),
        ("400", None),
    ] {
        assert_eq!(
            resolver.resolve(&drn("one")).await.unwrap_err().category,
            "rejected"
        );
        let events = capture.events_where("credential", &[("http.response.status_code", status)]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].field("error.code"), code);
    }
    for private in [
        NEW_ACCESS,
        OLD_REFRESH,
        "private-description",
        api.endpoint.as_str(),
    ] {
        assert!(!capture.text().contains(private));
    }
}

#[tokio::test]
async fn transient_oauth_failures_do_not_seal_and_can_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let api = TokenApi::serving(|count| match count {
        1 => ("403 Forbidden", "not json".to_owned()),
        2 => ("400 Bad Request", json!({"error":"other_code"}).to_string()),
        3 => ("500 Internal Server Error", "unavailable".to_owned()),
        _ => success(),
    });
    let resolver = resolver(&path, &api.endpoint, &["one"]);
    for category in ["rejected", "rejected", "transport"] {
        assert_eq!(
            resolver.resolve(&drn("one")).await.unwrap_err().category,
            category
        );
        let stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(stored["state"], "live");
    }
    assert!(resolver.resolve(&drn("one")).await.is_ok());
    assert_eq!(api.requests().len(), 4);
}

#[tokio::test]
async fn injected_clock_drives_record_expiry_and_refresh_time() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let api = TokenApi::serving(|_| {
        (
            "200 OK",
            json!({"access_token":NEW_ACCESS,"refresh_token":NEW_REFRESH,"expires_in":7200})
                .to_string(),
        )
    });
    let now = Arc::new(std::sync::atomic::AtomicU64::new(100));
    let inputs = super::oauth2::RefreshInputs {
        credential: None,
        path: path.clone(),
        seed_path: None,
        endpoint: api.endpoint.clone(),
        client_id: "public-client-id".to_owned(),
        timeout: Duration::from_secs(5),
        uid: rustix::process::geteuid().as_raw(),
        client: reqwest::Client::new(),
        clock: Arc::new({
            let now = Arc::clone(&now);
            move || now.load(Ordering::SeqCst)
        }),
        scheduled: false,
    };
    assert_eq!(
        super::oauth2::resolve_with_clock(inputs, None,)
            .await
            .unwrap(),
        NEW_ACCESS.as_bytes()
    );
    let record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(record["lastRefresh"], 100);
    assert_eq!(record["expiresAt"], 7300);
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test]
async fn reflected_seed_seals_due_live_without_serving_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    let seed = dir.path().join("seed");
    let seed_value = "new-seed-private-sentinel";
    write_seed(&seed, seed_value);
    expired(&path);
    let mut live: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    live["adoptedSeedSha256"] = json!(super::hex_sha256(seed_value.as_bytes()));
    fs::write(&path, live.to_string()).unwrap();
    let api = TokenApi::serving(|_| {
        (
            "200 OK",
            json!({"access_token":"new-seed-private-sentinel","refresh_token":NEW_REFRESH,"expires_in":7200}).to_string(),
        )
    });
    let resolver = seeded_resolver(&path, &seed, &api.endpoint);
    assert_eq!(
        resolver.resolve(&drn("one")).await.unwrap_err().category,
        "bootstrap-reflected"
    );
    assert_eq!(api.requests().len(), 1);
    assert!(content(&api.requests()[0]).contains("refresh_token=old-refresh-private-sentinel"));
    let stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored["state"], "sealed");
    assert_eq!(stored["cause"], "bootstrap-reflected");
    assert_eq!(
        resolver.resolve(&drn("one")).await.unwrap_err().category,
        "reauthorization-required"
    );
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test]
async fn reflected_refresh_seals_without_returning_access() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("record.json");
    expired(&path);
    let api = TokenApi::serving(|_| {
        (
            "200 OK",
            json!({"access_token":OLD_REFRESH,"refresh_token":NEW_REFRESH,"expires_in":7200})
                .to_string(),
        )
    });
    let resolver = resolver(&path, &api.endpoint, &["one"]);
    let capture = CaptureLayer::new();
    assert_eq!(
        resolver
            .resolve(&drn("one"))
            .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
            .await
            .unwrap_err()
            .category,
        "bootstrap-reflected"
    );
    assert_eq!(
        capture
            .events_where(
                "dekopon_brokerd::audit",
                &[
                    ("audit.event", "broker.credential.sealed"),
                    ("cause", "bootstrap-reflected")
                ]
            )
            .len(),
        1
    );
    assert_eq!(
        resolver.resolve(&drn("one")).await.unwrap_err().category,
        "reauthorization-required"
    );
    let stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(stored["cause"], "bootstrap-reflected");
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test]
async fn a_seed_path_must_be_absolute_and_distinct_from_the_record() {
    let dir = tempfile::tempdir().unwrap();
    let record = dir.path().join("record.json");
    let map_path = dir.path().join("map.json");
    for seed in [
        Path::new("relative-seed"),
        record.as_path(),
        map_path.as_path(),
    ] {
        let mut file = map(&record, "https://example.org/token", None);
        let mut source = source_value(&record, "https://example.org/token");
        source["seedPath"] = json!(seed);
        file.secrets[0].source = serde_json::from_value(source).unwrap();
        assert!(matches!(
            validate_map(file, &map_path, rustix::process::geteuid().as_raw()).await,
            Err(SecretMapError::Validation { .. })
        ));
    }
}

#[tokio::test]
async fn the_record_path_cannot_be_the_map_or_a_bootstrap_file() {
    let dir = tempfile::tempdir().unwrap();
    let map_path = dir.path().join("map.json");
    let endpoint = "https://example.org/token";
    for (map_file, needle) in [
        (map(&map_path, endpoint, None), "secret material"),
        (
            map(
                &dir.path().join("bootstrap.json"),
                endpoint,
                Some(&dir.path().join("bootstrap.json")),
            ),
            "bootstrap credential",
        ),
    ] {
        let Err(SecretMapError::Validation { problems }) =
            validate_map(map_file, &map_path, rustix::process::geteuid().as_raw()).await
        else {
            panic!("collision must fail")
        };
        assert!(
            problems.iter().any(|problem| problem.contains(needle)),
            "{problems:?}"
        );
    }
}
