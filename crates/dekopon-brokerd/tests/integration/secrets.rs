#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]
#![allow(clippy::unwrap_used)]

use std::{
    fs,
    io::{BufRead as _, Read as _, Write as _},
    os::unix::fs::{FileTypeExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_broker_protocol::{
    Attestation, BrokerClient, FrameLimits, InvocationRequest, TraceParent,
};
use dekopon_capability::{InvocationOutcome, InvocationResult};
use dekopon_core::{AttestedSubject, SecretUseProposal};
use dekopon_model_auth::claude::setup_token;
use dekopon_test_support::{LoopbackServer, provider_fixture};
use rustix::{
    fs::{Mode, OFlags},
    pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt},
    termios::{LocalModes, tcgetattr},
};
use serde_json::{Value, json};
use tokio::io::AsyncReadExt as _;

const GOOD: &str = "drn:secret:api/good";
const UNANSWERED: &str = "drn:secret:api/unanswered";
const REFUSED: &str = "drn:secret:api/refused";
const SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";
const FIXTURE: &str = "made-up-fixture";

const WAIT: &str = "login: The login service didn't answer. Try again in a few minutes.";
const ONCE_MORE: &str = "login: The login service refused. Try once more; if it refuses again, the operator has to look.";
const OPERATOR: &str = "login: This login needs the operator. Trying again won't help.";

struct Unusable {
    drn: &'static str,
    contents: Option<&'static str>,
    reason: &'static str,
    error: &'static str,
    logged: &'static str,
}

const UNUSABLE: [Unusable; 6] = [
    Unusable {
        drn: "drn:secret:api/missing",
        contents: None,
        reason: "missing: No such file or directory",
        error: "secret-resolution",
        logged: "resolution failed (missing)",
    },
    Unusable {
        drn: "drn:secret:api/blank",
        contents: Some("\n"),
        reason: "source value is empty",
        error: "secret-resolution",
        logged: "resolution failed (empty)",
    },
    Unusable {
        drn: "drn:secret:api/short",
        contents: Some("made-up-fixture"),
        reason: "token secret is shorter than the 16-byte minimum",
        error: "secret-credential",
        logged: "shorter than the 16-byte minimum",
    },
    Unusable {
        drn: "drn:secret:api/pem",
        contents: Some(
            "-----BEGIN PRIVATE KEY-----\nmade-up-fixture-body\n-----END PRIVATE KEY-----\n",
        ),
        reason: "free of whitespace or controls",
        error: "secret-credential",
        logged: "free of whitespace or controls",
    },
    Unusable {
        drn: "drn:secret:api/unrendered",
        contents: Some("{{ .Values.made-up-fixture-key }}"),
        reason: "free of whitespace or controls",
        error: "secret-credential",
        logged: "free of whitespace or controls",
    },
    Unusable {
        drn: "drn:secret:api/unseeded",
        contents: None,
        reason: "neither the record nor a seed file exists",
        error: "secret-resolution",
        logged: "resolution failed (missing)",
    },
];

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        if self.0.try_wait().unwrap().is_none() {
            self.0.kill().unwrap();
        }
        self.0.wait().unwrap();
    }
}

fn write_owner_only(path: &Path, contents: &[u8]) {
    fs::write(path, contents).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

struct Fixture {
    root: tempfile::TempDir,
    entries: Vec<Value>,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        Self {
            root,
            entries: Vec::new(),
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn name(drn: &str) -> &str {
        drn.rsplit('/').next().unwrap()
    }

    fn bind(&mut self, drn: &str, authority: &str, source: Value) {
        self.entries.push(json!({
            "drn": drn,
            "source": source,
            "destinations": [authority],
            "bindings": [{
                "id": Self::name(drn),
                "capabilities": ["http-probe.fetch"],
                "sink": "httpBearer",
                "allowedHosts": [authority],
                "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": "/"}],
            }],
        }));
    }

    fn file(&mut self, drn: &str, authority: &str, contents: Option<&str>) {
        let path = self.path(Self::name(drn));
        if let Some(contents) = contents {
            write_owner_only(&path, contents.as_bytes());
        }
        self.bind(drn, authority, json!({"kind": "secureFile", "path": path}));
    }

    fn oauth(&mut self, drn: &str, authority: &str, endpoint: &str, seed: Option<&str>) {
        let name = Self::name(drn);
        let seed_path = self.path(&format!("{name}.seed"));
        if let Some(seed) = seed {
            write_owner_only(&seed_path, seed.as_bytes());
        }
        let source = json!({
            "kind": "oauth2Refresh",
            "recordPath": self.path(&format!("{name}.json")),
            "seedPath": seed_path,
            "tokenEndpoint": endpoint,
            "clientId": "public-client-id",
        });
        self.bind(drn, authority, source);
    }

    fn write_map(&self, revision: &str) {
        write_owner_only(
            &self.path("secret-map.yaml"),
            json!({
                "apiVersion": "dekopon.dev/secret-map/v1alpha1",
                "mapRevision": revision,
                "secrets": self.entries,
            })
            .to_string()
            .as_bytes(),
        );
    }

    fn finish(&self, authority: &str) -> PathBuf {
        let provider = self.path("http-probe-provider.wasm");
        write_owner_only(
            &provider,
            &fs::read(provider_fixture("http-probe-provider.wasm")).unwrap(),
        );
        let drns = self.entries.iter().map(|entry| &entry["drn"]);
        self.write_map("test");
        write_owner_only(
            &self.path("policies.cedar"),
            br#"@id("alice-prompts")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"fetcher");
@id("alice-fetches")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"http-probe.fetch",
       resource == Dekopon::Provider::"http-probe");
@id("alice-picks")
permit(principal == Dekopon::Principal::"alice",
       action == Dekopon::Action::"secret.use",
       resource);"#,
        );
        let config = self.path("broker.json");
        write_owner_only(
            &config,
            json!({
                "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
                "socketPath": "broker.sock",
                "policiesPath": "policies.cedar",
                "secretMapPath": "secret-map.yaml",
                "providers": [provider],
                "identities": [{
                    "uid": dekopon_brokerd::current_uid(),
                    "principal": "gateway",
                    "actor": {"type": "service", "principal": "gateway"},
                    "attestor": {},
                }],
                "principals": {"alice": {"subjects": [SUBJECT]}},
                "agents": {"fetcher": {"credentials": {
                    "http-probe": {"pick": drns.collect::<Vec<_>>()},
                }}},
                "capabilities": {"http-probe": {"capabilities": {"http-probe.fetch": {
                    "constraints": {"timeoutMs": 30000, "http": {
                        "allowedHosts": [authority],
                        "allowedMethods": ["GET"],
                        "allowPlaintextLoopback": true,
                        "maxRequests": 1,
                        "maxRequestBytes": 1024,
                        "maxResponseBytes": 65536,
                    }},
                }}}},
            })
            .to_string()
            .as_bytes(),
        );
        config
    }

    fn log(&self) -> String {
        fs::read_to_string(self.path("broker.log")).unwrap()
    }

    async fn logged(&self, event: &str, drn: &str) -> String {
        let until = Instant::now() + Duration::from_secs(30);
        loop {
            let log = self.log();
            let named = |line: &&str| line.contains(event) && line.contains(drn);
            match log.lines().filter(named).count() {
                0 => assert!(Instant::now() < until, "no {event} names {drn}: {log}"),
                count => {
                    assert_eq!(count, 1, "{event} names {drn}: {log}");
                    return log;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn check(&self, config: &Path) -> (Value, String) {
        self.check_with(config, &["--materialized"])
    }

    fn check_with(&self, config: &Path, options: &[&str]) -> (Value, String) {
        let output = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
            .arg("check")
            .arg(config)
            .args(options)
            .arg("--output=json")
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let report: Value = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|error| panic!("{error}: {text}"));
        assert_eq!(output.status.success(), report["ok"] == true, "{text}");
        (report, text)
    }

    fn refused_map(&self, config: &Path, causes: &[&str]) -> Value {
        let boot = boot_refusal(config);
        let (ordinary, checked) = self.check_with(config, &[]);
        let (materialized, preflight) = self.check(config);
        for text in [&boot, &checked, &preflight] {
            assert!(!text.contains(FIXTURE));
        }
        for cause in causes {
            assert!(boot.contains(cause), "{boot}");
            for report in [&ordinary, &materialized] {
                assert_eq!(report["ok"], false, "{report}");
                assert!(
                    report["problems"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|problem| problem.as_str().unwrap().contains(cause)),
                    "{report}"
                );
            }
        }
        materialized
    }

    async fn serve(&self, config: &Path) -> Process {
        let log = fs::File::create(self.path("broker.log")).unwrap();
        let mut process = Process(
            Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
                .arg("--config")
                .arg(config)
                .env(
                    "RUST_LOG",
                    "info,dekopon_broker=trace,dekopon_brokerd=trace",
                )
                .stdin(Stdio::null())
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap(),
        );
        let until = Instant::now() + Duration::from_secs(120);
        while !self.log().contains("broker_started") {
            assert!(
                process.0.try_wait().unwrap().is_none(),
                "the broker exited: {}",
                self.log()
            );
            assert!(Instant::now() < until, "broker readiness: {}", self.log());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        process
    }

    async fn call(&self, drn: &str, uri: &str) -> (InvocationResult, String) {
        let client = BrokerClient::new(
            self.path("broker.sock"),
            dekopon_brokerd::current_uid(),
            FrameLimits::default(),
        )
        .unwrap();
        let (stdout, reader) = std::os::unix::net::UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        let mut reader = tokio::net::UnixStream::from_std(reader).unwrap();
        let mut output = String::new();
        let (response, read) = tokio::join!(
            client.invoke(
                Some(Attestation::for_subject(
                    AttestedSubject::one(SUBJECT.parse().unwrap()).unwrap(),
                    "fetcher".parse().unwrap(),
                )),
                InvocationRequest {
                    id: Self::name(drn).parse().unwrap(),
                    capability: "http-probe.fetch".parse().unwrap(),
                    trace_parent: TraceParent::new([1; 16], [1; 8], 1).unwrap(),
                    memory: None,
                    secret_use: Some(SecretUseProposal::HttpBearer {
                        secret: drn.parse().unwrap(),
                    }),
                    input: json!({"uri": uri, "method": "GET"}),
                },
                dekopon_broker_protocol::InvokeAssets {
                    streams: Some(dekopon_broker_protocol::Streams {
                        stdin: None,
                        stdout: stdout.into(),
                    }),
                    ..Default::default()
                },
                async |_upcall| unreachable!(),
            ),
            reader.read_to_string(&mut output),
        );
        read.unwrap();
        (response.unwrap().result, output)
    }
}

fn answer(status: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

#[tokio::test]
async fn an_unusable_secret_is_named_by_the_check_the_boot_log_and_the_failed_call() {
    let api = LoopbackServer::once(&answer("200 OK", "{}"));
    let silent = LoopbackServer::once(&answer("503 Service Unavailable", "{}"));
    let refusing =
        LoopbackServer::once(&answer("400 Bad Request", r#"{"error":"invalid_request"}"#));
    let authority = api.authority().to_owned();
    let mut fixture = Fixture::new();
    fixture.file(GOOD, &authority, Some("made-up-fixture-good-key\n"));
    fixture.oauth(
        UNANSWERED,
        &authority,
        &silent.url(),
        Some("made-up-fixture-seed-one\n"),
    );
    fixture.oauth(
        REFUSED,
        &authority,
        &refusing.url(),
        Some("made-up-fixture-seed-two\n"),
    );
    for unusable in &UNUSABLE {
        if unusable.drn.ends_with("unseeded") {
            fixture.oauth(unusable.drn, &authority, &silent.url(), None);
        } else {
            fixture.file(unusable.drn, &authority, unusable.contents);
        }
    }
    let config = fixture.finish(&authority);

    let (report, checked) = fixture.check(&config);
    let problems = report["problems"].as_array().unwrap();
    assert_eq!(problems.len(), UNUSABLE.len(), "{checked}");
    for unusable in &UNUSABLE {
        let named = problems
            .iter()
            .filter(|problem| {
                let text = problem.to_string();
                text.contains(unusable.drn) && text.contains(unusable.reason)
            })
            .count();
        assert_eq!(named, 1, "{}: {checked}", unusable.drn);
    }

    let _broker = fixture.serve(&config).await;
    let booted = fixture.log();
    let warned = |drn: &str| {
        booted
            .lines()
            .filter(|line| line.contains("WARN") && line.contains(drn))
            .collect::<Vec<_>>()
    };
    for unusable in &UNUSABLE {
        let warnings = warned(unusable.drn);
        assert_eq!(warnings.len(), 1, "{}: {booted}", unusable.drn);
        assert!(warnings[0].contains(unusable.reason), "{}", warnings[0]);
    }
    for usable in [GOOD, UNANSWERED, REFUSED] {
        assert!(warned(usable).is_empty(), "{usable}: {booted}");
    }

    let uri = format!("http://{authority}/");
    let (good, output) = fixture.call(GOOD, &uri).await;
    assert_eq!(good.outcome, InvocationOutcome::Succeeded, "{good:?}");
    assert!(
        api.request_text()
            .contains("authorization: Bearer made-up-fixture-good-key\r\n")
    );
    assert!(output.contains("200"), "{output}");
    let mut results = vec![format!("{good:?}{output}")];
    let failures = UNUSABLE
        .iter()
        .map(|unusable| (unusable.drn, unusable.error, unusable.logged, OPERATOR))
        .chain([
            (
                UNANSWERED,
                "secret-resolution",
                "resolution failed (transport)",
                WAIT,
            ),
            (
                REFUSED,
                "secret-resolution",
                "resolution failed (rejected)",
                ONCE_MORE,
            ),
        ]);
    for (drn, error, reason, sentence) in failures {
        let (result, output) = fixture.call(drn, &uri).await;
        assert_eq!(result.outcome, InvocationOutcome::Failed, "{result:?}");
        assert_eq!(result.error.as_deref(), Some(error), "{drn}");
        assert_eq!(result.detail.as_ref().unwrap().to_string(), sentence);
        let read = format!("{result:?}{output}");
        assert!(!read.contains("drn:secret"), "{read}");
        results.push(read);

        let event = match error {
            "secret-resolution" => "broker_secret_resolution_failed",
            _ => "broker_secret_credential_failed",
        };
        let log = fixture.logged(event, drn).await;
        assert!(
            log.lines()
                .any(|line| line.contains(event) && line.contains(drn) && line.contains(reason)),
            "{drn}: {log}"
        );
        assert_eq!(
            log.lines()
                .filter(|line| {
                    line.contains("secret_source_resolution_failed")
                        || line.contains("secret_projection_failed")
                })
                .filter(|line| line.contains(drn))
                .count(),
            usize::from(error == "secret-resolution"),
            "{drn}: {log}"
        );
    }
    let log = fixture.log();
    let absent = UNUSABLE[0].drn;
    let absent_file = fixture.path(Fixture::name(absent));
    assert!(
        log.lines().any(|line| {
            line.contains("secret_source_resolution_failed")
                && line.contains(absent)
                && line.contains(&format!("could not read {}", absent_file.display()))
                && line.contains("No such file or directory")
        }),
        "{log}"
    );
    for seen in [&checked, &log, &results.concat()] {
        assert!(!seen.contains(FIXTURE), "{seen}");
    }
}

fn refused_files(root: &Path) -> [(PathBuf, String); 4] {
    let uid = dekopon_brokerd::current_uid();
    let [readable, linked, absent] =
        ["readable", "linked", "absent"].map(|name| root.join(format!("{name}.key")));
    let target = root.join("target.key");
    for path in [&readable, &target] {
        write_owner_only(path, b"made-up-fixture-good-key\n");
    }
    fs::set_permissions(&readable, fs::Permissions::from_mode(0o644)).unwrap();
    std::os::unix::fs::symlink(&target, &linked).unwrap();
    // Changing a file's owner needs root, so anyone else borrows a file root already owns.
    let (foreign, owner) = if uid == 0 {
        let foreign = root.join("foreign.key");
        write_owner_only(&foreign, b"made-up-fixture-good-key\n");
        std::os::unix::fs::chown(&foreign, Some(1), None).unwrap();
        (foreign, 1)
    } else {
        (PathBuf::from("/etc/hosts"), 0)
    };
    [
        (
            readable,
            "has mode 0644; a private file needs mode 0600".to_owned(),
        ),
        (foreign, format!("is owned by uid {owner}, not uid {uid}")),
        (absent, "No such file or directory".to_owned()),
        (linked, "is a symbolic link, not a regular file".to_owned()),
    ]
    .map(|(path, cause)| {
        let separator = if cause.starts_with("No such") {
            ": "
        } else {
            " "
        };
        let sentence = format!("{}{separator}{cause}", path.display());
        (path, sentence)
    })
}

fn boot_refusal(config: &Path) -> String {
    let boot = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
        .arg("--config")
        .arg(config)
        .output()
        .unwrap();
    assert!(!boot.status.success());
    format!(
        "{}{}",
        String::from_utf8_lossy(&boot.stdout),
        String::from_utf8_lossy(&boot.stderr)
    )
}

#[tokio::test]
async fn a_refused_key_file_is_named_with_its_own_cause_by_the_check_and_at_boot() {
    let mut fixture = Fixture::new();
    let files = refused_files(fixture.root.path());
    for (number, (path, _)) in files.iter().enumerate() {
        fixture.bind(
            &format!("drn:secret:api/key-{number}"),
            "api.example.test",
            json!({"kind": "secureFile", "path": path}),
        );
    }
    let config = fixture.finish("api.example.test");
    let (report, checked) = fixture.check(&config);
    let problems = report["problems"].as_array().unwrap();
    assert_eq!(problems.len(), files.len(), "{checked}");
    let _broker = fixture.serve(&config).await;
    let booted = fixture.log();
    for (number, (_, sentence)) in files.iter().enumerate() {
        let drn = format!("drn:secret:api/key-{number}");
        let problem = problems[number].to_string();
        assert!(
            problem.contains(&drn) && problem.contains(sentence),
            "{problem}"
        );
        assert!(
            booted.lines().any(|line| line.contains("WARN")
                && line.contains(&drn)
                && line.contains(sentence)),
            "{sentence}: {booted}"
        );
    }
    for seen in [&checked, &booted] {
        assert!(!seen.contains(FIXTURE), "{seen}");
    }
}

#[test]
fn a_refused_secret_map_is_named_with_its_own_cause_by_the_check_and_at_boot() {
    let fixture = Fixture::new();
    let config = fixture.finish("api.example.test");
    let good: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    for (path, sentence) in refused_files(fixture.root.path()) {
        let mut refused = good.clone();
        refused["secretMapPath"] = json!(path);
        write_owner_only(&config, refused.to_string().as_bytes());
        let (_, checked) = fixture.check(&config);
        for seen in [checked, boot_refusal(&config)] {
            assert!(seen.contains(&sentence), "{sentence}: {seen}");
            assert!(!seen.contains(FIXTURE), "{seen}");
        }
    }
}

#[tokio::test]
async fn a_deployment_whose_secrets_are_all_good_passes_the_check_and_boots_without_a_warning() {
    let mut fixture = Fixture::new();
    fixture.file(GOOD, "api.example.test", Some("made-up-fixture-good-key\n"));
    let config = fixture.finish("api.example.test");
    let default = fs::read_to_string(&config)
        .unwrap()
        .replace("\"pick\"", "\"default\"");
    write_owner_only(&config, default.as_bytes());
    let (report, checked) = fixture.check(&config);
    assert_eq!(report["problems"], json!([]), "{checked}");
    let _broker = fixture.serve(&config).await;
    let log = fixture.log();
    assert!(
        !log.contains("\"WARN\"") && !log.contains("\"ERROR\""),
        "{log}"
    );
    assert!(!log.contains(FIXTURE), "{log}");
}

#[test]
fn check_reports_each_unmounted_login_without_reading_the_files() {
    let mut fixture = Fixture::new();
    let host = "api.example.test";
    fixture.bind(
        GOOD,
        host,
        json!({"kind":"secureFile", "path":"/run/private/key"}),
    );
    for drn in [REFUSED, UNANSWERED] {
        fixture.bind(
            drn,
            host,
            json!({
                "kind": "vaultKv1", "endpoint": "https://vault.example.test",
                "tokenFile": "/run/bootstrap", "mount": "secret", "path": "app", "key": "value",
            }),
        );
    }
    let config = fixture.finish(host);
    let list = fixture.path("mounts");
    let check = |paths: &[u8]| {
        write_owner_only(&list, paths);
        fixture
            .check_with(&config, &["--mounted-files", list.to_str().unwrap()])
            .0
    };
    let ordinary = fixture.check_with(&config, &[]).0;
    assert_eq!(ordinary["ok"], true, "{ordinary}");
    let listed = check(b"/run/private/key\n/run/bootstrap\n/run/spare\n");
    for key in ["ok", "problems", "warnings"] {
        assert_eq!(listed[key], ordinary[key], "{listed}");
    }
    let missing = |drn, path| format!("{drn} reads {path}, which is not mounted");
    let key = missing(GOOD, "/run/private/key");
    let partial = check(b"/run/bootstrap");
    assert_eq!(partial["ok"], false);
    assert_eq!(partial["problems"], json!([key]));
    assert_eq!(
        check(b"")["problems"],
        json!([
            key,
            missing(REFUSED, "/run/bootstrap"),
            missing(UNANSWERED, "/run/bootstrap"),
        ])
    );
}

#[test]
fn mounted_files_reports_the_same_missing_login_in_fresh_and_reused_stores() {
    use super::registry_ca_bundle::{responses, test_tls};

    let mut fixture = Fixture::new();
    let host = "api.example.test";
    fixture.bind(GOOD, host, json!({"kind":"secureFile", "path":"/run/key"}));
    let config = fixture.finish(host);
    let mut settings: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    settings.as_object_mut().unwrap().remove("providers");
    settings["providerSet"] = json!({"lockPath": "providers.lock.yaml", "storePath": "store"});
    write_owner_only(&config, settings.to_string().as_bytes());

    let tls = test_tls::TestTls::new();
    let (manifest, blob) = responses("http-probe-provider.wasm");
    let registry = test_tls::TokenApi::serving(&tls, vec![manifest.clone(), blob, manifest]);
    let authority = registry.endpoint.trim_start_matches("https://");
    let set = fixture.path("providers.yaml");
    let desired = format!(
        "apiVersion: dekopon.dev/provider-set/v1alpha1\nproviders:\n  - source: {authority}/test/provider:1.0.0\n"
    );
    write_owner_only(&set, desired.as_bytes());
    let bundle = fixture.path("ca.pem");
    write_owner_only(&bundle, tls.ca_pem.as_bytes());
    let list = fixture.path("mounts");
    write_owner_only(&list, b"");
    for hits in [0, 1] {
        let output = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
            .arg("check")
            .arg(&config)
            .arg("--provider-set")
            .arg(&set)
            .arg("--store")
            .arg(fixture.path("kept"))
            .arg("--mounted-files")
            .arg(&list)
            .arg("--output=json")
            .env("DEKOPON_REGISTRY_CA_BUNDLE", &bundle)
            .output()
            .unwrap();
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            report["problems"],
            json!([format!("{GOOD} reads /run/key, which is not mounted")]),
            "{report}"
        );
        assert_eq!(
            report["timings"]["validateLoad"]["compiledCacheHits"], hits,
            "{report}"
        );
    }
}

#[test]
fn mounted_files_never_echoes_inline_values_in_table_or_json() {
    let mut fixture = Fixture::new();
    let host = "api.example.test";
    fixture.bind(
        GOOD,
        host,
        json!({"kind":"secureFile", "path": format!("/run/key\n{FIXTURE}")}),
    );
    fixture.bind(
        REFUSED,
        host,
        json!({
            "kind": "vaultKv1", "endpoint": "https://vault.example.test",
            "tokenFile": FIXTURE, "mount": "secret", "path": "app", "key": "value",
        }),
    );
    fixture.bind(
        UNANSWERED,
        host,
        json!({
            "kind": "githubApp", "appId": "{{ .app }}", "installationId": 2,
            "privateKey": format!("/run/key\n{FIXTURE}"),
        }),
    );
    let config = fixture.finish(host);
    let list = fixture.path("mounts");
    write_owner_only(&list, b"");
    for app_id in [json!(2), json!("{{ .app }}")] {
        fixture.entries[2]["source"]["appId"] = app_id;
        fixture.write_map("test");
        for format in ["table", "json"] {
            let output = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
                .arg("check")
                .arg(&config)
                .arg("--mounted-files")
                .arg(&list)
                .arg("--output")
                .arg(format)
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(1));
            let text = String::from_utf8(output.stdout).unwrap();
            assert!(
                !text.contains(FIXTURE)
                    && !String::from_utf8_lossy(&output.stderr).contains(FIXTURE),
                "{format}"
            );
            for (drn, field) in [
                (GOOD, "path"),
                (REFUSED, "tokenFile"),
                (UNANSWERED, "privateKey"),
            ] {
                assert!(
                    text.contains(&format!(
                        "{drn} {field} must be a single-line absolute path"
                    )),
                    "{text}"
                );
            }
        }
    }
}

#[test]
fn mounted_files_checks_both_local_control_files_once_per_login() {
    let mut fixture = Fixture::new();
    let host = "api.example.test";
    fixture.bind(
        GOOD,
        host,
        json!({
            "kind": "signedJwt", "privateKey": "/run/key", "iss": "https://broker.example",
            "jwksUri": "/run/keys.json",
        }),
    );
    fixture.entries[0]["bindings"][0]["operation"] = json!("agent.read");
    let config = fixture.finish(host);
    let list = fixture.path("mounts");
    let missing = format!("{GOOD} reads /run/keys.json, which is not mounted");
    for (uri, paths, problems) in [
        ("/run/keys.json", "/run/key", json!([missing])),
        ("file:///run/keys%2Ejson", "/run/key", json!([missing])),
        (
            "/run/keys.json",
            "",
            json!([format!(
                "{GOOD} reads /run/key and /run/keys.json, which are not mounted"
            )]),
        ),
        (
            "file:///run/keys.json",
            "/run/key\n/run/keys.json",
            json!([]),
        ),
        ("https://broker.example/keys", "/run/key", json!([])),
        ("http://127.0.0.1/keys", "/run/key", json!([])),
        ("{{ .keys }}", "/run/key", json!([])),
        (
            "/run/key",
            "",
            json!([format!("{GOOD} reads /run/key, which is not mounted")]),
        ),
        (
            "file:///run/key%0Amarker",
            "/run/key",
            json!([format!(
                "{GOOD} jwksUri must name a local file, HTTPS URL or loopback HTTP URL on one line"
            )]),
        ),
    ] {
        fixture.entries[0]["source"]["jwksUri"] = json!(uri);
        fixture.write_map("test");
        write_owner_only(&list, paths.as_bytes());
        let (report, _) = fixture.check_with(&config, &["--mounted-files", list.to_str().unwrap()]);
        assert_eq!(report["problems"], problems, "{uri}");
    }
}

#[test]
fn mounted_files_reports_an_unreadable_list_and_map_together() {
    let fixture = Fixture::new();
    let config = fixture.finish("api.example.test");
    fs::remove_file(fixture.path("secret-map.yaml")).unwrap();
    let absent = fixture.path("missing-list");
    let (report, text) =
        fixture.check_with(&config, &["--mounted-files", absent.to_str().unwrap()]);
    assert_eq!(report["ok"], false);
    assert!(
        text.contains("invalid --mounted-files list")
            && text.contains("could not read private secret map"),
        "{text}"
    );
}

#[test]
fn both_checks_refuse_the_same_map_revisions_as_boot() {
    let mut fixture = Fixture::new();
    let host = "api.example.test";
    fixture.file(GOOD, host, Some("made-up-fixture-good-key"));
    let config = fixture.finish(host);
    let cause = "mapRevision must be nonempty and at most 128 bytes, with no leading or trailing whitespace and no ASCII control characters";
    for revision in [
        "",
        " made-up-fixture",
        "made-up-fixture ",
        "made-up-fixture\tinside",
        &format!("{FIXTURE}{}", "é".repeat(65)),
    ] {
        fixture.write_map(revision);
        fixture.refused_map(&config, &[cause]);
    }
}

#[tokio::test]
async fn both_checks_and_boot_refuse_a_relative_map_as_material_or_bootstrap() {
    let mut fixture = Fixture::new();
    let host = "api.example.test";
    fixture.file(GOOD, host, Some("made-up-fixture-good-key"));
    let token = fixture.path("bootstrap");
    write_owner_only(&token, b"made-up-fixture-bootstrap");
    fixture.bind(
        "drn:secret:api/remote",
        host,
        json!({
            "kind": "vaultKv1", "endpoint": "https://vault.example.test",
            "tokenFile": token, "mount": "secret", "path": "app", "key": "value",
        }),
    );
    let original = fixture.finish(host);
    let mut settings: Value = serde_json::from_slice(&fs::read(original).unwrap()).unwrap();
    settings["secretMapPath"] = json!("../secret-map.yaml");
    settings["policiesPath"] = json!("../policies.cedar");
    let directory = fixture.path("config");
    fs::create_dir(&directory).unwrap();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let config = directory.join("broker.json");
    write_owner_only(&config, settings.to_string().as_bytes());

    let map = fs::canonicalize(fixture.root.path())
        .unwrap()
        .join("secret-map.yaml");
    for (index, field, cause) in [
        (
            0,
            "path",
            "private secret map cannot be used as secret material",
        ),
        (
            1,
            "tokenFile",
            "private secret map cannot be used as a backend bootstrap credential",
        ),
    ] {
        let distinct = std::mem::replace(&mut fixture.entries[index]["source"][field], json!(map));
        fixture.write_map(FIXTURE);
        fixture.refused_map(&config, &[cause]);
        fixture.entries[index]["source"][field] = distinct;
    }

    fixture.write_map(FIXTURE);
    for (report, text) in [fixture.check_with(&config, &[]), fixture.check(&config)] {
        assert_eq!(report["ok"], true, "{text}");
        assert!(!text.contains(FIXTURE));
    }
    let _broker = fixture.serve(&config).await;
    assert!(!fixture.log().contains(FIXTURE));
}

#[test]
fn both_checks_name_every_owner_of_rotating_files_and_keep_material_errors() {
    let mut fixture = Fixture::new();
    let host = "chatgpt.com";
    let endpoint = LoopbackServer::until_stopped(&answer("503 Service Unavailable", "{}"));
    let record = fixture.path("first.json");
    let auth = fixture.path("one");
    let login = subscription_login();
    for name in ["first", "second"] {
        fixture.oauth(
            &format!("drn:secret:api/{name}"),
            host,
            &endpoint.url(),
            Some("made-up-fixture-seed"),
        );
    }
    for name in ["one", "two"] {
        let path = fixture.path(name);
        write_owner_only(&path, login.as_bytes());
        fixture.bind(
            &format!("drn:secret:api/{name}"),
            host,
            json!({"kind": "chatgptSubscription", "authFile": path}),
        );
    }
    fixture.file(GOOD, host, Some("made-up-fixture-good-key"));
    fixture.bind(
        "drn:secret:api/shared",
        host,
        json!({"kind": "secureFile", "path": fixture.path("good")}),
    );
    let config = fixture.finish(host);
    for (report, text) in [fixture.check_with(&config, &[]), fixture.check(&config)] {
        assert_eq!(report["ok"], true, "{text}");
    }

    fixture.entries[1]["source"]["recordPath"] = json!(record);
    fixture.entries[3]["source"]["authFile"] = json!(auth);
    fixture.write_map("test");
    let oauth = format!(
        "secret path {} is used by secret-map entries drn:secret:api/first, drn:secret:api/second",
        record.display()
    );
    let subscription = format!(
        "secret path {} is used by secret-map entries drn:secret:api/one, drn:secret:api/two",
        auth.display()
    );
    fixture.refused_map(&config, &[&oauth, &subscription]);

    fixture.entries[1]["source"]["recordPath"] = json!(fixture.path("second.json"));
    fixture.entries[5]["source"]["path"] = json!(record);
    fixture.write_map("");
    let shared = format!(
        "secret path {} is used by secret-map entries drn:secret:api/first, drn:secret:api/shared",
        record.display()
    );
    let report = fixture.refused_map(&config, &["mapRevision", &shared, &subscription]);
    assert!(
        report["problems"][0]
            .as_str()
            .unwrap()
            .contains("drn:secret:api/shared secureFile")
    );
    assert!(endpoint.recorded().is_empty());
    assert!(!record.exists());
    assert_eq!(fs::read_to_string(auth).unwrap(), login);
}

fn subscription_login() -> String {
    let payload = URL_SAFE_NO_PAD.encode(
        json!({"https://api.openai.com/auth": {"chatgpt_account_id": "acct-one"}}).to_string(),
    );
    json!({
        "version": 1,
        "access": format!("header.{payload}.made-up-fixture"),
        "refresh": "made-up-fixture-refresh",
        "expiresAt": 1,
        "accountId": "acct-one",
    })
    .to_string()
}

#[tokio::test]
async fn a_chatgpt_login_file_boot_refuses_is_named_by_the_check_with_boots_own_reason() {
    let drn = "drn:secret:chatgpt/login";
    let login = subscription_login();
    for (contents, reason) in [
        (None, Some("is not trusted input (io)")),
        (
            Some(r#"{"access": "made-up-fixture"}"#),
            Some("is not a Dekopon ChatGPT credential"),
        ),
        (Some(login.as_str()), None),
    ] {
        let mut fixture = Fixture::new();
        let path = fixture.path("auth.json");
        if let Some(contents) = contents {
            write_owner_only(&path, contents.as_bytes());
        }
        fixture.bind(
            drn,
            "chatgpt.com",
            json!({"kind": "chatgptSubscription", "authFile": path}),
        );
        let config = fixture.finish("chatgpt.com");
        let (report, checked) = fixture.check(&config);
        assert!(!checked.contains(FIXTURE), "{checked}");
        let problems = report["problems"].as_array().unwrap();
        let Some(reason) = reason else {
            assert!(problems.is_empty(), "{checked}");
            assert_eq!(fs::read_to_string(&path).unwrap(), login);
            continue;
        };
        assert_eq!(problems.len(), 1, "{checked}");
        let named = format!("{drn} authFile {} {reason}", path.display());
        assert!(problems[0].to_string().contains(&named), "{checked}");

        let booted = boot_refusal(&config);
        assert!(booted.contains(&named), "{booted}");
        assert!(!booted.contains(FIXTURE), "{booted}");
    }
}

const TYPED: &str = "drn:secret:api/typed";

fn set_command(config: &Path, drn: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"));
    command
        .arg("--config")
        .arg(config)
        .args(["secret", "set", drn]);
    command
}

fn set_from_pipe(config: &Path, drn: &str, key: &str) -> (bool, String) {
    let mut child = set_command(config, drn)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A name or source refused before the key is read closes the pipe first.
    if let Err(error) = child.stdin.take().unwrap().write_all(key.as_bytes()) {
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    }
    let output = child.wait_with_output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!text.contains(FIXTURE), "{text}");
    (output.status.success(), text)
}

#[tokio::test]
async fn a_running_broker_uses_a_key_set_after_it_booted_without_one() {
    let api = LoopbackServer::once(&answer("200 OK", "{}"));
    let authority = api.authority().to_owned();
    let mut fixture = Fixture::new();
    fixture.file(TYPED, &authority, None);
    let config = fixture.finish(&authority);
    let _broker = fixture.serve(&config).await;
    let uri = format!("http://{authority}/");
    let (before, _) = fixture.call(TYPED, &uri).await;
    assert_eq!(before.outcome, InvocationOutcome::Failed, "{before:?}");

    let (saved, text) = set_from_pipe(&config, TYPED, " \tmade-up-fixture-first-key \r\n\n");
    assert!(saved && text.contains(&authority), "{text}");
    let path = fixture.path("typed");
    assert_eq!(fs::read(&path).unwrap(), b"made-up-fixture-first-key");
    let mode = fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);

    let (after, _) = fixture.call(TYPED, &uri).await;
    assert_eq!(after.outcome, InvocationOutcome::Succeeded, "{after:?}");
    assert!(
        api.request_text()
            .contains("authorization: Bearer made-up-fixture-first-key\r\n")
    );
    let log = fixture.log();
    assert!(!log.contains("broker_reload"), "{log}");
    assert!(!log.contains(FIXTURE), "{log}");
}

struct Terminal {
    master: fs::File,
    side: fs::File,
    screen: String,
}

impl Terminal {
    fn open() -> Self {
        let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY).unwrap();
        grantpt(&master).unwrap();
        unlockpt(&master).unwrap();
        let name = ptsname(&master, Vec::new()).unwrap();
        let side = rustix::fs::open(&*name, OFlags::RDWR | OFlags::NOCTTY, Mode::empty()).unwrap();
        rustix::fs::fcntl_setfl(&master, OFlags::RDWR | OFlags::NONBLOCK).unwrap();
        Self {
            master: master.into(),
            side: side.into(),
            screen: String::new(),
        }
    }

    fn set(&self, config: &Path, drn: &str) -> Process {
        Process(
            set_command(config, drn)
                .stdin(self.side.try_clone().unwrap())
                .stdout(self.side.try_clone().unwrap())
                .stderr(self.side.try_clone().unwrap())
                .spawn()
                .unwrap(),
        )
    }

    fn look(&mut self) {
        let mut bytes = [0; 4096];
        match self.master.read(&mut bytes) {
            Ok(count) => self
                .screen
                .push_str(&String::from_utf8_lossy(&bytes[..count])),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => panic!("{error}: {}", self.screen),
        }
    }

    fn look_until(&mut self, wanted: &str) {
        let until = Instant::now() + Duration::from_secs(30);
        while !self.screen.contains(wanted) {
            assert!(Instant::now() < until, "no {wanted:?} on: {}", self.screen);
            self.look();
        }
    }

    fn look_until_exit(&mut self, child: &mut Process) -> bool {
        let until = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < until, "still running: {}", self.screen);
            self.look();
        };
        let mut left = [0; 4096];
        while let Ok(count @ 1..) = self.master.read(&mut left) {
            self.screen
                .push_str(&String::from_utf8_lossy(&left[..count]));
        }
        status.success()
    }

    // As a terminal emulator does, sends the rest of a long paste as the queue drains.
    fn send(&mut self, mut keys: &[u8]) {
        let until = Instant::now() + Duration::from_secs(30);
        while !keys.is_empty() {
            assert!(Instant::now() < until, "unread keys: {}", self.screen);
            match self.master.write(keys) {
                Ok(count) => keys = &keys[count..],
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => self.look(),
                Err(error) => panic!("{error}: {}", self.screen),
            }
        }
    }
}

struct AtTerminal {
    drn: &'static str,
    parts: Vec<String>,
    pause: Duration,
    outcome: &'static str,
    kept: String,
}

#[test]
fn a_key_typed_at_a_terminal_is_saved_and_never_on_the_screen() {
    const OLD: &str = "made-up-fixture-old-key";
    const PROJECTED: &str = "drn:secret:api/projected";
    let mut fixture = Fixture::new();
    fixture.file(TYPED, "api.example.test", Some(OLD));
    fixture.file(PROJECTED, "api.example.test", Some(OLD));
    fixture.entries.last_mut().unwrap()["projection"] =
        json!({"format": "json", "pointer": "/key"});
    let config = fixture.finish("api.example.test");

    let pem = format!(
        "-----BEGIN PRIVATE KEY-----\n{}-----END PRIVATE KEY-----\n",
        "made-up-fixture-body\n".repeat(240)
    );
    let (first, rest) = pem.split_at(60);
    let document = format!(
        "{{\n  \"note\": \"{}\",\n  \"key\": \"made-up-fixture-projected-key\"\n}}",
        "made-up-fixture-".repeat(300)
    );
    let (start, end) = document.split_at(2500);
    let short = Duration::from_millis(30);
    // Longer than the command waits for quiet, so only the paste marks hold the parts together.
    let long = Duration::from_millis(1500);
    let row = |drn, parts: &[&str], pause, outcome, kept: &str| AtTerminal {
        drn,
        parts: parts.iter().map(ToString::to_string).collect(),
        pause,
        outcome,
        kept: kept.to_owned(),
    };
    let marked = [
        &format!("\x1b[200~{start}"),
        &format!("{end}\x1b[20"),
        "1~\n",
    ];
    let rows = [
        row(
            TYPED,
            &["made-up-fixture short\n"],
            short,
            "whitespace",
            OLD,
        ),
        row(
            TYPED,
            &[
                "made-up-fixture-first-line\n",
                "made-up-fixture-second-line\n",
            ],
            short,
            "whitespace",
            OLD,
        ),
        row(TYPED, &[first, rest], short, "too large", OLD),
        row(
            TYPED,
            &["made-up-fixture-half", "\x03"],
            short,
            "interrupted",
            OLD,
        ),
        row(
            TYPED,
            &["wrong\x15made-up-fixture-typed-kex\x7fy\n"],
            short,
            "saved",
            "made-up-fixture-typed-key",
        ),
        row(PROJECTED, &marked, long, "saved", &document),
        row(PROJECTED, &[start, end, "\n"], short, "saved", &document),
    ];
    let mut last_screen = String::new();
    for AtTerminal {
        drn,
        parts,
        pause,
        outcome,
        kept,
    } in rows
    {
        let mut terminal = Terminal::open();
        assert!(echoes(&terminal.side));
        let mut child = terminal.set(&config, drn);
        terminal.look_until("(hidden): ");
        for shown in [drn, "api.example.test"] {
            assert!(terminal.screen.contains(shown), "{}", terminal.screen);
        }
        assert!(!echoes(&terminal.side), "{}", terminal.screen);
        for part in &parts {
            terminal.send(part.as_bytes());
            std::thread::sleep(pause);
        }
        let saved = terminal.look_until_exit(&mut child);
        let screen = &terminal.screen;
        assert!(!screen.contains(FIXTURE), "{screen}");
        assert!(echoes(&terminal.side), "the terminal shows typing again");
        rustix::fs::fcntl_setfl(&terminal.side, OFlags::RDWR | OFlags::NONBLOCK).unwrap();
        let left = (&terminal.side).read(&mut [0; 64]).unwrap_err();
        assert_eq!(
            left.kind(),
            std::io::ErrorKind::WouldBlock,
            "a later line would reach the shell"
        );
        assert_eq!(saved, outcome == "saved", "{screen}");
        assert!(screen.contains(outcome), "no {outcome:?} on: {screen}");
        let file = fixture.path(Fixture::name(drn));
        assert_eq!(fs::read_to_string(file).unwrap(), kept);
        last_screen.clone_from(screen);
    }
    let marks = ["\x1b[?2004h", "\x1b[?2004l"].map(|mark| last_screen.find(mark));
    assert!(marks[0].is_some() && marks[0] < marks[1], "{last_screen}");
}

fn echoes(terminal: &fs::File) -> bool {
    let modes = tcgetattr(terminal).unwrap().local_modes;
    modes.contains(LocalModes::ECHO)
}

#[test]
fn a_key_file_that_logins_share_must_suit_and_name_them_all() {
    const OLD: &str = r#"{"a": "made-up-fixture-old-a", "b": "made-up-fixture-old-b"}"#;
    let mut fixture = Fixture::new();
    let [a, b] = ["drn:secret:api/a", "drn:secret:api/b"];
    fixture.file(a, "a.example.test", Some(OLD));
    // The same file through a link to its folder.
    let alias = fixture.path("alias");
    std::os::unix::fs::symlink(fixture.root.path(), &alias).unwrap();
    let source = json!({"kind": "secureFile", "path": alias.join("a")});
    fixture.bind(b, "b.example.test", source);
    for (entry, pointer) in fixture.entries.iter_mut().zip(["/a", "/b"]) {
        entry["projection"] = json!({"format": "json", "pointer": pointer});
    }
    let config = fixture.finish("a.example.test");

    let (saved, text) = set_from_pipe(&config, a, r#"{"a": "made-up-fixture-new-a"}"#);
    assert!(!saved && text.contains(&format!("{b}: ")), "{text}");
    assert_eq!(fs::read_to_string(fixture.path("a")).unwrap(), OLD);

    let both = r#"{"a": "made-up-fixture-new-a", "b": "made-up-fixture-new-b"}"#;
    let (saved, text) = set_from_pipe(&config, a, both);
    let named =
        format!("Whole JSON document for {a} and {b}, sent to a.example.test, b.example.test");
    let told = format!("saved {a} and {b}, sent to a.example.test, b.example.test");
    assert!(saved && text.contains(&told), "{text}");
    assert_eq!(fs::read_to_string(fixture.path("a")).unwrap(), both);

    let mut terminal = Terminal::open();
    let _child = terminal.set(&config, a);
    terminal.look_until(&named);
}

#[test]
fn the_prompt_names_the_vm_runner_that_gets_the_key() {
    let mut fixture = Fixture::new();
    fixture.file(TYPED, "api.example.test", None);
    let binding = &mut fixture.entries[0]["bindings"][0];
    binding["sink"] = json!("vmEgressProfile");
    let config = fixture.finish("api.example.test");
    let mut terminal = Terminal::open();
    let _child = terminal.set(&config, TYPED);
    terminal.look_until("sent to api.example.test, the VM runner (hidden): ");
}

#[test]
fn a_link_at_the_key_file_is_replaced_and_its_target_gets_nothing() {
    let mut fixture = Fixture::new();
    fixture.file(TYPED, "api.example.test", None);
    let config = fixture.finish("api.example.test");
    let path = fixture.path("typed");
    let [folder, pipe] = ["folder", "pipe"].map(|name| fixture.path(name));
    fs::create_dir(&folder).unwrap();
    let made = Command::new("mkfifo").arg(&pipe).status().unwrap();
    assert!(made.success());
    // Held open for reading, so a write to the pipe would be seen instead of blocking.
    let mut reader = fs::File::from(
        rustix::fs::open(&pipe, OFlags::RDONLY | OFlags::NONBLOCK, Mode::empty()).unwrap(),
    );
    for target in [&folder, &pipe] {
        std::os::unix::fs::symlink(target, &path).unwrap();
        let (saved, text) = set_from_pipe(&config, TYPED, "made-up-fixture-linked-key\n");
        assert!(saved, "{text}");
        assert!(fs::symlink_metadata(&path).unwrap().is_file());
        assert_eq!(fs::read(&path).unwrap(), b"made-up-fixture-linked-key");
        fs::remove_file(&path).unwrap();
    }
    assert_eq!(fs::read_dir(&folder).unwrap().count(), 0);
    assert!(fs::metadata(&pipe).unwrap().file_type().is_fifo());
    assert_eq!(reader.read(&mut [0; 64]).unwrap(), 0);
}

#[test]
fn a_key_the_broker_would_refuse_is_refused_with_its_words_and_the_old_key_stays() {
    const OLD: &str = "made-up-fixture-old-key";
    let mut fixture = Fixture::new();
    fixture.file(TYPED, "api.example.test", Some(OLD));
    let projected = "drn:secret:api/projected";
    fixture.file(projected, "api.example.test", Some(OLD));
    fixture.entries.last_mut().unwrap()["projection"] =
        json!({"format": "json", "pointer": "/key"});
    let config = fixture.finish("api.example.test");

    let refused = UNUSABLE
        .iter()
        .filter_map(|unusable| Some((TYPED, unusable.contents?.to_owned(), unusable.reason)))
        .chain([
            (TYPED, String::new(), "source value is empty"),
            (
                TYPED,
                "made-up-fixture two words".to_owned(),
                "free of whitespace or controls",
            ),
            (
                TYPED,
                format!("{}made-up-fixture-key", " ".repeat(1024 * 1024)),
                "source response is too large",
            ),
            (projected, OLD.to_owned(), "source response is malformed"),
        ]);
    for (drn, key, reason) in refused {
        let (saved, text) = set_from_pipe(&config, drn, &key);
        assert!(!saved && text.contains(reason), "{reason}: {text}");
        let kept = fs::read_to_string(fixture.path(Fixture::name(drn))).unwrap();
        assert_eq!(kept, OLD, "{reason}");
    }
    let (saved, text) = set_from_pipe(
        &config,
        projected,
        r#"{"key": "made-up-fixture-projected-key"}"#,
    );
    assert!(saved, "{text}");
}

fn refused_unread(config: &Path, drn: &str) -> String {
    // The pipe stays open and empty, so a command that read the key first would never end.
    let mut child = Process(
        set_command(config, drn)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let until = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < until, "{drn} waits for a key");
        std::thread::sleep(Duration::from_millis(10));
    };
    let mut text = String::new();
    let mut stderr = child.0.stderr.take().unwrap();
    stderr.read_to_string(&mut text).unwrap();
    assert!(!status.success(), "{text}");
    text
}

#[test]
fn a_path_that_holds_something_else_is_refused_and_left_as_it_was() {
    let mut fixture = Fixture::new();
    let host = "api.example.test";
    fixture.oauth(
        "drn:secret:api/rotated",
        host,
        "https://login.example.test/",
        Some("made-up"),
    );
    let alias = fixture.path("alias");
    std::os::unix::fs::symlink(fixture.root.path(), &alias).unwrap();
    let held = [
        ("secret-map.yaml", "the secret map"),
        ("broker.json", "the broker configuration"),
        ("policies.cedar", "the policy file"),
        ("http-probe-provider.wasm", "a provider"),
        ("rotated.seed", "a file of drn:secret:api/rotated"),
        ("rotated.json", "a file of drn:secret:api/rotated"),
    ];
    let mut cases = Vec::new();
    for (index, (name, holder)) in held.into_iter().enumerate() {
        for (way, folder) in [
            ("direct", fixture.root.path().to_owned()),
            ("alias", alias.clone()),
        ] {
            let drn = format!("drn:secret:held/{way}-{index}");
            cases.push((drn, folder.join(name), holder));
        }
    }
    let real = fixture.path("real.cedar");
    for (drn, path, _) in &cases {
        fixture.bind(drn, host, json!({"kind": "secureFile", "path": path}));
    }
    let config = fixture.finish(host);
    let contents = |path: &Path| fs::read(path).ok();
    for linked in [false, true] {
        if linked {
            fs::rename(fixture.path("policies.cedar"), &real).unwrap();
            std::os::unix::fs::symlink(&real, fixture.path("policies.cedar")).unwrap();
        }
        for (drn, path, holder) in &cases {
            let before = contents(path);
            let text = refused_unread(&config, drn);
            assert!(text.contains(&format!("is also {holder};")), "{text}");
            assert_eq!(contents(path), before, "{text}");
        }
    }
}

#[test]
fn a_key_file_inside_the_configuration_folder_is_refused() {
    let mut fixture = Fixture::new();
    let folder = fixture.path("conf");
    fs::create_dir(&folder).unwrap();
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o700)).unwrap();
    let host = "api.example.test";
    let source = json!({"kind": "secureFile", "path": folder.join("api-key")});
    fixture.bind(TYPED, host, source);
    fixture.file("drn:secret:api/outside", host, None);
    let mut config: Value =
        serde_json::from_slice(&fs::read(fixture.finish(host)).unwrap()).unwrap();
    config.as_object_mut().unwrap().remove("policiesPath");
    config["secretMapPath"] = json!(fixture.path("secret-map.yaml"));
    write_owner_only(&folder.join("broker.yaml"), config.to_string().as_bytes());
    fs::rename(
        fixture.path("policies.cedar"),
        folder.join("policies.cedar"),
    )
    .unwrap();

    let text = refused_unread(&folder, TYPED);
    assert!(text.contains("in its configuration folder"), "{text}");
    let (saved, text) = set_from_pipe(&folder, "drn:secret:api/outside", "made-up-fixture-key");
    assert!(saved, "{text}");
}

#[test]
fn a_map_the_broker_would_refuse_is_refused_with_every_conflict() {
    let mut fixture = Fixture::new();
    fixture.file(TYPED, "api.example.test", None);
    fixture.file("drn:secret:API/Typed", "other.example.test", None);
    fixture.entries[0]["destinations"] = json!([]);
    let text = refused_unread(&fixture.finish("api.example.test"), TYPED);
    for problem in ["duplicate DRN", "destinations must be a nonempty list"] {
        assert!(text.contains(problem), "{text}");
    }
}

#[test]
fn setting_a_key_without_a_configuration_is_refused() {
    let output = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
        .args(["secret", "set", TYPED])
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("--config <PATH> is required"));
}

#[test]
fn a_login_the_command_cannot_fill_is_refused_before_it_reads_a_key() {
    let mut fixture = Fixture::new();
    let host = "api.example.test";
    fixture.oauth(
        "drn:secret:api/rotated",
        host,
        "https://login.example.test/",
        None,
    );
    fixture.bind(
        "drn:secret:api/relative",
        host,
        json!({"kind": "secureFile", "path": "key"}),
    );
    let absent = fixture.path("absent");
    let source = json!({"kind": "secureFile", "path": absent.join("key")});
    fixture.bind("drn:secret:api/nowhere", host, source);
    let locked = fixture.path("locked");
    fs::create_dir(&locked).unwrap();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o500)).unwrap();
    let source = json!({"kind": "secureFile", "path": locked.join("key")});
    fixture.bind("drn:secret:api/locked", host, source);
    let config = fixture.finish(host);

    let mut refused = vec![
        ("drn:secret:api/unlisted", "is not in".to_owned()),
        (
            "drn:secret:api/rotated",
            "comes from oauth2-refresh; change it there".to_owned(),
        ),
        (
            "drn:secret:api/relative",
            "must be canonical absolute".to_owned(),
        ),
        (
            "drn:secret:api/nowhere",
            format!("cannot write in {}", absent.display()),
        ),
    ];
    // Root writes in a folder of any mode.
    if dekopon_brokerd::current_uid() != 0 {
        refused.push((
            "drn:secret:api/locked",
            format!("cannot write in {}", locked.display()),
        ));
    }
    for (drn, reason) in refused {
        let text = refused_unread(&config, drn);
        assert!(text.contains(&reason), "{text}");
        assert!(text.contains(drn), "{text}");
    }
}

struct Link {
    child: Process,
    stdout: std::io::BufReader<std::process::ChildStdout>,
    url: String,
    http: reqwest::Client,
}

fn link_command(config: &Path, drn: &str, options: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"));
    command
        .arg("--config")
        .arg(config)
        .args(["secret", "link", drn])
        .args(options)
        .env_remove("DEKOPON_SECRET_PAGE_LISTEN")
        .env_remove("DEKOPON_SECRET_PAGE_URL")
        .env("RUST_LOG", "trace")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

impl Link {
    fn open(config: &Path, drn: &str, options: &[&str]) -> Self {
        let mut child = Process(link_command(config, drn, options).spawn().unwrap());
        let mut stdout = std::io::BufReader::new(child.0.stdout.take().unwrap());
        let mut url = String::new();
        stdout.read_line(&mut url).unwrap();
        Self {
            child,
            stdout,
            url: url.trim_end().to_owned(),
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
        }
    }

    fn authority(&self) -> &str {
        self.url.split('/').nth(2).unwrap()
    }

    fn connect(&self) -> std::io::Result<std::net::TcpStream> {
        std::net::TcpStream::connect(self.authority())
    }

    fn start_request(&self, length: usize) -> std::net::TcpStream {
        let mut connection = self.connect().unwrap();
        let path = self.url.split_once(self.authority()).unwrap().1;
        write!(
            connection,
            "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Length: {length}\r\n\r\n",
            self.authority()
        )
        .unwrap();
        connection
    }

    async fn paste(&self, key: &str) -> reqwest::Result<(u16, String)> {
        let answer = self.http.post(&self.url).body(encoded(key)).send().await?;
        Ok((answer.status().as_u16(), answer.text().await?))
    }

    async fn end(mut self) -> (Option<i32>, String, String) {
        let until = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = self.child.0.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < until, "the command is still running");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(self.connect().is_err(), "something still listens");
        let [mut printed, mut told] = [String::new(), String::new()];
        self.stdout.read_to_string(&mut printed).unwrap();
        let mut stderr = self.child.0.stderr.take().unwrap();
        stderr.read_to_string(&mut told).unwrap();
        for text in [&printed, &told] {
            assert!(!text.contains(FIXTURE), "{text}");
        }
        (status.code(), printed, told)
    }
}

fn encoded(key: &str) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .append_pair("key", key)
        .finish()
}

#[tokio::test]
async fn secret_set_and_link_date_pasted_claude_logins_without_echoing_them() {
    use time::OffsetDateTime;

    let mut fixture = Fixture::new();
    let host = "api.example.test";
    let path = fixture.path("typed");
    let shared = "drn:secret:api/shared";
    fixture.file(TYPED, host, Some("made-up-fixture-old-key"));
    fixture.bind(shared, host, json!({"kind": "secureFile", "path": path}));
    fixture.entries[1]["projection"] = json!({"format": "utf8"});
    let config = fixture.finish(host);
    let earliest = OffsetDateTime::now_utc().unix_timestamp();
    let check = |key: &str, output: &str| {
        assert!(!output.contains(FIXTURE));
        let bytes = fs::read(&path).unwrap();
        assert_eq!(bytes, key.as_bytes());
        let file = fs::File::open(&path).unwrap();
        let end = setup_token::expires_at(&file, &bytes).unwrap().unwrap();
        let issued = (end - time::Duration::days(365)).unix_timestamp();
        assert!((earliest..=OffsetDateTime::now_utc().unix_timestamp()).contains(&issued));
        assert!(output.contains(&format!(
            "a Claude login lasts a year, so this one ends about {} if it was made today",
            end.date()
        )));
    };
    let key = |name| format!("{}{FIXTURE}-{name}", setup_token::TOKEN_PREFIX);
    let piped = key("pipe");
    let (saved, text) = set_from_pipe(&config, TYPED, &format!(" {piped}\r\n"));
    assert!(saved);
    check(&piped, &text);

    let typed = key("terminal");
    let mut terminal = Terminal::open();
    let mut child = terminal.set(&config, shared);
    terminal.look_until("(hidden): ");
    terminal.send(format!("{typed}\n").as_bytes());
    assert!(terminal.look_until_exit(&mut child));
    check(&typed, &terminal.screen);

    let pasted = key("page");
    let link = Link::open(&config, shared, &[]);
    let (status, page) = link.paste(&pasted).await.unwrap();
    assert_eq!(status, 200);
    check(&pasted, &page);
    let (code, printed, _) = link.end().await;
    assert_eq!(code, Some(0));
    check(&pasted, &printed);

    let other = "sk-ant-api03-made-up-fixture";
    let (saved, text) = set_from_pipe(&config, TYPED, other);
    assert!(saved);
    assert_eq!(
        text,
        format!("saved {TYPED} and {shared}, sent to {host}\n")
    );
    assert_eq!(fs::read(path).unwrap(), other.as_bytes());
}

#[tokio::test]
async fn a_yaml_login_is_saved_without_promising_a_warning() {
    let mut fixture = Fixture::new();
    let host = "api.example.test";
    fixture.file(TYPED, host, None);
    fixture.entries[0]["projection"] = json!({"format": "yaml"});
    let config = fixture.finish(host);
    let link = Link::open(&config, TYPED, &[]);
    let key = format!("{}{FIXTURE}", setup_token::TOKEN_PREFIX);
    let (status, page) = link.paste(&key).await.unwrap();
    assert_eq!(status, 200);
    let (code, printed, _) = link.end().await;
    assert_eq!(code, Some(0));
    for text in [page, printed] {
        assert!(text.contains("no expiry warning will come"));
        assert!(!text.contains(FIXTURE));
    }
    let path = fixture.path("typed");
    assert_eq!(fs::read(&path).unwrap(), key.as_bytes());
    let file = fs::File::open(path).unwrap();
    assert!(matches!(
        setup_token::expires_at(&file, key.as_bytes()),
        Err(setup_token::ExpiryError::Unavailable(_))
    ));
}

#[tokio::test]
async fn one_of_ten_keys_pasted_at_once_is_saved_and_the_next_call_uses_it() {
    let api = LoopbackServer::once(&answer("200 OK", "{}"));
    let authority = api.authority().to_owned();
    let mut fixture = Fixture::new();
    fixture.file(TYPED, &authority, None);
    let config = fixture.finish(&authority);
    let _broker = fixture.serve(&config).await;
    let link = Link::open(&config, TYPED, &[]);
    let digits = link.url.rsplit('/').next().unwrap();
    assert!(digits.len() == 48 && digits.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert_eq!(
        link.url,
        format!("http://{}/secret/{digits}", link.authority())
    );

    for _ in 0..5 {
        let head = link.http.head(&link.url).send().await.unwrap();
        assert_eq!(head.status(), 200);
        let opened = link.http.get(&link.url).send().await.unwrap();
        assert_eq!(opened.status(), 200);
        for (name, value) in [
            ("cache-control", "no-store"),
            ("referrer-policy", "no-referrer"),
            ("x-robots-tag", "noindex"),
            (
                "content-security-policy",
                "default-src 'none'; form-action 'self'; frame-ancestors 'none'",
            ),
        ] {
            assert_eq!(opened.headers()[name], value);
        }
        let page = opened.text().await.unwrap();
        assert!(page.contains(TYPED) && page.contains(&authority), "{page}");
        for loading in ["<script", "src=", "href=", "url("] {
            assert!(!page.contains(loading), "{page}");
        }
    }
    let guessed = link.url.replace(digits, &"0".repeat(48));
    let guess = link
        .http
        .post(&guessed)
        .body(encoded("made-up-fixture-guessed-key"));
    assert_eq!(guess.send().await.unwrap().status(), 404);

    let (status, page) = link.paste("made-up-fixture").await.unwrap();
    assert_eq!(status, 422, "{page}");
    assert!(page.contains("shorter than the 16-byte minimum"), "{page}");
    assert!(page.contains("<form") && !page.contains(FIXTURE), "{page}");
    let path = fixture.path("typed");
    assert!(!path.exists());

    let _held_open = (link.connect().unwrap(), link.start_request(1));
    let keys: Vec<_> = (0..10)
        .map(|number| format!("made-up-fixture-raced-key-{number}"))
        .collect();
    let answers = futures_util::future::join_all(keys.iter().map(|key| link.paste(key))).await;
    let mut won = Vec::new();
    for (key, answer) in keys.iter().zip(answers) {
        // A connection the closed page never took ends in an error, which is no win either.
        match answer {
            Ok((200, page)) => {
                assert!(page.contains("Saved."), "{page}");
                won.push(key);
            }
            Ok((status, page)) => assert_eq!(status, 410, "{page}"),
            Err(_) => {}
        }
    }
    assert_eq!(won.len(), 1, "{won:?}");
    assert_eq!(&fs::read_to_string(&path).unwrap(), won[0]);
    let mode = fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    let (code, printed, told) = link.end().await;
    assert_eq!(code, Some(0), "{told}");
    assert_eq!(printed, format!("saved {TYPED}, sent to {authority}\n"));
    assert_eq!(told, "");

    let (after, _) = fixture.call(TYPED, &format!("http://{authority}/")).await;
    assert_eq!(after.outcome, InvocationOutcome::Succeeded, "{after:?}");
    let sent = format!("authorization: Bearer {}\r\n", won[0]);
    assert!(api.request_text().contains(&sent));
    assert!(!fixture.log().contains(FIXTURE));
}

#[tokio::test]
async fn an_unused_link_ends_with_one_sentence_and_a_key_finished_late_is_not_saved() {
    let mut fixture = Fixture::new();
    fixture.file(TYPED, "api.example.test", None);
    let config = fixture.finish("api.example.test");
    let link = Link::open(&config, TYPED, &["--expires", "1s"]);
    let _held_open = (link.connect().unwrap(), link.start_request(1));
    let body = encoded("made-up-fixture-late-key");
    let mut late = link.start_request(body.len());
    while link.connect().is_ok() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    late.write_all(body.as_bytes()).unwrap();
    let mut answer = String::new();
    late.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 410 "), "{answer}");
    assert!(answer.contains("this link has expired"), "{answer}");

    let (code, printed, told) = link.end().await;
    assert_eq!((code, printed.as_str()), (Some(1), ""), "{told}");
    assert_eq!(
        told,
        "dekopon-brokerd: nobody used the link within 1s; run the command again for a new one\n"
    );
    assert!(!fixture.path("typed").exists());
}

#[tokio::test]
async fn a_document_that_logins_share_keeps_its_lines_and_a_failed_save_leaves_the_link_open() {
    const DOCUMENT: &str = "a: made-up-fixture-new-a\nb: made-up-fixture-new-b";
    let mut fixture = Fixture::new();
    let folder = fixture.path("keys");
    fs::create_dir(&folder).unwrap();
    let source = json!({"kind": "secureFile", "path": folder.join("both")});
    for name in ["a", "b"] {
        let host = format!("{name}.example.test");
        fixture.bind(&format!("drn:secret:api/{name}"), &host, source.clone());
        fixture.entries.last_mut().unwrap()["projection"] =
            json!({"format": "yaml", "pointer": format!("/{name}")});
    }
    let config = fixture.finish("a.example.test");
    let link = Link::open(&config, "drn:secret:api/a", &[]);
    let page = link.http.get(&link.url).send().await.unwrap();
    let page = page.text().await.unwrap();
    for named in [
        "Whole YAML document",
        "drn:secret:api/a and drn:secret:api/b",
        "a.example.test, b.example.test",
    ] {
        assert!(page.contains(named), "{page}");
    }
    let (status, page) = link.paste(&"\r\n".repeat(1024 * 1024 + 1)).await.unwrap();
    assert_eq!(status, 422);
    assert!(page.contains("source response is too large"), "{page}");

    let pasted = DOCUMENT.replace('\n', "\r\n");
    let away = fixture.path("away");
    fs::rename(&folder, &away).unwrap();
    let (status, page) = link.paste(&pasted).await.unwrap();
    assert_eq!(status, 500, "{page}");
    assert!(
        page.contains("could not be written") && page.contains("<form"),
        "{page}"
    );
    assert!(!page.contains(folder.to_str().unwrap()), "{page}");
    fs::rename(&away, &folder).unwrap();
    let (status, page) = link.paste(&pasted).await.unwrap();
    assert_eq!(status, 200, "{page}");
    assert_eq!(fs::read_to_string(folder.join("both")).unwrap(), DOCUMENT);
    let (code, _, told) = link.end().await;
    assert_eq!(code, Some(0), "{told}");
    assert!(told.contains("could not save the key") && told.contains(folder.to_str().unwrap()));
}

#[tokio::test]
async fn a_key_whose_folder_cannot_be_synced_is_saved_once_with_a_warning() {
    // Root opens a folder of any mode.
    if dekopon_brokerd::current_uid() == 0 {
        return;
    }
    let mut fixture = Fixture::new();
    let folder = fixture.path("keys");
    fs::create_dir(&folder).unwrap();
    let source = json!({"kind": "secureFile", "path": folder.join("typed")});
    fixture.bind(TYPED, "api.example.test", source);
    let config = fixture.finish("api.example.test");
    // Files can be made and replaced here, but the folder can't be opened to sync it.
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o300)).unwrap();
    let warning = "the new key is in place, but a power failure could bring the old one back: ";

    let link = Link::open(&config, TYPED, &[]);
    let _held_open = link.start_request(1);
    let first = "made-up-fixture-first-key";
    let (status, page) = link.paste(first).await.unwrap();
    assert_eq!(status, 200, "{page}");
    // The page may already have stopped taking connections, which refuses the key as well.
    if let Ok((status, page)) = link.paste("made-up-fixture-second-key").await {
        assert_eq!(status, 410, "{page}");
    }
    let (code, printed, told) = link.end().await;
    assert_eq!(code, Some(0), "{told}");
    assert!(printed.starts_with("saved "), "{printed}");
    assert!(
        told.contains(warning) && told.lines().count() == 1,
        "{told}"
    );
    assert!(told.contains(folder.to_str().unwrap()), "{told}");
    assert_eq!(fs::read_to_string(folder.join("typed")).unwrap(), first);

    let (saved, text) = set_from_pipe(&config, TYPED, "made-up-fixture-set-key");
    assert!(
        saved && text.contains("saved ") && text.contains(warning),
        "{text}"
    );
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn a_taken_port_is_refused_without_a_link_and_the_public_address_is_printed() {
    let mut fixture = Fixture::new();
    fixture.file(TYPED, "api.example.test", None);
    let config = fixture.finish("api.example.test");
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = held.local_addr().unwrap().to_string();
    let refused = |options: &[&str], variables: &[(&str, &str)], reason: &str| {
        let output = link_command(&config, TYPED, options)
            .args(["--expires", "0s"])
            .envs(variables.iter().copied())
            .output()
            .unwrap();
        let told = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(1), "{told}");
        assert!(output.stdout.is_empty() && told.contains(reason), "{told}");
        assert!(!told.contains(FIXTURE), "{told}");
    };
    let reason = format!("cannot open the page on {taken}; another link may still be open there");
    refused(&["--listen", &taken], &[], &reason);
    refused(&[], &[("DEKOPON_SECRET_PAGE_LISTEN", &taken)], &reason);
    for base in ["dekopon.example.com:9082", "ftp://dekopon.example.com"] {
        refused(&["--url", base], &[], "must start with http:// or https://");
    }
    refused(
        &["--url", "dekopon.example.com"],
        &[],
        "must be an address such as",
    );
    for base in [
        "https://made-up-fixture-user@dekopon.example.com",
        "https://:made-up-fixture-password@dekopon.example.com",
        "https://dekopon.example.com/?made-up-fixture-query",
        "https://dekopon.example.com/#made-up-fixture-fragment",
    ] {
        let reason = "must have no user name, password, ? or #";
        refused(&["--url", base], &[], reason);
        refused(&[], &[("DEKOPON_SECRET_PAGE_URL", base)], reason);
        let help = link_command(&config, TYPED, &["--help"])
            .env("DEKOPON_SECRET_PAGE_URL", base)
            .output()
            .unwrap();
        let help = String::from_utf8(help.stdout).unwrap();
        assert!(help.contains("DEKOPON_SECRET_PAGE_URL"), "{help}");
        assert!(!help.contains(FIXTURE), "{help}");
    }

    drop(held);
    let output = link_command(&config, TYPED, &["--expires", "0s"])
        .env("DEKOPON_SECRET_PAGE_LISTEN", &taken)
        .env("DEKOPON_SECRET_PAGE_URL", "https://dekopon.example.com/")
        .output()
        .unwrap();
    let printed = String::from_utf8(output.stdout).unwrap();
    let digits = printed.strip_prefix("https://dekopon.example.com/secret/");
    assert_eq!(
        digits.map(|digits| digits.trim_end().len()),
        Some(48),
        "{printed}"
    );
}
