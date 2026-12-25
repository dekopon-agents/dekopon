#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]
#![allow(clippy::unwrap_used)]

use std::{
    fs,
    os::unix::fs::PermissionsExt as _,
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
use dekopon_test_support::{LoopbackServer, provider_fixture};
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

    fn finish(&self, authority: &str) -> PathBuf {
        let provider = self.path("http-probe-provider.wasm");
        write_owner_only(
            &provider,
            &fs::read(provider_fixture("http-probe-provider.wasm")).unwrap(),
        );
        let drns = self.entries.iter().map(|entry| &entry["drn"]);
        write_owner_only(
            &self.path("secret-map.yaml"),
            json!({
                "apiVersion": "dekopon.dev/secret-map/v1alpha1",
                "mapRevision": "test",
                "secrets": self.entries,
            })
            .to_string()
            .as_bytes(),
        );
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
        let output = Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
            .arg("check")
            .arg(config)
            .args(["--materialized", "--output=json"])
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

#[tokio::test]
async fn a_chatgpt_login_file_boot_refuses_is_named_by_the_check_with_boots_own_reason() {
    let drn = "drn:secret:chatgpt/login";
    let payload = URL_SAFE_NO_PAD.encode(
        json!({"https://api.openai.com/auth": {"chatgpt_account_id": "acct-one"}}).to_string(),
    );
    let login = json!({
        "version": 1,
        "access": format!("header.{payload}.made-up-fixture"),
        "refresh": "made-up-fixture-refresh",
        "expiresAt": 1,
        "accountId": "acct-one",
    })
    .to_string();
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
