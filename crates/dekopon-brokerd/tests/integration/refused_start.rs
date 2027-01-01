#![allow(clippy::unwrap_used)]

use std::{
    fs, io::Read as _, net::TcpListener, os::unix::fs::PermissionsExt as _, process::Output,
    time::Duration,
};

use dekopon_test_support::LoopbackServer;
use serde_json::{Value, json};

use crate::env_file::{
    broker, config_document, finished, finished_within, output_text, private_directory,
    write_config, write_owner_only,
};

const ABSENT: &str = "cli-probe.absent";
// A debug build compiles a component many times slower with export on than without.
const COMPILES: Duration = Duration::from_secs(120);

fn telemetry(endpoint: &str, timeout_ms: u64) -> Value {
    json!({"endpoint": endpoint, "serviceName": "broker-test", "exportTimeoutMs": timeout_ms})
}

fn collector() -> LoopbackServer {
    LoopbackServer::until_stopped(
        b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
    )
}

fn name_an_absent_capability(document: &mut Value) {
    document["capabilities"]["cli-probe"]["capabilities"][ABSENT] = json!({});
}

fn exit_cause(log: &str) -> String {
    let exits: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|record: &Value| record["message"] == "broker.exit")
        .collect();
    let [exit] = exits.as_slice() else {
        panic!("one broker.exit record: {log}");
    };
    assert!(exit.get("event").is_none());
    exit["error"].as_str().unwrap().to_owned()
}

fn refused(output: &Output) -> String {
    assert_eq!(output.status.code(), Some(1), "{}", output_text(output));
    exit_cause(std::str::from_utf8(&output.stderr).unwrap())
}

#[test]
fn a_refused_start_reaches_the_collector_with_the_cause_stderr_shows() {
    let directory = private_directory();
    let collector = collector();
    let mut document = config_document(directory.path());
    document["telemetry"] = telemetry(&collector.url(), 10_000);
    name_an_absent_capability(&mut document);
    let config = write_config(directory.path(), &document);
    let output = finished_within(broker().arg("--config").arg(&config), COMPILES);
    let cause = refused(&output);
    assert!(cause.contains(ABSENT), "{cause}");
    assert_eq!(
        exit_cause(std::str::from_utf8(&output.stdout).unwrap()),
        cause
    );
    let exported = collector.stop();
    let bodies: Vec<_> = exported
        .iter()
        .map(|request| String::from_utf8_lossy(request))
        .collect();
    let count = |text: &str| {
        bodies
            .iter()
            .map(|body| body.matches(text).count())
            .sum::<usize>()
    };
    assert_eq!(count("broker.exit"), 2);
    assert_eq!(count(&cause), 1, "{cause}");
}

#[test]
fn a_log_file_and_stderr_both_hold_the_reason_for_a_refused_start() {
    let directory = private_directory();
    let mut document = config_document(directory.path());
    name_an_absent_capability(&mut document);
    let config = write_config(directory.path(), &document);
    let log = directory.path().join("broker.log");
    let output = finished_within(
        broker()
            .arg("--config")
            .arg(&config)
            .arg("--log-file")
            .arg(&log),
        COMPILES,
    );
    let cause = refused(&output);
    assert!(cause.contains(ABSENT), "{cause}");
    assert_eq!(exit_cause(&fs::read_to_string(&log).unwrap()), cause);
    assert_eq!(output.stdout, b"");
}

#[test]
fn a_log_filter_for_another_crate_leaves_the_reason_on_stderr() {
    let directory = private_directory();
    let mut document = config_document(directory.path());
    name_an_absent_capability(&mut document);
    let config = write_config(directory.path(), &document);
    let output = finished_within(
        broker()
            .env("RUST_LOG", "dekopon_policy=info")
            .arg("--config")
            .arg(&config),
        COMPILES,
    );
    let cause = refused(&output);
    assert!(cause.contains(ABSENT), "{cause}");
    assert_eq!(output.stdout, b"");
}

#[test]
fn settings_that_do_not_parse_are_refused_in_the_log_and_sent_nowhere() {
    let directory = private_directory();
    let collector = collector();
    let mut document = config_document(directory.path());
    document["telemetry"] = telemetry(&collector.url(), 10_000);
    document["hostLimits"] = json!({"misspelled": 1});
    let config = write_config(directory.path(), &document);
    let output = finished(broker().arg("--config").arg(&config));
    let cause = refused(&output);
    assert_eq!(
        exit_cause(std::str::from_utf8(&output.stdout).unwrap()),
        cause
    );
    assert_eq!(collector.stop().len(), 0, "{cause}");
}

#[tokio::test]
async fn a_start_refused_for_undecodable_settings_never_shows_their_bytes() {
    let sentinel = "Bearer-config-redaction-sentinel-7b4e926a";
    let root = private_directory();
    let path = root.path().join("broker.yaml");
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).unwrap();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    for document in [sentinel.to_owned(), format!("{sentinel}: true\n")] {
        write_owner_only(&path, document.as_bytes());
        write_owner_only(&directory.join("broker.yaml"), document.as_bytes());
        for input in [&path, &directory] {
            let error = dekopon_brokerd::load_storage_config(input)
                .await
                .unwrap_err();
            let output = finished(broker().arg("--config").arg(input));
            assert_eq!(output.status.code(), Some(1));
            let event: Value = serde_json::from_slice(&output.stderr)
                .expect("observed.rs emits one broker.exit JSON event");
            assert!(event.get("event").is_none());
            assert_eq!(event["message"], "broker.exit");
            assert_eq!(event["error.type"], "startup-or-serve");
            let logged = event["error"].as_str().expect("error field");
            assert!(
                logged.ends_with(&dekopon_core::cause_chain(&error)),
                "{logged}"
            );
            assert!(!logged.contains(sentinel), "{logged}");
            assert!(!String::from_utf8_lossy(&output.stdout).contains(sentinel));
            assert!(!String::from_utf8_lossy(&output.stderr).contains(sentinel));
        }
    }
}

#[test]
fn check_and_start_report_fragment_permissions_and_yaml_in_order_without_contents() {
    let root = private_directory();
    let directory = private_directory();
    let path = directory.path();
    let mut document = config_document(root.path());
    document.as_object_mut().unwrap().remove("policiesPath");
    fs::rename(
        root.path().join("policies.cedar"),
        path.join("policies.cedar"),
    )
    .unwrap();
    write_owner_only(
        &path.join("host.yaml"),
        &serde_json::to_vec(&document).unwrap(),
    );
    let [a, b, c] = ["a.yaml", "b.yaml", "c.yaml"].map(|name| path.join(name));
    write_owner_only(&c, b"value: sentinel-charlie\nitems: [\n");
    write_owner_only(&b, b"{}");
    fs::set_permissions(&b, fs::Permissions::from_mode(0o664)).unwrap();
    write_owner_only(&a, b"value: sentinel-alpha\nitems: [\n");

    let check = || finished(broker().arg("check").arg(path).args(["--output", "json"]));
    let problems = || {
        let output = check();
        let start = finished(broker().arg("--config").arg(path));
        assert_eq!(output.status.code(), Some(1));
        for result in [&output, &start] {
            assert!(!output_text(result).contains("sentinel-"));
        }
        let mut report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["ok"], false);
        let problems: Vec<String> = serde_json::from_value(report["problems"].take()).unwrap();
        let cause = refused(&start);
        assert!(cause.ends_with(&problems.join("; ")), "{cause}");
        for problem in &problems {
            assert_eq!(cause.matches(problem).count(), 1);
        }
        problems
    };
    let mixed = problems();
    assert_eq!(mixed.len(), 3, "{mixed:?}");
    assert!(mixed[0].contains("a.yaml, line 3, column 1"));
    assert!(mixed[1].contains("b.yaml has mode 0664"));
    assert!(mixed[2].contains("c.yaml, line 3, column 1"));

    fs::set_permissions(&b, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(problems(), [mixed[0].as_str(), mixed[2].as_str()]);

    for file in [&a, &b, &c] {
        fs::set_permissions(file, fs::Permissions::from_mode(0o664)).unwrap();
    }
    let permissions = problems();
    assert_eq!(permissions.len(), 3);
    for (problem, name) in permissions.iter().zip(["a.yaml", "b.yaml", "c.yaml"]) {
        assert!(problem.contains(&format!("{name} has mode 0664")));
        assert!(!problem.contains("line "));
    }
    for file in [&a, &b, &c] {
        write_owner_only(file, b"{}");
    }
    let repaired = check();
    assert!(repaired.status.success(), "{}", output_text(&repaired));
}

#[test]
fn a_collector_that_never_answers_does_not_keep_a_refused_broker_alive() {
    let directory = private_directory();
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut document = config_document(directory.path());
    document["telemetry"] = telemetry(&format!("http://{}", silent.local_addr().unwrap()), 1000);
    document["secretMapPath"] = json!(directory.path().join("absent.yaml"));
    let config = write_config(directory.path(), &document);
    // The flush may take five seconds for logs, five for traces and one for the console.
    refused(&finished_within(
        broker().arg("--config").arg(&config),
        Duration::from_secs(12),
    ));
    silent.set_nonblocking(true).unwrap();
    let (mut unanswered, _) = silent.accept().unwrap();
    let mut start = [0; 9];
    unanswered.set_nonblocking(false).unwrap();
    unanswered.read_exact(&mut start).unwrap();
    assert_eq!(&start, b"POST /v1/");
}
