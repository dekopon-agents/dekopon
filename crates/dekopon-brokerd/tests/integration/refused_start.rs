#![allow(clippy::unwrap_used)]

use std::{fs, net::TcpListener, os::unix::fs::PermissionsExt as _, process::Output};

use dekopon_test_support::LoopbackServer;
use serde_json::{Value, json};

use crate::env_file::{
    broker, config_document, finished, output_text, private_directory, write_config,
    write_owner_only,
};

const MISSPELLED: &str = "sentinel-7b4e926a";

fn telemetry(endpoint: &str, timeout_ms: u64) -> Value {
    json!({"endpoint": endpoint, "serviceName": "broker-test", "exportTimeoutMs": timeout_ms})
}

fn exit_cause(log: &str) -> String {
    let exits: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .filter(|record: &Value| record["event"] == "broker_exit")
        .collect();
    let [exit] = exits.as_slice() else {
        panic!("one broker_exit record: {log}");
    };
    assert!(exit["timestamp"].is_string(), "{exit}");
    exit["error"].as_str().unwrap().to_owned()
}

fn assert_refused(output: &Output) -> String {
    assert_eq!(output.status.code(), Some(1), "{}", output_text(output));
    exit_cause(std::str::from_utf8(&output.stdout).unwrap())
}

fn assert_collected(collector: &LoopbackServer, cause: &str) {
    let exported = collector.recorded();
    let exported: Vec<_> = exported
        .iter()
        .map(|request| String::from_utf8_lossy(request))
        .collect();
    assert_eq!(
        exported
            .iter()
            .map(|request| request.matches("broker_exit").count())
            .sum::<usize>(),
        1,
        "{exported:?}"
    );
    assert!(
        exported
            .iter()
            .any(|request| request.contains("broker_exit") && request.contains(cause)),
        "{cause}: {exported:?}"
    );
    assert!(exported.iter().all(|request| !request.contains(MISSPELLED)));
}

fn collector() -> LoopbackServer {
    LoopbackServer::answering(usize::MAX, |_| {
        b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 0\r\n\r\n".to_vec()
    })
}

#[test]
fn a_refused_start_reaches_the_collector_with_the_cause_the_console_shows() {
    let absent: fn(&mut Value) = |document| {
        document["capabilities"]["cli-probe"]["capabilities"]["cli-probe.absent"] = json!({});
    };
    let misspelled: fn(&mut Value) = |document| {
        document["hostLimits"] = json!({MISSPELLED: 1});
    };
    for (break_config, expected) in [
        (absent, "cli-probe.absent"),
        (
            misspelled,
            "broker configuration in broker.json, line 1, under hostLimits: a key dekopon doesn't know",
        ),
    ] {
        let directory = private_directory();
        let collector = collector();
        let mut document = config_document(directory.path());
        document["telemetry"] = telemetry(&collector.url(), 10_000);
        break_config(&mut document);
        let config = write_config(directory.path(), &document);
        let output = finished(broker().arg("--config").arg(&config));
        let cause = assert_refused(&output);
        assert!(cause.contains(expected), "{cause}");
        assert_eq!(output.stderr, b"", "{}", output_text(&output));
        assert!(!output_text(&output).contains(MISSPELLED));
        assert_collected(&collector, &cause);
    }
}

#[test]
fn a_refused_folder_still_reaches_the_collector_its_telemetry_section_names() {
    for (name, contents, expected) in [
        (
            "capabilities.yaml",
            format!("hostLimits: {{{MISSPELLED}: 1}}"),
            "broker configuration in capabilities.yaml, under hostLimits: a key dekopon doesn't know",
        ),
        (
            "capabilities.yaml",
            format!("hostLimits: \"{MISSPELLED}\n"),
            "broker configuration in capabilities.yaml, line 2, column 1: not strict valid YAML/JSON",
        ),
        ("notes.txt", String::new(), "unrecognised entries"),
    ] {
        let directory = private_directory();
        let folder = directory.path().join("broker.d");
        fs::create_dir(&folder).unwrap();
        fs::set_permissions(&folder, fs::Permissions::from_mode(0o700)).unwrap();
        let collector = collector();
        let base = json!({
            "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
            "socketPath": directory.path().join("broker.sock"),
            "telemetry": telemetry(&collector.url(), 10_000),
        });
        write_owner_only(&folder.join("broker.yaml"), base.to_string().as_bytes());
        write_owner_only(&folder.join(name), contents.as_bytes());
        let output = finished(broker().arg("--config").arg(&folder));
        let cause = assert_refused(&output);
        assert!(cause.contains(expected), "{cause}");
        assert!(!output_text(&output).contains(MISSPELLED));
        assert_collected(&collector, &cause);
    }
}

#[test]
fn a_collector_that_never_answers_does_not_keep_a_refused_broker_alive() {
    let directory = private_directory();
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut document = config_document(directory.path());
    document["telemetry"] = telemetry(&format!("http://{}", silent.local_addr().unwrap()), 1000);
    document["hostLimits"] = json!({MISSPELLED: 1});
    let config = write_config(directory.path(), &document);
    assert_refused(&finished(broker().arg("--config").arg(&config)));
}

#[test]
fn a_log_file_leaves_the_reason_for_a_refused_start_on_stderr_too() {
    let directory = private_directory();
    let mut document = config_document(directory.path());
    document["hostLimits"] = json!({MISSPELLED: 1});
    let config = write_config(directory.path(), &document);
    let log = directory.path().join("broker.log");
    let output = finished(
        broker()
            .arg("--config")
            .arg(&config)
            .arg("--log-file")
            .arg(&log),
    );
    assert_eq!(output.status.code(), Some(1), "{}", output_text(&output));
    let cause = exit_cause(&fs::read_to_string(&log).unwrap());
    assert!(cause.contains("under hostLimits"), "{cause}");
    assert_eq!(output.stdout, b"");
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        format!("dekopon-brokerd: {cause}\n")
    );
}
