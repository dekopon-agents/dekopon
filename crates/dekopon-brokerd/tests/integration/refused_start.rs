#![allow(clippy::unwrap_used)]

use std::{
    fs,
    io::Read as _,
    net::TcpListener,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    process::Output,
    time::Duration,
};

use dekopon_test_support::LoopbackServer;
use serde_json::{Value, json};

use crate::env_file::{
    broker, config_document, finished, finished_within, output_text, private_directory,
    write_config, write_owner_only,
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

// A failure prints counts only: a request's headers can carry an ingest credential.
fn assert_collected(collector: LoopbackServer, cause: &str) {
    let exported = collector.stop();
    let bodies: Vec<_> = exported
        .iter()
        .map(|request| String::from_utf8_lossy(request))
        .map(|request| request.split_once("\r\n\r\n").unwrap().1.to_owned())
        .collect();
    let count = |text: &str| {
        bodies
            .iter()
            .map(|body| body.matches(text).count())
            .sum::<usize>()
    };
    assert_eq!(count("broker_exit"), 1);
    assert_eq!(count(cause), 1, "{cause}");
    assert_eq!(count(MISSPELLED), 0);
}

fn collector() -> LoopbackServer {
    LoopbackServer::until_stopped(
        b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
    )
}

fn broker_folder(directory: &Path, files: &[(&str, String)]) -> PathBuf {
    let folder = directory.join("broker.d");
    fs::create_dir(&folder).unwrap();
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, contents) in files {
        write_owner_only(&folder.join(name), contents.as_bytes());
    }
    folder
}

#[test]
fn a_refused_start_reaches_the_collector_with_the_cause_the_console_shows() {
    let absent: fn(&mut Value) = |document| {
        document["capabilities"]["cli-probe"]["capabilities"]["cli-probe.absent"] = json!({});
    };
    let misspelled: fn(&mut Value) = |document| {
        document["hostLimits"] = json!({MISSPELLED: 1});
    };
    for (break_config, expected, limit) in [
        // This row compiles a component with export on, which a debug build does many times
        // slower than without.
        (absent, "cli-probe.absent", Duration::from_secs(120)),
        (
            misspelled,
            "broker configuration in broker.json, line 1, under hostLimits: a key dekopon doesn't know",
            Duration::from_secs(20),
        ),
    ] {
        let directory = private_directory();
        let collector = collector();
        let mut document = config_document(directory.path());
        document["telemetry"] = telemetry(&collector.url(), 10_000);
        break_config(&mut document);
        let config = write_config(directory.path(), &document);
        let output = finished_within(broker().arg("--config").arg(&config), limit);
        let cause = assert_refused(&output);
        assert!(cause.contains(expected), "{cause}");
        assert_eq!(output.stderr, b"", "{}", output_text(&output));
        assert!(!output_text(&output).contains(MISSPELLED));
        assert_collected(collector, &cause);
    }
}

#[test]
fn a_refused_folder_still_reaches_the_collector_its_telemetry_section_names() {
    for (name, contents, beside_telemetry, expected) in [
        (
            "capabilities.yaml",
            format!("hostLimits: {{{MISSPELLED}: 1}}"),
            json!({}),
            "broker configuration in capabilities.yaml, under hostLimits: a key dekopon doesn't know",
        ),
        (
            "capabilities.yaml",
            format!("hostLimits: \"{MISSPELLED}\n"),
            json!({}),
            "broker configuration in capabilities.yaml, line 2, column 1: not strict valid YAML/JSON",
        ),
        (
            "capabilities.yaml",
            format!("{MISSPELLED}: 1\nagents: {{{MISSPELLED}: {{}}}}\n"),
            json!({MISSPELLED: 1, "agents": {MISSPELLED: {}}}),
            "an entry under agents is set in broker.yaml, capabilities.yaml; a key dekopon doesn't know is set in broker.yaml, capabilities.yaml",
        ),
        (
            "capabilities.yaml",
            format!("agents: {{{MISSPELLED}: {{secrets: {{}}}}}}\n"),
            json!({}),
            "agents.<id>.secrets is retired",
        ),
        (
            "notes.txt",
            String::new(),
            json!({}),
            "unrecognised entries",
        ),
    ] {
        for logs_to_file in [false, true] {
            let directory = private_directory();
            let collector = collector();
            let mut base = json!({
                "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
                "socketPath": directory.path().join("broker.sock"),
                "telemetry": telemetry(&collector.url(), 10_000),
            });
            base.as_object_mut()
                .unwrap()
                .extend(beside_telemetry.as_object().unwrap().clone());
            let folder = broker_folder(
                directory.path(),
                &[("broker.yaml", base.to_string()), (name, contents.clone())],
            );
            let log = directory.path().join("broker.log");
            let mut command = broker();
            command.arg("--config").arg(&folder);
            if logs_to_file {
                command.arg("--log-file").arg(&log);
            }
            let output = finished(&mut command);
            let cause = if logs_to_file {
                let logged = fs::read_to_string(&log).unwrap();
                assert!(!logged.contains(MISSPELLED), "{logged}");
                let cause = exit_cause(&logged);
                assert_eq!(
                    String::from_utf8_lossy(&output.stderr),
                    format!("dekopon-brokerd: {cause}\n")
                );
                cause
            } else {
                assert_refused(&output)
            };
            assert_eq!(output.status.code(), Some(1));
            assert!(cause.contains(expected), "{cause}");
            assert!(!output_text(&output).contains(MISSPELLED));
            assert_collected(collector, &cause);
        }
    }
}

#[test]
fn two_telemetry_sections_send_a_refused_start_to_neither_collector() {
    let directory = private_directory();
    let collectors = [collector(), collector()];
    let [old, new] = collectors
        .each_ref()
        .map(|collector| json!({"telemetry": telemetry(&collector.url(), 10_000)}).to_string());
    let folder = broker_folder(
        directory.path(),
        &[("00-old.yaml", old), ("10-new.yaml", new)],
    );
    let output = finished(broker().arg("--config").arg(&folder));
    assert_eq!(collectors.map(|collector| collector.stop().len()), [0, 0]);
    let cause = assert_refused(&output);
    assert!(
        cause.ends_with("telemetry is set in 00-old.yaml, 10-new.yaml"),
        "{cause}"
    );
}

#[test]
fn a_refused_start_that_cannot_be_exported_says_so_once() {
    let unusable = telemetry(&format!("http://user:{MISSPELLED}@127.0.0.1:1"), 1000);
    for (host_limits, unavailable) in [(json!({MISSPELLED: 1}), 1), (json!({}), 0)] {
        let directory = private_directory();
        let mut document = config_document(directory.path());
        document["telemetry"] = unusable.clone();
        document["hostLimits"] = host_limits;
        let config = write_config(directory.path(), &document);
        let output = finished(broker().arg("--config").arg(&config));
        assert_refused(&output);
        let text = output_text(&output);
        assert_eq!(
            text.matches("\"broker_telemetry_unavailable\"").count(),
            unavailable,
            "{text}"
        );
        assert_eq!(
            text.matches("must not contain username").count(),
            1,
            "{text}"
        );
        assert!(!text.contains(MISSPELLED));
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
    // The flush may take five seconds for logs, five for traces and one for the console.
    assert_refused(&finished_within(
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
