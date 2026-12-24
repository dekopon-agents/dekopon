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

struct RefusedFolder {
    name: &'static str,
    contents: String,
    beside_telemetry: Value,
    expected: &'static str,
}

impl RefusedFolder {
    fn start(&self, logs_to_file: bool) -> (LoopbackServer, String) {
        let directory = private_directory();
        let collector = collector();
        let mut base = json!({
            "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
            "socketPath": directory.path().join("broker.sock"),
            "telemetry": telemetry(&collector.url(), 10_000),
        });
        base.as_object_mut()
            .unwrap()
            .extend(self.beside_telemetry.as_object().unwrap().clone());
        let folder = broker_folder(
            directory.path(),
            &[
                ("broker.yaml", base.to_string()),
                ("policies.cedar", String::new()),
                (self.name, self.contents.clone()),
            ],
        );
        let log = directory.path().join("broker.log");
        let mut command = broker();
        command
            .env("OTEL_EXPORTER_OTLP_HEADERS", "authorization=made-up")
            .arg("--config")
            .arg(&folder);
        if logs_to_file {
            command.arg("--log-file").arg(&log);
        }
        let output = finished(&mut command);
        let text = output_text(&output);
        let cause = if logs_to_file {
            let logged = fs::read_to_string(&log).unwrap();
            assert!(!logged.contains(MISSPELLED), "{logged}");
            assert!(!logged.contains("broker_telemetry_unavailable"), "{logged}");
            let cause = exit_cause(&logged);
            assert_eq!(
                String::from_utf8_lossy(&output.stderr),
                format!("dekopon-brokerd: {cause}\n")
            );
            cause
        } else {
            assert!(!text.contains("broker_telemetry_unavailable"), "{text}");
            assert_refused(&output)
        };
        assert_eq!(output.status.code(), Some(1));
        assert!(cause.contains(self.expected), "{cause}");
        assert!(!text.contains(MISSPELLED));
        (collector, cause)
    }
}

#[test]
fn a_refused_folder_still_reaches_the_collector_its_telemetry_section_names() {
    for refused in [
        RefusedFolder {
            name: "capabilities.yaml",
            contents: format!("hostLimits: {{{MISSPELLED}: 1}}"),
            beside_telemetry: json!({}),
            expected: "broker configuration in capabilities.yaml, under hostLimits: a key dekopon doesn't know",
        },
        RefusedFolder {
            name: "capabilities.yaml",
            contents: format!("agents: {{{MISSPELLED}: {{}}}}\n"),
            beside_telemetry: json!({"agents": {MISSPELLED: {}}}),
            expected: "an entry under agents is set in broker.yaml, capabilities.yaml",
        },
        RefusedFolder {
            name: "capabilities.yaml",
            contents: format!("agents: {{{MISSPELLED}: {{secrets: {{}}}}}}\n"),
            beside_telemetry: json!({}),
            expected: "agents.<id>.secrets is retired",
        },
    ] {
        for logs_to_file in [false, true] {
            let (collector, cause) = refused.start(logs_to_file);
            assert_collected(collector, &cause);
        }
    }
}

#[test]
fn a_refused_folder_the_broker_cannot_account_for_reaches_no_collector() {
    let newer = r#"{endpoint: "http://127.0.0.1:1", serviceName: broker-test}"#;
    for refused in [
        RefusedFolder {
            name: "capabilities.yaml",
            contents: format!("hostLimits: \"{MISSPELLED}\n"),
            beside_telemetry: json!({}),
            expected: "broker configuration in capabilities.yaml, line 2, column 1: not strict valid YAML/JSON",
        },
        RefusedFolder {
            name: "capabilities.yaml",
            contents: format!("{MISSPELLED}: 1\nagents: {{{MISSPELLED}: {{}}}}\n"),
            beside_telemetry: json!({MISSPELLED: 1, "agents": {MISSPELLED: {}}}),
            expected: "an entry under agents is set in broker.yaml, capabilities.yaml; a key dekopon doesn't know is set in broker.yaml, capabilities.yaml",
        },
        RefusedFolder {
            name: "notes.txt",
            contents: String::new(),
            beside_telemetry: json!({}),
            expected: "unrecognised entries",
        },
        RefusedFolder {
            name: "telemetry.yaml",
            contents: format!("telemetry: {newer}\nstrict: \"{MISSPELLED}\n"),
            beside_telemetry: json!({}),
            expected: "broker configuration in telemetry.yaml, line 3, column 1: not strict valid YAML/JSON",
        },
        RefusedFolder {
            name: "telemetry.yml",
            contents: format!("telemetry: {newer}\n"),
            beside_telemetry: json!({}),
            expected: "unrecognised entries",
        },
        RefusedFolder {
            name: "telemetry.yaml",
            contents: format!("{MISSPELLED}: {newer}\n"),
            beside_telemetry: json!({}),
            expected: "broker configuration in telemetry.yaml, at the top level: a key dekopon doesn't know",
        },
    ] {
        for logs_to_file in [false, true] {
            let (collector, cause) = refused.start(logs_to_file);
            assert_eq!(collector.stop().len(), 0, "{cause}");
        }
    }
}

#[test]
fn two_telemetry_sections_send_a_refused_start_to_neither_collector() {
    for (first, second, one_file) in [
        ("telemetry", "telemetry", false),
        ("telemetry", "!custom telemetry", false),
        ("telemetry", "!custom telemetry", true),
    ] {
        let directory = private_directory();
        let collectors = [collector(), collector()];
        let [old, new] = [(first, &collectors[0]), (second, &collectors[1])]
            .map(|(key, collector)| format!("{key}: {}\n", telemetry(&collector.url(), 10_000)));
        let files = if one_file {
            vec![(
                "00-old.yaml",
                format!("{old}{new}hostLimits: {{{MISSPELLED}: 1}}\n"),
            )]
        } else {
            vec![("00-old.yaml", old), ("10-new.yaml", new)]
        };
        let folder = broker_folder(directory.path(), &files);
        let output = finished(
            broker()
                .env("OTEL_EXPORTER_OTLP_HEADERS", "authorization=made-up")
                .arg("--config")
                .arg(&folder),
        );
        assert_eq!(
            collectors.map(|collector| collector.stop().len()),
            [0, 0],
            "{first}, {second}, {one_file}"
        );
        let cause = assert_refused(&output);
        if !one_file {
            assert!(
                cause.ends_with("telemetry is set in 00-old.yaml, 10-new.yaml"),
                "{cause}"
            );
        }
    }
}

#[test]
fn a_lone_tagged_telemetry_section_still_names_the_collector() {
    let directory = private_directory();
    let collector = collector();
    let settings = format!(
        "!custom telemetry: {}\nhostLimits: {{{MISSPELLED}: 1}}\n",
        telemetry(&collector.url(), 10_000)
    );
    let folder = broker_folder(directory.path(), &[("broker.yaml", settings)]);
    let cause = assert_refused(&finished(broker().arg("--config").arg(&folder)));
    assert!(cause.contains("under hostLimits"), "{cause}");
    assert_collected(collector, &cause);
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
