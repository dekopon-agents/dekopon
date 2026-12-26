#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]
#![allow(clippy::unwrap_used)]

use parking_lot::Mutex;
use std::{
    fs,
    io::{BufRead as _, BufReader},
    os::unix::fs::PermissionsExt as _,
    path::Path,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};

use dekopon_broker_protocol::{
    Attestation, BrokerClient, FrameLimits, InvocationRequest, TraceParent,
};
use dekopon_capability::InvocationOutcome;
use dekopon_test_support::provider_fixture;
use serde_json::{Value, json};

const CLIENT_TRACE_ID: [u8; 16] = [
    0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36,
];
const CLIENT_TRACE_HEX: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        if self.0.try_wait().expect("inspect child exit").is_none() {
            self.0.kill().expect("stop fixture child");
        }
        self.0.wait().expect("reap fixture child");
    }
}

fn write_owner_only(path: &Path, contents: &[u8]) {
    fs::write(path, contents).expect("write fixture");
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure fixture");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one daemon invocation and its decision and execution audit records"
)]
async fn a_broker_without_telemetry_records_every_decision_on_stdout() {
    let directory = tempfile::tempdir().expect("create fixture directory");
    let private = directory.path();
    fs::set_permissions(private, fs::Permissions::from_mode(0o700)).expect("private fixture");
    let provider = private.join("cli-probe-provider.wasm");
    fs::copy(provider_fixture("cli-probe-provider.wasm"), &provider)
        .expect("copy provider fixture");
    fs::set_permissions(&provider, fs::Permissions::from_mode(0o600)).expect("secure provider");
    let policies = private.join("policies.cedar");
    write_owner_only(
        &policies,
        br#"@id("chat-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent");

@id("cpetersen-upper")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"cli-probe.upper",
       resource == Dekopon::Provider::"cli-probe");"#,
    );
    let socket = private.join("broker.sock");
    let config = private.join("broker.json");
    let uid = dekopon_brokerd::current_uid();
    write_owner_only(
        &config,
        &serde_json::to_vec(&json!({
            "apiVersion": dekopon_brokerd::CONFIG_API_VERSION,
            "socketPath": &socket,
            "policiesPath": &policies,
            "providers": [&provider],
            "identities": [{
                "uid": uid,
                "principal": "caller",
                "actor": {"type": "agent", "agent": "brokerd-test"},
                "attestor": {},
            }],
            "principals": {"cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}},
            "capabilities": {
                "cli-probe": {
                    "constraints": {"timeoutMs": 30000},
                    "capabilities": {"cli-probe.upper": {}},
                }
            },
        }))
        .expect("config serializes"),
    );

    let mut broker = Process(
        Command::new(env!("CARGO_BIN_EXE_dekopon-brokerd"))
            .args(["--config", config.to_str().expect("utf-8 fixture path")])
            .env("RUST_LOG", "info")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn the broker"),
    );
    let lines = Arc::new(Mutex::new(Vec::<String>::new()));
    let stdout = broker.0.stdout.take().expect("piped stdout");
    let collected = Arc::clone(&lines);
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            collected.lock().push(line);
        }
    });

    let until = Instant::now() + Duration::from_secs(30);
    while !fs::symlink_metadata(&socket)
        .is_ok_and(|metadata| metadata.permissions().mode() & 0o7777 == 0o600)
    {
        assert!(
            broker.0.try_wait().expect("inspect broker").is_none(),
            "the broker exited before it bound its socket: {:?}",
            lines.lock()
        );
        assert!(Instant::now() < until, "broker socket readiness deadline");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let client = BrokerClient::new(&socket, uid, FrameLimits::default()).expect("client");
    let (host, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
    let captured = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut bytes).unwrap();
        bytes
    });
    let result = client
        .invoke(
            Some(Attestation::for_subject(
                dekopon_core::AttestedSubject::one(
                    "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
                )
                .expect("canonical subject"),
                "chat-agent".parse().expect("valid agent"),
            )),
            InvocationRequest {
                id: "invoke-stdout".parse().expect("invocation"),
                capability: "cli-probe.upper".parse().expect("capability"),
                trace_parent: TraceParent::new(
                    CLIENT_TRACE_ID,
                    [0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7],
                    1,
                )
                .expect("valid W3C parent fixture"),
                memory: None,
                secret_use: None,
                input: json!({"text": "hello through broker"}),
            },
            dekopon_broker_protocol::InvokeAssets {
                streams: Some(dekopon_broker_protocol::Streams {
                    stdin: None,
                    stdout: host.into(),
                }),
                ..Default::default()
            },
            async |_upcall| unreachable!(),
        )
        .await
        .expect("the authorized invocation completes");
    assert_eq!(
        captured.join().unwrap(),
        b"{\"text\":\"HELLO THROUGH BROKER\"}\n"
    );
    assert_eq!(result.result.outcome, InvocationOutcome::Succeeded);

    let until = Instant::now() + Duration::from_secs(30);
    let records = loop {
        let records = lines
            .lock()
            .iter()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|record| record["invocation.id"] == "invoke-stdout")
            .collect::<Vec<_>>();
        if records.len() >= 2 {
            break records;
        }
        assert!(
            Instant::now() < until,
            "the broker's stdout carried no audit record: {:?}",
            lines.lock()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };

    let decision = records
        .iter()
        .find(|record| record["audit.event"] == "broker.decision")
        .expect("the decision reached stdout");
    assert_eq!(decision["capability.id"], "cli-probe.upper");
    assert_eq!(decision["decision.allowed"], true);
    assert_eq!(decision["policy.ids"], "cpetersen-upper");
    assert!(decision["policy.digest"].is_string(), "{decision}");
    assert!(decision.get("policy.revision").is_none(), "{decision}");
    assert_eq!(decision["target"], "dekopon_broker::audit");

    let execution = records
        .iter()
        .find(|record| record["audit.event"] == "broker.execution")
        .expect("the outcome reached stdout");
    assert_eq!(execution["outcome"], "Succeeded");
    assert_eq!(execution["provider"], "cli-probe");
    assert!(execution.get("output.digest").is_none(), "{execution}");
    assert!(execution.get("policy.revision").is_none(), "{execution}");
    assert_eq!(execution["policy.ids"], "cpetersen-upper");
    assert_eq!(execution["policy.digest"], decision["policy.digest"]);

    assert_eq!(decision["trace_id"], CLIENT_TRACE_HEX, "{decision}");
    assert!(decision["span_id"].is_string(), "{decision}");

    for record in &records {
        let invocation = record["spans"]
            .as_array()
            .expect("the formatter renders enclosing spans")
            .iter()
            .find(|span| span["name"] == "broker.invocation")
            .expect("the audit record descends from the invocation span");
        assert_eq!(invocation["trace"], CLIENT_TRACE_HEX, "{record}");
    }
}
