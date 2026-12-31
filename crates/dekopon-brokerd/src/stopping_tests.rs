use std::time::Duration;

use dekopon_broker_protocol::{
    Attestation, BrokerClient, FrameLimits, InvocationOutcome, InvokeAssets, Streams,
};
use dekopon_capability::InvocationResult;
use dekopon_test_support::CaptureLayer;
use serde_json::json;
use tokio::{
    io::AsyncReadExt as _,
    net::TcpListener,
    sync::oneshot,
    task::yield_now,
    time::{Instant, advance},
};
use tracing_subscriber::prelude::*;

use crate::{
    config, current_uid,
    tests::{
        ManagedBroker, POLICIES, WORKFLOW_POLICIES, answered, connect, generation_invocation,
        logged, stopped_within, write_config, write_owner_only,
    },
};

const GRACE: Duration = Duration::from_secs(2);
const ALLOWANCE: Duration = Duration::from_secs(1);

type Call = tokio::task::JoinHandle<InvocationResult>;

fn edit(broker: &ManagedBroker, change: impl FnOnce(&mut serde_json::Value)) {
    let mut document = serde_json::from_slice(&std::fs::read(broker.config()).unwrap()).unwrap();
    change(&mut document);
    write_config(&broker.config(), &document);
}

const SECRET: &str = "drn:secret:example/lookup";

fn look_up_from(broker: &ManagedBroker, server: &TcpListener, mut source: serde_json::Value) {
    let root = broker.directory.path();
    let authority = server.local_addr().unwrap().to_string();
    let endpoint = format!("http://{authority}");
    if source["kind"] == "oauth2Refresh" {
        source["recordPath"] = json!(root.join("record.json"));
        source["tokenEndpoint"] = json!(endpoint);
    } else {
        source["tokenFile"] = json!(root.join("vault-token"));
        source["endpoint"] = json!(endpoint);
    }
    let map = json!({
        "apiVersion": crate::SECRET_MAP_API_VERSION,
        "mapRevision": "fixture",
        "secrets": [{
            "drn": SECRET,
            "source": source,
            "destinations": [authority],
            "bindings": [{
                "id": "lookup", "capabilities": ["http-probe.fetch"], "sink": "httpBearer",
                "allowedHosts": [authority], "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": "/"}]
            }]
        }]
    });
    write_owner_only(&root.join("vault-token"), b"bootstrap");
    write_owner_only(
        &root.join("record.json"),
        json!({
            "version": 2, "state": "live", "access": "old-access", "refresh": "old-refresh",
            "expiresAt": 1, "lastRefresh": 0
        })
        .to_string()
        .as_bytes(),
    );
    write_owner_only(&root.join("secret-map.yaml"), map.to_string().as_bytes());
    edit(broker, |document| {
        document["secretMapPath"] = json!("secret-map.yaml");
        document["agents"] =
            json!({"chat-agent": {"credentials": {"http-probe": {"default": [SECRET]}}}});
    });
}

async fn silent_server(grace: Duration) -> (ManagedBroker, TcpListener) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = server.local_addr().unwrap().to_string();
    let broker = ManagedBroker::of("http-probe");
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}{WORKFLOW_POLICIES}").as_bytes(),
    );
    edit(&broker, |document| {
        document["identities"] = json!([{
            "uid": current_uid(),
            "principal": "gateway",
            "actor": {"type": "service", "principal": "gateway"},
            "attestor": {"namespaces": ["drn:slack:*:t0123abc:*"]}
        }]);
        document["hostLimits"] = json!({"maxTimeoutMs": 1_800_000});
        document["serverLimits"] =
            json!({"shutdownGraceMs": grace.as_millis() as u64, "ioTimeoutMs": 500});
        document["capabilities"] = json!({"http-probe": {
            "constraints": {"timeoutMs": 1_800_000, "http": {
                "allowedHosts": [authority], "allowPlaintextLoopback": true,
                "allowedMethods": ["GET"], "maxRequests": 1,
                "maxRequestBytes": 1024, "maxResponseBytes": 1024
            }},
            "capabilities": {"http-probe.fetch": {}}
        }});
    });
    broker.publish_lock('1');
    (broker, server)
}

fn client(broker: &ManagedBroker) -> BrokerClient {
    BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap()
}

fn claim() -> Attestation {
    Attestation::for_subject(
        dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u9xyz".parse().unwrap())
            .unwrap(),
        "chat-agent".parse().unwrap(),
    )
}

async fn fetch(
    broker: &ManagedBroker,
    server: &TcpListener,
    id: &str,
) -> (Call, tokio::net::TcpStream) {
    let client = client(broker);
    let mut request = generation_invocation(id, false);
    request.capability = "http-probe.fetch".parse().unwrap();
    request.input = json!({
        "method": "GET",
        "uri": format!("http://{}/", server.local_addr().unwrap())
    });
    let call = tokio::spawn(async move {
        client
            .invoke(
                Some(claim()),
                request,
                InvokeAssets::default(),
                async |_| unreachable!(),
            )
            .await
            .expect("the broker answers the call it ended")
            .result
    });
    let (held, _) = tokio::time::timeout(Duration::from_secs(30), server.accept())
        .await
        .expect("the call reaches the server")
        .unwrap();
    (call, held)
}

fn outcomes(capture: &CaptureLayer, id: &str) -> Vec<Option<String>> {
    capture
        .events_where(
            "dekopon_broker::audit",
            &[("audit.event", "broker.execution"), ("invocation.id", id)],
        )
        .iter()
        .map(|record| record.field("error").map(str::to_owned))
        .collect()
}

fn assert_ended(capture: &CaptureLayer, id: &str, result: &InvocationResult) {
    assert_eq!(result.outcome, InvocationOutcome::Failed);
    assert_eq!(result.exit_status.map(std::num::NonZeroU8::get), Some(5));
    assert_eq!(result.error.as_deref(), Some("broker-stopping"));
    assert_eq!(
        result.detail.as_ref().unwrap().message,
        "The broker is restarting and ended this command. Part of it may have happened, so check before you run it again."
    );
    assert_eq!(outcomes(capture, id), [Some("broker-stopping".to_owned())]);
}

async fn with_paused_clock(scenario: impl Future<Output = ()>) {
    tokio::time::pause();
    let bound = std::time::Instant::now() + Duration::from_secs(10);
    // Keep Tokio runnable during socket waits without re-polling the scenario in the same turn.
    let watchdog = async {
        while std::time::Instant::now() < bound {
            yield_now().await;
        }
    };
    tokio::select! {
        biased;
        () = scenario => {}
        () = watchdog => panic!("broker stop stalled"),
    }
}

fn assert_pending(capture: &CaptureLayer, id: &str, call: &Call) {
    assert!(!call.is_finished(), "{id} still has allowance left");
    assert_eq!(outcomes(capture, id).len(), 0, "{id} ended early");
}

async fn end_at_allowance(capture: &CaptureLayer, id: &str, call: Call, since: Instant) {
    let tick = Duration::from_millis(2);
    advance(ALLOWANCE - since.elapsed() - tick).await;
    yield_now().await;
    assert_pending(capture, id, &call);
    advance(tick * 2).await;
    assert_ended(capture, id, &call.await.unwrap());
    assert_eq!(since.elapsed(), ALLOWANCE + tick);
}

#[tokio::test]
async fn a_stop_signal_ends_a_call_far_longer_than_the_grace_and_tells_its_caller() {
    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (broker, server) = silent_server(GRACE).await;
    let (stop, stopped) = oneshot::channel::<()>();
    let task = broker.serve(async { drop(stopped.await) });
    broker.ready(&task).await;
    let (call, _held) = fetch(&broker, &server, "never-answered").await;

    with_paused_clock(async {
        let stopping = Instant::now();
        stop.send(()).unwrap();
        while broker.socket().try_exists().unwrap() {
            assert!(!task.is_finished(), "broker exited before unlink");
            yield_now().await;
        }
        assert_pending(&capture, "never-answered", &call);
        end_at_allowance(&capture, "never-answered", call, stopping).await;
        task.await.unwrap().expect("clean drain");
        assert!(stopping.elapsed() < GRACE, "{:?}", stopping.elapsed());
    })
    .await;
}

#[tokio::test]
async fn a_stop_signal_ends_a_call_still_waiting_for_its_secret() {
    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (broker, server) = silent_server(GRACE).await;
    look_up_from(
        &broker,
        &server,
        json!({"kind": "vaultKv2", "mount": "secret", "path": "app", "key": "value"}),
    );
    let (stop, stopped) = oneshot::channel::<()>();
    let task = broker.serve(async { drop(stopped.await) });
    broker.ready(&task).await;
    let (call, _held) = fetch(&broker, &server, "stalled-lookup").await;

    let stopping = Instant::now();
    stop.send(()).unwrap();
    assert_ended(&capture, "stalled-lookup", &call.await.unwrap());
    stopped_within(task)
        .await
        .expect("the drain finishes inside the grace");
    assert!(stopping.elapsed() < GRACE, "{:?}", stopping.elapsed());
}

#[tokio::test]
async fn a_broker_exits_only_once_an_ended_calls_rotated_token_is_saved() {
    use tokio::io::AsyncWriteExt as _;

    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (broker, server) = silent_server(GRACE).await;
    look_up_from(
        &broker,
        &server,
        json!({"kind": "oauth2Refresh", "clientId": "public-client-id"}),
    );
    let (stop, stopped) = oneshot::channel::<()>();
    let task = broker.serve(async { drop(stopped.await) });
    broker.ready(&task).await;
    let (call, mut held) = fetch(&broker, &server, "rotating").await;

    stop.send(()).unwrap();
    assert_ended(&capture, "rotating", &call.await.unwrap());
    tokio::time::sleep(ALLOWANCE / 4).await;
    assert!(!task.is_finished(), "the rotation is still open");
    let body = json!({
        "access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600
    })
    .to_string();
    held.write_all(
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .as_bytes(),
    )
    .await
    .unwrap();
    stopped_within(task).await.expect("clean stop");
    let record = std::fs::read(broker.directory.path().join("record.json")).unwrap();
    let record: serde_json::Value = serde_json::from_slice(&record).unwrap();
    assert_eq!(record["refresh"], "new-refresh");
}

#[tokio::test]
async fn a_changed_lock_ends_a_long_call_while_new_calls_get_an_answer_and_a_whole_allowance() {
    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (broker, server) = silent_server(GRACE).await;
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let (open, _held) = fetch(&broker, &server, "open").await;

    with_paused_clock(async {
        broker.publish_lock('2');
        while capture
            .events_where(
                "dekopon_brokerd",
                &[("message", "broker.provider.lock.changed")],
            )
            .is_empty()
        {
            advance(Duration::from_millis(1)).await;
        }
        let changed = Instant::now();
        answered(connect(&broker).await).await;
        assert_pending(&capture, "open", &open);
        advance(ALLOWANCE / 4).await;
        let begun = Instant::now();
        let (late, _also_held) = fetch(&broker, &server, "late").await;

        end_at_allowance(&capture, "open", open, changed).await;
        assert_pending(&capture, "late", &late);
        end_at_allowance(&capture, "late", late, begun).await;
        task.await.unwrap().expect("an idle broker stops");
        let stop = logged(&capture, "broker.provider.lock.stop").await;
        assert_eq!(stop.field("idle"), Some("true"));
    })
    .await;
}

#[tokio::test]
async fn a_call_with_allowance_left_finishes_after_a_stop_signal_or_a_changed_lock() {
    use tokio::io::AsyncWriteExt as _;

    for lock_changed in [false, true] {
        let capture = CaptureLayer::new();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let broker = ManagedBroker::gateway();
        broker.publish_lock('1');
        let (stop, stopped) = oneshot::channel::<()>();
        let task = broker.serve(async { drop(stopped.await) });
        broker.ready(&task).await;
        let (stdin, mut input) = tokio::net::UnixStream::pair().unwrap();
        let (stdout, mut output) = tokio::net::UnixStream::pair().unwrap();
        let assets = InvokeAssets {
            streams: Some(Streams {
                stdin: Some(stdin.into_std().unwrap().into()),
                stdout: stdout.into_std().unwrap().into(),
            }),
            ..InvokeAssets::default()
        };
        let client = client(&broker);
        let call = tokio::spawn(async move {
            client
                .invoke(
                    Some(claim()),
                    generation_invocation("in-time", true),
                    assets,
                    async |_| unreachable!(),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(30), async {
            while capture
                .events_where("dekopon_broker::audit", &[("invocation.id", "in-time")])
                .is_empty()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the call is admitted");

        if lock_changed {
            broker.publish_lock('2');
            logged(&capture, "broker.provider.lock.changed").await;
        } else {
            stop.send(()).unwrap();
        }
        input.write_all(b"hello").await.unwrap();
        drop(input);
        let mut text = String::new();
        output.read_to_string(&mut text).await.unwrap();
        let result = call.await.unwrap().expect("the answer arrives").result;
        assert_eq!(result.outcome, InvocationOutcome::Succeeded, "{result:?}");
        assert!(text.contains("HELLO"), "{text}");
        assert_eq!(outcomes(&capture, "in-time"), [None]);
        stopped_within(task).await.expect("clean stop");
    }
}

#[tokio::test]
async fn a_hang_up_ends_a_never_answered_call_and_leaves_nothing_to_wait_for() {
    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (broker, server) = silent_server(Duration::from_secs(120)).await;
    let (stop, stopped) = oneshot::channel::<()>();
    let task = broker.serve(async { drop(stopped.await) });
    broker.ready(&task).await;
    let (call, _held) = fetch(&broker, &server, "hung-up").await;

    call.abort();
    tokio::time::timeout(Duration::from_secs(1), async {
        while outcomes(&capture, "hung-up").is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the call ends with its caller");
    assert_eq!(
        outcomes(&capture, "hung-up"),
        [Some("peer-disconnected".to_owned())]
    );
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("no call is left to hold the broker up")
        .unwrap()
        .expect("clean stop");
}

#[tokio::test]
async fn a_grace_must_exceed_the_time_set_aside_and_not_the_longest_call() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    for (storage, set_aside) in [(false, 1_000), (true, 11_000)] {
        for grace in [set_aside, set_aside + 1] {
            edit(&broker, |document| {
                document["hostLimits"] = json!({"maxTimeoutMs": 1_800_000});
                document["serverLimits"] = json!({"shutdownGraceMs": grace, "ioTimeoutMs": 500});
                if storage {
                    let mut limits =
                        serde_json::to_value(dekopon_storage_host::StorageLimits::default())
                            .unwrap();
                    limits["rootPath"] = json!("storage");
                    document["storage"] = limits;
                }
            });
            match config::load(broker.config(), current_uid()).await {
                Ok(resolved) => {
                    assert_eq!(
                        resolved.call_allowance,
                        Duration::from_millis(grace - set_aside)
                    );
                    assert!(grace > set_aside);
                }
                Err(error) => {
                    let config::ConfigError::ShortShutdownGrace { set_aside: named } = error else {
                        panic!("{error}");
                    };
                    assert_eq!(named, Duration::from_millis(set_aside));
                    assert_eq!(grace, set_aside);
                }
            }
        }
    }
}
