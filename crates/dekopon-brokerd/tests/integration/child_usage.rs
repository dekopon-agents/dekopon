use std::{
    io::Read as _,
    num::NonZeroU8,
    time::{Duration, Instant},
};

use dekopon_agent::BrokerLeg;
use dekopon_broker::{ConstraintCatalog, PolicyEngine, PolicyWorld};
use dekopon_broker_host::BrokerHostLimits;
use dekopon_broker_protocol::{BrokerClient, CallUsage};
use dekopon_capability::ExecutionConstraints;
use dekopon_core::CapabilityId;
use dekopon_process::{CallBudget, Limits, TreeContext};
use dekopon_shell::{CapabilityCallResult, CapabilityInvoker as _, CommandProposal, Streams};
use dekopon_test_support::Record;
use serde_json::json;

use super::{
    CAPTURE, SpawnBroker, audit_records, current_uid, probe_constraint_set, server_limits, session,
};

#[path = "../fixture/usage_component.rs"]
mod usage_component;

struct Exit {
    status: u8,
    stderr: String,
    wall: Duration,
    calls: u32,
    plugins: CallUsage,
}

struct Ran {
    exit: Exit,
    outer: Duration,
    provider: String,
}

fn number<const N: usize>(record: &[u8], at: usize) -> [u8; N] {
    record[at..at + N].try_into().unwrap()
}

impl Ran {
    async fn script(name: &str, script: &str, limits: Limits) -> Self {
        let provider = format!("usage-{name}");
        let id = |capability: &str| {
            format!("{provider}.{capability}")
                .parse::<CapabilityId>()
                .unwrap()
        };
        let component = usage_component::component(&provider);
        let catalog = ConstraintCatalog::new(usage_component::CAPABILITIES.map(|capability| {
            let mut set = probe_constraint_set();
            set.provider = provider.parse().unwrap();
            if capability == "times-out" {
                set.constraints = ExecutionConstraints {
                    timeout_ms: 300,
                    ..ExecutionConstraints::default()
                };
            }
            (id(capability), set)
        }))
        .unwrap();
        let world = PolicyWorld::new(
            ["caller", "cpetersen"].map(|principal| principal.parse().unwrap()),
            usage_component::CAPABILITIES
                .map(|capability| (id(capability), provider.parse().unwrap())),
        )
        .unwrap();
        let policy = PolicyEngine::new(
            r#"@id("all") permit(principal == Dekopon::Principal::"cpetersen", action, resource)
               when { context.via == "caller" };"#,
            &world,
        )
        .unwrap();
        let broker = SpawnBroker::serve(
            &format!("broker-{provider}"),
            8,
            component,
            BrokerHostLimits {
                fuel: u64::MAX,
                ..BrokerHostLimits::default()
            },
            policy,
            catalog,
        )
        .await;
        let client =
            BrokerClient::new(&broker.socket, current_uid(), server_limits().frame).unwrap();
        let leg = BrokerLeg::connect(client, Some(session())).await.unwrap();
        let proposal =
            CommandProposal::new(id("run").to_string(), json!({ "script": script }), None);
        let (stdout, mut reader) = std::os::unix::net::UnixStream::pair().unwrap();
        let (result, outer) = tokio::task::spawn_blocking(move || {
            let tree = TreeContext::new(
                limits,
                CallBudget::new(64),
                dekopon_test_support::shell_threads(),
            );
            let started = Instant::now();
            let streams = Streams {
                stdin: None,
                stdout: stdout.into(),
            };
            (leg.invoke(proposal, streams, &tree), started.elapsed())
        })
        .await
        .unwrap();
        assert_eq!(result, CapabilityCallResult::Succeeded);
        let mut record = [0; usage_component::EXIT_BYTES];
        reader.read_exact(&mut record).unwrap();
        let mut stderr = String::new();
        reader
            .take(u64::from(u32::from_le_bytes(number(&record, 8))))
            .read_to_string(&mut stderr)
            .unwrap();
        broker.stop().await;
        Self {
            exit: Exit {
                status: record[0],
                stderr,
                wall: Duration::from_micros(u64::from_le_bytes(number(&record, 16))),
                calls: u32::from_le_bytes(number(&record, 40)),
                plugins: CallUsage {
                    fuel: u64::from_le_bytes(number(&record, 24)),
                    peak_memory_bytes: u64::from_le_bytes(number(&record, 32)),
                },
            },
            outer,
            provider,
        }
    }

    fn recorded(&self, capability: &str) -> Vec<CallUsage> {
        let capture = CAPTURE.get().unwrap();
        let capability = format!("{}.{capability}", self.provider);
        let span_fuel = capture
            .records()
            .iter()
            .filter(
                |record| matches!(record, Record::Span { name, .. } if *name == "provider.invoke"),
            )
            .filter_map(|record| record.field("fuel.consumed")?.parse::<u64>().ok())
            .collect::<Vec<_>>();
        capture
            .events_where("memory", &[("capability", &capability)])
            .iter()
            .map(|store| {
                let fuel = store.field("fuel.consumed").unwrap().parse().unwrap();
                assert!(span_fuel.contains(&fuel), "the span records {fuel} too");
                CallUsage {
                    fuel,
                    peak_memory_bytes: store.field("memory.peak.bytes").unwrap().parse().unwrap(),
                }
            })
            .collect()
    }

    fn one(&self, capability: &str) -> CallUsage {
        let [usage] = self.recorded(capability)[..] else {
            panic!("expected one {capability} call");
        };
        usage
    }

    fn measured(&self, capability: &str) -> Duration {
        let capability = format!("{}.{capability}", self.provider);
        let records = audit_records(("capability.id", &capability));
        let [millis] = records
            .iter()
            .filter_map(|record| record.field("duration_ms")?.parse().ok())
            .collect::<Vec<u64>>()[..]
        else {
            panic!("expected one {capability} execution");
        };
        Duration::from_millis(millis)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_provider_gets_the_childs_stderr_when_it_waits_without_reading_stdout() {
    let ran = Ran::script(
        "stderr",
        "echo data; echo warning >&2; exit 17",
        Limits::default(),
    )
    .await;
    assert_eq!(ran.exit.status, 17);
    assert_eq!(ran.exit.stderr, "warning\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_childs_exit_sums_its_calls_fuel_and_keeps_their_largest_peak() {
    let ran = Ran::script("twice", "cost large; cost small", Limits::default()).await;
    let (large, small, caller) = (ran.one("large"), ran.one("small"), ran.one("run"));
    assert!(large.peak_memory_bytes > small.peak_memory_bytes);
    assert!(caller.fuel > large.fuel + small.fuel);
    assert!(caller.peak_memory_bytes > large.peak_memory_bytes);
    assert_eq!(ran.exit.status, 0);
    assert_eq!(ran.exit.calls, 2);
    assert_eq!(
        ran.exit.plugins,
        CallUsage {
            fuel: large.fuel + small.fuel,
            peak_memory_bytes: large.peak_memory_bytes,
        }
    );
    assert!(ran.exit.wall >= ran.measured("large") + ran.measured("small"));
    assert!(ran.exit.wall <= ran.outer);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_without_plugin_calls_costs_only_wall_time() {
    let ran = Ran::script("none", "sleep 0.05; true", Limits::default()).await;
    assert_eq!((ran.exit.status, ran.exit.calls), (0, 0));
    assert_eq!(ran.exit.plugins, CallUsage::default());
    assert!(ran.exit.wall >= Duration::from_millis(50));
    assert!(ran.exit.wall <= ran.outer);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_a_shell_limit_stops_reports_its_status_and_cost_so_far() {
    let limits = Limits {
        max_steps: 500,
        ..Limits::default()
    };
    let ran = Ran::script("limit", "cost small; while true; do true; done", limits).await;
    assert_eq!(ran.exit.status, dekopon_process::ExitCode::SYNTAX.get());
    assert_eq!(ran.exit.calls, 1);
    assert_eq!(ran.exit.plugins, ran.one("small"));
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_and_timed_out_calls_count() {
    let ran = Ran::script("failed", "cost fails; cost times-out", Limits::default()).await;
    let (fails, times_out) = (ran.one("fails"), ran.one("times-out"));
    assert!(NonZeroU8::new(ran.exit.status).is_some());
    assert_eq!(ran.exit.calls, 2);
    assert_eq!(
        ran.exit.plugins,
        CallUsage {
            fuel: fails.fuel + times_out.fuel,
            peak_memory_bytes: times_out.peak_memory_bytes,
        }
    );
    assert!(ran.exit.wall >= Duration::from_millis(300));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_childs_cost_includes_the_children_its_plugins_run() {
    let ran = Ran::script("nested", "cost nested", Limits::default()).await;
    let small = ran.one("small");
    let runs = ran.recorded("run");
    assert_eq!(runs.len(), 2, "the caller and the nested run");
    assert_eq!(runs[0].peak_memory_bytes, runs[1].peak_memory_bytes);
    assert_eq!(ran.exit.calls, 2);
    assert_eq!(
        ran.exit.plugins.peak_memory_bytes,
        runs[0].peak_memory_bytes
    );
    assert!(
        runs.iter()
            .any(|nested| ran.exit.plugins.fuel == nested.fuel + small.fuel),
        "{runs:?}"
    );
}
