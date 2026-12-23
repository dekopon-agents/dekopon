use std::sync::atomic::AtomicI64;

use dekopon_model_token_governor::{
    Admission, Call, Estimate, MeterSpec, Metering, ModelUsage, NotAdmitted, Outcome, Tokens,
    UnixMillis, Unsaved, Via,
};

use super::*;
use crate::{
    metering::{ResolvedBudget, ResolvedMetering, at_boot},
    store::{Acquired, DurableSettings, DurableStore, LegacyInputs, StoreError, SyncMode},
};

const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;
const START: i64 = 1_800_000_000_000;

fn hours(count: u64) -> Duration {
    Duration::from_secs(count * 3_600)
}

fn rolling(limit: u64) -> MeterSpec {
    MeterSpec::Rolling {
        limit: Tokens(limit),
        period: hours(5),
    }
}

struct Gateway {
    metering: Arc<Metering>,
    acquired: Acquired,
}

struct Pod {
    directory: tempfile::TempDir,
    clock: Arc<AtomicI64>,
    meters: Vec<MeterSpec>,
}

impl Pod {
    fn new(meters: &[MeterSpec]) -> Self {
        Self {
            directory: temporary(),
            clock: Arc::new(AtomicI64::new(START)),
            meters: meters.to_vec(),
        }
    }

    fn path(&self) -> PathBuf {
        self.directory.path().join("state.sqlite")
    }

    fn start(&self) -> Gateway {
        let settings = DurableSettings {
            path: self.path(),
            sync: SyncMode::Normal,
        };
        let acquired = DurableStore::acquire(&settings, &LegacyInputs::default()).unwrap();
        let resolved = ResolvedMetering {
            budgets: vec![ResolvedBudget {
                agent: "reviewer".parse().unwrap(),
                models: Some(BTreeSet::from(["local".to_owned()])),
                meters: self.meters.clone(),
            }],
        };
        let clock = Arc::clone(&self.clock);
        let now = Arc::new(move || UnixMillis(clock.load(Ordering::Relaxed)));
        let metering = at_boot(&resolved, now, Some(Arc::clone(&acquired.store))).unwrap();
        Gateway {
            metering: Arc::new(metering),
            acquired,
        }
    }

    // What a killed process leaves: the database and its write-ahead log, with no destructor run.
    fn killed(&self) -> Self {
        let left = Self::new(&self.meters);
        left.clock.store(self.now(), Ordering::Relaxed);
        for file in ["state.sqlite", "state.sqlite-wal"] {
            fs::copy(
                self.directory.path().join(file),
                left.directory.path().join(file),
            )
            .unwrap();
        }
        left
    }

    fn now(&self) -> i64 {
        self.clock.load(Ordering::Relaxed)
    }

    fn wait(&self, millis: i64) {
        self.clock.fetch_add(millis, Ordering::Relaxed);
    }
}

impl Gateway {
    fn admit(&self, tokens: u64) -> Result<Admission, NotAdmitted> {
        self.admit_as("reviewer", "local", tokens)
    }

    fn admit_as(&self, agent: &str, model: &str, tokens: u64) -> Result<Admission, NotAdmitted> {
        self.metering.admit(
            Call {
                agent: agent.parse().unwrap(),
                model: model.to_owned(),
                backend: "openai-compatible",
                via: Via::Agent,
                effort: None,
            },
            Estimate {
                input: Tokens(tokens - tokens / 10),
                output_reserve: Tokens(tokens / 10),
            },
        )
    }

    fn spend(&self, tokens: u64) {
        let admission = self.admit(0).unwrap();
        admission.observe_usage(ModelUsage {
            input_tokens: Some(tokens),
            output_tokens: Some(0),
            ..ModelUsage::default()
        });
        admission.settle(Outcome::Succeeded);
    }

    fn refusal(&self, tokens: u64) -> String {
        match self.admit(tokens) {
            Err(NotAdmitted::OverBudget(refusal)) => refusal.to_string(),
            Err(NotAdmitted::Unsaved(unsaved)) => panic!("{unsaved}"),
            Ok(_) => panic!("{tokens} tokens fit"),
        }
    }

    fn used(&self) -> Vec<u64> {
        self.metering
            .statuses(&"reviewer".parse().unwrap())
            .unwrap()
            .into_iter()
            .map(|(_, status)| status.used.0)
            .collect()
    }

    fn rows(&self) -> i64 {
        self.sql("SELECT count(*) FROM budgeted_calls")
    }

    fn sql(&self, query: &str) -> i64 {
        self.acquired
            .store
            .hold_for_test()
            .query_row(query, [], |row| row.get(0))
            .unwrap()
    }

    fn deny(&self, write: &str) {
        self.acquired
            .store
            .hold_for_test()
            .execute_batch(&format!(
                "CREATE TRIGGER deny BEFORE {write} ON budgeted_calls
                 BEGIN SELECT RAISE(ABORT, 'denied'); END"
            ))
            .unwrap();
    }
}

#[test]
fn a_restart_leaves_the_same_tokens_and_refuses_in_the_same_words() {
    let pod = Pod::new(&[rolling(400_000_000)]);
    let gateway = pod.start();
    gateway.spend(390_000_000);
    pod.wait(HOUR);
    let before = gateway.refusal(10_000_001);
    assert!(before.contains("10,000,000 tokens left"), "{before}");
    drop(gateway);
    let gateway = pod.start();
    assert_eq!(gateway.refusal(10_000_001), before);
    assert!(gateway.admit(10_000_000).is_ok());
}

#[test]
fn a_call_open_when_the_process_dies_is_charged_its_estimate_once() {
    let pod = Pod::new(&[rolling(1_000)]);
    let gateway = pod.start();
    gateway.spend(100);
    let open = gateway.admit(600).unwrap();
    let left = pod.killed();
    drop(open);
    left.wait(HOUR);
    for _ in 0..3 {
        let restarted = left.start();
        assert_eq!(restarted.used(), [700]);
        assert_eq!(restarted.rows(), 2);
        drop(restarted);
        left.wait(MINUTE);
    }
}

#[test]
fn a_call_that_settled_before_the_process_dies_is_charged_what_it_used() {
    let pod = Pod::new(&[rolling(1_000)]);
    let gateway = pod.start();
    gateway.spend(100);
    gateway.admit(600).unwrap().settle(Outcome::NotSent);
    assert_eq!(pod.killed().start().used(), [100]);
}

#[test]
fn every_meter_kind_reads_the_same_after_a_restart() {
    let limit = Tokens(1_000);
    let pod = Pod::new(&[
        MeterSpec::Fixed {
            limit,
            period: hours(24),
        },
        rolling(1_000),
        MeterSpec::Session {
            limit,
            length: hours(5),
        },
        MeterSpec::Credit {
            capacity: limit,
            refill: Tokens(100),
            per: hours(1),
            initial: limit,
        },
    ]);
    let mut gateway = pod.start();
    for tokens in [90, 40, 130, 70, 20, 60] {
        gateway.spend(tokens);
        pod.wait(100 * MINUTE);
        let before = gateway.used();
        drop(gateway);
        gateway = pod.start();
        assert_eq!(gateway.used(), before);
    }
}

#[test]
fn of_two_calls_that_fit_only_alone_one_is_refused_on_each_side_of_a_restart() {
    let pod = Pod::new(&[rolling(1_000)]);
    let gateway = pod.start();
    gateway.spend(100);
    let first = gateway.admit(500).unwrap();
    assert!(gateway.refusal(500).contains("400 tokens left"));
    first.settle(Outcome::NotSent);
    drop(gateway);
    let gateway = pod.start();
    let _first = gateway.admit(500).unwrap();
    assert!(gateway.refusal(500).contains("400 tokens left"));
}

#[test]
fn a_call_no_budget_covers_leaves_no_row() {
    let pod = Pod::new(&[rolling(1_000)]);
    let gateway = pod.start();
    drop(gateway.admit_as("planner", "local", 100).unwrap());
    drop(gateway.admit_as("reviewer", "other", 100).unwrap());
    gateway.refusal(2_000);
    assert_eq!(gateway.rows(), 0);
}

#[test]
fn rows_older_than_the_longest_window_go_while_serving_and_at_boot() {
    let pod = Pod::new(&[rolling(1_000)]);
    let gateway = pod.start();
    gateway.spend(10);
    let open = gateway.admit(100).unwrap();
    pod.wait(6 * HOUR);
    gateway.spend(20);
    assert_eq!(gateway.rows(), 2, "the open call and the new one stay");
    drop(open);
    drop(gateway);
    pod.wait(6 * HOUR);
    let gateway = pod.start();
    assert_eq!(gateway.rows(), 0);
    assert_eq!(gateway.used(), [0]);
}

#[tokio::test]
async fn a_failed_admission_write_refuses_the_call_and_stops_the_gateway() {
    let pod = Pod::new(&[rolling(1_000)]);
    let mut gateway = pod.start();
    gateway.deny("INSERT");
    for _ in 0..2 {
        assert_eq!(
            gateway.admit(100).err(),
            Some(NotAdmitted::Unsaved(Unsaved))
        );
    }
    assert_eq!(gateway.used(), [0]);
    let cause = gateway.acquired.fatal.failed().await;
    assert!(matches!(cause, StoreError::Sqlite { .. }), "{cause:?}");
}

#[tokio::test]
async fn a_failed_settling_write_stops_the_gateway_and_the_next_start_charges_the_estimate() {
    let pod = Pod::new(&[rolling(1_000)]);
    let mut gateway = pod.start();
    let admission = gateway.admit(600).unwrap();
    gateway.deny("UPDATE");
    admission.observe_usage(ModelUsage {
        input_tokens: Some(10),
        output_tokens: Some(0),
        ..ModelUsage::default()
    });
    admission.settle(Outcome::Succeeded);
    let cause = gateway.acquired.fatal.failed().await;
    assert!(matches!(cause, StoreError::Sqlite { .. }), "{cause:?}");
    assert_eq!(
        gateway.admit(100).err(),
        Some(NotAdmitted::Unsaved(Unsaved))
    );
    gateway
        .acquired
        .store
        .hold_for_test()
        .execute_batch("DROP TRIGGER deny")
        .unwrap();
    drop(gateway);
    assert_eq!(pod.start().used(), [600]);
}

#[tokio::test]
async fn check_says_when_budgets_are_only_in_memory_and_names_the_store_for_the_removed_key() {
    let root = catalog_root();
    let mut config = document(root.path());
    config["metering"] = json!({"budgets": {"reviewer": {
        "meters": [{"kind": "rolling", "limit": 1_000, "period": "5h"}]
    }}});
    let lines = |config: Value| {
        let path = write_config(root.path(), &config);
        async move {
            let report = crate::check(path, None, None).await;
            let lines = |lines: Vec<String>| {
                lines
                    .into_iter()
                    .filter(|line| line.contains("sessions.durable"))
                    .collect::<Vec<_>>()
            };
            (
                lines(
                    report
                        .problems
                        .iter()
                        .map(|problem| dekopon_core::error_chain(problem))
                        .collect(),
                ),
                lines(report.warnings.iter().map(ToString::to_string).collect()),
            )
        }
    };
    let (problems, warnings) = lines(config.clone()).await;
    assert_eq!(problems, [""; 0]);
    assert_eq!(
        warnings,
        [
            "sessions.durable is unset. Token budgets are counted in memory, so a restart gives every agent its whole budget back. Set sessions.durable.path to keep the count"
        ]
    );
    config["sessions"] = json!({"durable": {"path": root.path().join("state.sqlite")}});
    assert_eq!(lines(config.clone()).await, (Vec::new(), Vec::new()));
    for old in [
        Value::Null,
        json!({"kind": "quickwit", "endpoint": "http://127.0.0.1:7280", "index": "logs"}),
    ] {
        config["metering"]["restore"] = old;
        let (problems, _) = lines(config.clone()).await;
        assert_eq!(problems.len(), 1);
        assert!(
            problems[0].contains(
                "metering.restore was removed. Delete it and set sessions.durable.path: the durable store keeps what each budget has spent"
            ),
            "{problems:?}"
        );
    }
}
