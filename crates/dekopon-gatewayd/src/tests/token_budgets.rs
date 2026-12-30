use std::sync::atomic::AtomicI64;

use dekopon_model_token_governor::{
    Admission, Call, Estimate, Meter, MeterSpec, Metering, ModelUsage, NotAdmitted, Outcome,
    Tokens, UnixMillis, Unsaved, Via,
};

use super::*;
use crate::{
    metering::{ResolvedBudget, ResolvedMetering, at_boot},
    store::{Acquired, DurableSettings, DurableStore, StoreError, SyncMode},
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

fn credit(capacity: u64, refill: u64, initial: u64) -> MeterSpec {
    MeterSpec::Credit {
        capacity: Tokens(capacity),
        refill: Tokens(refill),
        per: hours(1),
        initial: Tokens(initial),
    }
}

fn call(agent: &str, model: &str) -> Call {
    Call {
        agent: agent.parse().unwrap(),
        model: model.to_owned(),
        backend: "openai-compatible",
        via: Via::Agent,
        effort: None,
    }
}

fn estimate(tokens: u64) -> Estimate {
    Estimate {
        input: Tokens(tokens - tokens / 10),
        output_reserve: Tokens(tokens / 10),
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
        let resolved = ResolvedMetering {
            budgets: vec![ResolvedBudget {
                agent: "reviewer".parse().unwrap(),
                models: Some(BTreeSet::from(["local".to_owned()])),
                meters: self.meters.iter().map(|spec| (*spec, None)).collect(),
            }],
        };
        self.start_with(&resolved)
    }

    fn start_with(&self, resolved: &ResolvedMetering) -> Gateway {
        let settings = DurableSettings {
            path: self.path(),
            sync: SyncMode::Normal,
        };
        let acquired = DurableStore::acquire(&settings).unwrap();
        let clock = Arc::clone(&self.clock);
        let now = Arc::new(move || UnixMillis(clock.load(Ordering::Relaxed)));
        let metering = at_boot(resolved, now, Some(Arc::clone(&acquired.store))).unwrap();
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
        self.metering.admit(call(agent, model), estimate(tokens))
    }

    fn admit_past_limit(&self, tokens: u64) -> Result<Admission, NotAdmitted> {
        self.metering
            .admit_past_limit(call("reviewer", "local"), estimate(tokens))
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
    let first_restart = left.now();
    for _ in 0..3 {
        let restarted = left.start();
        assert_eq!(restarted.used(), [700]);
        assert_eq!(restarted.rows(), 2);
        assert_eq!(
            restarted.sql("SELECT settled_ms FROM budgeted_calls WHERE tokens = 600"),
            first_restart
        );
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
fn every_meter_kind_under_steady_use_matches_one_that_never_restarted() {
    let limit = Tokens(2_000);
    let specs = [
        MeterSpec::Fixed {
            limit,
            period: hours(7),
        },
        rolling(2_000),
        MeterSpec::Session {
            limit,
            length: hours(5),
        },
        credit(2_000, 160, 400),
    ];
    for spec in specs {
        let pod = Pod::new(&[spec]);
        let mut gateway = pod.start();
        let mut never_stopped = Meter::new(spec, UnixMillis(START));
        for call in 0..200_i64 {
            let tokens = 40 + call.unsigned_abs() * 37 % 90;
            gateway.spend(tokens);
            never_stopped.charge(UnixMillis(pod.now()), Tokens(tokens));
            pod.wait((10 + call * 23 % 50) * MINUTE);
            if call % 3 == 0 {
                drop(gateway);
                gateway = pod.start();
            }
            let status = never_stopped.status(UnixMillis(pod.now()));
            assert_eq!(gateway.used(), [status.used.0], "call {call} {spec:?}");
        }
        assert!(gateway.rows() < 60, "old rows went: {spec:?}");
    }
}

#[test]
fn a_busy_session_keeps_the_time_it_opened_when_older_rows_go() {
    let session = MeterSpec::Session {
        limit: Tokens(100_000),
        length: hours(1),
    };
    for pruned_while_serving in [false, true] {
        let pod = Pod::new(&[session]);
        let gateway = pod.start();
        for (wait, tokens) in [(0, 10_000), (45, 10_000), (55, 90_000), (10, 5_000)] {
            pod.wait(wait * MINUTE);
            gateway.spend(tokens);
        }
        pod.wait(20 * MINUTE);
        if pruned_while_serving {
            gateway.spend(0);
            assert_eq!(gateway.rows(), 4);
        }
        let before = gateway.refusal(50_000);
        assert!(before.contains("5,000 tokens left"), "{before}");
        drop(gateway);
        assert_eq!(pod.start().refusal(50_000), before);
    }
}

#[test]
fn a_busy_credit_meter_keeps_its_balance_when_older_rows_go() {
    for pruned_while_serving in [false, true] {
        let pod = Pod::new(&[credit(100_000, 100_000, 100_000)]);
        let gateway = pod.start();
        gateway.spend(100_000);
        for _ in 0..10 {
            pod.wait(6 * MINUTE);
            gateway.spend(10_000);
        }
        pod.wait(MINUTE);
        if pruned_while_serving {
            gateway.spend(0);
            assert_eq!(gateway.rows(), 11);
        }
        let before = gateway.refusal(50_000);
        assert!(before.contains("1,666 tokens left"), "{before}");
        drop(gateway);
        assert_eq!(pod.start().refusal(50_000), before);
    }
}

#[test]
fn a_credit_meter_keeps_its_debt_and_its_low_start_across_restarts() {
    let pod = Pod::new(&[credit(1_000, 100, 200)]);
    let mut gateway = pod.start();
    for used in [600, 400] {
        pod.wait(2 * HOUR);
        drop(gateway);
        gateway = pod.start();
        assert_eq!(gateway.used(), [used]);
    }
    gateway.spend(3_600);
    for used in [3_000, 2_000, 1_000, 0] {
        pod.wait(10 * HOUR);
        drop(gateway);
        gateway = pod.start();
        assert_eq!(gateway.used(), [used]);
    }
    assert_eq!(gateway.rows(), 0, "the debt outlived its row");
}

#[test]
fn an_admission_that_cannot_be_written_keeps_the_old_rows_and_what_they_carry_together() {
    let pod = Pod::new(&[credit(1_000, 100, 1_000)]);
    let gateway = pod.start();
    gateway.spend(1_900);
    pod.wait(11 * HOUR);
    gateway.deny("INSERT");
    assert_eq!(gateway.admit(0).err(), Some(NotAdmitted::Unsaved(Unsaved)));
    assert_eq!(gateway.rows(), 1);
    let left = pod.killed();
    drop(gateway);
    assert_eq!(left.start().used(), [800]);
}

#[test]
fn a_call_past_the_limit_is_still_charged_after_a_restart() {
    let pod = Pod::new(&[rolling(1_000)]);
    let gateway = pod.start();
    gateway.spend(900);
    gateway.refusal(600);
    let open = gateway.admit_past_limit(600).unwrap();
    assert_eq!(pod.killed().start().used(), [1_500]);
    open.observe_usage(ModelUsage {
        input_tokens: Some(300),
        output_tokens: Some(0),
        ..ModelUsage::default()
    });
    open.settle(Outcome::Succeeded);
    drop(gateway);
    assert_eq!(pod.start().used(), [1_200]);
}

#[test]
fn a_call_past_the_limit_that_cannot_be_saved_is_refused() {
    let pod = Pod::new(&[rolling(1_000)]);
    let gateway = pod.start();
    gateway.deny("INSERT");
    assert_eq!(
        gateway.admit_past_limit(600).err(),
        Some(NotAdmitted::Unsaved(Unsaved))
    );
    assert_eq!(gateway.used(), [0]);
}

#[test]
fn a_count_past_the_signed_range_comes_back_whole() {
    let pod = Pod::new(&[rolling(u64::MAX)]);
    let gateway = pod.start();
    gateway.spend(u64::MAX - 10);
    drop(gateway);
    assert_eq!(pod.start().used(), [u64::MAX - 10]);
}

#[test]
fn the_largest_credit_meter_comes_back_whole() {
    let pod = Pod::new(&[credit(u64::MAX, 1_000, 0)]);
    let gateway = pod.start();
    pod.wait(HOUR);
    drop(gateway);
    assert_eq!(pod.start().used(), [u64::MAX - 1_000]);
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

fn with_meters(meters: Value) -> ResolvedMetering {
    let mut problems = Vec::new();
    let config = json!({"budgets":{"reviewer":{"meters":meters}}});
    let resolved = crate::metering::resolve(
        Some(serde_json::from_value(config).unwrap()),
        &BTreeSet::from(["reviewer".into()]),
        &BTreeSet::from(["local".into(), "other".into()]),
        &mut problems,
    );
    assert_eq!(problems, []);
    resolved
}

#[test]
fn reservations_and_recovery_charge_only_matching_meters() {
    let pod = Pod::new(&[]);
    let resolved = with_meters(json!([
        {"kind":"rolling","limit":1000,"period":"5h"},
        {"kind":"session","limit":100,"length":"1h","meteredModels":["local"]}
    ]));
    let gateway = pod.start_with(&resolved);
    let agent = "reviewer".parse().unwrap();
    assert_eq!(gateway.metering.limit(&agent, "local"), Some(Tokens(100)));
    assert_eq!(gateway.metering.limit(&agent, "other"), Some(Tokens(1000)));
    let mut summary = call("reviewer", "local");
    summary.via = Via::Summary;
    let open = gateway.metering.admit(summary, estimate(100)).unwrap();
    let check = |gateway: &Gateway| {
        let Err(NotAdmitted::OverBudget(local)) = gateway.admit(1) else {
            panic!("local must stop")
        };
        assert_eq!((local.limit, local.remaining), (Tokens(100), 0));
        let Err(NotAdmitted::OverBudget(general)) = gateway.admit_as("reviewer", "other", 901)
        else {
            panic!("local spend must also count toward the shared limit")
        };
        assert_eq!((general.limit, general.remaining), (Tokens(1000), 900));
        let mut proxy = call("reviewer", "other");
        proxy.via = Via::Proxy { session: None };
        gateway
            .metering
            .admit(proxy, estimate(900))
            .unwrap()
            .settle(Outcome::NotSent);
    };
    check(&gateway);
    let killed = pod.killed();
    open.settle(Outcome::NotSent);
    assert_eq!(gateway.used(), [0, 0]);
    gateway.spend(100);
    check(&gateway);
    drop(gateway);
    for store in [&pod, &killed] {
        for _ in 0..2 {
            let restarted = store.start_with(&resolved);
            assert_eq!(restarted.used(), [100, 100]);
            check(&restarted);
        }
        let gateway = store.start_with(&resolved);
        let other = gateway.admit_as("reviewer", "other", 200).unwrap();
        other.observe_usage(ModelUsage {
            input_tokens: Some(180),
            output_tokens: Some(20),
            ..ModelUsage::default()
        });
        drop(other);
        assert_eq!(gateway.used(), [300, 100]);
        drop(gateway);
        assert_eq!(store.start_with(&resolved).used(), [300, 100]);
        store.wait(HOUR);
        let restarted = store.start_with(&resolved);
        assert_eq!(restarted.used(), [300, 0]);
        restarted.admit(100).unwrap().settle(Outcome::NotSent);
    }
}

#[test]
fn adding_a_filtered_meter_keeps_old_credit_debt_and_replays_retained_calls() {
    let pod = Pod::new(&[credit(1000, 100, 1000), rolling(10000)]);
    let gateway = pod.start();
    gateway.spend(1900);
    pod.wait(11 * HOUR);
    gateway.spend(50);
    assert_eq!(gateway.rows(), 1);
    drop(gateway);
    pod.wait(6 * MINUTE);
    let resolved = with_meters(json!([
        {"kind":"credit","capacity":100,"per":"1h","refill":100,"initial":"full","meteredModels":["local"]},
        {"kind":"credit","capacity":1000,"per":"1h","refill":100,"initial":"full"},
        {"kind":"rolling","limit":10000,"period":"5h"}
    ]));
    for _ in 0..2 {
        let gateway = pod.start_with(&resolved);
        assert_eq!(gateway.used(), [40, 840, 50]);
        assert!(matches!(gateway.admit(61), Err(NotAdmitted::OverBudget(_))));
        gateway
            .admit_as("reviewer", "other", 160)
            .unwrap()
            .settle(Outcome::NotSent);
    }
}

#[tokio::test]
async fn check_reports_each_unknown_model_with_its_meter() {
    use crate::metering::MeteringProblem;
    let root = catalog_root();
    let mut config = document(root.path());
    config["metering"] = json!({"budgets":{"reviewer":{"meters":[
        {"kind":"rolling","limit":100,"period":"5h","meteredModels":["missing"]},
        {"kind":"fixed","limit":100,"period":"1d","meteredModels":["absent"]},
        {"kind":"session","limit":100,"length":"2h","meteredModels":[]}
    ]}}});
    let report = crate::check(write_config(root.path(), &config), None, None).await;
    let [crate::GatewaydError::Config(ConfigError::Invalid { problems, .. })] =
        report.problems.as_slice()
    else {
        panic!("{:?}", report.problems)
    };
    assert!(
        matches!(
            problems.as_slice(),
            [
                ConfigProblem::Metering(MeteringProblem::UnknownModel {
                    meter: Some(0),
                    model: 0,
                    ..
                }),
                ConfigProblem::Metering(MeteringProblem::UnknownModel {
                    meter: Some(1),
                    model: 0,
                    ..
                }),
                ConfigProblem::Metering(MeteringProblem::EmptyModels { meter: Some(2), .. })
            ]
        ),
        "{problems:?}"
    );
}

#[test]
fn compacted_credit_follows_the_model_filter_when_meters_change_order() {
    let pod = Pod::new(&[]);
    let general = json!({"kind":"credit","capacity":1000,"per":"1h","refill":100,"initial":"full"});
    let mut local = general.clone();
    local["meteredModels"] = json!(["local"]);
    let gateway = pod.start_with(&with_meters(json!([general, local])));
    let other = gateway.admit_as("reviewer", "other", 200).unwrap();
    other.observe_usage(ModelUsage {
        input_tokens: Some(200),
        output_tokens: Some(0),
        ..ModelUsage::default()
    });
    other.settle(Outcome::Succeeded);
    gateway.spend(1900);
    pod.wait(11 * HOUR);
    assert_eq!(gateway.used(), [1000, 800]);
    drop(gateway);
    let reversed = with_meters(json!([local, general]));
    for _ in 0..2 {
        let gateway = pod.start_with(&reversed);
        assert_eq!(gateway.rows(), 0);
        assert_eq!(gateway.used(), [800, 1000]);
    }
}
