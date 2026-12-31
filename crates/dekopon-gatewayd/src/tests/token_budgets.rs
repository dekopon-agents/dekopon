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
            models: BTreeMap::new(),
            budgets: vec![ResolvedBudget {
                agent: "reviewer".parse().unwrap(),
                models: Some(BTreeSet::from(["local".to_owned()])),
                meters: self.meters.clone(),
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
            "sessions.durable is unset. Token budgets are counted in memory, so a restart resets all token budgets. Set sessions.durable.path to keep the count"
        ]
    );
    config["metering"] = json!({"models":{"local-qwen":{"meters":[{"kind":"rolling","period":"30d","limit":10_000_000}]}}});
    assert_eq!(lines(config.clone()).await, (Vec::new(), warnings));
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

fn shared(meter: MeterSpec, agent: Vec<MeterSpec>) -> ResolvedMetering {
    ResolvedMetering {
        models: BTreeMap::from([("local".into(), vec![meter])]),
        budgets: vec![ResolvedBudget {
            agent: "reviewer".parse().unwrap(),
            models: None,
            meters: agent,
        }],
    }
}

fn refused(result: Result<Admission, NotAdmitted>) -> dekopon_model_token_governor::Refusal {
    match result {
        Err(NotAdmitted::OverBudget(refusal)) => refusal,
        Err(NotAdmitted::Unsaved(error)) => panic!("{error}"),
        Ok(_) => panic!("unexpected admission"),
    }
}

#[test]
fn a_faster_refill_starts_at_the_edit_across_two_restarts() {
    let before = shared(rolling(200_000), vec![credit(100_000, 10_000, 100_000)]);
    let after = shared(rolling(200_000), vec![credit(100_000, 40_000, 100_000)]);
    let pod = Pod::new(&[]);
    let control = Pod::new(&[]);
    let mut restarted = pod.start_with(&before);
    let live = control.start_with(&before);
    for (gateway, clock) in [(&restarted, &pod), (&live, &control)] {
        gateway.spend(90_000);
        clock.wait(HOUR);
        after.reload(&gateway.metering).unwrap();
    }
    let check = |gateway: &Gateway, remaining: u64| {
        for instance in [&live, gateway] {
            assert_eq!(instance.used(), [100_000 - remaining]);
            if remaining < 30_000 {
                assert_eq!(refused(instance.admit(30_000)).remaining, 20_000);
            } else {
                instance.admit(30_000).unwrap().settle(Outcome::NotSent);
            }
        }
    };
    check(&restarted, 20_000);
    for _ in 0..2 {
        drop(restarted);
        restarted = pod.start_with(&after);
        check(&restarted, 20_000);
    }
    pod.wait(HOUR / 2);
    control.wait(HOUR / 2);
    check(&restarted, 40_000);
}

#[test]
fn a_slower_refill_keeps_earned_credit_and_counts_held_calls_once() {
    let before = shared(rolling(100_000), vec![credit(100_000, 40_000, 100_000)]);
    let after = shared(rolling(120_000), vec![credit(100_000, 10_000, 100_000)]);
    let pod = Pod::new(&[]);
    let gateway = pod.start_with(&before);
    gateway.spend(90_000);
    let held = gateway.admit(8_000).unwrap();
    pod.wait(HOUR);
    after.reload(&gateway.metering).unwrap();
    assert_eq!(gateway.used(), [50_000]);
    let check = |gateway: &Gateway, debit: i64| {
        assert_eq!(
            refused(gateway.admit_as("reviewer", "other", 50_001)).remaining,
            50_000 - debit
        );
        assert_eq!(
            refused(gateway.admit_as("planner", "local", 30_001)).remaining,
            30_000 - debit
        );
    };
    check(&gateway, 8_000);
    let killed = pod.killed();
    held.observe_usage(ModelUsage {
        input_tokens: Some(3_000),
        output_tokens: Some(0),
        ..ModelUsage::default()
    });
    held.settle(Outcome::Succeeded);
    check(&gateway, 3_000);
    drop(gateway);
    for _ in 0..2 {
        check(&pod.start_with(&after), 3_000);
        check(&killed.start_with(&after), 8_000);
    }
}

#[test]
fn settlements_on_both_sides_of_a_refill_in_one_millisecond_replay_once() {
    let before = shared(rolling(200_000), vec![credit(100_000, 10_000, 100_000)]);
    let after = shared(rolling(200_000), vec![credit(100_000, 40_000, 100_000)]);
    let pod = Pod::new(&[]);
    let gateway = pod.start_with(&before);
    gateway.spend(90_000);
    pod.wait(HOUR);
    gateway.spend(3_000);
    after.reload(&gateway.metering).unwrap();
    drop(gateway.admit(1_000).unwrap());
    assert_eq!(gateway.used(), [83_900]);
    drop(gateway);
    for _ in 0..2 {
        assert_eq!(pod.start_with(&after).used(), [83_900]);
    }
}

#[tokio::test]
async fn a_failed_refill_write_rolls_back_all_openings_and_stops_serving() {
    let limits = |rate| {
        let mut limits = shared(rolling(200_000), vec![credit(100_000, rate, 100_000)]);
        limits.budgets.push(ResolvedBudget {
            agent: "writer".parse().unwrap(),
            ..limits.budgets[0].clone()
        });
        limits
    };
    let before = limits(10_000);
    let after = limits(40_000);
    let pod = Pod::new(&[]);
    let mut gateway = pod.start_with(&before);
    gateway.spend(90_000);
    pod.wait(HOUR);
    gateway
        .acquired
        .store
        .hold_for_test()
        .execute_batch(
            "CREATE TEMP TRIGGER deny BEFORE INSERT ON budget_openings WHEN NEW.agent = 'writer'
         BEGIN SELECT RAISE(ABORT, 'denied'); END",
        )
        .unwrap();
    assert_eq!(
        after.reload(&gateway.metering),
        Err(dekopon_model_token_governor::ReloadFailed)
    );
    let cause = gateway.acquired.fatal.failed().await;
    assert!(matches!(cause, StoreError::Sqlite { .. }), "{cause:?}");
    assert_eq!(gateway.admit(1).err(), Some(NotAdmitted::Unsaved(Unsaved)));
    assert_eq!(
        gateway.sql("SELECT max(json_extract(meters, '$[0].credit.atMs')) FROM budget_openings"),
        START
    );
    drop(gateway);
    let gateway = pod.start_with(&before);
    after.reload(&gateway.metering).unwrap();
    drop(gateway);
    assert_eq!(pod.start_with(&after).used(), [80_000]);
}

#[test]
fn the_model_and_agent_share_one_charge_even_after_a_kill() {
    use dekopon_model_token_governor::BudgetOwner;
    for (meter, expiry) in [
        (rolling(100), 5 * HOUR + 5 * MINUTE),
        (
            MeterSpec::Fixed {
                limit: Tokens(100),
                period: hours(1),
            },
            HOUR,
        ),
    ] {
        let limits = shared(meter, vec![rolling(300)]);
        let pod = Pod::new(&[]);
        let gateway = pod.start_with(&limits);
        let held = gateway.admit(100).unwrap();
        let killed = pod.killed();
        held.settle(Outcome::NotSent);
        gateway.spend(100);
        drop(gateway);
        for store in [&pod, &killed] {
            for _ in 0..2 {
                let restarted = store.start_with(&limits);
                assert_eq!(restarted.used(), [100]);
                let refusal = refused(restarted.admit(1));
                assert_eq!(refusal.owner, BudgetOwner::Model("local".into()));
                assert_eq!(refusal.remaining, 0);
                assert_eq!(
                    refusal.retry_after(),
                    Some(Duration::from_millis(expiry.try_into().unwrap()))
                );
                assert_eq!(refused(restarted.admit_as("planner", "local", 1)), refusal);
                let general = refused(restarted.admit_as("reviewer", "other", 201));
                assert_eq!(
                    general.owner,
                    BudgetOwner::Agent("reviewer".parse().unwrap())
                );
                assert_eq!(general.remaining, 200);
                restarted
                    .admit_as("reviewer", "other", 200)
                    .unwrap()
                    .settle(Outcome::NotSent);
            }
            store.wait(expiry - 1);
            assert_eq!(refused(store.start_with(&limits).admit(1)).remaining, 0);
            store.wait(1);
            store
                .start_with(&limits)
                .admit(100)
                .unwrap()
                .settle(Outcome::NotSent);
        }
    }
}

#[test]
fn competing_agents_reserve_both_limits_or_neither() {
    use dekopon_model_token_governor::BudgetOwner;
    use std::{sync::Barrier, thread};
    let pod = Pod::new(&[]);
    let mut limits = shared(rolling(100), vec![rolling(80)]);
    limits.budgets.push(ResolvedBudget {
        agent: "planner".parse().unwrap(),
        models: None,
        meters: vec![rolling(80)],
    });
    let gateway = pod.start_with(&limits);
    let agent = refused(gateway.admit(81));
    assert_eq!(agent.owner, BudgetOwner::Agent("reviewer".parse().unwrap()));
    let gate = &Barrier::new(2);
    let shared = &gateway;
    let [first, second] = thread::scope(|scope| {
        ["planner", "reviewer"]
            .map(|name| {
                scope.spawn(move || {
                    gate.wait();
                    (name, shared.admit_as(name, "local", 60))
                })
            })
            .map(|thread| thread.join().unwrap())
    });
    let (winner, held, loser, refusal) = match (first, second) {
        ((winner, Ok(held)), (loser, result)) | ((loser, result), (winner, Ok(held))) => {
            (winner, held, loser, refused(result))
        }
        _ => panic!("one call must fit"),
    };
    assert_eq!(gateway.rows(), 1);
    assert_eq!(refusal.owner, BudgetOwner::Model("local".into()));
    assert_eq!(refusal.remaining, 40);
    gateway
        .admit_as(loser, "other", 80)
        .unwrap()
        .settle(Outcome::NotSent);
    gateway
        .admit_as(winner, "other", 20)
        .unwrap()
        .settle(Outcome::NotSent);
    let rest = gateway.admit_as(loser, "local", 40).unwrap();
    drop(held);
    drop(rest);
    drop(gateway);
    let restarted = pod.start_with(&limits);
    assert_eq!(
        refused(restarted.admit_as("third", "local", 11)).remaining,
        10
    );
}

#[test]
fn a_filtered_agent_still_spends_the_shared_model_limit() {
    let pod = Pod::new(&[]);
    let mut limits = shared(rolling(50), vec![rolling(10)]);
    limits.budgets[0].models = Some(["other".to_owned()].into());
    let gateway = pod.start_with(&limits);
    assert!(
        !gateway
            .metering
            .covers(&"reviewer".parse().unwrap(), "local")
    );
    gateway.spend(30);
    drop(gateway);
    let gateway = pod.start_with(&limits);
    assert_eq!(gateway.used(), [0]);
    assert_eq!(
        refused(gateway.admit_as("planner", "local", 21)).remaining,
        20
    );
}

#[test]
fn model_retention_preserves_credit_without_keeping_unrelated_calls() {
    let limits = shared(
        MeterSpec::Rolling {
            limit: Tokens(5000),
            period: hours(30 * 24),
        },
        vec![credit(1000, 100, 1000)],
    );
    for serving in [false, true] {
        let pod = Pod::new(&[]);
        let gateway = pod.start_with(&limits);
        gateway.spend(300);
        pod.wait(HOUR);
        let other = gateway.admit_as("reviewer", "other", 400).unwrap();
        gateway.spend(1300);
        other.observe_usage(ModelUsage {
            input_tokens: Some(400),
            output_tokens: Some(0),
            ..ModelUsage::default()
        });
        other.settle(Outcome::Succeeded);
        pod.wait(11 * HOUR);
        assert_eq!(gateway.used(), [800]);
        if serving {
            gateway.admit(1).unwrap().settle(Outcome::NotSent);
            assert_eq!(gateway.rows(), 3);
        }
        drop(gateway);
        for _ in 0..2 {
            let restarted = pod.start_with(&limits);
            assert_eq!(
                restarted.sql("SELECT count(*) FROM budgeted_calls WHERE model = 'other'"),
                0
            );
            assert_eq!(restarted.used(), [800]);
            assert_eq!(
                refused(restarted.admit_as("planner", "local", 3401)).remaining,
                3400
            );
        }
        pod.wait(31 * 24 * HOUR);
        let restarted = pod.start_with(&limits);
        assert_eq!(restarted.rows(), 0);
        assert_eq!(restarted.used(), [0]);
    }
}

#[tokio::test]
async fn check_collects_unknown_zero_unsupported_and_summary_model_limits() {
    use crate::metering::MeteringProblem;
    let root = catalog_root();
    let mut input = document(root.path());
    input["sessions"] = json!({"memory":{"path":"journal"},"assets":{"path":"assets"}});
    input["routes"]["/fauxlack/dev/dm"]["memory"] =
        json!({"mode":"persistent","summaries":{"model":"local-qwen"}});
    input["metering"]["models"] = json!({
        "absent":{"meters":[{"kind":"rolling","period":"30d","limit":0}]},
        "local-qwen":{"meters":[{"kind":"session","length":"5h","limit":10},
           {"kind":"credit","per":"1h","refill":1,"capacity":10,"initial":"full"}]}
    });
    let report = crate::check(write_config(root.path(), &input), None, None).await;
    let [crate::GatewaydError::Config(ConfigError::Invalid { problems, .. })] =
        report.problems.as_slice()
    else {
        panic!("{report:?}")
    };
    assert!(
        matches!(problems.as_slice(), [
        ConfigProblem::Metering(MeteringProblem::UnknownBudgetModel {model}),
        ConfigProblem::Metering(MeteringProblem::ZeroLimit {budget, meter:0}),
        ConfigProblem::Metering(MeteringProblem::UnsupportedModelMeter {meter:0,..}),
        ConfigProblem::Metering(MeteringProblem::UnsupportedModelMeter {meter:1,..}),
    ] if model=="absent" && budget=="metering.models.absent"),
        "{problems:?}"
    );
    input["metering"]["models"] =
        json!({"local-qwen":{"meters":[{"kind":"fixed","period":"1d","limit":1000}]}});
    for (model, summary) in [
        (None, json!({"model":"local-qwen"})),
        (None, json!({})),
        (Some("local-qwen"), json!({})),
    ] {
        input["routes"]["/fauxlack/dev/dm"]["model"] = json!(model);
        input["routes"]["/fauxlack/dev/dm"]["memory"]["summaries"] = summary;
        let report = crate::check(write_config(root.path(), &input), None, None).await;
        assert!(report.problems.is_empty(), "{report:?}");
        assert_eq!(report.warnings.iter().filter(|w| matches!(w, crate::CheckWarning::Route(crate::FolderWarning::UncountedSummaries {folder:_,model}) if model=="local-qwen")).count(),1);
    }
}

#[tokio::test]
async fn the_agent_only_example_still_shares_one_budget_across_models() {
    let root = temporary();
    let path = root.path().join("gateway.yaml");
    write_source(
        &path,
        include_bytes!("../../../../examples/conditional-write/gatewayd.yaml"),
    );
    let config = config::load(&path, crate::current_uid()).await.unwrap();
    let pod = Pod::new(&[]);
    let gateway = pod.start_with(&config.metering);
    let agent = "conditional-writer";
    let held = gateway.admit_as(agent, "local-reasoning", 150_000).unwrap();
    assert_eq!(
        refused(gateway.admit_as(agent, "other", 60_000)).remaining,
        50_000
    );
    gateway
        .admit_as("other", "local-reasoning", 300_000)
        .unwrap()
        .settle(Outcome::NotSent);
    held.settle(Outcome::NotSent);
}

#[test]
fn upgrade_from_released_store() {
    let pod = Pod::new(&[rolling(1000), credit(1000, 100, 1000)]);
    pod.wait(11 * HOUR);
    let acquired = DurableStore::acquire(&DurableSettings {
        path: pod.path(),
        sync: SyncMode::Normal,
    })
    .unwrap();
    // Only the retained call names a model, so earlier debt still counts against the agent alone.
    acquired.store.hold_for_test().execute_batch(r#"
        INSERT INTO budgeted_calls VALUES (1,'reviewer','local',1800039600000,0,1800039600000,60);
        INSERT INTO budget_openings VALUES ('reviewer','[{"credit":{"atMs":1800000000000,"perMs":3600000,"shortTokenMs":4320000000}}]');
    "#).unwrap();
    drop(acquired);
    let limits = shared(rolling(100), pod.meters.clone());
    for _ in 0..2 {
        let gateway = pod.start_with(&limits);
        assert_eq!(gateway.used(), [60, 160]);
        assert_eq!(refused(gateway.admit(41)).remaining, 40);
    }
}
