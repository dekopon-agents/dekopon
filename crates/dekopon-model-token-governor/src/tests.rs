use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use dekopon_core::AgentId;
use dekopon_test_support::CaptureLayer;
use parking_lot::Mutex;
use tracing::field::{Field, Visit};
use tracing_subscriber::{Layer, layer::SubscriberExt as _, util::SubscriberInitExt as _};

use crate::{
    Budget, BudgetOwner, Call, Estimate, HistoryRow, InputHint, Ledger, Meter, MeterKind,
    MeterSpec, Metering, ModelUsage, NotAdmitted, Openings, Outcome, Refusal, Retry, RowId, Sizes,
    Tokens, UnixMillis, Unsaved, Verdict, Via,
};

const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;

fn hours(count: u64) -> Duration {
    Duration::from_secs(count * 3_600)
}

fn at(millis: i64) -> UnixMillis {
    UnixMillis(millis)
}

fn agent() -> AgentId {
    "gylmar".parse().unwrap()
}

fn specs() -> [MeterSpec; 4] {
    [
        MeterSpec::Fixed {
            limit: Tokens(100),
            period: hours(24),
        },
        MeterSpec::Rolling {
            limit: Tokens(100),
            period: hours(5),
        },
        MeterSpec::Session {
            limit: Tokens(100),
            length: hours(5),
        },
        MeterSpec::Credit {
            capacity: Tokens(100),
            refill: Tokens(100),
            per: hours(1),
            initial: Tokens(100),
        },
    ]
}

#[test]
fn every_kind_allows_up_to_its_limit_and_refuses_one_token_past_it() {
    for spec in specs() {
        let mut meter = Meter::new(spec, at(0));
        meter.charge(at(1), Tokens(60));
        assert_eq!(meter.check(at(1), Tokens(40)), Verdict::Allow, "{spec:?}");
        assert!(
            matches!(meter.check(at(1), Tokens(41)), Verdict::Wait(_)),
            "{spec:?}"
        );
    }
}

#[test]
fn every_kind_reports_never_when_the_request_exceeds_its_whole_limit() {
    for spec in specs() {
        let meter = Meter::new(spec, at(0));
        assert_eq!(meter.check(at(0), Tokens(101)), Verdict::Never, "{spec:?}");
    }
}

#[test]
fn every_kind_reports_its_exact_wait() {
    let waits = [
        Duration::from_millis(u64::try_from(24 * HOUR - 10 * MINUTE).unwrap()),
        Duration::from_millis(u64::try_from(5 * HOUR + 5 * MINUTE).unwrap()),
        Duration::from_millis(u64::try_from(5 * HOUR).unwrap()),
        Duration::from_secs(36),
    ];
    for (spec, expected) in specs().into_iter().zip(waits) {
        let mut meter = Meter::new(spec, at(0));
        meter.charge(at(10 * MINUTE), Tokens(100));
        assert_eq!(
            meter.check(at(10 * MINUTE), Tokens(1)),
            Verdict::Wait(expected),
            "{spec:?}"
        );
    }
}

#[test]
fn every_kind_turns_overdraw_into_debt_that_delays_the_next_allow() {
    for spec in specs() {
        let mut meter = Meter::new(spec, at(0));
        meter.charge(at(MINUTE), Tokens(150));
        assert_eq!(meter.status(at(MINUTE)).remaining, -50, "{spec:?}");
        let Verdict::Wait(debt_wait) = meter.check(at(MINUTE), Tokens(1)) else {
            panic!("{spec:?} allowed while in debt");
        };
        let mut fresh = Meter::new(spec, at(0));
        fresh.charge(at(MINUTE), Tokens(100));
        let Verdict::Wait(full_wait) = fresh.check(at(MINUTE), Tokens(1)) else {
            panic!("{spec:?} allowed while full");
        };
        assert!(debt_wait >= full_wait, "{spec:?}");
    }
    let mut credit = Meter::new(specs()[3], at(0));
    credit.charge(at(0), Tokens(150));
    assert_eq!(
        credit.check(at(0), Tokens(1)),
        Verdict::Wait(Duration::from_secs(36 * 51))
    );
}

#[test]
fn a_fixed_window_resets_at_the_epoch_multiple() {
    let mut meter = Meter::new(specs()[0], at(0));
    meter.charge(at(24 * HOUR - 1), Tokens(100));
    assert!(matches!(
        meter.check(at(24 * HOUR - 1), Tokens(1)),
        Verdict::Wait(_)
    ));
    assert_eq!(meter.check(at(24 * HOUR), Tokens(100)), Verdict::Allow);
}

#[test]
fn rolling_spend_expires_bucket_by_bucket() {
    let mut meter = Meter::new(specs()[1], at(0));
    meter.charge(at(0), Tokens(40));
    meter.charge(at(HOUR), Tokens(60));
    let first_expires = 5 * HOUR + 5 * MINUTE;
    assert_eq!(meter.status(at(first_expires - 1)).used, Tokens(100));
    assert_eq!(meter.status(at(first_expires)).used, Tokens(60));
    assert_eq!(meter.status(at(first_expires + HOUR)).used, Tokens(0));
}

#[test]
fn a_session_opens_on_a_charge_and_never_on_a_refused_check() {
    let mut meter = Meter::new(specs()[2], at(0));
    assert_eq!(meter.check(at(0), Tokens(101)), Verdict::Never);
    assert_eq!(meter.status(at(0)).used, Tokens(0));
    meter.charge(at(2 * HOUR), Tokens(100));
    assert_eq!(
        meter.check(at(2 * HOUR), Tokens(1)),
        Verdict::Wait(hours(5))
    );
    assert_eq!(meter.check(at(7 * HOUR), Tokens(100)), Verdict::Allow);
}

#[test]
fn credit_caps_at_capacity_and_spend_below_the_refill_rate_never_refuses() {
    let mut meter = Meter::new(specs()[3], at(0));
    assert_eq!(meter.status(at(10 * HOUR)).remaining, 100);
    for minute in 0..600 {
        let now = at(minute * MINUTE);
        assert_eq!(meter.check(now, Tokens(1)), Verdict::Allow);
        meter.charge(now, Tokens(1));
    }
}

#[test]
fn time_going_backwards_does_not_unspend() {
    let mut meter = Meter::new(specs()[1], at(0));
    meter.charge(at(10 * HOUR), Tokens(100));
    meter.charge(at(HOUR), Tokens(1));
    assert_eq!(meter.status(at(0)).used, Tokens(101));
    assert!(matches!(meter.check(at(0), Tokens(1)), Verdict::Wait(_)));
}

fn budget(specs: &[MeterSpec]) -> Budget {
    Budget::new(agent(), None, specs, at(0))
}

#[test]
fn a_budget_refuses_when_any_meter_refuses_and_names_the_longest_wait() {
    let mut budget = budget(&[
        MeterSpec::Rolling {
            limit: Tokens(100),
            period: hours(1),
        },
        MeterSpec::Session {
            limit: Tokens(100),
            length: hours(5),
        },
        MeterSpec::Credit {
            capacity: Tokens(1_000),
            refill: Tokens(1),
            per: hours(1),
            initial: Tokens(1_000),
        },
    ]);
    let reservation = budget.reserve(at(0), Tokens(100)).unwrap();
    budget.settle(reservation, at(0), Tokens(100));
    let refusal = budget.explain(at(0), Tokens(10)).unwrap();
    assert_eq!(refusal.meter, MeterKind::Session { length: hours(5) });
    assert_eq!(refusal.retry, Retry::After(hours(5)));
    let never = budget.explain(at(0), Tokens(500)).unwrap();
    assert_eq!(never.retry, Retry::Never);
}

#[test]
fn a_second_caller_sees_the_first_callers_reservation() {
    let mut budget = budget(&specs()[1..2]);
    let first = budget.reserve(at(0), Tokens(70)).unwrap();
    assert!(budget.reserve(at(0), Tokens(31)).is_err());
    budget.settle(first, at(0), Tokens(20));
    assert!(budget.reserve(at(0), Tokens(80)).is_ok());
}

#[test]
fn a_refusal_counts_reservations_in_flight_as_spent() {
    let mut budget = budget(&specs()[1..2]);
    let _first = budget.reserve(at(0), Tokens(70)).unwrap();
    let refusal = budget.reserve(at(0), Tokens(40)).unwrap_err();
    assert_eq!(refusal.remaining, 30);
}

#[test]
fn settling_under_the_estimate_frees_the_difference() {
    let mut budget = budget(&specs()[1..2]);
    let reservation = budget.reserve(at(0), Tokens(90)).unwrap();
    budget.settle(reservation, at(0), Tokens(30));
    assert_eq!(budget.statuses(at(0))[0].1.remaining, 70);
    assert!(budget.explain(at(0), Tokens(70)).is_none());
}

#[test]
fn credit_refills_at_each_rate_only_while_it_is_active() {
    let mut budget = budget(&[specs()[3]]);
    budget.charge(at(0), Tokens(80));
    let change = at(15 * MINUTE);
    budget.reload_limits(
        change,
        &[MeterSpec::Credit {
            capacity: Tokens(60),
            refill: Tokens(20),
            per: hours(1),
            initial: Tokens(60),
        }],
    );
    assert_eq!(budget.statuses(change)[0].1.remaining, 5);
    let later = at(30 * MINUTE);
    assert!(budget.explain(later, Tokens(10)).is_none());
    assert_eq!(
        budget.explain(later, Tokens(11)).unwrap().retry,
        Retry::After(Duration::from_secs(180))
    );
    budget.charge(later, Tokens(14));
    let status = budget.statuses(later)[0].1;
    assert_eq!(status.limit, Tokens(60));
    assert_eq!(status.remaining, -4);
}

#[test]
fn a_credit_meter_without_history_keeps_its_initial_credit() {
    let spec = MeterSpec::Credit {
        capacity: Tokens(100),
        refill: Tokens(10),
        per: hours(1),
        initial: Tokens(5),
    };
    let mut budget = Budget::new(agent(), None, &[spec], at(10 * HOUR));
    budget.restore(at(10 * HOUR), &[], &[]);
    assert_eq!(budget.statuses(at(10 * HOUR))[0].1.remaining, 5);
}

#[test]
fn restore_never_clamps_history_to_boot() {
    let boot = 10 * HOUR;
    let mut budget = budget(&specs()[1..2]);
    let old = boot - 4 * HOUR;
    budget.restore(at(boot), &[], &[(at(old), Tokens(50))]);
    let reservation = budget.reserve(at(boot), Tokens(10)).unwrap();
    budget.settle(reservation, at(boot), Tokens(10));
    assert_eq!(budget.statuses(at(boot))[0].1.used, Tokens(60));
    let expires = old + 5 * HOUR + 5 * MINUTE;
    assert_eq!(budget.statuses(at(expires - 1))[0].1.used, Tokens(60));
    assert_eq!(budget.statuses(at(expires))[0].1.used, Tokens(10));
}

struct Seeded(u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        value ^ (value >> 31)
    }
}

#[test]
fn restored_history_plus_the_live_tail_matches_live_charging_within_tolerance() {
    let slow_credit = MeterSpec::Credit {
        capacity: Tokens(100),
        refill: Tokens(20),
        per: hours(1),
        initial: Tokens(30),
    };
    for seed in 0..50 {
        let mut random = Seeded(seed);
        for spec in specs().into_iter().chain([slow_credit]) {
            let boot = 40 * HOUR;
            let mut live = Meter::new(spec, at(0));
            let mut restored = budget(&[spec]);
            let mut history = Vec::new();
            let mut tail = Vec::new();
            let mut now = 0;
            while now < boot + 30 * MINUTE {
                let idle = if random.next().is_multiple_of(10) {
                    6 * HOUR
                } else {
                    0
                };
                now += idle
                    + i64::try_from(random.next() % u64::try_from(90 * MINUTE).unwrap()).unwrap();
                let spent = Tokens(random.next() % 40);
                live.charge(at(now), spent);
                if now < boot {
                    history.push((at(now), spent));
                } else {
                    tail.push((at(now), spent));
                }
            }
            let since = boot - i64::try_from(restored.horizon(at(boot)).as_millis()).unwrap();
            let kept = history.partition_point(|(time, _)| time.0 < since);
            let started = restored.openings_after(at(0), &[], &[]);
            let openings = restored.openings_after(at(boot), &started, &history[..kept]);
            restored.restore(at(boot), &openings, &history[kept..]);
            for (time, spent) in tail {
                restored.charge(time, spent);
            }
            assert_eq!(
                restored.statuses(at(now))[0].1,
                live.status(at(now)),
                "seed {seed} {spec:?}"
            );
        }
    }
}

#[test]
fn a_restored_credit_meter_keeps_what_is_owed_when_its_capacity_or_period_changes() {
    let credit = |capacity, refill, per| MeterSpec::Credit {
        capacity: Tokens(capacity),
        refill: Tokens(refill),
        per: hours(per),
        initial: Tokens(capacity),
    };
    let mut live = budget(&[credit(100, 10, 1)]);
    live.charge(at(0), Tokens(130));
    let openings = live.openings_after(at(0), &[], &[(at(0), Tokens(130))]);
    for (spec, remaining) in [
        (credit(100, 10, 1), -10),
        (credit(400, 10, 1), 290),
        (credit(100, 20, 2), -10),
    ] {
        let mut restored = budget(&[spec]);
        restored.restore(at(2 * HOUR), &openings, &[]);
        assert_eq!(restored.statuses(at(2 * HOUR))[0].1.remaining, remaining);
    }
}

#[test]
fn each_restored_meter_takes_the_opening_of_its_own_kind_and_length() {
    let session = |length| MeterSpec::Session {
        limit: Tokens(100),
        length: hours(length),
    };
    let first = budget(&[session(1), specs()[3], session(5)]);
    let openings = first.openings_after(at(0), &[], &[(at(0), Tokens(60))]);
    let mut restored = budget(&[session(5), session(2), specs()[3]]);
    restored.restore(at(HOUR), &openings, &[(at(4 * HOUR), Tokens(30))]);
    let used = |now| {
        restored
            .statuses(at(now))
            .into_iter()
            .map(|(_, status)| status.used.0)
            .collect::<Vec<_>>()
    };
    assert_eq!(used(4 * HOUR), [30, 30, 30]);
    assert_eq!(used(5 * HOUR), [0, 30, 0]);
}

#[test]
fn a_call_settled_after_the_clock_goes_back_is_recorded_when_it_was_charged() {
    let mut budget = budget(&specs()[1..2]);
    budget.charge(at(HOUR), Tokens(10));
    let reservation = budget.reserve(at(0), Tokens(10)).unwrap();
    assert_eq!(budget.settle(reservation, at(0), Tokens(10)), at(HOUR));
}

fn refusal(meter: MeterKind, limit: u64, remaining: i64, requested: u64, retry: Retry) -> Refusal {
    Refusal {
        owner: crate::BudgetOwner::Agent(agent()),
        meter,
        limit: Tokens(limit),
        remaining,
        requested: Tokens(requested),
        retry,
    }
}

#[test]
fn the_refusal_reads_as_one_of_three_sentences() {
    assert_eq!(
        refusal(
            MeterKind::Rolling { period: hours(5) },
            1_000,
            10,
            100,
            Retry::After(Duration::from_secs(14 * 60 + 20))
        )
        .to_string(),
        "I'm at 99% of my token budget (5-hour rolling window): 10 tokens left and this message needs about 100. Try again in 15 minutes."
    );
    assert_eq!(
        refusal(
            MeterKind::Fixed { period: hours(24) },
            100_000,
            -1_200,
            100,
            Retry::After(Duration::from_secs(2 * 3_600 + 60))
        )
        .to_string(),
        "I've used up my token budget (daily window), and then some: 1,200 tokens over. It resets in 3 hours."
    );
    assert_eq!(
        refusal(MeterKind::Credit, 100_000, 100_000, 180_000, Retry::Never).to_string(),
        "This message needs about 180,000 tokens, more than my whole 100,000-token budget (credit bucket). Too big to run; try a smaller ask."
    );
}

#[test]
fn a_guest_refusal_speaks_of_the_agent() {
    let near = refusal(
        MeterKind::Session { length: hours(5) },
        1_000,
        10,
        100,
        Retry::After(Duration::from_secs(90)),
    );
    assert_eq!(
        near.for_guest().to_string(),
        "The agent gylmar is at 99% of its token budget (5-hour session window): 10 tokens left and this request needs about 100. Try again in 2 minutes."
    );
    let never = refusal(MeterKind::Credit, 100, 100, 180, Retry::Never);
    assert_eq!(
        never.for_guest().to_string(),
        "This request needs about 180 tokens, more than the agent gylmar's whole 100-token budget (credit bucket). Too big to run; try a smaller ask."
    );
    let over = refusal(
        MeterKind::Fixed { period: hours(24) },
        100_000,
        -1_200,
        100,
        Retry::After(Duration::from_secs(2 * 3_600 + 60)),
    );
    assert_eq!(
        over.for_guest().to_string(),
        "The agent gylmar has used up its token budget (daily window), and then some: 1,200 tokens over. It resets in 3 hours."
    );
}

#[test]
fn a_refusal_of_waiting_work_asks_nobody_to_try_again() {
    let near = refusal(
        MeterKind::Session { length: hours(5) },
        1_000,
        10,
        100,
        Retry::After(Duration::from_secs(90)),
    );
    assert_eq!(
        near.for_waiting_work().to_string(),
        "I'm at 99% of my token budget (5-hour session window): 10 tokens left and this work needs about 100. It has room again in 2 minutes."
    );
}

type RecordFields = Vec<(String, String)>;

#[derive(Clone, Default)]
struct MeterRecords(Arc<Mutex<Vec<RecordFields>>>);

struct Fields<'a>(&'a mut Vec<(String, String)>);

impl Visit for Fields<'_> {
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0
            .push((field.name().to_owned(), format!("i64:{value}")));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push((field.name().to_owned(), value.to_owned()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.push((field.name().to_owned(), format!("{value:?}")));
    }
}

impl<S: tracing::Subscriber> Layer<S> for MeterRecords {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if event.metadata().target() == "meter" {
            let mut fields = Vec::new();
            event.record(&mut Fields(&mut fields));
            self.0.lock().push(fields);
        }
    }
}

impl MeterRecords {
    fn field(&self, index: usize, name: &str) -> String {
        self.0.lock()[index]
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, value)| value.clone())
            .unwrap_or_default()
    }

    fn len(&self) -> usize {
        self.0.lock().len()
    }
}

fn capture() -> (MeterRecords, tracing::subscriber::DefaultGuard) {
    let records = MeterRecords::default();
    let guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(records.clone()));
    (records, guard)
}

fn metering(limit: u64) -> (Arc<Metering>, Arc<AtomicI64>) {
    let clock = Arc::new(AtomicI64::new(HOUR));
    let now = Arc::clone(&clock);
    let budget = Budget::new(
        agent(),
        Some(BTreeSet::from(["astra".to_owned()])),
        &[MeterSpec::Rolling {
            limit: Tokens(limit),
            period: hours(5),
        }],
        at(0),
    );
    let metering = Metering::new(
        vec![budget],
        Arc::new(move || UnixMillis(now.load(Ordering::Relaxed))),
    );
    (Arc::new(metering), clock)
}

pub(super) fn call(model: &str) -> Call {
    Call {
        agent: agent(),
        model: model.to_owned(),
        backend: "codex",
        effort: None,
        via: Via::Agent,
    }
}

pub(super) fn estimate(input: u64) -> Estimate {
    Estimate {
        input: Tokens(input),
        output_reserve: Tokens(10),
    }
}

fn used(metering: &Metering) -> u64 {
    metering.statuses(&agent()).unwrap()[0].1.used.0
}

#[test]
fn a_call_past_the_limit_is_charged_and_leaves_the_next_one_refused() {
    let (metering, _) = metering(100);
    assert!(metering.admit(call("astra"), estimate(95)).is_err());
    let admission = metering
        .admit_past_limit(call("astra"), estimate(95))
        .unwrap();
    assert!(matches!(
        metering.admit(call("astra"), estimate(1)),
        Err(NotAdmitted::OverBudget(Refusal { remaining: -5, .. }))
    ));
    admission.settle(Outcome::Succeeded);
    assert_eq!(used(&metering), 95);
    assert!(metering.admit(call("astra"), estimate(1)).is_err());
    drop(
        metering
            .admit_past_limit(call("uncovered"), estimate(95))
            .unwrap(),
    );
    assert_eq!(used(&metering), 95);
}

#[test]
fn a_settled_call_charges_once_and_emits_one_record() {
    let (records, _guard) = capture();
    let (metering, _) = metering(1_000);
    let admission = metering.admit(call("astra"), estimate(100)).unwrap();
    admission.observe_usage(ModelUsage {
        input_tokens: Some(120),
        output_tokens: Some(30),
        cached_input_tokens: Some(100),
        cache_write_tokens: Some(0),
        ..ModelUsage::default()
    });
    admission.settle(Outcome::Succeeded);
    assert_eq!(used(&metering), 150);
    assert_eq!(records.len(), 1);
    assert_eq!(records.field(0, "usage.input_tokens"), "i64:120");
    assert_eq!(records.field(0, "usage.output_tokens"), "i64:30");
    assert_eq!(records.field(0, "usage.cached_input_tokens"), "i64:100");
    assert_eq!(records.field(0, "usage.cache_write_tokens"), "i64:0");
    assert_eq!(records.field(0, "meter.schema"), "i64:1");
    assert_eq!(records.field(0, "meter.estimate.input_tokens"), "i64:100");
    assert_eq!(records.field(0, "usage.source"), "reported");
    assert_eq!(records.field(0, "outcome"), "succeeded");
    assert_eq!(records.field(0, "meter.via"), "agent");
    assert_eq!(records.field(0, "model.name"), "astra");
}

#[test]
fn usage_then_a_cancel_settles_reported_input_and_estimated_output() {
    let (records, _guard) = capture();
    let (metering, _) = metering(1_000);
    let admission = metering.admit(call("astra"), estimate(100)).unwrap();
    admission.observe_usage(ModelUsage {
        input_tokens: Some(80),
        ..ModelUsage::default()
    });
    admission.observe_text(41);
    admission.settle(Outcome::Cancelled);
    assert_eq!(used(&metering), 80 + 11);
    assert_eq!(records.field(0, "outcome"), "cancelled");
    assert_eq!(records.field(0, "usage.source"), "partial");
}

#[test]
fn an_unsettled_drop_charges_the_estimate() {
    let (records, _guard) = capture();
    let (metering, _) = metering(1_000);
    drop(metering.admit(call("astra"), estimate(100)).unwrap());
    assert_eq!(used(&metering), 100);
    assert_eq!(records.len(), 1);
    assert_eq!(records.field(0, "outcome"), "cancelled");
    assert_eq!(records.field(0, "usage.source"), "estimated");
}

#[test]
fn a_dropped_admission_has_no_returned_error_kind() {
    let capture = CaptureLayer::new();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let (metering, _) = metering(1_000);
    drop(metering.admit(call("astra"), estimate(100)).unwrap());
    let charges = capture.events_where("meter", &[("message", "model.call.charged")]);
    assert_eq!(charges.len(), 1);
    assert_eq!(charges[0].field("error.kind"), None);
    assert_eq!(charges[0].field("outcome"), Some("cancelled"));
    assert_eq!(charges[0].field("usage.source"), Some("estimated"));
    assert_eq!(charges[0].field("usage.input_tokens"), Some("100"));
    assert_eq!(charges[0].field("usage.output_tokens"), Some("0"));
}

#[test]
fn a_call_not_sent_charges_nothing() {
    let (records, _guard) = capture();
    let (metering, _) = metering(1_000);
    let admission = metering.admit(call("astra"), estimate(100)).unwrap();
    admission.settle(Outcome::NotSent);
    assert_eq!(used(&metering), 0);
    assert_eq!(records.field(0, "outcome"), "failed");
    assert_eq!(records.field(0, "usage.input_tokens"), "i64:0");
}

#[test]
fn a_refused_call_emits_a_zero_refused_record() {
    let (records, _guard) = capture();
    let (metering, _) = metering(100);
    let refusal = metering
        .admit(call("astra"), estimate(200))
        .err()
        .expect("over the limit");
    assert!(matches!(
        refusal,
        NotAdmitted::OverBudget(Refusal {
            retry: Retry::Never,
            ..
        })
    ));
    assert_eq!(records.len(), 1);
    assert_eq!(records.field(0, "outcome"), "refused");
    assert_eq!(records.field(0, "usage.input_tokens"), "i64:0");
}

#[test]
fn only_a_refused_charge_names_the_budget_that_stopped_the_call() {
    let fixed = |limit, period| MeterSpec::Fixed {
        limit: Tokens(limit),
        period: hours(period),
    };
    for (personal, shared, expected, wait) in [
        (fixed(100, 1), fixed(200, 2), "agent", 1),
        (fixed(200, 1), fixed(100, 2), "model", 2),
        (fixed(100, 1), fixed(100, 2), "model", 2),
        (fixed(100, 2), fixed(100, 1), "agent", 2),
    ] {
        let (records, _guard) = capture();
        let metering = Arc::new(Metering::new(
            vec![
                Budget::new(agent(), None, &[personal], at(0)),
                Budget::for_model("alpha".into(), &[shared], at(0)),
            ],
            Arc::new(|| at(0)),
        ));
        let admission = metering.admit(call("alpha"), estimate(90)).unwrap();
        admission.observe_usage(ModelUsage {
            input_tokens: Some(90),
            output_tokens: Some(10),
            ..ModelUsage::default()
        });
        admission.settle(Outcome::Succeeded);
        assert_eq!(records.len(), 1);
        assert_eq!(records.field(0, "outcome"), "succeeded");
        assert!(
            !records.0.lock()[0]
                .iter()
                .any(|(key, _)| key == "meter.refused_by")
        );

        let refusal = match metering.admit(call("alpha"), estimate(1)) {
            Err(NotAdmitted::OverBudget(refusal)) => refusal,
            Err(NotAdmitted::Unsaved(error)) => panic!("{error}"),
            Ok(_) => panic!("unexpected admission"),
        };
        assert_eq!(refusal.retry, Retry::After(hours(wait)));
        assert_eq!(records.len(), 2);
        assert_eq!(records.field(1, "message"), "model.call.charged");
        assert_eq!(records.field(1, "outcome"), "refused");
        assert_eq!(records.field(1, "agent"), agent().as_str());
        assert_eq!(records.field(1, "model.name"), "alpha");
        assert_eq!(records.field(1, "usage.input_tokens"), "i64:0");
        assert_eq!(records.field(1, "usage.output_tokens"), "i64:0");
        let owner = match refusal.owner {
            BudgetOwner::Agent(id) => {
                assert_eq!(records.field(1, "agent"), id.as_str());
                "agent"
            }
            BudgetOwner::Model(name) => {
                assert_eq!(records.field(1, "model.name"), name);
                "model"
            }
        };
        assert_eq!(owner, expected);
        assert_eq!(records.field(1, "meter.refused_by"), owner);
    }
}

#[test]
fn a_model_outside_the_budget_filter_is_recorded_but_never_refused() {
    let (records, _guard) = capture();
    let (metering, _) = metering(100);
    let admission = metering.admit(call("terra"), estimate(10_000)).unwrap();
    admission.settle(Outcome::Failed);
    assert_eq!(used(&metering), 0);
    assert_eq!(records.len(), 1);
}

#[test]
fn an_agent_without_a_budget_is_never_refused() {
    let (metering, _) = metering(100);
    let mut other = call("astra");
    other.agent = "other".parse().unwrap();
    metering
        .admit(other, estimate(1_000_000))
        .unwrap()
        .settle(Outcome::Succeeded);
}

#[test]
fn an_admission_is_send() {
    fn send<T: Send + 'static>() {}
    send::<crate::Admission>();
}

#[tokio::test]
async fn an_admission_held_across_an_await_and_a_blocking_call_share_one_budget() {
    let (metering, _) = metering(1_000);
    let gate = Arc::new(tokio::sync::Notify::new());
    let held = {
        let metering = Arc::clone(&metering);
        let gate = Arc::clone(&gate);
        tokio::spawn(async move {
            let admission = metering.admit(call("astra"), estimate(600)).unwrap();
            gate.notified().await;
            admission.settle(Outcome::Succeeded);
        })
    };
    tokio::task::yield_now().await;
    while metering.admit(call("astra"), estimate(390)).is_ok() {
        tokio::task::yield_now().await;
    }
    let blocking = Arc::clone(&metering);
    let second = tokio::task::spawn_blocking(move || {
        blocking
            .admit(call("astra"), estimate(390))
            .map(|admission| admission.settle(Outcome::NotSent))
            .is_err()
    })
    .await
    .unwrap();
    assert!(
        second,
        "the blocking caller saw the async caller's reservation"
    );
    gate.notify_one();
    held.await.unwrap();
}

#[tokio::test]
async fn an_admission_aborted_mid_await_charges_what_it_observed_once() {
    let (records, _guard) = capture();
    let (metering, _) = metering(1_000);
    let admission = metering.admit(call("astra"), estimate(100)).unwrap();
    admission.observe_text(400);
    let task = tokio::spawn(async move {
        let _admission = admission;
        std::future::pending::<()>().await;
    });
    tokio::task::yield_now().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(used(&metering), 200);
    assert_eq!(records.len(), 1);
    assert_eq!(records.field(0, "outcome"), "cancelled");
}

#[test]
fn restore_applies_only_matching_rows_beneath_the_live_calls() {
    let (records, _guard) = capture();
    let (metering, clock) = metering(1_000);
    let rows = [("astra", 300), ("terra", 500)].map(|(model, tokens)| HistoryRow {
        agent: agent(),
        model: model.to_owned(),
        at: at(0),
        tokens: Tokens(tokens),
    });
    metering.restore(&Openings::new(), &rows);
    assert_eq!(records.len(), 1);
    assert_eq!(records.field(0, "message"), "meter.restore");
    assert_eq!(records.field(0, "agent"), "gylmar");
    assert_eq!(records.field(0, "rows"), "1");
    assert_eq!(records.field(0, "used_tokens"), "i64:300");
    metering
        .admit(call("astra"), estimate(100))
        .unwrap()
        .settle(Outcome::Succeeded);
    assert_eq!(used(&metering), 400);
    clock.store(2 * HOUR, Ordering::Relaxed);
    assert_eq!(
        metering.advance_windows(at(2 * HOUR)),
        [at(i64::MIN)..at(2 * HOUR).saturating_sub(hours(5) + Duration::from_secs(300))]
    );
}

#[test]
fn each_boot_reports_restored_rows_and_usage_per_agent_and_model() {
    let other: AgentId = "other".parse().unwrap();
    let rows = [
        (agent(), "alpha", 30),
        (other.clone(), "alpha", 70),
        (agent(), "beta", 40),
    ]
    .map(|(agent, model, tokens)| HistoryRow {
        agent,
        model: model.into(),
        at: at(0),
        tokens: Tokens(tokens),
    });
    for _ in 0..2 {
        let (records, _guard) = capture();
        let meters = [rolling(1_000)];
        let metering = Metering::new(
            vec![
                Budget::new(agent(), Some(["alpha".into()].into()), &meters, at(HOUR)),
                Budget::new(other.clone(), None, &meters, at(HOUR)),
                Budget::for_model("alpha".into(), &meters, at(HOUR)),
                Budget::for_model("beta".into(), &meters, at(HOUR)),
            ],
            Arc::new(|| at(HOUR)),
        );
        metering.restore(&Openings::new(), &rows);
        assert_eq!(records.len(), 4);
        for (field, name, count, used) in [
            ("agent", agent().as_str(), "1", "i64:30"),
            ("agent", other.as_str(), "1", "i64:70"),
            ("model.name", "alpha", "2", "i64:100"),
            ("model.name", "beta", "1", "i64:40"),
        ] {
            let index = (0..records.len())
                .find(|&i| records.field(i, field) == name)
                .unwrap();
            assert_eq!(records.field(index, "message"), "meter.restore");
            assert_eq!(records.field(index, "rows"), count);
            assert_eq!(records.field(index, "used_tokens"), used);
        }
    }
}

#[test]
fn the_restore_record_gives_the_used_amount_of_the_meter_nearest_its_limit() {
    let (records, _guard) = capture();
    let rolling = |limit, period| MeterSpec::Rolling {
        limit: Tokens(limit),
        period: hours(period),
    };
    let windows = [rolling(1_000, 48), rolling(100, 1)];
    let agent_budget = Budget::new(agent(), None, &windows, at(0));
    let model_budget = Budget::for_model("astra".into(), &windows, at(0));
    let metering = Metering::new(vec![agent_budget, model_budget], Arc::new(|| at(24 * HOUR)));
    let row = |time, tokens| HistoryRow {
        agent: agent(),
        model: "astra".to_owned(),
        at: at(time),
        tokens: Tokens(tokens),
    };
    metering.restore(&Openings::new(), &[row(HOUR, 500), row(24 * HOUR, 60)]);
    assert_eq!(records.len(), 2);
    for i in 0..records.len() {
        assert_eq!(records.field(i, "rows"), "2");
        assert_eq!(records.field(i, "used_tokens"), "i64:60");
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Saved {
    Admitted(String, u64),
    Settled(i64, u64),
}

pub(super) fn rolling(limit: u64) -> MeterSpec {
    MeterSpec::Rolling {
        limit: Tokens(limit),
        period: hours(5),
    }
}

fn with_ledger(limit: u64, refuse: bool) -> (Arc<Metering>, Arc<Mutex<Vec<Saved>>>) {
    let meter = rolling(limit);
    let metering = Metering::new(
        vec![
            Budget::new(agent(), Some(["astra".to_owned()].into()), &[meter], at(0)),
            Budget::for_model("astra".into(), &[meter], at(0)),
        ],
        Arc::new(|| at(HOUR)),
    );
    let saved = Arc::new(Mutex::new(Vec::new()));
    let (admitted, settled) = (Arc::clone(&saved), Arc::clone(&saved));
    let metering = metering.with_ledger(Ledger {
        admitted: Box::new(move |call| {
            if refuse {
                return Err(Unsaved);
            }
            let mut saved = admitted.lock();
            saved.push(Saved::Admitted(call.model.to_owned(), call.estimate.0));
            Ok(RowId(i64::try_from(saved.len()).unwrap()))
        }),
        reload: Box::new(|change| {
            assert!(change.apply().is_empty());
            Ok(())
        }),
        settled: Box::new(move |settlement| {
            let (row, _, tokens) = settlement.finish();
            settled.lock().push(Saved::Settled(row.0, tokens.0));
        }),
    });
    (Arc::new(metering), saved)
}

#[test]
fn reload_keeps_spend_and_settles_a_held_call_once_on_both_budgets() {
    use std::collections::BTreeMap;

    let (metering, saved) = with_ledger(100, false);
    metering
        .admit(call("astra"), estimate(20))
        .unwrap()
        .settle(Outcome::Succeeded);
    let held = metering.admit(call("astra"), estimate(60)).unwrap();
    metering
        .reload_limits(
            BTreeMap::from([(&agent(), [rolling(120)].as_slice())]),
            &BTreeMap::from([("astra".into(), vec![rolling(150)])]),
        )
        .unwrap();
    let balances = || {
        let guest = Call {
            agent: "other".parse().unwrap(),
            via: Via::Proxy { session: None },
            ..call("astra")
        };
        [call("astra"), guest].map(|call| match metering.admit(call, estimate(140)) {
            Err(NotAdmitted::OverBudget(refusal)) => (refusal.limit.0, refusal.remaining),
            Err(NotAdmitted::Unsaved(error)) => panic!("{error}"),
            Ok(_) => panic!("unexpected admission"),
        })
    };
    assert_eq!(balances(), [(120, 30), (150, 60)]);
    held.observe_usage(ModelUsage {
        input_tokens: Some(35),
        output_tokens: Some(5),
        ..Default::default()
    });
    held.settle(Outcome::Succeeded);
    assert_eq!(balances(), [(120, 60), (150, 90)]);
    assert_eq!(
        *saved.lock(),
        [
            Saved::Admitted("astra".into(), 30),
            Saved::Settled(1, 20),
            Saved::Admitted("astra".into(), 70),
            Saved::Settled(3, 40),
        ]
    );
    metering
        .admit(call("astra"), estimate(50))
        .unwrap()
        .settle(Outcome::NotSent);
}

#[test]
fn only_a_call_that_holds_a_reservation_is_saved_and_it_settles_once() {
    let (metering, saved) = with_ledger(100, false);
    let admission = metering.admit(call("astra"), estimate(50)).unwrap();
    assert!(metering.admit(call("astra"), estimate(50)).is_err());
    drop(metering.admit(call("terra"), estimate(50)).unwrap());
    let stranger = Call {
        agent: "other".parse().unwrap(),
        ..call("terra")
    };
    drop(metering.admit(stranger, estimate(50)).unwrap());
    admission.settle(Outcome::NotSent);
    drop(
        metering
            .admit_past_limit(call("astra"), estimate(500))
            .unwrap(),
    );
    assert_eq!(
        *saved.lock(),
        [
            Saved::Admitted("astra".to_owned(), 60),
            Saved::Settled(1, 0),
            Saved::Admitted("astra".to_owned(), 510),
            Saved::Settled(3, 500),
        ]
    );
}

#[test]
fn a_call_that_could_not_be_saved_gives_its_reservation_back() {
    let (metering, _) = with_ledger(100, true);
    for _ in 0..3 {
        assert_eq!(
            metering.admit(call("astra"), estimate(80)).err(),
            Some(NotAdmitted::Unsaved(Unsaved))
        );
    }
    assert_eq!(used(&metering), 0);
}

#[test]
fn the_estimate_takes_the_larger_of_the_bytes_and_the_hint() {
    let hint = InputHint::default();
    let whole = |images| Sizes { bytes: 400, images };
    let fresh = |images| Sizes { bytes: 40, images };
    assert_eq!(
        Estimate::from_sizes(whole(1), Some((&hint, fresh(1))), Tokens(5)).input,
        Tokens(1_100)
    );
    hint.observe(&ModelUsage {
        input_tokens: Some(5_000),
        ..ModelUsage::default()
    });
    assert_eq!(
        Estimate::from_sizes(whole(0), Some((&hint, fresh(0))), Tokens(5)).input,
        Tokens(5_010)
    );
    assert_eq!(
        Estimate::from_sizes(whole(1), Some((&hint, fresh(1))), Tokens(5)).input,
        Tokens(6_010)
    );
    assert_eq!(Estimate::output_reserve(None, true), Tokens(4_096));
    assert_eq!(Estimate::output_reserve(Some(7), true), Tokens(7));
    assert_eq!(Estimate::output_reserve(None, false), Tokens(1_024));
}

#[test]
fn a_summary_call_writes_one_meter_record_and_is_never_admitted() {
    let (metering, _) = metering(100);
    let (records, _subscriber) = capture();
    let mut summary = call("astra");
    summary.via = Via::Summary;
    let mut guard = Metering::unadmitted(summary, estimate(1_000_000));
    guard.observe_text(7);
    guard.finish(
        Some(ModelUsage {
            input_tokens: Some(1_000_000),
            output_tokens: Some(20),
            ..ModelUsage::default()
        }),
        7,
        Outcome::Succeeded,
        None,
    );
    assert_eq!(records.len(), 1);
    assert_eq!(records.field(0, "meter.via"), "summary");
    assert_eq!(records.field(0, "usage.input_tokens"), "i64:1000000");
    assert_eq!(used(&metering), 0);
    assert!(metering.admit(call("astra"), estimate(10)).is_ok());
}

#[test]
fn an_unadmitted_panic_or_cancel_still_records_exactly_once() {
    let (records, _subscriber) = capture();
    let panic = std::panic::catch_unwind(|| {
        let _guard = Metering::unadmitted(
            Call {
                via: Via::Summary,
                ..call("astra")
            },
            estimate(10),
        );
        panic!("synthetic summary panic");
    });
    assert!(panic.is_err());
    assert_eq!(records.len(), 1);
    assert_eq!(records.field(0, "outcome"), "failed");
    assert_eq!(records.field(0, "error.kind"), "panicked");
    let mut guard = Metering::unadmitted(
        Call {
            via: Via::Summary,
            ..call("astra")
        },
        estimate(10),
    );
    guard.observe_text(7);
    drop(guard);
    assert_eq!(records.len(), 2);
    assert_eq!(records.field(1, "outcome"), "cancelled");
    assert_eq!(records.field(1, "meter.via"), "summary");
}
