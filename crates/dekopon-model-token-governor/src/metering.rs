use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use dekopon_concurrency::{Mutex, MutexGuard};
use dekopon_core::{AgentId, VmSession};

use crate::{
    ModelUsage,
    budget::{Budget, BudgetOwner, Reservation},
    ledger::{AdmittedCall, Ledger, NotAdmitted, RowId},
    meter::{MeterSpec, Opening, Tokens, UnixMillis},
};

pub type Clock = Arc<dyn Fn() -> UnixMillis + Send + Sync>;

pub const IMAGE_TOKENS: u64 = 1_000;
pub const DEFAULT_OUTPUT_RESERVE: Tokens = Tokens(1_024);
pub const REASONING_OUTPUT_RESERVE: Tokens = Tokens(4_096);

pub struct Metering {
    budgets: HashMap<AgentId, Mutex<Budget>>,
    models: HashMap<String, Mutex<Budget>>,
    ledger: Option<Ledger>,
    now: Clock,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Via {
    Agent,
    Proxy { session: Option<VmSession> },
    Summary,
}

impl Via {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Proxy { .. } => "proxy",
            Self::Summary => "summary",
        }
    }

    const fn session(&self) -> Option<&VmSession> {
        match self {
            Self::Proxy { session } => session.as_ref(),
            Self::Agent | Self::Summary => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Call {
    pub agent: AgentId,
    pub model: String,
    pub backend: &'static str,
    pub via: Via,
    pub effort: Option<dekopon_core::Effort>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Estimate {
    pub input: Tokens,
    pub output_reserve: Tokens,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Sizes {
    pub bytes: usize,
    pub images: usize,
}

impl Sizes {
    const fn tokens(self) -> u64 {
        Tokens::from_bytes(self.bytes)
            .0
            .saturating_add((self.images as u64).saturating_mul(IMAGE_TOKENS))
    }
}

impl Estimate {
    #[must_use]
    pub fn from_sizes(whole: Sizes, fresh: Option<(&InputHint, Sizes)>, reserve: Tokens) -> Self {
        let hinted = fresh.map_or(0, |(hint, fresh)| {
            hint.last().saturating_add(fresh.tokens())
        });
        Self {
            input: Tokens(whole.tokens().max(hinted)),
            output_reserve: reserve,
        }
    }

    #[must_use]
    pub const fn output_reserve(max_output_tokens: Option<u64>, reasoning: bool) -> Tokens {
        match max_output_tokens {
            Some(tokens) => Tokens(tokens),
            None if reasoning => REASONING_OUTPUT_RESERVE,
            None => DEFAULT_OUTPUT_RESERVE,
        }
    }

    const fn total(self) -> Tokens {
        self.input.saturating_add(self.output_reserve)
    }
}

#[derive(Debug, Default)]
pub struct InputHint(AtomicU64);

impl InputHint {
    pub fn observe(&self, usage: &ModelUsage) {
        if let Some(input) = usage.input_tokens {
            self.0.store(input, Ordering::Relaxed);
        }
    }

    fn last(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    Succeeded,
    Failed,
    Cancelled,
    NotSent,
}

impl Outcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed | Self::NotSent => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Default)]
struct Observed {
    usage: Option<ModelUsage>,
    text_bytes: usize,
}

#[must_use]
pub struct Unadmitted {
    call: Call,
    estimate: Estimate,
    observed: Observed,
    outcome: Outcome,
    error_kind: Option<&'static str>,
}

impl Unadmitted {
    pub fn observe_text(&mut self, bytes: usize) {
        self.observed.text_bytes = self.observed.text_bytes.saturating_add(bytes);
    }

    pub fn finish(
        mut self,
        usage: Option<ModelUsage>,
        text_bytes: usize,
        outcome: Outcome,
        error_kind: Option<&'static str>,
    ) {
        self.observed.usage = usage;
        self.observed.text_bytes = self.observed.text_bytes.max(text_bytes);
        self.outcome = outcome;
        self.error_kind = error_kind;
    }
}

impl Drop for Unadmitted {
    fn drop(&mut self) {
        let (outcome, kind) = if std::thread::panicking() {
            (Outcome::Failed, Some("panicked"))
        } else {
            (self.outcome, self.error_kind)
        };
        record(
            &self.call,
            self.estimate,
            &Charge::of(outcome, self.estimate, &self.observed),
            kind,
            None,
        );
    }
}

#[must_use]
pub struct Admission {
    call: Call,
    estimate: Estimate,
    held: Option<Held>,
    observed: Mutex<Observed>,
    metering: Arc<Metering>,
    settled: bool,
}

#[derive(PartialEq)]
enum AdmissionMode {
    Check,
    PastLimit,
}

struct Held {
    reservations: [Option<Reservation>; 2],
    row: Option<RowId>,
}

pub struct Settlement<'a> {
    metering: &'a Metering,
    call: &'a Call,
    reservations: [Option<Reservation>; 2],
    actual: Tokens,
    row: RowId,
}

impl Settlement<'_> {
    #[must_use]
    pub fn finish(self) -> (RowId, UnixMillis, Tokens) {
        let at = self
            .metering
            .finish_reservations(self.call, self.reservations, self.actual);
        (self.row, at, self.actual)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReloadFailed;

pub struct LimitChange<'a> {
    metering: &'a Metering,
    agents: BTreeMap<&'a AgentId, &'a [MeterSpec]>,
    models: &'a BTreeMap<String, Vec<MeterSpec>>,
}

impl LimitChange<'_> {
    #[must_use]
    pub fn apply(self) -> Openings {
        let Self {
            metering,
            agents,
            models,
        } = self;
        // Reversing the lock order in applicable would deadlock admissions during reload.
        let mut updates = agents
            .into_iter()
            .filter_map(|(agent, specs)| Some((metering.budgets.get(agent)?.lock(), specs)))
            .chain(models.iter().filter_map(|(model, specs)| {
                Some((metering.models.get(model)?.lock(), specs.as_slice()))
            }))
            .collect::<Vec<_>>();
        let now = metering.now();
        let mut openings = Openings::new();
        for (budget, specs) in &mut updates {
            let next = budget.reload_limits(now, specs);
            if !next.is_empty()
                && let BudgetOwner::Agent(agent) = &budget.owner
            {
                openings.insert(agent.clone(), next);
            }
        }
        openings
    }
}

impl Metering {
    #[must_use]
    pub fn new(budgets: Vec<Budget>, now: Clock) -> Self {
        let mut agents = HashMap::new();
        let mut models = HashMap::new();
        for budget in budgets {
            match &budget.owner {
                BudgetOwner::Agent(agent) => {
                    agents.insert(agent.clone(), Mutex::new("tokens.budgets", budget));
                }
                BudgetOwner::Model(name) => {
                    models.insert(name.clone(), Mutex::new("tokens.models", budget));
                }
            }
        }
        Self {
            budgets: agents,
            models,
            ledger: None,
            now,
        }
    }

    #[must_use]
    pub fn with_ledger(mut self, ledger: Ledger) -> Self {
        self.ledger = Some(ledger);
        self
    }

    #[must_use]
    pub fn system_clock() -> Clock {
        Arc::new(UnixMillis::now)
    }

    #[must_use]
    pub fn now(&self) -> UnixMillis {
        (self.now)()
    }

    #[must_use]
    pub fn covers(&self, agent: &AgentId, model: &str) -> bool {
        self.budgets
            .get(agent)
            .is_none_or(|budget| budget.lock().covers(model))
    }

    #[track_caller]
    fn applicable(&self, call: &Call) -> [Option<MutexGuard<'_, Budget>>; 2] {
        let agent = self
            .budgets
            .get(&call.agent)
            .map(Mutex::lock)
            .filter(|budget| budget.covers(&call.model));
        let model = self.models.get(&call.model).map(Mutex::lock);
        [agent, model]
    }

    #[must_use]
    pub fn limit(&self, call: &Call) -> Option<Tokens> {
        self.applicable(call)
            .iter()
            .flatten()
            .filter_map(|budget| budget.limit())
            .min()
    }

    pub fn unadmitted(call: Call, estimate: Estimate) -> Unadmitted {
        Unadmitted {
            call,
            estimate,
            observed: Observed::default(),
            outcome: Outcome::Cancelled,
            error_kind: Some("cancelled"),
        }
    }

    pub fn admit(
        self: &Arc<Self>,
        call: Call,
        estimate: Estimate,
    ) -> Result<Admission, NotAdmitted> {
        let held = self.hold(&call, estimate, AdmissionMode::Check)?;
        Ok(self.admission(call, estimate, held))
    }

    pub fn admit_past_limit(
        self: &Arc<Self>,
        call: Call,
        estimate: Estimate,
    ) -> Result<Admission, NotAdmitted> {
        let held = self.hold(&call, estimate, AdmissionMode::PastLimit)?;
        Ok(self.admission(call, estimate, held))
    }

    fn admission(
        self: &Arc<Self>,
        call: Call,
        estimate: Estimate,
        held: Option<Held>,
    ) -> Admission {
        Admission {
            call,
            estimate,
            held,
            observed: Mutex::new("tokens.observed", Observed::default()),
            metering: Arc::clone(self),
            settled: false,
        }
    }

    fn hold(
        &self,
        call: &Call,
        asked: Estimate,
        mode: AdmissionMode,
    ) -> Result<Option<Held>, NotAdmitted> {
        let (at, reservations) = {
            let mut budgets = self.applicable(call);
            if budgets.iter().all(Option::is_none) {
                return Ok(None);
            }
            let now = self.now();
            if mode == AdmissionMode::Check
                && let Some(refusal) = budgets
                    .iter()
                    .flatten()
                    .filter_map(|budget| budget.explain(now, asked.total()))
                    .max_by_key(|refusal| (refusal.retry, std::cmp::Reverse(refusal.remaining)))
            {
                drop(budgets);
                record(call, asked, &Charge::refused(), None, Some(&refusal.owner));
                return Err(NotAdmitted::OverBudget(refusal));
            }
            (
                now,
                budgets.each_mut().map(|budget| {
                    budget
                        .as_mut()
                        .map(|budget| budget.reserve_past_limit(asked.total()))
                }),
            )
        };
        let Some(ledger) = &self.ledger else {
            return Ok(Some(Held {
                reservations,
                row: None,
            }));
        };
        let saved = (ledger.admitted)(AdmittedCall {
            agent: &call.agent,
            model: &call.model,
            at,
            estimate: asked.total(),
            metering: self,
        });
        match saved {
            Ok(row) => Ok(Some(Held {
                reservations,
                row: Some(row),
            })),
            Err(unsaved) => {
                self.finish_reservations(call, reservations, Tokens(0));
                Err(NotAdmitted::Unsaved(unsaved))
            }
        }
    }

    pub fn reload_limits(
        &self,
        agents: BTreeMap<&AgentId, &[MeterSpec]>,
        models: &BTreeMap<String, Vec<MeterSpec>>,
    ) -> Result<(), ReloadFailed> {
        let change = LimitChange {
            metering: self,
            agents,
            models,
        };
        if let Some(ledger) = &self.ledger {
            return (ledger.reload)(change);
        }
        drop(change.apply());
        Ok(())
    }

    // We can advance before commit because the store serializes writes and stops on failure.
    pub fn advance_windows(&self, now: UnixMillis) -> Vec<Range<UnixMillis>> {
        let mut ranges = Vec::new();
        for budget in self.budgets.values().chain(self.models.values()) {
            let mut budget = budget.lock();
            let since = now.saturating_sub(budget.horizon(now));
            if since > budget.retained_since {
                ranges.push(budget.retained_since..since);
                budget.retained_since = since;
            }
        }
        ranges.sort_unstable_by_key(|range| range.start);
        ranges.dedup_by(|next, prev| {
            if next.start > prev.end {
                return false;
            }
            prev.end = prev.end.max(next.end);
            true
        });
        ranges
    }

    #[must_use]
    pub fn retains(&self, row: &HistoryRow) -> bool {
        self.models
            .get(&row.model)
            .is_some_and(|budget| row.at >= budget.lock().retained_since)
            || self.budgets.get(&row.agent).is_some_and(|budget| {
                let budget = budget.lock();
                row.at >= budget.retained_since && budget.covers(&row.model)
            })
    }

    #[must_use]
    pub fn openings_after(
        &self,
        now: UnixMillis,
        openings: &Openings,
        rows: &[(RowId, HistoryRow)],
    ) -> Openings {
        self.budgets
            .iter()
            .filter_map(|(agent, budget)| {
                let budget = budget.lock();
                let expired = covered(agent, &budget, rows.iter().map(|(_, row)| row))
                    .filter(|(at, _)| *at < budget.retained_since)
                    .collect::<Vec<_>>();
                let next = budget.openings_after(now, of(openings, agent), &expired);
                (!next.is_empty()).then(|| (agent.clone(), next))
            })
            .collect()
    }

    pub fn restore(&self, openings: &Openings, rows: &[HistoryRow]) {
        let now = self.now();
        for (model, budget) in &self.models {
            let history = rows
                .iter()
                .filter(|row| row.model == *model)
                .map(|row| (row.at, row.tokens))
                .collect::<Vec<_>>();
            let used = restore_budget(budget.lock(), now, &[], &history);
            tracing::info!(
                name: "meter.restore",
                target: "meter",
                {
                model.name = model.as_str(),
                rows = history.len(),
                used_tokens = int(used),
                },
                "meter.restore"
            );
        }
        for (agent, budget) in &self.budgets {
            let budget = budget.lock();
            let history = covered(agent, &budget, rows.iter()).collect::<Vec<_>>();
            let used = restore_budget(budget, now, of(openings, agent), &history);
            tracing::info!(
                name: "meter.restore",
                target: "meter",
                agent = agent.as_str(),
                rows = history.len(),
                used_tokens = int(used),
                "meter.restore"
            );
        }
    }

    #[must_use]
    pub fn statuses(&self, agent: &AgentId) -> Option<Vec<(crate::MeterKind, crate::MeterStatus)>> {
        let now = self.now();
        self.budgets
            .get(agent)
            .map(|budget| budget.lock().statuses(now))
    }

    fn finish_reservations(
        &self,
        call: &Call,
        reservations: [Option<Reservation>; 2],
        actual: Tokens,
    ) -> UnixMillis {
        let mut budgets = self.applicable(call);
        let at = budgets
            .iter()
            .flatten()
            .fold(self.now(), |at, budget| at.max(budget.last_seen()));
        for (budget, reservation) in budgets.iter_mut().zip(reservations) {
            if let (Some(budget), Some(reservation)) = (budget, reservation) {
                budget.settle(reservation, at, actual);
            }
        }
        at
    }

    fn settle(&self, call: &Call, held: Held, actual: Tokens) {
        if let (Some(ledger), Some(row)) = (&self.ledger, held.row) {
            (ledger.settled)(Settlement {
                metering: self,
                call,
                reservations: held.reservations,
                actual,
                row,
            });
        } else {
            self.finish_reservations(call, held.reservations, actual);
        }
    }
}

pub type Openings = BTreeMap<AgentId, Vec<Opening>>;

fn restore_budget(
    mut budget: MutexGuard<'_, Budget>,
    now: UnixMillis,
    openings: &[Opening],
    history: &[(UnixMillis, Tokens)],
) -> u64 {
    budget.restore(now, openings, history);
    budget
        .statuses(now)
        .into_iter()
        .min_by_key(|(_, status)| status.remaining)
        .map_or(0, |(_, status)| status.used.0)
}

fn of<'a>(openings: &'a Openings, agent: &AgentId) -> &'a [Opening] {
    openings.get(agent).map_or(&[], Vec::as_slice)
}

fn covered<'a>(
    agent: &'a AgentId,
    budget: &'a Budget,
    rows: impl Iterator<Item = &'a HistoryRow> + 'a,
) -> impl Iterator<Item = (UnixMillis, Tokens)> + 'a {
    rows.filter(move |row| &row.agent == agent && budget.covers(&row.model))
        .map(|row| (row.at, row.tokens))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryRow {
    pub agent: AgentId,
    pub model: String,
    pub at: UnixMillis,
    pub tokens: Tokens,
}

impl Admission {
    #[must_use]
    pub const fn estimate(&self) -> Estimate {
        self.estimate
    }

    pub fn observe_usage(&self, usage: ModelUsage) {
        let mut observed = self.observed.lock();
        observed.usage = Some(observed.usage.unwrap_or_default().merged(usage));
    }

    pub fn observe_text(&self, bytes: usize) {
        let mut observed = self.observed.lock();
        observed.text_bytes = observed.text_bytes.saturating_add(bytes);
    }

    pub fn settle(mut self, outcome: Outcome) {
        self.finish(outcome, None);
    }

    pub fn settle_with_kind(mut self, outcome: Outcome, error_kind: &'static str) {
        self.finish(outcome, Some(error_kind));
    }

    fn finish(&mut self, outcome: Outcome, error_kind: Option<&'static str>) {
        if self.settled {
            return;
        }
        self.settled = true;
        let charge = {
            let observed = self.observed.lock();
            Charge::of(outcome, self.estimate, &observed)
        };
        if let Some(held) = self.held.take() {
            self.metering.settle(
                &self.call,
                held,
                Tokens(charge.input.saturating_add(charge.output)),
            );
        }
        record(&self.call, self.estimate, &charge, error_kind, None);
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.finish(Outcome::Cancelled, None);
    }
}

struct Charge {
    input: u64,
    output: u64,
    usage: ModelUsage,
    source: &'static str,
    outcome: &'static str,
}

impl Charge {
    const fn refused() -> Self {
        Self {
            input: 0,
            output: 0,
            usage: ModelUsage {
                input_tokens: None,
                cached_input_tokens: None,
                cache_write_tokens: None,
                output_tokens: None,
                reasoning_output_tokens: None,
                total_tokens: None,
                cost: None,
            },
            source: "estimated",
            outcome: "refused",
        }
    }

    fn of(outcome: Outcome, estimate: Estimate, observed: &Observed) -> Self {
        let usage = observed.usage.unwrap_or_default();
        if outcome == Outcome::NotSent {
            return Self {
                outcome: outcome.as_str(),
                usage,
                ..Self::refused()
            };
        }
        let source = match (usage.input_tokens, usage.output_tokens) {
            (Some(_), Some(_)) => "reported",
            (None, None) => "estimated",
            (Some(_), None) | (None, Some(_)) => "partial",
        };
        Self {
            input: usage.input_tokens.unwrap_or(estimate.input.0),
            output: usage
                .output_tokens
                .unwrap_or_else(|| Tokens::from_bytes(observed.text_bytes).0),
            usage,
            source,
            outcome: outcome.as_str(),
        }
    }
}

fn int(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn record(
    call: &Call,
    estimate: Estimate,
    charge: &Charge,
    error_kind: Option<&str>,
    refused_by: Option<&BudgetOwner>,
) {
    tracing::info!(
        name: "model.call.charged",
        target: "meter",
        {
        meter.schema = 1_i64,
        agent = call.agent.as_str(),
        model.name = call.model.as_str(),
        model.backend = call.backend,
        model.effort = call.effort.map(dekopon_core::Effort::label),
        meter.via = call.via.as_str(),
        meter.refused_by = refused_by.map(|owner| match owner {
            BudgetOwner::Agent(_) => "agent",
            BudgetOwner::Model(_) => "model",
        }),
        vm.session = call.via.session().map(VmSession::as_str),
        usage.input_tokens = int(charge.input),
        usage.output_tokens = int(charge.output),
        usage.cached_input_tokens = charge.usage.cached_input_tokens.map(int),
        usage.cache_write_tokens = charge.usage.cache_write_tokens.map(int),
        usage.reasoning_output_tokens = charge.usage.reasoning_output_tokens.map(int),
        usage.source = charge.source,
        meter.estimate.input_tokens = int(estimate.input.0),
        outcome = charge.outcome,
        error.kind = error_kind,
        },
        "model.call.charged"
    );
}

#[test]
fn admission_and_reload_exclude_each_other_on_both_budgets() {
    use crate::tests::{call, estimate, rolling};
    use std::sync::{Weak, atomic::AtomicUsize};

    let calls = [
        call("astra"),
        Call {
            agent: "other".parse().unwrap(),
            via: Via::Proxy { session: None },
            ..call("astra")
        },
    ];
    let locked_agents = Arc::new(AtomicUsize::new(0));
    let metering = Arc::new_cyclic(|weak: &Weak<Metering>| {
        let weak = Weak::clone(weak);
        let locked_agents = Arc::clone(&locked_agents);
        let mut budgets = calls
            .iter()
            .map(|call| Budget::new(call.agent.clone(), None, &[rolling(100)], UnixMillis(0)))
            .collect::<Vec<_>>();
        budgets.push(Budget::for_model(
            "astra".into(),
            &[rolling(200)],
            UnixMillis(0),
        ));
        Metering::new(
            budgets,
            Arc::new(move || {
                let metering = weak.upgrade().unwrap();
                assert!(metering.models["astra"].try_lock().is_none());
                let locked = metering
                    .budgets
                    .values()
                    .filter(|budget| budget.try_lock().is_none())
                    .count();
                locked_agents.store(locked, Ordering::Relaxed);
                UnixMillis(0)
            }),
        )
        .with_ledger(Ledger {
            admitted: Box::new(|_| panic!("refused call reached the ledger")),
            settled: Box::new(|_| panic!("refused call settled")),
            reload: Box::new(|change| {
                assert!(change.apply().is_empty());
                Ok(())
            }),
        })
    });
    let refused = |personal| {
        for call in &calls {
            let owner = if personal == 100 {
                BudgetOwner::Agent(call.agent.clone())
            } else {
                BudgetOwner::Model(call.model.clone())
            };
            match metering.admit(call.clone(), estimate(140)) {
                Err(NotAdmitted::OverBudget(refusal)) => {
                    assert_eq!(refusal.owner, owner);
                    assert_eq!(refusal.requested, Tokens(150));
                }
                Err(NotAdmitted::Unsaved(error)) => panic!("{error}"),
                Ok(_) => panic!("unexpected admission"),
            }
            assert_eq!(locked_agents.swap(0, Ordering::Relaxed), 1);
        }
    };
    refused(100);
    for (personal, shared) in [(200, 100), (100, 200)] {
        let meters = [rolling(personal)];
        metering
            .reload_limits(
                calls
                    .iter()
                    .map(|call| (&call.agent, meters.as_slice()))
                    .collect(),
                &BTreeMap::from([("astra".into(), vec![rolling(shared)])]),
            )
            .unwrap();
        assert_eq!(locked_agents.swap(0, Ordering::Relaxed), calls.len());
        refused(personal);
    }
}
