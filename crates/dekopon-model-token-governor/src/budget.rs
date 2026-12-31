use std::{collections::BTreeSet, fmt, time::Duration};

use dekopon_core::AgentId;

use crate::meter::{
    Meter, MeterKind, MeterSpec, Opening, OpeningAt, Tokens, UnixMillis, Verdict, grouped,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BudgetOwner {
    Agent(AgentId),
    Model(String),
}

#[derive(Clone, Debug)]
pub struct Budget {
    pub(crate) owner: BudgetOwner,
    models: Option<BTreeSet<String>>,
    meters: Vec<Meter>,
    reserved: Tokens,
    pub(crate) retained_since: UnixMillis,
}

#[must_use]
#[derive(Debug)]
pub struct Reservation {
    tokens: Tokens,
}

impl Budget {
    #[must_use]
    pub fn new(
        agent: AgentId,
        models: Option<BTreeSet<String>>,
        specs: &[MeterSpec],
        now: UnixMillis,
    ) -> Self {
        Self::build(BudgetOwner::Agent(agent), models, specs, now)
    }

    #[must_use]
    pub fn for_model(name: String, specs: &[MeterSpec], now: UnixMillis) -> Self {
        Self::build(BudgetOwner::Model(name), None, specs, now)
    }

    fn build(
        owner: BudgetOwner,
        models: Option<BTreeSet<String>>,
        specs: &[MeterSpec],
        now: UnixMillis,
    ) -> Self {
        Self {
            owner,
            models,
            meters: specs.iter().map(|spec| Meter::new(*spec, now)).collect(),
            reserved: Tokens(0),
            retained_since: UnixMillis(i64::MIN),
        }
    }

    pub(crate) fn last_seen(&self) -> UnixMillis {
        self.meters
            .iter()
            .map(Meter::last_seen)
            .max()
            .unwrap_or(UnixMillis(i64::MIN))
    }

    pub(crate) fn limit(&self) -> Option<Tokens> {
        self.meters.iter().map(|meter| meter.spec().limit()).min()
    }

    #[must_use]
    pub fn covers(&self, model: &str) -> bool {
        self.models
            .as_ref()
            .is_none_or(|models| models.contains(model))
    }

    pub fn reserve(&mut self, now: UnixMillis, estimate: Tokens) -> Result<Reservation, Refusal> {
        if let Some(refusal) = self.explain(now, estimate) {
            return Err(refusal);
        }
        Ok(self.reserve_past_limit(estimate))
    }

    pub fn reserve_past_limit(&mut self, estimate: Tokens) -> Reservation {
        self.reserved = self.reserved.saturating_add(estimate);
        Reservation { tokens: estimate }
    }

    pub fn settle(
        &mut self,
        reservation: Reservation,
        at: UnixMillis,
        actual: Tokens,
    ) -> UnixMillis {
        self.reserved = Tokens(self.reserved.0.saturating_sub(reservation.tokens.0));
        self.charge(at, actual)
    }

    pub(crate) fn charge(&mut self, at: UnixMillis, actual: Tokens) -> UnixMillis {
        self.meters.iter_mut().fold(at, |charged, meter| {
            meter.charge(at, actual);
            charged.max(meter.last_seen())
        })
    }

    pub(crate) fn reload_limits(&mut self, now: UnixMillis, specs: &[MeterSpec]) -> Vec<Opening> {
        if self.meters.iter().map(Meter::spec).eq(specs) {
            return Vec::new();
        }
        for (meter, spec) in self.meters.iter_mut().zip(specs) {
            meter.reload_limits(now, *spec);
        }
        if self
            .meters
            .iter()
            .any(|meter| meter.spec().kind() == MeterKind::Credit)
        {
            self.meters
                .iter()
                .filter_map(|meter| meter.opening(OpeningAt::Reload))
                .collect()
        } else {
            Vec::new()
        }
    }

    #[must_use]
    pub fn explain(&self, now: UnixMillis, want: Tokens) -> Option<Refusal> {
        let mut worst: Option<(&Meter, Retry)> = None;
        for meter in &self.meters {
            let retry = match meter.verdict(now, self.reserved, want) {
                Verdict::Allow => continue,
                Verdict::Never => Retry::Never,
                Verdict::Wait(wait) => Retry::After(wait),
            };
            if worst.is_none_or(|(_, current)| retry > current) {
                worst = Some((meter, retry));
            }
        }
        worst.map(|(meter, retry)| {
            let status = meter.status(now);
            Refusal {
                owner: self.owner.clone(),
                meter: meter.spec().kind(),
                limit: status.limit,
                remaining: status
                    .remaining
                    .saturating_sub(i64::try_from(self.reserved.0).unwrap_or(i64::MAX)),
                requested: want,
                retry,
            }
        })
    }

    #[must_use]
    pub fn statuses(&self, now: UnixMillis) -> Vec<(MeterKind, crate::MeterStatus)> {
        self.meters
            .iter()
            .map(|meter| (meter.spec().kind(), meter.status(now)))
            .collect()
    }

    #[must_use]
    pub fn horizon(&self, now: UnixMillis) -> Duration {
        self.meters
            .iter()
            .map(|meter| meter.horizon(now))
            .max()
            .unwrap_or_default()
    }

    pub fn restore(
        &mut self,
        now: UnixMillis,
        openings: &[Opening],
        history: &[(UnixMillis, Tokens)],
    ) {
        self.meters = self.replayed(now, openings, history);
    }

    #[must_use]
    pub fn openings_after(
        &self,
        now: UnixMillis,
        openings: &[Opening],
        history: &[(UnixMillis, Tokens)],
    ) -> Vec<Opening> {
        // A model can retain rows already in agent credit, including ties in the last millisecond.
        let after = history.iter().map(|(at, _)| at.0.saturating_add(1)).max();
        self.replayed(now, openings, history)
            .iter()
            .filter_map(|meter| meter.opening(OpeningAt::AfterPruning(after)))
            .collect()
    }

    fn replayed(
        &self,
        now: UnixMillis,
        openings: &[Opening],
        history: &[(UnixMillis, Tokens)],
    ) -> Vec<Meter> {
        let mut openings = openings.to_vec();
        let mut history = history.to_vec();
        history.sort_by_key(|(at, _)| *at);
        self.meters
            .iter()
            .map(|meter| {
                let spec = *meter.spec();
                let resumed = openings.iter().enumerate().find_map(|(index, opening)| {
                    Meter::resumed(spec, *opening).map(|meter| (index, meter))
                });
                let mut meter = match resumed {
                    Some((index, meter)) => {
                        openings.remove(index);
                        meter
                    }
                    None => Meter::unrecorded(spec, now),
                };
                let opened = meter.last_seen();
                for (at, spent) in history.iter().filter(|(at, _)| *at >= opened) {
                    meter.charge(*at, *spent);
                }
                meter
            })
            .collect()
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Retry {
    After(Duration),
    Never,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Refusal {
    pub owner: BudgetOwner,
    pub meter: MeterKind,
    pub limit: Tokens,
    pub remaining: i64,
    pub requested: Tokens,
    pub retry: Retry,
}

impl Refusal {
    #[must_use]
    pub const fn retry_after(&self) -> Option<Duration> {
        match self.retry {
            Retry::After(wait) => Some(wait),
            Retry::Never => None,
        }
    }
}

impl Refusal {
    #[must_use]
    pub const fn for_guest(&self) -> GuestRefusal<'_> {
        GuestRefusal(self)
    }

    #[must_use]
    pub const fn for_waiting_work(&self) -> WaitingRefusal<'_> {
        WaitingRefusal(self)
    }

    fn render(&self, formatter: &mut fmt::Formatter<'_>, voice: Voice) -> fmt::Result {
        let window = WindowName(self.meter);
        let named = match (&self.owner, voice) {
            (BudgetOwner::Agent(_), Voice::First | Voice::Waiting) => None,
            (BudgetOwner::Agent(agent), Voice::Third) => Some(format!("agent {agent}")),
            (BudgetOwner::Model(name), _) => Some(format!("model {name}")),
        };
        let (subject, has, its, whole) = match named {
            None => ("I'm".to_owned(), "I've".to_owned(), "my", "my".to_owned()),
            Some(name) => (
                format!("The {name} is"),
                format!("The {name} has"),
                "its",
                format!("the {name}'s"),
            ),
        };
        let (item, again) = match voice {
            Voice::First => ("message", "Try again"),
            Voice::Waiting => ("work", "It has room again"),
            Voice::Third => ("request", "Try again"),
        };
        match self.retry {
            Retry::Never => write!(
                formatter,
                "This {item} needs about {} tokens, more than {whole} whole {}-token budget ({window}). Too big to run; try a smaller ask.",
                self.requested, self.limit
            ),
            Retry::After(wait) if self.remaining < 0 => write!(
                formatter,
                "{has} used up {its} token budget ({window}), and then some: {} tokens over. It resets in {}.",
                grouped(-i128::from(self.remaining)),
                Rounded(wait)
            ),
            Retry::After(wait) => write!(
                formatter,
                "{subject} at {}% of {its} token budget ({window}): {} tokens left and this {item} needs about {}. {again} in {}.",
                self.percent(),
                grouped(i128::from(self.remaining)),
                self.requested,
                Rounded(wait)
            ),
        }
    }

    fn percent(&self) -> i128 {
        let used = i128::from(self.limit.0) - i128::from(self.remaining);
        (used * 100)
            .checked_div(i128::from(self.limit.0))
            .unwrap_or(100)
            .clamp(0, 100)
    }
}

#[derive(Clone, Copy)]
enum Voice {
    First,
    Waiting,
    Third,
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.render(formatter, Voice::First)
    }
}

pub struct GuestRefusal<'a>(&'a Refusal);

impl fmt::Display for GuestRefusal<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.render(formatter, Voice::Third)
    }
}

pub struct WaitingRefusal<'a>(&'a Refusal);

impl fmt::Display for WaitingRefusal<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.render(formatter, Voice::Waiting)
    }
}

#[derive(Clone, Copy)]
struct WindowName(MeterKind);

impl fmt::Display for WindowName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            MeterKind::Fixed { period } => match period.as_secs() {
                3_600 => formatter.write_str("hourly window"),
                86_400 => formatter.write_str("daily window"),
                604_800 => formatter.write_str("weekly window"),
                _ => write!(formatter, "{} window", Span(period)),
            },
            MeterKind::Rolling { period } => write!(formatter, "{} rolling window", Span(period)),
            MeterKind::Session { length } => write!(formatter, "{} session window", Span(length)),
            MeterKind::Credit => formatter.write_str("credit bucket"),
        }
    }
}

const UNITS: [(u64, &str); 4] = [
    (86_400, "day"),
    (3_600, "hour"),
    (60, "minute"),
    (1, "second"),
];

struct Span(Duration);

impl fmt::Display for Span {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seconds = self.0.as_secs().max(1);
        let (size, unit) = UNITS
            .into_iter()
            .find(|(size, _)| seconds.is_multiple_of(*size))
            .unwrap_or((1, "second"));
        write!(formatter, "{}-{unit}", seconds / size)
    }
}

struct Rounded(Duration);

impl fmt::Display for Rounded {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seconds = self.0.as_secs() + u64::from(self.0.subsec_nanos() > 0);
        let seconds = seconds.max(1);
        let mut chosen = (seconds, "second");
        for (index, (size, unit)) in UNITS.into_iter().enumerate() {
            if seconds >= size {
                let count = seconds.div_ceil(size);
                chosen = match index.checked_sub(1).map(|coarser| UNITS[coarser]) {
                    Some((coarser, coarser_unit)) if count * size == coarser => (1, coarser_unit),
                    Some(_) | None => (count, unit),
                };
                break;
            }
        }
        let (count, unit) = chosen;
        let plural = if count == 1 { "" } else { "s" };
        write!(formatter, "{count} {unit}{plural}")
    }
}
