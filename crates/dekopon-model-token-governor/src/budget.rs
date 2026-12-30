use std::{collections::BTreeSet, fmt, time::Duration};

use dekopon_core::AgentId;

use crate::meter::{Meter, MeterKind, MeterSpec, Opening, Tokens, UnixMillis, Verdict, grouped};

#[derive(Clone, Debug)]
pub struct Budget {
    agent: AgentId,
    models: Option<BTreeSet<String>>,
    meters: Vec<Meter>,
}

#[must_use]
#[derive(Debug)]
pub(crate) struct Reservation {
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
        Self::from_meters(agent, models, specs.iter().map(|spec| (*spec, None)), now)
    }

    #[must_use]
    pub fn from_meters(
        agent: AgentId,
        models: Option<BTreeSet<String>>,
        specs: impl IntoIterator<Item = (MeterSpec, Option<BTreeSet<String>>)>,
        now: UnixMillis,
    ) -> Self {
        let meters = specs
            .into_iter()
            .map(|(spec, models)| {
                let mut meter = Meter::new(spec, now);
                meter.models = models;
                meter
            })
            .collect();
        Self {
            agent,
            models,
            meters,
        }
    }

    #[must_use]
    pub const fn agent(&self) -> &AgentId {
        &self.agent
    }

    #[must_use]
    pub fn covers(&self, model: &str) -> bool {
        self.models
            .as_ref()
            .is_none_or(|models| models.contains(model))
            && self.meters.iter().any(|meter| meter.covers(model))
    }

    pub(crate) fn reserve(
        &mut self,
        model: &str,
        now: UnixMillis,
        estimate: Tokens,
    ) -> Result<Reservation, Refusal> {
        if let Some(refusal) = self.explain(model, now, estimate) {
            return Err(refusal);
        }
        Ok(self.reserve_past_limit(model, estimate))
    }

    pub(crate) fn reserve_past_limit(&mut self, model: &str, estimate: Tokens) -> Reservation {
        for meter in self.meters.iter_mut().filter(|meter| meter.covers(model)) {
            meter.reserved = meter.reserved.saturating_add(estimate);
        }
        Reservation { tokens: estimate }
    }

    pub(crate) fn settle(
        &mut self,
        model: &str,
        reservation: Reservation,
        at: UnixMillis,
        actual: Tokens,
    ) -> UnixMillis {
        // Charge every matching meter at the one time the ledger can replay after a clock rollback.
        let at = self
            .meters
            .iter()
            .filter(|meter| meter.covers(model))
            .fold(at, |at, meter| at.max(meter.last_seen()));
        for meter in self.meters.iter_mut().filter(|meter| meter.covers(model)) {
            meter.reserved = Tokens(meter.reserved.0.saturating_sub(reservation.tokens.0));
            meter.charge(at, actual);
        }
        at
    }

    pub(crate) fn limit(&self, model: &str) -> Option<Tokens> {
        self.meters
            .iter()
            .filter(|meter| meter.covers(model))
            .map(|meter| meter.spec().limit())
            .min()
    }

    pub(crate) fn reload_limits(&mut self, now: UnixMillis, specs: &[MeterSpec]) {
        if self.meters.iter().map(Meter::spec).eq(specs) {
            return;
        }
        for (meter, spec) in self.meters.iter_mut().zip(specs) {
            meter.reload_limits(now, *spec);
        }
    }

    #[must_use]
    pub(crate) fn explain(&self, model: &str, now: UnixMillis, want: Tokens) -> Option<Refusal> {
        let mut worst: Option<(&Meter, Retry)> = None;
        for meter in self.meters.iter().filter(|meter| meter.covers(model)) {
            let retry = match meter.verdict(now, meter.reserved, want) {
                Verdict::Allow => continue,
                Verdict::Never => Retry::Never,
                Verdict::Wait(wait) => Retry::After(wait),
            };
            let worse = match (&worst, retry) {
                (None, _) => true,
                (Some((_, Retry::Never)), _) => false,
                (Some((_, Retry::After(_))), Retry::Never) => true,
                (Some((_, Retry::After(current))), Retry::After(wait)) => wait > *current,
            };
            if worse {
                worst = Some((meter, retry));
            }
        }
        worst.map(|(meter, retry)| {
            let status = meter.status(now);
            Refusal {
                agent: self.agent.clone(),
                meter: meter.spec().kind(),
                limit: status.limit,
                remaining: status
                    .remaining
                    .saturating_sub(i64::try_from(meter.reserved.0).unwrap_or(i64::MAX)),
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
        history: &[(UnixMillis, Tokens, &str)],
    ) {
        self.meters = self.replayed(now, openings, history, UnixMillis(i64::MAX));
    }

    #[must_use]
    pub fn openings_after(
        &self,
        now: UnixMillis,
        openings: &[Opening],
        history: &[(UnixMillis, Tokens, &str)],
        before: UnixMillis,
    ) -> Vec<Opening> {
        self.replayed(now, openings, history, before)
            .iter()
            .filter_map(Meter::opening)
            .collect()
    }

    fn replayed(
        &self,
        now: UnixMillis,
        openings: &[Opening],
        history: &[(UnixMillis, Tokens, &str)],
        before: UnixMillis,
    ) -> Vec<Meter> {
        let mut openings = openings.iter().collect::<Vec<_>>();
        let mut history = history.to_vec();
        history.sort_by_key(|(at, _, _)| *at);
        let end = history.partition_point(|(at, _, _)| *at < before);
        self.meters
            .iter()
            .map(|meter| {
                let resumed = openings.iter().enumerate().find_map(|(index, opening)| {
                    meter.resumed(opening).map(|meter| (index, meter))
                });
                let mut restored = match resumed {
                    Some((index, meter)) => {
                        openings.remove(index);
                        meter
                    }
                    None => {
                        let since = if meter.models.is_some() {
                            history
                                .iter()
                                .find(|(_, _, model)| meter.covers(model))
                                .map_or(now, |(at, _, _)| now.min(*at))
                        } else {
                            now
                        };
                        Meter::unrecorded(*meter.spec(), since)
                    }
                };
                restored.models.clone_from(&meter.models);
                let opened = restored.last_seen();
                for &(at, spent, model) in &history[..end] {
                    if at >= opened && meter.covers(model) {
                        restored.charge(at, spent);
                    }
                }
                restored
            })
            .collect()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Retry {
    After(Duration),
    Never,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Refusal {
    pub agent: AgentId,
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

    fn render(&self, formatter: &mut fmt::Formatter<'_>, voice: Voice<'_>) -> fmt::Result {
        let window = WindowName(self.meter);
        let (subject, has, its, whole) = match voice {
            Voice::First | Voice::Waiting => {
                ("I'm".to_owned(), "I've".to_owned(), "my", "my".to_owned())
            }
            Voice::Third(agent) => (
                format!("The agent {agent} is"),
                format!("The agent {agent} has"),
                "its",
                format!("the agent {agent}'s"),
            ),
        };
        let (item, again) = match voice {
            Voice::First => ("message", "Try again"),
            Voice::Waiting => ("work", "It has room again"),
            Voice::Third(_) => ("request", "Try again"),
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
enum Voice<'a> {
    First,
    Waiting,
    Third(&'a AgentId),
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.render(formatter, Voice::First)
    }
}

pub struct GuestRefusal<'a>(&'a Refusal);

impl fmt::Display for GuestRefusal<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.render(formatter, Voice::Third(&self.0.agent))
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
