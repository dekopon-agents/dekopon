use std::{collections::BTreeSet, fmt, time::Duration};

use dekopon_core::AgentId;

use crate::meter::{Meter, MeterKind, MeterSpec, Tokens, UnixMillis, Verdict, grouped};

#[derive(Clone, Debug)]
pub struct Budget {
    agent: AgentId,
    models: Option<BTreeSet<String>>,
    meters: Vec<Meter>,
    reserved: Tokens,
    restoring: Option<Restore>,
}

#[derive(Clone, Debug)]
struct Restore {
    initial: Vec<MeterSpec>,
    live: Vec<(UnixMillis, Change)>,
}

#[derive(Clone, Debug)]
enum Change {
    Charge(Tokens),
    Limits(Vec<MeterSpec>),
}

#[must_use]
#[derive(Debug)]
pub struct Reservation {
    tokens: Tokens,
}

impl Reservation {
    #[must_use]
    pub const fn tokens(&self) -> Tokens {
        self.tokens
    }
}

impl Budget {
    #[must_use]
    pub fn new(
        agent: AgentId,
        models: Option<BTreeSet<String>>,
        specs: &[MeterSpec],
        now: UnixMillis,
    ) -> Self {
        Self {
            agent,
            models,
            meters: specs.iter().map(|spec| Meter::new(*spec, now)).collect(),
            reserved: Tokens(0),
            restoring: None,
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

    pub fn reserve_up_to(&mut self, now: UnixMillis, want: Tokens) -> Result<Reservation, Refusal> {
        let reserved = i64::try_from(self.reserved.0).unwrap_or(i64::MAX);
        let tightest = self
            .meters
            .iter()
            .map(|meter| {
                let status = meter.status(now);
                (
                    meter.spec().kind(),
                    status.limit,
                    status.remaining.saturating_sub(reserved),
                )
            })
            .min_by_key(|(_, _, headroom)| *headroom);
        let Some((meter, limit, headroom)) = tightest else {
            return self.reserve(now, want);
        };
        if want.0 == 0 {
            return Err(Refusal {
                agent: self.agent.clone(),
                meter,
                limit,
                remaining: headroom,
                requested: want,
                retry: Retry::Never,
            });
        }
        match want.0.min(u64::try_from(headroom).unwrap_or(0)) {
            0 => self.reserve(now, want),
            size => self.reserve(now, Tokens(size)),
        }
    }

    pub fn settle(&mut self, reservation: Reservation, at: UnixMillis, actual: Tokens) {
        self.reserved = Tokens(self.reserved.0.saturating_sub(reservation.tokens.0));
        self.charge(at, actual);
    }

    pub(crate) fn charge(&mut self, at: UnixMillis, actual: Tokens) {
        for meter in &mut self.meters {
            meter.charge(at, actual);
        }
        if actual.0 > 0
            && let Some(restore) = &mut self.restoring
        {
            restore.live.push((at, Change::Charge(actual)));
        }
    }

    pub(crate) fn reload_limits(&mut self, now: UnixMillis, specs: &[MeterSpec]) {
        if self.meters.iter().map(Meter::spec).eq(specs) {
            return;
        }
        for (meter, spec) in self.meters.iter_mut().zip(specs) {
            meter.reload_limits(now, *spec);
        }
        if let Some(restore) = &mut self.restoring {
            restore.live.push((now, Change::Limits(specs.to_vec())));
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

    fn restore_snapshot(&self) -> Restore {
        Restore {
            initial: self.meters.iter().map(|meter| *meter.spec()).collect(),
            live: Vec::new(),
        }
    }

    pub(crate) fn begin_restore(&mut self) {
        self.restoring = Some(self.restore_snapshot());
    }

    pub(crate) fn abandon_restore(&mut self) {
        self.restoring = None;
    }

    pub fn restore(
        &mut self,
        since: UnixMillis,
        history: impl Iterator<Item = (UnixMillis, Tokens)>,
    ) {
        let mut charges = history.collect::<Vec<_>>();
        charges.sort_by_key(|(at, _)| *at);
        let restore = self
            .restoring
            .take()
            .unwrap_or_else(|| self.restore_snapshot());
        self.meters = restore
            .initial
            .into_iter()
            .map(|spec| Meter::new(spec, since))
            .collect();
        for (at, spent) in charges {
            self.charge(at, spent);
        }
        for (at, change) in restore.live {
            match change {
                Change::Charge(spent) => self.charge(at, spent),
                Change::Limits(specs) => self.reload_limits(at, &specs),
            }
        }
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

    #[must_use]
    pub const fn fits_ever(&self) -> bool {
        match self.retry {
            Retry::After(_) => true,
            Retry::Never => false,
        }
    }
}

impl Refusal {
    #[must_use]
    pub const fn for_guest(&self) -> GuestRefusal<'_> {
        GuestRefusal(self)
    }

    fn render(&self, formatter: &mut fmt::Formatter<'_>, voice: Voice<'_>) -> fmt::Result {
        let window = WindowName(self.meter);
        let (subject, has, its, whole, item) = match voice {
            Voice::First => (
                "I'm".to_owned(),
                "I've".to_owned(),
                "my",
                "my".to_owned(),
                "message",
            ),
            Voice::Third(agent) => (
                format!("The agent {agent} is"),
                format!("The agent {agent} has"),
                "its",
                format!("the agent {agent}'s"),
                "request",
            ),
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
                "{subject} at {}% of {its} token budget ({window}): {} tokens left and this {item} needs about {}. Try again in {}.",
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
