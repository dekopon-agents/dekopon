use std::sync::{Arc, Weak};

use dekopon_concurrency::Mutex;
use dekopon_model::inference::{AttemptOutcome, AttemptTiming};
use dekopon_model_token_governor::{Cost, ModelUsage};

#[derive(Clone, Copy, Default)]
pub(super) struct Spent {
    priced: Option<Cost>,
    unpriced: bool,
}

impl Spent {
    fn of(outcome: AttemptOutcome, timing: AttemptTiming) -> Option<(Self, Option<ModelUsage>)> {
        let usage = match outcome {
            AttemptOutcome::Cancelled(None) | AttemptOutcome::Failed(None)
                if timing.first_content.is_none() =>
            {
                return None;
            }
            AttemptOutcome::Succeeded(usage)
            | AttemptOutcome::Cancelled(usage)
            | AttemptOutcome::Failed(usage) => usage,
        };
        let priced = usage.and_then(|usage| usage.cost);
        Some((
            Self {
                priced,
                unpriced: priced.is_none(),
            },
            usage,
        ))
    }

    fn and(self, other: Self) -> Self {
        Self {
            priced: match (self.priced, other.priced) {
                (Some(one), Some(two)) => Some(one.saturating_add(two)),
                (one, two) => one.or(two),
            },
            unpriced: self.unpriced || other.unpriced,
        }
    }

    pub(super) fn dollars(self) -> Option<f64> {
        self.priced.map(Cost::dollars)
    }

    fn print(self) -> String {
        let floor = if self.unpriced { "+" } else { "" };
        format!("{}{floor}", printed(self.dollars().unwrap_or_default()))
    }
}

fn printed(dollars: f64) -> String {
    if dollars == 0.0 || dollars >= 0.01 {
        return format!("${dollars:.2}");
    }
    let mut decimals = 3;
    let mut unit = 0.01;
    while dollars < unit && decimals < 9 {
        decimals += 1;
        unit /= 10.0;
    }
    format!("${dollars:.decimals$}")
        .trim_end_matches('0')
        .to_owned()
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Usage {
    pub(crate) tokens: Option<u64>,
    pub(crate) cached: Option<u64>,
    pub(crate) pending: bool,
    pub(crate) dollars: Option<f64>,
}

pub(super) fn tokens(usage: ModelUsage) -> Option<u64> {
    usage
        .total_tokens
        .or_else(|| usage.input_tokens?.checked_add(usage.output_tokens?))
}

#[derive(Clone, Copy, Default)]
enum Reported {
    #[default]
    NoCalls,
    Total(u64),
    Unknown,
}

impl Reported {
    fn add(&mut self, count: Option<u64>) {
        *self = match *self {
            Self::NoCalls => count,
            Self::Total(n) => count.and_then(|m| n.checked_add(m)),
            Self::Unknown => None,
        }
        .map_or(Self::Unknown, Self::Total);
    }

    fn total(self) -> Option<u64> {
        match self {
            Self::Total(n) => Some(n),
            Self::NoCalls | Self::Unknown => None,
        }
    }
}

#[derive(Default)]
struct Sums {
    activity: crate::summary::Activity,
    pending: bool,
    reported: Reported,
    cached: Reported,
    own: Spent,
    helpers: Spent,
    working: u32,
    children: Spent,
    pending_helpers: u32,
}

pub(crate) struct Tally {
    sums: Mutex<Sums>,
    scope: Scope,
}

enum Scope {
    Message,
    Job {
        parent: Weak<Tally>,
        footer: Weak<Tally>,
    },
    Helper {
        trace: Arc<Tally>,
    },
}

impl Default for Tally {
    fn default() -> Self {
        Self {
            sums: Mutex::new("progress.cost", Sums::default()),
            scope: Scope::Message,
        }
    }
}

impl Tally {
    pub(crate) fn update(&self, f: impl FnOnce(&mut crate::summary::Activity)) {
        f(&mut self.sums.lock().activity);
    }

    pub(crate) fn job(self: &Arc<Self>) -> Arc<Self> {
        Arc::new(Self {
            scope: Scope::Job {
                parent: Arc::downgrade(self),
                footer: match &self.scope {
                    Scope::Job { footer, .. } => Weak::clone(footer),
                    Scope::Message | Scope::Helper { .. } => Arc::downgrade(self),
                },
            },
            ..Self::default()
        })
    }

    pub(crate) fn summary(&self) -> crate::summary::Activity {
        self.finish(None)
    }

    fn finish(&self, helper_of: Option<&Self>) -> crate::summary::Activity {
        let mut sums = self.sums.lock();
        let mut activity = std::mem::take(&mut sums.activity);
        let spent = sums.own.and(sums.children);
        activity.cost = spent.dollars();
        activity.incomplete |= spent.unpriced || sums.pending || sums.pending_helpers > 0;
        drop(sums);
        let starter = match &self.scope {
            Scope::Job { parent, .. } => parent.upgrade(),
            Scope::Message => None,
            Scope::Helper { trace } => {
                trace.update(|total| {
                    total.steps = total.steps.saturating_add(activity.steps);
                    total.tools = total.tools.saturating_add(activity.tools);
                });
                None
            }
        };
        if let Some(parent) = helper_of.or(starter.as_deref()) {
            let mut parent = parent.sums.lock();
            parent.children = parent.children.and(spent);
            parent.activity.add_tokens(activity.tokens);
            parent.activity.incomplete |= activity.incomplete;
            for model in &activity.models {
                parent.activity.model(model);
            }
            if helper_of.is_some() {
                parent.pending_helpers = parent.pending_helpers.saturating_sub(1);
                parent
                    .activity
                    .child_traces
                    .append(&mut activity.child_traces);
            }
        }
        activity
    }

    pub(crate) fn admitted(&self) {
        self.sums.lock().pending = true;
    }

    pub(crate) fn usage(&self) -> Usage {
        let sums = self.sums.lock();
        Usage {
            tokens: sums.reported.total(),
            cached: sums.cached.total(),
            pending: sums.pending,
            dollars: sums.own.dollars().filter(|_| !sums.own.unpriced),
        }
    }

    pub(crate) fn call(&self, outcome: AttemptOutcome, timing: AttemptTiming) {
        let mut sums = self.sums.lock();
        sums.pending = false;
        let Some((spent, usage)) = Spent::of(outcome, timing) else {
            sums.activity.incomplete = true;
            return;
        };
        sums.own = sums.own.and(spent);
        sums.activity.add_tokens(usage.and_then(tokens));
        sums.reported.add(usage.and_then(tokens));
        sums.cached.add(usage.and_then(|u| u.cached_input_tokens));
    }

    pub(crate) fn helper(self: &Arc<Self>) -> Helper {
        {
            let mut sums = self.sums.lock();
            sums.pending_helpers = sums.pending_helpers.saturating_add(1);
        }
        let (footer, trace) = match &self.scope {
            Scope::Message => (Arc::clone(self), self),
            Scope::Job { footer, .. } => {
                (footer.upgrade().unwrap_or_else(|| Arc::clone(self)), self)
            }
            Scope::Helper { trace } => (Arc::clone(self), trace),
        };
        {
            let mut sums = footer.sums.lock();
            sums.working = sums.working.saturating_add(1);
        }
        Helper {
            footer,
            parent: Arc::clone(self),
            tally: Arc::new(Self {
                scope: Scope::Helper {
                    trace: Arc::clone(trace),
                },
                ..Self::default()
            }),
        }
    }

    pub(super) fn bill(&self) -> Bill {
        let Sums {
            own,
            helpers,
            working,
            ..
        } = *self.sums.lock();
        Bill {
            total: own.and(helpers),
            helpers,
            working: working > 0,
        }
    }
}

pub(crate) struct Helper {
    footer: Arc<Tally>,
    parent: Arc<Tally>,
    pub(crate) tally: Arc<Tally>,
}

impl Drop for Helper {
    fn drop(&mut self) {
        let Bill { total, working, .. } = self.tally.bill();
        self.tally.finish(Some(&self.parent));
        let mut sums = self.footer.sums.lock();
        sums.working = sums.working.saturating_sub(1);
        sums.helpers = sums.helpers.and(Spent {
            unpriced: total.unpriced || working,
            ..total
        });
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Bill {
    pub(super) total: Spent,
    pub(super) helpers: Spent,
    working: bool,
}

impl Bill {
    pub(super) fn sample() -> Self {
        let spent = |dollars| Spent {
            priced: Cost::from_dollars(dollars),
            unpriced: false,
        };
        Self {
            total: spent(0.12),
            helpers: spent(0.09),
            working: false,
        }
    }

    pub(super) fn print(self) -> Option<String> {
        self.total.priced?;
        let total = self.total.print();
        Some(match (self.working, self.helpers.priced) {
            (false, None) => total,
            (false, Some(_)) => format!("{total}, subagents {}", self.helpers.print()),
            (true, _) => format!("{total}, subagents so far {}", self.helpers.print()),
        })
    }
}
