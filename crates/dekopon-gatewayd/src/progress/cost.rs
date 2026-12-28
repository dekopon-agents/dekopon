use std::sync::Arc;

use dekopon_concurrency::Mutex;
use dekopon_model::inference::{AttemptOutcome, AttemptTiming};
use dekopon_model_token_governor::Cost;

#[derive(Clone, Copy, Default)]
pub(super) struct Spent {
    priced: Option<Cost>,
    unpriced: bool,
}

impl Spent {
    fn of(outcome: AttemptOutcome, timing: AttemptTiming) -> Self {
        let (usage, paid) = match outcome {
            AttemptOutcome::Succeeded(usage) => (usage, true),
            // A call refused before it began to answer is not charged, so it leaves no gap.
            AttemptOutcome::Cancelled(usage) | AttemptOutcome::Failed(usage) => {
                (usage, usage.is_some() || timing.first_content.is_some())
            }
        };
        let priced = usage.and_then(|usage| usage.cost);
        Self {
            priced,
            unpriced: paid && priced.is_none(),
        }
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
struct Sums {
    own: Spent,
    helpers: Spent,
    working: u32,
}

pub(crate) struct Tally(Mutex<Sums>);

impl Default for Tally {
    fn default() -> Self {
        Self(Mutex::new("progress.cost", Sums::default()))
    }
}

impl Tally {
    pub(crate) fn call(&self, outcome: AttemptOutcome, timing: AttemptTiming) {
        let mut sums = self.0.lock();
        sums.own = sums.own.and(Spent::of(outcome, timing));
    }

    pub(crate) fn helper(self: &Arc<Self>) -> Helper {
        let mut sums = self.0.lock();
        sums.working = sums.working.saturating_add(1);
        Helper {
            parent: Arc::clone(self),
            tally: Arc::default(),
        }
    }

    pub(super) fn bill(&self) -> Bill {
        let Sums {
            own,
            helpers,
            working,
        } = *self.0.lock();
        Bill {
            total: own.and(helpers),
            helpers,
            working: working > 0,
        }
    }
}

pub(crate) struct Helper {
    parent: Arc<Tally>,
    pub(crate) tally: Arc<Tally>,
}

impl Drop for Helper {
    fn drop(&mut self) {
        let Bill { total, working, .. } = self.tally.bill();
        let mut sums = self.parent.0.lock();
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
