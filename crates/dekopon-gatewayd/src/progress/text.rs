use std::time::Duration;

use dekopon_agent::ProgressNote;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::transport::slack::{card::Card, plan::Plan};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ProgressText {
    Line(String),
    Plan { plan: Plan, fallback: String },
    Card { card: Card, title: String },
}

impl From<Plan> for ProgressText {
    fn from(plan: Plan) -> Self {
        Self::Plan {
            fallback: plan.fallback(),
            plan,
        }
    }
}

impl ProgressText {
    pub(super) fn retrying(remaining: Duration) -> Self {
        Self::Line(retry_line(remaining))
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            Self::Line(text)
            | Self::Plan { fallback: text, .. }
            | Self::Card { title: text, .. } => text,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test(text: &str) -> Self {
        Self::Line(text.to_owned())
    }
}

pub(crate) fn retry_line(remaining: Duration) -> String {
    let seconds = remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0);
    format!(
        "The model provider is having trouble. Retrying, hang tight. Giving up in {seconds} seconds."
    )
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ProgressDetail {
    Off,
    #[default]
    Plain,
    Detailed,
}

#[derive(Clone, Debug)]
pub(crate) struct LiveNote {
    pub text: ProgressNote,
    pub eta: Option<Duration>,
    pub arrived: Instant,
    pub generation: u64,
}

impl LiveNote {
    pub(super) fn expires(&self) -> Option<Instant> {
        self.arrived.checked_add(
            self.eta
                .map_or(Duration::from_secs(120), |eta| eta.saturating_mul(2)),
        )
    }

    pub(super) fn show(&self) -> ProgressText {
        let text = self.text.as_str();
        ProgressText::Line(match self.eta {
            Some(eta) => format!("{text} (~{} s)…", eta.as_secs()),
            None => format!("{text}…"),
        })
    }
}
