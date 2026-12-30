use std::{fmt, time::Duration};

use dekopon_model_token_governor::{BudgetOwner, Refusal};

use super::{DECLINE_REPLY_TOOL_NAME, PromptError};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Limit {
    Tokens(Refusal),
    Steps { maximum: u32 },
    Time { allowed: Duration },
}

impl Limit {
    pub(super) fn closing_note(&self, may_decline: bool) -> String {
        let reached = match self {
            Self::Tokens(refusal) => match &refusal.owner {
                BudgetOwner::Agent(_) => "You have reached your token budget".to_owned(),
                BudgetOwner::Model(name) => {
                    format!("You have reached the token budget for model {name}")
                }
            },
            Self::Steps { maximum } => {
                format!("You have reached the limit of {maximum} steps for one message")
            }
            Self::Time { allowed } => {
                format!(
                    "You have reached your time limit of {} seconds",
                    allowed.as_secs()
                )
            }
        };
        let decline = if may_decline {
            format!(" If nothing needs reporting, you can still call {DECLINE_REPLY_TOOL_NAME}.")
        } else {
            String::new()
        };
        format!(
            "[gateway: {reached}. This is your last reply here and no more commands will run. Answer now with what you found and what you had not got to. The limit is reported under your answer.{decline}]"
        )
    }
}

impl From<Limit> for PromptError {
    fn from(limit: Limit) -> Self {
        match limit {
            Limit::Tokens(refusal) => Self::OutOfTokens(refusal),
            Limit::Steps { maximum } => Self::MaxSteps { maximum },
            Limit::Time { allowed } => Self::OutOfTime { allowed },
        }
    }
}

impl fmt::Display for Limit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tokens(refusal) => refusal.fmt(formatter),
            Self::Steps { maximum } => {
                write!(
                    formatter,
                    "Stopped at the limit of {maximum} steps before finishing."
                )
            }
            Self::Time { allowed } => {
                write!(
                    formatter,
                    "Stopped at its limit of {} seconds before finishing.",
                    allowed.as_secs()
                )
            }
        }
    }
}

#[must_use]
pub fn line_under(answer: &str, line: &str) -> String {
    if answer.trim().is_empty() {
        line.to_owned()
    } else {
        format!("{answer}\n\n{line}")
    }
}

#[derive(Clone, Copy)]
pub(super) enum AtLimit {
    Answer,
    Stop,
}

pub(super) struct Closing {
    pub(super) limit: Limit,
    pub(super) unanswered: PromptError,
}

impl Closing {
    pub(super) fn at(limit: Limit) -> Self {
        Self {
            unanswered: limit.clone().into(),
            limit,
        }
    }
}
