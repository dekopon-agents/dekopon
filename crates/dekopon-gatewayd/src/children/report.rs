use std::{sync::Arc, time::Duration};

use dekopon_agent::{
    BrokerLeg,
    prompt::{Limit, PromptOutcome},
};
use dekopon_broker_protocol::gateway_control::MESSAGE_CAPABILITY;
use dekopon_core::Effort;
use dekopon_model_token_governor::Retry;
use dekopon_process::SubagentReport;
use dekopon_shell::CapabilityInvoker as _;

use super::{ChildRefusal, HelperId, ModelFailure, Subagent};
use crate::progress::Tally;

pub(super) enum Ending<'a> {
    Completed,
    Time,
    Tokens(Retry),
    Steps,
    Failed(&'a str),
    Stopped,
    Refused(&'static str),
}

impl<'a> Ending<'a> {
    pub(super) fn of(outcome: &'a Result<PromptOutcome, ChildRefusal>) -> Self {
        match outcome {
            Ok(result) => match &result.limit {
                None => Self::Completed,
                Some(Limit::Time { .. }) => Self::Time,
                Some(Limit::Tokens(refusal)) => Self::Tokens(refusal.retry),
                Some(Limit::Steps { .. }) => Self::Steps,
            },
            Err(ChildRefusal::Deadline(_)) => Self::Time,
            Err(ChildRefusal::OverBudget(refusal, _)) => Self::Tokens(refusal.retry),
            Err(ChildRefusal::Steps(_)) => Self::Steps,
            Err(ChildRefusal::Cancelled | ChildRefusal::Stopped(_)) => Self::Stopped,
            Err(ChildRefusal::Model { failure, .. }) => Self::Failed(match failure {
                ModelFailure::AtEffort { words, .. } => words,
                ModelFailure::Other(reason) => reason,
            }),
            Err(ChildRefusal::Failed(reason)) => Self::Failed(reason),
            Err(ChildRefusal::Unavailable) => Self::Refused("unavailable"),
            Err(ChildRefusal::RunningForOther(_)) => Self::Refused("running-for-other"),
            Err(ChildRefusal::Finishing) => Self::Refused("finishing"),
            Err(ChildRefusal::AccessChanged) => Self::Refused("access-changed"),
            Err(ChildRefusal::UnknownModel) => Self::Refused("unknown-model"),
            Err(ChildRefusal::UnbudgetedModel) => Self::Refused("unbudgeted-model"),
            Err(ChildRefusal::Busy) => Self::Refused("busy"),
        }
    }

    pub(super) fn label(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Time => "timed out",
            Self::Tokens(_) => "out of tokens",
            Self::Steps => "out of steps",
            Self::Failed(_) => "failed",
            Self::Stopped => "stopped",
            Self::Refused(reason) => reason,
        }
    }
}

pub(super) struct Started {
    tally: Arc<Tally>,
    effort: &'static str,
    messaging: bool,
}

impl Started {
    pub(super) fn new(tally: Arc<Tally>, effort: Option<Effort>, leg: &BrokerLeg) -> Self {
        Self {
            tally,
            effort: effort.map_or("default", Effort::label),
            messaging: leg.is_granted(MESSAGE_CAPABILITY),
        }
    }

    pub(super) fn trace(&self, span: &tracing::Span, id: HelperId) {
        span.record("subagent.id", tracing::field::display(id));
        span.record("subagent.effort", self.effort);
    }

    pub(super) fn report(
        &self,
        child: &Subagent,
        outcome: &Result<PromptOutcome, ChildRefusal>,
        elapsed: Duration,
    ) {
        let ending = Ending::of(outcome);
        let usage = self.tally.usage();
        tracing::Span::current().record("subagent.elapsed_ms", elapsed.as_millis() as u64);
        let failures = child.notes.lock().failures.summary();
        let mut note = child.note.lock();
        let details = &note.details;
        let mut line = ending.label().to_owned();
        let seconds = elapsed.as_secs();
        let mut duration = format!(" · {seconds} s");
        let mut unavailable = (!self.messaging).then_some("agent message isn't granted");
        match ending {
            Ending::Time => {
                line.push_str(&format!(" after {seconds} s"));
                duration.clear();
            }
            Ending::Tokens(retry) => {
                unavailable = Some(match retry {
                    Retry::After(_) => "your token budget ran out",
                    Retry::Never => {
                        "the request exceeds your whole token budget. Try a smaller task"
                    }
                })
            }
            Ending::Failed(reason) => {
                let limit = reason.floor_char_boundary(192.min(reason.len()));
                line.push_str(": ");
                line.push_str(&reason[..limit].replace(crate::config::LINE_BREAKS, " "));
                if limit < reason.len() {
                    line.push('…');
                }
            }
            Ending::Completed | Ending::Steps | Ending::Stopped | Ending::Refused(_) => {}
        }
        if outcome
            .as_ref()
            .is_ok_and(|result| result.limit.is_some() && !result.answer.trim().is_empty())
        {
            line.push_str(", findings above");
        }
        line.push_str(&format!(
            " · {} {}{duration} · ",
            details.model, self.effort
        ));
        let pending = usage.pending
            && match ending {
                Ending::Time | Ending::Stopped => true,
                Ending::Completed
                | Ending::Tokens(_)
                | Ending::Steps
                | Ending::Failed(_)
                | Ending::Refused(_) => false,
            };
        let tokens = if usage.pending && !pending {
            None
        } else {
            usage.tokens
        };
        match tokens {
            Some(n) if n.is_multiple_of(1000) && n > 0 => {
                line.push_str(&format!("{}k tokens", n / 1000))
            }
            Some(n) => line.push_str(&format!("{n} tokens")),
            None if pending => line.push_str("tokens so far unknown"),
            None => line.push_str("tokens unknown"),
        }
        if pending && tokens.is_some() {
            line.push_str(" so far");
        } else if let (Some(total), Some(cached)) = (tokens, usage.cached)
            && total > 0
            && cached <= total
        {
            let total = u128::from(total);
            let percent = (u128::from(cached) * 100 + total / 2) / total;
            line.push_str(&format!(", {percent}% cached"));
        }
        if let Some(failures) = failures {
            line.push_str(" · failed in its scripts: ");
            line.push_str(&failures);
        }
        note.report = Some(match unavailable {
            Some(reason) => SubagentReport::Unavailable {
                text: line,
                reason: reason.into(),
            },
            None if outcome.as_ref().is_ok_and(|result| result.limit.is_none()) => {
                SubagentReport::Completed(line)
            }
            None => SubagentReport::Interrupted(line),
        });
    }
}
