use std::{
    sync::{Arc, Weak},
    time::Duration,
};

use dekopon_agent::{
    BrokerLeg,
    prompt::{Limit, PromptOutcome},
};
use dekopon_broker_protocol::gateway_control::MESSAGE_CAPABILITY;
use dekopon_core::{Effort, SpanOutcome};
use dekopon_model_token_governor::{BudgetOwner, Refusal, Retry};
use dekopon_process::SubagentReport;
use dekopon_shell::CapabilityInvoker as _;

use super::{ChildRefusal, HelperId, ModelFailure, Subagent};
use crate::progress::{HelperProgress, ProgressAdapter, Tally};

pub(crate) fn subagent_span(
    agent: &dekopon_core::AgentId,
    conversation_id: Option<&str>,
    task: &str,
    model: &str,
    invocation: &dekopon_core::InvocationId,
) -> tracing::Span {
    tracing::info_span!(
        "gateway.subagent",
        prompt.max_steps = tracing::field::Empty,
        prompt.max_capability_calls = tracing::field::Empty,
        gen_ai.agent.name = %agent,
        gen_ai.conversation.id = conversation_id,
        gen_ai.operation.name = "invoke_agent",
        subagent.task = %crate::gateway::stop::task_head(task),
        subagent.model = %model,
        subagent.parent_invocation = %invocation,
        subagent.outcome = tracing::field::Empty,
        outcome = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
        subagent.id = tracing::field::Empty,
        subagent.effort = tracing::field::Empty,
        subagent.elapsed_ms = tracing::field::Empty,
        usage.total_tokens = tracing::field::Empty,
        usage.cost = tracing::field::Empty,
    )
}

pub(super) enum Ending<'a> {
    Completed,
    Time,
    Tokens(&'a Refusal),
    Steps,
    Failed(&'a str),
    Stopped,
    Busy,
    Unavailable,
    Refused(&'static str),
}

impl<'a> Ending<'a> {
    pub(super) fn of(outcome: &'a Result<PromptOutcome, ChildRefusal>) -> Self {
        match outcome {
            Ok(result) => match &result.limit {
                None => Self::Completed,
                Some(Limit::Time { .. }) => Self::Time,
                Some(Limit::Tokens(refusal)) => Self::Tokens(refusal),
                Some(Limit::Steps { .. }) => Self::Steps,
            },
            Err(ChildRefusal::Deadline(_)) => Self::Time,
            Err(ChildRefusal::OverBudget(refusal, _)) => Self::Tokens(refusal),
            Err(ChildRefusal::Steps(_)) => Self::Steps,
            Err(ChildRefusal::Cancelled | ChildRefusal::Stopped(_)) => Self::Stopped,
            Err(ChildRefusal::Model { failure, .. }) => Self::Failed(match failure {
                ModelFailure::AtEffort { words, .. } => words,
                ModelFailure::Other(reason) => reason,
            }),
            Err(ChildRefusal::Failed(reason)) => Self::Failed(reason),
            Err(ChildRefusal::Unavailable) => Self::Unavailable,
            Err(ChildRefusal::RunningForOther(_)) => Self::Refused("running-for-other"),
            Err(ChildRefusal::Finishing) => Self::Refused("finishing"),
            Err(ChildRefusal::AccessChanged) => Self::Refused("access-changed"),
            Err(ChildRefusal::UnmountedModel) => Self::Refused(super::UNMOUNTED_MODEL),
            Err(ChildRefusal::UnknownModel) => Self::Refused("unknown-model"),
            Err(ChildRefusal::UnbudgetedModel) => Self::Refused("unbudgeted-model"),
            Err(ChildRefusal::Busy) => Self::Busy,
        }
    }

    pub(super) fn record(&self, span: &tracing::Span) {
        span.record("subagent.outcome", self.label());
        match self {
            Self::Completed => SpanOutcome::Succeeded,
            Self::Time => SpanOutcome::TimedOut,
            Self::Tokens(_) | Self::Steps | Self::Busy => SpanOutcome::OverLimit,
            Self::Stopped => SpanOutcome::Cancelled,
            Self::Failed(_) | Self::Unavailable => SpanOutcome::Failed,
            Self::Refused(_) => SpanOutcome::RefusedByPolicy,
        }
        .record(span);
    }

    pub(super) fn label(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Time => "timed out",
            Self::Tokens(_) => "out of tokens",
            Self::Steps => "out of steps",
            Self::Failed(_) => "failed",
            Self::Stopped => "stopped",
            Self::Busy => "busy",
            Self::Unavailable => "unavailable",
            Self::Refused(reason) => reason,
        }
    }
}

pub(super) struct Started {
    helper: (HelperId, u64),
    progress: Weak<ProgressAdapter>,
    tally: Arc<Tally>,
    effort: &'static str,
    messaging: bool,
}

impl Drop for Started {
    fn drop(&mut self) {
        self.progress(HelperProgress::Ended);
    }
}

impl Started {
    pub(super) fn new(
        helper: (HelperId, u64),
        progress: Weak<ProgressAdapter>,
        tally: Arc<Tally>,
        effort: Option<Effort>,
        leg: &BrokerLeg,
    ) -> Self {
        let started = Self {
            helper,
            progress,
            tally,
            effort: effort.map_or("default", Effort::label),
            messaging: leg.is_granted(MESSAGE_CAPABILITY),
        };
        started.progress(HelperProgress::Started);
        started
    }

    pub(super) fn progress(&self, event: HelperProgress) {
        if let Some(progress) = self.progress.upgrade() {
            progress.helper(self.helper, event);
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
        let completed = outcome.as_ref().is_ok_and(|result| result.limit.is_none());
        self.progress(if completed {
            HelperProgress::Ended
        } else {
            HelperProgress::Unfinished
        });
        let usage = self.tally.usage();
        tracing::Span::current().record("subagent.elapsed_ms", elapsed.as_millis() as u64);
        let failures = child.notes.lock().failures.summary();
        let mut note = child.note.lock();
        let details = &note.details;
        let mut line = ending.label().to_owned();
        let seconds = elapsed.as_secs();
        let mut duration = format!(" · {seconds} s");
        let mut unavailable = (!self.messaging).then(|| "agent message isn't granted".to_owned());
        let mut model_limit = None;
        match ending {
            Ending::Time => {
                line.push_str(&format!(" after {seconds} s"));
                duration.clear();
            }
            Ending::Tokens(refusal) => match &refusal.owner {
                BudgetOwner::Model(_) => model_limit = Some(refusal),
                BudgetOwner::Agent(_) => {
                    unavailable = Some(match refusal.retry {
                        Retry::After(_) => "your token budget ran out".to_owned(),
                        Retry::Never => {
                            "the request exceeds your whole token budget. Try a smaller task"
                                .to_owned()
                        }
                    });
                }
            },
            Ending::Failed(reason) => {
                let limit = reason.floor_char_boundary(192.min(reason.len()));
                line.push_str(": ");
                line.push_str(&reason[..limit].replace(crate::config::LINE_BREAKS, " "));
                if limit < reason.len() {
                    line.push('…');
                }
            }
            Ending::Completed
            | Ending::Steps
            | Ending::Stopped
            | Ending::Busy
            | Ending::Unavailable
            | Ending::Refused(_) => {}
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
                | Ending::Busy
                | Ending::Unavailable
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
        if let Some(refusal) = model_limit {
            line.push_str(&format!(" · {refusal}"));
        }
        note.report = Some(match unavailable {
            Some(reason) => SubagentReport::Unavailable { text: line, reason },
            None if model_limit.is_some() => SubagentReport::ModelLimited(line),
            None if completed => SubagentReport::Completed(line),
            None => SubagentReport::Interrupted(line),
        });
    }
}

#[test]
fn helper_refusals_keep_their_reason_and_only_faults_turn_red() {
    let (spans, _guard) = dekopon_test_support::ExportedSpans::install();
    for (refusal, reason, word) in [
        (ChildRefusal::Busy, "busy", "over_limit"),
        (ChildRefusal::Steps(3), "out of steps", "over_limit"),
        (
            ChildRefusal::Deadline(Duration::from_secs(3)),
            "timed out",
            "timed_out",
        ),
        (ChildRefusal::Cancelled, "stopped", "cancelled"),
        (
            ChildRefusal::UnknownModel,
            "unknown-model",
            "refused_by_policy",
        ),
        (
            ChildRefusal::UnmountedModel,
            "unmounted-model",
            "refused_by_policy",
        ),
        (ChildRefusal::Unavailable, "unavailable", "failed"),
    ] {
        spans.clear();
        let result = Err(refusal);
        Ending::of(&result).record(&subagent_span(
            &"writer".parse().unwrap(),
            None,
            "read",
            "model",
            &"call".parse().unwrap(),
        ));
        spans.assert_outcome("gateway.subagent", word);
        assert!(
            spans
                .find("gateway.subagent", &[("subagent.outcome", reason)])
                .is_some()
        );
    }
}
