use std::time::Duration;

use dekopon_agent::{BudgetLimit, CancelSource, CancelVia};
use dekopon_model::error::{FailureClass, InferenceError, InferenceErrorKind, TransportFailure};
use dekopon_model_auth::chatgpt::ChatGptError;

use crate::transport::{PostFate, TransportError};

use crate::session::{
    EMPTY_ANSWER_REPLY, FAILURE_REPLY, MAX_STEPS_REPLY, MODEL_AUTHENTICATION_REPLY,
    MODEL_CONTEXT_TOO_LONG_REPLY, MODEL_DEADLINE_REPLY, MODEL_DECLINED_REPLY,
    MODEL_OUT_OF_CREDIT_REPLY, MODEL_PROVIDER_REPLY, MODEL_RATE_LIMITED_REPLY, PickUp,
    SESSION_TASK_REPLY, WALL_CLOCK_REPLY,
};

mod adapter;
mod card;
mod cost;
mod delivery;
mod footer;
mod line;
mod live_answer;
mod policy;
mod template;
mod text;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use tests::{note_event, producer_events};

pub(crate) use adapter::ProgressAdapter;
pub(crate) use cost::Tally;
pub(crate) use delivery::{Delivery, Words};
pub(crate) use footer::Footer;
pub(crate) use line::{CustomFooter, FooterFields, TurnTiming};
pub(crate) use policy::{
    AnswerPlace, CallFailure, ProgressInputs, ProgressPolicy, ProgressShown, Shown as ShownSign,
    SignInputs, Terminal, Visibility, WaitingSign, bounded, live_text, session_status_renewal,
};
pub(crate) use template::{
    FooterTemplate, FooterTemplates, TemplateSlot, TemplateView, takes_template,
};
pub(crate) use text::{ProgressDetail, ProgressText, Templates, retry_line};

pub(crate) fn step_count(steps: usize) -> Option<String> {
    match steps {
        0 => None,
        1 => Some("1 step".to_owned()),
        steps => Some(format!("{steps} steps")),
    }
}

pub(crate) fn switch(to: &str, from: &str) -> String {
    format!("{to} (switched from {from})")
}

pub(crate) const DEFAULT_KEEP_ALIVE_AT: [u64; 2] = [15, 45];
pub(crate) const DEFAULT_KEEP_ALIVE_EVERY: u64 = 60;
pub(crate) const DEFAULT_KEEP_ALIVE_MAX: u32 = 10;
pub(crate) const UNDELIVERED_REPLY: &str = "I couldn't deliver my answer.";

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct KeepAlive {
    pub at: Vec<Duration>,
    pub every: Duration,
    pub max: u32,
}

impl Default for KeepAlive {
    fn default() -> Self {
        Self {
            at: DEFAULT_KEEP_ALIVE_AT
                .iter()
                .map(|seconds| Duration::from_secs(*seconds))
                .collect(),
            every: Duration::from_secs(DEFAULT_KEEP_ALIVE_EVERY),
            max: DEFAULT_KEEP_ALIVE_MAX,
        }
    }
}

pub(crate) const fn cancel_label(source: CancelSource) -> &'static str {
    match source {
        CancelSource::User {
            via: CancelVia::NativeStop,
        } => "user:native-stop",
        CancelSource::User {
            via: CancelVia::Button,
        } => "user:button",
        CancelSource::User {
            via: CancelVia::StopReply,
        } => "user:stop-reply",
        CancelSource::User {
            via: CancelVia::MainBox,
        } => "user:main-box",
        CancelSource::Operator => "operator",
        CancelSource::Restart => "restart",
        CancelSource::Budget {
            limit: BudgetLimit::WallClock,
        } => "budget:wall-clock",
    }
}

const fn cancel_reason(source: CancelSource) -> &'static str {
    match source {
        CancelSource::User { .. } => "the person stopped it",
        CancelSource::Operator => "the gateway stopped it",
        CancelSource::Restart => "dekopon restarted",
        CancelSource::Budget {
            limit: BudgetLimit::WallClock,
        } => "it reached its time limit",
    }
}

pub(crate) fn stopped_partway(
    source: CancelSource,
    confirmed: usize,
) -> dekopon_agent::arrival::PreviousTurn {
    dekopon_agent::arrival::PreviousTurn::StoppedPartway {
        rest: confirmed > 0,
        reason: cancel_reason(source).to_owned(),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct UndeliveredAnswer {
    pub fate: PostFate,
    pub rest: bool,
    pub said: String,
}

impl UndeliveredAnswer {
    // The service's code when it gave one, from the documented list or as its length, else the
    // cause.
    pub(crate) fn said(source: &TransportError, service: &str) -> String {
        if let TransportError::Service { code } = source {
            format!("{service} said {}", code.logged())
        } else if let TransportError::ReplyRefused {
            status,
            service_code,
        } = source
        {
            match service_code {
                Some(code) => format!("{service} said {code}"),
                None => format!("{service} said http-{status}"),
            }
        } else if let TransportError::MediaUpload(source) | TransportError::Unclear(source) = source
        {
            Self::said(source, service)
        } else {
            source.category().to_owned()
        }
    }

    pub(crate) const fn line(&self) -> &'static str {
        match (self.fate, self.rest) {
            (PostFate::Refused, false) => UNDELIVERED_REPLY,
            (PostFate::Refused, true) => "I couldn't deliver the rest of my answer.",
            (PostFate::Unconfirmed, false) => "I may not have delivered my answer.",
            (PostFate::Unconfirmed, true) => "I may not have delivered the rest of my answer.",
        }
    }

    pub(crate) fn notice(&self) -> dekopon_agent::arrival::PreviousTurn {
        use dekopon_agent::arrival::PreviousTurn;
        let rest = self.rest;
        let said = self.said.clone();
        match self.fate {
            PostFate::Refused => PreviousTurn::Refused { rest, said },
            PostFate::Unconfirmed => PreviousTurn::Unconfirmed { rest, said },
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ModelReply {
    Wait(Duration),
    Fixed(&'static str),
    Failed(&'static str),
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum StopCause {
    Cancelled(CancelSource),
    Restarted(PickUp),
    Model(InferenceErrorKind, ModelReply),
    EmptyAnswer,
    MaxSteps,
    SessionTask,
}

impl StopCause {
    pub(crate) fn model(error: &InferenceError) -> Self {
        let kind = error.kind();
        if let Some(delay) = error.long_retry_after() {
            return Self::Model(kind, ModelReply::Wait(delay));
        }
        if kind == InferenceErrorKind::Declined {
            return Self::Model(kind, ModelReply::Fixed(MODEL_DECLINED_REPLY));
        }
        if let Some(class) = error.class() {
            let reply = match class {
                FailureClass::OutOfCredit => MODEL_OUT_OF_CREDIT_REPLY,
                FailureClass::ContextTooLong => MODEL_CONTEXT_TOO_LONG_REPLY,
            };
            return Self::Model(kind, ModelReply::Fixed(reply));
        }
        let reply = match error {
            InferenceError::DeadlineExceeded => ModelReply::Fixed(MODEL_DEADLINE_REPLY),
            InferenceError::RateLimited(_) => ModelReply::Fixed(MODEL_RATE_LIMITED_REPLY),
            InferenceError::Authentication(_) => ModelReply::Fixed(MODEL_AUTHENTICATION_REPLY),
            InferenceError::Provider(context)
                if matches!(context.status, Some(400..=499)) && !context.blames_upstream() =>
            {
                ModelReply::Failed(FAILURE_REPLY)
            }
            InferenceError::Provider(_)
            | InferenceError::Transport(
                TransportFailure::Http { .. }
                | TransportFailure::Credential(ChatGptError::Request(_)),
            ) => ModelReply::Failed(MODEL_PROVIDER_REPLY),
            InferenceError::InvalidRequest(_)
            | InferenceError::Transport(
                TransportFailure::Body(_)
                | TransportFailure::Blocking(_)
                | TransportFailure::Encoding(_)
                | TransportFailure::Credential(_),
            )
            | InferenceError::Protocol(_)
            | InferenceError::Attachment(_)
            | InferenceError::Cancelled
            | InferenceError::OverBudget(_)
            | InferenceError::Unsaved(_) => ModelReply::Failed(FAILURE_REPLY),
        };
        Self::Model(kind, reply)
    }

    pub(crate) fn line(self, templates: &Templates) -> String {
        crate::transport::bound_outbound(match self {
            Self::Cancelled(
                CancelSource::User { .. } | CancelSource::Operator | CancelSource::Restart,
            ) => templates.stopped(),
            Self::Restarted(pick_up) => pick_up.line(),
            Self::Cancelled(CancelSource::Budget {
                limit: BudgetLimit::WallClock,
            }) => WALL_CLOCK_REPLY,
            Self::Model(_, ModelReply::Wait(delay)) => {
                let minutes = delay.as_secs().saturating_add(30) / 60;
                return format!(
                    "Stopped: the model provider told me to wait about {minutes} minutes, so I'm not going to keep you hanging. Ask again after that. Anything I already did was not undone."
                );
            }
            Self::Model(_, ModelReply::Fixed(reply)) => reply,
            Self::Model(_, ModelReply::Failed(default)) => templates.failed_or(default),
            Self::EmptyAnswer => EMPTY_ANSWER_REPLY,
            Self::MaxSteps => MAX_STEPS_REPLY,
            Self::SessionTask => SESSION_TASK_REPLY,
        })
    }
}

impl StopCause {
    pub(crate) fn notice(self) -> dekopon_agent::arrival::PreviousTurn {
        let reason = match self {
            Self::Cancelled(CancelSource::Budget {
                limit: BudgetLimit::WallClock,
            }) => return dekopon_agent::arrival::PreviousTurn::TimedOut,
            Self::Cancelled(source) => cancel_reason(source).to_owned(),
            Self::Restarted(_) => cancel_reason(CancelSource::Restart).to_owned(),
            Self::Model(kind, _) => format!("the model call failed ({})", kind.as_str()),
            Self::EmptyAnswer => "the model returned an empty answer".to_owned(),
            Self::MaxSteps => "it reached its step limit".to_owned(),
            Self::SessionTask => "the gateway lost its task".to_owned(),
        };
        dekopon_agent::arrival::PreviousTurn::Stopped { reason }
    }
}
