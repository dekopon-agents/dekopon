use std::time::Duration;

use dekopon_agent::{BudgetLimit, CancelSource, CancelVia};
use dekopon_model::error::{
    AuthError, AwsAuthError, FailureClass, InferenceError, InferenceErrorKind, ProtocolFailure,
    TransportFailure,
};
use dekopon_model_auth::chatgpt::ChatGptError;

use crate::transport::{PostFate, TransportError};

use crate::session::{
    EMPTY_ANSWER_REPLY, FAILURE_REPLY, MAX_STEPS_REPLY, MODEL_AUTHENTICATION_REPLY,
    MODEL_CONTEXT_TOO_LONG_REPLY, MODEL_DEADLINE_REPLY, MODEL_DECLINED_REPLY,
    MODEL_OUT_OF_CREDIT_REPLY, MODEL_PROVIDER_REPLY, MODEL_RATE_LIMITED_REPLY, PickUp,
    SESSION_TASK_REPLY, STOPPED_REPLY, WALL_CLOCK_REPLY,
};

mod adapter;
mod answer;
mod card;
mod chat;
mod cost;
mod delivery;
mod footer;
mod light;
mod line;
mod posts;
mod slack_answer;
mod template;
mod text;
mod trace;
mod turn;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use tests::{note_event, producer_events};

use crate::{
    config::{LivenessSettings, ProgressSurface},
    session::{SessionCancellation, TurnFile},
    transport::{
        ChatDriver, LivenessTarget, OutboundReply, ReplyTarget, StreamedText,
        slack::card::{CardStart, Steps},
    },
};
pub(crate) use adapter::ProgressAdapter;
use adapter::{CallLines, EVENT_QUEUE, Notes, ProgressCounters};
pub(crate) use answer::live_text;
use chat::Chat;
pub(crate) use chat::{CallFailure, bounded};
pub(crate) use cost::Tally;
pub(crate) use delivery::{Delivery, Words};
pub(crate) use footer::Footer;
pub(crate) use light::{ShownSign, SignInputs, WaitingSign};
pub(crate) use line::{CustomFooter, FooterFields, TurnTiming};
use std::sync::{Arc, atomic::Ordering};
use tokio::{
    sync::{oneshot, watch},
    task::JoinSet,
};
use tracing::Instrument as _;

pub(crate) use template::{
    FooterTemplate, FooterTemplates, TemplateSlot, TemplateView, takes_template,
};
pub(crate) use text::{ProgressDetail, ProgressText, retry_line};

pub(crate) fn step_count(steps: usize) -> Option<String> {
    match steps {
        0 => None,
        1 => Some("1 step".to_owned()),
        steps => Some(format!("{steps} steps")),
    }
}

pub(crate) enum HelperProgress {
    Started,
    Ended,
    Unfinished,
}

pub(crate) fn switch(to: &str, from: &str) -> String {
    format!("{to} (switched from {from})")
}

pub(crate) const UNDELIVERED_REPLY: &str = "I couldn't deliver my answer.";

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
}

fn protocol_reply(failure: &ProtocolFailure) -> &'static str {
    match failure {
        ProtocolFailure::RetryAfter { source, .. } => protocol_reply(source),
        ProtocolFailure::MissingTerminal => {
            "Stopped: I lost the connection to the model mid-answer. Not your fault. Try again. Anything I already did was not undone."
        }
        ProtocolFailure::Anthropic(_)
        | ProtocolFailure::Bedrock(_)
        | ProtocolFailure::EventStream(_)
        | ProtocolFailure::OpenRouter(_)
        | ProtocolFailure::Decode(_)
        | ProtocolFailure::BufferedTooLarge
        | ProtocolFailure::NoChoices
        | ProtocolFailure::UnexpectedContentType(_)
        | ProtocolFailure::IncompleteToolCall
        | ProtocolFailure::InvalidToolArguments { .. }
        | ProtocolFailure::StreamTooLarge
        | ProtocolFailure::InvalidEvent(_)
        | ProtocolFailure::ContinuationMismatch
        | ProtocolFailure::Utf8(_) => FAILURE_REPLY,
    }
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
            InferenceError::Authentication(AuthError::Aws(AwsAuthError::Refused(reason))) => {
                ModelReply::Fixed(reason.advice())
            }
            InferenceError::Authentication(AuthError::Aws(cause @ AwsAuthError::Broker(_))) => {
                ModelReply::Fixed(if cause.is_temporary() {
                    "Stopped: I couldn't get a signature from the broker. Try again in a few minutes. Anything I already did was not undone."
                } else {
                    "Stopped: the broker couldn't sign my model request. Ask the operator to check the broker connection and permissions."
                })
            }
            InferenceError::Authentication(_) => ModelReply::Fixed(MODEL_AUTHENTICATION_REPLY),
            InferenceError::Provider(context)
                if matches!(context.status, Some(400..=499)) && !context.blames_upstream() =>
            {
                ModelReply::Fixed(FAILURE_REPLY)
            }
            InferenceError::Provider(_)
            | InferenceError::Transport(
                TransportFailure::Http { .. }
                | TransportFailure::Credential(ChatGptError::Request(_)),
            ) => ModelReply::Fixed(MODEL_PROVIDER_REPLY),
            InferenceError::Protocol(failure) => ModelReply::Fixed(protocol_reply(failure)),
            InferenceError::InvalidRequest(_)
            | InferenceError::Transport(
                TransportFailure::Body(_)
                | TransportFailure::Blocking(_)
                | TransportFailure::Encoding(_)
                | TransportFailure::Credential(_),
            )
            | InferenceError::Attachment(_)
            | InferenceError::Cancelled
            | InferenceError::OverBudget(_)
            | InferenceError::Unsaved(_) => ModelReply::Fixed(FAILURE_REPLY),
        };
        Self::Model(kind, reply)
    }

    pub(crate) fn line(self) -> String {
        crate::transport::bound_outbound(match self {
            Self::Cancelled(
                CancelSource::User { .. } | CancelSource::Operator | CancelSource::Restart,
            ) => STOPPED_REPLY,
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
#[derive(Debug)]
pub(crate) enum Terminal {
    Answered(OutboundReply),
    Question(Box<crate::transport::slack::question::Pending>),
    Failed(String),
    Stopped(StopCause),
    Silent,
}

impl Terminal {
    async fn save_stop(&self, chat: &Chat) -> bool {
        // A native Stop leaves no message for catch-up to read after a restart.
        if let Self::Stopped(StopCause::Cancelled(CancelSource::User {
            via: CancelVia::NativeStop,
        })) = self
        {
            return chat.inputs.turn.prevent_pickup(chat.accepted_text()).await;
        }
        true
    }

    fn failure(&self) -> Option<String> {
        match self {
            Self::Failed(line) => Some(line.clone()),
            Self::Stopped(
                StopCause::Cancelled(CancelSource::User { .. }) | StopCause::Restarted(_),
            )
            | Self::Answered(_)
            | Self::Question(_)
            | Self::Silent => None,
            Self::Stopped(cause) => Some(cause.line()),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Visibility {
    Normal,
    Quiet,
    FollowActivity,
    FollowWork,
    QuietFollowWork,
    FollowCard,
    QuietFollowCard,
}

impl Visibility {
    fn defers_activity(self) -> bool {
        match self {
            Self::FollowActivity
            | Self::FollowWork
            | Self::QuietFollowWork
            | Self::FollowCard
            | Self::QuietFollowCard => true,
            Self::Normal | Self::Quiet => false,
        }
    }

    fn card_start(self) -> Option<CardStart> {
        match self {
            Self::Normal => Some(CardStart::Step),
            Self::FollowWork => Some(CardStart::Work),
            Self::FollowCard | Self::QuietFollowCard => Some(CardStart::Note),
            Self::Quiet | Self::FollowActivity | Self::QuietFollowWork => None,
        }
    }

    fn keeps_partial_on_silent(self) -> bool {
        match self {
            Self::Normal => true,
            Self::Quiet
            | Self::FollowActivity
            | Self::FollowWork
            | Self::QuietFollowWork
            | Self::FollowCard
            | Self::QuietFollowCard => false,
        }
    }

    fn final_delivery(self, terminal: Terminal) -> Terminal {
        match (self, terminal) {
            // Only a turn that a person wrote into has this line.
            (_, terminal @ Terminal::Stopped(StopCause::Restarted(_))) => terminal,
            (
                Self::Quiet | Self::QuietFollowWork | Self::QuietFollowCard,
                Terminal::Failed(_) | Terminal::Stopped(_),
            ) => Terminal::Silent,
            (
                Self::Quiet
                | Self::Normal
                | Self::FollowActivity
                | Self::FollowWork
                | Self::QuietFollowWork
                | Self::FollowCard
                | Self::QuietFollowCard,
                terminal @ (Terminal::Answered(_) | Terminal::Question(_) | Terminal::Silent),
            )
            | (
                Self::Normal | Self::FollowActivity | Self::FollowWork | Self::FollowCard,
                terminal @ (Terminal::Failed(_) | Terminal::Stopped(_)),
            ) => terminal,
        }
    }
}
enum Reminder {
    Absent,
    Note(String),
    Line(String),
    Unposted(String),
}
pub(crate) struct ProgressInputs {
    pub driver: Arc<dyn ChatDriver>,
    pub target: Option<LivenessTarget>,
    pub reply: ReplyTarget,
    pub transport: String,
    pub detail: ProgressDetail,
    pub settings: LivenessSettings,
    pub cancellation: SessionCancellation,
    pub max_duration: Option<Duration>,
    pub visibility: Visibility,
    pub sign: Option<WaitingSign>,
    pub turn: Arc<TurnFile>,
}

pub(crate) struct ProgressPolicy {
    chat: Arc<Chat>,
    terminal: Option<oneshot::Sender<Terminal>>,
    worker: JoinSet<Delivery>,
}
impl ProgressPolicy {
    pub(crate) fn start(inputs: ProgressInputs) -> (Self, Arc<ProgressAdapter>) {
        let notes = match inputs.settings.progress {
            _ if inputs.target.is_none() => Notes::Hidden,
            ProgressSurface::Card
                if inputs.detail != ProgressDetail::Off
                    && inputs.driver.slack().is_some()
                    && let Some(start) = inputs.visibility.card_start() =>
            {
                Notes::Card(
                    watch::channel(Steps::new(inputs.detail, start, inputs.turn.resumes())).0,
                )
            }
            ProgressSurface::Card => Notes::Hidden,
            ProgressSurface::Off if inputs.driver.slack().is_some() => {
                Notes::Plan(watch::channel(None).0)
            }
            ProgressSurface::Off if inputs.driver.status_text().is_some() => Notes::Line,
            ProgressSurface::Off => Notes::Hidden,
        };
        let live_answer = answer::writes_live_answer(
            inputs.driver.as_ref(),
            inputs.settings,
            inputs.target.as_ref(),
            &inputs.reply,
        );

        let counters = Arc::new(ProgressCounters {
            notes,
            live_answer,
            session_renewal: inputs.driver.session_status_renewal(),
            ..ProgressCounters::default()
        });
        let (events_tx, events_rx) =
            dekopon_concurrency::Queue::refusing("progress.events", EVENT_QUEUE);
        let card = inputs
            .driver
            .stream()
            .filter(|_| inputs.settings.stream && inputs.target.is_some())
            .and_then(|stream| stream.live_card(inputs.detail));
        let (text_tx, text_rx) = watch::channel(StreamedText {
            card,
            ..StreamedText::default()
        });
        let (terminal_tx, terminal_rx) = oneshot::channel();

        let adapter = Arc::new(ProgressAdapter::new(
            inputs.transport.clone(),
            CallLines {
                driver: Arc::clone(&inputs.driver),
                reply: inputs.reply.clone(),
                trace: dekopon_agent::session_trace_parent().trace(),
            },
            events_tx,
            text_tx,
            Arc::clone(&counters),
        ));

        let mut chat = Chat::new(inputs, counters);
        let sign = chat.inputs.sign.take();
        let chat = Arc::new(chat);
        let mut worker = JoinSet::new();
        let turn = Arc::clone(&chat);
        let tally = Arc::clone(&adapter.tally);
        worker.spawn(
            async move {
                let delivered =
                    turn::run(&turn, &tally, events_rx, text_rx, terminal_rx, sign).await;
                turn.calls.record_skips();
                delivered
            }
            .in_current_span(),
        );
        (
            Self {
                chat,
                terminal: Some(terminal_tx),
                worker,
            },
            adapter,
        )
    }
    pub(crate) fn remind(&self, note: &str) {
        *self.chat.reminder.lock() = Reminder::Note(note.to_owned());
    }

    pub(crate) fn fails_with(&self, line: &str) -> Terminal {
        *self.chat.reminder.lock() = Reminder::Line(line.to_owned());
        Terminal::Failed(line.to_owned())
    }

    pub(crate) fn take_unposted_reminder(&self) -> Option<String> {
        match std::mem::replace(&mut *self.chat.reminder.lock(), Reminder::Absent) {
            Reminder::Unposted(text) => Some(text),
            Reminder::Absent | Reminder::Note(_) | Reminder::Line(_) => None,
        }
    }

    pub(crate) fn model_answered(&self) -> bool {
        self.chat.counters.answered.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn observe_seal(&self) -> impl Fn() -> bool + use<> {
        let chat = Arc::clone(&self.chat);
        move || !chat.running()
    }

    pub(crate) fn seal(&self) {
        self.chat.seal();
    }
    pub(crate) async fn terminal(&mut self, terminal: Terminal) -> Delivery {
        let Some(sender) = self.terminal.take() else {
            return Delivery::words(Words::Unsaid);
        };
        self.seal();
        drop(sender.send(terminal));
        match dekopon_concurrency::wait("progress.terminal", self.worker.join_next()).await {
            Some(Ok(delivery)) => delivery,
            failed => {
                let class = failed
                    .and_then(Result::err)
                    .map(|error| dekopon_core::TaskOutcome::from_join_error(error).category());
                tracing::debug!(
                    name: "gateway.progress.worker.failed",
                    class,
                    "gateway.progress.worker.failed"
                );
                Delivery::unconfirmed("progress-worker", "progress-worker".to_owned())
            }
        }
    }
    pub(crate) fn restart_line(&self) -> Option<PickUp> {
        self.chat.inputs.turn.restart_line()
    }

    pub(crate) fn restarted(&self) -> Terminal {
        self.chat.restarted()
    }

    pub(crate) fn shown_answer(&self) -> Option<String> {
        self.chat.accepted.lock().clone()
    }

    pub(crate) fn accepted_text(&self) -> Option<String> {
        self.chat.accepted_text()
    }
}

impl Chat {
    fn accepted_text(&self) -> Option<String> {
        let answer = self.accepted.lock().clone();
        match (self.posted_text(), answer) {
            (Some(posts), Some(answer)) => Some(format!("{posts}\n\n{answer}")),
            (posts, answer) => posts.or(answer),
        }
    }
}

impl Drop for ProgressPolicy {
    fn drop(&mut self) {
        self.seal();
        if self.terminal.is_none() && !self.worker.is_empty() {
            tracing::debug!(
                name: "gateway.progress.terminal.unobserved",
                "gateway.progress.terminal.unobserved"
            );
        }
        if !self.chat.inputs.turn.shutting_down() {
            self.worker.detach_all();
        }
    }
}
