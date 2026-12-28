use std::{
    collections::{HashSet, VecDeque},
    fmt,
    ops::Range,
    sync::Arc,
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use dekopon_agent::attachment::{AttachmentLimit, GeneratedImage, Holding};
use dekopon_agent::receipt::ReadReceipt;
use dekopon_agent::wake::WakeId;
use dekopon_broker_protocol::{ChatTransportKind, Conversation, ConversationKind, Trigger};
use dekopon_core::{AttestedSubject, Backoff, Subject, TraceId};
use dekopon_model::ModelText;
use dekopon_telemetry::egress::{Timeout, client_builder};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    asset::{AssetSourceRef, PendingAsset},
    progress::ProgressText,
    wake::{Owed, WakeOrigin},
};
use futures_util::future::BoxFuture;
use thiserror::Error;

pub(crate) mod catchup;
pub(crate) mod check;
pub(crate) mod deadline;
pub(crate) mod discord;
pub(crate) mod fauxlack;
pub(crate) mod github;
mod hydration;
pub(crate) mod limits;
pub(crate) mod marks;
pub(crate) mod recovery;
pub(crate) mod slack;
pub(crate) mod telegram;
pub(crate) mod webhook;
pub(crate) mod whatsapp;

pub(crate) use limits::shared::{MAX_INBOUND_TEXT_BYTES, MAX_OUTBOUND_TEXT_BYTES};

const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(60);
const BASE_RECONNECT_DELAY: Duration = Duration::from_millis(500);
const RECONNECT_JITTER_MS: u64 = 250;

#[derive(Clone, Debug)]
pub(crate) struct InboundMessage {
    pub transport: String,
    pub transport_kind: ChatTransportKind,
    pub subject: AttestedSubject,
    pub conversation: Conversation,
    pub message_id: MessageId,
    pub text: String,
    pub control_text: Option<String>,
    pub request_name: Option<String>,
    pub slack_private_follow: bool,
    pub slack_room_text: Option<SlackRoomText>,
    pub trigger_instructions: Option<slack::SlackTrigger>,
    pub assets: Vec<PendingAsset>,
    pub asset_overflow: bool,
    pub input_refusal: Option<InputRefusal>,
    pub addressed: Option<bool>,
    pub mentions_only_others: bool,
    pub thread_continuation: Option<ThreadContinuation>,
    pub reply: ReplyTarget,
    pub liveness: Option<LivenessTarget>,
    pub receive_span: tracing::Span,
    pub received_at: tokio::time::Instant,
    pub arrival: Option<Arrival>,
    pub tracking: crate::message_status::Tracking,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Arrival {
    sent: SystemTime,
    pub(crate) took: Duration,
}

impl Arrival {
    pub(crate) fn new(sent_since_epoch: Duration, received: tokio::time::Instant) -> Option<Self> {
        let sent = SystemTime::UNIX_EPOCH.checked_add(sent_since_epoch)?;
        let received = SystemTime::now().checked_sub(received.elapsed())?;
        Some(Self {
            sent,
            took: received.duration_since(sent).unwrap_or_default(),
        })
    }

    pub(crate) fn elapsed(&self) -> Duration {
        self.sent.elapsed().unwrap_or_default()
    }
}

#[derive(Clone, Debug)]
pub(crate) enum SlackRoomText {
    Authored(String),
    WithPreview(String),
}

impl SlackRoomText {
    pub(crate) fn authored(&self) -> &str {
        match self {
            Self::Authored(text) | Self::WithPreview(text) => text,
        }
    }
}

impl InboundMessage {
    pub(crate) fn reaction_agent(&self) -> Option<&dekopon_core::AgentId> {
        match &self.trigger_instructions {
            Some(slack::SlackTrigger::ThumbsUp(agent)) => Some(agent),
            Some(slack::SlackTrigger::Message(_)) | None => None,
        }
    }

    pub(crate) fn discord_id(&self) -> Option<u64> {
        if self.transport_kind != ChatTransportKind::Discord {
            return None;
        }
        let id = match self.message_id.resumed() {
            Some(resumed) => resumed.origin.delivery(),
            None => self.message_id.native_id(),
        };
        discord::snowflake(id?)
    }

    // A job's report arrives when the job ends, but a stop goes by when its work was asked for.
    pub(crate) fn asked_at(&self) -> tokio::time::Instant {
        use crate::session::JobOrigin;
        match &self.message_id {
            MessageId::Job {
                origin: JobOrigin::Live { asked_at, .. },
                ..
            }
            | MessageId::Subagent {
                origin: JobOrigin::Live { asked_at, .. },
                ..
            } => *asked_at,
            MessageId::Job {
                origin: JobOrigin::Restored,
                ..
            }
            | MessageId::Subagent {
                origin: JobOrigin::Restored,
                ..
            }
            | MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Github(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Wake { .. }
            | MessageId::Resumed(_) => self.received_at,
        }
    }

    pub(crate) fn replace_words(&mut self, text: String) {
        if let Some(room_text) = &mut self.slack_room_text {
            *room_text = SlackRoomText::Authored(text.clone());
        }
        self.text = text;
    }

    pub(crate) fn slack_authored(&self) -> Option<&str> {
        self.slack_room_text.as_ref().map(SlackRoomText::authored)
    }

    pub(crate) fn is_slack_group_dm(&self) -> bool {
        self.transport_kind == ChatTransportKind::Slack
            && self.conversation.kind
                == dekopon_broker_protocol::ConversationKind::GroupDirectMessage
    }

    pub(crate) fn opens_slack_thread(&self) -> bool {
        self.transport_kind == ChatTransportKind::Slack
            && matches!(&self.message_id, MessageId::Native(id)
                if self.conversation.thread.as_ref() == Some(id))
            && match self.conversation.kind {
                ConversationKind::DirectMessage => true,
                ConversationKind::Channel => self.addressed == Some(true),
                ConversationKind::Thread | ConversationKind::GroupDirectMessage => false,
            }
    }

    pub(crate) fn is_slack_room(&self) -> bool {
        self.is_slack_group_dm() || self.slack_private_follow
    }

    // A button's answer, a reminder or a job's notice carries no claim, but its thread can have one.
    pub(crate) fn thread_claim(&self) -> Option<ThreadClaim> {
        if let Some(continuation) = &self.thread_continuation {
            return Some(continuation.claim.clone());
        }
        let threaded = match self.conversation.kind {
            ConversationKind::Channel | ConversationKind::Thread => true,
            ConversationKind::DirectMessage | ConversationKind::GroupDirectMessage => false,
        };
        (threaded && self.transport_kind == ChatTransportKind::Slack).then_some(())?;
        Some(ThreadClaim::Slack {
            team_id: self.conversation.container.clone()?,
            channel_id: self.conversation.id.clone(),
            thread_ts: self.conversation.thread.clone()?,
            user_id: self.subject.name().id().to_owned(),
        })
    }

    pub(crate) fn control_text(&self) -> &str {
        self.control_text.as_deref().unwrap_or(&self.text)
    }

    pub(crate) fn absorb(&mut self, late: Self) {
        let control = bound_inbound(&format!("{}\n{}", self.control_text(), late.control_text()));
        self.text = bound_inbound(&format!("{}\n{}", self.text, late.text));
        self.control_text = Some(control);
        if let Some(SlackRoomText::Authored(text)) = &mut self.slack_room_text {
            self.slack_room_text = Some(SlackRoomText::WithPreview(std::mem::take(text)));
        }
        self.assets.extend(late.assets);
    }

    pub(crate) fn refusal(&self) -> Option<InputRefusal> {
        self.input_refusal.or_else(|| {
            (self.asset_overflow || self.assets.len() > limits::shared::MAX_ASSETS_PER_MESSAGE)
                .then_some(InputRefusal::TooMuch)
        })
    }

    pub(crate) fn unheld(&self) {
        self.receive_span
            .record("drop.reason", "late-forward-unheld");
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MediaRefusal {
    Gone,
    Signature,
    Download { status: u16 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum InputRefusal {
    Unsupported,
    TooMuch,
}

impl InputRefusal {
    pub(crate) const fn reason(self) -> &'static str {
        match self {
            Self::Unsupported => "unsupported-message",
            Self::TooMuch => "input-limit",
        }
    }

    pub(crate) const fn reply(self) -> &'static str {
        match self {
            Self::Unsupported => {
                "Please resend as text, a voice note or other audio, a video, a PNG, JPEG, WebP, HEIC or HEIF image, a sticker, a location, a contact card, or a PDF, DOC, DOCX, XLSX, PPTX, RTF, CSV or TXT file."
            }
            Self::TooMuch => {
                "That's more than I can take in one go: too many files or messages, or too much text. Send a smaller piece."
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct QuestionAnswer {
    pub id: String,
    pub repeat_once: Option<[u8; 32]>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum MessageId {
    Native(String),
    QuestionAnswer(QuestionAnswer),
    Github(Box<dekopon_core::github::GithubBatch>),
    Follow(String, u64),
    // Nobody has decided yet whether the agent listens to this one.
    Untagged(String),
    Wake {
        id: WakeId,
        notice: String,
        origin: WakeOrigin,
        owed: Owed,
        turn: crate::wake::WakeTurn,
        due: std::time::SystemTime,
    },
    Job {
        origin: crate::session::JobOrigin,
        receipt: Option<crate::jobs::JobNotice>,
        id: dekopon_process::JobId,
        agent: dekopon_core::AgentId,
        ended: std::time::SystemTime,
        withdrawn: dekopon_process::CancelSignal,
        owed: Owed,
    },
    Subagent {
        origin: crate::session::JobOrigin,
        asker: dekopon_process::SubagentId,
        agent: dekopon_core::AgentId,
        asked: std::time::SystemTime,
        ended: dekopon_process::CancelSignal,
        receipt: Option<ReadReceipt>,
    },
    Resumed(Box<crate::session::Resumed>),
}

// A moved room's journal is sorted by this id, among Slack's `seconds.micros` ones.
fn unposted_room_id(at: std::time::SystemTime, source: std::fmt::Arguments<'_>) -> String {
    let at = at.duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    format!("{}.{:06}-{source}", at.as_secs(), at.subsec_micros())
}

impl MessageId {
    pub(crate) fn question_answer(id: String, repeat_once: Option<[u8; 32]>) -> Self {
        Self::QuestionAnswer(QuestionAnswer { id, repeat_once })
    }

    pub(crate) fn withdrawn(&self) -> bool {
        match self {
            Self::Subagent { ended, .. } => ended.is_cancelled(),
            Self::Job { withdrawn, .. } => withdrawn.is_cancelled(),
            Self::Wake { turn, .. } => turn.is_cancelled(),
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Resumed(_) => false,
        }
    }

    pub(crate) fn resumed(&self) -> Option<&crate::session::Resumed> {
        match self {
            Self::Resumed(resumed) => Some(resumed),
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Wake { .. }
            | Self::Job { .. }
            | Self::Subagent { .. } => None,
        }
    }

    pub(crate) fn is_followed_line(&self) -> bool {
        match self {
            Self::Follow(..) => true,
            Self::Resumed(resumed) => resumed.is_followed_line(),
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Untagged(_)
            | Self::Wake { .. }
            | Self::Job { .. }
            | Self::Subagent { .. } => false,
        }
    }

    pub(crate) fn starts_its_turn(&self) -> bool {
        match self {
            Self::Wake { turn, .. } => turn.starts(),
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Job { .. }
            | Self::Subagent { .. }
            | Self::Resumed(_) => !self.withdrawn(),
        }
    }

    pub(crate) fn receipt(&self) -> Option<ReadReceipt> {
        match self {
            Self::Subagent { receipt, .. } => receipt.clone(),
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Wake { .. }
            | Self::Job { .. }
            | Self::Resumed(_) => None,
        }
    }

    // Nobody posted the words of these, so an answer has no message of its own to go under.
    pub(crate) const fn is_from_job(&self) -> bool {
        match self {
            Self::Job { .. } | Self::Subagent { .. } | Self::Resumed(_) => true,
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Wake { .. } => false,
        }
    }

    pub(crate) fn job_invitation(&self) -> Option<(&str, u64)> {
        use crate::session::JobOrigin;
        match self {
            Self::Job {
                origin: JobOrigin::Live { cause, .. },
                ..
            }
            | Self::Subagent {
                origin: JobOrigin::Live { cause, .. },
                ..
            } => cause.invitation(),
            Self::Resumed(resumed) => resumed.origin.invitation(),
            Self::Job {
                origin: JobOrigin::Restored,
                ..
            }
            | Self::Subagent {
                origin: JobOrigin::Restored,
                ..
            }
            | Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Wake { .. } => None,
        }
    }

    pub(crate) fn room_id(&self) -> Option<String> {
        match self {
            Self::Native(id)
            | Self::QuestionAnswer(QuestionAnswer { id, .. })
            | Self::Follow(id, _)
            | Self::Untagged(id) => Some(id.clone()),
            Self::Subagent { asker, asked, .. } => Some(unposted_room_id(
                *asked,
                format_args!("job-{}", asker.job()),
            )),
            Self::Job { id, ended, .. } => Some(unposted_room_id(*ended, format_args!("job-{id}"))),
            Self::Wake { id, due, .. } => Some(unposted_room_id(*due, format_args!("wake-{id}"))),
            Self::Resumed(resumed) => Some(unposted_room_id(resumed.at, format_args!("resumed"))),
            Self::Github(_) => None,
        }
    }

    pub(crate) fn native_id(&self) -> Option<&str> {
        match self {
            Self::Native(id)
            | Self::QuestionAnswer(QuestionAnswer { id, .. })
            | Self::Follow(id, _)
            | Self::Untagged(id) => Some(id),
            Self::Github(_)
            | Self::Wake { .. }
            | Self::Job { .. }
            | Self::Subagent { .. }
            | Self::Resumed(_) => None,
        }
    }

    pub(crate) fn reminder(&self) -> Option<&str> {
        match self {
            Self::Wake {
                notice,
                origin:
                    WakeOrigin::Scheduled
                    | WakeOrigin::Subscription(_)
                    | WakeOrigin::Repeat(None | Some(crate::store::CheckState::Failed)),
                ..
            } => Some(notice),
            Self::Wake {
                origin:
                    WakeOrigin::Repeat(Some(crate::store::CheckState::Ready)) | WakeOrigin::Digest(_),
                ..
            }
            | Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Subagent { .. }
            | Self::Job { .. }
            | Self::Resumed(_) => None,
        }
    }

    pub(crate) const fn is_reoffered(&self) -> bool {
        match self {
            Self::Wake { .. } | Self::Job { .. } => true,
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Subagent { .. }
            | Self::Resumed(_) => false,
        }
    }

    pub(crate) const fn owed(&self) -> Option<&Owed> {
        match self {
            Self::Wake { owed, .. } | Self::Job { owed, .. } => Some(owed),
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Subagent { .. }
            | Self::Resumed(_) => None,
        }
    }

    pub(crate) const fn wake_id(&self) -> Option<WakeId> {
        match self {
            Self::Wake { id, .. } => Some(*id),
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Subagent { .. }
            | Self::Job { .. }
            | Self::Resumed(_) => None,
        }
    }

    pub(crate) const fn subscription_turn(&self) -> Option<(WakeId, &crate::wake::WakeTurn)> {
        match self {
            Self::Wake {
                id,
                origin: WakeOrigin::Subscription(_),
                owed: Owed::Turn,
                turn,
                ..
            } => Some((*id, turn)),
            Self::Wake { .. }
            | Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Subagent { .. }
            | Self::Job { .. }
            | Self::Resumed(_) => None,
        }
    }

    pub(crate) const fn wake_origin(&self) -> Option<&WakeOrigin> {
        match self {
            Self::Wake { origin, .. } => Some(origin),
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Github(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Subagent { .. }
            | Self::Job { .. }
            | Self::Resumed(_) => None,
        }
    }

    pub(crate) const fn trigger(&self) -> Trigger {
        match self {
            Self::Native(_)
            | Self::QuestionAnswer(_)
            | Self::Follow(..)
            | Self::Untagged(_)
            | Self::Github(_)
            | Self::Resumed(_) => Trigger::Message,
            Self::Wake {
                origin: WakeOrigin::Digest(_),
                ..
            } => Trigger::Probe,
            Self::Wake {
                origin: WakeOrigin::Scheduled | WakeOrigin::Repeat(_) | WakeOrigin::Subscription(_),
                ..
            } => Trigger::Wake,
            Self::Job { .. } | Self::Subagent { .. } => Trigger::Job,
        }
    }
}

impl fmt::Display for MessageId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Native(id)
            | Self::QuestionAnswer(QuestionAnswer { id, .. })
            | Self::Follow(id, _)
            | Self::Untagged(id) => formatter.write_str(id),
            Self::Github(batch) => formatter.write_str(batch.lead().delivery.as_str()),
            Self::Wake { id, .. } => write!(formatter, "wake-{id}"),
            Self::Job { id, .. } => write!(formatter, "job-{id}"),
            Self::Subagent { asker, .. } => write!(formatter, "job-{asker}-question"),
            Self::Resumed(resumed) => match resumed.origin.delivery() {
                Some(id) => write!(formatter, "resumed-{id}"),
                None => formatter.write_str("resumed"),
            },
        }
    }
}

pub(crate) fn receive_span(kind: ChatTransportKind) -> tracing::Span {
    tracing::info_span!(
        "transport.receive",
        transport.kind = %kind,
        subject = tracing::field::Empty,
        message.id = tracing::field::Empty,
        drop.reason = tracing::field::Empty,
        mention.roles = tracing::field::Empty,
        conversation.kind = tracing::field::Empty,
        conversation.container = tracing::field::Empty,
        conversation.id = tracing::field::Empty,
        conversation.thread = tracing::field::Empty,
        slack.connection.first_envelope_unix_ms = tracing::field::Empty,
        slack.retry_attempt = tracing::field::Empty,
        slack.retry_reason = tracing::field::Empty,
        slack.event.subtype = tracing::field::Empty,
        slack.attachments.count = tracing::field::Empty,
        slack.attachments.msg_unfurl = tracing::field::Empty,
        slack.attachments.is_share_present = tracing::field::Empty,
        slack.attachments.quotes_message = tracing::field::Empty,
        whatsapp.message.type = tracing::field::Empty,
        whatsapp.message.declared_mime = tracing::field::Empty,
        whatsapp.message.disposition_reason = tracing::field::Empty,
    )
}

pub(crate) fn record_conversation(span: &tracing::Span, conversation: &Conversation) {
    span.record("conversation.kind", conversation.kind.as_str());
    span.record("conversation.id", conversation.id.as_str());
    if let Some(container) = &conversation.container {
        span.record("conversation.container", container.as_str());
    }
    if let Some(thread) = &conversation.thread {
        span.record("conversation.thread", thread.as_str());
    }
}

#[derive(Debug)]
pub(crate) enum TransportEvent {
    Connected {
        name: String,
        identity: TransportIdentity,
    },
    Message(Box<InboundMessage>),
    Catchup {
        transport: String,
        chat: marks::ChatKey,
        opened: tokio::time::Instant,
        lines: Vec<InboundMessage>,
    },
    LateForward(Box<InboundMessage>),
    Delivery(Box<InboundMessage>, github::AdmissionTicket),
    CancelRequested(CancelRequest),
    Question(Box<slack::question::Press>),
    FollowLeave {
        subject: Box<AttestedSubject>,
        transport: String,
        conversation: Conversation,
        invitation: Option<u64>,
        received_at: tokio::time::Instant,
        received: tracing::Span,
    },
}

impl TransportEvent {
    pub(crate) fn message_span(&self) -> tracing::Span {
        match self {
            Self::Message(message) | Self::LateForward(message) | Self::Delivery(message, _) => {
                message.receive_span.clone()
            }
            Self::Connected { .. }
            | Self::Catchup { .. }
            | Self::CancelRequested(_)
            | Self::Question(_)
            | Self::FollowLeave { .. } => tracing::Span::none(),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum OwnerStop {
    All,
    Through(std::time::Instant),
    DiscordThrough { at: std::time::Instant, id: u64 },
    ExplicitThrough(std::time::Instant),
}

impl OwnerStop {
    pub(crate) fn through_message(message: &InboundMessage) -> Self {
        let at = message.received_at.into_std();
        if message.tracking.missed().is_some()
            && let Some(id) = message.discord_id()
        {
            Self::DiscordThrough { at, id }
        } else {
            Self::Through(at)
        }
    }

    pub(crate) fn includes(self, asked: std::time::Instant, followed: bool) -> bool {
        match self {
            Self::All => true,
            Self::Through(cutoff) | Self::DiscordThrough { at: cutoff, .. } => asked <= cutoff,
            Self::ExplicitThrough(cutoff) => !followed && asked <= cutoff,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CancelRequest {
    pub transport: String,
    pub place: StopPlace,
    pub subject: String,
    pub via: dekopon_agent::CancelVia,
}

impl CancelRequest {
    pub(crate) fn of(message: &InboundMessage) -> Self {
        Self {
            transport: message.transport.clone(),
            place: StopPlace::Conversation(message.conversation.clone()),
            subject: message.subject.name().canonical(),
            via: dekopon_agent::CancelVia::StopReply,
        }
    }

    pub(crate) fn is_from(&self, subject: &Subject, conversation: &Conversation) -> bool {
        self.subject == subject.canonical() && self.place.is(conversation)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum StopPlace {
    Conversation(Conversation),
    // A chat service's own control names only the key, which that service never gives twice.
    Key(String),
    Stream {
        key: String,
        through: std::time::Instant,
    },
    DirectMessages {
        container: Option<String>,
        id: String,
    },
}

impl StopPlace {
    pub(crate) fn is(&self, conversation: &Conversation) -> bool {
        match self {
            Self::Conversation(place) => same_conversation(place, conversation),
            Self::Key(key) | Self::Stream { key, .. } => *key == conversation.key(),
            Self::DirectMessages { container, id } => {
                conversation.kind == ConversationKind::DirectMessage
                    && *container == conversation.container
                    && *id == conversation.id
            }
        }
    }
}

// The message that opens a thread names it but is still in the channel, so its kind differs from
// its replies'.
pub(crate) fn same_conversation(left: &Conversation, right: &Conversation) -> bool {
    let threaded = |kind| match kind {
        ConversationKind::Channel | ConversationKind::Thread => true,
        ConversationKind::DirectMessage | ConversationKind::GroupDirectMessage => false,
    };
    left.container == right.container
        && left.id == right.id
        && left.thread == right.thread
        && (left.kind == right.kind
            || (left.thread.is_some() && threaded(left.kind) && threaded(right.kind)))
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub(crate) enum ThreadClaim {
    Slack {
        team_id: String,
        channel_id: String,
        thread_ts: String,
        user_id: String,
    },
}

impl ThreadClaim {
    pub(crate) fn normalized(&self) -> Self {
        match self {
            Self::Slack {
                team_id,
                channel_id,
                thread_ts,
                user_id,
            } => Self::Slack {
                team_id: team_id.to_ascii_lowercase(),
                channel_id: channel_id.to_ascii_lowercase(),
                thread_ts: thread_ts.clone(),
                user_id: user_id.to_ascii_lowercase(),
            },
        }
    }

    pub(crate) fn conversation(&self) -> dekopon_broker_protocol::Conversation {
        match self {
            Self::Slack {
                team_id,
                channel_id,
                thread_ts,
                ..
            } => dekopon_broker_protocol::Conversation {
                kind: dekopon_broker_protocol::ConversationKind::Thread,
                container: Some(team_id.to_ascii_lowercase()),
                id: channel_id.to_ascii_lowercase(),
                thread: Some(thread_ts.clone()),
            },
        }
    }

    pub(crate) fn subject(&self) -> Option<dekopon_core::Subject> {
        match self {
            Self::Slack {
                team_id, user_id, ..
            } => dekopon_core::Subject::new(dekopon_core::SubjectKind::SlackUser, team_id, user_id)
                .ok(),
        }
    }

    pub(crate) fn same_thread(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Slack {
                    team_id,
                    channel_id,
                    thread_ts,
                    ..
                },
                Self::Slack {
                    team_id: other_team,
                    channel_id: other_channel,
                    thread_ts: other_thread,
                    ..
                },
            ) => {
                team_id.eq_ignore_ascii_case(other_team)
                    && channel_id.eq_ignore_ascii_case(other_channel)
                    && thread_ts == other_thread
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ThreadContinuation {
    pub claim: ThreadClaim,
    pub inherited: bool,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
pub(crate) enum LivenessTarget {
    Fauxlack {
        server: String,
        container: String,
        thread: Option<String>,
        asked: String,
    },
    Slack {
        channel_id: String,
        thread_ts: String,
        message_ts: String,
        initiator_user_id: String,
        initiator_team_id: String,
        conversation_id: String,
    },
    Discord {
        channel_id: String,
        message_id: String,
        conversation_id: String,
    },
    Telegram {
        chat_id: i64,
        message_thread_id: Option<i64>,
        message_id: i64,
    },
    WhatsApp {
        recipient: String,
        inbound_message_id: String,
    },
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct MessageRef {
    pub target: LivenessTarget,
    pub id: String,
}

#[derive(Debug, Default)]
pub(crate) struct StreamedText {
    pub elapsed: Duration,
    pub card: Option<discord::LiveCard>,
    pub generation: u64,
    pub text: ModelText,
    pub truncated: bool,
}

impl StreamedText {
    pub(crate) fn restart(&mut self) {
        self.text = ModelText::default();
        self.generation += 1;
        if let Some(card) = &mut self.card {
            card.clear_tail();
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.text.is_empty() && self.card.is_none()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Status {
    Working,
    Idle,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ProgressLimits {
    pub max_chars: usize,
    pub min_edit_interval: Duration,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StreamLimits {
    pub min_interval: Duration,
    pub max_chars: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum AckToken {
    Discord {
        interaction_id: String,
        interaction_token: String,
    },
    Telegram {
        callback_query_id: String,
    },
    Slack {
        envelope_id: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CancelPress {
    pub target: LivenessTarget,
    pub subject: String,
    pub ack: AckToken,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub(crate) enum ReplyTarget {
    Fauxlack {
        server: String,
        container: String,
        thread: Option<String>,
        asked: String,
    },
    Slack {
        channel: String,
        thread_ts: Option<String>,
    },
    Discord {
        channel_id: String,
        reply_to: Option<String>,
    },
    Telegram {
        chat_id: i64,
        reply_to: Option<i64>,
        message_thread_id: Option<i64>,
    },
    WhatsApp {
        recipient: String,
    },
    GithubTrace,
    Check,
}

impl ReplyTarget {
    pub(crate) const fn service(&self) -> &'static str {
        match self {
            Self::Fauxlack { .. } => "Fauxlack",
            Self::Slack { .. } => "Slack",
            Self::Discord { .. } => "Discord",
            Self::Telegram { .. } => "Telegram",
            Self::WhatsApp { .. } => "WhatsApp",
            Self::GithubTrace => "GitHub",
            Self::Check => "the check",
        }
    }

    fn message_limit(&self) -> (usize, TextUnit) {
        match self {
            Self::Slack { .. } => (slack::ONE_MESSAGE_MAX_CHARS, TextUnit::Scalar),
            Self::Discord { .. } => (limits::discord::MAX_DESCRIPTION, TextUnit::Utf16),
            Self::Telegram { .. } => (limits::telegram::MAX_MESSAGE_CHARS, TextUnit::Utf16),
            Self::WhatsApp { .. } => (limits::whatsapp::MAX_WHATSAPP_TEXT_CHARS, TextUnit::Scalar),
            Self::Fauxlack { .. } | Self::GithubTrace | Self::Check => {
                (usize::MAX, TextUnit::Scalar)
            }
        }
    }

    pub(crate) fn fits_one_message(&self) -> impl Fn(&str) -> bool + use<> {
        let (max_units, unit) = self.message_limit();
        move |text| units(text, unit) <= max_units
    }

    // A post in several messages can land in part, and what is missing is never sent again.
    pub(crate) fn bound_to_one_message(&self, text: &str) -> String {
        let (max_units, unit) = self.message_limit();
        bound_outbound_to(text, max_units, unit)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct TransportIdentity {
    pub user_id: Option<String>,
    pub handle: Option<String>,
}

impl TransportIdentity {
    pub fn is_addressed(&self, text: &str) -> bool {
        if let Some(user_id) = &self.user_id
            && (text.contains(&format!("<@{user_id}>")) || text.contains(&format!("<@!{user_id}>")))
        {
            return true;
        }
        if let Some(handle) = &self.handle {
            let mention = format!("@{handle}");
            if text
                .to_ascii_lowercase()
                .contains(&mention.to_ascii_lowercase())
            {
                return true;
            }
        }
        false
    }

    pub fn strip_mentions(&self, text: &str) -> String {
        let mut stripped = text.to_owned();
        if let Some(user_id) = &self.user_id {
            for form in [format!("<@{user_id}>"), format!("<@!{user_id}>")] {
                stripped = stripped.replace(&form, " ");
            }
        }
        if let Some(handle) = &self.handle {
            stripped = remove_ascii_insensitive(&stripped, &format!("@{handle}"));
        }
        stripped
    }
}

pub(crate) fn is_stop_word(
    identity: Option<&TransportIdentity>,
    text: &str,
    stop_words: &[String],
) -> bool {
    let stripped =
        identity.map_or_else(|| text.to_owned(), |identity| identity.strip_mentions(text));
    let candidate = stripped
        .trim()
        .trim_end_matches(|character: char| character.is_ascii_punctuation())
        .trim()
        .to_lowercase();
    !candidate.is_empty() && stop_words.contains(&candidate)
}

fn remove_ascii_insensitive(text: &str, needle: &str) -> String {
    let lowered_text = text.to_ascii_lowercase();
    let lowered_needle = needle.to_ascii_lowercase();
    let mut kept = String::with_capacity(text.len());
    let mut cursor = 0;
    while let Some(found) = lowered_text[cursor..].find(&lowered_needle) {
        let start = cursor + found;
        kept.push_str(&text[cursor..start]);
        kept.push(' ');
        cursor = start + lowered_needle.len();
    }
    kept.push_str(&text[cursor..]);
    kept
}

pub(crate) trait ChatTransport: Send {
    fn name(&self) -> &str;

    fn sibling_driver(&self) -> Option<(String, Arc<dyn ChatDriver>)> {
        None
    }

    fn sibling_fetcher(&self) -> Option<(String, Arc<dyn AssetFetcher>)> {
        None
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>>;

    fn reconnect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        self.connect()
    }

    fn retryable(&self, error: &TransportError) -> bool {
        !matches!(error, TransportError::InsecureSocket { .. })
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>>;

    fn driver(&self) -> Arc<dyn ChatDriver>;

    fn asset_fetcher(&self) -> Option<Arc<dyn AssetFetcher>> {
        None
    }

    fn thread_ownership(&self) -> Option<Arc<dyn ThreadOwnership>> {
        None
    }
}

pub(crate) trait ThreadOwnership: Send + Sync {
    fn claim(&self, claim: ThreadClaim);
    fn revoke(&self, claim: &ThreadClaim);
    fn release_thread(&self, claim: &ThreadClaim);
}

#[derive(Debug)]
pub(crate) struct OutboundReply {
    pub steps: Option<String>,
    pub slack_turn: Option<Arc<slack::AnswerTurn>>,
    pub footer: Option<crate::progress::Footer>,
    pub text: String,
    pub images: Vec<GeneratedImage>,
    pub replaces: Option<Box<MessageRef>>,
}

impl OutboundReply {
    pub(crate) fn with_footer(mut self, footer: Option<crate::progress::Footer>) -> Self {
        self.footer = footer;
        self
    }

    pub(crate) fn text(text: impl Into<String>) -> Self {
        Self::with_images(text, Vec::new())
    }

    pub(crate) fn with_images(text: impl Into<String>, images: Vec<GeneratedImage>) -> Self {
        Self {
            slack_turn: None,
            steps: None,
            footer: None,
            text: text.into(),
            images,
            replaces: None,
        }
    }
}

#[async_trait]
pub(crate) trait TypingLease: Send + Sync {
    fn renew_every(&self) -> Duration;
    async fn renew(&self, target: &LivenessTarget) -> Result<(), TransportError>;
}

#[async_trait]
pub(crate) trait NativeStatus: Send + Sync {
    async fn set(&self, target: &LivenessTarget, status: Status) -> Result<(), TransportError>;
}

#[async_trait]
pub(crate) trait StatusText: Send + Sync {
    fn min_interval(&self) -> Duration;
    async fn show(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
    ) -> Result<(), TransportError>;
    async fn clear(&self, target: &LivenessTarget) -> Result<(), TransportError>;
}

#[derive(Debug)]
pub(crate) enum LinkPreviews {
    Default,
    Disabled,
    Enabled,
}

#[async_trait]
pub(crate) trait ProgressMessage: Send + Sync {
    fn limits(&self) -> ProgressLimits;
    async fn post(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError>;
    async fn edit(
        &self,
        message: &MessageRef,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<(), TransportError>;
    // The last edit of a message that stays.
    async fn settle(
        &self,
        message: &MessageRef,
        text: &ProgressText,
    ) -> Result<(), TransportError> {
        self.edit(message, text, false).await
    }
    async fn delete(&self, message: &MessageRef) -> Result<(), TransportError>;
    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError>;
}

#[async_trait]
pub(crate) trait TextStream: Send + Sync {
    fn limits(&self) -> StreamLimits;
    fn live_card(&self, _detail: crate::progress::ProgressDetail) -> Option<discord::LiveCard> {
        None
    }
    async fn discard(&self, _message: &MessageRef) -> Result<(), TransportError> {
        Ok(())
    }
    async fn show(
        &self,
        target: &LivenessTarget,
        message: Option<&MessageRef>,
        text: &StreamedText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError>;
    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
        generation: u64,
    ) -> Result<(), TransportError>;
}

// A driver that holds a whole reply's attachments in memory at once stays within the decoded bytes
// one invocation may already carry.
pub(crate) const HELD_REPLY: Holding = Holding::AllAtOnce {
    bytes: dekopon_core::asset::MAX_DECODED_INVOCATION_BYTES,
};

#[async_trait]
pub(crate) trait InboundReaction: Send + Sync {
    async fn set(&self, target: &LivenessTarget, present: bool) -> Result<(), TransportError>;
}

#[async_trait]
pub(crate) trait SteerAck: Send + Sync {
    async fn seen(&self, target: &LivenessTarget) -> Result<(), TransportError>;
}

#[async_trait]
pub(crate) trait CancelButton: Send + Sync {
    async fn ack(&self, press: &CancelPress) -> Result<(), TransportError>;
}

#[derive(Debug, Serialize)]
#[serde(tag = "state", rename_all = "lowercase")]
pub(crate) enum CallLine<'a> {
    Started { id: u32, command: &'a str },
    Done { id: u32, exit: u8, ms: u64 },
    Cancelled { id: u32, ms: u64 },
}

impl<'a> CallLine<'a> {
    pub(crate) fn of(event: &'a dekopon_agent::ProgressEvent) -> Option<Self> {
        use dekopon_agent::ProgressEvent;
        match event {
            ProgressEvent::ToolStarted { id, line, .. } => Some(Self::Started {
                id: id.get(),
                command: line.as_str(),
            }),
            ProgressEvent::ToolFinished {
                id, exit, duration, ..
            } => {
                let id = id.get();
                let ms = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
                Some(match exit {
                    Some(exit) => Self::Done {
                        id,
                        exit: exit.get(),
                        ms,
                    },
                    None => Self::Cancelled { id, ms },
                })
            }
            ProgressEvent::Started { .. }
            | ProgressEvent::ModelTurn { .. }
            | ProgressEvent::Retrying { .. }
            | ProgressEvent::RetryAnswered
            | ProgressEvent::Steered { .. }
            | ProgressEvent::Note { .. }
            | ProgressEvent::TextDelta { .. }
            | ProgressEvent::Answered { .. }
            | ProgressEvent::StepStarted { .. }
            | ProgressEvent::StepFinished { .. }
            | ProgressEvent::Attachment { .. }
            | ProgressEvent::KeepAlive { .. }
            | ProgressEvent::Cancelled { .. }
            | ProgressEvent::Failed { .. }
            | ProgressEvent::Finished { .. } => None,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum MessageDispatch {
    Preparing,
    Started,
}

impl MessageDispatch {
    async fn send(
        &mut self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let previous = std::mem::replace(self, Self::Started);
        let response = request.send().await?;
        let status = response.status();
        if !status.is_success() && refusal_fate(status.as_u16()) == PostFate::Refused {
            *self = previous;
        }
        Ok(response)
    }
}

#[async_trait]
pub(crate) trait ChatDriver: Send + Sync {
    async fn reply(&self, target: &ReplyTarget, reply: OutboundReply)
    -> Result<(), TransportError>;

    async fn reply_with_dispatch(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
        dispatch: &mut MessageDispatch,
    ) -> Result<(), TransportError> {
        *dispatch = MessageDispatch::Started;
        self.reply(target, reply).await
    }

    fn catchup_marks(&self) -> Option<&Arc<marks::Marks>> {
        None
    }

    fn slack(&self) -> Option<&slack::SlackReplier> {
        None
    }

    fn call_line(&self, _target: &ReplyTarget, _call: &CallLine<'_>, _trace: TraceId) {}

    fn text_posts<'a>(&'a self, _reply: &'a OutboundReply) -> Option<slack::TextPosts<'a>> {
        None
    }

    fn attachments_per_reply(&self) -> AttachmentLimit;

    fn attachment_preflight(&self) -> Option<dekopon_agent::attachment::AttachmentPreflight> {
        None
    }

    fn typing(&self) -> Option<&dyn TypingLease> {
        None
    }

    fn status(&self) -> Option<&dyn NativeStatus> {
        None
    }

    fn session_status_renewal(&self) -> Option<Duration> {
        None
    }

    fn status_text(&self) -> Option<&dyn StatusText> {
        None
    }

    fn progress(&self) -> Option<&dyn ProgressMessage> {
        None
    }

    fn stream(&self) -> Option<&dyn TextStream> {
        None
    }

    fn reaction(&self) -> Option<&dyn InboundReaction> {
        None
    }

    fn steer_ack(&self) -> Option<&dyn SteerAck> {
        None
    }

    fn cancel_button(&self) -> Option<&dyn CancelButton> {
        None
    }

    fn history(&self) -> Option<&dyn ChatHistory> {
        None
    }
}

#[async_trait]
pub(crate) trait ChatHistory: Send + Sync {
    async fn group_moves(
        &self,
        _conversation: &Conversation,
        _after: std::time::SystemTime,
        _through: Option<&str>,
        _before: &str,
    ) -> Result<MoveScan, TransportError> {
        Ok(MoveScan::default())
    }

    // An error is an answer that may pass, so the caller asks again on a later turn.
    async fn moved_from(
        &self,
        _conversation: &Conversation,
        _marker: &MoveMarker,
        _after: std::time::SystemTime,
        _deadline: tokio::time::Instant,
    ) -> Result<MoveLookup, TransportError> {
        Ok(MoveLookup::Unconfirmed("unsupported".to_owned()))
    }

    async fn attachment(
        &self,
        _conversation: &Conversation,
        _message_ts: &str,
        _file_id: &str,
    ) -> Result<Option<PendingAsset>, TransportError> {
        Ok(None)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MoveMarker {
    pub at: String,
    pub actor: String,
    pub history: MoveHistory,
    pub existing: Vec<String>,
    pub new: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MoveHistory {
    All,
    Partial,
}

#[derive(Debug, Default)]
pub(crate) struct MoveScan {
    pub markers: Vec<MoveMarker>,
    pub capped: bool,
}

#[derive(Debug)]
pub(crate) enum MoveLookup {
    Moved(MovedFrom),
    Unconfirmed(String),
}

#[derive(Debug, Default)]
pub(crate) struct MovedFrom {
    pub source: String,
    pub messages: HashSet<String>,
    pub roots: std::collections::BTreeSet<String>,
    pub capped: bool,
}

pub(crate) trait AssetFetcher: Send + Sync {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>>;
}

pub(crate) fn asset_buffer(declared: Option<u64>, limit: usize) -> Vec<u8> {
    let hint = declared
        .and_then(|length| usize::try_from(length).ok())
        .unwrap_or(0)
        .min(limit);
    Vec::with_capacity(hint)
}

pub(crate) fn reserve_for_chunk(buffer: &mut Vec<u8>, chunk: usize, limit: usize) {
    let needed = buffer.len().saturating_add(chunk);
    if needed <= buffer.capacity() {
        return;
    }
    let target = buffer.capacity().saturating_mul(2).min(limit).max(needed);
    buffer.reserve_exact(target - buffer.len());
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("unsupported asset content type; this transport accepts {accepted}")]
    AssetType { accepted: &'static str },
    #[error(transparent)]
    MediaSend(#[from] dekopon_agent::attachment::MediaSendRefusal),
    #[error("{0}")]
    Attachment(#[from] dekopon_model::asset::BlobError),
    #[error("attachment hydration task failed ({outcome}); provider already executed")]
    AttachmentTask { outcome: dekopon_core::TaskOutcome },
    #[error("credential environment variable {name} is not set")]
    MissingCredential { name: String },
    #[error("credential environment variable {name} is set to an empty value")]
    EmptyCredential { name: String },
    #[error("credential environment variable {name} is not UTF-8")]
    NonUtf8Credential { name: String },
    #[error("chat service request failed")]
    Request(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("chat service returned an error: {code}")]
    Service {
        #[source]
        code: dekopon_core::RemoteText,
    },
    #[error(
        "Discord's login limit is used up, so no login was sent; it resets in {}",
        humantime::format_duration(Duration::from_secs(resets_in.as_secs()))
    )]
    SessionStartLimit { resets_in: Duration },
    #[error("Discord REST rate limit is still active")]
    RestCooldown,
    #[error("The chat service asked for a pause that is still running, so the call was not sent")]
    ProgressCooldown,
    #[error("chat service refused a reply (HTTP {status}, service code {service_code:?})")]
    ReplyRefused {
        status: u16,
        service_code: Option<i64>,
    },
    #[error("chat service media is at least {size} bytes, over the {limit} byte download limit")]
    AssetTooLarge { size: u64, limit: u64 },
    #[error("chat service media was refused: {cause:?}")]
    AssetRefused { cause: MediaRefusal },
    #[error(
        "Discord refused the requested gateway intents (close 4014): messageContent: true needs \
         Developer Portal > Bot > Privileged Gateway Intents > Message Content Intent turned on"
    )]
    DisallowedIntents,
    #[error("chat service response was not the expected shape")]
    Response,
    #[error("chat service response was not valid JSON")]
    MalformedResponse(#[source] serde_json::Error),
    #[error("answer delivery stopped after {confirmed} bytes")]
    AnswerStopped { confirmed: usize },
    #[error("chat service did not take the answer ({confirmed} bytes confirmed)")]
    Undelivered {
        confirmed: usize,
        fate: PostFate,
        files: PostFate,
        #[source]
        source: Box<TransportError>,
    },
    #[error("the chat service may have taken this")]
    Unclear(#[source] Box<TransportError>),
    #[error("the target belongs to another chat service or has no usable ID, so nothing was sent")]
    Misaddressed,
    #[error("chat service did not take the media, so its message was not sent")]
    MediaUpload(#[source] Box<TransportError>),
    #[error("chat service accepted only part of the reply")]
    PartialDelivery {
        confirmed: usize,
        failed_attachments: Vec<usize>,
        #[source]
        source: Box<TransportError>,
    },
    #[error("chat service posted the reply without {} of its attachments", failed.len())]
    AttachmentsMissing { failed: Vec<usize> },
    #[error("chat service posted the reply but gave no clear answer about its attachments")]
    AttachmentsUnconfirmed,
    #[error("chat transport connection attempt exceeded its deadline")]
    ConnectTimeout,
    #[error("chat transport recovery exhausted after {failures} failures")]
    RecoveryExhausted {
        failures: u32,
        #[source]
        source: Box<TransportError>,
    },
    #[error("chat transport identity changed during recovery")]
    IdentityChanged,
    #[error("chat socket closed")]
    Closed,
    #[error("transport input/output failed")]
    Io(#[source] std::io::Error),
    #[error("transport socket path is not private, owner-owned, and single-link: {path}")]
    InsecureSocket { path: String },
    #[error("subject could not be represented canonically")]
    Subject(#[source] dekopon_core::SubjectError),
    #[error("could not draw entropy for a message marker")]
    Entropy(#[source] getrandom::Error),
}

pub use dekopon_agent::attachment::PostFate;

fn request_failed(source: reqwest::Error) -> TransportError {
    TransportError::Request(Box::new(source.without_url()))
}

fn refusal_fate(status: u16) -> PostFate {
    match status {
        500..=599 => PostFate::Unconfirmed,
        _ => PostFate::Refused,
    }
}

impl TransportError {
    // Whether the service can have taken the message whose post ended this way.
    pub(crate) fn fate(&self) -> PostFate {
        match self {
            Self::Undelivered { fate, .. } => *fate,
            Self::PartialDelivery { source, .. } => source.fate(),
            Self::ReplyRefused { status, .. } => refusal_fate(*status),
            // Only a connection that never opened proves the service never saw the request.
            Self::Request(source) => {
                if source
                    .downcast_ref::<reqwest::Error>()
                    .is_some_and(reqwest::Error::is_connect)
                {
                    PostFate::Refused
                } else {
                    PostFate::Unconfirmed
                }
            }
            Self::Response
            | Self::MalformedResponse(_)
            | Self::Io(_)
            | Self::AttachmentsMissing { .. }
            | Self::AttachmentsUnconfirmed
            | Self::Unclear(_) => PostFate::Unconfirmed,
            Self::MediaUpload(_)
            | Self::Misaddressed
            | Self::Service { .. }
            | Self::RestCooldown
            | Self::ProgressCooldown
            | Self::Closed
            | Self::AnswerStopped { .. }
            | Self::Attachment(_)
            | Self::AttachmentTask { .. }
            | Self::AssetType { .. }
            | Self::MediaSend(_)
            | Self::AssetTooLarge { .. }
            | Self::AssetRefused { .. }
            | Self::MissingCredential { .. }
            | Self::EmptyCredential { .. }
            | Self::NonUtf8Credential { .. }
            | Self::SessionStartLimit { .. }
            | Self::DisallowedIntents
            | Self::ConnectTimeout
            | Self::RecoveryExhausted { .. }
            | Self::IdentityChanged
            | Self::InsecureSocket { .. }
            | Self::Subject(_)
            | Self::Entropy(_) => PostFate::Refused,
        }
    }

    pub const fn category(&self) -> &'static str {
        match self {
            Self::MediaUpload(source) | Self::Unclear(source) => source.category(),
            Self::Misaddressed => "misaddressed",
            Self::Attachment(_) => "attachment-storage",
            Self::AttachmentTask { .. } => "attachment-task",
            Self::AssetType { .. } => "asset-type",
            Self::MediaSend(_) => "media-send-refused",
            Self::MissingCredential { .. } => "missing-credential",
            Self::EmptyCredential { .. } => "empty-credential",
            Self::NonUtf8Credential { .. } => "non-utf8-credential",
            Self::Request(_) => "request",
            Self::Service { .. } | Self::ReplyRefused { .. } | Self::SessionStartLimit { .. } => {
                "service"
            }
            Self::RestCooldown => "rest-cooldown",
            Self::ProgressCooldown => "progress-cooldown",
            Self::AssetTooLarge { .. } => "asset-too-large",
            Self::AssetRefused { .. } => "asset-refused",
            Self::DisallowedIntents => "disallowed-intents",
            Self::Response => "response",
            Self::MalformedResponse(_) => "malformed-response",
            Self::AnswerStopped { .. } => "answer-stopped",
            Self::Undelivered { .. } => "undelivered",
            Self::PartialDelivery { .. } => "partial-delivery",
            Self::AttachmentsMissing { .. } => "attachments-missing",
            Self::AttachmentsUnconfirmed => "attachments-unconfirmed",
            Self::Closed => "closed",
            Self::ConnectTimeout => "connect-timeout",
            Self::RecoveryExhausted { .. } => "recovery-exhausted",
            Self::IdentityChanged => "identity-changed",
            Self::Io(_) => "io",
            Self::InsecureSocket { .. } => "insecure-socket",
            Self::Subject(_) => "subject",
            Self::Entropy(_) => "entropy",
        }
    }
}

pub(crate) fn read_credential(name: &str) -> Result<String, TransportError> {
    credential_from(name, std::env::var_os(name))
}

pub(crate) fn credential_from(
    name: &str,
    value: Option<std::ffi::OsString>,
) -> Result<String, TransportError> {
    let value = value.ok_or_else(|| TransportError::MissingCredential {
        name: name.to_owned(),
    })?;
    #[allow(
        clippy::map_err_ignore,
        reason = "OsString::into_string returns the credential value itself as its error; keeping \
                  it would move the secret into an error this daemon renders"
    )]
    let value = value
        .into_string()
        .map_err(|_| TransportError::NonUtf8Credential {
            name: name.to_owned(),
        })?;
    credential_value(name, value)
}

pub(crate) fn credential_value(name: &str, value: String) -> Result<String, TransportError> {
    if value.trim().is_empty() {
        return Err(TransportError::EmptyCredential {
            name: name.to_owned(),
        });
    }
    Ok(value)
}

pub(crate) fn credential_client(timeout: Duration) -> reqwest::ClientBuilder {
    client_builder(
        reqwest::Client::builder(),
        Timeout::Request(timeout),
        crate::EGRESS_USER_AGENT,
        [],
    )
}

pub(crate) const INBOUND_TRUNCATION: &str = "\n[message truncated by the gateway]";

pub(crate) fn bound_inbound(text: &str) -> String {
    if text.len() <= MAX_INBOUND_TEXT_BYTES {
        return text.to_owned();
    }
    let head = floor_boundary(text, MAX_INBOUND_TEXT_BYTES);
    format!("{}{INBOUND_TRUNCATION}", &text[..head])
}

pub(crate) fn bound_outbound(text: &str) -> String {
    bound_outbound_to(text, usize::MAX, TextUnit::Scalar)
}

fn bound_outbound_to(text: &str, max_units: usize, unit: TextUnit) -> String {
    if text.len() <= MAX_OUTBOUND_TEXT_BYTES && units(text, unit) <= max_units {
        return text.to_owned();
    }
    const MARKER: &str = "\n\n[...truncated by the gateway...]\n\n";
    let bytes = MAX_OUTBOUND_TEXT_BYTES.saturating_sub(MARKER.len());
    let max_units = max_units.saturating_sub(MARKER.len());
    let fitting = |characters: &mut dyn Iterator<Item = char>, bytes: usize, max_units: usize| {
        let (mut taken, mut used) = (0, 0);
        for character in characters {
            used += unit.weight(character);
            if taken + character.len_utf8() > bytes || used > max_units {
                break;
            }
            taken += character.len_utf8();
        }
        taken
    };
    let head = fitting(&mut text.chars(), bytes / 2, max_units / 2);
    let tail = fitting(
        &mut text.chars().rev(),
        bytes - bytes / 2,
        max_units - max_units / 2,
    );
    format!("{}{MARKER}{}", &text[..head], &text[text.len() - tail..])
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TextUnit {
    Utf16,
    Scalar,
}

impl TextUnit {
    const fn weight(self, character: char) -> usize {
        match self {
            Self::Utf16 => character.len_utf16(),
            Self::Scalar => 1,
        }
    }
}

pub(crate) struct Chunk {
    pub text: String,
    // Bytes of the whole answer the chat holds once this chunk lands.
    pub confirms: usize,
}

pub(crate) fn split_message(text: &str, max_units: usize, unit: TextUnit) -> Vec<String> {
    split_answer(text, max_units, unit)
        .into_iter()
        .map(|chunk| chunk.text)
        .collect()
}

pub(crate) fn split_answer(text: &str, max_units: usize, unit: TextUnit) -> Vec<Chunk> {
    if text.trim().is_empty() {
        return vec![Chunk {
            text: "[empty response]".to_owned(),
            confirms: 0,
        }];
    }
    let content_end = text.trim_end().len();
    message_parts(text, max_units, unit, |_: &MessagePart| None)
        .take_while(|part| part.source.start < content_end)
        .map(|part| Chunk {
            text: part.text,
            confirms: part.source.end,
        })
        .collect()
}

struct MessagePart {
    text: String,
    source: Range<usize>,
    reopened: usize,
}

fn message_parts(
    text: &str,
    max_units: usize,
    unit: TextUnit,
    smaller_budget: impl Fn(&MessagePart) -> Option<usize>,
) -> impl Iterator<Item = MessagePart> {
    let fences = Fence::scan(text, max_units, unit);
    let content_end = text.trim_end().len();
    let mut start = 0;
    std::iter::from_fn(move || {
        if start >= text.len() {
            return None;
        }
        let build = |budget| message_part(text, start, &fences, budget, unit, content_end);
        let mut budget = max_units;
        let mut part = build(budget);
        while let Some(smaller) = smaller_budget(&part).filter(|smaller| *smaller < budget) {
            budget = smaller;
            part = build(budget);
        }
        start = part.source.end;
        Some(part)
    })
}

struct Fence {
    opener: Range<usize>,
    closer: usize,
    end: usize,
    marker: char,
    width: usize,
}

impl Fence {
    fn scan(text: &str, max_units: usize, unit: TextUnit) -> Vec<Self> {
        let mut fences = Vec::new();
        let mut open: Option<(Range<usize>, char, usize)> = None;
        let mut offset = 0;
        for line in text.split_inclusive('\n') {
            let range = offset..offset + line.len();
            offset = range.end;
            let Some(FenceRun {
                marker,
                width,
                info,
            }) = FenceRun::parse(line)
            else {
                continue;
            };
            match open.take() {
                None => {
                    open = (marker == '~' || !info.contains('`')).then_some((range, marker, width));
                }
                Some((opener, open_marker, open_width))
                    if marker == open_marker
                        && width >= open_width
                        && info.trim_matches([' ', '\t']).is_empty() =>
                {
                    fences.push(Self {
                        opener,
                        closer: range.start,
                        end: range.end,
                        marker,
                        width,
                    });
                }
                Some(still_open) => open = Some(still_open),
            }
        }
        if let Some((opener, marker, width)) = open {
            fences.push(Self {
                opener,
                closer: text.len(),
                end: text.len(),
                marker,
                width,
            });
        }
        // A fence whose reopen and close would take over half a chunk is split as plain text, so
        // every chunk inside it still carries content.
        fences.retain(|fence| {
            2 * (units(&text[fence.opener.clone()], unit) + 1 + fence.width) <= max_units
        });
        fences
    }
}

struct FenceRun<'a> {
    marker: char,
    width: usize,
    info: &'a str,
}

impl<'a> FenceRun<'a> {
    fn parse(line: &'a str) -> Option<Self> {
        let line = line.trim_end_matches(['\n', '\r']);
        let body = line.trim_start_matches(' ');
        if line.len() - body.len() > 3 {
            return None;
        }
        let marker = body.chars().next().filter(|c| matches!(c, '`' | '~'))?;
        let info = body.trim_start_matches(marker);
        let width = body.len() - info.len();
        (width >= 3).then_some(Self {
            marker,
            width,
            info,
        })
    }
}

fn units(text: &str, unit: TextUnit) -> usize {
    text.chars().map(|character| unit.weight(character)).sum()
}

fn open_fence_at<'f>(fences: &'f [Fence], text: &str, cut: usize) -> Option<&'f Fence> {
    let index = fences.partition_point(|fence| fence.closer < cut);
    fences
        .get(index)
        .filter(|fence| fence.opener.end <= cut && cut < text.len())
}

fn inside_delimiter(fences: &[Fence], cut: usize) -> bool {
    let index = fences.partition_point(|fence| fence.end <= cut);
    fences.get(index).is_some_and(|fence| {
        (fence.opener.start < cut && cut <= fence.opener.end) || fence.closer <= cut
    })
}

fn message_part(
    text: &str,
    start: usize,
    fences: &[Fence],
    max_units: usize,
    unit: TextUnit,
    content_end: usize,
) -> MessagePart {
    let reopen = open_fence_at(fences, text, start);
    let mut used = reopen.map_or(0, |fence| units(&text[fence.opener.clone()], unit));
    let mut line_cut = None;
    let mut hard_cut = None;
    let mut content = reopen.is_some();
    let mut characters = text[start..].char_indices();
    loop {
        let (offset, next) = characters
            .next()
            .map_or((text.len() - start, None), |(offset, c)| (offset, Some(c)));
        let cut = start + offset;
        if cut > start && !inside_delimiter(fences, cut) {
            let open = open_fence_at(fences, text, cut);
            let after_newline = text[..cut].ends_with('\n');
            let close = open.map_or(0, |fence| fence.width + usize::from(!after_newline));
            let leaves_only_whitespace =
                start < content_end && cut >= content_end && cut < text.len();
            if used + close <= max_units && (!leaves_only_whitespace || hard_cut.is_none()) {
                hard_cut = Some((cut, open));
                let at_line = match open {
                    None => after_newline && content,
                    Some(fence) => after_newline && cut > fence.opener.end && cut < fence.closer,
                };
                if at_line || cut == text.len() {
                    line_cut = Some((cut, open));
                }
            }
        }
        let Some(character) = next else { break };
        used += unit.weight(character);
        content |= !character.is_whitespace();
        if used > max_units {
            break;
        }
    }
    let (mut end, mut open) = line_cut
        .or(hard_cut)
        .unwrap_or((ceil_boundary(text, start + 1), None));
    if end < text.len()
        && let Some(fence) = fences
            .iter()
            .find(|fence| start < fence.opener.start && fence.opener.start < end && end < fence.end)
        && !text[start..fence.opener.start].trim().is_empty()
        && units(&text[fence.opener.start..fence.end], unit) <= max_units
    {
        end = fence.opener.start;
        open = None;
    }
    let mut chunk = String::new();
    if let Some(fence) = reopen {
        chunk.push_str(&text[fence.opener.clone()]);
    }
    chunk.push_str(&text[start..end]);
    if let Some(fence) = open {
        if !chunk.ends_with('\n') {
            chunk.push('\n');
        }
        chunk.extend(std::iter::repeat_n(fence.marker, fence.width));
    }
    MessagePart {
        text: chunk,
        source: start..end,
        reopened: reopen.map_or(0, |fence| fence.opener.len()),
    }
}

fn reconnect_backoff() -> Backoff {
    Backoff::new(
        BASE_RECONNECT_DELAY,
        MAX_RECONNECT_DELAY,
        Duration::from_millis(RECONNECT_JITTER_MS),
    )
}

pub(crate) fn jitter_below(upper: u64) -> u64 {
    if upper == 0 {
        return 0;
    }
    let mut bytes = [0_u8; 8];
    if let Err(error) = getrandom::fill(&mut bytes) {
        dekopon_core::warn_event!(
            event: "gateway_transport_jitter_unavailable",
            class: "entropy",
            error: &error
        );
        return 0;
    }
    u64::from_le_bytes(bytes) % upper
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RetryAfter {
    pub wait: Duration,
    pub capped: bool,
}

pub(crate) fn retry_after_from_body(body: &Value, max: Duration) -> Option<RetryAfter> {
    let seconds = body["retry_after"]
        .as_f64()
        .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)?;
    let ceiling = max.as_secs_f64();
    Some(RetryAfter {
        wait: Duration::from_secs_f64(seconds.min(ceiling)),
        capped: seconds > ceiling,
    })
}

#[derive(Clone, Copy)]
enum MessagePurpose {
    Reply,
    Reaction,
    Footer,
}

impl MessagePurpose {
    fn reply_parts(
        text: &str,
        suffix: Option<&str>,
        max: usize,
        unit: TextUnit,
        confirmed: Option<usize>,
    ) -> impl Iterator<Item = (Self, Chunk)> + use<> {
        let (chunks, standalone) = crate::progress::Footer::parts(text, suffix, max, unit);
        let last = if confirmed.is_some() || !chunks.is_empty() {
            Self::Footer
        } else {
            Self::Reply
        };
        chunks
            .into_iter()
            .map(|chunk| (Self::Reply, chunk))
            .chain(standalone.map(|chunk| (last, chunk)))
    }

    fn retry(self) -> RateLimitRetry {
        match self {
            Self::Reply => RateLimitRetry::Once,
            Self::Reaction | Self::Footer => RateLimitRetry::Never,
        }
    }

    fn finish(self, result: Result<(), TransportError>) -> Result<(), TransportError> {
        match self {
            Self::Reply | Self::Reaction => result,
            Self::Footer => {
                let Err(error) = result else { return Ok(()) };
                let mut status = None;
                let mut service_code = None;
                if let TransportError::ReplyRefused {
                    status: http,
                    service_code: code,
                } = &error
                {
                    status = Some(*http);
                    service_code = *code;
                }
                tracing::info!(
                    event = "gateway_footer_failed",
                    error.type = error.category(),
                    http.response.status_code = status,
                    service_code,
                    "gateway.footer.failed"
                );
                Ok(())
            }
        }
    }
}

enum RateLimitRetry {
    Once,
    Never,
}

impl RateLimitRetry {
    const LIMIT: Duration = Duration::from_secs(30);

    fn take(&mut self) -> bool {
        match std::mem::replace(self, Self::Never) {
            Self::Once => true,
            Self::Never => false,
        }
    }

    async fn wait(&mut self, delay: Option<Duration>) -> bool {
        if !self.take() {
            return false;
        }
        let delay = delay.unwrap_or(Duration::from_secs(1));
        #[cfg(test)]
        tracing::info!(event = "rate_limit_wait");
        tokio::time::sleep(delay.min(Self::LIMIT)).await;
        true
    }
}

fn retry_after_header(response: &reqwest::Response) -> Option<Duration> {
    let value = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?;
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(Duration::from_secs(value.parse().unwrap_or(u64::MAX)))
}

fn reply_body(
    status: reqwest::StatusCode,
    read: Result<impl AsRef<[u8]>, TransportError>,
) -> Result<Value, TransportError> {
    let bytes = match read {
        Ok(bytes) => bytes,
        Err(error) if !status.is_success() => {
            tracing::debug!(
                category = error.category(),
                error = dekopon_core::cause_chain(&error),
                "gateway.reply.unread_error_body"
            );
            return Ok(Value::Null);
        }
        Err(error) => return Err(error),
    };
    match serde_json::from_slice(bytes.as_ref()) {
        Ok(body) => Ok(body),
        Err(error) if !status.is_success() => {
            tracing::debug!(
                line = error.line(),
                column = error.column(),
                cause = ?error.classify(),
                "gateway.reply.invalid_error_body"
            );
            Ok(Value::Null)
        }
        Err(error) => Err(TransportError::MalformedResponse(error)),
    }
}

pub(crate) struct SeenIds {
    order: VecDeque<String>,
    seen: HashSet<String>,
    reserved: HashSet<String>,
    capacity: usize,
}

impl SeenIds {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            order: VecDeque::with_capacity(capacity),
            seen: HashSet::with_capacity(capacity),
            reserved: HashSet::new(),
            capacity,
        }
    }

    fn reserve(&mut self, key: &str) -> github::Reservation {
        if self.seen.contains(key) {
            return github::Reservation::Committed;
        }
        if !self.reserved.insert(key.to_owned()) {
            return github::Reservation::Reserved;
        }
        github::Reservation::New
    }

    fn answer(&mut self, key: &str, commit: bool) {
        self.reserved.remove(key);
        if commit {
            self.insert(key.to_owned());
        }
    }

    pub(crate) fn insert(&mut self, key: String) -> bool {
        if !self.seen.insert(key.clone()) {
            return false;
        }
        self.order.push_back(key);
        if self.order.len() > self.capacity
            && let Some(evicted) = self.order.pop_front()
        {
            self.seen.remove(&evicted);
        }
        true
    }

    pub(crate) fn contains(&self, key: &str) -> bool {
        self.seen.contains(key)
    }
}

pub(crate) fn floor_boundary(text: &str, index: usize) -> usize {
    let mut index = index.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn ceil_boundary(text: &str, index: usize) -> usize {
    let mut index = index.min(text.len());
    while index < text.len() && !text.is_char_boundary(index) {
        index += 1;
    }
    index
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, time::Duration};

    use dekopon_telemetry::egress::{Timeout, client_builder};
    use serde_json::json;

    use super::{
        RECONNECT_JITTER_MS, SeenIds, TextUnit, TransportIdentity, asset_buffer, is_stop_word,
        jitter_below, reconnect_backoff, reserve_for_chunk, retry_after_from_body, split_message,
    };

    #[test]
    fn an_asset_buffer_never_grows_past_the_ceiling_it_is_read_under() {
        let limit = 8 * 1024 * 1024;
        let chunk = 64 * 1024;

        let mut body = asset_buffer(None, limit);
        while body.len() < limit {
            reserve_for_chunk(&mut body, chunk, limit);
            body.extend_from_slice(&vec![0_u8; chunk]);
        }

        assert_eq!(body.len(), limit);
        assert_eq!(
            body.capacity(),
            limit,
            "an undeclared {limit}-byte asset is held in {} bytes",
            body.capacity()
        );
    }

    #[test]
    fn a_declared_length_sizes_the_buffer_and_is_clamped_to_the_ceiling() {
        let limit = dekopon_model::asset::MAX_ATTACHMENT_BYTES;

        assert_eq!(asset_buffer(Some(1_000), limit).capacity(), 1_000);
        assert_eq!(asset_buffer(None, limit).capacity(), 0);
        assert_eq!(
            asset_buffer(Some(u64::MAX), limit).capacity(),
            limit,
            "a declared length past the ceiling reserved more than the read may ever hold"
        );

        let mut body = asset_buffer(Some(1_000), limit);
        reserve_for_chunk(&mut body, 1_000, limit);
        body.extend_from_slice(&[0_u8; 1_000]);
        assert_eq!(body.capacity(), 1_000, "the declared length was not enough");
    }

    const AMBIENT_PROXY: &str = "http://127.0.0.1:9";

    fn proxied_builder() -> reqwest::ClientBuilder {
        reqwest::Client::builder()
            .proxy(reqwest::Proxy::all(AMBIENT_PROXY).expect("a well-formed proxy uri"))
    }

    #[test]
    fn a_credential_client_ignores_ambient_proxy_configuration() {
        assert!(
            format!("{:?}", proxied_builder()).contains("proxies"),
            "the fixture must carry the proxy this test is about"
        );

        let rendered = format!(
            "{:?}",
            client_builder(
                proxied_builder(),
                Timeout::Request(Duration::from_secs(30)),
                crate::EGRESS_USER_AGENT,
                [],
            )
        );

        assert!(
            !rendered.contains("proxies"),
            "chat transports must not inherit an ambient proxy: {rendered}"
        );
        assert!(
            rendered.contains("redirect_policy: Policy(None)"),
            "a credential-bearing request must not follow a redirect: {rendered}"
        );
        assert!(
            rendered.contains("timeout: 30s"),
            "the caller's deadline must survive the shared stance: {rendered}"
        );
    }

    #[test]
    fn reconnect_delays_keep_their_schedule_and_add_jitter_after_the_cap() {
        for jitter in [Duration::ZERO, Duration::from_millis(249)] {
            let mut backoff = reconnect_backoff();
            for millis in [500, 1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000] {
                assert_eq!(
                    backoff.next_delay(jitter),
                    Duration::from_millis(millis) + jitter
                );
            }
        }
    }

    #[test]
    fn jitter_stays_below_its_bound_and_is_not_a_constant() {
        assert_eq!(jitter_below(0), 0);
        assert_eq!(jitter_below(1), 0);
        for _ in 0..256 {
            assert!(jitter_below(RECONNECT_JITTER_MS) < RECONNECT_JITTER_MS);
        }
        let drawn: HashSet<u64> = (0..64).map(|_| jitter_below(u64::MAX)).collect();
        assert!(drawn.len() > 1, "the jitter is the same value every time");
    }

    #[test]
    fn failed_acceptance_never_consumes_a_recent_delivery_id() {
        let mut seen = SeenIds::new(1024);
        assert!(matches!(
            seen.reserve("guid"),
            super::github::Reservation::New
        ));
        assert!(matches!(
            seen.reserve("guid"),
            super::github::Reservation::Reserved
        ));
        seen.answer("guid", false);
        assert!(matches!(
            seen.reserve("guid"),
            super::github::Reservation::New
        ));
        seen.answer("guid", true);
        assert!(matches!(
            seen.reserve("guid"),
            super::github::Reservation::Committed
        ));
    }

    #[test]
    fn seen_identifiers_evict_oldest_first() {
        let mut seen = SeenIds::new(2);
        assert!(seen.insert("a".to_owned()));
        assert!(seen.insert("b".to_owned()));
        assert!(!seen.insert("a".to_owned()), "a repeat is refused");

        assert!(seen.insert("c".to_owned()), "the ring accepts a third");
        assert!(seen.insert("a".to_owned()), "the oldest was evicted");
        assert!(!seen.insert("c".to_owned()), "the newest was retained");
    }

    #[tokio::test(start_paused = true)]
    async fn a_reply_waits_once_for_a_bounded_delay_or_a_short_default() {
        for (parameters, header, seconds) in [
            (json!({"retry_after": 3}), None, 3),
            (json!({"retry_after": 120}), None, 30),
            (json!({}), Some("5"), 5),
            (json!({}), Some("900"), 30),
            (json!({}), Some("invalid"), 1),
            (json!({}), None, 1),
        ] {
            let mut response = axum::http::Response::builder();
            if let Some(value) = header {
                response = response.header("retry-after", value);
            }
            let response = reqwest::Response::from(response.body("").expect("response"));
            let delay = retry_after_from_body(&parameters, super::RateLimitRetry::LIMIT)
                .map(|retry| retry.wait)
                .or_else(|| super::retry_after_header(&response));
            let mut retry = super::RateLimitRetry::Once;
            let started = tokio::time::Instant::now();
            assert!(retry.wait(delay).await);
            assert!(!retry.wait(delay).await);
            assert_eq!(started.elapsed(), Duration::from_secs(seconds));
        }
    }

    #[test]
    fn a_retry_after_body_is_read_capped_and_classified() {
        let max = Duration::from_secs(30);
        for body in [
            json!({}),
            json!({ "retry_after": "5" }),
            json!({ "retry_after": null }),
            json!({ "retry_after": -1.0 }),
            json!({ "retry_after": f64::INFINITY }),
        ] {
            assert!(
                retry_after_from_body(&body, max).is_none(),
                "{body} named a usable wait"
            );
        }

        let short = retry_after_from_body(&json!({ "retry_after": 1.5 }), max)
            .expect("a wait inside the ceiling");
        assert_eq!(short.wait, Duration::from_millis(1_500));
        assert!(!short.capped);

        let integer =
            retry_after_from_body(&json!({ "retry_after": 2 }), max).expect("an integer wait");
        assert_eq!(integer.wait, Duration::from_secs(2));

        let long = retry_after_from_body(&json!({ "retry_after": 900.0 }), max)
            .expect("a wait past the ceiling is still a wait");
        assert_eq!(long.wait, max, "the wait is capped rather than honored");
        assert!(long.capped, "the caller cannot tell it was capped");

        let exact = retry_after_from_body(&json!({ "retry_after": 30.0 }), max)
            .expect("the ceiling itself");
        assert!(!exact.capped, "the ceiling itself is not over it");
    }

    fn slack_bot() -> TransportIdentity {
        TransportIdentity {
            user_id: Some("U0123ABC".to_owned()),
            handle: Some("Dekopon".to_owned()),
        }
    }

    fn words() -> Vec<String> {
        vec!["stop".to_owned(), "cancel".to_owned()]
    }

    #[test]
    fn a_stop_word_is_recognized_in_both_the_direct_message_and_channel_forms() {
        let identity = slack_bot();
        for (text, expected, why) in [
            ("stop", true, "the direct-message form"),
            ("Cancel", true, "case is not part of the word"),
            (
                "stop.",
                true,
                "trailing punctuation is not part of the word",
            ),
            ("<@U0123ABC> stop", true, "the Slack channel form"),
            ("<@!U0123ABC> stop!", true, "Discord's legacy nickname form"),
            (
                "@dekopon cancel",
                true,
                "the handle form, case-insensitively",
            ),
            (
                "  stop  ",
                true,
                "surrounding whitespace is not part of the word",
            ),
            (
                "stop the build",
                false,
                "a sentence that contains the word is a question",
            ),
            ("please stop", false, "the word must be the whole message"),
            (
                "<@U0123ABC> stop the build",
                false,
                "addressed, but still a sentence",
            ),
            ("stopping", false, "a longer word is a different word"),
            ("<@U0123ABC>", false, "a bare mention is not a stop word"),
        ] {
            assert_eq!(
                is_stop_word(Some(&identity), text, &words()),
                expected,
                "{text:?} should {} match: {why}",
                if expected { "" } else { "not" }
            );
        }
    }

    #[test]
    fn only_the_configured_words_stop_a_run() {
        let configured = vec!["basta".to_owned()];
        assert!(is_stop_word(None, "basta", &configured));
        assert!(!is_stop_word(None, "stop", &configured));
        assert!(
            !is_stop_word(None, "stop", &[]),
            "an empty list stops nothing, which is why configuration refuses one"
        );
    }

    #[test]
    fn splitting_counts_in_the_unit_the_service_enforces() {
        let text = "🦀".repeat(100);
        assert_eq!(split_message(&text, 100, TextUnit::Scalar).len(), 1);
        assert_eq!(split_message(&text, 100, TextUnit::Utf16).len(), 2);
        assert_eq!(
            split_message(&text, 100, TextUnit::Utf16).concat(),
            text,
            "no scalar is lost at a chunk boundary"
        );

        for unit in [TextUnit::Utf16, TextUnit::Scalar] {
            assert_eq!(
                split_message("", 4_096, unit),
                vec!["[empty response]".to_owned()],
                "every service refuses an empty post, so every unit answers the same way"
            );
        }
    }

    fn fenced(opener: &str, closer: &str, lines: usize, width: usize) -> String {
        let mut block = format!("{opener}\n");
        for line in 0..lines {
            block.push_str(&format!("{line:04} {}\n", "x".repeat(width)));
        }
        block.push_str(closer);
        block.push('\n');
        block
    }

    fn assert_fits(chunks: &[String], max_units: usize, unit: TextUnit) {
        for chunk in chunks {
            assert!(!chunk.is_empty(), "no service accepts an empty post");
            let units: usize = chunk.chars().map(|c| unit.weight(c)).sum();
            assert!(
                units <= max_units,
                "a chunk of {units} units exceeds {max_units}"
            );
        }
    }

    fn assert_balanced(chunks: &[String]) {
        for chunk in chunks {
            let delimiters = chunk
                .lines()
                .filter(|line| line.starts_with("```") || line.starts_with("~~~"))
                .count();
            assert_eq!(delimiters % 2, 0, "{chunk:?} leaves a fence open");
        }
    }

    fn rejoined(chunks: &[String], close: &str, reopen: &str) -> String {
        let last = chunks.len() - 1;
        chunks
            .iter()
            .enumerate()
            .map(|(index, chunk)| {
                let chunk = if index > 0 {
                    chunk
                        .strip_prefix(reopen)
                        .expect("a continuation reopens its fence")
                } else {
                    chunk
                };
                if index < last {
                    chunk.strip_suffix(close).expect("a cut block is closed")
                } else {
                    chunk
                }
            })
            .collect()
    }

    #[test]
    fn a_block_straddling_the_discord_limit_moves_whole_to_the_next_message() {
        let mut text = String::new();
        for (index, lines) in [(0, 8), (1, 8), (2, 16), (3, 9)] {
            text.push_str(&format!("Step {index} explains the next block.\n\n"));
            text.push_str(&fenced(&format!("```rust{index}"), "```", lines, 60));
            text.push('\n');
        }
        let third = text.find("```rust2").expect("third block");
        let third_end = third + text[third..].find("\n```\n").expect("third closer") + 5;
        assert!(
            third < 2_000 && third_end > 2_000,
            "the third block straddles the limit"
        );

        let chunks = split_message(&text, 2_000, TextUnit::Utf16);
        assert_fits(&chunks, 2_000, TextUnit::Utf16);
        assert_eq!(chunks.len(), 2);
        assert!(
            chunks[1].starts_with("```rust2\n"),
            "the block opens the next message"
        );
        assert!(chunks[0].ends_with("Step 2 explains the next block.\n\n"));
        assert_eq!(
            chunks.concat(),
            text,
            "a block that fits is moved, never rewritten"
        );
    }

    #[test]
    fn a_block_longer_than_a_chunk_is_closed_and_reopened_with_its_info_string() {
        let text = format!("Here it is:\n{}Done.\n", fenced("```python", "```", 60, 50));
        assert!(text.len() > 3_000);

        let chunks = split_message(&text, 2_000, TextUnit::Utf16);
        assert_fits(&chunks, 2_000, TextUnit::Utf16);
        assert_eq!(chunks.len(), 2);
        assert!(chunks[0].starts_with("Here it is:\n```python\n"));
        assert!(
            chunks[0].ends_with("x\n```"),
            "the cut is at a line inside the block"
        );
        assert!(chunks[1].starts_with("```python\n0"));
        assert!(chunks[1].ends_with("x\n```\nDone.\n"));
        assert_eq!(rejoined(&chunks, "```", "```python\n"), text);
    }

    #[test]
    fn a_tilde_fence_is_closed_and_reopened_with_tildes() {
        let text = fenced("~~~ sh", "~~~", 60, 50);
        let chunks = split_message(&text, 2_000, TextUnit::Utf16);
        assert_fits(&chunks, 2_000, TextUnit::Utf16);
        assert!(chunks[0].ends_with("\n~~~"));
        assert!(chunks[1].starts_with("~~~ sh\n"));
        assert_eq!(rejoined(&chunks, "~~~", "~~~ sh\n"), text);
    }

    #[test]
    fn three_backticks_inside_a_four_backtick_fence_do_not_close_it() {
        let mut inner = fenced("```rust", "```", 30, 50);
        inner.push_str(&inner.clone());
        let text = format!("````md\n{inner}````\n");

        let chunks = split_message(&text, 2_000, TextUnit::Utf16);
        assert_fits(&chunks, 2_000, TextUnit::Utf16);
        assert!(chunks.len() > 1);
        assert!(
            chunks[0].ends_with("\n````"),
            "the outer fence is the one closed"
        );
        assert!(chunks[1].starts_with("````md\n"));
        assert_eq!(rejoined(&chunks, "````", "````md\n"), text);
    }

    #[test]
    fn an_unterminated_fence_runs_to_the_end_of_the_text() {
        let mut text = fenced("```", "```", 60, 50);
        text.truncate(text.len() - "```\n".len());

        let chunks = split_message(&text, 2_000, TextUnit::Utf16);
        assert_fits(&chunks, 2_000, TextUnit::Utf16);
        assert!(chunks[0].ends_with("x\n```"));
        assert!(chunks[1].starts_with("```\n"));
        assert!(
            chunks[1].ends_with("x\n"),
            "the last chunk stays as unterminated as the answer"
        );
        assert_eq!(rejoined(&chunks, "```", "```\n"), text);

        let short = format!(
            "{}\n```\n{}",
            "intro ".repeat(300),
            "let x = 1;\n".repeat(30)
        );
        let chunks = split_message(&short, 2_000, TextUnit::Utf16);
        assert_eq!(chunks.len(), 2);
        assert!(
            chunks[1].starts_with("```\n"),
            "an unterminated block that fits moves whole"
        );
    }

    #[test]
    fn crlf_lines_are_cut_after_the_line_feed_and_reopen_with_their_ending() {
        let text = fenced("```rust", "```", 60, 50).replace('\n', "\r\n");
        let chunks = split_message(&text, 2_000, TextUnit::Utf16);
        assert_fits(&chunks, 2_000, TextUnit::Utf16);
        assert!(chunks[0].ends_with("x\r\n```"));
        assert!(chunks[1].starts_with("```rust\r\n0"));
        assert_eq!(rejoined(&chunks, "```", "```rust\r\n"), text);
    }

    #[test]
    fn fence_aware_chunks_respect_the_telegram_and_whatsapp_limit_in_their_units() {
        let text = format!(
            "🦀 intro\n{}",
            fenced("```diagram", "```", 160, 40).replace('x', "─")
        );
        for unit in [TextUnit::Utf16, TextUnit::Scalar] {
            let chunks = split_message(&text, 4_096, unit);
            assert_fits(&chunks, 4_096, unit);
            assert_eq!(chunks.len(), 2);
            assert!(chunks[1].starts_with("```diagram\n"));
            assert_eq!(rejoined(&chunks, "```", "```diagram\n"), text);
        }
    }

    #[test]
    fn a_line_longer_than_a_chunk_is_hard_split_inside_its_fence() {
        let text = format!("```\n{}\n```\n", "y".repeat(5_000));
        let chunks = split_message(&text, 2_000, TextUnit::Utf16);
        assert_fits(&chunks, 2_000, TextUnit::Utf16);
        assert_eq!(chunks.len(), 3);
        assert!(chunks[..2].iter().all(|chunk| chunk.ends_with("y\n```")));
        assert_eq!(rejoined(&chunks, "\n```", "```\n"), text);

        let mixed = format!(
            "```js\n{}\n```\n🦀\n~~~~\n{}\n~~~~\n",
            "🦀".repeat(70),
            "z".repeat(90)
        );
        for max_units in 2..120 {
            for unit in [TextUnit::Utf16, TextUnit::Scalar] {
                let chunks = split_message(&mixed, max_units, unit);
                assert_fits(&chunks, max_units, unit);
                if max_units >= 20 {
                    assert_balanced(&chunks);
                }
            }
        }
    }

    #[test]
    fn a_cut_never_lands_inside_a_fence_delimiter_line() {
        for body in [3_985, 3_986] {
            let text = format!("```\n{}\n```\nAfter.\n", "y".repeat(body));
            let chunks = split_message(&text, 2_000, TextUnit::Utf16);
            assert_fits(&chunks, 2_000, TextUnit::Utf16);
            assert_balanced(&chunks);
            let last = chunks.last().expect("a chunk");
            assert!(
                last.starts_with("```\ny"),
                "{last:?} reopens onto body text"
            );
            assert!(
                last.ends_with("y\n```\nAfter.\n"),
                "{last:?} keeps the real closer"
            );
            assert_eq!(rejoined(&chunks, "\n```", "```\n"), text);
        }
    }

    #[test]
    fn no_chunk_is_whitespace_only() {
        let leading = format!("\n\n{}", "y".repeat(3_000));
        let trailing = format!("{}\n \n", "y".repeat(2_000));
        for text in [leading.as_str(), trailing.as_str(), " \n\t\n"] {
            let chunks = split_message(text, 2_000, TextUnit::Utf16);
            assert!(
                chunks.iter().all(|chunk| !chunk.trim().is_empty()),
                "Discord refuses a blank post: {chunks:?}"
            );
        }
        assert_eq!(
            split_message(&leading, 2_000, TextUnit::Utf16).concat(),
            leading
        );
    }
}
