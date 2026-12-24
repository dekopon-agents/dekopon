#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]
use std::{collections::BTreeMap, fmt, io, time::Duration};

#[cfg(unix)]
use std::{
    env,
    os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
};

pub use dekopon_capability::{
    ContinuityPolicy, ConversationLevel, InvocationOutcome, InvocationResult,
};
pub use dekopon_core::{CallUsage, ProviderFailureDetail};

mod conversation;
#[cfg(unix)]
mod descriptor;
mod left_work;
#[cfg(unix)]
mod send_gate;
pub use left_work::{LeftWork, WorkLogin, WorkPhase, WorkSink};
#[cfg(unix)]
pub use send_gate::{SendDecision, SendGate};
pub mod gateway_control;
mod grant;
#[cfg(unix)]
pub use descriptor::DescriptorStream;
#[cfg(unix)]
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

pub use conversation::{
    Conversation, ConversationKind, ConversationKindMatch, ConversationMatch,
    ConversationMatchProblem, RouteKind,
};
use conversation::{
    bounded_scope_part, canonical_meta_decimal, canonical_positive_service_decimal,
    canonical_signed_decimal, canonical_slack_timestamp, canonical_unsigned_decimal,
};
use dekopon_core::{
    AgentId, AttestedSubject, CapabilityId, InvocationId, PrincipalId, ProviderId,
    SecretUseProposal, TraceId, TraceIdError, TransportId, github::GithubLogin,
};
use dekopon_provider_sdk::ProviderCapability;
pub use dekopon_provider_sdk::{CommandRunOutcome, ComponentFailure, Reuse};
pub use grant::{Grant, GrantId, PlanReading, Tally, UsageClasses};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
    time::timeout,
};

#[cfg(unix)]
use dekopon_core::Backoff;
#[cfg(unix)]
use tokio::net::UnixStream;

pub const PROTOCOL_VERSION: &str = "dekopon.dev/broker/v1alpha2";
pub const DEFAULT_MAX_FRAME_BYTES: usize = 2 * 1024 * 1024;
pub const HARD_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);
pub const ERROR_UNAUTHENTICATED: &str = "unauthenticated";
const ERROR_UNMAPPED_SUBJECT: &str = "unmapped-subject";
const ERROR_AGENT_DENIED: &str = "agent-denied";

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionRefusal {
    UnmappedSubject,
    AgentDenied { principal: PrincipalId },
    Other,
}

impl SessionRefusal {
    pub fn from_error(code: &str, message: &str) -> Result<Self, dekopon_core::IdentifierError> {
        match code {
            ERROR_UNMAPPED_SUBJECT => Ok(Self::UnmappedSubject),
            ERROR_AGENT_DENIED => message
                .parse()
                .map(|principal| Self::AgentDenied { principal }),
            _ => Ok(Self::Other),
        }
    }
}

pub const ERROR_INVALID_REQUEST: &str = "invalid-request";
pub const ERROR_FOREIGN_CAPABILITY: &str = "foreign-capability";
pub const ERROR_BROKER_UNAVAILABLE: &str = "broker-unavailable";

pub const ERROR_STORAGE_QUOTA: &str = "storage-quota";
pub const ERROR_STORAGE_BUSY: &str = "storage-busy";
pub const ERROR_STORAGE_TIMEOUT: &str = "storage-timeout";
pub const ERROR_STORAGE_CORRUPT: &str = "storage-corrupt";
pub const ERROR_STORAGE_IO: &str = "storage-io";
pub const ERROR_STORAGE_ABSENT: &str = "storage-absent";
// Covers every root the gateway's bounded scan of a moved group DM can list.
pub const MAX_CARRIED_THREADS: usize = 8_000;

pub const ERROR_CAPACITY_EXHAUSTED: &str = "capacity-exhausted";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ProtocolVersion {
    #[serde(rename = "dekopon.dev/broker/v1alpha2")]
    V1Alpha2,
    #[serde(rename = "dekopon.dev/broker/v1alpha3")]
    V1Alpha3,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TraceParent {
    trace: TraceId,
    parent_id: [u8; 8],
    flags: u8,
}

impl TraceParent {
    pub const fn new(
        trace_id: [u8; 16],
        parent_id: [u8; 8],
        flags: u8,
    ) -> Result<Self, TraceParentError> {
        let Ok(trace) = TraceId::new(trace_id) else {
            return Err(TraceParentError::ZeroTraceId);
        };
        if u64::from_be_bytes(parent_id) == 0 {
            return Err(TraceParentError::ZeroParentId);
        }
        Ok(Self {
            trace,
            parent_id,
            flags,
        })
    }

    #[must_use]
    pub const fn trace(&self) -> TraceId {
        self.trace
    }

    #[must_use]
    pub const fn trace_id(&self) -> [u8; 16] {
        self.trace.to_bytes()
    }

    #[must_use]
    pub const fn parent_id(&self) -> [u8; 8] {
        self.parent_id
    }

    #[must_use]
    pub const fn flags(&self) -> u8 {
        self.flags
    }
}

impl fmt::Display for TraceParent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "00-{}-", self.trace)?;
        for byte in self.parent_id {
            write!(formatter, "{byte:02x}")?;
        }
        write!(formatter, "-{:02x}", self.flags)
    }
}

impl std::str::FromStr for TraceParent {
    type Err = TraceParentError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut fields = value.split('-');
        let (Some(version), Some(trace), Some(parent), Some(flags), None) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return Err(TraceParentError::Malformed);
        };
        if version != "00" {
            return Err(TraceParentError::UnsupportedVersion {
                version: version.to_owned(),
            });
        }
        let trace = trace.parse::<TraceId>().map_err(|error| match error {
            TraceIdError::Zero => TraceParentError::ZeroTraceId,
            TraceIdError::Malformed => TraceParentError::Malformed,
        })?;
        let mut parent_id = [0_u8; 8];
        decode_hex(parent, &mut parent_id)?;
        let mut flag_byte = [0_u8; 1];
        decode_hex(flags, &mut flag_byte)?;
        Self::new(trace.to_bytes(), parent_id, flag_byte[0])
    }
}

#[allow(
    clippy::map_err_ignore,
    reason = "the guards below already proved exact width and all-lowercase ASCII hex, so the \
              digit-pair ParseIntError is unreachable"
)]
fn decode_hex(text: &str, output: &mut [u8]) -> Result<(), TraceParentError> {
    if text.len() != output.len() * 2 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(TraceParentError::Malformed);
    }
    // Uppercase hex is rejected: W3C specifies lowercase, and accepting both would let one logical
    // context serialize two ways.
    if text.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err(TraceParentError::Malformed);
    }
    for (index, slot) in output.iter_mut().enumerate() {
        let start = index * 2;
        *slot = u8::from_str_radix(&text[start..start + 2], 16)
            .map_err(|_| TraceParentError::Malformed)?;
    }
    Ok(())
}

impl Serialize for TraceParent {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for TraceParent {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum TraceParentError {
    #[error("traceparent must be `00-<32 hex>-<16 hex>-<2 hex>`")]
    Malformed,
    #[error("unsupported traceparent version {version:?}; only `00` is accepted")]
    UnsupportedVersion { version: String },
    #[error("traceparent trace identifier must not be all zeroes")]
    ZeroTraceId,
    #[error("traceparent parent identifier must not be all zeroes")]
    ZeroParentId,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct InvocationRequest {
    pub id: InvocationId,
    pub capability: CapabilityId,
    pub trace_parent: TraceParent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_use: Option<SecretUseProposal>,
    pub input: Value,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ChatTransportKind {
    Fauxlack,
    Slack,
    Discord,
    Telegram,
    Whatsapp,
    Github,
    Local,
}

impl fmt::Display for ChatTransportKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Fauxlack => "fauxlack",
            Self::Slack => "slack",
            Self::Discord => "discord",
            Self::Telegram => "telegram",
            Self::Whatsapp => "whatsapp",
            Self::Github => "github",
            Self::Local => "local",
        })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Trigger {
    Message,
    Wake,
    Probe,
    Job,
}

impl Trigger {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Message => "message",
            Self::Wake => "wake",
            Self::Probe => "probe",
            Self::Job => "job",
        }
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ChatScopeClaim {
    pub transport: TransportId,
    pub kind: ChatTransportKind,
    pub conversation: Conversation,
    pub trigger: Trigger,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<DeliveryIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub participant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github: Option<dekopon_core::github::GithubBatch>,
    // Absent means `thread`, so claims from an older gateway keep their meaning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<ConversationLevel>,
}

impl fmt::Debug for ChatScopeClaim {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ChatScopeClaim([REDACTED])")
    }
}

impl ChatScopeClaim {
    #[must_use]
    pub fn is_bounded(&self) -> bool {
        self.conversation.is_bounded()
            && self.participant.as_deref().is_none_or(|handle| {
                handle
                    .strip_prefix('p')
                    .and_then(|n| n.parse::<u8>().ok())
                    .is_some_and(|n| n > 0 && handle == format!("p{n}"))
            })
    }
}

fn deserialize_scope_part<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = deserialize_bounded_string::<D, 256>(deserializer)?;
    bounded_scope_part(&value)
        .then_some(value)
        .ok_or_else(|| serde::de::Error::custom("chat scope part is not canonical"))
}

fn deserialize_bounded_string<'de, D, const MAXIMUM: usize>(
    deserializer: D,
) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Visitor<const MAXIMUM: usize>;

    impl<'de, const MAXIMUM: usize> serde::de::Visitor<'de> for Visitor<MAXIMUM> {
        type Value = String;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "a string no longer than {MAXIMUM} bytes")
        }

        fn visit_borrowed_str<E>(self, value: &'de str) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            self.visit_str(value)
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            if value.len() > MAXIMUM {
                return Err(E::invalid_length(value.len(), &self));
            }
            Ok(value.to_owned())
        }

        fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            if value.len() > MAXIMUM {
                return Err(E::invalid_length(value.len(), &self));
            }
            Ok(value)
        }
    }

    deserializer.deserialize_string(Visitor::<MAXIMUM>)
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Attestation {
    pub subjects: AttestedSubject,
    pub agent: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<ChatScopeClaim>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invocation: Option<InvocationId>,
}

impl fmt::Debug for Attestation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Attestation([REDACTED])")
    }
}

impl Attestation {
    #[must_use]
    pub const fn for_subject(subjects: AttestedSubject, agent: AgentId) -> Self {
        Self {
            subjects,
            agent,
            scope: None,
            invocation: None,
        }
    }

    #[must_use]
    pub const fn for_chat(
        subjects: AttestedSubject,
        agent: AgentId,
        scope: ChatScopeClaim,
    ) -> Self {
        Self {
            subjects,
            agent,
            scope: Some(scope),
            invocation: None,
        }
    }

    #[must_use]
    pub fn bound_to(&self, invocation: InvocationId) -> Self {
        Self {
            invocation: Some(invocation),
            ..self.clone()
        }
    }

    #[must_use]
    pub fn is_well_formed(&self) -> bool {
        self.scope.as_ref().is_none_or(ChatScopeClaim::is_bounded)
    }

    #[must_use]
    pub fn binds(&self, invocation: &InvocationId) -> bool {
        self.invocation.as_ref() == Some(invocation)
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(
    tag = "kind",
    deny_unknown_fields,
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum DeliveryIdentity {
    Fauxlack {
        #[serde(deserialize_with = "deserialize_scope_part")]
        channel: String,
        #[serde(deserialize_with = "deserialize_scope_part")]
        message: String,
    },
    Github {
        #[serde(deserialize_with = "deserialize_scope_part")]
        delivery: String,
    },
    Slack {
        #[serde(deserialize_with = "deserialize_scope_part")]
        channel: String,
        #[serde(deserialize_with = "deserialize_scope_part")]
        timestamp: String,
    },
    Discord {
        #[serde(deserialize_with = "deserialize_scope_part")]
        channel: String,
        #[serde(deserialize_with = "deserialize_scope_part")]
        message: String,
    },
    Telegram {
        #[serde(deserialize_with = "deserialize_signed_service_decimal")]
        chat: String,
        #[serde(
            default,
            deserialize_with = "deserialize_optional_positive_service_decimal"
        )]
        topic: Option<String>,
        #[serde(deserialize_with = "deserialize_positive_service_decimal")]
        message: String,
    },
    Whatsapp {
        #[serde(deserialize_with = "deserialize_meta_decimal")]
        waba: String,
        #[serde(deserialize_with = "deserialize_meta_decimal")]
        phone_number: String,
        #[serde(deserialize_with = "deserialize_whatsapp_message_id")]
        message: String,
    },
    Local {
        transport: TransportId,
        #[serde(deserialize_with = "deserialize_scope_part")]
        conversation: String,
        #[serde(deserialize_with = "deserialize_scope_part")]
        boot_nonce: String,
        connection: u64,
        sequence: u64,
    },
}

impl fmt::Debug for DeliveryIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeliveryIdentity([REDACTED])")
    }
}

impl DeliveryIdentity {
    #[must_use]
    pub fn is_canonical_for(&self, scope: &ChatScopeClaim) -> bool {
        let conversation = &scope.conversation;
        let kind = match self {
            Self::Fauxlack { .. } => ChatTransportKind::Fauxlack,
            Self::Slack { .. } => ChatTransportKind::Slack,
            Self::Discord { .. } => ChatTransportKind::Discord,
            Self::Telegram { .. } => ChatTransportKind::Telegram,
            Self::Whatsapp { .. } => ChatTransportKind::Whatsapp,
            Self::Github { .. } => ChatTransportKind::Github,
            Self::Local { .. } => ChatTransportKind::Local,
        };
        if kind != scope.kind {
            return false;
        }
        match self {
            Self::Fauxlack { channel, message } => {
                channel == &conversation.id && conversation::canonical_fauxlack_message(message)
            }
            Self::Github { delivery } => bounded_scope_part(delivery),
            Self::Slack { channel, timestamp } => {
                channel == &conversation.id && canonical_slack_timestamp(timestamp)
            }
            Self::Discord { channel, message } => {
                // A Discord thread is itself the channel its messages post in, so delivery names
                // the thread while the conversation's id names the parent.
                channel == conversation.api_channel(ChatTransportKind::Discord)
                    && canonical_unsigned_decimal(channel)
                    && canonical_unsigned_decimal(message)
            }
            Self::Telegram {
                chat,
                topic,
                message,
            } => {
                chat == &conversation.id
                    && canonical_signed_decimal(chat)
                    && topic.as_deref() == conversation.thread.as_deref()
                    && topic
                        .as_deref()
                        .is_none_or(canonical_positive_service_decimal)
                    && canonical_positive_service_decimal(message)
            }
            Self::Whatsapp {
                waba,
                phone_number,
                message,
            } => {
                conversation.container.as_deref() == Some(&format!("{waba}:{phone_number}"))
                    && canonical_meta_decimal(waba)
                    && canonical_meta_decimal(phone_number)
                    && canonical_whatsapp_message_id(message)
            }
            Self::Local {
                transport,
                conversation: named,
                boot_nonce,
                connection,
                sequence,
            } => {
                transport == &scope.transport
                    && named == &conversation.key()
                    && boot_nonce.len() == 32
                    && boot_nonce
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                    && *connection > 0
                    && *sequence > 0
            }
        }
    }
}

fn deserialize_whatsapp_message_id<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = deserialize_bounded_string::<D, 256>(deserializer)?;
    canonical_whatsapp_message_id(&value)
        .then_some(value)
        .ok_or_else(|| serde::de::Error::custom("WhatsApp message ID is not canonical"))
}

fn canonical_whatsapp_message_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn deserialize_meta_decimal<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = deserialize_bounded_string::<D, 64>(deserializer)?;
    canonical_meta_decimal(&value)
        .then_some(value)
        .ok_or_else(|| serde::de::Error::custom("identifier is not a canonical Meta decimal"))
}

fn deserialize_positive_service_decimal<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = deserialize_bounded_string::<D, 256>(deserializer)?;
    canonical_positive_service_decimal(&value)
        .then_some(value)
        .ok_or_else(|| serde::de::Error::custom("identifier is outside the positive service range"))
}

fn deserialize_signed_service_decimal<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = deserialize_bounded_string::<D, 256>(deserializer)?;
    canonical_signed_decimal(&value)
        .then_some(value)
        .ok_or_else(|| serde::de::Error::custom("identifier is outside the signed service range"))
}

fn deserialize_optional_positive_service_decimal<'de, D>(
    deserializer: D,
) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct OptionalServiceDecimal;

    impl<'de> serde::de::Visitor<'de> for OptionalServiceDecimal {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("null or a canonical positive signed-service identifier")
        }

        fn visit_none<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_unit<E>(self) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(None)
        }

        fn visit_some<Inner>(self, deserializer: Inner) -> Result<Self::Value, Inner::Error>
        where
            Inner: serde::Deserializer<'de>,
        {
            deserialize_positive_service_decimal(deserializer).map(Some)
        }
    }

    deserializer.deserialize_option(OptionalServiceDecimal)
}

const MAX_DELIVERED_TURN_TEXT_BYTES: usize = 64 * 1024;

#[derive(Clone, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct DeliveredAnswer(String);

impl DeliveredAnswer {
    #[must_use]
    pub fn accepted_by_transport(text: String) -> Self {
        Self(text)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DeliveredTurnRequest {
    pub id: InvocationId,
    pub trace_parent: TraceParent,
    pub delivery: DeliveryIdentity,
    #[serde(deserialize_with = "deserialize_turn_text")]
    user: String,
    #[serde(deserialize_with = "deserialize_delivered_answer")]
    assistant: DeliveredAnswer,
}

impl fmt::Debug for DeliveredTurnRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeliveredTurnRequest([REDACTED])")
    }
}

impl DeliveredTurnRequest {
    #[must_use]
    pub fn new(
        id: InvocationId,
        trace_parent: TraceParent,
        delivery: DeliveryIdentity,
        mut user: String,
        assistant: DeliveredAnswer,
    ) -> Self {
        let budget = MAX_DELIVERED_TURN_TEXT_BYTES.saturating_sub(assistant.0.len());
        if user.len() > budget {
            const MARKER: &str = "[…]";
            user.truncate(user.floor_char_boundary(budget.saturating_sub(MARKER.len())));
            user.push_str(MARKER);
        }
        Self {
            id,
            trace_parent,
            delivery,
            user,
            assistant,
        }
    }

    #[must_use]
    pub fn user(&self) -> &str {
        &self.user
    }

    #[must_use]
    pub fn assistant(&self) -> &DeliveredAnswer {
        &self.assistant
    }

    #[must_use]
    pub fn is_bounded(&self) -> bool {
        self.user
            .len()
            .checked_add(self.assistant.0.len())
            .is_some_and(|bytes| bytes <= MAX_DELIVERED_TURN_TEXT_BYTES)
    }
}

fn deserialize_turn_text<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    deserialize_bounded_string::<D, MAX_DELIVERED_TURN_TEXT_BYTES>(deserializer)
}

fn deserialize_delivered_answer<'de, D>(deserializer: D) -> Result<DeliveredAnswer, D::Error>
where
    D: serde::Deserializer<'de>,
{
    deserialize_turn_text(deserializer).map(DeliveredAnswer)
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ChatMemorySurface {
    pub max_lookback_turns: u32,
    pub prompt_note: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionParticipant {
    pub principal: PrincipalId,
    pub github_login: Option<GithubLogin>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SessionSurface {
    pub capabilities: Vec<AvailableCapability>,
    pub command_words: Vec<String>,
    pub command_word_help: BTreeMap<String, String>,
    pub chat_memory: Option<ChatMemorySurface>,
    pub continuity_policy: ContinuityPolicy,
    pub participant: Option<SessionParticipant>,
    pub space: Option<Vec<CapabilityId>>,
    pub retired_workspaces: Vec<RetiredWorkspace>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RetiredWorkspace {
    pub generation: String,
    pub at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<ProviderId>,
    pub empty: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AvailableCapability {
    pub provider: ProviderId,
    pub capability: ProviderCapability,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RequestEnvelope {
    pub api_version: ProtocolVersion,
    pub request: BrokerRequest,
}

impl RequestEnvelope {
    #[must_use]
    pub const fn capabilities(
        attestation: Option<Attestation>,
        trace_parent: Option<TraceParent>,
    ) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            request: BrokerRequest::Capabilities {
                attestation,
                trace_parent,
            },
        }
    }

    #[must_use]
    pub const fn invoke(
        attestation: Option<Attestation>,
        invocation: InvocationRequest,
        assets: Vec<AssetRow>,
        sends_remaining: u8,
        streams: Option<StreamDescriptors>,
    ) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            request: BrokerRequest::Invoke {
                attestation,
                invocation,
                assets,
                sends_remaining,
                streams,
            },
        }
    }

    #[must_use]
    pub const fn settle(write: HeldWrite) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            request: BrokerRequest::Settle { write },
        }
    }

    #[must_use]
    pub fn upcall_result(exit: UpcallExit) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            request: BrokerRequest::UpcallResult {
                status: exit.status,
                stderr: exit.stderr,
                usage: exit.usage,
            },
        }
    }

    #[must_use]
    pub const fn record_delivered_turn(
        attestation: Attestation,
        turn: DeliveredTurnRequest,
    ) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            request: BrokerRequest::RecordDeliveredTurn { attestation, turn },
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "operation", deny_unknown_fields, rename_all = "camelCase")]
pub enum BrokerRequest {
    Capabilities {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attestation: Option<Attestation>,
        #[serde(
            default,
            rename = "traceParent",
            skip_serializing_if = "Option::is_none"
        )]
        trace_parent: Option<TraceParent>,
    },
    Run {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attestation: Option<Attestation>,
        #[serde(rename = "traceParent")]
        trace_parent: TraceParent,
        invocation: InvocationId,
        word: String,
        argv: Vec<Arg>,
        #[serde(default)]
        assets: Vec<AssetRow>,
        #[serde(rename = "sendsRemaining")]
        sends_remaining: u8,
        streams: StreamDescriptors,
        #[serde(
            default,
            rename = "holdCommit",
            skip_serializing_if = "std::ops::Not::not"
        )]
        hold_commit: bool,
    },
    Invoke {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attestation: Option<Attestation>,
        invocation: InvocationRequest,
        #[serde(default)]
        assets: Vec<AssetRow>,
        #[serde(default, rename = "sendsRemaining")]
        sends_remaining: u8,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        streams: Option<StreamDescriptors>,
    },
    RecordDeliveredTurn {
        attestation: Attestation,
        turn: DeliveredTurnRequest,
    },
    CarryWorkspace {
        attestation: Attestation,
        #[serde(rename = "traceParent")]
        trace_parent: TraceParent,
        from: String,
        #[serde(rename = "movedAtMicros")]
        moved_at_micros: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        threads: Vec<String>,
    },
    // The frame carries one descriptor: the file whose first `bytes` bytes are kept.
    SpoolOutput {
        attestation: Attestation,
        #[serde(rename = "traceParent")]
        trace_parent: TraceParent,
        name: String,
        bytes: u64,
    },
    UpcallResult {
        status: u8,
        stderr: String,
        usage: ChildUsage,
    },
    Settle {
        write: HeldWrite,
    },
    WouldPass {
        attestation: Attestation,
        #[serde(rename = "traceParent")]
        trace_parent: TraceParent,
        invocation: InvocationId,
        question: SendQuestion,
    },
    // Prepare compares the active digest; its response names the newly prepared digest.
    PrepareGeneration {
        digest: String,
    },
    CommitGeneration {
        digest: String,
    },
    AbortGeneration {
        digest: String,
    },
    ObserveGeneration,
    ManageSpools {
        action: SpoolOperation,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SendQuestion {
    pub provider: ProviderId,
    pub capability: CapabilityId,
    pub requests: Vec<AskedRequest>,
}

impl SendQuestion {
    pub const MAX_REQUESTS: usize = 64;
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AskedRequest {
    pub method: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub body: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum SpoolOperation {
    List {
        before: std::time::SystemTime,
        after: Option<String>,
    },
    Remove {
        id: String,
    },
}

impl BrokerRequest {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        match self {
            Self::Run { argv, assets, .. } => {
                if assets.len() > MAX_ASSET_DESCRIPTORS {
                    return Err(ProtocolError::TooManyAssetRows);
                }
                let mut named = [false; MAX_ASSET_DESCRIPTORS];
                for argument in argv {
                    match argument {
                        Arg::Text(_) => {}
                        Arg::Asset(index) => {
                            let index = usize::from(index.0);
                            if index >= assets.len() {
                                return Err(ProtocolError::UnknownAssetIndex);
                            }
                            named[index] = true;
                        }
                    }
                }
                let mut ids = std::collections::BTreeSet::new();
                for (index, row) in assets.iter().enumerate() {
                    if !ids.insert(row.id) {
                        return Err(ProtocolError::DuplicateAssetRow);
                    }
                    if !named[index] {
                        return Err(ProtocolError::UnreferencedAsset);
                    }
                }
                Ok(())
            }
            Self::Invoke { assets, .. } if assets.len() > MAX_ASSET_ROWS => {
                Err(ProtocolError::TooManyAssetRows)
            }
            Self::WouldPass { question, .. }
                if question.requests.len() > SendQuestion::MAX_REQUESTS =>
            {
                Err(ProtocolError::TooManyAskedRequests)
            }
            Self::SpoolOutput { bytes, .. } if *bytes > dekopon_core::MAX_SPOOLED_OUTPUT_BYTES => {
                Err(ProtocolError::SpoolTooLarge)
            }
            Self::PrepareGeneration { digest }
            | Self::CommitGeneration { digest }
            | Self::AbortGeneration { digest }
                if !valid_generation_digest(digest) =>
            {
                Err(ProtocolError::InvalidGenerationDigest)
            }
            Self::Invoke { .. }
            | Self::Capabilities { .. }
            | Self::RecordDeliveredTurn { .. }
            | Self::CarryWorkspace { .. }
            | Self::ManageSpools { .. }
            | Self::SpoolOutput { .. }
            | Self::UpcallResult { .. }
            | Self::Settle { .. }
            | Self::WouldPass { .. }
            | Self::PrepareGeneration { .. }
            | Self::CommitGeneration { .. }
            | Self::AbortGeneration { .. }
            | Self::ObserveGeneration => Ok(()),
        }
    }
}

fn valid_generation_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum HeldWrite {
    Commit,
    Discard,
}

pub struct RunRequest {
    pub invocation: InvocationId,
    pub trace_parent: TraceParent,
    pub word: String,
    pub argv: Vec<Arg>,
}

#[cfg(unix)]
pub struct RunResponse {
    pub outcome: RunOutcome,
    pub descriptors: Vec<OwnedFd>,
}

#[cfg(unix)]
pub enum RunReply {
    Done(RunResponse),
    Held(HeldRun),
}

#[cfg(unix)]
pub struct HeldRun {
    pub capability: CapabilityId,
    pub input: Value,
    pub secret_use: Option<SecretUseProposal>,
    pub usage: Option<CallUsage>,
    stream: DescriptorStream,
    limits: FrameLimits,
}

#[cfg(unix)]
impl HeldRun {
    // Dropping a held run closes its socket, and the broker discards the write.
    pub async fn settle(mut self, write: HeldWrite) -> Result<RunResponse, ClientError> {
        // A broker whose hold already expired has written its answer and closed; read it anyway.
        let sent = self
            .stream
            .write_frame(&RequestEnvelope::settle(write), &[], self.limits)
            .await;
        let received = self
            .stream
            .read_frame_when_ready::<ResponseEnvelope>(self.limits)
            .await
            .and_then(|(response, descriptors)| {
                validate_response_descriptors(&response.response, descriptors.len())?;
                Ok((response.response, descriptors))
            });
        let (response, descriptors) = match (received, sent) {
            (Ok(received), _) => received,
            (Err(_), Err(source)) | (Err(source), Ok(())) => return Err(response_failure(source)),
        };
        match response {
            BrokerResponse::Ran { outcome } => run_response(outcome, descriptors),
            BrokerResponse::Error { code, message } => Err(ClientError::Remote { code, message }),
            BrokerResponse::Capabilities { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => Err(ClientError::UnexpectedResponse),
        }
    }
}

#[cfg(unix)]
fn run_response(
    outcome: RunOutcome,
    descriptors: Vec<OwnedFd>,
) -> Result<RunResponse, ClientError> {
    match outcome {
        RunOutcome::Held { .. } => Err(ClientError::UnexpectedResponse),
        outcome @ (RunOutcome::Rendered { .. }
        | RunOutcome::Refused { .. }
        | RunOutcome::NotFound
        | RunOutcome::Invoked { .. }) => Ok(RunResponse {
            outcome,
            descriptors,
        }),
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Arg {
    Text(String),
    Asset(AssetIndex),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(try_from = "u8", into = "u8")]
pub struct AssetIndex(u8);

impl AssetIndex {
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }
}

impl TryFrom<u8> for AssetIndex {
    type Error = ProtocolError;
    fn try_from(index: u8) -> Result<Self, Self::Error> {
        if usize::from(index) < MAX_ASSET_DESCRIPTORS {
            Ok(Self(index))
        } else {
            Err(ProtocolError::UnknownAssetIndex)
        }
    }
}

impl From<AssetIndex> for u8 {
    fn from(index: AssetIndex) -> Self {
        index.0
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
#[expect(
    clippy::large_enum_variant,
    reason = "the frozen wire contract keeps InvocationResult inline"
)]
pub enum RunOutcome {
    Rendered {
        stdout: String,
        stderr: String,
        status: u8,
    },
    Refused {
        error: ComponentFailure,
    },
    NotFound,
    Invoked {
        capability: CapabilityId,
        input: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        secret_use: Option<SecretUseProposal>,
        result: InvocationResult,
        #[serde(default)]
        attached: Vec<NewAsset>,
        #[serde(default)]
        removed: Vec<u64>,
        #[serde(default)]
        sent: Vec<u64>,
    },
    // The guest succeeded and its committed workspace writes wait for a `Settle` on this socket.
    Held {
        capability: CapabilityId,
        input: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        secret_use: Option<SecretUseProposal>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<CallUsage>,
    },
}

#[must_use]
pub fn pre_execution_denial(capability: &str, mut reason: String) -> String {
    match capability {
        "gateway-control.agent.spawn" => {
            reason.push_str("\nrun `dekopon agent models` to see what you can use")
        }
        gateway_control::MESSAGE_CAPABILITY => reason.push_str(
            "\ncheck a subagent with jobs, or put a question for the agent that started you in your final answer",
        ),
        _ => {}
    }
    reason
}

pub const MAX_ASSET_ROWS: usize = MAX_ASSET_DESCRIPTORS;
pub const MAX_ASSET_DESCRIPTORS: usize = 5;
pub const MAX_DECODED_INPUT_BYTES: usize =
    MAX_ASSET_DESCRIPTORS * dekopon_core::asset::MAX_DECODED_DOCUMENT_BYTES;
pub const MAX_STREAM_DESCRIPTORS: usize = 2;
pub const MAX_DESCRIPTORS_PER_FRAME: usize = 8;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct StreamDescriptors {
    pub stdin: bool,
}

impl StreamDescriptors {
    #[must_use]
    pub const fn count(self) -> usize {
        if self.stdin { 2 } else { 1 }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum UpcallStdin {
    None,
    Inherit,
    Reader,
}

impl UpcallStdin {
    #[must_use]
    pub const fn descriptor_count(self) -> usize {
        match self {
            Self::None => 1,
            Self::Inherit | Self::Reader => 2,
        }
    }

    fn check(self, count: usize) -> Result<(), ProtocolError> {
        match count.cmp(&self.descriptor_count()) {
            std::cmp::Ordering::Less => Err(ProtocolError::MissingStreamDescriptors),
            std::cmp::Ordering::Greater => Err(ProtocolError::UnexpectedDescriptors),
            std::cmp::Ordering::Equal => Ok(()),
        }
    }
}

#[cfg(unix)]
#[derive(Debug)]
pub struct UpcallStreams {
    pub stdout: OwnedFd,
    pub stdin: Option<OwnedFd>,
}

#[cfg(unix)]
impl UpcallStreams {
    pub fn receive(stdin: UpcallStdin, descriptors: Vec<OwnedFd>) -> Result<Self, ProtocolError> {
        stdin.check(descriptors.len())?;
        let mut descriptors = descriptors.into_iter().map(stream_socket);
        let stdout = descriptors
            .next()
            .ok_or(ProtocolError::MissingStreamDescriptors)??;
        Ok(Self {
            stdout,
            stdin: descriptors.next().transpose()?,
        })
    }

    #[must_use]
    pub fn descriptors(&self) -> Vec<BorrowedFd<'_>> {
        std::iter::once(self.stdout.as_fd())
            .chain(self.stdin.as_ref().map(AsFd::as_fd))
            .collect()
    }
}

#[cfg(unix)]
#[derive(Debug)]
pub struct Upcall {
    pub parent: InvocationId,
    pub script: String,
    pub trace_parent: Option<TraceParent>,
    pub streams: UpcallStreams,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpcallExit {
    pub status: u8,
    pub stderr: String,
    pub usage: ChildUsage,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ChildUsage {
    pub wall_micros: u64,
    pub fuel: u64,
    pub peak_memory_bytes: u64,
    pub calls: u32,
}

#[cfg(unix)]
fn stream_socket(descriptor: OwnedFd) -> Result<OwnedFd, ProtocolError> {
    let file = std::fs::File::from(descriptor);
    let socket = file
        .metadata()
        .map_err(|source| ProtocolError::Io { source })?
        .file_type()
        .is_socket();
    if socket
        && rustix::net::sockopt::socket_type(&file).map_err(|source| ProtocolError::Io {
            source: source.into(),
        })? == rustix::net::SocketType::STREAM
    {
        Ok(OwnedFd::from(file))
    } else {
        Err(ProtocolError::UnexpectedDescriptors)
    }
}

#[cfg(unix)]
#[derive(Debug)]
pub struct Streams {
    pub stdin: Option<OwnedFd>,
    pub stdout: OwnedFd,
}

#[cfg(unix)]
impl Streams {
    #[must_use]
    pub const fn descriptors(&self) -> StreamDescriptors {
        StreamDescriptors {
            stdin: self.stdin.is_some(),
        }
    }

    pub fn split_from(
        descriptors: &mut Vec<OwnedFd>,
        shape: StreamDescriptors,
    ) -> Result<Self, ProtocolError> {
        let stdout = descriptors
            .pop()
            .ok_or(ProtocolError::MissingStreamDescriptors)?;
        let stdin = if shape.stdin {
            Some(
                descriptors
                    .pop()
                    .ok_or(ProtocolError::MissingStreamDescriptors)?,
            )
        } else {
            None
        };
        if descriptors.len() > MAX_ASSET_DESCRIPTORS {
            return Err(ProtocolError::TooManyDescriptors);
        }
        Ok(Self { stdin, stdout })
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AssetRow {
    pub id: u64,
    pub content_type: String,
    pub encoding: AssetEncoding,
    pub bytes: Option<u64>,
    pub origin: String,
    pub sent: bool,
    // Some, even empty, says the gateway can retain a derivation of this asset's result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub derived: Option<Vec<DerivedAsset>>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Derivation {
    pub source: u64,
    pub key: String,
    pub stdout: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DerivedAsset {
    pub id: u64,
    pub derivation: Derivation,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AssetEncoding {
    Identity,
    Base64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct NewAsset {
    pub descriptor: u32,
    pub content_type: String,
    pub encoding: AssetEncoding,
    pub bytes: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub derivation: Option<Derivation>,
}

#[cfg(unix)]
#[derive(Debug, Default)]
pub struct InvokeAssets {
    pub rows: Vec<AssetRow>,
    pub sends_remaining: u8,
    pub descriptors: Vec<OwnedFd>,
    pub streams: Option<Streams>,
}

#[cfg(unix)]
#[derive(Debug)]
pub struct AssetInvocationOutcome {
    pub result: InvocationResult,
    pub attached: Vec<NewAsset>,
    pub removed: Vec<u64>,
    pub sent: Vec<u64>,
    pub descriptors: Vec<OwnedFd>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ResponseEnvelope {
    pub api_version: ProtocolVersion,
    pub response: BrokerResponse,
}

impl ResponseEnvelope {
    #[must_use]
    pub fn with_continuity_policy(mut self, policy: ContinuityPolicy) -> Self {
        match &mut self.response {
            BrokerResponse::Capabilities {
                continuity_policy, ..
            } => *continuity_policy = policy,
            BrokerResponse::Ran { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Error { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => {}
        }
        self
    }

    #[must_use]
    pub fn with_github_login(mut self, login: Option<GithubLogin>) -> Self {
        match &mut self.response {
            BrokerResponse::Capabilities { github_login, .. } => *github_login = login,
            BrokerResponse::Ran { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Error { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => {}
        }
        self
    }

    #[must_use]
    pub fn with_space(mut self, grants: Option<Vec<CapabilityId>>) -> Self {
        match &mut self.response {
            BrokerResponse::Capabilities { space, .. } => *space = grants,
            BrokerResponse::Ran { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Error { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => {}
        }
        self
    }

    #[must_use]
    pub fn with_retired_workspaces(mut self, retired: Vec<RetiredWorkspace>) -> Self {
        match &mut self.response {
            BrokerResponse::Capabilities {
                retired_workspaces, ..
            } => *retired_workspaces = retired,
            BrokerResponse::Ran { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Error { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => {}
        }
        self
    }

    #[must_use]
    pub const fn capabilities(
        capabilities: Vec<AvailableCapability>,
        command_words: Vec<String>,
        command_word_help: BTreeMap<String, String>,
    ) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Capabilities {
                workspace_lease: false,
                capabilities,
                command_words,
                command_word_help,
                chat_memory: None,
                principal: None,
                github_login: None,
                space: None,
                continuity_policy: ContinuityPolicy::Paranoid,
                retired_workspaces: Vec::new(),
            },
        }
    }

    #[must_use]
    pub const fn chat_capabilities(
        capabilities: Vec<AvailableCapability>,
        command_words: Vec<String>,
        command_word_help: BTreeMap<String, String>,
        chat_memory: Option<ChatMemorySurface>,
        principal: Option<PrincipalId>,
    ) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Capabilities {
                workspace_lease: false,
                capabilities,
                command_words,
                command_word_help,
                chat_memory,
                principal,
                github_login: None,
                space: None,
                continuity_policy: ContinuityPolicy::Paranoid,
                retired_workspaces: Vec::new(),
            },
        }
    }

    #[must_use]
    pub const fn command_run(result: CommandRunOutcome) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::CommandRun { result },
        }
    }

    #[must_use]
    pub const fn invocation(
        result: InvocationResult,
        attached: Vec<NewAsset>,
        removed: Vec<u64>,
        sent: Vec<u64>,
    ) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Invocation {
                result,
                attached,
                removed,
                sent,
            },
        }
    }

    // A carry and a spool answer with an existing variant so exhaustive response matches stay as
    // they are.
    #[must_use]
    pub const fn carried() -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Ran {
                outcome: RunOutcome::Rendered {
                    stdout: String::new(),
                    stderr: String::new(),
                    status: 0,
                },
            },
        }
    }

    #[must_use]
    pub const fn spooled(path: String) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Ran {
                outcome: RunOutcome::Rendered {
                    stdout: path,
                    stderr: String::new(),
                    status: 0,
                },
            },
        }
    }

    #[must_use]
    pub fn session_refused(refusal: &SessionRefusal) -> Self {
        match refusal {
            SessionRefusal::UnmappedSubject => {
                Self::error(ERROR_UNMAPPED_SUBJECT, "subject is not mapped")
            }
            SessionRefusal::AgentDenied { principal } => {
                Self::error(ERROR_AGENT_DENIED, principal.as_str())
            }
            SessionRefusal::Other => Self::error(
                ERROR_UNAUTHENTICATED,
                "attestation refused: no attestor authority for this subject",
            ),
        }
    }

    #[must_use]
    pub fn error(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            api_version: ProtocolVersion::V1Alpha2,
            response: BrokerResponse::Error {
                code: code.into(),
                message: message.into(),
            },
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "type", deny_unknown_fields, rename_all = "camelCase")]
pub enum BrokerResponse {
    Spools {
        entries: Vec<dekopon_core::spool::SpoolInfo>,
    },
    Ran {
        outcome: RunOutcome,
    },
    Capabilities {
        #[serde(
            default,
            skip_serializing_if = "std::ops::Not::not",
            rename = "workspaceLease"
        )]
        workspace_lease: bool,
        capabilities: Vec<AvailableCapability>,
        #[serde(default)]
        command_words: Vec<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        command_word_help: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chat_memory: Option<ChatMemorySurface>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        principal: Option<PrincipalId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        github_login: Option<GithubLogin>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        space: Option<Vec<CapabilityId>>,
        #[serde(default, skip_serializing_if = "ContinuityPolicy::is_paranoid")]
        continuity_policy: ContinuityPolicy,
        #[serde(
            default,
            skip_serializing_if = "Vec::is_empty",
            rename = "retiredWorkspaces"
        )]
        retired_workspaces: Vec<RetiredWorkspace>,
    },
    Invocation {
        result: InvocationResult,
        #[serde(default)]
        attached: Vec<NewAsset>,
        #[serde(default)]
        removed: Vec<u64>,
        #[serde(default)]
        sent: Vec<u64>,
    },
    CommandRun {
        result: CommandRunOutcome,
    },
    Upcall {
        parent: InvocationId,
        script: String,
        #[serde(
            default,
            rename = "traceParent",
            skip_serializing_if = "Option::is_none"
        )]
        trace_parent: Option<TraceParent>,
        stdin: UpcallStdin,
    },
    // Unlike an upcall, the gateway sends no answer.
    LeftWork {
        work: LeftWork,
        #[serde(skip_serializing_if = "Option::is_none")]
        login: Option<WorkLogin>,
    },
    Error {
        code: String,
        message: String,
    },
    Generation(Generation),
    // One verdict for each asked request, in order.
    WouldPass {
        passes: Vec<bool>,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Generation {
    pub digest: String,
    pub outcome: GenerationOutcome,
    pub files: Vec<gateway_control::ConfigFile>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum GenerationOutcome {
    Prepared,
    Applied,
    Aborted,
    Active,
    Refused,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrameLimits {
    pub max_frame_bytes: usize,
    pub io_timeout: Duration,
}

impl Default for FrameLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            io_timeout: DEFAULT_IO_TIMEOUT,
        }
    }
}

impl FrameLimits {
    pub fn validate(self) -> Result<Self, ProtocolError> {
        if self.max_frame_bytes == 0 || self.max_frame_bytes > HARD_MAX_FRAME_BYTES {
            return Err(ProtocolError::InvalidFrameLimit {
                maximum: HARD_MAX_FRAME_BYTES,
            });
        }
        if self.io_timeout.is_zero() {
            return Err(ProtocolError::ZeroTimeout);
        }
        Ok(self)
    }
}

const FRAME_PREFIX_BYTES: usize = 4;
const READ_CHUNK_BYTES: usize = 64 * 1024;

pub async fn read_frame<R, T>(reader: &mut R, limits: FrameLimits) -> Result<T, ProtocolError>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let limits = limits.validate()?;
    #[allow(
        clippy::map_err_ignore,
        reason = "tokio's Elapsed says only that io_timeout expired, which ProtocolError::Timeout \
                  already states"
    )]
    let bytes = timeout(limits.io_timeout, async {
        let mut prefix = [0_u8; FRAME_PREFIX_BYTES];
        reader.read_exact(&mut prefix).await?;
        let length = usize::try_from(u32::from_be_bytes(prefix)).unwrap_or(usize::MAX);
        if length == 0 {
            return Err(ReadFrameError::Empty);
        }
        if length > limits.max_frame_bytes {
            return Err(ReadFrameError::TooLarge { length });
        }
        read_payload(reader, length).await
    })
    .await
    .map_err(|_| ProtocolError::Timeout)?
    .map_err(|error| match error {
        ReadFrameError::Io(source) => ProtocolError::Io { source },
        ReadFrameError::Empty => ProtocolError::EmptyFrame,
        ReadFrameError::TooLarge { length } => ProtocolError::FrameTooLarge {
            length,
            maximum: limits.max_frame_bytes,
        },
    })?;
    serde_json::from_slice(&bytes).map_err(|source| ProtocolError::Deserialize { source })
}

async fn read_payload<R>(reader: &mut R, length: usize) -> Result<Vec<u8>, ReadFrameError>
where
    R: AsyncRead + Unpin,
{
    let mut bytes = Vec::new();
    let mut filled = 0;
    while filled < length {
        if bytes.len() == filled {
            let target = bytes.len().saturating_add(READ_CHUNK_BYTES).min(length);
            bytes.reserve_exact(target - bytes.len());
            bytes.resize(target, 0);
        }
        let read = reader.read(&mut bytes[filled..]).await?;
        if read == 0 {
            return Err(ReadFrameError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "broker frame ended before its declared length",
            )));
        }
        filled += read;
    }
    bytes.truncate(filled);
    Ok(bytes)
}

#[derive(Debug)]
enum ReadFrameError {
    Io(io::Error),
    Empty,
    TooLarge { length: usize },
}

impl From<io::Error> for ReadFrameError {
    fn from(source: io::Error) -> Self {
        Self::Io(source)
    }
}

pub async fn write_frame<W, T>(
    writer: &mut W,
    value: &T,
    limits: FrameLimits,
) -> Result<(), ProtocolError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let limits = limits.validate()?;
    // Counting the payload before writing lets the frame allocate exactly once at final size and
    // refuse an oversized value before holding any of it.
    let mut counter = BoundedJsonCounter::new(limits.max_frame_bytes);
    if let Err(source) = serde_json::to_writer(&mut counter, value) {
        return Err(frame_write_failure(
            source,
            counter.exceeded,
            limits.max_frame_bytes,
        ));
    }
    let mut buffer = BoundedJsonBuffer::new(limits.max_frame_bytes, counter.length);
    if let Err(source) = serde_json::to_writer(&mut buffer, value) {
        return Err(frame_write_failure(
            source,
            buffer.exceeded,
            limits.max_frame_bytes,
        ));
    }
    let payload = buffer.payload_len();
    #[allow(
        clippy::map_err_ignore,
        reason = "TryFromIntError carries only out-of-range, and FrameTooLarge already names the \
                  length and the maximum"
    )]
    let length = u32::try_from(payload).map_err(|_| ProtocolError::FrameTooLarge {
        length: payload,
        maximum: limits.max_frame_bytes,
    })?;
    buffer.frame[..FRAME_PREFIX_BYTES].copy_from_slice(&length.to_be_bytes());
    #[allow(
        clippy::map_err_ignore,
        reason = "tokio's Elapsed says only that io_timeout expired, which ProtocolError::Timeout \
                  already states"
    )]
    timeout(limits.io_timeout, async {
        writer.write_all(&buffer.frame).await?;
        writer.flush().await
    })
    .await
    .map_err(|_| ProtocolError::Timeout)?
    .map_err(|source| ProtocolError::Io { source })
}

fn frame_write_failure(source: serde_json::Error, exceeded: bool, maximum: usize) -> ProtocolError {
    if exceeded {
        return ProtocolError::FrameTooLarge {
            length: maximum.saturating_add(1),
            maximum,
        };
    }
    ProtocolError::Serialize { source }
}

struct BoundedJsonCounter {
    length: usize,
    maximum: usize,
    exceeded: bool,
}

impl BoundedJsonCounter {
    fn new(maximum: usize) -> Self {
        Self {
            length: 0,
            maximum,
            exceeded: false,
        }
    }
}

impl io::Write for BoundedJsonCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(length) = self.length.checked_add(bytes.len()) else {
            self.exceeded = true;
            return Err(io::Error::other("bounded JSON frame overflowed"));
        };
        if length > self.maximum {
            self.exceeded = true;
            return Err(io::Error::other("bounded JSON frame exceeded its limit"));
        }
        self.length = length;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct BoundedJsonBuffer {
    frame: Vec<u8>,
    maximum: usize,
    exceeded: bool,
}

impl BoundedJsonBuffer {
    fn new(maximum: usize, payload: usize) -> Self {
        let mut frame = Vec::with_capacity(FRAME_PREFIX_BYTES + payload);
        frame.extend_from_slice(&[0_u8; FRAME_PREFIX_BYTES]);
        Self {
            frame,
            maximum,
            exceeded: false,
        }
    }

    fn payload_len(&self) -> usize {
        self.frame.len() - FRAME_PREFIX_BYTES
    }
}

impl io::Write for BoundedJsonBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(length) = self.payload_len().checked_add(bytes.len()) else {
            self.exceeded = true;
            return Err(io::Error::other("bounded JSON frame overflowed"));
        };
        if length > self.maximum {
            self.exceeded = true;
            return Err(io::Error::other("bounded JSON frame exceeded its limit"));
        }
        self.frame.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("broker frame descriptors were truncated")]
    DescriptorsTruncated,
    #[error("could not set broker descriptor close-on-exec flags")]
    DescriptorFlags {
        #[source]
        source: io::Error,
    },
    #[error("broker frame has too many descriptors")]
    TooManyDescriptors,
    #[error("broker frame has unexpected descriptors")]
    UnexpectedDescriptors,
    #[error("broker frame is missing its stream descriptors")]
    MissingStreamDescriptors,
    #[error("a spool request is over the spooled output ceiling")]
    SpoolTooLarge,
    #[error("broker frame has invalid descriptor indexes")]
    DescriptorIndex,
    #[error("broker generation digest must be lowercase SHA-256")]
    InvalidGenerationDigest,
    #[error("broker frame has too many asset rows")]
    TooManyAssetRows,
    #[error("a question asks about too many requests")]
    TooManyAskedRequests,
    #[error("unknown asset index")]
    UnknownAssetIndex,
    #[error("unreferenced asset row")]
    UnreferencedAsset,
    #[error("duplicate asset row")]
    DuplicateAssetRow,
    #[error("frame maximum must be between 1 and {maximum} bytes")]
    InvalidFrameLimit { maximum: usize },
    #[error("frame I/O timeout must be greater than zero")]
    ZeroTimeout,
    #[error("broker frame I/O timed out")]
    Timeout,
    #[error("broker frame I/O failed")]
    Io {
        #[source]
        source: io::Error,
    },
    #[error("broker frame must not be empty")]
    EmptyFrame,
    #[error("broker frame is {length} bytes; maximum is {maximum}")]
    FrameTooLarge { length: usize, maximum: usize },
    #[error("could not serialize broker frame")]
    Serialize {
        #[source]
        source: serde_json::Error,
    },
    #[error("broker frame is not valid protocol JSON")]
    Deserialize {
        #[source]
        source: serde_json::Error,
    },
}

#[cfg(unix)]
pub fn workspace_session_key(claim: &Attestation) -> io::Result<String> {
    use ring::digest::{SHA256, digest};
    let bytes = serde_json::to_vec(&(&claim.subjects, &claim.agent, &claim.scope))?;
    let key = digest(&SHA256, &bytes);
    use std::fmt::Write as _;
    let mut name = String::with_capacity(64);
    for byte in key.as_ref() {
        write!(name, "{byte:02x}").map_err(io::Error::other)?;
    }
    Ok(name)
}

#[cfg(unix)]
#[derive(Clone, Debug)]
pub struct BrokerClient {
    socket: PathBuf,
    expected_server_uid: u32,
    limits: FrameLimits,
    connect_window: Duration,
    send_gate: Option<SendGate>,
    work_sink: Option<WorkSink>,
}

#[cfg(unix)]
const CONNECT_BACKOFF: Duration = Duration::from_millis(50);
#[cfg(unix)]
const MAX_CONNECT_BACKOFF: Duration = Duration::from_secs(1);
#[cfg(unix)]
const CONNECT_JITTER_MS: u64 = 50;

#[cfg(unix)]
fn connect_backoff() -> Backoff {
    Backoff::new(
        CONNECT_BACKOFF,
        MAX_CONNECT_BACKOFF,
        Duration::from_millis(CONNECT_JITTER_MS),
    )
}

#[cfg(unix)]
fn connect_retry_delay(backoff: &mut Backoff, jitter: Duration, remaining: Duration) -> Duration {
    backoff
        .next_delay(jitter)
        .min(MAX_CONNECT_BACKOFF)
        .min(remaining)
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn draw_connect_jitter(bytes: &mut [u8; 8]) -> io::Result<usize> {
    rustix::rand::getrandom(bytes, rustix::rand::GetRandomFlags::NONBLOCK).map_err(Into::into)
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
fn draw_connect_jitter(bytes: &mut [u8; 8]) -> io::Result<usize> {
    let random = rustix::fs::open(
        "/dev/urandom",
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::NONBLOCK | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )?;
    rustix::io::read(random, bytes).map_err(Into::into)
}

#[cfg(unix)]
fn connect_jitter_with(draw: impl FnOnce(&mut [u8; 8]) -> io::Result<usize>) -> Duration {
    let mut bytes = [0; 8];
    let result = draw(&mut bytes).and_then(|read| {
        if read == bytes.len() {
            Ok(())
        } else {
            Err(io::Error::from(io::ErrorKind::UnexpectedEof))
        }
    });
    if let Err(error) = result {
        dekopon_core::warn_event!(
            event: "broker_connect_jitter_unavailable",
            class: error.kind(),
            error: &error
        );
        return Duration::ZERO;
    }
    Duration::from_millis(u64::from_le_bytes(bytes) % CONNECT_JITTER_MS)
}

#[cfg(unix)]
impl BrokerClient {
    pub fn new(
        socket: impl Into<PathBuf>,
        expected_server_uid: u32,
        limits: FrameLimits,
    ) -> Result<Self, ClientError> {
        Ok(Self {
            socket: socket.into(),
            expected_server_uid,
            limits: limits.validate().map_err(ClientError::Limits)?,
            connect_window: Duration::ZERO,
            send_gate: None,
            work_sink: None,
        })
    }

    pub fn set_send_gate(&mut self, gate: SendGate) {
        self.send_gate = Some(gate);
    }

    #[must_use]
    pub const fn send_gate(&self) -> Option<&SendGate> {
        self.send_gate.as_ref()
    }

    pub fn set_work_sink(&mut self, sink: WorkSink) {
        self.work_sink = Some(sink);
    }

    #[must_use]
    pub const fn work_sink(&self) -> Option<&WorkSink> {
        self.work_sink.as_ref()
    }

    #[must_use]
    pub const fn with_connect_window(mut self, window: Duration) -> Self {
        self.connect_window = window;
        self
    }

    pub async fn session_surface(
        &self,
        attestation: Option<Attestation>,
    ) -> Result<SessionSurface, ClientError> {
        self.session_surface_with_trace(attestation, None).await
    }

    pub async fn session_surface_with_trace(
        &self,
        attestation: Option<Attestation>,
        trace_parent: Option<TraceParent>,
    ) -> Result<SessionSurface, ClientError> {
        self.open_session(attestation, trace_parent)
            .await
            .map(|(surface, _)| surface)
    }

    pub async fn open_session(
        &self,
        attestation: Option<Attestation>,
        trace_parent: Option<TraceParent>,
    ) -> Result<(SessionSurface, Option<OwnedFd>), ClientError> {
        let (response, mut descriptors) = self
            .exchange_with_descriptors(RequestEnvelope::capabilities(attestation, trace_parent))
            .await?;
        let surface = match response {
            BrokerResponse::Capabilities {
                workspace_lease: _,
                capabilities,
                command_words,
                command_word_help,
                chat_memory,
                principal,
                github_login,
                space,
                continuity_policy,
                retired_workspaces,
            } => Ok(SessionSurface {
                capabilities,
                command_words,
                command_word_help,
                chat_memory,
                participant: principal.map(|principal| SessionParticipant {
                    principal,
                    github_login,
                }),
                space,
                continuity_policy,
                retired_workspaces,
            }),
            BrokerResponse::Error { code, message } => {
                match SessionRefusal::from_error(&code, &message) {
                    Ok(SessionRefusal::Other) => Err(ClientError::Remote { code, message }),
                    Ok(
                        refusal @ (SessionRefusal::UnmappedSubject
                        | SessionRefusal::AgentDenied { .. }),
                    ) => Err(ClientError::SessionRefused(refusal)),
                    Err(source) => Err(ClientError::MalformedRefusal { source }),
                }
            }
            BrokerResponse::CommandRun { .. }
            | BrokerResponse::Ran { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => Err(ClientError::UnexpectedResponse),
        }?;
        Ok((surface, descriptors.pop()))
    }

    pub async fn capabilities(&self) -> Result<Vec<AvailableCapability>, ClientError> {
        Ok(self.session_surface(None).await?.capabilities)
    }

    pub async fn run(
        &self,
        attestation: Option<Attestation>,
        request: RunRequest,
        assets: InvokeAssets,
        upcalls: impl AsyncFnMut(Upcall) -> UpcallExit,
    ) -> Result<RunResponse, ClientError> {
        match self
            .run_reply(attestation, request, assets, false, upcalls)
            .await?
        {
            RunReply::Done(response) => Ok(response),
            RunReply::Held(_) => Err(ClientError::UnexpectedResponse),
        }
    }

    pub async fn run_reply(
        &self,
        attestation: Option<Attestation>,
        request: RunRequest,
        assets: InvokeAssets,
        hold_commit: bool,
        upcalls: impl AsyncFnMut(Upcall) -> UpcallExit,
    ) -> Result<RunReply, ClientError> {
        let attestation = attestation.map(|claim| claim.bound_to(request.invocation.clone()));
        let claim = self.work_sink.as_ref().and(attestation.clone());
        if assets.descriptors.len() > MAX_ASSET_DESCRIPTORS {
            return Err(ClientError::Protocol {
                phase: ExchangePhase::Request,
                source: ProtocolError::TooManyDescriptors,
            });
        }
        let shape = assets.streams.as_ref().map(Streams::descriptors);
        let descriptors: Vec<_> = assets
            .descriptors
            .iter()
            .chain(
                assets
                    .streams
                    .as_ref()
                    .and_then(|streams| streams.stdin.as_ref()),
            )
            .chain(assets.streams.as_ref().map(|streams| &streams.stdout))
            .map(|fd| fd.as_fd())
            .collect();
        let mut stream = self
            .open(
                RequestEnvelope {
                    api_version: ProtocolVersion::V1Alpha2,
                    request: BrokerRequest::Run {
                        attestation,
                        invocation: request.invocation,
                        trace_parent: request.trace_parent,
                        word: request.word,
                        argv: request.argv,
                        assets: assets.rows,
                        sends_remaining: assets.sends_remaining,
                        streams: shape.ok_or(ClientError::Protocol {
                            phase: ExchangePhase::Request,
                            source: ProtocolError::MissingStreamDescriptors,
                        })?,
                        hold_commit,
                    },
                },
                &descriptors,
                self.send_gate.as_ref(),
            )
            .await?;
        let (response, descriptors) = self.converse(&mut stream, claim.as_ref(), upcalls).await?;
        match response {
            BrokerResponse::Ran {
                outcome:
                    RunOutcome::Held {
                        capability,
                        input,
                        secret_use,
                        usage,
                    },
            } if hold_commit => Ok(RunReply::Held(HeldRun {
                capability,
                input,
                secret_use,
                usage,
                stream,
                limits: self.limits,
            })),
            BrokerResponse::Ran { outcome } => {
                run_response(outcome, descriptors).map(RunReply::Done)
            }
            BrokerResponse::Error { code, message } => Err(ClientError::Remote { code, message }),
            BrokerResponse::Capabilities { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => Err(ClientError::UnexpectedResponse),
        }
    }

    pub async fn invoke(
        &self,
        attestation: Option<Attestation>,
        request: InvocationRequest,
        assets: InvokeAssets,
        upcalls: impl AsyncFnMut(Upcall) -> UpcallExit,
    ) -> Result<AssetInvocationOutcome, ClientError> {
        let attestation = attestation.map(|claim| claim.bound_to(request.id.clone()));
        let claim = self.work_sink.as_ref().and(attestation.clone());
        if assets.descriptors.len() > MAX_ASSET_DESCRIPTORS {
            return Err(ClientError::Protocol {
                phase: ExchangePhase::Request,
                source: ProtocolError::TooManyDescriptors,
            });
        }
        let shape = assets.streams.as_ref().map(Streams::descriptors);
        let descriptors: Vec<_> = assets
            .descriptors
            .iter()
            .chain(
                assets
                    .streams
                    .as_ref()
                    .and_then(|streams| streams.stdin.as_ref()),
            )
            .chain(assets.streams.as_ref().map(|streams| &streams.stdout))
            .map(|fd| fd.as_fd())
            .collect();
        let mut stream = self
            .open(
                RequestEnvelope::invoke(
                    attestation,
                    request,
                    assets.rows,
                    assets.sends_remaining,
                    shape,
                ),
                &descriptors,
                self.send_gate.as_ref(),
            )
            .await?;
        let (response, descriptors) = self.converse(&mut stream, claim.as_ref(), upcalls).await?;
        match response {
            BrokerResponse::Invocation {
                result,
                attached,
                removed,
                sent,
            } => Ok(AssetInvocationOutcome {
                result,
                attached,
                removed,
                sent,
                descriptors,
            }),
            BrokerResponse::Error { code, message } => Err(ClientError::Remote { code, message }),
            BrokerResponse::Capabilities { .. }
            | BrokerResponse::Ran { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => Err(ClientError::UnexpectedResponse),
        }
    }

    async fn converse(
        &self,
        stream: &mut DescriptorStream,
        claim: Option<&Attestation>,
        mut upcalls: impl AsyncFnMut(Upcall) -> UpcallExit,
    ) -> Result<(BrokerResponse, Vec<OwnedFd>), ClientError> {
        let mut unsent = None;
        loop {
            let (response, descriptors) = stream
                .read_frame_when_ready::<ResponseEnvelope>(self.limits)
                .await
                .and_then(|(response, descriptors)| {
                    validate_response_descriptors(&response.response, descriptors.len())?;
                    Ok((response.response, descriptors))
                })
                .map_err(|source| response_failure(unsent.take().unwrap_or(source)))?;
            let (parent, script, trace_parent, stdin) = match response {
                BrokerResponse::Upcall {
                    parent,
                    script,
                    trace_parent,
                    stdin,
                } => (parent, script, trace_parent, stdin),
                BrokerResponse::LeftWork { work, login } => {
                    if let (Some(sink), Some(claim)) = (&self.work_sink, claim) {
                        sink.declare(claim, work, login);
                    }
                    continue;
                }
                response @ (BrokerResponse::Ran { .. }
                | BrokerResponse::Capabilities { .. }
                | BrokerResponse::Invocation { .. }
                | BrokerResponse::CommandRun { .. }
                | BrokerResponse::Error { .. }
                | BrokerResponse::Spools { .. }
                | BrokerResponse::WouldPass { .. }
                | BrokerResponse::Generation(_)) => return Ok((response, descriptors)),
            };
            let streams = UpcallStreams::receive(stdin, descriptors).map_err(response_failure)?;
            let exit = upcalls(Upcall {
                parent,
                script,
                trace_parent,
                streams,
            })
            .await;
            // A broker that ended the call during the script has answered and closed; read it anyway.
            unsent = stream
                .write_frame(&RequestEnvelope::upcall_result(exit), &[], self.limits)
                .await
                .err();
        }
    }

    pub async fn record_delivered_turn(
        &self,
        attestation: Attestation,
        turn: DeliveredTurnRequest,
    ) -> Result<InvocationResult, ClientError> {
        let attestation = attestation.bound_to(turn.id.clone());
        match self
            .exchange(RequestEnvelope::record_delivered_turn(attestation, turn))
            .await?
        {
            BrokerResponse::Invocation { result, .. } => Ok(result),
            BrokerResponse::Error { code, message } => Err(ClientError::Remote { code, message }),
            BrokerResponse::Capabilities { .. }
            | BrokerResponse::Ran { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => Err(ClientError::UnexpectedResponse),
        }
    }

    pub async fn carry_workspace(
        &self,
        attestation: Attestation,
        trace_parent: TraceParent,
        from: String,
        moved_at_micros: u64,
        threads: Vec<String>,
    ) -> Result<(), ClientError> {
        match self
            .exchange(RequestEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                request: BrokerRequest::CarryWorkspace {
                    attestation,
                    trace_parent,
                    from,
                    moved_at_micros,
                    threads,
                },
            })
            .await?
        {
            BrokerResponse::Ran {
                outcome: RunOutcome::Rendered { status: 0, .. },
            } => Ok(()),
            BrokerResponse::Error { code, message } => Err(ClientError::Remote { code, message }),
            BrokerResponse::Ran { .. }
            | BrokerResponse::Capabilities { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => Err(ClientError::UnexpectedResponse),
        }
    }

    pub async fn spool_output(
        &self,
        attestation: Attestation,
        trace_parent: TraceParent,
        name: String,
        source: BorrowedFd<'_>,
        bytes: u64,
    ) -> Result<String, ClientError> {
        let mut stream = self
            .open(
                RequestEnvelope {
                    api_version: ProtocolVersion::V1Alpha2,
                    request: BrokerRequest::SpoolOutput {
                        attestation,
                        trace_parent,
                        name,
                        bytes,
                    },
                },
                &[source],
                None,
            )
            .await?;
        let (response, descriptors) = stream
            .read_frame::<ResponseEnvelope>(self.limits)
            .await
            .map_err(response_failure)?;
        validate_response_descriptors(&response.response, descriptors.len())
            .map_err(response_failure)?;
        match response.response {
            BrokerResponse::Ran {
                outcome:
                    RunOutcome::Rendered {
                        stdout, status: 0, ..
                    },
            } => Ok(stdout),
            BrokerResponse::Error { code, message } => Err(ClientError::Remote { code, message }),
            BrokerResponse::Ran { .. }
            | BrokerResponse::Capabilities { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. }
            | BrokerResponse::Generation(_) => Err(ClientError::UnexpectedResponse),
        }
    }

    pub async fn manage_spools(
        &self,
        action: SpoolOperation,
    ) -> Result<Vec<dekopon_core::spool::SpoolInfo>, ClientError> {
        match self
            .exchange(RequestEnvelope {
                api_version: ProtocolVersion::V1Alpha3,
                request: BrokerRequest::ManageSpools { action },
            })
            .await?
        {
            BrokerResponse::Spools { entries } => Ok(entries),
            BrokerResponse::Error { code, message } => Err(ClientError::Remote { code, message }),
            BrokerResponse::WouldPass { .. }
            | BrokerResponse::Ran { .. }
            | BrokerResponse::Capabilities { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Generation(_) => Err(ClientError::UnexpectedResponse),
        }
    }

    pub async fn would_pass(
        &self,
        attestation: &Attestation,
        trace_parent: TraceParent,
        invocation: InvocationId,
        question: SendQuestion,
    ) -> Result<Vec<bool>, ClientError> {
        let asked = question.requests.len();
        match self
            .exchange(RequestEnvelope {
                api_version: ProtocolVersion::V1Alpha2,
                request: BrokerRequest::WouldPass {
                    attestation: attestation.bound_to(invocation.clone()),
                    trace_parent,
                    invocation,
                    question,
                },
            })
            .await?
        {
            BrokerResponse::WouldPass { passes } if passes.len() == asked => Ok(passes),
            BrokerResponse::Error { code, message } => Err(ClientError::Remote { code, message }),
            BrokerResponse::WouldPass { .. }
            | BrokerResponse::Ran { .. }
            | BrokerResponse::Capabilities { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::Generation(_) => Err(ClientError::UnexpectedResponse),
        }
    }

    pub async fn prepare_generation(&self, digest: String) -> Result<Generation, ClientError> {
        self.generation(BrokerRequest::PrepareGeneration { digest })
            .await
    }

    pub async fn commit_generation(&self, digest: String) -> Result<Generation, ClientError> {
        self.generation(BrokerRequest::CommitGeneration { digest })
            .await
    }

    pub async fn abort_generation(&self, digest: String) -> Result<Generation, ClientError> {
        self.generation(BrokerRequest::AbortGeneration { digest })
            .await
    }

    pub async fn observe_generation(&self) -> Result<Generation, ClientError> {
        self.generation(BrokerRequest::ObserveGeneration).await
    }

    async fn generation(&self, request: BrokerRequest) -> Result<Generation, ClientError> {
        let expected = match &request {
            BrokerRequest::CommitGeneration { digest }
            | BrokerRequest::AbortGeneration { digest } => Some(digest.clone()),
            BrokerRequest::PrepareGeneration { .. } | BrokerRequest::ObserveGeneration => None,
            BrokerRequest::Capabilities { .. }
            | BrokerRequest::Run { .. }
            | BrokerRequest::Invoke { .. }
            | BrokerRequest::RecordDeliveredTurn { .. }
            | BrokerRequest::CarryWorkspace { .. }
            | BrokerRequest::ManageSpools { .. }
            | BrokerRequest::SpoolOutput { .. }
            | BrokerRequest::UpcallResult { .. }
            | BrokerRequest::WouldPass { .. }
            | BrokerRequest::Settle { .. } => return Err(ClientError::UnexpectedResponse),
        };
        match self
            .exchange(RequestEnvelope {
                api_version: ProtocolVersion::V1Alpha3,
                request,
            })
            .await?
        {
            BrokerResponse::Generation(reply)
                if expected.is_none_or(|digest| reply.digest == digest) =>
            {
                Ok(reply)
            }
            BrokerResponse::Error { code, message } => Err(ClientError::Remote { code, message }),
            BrokerResponse::Generation(_)
            | BrokerResponse::Capabilities { .. }
            | BrokerResponse::Ran { .. }
            | BrokerResponse::Invocation { .. }
            | BrokerResponse::CommandRun { .. }
            | BrokerResponse::Upcall { .. }
            | BrokerResponse::LeftWork { .. }
            | BrokerResponse::Spools { .. }
            | BrokerResponse::WouldPass { .. } => Err(ClientError::UnexpectedResponse),
        }
    }

    async fn exchange(&self, request: RequestEnvelope) -> Result<BrokerResponse, ClientError> {
        self.exchange_with_descriptors(request)
            .await
            .map(|(response, _)| response)
    }

    async fn exchange_with_descriptors(
        &self,
        request: RequestEnvelope,
    ) -> Result<(BrokerResponse, Vec<OwnedFd>), ClientError> {
        let mut stream = self.open(request, &[], None).await?;
        let (response, descriptors) = stream
            .read_frame::<ResponseEnvelope>(self.limits)
            .await
            .map_err(response_failure)?;
        validate_response_descriptors(&response.response, descriptors.len())
            .map_err(response_failure)?;
        Ok((response.response, descriptors))
    }

    async fn open(
        &self,
        request: RequestEnvelope,
        descriptors: &[BorrowedFd<'_>],
        gate: Option<&SendGate>,
    ) -> Result<DescriptorStream, ClientError> {
        request
            .request
            .validate()
            .map_err(|source| ClientError::Protocol {
                phase: ExchangePhase::Request,
                source,
            })?;
        let stream = self.connect().await?;
        let credentials = match stream.peer_cred() {
            Ok(credentials) => credentials,
            Err(source) => {
                let mut stream = DescriptorStream::new(stream);
                return Err(refusal_before_credentials(&mut stream, source, self.limits).await);
            }
        };
        if credentials.uid() != self.expected_server_uid {
            return Err(ClientError::ServerIdentity {
                expected: self.expected_server_uid,
                actual: credentials.uid(),
            });
        }
        let mut stream = DescriptorStream::new(stream);
        let write = {
            let _permit = match gate {
                Some(gate) => Some(gate.acquire().await?),
                None => None,
            };
            stream.write_frame(&request, descriptors, self.limits).await
        };
        if let Err(source) = write {
            return Err(refusal_after_write_failure(&mut stream, source, self.limits).await);
        }
        Ok(stream)
    }
}

#[cfg(unix)]
impl BrokerClient {
    async fn connect(&self) -> Result<UnixStream, ClientError> {
        let started = tokio::time::Instant::now();
        let mut backoff = connect_backoff();
        let mut budget = if self.connect_window.is_zero() {
            self.limits.io_timeout
        } else {
            self.connect_window.min(self.limits.io_timeout)
        };
        loop {
            let absent = match self.connect_once(budget).await {
                Err(error) if error.is_absent_broker() => error,
                result => return result,
            };
            let remaining = self.connect_window.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(absent);
            }
            let jitter = connect_jitter_with(draw_connect_jitter);
            tokio::time::sleep(connect_retry_delay(&mut backoff, jitter, remaining)).await;
            budget = self
                .connect_window
                .saturating_sub(started.elapsed())
                .min(self.limits.io_timeout);
            if budget.is_zero() {
                return Err(absent);
            }
        }
    }

    async fn connect_once(&self, budget: Duration) -> Result<UnixStream, ClientError> {
        #[allow(
            clippy::map_err_ignore,
            reason = "tokio's Elapsed says only that the attempt's budget expired, which \
                      ClientError::ConnectTimeout already states"
        )]
        timeout(budget, async {
            validate_socket_path(&self.socket, self.expected_server_uid).await?;
            UnixStream::connect(&self.socket)
                .await
                .map_err(|source| ClientError::Connect { source })
        })
        .await
        .map_err(|_| ClientError::ConnectTimeout)?
    }
}

#[cfg(unix)]
const fn response_failure(source: ProtocolError) -> ClientError {
    ClientError::Protocol {
        phase: ExchangePhase::Response,
        source,
    }
}

// macOS drops a refused connection's peer credentials before its refusal frame is read; only the
// broker's own capacity refusal is believed from a peer whose identity could not be checked.
#[cfg(unix)]
async fn refusal_before_credentials(
    stream: &mut DescriptorStream,
    source: io::Error,
    limits: FrameLimits,
) -> ClientError {
    if source.kind() == io::ErrorKind::NotConnected
        && let Ok((
            ResponseEnvelope {
                response: BrokerResponse::Error { code, message },
                ..
            },
            _,
        )) = stream.read_frame::<ResponseEnvelope>(limits).await
        && code == ERROR_CAPACITY_EXHAUSTED
    {
        return ClientError::Remote { code, message };
    }
    ClientError::PeerCredentials { source }
}

// A broker over its connection limit writes its refusal without reading the request and closes,
// so the request write can fail while the refusal is still readable.
#[cfg(unix)]
async fn refusal_after_write_failure(
    stream: &mut DescriptorStream,
    source: ProtocolError,
    limits: FrameLimits,
) -> ClientError {
    if let ProtocolError::Io { source: error } = &source
        && matches!(
            error.kind(),
            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
        )
        && let Ok((
            ResponseEnvelope {
                response: BrokerResponse::Error { code, message },
                ..
            },
            _,
        )) = stream.read_frame::<ResponseEnvelope>(limits).await
    {
        return ClientError::Remote { code, message };
    }
    ClientError::Protocol {
        phase: ExchangePhase::Request,
        source,
    }
}

#[cfg(unix)]
fn validate_response_descriptors(
    response: &BrokerResponse,
    count: usize,
) -> Result<(), ProtocolError> {
    let expected = match response {
        BrokerResponse::Capabilities {
            workspace_lease, ..
        } => usize::from(*workspace_lease),
        BrokerResponse::Upcall { stdin, .. } => return stdin.check(count),
        BrokerResponse::Invocation { attached, .. }
        | BrokerResponse::Ran {
            outcome: RunOutcome::Invoked { attached, .. },
        } => {
            if attached.len() != count
                || attached
                    .iter()
                    .enumerate()
                    .any(|(index, asset)| usize::try_from(asset.descriptor) != Ok(index))
            {
                return Err(ProtocolError::DescriptorIndex);
            }
            return Ok(());
        }
        BrokerResponse::Ran {
            outcome:
                RunOutcome::Rendered { .. }
                | RunOutcome::Refused { .. }
                | RunOutcome::NotFound
                | RunOutcome::Held { .. },
        }
        | BrokerResponse::Spools { .. }
        | BrokerResponse::WouldPass { .. }
        | BrokerResponse::CommandRun { .. }
        | BrokerResponse::LeftWork { .. }
        | BrokerResponse::Error { .. }
        | BrokerResponse::Generation { .. } => 0,
    };
    if count != expected {
        return Err(ProtocolError::UnexpectedDescriptors);
    }
    Ok(())
}

#[cfg(unix)]
async fn validate_socket_path(path: &Path, expected_uid: u32) -> Result<(), ClientError> {
    let metadata = tokio::fs::symlink_metadata(path)
        .await
        .map_err(|source| ClientError::SocketMetadata { source })?;
    let parent = path.parent().ok_or(ClientError::UnsafeSocket)?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let parent = tokio::fs::symlink_metadata(parent)
        .await
        .map_err(|source| ClientError::SocketMetadata { source })?;
    if !secure_socket_parent(&parent, expected_uid)
        || !secure_socket(&metadata, expected_uid, &parent)
    {
        return Err(ClientError::UnsafeSocket);
    }
    Ok(())
}

#[cfg(unix)]
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("the request is no longer admitted")]
    AdmissionEnded,
    #[error("could not inspect broker socket")]
    SocketMetadata {
        #[source]
        source: io::Error,
    },
    #[error("broker socket or parent has unsafe permissions or ownership")]
    UnsafeSocket,
    #[error("broker connection timed out")]
    ConnectTimeout,
    #[error("could not connect to broker socket")]
    Connect {
        #[source]
        source: io::Error,
    },
    #[error("could not authenticate broker peer credentials")]
    PeerCredentials {
        #[source]
        source: io::Error,
    },
    #[error("broker peer UID {actual} does not match expected UID {expected}")]
    ServerIdentity { expected: u32, actual: u32 },
    #[error("broker client limits are invalid: {0}")]
    Limits(#[source] ProtocolError),
    #[error("broker {phase} framing failed: {source}")]
    Protocol {
        phase: ExchangePhase,
        #[source]
        source: ProtocolError,
    },
    #[error("broker refused the session: {0:?}")]
    SessionRefused(SessionRefusal),
    #[error("broker session refusal has an invalid principal")]
    MalformedRefusal {
        #[source]
        source: dekopon_core::IdentifierError,
    },
    #[error("broker returned {code}: {message}")]
    Remote { code: String, message: String },
    #[error("broker returned an unexpected response variant")]
    UnexpectedResponse,
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExchangePhase {
    Request,
    Response,
}

#[cfg(unix)]
impl fmt::Display for ExchangePhase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Request => "request",
            Self::Response => "response",
        })
    }
}

#[cfg(unix)]
impl ClientError {
    #[must_use]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only the two pre-connect failures name an absent broker"
    )]
    fn is_absent_broker(&self) -> bool {
        match self {
            Self::SocketMetadata { source } => source.kind() == io::ErrorKind::NotFound,
            Self::Connect { source } => matches!(
                source.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ),
            _ => false,
        }
    }

    #[must_use]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub fn may_have_executed(&self) -> bool {
        match self {
            Self::Protocol { phase, source } => {
                *phase == ExchangePhase::Response
                    || matches!(source, ProtocolError::Timeout | ProtocolError::Io { .. })
            }
            Self::UnexpectedResponse => true,
            _ => false,
        }
    }
}

impl fmt::Display for ProtocolVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::V1Alpha2 => PROTOCOL_VERSION,
            Self::V1Alpha3 => "dekopon.dev/broker/v1alpha3",
        })
    }
}

#[cfg(unix)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BrokerSocketTier {
    Explicit,
    Environment,
    XdgRuntimeDir,
    Home,
}

#[cfg(unix)]
impl BrokerSocketTier {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Explicit => "explicit",
            Self::Environment => "environment",
            Self::XdgRuntimeDir => "xdg-runtime-dir",
            Self::Home => "home",
        }
    }
}

#[cfg(unix)]
impl fmt::Display for BrokerSocketTier {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.label())
    }
}

#[cfg(unix)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedBrokerSocket {
    path: PathBuf,
    tier: BrokerSocketTier,
}

#[cfg(unix)]
impl ResolvedBrokerSocket {
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub fn into_path(self) -> PathBuf {
        self.path
    }

    #[must_use]
    pub const fn tier(&self) -> BrokerSocketTier {
        self.tier
    }
}

#[cfg(unix)]
#[must_use]
pub fn secure_socket_parent(parent: &std::fs::Metadata, expected_uid: u32) -> bool {
    let mode = parent.permissions().mode();
    parent.file_type().is_dir()
        && parent.uid() == expected_uid
        && mode & 0o027 == 0
        && matches!(mode & 0o070, 0 | 0o010 | 0o050)
}

#[cfg(unix)]
#[must_use]
pub fn secure_socket(
    socket: &std::fs::Metadata,
    expected_uid: u32,
    parent: &std::fs::Metadata,
) -> bool {
    let mode = socket.permissions().mode() & 0o7777;
    socket.file_type().is_socket()
        && socket.uid() == expected_uid
        && socket.nlink() == 1
        && (mode == 0o600
            || (mode == 0o660
                && parent.permissions().mode() & 0o010 != 0
                && socket.gid() == parent.gid()))
}

#[cfg(unix)]
#[must_use]
pub fn ipc_socket_mode(parent: &std::fs::Metadata) -> u32 {
    if parent.permissions().mode() & 0o010 == 0 {
        0o600
    } else {
        0o660
    }
}

#[cfg(unix)]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BrokerSocketDiscovery {
    explicit: Option<PathBuf>,
    environment: Option<PathBuf>,
    xdg_runtime_dir: Option<PathBuf>,
    home: Option<PathBuf>,
}

#[cfg(unix)]
impl BrokerSocketDiscovery {
    #[must_use]
    pub fn from_process(explicit: Option<PathBuf>) -> Self {
        Self {
            explicit,
            environment: env::var_os("DEKOPON_BROKER_SOCKET")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
            xdg_runtime_dir: env::var_os("XDG_RUNTIME_DIR")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
            home: env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(PathBuf::from),
        }
    }

    #[must_use]
    pub const fn new(
        explicit: Option<PathBuf>,
        environment: Option<PathBuf>,
        xdg_runtime_dir: Option<PathBuf>,
        home: Option<PathBuf>,
    ) -> Self {
        Self {
            explicit,
            environment,
            xdg_runtime_dir,
            home,
        }
    }

    #[must_use]
    pub fn resolve(&self) -> Option<ResolvedBrokerSocket> {
        if let Some(path) = &self.explicit {
            return Some(ResolvedBrokerSocket {
                path: path.clone(),
                tier: BrokerSocketTier::Explicit,
            });
        }
        if let Some(path) = &self.environment {
            return Some(ResolvedBrokerSocket {
                path: path.clone(),
                tier: BrokerSocketTier::Environment,
            });
        }
        if let Some(root) = &self.xdg_runtime_dir {
            return Some(ResolvedBrokerSocket {
                path: root.join("dekopon/broker.sock"),
                tier: BrokerSocketTier::XdgRuntimeDir,
            });
        }
        if let Some(home) = &self.home {
            return Some(ResolvedBrokerSocket {
                path: home.join(".local/run/dekopon/broker.sock"),
                tier: BrokerSocketTier::Home,
            });
        }
        None
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod run_tests;
