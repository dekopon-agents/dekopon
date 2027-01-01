use std::{
    borrow::Cow,
    fmt,
    num::{NonZeroU32, NonZeroUsize},
    ops::ControlFlow,
    sync::Arc,
};

use base64::{display::Base64Display, engine::general_purpose::STANDARD};

use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;

use dekopon_core::AgentId;
use dekopon_model_token_governor::ModelUsage;

use crate::{
    error::InferenceError,
    inference::{AttemptTiming, CallBudget, GenerateRequest, settle},
    stream::TurnEvent,
};

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct ModelTool {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

#[derive(Clone, PartialEq)]
pub enum ContentPart {
    Text(String),
    Image {
        mime: String,
        data: crate::asset::BlobReference,
    },
    File {
        name: String,
        mime: String,
        data: crate::asset::BlobReference,
    },
    Audio {
        format: AudioFormat,
        data: crate::asset::BlobReference,
    },
}

#[derive(serde::Serialize, Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum AudioFormat {
    Wav,
    Mp3,
    Ogg,
    Flac,
    Aac,
    M4a,
    Aiff,
}

impl AudioFormat {
    pub const ALL: [Self; 7] = [
        Self::Wav,
        Self::Mp3,
        Self::Ogg,
        Self::Flac,
        Self::Aac,
        Self::M4a,
        Self::Aiff,
    ];

    #[must_use]
    pub fn of(mime: &str) -> Option<Self> {
        let essence = mime.split(';').next().unwrap_or_default().trim();
        [
            ("audio/wav", Self::Wav),
            ("audio/wave", Self::Wav),
            ("audio/x-wav", Self::Wav),
            ("audio/vnd.wave", Self::Wav),
            ("audio/mpeg", Self::Mp3),
            ("audio/mp3", Self::Mp3),
            ("audio/ogg", Self::Ogg),
            ("audio/opus", Self::Ogg),
            ("audio/flac", Self::Flac),
            ("audio/x-flac", Self::Flac),
            ("audio/aac", Self::Aac),
            ("audio/mp4", Self::M4a),
            ("audio/m4a", Self::M4a),
            ("audio/x-m4a", Self::M4a),
            ("audio/aiff", Self::Aiff),
            ("audio/x-aiff", Self::Aiff),
        ]
        .into_iter()
        .find_map(|(known, format)| essence.eq_ignore_ascii_case(known).then_some(format))
    }

    #[must_use]
    pub const fn wire(self) -> &'static str {
        match self {
            Self::Wav => "wav",
            Self::Mp3 => "mp3",
            Self::Ogg => "ogg",
            Self::Flac => "flac",
            Self::Aac => "aac",
            Self::M4a => "m4a",
            Self::Aiff => "aiff",
        }
    }
}

impl fmt::Display for AudioFormat {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.wire())
    }
}

impl fmt::Debug for ContentPart {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(text) => formatter.debug_tuple("Text").field(text).finish(),
            Self::Image { mime, data } => formatter
                .debug_struct("Image")
                .field("mime", mime)
                .field("bytes", &data.len())
                .finish(),
            Self::File { name, mime, data } => formatter
                .debug_struct("File")
                .field("name", name)
                .field("mime", mime)
                .field("bytes", &data.len())
                .finish(),
            Self::Audio { format, data } => formatter
                .debug_struct("Audio")
                .field("format", format)
                .field("bytes", &data.len())
                .finish(),
        }
    }
}

fn image_description(mime: &str, data: &crate::asset::BlobReference) -> String {
    match data.sha256() {
        Some(digest) => format!("[{mime}, {} bytes] sha256:{digest}", data.len()),
        None => format!("[{mime}, {} bytes]", data.len()),
    }
}

impl Serialize for ContentPart {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Text(text) => serializer.serialize_str(text),
            Self::Image { mime, data } => serializer.serialize_str(&image_description(mime, data)),
            Self::File { name, mime, data } => {
                serializer.serialize_str(&format!("[{name} ({mime}), {} bytes]", data.len()))
            }
            Self::Audio { format, data } => {
                serializer.serialize_str(&format!("[{format} audio, {} bytes]", data.len()))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum MessageContent {
    Text(String),
    Parts(Vec<ContentPart>),
}

impl MessageContent {
    fn as_text(&self) -> Option<&str> {
        match self {
            Self::Text(text) => Some(text),
            Self::Parts(_) => None,
        }
    }

    fn as_parts(&self) -> Option<&[ContentPart]> {
        match self {
            Self::Text(_) => None,
            Self::Parts(parts) => Some(parts),
        }
    }
}

pub(crate) struct DataUrl<'a> {
    mime: &'a str,
    data: Vec<u8>,
}

impl<'a> DataUrl<'a> {
    pub(crate) fn new(mime: &'a str, data: Vec<u8>) -> Self {
        Self { mime, data }
    }
}

impl fmt::Display for DataUrl<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "data:{};base64,{}",
            self.mime,
            Base64Display::new(&self.data, &STANDARD)
        )
    }
}

impl fmt::Debug for DataUrl<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DataUrl")
            .field("mime", &self.mime)
            .field("bytes", &self.data.len())
            .finish()
    }
}

impl Serialize for DataUrl<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

pub(crate) struct Base64(pub(crate) Vec<u8>);

impl fmt::Debug for Base64 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("Base64")
            .field(&self.0.len())
            .finish()
    }
}

impl Serialize for Base64 {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&Base64Display::new(&self.0, &STANDARD))
    }
}

pub const DEFAULT_MAX_OUTPUT_TOKENS: NonZeroU32 = NonZeroU32::new(32_768).unwrap();

pub(crate) const JSON_CONTENT_TYPE: &str = "application/json; charset=utf-8";

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "role", rename_all = "lowercase")]
pub enum ModelMessage {
    System {
        content: String,
    },
    User {
        content: MessageContent,
    },
    Assistant {
        #[serde(flatten)]
        turn: AssistantTurn,
    },
    #[serde(rename = "tool")]
    ToolResults {
        content: String,
        tool_call_id: ToolCallId,
    },
    #[serde(untagged)]
    Journal {
        message: crate::replay::ReplayMessage,
    },
}

impl ModelMessage {
    pub(crate) fn admits_opaque(&self, identity: &ModelKey) -> bool {
        match self {
            Self::Assistant { turn } => {
                turn.model_key() == Some(identity) && turn.has_opaque_reasoning()
            }
            Self::Journal { message } => message.admits_opaque(identity),
            Self::System { .. } | Self::User { .. } | Self::ToolResults { .. } => false,
        }
    }

    pub fn for_metering(&self) -> Cow<'_, Self> {
        match self {
            Self::User {
                content: MessageContent::Parts(parts),
            } => {
                let mut metered = None;
                for (index, part) in parts.iter().enumerate() {
                    match part {
                        ContentPart::Image { mime, data } => {
                            metered.get_or_insert_with(|| parts.clone())[index] =
                                ContentPart::Text(format!("[{mime}, {} bytes]", data.len()));
                        }
                        ContentPart::Text(_)
                        | ContentPart::File { .. }
                        | ContentPart::Audio { .. } => {}
                    }
                }
                match metered {
                    Some(parts) => Cow::Owned(Self::user_with_parts(parts)),
                    None => Cow::Borrowed(self),
                }
            }
            Self::System { .. }
            | Self::User {
                content: MessageContent::Text(_),
            }
            | Self::Assistant { .. }
            | Self::ToolResults { .. }
            | Self::Journal { .. } => Cow::Borrowed(self),
        }
    }

    pub fn prepared_for_trace(&self) -> Cow<'_, Self> {
        match self {
            Self::User {
                content: MessageContent::Parts(parts),
            } => {
                let mut prepared = None;
                for (index, part) in parts.iter().enumerate() {
                    let text = match part {
                        ContentPart::Image { mime, data } => Some(
                            data.prepared_notice()
                                .unwrap_or_else(|| image_description(mime, data)),
                        ),
                        ContentPart::File { data, .. } | ContentPart::Audio { data, .. } => {
                            data.prepared_notice()
                        }
                        ContentPart::Text(_) => None,
                    };
                    if let Some(text) = text {
                        prepared.get_or_insert_with(|| parts.clone())[index] =
                            ContentPart::Text(text);
                    }
                }
                match prepared {
                    Some(parts) => Cow::Owned(Self::user_with_parts(parts)),
                    None => Cow::Borrowed(self),
                }
            }
            Self::System { .. }
            | Self::User {
                content: MessageContent::Text(_),
            }
            | Self::Assistant { .. }
            | Self::ToolResults { .. }
            | Self::Journal { .. } => Cow::Borrowed(self),
        }
    }

    #[must_use]
    pub fn encoded_len(&self) -> usize {
        match self {
            Self::Journal { message } => message.encoded_len(),
            Self::System { .. }
            | Self::User { .. }
            | Self::Assistant { .. }
            | Self::ToolResults { .. } => crate::replay::json_len(self.for_metering().as_ref()),
        }
    }

    #[must_use]
    pub fn system(content: impl Into<String>) -> Self {
        Self::System {
            content: content.into(),
        }
    }

    #[must_use]
    pub fn user(content: impl Into<String>) -> Self {
        Self::User {
            content: MessageContent::Text(content.into()),
        }
    }

    #[must_use]
    pub fn user_with_parts(parts: Vec<ContentPart>) -> Self {
        Self::User {
            content: MessageContent::Parts(parts),
        }
    }

    #[must_use]
    pub fn tool(call_id: impl Into<ToolCallId>, content: impl Into<String>) -> Self {
        Self::ToolResults {
            content: content.into(),
            tool_call_id: call_id.into(),
        }
    }

    fn assistant(turn: &AssistantTurn) -> Self {
        Self::Assistant { turn: turn.clone() }
    }

    #[must_use]
    pub const fn role(&self) -> &'static str {
        match self {
            Self::Journal { message } => message.role(),
            Self::System { .. } => "system",
            Self::User { .. } => "user",
            Self::Assistant { .. } => "assistant",
            Self::ToolResults { .. } => "tool",
        }
    }

    #[must_use]
    pub fn content(&self) -> Option<&str> {
        match self {
            Self::Journal { message } => message.content(),
            Self::System { content } | Self::ToolResults { content, .. } => Some(content),
            Self::User { content } => content.as_text(),
            Self::Assistant { turn } => turn.content.as_deref(),
        }
    }

    #[must_use]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub fn parts(&self) -> Option<&[ContentPart]> {
        match self {
            Self::User { content } => content.as_parts(),
            _ => None,
        }
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub(crate) fn tool_calls(&self) -> &[ModelToolCall] {
        match self {
            Self::Assistant { turn } => &turn.tool_calls,
            _ => &[],
        }
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub(crate) fn tool_call_id(&self) -> Option<&str> {
        match self {
            Self::ToolResults { tool_call_id, .. } => Some(tool_call_id.as_str()),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ToolCallId(String);

impl ToolCallId {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<String> for ToolCallId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for ToolCallId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ModelToolCall {
    pub id: ToolCallId,
    #[serde(rename = "type")]
    pub kind: String,
    pub function: ModelFunctionCall,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ModelFunctionCall {
    pub name: String,
    pub arguments: String,
}

#[derive(Clone, PartialEq, Serialize)]
pub struct AssistantTurn {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ModelToolCall>,
    #[serde(skip)]
    pub usage: Option<ModelUsage>,
    #[serde(skip)]
    continuation: Continuation,
}

pub mod history;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Continuation {
    Portable {
        model: Option<Box<ModelKey>>,
    },
    OpenRouter {
        client: Box<ModelKey>,
        #[serde(with = "history::router")]
        state: crate::openrouter::Replay,
    },
    Codex {
        client: Box<ModelKey>,
        items: Vec<Value>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Backend {
    Anthropic,
    Bedrock,
    Codex,
    OpenRouter,
    OpenAiCompatible,
}

impl Backend {
    pub(crate) fn trace_names(&self) -> (&'static str, &'static str) {
        match self {
            Self::Anthropic => ("anthropic", "anthropic"),
            Self::Bedrock => ("bedrock", "aws.bedrock"),
            Self::Codex => ("chatgpt-subscription", "openai"),
            Self::OpenRouter => ("openrouter", "openrouter"),
            Self::OpenAiCompatible => ("openai-compatible", "openai-compatible"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct UpstreamModel(String);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReportedModel(String);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ModelKey {
    backend: Backend,
    upstream: UpstreamModel,
    reported: Option<ReportedModel>,
}

impl ModelKey {
    pub fn new(backend: Backend, upstream: &str) -> Self {
        Self {
            backend,
            upstream: UpstreamModel(upstream.to_owned()),
            reported: None,
        }
    }

    pub fn with_reported(mut self, reported: Option<String>) -> Self {
        self.reported = reported.map(ReportedModel);
        self
    }

    pub fn upstream(&self) -> &str {
        &self.upstream.0
    }

    pub fn reported(&self) -> Option<&str> {
        self.reported.as_ref().map(|model| model.0.as_str())
    }

    pub fn same_upstream(&self, other: &Self) -> bool {
        self.backend == other.backend && self.upstream == other.upstream
    }

    pub fn is_for(&self, backend: Backend, upstream: &str) -> bool {
        self.backend == backend && self.upstream.0 == upstream
    }

    #[cfg(test)]
    pub(crate) fn fixture() -> Self {
        Self::new(Backend::Codex, "gpt-test")
    }
}

#[derive(Clone, Serialize)]
#[serde(transparent)]
pub struct OpaqueReasoning {
    raw: Box<serde_json::value::RawValue>,
    #[serde(skip)]
    pub(crate) prefix: Option<crate::openrouter::ReasoningPrefix>,
}

impl<'de> Deserialize<'de> for OpaqueReasoning {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        Self::from_value(&value).map_err(serde::de::Error::custom)
    }
}

impl Eq for OpaqueReasoning {}

impl PartialEq for OpaqueReasoning {
    fn eq(&self, other: &Self) -> bool {
        self.raw.get() == other.raw.get() && self.prefix == other.prefix
    }
}

impl fmt::Debug for OpaqueReasoning {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OpaqueReasoning")
            .field("bytes", &self.bytes().len())
            .finish_non_exhaustive()
    }
}

impl OpaqueReasoning {
    pub fn from_value(value: &Value) -> Result<Self, serde_json::Error> {
        Ok(Self {
            raw: serde_json::value::to_raw_value(value)?,
            prefix: None,
        })
    }

    pub fn prefix(&self) -> Option<crate::openrouter::ReasoningPrefix> {
        self.prefix
    }

    pub fn bytes(&self) -> &[u8] {
        self.raw.get().as_bytes()
    }
}

impl AssistantTurn {
    #[must_use]
    pub fn new(
        content: Option<String>,
        tool_calls: Vec<ModelToolCall>,
        usage: Option<ModelUsage>,
    ) -> Self {
        Self {
            content,
            tool_calls,
            usage,
            continuation: Continuation::Portable { model: None },
        }
    }

    pub(crate) fn with_model_key(mut self, model: ModelKey) -> Self {
        self.continuation = Continuation::Portable {
            model: Some(Box::new(model)),
        };
        self
    }

    pub(crate) fn with_codex_continuation(
        mut self,
        items: Vec<Value>,
        client: ModelKey,
        reported_model: Option<String>,
    ) -> Self {
        self.continuation = Continuation::Codex {
            client: Box::new(client.with_reported(reported_model)),
            items: items
                .into_iter()
                .filter(|item| item.get("type").and_then(Value::as_str) == Some("reasoning"))
                .collect(),
        };
        self
    }

    pub fn model_key(&self) -> Option<&ModelKey> {
        match &self.continuation {
            Continuation::Portable { model } => model.as_deref(),
            Continuation::Codex { client, .. } | Continuation::OpenRouter { client, .. } => {
                Some(client)
            }
        }
    }

    pub(crate) fn has_opaque_reasoning(&self) -> bool {
        match &self.continuation {
            Continuation::Portable { .. } => false,
            Continuation::Codex { items, .. } => !items.is_empty(),
            Continuation::OpenRouter { state, .. } => state.has_reasoning(),
        }
    }

    pub fn opaque_reasoning(&self) -> Result<Vec<OpaqueReasoning>, serde_json::Error> {
        match &self.continuation {
            Continuation::Portable { .. } => Ok(Vec::new()),
            Continuation::Codex { items, .. } => {
                items.iter().map(OpaqueReasoning::from_value).collect()
            }
            Continuation::OpenRouter { state, .. } => Ok(state.reasoning.clone()),
        }
    }

    pub fn clear_continuation(&mut self) {
        self.continuation = Continuation::Portable { model: None };
    }

    pub(crate) fn without_opaque(&self) -> Self {
        Self::new(self.content.clone(), self.tool_calls.clone(), self.usage)
    }

    pub(crate) fn with_openrouter_continuation(
        mut self,
        client: ModelKey,
        state: crate::openrouter::Replay,
    ) -> Self {
        self.continuation = Continuation::OpenRouter {
            client: Box::new(client),
            state,
        };
        self
    }

    pub(crate) fn openrouter_replay(&self) -> Option<&crate::openrouter::Replay> {
        match &self.continuation {
            Continuation::OpenRouter { state, .. } => Some(state),
            Continuation::Portable { .. } | Continuation::Codex { .. } => None,
        }
    }

    pub(crate) fn codex_items(&self) -> Option<&[Value]> {
        match &self.continuation {
            Continuation::Portable { .. } | Continuation::OpenRouter { .. } => None,
            Continuation::Codex { items, .. } => Some(items),
        }
    }
}

impl fmt::Debug for AssistantTurn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Native reasoning belongs on the wire, never in a debug/audit projection.
        formatter
            .debug_struct("AssistantTurn")
            .field("content", &self.content)
            .field("tool_calls", &self.tool_calls)
            .field("usage", &self.usage)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Spending {
    #[default]
    WithinBudget,
    PastLimit,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveText {
    Hidden,
    FromChars(NonZeroUsize),
}

impl Default for LiveText {
    fn default() -> Self {
        Self::FromChars(NonZeroUsize::MIN)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CompletionOptions {
    pub effort: Option<dekopon_core::Effort>,
    live_text: LiveText,
    helper_model: Option<ModelKey>,
    prompt_cache_key: Option<String>,
    stable_prefix: Option<usize>,
    stable_system: Option<usize>,
    instruction_prefix: Option<usize>,
    pub(crate) spending: Spending,
    pub(crate) session: Option<CompletionSession>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct CompletionSession {
    pub(crate) agent: AgentId,
    pub(crate) conversation: SessionConversation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionConversation {
    pub history_id: Option<Arc<str>>,
    pub kind: &'static str,
    pub container: Option<String>,
    pub id: String,
    pub thread: Option<String>,
}

impl CompletionOptions {
    #[must_use]
    pub fn with_helper_history(mut self, messages: &[ModelMessage]) -> Self {
        self.helper_model = messages.iter().rev().find_map(|message| match message {
            ModelMessage::Assistant { turn } => turn.model_key().cloned(),
            ModelMessage::User { .. }
            | ModelMessage::System { .. }
            | ModelMessage::ToolResults { .. }
            | ModelMessage::Journal { .. } => None,
        });
        self
    }

    pub(crate) fn initial_key(&self, configured: ModelKey) -> ModelKey {
        self.helper_model
            .as_ref()
            .filter(|saved| saved.same_upstream(&configured))
            .cloned()
            .unwrap_or(configured)
    }

    #[must_use]
    pub const fn with_effort(mut self, effort: Option<dekopon_core::Effort>) -> Self {
        self.effort = effort;
        self
    }

    #[must_use]
    pub const fn with_live_text(mut self, live_text: LiveText) -> Self {
        self.live_text = live_text;
        self
    }

    #[must_use]
    pub const fn text_can_have_been_seen(&self, sent_chars: usize) -> bool {
        match self.live_text {
            LiveText::Hidden => false,
            LiveText::FromChars(first_seen) => sent_chars >= first_seen.get(),
        }
    }

    #[must_use]
    pub fn with_session(mut self, agent: AgentId, conversation: SessionConversation) -> Self {
        self.session = Some(CompletionSession {
            agent,
            conversation,
        });
        self
    }

    #[must_use]
    pub const fn with_spending(mut self, spending: Spending) -> Self {
        self.spending = spending;
        self
    }

    #[must_use]
    pub fn with_prompt_cache_key(mut self, key: impl Into<String>) -> Self {
        let key = key.into();
        self.prompt_cache_key = (!key.trim().is_empty()).then_some(key);
        self
    }

    #[must_use]
    pub fn prompt_cache_key(&self) -> Option<&str> {
        self.prompt_cache_key.as_deref()
    }

    #[must_use]
    pub const fn with_stable_prefix(mut self, messages: usize) -> Self {
        self.stable_prefix = Some(messages);
        self
    }

    #[must_use]
    pub const fn stable_prefix(&self) -> Option<usize> {
        self.stable_prefix
    }

    #[must_use]
    pub const fn with_stable_system(mut self, messages: usize) -> Self {
        self.stable_system = Some(messages);
        self
    }

    #[must_use]
    pub const fn stable_system(&self) -> Option<usize> {
        self.stable_system
    }

    #[must_use]
    pub const fn with_instruction_prefix(mut self, messages: usize) -> Self {
        self.instruction_prefix = Some(messages);
        self
    }

    pub(crate) fn instruction_prefix(&self) -> usize {
        self.instruction_prefix.unwrap_or(usize::MAX)
    }
}

pub trait ChatModel: Send + Sync {
    fn model_key(&self) -> ModelKey {
        ModelKey::new(Backend::OpenAiCompatible, "portable")
    }

    fn complete_with_usage(
        &self,
        request: GenerateRequest<'_>,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> (Result<AssistantTurn, InferenceError>, Option<ModelUsage>) {
        let result = self.complete(request.messages, request.tools, request.options, on_event);
        let usage = match &result {
            Ok(turn) => turn.usage,
            Err(_) => None,
        };
        (result, usage)
    }

    fn complete_metered(
        &self,
        request: GenerateRequest<'_>,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        mut budget: CallBudget<'_>,
    ) -> Result<AssistantTurn, InferenceError> {
        let admission = budget.admit(request.options)?;
        let started = tokio::time::Instant::now();
        let mut first_content = None;
        let result = self.complete(
            request.messages,
            request.tools,
            request.options,
            &mut |event| {
                match &event {
                    TurnEvent::TextDelta(text) => {
                        first_content.get_or_insert_with(tokio::time::Instant::now);
                        admission.observe_text(text.len());
                    }
                    TurnEvent::Retrying { .. } | TurnEvent::RetryAnswered => {}
                }
                on_event(event)
            },
        );
        let timing = AttemptTiming {
            request_started: Some(started),
            first_content,
            duration: started.elapsed(),
        };
        settle(&budget, admission, None, timing, &result, None);
        result
    }

    fn complete_turn(
        &self,
        messages: &mut Vec<ModelMessage>,
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.complete(messages, tools, options, on_event)
    }

    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError>;
}

#[must_use]
pub fn assistant_message(turn: &AssistantTurn) -> ModelMessage {
    ModelMessage::assistant(turn)
}

pub(crate) use dekopon_model_auth::diagnostic::{MAX_ERROR_BODY_BYTES, sanitize_diagnostic};

#[cfg(test)]
mod durable_key_tests {
    use super::*;

    #[test]
    fn opaque_deserialization_uses_the_compact_constructor() {
        let bytes: OpaqueReasoning = serde_json::from_str("{\n  \"text\":\"a\\nb\"\n}").unwrap();
        assert_eq!(bytes.bytes(), br#"{"text":"a\nb"}"#);
        assert!(!bytes.bytes().contains(&b'\n'));
    }

    #[test]
    fn model_keys_survive_serialization_and_distinguish_reported_models() {
        let key = ModelKey::new(Backend::Codex, "upstream").with_reported(Some("reported".into()));
        let restored: ModelKey =
            serde_json::from_slice(&serde_json::to_vec(&key).unwrap()).unwrap();
        assert_eq!(restored, key);
        assert_ne!(
            restored,
            ModelKey::new(Backend::Codex, "upstream").with_reported(Some("other".into()))
        );
        assert_ne!(
            restored,
            ModelKey::new(Backend::OpenRouter, "upstream").with_reported(Some("reported".into()))
        );
    }

    #[test]
    fn opaque_capture_is_compact_and_never_debugs_its_body() {
        let value = serde_json::json!({"type":"reasoning", "encrypted_content":"opaque-canary\nsecond-line"});
        let opaque = OpaqueReasoning::from_value(&value).unwrap();
        assert!(!opaque.bytes().contains(&b'\n'));
        assert_eq!(
            serde_json::from_slice::<Value>(opaque.bytes()).unwrap(),
            value
        );
        assert!(!format!("{opaque:?}").contains("opaque-canary"));
    }
}
