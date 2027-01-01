use crate::{
    control::TurnControl,
    diagnostic::DiagnosticSecrets,
    error::{
        InferenceError, ProtocolFailure, ProviderFailure, RequestError, TransportFailure, WireError,
    },
    http::{InferenceHttp, Progress, record_phase},
    inference::{Attempt, GenerateRequest, Provider, ReplayStream, StreamEvent},
    model::{
        AssistantTurn, ContentPart, DataUrl, JSON_CONTENT_TYPE, ModelFunctionCall, ModelMessage,
        ModelTool, ModelToolCall,
    },
    sse::{SseEvent, decode_transcript},
    stream::{ModelText, TurnEvent},
};
use dekopon_core::Redacted;
use dekopon_model_token_governor::ModelUsage;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashMap, num::NonZeroU32, ops::ControlFlow, time::Duration};

#[derive(serde::Serialize, Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum TokenParam {
    #[default]
    MaxTokens,
    MaxCompletionTokens,
}

#[derive(Clone, Copy, Debug)]
enum OutputLimit {
    MaxTokens(NonZeroU32),
    MaxCompletionTokens(NonZeroU32),
}

pub struct OpenAiClient {
    http: InferenceHttp,
    endpoint: String,
    model: String,
    name: String,
    bearer_token: Option<Redacted<String>>,
    stream: bool,
    output_limit: Option<OutputLimit>,
}

impl OpenAiClient {
    pub fn new(
        endpoint: impl Into<String>,
        model: impl Into<String>,
        bearer_token: Option<String>,
        timeout: Duration,
        extra_ca_bundles: &[dekopon_core::Redacted<String>],
    ) -> Result<Self, InferenceError> {
        if timeout.is_zero() {
            return Err(RequestError::ZeroTimeout.into());
        }
        let endpoint = endpoint.into();
        if endpoint.trim().is_empty() {
            return Err(RequestError::EmptyEndpoint.into());
        }
        let model = model.into();
        if model.trim().is_empty() {
            return Err(RequestError::EmptyModel.into());
        }
        let bearer_token = bearer_token.and_then(|token| {
            let token = token.trim().to_owned();
            (!token.is_empty()).then_some(Redacted::new(token))
        });
        if bearer_token.is_some() && !allows_bearer_token(&endpoint) {
            return Err(RequestError::InsecureBearer.into());
        }
        Ok(Self {
            http: InferenceHttp::new(timeout, extra_ca_bundles)?,
            endpoint: completion_url(&endpoint),
            name: model.clone(),
            model,
            bearer_token,
            stream: true,
            output_limit: None,
        })
    }

    pub fn model_key(&self) -> crate::model::ModelKey {
        crate::model::ModelKey::new(crate::model::Backend::OpenAiCompatible, &self.model)
    }

    #[must_use]
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    #[must_use]
    pub fn with_streaming(mut self, stream: bool) -> Self {
        self.stream = stream;
        self
    }

    #[must_use]
    pub fn with_output_limit(mut self, limit: NonZeroU32, parameter: TokenParam) -> Self {
        self.output_limit = Some(match parameter {
            TokenParam::MaxTokens => OutputLimit::MaxTokens(limit),
            TokenParam::MaxCompletionTokens => OutputLimit::MaxCompletionTokens(limit),
        });
        self
    }

    async fn exchange(
        &self,
        request: GenerateRequest<'_>,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &TurnControl,
        progress: &mut Progress,
    ) -> Result<AssistantTurn, InferenceError> {
        let span = tracing::Span::current();
        span.record("model.stream", self.stream);
        span.record("cache.style", "automatic");
        let secrets = DiagnosticSecrets::new(self.bearer_token.as_ref());
        let encoded = control
            .run(async {
                let mut messages = Vec::with_capacity(request.messages.len());
                for message in request.messages {
                    messages.push(WireMessage::prepare(message).await?);
                }
                let tools = request
                    .tools
                    .iter()
                    .map(|function| OpenAiTool {
                        kind: "function",
                        function,
                    })
                    .collect::<Vec<_>>();
                let body = ChatRequest {
                    model: &self.model,
                    messages: &messages,
                    tools: &tools,
                    tool_choice: tool_choice(&tools),
                    output_limit: self.output_limit,
                    reasoning_effort: request.options.effort,
                    prompt_cache_key: request.options.prompt_cache_key(),
                    stream: self.stream.then_some(true),
                    stream_options: self.stream.then_some(StreamOptions {
                        include_usage: true,
                    }),
                };
                span.record("tool_choice", body.tool_choice);
                body.chunks()
                    .map_err(|error| InferenceError::Transport(TransportFailure::Encoding(error)))
            })
            .await
            .and_then(|result| result)
            .inspect_err(|_| record_phase(crate::error::FailurePhase::BeforeSend))?;
        let mut builder = self
            .http
            .post(&self.endpoint)
            .header(
                "accept",
                if self.stream {
                    "text/event-stream"
                } else {
                    "application/json"
                },
            )
            .header("content-type", JSON_CONTENT_TYPE)
            .body(reqwest::Body::wrap(
                crate::body::SliceBody::new(&encoded)
                    .map_err(TransportFailure::Body)?
                    .marking(&progress.request),
            ));
        if let Some(token) = &self.bearer_token {
            builder = builder.bearer_auth(token.expose());
        }
        let response = self
            .http
            .send(builder, control, secrets)
            .await?
            .check(control, secrets)
            .await?;
        if !self.stream {
            return response
                .buffered(control, |bytes| {
                    let response: ChatResponse = serde_json::from_slice(bytes)
                        .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?;
                    let reported = response
                        .model
                        .as_deref()
                        .map(|model| secrets.sanitize(model));
                    turn_from_response(secrets, response, progress)
                        .map(|turn| turn.with_model_key(self.model_key().with_reported(reported)))
                })
                .await;
        }
        response.require_sse(secrets)?;
        let mut state = ChatStream::default();
        let mut stream = ReplayStream::Verified;
        let result = response
            .sse(control, progress, &mut |event, progress| match event {
                SseEvent::Done => {
                    state.finish.done();
                    Ok(ControlFlow::Break(()))
                }
                SseEvent::Data(data) => {
                    let chunk = serde_json::from_str(data)
                        .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?;
                    if state
                        .apply(
                            chunk,
                            &mut |event| {
                                progress.observe(event, &mut |event| {
                                    stream.observe(event, control, observe)
                                })
                            },
                            secrets,
                        )?
                        .is_break()
                    {
                        return Err(InferenceError::Cancelled);
                    }
                    Ok(ControlFlow::Continue(()))
                }
            })
            .await;
        progress.usage = state.usage;
        let context = result?;
        control
            .check()
            .inspect_err(|_| record_phase(crate::error::FailurePhase::ReadingBody))?;
        let reported = state.model.as_deref().map(|model| secrets.sanitize(model));
        context
            .finish(state.into_turn(secrets))
            .map(|turn| turn.with_model_key(self.model_key().with_reported(reported)))
    }
}

impl Provider for OpenAiClient {
    async fn attempt<'a>(
        &'a self,
        request: GenerateRequest<'a>,
        observe: &'a mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        control: &'a TurnControl,
    ) -> Attempt {
        self.http
            .generation(
                (&self.name, &self.model),
                crate::model::Backend::OpenAiCompatible,
                "chat-completions",
                request.options,
                async {
                    let mut progress = Progress::new();
                    (
                        self.exchange(request, observe, control, &mut progress)
                            .await,
                        progress,
                    )
                },
            )
            .await
    }
}

#[derive(Debug)]
pub(crate) enum FinishReason {
    Stop,
    ToolCalls,
    Length,
    ContentFilter,
    Error,
    Extension(String),
}

impl<'de> Deserialize<'de> for FinishReason {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Ok(match value.as_str() {
            "stop" => Self::Stop,
            "tool_calls" => Self::ToolCalls,
            "length" => Self::Length,
            "content_filter" => Self::ContentFilter,
            "error" => Self::Error,
            _ => Self::Extension(value),
        })
    }
}

impl FinishReason {
    fn record(&self, secrets: DiagnosticSecrets<'_>) -> Result<(), ProviderFailure> {
        let value = match self {
            Self::Stop => "stop",
            Self::ToolCalls => "tool_calls",
            Self::Length => "length",
            Self::ContentFilter => "content_filter",
            Self::Error => "error",
            Self::Extension(value) => value,
        };
        tracing::Span::current().record("finish.reason", secrets.sanitize(value));
        match self {
            Self::ContentFilter | Self::Error => {
                let mut failure = ProviderFailure::new(200, value);
                failure.code = Some(value.to_owned());
                Err(failure)
            }
            Self::Stop | Self::ToolCalls | Self::Length | Self::Extension(_) => Ok(()),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) enum StreamFinish {
    #[default]
    Pending,
    Complete(Option<FinishReason>),
    Failed(ProviderFailure),
}

impl StreamFinish {
    pub(crate) fn failed(&self) -> bool {
        match self {
            Self::Pending | Self::Complete(_) => false,
            Self::Failed(_) => true,
        }
    }

    pub(crate) fn done(&mut self) {
        if let Self::Pending = self {
            *self = Self::Complete(None);
        }
    }

    pub(crate) fn accepts_delta(
        &mut self,
        reason: Option<FinishReason>,
        secrets: DiagnosticSecrets<'_>,
    ) -> bool {
        if self.failed() {
            return false;
        }
        if let Some(reason) = reason {
            *self = match reason.record(secrets) {
                Ok(()) => Self::Complete(Some(reason)),
                Err(failure) => Self::Failed(failure),
            };
        }
        !self.failed()
    }
}

pub(crate) fn complete_turn(
    content: Option<String>,
    calls: Vec<ModelToolCall>,
    usage: Option<ModelUsage>,
    reason: Option<&FinishReason>,
) -> AssistantTurn {
    tracing::Span::current().record(
        "output.partial",
        matches!(reason, Some(FinishReason::Length)),
    );
    AssistantTurn::new(content, calls, usage)
}

pub(crate) fn stream_failure(error: WireError, secrets: DiagnosticSecrets<'_>) -> ProviderFailure {
    let mut failure = ProviderFailure::new(
        200,
        &secrets.sanitize(error.message.as_deref().unwrap_or("no message")),
    );
    error.describe(&mut failure, secrets);
    failure
}

fn record_model(id: Option<&str>, model: Option<&str>, secrets: DiagnosticSecrets<'_>) {
    for (field, value) in [("gen_ai.response.id", id), ("gen_ai.response.model", model)] {
        if let Some(value) = value {
            tracing::Span::current().record(field, secrets.sanitize(value));
        }
    }
}

fn turn_from_response(
    secrets: crate::diagnostic::DiagnosticSecrets<'_>,
    response: ChatResponse,
    progress: &mut Progress,
) -> Result<AssistantTurn, InferenceError> {
    progress.usage = response.usage.map(ModelUsage::from);
    record_model(response.id.as_deref(), response.model.as_deref(), secrets);
    if let Some(error) = response.error {
        return Err(stream_failure(error, secrets).into());
    }
    let choice = response
        .choices
        .into_iter()
        .next()
        .ok_or(ProtocolFailure::NoChoices)?;
    if let Some(reason) = &choice.finish_reason {
        reason.record(secrets)?;
    }
    let tool_calls = choice
        .message
        .tool_calls
        .into_iter()
        .filter_map(|call| call.into_model(secrets).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    Ok(complete_turn(
        choice.message.content,
        tool_calls,
        progress.usage,
        choice.finish_reason.as_ref(),
    ))
}

// Some servers refuse an empty tools array, and a tool_choice without tools.
pub(crate) fn tool_choice(tools: &[OpenAiTool<'_>]) -> Option<&'static str> {
    (!tools.is_empty()).then_some("auto")
}

#[derive(Debug)]
struct ChatRequest<'a> {
    model: &'a str,
    messages: &'a [WireMessage<'a>],
    tools: &'a [OpenAiTool<'a>],
    tool_choice: Option<&'static str>,
    output_limit: Option<OutputLimit>,
    reasoning_effort: Option<dekopon_core::Effort>,
    prompt_cache_key: Option<&'a str>,
    stream: Option<bool>,
    stream_options: Option<StreamOptions>,
}

impl ChatRequest<'_> {
    fn chunks(&self) -> Result<Vec<crate::body::Chunk>, serde_json::Error> {
        let mut body = crate::body::JsonBody::default();
        body.raw(b"{\"model\":");
        body.value(self.model)?;
        body.raw(b",\"messages\":");
        body.raw(b"[");
        for (index, message) in self.messages.iter().enumerate() {
            if index > 0 {
                body.raw(b",");
            }
            message.chunks(&mut body)?;
        }
        body.raw(b"]");
        if let Some(tool_choice) = self.tool_choice {
            body.raw(b",\"tools\":");
            body.value(self.tools)?;
            body.raw(b",\"tool_choice\":");
            body.value(tool_choice)?;
        }
        if let Some(output_limit) = self.output_limit {
            let (field, limit) = match output_limit {
                OutputLimit::MaxTokens(limit) => (b",\"max_tokens\":".as_slice(), limit),
                OutputLimit::MaxCompletionTokens(limit) => {
                    (b",\"max_completion_tokens\":".as_slice(), limit)
                }
            };
            tracing::Span::current().record("gen_ai.request.max_tokens", i64::from(limit.get()));
            body.raw(field);
            body.value(&limit)?;
        }
        if let Some(effort) = self.reasoning_effort {
            body.raw(br#","reasoning_effort":"#);
            body.value(&effort)?;
        }
        if let Some(key) = self.prompt_cache_key {
            body.raw(b",\"prompt_cache_key\":");
            body.value(key)?;
        }
        if let Some(stream) = self.stream {
            body.raw(b",\"stream\":");
            body.value(&stream)?;
        }
        if let Some(options) = &self.stream_options {
            body.raw(b",\"stream_options\":");
            body.value(options)?;
        }
        body.raw(b"}");
        Ok(body.finish())
    }
}

#[derive(Debug, Serialize)]
struct StreamOptions {
    include_usage: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct WireMessage<'a> {
    #[serde(skip)]
    replay: Option<&'a crate::replay::ReplayMessage>,
    role: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<WireContent<'a>>,
    #[serde(skip_serializing_if = "is_empty")]
    tool_calls: &'a [ModelToolCall],
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<&'a str>,
}

fn is_empty(calls: &&[ModelToolCall]) -> bool {
    calls.is_empty()
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum WireContent<'a> {
    Text(&'a str),
    Parts(Vec<WirePart<'a>>),
}

#[derive(Debug, Serialize)]
#[serde(tag = "type")]
enum WirePart<'a> {
    #[serde(rename = "text")]
    Text {
        text: std::borrow::Cow<'a, str>,
        #[serde(skip_serializing_if = "Option::is_none")]
        cache_control: Option<CacheControl>,
    },
    #[serde(rename = "image_url")]
    ImageUrl { image_url: WireUrl<'a> },
    #[serde(rename = "file")]
    File { file: WireFile<'a> },
    #[serde(rename = "input_audio")]
    InputAudio { input_audio: WireAudio },
}

#[derive(Debug, Serialize)]
struct WireAudio {
    data: crate::model::Base64,
    format: &'static str,
}

#[derive(Debug, Serialize)]
struct WireUrl<'a> {
    url: DataUrl<'a>,
}

#[derive(Debug, Serialize)]
struct WireFile<'a> {
    filename: &'a str,
    file_data: DataUrl<'a>,
}

#[derive(Debug, Serialize)]
pub(crate) struct CacheControl {
    #[serde(rename = "type")]
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    ttl: Option<crate::openrouter::settings::Ttl>,
}

impl CacheControl {
    pub(crate) const fn new(ttl: Option<crate::openrouter::settings::Ttl>) -> Self {
        Self {
            kind: "ephemeral",
            ttl,
        }
    }
}

impl<'a> WireMessage<'a> {
    pub(crate) fn chunks(&self, body: &mut crate::body::JsonBody) -> Result<(), serde_json::Error> {
        match self.replay {
            Some(message) => message.chat(body, &[], None),
            None => body.value(self),
        }
    }

    pub(crate) fn write_unmarked(
        &self,
        writer: impl std::io::Write,
    ) -> Result<(), serde_json::Error> {
        if let Some(WireContent::Parts(parts)) = &self.content
            && let [WirePart::Text { text, .. }] = parts.as_slice()
        {
            serde_json::to_writer(
                writer,
                &WireMessage {
                    content: Some(WireContent::Text(text)),
                    ..*self
                },
            )
        } else {
            serde_json::to_writer(writer, self)
        }
    }

    pub(crate) fn mark_last_text(&mut self, ttl: Option<crate::openrouter::settings::Ttl>) -> bool {
        let marker = Some(CacheControl::new(ttl));
        match &mut self.content {
            Some(WireContent::Text(text)) if !text.is_empty() => {
                self.content = Some(WireContent::Parts(vec![WirePart::Text {
                    text: (*text).into(),
                    cache_control: marker,
                }]));
                true
            }
            Some(WireContent::Parts(parts)) => parts
                .iter_mut()
                .rev()
                .find_map(|part| match part {
                    WirePart::Text {
                        text,
                        cache_control,
                    } => (!text.is_empty()).then_some(cache_control),
                    WirePart::ImageUrl { .. }
                    | WirePart::File { .. }
                    | WirePart::InputAudio { .. } => None,
                })
                .map(|slot| *slot = marker)
                .is_some(),
            Some(WireContent::Text(_)) | None => false,
        }
    }

    pub(crate) async fn prepare(message: &'a ModelMessage) -> Result<Self, InferenceError> {
        let content = if let Some(parts) = message.parts() {
            let mut wire = Vec::with_capacity(parts.len());
            for part in parts {
                let bytes = match part {
                    ContentPart::Image { data, .. }
                    | ContentPart::File { data, .. }
                    | ContentPart::Audio { data, .. } => match data.prepare().await? {
                        crate::asset::Prepared::Original(bytes) => Some(bytes),
                        crate::asset::Prepared::ReleaseNotice(text) => {
                            wire.push(WirePart::Text {
                                text: text.into(),
                                cache_control: None,
                            });
                            continue;
                        }
                    },
                    ContentPart::Text(_) => None,
                };
                wire.push(match part {
                    ContentPart::Text(text) => WirePart::Text {
                        text: text.into(),
                        cache_control: None,
                    },
                    ContentPart::Image { mime, .. } => WirePart::ImageUrl {
                        image_url: WireUrl {
                            url: DataUrl::new(mime, bytes.unwrap_or_default()),
                        },
                    },
                    ContentPart::File { name, mime, .. } => WirePart::File {
                        file: WireFile {
                            filename: name,
                            file_data: DataUrl::new(mime, bytes.unwrap_or_default()),
                        },
                    },
                    ContentPart::Audio { format, .. } => WirePart::InputAudio {
                        input_audio: WireAudio {
                            data: crate::model::Base64(bytes.unwrap_or_default()),
                            format: format.wire(),
                        },
                    },
                });
            }
            Some(WireContent::Parts(wire))
        } else {
            message.content().map(WireContent::Text)
        };
        Ok(Self {
            replay: match message {
                ModelMessage::Journal { message } => Some(message),
                ModelMessage::System { .. }
                | ModelMessage::User { .. }
                | ModelMessage::Assistant { .. }
                | ModelMessage::ToolResults { .. } => None,
            },
            role: message.role(),
            content,
            tool_calls: message.tool_calls(),
            tool_call_id: message.tool_call_id(),
        })
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct OpenAiTool<'a> {
    #[serde(rename = "type")]
    pub(crate) kind: &'static str,
    pub(crate) function: &'a ModelTool,
}

#[derive(Debug, Deserialize)]
struct ChatResponse {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    error: Option<WireError>,
    #[serde(default)]
    choices: Vec<ChatChoice>,
    #[serde(default)]
    usage: Option<crate::wire::ChatUsage>,
}

#[derive(Debug, Deserialize)]
struct ChatChoice {
    #[serde(default)]
    finish_reason: Option<FinishReason>,
    message: WireAssistantMessage,
}

#[derive(Debug, Deserialize)]
struct WireAssistantMessage {
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    tool_calls: Vec<WireToolCall>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct WireToolCall {
    #[serde(default)]
    id: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    function: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct WireFunctionCall {
    name: String,
    arguments: Value,
}

impl WireToolCall {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub(crate) fn into_model(
        self,
        secrets: crate::diagnostic::DiagnosticSecrets<'_>,
    ) -> Result<Option<ModelToolCall>, InferenceError> {
        let call = self;
        if call.kind != "function" {
            tracing::debug!(
                name: "unknown.tool.item.skipped",
                kind = %secrets.sanitize(&call.kind),
                "unknown.tool.item.skipped"
            );
            return Ok(None);
        }
        let function = call
            .function
            .ok_or_else(|| InferenceError::from(ProtocolFailure::IncompleteToolCall))?;
        let function = WireFunctionCall::deserialize(function)
            .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?;
        let arguments = match function.arguments {
            Value::String(arguments) if arguments.is_empty() => "{}".to_owned(),
            Value::String(arguments) => arguments,
            arguments @ Value::Object(_) => {
                serde_json::to_string(&arguments).map_err(ProtocolFailure::Decode)?
            }
            _ => {
                return Err(ProtocolFailure::InvalidToolArguments {
                    name: secrets.sanitize(&function.name),
                }
                .into());
            }
        };

        if call.id.is_empty() || function.name.is_empty() {
            return Err(ProtocolFailure::IncompleteToolCall.into());
        }
        let parsed: Value = serde_json::from_str(&arguments)
            .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?;
        if !parsed.is_object() {
            return Err(ProtocolFailure::InvalidToolArguments {
                name: secrets.sanitize(&function.name),
            }
            .into());
        }
        Ok(Some(ModelToolCall {
            id: call.id.into(),
            kind: call.kind,
            function: ModelFunctionCall {
                name: function.name,
                arguments,
            },
        }))
    }
}

pub(crate) fn replay_transcript(
    secrets: DiagnosticSecrets<'_>,
    body: &str,
    on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
) -> Result<AssistantTurn, InferenceError> {
    let mut state = ChatStream::default();
    decode_transcript(body, &mut |event| match event {
        SseEvent::Done => {
            state.finish.done();
            Ok(ControlFlow::Break(()))
        }
        SseEvent::Data(data) => {
            let chunk = serde_json::from_str(data)
                .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?;
            if state
                .apply(chunk, &mut |event| event.deliver(on_event), secrets)?
                .is_break()
            {
                return Err(InferenceError::Cancelled);
            }
            Ok(ControlFlow::Continue(()))
        }
    })?;
    state.into_turn(secrets)
}

#[derive(Debug, Deserialize)]
struct ChatChunk {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    choices: Vec<ChunkChoice>,
    #[serde(default)]
    usage: Option<crate::wire::ChatUsage>,
    #[serde(default)]
    error: Option<WireError>,
}

#[derive(Debug, Deserialize)]
struct ChunkChoice {
    #[serde(default)]
    delta: Option<ChunkDelta>,
    #[serde(default)]
    finish_reason: Option<FinishReason>,
}

#[derive(Debug, Default, Deserialize)]
struct ChunkDelta {
    reasoning: Option<Value>,
    reasoning_content: Option<Value>,
    reasoning_details: Option<Value>,
    refusal: Option<Value>,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    tool_calls: Option<Vec<ChunkToolCall>>,
}

#[derive(Debug, Deserialize)]
struct ChunkToolCall {
    #[serde(default)]
    index: Option<u64>,
    #[serde(default)]
    id: Option<String>,
    #[serde(rename = "type", default)]
    kind: Option<String>,
    #[serde(default)]
    function: Option<Value>,
}

#[derive(Debug, Default, Deserialize)]
struct ChunkFunction {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    arguments: Option<String>,
}

#[derive(Debug)]
struct StreamedCall {
    id: String,
    kind: String,
    name: String,
    arguments: Option<String>,
}

#[derive(Debug, Default)]
struct ChatStream {
    content: String,
    calls: Vec<StreamedCall>,
    latest: HashMap<u64, usize>,
    usage: Option<ModelUsage>,
    finish: StreamFinish,
    choices_seen: bool,
    response_id: Option<String>,
    model: Option<String>,
}

pub(crate) fn has_output(value: &Value) -> bool {
    match value {
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(fields) => !fields.is_empty(),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

pub(crate) fn reasoned(details: &[Value]) -> bool {
    details.iter().any(|detail| {
        ["text", "summary"]
            .into_iter()
            .filter_map(|field| detail.get(field))
            .any(has_output)
    })
}

impl ChatStream {
    fn apply(
        &mut self,
        chunk: ChatChunk,
        on_event: &mut (dyn FnMut(StreamEvent) -> ControlFlow<()> + Send),
        secrets: crate::diagnostic::DiagnosticSecrets<'_>,
    ) -> Result<ControlFlow<()>, InferenceError> {
        for (field, slot, value) in [
            ("gen_ai.response.id", &mut self.response_id, chunk.id),
            ("gen_ai.response.model", &mut self.model, chunk.model),
        ] {
            if let Some(value) = value
                && slot.as_ref() != Some(&value)
            {
                tracing::Span::current().record(field, secrets.sanitize(&value));
                *slot = Some(value);
            }
        }
        // Overwritten and not added up: some endpoints send one final usage chunk, others repeat a
        // running total in each.
        if let Some(usage) = chunk.usage {
            self.usage = Some(ModelUsage::from(usage));
        }
        if let Some(error) = chunk.error {
            return Err(stream_failure(error, secrets).into());
        }
        for choice in chunk.choices {
            self.choices_seen = true;
            if !self.finish.accepts_delta(choice.finish_reason, secrets) {
                break;
            }
            let delta = choice.delta.unwrap_or_default();
            if let Some(text) = delta.content.filter(|text| !text.is_empty()) {
                self.content.push_str(&text);
                if on_event(StreamEvent::Text(ModelText::from_model(text))).is_break() {
                    return Ok(ControlFlow::Break(()));
                }
            }
            let calls = delta.tool_calls.unwrap_or_default();
            let details = delta.reasoning_details.filter(has_output);
            let content = !calls.is_empty()
                || details
                    .as_ref()
                    .and_then(Value::as_array)
                    .is_some_and(|details| reasoned(details))
                || [delta.reasoning, delta.reasoning_content, delta.refusal]
                    .iter()
                    .flatten()
                    .any(has_output);
            if (content || details.is_some()) && on_event(StreamEvent::non_text(content)).is_break()
            {
                return Ok(ControlFlow::Break(()));
            }
            for fragment in calls {
                self.merge_call(fragment, secrets)?;
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    fn merge_call(
        &mut self,
        fragment: ChunkToolCall,
        secrets: DiagnosticSecrets<'_>,
    ) -> Result<(), InferenceError> {
        let index = fragment.index.unwrap_or(0);
        let existing = self.latest.get(&index).copied();
        let held_kind = existing
            .map(|position| self.calls[position].kind.as_str())
            .filter(|kind| !kind.is_empty())
            .unwrap_or("function");
        let kind = fragment
            .kind
            .as_deref()
            .filter(|kind| !kind.is_empty())
            .unwrap_or(held_kind);
        let function = if kind == "function" {
            fragment
                .function
                .map(ChunkFunction::deserialize)
                .transpose()
                .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?
                .unwrap_or_default()
        } else {
            ChunkFunction::default()
        };
        let name = function.name.filter(|name| !name.is_empty());
        let arguments = function.arguments;

        let slot = match existing {
            // Ollama reports every parallel call at index 0, so a fragment naming a function when
            // that index already has one starts a new call.
            Some(position)
                if kind != held_kind
                    || (name.is_some() && !self.calls[position].name.is_empty()) =>
            {
                None
            }
            other => other,
        };
        let Some(position) = slot else {
            self.calls.push(StreamedCall {
                id: fragment.id.unwrap_or_default(),
                kind: fragment.kind.unwrap_or_default(),
                name: name.unwrap_or_default(),
                arguments,
            });
            self.latest.insert(index, self.calls.len() - 1);
            return Ok(());
        };
        let call = &mut self.calls[position];
        if let Some(id) = fragment.id.filter(|id| !id.is_empty()) {
            call.id = id;
        }
        if let Some(kind) = fragment.kind.filter(|kind| !kind.is_empty()) {
            call.kind = kind;
        }
        if let Some(name) = name {
            call.name = name;
        }
        if let Some(arguments) = arguments {
            call.arguments
                .get_or_insert_with(String::new)
                .push_str(&arguments);
        }
        Ok(())
    }

    fn into_turn(
        self,
        secrets: crate::diagnostic::DiagnosticSecrets<'_>,
    ) -> Result<AssistantTurn, InferenceError> {
        let reason = match self.finish {
            StreamFinish::Pending => return Err(ProtocolFailure::MissingTerminal.into()),
            StreamFinish::Failed(failure) => return Err(failure.into()),
            StreamFinish::Complete(reason) => reason,
        };
        if !self.choices_seen {
            return Err(ProtocolFailure::NoChoices.into());
        }
        let tool_calls = self
            .calls
            .into_iter()
            .filter_map(|call| {
                WireToolCall {
                    id: call.id,
                    kind: if call.kind.is_empty() {
                        "function".to_owned()
                    } else {
                        call.kind
                    },
                    function: Some(
                        serde_json::json!({"name": call.name, "arguments": call.arguments}),
                    ),
                }
                .into_model(secrets)
                .transpose()
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(complete_turn(
            (!self.content.is_empty()).then_some(self.content),
            tool_calls,
            self.usage,
            reason.as_ref(),
        ))
    }
}

fn allows_bearer_token(endpoint: &str) -> bool {
    let Ok(uri) = endpoint.parse::<http::Uri>() else {
        return false;
    };
    let Some(scheme) = uri.scheme_str() else {
        return false;
    };
    if scheme.eq_ignore_ascii_case("https") {
        return true;
    }
    scheme.eq_ignore_ascii_case("http") && uri.host().is_some_and(is_loopback_host)
}

fn is_loopback_host(host: &str) -> bool {
    let host = host
        .strip_prefix('[')
        .and_then(|literal| literal.strip_suffix(']'))
        .unwrap_or(host)
        .to_ascii_lowercase();
    matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1")
}

fn completion_url(endpoint: &str) -> String {
    let endpoint = endpoint.trim_end_matches('/');
    if endpoint.ends_with("/chat/completions") {
        endpoint.to_owned()
    } else {
        format!("{endpoint}/chat/completions")
    }
}

#[cfg(test)]
pub(crate) async fn request_body_json(messages: &[ModelMessage]) -> serde_json::Value {
    let mut prepared = Vec::new();
    for message in messages {
        prepared.push(WireMessage::prepare(message).await.unwrap());
    }
    let body = ChatRequest {
        model: "gpt-test",
        messages: &prepared,
        tools: &[],
        tool_choice: Some("auto"),
        output_limit: None,
        reasoning_effort: None,
        prompt_cache_key: None,
        stream: None,
        stream_options: None,
    };
    let chunks = body.chunks().unwrap();
    serde_json::from_slice(&crate::body::collect(&chunks).await.unwrap()).unwrap()
}

#[cfg(test)]
mod tests {
    use crate::trace_capture::exported;
    use serde_json::json;

    use std::time::Duration;

    use serde_json::Value;

    use super::{
        AssistantTurn, ChatResponse, ContentPart, ControlFlow, InferenceError, ModelFunctionCall,
        ModelMessage, ModelTool, ModelToolCall, ModelUsage, OpenAiClient, Progress, TurnEvent,
        WireMessage, WireToolCall, completion_url, replay_transcript, turn_from_response,
    };
    use crate::diagnostic::DiagnosticSecrets;
    use crate::error::AuthError;
    use crate::mock::{MockResponse, MockServer};
    use crate::model::{CompletionOptions, ModelKey, assistant_message};
    use crate::{
        control::TurnControl,
        inference::{GenerateRequest, InferenceModel},
    };
    use tracing::instrument::WithSubscriber as _;

    async fn generate(
        model: &OpenAiClient,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let control =
            TurnControl::new(tokio::sync::watch::channel(false).1, Duration::from_secs(2))?;
        model
            .generate(
                GenerateRequest {
                    messages,
                    tools,
                    options,
                },
                observe,
                &control,
            )
            .await
    }

    #[tokio::test]
    async fn compatible_cancellation_interrupts_silent_streamed_and_buffered_bodies() {
        for stream in [true, false] {
            let reply = if stream {
                MockResponse::sse("data: [DONE]\n\n")
            } else {
                MockResponse::json(json!({"choices":[]}))
            };
            let (reply, ready, release) = reply.stalled();
            let server = MockServer::start(vec![reply]);
            let client = OpenAiClient::new(
                server.base_url(),
                "fixture",
                None,
                Duration::from_secs(2),
                &[],
            )
            .unwrap()
            .with_streaming(stream);
            let (cancel, watch) = tokio::sync::watch::channel(false);
            let control = TurnControl::new(watch, Duration::from_secs(2)).unwrap();
            let options = CompletionOptions::default();
            let request = GenerateRequest {
                messages: &[],
                tools: &[],
                options: &options,
            };
            let mut observe = ignored;
            let trace = crate::trace_capture::TraceCapture::default();
            let call = client
                .generate(request, &mut observe, &control)
                .with_subscriber(trace.subscriber());
            let (result, ()) = tokio::join!(call, async {
                ready.await.unwrap();
                tokio::time::timeout(Duration::from_secs(2), async {
                    while trace.field("http.response.status_code").is_none() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the client records the status it read");
                cancel.send(true).unwrap();
            });
            drop(release);
            assert!(matches!(result, Err(InferenceError::Cancelled)));
            assert_eq!(server.requests().len(), 1);
            assert_eq!(
                trace.field("error.phase").as_deref(),
                Some("\"reading-body\"")
            );
        }
    }

    #[tokio::test]
    async fn reported_models_never_retain_the_bearer_token_in_either_response_mode() {
        for stream in [true, false] {
            let body = json!({"id":"chatcmpl-trace","model":"sk-reviewer-canary","choices":[{"message":{"content":"ok"},"delta":{"content":"ok"},"finish_reason":"stop"}]});
            let response = if stream {
                MockResponse::sse(&format!("data: {body}\n\ndata: [DONE]\n\n"))
            } else {
                MockResponse::json(body)
            };
            let server = MockServer::start(vec![response]);
            let client = OpenAiClient::new(
                server.base_url(),
                "configured",
                Some("sk-reviewer-canary".to_owned()),
                Duration::from_secs(2),
                &[],
            )
            .unwrap()
            .with_streaming(stream)
            .with_name("compatible-trace");
            let trace = crate::trace_capture::TraceCapture::default();
            let turn = generate(
                &client,
                &[],
                &[],
                &CompletionOptions::default().with_prompt_cache_key("affinity-sentinel"),
                &mut ignored,
            )
            .with_subscriber(trace.subscriber())
            .await
            .unwrap();
            trace.assert_exchange("openai-compatible", "chat-completions");
            for (field, value) in [
                ("model.name", "\"compatible-trace\""),
                ("gen_ai.response.model", "\"[REDACTED]\""),
                ("gen_ai.response.id", "\"chatcmpl-trace\""),
                ("finish.reason", "\"stop\""),
                ("model.stream", if stream { "true" } else { "false" }),
            ] {
                assert_eq!(trace.field(field).as_deref(), Some(value), "{field}");
            }
            for secret in ["sk-reviewer-canary", "affinity-sentinel"] {
                assert!(!trace.text().contains(secret), "{secret}");
            }
            let key = turn.model_key().unwrap();
            assert_eq!(key.reported(), Some("[REDACTED]"));
            assert!(!format!("{key:?}").contains("sk-reviewer-canary"));
            assert!(
                !serde_json::to_string(key)
                    .unwrap()
                    .contains("sk-reviewer-canary")
            );
        }
    }

    async fn buffered_at_size(bytes: usize) -> Result<AssistantTurn, InferenceError> {
        let empty = json!({"choices":[{"message":{"content":""}}]});
        let body = json!({"choices":[{"message":{"content":"x".repeat(bytes - empty.to_string().len())}}]});
        assert_eq!(body.to_string().len(), bytes);
        let server = MockServer::start(vec![MockResponse::json(body)]);
        let client = OpenAiClient::new(
            server.base_url(),
            "fixture",
            None,
            Duration::from_secs(5),
            &[],
        )
        .unwrap()
        .with_streaming(false);
        generate(
            &client,
            &[],
            &[],
            &CompletionOptions::default(),
            &mut ignored,
        )
        .await
    }

    #[tokio::test]
    async fn a_buffered_response_one_byte_over_the_existing_ceiling_is_refused() {
        let (result, span) = crate::trace_capture::exported_model_span(buffered_at_size(
            crate::http::MAX_BUFFERED_BYTES + 1,
        ))
        .await;
        crate::trace_capture::assert_http_outcome(
            &span,
            200,
            "over_limit",
            opentelemetry::trace::Status::Unset,
        );
        assert!(matches!(
            result,
            Err(InferenceError::Protocol(
                crate::error::ProtocolFailure::BufferedTooLarge
            ))
        ));
    }

    #[tokio::test]
    async fn an_oversized_stream_reports_a_limit_without_a_fault() {
        let bytes = usize::try_from(crate::sse::MAX_STREAM_BYTES).unwrap();
        let server = MockServer::start(vec![MockResponse::sse(&format!(":{}", "x".repeat(bytes)))]);
        let client = OpenAiClient::new(
            server.base_url(),
            "fixture",
            None,
            Duration::from_secs(5),
            &[],
        )
        .unwrap();
        let (result, span) = crate::trace_capture::exported_model_span(generate(
            &client,
            &[],
            &[],
            &CompletionOptions::default(),
            &mut ignored,
        ))
        .await;
        assert!(matches!(
            result,
            Err(InferenceError::Protocol(
                crate::error::ProtocolFailure::StreamTooLarge
            ))
        ));
        crate::trace_capture::assert_http_outcome(
            &span,
            200,
            "over_limit",
            opentelemetry::trace::Status::Unset,
        );
    }

    #[tokio::test]
    async fn an_empty_account_or_a_full_context_is_classed_by_status_code_or_type() {
        use crate::error::FailureClass::{ContextTooLong, OutOfCredit};
        use tracing::instrument::WithSubscriber as _;
        let status = |status, error| (status, None, error);
        let streamed = |error| (200, None, error);
        for ((status, wait, error), class) in [
            (status(402, json!({})), Some(OutOfCredit)),
            ((402, Some("30"), json!({})), None),
            (status(413, json!({})), Some(ContextTooLong)),
            (
                status(403, json!({"code":"insufficient_quota"})),
                Some(OutOfCredit),
            ),
            (
                status(429, json!({"type":"insufficient_quota","code":null})),
                Some(OutOfCredit),
            ),
            (
                status(429, json!({"type":"credit_balance_exhausted"})),
                Some(OutOfCredit),
            ),
            (
                status(429, json!({"code":"project_spend_limit_exceeded"})),
                Some(OutOfCredit),
            ),
            (
                status(429, json!({"code":"organization_usage_limit_exceeded"})),
                Some(OutOfCredit),
            ),
            (
                status(400, json!({"code":"context_length_exceeded"})),
                Some(ContextTooLong),
            ),
            (status(400, json!({"code":"402"})), None),
            (
                status(
                    400,
                    json!({"code":"invalid_value","type":"invalid_request_error"}),
                ),
                None,
            ),
            (
                status(400, json!({"message":"maximum context_length_exceeded"})),
                None,
            ),
            (
                status(429, json!({"code":"rate_limit_exceeded","type":"requests"})),
                None,
            ),
            (
                streamed(json!({"code":"insufficient_quota"})),
                Some(OutOfCredit),
            ),
            (
                streamed(json!({"type":"insufficient_quota"})),
                Some(OutOfCredit),
            ),
            (streamed(json!({"code":402})), Some(OutOfCredit)),
            (
                streamed(json!({"code":"context_length_exceeded"})),
                Some(ContextTooLong),
            ),
            (streamed(json!({"code":413})), Some(ContextTooLong)),
            (
                streamed(json!({"code":"server_error","type":{"odd":1}})),
                None,
            ),
        ] {
            let body = json!({"error":error});
            let responses = if status == 200 {
                vec![
                    (true, MockResponse::sse(&format!("data: {body}\n\n"))),
                    (false, MockResponse::json(body)),
                ]
            } else {
                let refused = MockResponse::failure(status, body);
                vec![(
                    true,
                    match wait {
                        Some(wait) => refused.header("retry-after", wait),
                        None => refused,
                    },
                )]
            };
            for (stream, response) in responses {
                let server = MockServer::start(vec![response]);
                let client = OpenAiClient::new(
                    server.base_url(),
                    "fixture",
                    None,
                    Duration::from_secs(2),
                    &[],
                )
                .unwrap()
                .with_streaming(stream);
                let trace = crate::trace_capture::TraceCapture::default();
                let failure = generate(
                    &client,
                    &[],
                    &[],
                    &CompletionOptions::default(),
                    &mut ignored,
                )
                .with_subscriber(trace.subscriber())
                .await
                .unwrap_err();
                assert_eq!(failure.class(), class, "{status} {error}");
                assert_eq!(
                    trace.field("error.class"),
                    class.map(|class| format!("{:?}", class.as_str())),
                    "{status} {error}"
                );
                assert_eq!(
                    failure.allows_failover(),
                    matches!(status, 402 | 429),
                    "{status} {error}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_body_io_failure_retains_its_transport_source_and_safe_request_id_in_both_modes() {
        for stream in [true, false] {
            let body = if stream {
                MockResponse::sse("data: {}\n\n")
            } else {
                MockResponse::json(json!({"choices":[]}))
            };
            let server = MockServer::start(vec![
                body.interrupted_at(1).header("x-request-id", "req-io"),
            ]);
            let client = OpenAiClient::new(
                server.base_url(),
                "fixture",
                None,
                Duration::from_secs(2),
                &[],
            )
            .unwrap()
            .with_streaming(stream);
            let error = generate(
                &client,
                &[],
                &[],
                &CompletionOptions::default(),
                &mut ignored,
            )
            .await
            .unwrap_err();
            assert!(
                matches!(&error, InferenceError::Transport(crate::error::TransportFailure::Http { context, source }) if context.status == Some(200) && context.request_id.as_deref() == Some("req-io") && source.is_decode()),
                "{error:?}"
            );
        }
    }

    #[tokio::test]
    async fn buffered_and_streamed_200_errors_keep_codes_and_redact_credentials() {
        let token = "synthetic-compatible-secret";
        for stream in [true, false] {
            let body = json!({"model":token, "error":{"code":token, "message":token}});
            let response = if stream {
                MockResponse::sse(&format!("data: {body}\n\n"))
            } else {
                MockResponse::json(body)
            };
            let server = MockServer::start(vec![response.header("x-request-id", token)]);
            let client = OpenAiClient::new(
                server.base_url(),
                "fixture",
                Some(token.to_owned()),
                Duration::from_secs(2),
                &[],
            )
            .unwrap()
            .with_streaming(stream);
            let trace = crate::trace_capture::TraceCapture::default();
            let error = generate(
                &client,
                &[],
                &[],
                &CompletionOptions::default(),
                &mut ignored,
            )
            .with_subscriber(trace.subscriber())
            .await
            .unwrap_err();
            assert!(
                matches!(&error, InferenceError::Provider(context) if context.status == Some(200) && context.code.as_deref() == Some("[REDACTED]") && context.request_id.as_deref() == Some("[REDACTED]"))
            );
            assert!(!format!("{error} {error:?} {}", trace.text()).contains(token));
        }
    }

    #[tokio::test]
    async fn text_finish_reasons_agree_across_modes() {
        for reason in [
            "stop",
            "length",
            "provider_extension",
            "content_filter",
            "error",
        ] {
            let buffered =
                json!({"choices":[{"message":{"content":"answer"}, "finish_reason":reason}]});
            let streamed = format!(
                "data: {}\n\n",
                json!({"choices":[{"delta":{"content":"answer"}, "finish_reason":reason}]})
            );
            let expected = turn_from_response(
                crate::diagnostic::DiagnosticSecrets::default(),
                serde_json::from_value(buffered).unwrap(),
                &mut Progress::new(),
            );
            let actual = replay_transcript(
                crate::diagnostic::DiagnosticSecrets::default(),
                &streamed,
                &mut ignored,
            );
            if matches!(reason, "content_filter" | "error") {
                for refused in [expected, actual] {
                    assert!(
                        matches!(refused, Err(InferenceError::Provider(context)) if context.status == Some(200))
                    );
                }
                continue;
            }
            let actual = actual.unwrap();
            assert_eq!(expected.unwrap(), actual);
            assert_eq!(actual.content.as_deref(), Some("answer"));
        }
    }

    #[tokio::test]
    async fn an_error_finish_ignores_later_output_and_keeps_final_usage() {
        let finish = json!({"choices":[{"delta":{},"finish_reason":"error"}]});
        let later = json!({"choices":[{"delta":{"content":"🍊"},"finish_reason":"stop"}]});
        let usage = json!({"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":4}});
        let body =
            format!("data: {finish}\r\n\r\ndata: {later}\r\n\r\ndata: {usage}\r\n\r\ndata: [DONE]");
        let server = MockServer::start(vec![
            MockResponse::sse(&body)
                .split(1)
                .header("x-request-id", "req-finish"),
        ]);
        let client = OpenAiClient::new(
            server.base_url(),
            "fixture",
            None,
            Duration::from_secs(2),
            &[],
        )
        .unwrap();
        let (result, span) = crate::trace_capture::exported_model_span(generate(
            &client,
            &[],
            &[],
            &CompletionOptions::default(),
            &mut |_| panic!("unexpected output"),
        ))
        .await;
        assert!(matches!(result, Err(InferenceError::Provider(context))
            if context.request_id.as_deref() == Some("req-finish")));
        assert_eq!(exported(&span, "finish.reason"), ["error"]);
        assert_eq!(exported(&span, "gen_ai.usage.input_tokens"), ["12"]);
        assert_eq!(exported(&span, "gen_ai.usage.output_tokens"), ["4"]);
    }

    #[test]
    fn a_length_finish_keeps_a_complete_call_and_refuses_one_without_an_id_or_name() {
        for (id, name) in [("call", "tool"), ("", "tool"), ("call", "")] {
            let calls = json!([{"index":0,"id":id,"type":"function","function":{"name":name,"arguments":"{}"}}]);
            let response =
                json!({"choices":[{"message":{"tool_calls":calls},"finish_reason":"length"}]});
            let chunk =
                json!({"choices":[{"delta":{"tool_calls":calls},"finish_reason":"length"}]});
            for result in [
                turn_from_response(
                    DiagnosticSecrets::default(),
                    serde_json::from_value(response).unwrap(),
                    &mut Progress::new(),
                ),
                replay_transcript(
                    DiagnosticSecrets::default(),
                    &format!("data: {chunk}\n\n"),
                    &mut ignored,
                ),
            ] {
                if id.is_empty() || name.is_empty() {
                    assert!(matches!(
                        result,
                        Err(InferenceError::Protocol(
                            crate::error::ProtocolFailure::IncompleteToolCall
                        ))
                    ));
                } else {
                    assert_eq!(result.unwrap().tool_calls.len(), 1);
                }
            }
        }
    }

    #[tokio::test]
    async fn foreign_reasoning_is_dropped_without_losing_portable_text() {
        let server = MockServer::start(vec![MockResponse::sse(
            "data: {\"choices\":[{\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
        )]);
        let client = OpenAiClient::new(
            server.base_url(),
            "fixture",
            None,
            Duration::from_secs(2),
            &[],
        )
        .unwrap();
        let turn = AssistantTurn::new(Some("portable projection".into()), Vec::new(), None)
            .with_codex_continuation(
                vec![json!({"type":"reasoning","encrypted_content":"opaque-canary"})],
                ModelKey::fixture(),
                None,
            );
        generate(
            &client,
            &[assistant_message(&turn)],
            &[],
            &CompletionOptions::default(),
            &mut ignored,
        )
        .await
        .unwrap();
        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        let body: Value =
            serde_json::from_str(requests[0].split_once("\r\n\r\n").unwrap().1).unwrap();
        assert_eq!(body["messages"][0]["content"], "portable projection");
        assert!(!requests[0].contains("opaque-canary"));
    }

    #[tokio::test]
    async fn a_streamed_call_with_many_deltas_exports_its_outcome_and_usage_within_the_attribute_limit()
     {
        const DELTAS: usize = 300;
        let delta = json!({"id":"chatcmpl-many","model":"reported-model","choices":[{"delta":{"content":"x"}}]});
        let last = json!({"id":"chatcmpl-many","model":"reported-model","choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":11,"completion_tokens":300,"total_tokens":311,"prompt_tokens_details":{"cached_tokens":3,"cache_write_tokens":"ignored-compatible-extension"},"completion_tokens_details":{"reasoning_tokens":2}}});
        let mut body = format!("data: {delta}\n\n").repeat(DELTAS);
        body.push_str(&format!("data: {last}\n\ndata: [DONE]\n\n"));
        let server = MockServer::start(vec![MockResponse::sse(&body).split(64)]);
        let client = OpenAiClient::new(
            server.base_url(),
            "fixture",
            None,
            Duration::from_secs(2),
            &[],
        )
        .unwrap();
        let (turn, span) = crate::trace_capture::exported_model_span(generate(
            &client,
            &[],
            &[],
            &CompletionOptions::default(),
            &mut ignored,
        ))
        .await;
        assert_eq!(turn.unwrap().content.map(|text| text.len()), Some(DELTAS));
        let attribute = |key: &str| {
            span.attributes
                .iter()
                .find(|attribute| attribute.key.as_str() == key)
                .map(|attribute| attribute.value.to_string())
        };
        assert_eq!(attribute("outcome").as_deref(), Some("succeeded"));
        assert_eq!(span.status, opentelemetry::trace::Status::Unset);
        assert_eq!(attribute("stream.deltas"), Some(DELTAS.to_string()));
        crate::trace_capture::assert_answer(
            &span,
            "openai-compatible",
            "openai-compatible",
            ("fixture", "fixture"),
            &[
                ("gen_ai.usage.input_tokens", 11),
                ("gen_ai.usage.output_tokens", 300),
                ("usage.total_tokens", 311),
                ("gen_ai.usage.cache_read.input_tokens", 3),
                ("gen_ai.usage.reasoning.output_tokens", 2),
            ],
        );
        assert_eq!(
            attribute("gen_ai.response.model").as_deref(),
            Some("reported-model")
        );
        crate::trace_capture::assert_tool_options(&span, &request_body(&server.requests()[0]));
        assert_eq!(span.dropped_attributes_count, 0);
        assert_eq!(attribute("output.partial").as_deref(), Some("false"));
        let mut keys = span
            .attributes
            .iter()
            .map(|attribute| attribute.key.as_str())
            .collect::<Vec<_>>();
        keys.sort_unstable();
        let recorded = keys.len();
        keys.dedup();
        assert_eq!(keys.len(), recorded, "a field was exported more than once");
        assert!(
            span.attributes.len()
                < opentelemetry_sdk::trace::SpanLimits::default().max_attributes_per_span as usize,
            "{}",
            span.attributes.len()
        );
    }

    #[tokio::test]
    async fn model_replies_distinguish_refusals_limits_and_faults() {
        use opentelemetry::trace::Status;
        for (status, word, expected) in [
            (402, "over_limit", Status::Unset),
            (403, "refused_by_service", Status::Unset),
            (404, "not_found", Status::Unset),
            (429, "over_limit", Status::Unset),
            (502, "failed", Status::error("")),
        ] {
            let server = MockServer::start(vec![MockResponse::failure(status, json!({}))]);
            let client = OpenAiClient::new(
                server.base_url(),
                "fixture",
                None,
                Duration::from_secs(2),
                &[],
            )
            .unwrap();
            let (result, span) = crate::trace_capture::exported_model_span(generate(
                &client,
                &[],
                &[],
                &CompletionOptions::default(),
                &mut ignored,
            ))
            .await;
            assert!(result.is_err());
            crate::trace_capture::assert_http_outcome(&span, status, word, expected);
            assert_eq!(exported(&span, "error.type"), [status.to_string()]);
        }
    }

    #[tokio::test]
    async fn errors_inside_successful_responses_keep_the_http_status_and_report_the_limit() {
        for (error, stream) in [
            (json!({"code":"rate_limit_exceeded"}), true),
            (json!({"type":"rate_limit_exceeded"}), false),
            (json!({"code":429}), false),
        ] {
            let body = json!({"error":error});
            let response = if stream {
                MockResponse::sse(&format!("data: {body}\n\n"))
            } else {
                MockResponse::json(body)
            };
            let server = MockServer::start(vec![response]);
            let client = OpenAiClient::new(
                server.base_url(),
                "fixture",
                None,
                Duration::from_secs(2),
                &[],
            )
            .unwrap()
            .with_streaming(stream);
            let (result, span) = crate::trace_capture::exported_model_span(generate(
                &client,
                &[],
                &[],
                &CompletionOptions::default(),
                &mut ignored,
            ))
            .await;
            assert!(matches!(result, Err(InferenceError::Provider(_))));
            crate::trace_capture::assert_http_outcome(
                &span,
                200,
                "over_limit",
                opentelemetry::trace::Status::Unset,
            );
        }
    }

    #[tokio::test]
    async fn a_cancelled_stream_exports_partial_output_once_without_an_error_status() {
        let body = frames(&[
            r#"{"choices":[{"delta":{"content":"first"}}]}"#,
            r#"{"choices":[{"delta":{"content":"second"}}]}"#,
        ]);
        let server = MockServer::start(vec![MockResponse::sse(&body)]);
        let client = OpenAiClient::new(
            server.base_url(),
            "fixture",
            None,
            Duration::from_secs(2),
            &[],
        )
        .unwrap();
        let mut observe = |_| ControlFlow::Break(());
        let (result, span) = crate::trace_capture::exported_model_span(generate(
            &client,
            &[],
            &[],
            &CompletionOptions::default(),
            &mut observe,
        ))
        .await;
        assert!(matches!(result, Err(InferenceError::Cancelled)));
        assert_eq!(span.status, opentelemetry::trace::Status::Unset);
        assert_eq!(exported(&span, "outcome"), ["cancelled"]);
        assert_eq!(exported(&span, "output.partial"), ["true"]);
        assert_eq!(exported(&span, "model.stream"), ["true"]);
    }

    #[tokio::test]
    async fn a_deadline_exceeded_call_exports_an_error_status_without_a_description() {
        let (reply, _ready, release) = MockResponse::sse("data: [DONE]\n\n").stalled();
        let server = MockServer::start(vec![reply]);
        let client = OpenAiClient::new(
            server.base_url(),
            "fixture",
            None,
            Duration::from_secs(2),
            &[],
        )
        .unwrap();
        let control = TurnControl::new(
            tokio::sync::watch::channel(false).1,
            Duration::from_millis(200),
        )
        .unwrap();
        let (result, span) = crate::trace_capture::exported_model_span(client.generate(
            GenerateRequest {
                messages: &[],
                tools: &[],
                options: &CompletionOptions::default(),
            },
            &mut ignored,
            &control,
        ))
        .await;
        drop(release);
        assert!(matches!(result, Err(InferenceError::DeadlineExceeded)));
        assert_eq!(span.status, opentelemetry::trace::Status::error(""));
        assert_eq!(exported(&span, "outcome"), ["timed_out"]);
        assert_eq!(exported(&span, "error.type"), ["deadline-exceeded"]);
    }

    #[tokio::test]
    async fn protocol_failures_keep_known_sanitized_headers_and_body_phase() {
        let token = "synthetic-header-secret";
        for (stream, reply) in [
            (false, MockResponse::sse("{")),
            (true, MockResponse::sse("data: {\n\n")),
            (
                true,
                MockResponse::sse(
                    r#"data: {"choices":[{"delta":{"content":"partial"}}]}

"#,
                ),
            ),
            (
                true,
                MockResponse::sse(
                    r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call","function":{"name":"tool","arguments":"{"}}]},"finish_reason":"tool_calls"}]}

"#,
                ),
            ),
        ] {
            let server = MockServer::start(vec![reply.header("x-request-id", token)]);
            let client = OpenAiClient::new(
                server.base_url(),
                "fixture",
                Some(token.to_owned()),
                Duration::from_secs(2),
                &[],
            )
            .unwrap()
            .with_streaming(stream);
            let trace = crate::trace_capture::TraceCapture::default();
            let error = generate(
                &client,
                &[],
                &[],
                &CompletionOptions::default(),
                &mut ignored,
            )
            .with_subscriber(trace.subscriber())
            .await
            .unwrap_err();
            assert!(matches!(error, InferenceError::Protocol(_)));
            let fields = trace.text();
            assert!(fields.contains("http.response.status_code=200"), "{fields}");
            assert!(
                fields.contains("provider.request_id=\"[REDACTED]\""),
                "{fields}"
            );
            assert!(fields.contains("error.phase=\"reading-body\""), "{fields}");
            assert!(!fields.contains(token));
        }
    }

    #[tokio::test]
    async fn cancellation_after_visible_output_keeps_headers_and_body_phase() {
        let token = "synthetic-cancel-secret";
        let body = frames(&[r#"{"choices":[{"delta":{"content":"partial"}}]}"#, "[DONE]"]);
        let server =
            MockServer::start(vec![MockResponse::sse(&body).header("x-request-id", token)]);
        let client = OpenAiClient::new(
            server.base_url(),
            "fixture",
            Some(token.to_owned()),
            Duration::from_secs(2),
            &[],
        )
        .unwrap();
        let (cancel, watch) = tokio::sync::watch::channel(false);
        let control = TurnControl::new(watch, Duration::from_secs(2)).unwrap();
        let trace = crate::trace_capture::TraceCapture::default();
        let mut observe = |_| {
            cancel.send(true).unwrap();
            ControlFlow::Continue(())
        };
        let result = client
            .generate(
                GenerateRequest {
                    messages: &[],
                    tools: &[],
                    options: &CompletionOptions::default(),
                },
                &mut observe,
                &control,
            )
            .with_subscriber(trace.subscriber())
            .await;
        assert!(matches!(result, Err(InferenceError::Cancelled)));
        let fields = trace.text();
        assert!(fields.contains("http.response.status_code=200"), "{fields}");
        assert!(
            fields.contains("provider.request_id=\"[REDACTED]\""),
            "{fields}"
        );
        assert!(fields.contains("error.phase=\"reading-body\""), "{fields}");
        assert!(fields.contains("output.partial=true"), "{fields}");
        assert!(!fields.contains(token));
    }

    fn ignored(_event: TurnEvent) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    fn recorded(events: &[TurnEvent]) -> Vec<String> {
        events
            .iter()
            .map(|event| match event {
                TurnEvent::TextDelta(text) => format!("text:{}", text.as_str()),
                TurnEvent::Retrying { .. } | TurnEvent::RetryAnswered => panic!("unexpected retry"),
            })
            .collect()
    }

    #[tokio::test]
    async fn an_endpoint_that_ignores_stream_true_is_refused_naming_the_key_to_write() {
        let server = MockServer::start(vec![MockResponse::json(
            json!({"choices": [{"message": {"role": "assistant", "content": "hello"}}]}),
        )]);
        let model = OpenAiClient::new(
            server.base_url(),
            "gpt-test",
            None,
            Duration::from_secs(2),
            &[],
        )
        .expect("model client");
        assert!(
            model.stream,
            "streaming is the default for a compatible endpoint"
        );

        let error = generate(
            &model,
            &[ModelMessage::user("hello")],
            &[],
            &CompletionOptions::default(),
            &mut ignored,
        )
        .await
        .expect_err("a JSON answer to a streamed request fails the turn");

        assert!(matches!(error,
            InferenceError::Protocol(crate::error::ProtocolFailure::UnexpectedContentType(content_type))
                if content_type == "`application/json`"
        ));
    }

    #[tokio::test]
    async fn appends_chat_completions_to_api_bases() {
        assert_eq!(
            completion_url("http://localhost:11434/v1/"),
            "http://localhost:11434/v1/chat/completions"
        );
        assert_eq!(
            completion_url("https://example.test/chat/completions"),
            "https://example.test/chat/completions"
        );
    }

    #[tokio::test]
    async fn compatible_refusals_never_retain_the_requests_bearer_credential() {
        let token = "synthetic-compatible-secret";
        for response in [
            MockResponse::failure(401, json!({"error":{"message":token}})),
            MockResponse::failure(403, json!({"error":{"message":token}})),
            MockResponse::sse(&format!("data: {}\n\n", json!({"error":{"message":token}}))),
        ] {
            let server = MockServer::start(vec![response]);
            let model = OpenAiClient::new(
                server.base_url(),
                "fixture",
                Some(token.to_owned()),
                Duration::from_secs(2),
                &[],
            )
            .unwrap();
            let trace = crate::trace_capture::TraceCapture::default();
            let error = generate(
                &model,
                &[ModelMessage::user("test")],
                &[],
                &CompletionOptions::default(),
                &mut ignored,
            )
            .with_subscriber(trace.subscriber())
            .await
            .unwrap_err();
            assert!(
                matches!(&error, InferenceError::Authentication(AuthError::Provider(context)) if matches!(context.status, Some(401 | 403)))
                    || matches!(&error, InferenceError::Provider(context) if context.status == Some(200))
            );
            let shown = format!("{error}\n{error:?}\n{}", trace.text());
            assert!(shown.contains("[REDACTED]"));
            assert!(!shown.contains(token));
            assert!(trace.text().contains("model.complete"));
            assert_eq!(server.requests.lock().len(), 1);
        }
    }

    #[tokio::test]
    async fn refuses_bearer_tokens_over_remote_plaintext_http() {
        let error = OpenAiClient::new(
            "http://models.example.test/v1",
            "test-model",
            Some("secret".to_owned()),
            Duration::from_secs(1),
            &[],
        )
        .err()
        .expect("remote bearer tokens require TLS");

        assert!(matches!(error, InferenceError::InvalidRequest(_)));

        for disguised in [
            "http://127.0.0.1:80@models.example.test/v1",
            "http://localhost@models.example.test/v1",
            "http://[::1]@models.example.test/v1",
        ] {
            let error = OpenAiClient::new(
                disguised,
                "test-model",
                Some("secret".to_owned()),
                Duration::from_secs(1),
                &[],
            )
            .err()
            .unwrap_or_else(|| panic!("{disguised} connects to a remote host in plaintext"));
            assert!(matches!(error, InferenceError::InvalidRequest(_)));
        }

        for loopback in [
            "http://127.0.0.1:11434/v1",
            "http://localhost:11434/v1",
            "http://[::1]:11434/v1",
        ] {
            assert!(
                OpenAiClient::new(
                    loopback,
                    "test-model",
                    Some("local-secret".to_owned()),
                    Duration::from_secs(1),
                    &[]
                )
                .is_ok(),
                "{loopback} is a loopback endpoint"
            );
        }
        assert!(
            OpenAiClient::new(
                "https://models.example.test/v1",
                "test-model",
                Some("secret".to_owned()),
                Duration::from_secs(1),
                &[]
            )
            .is_ok()
        );
    }

    #[tokio::test]
    async fn accepts_object_arguments_from_compatible_endpoints() {
        let call = WireToolCall {
            id: "call-1".to_owned(),
            kind: "function".to_owned(),
            function: Some(json!({"name": "echo_echo", "arguments": {"message": "hi"}})),
        }
        .into_model(crate::diagnostic::DiagnosticSecrets::default())
        .expect("object arguments normalize")
        .expect("function tool call is kept");

        assert_eq!(call.function.arguments, r#"{"message":"hi"}"#);
    }

    #[tokio::test]
    async fn a_blank_cache_key_is_dropped_rather_than_routed() {
        assert_eq!(CompletionOptions::default().prompt_cache_key(), None);
        assert_eq!(
            CompletionOptions::default()
                .with_prompt_cache_key(" \t\n")
                .prompt_cache_key(),
            None,
            "a caller that computed an empty identifier must send no key at all"
        );
        assert_eq!(
            CompletionOptions::default()
                .with_prompt_cache_key("session-7")
                .prompt_cache_key(),
            Some("session-7")
        );
    }

    #[test]
    fn unknown_tool_functions_are_skipped_before_decoding_in_buffered_and_streamed_turns() {
        let calls = json!([
            {"index":0,"id":"search","type":"web_search","function":17},
            {"index":1,"id":"call","type":"function","function":{"name":"bash","arguments":"{}"}},
            {"index":2,"id":"click","type":"computer","action":{"type":"click"}}
        ]);
        let response: ChatResponse =
            serde_json::from_value(json!({"choices":[{"finish_reason":"tool_calls",
            "message":{"content":"answer","tool_calls":calls}}]}))
            .unwrap();
        let buffered =
            turn_from_response(DiagnosticSecrets::default(), response, &mut Progress::new())
                .unwrap();
        let chunk = json!({"choices":[{"delta":{"content":"answer","tool_calls":calls},"finish_reason":"tool_calls"}]});
        let streamed = replay_transcript(
            DiagnosticSecrets::default(),
            &format!("data: {chunk}\n\ndata: [DONE]\n\n"),
            &mut |_| ControlFlow::Continue(()),
        )
        .unwrap();
        for turn in [buffered, streamed] {
            assert_eq!(turn.content.as_deref(), Some("answer"));
            assert_eq!(turn.tool_calls.len(), 1);
            assert_eq!(turn.tool_calls[0].id.as_str(), "call");
        }
    }

    #[test]
    fn an_empty_tool_call_arguments_string_is_an_empty_object() {
        let calls = json!([{"index":0,"id":"call","type":"function",
            "function":{"name":"inspect_agent_config","arguments":""}}]);
        let response: ChatResponse = serde_json::from_value(json!({"choices":[{
            "finish_reason":"tool_calls","message":{"tool_calls":calls}}]}))
        .unwrap();
        let buffered =
            turn_from_response(DiagnosticSecrets::default(), response, &mut Progress::new())
                .unwrap();
        let chunk =
            json!({"choices":[{"delta":{"tool_calls":calls},"finish_reason":"tool_calls"}]});
        let streamed = replay_transcript(
            DiagnosticSecrets::default(),
            &format!("data: {chunk}\n\ndata: [DONE]\n\n"),
            &mut |_| ControlFlow::Continue(()),
        )
        .unwrap();
        for turn in [buffered, streamed] {
            assert_eq!(turn.tool_calls.len(), 1);
            assert_eq!(turn.tool_calls[0].function.arguments, "{}");
        }
    }

    #[test]
    fn streamed_tool_calls_require_a_function_object_with_an_arguments_string() {
        for function in [
            json!(17),
            json!({"name":"inspect_agent_config"}),
            json!({"name":"inspect_agent_config","arguments":null}),
        ] {
            let chunk = json!({"choices":[{"delta":{"tool_calls":[{
                "index":0,"id":"call","type":"function","function":function
            }]},"finish_reason":"tool_calls"}]});
            assert!(matches!(
                replay_transcript(
                    DiagnosticSecrets::default(),
                    &format!("data: {chunk}\n\ndata: [DONE]\n\n"),
                    &mut |_| ControlFlow::Continue(())
                ),
                Err(InferenceError::Protocol(_))
            ));
        }
    }

    #[test]
    fn nonempty_malformed_tool_call_arguments_remain_protocol_failures() {
        for arguments in [" ", "{", "not json", "[]", "null"] {
            let call: WireToolCall = serde_json::from_value(json!({
                "id":"call","type":"function",
                "function":{"name":"inspect_agent_config","arguments":arguments}
            }))
            .unwrap();
            assert!(matches!(
                call.into_model(DiagnosticSecrets::default()),
                Err(InferenceError::Protocol(_))
            ));
        }
    }

    async fn wire(message: &ModelMessage) -> Value {
        serde_json::to_value(WireMessage::prepare(message).await.expect("wire"))
            .expect("serialize wire message")
    }

    #[tokio::test]
    async fn every_message_role_keeps_its_exact_audit_json() {
        let call = ModelToolCall {
            id: "call-1".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: "bash".to_owned(),
                arguments: "{}".to_owned(),
            },
        };
        let native = AssistantTurn::new(
            Some("answer".to_owned()),
            vec![call],
            Some(ModelUsage {
                input_tokens: Some(7),
                ..ModelUsage::default()
            }),
        )
        .with_codex_continuation(
            vec![json!({"type":"reasoning","encrypted_content":"native-sentinel"})],
            ModelKey::fixture(),
            None,
        );
        let cases = [
            (
                ModelMessage::system("instructions"),
                r#"{"role":"system","content":"instructions"}"#,
            ),
            (
                ModelMessage::user("hello"),
                r#"{"role":"user","content":"hello"}"#,
            ),
            (
                ModelMessage::user_with_parts(vec![
                    ContentPart::Text("look".to_owned()),
                    ContentPart::Image {
                        mime: "image/png".to_owned(),
                        data: crate::asset::DiskBlob::from_bytes(b"PNG")
                            .expect("spool")
                            .into(),
                    },
                    ContentPart::File {
                        name: "a.pdf".to_owned(),
                        mime: "application/pdf".to_owned(),
                        data: crate::asset::DiskBlob::from_bytes(b"PDF")
                            .expect("spool")
                            .into(),
                    },
                ]),
                r#"{"role":"user","content":["look","[image/png, 3 bytes]","[a.pdf (application/pdf), 3 bytes]"]}"#,
            ),
            (
                assistant_message(&native),
                r#"{"role":"assistant","content":"answer","tool_calls":[{"id":"call-1","type":"function","function":{"name":"bash","arguments":"{}"}}]}"#,
            ),
            (
                assistant_message(&AssistantTurn::new(None, Vec::new(), None)),
                r#"{"role":"assistant"}"#,
            ),
            (
                assistant_message(&AssistantTurn::new(Some(String::new()), Vec::new(), None)),
                r#"{"role":"assistant","content":""}"#,
            ),
            (
                ModelMessage::tool("call-1", "result"),
                r#"{"role":"tool","content":"result","tool_call_id":"call-1"}"#,
            ),
        ];
        let attached = format!("{:?}", cases[2].0);
        assert!(attached.contains("bytes: 3"), "{attached}");
        for leaked in ["UE5H", "80, 78, 71"] {
            assert!(!attached.contains(leaked), "{attached}");
        }
        for (message, expected) in cases {
            assert_eq!(
                serde_json::to_string(&message).expect("audit JSON"),
                expected
            );
        }
        assert!(!format!("{native:?}").contains("native-sentinel"));
        assert!(
            matches!(assistant_message(&native), ModelMessage::Assistant { turn } if turn.codex_items() == native.codex_items())
        );
    }

    #[tokio::test]
    async fn malformed_responses_and_missing_choices_have_typed_protocol_causes() {
        use crate::error::ProtocolFailure;
        assert!(matches!(
            turn_from_response(
                crate::diagnostic::DiagnosticSecrets::default(),
                ChatResponse {
                    id: None,
                    model: None,
                    error: None,
                    choices: Vec::new(),
                    usage: None
                },
                &mut Progress::new(),
            ),
            Err(InferenceError::Protocol(ProtocolFailure::NoChoices))
        ));
        assert!(matches!(
            replay_transcript(
                crate::diagnostic::DiagnosticSecrets::default(),
                "data: [DONE]\n\n",
                &mut ignored
            ),
            Err(InferenceError::Protocol(ProtocolFailure::NoChoices))
        ));
        assert!(matches!(
            replay_transcript(
                crate::diagnostic::DiagnosticSecrets::default(),
                "data: invalid\n\n",
                &mut ignored
            ),
            Err(InferenceError::Protocol(ProtocolFailure::Decode(_)))
        ));
        assert!(matches!(
            replay_transcript(
                crate::diagnostic::DiagnosticSecrets::default(),
                "",
                &mut ignored
            ),
            Err(InferenceError::Protocol(ProtocolFailure::MissingTerminal))
        ));
        assert!(
            matches!(replay_transcript(crate::diagnostic::DiagnosticSecrets::default(), "data: {\"error\":{\"message\":\"refused\"}}\n\n", &mut ignored), Err(InferenceError::Provider(failure)) if failure.status == Some(200) && failure.diagnostic == "refused")
        );
    }

    #[tokio::test]
    async fn attachments_become_chat_completions_content_parts() {
        let message = ModelMessage::user_with_parts(vec![
            ContentPart::Text("what does this say?".to_owned()),
            ContentPart::Image {
                mime: "image/png".to_owned(),
                data: crate::asset::DiskBlob::from_bytes(b"PNG")
                    .expect("spool")
                    .into(),
            },
            ContentPart::File {
                name: "spec.pdf".to_owned(),
                mime: "application/pdf".to_owned(),
                data: crate::asset::DiskBlob::from_bytes(b"PDF")
                    .expect("spool")
                    .into(),
            },
            ContentPart::Audio {
                format: crate::model::AudioFormat::Ogg,
                data: crate::asset::DiskBlob::from_bytes(b"OGG")
                    .expect("spool")
                    .into(),
            },
        ]);

        let debugged = format!("{:?}", WireMessage::prepare(&message).await.expect("wire"));
        for leaked in ["PNG", "UE5H", "80, 78, 71"] {
            assert!(!debugged.contains(leaked), "{debugged}");
        }
        let clone = message.clone();
        for _ in 0..3 {
            assert_eq!(wire(&clone).await, wire(&message).await);
            assert_eq!(
                wire(&message).await,
                json!({
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "what does this say?"},
                        {"type": "image_url", "image_url": {"url": format!("data:{};base64,UE5H", "image/png")}},
                        {"type": "file", "file": {
                            "filename": "spec.pdf",
                            "file_data": "data:application/pdf;base64,UERG"
                        }},
                        {"type": "input_audio", "input_audio": {"data": "T0dH", "format": "ogg"}},
                    ],
                })
            );
        }
    }

    #[tokio::test]
    async fn a_request_body_buffer_is_exactly_the_bytes_it_carries() {
        let body = json!({"data": "x".repeat(1_000_000)});

        let mut encoder = crate::body::JsonBody::default();
        encoder.value(&body).expect("the request body serializes");
        let chunks = encoder.finish();
        let [crate::body::Chunk::Literal(bytes)] = chunks.as_slice() else {
            panic!("one literal");
        };
        let encoded = bytes.clone().to_vec();
        let capacity = match chunks.into_iter().next().unwrap() {
            crate::body::Chunk::Literal(bytes) => bytes.try_into_mut().unwrap().capacity(),
            crate::body::Chunk::File { .. } | crate::body::Chunk::Opaque(_) => panic!("literal"),
        };
        assert_eq!(
            capacity,
            encoded.len(),
            "the buffer grew past the body it holds"
        );
        assert_eq!(
            encoded,
            serde_json::to_vec(&body).expect("the same document, compact")
        );
    }

    fn frames(chunks: &[&str]) -> String {
        chunks
            .iter()
            .map(|chunk| format!("data: {chunk}\n\n"))
            .collect()
    }

    struct Recorded {
        name: &'static str,
        stream: String,
        expected: Expected,
    }

    enum Expected {
        Completion(&'static str),
        MissingTerminal,
        ProviderFailure,
    }

    fn recorded_turns() -> Vec<Recorded> {
        vec![
            Recorded {
                name: "a plain text answer",
                stream: frames(&[
                    r#"{"choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}"#,
                    r#"{"choices":[{"index":0,"delta":{"content":"PR #7 "},"finish_reason":null}]}"#,
                    r#"{"choices":[{"index":0,"delta":{"content":"is merged."},"finish_reason":null}]}"#,
                    r#"{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}"#,
                    r#"{"choices":[],"usage":{"prompt_tokens":120,"completion_tokens":30,"total_tokens":150,"prompt_tokens_details":{"cached_tokens":100},"completion_tokens_details":{"reasoning_tokens":7}}}"#,
                    "[DONE]",
                ]),
                expected: Expected::Completion(
                    r#"{"choices":[{"index":0,"message":{"role":"assistant","content":"PR #7 is merged."},"finish_reason":"stop"}],"usage":{"prompt_tokens":120,"completion_tokens":30,"total_tokens":150,"prompt_tokens_details":{"cached_tokens":100},"completion_tokens_details":{"reasoning_tokens":7}}}"#,
                ),
            },
            Recorded {
                name: "one tool call, arguments in fragments, content null throughout",
                stream: frames(&[
                    r#"{"choices":[{"index":0,"delta":{"role":"assistant","content":null,"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"bash","arguments":""}}]},"finish_reason":null}]}"#,
                    r#"{"choices":[{"index":0,"delta":{"content":null,"tool_calls":[{"index":0,"function":{"arguments":"{\"command\":"}}]},"finish_reason":null}]}"#,
                    r#"{"choices":[{"index":0,"delta":{"content":null,"tool_calls":[{"index":0,"function":{"arguments":"\"ls | wc -l\"}"}}]},"finish_reason":null}]}"#,
                    r#"{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}"#,
                    r#"{"choices":[],"usage":{"prompt_tokens":80,"completion_tokens":12,"total_tokens":92}}"#,
                    "[DONE]",
                ]),
                expected: Expected::Completion(
                    r#"{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"bash","arguments":"{\"command\":\"ls | wc -l\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":80,"completion_tokens":12,"total_tokens":92}}"#,
                ),
            },
            Recorded {
                name: "two parallel tool calls interleaved by index",
                stream: frames(&[
                    r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"bash","arguments":""}}]}}]}"#,
                    r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call_2","type":"function","function":{"name":"inspect_agent_config","arguments":""}}]}}]}"#,
                    r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"command\":\"date\"}"}}]}}]}"#,
                    r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"{}"}}]}}]}"#,
                    r#"{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}"#,
                    "[DONE]",
                ]),
                expected: Expected::Completion(
                    r#"{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"bash","arguments":"{\"command\":\"date\"}"}},{"id":"call_2","type":"function","function":{"name":"inspect_agent_config","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#,
                ),
            },
            Recorded {
                name: "llama.cpp: a whole tool call in one fragment, and no [DONE]",
                stream: frames(&[
                    r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_9","type":"function","function":{"name":"bash","arguments":"{\"command\":\"uname -a\"}"}}]},"finish_reason":null}]}"#,
                    r#"{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}"#,
                ]),
                expected: Expected::Completion(
                    r#"{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_9","type":"function","function":{"name":"bash","arguments":"{\"command\":\"uname -a\"}"}}]},"finish_reason":"tool_calls"}]}"#,
                ),
            },
            Recorded {
                name: "Ollama: every call of a batch reported at index 0",
                stream: frames(&[
                    r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"bash","arguments":"{\"command\":\"date\"}"}}]}}]}"#,
                    r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_b","type":"function","function":{"name":"inspect_agent_config","arguments":"{}"}}]}}]}"#,
                    r#"{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}"#,
                    "[DONE]",
                ]),
                expected: Expected::Completion(
                    r#"{"choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_a","type":"function","function":{"name":"bash","arguments":"{\"command\":\"date\"}"}},{"id":"call_b","type":"function","function":{"name":"inspect_agent_config","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}"#,
                ),
            },
            Recorded {
                name: "one chunk split across two data lines, usage null until the last",
                stream: format!(
                    "data: {}\ndata: {}\n\n{}",
                    r#"{"choices":[{"index":0,"delta":{"content":"one"}}],"#,
                    r#""usage":null}"#,
                    frames(&[
                        r#"{"choices":[{"index":0,"delta":{"content":" two"},"finish_reason":"stop"}],"usage":null}"#,
                        r#"{"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":2,"total_tokens":10}}"#,
                        "[DONE]",
                    ]),
                ),
                expected: Expected::Completion(
                    r#"{"choices":[{"index":0,"message":{"role":"assistant","content":"one two"},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":2,"total_tokens":10}}"#,
                ),
            },
            Recorded {
                name: "a stream the endpoint cut off mid-answer",
                stream: frames(&[
                    r#"{"choices":[{"index":0,"delta":{"content":"PR #7 "}}]}"#,
                    r#"{"choices":[{"index":0,"delta":{"content":"is"}}]}"#,
                ]),
                expected: Expected::MissingTerminal,
            },
            Recorded {
                name: "a failure reported as an event after the 200",
                stream: frames(&[
                    r#"{"choices":[{"index":0,"delta":{"content":"PR #7 "}}]}"#,
                    r#"{"error":{"message":"context length exceeded","type":"invalid_request_error"}}"#,
                ]),
                expected: Expected::ProviderFailure,
            },
        ]
    }

    #[tokio::test]
    async fn a_streamed_turn_equals_the_non_streaming_parse_of_the_same_completion() {
        for case in recorded_turns() {
            match case.expected {
                Expected::Completion(completion) => {
                    let streamed = replay_transcript(
                        crate::diagnostic::DiagnosticSecrets::default(),
                        &case.stream,
                        &mut ignored,
                    )
                    .unwrap_or_else(|error| panic!("{}: {error}", case.name));
                    let response = serde_json::from_str::<ChatResponse>(completion)
                        .unwrap_or_else(|error| panic!("{}: {error}", case.name));
                    let parsed = turn_from_response(
                        crate::diagnostic::DiagnosticSecrets::default(),
                        response,
                        &mut Progress::new(),
                    )
                    .unwrap_or_else(|error| panic!("{}: {error}", case.name));

                    assert_eq!(streamed, parsed, "{}", case.name);
                }
                Expected::MissingTerminal => {
                    assert!(matches!(
                        replay_transcript(
                            crate::diagnostic::DiagnosticSecrets::default(),
                            &case.stream,
                            &mut ignored
                        ),
                        Err(InferenceError::Protocol(
                            crate::error::ProtocolFailure::MissingTerminal
                        ))
                    ));
                }
                Expected::ProviderFailure => {
                    assert!(
                        matches!(replay_transcript(crate::diagnostic::DiagnosticSecrets::default(), &case.stream, &mut ignored),
                        Err(InferenceError::Provider(failure)) if failure.status == Some(200)
                            && failure.diagnostic == "context length exceeded")
                    );
                }
            }
        }
    }

    #[test]
    fn a_different_tool_kind_at_a_reused_index_preserves_the_function_call() {
        let stream = frames(&[
            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"bash","arguments":"{}"}}]}}]}"#,
            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"search","type":"web_search","function":17}]}}]}"#,
            r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"#,
            "[DONE]",
        ]);
        let turn = replay_transcript(DiagnosticSecrets::default(), &stream, &mut ignored)
            .expect("a streamed turn");

        assert_eq!(turn.tool_calls.len(), 1);
        assert_eq!(turn.tool_calls[0].id.as_str(), "call_1");
        assert_eq!(turn.tool_calls[0].kind, "function");
        assert_eq!(turn.tool_calls[0].function.name, "bash");
        assert_eq!(turn.tool_calls[0].function.arguments, "{}");
    }

    #[test]
    fn an_empty_tool_kind_continues_the_held_unknown_call() {
        let stream = frames(&[
            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"search","type":"web_search"}]}}]}"#,
            r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"type":"","function":{"arguments":"{}"}}]}}]}"#,
            r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"#,
            "[DONE]",
        ]);
        let turn = replay_transcript(DiagnosticSecrets::default(), &stream, &mut ignored)
            .expect("an unknown tool continuation is skipped");

        assert!(turn.tool_calls.is_empty());
    }

    #[test]
    fn interleaved_fragments_of_many_calls_merge_by_index() {
        let calls = 500;
        let fragment = |index: usize, arguments: &str| {
            json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":index,"function":{"arguments":arguments}}]}}]}).to_string()
        };
        let mut chunks: Vec<String> = (0..calls)
            .map(|index| json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":index,"id":format!("call_{index}"),"type":"function","function":{"name":"bash","arguments":"{\"n\":\""}}]}}]}).to_string())
            .collect();
        for _ in 0..20 {
            chunks.extend((0..calls).map(|index| fragment(index, "x")));
        }
        chunks.extend((0..calls).map(|index| fragment(index, "\"}")));
        chunks.push(
            json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}).to_string(),
        );
        chunks.push("[DONE]".to_owned());
        let chunks: Vec<&str> = chunks.iter().map(String::as_str).collect();

        let turn = replay_transcript(
            crate::diagnostic::DiagnosticSecrets::default(),
            &frames(&chunks),
            &mut ignored,
        )
        .expect("a streamed turn");

        assert_eq!(turn.tool_calls.len(), calls);
        for call in &turn.tool_calls {
            assert_eq!(
                call.function.arguments,
                format!("{{\"n\":\"{}\"}}", "x".repeat(20))
            );
        }
    }

    fn request_body(request: &str) -> Value {
        let (_, body) = request
            .split_once("\r\n\r\n")
            .expect("a recorded request with a body");
        serde_json::from_str(body).expect("a JSON request body")
    }

    #[tokio::test]
    async fn a_streaming_request_asks_for_usage_and_reads_the_answer_as_an_event_stream() {
        let server = MockServer::start(vec![MockResponse::sse(&frames(&[
            r#"{"choices":[{"index":0,"delta":{"role":"assistant","content":"Merged"}}]}"#,
            r#"{"choices":[{"index":0,"delta":{"content":" already."},"finish_reason":"stop"}]}"#,
            r#"{"choices":[],"usage":{"prompt_tokens":8,"completion_tokens":2,"total_tokens":10}}"#,
            "[DONE]",
        ]))]);
        let model = OpenAiClient::new(
            server.base_url(),
            "gpt-test",
            None,
            Duration::from_secs(2),
            &[],
        )
        .expect("model client");
        let mut events = Vec::new();
        let mut sink = |event: TurnEvent| -> ControlFlow<()> {
            events.push(event);
            ControlFlow::Continue(())
        };

        let turn = generate(
            &model,
            &[ModelMessage::user("is it merged?")],
            &[],
            &CompletionOptions::default(),
            &mut sink,
        )
        .await
        .expect("a streamed turn");

        assert_eq!(turn.content.as_deref(), Some("Merged already."));
        assert_eq!(
            turn.usage.and_then(|usage| usage.total_tokens),
            Some(10),
            "without stream_options.include_usage a streamed call reports no cost at all"
        );
        assert_eq!(recorded(&events), vec!["text:Merged", "text: already."]);
        let requests = server.requests();
        let request = &requests[0];
        let body = request_body(request);
        assert_eq!(body["stream"], json!(true), "{request}");
        assert_eq!(
            body["stream_options"],
            json!({"include_usage": true}),
            "{request}"
        );
        assert!(request.contains("accept: text/event-stream"), "{request}");
    }

    #[tokio::test]
    async fn an_endpoint_with_streaming_off_gets_the_request_it_received_before_streaming_existed()
    {
        let server = MockServer::start(vec![MockResponse::json(json!({
            "choices": [{"message": {"content": "Merged already."}}],
            "usage": {"prompt_tokens": 8, "completion_tokens": 2, "total_tokens": 10}
        }))]);
        let model = OpenAiClient::new(
            server.base_url(),
            "gpt-test",
            None,
            Duration::from_secs(2),
            &[],
        )
        .expect("model client")
        .with_streaming(false);
        let mut events = Vec::new();
        let mut sink = |event: TurnEvent| -> ControlFlow<()> {
            events.push(event);
            ControlFlow::Continue(())
        };

        let turn = generate(
            &model,
            &[ModelMessage::user("is it merged?")],
            &[],
            &CompletionOptions::default(),
            &mut sink,
        )
        .await
        .expect("a whole turn");

        assert_eq!(turn.content.as_deref(), Some("Merged already."));
        assert!(
            recorded(&events).is_empty(),
            "an endpoint that is not streaming must report no events at all"
        );
        let requests = server.requests();
        let request = &requests[0];
        assert!(
            !request.contains(r#""stream""#),
            "a non-streaming request must not carry the field at all: {request}"
        );
        assert!(!request.contains("stream_options"), "{request}");
        assert!(request.contains("accept: application/json"), "{request}");
    }

    #[tokio::test]
    async fn a_multimodal_message_reports_parts_rather_than_partial_text() {
        let message = ModelMessage::user_with_parts(vec![ContentPart::Text("look".to_owned())]);
        assert_eq!(message.content(), None);
        assert_eq!(message.parts().map(<[_]>::len), Some(1));

        let text = ModelMessage::user("look");
        assert_eq!(text.content(), Some("look"));
        assert_eq!(text.parts(), None);
    }
    #[tokio::test]
    async fn chat_completions_released_history_is_explicit_but_io_failure_is_not_hidden() {
        struct Missing(crate::asset::BlobError);
        impl crate::asset::BlobSource for Missing {
            fn pin(&self) -> Result<crate::asset::DiskBlob, crate::asset::BlobError> {
                Err(self.0)
            }
        }
        let message_for = |error| {
            ModelMessage::user_with_parts(vec![ContentPart::Image {
                mime: "image/png".into(),
                data: crate::asset::BlobReference::new(std::sync::Arc::new(Missing(error)), 12, 7),
            }])
        };
        let message = message_for(crate::asset::BlobError::Reclaimed);
        let wire = serde_json::to_value(WireMessage::prepare(&message).await.unwrap())
            .unwrap()
            .to_string();
        assert!(
            wire.contains("gateway: chat-asset:7 was released"),
            "{wire}"
        );
        assert!(!wire.contains("image_url"));
        let message = message_for(crate::asset::BlobError::LengthChanged);
        assert!(WireMessage::prepare(&message).await.is_err());
    }
}
