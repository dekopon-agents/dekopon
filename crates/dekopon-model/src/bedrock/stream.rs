use std::ops::ControlFlow;

use aws_smithy_eventstream::frame::{DecodedFrame, MessageFrameDecoder};
use aws_smithy_types::event_stream::Message;
use bytes::BytesMut;
use serde::Deserialize;

use crate::{
    control::TurnControl,
    diagnostic::DiagnosticSecrets,
    error::{BedrockFailure, InferenceError, ProtocolFailure, ProviderFailure, RateLimitError},
    http::{InferenceResponse, Progress},
    inference::{ReplayStream, StreamEvent},
    model::{AssistantTurn, ModelFunctionCall, ModelToolCall},
    sse::MAX_STREAM_BYTES,
    stream::{ModelText, TurnEvent},
    wire::MessagesUsage,
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Start {
    content_block_index: u32,
    start: StartKind,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartKind {
    tool_use: Option<ToolUse>,
}

#[derive(Deserialize)]
struct ToolUse {
    #[serde(rename = "toolUseId")]
    id: String,
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Delta {
    content_block_index: u32,
    delta: Change,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Change {
    text: Option<String>,
    tool_use: Option<ToolInput>,
    reasoning_content: Option<Reasoning>,
}

#[derive(Deserialize)]
struct Reasoning {
    #[serde(default)]
    text: String,
}

#[derive(Deserialize)]
struct ToolInput {
    input: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BlockStop {
    content_block_index: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Stop {
    stop_reason: String,
}

#[derive(Deserialize)]
struct Metadata {
    usage: Usage,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Usage {
    input_tokens: u64,
    output_tokens: u64,
    cache_read_input_tokens: Option<u64>,
    cache_write_input_tokens: Option<u64>,
    #[serde(rename = "totalTokens")]
    _total_tokens: Option<u64>,
}

#[derive(Default)]
struct Answer {
    text: String,
    calls: Vec<ModelToolCall>,
    pending: Option<(u32, ModelToolCall)>,
    stop: Option<Stop>,
}

fn header<'a>(message: &'a Message, name: &str) -> Result<&'a str, ProtocolFailure> {
    let header = message
        .headers()
        .iter()
        .find(|h| h.name().as_str() == name)
        .ok_or(ProtocolFailure::Bedrock(BedrockFailure::MissingHeader))?;
    header
        .value()
        .as_string()
        .map(|s| s.as_str())
        .map_err(|_wrong_type| ProtocolFailure::Bedrock(BedrockFailure::HeaderType))
}

fn decode<T: serde::de::DeserializeOwned>(
    message: &Message,
    secrets: DiagnosticSecrets<'_>,
) -> Result<T, ProtocolFailure> {
    serde_json::from_slice(message.payload())
        .map_err(|error| crate::diagnostic::decode_failure(secrets, error))
}

impl Answer {
    fn event(
        &mut self,
        message: &Message,
        progress: &mut Progress,
        secrets: DiagnosticSecrets<'_>,
    ) -> Result<StreamEvent, InferenceError> {
        let kind = match header(message, ":message-type")? {
            "event" => header(message, ":event-type")?,
            ty @ ("exception" | "error") => {
                let code = header(
                    message,
                    if ty == "exception" {
                        ":exception-type"
                    } else {
                        ":error-code"
                    },
                )?;
                let status = match code {
                    "throttlingException" => 429,
                    "internalServerException"
                    | "serviceUnavailableException"
                    | "modelStreamErrorException" => 503,
                    _ => 400,
                };
                let mut failure = ProviderFailure::new(status, &secrets.sanitize(code));
                failure.code = Some(failure.diagnostic.to_string());
                return Err(if status == 429 {
                    RateLimitError(failure).into()
                } else {
                    failure.into()
                });
            }
            _ => return Err(ProtocolFailure::Bedrock(BedrockFailure::MessageType).into()),
        };
        if self.stop.is_some()
            && matches!(
                kind,
                "messageStart"
                    | "contentBlockStart"
                    | "contentBlockDelta"
                    | "contentBlockStop"
                    | "messageStop"
            )
        {
            return Err(ProtocolFailure::Bedrock(BedrockFailure::AfterStop).into());
        }
        match kind {
            "messageStart" => {
                #[derive(Deserialize)]
                struct StartMessage {
                    role: String,
                }
                if decode::<StartMessage>(message, secrets)?.role != "assistant" {
                    return Err(ProtocolFailure::Bedrock(BedrockFailure::Role).into());
                }
            }
            "contentBlockStart" => {
                let start: Start = decode(message, secrets)?;
                match start.start.tool_use {
                    Some(ToolUse { id, name }) => {
                        if self.pending.is_some() || id.is_empty() || name.is_empty() {
                            return Err(ProtocolFailure::IncompleteToolCall.into());
                        }
                        self.pending = Some((
                            start.content_block_index,
                            ModelToolCall {
                                id: id.into(),
                                kind: "function".into(),
                                function: ModelFunctionCall {
                                    name,
                                    arguments: String::new(),
                                },
                            },
                        ));
                        return Ok(StreamEvent::NonText);
                    }
                    None => {
                        tracing::trace!(name: "unknown.bedrock.block.start", "unknown.bedrock.block.start")
                    }
                }
            }
            "contentBlockDelta" => {
                let delta: Delta = decode(message, secrets)?;
                match (delta.delta.text, delta.delta.tool_use) {
                    (Some(text), None) if text.is_empty() => return Ok(StreamEvent::Framing),
                    (Some(text), None) => {
                        self.text.push_str(&text);
                        return Ok(StreamEvent::Text(ModelText::from_model(text)));
                    }
                    (None, Some(ToolInput { input })) => {
                        let (_, call) = self
                            .pending
                            .as_mut()
                            .filter(|(index, _)| *index == delta.content_block_index)
                            .ok_or(ProtocolFailure::IncompleteToolCall)?;
                        call.function.arguments.push_str(&input);
                        return Ok(StreamEvent::non_text(!input.is_empty()));
                    }
                    (Some(_), Some(_)) => {
                        return Err(ProtocolFailure::Bedrock(BedrockFailure::AmbiguousDelta).into());
                    }
                    (None, None) => match delta.delta.reasoning_content {
                        Some(reasoning) => {
                            return Ok(StreamEvent::non_text(!reasoning.text.is_empty()));
                        }
                        None => {
                            tracing::trace!(name: "unknown.bedrock.delta", "unknown.bedrock.delta")
                        }
                    },
                }
            }
            "contentBlockStop" => {
                let stop: BlockStop = decode(message, secrets)?;
                if let Some((index, mut call)) = self.pending.take() {
                    if index != stop.content_block_index {
                        return Err(ProtocolFailure::IncompleteToolCall.into());
                    }
                    if call.function.arguments.is_empty() {
                        call.function.arguments.push_str("{}");
                    }
                    let input: &serde_json::value::RawValue =
                        serde_json::from_str(&call.function.arguments)
                            .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?;
                    if !input.get().starts_with('{') {
                        return Err(ProtocolFailure::InvalidToolArguments {
                            name: secrets.sanitize(&call.function.name),
                        }
                        .into());
                    }
                    self.calls.push(call);
                }
            }
            "messageStop" => self.stop = Some(decode(message, secrets)?),
            "metadata" => {
                let Metadata { usage } = decode(message, secrets)?;
                progress.usage = Some(
                    MessagesUsage {
                        input_tokens: Some(usage.input_tokens),
                        output_tokens: Some(usage.output_tokens),
                        cache_read_input_tokens: usage.cache_read_input_tokens,
                        cache_creation_input_tokens: usage.cache_write_input_tokens,
                    }
                    .into(),
                );
            }
            _ => tracing::trace!(name: "unknown.bedrock.event", "unknown.bedrock.event"),
        }
        Ok(StreamEvent::Framing)
    }

    fn finish(
        self,
        progress: &Progress,
        secrets: DiagnosticSecrets<'_>,
    ) -> Result<AssistantTurn, InferenceError> {
        let stop = self.stop.ok_or(ProtocolFailure::MissingTerminal)?;
        let reason = stop.stop_reason.as_str();
        tracing::Span::current().record("finish.reason", secrets.sanitize(reason));
        tracing::Span::current().record("output.partial", reason == "max_tokens");
        let has_calls = !self.calls.is_empty();
        if self.pending.is_some() || (reason == "tool_use") != has_calls {
            return Err(ProtocolFailure::IncompleteToolCall.into());
        }
        if matches!(reason, "guardrail_intervened" | "content_filtered") {
            let mut failure = ProviderFailure::new(200, reason);
            failure.code = Some("content_filter".into());
            return Err(failure.into());
        }
        let usage = progress
            .usage
            .ok_or(ProtocolFailure::Bedrock(BedrockFailure::MissingUsage))?;
        Ok(AssistantTurn::new(
            (!self.text.is_empty()).then_some(self.text),
            self.calls,
            Some(usage),
        ))
    }
}

pub(super) async fn read(
    mut response: InferenceResponse,
    control: &TurnControl,
    progress: &mut Progress,
    secrets: DiagnosticSecrets<'_>,
    observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
) -> Result<AssistantTurn, InferenceError> {
    let mut decoder = MessageFrameDecoder::new();
    let mut buffer = BytesMut::new();
    let mut answer = Answer::default();
    let mut received = 0_u64;
    let mut incomplete = false;
    while let Some(chunk) = response.chunk(control).await? {
        received = received.saturating_add(chunk.len() as u64);
        tracing::Span::current().record("response.bytes", received);
        if received > MAX_STREAM_BYTES {
            return Err(ProtocolFailure::StreamTooLarge.into());
        }
        buffer.extend_from_slice(&chunk);
        while !buffer.is_empty() {
            control.check()?;
            let message = match decoder
                .decode_frame(&mut buffer)
                .map_err(ProtocolFailure::EventStream)?
            {
                DecodedFrame::Incomplete => {
                    incomplete = true;
                    break;
                }
                DecodedFrame::Complete(message) => message,
            };
            incomplete = false;
            progress.event();
            let event = answer.event(&message, progress, secrets)?;
            if progress
                .observe(event, &mut |event| {
                    ReplayStream::Verified.observe(event, control, observe)
                })
                .is_break()
            {
                return Err(InferenceError::Cancelled);
            }
        }
    }
    if incomplete {
        return Err(ProtocolFailure::Bedrock(BedrockFailure::TruncatedFrame).into());
    }
    answer.finish(progress, secrets)
}
