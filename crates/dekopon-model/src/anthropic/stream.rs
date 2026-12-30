use std::ops::ControlFlow;

use serde::Deserialize;

use crate::{
    control::TurnControl,
    diagnostic::DiagnosticSecrets,
    error::{AnthropicFailure, InferenceError, ProtocolFailure, ProviderFailure},
    http::{InferenceResponse, Progress},
    inference::{ReplayStream, StreamEvent},
    model::{AssistantTurn, ModelFunctionCall, ModelToolCall},
    sse::SseEvent,
    stream::{ModelText, TurnEvent},
    wire::MessagesUsage,
};

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Event {
    MessageStart {
        message: Start,
    },
    ContentBlockStart {
        index: u32,
        content_block: Block,
    },
    ContentBlockDelta {
        index: u32,
        delta: Change,
    },
    ContentBlockStop {
        index: u32,
    },
    MessageDelta {
        delta: Stop,
        usage: MessagesUsage,
    },
    MessageStop,
    Error {
        error: Detail,
    },
    Ping,
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct Start {
    usage: MessagesUsage,
}

#[derive(Deserialize)]
struct Stop {
    stop_reason: Option<String>,
}

#[derive(Deserialize)]
struct Detail {
    #[serde(rename = "type")]
    code: String,
    message: String,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Block {
    Text {
        text: String,
    },
    ToolUse {
        id: String,
        name: String,
        input: serde_json::Map<String, serde_json::Value>,
    },
    Thinking {
        #[serde(default)]
        thinking: String,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Change {
    TextDelta {
        text: String,
    },
    InputJsonDelta {
        partial_json: String,
    },
    ThinkingDelta {
        thinking: String,
    },
    #[serde(other)]
    Unknown,
}

enum Pending {
    Text,
    Tool(ModelToolCall),
    Unknown,
}

#[derive(Default)]
struct Answer {
    text: String,
    calls: Vec<ModelToolCall>,
    pending: Option<(u32, Pending)>,
    usage: Option<MessagesUsage>,
    reason: Option<String>,
}

const ORDER: ProtocolFailure = ProtocolFailure::Anthropic(AnthropicFailure::EventOrder);
const BLOCK: ProtocolFailure = ProtocolFailure::Anthropic(AnthropicFailure::BlockMismatch);

impl Answer {
    fn text(&mut self, text: String) -> StreamEvent {
        if text.is_empty() {
            return StreamEvent::Framing;
        }
        self.text.push_str(&text);
        StreamEvent::Text(ModelText::from_model(text))
    }

    fn apply(
        &mut self,
        event: Event,
        progress: &mut Progress,
        secrets: DiagnosticSecrets<'_>,
    ) -> Result<ControlFlow<AssistantTurn, StreamEvent>, InferenceError> {
        match event {
            Event::MessageStart { message } => {
                if self.usage.is_some() {
                    return Err(ORDER.into());
                }
                let usage = message.usage.initial();
                self.usage = Some(usage);
                progress.usage = Some(usage.into());
            }
            Event::ContentBlockStart {
                index,
                content_block,
            } => {
                if self.usage.is_none() || self.reason.is_some() || self.pending.is_some() {
                    return Err(ORDER.into());
                }
                let (pending, seen) = match content_block {
                    Block::Text { text } => {
                        self.pending = Some((index, Pending::Text));
                        return Ok(ControlFlow::Continue(self.text(text)));
                    }
                    Block::ToolUse { id, name, input } => {
                        if id.is_empty() || name.is_empty() {
                            return Err(ProtocolFailure::IncompleteToolCall.into());
                        }
                        let call = ModelToolCall {
                            id: id.into(),
                            kind: "function".into(),
                            function: ModelFunctionCall {
                                name,
                                arguments: if input.is_empty() {
                                    String::new()
                                } else {
                                    serde_json::Value::Object(input).to_string()
                                },
                            },
                        };
                        (Pending::Tool(call), StreamEvent::NonText)
                    }
                    Block::Thinking { thinking } => (
                        Pending::Unknown,
                        StreamEvent::non_text(!thinking.is_empty()),
                    ),
                    Block::Unknown => {
                        tracing::trace!(name: "unknown.anthropic.content.block", "unknown.anthropic.content.block");
                        (Pending::Unknown, StreamEvent::Framing)
                    }
                };
                self.pending = Some((index, pending));
                return Ok(ControlFlow::Continue(seen));
            }
            Event::ContentBlockDelta { index, delta } => {
                let (_, pending) = self
                    .pending
                    .as_mut()
                    .filter(|(i, _)| *i == index)
                    .ok_or(BLOCK)?;
                match (pending, delta) {
                    (Pending::Text, Change::TextDelta { text }) => {
                        return Ok(ControlFlow::Continue(self.text(text)));
                    }
                    (Pending::Tool(call), Change::InputJsonDelta { partial_json }) => {
                        call.function.arguments.push_str(&partial_json);
                        return Ok(ControlFlow::Continue(StreamEvent::non_text(
                            !partial_json.is_empty(),
                        )));
                    }
                    (_, Change::ThinkingDelta { thinking }) => {
                        return Ok(ControlFlow::Continue(StreamEvent::non_text(
                            !thinking.is_empty(),
                        )));
                    }
                    (Pending::Unknown, _) | (_, Change::Unknown) => {
                        tracing::trace!(name: "unknown.anthropic.delta", "unknown.anthropic.delta");
                    }
                    (Pending::Text, Change::InputJsonDelta { .. })
                    | (Pending::Tool(_), Change::TextDelta { .. }) => return Err(BLOCK.into()),
                }
            }
            Event::ContentBlockStop { index } => {
                let (_, pending) = self
                    .pending
                    .take()
                    .filter(|(i, _)| *i == index)
                    .ok_or(BLOCK)?;
                if let Pending::Tool(mut call) = pending {
                    let arguments = &mut call.function.arguments;
                    if arguments.is_empty() {
                        arguments.push_str("{}");
                    }
                    let input: &serde_json::value::RawValue = serde_json::from_str(arguments)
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
            Event::MessageDelta { delta, usage } => {
                if self.pending.is_some() {
                    return Err(BLOCK.into());
                }
                let cumulative = self.usage.as_mut().ok_or(ORDER)?;
                cumulative.update(usage);
                progress.usage = Some((*cumulative).into());
                if let Some(reason) = delta.stop_reason {
                    self.reason = Some(reason);
                }
            }
            Event::MessageStop => {
                if self.pending.is_some() {
                    return Err(ORDER.into());
                }
                return std::mem::take(self)
                    .finish(progress, secrets)
                    .map(ControlFlow::Break);
            }
            Event::Error { error } => {
                let mut failure = ProviderFailure::new(200, &secrets.sanitize(&error.message));
                failure.code = Some(secrets.sanitize(&error.code));
                return Err(failure.into());
            }
            Event::Ping => {}
            Event::Unknown => {
                tracing::trace!(name: "unknown.anthropic.event", "unknown.anthropic.event")
            }
        }
        Ok(ControlFlow::Continue(StreamEvent::Framing))
    }

    fn finish(
        self,
        progress: &Progress,
        secrets: DiagnosticSecrets<'_>,
    ) -> Result<AssistantTurn, InferenceError> {
        let reason = self.reason.ok_or(ORDER)?;
        tracing::Span::current().record("finish.reason", secrets.sanitize(&reason));
        tracing::Span::current().record("output.partial", reason == "max_tokens");
        if reason == "refusal" {
            let mut failure = ProviderFailure::new(200, &reason);
            failure.code = Some("content_filter".into());
            return Err(failure.into());
        }
        if (reason == "tool_use") == self.calls.is_empty() {
            return Err(ProtocolFailure::IncompleteToolCall.into());
        }
        let usage = progress
            .usage
            .filter(|usage| usage.total_tokens.is_some())
            .ok_or(ProtocolFailure::Anthropic(AnthropicFailure::MissingUsage))?;
        Ok(AssistantTurn::new(
            (!self.text.is_empty()).then_some(self.text),
            self.calls,
            Some(usage),
        ))
    }
}

pub(super) async fn read(
    response: InferenceResponse,
    control: &TurnControl,
    progress: &mut Progress,
    secrets: DiagnosticSecrets<'_>,
    observe: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
) -> Result<AssistantTurn, InferenceError> {
    let mut answer = Answer::default();
    let mut turn = None;
    response
        .sse(control, progress, &mut |event, progress| {
            control.check()?;
            let SseEvent::Data(data) = event else {
                return Err(ProtocolFailure::MissingTerminal.into());
            };
            let event = serde_json::from_str(data)
                .map_err(|error| crate::diagnostic::decode_failure(secrets, error))?;
            let event = match answer.apply(event, progress, secrets)? {
                ControlFlow::Break(finished) => {
                    turn = Some(finished);
                    return Ok(ControlFlow::Break(()));
                }
                ControlFlow::Continue(event) => event,
            };
            if progress
                .observe(event, &mut |event| {
                    ReplayStream::Verified.observe(event, control, observe)
                })
                .is_break()
            {
                return Err(InferenceError::Cancelled);
            }
            Ok(ControlFlow::Continue(()))
        })
        .await?;
    control.check()?;
    turn.ok_or_else(|| ProtocolFailure::MissingTerminal.into())
}
