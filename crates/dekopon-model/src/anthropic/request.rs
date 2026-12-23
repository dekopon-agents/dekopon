use serde_json::{Error, json, value::RawValue};

use crate::{
    asset::Prepared,
    body::{Chunk, JsonBody},
    error::{InferenceError, RequestError, TransportFailure},
    inference::GenerateRequest,
    model::{ContentPart, DEFAULT_MAX_OUTPUT_TOKENS, MessageContent, ModelMessage, ToolCallId},
    replay::ReplayMessage,
};

#[derive(Clone, Copy, PartialEq)]
enum Role {
    User,
    Assistant,
}

#[derive(Default)]
struct Messages {
    body: JsonBody,
    role: Option<Role>,
}

const CACHE: &[u8] = br#","cache_control":{"type":"ephemeral"}"#;

impl Messages {
    fn block(&mut self, role: Role) -> &mut JsonBody {
        if self.role == Some(role) {
            self.body.raw(b",");
        } else {
            if self.role.is_some() {
                self.body.raw(b"]},");
            }
            self.role = Some(role);
            self.body.raw(match role {
                Role::User => br#"{"role":"user","content":["#,
                Role::Assistant => br#"{"role":"assistant","content":["#,
            });
        }
        &mut self.body
    }

    fn text(&mut self, role: Role, text: &str, cache: &[u8]) -> Result<(), Error> {
        if !text.trim().is_empty() {
            let body = self.block(role);
            body.raw(br#"{"type":"text","text":"#);
            body.value(text)?;
            body.raw(cache);
            body.raw(b"}");
        }
        Ok(())
    }

    fn call(&mut self, id: &ToolCallId, name: &str, arguments: &str) -> Result<(), Error> {
        let input: &RawValue = serde_json::from_str(arguments)?;
        let body = self.block(Role::Assistant);
        body.raw(br#"{"type":"tool_use","id":"#);
        body.value(id)?;
        body.raw(br#","name":"#);
        body.value(name)?;
        body.raw(br#","input":"#);
        body.value(input)?;
        body.raw(b"}");
        Ok(())
    }

    fn result(
        &mut self,
        id: &ToolCallId,
        cache: &[u8],
        write: impl FnOnce(&mut JsonBody) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let body = self.block(Role::User);
        body.raw(br#"{"type":"tool_result","tool_use_id":"#);
        body.value(id)?;
        body.raw(br#","content":"#);
        write(body)?;
        body.raw(cache);
        body.raw(b"}");
        Ok(())
    }

    fn replay(&mut self, message: &ReplayMessage, cache: &[u8]) -> Result<(), Error> {
        match message {
            ReplayMessage::User(texts) => {
                let body = self.block(Role::User);
                body.raw(br#"{"type":"text","text":"#);
                body.joined(texts)?;
                body.raw(cache);
                body.raw(b"}");
            }
            ReplayMessage::Assistant { content, calls, .. } => {
                if let Some(text) = content {
                    let body = self.block(Role::Assistant);
                    body.raw(br#"{"type":"text","text":"#);
                    body.text(text)?;
                    body.raw(b"}");
                }
                for call in calls {
                    let arguments = call.arguments.as_owned().ok_or_else(|| {
                        <Error as serde::ser::Error>::custom("expected decoded tool input")
                    })?;
                    self.call(&call.id, &call.name, arguments)?;
                }
            }
            ReplayMessage::Tool { id, text } => self.result(id, cache, |body| body.text(text))?,
        }
        Ok(())
    }

    async fn part(&mut self, part: &ContentPart, cache: &[u8]) -> Result<(), InferenceError> {
        let (kind, mime, data) = match part {
            ContentPart::Text(text) => {
                return Ok(self
                    .text(Role::User, text, cache)
                    .map_err(TransportFailure::Encoding)?);
            }
            ContentPart::Image { mime, data } => ("image", mime, data),
            ContentPart::File { mime, data, .. } => ("document", mime, data),
            ContentPart::Audio { .. } => return Err(RequestError::AudioUnsupported.into()),
        };
        match data.prepare().await? {
            Prepared::ReleaseNotice(text) => self
                .text(Role::User, &text, cache)
                .map_err(TransportFailure::Encoding)?,
            Prepared::Original(bytes) => {
                let body = self.block(Role::User);
                body.raw(br#"{"type":"#);
                body.value(kind).map_err(TransportFailure::Encoding)?;
                body.raw(br#","source":{"type":"base64","media_type":"#);
                body.value(mime).map_err(TransportFailure::Encoding)?;
                body.raw(br#","data":"#);
                body.base64(&bytes);
                body.raw(b"}");
                body.raw(cache);
                body.raw(b"}");
            }
        }
        Ok(())
    }
}

fn newest(messages: &[ModelMessage], limit: usize) -> Option<usize> {
    messages
        .iter()
        .take(limit)
        .rposition(|message| match message {
            ModelMessage::User { .. } | ModelMessage::ToolResults { .. } => true,
            ModelMessage::Journal { message } => message.cacheable(),
            ModelMessage::Assistant { .. } | ModelMessage::System { .. } => false,
        })
}

pub(super) async fn encode(
    model: &str,
    request: GenerateRequest<'_>,
) -> Result<Vec<Chunk>, InferenceError> {
    let mut messages = Messages::default();
    let body = &mut messages.body;
    body.raw(br#"{"model":"#);
    body.value(model).map_err(TransportFailure::Encoding)?;
    body.raw(br#","stream":true,"max_tokens":"#);
    body.value(&DEFAULT_MAX_OUTPUT_TOKENS)
        .map_err(TransportFailure::Encoding)?;
    if let Some(effort) = request.options.effort {
        body.raw(br#","output_config":{"effort":"#);
        body.value(&effort).map_err(TransportFailure::Encoding)?;
        body.raw(b"}");
    }
    if !request.tools.is_empty() {
        body.raw(br#","tools":["#);
        for (index, tool) in request.tools.iter().enumerate() {
            if index != 0 {
                body.raw(b",");
            }
            body.value(&json!({"name":tool.name, "description":tool.description,
                "input_schema":tool.parameters}))
                .map_err(TransportFailure::Encoding)?;
        }
        body.raw(b"]");
    }
    let mut remaining = request.messages.iter().enumerate().peekable();
    let mut system = Vec::new();
    let prefix = request.options.stable_prefix().unwrap_or(usize::MAX);
    while let Some(&(index, ModelMessage::System { content })) = remaining.peek()
        && index < prefix.min(request.options.instruction_prefix())
    {
        if !content.trim().is_empty() {
            system.push((index, content));
        }
        remaining.next();
    }
    if !system.is_empty() {
        let stable = request.options.stable_system().unwrap_or(usize::MAX);
        let anchor = system.iter().rposition(|(index, _)| *index < stable);
        body.raw(br#","system":["#);
        for (position, (_, text)) in system.into_iter().enumerate() {
            if position != 0 {
                body.raw(b",");
            }
            body.raw(br#"{"type":"text","text":"#);
            body.value(text).map_err(TransportFailure::Encoding)?;
            if anchor == Some(position) {
                body.raw(CACHE);
            }
            body.raw(b"}");
        }
        body.raw(b"]");
    }
    body.raw(br#","messages":["#);
    let stable = request
        .options
        .stable_prefix()
        .and_then(|end| newest(request.messages, end));
    let last = newest(request.messages, usize::MAX);
    for (index, message) in remaining {
        let cache = if Some(index) == stable || Some(index) == last {
            CACHE
        } else {
            b""
        };
        match message {
            ModelMessage::System { content: text }
            | ModelMessage::User {
                content: MessageContent::Text(text),
            } => messages.text(Role::User, text, cache),
            ModelMessage::User {
                content: MessageContent::Parts(parts),
            } => {
                for (i, part) in parts.iter().enumerate() {
                    messages
                        .part(part, if i + 1 == parts.len() { cache } else { b"" })
                        .await?;
                }
                continue;
            }
            ModelMessage::Assistant { turn } => {
                if let Some(text) = &turn.content {
                    messages
                        .text(Role::Assistant, text, b"")
                        .map_err(TransportFailure::Encoding)?;
                }
                turn.tool_calls.iter().try_for_each(|call| {
                    messages.call(&call.id, &call.function.name, &call.function.arguments)
                })
            }
            ModelMessage::ToolResults {
                content,
                tool_call_id,
            } => messages.result(tool_call_id, cache, |body| body.value(content)),
            ModelMessage::Journal { message } => messages.replay(message, cache),
        }
        .map_err(TransportFailure::Encoding)?;
    }
    if messages.role.is_some() {
        messages.body.raw(b"]}");
    }
    messages.body.raw(b"]}");
    Ok(messages.body.finish())
}
