use crate::{
    body::{Chunk, JsonBody},
    inference::GenerateRequest,
    model::{MessageContent, ModelMessage, ToolCallId},
    replay::ReplayMessage,
};
use serde_json::{Error, Value, json, value::RawValue};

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

    fn text(&mut self, role: Role, text: &str, checkpoint: Option<&Value>) -> Result<(), Error> {
        if !text.trim().is_empty() {
            let body = self.block(role);
            body.raw(br#"{"text":"#);
            body.value(text)?;
            body.raw(b"}");
            self.checkpoint(checkpoint)?;
        }
        Ok(())
    }

    fn checkpoint(&mut self, checkpoint: Option<&Value>) -> Result<(), Error> {
        if let Some(point) = checkpoint {
            self.block(Role::User).value(point)?;
        }
        Ok(())
    }

    fn call(&mut self, id: &ToolCallId, name: &str, arguments: &str) -> Result<(), Error> {
        let input: &RawValue = serde_json::from_str(arguments)?;
        let body = self.block(Role::Assistant);
        body.raw(br#"{"toolUse":{"toolUseId":"#);
        body.value(id)?;
        body.raw(br#","name":"#);
        body.value(name)?;
        body.raw(br#","input":"#);
        body.value(input)?;
        body.raw(b"}}");
        Ok(())
    }

    fn result(
        &mut self,
        id: &ToolCallId,
        write: impl FnOnce(&mut JsonBody) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let body = self.block(Role::User);
        body.raw(br#"{"toolResult":{"toolUseId":"#);
        body.value(id)?;
        body.raw(br#","content":[{"text":"#);
        write(body)?;
        body.raw(b"}]}}");
        Ok(())
    }

    fn message(&mut self, message: &ModelMessage, checkpoint: Option<&Value>) -> Result<(), Error> {
        match message {
            ModelMessage::System { .. } => {}
            ModelMessage::User {
                content: MessageContent::Text(text),
            } => return self.text(Role::User, text, checkpoint),
            ModelMessage::User {
                content: MessageContent::Parts(parts),
            } => {
                if parts.is_empty() {
                    return Ok(());
                }
                for part in parts {
                    let body = self.block(Role::User);
                    body.raw(br#"{"text":"#);
                    body.value(part)?;
                    body.raw(b"}");
                }
            }
            ModelMessage::Assistant { turn } => {
                if let Some(text) = &turn.content {
                    self.text(Role::Assistant, text, None)?;
                }
                for call in &turn.tool_calls {
                    self.call(&call.id, &call.function.name, &call.function.arguments)?;
                }
            }
            ModelMessage::ToolResults {
                content,
                tool_call_id,
            } => self.result(tool_call_id, |body| body.value(content))?,
            ModelMessage::Journal { message } => match message {
                ReplayMessage::User(texts) => {
                    let body = self.block(Role::User);
                    body.raw(br#"{"text":"#);
                    body.joined(texts)?;
                    body.raw(b"}");
                }
                ReplayMessage::Assistant { content, calls, .. } => {
                    if let Some(text) = content {
                        let body = self.block(Role::Assistant);
                        body.raw(br#"{"text":"#);
                        body.text(text)?;
                        body.raw(b"}");
                    }
                    for call in calls {
                        let arguments = call.arguments.as_owned().ok_or_else(|| {
                            <Error as serde::ser::Error>::custom(
                                "expected decoded Bedrock tool input",
                            )
                        })?;
                        self.call(&call.id, &call.name, arguments)?;
                    }
                }
                ReplayMessage::Tool { id, text } => self.result(id, |body| body.text(text))?,
            },
        }
        self.checkpoint(checkpoint)
    }
}

pub(super) fn encode(model: &str, request: GenerateRequest<'_>) -> Result<Vec<Chunk>, Error> {
    let cache = model
        .split_inclusive(['/', ':', '.'])
        .any(|part| part == "anthropic.");
    let checkpoints = if cache {
        request.cache_messages()
    } else {
        [None; 2]
    };
    let point = json!({"cachePoint":{"type":"default"}});
    let stable = request
        .options
        .stable_system()
        .unwrap_or(usize::MAX)
        .min(request.options.stable_prefix().unwrap_or(usize::MAX));
    let mut system_end = None;
    let mut messages = Messages::default();
    messages.body.raw(br#"{"messages":["#);
    let mut system = Vec::new();
    for (index, message) in request.messages.iter().enumerate() {
        if let ModelMessage::System { content } = message {
            if index >= request.options.instruction_prefix() {
                messages.text(Role::User, content, None)?;
            } else if !content.trim().is_empty() {
                system.push(json!({"text":content}));
                if cache && index < stable {
                    system_end = Some(system.len());
                }
            }
        } else {
            messages.message(
                message,
                checkpoints.contains(&Some(index)).then_some(&point),
            )?;
        }
    }
    if let Some(end) = system_end {
        system.insert(end, point);
    }
    let mut body = messages.body;
    if messages.role.is_some() {
        body.raw(b"]}");
    }
    body.raw(b"]");
    if !system.is_empty() {
        body.raw(br#","system":"#);
        body.value(&system)?;
    }
    if let Some(effort) = request.options.effort {
        body.raw(br#","outputConfig":{"effort":"#);
        body.value(&effort)?;
        body.raw(b"}");
    }
    if !request.tools.is_empty() {
        body.raw(br#","toolConfig":{"tools":["#);
        for (index, tool) in request.tools.iter().enumerate() {
            if index != 0 {
                body.raw(b",");
            }
            body.value(&json!({"toolSpec":{
                "name":tool.name, "description":tool.description,
                "inputSchema":{"json":tool.parameters}
            }}))?;
        }
        body.raw(b"]}");
    }
    body.raw(b"}");
    Ok(body.finish())
}
