use super::*;
use serde::{Deserializer, ser::SerializeSeq as _};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Message<Text, Calls, State, Id> {
    System(Text),
    User(Text),
    Assistant {
        content: Option<Text>,
        calls: Calls,
        continuation: State,
    },
    Tool(Id, Text),
}

pub fn refetch_notice(id: u64) -> String {
    format!(
        "chat-asset:{id} was shown when it was fetched and is not replayed; call fetch_chat_asset to see it again."
    )
}

pub fn saved_media(message: &ModelMessage) -> Option<ModelMessage> {
    let [ContentPart::Text(label), media] = message.parts()? else {
        return None;
    };
    match media {
        ContentPart::Image { data, .. }
        | ContentPart::Audio { data, .. }
        | ContentPart::File { data, .. } => Some(ModelMessage::user(refetch_notice(data.id()))),
        ContentPart::Text(reason) => Some(ModelMessage::user(format!("{label} {reason}"))),
    }
}

pub fn serialize<S: Serializer>(
    messages: &[ModelMessage],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut seq = serializer.serialize_seq(Some(messages.len()))?;
    for message in messages {
        let media = saved_media(message);
        let saved = match media.as_ref().unwrap_or(message) {
            ModelMessage::System { content } => Message::System(content),
            ModelMessage::User {
                content: MessageContent::Text(text),
            } => Message::User(text),
            ModelMessage::Assistant { turn } => Message::Assistant {
                content: turn.content.as_ref(),
                calls: &turn.tool_calls,
                continuation: &turn.continuation,
            },
            ModelMessage::ToolResults {
                content,
                tool_call_id,
            } => Message::Tool(tool_call_id, content),
            ModelMessage::User {
                content: MessageContent::Parts(_),
            }
            | ModelMessage::Journal { .. } => {
                return Err(serde::ser::Error::custom(
                    "cannot save multipart messages or journal entries in helper history",
                ));
            }
        };
        seq.serialize_element(&saved)?;
    }
    seq.end()
}

pub fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<ModelMessage>, D::Error> {
    type Saved = Message<String, Vec<ModelToolCall>, Continuation, ToolCallId>;
    Ok(Vec::<Saved>::deserialize(deserializer)?
        .into_iter()
        .map(|message| match message {
            Message::System(text) => ModelMessage::system(text),
            Message::User(text) => ModelMessage::user(text),
            Message::Assistant {
                content,
                calls,
                continuation,
            } => ModelMessage::Assistant {
                turn: AssistantTurn {
                    content,
                    tool_calls: calls,
                    continuation,
                    usage: None,
                },
            },
            Message::Tool(id, text) => ModelMessage::tool(id, text),
        })
        .collect())
}

pub(super) mod router {
    use super::*;
    use crate::openrouter::{ReasoningPrefix, Replay};

    pub(crate) fn serialize<S: Serializer>(
        state: &Replay,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(
            state
                .reasoning
                .iter()
                .map(|block| (block.prefix, &block.raw)),
        )
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Replay, D::Error> {
        type Block = (Option<ReasoningPrefix>, Box<serde_json::value::RawValue>);
        Ok(Replay {
            reasoning: Vec::<Block>::deserialize(deserializer)?
                .into_iter()
                .map(|(prefix, raw)| OpaqueReasoning { prefix, raw })
                .collect(),
        })
    }
}

#[cfg(test)]
pub(crate) fn restored(messages: &[ModelMessage]) -> Vec<ModelMessage> {
    #[derive(Serialize, Deserialize)]
    struct Saved(#[serde(with = "super::history")] Vec<ModelMessage>);
    let bytes = serde_json::to_vec(&Saved(messages.to_vec())).unwrap();
    serde_json::from_slice::<Saved>(&bytes).unwrap().0
}
