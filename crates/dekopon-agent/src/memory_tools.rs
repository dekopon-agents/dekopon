use crate::prompt::PromptError;
use dekopon_core::AssetNumber;
use dekopon_model::model::{ModelMessage, ModelTool, ModelToolCall};
use serde::de::Error as _;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{fmt, io, num::NonZeroU8, str::FromStr};
use thiserror::Error;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Rung {
    Native,
    Summary(NonZeroU8),
    Metadata,
}

impl fmt::Display for Rung {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Native => formatter.write_str("native"),
            Self::Summary(part) => write!(formatter, "summary-{part}"),
            Self::Metadata => formatter.write_str("metadata"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UnknownRung;

pub const FIND_TOOL_NAME: &str = "find_memory_records";
pub const FORGET_TOOL_NAME: &str = "forget_memory_records";

impl FromStr for Rung {
    type Err = UnknownRung;

    fn from_str(id: &str) -> Result<Self, Self::Err> {
        match id {
            "native" => Ok(Self::Native),
            "metadata" => Ok(Self::Metadata),
            _ => id
                .strip_prefix("summary-")
                .filter(|part| !part.starts_with(['0', '+']))
                .and_then(|part| part.parse().ok())
                .map(Self::Summary)
                .ok_or(UnknownRung),
        }
    }
}

fn ids(available: &[Rung]) -> String {
    available
        .iter()
        .map(Rung::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

fn numbers(records: &[u64]) -> String {
    records
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug, Error)]
pub enum MemoryRefusal {
    #[error("recordId must be a number. Use the N from [memory #N …] in the conversation history.")]
    RecordNumberRequired,
    #[error("record unavailable: expired, evicted or unknown")]
    RecordUnknown,
    #[error("record unavailable: expired or changed grant")]
    RecordIneligible,
    #[error("record unavailable: storage error")]
    Storage { kind: io::ErrorKind },
    #[error(
        "representation unavailable: unknown representation; eligible representation IDs: {}",
        ids(available)
    )]
    UnknownRepresentation { available: Vec<Rung> },
    #[error(
        "representation unavailable: missing, discarded or not generated; eligible representation IDs: {}",
        ids(available)
    )]
    RepresentationUnavailable { available: Vec<Rung> },
    #[error("range unavailable: select at most 16384 UTF-8 bytes (0..{len})")]
    Range { len: u64 },
    #[error("Read the entire quoted contribution with range [{start},{end}] to keep its source.")]
    SplitQuote { start: u64, end: u64 },
    #[error("No summary character fits with attribution. Try another representation.")]
    SummaryAttributionTooLarge,
    #[error(
        "nothing was removed: find_memory_records did not list record {} in this turn",
        numbers(records)
    )]
    NotListed { records: Vec<u64> },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttachmentTargets {
    Off,
    On,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Forgetting {
    #[default]
    Off,
    On,
}

#[derive(Debug, Error)]
enum Missing {
    #[error("terms must hold at least one non-empty term")]
    Terms,
    #[error("recordIds must name at least one record")]
    Records,
    #[error("topic must say what the person asked to forget")]
    Topic,
    #[error(
        "topic must say what the person asked to forget, and recordIds must name at least one record"
    )]
    TopicAndRecords,
}

#[derive(Debug, Error, Eq, PartialEq)]
enum TargetError {
    #[error("attachment memory is off")]
    AttachmentsOff,
    #[error("select exactly one of recordId and asset")]
    ExactlyOne,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Target {
    Record(u64),
    Asset(AssetNumber),
}

impl Target {
    fn parse(
        attachments: AttachmentTargets,
        record: Option<u64>,
        asset: Option<AssetNumber>,
    ) -> Result<Option<Self>, TargetError> {
        match (attachments, asset) {
            (AttachmentTargets::Off, Some(_)) => return Err(TargetError::AttachmentsOff),
            (AttachmentTargets::Off, None) | (AttachmentTargets::On, _) => {}
        }
        match (record, asset) {
            (Some(record), None) => Ok(Some(Self::Record(record))),
            (None, Some(asset)) => Ok(Some(Self::Asset(asset))),
            (None, None) => Ok(None),
            (Some(_), Some(_)) => Err(TargetError::ExactlyOne),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum MemoryRead {
    Replay(String),
    Quoted(String),
}

pub struct Forgotten {
    pub text: String,
    pub removed: usize,
}

pub trait MemoryTools: Send + Sync {
    fn attachment_targets(&self) -> AttachmentTargets {
        AttachmentTargets::Off
    }
    fn forgetting(&self) -> Forgetting {
        Forgetting::Off
    }
    fn read(
        &self,
        target: Target,
        representation_id: &str,
        range: Option<(u64, u64)>,
    ) -> Result<MemoryRead, MemoryRefusal>;
    fn set_pin(&self, target: Target, representation_id: &str) -> Result<String, MemoryRefusal>;
    fn clear_pin(&self, target: Option<Target>) -> Result<String, MemoryRefusal>;
    fn find(&self, terms: &[String]) -> Result<String, MemoryRefusal>;
    fn forget(&self, topic: &str, records: &[u64]) -> Result<Forgotten, MemoryRefusal>;
}
pub fn tools(attachments: AttachmentTargets, forgetting: Forgetting) -> Vec<ModelTool> {
    let mut tools = Vec::from(match attachments {
        AttachmentTargets::Off => record_tools(),
        AttachmentTargets::On => attachment_tools(),
    });
    match forgetting {
        Forgetting::Off => {}
        Forgetting::On => tools.extend(forgetting_tools()),
    }
    tools
}
fn forgetting_tools() -> [ModelTool; 2] {
    [
        ModelTool {
            name: FIND_TOOL_NAME.into(),
            description: "List every record in this conversation's memory whose original text or any summary part contains one of the terms, ignoring case: its recordId, time and shortest summary or metadata line. Removes nothing.".into(),
            parameters: json!({"type":"object","properties":{"terms":{"type":"array","items":{"type":"string","minLength":1},"minItems":1}},"required":["terms"],"additionalProperties":false}),
        },
        ModelTool {
            name: FORGET_TOOL_NAME.into(),
            description: "Only when the person asks you to forget something: remove whole records (original, summaries and pin) from this conversation's memory, for every thread that shares it. topic is what they asked you to forget, in their words. recordIds are records find_memory_records listed in this turn that you judge to be about it. Slack and the trace keep their own copies; say so.".into(),
            parameters: json!({"type":"object","properties":{"topic":{"type":"string","minLength":1},"recordIds":{"type":"array","items":{"type":"integer"},"minItems":1}},"required":["topic","recordIds"],"additionalProperties":false}),
        },
    ]
}

const READ_RANGE: &str = "Range is a UTF-8 byte interval [start,end). If attribution shortens a summary, use one call per page with the range shown, e.g. [15616,16384]. A summary that was not generated is not available.";

fn attachment_tools() -> [ModelTool; 3] {
    [
        ModelTool {
            name: "read_memory_record".into(),
            description: format!("Read a retained recordId or asset number (exactly one). An asset offers generated summary-<n> and metadata; read its original with fetch_chat_asset. representationId is `native` (the original turn), `summary-<n>` (generated summary part n) or `metadata` (the record's envelope). {READ_RANGE}"),
            parameters: json!({"type":"object","properties":{"recordId":{"type":"integer"},"asset":{"type":"integer","minimum":1},"representationId":{"type":"string"},"range":{"type":"array","items":{"type":"integer"},"minItems":2,"maxItems":2}},"required":["representationId"],"oneOf":[{"required":["recordId"]},{"required":["asset"]}],"additionalProperties":false}),
        },
        ModelTool {
            name: "set_memory_pin".into(),
            description: "Pin exactly one recordId or asset number to `native`, `summary-<n>` or `metadata` for future included history; a pin does not force inclusion. An asset native pin requires a live image or binary document that this model can accept; text documents offer summaries and metadata.".into(),
            parameters: json!({"type":"object","properties":{"recordId":{"type":"integer"},"asset":{"type":"integer","minimum":1},"representationId":{"type":"string"}},"required":["representationId"],"oneOf":[{"required":["recordId"]},{"required":["asset"]}],"additionalProperties":false}),
        },
        ModelTool {
            name: "clear_memory_pin".into(),
            description: "Clear exactly one recordId or asset number, or omit both to clear every record and asset pin in this conversation.".into(),
            parameters: json!({"type":"object","properties":{"recordId":{"type":"integer"},"asset":{"type":"integer","minimum":1}},"not":{"required":["recordId","asset"]},"additionalProperties":false}),
        },
    ]
}
fn record_tools() -> [ModelTool; 3] {
    [
        ModelTool {
            name: "read_memory_record".into(),
            description: format!("Read a retained record by ID. representationId is `native` (the original turn), `summary-<n>` (generated summary part n) or `metadata` (the record's envelope). {READ_RANGE}"),
            parameters: json!({"type":"object","properties":{"recordId":{"type":"integer"},"representationId":{"type":"string"},"range":{"type":"array","items":{"type":"integer"},"minItems":2,"maxItems":2}},"required":["recordId","representationId"],"additionalProperties":false}),
        },
        ModelTool {
            name: "set_memory_pin".into(),
            description: "Pin a record to `native`, `summary-<n>` or `metadata` for future included history; a pin does not force inclusion.".into(),
            parameters: json!({"type":"object","properties":{"recordId":{"type":"integer"},"representationId":{"type":"string"}},"required":["recordId","representationId"],"additionalProperties":false}),
        },
        ModelTool {
            name: "clear_memory_pin".into(),
            description: "Clear one record's pin, or omit recordId to clear all pins in this conversation.".into(),
            parameters: json!({"type":"object","properties":{"recordId":{"type":"integer"}},"additionalProperties":false}),
        },
    ]
}
fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(untagged)]
enum RecordArgument {
    Number(u64),
    Text(String),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct RecordArguments {
    #[serde(default, deserialize_with = "present")]
    record_id: Option<RecordArgument>,
    #[serde(default, deserialize_with = "present")]
    asset: Option<AssetNumber>,
    representation_id: String,
    #[serde(default)]
    range: Option<(u64, u64)>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FindArguments {
    terms: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ForgetArguments {
    topic: String,
    record_ids: Vec<u64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ClearArguments {
    #[serde(default, deserialize_with = "present")]
    record_id: Option<RecordArgument>,
    #[serde(default, deserialize_with = "present")]
    asset: Option<AssetNumber>,
}
pub enum Dispatched {
    NotMemory,
    Served,
    QuotedRead,
    Removed,
    Refused,
}

fn record_number(tool: &str, argument: Option<RecordArgument>) -> Result<Option<u64>, PromptError> {
    match argument {
        Some(RecordArgument::Number(id)) => Ok(Some(id)),
        Some(RecordArgument::Text(_id)) => Err(PromptError::InvalidArguments {
            tool: tool.to_owned(),
            source: serde_json::Error::custom(MemoryRefusal::RecordNumberRequired),
        }),
        None => Ok(None),
    }
}

pub fn dispatch(
    messages: &mut Vec<ModelMessage>,
    memory: &dyn MemoryTools,
    call: &ModelToolCall,
) -> Result<Dispatched, PromptError> {
    let name = call.function.name.as_str();
    let mut served = Dispatched::Served;
    let result =
        match name {
            "read_memory_record" | "set_memory_pin" => {
                let args: RecordArguments = serde_json::from_str(&call.function.arguments)
                    .map_err(|source| PromptError::InvalidArguments {
                        tool: name.to_owned(),
                        source,
                    })?;
                let record = record_number(name, args.record_id)?;
                let target = Target::parse(memory.attachment_targets(), record, args.asset)
                    .and_then(|target| target.ok_or(TargetError::ExactlyOne))
                    .map_err(|source| PromptError::InvalidArguments {
                        tool: name.to_owned(),
                        source: serde_json::Error::custom(source),
                    })?;
                if name == "read_memory_record" {
                    memory
                        .read(target, &args.representation_id, args.range)
                        .map(|read| match read {
                            MemoryRead::Replay(text) => text,
                            MemoryRead::Quoted(text) => {
                                served = Dispatched::QuotedRead;
                                text
                            }
                        })
                } else {
                    memory.set_pin(target, &args.representation_id)
                }
            }
            "clear_memory_pin" => {
                let args: ClearArguments =
                    serde_json::from_str(&call.function.arguments).map_err(|source| {
                        PromptError::InvalidArguments {
                            tool: name.to_owned(),
                            source,
                        }
                    })?;
                let record = record_number(name, args.record_id)?;
                let target = Target::parse(memory.attachment_targets(), record, args.asset)
                    .map_err(|source| PromptError::InvalidArguments {
                        tool: name.to_owned(),
                        source: serde_json::Error::custom(source),
                    })?;
                memory.clear_pin(target)
            }
            FIND_TOOL_NAME | FORGET_TOOL_NAME => match memory.forgetting() {
                Forgetting::Off => return Ok(Dispatched::NotMemory),
                Forgetting::On => {
                    let invalid = |source| PromptError::InvalidArguments {
                        tool: name.to_owned(),
                        source,
                    };
                    if name == FIND_TOOL_NAME {
                        let mut args: FindArguments =
                            serde_json::from_str(&call.function.arguments).map_err(invalid)?;
                        args.terms.retain(|term| !term.trim().is_empty());
                        if args.terms.is_empty() {
                            return Err(invalid(serde_json::Error::custom(Missing::Terms)));
                        }
                        memory.find(&args.terms)
                    } else {
                        let args: ForgetArguments =
                            serde_json::from_str(&call.function.arguments).map_err(invalid)?;
                        let missing =
                            match (args.topic.trim().is_empty(), args.record_ids.is_empty()) {
                                (false, false) => None,
                                (true, false) => Some(Missing::Topic),
                                (false, true) => Some(Missing::Records),
                                (true, true) => Some(Missing::TopicAndRecords),
                            };
                        if let Some(missing) = missing {
                            return Err(invalid(serde_json::Error::custom(missing)));
                        }
                        memory
                            .forget(&args.topic, &args.record_ids)
                            .map(|forgotten| {
                                if forgotten.removed > 0 {
                                    served = Dispatched::Removed;
                                }
                                forgotten.text
                            })
                    }
                }
            },
            _ => return Ok(Dispatched::NotMemory),
        };
    let (text, dispatched) = match result {
        Ok(text) => (text, served),
        Err(refusal) => match refusal {
            MemoryRefusal::RecordNumberRequired
            | MemoryRefusal::UnknownRepresentation { .. }
            | MemoryRefusal::Range { .. } => return Err(PromptError::InvalidMemory(refusal)),
            MemoryRefusal::SplitQuote { .. }
            | MemoryRefusal::SummaryAttributionTooLarge
            | MemoryRefusal::RecordUnknown
            | MemoryRefusal::RecordIneligible
            | MemoryRefusal::Storage { .. }
            | MemoryRefusal::RepresentationUnavailable { .. }
            | MemoryRefusal::NotListed { .. } => (refusal.to_string(), Dispatched::Refused),
        },
    };
    messages.push(ModelMessage::tool(call.id.clone(), text));
    Ok(dispatched)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attachment_memory_off_preserves_the_base_tool_json() {
        let expected = [
            r#"{"name":"read_memory_record","description":"Read a retained record by ID. representationId is `native` (the original turn), `summary-<n>` (generated summary part n) or `metadata` (the record's envelope). Range is a UTF-8 byte interval [start,end). If attribution shortens a summary, use one call per page with the range shown, e.g. [15616,16384]. A summary that was not generated is not available.","parameters":{"type":"object","properties":{"recordId":{"type":"integer"},"representationId":{"type":"string"},"range":{"type":"array","items":{"type":"integer"},"minItems":2,"maxItems":2}},"required":["recordId","representationId"],"additionalProperties":false}}"#,
            r#"{"name":"set_memory_pin","description":"Pin a record to `native`, `summary-<n>` or `metadata` for future included history; a pin does not force inclusion.","parameters":{"type":"object","properties":{"recordId":{"type":"integer"},"representationId":{"type":"string"}},"required":["recordId","representationId"],"additionalProperties":false}}"#,
            r#"{"name":"clear_memory_pin","description":"Clear one record's pin, or omit recordId to clear all pins in this conversation.","parameters":{"type":"object","properties":{"recordId":{"type":"integer"}},"additionalProperties":false}}"#,
        ];
        let tools = tools(AttachmentTargets::Off, Forgetting::Off);
        assert_eq!(tools.len(), expected.len());
        for (tool, expected) in tools.iter().zip(expected) {
            // Workspace policy enables preserve_order; the base fixture must use the active map order.
            let base: serde_json::Value = serde_json::from_str(expected).unwrap();
            let expected = format!(
                r#"{{"name":{},"description":{},"parameters":{}}}"#,
                base["name"], base["description"], base["parameters"]
            );
            assert_eq!(serde_json::to_string(tool).unwrap(), expected);
        }
    }

    #[test]
    fn an_off_attachment_target_is_refused_by_the_parser() {
        let number = AssetNumber::try_from(1).unwrap();
        assert_eq!(
            Target::parse(AttachmentTargets::Off, None, Some(number)),
            Err(TargetError::AttachmentsOff)
        );
    }
}
