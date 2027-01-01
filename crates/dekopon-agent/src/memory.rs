use crate::{
    improvement::IMPROVEMENT_TOOL_NAME,
    memory_tools::Output,
    prompt::{AGENT_CONFIG_TOOL_NAME, ASSET_TOOL_NAME, SCRIPT_TOOL_NAME},
    skills::SKILL_TOOL_NAME,
};
use dekopon_core::AssetNumber;
use dekopon_model::model::{
    AssistantTurn, ModelKey, ModelMessage, ModelToolCall, OpaqueReasoning, ToolCallId,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Kept {
    text: String,
    original_bytes: u64,
}

impl Kept {
    pub fn new(text: &str, cap: usize) -> Self {
        Self {
            text: text[..text.floor_char_boundary(cap.min(text.len()))].to_owned(),
            original_bytes: text.len() as u64,
        }
    }

    pub fn text(&self) -> &str {
        &self.text
    }
    pub fn original_bytes(&self) -> u64 {
        self.original_bytes
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Item {
    Quote(Quote),
    Instruction(Kept),
    User(Kept),
    Steer(Kept),
    Assistant(Kept),
    Reasoning(Reasoning),
    Exchange(Exchange),
    Asset(AssetNumber),
    Step,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Unregistered {
    pub source: String,
    pub speaker: String,
}

impl Unregistered {
    pub fn header(&self) -> String {
        format!(
            "[gateway: {} from {}, not registered here]",
            self.source, self.speaker
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Quote {
    pub by: Unregistered,
    pub words: String,
}

impl Quote {
    pub fn render(&self) -> String {
        format!("{}\n{}", self.by.header(), self.words)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Reasoning {
    Plain(Kept),
    Opaque {
        model: ModelKey,
        bytes: OpaqueReasoning,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Exchange {
    pub call: Call,
    pub result: ToolResult,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub id: ToolCallId,
    pub tool: Tool,
    pub arguments: Kept,
}

// Journals store these variants, and a gateway that doesn't know one deletes the whole file as corrupt; a tool without a variant is stored by name in `Rejected`, which every gateway reads.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Tool {
    Bash,
    ReadSkill,
    FetchChatAsset,
    ReadMemoryRecord,
    SetMemoryPin,
    ClearMemoryPin,
    FindMemoryRecords,
    ForgetMemoryRecords,
    InspectAgentConfig,
    SuggestImprovement,
    Wake,
    Rejected(Kept),
}

// Search terms and results can both copy facts into a turn that outlives the forgotten record.
pub(crate) const SEARCH_ARGUMENTS: &str = "{}";
const SEARCH_SCRIPT_NOT_KEPT: &str = "[This script used record find. Its text and results are not kept in memory. Other commands may already have taken effect. Check before repeating them.]";
const FIND_RESULT_NOT_KEPT: &str = "[record find results are not kept in memory]";
const READ_RESULT_NOT_KEPT: &str =
    "[record read results are not kept in memory when the same turn forgets a record]";

impl Tool {
    fn named(name: &str, cap: usize) -> Self {
        match name {
            SCRIPT_TOOL_NAME => Self::Bash,
            SKILL_TOOL_NAME => Self::ReadSkill,
            ASSET_TOOL_NAME => Self::FetchChatAsset,
            "read_memory_record" => Self::ReadMemoryRecord,
            "set_memory_pin" => Self::SetMemoryPin,
            "clear_memory_pin" => Self::ClearMemoryPin,
            "find_memory_records" => Self::FindMemoryRecords,
            "forget_memory_records" => Self::ForgetMemoryRecords,
            AGENT_CONFIG_TOOL_NAME => Self::InspectAgentConfig,
            IMPROVEMENT_TOOL_NAME => Self::SuggestImprovement,
            "wake" => Self::Wake,
            _ => Self::Rejected(Kept::new(name, cap)),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolResult {
    pub outcome: Outcome,
    pub text: Kept,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<dekopon_core::spool::Receipt>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Outcome {
    Exit(u8),
    Refused,
    Failed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapturedTurn {
    pub original: Vec<Item>,
    pub model: ModelKey,
}

impl CapturedTurn {
    pub fn withhold_reads(&mut self, cap: usize, reads: &[bool]) {
        let mut reads = reads.iter();
        for item in &mut self.original {
            if let Item::Exchange(exchange) = item
                && (reads.next() == Some(&true) || exchange.call.tool == Tool::ReadMemoryRecord)
            {
                exchange.result.text = Kept::new(READ_RESULT_NOT_KEPT, cap);
                exchange.result.receipt = None;
            }
        }
    }
}

pub enum TurnLine<'a> {
    Began {
        model: &'a ModelKey,
        opening: &'a [Item],
    },
    RecordRead(&'a Item),
    Item {
        item: &'a Item,
        script_output: Option<&'a str>,
    },
    Instruction(Option<&'a Kept>),
    Script(&'a Call),
    Interrupted,
    Model(&'a ModelKey),
    Forgot,
}

pub type TurnObserver = Arc<dyn Fn(TurnLine<'_>) + Send + Sync>;

pub(crate) struct ExchangeIndex(usize);

pub(crate) struct RecordBuilder {
    original: Vec<Item>,
    model: ModelKey,
    observer: Option<TurnObserver>,
    cap: usize,
    pub(crate) tool_output: Arc<dekopon_core::tool_output::Strategy>,
    reads: Vec<bool>,
    pub(crate) forgot: Arc<std::sync::OnceLock<()>>,
}

impl RecordBuilder {
    pub(crate) fn new(instruction: Option<&str>, user: &str, model: ModelKey, cap: usize) -> Self {
        Self {
            original: instruction
                .map(|text| Item::Instruction(Kept::new(text, cap)))
                .into_iter()
                .chain([Item::User(Kept::new(user, cap))])
                .collect(),
            model,
            observer: None,
            cap,
            tool_output: Default::default(),
            reads: Vec::new(),
            forgot: Default::default(),
        }
    }

    pub(crate) fn observed_by(&mut self, observer: TurnObserver) {
        observer(TurnLine::Began {
            model: &self.model,
            opening: &self.original,
        });
        self.observer = Some(observer);
    }

    fn tell(&self, line: TurnLine<'_>) {
        if let Some(observer) = &self.observer {
            observer(line);
        }
    }

    fn push(&mut self, item: Item) {
        self.push_with_output(item, None);
    }

    fn push_with_output(&mut self, item: Item, script_output: Option<&str>) {
        self.tell(TurnLine::Item {
            item: &item,
            script_output,
        });
        self.original.push(item);
    }

    pub(crate) fn script_records(
        &self,
        memory: &Arc<dyn crate::memory_tools::MemoryTools>,
        id: &ToolCallId,
    ) -> Arc<crate::memory_tools::ScriptRecords> {
        crate::memory_tools::ScriptRecords::new(
            Arc::clone(memory),
            Arc::clone(&self.forgot),
            self.observer
                .as_ref()
                .map(|observer| (Arc::clone(observer), id.clone())),
        )
    }

    pub(crate) fn script_starts(&self, call: &ModelToolCall) {
        self.tell(TurnLine::Script(&Call {
            id: call.id.clone(),
            tool: Tool::Bash,
            arguments: Kept::new(&call.function.arguments, usize::MAX),
        }));
    }

    pub(crate) fn script_interrupted(&self) {
        self.tell(TurnLine::Interrupted);
    }

    pub(crate) fn replace_instruction(&mut self, instruction: Option<&str>) {
        let Some(Item::Instruction(kept)) = self.original.first_mut() else {
            return;
        };
        let replaced = instruction.map(|text| Kept::new(text, self.cap));
        match &replaced {
            Some(text) => kept.clone_from(text),
            None => drop(self.original.remove(0)),
        }
        self.tell(TurnLine::Instruction(replaced.as_ref()));
    }

    pub(crate) fn steer(&mut self, recorded: &str) {
        self.push(Item::Steer(Kept::new(recorded, self.cap)));
    }

    pub(crate) fn assistant(&mut self, turn: &AssistantTurn, declined: bool) {
        if let Some(model) = turn.model_key()
            && self.model != *model
        {
            self.model = model.clone();
            self.tell(TurnLine::Model(model));
        }
        let before = self.original.len();
        match turn.opaque_reasoning() {
            Ok(items) => {
                for bytes in items {
                    // OpenRouter does not say which thinking blocks followed text that capture cut.
                    if bytes.prefix().is_some()
                        && turn
                            .content
                            .as_ref()
                            .is_some_and(|text| text.len() > self.cap)
                    {
                        continue;
                    }
                    if bytes.bytes().len() <= 64 * 1024 {
                        self.push(Item::Reasoning(Reasoning::Opaque {
                            model: self.model.clone(),
                            bytes,
                        }));
                    } else {
                        dekopon_core::warn_event!(
                            event: "agent_memory_opaque_dropped",
                            class: "too-large",
                            memory.opaque.dropped = 1,
                            memory.opaque.bytes = bytes.bytes().len()
                        );
                    }
                }
            }
            Err(error) => dekopon_core::warn_event!(
                event: "agent_memory_opaque_failed",
                class: "encode",
                error: &error
            ),
        }
        if let Some(text) = &turn.content {
            self.push(if declined {
                Item::Step
            } else {
                Item::Assistant(Kept::new(text, self.cap))
            });
        } else if self.original.len() == before {
            self.push(Item::Step);
        }
    }

    pub(crate) fn exchange(&mut self, call: &ModelToolCall, text: &str, outcome: Outcome) {
        self.exchange_with_receipt(call, text, outcome, None, None);
    }

    pub(crate) fn exchange_with_receipt(
        &mut self,
        call: &ModelToolCall,
        text: &str,
        outcome: Outcome,
        receipt: Option<dekopon_core::spool::Receipt>,
        script: Option<(&str, Output)>,
    ) -> Option<ExchangeIndex> {
        let tool = Tool::named(&call.function.name, self.cap);
        let (script_output, output) = match script {
            Some((text, kind)) => (Some(text), kind),
            None if tool == Tool::FindMemoryRecords => (None, Output::Search),
            None => (None, Output::Ordinary),
        };
        self.reads.push(output == Output::Read);
        let arguments = if output == Output::Search {
            SEARCH_ARGUMENTS
        } else {
            &call.function.arguments
        };
        let placeholder = match output {
            Output::Search if tool == Tool::Bash => Some(SEARCH_SCRIPT_NOT_KEPT),
            Output::Search => Some(FIND_RESULT_NOT_KEPT),
            Output::Quoted => Some("[gateway: read the original record for the quoted post]"),
            Output::Ordinary | Output::Read => None,
        };
        let (text, receipt, script_output) = match placeholder {
            Some(placeholder) => (placeholder, None, None),
            None => (text, receipt, script_output),
        };
        let result = self.capture_result(text, outcome, receipt);
        let index = ExchangeIndex(self.original.len());
        let item = Item::Exchange(Exchange {
            call: Call {
                id: call.id.clone(),
                tool,
                arguments: Kept::new(arguments, usize::MAX),
            },
            result,
        });
        if output == Output::Read {
            self.tell(TurnLine::RecordRead(&item));
            self.original.push(item);
        } else {
            self.push_with_output(item, script_output);
        }
        placeholder.is_none().then_some(index)
    }

    pub(crate) fn revise_result(
        &mut self,
        index: ExchangeIndex,
        text: &str,
        outcome: Outcome,
        receipt: Option<dekopon_core::spool::Receipt>,
    ) {
        let result = self.capture_result(text, outcome, receipt);
        if let Some(Item::Exchange(exchange)) = self.original.get_mut(index.0) {
            exchange.result = result;
        }
    }

    fn capture_result(
        &self,
        original: &str,
        outcome: Outcome,
        receipt: Option<dekopon_core::spool::Receipt>,
    ) -> ToolResult {
        let shorten = |text: &str| {
            dekopon_shell::FailedCommands::shorten_result(text, self.cap, |body, room| {
                dekopon_shell::context_slice(&self.tool_output, body, room)
            })
        };
        let (text, receipt) = match (receipt, outcome) {
            (Some(receipt), Outcome::Exit(code)) => {
                let suffix = format!("\n{receipt}\n[exit code: {code}]");
                if original.len() + suffix.len() <= self.cap {
                    (Kept::new(original, self.cap), Some(receipt))
                } else {
                    let mut shown = shorten(&format!("{original}{suffix}"));
                    let marker = if shown.ends_with(&suffix) {
                        shown.truncate(shown.len() - suffix.len());
                        Some(receipt)
                    } else {
                        None
                    };
                    (
                        Kept {
                            text: shown,
                            original_bytes: original.len() as u64,
                        },
                        marker,
                    )
                }
            }
            (receipt, _) => (
                Kept {
                    text: shorten(original),
                    original_bytes: original.len() as u64,
                },
                receipt,
            ),
        };
        ToolResult {
            outcome,
            text,
            receipt,
        }
    }

    pub(crate) fn result(
        &mut self,
        call: &ModelToolCall,
        messages: &[ModelMessage],
        outcome: Outcome,
    ) {
        if let Some(text) = messages.iter().rev().find_map(|message| match message {
            ModelMessage::ToolResults {
                content,
                tool_call_id,
            } if tool_call_id == &call.id => Some(content.as_str()),
            ModelMessage::ToolResults { .. }
            | ModelMessage::User { .. }
            | ModelMessage::Assistant { .. }
            | ModelMessage::System { .. }
            | ModelMessage::Journal { .. } => None,
        }) {
            self.exchange(call, text, outcome);
        }
    }

    pub(crate) fn finish(self) -> CapturedTurn {
        let mut captured = CapturedTurn {
            original: self.original,
            model: self.model,
        };
        if self.forgot.get().is_some() {
            captured.withhold_reads(self.cap, &self.reads);
        }
        captured
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_model::model::{Backend, ModelFunctionCall};

    #[test]
    fn capture_keeps_exact_arguments_and_caps_results_at_utf8_boundaries() {
        let mut builder =
            RecordBuilder::new(None, "user", ModelKey::new(Backend::Codex, "model"), 3);
        let call = ModelToolCall {
            id: "call".into(),
            kind: "function".into(),
            function: ModelFunctionCall {
                name: "bash".into(),
                arguments: " {}".into(),
            },
        };
        builder.exchange(&call, "éé", Outcome::Failed);
        let record = builder.finish();
        let Item::Exchange(exchange) = &record.original[1] else {
            panic!("expected exchange")
        };
        assert_eq!(exchange.call.arguments.text(), " {}");
        assert_eq!(exchange.result.text.text(), "é");
        assert_eq!(exchange.result.text.original_bytes(), 4);
        assert_eq!(exchange.result.outcome, Outcome::Failed);
    }

    #[test]
    fn arguments_larger_than_the_result_cap_are_captured_exactly() {
        let cap = dekopon_process::DEFAULT_MAX_OUTPUT_BYTES;
        let arguments = format!(" {{\"command\":\"{}🦀\"}} ", "x".repeat(cap + 1));
        let mut builder =
            RecordBuilder::new(None, "user", ModelKey::new(Backend::Codex, "model"), cap);
        let call = ModelToolCall {
            id: "large".into(),
            kind: "function".into(),
            function: ModelFunctionCall {
                name: SCRIPT_TOOL_NAME.into(),
                arguments: arguments.clone(),
            },
        };
        builder.exchange(&call, &"é".repeat(cap), Outcome::Exit(0));
        let record = builder.finish();
        let Item::Exchange(exchange) = &record.original[1] else {
            panic!("expected exchange");
        };
        assert_eq!(exchange.call.arguments.text(), arguments);
        assert_eq!(
            exchange.call.arguments.original_bytes(),
            arguments.len() as u64
        );
        assert!(serde_json::from_str::<serde_json::Value>(exchange.call.arguments.text()).is_ok());
        let end = "é".repeat(10_000);
        assert_eq!(
            exchange.result.text.text(),
            format!(
                "{end}\n…{} tokens truncated…\n{end}",
                (cap * 2 - 40_000) / 4
            )
        );
        assert_eq!(exchange.result.text.original_bytes(), (cap * 2) as u64);
    }

    #[test]
    fn a_memory_search_keeps_neither_arguments_nor_results() {
        let mut builder =
            RecordBuilder::new(None, "user", ModelKey::new(Backend::Codex, "model"), 1024);
        let call = ModelToolCall {
            id: "find".into(),
            kind: "function".into(),
            function: ModelFunctionCall {
                name: "find_memory_records".into(),
                arguments: r#"{"terms":["deploy"]}"#.into(),
            },
        };
        builder.exchange(
            &call,
            "[memory #3] the Friday deploy plan",
            Outcome::Exit(0),
        );
        let record = builder.finish();
        let Item::Exchange(exchange) = &record.original[1] else {
            panic!("expected exchange");
        };
        assert_eq!(exchange.call.tool, Tool::FindMemoryRecords);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(exchange.call.arguments.text()).unwrap(),
            serde_json::json!({})
        );
        assert_eq!(exchange.result.text.text(), FIND_RESULT_NOT_KEPT);
    }

    #[test]
    fn a_turn_that_forgets_keeps_no_record_text_it_read() {
        let captured = |forgets: bool| {
            let mut builder =
                RecordBuilder::new(None, "user", ModelKey::new(Backend::Codex, "model"), 1024);
            for arguments in [
                r#"{"recordId":3,"representationId":"native"}"#,
                r#"{"recordId":3,"representationId":"summary-1"}"#,
                r#"{"recordId":3,"representationId":"native","range":[0,8]}"#,
            ] {
                let call = ModelToolCall {
                    id: "read".into(),
                    kind: "function".into(),
                    function: ModelFunctionCall {
                        name: "read_memory_record".into(),
                        arguments: arguments.into(),
                    },
                };
                builder.exchange(&call, "the Friday plan", Outcome::Exit(0));
            }
            if forgets {
                builder.forgot.set(()).unwrap();
            }
            builder
                .finish()
                .original
                .into_iter()
                .filter_map(|item| match item {
                    Item::Exchange(exchange) => Some(exchange.result.text.text().to_owned()),
                    Item::Instruction(_)
                    | Item::Quote(_)
                    | Item::User(_)
                    | Item::Steer(_)
                    | Item::Assistant(_)
                    | Item::Reasoning(_)
                    | Item::Asset(_)
                    | Item::Step => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(captured(true), [READ_RESULT_NOT_KEPT; 3]);
        assert_eq!(captured(false), ["the Friday plan"; 3]);
    }

    #[test]
    fn an_asset_item_has_only_its_numeric_marker() {
        let item = Item::Asset(AssetNumber::try_from(7).unwrap());
        assert_eq!(serde_json::to_string(&item).unwrap(), r#"{"asset":7}"#);
    }
}
