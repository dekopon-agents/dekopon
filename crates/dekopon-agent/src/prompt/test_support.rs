use std::{
    collections::VecDeque,
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering as AtomicOrdering},
    },
};

use dekopon_model::TurnEvent;
use dekopon_model::error::InferenceError;
use dekopon_model::model::{
    AssistantTurn, ChatModel, CompletionOptions, ModelFunctionCall, ModelMessage, ModelTool,
    ModelToolCall,
};
use dekopon_process::ExitCode;
use dekopon_shell::ScriptOutcome;
use parking_lot::Mutex;
use serde_json::{Value, json};

use crate::memory::{Exchange, Kept};
use crate::meta::{AgentConfigView, EffectiveCapabilityView, MemoryConfigView, SessionConfigView};
use crate::progress::{CancelSource, CancelVia, ProgressEvent, ProgressSink};

use super::{
    AGENT_CONFIG_TOOL_NAME, ArrivalSource, AssetSource, CancellationProbe, CapturedTurn,
    ConversationTurn, DECLINE_REPLY_TOOL_NAME, FetchedAsset, Handoff, History, HistoryLimits, Item,
    PromptError, PromptLimits, PromptOutcome, ReplyDisposition, SCRIPT_TOOL_NAME, ScriptRuntime,
    Seal, SessionInputs, Shown, run_prompt_session,
};

pub(super) fn run_prompt<R: ScriptRuntime + ?Sized>(
    model: &dyn ChatModel,
    runtime: &R,
    prompt: &str,
    system: Option<&str>,
    limits: PromptLimits,
) -> Result<PromptOutcome, PromptError> {
    run_prompt_with_history(model, runtime, prompt, system, limits, &[]).0
}

pub(super) fn run_prompt_with_history<R: ScriptRuntime + ?Sized>(
    model: &dyn ChatModel,
    runtime: &R,
    prompt: &str,
    system: Option<&str>,
    limits: PromptLimits,
    prior: &[ModelMessage],
) -> (Result<PromptOutcome, PromptError>, Option<CapturedTurn>) {
    run_prompt_session(
        model,
        runtime,
        SessionInputs::new(prompt, limits).with_system(system),
        prior,
    )
}

impl History {
    pub(super) fn from_turns(
        limits: HistoryLimits,
        turns: impl IntoIterator<Item = ConversationTurn>,
    ) -> Self {
        let mut history = Self::new(limits);
        for turn in turns {
            history.record(turn);
        }
        history
    }
}

pub(super) struct ScriptedModel {
    pub(super) models: Vec<dekopon_model::model::ModelKey>,
    pub(super) turns: Mutex<VecDeque<AssistantTurn>>,
    pub(super) observed_tools: Mutex<Vec<Vec<ModelTool>>>,
    pub(super) observed_messages: Mutex<Vec<Vec<ModelMessage>>>,
    pub(super) observed_options: Mutex<Vec<CompletionOptions>>,
}

impl ScriptedModel {
    pub(super) fn new(turns: impl IntoIterator<Item = AssistantTurn>) -> Self {
        Self {
            models: vec![dekopon_model::model::ModelKey::new(
                dekopon_model::model::Backend::OpenAiCompatible,
                "portable",
            )],
            turns: Mutex::new(turns.into_iter().collect()),
            observed_tools: Mutex::new(Vec::new()),
            observed_messages: Mutex::new(Vec::new()),
            observed_options: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn first_request(&self) -> Vec<ModelMessage> {
        self.observed_messages
            .lock()
            .first()
            .cloned()
            .expect("the model was asked at least once")
    }

    pub(super) fn first_roles(&self) -> Vec<(&'static str, String)> {
        self.first_request()
            .iter()
            .map(|message| {
                (
                    message.role(),
                    message.content().unwrap_or_default().to_owned(),
                )
            })
            .collect()
    }

    pub(super) fn tool_messages(&self) -> Vec<String> {
        self.observed_messages
            .lock()
            .iter()
            .flatten()
            .filter(|message| message.role() == "tool")
            .filter_map(|message| message.content().map(str::to_owned))
            .collect()
    }
}

impl ChatModel for ScriptedModel {
    fn model_key(&self) -> dekopon_model::model::ModelKey {
        self.models[self
            .observed_messages
            .lock()
            .len()
            .min(self.models.len() - 1)]
        .clone()
    }

    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.observed_tools.lock().push(tools.to_vec());
        self.observed_messages.lock().push(messages.to_vec());
        self.observed_options.lock().push(options.clone());
        self.turns
            .lock()
            .pop_front()
            .ok_or(InferenceError::Protocol(
                dekopon_model::error::ProtocolFailure::NoChoices,
            ))
    }
}

pub(super) struct RecordingRuntime {
    pub(super) scripts: Mutex<Vec<String>>,
    capability_calls_per_script: u32,
    pub(super) steers: Option<Arc<QueuedSteers>>,
    pub(super) calls: Mutex<u32>,
    max_calls: u32,
}

impl RecordingRuntime {
    pub(super) fn new(capability_calls_per_script: u32) -> Self {
        Self {
            scripts: Mutex::new(Vec::new()),
            capability_calls_per_script,
            steers: None,
            calls: Mutex::new(0),
            max_calls: u32::MAX,
        }
    }

    pub(super) fn with_call_limit(mut self, maximum: u32) -> Self {
        self.max_calls = maximum;
        self
    }
}

impl ScriptRuntime for RecordingRuntime {
    fn run_script(&self, script: &str, _participant: Option<&str>) -> ScriptOutcome {
        let mut calls = self.calls.lock();
        let remaining = self.max_calls.saturating_sub(*calls);
        self.scripts.lock().push(script.to_owned());
        if let Some(steers) = &self.steers {
            steers.push("msg2");
        }
        let capability_calls = self.capability_calls_per_script.min(remaining);
        *calls += capability_calls;
        ScriptOutcome {
            output: format!("ran {} bytes", script.len()),
            exit_code: ExitCode::SUCCESS,
            truncated: false,
            capability_calls,
            steps: 1,
            whole: None,
            failed_commands: Default::default(),
        }
    }

    fn capability_calls_used(&self) -> u32 {
        *self.calls.lock()
    }
}

pub(super) fn script_call(id: &str, script: &str) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: id.into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: SCRIPT_TOOL_NAME.to_owned(),
                arguments: json!({ "command": script }).to_string(),
            },
        }],
        None,
    )
}

pub(super) fn answer(text: &str) -> AssistantTurn {
    AssistantTurn::new(Some(text.to_owned()), Vec::new(), None)
}

pub(super) fn decline_call(id: &str, arguments: Value) -> ModelToolCall {
    ModelToolCall {
        id: id.into(),
        kind: "function".to_owned(),
        function: ModelFunctionCall {
            name: DECLINE_REPLY_TOOL_NAME.to_owned(),
            arguments: arguments.to_string(),
        },
    }
}

pub(super) fn decline(arguments: Value) -> AssistantTurn {
    AssistantTurn::new(None, vec![decline_call("decline-call", arguments)], None)
}

pub(super) fn limits(max_steps: u32, max_capability_calls: u32) -> PromptLimits {
    PromptLimits {
        max_steps,
        max_capability_calls,
    }
}

pub(super) struct Cancelled;

impl CancellationProbe for Cancelled {
    fn is_cancelled(&self) -> bool {
        true
    }
}

#[derive(Default)]
pub(super) struct RecordingSink {
    pub(super) events: Mutex<Vec<ProgressEvent>>,
    pub(super) overflow: Mutex<Vec<(u32, usize, usize)>>,
}

impl ProgressSink for RecordingSink {
    fn text_overflow(
        &self,
        turn: u32,
        delta: &dekopon_model::ModelText,
        cumulative: &dekopon_model::ModelText,
    ) {
        self.overflow
            .lock()
            .push((turn, delta.len(), cumulative.len()));
    }

    fn emit(&self, event: ProgressEvent) {
        self.events.lock().push(event);
    }
}

pub(super) fn recording_sink() -> (Arc<RecordingSink>, Arc<dyn ProgressSink>) {
    let recorder = Arc::new(RecordingSink::default());
    let installed = Arc::clone(&recorder) as Arc<dyn ProgressSink>;
    (recorder, installed)
}

impl RecordingSink {
    pub(super) fn labels(&self) -> Vec<String> {
        self.events.lock().iter().map(progress_label).collect()
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub(super) fn forwarded_chars(&self) -> Vec<usize> {
        self.events
            .lock()
            .iter()
            .filter_map(|event| match event {
                ProgressEvent::TextDelta {
                    cumulative_chars, ..
                } => Some(*cumulative_chars),
                _ => None,
            })
            .collect()
    }
}

fn progress_label(event: &ProgressEvent) -> String {
    match event {
        ProgressEvent::Started { agent, max_steps } => {
            format!("started {agent} of {max_steps}")
        }
        ProgressEvent::ModelTurn { turn, of } => format!("model-turn {turn}/{of}"),
        ProgressEvent::Retrying { .. } => "retrying".to_owned(),
        ProgressEvent::RetryAnswered => "retry_answered".to_owned(),
        ProgressEvent::Steered { turn } => format!("steered {turn}"),
        ProgressEvent::Note { text, eta } => format!("note {:?} {eta:?}", text.as_str()),
        ProgressEvent::TextDelta {
            turn,
            text,
            cumulative_chars,
        } => format!("text-delta {turn} {:?} {cumulative_chars}", text.as_str()),
        ProgressEvent::Answered {
            turn, tool_calls, ..
        } => format!("answered {turn} calls={tool_calls}"),
        ProgressEvent::ToolStarted { word, .. } => format!("tool-started {}", word.as_str()),
        ProgressEvent::ToolFinished { word, outcome, .. } => {
            format!("tool-finished {} {outcome:?}", word.as_str())
        }
        ProgressEvent::StepStarted { doing, command } => {
            format!(
                "step-started {:?} {:?}",
                doing.as_ref().map(crate::ProgressNote::as_str),
                command.as_ref().map(crate::StepCommand::as_str)
            )
        }
        ProgressEvent::StepFinished { outcome } => format!("step-finished {}", outcome.label()),
        ProgressEvent::Attachment {
            index,
            media_type,
            bytes,
        } => format!("attachment {index} {media_type} {bytes}"),
        ProgressEvent::KeepAlive { count, .. } => format!("keep-alive {count}"),
        ProgressEvent::Cancelled { by } => format!("cancelled {by:?}"),
        ProgressEvent::Failed { class } => format!("failed {class:?}"),
        ProgressEvent::Finished {
            outcome,
            turns,
            tool_calls,
            ..
        } => format!("finished {outcome:?} turns={turns} calls={tool_calls}"),
    }
}

pub(super) struct StopsDuringTheTurn {
    pub(super) reads: AtomicUsize,
    pub(super) after: usize,
}

impl CancellationProbe for StopsDuringTheTurn {
    fn is_cancelled(&self) -> bool {
        self.reads.fetch_add(1, AtomicOrdering::Relaxed) >= self.after
    }

    fn cancel_source(&self) -> Option<CancelSource> {
        Some(CancelSource::User {
            via: CancelVia::NativeStop,
        })
    }
}

#[derive(Default)]
pub(super) struct QueuedSteers(pub(super) Mutex<VecDeque<String>>);

impl QueuedSteers {
    pub(super) fn push(&self, text: &str) {
        self.0.lock().push_back(text.to_owned());
    }
}

impl ArrivalSource for QueuedSteers {
    fn take(&self) -> Vec<Shown> {
        self.0.lock().drain(..).map(Shown::new).collect()
    }

    fn seal_or_take(&self) -> Handoff {
        let taken = self.take();
        if taken.is_empty() {
            Handoff::Sealed(self.seal())
        } else {
            Handoff::Steers(taken)
        }
    }

    fn begin_last_call(&self) -> Vec<Shown> {
        Vec::new()
    }

    fn seal(&self) -> Seal {
        Seal::Sealed {
            leftover: self.0.lock().len(),
        }
    }
}

pub(super) fn agent_config() -> AgentConfigView {
    AgentConfigView::new(
        "reviewer".to_owned(),
        "Reviews pull requests".to_owned(),
        Some("reasoning".to_owned()),
        Some("Be concise and skeptical.".to_owned()),
        SessionConfigView {
            max_steps: 8,
            max_capability_calls: 16,
            memory: MemoryConfigView::OneShot,
        },
        vec![EffectiveCapabilityView {
            id: "gh.pull-request.read".to_owned(),
            provider: "gh".to_owned(),
            description: "Reads one pull request".to_owned(),
            effect: dekopon_broker_protocol::EffectKind::ReadOnly,
            risk: "Low".to_owned(),
        }],
    )
}

pub(super) fn agent_config_tool_call(id: &str, arguments: Value) -> ModelToolCall {
    ModelToolCall {
        id: id.into(),
        kind: "function".to_owned(),
        function: ModelFunctionCall {
            name: AGENT_CONFIG_TOOL_NAME.to_owned(),
            arguments: arguments.to_string(),
        },
    }
}

pub(super) fn agent_config_call(arguments: Value) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![agent_config_tool_call("config-call", arguments)],
        None,
    )
}

pub(super) fn exchanges(captured: &CapturedTurn) -> Vec<&Exchange> {
    captured
        .original
        .iter()
        .filter_map(|item| match item {
            Item::Exchange(exchange) => Some(exchange),
            Item::Instruction(_)
            | Item::Quote(_)
            | Item::User(_)
            | Item::Steer(_)
            | Item::Assistant(_)
            | Item::Reasoning(_)
            | Item::Asset(_)
            | Item::Step => None,
        })
        .collect()
}

pub(super) fn assert_unanswered(captured: &CapturedTurn, user: &str) {
    let request = match captured.original.as_slice() {
        [Item::Instruction(note), request, ..] => {
            assert!(note.text().contains(DECLINE_REPLY_TOOL_NAME));
            request
        }
        [request, ..] => request,
        [] => panic!("missing request"),
    };
    assert_eq!(request, &Item::User(kept(user)));
    assert_eq!(
        captured
            .original
            .iter()
            .filter(|item| match item {
                Item::User(_) => true,
                Item::Quote(_) => false,
                Item::Instruction(_)
                | Item::Steer(_)
                | Item::Assistant(_)
                | Item::Reasoning(_)
                | Item::Exchange(_)
                | Item::Asset(_)
                | Item::Step => false,
            })
            .count(),
        1
    );
    assert!(captured.original.iter().all(|item| match item {
        Item::Assistant(_) => false,
        Item::Instruction(_)
        | Item::Quote(_)
        | Item::User(_)
        | Item::Steer(_)
        | Item::Reasoning(_)
        | Item::Exchange(_)
        | Item::Asset(_)
        | Item::Step => true,
    }));
    assert!(!ConversationTurn::from_captured(captured, None).is_answered());
}

pub(super) fn kept(text: &str) -> Kept {
    Kept::new(text, usize::MAX)
}

pub(super) fn remember(
    history: &mut History,
    run: impl FnOnce(&[ModelMessage]) -> (Result<PromptOutcome, PromptError>, Option<CapturedTurn>),
) -> Result<PromptOutcome, PromptError> {
    let (result, captured) = run(&history.replay());
    if let Some(captured) = &captured {
        let answer = match &result {
            Ok(outcome) if outcome.disposition == ReplyDisposition::Send => {
                Some(outcome.answer.as_str())
            }
            Ok(_) | Err(_) => None,
        };
        history.record(ConversationTurn::from_captured(captured, answer));
    }
    result
}

pub(super) fn conversation(count: usize) -> Vec<ConversationTurn> {
    (1..=count)
        .map(|index| ConversationTurn::completed(format!("ask {index}"), format!("answer {index}")))
        .collect()
}

pub(super) struct FixedAssets(pub(super) Vec<FetchedAsset>);

impl AssetSource for FixedAssets {
    fn fetch(&self, id: u64) -> Result<FetchedAsset, String> {
        usize::try_from(id)
            .ok()
            .filter(|index| *index >= 1)
            .and_then(|index| self.0.get(index - 1))
            .cloned()
            .ok_or_else(|| format!("chat-asset:{id} is not part of this conversation."))
    }

    fn offers_fetch(&self) -> bool {
        !self.0.is_empty()
    }
}

pub(super) fn text_asset(text: &str) -> FetchedAsset {
    FetchedAsset {
        encoding: dekopon_broker_protocol::AssetEncoding::Identity,
        name: "attachment.txt".to_owned(),
        mime: "text/plain".to_owned(),
        data: dekopon_model::asset::DiskBlob::from_bytes(text.as_bytes())
            .expect("spool")
            .into(),
    }
}

pub(super) fn mounted_skill() -> (tempfile::TempDir, dekopon_config::Skill) {
    let root = tempfile::tempdir().expect("temporary directory");
    let directory = root.path().join("pull-request-review");
    std::fs::create_dir_all(directory.join("references")).expect("skill directory");
    std::fs::write(
        directory.join("SKILL.md"),
        "---\nname: pull-request-review\ndescription: Use when reviewing a pull request.\n---\nRead the diff before commenting.\n",
    )
    .expect("skill file");
    std::fs::write(
        directory.join("references/checklist.md"),
        "- every write has a capability\n",
    )
    .expect("resource");
    let skill = dekopon_config::load_skill(&directory).expect("fixture loads");
    (root, skill)
}

pub(super) fn last_tool_results(model: &ScriptedModel) -> Vec<String> {
    model
        .observed_messages
        .lock()
        .last()
        .expect("the model was asked at least once")
        .iter()
        .filter(|message| message.role() == "tool")
        .filter_map(|message| message.content().map(str::to_owned))
        .collect()
}

pub(super) fn tool_call(id: &str, name: &str, arguments: Value) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: id.into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: name.to_owned(),
                arguments: arguments.to_string(),
            },
        }],
        None,
    )
}
