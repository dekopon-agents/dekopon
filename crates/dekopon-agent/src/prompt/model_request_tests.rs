use std::{collections::VecDeque, ops::ControlFlow};

use dekopon_model::TurnEvent;
use dekopon_model::error::InferenceError;
use dekopon_model::model::{AssistantTurn, ChatModel, CompletionOptions, ModelMessage, ModelTool};
use dekopon_model_token_governor::ModelUsage;
use parking_lot::Mutex;

use crate::memory::Kept;
use crate::progress::ProgressEvent;

use super::{
    History, Item, ModelUsageObserver, RecordingRuntime, ScriptedModel, SessionInputs, answer,
    limits, recording_sink, remember, run_prompt_session, run_prompt_with_history, script_call,
};

#[test]
fn a_finished_turn_lists_distinct_configured_models_in_first_use_order() {
    use dekopon_model::model::{Backend, ModelKey};
    let mut model = ScriptedModel::new([
        script_call("a", "true"),
        script_call("b", "true"),
        answer("done"),
    ]);
    model.models = ["model-b", "model-a", "model-b"]
        .into_iter()
        .map(|id| {
            ModelKey::new(Backend::OpenAiCompatible, id)
                .with_reported(Some("reported-model".to_owned()))
        })
        .collect();
    let (sink, progress) = recording_sink();
    run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("work", limits(3, 3)).with_progress(progress),
        &[],
    )
    .0
    .unwrap();
    let events = sink.events.lock();
    let Some(ProgressEvent::Finished { models, turns, .. }) = events.last() else {
        panic!("the session finished");
    };
    assert_eq!(models, &["model-b", "model-a"]);
    assert_eq!(*turns, 3);
}

#[test]
fn the_stable_prefix_ends_where_the_new_prompt_begins() {
    struct PrefixModel {
        scripted: ScriptedModel,
        seen: Mutex<Vec<(Option<usize>, ModelMessage)>>,
    }
    impl ChatModel for PrefixModel {
        fn complete(
            &self,
            messages: &[ModelMessage],
            tools: &[ModelTool],
            options: &CompletionOptions,
            on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            if let Some(stable) = options.stable_prefix()
                && let Some(message) = messages.get(stable)
            {
                self.seen.lock().push((Some(stable), message.clone()));
            }
            self.scripted.complete(messages, tools, options, on_event)
        }
    }
    let model = PrefixModel {
        scripted: ScriptedModel::new([answer("one"), answer("two")]),
        seen: Mutex::new(Vec::new()),
    };
    let runtime = RecordingRuntime::new(0);
    let mut history = History::default();
    for prompt in ["msg1", "msg2"] {
        remember(&mut history, |prior| {
            run_prompt_session(
                &model,
                &runtime,
                SessionInputs::new(prompt, limits(1, 1)).with_system(Some("rules")),
                prior,
            )
        })
        .expect("answered");
    }
    let seen = model.seen.lock();
    assert_eq!(
        seen.iter()
            .map(|(stable, message)| (
                *stable,
                message.role().to_owned(),
                message.content().unwrap_or_default().to_owned()
            ))
            .collect::<Vec<_>>(),
        [
            (Some(1), "user".to_owned(), "msg1".to_owned()),
            (Some(3), "user".to_owned(), "msg2".to_owned())
        ]
    );
}

#[test]
fn the_memory_notice_follows_the_stable_system_prefix() {
    let model = ScriptedModel::new([answer("one")]);
    let notice =
        super::MemoryNotice::new(&[super::MemoryFact::GrantBoundary], None).expect("notice");
    run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("msg", limits(1, 1))
            .with_system(Some("rules"))
            .with_memory_notice(Some(&notice)),
        &[],
    )
    .0
    .expect("answered");
    let stable = model.observed_options.lock()[0].stable_system();
    assert_eq!(stable, Some(1));
    assert_eq!(model.first_request()[1].content(), Some(notice.text()));
}

#[test]
fn the_turn_notice_precedes_the_optional_reply_instruction_on_wire_and_in_memory() {
    let model = ScriptedModel::new([answer("one")]);
    let notice = super::MemoryNotice::new(
        &[super::MemoryFact::ThreadWithoutMemory(Some(
            super::ThreadReader::Slack,
        ))],
        None,
    )
    .expect("notice");
    let expected = format!("{}{}", notice.text(), super::OPTIONAL_REPLY_INSTRUCTION);
    let (result, captured) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("msg", limits(1, 1))
            .with_system(Some("rules"))
            .with_stable_instruction_prefix(Some("this turn only".into()))
            .with_turn_notice(Some(notice))
            .with_optional_reply(),
        &[ModelMessage::user("earlier")],
    );
    result.expect("answered");

    let request = model.first_request();
    assert_eq!(model.observed_options.lock()[0].stable_prefix(), Some(2));
    assert_eq!(request[2], ModelMessage::system("this turn only"));
    assert_eq!(request[3], ModelMessage::system(&expected));
    assert!(expected.contains("chat slack get last 20"));
    assert_eq!(
        captured.expect("the turn was captured").original[0],
        Item::Instruction(Kept::new(&expected, usize::MAX))
    );
}

#[derive(Default)]
struct UsageRecorder(Mutex<Vec<Option<ModelUsage>>>);

impl ModelUsageObserver for UsageRecorder {
    fn observe(&self, usage: Option<ModelUsage>) {
        self.0.lock().push(usage);
    }
}

#[test]
fn token_observer_sees_reported_and_unreported_successful_model_responses() {
    let mut first = script_call("call-1", "echo hello");
    let expected = ModelUsage {
        input_tokens: Some(41),
        output_tokens: Some(5),
        ..ModelUsage::default()
    };
    first.usage = Some(expected);
    let model = ScriptedModel::new([first, answer("done")]);
    let runtime = RecordingRuntime::new(0);
    let observer = UsageRecorder::default();

    run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("run it", limits(3, 4)).with_usage_observer(&observer),
        &[],
    )
    .0
    .expect("session succeeds");

    assert_eq!(*observer.0.lock(), vec![Some(expected), None]);
}

struct OptionsObserver {
    turns: Mutex<VecDeque<AssistantTurn>>,
    observed: Mutex<Vec<Option<String>>>,
}

impl ChatModel for OptionsObserver {
    fn complete(
        &self,
        _messages: &[ModelMessage],
        _tools: &[ModelTool],
        options: &CompletionOptions,
        _on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.observed
            .lock()
            .push(options.prompt_cache_key().map(str::to_owned));
        self.turns
            .lock()
            .pop_front()
            .ok_or(InferenceError::Protocol(
                dekopon_model::error::ProtocolFailure::NoChoices,
            ))
    }
}

#[test]
fn every_turn_of_a_session_carries_the_same_routing_metadata() {
    let model = OptionsObserver {
        turns: Mutex::new(
            [
                script_call("call-1", "echo one"),
                script_call("call-2", "echo two"),
                answer("done"),
            ]
            .into_iter()
            .collect(),
        ),
        observed: Mutex::new(Vec::new()),
    };
    let runtime = RecordingRuntime::new(0);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("ask", limits(4, 32))
            .with_system(Some("Be terse."))
            .with_options(&CompletionOptions::default().with_prompt_cache_key("lane-7")),
        &[],
    )
    .0
    .expect("prompt session succeeds");

    assert_eq!(outcome.model_turns, 3);
    assert_eq!(
        *model.observed.lock(),
        vec![
            Some("lane-7".to_owned()),
            Some("lane-7".to_owned()),
            Some("lane-7".to_owned())
        ]
    );
}

#[test]
fn a_session_without_options_asks_exactly_what_it_always_asked() {
    let observer = OptionsObserver {
        turns: Mutex::new([answer("done")].into_iter().collect()),
        observed: Mutex::new(Vec::new()),
    };
    let runtime = RecordingRuntime::new(0);

    run_prompt_with_history(
        &observer,
        &runtime,
        "ask",
        Some("Be terse."),
        limits(2, 32),
        &[],
    )
    .0
    .expect("prompt session succeeds");

    assert_eq!(*observer.observed.lock(), vec![None]);
}

#[test]
fn accounting_model_turn_carries_the_calling_agent_when_the_embedder_supplied_one() {
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::layer::SubscriberExt as _;

    let capture = CaptureLayer::workspace();
    let model = ScriptedModel::new([answer("done")]);
    let runtime = RecordingRuntime::new(0);
    let with_agent = tracing::subscriber::with_default(
        tracing_subscriber::registry().with(capture.clone()),
        || {
            run_prompt_session(
                &model,
                &runtime,
                SessionInputs::new("go", limits(1, 1)).with_agent("reviewer"),
                &[],
            )
            .0
        },
    );
    with_agent.expect("prompt session succeeds");
    let events = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "accounting.model.turn")],
    );
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].field("agent"), Some("reviewer"));

    capture.clear();
    let model = ScriptedModel::new([answer("done")]);
    let without_agent = tracing::subscriber::with_default(
        tracing_subscriber::registry().with(capture.clone()),
        || {
            run_prompt_session(
                &model,
                &runtime,
                SessionInputs::new("go", limits(1, 1)),
                &[],
            )
            .0
        },
    );
    without_agent.expect("prompt session succeeds");
    let events = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "accounting.model.turn")],
    );
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].field("agent"), None);
}

#[test]
fn pickup_refreshes_instructions_and_tools_but_refuses_a_different_model() {
    use crate::prompt::PromptError;
    use dekopon_model::model::{Backend, ModelKey};

    let runtime = RecordingRuntime::new(0);
    let model = ScriptedModel::new([script_call("a", "true")]);
    let mut checkpoint = None;
    for (index, direction) in ["work", "check", "finish"].into_iter().enumerate() {
        let (outcome, _) = run_prompt_session(
            &model,
            &runtime,
            SessionInputs::new(direction, limits(4, 4))
                .with_system(Some("old"))
                .with_checkpoint(&mut checkpoint),
            &[],
        );
        assert!(matches!(outcome, Err(PromptError::Model(_))));
        let seen = model.observed_messages.lock();
        if index > 0 {
            let mut expected = seen[index].clone();
            expected.push(ModelMessage::user(direction));
            assert_eq!(seen[index + 1], expected);
        }
    }
    let previous = model.observed_messages.lock().len();
    let mut changed = ScriptedModel::new([answer("unexpected")]);
    changed.models = vec![ModelKey::new(Backend::OpenAiCompatible, "other")];
    let (result, _) = run_prompt_session(
        &changed,
        &runtime,
        SessionInputs::new("finish", limits(4, 4)).with_checkpoint(&mut checkpoint),
        &[],
    );
    assert!(matches!(result, Err(PromptError::IncompatibleHistory)));
    assert!(changed.observed_messages.lock().is_empty());
    let (failed, _) = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("work", limits(4, 4)).with_checkpoint(&mut checkpoint),
        &[],
    );
    assert!(matches!(failed, Err(PromptError::Model(_))));
    let (result, _) = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("finish", limits(4, 4))
            .with_step_words()
            .with_system(Some("new"))
            .with_checkpoint(&mut checkpoint),
        &[],
    );
    assert!(matches!(result, Err(PromptError::Model(_))));
    let seen = model.observed_messages.lock();
    assert_eq!(seen.len(), previous + 2);
    assert_eq!(seen[previous + 1][0], ModelMessage::system("new"));
    assert_eq!(
        &seen[previous + 1][1..=seen[previous].len()],
        &seen[previous]
    );
}

#[test]
fn pickup_starts_with_a_fresh_step_limit() {
    use super::PromptError;
    let runtime = RecordingRuntime::new(0);
    for maximum in [1, 2] {
        let model = ScriptedModel::new([answer("  "), answer("done")]);
        let mut checkpoint = None;
        let (failed, _) = run_prompt_session(
            &model,
            &runtime,
            SessionInputs::new("work", limits(maximum, 1)).with_checkpoint(&mut checkpoint),
            &[],
        );
        assert!(matches!(failed, Err(PromptError::EmptyAnswer)));
        assert!(checkpoint.is_some());
        let (resumed, _) = run_prompt_session(
            &model,
            &runtime,
            SessionInputs::new("finish", limits(maximum, 1)).with_checkpoint(&mut checkpoint),
            &[],
        );
        assert_eq!(resumed.unwrap().model_turns, 1);
        let seen = model.observed_messages.lock();
        let mut expected = seen[0].clone();
        expected.push(ModelMessage::user("finish"));
        assert_eq!(seen[1], expected);
    }
}

#[test]
fn a_step_limited_answer_can_use_all_its_steps_again_without_repeating_the_script() {
    let runtime = RecordingRuntime::new(0);
    let model = ScriptedModel::new([
        script_call("a", "echo once"),
        answer("partial"),
        answer("done"),
    ]);
    let mut checkpoint = None;
    for (direction, expected) in [("work", "partial"), ("finish", "done")] {
        let (result, _) = run_prompt_session(
            &model,
            &runtime,
            SessionInputs::new(direction, limits(1, 4)).with_checkpoint(&mut checkpoint),
            &[],
        );
        let answer = result.unwrap();
        assert_eq!(answer.answer, expected);
        assert_eq!(answer.limit.is_some(), expected == "partial");
    }
    let seen = model.observed_messages.lock();
    assert_eq!(seen.len(), 3);
    assert_eq!(runtime.scripts.lock().as_slice(), ["echo once"]);
    assert_eq!(seen[2][..seen[1].len()], seen[1]);
    assert_eq!(seen[2][seen[1].len()].content(), Some("partial"));
    assert_eq!(seen[2].last(), Some(&ModelMessage::user("finish")));
}
