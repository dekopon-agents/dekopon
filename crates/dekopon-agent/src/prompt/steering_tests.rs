use std::{
    ops::ControlFlow,
    sync::{Arc, atomic::AtomicUsize},
};

use dekopon_model::TurnEvent;
use dekopon_model::error::InferenceError;
use dekopon_model::model::{AssistantTurn, ChatModel, CompletionOptions, ModelMessage, ModelTool};
use dekopon_process::ExitCode;
use dekopon_shell::ScriptOutcome;
use parking_lot::Mutex;
use serde_json::json;

use crate::progress::ProgressEvent;

use super::{
    ArrivalSource, ConversationTurn, Handoff, Item, PromptError, QueuedSteers, RecordingRuntime,
    ReplyDisposition, ScriptedModel, Seal, SessionInputs, Shown, StopsDuringTheTurn, answer,
    decline, format_script_outcome, kept, limits, recording_sink, run_prompt_session, script_call,
};

enum SteerMode {
    Abort,
    Boundary,
}

struct SteeringModel {
    scripted: ScriptedModel,
    steers: Arc<QueuedSteers>,
    mode: SteerMode,
}

impl SteeringModel {
    fn new(turns: impl IntoIterator<Item = AssistantTurn>, mode: SteerMode) -> Self {
        Self {
            scripted: ScriptedModel::new(turns),
            steers: Arc::default(),
            mode,
        }
    }

    fn request(&self, index: usize) -> Vec<(String, String)> {
        self.scripted.observed_messages.lock()[index]
            .iter()
            .map(|message| {
                (
                    message.role().to_owned(),
                    message.content().unwrap_or_default().to_owned(),
                )
            })
            .collect()
    }
}

impl ChatModel for SteeringModel {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let first = self.scripted.observed_messages.lock().is_empty();
        let turn = self.scripted.complete(messages, tools, options, on_event);
        if first {
            self.steers.push("msg2");
            if matches!(self.mode, SteerMode::Abort) {
                return Err(InferenceError::Cancelled);
            }
        }
        turn
    }
}

#[test]
fn a_steer_taken_before_a_model_call_emits_exactly_one_steered() {
    let steers = QueuedSteers::default();
    steers.push("msg2");
    let (sink, progress) = recording_sink();
    run_prompt_session(
        &ScriptedModel::new([answer("done")]),
        &RecordingRuntime::new(0),
        SessionInputs::new("msg1", limits(1, 4))
            .with_steering(&steers)
            .with_progress(progress),
        &[],
    )
    .0
    .expect("session answers");
    let labels = sink.labels();
    assert_eq!(labels[0], "steered 1");
    assert_eq!(
        labels
            .into_iter()
            .filter(|label| label.starts_with("steered "))
            .collect::<Vec<_>>(),
        ["steered 1"]
    );
}

#[test]
fn an_aborted_call_keeps_its_step_number_and_finishes_once() {
    let model = SteeringModel::new([answer("discarded"), answer("done")], SteerMode::Abort);
    let (sink, progress) = recording_sink();
    let (result, captured) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("msg1", limits(1, 4))
            .with_steering(model.steers.as_ref())
            .with_progress(progress),
        &[],
    );
    let outcome = result.expect("abort does not spend the only step");
    assert_eq!(outcome.answer, "done");
    assert_eq!(outcome.model_steps, 1);
    assert_eq!(
        model.request(1),
        [
            ("user".into(), "msg1".into()),
            ("user".into(), "msg2".into())
        ]
    );
    assert_eq!(
        sink.labels(),
        [
            "model-step 1/1",
            "steered 1",
            "model-step 1/1",
            "answered 1 calls=0",
            "finished Answered steps=1 calls=0"
        ]
    );
    let captured = captured.expect("an answered session is captured");
    assert_eq!(
        captured.original,
        [
            Item::User(kept("msg1")),
            Item::Steer(kept("msg2")),
            Item::Assistant(kept("done"))
        ]
    );
    assert_eq!(
        ConversationTurn::from_captured(&captured, Some("done")).user(),
        "msg1\n\nmsg2"
    );
}

#[test]
fn each_arrival_is_captured_exactly_as_shown() {
    struct OneHandoff(Mutex<Vec<Shown>>);
    impl ArrivalSource for OneHandoff {
        fn take(&self) -> Vec<Shown> {
            std::mem::take(&mut *self.0.lock())
        }

        fn seal_or_take(&self) -> Handoff {
            let steers = self.take();
            if steers.is_empty() {
                Handoff::Sealed(Seal::Sealed { leftover: 0 })
            } else {
                Handoff::Steers(steers)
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
    let steer = OneHandoff(Mutex::new(vec![
        Shown::new("[notice]".to_owned()),
        Shown::new("msg2\n\n[note 2]".to_owned()),
    ]));
    let model = ScriptedModel::new([answer("done")]);

    let (result, captured) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("msg1\n\n[note 1]", limits(1, 4))
            .with_recorded_prompt("msg1")
            .with_steering(&steer),
        &[],
    );
    result.expect("session answers");

    let users = model.observed_messages.lock()[0]
        .iter()
        .filter(|message| message.role() == "user")
        .map(|message| message.content().unwrap_or_default().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(users, ["msg1\n\n[note 1]", "[notice]", "msg2\n\n[note 2]"]);
    let captured = captured.expect("an answered session is captured");
    assert_eq!(
        ConversationTurn::from_captured(&captured, Some("done")).user(),
        "msg1\n\n[notice]\n\nmsg2\n\n[note 2]"
    );
    assert_eq!(
        captured.original,
        [
            Item::User(kept("msg1")),
            Item::Steer(kept("[notice]")),
            Item::Steer(kept("msg2\n\n[note 2]")),
            Item::Assistant(kept("done"))
        ]
    );
}

#[test]
fn a_boundary_steer_follows_the_draft_before_the_only_finished_event() {
    let arrival = format!("msg2\n\n{}", super::KEPT_REPLY);
    let model = SteeringModel::new([answer("draft"), answer("done")], SteerMode::Boundary);
    let (sink, progress) = recording_sink();
    let (result, captured) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("msg1", limits(2, 4))
            .with_steering(model.steers.as_ref())
            .with_progress(progress),
        &[],
    );
    let outcome = result.expect("the queued steer holds the draft back");
    assert_eq!(outcome.answer, "draft\n\ndone");
    assert_eq!(outcome.model_steps, 2);
    assert_eq!(
        model.request(1),
        [
            ("user".into(), "msg1".into()),
            ("assistant".into(), "draft".into()),
            ("user".into(), arrival.clone())
        ]
    );
    assert_eq!(
        sink.labels(),
        [
            "model-step 1/2",
            "answered 1 calls=0",
            "steered 1",
            "model-step 2/2",
            "answered 2 calls=0",
            "finished Answered steps=2 calls=0"
        ]
    );
    assert_eq!(
        captured.expect("an answered session is captured").original,
        [
            Item::User(kept("msg1")),
            Item::Assistant(kept("draft")),
            Item::Steer(kept(&arrival)),
            Item::Assistant(kept("done"))
        ]
    );
}

#[test]
fn an_aborted_tool_proposal_never_runs_before_the_steer() {
    let model = SteeringModel::new(
        [script_call("call-1", "echo one"), answer("done")],
        SteerMode::Abort,
    );
    let runtime = RecordingRuntime::new(1);
    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("msg1", limits(2, 4)).with_steering(model.steers.as_ref()),
        &[],
    )
    .0
    .expect("the cancelled proposal is discarded");
    assert_eq!(outcome.script_calls, 0);
    assert!(runtime.scripts.lock().is_empty());
    assert_eq!(
        model.request(1),
        [
            ("user".into(), "msg1".into()),
            ("user".into(), "msg2".into())
        ]
    );
}

#[test]
fn a_steer_during_a_script_follows_its_intact_result() {
    let model = ScriptedModel::new([script_call("call-1", "echo one"), answer("done")]);
    let steers = Arc::new(QueuedSteers::default());
    let mut runtime = RecordingRuntime::new(1);
    runtime.steers = Some(Arc::clone(&steers));
    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("msg1", limits(2, 4)).with_steering(steers.as_ref()),
        &[],
    )
    .0
    .expect("script work is not interrupted");
    assert_eq!(outcome.script_calls, 1);
    assert_eq!(outcome.capability_invocations, 1);
    let messages = model.observed_messages.lock();
    let second = &messages[1];
    assert_eq!(
        second.iter().map(ModelMessage::role).collect::<Vec<_>>(),
        ["user", "assistant", "tool", "user"]
    );
    assert_eq!(
        second[2].content(),
        Some(
            format_script_outcome(&ScriptOutcome {
                output: "ran 8 bytes".into(),
                exit_code: ExitCode::SUCCESS,
                truncated: false,
                capability_calls: 1,
                steps: 1,
                whole: None,
                failed_commands: Default::default(),
            })
            .as_str()
        )
    );
    assert_eq!(second[3].content(), Some("msg2"));
}

#[test]
fn a_stop_wins_over_a_queued_steer() {
    let model = SteeringModel::new([answer("discarded")], SteerMode::Abort);
    let probe = StopsDuringTheTurn {
        reads: AtomicUsize::new(0),
        after: 1,
    };
    let (sink, progress) = recording_sink();
    let error = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("msg1", limits(2, 4))
            .with_steering(model.steers.as_ref())
            .with_cancellation(&probe)
            .with_progress(progress),
        &[],
    )
    .0
    .expect_err("a session stop is not a model interruption");
    assert!(matches!(error, PromptError::Cancelled));
    assert_eq!(model.steers.take(), [Shown::new("msg2".to_owned())]);
    assert!(!sink.events.lock().iter().any(|event| matches!(
        event,
        ProgressEvent::Steered { .. } | ProgressEvent::Finished { .. }
    )));
}

#[test]
fn the_last_answer_leaves_pending_steers_for_a_follow_up() {
    let model = SteeringModel::new([answer("done")], SteerMode::Boundary);
    let (result, captured) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("msg1", limits(1, 4)).with_steering(model.steers.as_ref()),
        &[],
    );
    let outcome = result.expect("the final step answers");
    assert_eq!(outcome.answer, "done");
    assert_eq!(model.steers.take(), [Shown::new("msg2".to_owned())]);
    assert_eq!(
        captured.expect("an answered session is captured").original,
        [Item::User(kept("msg1")), Item::Assistant(kept("done"))]
    );
}

#[test]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn a_streamed_draft_leaves_the_stream_and_goes_out_when_the_next_step_declines() {
    struct StreamingDraft(SteeringModel);
    impl ChatModel for StreamingDraft {
        fn complete(
            &self,
            messages: &[ModelMessage],
            tools: &[ModelTool],
            options: &CompletionOptions,
            on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            if self.0.scripted.observed_messages.lock().is_empty() {
                let events = dekopon_model::events_from_transcript(
                    dekopon_test_support::OPENAI_CHAT_COMPLETIONS_TWO_DELTAS,
                    dekopon_model::TranscriptDialect::ChatCompletions,
                )
                .expect("streamed draft");
                for event in events {
                    if on_event(event).is_break() {
                        return Err(InferenceError::Cancelled);
                    }
                }
            }
            self.0.complete(messages, tools, options, on_event)
        }
    }
    let model = StreamingDraft(SteeringModel::new(
        [answer("draft"), decline(json!({}))],
        SteerMode::Boundary,
    ));
    let (sink, progress) = recording_sink();
    let outcome = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("msg1", limits(2, 4))
            .with_steering(model.0.steers.as_ref())
            .with_optional_reply()
            .with_progress(progress),
        &[],
    )
    .0
    .expect("the next step declines");
    assert_eq!(outcome.disposition, ReplyDisposition::Send);
    assert_eq!(outcome.answer, "draft");
    let mut text = dekopon_model::ModelText::default();
    assert!(!sink.forwarded_chars().is_empty());
    for event in sink.events.lock().iter() {
        match event {
            ProgressEvent::TextDelta { text: delta, .. } => text.push(delta),
            ProgressEvent::Steered { .. } => text = dekopon_model::ModelText::default(),
            ProgressEvent::Finished { .. } => assert!(text.as_str().is_empty()),
            _ => {}
        }
    }
}

#[test]
fn a_decline_leaves_pending_steers_for_a_follow_up() {
    let model = SteeringModel::new([decline(json!({}))], SteerMode::Boundary);
    let outcome = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("msg1", limits(2, 4))
            .with_steering(model.steers.as_ref())
            .with_optional_reply(),
        &[],
    )
    .0
    .expect("decline does not drain a pending steer");
    assert_eq!(outcome.disposition, ReplyDisposition::Suppress);
    assert_eq!(model.steers.take(), [Shown::new("msg2".to_owned())]);
}
