use std::{collections::VecDeque, ops::ControlFlow, sync::atomic::AtomicUsize};

use dekopon_model::TurnEvent;
use dekopon_model::error::InferenceError;
use dekopon_model::model::{AssistantTurn, ChatModel, CompletionOptions, ModelMessage, ModelTool};
use dekopon_shell::ScriptOutcome;
use parking_lot::Mutex;
use serde_json::json;

use crate::memory::Kept;
use crate::progress::STREAMED_TEXT_BOUND_BYTES;

use super::{
    Cancelled, Item, PromptError, RecordingRuntime, ReplyDisposition, SCRIPT_TOOL_NAME,
    ScriptRuntime, ScriptedModel, SessionInputs, StopsDuringTheTurn, answer, decline, limits,
    recording_sink, run_prompt_session, script_call, tool_call,
};

#[test]
fn a_pre_cancelled_session_never_reaches_the_model_or_history() {
    let model = ScriptedModel::new([answer("too late")]);
    let runtime = RecordingRuntime::new(0);
    let (result, captured) = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("stop", limits(2, 2)).with_cancellation(&Cancelled),
        &[],
    );
    let error = result.expect_err("cancellation is a terminal session outcome");

    assert!(matches!(error, PromptError::Cancelled));
    assert!(
        model.observed_messages.lock().is_empty(),
        "no model request starts after cancellation"
    );
    assert_eq!(
        captured
            .expect("the prompt loop captures an unanswered turn")
            .original,
        [Item::User(Kept::new("stop", usize::MAX))]
    );
}

struct TranscriptModel {
    events: Mutex<VecDeque<TurnEvent>>,
    turn: Mutex<Option<AssistantTurn>>,
}

impl TranscriptModel {
    fn new(body: &str, turn: AssistantTurn) -> Self {
        let events = dekopon_model::events_from_transcript(
            body,
            dekopon_model::TranscriptDialect::ChatCompletions,
        )
        .expect("the recorded transcript parses");
        Self {
            events: Mutex::new(events.into()),
            turn: Mutex::new(Some(turn)),
        }
    }
}

impl ChatModel for TranscriptModel {
    fn complete(
        &self,
        _messages: &[ModelMessage],
        _tools: &[ModelTool],
        _options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let events = std::mem::take(&mut *self.events.lock());
        for event in events {
            if on_event(event).is_break() {
                return Err(InferenceError::Cancelled);
            }
        }
        self.turn.lock().take().ok_or(InferenceError::Protocol(
            dekopon_model::error::ProtocolFailure::NoChoices,
        ))
    }
}

fn text_transcript(fragments: &[&str]) -> String {
    let mut body = String::new();
    for fragment in fragments {
        body.push_str(&format!(
            "data: {}\n\n",
            json!({"choices": [{"delta": {"content": fragment}}]})
        ));
    }
    body.push_str("data: [DONE]\n\n");
    body
}

#[test]
fn a_two_turn_tool_session_reports_every_seam_in_order() {
    let model = ScriptedModel::new([script_call("call-1", "echo one"), answer("done")]);
    let runtime = RecordingRuntime::new(1);
    let (sink, progress) = recording_sink();

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("go", limits(4, 8)).with_progress(progress),
        &[],
    )
    .0
    .expect("the scripted session answers");

    assert_eq!(outcome.answer, "done");
    assert_eq!(
        sink.labels(),
        vec![
            "model-turn 1/4",
            "answered 1 calls=1",
            "step-started None Some(\"echo one\")",
            "step-finished finished",
            "model-turn 2/4",
            "answered 2 calls=0",
            "finished Answered turns=2 calls=1",
        ],
        "the whole session, in the order a person watching it happened"
    );
}

#[test]
fn an_interrupted_turn_stops_the_session_and_names_who_asked() {
    let model = TranscriptModel::new(&text_transcript(&["draft"]), answer("never delivered"));
    let runtime = RecordingRuntime::new(0);
    let (sink, progress) = recording_sink();
    let probe = StopsDuringTheTurn {
        reads: AtomicUsize::new(0),
        after: 1,
    };

    let error = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("go", limits(2, 4))
            .with_cancellation(&probe)
            .with_progress(progress),
        &[],
    )
    .0
    .expect_err("an interrupted turn ends the session");

    assert!(
        matches!(error, PromptError::Cancelled),
        "an interrupted stream is the session being stopped, not the model failing: {error}"
    );
    assert_eq!(error.telemetry_kind(), "cancelled");
    assert_eq!(
        sink.labels(),
        vec![
            "model-turn 1/2",
            "text-delta 1 \"draft\" 5",
            "cancelled User { via: NativeStop }",
        ],
        "no completed answer was reported for the turn that was cut off"
    );
}

#[test]
fn an_interrupted_second_try_records_only_its_own_text() {
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::layer::SubscriberExt as _;

    for abandoned in [
        TurnEvent::Retrying {
            deadline: tokio::time::Instant::now(),
        },
        TurnEvent::RetryAnswered,
    ] {
        let model = TranscriptModel::new(&text_transcript(&["lost", "kept"]), answer("unexpected"));
        model.events.lock().insert(1, abandoned);
        let (sink, progress) = recording_sink();
        let probe = StopsDuringTheTurn {
            reads: AtomicUsize::new(0),
            after: 3,
        };
        let capture = CaptureLayer::workspace();
        let result = tracing::subscriber::with_default(
            tracing_subscriber::registry().with(capture.clone()),
            || {
                run_prompt_session(
                    &model,
                    &RecordingRuntime::new(0),
                    SessionInputs::new("go", limits(2, 4))
                        .with_cancellation(&probe)
                        .with_progress(progress),
                    &[],
                )
                .0
            },
        );
        assert!(matches!(result, Err(PromptError::Cancelled)));
        assert_eq!(sink.forwarded_chars(), [4, 4]);
        let answers = capture.events_where(
            "dekopon_agent::audit",
            &[("audit.event", "agent.model.answer")],
        );
        assert_eq!(answers.len(), 1, "{answers:?}");
        assert_eq!(answers[0].field("answer"), Some("kept"));
    }
}

#[test]
fn every_streamed_fragment_reaches_the_surface_with_its_running_character_count() {
    let model = TranscriptModel::new(
        &text_transcript(&["Hel", "lo there"]),
        answer("Hello there"),
    );
    let runtime = RecordingRuntime::new(0);
    let (sink, progress) = recording_sink();

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("go", limits(2, 4)).with_progress(progress),
        &[],
    )
    .0
    .expect("a streamed turn answers like any other");

    assert_eq!(outcome.answer, "Hello there");
    assert_eq!(
        sink.labels(),
        vec![
            "model-turn 1/2",
            "text-delta 1 \"Hel\" 3",
            "text-delta 1 \"lo there\" 11",
            "answered 1 calls=0",
            "finished Answered turns=1 calls=0",
        ],
        "each fragment as it arrived, with the turn's running count"
    );
}

#[test]
fn fragments_stop_at_the_bound_but_the_live_tail_can_follow_the_turn() {
    let half = STREAMED_TEXT_BOUND_BYTES / 2;
    let fragment = "x".repeat(half);
    let model = TranscriptModel::new(
        &text_transcript(&[&fragment, &fragment, &fragment, "end"]),
        answer("delivered whole"),
    );
    let runtime = RecordingRuntime::new(0);
    let (sink, progress) = recording_sink();

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("go", limits(2, 4)).with_progress(progress),
        &[],
    )
    .0
    .expect("passing the bound is not a failure");

    assert_eq!(
        sink.forwarded_chars(),
        vec![half, half * 2],
        "the fragment that would carry the text past the bound is not forwarded"
    );
    assert_eq!(
        *sink.overflow.lock(),
        [(1, half, half * 3), (1, 3, half * 3 + 3)]
    );
    assert_eq!(
        outcome.answer, "delivered whole",
        "the answer is the turn's, not what the surface was shown"
    );
}

#[test]
fn a_session_that_runs_out_of_turns_reports_the_budget_it_spent() {
    let model = ScriptedModel::new([script_call("call-1", "echo one")]);
    let runtime = RecordingRuntime::new(1);
    let (sink, progress) = recording_sink();

    let error = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("go", limits(1, 4)).with_progress(progress),
        &[],
    )
    .0
    .expect_err("one turn that asks for a tool cannot answer");

    assert!(
        matches!(error, PromptError::MaxSteps { maximum: 1 }),
        "{error}"
    );
    assert_eq!(
        sink.labels(),
        vec![
            "model-turn 1/1",
            "answered 1 calls=1",
            "step-started None Some(\"echo one\")",
            "step-finished finished",
            "model-turn 1/1",
            "failed StepBudget",
        ]
    );
}

#[test]
fn a_zero_step_session_still_tells_a_waiting_surface_that_it_ended() {
    let model = ScriptedModel::new([answer("unreachable")]);
    let runtime = RecordingRuntime::new(0);
    let (sink, progress) = recording_sink();

    let error = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("go", limits(0, 4)).with_progress(progress),
        &[],
    )
    .0
    .expect_err("a zero-step session is refused");

    assert!(matches!(error, PromptError::ZeroSteps), "{error}");
    assert_eq!(sink.labels(), vec!["failed Internal"]);
}

#[test]
fn a_declined_continuation_finishes_with_nothing_to_deliver() {
    let model = ScriptedModel::new([decline(json!({}))]);
    let runtime = RecordingRuntime::new(0);
    let (sink, progress) = recording_sink();

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("go", limits(2, 4))
            .with_optional_reply()
            .with_progress(progress),
        &[],
    )
    .0
    .expect("a decline is a completed session");

    assert_eq!(outcome.disposition, ReplyDisposition::Suppress);
    assert_eq!(
        sink.labels(),
        vec![
            "model-turn 1/2",
            "answered 1 calls=1",
            "finished Declined turns=1 calls=1",
        ]
    );
}

#[test]
fn each_shell_call_is_one_step_with_its_words_and_its_end() {
    let long = "word ".repeat(30);
    let calls = [
        (
            json!({"doing": "Reading the <pull> request", "command": "a"}),
            0,
        ),
        (json!({"doing": long, "command": "b"}), 1),
        (json!({"doing": 7, "command": "c"}), 126),
        (json!({"command": "d"}), 124),
    ];
    struct Exits(Mutex<VecDeque<u8>>);
    impl ScriptRuntime for Exits {
        fn run_script(&self, _: &str, _participant: Option<&str>) -> ScriptOutcome {
            ScriptOutcome {
                exit_code: self.0.lock().pop_front().unwrap().into(),
                ..RecordingRuntime::new(0).run_script("", None)
            }
        }
        fn capability_calls_used(&self) -> u32 {
            0
        }
    }
    for offered in [true, false] {
        let model = ScriptedModel::new(
            calls
                .iter()
                .map(|(arguments, _)| tool_call("c", SCRIPT_TOOL_NAME, arguments.clone()))
                .chain([answer("done")]),
        );
        let runtime = Exits(Mutex::new(calls.iter().map(|(_, exit)| *exit).collect()));
        let (sink, progress) = recording_sink();
        let mut inputs = SessionInputs::new("go", limits(5, 8)).with_progress(progress);
        if offered {
            inputs = inputs.with_step_words();
        }
        run_prompt_session(&model, &runtime, inputs, &[]).0.unwrap();
        let steps: Vec<_> = sink
            .labels()
            .into_iter()
            .filter(|label| label.starts_with("step-"))
            .collect();
        let cut = format!("{}…", long[..100].trim_end());
        let words = [
            Some("Reading the pull request"),
            Some(cut.as_str()),
            None,
            None,
        ];
        let ends = ["finished", "finished", "refused", "timed-out"];
        let expected: Vec<_> = words
            .into_iter()
            .zip(["a", "b", "c", "d"])
            .zip(ends)
            .flat_map(|((words, command), end)| {
                [
                    format!(
                        "step-started {:?} {:?}",
                        words.filter(|_| offered),
                        Some(command)
                    ),
                    format!("step-finished {end}"),
                ]
            })
            .collect();
        assert_eq!(steps, expected);
    }
}
