use std::{collections::VecDeque, ops::ControlFlow, sync::Arc, time::Duration};

use dekopon_model::{
    TurnEvent,
    error::{InferenceError, ProtocolFailure},
    model::{
        AssistantTurn, ChatModel, CompletionOptions, ModelFunctionCall, ModelMessage, ModelTool,
        ModelToolCall, Spending,
    },
};
use dekopon_model_token_governor::{MeterKind, Refusal, Retry, Tokens};
use serde_json::json;

use super::{
    CancellationProbe, CapturedTurn, DECLINE_REPLY_TOOL_NAME, DeclineOffer, Item, Mutex,
    PromptError, PromptOutcome, QueuedSteers, RecordingRuntime, ReplyDisposition, SCRIPT_TOOL_NAME,
    SessionInputs, answer, decline, exchanges, limits, run_prompt_session, script_call,
};

use crate::prompt::Limit;

struct Request {
    messages: Vec<ModelMessage>,
    tools: Vec<ModelTool>,
    spending: CompletionOptions,
}

struct Model {
    results: Mutex<VecDeque<Result<AssistantTurn, InferenceError>>>,
    requests: Mutex<Vec<Request>>,
    arrives_during_last: Option<Arc<QueuedSteers>>,
}

impl Model {
    fn new(results: impl IntoIterator<Item = Result<AssistantTurn, InferenceError>>) -> Self {
        Self {
            results: Mutex::new(results.into_iter().collect()),
            requests: Mutex::default(),
            arrives_during_last: None,
        }
    }

    fn requests(&self) -> usize {
        self.requests.lock().len()
    }

    fn closing_note(&self) -> String {
        let requests = self.requests.lock();
        let last = requests.last().unwrap();
        last.messages.last().unwrap().content().unwrap().to_owned()
    }
}

impl ChatModel for Model {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        _: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.requests.lock().push(Request {
            messages: messages.to_vec(),
            tools: tools.to_vec(),
            spending: options.clone(),
        });
        let mut results = self.results.lock();
        let result = results.pop_front().expect("the loop stops asking");
        if results.is_empty()
            && let Some(steers) = &self.arrives_during_last
        {
            steers.push("one more thing");
        }
        result
    }
}

const ALLOWED: Duration = Duration::from_secs(265);

struct Clock<'a> {
    runtime: &'a RecordingRuntime,
    out_after: usize,
}

impl CancellationProbe for Clock<'_> {
    fn is_cancelled(&self) -> bool {
        false
    }

    fn out_of_time(&self) -> Option<Duration> {
        (self.runtime.scripts.lock().len() >= self.out_after).then_some(ALLOWED)
    }
}

fn refusal() -> Refusal {
    Refusal {
        owner: dekopon_model_token_governor::BudgetOwner::Agent("reviewer".parse().unwrap()),
        meter: MeterKind::Credit,
        limit: Tokens(100),
        remaining: 1,
        requested: Tokens(9),
        retry: Retry::After(std::time::Duration::from_secs(60)),
    }
}

fn refused() -> Result<AssistantTurn, InferenceError> {
    Err(InferenceError::OverBudget(refusal()))
}

fn failed() -> Result<AssistantTurn, InferenceError> {
    Err(ProtocolFailure::NoChoices.into())
}

fn work(id: &str) -> Result<AssistantTurn, InferenceError> {
    Ok(script_call(id, "echo look"))
}

fn run(
    model: &Model,
    runtime: &RecordingRuntime,
    inputs: SessionInputs<'_>,
) -> (Result<PromptOutcome, PromptError>, CapturedTurn) {
    let (result, captured) = run_prompt_session(model, runtime, inputs, &[]);
    (result, captured.unwrap())
}

#[test]
fn the_parents_own_cutoff_prevents_more_messages_to_a_helper() {
    let runtime = RecordingRuntime::new(1);
    let clock = Clock {
        runtime: &runtime,
        out_after: 1,
    };
    let model = Model::new([work("one"), Ok(answer("found it"))]);
    let notes = dekopon_concurrency::Mutex::new("test.notes", super::ScriptNotes::default());
    notes.lock().runs.update(dekopon_process::SubagentSummary {
        details: dekopon_process::SubagentDetails {
            id: "s7".into(),
            model: "reviewer".into(),
            task: "review".into(),
            remaining: None,
            unread: 0,
            unavailable: None,
        },
        run: 1,
        one_shot: None,
        report: Some(dekopon_process::SubagentReport::Interrupted(
            "timed out after 2 s".into(),
        )),
    });
    let (result, _) = run(
        &model,
        &runtime,
        SessionInputs::new("review", limits(8, 8))
            .with_script_notes(Some(&notes))
            .with_cancellation(&clock),
    );
    assert_eq!(
        result.unwrap().limit,
        Some(Limit::Time { allowed: ALLOWED })
    );
    let requests = model.requests.lock();
    let mut messages = requests[1]
        .messages
        .iter()
        .rev()
        .filter_map(ModelMessage::content);
    let closing = messages.next().unwrap();
    assert!(
        closing.contains("your time limit of 265 seconds")
            && closing.contains("no more commands will run"),
        "{closing}"
    );
    let result = messages.next().unwrap();
    assert!(result.ends_with("[s7 timed out after 2 s]"), "{result}");
    assert!(!result.contains("time limit"), "{result}");
}

#[test]
fn any_limit_reached_mid_job_makes_one_more_call_that_answers_with_the_findings() {
    for (results, max_steps, out_after, limit, said) in [
        (
            vec![work("one"), work("two"), refused(), Ok(answer("found it"))],
            8,
            usize::MAX,
            Limit::Tokens(refusal()),
            "your token budget",
        ),
        (
            vec![work("one"), work("two"), Ok(answer("found it"))],
            2,
            usize::MAX,
            Limit::Steps { maximum: 2 },
            "the limit of 2 steps",
        ),
        (
            vec![work("one"), work("two"), Ok(answer("found it"))],
            8,
            2,
            Limit::Time { allowed: ALLOWED },
            "your time limit of 265 seconds",
        ),
    ] {
        let model = Model::new(results);
        let runtime = RecordingRuntime::new(1);
        let clock = Clock {
            runtime: &runtime,
            out_after,
        };
        let (result, captured) = run(
            &model,
            &runtime,
            SessionInputs::new("review", limits(max_steps, 8)).with_cancellation(&clock),
        );
        let outcome = result.unwrap();
        assert_eq!(outcome.answer, "found it");
        assert_eq!(outcome.limit, Some(limit));
        assert_eq!(runtime.scripts.lock().len(), 2);
        assert!(matches!(captured.original.last(), Some(Item::Assistant(_))));

        let note = model.closing_note();
        assert!(
            note.contains(said)
                && note.contains("no more commands will run")
                && note.contains("Answer now with what you found and what you had not got to"),
            "{note}"
        );
        assert!(!note.contains(DECLINE_REPLY_TOOL_NAME), "{note}");
        let requests = model.requests.lock();
        let [.., before, closing] = requests.as_slice() else {
            panic!("the job made several calls")
        };
        assert_eq!(
            closing.tools, before.tools,
            "the cached prefix still counts"
        );
        assert!(closing.messages.starts_with(&before.messages));
        let results = closing.messages.iter().filter_map(ModelMessage::content);
        assert_eq!(
            results.filter(|text| text.contains("ran 9 bytes")).count(),
            2,
            "both results reach the last call"
        );
        assert_eq!(
            closing.spending,
            before.spending.clone().with_spending(Spending::PastLimit)
        );
        assert!(requests[..requests.len() - 1].iter().all(|request| {
            request.spending
                == request
                    .spending
                    .clone()
                    .with_spending(Spending::WithinBudget)
        }));
    }
}

#[test]
fn an_interrupted_failed_or_over_budget_request_still_exports_its_step() {
    for (response, reason) in [
        (Err(InferenceError::Cancelled), "cancelled"),
        (failed(), "protocol"),
        (refused(), "over-budget"),
    ] {
        let model = Model::new([response]);
        let (result, spans) = super::tool_traces::traced(1, || {
            run(
                &model,
                &RecordingRuntime::new(0),
                SessionInputs::new("go", limits(2, 4)),
            )
            .0
        });
        assert_eq!(result.unwrap_err().telemetry_kind(), reason);
        assert!(spans.statuses("tool.call").is_empty());
    }
}

#[test]
fn a_refused_first_call_is_not_followed_by_another() {
    let model = Model::new([refused()]);
    let (result, _) = run(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("review", limits(8, 8)),
    );
    assert!(matches!(
        result,
        Err(PromptError::Model(InferenceError::OverBudget(_)))
    ));
    assert_eq!(model.requests(), 1);
}

#[test]
fn a_session_already_out_of_time_still_gets_a_first_call() {
    let model = Model::new([Ok(answer("hello"))]);
    let runtime = RecordingRuntime::new(0);
    let clock = Clock {
        runtime: &runtime,
        out_after: 0,
    };
    let inputs = SessionInputs::new("review", limits(8, 8)).with_cancellation(&clock);
    let (result, _) = run(&model, &runtime, inputs);
    assert_eq!(result.unwrap().limit, None);
    assert_eq!(model.closing_note(), "review");
}

#[test]
fn a_command_in_the_last_reply_does_not_run_and_its_text_is_kept() {
    let asks = AssistantTurn::new(
        Some("half done".to_owned()),
        vec![ModelToolCall {
            id: "late".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: SCRIPT_TOOL_NAME.to_owned(),
                arguments: json!({"command": "echo more"}).to_string(),
            },
        }],
        None,
    );
    let model = Model::new([work("one"), refused(), Ok(asks)]);
    let runtime = RecordingRuntime::new(1);
    let (result, captured) = run(&model, &runtime, SessionInputs::new("review", limits(8, 8)));
    assert_eq!(result.unwrap().answer, "half done");
    assert_eq!(*runtime.scripts.lock(), ["echo look"]);
    assert_eq!(exchanges(&captured).len(), 1);
}

#[test]
fn a_last_call_that_brings_no_answer_ends_as_the_limit_without_another_call() {
    let endings: [fn() -> Result<AssistantTurn, InferenceError>; 4] =
        [failed, refused, || Ok(answer(" ")), || work("more")];
    for ending in endings {
        let model = Model::new([work("one"), refused(), ending()]);
        let runtime = RecordingRuntime::new(1);
        let (result, _) = run(&model, &runtime, SessionInputs::new("review", limits(8, 8)));
        assert!(matches!(result, Err(PromptError::OutOfTokens(_))));
        assert_eq!((model.requests(), runtime.scripts.lock().len()), (3, 1));

        let model = Model::new([work("one"), ending()]);
        let runtime = RecordingRuntime::new(1);
        let (result, _) = run(&model, &runtime, SessionInputs::new("review", limits(1, 8)));
        assert!(matches!(result, Err(PromptError::MaxSteps { maximum: 1 })));
        assert_eq!((model.requests(), runtime.scripts.lock().len()), (2, 1));

        let model = Model::new([work("one"), ending()]);
        let runtime = RecordingRuntime::new(1);
        let clock = Clock {
            runtime: &runtime,
            out_after: 1,
        };
        let inputs = SessionInputs::new("review", limits(8, 8)).with_cancellation(&clock);
        let (result, _) = run(&model, &runtime, inputs);
        assert!(matches!(
            result,
            Err(PromptError::OutOfTime { allowed: ALLOWED })
        ));
        assert_eq!((model.requests(), runtime.scripts.lock().len()), (2, 1));
    }
}

#[test]
fn a_session_without_a_closing_answer_stops_at_either_limit() {
    let model = Model::new([work("one"), refused()]);
    let inputs = SessionInputs::new("overheard", limits(8, 8)).without_closing_answer();
    let (result, _) = run(&model, &RecordingRuntime::new(1), inputs);
    assert!(matches!(result, Err(PromptError::OutOfTokens(_))));

    let model = Model::new([work("one")]);
    let inputs = SessionInputs::new("overheard", limits(1, 8)).without_closing_answer();
    let (result, _) = run(&model, &RecordingRuntime::new(1), inputs);
    assert!(matches!(result, Err(PromptError::MaxSteps { maximum: 1 })));
}

#[test]
fn a_quiet_check_may_still_decline_in_its_last_reply() {
    let model = Model::new([work("one"), refused(), Ok(decline(json!({})))]);
    let inputs = SessionInputs::new("check", limits(8, 8)).with_quiet_repeat();
    let (result, _) = run(&model, &RecordingRuntime::new(1), inputs);
    assert_eq!(result.unwrap().disposition, ReplyDisposition::Suppress);
    assert!(model.closing_note().contains(DECLINE_REPLY_TOOL_NAME));

    let model = Model::new([work("one"), refused(), Ok(decline(json!({"why": "x"})))]);
    let inputs = SessionInputs::new("check", limits(8, 8)).with_quiet_repeat();
    let (result, _) = run(&model, &RecordingRuntime::new(1), inputs);
    assert!(matches!(result, Err(PromptError::OutOfTokens(_))));
}

#[test]
fn a_malformed_last_decline_is_traced_with_what_was_wrong() {
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::layer::SubscriberExt as _;

    for (arguments, class) in [
        ("{", "invalid-json-arguments"),
        ("[]", "arguments-not-object"),
        (r#"{"why":"x"}"#, "decline-reply-arguments-not-empty"),
    ] {
        let mut malformed = decline(json!({}));
        malformed.tool_calls[0].function.arguments = arguments.to_owned();
        let model = Model::new([work("one"), refused(), Ok(malformed)]);
        let inputs = SessionInputs::new("check", limits(8, 8)).with_quiet_repeat();
        let capture = CaptureLayer::workspace();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        let (result, _) = tracing::subscriber::with_default(subscriber, || {
            run(&model, &RecordingRuntime::new(1), inputs)
        });
        assert!(matches!(result, Err(PromptError::OutOfTokens(_))));
        let rejected = capture.events_where(
            "dekopon_agent::audit",
            &[("audit.event", "agent.tool.rejected")],
        );
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].field("error.type"), Some(class));
    }
}

#[test]
fn a_last_step_decline_after_work_gets_one_more_chance_to_report_it() {
    let inputs = || SessionInputs::new("re-review", limits(2, 8)).with_optional_reply();
    let declines = || Ok(decline(json!({})));

    let model = Model::new([work("one"), declines(), Ok(answer("I ran it"))]);
    let (result, _) = run(&model, &RecordingRuntime::new(1), inputs());
    assert_eq!(result.unwrap().answer, "I ran it");

    for results in [
        vec![work("one"), declines(), declines()],
        vec![work("one"), declines(), failed()],
    ] {
        let model = Model::new(results);
        let (result, _) = run(&model, &RecordingRuntime::new(1), inputs());
        assert!(matches!(result, Err(PromptError::UnreportedCapabilityWork)));
    }

    let model = Model::new([work("one"), work("two"), declines()]);
    let (result, _) = run(&model, &RecordingRuntime::new(1), inputs());
    let error = result.unwrap_err();
    assert!(matches!(error, PromptError::MaxSteps { maximum: 2 }));
    assert_eq!(
        error.to_string(),
        "model did not produce a final answer within 2 steps"
    );
}

#[test]
fn a_required_reply_cannot_be_declined_in_the_last_call() {
    let model = Model::new([work("one"), refused(), Ok(decline(json!({})))]);
    let inputs =
        SessionInputs::new("review", limits(8, 8)).with_decline_offer(DeclineOffer::EveryTurn);
    let (result, _) = run(&model, &RecordingRuntime::new(1), inputs);
    assert!(matches!(result, Err(PromptError::OutOfTokens(_))));
}

#[test]
fn a_message_arriving_during_the_last_call_waits_for_its_own_turn() {
    let steers = Arc::<QueuedSteers>::default();
    let mut model = Model::new([work("one"), refused(), Ok(answer("found it"))]);
    model.arrives_during_last = Some(Arc::clone(&steers));
    let inputs = SessionInputs::new("review", limits(8, 8)).with_steering(steers.as_ref());
    let (result, _) = run(&model, &RecordingRuntime::new(1), inputs);
    assert_eq!(result.unwrap().answer, "found it");
    assert_eq!(model.requests(), 3);
    assert_eq!(steers.0.lock().len(), 1);
}
