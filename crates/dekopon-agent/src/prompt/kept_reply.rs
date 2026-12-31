use std::{collections::VecDeque, ops::ControlFlow, time::Duration};

use dekopon_model::{
    TurnEvent,
    error::{InferenceError, ProtocolFailure},
    model::{AssistantTurn, ChatModel, CompletionOptions, ModelMessage, ModelTool},
};
use serde_json::json;

use super::{
    ArrivalSource, CancellationProbe, CapturedTurn, DECLINE_REPLY_TOOL_NAME, DeclineOffer, Handoff,
    Item, Mutex, PromptError, PromptOutcome, REQUIRED_REPLY_RESULT, RecordingRuntime,
    ReplyDisposition, SCRIPT_TOOL_NAME, ScriptedModel, Seal, SessionInputs, Shown, answer, decline,
    exchanges, limits, run_prompt_session, script_call, tool_call,
};
use crate::prompt::{
    DROP_REPLY_TOOL_NAME, KEPT_REPLY, Limit, REPLY_DROPPED_RESULT, WITHHELD_QUESTION,
};

#[derive(Default)]
struct Chat {
    waiting: Mutex<Vec<Shown>>,
    empty_handoffs: Mutex<usize>,
    stopped: Mutex<bool>,
    out_of_time: Mutex<bool>,
}

impl ArrivalSource for Chat {
    fn take(&self) -> Vec<Shown> {
        std::mem::take(&mut *self.waiting.lock())
    }

    fn seal_or_take(&self) -> Handoff {
        let mut empty = self.empty_handoffs.lock();
        if *empty > 0 {
            *empty -= 1;
            return Handoff::Steers(Vec::new());
        }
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
        if *self.stopped.lock() {
            Seal::Stopped
        } else {
            Seal::Sealed {
                leftover: self.waiting.lock().len(),
            }
        }
    }
}

impl CancellationProbe for Chat {
    fn is_cancelled(&self) -> bool {
        *self.stopped.lock()
    }

    fn out_of_time(&self) -> Option<Duration> {
        self.out_of_time.lock().then_some(Duration::from_secs(9))
    }
}

enum During {
    Quiet,
    Says(Shown),
    Stop,
    TimeRunsOut(Shown),
}

fn says(text: &str) -> During {
    During::Says(Shown::expecting_reply(text.to_owned()))
}

struct Model<'a> {
    script: ScriptedModel,
    during: Mutex<VecDeque<During>>,
    chat: &'a Chat,
}

impl<'a> Model<'a> {
    fn new(chat: &'a Chat, steps: impl IntoIterator<Item = (AssistantTurn, During)>) -> Self {
        let (turns, during): (Vec<_>, VecDeque<_>) = steps.into_iter().unzip();
        Self {
            script: ScriptedModel::new(turns),
            during: Mutex::new(during),
            chat,
        }
    }

    fn requests(&self) -> usize {
        self.script.observed_messages.lock().len()
    }

    fn assert_last_results(&self, expected: &[ModelMessage]) {
        let requests = self.script.observed_messages.lock();
        let results = requests
            .last()
            .unwrap()
            .iter()
            .filter(|message| message.role() == "tool")
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(results, expected);
    }

    fn last_shown(&self) -> String {
        let requests = self.script.observed_messages.lock();
        let last = requests.last().unwrap().last().unwrap();
        last.content().unwrap().to_owned()
    }
}

impl ChatModel for Model<'_> {
    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let turn = self.script.complete(messages, tools, options, on_event);
        match self.during.lock().pop_front() {
            None | Some(During::Quiet) => {}
            Some(During::Says(shown)) => self.chat.waiting.lock().push(shown),
            Some(During::Stop) => *self.chat.stopped.lock() = true,
            Some(During::TimeRunsOut(shown)) => {
                self.chat.waiting.lock().push(shown);
                *self.chat.out_of_time.lock() = true;
            }
        }
        turn
    }
}

fn run<'a>(
    model: &Model<'a>,
    runtime: &RecordingRuntime,
    inputs: SessionInputs<'a>,
) -> (Result<PromptOutcome, PromptError>, CapturedTurn) {
    let inputs = inputs
        .with_steering(model.chat)
        .with_cancellation(model.chat);
    let (result, captured) = run_prompt_session(model, runtime, inputs, &[]);
    (result, captured.unwrap())
}

fn drop_reply(arguments: serde_json::Value) -> AssistantTurn {
    tool_call("drop", DROP_REPLY_TOOL_NAME, arguments)
}

fn beside(mut first: AssistantTurn, second: AssistantTurn) -> AssistantTurn {
    first.tool_calls.extend(second.tool_calls);
    first
}

fn empty() -> AssistantTurn {
    AssistantTurn::new(None, Vec::new(), None)
}

#[test]
fn every_answer_held_back_by_a_message_goes_out_once_and_in_order() {
    let chat = Chat::default();
    let model = Model::new(
        &chat,
        [
            (answer("the report"), says("minutes in a week?")),
            (answer("10,080"), says("capital of Australia?")),
            (answer("Canberra"), During::Quiet),
        ],
    );
    let (result, captured) = run(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("report", limits(8, 8)),
    );
    let outcome = result.unwrap();
    assert_eq!(outcome.answer, "the report\n\n10,080\n\nCanberra");
    assert_eq!(outcome.disposition, ReplyDisposition::Send);
    assert_eq!(
        model.last_shown(),
        format!("capital of Australia?\n\n{KEPT_REPLY}")
    );
    let recorded: Vec<_> = captured
        .original
        .iter()
        .filter_map(|item| match item {
            Item::Assistant(text) => Some(text.text()),
            Item::Instruction(_)
            | Item::Quote(_)
            | Item::User(_)
            | Item::Steer(_)
            | Item::Reasoning(_)
            | Item::Exchange(_)
            | Item::Asset(_)
            | Item::Step => None,
        })
        .collect();
    assert_eq!(recorded, ["the report", "10,080", "Canberra"]);
    let offered = model.script.observed_tools.lock();
    assert!(
        offered[0]
            .iter()
            .any(|tool| tool.name == DROP_REPLY_TOOL_NAME)
    );
    assert!(offered.iter().all(|tools| *tools == offered[0]));
}

#[test]
fn only_a_session_that_can_receive_a_message_offers_the_drop() {
    let model = ScriptedModel::new([answer("done")]);
    let inputs = SessionInputs::new("report", limits(2, 8));
    let (result, _) = run_prompt_session(&model, &RecordingRuntime::new(0), inputs, &[]);
    assert_eq!(result.unwrap().answer, "done");
    assert!(
        model.observed_tools.lock()[0]
            .iter()
            .all(|tool| tool.name != DROP_REPLY_TOOL_NAME)
    );
}

#[test]
fn a_dropped_reply_is_not_sent_whether_the_drop_comes_alone_or_beside_a_command() {
    for (step, scripts) in [
        (drop_reply(json!({})), 0),
        (
            beside(
                drop_reply(json!({})),
                script_call("work", "echo other repo"),
            ),
            1,
        ),
        (
            beside(
                script_call("work", "echo other repo"),
                drop_reply(json!({})),
            ),
            1,
        ),
    ] {
        let chat = Chat::default();
        let model = Model::new(
            &chat,
            [
                (answer("first"), says("and this?")),
                (answer("second"), says("wrong repo, I meant the other one")),
                (step, During::Quiet),
                (answer("the right report"), During::Quiet),
            ],
        );
        let runtime = RecordingRuntime::new(1);
        let (result, captured) = run(&model, &runtime, SessionInputs::new("report", limits(8, 8)));
        assert_eq!(result.unwrap().answer, "the right report");
        assert_eq!(runtime.scripts.lock().len(), scripts);
        let told = exchanges(&captured)
            .iter()
            .filter(|exchange| exchange.result.text.text() == REPLY_DROPPED_RESULT)
            .count();
        assert_eq!(told, 1, "the next turn reads that they weren't sent");
    }
}

#[test]
fn a_drop_with_nothing_kept_changes_nothing_and_a_malformed_one_keeps_the_reply() {
    let chat = Chat::default();
    let model = Model::new(
        &chat,
        [
            (drop_reply(json!({})), During::Quiet),
            (answer("the report"), says("thanks")),
            (drop_reply(json!({"why": "x"})), During::Quiet),
            (answer("Welcome."), During::Quiet),
        ],
    );
    let (result, _) = run(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("report", limits(8, 8)),
    );
    assert_eq!(result.unwrap().answer, "the report\n\nWelcome.");
    let told = super::last_tool_results(&model.script);
    let [nothing, malformed] = told.as_slice() else {
        panic!("two drops were answered: {told:?}")
    };
    assert_eq!(nothing, "Nothing is waiting to be sent.");
    assert!(malformed.contains("empty object"), "{malformed}");
}

#[test]
fn after_a_kept_reply_an_empty_answer_or_a_decline_sends_it_alone() {
    for ending in [empty(), answer(" \n"), decline(json!({}))] {
        for inputs in [
            SessionInputs::new("report", limits(8, 8)),
            SessionInputs::new("report", limits(8, 8)).with_optional_reply(),
            SessionInputs::new("report", limits(8, 8)).with_subagent_question(),
        ] {
            let chat = Chat::default();
            let model = Model::new(
                &chat,
                [
                    (script_call("work", "echo look"), During::Quiet),
                    (answer("the report"), says("nice weather")),
                    (ending.clone(), During::Quiet),
                ],
            );
            let inputs = inputs.with_decline_offer(DeclineOffer::EveryTurn);
            let (result, _) = run(&model, &RecordingRuntime::new(1), inputs);
            let outcome = result.unwrap();
            assert_eq!(outcome.answer, "the report");
            assert_eq!(outcome.disposition, ReplyDisposition::Send);
            assert_eq!(outcome.limit, None);
        }
    }
}

#[test]
fn a_request_read_after_the_kept_reply_can_not_be_declined() {
    let tagged = |text: &str| During::Says(Shown::requiring_answer(text.to_owned()));
    let chat = Chat::default();
    let model = Model::new(
        &chat,
        [
            (answer("the report"), tagged("which one?")),
            (decline(json!({})), During::Quiet),
            (answer("The first."), says("ha")),
            (decline(json!({})), During::Quiet),
        ],
    );
    let inputs =
        SessionInputs::new("report", limits(8, 8)).with_decline_offer(DeclineOffer::EveryTurn);
    let (result, _) = run(&model, &RecordingRuntime::new(0), inputs);
    assert_eq!(result.unwrap().answer, "the report\n\nThe first.");
    assert_eq!(
        super::last_tool_results(&model.script),
        [REQUIRED_REPLY_RESULT]
    );
}

#[test]
fn a_drop_beside_a_decline_takes_effect_even_when_the_decline_is_refused() {
    let both = |arguments| beside(decline(arguments), drop_reply(json!({})));
    let steps = |ending| {
        [
            (answer("the report"), says("never mind")),
            (ending, During::Quiet),
            (answer("Fine."), During::Quiet),
        ]
    };

    let chat = Chat::default();
    let model = Model::new(&chat, steps(both(json!({}))));
    let inputs = SessionInputs::new("report", limits(8, 8)).with_optional_reply();
    let (result, captured) = run(&model, &RecordingRuntime::new(0), inputs);
    let outcome = result.unwrap();
    assert_eq!(outcome.disposition, ReplyDisposition::Suppress);
    assert_eq!((outcome.answer.as_str(), model.requests()), ("", 2));
    assert_eq!(
        exchanges(&captured)[0].result.text.text(),
        REPLY_DROPPED_RESULT
    );

    for (arguments, refusal) in [
        (
            json!({}),
            "This turn requires a reply. The remaining calls in this batch were skipped.",
        ),
        (
            json!({"why": "x"}),
            r#"model arguments for tool "decline_chat_reply" must be an empty object. The remaining calls in this batch were skipped."#,
        ),
    ] {
        let chat = Chat::default();
        let model = Model::new(&chat, steps(both(arguments)));
        let inputs =
            SessionInputs::new("report", limits(8, 8)).with_decline_offer(DeclineOffer::EveryTurn);
        let (result, _) = run(&model, &RecordingRuntime::new(0), inputs);
        let outcome = result.unwrap();
        assert_eq!(outcome.disposition, ReplyDisposition::Send);
        assert_eq!(outcome.answer, "Fine.");
        model.assert_last_results(&[
            ModelMessage::tool("drop", REPLY_DROPPED_RESULT),
            ModelMessage::tool("decline-call", refusal),
        ]);
    }
}

#[test]
fn dropping_a_report_still_requires_an_optional_reply_after_work() {
    for inputs in [
        SessionInputs::new("report", limits(8, 8)).with_optional_reply(),
        SessionInputs::new("report", limits(8, 8)).with_optional_reply_for_another(),
    ] {
        let chat = Chat::default();
        let model = Model::new(
            &chat,
            [
                (script_call("work", "echo done"), During::Quiet),
                (answer("the report"), says("never mind")),
                (
                    beside(drop_reply(json!({})), decline(json!({}))),
                    During::Quiet,
                ),
                (answer("Already done."), During::Quiet),
            ],
        );
        let (result, _) = run(&model, &RecordingRuntime::new(1), inputs);
        assert_eq!(result.unwrap().answer, "Already done.");
        model.assert_last_results(&[
            ModelMessage::tool("work", "ran 9 bytes\n[exit code: 0]"),
            ModelMessage::tool("drop", REPLY_DROPPED_RESULT),
            ModelMessage::tool(
                "decline-call",
                "Not declined: an earlier call this turn changed something, or may have, so reply with what happened. The remaining calls in this batch were skipped.",
            ),
        ]);
    }
}

#[test]
fn an_empty_drop_runs_but_a_subagent_answer_beside_a_decline_is_skipped() {
    let chat = Chat::default();
    let batch = beside(
        beside(
            script_call("send", "dekopon agent message s1 'blue'"),
            decline(json!({})),
        ),
        drop_reply(json!({})),
    );
    let model = Model::new(
        &chat,
        [
            (batch, During::Quiet),
            (answer("Which color?"), During::Quiet),
        ],
    );
    let inputs = SessionInputs::new("which color?", limits(8, 8)).with_subagent_question();
    let runtime = RecordingRuntime::new(1);
    let (result, _) = run(&model, &runtime, inputs);
    assert_eq!(result.unwrap().answer, "Which color?");
    assert!(runtime.scripts.lock().is_empty());
    let refusal = "Not declined. The remaining calls in this batch were skipped. Run them first, then call decline_chat_reply on its own.";
    model.assert_last_results(&[
        ModelMessage::tool("drop", "Nothing is waiting to be sent."),
        ModelMessage::tool("send", refusal),
        ModelMessage::tool("decline-call", refusal),
    ]);
}

#[test]
fn a_valid_drop_runs_even_with_nothing_held_beside_a_malformed_drop_and_a_decline() {
    let chat = Chat::default();
    let bad = tool_call("bad", DROP_REPLY_TOOL_NAME, json!({"why": "x"}));
    let batch = beside(beside(bad, decline(json!({}))), drop_reply(json!({})));
    let model = Model::new(
        &chat,
        [(batch, During::Quiet), (answer("Fine."), During::Quiet)],
    );
    let inputs = SessionInputs::new("report", limits(8, 8)).with_optional_reply();
    let (result, _) = run(&model, &RecordingRuntime::new(0), inputs);
    assert_eq!(result.unwrap().answer, "Fine.");
    let refusal = r#"model arguments for tool "drop_unsent_reply" must be an empty object. The remaining calls in this batch were skipped."#;
    model.assert_last_results(&[
        ModelMessage::tool("drop", "Nothing is waiting to be sent."),
        ModelMessage::tool("bad", refusal),
        ModelMessage::tool("decline-call", refusal),
    ]);
}

#[test]
fn a_malformed_drop_beside_a_decline_ends_nothing() {
    let chat = Chat::default();
    let model = Model::new(
        &chat,
        [
            (answer("the report"), says("never mind")),
            (
                beside(decline(json!({})), drop_reply(json!({"why": "x"}))),
                During::Quiet,
            ),
            (answer("Fine."), During::Quiet),
        ],
    );
    let inputs = SessionInputs::new("report", limits(8, 8)).with_optional_reply();
    let (result, _) = run(&model, &RecordingRuntime::new(0), inputs);
    assert_eq!(result.unwrap().answer, "the report\n\nFine.");
    let refusal = r#"model arguments for tool "drop_unsent_reply" must be an empty object. No calls in this batch ran."#;
    model.assert_last_results(&[
        ModelMessage::tool("decline-call", refusal),
        ModelMessage::tool("drop", refusal),
    ]);
}

#[test]
fn a_stop_after_a_reply_was_kept_sends_nothing() {
    for ending in [
        answer("10,080"),
        empty(),
        decline(json!({})),
        script_call("work", "echo"),
    ] {
        let chat = Chat::default();
        let model = Model::new(
            &chat,
            [
                (answer("the report"), says("minutes in a week?")),
                (ending, During::Stop),
            ],
        );
        let inputs = SessionInputs::new("report", limits(8, 8)).with_optional_reply();
        let (result, _) = run(&model, &RecordingRuntime::new(0), inputs);
        assert!(matches!(result, Err(PromptError::Cancelled)));
    }
}

#[test]
fn a_model_call_that_fails_after_a_kept_reply_fails_the_turn() {
    let chat = Chat::default();
    let model = Model::new(&chat, [(answer("the report"), says("and this?"))]);
    let (result, _) = run(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("report", limits(8, 8)),
    );
    assert!(matches!(
        result,
        Err(PromptError::Model(InferenceError::Protocol(
            ProtocolFailure::NoChoices
        )))
    ));
}

#[test]
fn resuming_after_a_failed_follow_up_delivers_the_kept_reply_once() {
    let chat = Chat::default();
    let mut checkpoint = None;
    let mut attempt = |prompt, steps| {
        let model = Model::new(&chat, steps);
        let inputs = SessionInputs::new(prompt, limits(8, 8)).with_checkpoint(&mut checkpoint);
        run(&model, &RecordingRuntime::new(0), inputs).0
    };
    assert!(matches!(
        attempt("report", [(answer("the report"), says("and this?"))]),
        Err(PromptError::Model(InferenceError::Protocol(
            ProtocolFailure::NoChoices
        )))
    ));
    let next = attempt("continue", [(answer("the detail"), During::Quiet)]).unwrap();
    assert_eq!(next.answer, "the report\n\nthe detail");
    let last = attempt("another", [(answer("done"), During::Quiet)]).unwrap();
    assert_eq!(last.answer, "done");
}

#[test]
fn an_empty_answer_is_not_kept_and_its_message_carries_no_note() {
    let chat = Chat::default();
    let model = Model::new(
        &chat,
        [
            (empty(), says("still there?")),
            (answer("Yes."), During::Quiet),
        ],
    );
    let (result, _) = run(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("report", limits(8, 8)),
    );
    assert_eq!(result.unwrap().answer, "Yes.");
    assert_eq!(model.last_shown(), "still there?");
}

#[test]
fn an_arrival_with_nothing_to_show_does_not_hold_the_answer_back() {
    let chat = Chat::default();
    *chat.empty_handoffs.lock() = 2;
    let model = Model::new(&chat, [(answer("the report"), During::Quiet)]);
    let (result, _) = run(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("report", limits(8, 8)),
    );
    assert_eq!(result.unwrap().answer, "the report");
    assert_eq!(model.requests(), 1);
}

#[test]
fn a_limit_reached_after_a_kept_reply_still_sends_it_with_the_limit() {
    let late_drop = beside(
        drop_reply(json!({})),
        tool_call("late", SCRIPT_TOOL_NAME, json!({"command": "echo"})),
    );
    for (ending, sent) in [
        (answer("10,080"), "the report\n\n10,080"),
        (empty(), "the report"),
        (decline(json!({})), "the report"),
        (late_drop, "the report"),
    ] {
        let chat = Chat::default();
        let late = Shown::expecting_reply("minutes in a week?".to_owned());
        let model = Model::new(
            &chat,
            [
                (answer("the report"), During::TimeRunsOut(late)),
                (ending, During::Quiet),
            ],
        );
        let inputs =
            SessionInputs::new("report", limits(8, 8)).with_decline_offer(DeclineOffer::EveryTurn);
        let (result, _) = run(&model, &RecordingRuntime::new(0), inputs);
        let outcome = result.unwrap();
        assert_eq!(outcome.answer, sent);
        assert!(matches!(outcome.limit, Some(Limit::Time { .. })));
        assert!(model.last_shown().contains(DECLINE_REPLY_TOOL_NAME));
    }
}

#[test]
fn a_question_is_refused_while_a_reply_waits_and_a_held_back_one_is_taken_back() {
    let ask = || script_call("ask", "ask 'Which output?' Text JSON");
    let runtime = super::chat_actions::runtime();
    let chat = Chat::default();
    let model = Model::new(
        &chat,
        [
            (answer("the report"), says("export it")),
            (ask(), During::Quiet),
            (answer("Text or JSON?"), During::Quiet),
        ],
    );
    let inputs = SessionInputs::new("report", limits(8, 8)).with_steering(&chat);
    let (outcome, spans) = super::tool_traces::traced(3, || {
        run_prompt_session(&model, &runtime, inputs, &[]).0.unwrap()
    });
    let asking = spans.find("prompt.step", &[("step.number", "2")]).unwrap();
    let ask_span = spans
        .find("tool.call", &[("gen_ai.tool.call.id", "ask")])
        .unwrap();
    assert_eq!(ask_span.parent_span_id, asking.span_context.span_id());
    assert!(ask_span.end_time <= asking.end_time);
    assert_eq!(outcome.answer, "the report\n\nText or JSON?");
    assert_eq!(
        model.last_shown(),
        "[gateway: ask refused. Your earlier reply is still waiting to be sent. Write the question in your reply.]"
    );
    assert!(runtime.invoker.questions.take().is_none());

    let runtime = super::chat_actions::runtime();
    let chat = Chat::default();
    let model = Model::new(
        &chat,
        [
            (ask(), says("JSON, please")),
            (answer("Exported."), During::Quiet),
        ],
    );
    let inputs = SessionInputs::new("export", limits(8, 8)).with_steering(&chat);
    let outcome = run_prompt_session(&model, &runtime, inputs, &[]).0.unwrap();
    assert_eq!(outcome.answer, "Exported.");
    assert_eq!(
        model.last_shown(),
        format!("JSON, please\n\n{WITHHELD_QUESTION}")
    );
    assert!(runtime.invoker.questions.take().is_none());

    let chat = Chat::default();
    let model = Model::new(
        &chat,
        [
            (answer("the report"), says("drop it and ask me")),
            (beside(ask(), drop_reply(json!({}))), During::Quiet),
        ],
    );
    let inputs = SessionInputs::new("report", limits(8, 8)).with_steering(&chat);
    let outcome = run_prompt_session(&model, &runtime, inputs, &[]).0.unwrap();
    assert_eq!(outcome.answer, "Which output?\nText / JSON");
}
