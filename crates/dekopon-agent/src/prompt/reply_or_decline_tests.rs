use dekopon_model::model::{AssistantTurn, ModelFunctionCall, ModelMessage, ModelToolCall};
use parking_lot::Mutex;
use serde_json::json;

use super::{
    ArrivalSource, CancellationProbe, DECLINE_AFTER_WORK_RESULT, DECLINE_BESIDE_ANSWER_RESULT,
    DECLINE_REPLY_TOOL_NAME, DeclineOffer, Handoff, Item, OPTIONAL_REPLY_INSTRUCTION, PromptError,
    REQUIRED_REPLY_RESULT, RecordingRuntime, ReplyDisposition, SCRIPT_TOOL_NAME, ScriptedModel,
    Seal, SessionInputs, Shown, answer, assert_unanswered, decline, decline_call,
    last_tool_results, limits, mounted_skill, run_prompt, run_prompt_session, script_call,
};

#[test]
fn an_optional_thread_continuation_can_decline_without_an_answer() {
    let model = ScriptedModel::new([decline(json!({}))]);
    let runtime = RecordingRuntime::new(0);
    let (result, captured) = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("OK, thanks", limits(2, 4)).with_optional_reply(),
        &[],
    );
    let outcome = result.expect("declining an optional continuation succeeds");

    assert_eq!(outcome.disposition, ReplyDisposition::Suppress);
    assert!(outcome.answer.is_empty());
    assert_eq!(outcome.model_steps, 1);
    assert!(runtime.scripts.lock().is_empty());
    assert_unanswered(
        &captured.expect("a declined session is captured"),
        "OK, thanks",
    );

    let tools = model.observed_tools.lock();
    assert_eq!(
        tools[0].last().map(|tool| tool.name.as_str()),
        Some(DECLINE_REPLY_TOOL_NAME)
    );
    drop(tools);
    assert!(
        model
            .first_roles()
            .iter()
            .any(|(role, content)| role == &"system" && content.contains(DECLINE_REPLY_TOOL_NAME)),
        "the model is explicitly told that silence is available"
    );
}

#[test]
fn required_replies_are_not_offered_the_decline_tool_or_instruction() {
    let model = ScriptedModel::new([answer("You are welcome.")]);
    let runtime = RecordingRuntime::new(0);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("thanks", limits(2, 4)),
        &[],
    )
    .0
    .expect("an ordinary prompt answers");

    assert_eq!(outcome.disposition, ReplyDisposition::Send);
    let tools = model.observed_tools.lock();
    assert!(
        tools[0]
            .iter()
            .all(|tool| tool.name != DECLINE_REPLY_TOOL_NAME)
    );
    assert!(
        model
            .first_roles()
            .iter()
            .all(|(_, content)| !content.contains("decline_chat_reply"))
    );
}

#[test]
fn reply_modes_share_the_tools_and_the_prefix_before_history() {
    let (_root, skill) = mounted_skill();
    let skills = vec![skill];
    let notice =
        super::MemoryNotice::new(&[super::MemoryFact::GrantBoundary], None).expect("notice");
    let prior = [
        ModelMessage::user("earlier ask"),
        super::assistant_message(&answer("earlier answer")),
    ];
    let base = || {
        SessionInputs::new("now", limits(1, 1))
            .with_system(Some("rules"))
            .with_skills(&skills)
            .with_memory_notice(Some(&notice))
            .with_decline_offer(DeclineOffer::EveryTurn)
    };
    let requests = [
        base(),
        base().with_optional_reply(),
        base().with_optional_reply_for_another(),
        base().with_quiet_follow(),
        base().with_quiet_digest(),
        base().with_quiet_repeat(),
        base().with_subagent_question(),
    ]
    .map(|inputs| {
        let model = ScriptedModel::new([answer("ok")]);
        run_prompt_session(&model, &RecordingRuntime::new(0), inputs, &prior)
            .0
            .expect("answered");
        let options = model.observed_options.lock()[0].clone();
        let tools = model.observed_tools.lock()[0].clone();
        (
            tools,
            model.first_request(),
            options.stable_system(),
            options.stable_prefix(),
        )
    });
    let history_end = 3 + prior.len();
    let (tools, required, stable_system, stable_prefix) = &requests[0];
    assert!(
        tools
            .iter()
            .any(|tool| tool.name == DECLINE_REPLY_TOOL_NAME)
    );
    assert_eq!(*stable_system, Some(2));
    assert_eq!(*stable_prefix, Some(history_end));
    assert_eq!(required.len(), history_end + 1);
    assert_eq!(required[history_end].role(), "user");
    for (other_tools, request, other_system, other_prefix) in &requests[1..] {
        assert_eq!(other_tools, tools);
        assert_eq!(request[..history_end], required[..history_end]);
        assert_eq!((other_system, other_prefix), (stable_system, stable_prefix));
        assert_eq!(request.len(), history_end + 2);
        assert_eq!(request[history_end].role(), "system");
        assert!(
            request[history_end]
                .content()
                .is_some_and(|text| text.contains(DECLINE_REPLY_TOOL_NAME))
        );
        assert_eq!(request[history_end + 1], required[history_end]);
    }

    let model = ScriptedModel::new([answer("ok")]);
    run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("now", limits(1, 1)).with_optional_reply(),
        &prior,
    )
    .0
    .expect("answered");
    assert_eq!(
        model.first_roles()[prior.len()],
        ("system", OPTIONAL_REPLY_INSTRUCTION.to_owned())
    );
}

#[test]
fn a_required_turn_cannot_decline_and_replies() {
    let decline_beside_work = AssistantTurn::new(
        None,
        vec![
            decline_call("decline-call", json!({})),
            ModelToolCall {
                id: "script-call".into(),
                kind: "function".to_owned(),
                function: ModelFunctionCall {
                    name: SCRIPT_TOOL_NAME.to_owned(),
                    arguments: json!({ "command": "echo should-not-run"}).to_string(),
                },
            },
        ],
        None,
    );
    for (turns, runs, reply) in [
        (
            vec![decline_beside_work, answer("Here is the reply.")],
            0,
            Some("Here is the reply."),
        ),
        (
            vec![script_call("work", "echo did-work"), decline(json!({}))],
            1,
            None,
        ),
    ] {
        let model = ScriptedModel::new(turns);
        let runtime = RecordingRuntime::new(1);
        let result = run_prompt_session(
            &model,
            &runtime,
            SessionInputs::new("thanks", limits(2, 4)).with_decline_offer(DeclineOffer::EveryTurn),
            &[],
        )
        .0;
        assert_eq!(runtime.scripts.lock().len(), runs);
        match reply {
            Some(reply) => {
                let outcome = result.expect("a refused decline leaves the turn to reply");
                assert_eq!(outcome.disposition, ReplyDisposition::Send);
                assert_eq!(outcome.answer, reply);
                assert_eq!(model.tool_messages(), [REQUIRED_REPLY_RESULT; 2]);
            }
            None => assert!(matches!(result, Err(PromptError::UnreportedCapabilityWork))),
        }
    }
}

#[test]
fn a_decline_requested_alongside_work_runs_nothing() {
    let model = ScriptedModel::new([AssistantTurn::new(
        None,
        vec![
            decline_call("decline-call", json!({})),
            ModelToolCall {
                id: "script-call".into(),
                kind: "function".to_owned(),
                function: ModelFunctionCall {
                    name: SCRIPT_TOOL_NAME.to_owned(),
                    arguments: json!({ "command": "echo should-not-run"}).to_string(),
                },
            },
        ],
        None,
    )]);
    let runtime = RecordingRuntime::new(1);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("conversation moved on", limits(2, 4)).with_optional_reply(),
        &[],
    )
    .0
    .expect("the no-reply decision is terminal");

    assert_eq!(outcome.disposition, ReplyDisposition::Suppress);
    assert!(runtime.scripts.lock().is_empty());
    assert_eq!(outcome.capability_invocations, 0);
    let tools = model.observed_tools.lock();
    assert!(
        tools[0]
            .iter()
            .any(|tool| tool.name == DECLINE_REPLY_TOOL_NAME)
    );
}

#[test]
fn a_turn_a_subagents_question_starts_may_end_quietly_after_answering() {
    let mut beside = script_call("beside", "dekopon agent message s1 'r-7313'");
    beside
        .tool_calls
        .push(decline_call("decline-call", json!({})));
    for (ending, posted) in [
        (decline(json!({})), None),
        (AssistantTurn::new(None, Vec::new(), None), None),
        (answer("It asks who signs."), Some("It asks who signs.")),
    ] {
        let model = ScriptedModel::new([
            beside.clone(),
            script_call("script-call", "dekopon agent message s1 'r-7313'"),
            ending,
        ]);
        let runtime = RecordingRuntime::new(1);
        let outcome = run_prompt_session(
            &model,
            &runtime,
            SessionInputs::new("which release?", limits(4, 4)).with_subagent_question(),
            &[],
        )
        .0
        .expect("the question's turn ends");
        assert_eq!(runtime.scripts.lock().len(), 1);
        assert_eq!(
            model.tool_messages()[..2],
            [DECLINE_BESIDE_ANSWER_RESULT; 2]
        );
        assert_eq!(outcome.answer, posted.unwrap_or_default());
        assert_eq!(
            outcome.disposition,
            match posted {
                Some(_) => ReplyDisposition::Send,
                None => ReplyDisposition::Suppress,
            }
        );
    }
}

#[test]
fn a_request_that_joins_an_optional_turn_must_be_answered_and_ends_its_leave_to_stay_silent() {
    struct InTime;
    impl CancellationProbe for InTime {
        fn is_cancelled(&self) -> bool {
            false
        }
    }
    struct OutOfTime;
    impl CancellationProbe for OutOfTime {
        fn is_cancelled(&self) -> bool {
            false
        }

        fn out_of_time(&self) -> Option<super::Duration> {
            Some(super::Duration::from_secs(1))
        }
    }
    struct Arriving {
        opening: Mutex<Vec<Shown>>,
        sealing: Mutex<Vec<Shown>>,
    }
    impl ArrivalSource for Arriving {
        fn take(&self) -> Vec<Shown> {
            std::mem::take(&mut *self.opening.lock())
        }

        fn seal_or_take(&self) -> Handoff {
            let arrived = std::mem::take(&mut *self.sealing.lock());
            if arrived.is_empty() {
                Handoff::Sealed(self.seal())
            } else {
                Handoff::Steers(arrived)
            }
        }

        fn begin_last_call(&self) -> Vec<Shown> {
            Vec::new()
        }

        fn seal(&self) -> Seal {
            Seal::Sealed { leftover: 0 }
        }
    }
    let tag = || vec![Shown::requiring_answer("which one?".to_owned())];
    let own = || vec![Shown::expecting_reply("never mind".to_owned())];
    let memory =
        || super::MemoryNotice::new(&[super::MemoryFact::ThreadWithoutMemory(None)], None).unwrap();
    let no = || decline(json!({}));
    let done = || answer("The first one.");
    let noted = || answer("Noted.");
    for (opening, sealing, late, noticed, turns, silent) in [
        (tag(), vec![], false, true, vec![no(), done()], false),
        (tag(), vec![], false, false, vec![no(), done()], false),
        (
            vec![],
            tag(),
            false,
            true,
            vec![noted(), no(), done()],
            false,
        ),
        (vec![], tag(), true, true, vec![noted(), done()], false),
        (own(), vec![], false, true, vec![no()], true),
    ] {
        let model = ScriptedModel::new(turns);
        let mut inputs = SessionInputs::new("hm, odd", limits(4, 4))
            .with_system(Some("rules"))
            .with_cancellation(if late { &OutOfTime } else { &InTime })
            .with_optional_reply();
        if noticed {
            inputs = inputs.with_turn_notice(Some(memory()));
        }
        let steers = Arriving {
            opening: Mutex::new(opening),
            sealing: Mutex::new(sealing),
        };
        let (outcome, captured) = run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            inputs.with_steering(&steers),
            &[],
        );
        let kept = captured.unwrap().original;
        let leave = |text: &str| text.contains("Default to silence");
        let last = model.observed_messages.lock().last().cloned().unwrap();
        let told = last
            .iter()
            .any(|message| message.role() == "system" && message.content().is_some_and(leave));
        let recalled = kept
            .iter()
            .any(|item| matches!(item, Item::Instruction(note) if leave(note.text())));
        assert_eq!((told, recalled), (silent, silent));
        if noticed {
            assert!(last.iter().any(|message| {
                message.role() == "system"
                    && message
                        .content()
                        .is_some_and(|text| text.contains(memory().text()))
            }));
        }
        let outcome = outcome.unwrap();
        let expected = if silent {
            ReplyDisposition::Suppress
        } else {
            ReplyDisposition::Send
        };
        assert_eq!(outcome.disposition, expected);
    }
}

#[test]
fn a_question_turn_that_read_a_result_or_a_post_must_reply() {
    struct Joining(Mutex<Vec<Shown>>);
    impl ArrivalSource for Joining {
        fn take(&self) -> Vec<Shown> {
            std::mem::take(&mut *self.0.lock())
        }

        fn seal_or_take(&self) -> Handoff {
            Handoff::Sealed(self.seal())
        }

        fn begin_last_call(&self) -> Vec<Shown> {
            Vec::new()
        }

        fn seal(&self) -> Seal {
            Seal::Sealed { leftover: 0 }
        }
    }
    for (joined, must_reply) in [
        (
            Shown::expecting_reply("[gateway: job 1 finished]".to_owned()),
            true,
        ),
        (Shown::new("[gateway: 1 unread mail]".to_owned()), false),
    ] {
        let run = |turns: Vec<AssistantTurn>| {
            let model = ScriptedModel::new(turns);
            let steering = Joining(Mutex::new(vec![joined.clone()]));
            let result = run_prompt_session(
                &model,
                &RecordingRuntime::new(0),
                SessionInputs::new("which release?", limits(2, 4))
                    .with_steering(&steering)
                    .with_subagent_question(),
                &[],
            )
            .0;
            (result, model.tool_messages())
        };
        let empty = || AssistantTurn::new(None, Vec::new(), None);
        if must_reply {
            let (result, refused) = run(vec![decline(json!({})), answer("It's done.")]);
            assert_eq!(result.unwrap().answer, "It's done.");
            assert_eq!(refused, [REQUIRED_REPLY_RESULT]);
            assert!(matches!(
                run(vec![empty()]).0,
                Err(PromptError::EmptyAnswer)
            ));
        } else {
            for ending in [decline(json!({})), empty()] {
                let outcome = run(vec![ending]).0.unwrap();
                assert_eq!(outcome.disposition, ReplyDisposition::Suppress);
            }
        }
    }
}

#[test]
fn an_unfinished_call_requires_a_reply_even_if_the_model_later_declines() {
    let model = ScriptedModel::new([
        script_call("script-call", "echo did-work"),
        decline(json!({})),
        answer("I could not confirm the result."),
    ]);
    let runtime = RecordingRuntime::new(1);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("maybe do this", limits(4, 4)).with_optional_reply(),
        &[],
    )
    .0
    .expect("the model reports work instead of hiding it");

    assert_eq!(outcome.disposition, ReplyDisposition::Send);
    assert_eq!(outcome.answer, "I could not confirm the result.");
    assert_eq!(outcome.capability_invocations, 1);
    assert!(
        model
            .tool_messages()
            .iter()
            .any(|message| message == DECLINE_AFTER_WORK_RESULT)
    );
}

#[test]
fn a_malformed_decline_neither_suppresses_the_answer_nor_runs_sibling_calls() {
    let mut batch = script_call("work", "echo skipped");
    batch
        .tool_calls
        .push(decline_call("decline", json!({"message": "no"})));
    let model = ScriptedModel::new([batch, answer("done")]);
    let runtime = RecordingRuntime::new(0);
    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("optional", limits(2, 4)).with_optional_reply(),
        &[],
    )
    .0
    .unwrap();
    assert_eq!(outcome.answer, "done");
    assert_eq!(outcome.disposition, ReplyDisposition::Send);
    assert!(runtime.scripts.lock().is_empty());
    let feedback = last_tool_results(&model);
    assert_eq!(feedback.len(), 2);
    assert!(
        feedback
            .iter()
            .all(|text| text.contains(DECLINE_REPLY_TOOL_NAME)
                && text.contains("empty object")
                && text.contains("No calls in this batch ran"))
    );
}

#[test]
fn an_empty_codex_turn_is_an_empty_answer() {
    let model = ScriptedModel::new([AssistantTurn::new(None, vec![], None)]);
    let runtime = RecordingRuntime::new(0);

    let error = run_prompt(&model, &runtime, "hello", None, limits(1, 32))
        .expect_err("an empty turn is not an answer");

    assert!(matches!(error, PromptError::EmptyAnswer));
}
