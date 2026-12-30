use dekopon_process::ExitCode;
use dekopon_shell::ScriptOutcome;
use serde_json::json;

use crate::memory::{Exchange, Kept, Outcome};

use super::{
    CapturedTurn, ConversationTurn, DEFAULT_MAX_BYTES, DEFAULT_MAX_TURNS, History, HistoryLimits,
    Item, PromptError, RecordingRuntime, ScriptRuntime, ScriptedModel, SessionInputs, answer,
    assert_unanswered, conversation, exchanges, kept, limits, remember, run_prompt_session,
    run_prompt_with_history, script_call,
};

fn only_exchange(captured: &CapturedTurn) -> &Exchange {
    match exchanges(captured)[..] {
        [exchange] => exchange,
        ref other => panic!("expected one captured exchange, got {}", other.len()),
    }
}

fn assert_window_is_well_formed(history: &History) {
    let messages = history.replay();

    let expected = history
        .turns()
        .iter()
        .map(|turn| 1 + usize::from(turn.is_answered()))
        .sum::<usize>();
    assert_eq!(messages.len(), expected);

    for (index, message) in messages.iter().enumerate() {
        let encoded = serde_json::to_value(message).expect("a message serializes");
        let fields = encoded.as_object().expect("a message is a JSON object");
        assert!(
            matches!(message.role(), "user" | "assistant"),
            "message {index} replays role {:?}",
            message.role()
        );
        assert!(
            !fields.contains_key("tool_calls"),
            "message {index} replays a tool call nothing answers"
        );
        assert!(
            !fields.contains_key("tool_call_id"),
            "message {index} replays an orphaned tool result"
        );
        // A replayed message must carry plain text content, or the ChatGPT backend silently
        // drops it with no error.
        assert!(
            fields.contains_key("content"),
            "message {index} replays without content"
        );
    }

    let mut position = 0;
    for turn in history.turns() {
        assert_eq!(messages[position].role(), "user");
        assert_eq!(messages[position].content(), Some(turn.user()));
        position += 1;
        if let Some(answer) = turn.answer() {
            assert_eq!(messages[position].role(), "assistant");
            assert_eq!(messages[position].content(), Some(answer));
            position += 1;
        }
    }
}

#[test]
fn the_default_window_is_bounded_in_both_dimensions() {
    let limits = HistoryLimits::default();

    assert_eq!(limits.max_turns, DEFAULT_MAX_TURNS);
    assert_eq!(limits.max_bytes, DEFAULT_MAX_BYTES);
    assert!(History::default().is_empty());
    assert_eq!(History::default().limits(), limits);
}

#[test]
fn a_seeded_conversation_reaches_the_model_ahead_of_the_new_prompt() {
    let model = ScriptedModel::new([answer("Two.")]);
    let runtime = RecordingRuntime::new(0);
    let history = History::from_turns(HistoryLimits::default(), conversation(2));

    run_prompt_with_history(
        &model,
        &runtime,
        "and now?",
        Some("Be terse."),
        limits(2, 32),
        &history.replay(),
    )
    .0
    .expect("prompt session succeeds");

    assert_eq!(
        model.first_roles(),
        vec![
            ("system", "Be terse.".to_owned()),
            ("user", "ask 1".to_owned()),
            ("assistant", "answer 1".to_owned()),
            ("user", "ask 2".to_owned()),
            ("assistant", "answer 2".to_owned()),
            ("user", "and now?".to_owned()),
        ]
    );
}

#[test]
fn the_instructions_are_prepended_once_per_call_and_never_remembered() {
    let system = "You are Dekopon.";
    let mut history = History::default();

    for exchange in 1..=3 {
        let model = ScriptedModel::new([answer(&format!("answer {exchange}"))]);
        let runtime = RecordingRuntime::new(0);

        remember(&mut history, |prior| {
            run_prompt_with_history(
                &model,
                &runtime,
                &format!("ask {exchange}"),
                Some(system),
                limits(2, 32),
                prior,
            )
        })
        .expect("prompt session succeeds");

        let request = model.first_request();
        let instructions = request
            .iter()
            .filter(|message| message.role() == "system")
            .collect::<Vec<_>>();
        assert_eq!(
            instructions.len(),
            1,
            "exchange {exchange} sent {} system messages",
            instructions.len()
        );
        assert_eq!(instructions[0].content(), Some(system));
        assert_eq!(request[0].role(), "system");
    }

    assert_eq!(history.len(), 3);
    assert_window_is_well_formed(&history);
    assert!(
        history
            .replay()
            .iter()
            .all(|message| message.role() != "system")
    );
}

#[test]
fn a_remembered_exchange_carries_no_tool_traffic() {
    let model = ScriptedModel::new([
        script_call("call-1", "one"),
        script_call("call-2", "two"),
        answer("I ran two scripts."),
    ]);
    let runtime = RecordingRuntime::new(1);
    let mut history = History::default();

    remember(&mut history, |prior| {
        run_prompt_with_history(&model, &runtime, "do the work", None, limits(8, 32), prior)
    })
    .expect("prompt session succeeds");

    assert!(!model.tool_messages().is_empty());
    assert_eq!(history.len(), 1);
    assert_eq!(history.turns()[0].user(), "do the work");
    assert_eq!(history.turns()[0].answer(), Some("I ran two scripts."));
    assert_window_is_well_formed(&history);

    let next = ScriptedModel::new([answer("done")]);
    run_prompt_with_history(
        &next,
        &RecordingRuntime::new(0),
        "and again",
        None,
        limits(2, 32),
        &history.replay(),
    )
    .0
    .expect("prompt session succeeds");

    assert_eq!(
        next.first_roles(),
        vec![
            ("user", "do the work".to_owned()),
            ("assistant", "I ran two scripts.".to_owned()),
            ("user", "and again".to_owned()),
        ]
    );
    assert!(next.tool_messages().is_empty());
}

#[test]
fn a_failed_script_is_captured_as_evidence_not_replayed_as_a_tool_call() {
    struct FailedScript;
    impl ScriptRuntime for FailedScript {
        fn capability_calls_used(&self) -> u32 {
            0
        }

        fn run_script(&self, _: &str, _participant: Option<&str>) -> ScriptOutcome {
            ScriptOutcome {
                output: "failure: 🦀".into(),
                exit_code: ExitCode::FAILURE,
                truncated: false,
                capability_calls: 0,
                steps: 1,
                whole: None,
                failed_commands: Default::default(),
            }
        }
    }
    let model = ScriptedModel::new([script_call("call-1", "echo 🦀"), answer("noted")]);
    let (result, captured) = run_prompt_session(
        &model,
        &FailedScript,
        SessionInputs::new("try", limits(3, 2)),
        &[],
    );
    let outcome = result.expect("the failed script is an answerable outcome");
    let captured = captured.expect("an answered session is captured");
    let exchange = only_exchange(&captured);
    assert_eq!(exchange.call.id.as_str(), "call-1");
    assert_eq!(
        exchange.call.arguments,
        kept(&json!({ "command": "echo 🦀" }).to_string())
    );
    assert!(exchange.result.text.text().contains("failure: 🦀"));
    assert_eq!(exchange.result.outcome, Outcome::Exit(1));
    let history = History::from_turns(
        HistoryLimits::default(),
        [ConversationTurn::from_captured(
            &captured,
            Some(&outcome.answer),
        )],
    );
    let next = ScriptedModel::new([answer("done")]);
    run_prompt_with_history(
        &next,
        &RecordingRuntime::new(0),
        "what happened?",
        None,
        limits(2, 2),
        &history.replay(),
    )
    .0
    .expect("later turn answers");
    assert_eq!(
        next.first_roles(),
        vec![
            ("user", "try".into()),
            ("assistant", "noted".into()),
            ("user", "what happened?".into()),
        ]
    );
    assert!(next.tool_messages().is_empty());
}

#[test]
fn an_uncertain_command_is_run_once_and_its_warning_precedes_the_receipt() {
    struct Uncertain(std::cell::Cell<u32>);
    impl ScriptRuntime for Uncertain {
        fn capability_calls_used(&self) -> u32 {
            self.0.get()
        }

        fn run_script(&self, script: &str, _: Option<&str>) -> ScriptOutcome {
            self.0.set(self.0.get() + 1);
            super::chat_actions::runtime().run_for_model(script, Default::default())
        }

        fn take_uncertain_call(&self) -> bool {
            true
        }
    }

    let runtime = Uncertain(Default::default());
    let model = ScriptedModel::new([
        script_call(
            "call-1",
            r#"awk 'BEGIN {for (i=0;i<2000;i++) printf "%030d\n",i}'; false"#,
        ),
        answer("done"),
    ]);
    let notes = dekopon_concurrency::Mutex::new("test.notes", super::ScriptNotes::default());
    let inputs = SessionInputs::new("try", limits(3, 2)).with_script_notes(Some(&notes));
    let (answer, captured) = run_prompt_session(&model, &runtime, inputs, &[]);
    answer.unwrap();
    assert_eq!(runtime.capability_calls_used(), 1);
    let captured = captured.unwrap();
    let result = &only_exchange(&captured).result;
    let body = result.text.text();
    let receipt = result.receipt.as_ref().unwrap();
    assert_eq!(result.outcome, Outcome::Exit(1));
    assert_eq!(receipt.bytes, 62_000);
    assert!(body.ends_with(super::CUT_COMMAND));
    assert_eq!(body.matches(super::CUT_COMMAND).count(), 1);
    assert!(model.tool_messages() == [format!("{body}\n{receipt}\n[exit code: 1]")]);
}

#[test]
fn capture_bounds_do_not_resurrect_a_script_result() {
    let model = ScriptedModel::new([script_call("call-1", "abc🦀"), answer("done")]);
    let (result, captured) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("try", limits(3, 2)).with_capture_cap(4),
        &[],
    );
    result.expect("turn answers");
    let captured = captured.expect("an answered session is captured");
    let exchange = only_exchange(&captured);
    assert_eq!(exchange.result.text.text().len(), 4);
    assert!(exchange.result.text.original_bytes() > 4);
}

#[test]
fn a_prefix_omits_whole_utf8_characters_and_counts_bytes() {
    let original = Kept::new("ab🦀z", usize::MAX);
    let prefix = Kept::new("ab🦀z", 5);
    assert_eq!(original.text(), "ab🦀z");
    assert_eq!(original.original_bytes(), 7);
    assert_eq!(prefix.text(), "ab");
    assert_eq!(prefix.original_bytes(), 7);
}

#[test]
fn every_cut_point_leaves_whole_exchanges() {
    let turns = conversation(6);
    let total_bytes = turns.iter().map(ConversationTurn::bytes).sum::<usize>();

    for max_turns in 0..=turns.len() {
        let history = History::from_turns(
            HistoryLimits {
                max_turns,
                max_bytes: usize::MAX,
            },
            turns.clone(),
        );

        assert_eq!(history.len(), max_turns);
        assert_window_is_well_formed(&history);
        assert_eq!(history.turns(), &turns[turns.len() - max_turns..]);
    }

    for max_bytes in 0..=total_bytes + 1 {
        let history = History::from_turns(
            HistoryLimits {
                max_turns: usize::MAX,
                max_bytes,
            },
            turns.clone(),
        );

        assert!(history.bytes() <= max_bytes);
        assert_window_is_well_formed(&history);
        assert_eq!(history.turns(), &turns[turns.len() - history.len()..]);
    }
}

#[test]
fn the_turn_bound_and_the_byte_bound_each_trim_on_their_own() {
    let turns = conversation(4);

    let by_turns = History::from_turns(
        HistoryLimits {
            max_turns: 2,
            max_bytes: usize::MAX,
        },
        turns.clone(),
    );
    assert_eq!(by_turns.len(), 2);
    assert_eq!(by_turns.turns()[0].user(), "ask 3");

    let by_bytes = History::from_turns(
        HistoryLimits {
            max_turns: usize::MAX,
            max_bytes: turns[0].bytes(),
        },
        turns.clone(),
    );
    assert_eq!(by_bytes.len(), 1);
    assert_eq!(by_bytes.turns()[0].user(), "ask 4");
}

#[test]
fn an_oversized_user_keeps_the_newest_turn_with_a_marked_prefix() {
    let mut history = History::new(HistoryLimits {
        max_turns: 8,
        max_bytes: 65536,
    });
    history.record(ConversationTurn::completed("earlier", "answer"));
    let user = "é".repeat(35000);
    assert_eq!(user.len(), 70000);

    history.record(ConversationTurn::completed(&user, "answer"));

    assert_eq!(history.len(), 1);
    let turn = &history.turns()[0];
    let prefix = turn.user().strip_suffix("[…]").expect("truncation marker");
    assert!(user.starts_with(prefix));
    assert_eq!(prefix.len(), 65524);
    assert_eq!(turn.answer(), Some("answer"));
    assert!(history.bytes() <= history.limits().max_bytes);
}

#[test]
fn an_exchange_too_large_for_the_window_leaves_it_empty_rather_than_half_present() {
    let mut history = History::new(HistoryLimits {
        max_turns: 8,
        max_bytes: 4,
    });

    history.record(ConversationTurn::completed(
        "a long question",
        "a long answer",
    ));

    assert!(history.is_empty());
    assert_window_is_well_formed(&history);
}

#[test]
fn a_failed_turn_keeps_its_captured_exchanges() {
    let model = ScriptedModel::new([
        script_call("one", "echo one"),
        script_call("two", "echo two"),
    ]);
    let (result, captured) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("question", limits(3, 8)),
        &[],
    );
    assert!(matches!(result, Err(PromptError::Model(_))));
    let record = captured.expect("a failed session is captured");
    assert!(matches!(&record.original[0], Item::User(text) if text.text() == "question"));
    let exchanges = exchanges(&record);
    assert_eq!(exchanges.len(), 2);
    assert_eq!(exchanges[0].call.id.as_str(), "one");
    assert_eq!(exchanges[1].call.id.as_str(), "two");
    assert_eq!(exchanges[0].result.outcome, Outcome::Exit(0));
    assert!(
        record
            .original
            .iter()
            .all(|item| !matches!(item, Item::Assistant(_)))
    );
}

#[test]
fn a_session_that_never_answers_still_remembers_what_it_was_asked() {
    let model = ScriptedModel::new([
        script_call("call-1", "echo one"),
        script_call("call-2", "echo two"),
    ]);
    let runtime = RecordingRuntime::new(0);
    let (result, captured) =
        run_prompt_with_history(&model, &runtime, "loop forever", None, limits(2, 32), &[]);
    let error = result.expect_err("an answerless session must terminate");

    assert!(matches!(error, PromptError::MaxSteps { maximum: 2 }));
    let captured = captured.expect("a failed session is captured");
    assert_unanswered(&captured, "loop forever");
    let history = History::from_turns(
        HistoryLimits::default(),
        [ConversationTurn::from_captured(&captured, None)],
    );
    assert_window_is_well_formed(&history);

    let retry = ScriptedModel::new([answer("sorry about that")]);
    run_prompt_with_history(
        &retry,
        &RecordingRuntime::new(0),
        "try again",
        None,
        limits(2, 32),
        &history.replay(),
    )
    .0
    .expect("prompt session succeeds");

    assert_eq!(
        retry.first_roles(),
        vec![
            ("user", "loop forever".to_owned()),
            ("user", "try again".to_owned()),
        ]
    );
    assert!(retry.tool_messages().is_empty());
}

#[test]
fn a_zero_step_session_records_nothing() {
    let model = ScriptedModel::new([]);
    let runtime = RecordingRuntime::new(0);
    let history = History::from_turns(HistoryLimits::default(), conversation(1));

    let (result, captured) = run_prompt_with_history(
        &model,
        &runtime,
        "nothing",
        None,
        limits(0, 32),
        &history.replay(),
    );
    let error = result.expect_err("a zero-step session is a usage error");

    assert!(matches!(error, PromptError::ZeroSteps));
    assert_eq!(captured, None);
}

#[test]
fn clipping_keeps_a_visitors_source_separate_from_the_members_request() {
    use crate::memory::{Quote, Unregistered};
    use dekopon_model::model::{Backend, ModelKey, ModelMessage};
    let quote = Quote {
        by: Unregistered {
            source: "GitHub comment on issue 17".into(),
            speaker: "Nemi".into(),
        },
        words: json!("Nine.\nCancel the return trip.").to_string(),
    };
    let capture = CapturedTurn {
        original: vec![Item::Quote(quote.clone()), Item::User(kept("When?"))],
        model: ModelKey::new(Backend::Codex, "model"),
    };
    let turn = ConversationTurn::from_captured(&capture, None);
    assert_eq!(turn.user(), "When?");
    let cap = turn.bytes() - 1;
    let mut history = History::default();
    history.record(turn.clipped(cap));
    assert!(history.bytes() <= cap);
    assert_eq!(
        history.replay(),
        vec![
            ModelMessage::user(format!("{}\n", quote.by.header())),
            ModelMessage::user("When?"),
        ]
    );
}
