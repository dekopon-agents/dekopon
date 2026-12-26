use std::collections::BTreeMap;

use dekopon_model::model::{AssistantTurn, ModelFunctionCall, ModelMessage, ModelToolCall};
use serde_json::{Value, json};

use crate::memory::Outcome;

use super::{
    ASSET_TOOL_NAME, BAD_SCRIPT_ARGUMENTS_FEEDBACK, FixedAssets, IMPROVEMENT_TOOL_NAME,
    MAX_TOOL_CALLS_PER_TURN, PromptError, RecordingRuntime, SCRIPT_TOOL_NAME, ScriptedModel,
    SessionInputs, agent_config, agent_config_call, answer, exchanges, last_tool_results, limits,
    reject_tool_call, run_prompt, run_prompt_session, script_argument, script_call, script_tool,
    text_asset, tool_call, unknown_tool_feedback,
};

#[test]
fn tool_rejections_record_the_call_id_or_the_position_of_an_empty_id() {
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::layer::SubscriberExt as _;

    for id in ["rejected-call", ""] {
        let capture = CaptureLayer::workspace();
        let model = ScriptedModel::new([tool_call(id, "unknown", json!({})), answer("done")]);
        let result = tracing::subscriber::with_default(
            tracing_subscriber::registry().with(capture.clone()),
            || {
                run_prompt_session(
                    &model,
                    &RecordingRuntime::new(0),
                    SessionInputs::new("go", limits(2, 4)),
                    &[],
                )
                .0
            },
        );
        if id.is_empty() {
            assert!(matches!(result, Err(PromptError::EmptyToolCallId)));
        } else {
            result.expect("unknown tool gets feedback");
        }
        let records = capture.records();
        let rejection = records
            .iter()
            .find(|record| record.field("audit.event") == Some("agent.tool.rejected"))
            .expect("rejection event");
        assert_eq!(rejection.field(concat!("tool_call", ".index")), None);
        if id.is_empty() {
            assert_eq!(rejection.field("tool_call.position"), Some("1"));
            assert_eq!(rejection.field("gen_ai.tool.call.id"), None);
        } else {
            assert_eq!(rejection.field("gen_ai.tool.call.id"), Some(id));
        }
    }
}

#[test]
fn malformed_config_asset_and_suggestion_calls_each_get_a_correlated_refusal() {
    let mut batch = agent_config_call(json!({"credential": "please"}));
    batch
        .tool_calls
        .extend(tool_call("asset", ASSET_TOOL_NAME, json!({})).tool_calls);
    batch
        .tool_calls
        .extend(tool_call("note", IMPROVEMENT_TOOL_NAME, json!({})).tool_calls);
    let model = ScriptedModel::new([batch, answer("done")]);
    let runtime = RecordingRuntime::new(0);
    let config = agent_config();
    let assets = FixedAssets(vec![text_asset("private")]);
    let (result, captured) = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("inspect", limits(2, 32))
            .with_authorized_agent_config(&config)
            .with_assets(&assets),
        &[],
    );
    let outcome = result.unwrap();
    assert_eq!(outcome.answer, "done");
    assert!(outcome.suggestions.is_empty());
    assert_eq!(outcome.capability_invocations, 0);
    let captured = captured.unwrap();
    let exchanges = exchanges(&captured);
    let requests = model.observed_messages.lock();
    let feedback = requests[1]
        .iter()
        .filter_map(|message| {
            if let ModelMessage::ToolResults {
                tool_call_id,
                content,
            } = message
            {
                Some((tool_call_id.as_str(), content.as_str()))
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    let expected = [
        ("config-call", "must be an empty object"),
        ("asset", r#"integer "id" field"#),
        ("note", "missing field `category`"),
    ];
    assert_eq!(feedback.len(), expected.len());
    assert_eq!(exchanges.len(), expected.len());
    for (index, (id, guidance)) in expected.into_iter().enumerate() {
        let (actual, text) = feedback[index];
        assert_eq!(actual, id);
        assert!(text.contains(guidance), "{text}");
        assert_eq!(exchanges[index].call.id.as_str(), id);
        assert_eq!(exchanges[index].result.outcome, Outcome::Refused);
        assert_eq!(exchanges[index].result.text.text(), text);
    }
}

#[test]
fn a_mixed_batch_resets_the_streak_even_when_the_valid_call_comes_last() {
    let bad = |id: &str| tool_call(id, SCRIPT_TOOL_NAME, json!({}));
    let mut mixed = tool_call("unknown", "unknown", json!({}));
    mixed
        .tool_calls
        .extend(script_call("good", "echo before").tool_calls);
    let model = ScriptedModel::new([
        bad("first"),
        bad("second"),
        mixed,
        bad("later"),
        bad("last"),
        answer("recovered"),
    ]);
    let runtime = RecordingRuntime::new(0);
    let outcome = run_prompt(&model, &runtime, "go", None, limits(6, 32)).unwrap();
    assert_eq!(outcome.answer, "recovered");
    assert_eq!(*runtime.scripts.lock(), ["echo before"]);
    assert_eq!(
        last_tool_results(&model),
        [
            BAD_SCRIPT_ARGUMENTS_FEEDBACK,
            BAD_SCRIPT_ARGUMENTS_FEEDBACK,
            &unknown_tool_feedback(&[
                script_tool(&[], &BTreeMap::new(), &BTreeMap::new()),
                crate::improvement::improvement_tool(),
            ]),
            "ran 11 bytes\n[exit code: 0]",
            BAD_SCRIPT_ARGUMENTS_FEEDBACK,
            BAD_SCRIPT_ARGUMENTS_FEEDBACK,
        ]
    );
}

#[test]
fn answered_rejections_warn_and_unanswered_rejections_error() {
    use dekopon_test_support::{CaptureLayer, Record};
    use tracing_subscriber::layer::SubscriberExt as _;

    let capture = CaptureLayer::workspace();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(capture.clone()), || {
        reject_tool_call(1, "answered", "unknown-tool", true);
        reject_tool_call(2, "unanswered", "unknown-tool", false);
    });
    let records = capture.records();
    let events = records
        .iter()
        .filter_map(|record| match record {
            Record::Event { level, .. } => Some((*level, record.field("rejection.fed_back"))),
            Record::Span { .. } => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(events, [("WARN", Some("true")), ("ERROR", Some("false"))]);
}

#[test]
fn ignored_argument_names_use_the_shared_attribute_bound() {
    let name = "é".repeat(3000);
    let arguments = script_argument(
        SCRIPT_TOOL_NAME,
        &json!({"command": "true", name.clone(): 1}).to_string(),
    )
    .expect("command with ignored argument");
    assert_eq!(
        arguments.ignored_names().as_deref(),
        Some(dekopon_core::bounded_attribute(&name).as_ref())
    );
}

#[test]
fn three_consecutive_turns_of_unknown_tools_stop_before_the_step_limit() {
    let model = ScriptedModel::new([
        tool_call("call-1", "echo_echo", json!({})),
        tool_call("call-2", "echo_echo", json!({})),
        tool_call("call-3", "echo_echo", json!({})),
        answer("unreachable"),
    ]);
    let runtime = RecordingRuntime::new(0);

    let error = run_prompt(&model, &runtime, "call the old tool", None, limits(100, 32))
        .expect_err("a model stuck on an unknown tool stops");

    assert!(matches!(error, PromptError::UnknownTool(name) if name == "echo_echo"));
    assert_eq!(model.observed_messages.lock().len(), 3);
    let feedback = last_tool_results(&model);
    assert_eq!(feedback.len(), 2);
    assert_eq!(feedback[0], feedback[1]);
    assert!(
        feedback[0].starts_with(
            "dekopon: no tool by that name is offered. The tools are: bash, suggest_improvement."
        ),
        "{feedback:?}"
    );
    assert!(
        feedback[0].ends_with(r#"call bash with {"command":"<word> --help"}."#),
        "{feedback:?}"
    );
    assert!(!feedback[0].contains("echo_echo"), "{feedback:?}");
    assert!(runtime.scripts.lock().is_empty());
}

#[test]
fn a_rejected_call_beside_a_valid_one_still_runs_the_valid_one() {
    let call = |id: &str, name: &str, arguments: Value| ModelToolCall {
        id: id.into(),
        kind: "function".to_owned(),
        function: ModelFunctionCall {
            name: name.to_owned(),
            arguments: arguments.to_string(),
        },
    };
    let model = ScriptedModel::new([
        AssistantTurn::new(
            None,
            vec![
                call("call-1", "gh", json!({ "command": "pr view 12" })),
                call(
                    "call-2",
                    SCRIPT_TOOL_NAME,
                    json!({ "command": "gh pr view 12" }),
                ),
            ],
            None,
        ),
        answer("done"),
    ]);
    let runtime = RecordingRuntime::new(0);

    let outcome = run_prompt(&model, &runtime, "go", None, limits(3, 32))
        .expect("the model recovers from one rejected call");

    assert_eq!(outcome.answer, "done");
    assert_eq!(outcome.model_turns, 2);
    assert_eq!(runtime.scripts.lock().as_slice(), ["gh pr view 12"]);
    let feedback = model.tool_messages();
    assert_eq!(feedback.len(), 2, "{feedback:?}");
    assert!(
        feedback[0].starts_with("dekopon: no tool by that name"),
        "{feedback:?}"
    );
}

#[test]
fn malformed_bash_calls_on_successive_turns_both_get_command_guidance() {
    for arguments in [
        json!({"script":"echo hi"}),
        json!({"command":42}),
        json!({"command":"true","as":42}),
        json!({}),
        json!("echo hi"),
    ] {
        let model = ScriptedModel::new([
            tool_call("first", SCRIPT_TOOL_NAME, arguments.clone()),
            tool_call("retry", SCRIPT_TOOL_NAME, arguments),
            answer("done"),
        ]);
        let runtime = RecordingRuntime::new(0);
        let outcome = run_prompt(&model, &runtime, "malformed", None, limits(3, 32)).unwrap();
        assert_eq!(outcome.answer, "done");
        assert_eq!(
            last_tool_results(&model),
            [BAD_SCRIPT_ARGUMENTS_FEEDBACK; 2]
        );
        assert!(runtime.scripts.lock().is_empty());
    }
}

#[test]
fn a_terminal_batch_of_bad_participant_types_keeps_the_cause_and_no_partial_feedback() {
    let model = ScriptedModel::new((1..=3).map(|turn| {
        let bad = |id| {
            tool_call(
                &format!("{turn}-{id}"),
                SCRIPT_TOOL_NAME,
                json!({"command":"true","as":42}),
            )
        };
        let mut batch = bad(1);
        batch.tool_calls.extend(bad(2).tool_calls);
        batch
    }));
    let runtime = RecordingRuntime::new(0);
    let (result, captured) = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("go", limits(100, 32)),
        &[],
    );
    assert!(matches!(result, Err(PromptError::InvalidBash(source)) if source.is_data()));
    assert!(runtime.scripts.lock().is_empty());
    let captured = captured.unwrap();
    assert_eq!(
        exchanges(&captured)
            .iter()
            .map(|exchange| exchange.call.id.as_str())
            .collect::<Vec<_>>(),
        ["1-1", "1-2", "2-1", "2-2"]
    );
}

#[test]
fn accepts_ten_tool_calls_in_one_model_turn() {
    assert_eq!(MAX_TOOL_CALLS_PER_TURN, 10);
    let tool_calls = (0..MAX_TOOL_CALLS_PER_TURN)
        .map(|index| ModelToolCall {
            id: format!("call-{index}").into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: SCRIPT_TOOL_NAME.to_owned(),
                arguments: json!({ "command": "echo hi" }).to_string(),
            },
        })
        .collect();
    let model = ScriptedModel::new([AssistantTurn::new(None, tool_calls, None), answer("done")]);
    let runtime = RecordingRuntime::new(0);

    let outcome = run_prompt(&model, &runtime, "fan out", None, limits(2, 32))
        .expect("ten calls remain inside the per-turn bound");

    assert_eq!(
        outcome.script_calls,
        u32::try_from(MAX_TOOL_CALLS_PER_TURN).expect("tool-call bound fits u32")
    );
    assert_eq!(runtime.scripts.lock().len(), MAX_TOOL_CALLS_PER_TURN);
}

#[test]
fn rejects_eleven_tool_calls_in_one_model_turn() {
    let tool_calls = (0..=MAX_TOOL_CALLS_PER_TURN)
        .map(|index| ModelToolCall {
            id: format!("call-{index}").into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: SCRIPT_TOOL_NAME.to_owned(),
                arguments: json!({ "command": "echo hi" }).to_string(),
            },
        })
        .collect();
    let earlier = ModelToolCall {
        id: "earlier".into(),
        kind: "function".to_owned(),
        function: ModelFunctionCall {
            name: SCRIPT_TOOL_NAME.to_owned(),
            arguments: json!({ "command": "echo completed" }).to_string(),
        },
    };
    let model = ScriptedModel::new([
        AssistantTurn::new(None, vec![earlier], None),
        AssistantTurn::new(None, tool_calls, None),
    ]);
    let runtime = RecordingRuntime::new(0);

    let error = run_prompt(&model, &runtime, "fan out", None, limits(2, 32))
        .expect_err("eleven calls must exceed the per-turn bound");

    assert!(matches!(
        error,
        PromptError::TooManyToolCalls {
            actual: 11,
            maximum: 10
        }
    ));
    assert_eq!(runtime.scripts.lock().as_slice(), ["echo completed"]);
}

#[test]
fn tool_call_ids_must_correlate() {
    let model = ScriptedModel::new([AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: "  ".into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: SCRIPT_TOOL_NAME.to_owned(),
                arguments: json!({ "command": "echo hi" }).to_string(),
            },
        }],
        None,
    )]);
    let runtime = RecordingRuntime::new(0);

    let error = run_prompt(&model, &runtime, "correlate", None, limits(1, 32))
        .expect_err("an uncorrelated tool call must fail closed");

    assert!(matches!(error, PromptError::EmptyToolCallId));
}
