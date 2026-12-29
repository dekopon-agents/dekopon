use dekopon_model::model::AssistantTurn;
use dekopon_test_support::ExportedSpans;
use opentelemetry_sdk::trace::SpanData;

use super::{
    AGENT_CONFIG_TOOL_NAME, ASSET_TOOL_NAME, DECLINE_REPLY_TOOL_NAME, DROP_REPLY_TOOL_NAME,
    DeclineOffer, FixedAssets, LISTEN_TOOL_NAME, Listener, PromptError, QueuedSteers,
    RecordingRuntime, SCRIPT_TOOL_NAME, SKILL_TOOL_NAME, ScriptedModel, SessionInputs,
    StopsDuringTheTurn, agent_config, agent_config_and_suggestion_tests::suggestion, answer,
    decline, limits, mounted_skill, run_prompt_session, script_call,
    skill_and_memory_tests::LocalMemory, text_asset, tool_call,
};
use crate::memory_tools::Target;
use serde_json::json;

pub(super) fn traced<T>(turns: usize, run: impl FnOnce() -> T) -> (T, ExportedSpans) {
    let (spans, _guard) = ExportedSpans::install();
    let result = tracing::info_span!("test.session").in_scope(run);
    let session = spans.find("test.session", &[]).unwrap();
    assert_eq!(spans.statuses("prompt.model_turn").len(), turns);
    let mut previous = session.start_time;
    for number in 1..=turns {
        let turn = spans
            .find("prompt.model_turn", &[("model.turn", &number.to_string())])
            .unwrap();
        assert_eq!(turn.parent_span_id, session.span_context.span_id());
        assert!(previous <= turn.start_time);
        previous = turn.end_time;
    }
    for old in [
        "prompt.session",
        "prompt.script",
        "prompt.asset_fetch",
        "prompt.asset_listen",
    ] {
        assert!(spans.statuses(old).is_empty(), "{old}");
    }
    (result, spans)
}

fn batch(turns: impl IntoIterator<Item = AssistantTurn>) -> AssistantTurn {
    let calls = turns.into_iter().flat_map(|turn| turn.tool_calls).collect();
    AssistantTurn::new(None, calls, None)
}

fn assert_calls(spans: &ExportedSpans, turns: &[(&AssistantTurn, &[Option<&str>])]) {
    let mut count = 0;
    for (index, (answer, errors)) in turns.iter().enumerate() {
        let number = (index + 1).to_string();
        let parent = spans
            .find("prompt.model_turn", &[("model.turn", &number)])
            .unwrap();
        assert_eq!(answer.tool_calls.len(), errors.len());
        for (call, expected) in answer.tool_calls.iter().zip(*errors) {
            let span = spans
                .find(
                    "tool.call",
                    &[
                        ("model.turn", &number),
                        ("gen_ai.operation.name", "execute_tool"),
                        (
                            "gen_ai.tool.name",
                            &dekopon_core::bounded_attribute(&call.function.name),
                        ),
                        (
                            "gen_ai.tool.call.id",
                            &dekopon_core::bounded_attribute(call.id.as_str()),
                        ),
                    ],
                )
                .unwrap_or_else(|| panic!("missing span for {call:?}"));
            assert_eq!(span.span_kind, opentelemetry::trace::SpanKind::Internal);
            assert_eq!(span.parent_span_id, parent.span_context.span_id());
            assert!(parent.start_time <= span.start_time && span.end_time <= parent.end_time);
            assert_eq!(field(&span, "error.type").as_deref(), *expected, "{call:?}");
            count += 1;
        }
    }
    assert_eq!(spans.statuses("tool.call").len(), count);
}

fn field(span: &SpanData, name: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|item| item.key.as_str() == name)
        .map(|item| item.value.to_string())
}

#[test]
fn every_tool_in_a_mixed_answer_is_a_child_of_the_requesting_turn() {
    let (_root, skill) = mounted_skill();
    let assets = FixedAssets(vec![text_asset("text")]);
    let calls = batch([
        script_call("same", "echo hi"),
        tool_call(
            "same",
            SKILL_TOOL_NAME,
            json!({"name":"pull-request-review"}),
        ),
        tool_call("settings", AGENT_CONFIG_TOOL_NAME, json!({})),
        tool_call("drop", DROP_REPLY_TOOL_NAME, json!({})),
        tool_call("memory", "clear_memory_pin", json!({})),
        tool_call("file", ASSET_TOOL_NAME, json!({"id":1})),
        suggestion("note", "instructions"),
        tool_call(&"id".repeat(3000), &"Other".repeat(1000), json!({})),
    ]);
    let model = ScriptedModel::new([calls.clone(), answer("done")]);
    let (result, spans) = traced(2, || {
        run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            SessionInputs::new("review", limits(2, 4))
                .with_skills(&[skill])
                .with_agent_config(&agent_config())
                .with_assets(&assets)
                .with_memory_tools(&LocalMemory(Target::Record(7)))
                .with_steering(&QueuedSteers::default()),
            &[],
        )
        .0
    });
    assert_eq!(result.unwrap().suggestions.len(), 1);
    assert_calls(
        &spans,
        &[(
            &calls,
            &[
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Some("unknown-tool"),
            ],
        )],
    );
    assert!(
        spans
            .find(
                "tool.call",
                &[("gen_ai.tool.call.id", "file"), ("asset.id", "1")]
            )
            .is_some()
    );
}

#[test]
fn tool_refusals_keep_the_logged_reason_or_the_argument_error() {
    let calls = batch([
        tool_call("config", AGENT_CONFIG_TOOL_NAME, json!({})),
        tool_call(
            "memory",
            "set_memory_pin",
            json!({"recordId":7,"representationId":"unavailable"}),
        ),
        tool_call("file", ASSET_TOOL_NAME, json!({"id":2})),
        tool_call("listen", LISTEN_TOOL_NAME, json!({"id":3})),
        tool_call("missing", ASSET_TOOL_NAME, json!({})),
        tool_call("bad", SCRIPT_TOOL_NAME, json!({})),
    ]);
    let model = ScriptedModel::new([calls.clone(), answer("done")]);
    let (result, spans) = traced(2, || {
        run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            SessionInputs::new("read", limits(2, 4))
                .with_authorized_agent_config(&agent_config())
                .with_assets(&FixedAssets(vec![text_asset("text")]))
                .with_listener(Listener {
                    model: &model,
                    options: &Default::default(),
                })
                .with_memory_tools(&LocalMemory(Target::Record(7))),
            &[],
        )
        .0
    });
    result.unwrap();
    assert_calls(
        &spans,
        &[(
            &calls,
            &[
                Some("refused"),
                Some("refused"),
                Some("chat-asset:2 is not part of this conversation."),
                Some("chat-asset:3 cannot be heard here."),
                Some("missing-asset-id"),
                Some("invalid-bash"),
            ],
        )],
    );
    assert!(
        spans
            .find(
                "tool.call",
                &[("gen_ai.tool.call.id", "listen"), ("asset.id", "3")]
            )
            .is_some()
    );
}

#[test]
fn a_deferred_rejection_belongs_to_the_bad_call_even_when_a_sibling_rescues_it() {
    let first = tool_call("one", "unknown", json!({}));
    let second = tool_call("two", "unknown", json!({}));
    let third = batch([
        tool_call("bad", SCRIPT_TOOL_NAME, json!({})),
        script_call("good", "true"),
    ]);
    let model = ScriptedModel::new([first.clone(), second.clone(), third.clone(), answer("done")]);
    let (result, spans) = traced(4, || {
        super::run_prompt(&model, &RecordingRuntime::new(0), "go", None, limits(4, 4))
    });
    assert_eq!(result.unwrap().script_calls, 1);
    assert_calls(
        &spans,
        &[
            (&first, &[Some("unknown-tool")]),
            (&second, &[Some("unknown-tool")]),
            (&third, &[Some("invalid-bash"), None]),
        ],
    );
}

#[test]
fn a_refused_batch_exports_every_call_before_the_turn_ends() {
    let many = batch((0..11).map(|id| script_call(&id.to_string(), "true")));
    let empty = batch([
        script_call("before", "true"),
        script_call(" ", "true"),
        script_call("after", "true"),
    ]);
    for (calls, expected) in [
        (many, vec![Some("too-many-tool-calls"); 11]),
        (
            empty,
            vec![
                Some("not-dispatched"),
                Some("empty-tool-call-id"),
                Some("not-dispatched"),
            ],
        ),
    ] {
        let model = ScriptedModel::new([calls.clone()]);
        let runtime = RecordingRuntime::new(0);
        let (result, spans) = traced(1, || {
            super::run_prompt(&model, &runtime, "go", None, limits(2, 4))
        });
        assert!(matches!(
            result,
            Err(PromptError::TooManyToolCalls { .. } | PromptError::EmptyToolCallId)
        ));
        assert!(runtime.scripts.lock().is_empty());
        assert_calls(&spans, &[(&calls, &expected)]);
    }
}

#[test]
fn a_closing_turn_allows_a_decline_and_labels_each_other_call() {
    let first = script_call("first", "true");
    let last = batch([
        script_call("last", "true"),
        tool_call("bad", DECLINE_REPLY_TOOL_NAME, json!({"extra":1})),
        decline(json!({})),
    ]);
    let model = ScriptedModel::new([first.clone(), last.clone()]);
    let (result, spans) = traced(2, || {
        run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            SessionInputs::new("go", limits(1, 4)).with_quiet_repeat(),
            &[],
        )
        .0
    });
    assert_eq!(result.unwrap().script_calls, 1);
    assert_calls(
        &spans,
        &[
            (&first, &[None]),
            (
                &last,
                &[
                    Some("turn-closing"),
                    Some("decline-reply-arguments-not-empty"),
                    None,
                ],
            ),
        ],
    );
}

#[test]
fn a_decline_skips_its_siblings_but_an_offered_drop_runs() {
    for (arguments, error) in [
        (json!({}), Some("reply-required")),
        (
            json!({"extra":1}),
            Some("decline-reply-arguments-not-empty"),
        ),
        (json!({}), None),
    ] {
        let calls = batch([
            decline(arguments),
            script_call("work", "true"),
            tool_call("drop", DROP_REPLY_TOOL_NAME, json!({})),
        ]);
        let model = ScriptedModel::new([calls.clone(), answer("done")]);
        let steering = QueuedSteers::default();
        let inputs = SessionInputs::new("go", limits(2, 4)).with_steering(&steering);
        let inputs = if error.is_some() {
            inputs.with_decline_offer(DeclineOffer::EveryTurn)
        } else {
            inputs.with_optional_reply()
        };
        let (result, spans) = traced(if error.is_some() { 2 } else { 1 }, || {
            run_prompt_session(&model, &RecordingRuntime::new(0), inputs, &[]).0
        });
        assert_eq!(result.unwrap().script_calls, 0);
        assert_calls(&spans, &[(&calls, &[error, Some("not-dispatched"), None])]);
    }
}

#[test]
fn stop_marks_only_the_calls_that_did_not_run() {
    for (after, first, error) in [
        (1, script_call("answer", "true"), Some("not-dispatched")),
        (2, script_call("dispatch", "true"), Some("not-dispatched")),
        (3, script_call("before", "true"), Some("not-dispatched")),
        (4, script_call("during", "true"), None),
        (
            3,
            tool_call("heard", LISTEN_TOOL_NAME, json!({"id":1})),
            Some("chat-asset:1 cannot be heard here."),
        ),
    ] {
        let calls = batch([
            first,
            script_call("next", "true"),
            script_call("last", "true"),
        ]);
        let model = ScriptedModel::new([calls.clone()]);
        let runtime = RecordingRuntime::new(0);
        let stop = StopsDuringTheTurn {
            reads: Default::default(),
            after,
        };
        let (result, spans) = traced(1, || {
            run_prompt_session(
                &model,
                &runtime,
                SessionInputs::new("go", limits(2, 4))
                    .with_assets(&FixedAssets(vec![text_asset("text")]))
                    .with_listener(Listener {
                        model: &model,
                        options: &Default::default(),
                    })
                    .with_cancellation(&stop),
                &[],
            )
            .0
        });
        assert!(matches!(result, Err(PromptError::Cancelled)));
        assert_eq!(runtime.scripts.lock().len(), usize::from(error.is_none()));
        assert_calls(
            &spans,
            &[(
                &calls,
                &[error, Some("not-dispatched"), Some("not-dispatched")],
            )],
        );
    }
}
