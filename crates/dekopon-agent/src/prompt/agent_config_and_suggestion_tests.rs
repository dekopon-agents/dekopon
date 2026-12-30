use dekopon_model::model::AssistantTurn;
use serde_json::{Value, json};

use super::{
    AGENT_CONFIG_ALREADY_SHOWN, AGENT_CONFIG_TOOL_NAME, History, IMPROVEMENT_TOOL_NAME,
    PromptError, RecordingRuntime, SCRIPT_TOOL_NAME, ScriptedModel, SessionInputs, agent_config,
    agent_config_call, agent_config_tool, agent_config_tool_call, answer, last_tool_results,
    limits, remember, run_prompt, run_prompt_session, tool_call,
};

#[test]
fn agent_config_tool_promises_a_credential_free_effective_view() {
    let tool = agent_config_tool();

    assert_eq!(tool.name, AGENT_CONFIG_TOOL_NAME);
    assert_eq!(tool.parameters["properties"], json!({}));
    assert_eq!(tool.parameters["required"], json!([]));
    assert_eq!(tool.parameters["additionalProperties"], false);
}

#[test]
fn agent_config_tool_returns_the_prompt_and_effective_grants_without_spending_authority() {
    let model = ScriptedModel::new([
        agent_config_call(json!({})),
        answer("Here is the configuration table."),
    ]);
    let runtime = RecordingRuntime::new(0);
    let config = agent_config();

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("what is your configuration?", limits(4, 32)).with_agent_config(&config),
        &[],
    )
    .0
    .expect("meta inspection succeeds");

    assert_eq!(outcome.answer, "Here is the configuration table.");
    assert_eq!(outcome.script_calls, 0);
    assert_eq!(outcome.capability_invocations, 0);
    assert!(runtime.scripts.lock().is_empty());

    let observed = model.observed_tools.lock();
    assert_eq!(observed[0].len(), 3);
    assert_eq!(observed[0][0].name, SCRIPT_TOOL_NAME);
    assert_eq!(observed[0][1].name, IMPROVEMENT_TOOL_NAME);
    assert_eq!(observed[0][2].name, AGENT_CONFIG_TOOL_NAME);
    drop(observed);

    let messages = model.tool_messages();
    assert_eq!(messages.len(), 1);
    let value: Value = serde_json::from_str(&messages[0]).expect("meta result is JSON");
    assert_eq!(value["agent"]["id"], "reviewer");
    assert_eq!(value["prompt"]["instructions"], "Be concise and skeptical.");
    assert_eq!(
        value["effectiveAuthorization"]["capabilities"][0]["id"],
        "gh.pull-request.read"
    );
    assert_eq!(value["security"]["credentialsIncluded"], false);
}

#[test]
fn agent_config_can_be_inspected_repeatedly_within_a_turn() {
    let model = ScriptedModel::new([
        AssistantTurn::new(
            None,
            vec![
                agent_config_tool_call("config-call-1", json!({})),
                agent_config_tool_call("config-call-2", json!({})),
            ],
            None,
        ),
        answer("done"),
    ]);
    let runtime = RecordingRuntime::new(0);
    let config = agent_config();

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("inspect twice", limits(3, 32)).with_agent_config(&config),
        &[],
    )
    .0
    .expect("repeated inspection succeeds");

    assert_eq!(outcome.script_calls, 0);
    assert_eq!(outcome.capability_invocations, 0);
    assert!(runtime.scripts.lock().is_empty());

    let messages = model.tool_messages();
    assert_eq!(messages.len(), 2);
    let first: Value = serde_json::from_str(&messages[0]).expect("the first configuration is JSON");
    assert_eq!(first["agent"]["id"], "reviewer");
    assert!(first.get("error").is_none());
    assert_eq!(messages[1], AGENT_CONFIG_ALREADY_SHOWN);
    assert!(messages[1].len() < messages[0].len() / 2);
}

#[test]
fn agent_config_is_copied_once_per_session_across_turns() {
    let model = ScriptedModel::new([
        agent_config_call(json!({})),
        agent_config_call(json!({})),
        answer("done"),
    ]);
    let runtime = RecordingRuntime::new(0);
    let config = agent_config();

    run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("inspect on two turns", limits(4, 32)).with_agent_config(&config),
        &[],
    )
    .0
    .expect("repeated inspection succeeds");

    let messages = model.observed_messages.lock();
    let copies = messages
        .last()
        .expect("the model was asked at least once")
        .iter()
        .filter(|message| {
            message
                .content()
                .is_some_and(|content| content.contains("\"effectiveAuthorization\""))
        })
        .count();
    assert_eq!(
        copies, 1,
        "the final request carries one configuration copy"
    );
}

pub(super) fn suggestion(id: &str, target: &str) -> AssistantTurn {
    tool_call(
        id,
        IMPROVEMENT_TOOL_NAME,
        json!({
            "category": "capability",
            "target": target,
            "summary": "The capability was never granted.",
            "evidence": "exit code 127 on every attempt",
            "proposal": "Grant it to this agent.",
            "confidence": "high"
        }),
    )
}

#[test]
fn unicode_suggestions_record_cleaned_fields_and_refuse_excess_code_points() {
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::prelude::*;

    let capture = CaptureLayer::workspace();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let target = "界".repeat(128);
    let summary = "я".repeat(512);
    let evidence = "𐐀".repeat(2048);
    let proposal = "я".repeat(962) + &"a".repeat(237);
    assert_eq!((proposal.chars().count(), proposal.len()), (1199, 2161));
    let mut args = json!({
        "category": "tool",
        "target": target,
        "summary": format!("  {summary}\u{1b}\n"),
        "evidence": evidence,
        "proposal": proposal,
        "confidence": "high",
    });
    let accepted = tool_call("accepted", IMPROVEMENT_TOOL_NAME, args.clone());
    args["evidence"] = json!(format!("{evidence}界"));
    let model = ScriptedModel::new([
        accepted,
        tool_call("refused", IMPROVEMENT_TOOL_NAME, args),
        answer("Done."),
    ]);

    let outcome = run_prompt(
        &model,
        &RecordingRuntime::new(0),
        "Record the notes.",
        None,
        limits(3, 2),
    )
    .unwrap();
    let [note] = outcome.suggestions.as_slice() else {
        panic!("expected one suggestion")
    };
    assert_eq!(
        (&note.target, &note.summary, &note.evidence, &note.proposal),
        (&target, &summary, &evidence, &proposal)
    );
    assert_eq!(
        last_tool_results(&model),
        [
            "Recorded suggestion for the operator. Continue with the task, or finish.",
            "Suggestion not recorded: `evidence` is 2049 Unicode code points; the maximum is 2048. Fix it and call again, or continue.",
        ]
    );
    let events = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.improvement.suggested")],
    );
    let [event] = events.as_slice() else {
        panic!("expected one suggestion event")
    };
    for (field, value) in [
        ("suggestion.target", target),
        ("suggestion.summary", summary),
        ("suggestion.evidence", evidence),
        ("suggestion.proposal", proposal),
    ] {
        assert_eq!(event.field(field), Some(value.as_str()));
    }
    let refused = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.tool.rejected")],
    );
    assert!(
        capture
            .events_where(
                "dekopon_agent::audit",
                &[("audit.event", "agent.improvement.refused")]
            )
            .is_empty()
    );
    let [event] = refused.as_slice() else {
        panic!("expected one refusal event")
    };
    assert_eq!(event.field("gen_ai.tool.call.id"), Some("refused"));
    assert_eq!(event.field("error.type"), Some("field-too-long"));
}

#[test]
fn suggestions_across_messages_receive_unnumbered_receipts_and_events() {
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::prelude::*;

    let capture = CaptureLayer::workspace();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let runtime = RecordingRuntime::new(0);
    let mut history = History::default();
    for (message, ids) in [
        ("first message", ["s-1", "s-2"]),
        ("next message", ["s-3", "s-4"]),
    ] {
        let model = ScriptedModel::new([
            suggestion(ids[0], "gh.pull-request.read"),
            suggestion(ids[1], "gh.pull-request.comment"),
            answer("Done."),
        ]);
        let outcome = remember(&mut history, |prior| {
            run_prompt_session(
                &model,
                &runtime,
                SessionInputs::new(message, limits(3, 2)),
                prior,
            )
        })
        .expect("suggestions never fail a message");
        assert_eq!(outcome.answer, "Done.");
        assert_eq!(outcome.suggestions.len(), 2);
        assert_eq!(
            last_tool_results(&model),
            vec!["Recorded suggestion for the operator. Continue with the task, or finish."; 2]
        );
    }
    let events = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.improvement.suggested")],
    );
    assert_eq!(events.len(), 4);
    let fields = events
        .iter()
        .map(|event| {
            (
                event.field("gen_ai.tool.call.id"),
                event.field("suggestion.index"),
                event.field("suggestion.category"),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        fields,
        [
            (Some("s-1"), Some("1"), Some("capability")),
            (Some("s-2"), Some("2"), Some("capability")),
            (Some("s-3"), Some("1"), Some("capability")),
            (Some("s-4"), Some("2"), Some("capability")),
        ]
    );
}

#[test]
fn runaway_suggestions_in_one_execution_are_refused_without_recording_more_notes() {
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::prelude::*;

    let spans = dekopon_test_support::ExportedSpans::default();
    let capture = CaptureLayer::workspace();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .with(spans.layer())
        .set_default();
    let model = ScriptedModel::new(
        (1..=12)
            .map(|index| suggestion(&format!("s-{index}"), "gh.issue.read"))
            .chain([answer("Done.")]),
    );
    let outcome = run_prompt(
        &model,
        &RecordingRuntime::new(0),
        "do the thing",
        None,
        limits(13, 2),
    )
    .expect("the runaway stop preserves the answer");
    assert_eq!(outcome.answer, "Done.");
    assert_eq!(outcome.suggestions.len(), 10);
    let results = last_tool_results(&model);
    assert_eq!(results.len(), 12);
    assert_eq!(
        &results[10..],
        &["No more notes this message; this one was not recorded. Continue with the task."; 2]
    );
    let events = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.improvement.suggested")],
    );
    assert_eq!(events.len(), 10);
    assert_eq!(events.last().unwrap().field("suggestion.index"), Some("10"));
    for id in ["s-11", "s-12"] {
        let span = spans
            .find(
                "tool.call",
                &[
                    ("gen_ai.tool.call.id", id),
                    ("error.type", "session-limit"),
                    ("outcome", "over_limit"),
                ],
            )
            .unwrap();
        assert_eq!(span.status, opentelemetry::trace::Status::Unset);
    }
    let refused = capture.events_where(
        "dekopon_agent::audit",
        &[("audit.event", "agent.improvement.refused")],
    );
    assert_eq!(
        refused
            .iter()
            .map(|event| (event.field("gen_ai.tool.call.id"), event.field("reason"),))
            .collect::<Vec<_>>(),
        [
            (Some("s-11"), Some("session-limit")),
            (Some("s-12"), Some("session-limit")),
        ]
    );
}

#[test]
fn invalid_suggestions_still_count_after_the_quota_is_full() {
    let model = ScriptedModel::new(
        (1..=10)
            .map(|index| suggestion(&format!("s-{index}"), "gh.issue.read"))
            .chain((11..=16).map(|index| suggestion(&format!("s-{index}"), ""))),
    );
    let result = run_prompt(&model, &RecordingRuntime::new(0), "go", None, limits(16, 2));
    assert!(matches!(result, Err(PromptError::InvalidSuggestion { .. })));
    assert_eq!(model.observed_messages.lock().len(), 13);
    assert!(
        last_tool_results(&model)
            .last()
            .unwrap()
            .contains("`target` must not be empty")
    );
}
