use serde_json::json;

use crate::memory_tools::{MemoryRefusal, Target};
use std::sync::Arc;

use super::{
    IMPROVEMENT_TOOL_NAME, PromptError, RecordingRuntime, ReplyDisposition, SKILL_TOOL_NAME,
    ScriptedModel, SessionInputs, answer, decline, last_tool_results, limits, mounted_skill,
    run_prompt_session, script_call, tool_call,
};

#[test]
fn mounted_skills_are_listed_by_summary_and_read_on_demand() {
    let (_root, skill) = mounted_skill();
    let skills = vec![skill];
    let model = ScriptedModel::new([
        tool_call(
            "read-1",
            SKILL_TOOL_NAME,
            json!({"name": "pull-request-review"}),
        ),
        tool_call(
            "read-2",
            SKILL_TOOL_NAME,
            json!({"name": "pull-request-review", "resource": "references/checklist.md"}),
        ),
        tool_call(
            "read-3",
            SKILL_TOOL_NAME,
            json!({"name": "pull-request-review"}),
        ),
        answer("Reviewed."),
    ]);
    let runtime = RecordingRuntime::new(0);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("review PR 7", limits(5, 2))
            .with_system(Some("Be concise."))
            .with_skills(&skills),
        &[],
    )
    .0
    .expect("skill reads are recoverable model turns");

    assert_eq!(outcome.answer, "Reviewed.");
    let roles = model.first_roles();
    assert_eq!(roles[0], ("system", "Be concise.".to_owned()));
    assert_eq!(roles[1].0, "system");
    assert!(
        roles[1]
            .1
            .contains("- pull-request-review: Use when reviewing a pull request."),
        "{}",
        roles[1].1
    );
    assert!(
        !roles[1].1.contains("Read the diff before commenting"),
        "the body must not ride the listing: {}",
        roles[1].1
    );
    assert_eq!(roles[2], ("user", "review PR 7".to_owned()));
    let tools = model.observed_tools.lock();
    assert!(
        tools[0].iter().any(|tool| tool.name == SKILL_TOOL_NAME),
        "the read tool is offered when a skill is mounted"
    );
    drop(tools);

    let results = last_tool_results(&model);
    assert!(
        results[0].starts_with("# Skill: pull-request-review"),
        "{}",
        results[0]
    );
    assert!(
        results[0].contains("Read the diff before commenting."),
        "{}",
        results[0]
    );
    assert!(
        results[0].contains("references/checklist.md"),
        "{}",
        results[0]
    );
    assert_eq!(
        results[1],
        "# pull-request-review/references/checklist.md\n\n- every write has a capability\n"
    );
    assert!(
        results[2].contains("already in this conversation"),
        "{}",
        results[2]
    );
    assert!(
        runtime.scripts.lock().is_empty(),
        "reading a skill runs no script and spends no capability budget"
    );
}

#[test]
fn an_unknown_skill_or_resource_is_a_refusal_the_model_reads() {
    let (_root, skill) = mounted_skill();
    let skills = vec![skill];
    let model = ScriptedModel::new([
        tool_call("read-1", SKILL_TOOL_NAME, json!({"name": "release-notes"})),
        tool_call(
            "read-2",
            SKILL_TOOL_NAME,
            json!({"name": "pull-request-review", "resource": "scripts/none.sh"}),
        ),
        answer("Working without it."),
    ]);
    let runtime = RecordingRuntime::new(0);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("review", limits(4, 2)).with_skills(&skills),
        &[],
    )
    .0
    .expect("a wrong name is recoverable");

    assert_eq!(outcome.answer, "Working without it.");
    let results = last_tool_results(&model);
    assert!(
        results[0].contains("Mounted skills: pull-request-review."),
        "{}",
        results[0]
    );
    assert!(
        results[1].contains("has no resource by that path"),
        "{}",
        results[1]
    );
    assert!(
        results[1].contains("references/checklist.md"),
        "{}",
        results[1]
    );
}

#[test]
fn a_session_without_skills_offers_no_listing_and_no_tool() {
    let read = |id: &str| tool_call(id, SKILL_TOOL_NAME, json!({"name": "pull-request-review"}));
    let model = ScriptedModel::new([read("read-1"), read("read-2"), answer("done")]);
    let runtime = RecordingRuntime::new(0);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("review", limits(3, 2)).with_system(Some("Be concise.")),
        &[],
    )
    .0
    .unwrap();
    assert_eq!(outcome.answer, "done");
    assert_eq!(last_tool_results(&model).len(), 2);
    assert!(
        last_tool_results(&model)
            .iter()
            .all(|text| text.contains("no tool by that name"))
    );
    let roles = model.first_roles();
    assert_eq!(roles.len(), 2, "no listing was added: {roles:?}");
    let tools = model.observed_tools.lock();
    assert!(tools[0].iter().all(|tool| tool.name != SKILL_TOOL_NAME));
}

struct LocalMemory(Target);

impl crate::memory_tools::MemoryTools for LocalMemory {
    fn attachment_targets(&self) -> crate::memory_tools::AttachmentTargets {
        match self.0 {
            crate::memory_tools::Target::Record(_) => crate::memory_tools::AttachmentTargets::Off,
            crate::memory_tools::Target::Asset(_) => crate::memory_tools::AttachmentTargets::On,
        }
    }
    fn read(
        &self,
        id: crate::memory_tools::Target,
        representation: &str,
        range: Option<(u64, u64)>,
    ) -> Result<crate::memory_tools::MemoryRead, MemoryRefusal> {
        if range == Some((5, 2)) {
            return Err(MemoryRefusal::Range { len: 8 });
        }
        assert_eq!(
            (id, representation, range),
            (self.0, "summary-1", Some((0, 4)))
        );
        Ok(crate::memory_tools::MemoryRead::Replay("text".into()))
    }
    fn set_pin(&self, target: Target, representation: &str) -> Result<String, MemoryRefusal> {
        assert_eq!(target, self.0);
        if representation == "bogus" {
            return Err(MemoryRefusal::UnknownRepresentation {
                available: vec![crate::memory_tools::Rung::Native],
            });
        }
        Ok("pinned".into())
    }
    fn clear_pin(&self, target: Option<Target>) -> Result<String, MemoryRefusal> {
        Ok(match target {
            Some(target) => {
                assert_eq!(target, self.0);
                "cleared one"
            }
            None => "cleared all",
        }
        .into())
    }
    fn forgetting(&self) -> crate::memory_tools::Forgetting {
        crate::memory_tools::Forgetting::On
    }
    fn find(&self, _: &[String]) -> Result<String, MemoryRefusal> {
        Ok("found".into())
    }
    fn forget(
        &self,
        _: &str,
        records: &[u64],
    ) -> Result<crate::memory_tools::Forgotten, MemoryRefusal> {
        Ok(crate::memory_tools::Forgotten {
            text: "forgotten".into(),
            removed: records.iter().filter(|record| **record == 7).count(),
        })
    }
}

#[test]
fn a_turn_that_removed_a_record_cannot_end_silently() {
    for (record, disposition) in [(7, ReplyDisposition::Send), (8, ReplyDisposition::Suppress)] {
        let model = ScriptedModel::new([
            script_call(
                "forget",
                &format!("record forget --topic 'the deploy' {record}"),
            ),
            decline(json!({})),
            answer("I forgot the deploy."),
        ]);
        let outcome = run_prompt_session(
            &model,
            &super::chat_actions::runtime(),
            SessionInputs::new("forget the deploy", limits(4, 4))
                .with_optional_reply()
                .with_memory_tools(Arc::new(LocalMemory(Target::Record(7)))),
            &[],
        )
        .0
        .expect("the turn ends");
        assert_eq!(outcome.disposition, disposition, "record {record}");
    }
}

#[test]
fn record_usage_and_journal_refusals_reach_the_script_caller() {
    for (script, guidance) in [
        ("record forget --topic ' ' 7", "give --topic"),
        ("record forget --topic deploy", "at least one record"),
        ("record find ' '", "non-empty search term"),
        (
            "record read --asset 8 summary-1",
            "attachment memory is off",
        ),
        ("record pin 7 bogus", "eligible representation IDs: native"),
        ("record unpin 7 other", "check the action"),
        ("record read 7 native --range 5 2", "range unavailable"),
    ] {
        let model = ScriptedModel::new([script_call("bad", script), answer("done")]);
        run_prompt_session(
            &model,
            &super::chat_actions::runtime(),
            SessionInputs::new("hi", limits(2, 2))
                .with_memory_tools(Arc::new(LocalMemory(Target::Record(7)))),
            &[],
        )
        .0
        .unwrap();
        let feedback = last_tool_results(&model);
        assert!(
            feedback[0].contains(guidance)
                && feedback[0].contains("record --help")
                && !feedback[0].contains("[exit code: 0]"),
            "{feedback:?}"
        );
    }
}

#[test]
fn one_shot_offers_no_memory_tools_and_journal_sessions_only_advertise_record() {
    let runtime = RecordingRuntime::new(0);
    for journal in [false, true] {
        let model = ScriptedModel::new([answer("done")]);
        let mut inputs = SessionInputs::new("hi", limits(2, 2));
        if journal {
            inputs = inputs.with_memory_tools(Arc::new(LocalMemory(Target::Record(7))));
        }
        run_prompt_session(&model, &runtime, inputs, &[]).0.unwrap();
        let offered = model.observed_tools.lock();
        assert_eq!(offered[0][0].description.contains("record --help"), journal);
        assert!(offered[0].iter().all(|tool| !tool.name.contains("memory")));
    }
}

#[test]
fn record_help_and_ranged_reads_follow_the_conversation_targets() {
    let asset = dekopon_core::AssetNumber::try_from(8).unwrap();
    for target in [Target::Record(7), Target::Asset(asset)] {
        let model = ScriptedModel::new([
            script_call("help", "record --help"),
            script_call(
                "pins",
                &format!("record pin {target} metadata; record unpin {target}; record unpin"),
            ),
            script_call(
                "read",
                &format!("record read {target} summary-1 --range 0 4"),
            ),
            answer("done"),
        ]);
        let outcome = run_prompt_session(
            &model,
            &super::chat_actions::runtime(),
            SessionInputs::new("hi", limits(4, 2)).with_memory_tools(Arc::new(LocalMemory(target))),
            &[],
        )
        .0
        .unwrap();
        assert_eq!(outcome.capability_invocations, 0);
        let feedback = last_tool_results(&model);
        assert!(
            feedback[0].contains("Only when the person asks")
                && feedback[0].contains("Slack and the trace keep their own copies"),
            "{feedback:?}"
        );
        assert_eq!(
            feedback[0].contains("fetch_chat_asset"),
            target == Target::Asset(asset)
        );
        assert!(feedback[2].starts_with("text"), "{feedback:?}");
        assert!(
            feedback[1].contains("pinned")
                && feedback[1].contains("cleared one")
                && feedback[1].contains("cleared all"),
            "{feedback:?}"
        );
        let offered = model.observed_tools.lock();
        assert!(offered.iter().all(|tools| tools == &offered[0]));
    }
}

#[test]
fn repeated_invalid_skill_values_stop_before_the_step_limit() {
    let (_root, skill) = mounted_skill();
    let skills = [skill];
    for (tool, arguments, guidance) in [
        (
            SKILL_TOOL_NAME,
            json!({"name":"absent"}),
            "Mounted skills: pull-request-review",
        ),
        (
            SKILL_TOOL_NAME,
            json!({"name":"pull-request-review","resource":"absent"}),
            "references/checklist.md",
        ),
    ] {
        let model = ScriptedModel::new(
            (1..=8).map(|id| tool_call(&id.to_string(), tool, arguments.clone())),
        );
        let (result, _) = run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            SessionInputs::new("review", limits(100, 32)).with_skills(&skills),
            &[],
        );
        assert_eq!(
            model.observed_messages.lock().len(),
            3,
            "{tool}: {arguments}"
        );
        assert!(matches!(
            result,
            Err(PromptError::UnknownSkill | PromptError::UnknownSkillResource)
        ));
        let results = last_tool_results(&model);
        assert_eq!(results.len(), 2);
        assert!(
            results.iter().all(|text| text.contains(guidance)),
            "{results:?}"
        );
    }
}

#[test]
fn retired_memory_tools_and_invalid_suggestions_share_the_rejection_limit() {
    let runtime = RecordingRuntime::new(0);
    let model = ScriptedModel::new([
        tool_call(
            "read",
            "read_memory_record",
            json!({"recordId":"other","representationId":"native"}),
        ),
        tool_call(
            "note",
            IMPROVEMENT_TOOL_NAME,
            json!({
                "category":"wrong", "target":"x", "summary":"s", "evidence":"e", "proposal":"p", "confidence":"high"
            }),
        ),
        tool_call("clear", "clear_memory_pin", json!({"recordId":"other"})),
        answer("unreachable"),
    ]);
    let (result, _) = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("hi", limits(100, 2))
            .with_memory_tools(Arc::new(LocalMemory(Target::Record(7)))),
        &[],
    );
    assert!(matches!(result, Err(PromptError::UnknownTool(tool)) if tool == "clear_memory_pin"));
    let feedback = last_tool_results(&model);
    assert_eq!(feedback.len(), 2);
    assert!(feedback[0].contains("no tool by that name"));
    assert!(feedback[1].contains("`category`"));
}

#[test]
fn a_skill_call_with_an_extra_field_can_be_corrected_without_losing_prior_work() {
    let (_root, skill) = mounted_skill();
    let model = ScriptedModel::new([
        script_call("work", "echo hi"),
        tool_call(
            "read-1",
            SKILL_TOOL_NAME,
            json!({"name": "pull-request-review", "page": 2}),
        ),
        tool_call(
            "read-2",
            SKILL_TOOL_NAME,
            json!({"name": "pull-request-review"}),
        ),
        answer("review complete"),
    ]);
    let outcome = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("review", limits(4, 2)).with_skills(&[skill]),
        &[],
    )
    .0
    .unwrap();
    assert_eq!(outcome.answer, "review complete");
    let results = last_tool_results(&model);
    assert_eq!(results[0], "ran 7 bytes\n[exit code: 0]");
    assert!(results[1].contains("read_skill") && results[1].contains("resource"));
    assert!(results[2].starts_with("# Skill: pull-request-review"));
}
