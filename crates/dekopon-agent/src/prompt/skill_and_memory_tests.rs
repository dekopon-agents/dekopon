use serde_json::json;

use crate::memory_tools::{FORGET_TOOL_NAME, MemoryRefusal};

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

pub(super) struct LocalMemory(pub(super) crate::memory_tools::Target);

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
            (self.0, "summary", Some((0, 4)))
        );
        Ok(crate::memory_tools::MemoryRead::Replay("text".into()))
    }
    fn set_pin(
        &self,
        _: crate::memory_tools::Target,
        representation: &str,
    ) -> Result<String, MemoryRefusal> {
        if representation == "unavailable" {
            return Err(MemoryRefusal::RecordIneligible);
        }
        if representation == "bogus" {
            return Err(MemoryRefusal::UnknownRepresentation {
                available: vec![crate::memory_tools::Rung::Native],
            });
        }
        Ok("pinned".into())
    }
    fn clear_pin(&self, _: Option<crate::memory_tools::Target>) -> Result<String, MemoryRefusal> {
        Ok("cleared".into())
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
            tool_call(
                "forget",
                FORGET_TOOL_NAME,
                json!({"topic": "the deploy", "recordIds": [record]}),
            ),
            decline(json!({})),
            answer("I forgot the deploy."),
        ]);
        let outcome = run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            SessionInputs::new("forget the deploy", limits(4, 4))
                .with_optional_reply()
                .with_memory_tools(&LocalMemory(crate::memory_tools::Target::Record(7))),
            &[],
        )
        .0
        .expect("the turn ends");
        assert_eq!(outcome.disposition, disposition, "record {record}");
    }
}

#[test]
fn a_forget_without_a_topic_or_a_record_is_refused_before_it_runs() {
    for (topic, records, named) in [
        (" ", json!([7]), &["topic"][..]),
        ("the deploy", json!([]), &["recordIds"]),
        ("", json!([]), &["topic", "recordIds"]),
    ] {
        let model = ScriptedModel::new([
            tool_call(
                "forget",
                FORGET_TOOL_NAME,
                json!({"topic": topic, "recordIds": records}),
            ),
            answer("done"),
        ]);
        run_prompt_session(
            &model,
            &RecordingRuntime::new(0),
            SessionInputs::new("forget the deploy", limits(2, 2))
                .with_memory_tools(&LocalMemory(crate::memory_tools::Target::Record(7))),
            &[],
        )
        .0
        .expect("the refusal is fed back");
        let results = last_tool_results(&model);
        assert_ne!(results, ["forgotten"]);
        assert!(
            named.iter().all(|field| results[0].contains(field)),
            "{results:?}"
        );
    }
}

#[test]
fn one_shot_offers_no_memory_tools_and_journal_session_dispatches_reads() {
    let runtime = RecordingRuntime::new(0);
    let one_shot = ScriptedModel::new([
        tool_call(
            "read-1",
            "read_memory_record",
            json!({"recordId":7,"representationId":"summary","range":[0,4]}),
        ),
        answer("done"),
    ]);
    let outcome = run_prompt_session(
        &one_shot,
        &runtime,
        SessionInputs::new("hi", limits(2, 2)),
        &[],
    )
    .0
    .unwrap();
    assert_eq!(outcome.answer, "done");
    assert!(last_tool_results(&one_shot)[0].contains("no tool by that name"));
    assert!(one_shot.observed_tools.lock()[0].iter().all(|tool| {
        !tool.name.ends_with("memory_record") && !tool.name.ends_with("memory_pin")
    }));

    let model = ScriptedModel::new([
        tool_call(
            "read",
            "read_memory_record",
            json!({"recordId":7,"representationId":"summary","range":[0,4]}),
        ),
        answer("done"),
    ]);
    run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("hi", limits(2, 2))
            .with_memory_tools(&LocalMemory(crate::memory_tools::Target::Record(7))),
        &[],
    )
    .0
    .expect("read");
    assert_eq!(last_tool_results(&model), vec!["text"]);
    let offered = model.observed_tools.lock();
    for expected in crate::memory_tools::tools(
        crate::memory_tools::AttachmentTargets::Off,
        crate::memory_tools::Forgetting::Off,
    ) {
        assert_eq!(
            offered[0].iter().find(|tool| tool.name == expected.name),
            Some(&expected)
        );
    }
    drop(offered);
    let asset = dekopon_core::AssetNumber::try_from(8).unwrap();
    let model = ScriptedModel::new([
        tool_call(
            "read-asset",
            "read_memory_record",
            json!({"asset":8,"representationId":"summary","range":[0,4]}),
        ),
        answer("done"),
    ]);
    run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("hi", limits(2, 2))
            .with_memory_tools(&LocalMemory(crate::memory_tools::Target::Asset(asset))),
        &[],
    )
    .0
    .expect("asset read");
    assert_eq!(last_tool_results(&model), vec!["text"]);
}

#[test]
fn malformed_memory_calls_get_field_and_target_guidance() {
    let runtime = RecordingRuntime::new(0);
    for (tool, arguments, guidance) in [
        (
            "clear_memory_pin",
            json!({"recordId":"other"}),
            "recordId must be a number",
        ),
        (
            "read_memory_record",
            json!({"recordId":7,"asset":8,"representationId":"summary"}),
            "attachment memory is off",
        ),
        (
            "read_memory_record",
            json!({"representationId":"summary"}),
            "select exactly one",
        ),
        (
            "set_memory_pin",
            json!({"recordId":7}),
            "missing field `representationId`",
        ),
        (
            "clear_memory_pin",
            json!({"extra":7}),
            "unknown field `extra`",
        ),
    ] {
        let model = ScriptedModel::new([tool_call("bad-target", tool, arguments), answer("done")]);
        let outcome = run_prompt_session(
            &model,
            &runtime,
            SessionInputs::new("hi", limits(2, 2))
                .with_memory_tools(&LocalMemory(crate::memory_tools::Target::Record(7))),
            &[],
        )
        .0
        .unwrap();
        assert_eq!(outcome.answer, "done");
        let feedback = last_tool_results(&model);
        assert!(
            feedback[0].contains(tool) && feedback[0].contains(guidance),
            "{feedback:?}"
        );
    }
}

#[test]
fn repeated_invalid_memory_and_skill_values_stop_before_the_step_limit() {
    let (_root, skill) = mounted_skill();
    let skills = [skill];
    let memory = LocalMemory(crate::memory_tools::Target::Record(7));
    for (tool, arguments, guidance) in [
        (
            "read_memory_record",
            json!({"recordId":7,"representationId":"native","range":[5,2]}),
            "range unavailable",
        ),
        (
            "set_memory_pin",
            json!({"recordId":7,"representationId":"bogus"}),
            "eligible representation IDs: native",
        ),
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
            SessionInputs::new("review", limits(100, 32))
                .with_memory_tools(&memory)
                .with_skills(&skills),
            &[],
        );
        assert_eq!(
            model.observed_messages.lock().len(),
            3,
            "{tool}: {arguments}"
        );
        assert!(matches!(
            result,
            Err(PromptError::InvalidMemory(
                MemoryRefusal::Range { .. } | MemoryRefusal::UnknownRepresentation { .. }
            ) | PromptError::UnknownSkill
                | PromptError::UnknownSkillResource)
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
fn invalid_record_ids_and_suggestion_values_share_the_rejection_limit() {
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
            .with_memory_tools(&LocalMemory(crate::memory_tools::Target::Record(7))),
        &[],
    );
    assert!(
        matches!(result, Err(PromptError::InvalidArguments {tool, ..}) if tool == "clear_memory_pin")
    );
    let feedback = last_tool_results(&model);
    assert_eq!(feedback.len(), 2);
    assert!(feedback[0].contains("recordId must be a number"));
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
