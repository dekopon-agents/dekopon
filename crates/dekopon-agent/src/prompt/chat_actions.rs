use dekopon_process::{CallBudget, Limits, TreeContext};
use dekopon_shell::{CapabilityCallResult, CapabilityInvoker, CommandProposal, Questions, Streams};
use serde_json::json;
use std::time::{Duration, SystemTime};
use time::macros::datetime;

use super::{
    DECLINE_AFTER_WORK_RESULT, Item, Mutex, ReplyDisposition, ScriptedModel, SessionInputs, answer,
    decline, limits, run_prompt_session, script_call,
};
use crate::{
    ShellRuntime,
    wake::{
        CancelledWake, ListedWake, Subscribed, SubscriptionSummary, WakeId, WakeList, WakeRefusal,
        WakeRegistrar, WakeRequest, WakeSummary,
    },
};

#[derive(Default)]
pub(super) struct Chat {
    pending: Mutex<Option<WakeSummary>>,
    unanswered: bool,
    pub(super) questions: Questions,
    invoked: Mutex<Vec<String>>,
}

impl CapabilityInvoker for Chat {
    fn granted(&self) -> Vec<String> {
        [
            "gateway-actions.ask",
            "gateway-actions.schedule-wake",
            "gateway-actions.list-wakes",
            "gateway-actions.cancel-wake",
        ]
        .map(str::to_owned)
        .into()
    }

    fn questions(&self) -> Option<&Questions> {
        Some(&self.questions)
    }

    fn wakes(&self) -> Option<&dyn WakeRegistrar> {
        Some(self)
    }

    fn invoke(
        &self,
        proposal: CommandProposal,
        _: Streams,
        _: &TreeContext,
    ) -> CapabilityCallResult {
        assert_eq!(proposal.input, json!({}));
        self.invoked.lock().push(proposal.capability);
        if self.unanswered {
            CapabilityCallResult::Unanswered {
                reason: "lost reply".into(),
            }
        } else {
            CapabilityCallResult::Succeeded
        }
    }
}

impl WakeRegistrar for Chat {
    fn subscribe(
        &self,
        _: crate::wake::SubscriptionRequest,
        _: &TreeContext,
    ) -> Result<Subscribed, WakeRefusal> {
        panic!("only a one-shot wake should reach the registrar")
    }

    fn list_subscriptions(&self) -> Result<Vec<SubscriptionSummary>, WakeRefusal> {
        Ok(Vec::new())
    }

    fn cancel_subscription(
        &self,
        _id: WakeId,
        _: Option<&dekopon_core::github::GithubLink>,
    ) -> Result<CancelledWake, WakeRefusal> {
        Err(WakeRefusal::NotFound)
    }

    fn schedule(&self, request: WakeRequest, _: &TreeContext) -> Result<WakeSummary, WakeRefusal> {
        let now = SystemTime::from(datetime!(2026-12-23 03:00 UTC));
        let (note, after) = match request {
            WakeRequest::Once { note, when } => (note, when.delay(now)?),
            WakeRequest::Repeat { .. } | WakeRequest::Watch { .. } | WakeRequest::Digest { .. } => {
                panic!("only a one-shot wake should reach the registrar");
            }
        };
        let mut pending = self.pending.lock();
        assert!(pending.is_none(), "this stand-in holds one reminder");
        let summary = WakeSummary {
            id: WakeId(1),
            note,
            due_at: now + after,
            due_in: after,
            watch: None,
        };
        *pending = Some(summary.clone());
        Ok(summary)
    }

    fn list(&self) -> WakeList {
        let pending = self.pending.lock();
        WakeList::AllChats(pending.iter().cloned().map(ListedWake::Ahead).collect())
    }

    fn cancel(&self, id: WakeId) -> Result<CancelledWake, WakeRefusal> {
        let mut pending = self.pending.lock();
        if pending.as_ref().is_some_and(|wake| wake.id == id) {
            *pending = None;
            Ok(CancelledWake::BeforeItsTurn)
        } else {
            Err(WakeRefusal::NotFound)
        }
    }
}

pub(super) fn runtime() -> ShellRuntime<Chat> {
    ShellRuntime {
        invoker: Chat::default(),
        limits: Limits::default(),
        calls: CallBudget::new(4),
        threads: dekopon_test_support::shell_threads(),
    }
}

#[test]
fn asking_stops_even_a_nested_script_but_sibling_calls_finish_before_the_turn_ends() {
    for script in [
        "ask 'Which output?' Text JSON CSV XML; wake at 1s wrong",
        "choose() { ask 'Which output?' Text JSON CSV XML; }; choose && wake at 1s wrong",
        "echo $(ask 'Which output?' Text JSON CSV XML); wake at 1s wrong",
        "ask 'Which output?' Text JSON CSV XML | cat; wake at 1s wrong",
    ] {
        let runtime = runtime();
        let mut batch = script_call("ask", script);
        batch
            .tool_calls
            .extend(script_call("beside", "wake at 'in 2h' later").tool_calls);
        let model = ScriptedModel::new([batch]);
        let inputs = SessionInputs::new("export", limits(1, 4));
        let (result, captured) = run_prompt_session(&model, &runtime, inputs, &[]);
        let outcome = result.unwrap();
        assert_eq!(outcome.answer, "Which output?\nText / JSON / CSV / XML");
        assert_eq!(outcome.script_calls, 2);
        assert_eq!(outcome.capability_invocations, 2);
        assert_eq!(
            *runtime.invoker.invoked.lock(),
            ["gateway-actions.ask", "gateway-actions.schedule-wake"]
        );
        let pending = runtime.invoker.pending.lock().clone().unwrap();
        assert_eq!(pending.note, "later");
        assert_eq!(pending.due_in, Duration::from_secs(7200));
        assert_eq!(
            captured
                .unwrap()
                .original
                .iter()
                .filter(|item| matches!(item, Item::Exchange(_)))
                .count(),
            2
        );
        assert_eq!(
            runtime.invoker.questions.take().unwrap().question.choices,
            ["Text", "JSON", "CSV", "XML"]
        );
    }
}

#[test]
fn calls_spent_before_the_session_leave_a_first_turn_decline_available() {
    let runtime = runtime();
    runtime.calls.charge().unwrap();
    let model = ScriptedModel::new([decline(json!({}))]);
    let inputs = SessionInputs::new("side talk", limits(4, 4)).with_optional_reply();
    let outcome = run_prompt_session(&model, &runtime, inputs, &[]).0.unwrap();
    assert_eq!(outcome.disposition, ReplyDisposition::Suppress);
    assert_eq!(outcome.capability_invocations, 1);
}

#[test]
fn only_an_unanswered_wake_call_forces_a_reply() {
    for (unanswered, disposition) in [
        (false, ReplyDisposition::Suppress),
        (true, ReplyDisposition::Send),
    ] {
        let mut runtime = runtime();
        runtime.invoker.unanswered = unanswered;
        let model = ScriptedModel::new([
            script_call("reminder", "wake at 120s 'probe ping'"),
            decline(json!({})),
            answer("I lost the reply."),
        ]);
        let inputs = SessionInputs::new("maybe remind me", limits(4, 4)).with_optional_reply();
        let outcome = run_prompt_session(&model, &runtime, inputs, &[]).0.unwrap();
        assert_eq!(outcome.disposition, disposition);
        assert_eq!(outcome.capability_invocations, 1);
        assert_eq!(runtime.invoker.pending.lock().is_none(), unanswered);
        assert_eq!(
            model
                .tool_messages()
                .iter()
                .any(|message| message == DECLINE_AFTER_WORK_RESULT),
            unanswered
        );
    }
}

#[test]
fn invalid_arguments_never_reach_the_broker() {
    use super::ScriptRuntime as _;
    let runtime = runtime();
    for script in [
        "ask '?' one",
        "ask '?' a b c d e",
        "ask '?' a ' a '",
        "ask '?' a ' '",
        "ask ' ' a b",
        "ask '?' a b --link javascript:bad",
        "ask '?' a b --link https://name@example.org/",
        "ask '?' a b --user other",
        "ask '?' 'two\nlines' b",
        &format!("ask '?' a {}", "b".repeat(76)),
        &format!("ask '?' a b --snippet {}", "s".repeat(1501)),
        &format!("ask {} a b", "q".repeat(1001)),
        "wake list extra",
        "wake cancel -1",
        "wake at 'in 0s' test",
        "wake at 18446744073709551615d test",
        "wake when true --every 1m test",
        "wake every 4294967296s test",
        "wake subscriptions cancel",
    ] {
        let result = runtime.run_script(script, None);
        assert_eq!(
            result.exit_code,
            dekopon_process::ExitCode::SYNTAX,
            "{script}: {result:?}"
        );
        assert!(result.output.contains("--help"), "{script}: {result:?}");
    }
    assert!(runtime.invoker.invoked.lock().is_empty());
    assert!(runtime.invoker.questions.take().is_none());
}

#[test]
fn invalid_watches_explain_the_supported_forms_without_invoking_or_asking() {
    use super::ScriptRuntime as _;
    let runtime = runtime();
    let repo = "https://github.com/owner/repo";
    for form in [
        "owner/repo#42".to_owned(),
        "https://example.org/owner/repo/pull/42".to_owned(),
        repo.to_owned(),
        format!("{repo}/pulls"),
        format!("{repo}/issues"),
        format!("{repo}/blob/main/file"),
        format!("{repo}/commit/abc"),
        format!("{repo}/tree/"),
        format!("{repo}/commits/%FF"),
        format!("{repo}/tree/main?filter=all"),
        format!("{repo}/actions/workflows/"),
        format!("{repo}/actions/workflows/sub%2Fci.yml"),
        format!("{repo}/pull/42?filter=all"),
        format!("{repo}/issues/0"),
        format!("{repo}/actions/runs/1/attempts/0"),
        format!("{repo}/actions/runs/1#job"),
        format!("{repo}/pull/1 ").repeat(17),
    ] {
        let result = runtime.run_script(&format!("wake on {form} check"), None);
        assert_eq!(
            result.exit_code,
            dekopon_process::ExitCode::SYNTAX,
            "{form}"
        );
        for hint in [
            "1 to 16",
            "/pull/42",
            "/issues/42",
            "/actions/runs/981[/attempts/2]",
            "/actions/workflows/ci.yml",
            "/tree/main",
            "/commits/main",
        ] {
            assert!(result.output.contains(hint), "{form}: {result:?}");
        }
    }
    for (link, filter, hint) in [
        ("issues/42", "conclusion=success", "needs a pull request"),
        ("tree/main", "branch=other", "needs a workflow"),
        ("pull/42", "branch=main", "needs a workflow"),
        ("actions/workflows/ci.yml", "branch=", "Use --where branch"),
        (
            "actions/workflows/ci.yml",
            "branch=main --where branch=other",
            "at most once",
        ),
        ("pull/42", "status=completed", "Use --where"),
        ("pull/42", "conclusion=success,", "Use --where"),
    ] {
        let result = runtime.run_script(
            &format!("wake on {repo}/{link} check --where {filter}"),
            None,
        );
        assert_eq!(result.exit_code, dekopon_process::ExitCode::SYNTAX);
        assert!(result.output.contains(hint), "{result:?}");
    }
    for links in [
        format!("{repo}/issues/42"),
        format!("{repo}/actions/runs/981"),
        format!("{repo}/issues/42 {repo}/actions/runs/981"),
    ] {
        let result = runtime.run_script(&format!("wake on {links} --script 'exit 1' check"), None);
        assert_eq!(result.exit_code, dekopon_process::ExitCode::SYNTAX);
        assert!(
            result.output.contains(
                "--script needs a pull request, workflow or branch. Leave it off or add a /pull/42 link."
            ),
            "{result:?}"
        );
    }
    for (old, flag) in [
        ("Owner/Repo#42", " --asked"),
        ("https://github.com/owner/repo/pull/42", ""),
    ] {
        let result = runtime.run_script(&format!("wake pr {old} \"don't miss it\"{flag}"), None);
        assert_eq!(result.exit_code, dekopon_process::ExitCode::SYNTAX);
        assert!(
            result
                .output
                .contains(&format!("wake on {repo}/pull/42 'don'\\''t miss it'{flag}")),
            "{result:?}"
        );
    }
    assert!(runtime.invoker.invoked.lock().is_empty());
    assert!(runtime.invoker.questions.take().is_none());
}

#[test]
fn a_clock_time_is_confirmed_and_listed_in_utc_beside_how_long_it_is() {
    use super::ScriptRuntime as _;
    for when in [
        "2026-12-24T09:00-0500",
        "2026-12-24T09:00-05:00",
        "2026-12-24T14:00Z",
        "2026-12-24T19:45:00+05:45",
        "'in 35h'",
    ] {
        let script = format!("wake at {when} 'Post the standup.'; wake list");
        let output = runtime().run_script(&script, None).output;
        let shown = "wake 1: due 2026-12-24T14:00:00Z, in 1day 11h\nnote: Post the standup.";
        assert_eq!(
            output,
            format!("Scheduled.\n{shown}\n{shown}\nUse wake subscriptions to see GitHub watches."),
            "{when}"
        );
    }
}

#[test]
fn a_time_or_duration_that_could_be_misread_is_refused_with_what_to_type() {
    use super::ScriptRuntime as _;
    let letters = "end a duration in s, m, h or d, such as 30s, 5m, 2h or 1d";
    let delay = "end a delay in s, m, h or d, such as 'in 2h', or give a date, time";
    let offset = "give a date, time and UTC offset, such as 2026-12-24T09:00-05:00";
    let past = "that time was 13h ago; give one still to come";
    for (script, expected) in [
        ("wake at 9 note", delay),
        ("wake at 0900 note", delay),
        ("wake every 9 note", letters),
        ("wake when 'exit 1' --every 9 --for 1h note", letters),
        ("wake at 09:00 note", offset),
        ("wake at 2026-12-24 note", offset),
        ("wake at 2026-12-24T09:00 note", offset),
        ("wake every 1d note --from 2026-12-24T09:00", offset),
        ("wake at 2026-12-22T09:00-05:00 note", past),
    ] {
        let runtime = runtime();
        let result = runtime.run_script(script, None);
        assert_ne!(result.exit_code, dekopon_process::ExitCode::SUCCESS);
        assert!(result.output.contains(expected), "{script}: {result:?}");
        assert!(
            result.output.contains("wake --help"),
            "{script}: {result:?}"
        );
        assert!(runtime.invoker.pending.lock().is_none());
    }
}

#[test]
fn a_script_can_list_and_cancel_its_reminder() {
    use super::ScriptRuntime as _;
    let runtime = runtime();
    let result = runtime.run_script(
        "wake at 'in 2h' 'Ask whether the import finished.'; wake list; wake cancel 1; wake list",
        None,
    );
    assert_eq!(result.exit_code, dekopon_process::ExitCode::SUCCESS);
    assert_eq!(
        result
            .output
            .matches("Ask whether the import finished.")
            .count(),
        2
    );
    assert!(
        result.output.ends_with(
            "Cancelled wake 1.\nNo pending wakes.\nUse wake subscriptions to see GitHub watches."
        ),
        "{result:?}"
    );
    assert_eq!(
        *runtime.invoker.invoked.lock(),
        [
            "gateway-actions.schedule-wake",
            "gateway-actions.list-wakes",
            "gateway-actions.cancel-wake",
            "gateway-actions.list-wakes"
        ]
    );
    assert!(runtime.invoker.pending.lock().is_none());
}

#[test]
fn a_second_question_cannot_replace_the_first() {
    use super::ScriptRuntime as _;
    let runtime = runtime();
    let help = runtime.run_script("ask --help", None);
    assert_eq!(help.exit_code, dekopon_process::ExitCode::SUCCESS);
    let example = help
        .output
        .lines()
        .find_map(|line| line.strip_prefix("Example: "))
        .unwrap();
    let result = runtime.run_script(example, None);
    assert_eq!(result.exit_code, dekopon_process::ExitCode::SUCCESS);
    let duplicate = runtime.run_script("ask Replace? Yes No", None);
    assert_eq!(duplicate.exit_code, dekopon_process::ExitCode::SYNTAX);
    assert!(duplicate.output.contains("a question is already pending"));
    assert_eq!(
        runtime.invoker.questions.take().unwrap().question.choices,
        ["November", "December so far"]
    );
}

#[test]
fn spending_the_last_call_does_not_turn_a_grant_into_a_denial() {
    use super::ScriptRuntime as _;
    for command in ["ask Decide Yes No", "wake list"] {
        let mut runtime = runtime();
        runtime.calls = CallBudget::new(1);
        let result = runtime.run_script(&format!("wake list; {command}"), None);
        assert_eq!(
            result.exit_code,
            dekopon_process::ExitCode::SYNTAX,
            "{result:?}"
        );
        assert!(
            result
                .output
                .contains("capability-call budget of 1 is spent")
        );
        assert_eq!(
            *runtime.invoker.invoked.lock(),
            ["gateway-actions.list-wakes"]
        );
        assert!(runtime.invoker.questions.take().is_none());
    }
}
