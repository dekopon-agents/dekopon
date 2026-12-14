use std::time::Duration;

use dekopon_test_support::{CaptureLayer, Record};
use tracing_subscriber::layer::SubscriberExt as _;

use dekopon_shell::ScriptOutcome;
use serde_json::{Value, json};

use super::{
    AssistantTurn, DECLINE_AFTER_WORK_RESULT, ModelFunctionCall, ModelMessage, ModelToolCall,
    Mutex, PromptError, PromptOutcome, RecordingRuntime, ReplyDisposition, ScriptRuntime,
    ScriptedModel, SessionInputs, answer, decline, limits, run_prompt_session,
};
use crate::wake::{WAKE_TOOL_NAME, WakeId, WakeRefusal, WakeRegistrar, WakeRequest, WakeSummary};

#[derive(Default)]
struct PendingWake(Mutex<Option<WakeSummary>>);

impl WakeRegistrar for PendingWake {
    fn list_subscriptions(&self) -> Result<Vec<WakeSummary>, WakeRefusal> {
        Ok(Vec::new())
    }

    fn cancel_subscription(&self, _id: WakeId) -> Result<(), WakeRefusal> {
        Err(WakeRefusal::NotFound)
    }

    fn schedule(&self, request: WakeRequest) -> Result<WakeSummary, WakeRefusal> {
        let (note, after) = match request {
            WakeRequest::Once { note, after } => (note, after),
            WakeRequest::Watch { every, until, .. } if every > until => {
                return Err(WakeRefusal::Interval {
                    minimum: Duration::from_secs(60),
                });
            }
            WakeRequest::Repeat { .. } | WakeRequest::Watch { .. } | WakeRequest::Digest { .. } => {
                panic!("only a one-shot wake should reach the registrar");
            }
        };
        let mut pending = self.0.lock();
        if pending.is_some() {
            return Err(WakeRefusal::Full { maximum: 1 });
        }
        let summary = WakeSummary {
            id: WakeId(1),
            note,
            due_in: after,
            watch: None,
        };
        *pending = Some(summary.clone());
        Ok(summary)
    }

    fn list(&self) -> Vec<WakeSummary> {
        self.0.lock().iter().cloned().collect()
    }

    fn cancel(&self, id: WakeId) -> Result<(), WakeRefusal> {
        let mut pending = self.0.lock();
        if pending.as_ref().is_some_and(|wake| wake.id == id) {
            *pending = None;
            Ok(())
        } else {
            Err(WakeRefusal::NotFound)
        }
    }
}

fn wake_call(id: &str, arguments: &str) -> AssistantTurn {
    AssistantTurn::new(
        None,
        vec![ModelToolCall {
            id: id.into(),
            kind: "function".to_owned(),
            function: ModelFunctionCall {
                name: WAKE_TOOL_NAME.to_owned(),
                arguments: arguments.to_owned(),
            },
        }],
        None,
    )
}

const OBSERVED: &str = r#"{"action":"schedule","note":"probe ping","afterSeconds":120,"script":"","everySeconds":1,"forSeconds":1,"id":0}"#;
const LIST: &str = r#"{"action":"list"}"#;
const REPEAT_FIELDS: &str = "action, note, script, everySeconds, forSeconds";
const SCHEDULE_FIELDS: &str = "action, note, afterSeconds";

enum Expected {
    Scheduled,
    Listed,
    Cancelled,
    Rejected {
        fields: &'static str,
        cause: &'static str,
    },
}

const CASES: &[(&str, Expected)] = &[
    (OBSERVED, Expected::Scheduled),
    (
        r#"{"action":"list","note":"","afterSeconds":1,"script":"","everySeconds":0,"forSeconds":1,"id":0}"#,
        Expected::Listed,
    ),
    (
        r#"{"action":"cancel","note":"","afterSeconds":0,"script":"","everySeconds":1,"forSeconds":0,"id":1}"#,
        Expected::Cancelled,
    ),
    (
        r#"{"action":"watch","note":"probe","afterSeconds":1,"script":"true","everySeconds":60,"forSeconds":120,"id":0}"#,
        Expected::Rejected {
            fields: REPEAT_FIELDS,
            cause: "unknown field `afterSeconds`",
        },
    ),
    (
        r#"{"action":"digest","note":"probe","afterSeconds":1,"script":"true","everySeconds":86400,"forSeconds":172800,"id":0}"#,
        Expected::Rejected {
            fields: REPEAT_FIELDS,
            cause: "unknown field `afterSeconds`",
        },
    ),
    (
        r#"{"action":"listSubscriptions","note":"","afterSeconds":1,"script":"","everySeconds":1,"forSeconds":1,"id":0}"#,
        Expected::Rejected {
            fields: "action",
            cause: "unknown field `note`",
        },
    ),
    (
        r#"{"action":"cancelSubscription","note":"","afterSeconds":1,"script":"","everySeconds":1,"forSeconds":1,"id":1}"#,
        Expected::Rejected {
            fields: "action, id",
            cause: "unknown field `note`",
        },
    ),
    (
        r#"{"action":"schedule","note":"probe","afterSeconds":120,"script":"true","everySeconds":1,"forSeconds":1,"id":0}"#,
        Expected::Rejected {
            fields: SCHEDULE_FIELDS,
            cause: "unknown field `script`",
        },
    ),
    (
        r#"{"action":"schedule","afterSeconds":120,"script":"","everySeconds":1,"forSeconds":1,"id":0}"#,
        Expected::Rejected {
            fields: SCHEDULE_FIELDS,
            cause: "missing field `note`",
        },
    ),
    (
        r#"{"action":"schedule","script":"","note":"a","note":"b","afterSeconds":120}"#,
        Expected::Rejected {
            fields: SCHEDULE_FIELDS,
            cause: "duplicate field `note`",
        },
    ),
];

#[test]
fn strict_wake_calls_run_or_return_actionable_feedback() {
    let registrar = PendingWake::default();
    for &(arguments, ref expected) in CASES {
        let mut turns = vec![wake_call("first", arguments)];
        if matches!(expected, Expected::Rejected { .. }) {
            turns.push(wake_call("retry", LIST));
        }
        turns.push(answer("done"));

        let model = ScriptedModel::new(turns);
        let (result, records) = run_wake_session(&model, &registrar);
        let outcome = result.unwrap_or_else(|error| {
            panic!("the first wake must be handled for {arguments}: {error}")
        });

        assert_eq!(outcome.answer, "done");
        let requests = model.observed_messages.lock();
        let messages = requests.last().expect("model received wake results");
        let tool_results = messages
            .iter()
            .filter_map(|message| match message {
                ModelMessage::ToolResults {
                    content,
                    tool_call_id,
                } => Some((tool_call_id.as_str(), content.as_str())),
                ModelMessage::System { .. }
                | ModelMessage::User { .. }
                | ModelMessage::Assistant { .. }
                | ModelMessage::Journal { .. } => None,
            })
            .collect::<Vec<_>>();

        let events = wake_rejections(&records);
        match expected {
            Expected::Scheduled => {
                assert_eq!(
                    registrar.list(),
                    [WakeSummary {
                        id: WakeId(1),
                        note: "probe ping".to_owned(),
                        due_in: Duration::from_secs(120),
                        watch: None,
                    }]
                );
                assert_eq!(
                    tool_results,
                    [(
                        "first",
                        "Scheduled.\nwake 1: next in 120 seconds\nnote: probe ping"
                    )]
                );
                assert!(events.is_empty(), "{events:?}");
            }
            Expected::Listed => {
                assert_eq!(
                    tool_results,
                    [("first", "wake 1: next in 120 seconds\nnote: probe ping")]
                );
                assert!(events.is_empty(), "{events:?}");
            }
            Expected::Cancelled => {
                assert_eq!(tool_results, [("first", "Cancelled wake 1.")]);
                assert!(registrar.list().is_empty());
                assert!(events.is_empty(), "{events:?}");
            }
            Expected::Rejected { fields, cause } => {
                let [("first", feedback), ("retry", "No pending wakes.")] = tool_results.as_slice()
                else {
                    panic!("expected rejection and retry for {arguments}: {tool_results:?}");
                };
                let guidance = format!("dekopon: wake requires {fields} for this action. ");
                let error = feedback.strip_prefix(&guidance).expect(feedback);
                assert!(error.starts_with(cause), "{arguments}: {error}");
                assert_eq!(events, [("first", "true")]);
            }
        }
    }

    let mut first = wake_call("first", r#"{"action":"schedule"}"#);
    first
        .tool_calls
        .extend(wake_call("parallel", r#"{"action":"watch"}"#).tool_calls);
    let mut last = wake_call("last", r#"{"action":"schedule"}"#);
    last.tool_calls
        .extend(wake_call("also-last", r#"{"action":"watch"}"#).tool_calls);
    let model = ScriptedModel::new([first, wake_call("retry", r#"{"action":"cancel"}"#), last]);
    let (result, records) = run_wake_session(&model, &registrar);
    assert!(matches!(result, Err(PromptError::InvalidWake { source, .. }) if source.is_data()));
    assert_eq!(super::last_tool_results(&model).len(), 3);
    assert!(registrar.list().is_empty());
    assert_eq!(
        wake_rejections(&records),
        [
            ("first", "true"),
            ("parallel", "true"),
            ("retry", "true"),
            ("last", "false"),
            ("also-last", "false")
        ],
    );
}

#[test]
fn invalid_wake_intervals_count_toward_the_limit_but_full_queues_do_not() {
    let registrar = PendingWake::default();
    let invalid =
        r#"{"action":"watch","note":"probe","script":"true","everySeconds":120,"forSeconds":60}"#;
    let model = ScriptedModel::new(
        (1..=4)
            .map(|id| wake_call(&id.to_string(), OBSERVED))
            .chain((5..=12).map(|id| wake_call(&id.to_string(), invalid))),
    );
    let (result, _) = run_prompt_session(
        &model,
        &RecordingRuntime::new(0),
        SessionInputs::new("wake", limits(100, 32)).with_wakes(&registrar),
        &[],
    );
    assert_eq!(model.observed_messages.lock().len(), 7);
    assert!(matches!(
        result,
        Err(PromptError::InvalidWakeValue(WakeRefusal::Interval { .. }))
    ));
    let results = super::last_tool_results(&model);
    assert_eq!(results.len(), 6);
    let full = format!("Not done: {}.", WakeRefusal::Full { maximum: 1 });
    assert_eq!(&results[1..4], [full.as_str(); 3]);
    let guidance = format!(
        "Not done: {}.",
        WakeRefusal::Interval {
            minimum: Duration::from_secs(60)
        }
    );
    assert_eq!(&results[4..], [guidance.as_str(); 2]);
}

fn run_wake_session(
    model: &ScriptedModel,
    registrar: &PendingWake,
) -> (Result<PromptOutcome, PromptError>, Vec<Record>) {
    let capture = CaptureLayer::workspace();
    let result = tracing::subscriber::with_default(
        tracing_subscriber::registry().with(capture.clone()),
        || {
            run_prompt_session(
                model,
                &RecordingRuntime::new(0),
                SessionInputs::new("wake", limits(4, 2)).with_wakes(registrar),
                &[],
            )
            .0
        },
    );
    (result, capture.records())
}

fn wake_rejections(records: &[Record]) -> Vec<(&str, &str)> {
    records
        .iter()
        .filter_map(|record| match record {
            Record::Event { .. }
                if record.field("audit.event") == Some("agent.tool.rejected")
                    && record.field("error.type") == Some("invalid-wake") =>
            {
                Some((
                    record.field("gen_ai.tool.call.id").expect("call id"),
                    record.field("rejection.fed_back").expect("feedback flag"),
                ))
            }
            Record::Event { .. } | Record::Span { .. } => None,
        })
        .collect()
}

#[derive(Default)]
struct AuthorizingRuntime(Mutex<u32>);

impl ScriptRuntime for AuthorizingRuntime {
    fn authorize_host_action(&self, _capability: &str, _input: Value) -> bool {
        *self.0.lock() += 1;
        true
    }

    fn run_script(&self, _script: &str, _participant: Option<&str>) -> ScriptOutcome {
        panic!("no script runs in a wake-only session");
    }

    fn capability_calls_used(&self) -> u32 {
        *self.0.lock()
    }
}

#[test]
fn a_wake_authorized_as_a_host_action_cannot_be_followed_by_a_silent_decline() {
    let registrar = PendingWake::default();
    let runtime = AuthorizingRuntime::default();
    let model = ScriptedModel::new([
        wake_call("wake", OBSERVED),
        decline(json!({})),
        answer("Scheduled a reminder."),
    ]);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("maybe remind me", limits(4, 4))
            .with_optional_reply()
            .with_authorized_wakes(&registrar),
        &[],
    )
    .0
    .expect("the model reports the wake instead of hiding it");

    assert_eq!(outcome.disposition, ReplyDisposition::Send);
    assert_eq!(outcome.answer, "Scheduled a reminder.");
    assert_eq!(outcome.capability_invocations, 1);
    assert_eq!(registrar.list().len(), 1);
    assert!(
        model
            .tool_messages()
            .iter()
            .any(|message| message == DECLINE_AFTER_WORK_RESULT)
    );
}

#[test]
fn calls_spent_before_the_session_leave_a_first_turn_decline_available() {
    let runtime = AuthorizingRuntime(Mutex::new(1));
    let model = ScriptedModel::new([decline(json!({}))]);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("side talk", limits(4, 4)).with_optional_reply(),
        &[],
    )
    .0
    .expect("a turn that ran nothing may decline");

    assert_eq!(outcome.disposition, ReplyDisposition::Suppress);
    assert_eq!(outcome.capability_invocations, 1);
}

#[test]
fn a_wake_after_calls_spent_before_the_session_still_forces_a_reply_reporting_the_live_count() {
    let registrar = PendingWake::default();
    let runtime = AuthorizingRuntime(Mutex::new(1));
    let model = ScriptedModel::new([
        wake_call("wake", OBSERVED),
        decline(json!({})),
        answer("Scheduled a reminder."),
    ]);

    let outcome = run_prompt_session(
        &model,
        &runtime,
        SessionInputs::new("maybe remind me", limits(4, 4))
            .with_optional_reply()
            .with_authorized_wakes(&registrar),
        &[],
    )
    .0
    .expect("the model reports the wake instead of hiding it");

    assert_eq!(outcome.disposition, ReplyDisposition::Send);
    assert_eq!(outcome.capability_invocations, 2);
    assert!(
        model
            .tool_messages()
            .iter()
            .any(|message| message == DECLINE_AFTER_WORK_RESULT)
    );
}
