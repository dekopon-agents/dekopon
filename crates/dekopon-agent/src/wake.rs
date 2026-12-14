use std::{fmt, num::NonZeroU32, time::Duration};

use dekopon_model::model::{ModelMessage, ModelTool, ModelToolCall};
use serde::{Deserialize, Deserializer, de};
use serde_json::{Map, Value, json};
use thiserror::Error;

use crate::prompt::{PromptError, ToolRejection};

pub const WAKE_TOOL_NAME: &str = "wake";
pub const SCHEDULE_CAPABILITY: &str = "gateway-actions.schedule-wake";
pub const WATCH_CAPABILITY: &str = "gateway-actions.watch";
const REPEAT_CAPABILITY: &str = "gateway-actions.repeat";
pub const DIGEST_CAPABILITY: &str = "gateway-actions.schedule-digest";
pub const LIST_CAPABILITY: &str = "gateway-actions.list-wakes";
pub const CANCEL_CAPABILITY: &str = "gateway-actions.cancel-wake";
pub const LIST_SUBSCRIPTIONS_CAPABILITY: &str = "gateway-actions.list-subscriptions";
pub const CANCEL_SUBSCRIPTION_CAPABILITY: &str = "gateway-actions.cancel-subscription";
pub const WAKE_CAPABILITIES: [&str; 8] = [
    SCHEDULE_CAPABILITY,
    WATCH_CAPABILITY,
    REPEAT_CAPABILITY,
    DIGEST_CAPABILITY,
    LIST_CAPABILITY,
    CANCEL_CAPABILITY,
    LIST_SUBSCRIPTIONS_CAPABILITY,
    CANCEL_SUBSCRIPTION_CAPABILITY,
];

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WakeId(pub u32);

impl fmt::Display for WakeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WakeRequest {
    Repeat {
        note: String,
        script: Option<String>,
        every_seconds: NonZeroU32,
    },
    Digest {
        note: String,
        script: String,
        every: Duration,
        until: Duration,
    },
    Once {
        note: String,
        after: Duration,
    },
    Watch {
        note: String,
        script: String,
        every: Duration,
        until: Duration,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WakeSummary {
    pub id: WakeId,
    pub note: String,
    pub due_in: Duration,
    pub watch: Option<WatchSummary>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WatchSummary {
    Bounded {
        every: Duration,
        ends_in: Duration,
        last_output: String,
    },
    Repeat {
        every: Duration,
        last_output: Option<String>,
    },
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum WakeRefusal {
    #[error("repeating wakes require a chat with durable journal storage")]
    JournalRequired,
    #[error("repeating wakes cannot stay within the WhatsApp 24-hour window")]
    WhatsAppWindow,
    #[error("this space already has a daily digest; cancel it first")]
    DigestExists,
    #[error("this agent already has {maximum} PR subscriptions; cancel one first")]
    SubscriptionsFull { maximum: usize },
    #[error("space wakes require an authorized participant in a mapped channel")]
    MappedChannelRequired,
    #[error("the note is longer than {maximum} bytes")]
    NoteTooLong { maximum: usize },
    #[error("that is further out than this chat allows ({} seconds at most)", maximum.as_secs())]
    Horizon { maximum: Duration },
    #[error(
        "a watch checks at most once every {} seconds, and at least once before it gives up",
        minimum.as_secs()
    )]
    Interval { minimum: Duration },
    #[error("this subject already has {maximum} pending wakes; cancel one first")]
    Full { maximum: usize },
    #[error("the probe script exited {exit} on its first run, so it was not stored:\n{output}")]
    Broken { exit: u8, output: String },
    #[error("no pending wake has that id in this scope")]
    NotFound,
    #[error("the gateway could not reach the broker to run the probe")]
    Unavailable,
    #[error("the gateway could not save the wake")]
    Store,
}

impl WakeRefusal {
    #[must_use]
    pub const fn telemetry_kind(&self) -> &'static str {
        match self {
            Self::JournalRequired => "journal-required",
            Self::WhatsAppWindow => "whatsapp-window",
            Self::DigestExists => "digest-exists",
            Self::SubscriptionsFull { .. } => "subscriptions-full",
            Self::MappedChannelRequired => "mapped-channel-required",
            Self::NoteTooLong { .. } => "note-too-long",
            Self::Horizon { .. } => "horizon",
            Self::Interval { .. } => "interval",
            Self::Full { .. } => "full",
            Self::Broken { .. } => "broken-probe",
            Self::NotFound => "not-found",
            Self::Unavailable => "unavailable",
            Self::Store => "store",
        }
    }
}

pub trait WakeRegistrar: Send + Sync {
    fn list_subscriptions(&self) -> Result<Vec<WakeSummary>, WakeRefusal>;

    fn cancel_subscription(&self, id: WakeId) -> Result<(), WakeRefusal>;
    fn schedule(&self, request: WakeRequest) -> Result<WakeSummary, WakeRefusal>;

    fn list(&self) -> Vec<WakeSummary>;

    fn cancel(&self, id: WakeId) -> Result<(), WakeRefusal>;
}

#[derive(Deserialize)]
#[serde(
    tag = "action",
    deny_unknown_fields,
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum WakeCall {
    Repeat {
        note: String,
        script: Option<String>,
        every_seconds: NonZeroU32,
    },
    Digest {
        note: String,
        script: String,
        every_seconds: u64,
        for_seconds: u64,
    },
    ListSubscriptions {},
    CancelSubscription {
        id: u32,
    },
    Schedule {
        note: String,
        after_seconds: u64,
    },
    Watch {
        note: String,
        script: String,
        every_seconds: u64,
        for_seconds: u64,
    },
    List {},
    Cancel {
        id: u32,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum WakeAction {
    Schedule,
    Watch,
    Repeat,
    Digest,
    List,
    Cancel,
    ListSubscriptions,
    CancelSubscription,
}

impl WakeAction {
    fn required_fields(&self) -> &'static [&'static str] {
        match self {
            Self::Schedule => &["action", "note", "afterSeconds"],
            Self::Repeat => &["action", "note", "everySeconds"],
            Self::Watch | Self::Digest => {
                &["action", "note", "script", "everySeconds", "forSeconds"]
            }
            Self::List | Self::ListSubscriptions => &["action"],
            Self::Cancel | Self::CancelSubscription => &["action", "id"],
        }
    }

    fn accepts_placeholders(&self) -> bool {
        match self {
            Self::Schedule | Self::List | Self::Cancel => true,
            Self::Repeat
            | Self::Watch
            | Self::Digest
            | Self::ListSubscriptions
            | Self::CancelSubscription => false,
        }
    }
}

#[derive(Deserialize)]
struct WakeActionArgument {
    action: WakeAction,
}

struct WakeFields(Map<String, Value>);

impl<'de> Deserialize<'de> for WakeFields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl<'de> de::Visitor<'de> for Visitor {
            type Value = WakeFields;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a wake arguments object")
            }

            fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut fields = Map::new();
                while let Some((name, value)) = map.next_entry::<String, Value>()? {
                    if fields.contains_key(&name) {
                        return Err(de::Error::custom(format_args!("duplicate field `{name}`")));
                    }
                    fields.insert(name, value);
                }
                Ok(WakeFields(fields))
            }
        }

        deserializer.deserialize_map(Visitor)
    }
}

fn decode_wake_call(arguments: &str) -> Result<WakeCall, (Option<WakeAction>, serde_json::Error)> {
    let source = match serde_json::from_str(arguments) {
        Ok(request) => return Ok(request),
        Err(source) => source,
    };
    let action = serde_json::from_str::<WakeActionArgument>(arguments)
        .ok()
        .map(|arguments| arguments.action);
    let result = match &action {
        Some(action) if action.accepts_placeholders() => {
            decode_padded_wake_call(arguments, action.required_fields(), source)
        }
        Some(_) | None => Err(source),
    };
    result.map_err(|source| (action, source))
}

fn decode_padded_wake_call(
    arguments: &str,
    required: &[&str],
    source: serde_json::Error,
) -> Result<WakeCall, serde_json::Error> {
    let WakeFields(mut fields) = serde_json::from_str(arguments)?;
    let original_len = fields.len();
    fields.retain(|name, value| {
        let placeholder = match name.as_str() {
            "note" | "script" => value.as_str() == Some(""),
            "afterSeconds" | "everySeconds" | "forSeconds" => matches!(value.as_u64(), Some(0 | 1)),
            "id" => value.as_u64() == Some(0),
            _ => false,
        };
        !placeholder || required.contains(&name.as_str())
    });
    if fields.len() == original_len {
        return Err(source);
    }

    serde_json::from_value(Value::Object(fields))
}

pub const PR_CHECKS_SCRIPT: &str = "gh pr checks -R owner/repo 42 > /dev/null; s=$?; \
    case $s in 0) echo pass;; 1) echo fail;; 8) exit 1;; *) exit $s;; esac";

pub(crate) fn wake_tool() -> ModelTool {
    ModelTool {
        name: WAKE_TOOL_NAME.to_owned(),
        description: format!(
            "Come back to this chat later. `schedule` wakes you once after `afterSeconds` with \
             your `note`. `watch` runs a read-only `script` without a model every `everySeconds` \
             for up to `forSeconds`. The immediate run sets `$PREV` (previous output) or rejects \
             the watch. Then exit 1 waits, 0 wakes you with output, any other exit with the error. \
             After pushing a PR change, use `watch` if granted (replace repo and number): \
             `{PR_CHECKS_SCRIPT}`. Once registered, say you'll return. Report pass, failure, \
             read error or timeout here. DMs keep personal wakes. Mapped channel wakes use only \
             the channel's permissions. Say if they prevent another fix. Anyone freshly authorized \
             in the channel can list/cancel them. \
             `digest` uses the watch arguments for a recurring daily digest in a mapped channel, \
             at least 86400 seconds apart, for at most the configured horizon (30 days by default); \
             state its expiry, then require a new request to renew it. Only one digest per space. \
             Its read-only script prints a stable sorted snapshot of open non-draft PRs inactive \
             seven days, outstanding review requests without an answering review, and open \
             unassigned issues, using granted repositories and plain GitHub logins. Omit clocks \
             and changing ages; emit nothing for no items and propagate read failures. \
             Empty/unchanged checks post nothing. `list` shows pending wakes; `cancel` takes an `id`. \
             In a mapped channel, `listSubscriptions` lists this channel's PR subscriptions; \
             `cancelSubscription` cancels one by `id`."
        ),
        parameters: json!({
            "type": "object",
            "properties": {
                "action": {
                    "type": "string",
                    "enum": ["schedule", "watch", "repeat", "digest", "list", "cancel", "listSubscriptions", "cancelSubscription"],
                    "description": "`repeat` takes `note` and `everySeconds` until cancelled (journal chats only, unavailable on WhatsApp). Omit `script` for a repeating reminder. Supply a watch script for a repeating check. Print a stable finding on exit 0. The baseline and consecutive identical findings stay silent. Exit 1 or blank output clears the finding so its return wakes you again. Report probe failures."
                },
                "note": { "type": "string", "description": "What to do when you wake." },
                "afterSeconds": { "type": "integer", "minimum": 1 },
                "script": { "type": "string" },
                "everySeconds": { "type": "integer", "minimum": 1 },
                "forSeconds": { "type": "integer", "minimum": 1 },
                "id": { "type": "integer" }
            },
            "required": ["action"],
            "additionalProperties": false
        }),
    }
}

pub(crate) fn wake_into(
    messages: &mut Vec<ModelMessage>,
    registrar: &dyn WakeRegistrar,
    call: &ModelToolCall,
    model_turn: u32,
    authorize: impl FnOnce(&str) -> bool,
) -> Result<crate::memory::Outcome, ToolRejection> {
    let request = match decode_wake_call(&call.function.arguments) {
        Ok(request) => request,
        Err((action, source)) => {
            let feedback = match action {
                Some(action) => format!(
                    "dekopon: wake requires {} for this action. {source}",
                    action.required_fields().join(", ")
                ),
                None => format!("dekopon: wake requires a valid action. {source}"),
            };
            let error = PromptError::InvalidWake {
                tool: call.function.name.clone(),
                source,
            };
            return Err(ToolRejection::new(error, feedback));
        }
    };
    let capability = match request {
        WakeCall::Schedule { .. } => SCHEDULE_CAPABILITY,
        WakeCall::Watch { .. } => WATCH_CAPABILITY,
        WakeCall::Repeat { .. } => REPEAT_CAPABILITY,
        WakeCall::Digest { .. } => DIGEST_CAPABILITY,
        WakeCall::List {} => LIST_CAPABILITY,
        WakeCall::Cancel { .. } => CANCEL_CAPABILITY,
        WakeCall::ListSubscriptions {} => LIST_SUBSCRIPTIONS_CAPABILITY,
        WakeCall::CancelSubscription { .. } => CANCEL_SUBSCRIPTION_CAPABILITY,
    };
    if !authorize(capability) {
        tracing::info!(
            target: "dekopon_agent::audit",
            { audit.event = "agent.wake.refused", reason = "not-authorized", capability },
            "agent.wake.refused"
        );
        messages.push(ModelMessage::tool(
            call.id.clone(),
            "That wake action is not authorized.".to_owned(),
        ));
        return Ok(crate::memory::Outcome::Refused);
    }
    let result = match request {
        WakeCall::Repeat { note, script, every_seconds } => registrar
            .schedule(WakeRequest::Repeat { note, script, every_seconds })
            .map(|summary| format!("Repeating until cancelled.\n{}", render(&summary))),
        WakeCall::Digest { note, script, every_seconds, for_seconds } => registrar
            .schedule(WakeRequest::Digest {
                note, script,
                every: Duration::from_secs(every_seconds),
                until: Duration::from_secs(for_seconds),
            })
            .map(|summary| format!("Daily digest registered. It expires in {} seconds; request it again after expiry or cancellation to renew. Cancel with wake action cancel and id {}.\n{}", for_seconds, summary.id, render(&summary))),
        WakeCall::ListSubscriptions {} => registrar.list_subscriptions().map(|summaries| {
            if summaries.is_empty() {
                "No PR subscriptions.".to_owned()
            } else {
                summaries
                    .iter()
                    .map(|summary| {
                        format!(
                            "subscription {}: expires in {} seconds\n{}",
                            summary.id,
                            summary.due_in.as_secs(),
                            summary.note
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n\n")
            }
        }),
        WakeCall::CancelSubscription { id } => registrar
            .cancel_subscription(WakeId(id))
            .map(|()| format!("Cancelled subscription {id}.")),
        WakeCall::Schedule {
            note,
            after_seconds,
        } => registrar
            .schedule(WakeRequest::Once {
                note,
                after: Duration::from_secs(after_seconds),
            })
            .map(|summary| format!("Scheduled.\n{}", render(&summary))),
        WakeCall::Watch {
            note,
            script,
            every_seconds,
            for_seconds,
        } => registrar
            .schedule(WakeRequest::Watch {
                note,
                script,
                every: Duration::from_secs(every_seconds),
                until: Duration::from_secs(for_seconds),
            })
            .map(|summary| format!("Watching.\n{}", render(&summary))),
        WakeCall::List {} => Ok(match registrar.list().as_slice() {
            [] => "No pending wakes.".to_owned(),
            summaries => summaries
                .iter()
                .map(render)
                .collect::<Vec<_>>()
                .join("\n\n"),
        }),
        WakeCall::Cancel { id } => registrar
            .cancel(WakeId(id))
            .map(|()| format!("Cancelled wake {id}.")),
    };
    let (text, outcome) = match result {
        Ok(text) => (text, crate::memory::Outcome::Exit(0)),
        Err(refusal) => {
            let feedback = format!("Not done: {refusal}.");
            match refusal {
                WakeRefusal::NoteTooLong { .. }
                | WakeRefusal::Horizon { .. }
                | WakeRefusal::Interval { .. } => {
                    return Err(ToolRejection::new(
                        PromptError::InvalidWakeValue(refusal),
                        feedback,
                    ));
                }
                WakeRefusal::JournalRequired
                | WakeRefusal::WhatsAppWindow
                | WakeRefusal::DigestExists
                | WakeRefusal::SubscriptionsFull { .. }
                | WakeRefusal::MappedChannelRequired
                | WakeRefusal::Full { .. }
                | WakeRefusal::Broken { .. }
                | WakeRefusal::NotFound
                | WakeRefusal::Unavailable
                | WakeRefusal::Store => {}
            }
            tracing::info!(
                target: "dekopon_agent::audit",
                {
                    audit.event = "agent.wake.refused",
                    model.turn = model_turn,
                    gen_ai.tool.call.id = dekopon_core::bounded_attribute(call.id.as_str()).as_ref(),
                    reason = refusal.telemetry_kind(),
                },
                "agent.wake.refused"
            );
            (feedback, crate::memory::Outcome::Refused)
        }
    };
    messages.push(ModelMessage::tool(call.id.clone(), text));
    Ok(outcome)
}

fn render(summary: &WakeSummary) -> String {
    let mut text = format!(
        "wake {}: next in {} seconds\nnote: {}",
        summary.id,
        summary.due_in.as_secs(),
        summary.note
    );
    match &summary.watch {
        Some(WatchSummary::Bounded {
            every,
            ends_in,
            last_output,
        }) => text.push_str(&format!(
            "\nchecks every {} seconds, gives up in {} seconds\nlast output:\n{last_output}",
            every.as_secs(),
            ends_in.as_secs(),
        )),
        Some(WatchSummary::Repeat { every, last_output }) => {
            text.push_str(&format!(
                "\nrepeats every {} seconds until cancelled",
                every.as_secs()
            ));
            if let Some(output) = last_output {
                text.push_str(&format!("\nlast output:\n{output}"));
            }
        }
        None => {}
    }
    text
}
