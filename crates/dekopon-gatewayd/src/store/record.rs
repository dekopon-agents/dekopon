use std::{fmt, num::NonZeroU32};

use dekopon_agent::wake::WakeId;
use dekopon_broker_protocol::{ChatTransportKind, Conversation, ConversationKind, TraceParent};
use dekopon_core::{AgentId, Subject, TransportId};
use dekopon_process::JobId;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use crate::{
    memory::journal::FollowMarker,
    pr_subscription::Subscription,
    transport::{ReplyTarget, ThreadClaim},
};

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(transparent)]
pub struct ConversationKey(String);

impl ConversationKey {
    pub(crate) fn of(transport: &TransportId, conversation: &Conversation) -> Self {
        let parts = (
            conversation.container.as_deref(),
            conversation.id.as_str(),
            conversation.thread.as_deref(),
        );
        let encoded = serde_json::to_string(&parts).unwrap_or_default();
        Self(format!("{transport}:{encoded}"))
    }

    pub(super) const fn stored(key: String) -> Self {
        Self(key)
    }

    pub(crate) fn coordinates(&self) -> Option<(Option<String>, String)> {
        let (_, encoded) = self.0.split_once(':')?;
        let (container, id, thread): (Option<String>, String, Option<String>) =
            serde_json::from_str(encoded).ok()?;
        Some((
            container,
            match thread {
                Some(thread) => format!("{id}:{thread}"),
                None => id,
            },
        ))
    }

    pub(crate) fn transport(&self) -> Option<TransportId> {
        self.0.split_once(':')?.0.parse().ok()
    }
}

impl fmt::Display for ConversationKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(transparent)]
pub(super) struct RecordVersion(NonZeroU32);

impl RecordVersion {
    pub(super) const CURRENT: Self = Self(NonZeroU32::MIN);

    pub(super) fn of(stored: i64) -> Option<Self> {
        u32::try_from(stored)
            .ok()
            .and_then(NonZeroU32::new)
            .map(Self)
    }

    pub(super) const fn get(self) -> u32 {
        self.0.get()
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Snapshot {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) wakes: Vec<WakeRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) follows: Vec<FollowRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) ownership: Vec<ThreadClaim>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) jobs: Vec<JobRow>,
}

impl Snapshot {
    pub(super) fn is_empty(&self) -> bool {
        self.wakes.is_empty()
            && self.follows.is_empty()
            && self.ownership.is_empty()
            && self.jobs.is_empty()
    }

    pub(super) fn apply(&mut self, change: Change) {
        match change {
            Change::PutWake(row) => {
                self.wakes.retain(|wake| wake.id != row.id);
                self.wakes.push(row);
            }
            Change::RemoveWake(id) => self.wakes.retain(|wake| wake.id != id),
            Change::Follow(row) => {
                self.follows.retain(|follow| follow.key != row.key);
                self.follows.push(row);
            }
            Change::Unfollow { follow } => self.follows.retain(|row| row.key != follow),
            Change::Leave { follow } => {
                self.follows.retain(|row| row.key != follow);
                self.ownership.clear();
            }
            Change::Claim(claim) => {
                let claim = claim.normalized();
                self.ownership.retain(|owned| owned.normalized() != claim);
                self.ownership.push(claim);
            }
            Change::Revoke(claim) => {
                let claim = claim.normalized();
                self.ownership.retain(|owned| owned.normalized() != claim);
            }
            Change::Release(claim) => self.ownership.retain(|owned| !owned.same_thread(&claim)),
            Change::JobStarted(row) => {
                self.jobs.retain(|job| job.id != row.id);
                self.jobs.push(row);
            }
            Change::JobEnded(id) => self.jobs.retain(|job| job.id != id),
        }
    }

    pub(super) fn expire(&mut self, now_ms: u64, retention_ms: u64) -> bool {
        let kept = |at_ms: u64| at_ms.saturating_add(retention_ms) > now_ms;
        let before = (self.wakes.len(), self.jobs.len(), self.follows.len());
        self.wakes.retain(|wake| match wake.kind {
            WakeRowKind::Repeat(_)
            | WakeRowKind::Once {
                state: ReminderState::WaitingForAgent | ReminderState::Late,
            } => true,
            WakeRowKind::Once {
                state: ReminderState::Scheduled,
            }
            | WakeRowKind::Watch(_)
            | WakeRowKind::Digest(_)
            | WakeRowKind::Subscription(_) => kept(wake.next_at_ms),
        });
        self.jobs.retain(|job| kept(job.deadline_ms));
        self.follows
            .retain(|follow| follow.marker.until_ms > now_ms);
        before != (self.wakes.len(), self.jobs.len(), self.follows.len())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AnchorRow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) comment: Option<Box<dekopon_broker_protocol::CommentOrigin>>,
    pub(crate) transport: TransportId,
    pub(crate) kind: ChatTransportKind,
    pub(crate) subject: Subject,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) subject_id: Option<Subject>,
    #[serde(deserialize_with = "stored_conversation")]
    pub(crate) conversation: Conversation,
    pub(crate) reply: ReplyTarget,
    pub(crate) agent: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) scheduled_in: Option<TraceParent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) level: Option<dekopon_broker_protocol::ConversationLevel>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) private_channel: bool,
}

#[derive(Deserialize)]
#[serde(remote = "Conversation", rename_all = "camelCase")]
struct StoredConversation {
    kind: ConversationKind,
    container: Option<String>,
    id: String,
    thread: Option<String>,
}

fn stored_conversation<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Conversation, D::Error> {
    let conversation = StoredConversation::deserialize(deserializer)?;
    conversation
        .is_bounded()
        .then_some(conversation)
        .ok_or_else(|| D::Error::custom("conversation part is not canonical"))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WakeRow {
    #[serde(with = "wake_id")]
    pub(crate) id: WakeId,
    pub(crate) anchor: AnchorRow,
    pub(crate) note: String,
    pub(crate) next_at_ms: u64,
    pub(crate) kind: WakeRowKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pending: Option<PendingDelivery>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum WakeRowKind {
    Once {
        #[serde(default, skip_serializing_if = "ReminderState::scheduled")]
        state: ReminderState,
    },
    Watch(WatchRow),
    Repeat(RepeatRow),
    Digest(WatchRow),
    Subscription(Box<Subscription>),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ReminderState {
    #[default]
    Scheduled,
    WaitingForAgent,
    Late,
}

impl ReminderState {
    pub(crate) fn at_destination(
        self,
        destination: &crate::routes::Destination,
        agent: &AgentId,
    ) -> Self {
        if destination.disabled(agent) {
            Self::WaitingForAgent
        } else if self != Self::Scheduled
            && destination
                .answering()
                .is_some_and(|route| &route.agent == agent && route.stores_memory())
        {
            Self::Late
        } else {
            Self::Scheduled
        }
    }

    fn scheduled(&self) -> bool {
        *self == Self::Scheduled
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RepeatRow {
    pub(crate) every_seconds: NonZeroU32,
    pub(crate) check: Option<RepeatCheck>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RepeatCheck {
    pub(crate) script: String,
    pub(crate) prev: CheckOutput,
    pub(crate) state: CheckState,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) post: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum CheckOutput {
    Waiting(String),
    Finding(String),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum CheckState {
    #[default]
    Ready,
    Failed,
}

impl CheckState {
    const fn is_ready(&self) -> bool {
        match self {
            Self::Ready => true,
            Self::Failed => false,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WatchRow {
    pub(crate) script: String,
    pub(crate) prev: String,
    pub(crate) every_ms: u64,
    pub(crate) until_ms: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) post: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PendingDelivery {
    #[serde(skip)]
    pub(crate) closing_schedule: Option<crate::wake::store::TracedSchedule>,
    #[serde(skip)]
    pub(crate) ended_subscription: Option<Box<crate::pr_subscription::Batch>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) cut: Option<Vec<JobId>>,
    pub(crate) text: String,
    pub(crate) notice: String,
    #[serde(default, skip_serializing_if = "CheckState::is_ready")]
    pub(crate) digest_check: CheckState,
    #[serde(default, skip_serializing_if = "Owed::is_turn")]
    pub(crate) owed: Owed,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) due: Option<CameDue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) trace_due_ms: Option<u64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CameDue {
    pub(crate) at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) waited: Option<WaitLine>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum WaitLine {
    Owed,
    Said,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Owed {
    #[default]
    Turn,
    Post(String),
    Finding(String),
}

impl Owed {
    const fn is_turn(&self) -> bool {
        match self {
            Self::Turn => true,
            Self::Post(_) | Self::Finding(_) => false,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FollowRow {
    pub(crate) key: String,
    pub(crate) marker: FollowMarker,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct JobRow {
    #[serde(with = "job_id")]
    pub(crate) id: JobId,
    pub(crate) anchor: AnchorRow,
    pub(crate) script_head: String,
    pub(crate) deadline_ms: u64,
    #[serde(default, skip_serializing_if = "JobPhase::is_running")]
    pub(crate) phase: JobPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) due: Option<CameDue>,
    #[serde(default, skip_serializing_if = "Owed::is_turn")]
    pub(crate) owed: Owed,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum JobPhase {
    #[default]
    Running,
    Ended,
}

impl JobPhase {
    const fn is_running(&self) -> bool {
        match self {
            Self::Running => true,
            Self::Ended => false,
        }
    }
}

pub(crate) enum Change {
    PutWake(WakeRow),
    RemoveWake(WakeId),
    Follow(FollowRow),
    Unfollow { follow: String },
    Leave { follow: String },
    Claim(ThreadClaim),
    Revoke(ThreadClaim),
    Release(ThreadClaim),
    JobStarted(JobRow),
    JobEnded(JobId),
}

pub(crate) mod wake_id {
    use super::{Deserialize, Deserializer, Serializer, WakeId};

    pub(crate) fn serialize<S: Serializer>(id: &WakeId, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u32(id.0)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<WakeId, D::Error> {
        u32::deserialize(deserializer).map(WakeId)
    }
}

mod job_id {
    use super::{Deserialize, Deserializer, JobId, Serializer};

    pub(super) fn serialize<S: Serializer>(id: &JobId, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(id.get())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<JobId, D::Error> {
        u64::deserialize(deserializer).map(JobId::new)
    }
}
