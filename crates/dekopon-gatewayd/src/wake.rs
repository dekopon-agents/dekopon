use std::{
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime},
};

use dekopon_agent::{
    BrokerLeg, BrokerLegError, IdSequence, current_trace_parent,
    receipt::{ReadReceipt, Sent},
    wake::{
        CancelledWake, Subscribed, SubscriptionSummary, WakeId, WakeList, WakeRefusal,
        WakeRegistrar, WakeRequest, WakeSummary, When,
    },
};
use dekopon_broker_protocol::{
    Attestation, ChatScopeClaim, ChatTransportKind, ClientError, Conversation,
    ERROR_UNAUTHENTICATED, TraceParent, Trigger,
};
pub(crate) use dekopon_core::github::DELIVER_WAKE_CAPABILITY;
use dekopon_core::{
    AgentId, AttestedSubject, PrincipalId, PrincipalKind, Subject, SubjectKind, TransportId,
};
use dekopon_process::Limits as ShellLimits;
use dekopon_process::{CancelSignal, ExitCode, TreeContext};
use dekopon_shell::{
    CapabilityInvoker, HostActionAnswer, Interpreter, ProbeRun, QuestionKind, ScriptOutcome,
};
use sha2::{Digest as _, Sha256};

use crate::{
    calls::TurnCalls,
    config::{ResolvedBroker, WakeBounds},
    follow::BidTime,
    message_status::Tracking,
    routes::{BoundRoute, RoutingTable},
    session::TurnParticipation,
    settings::{RepeatChoice, RepeatPolicy},
    store::{CameDue, CheckOutput, CheckState, Durability},
    transport::{InboundMessage, LivenessTarget, MessageId, ReplyTarget, receive_span},
};

mod delivery;
pub(crate) mod store;

pub(crate) use crate::store::{Owed, WaitLine};
pub(crate) use delivery::{
    Announced, Delivery, DeliveryDisposition, DeliveryTicket, JobNotice, JobReport, Replay,
    TickEnd, TickResult, WakeTurn,
};
pub(crate) use store::{Fired, Resolved, Tick, WakeStore};

pub(crate) const DIGEST_HEADER: &str = "# dekopon: daily-digest\n";
const MAX_NOTE_BYTES: usize = 2 * 1024;
const MAX_PROBE_OUTPUT_BYTES: usize = 8 * 1024;
// Meta refuses free-form business-initiated text outside the 24-hour customer-service window.
const WHATSAPP_WINDOW: Duration = Duration::from_secs(24 * 60 * 60);
const LAST_TURN: Duration = Duration::from_secs(60 * 60);

pub(crate) fn state_subject(subject: &AttestedSubject) -> &Subject {
    match subject.id_form() {
        Some(id) if id.kind() == SubjectKind::GithubUserId => id,
        Some(_) | None => subject.name(),
    }
}

pub(crate) fn space_wake(message: &InboundMessage) -> bool {
    message.subject.name().principal_kind() == PrincipalKind::Space
        && match message.message_id {
            MessageId::Wake { .. } | MessageId::Subagent { .. } | MessageId::Job { .. } => true,
            MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Github(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Resumed(_) => false,
        }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum WakeOrigin {
    Scheduled,
    Reminder(crate::store::ReminderState),
    Repeat(Option<CheckState>),
    Subscription(Box<crate::pr_subscription::Batch>),
    Digest(CheckState),
}

impl WakeOrigin {
    pub(crate) const fn batch(&self) -> Option<&crate::pr_subscription::Batch> {
        match self {
            Self::Subscription(target) => Some(target),
            Self::Reminder(_) | Self::Scheduled | Self::Repeat(_) | Self::Digest(_) => None,
        }
    }

    pub(crate) const fn is_digest(&self) -> bool {
        match self {
            Self::Digest(_) => true,
            Self::Reminder(_) | Self::Scheduled | Self::Repeat(_) | Self::Subscription(_) => false,
        }
    }

    pub(crate) const fn repeats(&self) -> bool {
        match self {
            Self::Repeat(_) | Self::Subscription(_) => true,
            Self::Reminder(_) | Self::Scheduled | Self::Digest(_) => false,
        }
    }

    pub(crate) const fn admission_trigger(&self) -> Option<&'static str> {
        match self {
            Self::Reminder(_) | Self::Scheduled | Self::Repeat(None | Some(CheckState::Failed)) => {
                None
            }
            Self::Repeat(Some(CheckState::Ready)) => Some("repeat"),
            Self::Subscription(_) => Some("pr-subscription"),
            Self::Digest(_) => Some("digest"),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum WakeOperation {
    Created,
    Fired,
    Declined,
    Expired,
    Failed,
    Closed,
    Cancelled(CancelledWake),
    Ended(&'static str),
    Waiting,
    Triggered(&'static str),
    Started,
}

impl WakeOperation {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Fired => "fired",
            Self::Declined => "declined",
            Self::Expired => "expired",
            Self::Failed => "failed",
            Self::Closed => "closed",
            Self::Cancelled(_) => "cancelled",
            Self::Ended(_) => "ended",
            Self::Waiting => "waiting",
            Self::Triggered(_) => "triggered",
            Self::Started => "started",
        }
    }
}

pub(crate) fn record_digest(id: WakeId, operation: WakeOperation, cause: Option<&str>) {
    tracing::info!(
        name: "gateway.admission",
        { audit.event = "gateway.admission", admission.trigger = "digest",
        digest.operation = operation.as_str(), wake.id = %id, wake.run_as = "space",
        reason = cause }, "gateway.admission"
    );
}

#[derive(Clone, Debug)]
pub(crate) struct Anchor {
    origin: crate::session::JobOrigin,
    transport: TransportId,
    kind: ChatTransportKind,
    subject: AttestedSubject,
    pub(crate) comment: Option<Box<dekopon_broker_protocol::CommentOrigin>>,
    conversation: Conversation,
    reply: ReplyTarget,
    agent: AgentId,
    scheduled_in: Option<TraceParent>,
    durability: Durability,
    level: Option<dekopon_broker_protocol::ConversationLevel>,
    room: SlackRoom,
    liveness: Option<LivenessTarget>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum SlackRoom {
    #[default]
    Outside,
    Recorded,
    Followed,
}

impl SlackRoom {
    fn of(message: &InboundMessage) -> Self {
        let in_room = TurnParticipation::of(message) == TurnParticipation::SlackRoom;
        if message.slack_private_follow || (in_room && !message.is_slack_group_dm()) {
            Self::Followed
        } else if message.is_slack_group_dm() || message.slack_authored().is_some() {
            Self::Recorded
        } else {
            Self::Outside
        }
    }

    fn stored(row: &crate::store::AnchorRow) -> Self {
        let group = row.kind == ChatTransportKind::Slack
            && row.conversation.kind
                == dekopon_broker_protocol::ConversationKind::GroupDirectMessage;
        if group || row.private_channel {
            Self::Recorded
        } else {
            Self::Outside
        }
    }

    const fn is_recorded(self) -> bool {
        match self {
            Self::Outside => false,
            Self::Recorded | Self::Followed => true,
        }
    }
}

impl Anchor {
    pub(crate) fn as_space(&self) -> Option<Self> {
        use dekopon_broker_protocol::ConversationKind;
        match self.conversation.kind {
            ConversationKind::Channel | ConversationKind::Thread => {}
            ConversationKind::DirectMessage | ConversationKind::GroupDirectMessage => return None,
        }
        let kind = match self.kind {
            ChatTransportKind::Slack => SubjectKind::SlackChannel,
            ChatTransportKind::Fauxlack => SubjectKind::FauxlackChannel,
            ChatTransportKind::Discord => SubjectKind::DiscordChannel,
            ChatTransportKind::Telegram
            | ChatTransportKind::Whatsapp
            | ChatTransportKind::Github
            | ChatTransportKind::Local => return None,
        };
        let space = Subject::new(
            kind,
            self.conversation.container.as_deref()?,
            &self.conversation.id,
        )
        .ok()?;
        let mut anchor = self.clone();
        anchor.comment = None;
        anchor.subject = AttestedSubject::one(space).ok()?;
        Some(anchor)
    }

    pub(crate) fn state_owner(&self) -> crate::conversation::StateOwner {
        crate::conversation::StateOwner::new(
            self.subject(),
            self.comment.as_ref().map(|origin| &origin.principal),
        )
    }

    fn same_owner(&self, other: &Self) -> bool {
        self.subject() == other.subject()
            && self.comment.as_ref().map(|origin| &origin.principal)
                == other.comment.as_ref().map(|origin| &origin.principal)
    }

    pub(crate) fn same_channel(&self, other: &Self) -> bool {
        self.same_chat(other)
            && if self.comment.is_none() && other.comment.is_none() {
                self.subject == other.subject
            } else {
                self.same_owner(other)
            }
    }

    pub(crate) fn same_chat(&self, other: &Self) -> bool {
        self.agent == other.agent
            && self.transport == other.transport
            && self.conversation.container == other.conversation.container
            && self.conversation.id == other.conversation.id
    }

    pub(crate) const fn is_direct_message(&self) -> bool {
        use dekopon_broker_protocol::ConversationKind;
        match self.conversation.kind {
            ConversationKind::DirectMessage => true,
            ConversationKind::GroupDirectMessage
            | ConversationKind::Channel
            | ConversationKind::Thread => false,
        }
    }

    pub(crate) fn same_thread(&self, other: &Self) -> bool {
        self.same_channel(other) && self.conversation.thread == other.conversation.thread
    }
    pub(crate) fn from_inbound(message: &InboundMessage, route: &BoundRoute) -> Option<Self> {
        if message.reply == ReplyTarget::Check {
            return None;
        }
        Some(Self {
            liveness: None,
            ..Self::for_job(message, route)?
        })
    }

    pub(crate) fn for_helper(claim: &Attestation) -> Option<Self> {
        let scope = claim.scope.as_ref()?;
        Some(Self {
            origin: crate::session::JobOrigin::Restored,
            transport: scope.transport.clone(),
            kind: scope.kind,
            subject: claim.subjects.clone(),
            comment: claim.comment.clone(),
            conversation: scope.conversation.clone(),
            reply: ReplyTarget::Check,
            agent: claim.agent.clone(),
            scheduled_in: None,
            durability: Durability::Memory,
            level: scope.level,
            room: SlackRoom::Outside,
            liveness: None,
        })
    }

    pub(crate) fn for_job(message: &InboundMessage, route: &BoundRoute) -> Option<Self> {
        Some(Self {
            origin: crate::session::JobOrigin::live(route, message),
            transport: message.transport.parse().ok()?,
            kind: message.transport_kind,
            subject: message.subject.clone(),
            comment: message.comment.clone(),
            conversation: message.conversation.clone(),
            reply: message.reply.clone(),
            agent: route.agent.clone(),
            scheduled_in: current_trace_parent(),
            durability: if route.stores_memory() {
                Durability::Durable
            } else {
                Durability::Memory
            },
            level: route.claim_level(),
            room: SlackRoom::of(message),
            liveness: message.liveness.clone(),
        })
    }

    pub(crate) const fn room(&self) -> SlackRoom {
        self.room
    }

    pub(crate) fn in_room(mut self, room: SlackRoom, liveness: Option<LivenessTarget>) -> Self {
        self.room = room;
        self.liveness = liveness;
        self
    }

    pub(crate) fn unstored(mut self) -> Self {
        self.durability = Durability::Memory;
        self
    }

    pub(crate) const fn durability(&self) -> Durability {
        self.durability
    }

    pub(crate) fn subject(&self) -> &Subject {
        state_subject(&self.subject)
    }

    pub(crate) const fn agent(&self) -> &AgentId {
        &self.agent
    }

    pub(crate) const fn conversation(&self) -> &Conversation {
        &self.conversation
    }

    pub(crate) const fn transport(&self) -> &TransportId {
        &self.transport
    }

    pub(crate) fn is_stopped_by(&self, request: &crate::transport::CancelRequest) -> bool {
        self.transport.as_str() == request.transport
            && self.subject().canonical() == request.subject
            && request.place.is(&self.conversation)
    }

    pub(crate) fn claim(&self, trigger: Trigger) -> Attestation {
        let mut claim = Attestation::for_chat(
            self.subject.clone(),
            self.agent.clone(),
            ChatScopeClaim {
                level: self.level,
                participant: None,
                github: None,
                transport: self.transport.clone(),
                kind: self.kind,
                conversation: self.conversation.clone(),
                delivery: None,
                trigger,
            },
        );
        claim.comment = self.comment.clone();
        claim
    }

    pub(crate) fn job_inbound(
        &self,
        id: dekopon_process::JobId,
        text: String,
        job: Option<TraceParent>,
    ) -> InboundMessage {
        let shown = text.clone();
        let message = self.inbound_message(
            MessageId::Job {
                origin: self.origin.clone(),
                receipt: None,
                id,
                agent: self.agent.clone(),
                ended: std::time::SystemTime::now(),
                withdrawn: dekopon_process::CancelSignal::never(),
                owed: Owed::Turn,
            },
            text,
            job,
        );
        self.in_its_chat(message, shown)
    }

    pub(crate) fn cut_inbound(
        &self,
        resumed: crate::session::Resumed,
        trigger: Option<crate::transport::slack::SlackTrigger>,
    ) -> InboundMessage {
        let text = resumed.note(false);
        let message =
            self.inbound_message(MessageId::Resumed(Box::new(resumed)), text.clone(), None);
        InboundMessage {
            trigger_instructions: trigger,
            ..self.in_its_chat(message, text)
        }
    }

    pub(crate) fn question_inbound(
        &self,
        asker: dekopon_process::SubagentId,
        text: String,
        asked_in: Option<TraceParent>,
        sent: Option<Sent>,
        ended: dekopon_process::CancelSignal,
    ) -> InboundMessage {
        let shown = dekopon_agent::arrival::Speaker::Subagent(asker).render(&text);
        let mut message = self.inbound_message(
            MessageId::Subagent {
                origin: self.origin.clone(),
                asker,
                agent: self.agent.clone(),
                asked: std::time::SystemTime::now(),
                ended,
                receipt: None,
            },
            text,
            asked_in,
        );
        if let MessageId::Subagent { receipt, .. } = &mut message.message_id {
            *receipt = sent.map(|sent| ReadReceipt::offered(sent, &message.receive_span));
        }
        self.in_its_chat(message, shown)
    }

    fn in_its_chat(&self, mut message: InboundMessage, shown: String) -> InboundMessage {
        message.liveness.clone_from(&self.liveness);
        let recorded = Some(crate::transport::SlackRoomText::Authored(shown));
        (message.slack_private_follow, message.slack_room_text) = match self.room {
            SlackRoom::Outside => (false, None),
            SlackRoom::Recorded => (false, recorded),
            SlackRoom::Followed => (true, recorded),
        };
        message
    }

    pub(crate) fn inbound(
        &self,
        (id, due): (WakeId, SystemTime),
        text: String,
        (notice, owed): (String, Owed),
        origin: WakeOrigin,
        turn: WakeTurn,
    ) -> InboundMessage {
        let room_text = (!origin.is_digest()).then(|| text.clone());
        let message = self.inbound_message(
            MessageId::Wake {
                id,
                notice,
                origin,
                owed,
                turn,
                due,
            },
            text,
            self.scheduled_in,
        );
        let Some(room_text) = room_text else {
            return message;
        };
        InboundMessage {
            slack_private_follow: false,
            liveness: None,
            ..self.in_its_chat(message, room_text)
        }
    }

    fn inbound_message(
        &self,
        message_id: MessageId,
        text: String,
        parent: Option<TraceParent>,
    ) -> InboundMessage {
        let span = receive_span(self.kind);
        if let Some(parent) = parent {
            dekopon_telemetry::link_remote(
                &span,
                dekopon_telemetry::TraceContextParts {
                    trace_id: parent.trace_id(),
                    span_id: parent.parent_id(),
                    flags: parent.flags(),
                },
            );
        }
        InboundMessage {
            comment: self.comment.clone(),
            control_text: None,
            request_name: None,
            slack_private_follow: false,
            slack_room_text: None,
            trigger_instructions: None,
            transport: self.transport.to_string(),
            transport_kind: self.kind,
            subject: self.subject.clone(),
            conversation: self.conversation.clone(),
            message_id,
            text,
            assets: Vec::new(),
            asset_overflow: false,
            input_refusal: None,
            addressed: Some(true),
            mentions_only_others: false,
            thread_continuation: None,
            reply: self.reply.clone(),
            liveness: None,
            receive_span: span,
            received_at: tokio::time::Instant::now(),
            arrival: None,
            tracking: Tracking::default(),
        }
    }

    fn probe_leg(
        &self,
        broker: &ResolvedBroker,
        runtime: &tokio::runtime::Handle,
        stopping: &CancelSignal,
    ) -> Result<BrokerLeg, ProbeLegError> {
        let client = broker.leg_client().map_err(|error| {
            dekopon_core::warn_event!(
                event: "gateway_wake_probe_unavailable",
                class: "broker-client",
                error: &error
            );
            ProbeLegError::Unavailable
        })?;
        runtime
            .block_on(async {
                tokio::select! {
                    biased;
                    () = stopping.cancelled() => None,
                    leg = BrokerLeg::connect(client, Some(self.claim(Trigger::Probe))) => Some(leg),
                }
            })
            .ok_or(ProbeLegError::Unavailable)?
            .map(|leg| leg.with_cancel_signal(stopping.clone()))
            .map_err(|error| {
                dekopon_core::warn_event!(
                    event: "gateway_wake_probe_unavailable",
                    class: "broker-leg",
                    error: &error
                );
                match error {
                    BrokerLegError::Client(ClientError::SessionRefused(_)) => {
                        ProbeLegError::Refused
                    }
                    BrokerLegError::Client(ClientError::Remote { code, .. })
                        if code == ERROR_UNAUTHENTICATED =>
                    {
                        ProbeLegError::Refused
                    }
                    BrokerLegError::Client(_) | BrokerLegError::DuplicateCapabilities { .. } => {
                        ProbeLegError::Unavailable
                    }
                }
            })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProbeLegError {
    Refused,
    Unavailable,
}

#[derive(Clone, Debug)]
pub(crate) struct Probe {
    script: String,
    prev: CheckOutput,
    purpose: WatchPurpose,
    post: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WatchPurpose {
    Ordinary,
    Digest,
}

impl CheckOutput {
    fn success(output: String) -> Self {
        if output.trim().is_empty() {
            Self::Waiting(output)
        } else {
            Self::Finding(output)
        }
    }

    fn text(&self) -> &str {
        match self {
            Self::Waiting(output) | Self::Finding(output) => output,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Baseline {
    Watch,
    Recurring,
}

impl Probe {
    const DIGEST_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

    pub(crate) fn into_digest(mut self) -> Self {
        self.purpose = WatchPurpose::Digest;
        self
    }

    pub(crate) fn posting(mut self, post: bool) -> Self {
        self.post = post;
        self
    }

    fn minimum_interval(&self, configured: Duration) -> Duration {
        match self.purpose {
            WatchPurpose::Ordinary => configured,
            WatchPurpose::Digest => configured.max(Self::DIGEST_INTERVAL),
        }
    }

    #[cfg(test)]
    pub(crate) fn scripted_for_test(script: &str) -> Self {
        Self::for_events(script.to_owned())
    }

    fn for_events(script: String) -> Self {
        Self {
            script,
            prev: CheckOutput::Waiting(String::new()),
            purpose: WatchPurpose::Ordinary,
            post: false,
        }
    }

    pub(crate) fn baseline(
        baseline: Baseline,
        tree: &TreeContext,
        script: String,
        leg: &dyn CapabilityInvoker,
        shell: &Interpreter,
    ) -> Result<Self, WakeRefusal> {
        let script = if script.starts_with(DIGEST_HEADER) {
            format!("\n{script}")
        } else {
            script
        };
        let prev = match Verdict::from(shell.run_probe(&script, ProbeRun::Initial(tree), leg)) {
            Verdict::Fire { output } => match baseline {
                Baseline::Watch => return Err(WakeRefusal::AlreadyReady { output }),
                Baseline::Recurring => CheckOutput::success(output),
            },
            Verdict::Wait { output } => CheckOutput::Waiting(output),
            Verdict::Failed { exit, output } => {
                return Err(WakeRefusal::Broken {
                    exit: exit.get(),
                    output,
                });
            }
        };
        Ok(Self {
            script,
            prev,
            purpose: WatchPurpose::Ordinary,
            post: false,
        })
    }

    pub(crate) fn tick(&self, leg: &dyn CapabilityInvoker, shell: &Interpreter) -> Verdict {
        Verdict::from(shell.run_probe(&self.script, ProbeRun::Tick(self.prev.text()), leg))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Verdict {
    Fire { output: String },
    Wait { output: String },
    Failed { exit: ExitCode, output: String },
}

impl From<ScriptOutcome> for Verdict {
    fn from(outcome: ScriptOutcome) -> Self {
        if outcome.truncated || outcome.output.len() > MAX_PROBE_OUTPUT_BYTES {
            return Self::Failed {
                exit: outcome.exit_code,
                output: format!(
                    "[gateway: the probe printed more than {MAX_PROBE_OUTPUT_BYTES} bytes; print less]"
                ),
            };
        }
        match outcome.exit_code {
            ExitCode::SUCCESS => Self::Fire {
                output: outcome.output,
            },
            ExitCode::FAILURE => Self::Wait {
                output: outcome.output,
            },
            exit @ (ExitCode::XargsStopped | ExitCode::Code(_)) => Self::Failed {
                exit,
                output: outcome.output,
            },
        }
    }
}

#[derive(Clone)]
enum Audience {
    Unattended,
    OwnerMayJoin(OnceLock<()>),
    Chat,
    ApprovedOnce {
        proposal: [u8; 32],
        used: OnceLock<()>,
    },
}

pub(crate) const REPEAT_ANSWERS: [(&str, Option<RepeatChoice>); 4] = [
    ("Yes", Some(RepeatChoice::Yes)),
    ("Just this once", None),
    ("Not for 30 days", Some(RepeatChoice::NotFor30Days)),
    ("Never", Some(RepeatChoice::Never)),
];

#[derive(Clone)]
pub(crate) struct SessionWakes {
    audience: Audience,
    principal: Option<PrincipalId>,
    anchor: Anchor,
    turn_received_at: BidTime,
    identifiers: IdSequence,
    store: Arc<WakeStore>,
    bounds: WakeBounds,
    broker: ResolvedBroker,
    runtime: tokio::runtime::Handle,
    shell: Interpreter,
    started: SystemTime,
    space_access: bool,
    routes: Arc<RoutingTable>,
    job_control: Option<(Arc<crate::jobs::Jobs>, ShellLimits)>,
    invitation: Option<crate::follow::RunningInvitation>,
    calls: Option<(TurnCalls, BoundRoute)>,
}

impl SessionWakes {
    pub(crate) fn new(
        (anchor, turn_received_at): (Anchor, BidTime),
        identifiers: IdSequence,
        store: Arc<WakeStore>,
        (broker, routes): (ResolvedBroker, Arc<RoutingTable>),
        shell: Interpreter,
        job_control: Option<(Arc<crate::jobs::Jobs>, ShellLimits)>,
    ) -> Self {
        Self {
            audience: Audience::Unattended,
            principal: None,
            job_control,
            turn_received_at,
            identifiers,
            bounds: store.bounds(),
            anchor,
            store,
            broker,
            runtime: tokio::runtime::Handle::current(),
            shell,
            started: SystemTime::now(),
            space_access: false,
            routes,
            invitation: None,
            calls: None,
        }
    }

    pub(crate) fn with_speaker(
        mut self,
        message: &InboundMessage,
        principal: Option<&PrincipalId>,
    ) -> Self {
        self.principal = principal.cloned();
        self.audience = match &message.message_id {
            MessageId::QuestionAnswer(crate::transport::QuestionAnswer {
                repeat_once: Some(proposal),
                ..
            }) => Audience::ApprovedOnce {
                proposal: *proposal,
                used: OnceLock::new(),
            },
            MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Job { .. } => Audience::Chat,
            MessageId::Resumed(resumed) if resumed.may_ask_to_follow() => Audience::Chat,
            MessageId::Subagent { .. } => Audience::OwnerMayJoin(OnceLock::new()),
            MessageId::Wake { .. }
                if message.message_id.subscription_turn().is_some()
                    && self.anchor.subject().principal_kind() == PrincipalKind::Person =>
            {
                Audience::OwnerMayJoin(OnceLock::new())
            }
            MessageId::Resumed(_) | MessageId::Wake { .. } | MessageId::Github(_) => {
                Audience::Unattended
            }
        };
        self
    }

    pub(crate) fn person_wrote(&self, subject: &Subject) {
        if let Audience::OwnerMayJoin(owner_wrote) = &self.audience
            && subject == self.anchor.subject()
        {
            owner_wrote.get_or_init(|| ());
        }
    }

    fn check_attendance(&self, asked: bool) -> Result<(), WakeRefusal> {
        match &self.audience {
            Audience::Chat | Audience::ApprovedOnce { .. } => Ok(()),
            Audience::OwnerMayJoin(owner_wrote) if asked && owner_wrote.get().is_some() => Ok(()),
            Audience::Unattended | Audience::OwnerMayJoin(_) => Err(WakeRefusal::NoButtons),
        }
    }

    fn consent<T: serde::Serialize>(
        &self,
        asked: bool,
        proposal: impl FnOnce() -> String,
        parameters: impl FnOnce() -> T,
    ) -> Result<(), WakeRefusal> {
        let Some(policy) = self
            .store
            .repeat_policy(self.principal.as_ref(), self.anchor.agent())?
        else {
            return if asked {
                Ok(())
            } else {
                Err(WakeRefusal::NoButtons)
            };
        };
        match (policy, asked) {
            (RepeatPolicy::Yes, _) | (RepeatPolicy::Ask, true) => return Ok(()),
            (RepeatPolicy::Never, false) => return Err(WakeRefusal::Never),
            (RepeatPolicy::NotUntil(date), false) => return Err(WakeRefusal::Paused(date)),
            (RepeatPolicy::Ask, false)
            | (RepeatPolicy::Never | RepeatPolicy::NotUntil(_), true) => {}
        }
        let key = serde_json::json!([self.principal, parameters()]);
        let id = Sha256::digest(key.to_string()).into();
        if asked
            && let Audience::ApprovedOnce { proposal, used } = &self.audience
            && *proposal == id
            && used.set(()).is_ok()
        {
            return Ok(());
        }
        Err(WakeRefusal::Offer(Box::new(dekopon_shell::Question {
            kind: QuestionKind::ConfirmRepeat(id),
            question: format!(
                "{}\n\nYes also lets me set future repeating reminders and GitHub watches for you across chats. Just this once allows only this one. The other choices skip this and stop suggestions for 30 days or forever.",
                proposal()
            ),
            choices: REPEAT_ANSWERS.map(|(label, _)| label.to_owned()).into(),
            snippet: None,
            diff_url: None,
        })))
    }

    pub(crate) fn for_participant(
        &self,
        (anchor, turn_received_at): (Anchor, BidTime),
        space_access: bool,
    ) -> Self {
        Self {
            anchor,
            turn_received_at,
            started: SystemTime::now(),
            space_access,
            ..self.clone()
        }
    }

    pub(crate) fn with_space_access(mut self, allowed: bool) -> Self {
        self.space_access = allowed;
        self
    }

    pub(crate) fn with_invitation(
        mut self,
        invitation: Option<crate::follow::RunningInvitation>,
    ) -> Self {
        self.invitation = invitation;
        self
    }

    pub(crate) fn with_calls(mut self, calls: Option<(TurnCalls, BoundRoute)>) -> Self {
        self.calls = calls;
        self
    }

    fn space_anchor(&self) -> Result<Anchor, WakeRefusal> {
        self.space().ok_or(WakeRefusal::MappedChannelRequired)
    }

    fn space(&self) -> Option<Anchor> {
        self.space_access.then(|| self.anchor.as_space()).flatten()
    }

    fn runs_as_space(&self) -> bool {
        self.anchor.subject().principal_kind() == PrincipalKind::Space
    }

    fn followed_space(&self) -> Option<Anchor> {
        (self.space_access || self.runs_as_space())
            .then(|| self.anchor.as_space())
            .flatten()
    }

    fn scheduling_anchor(&self) -> Result<Anchor, WakeRefusal> {
        if self.space_access || self.runs_as_space() {
            self.space_anchor()
        } else {
            Ok(self.anchor.clone())
        }
    }

    fn baseline(
        &self,
        anchor: &Anchor,
        script: String,
        baseline: Baseline,
        tree: &TreeContext,
    ) -> Result<Probe, WakeRefusal> {
        let mut leg = anchor
            .probe_leg(&self.broker, &self.runtime, &CancelSignal::never())
            .map_err(|error| match error {
                ProbeLegError::Refused | ProbeLegError::Unavailable => WakeRefusal::Unavailable,
            })?
            .with_identifiers(self.identifiers.clone());
        if let Some(invitation) = &self.invitation {
            leg = leg.with_cancel_signal(invitation.signal.clone());
        }
        let run = self
            .job_control
            .as_ref()
            .map(|(jobs, limits)| (crate::jobs::ScopedRun::begin(Arc::clone(jobs)), limits));
        if let Some((run, limits)) = &run {
            leg = leg.with_job_control(Arc::new(
                crate::jobs::JobContext::from_probe(
                    run,
                    anchor.clone(),
                    self.broker.clone(),
                    self.runtime.clone(),
                    **limits,
                    self.turn_received_at,
                )
                .with_invitation(self.invitation.clone())
                .with_calls(self.calls.clone()),
            ));
        }
        let result = Probe::baseline(baseline, tree, script, &leg, &self.shell);
        tree.check_active().map_err(WakeRefusal::Interrupted)?;
        result
    }

    fn check(&self, note: &str, span: Duration) -> Result<(), WakeRefusal> {
        if note.len() > MAX_NOTE_BYTES {
            return Err(WakeRefusal::NoteTooLong {
                maximum: MAX_NOTE_BYTES,
            });
        }
        let maximum = self.sendable(self.bounds.max_horizon);
        if span > maximum {
            return Err(WakeRefusal::Horizon { maximum });
        }
        Ok(())
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn sendable(&self, horizon: Duration) -> Duration {
        match self.anchor.kind {
            ChatTransportKind::Whatsapp => horizon
                .min(WHATSAPP_WINDOW.saturating_sub(self.started.elapsed().unwrap_or_default())),
            _ => horizon,
        }
    }

    fn subscription_expiry(&self) -> Duration {
        let expiry = self.bounds.subscription_expiry;
        let sendable = self.sendable(expiry);
        if sendable < expiry {
            sendable.saturating_sub(LAST_TURN)
        } else {
            expiry
        }
    }
}

impl SessionWakes {
    fn check_link(
        &self,
        link: &dekopon_core::github::GithubLink,
        comments: bool,
    ) -> Result<(), WakeRefusal> {
        use crate::config::GithubEvent;
        use dekopon_core::github::{CommentKind, GithubLink};
        let target = link.event();
        let repo = target.repository();
        let needs = |event, kind| {
            if self.routes.hears(repo, event) {
                return Ok(());
            }
            let owner = repo
                .as_str()
                .split('/')
                .next()
                .unwrap_or_default()
                .to_owned();
            Err(WakeRefusal::NotSent {
                link: link.clone(),
                kind,
                owner,
            })
        };
        if comments && let Some((CommentKind::Issue, _)) = link.comment_target() {
            needs(GithubEvent::IssueComment, "issue comments")?;
        }
        match link {
            GithubLink::Pull(pr) => {
                if !self.routes.hears(repo, GithubEvent::WorkflowRun) {
                    return Err(WakeRefusal::RunsNotRouted(pr.clone()));
                }
                needs(GithubEvent::PullRequest, "pull requests")
            }
            GithubLink::Issue(_) => needs(GithubEvent::Issues, "issues"),
            GithubLink::Run { .. } | GithubLink::Workflow { .. } | GithubLink::Branch { .. } => {
                needs(GithubEvent::WorkflowRun, "workflow runs")
            }
            GithubLink::Discussion(_) => {
                needs(GithubEvent::Discussion, "discussions")?;
                needs(GithubEvent::DiscussionComment, "discussion comments")
            }
        }
    }
}
impl WakeRegistrar for SessionWakes {
    fn subscribe(
        &self,
        mut request: dekopon_agent::wake::SubscriptionRequest,
        tree: &TreeContext,
    ) -> Result<Subscribed, WakeRefusal> {
        use dekopon_agent::wake::WatchConsent;
        let asked = match request.consent {
            WatchConsent::Requested => true,
            WatchConsent::Suggested | WatchConsent::NoButtons => false,
        };
        self.check_attendance(asked)?;
        let anchor = self.scheduling_anchor()?;
        self.check(&request.note, Duration::ZERO)?;
        for link in &request.links {
            self.check_link(link, request.comments)?;
        }
        self.store.check_links(&anchor, &request.links)?;
        if matches!(request.consent, WatchConsent::NoButtons) {
            return Err(WakeRefusal::NoButtons);
        }
        self.consent(
            asked,
            || {
                format!(
                    "Set this GitHub watch here?\n{}\n{}",
                    request.description(),
                    request.note
                )
            },
            || {
                (
                    request.comments,
                    &request.links,
                    &request.conclusions,
                    &request.branches,
                    &request.script,
                    &request.note,
                )
            },
        )?;
        if let Some(script) = request.script.take() {
            request.script = Some(
                self.baseline(&self.anchor, script, Baseline::Watch, tree)?
                    .script,
            );
        }
        self.store.subscribe(
            anchor,
            request,
            SystemTime::now(),
            self.subscription_expiry(),
        )
    }

    fn list_subscriptions(&self) -> Result<Vec<SubscriptionSummary>, WakeRefusal> {
        Ok(self.store.list_subscriptions(
            &self.anchor,
            self.followed_space().as_ref(),
            SystemTime::now(),
        ))
    }

    fn cancel_subscription(
        &self,
        id: WakeId,
        link: Option<&dekopon_core::github::GithubLink>,
    ) -> Result<CancelledWake, WakeRefusal> {
        self.store
            .cancel_subscription(&self.anchor, self.followed_space().as_ref(), id, link)
    }

    fn schedule(
        &self,
        request: WakeRequest,
        tree: &TreeContext,
    ) -> Result<WakeSummary, WakeRefusal> {
        if let WakeRequest::Repeat { asked, .. } = &request {
            self.check_attendance(*asked)?;
        }
        let anchor = self.scheduling_anchor()?;
        let now = SystemTime::now();
        let digest = match &request {
            WakeRequest::Digest { .. } => true,
            WakeRequest::Once { .. } | WakeRequest::Watch { .. } | WakeRequest::Repeat { .. } => {
                false
            }
        };
        let post = match &request {
            WakeRequest::Repeat {
                post: true,
                script: None,
                ..
            } => return Err(WakeRefusal::PostNeedsCheck),
            WakeRequest::Repeat { post, .. } | WakeRequest::Watch { post, .. } => *post,
            WakeRequest::Once { .. } | WakeRequest::Digest { .. } => false,
        };
        // A reply to a GitHub thread is dropped as if it had been sent.
        if post && anchor.reply == ReplyTarget::GithubTrace {
            return Err(WakeRefusal::NowhereToPost);
        }
        let summary = match request {
            WakeRequest::Repeat {
                asked,
                note,
                script,
                post: _,
                every_seconds,
                from,
            } => {
                self.store.check_repeat(&anchor, every_seconds)?;
                let first = from.map(|from| from.delay(now)).transpose()?;
                self.check(&note, first.unwrap_or_default())?;
                self.consent(
                    asked,
                    || {
                        let seconds = every_seconds.get();
                        let interval = match seconds {
                            60 => "minute".to_owned(),
                            3600 => "hour".to_owned(),
                            86400 => "day".to_owned(),
                            _ => humantime::format_duration(Duration::from_secs(seconds.into()))
                                .to_string(),
                        };
                        let start = match from {
                            Some(When::In(delay)) => format!(
                                ", starting {} after you agree",
                                humantime::format_duration(delay)
                            ),
                            Some(When::At(at)) => {
                                format!(", starting {}", humantime::format_rfc3339_seconds(at))
                            }
                            None => String::new(),
                        };
                        let action = if script.is_some() {
                            "Check for changes and report new findings here"
                        } else {
                            "Remind you here"
                        };
                        format!("{action} every {interval}{start} until cancelled?\n{note}")
                    },
                    || {
                        let check = script
                            .as_ref()
                            .map(|script| <[u8; 32]>::from(Sha256::digest(script)));
                        (every_seconds, from, &note, check, post)
                    },
                )?;
                let probe = script
                    .map(|script| self.baseline(&anchor, script, Baseline::Recurring, tree))
                    .transpose()?
                    .map(|probe| probe.posting(post));
                self.store.register(
                    anchor,
                    note,
                    now,
                    store::Schedule::Repeat {
                        probe,
                        every_seconds,
                        first,
                    },
                )?
            }
            WakeRequest::Once { note, when } => {
                let after = when.delay(now)?;
                self.check(&note, after)?;
                self.store
                    .register(anchor, note, now, store::Schedule::Once { after })?
            }
            WakeRequest::Watch {
                note,
                script,
                every,
                until,
                post: _,
            }
            | WakeRequest::Digest {
                note,
                script,
                every,
                until,
            } => {
                if digest {
                    self.space_anchor()?;
                }
                self.check(&note, until)?;
                let minimum = if digest {
                    self.bounds.min_interval.max(Probe::DIGEST_INTERVAL)
                } else {
                    self.bounds.min_interval
                };
                if every < minimum || every > until {
                    return Err(WakeRefusal::Interval { minimum });
                }
                let baseline = if digest {
                    Baseline::Recurring
                } else {
                    Baseline::Watch
                };
                let probe = self
                    .baseline(&self.anchor, script, baseline, tree)?
                    .posting(post);
                let probe = if digest { probe.into_digest() } else { probe };
                self.store.register(
                    anchor,
                    note,
                    now,
                    store::Schedule::Watch {
                        probe,
                        every,
                        until,
                    },
                )?
            }
        };
        tracing::info!(
            name: "gateway.wake.scheduled",
            target: "dekopon_gatewayd::audit",
            {
                audit.event = "gateway.wake.scheduled",
                wake.id = %summary.id,
                wake.watch = summary.watch.is_some(),
                subject = %self.anchor.subject,
            },
            "gateway.wake.scheduled"
        );
        Ok(summary)
    }

    fn list(&self) -> WakeList {
        let summaries = self
            .store
            .list_for(&self.anchor, self.space().as_ref(), SystemTime::now());
        if self.anchor.is_direct_message() {
            WakeList::AllChats(summaries)
        } else {
            WakeList::ThisChat(summaries)
        }
    }

    fn cancel(&self, id: WakeId) -> Result<CancelledWake, WakeRefusal> {
        let cancelled = self
            .store
            .cancel_for(&self.anchor, self.space().as_ref(), id)?;
        tracing::info!(name: "gateway.wake.cancelled", { wake.id = %id }, "gateway.wake.cancelled");
        Ok(cancelled)
    }
}

pub(crate) fn record_skipped_tick(wake: WakeId, reason: &'static str, cause: &str) {
    tracing::info!(
        name: "gateway.wake.tick.skipped",
        { wake.id = %wake,
        reason,
        cause },
        "gateway.wake.tick.skipped"
    );
}

pub(crate) fn skipped_tick(store: &WakeStore, wake: WakeId, again: SystemTime) -> TickEnd {
    let result = match store.put_back(wake, again) {
        Ok(()) => TickResult::Skipped,
        Err(crate::store::StoreFailed) => TickResult::Gone,
    };
    TickEnd { wake, result }
}

pub(crate) fn run_tick(
    mut tick: Tick,
    store: &WakeStore,
    broker: &ResolvedBroker,
    runtime: &tokio::runtime::Handle,
    shell: Option<Interpreter>,
    job_control: Option<crate::jobs::JobContext>,
) -> TickEnd {
    let wake = tick.id();
    let refused = |output: &str| Verdict::Failed {
        exit: ExitCode::DENIED,
        output: output.to_owned(),
    };
    let timer = tick.batch.is_none();
    let unauthorized = || timer.then(|| refused("[gateway: this watch is no longer authorized]"));
    let verdict =
        match shell {
            None => Ok(timer
                .then(|| refused("[gateway: no route answers this chat as its scheduled agent]"))),
            Some(shell) => match tick.anchor().probe_leg(broker, runtime, store.stopping()) {
                Ok(mut leg) => {
                    if let Some(jobs) = job_control {
                        leg = leg.with_job_control(Arc::new(jobs));
                    }
                    let authorization = "gateway-actions.check-watch";
                    let mut answer =
                        shell.authorize_host_action(&leg, authorization, serde_json::json!({}));
                    if let HostActionAnswer::Allowed = answer
                        && let Some(batch) = &mut tick.batch
                    {
                        answer = batch.authorize(|link| {
                            shell.authorize_host_action(
                                &leg,
                                DELIVER_WAKE_CAPABILITY,
                                serde_json::json!(link.event()),
                            )
                        });
                    }
                    match answer {
                        HostActionAnswer::Allowed => Ok(Some(tick.run(&leg, &shell))),
                        HostActionAnswer::Denied => Ok(unauthorized()),
                        HostActionAnswer::Unanswered { cause } => Err(("unanswered", cause)),
                    }
                }
                Err(ProbeLegError::Refused) => Ok(unauthorized()),
                Err(ProbeLegError::Unavailable) => Err((
                    "broker-unavailable",
                    "the broker could not be reached".to_owned(),
                )),
            },
        };
    // A cut script can still exit 0 or 1, so no verdict is trusted once the gateway is stopping.
    if store.stopping().is_cancelled() {
        record_skipped_tick(wake, "stopping", "the gateway is stopping");
        return skipped_tick(store, wake, tick.due());
    }
    let verdict = match verdict {
        Ok(verdict) => verdict,
        Err((reason, cause)) => {
            record_skipped_tick(wake, reason, &cause);
            return skipped_tick(store, wake, SystemTime::now() + store.reoffer_after());
        }
    };
    let failed = match verdict {
        Some(Verdict::Failed { .. }) => true,
        Some(Verdict::Fire { .. } | Verdict::Wait { .. }) | None => false,
    };
    let resolved = match verdict {
        Some(verdict) => tick.resolve(store, verdict, SystemTime::now()),
        None => tick.resolve_check(store, None, SystemTime::now()),
    };
    let result = match resolved {
        Ok(Resolved::Rearmed) => TickResult::Rearmed,
        Ok(Resolved::Gone) | Err(crate::store::StoreFailed) => TickResult::Gone,
        Ok(Resolved::Fired(delivery)) => {
            if failed {
                dekopon_core::warn_event!(
                    event: "gateway_wake_tick_failed",
                    class: "check-failed",
                    wake.id = %wake
                );
            }
            TickResult::Fired(delivery)
        }
    };
    TickEnd { wake, result }
}

pub(crate) fn digest_reply(text: &str, limit: Option<&str>) -> String {
    const MAXIMUM: usize = 1_900;
    const MARKER: &str = "\n[truncated]";
    if let Some(line) = limit {
        let room = MAXIMUM.saturating_sub(line.len() + "\n\n".len());
        return dekopon_agent::prompt::line_under(&digest_text(text, room, MARKER), line);
    }
    digest_text(text, MAXIMUM, MARKER)
}

fn digest_text(text: &str, maximum: usize, marker: &str) -> String {
    let escaped = without_slack_tags(text);
    if escaped.len() <= maximum {
        return escaped;
    }
    let end = escaped.floor_char_boundary(maximum.saturating_sub(marker.len()));
    format!("{}{marker}", &escaped[..end])
}

fn without_slack_tags(text: &str) -> String {
    text.replace('<', "&lt;").replace('>', "&gt;")
}

pub(crate) fn finding_text(kind: ChatTransportKind, note: &str, output: &str) -> String {
    let output = output.trim_end();
    let printed = match kind {
        ChatTransportKind::Slack | ChatTransportKind::Fauxlack => without_slack_tags(output),
        // Telegram notifies whoever a plain @name names; a word joiner after the @ breaks the name.
        ChatTransportKind::Telegram => output.replace('@', "@\u{2060}"),
        ChatTransportKind::Discord
        | ChatTransportKind::Whatsapp
        | ChatTransportKind::Github
        | ChatTransportKind::Local => output.to_owned(),
    };
    [note, &printed]
        .into_iter()
        .filter(|part| !part.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

pub(crate) fn posted_text(id: WakeId) -> String {
    format!(
        "[gateway: wake {id} fired. It was set with --post, so your note and what its check printed were posted here as your message, without waking you.]"
    )
}

pub(crate) fn reminder_text(note: &str, reason: &str) -> String {
    crate::transport::bound_outbound(&format!("Reminder: {note}\n\n{reason}"))
}

pub(crate) fn late_reminder(due: SystemTime) -> String {
    format!(
        "Late reminder (due at {}, agent was disabled)\n",
        humantime::format_rfc3339_millis(due)
    )
}

pub(crate) fn late_note(due: Option<CameDue>, now: SystemTime) -> String {
    let Some(
        due @ CameDue {
            waited: Some(WaitLine::Owed | WaitLine::Said),
            ..
        },
    ) = due
    else {
        return String::new();
    };
    let due = due.time();
    let late = now.duration_since(due).unwrap_or_default();
    format!(
        "[gateway: this was due at {} and starts {} late. It waited because a token budget was spent.]\n",
        humantime::format_rfc3339_seconds(due),
        humantime::format_duration(Duration::from_secs(late.as_secs()))
    )
}

const ITS_NOTE: &str = " Your note from when it was scheduled:]\n";

pub(crate) fn due_again(id: WakeId, text: &str) -> Option<String> {
    use crate::pr_subscription::{NEWS, NEWS_NOTE, SETTER_NOTE};
    let opens = |kind: &str, note: &str| {
        let at = text.find(kind)?;
        let (first, rest) = text[at..].split_once(note)?;
        (!first.contains('\n')).then_some((&text[..at], first, rest))
    };
    for note in [NEWS_NOTE, SETTER_NOTE] {
        if let Some((late, first, rest)) = opens(NEWS, note) {
            let first = first.trim_end_matches('.');
            return Some(format!(
                "{late}{first}. A restart cut the run above that this news had started. Check what that did before you repeat any of it.{note}{rest}"
            ));
        }
    }
    if let Some((late, _, rest)) = opens(&format!("[gateway: wake {id} "), ITS_NOTE) {
        return Some(format!(
            "{late}[gateway: wake {id} is due again: a restart cut its run above. Check what that did before you repeat any of it.{ITS_NOTE}{rest}"
        ));
    }
    None
}

pub(crate) fn fired_text(id: WakeId, note: &str, reason: &str, output: Option<&str>) -> String {
    let mut text = format!("[gateway: wake {id} {reason}.{ITS_NOTE}{note}");
    if let Some(output) = output {
        text.push_str("\n[gateway: the probe printed:]\n");
        text.push_str(output);
    }
    text
}
