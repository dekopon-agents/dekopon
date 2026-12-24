use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};

use dekopon_agent::{
    BrokerLeg, BrokerLegError,
    attachment::{AttachmentLimit, ChatAssetInputs, ReplyAttachments},
    meta::EffectiveCapabilityView,
};
use dekopon_broker_protocol::{
    Attestation, BrokerClient, BrokerSocketDiscovery, ChatScopeClaim, ChatTransportKind,
    ClientError, Conversation, ConversationKind, DeliveredAnswer, DeliveredTurnRequest,
    DeliveryIdentity, FrameLimits, InvocationOutcome, ResolvedBrokerSocket, TraceParent, Trigger,
};
use dekopon_concurrency::Mutex;
use dekopon_core::{AgentId, AttestedSubject, Subject};
use dekopon_process::CancelHandle;
use dekopon_process::{Limits as ShellLimits, ShellThreads};
use dekopon_shell::{
    CapabilityCallResult, CapabilityDescription, CapabilityInvoker, CommandProposal, JobControl,
    Streams,
};
use thiserror::Error;
use tokio::sync::mpsc::unbounded_channel;

use crate::{app::ShellEntry, profile::OperatorProfile};

#[derive(Debug, Error)]
pub enum SessionError {
    #[error(
        "could not determine the broker socket path; pass --socket or set DEKOPON_BROKER_SOCKET"
    )]
    SocketUnresolved,
    #[error("no broker found at {path} (resolved from the {tier} tier)")]
    NoBroker {
        path: PathBuf,
        tier: &'static str,
        #[source]
        source: ClientError,
    },
    #[error("could not open a broker session for this subject and agent")]
    Leg(#[from] BrokerLegError),
    #[error("the session task did not complete")]
    Task(#[source] tokio::task::JoinError),
}

#[derive(Clone, Debug)]
pub struct ConsoleOptions {
    pub catalog: Option<PathBuf>,
    pub socket: Option<PathBuf>,
    pub server_uid: Option<u32>,
    pub frame_limits: FrameLimits,
    pub subject: Subject,
    pub scope: Option<ChatScopeClaim>,
    pub smoke_conversation: bool,
    pub profiles: Vec<OperatorProfile>,
    pub fixed_profile: Option<String>,
    pub initial_agent: Option<AgentId>,
    pub calls_override: Option<u32>,
    pub shell_limits: ShellLimits,
    pub shell_threads: ShellThreads,
}

impl ConsoleOptions {
    #[must_use]
    pub fn new(subject: Subject, shell_threads: ShellThreads) -> Self {
        Self {
            catalog: None,
            socket: None,
            server_uid: None,
            frame_limits: FrameLimits::default(),
            subject,
            scope: None,
            smoke_conversation: false,
            profiles: Vec::new(),
            fixed_profile: None,
            initial_agent: None,
            calls_override: None,
            shell_limits: ShellLimits::default(),
            shell_threads,
        }
    }
}

pub async fn connect(
    options: &ConsoleOptions,
) -> Result<(BrokerClient, ResolvedBrokerSocket), SessionError> {
    let socket = BrokerSocketDiscovery::from_process(options.socket.clone())
        .resolve()
        .ok_or(SessionError::SocketUnresolved)?;
    // The caller's own effective UID is right for a per-user broker sharing one owner-UID trust
    // domain; a dedicated service account is the case that passes it explicitly.
    let server_uid = options
        .server_uid
        .unwrap_or_else(|| rustix::process::geteuid().as_raw());
    let no_broker = |source: ClientError| SessionError::NoBroker {
        path: socket.path().to_path_buf(),
        tier: socket.tier().label(),
        source,
    };
    let client =
        BrokerClient::new(socket.path(), server_uid, options.frame_limits).map_err(no_broker)?;
    client.capabilities().await.map_err(no_broker)?;
    Ok((client, socket))
}

#[must_use]
pub fn smoke_claim() -> ChatScopeClaim {
    ChatScopeClaim {
        level: None,
        participant: None,
        github: None,
        transport: "console-smoke".parse().unwrap_or_else(|_| unreachable!()),
        kind: ChatTransportKind::Local,
        conversation: Conversation {
            kind: ConversationKind::DirectMessage,
            container: None,
            id: "console-smoke".into(),
            thread: None,
        },
        trigger: Trigger::Message,
        delivery: None,
    }
}

struct SmokeIdentity {
    boot_nonce: String,
    next: std::sync::atomic::AtomicU64,
}

impl SmokeIdentity {
    fn new(seed: [u8; 16]) -> Self {
        Self {
            boot_nonce: seed.iter().map(|byte| format!("{byte:02x}")).collect(),
            next: std::sync::atomic::AtomicU64::new(1),
        }
    }

    fn turn(&self, parent: TraceParent, text: String) -> DeliveredTurnRequest {
        let sequence = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        DeliveredTurnRequest::new(
            format!("console-smoke-{}-{sequence}", self.boot_nonce)
                .parse()
                .unwrap_or_else(|_| unreachable!()),
            parent,
            DeliveryIdentity::Local {
                transport: "console-smoke".parse().unwrap_or_else(|_| unreachable!()),
                conversation: smoke_claim().conversation.key(),
                boot_nonce: self.boot_nonce.clone(),
                connection: 1,
                sequence,
            },
            text,
            DeliveredAnswer::accepted_by_transport("Recorded from console smoke".into()),
        )
    }
}

pub async fn smoke_record(
    client: &BrokerClient,
    subject: Subject,
    agent: AgentId,
    text: String,
) -> Result<(String, bool), ClientError> {
    static IDENTITY: std::sync::OnceLock<SmokeIdentity> = std::sync::OnceLock::new();
    let parent = dekopon_agent::session_trace_parent();
    let identity = IDENTITY.get_or_init(|| SmokeIdentity::new(parent.trace_id()));
    let turn = identity.turn(parent, text);
    let attestation =
        Attestation::for_chat(AttestedSubject::configured(subject), agent, smoke_claim())
            .bound_to(turn.id.clone());
    let result = client.record_delivered_turn(attestation, turn).await?;
    let succeeded = result.outcome == InvocationOutcome::Succeeded;
    Ok((
        format!("{:?}: {}", result.outcome, result.error.unwrap_or_default()),
        succeeded,
    ))
}

pub async fn open_agent(
    client: BrokerClient,
    subject: Subject,
    agent: AgentId,
    scope: Option<ChatScopeClaim>,
) -> Result<BrokerLeg, SessionError> {
    open_agent_with_assets(
        client,
        subject,
        agent,
        scope,
        Arc::new(assets::ConsoleAssets::default()),
    )
    .await
}

pub async fn open_agent_with_assets(
    client: BrokerClient,
    subject: Subject,
    agent: AgentId,
    scope: Option<ChatScopeClaim>,
    store: Arc<assets::ConsoleAssets>,
) -> Result<BrokerLeg, SessionError> {
    let attestation = match scope {
        Some(scope) => Attestation::for_chat(AttestedSubject::configured(subject), agent, scope),
        None => Attestation::for_subject(AttestedSubject::configured(subject), agent),
    };
    let leg = BrokerLeg::connect(client, Some(attestation))
        .await
        .map_err(SessionError::Leg)?;
    Ok(leg
        .with_provider_attachments(Arc::new(ReplyAttachments::new(
            AttachmentLimit::NONE,
            Arc::<assets::ConsoleAssets>::clone(&store),
            "console (no delivery)".to_owned(),
        )))
        .with_chat_asset_inputs(ChatAssetInputs::new(store)))
}

#[derive(Clone)]
pub struct StopFlag(Arc<Mutex<Option<CancelHandle>>>);

impl Default for StopFlag {
    fn default() -> Self {
        Self(Arc::new(Mutex::new("console.broker", None)))
    }
}

impl StopFlag {
    pub fn request(&self) {
        if let Some(handle) = self.0.lock().as_ref() {
            handle.cancel();
        }
    }

    pub fn reset(&self) {
        *self.0.lock() = None;
    }

    pub fn bind_broker(&self, handle: CancelHandle) {
        *self.0.lock() = Some(handle);
    }
}

pub struct AgentSession {
    pub agent: AgentId,
    pub effective: Vec<EffectiveCapabilityView>,
    pub command_words: Vec<String>,
    pub command_word_help: BTreeMap<String, String>,
    leg: Arc<BrokerLeg>,
}

impl AgentSession {
    #[must_use]
    pub fn new(agent: AgentId, leg: BrokerLeg) -> Self {
        let effective = leg.effective_capabilities();
        let invoker: &dyn CapabilityInvoker = &leg;
        let command_words = invoker.command_words();
        let command_word_help = invoker.command_word_help();
        Self {
            agent,
            effective,
            command_words,
            command_word_help,
            leg: Arc::new(leg),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.effective.is_empty()
    }

    #[must_use]
    pub fn leg(&self) -> &Arc<BrokerLeg> {
        &self.leg
    }
}

#[doc(hidden)]
pub struct LegHandle(pub Arc<BrokerLeg>);

impl CapabilityInvoker for LegHandle {
    fn cancel_signals(&self) -> Vec<dekopon_process::CancelSignal> {
        self.0.cancel_signals()
    }

    fn script_started(&self, tree: &mut dekopon_process::TreeContext) {
        self.0.script_started(tree);
    }

    fn job_control(&self) -> Option<&dyn JobControl> {
        self.0.job_control()
    }

    fn granted(&self) -> Vec<String> {
        self.0.granted()
    }

    fn is_granted(&self, capability: &str) -> bool {
        self.0.is_granted(capability)
    }

    fn command_words(&self) -> Vec<String> {
        self.0.command_words()
    }

    fn command_word_help(&self) -> BTreeMap<String, String> {
        self.0.command_word_help()
    }

    fn has_command_word(&self, word: &str) -> bool {
        self.0.has_command_word(word)
    }

    fn note(&self, text: &str, eta: Option<Duration>) {
        self.0.note(text, eta);
    }

    fn describe(&self, capability: &str) -> Option<CapabilityDescription> {
        self.0.describe(capability)
    }

    fn script_finished(&self) {
        self.0.script_finished();
    }

    fn run(
        &self,
        call: dekopon_shell::RunCall,
        streams: Streams,
        tree: &dekopon_process::TreeContext,
    ) -> dekopon_shell::RunResult {
        self.0.run(call, streams, tree)
    }

    fn run_holding_commit(
        &self,
        call: dekopon_shell::RunCall,
        streams: Streams,
        tree: &dekopon_process::TreeContext,
    ) -> (
        dekopon_shell::RunResult,
        Option<dekopon_shell::HeldCommit<'_>>,
    ) {
        self.0.run_holding_commit(call, streams, tree)
    }

    fn invoke(
        &self,
        proposal: CommandProposal,
        streams: Streams,
        tree: &dekopon_process::TreeContext,
    ) -> CapabilityCallResult {
        self.0.invoke(proposal, streams, tree)
    }
}

#[must_use]
#[expect(
    clippy::disallowed_methods,
    reason = "owner: one RunningTurn drained and joined by the event loop; bound: one active command with its capability call and interpreter limits"
)]
pub fn session_channel() -> (
    tokio::sync::mpsc::UnboundedSender<ShellEntry>,
    tokio::sync::mpsc::UnboundedReceiver<ShellEntry>,
) {
    unbounded_channel()
}

pub mod assets;

#[cfg(test)]
mod tests;
