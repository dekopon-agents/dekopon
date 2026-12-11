use parking_lot::Mutex;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use dekopon_agent::{
    BrokerLeg, BrokerLegError, BudgetLimit, CancelSource, IdSequence, ProgressEvent, ProgressSink,
    ShellRuntime,
    attachment::{AssetDeliveryDisposition, ChatAssetInputs, ReplyAttachments},
    meta::{
        Admission as TurnAdmission, AgentConfigView, MemoryConfigView, MemoryLevelView,
        SessionConfigView, SkillView, WakeReasonView, WebhookSource,
    },
    prompt::{
        CancellationProbe, ConversationTurn, Handoff, History, MemoryFact, MemoryNotice,
        OmissionReason, PromptError, ReplaySource, ReplyDisposition, ReviewProgress, Seal,
        SessionInputs, Steer, SteerSource, run_prompt_session,
    },
};
use dekopon_broker_protocol::{
    Attestation, ChatScopeClaim, ChatTransportKind, ClientError, ConversationKind, DeliveredAnswer,
    DeliveredTurnRequest, DeliveryIdentity, ERROR_STORAGE_BUSY, ERROR_STORAGE_CORRUPT,
    ERROR_STORAGE_IO, ERROR_STORAGE_QUOTA, ERROR_STORAGE_TIMEOUT, ERROR_UNAUTHENTICATED,
    InvocationOutcome, InvocationResult, SessionRefusal,
};
use dekopon_core::OffloadTrace;
use dekopon_core::{AttestedSubject, PrincipalId, Subject, offload};
use dekopon_model::error::InferenceError;
use dekopon_model::{
    blocking::BlockingModel,
    codex::CodexClient,
    inference::ModelClient,
    model::{ChatModel, CompletionOptions},
    openai::OpenAiClient,
};
use dekopon_process::{
    CallBudget, CancelHandle, CancelSignal, Limits as ShellLimits, ShellThreads,
};
use dekopon_shell::CapabilityInvoker as _;
use futures_util::StreamExt as _;
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::Instrument as _;

use crate::{
    asset::{self, AssetAccess, AssetStore, RecalledAsset, SessionAssets},
    calls::TurnCalls,
    collection::Dispositions,
    config::{
        MemoryLevel, MemoryPolicy, MemoryWindow, ModelConfig, RecallSource, ResolvedBroker,
        SeenReaction, Steering, StrangerReply, memory::JournalProjection,
    },
    conversation::{
        Commit, ConversationKey, ConversationSeed, ConversationStore, EvictionReason, Residency,
        SealedConversation, Seed, TakenIn, Watermark, Window,
    },
    jobs::JobContext,
    journal::{self, Journal},
    memory::{
        generation::{Deferred, PostReply},
        journal::{CorruptStem, RecallFailure, records::Audience, tools::Admission},
        record::{GrantDigest, RoomMessage},
    },
    metering::ChatProviderGovernor,
    progress::{Delivery, ProgressInputs, ProgressPolicy, StopCause, Terminal, Visibility},
    routes::BoundRoute,
    settings::Overrides,
    transport::{
        AssetFetcher, CancelRequest, ChatDriver, InboundMessage, MessageId, OutboundReply,
        PastMessage, ReplyTarget, ThreadOwnership, TransportError, bound_inbound, bound_outbound,
        credential_from,
    },
    wake::{Anchor, SessionWakes},
};

mod participants;
mod slack_history;
pub(crate) mod thread_assets;

pub(crate) const DEFAULT_STRANGER_REPLY: &str =
    "I only answer people my operator has let in. You're not on the list, so I'll pass.";

pub(crate) const UNAUTHORIZED_REPLY: &str =
    "You don't have access to this agent. Rules are rules, and I don't write them.";
pub(crate) const BUSY_REPLY: &str = "Hands full with another request. Try me again in a moment.";
pub(crate) const FAILURE_REPLY: &str = "Something went wrong on my end and I couldn't finish this one. Anything I already did was not undone.";
pub(crate) const UNREPORTED_WORK_REPLY: &str = "I did some real work but lost track of how it ended. Check what changed before you ask again, so nothing happens twice.";
pub(crate) const STOPPED_REPLY: &str = "Stopped. Anything I already did was not undone.";
pub(crate) const WALL_CLOCK_REPLY: &str =
    "Time's up: this session hit its time limit. Anything I already did was not undone.";
pub(crate) const MODEL_DEADLINE_REPLY: &str =
    "Stopped: the model took too long to answer. Anything I already did was not undone.";
pub(crate) const MODEL_RATE_LIMITED_REPLY: &str = "Stopped: the model provider is rate-limiting me. Try again in a few minutes. Anything I already did was not undone.";
pub(crate) const MODEL_AUTHENTICATION_REPLY: &str = "Stopped: my model credentials didn't work, and trying again won't help until my operator fixes them. Anything I already did was not undone.";
pub(crate) const EMPTY_ANSWER_REPLY: &str =
    "Stopped: the model came back with nothing. Anything I already did was not undone.";
pub(crate) const MAX_STEPS_REPLY: &str = "Stopped: this needed more steps than I get per message. Anything I already did was not undone.";
pub(crate) const SESSION_TASK_REPLY: &str =
    "Stopped: I lost track of this session on my side. Anything I already did was not undone.";
pub(crate) const SEALED_THREAD_REPLY: &str = "This thread ran out of time earlier and is closed now. Start a new one, and keep the ask smaller.";
pub(crate) const EMPTY_REPLY: &str = "(Nothing to add in words.)";

const PLATFORM_RECALL_MAX_MESSAGES: usize = 100;
const PRINCIPAL_LOOKUPS_IN_FLIGHT: usize = 4;
// A history read that outlasts this is abandoned; the message is answered from an empty window.
const PLATFORM_RECALL_TIMEOUT: Duration = Duration::from_secs(5);

const SESSION_RUNNING: u8 = 0;
const SESSION_CANCELLED: u8 = 1;
const SESSION_COMPLETING: u8 = 2;

type AdmissionKey = (String, String);

fn admission_key(route: &BoundRoute, message: &InboundMessage) -> AdmissionKey {
    let per_thread = match route.memory.window().map(|window| window.level) {
        Some(MemoryLevel::Thread) => message.conversation.thread.is_some(),
        Some(MemoryLevel::Channel) | None => false,
    };
    if message.is_slack_group_dm() && !per_thread {
        room_admission_key(message)
    } else {
        (message.transport.clone(), message.conversation.key())
    }
}

// A scope whose pending work waits in another scope's holder after a memory-level reload. Locked
// only while `in_flight` is held.
type Aliases = BTreeMap<AdmissionKey, AdmissionKey>;

fn owner_key(
    entries: &BTreeMap<AdmissionKey, Holder>,
    aliases: &Aliases,
    key: &AdmissionKey,
) -> Option<AdmissionKey> {
    if entries.contains_key(key) {
        return Some(key.clone());
    }
    aliases.get(key).cloned()
}

// After a memory-level reload, a group DM's work stays with the holders that already own any of
// its scopes until they drain, so each thread's messages run in admission order and no two
// room-scope turns run at once.
fn holding_key(
    entries: &BTreeMap<AdmissionKey, Holder>,
    aliases: &Aliases,
    key: &AdmissionKey,
    message: &InboundMessage,
) -> Option<AdmissionKey> {
    if let Some(owner) = owner_key(entries, aliases, key) {
        return Some(owner);
    }
    if !message.is_slack_group_dm() {
        return None;
    }
    let room = room_admission_key(message);
    if *key != room {
        return owner_key(entries, aliases, &room);
    }
    let prefix = format!("{}:", message.conversation.id);
    let threads = |(transport, scope): &&AdmissionKey| {
        *transport == message.transport && scope.starts_with(&prefix)
    };
    let start = (message.transport.clone(), prefix.clone());
    entries
        .range(start.clone()..)
        .map(|(held, _)| held)
        .take_while(threads)
        .find(|held| matches!(entries.get(*held), Some(Holder::Session(_))))
        .cloned()
        .or_else(|| {
            aliases
                .range(start..)
                .take_while(|(scope, _)| threads(scope))
                .map(|(_, owner)| owner.clone())
                .next()
        })
}

fn rekey(
    entries: &mut BTreeMap<AdmissionKey, Holder>,
    aliases: &mut Aliases,
    from: &AdmissionKey,
    to: &AdmissionKey,
) {
    let Some(holder) = entries.remove(from) else {
        return;
    };
    for owner in aliases.values_mut() {
        if owner == from {
            owner.clone_from(to);
        }
    }
    aliases.remove(to);
    aliases.insert(from.clone(), to.clone());
    entries.insert(to.clone(), holder);
}

fn release(
    entries: &mut BTreeMap<AdmissionKey, Holder>,
    aliases: &mut Aliases,
    key: &AdmissionKey,
) {
    entries.remove(key);
    aliases.retain(|_, owner| owner != key);
}

fn room_admission_key(message: &InboundMessage) -> AdmissionKey {
    (
        message.transport.clone(),
        crate::transport::slack::group_scope(
            message
                .conversation
                .container
                .as_deref()
                .unwrap_or_default(),
            &message.conversation.id,
        ),
    )
}

pub(crate) type SharedModel = Arc<dyn ChatModel + Send + Sync>;

pub(crate) trait ModelFactory: Send + Sync {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError>;

    fn retire(&self) {}
}

type BoundClients = HashMap<usize, (std::sync::Weak<ModelConfig>, Arc<ModelClient>)>;

fn blocking_model(
    model: &ModelConfig,
    client: Arc<ModelClient>,
    runtime: tokio::runtime::Handle,
    cancel: tokio::sync::watch::Receiver<bool>,
) -> Result<SharedModel, SessionError> {
    let timeout_ms = model
        .timeout_ms()
        .ok_or_else(|| SessionError::ProxyOnlyModel {
            model: model.name().to_owned(),
        })?;
    Ok(Arc::new(BlockingModel::new(
        client,
        runtime,
        cancel,
        Duration::from_millis(timeout_ms),
    )))
}

#[derive(Default)]
pub(crate) struct ConfiguredModels {
    bound_clients: Mutex<BoundClients>,
    active_auth_files: Mutex<BTreeSet<std::path::PathBuf>>,
    chatgpt_credentials:
        Mutex<HashMap<std::path::PathBuf, Arc<dekopon_model::chatgpt::CredentialFile>>>,
}

pub(crate) fn model_bearer_token(
    model: &ModelConfig,
) -> Result<Option<String>, ModelCredentialError> {
    model_bearer_token_with(model, |variable| std::env::var_os(variable))
}

pub(crate) fn model_bearer_token_with(
    model: &ModelConfig,
    resolve: impl FnOnce(&str) -> Option<std::ffi::OsString>,
) -> Result<Option<String>, ModelCredentialError> {
    let variable = match model {
        ModelConfig::OpenaiCompatible { api_key_env, .. } => api_key_env.as_deref(),
        ModelConfig::Openrouter { api_key_env, .. }
        | ModelConfig::Anthropic { api_key_env, .. } => Some(api_key_env.as_str()),
        ModelConfig::ChatgptSubscription { .. } => None,
    };
    match variable {
        Some(variable) => model_credential(model.name(), variable, resolve(variable)).map(Some),
        None => Ok(None),
    }
}

pub(crate) fn model_credential(
    model: &str,
    variable: &str,
    value: Option<std::ffi::OsString>,
) -> Result<String, ModelCredentialError> {
    credential_from(variable, value).map_err(|source| ModelCredentialError {
        model: model.to_owned(),
        variable: variable.to_owned(),
        source,
    })
}

impl ConfiguredModels {
    #[cfg(test)]
    pub(crate) fn credential_owners_for_test(&self) -> usize {
        self.chatgpt_credentials.lock().len()
    }

    pub(crate) async fn drain_credentials(&self) {
        let credentials: Vec<_> = self.chatgpt_credentials.lock().values().cloned().collect();
        for credential in credentials {
            credential.drain().await;
        }
    }

    pub(crate) fn retire(&self) {
        self.bound_clients
            .lock()
            .retain(|_, (owner, _)| owner.strong_count() > 0);
        let active = self.active_auth_files.lock();
        self.chatgpt_credentials
            .lock()
            .retain(|path, credential| active.contains(path) || Arc::strong_count(credential) > 1);
    }

    pub(crate) fn set_active_models(&self, models: &[ModelConfig]) {
        let paths = models
            .iter()
            .filter_map(|model| match model {
                ModelConfig::ChatgptSubscription { auth_file, .. } => {
                    dekopon_model::chatgpt::resolve_auth_path(auth_file.as_deref()).ok()
                }
                ModelConfig::OpenaiCompatible { .. }
                | ModelConfig::Openrouter { .. }
                | ModelConfig::Anthropic { .. } => None,
            })
            .collect();
        *self.active_auth_files.lock() = paths;
    }

    #[cfg(test)]
    pub(crate) fn bound_client_for_test(
        &self,
        model: &Arc<ModelConfig>,
    ) -> Option<Arc<ModelClient>> {
        self.bound_clients
            .lock()
            .get(&(Arc::as_ptr(model) as usize))
            .map(|(_, client)| Arc::clone(client))
    }

    pub(crate) fn chatgpt_credential(
        &self,
        auth_file: Option<&std::path::Path>,
    ) -> Result<Arc<dekopon_model::chatgpt::CredentialFile>, InferenceError> {
        use dekopon_model::{chatgpt, error::AuthError};
        let path = chatgpt::resolve_auth_path(auth_file).map_err(AuthError::Credential)?;
        let cached = self.chatgpt_credentials.lock().get(&path).cloned();
        if let Some(credential) = cached {
            return Ok(credential);
        }
        // Opened outside the lock; if two models race to open the same file, the first instance
        // wins and is the one handed to every later model.
        let opened = Arc::new(chatgpt::CredentialFile::open(&path).map_err(AuthError::Credential)?);
        let mut credentials = self.chatgpt_credentials.lock();
        Ok(Arc::clone(credentials.entry(path).or_insert(opened)))
    }

    fn construct(&self, model: &ModelConfig) -> Result<Arc<ModelClient>, SessionError> {
        self.construct_with(model, |variable| std::env::var_os(variable))
    }

    pub(crate) fn construct_with(
        &self,
        model: &ModelConfig,
        mut resolve: impl FnMut(&str) -> Option<std::ffi::OsString>,
    ) -> Result<Arc<ModelClient>, SessionError> {
        let ca_bundles = model.ca_bundles();
        match model {
            ModelConfig::OpenaiCompatible {
                name,
                endpoint,
                model,
                api_key_env,
                timeout_ms,
                stream,
                generation,
                ..
            } => {
                let generation = generation.unwrap_or_default();
                let bearer_token = api_key_env
                    .as_deref()
                    .map(|variable| model_credential(model, variable, resolve(variable)))
                    .transpose()?;
                Ok(Arc::new(ModelClient::OpenAiCompatible(
                    OpenAiClient::new(
                        endpoint,
                        model,
                        bearer_token,
                        std::time::Duration::from_millis(*timeout_ms),
                        ca_bundles,
                    )?
                    .with_streaming(*stream)
                    .with_output_limit(generation.output_limit(), generation.token_param)
                    .with_name(name),
                )))
            }
            ModelConfig::Openrouter {
                name,
                model,
                api_key_env,
                timeout_ms,
                generation,
                reasoning,
                routing,
                cache,
                ..
            } => {
                let token = model_credential(name, api_key_env, resolve(api_key_env))?;
                let settings = dekopon_model::openrouter::settings::Settings {
                    generation: generation.clone(),
                    reasoning: reasoning.clone(),
                    routing: routing.clone(),
                    cache: cache.clone(),
                };
                Ok(Arc::new(ModelClient::OpenRouter(
                    dekopon_model::openrouter::OpenRouterClient::new(
                        model,
                        token,
                        std::time::Duration::from_millis(*timeout_ms),
                        settings,
                        ca_bundles,
                    )?
                    .with_name(name),
                )))
            }
            ModelConfig::ChatgptSubscription {
                name,
                model,
                auth_file,
                timeout_ms,
                ..
            } => {
                let timeout = std::time::Duration::from_millis(*timeout_ms);
                let credential = self.chatgpt_credential(auth_file.as_deref())?;
                Ok(Arc::new(ModelClient::Codex(
                    CodexClient::with_credential(model, credential, timeout, ca_bundles)?
                        .with_name(name),
                )))
            }
            ModelConfig::Anthropic { name, .. } => Err(SessionError::ProxyOnlyModel {
                model: name.clone(),
            }),
        }
    }
}

impl ModelFactory for ConfiguredModels {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        let key = Arc::as_ptr(model) as usize;
        let cached = self
            .bound_clients
            .lock()
            .get(&key)
            .and_then(|(owner, client)| {
                owner
                    .upgrade()
                    .filter(|owner| Arc::ptr_eq(owner, model))
                    .map(|_| Arc::clone(client))
            });
        let client = match cached {
            Some(client) => client,
            None => {
                let built = self.construct(model)?;
                let mut clients = self.bound_clients.lock();
                clients.retain(|index, (owner, _)| {
                    owner.strong_count() > 0
                        && (*index != key
                            || owner
                                .upgrade()
                                .is_some_and(|owner| Arc::ptr_eq(&owner, model)))
                });
                Arc::clone(
                    &clients
                        .entry(key)
                        .or_insert_with(|| (Arc::downgrade(model), built))
                        .1,
                )
            }
        };
        blocking_model(model, client, runtime, cancel)
    }

    fn retire(&self) {
        ConfiguredModels::retire(self);
    }
}

pub(crate) struct ModelCache {
    factory: Arc<dyn ModelFactory>,
}
impl ModelCache {
    pub(crate) fn new(factory: Arc<dyn ModelFactory>) -> Self {
        Self { factory }
    }
    pub(crate) fn client_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError> {
        self.factory.build_bound(model, runtime, cancel)
    }

    pub(crate) fn retire(&self) {
        self.factory.retire();
    }
}

pub(crate) const MAILBOX_CAPACITY: usize = 100;
pub(crate) const MAX_INTERRUPTS: u8 = 8;

#[derive(Clone)]
pub(crate) struct SessionGate {
    stranger_reply: Arc<Mutex<Option<tokio::time::Instant>>>,
    permits: Arc<Capacity>,
    refusals: Arc<Capacity>,
    in_flight: Arc<Mutex<BTreeMap<AdmissionKey, Holder>>>,
    aliases: Arc<Mutex<Aliases>>,
    admitted: Arc<AtomicU64>,
}

struct Capacity {
    permits: Arc<Semaphore>,
    ledger: Mutex<Ledger>,
}

struct Ledger {
    limit: usize,
    owed: usize,
}

impl Capacity {
    fn new(limit: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(limit)),
            ledger: Mutex::new(Ledger { limit, owed: 0 }),
        }
    }

    fn try_acquire(&self) -> Option<OwnedSemaphorePermit> {
        let mut ledger = self.ledger.lock();
        ledger.owed -= self.permits.forget_permits(ledger.owed);
        if ledger.owed > 0 {
            return None;
        }
        Arc::clone(&self.permits).try_acquire_owned().ok()
    }

    fn resize(&self, limit: usize) {
        let mut ledger = self.ledger.lock();
        if limit >= ledger.limit {
            let raise = limit - ledger.limit;
            let repaid = raise.min(ledger.owed);
            ledger.owed -= repaid;
            self.permits.add_permits(raise - repaid);
        } else {
            let lower = ledger.limit - limit;
            ledger.owed += lower - self.permits.forget_permits(lower);
        }
        ledger.limit = limit;
    }
}

enum Holder {
    Probe,
    Session(Box<Running>),
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum TurnParticipation {
    Ordinary,
    PosterOnly,
}

impl TurnParticipation {
    fn of(message: &InboundMessage) -> Self {
        if message.trigger_instructions.is_some() {
            Self::PosterOnly
        } else {
            Self::Ordinary
        }
    }
}

struct Running {
    agent: dekopon_core::AgentId,
    participation: TurnParticipation,
    native_conversation: String,
    subject: dekopon_core::Subject,
    follow_invitation: Option<(String, u64)>,
    cancellation: SessionCancellation,
    steering: Steering,
    aborts: u8,
    received_at: tokio::time::Instant,
    mapping: participants::Mapping,
    authorizing: usize,
    steers: VecDeque<Queued>,
    follow_ups: VecDeque<FollowUp>,
    turn: VecDeque<TurnId>,
    due_marks: Vec<crate::transport::LivenessTarget>,
}

struct TurnId {
    id: String,
    subject: dekopon_core::Subject,
}

pub(crate) enum Queued {
    Request(InboundMessage),
    Enrichment(InboundMessage),
}

impl Queued {
    pub(crate) fn message(&self) -> &InboundMessage {
        match self {
            Self::Request(message) | Self::Enrichment(message) => message,
        }
    }

    pub(crate) fn into_message(self) -> InboundMessage {
        match self {
            Self::Request(message) | Self::Enrichment(message) => message,
        }
    }
}

fn turn_ids(message: &InboundMessage) -> VecDeque<TurnId> {
    let lead = match &message.message_id {
        MessageId::Native(id) | MessageId::Follow(id, _) => Some(id.clone()),
        MessageId::Github(_) | MessageId::Wake { .. } | MessageId::Job { .. } => None,
    };
    let mut ids: VecDeque<TurnId> = lead
        .into_iter()
        .chain(message.folded.iter().cloned())
        .map(|id| TurnId {
            id,
            subject: message.subject.name().clone(),
        })
        .collect();
    while ids.len() > MAILBOX_CAPACITY {
        ids.pop_front();
    }
    ids
}

fn turn_invitation(route: &BoundRoute, message: &InboundMessage) -> Option<(String, u64)> {
    match &message.message_id {
        MessageId::Follow(_, invitation) => {
            Some((route.follow_key(&message.conversation), *invitation))
        }
        MessageId::Native(_)
        | MessageId::Github(_)
        | MessageId::Wake { .. }
        | MessageId::Job { .. } => None,
    }
}

// Only old ambient text with a waiting successor in the same Slack thread can become context.
const STALE_FOLLOW_WAIT: Duration = Duration::from_secs(30);

fn superseded_follow(route: &BoundRoute, message: &InboundMessage, successor: &FollowUp) -> bool {
    let ambient_text = |item: &InboundMessage| {
        item.is_slack_group_dm()
            && item.addressed == Some(false)
            && item.slack_room_text.as_deref() == Some(item.text.as_str())
            && item.assets.is_empty()
            && !item.asset_overflow
            && item.input_refusal.is_none()
    };
    route.supports_follow(&message.conversation)
        && slack_history::enabled(route, message)
        && ambient_text(message)
        && ambient_text(&successor.message)
        && message.received_at.elapsed() >= STALE_FOLLOW_WAIT
        && message.conversation.thread == successor.message.conversation.thread
        && message.conversation.thread.is_some()
        && route.route_index == successor.route.route_index
        && route.agent == successor.route.agent
        && matches!(
            (&message.message_id, &successor.message.message_id),
            (MessageId::Follow(_, first), MessageId::Follow(_, next)) if first == next
        )
}

fn independent_follow_thread(_route: &BoundRoute, message: &InboundMessage) -> bool {
    message.slack_private_follow
}

impl Running {
    pub(crate) fn queue_request(&mut self, message: InboundMessage) {
        if let MessageId::Native(id) = &message.message_id {
            self.turn.push_back(TurnId {
                id: id.clone(),
                subject: message.subject.name().clone(),
            });
            if self.turn.len() > MAILBOX_CAPACITY {
                self.turn.pop_front();
            }
        }
        self.steers.push_back(Queued::Request(message));
    }

    fn new(route: &BoundRoute, message: &InboundMessage) -> Self {
        Self {
            agent: route.agent.clone(),
            subject: message.subject.name().clone(),
            follow_invitation: turn_invitation(route, message),
            native_conversation: message.conversation.key(),
            cancellation: SessionCancellation::new(),
            steering: route.steering,
            aborts: 0,
            received_at: message.received_at,
            mapping: participants::Mapping::for_turn(message),
            participation: TurnParticipation::of(message),
            authorizing: 0,
            steers: VecDeque::new(),
            follow_ups: VecDeque::new(),
            turn: turn_ids(message),
            due_marks: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum FollowUpKind {
    Turn,
    MappingPending,
}

pub(crate) struct FollowUp {
    kind: FollowUpKind,
    seq: u64,
    pub route: BoundRoute,
    pub message: InboundMessage,
    pub receipts: Dispositions,
    kept: Vec<crate::transport::LivenessTarget>,
}

impl FollowUp {
    fn settle(mut self, outcome: MessageOutcome) -> Vec<crate::transport::LivenessTarget> {
        for receipt in receipts_or_arrival(&self.receipts.spans, &self.message) {
            crate::collection::disposition(receipt, outcome.label());
        }
        self.receipts.spans.clear();
        self.kept
    }
}

fn depth(running: &Running) -> usize {
    running.steers.len() + running.follow_ups.len() + running.authorizing
}

fn receipts_or_arrival<'a>(
    receipts: &'a [tracing::Span],
    message: &'a InboundMessage,
) -> &'a [tracing::Span] {
    if receipts.is_empty() {
        std::slice::from_ref(&message.receive_span)
    } else {
        receipts
    }
}

pub(crate) enum Admit {
    Admitted(SessionAdmission, InboundMessage, Dispositions),
    Steered(Dispositions),
    Queued,
    Full(InboundMessage, Dispositions),
    Saturated(InboundMessage, Dispositions),
}

pub(crate) enum Taken {
    Steers(Vec<InboundMessage>),
    Sealed(Seal),
}

pub(crate) struct StopOutcome {
    pub running: CancelOutcome,
    pub dropped: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MessageOutcome {
    Answered,
    Declined,
    Refused,
    Failed,
    ReplyFailed,
    Cancelled,
    Sealed,
    Unauthorized,
    FollowInactive,
    ContextOnly,
    Steered,
    Queued,
    Busy,
    RouteLost,
}

impl MessageOutcome {
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Answered => "answered",
            Self::Declined => "declined",
            Self::Refused => "refused",
            Self::Failed => "failed",
            Self::ReplyFailed => "reply-failed",
            Self::Cancelled => "cancelled",
            Self::Sealed => "sealed",
            Self::Unauthorized => "unauthorized",
            Self::FollowInactive => "follow-inactive",
            Self::ContextOnly => "context-only",
            Self::Steered => "steered",
            Self::Queued => "queued",
            Self::Busy => "busy",
            Self::RouteLost => "route-lost",
        }
    }

    const fn is_error(self) -> bool {
        match self {
            Self::Failed | Self::ReplyFailed => true,
            Self::Answered
            | Self::Declined
            | Self::Refused
            | Self::Cancelled
            | Self::Sealed
            | Self::Unauthorized
            | Self::FollowInactive
            | Self::ContextOnly
            | Self::Steered
            | Self::Queued
            | Self::Busy
            | Self::RouteLost => false,
        }
    }
}

pub(crate) fn record_admission(
    message: &InboundMessage,
    outcome: &str,
    depth: usize,
    cause: Option<&str>,
) {
    if let Some(cause) = cause {
        tracing::Span::current().record("busy.cause", cause);
    }
    let deliveries = match &message.message_id {
        MessageId::Github(batch) => Some(batch.deliveries()),
        MessageId::Native(_)
        | MessageId::Follow(..)
        | MessageId::Wake { .. }
        | MessageId::Job { .. } => None,
    };
    let emit = || {
        tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.admission", outcome, busy.cause = cause,
              transport = %message.transport, conversation.id = %message.conversation.key(),
              queue.depth = depth,
              admission.trigger = message.message_id.wake_origin().and_then(crate::wake::WakeOrigin::admission_trigger).or_else(|| if crate::wake::space_wake(message) { Some("space-wake") } else { message.trigger_instructions.as_ref().map(|_| "message-trigger") }) },
            "gateway.admission"
        )
    };
    match deliveries {
        Some(deliveries) => {
            dekopon_telemetry::with_event_string_array("github.deliveries", &deliveries, emit)
        }
        None => emit(),
    }
}

impl SessionGate {
    fn stranger_reply(&self) -> bool {
        let mut last = self.stranger_reply.lock();
        let now = tokio::time::Instant::now();
        if last.is_some_and(|last| now.duration_since(last) < Duration::from_secs(1)) {
            return false;
        }
        *last = Some(now);
        true
    }

    pub fn new(max_concurrent: usize) -> Self {
        Self {
            stranger_reply: Arc::default(),
            permits: Arc::new(Capacity::new(max_concurrent)),
            refusals: Arc::new(Capacity::new(max_concurrent)),
            in_flight: Arc::default(),
            aliases: Arc::default(),
            admitted: Arc::default(),
        }
    }

    pub(crate) fn max_concurrent(&self) -> usize {
        self.permits.ledger.lock().limit
    }

    pub(crate) fn resize(&self, max_concurrent: usize) {
        self.permits.resize(max_concurrent);
        self.refusals.resize(max_concurrent);
    }

    pub(crate) fn admit(
        &self,
        route: &BoundRoute,
        mut message: InboundMessage,
        mut receipts: Dispositions,
    ) -> Admit {
        let mut entries = self.in_flight.lock();
        let mut aliases = self.aliases.lock();
        let scope = admission_key(route, &message);
        let key = match holding_key(&entries, &aliases, &scope, &message) {
            Some(owner) => {
                if owner != scope {
                    aliases.entry(scope).or_insert_with(|| owner.clone());
                }
                owner
            }
            None => scope,
        };
        drop(aliases);
        if let Some(holder) = entries.get_mut(&key) {
            let Holder::Session(running) = holder else {
                record_admission(&message, MessageOutcome::Busy.label(), 0, Some("saturated"));
                return Admit::Saturated(message, receipts);
            };
            let depth = depth(running);
            if let MessageId::Github(incoming) = &mut message.message_id
                && let Some(tail) = running.follow_ups.back_mut()
                && let MessageId::Github(batch) = &mut tail.message.message_id
                && batch.append(incoming)
            {
                tail.receipts.absorb(&mut receipts);
                record_admission(&tail.message, "queued", depth, None);
                return Admit::Queued;
            }
            if depth >= MAILBOX_CAPACITY {
                record_admission(
                    &message,
                    MessageOutcome::Busy.label(),
                    depth,
                    Some("same-conversation"),
                );
                tracing::info!(
                    event = "gateway_steer_refused",
                    reason = "mailbox-full",
                    "gateway.steer.refused"
                );
                return Admit::Full(message, receipts);
            }
            let participant = running.participation == TurnParticipation::Ordinary
                && !independent_follow_thread(route, &message)
                && message.subject.name() != &running.subject
                && participants::steerable_chat(&message)
                && match running.mapping {
                    participants::Mapping::Mapped => true,
                    participants::Mapping::Pending | participants::Mapping::Unmapped => false,
                };
            if participant && running.cancellation.state.load(Ordering::Acquire) == SESSION_RUNNING
            {
                running.queue_request(message);
                return Admit::Steered(receipts);
            }
            if message.subject.name() == &running.subject
                && (!slack_history::enabled(route, &message) || running.follow_ups.is_empty())
                && !independent_follow_thread(route, &message)
                && match message.message_id {
                    MessageId::Native(_) => participants::steerable_chat(&message),
                    MessageId::Job { ref agent, .. } => {
                        receipts.deliveries.is_empty()
                            && agent == &running.agent
                            && running.native_conversation == message.conversation.key()
                    }
                    MessageId::Github(_) | MessageId::Wake { .. } | MessageId::Follow(..) => false,
                }
                && running.cancellation.state.load(Ordering::Acquire) == SESSION_RUNNING
            {
                let interrupts = match message.message_id {
                    MessageId::Native(_) | MessageId::Wake { .. } => true,
                    MessageId::Github(_) | MessageId::Job { .. } | MessageId::Follow(..) => false,
                };
                record_admission(&message, MessageOutcome::Steered.label(), depth + 1, None);
                running.queue_request(message);
                if running.steering == Steering::Abort
                    && interrupts
                    && running.aborts < MAX_INTERRUPTS
                {
                    running.aborts += 1;
                    running.cancellation.interrupt_model();
                }
                return Admit::Steered(receipts);
            }
            let kind = if running.participation == TurnParticipation::Ordinary
                && running.mapping == participants::Mapping::Pending
                && !independent_follow_thread(route, &message)
                && participants::steerable_chat(&message)
                && message.subject.name() != &running.subject
                && running.cancellation.state.load(Ordering::Acquire) == SESSION_RUNNING
            {
                FollowUpKind::MappingPending
            } else {
                record_admission(&message, MessageOutcome::Queued.label(), depth + 1, None);
                FollowUpKind::Turn
            };
            running.follow_ups.push_back(FollowUp {
                kind,
                seq: self.admitted.fetch_add(1, Ordering::Relaxed),
                route: route.clone(),
                message,
                receipts,
                kept: Vec::new(),
            });
            return Admit::Queued;
        }
        let Some(permit) = self.permits.try_acquire() else {
            record_admission(&message, MessageOutcome::Busy.label(), 0, Some("saturated"));
            return Admit::Saturated(message, receipts);
        };
        let running = Running::new(route, &message);
        let cancellation = running.cancellation.clone();
        entries.insert(key.clone(), Holder::Session(Box::new(running)));
        Admit::Admitted(
            SessionAdmission {
                kind: TurnAdmission::New,
                work: TurnWork::Run,
                _permit: permit,
                key,
                in_flight: Arc::clone(&self.in_flight),
                aliases: Arc::clone(&self.aliases),
                cancellation,
                route: Box::new(route.clone()),
            },
            message,
            receipts,
        )
    }

    pub(crate) fn admit_probe(&self, key: AdmissionKey) -> Option<ProbeAdmission> {
        let mut entries = self.in_flight.lock();
        if entries.contains_key(&key) {
            return None;
        }
        let permit = self.permits.try_acquire()?;
        entries.insert(key.clone(), Holder::Probe);
        Some(ProbeAdmission {
            _permit: permit,
            key,
            in_flight: Arc::clone(&self.in_flight),
        })
    }

    #[cfg(test)]
    pub(crate) fn turn_ids_for_test(&self, key: &AdmissionKey) -> Vec<String> {
        match self.in_flight.lock().get(key) {
            Some(Holder::Session(running)) => {
                running.turn.iter().map(|turn| turn.id.clone()).collect()
            }
            Some(Holder::Probe) | None => Vec::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn cancel_for_test(&self, key: &AdmissionKey, source: CancelSource) -> bool {
        match self.in_flight.lock().get(key) {
            Some(Holder::Session(running)) => running.cancellation.cancel(source),
            Some(Holder::Probe) | None => false,
        }
    }

    pub(crate) fn enrich(&self, late: Box<InboundMessage>) -> Result<(), Box<InboundMessage>> {
        let id = match &late.message_id {
            MessageId::Native(id) => id.clone(),
            MessageId::Github(_)
            | MessageId::Wake { .. }
            | MessageId::Job { .. }
            | MessageId::Follow(..) => return Err(late),
        };
        let mut entries = self.in_flight.lock();
        let thread = (late.transport.clone(), late.conversation.key());
        let room = late.is_slack_group_dm().then(|| room_admission_key(&late));
        let mut owners: Vec<AdmissionKey> = std::iter::once(thread)
            .chain(room)
            .filter_map(|key| owner_key(&entries, &self.aliases.lock(), &key))
            .collect();
        owners.dedup();
        let mut late = late;
        for key in owners {
            let Some(Holder::Session(running)) = entries.get_mut(&key) else {
                continue;
            };
            match running.enrich(late, &id) {
                Ok(()) => return Ok(()),
                Err(unclaimed) => late = unclaimed,
            }
        }
        Err(late)
    }

    pub(crate) fn take_steers(&self, key: &AdmissionKey) -> Vec<InboundMessage> {
        let mut entries = self.in_flight.lock();
        let Some(Holder::Session(running)) = entries.get_mut(key) else {
            return Vec::new();
        };
        running.cancellation.rearm_model();
        running.steers.drain(..).map(Queued::into_message).collect()
    }

    pub(crate) fn seal_or_take(
        &self,
        key: &AdmissionKey,
        cancellation: &SessionCancellation,
    ) -> Taken {
        let mut entries = self.in_flight.lock();
        if let Some(Holder::Session(running)) = entries.get_mut(key)
            && Arc::ptr_eq(&running.cancellation.state, &cancellation.state)
            && running.cancellation.state.load(Ordering::Acquire) == SESSION_RUNNING
            && !running.steers.is_empty()
        {
            running.cancellation.rearm_model();
            return Taken::Steers(running.steers.drain(..).map(Queued::into_message).collect());
        }
        Taken::Sealed(seal_locked(&entries, key, cancellation))
    }

    pub(crate) fn seal(&self, key: &AdmissionKey, cancellation: &SessionCancellation) -> Seal {
        seal_locked(&self.in_flight.lock(), key, cancellation)
    }

    pub(crate) fn cancel(&self, request: &CancelRequest) -> StopOutcome {
        self.cancel_owner_work(request, crate::transport::OwnerStop::All)
    }

    pub(crate) fn cancel_invitation(
        &self,
        key: &str,
        invitation: u64,
        stopper: &dekopon_core::Subject,
    ) {
        let mut entries = self.in_flight.lock();
        for holder in entries.values_mut() {
            let Holder::Session(running) = holder else {
                continue;
            };
            if running
                .follow_invitation
                .as_ref()
                .is_some_and(|(current, id)| current == key && *id == invitation)
                && running.cancellation.cancel(CancelSource::User {
                    via: dekopon_agent::CancelVia::StopReply,
                })
            {
                tracing::info!(audit.event = "gateway.follow", operation = "turn-stopped", stopper = %stopper, turn.owner = %running.subject, invitation, "gateway.follow");
            }
        }
    }

    pub(crate) fn cancel_owner_work(
        &self,
        request: &CancelRequest,
        scope: crate::transport::OwnerStop,
    ) -> StopOutcome {
        let mut outcome = StopOutcome {
            running: CancelOutcome::NoSession,
            dropped: false,
        };
        let group = request
            .subject
            .parse::<dekopon_core::Subject>()
            .ok()
            .filter(|subject| subject.namespace() == dekopon_core::Namespace::Slack)
            .and_then(|subject| {
                let team = subject.tenant()?;
                let (room, _) = request.conversation_id.split_once(':')?;
                Some(crate::transport::slack::group_scope(team, room))
            });
        let mut entries = self.in_flight.lock();
        let mut owners: Vec<AdmissionKey> = std::iter::once(request.conversation_id.clone())
            .chain(group)
            .filter_map(|scope| {
                owner_key(
                    &entries,
                    &self.aliases.lock(),
                    &(request.transport.clone(), scope),
                )
            })
            .collect();
        owners.dedup();
        for key in owners {
            let Some(Holder::Session(running)) = entries.get_mut(&key) else {
                continue;
            };
            let stop = running.stop_native(request, scope);
            outcome.dropped |= stop.dropped;
            outcome.running = outcome.running.max(stop.running);
        }
        outcome
    }
}

impl Running {
    fn enrich(&mut self, late: Box<InboundMessage>, id: &str) -> Result<(), Box<InboundMessage>> {
        let matches_late = |message: &InboundMessage| {
            message.message_id.native_id() == Some(id)
                && message.subject == late.subject
                && message.conversation == late.conversation
        };
        if let Some(followup) = self
            .follow_ups
            .iter_mut()
            .find(|followup| matches_late(&followup.message))
        {
            followup.message.absorb(*late);
            return Ok(());
        }
        if let Some(steer) = self.steers.iter_mut().find_map(|queued| match queued {
            Queued::Request(message) if matches_late(message) => Some(message),
            Queued::Request(_) | Queued::Enrichment(_) => None,
        }) {
            steer.absorb(*late);
            return Ok(());
        }
        let depth = self.steers.len() + self.follow_ups.len() + self.authorizing;
        if self.cancellation.state.load(Ordering::Acquire) != SESSION_RUNNING
            || (late.is_slack_group_dm() && self.native_conversation != late.conversation.key())
            || depth >= MAILBOX_CAPACITY
            || !self
                .turn
                .iter()
                .any(|turn| turn.id == id && &turn.subject == late.subject.name())
        {
            return Err(late);
        }
        self.steers.push_back(Queued::Enrichment(*late));
        if self.steering == Steering::Abort && self.aborts < MAX_INTERRUPTS {
            self.aborts += 1;
            self.cancellation.interrupt_model();
        }
        Ok(())
    }

    fn stop_native(
        &mut self,
        request: &CancelRequest,
        scope: crate::transport::OwnerStop,
    ) -> StopOutcome {
        let accepts = |msg: &InboundMessage| {
            scope.includes(
                msg.received_at.into_std(),
                matches!(msg.message_id, MessageId::Follow(..)),
            )
        };
        let before = self.steers.len() + self.follow_ups.len();
        self.steers.retain(|queued| {
            let keep = !accepts(queued.message())
                || queued.message().subject.name().canonical() != request.subject
                || queued.message().conversation.key() != request.conversation_id;
            if !keep {
                match queued {
                    Queued::Request(message) => {
                        for receipt in &message.constituents {
                            crate::collection::disposition(receipt, "stopped");
                        }
                    }
                    Queued::Enrichment(late) => {
                        crate::collection::disposition(&late.receive_span, "stopped");
                    }
                }
            }
            keep
        });
        let mut stopped_marks = Vec::new();
        self.follow_ups.retain_mut(|followup| {
            let keep = !accepts(&followup.message)
                || followup.message.subject.name().canonical() != request.subject
                || followup.message.conversation.key() != request.conversation_id;
            if !keep {
                for receipt in receipts_or_arrival(&followup.receipts.spans, &followup.message) {
                    crate::collection::disposition(receipt, "stopped");
                }
                followup.receipts.spans.clear();
                stopped_marks.append(&mut followup.kept);
            }
            keep
        });
        self.due_marks.append(&mut stopped_marks);
        let own_root = scope.includes(
            self.received_at.into_std(),
            self.follow_invitation.is_some(),
        ) && self.native_conversation == request.conversation_id;
        if own_root {
            self.turn
                .retain(|turn| turn.subject.canonical() != request.subject);
        }
        let dropped = before != self.steers.len() + self.follow_ups.len();
        let outcome = if !own_root {
            CancelOutcome::NoSession
        } else if self.subject.canonical() != request.subject {
            CancelOutcome::OtherSubject
        } else if self
            .cancellation
            .cancel(CancelSource::User { via: request.via })
        {
            CancelOutcome::Cancelled
        } else if self.cancellation.is_cancelled() {
            CancelOutcome::AlreadyCancelled
        } else {
            CancelOutcome::Completing
        };
        StopOutcome {
            running: outcome,
            dropped,
        }
    }
}

// Admission reads the running state under the same lock, so a steer is either in `steers` before
// the seal or queued as a follow-up after it.
fn seal_locked(
    entries: &BTreeMap<AdmissionKey, Holder>,
    key: &AdmissionKey,
    cancellation: &SessionCancellation,
) -> Seal {
    if !cancellation.complete() {
        return Seal::Stopped;
    }
    let leftover = match entries.get(key) {
        Some(Holder::Session(running))
            if Arc::ptr_eq(&running.cancellation.state, &cancellation.state) =>
        {
            running.steers.len()
        }
        Some(Holder::Session(_) | Holder::Probe) | None => 0,
    };
    Seal::Sealed { leftover }
}

impl SessionGate {
    pub fn refusal(&self) -> Option<OwnedSemaphorePermit> {
        let permit = self.refusals.try_acquire();
        if permit.is_none() {
            tracing::info!(
                event = "gateway_refusal_reply_skipped",
                reason = "refusals-full",
                "gateway.refusal.reply.skipped"
            );
        }
        permit
    }
}

#[derive(Clone, Copy)]
enum TurnWork {
    Run,
    ContextOnly,
}

struct TurnStart {
    key: AdmissionKey,
    cancellation: SessionCancellation,
    admission: TurnAdmission,
    work: TurnWork,
    calls: Option<TurnCalls>,
}

const KEPT_MARKS_IN_FLIGHT: usize = 4;

// The queued acknowledgement is a liveness indicator, so the indicator mode gates it; the kept mark
// is a disposition, so only `seen` does.
fn acknowledges_queued(route: &BoundRoute, kind: ConversationKind) -> bool {
    route.indicators.get(&kind).is_some_and(|resolved| {
        resolved.settings.mode == crate::config::LivenessMode::Native
            && resolved.settings.seen == SeenReaction::On
    })
}

fn marks_kept(route: &BoundRoute, kind: ConversationKind) -> bool {
    route
        .indicators
        .get(&kind)
        .is_some_and(|resolved| resolved.settings.seen == SeenReaction::On)
}

// Marks owed by context-only messages travel with their successor's follow-up and are sent when
// that successor's turn starts or when it resolves without one.
#[derive(Default)]
struct KeptMarks(Vec<crate::transport::LivenessTarget>);

impl KeptMarks {
    async fn mark(&mut self, driver: &dyn ChatDriver, route: &BoundRoute) {
        let targets = std::mem::take(&mut self.0);
        let Some(mark) = driver.kept_mark().filter(|_| !targets.is_empty()) else {
            return;
        };
        futures_util::stream::iter(targets)
            .map(|target| async move { crate::progress::bounded(mark.kept(&target)).await })
            .buffer_unordered(KEPT_MARKS_IN_FLIGHT)
            .for_each(|attempt| {
                if let Err(cause) = attempt {
                    tracing::debug!(event = "gateway_kept_mark_failed", transport = %route.transport, error = cause, "gateway.kept.mark.failed");
                }
                std::future::ready(())
            })
            .await;
    }
}

pub(crate) struct Serving {
    pub(crate) digest: String,
    pub(crate) calls: Option<TurnCalls>,
}

pub(crate) struct SessionAdmission {
    kind: TurnAdmission,
    work: TurnWork,
    _permit: OwnedSemaphorePermit,
    key: AdmissionKey,
    in_flight: Arc<Mutex<BTreeMap<AdmissionKey, Holder>>>,
    aliases: Arc<Mutex<Aliases>>,
    cancellation: SessionCancellation,
    route: Box<BoundRoute>,
}

struct ResolvedFollowUp<T> {
    admission: SessionAdmission,
    followup: FollowUp,
    evidence: T,
}

impl SessionAdmission {
    pub(crate) fn cancellation(&self) -> SessionCancellation {
        self.cancellation.clone()
    }

    fn carry(&self, marks: Vec<crate::transport::LivenessTarget>) {
        if marks.is_empty() {
            return;
        }
        if let Some(Holder::Session(running)) = self.in_flight.lock().get_mut(&self.key) {
            match running.follow_ups.front_mut() {
                Some(successor) => successor.kept.extend(marks),
                None => running.due_marks.extend(marks),
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn next_or_release(self) -> Option<(Self, FollowUp)> {
        self.next_or_release_resolving(|_, queued| Some(queued.clone()))
    }

    #[cfg(test)]
    pub(crate) fn next_or_release_resolving(
        self,
        resolve: impl Fn(&InboundMessage, &BoundRoute) -> Option<BoundRoute>,
    ) -> Option<(Self, FollowUp)> {
        self.next_or_release_with(
            &|message, queued| resolve(message, queued).map(|route| (route, ())),
            &mut Vec::new(),
        )
        .map(|resolved| (resolved.admission, resolved.followup))
    }

    fn next_or_release_with<T>(
        mut self,
        resolve: &impl Fn(&InboundMessage, &BoundRoute) -> Option<(BoundRoute, T)>,
        due: &mut Vec<crate::transport::LivenessTarget>,
    ) -> Option<ResolvedFollowUp<T>> {
        let next = {
            let mut entries = self.in_flight.lock();
            let Some(Holder::Session(running)) = entries.get_mut(&self.key) else {
                return None;
            };
            due.append(&mut running.due_marks);
            // Fold before changing subject: leftover steers must never drain into another sender's run.
            let mut requests = VecDeque::with_capacity(running.steers.len());
            for queued in running.steers.drain(..) {
                match queued {
                    Queued::Request(message) => requests.push_back(message),
                    Queued::Enrichment(late) => late.unheld(),
                }
            }
            let mut leftovers = Vec::new();
            while let Some(mut message) = requests.pop_front() {
                let folds = match message.message_id {
                    MessageId::Native(_) => !independent_follow_thread(&self.route, &message),
                    MessageId::Wake { .. } => true,
                    MessageId::Github(_) | MessageId::Job { .. } | MessageId::Follow(..) => false,
                };
                if folds {
                    let mut grouped = Vec::new();
                    while let Some(next) = requests
                        .pop_front_if(|steer| folds_in(steer) && steer.subject == message.subject)
                    {
                        grouped.push(next);
                    }
                    fold(&mut message, grouped);
                }
                leftovers.push(FollowUp {
                    kind: FollowUpKind::Turn,
                    seq: 0,
                    kept: Vec::new(),
                    route: (*self.route).clone(),
                    receipts: crate::collection::Dispositions::new(message.constituents.clone()),
                    message,
                });
            }
            for leftover in leftovers.into_iter().rev() {
                running.follow_ups.push_front(leftover);
            }
            let mut found = None;
            while let Some(Holder::Session(running)) = entries.get_mut(&self.key) {
                let Some(mut next) = running.follow_ups.pop_front() else {
                    break;
                };
                let Some((route, evidence)) = resolve(&next.message, &next.route) else {
                    due.append(&mut next.settle(MessageOutcome::RouteLost));
                    continue;
                };
                let eligible = match &next.message.message_id {
                    MessageId::Wake { .. } => route.agent == next.route.agent,
                    MessageId::Job { agent, .. } => route.agent == *agent,
                    MessageId::Native(_) | MessageId::Github(_) | MessageId::Follow(..) => true,
                };
                if !eligible {
                    due.append(&mut next.settle(MessageOutcome::RouteLost));
                    continue;
                }
                let effective = admission_key(&route, &next.message);
                if effective != self.key {
                    let mut aliases = self.aliases.lock();
                    match owner_key(&entries, &aliases, &effective) {
                        Some(owner) if owner != self.key => {
                            next.route = route;
                            match entries.get_mut(&owner) {
                                Some(Holder::Session(holder))
                                    if depth(holder) < MAILBOX_CAPACITY =>
                                {
                                    let at = holder
                                        .follow_ups
                                        .iter()
                                        .position(|queued| queued.seq > next.seq)
                                        .unwrap_or(holder.follow_ups.len());
                                    holder.follow_ups.insert(at, next);
                                }
                                Some(Holder::Session(_) | Holder::Probe) | None => {
                                    due.append(&mut next.settle(MessageOutcome::Busy));
                                }
                            }
                            continue;
                        }
                        Some(_) | None => {
                            rekey(&mut entries, &mut aliases, &self.key, &effective);
                            self.key = effective;
                        }
                    }
                }
                let Some(Holder::Session(running)) = entries.get_mut(&self.key) else {
                    due.append(&mut next.settle(MessageOutcome::RouteLost));
                    break;
                };
                if !independent_follow_thread(&route, &next.message) && folds_in(&next.message) {
                    let mut grouped = Vec::new();
                    while let Some(mut same) = running.follow_ups.pop_front_if(|queued| {
                        folds_in(&queued.message) && queued.message.subject == next.message.subject
                    }) {
                        next.receipts.absorb(&mut same.receipts);
                        next.kept.append(&mut same.kept);
                        grouped.push(same.message);
                    }
                    if !grouped.is_empty() {
                        fold(&mut next.message, grouped);
                    }
                }
                next.route = route;
                running.agent.clone_from(&next.route.agent);
                running.native_conversation = next.message.conversation.key();
                running.subject = next.message.subject.name().clone();
                running.follow_invitation = turn_invitation(&next.route, &next.message);
                running.cancellation = SessionCancellation::new();
                running.steering = next.route.steering;
                running.aborts = 0;
                running.mapping = participants::Mapping::for_turn(&next.message);
                running.participation = TurnParticipation::of(&next.message);
                running.authorizing = 0;
                running.received_at = next.message.received_at;
                running.turn = turn_ids(&next.message);
                self.kind = TurnAdmission::FollowUp;
                self.work = if running.follow_ups.front().is_some_and(|successor| {
                    superseded_follow(&next.route, &next.message, successor)
                }) {
                    TurnWork::ContextOnly
                } else {
                    TurnWork::Run
                };
                self.cancellation = running.cancellation.clone();
                *self.route = next.route.clone();
                found = Some((next, evidence));
                break;
            }
            if found.is_none() {
                release(&mut entries, &mut self.aliases.lock(), &self.key);
            }
            found
        };
        next.map(|(followup, evidence)| ResolvedFollowUp {
            admission: self,
            followup,
            evidence,
        })
    }
}

fn folds_in(message: &InboundMessage) -> bool {
    match message.message_id {
        MessageId::Native(_) => !message.is_slack_group_dm(),
        MessageId::Wake { .. }
        | MessageId::Github(_)
        | MessageId::Job { .. }
        | MessageId::Follow(..) => false,
    }
}

fn fold(lead: &mut InboundMessage, grouped: Vec<InboundMessage>) {
    lead.text = bound_inbound(&crate::collection::combined_text(
        std::iter::once(&*lead).chain(grouped.iter()),
    ));
    for next in grouped {
        if let MessageId::Native(id) = next.message_id {
            lead.folded.push(id);
        }
        lead.folded.extend(next.folded);
        lead.assets.extend(next.assets);
        lead.constituents.extend(next.constituents);
        lead.receive_span = next.receive_span;
    }
}

impl Drop for SessionAdmission {
    fn drop(&mut self) {
        let mut entries = self.in_flight.lock();
        if matches!(entries.get(&self.key), Some(Holder::Session(running))
            if Arc::ptr_eq(&running.cancellation.state, &self.cancellation.state))
        {
            release(&mut entries, &mut self.aliases.lock(), &self.key);
        }
    }
}

pub(crate) struct ProbeAdmission {
    _permit: OwnedSemaphorePermit,
    key: AdmissionKey,
    in_flight: Arc<Mutex<BTreeMap<AdmissionKey, Holder>>>,
}

impl Drop for ProbeAdmission {
    fn drop(&mut self) {
        self.in_flight.lock().remove(&self.key);
    }
}

#[derive(Clone)]
pub(crate) struct SessionCancellation {
    state: Arc<AtomicU8>,
    source: Arc<Mutex<Option<CancelSource>>>,
    handle: CancelHandle,
    signal: CancelSignal,
    model: tokio::sync::watch::Sender<bool>,
}

impl SessionCancellation {
    pub(crate) fn new() -> Self {
        let (handle, signal) = CancelSignal::pair();
        Self {
            state: Arc::new(AtomicU8::new(SESSION_RUNNING)),
            source: Arc::new(Mutex::new(None)),
            handle,
            signal,
            model: tokio::sync::watch::channel(false).0,
        }
    }

    pub(crate) fn model_watch(&self) -> tokio::sync::watch::Receiver<bool> {
        self.model.subscribe()
    }

    pub(crate) fn interrupt_model(&self) {
        self.model.send_replace(true);
    }

    pub(crate) fn rearm_model(&self) {
        // Serialize with session cancellation so draining can never clear a stop.
        let _source = self.source.lock();
        if self.state.load(Ordering::Acquire) != SESSION_CANCELLED {
            self.model.send_replace(false);
        }
    }

    #[must_use]
    fn complete(&self) -> bool {
        match self.state.compare_exchange(
            SESSION_RUNNING,
            SESSION_COMPLETING,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => true,
            Err(state) => state == SESSION_COMPLETING,
        }
    }

    pub(crate) fn cancel(&self, source: CancelSource) -> bool {
        let cancelled = {
            let mut recorded = self.source.lock();
            let won = self
                .state
                .compare_exchange(
                    SESSION_RUNNING,
                    SESSION_CANCELLED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok();
            if won {
                *recorded = Some(source);
                self.handle.cancel();
            }
            won
        };
        if cancelled {
            self.model.send_replace(true);
        }
        cancelled
    }

    pub(crate) fn source(&self) -> Option<CancelSource> {
        *self.source.lock()
    }

    pub(crate) async fn cancelled(&self) {
        self.signal.cancelled().await;
    }

    pub(crate) fn signal(&self) -> CancelSignal {
        self.signal.clone()
    }
}

impl CancellationProbe for SessionCancellation {
    fn is_cancelled(&self) -> bool {
        self.state.load(Ordering::Acquire) == SESSION_CANCELLED
    }

    fn cancel_source(&self) -> Option<CancelSource> {
        self.source()
    }
}

struct CancellationOnDrop(SessionCancellation);

impl Drop for CancellationOnDrop {
    fn drop(&mut self) {
        #[allow(
            clippy::let_underscore_must_use,
            reason = "the bool says whether this drop won the race; a session that already \
                      completed or was already stopped needs nothing more done about it"
        )]
        let _ = self.0.cancel(CancelSource::Operator);
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum CancelOutcome {
    NoSession,
    OtherSubject,
    Completing,
    AlreadyCancelled,
    Cancelled,
}

impl CancelOutcome {
    pub(crate) const fn ignored_reason(self) -> Option<&'static str> {
        match self {
            Self::Cancelled => None,
            Self::NoSession => Some("no-session"),
            Self::OtherSubject => Some("other-subject"),
            Self::AlreadyCancelled | Self::Completing => Some("already-ended"),
        }
    }
}

pub(crate) struct PendingNotice(StopCause);

pub(crate) struct SessionRunner {
    pub broker: ResolvedBroker,
    pub models: Arc<ModelCache>,
    pub gate: SessionGate,
    pub reply_on_busy: bool,
    pub conversations: ConversationStore,
    pub pending_notices: Mutex<HashMap<ConversationKey, PendingNotice>>,
    pub sealed_conversations: Mutex<HashMap<ConversationKey, SealedConversation>>,
    pub journal: Option<Arc<Journal>>,
    pub summaries: Option<crate::memory::engine::Sender>,
    pub follow: Option<Arc<crate::follow::FollowTable>>,
    pub assets: Arc<AssetStore>,
    pub asset_fetchers: HashMap<String, Arc<dyn AssetFetcher>>,
    pub thread_ownership: HashMap<String, Arc<dyn ThreadOwnership>>,
    pub wakes: Option<Arc<crate::wake::WakeStore>>,
    pub durable: Option<Arc<crate::store::DurableStore>>,
    pub jobs: Arc<crate::jobs::Jobs>,
    pub metering: Arc<dekopon_model_token_governor::Metering>,
    pub shell_threads: ShellThreads,
    pub thread_owner: Arc<crate::threads::Owner>,
}

enum RecallSeed {
    Journal(journal::Recalled),
    Platform(History),
}

struct RecalledWindow {
    seed: RecallSeed,
    assets: Vec<RecalledAsset>,
    next_asset_id: u64,
    newest: Option<String>,
}

struct Delta {
    messages: Vec<PastMessage>,
    names: Names,
}

struct Names {
    unregistered: BTreeSet<Subject>,
    principals: HashMap<Subject, PrincipalId>,
    shared: bool,
}

impl Names {
    // Authors come from the chat service, not the broker, so the label does not claim authentication.
    fn label(&self, message: &PastMessage) -> String {
        match (self.principals.get(&message.subject), self.shared) {
            (Some(principal), _) => format!("[gateway: chat history, from {principal}]"),
            (None, true) => "[gateway: chat history, from unmapped participant]".to_owned(),
            (None, false) => format!("[gateway: chat history, from {}]", message.author),
        }
    }
}

struct Recall<'a> {
    runner: &'a SessionRunner,
    route: &'a BoundRoute,
    message: &'a InboundMessage,
    driver: &'a dyn ChatDriver,
    sender: Option<&'a PrincipalId>,
    sealed_at: Option<SystemTime>,
}

impl Recall<'_> {
    async fn window(
        &self,
        key: &ConversationKey,
        audience: &Audience,
        window: MemoryWindow,
        facts: &mut Vec<MemoryFact>,
        corrupt: &mut Option<CorruptStem>,
    ) -> Option<RecalledWindow> {
        let span = tracing::Span::current();
        match window.recall {
            RecallSource::None => None,
            RecallSource::Journal => {
                let journal = Arc::clone(self.runner.journal.as_ref()?);
                let stem = key.journal_stem();
                let audience = audience.clone();
                let recalled =
                    offload(move || journal.recall(&stem, &audience, window, SystemTime::now()))
                        .await;
                match recalled {
                    Ok(Ok(recalled)) => {
                        span.record("conversation.recall_source", "journal");
                        if recalled.grant_boundary {
                            facts.push(MemoryFact::GrantBoundary);
                        }
                        tracing::info!(
                            event = "gateway_recalled",
                            source = "journal",
                            messages = recalled
                                .snapshot
                                .as_ref()
                                .map_or(0, |snapshot| snapshot.records.len()),
                            delta = 0,
                            "gateway.recalled"
                        );
                        Some(RecalledWindow {
                            assets: recalled.assets.clone(),
                            next_asset_id: recalled.next_asset_id,
                            seed: RecallSeed::Journal(recalled),
                            newest: None,
                        })
                    }
                    Ok(Err(error)) => {
                        let reason = error.label();
                        facts.push(MemoryFact::RecallFailed { reason });
                        tracing::warn!(
                            event = "gateway_recall_failed",
                            source = "journal",
                            reason,
                            "gateway.recall.failed"
                        );
                        if let RecallFailure::Corrupt(stem) = error {
                            *corrupt = Some(stem);
                        }
                        None
                    }
                    Err(_) => {
                        facts.push(MemoryFact::RecallFailed { reason: "task" });
                        tracing::warn!(
                            event = "gateway_recall_failed",
                            source = "journal",
                            reason = "task",
                            "gateway.recall.failed"
                        );
                        None
                    }
                }
            }
            RecallSource::Platform => {
                let horizon = self
                    .sealed_at
                    .map_or(horizon(window), |at| horizon(window).max(at));
                // Without Discord's Message Content intent other people's messages arrive with no content.
                let (messages, names) = self
                    .platform(window, None, |message| {
                        message.at >= horizon
                            && (!message.text.trim().is_empty() || !message.assets.is_empty())
                    })
                    .await?;
                span.record("conversation.recall_source", "platform");
                tracing::info!(
                    event = "gateway_recalled",
                    source = "platform",
                    messages = messages.len(),
                    delta = 0,
                    "gateway.recalled"
                );
                Some(platform_window(
                    messages,
                    &names,
                    window,
                    self.message.transport_kind,
                ))
            }
        }
    }

    async fn delta(&self, window: MemoryWindow, watermark: &Watermark) -> Option<Delta> {
        if window.recall != RecallSource::Platform {
            return None;
        }
        let MessageId::Native(_) = &self.message.message_id else {
            return None;
        };
        let horizon = self
            .sealed_at
            .map_or(horizon(window), |at| horizon(window).max(at));
        let (mut messages, names) = self
            .platform(window, Some(&watermark.after), |message| {
                message.at >= horizon && !message.from_bot && !watermark.taken.contains(&message.id)
            })
            .await?;
        let mut spent = 0_usize;
        let keep = messages
            .iter()
            .rev()
            .take_while(|message| {
                spent += names.label(message).len() + message.text.len() + 1;
                spent <= window.limits.max_bytes
            })
            .count();
        messages.drain(..messages.len() - keep);
        if messages.is_empty() {
            return None;
        }
        tracing::Span::current().record("conversation.recall_source", "platform");
        tracing::info!(
            event = "gateway_recalled",
            source = "platform",
            messages = messages.len(),
            delta = messages.len(),
            "gateway.recalled"
        );
        Some(Delta { messages, names })
    }

    async fn platform(
        &self,
        window: MemoryWindow,
        after: Option<&str>,
        seeds: impl Fn(&PastMessage) -> bool,
    ) -> Option<(Vec<PastMessage>, Names)> {
        let history = self.driver.history()?;
        let deadline = tokio::time::Instant::now() + PLATFORM_RECALL_TIMEOUT;
        let limit = window
            .limits
            .max_turns
            .saturating_mul(2)
            .min(PLATFORM_RECALL_MAX_MESSAGES);
        let before = match &self.message.message_id {
            MessageId::Native(id) | MessageId::Follow(id, _) => Some(id.as_str()),
            MessageId::Github(_) | MessageId::Wake { .. } | MessageId::Job { .. } => None,
        };
        let read = tokio::time::timeout_at(
            deadline,
            history.recent(&self.message.conversation, after, before, limit),
        )
        .await;
        let reason = match read {
            Ok(Ok(mut messages)) => {
                messages.retain(seeds);
                let names = self.names(&messages, deadline).await;
                return Some((messages, names));
            }
            Ok(Err(error)) => error.category(),
            Err(_) => "timeout",
        };
        tracing::warn!(
            event = "gateway_recall_failed",
            source = "platform",
            reason,
            "gateway.recall.failed"
        );
        None
    }

    async fn names(&self, messages: &[PastMessage], deadline: tokio::time::Instant) -> Names {
        let mut unregistered = BTreeSet::new();
        let mut principals = HashMap::new();
        if let Some(sender) = self.sender {
            principals.insert(self.message.subject.name().clone(), sender.clone());
        }
        let claims = messages
            .iter()
            .filter(|message| !message.from_bot && &message.subject != self.message.subject.name())
            .map(|message| &message.subject)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(|subject| {
                let past = AttestedSubject::one(subject.clone()).ok()?;
                chat_claim_for(self.route, self.message, past).ok()
            })
            .collect::<Vec<_>>();
        if !claims.is_empty()
            && let Ok(client) = self.runner.broker.leg_client()
        {
            let client = &client;
            let lookups = futures_util::stream::iter(claims)
                .map(|claim| async move {
                    let subject = claim.subjects.name().clone();
                    let principal = match client.session_surface(Some(claim)).await {
                        Ok(surface) => surface.principal,
                        Err(ClientError::SessionRefused(SessionRefusal::AgentDenied {
                            principal,
                        })) => Some(principal),
                        Err(ClientError::SessionRefused(SessionRefusal::UnmappedSubject)) => None,
                        Err(_) => return None,
                    };
                    Some((subject, principal))
                })
                .buffer_unordered(PRINCIPAL_LOOKUPS_IN_FLIGHT)
                .for_each(|named| {
                    if let Some((subject, principal)) = named {
                        if let Some(principal) = principal {
                            principals.insert(subject, principal);
                        } else {
                            unregistered.insert(subject);
                        }
                    }
                    std::future::ready(())
                });
            tokio::time::timeout_at(deadline, lookups)
                .await
                .unwrap_or_default();
        }
        Names {
            principals,
            unregistered,
            shared: self.message.conversation.kind != ConversationKind::DirectMessage,
        }
    }
}

fn horizon(window: MemoryWindow) -> SystemTime {
    SystemTime::now()
        .checked_sub(window.forget_after)
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

fn platform_window(
    messages: Vec<PastMessage>,
    names: &Names,
    window: MemoryWindow,
    transport_kind: ChatTransportKind,
) -> RecalledWindow {
    let newest = messages.last().map(|message| message.id.clone());
    let mut turns = Vec::new();
    let mut assets = Vec::new();
    let mut pending_user = String::new();
    let mut next_asset_id = 1;
    for message in messages {
        let label = names.label(&message);
        let mut text = if message.from_bot {
            match transport_kind {
                ChatTransportKind::Discord => {
                    crate::progress::Footer::without_discord_footer(&message.text).to_owned()
                }
                ChatTransportKind::Fauxlack
                | ChatTransportKind::Slack
                | ChatTransportKind::Telegram
                | ChatTransportKind::Whatsapp
                | ChatTransportKind::Github
                | ChatTransportKind::Local => message.text,
            }
        } else {
            message.text
        };
        for asset in message.assets {
            text.push_str(&asset::attached_marker(next_asset_id, &asset.name));
            assets.push(RecalledAsset {
                id: next_asset_id,
                asset,
                arrived: message.at,
            });
            next_asset_id += 1;
        }
        if message.from_bot {
            if text.is_empty() {
                continue;
            }
            let user = if pending_user.is_empty() {
                "[gateway: earlier in this conversation]".to_owned()
            } else {
                std::mem::take(&mut pending_user)
            };
            turns.push(ConversationTurn::completed(user, text));
        } else {
            if !pending_user.is_empty() {
                pending_user.push('\n');
            }
            pending_user.push_str(&format!("{label}\n{text}"));
        }
    }
    if !pending_user.is_empty() {
        turns.push(ConversationTurn::unanswered(pending_user));
    }
    RecalledWindow {
        seed: RecallSeed::Platform(History::from_turns(window.limits, turns)),
        assets,
        next_asset_id,
        newest,
    }
}

impl Delta {
    fn block(self, store: &AssetStore, access: &AssetAccess) -> Option<String> {
        if self.messages.is_empty() {
            return None;
        }
        let arriving = self
            .messages
            .iter()
            .flat_map(|message| message.assets.iter().cloned())
            .collect();
        let registered = store.assets_for_access(access, arriving, Instant::now());
        let mut ids = registered.arrived.into_iter();
        let mut block = String::new();
        for message in &self.messages {
            if !block.is_empty() {
                block.push('\n');
            }
            block.push_str(&format!("{}\n{}", self.names.label(message), message.text));
            for (asset, id) in message.assets.iter().zip(ids.by_ref()) {
                block.push_str(&asset::attached_marker(id, &asset.name));
            }
        }
        Some(block)
    }
}

pub(crate) const RESTRICTED_REPLY_ASSETS_NOTE: &str = "[gateway: this chat shows only image/png and \
image/jpeg; convert other images before `asset send`.]";

fn limits_line(
    limits: dekopon_agent::prompt::PromptLimits,
    max_duration: Option<Duration>,
) -> String {
    let steps = counted(limits.max_steps.into(), "step", "steps");
    let calls = counted(
        limits.max_capability_calls.into(),
        "capability call",
        "capability calls",
    );
    match max_duration {
        Some(duration) if duration.as_secs() % 60 == 0 => format!(
            "[gateway: {steps}, {calls} and {} per message.]",
            counted(duration.as_secs() / 60, "minute", "minutes")
        ),
        Some(duration) => format!(
            "[gateway: {steps}, {calls} and {} per message.]",
            counted(duration.as_secs(), "second", "seconds")
        ),
        None => format!("[gateway: {steps} and {calls} per message.]"),
    }
}

fn counted(count: u64, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}

fn attribution_header(principal: Option<&PrincipalId>) -> String {
    match principal {
        Some(principal) => format!("[gateway: authenticated participant: {principal}]\n"),
        None => "[gateway: unmapped participant]\n".to_owned(),
    }
}

fn attributed_prompt(principal: Option<&PrincipalId>, text: &str) -> String {
    bound_inbound(&format!("{}{text}", attribution_header(principal)))
}

#[derive(Clone, Copy)]
enum InventoryPath {
    Turn,
    Follow,
    Steer,
}

struct PromptFrame<'a> {
    inventory: Option<&'a Mutex<asset::InventoryUsage>>,
    principal: Option<&'a PrincipalId>,
    delivery: Option<&'a str>,
    stop: Option<&'a str>,
}

impl PromptFrame<'_> {
    fn inventory_prompt(
        &self,
        text: &str,
        registered: &asset::Registered,
        images_supported: bool,
        reader: asset::TextReader,
        notice_bytes: usize,
    ) -> String {
        let original_text = text;
        let text = if text.trim().is_empty() { "" } else { text };
        let separator = if text.is_empty() { "" } else { "\n\n" };
        let budget = crate::transport::MAX_INBOUND_TEXT_BYTES
            .saturating_sub(text.len())
            .saturating_sub(separator.len())
            .saturating_sub(attribution_header(self.principal).len())
            .saturating_sub(notice_bytes);
        let note = asset::reference_note(registered, images_supported, reader, budget);
        if let Some(inventory) = self.inventory {
            inventory.lock().note(&note, registered);
        }
        debug_assert_eq!(note.listed + note.omitted, registered.inventory.len());
        debug_assert!(note.bytes <= budget);
        if note.text.is_empty() {
            original_text.to_owned()
        } else {
            format!("{text}{separator}{}", note.text)
        }
    }

    fn inventory(
        &self,
        text: &str,
        registered: &asset::Registered,
        images_supported: bool,
        reader: asset::TextReader,
        path: InventoryPath,
    ) -> String {
        let reserved = self.delivery.map_or(0, |notice| notice.len() + 1)
            + self.stop.map_or(0, |notice| notice.len() + 1);
        let text = self.inventory_prompt(text, registered, images_supported, reader, reserved);
        let text = match path {
            InventoryPath::Turn | InventoryPath::Follow => match self.stop {
                Some(notice) => bound_inbound(&format!("{notice}\n{text}")),
                None => text,
            },
            InventoryPath::Steer => text,
        };
        let text = match path {
            InventoryPath::Turn => match self.delivery {
                Some(notice) => bound_inbound(&format!("{notice}\n{text}")),
                None => text,
            },
            InventoryPath::Follow | InventoryPath::Steer => text,
        };
        attributed_prompt(self.principal, &text)
    }
}

fn message_span(
    route: &BoundRoute,
    message: &InboundMessage,
    receipts: &Dispositions,
) -> tracing::Span {
    let span = tracing::info_span!(
        parent: &message.receive_span,
        "gateway.message",
        transport = %message.transport,
        agent = %route.agent,
        outcome = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
        busy.cause = tracing::field::Empty,
        batch.members = receipts.spans.len(),
    );
    for receipt in &receipts.spans {
        dekopon_telemetry::link_span(&span, receipt);
    }
    span
}

#[cfg(test)]
pub(crate) fn run_session(
    runner: Arc<SessionRunner>,
    route: BoundRoute,
    message: InboundMessage,
    driver: Arc<dyn ChatDriver>,
) -> impl std::future::Future<Output = ()> + Send {
    run_session_resolving(
        runner,
        route,
        message,
        driver,
        (String::new(), None, None),
        |_, queued| Some((queued.clone(), String::new())),
    )
}

#[cfg(test)]
pub(crate) fn run_session_resolving(
    runner: Arc<SessionRunner>,
    route: BoundRoute,
    message: InboundMessage,
    driver: Arc<dyn ChatDriver>,
    (digest, ticket, delivery): (
        String,
        Option<crate::transport::github::AdmissionTicket>,
        Option<crate::wake::DeliveryTicket>,
    ),
    resolve: impl Fn(&InboundMessage, &BoundRoute) -> Option<(BoundRoute, String)> + Send + 'static,
) -> impl std::future::Future<Output = ()> + Send {
    run_session_serving(
        runner,
        route,
        message,
        driver,
        (
            Serving {
                digest,
                calls: None,
            },
            ticket,
            delivery,
        ),
        move |message, queued| {
            resolve(message, queued).map(|(route, digest)| {
                (
                    route,
                    Serving {
                        digest,
                        calls: None,
                    },
                )
            })
        },
    )
}

pub(crate) fn run_session_serving(
    runner: Arc<SessionRunner>,
    route: BoundRoute,
    message: InboundMessage,
    driver: Arc<dyn ChatDriver>,
    (serving, ticket, delivery): (
        Serving,
        Option<crate::transport::github::AdmissionTicket>,
        Option<crate::wake::DeliveryTicket>,
    ),
    resolve: impl Fn(&InboundMessage, &BoundRoute) -> Option<(BoundRoute, Serving)> + Send + 'static,
) -> impl std::future::Future<Output = ()> + Send {
    let receipts = match &message.message_id {
        MessageId::Github(_) => Dispositions::new(vec![message.receive_span.clone()]),
        MessageId::Native(_)
        | MessageId::Follow(..)
        | MessageId::Wake { .. }
        | MessageId::Job { .. } => Dispositions::new(message.constituents.clone()),
    }
    .with_delivery(delivery);
    // Admission runs before the task is spawned, so a later event for this message finds it in
    // the gate instead of racing the task's first poll.
    let span = message_span(&route, &message, &receipts);
    let admitting = span.in_scope(|| admit(&runner, &route, message, receipts, ticket));
    async move {
        let mut held_by = dekopon_telemetry::span_trace_context(&span);
        let mut admission = execute(
            &runner,
            &route,
            admitting,
            &driver,
            (&serving, &mut KeptMarks::default()),
        )
        .instrument(span)
        .await;
        let mut due = Vec::new();
        while let Some(current) = admission {
            let resolved = current.next_or_release_with(&resolve, &mut due);
            KeptMarks(std::mem::take(&mut due))
                .mark(driver.as_ref(), &route)
                .await;
            let Some(ResolvedFollowUp {
                admission: next,
                mut followup,
                evidence: serving,
            }) = resolved
            else {
                break;
            };
            let mut kept = KeptMarks(std::mem::take(&mut followup.kept));
            let span = message_span(&followup.route, &followup.message, &followup.receipts);
            if let Some(parts) = held_by {
                dekopon_telemetry::link_remote(&span, parts);
            }
            held_by = dekopon_telemetry::span_trace_context(&span);
            admission = Some(
                run_admitted(
                    &runner,
                    &followup.route,
                    followup.message,
                    &driver,
                    followup.receipts,
                    (next, &serving, &mut kept),
                )
                .instrument(span)
                .await,
            );
        }
        drop(route);
        runner.models.retire();
    }
}

struct Admitting {
    admitted: Admit,
    liveness: Option<crate::transport::LivenessTarget>,
    message_kind: dekopon_broker_protocol::ConversationKind,
    acknowledges_queue: bool,
    notice: Option<crate::jobs::Notice>,
}

fn admit(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: InboundMessage,
    receipts: Dispositions,
    ticket: Option<crate::transport::github::AdmissionTicket>,
) -> Admitting {
    if message.constituents.is_empty() {
        crate::collection::record_received(&message);
    }
    let liveness = message.liveness.clone();
    let message_kind = message.conversation.kind;
    let acknowledges_queue = match message.message_id {
        MessageId::Native(_) => true,
        MessageId::Follow(..) => message.is_slack_group_dm(),
        MessageId::Github(_) | MessageId::Wake { .. } | MessageId::Job { .. } => false,
    };
    let notice = crate::jobs::Notice::of(&message);
    let admitted = runner.gate.admit(route, message, receipts);
    if let Some(ticket) = ticket {
        use crate::transport::github::Acked;
        let answer = match &admitted {
            Admit::Admitted(..) => Acked::Admitted,
            Admit::Queued => Acked::Queued,
            Admit::Steered(_) | Admit::Full(..) | Admit::Saturated(..) => Acked::Busy,
        };
        ticket.answer(answer);
    }
    Admitting {
        admitted,
        liveness,
        message_kind,
        acknowledges_queue,
        notice,
    }
}

async fn execute(
    runner: &SessionRunner,
    route: &BoundRoute,
    Admitting {
        admitted,
        liveness,
        message_kind,
        acknowledges_queue,
        notice,
    }: Admitting,
    driver: &Arc<dyn ChatDriver>,
    (serving, kept): (&Serving, &mut KeptMarks),
) -> Option<SessionAdmission> {
    match admitted {
        Admit::Admitted(admission, message, receipts) => {
            if let Some(notice) = &notice {
                notice.record("new-turn");
            }
            Some(
                run_admitted(
                    runner,
                    route,
                    message,
                    driver,
                    receipts,
                    (admission, serving, kept),
                )
                .await,
            )
        }
        Admit::Steered(receipts) => {
            if let Some(notice) = &notice {
                notice.record("steered");
            }
            tracing::Span::current().record("outcome", MessageOutcome::Steered.label());
            receipts.finish(MessageOutcome::Steered);
            acknowledge_steer(driver.as_ref(), liveness.as_ref(), route, message_kind).await;
            None
        }
        Admit::Queued => {
            if let Some(notice) = &notice {
                notice.record("queued");
            }
            tracing::Span::current().record("outcome", MessageOutcome::Queued.label());
            if acknowledges_queue {
                acknowledge_steer(driver.as_ref(), liveness.as_ref(), route, message_kind).await;
            }
            None
        }
        Admit::Full(message, mut receipts) | Admit::Saturated(message, mut receipts) => {
            if let Some(notice) = &notice {
                notice.record("dropped");
            }
            receipts
                .settle(crate::wake::DeliveryDisposition::Rejected)
                .await;
            tracing::info!(
                event = "gateway_session_rejected",
                reason = "busy",
                "gateway.session.rejected"
            );
            let can_reply = match &message.message_id {
                MessageId::Github(_) | MessageId::Follow(..) | MessageId::Wake { .. } => false,
                MessageId::Native(_) | MessageId::Job { .. } => true,
            };
            if can_reply
                && notice.is_none()
                && (runner.reply_on_busy || !message.constituents.is_empty())
                && let Some(_reply) = runner.gate.refusal()
            {
                answer(driver, &message, BUSY_REPLY).await;
            }
            tracing::Span::current().record("outcome", MessageOutcome::Busy.label());
            receipts.finish(MessageOutcome::Busy);
            None
        }
    }
}

async fn acknowledge_steer(
    driver: &dyn ChatDriver,
    target: Option<&crate::transport::LivenessTarget>,
    route: &BoundRoute,
    kind: dekopon_broker_protocol::ConversationKind,
) {
    if acknowledges_queued(route, kind)
        && let (Some(ack), Some(target)) = (driver.steer_ack(), target)
        && let Err(error) = crate::progress::bounded(ack.seen(target)).await
    {
        tracing::debug!(event = "gateway_steer_ack_failed", transport = %route.transport, error = %error, "gateway.steer.ack.failed");
    }
}

async fn run_admitted(
    runner: &SessionRunner,
    route: &BoundRoute,
    mut message: InboundMessage,
    driver: &Arc<dyn ChatDriver>,
    mut receipts: Dispositions,
    (admission, serving, kept): (SessionAdmission, &Serving, &mut KeptMarks),
) -> SessionAdmission {
    if let MessageId::Github(batch) = &message.message_id {
        message.text = batch.note();
    }
    if matches!(message.message_id, MessageId::Github(_))
        || message.trigger_instructions.is_some()
        || crate::wake::space_wake(&message)
    {
        record_admission(&message, "started", 0, None);
    }
    let cancellation = admission.cancellation();
    let Ended { outcome, deferred } = session(
        runner,
        route,
        &message,
        driver,
        TurnStart {
            key: admission.key.clone(),
            cancellation,
            admission: admission.kind,
            work: admission.work,
            calls: serving.calls.clone(),
        },
        kept,
    )
    .instrument(tracing::info_span!(
        "gateway.session",
        generation.digest = serving.digest,
        agent = %route.agent,
        gen_ai.agent.name = %route.agent,
        gen_ai.operation.name = "invoke_agent",
        conversation.kind = message.conversation.kind.as_str(),
        conversation.container = message.conversation.container.as_deref().unwrap_or_default(),
        conversation.id = message.conversation.id.as_str(),
        conversation.thread = message.conversation.thread.as_deref().unwrap_or_default(),
        conversation.turns = tracing::field::Empty,
        conversation.bytes = tracing::field::Empty,
        conversation.recall_source = tracing::field::Empty,
        conversation.recalled_turns = tracing::field::Empty,
        conversation.carried_assets = tracing::field::Empty,
    ))
    .await;
    let span = tracing::Span::current();
    span.record("outcome", outcome.label());
    if outcome.is_error() {
        span.record("otel.status_code", "error");
    }
    receipts
        .settle(crate::wake::DeliveryDisposition::Handled)
        .await;
    receipts.finish(outcome);
    match outcome {
        MessageOutcome::ContextOnly => {
            if marks_kept(route, message.conversation.kind)
                && let Some(target) = &message.liveness
            {
                kept.0.push(target.clone());
            }
            admission.carry(std::mem::take(&mut kept.0));
        }
        MessageOutcome::Answered
        | MessageOutcome::Declined
        | MessageOutcome::Refused
        | MessageOutcome::Failed
        | MessageOutcome::ReplyFailed
        | MessageOutcome::Cancelled
        | MessageOutcome::Sealed
        | MessageOutcome::Unauthorized
        | MessageOutcome::FollowInactive
        | MessageOutcome::Steered
        | MessageOutcome::Queued
        | MessageOutcome::Busy
        | MessageOutcome::RouteLost => kept.mark(driver.as_ref(), route).await,
    }
    crate::memory::generation::drain(runner, deferred).await;
    admission
}

struct Ended {
    outcome: MessageOutcome,
    deferred: Deferred,
}

impl From<MessageOutcome> for Ended {
    fn from(outcome: MessageOutcome) -> Self {
        Self {
            outcome,
            deferred: Deferred::default(),
        }
    }
}

struct Turn {
    outcome: Result<dekopon_agent::prompt::PromptOutcome, SessionError>,
    captured: Option<dekopon_agent::prompt::CapturedTurn>,
    request: Option<String>,
    images: Vec<dekopon_agent::attachment::GeneratedImage>,
    commit: Option<Commit>,
    pins: Vec<crate::memory::record::PinLine>,
    choice: Option<crate::memory::record::ChoiceLine>,
    recalled: Option<journal::records::Snapshot>,
}

impl Turn {
    fn unstarted(
        outcome: Result<dekopon_agent::prompt::PromptOutcome, SessionError>,
        request: String,
    ) -> Self {
        Self {
            outcome,
            captured: None,
            request: Some(request),
            images: Vec::new(),
            commit: None,
            pins: Vec::new(),
            choice: None,
            recalled: None,
        }
    }
}

struct TakenSteer {
    text: String,
    room_text: Option<String>,
    arrived: Vec<u64>,
}

struct SessionSteers {
    gate: SessionGate,
    key: AdmissionKey,
    cancellation: SessionCancellation,
    store: Arc<AssetStore>,
    access: AssetAccess,
    images_supported: bool,
    text_reader: asset::TextReader,
    delivery_notice: Option<&'static str>,
    stop_notice: Option<String>,
    principal: Option<PrincipalId>,
    participants: Option<participants::Drain>,
    received_at: tokio::time::Instant,
    inventory: Arc<Mutex<asset::InventoryUsage>>,
    raw_texts: Mutex<Vec<TakenSteer>>,
    taken: Mutex<Vec<String>>,
}

impl SteerSource for SessionSteers {
    fn take(&self) -> Vec<Steer> {
        match &self.participants {
            Some(drain) => match drain.take(participants::DrainMode::Take) {
                participants::Batch::Steers(steers) => steers.stage(self),
                participants::Batch::Sealed(_) => Vec::new(),
            },
            None => self.stage(self.gate.take_steers(&self.key)),
        }
    }

    fn seal_or_take(&self) -> Handoff {
        if let Some(drain) = &self.participants {
            return match drain.take(participants::DrainMode::SealOrTake) {
                participants::Batch::Steers(steers) => Handoff::Steers(steers.stage(self)),
                participants::Batch::Sealed(seal) => Handoff::Sealed(seal),
            };
        }
        match self.gate.seal_or_take(&self.key, &self.cancellation) {
            Taken::Steers(steers) => Handoff::Steers(self.stage(steers)),
            Taken::Sealed(seal) => Handoff::Sealed(seal),
        }
    }

    fn seal(&self) -> Seal {
        self.gate.seal(&self.key, &self.cancellation)
    }
}

impl SessionSteers {
    fn stage(&self, steers: Vec<InboundMessage>) -> Vec<Steer> {
        self.stage_participants(
            steers
                .into_iter()
                .map(|message| participants::Authorized {
                    message,
                    principal: self.principal.clone(),
                    join: None,
                    handle: None,
                })
                .collect(),
        )
    }

    fn stage_participants(&self, steers: Vec<participants::Authorized>) -> Vec<Steer> {
        steers
            .into_iter()
            .map(
                |participants::Authorized {
                     mut message,
                     principal,
                     join,
                     handle,
                 }| {
                    let steer = &mut message;
                    match &steer.message_id {
                        MessageId::Job { .. } => {
                            return Steer::Notice(std::mem::take(&mut steer.text));
                        }
                        MessageId::Native(id) => self.taken.lock().push(id.clone()),
                        MessageId::Github(_) | MessageId::Wake { .. } | MessageId::Follow(..) => {}
                    }
                    self.taken.lock().append(&mut steer.folded);
                    let seconds = steer
                        .received_at
                        .saturating_duration_since(self.received_at)
                        .as_secs();
                    let text = bound_inbound(&format!(
                        "[gateway: sent while you were working, +{seconds}s]\n{}",
                        steer.text
                    ));
                    let registered = self.store.assets_for_access(
                        &self.access,
                        std::mem::take(&mut steer.assets),
                        Instant::now(),
                    );
                    let recorded =
                        bound_inbound(&format!("{text}{}", asset::arrival_markers(&registered)));
                    let prompt = PromptFrame {
                        inventory: Some(&self.inventory),
                        principal: principal.as_ref(),
                        delivery: self.delivery_notice,
                        stop: self.stop_notice.as_deref(),
                    }
                    .inventory(
                        &text,
                        &registered,
                        self.images_supported,
                        self.text_reader,
                        InventoryPath::Steer,
                    );
                    let prompt = participants::with_handle(prompt, handle);
                    let prompt = participants::with_join(prompt, join.as_deref());
                    let recorded = participants::with_handle(
                        attributed_prompt(principal.as_ref(), &recorded),
                        handle,
                    );
                    self.raw_texts.lock().push(TakenSteer {
                        room_text: steer
                            .slack_room_text
                            .take()
                            .map(|text| attributed_prompt(principal.as_ref(), &text)),
                        text: std::mem::take(&mut steer.text),
                        arrived: registered.arrived,
                    });
                    Steer::Person { prompt, recorded }
                },
            )
            .collect()
    }

    fn user_text(&self, prompt: &str) -> String {
        let mut text = prompt.to_owned();
        for steer in self.raw_texts.lock().iter() {
            text.push_str("\n\n");
            text.push_str(&steer.text);
        }
        text
    }
}

fn task_time_reference(
    now: dekopon_model_token_governor::UnixMillis,
) -> Result<String, time::error::Error> {
    let timestamp = time::OffsetDateTime::from_unix_timestamp(now.0.div_euclid(1_000))?
        .format(&time::format_description::well_known::Rfc3339)?;
    Ok(format!(
        "[gateway: Dekopon runtime time reference, sampled for this task: {timestamp} (UTC). \
         This is a fixed sample, not a continuously advancing clock. UTC does not establish \
         your timezone. For time-sensitive work much later, obtain a newer reading through \
         an already-authorized clock if available; otherwise state the sample's age limitation.]"
    ))
}

async fn session(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
    driver: &Arc<dyn ChatDriver>,
    start: TurnStart,
    kept: &mut KeptMarks,
) -> Ended {
    let cancellation = start.cancellation.clone();
    let key = start.key.clone();
    runner.assets.finish_publications().await;
    let mut publication = None;
    let ended = session_turn(
        runner,
        route,
        message,
        driver,
        start,
        (&mut publication, kept),
    )
    .await;
    runner.gate.resolve_mapping(&key, &cancellation, false);
    drop(publication);
    runner.assets.finish_publications().await;
    ended
}

fn leads_history(fact: &MemoryFact) -> bool {
    match fact {
        MemoryFact::Fidelity { .. } => true,
        MemoryFact::WindowOmission { .. }
        | MemoryFact::Omitted { .. }
        | MemoryFact::Replaced { .. }
        | MemoryFact::GrantBoundary
        | MemoryFact::SlackGroupDm
        | MemoryFact::ThreadWithoutMemory
        | MemoryFact::RecallFailed { .. } => false,
    }
}

#[expect(
    clippy::too_many_lines,
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn session_turn(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
    driver: &Arc<dyn ChatDriver>,
    TurnStart {
        key: gate_key,
        cancellation,
        admission,
        work,
        calls: turn_calls,
    }: TurnStart,
    (publication, kept): (&mut Option<asset::Publication>, &mut KeptMarks),
) -> Ended {
    let time_reference = match task_time_reference(runner.metering.now()) {
        Ok(reference) => reference,
        Err(error) => {
            tracing::error!(event = "gateway_session_failed", category = "time-reference", %error, "gateway.session.failed");
            return MessageOutcome::Failed.into();
        }
    };
    let room_journal = slack_history::enabled(route, message);
    let shared_state = route.memory.window().is_some()
        && message.conversation.kind != ConversationKind::DirectMessage
        && !room_journal;
    let mut key = ConversationKey::of(
        &route.agent,
        &route.transport,
        &message.conversation,
        (!shared_state && !room_journal).then(|| message.subject.name()),
    );
    let mut seal_key = if room_journal && message.is_slack_group_dm() {
        key.slack_room(slack_history::room_thread(route, message))
    } else {
        key.clone()
    };
    if room_journal {
        key = key.slack_room_participant(message.subject.name());
    }
    let is_follow = matches!(message.message_id, MessageId::Follow(..));
    let slack_group_dm = message.is_slack_group_dm();
    let room_follow = is_follow && slack_group_dm;
    let is_space_wake = crate::wake::space_wake(message);
    let is_digest = message
        .message_id
        .wake_origin()
        .is_some_and(crate::wake::WakeOrigin::is_digest);
    let follow = runner.follow.as_ref().filter(|_| route.follow);
    if (message.is_slack_group_dm() || independent_follow_thread(route, message))
        && matches!(
            message.message_id,
            MessageId::Native(_) | MessageId::Follow(..)
        )
        && let Some(table) = follow
    {
        table
            .wait_for_group_stop(&route.follow_key(&message.conversation))
            .await;
    }
    let invitation = if let MessageId::Follow(_, id) = &message.message_id {
        let key = route.follow_key(&message.conversation);
        let Some(invitation) = follow.and_then(|table| table.running_invitation(key, *id)) else {
            tracing::info!(
                audit.event = "gateway.follow",
                operation = "refused",
                route = route.route_index,
                reason = "inactive",
                "gateway.follow"
            );
            return MessageOutcome::FollowInactive.into();
        };
        Some(invitation)
    } else {
        None
    };
    let mut sealed = sealed_conversation(
        runner,
        &seal_key,
        route
            .memory
            .window()
            .map_or(crate::config::DEFAULT_FORGET_AFTER, |window| {
                window.forget_after
            }),
    )
    .await;
    if reject_sealed_thread(runner, message, driver, sealed).await {
        return MessageOutcome::Sealed.into();
    }
    let leg = match connect(runner, route, message).await {
        Ok(leg) => leg,
        Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::SessionRefused(
            refusal,
        )))) => {
            revoke_thread_ownership(runner, message).await;
            let quiet = message.trigger_instructions.is_some()
                && match &refusal {
                    SessionRefusal::UnmappedSubject | SessionRefusal::AgentDenied { .. } => true,
                    SessionRefusal::Other => false,
                };
            let reply = match refusal {
                SessionRefusal::UnmappedSubject => {
                    tracing::info!(
                        audit.event = "gateway.session.rejected",
                        event = "gateway_session_rejected",
                        transport = message.transport.as_str(),
                        route = route.route_index,
                        conversation.kind = message.conversation.kind.as_str(),
                        conversation.container = message
                            .conversation
                            .container
                            .as_deref()
                            .unwrap_or_default(),
                        conversation.id = message.conversation.id.as_str(),
                        conversation.thread =
                            message.conversation.thread.as_deref().unwrap_or_default(),
                        subject = message.subject.name().canonical(),
                        reason = "unmapped-subject",
                        admission.trigger = quiet.then_some("message-trigger"),
                        "gateway.session.rejected"
                    );
                    if room_journal {
                        slack_history::record_refusal(runner, route, &key, message, None).await;
                        return MessageOutcome::Unauthorized.into();
                    }
                    if !quiet && !runner.gate.stranger_reply() {
                        return MessageOutcome::Unauthorized.into();
                    }
                    match route.indicators.get(&message.conversation.kind) {
                        Some(resolved) => match &resolved.strangers {
                            StrangerReply::Silent => return MessageOutcome::Unauthorized.into(),
                            StrangerReply::Reply(text) => text.clone(),
                        },
                        None => DEFAULT_STRANGER_REPLY.to_owned(),
                    }
                }
                SessionRefusal::AgentDenied { principal } => {
                    if room_journal {
                        slack_history::record_refusal(
                            runner,
                            route,
                            &key,
                            message,
                            Some(&principal),
                        )
                        .await;
                    }
                    tracing::info!(
                        event = "gateway_session_rejected",
                        transport = message.transport.as_str(),
                        route = route.route_index,
                        conversation.kind = message.conversation.kind.as_str(),
                        conversation.container = message
                            .conversation
                            .container
                            .as_deref()
                            .unwrap_or_default(),
                        conversation.id = message.conversation.id.as_str(),
                        conversation.thread =
                            message.conversation.thread.as_deref().unwrap_or_default(),
                        subject = message.subject.name().canonical(),
                        reason = "agent-denied",
                        admission.trigger = quiet.then_some("message-trigger"),
                        "gateway.session.rejected"
                    );
                    UNAUTHORIZED_REPLY.to_owned()
                }
                SessionRefusal::Other => {
                    tracing::info!(
                        event = "gateway_session_rejected",
                        reason = "attestation-refused",
                        "gateway.session.rejected"
                    );
                    UNAUTHORIZED_REPLY.to_owned()
                }
            };
            if !is_follow && !is_space_wake && !quiet && answer(driver, message, &reply).await {
                reply_delivered(MessageOutcome::Unauthorized);
            }
            return MessageOutcome::Unauthorized.into();
        }
        Err(SessionError::BrokerLeg(BrokerLegError::Client(ClientError::Remote {
            code, ..
        }))) if code == ERROR_UNAUTHENTICATED => {
            revoke_thread_ownership(runner, message).await;
            tracing::info!(
                event = "gateway_session_rejected",
                reason = "attestation-refused",
                "gateway.session.rejected"
            );
            if !is_follow && !is_space_wake && answer(driver, message, UNAUTHORIZED_REPLY).await {
                reply_delivered(MessageOutcome::Unauthorized);
            }
            return MessageOutcome::Unauthorized.into();
        }
        Err(error) => {
            tracing::error!(
                event = "gateway_session_failed",
                category = error.category(),
                error = %error,
                "gateway.session.failed"
            );
            if !is_follow && !is_space_wake && answer(driver, message, FAILURE_REPLY).await {
                reply_delivered(MessageOutcome::Failed);
            }
            return MessageOutcome::Failed.into();
        }
    };
    let identifiers = IdSequence::for_session();
    let leg = leg.with_identifiers(identifiers.clone());
    let leg = if matches!(message.message_id, MessageId::Wake { .. }) {
        let threads = runner.shell_threads.clone();
        let leg = leg.with_cancel_signal(cancellation.signal());
        let authorize = move || {
            let tree = dekopon_process::TreeContext::new(
                ShellLimits::default(),
                CallBudget::new(1),
                threads,
            )
            .with_cancel(leg.cancel_signals());
            let allowed = dekopon_shell::authorize_host_action(
                &leg,
                crate::wake::DELIVER_WAKE_CAPABILITY,
                serde_json::json!({}),
                &tree,
            );
            allowed.then_some(leg)
        };
        match runner
            .thread_owner
            .run(&runner.shell_threads, crate::threads::Work::Turn, authorize)
            .await
        {
            Ok(Some(leg)) => leg,
            Ok(None) => {
                tracing::info!(
                    event = "gateway_session_rejected",
                    reason = "wake-delivery-not-authorized",
                    "gateway.session.rejected"
                );
                return MessageOutcome::Unauthorized.into();
            }
            Err(error) => {
                tracing::error!(
                    event = "gateway_session_failed",
                    category = "wake-delivery-authorization-task",
                    error = %error,
                    "gateway.session.failed"
                );
                return MessageOutcome::Failed.into();
            }
        }
    } else {
        leg
    };

    let space_grants = if shared_state {
        leg.space_grants()
    } else {
        None
    };
    if space_grants.is_some() {
        key = ConversationKey::for_space(
            dekopon_core::SpaceKey {
                agent: route.agent.clone(),
                transport: message.transport.clone().into(),
                workspace: message.conversation.container.clone().map(Into::into),
                channel: message.conversation.id.clone().into(),
            },
            message.conversation.thread.clone(),
        );
        seal_key = key.clone();
        sealed = sealed_conversation(
            runner,
            &seal_key,
            route
                .memory
                .window()
                .map_or(crate::config::DEFAULT_FORGET_AFTER, |window| {
                    window.forget_after
                }),
        )
        .await;
        if reject_sealed_thread(runner, message, driver, sealed).await {
            return MessageOutcome::Sealed.into();
        }
    }
    // Same-sender steers use this leg; other senders and wakes open their own follow-up leg.
    let granted = leg.granted();
    // Removing the entry, not just refusing further calls, matters because a revoked subject's
    // exchange left resident for its idle timeout would hold exactly the text the revocation was
    // about.
    if room_journal && leg.principal().is_none() {
        slack_history::record_refusal(runner, route, &key, message, None).await;
        return MessageOutcome::Unauthorized.into();
    }
    if granted.is_empty() {
        if room_journal {
            slack_history::record_refusal(runner, route, &key, message, leg.principal()).await;
        }
        revoke_thread_ownership(runner, message).await;
        if space_grants.is_none() {
            runner
                .conversations
                .remove(&key, EvictionReason::GrantChanged);
        }
        tracing::info!(
            event = "gateway_session_rejected",
            transport = message.transport.as_str(),
            route = route.route_index,
            conversation.kind = message.conversation.kind.as_str(),
            conversation.container = message
                .conversation
                .container
                .as_deref()
                .unwrap_or_default(),
            conversation.id = message.conversation.id.as_str(),
            conversation.thread = message.conversation.thread.as_deref().unwrap_or_default(),
            subject = message.subject.name().canonical(),
            reason = "unauthorized",
            "gateway.session.rejected"
        );
        if !is_follow && !is_space_wake && answer(driver, message, UNAUTHORIZED_REPLY).await {
            reply_delivered(MessageOutcome::Unauthorized);
        }
        return MessageOutcome::Unauthorized.into();
    }
    let context_only = match work {
        TurnWork::Run => false,
        TurnWork::ContextOnly => true,
    };
    if context_only
        && slack_history::record_context(runner, route, &key, message, leg.principal()).await
    {
        return MessageOutcome::ContextOnly.into();
    }
    kept.mark(driver.as_ref(), route).await;
    let mapped_participants = !room_journal
        && participants::Mapping::for_turn(message) == participants::Mapping::Pending
        && leg.space_grants().is_some()
        && !is_space_wake;
    runner
        .gate
        .resolve_mapping(&gate_key, &cancellation, mapped_participants);
    let asker_handle = mapped_participants.then_some(participants::Handle::ASKER);
    let asker_join = mapped_participants.then(|| participants::join_line(&leg));
    let granted = space_grants.map_or(granted, |grants| {
        grants.iter().map(ToString::to_string).collect()
    });
    // A chat thread becomes a continuation surface only after this exact sender's fresh broker
    // grant succeeds; merely mentioning the bot or putting coordinates in model text cannot claim
    // one.
    claim_thread_ownership(runner, route, message).await;
    let principal = leg.principal().cloned();
    let personalization = personal_settings(runner, route, message, principal.as_ref()).await;
    let authored_instructions = match personalization.applied_prompt(route.private_prompt_overrides)
    {
        Some("") => None,
        Some(prompt) => Some(prompt),
        None => route.instructions.as_deref(),
    };
    let agent_config = agent_config_view(
        route.agent.as_str(),
        &route.description,
        route.model_class.as_deref(),
        authored_instructions,
        &route.skills,
        route.limits,
        route.memory,
        &leg,
    );

    let mut memory_facts = Vec::new();
    let room_message = slack_history::source(message)
        .zip(message.slack_room_text.as_deref())
        .filter(|_| room_journal && principal.is_some());
    let window = if room_journal && room_message.is_none() {
        None
    } else {
        route.memory.window()
    };
    let (journal_key, audience) = if room_message.is_some() {
        (
            key.slack_room(slack_history::room_thread(route, message)),
            Audience::SlackRoom,
        )
    } else {
        (key.clone(), Audience::Grant(GrantDigest::of(&granted)))
    };
    let room = match audience {
        Audience::SlackRoom => Some(&journal_key),
        Audience::Grant(_) => None,
    };
    let wake_reason = match &message.message_id {
        MessageId::Native(_) | MessageId::Follow(..) => WakeReasonView::Chat {
            transport_kind: message.transport_kind,
            principal: principal.clone(),
            admission,
            steers: 0,
        },
        MessageId::Github(batch) => WakeReasonView::Webhook {
            source: WebhookSource::Github,
            events: batch.events().to_vec(),
        },
        MessageId::Wake { id, .. } => WakeReasonView::Wake {
            wake: *id,
            scheduled_by: if is_space_wake {
                None
            } else {
                principal.clone()
            },
        },
        MessageId::Job { id, .. } => WakeReasonView::Job { job: *id },
    };
    let recall = Recall {
        runner,
        route,
        message,
        driver: driver.as_ref(),
        sender: principal.as_ref(),
        sealed_at: sealed.map(|seal| seal.at),
    };
    let mut newest_seen = match &message.message_id {
        MessageId::Native(id) | MessageId::Follow(id, _) => Some(id.clone()),
        MessageId::Github(_) | MessageId::Wake { .. } | MessageId::Job { .. } => None,
    };
    let mut deferred = Deferred::default();
    let mut recalled_journal = None;
    let (mut seeded, cache_key, conversation_lease, asset_access, delta) = match window {
        Some(window) => {
            let residency = runner
                .conversations
                .resident(&key, &granted, window, Instant::now());
            let journal_recall = window.recall == RecallSource::Journal;
            let (recalled, delta) = match residency {
                Residency::Cold => (
                    recall
                        .window(
                            &journal_key,
                            &audience,
                            window,
                            &mut memory_facts,
                            &mut deferred.corrupt,
                        )
                        .await,
                    None,
                ),
                Residency::Since(_) | Residency::Resident if journal_recall => (
                    recall
                        .window(
                            &journal_key,
                            &audience,
                            window,
                            &mut memory_facts,
                            &mut deferred.corrupt,
                        )
                        .await,
                    None,
                ),
                Residency::Since(watermark) => (None, recall.delta(window, &watermark).await),
                Residency::Resident => (None, None),
            };
            let (seed, recalled_assets, next_asset_id) = match recalled {
                Some(recalled) => {
                    newest_seen = newest_seen.or(recalled.newest);
                    let seed = match recalled.seed {
                        RecallSeed::Journal(journal) => {
                            if let Some((incoming, _)) = &room_message
                                && journal.snapshot.as_ref().is_some_and(|snapshot| {
                                    snapshot.records.iter().any(|record| {
                                        record.header.room_message.as_ref().is_some_and(|stored| {
                                            stored.message_id == incoming.message_id
                                                && stored.author == incoming.author
                                        })
                                    })
                                })
                            {
                                tracing::info!(event = "gateway_slack_duplicate", message.id = %incoming.message_id, "gateway.slack.duplicate");
                                return MessageOutcome::Declined.into();
                            }
                            recalled_journal = journal.snapshot;
                            Seed::Journal
                        }
                        RecallSeed::Platform(history) => Seed::Owned(Some(history)),
                    };
                    (seed, recalled.assets, recalled.next_asset_id)
                }
                None if journal_recall => (Seed::Journal, Vec::new(), 1),
                None => (Seed::Owned(None), Vec::new(), 1),
            };
            let ConversationSeed {
                window: history,
                cache_key,
                assets,
                lease,
                created,
            } = runner
                .conversations
                .begin_in(&key, room, &granted, window, seed, Instant::now());
            if created {
                let span = tracing::Span::current();
                span.record(
                    "conversation.recalled_turns",
                    recalled_journal
                        .as_ref()
                        .map_or(history.turns(), |snapshot| snapshot.records.len()),
                );
                span.record("conversation.carried_assets", recalled_assets.len());
                let store = Arc::clone(&runner.assets);
                let access = assets.clone();
                let trace = OffloadTrace::capture(Some(span));
                if let Err(error) = offload(move || {
                    trace.in_scope(|| {
                        store.restore(&access, recalled_assets, next_asset_id, Instant::now())
                    })
                })
                .await
                {
                    tracing::error!(
                        event = "gateway_session_failed",
                        category = "asset-task",
                        failure = dekopon_core::TaskOutcome::from(error).category(),
                        "gateway.session.failed"
                    );
                    return MessageOutcome::Failed.into();
                }
            }
            (history, cache_key, Some(lease), assets, delta)
        }
        None => (
            Window::Owned(History::default()),
            runner.conversations.route_cache_key(route),
            None,
            AssetAccess::one_shot(key.clone(), crate::memory::journal::grant_digest(&granted)),
            None,
        ),
    };
    let span = tracing::Span::current();
    span.record("conversation.turns", seeded.turns());
    span.record("conversation.bytes", seeded.bytes());
    tracing::info!(
        target: "dekopon_gatewayd::audit",
        {
            audit.event = "gateway.session.cache_key",
            prompt.cache_key = cache_key.as_str(),
            conversation.persistent = window.is_some(),
        },
        "gateway.session.cache_key"
    );

    let mut moved_history = if message.is_slack_group_dm() && room_journal {
        slack_history::visible_at_move(&recall, window, recalled_journal.as_ref()).await
    } else {
        None
    };
    let memory_surface = leg.chat_memory_surface().cloned();
    let chat_claim = chat_claim(route, message).ok();
    let model_config = Arc::clone(&route.model);
    let models = Arc::clone(&runner.models);
    let limits = route.limits;
    let assets_note = match &message.reply {
        crate::transport::ReplyTarget::Telegram { .. }
        | crate::transport::ReplyTarget::WhatsApp { .. } => Some(RESTRICTED_REPLY_ASSETS_NOTE),
        _ => None,
    };
    let instructions = [
        authored_instructions,
        memory_surface
            .as_ref()
            .map(|memory| memory.prompt_note.as_str()),
        assets_note,
        (mapped_participants && message.trigger_instructions.is_none())
            .then_some(participants::FRAME),
        message.trigger_instructions.as_deref(),
        Some(limits_line(limits, route.max_duration).as_str()),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join("\n\n");
    let images_supported = route.model.accepts_images();
    *publication = room
        .is_none()
        .then(|| runner.assets.publication(&asset_access))
        .flatten();
    let store = Arc::clone(&runner.assets);
    let access = asset_access.clone();
    let arriving = message.assets.clone();
    let trace = OffloadTrace::capture(Some(tracing::Span::current()));
    let (delta, registered) = match offload(move || {
        trace.in_scope(|| {
            let delta = delta
                .and_then(|delta| delta.block(&store, &access))
                .map(ConversationTurn::unanswered);
            let registered = store.assets_for_access(&access, arriving, Instant::now());
            (delta, registered)
        })
    })
    .await
    {
        Ok(registered) => registered,
        Err(error) => {
            tracing::error!(
                event = "gateway_session_failed",
                category = "asset-task",
                failure = dekopon_core::TaskOutcome::from(error).category(),
                "gateway.session.failed"
            );
            return MessageOutcome::Failed.into();
        }
    };
    if let (Some(delta), Window::Owned(history)) = (&delta, &mut seeded) {
        history.record(delta.clone());
    }
    let text_reader = if leg.is_granted("asset.cat") {
        asset::TextReader::AssetCat
    } else {
        asset::TextReader::Absent
    };
    let recorded = bound_inbound(&format!(
        "{}{}",
        message.text,
        asset::arrival_markers(&registered)
    ));
    let journal_access = asset_access.clone();
    let delivery_notice = runner.assets.take_delivery_notice(&asset_access);
    let stop_notice = runner
        .pending_notices
        .lock()
        .remove(&key)
        .map(|PendingNotice(cause)| cause.notice());
    let inventory = Arc::new(Mutex::new(asset::InventoryUsage::default()));
    let text = PromptFrame {
        inventory: Some(&inventory),
        principal: principal.as_ref(),
        delivery: delivery_notice,
        stop: stop_notice.as_deref(),
    }
    .inventory(
        &message.text,
        &registered,
        images_supported,
        text_reader,
        if is_follow {
            InventoryPath::Follow
        } else {
            InventoryPath::Turn
        },
    );
    let text = participants::with_handle(text, asker_handle);
    let text = participants::with_join(text, asker_join.as_deref());
    let text = format!("{text}\n\n{time_reference}");
    let as_sent = registered.inventory.is_empty()
        && match window.map(|window| window.recall) {
            Some(RecallSource::Journal) => room_message
                .as_ref()
                .is_none_or(|(_, authored)| message.text == *authored),
            Some(RecallSource::None | RecallSource::Platform) | None => false,
        };
    let (participant_drain, participant_requests) = participants::channel(
        mapped_participants && message.trigger_instructions.is_none(),
        &cancellation,
    );
    let frame = |text: String| {
        let text = match &delivery_notice {
            Some(note) => bound_inbound(&format!("{note}\n{text}")),
            None => text,
        };
        participants::with_handle(attributed_prompt(principal.as_ref(), &text), asker_handle)
    };
    let recorded = (!as_sent).then(|| {
        if is_follow {
            attributed_prompt(principal.as_ref(), &recorded)
        } else {
            frame(recorded)
        }
    });
    let mut assets = SessionAssets::new(
        Arc::clone(&runner.assets),
        asset_access.clone(),
        runner.asset_fetchers.get(&message.transport).cloned(),
        tokio::runtime::Handle::current(),
        images_supported,
    )
    .requested_by(principal.clone());
    assets.inventory = Arc::clone(&inventory);
    let assets = Arc::new(assets);
    let steers = Arc::new(SessionSteers {
        inventory,
        gate: runner.gate.clone(),
        key: gate_key.clone(),
        cancellation: cancellation.clone(),
        store: Arc::clone(&runner.assets),
        access: asset_access,
        images_supported,
        text_reader,
        delivery_notice,
        stop_notice,
        principal: principal.clone(),
        participants: participant_drain,
        received_at: message.received_at,
        raw_texts: Mutex::new(Vec::new()),
        taken: Mutex::new(message.folded.clone()),
    });
    let session_steers = Arc::clone(&steers);
    let shell = ShellLimits {
        max_capability_calls: limits.max_capability_calls,
        timeout: route.script_timeout,
        ..ShellLimits::default()
    };
    // Built here per request rather than passed to the shared factory, so a cached client's cache
    // key never gets baked in from the first conversation and silently mislabels every later one.
    let options = CompletionOptions::default()
        .with_prompt_cache_key(cache_key.clone())
        .with_session(
            route.agent.clone(),
            message.conversation.id.as_str(),
            message.conversation.kind.as_str(),
        );

    let liveness = route
        .indicators
        .get(&message.conversation.kind)
        .cloned()
        .unwrap_or_default();
    let mut leg = leg.with_cancel_signal(cancellation.signal());
    if let Some(invitation) = &invitation {
        leg = leg.with_send_gate(invitation.gate.clone());
    }
    // A digest reply is posted as text alone, so its turn offers no attachment sends.
    let attachments = Arc::new(
        ReplyAttachments::new(
            if is_digest {
                dekopon_agent::attachment::AttachmentLimit::NONE
            } else {
                driver.attachments_per_reply()
            },
            Arc::clone(&assets) as Arc<dyn dekopon_agent::attachment::GeneratedAssetStore>,
            message.transport.to_string(),
        )
        .with_preflight(driver.attachment_preflight()),
    );
    let thread_asset_import = thread_assets::ThreadAssets::for_turn(message, driver, &assets);
    let leg = leg
        .with_provider_attachments(Arc::clone(&attachments))
        .with_thread_asset_import(thread_asset_import.clone())
        .with_chat_asset_inputs(ChatAssetInputs::new(
            Arc::clone(&assets) as Arc<dyn dekopon_agent::attachment::ChatAssetSource>
        ));
    let detail = personalization
        .progress_detail()
        .unwrap_or(route.progress_detail);
    let (mut settings, keep_alive) = (liveness.settings, liveness.keep_alive.clone());
    let slack_follow_note = is_follow
        && matches!(
            message.liveness,
            Some(crate::transport::LivenessTarget::Slack { .. })
        )
        && settings.mode == crate::config::LivenessMode::Native
        && settings.progress == crate::config::ProgressSurface::Message
        && leg.is_granted("gateway-actions.progress");
    let visibility = if slack_follow_note {
        settings.stream = false;
        settings.status_text = false;
        if room_follow {
            Visibility::FollowNote
        } else {
            Visibility::QuietFollowNote
        }
    } else if room_follow {
        // Optional ambient replies must never expose speculative model deltas.
        settings.stream = false;
        Visibility::FollowActivity
    } else if is_follow || is_space_wake {
        settings.mode = crate::config::LivenessMode::Off;
        Visibility::Quiet
    } else {
        Visibility::Normal
    };
    // Keep this declared before progress and sink: Rust drops them first, so cancellation can't
    // wake ahead of the terminal reply being sent.
    let _cancel_on_drop = CancellationOnDrop(cancellation.clone());
    let (mut progress, sink) = ProgressPolicy::start(ProgressInputs {
        driver: Arc::clone(driver),
        target: message.liveness.clone(),
        reply: message.reply.clone(),
        transport: message.transport.clone(),
        detail,
        liveness: Arc::clone(&liveness),
        settings,
        keep_alive,
        cancellation: cancellation.clone(),
        max_duration: route.max_duration,
        visibility,
    });
    sink.emit(ProgressEvent::Started {
        agent: route.agent.to_string(),
        max_steps: limits.max_steps,
    });
    // The prompt loop and interpreter are synchronous and can block for a long time; running that
    // on a runtime worker would stall every other session in the process.
    let blocking_span = span.clone();
    let prompt_cancellation = cancellation.clone();
    let reply_optional = is_follow
        || message
            .thread_continuation
            .as_ref()
            .is_some_and(|continuation| continuation.inherited);
    let decline_offer = if route.supports_follow(&message.conversation)
        || (message.conversation.kind != ConversationKind::DirectMessage
            && runner.thread_ownership.contains_key(&message.transport))
    {
        dekopon_agent::prompt::DeclineOffer::EveryTurn
    } else {
        dekopon_agent::prompt::DeclineOffer::OptionalTurns
    };
    let skills = Arc::clone(&route.skills);
    let agent = route.agent.to_string();
    let agent_id = route.agent.clone();
    let metering = Arc::clone(&runner.metering);
    let inspect_agent_config =
        leg.is_granted(dekopon_agent::prompt::INSPECT_AGENT_CONFIG_CAPABILITY);
    let session_attachments = Arc::clone(&attachments);
    let progress_sink = Arc::clone(&sink) as Arc<dyn ProgressSink>;
    let calls = CallBudget::new(limits.max_capability_calls);
    let grants = Arc::new(dekopon_agent::grant::SessionGrants::new(
        Arc::clone(&runner.metering),
        route.agent.clone(),
    ));
    let mut leg = leg
        .with_progress(Arc::clone(&progress_sink), calls.clone())
        .with_grants(Arc::clone(&grants));
    let watch = turn_calls.as_ref().and_then(|turn_calls| {
        turn_calls.watch(&message.message_id, &identifiers, route, &progress_sink)
    });
    let turn_calls = watch.as_ref().and(turn_calls);
    if let Some(watch) = watch {
        leg = leg.with_call_watch(watch);
    }
    if let Some(anchor) = Anchor::for_job(message, route) {
        leg = leg.with_job_control(Arc::new(
            JobContext::for_turn(
                Arc::clone(&runner.jobs),
                message,
                anchor,
                runner.broker.clone(),
                ShellLimits {
                    max_capability_calls: limits.max_capability_calls,
                    timeout: route.background_job_max_runtime,
                    ..ShellLimits::default()
                },
            )
            .with_invitation(invitation.clone())
            .with_thread_asset_import(thread_asset_import.clone())
            .with_participant(asker_handle.map(participants::Handle::as_str))
            .with_calls(turn_calls.clone().map(|calls| (calls, route.clone()))),
        ));
    }
    let space_access = leg.space_grants().is_some() && !is_space_wake;
    let review_progress = message
        .message_id
        .wake_origin()
        .is_some_and(|origin| match origin {
            crate::wake::WakeOrigin::Subscription(_) => true,
            crate::wake::WakeOrigin::Scheduled | crate::wake::WakeOrigin::Digest => false,
        })
        .then(|| Arc::new(ReviewProgress::default()));
    let subscriptions = if let (
        Some(progress),
        MessageId::Wake {
            origin: crate::wake::WakeOrigin::Subscription(target),
            ..
        },
    ) = (&review_progress, &message.message_id)
    {
        Some(crate::wake::ReviewSubscriptions::Refresh {
            target: target.clone(),
            progress: Arc::clone(progress),
        })
    } else {
        None
    };
    let wakes = dekopon_agent::wake::WAKE_CAPABILITIES
        .iter()
        .any(|capability| leg.is_granted(capability))
        .then_some(runner.wakes.as_ref())
        .flatten()
        .zip(Anchor::from_inbound(message, route))
        .map(|(store, anchor)| {
            SessionWakes::new(
                (anchor, message.received_at.into_std()),
                Arc::clone(store),
                runner.broker.clone(),
                tokio::runtime::Handle::current(),
                dekopon_shell::Interpreter::new(
                    ShellLimits {
                        timeout: store.bounds().watch_probe_max_runtime,
                        ..shell
                    },
                    runner.shell_threads.clone(),
                ),
                Some((
                    Arc::clone(&runner.jobs),
                    ShellLimits {
                        max_capability_calls: limits.max_capability_calls,
                        timeout: route.background_job_max_runtime,
                        ..ShellLimits::default()
                    },
                )),
            )
            .with_invitation(invitation.clone())
            .with_space_access(space_access)
            .with_calls(turn_calls.clone().map(|calls| (calls, route.clone())))
        });
    let follow_ticket = (route.supports_follow(&message.conversation) || is_follow)
        .then(|| {
            runner.follow.as_ref().map(|table| {
                (
                    Arc::clone(table),
                    route.follow_key(&message.conversation),
                    if message.is_slack_group_dm() || independent_follow_thread(route, message) {
                        crate::follow::FollowHome::Retained
                    } else {
                        durable_home(route, message).map_or(
                            crate::follow::FollowHome::Memory,
                            crate::follow::FollowHome::Conversation,
                        )
                    },
                    route.route_index,
                )
            })
        })
        .flatten();
    let leg = if mapped_participants {
        participants::Handle::ASKER.bind(leg)
    } else {
        leg
    };
    let leg = Arc::new(leg);
    let participant_table = mapped_participants.then(|| {
        Arc::new(Mutex::new(participants::Table::new(
            message.subject.name().clone(),
            Arc::clone(&leg),
        )))
    });
    let participant_worker = participants::Worker::start(
        participant_requests,
        participants::Inputs {
            broker: runner.broker.clone(),
            route: route.clone(),
            gate: runner.gate.clone(),
            key: gate_key,
            cancellation: cancellation.clone(),
            asker: message.subject.name().clone(),
            identifiers: identifiers.clone(),
            table: participant_table.clone(),
            assets: Arc::clone(&assets),
            thread_asset_import,
            attachments: Arc::clone(&attachments),
            jobs: Arc::clone(&runner.jobs),
            shell,
            calls: calls.clone(),
            progress: Arc::clone(&progress_sink),
            turn_calls,
        },
    );
    let invoker = crate::follow::FollowInvoker::new(
        leg,
        if matches!(
            message.message_id,
            MessageId::Native(_) | MessageId::Follow(..)
        ) {
            follow_ticket
        } else {
            None
        },
    )
    .with_admission(invitation.as_ref().map(|invitation| invitation.id))
    .with_subscriptions(subscriptions);
    let leave_request = invoker.leave_request();
    let pending_follows = invoker.pending_follows();
    let knobs = route.memory_knobs.clone();
    let attachment_targets = knobs
        .as_ref()
        .filter(|_| !room_journal)
        .and_then(|knobs| knobs.summaries.as_ref())
        .map_or(
            dekopon_agent::memory_tools::AttachmentTargets::Off,
            |summaries| summaries.attachments.memory_targets(),
        );
    let capture_cap = knobs
        .as_ref()
        .filter(|_| runner.journal.is_some())
        .map(|knobs| knobs.capture_max_item_bytes.get() as usize);
    let memory_journal = runner
        .journal
        .as_ref()
        .filter(|_| window.is_some())
        .cloned();
    let memory_stem = journal_key.journal_stem();
    let memory_window = window;
    let memory_seal = sealed.map(|seal| seal.at);
    let journal_age = runner
        .journal
        .as_ref()
        .map(|journal| journal.age_horizon_ms(&memory_stem, SystemTime::now()));
    let recalled_empty = seeded.turns() == 0 && recalled_journal.is_none();
    let thread_reply =
        message
            .conversation
            .thread
            .as_ref()
            .is_some_and(|thread| match &message.message_id {
                MessageId::Native(id) | MessageId::Follow(id, _) => thread != id,
                MessageId::Github(_) | MessageId::Wake { .. } | MessageId::Job { .. } => false,
            });
    let model_runtime = tokio::runtime::Handle::current();
    let threads = runner.shell_threads.clone();
    let model_cancel = cancellation.model_watch();
    let subscriber = tracing::dispatcher::get_default(Clone::clone);
    let runner_asset_counts = runner
        .summaries
        .as_ref()
        .map(|sender| Arc::clone(&sender.counts));
    let room_record = room_message.map(|(source, authored)| {
        let cap = capture_cap.unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES);
        let text = if as_sent {
            dekopon_agent::memory::Kept::new(&text, cap)
        } else {
            dekopon_agent::memory::Kept::new(&attributed_prompt(principal.as_ref(), authored), cap)
        };
        (source, text)
    });
    let run = move || {
        tracing::dispatcher::with_default(&subscriber, || {
            let _entered = blocking_span.enter();
            let model = match models.client_bound(&model_config, model_runtime, model_cancel) {
                Ok(model) => ChatProviderGovernor::wrap(model, &metering, &agent_id, &model_config),
                Err(error) => return Turn::unstarted(Err(error), recorded.unwrap_or(text)),
            };
            let model_key = model.model_key();
            let runtime = participants::Runtime {
                asker: ShellRuntime {
                    invoker,
                    limits: shell,
                    calls,
                    threads,
                },
                table: participant_table,
            };
            let mut choice = None;
            let mut native_asset_bytes = 0;
            let (mut prior, commit, replay_source) = match (&seeded, &recalled_journal) {
                (Window::Journal { prior }, Some(snapshot))
                    if let (Some(knobs), Some(window)) = (knobs.as_ref(), memory_window) =>
                {
                    if knobs.journal_projection == JournalProjection::Ladder
                        && let crate::config::memory::Selection::Decider(decider) = &knobs.selection
                        && let Some(record) = crate::memory::project::decider_candidate(
                            &snapshot.records,
                            knobs.hot_turns.get(),
                        )
                    {
                        let now_ms = journal::millis(SystemTime::now());
                        choice = crate::memory::decider::choose(
                            &runtime.asker,
                            decider,
                            record,
                            &crate::memory::project::decider_labels(record),
                            &crate::memory::decider::evidence(&snapshot.records, now_ms),
                            now_ms,
                        );
                    }
                    match crate::memory::project::project(
                        &crate::memory::project::ProjectionInput {
                            projection: knobs.journal_projection,
                            file: &snapshot.file,
                            records: &snapshot.records,
                            prior,
                            hot_turns: knobs.hot_turns.get(),
                            max_turns: window.limits.max_turns,
                            max_bytes: window.limits.max_bytes.saturating_sub(
                                moved_history.as_ref().map_or(0, |(_, text)| text.len()),
                            ),
                            model: &model_key,
                            assets: match attachment_targets {
                                dekopon_agent::memory_tools::AttachmentTargets::Off => None,
                                dekopon_agent::memory_tools::AttachmentTargets::On => {
                                    Some(assets.memory_assets())
                                }
                            },
                        },
                    ) {
                        Ok(mut projected) => {
                            if let Some((id, text)) = moved_history.take() {
                                let at = projected
                                    .room_offsets
                                    .iter()
                                    .find(|(ts, _)| ts > &id)
                                    .map_or(projected.messages.len(), |(_, at)| *at);
                                projected
                                    .messages
                                    .insert(at, dekopon_model::model::ModelMessage::user(text));
                            }
                            native_asset_bytes = projected.assets.native_bytes as usize;
                            let ids: Vec<String> = projected
                                .prior
                                .iter()
                                .filter(|prior| prior.rung.is_some())
                                .map(|prior| prior.record.0.to_string())
                                .collect();
                            let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                            dekopon_telemetry::with_event_string_array(
                                "memory.record.ids",
                                &ids,
                                || {
                                    let slices =
                                        crate::memory::project::file_slices(&projected.messages);
                                    tracing::info!(
                                        event = "gateway_memory_projection",
                                        memory.generation =
                                            snapshot.records.last().map(|head| head.header.turn.0),
                                        memory.rung.native = projected.rungs.native,
                                        memory.rung.summary = projected.rungs.summary,
                                        memory.rung.metadata = projected.rungs.metadata,
                                        memory.asset.rung.native = projected.assets.rungs.native,
                                        memory.asset.rung.summary = projected.assets.rungs.summary,
                                        memory.asset.rung.metadata =
                                            projected.assets.rungs.metadata,
                                        memory.asset.native.bytes = projected.assets.native_bytes,
                                        memory.asset.omitted = projected.assets.omitted,
                                        memory.asset.native_unresident =
                                            projected.assets.native_unresident,
                                        memory.asset.native_unshowable =
                                            projected.assets.native_unshowable,
                                        memory.asset.lines = projected.assets.lines,
                                        memory.asset.enqueued =
                                            runner_asset_counts.as_ref().map_or(0, |counts| counts
                                                .asset_enqueued
                                                .load(Ordering::Relaxed)),
                                        memory.asset.deferred =
                                            runner_asset_counts.as_ref().map_or(0, |counts| counts
                                                .asset_deferred
                                                .load(Ordering::Relaxed)),
                                        memory.omitted = projected.omitted.len() as u64,
                                        memory.opaque.dropped = projected.opaque_dropped,
                                        memory.repacked = projected.repacked,
                                        memory.journal_projection =
                                            knobs.journal_projection.as_str(),
                                        memory.bytes = projected.bytes,
                                        memory.body.chunks = slices.count,
                                        memory.body.file_bytes = slices.bytes,
                                        "gateway.memory.projection"
                                    );
                                },
                            );
                            for record in &projected.omitted {
                                memory_facts.push(MemoryFact::Omitted {
                                    record: record.0.get(),
                                    reason: OmissionReason::WindowFit,
                                });
                            }
                            if snapshot.records.len() >= window.limits.max_turns.saturating_mul(2)
                                && let Some(first) = snapshot.records.first()
                            {
                                memory_facts.push(MemoryFact::WindowOmission {
                                    first_shown: first.header.id.0.get(),
                                    limits: window.limits,
                                });
                            }
                            (
                                projected.messages,
                                Some(Commit::Journal {
                                    prior: projected.prior,
                                }),
                                ReplaySource::Journal,
                            )
                        }
                        Err(error) => {
                            memory_facts.push(MemoryFact::RecallFailed {
                                reason: error.label(),
                            });
                            tracing::warn!(
                                event = "gateway_recall_failed",
                                source = "journal",
                                reason = error.label(),
                                "gateway.recall.failed"
                            );
                            (Vec::new(), None, ReplaySource::Journal)
                        }
                    }
                }
                (Window::Journal { .. }, _) => (Vec::new(), None, ReplaySource::Journal),
                (Window::Owned(history), _) => (history.replay(), None, ReplaySource::Conversation),
            };
            if let Some((_, text)) = moved_history.take() {
                prior.push(dekopon_model::model::ModelMessage::user(text));
            }
            if prior.is_empty() && thread_reply && recalled_empty {
                memory_facts.push(MemoryFact::ThreadWithoutMemory);
            }
            let journal_memory = knobs.is_some()
                && memory_window.is_some_and(|window| match window.recall {
                    RecallSource::Journal => true,
                    RecallSource::None | RecallSource::Platform => false,
                });
            if !prior.is_empty() || journal_memory {
                memory_facts.push(MemoryFact::Fidelity {
                    source: if room_journal {
                        ReplaySource::RoomJournal
                    } else {
                        replay_source
                    },
                });
            }
            if room_journal && slack_group_dm {
                memory_facts.push(MemoryFact::SlackGroupDm);
            }
            let order: Vec<(&'static str, bool)> = memory_facts
                .iter()
                .map(|fact| (fact.label(), leads_history(fact)))
                .collect();
            let (head_facts, turn_facts): (Vec<_>, Vec<_>) =
                memory_facts.into_iter().partition(leads_history);
            let memory_notice = MemoryNotice::new(&head_facts, None);
            let turn_notice = MemoryNotice::new(&turn_facts, None);
            let notices = [turn_notice.as_ref(), memory_notice.as_ref()];
            let mut kinds = Vec::new();
            for (kind, leads) in order {
                let rendered = if leads {
                    memory_notice.is_some()
                } else {
                    turn_notice.is_some()
                };
                if rendered && !kinds.contains(&kind) {
                    kinds.push(kind);
                }
            }
            if !kinds.is_empty() {
                dekopon_telemetry::with_event_string_array("memory.notice.kinds", &kinds, || {
                    tracing::info!(
                        target: "dekopon_gatewayd::audit",
                        {
                        audit.event = "gateway.memory.notice",
                        event = "gateway_memory_notice",
                        memory.record.first_shown =
                            turn_notice.as_ref().and_then(MemoryNotice::first_shown),
                        memory.records.omitted =
                            turn_notice.as_ref().map_or(0, MemoryNotice::omitted),
                        memory.notice.bytes = notices
                            .iter()
                            .flatten()
                            .map(|notice| notice.text().len() as u64)
                            .sum::<u64>(),
                        },
                        "gateway.memory.notice"
                    );
                });
            }
            let mut inputs = SessionInputs::new(&text, limits)
                .with_native_asset_bytes(native_asset_bytes)
                .with_memory_notice(memory_notice.as_ref())
                .with_turn_notice(turn_notice.as_ref())
                .with_system(Some(&instructions))
                .with_skills(&skills)
                .with_agent(&agent)
                .wake_reason(&wake_reason)
                .with_options(&options)
                .with_assets(assets.as_ref())
                .with_reply_assets(&session_attachments)
                .with_cancellation(&prompt_cancellation)
                .with_steering(session_steers.as_ref())
                .with_progress(Arc::clone(&progress_sink));
            let memory_tools = memory_journal.as_ref().map(|journal| {
                let tools = crate::memory::journal::JournalMemoryTools::new(
                    journal,
                    memory_stem,
                    Admission {
                        audience,
                        horizon_ms: journal_age.unwrap_or(0).max(memory_window.map_or(
                            0,
                            |window| {
                                journal::millis(SystemTime::now()).saturating_sub(
                                    u64::try_from(window.forget_after.as_millis())
                                        .unwrap_or(u64::MAX),
                                )
                            },
                        )),
                        sealed_at_ms: memory_seal.map(journal::millis),
                    },
                );
                match attachment_targets {
                    dekopon_agent::memory_tools::AttachmentTargets::Off => tools,
                    dekopon_agent::memory_tools::AttachmentTargets::On => {
                        tools.with_assets(assets.memory_assets())
                    }
                }
            });
            if let Some(tools) = memory_tools.as_ref() {
                inputs = inputs.with_memory_tools(tools);
            }
            if let Some(cap) = capture_cap {
                inputs = inputs.with_capture_cap(cap);
            }
            if let Some(recorded) = recorded.as_deref() {
                inputs = inputs.with_recorded_prompt(recorded);
            }
            // Withholding the view hides the dump, not the system prompt it shows.
            if inspect_agent_config {
                inputs = inputs.with_authorized_agent_config(&agent_config);
            }
            inputs = inputs.with_decline_offer(decline_offer);
            if let Some(progress) = review_progress.as_deref() {
                inputs = inputs.with_quiet_review(progress);
            } else if is_digest {
                inputs = inputs.with_quiet_digest();
            } else if reply_optional {
                inputs = inputs.with_optional_reply();
            }
            if let Some(wakes) = wakes.as_ref() {
                inputs = inputs.with_authorized_wakes(wakes);
            }
            let (outcome, captured) = run_prompt_session(model.as_ref(), &runtime, inputs, &prior);
            let outcome = outcome.map_err(SessionError::from);
            let images = if outcome.is_ok() {
                session_attachments.take()
            } else {
                Vec::new()
            };
            Turn {
                outcome,
                captured,
                request: None,
                images,
                commit,
                pins: memory_tools.map_or_else(Vec::new, |tools| tools.into_pins()),
                choice,
                recalled: recalled_journal,
            }
        })
    };
    let result = runner
        .thread_owner
        .run(&runner.shell_threads, crate::threads::Work::Turn, run)
        .await;

    participant_worker.finish().await;
    grants.release_all();
    deferred.follows = std::mem::take(&mut *pending_follows.lock());
    if message.slack_private_follow && !deferred.follows.is_empty() {
        // A private thread's invitation takes over from sender-owned continuation.
        release_thread_ownership(runner, message).await;
    }
    let Turn {
        outcome,
        captured,
        request,
        images,
        commit,
        pins,
        choice,
        recalled,
    } = match result {
        Ok(turn) => turn,
        Err(failure) => {
            match steers.seal() {
                Seal::Stopped => {
                    let by =
                        deliver_stop(runner, &key, message, &mut progress, &cancellation).await;
                    return stopped(
                        runner,
                        route,
                        &key,
                        message,
                        &progress,
                        StoppedTurn {
                            by,
                            principal: principal.as_ref(),
                            seal_key: &seal_key,
                            deferred,
                        },
                    )
                    .await
                    .into();
                }
                Seal::Sealed { .. } => {}
            }
            progress.seal();
            tracing::error!(
                event = "gateway_session_failed",
                category = "session-task",
                failure = failure.category(),
                error = %failure,
                "gateway.session.failed"
            );
            let terminal = if room_follow {
                Terminal::Failed(follow_failure(SESSION_TASK_REPLY))
            } else if is_follow {
                Terminal::Silent
            } else {
                remember_stop(runner, &key, StopCause::SessionTask)
            };
            let replied = progress.terminal(terminal).await.accepted();
            if replied {
                reply_delivered(MessageOutcome::Failed);
            }
            slack_history::keep_reply(
                runner,
                route,
                slack_history::Room {
                    key: &key,
                    message,
                    principal: principal.as_ref(),
                },
                &mut deferred,
                progress.accepted_text(),
            )
            .await;
            return Ended {
                outcome: if replied {
                    MessageOutcome::Failed
                } else {
                    MessageOutcome::ReplyFailed
                },
                deferred,
            };
        }
    };
    deferred.pins = pins;
    deferred.choice = choice;

    let cancelled = matches!(&outcome, Err(SessionError::Prompt(PromptError::Cancelled)))
        || match steers.seal() {
            Seal::Stopped => true,
            Seal::Sealed { .. } => false,
        };
    let stopped_by = if cancelled {
        Some(deliver_stop(runner, &key, message, &mut progress, &cancellation).await)
    } else {
        progress.seal();
        None
    };
    let kept_stop = window.is_some()
        && !room_journal
        && match stopped_by {
            Some(CancelSource::User { .. }) => true,
            Some(CancelSource::Operator | CancelSource::Budget { .. }) | None => false,
        };
    let stop_reply = progress.accepted_text().filter(|_| kept_stop);
    let captured = if kept_stop {
        let cap = capture_cap.unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES);
        captured
            .or_else(|| {
                Some(dekopon_agent::prompt::CapturedTurn {
                    original: vec![dekopon_agent::memory::Item::User(
                        dekopon_agent::memory::Kept::new(&request?, cap),
                    )],
                    model: route_model_key(route)?,
                })
            })
            .map(|captured| stopped_record(captured, stop_reply.as_deref(), cap))
    } else {
        captured
    };

    if let Some(window) = window
        && (!cancelled || room_journal || kept_stop)
        && let Some(captured) = captured
        && let Some(lease) = conversation_lease
    {
        let taken = TakenIn {
            newest: newest_seen,
            steers: std::mem::take(&mut *steers.taken.lock()),
        };
        let commit = commit.unwrap_or_else(|| match window.recall {
            RecallSource::Journal => Commit::Journal { prior: Vec::new() },
            RecallSource::None | RecallSource::Platform => Commit::Owned {
                recalled: delta,
                turn: ConversationTurn::from_captured(
                    &captured,
                    match &outcome {
                        Ok(outcome) if outcome.disposition == ReplyDisposition::Send => {
                            Some(outcome.answer.as_str())
                        }
                        Ok(_) | Err(_) => stop_reply.as_deref(),
                    },
                ),
            },
        });
        if lease.commit(window, commit, taken, &cache_key, Instant::now())
            && runner.journal.is_some()
        {
            let keep = room_record.map_or_else(
                || crate::memory::generation::keep(window.recall),
                |(source, text)| journal::Keep::SlackRoom {
                    message: source,
                    steers: steers
                        .raw_texts
                        .lock()
                        .iter_mut()
                        .filter_map(|steer| steer.room_text.take())
                        .map(|text| {
                            dekopon_agent::memory::Kept::new(
                                &text,
                                capture_cap.unwrap_or(crate::transport::MAX_INBOUND_TEXT_BYTES),
                            )
                        })
                        .collect(),
                    delivered_reply: None,
                    text,
                },
            );
            deferred.record = Some(PostReply {
                key: journal_key,
                granted,
                access: journal_access,
                publication: publication.take().map(asset::Publication::seal),
                captured,
                arrivals: std::iter::once(registered.arrived)
                    .chain(
                        steers
                            .raw_texts
                            .lock()
                            .iter_mut()
                            .map(|steer| std::mem::take(&mut steer.arrived)),
                    )
                    .collect(),
                attachments: route
                    .memory_knobs
                    .as_ref()
                    .and_then(|knobs| knobs.summaries.as_ref())
                    .map_or_default(|summaries| summaries.attachments),
                keep,
                plan: crate::memory::generation::plan(route),
                recalled,
            });
        }
    }

    if let Some(by) = stopped_by {
        if memory_surface.is_some()
            && let Some(answer) = stop_reply
            && let Some(claim) = chat_claim
        {
            record_delivered_turn(
                runner,
                message,
                claim,
                steers.user_text(&message.text),
                DeliveredAnswer::accepted_by_transport(answer),
                &identifiers,
            )
            .await;
        }
        return stopped(
            runner,
            route,
            &key,
            message,
            &progress,
            StoppedTurn {
                by,
                principal: principal.as_ref(),
                seal_key: &seal_key,
                deferred,
            },
        )
        .await
        .into();
    }

    if matches!(
        &outcome,
        Ok(outcome) if outcome.disposition == ReplyDisposition::Suppress
    ) {
        if is_digest && let MessageId::Wake { id, .. } = &message.message_id {
            crate::wake::record_digest(*id, crate::wake::WakeOperation::Declined, Some("model"));
        }
        progress.terminal(Terminal::Silent).await;
        return Ended {
            outcome: MessageOutcome::Declined,
            deferred,
        };
    }

    let (terminal, completed_outcome, delivered_answer) = match &outcome {
        Ok(outcome) => {
            let text = bound_outbound(if outcome.answer.is_empty() && images.is_empty() {
                EMPTY_REPLY
            } else {
                outcome.answer.as_str()
            });
            let text = if is_digest {
                crate::wake::digest_reply(&text)
            } else {
                text
            };
            let reply = if is_digest || images.is_empty() {
                OutboundReply::text(text.clone())
            } else {
                OutboundReply::with_images(text.clone(), images)
            };
            let footer = match message.reply {
                ReplyTarget::Slack { .. }
                | ReplyTarget::Fauxlack { .. }
                | ReplyTarget::Discord { .. }
                | ReplyTarget::Telegram { .. }
                | ReplyTarget::WhatsApp { .. } => sink.take_footer(),
                ReplyTarget::GithubTrace | ReplyTarget::Local { .. } => None,
            };
            (
                Terminal::Answered(reply.with_footer(footer)),
                MessageOutcome::Answered,
                Some(text),
            )
        }
        Err(SessionError::Prompt(PromptError::Model(InferenceError::OverBudget(refusal)))) => {
            tracing::info!(
                event = "gateway_session_refused",
                category = "over-budget",
                "gateway.session.refused"
            );
            (
                Terminal::Failed(bound_outbound(&refusal.to_string())),
                MessageOutcome::Refused,
                None,
            )
        }
        Err(SessionError::Prompt(PromptError::UnreportedCapabilityWork)) => {
            tracing::error!(
                event = "gateway_session_failed",
                category = "unreported-capability-work",
                "gateway.session.failed"
            );
            (
                if (is_follow && !room_follow) || is_space_wake {
                    Terminal::Answered(OutboundReply::text(UNREPORTED_WORK_REPLY.to_owned()))
                } else {
                    Terminal::Failed(UNREPORTED_WORK_REPLY.to_owned())
                },
                MessageOutcome::Failed,
                None,
            )
        }
        Err(error) => {
            tracing::error!(
                event = "gateway_session_failed",
                category = error.category(),
                error = %error,
                "gateway.session.failed"
            );
            let terminal = match error {
                SessionError::Model(InferenceError::OverBudget(_)) => {
                    Terminal::Failed(bound_outbound(liveness.templates.failed()))
                }
                SessionError::Model(error) | SessionError::Prompt(PromptError::Model(error)) => {
                    let cause = StopCause::Model(error.kind());
                    if room_follow {
                        Terminal::Failed(follow_failure(cause.line(&liveness.templates)))
                    } else if is_follow {
                        Terminal::Silent
                    } else {
                        remember_stop(runner, &key, cause)
                    }
                }
                SessionError::Prompt(PromptError::EmptyAnswer) => {
                    if is_follow {
                        Terminal::Silent
                    } else {
                        remember_stop(runner, &key, StopCause::EmptyAnswer)
                    }
                }
                SessionError::Prompt(PromptError::MaxSteps { .. }) => {
                    if room_follow {
                        Terminal::Failed(follow_failure(MAX_STEPS_REPLY))
                    } else if is_follow {
                        Terminal::Silent
                    } else {
                        remember_stop(runner, &key, StopCause::MaxSteps)
                    }
                }
                SessionError::Prompt(PromptError::TooManyToolCalls { actual, maximum }) => {
                    Terminal::Failed(format!(
                        "I proposed {actual} tool calls in one model turn, but the limit is {maximum}. None of those calls ran."
                    ))
                }
                SessionError::BrokerClient(_)
                | SessionError::BrokerLeg(_)
                | SessionError::TransportId(_)
                | SessionError::ModelCredential(_)
                | SessionError::ProxyOnlyModel { .. }
                | SessionError::Prompt(
                    PromptError::Cancelled
                    | PromptError::ZeroSteps
                    | PromptError::UnknownTool(_)
                    | PromptError::EmptyToolCallId
                    | PromptError::InvalidArguments { .. }
                    | PromptError::ArgumentsNotObject { .. }
                    | PromptError::AgentConfigArgumentsNotEmpty { .. }
                    | PromptError::WakeReasonArgumentsNotEmpty { .. }
                    | PromptError::WakeReasonSerialization(_)
                    | PromptError::DeclineReplyArgumentsNotEmpty { .. }
                    | PromptError::MissingCommand { .. }
                    | PromptError::MissingAssetId { .. }
                    | PromptError::MissingSkillName { .. }
                    | PromptError::UnexpectedSkillArguments { .. }
                    | PromptError::InvalidSuggestion { .. }
                    | PromptError::InvalidWake { .. }
                    | PromptError::UnreportedCapabilityWork,
                ) => Terminal::Failed(bound_outbound(liveness.templates.failed())),
            };
            (terminal, MessageOutcome::Failed, None)
        }
    };
    let leave_request = *leave_request.lock();
    let leave = if matches!(completed_outcome, MessageOutcome::Answered)
        && let Some(table) = runner.follow.as_ref()
        && let Some(target) = leave_request
    {
        let key = route.follow_key(&message.conversation);
        match target {
            crate::follow::LeaveTarget::Route => Some((Arc::clone(table), key, None)),
            crate::follow::LeaveTarget::Invitation(Some(id)) => {
                if let Some(stop) = table.begin_group_stop(&key, id, SystemTime::now()) {
                    // Keep later writes pending while the transport delivers the farewell.
                    stop.drain_writes().await;
                    Some((Arc::clone(table), key, Some(stop)))
                } else {
                    None
                }
            }
            crate::follow::LeaveTarget::Invitation(None) => None,
        }
    } else {
        None
    };
    if matches!(completed_outcome, MessageOutcome::Answered)
        && message.slack_private_follow
        && matches!(
            leave_request,
            Some(crate::follow::LeaveTarget::Invitation(None))
        )
    {
        // There is no invitation to retire, but this sender can still continue without a
        // mention. Revoke their claim before exposing an answer they can reply to.
        revoke_thread_ownership(runner, message).await;
    }
    let delivery = progress.terminal(terminal).await;
    let delivered = delivery.accepted();
    if delivered {
        reply_delivered(completed_outcome);
    }
    slack_history::keep_reply(
        runner,
        route,
        slack_history::Room {
            key: &key,
            message,
            principal: principal.as_ref(),
        },
        &mut deferred,
        progress.accepted_text(),
    )
    .await;
    attachments.finish(match (&outcome, delivery) {
        (Ok(_), Delivery::Delivered) => AssetDeliveryDisposition::Delivered,
        (Ok(_), Delivery::MissingAttachments(failed))
        | (
            Ok(_),
            Delivery::Partial {
                failed_attachments: failed,
            },
        ) => AssetDeliveryDisposition::Partial { failed },
        (Ok(_), Delivery::NotDelivered) => AssetDeliveryDisposition::Failed,
        (Err(_), _) => AssetDeliveryDisposition::Abandoned,
    });
    if delivered {
        let answered = match completed_outcome {
            MessageOutcome::Answered => true,
            MessageOutcome::Declined
            | MessageOutcome::Refused
            | MessageOutcome::Failed
            | MessageOutcome::ReplyFailed
            | MessageOutcome::Cancelled
            | MessageOutcome::Sealed
            | MessageOutcome::Unauthorized
            | MessageOutcome::FollowInactive
            | MessageOutcome::ContextOnly
            | MessageOutcome::Steered
            | MessageOutcome::Queued
            | MessageOutcome::Busy
            | MessageOutcome::RouteLost => false,
        };
        if let Some((table, key, stop)) = leave {
            let index = route.route_index;
            let (transitioned, expected) = if let Some(stop) = &stop {
                if let Some(_exclusive) = stop.suspend(&table, &key).await {
                    let stopper = message.subject.name();
                    runner
                        .gate
                        .cancel_invitation(&key, stop.invitation, stopper);
                    runner
                        .jobs
                        .cancel_invitation(&key, stop.invitation, stopper);
                    (true, Some(stop.invitation))
                } else {
                    (false, Some(stop.invitation))
                }
            } else {
                (table.suspend(&key), None)
            };
            if transitioned || expected.is_none() {
                release_thread_ownership(runner, message).await;
            }
            match offload(move || match expected {
                Some(id) if transitioned => table.finish_group_stop(&key, id),
                Some(_) => Ok(()),
                None => table.leave(&key),
            })
            .await
            {
                Ok(Ok(())) if transitioned => tracing::info!(
                    audit.event = "gateway.follow",
                    operation = "self-left",
                    cause = "leave",
                    route = index,
                    "gateway.follow"
                ),
                Ok(Ok(())) => {}
                _ => tracing::warn!(
                    audit.event = "gateway.follow",
                    operation = "refused",
                    route = index,
                    reason = "persistence",
                    "gateway.follow"
                ),
            }
        }
        if let Some(invitation) = &invitation
            && answered
            && leave_request.is_none()
            && let Some(table) = runner.follow.as_ref()
        {
            let table = Arc::clone(table);
            let follow_key = route.follow_key(&message.conversation);
            let index = route.route_index;
            let expected = invitation.id;
            match offload(move || table.refresh(&follow_key, SystemTime::now(), Some(expected)))
                .await
            {
                Ok(Ok(())) => tracing::info!(
                    audit.event = "gateway.follow",
                    operation = "refreshed",
                    route = index,
                    "gateway.follow"
                ),
                _ => tracing::warn!(
                    audit.event = "gateway.follow",
                    operation = "refused",
                    route = index,
                    reason = "persistence",
                    "gateway.follow"
                ),
            }
        }
        if memory_surface.is_some()
            && let Some(answer) = delivered_answer
            && let Some(claim) = chat_claim
        {
            record_delivered_turn(
                runner,
                message,
                claim,
                steers.user_text(&message.text),
                DeliveredAnswer::accepted_by_transport(answer),
                &identifiers,
            )
            .await;
        }
        Ended {
            outcome: completed_outcome,
            deferred,
        }
    } else {
        Ended {
            outcome: MessageOutcome::ReplyFailed,
            deferred,
        }
    }
}

async fn reject_sealed_thread(
    runner: &SessionRunner,
    message: &InboundMessage,
    driver: &Arc<dyn ChatDriver>,
    sealed: Option<SealedConversation>,
) -> bool {
    match message.conversation.kind {
        ConversationKind::Thread if sealed.is_some() => {
            revoke_thread_ownership(runner, message).await;
            tracing::info!(
                event = "gateway_session_rejected",
                reason = "sealed",
                "gateway.session.rejected"
            );
            if !matches!(message.message_id, MessageId::Follow(..))
                && !crate::wake::space_wake(message)
                && !message
                    .thread_continuation
                    .as_ref()
                    .is_some_and(|continuation| continuation.inherited)
                && answer(driver, message, SEALED_THREAD_REPLY).await
            {
                reply_delivered(MessageOutcome::Sealed);
            }
            return true;
        }
        ConversationKind::Thread
        | ConversationKind::DirectMessage
        | ConversationKind::GroupDirectMessage
        | ConversationKind::Channel => {}
    }
    false
}

async fn sealed_conversation(
    runner: &SessionRunner,
    key: &ConversationKey,
    forget_after: Duration,
) -> Option<SealedConversation> {
    let Some(journal) = runner.journal.as_ref() else {
        return runner.sealed_conversations.lock().get(key).copied();
    };
    let journal = Arc::clone(journal);
    let stem = key.journal_stem();
    let result = offload(move || journal.sealed(&stem, forget_after)).await;
    let reason = match result {
        Ok(Ok(sealed)) => return sealed,
        Ok(Err(error)) => error.label(),
        Err(_) => "task",
    };
    tracing::warn!(
        event = "gateway_recall_failed",
        source = "seal",
        reason,
        "gateway.recall.failed"
    );
    None
}

pub(crate) async fn seal_conversation(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
    key: &ConversationKey,
) -> bool {
    if route.follow
        && let Some(table) = runner.follow.as_ref()
    {
        let table = Arc::clone(table);
        let follow_key = route.follow_key(&message.conversation);
        let left = offload(move || table.leave(&follow_key)).await;
        match left {
            Ok(Ok(())) => tracing::info!(
                audit.event = "gateway.follow",
                operation = "sealed",
                route = route.route_index,
                "gateway.follow"
            ),
            Ok(Err(error)) => tracing::warn!(
                audit.event = "gateway.follow",
                operation = "refused",
                route = route.route_index,
                reason = error.label(),
                "gateway.follow"
            ),
            Err(_) => tracing::warn!(
                audit.event = "gateway.follow",
                operation = "refused",
                route = route.route_index,
                reason = "task",
                "gateway.follow"
            ),
        }
    }
    let seal = SealedConversation {
        at: SystemTime::now(),
    };
    let Some(journal) = runner.journal.as_ref() else {
        runner.sealed_conversations.lock().insert(key.clone(), seal);
        return true;
    };
    let journal = Arc::clone(journal);
    let stem = key.journal_stem();
    let result = offload(move || journal.seal(&stem, seal.at)).await;
    let reason = match result {
        Ok(Ok(())) => return true,
        Ok(Err(error)) => error.label(),
        Err(_) => "task",
    };
    tracing::warn!(
        event = "gateway_journal_seal_failed",
        reason,
        "gateway.journal.seal.failed"
    );
    false
}

fn follow_failure(line: &str) -> String {
    bound_outbound(&format!("{line}\nMention me if you still need a reply."))
}

fn remember_stop(runner: &SessionRunner, key: &ConversationKey, cause: StopCause) -> Terminal {
    runner
        .pending_notices
        .lock()
        .insert(key.clone(), PendingNotice(cause));
    Terminal::Stopped(cause)
}

fn stopped_record(
    mut captured: dekopon_agent::prompt::CapturedTurn,
    reply: Option<&str>,
    cap: usize,
) -> dekopon_agent::prompt::CapturedTurn {
    use dekopon_agent::memory::{Item, Kept};
    let mut original = Vec::with_capacity(captured.original.len() + 1);
    for item in captured.original {
        let item = match item {
            Item::Assistant(_) | Item::Reasoning(_) | Item::Step => Item::Step,
            kept @ (Item::Instruction(_)
            | Item::User(_)
            | Item::Steer(_)
            | Item::Exchange(_)
            | Item::Asset(_)) => kept,
        };
        if item != Item::Step || original.last() != Some(&Item::Step) {
            original.push(item);
        }
    }
    original.extend(reply.map(|reply| Item::Assistant(Kept::new(reply, cap))));
    captured.original = original;
    captured
}

fn route_model_key(route: &BoundRoute) -> Option<dekopon_model::model::ModelKey> {
    use dekopon_model::model::{Backend, ModelKey};
    let backend = match route.model.as_ref() {
        ModelConfig::ChatgptSubscription { .. } => Backend::Codex,
        ModelConfig::OpenaiCompatible { .. } => Backend::OpenAiCompatible,
        ModelConfig::Openrouter { .. } => Backend::OpenRouter,
        ModelConfig::Anthropic { .. } => return None, // proxy-only models cannot serve a chat route
    };
    Some(ModelKey::new(backend, route.model.vendor_model()))
}

const fn seals(by: CancelSource) -> bool {
    match by {
        CancelSource::Budget {
            limit: BudgetLimit::WallClock,
        } => true,
        CancelSource::User { .. } | CancelSource::Operator => false,
    }
}

async fn deliver_stop(
    runner: &SessionRunner,
    key: &ConversationKey,
    message: &InboundMessage,
    progress: &mut ProgressPolicy,
    cancellation: &SessionCancellation,
) -> CancelSource {
    tracing::info!(
        event = "gateway_session_cancelled",
        "gateway.session.cancelled"
    );
    let by = cancellation.source().unwrap_or(CancelSource::Operator);
    let terminal = if seals(by) && message.conversation.kind == ConversationKind::Thread {
        revoke_thread_ownership(runner, message).await;
        Terminal::Stopped(StopCause::Cancelled(by))
    } else {
        remember_stop(runner, key, StopCause::Cancelled(by))
    };
    if progress.terminal(terminal).await.accepted() {
        reply_delivered(MessageOutcome::Cancelled);
    }
    by
}

struct StoppedTurn<'a> {
    by: CancelSource,
    principal: Option<&'a PrincipalId>,
    seal_key: &'a ConversationKey,
    deferred: Deferred,
}

async fn stopped(
    runner: &SessionRunner,
    route: &BoundRoute,
    key: &ConversationKey,
    message: &InboundMessage,
    progress: &ProgressPolicy,
    turn: StoppedTurn<'_>,
) -> MessageOutcome {
    let StoppedTurn {
        by,
        principal,
        seal_key,
        mut deferred,
    } = turn;
    slack_history::keep_reply(
        runner,
        route,
        slack_history::Room {
            key,
            message,
            principal,
        },
        &mut deferred,
        progress.accepted_text(),
    )
    .await;
    crate::memory::generation::drain(runner, deferred).await;
    if seals(by) {
        if !seal_conversation(runner, route, message, seal_key).await {
            remember_stop(runner, key, StopCause::Cancelled(by));
        }
        runner.conversations.remove(key, EvictionReason::Sealed);
    }
    MessageOutcome::Cancelled
}

pub(crate) fn reply_delivered(outcome: MessageOutcome) {
    tracing::info!(
        target: "dekopon_gatewayd::audit",
        { audit.event = "reply.delivered", outcome = outcome.label() },
        "reply.delivered"
    );
}

pub(crate) fn durable_home(
    route: &BoundRoute,
    message: &InboundMessage,
) -> Option<crate::store::ConversationKey> {
    match crate::store::Durability::of(route.memory) {
        crate::store::Durability::Durable => {
            message.transport.parse().ok().map(|transport| {
                crate::store::ConversationKey::of(&transport, &message.conversation)
            })
        }
        crate::store::Durability::Memory => None,
    }
}

async fn personal_settings(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
    principal: Option<&PrincipalId>,
) -> Overrides {
    if message.transport_kind != ChatTransportKind::Slack
        || message.conversation.kind != ConversationKind::DirectMessage
        || !matches!(message.message_id, MessageId::Native(_))
    {
        return Overrides::default();
    }
    let (Some(store), Some(principal)) = (&runner.durable, principal) else {
        return Overrides::default();
    };
    let store = Arc::clone(store);
    let principal = principal.clone();
    let agent = route.agent.clone();
    match offload(move || store.settings(&principal, &agent)).await {
        Ok(Ok(overrides)) => overrides,
        Ok(Err(crate::store::StoreFailed)) => Overrides::default(),
        Err(error) => {
            tracing::warn!(
                event = "personal_settings_read_task_failed",
                error = %error,
                "personal.settings.read.task.failed"
            );
            Overrides::default()
        }
    }
}

async fn claim_thread_ownership(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
) {
    let Some(continuation) = &message.thread_continuation else {
        return;
    };
    if let Some(ownership) = runner.thread_ownership.get(&message.transport) {
        ownership.claim(continuation.claim.clone());
    }
    if let Some(key) = durable_home(route, message) {
        persist_ownership(
            runner,
            key,
            crate::store::Change::Claim(continuation.claim.clone()),
        )
        .await;
    }
}

// A leave ends continuation for every sender in the thread, so only a fresh mention wakes the agent.
async fn release_thread_ownership(runner: &SessionRunner, message: &InboundMessage) {
    let Some(continuation) = &message.thread_continuation else {
        return;
    };
    if let Some(ownership) = runner.thread_ownership.get(&message.transport) {
        ownership.release_thread(&continuation.claim);
    }
    if let Some(key) = store_key(message) {
        persist_ownership(
            runner,
            key,
            crate::store::Change::Release(continuation.claim.clone()),
        )
        .await;
    }
}

async fn revoke_thread_ownership(runner: &SessionRunner, message: &InboundMessage) {
    let Some(continuation) = &message.thread_continuation else {
        return;
    };
    if let Some(ownership) = runner.thread_ownership.get(&message.transport) {
        ownership.revoke(&continuation.claim);
    }
    if let Some(key) = store_key(message) {
        persist_ownership(
            runner,
            key,
            crate::store::Change::Revoke(continuation.claim.clone()),
        )
        .await;
    }
}

fn store_key(message: &InboundMessage) -> Option<crate::store::ConversationKey> {
    message
        .transport
        .parse()
        .ok()
        .map(|transport| crate::store::ConversationKey::of(&transport, &message.conversation))
}

async fn persist_ownership(
    runner: &SessionRunner,
    key: crate::store::ConversationKey,
    change: crate::store::Change,
) {
    if let Some(store) = runner.durable.as_ref().map(Arc::clone) {
        drop(offload(move || store.commit(vec![(key, change)])).await);
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "every argument is one catalog or route fact the view names; bundling them would hide which fact a caller forgot"
)]
fn agent_config_view(
    agent: &str,
    description: &str,
    model_class: Option<&str>,
    instructions: Option<&str>,
    skills: &[dekopon_config::Skill],
    limits: dekopon_agent::prompt::PromptLimits,
    memory: MemoryPolicy,
    leg: &BrokerLeg,
) -> AgentConfigView {
    let memory = match memory {
        MemoryPolicy::OneShot => MemoryConfigView::OneShot,
        MemoryPolicy::Persistent(window) => MemoryConfigView::Persistent {
            level: match window.level {
                MemoryLevel::Thread => MemoryLevelView::Thread,
                MemoryLevel::Channel => MemoryLevelView::Channel,
            },
            idle_timeout_ms: u64::try_from(window.idle_timeout.as_millis()).unwrap_or(u64::MAX),
            max_turns: window.limits.max_turns,
            max_bytes: window.limits.max_bytes,
        },
    };
    AgentConfigView::new(
        agent.to_owned(),
        description.to_owned(),
        model_class.map(str::to_owned),
        instructions.map(str::to_owned),
        SessionConfigView {
            max_steps: limits.max_steps,
            max_capability_calls: limits.max_capability_calls,
            memory,
        },
        leg.effective_capabilities(),
    )
    .with_skills(
        skills
            .iter()
            .map(|skill| SkillView {
                name: skill.name().to_string(),
                description: skill.description().to_owned(),
                resources: skill
                    .resources()
                    .iter()
                    .map(|resource| resource.path.clone())
                    .collect(),
            })
            .collect(),
    )
}

pub(crate) async fn connect(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
) -> Result<BrokerLeg, SessionError> {
    let client = runner.broker.leg_client()?;
    BrokerLeg::connect(client, Some(chat_claim(route, message)?))
        .await
        .map_err(SessionError::from)
}

fn chat_claim(route: &BoundRoute, message: &InboundMessage) -> Result<Attestation, SessionError> {
    chat_claim_for(route, message, message.subject.clone())
}

fn chat_claim_for(
    route: &BoundRoute,
    message: &InboundMessage,
    subject: AttestedSubject,
) -> Result<Attestation, SessionError> {
    let transport = message
        .transport
        .parse()
        .map_err(SessionError::TransportId)?;
    let mut claim = Attestation::for_chat(
        subject,
        route.agent.clone(),
        ChatScopeClaim {
            level: route.claim_level(),
            participant: None,
            transport,
            kind: message.transport_kind,
            conversation: message.conversation.clone(),
            delivery: match &message.message_id {
                MessageId::Github(batch) => {
                    Some(dekopon_broker_protocol::DeliveryIdentity::Github {
                        delivery: batch.lead().delivery.to_string(),
                    })
                }
                MessageId::Native(_)
                | MessageId::Follow(..)
                | MessageId::Wake { .. }
                | MessageId::Job { .. } => None,
            },
            github: match &message.message_id {
                MessageId::Github(batch) => Some((**batch).clone()),
                MessageId::Native(_)
                | MessageId::Follow(..)
                | MessageId::Wake { .. }
                | MessageId::Job { .. } => None,
            },
            trigger: message.message_id.trigger(),
        },
    );
    if let MessageId::Native(id) | MessageId::Follow(id, _) = &message.message_id {
        let delivery = delivery_identity(message, id, &claim);
        if let Some(scope) = &mut claim.scope {
            scope.delivery = delivery;
        }
    }
    Ok(claim)
}

async fn record_delivered_turn(
    runner: &SessionRunner,
    message: &InboundMessage,
    claim: Attestation,
    user: String,
    assistant: DeliveredAnswer,
    identifiers: &IdSequence,
) {
    let MessageId::Native(message_id) = &message.message_id else {
        tracing::debug!(
            event = "gateway_memory_record_skipped",
            reason = "wake",
            "gateway.memory.record.skipped"
        );
        return;
    };
    let Some(delivery) = delivery_identity(message, message_id, &claim) else {
        tracing::warn!(
            event = "gateway_memory_record_failed",
            category = "delivery-identity",
            "gateway.memory.record.failed"
        );
        return;
    };
    let result: Result<(), MemoryRecordFailure> = async {
        let client = runner
            .broker
            .leg_client()
            .map_err(|error| MemoryRecordFailure::Broker(BrokerLegError::from(error)))?;
        let result = client
            .record_delivered_turn(
                claim,
                DeliveredTurnRequest::new(
                    identifiers.next_invocation(),
                    identifiers.trace_parent(),
                    delivery,
                    user,
                    assistant,
                ),
            )
            .await
            .map_err(|error| MemoryRecordFailure::Broker(BrokerLegError::from(error)))?;
        memory_record_outcome_category(&result).map_or(Ok(()), |category| {
            Err(MemoryRecordFailure::Outcome(category))
        })
    }
    .await;
    if let Err(error) = result {
        tracing::warn!(
            event = "gateway_memory_record_failed",
            category = memory_record_category(&error),
            "gateway.memory.record.failed"
        );
    }
}

pub(crate) fn delivery_identity(
    message: &InboundMessage,
    message_id: &str,
    claim: &Attestation,
) -> Option<DeliveryIdentity> {
    let scope = claim.scope.as_ref()?;
    let conversation = &scope.conversation;
    match message.transport_kind {
        dekopon_broker_protocol::ChatTransportKind::Fauxlack => Some(DeliveryIdentity::Fauxlack {
            channel: conversation.id.clone(),
            message: message_id.to_owned(),
        }),
        dekopon_broker_protocol::ChatTransportKind::Slack => Some(DeliveryIdentity::Slack {
            channel: conversation.id.clone(),
            timestamp: message_id.to_owned(),
        }),
        dekopon_broker_protocol::ChatTransportKind::Discord => Some(DeliveryIdentity::Discord {
            channel: conversation
                .api_channel(dekopon_broker_protocol::ChatTransportKind::Discord)
                .to_owned(),
            message: message_id.to_owned(),
        }),
        dekopon_broker_protocol::ChatTransportKind::Telegram => Some(DeliveryIdentity::Telegram {
            chat: conversation.id.clone(),
            topic: conversation.thread.clone(),
            message: message_id.to_owned(),
        }),
        dekopon_broker_protocol::ChatTransportKind::Whatsapp => {
            let container = conversation.container.as_deref()?;
            let (waba, phone_number) = container.split_once(':')?;
            if phone_number.contains(':') {
                return None;
            }
            Some(DeliveryIdentity::Whatsapp {
                waba: waba.to_owned(),
                phone_number: phone_number.to_owned(),
                message: message_id.to_owned(),
            })
        }
        dekopon_broker_protocol::ChatTransportKind::Github => None,
        dekopon_broker_protocol::ChatTransportKind::Local => {
            let mut fields = message_id.rsplitn(3, '-');
            let sequence = fields.next()?.parse().ok()?;
            let connection = fields.next()?.parse().ok()?;
            let boot_nonce = fields.next()?.to_owned();
            Some(DeliveryIdentity::Local {
                transport: scope.transport.clone(),
                conversation: conversation.key(),
                boot_nonce,
                connection,
                sequence,
            })
        }
    }
}

pub(crate) fn memory_record_outcome_category(result: &InvocationResult) -> Option<&'static str> {
    match result.outcome {
        InvocationOutcome::Succeeded => None,
        InvocationOutcome::Denied => Some("denied"),
        InvocationOutcome::Failed => Some(match result.error.as_deref() {
            Some("memory-corrupt") => "memory-corrupt",
            Some("result-too-large") => "result-too-large",
            Some("storage-quota") => "storage-quota",
            Some("storage-busy") => "storage-busy",
            Some("storage-timeout") => "storage-timeout",
            Some("storage-corrupt") => "storage-corrupt",
            Some("storage-io") => "storage-io",
            // Never copy a future provider or public error into telemetry; an explicit allowlist,
            // not a passthrough, is what keeps this category stable and content-free by
            // construction.
            _ => "failed",
        }),
    }
}

enum MemoryRecordFailure {
    Broker(BrokerLegError),
    Outcome(&'static str),
}

fn memory_record_category(error: &MemoryRecordFailure) -> &'static str {
    match error {
        MemoryRecordFailure::Broker(BrokerLegError::Client(ClientError::Remote {
            code, ..
        })) if code == ERROR_UNAUTHENTICATED => "denied",
        MemoryRecordFailure::Broker(BrokerLegError::Client(ClientError::Remote {
            code, ..
        })) if code == ERROR_STORAGE_QUOTA => ERROR_STORAGE_QUOTA,
        MemoryRecordFailure::Broker(BrokerLegError::Client(ClientError::Remote {
            code, ..
        })) if code == ERROR_STORAGE_BUSY => ERROR_STORAGE_BUSY,
        MemoryRecordFailure::Broker(BrokerLegError::Client(ClientError::Remote {
            code, ..
        })) if code == ERROR_STORAGE_TIMEOUT => ERROR_STORAGE_TIMEOUT,
        MemoryRecordFailure::Broker(BrokerLegError::Client(ClientError::Remote {
            code, ..
        })) if code == ERROR_STORAGE_CORRUPT => ERROR_STORAGE_CORRUPT,
        MemoryRecordFailure::Broker(BrokerLegError::Client(ClientError::Remote {
            code, ..
        })) if code == ERROR_STORAGE_IO => ERROR_STORAGE_IO,
        MemoryRecordFailure::Broker(BrokerLegError::Client(_)) => "broker",
        MemoryRecordFailure::Broker(BrokerLegError::DuplicateCapabilities { .. }) => {
            "duplicate-capability"
        }
        MemoryRecordFailure::Outcome(category) => category,
    }
}

pub(crate) async fn answer(
    driver: &Arc<dyn ChatDriver>,
    message: &InboundMessage,
    text: &str,
) -> bool {
    match driver
        .reply(&message.reply, OutboundReply::text(bound_outbound(text)))
        .await
    {
        Ok(()) => true,
        Err(error) => {
            tracing::error!(
                event = "gateway_reply_failed",
                category = error.category(),
                "gateway.reply.failed"
            );
            false
        }
    }
}

#[derive(Debug, Error)]
#[error("model {model:?} credential environment variable {variable} is unusable")]
pub struct ModelCredentialError {
    pub model: String,
    pub variable: String,
    #[source]
    source: TransportError,
}

#[derive(Debug, Error)]
pub enum SessionError {
    #[error("broker client could not be created")]
    BrokerClient(#[from] ClientError),
    #[error("broker leg could not be opened")]
    BrokerLeg(#[from] BrokerLegError),
    #[error("configured chat transport identifier is invalid")]
    TransportId(#[source] dekopon_core::IdentifierError),
    #[error(transparent)]
    Model(#[from] InferenceError),
    #[error(transparent)]
    ModelCredential(#[from] ModelCredentialError),
    #[error(transparent)]
    Prompt(#[from] PromptError),
    #[error("model {model:?} is served only through the guest model proxy")]
    ProxyOnlyModel { model: String },
}

impl SessionError {
    pub fn category(&self) -> &'static str {
        match self {
            Self::BrokerClient(_) => "broker-client",
            Self::BrokerLeg(_) => "broker-leg",
            Self::TransportId(_) => "transport-id",
            Self::Model(error) | Self::Prompt(PromptError::Model(error)) => error.kind().as_str(),
            Self::ModelCredential(_) => "model-credential",
            Self::ProxyOnlyModel { .. } => "proxy-only-model",
            Self::Prompt(error) => error.telemetry_kind(),
        }
    }
}

#[cfg(test)]
mod model_factory_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stranger_replies_share_one_global_slot_and_expire_without_a_backlog() {
        let gate = SessionGate::new(4);
        assert!(gate.stranger_reply());
        assert!(!gate.clone().stranger_reply());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(gate.clone().stranger_reply());
        assert!(!gate.stranger_reply());
    }

    #[tokio::test]
    async fn configured_chat_models_send_the_same_output_limit_the_governor_reserves() {
        use dekopon_model::{
            control::TurnControl,
            inference::{GenerateRequest, InferenceModel},
        };
        use dekopon_test_support::LoopbackServer;
        use serde_json::{Value, json};
        use std::ops::ControlFlow;

        let factory = ConfiguredModels::default();
        let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{sse}",
            sse.len()
        );

        for (kind, generation, field, limit) in [
            ("openrouter", None, "max_tokens", 32_768),
            ("openaiCompatible", None, "max_tokens", 32_768),
            (
                "openaiCompatible",
                Some(json!({"tokenParam": "maxCompletionTokens"})),
                "max_completion_tokens",
                32_768,
            ),
            (
                "openaiCompatible",
                Some(json!({"tokenParam": "maxTokens", "maxOutputTokens": 4096})),
                "max_tokens",
                4096,
            ),
        ] {
            let peer = LoopbackServer::once(response.as_bytes());
            let endpoint = peer.url();
            let mut document = json!({
                "kind": kind, "name": "fixture", "model": "vendor/model", "timeoutMs": 3000,
            });
            if kind == "openrouter" {
                document["apiKeyEnv"] = json!("OPENROUTER_API_KEY");
            } else {
                document["endpoint"] = json!(endpoint);
            }
            if let Some(generation) = generation {
                document["generation"] = generation;
            }

            let model: ModelConfig = serde_json::from_value(document).unwrap();
            let built = factory
                .construct_with(&model, |_| Some("synthetic-key".into()))
                .unwrap();
            let client = match Arc::into_inner(built).unwrap() {
                ModelClient::OpenRouter(client) => {
                    ModelClient::OpenRouter(client.with_loopback_endpoint(&endpoint).unwrap())
                }
                client @ (ModelClient::OpenAiCompatible(_) | ModelClient::Codex(_)) => client,
            };
            client
                .generate(
                    GenerateRequest {
                        messages: &[],
                        tools: &[],
                        options: &CompletionOptions::default(),
                    },
                    &mut |_| ControlFlow::Continue(()),
                    &TurnControl::new(tokio::sync::watch::channel(false).1, Duration::from_secs(3))
                        .unwrap(),
                )
                .await
                .unwrap();

            let request = peer.request_text();
            let body: Value =
                serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
            assert_eq!(body[field], limit);
            assert_eq!(model.output_reserve().0, limit);
            assert_eq!(body.get("max_tokens").is_some(), field == "max_tokens");
            assert_eq!(
                body.get("max_completion_tokens").is_some(),
                field == "max_completion_tokens"
            );
        }
    }

    #[test]
    fn the_real_factory_constructs_openrouter_and_preserves_its_authored_controls() {
        let model: ModelConfig = serde_json::from_value(serde_json::json!({"kind":"openrouter", "name":"router", "model":"vendor/model", "apiKeyEnv":"OPENROUTER_API_KEY", "timeoutMs":2000, "generation":{"maxOutputTokens":1}})).unwrap();
        let factory = ConfiguredModels::default();
        let built = factory
            .construct_with(&model, |variable| {
                assert_eq!(variable, "OPENROUTER_API_KEY");
                Some("synthetic-key".into())
            })
            .unwrap();
        assert!(matches!(built.as_ref(), ModelClient::OpenRouter(_)));
        assert!(matches!(
            factory.construct_with(&model, |_| None),
            Err(SessionError::ModelCredential(_))
        ));
        let mut invalid = model;
        if let ModelConfig::Openrouter {
            generation: Some(generation),
            ..
        } = &mut invalid
        {
            generation.temperature = Some(f64::NAN);
        }
        assert!(matches!(
            factory.construct_with(&invalid, |_| Some("synthetic-key".into())),
            Err(SessionError::Model(InferenceError::InvalidRequest(
                dekopon_model::error::RequestError::OpenRouterSetting(_)
            )))
        ));
    }

    fn compatible(name: &str) -> ModelConfig {
        serde_json::from_value(serde_json::json!({"kind":"openaiCompatible", "name":name, "endpoint":"http://127.0.0.1:9", "model":"fixture", "timeoutMs":2000})).unwrap()
    }

    #[test]
    fn the_real_factory_shares_a_bound_clients_pool_only_within_its_generation() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let factory = ConfiguredModels::default();
        let one = Arc::new(compatible("one"));
        let two = Arc::new(compatible("two"));
        let bind = |config: &Arc<ModelConfig>| {
            factory
                .build_bound(
                    config,
                    runtime.handle().clone(),
                    tokio::sync::watch::channel(false).1,
                )
                .unwrap()
        };
        let first = bind(&one);
        let first_pool = factory.bound_client_for_test(&one).unwrap();
        let again = bind(&one);
        let other = bind(&two);
        assert!(!Arc::ptr_eq(&first, &again));
        assert!(Arc::ptr_eq(
            &first_pool,
            &factory.bound_client_for_test(&one).unwrap()
        ));
        assert!(!Arc::ptr_eq(
            &first_pool,
            &factory.bound_client_for_test(&two).unwrap()
        ));
        assert!(!Arc::ptr_eq(&first, &other));
        assert_eq!(factory.bound_clients.lock().len(), 2);
    }

    #[test]
    fn a_failed_client_build_is_not_cached_and_codex_bridges_are_per_session() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let factory = ConfiguredModels::default();
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("auth.json");
        let config = Arc::new(serde_json::from_value::<ModelConfig>(serde_json::json!({"kind":"chatgptSubscription", "name":"codex", "model":"fixture", "timeoutMs":2000, "authFile":path})).unwrap());
        let bind = || {
            factory.build_bound(
                &config,
                runtime.handle().clone(),
                tokio::sync::watch::channel(false).1,
            )
        };
        assert!(matches!(
            bind(),
            Err(SessionError::Model(InferenceError::Authentication(_)))
        ));
        assert!(factory.bound_clients.lock().is_empty());
        std::fs::write(path, serde_json::to_vec(&serde_json::json!({"version":1,"access":"synthetic","refresh":"synthetic","expiresAt":u64::MAX,"accountId":"synthetic"})).unwrap()).unwrap();
        let first = bind().unwrap();
        let again = bind().unwrap();
        assert!(!Arc::ptr_eq(&first, &again));
        let client = factory.bound_client_for_test(&config).unwrap();
        assert_eq!(factory.bound_clients.lock().len(), 1);
        assert!(matches!(client.as_ref(), ModelClient::Codex(_)));
    }

    #[test]
    fn two_model_generations_keep_one_credential_owner_and_distinct_same_name_clients() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let factory = ConfiguredModels::default();
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("auth.json");
        std::fs::write(&path, serde_json::to_vec(&serde_json::json!({"version":1,"access":"synthetic","refresh":"synthetic","expiresAt":u64::MAX,"accountId":"synthetic"})).unwrap()).unwrap();
        let config = |model: &str| {
            Arc::new(serde_json::from_value::<ModelConfig>(serde_json::json!({"kind":"chatgptSubscription", "name":"codex", "model":model, "timeoutMs":2000, "authFile":path})).unwrap())
        };
        let first = config("old");
        let second = config("new");
        let third = config("newer");
        let credential = factory.chatgpt_credential(Some(&path)).unwrap();
        for model in [&first, &second, &third, &first] {
            factory
                .build_bound(
                    model,
                    runtime.handle().clone(),
                    tokio::sync::watch::channel(false).1,
                )
                .unwrap();
        }
        assert_eq!(factory.bound_clients.lock().len(), 3);
        assert_eq!(factory.chatgpt_credentials.lock().len(), 1);
        assert!(Arc::ptr_eq(
            &credential,
            &factory.chatgpt_credential(Some(&path)).unwrap()
        ));
        std::fs::write(&path, serde_json::to_vec(&serde_json::json!({"version":1,"access":"rotated-synthetic","refresh":"rotated-synthetic","expiresAt":u64::MAX,"accountId":"synthetic"})).unwrap()).unwrap();
        let adopted = runtime
            .block_on(credential.force_refresh(
                &dekopon_model::chatgpt::RefreshClient::new(Duration::from_secs(2), &[]).unwrap(),
                &dekopon_core::Redacted::new("synthetic".to_owned()),
            ))
            .unwrap();
        assert_eq!(
            adopted.refresh,
            Some(dekopon_model::chatgpt::RefreshOutcome::Adopted)
        );
        assert_eq!(
            runtime
                .block_on(
                    factory.chatgpt_credential(Some(&path)).unwrap().current(
                        &dekopon_model::chatgpt::RefreshClient::new(Duration::from_secs(2), &[])
                            .unwrap()
                    )
                )
                .unwrap()
                .refresh,
            None
        );
        let clients = factory.bound_clients.lock();
        assert!(!Arc::ptr_eq(
            &clients[&(Arc::as_ptr(&first) as usize)].1,
            &clients[&(Arc::as_ptr(&second) as usize)].1
        ));
    }

    #[test]
    fn retired_generations_release_route_clients_after_old_work_finishes() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let factory = ConfiguredModels::default();
        let config = |name: &str| Arc::new(compatible(name));
        let first = config("first");
        let old = Arc::downgrade(&first);
        let bind = |anchor: &Arc<ModelConfig>| {
            factory
                .build_bound(
                    anchor,
                    runtime.handle().clone(),
                    tokio::sync::watch::channel(false).1,
                )
                .unwrap();
        };
        bind(&first);
        let route_client = Arc::downgrade(&factory.bound_client_for_test(&first).unwrap());
        for name in ["second", "third"] {
            let next = config(name);
            bind(&next);
            factory.retire();
            assert!(route_client.upgrade().is_some());
        }
        drop(first);
        factory.retire();
        assert!(old.upgrade().is_none());
        assert!(route_client.upgrade().is_none());
        assert!(factory.bound_clients.lock().is_empty());
    }

    #[test]
    fn chatgpt_models_on_one_auth_file_share_one_credential() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let factory = ConfiguredModels::default();
        let directory = tempfile::TempDir::new().unwrap();
        let credential = serde_json::json!({"version":1,"access":"synthetic","refresh":"synthetic","expiresAt":u64::MAX,"accountId":"synthetic"});
        let shared = directory.path().join("auth.json");
        let separate = directory.path().join("other.json");
        for path in [&shared, &separate] {
            std::fs::write(path, serde_json::to_vec(&credential).unwrap()).unwrap();
        }
        for (name, path) in [("astra", &shared), ("terra", &shared), ("luna", &separate)] {
            let config = Arc::new(serde_json::from_value::<ModelConfig>(serde_json::json!({"kind":"chatgptSubscription", "name":name, "model":"fixture", "timeoutMs":2000, "authFile":path})).unwrap());
            factory
                .build_bound(
                    &config,
                    runtime.handle().clone(),
                    tokio::sync::watch::channel(false).1,
                )
                .unwrap();
        }
        assert_eq!(
            factory.chatgpt_credentials.lock().len(),
            2,
            "one credential per auth file, not per model"
        );
    }
}

#[cfg(test)]
mod inventory_prompt_tests {
    use super::*;
    use crate::asset::{AssetSourceRef, PendingAsset};
    use crate::transport::MAX_INBOUND_TEXT_BYTES;

    fn registered() -> asset::Registered {
        let key = ConversationKey::private(
            &"reviewer".parse().unwrap(),
            "dev",
            "fitted",
            &"drn:tel:number::15550000001".parse().unwrap(),
        );
        let store = AssetStore::new(8, crate::ONE_SHOT_ASSET_IDLE);
        store.assets_for(
            &key,
            (1..=200)
                .map(|id| PendingAsset {
                    name: format!("file-{id}.png"),
                    mime: "image/png".into(),
                    size: Some(1024),
                    source: Some(AssetSourceRef::Telegram {
                        file_id: id.to_string(),
                    }),
                })
                .collect(),
            Instant::now(),
        )
    }

    fn check(path: InventoryPath, empty: bool) {
        let registered = registered();
        let principal = "mapped-participant-with-a-longer-name".parse().unwrap();
        let delivery = "[gateway: a previous asset send did not complete. Sent flags remain set; no automatic retry was made.]";
        let stop = StopCause::MaxSteps.notice();
        let text = if empty {
            String::new()
        } else {
            "x".repeat(15 * 1024)
        };
        let text = match path {
            InventoryPath::Steer => {
                format!("[gateway: sent while you were working, +123s]\n{text}")
            }
            InventoryPath::Turn | InventoryPath::Follow => text,
        };
        let prompt = PromptFrame {
            inventory: None,
            principal: Some(&principal),
            delivery: Some(delivery),
            stop: Some(&stop),
        }
        .inventory(&text, &registered, true, asset::TextReader::AssetCat, path);
        assert_eq!(bound_inbound(&prompt), prompt);
        assert!(prompt.len() <= MAX_INBOUND_TEXT_BYTES);
        assert!(!prompt.contains("[message truncated by the gateway]"));
        assert!(prompt.starts_with(
            "[gateway: authenticated participant: mapped-participant-with-a-longer-name]\n"
        ));
        assert!(prompt.contains(
            "chat-asset:200 — file-200.png (image/png, 1 KB) — attached to this message"
        ));
        assert!(
            prompt.ends_with(
                "Call fetch_chat_asset with the number to look at an image or document.]"
            )
        );
        match path {
            InventoryPath::Turn => {
                assert!(prompt.contains(delivery));
                assert!(prompt.contains(&stop));
            }
            InventoryPath::Follow => {
                assert!(!prompt.contains(delivery));
                assert!(prompt.contains(&stop));
            }
            InventoryPath::Steer => {
                assert!(prompt.contains("[gateway: sent while you were working, +123s]"));
                assert!(!prompt.contains(delivery));
                assert!(!prompt.contains(&stop));
            }
        }
    }

    #[test]
    fn a_message_near_the_limit_keeps_arrivals_in_a_shrunken_note() {
        let mut registered = registered();
        registered.arrived = vec![200];
        let principal = "mapped-participant".parse().unwrap();
        let expected_note = "\n  chat-asset:200 — file-200.png (image/png, 1 KB) — attached to this message\n  199 older files, chat-asset:1 to chat-asset:199, are not listed for space; each number still works.";
        let text = "x".repeat(
            MAX_INBOUND_TEXT_BYTES
                - attribution_header(Some(&principal)).len()
                - 2
                - expected_note.len(),
        );
        let prompt = PromptFrame {
            inventory: None,
            principal: Some(&principal),
            delivery: None,
            stop: None,
        }
        .inventory(
            &text,
            &registered,
            true,
            asset::TextReader::AssetCat,
            InventoryPath::Turn,
        );
        assert_eq!(
            prompt,
            format!(
                "{}{}\n\n{expected_note}",
                attribution_header(Some(&principal)),
                text
            )
        );
        assert_eq!(bound_inbound(&prompt), prompt);
    }

    #[test]
    fn a_turn_note_survives_notices_and_mapped_attribution_without_a_cut() {
        check(InventoryPath::Turn, false);
    }
    #[test]
    fn a_follow_note_survives_notices_and_mapped_attribution_without_a_cut() {
        check(InventoryPath::Follow, false);
    }
    #[test]
    fn a_steer_note_survives_its_header_and_mapped_attribution_without_a_cut() {
        check(InventoryPath::Steer, false);
    }
    #[test]
    fn an_empty_text_note_survives_notices_and_mapped_attribution_without_a_cut() {
        check(InventoryPath::Turn, true);
    }
}
