use dekopon_concurrency::{Mutex, Permit, Refuse, Semaphore};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{Arc, Weak, atomic::Ordering},
    time::{Duration, Instant, SystemTime},
};

use dekopon_agent::{
    BrokerLeg, BrokerLegError, CancelSource, CancelVia, IdSequence, ProgressEvent, ProgressSink,
    ShellRuntime,
    attachment::{ChatAssetInputs, FilesOutcome, PostService, ReplyAttachments},
    meta::{AgentConfigView, MemoryConfigView, MemoryLevelView, SessionConfigView, SkillView},
    prompt::{
        ArrivalSource, CancellationProbe, ConversationTurn, Handoff, History, Limit, Listener,
        MemoryFact, MemoryNotice, ModelUsageObserver, OmissionReason, PromptError, ReplaySource,
        ReplyDisposition, Seal, SessionInputs, Shown, ThreadReader, ThreadRoot, line_under,
        run_prompt_session,
    },
    receipt::ReadReceipt,
};
use dekopon_broker_protocol::{
    Attestation, ChatScopeClaim, ChatTransportKind, ClientError, ContinuityPolicy, Conversation,
    ConversationKind, DeliveryIdentity, ERROR_UNAUTHENTICATED, SessionParticipant, SessionRefusal,
};
use dekopon_concurrency::{OffloadTrace, offload};
use dekopon_core::{AttestedSubject, PrincipalId, Subject};
use dekopon_model::error::InferenceError;
use dekopon_model::{
    blocking::BlockingModel,
    codex::CodexClient,
    inference::ModelClient,
    model::{ChatModel, CompletionOptions, LiveText, SessionConversation},
    openai::OpenAiClient,
};
use dekopon_model_token_governor::{Refusal, Retry};
use dekopon_process::{
    CallBudget, CancelHandle, CancelSignal, Limits as ShellLimits, ShellThreads,
};
use dekopon_shell::{CapabilityInvoker as _, HostActionAnswer};
use dekopon_telemetry::QueueLink;
use futures_util::StreamExt as _;
use thiserror::Error;
use tokio::sync::watch;
use tracing::Instrument as _;

use crate::{
    asset::{self, AssetAccess, AssetStore, SessionAssets},
    calls::TurnCalls,
    children::{HelperTurn, Subagent},
    collection::Dispositions,
    config::{
        MemoryLevel, MemoryPolicy, MemoryWindow, ModelConfig, ResolvedBroker, SeenReaction,
        Steering, StrangerReply, memory::JournalProjection,
    },
    conversation::{
        Commit, ConversationKey, ConversationSeed, ConversationStore, EvictionReason, Past, Seed,
        Window,
    },
    follow::BidTime,
    gateway::{
        quiet::Activity,
        stop::{StoppedChildren, names_requests, request_name},
    },
    jobs::{JobContext, JobFile, ScriptDelivery, TurnQuestions},
    journal::{self, Journal},
    memory::{
        generation::{Deferred, PostReply},
        journal::{CorruptStem, RecallFailure, records::Audience, tools::Admission},
        record::{GrantDigest, RetirementTold, RoomMessage},
    },
    message_status::{Tracking, TurnEnd},
    metering::{ChatProviderGovernor, Reports},
    progress::{
        CallFailure, Delivery, ProgressDetail, ProgressInputs, ProgressPolicy, ShownSign,
        StopCause, Terminal, UNDELIVERED_REPLY, UndeliveredAnswer, Visibility, WaitingSign, Words,
        stopped_partway,
    },
    routes::{BoundRoute, RoutingTable},
    settings::{Overrides, Owner, PrivateThread, ThreadTurn},
    transport::{
        AssetFetcher, CancelRequest, ChatDriver, InboundMessage, MessageId, OutboundReply,
        PostFate, ReplyTarget, ThreadOwnership, TransportError, bound_inbound, bound_outbound,
        credential_from, same_conversation,
    },
    wake::{Anchor, Announced, DeliveryDisposition, Owed, SessionWakes, WaitLine},
};

mod arrivals;
pub(crate) use arrivals::{FromParent, JobOrigin, TurnParticipation, Unanswered, When};
use arrivals::{Plan, Voice};
use dekopon_agent::arrival::{Arrival, Cause, Lands, Opening, PreviousTurn, RunsAs, companion};
mod failover;
pub(crate) use failover::Failover;
mod findings;
mod learned;
mod mail;
mod memories;
pub(crate) use mail::MailRoom;
mod overheard;
pub(crate) use overheard::{Due, Hearing, Invites, join_followed_room, run_overheard};
mod participants;
mod places;
mod running;
pub(crate) use places::Waiting;
use places::{
    Floor, Next, Seated, Unserved, record_wait, refused_when_full, takes_a_waiting_place,
};
pub(crate) use running::{CutTurns, Folder, PickUp, Resumed, Start, TurnFile, tell};
pub(crate) mod quotes;
mod slack_history;
mod slack_messages;
pub(crate) mod thread_assets;
mod turn;
use turn::{Look, Offered, Reach, TurnStart, session_turn};

pub(crate) const DEFAULT_STRANGER_REPLY: &str =
    "I only answer people my operator has let in. You're not on the list, so I'll pass.";

pub(crate) const UNAUTHORIZED_REPLY: &str =
    "You don't have access to this agent. Rules are rules, and I don't write them.";
pub(crate) const CAPACITY_REPLY: &str =
    "I'm at capacity right now and didn't get to this. Please send it again later.";
pub(crate) const RESTARTING_REPLY: &str =
    "I'm restarting and didn't get to this. Please send it again in a minute.";
pub(crate) const FAILURE_REPLY: &str = "Stopped: something broke on my side, not yours. Try once more. If it happens again, tell my operator. Anything I already did was not undone.";
pub(crate) const UNREPORTED_WORK_REPLY: &str = "I did some real work but lost track of how it ended. Check what changed before you ask again, so nothing happens twice.";
pub(crate) const STOPPED_REPLY: &str = "Stopped. Anything I already did was not undone.";
pub(crate) const NOTHING_RUNNING_REPLY: &str = "Nothing of yours is running here.";
pub(crate) const WALL_CLOCK_REPLY: &str = "I went over my time limit and stopped. Say continue if you want me to keep going. Anything I already did was not undone.";
pub(crate) const MODEL_PROVIDER_REPLY: &str = "Stopped: the model provider is having trouble and I couldn't get an answer out of it. That's on their side, not yours. Try again in a few minutes. Anything I already did was not undone.";
pub(crate) const MODEL_DEADLINE_REPLY: &str = "Stopped: the model took too long to answer. That's on the provider's side. Try again, or ask for a smaller piece. Anything I already did was not undone.";
pub(crate) const MODEL_RATE_LIMITED_REPLY: &str = "Stopped: the model provider is rate-limiting me. That's not something you did. Try again in a few minutes. Anything I already did was not undone.";
pub(crate) const MODEL_DECLINED_REPLY: &str = "Stopped: the model provider's own rules turned this request down, so trying the same words again won't help. Rewording it might. Anything I already did was not undone.";
pub(crate) const MODEL_AUTHENTICATION_REPLY: &str = "Stopped: my model credentials didn't work, and trying again won't help until my operator fixes them. Anything I already did was not undone.";
pub(crate) const MODEL_OUT_OF_CREDIT_REPLY: &str = "Stopped: my model account is out of credit. That's not something you did, and trying again won't help until my operator tops it up. Anything I already did was not undone.";
pub(crate) const MODEL_CONTEXT_TOO_LONG_REPLY: &str = "Stopped: this conversation got too big for the model. Start a new one, or send less at once. Anything I already did was not undone.";
pub(crate) const EMPTY_ANSWER_REPLY: &str = "Stopped: the model came back with nothing. That's not something you did. Ask again. Anything I already did was not undone.";
pub(crate) const MAX_STEPS_REPLY: &str = "Stopped: this needed more steps than I get per message. Ask me to carry on, or split it up. Anything I already did was not undone.";
pub(crate) const SESSION_TASK_REPLY: &str = "Stopped: I lost track of this session on my side. That's not something you did. Ask again. Anything I already did was not undone.";
pub(crate) const EMPTY_REPLY: &str = "(Nothing to add in words.)";

const CHAT_HISTORY_TIMEOUT: Duration = Duration::from_secs(5);

type AdmissionKey = (String, String);

fn admission_key(message: &InboundMessage) -> AdmissionKey {
    chat_key(
        &message.transport,
        message.transport_kind,
        &message.conversation,
    )
}

fn chat_key(transport: &str, kind: ChatTransportKind, conversation: &Conversation) -> AdmissionKey {
    let scope = if kind == ChatTransportKind::Slack
        && conversation.kind == ConversationKind::GroupDirectMessage
    {
        crate::transport::slack::group_scope(
            conversation.container.as_deref().unwrap_or_default(),
            &conversation.id,
        )
    } else {
        conversation.key()
    };
    (transport.to_owned(), scope)
}

pub(crate) type SharedModel = Arc<dyn ChatModel + Send + Sync>;

pub(crate) trait ModelFactory: Send + Sync {
    fn build_bound(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<SharedModel, SessionError>;

    fn build_for(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
        _claim: Option<&dekopon_broker_protocol::Attestation>,
    ) -> Result<SharedModel, SessionError> {
        self.build_bound(model, runtime, cancel)
    }
    fn retire(&self) {}
}

type BoundClients = HashMap<usize, (std::sync::Weak<ModelConfig>, Arc<ModelClient>)>;

#[cfg(test)]
tokio::task_local! {
    pub(crate) static BEDROCK_LOOPBACK: String;
}

pub(crate) struct ConfiguredModels {
    #[cfg(test)]
    bedrock_loopback: Option<String>,
    broker: Option<dekopon_broker_protocol::BrokerClient>,
    bound_clients: Mutex<BoundClients>,
    active_auth_files: Mutex<BTreeSet<std::path::PathBuf>>,
    chatgpt_credentials:
        Mutex<HashMap<std::path::PathBuf, Arc<dekopon_model_auth::chatgpt::CredentialFile>>>,
}

impl Default for ConfiguredModels {
    fn default() -> Self {
        Self {
            #[cfg(test)]
            bedrock_loopback: BEDROCK_LOOPBACK.try_with(Clone::clone).ok(),
            broker: None,
            bound_clients: Mutex::new("models.clients", HashMap::new()),
            active_auth_files: Mutex::new("models.auth_files", BTreeSet::new()),
            chatgpt_credentials: Mutex::new("models.credentials", HashMap::new()),
        }
    }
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
        ModelConfig::Bedrock { api_key_env, .. }
        | ModelConfig::OpenaiCompatible { api_key_env, .. } => api_key_env.as_deref(),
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
    pub(crate) fn new(broker: &ResolvedBroker) -> Result<Self, ClientError> {
        Ok(Self {
            broker: Some(broker.leg_client()?),
            ..Self::default()
        })
    }

    #[cfg(test)]
    pub(crate) fn credential_owners_for_test(&self) -> usize {
        self.chatgpt_credentials.lock().len()
    }

    #[cfg(test)]
    pub(crate) fn insert_credential_for_test(
        &self,
        credential: dekopon_model_auth::chatgpt::CredentialFile,
    ) {
        self.chatgpt_credentials
            .lock()
            .insert(credential.path().to_owned(), Arc::new(credential));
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
                    dekopon_model_auth::chatgpt::resolve_auth_path(auth_file.as_deref()).ok()
                }
                ModelConfig::OpenaiCompatible { .. }
                | ModelConfig::Openrouter { .. }
                | ModelConfig::Bedrock { .. }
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
    ) -> Result<Arc<dekopon_model_auth::chatgpt::CredentialFile>, InferenceError> {
        use dekopon_model::error::AuthError;
        use dekopon_model_auth::chatgpt;
        let path = chatgpt::resolve_auth_path(auth_file).map_err(AuthError::Credential)?;
        let cached = self.chatgpt_credentials.lock().get(&path).cloned();
        if let Some(credential) = cached {
            return Ok(credential);
        }
        // Opened outside the lock, so two models can race to open a file, and every later model
        // must be handed the instance that won.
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
            ModelConfig::Bedrock {
                name,
                model: id,
                login,
                region,
                timeout_ms,
                ..
            } => {
                let token = model_bearer_token_with(model, resolve)?;
                let client = dekopon_model::bedrock::BedrockClient::new(
                    name,
                    id,
                    region,
                    token,
                    Duration::from_millis(*timeout_ms),
                    ca_bundles,
                )?;
                #[cfg(test)]
                let client = match self.bedrock_loopback.as_deref() {
                    Some(origin) => client.with_loopback_endpoint(origin)?,
                    None => client,
                };
                Ok(Arc::new(ModelClient::Bedrock(match login {
                    Some(login) => client.with_login(login.clone()),
                    None => client,
                })))
            }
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
                routing,
                cache,
                ..
            } => {
                let token = model_credential(name, api_key_env, resolve(api_key_env))?;
                let settings = dekopon_model::openrouter::settings::Settings {
                    generation: generation.clone(),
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
            ModelConfig::Anthropic {
                name,
                model: id,
                api_key_env,
                ..
            } => {
                let token = model_credential(name, api_key_env, resolve(api_key_env))?;
                Ok(Arc::new(ModelClient::Anthropic(
                    dekopon_model::anthropic::AnthropicClient::new(
                        name,
                        id,
                        token,
                        Duration::from_millis(model.timeout_ms()),
                        ca_bundles,
                    )?,
                )))
            }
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
        self.build_for(model, runtime, cancel, None)
    }

    fn build_for(
        &self,
        model: &Arc<ModelConfig>,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
        claim: Option<&dekopon_broker_protocol::Attestation>,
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
        let mut bound = BlockingModel::new(
            client,
            runtime,
            cancel,
            Duration::from_millis(model.timeout_ms()),
        );
        if let (ModelConfig::Bedrock { login: Some(_), .. }, Some(broker), Some(claim)) =
            (model.as_ref(), &self.broker, claim)
        {
            bound = bound.with_caller(
                broker.clone(),
                claim.clone(),
                dekopon_agent::session_trace_parent(),
            );
        }
        Ok(Arc::new(bound))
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
        model: &crate::routes::MountedModel,
        runtime: tokio::runtime::Handle,
        cancel: tokio::sync::watch::Receiver<bool>,
        claim: Option<&dekopon_broker_protocol::Attestation>,
    ) -> Result<SharedModel, SessionError> {
        self.factory.build_for(model, runtime, cancel, claim)
    }

    pub(crate) fn retire(&self) {
        self.factory.retire();
    }
}

pub(crate) const MAILBOX_CAPACITY: usize = 100;
pub(crate) const MAX_INTERRUPTS: u8 = 8;
pub(crate) const MAX_REFUSALS: usize = 100;

#[derive(Clone)]
pub(crate) struct SessionGate {
    stranger_reply: Arc<Mutex<Option<tokio::time::Instant>>>,
    last_turn: Arc<Mutex<Option<tokio::time::Instant>>>,
    permits: Arc<Semaphore<Refuse>>,
    refusals: Arc<Semaphore<Refuse>>,
    in_flight: Arc<Mutex<Floor>>,
}

struct StartedTurn(Arc<Mutex<Option<tokio::time::Instant>>>);

impl Drop for StartedTurn {
    fn drop(&mut self) {
        *self.0.lock() = Some(tokio::time::Instant::now());
    }
}

enum Holder {
    Probe,
    Session(Mailbox),
}

#[derive(Default)]
struct Mailbox {
    active: Vec<Running>,
    line: VecDeque<FollowUp>,
    freed: Option<tokio::time::Instant>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Selection {
    Take,
    Ask,
    Wait,
}

impl Mailbox {
    fn turn(&mut self, cancellation: &SessionCancellation) -> Option<&mut Running> {
        self.active
            .iter_mut()
            .find(|running| running.owns(cancellation))
    }

    fn blocks(&self, route: &BoundRoute, message: &InboundMessage) -> bool {
        !self.active.is_empty()
            && (!independent(route, message)
                || self.active.iter().any(|running| running.matches(message)))
    }

    fn saving(&self, route: &BoundRoute, message: &InboundMessage) -> bool {
        self.active
            .iter()
            .filter(|running| !independent(route, message) || running.matches(message))
            .all(|running| running.place.is_none())
    }

    fn requests(&self) -> impl Iterator<Item = &FollowUp> {
        let mut with_untagged = false;
        self.line.iter().filter(move |queued| {
            if queued.scope != JoinScope::WithPost {
                with_untagged = queued.untagged();
            }
            !with_untagged
        })
    }

    fn waiting(&self, message: &InboundMessage) -> usize {
        self.requests()
            .filter(|queued| same_conversation(&queued.message.conversation, &message.conversation))
            .count()
    }

    fn full(&self, depth: usize) -> bool {
        depth >= MAILBOX_CAPACITY
            || self.requests().count() >= MAILBOX_CAPACITY * self.active.len().max(1)
    }

    fn enqueue(&mut self, mut entry: FollowUp) -> Admit {
        let separate = independent(&entry.route, &entry.message);
        if entry.untagged() {
            self.make_room_for_untagged();
        }
        let depth = if separate {
            self.waiting(&entry.message)
        } else {
            self.requests().count()
        };
        if let Some(tail) = self
            .line
            .iter_mut()
            .rfind(|part| part.plan.voice != Voice::Mail)
            && let Lands::NextTurn(who) = &entry.plan.lands
            && tail.plan.starts() == Some(who)
            && tail.route.path == entry.route.path
            && same_conversation(&tail.message.conversation, &entry.message.conversation)
            && arrivals::merge(tail, &entry.message)
        {
            tail.receipts.absorb(&mut entry.receipts);
            record_admission(&tail.message, "queued", depth, None);
            return Admit::Queued;
        }
        if !entry.untagged() && self.full(depth) {
            record_admission(
                &entry.message,
                MessageOutcome::Busy.label(),
                depth,
                Some("same-conversation"),
            );
            tracing::info!(
                name: "gateway.steer.refused",
                reason = "mailbox-full",
                "gateway.steer.refused"
            );
            return Admit::Full(entry.message, entry.receipts);
        }
        let mut steered = false;
        if (separate || self.active.len() == 1)
            && let Some(running) = self
                .active
                .iter_mut()
                .find(|turn| turn.matches(&entry.message))
            && running.cancellation.running()
        {
            let now = entry.admitted_at;
            let choice = running
                .selections(self.line.iter().chain([&entry]), now)
                .last();
            if choice == Some(Selection::Take) {
                if let Lands::Interrupt(who) = &entry.plan.lands
                    && who == &running.lead
                    && running.route.steering == Steering::Abort
                    && running.aborts < MAX_INTERRUPTS
                {
                    running.aborts += 1;
                    running.cancellation.interrupt_model();
                }
                steered = true;
            }
        }
        let label = if steered {
            MessageOutcome::Steered
        } else {
            MessageOutcome::Queued
        };
        entry
            .message
            .receive_span
            .in_scope(|| record_admission(&entry.message, label.label(), depth + 1, None));
        let older = entry.message.tracking.missed().and_then(|_| {
            let stamp = entry.message.tracking.line()?;
            self.line.iter().position(|waiting| {
                same_conversation(&waiting.message.conversation, &entry.message.conversation)
                    && waiting
                        .message
                        .tracking
                        .line()
                        .is_some_and(|line| line.is_after(&stamp))
            })
        });
        self.line.insert(older.unwrap_or(self.line.len()), entry);
        if steered {
            Admit::Steered
        } else {
            Admit::Queued
        }
    }

    fn ride(
        &mut self,
        mut message: Box<InboundMessage>,
        input: impl Arrival,
        route: BoundRoute,
        after: Option<usize>,
    ) -> Result<(), Box<InboundMessage>> {
        if self.full(self.waiting(&message)) {
            return Err(message);
        }
        let plan = Plan::of(input, &mut message.text);
        let (index, scope) = if let (Some(post), Lands::RidesWith(_)) = (after, &plan.lands) {
            let mut index = post + 1;
            while self
                .line
                .get(index)
                .is_some_and(|part| part.scope == JoinScope::WithPost)
            {
                index += 1;
            }
            (index, JoinScope::WithPost)
        } else {
            if let Lands::RidesWith(who) = &plan.lands
                && !self.active.iter().any(|turn| {
                    turn.matches(&message) && turn.has(who) && turn.cancellation.running()
                })
            {
                return Err(message);
            }
            (self.line.len(), JoinScope::CurrentTurn)
        };
        self.line.insert(
            index,
            FollowUp {
                scope,
                plan,
                bid: Bid::Nothing,
                admitted_at: message.received_at,
                due: message.received_at,
                route,
                message: *message,
                receipts: Dispositions::new(Vec::new()),
            },
        );
        Ok(())
    }

    fn take(&mut self, cancellation: &SessionCancellation, mode: participants::DrainMode) -> Taken {
        let Some(turn) = self.active.iter_mut().find(|turn| turn.owns(cancellation)) else {
            return Taken::Sealed(Seal::Stopped);
        };
        if !turn.cancellation.running() {
            return Taken::Sealed(Seal::Stopped);
        }
        self.line.retain_mut(|part| {
            let withdrawn = match part.plan.voice {
                Voice::Mail => false,
                Voice::Said(_) | Voice::Result | Voice::Fact => part.message.message_id.withdrawn(),
            };
            if withdrawn {
                part.receipts.stopped();
            }
            !withdrawn
        });
        let selected: Vec<_> = turn
            .selections(&self.line, tokio::time::Instant::now())
            .collect();
        if mode.seals()
            && !self.line.iter().zip(&selected).any(|(part, selection)| {
                *selection == Selection::Take
                    && part.plan.starts().is_some()
                    && part.plan.voice != Voice::Fact
            })
        {
            return Taken::Sealed(if cancellation.complete() {
                Seal::Sealed { leftover: 0 }
            } else {
                Seal::Stopped
            });
        }
        turn.cancellation.rearm_model();
        let hears = turn.hears_all(self.line.iter().zip(&selected));
        turn.rest = overheard::Rest::Taken;
        let mut taken = Vec::new();
        let mut rides_with_heard = false;
        for (mut entry, choice) in std::mem::take(&mut self.line).into_iter().zip(selected) {
            if entry.scope != JoinScope::WithPost {
                rides_with_heard = false;
            }
            if choice != Selection::Take {
                if rides_with_heard && let Some(Queued::Untagged(line)) = taken.last_mut() {
                    line.entry.message.absorb(entry.message);
                } else if hears
                    && turn.overhears(&entry)
                    && let Some(by) = turn.introduction(&entry)
                {
                    rides_with_heard = true;
                    taken.push(Queued::Untagged(Box::new(overheard::Line { entry, by })));
                } else {
                    self.line.push_back(entry);
                }
                continue;
            }
            let deliveries = std::mem::take(&mut entry.receipts.deliveries);
            entry.receipts.finish(MessageOutcome::Steered);
            if entry.plan.post() {
                turn.remember(&entry.message);
                turn.bid = turn.bid.max(entry.bid);
            }
            taken.push(entry.plan.take(entry.message, deliveries));
        }
        Taken::Steers(taken)
    }
}

fn independent(route: &BoundRoute, message: &InboundMessage) -> bool {
    message.is_slack_group_dm()
        && route
            .memory
            .window()
            .is_some_and(|window| window.level == MemoryLevel::Thread)
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Attendance {
    Person,
    Followed,
    Undecided,
    Unattended,
}

impl Attendance {
    const fn of(message: &InboundMessage) -> Self {
        match message.message_id {
            MessageId::Native(_) | MessageId::QuestionAnswer(_) => Self::Person,
            MessageId::Github(_)
            | MessageId::Wake { .. }
            | MessageId::Job { .. }
            | MessageId::Subagent { .. } => Self::Unattended,
            MessageId::Follow(..) => Self::Followed,
            MessageId::Untagged(_) => Self::Undecided,
            MessageId::Resumed(ref resumed) => resumed.attendance(),
        }
    }
}

// The order matters: a turn keeps the greatest of its requests' bids, so after a stop only a later
// tag gives it back the right to start a follow.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Bid {
    Nothing,
    Request(BidTime),
    Stopped,
    Tag(BidTime),
}

impl Bid {
    fn of(message: &InboundMessage, stop: Option<crate::follow::LeaveCause>) -> Self {
        if message.transport_kind != ChatTransportKind::Slack {
            return Self::Nothing;
        }
        match &message.message_id {
            MessageId::Native(_) | MessageId::QuestionAnswer(_)
                if stop.is_some()
                    || message
                        .tracking
                        .line()
                        .is_some_and(|line| line.follow_stopped()) =>
            {
                Self::Stopped
            }
            MessageId::Native(_)
                if message.addressed == Some(true) && message.trigger_instructions.is_none() =>
            {
                Self::Tag(BidTime::Live(message.received_at))
            }
            MessageId::Native(_) | MessageId::QuestionAnswer(_) => {
                Self::Request(BidTime::Live(message.received_at))
            }
            MessageId::Resumed(resumed) => resumed.bid,
            MessageId::Github(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Wake { .. }
            | MessageId::Job { .. }
            | MessageId::Subagent { .. } => Self::Nothing,
        }
    }

    fn stop(&mut self, (received, stopped): (tokio::time::Instant, SystemTime)) -> bool {
        match *self {
            Self::Tag(asked) | Self::Request(asked)
                if asked.covered_by(received, Some(stopped)) =>
            {
                *self = Self::Stopped;
                true
            }
            Self::Tag(_) | Self::Request(_) | Self::Stopped | Self::Nothing => false,
        }
    }
}

struct Running {
    place: Option<Permit>,
    route: Box<BoundRoute>,
    attendance: Attendance,
    bid: Bid,
    participation: TurnParticipation,
    native_conversation: Conversation,
    request: String,
    lead: RunsAs,
    company: Company,
    cancellation: SessionCancellation,
    aborts: u8,
    asked_at: BidTime,
    admitted_at: tokio::time::Instant,
    mapping: participants::Mapping,
    joined: BTreeSet<Subject>,
    refused: BTreeSet<Subject>,
    follow: String,
    rest: overheard::Rest,
    introductions: Option<BTreeMap<Subject, overheard::Introduction>>,
    turn: VecDeque<TurnId>,
    reader: Option<mail::Reader>,
}

struct TurnId {
    id: String,
    subject: dekopon_core::Subject,
}

pub(crate) enum Queued {
    Request(InboundMessage),
    Notice(InboundMessage, Vec<crate::wake::DeliveryTicket>),
    Enrichment(InboundMessage, Subject),
    Speech(InboundMessage),
    Untagged(Box<overheard::Line>),
    Mail,
}

#[cfg(test)]
impl Queued {
    pub(crate) fn message(&self) -> &InboundMessage {
        match self {
            Self::Request(message)
            | Self::Notice(message, _)
            | Self::Enrichment(message, _)
            | Self::Speech(message) => message,
            Self::Untagged(line) => &line.entry.message,
            Self::Mail => panic!("a mail notice is written when it is shown"),
        }
    }
}

fn turn_ids(message: &InboundMessage) -> VecDeque<TurnId> {
    message
        .message_id
        .native_id()
        .into_iter()
        .map(|id| TurnId {
            id: id.to_owned(),
            subject: message.subject.name().clone(),
        })
        .collect()
}

pub(crate) fn session_conversation(
    conversation: &Conversation,
    history_id: Option<&str>,
) -> SessionConversation {
    SessionConversation {
        history_id: history_id.map(Arc::from),
        kind: conversation.kind.as_str(),
        container: conversation.container.clone(),
        id: conversation.id.clone(),
        thread: conversation.thread.clone(),
    }
}

impl Running {
    fn owns(&self, cancellation: &SessionCancellation) -> bool {
        Arc::ptr_eq(&self.cancellation.state, &cancellation.state)
    }

    fn matches(&self, message: &InboundMessage) -> bool {
        same_conversation(&self.native_conversation, &message.conversation)
    }

    fn remember(&mut self, message: &InboundMessage) {
        self.turn.extend(turn_ids(message));
        while self.turn.len() > MAILBOX_CAPACITY {
            self.turn.pop_front();
        }
    }

    fn has(&self, who: &RunsAs) -> bool {
        self.lead == *who || (self.may_join(who) && self.joined.contains(&who.person))
    }

    fn may_join(&self, who: &RunsAs) -> bool {
        self.mapping == participants::Mapping::Mapped
            && self.participation == TurnParticipation::Ordinary
            && self.lead.agent == who.agent
            && self.lead.cause == Cause::Asked
            && who.cause == Cause::Asked
    }

    fn selections<'a>(
        &'a self,
        line: impl IntoIterator<Item = &'a FollowUp>,
        now: tokio::time::Instant,
    ) -> impl Iterator<Item = Selection> {
        let mut held = false;
        let mut held_untagged = false;
        let mut with_post = false;
        line.into_iter().map(move |part| {
            if part.scope == JoinScope::WithPost {
                return if with_post {
                    Selection::Take
                } else {
                    Selection::Wait
                };
            }
            with_post = false;
            if part.undecided() || part.message.tracking.waits_for_catchup() {
                return Selection::Wait;
            }
            let native = self.matches(&part.message);
            let separate = independent(&self.route, &part.message);
            if !native && separate && independent(&part.route, &part.message) {
                return Selection::Wait;
            }
            let compatible = native
                && separate == independent(&part.route, &part.message)
                && self.route.path == part.route.path
                && self.participation == TurnParticipation::of(&part.message);
            let post = part.plan.post();
            let untagged = part.untagged();
            let behind = post && (held || (untagged && held_untagged));
            let early = untagged && (!self.hears_untagged() || part.waits_for_quiet(now));
            let choice = match &part.plan.lands {
                Lands::Rides if native => Selection::Take,
                Lands::RidesWith(who) if native && self.has(who) => Selection::Take,
                Lands::Interrupt(who) | Lands::NextStep(who)
                    if compatible && self.company.accepts(&part.plan) && !behind && !early =>
                {
                    if self.lead == *who
                        || (part.scope == JoinScope::CurrentTurn
                            && !part.plan.needs_its_lead()
                            && self.has(who))
                    {
                        Selection::Take
                    } else if post
                        && part.scope == JoinScope::CurrentTurn
                        && self.may_join(who)
                        && !self.refused.contains(&who.person)
                    {
                        Selection::Ask
                    } else {
                        Selection::Wait
                    }
                }
                Lands::Interrupt(_)
                | Lands::NextStep(_)
                | Lands::NextTurn(_)
                | Lands::OwnTurn(_)
                | Lands::Rides
                | Lands::RidesWith(_) => Selection::Wait,
            };
            with_post = post && choice == Selection::Take;
            let waits = post && choice != Selection::Take;
            held |= waits && !untagged;
            held_untagged |= waits && untagged;
            choice
        })
    }

    fn stop(&mut self, via: CancelVia, outcome: &mut StopOutcome) -> CancelOutcome {
        self.cancellation.cancel_with(StopBy::Owner(via), |status| {
            status
                .retiring
                .get_or_insert_with(|| outcome.retiring.clone());
            if via == CancelVia::MainBox {
                let answer = outcome
                    .cancelled
                    .entry(self.native_conversation.key())
                    .or_insert_with(|| StoppedAnswer {
                        request: std::mem::take(&mut self.request),
                        children: StoppedChildren::default(),
                    });
                answer
                    .children
                    .stop(status.children.iter().filter_map(Weak::upgrade));
            }
        })
    }

    fn new(
        route: &BoundRoute,
        message: &InboundMessage,
        plan: &Plan,
        bid: Bid,
        (admitted_at, place): (tokio::time::Instant, Permit),
    ) -> Option<Self> {
        let lead = plan.starts()?.clone();
        let company = if message.comment.is_some() || message.message_id.writer().is_some() {
            Company::Alone
        } else {
            match plan.lands {
                Lands::OwnTurn(_) => match message.message_id.subscription_turn() {
                    Some((_, turn)) => Company::Watch(turn.clone()),
                    None => Company::Alone,
                },
                Lands::Interrupt(_) | Lands::NextStep(_) | Lands::NextTurn(_) => match plan.voice {
                    Voice::Result => Company::Results,
                    Voice::Said(_) | Voice::Fact | Voice::Mail => Company::Open,
                },
                Lands::RidesWith(_) | Lands::Rides => return None,
            }
        };
        Some(Self {
            place: Some(place),
            route: Box::new(route.clone()),
            attendance: Attendance::of(message),
            bid,
            lead,
            company,
            native_conversation: message.conversation.clone(),
            request: request_name(message),
            cancellation: SessionCancellation::new(),
            aborts: 0,
            asked_at: message.asked_at(),
            admitted_at,
            mapping: participants::Mapping::for_turn(message),
            participation: TurnParticipation::of(message),
            joined: BTreeSet::new(),
            refused: BTreeSet::new(),
            follow: route.follow_key(&message.conversation),
            rest: overheard::Rest::Waiting,
            introductions: slack_history::needs_introductions(route, message).then(BTreeMap::new),
            turn: turn_ids(message),
            reader: None,
        })
    }
}

enum Company {
    Open,
    Watch(crate::wake::WakeTurn),
    Results,
    Alone,
}

impl Company {
    fn accepts(&self, plan: &Plan) -> bool {
        match self {
            Self::Open => true,
            Self::Watch(turn) => turn.admitted() && plan.post(),
            Self::Results => plan.voice == Voice::Result,
            Self::Alone => false,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum JoinScope {
    WithPost,
    CurrentTurn,
    Owner,
}

pub(crate) struct FollowUp {
    bid: Bid,
    admitted_at: tokio::time::Instant,
    due: tokio::time::Instant,
    plan: Plan,
    scope: JoinScope,
    pub route: BoundRoute,
    pub message: InboundMessage,
    pub receipts: Dispositions,
}

impl FollowUp {
    fn asker(&self) -> Option<&Subject> {
        self.plan.asks_for().or_else(|| {
            (self.plan.starts().is_some() && Attendance::of(&self.message) == Attendance::Person)
                .then(|| self.message.subject.name())
        })
    }

    fn refused(self) -> (InboundMessage, Dispositions) {
        (self.message, self.receipts)
    }

    pub(crate) async fn stopped(self, driver: Arc<dyn ChatDriver>) {
        let text = STOPPED_REPLY;
        let outcome = if answer(&driver, &self.message, text).await {
            reply_delivered(MessageOutcome::Cancelled);
            MessageOutcome::Cancelled
        } else {
            MessageOutcome::ReplyFailed
        };
        self.message.tracking.finished(TurnEnd {
            stopped_by: Some(CancelSource::Operator),
            ..outcome.into()
        });
        self.receipts.finish(outcome);
    }
}

pub(crate) enum Admit {
    Admitted(SessionAdmission, InboundMessage, Dispositions),
    Steered,
    Queued,
    Waiting(Waiting),
    Full(InboundMessage, Dispositions),
    Saturated(InboundMessage, Dispositions),
}

pub(crate) enum Taken {
    Steers(Vec<Queued>),
    Sealed(Seal),
}

pub(crate) struct StoppedAnswer {
    pub(crate) request: String,
    pub(crate) children: StoppedChildren,
}

pub(crate) struct StopOutcome {
    pub running: CancelOutcome,
    retiring: watch::Receiver<()>,
    pub cancelled: BTreeMap<String, StoppedAnswer>,
    pub dropped: Vec<FollowUp>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MessageOutcome {
    Answered,
    Declined,
    Refused,
    Failed,
    ReplyFailed,
    Cancelled,
    Unauthorized,
    FollowInactive,
    Steered,
    Queued,
    Busy,
    RouteLost,
    Unrouted,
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
            Self::Unauthorized => "unauthorized",
            Self::FollowInactive => "follow-inactive",
            Self::Steered => "steered",
            Self::Queued => "queued",
            Self::Busy => "busy",
            Self::RouteLost => "route-lost",
            Self::Unrouted => "unrouted",
        }
    }

    const fn is_answer(self) -> bool {
        match self {
            Self::Answered => true,
            Self::Declined
            | Self::Refused
            | Self::Failed
            | Self::ReplyFailed
            | Self::Cancelled
            | Self::Unauthorized
            | Self::FollowInactive
            | Self::Steered
            | Self::Queued
            | Self::Busy
            | Self::RouteLost
            | Self::Unrouted => false,
        }
    }

    const fn is_error(self) -> bool {
        match self {
            Self::Failed | Self::ReplyFailed => true,
            Self::Answered
            | Self::Declined
            | Self::Refused
            | Self::Cancelled
            | Self::Unauthorized
            | Self::FollowInactive
            | Self::Steered
            | Self::Queued
            | Self::Busy
            | Self::RouteLost
            | Self::Unrouted => false,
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
        | MessageId::QuestionAnswer(_)
        | MessageId::Follow(..)
        | MessageId::Untagged(_)
        | MessageId::Wake { .. }
        | MessageId::Subagent { .. }
        | MessageId::Job { .. } => None,
        MessageId::Resumed(resumed) => resumed.origin.batch().map(|batch| batch.deliveries()),
    };
    let emit = || {
        tracing::info!(
            name: "gateway.admission",
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.admission", outcome, busy.cause = cause,
              transport = %message.transport, conversation.id = %message.conversation.key(),
              queue.depth = depth,
              admission.trigger = message.message_id.wake_origin().and_then(crate::wake::WakeOrigin::admission_trigger).or_else(|| if crate::wake::space_wake(message) { Some("space-wake") } else { message.trigger_instructions.as_ref().map(crate::transport::slack::SlackTrigger::label) }) },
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
            stranger_reply: Arc::new(Mutex::new("session.stranger_reply", None)),
            last_turn: Arc::new(Mutex::new("session.last_turn", None)),
            permits: Arc::new(Semaphore::refusing("session.permits", max_concurrent)),
            refusals: Arc::new(Semaphore::refusing("session.refusals", MAX_REFUSALS)),
            in_flight: Arc::new(Mutex::new("session.in_flight", Floor::default())),
        }
    }

    pub(crate) fn activity(&self) -> Activity {
        let running = self
            .in_flight
            .lock()
            .holders
            .values()
            .map(|holder| match holder {
                Holder::Session(mailbox) => mailbox.active.len(),
                Holder::Probe => 0,
            })
            .sum();
        Activity {
            running,
            last_ended: *self.last_turn.lock(),
        }
    }

    #[cfg(test)]
    pub(crate) fn max_concurrent(&self) -> usize {
        self.permits.capacity()
    }

    pub(crate) fn resize(&self, max_concurrent: usize) {
        let mut floor = self.in_flight.lock();
        self.permits.resize(max_concurrent);
        let Floor { holders, line } = &mut *floor;
        line.serve(holders, &self.permits);
    }

    pub(crate) fn ready_after_catchup(
        &self,
        transport: &str,
        chat: &crate::transport::marks::ChatKey,
    ) -> Vec<AdmissionKey> {
        let mut floor = self.in_flight.lock();
        let Floor { holders, line } = &mut *floor;
        line.serve(holders, &self.permits);
        holders
            .iter()
            .filter_map(|(key, holder)| match holder {
                Holder::Session(mailbox)
                    if key.0 == transport
                        && mailbox.line.iter().any(|entry| {
                            entry
                                .message
                                .tracking
                                .line()
                                .is_some_and(|line| line.in_chat(chat))
                        }) =>
                {
                    Some(key.clone())
                }
                Holder::Session(_) | Holder::Probe => None,
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn has_session(&self, message: &InboundMessage) -> bool {
        match self.in_flight.lock().holders.get(&admission_key(message)) {
            Some(Holder::Session(_)) => true,
            Some(Holder::Probe) | None => false,
        }
    }

    #[cfg(test)]
    pub(crate) fn admit(
        &self,
        route: &BoundRoute,
        message: InboundMessage,
        receipts: Dispositions,
    ) -> Admit {
        self.admit_due(route, message, receipts, Due::AtOnce)
    }

    #[cfg(test)]
    pub(crate) fn admit_due(
        &self,
        route: &BoundRoute,
        message: InboundMessage,
        receipts: Dispositions,
        due: Due,
    ) -> Admit {
        let bid = Bid::of(&message, None);
        self.admit_in(
            &mut self.in_flight.lock(),
            route,
            (message, bid),
            receipts,
            due,
        )
    }

    fn admit_request(
        &self,
        route: &BoundRoute,
        mut message: InboundMessage,
        receipts: Dispositions,
        stop: Option<crate::follow::LeaveCause>,
        follow: Option<&crate::follow::FollowTable>,
    ) -> Admit {
        let bid = Bid::of(&message, stop);
        let mut floor = self.in_flight.lock();
        join_followed_room(follow, route, &mut message);
        self.admit_in(&mut floor, route, (message, bid), receipts, Due::AtOnce)
    }

    fn admit_in(
        &self,
        floor: &mut Floor,
        route: &BoundRoute,
        (mut message, bid): (InboundMessage, Bid),
        receipts: Dispositions,
        due: Due,
    ) -> Admit {
        let admitted_at = tokio::time::Instant::now();
        let key = admission_key(&message);
        let Floor { holders, line } = &mut *floor;
        let holder = holders
            .entry(key.clone())
            .or_insert_with(|| Holder::Session(Mailbox::default()));
        let Holder::Session(mailbox) = holder else {
            record_admission(&message, MessageOutcome::Busy.label(), 0, Some("saturated"));
            return Admit::Saturated(message, receipts);
        };
        if names_requests(message.transport_kind, message.conversation.kind)
            && message.request_name.is_none()
        {
            message.request_name = Some(request_name(&message));
        }
        let plan = Plan::request(route, &mut message);
        let refusable = refused_when_full(&message);
        let takes_place = takes_a_waiting_place(&message) && !refusable;
        let blocked = mailbox.blocks(route, &message);
        let joins = line.holds(&key, &message);
        let offered_again = !receipts.deliveries.is_empty();
        let untagged = Attendance::of(&message) == Attendance::Followed;
        let deferring = message.tracking.waits_for_catchup();
        let quiet_batch = matches!(due, Due::Catchup);
        let due = match due {
            Due::AtOnce | Due::Catchup => admitted_at,
            Due::WhenQuiet => mailbox.quiet_until(&message.conversation, admitted_at),
        };
        let place = if deferring
            || quiet_batch
            || due > admitted_at
            || blocked
            || line.excludes(&key, route, &message)
            || mailbox.waiting(&message) != 0
            || (untagged && mailbox.untagged_in(&message.conversation).next().is_some())
        {
            None
        } else {
            self.permits.try_acquire().ok()
        };
        let Some(place) = place else {
            let behind = blocked && !(takes_place && mailbox.saving(route, &message));
            let entry = FollowUp {
                scope: JoinScope::CurrentTurn,
                bid,
                plan,
                route: route.clone(),
                message,
                receipts,
                admitted_at,
                due,
            };
            if deferring || untagged {
                line.changed.notify_one();
                return mailbox.enqueue(entry);
            }
            let beside_a_turn = !takes_place && !mailbox.active.is_empty();
            let queues = if joins && refusable {
                behind
            } else {
                behind || (joins && !offered_again) || beside_a_turn
            };
            if queues {
                return mailbox.enqueue(entry);
            }
            if takes_place {
                match self.wait_in(line, &key, &entry) {
                    Ok(waiting) => {
                        mailbox.line.push_back(entry);
                        line.serve(holders, &self.permits);
                        return Admit::Waiting(waiting);
                    }
                    Err(why) => record_wait(why.label(), admitted_at),
                }
            }
            line.tidy(holders, &key);
            record_admission(
                &entry.message,
                MessageOutcome::Busy.label(),
                0,
                Some("saturated"),
            );
            return Admit::Saturated(entry.message, entry.receipts);
        };
        let Some(running) = Running::new(route, &message, &plan, bid, (admitted_at, place)) else {
            message.unheld();
            receipts.finish(MessageOutcome::Refused);
            line.tidy(holders, &key);
            return Admit::Queued;
        };
        plan.open(&mut message);
        let admission = self.start(mailbox, key, admitted_at, running);
        Admit::Admitted(admission, message, receipts)
    }

    fn start(
        &self,
        mailbox: &mut Mailbox,
        key: AdmissionKey,
        admitted_at: tokio::time::Instant,
        running: Running,
    ) -> SessionAdmission {
        let cancellation = running.cancellation.clone();
        mailbox.active.push(running);
        SessionAdmission {
            admitted_at,
            lease: Lease {
                key,
                gate: self.clone(),
                cancellation,
            },
        }
    }

    pub(crate) fn admit_probe(&self, key: AdmissionKey) -> Option<ProbeAdmission> {
        let mut floor = self.in_flight.lock();
        if floor.holders.contains_key(&key) {
            return None;
        }
        let place = self.permits.try_acquire().ok()?;
        floor.holders.insert(key.clone(), Holder::Probe);
        Some(ProbeAdmission {
            place: Some(place),
            key,
            gate: self.clone(),
        })
    }

    #[cfg(test)]
    pub(crate) fn turn_ids_for_test(&self, key: &AdmissionKey) -> Vec<String> {
        match self.in_flight.lock().holders.get(key) {
            Some(Holder::Session(mailbox)) => mailbox
                .active
                .iter()
                .flat_map(|running| &running.turn)
                .map(|turn| turn.id.clone())
                .collect(),
            Some(Holder::Probe) | None => Vec::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn cancel_for_test(&self, key: &AdmissionKey, source: CancelSource) -> bool {
        match self.in_flight.lock().holders.get(key) {
            Some(Holder::Session(mailbox)) => mailbox
                .active
                .iter()
                .any(|running| running.cancellation.cancel(source)),
            Some(Holder::Probe) | None => false,
        }
    }

    #[cfg(test)]
    pub(crate) fn helper_turn_for_test(&self, message: &InboundMessage) -> HelperTurn {
        match self.in_flight.lock().holders.get(&admission_key(message)) {
            Some(Holder::Session(mailbox)) => mailbox.active[0]
                .cancellation
                .helper_turn("test", Weak::new()),
            Some(Holder::Probe) | None => panic!("a running turn"),
        }
    }

    #[cfg(test)]
    pub(crate) fn completing_for_test(&self, message: &InboundMessage) -> bool {
        match self.in_flight.lock().holders.get(&admission_key(message)) {
            Some(Holder::Session(mailbox)) => mailbox.active.iter().any(|turn| {
                matches!(
                    turn.cancellation.state.lock().phase,
                    SessionState::Completing(_)
                )
            }),
            Some(Holder::Probe) | None => false,
        }
    }

    #[cfg(test)]
    pub(crate) fn has_waiting(&self, message: &InboundMessage) -> bool {
        matches!(self.in_flight.lock().holders.get(&admission_key(message)), Some(Holder::Session(mailbox)) if mailbox.waiting(message) > 0)
    }

    #[cfg(test)]
    pub(crate) fn waiting_reports(
        &self,
        message: &InboundMessage,
    ) -> BTreeMap<dekopon_process::JobId, CancelSignal> {
        let floor = self.in_flight.lock();
        let mut reports = BTreeMap::new();
        if let Some(Holder::Session(mailbox)) = floor.holders.get(&admission_key(message)) {
            for entry in mailbox.requests() {
                if same_conversation(&entry.message.conversation, &message.conversation)
                    && let MessageId::Job { id, withdrawn, .. } = &entry.message.message_id
                {
                    assert!(
                        reports.insert(*id, withdrawn.clone()).is_none(),
                        "duplicate report for job {id}"
                    );
                }
            }
        }
        reports
    }

    #[cfg(test)]
    pub(crate) fn untagged_for_test(&self) -> usize {
        self.in_flight.lock().followed().count()
    }

    #[cfg(test)]
    pub(crate) fn waits_in_line(&self, message: &InboundMessage) -> bool {
        self.in_flight
            .lock()
            .line
            .holds(&admission_key(message), message)
    }

    #[cfg(test)]
    pub(crate) fn take_steers(&self, key: &AdmissionKey) -> Vec<Queued> {
        let cancellation = match self.in_flight.lock().holders.get(key) {
            Some(Holder::Session(mailbox)) => {
                mailbox.active.first().map(|turn| turn.cancellation.clone())
            }
            Some(Holder::Probe) | None => None,
        };
        let taken = cancellation.map(|token| self.take(key, &token, participants::DrainMode::Take));
        match taken {
            Some(Taken::Steers(parts)) => parts,
            Some(Taken::Sealed(_)) | None => Vec::new(),
        }
    }

    #[cfg(test)]
    fn take(
        &self,
        key: &AdmissionKey,
        cancellation: &SessionCancellation,
        mode: participants::DrainMode,
    ) -> Taken {
        match self.in_flight.lock().holders.get_mut(key) {
            Some(Holder::Session(mailbox)) => mailbox.take(cancellation, mode),
            Some(Holder::Probe) | None => Taken::Sealed(Seal::Stopped),
        }
    }

    #[cfg(test)]
    pub(crate) fn seal_or_take(
        &self,
        key: &AdmissionKey,
        cancellation: &SessionCancellation,
    ) -> Taken {
        self.take(key, cancellation, participants::DrainMode::SealOrTake)
    }

    pub(crate) fn hold_interrupts(&self, key: &AdmissionKey, cancellation: &SessionCancellation) {
        if let Some(Holder::Session(mailbox)) = self.in_flight.lock().holders.get_mut(key)
            && let Some(running) = mailbox
                .active
                .iter_mut()
                .find(|running| running.owns(cancellation))
        {
            running.aborts = MAX_INTERRUPTS;
            running.cancellation.rearm_model();
        }
    }

    pub(crate) fn seal(&self, key: &AdmissionKey, cancellation: &SessionCancellation) -> Seal {
        seal_locked(&self.in_flight.lock().holders, key, cancellation)
    }

    #[cfg(test)]
    pub(crate) fn cancel(&self, request: &CancelRequest) -> StopOutcome {
        self.cancel_owner_work(
            request,
            crate::transport::OwnerStop::All,
            &watch::Sender::new(()),
        )
    }

    pub(crate) fn stop_for_shutdown(&self) -> Vec<FollowUp> {
        let mut stopped = Vec::new();
        for holder in self.in_flight.lock().holders.values_mut() {
            let Holder::Session(mailbox) = holder else {
                continue;
            };
            for running in &mailbox.active {
                running.cancellation.cancel(CancelSource::Restart);
            }
            let mut ended = false;
            for mut queued in std::mem::take(&mut mailbox.line) {
                if queued.scope == JoinScope::WithPost {
                    if ended {
                        queued.message.unheld();
                    } else {
                        mailbox.line.push_back(queued);
                    }
                    continue;
                }
                if queued.message.message_id.resumed().is_some()
                    || queued.message.tracking.leave_for_readback()
                {
                    ended = true;
                    queued.receipts.stopped();
                    continue;
                }
                let attendance = queued
                    .plan
                    .starts()
                    .map_or(Attendance::Unattended, |_| Attendance::of(&queued.message));
                match attendance {
                    Attendance::Person => {
                        ended = true;
                        stopped.push(queued);
                    }
                    Attendance::Followed | Attendance::Undecided => {
                        ended = true;
                        queued.message.tracking.finished(TurnEnd {
                            stopped_by: Some(CancelSource::Operator),
                            ..MessageOutcome::Cancelled.into()
                        });
                        queued.receipts.stopped();
                    }
                    Attendance::Unattended => {
                        ended = false;
                        mailbox.line.push_back(queued);
                    }
                }
            }
        }
        stopped
    }

    pub(crate) fn lapse_invitation(&self, key: &str, invitation: u64) {
        let mut floor = self.in_flight.lock();
        floor.end_follow(key, invitation);
        floor.sweep();
    }

    #[cfg(test)]
    pub(crate) fn cancel_invitation(&self, key: &str, invitation: u64, stop: &CancelRequest) {
        self.stop_invitation(key, invitation, stop, &watch::Sender::new(()));
    }

    fn stop_invitation(
        &self,
        key: &str,
        invitation: u64,
        stop: &CancelRequest,
        saving: &watch::Sender<()>,
    ) {
        let mut floor = self.in_flight.lock();
        floor.end_follow(key, invitation);
        for holder in floor.holders.values_mut() {
            let Holder::Session(mailbox) = holder else {
                continue;
            };
            for running in &mailbox.active {
                if running.lead.cause.invitation() != Some((key, invitation)) {
                    continue;
                }
                let by = if stop.is_from(&running.lead.person, &running.native_conversation) {
                    StopBy::Owner(stop.via)
                } else {
                    StopBy::Other(CancelSource::User { via: stop.via })
                };
                let stopped = running.cancellation.cancel_with(by, |status| {
                    status.retiring = Some(saving.subscribe());
                });
                if stopped == CancelOutcome::Cancelled {
                    tracing::info!(name: "gateway.follow", { audit.event = "gateway.follow", operation = "turn-stopped", stopper = %stop.subject, turn.owner = %running.lead.person, invitation }, "gateway.follow");
                }
            }
        }
        floor.sweep();
    }

    pub(crate) fn cancel_owner_work(
        &self,
        request: &CancelRequest,
        scope: crate::transport::OwnerStop,
        saving: &watch::Sender<()>,
    ) -> StopOutcome {
        let mut outcome = StopOutcome {
            running: CancelOutcome::NoSession,
            retiring: saving.subscribe(),
            cancelled: BTreeMap::new(),
            dropped: Vec::new(),
        };
        let mut floor = self.in_flight.lock();
        let mut stopped = Vec::new();
        for (key, holder) in &mut floor.holders {
            match holder {
                Holder::Session(mailbox) if key.0 == request.transport => {
                    let before = outcome.dropped.len();
                    mailbox.stop_native(request, scope, &mut outcome);
                    if outcome.dropped.len() > before {
                        stopped.push(key.clone());
                    }
                }
                Holder::Session(_) | Holder::Probe => {}
            }
        }
        for key in &stopped {
            Self::leave_stopped(&mut floor, key);
        }
        floor.sweep();
        outcome
    }
}

enum Stop<'a> {
    Person {
        request: &'a CancelRequest,
        scope: crate::transport::OwnerStop,
    },
    Follow {
        key: &'a str,
        invitation: u64,
    },
}

impl Stop<'_> {
    fn takes(&self, entry: &FollowUp) -> bool {
        match *self {
            Self::Person { .. } if entry.undecided() => false,
            Self::Person { request, scope } => {
                use crate::transport::OwnerStop;
                let reaches = match scope {
                    OwnerStop::DiscordThrough { id, .. }
                        if entry.message.message_id.resumed().is_some() =>
                    {
                        entry.message.discord_id().is_some_and(|asked| asked < id)
                    }
                    OwnerStop::All => true,
                    // A typed stop ends the follow, and the lines that waited because of it go then.
                    OwnerStop::Through(_)
                    | OwnerStop::DiscordThrough { .. }
                    | OwnerStop::Message { .. } => {
                        !entry.untagged()
                            && scope.includes_turn(entry.message.asked_at(), entry.plan.following())
                    }
                };
                reaches
                    && entry
                        .asker()
                        .is_some_and(|by| request.is_from(by, &entry.message.conversation))
            }
            Self::Follow { key, invitation } => {
                entry.untagged()
                    && entry
                        .plan
                        .starts()
                        .is_some_and(|who| who.cause.invitation() == Some((key, invitation)))
            }
        }
    }
}

impl Mailbox {
    fn withdraw(&mut self, mut takes: impl FnMut(usize, &FollowUp) -> bool) -> Vec<FollowUp> {
        let mut withdrawn = Vec::new();
        let mut goes = false;
        for (index, entry) in std::mem::take(&mut self.line).into_iter().enumerate() {
            if entry.scope != JoinScope::WithPost {
                goes = takes(index, &entry);
            }
            if goes {
                withdrawn.push(entry);
            } else {
                self.line.push_back(entry);
            }
        }
        withdrawn
    }

    fn stop_native(
        &mut self,
        request: &CancelRequest,
        scope: crate::transport::OwnerStop,
        outcome: &mut StopOutcome,
    ) {
        for running in &mut self.active {
            let own_root = scope
                .includes_turn(running.asked_at, running.lead.cause.invitation().is_some())
                && request.place.is(&running.native_conversation);
            if own_root {
                running
                    .turn
                    .retain(|turn| turn.subject.canonical() != request.subject);
            }
            let stopped = if !own_root {
                CancelOutcome::NoSession
            } else if running.lead.person.canonical() != request.subject {
                CancelOutcome::OtherSubject
            } else {
                let result = running.stop(request.via, outcome);
                if result == CancelOutcome::AlreadyCancelled
                    && request.via == CancelVia::NativeStop
                    && let crate::transport::OwnerStop::All = scope
                    && running.cancellation.source()
                        == Some(CancelSource::User { via: request.via })
                {
                    outcome.running = outcome.running.max(result);
                    return;
                }
                result
            };
            outcome.running = outcome.running.max(stopped);
        }
        for mut followup in self.withdraw(|_, entry| Stop::Person { request, scope }.takes(entry)) {
            followup.message.tracking.finished(TurnEnd {
                stopped_by: Some(CancelSource::User { via: request.via }),
                ..MessageOutcome::Cancelled.into()
            });
            if followup.plan.starts().is_none() {
                crate::collection::disposition(&followup.message.receive_span, "stopped");
            }
            followup.receipts.stopped();
            outcome.dropped.push(followup);
        }
    }
}

fn seal_locked(
    entries: &BTreeMap<AdmissionKey, Holder>,
    key: &AdmissionKey,
    cancellation: &SessionCancellation,
) -> Seal {
    if !cancellation.complete() {
        return Seal::Stopped;
    }
    let leftover = match entries.get(key) {
        Some(Holder::Session(mailbox)) => mailbox
            .active
            .iter()
            .find(|running| running.owns(cancellation))
            .map_or(0, |running| {
                running
                    .selections(&mailbox.line, tokio::time::Instant::now())
                    .filter(|choice| *choice == Selection::Take)
                    .count()
            }),
        Some(Holder::Probe) | None => 0,
    };
    Seal::Sealed { leftover }
}

impl SessionGate {
    pub fn refusal(&self) -> Option<Permit> {
        let permit = self.refusals.try_acquire().ok();
        if permit.is_none() {
            tracing::info!(
                name: "gateway.refusal.reply.skipped",
                reason = "refusals-full",
                "gateway.refusal.reply.skipped"
            );
        }
        permit
    }
}

fn job_reports<'a>(
    receipts: &'a Dispositions,
    cut_wake: Option<&'a crate::wake::store::CutWake>,
) -> impl Iterator<Item = &'a crate::wake::DeliveryTicket> {
    receipts
        .deliveries
        .iter()
        .chain(
            cut_wake
                .and_then(|wake| wake.jobs.as_ref())
                .map(|(_, ticket)| ticket),
        )
        .filter(|ticket| ticket.reports_jobs())
}

pub(crate) struct Serving {
    pub(crate) digest: String,
    pub(crate) calls: Option<TurnCalls>,
    pub(crate) routes: Arc<RoutingTable>,
}

pub(crate) struct SessionAdmission {
    admitted_at: tokio::time::Instant,
    lease: Lease,
}

struct Lease {
    key: AdmissionKey,
    gate: SessionGate,
    cancellation: SessionCancellation,
}

struct ResolvedFollowUp<T> {
    admission: SessionAdmission,
    followup: FollowUp,
    evidence: T,
}

impl SessionAdmission {
    pub(crate) fn cancellation(&self) -> SessionCancellation {
        self.lease.cancellation.clone()
    }

    #[cfg(test)]
    pub(crate) fn next_or_release(self) -> Option<(Self, FollowUp)> {
        self.next_or_release_resolving(|_, queued| Some(queued.clone()))
    }

    #[cfg(test)]
    pub(crate) fn next_or_release_resolving(
        self,
        resolve: impl Fn(&mut InboundMessage, &BoundRoute) -> Option<BoundRoute>,
    ) -> Option<(Self, FollowUp)> {
        let mut ready = self.next_or_release_with(
            &|message, queued| resolve(message, queued).map(|route| (route, ())),
            |_| false,
        );
        assert!(ready.len() <= 1, "expected a single successor");
        ready.pop().map(|next| match next {
            Next::Turn(resolved) => (resolved.admission, resolved.followup),
            Next::Wait(..) | Next::TurnedAway(..) => panic!("the turn kept its place"),
        })
    }

    fn next_or_release_with<T>(
        self,
        resolve: &impl Fn(&mut InboundMessage, &BoundRoute) -> Option<(BoundRoute, T)>,
        withheld: impl Fn(&InboundMessage) -> bool,
    ) -> Vec<Next<T>> {
        let gate = &self.lease.gate;
        let key = &self.lease.key;
        let mut floor = gate.in_flight.lock();
        let Some(Holder::Session(mailbox)) = floor.holders.get_mut(key) else {
            return Vec::new();
        };
        let Some(ended) = mailbox.remove(&self.lease.cancellation) else {
            return Vec::new();
        };
        let now = tokio::time::Instant::now();
        gate.start_ready(
            &mut floor,
            (key, now),
            (None, ended.place),
            resolve,
            withheld,
        )
    }
}

impl SessionGate {
    fn start_ready<T>(
        &self,
        floor: &mut Floor,
        (key, now): (&AdmissionKey, tokio::time::Instant),
        (seated, mut held): (Option<&places::Thread>, Option<Permit>),
        resolve: &impl Fn(&mut InboundMessage, &BoundRoute) -> Option<(BoundRoute, T)>,
        withheld: impl Fn(&InboundMessage) -> bool,
    ) -> Vec<Next<T>> {
        let Floor { holders, line } = floor;
        let mut ready = Vec::new();
        let Some(Holder::Session(mailbox)) = holders.get_mut(key) else {
            drop(held);
            line.serve(holders, &self.permits);
            return ready;
        };
        let mut index = 0;
        while let Some(queued) = mailbox.line.get_mut(index) {
            let elsewhere = match seated {
                Some(thread) => {
                    !thread.owns(&queued.message) || !takes_a_waiting_place(&queued.message)
                }
                None => line.holds(key, &queued.message),
            };
            if elsewhere
                || queued.untagged()
                || queued.plan.starts().is_none()
                || queued.message.tracking.waits_for_catchup()
            {
                index += 1;
                continue;
            }
            if withheld(&queued.message) {
                drop(mailbox.line.remove(index));
                continue;
            }
            if !mailbox.active.is_empty() && !queued.message.is_slack_group_dm() {
                break;
            }
            if mailbox
                .active
                .iter()
                .any(|running| running.matches(&queued.message))
            {
                index += 1;
                continue;
            }
            let resolved = if queued.message.message_id.withdrawn() {
                Err(MessageOutcome::Cancelled)
            } else {
                resolve(&mut queued.message, &queued.route)
                    .filter(|(route, _)| arrivals::resolves(queued, route))
                    .ok_or(MessageOutcome::RouteLost)
            };
            let (route, evidence) = match resolved {
                Ok(resolved) => resolved,
                Err(outcome) => {
                    if let Some(lost) = mailbox.line.remove(index) {
                        lost.finish(outcome);
                        while mailbox
                            .line
                            .get(index)
                            .is_some_and(|part| part.scope == JoinScope::WithPost)
                        {
                            if let Some(rider) = mailbox.line.remove(index) {
                                rider.message.unheld();
                            }
                        }
                    }
                    continue;
                }
            };
            if !mailbox.active.is_empty() && !independent(&route, &queued.message) {
                break;
            }
            let Some(place) = held.take().or_else(|| self.permits.try_acquire().ok()) else {
                let why = if takes_a_waiting_place(&queued.message) {
                    match self.wait_in(line, key, queued) {
                        Ok(waiting) => {
                            let span =
                                message_span(&queued.route, &queued.message, &queued.receipts);
                            ready.push(Next::Wait(waiting, span));
                            index += 1;
                            continue;
                        }
                        Err(why) => why,
                    }
                } else if mailbox.active.is_empty() {
                    Unserved::LineFull
                } else {
                    index += 1;
                    continue;
                };
                let span = message_span(&queued.route, &queued.message, &queued.receipts);
                let entries = if takes_a_waiting_place(&queued.message) {
                    span.span
                        .in_scope(|| record_wait(why.label(), queued.admitted_at));
                    let thread = places::Thread::of(key, &queued.route, &queued.message);
                    mailbox.take_thread(&thread)
                } else {
                    mailbox.line.remove(index).into_iter().collect()
                };
                ready.push(Next::TurnedAway(why, entries, span));
                continue;
            };
            ready.extend(self.seat(mailbox, (key, index), (route, evidence), place));
        }
        drop(held);
        line.serve(holders, &self.permits);
        let Some(Holder::Session(mailbox)) = holders.get_mut(key) else {
            return ready;
        };
        while let Some(index) = mailbox.next_untagged_lead(now, |queued| {
            line.excludes(key, &queued.route, &queued.message)
        }) && let Some(queued) = mailbox.line.get_mut(index)
        {
            let Some((route, evidence)) = resolve(&mut queued.message, &queued.route) else {
                for lost in mailbox.withdraw(|at, _| at == index) {
                    lost.finish(MessageOutcome::RouteLost);
                }
                continue;
            };
            let conversation = queued.message.conversation.clone();
            for line in mailbox.line.iter_mut().filter(|line| {
                line.untagged() && same_conversation(&line.message.conversation, &conversation)
            }) {
                line.route.clone_from(&route);
            }
            if mailbox
                .line
                .get(index)
                .is_none_or(|queued| mailbox.blocks(&route, &queued.message))
            {
                continue;
            }
            let Ok(place) = self.permits.try_acquire() else {
                break;
            };
            ready.extend(self.seat(mailbox, (key, index), (route, evidence), place));
        }
        line.tidy(holders, key);
        ready
    }

    fn seat<T>(
        &self,
        mailbox: &mut Mailbox,
        (key, index): (&AdmissionKey, usize),
        (route, evidence): (BoundRoute, T),
        place: Permit,
    ) -> Option<Next<T>> {
        let mut next = mailbox.line.remove(index)?;
        next.plan = Plan::request(&route, &mut next.message);
        let Some(running) = Running::new(
            &route,
            &next.message,
            &next.plan,
            next.bid,
            (next.admitted_at, place),
        ) else {
            next.message.unheld();
            return None;
        };
        for rider in mailbox
            .line
            .iter_mut()
            .skip(index)
            .take_while(|part| part.scope == JoinScope::WithPost)
        {
            rider.scope = JoinScope::CurrentTurn;
            rider.plan.lands = Lands::RidesWith(running.lead.clone());
        }
        next.plan.open(&mut next.message);
        next.route = route;
        let admission = self.start(mailbox, key.clone(), next.admitted_at, running);
        Some(Next::Turn(Box::new(ResolvedFollowUp {
            admission,
            followup: next,
            evidence,
        })))
    }
}

impl Mailbox {
    fn remove(&mut self, cancellation: &SessionCancellation) -> Option<Running> {
        let index = self
            .active
            .iter()
            .position(|running| running.owns(cancellation))?;
        let running = self.active.swap_remove(index);
        self.freed = Some(tokio::time::Instant::now());
        self.line.retain_mut(|entry| {
            if running.matches(&entry.message) && entry.scope != JoinScope::WithPost {
                if let Lands::RidesWith(_) = entry.plan.lands {
                    entry.message.unheld();
                    return false;
                }
                entry.scope = JoinScope::Owner;
            }
            true
        });
        Some(running)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut floor = self.gate.in_flight.lock();
        let Floor { holders, line } = &mut *floor;
        if let Some(Holder::Session(mailbox)) = holders.get_mut(&self.key)
            && let Some(ended) = mailbox.remove(&self.cancellation)
        {
            line.tidy(holders, &self.key);
            drop(ended);
            line.serve(holders, &self.gate.permits);
        }
    }
}

pub(crate) struct ProbeAdmission {
    place: Option<Permit>,
    key: AdmissionKey,
    gate: SessionGate,
}

impl Drop for ProbeAdmission {
    fn drop(&mut self) {
        let mut floor = self.gate.in_flight.lock();
        let Floor { holders, line } = &mut *floor;
        holders.remove(&self.key);
        drop(self.place.take());
        line.serve(holders, &self.gate.permits);
    }
}

#[derive(Clone, Copy, PartialEq)]
enum SessionState {
    Running,
    Streaming,
    Completing(Completion),
    Delivering,
    Cancelled(CancelSource),
}

#[derive(Clone, Copy, PartialEq)]
enum Completion {
    Sealed,
    Multipart,
    Stream,
    StreamStopRequested,
}

#[derive(Clone, Copy, PartialEq)]
enum StopBy {
    Other(CancelSource),
    Owner(CancelVia),
    Stream,
}

struct SessionStatus {
    retiring: Option<watch::Receiver<()>>,
    phase: SessionState,
    children: Vec<Weak<Subagent>>,
}

#[derive(Default)]
pub(crate) struct Foreground(Weak<Mutex<SessionStatus>>);

impl Foreground {
    pub(crate) fn attach(&self, child: &Arc<Subagent>) {
        if let Some(session) = self.0.upgrade() {
            let mut session = session.lock();
            match session.phase {
                SessionState::Cancelled(_) => {
                    child.stop();
                }
                SessionState::Running
                | SessionState::Streaming
                | SessionState::Completing(_)
                | SessionState::Delivering => {
                    session.children.push(Arc::downgrade(child));
                }
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct SessionCancellation {
    state: Arc<Mutex<SessionStatus>>,
    handle: CancelHandle,
    signal: CancelSignal,
    model: tokio::sync::watch::Sender<bool>,
    stream_jobs: Option<Arc<StreamJobs>>,
}

struct StreamJobs {
    jobs: Arc<crate::jobs::Jobs>,
    request: CancelRequest,
}

impl SessionCancellation {
    pub(crate) fn new() -> Self {
        let (handle, signal) = CancelSignal::pair();
        Self {
            state: Arc::new(Mutex::new(
                "session.state",
                SessionStatus {
                    retiring: None,
                    phase: SessionState::Running,
                    children: Vec::new(),
                },
            )),
            handle,
            signal,
            model: tokio::sync::watch::channel(false).0,
            stream_jobs: None,
        }
    }

    pub(crate) fn helper_turn(&self, memory: &str, file: Weak<TurnFile>) -> HelperTurn {
        HelperTurn::new(memory, Foreground(Arc::downgrade(&self.state)), file)
    }

    pub(crate) fn model_watch(&self) -> tokio::sync::watch::Receiver<bool> {
        self.model.subscribe()
    }

    pub(crate) fn interrupt_model(&self) {
        self.model.send_replace(true);
    }

    pub(crate) fn rearm_model(&self) {
        // Serialize with session cancellation so draining can never clear a stop.
        let state = self.state.lock();
        match state.phase {
            SessionState::Cancelled(_) => {}
            SessionState::Running
            | SessionState::Streaming
            | SessionState::Completing(_)
            | SessionState::Delivering => {
                self.model.send_replace(false);
            }
        }
    }

    pub(crate) fn running(&self) -> bool {
        match self.state.lock().phase {
            SessionState::Running | SessionState::Streaming => true,
            SessionState::Completing(_) | SessionState::Delivering | SessionState::Cancelled(_) => {
                false
            }
        }
    }

    #[must_use]
    pub(crate) fn complete(&self) -> bool {
        let mut state = self.state.lock();
        let completion = match state.phase {
            SessionState::Cancelled(_) => return false,
            SessionState::Running | SessionState::Delivering => Completion::Sealed,
            SessionState::Streaming => Completion::Stream,
            SessionState::Completing(_) => return true,
        };
        state.phase = SessionState::Completing(completion);
        true
    }

    pub(crate) fn stream_opened(&self) {
        let mut state = self.state.lock();
        match state.phase {
            SessionState::Running => state.phase = SessionState::Streaming,
            SessionState::Completing(Completion::Sealed) => {
                state.phase = SessionState::Completing(Completion::Stream)
            }
            SessionState::Streaming
            | SessionState::Completing(
                Completion::Multipart | Completion::Stream | Completion::StreamStopRequested,
            )
            | SessionState::Delivering
            | SessionState::Cancelled(_) => {}
        }
    }

    pub(crate) fn stream_closed(&self) {
        let mut state = self.state.lock();
        if state.phase == SessionState::Streaming {
            state.phase = SessionState::Running;
        }
    }

    pub(crate) fn start_multipart_delivery(&self) {
        let mut state = self.state.lock();
        if state.phase == SessionState::Completing(Completion::Sealed) {
            state.phase = SessionState::Completing(Completion::Multipart);
        }
    }

    pub(crate) fn start_delivery(&self) {
        let mut state = self.state.lock();
        if let SessionState::Completing(completion) = state.phase {
            if completion == Completion::StreamStopRequested {
                self.stop_locked(state, StopBy::Stream, |_| {});
            } else {
                state.phase = SessionState::Delivering;
            }
        }
    }

    pub(crate) fn finish_delivery(&self) {
        let mut state = self.state.lock();
        match state.phase {
            SessionState::Delivering | SessionState::Completing(_) => {
                state.phase = SessionState::Completing(Completion::Sealed);
            }
            SessionState::Running | SessionState::Streaming | SessionState::Cancelled(_) => {}
        }
    }

    pub(crate) fn cancel(&self, source: CancelSource) -> bool {
        self.cancel_as(StopBy::Other(source)) == CancelOutcome::Cancelled
    }

    #[cfg(test)]
    pub(crate) fn cancel_for_owner(&self, via: CancelVia) -> bool {
        self.cancel_as(StopBy::Owner(via)) == CancelOutcome::Cancelled
    }

    pub(crate) async fn retired(&self) {
        let retiring = self.state.lock().retiring.clone();
        if let Some(mut pending) = retiring {
            let _closed = dekopon_concurrency::wait("stop.retire", pending.changed()).await;
        }
    }

    pub(crate) fn stop_from_stream(
        &self,
        through: tokio::time::Instant,
    ) -> Option<crate::gateway::StopEffects> {
        let mut effects = crate::gateway::StopEffects::new(None);
        let stopped = self.cancel_with(StopBy::Stream, |status| {
            status.retiring = Some(effects.saving.subscribe());
            // Claim the rows before a simultaneous socket Stop can take them.
            if let Some(stream) = &self.stream_jobs {
                effects.stop_jobs(
                    &stream.jobs,
                    &stream.request,
                    crate::transport::OwnerStop::Through(through.into_std()),
                );
            }
        });
        (stopped == CancelOutcome::Cancelled).then_some(effects)
    }

    fn cancel_as(&self, by: StopBy) -> CancelOutcome {
        self.cancel_with(by, |_| {})
    }

    fn cancel_with(&self, by: StopBy, caught: impl FnOnce(&mut SessionStatus)) -> CancelOutcome {
        let mut state = self.state.lock();
        match &mut state.phase {
            SessionState::Cancelled(_) => return CancelOutcome::AlreadyCancelled,
            SessionState::Completing(Completion::Multipart)
                if by != StopBy::Other(CancelSource::Restart) => {}
            // The socket event stops other work now, but only Slack's refusal can take back the last write.
            SessionState::Completing(completion)
                if *completion != Completion::Sealed
                    && by == StopBy::Owner(CancelVia::NativeStop) =>
            {
                *completion = Completion::StreamStopRequested;
                caught(&mut state);
                return CancelOutcome::FinishingStream;
            }
            SessionState::Completing(_) if by != StopBy::Stream => {
                return CancelOutcome::Completing;
            }
            SessionState::Running
            | SessionState::Streaming
            | SessionState::Delivering
            | SessionState::Completing(_) => {}
        }
        let passed_on = state.phase == SessionState::Completing(Completion::StreamStopRequested);
        if passed_on {
            self.stop_locked(state, by, |_| {});
            CancelOutcome::AlreadyCancelled
        } else {
            self.stop_locked(state, by, caught);
            CancelOutcome::Cancelled
        }
    }

    fn stop_locked(
        &self,
        mut state: dekopon_concurrency::MutexGuard<'_, SessionStatus>,
        by: StopBy,
        caught: impl FnOnce(&mut SessionStatus),
    ) {
        let source = match by {
            StopBy::Other(source) => source,
            StopBy::Owner(via) => CancelSource::User { via },
            StopBy::Stream => CancelSource::User {
                via: CancelVia::NativeStop,
            },
        };
        state.phase = SessionState::Cancelled(source);
        if by == StopBy::Stream {
            self.handle.cancel();
            caught(&mut state);
        } else {
            caught(&mut state);
            self.handle.cancel();
        }
        drop(state);
        self.model.send_replace(true);
    }

    pub(crate) fn source(&self) -> Option<CancelSource> {
        match self.state.lock().phase {
            SessionState::Cancelled(source) => Some(source),
            SessionState::Running
            | SessionState::Streaming
            | SessionState::Completing(_)
            | SessionState::Delivering => None,
        }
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
        self.signal.is_cancelled()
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
    FinishingStream,
    AlreadyCancelled,
    Cancelled,
}

impl CancelOutcome {
    pub(crate) const fn ignored_reason(self) -> Option<&'static str> {
        match self {
            Self::Cancelled => None,
            Self::NoSession => Some("no-session"),
            Self::OtherSubject => Some("other-subject"),
            Self::AlreadyCancelled | Self::FinishingStream | Self::Completing => {
                Some("already-ended")
            }
        }
    }

    pub(crate) const fn turn_answers(self) -> bool {
        match self {
            Self::Cancelled | Self::AlreadyCancelled | Self::FinishingStream => true,
            Self::NoSession | Self::OtherSubject | Self::Completing => false,
        }
    }
}

pub(crate) struct PendingNotice {
    notice: PreviousTurn,
    quoting: Option<(AssetAccess, PreviousTurn)>,
}

impl PendingNotice {
    fn of(notice: PreviousTurn) -> Self {
        Self {
            notice,
            quoting: None,
        }
    }

    fn question(undelivered: &UndeliveredAnswer, question: &str, asked_in: AssetAccess) -> Self {
        let notice = |what: String| {
            UndeliveredAnswer {
                said: format!("{what}; {}", undelivered.said),
                ..undelivered.clone()
            }
            .notice()
        };
        Self {
            notice: notice("it was a question".to_owned()),
            quoting: Some((
                asked_in,
                notice(format!("it was the question {question:?}")),
            )),
        }
    }

    fn is_delivery(&self) -> bool {
        match self.notice {
            PreviousTurn::Refused { .. }
            | PreviousTurn::Unconfirmed { .. }
            | PreviousTurn::UndeliveredFiles(_) => true,
            PreviousTurn::TimedOut
            | PreviousTurn::Stopped { .. }
            | PreviousTurn::StoppedPartway { .. } => false,
        }
    }

    fn told_to(&self, access: &AssetAccess) -> PreviousTurn {
        match &self.quoting {
            Some((asked_in, quoting)) if asked_in.shares_history_with(access) => quoting.clone(),
            Some(_) | None => self.notice.clone(),
        }
    }
}

fn excerpt(question: &str) -> String {
    const SHOWN: usize = 200;
    let mut shown: String = question.chars().take(SHOWN).collect();
    if shown.len() < question.len() {
        shown.push('…');
    }
    shown
}

pub(crate) struct SessionRunner {
    pub broker: ResolvedBroker,
    pub models: Arc<ModelCache>,
    pub gate: SessionGate,
    pub reply_on_busy: bool,
    pub conversations: ConversationStore,
    pub pending_notices: Mutex<HashMap<ConversationKey, PendingNotice>>,
    pub journal: Option<Arc<Journal>>,
    pub summaries: Option<crate::memory::engine::Sender>,
    pub follow: Option<Arc<crate::follow::FollowTable>>,
    pub assets: Arc<AssetStore>,
    pub asset_fetchers: HashMap<String, Arc<dyn AssetFetcher>>,
    pub thread_ownership: HashMap<String, Arc<dyn ThreadOwnership>>,
    pub wakes: Option<Arc<crate::wake::WakeStore>>,
    pub durable: Option<Arc<crate::store::DurableStore>>,
    pub footer_templates: Arc<crate::progress::FooterTemplates>,
    pub mail: Arc<crate::store::MailStore>,
    pub jobs: Arc<crate::jobs::Jobs>,
    pub metering: Arc<dekopon_model_token_governor::Metering>,
    pub shell_threads: ShellThreads,
    pub thread_owner: Arc<crate::threads::Owner>,
    pub running: Arc<Folder>,
}

impl SessionRunner {
    pub(crate) fn end_invitation(
        &self,
        table: &crate::follow::FollowTable,
        (key, invitation): (&str, u64),
        stopped_at: SystemTime,
        stop: &CancelRequest,
        saving: &watch::Sender<()>,
    ) -> Option<crate::jobs::UntoldStops> {
        // The invitation goes first, because once it is gone its turns start no more jobs and the
        // jobs found next are all of them.
        if !table.suspend_invitation_at(key, invitation, stopped_at) {
            return None;
        }
        self.gate.stop_invitation(key, invitation, stop, saving);
        Some(self.jobs.cancel_invitation(key, invitation, stop))
    }

    pub(crate) fn offers(&self) -> Option<&Arc<crate::wake::WakeStore>> {
        self.wakes.as_ref().or_else(|| self.jobs.ended_jobs())
    }
}

struct Recall<'a> {
    runner: &'a SessionRunner,
    route: &'a BoundRoute,
    message: &'a InboundMessage,
}

impl Recall<'_> {
    async fn window(
        &self,
        key: &ConversationKey,
        audience: &Audience,
        window: MemoryWindow,
        facts: &mut Vec<MemoryFact>,
        corrupt: &mut Option<CorruptStem>,
    ) -> Option<journal::Recalled> {
        let span = tracing::Span::current();
        let journal = Arc::clone(self.runner.journal.as_ref()?);
        let stem = key.journal_stem();
        let audience = audience.clone();
        let recalled =
            offload(move || journal.recall(&stem, &audience, window, SystemTime::now())).await;
        match recalled {
            Ok(Ok(recalled)) => {
                span.record("conversation.recall_source", "journal");
                if recalled.grant_boundary {
                    facts.push(MemoryFact::GrantBoundary);
                }
                tracing::info!(
                    name: "gateway.recalled",
                    source = "journal",
                    messages = recalled
                        .snapshot
                        .as_ref()
                        .map_or(0, |snapshot| snapshot.records.len()),
                    "gateway.recalled"
                );
                Some(recalled)
            }
            Ok(Err(error)) => {
                let reason = error.label();
                facts.push(MemoryFact::RecallFailed { reason });
                dekopon_core::warn_event!(
                    event: "gateway_recall_failed",
                    class: reason,
                    error: &error,
                    source = "journal"
                );
                if let RecallFailure::Corrupt(stem) = error {
                    *corrupt = Some(stem);
                }
                None
            }
            Err(error) => {
                facts.push(MemoryFact::RecallFailed { reason: "task" });
                dekopon_core::warn_event!(
                    event: "gateway_recall_failed",
                    class: "task",
                    source = "journal",
                    failure = dekopon_core::TaskOutcome::from(error).category()
                );
                None
            }
        }
    }
}

fn horizon(window: MemoryWindow) -> SystemTime {
    SystemTime::now()
        .checked_sub(window.forget_after)
        .unwrap_or(SystemTime::UNIX_EPOCH)
}

pub(crate) const RESTRICTED_REPLY_ASSETS_NOTE: &str = "[gateway: this chat shows only image/png and \
image/jpeg; convert other images before `asset send`.]";

fn participant_label(source: &str, speaker: &SessionParticipant) -> String {
    let principal = &speaker.principal;
    match &speaker.github_login {
        Some(login) => format!("[gateway: {source} {principal}, GitHub login: {login}]"),
        None => format!("[gateway: {source} {principal}]"),
    }
}

const AUTHENTICATED_PARTICIPANT: &str = "authenticated participant:";

fn attribution_header(participant: Option<&SessionParticipant>) -> String {
    match participant {
        Some(speaker) => format!(
            "{}\n",
            participant_label(AUTHENTICATED_PARTICIPANT, speaker)
        ),
        None => "[gateway: unmapped participant]\n".to_owned(),
    }
}

fn attributed_prompt(participant: Option<&SessionParticipant>, text: &str) -> String {
    bound_inbound(&format!("{}{text}", attribution_header(participant)))
}

#[derive(Clone, Copy)]
enum InventoryPath {
    Turn,
    Follow,
    Steer,
}

struct PromptFrame<'a> {
    inventory: Option<&'a Mutex<asset::InventoryUsage>>,
    participant: Option<&'a SessionParticipant>,
    delivery: Option<&'a str>,
    stop: Option<&'a str>,
}

impl PromptFrame<'_> {
    fn inventory_prompt(
        &self,
        text: &str,
        registered: &asset::Registered,
        native_inputs: asset::NativeInputs,
        reader: asset::TextReader,
        notice_bytes: usize,
    ) -> String {
        let original_text = text;
        let text = if text.trim().is_empty() { "" } else { text };
        let separator = if text.is_empty() { "" } else { "\n\n" };
        let budget = crate::transport::MAX_INBOUND_TEXT_BYTES
            .saturating_sub(text.len())
            .saturating_sub(separator.len())
            .saturating_sub(attribution_header(self.participant).len())
            .saturating_sub(notice_bytes);
        let note = asset::reference_note(registered, native_inputs, reader, budget);
        if let Some(inventory) = self.inventory {
            inventory.lock().note(&note, registered);
        }
        debug_assert_eq!(note.listed + note.omitted, registered.inventory.len());
        debug_assert!(note.bytes <= budget);
        if note.listed == 0 && !registered.arrived.is_empty() {
            let files = asset::arrival_markers(registered);
            bound_inbound(&format!("{}{separator}{text}", files.trim_start()))
        } else if note.text.is_empty() {
            original_text.to_owned()
        } else {
            format!("{text}{separator}{}", note.text)
        }
    }

    fn inventory(
        &self,
        text: &str,
        registered: &asset::Registered,
        native_inputs: asset::NativeInputs,
        reader: asset::TextReader,
        path: InventoryPath,
    ) -> String {
        let reserved = self.delivery.map_or(0, |notice| notice.len() + 1)
            + self.stop.map_or(0, |notice| notice.len() + 1);
        let text = self.inventory_prompt(text, registered, native_inputs, reader, reserved);
        let text = match path {
            InventoryPath::Turn | InventoryPath::Follow => match self.stop {
                Some(notice) => bound_inbound(&format!("{notice}\n{text}")),
                None => text,
            },
            InventoryPath::Steer => text,
        };
        let text = match path {
            InventoryPath::Turn | InventoryPath::Follow => match self.delivery {
                Some(notice) => bound_inbound(&format!("{notice}\n{text}")),
                None => text,
            },
            InventoryPath::Steer => text,
        };
        attributed_prompt(self.participant, &text)
    }
}

fn message_span(
    route: &BoundRoute,
    message: &InboundMessage,
    receipts: &Dispositions,
) -> Arc<crate::summary::Message> {
    let span = tracing::info_span!(
        parent: &message.receive_span,
        "gateway.message",
        transport = %message.transport,
        agent = %route.agent,
        outcome = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
        error.type = tracing::field::Empty,
        busy.cause = tracing::field::Empty,
        progress.cooldown_skips = tracing::field::Empty,
        batch.members = receipts.spans.len(),
    );
    for receipt in &receipts.spans {
        dekopon_telemetry::link_span(&span, receipt);
    }
    if let MessageId::Github(batch) = &message.message_id {
        crate::summary::Message::new(span, &batch.summary())
    } else {
        crate::summary::Message::new(span, &message.text)
    }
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
    resolve: impl Fn(&mut InboundMessage, &BoundRoute) -> Option<(BoundRoute, String)> + Send + 'static,
) -> impl std::future::Future<Output = ()> + Send {
    run_session_serving(
        runner,
        route,
        (
            message,
            Entering {
                asker: ticket.map(Asker::Github),
                delivery,
                stop: None,
            },
        ),
        driver,
        Serving {
            digest,
            calls: None,
            routes: Arc::default(),
        },
        move |message, queued| {
            resolve(message, queued).map(|(route, digest)| {
                (
                    route,
                    Serving {
                        digest,
                        calls: None,
                        routes: Arc::default(),
                    },
                )
            })
        },
    )
}

pub(crate) fn run_session_serving(
    runner: Arc<SessionRunner>,
    route: BoundRoute,
    (
        message,
        Entering {
            asker,
            delivery,
            stop,
        },
    ): (InboundMessage, Entering),
    driver: Arc<dyn ChatDriver>,
    serving: Serving,
    resolve: impl Fn(&mut InboundMessage, &BoundRoute) -> Option<(BoundRoute, Serving)> + Send + 'static,
) -> impl std::future::Future<Output = ()> + Send {
    let receipts = Dispositions::new(vec![message.receive_span.clone()]).with_delivery(delivery);
    // Admission runs before the task is spawned, so a later event for this message finds it in
    // the gate instead of racing the task's first poll.
    let span = message_span(&route, &message, &receipts);
    let admitting = span
        .span
        .in_scope(|| admit(&runner, &route, message, receipts, (asker, stop)));
    let ready = vec![(Work::Admitted(Box::new((route, admitting, serving))), span)];
    run_turns(runner, driver, ready, resolve)
}

pub(crate) fn run_ready(
    runner: Arc<SessionRunner>,
    (key, now): (AdmissionKey, tokio::time::Instant),
    driver: Arc<dyn ChatDriver>,
    resolve: impl Fn(&mut InboundMessage, &BoundRoute) -> Option<(BoundRoute, Serving)> + Send + 'static,
) -> impl std::future::Future<Output = ()> + Send {
    let started = runner
        .gate
        .start_untagged(&key, now, &resolve, |message| withholds(&runner, message));
    let mut ready = Vec::new();
    for next in started {
        next.work(None, &mut None, &mut ready);
    }
    run_turns(runner, driver, ready, resolve)
}

async fn run_turns(
    runner: Arc<SessionRunner>,
    driver: Arc<dyn ChatDriver>,
    mut ready: Vec<(Work, Arc<crate::summary::Message>)>,
    resolve: impl Fn(&mut InboundMessage, &BoundRoute) -> Option<(BoundRoute, Serving)> + Send + 'static,
) {
    let mut turns = futures_util::stream::FuturesUnordered::new();
    loop {
        for (work, span) in ready.drain(..) {
            let task = work_on(&runner, &driver, work).instrument(span.span.clone());
            turns.push(async move {
                let done = crate::summary::CURRENT.scope(Arc::clone(&span), task).await;
                (done, span)
            });
        }
        let Some((done, span)) = turns.next().await else {
            break;
        };
        let (next, link, mut sign) = match done {
            Done::Over => continue,
            Done::Waiting(waiting) => {
                ready.extend(Work::wait(waiting).map(|work| (work, Arc::clone(&span))));
                continue;
            }
            Done::Ended(admission, context) => {
                let next =
                    admission.next_or_release_with(&resolve, |message| withholds(&runner, message));
                (next, context.map(QueueLink::Predecessor), None)
            }
            Done::Seated(waiting, sign, context) => {
                let next = crate::summary::CURRENT.sync_scope(span, || {
                    waiting.begin(&resolve, |message| withholds(&runner, message))
                });
                (next, context.map(QueueLink::CapacityWait), sign)
            }
        };
        for next in next {
            next.work(link, &mut sign, &mut ready);
        }
    }
    runner.models.retire();
}

impl Next<Serving> {
    fn work(
        self,
        link: Option<QueueLink>,
        sign: &mut Option<WaitingSign>,
        ready: &mut Vec<(Work, Arc<crate::summary::Message>)>,
    ) {
        match self {
            Self::Turn(resolved) => {
                let followup = &resolved.followup;
                let span = message_span(&followup.route, &followup.message, &followup.receipts);
                if let Some(link) = link {
                    link.attach(&span.span);
                }
                ready.push((Work::Turn(resolved, sign.take()), span));
            }
            Self::Wait(waiting, span) => {
                ready.extend(Work::wait(waiting).map(|work| (work, Arc::clone(&span))));
            }
            Self::TurnedAway(why, entries, span) => {
                ready.push((Work::TurnedAway(why, entries), span));
            }
        }
    }
}

enum Work {
    Admitted(Box<(BoundRoute, Admitting, Serving)>),
    Turn(Box<ResolvedFollowUp<Serving>>, Option<WaitingSign>),
    Wait(Waiting, Option<WaitingSign>),
    Sign(ShownSign),
    TurnedAway(Unserved, Vec<FollowUp>),
}

impl Work {
    fn wait(mut waiting: Waiting) -> impl Iterator<Item = Self> {
        let (sign, shown) = waiting.sign.take().map(WaitingSign::raise).unzip();
        shown
            .map(Self::Sign)
            .into_iter()
            .chain([Self::Wait(waiting, sign)])
    }
}

type SpanParts = Option<dekopon_telemetry::TraceContextParts>;

enum Done {
    Over,
    Waiting(Waiting),
    Seated(Waiting, Option<WaitingSign>, SpanParts),
    Ended(SessionAdmission, SpanParts),
}

async fn work_on(runner: &SessionRunner, driver: &Arc<dyn ChatDriver>, work: Work) -> Done {
    let span = tracing::Span::current();
    match work {
        Work::Admitted(admitted) => {
            let (route, admitting, serving) = *admitted;
            execute(runner, &route, admitting, driver, &serving).await
        }
        Work::Turn(resolved, sign) => {
            let ResolvedFollowUp {
                admission,
                followup,
                evidence: serving,
            } = *resolved;
            let ended = run_admitted(
                runner,
                &followup.route,
                followup.message,
                driver,
                followup.receipts,
                (admission, &serving, sign),
            )
            .await;
            Done::Ended(ended, dekopon_telemetry::span_trace_context(&span))
        }
        Work::Wait(mut waiting, sign) => {
            let seated = waiting.seated().await;
            if let Seated::Place = seated {
                let context = dekopon_telemetry::span_trace_context(&span);
                return Done::Seated(waiting, sign, context);
            }
            if let Some(sign) = sign {
                sign.clear().await;
            }
            match seated {
                Seated::Place => {}
                Seated::Stopped => crate::summary::outcome(MessageOutcome::Cancelled),
                Seated::TurnedAway(why, entries) => {
                    turn_away(
                        runner,
                        driver,
                        why,
                        entries.into_iter().map(FollowUp::refused),
                    )
                    .await
                }
            }
            Done::Over
        }
        Work::Sign(shown) => {
            shown.show(Arc::clone(driver)).await;
            Done::Over
        }
        Work::TurnedAway(why, entries) => {
            turn_away(
                runner,
                driver,
                why,
                entries.into_iter().map(FollowUp::refused),
            )
            .await;
            Done::Over
        }
    }
}

pub(crate) fn leave_for_readback(message: &InboundMessage) -> bool {
    let deferred = message.tracking.leave_for_readback();
    if deferred && let Some(resumed) = message.message_id.resumed() {
        resumed.file.keep();
    }
    deferred
}

async fn turn_away(
    runner: &SessionRunner,
    driver: &Arc<dyn ChatDriver>,
    why: Unserved,
    entries: impl IntoIterator<Item = (InboundMessage, Dispositions)>,
) {
    let mut told = false;
    for (message, mut receipts) in entries {
        if why == Unserved::Shutdown {
            if let Some(resumed) = message.message_id.resumed() {
                resumed.file.keep();
                continue;
            }
            if message.tracking.leave_for_readback() {
                continue;
            }
        }
        let notice = crate::jobs::Notice::of(&message);
        if let Some(notice) = &notice {
            notice.record(runner.jobs.unheard());
        }
        receipts.settle(DeliveryDisposition::Rejected).await;
        tracing::info!(
            name: "gateway.turn.rejected",
            reason = "busy",
            "gateway.turn.rejected"
        );
        let can_reply = match &message.message_id {
            MessageId::Github(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Subagent { .. }
            | MessageId::Wake { .. } => false,
            MessageId::Native(_) | MessageId::QuestionAnswer(_) | MessageId::Job { .. } => true,
            MessageId::Resumed(_) => Attendance::of(&message) == Attendance::Person,
        };
        let sentence = match message.message_id.resumed() {
            Some(_) => PickUp::WhenTold.line(),
            None => why.sentence(),
        };
        if !told && can_reply && notice.is_none() && runner.reply_on_busy {
            // A thread that waited was bounded by its waiting place, so it always hears the end.
            let slot = match why {
                Unserved::LineFull => Some(runner.gate.refusal()),
                Unserved::TimedOut | Unserved::Shutdown => None,
            };
            if slot.as_ref().is_none_or(Option::is_some) {
                answer(driver, &message, sentence).await;
                told = true;
            }
        }
        crate::summary::outcome(MessageOutcome::Busy);
        message.tracking.finished(MessageOutcome::Busy);
        receipts.finish(MessageOutcome::Busy);
    }
}

#[derive(Default)]
pub(crate) struct Entering {
    pub(crate) asker: Option<Asker>,
    pub(crate) delivery: Option<crate::wake::DeliveryTicket>,
    pub(crate) stop: Option<crate::follow::LeaveCause>,
}

pub(crate) enum Asker {
    Github(crate::transport::github::AdmissionTicket),
    Subagent(
        tokio::sync::oneshot::Sender<crate::jobs::Landed>,
        Option<ReadReceipt>,
    ),
}

impl Asker {
    fn answer(self, admitted: &Admit) {
        use crate::{jobs::Landed, transport::github::Acked};
        match self {
            Self::Github(ticket) => ticket.answer(match admitted {
                Admit::Admitted(..) => Acked::Admitted,
                Admit::Queued | Admit::Waiting(_) => Acked::Queued,
                Admit::Steered | Admit::Full(..) | Admit::Saturated(..) => Acked::Busy,
            }),
            Self::Subagent(landed, receipt) => {
                let place = match admitted {
                    Admit::Admitted(..) => Landed::NewTurn,
                    Admit::Steered => Landed::NextStep,
                    Admit::Queued | Admit::Waiting(_) => Landed::NextTurn,
                    Admit::Full(..) | Admit::Saturated(..) => return,
                };
                if let Some(receipt) = receipt {
                    receipt.accept();
                }
                if landed.send(place).is_err() {
                    tracing::debug!(name: "gateway.question.asker.ended", delivery = place.delivery(), "gateway.question.asker.ended");
                }
            }
        }
    }
}

struct Admitting {
    admitted: Admit,
    liveness: Option<crate::transport::LivenessTarget>,
    message_kind: dekopon_broker_protocol::ConversationKind,
    attendance: Attendance,
    notice: Option<crate::jobs::Notice>,
}

fn withholds(runner: &SessionRunner, message: &InboundMessage) -> bool {
    if let MessageId::Job { id, .. } = message.message_id {
        return runner
            .offers()
            .is_some_and(|store| store.stopping().is_cancelled())
            && runner.jobs.file_for(id).is_some();
    }
    let Some(id) = message.message_id.wake_id() else {
        return false;
    };
    let stopping = runner
        .wakes
        .as_ref()
        .is_some_and(|store| store.stopping().is_cancelled());
    if stopping {
        message.receive_span.in_scope(|| {
            tracing::info!(
                name: "gateway.wake.withheld",
                { wake.id = %id,
                reason = "stopping" },
                "gateway.wake.withheld"
            );
        });
    }
    stopping
}

fn admit(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: InboundMessage,
    receipts: Dispositions,
    (asker, stop): (Option<Asker>, Option<crate::follow::LeaveCause>),
) -> Admitting {
    let admitting = Admitting::of(message, |message| {
        if withholds(runner, &message) {
            return Admit::Queued;
        }
        let follow = runner.follow.as_deref();
        runner
            .gate
            .admit_request(route, message, receipts, stop, follow)
    });
    if let Some(asker) = asker {
        asker.answer(&admitting.admitted);
    }
    admitting
}

impl Admitting {
    fn of(message: InboundMessage, admit: impl FnOnce(InboundMessage) -> Admit) -> Self {
        if message.message_id.writer().is_none() {
            crate::collection::record_received(&message);
        }
        Self {
            // A job's message carries the sign of the one that started it, which was acknowledged then.
            liveness: message
                .liveness
                .clone()
                .filter(|_| !message.message_id.is_from_job()),
            message_kind: message.conversation.kind,
            attendance: Attendance::of(&message),
            notice: crate::jobs::Notice::of(&message),
            admitted: admit(message),
        }
    }
}

async fn execute(
    runner: &SessionRunner,
    route: &BoundRoute,
    Admitting {
        admitted,
        liveness,
        message_kind,
        attendance,
        notice,
    }: Admitting,
    driver: &Arc<dyn ChatDriver>,
    serving: &Serving,
) -> Done {
    match admitted {
        Admit::Admitted(admission, message, receipts) => {
            if let Some(notice) = &notice {
                notice.record("new-turn");
            }
            let ended = run_admitted(
                runner,
                route,
                message,
                driver,
                receipts,
                (admission, serving, None),
            )
            .await;
            Done::Ended(
                ended,
                dekopon_telemetry::span_trace_context(&tracing::Span::current()),
            )
        }
        Admit::Steered => {
            if let Some(notice) = &notice {
                notice.record("steered");
            }
            crate::summary::outcome(MessageOutcome::Steered);
            acknowledge_steer(driver.as_ref(), liveness.as_ref(), route, message_kind).await;
            Done::Over
        }
        Admit::Queued => {
            if let Some(notice) = &notice {
                notice.record("queued");
            }
            crate::summary::outcome(MessageOutcome::Queued);
            if attendance == Attendance::Person {
                acknowledge_steer(driver.as_ref(), liveness.as_ref(), route, message_kind).await;
            }
            Done::Over
        }
        Admit::Waiting(waiting) => Done::Waiting(waiting),
        Admit::Full(message, receipts) | Admit::Saturated(message, receipts) => {
            turn_away(runner, driver, Unserved::LineFull, [(message, receipts)]).await;
            Done::Over
        }
    }
}

async fn acknowledge_steer(
    driver: &dyn ChatDriver,
    target: Option<&crate::transport::LivenessTarget>,
    route: &BoundRoute,
    kind: dekopon_broker_protocol::ConversationKind,
) {
    if route
        .indicators
        .get(&kind)
        .is_some_and(|resolved| resolved.settings.seen == SeenReaction::On)
        && let (Some(ack), Some(target)) = (driver.steer_ack(), target)
        && let Err(failure) = crate::progress::bounded(ack.seen(target)).await
    {
        match failure {
            CallFailure::Skipped => {
                tracing::Span::current().record("progress.cooldown_skips", 1);
            }
            CallFailure::Late | CallFailure::Refused(_) => {
                tracing::debug!(name: "gateway.steer.ack.failed", transport = %route.transport, error = failure.category(), "gateway.steer.ack.failed");
            }
        }
    }
}

async fn run_admitted(
    runner: &SessionRunner,
    route: &BoundRoute,
    mut message: InboundMessage,
    driver: &Arc<dyn ChatDriver>,
    mut receipts: Dispositions,
    (admission, serving, sign): (SessionAdmission, &Serving, Option<WaitingSign>),
) -> SessionAdmission {
    let turn = runner.running.turn(&message);
    let closing = running::Closing(Arc::clone(&turn));
    if matches!(message.message_id, MessageId::Github(_))
        || message.trigger_instructions.is_some()
        || crate::wake::space_wake(&message)
    {
        record_admission(&message, "started", 0, None);
    }
    let cancellation = admission.cancellation();
    let questions = Arc::new(TurnQuestions::new(Arc::clone(&runner.jobs)));
    questions.read(&message);
    let turn_span = tracing::info_span!(
        "gateway.turn",
        prompt.max_steps = tracing::field::Empty,
        prompt.max_capability_calls = tracing::field::Empty,
        generation.digest = serving.digest,
        agent = %route.agent, folder = %route.path,
        gen_ai.agent.name = %route.agent,
        gen_ai.operation.name = "invoke_agent",
        gen_ai.conversation.id = tracing::field::Empty,
        conversation.kind = message.conversation.kind.as_str(),
        conversation.container = message.conversation.container.as_deref().unwrap_or_default(),
        conversation.id = message.conversation.id.as_str(),
        conversation.thread = message.conversation.thread.as_deref().unwrap_or_default(),
        conversation.turns = tracing::field::Empty,
        conversation.bytes = tracing::field::Empty,
        conversation.recall_source = tracing::field::Empty,
        conversation.recalled_turns = tracing::field::Empty,
        conversation.carried_assets = tracing::field::Empty,
        progress.cooldown_skips = tracing::field::Empty,
    );
    let arriving = std::mem::take(&mut message.assets);
    let timing = crate::progress::TurnTiming::start(admission.admitted_at, message.arrival);
    start_news(runner, &mut message, &cancellation);
    let cut_wake = runner.offers().and_then(|store| store.cut_wake(&message));
    let Ended {
        outcome,
        failure,
        stopped_by,
        span_failure,
        deferred,
        delivery,
    } = session(
        runner,
        route,
        &mut message,
        driver,
        TurnStart {
            offered: Offered {
                receipts: &mut receipts,
                cut_wake: cut_wake.as_ref(),
            },
            look: Look { timing, sign },
            reach: Reach::new(serving, &questions),
            arriving,
            cancellation,
            turn: Arc::clone(&turn),
        },
    )
    .instrument(turn_span)
    .await;
    if stopped_by == Some(CancelSource::Restart) {
        if !turn.began() {
            message.tracking.leave_for_readback();
        }
        message.tracking.finished(TurnEnd {
            outcome,
            failure,
            stopped_by,
        });
        crate::summary::outcome(outcome);
        receipts.finish(outcome);
        running::in_file(move || drop(closing)).await;
        return admission;
    }
    if !outcome.is_answer() {
        questions.tell_unanswered();
    }
    let delivery = if delivery == DeliveryDisposition::Handled
        && deferred.record.is_none()
        && !turn.began()
        && job_reports(&receipts, cut_wake.as_ref()).next().is_some()
    {
        DeliveryDisposition::Rejected
    } else {
        delivery
    };
    if let Some(wake) = cut_wake {
        wake.settle(&delivery).await;
    }
    let handled = match delivery {
        DeliveryDisposition::Handled => true,
        DeliveryDisposition::Unposted(_) if message.message_id.wake_id().is_some() => true,
        DeliveryDisposition::Unposted(_)
        | DeliveryDisposition::Unread
        | DeliveryDisposition::OverBudget { .. }
        | DeliveryDisposition::Rejected => {
            if let MessageId::Job { id, .. } = &message.message_id {
                runner.jobs.report_refused(*id);
            }
            false
        }
        DeliveryDisposition::Orphaned | DeliveryDisposition::Refused => false,
    };
    for removal in receipts.settle(delivery).await {
        if answer(driver, &message, &removal).await {
            reply_delivered(outcome);
        }
    }
    let span = tracing::Span::current();
    message.tracking.finished(TurnEnd {
        outcome,
        failure,
        stopped_by,
    });
    crate::summary::outcome(outcome);
    if outcome == MessageOutcome::Unauthorized
        && let Some(id) = message.message_id.wake_id()
    {
        dekopon_core::warn_event!(
            event: "gateway_wake_refused",
            class: "unauthorized",
            agent = %route.agent,
            wake.id = %id
        );
    }
    if outcome.is_error() {
        span.record("otel.status_code", "error");
        span.record("error.type", span_failure.or(failure));
    }
    receipts.finish(outcome);
    let saved = crate::memory::generation::drain(runner, deferred).await;
    running::in_file(move || {
        if saved && handled {
            turn.saved();
        }
        turn.close();
    })
    .await;
    if let Some(table) = &runner.follow {
        for (line, why) in runner.gate.decide(&admission.lease.key, table) {
            if let Some(permit) = refuse_input(&runner.gate, &line, why) {
                answer_refused(driver, line, why, permit).await;
            }
        }
    }
    admission
}

pub(crate) fn refuse_input(
    gate: &SessionGate,
    message: &InboundMessage,
    why: crate::transport::InputRefusal,
) -> Option<Permit> {
    message
        .receive_span
        .in_scope(|| crate::collection::record_received(message));
    crate::collection::disposition(&message.receive_span, why.reason());
    gate.refusal()
}

pub(crate) async fn answer_refused(
    driver: &Arc<dyn ChatDriver>,
    message: InboundMessage,
    why: crate::transport::InputRefusal,
    permit: Permit,
) {
    let _permit = permit;
    let receipt = message.receive_span.clone();
    answer_outside_session(driver, &message, why.reply())
        .instrument(receipt)
        .await;
}

struct Ended {
    outcome: MessageOutcome,
    failure: Option<&'static str>,
    stopped_by: Option<CancelSource>,
    span_failure: Option<&'static str>,
    deferred: Deferred,
    delivery: DeliveryDisposition,
}

impl Ended {
    fn failed(class: &'static str) -> Self {
        Self {
            failure: Some(class),
            delivery: DeliveryDisposition::Rejected,
            ..MessageOutcome::Failed.into()
        }
    }
}

impl From<MessageOutcome> for Ended {
    fn from(outcome: MessageOutcome) -> Self {
        Self {
            outcome,
            failure: None,
            stopped_by: None,
            span_failure: None,
            deferred: Deferred::default(),
            delivery: DeliveryDisposition::Handled,
        }
    }
}

struct Turn {
    question: Option<participants::Asked>,
    step: usize,
    outcome: Result<dekopon_agent::prompt::PromptOutcome, SessionError>,
    captured: Option<dekopon_agent::prompt::CapturedTurn>,
    request: Option<String>,
    images: Vec<dekopon_agent::attachment::GeneratedImage>,
    commit: Option<Commit>,
    pins: Vec<(
        crate::memory::record::TurnId,
        crate::memory::record::PinLine,
    )>,
    choice: Option<(
        crate::memory::record::TurnId,
        crate::memory::record::ChoiceLine,
    )>,
    recalled: Option<journal::records::Snapshot>,
}

impl Turn {
    fn unstarted(
        outcome: Result<dekopon_agent::prompt::PromptOutcome, SessionError>,
        request: String,
    ) -> Self {
        Self {
            question: None,
            step: 0,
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

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", rename_all_fields = "camelCase")]
enum TakenSteer {
    Person {
        by: Subject,
        text: String,
        room_text: Option<(String, String)>,
        arrived: Vec<u64>,
    },
    Untagged(overheard::RoomText),
    Joined,
    Notice,
}

struct JoinedEnding {
    id: dekopon_process::JobId,
    reply: ReplyTarget,
    ticket: crate::wake::DeliveryTicket,
}

#[derive(Default)]
enum OpeningJobs {
    #[default]
    None,
    Alone(Vec<Arc<JobFile>>),
    Paired(Vec<Arc<JobFile>>),
}

impl OpeningJobs {
    fn files(&self) -> &[Arc<JobFile>] {
        match self {
            Self::None => &[],
            Self::Alone(files) | Self::Paired(files) => files,
        }
    }

    fn alone(&self) -> bool {
        match self {
            Self::Alone(_) => true,
            Self::None | Self::Paired(_) => false,
        }
    }
}

#[derive(Default)]
struct Endings {
    waited: Option<BTreeSet<dekopon_process::JobId>>,
    opening: OpeningJobs,
    joined: Vec<JoinedEnding>,
}

impl Endings {
    fn files(&self) -> impl Iterator<Item = &Arc<JobFile>> {
        self.opening
            .files()
            .iter()
            .chain(self.joined.iter().flat_map(|job| job.ticket.files()))
    }

    fn repeats_failure(&self) -> bool {
        self.opening.alone() && self.files().all(|file| file.failure_posted())
    }
}

impl TurnFile {
    pub(crate) fn track_waits(&self) {
        self.endings.lock().waited = Some(BTreeSet::new());
    }

    pub(crate) fn waiting_for(&self, id: dekopon_process::JobId) -> bool {
        let mut endings = self.endings.lock();
        let Some(ids) = &mut endings.waited else {
            return false;
        };
        ids.insert(id);
        true
    }
}

pub(crate) struct SessionSteers {
    calls: CallBudget,
    script_notes: Option<Arc<Mutex<dekopon_agent::prompt::ScriptNotes>>>,
    tracking: Tracking,
    opening: Option<String>,
    gate: SessionGate,
    key: AdmissionKey,
    cancellation: SessionCancellation,
    store: Arc<AssetStore>,
    access: AssetAccess,
    native_inputs: asset::NativeInputs,
    text_reader: asset::TextReader,
    listing: asset::Listing,
    delivery_notice: Option<String>,
    stop_notice: Option<String>,
    catchup_note: std::sync::atomic::AtomicBool,
    participant: Option<SessionParticipant>,
    participants: Option<participants::Drain>,
    mail: Option<mail::TurnMail>,
    received_at: tokio::time::Instant,
    inventory: Arc<Mutex<asset::InventoryUsage>>,
    raw_texts: Mutex<Vec<TakenSteer>>,
    previews: Mutex<slack_history::Previews>,
    room_posts: Mutex<slack_history::Posts>,
    questions: Arc<TurnQuestions>,
    wakes: Option<Arc<SessionWakes>>,
    jobs: Arc<crate::jobs::Jobs>,
    listening: overheard::Listening,
    turn: Arc<TurnFile>,
    runtime: tokio::runtime::Handle,
}

impl SessionSteers {
    pub(crate) fn script_delivery(&self, delivery: ScriptDelivery) {
        let waited = self
            .turn
            .endings
            .lock()
            .waited
            .as_mut()
            .map(|ids| match delivery {
                ScriptDelivery::Admitted | ScriptDelivery::Refused => ids.clone(),
                ScriptDelivery::Done => std::mem::take(ids),
            });
        if let Some(ids) = waited {
            self.jobs.script_delivery(&ids, delivery);
        }
    }

    fn posts(&self) -> slack_history::Posts {
        self.room_posts.lock().clone()
    }

    fn others(&self) -> Vec<String> {
        self.room_posts.lock().ids()
    }

    fn drain(&self, mode: participants::DrainMode) -> Taken {
        self.runtime.block_on(self.listening.drain(mode))
    }
}

impl ModelUsageObserver for SessionSteers {
    fn observe(&self, _usage: Option<dekopon_model_token_governor::ModelUsage>) {
        let (opening, joined) = {
            let mut endings = self.turn.endings.lock();
            (
                std::mem::take(&mut endings.opening),
                std::mem::take(&mut endings.joined),
            )
        };
        self.turn.told_jobs(opening.files());
        for ending in joined {
            self.turn.told_jobs(ending.ticket.files());
            if let Err(crate::store::StoreFailed) =
                ending.ticket.settle(DeliveryDisposition::Handled)
            {
                dekopon_core::warn_event!(event: "gateway_job_record_failed", class: "store-failed");
            }
        }
    }
}

impl ArrivalSource for SessionSteers {
    fn take(&self) -> Vec<Shown> {
        let steers = match &self.participants {
            Some(drain) => match drain.take(participants::DrainMode::Take) {
                participants::Batch::Steers(steers) => steers.stage(self),
                participants::Batch::Sealed(_) => Vec::new(),
            },
            None => match self.drain(participants::DrainMode::Take) {
                Taken::Steers(steers) => self.stage(steers),
                Taken::Sealed(_) => Vec::new(),
            },
        };
        // A cancellation can follow seal_or_take before the next model request calls take.
        let sent = self.previews.lock().sent();
        if !sent.is_empty() {
            self.turn.write(running::Line::PreviewsSent(sent));
        }
        steers
    }

    fn seal_or_take(&self) -> Handoff {
        if let Some(drain) = &self.participants {
            return match drain.take(participants::DrainMode::SealOrTake) {
                participants::Batch::Steers(steers) => Handoff::Steers(steers.stage(self)),
                participants::Batch::Sealed(seal) => Handoff::Sealed(seal),
            };
        }
        match self.drain(participants::DrainMode::SealOrTake) {
            Taken::Steers(steers) => Handoff::Steers(self.stage(steers)),
            Taken::Sealed(seal) => Handoff::Sealed(seal),
        }
    }

    fn begin_last_call(&self) -> Vec<Shown> {
        self.gate.hold_interrupts(&self.key, &self.cancellation);
        Vec::new()
    }

    fn seal(&self) -> Seal {
        self.gate.seal(&self.key, &self.cancellation)
    }
}

impl SessionSteers {
    fn stage(&self, steers: Vec<Queued>) -> Vec<Shown> {
        self.stage_participants(steers.into_iter().map(|queued| match queued {
            Queued::Request(message) => participants::Authorized::Request {
                message,
                participant: self.participant.clone(),
                join: None,
                handle: None,
            },
            Queued::Enrichment(late, by) => participants::Authorized::Preview(late, by),
            Queued::Speech(message) => participants::Authorized::Speech(message),
            Queued::Untagged(line) => participants::Authorized::Untagged(line),
            Queued::Notice(notice, deliveries) => {
                participants::Authorized::Notice(notice, deliveries)
            }
            Queued::Mail => participants::Authorized::Mail,
        }))
    }

    fn stage_participants(
        &self,
        steers: impl IntoIterator<Item = participants::Authorized>,
    ) -> Vec<Shown> {
        let mut shown = Vec::new();
        let before = self.raw_texts.lock().len();
        for entry in steers {
            let missed = match &entry {
                participants::Authorized::Request { message, .. } => message.tracking.missed(),
                participants::Authorized::Untagged(line) => line.entry.message.tracking.missed(),
                participants::Authorized::Preview(..)
                | participants::Authorized::Speech(_)
                | participants::Authorized::Notice(..)
                | participants::Authorized::Mail => None,
            };
            if let Some(missed) = missed
                && !self.catchup_note.swap(true, Ordering::Relaxed)
            {
                self.raw_texts.lock().push(TakenSteer::Notice);
                shown.push(Shown::new(missed.note()));
            }
            match entry {
                participants::Authorized::Request {
                    message,
                    participant,
                    join,
                    handle,
                } => {
                    if let Some(fact) = join {
                        self.raw_texts.lock().push(TakenSteer::Joined);
                        shown.push(Shown::new(fact));
                    }
                    shown.push(self.stage_request(message, participant.as_ref(), handle));
                }
                participants::Authorized::Untagged(line) => {
                    if let Some((heard, receipts)) = self.listening.hear(*line, &self.tracking) {
                        receipts.finish(MessageOutcome::Steered);
                        self.raw_texts.lock().push(match heard.room {
                            Some(room) => {
                                if room.with_preview {
                                    self.previews.lock().stage(&room.id);
                                }
                                self.room_posts
                                    .lock()
                                    .after_the_lead
                                    .push((room.id.clone(), room.text.clone()));
                                TakenSteer::Untagged(room)
                            }
                            None => TakenSteer::Notice,
                        });
                        shown.push(Shown::new(heard.text));
                    }
                }
                participants::Authorized::Preview(late, by) => {
                    shown.push(arrivals::stage_preview(self, late, by))
                }
                participants::Authorized::Speech(message) => {
                    self.questions.read(&message);
                    self.raw_texts.lock().push(TakenSteer::Notice);
                    let receipt = message.message_id.receipt();
                    shown.push(Shown::new(message.text).with_receipt(receipt));
                }
                participants::Authorized::Notice(mut notice, deliveries) => {
                    if let MessageId::Job { id, receipt, .. } = &notice.message_id {
                        if let Some(receipt) = receipt {
                            for saved in receipt.result.output.saved_receipts() {
                                self.turn.spools.job(saved);
                            }
                            if !receipt.result.subagents.is_empty() {
                                notice
                                    .text
                                    .truncate(notice.text.floor_char_boundary(receipt.metadata));
                                crate::jobs::fit_notice_for(
                                    &mut notice.text,
                                    &receipt.result,
                                    self.script_notes.as_deref(),
                                    self.calls
                                        .is_spent()
                                        .then_some(dekopon_process::SubagentLimit::Calls),
                                );
                            }
                        }
                        self.jobs.report_taken(*id);
                        let ended = deliveries.into_iter().map(|ticket| JoinedEnding {
                            id: *id,
                            reply: notice.reply.clone(),
                            ticket,
                        });
                        self.turn.endings.lock().joined.extend(ended);
                    }
                    self.tracking.absorb(notice.tracking);
                    self.raw_texts.lock().push(TakenSteer::Notice);
                    shown.push(if let MessageId::Job { .. } = &notice.message_id {
                        Shown::expecting_reply(notice.text)
                    } else {
                        Shown::new(notice.text)
                    });
                }
                participants::Authorized::Mail => {
                    if let Some(notice) = self.mail.as_ref().and_then(mail::TurnMail::landed) {
                        self.raw_texts.lock().push(TakenSteer::Notice);
                        shown.push(Shown::new(notice));
                    }
                }
            }
        }
        self.keep(before, &shown);
        shown
    }

    fn observer(
        self: &Arc<Self>,
        history: Option<(Arc<crate::calls::LiveCalls>, Arc<str>)>,
    ) -> dekopon_agent::memory::TurnObserver {
        let steers = Arc::clone(self);
        Arc::new(move |line| {
            if let dekopon_agent::memory::TurnLine::Forgot = line
                && let Some((calls, memory)) = &history
            {
                calls.histories.forget(memory);
            }
            let began = matches!(line, dekopon_agent::memory::TurnLine::Began { .. });
            let files = steers.store.inventory(&steers.access);
            steers.turn.observe(line, &steers.store, &files);
            if steers.turn.store_failed() {
                steers.cancellation.cancel(CancelSource::Operator);
                return;
            }
            if began {
                steers.mark_taken();
            }
            steers
                .turn
                .may_follow(steers.gate.may_follow(&steers.key, &steers.cancellation));
        })
    }

    // A line that joined is in the turn's file before the chat's mark moves past it.
    fn keep(&self, before: usize, shown: &[Shown]) {
        let took: Vec<_> = self
            .raw_texts
            .lock()
            .iter()
            .skip(before)
            .zip(shown)
            .map(|(steer, shown)| running::Took {
                steer: steer.clone(),
                shown: shown.text().to_owned(),
            })
            .collect();
        if took.is_empty() {
            return;
        }
        self.turn.took(took, self.tracking.posts());
        self.mark_taken();
    }

    fn mark_taken(&self) {
        self.tracking.taken();
        if let Err(crate::store::StoreFailed) = self.runtime.block_on(self.tracking.checkpoint()) {
            self.cancellation.cancel(CancelSource::Operator);
        }
    }

    fn stage_request(
        &self,
        steer: InboundMessage,
        participant: Option<&SessionParticipant>,
        handle: Option<participants::Handle>,
    ) -> Shown {
        let post = match &steer.message_id {
            MessageId::Native(id) | MessageId::Follow(id, _) | MessageId::Untagged(id) => {
                if steer.transport_kind == ChatTransportKind::Slack {
                    format!("Slack post {id} ")
                } else {
                    String::new()
                }
            }
            MessageId::Job { .. }
            | MessageId::Subagent { .. }
            | MessageId::QuestionAnswer(_)
            | MessageId::Github(_)
            | MessageId::Wake { .. }
            | MessageId::Resumed(_) => String::new(),
        };
        if Attendance::of(&steer) == Attendance::Person {
            self.turn.person_wrote();
            if let Some(wakes) = &self.wakes {
                wakes.person_wrote(steer.subject.name());
            }
        }
        let optional = answer_is_optional(&steer);
        let words = steer.tracking.time_line(steer.text.clone());
        self.tracking.absorb(steer.tracking);
        let seconds = steer
            .received_at
            .saturating_duration_since(self.received_at)
            .as_secs();
        let text = bound_inbound(&format!(
            "[gateway: {post}sent while you were working, +{seconds}s]\n{words}"
        ));
        let registered =
            self.store
                .register_assets(&self.access, steer.assets, Instant::now(), self.listing);
        let prompt = PromptFrame {
            inventory: Some(&self.inventory),
            participant,
            delivery: self.delivery_notice.as_deref(),
            stop: self.stop_notice.as_deref(),
        }
        .inventory(
            &text,
            &registered,
            self.native_inputs,
            self.text_reader,
            InventoryPath::Steer,
        );
        let prompt = participants::with_handle(prompt, handle);
        let room_text = steer
            .message_id
            .native_id()
            .zip(steer.slack_room_text.as_ref())
            .map(|(id, room)| {
                if room.preview_visible(&prompt) {
                    self.previews.lock().stage(id);
                }
                let post = (
                    id.to_owned(),
                    attributed_prompt(participant, room.authored()),
                );
                self.room_posts.lock().after_the_lead.push(post.clone());
                post
            });
        self.raw_texts.lock().push(TakenSteer::Person {
            by: steer.subject.name().clone(),
            room_text,
            text: steer.text,
            arrived: registered.arrived,
        });
        if optional {
            Shown::expecting_reply(prompt)
        } else {
            Shown::requiring_answer(prompt)
        }
    }

    fn question_request(&self, person: &Subject, opening: Option<&str>) -> String {
        let steers = self.raw_texts.lock();
        let mut request: Vec<_> = opening.into_iter().collect();
        let mut context = Vec::new();
        for steer in steers.iter() {
            match steer {
                TakenSteer::Person { by, text, .. } => {
                    if by == person {
                        request.push(text);
                    } else if opening.is_some() {
                        context.push((by, text));
                    }
                }
                TakenSteer::Untagged(_) | TakenSteer::Joined | TakenSteer::Notice => {}
            }
        }
        let mut text = request.join("\n\n");
        for (by, words) in context {
            text.push_str(&format!("\n\n[gateway: context from {by}]\n"));
            text.push_str(words);
        }
        bound_inbound(&text)
    }
}

fn answer_is_optional(message: &InboundMessage) -> bool {
    Attendance::of(message) == Attendance::Followed
        || message
            .thread_continuation
            .as_ref()
            .is_some_and(|continuation| continuation.inherited)
}

fn task_time_reference(
    now: dekopon_model_token_governor::UnixMillis,
) -> Result<String, time::error::Error> {
    let timestamp = time::OffsetDateTime::from_unix_timestamp(now.0.div_euclid(1_000))?
        .format(&time::format_description::well_known::Rfc3339)?;
    Ok(timestamp)
}

fn thread_pause_note(
    now: dekopon_model_token_governor::UnixMillis,
    snapshot: &journal::records::Snapshot,
) -> Option<String> {
    const HOUR_MS: i64 = 60 * 60 * 1_000;
    let elapsed = now.0.saturating_sub_unsigned(snapshot.last_activity_ms()?);
    if elapsed < HOUR_MS {
        return None;
    }
    let hours = elapsed.saturating_add(HOUR_MS / 2) / HOUR_MS;
    companion(Opening::Resumed { hours })
}

fn workspace_emptied_note(
    workspace: &dekopon_broker_protocol::RetiredWorkspace,
) -> Result<Option<String>, time::error::ComponentRange> {
    let seconds = i64::try_from(workspace.at_ms / 1_000).unwrap_or(i64::MAX);
    let at = time::OffsetDateTime::from_unix_timestamp(seconds)?;
    Ok(companion(Opening::WorkspaceEmptied {
        at: format!("{} {:02}:{:02}Z", at.date(), at.hour(), at.minute()),
        provider: workspace.provider.clone(),
        empty: workspace.empty,
    }))
}

fn start_news(
    runner: &SessionRunner,
    message: &mut InboundMessage,
    cancellation: &SessionCancellation,
) {
    if let MessageId::Wake {
        id,
        notice,
        origin: crate::wake::WakeOrigin::Subscription(batch),
        turn,
        ..
    } = &mut message.message_id
        && let Some(words) = runner
            .wakes
            .as_ref()
            .and_then(|store| store.start_news(*id, turn))
    {
        if batch.writer() != words.batch.writer()
            && let Some(Holder::Session(mailbox)) =
                runner.gate.in_flight.lock().holders.get_mut(&chat_key(
                    &message.transport,
                    message.transport_kind,
                    &message.conversation,
                ))
            && let Some(running) = mailbox.turn(cancellation)
        {
            running.lead.person = words.batch.writer().map_or_else(
                || message.subject.name().clone(),
                |writer| crate::wake::state_subject(&writer.subject).clone(),
            );
            running.company = if words.batch.writer().is_some() {
                Company::Alone
            } else {
                Company::Watch(turn.clone())
            };
        }
        *batch = words.batch;
        *notice = words.notice;
        if let Some(room_text) = &mut message.slack_room_text {
            *room_text = crate::transport::SlackRoomText::Authored(words.text.clone());
        }
        message.text = words.text;
    }
}

async fn session(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &mut InboundMessage,
    driver: &Arc<dyn ChatDriver>,
    start: TurnStart<'_>,
) -> Ended {
    if let MessageId::Github(batch) = &message.message_id {
        message.text = match batch.note() {
            Ok(text) => text,
            Err(error) => {
                dekopon_core::error_event!(
                    event: "gateway_turn_failed",
                    class: "github-facts",
                    error: &error
                );
                return Ended::failed("github-facts");
            }
        };
    }
    if let Some(resumed) = message.message_id.resumed() {
        let told = resumed.tell(driver, &message.reply).await;
        let note = resumed.note(told);
        message.replace_words(note);
    }
    let cancellation = start.cancellation.clone();
    runner.assets.finish_publications().await;
    let mut publication = None;
    let ended = session_turn(runner, route, message, driver, start, &mut publication)
        .await
        .unwrap_or_else(|over| *over);
    runner
        .gate
        .resolve_mapping(&admission_key(message), &cancellation, false);
    drop(publication);
    runner.assets.finish_publications().await;
    ended
}

fn leads_history(fact: &MemoryFact) -> bool {
    match fact {
        MemoryFact::Fidelity {
            source: ReplaySource::RoomJournal,
        } => true,
        MemoryFact::Fidelity {
            source: ReplaySource::Journal | ReplaySource::Conversation,
        }
        | MemoryFact::WindowOmission { .. }
        | MemoryFact::Omitted { .. }
        | MemoryFact::Replaced { .. }
        | MemoryFact::GrantBoundary
        | MemoryFact::SlackGroupDm
        | MemoryFact::ThreadWithoutMemory(_)
        | MemoryFact::ThreadWithPartialMemory(_)
        | MemoryFact::RecallFailed { .. } => false,
    }
}

fn follow_failure(line: &str) -> String {
    bound_outbound(&format!("{line}\nMention me if you still need a reply."))
}

fn remember(runner: &SessionRunner, keys: &[ConversationKey], notice: PreviousTurn) {
    runner.pending_notices.lock().extend(
        keys.iter()
            .map(|key| (key.clone(), PendingNotice::of(notice.clone()))),
    );
}

fn limit_notice(limit: &Limit) -> PreviousTurn {
    match limit {
        Limit::Tokens(_) => PreviousTurn::Stopped {
            reason: "it reached its token budget".to_owned(),
        },
        Limit::Steps { .. } => StopCause::MaxSteps.notice(),
        Limit::Time { .. } => PreviousTurn::TimedOut,
    }
}

fn remember_stop(runner: &SessionRunner, keys: &[ConversationKey], cause: StopCause) -> Terminal {
    remember(runner, keys, cause.notice());
    Terminal::Stopped(cause)
}

fn stopped_record(
    mut captured: dekopon_agent::prompt::CapturedTurn,
    reply: Option<&str>,
    cap: usize,
) -> dekopon_agent::prompt::CapturedTurn {
    use dekopon_agent::memory::{Item, Kept};
    retain_completed_work(&mut captured, ToolReasoning::Drop);
    captured
        .original
        .extend(reply.map(|reply| Item::Assistant(Kept::new(reply, cap))));
    captured
}

enum ToolReasoning {
    Keep,
    Drop,
}

fn retain_completed_work(
    captured: &mut dekopon_agent::prompt::CapturedTurn,
    reasoning: ToolReasoning,
) {
    use dekopon_agent::memory::{Item, Reasoning};
    let mut original = Vec::with_capacity(captured.original.len());
    let keep = match reasoning {
        ToolReasoning::Keep => true,
        ToolReasoning::Drop => false,
    };
    let mut pending = Vec::new();
    let mut boundary = false;
    for item in captured.original.drain(..) {
        match item {
            Item::Reasoning(Reasoning::Opaque { .. }) if keep => {
                pending.push(item);
                continue;
            }
            Item::Assistant(_) | Item::Reasoning(_) | Item::Step => {
                pending.clear();
                boundary = matches!(original.last(), Some(Item::Exchange(_)));
                continue;
            }
            Item::Exchange(_) => {
                if boundary && pending.is_empty() {
                    original.push(Item::Step);
                }
                original.append(&mut pending);
            }
            Item::Instruction(_)
            | Item::Quote(_)
            | Item::User(_)
            | Item::Steer(_)
            | Item::Asset(_) => pending.clear(),
        }
        original.push(item);
        boundary = false;
    }
    captured.original = original;
}

fn route_model_key(model: &ModelConfig) -> dekopon_model::model::ModelKey {
    use dekopon_model::model::{Backend, ModelKey};
    let backend = match model {
        ModelConfig::ChatgptSubscription { .. } => Backend::Codex,
        ModelConfig::OpenaiCompatible { .. } => Backend::OpenAiCompatible,
        ModelConfig::Bedrock { .. } => Backend::Bedrock,
        ModelConfig::Openrouter { .. } => Backend::OpenRouter,
        ModelConfig::Anthropic { .. } => Backend::Anthropic,
    };
    ModelKey::new(backend, model.vendor_model())
}

async fn end_reply(
    runner: &SessionRunner,
    message: &InboundMessage,
    progress: &mut ProgressPolicy,
    cancellation: &SessionCancellation,
    terminal: Terminal,
) -> Delivery {
    let answered = match &terminal {
        Terminal::Answered(reply) => Some(crate::summary::excerpt(&reply.text)),
        Terminal::Question(task) => Some(crate::summary::excerpt(&task.question.question)),
        Terminal::Stopped(cause) => Some(crate::summary::excerpt(&cause.line())),
        Terminal::Failed(line) => Some(crate::summary::excerpt(line)),
        Terminal::Silent => None,
    };
    cancellation.retired().await;
    let mut delivery = progress.terminal(terminal).await;
    crate::summary::reply(delivery.retained_excerpt.take().or(answered), &delivery);
    runner
        .gate
        .reply_posted(&admission_key(message), cancellation);
    delivery
}

async fn deliver_stop(
    runner: &SessionRunner,
    keys: &[ConversationKey],
    message: &InboundMessage,
    progress: &mut ProgressPolicy,
    cancellation: &SessionCancellation,
) -> CancelSource {
    tracing::info!(
        name: "gateway.turn.cancelled",
        "gateway.turn.cancelled"
    );
    let by = cancellation.source().unwrap_or(CancelSource::Operator);
    let terminal = match by {
        CancelSource::Restart => progress.restarted(),
        CancelSource::User { .. } | CancelSource::Operator | CancelSource::Budget { .. } => {
            remember_stop(runner, keys, StopCause::Cancelled(by))
        }
    };
    if end_reply(runner, message, progress, cancellation, terminal)
        .await
        .accepted()
    {
        reply_delivered(MessageOutcome::Cancelled);
    }
    by
}

fn shown_part(progress: &ProgressPolicy) -> running::Shown {
    running::Shown::answer(progress.shown_answer(), progress.restart_line())
}

async fn cut(turn: &Arc<TurnFile>, shown: running::Shown) -> Ended {
    let turn = Arc::clone(turn);
    running::in_file(move || turn.cut(shown)).await;
    Ended {
        stopped_by: Some(CancelSource::Restart),
        ..MessageOutcome::Cancelled.into()
    }
}

struct StoppedTurn<'a> {
    by: CancelSource,
    participant: Option<&'a SessionParticipant>,
    posts: slack_history::Posts,
    deferred: Deferred,
    delivery: DeliveryDisposition,
}

struct Refused<'a> {
    refusal: &'a Refusal,
    at: SystemTime,
}

enum Postponed {
    Waits {
        until: SystemTime,
        line: Option<String>,
    },
    Ends(String),
}

async fn postponed(
    ticket: &crate::wake::DeliveryTicket,
    &Refused { refusal, at }: &Refused<'_>,
    reoffer_news: Option<Duration>,
) -> Option<Postponed> {
    let (promised, waited) = ticket.promised().await?;
    match (refusal.retry, promised.announced(), waited) {
        (Retry::After(wait), Announced::Silent, _)
        | (Retry::After(wait), Announced::InChat, Some(WaitLine::Said)) => Some(Postponed::Waits {
            until: at + wait,
            line: None,
        }),
        (Retry::After(wait), Announced::InChat, Some(WaitLine::Owed) | None) => {
            Some(Postponed::Waits {
                until: at + wait,
                line: Some(promised.waits(refusal)),
            })
        }
        (Retry::Never, Announced::InChat, _) => Some(match reoffer_news {
            Some(delay) => Postponed::Waits {
                until: at + delay,
                line: (waited != Some(WaitLine::Said)).then(|| promised.ends(refusal)),
            },
            None => Postponed::Ends(promised.ends(refusal)),
        }),
        (Retry::Never, Announced::Silent, _) => None,
    }
}

async fn settle_refused(
    runner: &SessionRunner,
    driver: &Arc<dyn ChatDriver>,
    joined: Vec<JoinedEnding>,
    refused: Option<&Refused<'_>>,
) {
    for JoinedEnding { id, reply, ticket } in joined {
        runner.jobs.report_refused(id);
        let Some(refused) = refused else { continue };
        let delivery = match postponed(&ticket, refused, None).await {
            Some(Postponed::Waits { until, line }) => {
                let said = match &line {
                    Some(line) => post(driver, &reply, line).await.may_have_landed(),
                    None => true,
                };
                DeliveryDisposition::OverBudget {
                    until,
                    line: if said { WaitLine::Said } else { WaitLine::Owed },
                }
            }
            Some(Postponed::Ends(_)) | None => DeliveryDisposition::Rejected,
        };
        if let Ok(Err(crate::store::StoreFailed)) = offload(move || ticket.settle(delivery)).await {
            dekopon_core::warn_event!(event: "gateway_job_record_failed", class: "store-failed");
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum WatchNews {
    None,
    Waiting,
    Admitted,
}

fn stop_delivery(
    runner: &SessionRunner,
    turn: &TurnFile,
    by: CancelSource,
    progress: &ProgressPolicy,
    news: WatchNews,
) -> DeliveryDisposition {
    if news == WatchNews::Waiting {
        return DeliveryDisposition::Rejected;
    }
    if let CancelSource::Budget { .. } = by {
        let Endings {
            opening, joined, ..
        } = std::mem::take(&mut *turn.endings.lock());
        for job in joined {
            runner.jobs.report_refused(job.id);
        }
        if !opening.files().is_empty() {
            return if opening.alone()
                || news == WatchNews::Admitted
                || progress.shown_answer().is_some()
            {
                DeliveryDisposition::Unread
            } else {
                DeliveryDisposition::Rejected
            };
        }
    }
    unposted_reminder(progress)
}

fn unposted_reminder(progress: &ProgressPolicy) -> DeliveryDisposition {
    progress
        .take_unposted_reminder()
        .map_or(DeliveryDisposition::Handled, DeliveryDisposition::Unposted)
}

async fn stopped(
    runner: &SessionRunner,
    route: &BoundRoute,
    key: &ConversationKey,
    message: &InboundMessage,
    progress: &ProgressPolicy,
    turn: StoppedTurn<'_>,
) -> Ended {
    let StoppedTurn {
        by,
        participant,
        posts,
        mut deferred,
        delivery,
    } = turn;
    slack_history::keep_reply(
        runner,
        route,
        slack_history::Room {
            key,
            message,
            participant,
            posts: &posts,
        },
        &mut deferred,
        &slack_history::Previews::default(),
        progress.accepted_text().as_deref(),
    )
    .await;
    Ended {
        deferred,
        stopped_by: Some(by),
        delivery,
        ..MessageOutcome::Cancelled.into()
    }
}

pub(crate) fn reply_delivered(outcome: MessageOutcome) {
    tracing::info!(
        name: "reply.delivered",
        target: "dekopon_gatewayd::audit",
        { audit.event = "reply.delivered", outcome = outcome.label() },
        "reply.delivered"
    );
}

pub(crate) fn durable_home(
    route: &BoundRoute,
    message: &InboundMessage,
) -> Option<crate::store::ConversationKey> {
    if !route.stores_memory() {
        return None;
    }
    let transport = message.transport.parse().ok()?;
    Some(crate::store::ConversationKey::of(
        &transport,
        &message.conversation,
    ))
}

async fn personal_settings(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
    principal: Option<&PrincipalId>,
    key: &ConversationKey,
) -> Result<(Overrides, Option<crate::routes::MountedModel>), crate::store::StoreFailed> {
    if !matches!(
        message.transport_kind,
        ChatTransportKind::Slack | ChatTransportKind::Discord
    ) {
        return Ok(Default::default());
    }
    let (Some(store), Some(principal)) = (&runner.durable, principal) else {
        return Ok(Default::default());
    };
    let private = message.transport_kind == ChatTransportKind::Slack
        && message.conversation.kind == ConversationKind::DirectMessage
        && match message.message_id {
            MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Job { .. }
            | MessageId::Subagent { .. }
            | MessageId::Wake { .. }
            | MessageId::Resumed(_) => true,
            MessageId::Follow(..) | MessageId::Untagged(_) | MessageId::Github(_) => false,
        };
    let native = message.message_id.native_id();
    let thread = message
        .conversation
        .thread
        .as_deref()
        .filter(|_| private && !route.thread_models.is_empty())
        .map(|root| PrivateThread {
            stem: key.journal_stem(),
            turn: match native {
                Some(id) if id == root => ThreadTurn::Opening(route.model.clone()),
                Some(_) => ThreadTurn::Reply,
                None => ThreadTurn::Background,
            },
            choices: Arc::clone(&route.thread_models),
        });
    let threaded = thread.is_some();
    if !threaded && native.is_none() {
        return Ok(Default::default());
    }
    let store = Arc::clone(store);
    let principal = principal.clone();
    let agent = route.agent.clone();
    let result = offload(move || {
        if let Some(thread) = thread {
            return store.thread_settings(&principal, &agent, &thread);
        }
        let mut overrides = store.settings(&principal, &agent)?;
        if !private {
            overrides.retain_footer();
        }
        Ok((overrides, None))
    })
    .await
    .unwrap_or_else(|error| {
        dekopon_core::warn_event!(
            event: "personal_settings_read_task_failed",
            class: dekopon_core::TaskOutcome::from(error).category()
        );
        Err(crate::store::StoreFailed)
    });
    if threaded {
        let (overrides, model) = result?;
        Ok((
            overrides,
            model.filter(|model| model.name() != route.model.name()),
        ))
    } else {
        Ok(result.unwrap_or_default())
    }
}

async fn saved_progress_detail(
    runner: &SessionRunner,
    route: &BoundRoute,
    message: &InboundMessage,
    principal: Option<&PrincipalId>,
) -> Option<ProgressDetail> {
    if message.transport_kind != ChatTransportKind::Slack {
        return None;
    }
    let owner = Owner::of(&message.transport, &message.conversation, principal)?;
    let store = Arc::clone(runner.durable.as_ref()?);
    let agent = route.agent.clone();
    match offload(move || store.settings(owner, &agent)).await {
        Ok(Ok(overrides)) => overrides.progress_detail(),
        Ok(Err(crate::store::StoreFailed)) => None,
        Err(error) => {
            dekopon_core::warn_event!(
                event: "progress_detail_read_task_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            );
            None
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

async fn release_thread_ownership(runner: &SessionRunner, message: &InboundMessage) {
    let Some(claim) = message.thread_claim() else {
        return;
    };
    if let Some(ownership) = runner.thread_ownership.get(&message.transport) {
        ownership.release_thread(&claim);
    }
    if let Some(key) = store_key(message) {
        persist_ownership(runner, key, crate::store::Change::Release(claim)).await;
    }
}

async fn revoke_thread_ownership(runner: &SessionRunner, message: &InboundMessage) {
    let Some(claim) = message.thread_claim() else {
        return;
    };
    if let Some(ownership) = runner.thread_ownership.get(&message.transport) {
        ownership.revoke(&claim);
    }
    if let Some(key) = store_key(message) {
        persist_ownership(runner, key, crate::store::Change::Revoke(claim)).await;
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
    connect_through(&runner.broker, route, message).await
}

async fn connect_through(
    broker: &ResolvedBroker,
    route: &BoundRoute,
    message: &InboundMessage,
) -> Result<BrokerLeg, SessionError> {
    BrokerLeg::connect(broker.leg_client()?, Some(chat_claim(route, message)?))
        .await
        .map_err(SessionError::from)
}

fn chat_claim(route: &BoundRoute, message: &InboundMessage) -> Result<Attestation, SessionError> {
    chat_claim_for(route, message, message.subject.clone())
}

fn rejected_comment(reason: &'static str, refusal: Option<&SessionRefusal>) -> Ended {
    tracing::info!(
        name: "gateway.turn.rejected",
        { audit.event = "gateway.turn.rejected",
        reason,
        ?refusal },
        "gateway.turn.rejected"
    );
    Ended {
        delivery: DeliveryDisposition::Handled,
        ..MessageOutcome::Unauthorized.into()
    }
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
                    Some(DeliveryIdentity::new(batch.lead().delivery.as_str()))
                }
                MessageId::Native(id)
                | MessageId::QuestionAnswer(crate::transport::QuestionAnswer { id, .. })
                | MessageId::Follow(id, _)
                | MessageId::Untagged(id) => Some(DeliveryIdentity::new(id)),
                MessageId::Resumed(resumed) => resumed.origin.delivery().map(DeliveryIdentity::new),
                MessageId::Subagent { .. } | MessageId::Wake { .. } | MessageId::Job { .. } => None,
            },
            github: match &message.message_id {
                MessageId::Github(batch) => Some((**batch).clone()),
                MessageId::Resumed(resumed) => resumed.origin.batch().cloned(),
                MessageId::Native(_)
                | MessageId::Subagent { .. }
                | MessageId::QuestionAnswer(_)
                | MessageId::Follow(..)
                | MessageId::Untagged(_)
                | MessageId::Wake { .. }
                | MessageId::Job { .. } => None,
            },
            trigger: message.message_id.trigger(),
        },
    );
    claim.comment = message.comment.clone();
    Ok(claim)
}

pub(crate) enum OutsideReply {
    Text(String),
    Literal(String),
}

impl OutsideReply {
    pub(crate) fn text(text: &str) -> Self {
        Self::Text(bound_outbound(text))
    }
}

pub(crate) async fn answer_outside_session(
    driver: &Arc<dyn ChatDriver>,
    message: &InboundMessage,
    text: &str,
) {
    deliver_outside_session(driver, message, OutsideReply::text(text)).await;
}

pub(crate) async fn deliver_outside_session(
    driver: &Arc<dyn ChatDriver>,
    message: &InboundMessage,
    reply: OutsideReply,
) {
    let delivery = match reply {
        OutsideReply::Text(text) => {
            Delivery::send(&**driver, &message.reply, OutboundReply::text(text)).await
        }
        OutsideReply::Literal(text) => {
            let reply = OutboundReply::text(text);
            match driver.text_posts(&reply) {
                Some(posts) => Delivery::single(
                    posts.post_literal(&message.reply).await,
                    message.reply.service(),
                ),
                None => Delivery::send(&**driver, &message.reply, reply).await,
            }
        }
    };
    let outcome = if delivery.accepted() {
        MessageOutcome::Answered
    } else {
        MessageOutcome::ReplyFailed
    };
    message.tracking.finished(outcome);
}

async fn answer(driver: &Arc<dyn ChatDriver>, message: &InboundMessage, text: &str) -> bool {
    post(driver, &message.reply, text).await.accepted()
}

async fn post(driver: &Arc<dyn ChatDriver>, reply: &ReplyTarget, text: &str) -> Delivery {
    let delivery =
        Delivery::send(&**driver, reply, OutboundReply::text(bound_outbound(text))).await;
    crate::summary::reply(Some(crate::summary::excerpt(text)), &delivery);
    delivery
}

async fn post_failure(
    driver: &Arc<dyn ChatDriver>,
    message: &InboundMessage,
    text: &str,
) -> DeliveryDisposition {
    let text = message.reply.bound_to_one_message(text);
    let posted = post(driver, &message.reply, &text).await;
    if posted.accepted() {
        reply_delivered(MessageOutcome::Failed);
    }
    settled_post(&posted)
}

fn settled_post(posted: &Delivery) -> DeliveryDisposition {
    if posted.may_have_landed() {
        DeliveryDisposition::Handled
    } else {
        DeliveryDisposition::Rejected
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
}

impl SessionError {
    fn model_unavailable(&self) -> bool {
        use dekopon_model::error::InferenceErrorKind;
        match self {
            Self::Model(error) | Self::Prompt(PromptError::Model(error)) => match error.kind() {
                InferenceErrorKind::Provider
                | InferenceErrorKind::Transport
                | InferenceErrorKind::Authentication
                | InferenceErrorKind::RateLimited => true,
                InferenceErrorKind::InvalidRequest
                | InferenceErrorKind::Declined
                | InferenceErrorKind::Protocol
                | InferenceErrorKind::Attachment
                | InferenceErrorKind::DeadlineExceeded
                | InferenceErrorKind::Cancelled
                | InferenceErrorKind::OverBudget
                | InferenceErrorKind::Unsaved => false,
            },
            Self::BrokerClient(_)
            | Self::BrokerLeg(_)
            | Self::TransportId(_)
            | Self::ModelCredential(_)
            | Self::Prompt(_) => false,
        }
    }

    pub fn category(&self) -> &'static str {
        match self {
            Self::BrokerClient(_) => "broker-client",
            Self::BrokerLeg(_) => "broker-leg",
            Self::TransportId(_) => "transport-id",
            Self::Model(error) | Self::Prompt(PromptError::Model(error)) => error.kind().as_str(),
            Self::ModelCredential(_) => "model-credential",
            Self::Prompt(error) => error.telemetry_kind(),
        }
    }

    fn upstream(&self) -> dekopon_model::error::UpstreamFields<'_> {
        match self {
            Self::Model(error) | Self::Prompt(PromptError::Model(error)) => error.upstream(),
            Self::BrokerClient(_)
            | Self::BrokerLeg(_)
            | Self::TransportId(_)
            | Self::ModelCredential(_)
            | Self::Prompt(_) => Default::default(),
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
                client @ (ModelClient::Anthropic(_)
                | ModelClient::Bedrock(_)
                | ModelClient::OpenAiCompatible(_)
                | ModelClient::Codex(_)) => client,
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
        let refresh_client = dekopon_model_auth::chatgpt::RefreshClient::new(
            dekopon_model::egress_client(Duration::from_secs(2), &[]).unwrap(),
            Duration::from_secs(2),
        );
        let adopted = runtime
            .block_on(credential.force_refresh(
                &refresh_client,
                &dekopon_core::Redacted::new("synthetic".to_owned()),
            ))
            .unwrap();
        assert_eq!(
            adopted.refresh,
            Some(dekopon_model_auth::chatgpt::RefreshOutcome::Adopted)
        );
        assert_eq!(
            runtime
                .block_on(
                    factory
                        .chatgpt_credential(Some(&path))
                        .unwrap()
                        .current(&refresh_client)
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
        let participant = SessionParticipant {
            principal: "mapped-participant-with-a-longer-name".parse().unwrap(),
            github_login: None,
        };
        let delivery = companion(Opening::Previous(PreviousTurn::UndeliveredFiles(
            dekopon_agent::arrival::UndeliveredFiles {
                failed: (1..=11)
                    .map(|n| format!("asset-{n}.png (chat-asset:{n})"))
                    .collect(),
                unconfirmed: Vec::new(),
            },
        )))
        .unwrap();
        assert!(delivery.contains("asset-10.png (chat-asset:10) and 1 more. Sent"));
        let stop = companion(Opening::Previous(StopCause::MaxSteps.notice())).unwrap();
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
            participant: Some(&participant),
            delivery: Some(&delivery),
            stop: Some(&stop),
        }
        .inventory(
            &text,
            &registered,
            asset::NativeInputs::ALL,
            asset::TextReader::AssetCat,
            path,
        );
        assert_eq!(bound_inbound(&prompt), prompt);
        assert!(prompt.len() <= MAX_INBOUND_TEXT_BYTES);
        assert!(!prompt.contains("[message truncated by the gateway]"));
        assert!(prompt.starts_with(
            "[gateway: authenticated participant: mapped-participant-with-a-longer-name]\n"
        ));
        assert!(prompt.contains(
            "chat-asset:199 — file-199.png (image/png, 1 KB) — attached to this message\n  chat-asset:200 — file-200.png (image/png, 1 KB) — attached to this message"
        ));
        assert!(
            prompt.ends_with(
                "Call fetch_chat_asset with the number to look at an image or document.]"
            )
        );
        match path {
            InventoryPath::Turn | InventoryPath::Follow => {
                assert!(prompt.contains(&delivery));
                assert!(prompt.contains(&stop));
            }
            InventoryPath::Steer => {
                assert!(prompt.contains("[gateway: sent while you were working, +123s]"));
                assert!(!prompt.contains(&delivery));
                assert!(!prompt.contains(&stop));
            }
        }
    }

    #[test]
    fn a_message_near_the_limit_keeps_arrivals_in_a_shrunken_note() {
        let mut registered = registered();
        registered.arrived = vec![200];
        let participant = SessionParticipant {
            principal: "mapped-participant".parse().unwrap(),
            github_login: Some(dekopon_core::github::GithubLogin::new("alice-dev").unwrap()),
        };
        let expected_note = "\n  199 older files, chat-asset:1 to chat-asset:199, are not listed for space.\n  chat-asset:200 — file-200.png (image/png, 1 KB) — attached to this message";
        let text = "x".repeat(
            MAX_INBOUND_TEXT_BYTES
                - attribution_header(Some(&participant)).len()
                - 2
                - expected_note.len(),
        );
        let prompt = PromptFrame {
            inventory: None,
            participant: Some(&participant),
            delivery: None,
            stop: None,
        }
        .inventory(
            &text,
            &registered,
            asset::NativeInputs::ALL,
            asset::TextReader::AssetCat,
            InventoryPath::Turn,
        );
        assert_eq!(
            prompt,
            format!(
                "{}{}\n\n{expected_note}",
                attribution_header(Some(&participant)),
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
