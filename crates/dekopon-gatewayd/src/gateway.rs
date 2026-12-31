use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::Future,
    sync::Arc,
    time::{Duration, SystemTime},
};

use arc_swap::ArcSwap;
use dekopon_broker_protocol::{
    BrokerClient, ChatTransportKind, ClientError, Conversation, ConversationKind, FolderPath,
    Generation, GenerationOutcome,
    gateway_control::{ConfigFile, ServingConfig},
};
use dekopon_concurrency::offload;
use dekopon_core::{
    AgentId, MAX_RENDERED_PROBLEMS, PrincipalId, Subject, bounded_problems, error_chain,
    github::GithubBatch,
};
use dekopon_model_proxy::{CurrentProxy, ModelProxy};
use dekopon_model_token_governor::Metering;
use serde::Deserialize as _;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use tokio::{sync::watch, task::JoinSet, time::timeout_at};
use tracing::Instrument as _;

use crate::{
    Candidate, GatewaydError, ServeOutcome,
    calls::{LiveCalls, TurnCalls},
    collection,
    config::{self, GithubEvent},
    follow, jobs, observe_session,
    routes::RoutingTable,
    session::{self, CancelOutcome, MessageOutcome, OutsideReply, SessionRunner},
    spawn_tick,
    store::{MailAddress, MailStore, StoreFailed},
    transport::{
        self, CancelRequest, ChatDriver, InboundMessage, MessageId, StopPlace, TransportEvent,
        TransportIdentity,
        slack::question::{Resolution, Settled, Shown},
    },
    via_label, wake,
};

pub(crate) mod quiet;
mod reload;
pub(crate) mod stop;

pub(crate) struct Exit {
    outcome: ServeOutcome,
    store: Option<crate::store::FatalWatch>,
    deadline: tokio::time::Instant,
}

impl Exit {
    pub(crate) async fn finish(self) -> ServeOutcome {
        if self.outcome.is_clean()
            && let Some(store) = self.store
        {
            match timeout_at(self.deadline, store.released()).await {
                Ok(Ok(())) => {}
                Ok(Err(cause)) => return ServeOutcome::StoreFailed(cause),
                Err(_elapsed) => {
                    return ServeOutcome::StoreFailed(crate::StoreError::ShutdownTimeout);
                }
            }
        }
        self.outcome
    }
}

pub(crate) struct Gateway {
    runner: Arc<SessionRunner>,
    active: Arc<ArcSwap<ServingGeneration>>,
    reload: Option<ReloadState>,
    reloading: JoinSet<GatewaydError>,
    identities: Arc<BTreeMap<String, TransportIdentity>>,
    drivers: Arc<BTreeMap<String, Arc<dyn ChatDriver>>>,
    durable: Option<Arc<crate::store::DurableStore>>,
    store_fatal: Option<crate::store::FatalWatch>,
    replay: Option<wake::Replay>,
    cut: session::CutTurns,
    recovering: BTreeMap<String, BTreeMap<String, DiscordRecovery>>,
    calls: Option<Arc<LiveCalls>>,
    quiet: Option<quiet::QuietWatch>,
    #[cfg(test)]
    pub(crate) after_input: std::collections::VecDeque<tokio::sync::oneshot::Receiver<()>>,
}

struct DiscordRecovery {
    line: Arc<transport::marks::Line>,
    wakes: Vec<wake::Delivery>,
    jobs: Vec<wake::JobNotice>,
}

struct Stopped {
    running: CancelOutcome,
    cancelled: BTreeMap<String, session::StoppedAnswer>,
    dropped: Vec<InboundMessage>,
    jobs: Vec<jobs::StoppedJob>,
    still_ending: bool,
    questions: usize,
}

pub(crate) struct StopEffects {
    retired: jobs::Retire,
    edits: Vec<serde_json::Value>,
    leave: Option<Leave>,
    waiting: Option<Arc<transport::marks::Marks>>,
    pub(crate) saving: watch::Sender<()>,
    line: Option<Arc<transport::marks::Line>>,
}

impl StopEffects {
    pub(crate) fn new(line: Option<Arc<transport::marks::Line>>) -> Self {
        Self {
            retired: jobs::Retire::default(),
            edits: Vec::new(),
            leave: None,
            waiting: None,
            saving: watch::Sender::new(()),
            line,
        }
    }

    pub(crate) fn stop_jobs(
        &mut self,
        jobs: &jobs::Jobs,
        request: &CancelRequest,
        scope: transport::OwnerStop,
    ) -> Vec<jobs::StoppedJob> {
        let (stopped, untold) = jobs.cancel_owner_work(request, scope);
        self.retired.append(jobs.keep_untold_stops(untold));
        stopped
    }

    pub(crate) fn finish(self) -> Option<impl Future<Output = ()>> {
        if self.retired.is_empty() && self.leave.is_none() {
            return None;
        }
        let write = offload(move || {
            drop(self.retired);
            // A queued request has no turn file, so its read-back mark must survive a kill at commit.
            if let Some(marks) = self.waiting {
                match marks.flush() {
                    Ok(()) | Err(StoreFailed) => {}
                }
            }
            if let Some(leave) = self.leave {
                leave.persist();
            }
            // Even if shutdown drops the reply task, dropping the line settles its mark.
            drop(self.line);
            drop(self.saving);
        });
        Some(async move {
            if let Err(error) = write.await {
                dekopon_core::warn_event!(
                    event: "gateway_job_file_failed",
                    class: dekopon_core::TaskOutcome::from(error).category(),
                    operation = "retire"
                );
            }
        })
    }
}

enum FollowAtStop {
    Absent,
    OutsideInvitation,
    Current(u64),
}

impl Stopped {
    fn had_work(&self) -> bool {
        match self.running {
            CancelOutcome::Cancelled
            | CancelOutcome::AlreadyCancelled
            | CancelOutcome::FinishingStream
            | CancelOutcome::Completing => true,
            CancelOutcome::NoSession | CancelOutcome::OtherSubject => self.still_ending,
        }
    }

    fn needs_answer(&self) -> bool {
        !self.running.turn_answers()
            && (!self.dropped.is_empty() || !self.jobs.is_empty() || self.questions != 0)
    }

    fn answer_under(self) -> Option<InboundMessage> {
        let job = self.jobs.into_iter().next_back();
        self.dropped
            .into_iter()
            .next()
            .or_else(|| job.map(jobs::StoppedJob::into_message))
    }

    fn by_thread(self) -> Option<(String, Vec<InboundMessage>)> {
        const SHOWN: usize = 5;
        let mut quiet = BTreeMap::new();
        for message in self.dropped {
            let thread = message.conversation.key();
            if !self.cancelled.contains_key(&thread) {
                quiet.entry(thread).or_insert(message);
            }
        }
        let answers = self.cancelled.len() + quiet.len();
        let jobs = self.jobs.len();
        let mut names: Vec<_> = self
            .cancelled
            .values()
            .map(|answer| {
                let mut line = format!("• \"{}\"", answer.request);
                answer.children.describe(&mut line);
                line
            })
            .chain(
                quiet
                    .values()
                    .map(|message| format!("• \"{}\"", stop::request_name(message))),
            )
            .take(SHOWN)
            .collect();
        for job in self.jobs {
            if names.len() < SHOWN {
                let mut line = format!("• {}", stop::job_name(job.id, &job.script));
                job.children.describe(&mut line);
                names.push(line);
            }
            let message = job.into_message();
            let thread = message.conversation.key();
            if !self.cancelled.contains_key(&thread) {
                quiet.entry(thread).or_insert(message);
            }
        }
        if answers + jobs > SHOWN {
            names.push(format!("and {} more", answers + jobs - SHOWN));
        }
        let count = |number: usize, noun: &str| {
            let plural = if number == 1 { "" } else { "s" };
            (number != 0).then(|| format!("{number} {noun}{plural}"))
        };
        let ended: Vec<_> = [count(answers, "answer"), count(jobs, "job")]
            .into_iter()
            .flatten()
            .collect();
        let sentences: Vec<_> = [
            count(self.questions, "question").map(|questions| format!("Closed {questions}.")),
            (!ended.is_empty()).then(|| "Anything I already did was not undone.".to_owned()),
        ]
        .into_iter()
        .flatten()
        .collect();
        if sentences.is_empty() {
            return None;
        }
        let mut summary = sentences.join(" ");
        if !ended.is_empty() {
            summary = format!(
                "Stopped {}:\n{}\n{summary}",
                ended.join(" and "),
                names.join("\n")
            );
        }
        Some((summary, quiet.into_values().collect()))
    }
}

const THREAD_EXIT_TIMEOUT: Duration = Duration::from_secs(1);

fn observe_tick(result: Result<wake::TickEnd, tokio::task::JoinError>) -> Option<wake::Delivery> {
    match result {
        Ok(wake::TickEnd {
            result: wake::TickResult::Fired(delivery),
            ..
        }) => Some(*delivery),
        Ok(wake::TickEnd {
            wake,
            result: wake::TickResult::Panicked,
        }) => {
            dekopon_core::error_event!(
                event: "gateway_wake_task_failed",
                class: "panicked",
                wake.id = %wake
            );
            None
        }
        Ok(wake::TickEnd {
            result: wake::TickResult::Rearmed | wake::TickResult::Skipped | wake::TickResult::Gone,
            ..
        }) => None,
        Err(error) => {
            dekopon_core::error_event!(
                event: "gateway_wake_task_failed",
                class: dekopon_core::TaskOutcome::from_join_error(error).category()
            );
            None
        }
    }
}

struct ShownChoice {
    driver: Arc<dyn ChatDriver>,
    generation: Arc<ServingGeneration>,
    shown: Shown,
}

async fn close_question(driver: Arc<dyn ChatDriver>, edit: serde_json::Value) {
    if let Some(slack) = driver.slack() {
        slack.close_question(edit).await;
    }
}

async fn drain_sessions(
    ticks: &mut JoinSet<wake::TickEnd>,
    sessions: &mut JoinSet<()>,
    controls: &mut JoinSet<()>,
) {
    while let Some(result) = ticks.join_next().await {
        drop(observe_tick(result));
    }
    while let Some(result) = sessions.join_next().await {
        observe_session(result);
    }
    while let Some(result) = controls.join_next().await {
        observe_session(result);
    }
}

#[derive(Clone)]
pub(crate) struct ServingGeneration {
    pub(crate) routes: Arc<RoutingTable>,
    stop_words: Arc<Vec<String>>,
    proxy: Option<Arc<ModelProxy>>,
    pub(crate) config: ServingConfig,
    people: Arc<BTreeSet<PrincipalId>>,
    _digest: String,
}

impl ServingGeneration {
    pub(crate) fn has_mailbox(&self, address: &MailAddress) -> bool {
        self.people.contains(&address.principal) && self.routed_agents().contains(&address.agent)
    }

    fn routed_agents(&self) -> BTreeSet<&AgentId> {
        let routes = self.routes.routes();
        routes.map(|route| &route.agent).collect()
    }

    pub(crate) fn other_mailboxes(&self, than: &MailAddress) -> Vec<MailAddress> {
        let agents = self.routed_agents();
        let (own, others): (Vec<_>, Vec<_>) = self
            .people
            .iter()
            .flat_map(|principal| {
                agents.iter().map(|agent| MailAddress {
                    agent: (*agent).clone(),
                    principal: principal.clone(),
                })
            })
            .filter(|address| address != than)
            .partition(|address| address.principal == than.principal);
        own.into_iter().chain(others).collect()
    }

    pub(crate) fn serving(&self, calls: Option<&Arc<LiveCalls>>) -> session::Serving {
        session::Serving {
            digest: self._digest.clone(),
            calls: calls.map(|live| TurnCalls::new(Arc::clone(live), Arc::clone(&self.routes))),
            routes: Arc::clone(&self.routes),
        }
    }

    pub(crate) fn stop_cause(
        &self,
        identity: Option<&TransportIdentity>,
        control: &str,
        slack_follow: bool,
    ) -> Option<follow::LeaveCause> {
        if slack_follow && transport::is_stop_word(identity, control, &["mute".to_owned()]) {
            Some(follow::LeaveCause::Mute)
        } else {
            transport::is_stop_word(identity, control, &self.stop_words)
                .then_some(follow::LeaveCause::StopWord)
        }
    }
}

#[derive(Clone)]
pub(crate) struct CurrentGeneration(
    Arc<ArcSwap<ServingGeneration>>,
    Arc<std::sync::OnceLock<Option<Arc<follow::FollowTable>>>>,
);

impl CurrentGeneration {
    pub(crate) fn load(&self) -> Arc<ServingGeneration> {
        self.0.load_full()
    }
    pub(crate) fn boot(routes: Arc<RoutingTable>, stop_words: Arc<Vec<String>>) -> Self {
        Self(
            Arc::new(ArcSwap::from_pointee(ServingGeneration {
                routes,
                stop_words,
                proxy: None,
                config: ServingConfig::default(),
                people: Arc::default(),
                _digest: String::new(),
            })),
            Arc::default(),
        )
    }

    #[cfg(test)]
    pub(crate) fn replace_routes_for_test(&self, routes: Arc<RoutingTable>) {
        let current = self.0.load();
        self.0.store(Arc::new(ServingGeneration {
            routes,
            stop_words: Arc::clone(&current.stop_words),
            proxy: current.proxy.clone(),
            config: ServingConfig::default(),
            people: Arc::clone(&current.people),
            _digest: String::new(),
        }));
    }

    #[cfg(test)]
    pub(crate) fn replace_people_for_test(&self, people: BTreeSet<PrincipalId>) {
        self.0.store(Arc::new(ServingGeneration {
            people: Arc::new(people),
            ..(*self.load()).clone()
        }));
    }

    pub(crate) fn set_follow(&self, table: Option<Arc<follow::FollowTable>>) {
        self.1.get_or_init(|| table);
    }

    pub(crate) fn follow_table(&self) -> Option<&Arc<follow::FollowTable>> {
        self.1.get().and_then(Option::as_ref)
    }

    pub(crate) fn admits_github(
        &self,
        transport: &str,
        conversation: &Conversation,
        subject: &Subject,
        event: GithubEvent,
    ) -> bool {
        self.0
            .load()
            .routes
            .github_route(transport, conversation, subject, event)
            .is_some()
    }
}

impl CurrentProxy for CurrentGeneration {
    fn current(&self) -> Option<Arc<ModelProxy>> {
        self.0.load().proxy.clone()
    }
}

pub(crate) struct ResidentModels {
    pub(crate) credentials: Arc<session::ConfiguredModels>,
    pub(crate) proxy: Option<Arc<ModelProxy>>,
}

struct ReloadState {
    offers: Option<Arc<wake::WakeStore>>,
    active: Arc<ArcSwap<ServingGeneration>>,
    path: PathBuf,
    config: config::ResolvedConfig,
    sources: config::GatewaySources,
    gateway_digest: String,
    credentials: Arc<session::ConfiguredModels>,
    metering: Arc<Metering>,
    mail: Arc<MailStore>,
    gate: session::SessionGate,
    unsettled: Option<config::RawCandidate>,
    rejected: Option<config::RawCandidate>,
}

struct BrokerFailure(ClientError);

impl std::fmt::Display for BrokerFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use dekopon_broker_protocol::{
            ERROR_BROKER_UNAVAILABLE, ERROR_CAPACITY_EXHAUSTED, ERROR_INVALID_REQUEST,
            ERROR_UNAUTHENTICATED, ProtocolError,
        };
        let Self(error) = self;
        match error {
            ClientError::Remote { code, .. } => f.write_str(match code.as_str() {
                ERROR_BROKER_UNAVAILABLE
                | ERROR_CAPACITY_EXHAUSTED
                | ERROR_INVALID_REQUEST
                | ERROR_UNAUTHENTICATED => code,
                _ => "remote-error",
            }),
            ClientError::SocketMetadata { source }
            | ClientError::Connect { source }
            | ClientError::PeerCredentials { source }
            | ClientError::Protocol {
                source: ProtocolError::Io { source } | ProtocolError::DescriptorFlags { source },
                ..
            } => write!(f, "{error} ({:?})", source.kind()),
            ClientError::SessionRefused(_) => f.write_str("session-refused"),
            ClientError::UnsafeSocket
            | ClientError::ConnectTimeout
            | ClientError::ServerIdentity { .. }
            | ClientError::Limits(_)
            | ClientError::Protocol { .. }
            | ClientError::MalformedRefusal { .. }
            | ClientError::UnexpectedResponse => write!(f, "{error}"),
        }
    }
}

fn canonical_yaml(value: &serde_yaml::Value) -> Result<Vec<u8>, serde_json::Error> {
    fn canonical_value(value: &serde_yaml::Value) -> Result<serde_json::Value, serde_json::Error> {
        match value {
            serde_yaml::Value::Mapping(mapping) => {
                let fields = mapping
                    .iter()
                    .map(|(key, value)| {
                        Ok((
                            match key.as_str() {
                                Some(key) => key.to_owned(),
                                None => serde_json::to_string(key)?,
                            },
                            canonical_value(value)?,
                        ))
                    })
                    .collect::<Result<BTreeMap<_, _>, serde_json::Error>>()?;
                serde_json::to_value(fields)
            }
            serde_yaml::Value::Sequence(items) => {
                let items = items
                    .iter()
                    .map(canonical_value)
                    .collect::<Result<Vec<_>, _>>()?;
                serde_json::to_value(items)
            }
            serde_yaml::Value::Tagged(tagged) => {
                serde_json::to_value((tagged.tag.to_string(), canonical_value(&tagged.value)?))
            }
            serde_yaml::Value::Null
            | serde_yaml::Value::Bool(_)
            | serde_yaml::Value::Number(_)
            | serde_yaml::Value::String(_) => serde_json::to_value(value),
        }
    }
    serde_json::to_vec(&canonical_value(value)?)
}

fn canonical_catalog(bytes: &[u8]) -> Result<Vec<u8>, serde_yaml::Error> {
    let mut documents = serde_yaml::Deserializer::from_slice(bytes)
        .map(serde_yaml::Value::deserialize)
        .collect::<Result<Vec<_>, _>>()?;
    documents.retain(|document| !document.is_null());
    canonical_yaml(&serde_yaml::Value::Sequence(documents)).map_err(serde::ser::Error::custom)
}

fn serving_digest(
    candidate: &Candidate,
    broker_digest: &str,
) -> Result<String, config::ConfigError> {
    let mut hasher = Sha256::new();
    hasher.update((broker_digest.len() as u64).to_be_bytes());
    hasher.update(broker_digest.as_bytes());
    let mapping = config::merged_mapping(&candidate.sources.config)?;
    let encoded = canonical_yaml(&serde_yaml::Value::Mapping(mapping))
        .map_err(|_error| config::ConfigError::UnclassifiedSource)?;
    hasher.update((encoded.len() as u64).to_be_bytes());
    hasher.update(encoded);
    for (path, bytes) in &candidate.sources.catalog.0 {
        let effective = match (
            path == &candidate.config.catalog_path,
            path.extension().and_then(|extension| extension.to_str()),
        ) {
            (true, Some("yaml" | "yml" | "json")) => {
                canonical_catalog(bytes).map_err(|source| config::ConfigError::DecodeCatalog {
                    path: path.clone(),
                    source,
                })?
            }
            _ => bytes.clone(),
        };
        hasher.update((path.as_os_str().len() as u64).to_be_bytes());
        hasher.update(path.as_os_str().as_encoded_bytes());
        hasher.update((effective.len() as u64).to_be_bytes());
        hasher.update(effective);
    }
    for (path, digest) in &candidate.sources.ca_bundles {
        hasher.update(path.as_os_str().as_encoded_bytes());
        hasher.update(digest.bytes());
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

#[cfg(test)]
impl ServingGeneration {
    pub(crate) fn routes_for_test(&self) -> &RoutingTable {
        &self.routes
    }
}

fn unrouted(message: InboundMessage, addressed: bool) {
    let direct_message = message.conversation.kind == ConversationKind::DirectMessage;
    if addressed || direct_message {
        tracing::info!(
            name: "gateway.message.ignored",
            transport = %message.transport,
            reason = "unrouted",
            conversation.kind = message.conversation.kind.as_str(),
            conversation.container = message.conversation.container.as_deref().unwrap_or_default(),
            addressing_cause = if direct_message { "direct_message" } else { "mention" },
            "gateway.message.ignored"
        );
    } else {
        tracing::debug!(
            name: "gateway.message.ignored",
            transport = %message.transport,
            reason = "unrouted",
            conversation.kind = message.conversation.kind.as_str(),
            conversation.container = message.conversation.container.as_deref().unwrap_or_default(),
            "gateway.message.ignored"
        );
    }
    message.tracking.finished(MessageOutcome::Unrouted);
}

fn catchup_stop(message: &InboundMessage) -> CancelRequest {
    let mut request = CancelRequest::of(message);
    if message.opens_slack_thread() && message.conversation.kind == ConversationKind::DirectMessage
    {
        request.place = StopPlace::DirectMessages {
            container: message.conversation.container.clone(),
            id: message.conversation.id.clone(),
        };
    }
    request
}

pub(crate) fn reminder_signal() -> Option<tokio::signal::unix::Signal> {
    match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1()) {
        Ok(signal) => Some(signal),
        Err(error) => {
            dekopon_core::warn_event!(event: "gateway_reminder_signal_failed", class: "signal", error: &error);
            None
        }
    }
}

impl Gateway {
    #[cfg(test)]
    pub(crate) fn new(
        runner: Arc<SessionRunner>,
        routes: Arc<RoutingTable>,
        identities: Arc<BTreeMap<String, TransportIdentity>>,
        drivers: Arc<BTreeMap<String, Arc<dyn ChatDriver>>>,
        stop_words: Arc<Vec<String>>,
    ) -> Self {
        Self::serving(
            runner,
            CurrentGeneration::boot(routes, stop_words),
            identities,
            drivers,
        )
    }

    pub(crate) fn serving(
        runner: Arc<SessionRunner>,
        generation: CurrentGeneration,
        identities: Arc<BTreeMap<String, TransportIdentity>>,
        drivers: Arc<BTreeMap<String, Arc<dyn ChatDriver>>>,
    ) -> Self {
        Self {
            runner,
            active: generation.0,
            reload: None,
            reloading: JoinSet::new(),
            identities,
            drivers,
            durable: None,
            store_fatal: None,
            replay: None,
            cut: session::CutTurns::default(),
            recovering: BTreeMap::new(),
            calls: None,
            quiet: None,
            #[cfg(test)]
            after_input: Default::default(),
        }
    }

    pub(crate) fn with_quiet_watch(mut self, quiet: quiet::QuietWatch) -> Self {
        self.quiet = Some(quiet);
        self
    }

    pub(crate) fn with_live_calls(mut self, calls: Arc<LiveCalls>) -> Self {
        self.calls = Some(calls);
        self
    }

    pub(crate) fn with_durable(
        mut self,
        durable: Option<Arc<crate::store::DurableStore>>,
        store_fatal: Option<crate::store::FatalWatch>,
        replay: Option<wake::Replay>,
    ) -> Self {
        self.durable = durable;
        self.store_fatal = store_fatal;
        self.replay = replay;
        self
    }

    pub(crate) fn with_cut_turns(mut self, cut: session::CutTurns) -> Self {
        self.cut = cut;
        self
    }

    #[cfg(test)]
    pub(crate) fn seed_reload<T>(mut self, task: T) -> Self
    where
        T: Future<Output = GatewaydError> + Send + 'static,
    {
        self.reloading.spawn(task);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_reload(
        self,
        path: PathBuf,
        candidate: Candidate,
        broker_digest: String,
    ) -> Result<Self, config::ConfigError> {
        self.with_reload_owners(
            path,
            candidate,
            Generation {
                digest: broker_digest,
                outcome: GenerationOutcome::Active,
                files: Vec::new(),
                people: BTreeSet::new(),
            },
            ResidentModels {
                credentials: Arc::new(session::ConfiguredModels::default()),
                proxy: None,
            },
        )
    }

    pub(crate) fn with_reload_owners(
        mut self,
        path: PathBuf,
        candidate: Candidate,
        broker: Generation,
        owners: ResidentModels,
    ) -> Result<Self, config::ConfigError> {
        let gateway_digest = serving_digest(&candidate, &broker.digest)?;
        owners
            .credentials
            .set_active_models(&candidate.config.models);
        let sources = candidate.sources;
        self.active.store(Arc::new(ServingGeneration {
            routes: Arc::new(candidate.routes),
            stop_words: Arc::new(candidate.config.stop_words.clone()),
            proxy: owners.proxy,
            config: ServingConfig {
                gateway: candidate.files,
                broker: broker.files,
            },
            people: Arc::new(broker.people),
            _digest: gateway_digest.clone(),
        }));
        candidate.config.emit_effective_indicators();
        candidate
            .config
            .log_route_warnings(&self.active.load().routes);
        self.reload = Some(ReloadState {
            offers: self.runner.offers().cloned(),
            active: Arc::clone(&self.active),
            path,
            config: candidate.config,
            sources,
            gateway_digest,
            credentials: owners.credentials,
            metering: Arc::clone(&self.runner.metering),
            mail: Arc::clone(&self.runner.mail),
            gate: self.runner.gate.clone(),
            unsettled: None,
            rejected: None,
        });
        Ok(self)
    }

    pub(crate) fn proxy_router(&self) -> axum::Router {
        ModelProxy::router_current(CurrentGeneration(Arc::clone(&self.active), Arc::default()))
    }

    #[cfg(test)]
    pub(crate) async fn reconcile(&mut self) {
        if let Some(reload) = self.reload.as_mut() {
            reload.reconcile().await;
        }
    }

    #[cfg(test)]
    pub(crate) fn runner_for_test(&self) -> &Arc<SessionRunner> {
        &self.runner
    }

    #[cfg(test)]
    pub(crate) fn route_for_test(
        &self,
        message: &InboundMessage,
    ) -> Option<crate::routes::BoundRoute> {
        self.active.load().routes.route(message).cloned()
    }

    #[cfg(test)]
    pub(crate) fn digest_for_test(&self) -> String {
        self.active.load()._digest.clone()
    }

    #[cfg(test)]
    pub(crate) fn generation_for_test(&self) -> Arc<ServingGeneration> {
        self.active.load_full()
    }

    #[cfg(test)]
    pub(crate) fn start_with_generation_for_test(
        &self,
        sessions: &mut JoinSet<()>,
        generation: &ServingGeneration,
        message: InboundMessage,
    ) {
        self.start_session(sessions, generation, message, Default::default());
    }

    #[cfg(test)]
    pub(crate) fn snapshot_for_test(
        &self,
        message: &InboundMessage,
    ) -> Option<(crate::routes::BoundRoute, Arc<Vec<String>>)> {
        let active = self.active.load();
        Some((
            active.routes.route(message)?.clone(),
            Arc::clone(&active.stop_words),
        ))
    }

    #[cfg(test)]
    pub(crate) async fn serve(
        self,
        receiver: dekopon_concurrency::Receiver<TransportEvent>,
        shutdown: impl Future<Output = ()> + Send,
        grace: Duration,
    ) -> ServeOutcome {
        self.serve_until_stopped(receiver, shutdown, grace, reminder_signal())
            .await
            .finish()
            .await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one bounded serving select owns all event sources and shutdown"
    )]
    pub(crate) async fn serve_until_stopped<F>(
        mut self,
        mut receiver: dekopon_concurrency::Receiver<TransportEvent>,
        shutdown: F,
        grace: Duration,
        mut inspect: Option<tokio::signal::unix::Signal>,
    ) -> Exit
    where
        F: Future<Output = ()> + Send,
    {
        let mut sessions = JoinSet::new();
        let mut controls = JoinSet::new();
        let mut choices = JoinSet::new();
        let mut reloading = std::mem::take(&mut self.reloading);
        if let Some(reload) = self.reload.take() {
            reload.expire_absent_mail().await;
            reloading.spawn(async move { match reload.run().await {} });
        }
        let mut ticks = JoinSet::new();
        let mut wake_query = None;
        let mut arrivals = self.runner.jobs.take_arrivals();
        tokio::pin!(shutdown);
        let mut outcome = ServeOutcome::Shutdown;
        let mut store_fatal = self.store_fatal.take();
        let mut quiet = self.quiet.take();
        if let Some(store) = self.durable.clone()
            && let Ok(Err(crate::store::StoreFailed)) =
                offload(move || store.first_served(SystemTime::now())).await
        {
            dekopon_core::error_event!(event: "gateway_store_failed", class: "first-served");
        }
        let mut cut = std::mem::take(&mut self.cut);
        cut.retire_dropped(&mut sessions);
        for telling in cut.told {
            if let Some(driver) = self.drivers.get(telling.transport.as_str()) {
                sessions.spawn(session::tell(Arc::clone(driver), telling));
            }
        }
        let routes = Arc::clone(&self.active.load().routes);
        let mut paired = self
            .runner
            .offers()
            .map_or_else(BTreeMap::new, |store| store.paired_jobs());
        paired.retain(|_, wake| !cut.delivered.contains(wake) && !cut.wakes.contains(wake));
        let histories = self
            .calls
            .as_ref()
            .map(|calls| calls.histories.clone())
            .unwrap_or_default();
        let mut reports = self.runner.jobs.recover(histories, routes, paired).await;
        let mut matching = |anchor: &wake::Anchor| {
            let index = reports.iter().position(|notice| {
                notice.owed == wake::Owed::Turn
                    && notice
                        .report
                        .anchor()
                        .is_some_and(|job| anchor.same_thread(job))
            })?;
            Some(reports.remove(index))
        };
        let mut discord = BTreeMap::<_, Vec<_>>::new();
        for mut turn in cut.going_on {
            let ticket = matching(turn.anchor())
                .and_then(wake::JobNotice::into_note)
                .map(|(note, ticket)| {
                    turn.include_jobs(note);
                    ticket
                });
            let message = turn.inbound();
            if let Some(id) = message.discord_id()
                && let Some(marks) = self
                    .drivers
                    .get(&message.transport)
                    .and_then(|driver| driver.catchup_marks())
            {
                let line = marks.discord_line(&message.conversation, id);
                message.tracking.mark_line(Arc::clone(&line));
                let channel = message.conversation.api_channel(ChatTransportKind::Discord);
                self.recovering
                    .entry(message.transport.clone())
                    .or_default()
                    .entry(channel.to_owned())
                    .or_insert_with(|| DiscordRecovery {
                        line,
                        wakes: Vec::new(),
                        jobs: Vec::new(),
                    });
                discord
                    .entry(message.transport.clone())
                    .or_default()
                    .push((message, ticket));
            } else {
                self.start_notice(&mut sessions, message, ticket);
            }
        }
        if let Some(replay) = self.replay.take() {
            for delivery in replay.wakes {
                let fired = &delivery.fired;
                let id = fired.id();
                if fired.owes_turn() && cut.delivered.contains(&id) {
                    record_wake(move || {
                        delivery
                            .ticket
                            .settle(wake::DeliveryDisposition::Handled)
                            .map(drop)
                    })
                    .await;
                    continue;
                }
                if fired.owes_turn()
                    && cut.wakes.contains(&id)
                    && let Some(store) = self.runner.offers().cloned()
                {
                    let jobs = fired
                        .job_anchor()
                        .and_then(&mut matching)
                        .map(|notice| notice.ticket);
                    record_wake(move || store.pair_cut_wake(id, jobs)).await;
                }
                self.start_wake(&mut sessions, delivery);
            }
            for notice in replay.jobs {
                self.start_job_notice(&mut sessions, notice);
            }
        }

        for notice in reports {
            self.start_job_notice(&mut sessions, notice);
        }
        loop {
            tokio::select! {
                biased;
                () = &mut shutdown => break,
                cause = async {
                    match store_fatal.as_mut() {
                        Some(fatal) => fatal.failed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    outcome = ServeOutcome::StoreFailed(cause);
                    break;
                },
                ended = reload::reload_ended(&mut reloading) => {
                    outcome = ended;
                    break;
                },
                Some(ended) = controls.join_next(), if !controls.is_empty() => {
                    observe_session(ended);
                },
                Some(ended) = sessions.join_next(), if !sessions.is_empty() => {
                    observe_session(ended);
                },
                Some(ended) = choices.join_next(), if !choices.is_empty() => {
                    self.settle_choice(&mut sessions, &mut controls, ended);
                },
                Some(()) = async { inspect.as_mut()?.recv().await }, if wake_query.is_none() => {
                    if let Some(store) = self.runner.offers() {
                        store.report_waiting();
                    }
                },
                Some(store) = async {
                    let store = self.runner.offers()?;
                    store.check_reminders.notified().await;
                    Some(store)
                }, if wake_query.is_none() => store.resume_reminders(&self.active.load().routes),
                Some(store) = async {
                    let store = self.runner.offers()?;
                    let at = store.next_at()?;
                    if let Ok(delay) = at.duration_since(SystemTime::now()) {
                        tokio::time::sleep(delay).await;
                    }
                    Some(Arc::clone(store))
                }, if wake_query.is_none() => {
                    let routes = Arc::clone(&self.active.load().routes);
                    wake_query = Some(offload(move || {
                        store.take_due_for(SystemTime::now(), &routes).map(|due| (store, due))
                    }));
                },
                Some(result) = futures_util::future::OptionFuture::from(wake_query.as_mut()) => {
                    wake_query = None;
                    let (store, due) = match result {
                        Ok(Ok(batch)) => batch,
                        Ok(Err(crate::store::StoreFailed)) => continue,
                        Err(error) => {
                            outcome = ServeOutcome::WakeQueryFailed(error.into());
                            break;
                        }
                    };
                    for delivery in due.fired {
                        self.start_wake(&mut sessions, delivery);
                    }
                    for notice in due.jobs {
                        self.start_job_notice(&mut sessions, notice);
                    }
                    for tick in due.ticks {
                        drop(spawn_tick(&self.runner, &self.active.load().routes, self.calls.as_ref(), &store, &mut ticks, tick));
                    }
                },
                Some(result) = ticks.join_next() => {
                    if let Some(delivery) = observe_tick(result) {
                        self.start_wake(&mut sessions, delivery);
                    }
                },
                () = self.runner.gate.untagged_due() => {
                    self.start_untagged(&mut sessions, tokio::time::Instant::now());
                },
                Some(arrived) = arrivals.recv() => match arrived {
                    jobs::Arrived::Finished(message, ticket) => self.start_notice(&mut sessions, message, ticket),
                    jobs::Arrived::Asked(question) => self.start_question(&mut sessions, question),
                },
                event = receiver.recv(), if controls.len() < crate::INBOUND_BUFFER => {
                    let Some(event) = event else {
                        outcome = ServeOutcome::TransportsLost;
                        break;
                    };
                    match event {
                        #[cfg(test)]
                        TransportEvent::Probe(reply) => {
                            reply.send(transport::PendingDelivery {
                                chats: self.drivers.values().filter_map(|driver| driver.catchup_marks())
                                    .map(|marks| marks.pending_chats()).sum(),
                                sessions: sessions.len(),
                                controls: controls.len(),
                                choices: choices.len(),
                                untagged: self.runner.gate.holds_untagged(),
                            }).expect("the transport is waiting for its probe");
                        }
                        TransportEvent::Connected { name, identity } => {
                            if let Some(turns) = discord.remove(&name) {
                                for (message, ticket) in turns {
                                    let channel = message.conversation.api_channel(ChatTransportKind::Discord).to_owned();
                                    self.start_notice(&mut sessions, message, ticket);
                                    self.release_deliveries(&mut sessions, &name, &channel);
                                }
                            }
                            Arc::make_mut(&mut self.identities).insert(name, identity);
                        }
                        TransportEvent::Message(message) => {
                            let received = message.receive_span.clone();
                            received.in_scope(|| {
                                self.dispatch(&mut sessions, *message);
                            });
                        }
                        TransportEvent::Catchup { transport, chat, opened, lines } => {
                            self.dispatch_catchup(&mut sessions, &chat, lines);
                            self.open_caught_up_chat(&mut sessions, &transport, &chat, opened);
                            self.release_deliveries(&mut sessions, &transport, &chat.channel);
                        }
                        TransportEvent::LateForward(late) => {
                            if let Err(late) = self.runner.gate.enrich(late) {
                                late.unheld();
                            }
                        }
                        TransportEvent::Delivery(message, ticket) => {
                            let received = message.receive_span.clone();
                            received.in_scope(|| {
                                self.dispatch_delivery(&mut sessions, *message, ticket);
                            });
                        }
                        TransportEvent::FollowLeave { transport, conversation, subject, invitation, received_at, received } => {
                            received.in_scope(|| {
                                self.thumbs_down(&mut controls, (&transport, &conversation, &subject), invitation, received_at);
                            });
                        }
                        TransportEvent::Question(press) => {
                            let Some(driver) = self.drivers.get(&press.transport).cloned() else { continue };
                            let Some(slack) = driver.slack() else { continue };
                            let received = press.received.clone();
                            let generation = self.active.load_full();
                            let Some(Resolution { key, edit, message, choice }) = slack.answer_question(*press, &generation.routes) else { continue };
                            if let Some(message) = message {
                                let runner = Arc::clone(&self.runner);
                                choices.spawn(async move {
                                    let shown = driver.slack()?.show_answer(key, edit, message, choice, &runner).await;
                                    Some(ShownChoice { driver, generation, shown })
                                }.instrument(received));
                            } else {
                                controls.spawn(close_question(driver, edit).instrument(received));
                            }
                        }
                        TransportEvent::CancelRequested(request) => {
                            self.stop_by_button(&mut controls, &request);
                        }
                    }
                    #[cfg(test)]
                    if let Some(release) = self.after_input.pop_front() {
                        release.await.expect("the test releases the dispatcher");
                    }
                },
                // Last, so whatever has already arrived starts its turn before the quiet can end.
                () = async {
                    match quiet.as_mut() {
                        Some(quiet) => quiet.reached(&self.runner, || !self.holds_catchup_live()).await,
                        None => std::future::pending().await,
                    }
                }, if sessions.is_empty() && choices.is_empty() && !self.runner.gate.holds_untagged()
                    && !self.holds_catchup_live() => {},
            }
        }

        for (message, _) in discord.into_values().flatten() {
            session::leave_for_readback(&message);
        }
        self.runner.gate.close_line();
        if let Some(store) = self.runner.offers() {
            store.stop_checks();
        }
        drop(wake_query);
        let deadline = tokio::time::Instant::now() + grace;
        let reply_budget = (grace / 5).min(Duration::from_secs(5));
        let stop_at = deadline - reply_budget;
        if let Some(ended) = reload::drain_bounded(grace - reply_budget, &mut reloading).await
            && outcome.is_clean()
        {
            outcome = ended;
        }
        drop(arrivals);
        self.runner.jobs.seal();

        while let Ok(Some(ended)) = timeout_at(stop_at, choices.join_next()).await {
            self.settle_choice(&mut sessions, &mut controls, ended);
        }
        if !choices.is_empty() {
            dekopon_core::warn_event!(event: "slack_question_edit_abandoned", class: "shutdown-timeout");
            choices.shutdown().await;
        }
        if timeout_at(
            stop_at,
            drain_sessions(&mut ticks, &mut sessions, &mut controls),
        )
        .await
        .is_err()
        {
            self.runner.running.leave_files();
            for queued in self.runner.gate.stop_for_shutdown() {
                let receipt = queued.message.receive_span.clone();
                if let Some(driver) = self.drivers.get(&queued.message.transport) {
                    sessions.spawn(queued.stopped(Arc::clone(driver)).instrument(receipt));
                }
            }
        }
        if timeout_at(
            deadline,
            drain_sessions(&mut ticks, &mut sessions, &mut controls),
        )
        .await
        .is_err()
        {
            dekopon_core::warn_event!(
                event: "gateway_turns_abandoned",
                class: "shutdown-timeout"
            );
            sessions.abort_all();
            controls.abort_all();
            while let Some(result) = controls.join_next().await {
                observe_session(result);
            }
            while let Some(result) = sessions.join_next().await {
                observe_session(result);
            }
        }
        if let Some(summaries) = &self.runner.summaries {
            summaries.stop();
        }
        let deadline = deadline + THREAD_EXIT_TIMEOUT;
        if timeout_at(deadline, self.runner.thread_owner.shutdown())
            .await
            .is_err()
        {
            dekopon_core::warn_event!(event: "gateway_threads_abandoned", class: "shutdown-timeout");
        }
        if self.durable.is_some()
            && let Err(error) = self.checkpoint_marks(deadline).await
        {
            if outcome.is_clean() {
                outcome = ServeOutcome::StoreFailed(error);
            } else {
                dekopon_core::warn_event!(
                    event: "gateway_checkpoint_failed", class: error.category(), error: &error
                );
            }
        }
        Exit {
            outcome,
            store: store_fatal,
            deadline,
        }
    }

    async fn checkpoint_marks(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<(), crate::StoreError> {
        let marks: Vec<_> = self
            .drivers
            .values()
            .filter_map(|driver| driver.catchup_marks().cloned())
            .collect();
        if marks.is_empty() {
            return Ok(());
        }
        let checkpoint = offload(move || {
            for chat in marks {
                if let Err(StoreFailed) = chat.flush() {
                    break;
                }
            }
        });
        match timeout_at(deadline, checkpoint).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(crate::StoreError::CheckpointTask(error.into())),
            Err(_elapsed) => Err(crate::StoreError::ShutdownTimeout),
        }
    }

    fn holds_catchup_live(&self) -> bool {
        self.drivers
            .values()
            .filter_map(|driver| driver.catchup_marks())
            .any(|marks| marks.holds_live())
    }

    fn open_caught_up_chat(
        &self,
        sessions: &mut JoinSet<()>,
        transport: &str,
        chat: &transport::marks::ChatKey,
        opened: tokio::time::Instant,
    ) {
        let Some(driver) = self.drivers.get(transport) else {
            return;
        };
        let Some(marks) = driver.catchup_marks() else {
            return;
        };
        marks.open_chat(chat, opened);
        let now = tokio::time::Instant::now();
        for key in self.runner.gate.ready_after_catchup(transport, chat) {
            sessions.spawn(session::run_ready(
                Arc::clone(&self.runner),
                (key, now),
                Arc::clone(driver),
                self.resolver(),
            ));
        }
    }

    fn discord_catchup_candidate(
        &self,
        generation: &ServingGeneration,
        message: &InboundMessage,
        ended: &BTreeSet<(String, u64)>,
    ) -> bool {
        let Some(route) = generation.routes.route(message) else {
            return false;
        };
        if message.addressed == Some(true)
            || message.conversation.kind == ConversationKind::DirectMessage
        {
            return true;
        }
        !trigger_removed(route, message)
            && route.supports_follow(&message.conversation)
            && self.runner.follow.as_ref().is_some_and(|table| {
                let key = route.follow_key(&message.conversation);
                session::Due::of(message)
                    .invitation(table, &key, message)
                    .is_some_and(|invitation| !ended.contains(&(key, invitation)))
            })
    }

    fn dispatch_catchup(
        &self,
        sessions: &mut JoinSet<()>,
        chat: &transport::marks::ChatKey,
        mut lines: Vec<InboundMessage>,
    ) {
        let generation = self.active.load();
        if let Some(first) = lines.first()
            && first.transport_kind == ChatTransportKind::Discord
        {
            let transport = first.transport.clone();
            let mut ended = BTreeSet::new();
            let mut candidates = 0usize;
            lines.retain(|message| {
                if self.stop_word(&generation, message).is_some() {
                    if let Some(route) = generation
                        .routes
                        .route(message)
                        .filter(|route| route.supports_follow(&message.conversation))
                    {
                        let key = route.follow_key(&message.conversation);
                        if let FollowAtStop::Current(invitation) =
                            self.follow_at_stop(&key, message)
                        {
                            ended.insert((key, invitation));
                        }
                    }
                    return true;
                }
                if message.tracking.missed().is_none() {
                    return true;
                }
                if !self.discord_catchup_candidate(&generation, message, &ended) {
                    return false;
                }
                candidates += 1;
                true
            });
            let omitted = candidates.saturating_sub(transport::catchup::LINES);
            if omitted > 0 {
                let mut skip = omitted;
                lines.retain(|message| {
                    if skip != 0
                        && message.tracking.missed().is_some()
                        && self.stop_word(&generation, message).is_none()
                    {
                        skip -= 1;
                        return false;
                    }
                    true
                });
                dekopon_core::warn_event!(
                    event: "gateway_discord_catchup_capped", class: "read-limit",
                    transport, channel = %chat.channel, lines.omitted = omitted
                );
            }
        }
        let stops: Vec<_> = lines
            .iter()
            .enumerate()
            .filter_map(|(index, message)| {
                self.stop_word(&generation, message)?;
                Some((index, catchup_stop(message)))
            })
            .collect();
        for message in &lines {
            if let Some(line) = message.tracking.line() {
                if message.transport_kind == ChatTransportKind::Discord {
                    if message.tracking.missed().is_some()
                        || self.stop_word(&generation, message).is_some()
                        || self.discord_catchup_candidate(&generation, message, &BTreeSet::new())
                    {
                        line.arrive(true);
                    }
                } else {
                    line.arrive(
                        message.addressed == Some(true)
                            || message.conversation.kind == ConversationKind::DirectMessage
                            || message
                                .thread_continuation
                                .as_ref()
                                .is_some_and(|thread| thread.inherited),
                    );
                }
            }
        }
        let mut withdrawn = BTreeSet::new();
        for (index, message) in lines.iter().enumerate() {
            for (stop_at, stop) in &stops {
                if *stop_at > index && stop.is_from(message.subject.name(), &message.conversation) {
                    withdrawn.insert(*stop_at);
                }
            }
        }
        for (index, message) in lines.into_iter().enumerate() {
            let stopped = stops.iter().any(|(stop_at, stop)| {
                *stop_at > index && stop.is_from(message.subject.name(), &message.conversation)
            });
            if stopped && self.stop_word(&generation, &message).is_none() {
                collection::disposition(&message.receive_span, "stopped");
                message.tracking.taken();
            } else {
                let received = message.receive_span.clone();
                received
                    .in_scope(|| self.dispatch_line(sessions, message, withdrawn.contains(&index)));
            }
        }
    }

    pub(crate) fn dispatch(&self, sessions: &mut JoinSet<()>, message: InboundMessage) {
        self.dispatch_line(sessions, message, false);
    }

    fn dispatch_line(
        &self,
        sessions: &mut JoinSet<()>,
        mut message: InboundMessage,
        withdrew: bool,
    ) {
        // Checked before the route lookup and the addressed filter, so neither a reload that
        // unrouted the conversation nor a stop word that reads as unaddressed keeps a person from
        // stopping their own work.
        let generation = self.active.load();
        let route = generation.routes.route(&message);
        let stop = self.stop_word(&generation, &message);
        let missed = message.tracking.missed().is_some();
        if let Some(line) = message.tracking.line()
            && (message.transport_kind != ChatTransportKind::Discord || stop.is_some())
        {
            line.arrive(
                stop.is_some()
                    && (message.conversation.kind == ConversationKind::DirectMessage
                        || message.is_slack_group_dm()),
            );
        }
        let followable = route.filter(|route| route.supports_follow(&message.conversation));
        if let Some(cause) = stop {
            let mut effects = StopEffects::new(message.tracking.line());
            let stopped_at = follow::message_time(&message);
            let mut room_stop = false;
            let mut for_chat = false;
            if let Some(route) = followable {
                session::join_followed_room(self.runner.follow.as_deref(), route, &mut message);
                room_stop = message.is_slack_room();
                self.stop_bids(
                    &mut effects,
                    route,
                    message.transport_kind,
                    &message.conversation,
                    (message.received_at, stopped_at),
                );
                if room_stop {
                    for_chat = self.stop_follow(&mut effects, route, &message, cause, stopped_at);
                }
            }
            let opens_thread = match cause {
                follow::LeaveCause::StopWord => message.opens_slack_thread(),
                follow::LeaveCause::Mute
                | follow::LeaveCause::Reaction
                | follow::LeaveCause::Lapse => false,
            };
            let main_box =
                opens_thread && message.conversation.kind == ConversationKind::DirectMessage;
            let mut request = CancelRequest::of(&message);
            if main_box {
                request.via = dekopon_agent::CancelVia::MainBox;
                request.place = StopPlace::DirectMessages {
                    container: message.conversation.container.clone(),
                    id: message.conversation.id.clone(),
                };
            }
            let scope = if followable.is_some() || missed {
                transport::OwnerStop::through_message(
                    &message,
                    missed.then_some(stopped_at),
                    room_stop,
                )
            } else {
                transport::OwnerStop::All
            };
            let stopped = self.stop(&request, scope, &mut effects);
            if let Some(route) = followable.filter(|_| !room_stop) {
                for_chat = self.stop_follow(&mut effects, route, &message, cause, stopped_at);
            }
            let transport = &request.transport;
            if !missed && main_box {
                if let Some((summary, quiet)) = stopped.by_thread() {
                    let mut lines = vec![(message, OutsideReply::Literal(summary))];
                    lines.extend(quiet.into_iter().map(stop::line));
                    self.say(sessions, transport, lines, effects, || {});
                    return;
                }
            } else if !missed && !withdrew {
                if stopped.needs_answer() {
                    self.say_stopped(sessions, message, effects);
                    return;
                }
                if stopped.had_work() {
                    self.say(sessions, transport, Vec::new(), effects, move || {
                        message.tracking.finished(MessageOutcome::Cancelled)
                    });
                    return;
                }
            }
            if missed || withdrew || for_chat || (room_stop && message.addressed == Some(false)) {
                self.say(sessions, transport, Vec::new(), effects, move || {
                    message.tracking.taken()
                });
                return;
            }
            if opens_thread && route.is_some() {
                let reply = OutsideReply::text(session::NOTHING_RUNNING_REPLY);
                self.say(
                    sessions,
                    &request.transport,
                    vec![(message, reply)],
                    effects,
                    || {},
                );
                return;
            }
            self.say(sessions, transport, Vec::new(), effects, || {});
        }
        let addressed = message.addressed.unwrap_or_else(|| {
            self.identities
                .get(&message.transport)
                .is_some_and(|identity| identity.is_addressed(&message.text))
        });
        let Some(route) = route else {
            unrouted(message, addressed);
            return;
        };
        if !addressed && trigger_removed(route, &message) {
            session::record_admission(&message, "ignored", 0, Some("trigger-removed"));
            return;
        }
        let own_thread = !message.is_slack_group_dm()
            && message
                .thread_continuation
                .as_ref()
                .is_some_and(|continuation| continuation.inherited);
        if message.conversation.kind != ConversationKind::DirectMessage
            && !addressed
            && message.trigger_instructions.is_none()
        {
            if route.supports_follow(&message.conversation) {
                self.lapse_follow(
                    sessions,
                    route.follow_key(&message.conversation),
                    route.path.clone(),
                );
            }
            if !own_thread {
                if stop.is_none() {
                    self.overhear(sessions, &generation, route, message);
                }
                return;
            }
        }
        if let Some(line) = message.tracking.line() {
            line.arrive(true);
        }
        if let Some(refusal) = message.refusal() {
            self.refuse_input(sessions, message, refusal);
            return;
        }
        let entering = session::Entering {
            stop,
            ..Default::default()
        };
        self.start_session(sessions, &generation, message, entering);
    }

    fn overhear(
        &self,
        sessions: &mut JoinSet<()>,
        generation: &ServingGeneration,
        route: &crate::routes::BoundRoute,
        message: InboundMessage,
    ) {
        let Some(driver) = self.drivers.get(&message.transport).cloned() else {
            return;
        };
        let transport = message.transport.clone();
        let serving = generation.serving(self.calls.as_ref());
        match session::run_overheard(
            Arc::clone(&self.runner),
            route.clone(),
            message,
            driver,
            serving,
            self.resolver(),
        ) {
            session::Hearing::Undecided => {}
            session::Hearing::Ignored => tracing::debug!(
                name: "gateway.message.ignored",
                %transport,
                reason = "not-addressed",
                "gateway.message.ignored"
            ),
            session::Hearing::Refused(message, refusal) => {
                self.refuse_input(sessions, *message, refusal);
            }
            session::Hearing::Line(turns) => {
                sessions.spawn(turns);
            }
        }
    }

    fn refuse_input(
        &self,
        sessions: &mut JoinSet<()>,
        message: InboundMessage,
        refusal: transport::InputRefusal,
    ) {
        let permit = session::refuse_input(&self.runner.gate, &message, refusal);
        if let Some(driver) = self.drivers.get(&message.transport).cloned()
            && let Some(permit) = permit
        {
            sessions.spawn(async move {
                session::answer_refused(&driver, message, refusal, permit).await;
            });
        }
    }

    pub(crate) fn stop_by_button(&self, tasks: &mut JoinSet<()>, request: &CancelRequest) {
        let mut effects = StopEffects::new(None);
        if let StopPlace::Stream { through, .. } = request.place {
            self.stop(
                request,
                transport::OwnerStop::Through(through),
                &mut effects,
            );
            self.say(tasks, &request.transport, Vec::new(), effects, || {});
            return;
        }
        let stopped = self.stop(request, transport::OwnerStop::All, &mut effects);
        if stopped.needs_answer()
            && let Some(message) = stopped.answer_under()
        {
            self.say_stopped(tasks, message, effects);
        } else {
            self.say(tasks, &request.transport, Vec::new(), effects, || {});
        }
    }

    fn stop(
        &self,
        request: &CancelRequest,
        scope: transport::OwnerStop,
        effects: &mut StopEffects,
    ) -> Stopped {
        // The turn goes first: once it's cancelled it starts no more jobs, so the jobs found next are all of them.
        let session::StopOutcome {
            running,
            cancelled,
            dropped,
            ..
        } = self
            .runner
            .gate
            .cancel_owner_work(request, scope, &effects.saving);
        let dropped = dropped.into_iter().map(|queued| queued.message).collect();
        let jobs = effects.stop_jobs(&self.runner.jobs, request, scope);
        let (ending, jobs): (Vec<_>, Vec<_>) = jobs.into_iter().partition(|job| job.was_ending);
        let (questions, edits) = self
            .drivers
            .get(&request.transport)
            .and_then(|driver| driver.slack())
            .map(|slack| slack.cancel_questions(request, scope))
            .unwrap_or_default();
        let (transport, via) = (&request.transport, via_label(request.via));
        match running.ignored_reason() {
            None => tracing::info!(
                name: "gateway.turn.stop.requested",
                %transport,
                via,
                "gateway.turn.stop.requested"
            ),
            Some(reason) => tracing::debug!(
                name: "gateway.turn.stop.ignored",
                %transport,
                reason,
                "gateway.turn.stop.ignored"
            ),
        }
        effects.edits = edits;
        Stopped {
            running,
            cancelled,
            dropped,
            jobs,
            still_ending: !ending.is_empty(),
            questions,
        }
    }

    fn say_stopped(&self, tasks: &mut JoinSet<()>, message: InboundMessage, effects: StopEffects) {
        let transport = message.transport.clone();
        let line = stop::line(message);
        self.say(tasks, &transport, vec![line], effects, || {});
    }

    fn say(
        &self,
        tasks: &mut JoinSet<()>,
        transport: &str,
        lines: Vec<(InboundMessage, OutsideReply)>,
        mut effects: StopEffects,
        after: impl FnOnce() + Send + 'static,
    ) {
        let edits = std::mem::take(&mut effects.edits);
        let done = effects.finish();
        if (!lines.is_empty() || !edits.is_empty())
            && let Some(driver) = self.drivers.get(transport).cloned()
            && let Some(permit) = self.runner.gate.refusal()
        {
            tasks.spawn(
                async move {
                    let _permit = permit;
                    if let Some(done) = done {
                        done.await;
                    }
                    after();
                    for (message, reply) in lines {
                        session::deliver_outside_session(&driver, &message, reply)
                            .instrument(message.receive_span.clone())
                            .await;
                    }
                    if let Some(slack) = driver.slack() {
                        for edit in edits {
                            slack.close_question(edit).await;
                        }
                    }
                }
                .instrument(tracing::Span::current()),
            );
        } else {
            let finish = move || {
                after();
                for (message, _) in lines {
                    message.tracking.finished(MessageOutcome::Cancelled);
                }
            };
            if let Some(done) = done {
                tasks.spawn(async move {
                    done.await;
                    finish();
                });
            } else {
                finish();
            }
            if !edits.is_empty() {
                dekopon_core::warn_event!(event: "slack_question_edit_failed", class: "busy");
            }
        }
    }

    fn stop_word(
        &self,
        generation: &ServingGeneration,
        message: &InboundMessage,
    ) -> Option<follow::LeaveCause> {
        generation.stop_cause(
            self.identities.get(&message.transport),
            message.control_text(),
            message.transport_kind == ChatTransportKind::Slack
                && generation
                    .routes
                    .route(message)
                    .is_some_and(|route| route.supports_follow(&message.conversation)),
        )
    }

    fn follow_at_stop(&self, key: &str, message: &InboundMessage) -> FollowAtStop {
        let Some(table) = self.runner.follow.as_ref() else {
            return FollowAtStop::Absent;
        };
        let Some((invitation, since)) = table.invited(key) else {
            return FollowAtStop::Absent;
        };
        let from_this_follow = message.tracking.missed().is_none()
            || message
                .tracking
                .line()
                .and_then(|line| line.sent())
                .is_some_and(|sent| table.invited_at(key, invitation, sent));
        if since <= message.received_at && from_this_follow {
            FollowAtStop::Current(invitation)
        } else {
            FollowAtStop::OutsideInvitation
        }
    }

    fn stop_bids(
        &self,
        effects: &mut StopEffects,
        route: &crate::routes::BoundRoute,
        kind: ChatTransportKind,
        conversation: &Conversation,
        (received_at, stopped_at): (tokio::time::Instant, SystemTime),
    ) {
        if self.runner.gate.stop_bids(
            (&route.transport, kind),
            conversation,
            (received_at, stopped_at),
        ) && let Some(table) = &self.runner.follow
        {
            effects.waiting = self
                .drivers
                .get(&route.transport)
                .and_then(|driver| driver.catchup_marks())
                .cloned();
            effects.leave = Some(Leave {
                table: Arc::clone(table),
                key: route.follow_key(conversation),
                route: route.path.clone(),
                target: LeaveAction::Bids(stopped_at),
            });
        }
    }

    fn stop_follow(
        &self,
        effects: &mut StopEffects,
        route: &crate::routes::BoundRoute,
        message: &InboundMessage,
        cause: follow::LeaveCause,
        stopped_at: SystemTime,
    ) -> bool {
        match self.follow_at_stop(&route.follow_key(&message.conversation), message) {
            FollowAtStop::Absent => false,
            FollowAtStop::OutsideInvitation => true,
            FollowAtStop::Current(invitation) => {
                self.stop_group_follow(
                    effects,
                    route,
                    &message.conversation,
                    &message.subject,
                    (invitation, cause, stopped_at),
                );
                true
            }
        }
    }

    pub(crate) fn thumbs_down(
        &self,
        stops: &mut JoinSet<()>,
        (transport, conversation, subject): (&str, &Conversation, &dekopon_core::AttestedSubject),
        invitation: Option<u64>,
        received_at: tokio::time::Instant,
    ) {
        let generation = self.active.load();
        let stopped_at = follow::receipt_time(received_at);
        if let Some(route) = generation.routes.follow_route(transport, conversation) {
            let mut effects = StopEffects::new(None);
            self.stop_bids(
                &mut effects,
                route,
                ChatTransportKind::Slack,
                conversation,
                (received_at, stopped_at),
            );
            let invitation = invitation.or_else(|| {
                let (invitation, since) = self
                    .runner
                    .follow
                    .as_ref()?
                    .invited(&route.follow_key(conversation))?;
                (since <= received_at).then_some(invitation)
            });
            if let Some(invitation) = invitation {
                let ended = (invitation, follow::LeaveCause::Reaction, stopped_at);
                self.stop_group_follow(&mut effects, route, conversation, subject, ended);
            }
            if let Some(done) = effects.finish() {
                stops.spawn(done.in_current_span());
            }
        }
    }

    fn stop_group_follow(
        &self,
        effects: &mut StopEffects,
        route: &crate::routes::BoundRoute,
        conversation: &Conversation,
        subject: &dekopon_core::AttestedSubject,
        (invitation, cause, stopped_at): (u64, follow::LeaveCause, SystemTime),
    ) {
        let Some(table) = self.runner.follow.as_ref() else {
            return;
        };
        let key = route.follow_key(conversation);
        let request = CancelRequest {
            transport: route.transport.clone(),
            place: StopPlace::Conversation(conversation.clone()),
            subject: subject.name().canonical(),
            via: dekopon_agent::CancelVia::StopReply,
        };
        let Some(untold) = self.runner.end_invitation(
            table,
            (&key, invitation),
            stopped_at,
            &request,
            &effects.saving,
        ) else {
            return;
        };
        effects
            .retired
            .append(self.runner.jobs.keep_untold_stops(untold));
        effects.leave = Some(Leave::new(
            Arc::clone(table),
            key,
            route.path.clone(),
            cause,
            LeaveAction::Invitation(invitation),
        ));
    }

    fn lapse_follow(&self, sessions: &mut JoinSet<()>, key: String, route: FolderPath) {
        let Some(table) = self.runner.follow.as_ref() else {
            return;
        };
        let invited = table.invited(&key);
        if !table.suspend_lapsed(&key, SystemTime::now()) {
            return;
        }
        if let Some((invitation, _)) = invited {
            self.runner.gate.lapse_invitation(&key, invitation);
        }
        let mut effects = StopEffects::new(None);
        effects.leave = Some(Leave::new(
            Arc::clone(table),
            key,
            route,
            follow::LeaveCause::Lapse,
            LeaveAction::Lapse,
        ));
        if let Some(done) = effects.finish() {
            sessions.spawn(done.in_current_span());
        }
    }

    pub(crate) fn dispatch_delivery(
        &self,
        sessions: &mut JoinSet<()>,
        message: InboundMessage,
        mut ticket: crate::transport::github::AdmissionTicket,
    ) {
        let generation = self.active.load();
        let report = ticket.report.take();
        let comment = ticket.comment.take().filter(|comment| {
            self.runner
                .wakes
                .as_ref()
                .is_some_and(|store| store.watches_comments(comment.target(), SystemTime::now()))
        });
        let refused = ticket.refused().or_else(|| match &message.message_id {
            MessageId::Github(batch)
                if message.addressed != Some(false)
                    && self.drivers.contains_key(&message.transport)
                    && generation
                        .routes
                        .github_route(
                            &message.transport,
                            &message.conversation,
                            message.subject.name(),
                            batch.lead().event,
                        )
                        .is_some() =>
            {
                None
            }
            MessageId::Github(_)
            | MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Follow(..)
            | MessageId::Untagged(_)
            | MessageId::Wake { .. }
            | MessageId::Subagent { .. }
            | MessageId::Job { .. }
            | MessageId::Resumed(_) => Some("not-listed"),
        });
        if let Some(store) = &self.runner.wakes
            && (comment.is_some()
                || report
                    .as_ref()
                    .is_some_and(|report| store.follows(report, SystemTime::now())))
        {
            let store = Arc::clone(store);
            let span = message.receive_span.clone();
            let runner = Arc::clone(&self.runner);
            // The turn has its own task, since the serve loop looks for the saved wake when the save's task ends.
            let turn = refused.is_none().then(|| {
                let (go, ready) = tokio::sync::oneshot::channel();
                let runner = Arc::clone(&self.runner);
                let active = Arc::clone(&self.active);
                let drivers = Arc::clone(&self.drivers);
                let calls = self.calls.clone();
                sessions.spawn(
                    async move {
                        if let Ok((message, ticket)) = ready.await {
                            run_routed_delivery(runner, active, drivers, calls, message, ticket)
                                .await;
                        }
                    }
                    .instrument(span.clone()),
                );
                go
            });
            sessions.spawn(
                async move {
                    use dekopon_broker_protocol::WriterResolution;
                    use crate::transport::github::Author;
                    enum Delivery {
                        Report(Box<crate::pr_subscription::PullRequestReport>),
                        Quote(Box<transport::github::VerifiedComment>),
                    }
                    let delivery = if let Some(comment) = comment {
                        let resolution = async {
                            runner.broker.leg_client()?.resolve_writer(
                                comment.subject.clone(),
                                dekopon_agent::current_trace_parent(),
                            ).await
                        }.await;
                        match (resolution, &comment.author) {
                            (Ok(WriterResolution::Mapped { principal }), Author::Person) => Some(Delivery::Report(Box::new(comment.report(principal)))),
                            (Ok(WriterResolution::Unmapped), _) => Some(Delivery::Quote(comment)),
                            (Ok(WriterResolution::Mapped { .. }), Author::Bot) | (Ok(WriterResolution::Refused), _) => None,
                            (Err(error), _) => {
                                dekopon_core::error_event!(event: "gateway_writer_lookup_failed", class: "broker", error: &error);
                                ticket.answer(transport::github::Acked::Busy);
                                return;
                            }
                        }
                    } else {
                        report.map(Delivery::Report)
                    };
                    if let Some(delivery) = delivery {
                        let store_span = tracing::Span::current();
                        // GitHub sends an event once, so it is saved before anything that can be busy.
                        let heard = offload(move || {
                            store_span.in_scope(|| match delivery {
                                Delivery::Report(report) => store.hear(&report, SystemTime::now()),
                                Delivery::Quote(comment) => store.quote(&comment, SystemTime::now()),
                            })
                        })
                        .await;
                        let failed = match heard {
                            Ok(Ok(())) => None,
                            Ok(Err(crate::store::StoreFailed)) => Some("store-failed"),
                            Err(error) => Some(dekopon_core::TaskOutcome::from(error).category()),
                        };
                        if let Some(class) = failed {
                            dekopon_core::error_event!(event: "gateway_wake_store_failed", class: class);
                            ticket.answer(transport::github::Acked::Busy);
                            return;
                        }
                    } else if turn.is_none() {
                        session::record_admission(&message, "ignored", 0, Some("writer-refused"));
                        ticket.answer(transport::github::Acked::Ignored);
                        return;
                    }
                    if let Some(turn) = turn {
                        drop(turn.send((message, ticket)));
                    } else {
                        session::record_admission(&message, "followed", 0, None);
                        ticket.answer(transport::github::Acked::Admitted);
                    }
                }
                .instrument(span),
            );
            return;
        }
        if let Some(reason) = refused {
            session::record_admission(&message, "ignored", 0, Some(reason));
            ticket.answer(transport::github::Acked::Ignored);
            return;
        }
        self.start_session(
            sessions,
            &generation,
            message,
            session::Entering {
                asker: Some(session::Asker::Github(ticket)),
                ..Default::default()
            },
        );
    }

    fn start_question(
        &self,
        sessions: &mut JoinSet<()>,
        jobs::Question { message, landed }: jobs::Question,
    ) {
        let receipt = message.message_id.receipt();
        let generation = self.active.load();
        let refused = if message.message_id.withdrawn() {
            Some("stopped")
        } else if !answers(&generation, &message) {
            Some("route-lost")
        } else if self.invitation_lapsed(&message) {
            Some("follow-inactive")
        } else {
            None
        };
        match refused {
            Some(reason) => collection::disposition(&message.receive_span, reason),
            None => self.start_session(
                sessions,
                &generation,
                message,
                session::Entering {
                    asker: Some(session::Asker::Subagent(landed, receipt)),
                    ..Default::default()
                },
            ),
        }
    }

    fn invitation_lapsed(&self, message: &InboundMessage) -> bool {
        message
            .message_id
            .job_invitation()
            .is_some_and(|(key, invitation)| {
                self.runner.follow.as_ref().is_none_or(|table| {
                    table
                        .running_invitation(key.to_owned(), invitation)
                        .is_none()
                })
            })
    }

    fn start_session(
        &self,
        sessions: &mut JoinSet<()>,
        generation: &ServingGeneration,
        message: InboundMessage,
        entering: session::Entering,
    ) {
        let Some(route) = generation.routes.route(&message) else {
            collection::disposition(&message.receive_span, "route-lost");
            return;
        };
        let Some(driver) = self.drivers.get(&message.transport).cloned() else {
            message.receive_span.in_scope(
                || dekopon_core::error_event!(event: "gateway_message_ignored", class: "no-driver"),
            );
            collection::disposition(&message.receive_span, "no-driver");
            return;
        };
        sessions.spawn(session::run_session_serving(
            Arc::clone(&self.runner),
            route.clone(),
            (message, entering),
            driver,
            generation.serving(self.calls.as_ref()),
            self.resolver(),
        ));
    }

    pub(crate) fn start_untagged(&self, sessions: &mut JoinSet<()>, now: tokio::time::Instant) {
        for ready in self.runner.gate.ready_untagged(now) {
            if self.runner.follow.as_ref().is_some_and(|table| {
                table.ticket(&ready.follow, SystemTime::now()) == follow::FollowTicket::Lapsed
            }) {
                ready
                    .span
                    .in_scope(|| self.lapse_follow(sessions, ready.follow, ready.route));
            }
            if let Some(driver) = self.drivers.get(&ready.chat.0).cloned() {
                let runner = Arc::clone(&self.runner);
                sessions.spawn(session::run_ready(
                    runner,
                    (ready.chat, now),
                    driver,
                    self.resolver(),
                ));
            }
        }
    }

    fn resolver(
        &self,
    ) -> impl Fn(
        &mut InboundMessage,
        &crate::routes::BoundRoute,
    ) -> Option<(crate::routes::BoundRoute, session::Serving)>
    + Send
    + use<> {
        let active = Arc::clone(&self.active);
        let calls = self.calls.clone();
        let follow = self.runner.follow.clone();
        move |message, _| {
            let generation = active.load();
            let route = current_route(&generation, message)?;
            session::join_followed_room(follow.as_deref(), route, message);
            Some((route.clone(), generation.serving(calls.as_ref())))
        }
    }

    // Settled on the event loop, as every stop is: a stop looks at the running turns first and at
    // the questions last, so a choice that became a turn in between would escape it.
    fn settle_choice(
        &self,
        sessions: &mut JoinSet<()>,
        controls: &mut JoinSet<()>,
        ended: Result<Option<ShownChoice>, tokio::task::JoinError>,
    ) {
        let ShownChoice {
            driver,
            generation,
            shown,
        } = match ended {
            Ok(Some(choice)) => choice,
            Ok(None) => return,
            Err(error) => {
                observe_session(Err(error));
                return;
            }
        };
        let Some(slack) = driver.slack() else { return };
        match slack.settle_answer(shown) {
            Settled::Start(message) => {
                let received = message.receive_span.clone();
                received.in_scope(|| {
                    self.start_session(sessions, &generation, *message, Default::default());
                });
            }
            Settled::Stopped { edit, received } => {
                controls.spawn(close_question(driver, edit).instrument(received));
            }
            Settled::Refused => {}
        }
    }

    fn recovering_chat(&mut self, anchor: &wake::Anchor) -> Option<&mut DiscordRecovery> {
        let chats = self.recovering.get_mut(anchor.transport().as_str())?;
        let channel = anchor
            .conversation()
            .api_channel(ChatTransportKind::Discord);
        chats.get_mut(channel)
    }

    fn release_deliveries(&mut self, sessions: &mut JoinSet<()>, transport: &str, channel: &str) {
        let Some(chats) = self.recovering.get_mut(transport) else {
            return;
        };
        if chats
            .get(channel)
            .is_some_and(|chat| chat.line.waits_for_catchup())
        {
            return;
        }
        let Some(recovery) = chats.remove(channel) else {
            return;
        };
        for delivery in recovery.wakes {
            self.start_wake(sessions, delivery);
        }
        for notice in recovery.jobs {
            self.start_job_notice(sessions, notice);
        }
    }

    fn start_wake(&mut self, sessions: &mut JoinSet<()>, delivery: wake::Delivery) {
        if let Some(chat) = self.recovering_chat(delivery.fired.anchor()) {
            chat.wakes.push(delivery);
            return;
        }
        let wake::Delivery { mut fired, ticket } = delivery;
        let id = fired.id();
        let generation = self.active.load();
        let destination = generation.routes.destination(fired.anchor());
        if fired.waits_for_agent(destination) {
            sessions.spawn(record_wake(move || ticket.wait_for_agent()));
            return;
        }
        let answering = match destination.answering() {
            Some(route) if &route.agent == fired.anchor().agent() => true,
            Some(_) => fired.owe_post(),
            None => false,
        };
        let message = fired.into_inbound();
        let receipt = message.receive_span.clone();
        receipt.in_scope(
            || tracing::info!(name: "gateway.wake.fired", { wake.id = %id }, "gateway.wake.fired"),
        );
        if answering {
            let entering = session::Entering {
                delivery: Some(ticket),
                ..Default::default()
            };
            self.start_session(sessions, &generation, message, entering);
            return;
        }
        receipt.in_scope(|| {
            dekopon_core::warn_event!(
                event: "gateway_wake_orphaned",
                class: "not-answering",
                wake.id = %id
            )
        });
        let driver = self.drivers.get(&message.transport).cloned();
        sessions.spawn(
            async move {
                let settled =
                    offload(move || ticket.settle(wake::DeliveryDisposition::Orphaned)).await;
                if let (Ok(Ok(Some(removal))), Some(driver)) = (settled, driver) {
                    session::answer_outside_session(&driver, &message, &removal).await;
                }
            }
            .instrument(receipt),
        );
    }

    fn start_job_notice(&mut self, sessions: &mut JoinSet<()>, notice: wake::JobNotice) {
        if let Some(chat) = notice
            .report
            .anchor()
            .and_then(|anchor| self.recovering_chat(anchor))
        {
            chat.jobs.push(notice);
            return;
        }
        let wake::JobNotice {
            report,
            due,
            owed,
            ticket,
        } = notice;
        let late = wake::late_note(Some(due), SystemTime::now());
        let job = match report {
            wake::JobReport::Finished(job) => {
                let message = owed_by_job(job.message(&late), owed);
                self.start_notice(sessions, message, Some(ticket));
                return;
            }
            wake::JobReport::Restored(job) => job,
        };
        let row = &job.row;
        let Some(anchor) = job.anchor else {
            sessions.spawn(async move {
                drop(offload(move || ticket.settle(wake::DeliveryDisposition::Orphaned)).await);
            });
            return;
        };
        let headline = match row.phase {
            crate::store::JobPhase::Running => {
                let deadline = humantime::format_rfc3339_seconds(
                    std::time::UNIX_EPOCH + Duration::from_millis(row.deadline_ms),
                );
                format!(
                    "job {} was running when the gateway restarted. Some or all of it may have happened; check before running it again. Its deadline was {deadline}.",
                    row.id
                )
            }
            crate::store::JobPhase::Ended => format!(
                "job {} ended, but the gateway restarted before it could tell you — its output may be in the messages above (otherwise it's lost), so check before running it again.",
                row.id
            ),
        };
        let mut message = anchor.job_inbound(
            row.id,
            format!("{late}[gateway: {headline}]\n{}", row.script_head),
            None,
        );
        message.request_name = Some(stop::job_name(row.id, &stop::prefix(&row.script_head)));
        job.withdrawal.covers(&mut message);
        self.start_notice(sessions, owed_by_job(message, owed), Some(ticket));
    }

    fn start_notice(
        &self,
        sessions: &mut JoinSet<()>,
        message: InboundMessage,
        ticket: Option<wake::DeliveryTicket>,
    ) {
        let generation = self.active.load();
        if answers(&generation, &message) && self.drivers.contains_key(&message.transport) {
            let entering = session::Entering {
                delivery: ticket,
                ..Default::default()
            };
            self.start_session(sessions, &generation, message, entering);
            return;
        }
        if let Some(notice) = jobs::Notice::of(&message) {
            notice.record("dropped");
        }
        if let Some(ticket) = ticket {
            sessions.spawn(async move {
                drop(offload(move || ticket.settle(wake::DeliveryDisposition::Orphaned)).await);
            });
        }
    }
}

async fn record_wake(work: impl FnOnce() -> Result<(), StoreFailed> + Send + 'static) {
    match offload(work).await {
        Ok(Ok(())) => {}
        Ok(Err(StoreFailed)) => {
            dekopon_core::warn_event!(event: "gateway_wake_record_failed", class: "store-failed")
        }
        Err(error) => {
            dekopon_core::warn_event!(event: "gateway_wake_record_failed", class: dekopon_core::TaskOutcome::from(error).category())
        }
    }
}

fn owed_by_job(mut message: InboundMessage, owes: wake::Owed) -> InboundMessage {
    if let wake::Owed::Post(text) = &owes {
        message.text.clone_from(text);
    }
    if let MessageId::Job { owed, .. } = &mut message.message_id {
        *owed = owes;
    }
    message
}

enum LeaveAction {
    Lapse,
    Invitation(u64),
    Bids(SystemTime),
}

struct Leave {
    table: Arc<follow::FollowTable>,
    key: String,
    route: FolderPath,
    target: LeaveAction,
}

impl Leave {
    fn new(
        table: Arc<follow::FollowTable>,
        key: String,
        route: FolderPath,
        cause: follow::LeaveCause,
        target: LeaveAction,
    ) -> Self {
        tracing::info!(
            name: "gateway.follow",
            { audit.event = "gateway.follow",
            operation = "banished",
            cause = cause.label(),
            folder = %route },
            "gateway.follow"
        );
        Self {
            table,
            key,
            route,
            target,
        }
    }

    fn persist(self) {
        let result = match self.target {
            LeaveAction::Bids(at) => self.table.stop_bids(&self.key, at),
            LeaveAction::Invitation(id) => self.table.finish_group_stop(&self.key, id),
            LeaveAction::Lapse => self.table.leave(&self.key),
        };
        if let Err(error) = result {
            dekopon_core::warn_event!(
                audit.event = "gateway.follow",
                operation = "refused",
                folder = %self.route,
                reason = "persistence",
                class = error.label(),
                "gateway.follow"
            );
        }
    }
}

fn trigger_removed(route: &crate::routes::BoundRoute, message: &InboundMessage) -> bool {
    message.trigger_instructions.is_some() && route.trigger.is_none()
}

fn current_route<'a>(
    generation: &'a ServingGeneration,
    message: &mut InboundMessage,
) -> Option<&'a crate::routes::BoundRoute> {
    let route = generation.routes.route(message)?;
    if message.addressed != Some(true) && trigger_removed(route, message) {
        session::record_admission(message, "ignored", 0, Some("trigger-removed"));
        return None;
    }
    let MessageId::Github(batch) = &message.message_id else {
        return Some(route);
    };
    let (listed, removed): (Vec<_>, Vec<_>) = batch
        .events()
        .iter()
        .cloned()
        .partition(|event| route.lists(event.event));
    let Ok(removed) = GithubBatch::from_events(removed) else {
        return Some(route);
    };
    message.message_id = MessageId::Github(Box::new(removed));
    session::record_admission(message, "ignored", 0, Some("event-removed"));
    let listed = GithubBatch::from_events(listed).ok()?;
    message.message_id = MessageId::Github(Box::new(listed));
    Some(route)
}

fn answers(generation: &ServingGeneration, message: &InboundMessage) -> bool {
    let agent = match &message.message_id {
        MessageId::Job { agent, .. } | MessageId::Subagent { agent, .. } => agent,
        MessageId::Resumed(resumed) => &resumed.agent,
        MessageId::Native(_)
        | MessageId::QuestionAnswer(_)
        | MessageId::Github(_)
        | MessageId::Follow(..)
        | MessageId::Untagged(_)
        | MessageId::Wake { .. } => return false,
    };
    generation
        .routes
        .route(message)
        .is_some_and(|route| &route.agent == agent)
}

async fn run_routed_delivery(
    runner: Arc<SessionRunner>,
    active: Arc<ArcSwap<ServingGeneration>>,
    drivers: Arc<BTreeMap<String, Arc<dyn ChatDriver>>>,
    calls: Option<Arc<LiveCalls>>,
    mut message: InboundMessage,
    ticket: transport::github::AdmissionTicket,
) {
    let generation = active.load_full();
    let Some(route) = current_route(&generation, &mut message).cloned() else {
        session::record_admission(&message, "ignored", 0, Some("route-lost"));
        ticket.answer(transport::github::Acked::Ignored);
        return;
    };
    let Some(driver) = drivers.get(&message.transport).cloned() else {
        session::record_admission(&message, "ignored", 0, Some("no-driver"));
        ticket.answer(transport::github::Acked::Ignored);
        return;
    };
    let agent = route.agent.clone();
    let serving = generation.serving(calls.as_ref());
    session::run_session_serving(
        runner,
        route,
        (
            message,
            session::Entering {
                asker: Some(session::Asker::Github(ticket)),
                ..Default::default()
            },
        ),
        driver,
        serving,
        move |message, _| {
            let generation = active.load();
            let route = current_route(&generation, message)?;
            (!wake::space_wake(message) || route.agent == agent).then_some(())?;
            Some((route.clone(), generation.serving(calls.as_ref())))
        },
    )
    .await;
}

fn reload_reason(problem: &GatewaydError) -> &'static str {
    match problem {
        GatewaydError::Config(config::ConfigError::RestartRequired { .. }) => "restart-required",
        GatewaydError::Config(_) => "configuration",
        GatewaydError::Catalog(_) => "catalog",
        GatewaydError::Route(_) => "route",
        GatewaydError::Probe(_) => "vendor-probe",
        GatewaydError::Startup { .. } => "credential-or-transport",
        GatewaydError::BrokerProbe(_)
        | GatewaydError::BrokerGeneration
        | GatewaydError::TransportConnect { .. }
        | GatewaydError::TransportTask(_)
        | GatewaydError::TransportsLost
        | GatewaydError::AssetStore { .. }
        | GatewaydError::Journal { .. }
        | GatewaydError::CacheKeySecret(_)
        | GatewaydError::Store(_)
        | GatewaydError::Proxy(_)
        | GatewaydError::ControlApi(_)
        | GatewaydError::Fauxlack(_)
        | GatewaydError::WakeQueryTask(_)
        | GatewaydError::ReloadTask(_)
        | GatewaydError::CatchupMarks { .. }
        | GatewaydError::Problems { .. } => "preparation",
    }
}

pub(crate) fn reload_problem(problem: &GatewaydError) -> String {
    match problem {
        GatewaydError::Config(
            error @ (config::ConfigError::Decode { .. }
            | config::ConfigError::DecodeFragment { .. }),
        ) => format!("{problem}: {error}"),
        GatewaydError::Catalog(_) => problem.to_string(),
        GatewaydError::Proxy(crate::proxy::ProxyStartError::Codex { model, source }) => format!(
            "proxy model {model:?} credential could not be opened ({})",
            source.kind().as_str()
        ),
        GatewaydError::Probe(probe) => {
            use dekopon_model::error::{AuthError, InferenceError, RateLimitError};
            let (kind, status) = match &probe.source {
                crate::ProbeError::Credential(_) => ("credential", None),
                crate::ProbeError::InvalidToolCall | crate::ProbeError::MalformedResponse(_) => {
                    ("protocol", Some(200))
                }
                crate::ProbeError::Vendor(error) => {
                    let status = match error {
                        InferenceError::Provider(failure)
                        | InferenceError::Authentication(AuthError::Provider(failure))
                        | InferenceError::RateLimited(RateLimitError(failure)) => failure.status,
                        InferenceError::InvalidRequest(_)
                        | InferenceError::Transport(_)
                        | InferenceError::Protocol(_)
                        | InferenceError::Attachment(_)
                        | InferenceError::Authentication(
                            AuthError::Credential(_) | AuthError::Aws(_),
                        )
                        | InferenceError::DeadlineExceeded
                        | InferenceError::Cancelled
                        | InferenceError::OverBudget(_)
                        | InferenceError::Unsaved(_) => None,
                    };
                    (error.kind().as_str(), status)
                }
            };
            let status = status.map_or_else(String::new, |status| format!("; HTTP {status}"));
            format!(
                "model {}{} probe failed ({kind}{status}), routes {}",
                probe.model,
                probe.effort_label(),
                probe.routes.join(", ")
            )
        }
        GatewaydError::Config(_)
        | GatewaydError::Route(_)
        | GatewaydError::Startup { .. }
        | GatewaydError::BrokerProbe(_)
        | GatewaydError::BrokerGeneration
        | GatewaydError::TransportConnect { .. }
        | GatewaydError::TransportTask(_)
        | GatewaydError::TransportsLost
        | GatewaydError::AssetStore { .. }
        | GatewaydError::Journal { .. }
        | GatewaydError::CacheKeySecret(_)
        | GatewaydError::Store(_)
        | GatewaydError::Proxy(_)
        | GatewaydError::ControlApi(_)
        | GatewaydError::Fauxlack(_)
        | GatewaydError::WakeQueryTask(_)
        | GatewaydError::ReloadTask(_)
        | GatewaydError::CatchupMarks { .. }
        | GatewaydError::Problems { .. } => error_chain(problem),
    }
}

fn reload_entries(problem: &GatewaydError) -> Vec<(&'static str, String)> {
    match problem {
        GatewaydError::Catalog(dekopon_config::ConfigError::Invalid { problems, .. }) => {
            let mut entries = Vec::new();
            for item in problems {
                if let dekopon_config::CatalogProblem::UnmountedOpenSkill { .. } = item {
                    entries.push(("catalog", item.to_string()));
                }
            }
            if entries.len() < problems.len() {
                entries.push(("catalog", problem.to_string()));
            }
            entries
        }
        GatewaydError::Config(config::ConfigError::Invalid { path, problems }) => problems
            .iter()
            .map(|item| ("configuration", format!("{}: {}", path.display(), item)))
            .collect(),
        GatewaydError::Route(crate::routes::RouteError { problems }) => problems
            .iter()
            .map(|item| ("route", item.to_string()))
            .collect(),
        GatewaydError::Config(_)
        | GatewaydError::Catalog(_)
        | GatewaydError::Startup { .. }
        | GatewaydError::BrokerProbe(_)
        | GatewaydError::BrokerGeneration
        | GatewaydError::TransportConnect { .. }
        | GatewaydError::TransportTask(_)
        | GatewaydError::TransportsLost
        | GatewaydError::AssetStore { .. }
        | GatewaydError::Journal { .. }
        | GatewaydError::CacheKeySecret(_)
        | GatewaydError::Store(_)
        | GatewaydError::Proxy(_)
        | GatewaydError::ControlApi(_)
        | GatewaydError::Fauxlack(_)
        | GatewaydError::WakeQueryTask(_)
        | GatewaydError::ReloadTask(_)
        | GatewaydError::Probe(_)
        | GatewaydError::CatchupMarks { .. }
        | GatewaydError::Problems { .. } => vec![(reload_reason(problem), reload_problem(problem))],
    }
}

impl ReloadState {
    async fn run(mut self) -> Infallible {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick.reset();
        loop {
            tick.tick().await;
            self.reconcile().await;
        }
    }

    async fn reconcile(&mut self) {
        let (candidate, report) = crate::load_candidate_against(
            &self.path,
            None,
            config::LoadMode::Boot,
            None,
            Some((&self.config, &self.sources, &self.active.load_full().routes)),
        )
        .await;
        let raw = report.raw;
        let prepared = self.prepare(candidate, report);
        let observed = match self.observe_broker().await {
            Ok(observed) => observed,
            Err(error) => {
                let cause = BrokerFailure(error);
                if prepared.is_none() {
                    tracing::debug!(name: "gateway.refusal.broker.observation.failed", cause = %cause, detail = "broker observation failed during gateway refusal", "gateway.refusal.broker.observation.failed");
                } else if self.unreported(raw.refusing("monitor").refusing(&cause.to_string())) {
                    dekopon_core::warn_event!(
                        event: "gateway_reload_monitor_failed",
                        class: "broker-monitor",
                        cause = %cause
                    );
                }
                return;
            }
        };
        let Some((candidate, refreshed_proxy)) = prepared else {
            self.refresh_files(None, observed.files);
            return;
        };
        let Ok(digest) = serving_digest(&candidate, &observed.digest) else {
            return;
        };
        let changed = digest != self.gateway_digest;
        if changed && self.config.metering != candidate.config.metering {
            let metering = Arc::clone(&self.metering);
            let limits = candidate.config.metering.clone();
            let reloaded = offload(move || limits.reload(&metering));
            match reloaded.await {
                Ok(Ok(())) => {}
                Ok(Err(dekopon_model_token_governor::ReloadFailed)) => return,
                Err(error) => {
                    dekopon_core::error_event!(
                        event: "gateway_metering_reload_task_failed",
                        class: dekopon_core::TaskOutcome::from(error).category()
                    );
                    return;
                }
            }
        }
        self.settle(candidate, observed, digest, refreshed_proxy);
        if changed {
            self.expire_absent_mail().await;
        }
    }

    async fn observe_broker(&self) -> Result<Generation, ClientError> {
        let broker = &self.config.broker;
        let client = BrokerClient::new(&broker.socket_path, broker.server_uid, broker.frame)?;
        let observed = client.observe_generation().await?;
        match observed.outcome {
            GenerationOutcome::Active => Ok(observed),
            GenerationOutcome::Refused => Err(ClientError::UnexpectedResponse),
        }
    }

    fn prepare(
        &mut self,
        candidate: Option<Candidate>,
        report: crate::CheckReport,
    ) -> Option<(Candidate, Option<Arc<ModelProxy>>)> {
        let Some(candidate) = candidate else {
            let entries = report
                .problems
                .iter()
                .flat_map(reload_entries)
                .collect::<Vec<_>>();
            let error = bounded_problems(entries.iter().map(|(_, reason)| reason.clone()));
            if self.unreported(report.raw.refusing(&error)) {
                self.rejected = Some(report.raw);
                let categories = entries
                    .iter()
                    .take(MAX_RENDERED_PROBLEMS)
                    .map(|(category, _)| *category)
                    .collect::<Vec<_>>();
                dekopon_core::warn_event!(
                    event: "gateway_reload_refused",
                    class: "invalid-candidate",
                    applied = false,
                    active_generation.digest = %self.gateway_digest,
                    rejected_generation.digest = %report.raw.digest(),
                    problems = entries.len(),
                    categories = %categories.join(","),
                    error = %error
                );
            }
            return None;
        };
        let serving = self.active.load();
        if serving.proxy.is_none()
            || candidate.config.proxy.is_none()
            || (candidate.config.models == self.config.models
                && candidate.routes.guests() == serving.routes.guests())
        {
            return Some((candidate, None));
        }
        match crate::proxy::build(
            candidate.routes.guests(),
            &candidate.config.models,
            &self.credentials,
            &self.metering,
        ) {
            Ok(proxy) => Some((candidate, Some(proxy))),
            Err(error) => {
                if self.unreported(report.raw.refusing("proxy-model")) {
                    self.rejected = Some(report.raw);
                    dekopon_core::warn_event!(
                        event: "gateway_reload_refused",
                        class: "proxy-model",
                        applied = false,
                        active_generation.digest = %self.gateway_digest,
                        rejected_generation.digest = %report.raw.digest(),
                        error = %reload_problem(&GatewaydError::Proxy(error))
                    );
                }
                None
            }
        }
    }

    fn unreported(&mut self, raw: config::RawCandidate) -> bool {
        self.unsettled.replace(raw) != Some(raw)
    }

    fn refresh_files(&mut self, candidate: Option<Candidate>, broker: Vec<ConfigFile>) {
        let serving = self.active.load();
        if serving.config.broker == broker
            && candidate
                .as_ref()
                .is_none_or(|next| next.files == serving.config.gateway)
        {
            return;
        }
        let mut next = (**serving).clone();
        next.config.broker = broker;
        if let Some(candidate) = candidate {
            next.config.gateway = candidate.files;
            self.sources = candidate.sources;
        }
        self.active.store(Arc::new(next));
    }

    async fn expire_absent_mail(&self) {
        let store = match &*self.mail {
            MailStore::Durable(store) => Arc::clone(store),
            MailStore::Memory(_) => return,
        };
        let serving = self.active.load_full();
        let expiring = offload(move || {
            store.expire_absent_mail(SystemTime::now(), |address| serving.has_mailbox(address))
        });
        match expiring.await {
            Ok(Ok(()) | Err(StoreFailed)) => {}
            Err(error) => dekopon_core::warn_event!(
                event: "gateway_mail_expiry_task_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            ),
        }
    }

    fn settle(
        &mut self,
        candidate: Candidate,
        broker: Generation,
        digest: String,
        refreshed_proxy: Option<Arc<ModelProxy>>,
    ) {
        let repaired = self.unsettled.take().is_some();
        if digest == self.gateway_digest {
            self.refresh_files(Some(candidate), broker.files);
            if repaired {
                tracing::info!(
                    name: "gateway.reload.applied",
                    { generation.digest = %digest,
                    category.count = 0,
                    categories = "" },
                    "gateway.reload.applied"
                );
            }
            self.record_recovery(&digest);
            return;
        }
        let categories = self
            .sources
            .changes(&candidate.sources)
            .map(|changes| changes.swap)
            .unwrap_or_default();
        let sources = candidate.sources;
        let proxy = refreshed_proxy.or_else(|| self.active.load().proxy.clone());
        self.active.store(Arc::new(ServingGeneration {
            routes: Arc::new(candidate.routes),
            stop_words: Arc::new(candidate.config.stop_words.clone()),
            proxy,
            config: ServingConfig {
                gateway: candidate.files,
                broker: broker.files,
            },
            people: Arc::new(broker.people),
            _digest: digest.clone(),
        }));
        candidate.config.emit_effective_indicators();
        candidate
            .config
            .log_route_warnings(&self.active.load().routes);
        if let Some(store) = &self.offers {
            store.check_reminders.notify_one();
        }
        self.credentials.set_active_models(&candidate.config.models);
        self.gate.resize(candidate.config.sessions.max_concurrent);
        self.config = candidate.config;
        self.sources = sources;
        tracing::info!(
            name: "gateway.reload.applied",
            { generation.digest = %digest,
            category.count = categories.len(),
            categories = %categories.join(",") },
            "gateway.reload.applied"
        );
        self.record_recovery(&digest);
        self.gateway_digest = digest;
        self.credentials.retire();
    }

    fn record_recovery(&mut self, digest: &str) {
        if let Some(rejected) = self.rejected.take() {
            tracing::info!(
                name: "gateway.reload.recovered",
                { generation.digest = digest,
                rejected_generation.digest = %rejected.digest() },
                "gateway.reload.recovered"
            );
        }
    }
}

#[cfg(test)]
mod snapshot_tests {
    use super::*;
    use dekopon_core::Redacted;
    use dekopon_model_proxy::{Grant, Granted, ProxyModel, Upstream};
    use dekopon_model_token_governor::Tokens;
    use dekopon_test_support::LoopbackServer;
    use std::collections::{BTreeSet, HashMap};

    #[test]
    fn proxy_tls_source_bytes_never_enter_a_flattened_reload_record() {
        const SENTINEL: &str = "SENTINEL";
        let path = PathBuf::from("gateway.yaml");
        let (capture, _guard) = crate::tests::capture_spans();
        for (index, source) in [
            rustls::pki_types::pem::Error::MissingSectionEnd {
                end_marker: b"PRIVATE KEY----- SENTINEL".to_vec(),
            },
            rustls::pki_types::pem::Error::Base64Decode(SENTINEL.to_owned()),
        ]
        .into_iter()
        .enumerate()
        {
            let problem = GatewaydError::Config(config::ConfigError::Invalid {
                path: path.clone(),
                problems: vec![config::ConfigProblem::Proxy(
                    crate::proxy::ProxyProblem::Tls(dekopon_model_proxy::tls::TlsError::Read {
                        path: path.clone(),
                        source,
                    }),
                )],
            });
            let entries = reload_entries(&problem);
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].0, "configuration");
            let expected = format!("{}: proxy TLS files are unusable", path.display());
            assert_eq!(entries[0].1, expected);
            dekopon_core::warn_event!(
                event: "gateway_reload_refused",
                class: "configuration",
                applied = false,
                error = %entries[0].1
            );
            let refused =
                capture.events_where("dekopon_gatewayd", &[("message", "gateway.reload.refused")]);
            assert_eq!(refused.len(), index + 1);
            let reason = refused[index].field("error").unwrap();
            assert_eq!(reason, expected);
            assert!(!reason.contains(SENTINEL));
            assert!(!reason.contains("83, 69, 78"));
        }
    }

    #[tokio::test]
    async fn one_published_snapshot_selects_the_proxy_for_each_request() {
        let answer = b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}";
        let first = LoopbackServer::once(answer);
        let second = LoopbackServer::once(answer);
        let meter = Arc::new(Metering::new(Vec::new(), Metering::system_clock()));
        let build = |server: &LoopbackServer| {
            Arc::new(
                ModelProxy::new(
                    vec![ProxyModel {
                        effort: None,
                        name: "fixture".into(),
                        wire_model: "upstream".into(),
                        backend: "openrouter",
                        reserve: Tokens(0),
                        upstream: Upstream::OpenRouter {
                            endpoint: server.url(),
                            api_key: Redacted::new("synthetic-key".into()),
                            settings: Vec::new(),
                        },
                    }],
                    HashMap::from([(
                        "vm".into(),
                        Grant {
                            agent: "reviewer".parse().unwrap(),
                            models: Granted::Listed(BTreeSet::from(["fixture".into()])),
                        },
                    )]),
                    Arc::clone(&meter),
                )
                .unwrap(),
            )
        };
        let old_proxy = build(&first);
        let active = Arc::new(ArcSwap::from_pointee(ServingGeneration {
            routes: Arc::new(RoutingTable::default()),
            stop_words: Arc::new(Vec::new()),
            proxy: Some(Arc::clone(&old_proxy)),
            config: ServingConfig::default(),
            people: Arc::default(),
            _digest: "old".into(),
        }));
        let previous = active.load_full();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let routed = Arc::clone(&active);
        let serving = tokio::spawn(async move {
            axum::serve(
                listener,
                ModelProxy::router_current(CurrentGeneration(routed, Arc::default())),
            )
            .await
            .unwrap()
        });
        let client = reqwest::Client::new();
        let send = || {
            client
                .post(format!("http://{address}/v1/chat/completions"))
                .header("x-dekopon-vm-subject", "vm")
                .header("content-type", "application/json")
                .body(r#"{"model":"fixture","messages":[],"stream":false}"#)
        };
        assert_eq!(send().send().await.unwrap().status(), 200);
        assert!(Arc::ptr_eq(previous.proxy.as_ref().unwrap(), &old_proxy));
        let next = build(&second);
        active.store(Arc::new(ServingGeneration {
            routes: Arc::clone(&previous.routes),
            stop_words: Arc::clone(&previous.stop_words),
            proxy: Some(Arc::clone(&next)),
            config: ServingConfig::default(),
            people: Arc::default(),
            _digest: "new".into(),
        }));
        assert_eq!(active.load()._digest, "new");
        assert!(Arc::ptr_eq(previous.proxy.as_ref().unwrap(), &old_proxy));
        assert!(Arc::ptr_eq(active.load().proxy.as_ref().unwrap(), &next));
        assert_eq!(send().send().await.unwrap().status(), 200);
        assert!(
            first
                .request_text()
                .starts_with("POST /v1/chat/completions HTTP/1.1")
        );
        assert!(
            second
                .request_text()
                .starts_with("POST /v1/chat/completions HTTP/1.1")
        );
        serving.abort();
    }
}
