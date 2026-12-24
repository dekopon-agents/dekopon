use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::Future,
    sync::Arc,
    time::{Duration, SystemTime},
};

use arc_swap::ArcSwap;
use dekopon_broker_protocol::{
    Attestation, BrokerClient, ChatScopeClaim, ChatTransportKind, ChildUsage, ClientError,
    Conversation, ConversationKind, Generation, GenerationOutcome, InvocationOutcome,
    InvocationRequest, InvokeAssets, Trigger, UpcallExit, gateway_control::ServingConfig,
};
use dekopon_concurrency::offload;
use dekopon_core::{
    MAX_RENDERED_PROBLEMS, Subject, bounded_problems, error_chain, github::GithubBatch,
};
use dekopon_model_proxy::{CurrentProxy, ModelProxy};
use dekopon_model_token_governor::Metering;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use tokio::{
    task::JoinSet,
    time::{timeout, timeout_at},
};
use tracing::Instrument as _;

use crate::{
    Candidate, GatewaydError, ServeOutcome,
    calls::{LiveCalls, TurnCalls},
    collection,
    config::{self, GithubEvent},
    follow, jobs, observe_session,
    routes::RoutingTable,
    session::{self, CancelOutcome, MessageOutcome, SessionRunner},
    spawn_tick,
    transport::{
        self, CancelRequest, ChatDriver, InboundMessage, MessageId, StopPlace, TransportEvent,
        TransportIdentity,
    },
    via_label, wake,
};

mod reload;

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
    calls: Option<Arc<LiveCalls>>,
}

struct Stopped {
    running: CancelOutcome,
    cancelled: BTreeSet<String>,
    dropped: Vec<InboundMessage>,
    jobs: Vec<jobs::StoppedJob>,
    questions: usize,
    edits: Vec<serde_json::Value>,
}

impl Stopped {
    fn needs_answer(&self) -> bool {
        !self.running.turn_answers()
            && (!self.dropped.is_empty() || !self.jobs.is_empty() || self.questions != 0)
    }

    // A closed question already says so where it was asked.
    fn answer_under(self) -> Option<InboundMessage> {
        let job = self.jobs.into_iter().next_back();
        self.dropped
            .into_iter()
            .next()
            .or_else(|| job.map(jobs::StoppedJob::into_message))
    }

    // A cancelled turn says so in its own thread, so only the other threads need a line.
    fn by_thread(self) -> Option<(String, Vec<InboundMessage>)> {
        let mut quiet = BTreeMap::new();
        for message in self.dropped {
            let thread = message.conversation.key();
            if !self.cancelled.contains(&thread) {
                quiet.entry(thread).or_insert(message);
            }
        }
        let answers = self.cancelled.len() + quiet.len();
        let mut jobs = 0;
        for job in self.jobs.into_iter().filter(|job| !job.was_ending) {
            jobs += 1;
            let message = job.into_message();
            let thread = message.conversation.key();
            if !self.cancelled.contains(&thread) {
                quiet.entry(thread).or_insert(message);
            }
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
            (!ended.is_empty()).then(|| format!("Stopped {}.", ended.join(" and "))),
            count(self.questions, "question").map(|questions| format!("Closed {questions}.")),
            (!ended.is_empty()).then(|| "Anything I already did was not undone.".to_owned()),
        ]
        .into_iter()
        .flatten()
        .collect();
        (!sentences.is_empty()).then(|| (sentences.join(" "), quiet.into_values().collect()))
    }
}

// Aborting a turn at the deadline only tells its thread to stop, so the thread needs time to end.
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

async fn drain_sessions(
    ticks: &mut JoinSet<wake::TickEnd>,
    sessions: &mut JoinSet<()>,
    controls: &mut JoinSet<()>,
) {
    while let Some(result) = ticks.join_next().await {
        // The store keeps a fired wake pending and offers it again at the next start.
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
    _digest: String,
}

impl ServingGeneration {
    pub(crate) fn serving(&self, calls: Option<&Arc<LiveCalls>>) -> session::Serving {
        session::Serving {
            digest: self._digest.clone(),
            calls: calls.map(|live| TurnCalls::new(Arc::clone(live), Arc::clone(&self.routes))),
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
    Arc<crate::message_status::History>,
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
                _digest: String::new(),
            })),
            Arc::default(),
            Arc::default(),
        )
    }

    pub(crate) fn messages(&self) -> &Arc<crate::message_status::History> {
        &self.2
    }

    #[cfg(test)]
    pub(crate) fn replace_routes_for_test(&self, routes: Arc<RoutingTable>) {
        let current = self.0.load();
        self.0.store(Arc::new(ServingGeneration {
            routes,
            stop_words: Arc::clone(&current.stop_words),
            proxy: current.proxy.clone(),
            config: ServingConfig::default(),
            _digest: String::new(),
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
    active: Arc<ArcSwap<ServingGeneration>>,
    path: PathBuf,
    config: config::ResolvedConfig,
    sources: config::GatewaySources,
    gateway_digest: String,
    credentials: Arc<session::ConfiguredModels>,
    metering: Arc<Metering>,
    gate: session::SessionGate,
    unsettled: Option<config::RawCandidate>,
    rejected: Option<config::RawCandidate>,
}

enum Unsettled {
    Monitor(BrokerFailure),
    Proxy(crate::proxy::ProxyStartError),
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
            ClientError::AdmissionEnded
            | ClientError::UnsafeSocket
            | ClientError::ConnectTimeout
            | ClientError::ServerIdentity { .. }
            | ClientError::Limits(_)
            | ClientError::Protocol { .. }
            | ClientError::MalformedRefusal { .. }
            | ClientError::UnexpectedResponse => write!(f, "{error}"),
        }
    }
}

impl From<ClientError> for Unsettled {
    fn from(error: ClientError) -> Self {
        Self::Monitor(BrokerFailure(error))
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
                let value: serde_yaml::Value = serde_yaml::from_slice(bytes)
                    .map_err(|_error| config::ConfigError::UnclassifiedSource)?;
                canonical_yaml(&value).map_err(|_error| config::ConfigError::UnclassifiedSource)?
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
            calls: None,
        }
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
            _digest: gateway_digest.clone(),
        }));
        candidate.config.emit_effective_indicators();
        self.reload = Some(ReloadState {
            active: Arc::clone(&self.active),
            path,
            config: candidate.config,
            sources,
            gateway_digest,
            credentials: owners.credentials,
            metering: Arc::clone(&self.runner.metering),
            gate: self.runner.gate.clone(),
            unsettled: None,
            rejected: None,
        });
        Ok(self)
    }

    pub(crate) fn proxy_router(&self) -> axum::Router {
        ModelProxy::router_current(CurrentGeneration(
            Arc::clone(&self.active),
            Arc::default(),
            Arc::default(),
        ))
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
        self.start_session(sessions, generation, message);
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

    #[expect(
        clippy::too_many_lines,
        reason = "one bounded serving select owns all event sources and shutdown"
    )]
    pub(crate) async fn serve<F>(
        mut self,
        mut receiver: dekopon_concurrency::Receiver<TransportEvent>,
        shutdown: F,
        grace: Duration,
    ) -> ServeOutcome
    where
        F: Future<Output = ()> + Send,
    {
        let mut sessions = JoinSet::new();
        let mut controls = JoinSet::new();
        let mut reloading = std::mem::take(&mut self.reloading);
        if let Some(reload) = self.reload.take() {
            reloading.spawn(async move { match reload.run().await {} });
        }
        let mut follow_pending = follow::Debounce::default();
        let mut ticks = JoinSet::new();
        let mut wake_query = None;
        let mut arrivals = self.runner.jobs.take_arrivals();
        tokio::pin!(shutdown);
        let mut outcome = ServeOutcome::Shutdown;
        let mut store_fatal = self.store_fatal.take();
        if let Some(store) = self.durable.clone()
            && let Ok(Err(crate::store::StoreFailed)) =
                offload(move || store.first_served(SystemTime::now())).await
        {
            dekopon_core::error_event!(event: "gateway_store_failed", class: "first-served");
        }
        if let Some(replay) = self.replay.take() {
            for delivery in replay.wakes {
                self.start_wake(&mut sessions, delivery);
            }
            for notice in replay.jobs {
                self.start_job_notice(&mut sessions, notice);
            }
        }

        loop {
            let follow_deadline = follow_pending.deadline();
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
                // A session settles its wake, which can move the next wake deadline.
                Some(ended) = sessions.join_next(), if !sessions.is_empty() => {
                    observe_session(ended);
                },
                // take_due holds the state lock across its commit, so even next_at must wait.
                Some(store) = async {
                    let store = self.runner.offers()?;
                    let at = store.next_at()?;
                    if let Ok(delay) = at.duration_since(SystemTime::now()) {
                        tokio::time::sleep(delay).await;
                    }
                    Some(Arc::clone(store))
                }, if wake_query.is_none() => {
                    wake_query = Some(offload(move || {
                        store.take_due(SystemTime::now()).map(|due| (store, due))
                    }));
                },
                Some(result) = futures_util::future::OptionFuture::from(wake_query.as_mut()) => {
                    wake_query = None;
                    let (store, due) = match result {
                        Ok(Ok(batch)) => batch,
                        // The store has sent the cause to the higher-priority fatal watch.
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
                () = async {
                    match follow_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    for message in follow_pending.due(tokio::time::Instant::now()) {
                        let generation = self.active.load();
                        if let Some(route) = generation.routes.route(&message)
                            && route.supports_follow(&message.conversation)
                            && let Some(table) = self.runner.follow.as_ref()
                        {
                            let key = route.follow_key(&message.conversation);
                            match table.ticket(&key, SystemTime::now()) {
                                ticket @ follow::FollowTicket::Active { .. } => {
                                    if ticket.admits(&message.message_id) { self.start_session(&mut sessions, &generation, message); }
                                },
                                follow::FollowTicket::Lapsed => message.receive_span.in_scope(|| self.leave_follow(&mut sessions, &mut follow_pending, key, route.route_index, follow::LeaveCause::Lapse)),
                                follow::FollowTicket::Absent => {},
                            }
                        }
                    }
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
                        TransportEvent::Connected { name, identity } => {
                            Arc::make_mut(&mut self.identities).insert(name, identity);
                        }
                        TransportEvent::Message(message) => {
                            let received = message.receive_span.clone();
                            received.in_scope(|| {
                                self.dispatch_group_stop(&mut controls, &message);
                                self.dispatch(&mut sessions, &mut follow_pending, *message);
                            });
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
                        TransportEvent::FollowLeave { transport, conversation, subject, invitation, private_thread, received, received_at } => {
                            let generation = self.active.load();
                            for route in generation.routes.follow_routes(&transport, &conversation) {
                                received.in_scope(|| {
                                    if conversation.kind == ConversationKind::GroupDirectMessage || private_thread {
                                        self.stop_group_follow(&mut controls, route, &conversation, &subject, (invitation, follow::LeaveCause::Reaction, received_at));
                                    } else {
                                        let key = route.follow_key(&conversation);
                                        if let Some(table) = self.runner.follow.as_ref() {
                                            table.note_stop(&key, received_at);
                                        }
                                        self.leave_follow(&mut sessions, &mut follow_pending, key, route.route_index, follow::LeaveCause::Reaction);
                                    }
                                });
                            }
                        }
                        TransportEvent::Question(press) => {
                            let Some(driver) = self.drivers.get(&press.transport).cloned() else { continue };
                            let Some(slack) = driver.slack() else { continue };
                            let received = press.received.clone();
                            let generation = self.active.load();
                            if let Some(resolution) = slack.answer_question(*press, &generation.routes) {
                                controls.spawn(async move {
                                    if let Some(slack) = driver.slack() {
                                        slack.close_question(resolution.edit).await;
                                    }
                                }.instrument(received.clone()));
                                if let Some(message) = resolution.message {
                                    received.in_scope(|| self.start_session(&mut sessions, &generation, message));
                                }
                            }
                        }
                        TransportEvent::CancelRequested(request) => {
                            self.stop_by_button(&mut controls, &mut follow_pending, &request);
                        }
                    }
                }
            }
        }

        if let Some(store) = self.runner.offers() {
            store.stop_checks();
        }
        self.runner.gate.close_line();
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
        drop(follow_pending);
        self.runner.jobs.seal();

        if timeout_at(
            stop_at,
            drain_sessions(&mut ticks, &mut sessions, &mut controls),
        )
        .await
        .is_err()
        {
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
                event: "gateway_sessions_abandoned",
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
        if timeout_at(
            deadline + THREAD_EXIT_TIMEOUT,
            self.runner.thread_owner.shutdown(),
        )
        .await
        .is_err()
        {
            dekopon_core::warn_event!(event: "gateway_threads_abandoned", class: "shutdown-timeout");
        }
        if timeout_at(deadline, self.runner.jobs.left_work.drain())
            .await
            .is_err()
        {
            dekopon_core::warn_event!(event: "gateway_left_work_cancel_abandoned", class: "timeout");
        }
        outcome
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one dispatch entry owns stop handling, addressing, and input refusals"
    )]
    pub(crate) fn dispatch(
        &self,
        sessions: &mut JoinSet<()>,
        follow_pending: &mut follow::Debounce,
        mut message: InboundMessage,
    ) {
        // Checked before the route lookup and the addressed filter: a reload can unroute a conversation
        // whose person still owns jobs, and a channel stop word like the bot mention plus stop would
        // otherwise be dropped as unaddressed; only this sender's running or pending work may be stopped.
        let generation = self.active.load();
        let route = generation.routes.route_index(&message);
        let stop = self.stop_word(&generation, &message);
        let room_stop = stop.is_some()
            && (message.slack_private_follow
                || (message.is_slack_group_dm()
                    && (matches!(message.message_id, MessageId::Follow(..))
                        || route.is_some_and(|(_, route)| {
                            route.supports_follow(&message.conversation)
                        }))));
        if !room_stop
            && matches!(message.message_id, MessageId::Follow(..))
            && !route.is_some_and(|(_, route)| {
                route.follow
                    && self.runner.follow.as_ref().is_some_and(|table| {
                        table
                            .ticket(&route.follow_key(&message.conversation), SystemTime::now())
                            .admits(&message.message_id)
                    })
            })
        {
            collection::disposition(&message.receive_span, "follow-inactive");
            return;
        }
        if let Some(cause) = stop {
            // A stop heard through the follow waits for its grant before it counts.
            if !matches!(message.message_id, MessageId::Follow(..))
                && let Some((_, route)) = route
                && route.supports_follow(&message.conversation)
                && let Some(table) = self.runner.follow.as_ref()
            {
                table.note_stop(
                    &route.follow_key(&message.conversation),
                    message.received_at,
                );
            }
            let mut banished = false;
            if !message.is_slack_group_dm()
                && !message.slack_private_follow
                && let Some(route) = generation.routes.route(&message)
                && route.supports_follow(&message.conversation)
                && let Some(table) = self.runner.follow.as_ref()
            {
                let key = route.follow_key(&message.conversation);
                banished = table.ticket(&key, SystemTime::now()) != follow::FollowTicket::Absent;
                self.leave_follow(sessions, follow_pending, key, route.route_index, cause);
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
            let scope = if room_stop {
                transport::OwnerStop::ExplicitThrough(message.received_at.into_std())
            } else {
                transport::OwnerStop::All
            };
            let mut stopped = self.stop(follow_pending, &request, scope);
            let edits = std::mem::take(&mut stopped.edits);
            if main_box {
                if let Some((count, quiet)) = stopped.by_thread() {
                    let lines = quiet.into_iter().map(|quiet| {
                        let reply = session::stopped_reply(generation.routes.route(&quiet), &quiet);
                        (quiet, reply.to_owned())
                    });
                    let lines = std::iter::once((message, count)).chain(lines).collect();
                    self.say(sessions, &request.transport, lines, edits);
                    return;
                }
            } else {
                if stopped.needs_answer() {
                    self.say_stopped(sessions, message, edits);
                    return;
                }
                self.say(sessions, &request.transport, Vec::new(), edits);
                match stopped.running {
                    CancelOutcome::Cancelled
                    | CancelOutcome::AlreadyCancelled
                    | CancelOutcome::Completing => {
                        message.tracking.finished(MessageOutcome::Cancelled);
                        return;
                    }
                    CancelOutcome::NoSession | CancelOutcome::OtherSubject => {}
                }
            }
            if banished
                || (room_stop
                    && (message.addressed == Some(false)
                        || matches!(message.message_id, MessageId::Follow(..))))
            {
                return;
            }
            if opens_thread && route.is_some() {
                self.say(
                    sessions,
                    &request.transport,
                    vec![(message, session::NOTHING_RUNNING_REPLY.to_owned())],
                    Vec::new(),
                );
                return;
            }
        }
        let addressed = message.addressed.unwrap_or_else(|| {
            self.identities
                .get(&message.transport)
                .is_some_and(|identity| identity.is_addressed(&message.text))
        });
        let Some((route_id, route)) = route else {
            let direct_message = message.conversation.kind == ConversationKind::DirectMessage;
            if addressed || direct_message {
                tracing::info!(
                    event = "gateway_message_ignored",
                    transport = %message.transport,
                    reason = "unrouted",
                    conversation.kind = message.conversation.kind.as_str(),
                    conversation.container = message.conversation.container.as_deref().unwrap_or_default(),
                    addressing_cause = if direct_message { "direct_message" } else { "mention" },
                    "gateway.message.ignored"
                );
            } else {
                tracing::debug!(
                    event = "gateway_message_ignored",
                    transport = %message.transport,
                    reason = "unrouted",
                    conversation.kind = message.conversation.kind.as_str(),
                    conversation.container = message.conversation.container.as_deref().unwrap_or_default(),
                    "gateway.message.ignored"
                );
            }
            message.tracking.finished(MessageOutcome::Unrouted);
            return;
        };
        if !addressed && trigger_removed(route, &message) {
            session::record_admission(&message, "ignored", 0, Some("trigger-removed"));
            return;
        }
        let inherited_thread = message
            .thread_continuation
            .as_ref()
            .is_some_and(|continuation| continuation.inherited)
            && !(message.is_slack_group_dm() && route.supports_follow(&message.conversation));
        let own_request = ((addressed && message.reaction_agent().is_none()) || inherited_thread)
            && route.supports_follow(&message.conversation)
            && !message.is_slack_group_dm();
        let taken_follow = own_request.then(|| route.follow_key(&message.conversation));
        if inherited_thread
            && let Some(key) = &taken_follow
            && let Some(table) = self.runner.follow.as_ref()
            && table.ticket(key, SystemTime::now()) == follow::FollowTicket::Lapsed
        {
            self.leave_follow(
                sessions,
                follow_pending,
                key.clone(),
                route_id,
                follow::LeaveCause::Lapse,
            );
        }
        if !matches!(message.message_id, MessageId::Follow(..))
            && message.conversation.kind != ConversationKind::DirectMessage
            && !addressed
            && !inherited_thread
            && message.trigger_instructions.is_none()
        {
            if !message.is_slack_group_dm()
                && route.supports_follow(&message.conversation)
                && let Some(table) = self.runner.follow.as_ref()
            {
                let key = route.follow_key(&message.conversation);
                match table.ticket(&key, SystemTime::now()) {
                    follow::FollowTicket::Active { invitation, .. }
                        if message.transport_kind == ChatTransportKind::Slack
                            && message.conversation.kind == ConversationKind::Thread
                            && self.runner.gate.has_session(&message)
                            && let MessageId::Native(id) = &mut message.message_id =>
                    {
                        message.message_id = MessageId::Follow(std::mem::take(id), invitation);
                    }
                    follow::FollowTicket::Active { invitation, .. } => {
                        hold_reply(follow_pending, key, invitation, message, route_id);
                        return;
                    }
                    follow::FollowTicket::Lapsed => {
                        self.leave_follow(
                            sessions,
                            follow_pending,
                            key,
                            route_id,
                            follow::LeaveCause::Lapse,
                        );
                        return;
                    }
                    follow::FollowTicket::Absent => {}
                }
            }
            if !matches!(message.message_id, MessageId::Follow(..)) {
                tracing::debug!(
                    event = "gateway_message_ignored",
                    transport = %message.transport,
                    reason = "not-addressed",
                    "gateway.message.ignored"
                );
                return;
            }
        }
        if let Some(refusal) = message.refusal() {
            message
                .receive_span
                .in_scope(|| collection::record_received(&message));
            collection::disposition(&message.receive_span, refusal.reason());
            if let Some(driver) = self.drivers.get(&message.transport).cloned()
                && let Some(permit) = self.runner.gate.refusal()
            {
                let receipt = message.receive_span.clone();
                sessions.spawn(
                    async move {
                        let _permit = permit;
                        session::answer_outside_session(&driver, &message, refusal.reply()).await;
                    }
                    .instrument(receipt),
                );
            }
            return;
        }
        if let Some(key) = taken_follow
            && let Some(table) = self.runner.follow.as_ref()
        {
            let ticket = table.ticket(&key, SystemTime::now());
            follow_pending.lend(&key, ticket, &mut message);
            let (landed, mut place) = tokio::sync::oneshot::channel();
            self.start_session_with_ticket(
                sessions,
                &generation,
                message,
                Some(session::Asker::Landing(landed)),
                None,
            );
            // Admission answers before this call returns, and a refused turn leaves the lines held.
            if place.try_recv().is_ok() {
                follow_pending.remove(&key);
            }
            return;
        }
        self.start_session(sessions, &generation, message);
    }

    pub(crate) fn stop_by_button(
        &self,
        tasks: &mut JoinSet<()>,
        follow_pending: &mut follow::Debounce,
        request: &CancelRequest,
    ) {
        let mut stopped = self.stop(follow_pending, request, transport::OwnerStop::All);
        let edits = std::mem::take(&mut stopped.edits);
        if stopped.needs_answer()
            && let Some(message) = stopped.answer_under()
        {
            self.say_stopped(tasks, message, edits);
        } else {
            self.say(tasks, &request.transport, Vec::new(), edits);
        }
    }

    // The quiet time starts over, because a line that came due now would find every place still taken.
    fn give_back(&self, follow_pending: &mut follow::Debounce, held: InboundMessage) {
        let generation = self.active.load();
        if let MessageId::Follow(_, invitation) = held.message_id
            && let Some(route) = generation.routes.route(&held)
            && route.supports_follow(&held.conversation)
            && let Some(table) = self.runner.follow.as_ref()
        {
            let key = route.follow_key(&held.conversation);
            if table
                .ticket(&key, SystemTime::now())
                .admits(&held.message_id)
            {
                hold_reply(follow_pending, key, invitation, held, route.route_index);
                return;
            }
        }
        collection::disposition(&held.receive_span, "follow-inactive");
    }

    fn stop(
        &self,
        follow_pending: &mut follow::Debounce,
        request: &CancelRequest,
        scope: transport::OwnerStop,
    ) -> Stopped {
        // The turn goes first: once it's cancelled it starts no more jobs, so the jobs found next are all of them.
        let session::StopOutcome {
            running,
            cancelled,
            dropped,
            unheard,
        } = self.runner.gate.cancel_owner_work(request, scope);
        for reply in unheard {
            self.give_back(follow_pending, reply);
        }
        let dropped = dropped.into_iter().map(|queued| queued.message).collect();
        let jobs = self.runner.jobs.cancel_owner_work(request, scope);
        self.runner.jobs.tell_agent(&jobs);
        let (questions, edits) = self
            .drivers
            .get(&request.transport)
            .and_then(|driver| driver.slack())
            .map(|slack| slack.cancel_questions(request, scope))
            .unwrap_or_default();
        let (transport, via) = (&request.transport, via_label(request.via));
        match running.ignored_reason() {
            None => tracing::info!(
                event = "gateway_session_stop_requested",
                %transport,
                via,
                "gateway.session.stop.requested"
            ),
            Some(reason) => tracing::debug!(
                event = "gateway_session_stop_ignored",
                %transport,
                reason,
                "gateway.session.stop.ignored"
            ),
        }
        Stopped {
            running,
            cancelled,
            dropped,
            jobs,
            questions,
            edits,
        }
    }

    fn say_stopped(
        &self,
        tasks: &mut JoinSet<()>,
        message: InboundMessage,
        edits: Vec<serde_json::Value>,
    ) {
        let generation = self.active.load();
        let reply = session::stopped_reply(generation.routes.route(&message), &message).to_owned();
        let transport = message.transport.clone();
        self.say(tasks, &transport, vec![(message, reply)], edits);
    }

    // One stop takes one permit whatever it ended, so a nearly full pool still tells every thread.
    fn say(
        &self,
        tasks: &mut JoinSet<()>,
        transport: &str,
        lines: Vec<(InboundMessage, String)>,
        edits: Vec<serde_json::Value>,
    ) {
        if lines.is_empty() && edits.is_empty() {
            return;
        }
        if let Some(driver) = self.drivers.get(transport).cloned()
            && let Some(permit) = self.runner.gate.refusal()
        {
            tasks.spawn(
                async move {
                    let _permit = permit;
                    for (message, reply) in lines {
                        session::answer_outside_session(&driver, &message, &reply)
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
            for (message, _) in lines {
                message.tracking.finished(MessageOutcome::Cancelled);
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

    pub(crate) fn dispatch_group_stop(&self, stops: &mut JoinSet<()>, message: &InboundMessage) {
        if !message.is_slack_group_dm() && !message.slack_private_follow {
            return;
        }
        let generation = self.active.load();
        let Some(cause) = self.stop_word(&generation, message) else {
            return;
        };
        let MessageId::Follow(_, invitation) = message.message_id else {
            return;
        };
        if let Some(route) = generation
            .routes
            .route(message)
            .filter(|route| route.supports_follow(&message.conversation))
        {
            self.stop_group_follow(
                stops,
                route,
                &message.conversation,
                &message.subject,
                (invitation, cause, message.received_at),
            );
        }
    }

    fn stop_group_follow(
        &self,
        stops: &mut JoinSet<()>,
        route: &crate::routes::BoundRoute,
        conversation: &Conversation,
        subject: &dekopon_core::AttestedSubject,
        (expected, cause, at): (u64, follow::LeaveCause, tokio::time::Instant),
    ) {
        let Some(table) = self.runner.follow.as_ref().map(Arc::clone) else {
            return;
        };
        let key = route.follow_key(conversation);
        // The reservation must precede the task's first poll because room turns dequeue independently.
        let Some(stop) = table.begin_group_stop(&key, expected, SystemTime::now()) else {
            return;
        };
        let runner = Arc::clone(&self.runner);
        let agent = route.agent.clone();
        let transport = route.transport.clone();
        let conversation = conversation.clone();
        let subject = subject.clone();
        let request = CancelRequest {
            transport: transport.clone(),
            place: StopPlace::Conversation(conversation.clone()),
            subject: subject.name().canonical(),
            via: dekopon_agent::CancelVia::StopReply,
        };
        let cutoff = match cause {
            follow::LeaveCause::StopWord | follow::LeaveCause::Mute => Some(at.into_std()),
            follow::LeaveCause::Reaction | follow::LeaveCause::Lapse => None,
        };
        let level = route.claim_level();
        let route = route.route_index;
        stops.spawn(
            async move {
                let invoke = async {
                    let claim = Attestation::for_chat(
                        subject,
                        agent,
                        ChatScopeClaim {
                            level,
                            transport: transport
                                .parse()
                                .map_err(session::SessionError::TransportId)?,
                            kind: ChatTransportKind::Slack,
                            conversation,
                            participant: None,
                            delivery: None,
                            github: None,
                            trigger: Trigger::Message,
                        },
                    );
                    let ids = dekopon_agent::IdSequence::for_session();
                    let result = runner
                        .broker
                        .leg_client()?
                        .invoke(
                            Some(claim),
                            InvocationRequest {
                                id: ids.next_invocation(),
                                capability: follow::LEAVE
                                    .parse()
                                    .expect("the follow capability ID is valid"),
                                trace_parent: ids.trace_parent(),
                                secret_use: None,
                                input: serde_json::json!({}),
                            },
                            InvokeAssets::default(),
                            async |_| UpcallExit {
                                status: 1,
                                stderr: "A native stop cannot run scripts.".to_owned(),
                                usage: ChildUsage::default(),
                            },
                        )
                        .await?;
                    Ok::<_, session::SessionError>(result.result.outcome)
                };
                let decision = timeout(runner.broker.frame.io_timeout, invoke).await;
                if let Some(cutoff) = cutoff {
                    // An explicit parent may already have been admitting a child when stop arrived.
                    runner
                        .jobs
                        .cancel_owner_work(&request, transport::OwnerStop::ExplicitThrough(cutoff));
                }
                let (reason, error) = match decision {
                    Ok(Ok(InvocationOutcome::Succeeded)) => {
                        let invitation = stop.invitation;
                        table.note_stop(&key, at);
                        if let Some(exclusive) = stop.suspend(&table, &key).await {
                            runner.gate.cancel_invitation(&key, invitation, &request);
                            runner.jobs.cancel_invitation(&key, invitation, &request);
                            drop(exclusive);
                            persist_follow_leave(table, key, route, cause, Some(invitation)).await;
                        }
                        return;
                    }
                    Ok(Ok(InvocationOutcome::Denied)) => ("unauthorized", None),
                    Ok(Ok(InvocationOutcome::Failed)) => ("provider-failure", None),
                    Ok(Err(error)) => (error.category(), Some(error)),
                    Err(_) => ("timeout", None),
                };
                tracing::info!(
                    audit.event = "gateway.follow",
                    operation = "refused",
                    route,
                    reason,
                    error = error.as_ref().map(tracing::field::display),
                    "gateway.follow"
                );
            }
            .in_current_span(),
        );
    }

    fn leave_follow(
        &self,
        sessions: &mut JoinSet<()>,
        pending: &mut follow::Debounce,
        key: String,
        route: usize,
        cause: follow::LeaveCause,
    ) {
        let Some(table) = self.runner.follow.as_ref() else {
            return;
        };
        let suspended = if matches!(cause, follow::LeaveCause::Lapse) {
            table.suspend_lapsed(&key, SystemTime::now())
        } else {
            table.suspend(&key)
        };
        if !suspended {
            return;
        }
        pending.remove(&key);
        sessions.spawn(
            persist_follow_leave(Arc::clone(table), key, route, cause, None).in_current_span(),
        );
    }

    pub(crate) fn dispatch_delivery(
        &self,
        sessions: &mut JoinSet<()>,
        message: InboundMessage,
        ticket: crate::transport::github::AdmissionTicket,
    ) {
        let generation = self.active.load();
        let listed = match &message.message_id {
            MessageId::Github(batch) => generation
                .routes
                .github_route(
                    &message.transport,
                    &message.conversation,
                    message.subject.name(),
                    batch.lead().event,
                )
                .is_some(),
            MessageId::Native(_)
            | MessageId::QuestionAnswer(_)
            | MessageId::Follow(..)
            | MessageId::Wake { .. }
            | MessageId::Subagent { .. }
            | MessageId::Job { .. } => false,
        };
        if !listed
            || !self.drivers.contains_key(&message.transport)
            || message.addressed == Some(false)
        {
            session::record_admission(&message, "ignored", 0, None);
            ticket.answer(crate::transport::github::Acked::Ignored);
            return;
        }
        if let (Some(store), MessageId::Github(batch)) = (&self.runner.wakes, &message.message_id)
            && let Some(route) = generation.routes.route(&message)
            && matches!(
                batch.lead().action.as_ref().map(|action| action.as_str()),
                Some("synchronize" | "closed")
            )
            && store.matches_subscription(&route.agent, batch.lead())
        {
            let Ok(mut waiting) = self.runner.gate.wait_for_subscription_check() else {
                session::record_admission(&message, "busy", 0, Some("subscription-admission"));
                ticket.answer(transport::github::Acked::Busy);
                return;
            };
            let ticket = if waiting.has_place() {
                ticket
            } else {
                ticket.queued()
            };
            let runner = Arc::clone(&self.runner);
            let active = Arc::clone(&self.active);
            let drivers = Arc::clone(&self.drivers);
            let calls = self.calls.clone();
            let store = Arc::clone(store);
            let route = route.clone();
            let event = batch.lead().clone();
            let receipt = message.receive_span.clone();
            let span = receipt.clone();
            sessions.spawn(async move {
                if waiting.subscription_check().await.is_err() {
                    session::record_admission(&message, "busy", 0, Some("subscription-admission"));
                    return;
                }
                match session::connect(&runner, &route, &message).await {
                    Ok(leg) => drop(leg),
                    Err(error) => {
                        tracing::info!(audit.event = "gateway.admission", admission.trigger = "pr-subscription", subscription.operation = "ignored", reason = "repository-admission", error = %error, "gateway.admission");
                        ticket.answer(transport::github::Acked::Ignored);
                        return;
                    }
                }
                let generation = active.load_full();
                if !generation.routes.github_route(&message.transport, &message.conversation, message.subject.name(), event.event).is_some_and(|current| current.agent == route.agent) {
                    session::record_admission(&message, "ignored", 0, Some("subscription-route-lost"));
                    ticket.answer(transport::github::Acked::Ignored);
                    return;
                }
                let agent = route.agent.clone();
                let closed = event.action.as_ref().is_some_and(|action| action.as_str() == "closed");
                let store_span = tracing::Span::current();
                let delivery = offload(move || store_span.in_scope(|| store.deliver_subscriptions(&agent, &event, SystemTime::now()))).await;
                let delivery = match delivery {
                    Ok(Ok(delivery)) => delivery,
                    Ok(Err(crate::store::StoreFailed)) => {
                        dekopon_core::error_event!(
                            event: "gateway_wake_store_failed",
                            class: "store-failed"
                        );
                        ticket.answer(transport::github::Acked::Busy);
                        return;
                    }
                    Err(error) => {
                        dekopon_core::error_event!(
                            event: "gateway_wake_store_failed",
                            class: dekopon_core::TaskOutcome::from(error).category()
                        );
                        ticket.answer(transport::github::Acked::Busy);
                        return;
                    }
                };
                drop(waiting);
                if !delivery.matched && closed
                {
                    session::record_admission(&message, "ignored", 0, None);
                    ticket.answer(transport::github::Acked::Ignored);
                    return;
                }
                if !delivery.matched {
                    run_routed_delivery(runner, active, drivers, calls, message, (Some(ticket), None)).await;
                    return;
                }
                let (tickets, answer) = ticket.split(delivery.fired.len());
                let wakes = delivery.fired.into_iter().zip(tickets).map(|(wake::Delivery { fired, ticket: delivered }, ticket)| {
                    let runner = Arc::clone(&runner);
                    let active = Arc::clone(&active);
                    let drivers = Arc::clone(&drivers);
                    let calls = calls.clone();
                    let receipt = &receipt;
                    async move {
                        let agent = fired.agent().clone();
                        let wake = fired.into_inbound();
                        dekopon_telemetry::link_span(&wake.receive_span, receipt);
                        let generation = active.load_full();
                        if !generation.routes.route(&wake).is_some_and(|route| route.agent == agent) {
                            session::record_admission(&wake, "ignored", 0, Some("subscription-route-lost"));
                            ticket.answer(transport::github::Acked::Ignored);
                            return;
                        }
                        run_routed_delivery(runner, active, drivers, calls, wake, (Some(ticket), Some(delivered))).await;
                    }
                });
                tokio::join!(answer, futures_util::future::join_all(wakes));
            }.instrument(span));
            return;
        }
        if let MessageId::Github(batch) = &message.message_id
            && batch.lead().event == GithubEvent::PullRequest
            && batch
                .lead()
                .action
                .as_ref()
                .is_some_and(|action| action.as_str() == "closed")
        {
            session::record_admission(&message, "ignored", 0, None);
            ticket.answer(transport::github::Acked::Ignored);
            return;
        }
        self.start_session_with_ticket(
            sessions,
            &generation,
            message,
            Some(session::Asker::Github(ticket)),
            None,
        );
    }

    fn start_question(
        &self,
        sessions: &mut JoinSet<()>,
        jobs::Question { message, landed }: jobs::Question,
    ) {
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
            None => self.start_session_with_ticket(
                sessions,
                &generation,
                message,
                Some(session::Asker::Landing(landed)),
                None,
            ),
        }
    }

    fn invitation_lapsed(&self, message: &InboundMessage) -> bool {
        message
            .message_id
            .asked_under()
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
    ) {
        self.start_session_with_ticket(sessions, generation, message, None, None);
    }

    fn start_session_with_ticket(
        &self,
        sessions: &mut JoinSet<()>,
        generation: &ServingGeneration,
        message: InboundMessage,
        asker: Option<session::Asker>,
        delivery: Option<wake::DeliveryTicket>,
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
        let active = Arc::clone(&self.active);
        let calls = self.calls.clone();
        sessions.spawn(session::run_session_serving(
            Arc::clone(&self.runner),
            route.clone(),
            message,
            driver,
            (generation.serving(self.calls.as_ref()), asker, delivery),
            move |message, _| {
                let generation = active.load();
                let route = current_route(&generation, message)?;
                Some((route.clone(), generation.serving(calls.as_ref())))
            },
        ));
    }

    fn start_wake(&self, sessions: &mut JoinSet<()>, delivery: wake::Delivery) {
        let wake::Delivery { fired, ticket } = delivery;
        let agent = fired.agent().clone();
        let id = fired.id();
        let message = fired.into_inbound();
        let generation = self.active.load();
        let answering = generation
            .routes
            .route(&message)
            .is_some_and(|route| route.agent == agent);
        let receipt = message.receive_span.clone();
        receipt.in_scope(
            || tracing::info!(event = "gateway_wake_fired", wake.id = %id, "gateway.wake.fired"),
        );
        if answering {
            self.start_session_with_ticket(sessions, &generation, message, None, Some(ticket));
            return;
        }
        receipt.in_scope(|| {
            dekopon_core::warn_event!(
                event: "gateway_wake_orphaned",
                class: "not-answering",
                wake.id = %id
            )
        });
        sessions.spawn(
            async move {
                drop(offload(move || ticket.settle(wake::DeliveryDisposition::Orphaned)).await);
            }
            .instrument(receipt),
        );
    }

    fn start_job_notice(&self, sessions: &mut JoinSet<()>, notice: wake::JobNotice) {
        let wake::JobNotice { report, ticket } = notice;
        let job = match report {
            wake::JobReport::Finished(job) => {
                self.start_notice(sessions, job.message(), Some(ticket));
                return;
            }
            wake::JobReport::Restored(job) => job,
        };
        let row = &job.row;
        let Some(anchor) = &job.anchor else {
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
                "job {} ended, but the gateway restarted before it could tell you; its output is gone",
                row.id
            ),
        };
        let mut message = anchor.job_inbound(
            row.id,
            format!("[gateway: {headline}]\n{}", row.script_head),
            None,
        );
        job.withdrawal.covers(&mut message);
        self.start_notice(sessions, message, Some(ticket));
    }

    fn start_notice(
        &self,
        sessions: &mut JoinSet<()>,
        message: InboundMessage,
        ticket: Option<wake::DeliveryTicket>,
    ) {
        let generation = self.active.load();
        if answers(&generation, &message) && self.drivers.contains_key(&message.transport) {
            self.start_session_with_ticket(sessions, &generation, message, None, ticket);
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

fn persist_follow_leave(
    table: Arc<follow::FollowTable>,
    key: String,
    route: usize,
    cause: follow::LeaveCause,
    invitation: Option<u64>,
) -> impl Future<Output = ()> {
    tracing::info!(
        audit.event = "gateway.follow",
        operation = "banished",
        cause = cause.label(),
        route,
        "gateway.follow"
    );
    async move {
        match offload(move || match invitation {
            Some(invitation) => table.finish_group_stop(&key, invitation),
            None => table.leave(&key),
        })
        .await
        {
            Ok(Ok(())) => {}
            _ => dekopon_core::warn_event!(
                audit.event = "gateway.follow",
                operation = "refused",
                route,
                reason = "persistence",
                "gateway.follow"
            ),
        }
    }
}

fn trigger_removed(route: &crate::routes::BoundRoute, message: &InboundMessage) -> bool {
    message.trigger_instructions.is_some() && route.trigger.is_none()
}

fn hold_reply(
    follow_pending: &mut follow::Debounce,
    key: String,
    invitation: u64,
    message: InboundMessage,
    route: usize,
) {
    if !follow_pending.offer(key, invitation, message, tokio::time::Instant::now()) {
        tracing::info!(
            audit.event = "gateway.follow",
            operation = "refused",
            route,
            reason = "capacity",
            "gateway.follow"
        );
    }
}

// A reload may have stopped listing what a waiting message was admitted for.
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
        MessageId::Native(_)
        | MessageId::QuestionAnswer(_)
        | MessageId::Github(_)
        | MessageId::Follow(..)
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
    (ticket, delivery): (
        Option<transport::github::AdmissionTicket>,
        Option<wake::DeliveryTicket>,
    ),
) {
    let generation = active.load_full();
    let Some(route) = current_route(&generation, &mut message).cloned() else {
        session::record_admission(&message, "ignored", 0, Some("route-lost"));
        if let Some(ticket) = ticket {
            ticket.answer(transport::github::Acked::Ignored);
        }
        return;
    };
    let Some(driver) = drivers.get(&message.transport).cloned() else {
        session::record_admission(&message, "ignored", 0, Some("no-driver"));
        if let Some(ticket) = ticket {
            ticket.answer(transport::github::Acked::Ignored);
        }
        return;
    };
    let agent = route.agent.clone();
    let serving = generation.serving(calls.as_ref());
    session::run_session_serving(
        runner,
        route,
        message,
        driver,
        (serving, ticket.map(session::Asker::Github), delivery),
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
        | GatewaydError::MessageStatus(_)
        | GatewaydError::WakeQueryTask(_)
        | GatewaydError::ReloadTask(_)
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
                        | InferenceError::OverBudget(_) => None,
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
        | GatewaydError::MessageStatus(_)
        | GatewaydError::WakeQueryTask(_)
        | GatewaydError::ReloadTask(_)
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
        | GatewaydError::MessageStatus(_)
        | GatewaydError::WakeQueryTask(_)
        | GatewaydError::ReloadTask(_)
        | GatewaydError::Probe(_)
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
            return;
        };
        let raw = report.raw;
        if let Err(unsettled) = self.activate(candidate).await {
            let identity = match &unsettled {
                Unsettled::Monitor(cause) => raw.refusing("monitor").refusing(&cause.to_string()),
                Unsettled::Proxy(_) => raw.refusing("proxy-model"),
            };
            if !self.unreported(identity) {
                return;
            }
            match unsettled {
                Unsettled::Monitor(cause) => dekopon_core::warn_event!(
                    event: "gateway_reload_monitor_failed",
                    class: "broker-monitor",
                    cause = %cause
                ),
                Unsettled::Proxy(error) => {
                    self.rejected = Some(raw);
                    dekopon_core::warn_event!(
                        event: "gateway_reload_refused",
                        class: "proxy-model",
                        applied = false,
                        active_generation.digest = %self.gateway_digest,
                        rejected_generation.digest = %raw.digest(),
                        error = %reload_problem(&GatewaydError::Proxy(error))
                    );
                }
            }
        }
    }

    fn unreported(&mut self, raw: config::RawCandidate) -> bool {
        self.unsettled.replace(raw) != Some(raw)
    }

    async fn activate(&mut self, candidate: Candidate) -> Result<(), Unsettled> {
        let refreshed_proxy = if candidate.config.models != self.config.models
            || candidate.routes.guests() != self.active.load().routes.guests()
        {
            match (
                self.active.load().proxy.is_some(),
                candidate.config.proxy.as_ref(),
            ) {
                (true, Some(_)) => match crate::proxy::build(
                    candidate.routes.guests(),
                    &candidate.config.models,
                    &self.credentials,
                    &self.metering,
                ) {
                    Ok(proxy) => Some(proxy),
                    Err(error) => return Err(Unsettled::Proxy(error)),
                },
                _ => None,
            }
        } else {
            None
        };
        let broker = &candidate.config.broker;
        let client = BrokerClient::new(&broker.socket_path, broker.server_uid, broker.frame)?;
        let observed = client.observe_generation().await?;
        match observed.outcome {
            GenerationOutcome::Active => {}
            GenerationOutcome::Refused => return Err(ClientError::UnexpectedResponse.into()),
        }
        let Ok(digest) = serving_digest(&candidate, &observed.digest) else {
            return Ok(());
        };
        self.settle(candidate, observed, digest, refreshed_proxy);
        Ok(())
    }

    fn settle(
        &mut self,
        candidate: Candidate,
        broker: Generation,
        digest: String,
        refreshed_proxy: Option<Arc<ModelProxy>>,
    ) {
        let config = ServingConfig {
            gateway: candidate.files,
            broker: broker.files,
        };
        let repaired = self.unsettled.take().is_some();
        if digest == self.gateway_digest {
            let serving = self.active.load();
            if serving.config != config {
                self.sources = candidate.sources;
                self.active.store(Arc::new(ServingGeneration {
                    config,
                    ..(**serving).clone()
                }));
            }
            if repaired {
                tracing::info!(
                    event = "gateway_reload_applied",
                    generation.digest = %digest,
                    category.count = 0,
                    categories = "",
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
            config,
            _digest: digest.clone(),
        }));
        candidate.config.emit_effective_indicators();
        self.credentials.set_active_models(&candidate.config.models);
        self.gate.resize(candidate.config.sessions.max_concurrent);
        for budget in &candidate.config.metering.budgets {
            self.metering.reload_limits(&budget.agent, &budget.meters);
        }
        self.config = candidate.config;
        self.sources = sources;
        tracing::info!(
            event = "gateway_reload_applied",
            generation.digest = %digest,
            category.count = categories.len(),
            categories = %categories.join(","),
            "gateway.reload.applied"
        );
        self.record_recovery(&digest);
        self.gateway_digest = digest;
        self.credentials.retire();
    }

    fn record_recovery(&mut self, digest: &str) {
        if let Some(rejected) = self.rejected.take() {
            tracing::info!(
                event = "gateway_reload_recovered",
                generation.digest = digest,
                rejected_generation.digest = %rejected.digest(),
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
                capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
            assert_eq!(refused.len(), index + 1);
            let reason = refused[index].field("error").unwrap();
            assert_eq!(reason, expected);
            assert!(!reason.contains(SENTINEL));
            assert!(!reason.contains("83, 69, 78"));
        }
    }

    #[test]
    fn probe_reload_record_omits_vendor_model_but_boot_retains_its_diagnostic() {
        use crate::{ProbeError, ProbeProblem};
        use dekopon_model::error::{InferenceError, ProtocolFailure};

        const SENTINEL: &str = "configured-vendor-model-secret-sentinel";
        let problem = GatewaydError::Probe(Box::new(ProbeProblem {
            effort: None,
            model: "router".to_owned(),
            vendor_model: SENTINEL.to_owned(),
            file: "gateway.yaml".into(),
            routes: Vec::new(),
            source: ProbeError::Vendor(InferenceError::Protocol(ProtocolFailure::NoChoices)),
        }));
        assert!(
            error_chain(&problem).contains(SENTINEL),
            "boot output is unchanged"
        );
        let (capture, _guard) = crate::tests::capture_spans();
        let reason = reload_problem(&problem);
        dekopon_core::warn_event!(
            event: "gateway_reload_refused",
            class: "probe",
            applied = false,
            error = %reason
        );
        let refused =
            capture.events_where("dekopon_gatewayd", &[("event", "gateway_reload_refused")]);
        assert_eq!(refused.len(), 1);
        let error = refused[0].field("error").unwrap();
        assert!(error.contains("router"), "{error}");
        assert!(error.contains("probe failed"), "{error}");
        assert!(error.contains("protocol"), "{error}");
        assert!(!error.contains(SENTINEL), "{error}");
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
            _digest: "old".into(),
        }));
        let previous = active.load_full();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let routed = Arc::clone(&active);
        let serving = tokio::spawn(async move {
            axum::serve(
                listener,
                ModelProxy::router_current(CurrentGeneration(
                    routed,
                    Arc::default(),
                    Arc::default(),
                )),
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
