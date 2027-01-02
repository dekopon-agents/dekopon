#![forbid(unsafe_code)]
#![cfg(unix)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]
mod asset;
mod cache_key;
mod calls;
mod children;
mod collection;
mod config;
mod control;
mod conversation;
pub mod fauxlack;
mod follow;
mod gateway;
mod jobs;
mod memory;
use memory::journal;
mod message_status;
mod metering;
mod probe;
mod progress;
mod proxy;
pub use control::openapi as control_openapi;
mod pr_subscription;
mod routes;
mod session;
mod settings;
mod spools;
mod store;
mod summary;
mod threads;
mod transport;
mod wake;

pub mod cli;

use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};

use dekopon_broker_protocol::BrokerClient;
use dekopon_concurrency::{Backpressure, Sender, offload};
use dekopon_config::LocalCatalog;
use dekopon_process::ShellThreads;
use futures_util::Stream;
use thiserror::Error;
use tokio::task::JoinSet;
use tracing::Instrument as _;

pub use config::{
    CONFIG_API_VERSION, CheckedSetting, ConfigApiVersion, ConfigError, ConfigProblem,
    DEFAULT_FORGET_AFTER, DEFAULT_STOP_WORDS, FolderProblem, FolderSettings, FolderWarning,
    GatewayChanges, GatewaydConfig, HARD_MAX_CONFIG_BYTES, Listener, ListenerOwner, LivenessConfig,
    LivenessSettings, MemoryConfig, MemoryLevel, MemoryMode, MemoryPolicy, MemoryWindow,
    ProgressSurface, ReactionConfig, ResolvedConfig, ResolvedJournal, ResolvedRoute,
    ResolvedTelemetry, SeenReaction, TelemetryConfig, TransportConfig, WorkingReaction,
};
pub use probe::{NotProbed, ProbeError, ProbeProblem, ProbeScope};
pub use routes::{RouteError, RouteProblem};
pub use session::SessionError;
pub use store::{ConversationKey, StoreError, SyncMode};
pub use transport::TransportError;

use crate::{
    asset::AssetStore,
    config::render_problems,
    conversation::ConversationStore,
    routes::RoutingTable,
    session::{
        ConfiguredModels, ModelCache, ModelCredentialError, SessionGate, SessionRunner,
        model_bearer_token,
    },
    transport::{
        AssetFetcher, ChatDriver, ChatTransport, ThreadOwnership, TransportEvent,
        discord::{DiscordTransport, MessageContent},
        github::GithubTransport,
        slack::SlackTransport,
        telegram::TelegramTransport,
        whatsapp::WhatsappTransport,
    },
};

pub const OTEL_LOG_FILTER: &str =
    "dekopon_=warn,dekopon_gatewayd::summary=info,model=warn,job=debug,meter=info,sync=trace";
pub const OTEL_TRACE_FILTER: &str = "dekopon_gatewayd=trace,dekopon_agent=trace,dekopon_process=trace,dekopon_shell=trace,dekopon_model=trace,gateway=debug,prompt=debug,model=debug,asset=debug,shell=debug,job=debug,broker=debug,provider=debug,http=debug,credential=debug,memory=debug,telemetry=debug,sync=trace,hyper=off,h2=off,reqwest=off,tungstenite=off,tokio_tungstenite=off";

const EGRESS_USER_AGENT: &str = concat!("dekopon-gatewayd/", env!("CARGO_PKG_VERSION"));
const INBOUND_BUFFER: usize = 64;
const ONE_SHOT_ASSET_IDLE: Duration = Duration::from_secs(60 * 60);

#[must_use]
pub fn current_uid() -> u32 {
    rustix::process::geteuid().as_raw()
}

pub async fn telemetry_settings(
    config_path: impl AsRef<Path>,
    uid: u32,
) -> Result<Option<ResolvedTelemetry>, GatewaydError> {
    Ok(config::load(config_path, uid).await?.telemetry)
}

#[cfg(test)]
async fn boot_candidate(config_path: &Path) -> Result<(Candidate, Prepared), GatewaydError> {
    boot_candidate_with_service(config_path, &config::InProcess::default()).await
}

async fn boot_candidate_with_service(
    config_path: &Path,
    service: &config::InProcess,
) -> Result<(Candidate, Prepared), GatewaydError> {
    let (candidate, report) = load_candidate_with_service(
        config_path,
        None,
        config::LoadMode::Boot,
        None,
        None,
        service,
    )
    .await;
    candidate
        .and_then(|mut candidate| {
            let prepared = candidate.prepared.take()?;
            Some((candidate, prepared))
        })
        .ok_or_else(|| GatewaydError::from_problems(report.problems))
}

pub async fn run(
    config_path: impl AsRef<Path>,
    signals: impl Stream<Item = ()> + Send,
    shutdown_wait: Duration,
    shell_threads: u32,
) -> Result<(), GatewaydError> {
    run_with_service(
        config_path.as_ref(),
        (signals, shutdown_wait),
        &config::InProcess::default(),
        shell_threads,
    )
    .await
}

pub async fn run_fauxlack<F>(
    config_path: impl AsRef<Path>,
    shutdown: F,
    fauxlack: fauxlack::Fauxlack,
    shell_threads: u32,
) -> Result<(), GatewaydError>
where
    F: Future<Output = ()> + Send,
{
    run_with_service(
        config_path.as_ref(),
        (futures_util::stream::once(shutdown), Duration::ZERO),
        &config::InProcess {
            fauxlack: Some(fauxlack),
            #[cfg(test)]
            disk: tests::ScriptedDisk::default(),
        },
        shell_threads,
    )
    .await
}

#[expect(
    clippy::too_many_lines,
    reason = "gateway boot owns resident transports and reload owners until shutdown"
)]
async fn serve_with_service(
    config_path: &Path,
    (signals, shutdown_wait): (impl Stream<Item = ()> + Send, Duration),
    service: &config::InProcess,
    shell_threads: u32,
) -> Result<gateway::Exit, GatewaydError> {
    let (
        candidate,
        Prepared {
            transports: built_transports,
            generation,
        },
    ) = boot_candidate_with_service(config_path, service).await?;
    let config = &candidate.config;
    let (durable, store_fatal, restored) =
        acquire_store_for(config, Arc::clone(&generation.load().routes)).await?;
    #[cfg(test)]
    if let Some(store) = &durable {
        tests::observe_store(store);
    }

    let broker_client = BrokerClient::new(
        &config.broker.socket_path,
        config.broker.server_uid,
        config.broker.frame,
    )
    .map_err(GatewaydError::BrokerProbe)?;
    let capabilities = broker_client
        .capabilities()
        .await
        .map_err(GatewaydError::BrokerProbe)?;
    let broker_generation = broker_client
        .observe_generation()
        .await
        .map_err(GatewaydError::BrokerProbe)?;
    if broker_generation.outcome != dekopon_broker_protocol::GenerationOutcome::Active {
        return Err(GatewaydError::BrokerGeneration);
    }
    tracing::info!(
        name: "gateway.broker.ready",
        { capability.count = capabilities.len() },
        "gateway.broker.ready"
    );
    let (journal, boot) = match open_journal(config.journal.clone(), &config.memory).await? {
        Some((journal, boot)) => (Some(journal), Some(boot)),
        None => (None, None),
    };
    let follow = follow_table(
        config.routes.iter().any(|route| route.follow),
        config.journal.is_some(),
        durable.clone(),
        restored.follows,
    );
    generation.set_follow(follow.clone());
    let mut drivers: BTreeMap<String, Arc<dyn ChatDriver>> = BTreeMap::new();
    let mut asset_fetchers: HashMap<String, Arc<dyn AssetFetcher>> = HashMap::new();
    let mut thread_ownership: HashMap<String, Arc<dyn ThreadOwnership>> = HashMap::new();
    let (sender, receiver) =
        dekopon_concurrency::Queue::backpressure("gateway.inbound", INBOUND_BUFFER);
    let mut readers = JoinSet::new();
    let refusal = StartRefusal::for_services(built_transports.len());
    let mut transports = Vec::with_capacity(built_transports.len());
    for transport in built_transports {
        let transport = register_transport(
            transport,
            &mut drivers,
            &mut asset_fetchers,
            &mut thread_ownership,
        );
        if let Some(store) = &durable
            && let Some(marks) = transport.driver().catchup_marks()
        {
            marks
                .restore(Arc::clone(store))
                .await
                .map_err(|store::StoreFailed| GatewaydError::CatchupMarks {
                    transport: transport.name().to_owned(),
                })?;
        }
        transports.push(transport);
    }
    for (key, claim) in restored.ownership {
        if let Some(ownership) = key
            .transport()
            .and_then(|transport| thread_ownership.get(transport.as_str()))
        {
            ownership.claim(claim);
        }
    }

    let assets_path = config.assets.clone();
    let conversations = config.sessions.max_conversations;
    let budget = config.sessions.asset_retention_bytes;
    let running = session::Folder::new(durable.clone());
    // Before a chat is read, so what is read finds the marks past a cut turn's own messages, and
    // before the assets are attached, which deletes every file that no saved turn names.
    let (mut cut, histories, store) = {
        let marks = drivers
            .iter()
            .filter_map(|(name, driver)| Some((name.clone(), Arc::clone(driver.catchup_marks()?))))
            .collect();
        let store = durable.clone();
        let (running, journal) = (Arc::clone(&running), journal.clone());
        let (follow, serving) = (follow.clone(), generation.load());
        offload(move || {
            let now = SystemTime::now();
            let histories = match store {
                Some(store) => children::Histories::restore(store, now)?,
                None => children::Histories::default(),
            };
            let assets = AssetStore::with_retention(conversations, ONE_SHOT_ASSET_IDLE, budget);
            let assets = match assets_path {
                Some(path) => assets
                    .with_storage(&path)
                    .map_err(|error| GatewaydError::AssetStore { error })?,
                None => assets,
            };
            let cut = session::Start {
                assets: &assets,
                histories: &histories,
                folder: &running,
                journal: journal.as_deref(),
                follow: follow.as_ref(),
                routes: &serving.routes,
                now,
            }
            .recover(&marks)?;
            Ok::<_, GatewaydError>((cut, histories, assets))
        })
        .await
        .map_err(|source| GatewaydError::TransportTask(dekopon_core::TaskOutcome::from(source)))??
    };
    cut.report();

    for transport in transports {
        readers.spawn(read_transport(Box::new(transport), sender.clone(), refusal));
    }
    #[cfg(test)]
    tests::before_resume(follow.as_ref()).await;

    let journal_dir = config.journal.as_ref().map(|journal| journal.dir.clone());
    let cache_keys = offload(move || match journal_dir {
        Some(dir) => cache_key::CacheKeySecret::load_or_create(&dir),
        None => cache_key::CacheKeySecret::generate(),
    })
    .await
    .map_err(|source| GatewaydError::TransportTask(dekopon_core::TaskOutcome::from(source)))??;
    if journal.is_some() {
        for route in generation.load().routes.routes() {
            memory::generation::report_policy(route);
        }
    }
    let (offers, replay) = wake::WakeStore::restored_with_job_rooms(
        durable.as_ref(),
        restored.wakes,
        restored.reserved,
        restored.jobs,
        std::mem::take(&mut cut.job_rooms),
        config
            .wakes
            .as_ref()
            .map_or_else(config::WakeBounds::default, |wakes| wakes.bounds),
    );
    let reserved_jobs = offers.reserved_job_ids();
    // Without either, the store only holds finished jobs, and no turn gets the `wake` command.
    let wakes = (config.wakes.is_some() || durable.is_some()).then(|| Arc::clone(&offers));
    let configured =
        Arc::new(ConfiguredModels::new(&config.broker).map_err(GatewaydError::BrokerProbe)?);
    let budgets = config.metering.clone();
    let spend = durable.clone();
    let metering = offload(move || {
        metering::at_boot(
            &budgets,
            dekopon_model_token_governor::Metering::system_clock(),
            spend,
        )
    })
    .await
    .map_err(|source| GatewaydError::TransportTask(dekopon_core::TaskOutcome::from(source)))??;
    let metering = Arc::new(metering);
    let journal_assets = journal.clone();
    let assets = offload(move || {
        if let Some(journal) = journal_assets {
            store
                .attach_journal(&journal)
                .map_err(|error| GatewaydError::Journal {
                    kind: match error {
                        journal::JournalError::Io { kind } => kind,
                        journal::JournalError::Corrupt(_) => std::io::ErrorKind::InvalidData,
                    },
                })?;
        }
        store
            .report_startup()
            .map_err(|error| GatewaydError::AssetStore { error })?;
        Ok::<_, GatewaydError>(Arc::new(store))
    })
    .await
    .map_err(|source| GatewaydError::TransportTask(dekopon_core::TaskOutcome::from(source)))??;
    let models = Arc::new(ModelCache::new(
        Arc::clone(&configured) as Arc<dyn session::ModelFactory>
    ));
    let engine = journal.as_ref().map(|journal| {
        memory::engine::channel(
            Arc::clone(journal),
            Arc::clone(&assets),
            Arc::default(),
            config.memory.summaries.queue,
            config.memory.summaries.concurrency,
        )
    });
    if let Some(journal) = &journal {
        journal.attach_spools(broker_client.clone());
    }
    let thread_owner = threads::Owner::new(shell_threads);
    let mail = Arc::new(store::MailStore::at_boot(durable.as_ref())?);
    let runner = Arc::new(SessionRunner {
        pending_notices: dekopon_concurrency::Mutex::new(
            "session.pending_notices",
            Default::default(),
        ),
        broker: config.broker.clone(),
        models: Arc::clone(&models),
        summaries: engine.as_ref().map(|(sender, _)| sender.clone()),
        gate: SessionGate::new(config.sessions.max_concurrent),
        reply_on_busy: config.sessions.reply_on_busy,
        conversations: ConversationStore::with_cache_keys(
            config.sessions.max_conversations,
            cache_keys,
        ),
        follow,
        journal,
        assets: Arc::clone(&assets),
        asset_fetchers,
        thread_ownership,
        wakes,
        durable: durable.clone(),
        footer_templates: Arc::new(progress::FooterTemplates::new(
            config.sessions.max_conversations,
        )),
        mail,
        jobs: Arc::new(
            jobs::Jobs::new(config.sessions.max_jobs, Arc::clone(&thread_owner))
                .with_folder(Arc::clone(&running), reserved_jobs)
                .with_ended_jobs(offers),
        ),
        metering: Arc::clone(&metering),
        shell_threads: ShellThreads::new(shell_threads, tokio::runtime::Handle::current()),
        thread_owner: Arc::clone(&thread_owner),
        running,
    });
    let mut owned_tasks = JoinSet::new();
    let boot_proxy = boot_proxy(config, &candidate.routes, &configured, &metering)?;

    owned_tasks.spawn(spools::run(
        broker_client,
        runner.journal.clone(),
        Duration::from_millis(config.memory.retention.spool_sweep_after_ms.get()),
    ));

    let inspect = gateway::reminder_signal();
    tracing::info!(
        name: "gateway.started",
        { transport.count = config.transports.len(),
        route.count = candidate.routes.len(),
        reminders.signal = inspect.as_ref().map(|_| "SIGUSR1") },
        "gateway.started"
    );

    let mut terminal = Ok(());
    let (shutdown, quiet) =
        gateway::quiet::when_to_stop(signals, shutdown_wait, Arc::clone(&runner));
    let stopped = async {
        terminal = supervise_transports(&mut readers, shutdown).await;
        readers.abort_all();
    };
    let shutdown_grace = config.shutdown_grace;
    let proxy_listener = config.proxy.clone();
    let control_listener = config.control_api.clone();
    let control_stores = control::Stores {
        durable: durable.clone(),
        templates: Arc::clone(&runner.footer_templates),
    };
    let mail_room = session::MailRoom::of(&runner);
    let runner_threads = runner.shell_threads.clone();
    let live_calls = Arc::new(calls::LiveCalls::new(histories));
    let children = Arc::new(children::Children::new(Arc::clone(&live_calls), &runner));
    fauxlack::socket::listen(config, &mut owned_tasks)
        .await
        .map_err(GatewaydError::Fauxlack)?;
    let _discovery = fauxlack::gateways::announce(config.fauxlack_socket.as_deref()).await;
    let gateway = gateway::Gateway::serving(
        runner,
        generation.clone(),
        Arc::new(BTreeMap::new()),
        Arc::new(drivers),
    )
    .with_durable(durable, store_fatal, Some(replay))
    .with_cut_turns(cut)
    .with_live_calls(Arc::clone(&live_calls))
    .with_quiet_watch(quiet)
    .with_reload_owners(
        config_path.to_path_buf(),
        candidate,
        broker_generation,
        gateway::ResidentModels {
            credentials: Arc::clone(&configured),
            proxy: boot_proxy,
        },
    )?;
    if let Some(resolved) = &proxy_listener {
        proxy::listen(resolved, gateway.proxy_router(), &mut owned_tasks)
            .await
            .map_err(GatewaydError::Proxy)?;
    }
    if let Some(control) = control_listener {
        control
            .listen(
                generation.clone(),
                control_stores,
                mail_room,
                (live_calls, children),
                &mut owned_tasks,
            )
            .await
            .map_err(GatewaydError::ControlApi)?;
    }
    if let Some((sender, dispatcher)) = engine {
        dispatcher.start(
            generation.clone(),
            models,
            Arc::clone(&thread_owner),
            runner_threads,
            &mut owned_tasks,
        );
        if let Some(boot) = boot {
            enqueue_boot(&sender, boot).await;
        }
    }
    let exit = gateway
        .serve_until_stopped(receiver, stopped, shutdown_grace, inspect)
        .await;
    readers.abort_all();
    owned_tasks.shutdown().await;
    configured.drain_credentials().await;
    assets.shutdown().await;
    while let Some(result) = readers.join_next().await {
        match result {
            Ok(Err(problem)) => dekopon_core::warn_event!(
                event: "gateway_transport_stopped",
                class: problem.source.category(),
                error: &problem.source,
                transport = %problem.transport
            ),
            Err(error) if !error.is_cancelled() => dekopon_core::error_event!(
                event: "gateway_transport_task_failed",
                class: dekopon_core::TaskOutcome::from_join_error(error).category()
            ),
            Ok(Ok(())) | Err(_) => {}
        }
    }
    drop(sender);
    if let Err(error) = terminal {
        dekopon_core::error_event!(
            event: "gateway_stopped",
            class: "transport-failed",
            error: &error
        );
        return Err(error);
    }
    Ok(exit)
}

async fn run_with_service(
    config_path: &Path,
    shutdown: (impl Stream<Item = ()> + Send, Duration),
    service: &config::InProcess,
    shell_threads: u32,
) -> Result<(), GatewaydError> {
    let exit = serve_with_service(config_path, shutdown, service, shell_threads).await?;
    match exit.finish().await {
        ServeOutcome::Shutdown => {
            tracing::info!(
                name: "gateway.stopped",
                reason = "shutdown",
                "gateway.stopped"
            );
            Ok(())
        }
        ServeOutcome::TransportsLost => {
            dekopon_core::error_event!(event: "gateway_stopped", class: "transports-lost");
            Err(GatewaydError::TransportsLost)
        }
        ServeOutcome::ReloadStopped(cause) => {
            dekopon_core::error_event!(
                event: "gateway_stopped",
                class: "reload-stopped",
                error: cause.as_ref()
            );
            Err(*cause)
        }
        ServeOutcome::ReloadPanicked(failure) => {
            dekopon_core::error_event!(
                event: "gateway_stopped",
                class: "reload-task-failed",
                error: &failure
            );
            Err(GatewaydError::ReloadTask(failure))
        }
        ServeOutcome::WakeQueryFailed(failure) => {
            dekopon_core::error_event!(
                event: "gateway_stopped",
                class: "wake-query-task-failed",
                error: &failure
            );
            Err(GatewaydError::WakeQueryTask(failure))
        }
        ServeOutcome::StoreFailed(cause) => {
            dekopon_core::error_event!(
                event: "gateway_stopped",
                class: "store-failed",
                error: &cause,
                error.category = cause.category()
            );
            Err(GatewaydError::Store(cause))
        }
    }
}

struct RestoredState {
    wakes: Vec<store::WakeRow>,
    reserved: Option<dekopon_agent::wake::WakeId>,
    jobs: Vec<(store::ConversationKey, store::JobRow)>,
    follows: Vec<(follow::FollowHome, store::FollowRow)>,
    ownership: Vec<(store::ConversationKey, transport::ThreadClaim)>,
}

type AcquiredStore = (
    Option<Arc<store::DurableStore>>,
    Option<store::FatalWatch>,
    RestoredState,
);

#[cfg(test)]
async fn acquire_store(
    config: &ResolvedConfig,
    routes: &RoutingTable,
) -> Result<AcquiredStore, GatewaydError> {
    acquire_store_for(config, Arc::new(routes.clone())).await
}

async fn acquire_store_for(
    config: &ResolvedConfig,
    routes: Arc<RoutingTable>,
) -> Result<AcquiredStore, GatewaydError> {
    let task = |source| GatewaydError::TransportTask(dekopon_core::TaskOutcome::from(source));
    let settings = config.durable.clone();
    let persistence = offload(move || store::Persistence::at_boot(settings.as_ref()))
        .await
        .map_err(task)??;
    let mut restored = RestoredState {
        wakes: Vec::new(),
        reserved: None,
        jobs: Vec::new(),
        follows: Vec::new(),
        ownership: Vec::new(),
    };
    let acquired = match persistence {
        store::Persistence::Memory => {
            if config.wakes.is_some() || config.routes.iter().any(|route| route.follow) {
                dekopon_core::warn_event!(
                    event: "gateway_store_memory",
                    class: "memory-only",
                    warning = "waits-lost-on-restart"
                );
            }
            return Ok((None, None, restored));
        }
        store::Persistence::Durable(acquired) => *acquired,
    };
    let store::Acquired {
        store,
        report,
        fatal,
    } = acquired;
    tracing::info!(
        name: "gateway.store.acquired",
        { store.schema = %report.schema,
        store.migrated.from = report.migration.as_ref().map(|migrated| migrated.from.to_string()),
        store.backup = report.migration.as_ref().map(|migrated| migrated.backup.display().to_string()) },
        "gateway.store.acquired"
    );
    if let Some(old) = &report.old_wakes {
        dekopon_core::warn_event!(
            event: "gateway_old_wakes_unread",
            class: "unsupported",
            path = %old.display(),
            remedy = "this release doesn't read this file. If a release from 0.100 to 0.131 has \
                already run with sessions.durable set to this store, it imported the wakes and \
                there is nothing to do. If not, stop the gateway, move the store aside, start \
                0.131 once with the same sessions.durable, then start this release again"
        );
    }
    let reading = Arc::clone(&store);
    let serving = Arc::clone(&routes);
    let rows = offload(move || reading.restore_for(SystemTime::now(), Some(&serving)))
        .await
        .map_err(task)??;
    let mut skipped = 0usize;
    for (_, row) in rows.wakes {
        restored.reserved = restored.reserved.max(Some(row.id));
        let destination = routes.saved_destination(&row.anchor);
        let kept = match (destination.answering(), &row.kind) {
            (Some(route), _) if route.agent != row.anchor.agent => row.under_another_agent(),
            (Some(_), store::WakeRowKind::Subscription(_)) => Some(row),
            (
                Some(route),
                store::WakeRowKind::Once { .. }
                | store::WakeRowKind::Watch(_)
                | store::WakeRowKind::Repeat(_)
                | store::WakeRowKind::Digest(_),
            ) => route.stores_memory().then_some(row),
            (None, store::WakeRowKind::Once { .. }) if destination.disabled(&row.anchor.agent) => {
                Some(row)
            }
            (None, _) => {
                dekopon_core::warn_event!(
                    event: "gateway_wake_restore_skipped",
                    class: "no-route",
                    wake.schedule.trace_id = row.anchor.scheduled_in.map(|p| tracing::field::display(p.trace())),
                    wake.id = %row.id
                );
                None
            }
        };
        match kept {
            Some(row) => restored.wakes.push(row),
            None => skipped += 1,
        }
    }
    for (key, row) in rows.interrupted_jobs {
        if routes
            .saved_destination(&row.anchor)
            .answering()
            .is_some_and(|route| route.agent == row.anchor.agent && route.stores_memory())
        {
            restored.jobs.push((key, row));
        } else {
            skipped += 1;
        }
    }
    for (key, row) in rows.follows {
        let durable = key.as_ref().is_some_and(|key| {
            let (Some(transport), Some((container, conversation))) =
                (key.transport(), key.coordinates())
            else {
                return false;
            };
            routes.routes().any(|route| {
                route.follow
                    && route.transport == transport.as_str()
                    && route.stores_memory()
                    && follow::follow_key(
                        &route.transport,
                        route.agent.as_str(),
                        container.as_deref(),
                        &conversation,
                    ) == row.key
            })
        });
        match key {
            Some(key) if durable => restored
                .follows
                .push((follow::FollowHome::Conversation(key), row)),
            Some(_) => skipped += 1,
            None => restored.follows.push((follow::FollowHome::Retained, row)),
        }
    }
    for (key, claim) in rows.ownership {
        let durable = key
            .transport()
            .zip(claim.subject())
            .is_some_and(|(transport, subject)| {
                routes
                    .find(transport.as_str(), &claim.conversation(), &subject)
                    .is_some_and(|route| route.stores_memory())
            });
        if durable {
            restored.ownership.push((key, claim));
        } else {
            skipped += 1;
        }
    }
    tracing::info!(
        name: "gateway.store.restored",
        { store.wakes = restored.wakes.len(),
        store.jobs.interrupted = restored.jobs.len(),
        store.follows = restored.follows.len(),
        store.ownership = restored.ownership.len(),
        store.skipped = skipped },
        "gateway.store.restored"
    );
    Ok((Some(store), Some(fatal), restored))
}

async fn enqueue_boot(sender: &memory::engine::Sender, boot: memory::journal::records::Boot) {
    let enqueued = boot.tasks.len();
    for task in boot.tasks {
        sender.enqueue(task).await;
    }
    tracing::info!(
        name: "gateway.memory.startup",
        { memory.journals.reset = boot.reset,
        memory.slots.requeued = boot.requeued,
        memory.slots.enqueued = enqueued,
        memory.slots.overflowed = boot.overflowed },
        "gateway.memory.startup"
    );
}

async fn open_journal(
    config: Option<config::ResolvedJournal>,
    memory: &config::ResolvedSettings,
) -> Result<Option<(Arc<journal::Journal>, memory::journal::records::Boot)>, GatewaydError> {
    let Some(config) = config else {
        return Ok(None);
    };
    let limits = journal::Limits {
        max_age: std::time::Duration::from_millis(memory.retention.max_age_ms.get()),
        agent_ages: memory
            .agents
            .iter()
            .map(|(id, agent)| (id.as_str().to_owned(), agent.max_age))
            .collect(),
        agent_bytes: memory
            .agents
            .iter()
            .map(|(id, agent)| (id.as_str().to_owned(), agent.max_bytes.get()))
            .collect(),
        max_bytes_per_agent: memory.retention.max_bytes_per_agent.get(),
    };
    let queue = memory.summaries.queue;
    let journal = offload(move || {
        journal::Journal::boot(
            &config.dir,
            limits,
            config.retention,
            queue,
            SystemTime::now(),
        )
    })
    .await
    .map_err(|source| GatewaydError::TransportTask(dekopon_core::TaskOutcome::from(source)))?
    .map_err(|error| GatewaydError::Journal {
        kind: match error {
            journal::JournalError::Io { kind } => kind,
            journal::JournalError::Corrupt(_) => std::io::ErrorKind::InvalidData,
        },
    })?;
    Ok(Some((Arc::new(journal.0), journal.1)))
}

fn follow_table(
    enabled: bool,
    journal: bool,
    durable: Option<Arc<store::DurableStore>>,
    follows: Vec<(follow::FollowHome, store::FollowRow)>,
) -> Option<Arc<follow::FollowTable>> {
    (enabled || journal).then(|| {
        Arc::new(follow::FollowTable::restored(
            durable,
            follows,
            SystemTime::now(),
        ))
    })
}

fn boot_proxy(
    config: &ResolvedConfig,
    routes: &RoutingTable,
    configured: &ConfiguredModels,
    metering: &Arc<dekopon_model_token_governor::Metering>,
) -> Result<Option<Arc<dekopon_model_proxy::ModelProxy>>, GatewaydError> {
    for subject in proxy::listed_guests(config.proxy.as_ref()) {
        dekopon_core::warn_event!(
            event: "gateway_proxy_guest_models_deprecated",
            class: "deprecated",
            vm.subject = subject
        );
    }
    config
        .proxy
        .as_ref()
        .map(|_| proxy::build(routes.guests(), &config.models, configured, metering))
        .transpose()
        .map_err(GatewaydError::Proxy)
}

fn guest_model_warnings(config: &ResolvedConfig) -> impl Iterator<Item = CheckWarning> + '_ {
    proxy::listed_guests(config.proxy.as_ref()).map(|subject| CheckWarning::GuestModels {
        subject: subject.to_owned(),
    })
}

#[derive(Debug, Default)]
pub struct CheckReport {
    pub problems: Vec<GatewaydError>,
    pub warnings: Vec<CheckWarning>,
    pub settings: Vec<CheckedSetting>,
    pub(crate) raw: config::RawCandidate,
}

#[derive(Debug, Error)]
pub enum CheckWarning {
    #[error(transparent)]
    Route(#[from] FolderWarning),
    #[error("baseline routes did not bind, so every model is probed")]
    BaselineRoutes {
        #[source]
        source: Box<GatewaydError>,
    },
    #[error("transport {transport} reads {variable} from the environment at boot")]
    TransportCredential { transport: String, variable: String },
    #[error("model {model} reads {variable} from the environment at boot")]
    ModelCredential { model: String, variable: String },
    #[error(
        "sessions.memory.path is unset. Chat history expires on idle or restart and memory tools are unavailable.{}",
        if *durable {
            " On persistent routes, sessions.durable.path can still hold unencrypted subagent conversations and tool results across restarts."
        } else {
            ""
        }
    )]
    MemoryWithoutJournal { durable: bool },
    #[error(
        "sessions.durable is unset. Token budgets are counted in memory, so a restart resets all token budgets. Set sessions.durable.path to keep the count"
    )]
    BudgetsWithoutStore,
    #[error(
        "proxy guest {subject:?} lists models, which is deprecated: drop the key to run it on its agent's model"
    )]
    GuestModels { subject: String },
    #[error("{stage} not checked: a stage it needs failed")]
    Skipped { stage: Stage },
    #[error("model {model} not probed: {reason}")]
    NotProbed { model: String, reason: NotProbed },
    #[error("{} did not load, so every model is probed", .path.display())]
    Baseline {
        path: std::path::PathBuf,
        #[source]
        source: ConfigError,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stage {
    Catalog,
    Routes,
    Credentials,
    Probe,
}

impl std::fmt::Display for Stage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Catalog => "agent catalog",
            Self::Routes => "routes",
            Self::Credentials => "credentials",
            Self::Probe => "vendor probe",
        })
    }
}

pub async fn check(
    config_path: impl AsRef<Path>,
    catalog_path: Option<&Path>,
    probe: Option<&ProbeScope>,
) -> CheckReport {
    load_candidate(
        config_path.as_ref(),
        catalog_path,
        config::LoadMode::Check,
        probe.map(|scope| (scope, &probe::Vendor::LIVE)),
    )
    .await
    .1
}

pub struct CheckedRoutes {
    config: ResolvedConfig,
    routes: RoutingTable,
}

impl CheckedRoutes {
    pub fn aws_logins(
        &self,
    ) -> Vec<(
        &str,
        Option<&dekopon_core::AgentId>,
        dekopon_broker_protocol::aws::AwsTarget,
    )> {
        let mut logins = Vec::new();
        for config in self.routes.models.values() {
            if let config::ModelConfig::Bedrock {
                name,
                login: Some(login),
                region,
                model,
                ..
            } = config.as_ref()
            {
                let target = dekopon_model::bedrock::target(login.clone(), region, model);
                let agents = self
                    .routes
                    .routes()
                    .filter(|route| route.binds(name))
                    .map(|route| &route.agent)
                    .collect::<std::collections::BTreeSet<_>>();
                if agents.is_empty() {
                    logins.push((name.as_str(), None, target));
                } else {
                    logins.extend(
                        agents
                            .into_iter()
                            .map(|agent| (name.as_str(), Some(agent), target.clone())),
                    );
                }
            }
        }
        logins
    }

    pub async fn load(config: &Path, catalog: Option<&Path>) -> Result<Self, GatewaydError> {
        let (candidate, report) =
            load_candidate(config, catalog, config::LoadMode::Check, None).await;
        let candidate = candidate.ok_or_else(|| GatewaydError::from_problems(report.problems))?;
        Ok(Self {
            config: candidate.config,
            routes: candidate.routes,
        })
    }

    pub fn routes(&self) -> impl Iterator<Item = (&ResolvedRoute, &TransportConfig)> {
        self.config.routes.iter().filter_map(|route| {
            self.config
                .transports
                .iter()
                .find(|transport| transport.name() == route.transport)
                .map(|transport| (route, transport))
        })
    }

    #[must_use]
    pub fn selected(
        &self,
        transport: &str,
        conversation: &dekopon_broker_protocol::Conversation,
        subject: &dekopon_core::Subject,
    ) -> Option<&dekopon_broker_protocol::FolderPath> {
        self.routes
            .find(transport, conversation, subject)
            .map(|route| &route.path)
    }
}

pub async fn check_diff(
    config: &Path,
    previous: &Path,
    catalog: Option<&Path>,
) -> Result<GatewayChanges, Vec<GatewaydError>> {
    let (previous, proposed) = tokio::join!(
        load_candidate(previous, catalog, config::LoadMode::Check, None),
        load_candidate(config, catalog, config::LoadMode::Check, None),
    );
    match (previous, proposed) {
        ((Some(mut previous), _), (Some(mut proposed), _)) => {
            previous
                .sources
                .relativize_catalog(catalog.unwrap_or(&previous.config.catalog_path));
            proposed
                .sources
                .relativize_catalog(catalog.unwrap_or(&proposed.config.catalog_path));
            let mut changes = previous
                .sources
                .changes(&proposed.sources)
                .map_err(|error| vec![error.into()])?;
            let mut seen = std::collections::BTreeSet::new();
            changes.swap.retain(|category| seen.insert(*category));
            Ok(changes)
        }
        ((_, mut previous), (_, proposed)) => {
            previous.problems.extend(proposed.problems);
            Err(previous.problems)
        }
    }
}

pub(crate) struct Candidate {
    files: Vec<dekopon_broker_protocol::gateway_control::ConfigFile>,
    pub(crate) sources: config::GatewaySources,
    pub(crate) config: ResolvedConfig,
    pub(crate) routes: RoutingTable,
    pub(crate) prepared: Option<Prepared>,
}

pub(crate) async fn load_candidate(
    config_path: &Path,
    catalog_path: Option<&Path>,
    mode: config::LoadMode,
    probe: Option<(&ProbeScope, &probe::Vendor)>,
) -> (Option<Candidate>, CheckReport) {
    load_candidate_against(config_path, catalog_path, mode, probe, None).await
}

pub(crate) async fn load_candidate_against(
    config_path: &Path,
    catalog_path: Option<&Path>,
    mode: config::LoadMode,
    probe: Option<(&ProbeScope, &probe::Vendor)>,
    active: Option<(&ResolvedConfig, &config::GatewaySources, &RoutingTable)>,
) -> (Option<Candidate>, CheckReport) {
    let service = active
        .map(|(config, _, _)| config.service.clone())
        .unwrap_or_default();
    load_candidate_with_service(config_path, catalog_path, mode, probe, active, &service).await
}

struct ReadSources {
    settings: config::SourceSnapshot,
    catalog_sources: config::SourceSnapshot,
    config: Option<ResolvedConfig>,
    catalog: Option<LocalCatalog>,
    report: CheckReport,
}

fn read_sources(
    config_path: &Path,
    catalog_path: Option<&Path>,
    mode: config::LoadMode,
    probing: bool,
    service: &config::InProcess,
) -> ReadSources {
    let uid = current_uid();
    let mut reader = service.reader(uid);
    let mut report = CheckReport::default();
    let settings = reader.settings(config_path);
    let mut config = match &settings {
        Ok(sources) => {
            let (config, refusals) =
                config::load_settings(config_path, sources, uid, mode, service);
            report
                .problems
                .extend(refusals.into_iter().map(GatewaydError::from));
            config
        }
        Err(_) => None,
    };
    if probing
        && mode == config::LoadMode::Check
        && let Some(candidate) = &mut config
        && let Err(error) = candidate.load_model_ca_bundles()
    {
        report.problems.push(error.into());
        config = None;
    }
    let catalog_path = catalog_path.or(config.as_ref().map(|config| config.catalog_path.as_path()));
    let loaded = catalog_path.map(|path| LocalCatalog::load_with(path, &mut reader));
    let catalog = match (loaded, reader.confirm()) {
        (Some(_), Err(moved)) => {
            report.problems.push(moved.into());
            None
        }
        (Some(Ok(catalog)), Ok(())) => Some(catalog),
        (Some(Err(error)), Ok(())) => {
            report.problems.extend(catalog_problems(error));
            None
        }
        (None, _) => {
            report.skipped(Stage::Catalog);
            None
        }
    };
    let catalog_sources = reader.take();
    report.raw = config::RawCandidate::of(settings.as_ref(), &catalog_sources);
    let settings = settings.unwrap_or_else(|error| {
        report.problems.insert(0, error.into());
        config::SourceSnapshot::default()
    });
    ReadSources {
        settings,
        catalog_sources,
        config,
        catalog,
        report,
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only refused sources are taken out; every other problem stays as the catalog reported it"
)]
fn catalog_problems(error: dekopon_config::ConfigError) -> Vec<GatewaydError> {
    use dekopon_config::{CatalogProblem, ConfigError, SkillError};
    let refused = |refusal| GatewaydError::Config(config::ConfigError::from(refusal));
    let (path, problems) = match error {
        ConfigError::Refused(refusal) => return vec![refused(refusal)],
        ConfigError::Invalid { path, problems } => (path, problems),
        other => return vec![GatewaydError::Catalog(other)],
    };
    let mut reported = Vec::new();
    let mut kept = Vec::new();
    for problem in problems {
        match problem {
            CatalogProblem::InstructionsRefused { source, .. } => reported.push(refused(source)),
            CatalogProblem::Skill {
                agent,
                path,
                source,
            } => match *source {
                SkillError::Refused(refusal) => reported.push(refused(refusal)),
                other => kept.push(CatalogProblem::Skill {
                    agent,
                    path,
                    source: Box::new(other),
                }),
            },
            other => kept.push(other),
        }
    }
    if !kept.is_empty() {
        reported.push(GatewaydError::Catalog(ConfigError::Invalid {
            path,
            problems: kept,
        }));
    }
    reported
}

fn check_reload(
    active: &config::GatewaySources,
    proposed: &config::GatewaySources,
) -> Result<(), config::ConfigError> {
    let categories = active.changes(proposed)?.restart_required;
    if categories.is_empty() {
        Ok(())
    } else {
        Err(config::ConfigError::RestartRequired { categories })
    }
}

async fn load_candidate_with_service(
    config_path: &Path,
    catalog_path: Option<&Path>,
    mode: config::LoadMode,
    probe: Option<(&ProbeScope, &probe::Vendor)>,
    active: Option<(&ResolvedConfig, &config::GatewaySources, &RoutingTable)>,
    service: &config::InProcess,
) -> (Option<Candidate>, CheckReport) {
    let refused = |error: config::ConfigError| {
        let mut report = CheckReport::default();
        report.problems.push(error.into());
        (None, report)
    };
    let config_path = match config::absolute(config_path) {
        Ok(path) => path,
        Err(error) => return refused(error),
    };
    let read = offload({
        let config_path = config_path.clone();
        let catalog_path = catalog_path.map(Path::to_path_buf);
        let probing = probe.is_some();
        let service = service.clone();
        move || {
            read_sources(
                &config_path,
                catalog_path.as_deref(),
                mode,
                probing,
                &service,
            )
        }
    })
    .await;
    let ReadSources {
        settings,
        catalog_sources,
        config,
        catalog,
        mut report,
    } = match read {
        Ok(read) => read,
        Err(join) => return refused(config::ConfigError::interrupted(&config_path, join)),
    };
    let routes = match (&config, &catalog) {
        (Some(config), Some(catalog)) => match RoutingTable::bind(config, catalog) {
            Ok(routes) => Some(routes),
            Err(error) => {
                report.problems.push(error.into());
                None
            }
        },
        (None, _) | (_, None) => {
            report.skipped(Stage::Routes);
            None
        }
    };
    let prepared = match (&config, &routes) {
        (Some(config), Some(routes)) => {
            if mode == config::LoadMode::Check
                && config.journal.is_none()
                && routes.has_persistent_memory()
            {
                report.warnings.push(CheckWarning::MemoryWithoutJournal {
                    durable: config.durable.is_some(),
                });
            }
            if mode == config::LoadMode::Check {
                match config::checked(&config.origins, &settings) {
                    Ok(rows) => report.settings = rows,
                    Err(error) => report.problems.push(GatewaydError::Config(error)),
                }
                report.warnings.extend(
                    config
                        .route_warnings(routes)
                        .cloned()
                        .map(CheckWarning::Route),
                );
                report.warnings.extend(guest_model_warnings(config));
                if config.durable.is_none()
                    && (!config.metering.budgets.is_empty() || !config.metering.models.is_empty())
                {
                    report.warnings.push(CheckWarning::BudgetsWithoutStore);
                }
            }
            if active.is_none() {
                credentials(config, routes, mode, &mut report)
            } else {
                let problems = model_credential_problems(routes.bound_models(), model_bearer_token);
                if !problems.is_empty() {
                    report.problems.push(GatewaydError::Startup { problems });
                }
                None
            }
        }
        (None, _) | (_, None) => {
            report.skipped(Stage::Credentials);
            None
        }
    };
    let reload_scope = ProbeScope::Every;
    let probe = probe.or_else(|| active.map(|_| (&reload_scope, &probe::Vendor::LIVE)));
    let Some(config) = config else {
        if probe.is_some() {
            report.skipped(Stage::Probe);
        }
        return (None, report);
    };
    let sources = config::GatewaySources {
        config: settings,
        catalog: catalog_sources,
        ca_bundles: config.ca_sources.clone(),
    };
    if let Some((_, old, _)) = active {
        if !report.problems.is_empty() {
            return (None, report);
        }
        if let Err(error) = check_reload(old, &sources) {
            report.problems.push(error.into());
            return (None, report);
        }
    }
    if let Some((scope, vendor)) = probe {
        probe::probe(
            &config,
            routes.as_ref(),
            scope,
            active.map(|(config, _, routes)| (config, routes)),
            vendor,
            &mut report,
        )
        .await;
    }
    let candidate = match (routes, catalog) {
        (Some(routes), Some(catalog)) if report.problems.is_empty() => {
            match config::serving_files(&sources.config, &catalog) {
                Ok(files) => Some(Candidate {
                    files,
                    sources,
                    config,
                    routes,
                    prepared,
                }),
                Err(error) => {
                    report.problems.push(error.into());
                    None
                }
            }
        }
        _ => None,
    };
    (candidate, report)
}

impl CheckReport {
    fn skipped(&mut self, stage: Stage) {
        self.warnings.push(CheckWarning::Skipped { stage });
    }
}

fn credentials(
    config: &ResolvedConfig,
    routes: &RoutingTable,
    mode: config::LoadMode,
    report: &mut CheckReport,
) -> Option<Prepared> {
    match mode {
        config::LoadMode::Boot => match prepare(config, routes) {
            Ok(prepared) => return Some(prepared),
            Err(error) => report.problems.push(error),
        },
        config::LoadMode::Check => {
            for spec in &config.transports {
                report
                    .warnings
                    .extend(spec.env_names().into_iter().map(|variable| {
                        CheckWarning::TransportCredential {
                            transport: spec.name().to_owned(),
                            variable: variable.to_owned(),
                        }
                    }));
            }
            for model in routes.bound_models() {
                let mut required = None;
                let missing = session::model_bearer_token_with(model, |variable| {
                    required = Some(variable.to_owned());
                    None
                })
                .is_err();
                if let (true, Some(variable)) = (missing, required) {
                    report.warnings.push(CheckWarning::ModelCredential {
                        model: model.name().to_owned(),
                        variable,
                    });
                }
            }
        }
    }
    None
}

#[derive(Debug)]
enum ServeOutcome {
    Shutdown,
    TransportsLost,
    ReloadStopped(Box<GatewaydError>),
    ReloadPanicked(dekopon_core::TaskOutcome),
    WakeQueryFailed(dekopon_core::TaskOutcome),
    StoreFailed(StoreError),
}

impl ServeOutcome {
    const fn is_clean(&self) -> bool {
        match self {
            Self::Shutdown => true,
            Self::TransportsLost
            | Self::ReloadStopped(_)
            | Self::ReloadPanicked(_)
            | Self::WakeQueryFailed(_)
            | Self::StoreFailed(_) => false,
        }
    }
}

#[cfg(test)]
pub(crate) use tests::serve;

fn observe_session(result: Result<(), tokio::task::JoinError>) {
    if let Err(error) = result
        && !error.is_cancelled()
    {
        let failure = dekopon_core::TaskOutcome::from_join_error(error);
        dekopon_core::error_event!(event: "gateway_turn_task_failed", class: failure.category());
    }
}

fn spawn_tick(
    runner: &Arc<SessionRunner>,
    routes: &Arc<RoutingTable>,
    live: Option<&Arc<calls::LiveCalls>>,
    store: &Arc<wake::WakeStore>,
    ticks: &mut JoinSet<wake::TickEnd>,
    tick: wake::Tick,
) -> Result<(), threads::Failure> {
    let store = Arc::clone(store);
    let wake = tick.id();
    let Some(admission) = runner
        .gate
        .admit_probe(("wake".to_owned(), tick.id().to_string()))
    else {
        wake::record_skipped_tick(wake, "busy", "every place is taken");
        ticks.spawn(put_back_tick(store, wake));
        return Ok(());
    };
    let ticket = match runner.thread_owner.reserve(&runner.shell_threads) {
        Ok(ticket) => ticket,
        Err(limit) => {
            tracing::info!(
                name: "gateway.wake.tick.skipped",
                { wake.id = %wake,
                reason = "shell-threads",
                limit.maximum = runner.thread_owner.maximum,
                cause = ?limit },
                "gateway.wake.tick.skipped"
            );
            ticks.spawn(put_back_tick(store, wake));
            return Err(threads::Failure::Limit(limit));
        }
    };
    let shell = routes.route_for_anchor(tick.anchor()).map(|route| {
        dekopon_shell::Interpreter::new(
            dekopon_process::Limits {
                max_capability_calls: route.limits.max_capability_calls,
                timeout: store.bounds().watch_probe_max_runtime,
                ..dekopon_process::Limits::default()
            },
            runner.shell_threads.clone(),
        )
        .with_tool_output(Arc::clone(&route.tool_output))
    });
    let broker = runner.broker.clone();
    let runtime = tokio::runtime::Handle::current();
    let run = jobs::ScopedRun::begin(Arc::clone(&runner.jobs));
    let job_control = routes.route_for_anchor(tick.anchor()).map(|route| {
        jobs::JobContext::from_probe(
            &run,
            tick.anchor().clone(),
            broker.clone(),
            runtime.clone(),
            route.job_limits(),
            follow::BidTime::now(),
        )
        .with_calls(live.map(|live| {
            (
                calls::TurnCalls::new(Arc::clone(live), Arc::clone(routes)),
                route.clone(),
            )
        }))
    });
    let ticking = Arc::clone(&store);
    let result = match ticket.spawn(threads::Work::Tick, move || {
        let _admission = admission;
        let _run = run;
        wake::run_tick(tick, &ticking, &broker, &runtime, shell, job_control)
    }) {
        Ok(result) => result,
        Err(error) => {
            wake::record_skipped_tick(wake, "spawn", &error.to_string());
            ticks.spawn(put_back_tick(store, wake));
            return Err(threads::Failure::Spawn { kind: error.kind() });
        }
    };
    ticks.spawn(async move {
        match result.await {
            Ok(Ok(end)) => end,
            Ok(Err(failure)) => {
                dekopon_core::error_event!(
                    event: "gateway_wake_task_failed",
                    class: failure.category(),
                    error: &failure
                );
                wake::TickEnd {
                    wake,
                    result: wake::TickResult::Panicked,
                }
            }
            Err(_closed) => {
                dekopon_core::error_event!(event: "gateway_wake_task_failed", class: "cancelled");
                wake::TickEnd {
                    wake,
                    result: wake::TickResult::Gone,
                }
            }
        }
    });
    Ok(())
}

async fn put_back_tick(
    store: Arc<wake::WakeStore>,
    wake: dekopon_agent::wake::WakeId,
) -> wake::TickEnd {
    let again = SystemTime::now() + store.reoffer_after();
    match offload(move || wake::skipped_tick(&store, wake, again)).await {
        Ok(end) => end,
        Err(error) => {
            dekopon_core::error_event!(
                event: "gateway_wake_task_failed",
                class: dekopon_core::TaskOutcome::from(error).category(),
                wake.id = %wake
            );
            wake::TickEnd {
                wake,
                result: wake::TickResult::Gone,
            }
        }
    }
}

const fn via_label(via: dekopon_agent::CancelVia) -> &'static str {
    match via {
        dekopon_agent::CancelVia::NativeStop => "native-stop",
        dekopon_agent::CancelVia::Button => "button",
        dekopon_agent::CancelVia::StopReply => "stop-reply",
        dekopon_agent::CancelVia::MainBox => "main-box",
    }
}

fn register_transport(
    transport: Box<dyn ChatTransport>,
    drivers: &mut BTreeMap<String, Arc<dyn ChatDriver>>,
    asset_fetchers: &mut HashMap<String, Arc<dyn AssetFetcher>>,
    thread_ownership: &mut HashMap<String, Arc<dyn ThreadOwnership>>,
) -> transport::recovery::RecoveringTransport {
    let transport = transport::recovery::RecoveringTransport::new(transport);
    let name = transport.name().to_owned();
    drivers.insert(name.clone(), transport.driver());
    if let Some((sibling, driver)) = transport.sibling_driver() {
        drivers.insert(sibling, driver);
    }
    if let Some((sibling, fetcher)) = transport.sibling_fetcher() {
        asset_fetchers.insert(sibling, fetcher);
    }
    if let Some(fetcher) = transport.asset_fetcher() {
        asset_fetchers.insert(name.clone(), fetcher);
    }
    if let Some(ownership) = transport.thread_ownership() {
        thread_ownership.insert(name, ownership);
    }
    transport
}

#[derive(Clone, Copy, Debug)]
enum StartRefusal {
    StopsGateway,
    StaysDown,
}

impl StartRefusal {
    const fn for_services(count: usize) -> Self {
        match count {
            0 | 1 => Self::StopsGateway,
            _ => Self::StaysDown,
        }
    }
}

async fn read_transport(
    mut transport: Box<dyn ChatTransport>,
    sender: Sender<TransportEvent, Backpressure>,
    refusal: StartRefusal,
) -> Result<(), TransportConnectProblem> {
    let name = transport.name().to_owned();
    let identity = match transport.connect().await {
        Ok(identity) => identity,
        Err(source) => match refusal {
            StartRefusal::StopsGateway => {
                return Err(TransportConnectProblem {
                    transport: name,
                    source,
                });
            }
            StartRefusal::StaysDown => stay_down(transport, &source).await,
        },
    };
    if sender
        .send(TransportEvent::Connected { name, identity })
        .await
        .is_err()
    {
        return Ok(());
    }
    let error = loop {
        match transport.next().await {
            Ok(event) => {
                let received = event.message_span();
                if sender.send(event).instrument(received).await.is_err() {
                    return Ok(());
                }
            }
            Err(error) => break error,
        }
    };
    stay_down(transport, &error).await
}

async fn stay_down(transport: Box<dyn ChatTransport>, error: &TransportError) -> ! {
    let mut down = transport::recovery::Down::new(transport.as_ref());
    drop(transport);
    down.report(error).await
}

async fn supervise_transports<F>(
    readers: &mut JoinSet<Result<(), TransportConnectProblem>>,
    shutdown: F,
) -> Result<(), GatewaydError>
where
    F: Future<Output = ()> + Send,
{
    tokio::select! {
        biased;
        () = shutdown => Ok(()),
        result = readers.join_next() => match result {
            Some(Ok(Err(problem))) => Err(GatewaydError::TransportConnect { problems: vec![problem] }),
            Some(Err(source)) => Err(GatewaydError::TransportTask(dekopon_core::TaskOutcome::from_join_error(source))),
            Some(Ok(Ok(()))) | None => Err(GatewaydError::TransportsLost),
        }
    }
}

fn model_credential_problems<'a>(
    models: impl IntoIterator<Item = &'a config::ModelConfig>,
    mut resolve: impl FnMut(
        &config::ModelConfig,
    ) -> Result<Option<String>, session::ModelCredentialError>,
) -> Vec<StartupProblem> {
    models
        .into_iter()
        .filter_map(|model| resolve(model).err().map(StartupProblem::ModelCredential))
        .collect()
}

#[cfg(test)]
mod openrouter_startup_tests {
    use super::*;

    #[test]
    fn missing_and_blank_openrouter_credentials_are_startup_problems_not_config_problems() {
        let model = config::ModelConfig::Openrouter {
            ca_bundles: Default::default(),
            name: "router".into(),
            model: "vendor/model".into(),
            api_key_env: "OPENROUTER_API_KEY".into(),
            timeout_ms: 1000,
            classes: Vec::new(),
            modalities: Vec::new(),
            generation: None,
            description: None,
            effort: None,
            routing: None,
            cache: None,
        };
        for value in [None, Some(std::ffi::OsString::from("  "))] {
            let problems = model_credential_problems([&model], |model| {
                session::model_bearer_token_with(model, |variable| {
                    assert_eq!(variable, "OPENROUTER_API_KEY");
                    value.clone()
                })
            });
            assert!(
                matches!(problems.as_slice(), [StartupProblem::ModelCredential(error)] if error.variable == "OPENROUTER_API_KEY" && error.model == "router")
            );
        }
        let problems = model_credential_problems([&model], |model| {
            session::model_bearer_token_with(model, |_| Some("synthetic-key".into()))
        });
        assert!(problems.is_empty());
    }
}

fn prepare(config: &ResolvedConfig, routes: &RoutingTable) -> Result<Prepared, GatewaydError> {
    let mut problems = model_credential_problems(routes.bound_models(), model_bearer_token);
    let generation = gateway::CurrentGeneration::boot(
        Arc::new(routes.clone()),
        Arc::new(config.stop_words.clone()),
    );
    let whatsapp_binds = config
        .transports
        .iter()
        .filter_map(|spec| match spec {
            TransportConfig::WhatsappCloudApi { bind, .. } => Some(*bind),
            TransportConfig::Fauxlack { .. }
            | TransportConfig::GithubWebhook { .. }
            | TransportConfig::CheckWebhook { .. }
            | TransportConfig::SlackSocketMode { .. }
            | TransportConfig::DiscordGateway { .. }
            | TransportConfig::TelegramLongPoll { .. } => None,
        })
        .collect::<std::collections::HashSet<_>>();
    let mut github_mounts = HashMap::new();
    for spec in &config.transports {
        if let TransportConfig::GithubWebhook {
            receives: _,
            name,
            bind,
            secret_env,
        } = spec
            && whatsapp_binds.contains(bind)
        {
            match transport::read_credential(secret_env) {
                Ok(secret) => {
                    github_mounts.insert(*bind, (name.clone(), secret));
                }
                Err(source) => problems.push(StartupProblem::Transport {
                    transport: name.clone(),
                    source,
                }),
            }
        }
    }
    let mut transports = Vec::with_capacity(config.transports.len());
    for spec in &config.transports {
        if matches!(spec, TransportConfig::GithubWebhook { bind, .. } if whatsapp_binds.contains(bind))
        {
            continue;
        }
        match build_transport(spec, config, &generation, &mut github_mounts) {
            Ok(transport) => transports.push(transport),
            Err(source) => problems.push(StartupProblem::Transport {
                transport: spec.name().to_owned(),
                source,
            }),
        }
    }
    if problems.is_empty() {
        Ok(Prepared {
            transports,
            generation,
        })
    } else {
        Err(GatewaydError::Startup { problems })
    }
}

pub(crate) struct Prepared {
    transports: Vec<Box<dyn ChatTransport>>,
    generation: gateway::CurrentGeneration,
}

fn build_transport(
    spec: &TransportConfig,
    config: &ResolvedConfig,
    generation: &gateway::CurrentGeneration,
    github_mounts: &mut HashMap<std::net::SocketAddr, (String, String)>,
) -> Result<Box<dyn ChatTransport>, TransportError> {
    Ok(match spec {
        TransportConfig::Fauxlack {
            name, server, bot, ..
        } => {
            let server = config
                .service
                .fauxlack
                .as_ref()
                .and_then(|world| world.find(server))
                .ok_or(TransportError::Response)?;
            Box::new(transport::fauxlack::FauxlackTransport::new(
                name.clone(),
                server,
                bot.clone(),
            ))
        }
        TransportConfig::GithubWebhook {
            receives: _,
            name,
            secret_env,
            bind,
        } => Box::new(GithubTransport::new(
            name.clone(),
            *bind,
            transport::read_credential(secret_env)?,
            generation.clone(),
            None,
        )),
        TransportConfig::CheckWebhook {
            name,
            bind,
            secret_env,
            subject,
            limit_ms,
        } => Box::new(transport::check::CheckTransport::new(
            name.clone(),
            *bind,
            transport::read_credential(secret_env)?,
            subject.clone(),
            Duration::from_millis(u64::from(*limit_ms)),
        )?),
        TransportConfig::SlackSocketMode {
            name,
            app_token_env,
            bot_token_env,
            endpoint,
            ..
        } => Box::new(
            SlackTransport::new(
                name.clone(),
                endpoint
                    .clone()
                    .unwrap_or_else(|| config::SLACK_ENDPOINT.to_owned()),
                transport::read_credential(app_token_env)?,
                transport::read_credential(bot_token_env)?,
            )?
            .with_generation(generation.clone()),
        ),
        TransportConfig::DiscordGateway {
            name,
            bot_token_env,
            message_content,
            endpoint,
            ..
        } => Box::new(DiscordTransport::new(
            name.clone(),
            endpoint
                .clone()
                .unwrap_or_else(|| config::DISCORD_ENDPOINT.to_owned()),
            transport::read_credential(bot_token_env)?,
            if *message_content {
                MessageContent::Requested
            } else {
                MessageContent::Withheld
            },
        )?),
        TransportConfig::WhatsappCloudApi {
            name,
            app_secret_env,
            verify_token_env,
            access_token_env,
            bind,
            callback_path,
            waba_id,
            phone_number_id,
            graph_api_version,
            graph_endpoint,
            ..
        } => {
            let whatsapp = WhatsappTransport::new(
                name.clone(),
                *bind,
                callback_path.clone(),
                waba_id.clone(),
                phone_number_id.clone(),
                graph_api_version.clone(),
                graph_endpoint
                    .clone()
                    .unwrap_or_else(|| config::WHATSAPP_GRAPH_ENDPOINT.to_owned()),
                transport::read_credential(app_secret_env)?,
                transport::read_credential(verify_token_env)?,
                transport::read_credential(access_token_env)?,
            )?;
            match github_mounts.remove(bind) {
                Some((name, secret)) => Box::new(GithubTransport::new(
                    name,
                    *bind,
                    secret,
                    generation.clone(),
                    Some(whatsapp),
                )),
                None => Box::new(whatsapp),
            }
        }
        TransportConfig::TelegramLongPoll {
            name,
            bot_token_env,
            endpoint,
            ..
        } => Box::new(TelegramTransport::new(
            name.clone(),
            endpoint
                .clone()
                .unwrap_or_else(|| config::TELEGRAM_ENDPOINT.to_owned()),
            transport::read_credential(bot_token_env)?,
        )?),
    })
}

#[derive(Debug, Error)]
pub enum GatewaydError {
    #[error("could not open the attachment store: {error}")]
    AssetStore {
        error: dekopon_model::asset::BlobError,
    },
    #[error("gateway configuration is invalid")]
    Config(#[from] ConfigError),
    #[error("gateway agent catalog is unavailable or invalid")]
    Catalog(#[source] dekopon_config::ConfigError),
    #[error("gateway route cannot be satisfied")]
    Route(#[from] RouteError),
    #[error("{}", render_problems(.problems))]
    Startup { problems: Vec<StartupProblem> },
    #[error(
        "broker is not reachable; start dekopon-brokerd before the gateway and from the same release"
    )]
    BrokerProbe(#[source] dekopon_broker_protocol::ClientError),
    #[error("broker generation was not active")]
    BrokerGeneration,
    #[error("{}", render_problems(.problems))]
    TransportConnect {
        problems: Vec<TransportConnectProblem>,
    },
    #[error("chat transport task failed")]
    TransportTask(#[source] dekopon_core::TaskOutcome),
    #[error("could not restore catch-up marks for {transport}")]
    CatchupMarks { transport: String },
    #[error("every chat transport ended; the gateway can no longer be reached")]
    TransportsLost,
    #[error("conversation journal directory is unusable: {kind}")]
    Journal { kind: std::io::ErrorKind },
    #[error(transparent)]
    CacheKeySecret(#[from] cache_key::CacheKeySecretError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error("guest model proxy could not start")]
    Proxy(#[source] proxy::ProxyStartError),
    #[error("could not start the gateway control API")]
    ControlApi(#[source] dekopon_model_proxy::tls::ListenError),
    #[error("could not open the pretend chat's socket")]
    Fauxlack(#[source] TransportError),
    #[error(transparent)]
    Probe(Box<ProbeProblem>),
    #[error("{}", render_problems(.problems))]
    Problems { problems: Vec<GatewaydError> },
    #[error("wake query task failed")]
    WakeQueryTask(#[source] dekopon_core::TaskOutcome),
    #[error("configuration reload task failed")]
    ReloadTask(#[source] dekopon_core::TaskOutcome),
}

impl GatewaydError {
    fn from_problems(mut problems: Vec<Self>) -> Self {
        match (problems.pop(), problems.is_empty()) {
            (Some(only), true) => only,
            (Some(last), false) => {
                problems.push(last);
                Self::Problems { problems }
            }
            (None, _) => Self::Problems { problems },
        }
    }
}

#[derive(Debug, Error)]
#[error("chat transport {transport} failed")]
pub struct TransportConnectProblem {
    pub transport: String,
    #[source]
    pub source: TransportError,
}

#[derive(Debug, Error)]
pub enum StartupProblem {
    #[error("configured model credential is unavailable")]
    ModelCredential(#[source] ModelCredentialError),
    #[error("chat transport {transport} could not be prepared")]
    Transport {
        transport: String,
        #[source]
        source: TransportError,
    },
}

#[cfg(test)]
mod tests;
