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
mod assets;
pub mod capabilities;

const EGRESS_USER_AGENT: &str = concat!("dekopon-brokerd/", env!("CARGO_PKG_VERSION"));
const BROKER_PRINCIPAL: &str = "dekopon-broker";
const RECONCILIATION_OWNER: &str = "dekopon-gatewayd";
mod config;
mod decode_refusal;
mod github_app;
mod lock_watch;
#[cfg(test)]
mod private_read_witness;
mod provider_manager;
mod reaper;
mod refresh_scheduler;
mod secret_lints;
mod secrets;
mod self_reload;
mod server;
mod socket;
mod token_issuer;
mod tools;
mod workflows;
pub use workflows::sample_conversation;

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    num::NonZeroUsize,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use config::{DiffSnapshot, LoadMode, Resident};
use dekopon_broker::{
    Broker, BrokerBuildError, ConstraintCatalog, CredentialAccess, CredentialProblem,
    CredentialWarning, IdentityDirectory, Leniency, PolicyBuildError, PolicyEngine, PolicyWorld,
    ProviderCredentials,
};
pub use dekopon_broker_host::enable_test_component_memoization;
use dekopon_broker_host::{BrokerProviderRegistry, CompiledCacheCounts};
use dekopon_broker_protocol::{Generation, GenerationOutcome, gateway_control::ConfigFile};
use dekopon_concurrency::offload;
use dekopon_core::{AgentId, PrincipalId, PrincipalKind, SecretDrn, bounded_problems, error_chain};
use thiserror::Error;

pub use config::{
    AgentBindingConfig, AssetsConfig, BrokerChanges, BrokerdConfig, CONFIG_API_VERSION,
    ConfigApiVersion, ConfigError, HostLimitsConfig, ManagedProviderSetConfig, PeerIdentity,
    PrincipalConfig, ResolvedConfig, ResolvedTelemetry, RetiredKey, RetiredRemedy,
    ServerLimitsConfig, StorageConfig, TelemetryConfig,
};
pub use dekopon_broker::MAX_SECRET_BINDINGS as HARD_MAX_SECRET_BINDINGS;
pub use provider_manager::{
    HARD_MAX_PROVIDER_COMPONENT_BYTES, HARD_MAX_PROVIDER_MANIFEST_BYTES,
    HARD_MAX_PROVIDER_STATE_BYTES, HARD_MAX_PROVIDER_STORE_BLOBS, HARD_MAX_PROVIDER_STORE_BYTES,
    PROVIDER_ARTIFACT_TYPE, PROVIDER_LAYER_MEDIA_TYPE, ProviderLock, ProviderLockApiVersion,
    ProviderManager, ProviderManagerError, ProviderManagerOptions, ProviderManagerPaths,
    ProviderSet, ProviderSetApiVersion, ProviderSkillStatus, ProviderStatus, ProviderSyncReport,
};
pub use secrets::{
    HARD_MAX_SECRET_BYTES, HARD_MAX_SECRET_MAP_BYTES, HARD_MAX_SECRETS,
    HARD_MAX_SOURCE_RESPONSE_BYTES, LoginNotice, SECRET_MAP_API_VERSION, SecretMapError,
    SecretSlot, SecretSlotError, SourceError, check_gateway_logins,
};
pub use server::{BrokerServer, MappedPeer, ServerError, ServerLimits, ShutdownDeadline};
pub use socket::{SocketError, SocketGuard, current_uid};

pub const HARD_MAX_PROVIDERS: usize = 64;
pub const OTEL_LOG_FILTER: &str = "dekopon_=warn,dekopon_brokerd=trace,dekopon_broker=trace,dekopon_broker_host=trace,dekopon_http_host=trace,gateway=debug,prompt=debug,model=debug,asset=debug,shell=debug,job=debug,broker=debug,provider=debug,http=debug,credential=debug,memory=debug,telemetry=debug,sync=trace,hyper=off,h2=off,reqwest=off";

fn raise_nofile_limit() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    let limits = getrlimit(Resource::Nofile);
    if limits.current != limits.maximum
        && let Err(error) = setrlimit(
            Resource::Nofile,
            Rlimit {
                current: limits.maximum,
                maximum: limits.maximum,
            },
        )
    {
        dekopon_core::warn_event!(
            event: "broker_fd_limit_raise_failed",
            class: error.kind(),
            error: &error
        );
    }
}

pub async fn telemetry_settings(
    config_path: impl AsRef<Path>,
    uid: u32,
) -> Result<Option<ResolvedTelemetry>, BrokerdError> {
    Ok(config::load(config_path, uid).await?.telemetry)
}

pub struct ConfigPaths {
    pub broker: PathBuf,
    pub gateway: Option<PathBuf>,
}

impl<P: AsRef<Path>> From<P> for ConfigPaths {
    fn from(path: P) -> Self {
        Self {
            broker: path.as_ref().to_owned(),
            gateway: None,
        }
    }
}

pub async fn run<F>(
    config_path: impl Into<ConfigPaths>,
    shutdown: F,
    deadline: ShutdownDeadline,
) -> Result<(), BrokerdError>
where
    F: Future<Output = ()> + Send,
{
    serve(config_path, shutdown, deadline, lock_watch::POLL).await
}

async fn serve<F>(
    config_path: impl Into<ConfigPaths>,
    shutdown: F,
    deadline: ShutdownDeadline,
    poll: Duration,
) -> Result<(), BrokerdError>
where
    F: Future<Output = ()> + Send,
{
    raise_nofile_limit();
    let config_path = config_path.into();
    let (candidate, report) = load_candidate(
        &config_path.broker,
        config_path.gateway.as_deref(),
        Mode::Boot,
    )
    .await;
    for warning in &report.warnings {
        warning.log();
    }
    let candidate = match candidate {
        Some(Loaded::Candidate(candidate)) => *candidate,
        Some(Loaded::Unchanged(_) | Loaded::Diff(_)) | None => {
            return Err(BrokerdError::from_problems(report.problems));
        }
    };
    let uid = current_uid();
    let limits = candidate.limits;
    let socket_path = candidate.socket_path.clone();
    let storage = candidate.storage.clone();
    let coordination = Arc::new(Coordination::new(config_path.broker, candidate));
    let server = BrokerServer::for_generations(Arc::clone(&coordination), limits)?
        .with_shutdown_deadline(deadline.clone());
    let open_connections = server.open_connections();
    let allowance = server.call_allowance();
    let (listener, mut socket_guard) = socket::bind(&socket_path, uid).await?;
    coordination.active().ready.policy_loaded();
    tracing::info!(name: "broker.started", "broker.started");
    let mut reload = tokio::task::JoinSet::new();
    reload.spawn(self_reload::poll(Arc::clone(&coordination), poll));
    let mut reload_stop = Ok(());
    let stop = async {
        tokio::select! {
            biased;
            () = shutdown => {}
            ended = self_reload::reload_ended(
                &mut reload,
                open_connections,
                limits.shutdown_grace,
                &allowance,
            ) => reload_stop = ended,
        }
        deadline.start(limits.shutdown_grace);
        // Unlinking at admission close sends a new connect to NotFound, which clients retry,
        // instead of into a listener that will never accept it.
        if let Err(error) = socket_guard.cleanup() {
            dekopon_core::warn_event!(
                event: "broker_socket_cleanup_failed",
                class: "cleanup",
                error: &error
            );
        }
    };
    let serving = async {
        let result = server.serve(listener, stop).await;
        deadline.start(limits.shutdown_grace);
        result
    };
    let workspace = storage.clone();
    let result = refresh_scheduler::serve(
        reaper::serve(
            serving,
            storage,
            || {
                coordination
                    .active()
                    .ready
                    .broker
                    .storage_retention_policies()
            },
            deadline.clone(),
        ),
        || coordination.active().ready.scheduled.clone(),
        deadline.clone(),
    )
    .await;
    let drained = self_reload::drain_bounded(&deadline, limits.shutdown_grace, &mut reload).await;

    coordination.drain_credentials().await;
    drop(coordination);

    // `result` is checked first, because cleanup's error would mask the real failure and skip
    // logging broker.stopped.
    let cleanup = socket_guard.cleanup();
    if let Err(error) = &cleanup {
        dekopon_core::warn_event!(
            event: "broker_socket_cleanup_failed",
            class: "cleanup",
            error: error
        );
    }

    if let Some(workspace) = workspace {
        let clean = match drained {
            self_reload::Drained::Clean => result.is_ok() && cleanup.is_ok() && reload_stop.is_ok(),
            self_reload::Drained::Failed(_) | self_reload::Drained::Elapsed => false,
        };
        let used = workspace.workspace_used_bytes();
        let stopped = dekopon_concurrency::offload(move || {
            if clean {
                workspace.save_workspace_counts()
            } else {
                workspace.flush_workspace()
            }
        })
        .await;
        if let Err(error) = stopped.map_err(std::io::Error::other).flatten() {
            dekopon_core::warn_event!(
                event: "storage_fs_shutdown_failed",
                class: error.kind(),
                error: &error,
                storage.fs.used_bytes = used
            );
        }
    }
    if result.is_ok() {
        tracing::info!(name: "broker.stopped", "broker.stopped");
    }
    reload_stop?;
    let drained = match drained {
        self_reload::Drained::Failed(cause) => return Err(cause),
        self_reload::Drained::Clean => Ok(()),
        self_reload::Drained::Elapsed => Err(BrokerdError::ReloadTask(
            dekopon_core::TaskOutcome::Cancelled,
        )),
    };
    result?;
    cleanup?;
    drained
}

#[derive(Debug)]
pub struct CheckProviders {
    pub provider_set: PathBuf,
    pub store: PathBuf,
    pub download_concurrency: NonZeroUsize,
    pub verification: ProviderVerification,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, clap::ValueEnum)]
pub enum ProviderVerification {
    #[default]
    Strict,
    Relaxed,
}

impl ProviderVerification {
    pub const fn message(self) -> Option<&'static str> {
        match self {
            Self::Strict => None,
            Self::Relaxed => Some("relaxed verification"),
        }
    }
}

pub const DEFAULT_DOWNLOAD_CONCURRENCY: NonZeroUsize =
    NonZeroUsize::new(8).expect("default download concurrency is positive");

#[derive(Debug, Default)]
pub struct CheckReport {
    pub problems: Vec<BrokerdError>,
    pub warnings: Vec<StartupWarning>,
    pub policy_digest: Option<String>,
    pub identity_digest: Option<String>,
    pub credential_access: Option<CredentialAccess>,
    private_sources: Vec<PathBuf>,
    materialized: bool,
    pub peak_rss_bytes: Option<u64>,
    pub timings: Option<CheckTimings>,
}

#[derive(Debug, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckTimings {
    pub total_us: u64,
    pub download_concurrency: Option<usize>,
    pub sync: Option<CheckPhase>,
    pub validate_load: Option<CheckPhase>,
    pub precompile: Option<CheckPhase>,
    pub prepare_load: Option<CheckPhase>,
    pub policy: Option<CheckPhase>,
    pub workflows: Option<CheckPhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub probe: Option<CheckPhase>,
}

#[derive(Debug, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckPhase {
    pub elapsed_us: u64,
    pub succeeded: bool,
    pub providers: usize,
    pub compiled_cache_hits: Option<usize>,
    pub compiled_cache_misses: Option<usize>,
}

impl CheckPhase {
    fn record(
        phase: &'static str,
        started: Instant,
        providers: usize,
        cache: Option<CompiledCacheCounts>,
        succeeded: bool,
        download_concurrency: Option<usize>,
    ) -> Self {
        let elapsed_us = started.elapsed().as_micros() as u64;
        let compiled_cache_hits = cache.map(|counts| counts.hits);
        let compiled_cache_misses = cache.map(|counts| counts.misses);
        tracing::info!(
            name: "broker.check.phase",
            phase,
            elapsed_us,
            succeeded,
            providers,
            compiled_cache_hits,
            compiled_cache_misses,
            download_concurrency,
            "broker.check.phase"
        );
        Self {
            elapsed_us,
            succeeded,
            providers,
            compiled_cache_hits,
            compiled_cache_misses,
        }
    }
}

pub enum CheckConfig<P> {
    Shapes(P),
    MountedFiles { config: P, list: P },
    Materialized(P),
}

impl<P: AsRef<Path>> From<P> for CheckConfig<P> {
    fn from(path: P) -> Self {
        Self::Shapes(path)
    }
}

pub async fn check<P: AsRef<Path>>(
    config: impl Into<CheckConfig<P>>,
    providers: Option<CheckProviders>,
    workflows: Option<&Path>,
) -> CheckReport {
    check_with_gateway(config, providers, workflows, None).await
}

pub async fn check_with_gateway<P: AsRef<Path>>(
    config: impl Into<CheckConfig<P>>,
    providers: Option<CheckProviders>,
    workflows: Option<&Path>,
    gateway: Option<&Path>,
) -> CheckReport {
    let started = Instant::now();
    let config = config.into();
    let mut mounted_files = None;
    let (config_path, materialized) = match &config {
        CheckConfig::Shapes(path) => (path, false),
        CheckConfig::MountedFiles { config, list } => {
            mounted_files = Some(list.as_ref());
            (config, false)
        }
        CheckConfig::Materialized(path) => (path, true),
    };
    let mut report = load_candidate(
        config_path.as_ref(),
        gateway,
        Mode::Check {
            providers,
            workflows,
            mounted_files,
            materialized,
        },
    )
    .await
    .1;
    report.peak_rss_bytes = dekopon_broker_host::peak_rss_bytes();
    let elapsed_us = started.elapsed().as_micros() as u64;
    if let Some(timings) = &mut report.timings {
        timings.total_us = elapsed_us;
    }
    tracing::info!(
        name: "broker.check.total",
        elapsed_us,
        succeeded = report.problems.is_empty(),
        peak_rss_bytes = report.peak_rss_bytes,
        "broker.check.total"
    );
    report
}

pub struct AccessSnapshot {
    pub broker: Arc<Broker>,
    pub peers: BTreeMap<u32, MappedPeer>,
}

pub async fn check_access(
    path: &Path,
    store: Option<&Path>,
) -> Result<AccessSnapshot, BrokerdError> {
    let (loaded, report) = load_candidate(path, None, Mode::Access { store }).await;
    if !report.problems.is_empty() {
        return Err(BrokerdError::from_problems(report.problems));
    }
    match loaded {
        Some(Loaded::Candidate(candidate)) => Ok(AccessSnapshot {
            broker: candidate.ready.broker,
            peers: candidate.ready.identities,
        }),
        Some(Loaded::Diff(snapshot)) if snapshot.managed_set_validation_skipped => {
            Err(BrokerdError::MissingProviderArtifacts)
        }
        Some(Loaded::Diff(_) | Loaded::Unchanged(_)) | None => Err(BrokerdError::DiffIncomplete {
            path: path.to_path_buf(),
        }),
    }
}

pub async fn check_diff(config: &Path, previous: &Path) -> Result<BrokerChanges, BrokerdError> {
    let previous = load_diff_snapshot(previous).await;
    let proposed = load_diff_snapshot(config).await;
    match (previous, proposed) {
        (Ok(previous), Ok(proposed)) => Ok(previous.changes(proposed)?),
        (Err(mut previous), Err(proposed)) => {
            previous.extend(proposed);
            Err(BrokerdError::from_problems(previous))
        }
        (Err(problems), Ok(_)) | (Ok(_), Err(problems)) => {
            Err(BrokerdError::from_problems(problems))
        }
    }
}

async fn load_diff_snapshot(path: &Path) -> Result<DiffSnapshot, Vec<BrokerdError>> {
    let (loaded, report) = load_candidate(path, None, Mode::Diff).await;
    if !report.problems.is_empty() {
        return Err(report.problems);
    }
    if let Some(Loaded::Diff(snapshot)) = loaded {
        return Ok(snapshot);
    }
    Err(vec![BrokerdError::DiffIncomplete {
        path: path.to_path_buf(),
    }])
}

pub async fn load_storage_config(path: &Path) -> Result<Option<StorageConfig>, ConfigError> {
    let (config, refusal) = config::load_in(path, current_uid(), config::LoadMode::Check).await?;
    match refusal {
        Some(error) => Err(error),
        None => Ok(config.storage),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stage {
    ProviderSet,
    FrameLimits,
    Runtime,
    Providers,
    Workflows,
}

impl std::fmt::Display for Stage {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::ProviderSet => "provider set",
            Self::FrameLimits => "frame limits",
            Self::Runtime => "runtime files",
            Self::Providers => "providers, policy and capabilities",
            Self::Workflows => "essential workflows",
        })
    }
}

enum Mode<'a> {
    Boot,
    Reload(&'a Candidate),
    Check {
        providers: Option<CheckProviders>,
        workflows: Option<&'a Path>,
        mounted_files: Option<&'a Path>,
        materialized: bool,
    },
    Diff,
    Access {
        store: Option<&'a Path>,
    },
}

#[derive(Clone, Copy)]
enum CheckStorage {
    Scratch,
    ReadOnly,
}

enum Residents<'a> {
    Open,
    Borrow(&'a Candidate),
    Check(CheckStorage),
}

struct Candidate {
    digest: String,
    files: Arc<[ConfigFile]>,
    fingerprint: Option<PrivateFingerprint>,
    ready: Ready,
    socket_path: PathBuf,
    provider_lock: Option<lock_watch::LoadedLock>,
    limits: ServerLimits,
    storage: Option<dekopon_storage_host::StorageHost>,
    assets: Option<dekopon_http_host::asset::AssetDirectory>,
    locked_providers: Option<Vec<dekopon_broker_host::LockedProviderSource>>,
    gateway_path: Option<PathBuf>,
    snapshot: config::ConfigSnapshot,
}

enum Loaded {
    Candidate(Box<Candidate>),
    Unchanged(Vec<ConfigFile>),
    Diff(DiffSnapshot),
}

struct Coordination {
    config_path: PathBuf,
    rotations: tokio::sync::watch::Sender<()>,
    state: dekopon_concurrency::Mutex<GenerationState>,
}

struct GenerationState {
    active: Arc<Candidate>,
    active_files: Arc<[ConfigFile]>,
    reported: Option<RawCandidate>,
    rejected: Option<RawCandidate>,
    retired_credentials: Vec<std::sync::Weak<dekopon_model_auth::chatgpt::CredentialFile>>,
}

impl GenerationState {
    fn unreported(&mut self, raw: RawCandidate) -> bool {
        self.reported.replace(raw) != Some(raw)
    }

    fn record_recovery(&mut self) {
        if let Some(rejected) = self.rejected.take() {
            tracing::info!(
                name: "broker.reload.recovered",
                { generation.digest = %self.active.digest,
                rejected_generation.digest = %rejected.digest() },
                "broker.reload.recovered"
            );
        }
    }

    fn owned_by(&self, uid: u32) -> bool {
        self.active
            .ready
            .identities
            .get(&uid)
            .is_some_and(MappedPeer::is_reconciliation_owner)
    }
}

impl Coordination {
    fn new(config_path: PathBuf, active: Candidate) -> Self {
        active.ready.scheduled.log_chatgpt_loads(None);
        let rotations = tokio::sync::watch::Sender::new(());
        active.ready.scheduled.count_rotations(&rotations);
        Self {
            config_path,
            rotations,
            state: dekopon_concurrency::Mutex::new(
                "broker.generation",
                GenerationState {
                    active_files: Arc::clone(&active.files),
                    active: Arc::new(active),
                    reported: None,
                    rejected: None,
                    retired_credentials: Vec::new(),
                },
            ),
        }
    }

    async fn drain_credentials(&self) {
        let credentials = {
            let state = self.state.lock();
            let mut credentials = state.active.ready.chatgpt.clone();
            credentials.extend(
                state
                    .retired_credentials
                    .iter()
                    .filter_map(std::sync::Weak::upgrade),
            );
            credentials
        };
        for credential in credentials {
            credential.drain().await;
        }
        self.rotations.closed().await;
    }

    fn active(&self) -> Arc<Candidate> {
        Arc::clone(&self.state.lock().active)
    }

    fn owns(&self, uid: u32) -> bool {
        self.state.lock().owned_by(uid)
    }

    fn observed(&self) -> Generation {
        let state = self.state.lock();
        Generation {
            digest: state.active.digest.clone(),
            files: state.active_files.to_vec(),
            people: state.active.ready.people.clone(),
            outcome: GenerationOutcome::Active,
        }
    }

    async fn reload(&self) {
        let active = self.active();
        let (loaded, report) = load_candidate(
            &self.config_path,
            active.gateway_path.as_deref(),
            Mode::Reload(&active),
        )
        .await;
        let Some(loaded) = loaded else {
            let entries = report
                .problems
                .iter()
                .flat_map(reload_entries)
                .collect::<Vec<_>>();
            let count = entries.len();
            let error = bounded_problems(entries.into_iter());
            let (raw, refusal) = RawCandidate::of(
                self.config_path.clone(),
                report.private_sources,
                error.clone(),
            )
            .await;
            let unreadable = report.problems.iter().any(|problem| {
                matches!(
                    problem,
                    BrokerdError::Config(config::ConfigError::Read { .. })
                )
            });
            let mut state = self.state.lock();
            if state.unreported(refusal) {
                state.rejected = Some(raw);
                if unreadable {
                    dekopon_core::warn_event!(
                        event: "broker_reload_monitor_failed",
                        class: "config-unreadable",
                        applied = false,
                        active_generation.digest = %state.active.digest,
                        rejected_generation.digest = %raw.digest(),
                        error = %error
                    );
                } else {
                    dekopon_core::warn_event!(
                        event: "broker_reload_refused",
                        class: "candidate-refused",
                        applied = false,
                        active_generation.digest = %state.active.digest,
                        rejected_generation.digest = %raw.digest(),
                        problems = count,
                        error = %error
                    );
                }
            }
            return;
        };
        let next = match loaded {
            Loaded::Unchanged(files) => {
                let mut state = self.state.lock();
                state.reported = None;
                if *state.active_files != files {
                    state.active_files = files.into();
                }
                state.record_recovery();
                return;
            }
            Loaded::Diff(_) => return,
            Loaded::Candidate(next) => Arc::<Candidate>::from(next),
        };
        for warning in &report.warnings {
            warning.log_on_reload();
        }
        next.ready
            .scheduled
            .inherit_record_markers(&active.ready.scheduled);
        next.ready.scheduled.count_rotations(&self.rotations);
        next.ready
            .scheduled
            .inspect_records(Some(&next.digest))
            .await;
        let mut state = self.state.lock();
        state.reported = None;
        let categories = state.active.snapshot.changed_categories(&next.snapshot);
        state
            .retired_credentials
            .retain(|credential| credential.strong_count() > 0);
        let retired: Vec<_> = state
            .active
            .ready
            .chatgpt
            .iter()
            .map(Arc::downgrade)
            .collect();
        state.retired_credentials.extend(retired);
        state.active_files = Arc::clone(&next.files);
        state.active = next;
        state
            .active
            .ready
            .scheduled
            .log_chatgpt_loads(Some(&active.ready.scheduled));
        state.active.ready.policy_loaded();
        tracing::info!(
            name: "broker.reload.applied",
            { generation.digest = %state.active.digest,
            category.count = categories.len(),
            categories = %categories.join(",") },
            "broker.reload.applied"
        );
        state.record_recovery();
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "independent validation stages aggregate failures before preparing a candidate"
)]
async fn load_candidate(
    config_path: &Path,
    gateway: Option<&Path>,
    mode: Mode<'_>,
) -> (Option<Loaded>, CheckReport) {
    let mut report = CheckReport {
        materialized: match &mode {
            Mode::Check { materialized, .. } => *materialized,
            Mode::Boot | Mode::Reload(_) | Mode::Diff | Mode::Access { .. } => false,
        },
        ..CheckReport::default()
    };
    let uid = current_uid();
    let relaxed = match &mode {
        Mode::Check { providers, .. } => {
            report.timings = Some(CheckTimings::default());
            providers
                .as_ref()
                .is_some_and(|providers| providers.verification == ProviderVerification::Relaxed)
        }
        Mode::Boot | Mode::Reload(_) | Mode::Diff | Mode::Access { .. } => false,
    };
    if relaxed {
        for stage in [Stage::Providers, Stage::Workflows] {
            if report.materialized {
                report
                    .problems
                    .push(BrokerdError::RelaxedVerificationSkipped { stage });
            } else {
                report
                    .warnings
                    .push(StartupWarning::RelaxedVerification { stage });
            }
        }
    }
    let load_mode = match mode {
        Mode::Boot => LoadMode::Boot,
        Mode::Reload(active) => LoadMode::Reload {
            locked_providers: active.locked_providers.as_deref(),
            provider_lock: active.provider_lock.as_ref(),
        },
        Mode::Check { .. } | Mode::Access { store: Some(_) } => LoadMode::Check,
        Mode::Diff | Mode::Access { store: None } => LoadMode::Diff,
    };
    let essential = match &mode {
        Mode::Check {
            workflows: Some(directory),
            ..
        } if !relaxed => match workflows::load(directory, uid).await {
            Ok(files) => Some(files),
            Err(error) => {
                report.problems.push(error.into());
                None
            }
        },
        Mode::Boot | Mode::Reload(_) | Mode::Check { .. } | Mode::Diff | Mode::Access { .. } => {
            None
        }
    };
    let mounts = if let Mode::Check {
        mounted_files: Some(path),
        ..
    } = mode
    {
        Some(MountList {
            paths: keep(&mut report.problems, mounted_files(path, uid).await),
        })
    } else {
        None
    };
    let mut provider_lock_file = None;
    let Some(mut config) = (match config::load_in(config_path, uid, load_mode).await {
        Ok((config, refusal)) => {
            report.problems.extend(refusal.map(BrokerdError::from));
            report.private_sources.extend(
                [&config.secret_map_path, &config.policies_path]
                    .into_iter()
                    .flatten()
                    .cloned(),
            );
            Some(config)
        }
        Err(ConfigError::MalformedFragments { problems }) => {
            report
                .problems
                .extend(problems.into_iter().map(BrokerdError::from));
            None
        }
        Err(error) => {
            report.problems.push(error.into());
            None
        }
    }) else {
        for stage in [Stage::ProviderSet, Stage::FrameLimits, Stage::Runtime] {
            report.skipped(stage);
        }
        if !relaxed {
            report.skipped(Stage::Providers);
        }
        if essential.is_some() {
            report.skipped(Stage::Workflows);
        }
        return (None, report);
    };
    if let Some(path) = gateway {
        match config.load_mounts(path, uid).await {
            Ok(()) => {}
            Err(error) => report.problems.push(error.into()),
        }
    }
    let diff = matches!(mode, Mode::Diff);
    let (providers_resolved, residents) = match mode {
        Mode::Boot => (true, Residents::Open),
        Mode::Reload(active) => (true, Residents::Borrow(active)),
        Mode::Diff | Mode::Access { store: None } => {
            (true, Residents::Check(CheckStorage::ReadOnly))
        }
        Mode::Access {
            store: Some(directory),
        } => {
            let store = directory.join(PROVIDER_STORE_DIRECTORY);
            let sources = if config.providers.is_empty() {
                provider_manager::load_locked_sources(
                    &directory.join(PROVIDER_LOCK_FILE),
                    &store,
                    uid,
                )
                .await
                .map_err(BrokerdError::ProviderSet)
            } else {
                Err(BrokerdError::ProviderSetUnused)
            };
            let resolved = keep(&mut report.problems, sources)
                .map(|sources| config.use_locked(sources, &store))
                .is_some();
            // The check may have run another build, whose compiled artifacts this one cannot read.
            config.host_options.compiled_cache_mode =
                dekopon_broker_host::CompiledCacheMode::Publisher;
            (resolved, Residents::Check(CheckStorage::ReadOnly))
        }
        Mode::Check { providers, .. } => {
            if config.identities.is_empty() {
                report.warnings.push(StartupWarning::IdentitiesRequired);
            }
            report.warnings.extend(
                config
                    .identities
                    .iter()
                    .filter_map(|identity| identity.attestor.as_ref()?.namespaces.as_ref())
                    .flatten()
                    .filter(|scope| scope.names_every_kind())
                    .map(|scope| StartupWarning::ScopeKinds {
                        scope: scope.to_string(),
                        kinds: scope.kinds().iter().map(ToString::to_string).collect(),
                    }),
            );
            let resolved = match (config.providers.is_empty(), providers) {
                (true, Some(providers)) if relaxed => {
                    let result = provider_manager::probe_provider_set(
                        &providers.provider_set,
                        providers.download_concurrency,
                        report.timings.as_mut(),
                    )
                    .await
                    .map_err(BrokerdError::ProviderSet);
                    keep(&mut report.problems, result).is_some()
                }
                (true, Some(providers)) => {
                    provider_lock_file = Some(providers.store.join(PROVIDER_LOCK_FILE));
                    match resolve_provider_set(providers, uid, &mut report).await {
                        Ok((sources, store)) => {
                            config.use_locked(sources, &store);
                            true
                        }
                        Err(error) => {
                            report.problems.push(error);
                            false
                        }
                    }
                }
                (true, None) => {
                    report.problems.push(BrokerdError::ProviderSetRequired);
                    false
                }
                (false, Some(_)) => {
                    report.problems.push(BrokerdError::ProviderSetUnused);
                    true
                }
                (false, None) => true,
            };
            (resolved, Residents::Check(CheckStorage::Scratch))
        }
    };
    let restart_categories = match residents {
        Residents::Borrow(active) => active.snapshot.restart_required(&config.snapshot),
        Residents::Open | Residents::Check(_) => Vec::new(),
    };
    if !restart_categories.is_empty() {
        report.problems.push(BrokerdError::RestartRequired {
            categories: restart_categories.clone(),
        });
    }
    let frame_limits = keep(
        &mut report.problems,
        config
            .server_limits
            .frame_limits()
            .map_err(BrokerdError::from),
    );
    let mut scratch = None;
    let runtime = match residents {
        Residents::Open => {
            boot_runtime(&mut config, uid, &mut report.problems, &mut report.warnings).await
        }
        Residents::Borrow(active) => {
            reload_runtime(
                &mut config,
                uid,
                active,
                &mut scratch,
                &mut report.problems,
                &mut report.warnings,
            )
            .await
        }
        Residents::Check(storage) => {
            let secrets =
                check_secrets(&mut config, uid, &mut report, storage, mounts.as_ref()).await;
            let storage = match (storage, &config.storage) {
                (CheckStorage::Scratch, _) => scratch_host(&config, &mut scratch),
                (CheckStorage::ReadOnly, Some(storage)) => {
                    dekopon_storage_host::StorageHost::validate_layout_capacity(
                        &storage.root_path,
                        &storage.limits,
                    )
                    .map(|()| None)
                    .map_err(BrokerdError::Storage)
                }
                (CheckStorage::ReadOnly, None) => Ok(None),
            };
            keep(&mut report.problems, storage)
                .zip(secrets)
                .map(|(storage, secrets)| Runtime {
                    secrets,
                    chatgpt: Vec::new(),
                    fingerprint: None,
                    storage,
                    assets: None,
                })
        }
    };
    if relaxed {
        return (None, report);
    }
    let (Some(frame_limits), Some(mut runtime), true) = (frame_limits, runtime, providers_resolved)
    else {
        report.skipped(Stage::Providers);
        if essential.is_some() {
            report.skipped(Stage::Workflows);
        }
        return (None, report);
    };
    let digest = config.snapshot.digest();
    if config.managed_set_validation_skipped {
        let policy = policy_world(
            &config.identities,
            &config.principals,
            &config.agents,
            &runtime.secrets,
            None,
        )
        .and_then(|world| {
            let world = world
                .with_action_groups(config.action_groups)
                .with_memories(config.memories.keys().cloned(), []);
            if let Err(error) = tools::check(
                &config.principals,
                &config.tool_sets,
                &config.rooms,
                &world,
                tools::Check::Local,
            ) {
                report.problems.push(error.into());
            }
            PolicyEngine::new_lenient(&config.policies, &world)
        });
        if let Err(source) = policy {
            report.problems.push(BrokerdError::Policy {
                path: config.policies_path.map(PathBuf::into_boxed_path),
                source,
            });
        }
        if let Err(source) = digest {
            report.problems.push(BrokerdError::Snapshot { source });
        }
        let loaded = report
            .problems
            .is_empty()
            .then_some(Loaded::Diff(DiffSnapshot {
                source: config.source,
                providers: config.providers,
                snapshot: config.snapshot,
                managed_set_validation_skipped: true,
            }));
        return (loaded, report);
    }
    match residents {
        Residents::Borrow(active)
            if report.problems.is_empty()
                && runtime.fingerprint.is_some()
                && runtime.fingerprint == active.fingerprint
                && digest.as_ref().is_ok_and(|digest| *digest == active.digest) =>
        {
            // A provider's ownership and mode are not in the digest, so same bytes still recheck them.
            return match validate_unmanaged_providers(&config, Some(&active.ready.registry), uid) {
                Ok(()) => (Some(Loaded::Unchanged(config.files)), report),
                Err(error) => {
                    report.problems.push(error);
                    (None, report)
                }
            };
        }
        Residents::Open | Residents::Borrow(_) | Residents::Check(_) => {}
    }
    let limits = ServerLimits {
        frame: frame_limits,
        max_connections: config.server_limits.max_connections,
        shutdown_grace: config.server_limits.shutdown_grace(),
        call_allowance: config.call_allowance,
    };
    let socket_path = std::mem::take(&mut config.socket_path);
    let provider_lock = config.provider_lock.take();
    let locked_providers = config.locked_providers.clone();
    let diff_paths = diff.then(|| (config.source.clone(), config.providers.clone()));
    let reuse_registry = provider_lock.is_some() || restart_categories.is_empty();
    let storage = runtime.storage.clone();
    let assets = runtime.assets.clone();
    let fingerprint = runtime.fingerprint.take();
    let files = std::mem::take(&mut config.files);
    let provider_count = config.providers.len();
    let resident_registry = match residents {
        Residents::Borrow(active) if reuse_registry => Some(active.ready.registry.clone()),
        Residents::Open | Residents::Borrow(_) | Residents::Check(_) => None,
    };
    let storage_unopened =
        matches!(residents, Residents::Check(CheckStorage::ReadOnly)) && config.storage.is_some();
    let prepared = prepare(
        config,
        frame_limits.max_frame_bytes,
        runtime,
        &mut report,
        resident_registry,
        storage_unopened,
    )
    .await;
    drop(scratch);
    if let (Ok((ready, _)), Residents::Check(CheckStorage::Scratch)) = (&prepared, residents) {
        report
            .credential_access
            .clone_from(&ready.credential_access);
    }
    match (&prepared, &essential) {
        (Ok((ready, _)), Some(files)) => {
            let started = Instant::now();
            let versions = workflows::versions(provider_lock_file.as_deref(), uid).await;
            let problems = workflows::run(ready, files, &versions).await;
            if let Some(timings) = &mut report.timings {
                timings.workflows = Some(CheckPhase::record(
                    "workflows",
                    started,
                    provider_count,
                    None,
                    problems.is_empty(),
                    None,
                ));
            }
            report
                .problems
                .extend(problems.into_iter().map(BrokerdError::Workflow));
        }
        (Err(_), Some(_)) => report.skipped(Stage::Workflows),
        (Ok(_) | Err(_), None) => {}
    }
    let found = report
        .credential_access
        .iter()
        .flat_map(|access| access.warnings.iter().cloned())
        .collect::<Vec<_>>();
    for warning in found {
        match warning {
            CredentialWarning::Refused { .. } => {
                report
                    .warnings
                    .push(StartupWarning::RefusedCommand(warning));
            }
            CredentialWarning::Unlisted { .. }
            | CredentialWarning::Unbound { .. }
            | CredentialWarning::UnknownAgent { .. } => {
                report
                    .problems
                    .push(BrokerdError::CredentialAccess(warning));
            }
        }
    }
    match prepared {
        Ok((ready, snapshot)) if report.problems.is_empty() => {
            let digest = match digest {
                Ok(digest) => digest,
                Err(source) => {
                    report.problems.push(BrokerdError::Snapshot { source });
                    return (None, report);
                }
            };
            if let Some((source, providers)) = diff_paths {
                return (
                    Some(Loaded::Diff(DiffSnapshot {
                        source,
                        providers,
                        snapshot,
                        managed_set_validation_skipped: false,
                    })),
                    report,
                );
            }
            (
                Some(Loaded::Candidate(Box::new(Candidate {
                    digest,
                    files: files.into(),
                    fingerprint,
                    ready,
                    socket_path,
                    provider_lock,
                    limits,
                    storage,
                    assets,
                    locked_providers,
                    gateway_path: gateway.map(Path::to_owned),
                    snapshot,
                }))),
                report,
            )
        }
        Ok(_) => (None, report),
        Err(problems) => {
            report.problems.extend(problems);
            (None, report)
        }
    }
}

impl CheckReport {
    fn skipped(&mut self, stage: Stage) {
        if self.materialized {
            self.problems.push(BrokerdError::CheckSkipped { stage });
        } else {
            self.warnings.push(StartupWarning::Skipped { stage });
        }
    }
}

struct MountList {
    paths: Option<BTreeSet<PathBuf>>,
}

async fn mounted_files(path: &Path, uid: u32) -> Result<BTreeSet<PathBuf>, BrokerdError> {
    let bytes = config::read_not_world_writable(path, uid, config::HARD_MAX_CONFIG_BYTES)
        .await
        .map_err(BrokerdError::MountList)?;
    let list = std::str::from_utf8(&bytes).map_err(|source| BrokerdError::MountListEncoding {
        path: path.to_path_buf(),
        source,
    })?;
    Ok(list.lines().map(PathBuf::from).collect())
}

async fn check_secrets(
    config: &mut ResolvedConfig,
    uid: u32,
    report: &mut CheckReport,
    storage: CheckStorage,
    mounted_files: Option<&MountList>,
) -> Option<Secrets> {
    let Some(path) = config.secret_map_path.as_deref() else {
        return Some(Secrets::Shapes(dekopon_broker::SecretCatalog::empty()));
    };
    let mut material_problems = Vec::new();
    let mut lints = Vec::new();
    let mode = match storage {
        CheckStorage::Scratch if let Some(list) = mounted_files => {
            secrets::ShapeMode::MountedFiles {
                paths: list.paths.as_ref(),
                problems: &mut report.problems,
            }
        }
        CheckStorage::Scratch => {
            secrets::ShapeMode::Check(report.materialized.then_some(&mut material_problems))
        }
        CheckStorage::ReadOnly => secrets::ShapeMode::References,
    };
    let shapes = secrets::read_shapes(path, uid, mode, &mut lints).await;
    report
        .warnings
        .extend(lints.into_iter().map(StartupWarning::SecretLint));
    report
        .problems
        .extend(material_problems.into_iter().map(BrokerdError::from));
    let (record_references, allow_unreadable) = match storage {
        CheckStorage::Scratch => (false, !report.materialized && mounted_files.is_none()),
        CheckStorage::ReadOnly => (true, false),
    };
    match shapes {
        Ok((catalog, bytes)) => {
            if record_references {
                keep(
                    &mut report.problems,
                    config
                        .snapshot
                        .record_authority_references(Some(&bytes))
                        .map_err(BrokerdError::from),
                )?;
            }
            Some(Secrets::Shapes(catalog))
        }
        Err(SecretMapError::Read { .. }) if allow_unreadable => Some(Secrets::Unchecked),
        Err(error) => {
            report.problems.push(error.into());
            None
        }
    }
}

async fn boot_runtime(
    config: &mut ResolvedConfig,
    uid: u32,
    problems: &mut Vec<BrokerdError>,
    warnings: &mut Vec<StartupWarning>,
) -> Option<Runtime> {
    let private = private_inputs(config, uid, problems, warnings).await;
    if let Some(private) = &private {
        private.scheduled.inspect_records(None).await;
    }
    let storage = keep(
        problems,
        config
            .storage
            .as_ref()
            .map(|storage| {
                dekopon_storage_host::StorageHost::open(&storage.root_path, storage.limits.clone())
            })
            .transpose()
            .map_err(BrokerdError::Storage),
    );
    tracing::info!(
        name: "broker.memory.budget",
        max_connections = config.server_limits.max_connections,
        max_memory_bytes = config.host_limits.max_memory_bytes,
        aggregate_ceiling_bytes = config.host_options.max_total_memory_bytes,
        cwasm_cache = config
            .host_options
            .cwasm_dir
            .as_ref()
            .map(|path| path.display().to_string()),
        "broker.memory.budget"
    );
    if !config.plaintext_hosts.is_empty() {
        let hosts = config.plaintext_hosts.iter().collect::<Vec<_>>().join(", ");
        tracing::info!(
            name: "broker.plaintext.hosts",
            detail = %format_args!("http plaintext hosts allowed: [{hosts}]"),
            "broker.plaintext.hosts"
        );
    }
    let assets = match &config.assets {
        Some(config) => keep(
            problems,
            assets::initialize(config)
                .await
                .map(Some)
                .map_err(BrokerdError::Assets),
        ),
        None => Some(None),
    };
    let (private, storage, assets) = (private?, storage?, assets?);
    Some(Runtime {
        chatgpt: private.chatgpt,
        secrets: Secrets::Loaded(private.secrets, private.scheduled),
        fingerprint: Some(private.fingerprint),
        storage,
        assets,
    })
}

async fn reload_runtime(
    config: &mut ResolvedConfig,
    uid: u32,
    active: &Candidate,
    scratch: &mut Option<tempfile::TempDir>,
    problems: &mut Vec<BrokerdError>,
    warnings: &mut Vec<StartupWarning>,
) -> Option<Runtime> {
    let private = private_inputs(config, uid, problems, warnings).await;
    let storage = if active.snapshot.keeps(&config.snapshot, Resident::Storage) {
        active.storage.clone()
    } else {
        keep(problems, scratch_host(config, scratch))?
    };
    let assets = if active.snapshot.keeps(&config.snapshot, Resident::Assets) {
        active.assets.clone()
    } else {
        None
    };
    let private = private?;
    Some(Runtime {
        chatgpt: private.chatgpt,
        secrets: Secrets::Loaded(private.secrets, private.scheduled),
        fingerprint: Some(private.fingerprint),
        storage,
        assets,
    })
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static AFTER_PRIVATE_READ: std::sync::Arc<dyn Fn() + Send + Sync>;
    pub(crate) static BEFORE_BROKER_PREPARE: std::sync::Arc<dyn Fn() + Send + Sync>;
    pub(crate) static CONTROL_RELOAD_HTTPS_PIN: dekopon_http_host::LoopbackHttpsPin;
}

async fn private_inputs(
    config: &mut ResolvedConfig,
    uid: u32,
    problems: &mut Vec<BrokerdError>,
    warnings: &mut Vec<StartupWarning>,
) -> Option<PrivateInputs> {
    match socket::validate_socket_parent(&config.socket_path, uid) {
        Ok(parent) if dekopon_broker_protocol::ipc_socket_mode(&parent) == 0o600 => {
            let configured = config
                .identities
                .iter()
                .map(|identity| identity.uid)
                .filter(|peer| *peer != uid)
                .collect::<Vec<_>>();
            if !configured.is_empty() {
                problems.push(BrokerdError::UnreachablePeerUids {
                    configured,
                    server: uid,
                });
            }
        }
        Ok(_) => {}
        Err(error) => problems.push(error.into()),
    }
    // Whoever can write the compilation cache chooses the code this process runs, so it must sit
    // under a private parent.
    if let Some(cache) = &config.host_options.cwasm_dir
        && let Err(error) = socket::validate_private_parent(cache, uid)
    {
        problems.push(error.into());
    }
    let secrets = match &config.secret_map_path {
        Some(path) => keep(
            problems,
            secrets::load_with_bytes(path, uid)
                .await
                .map(Some)
                .map_err(BrokerdError::from),
        ),
        None => Some(None),
    };
    #[cfg(test)]
    let _hook_ran = AFTER_PRIVATE_READ.try_with(|hook| hook()).is_ok();
    let mut secrets = secrets?;
    if let Some(loaded) = &mut secrets {
        warnings.extend(
            std::mem::take(&mut loaded.lints)
                .into_iter()
                .map(StartupWarning::SecretLint),
        );
    }
    if let Err(error) = config
        .snapshot
        .record_authority_references(secrets.as_ref().map(|loaded| loaded.bytes.as_slice()))
    {
        problems.push(error.into());
    }
    let fingerprint = PrivateFingerprint::of(
        secrets
            .as_ref()
            .map(|loaded| (loaded.bytes.as_slice(), &loaded.minted_digest)),
    );
    Some(match secrets {
        Some(loaded) => PrivateInputs {
            chatgpt: loaded.chatgpt,
            secrets: loaded.catalog,
            scheduled: loaded.scheduled,
            fingerprint,
        },
        None => PrivateInputs {
            chatgpt: Vec::new(),
            secrets: dekopon_broker::SecretCatalog::empty(),
            scheduled: secrets::ScheduledCatalog::default(),
            fingerprint,
        },
    })
}

struct PrivateInputs {
    chatgpt: Vec<Arc<dekopon_model_auth::chatgpt::CredentialFile>>,
    secrets: dekopon_broker::SecretCatalog,
    scheduled: secrets::ScheduledCatalog,
    fingerprint: PrivateFingerprint,
}

#[derive(PartialEq, Eq)]
struct PrivateFingerprint([u8; 32]);

impl PrivateFingerprint {
    fn of(secret_map: Option<(&[u8], &[u8; 32])>) -> Self {
        use sha2::{Digest as _, Sha256};
        let mut hasher = Sha256::new();
        match secret_map {
            Some((bytes, keys)) => {
                hasher.update([1]);
                hasher.update(bytes);
                hasher.update(keys);
            }
            None => hasher.update([0]),
        }
        Self(hasher.finalize().into())
    }
}

const MAX_RAW_SOURCE_BYTES: u64 = 16 << 20;

#[derive(Clone, Copy, PartialEq, Eq)]
struct RawCandidate([u8; 32]);

impl RawCandidate {
    fn digest(self) -> String {
        self.0.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    async fn of(config: PathBuf, private: Vec<PathBuf>, refusal: String) -> (Self, Self) {
        use std::io::Read as _;

        use sha2::{Digest as _, Sha256};
        let digests = offload(move || {
            let mut paths = std::fs::read_dir(&config).map_or_else(
                |_| vec![config.clone()],
                |entries| {
                    entries
                        .filter_map(|entry| Some(entry.ok()?.path()))
                        .collect()
                },
            );
            paths.sort();
            paths.extend(private);
            let mut hasher = Sha256::new();
            for path in paths {
                let bytes = std::fs::metadata(&path)
                    .and_then(|metadata| {
                        if !metadata.is_file() {
                            return Err(std::io::ErrorKind::InvalidInput.into());
                        }
                        let mut bytes = Vec::new();
                        std::fs::File::open(&path)?
                            .take(MAX_RAW_SOURCE_BYTES)
                            .read_to_end(&mut bytes)?;
                        Ok(bytes)
                    })
                    .unwrap_or_else(|error| error.to_string().into_bytes());
                for part in [path.as_os_str().as_encoded_bytes(), &bytes] {
                    hasher.update(part.len().to_le_bytes());
                    hasher.update(part);
                }
            }
            let source = hasher.clone().finalize().into();
            hasher.update(refusal.as_bytes());
            (source, hasher.finalize().into())
        })
        .await;
        let (source, refusal) = digests.unwrap_or_default();
        (Self(source), Self(refusal))
    }
}

const PROVIDER_LOCK_FILE: &str = "providers.lock.yaml";
const PROVIDER_STORE_DIRECTORY: &str = "store";

async fn resolve_provider_set(
    providers: CheckProviders,
    uid: u32,
    report: &mut CheckReport,
) -> Result<(Vec<dekopon_broker_host::LockedProviderSource>, PathBuf), BrokerdError> {
    let mut directory = tokio::fs::DirBuilder::new();
    directory.mode(0o700);
    match directory.create(&providers.store).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(source) => {
            return Err(BrokerdError::CheckDirectory {
                path: providers.store,
                source,
            });
        }
    }
    let lock_file = providers.store.join(PROVIDER_LOCK_FILE);
    let store = providers.store.join(PROVIDER_STORE_DIRECTORY);
    let manager = ProviderManager::new(ProviderManagerOptions {
        paths: ProviderManagerPaths {
            provider_set: Some(providers.provider_set),
            lock_file: lock_file.clone(),
            store: store.clone(),
        },
        plaintext_loopback_registries: Vec::new(),
    })
    .await
    .map_err(BrokerdError::ProviderSet)?;
    manager
        .sync_for_check(providers.download_concurrency, report.timings.as_mut())
        .await
        .map_err(BrokerdError::ProviderSet)?;
    let started = Instant::now();
    let precompiled = manager.precompile().await;
    if let Some(timings) = &mut report.timings {
        let cache = precompiled.as_ref().ok().map(|report| CompiledCacheCounts {
            hits: report.providers - report.compiled,
            misses: report.compiled,
        });
        let providers = timings.sync.as_ref().map_or(0, |phase| phase.providers);
        timings.precompile = Some(CheckPhase::record(
            "precompile",
            started,
            providers,
            cache,
            precompiled.is_ok(),
            None,
        ));
    }
    precompiled.map_err(BrokerdError::ProviderSet)?;
    let sources = provider_manager::load_locked_sources(&lock_file, &store, uid)
        .await
        .map_err(BrokerdError::ProviderSet)?;
    Ok((sources, store))
}

fn scratch_host(
    config: &ResolvedConfig,
    scratch: &mut Option<tempfile::TempDir>,
) -> Result<Option<dekopon_storage_host::StorageHost>, BrokerdError> {
    let Some(storage) = &config.storage else {
        return Ok(None);
    };
    let (directory, host) = scratch_storage(storage)?;
    *scratch = Some(directory);
    Ok(Some(host))
}

fn scratch_storage(
    storage: &StorageConfig,
) -> Result<(tempfile::TempDir, dekopon_storage_host::StorageHost), BrokerdError> {
    let scratch = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir()
        .map_err(|source| BrokerdError::CheckDirectory {
            path: std::env::temp_dir(),
            source,
        })?;
    let root = std::fs::canonicalize(scratch.path())
        .map_err(|source| BrokerdError::CheckDirectory {
            path: scratch.path().to_path_buf(),
            source,
        })?
        .join("storage");
    let host = dekopon_storage_host::StorageHost::open(root, storage.limits.clone())
        .map_err(BrokerdError::Storage)?;
    Ok((scratch, host))
}

enum Secrets {
    Loaded(dekopon_broker::SecretCatalog, secrets::ScheduledCatalog),
    Shapes(dekopon_broker::SecretCatalog),
    Unchecked,
}

struct Runtime {
    chatgpt: Vec<Arc<dekopon_model_auth::chatgpt::CredentialFile>>,
    secrets: Secrets,
    fingerprint: Option<PrivateFingerprint>,
    storage: Option<dekopon_storage_host::StorageHost>,
    assets: Option<dekopon_http_host::asset::AssetDirectory>,
}

type GithubLogins = BTreeMap<PrincipalId, dekopon_core::github::GithubLogin>;

struct Ready {
    people: BTreeSet<PrincipalId>,
    github_logins: GithubLogins,
    identity_digest: String,
    broker: Arc<Broker>,
    scheduled: secrets::ScheduledCatalog,
    chatgpt: Vec<Arc<dekopon_model_auth::chatgpt::CredentialFile>>,
    identities: BTreeMap<u32, MappedPeer>,
    registry: BrokerProviderRegistry,
    credential_access: Option<CredentialAccess>,
    secrets_unchecked: bool,
}

impl Ready {
    fn policy_loaded(&self) {
        tracing::info!(
            name: "broker.policy.loaded",
            target: "dekopon_broker::audit",
            { audit.event = "broker.policy.loaded", policy.digest = self.broker.policy_digest(), identity.digest = self.identity_digest.as_str() },
            "broker.policy.loaded"
        );
        let Some(access) = &self.credential_access else {
            return;
        };
        tracing::info!(
            name: "broker.credential.access",
            target: "dekopon_broker::audit",
            { audit.event = "broker.credential.access", credential.count = access.credentials.len(), detail = CredentialAccess::HEADING },
            "broker.credential.access"
        );
        let rows = access.credentials.iter().map(ToString::to_string);
        for row in rows.chain(access.uncredentialed.iter().map(ToString::to_string)) {
            tracing::info!(
                name: "broker.credential.access.row",
                target: "dekopon_broker::audit",
                { audit.event = "broker.credential.access.row", detail = %row },
                "broker.credential.access.row"
            );
        }
        for warning in &access.warnings {
            dekopon_core::warn_event!(
                target: "dekopon_brokerd::audit",
                { audit.event = "config.startup.warning", reason = warning.reason(), detail = %warning },
                "config.startup.warning"
            );
        }
    }
}

fn validate_unmanaged_providers(
    config: &ResolvedConfig,
    resident_registry: Option<&BrokerProviderRegistry>,
    uid: u32,
) -> Result<(), BrokerdError> {
    let locked = match resident_registry {
        Some(_) => config.locked_providers.as_ref().map_or(0, Vec::len),
        None => 0,
    };
    for provider in config.providers.iter().skip(locked) {
        socket::validate_owned_file(provider, uid)?;
    }
    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn prepare(
    config: ResolvedConfig,
    max_frame_bytes: usize,
    runtime: Runtime,
    report: &mut CheckReport,
    resident_registry: Option<BrokerProviderRegistry>,
    storage_unopened: bool,
) -> Result<(Ready, config::ConfigSnapshot), Vec<BrokerdError>> {
    #[cfg(test)]
    let _hook_ran = BEFORE_BROKER_PREPARE.try_with(|hook| hook()).is_ok();
    #[cfg(test)]
    let config = {
        let mut config = config;
        if let Ok(pin) = CONTROL_RELOAD_HTTPS_PIN.try_with(Clone::clone) {
            config.host_options.loopback_https_pin = Some(pin);
        }
        config
    };
    let started = Instant::now();
    let provider_count = config.providers.len();
    validate_unmanaged_providers(&config, resident_registry.as_ref(), current_uid())
        .map_err(|error| vec![error])?;
    let registry = if let Some(registry) = resident_registry {
        Ok(registry)
    } else {
        match (config.locked_providers, storage_unopened) {
            (Some(sources), true) => {
                BrokerProviderRegistry::load_locked_for_validation(
                    sources,
                    config.host_limits,
                    &config.host_options,
                )
                .await
            }
            (Some(sources), false) => {
                BrokerProviderRegistry::load_locked_with_options(
                    sources,
                    config.host_limits,
                    runtime.storage,
                    &config.host_options,
                )
                .await
            }
            (None, true) => {
                BrokerProviderRegistry::load_for_validation(
                    config.providers,
                    config.host_limits,
                    &config.host_options,
                )
                .await
            }
            (None, false) => {
                BrokerProviderRegistry::load_with_options(
                    config.providers,
                    config.host_limits,
                    runtime.storage,
                    &config.host_options,
                )
                .await
            }
        }
    };
    if let Some(timings) = &mut report.timings {
        timings.prepare_load = Some(CheckPhase::record(
            "prepare_load",
            started,
            provider_count,
            registry
                .as_ref()
                .ok()
                .map(BrokerProviderRegistry::compiled_cache_counts),
            registry.is_ok(),
            None,
        ));
    }
    let mut registry = registry.map_err(|error| vec![BrokerdError::Host(error)])?;
    let policy_started = Instant::now();
    if let Some(directory) = runtime.assets {
        registry.set_assets(directory);
    }
    let mut problems = Vec::new();
    if let Err(error) = validate_manifest_metadata(
        &registry,
        max_frame_bytes.saturating_sub(config::MINIMUM_RESPONSE_OVERHEAD_BYTES),
    ) {
        problems.push(error);
    }
    let identity_directory = keep(
        &mut problems,
        IdentityDirectory::new(config.principals.iter().flat_map(|(principal, entry)| {
            entry
                .subjects
                .iter()
                .map(|subject| (subject.clone(), principal.clone()))
        }))
        .map_err(BrokerdError::Broker),
    );
    let (constraint_sets, capability_problems) =
        capabilities::constraint_sets(&config.capabilities, registry.manifests());
    let world = keep(
        &mut problems,
        policy_world(
            &config.identities,
            &config.principals,
            &config.agents,
            &runtime.secrets,
            Some(&registry),
        )
        .map(|world| {
            world
                .with_action_groups(config.action_groups)
                .with_memories(
                    config.memories.keys().cloned(),
                    constraint_sets
                        .iter()
                        .filter(|(_, set)| set.takes_memory())
                        .map(|(capability, _)| capability.clone()),
                )
        })
        .map_err(|source| BrokerdError::Policy { path: None, source }),
    );
    let secrets_unchecked = match &runtime.secrets {
        Secrets::Loaded(_, _) | Secrets::Shapes(_) => false,
        Secrets::Unchecked => true,
    };
    let (secret_catalog, scheduled) = match runtime.secrets {
        Secrets::Loaded(catalog, scheduled) => (Some(catalog), Some(scheduled)),
        Secrets::Shapes(catalog) => (Some(catalog), None),
        Secrets::Unchecked => (None, None),
    };
    let identity_digest = world.as_ref().map(PolicyWorld::identity_digest);
    let mut snapshot = config.snapshot;
    let policy = world.and_then(|world| {
        let generated = keep(
            &mut problems,
            tools::check(
                &config.principals,
                &config.tool_sets,
                &config.rooms,
                &world,
                tools::Check::GeneratePermits,
            )
            .map_err(BrokerdError::from),
        );
        let permits = generated.as_deref().unwrap_or_default();
        if !permits.is_empty() {
            snapshot.record_policies(&config.policies, permits);
        }
        let policy = keep(
            &mut problems,
            build_policy(
                &config.policies,
                permits,
                world,
                config.strict,
                secrets_unchecked,
                &mut report.warnings,
            )
            .map_err(|source| BrokerdError::Policy {
                path: config.policies_path.map(PathBuf::into_boxed_path),
                source,
            }),
        );
        generated.and(policy)
    });
    report.identity_digest = identity_digest.clone();
    report.policy_digest = policy
        .as_ref()
        .filter(|_| !secrets_unchecked)
        .map(|policy| policy.digest().to_owned());
    let (tolerable, fatal): (Vec<_>, Vec<_>) = capability_problems
        .into_iter()
        .partition(|problem| problem.is_unloaded_name() && !config.strict);
    if !fatal.is_empty() {
        problems.push(BrokerdError::Capabilities { problems: fatal });
    }
    report.warnings.extend(
        tolerable
            .into_iter()
            .map(StartupWarning::UnloadedCapability),
    );
    let constraints = keep(
        &mut problems,
        ConstraintCatalog::new(constraint_sets)
            .and_then(|catalog| {
                catalog
                    .with_agent_credentials(
                        config
                            .agents
                            .into_iter()
                            .map(|(agent, binding)| (agent, binding.credentials))
                            .collect(),
                    )
                    .with_memories(config.memories)
            })
            .map_err(BrokerdError::Broker),
    );
    if let Some(timings) = &mut report.timings {
        timings.policy = Some(CheckPhase::record(
            "policy",
            policy_started,
            provider_count,
            None,
            problems.is_empty(),
            None,
        ));
    }
    let (Some(identity_directory), Some(policy), Some(constraints), Some(identity_digest), true) = (
        identity_directory,
        policy,
        constraints,
        identity_digest,
        problems.is_empty(),
    ) else {
        return Err(problems);
    };
    if secrets_unchecked {
        report.warnings.push(StartupWarning::CredentialsUnchecked);
    }
    let leniency = if config.strict {
        Leniency::Strict
    } else {
        Leniency::Tolerant
    };
    let shared_registry = registry.clone();
    #[expect(
        clippy::expect_used,
        reason = "the fixed broker ID is two short ASCII words joined by one hyphen"
    )]
    let (broker, broker_warnings) = Broker::start(
        registry,
        BROKER_PRINCIPAL
            .parse()
            .expect("the broker principal is a valid identifier"),
        policy,
        constraints,
        identity_directory,
        config.broker_limits,
        leniency,
    )
    .map_err(|error| vec![BrokerdError::Broker(error)])?;
    report
        .warnings
        .extend(broker_warnings.into_iter().map(StartupWarning::Broker));
    let broker = broker
        .with_secret_catalog(secret_catalog.unwrap_or_else(dekopon_broker::SecretCatalog::empty))
        .map_err(|error| {
            vec![if let BrokerBuildError::Credentials { problems } = error {
                BrokerdError::Credentials {
                    problems: problems
                        .into_iter()
                        .map(|problem| LocatedCredentialProblem {
                            file: config
                                .credential_files
                                .locate(&problem)
                                .unwrap_or(&config.source)
                                .to_path_buf(),
                            problem,
                        })
                        .collect(),
                }
            } else {
                BrokerdError::Broker(error)
            }]
        })?;
    let broker = broker.with_chat_memory(config.chat_memory);
    let broker = match config.model_mounts {
        Some(mounts) => {
            broker.with_model_mounts(mounts.build().map_err(|error| vec![error.into()])?)
        }
        None => broker,
    };
    let mut identities = BTreeMap::new();
    for identity in config.identities {
        identities.insert(
            identity.uid,
            MappedPeer {
                context: identity
                    .context()
                    .map_err(|error| vec![BrokerdError::Context(error)])?,
                attestor: identity.attestor,
            },
        );
    }
    let people = config
        .principals
        .iter()
        .filter(|(_, entry)| {
            entry
                .subjects
                .first()
                .is_some_and(|subject| match subject.principal_kind() {
                    PrincipalKind::Person => true,
                    PrincipalKind::Space | PrincipalKind::Repository | PrincipalKind::Service => {
                        false
                    }
                })
        })
        .map(|(id, _)| id.clone())
        .collect();
    let github_logins = config
        .principals
        .into_iter()
        .filter_map(|(id, entry)| entry.github_login.map(|login| (id, login)))
        .collect();
    let credential_access = if secrets_unchecked {
        let access = broker.credential_access_without_bindings();
        (!access.warnings.is_empty()).then_some(access)
    } else {
        Some(broker.credential_access())
    };
    let ready = Ready {
        people,
        github_logins,
        identity_digest,
        broker: Arc::new(broker),
        scheduled: scheduled.unwrap_or_default(),
        chatgpt: runtime.chatgpt,
        identities,
        registry: shared_registry,
        credential_access,
        secrets_unchecked,
    };
    Ok((ready, snapshot))
}

fn keep<T>(problems: &mut Vec<BrokerdError>, result: Result<T, BrokerdError>) -> Option<T> {
    result.map_err(|error| problems.push(error)).ok()
}

fn policy_world(
    identities: &[PeerIdentity],
    principals: &BTreeMap<PrincipalId, PrincipalConfig>,
    agents: &BTreeMap<AgentId, config::AgentBindingConfig>,
    secrets: &Secrets,
    registry: Option<&BrokerProviderRegistry>,
) -> Result<PolicyWorld, PolicyBuildError> {
    let capabilities = || {
        registry
            .into_iter()
            .flat_map(BrokerProviderRegistry::capabilities)
    };
    let world = PolicyWorld::new(
        identities
            .iter()
            .map(|identity| identity.principal.clone())
            .chain(principals.keys().cloned()),
        capabilities().map(|(provider, capability)| (capability.id.clone(), provider.clone())),
    )?
    .with_subjects(principals.iter().flat_map(|(principal, entry)| {
        entry
            .subjects
            .iter()
            .map(|subject| (subject.clone(), principal.clone()))
    }))
    .with_group_members(principals.iter().flat_map(|(principal, entry)| {
        entry
            .groups
            .iter()
            .map(|group| (principal.clone(), group.clone()))
    }))
    .with_listed_secrets(listed_secrets(agents).cloned());
    Ok(match secrets {
        Secrets::Loaded(catalog, _) | Secrets::Shapes(catalog) => {
            world.with_secrets(catalog.drns().cloned())
        }
        Secrets::Unchecked => world,
    })
}

fn listed_secrets(
    agents: &BTreeMap<AgentId, config::AgentBindingConfig>,
) -> impl Iterator<Item = &SecretDrn> {
    agents
        .values()
        .flat_map(|agent| agent.credentials.by_provider.values())
        .flat_map(ProviderCredentials::entries)
        .map(|(_, secret)| secret)
}

fn build_policy(
    policies: &str,
    generated: &str,
    mut world: PolicyWorld,
    strict: bool,
    secrets_unchecked: bool,
    warnings: &mut Vec<StartupWarning>,
) -> Result<PolicyEngine, PolicyBuildError> {
    let mut admitted = BTreeSet::new();
    let handling = if strict {
        dekopon_broker::Handling::Refuse
    } else {
        dekopon_broker::Handling::Tolerate
    };
    loop {
        let built = PolicyEngine::build(policies, generated, &world, handling);
        let source = match built {
            Ok((policy, unresolved)) => {
                warnings.extend(unresolved.into_iter().map(|entry| {
                    StartupWarning::UnresolvedPolicyName {
                        policy: entry.policy,
                        kind: entry.kind.label(),
                        name: entry.name,
                    }
                }));
                return Ok(policy);
            }
            Err(source) => source,
        };
        let PolicyBuildError::UnknownSecret { policy, secret } = &source else {
            return Err(source);
        };
        let drn = match secret.parse::<SecretDrn>() {
            Ok(drn) if secrets_unchecked && admitted.insert(drn.clone()) => drn,
            Ok(_) | Err(_) => return Err(source),
        };
        warnings.push(StartupWarning::SecretRequired {
            policy: policy.clone(),
            secret: secret.clone(),
        });
        world = world.with_secrets([drn]);
    }
}

#[derive(Debug, Error)]
pub enum StartupWarning {
    #[error(
        "policy {policy} names {kind} {name:?}, which no loaded provider declares; it can never match"
    )]
    UnresolvedPolicyName {
        policy: String,
        kind: &'static str,
        name: String,
    },
    #[error("{0}")]
    UnloadedCapability(capabilities::CapabilityProblem),
    #[error("{0}")]
    Broker(dekopon_broker::StartupWarning),
    #[error(
        "the secret map is unreadable here, so no login was checked against its bindings, for an agent or a workflow step"
    )]
    CredentialsUnchecked,
    #[error("policy {policy} names secret {secret}; boot requires it in secretMapPath")]
    SecretRequired { policy: String, secret: String },
    #[error("{0}")]
    SecretLint(String),
    #[error("{0}")]
    RefusedCommand(CredentialWarning),
    #[error("no identities; boot requires them, from a fragment or the chart's peers.yaml")]
    IdentitiesRequired,
    #[error("{stage} not checked: a stage it needs failed")]
    Skipped { stage: Stage },
    #[error("{stage} skipped under relaxed verification")]
    RelaxedVerification { stage: Stage },
    #[error("attestor scope {scope} covers the kinds {}", kinds.join(", "))]
    ScopeKinds { scope: String, kinds: Vec<String> },
}

impl StartupWarning {
    fn log_on_reload(&self) {
        use dekopon_broker::StartupWarning as BrokerWarning;

        match self {
            Self::SecretLint(_)
            | Self::UnresolvedPolicyName { .. }
            | Self::Broker(BrokerWarning::UnconstrainedCapability { .. }) => self.log(),
            Self::UnloadedCapability(_)
            | Self::Broker(
                BrokerWarning::UnroutedConstraintSet { .. }
                | BrokerWarning::UnreachableCapability { .. },
            )
            | Self::CredentialsUnchecked
            | Self::SecretRequired { .. }
            | Self::RefusedCommand(_)
            | Self::IdentitiesRequired
            | Self::Skipped { .. }
            | Self::RelaxedVerification { .. }
            | Self::ScopeKinds { .. } => {}
        }
    }

    fn log(&self) {
        match self {
            Self::UnresolvedPolicyName { policy, kind, name } => dekopon_core::warn_event!(
                target: "dekopon_brokerd::audit",
                {
                    audit.event = "policy.name.unresolved",
                    policy.id = %policy,
                    name.kind = kind,
                    name = %name,
                    detail = %self,
                },
                "policy.name.unresolved"
            ),
            Self::UnloadedCapability(problem) => dekopon_core::warn_event!(
                target: "dekopon_brokerd::audit",
                { audit.event = "config.startup.warning", reason = "unloaded-capability", detail = %problem },
                "config.startup.warning"
            ),
            Self::Broker(warning) => dekopon_core::warn_event!(
                target: "dekopon_brokerd::audit",
                {
                    audit.event = "config.startup.warning",
                    reason = warning.reason(),
                    capability.id = %warning.capability(),
                    detail = %warning,
                },
                "config.startup.warning"
            ),
            Self::Skipped { .. } | Self::RelaxedVerification { .. } => dekopon_core::warn_event!(
                target: "dekopon_brokerd::audit",
                { audit.event = "config.startup.warning", reason = "skipped-stage", detail = %self },
                "config.startup.warning"
            ),
            Self::SecretLint(warning) => dekopon_core::warn_event!(
                target: "dekopon_brokerd::audit",
                { audit.event = "config.startup.warning", reason = "secret-lint", detail = %warning },
                "config.startup.warning"
            ),
            Self::RefusedCommand(warning) => dekopon_core::warn_event!(
                target: "dekopon_brokerd::audit",
                { audit.event = "config.startup.warning", reason = warning.reason(), detail = %warning },
                "config.startup.warning"
            ),
            Self::ScopeKinds { .. } => dekopon_core::warn_event!(
                target: "dekopon_brokerd::audit",
                { audit.event = "config.startup.warning", reason = "wildcard-kind-scope", detail = %self },
                "config.startup.warning"
            ),
            Self::CredentialsUnchecked | Self::SecretRequired { .. } | Self::IdentitiesRequired => {
                dekopon_core::warn_event!(
                    target: "dekopon_brokerd::audit",
                    { audit.event = "config.startup.warning", reason = "unchecked-reference", detail = %self },
                    "config.startup.warning"
                )
            }
        }
    }
}

fn validate_manifest_metadata(
    registry: &BrokerProviderRegistry,
    maximum: usize,
) -> Result<(), BrokerdError> {
    let mut length = 0_usize;
    for manifest in registry.manifests() {
        let encoded = serde_json::to_vec(manifest)
            .map_err(|source| BrokerdError::ManifestMetadata { source })?;
        length =
            length
                .checked_add(encoded.len())
                .ok_or(BrokerdError::ManifestMetadataTooLarge {
                    length: usize::MAX,
                    maximum,
                })?;
        if length > maximum {
            return Err(BrokerdError::ManifestMetadataTooLarge { length, maximum });
        }
    }
    Ok(())
}

#[derive(Debug, Error)]
#[error("{}: {problem}", file.display())]
pub struct LocatedCredentialProblem {
    pub file: PathBuf,
    pub problem: CredentialProblem,
}

#[derive(Debug, Error)]
pub enum BrokerdError {
    #[error("broker socket security validation failed")]
    Socket(#[from] SocketError),
    #[error("broker configuration is invalid")]
    Config(#[from] ConfigError),
    #[error("capability configuration is invalid: {}", render_problems(.problems))]
    Capabilities {
        problems: Vec<capabilities::CapabilityProblem>,
    },
    #[error("invalid --mounted-files list")]
    MountList(#[source] dekopon_core::FileHygieneError),
    #[error("--mounted-files {path} is not UTF-8")]
    MountListEncoding {
        path: PathBuf,
        #[source]
        source: std::str::Utf8Error,
    },
    #[error("{drn} {field} must be a single-line absolute path")]
    InvalidLoginPath { drn: SecretDrn, field: &'static str },
    #[error("{drn} jwksUri must name a local file, HTTPS URL or loopback HTTP URL on one line")]
    InvalidJwksUri { drn: SecretDrn },
    #[error("{drn} reads {path} and {keys}, which are not mounted")]
    UnmountedPair {
        drn: SecretDrn,
        path: PathBuf,
        keys: PathBuf,
    },
    #[error("{drn} reads {path}, which is not mounted")]
    Unmounted { drn: SecretDrn, path: PathBuf },
    #[error("broker private secret map is unavailable or invalid")]
    Secrets(#[from] SecretMapError),
    #[error("broker provider storage could not start")]
    Storage(#[source] dekopon_storage_host::StorageHostError),
    #[error("broker storage reaper task failed")]
    StorageReaper(#[source] dekopon_core::TaskOutcome),
    #[error("broker assets could not start")]
    Assets(#[source] assets::AssetsStartupError),
    #[error("broker provider host could not start")]
    Host(#[source] dekopon_broker_host::BrokerHostError),
    #[error("broker generation snapshot could not be encoded")]
    Snapshot {
        #[source]
        source: serde_json::Error,
    },
    #[error("broker provider metadata could not be encoded")]
    ManifestMetadata {
        #[source]
        source: serde_json::Error,
    },
    #[error("broker provider metadata is {length} bytes; maximum is {maximum}")]
    ManifestMetadataTooLarge { length: usize, maximum: usize },
    #[error("broker policy could not start")]
    Broker(#[source] dekopon_broker::BrokerBuildError),
    #[error("broker policy set is invalid")]
    Policy {
        path: Option<Box<Path>>,
        #[source]
        source: PolicyBuildError,
    },
    #[error("broker peer identity is invalid")]
    Context(#[source] dekopon_broker::ContextError),
    #[error(
        "broker socket parent grants no group traversal, so the socket is owner-only for server UID {server}; configured peer UID(s) {} can never connect",
        .configured.iter().map(u32::to_string).collect::<Vec<_>>().join(", ")
    )]
    UnreachablePeerUids { configured: Vec<u32>, server: u32 },
    #[error("broker server failed")]
    Server(#[from] ServerError),
    #[error("{}", render_errors(.problems))]
    Startup { problems: Vec<BrokerdError> },
    #[error("broker configuration changed restart-required categories: {categories:?}")]
    RestartRequired { categories: Vec<String> },
    #[error("configuration validation did not complete for {}", path.display())]
    DiffIncomplete { path: PathBuf },
    #[error(
        "the configured providerSet lock and store are both absent; sync the providers, or pass the --store directory `dekopon-brokerd check` filled"
    )]
    MissingProviderArtifacts,
    #[error("the configuration names a providerSet; check it with --provider-set and --store")]
    ProviderSetRequired,
    #[error(
        "the configuration names provider paths; --provider-set and --store do not apply to it"
    )]
    ProviderSetUnused,
    #[error("the provider set could not be resolved")]
    ProviderSet(#[source] ProviderManagerError),
    #[error(
        "the provider lock never read as one stable file; the broker drained so a restart rereads it"
    )]
    ProviderLockUnsettled,
    #[error("configuration reload task failed")]
    ReloadTask(#[source] dekopon_core::TaskOutcome),
    #[error("{stage} not checked: a stage it needs failed")]
    CheckSkipped { stage: Stage },
    #[error("{stage} skipped under relaxed verification")]
    RelaxedVerificationSkipped { stage: Stage },
    #[error("{}", .problems.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    Credentials {
        problems: Vec<LocatedCredentialProblem>,
    },
    #[error("{0}")]
    CredentialAccess(CredentialWarning),
    #[error("check could not prepare its private directory {path}")]
    CheckDirectory {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("essential workflows could not be loaded")]
    WorkflowFile(#[from] workflows::WorkflowFileError),
    #[error("would break essential workflows")]
    Workflow(#[source] workflows::StepRefusal),
}

impl BrokerdError {
    fn from_problems(mut problems: Vec<Self>) -> Self {
        match (problems.pop(), problems.is_empty()) {
            (Some(only), true) => only,
            (Some(last), false) => {
                problems.push(last);
                Self::Startup { problems }
            }
            (None, _) => Self::Startup { problems },
        }
    }
}

#[must_use]
pub fn policy_cause(error: &PolicyBuildError) -> String {
    let PolicyBuildError::Parse { offsets, .. } = error else {
        return error_chain(error);
    };
    if offsets.is_empty() {
        return "policy source could not be parsed".to_owned();
    }
    let offsets = offsets
        .iter()
        .map(usize::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    format!("policy source could not be parsed (byte offsets {offsets})")
}

fn reload_entries(problem: &BrokerdError) -> Vec<String> {
    if let BrokerdError::Secrets(SecretMapError::Validation { problems }) = problem {
        problems
            .iter()
            .map(|item| format!("private secret map has conflicts: {item}"))
            .collect()
    } else if let BrokerdError::Capabilities { problems } = problem {
        problems
            .iter()
            .map(|item| format!("capability configuration is invalid: {item}"))
            .collect()
    } else if let BrokerdError::Credentials { problems } = problem {
        problems.iter().map(ToString::to_string).collect()
    } else if let BrokerdError::Policy { source, .. }
    | BrokerdError::Config(config::ConfigError::ModelPolicy(source)) = problem
    {
        vec![policy_cause(source)]
    } else if let BrokerdError::Broker(_) = problem {
        vec![error_chain(problem)]
    } else if let BrokerdError::Config(error) = problem {
        vec![format!("{problem}: {error}")]
    } else if let BrokerdError::Secrets(error) = problem {
        vec![format!("{problem}: {error}")]
    } else {
        vec![problem.to_string()]
    }
}

fn render_errors(problems: &[BrokerdError]) -> String {
    problems
        .iter()
        .map(|problem| error_chain(problem))
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod control_reload_tests;
#[cfg(test)]
mod credential_tests;
#[cfg(test)]
mod login_tests;
#[cfg(test)]
mod reload_tests;
#[cfg(test)]
mod stopping_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod vm_login_tests;

fn render_problems(problems: &[capabilities::CapabilityProblem]) -> String {
    problems
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod test_tls;
