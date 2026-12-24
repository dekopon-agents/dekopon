use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, Write as _},
    num::NonZeroUsize,
    os::unix::fs::{
        DirBuilderExt as _, MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _,
    },
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

pub use dekopon_broker_host::HARD_MAX_PROVIDER_COMPONENT_BYTES;
use dekopon_broker_host::{
    BrokerHostError, BrokerHostLimits, BrokerHostOptions, BrokerProviderRegistry,
    CompiledCacheMode, LoadedProviderMetadata, LockedProviderSource,
};
use dekopon_capability::EffectKind;
use dekopon_concurrency::{FileLock, FileLockError, FileLockGuard, offload};
use dekopon_core::{
    AncestorOwners, AncestorPolicy, CapabilityId, FileHygieneError, FileTier, ProviderId,
    check_trusted_ancestors, check_trusted_metadata,
    private_file::{
        TemporarySweep, replace_private_file, replace_private_file_noclobber,
        sweep_private_temporaries, sync_directory,
    },
    read_trusted_file,
    yaml::{self, YamlError},
};
use futures_util::{StreamExt as _, stream};
use http_auth::parser::ChallengeParser;
use reqwest::{
    Method, StatusCode, Url,
    header::{ACCEPT, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, HeaderValue, WWW_AUTHENTICATE},
};
use semver::Version;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tracing::Instrument as _;

use crate::{CheckPhase, CheckTimings, HARD_MAX_PROVIDERS, socket};

pub const PROVIDER_ARTIFACT_TYPE: &str = "application/vnd.dekopon.provider.v1+wasm";
pub const PROVIDER_LAYER_MEDIA_TYPE: &str = "application/wasm";
pub const HARD_MAX_PROVIDER_STATE_BYTES: usize = 1024 * 1024;
pub const HARD_MAX_PROVIDER_MANIFEST_BYTES: usize = 1024 * 1024;
pub const HARD_MAX_PROVIDER_STORE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
pub const HARD_MAX_PROVIDER_STORE_BLOBS: usize = 1024;

const BLOB_TEMPORARY_PREFIX: &str = ".provider-";

const REGISTRY_CA_BUNDLE_ENV: &str = "DEKOPON_REGISTRY_CA_BUNDLE";

const HARD_MAX_TOKEN_BYTES: usize = 64 * 1024;
const HARD_MAX_REGISTRY_ERROR_BYTES: usize = 64 * 1024;
const REGISTRY_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REGISTRY_OPERATION_TIMEOUT: Duration = Duration::from_secs(120);
const OCI_MANIFEST_MEDIA_TYPE: &str = "application/vnd.oci.image.manifest.v1+json";
const OCI_EMPTY_CONFIG_MEDIA_TYPE: &str = "application/vnd.oci.empty.v1+json";
const OCI_EMPTY_CONFIG_DIGEST: &str =
    "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a";
const OCI_EMPTY_CONFIG_DATA: &str = "e30=";
const DOCKER_CONTENT_DIGEST: &str = "docker-content-digest";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ProviderSet {
    pub api_version: ProviderSetApiVersion,
    pub providers: Vec<DesiredProvider>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ProviderSetApiVersion {
    #[serde(rename = "dekopon.dev/provider-set/v1alpha1")]
    V1Alpha1,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DesiredProvider {
    pub source: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ProviderLock {
    pub api_version: ProviderLockApiVersion,
    pub providers: Vec<LockedProvider>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ProviderLockApiVersion {
    #[serde(rename = "dekopon.dev/provider-lock/v1alpha1")]
    V1Alpha1,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct LockedProvider {
    pub source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolved_version: Option<Version>,
    pub manifest_digest: String,
    pub component_digest: String,
    pub component_bytes: u64,
    pub provider_id: ProviderId,
    #[serde(skip_serializing_if = "Option::is_none")]
    access: Option<ProviderAccess>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct ProviderAccess {
    imports: BTreeSet<String>,
    effects: BTreeMap<CapabilityId, EffectKind>,
}

impl From<LoadedProviderMetadata> for ProviderAccess {
    fn from(loaded: LoadedProviderMetadata) -> Self {
        Self {
            imports: loaded.imports,
            effects: loaded
                .manifest
                .capabilities
                .into_iter()
                .map(|capability| (capability.id, capability.effect))
                .collect(),
        }
    }
}

impl ProviderLock {
    fn sources(
        &self,
        store: &ProviderStore,
    ) -> Result<Vec<LockedProviderSource>, ProviderManagerError> {
        self.providers
            .iter()
            .map(|provider| {
                let path = store.blob_path(&provider.component_digest)?;
                LockedProviderSource::new(
                    path,
                    provider.component_bytes,
                    digest_hex(&provider.component_digest)?.to_owned(),
                    provider.provider_id.clone(),
                )
                .map_err(ProviderManagerError::Host)
            })
            .collect()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProviderManagerPaths {
    pub provider_set: Option<PathBuf>,
    pub lock_file: PathBuf,
    pub store: PathBuf,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProviderManagerOptions {
    pub paths: ProviderManagerPaths,
    pub plaintext_loopback_registries: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSyncReport {
    pub providers: usize,
    pub fetched: usize,
    pub lock_changed: bool,
    pub restart_required: bool,
    pub removed_files: u64,
    pub removed_bytes: u64,
    pub removal_failures: u64,
    #[serde(skip)]
    pub access: AccessComparison,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AccessComparison {
    NoPreviousLock,
    Failed {
        cause: String,
    },
    Unchanged,
    Changed {
        changes: Vec<String>,
        approval: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderStatus {
    pub source: String,
    pub manifest_digest: String,
    pub component_digest: String,
    pub provider_id: ProviderId,
    pub path: PathBuf,
    pub local_status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_reason: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPrecompileReport {
    pub providers: usize,
    pub compiled: usize,
    pub repaired: usize,
    pub removed_files: u64,
    pub removed_bytes: u64,
    pub peak_rss_bytes: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSkillStatus {
    pub provider: ProviderId,
    pub skill: dekopon_core::SkillId,
    pub files: usize,
    pub bytes: usize,
    pub sha256: String,
}

pub struct ProviderManager {
    paths: ProviderManagerPaths,
    registry: RegistryClient,
}

enum SyncTarget<'a> {
    Check,
    Installation { accepted: Option<&'a str> },
}

impl ProviderManager {
    pub async fn new(options: ProviderManagerOptions) -> Result<Self, ProviderManagerError> {
        let registry =
            RegistryClient::with_operator_ca(options.plaintext_loopback_registries).await?;
        Ok(Self {
            paths: options.paths,
            registry,
        })
    }

    pub async fn sync(&self) -> Result<ProviderSyncReport, ProviderManagerError> {
        self.sync_inner(
            NonZeroUsize::MIN,
            None,
            SyncTarget::Installation { accepted: None },
        )
        .await
    }

    pub async fn sync_accepting(
        &self,
        approval: &str,
    ) -> Result<ProviderSyncReport, ProviderManagerError> {
        self.sync_inner(
            NonZeroUsize::MIN,
            None,
            SyncTarget::Installation {
                accepted: Some(approval),
            },
        )
        .await
    }

    pub(crate) async fn sync_for_check(
        &self,
        concurrency: NonZeroUsize,
        timings: Option<&mut CheckTimings>,
    ) -> Result<ProviderSyncReport, ProviderManagerError> {
        self.sync_inner(concurrency, timings, SyncTarget::Check)
            .await
    }

    async fn sync_inner(
        &self,
        concurrency: NonZeroUsize,
        mut timings: Option<&mut CheckTimings>,
        target: SyncTarget<'_>,
    ) -> Result<ProviderSyncReport, ProviderManagerError> {
        let uid = socket::current_uid();
        let _activation_operation = lock_activation(&self.paths.lock_file, uid)?;
        let desired = load_provider_set(
            self.paths.provider_set.as_deref().ok_or_else(|| {
                ProviderManagerError::config("provider sync requires a provider-set path")
            })?,
            uid,
        )
        .await?;
        let store = ProviderStore::open(&self.paths.store, uid, true)?;
        let _store_operation = store.lock()?;
        let old_lock = load_optional_lock(&self.paths.lock_file, uid).await?;
        let old_by_source = old_lock
            .iter()
            .flat_map(|lock| &lock.providers)
            .map(|provider| (provider.source.as_str(), provider))
            .collect::<BTreeMap<_, _>>();

        let provider_count = desired.providers.len();
        let started = std::time::Instant::now();
        let mut results = stream::iter(desired.providers.into_iter().enumerate())
            .map(|(index, provider)| {
                let store = &store;
                let old_by_source = &old_by_source;
                async move {
                    let source = provider.source;
                    let result = async {
                        if let Some(&locked) = old_by_source.get(source.as_str()) {
                            let fetched = store.ensure_locked_blob(&self.registry, locked).await?;
                            Ok((CandidateProvider::from_locked(locked), fetched))
                        } else {
                            let resolved = self.registry.resolve(&source).await?;
                            let fetched = store.install_resolved(&self.registry, &resolved).await?;
                            Ok((CandidateProvider::from_resolved(resolved), fetched))
                        }
                    }
                    .await;
                    (index, source, result)
                }
            })
            .buffer_unordered(concurrency.get())
            .collect::<Vec<_>>()
            .await;
        results.sort_unstable_by_key(|(index, _, _)| *index);
        let mut candidates = Vec::with_capacity(provider_count);
        let mut fetched = 0;
        let mut failures = Vec::new();
        for (_, source, result) in results {
            match result {
                Ok((candidate, downloaded)) => {
                    candidates.push(candidate);
                    fetched += usize::from(downloaded);
                }
                Err(error) => failures.push((source, error)),
            }
        }
        if let Some(timings) = &mut timings {
            let concurrency = concurrency.get().min(provider_count);
            timings.download_concurrency = Some(concurrency);
            timings.sync = Some(CheckPhase::record(
                "sync",
                started,
                provider_count,
                None,
                failures.is_empty(),
                Some(concurrency),
            ));
        }
        if !failures.is_empty() {
            return Err(ProviderManagerError::SyncFailed { failures });
        }
        let started = std::time::Instant::now();
        let validated = validate_candidates(candidates, &store).await;
        if let Some(timings) = timings {
            timings.validate_load = Some(CheckPhase::record(
                "validate_load",
                started,
                provider_count,
                validated.as_ref().ok().map(|(_, cache)| *cache),
                validated.is_ok(),
                None,
            ));
        }
        let (lock, _) = validated?;
        let lock_changed = old_lock.as_ref() != Some(&lock);
        let mut access = AccessComparison::Unchanged;
        if lock_changed {
            let encoded = encode_lock(&lock)?;
            let compared = match old_lock {
                Some(previous) => compare_access(previous, &lock, &encoded, &store).await,
                None => Ok(AccessComparison::NoPreviousLock),
            };
            access = match (target, compared) {
                (
                    SyncTarget::Installation { accepted },
                    Ok(AccessComparison::Changed { changes, approval }),
                ) if accepted != Some(&approval) => {
                    return Err(ProviderManagerError::AccessChanged { changes, approval });
                }
                (SyncTarget::Installation { .. }, Err(error)) => return Err(error),
                (SyncTarget::Check, Err(error)) => AccessComparison::Failed {
                    cause: dekopon_core::error_chain(&error),
                },
                (SyncTarget::Check | SyncTarget::Installation { .. }, Ok(access)) => access,
            };
            atomic_write(&self.paths.lock_file, &encoded, uid)?;
        }
        let mut report = ProviderSyncReport {
            providers: lock.providers.len(),
            fetched,
            lock_changed,
            restart_required: lock_changed,
            removed_files: 0,
            removed_bytes: 0,
            removal_failures: 0,
            access,
        };
        store.remove_unreferenced(&lock, &mut report);
        Ok(report)
    }

    pub async fn sync_locked(&self) -> Result<ProviderSyncReport, ProviderManagerError> {
        let uid = socket::current_uid();
        let _activation_operation = lock_activation(&self.paths.lock_file, uid)?;
        let desired = load_provider_set(
            self.paths.provider_set.as_deref().ok_or_else(|| {
                ProviderManagerError::config("provider sync requires a provider-set path")
            })?,
            uid,
        )
        .await?;
        let lock = load_lock(&self.paths.lock_file, uid).await?;
        require_desired_lock_match(&desired, &lock)?;
        let store = ProviderStore::open(&self.paths.store, uid, true)?;
        let _store_operation = store.lock()?;
        let mut fetched = 0_usize;
        for provider in &lock.providers {
            if store.ensure_locked_blob(&self.registry, provider).await? {
                fetched += 1;
            }
        }
        validate_lock(&lock, &store, store.cache_options()).await?;
        let mut report = ProviderSyncReport {
            providers: lock.providers.len(),
            fetched,
            lock_changed: false,
            restart_required: false,
            removed_files: 0,
            removed_bytes: 0,
            removal_failures: 0,
            access: AccessComparison::Unchanged,
        };
        store.remove_unreferenced(&lock, &mut report);
        Ok(report)
    }

    pub async fn list(&self) -> Result<Vec<ProviderStatus>, ProviderManagerError> {
        let uid = socket::current_uid();
        let lock = load_lock(&self.paths.lock_file, uid).await?;
        let store = ProviderStore::open(&self.paths.store, uid, false)?;
        let mut statuses = Vec::with_capacity(lock.providers.len());
        for provider in lock.providers {
            let path = store.blob_path(&provider.component_digest)?;
            let (local_status, local_reason) = match verify_blob(&path, &provider, uid).await {
                Ok(()) => ("verified", None),
                Err(ProviderManagerError::Io { reason, source, .. })
                    if reason == READ_PROVIDER_STATE
                        && source.kind() == io::ErrorKind::NotFound =>
                {
                    ("missing", Some("not-installed"))
                }
                Err(ProviderManagerError::FileSecurity { .. }) => {
                    ("invalid", Some("insecure-metadata"))
                }
                Err(ProviderManagerError::DigestMismatch { reason, .. })
                    if reason == BLOB_SIZE_MISMATCH =>
                {
                    ("invalid", Some("size-mismatch"))
                }
                Err(ProviderManagerError::DigestMismatch { .. }) => {
                    ("invalid", Some("digest-mismatch"))
                }
                Err(ProviderManagerError::Io { reason, .. }) if reason == READ_PROVIDER_STATE => {
                    ("invalid", Some("unreadable"))
                }
                Err(_) => ("invalid", Some("verification-failed")),
            };
            statuses.push(ProviderStatus {
                source: provider.source,
                manifest_digest: provider.manifest_digest,
                component_digest: provider.component_digest,
                provider_id: provider.provider_id,
                path,
                local_status: local_status.to_owned(),
                local_reason: local_reason.map(str::to_owned),
            });
        }
        Ok(statuses)
    }

    pub async fn precompile(&self) -> Result<ProviderPrecompileReport, ProviderManagerError> {
        let span = tracing::info_span!(
            "provider.precompile",
            providers = tracing::field::Empty,
            compiled = 0_u64,
            repaired = 0_u64,
            removed_files = 0_u64,
            removed_bytes = 0_u64,
            peak_rss_bytes = tracing::field::Empty,
            error = tracing::field::Empty,
        );
        let mut result = async {
            let uid = socket::current_uid();
            let _activation_operation = lock_activation(&self.paths.lock_file, uid)?;
            let store = ProviderStore::open(&self.paths.store, uid, false)?;
            let _store_operation = store.lock()?;
            let sources =
                load_locked_sources(&self.paths.lock_file, &self.paths.store, uid).await?;
            tracing::Span::current().record("providers", sources.len());
            let report = dekopon_broker_host::precompile(sources.clone(), store.root.join("cwasm"))
                .await
                .map_err(ProviderManagerError::Host)?;
            // Loading describes each component, which is what compares its declared provider ID
            // with the lock; the cache just written spares a second compile.
            BrokerProviderRegistry::load_locked_with_options(
                sources,
                BrokerHostLimits::default(),
                None,
                &store.cache_options(),
            )
            .await
            .map_err(ProviderManagerError::Host)?;
            Ok(ProviderPrecompileReport {
                providers: report.providers,
                compiled: report.compiled,
                repaired: report.repaired,
                removed_files: report.removed_files,
                removed_bytes: report.removed_bytes,
                peak_rss_bytes: None,
            })
        }
        .instrument(span.clone())
        .await;
        let peak = dekopon_broker_host::peak_rss_bytes();
        if let Some(bytes) = peak {
            span.record("peak_rss_bytes", bytes);
        }
        if let Ok(report) = &mut result {
            report.peak_rss_bytes = peak;
        }
        if let Err(error) = &result {
            let chain = dekopon_core::error_chain(error);
            let message = dekopon_core::bounded_attribute(&chain);
            span.record("error", message.as_ref());
        }
        result
    }

    pub async fn skills(
        &self,
        out: &Path,
    ) -> Result<Vec<ProviderSkillStatus>, ProviderManagerError> {
        let sources = load_locked_sources(
            &self.paths.lock_file,
            &self.paths.store,
            socket::current_uid(),
        )
        .await?;
        let out = out.to_path_buf();
        offload(move || export_skills(&sources, &out))
            .await
            .map_err(|source| ProviderManagerError::SkillExportTask {
                source: dekopon_core::TaskOutcome::from(source),
            })?
    }
}

pub(crate) async fn probe_provider_set(
    path: &Path,
    concurrency: NonZeroUsize,
    timings: Option<&mut CheckTimings>,
) -> Result<(), ProviderManagerError> {
    let registry = RegistryClient::with_operator_ca(Vec::new()).await?;
    registry.probe_set(path, concurrency, timings).await
}

fn export_skills(
    sources: &[LockedProviderSource],
    out: &Path,
) -> Result<Vec<ProviderSkillStatus>, ProviderManagerError> {
    match fs::symlink_metadata(out) {
        Ok(metadata) if !metadata.is_dir() => {
            return Err(ProviderManagerError::SkillOutputNotDirectory { path: out.into() });
        }
        Ok(_) => {
            if fs::read_dir(out)
                .map_err(|source| ProviderManagerError::io_at("read skill output", out, source))?
                .next()
                .transpose()
                .map_err(|source| {
                    ProviderManagerError::io_at("read skill output entry", out, source)
                })?
                .is_some()
            {
                return Err(ProviderManagerError::SkillOutputNotEmpty { path: out.into() });
            }
        }
        Err(source) if source.kind() == io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(ProviderManagerError::io_at(
                "inspect skill output",
                out,
                source,
            ));
        }
    }
    let mut skills = BTreeMap::<
        dekopon_core::SkillId,
        (ProviderId, Vec<dekopon_broker_host::skills::SkillFile>),
    >::new();
    for source in sources {
        let bytes = source.read().map_err(ProviderManagerError::Host)?;
        let files = dekopon_broker_host::skills::read(source.provider_id(), &bytes)
            .map_err(|source| ProviderManagerError::SkillRead { source })?;
        for file in files {
            let entry = skills
                .entry(file.skill.clone())
                .or_insert_with(|| (source.provider_id().clone(), Vec::new()));
            if &entry.0 != source.provider_id() {
                return Err(ProviderManagerError::DuplicateSkill {
                    skill: file.skill.to_string(),
                });
            }
            entry.1.push(file);
        }
    }
    let reports = skills
        .iter()
        .map(|(skill, (provider, files))| {
            let mut hash = Sha256::new();
            let mut bytes = 0;
            for file in files {
                let relative = file.path.as_str();
                hash.update((relative.len() as u64).to_be_bytes());
                hash.update(relative.as_bytes());
                hash.update((file.bytes.len() as u64).to_be_bytes());
                hash.update(&file.bytes);
                bytes += file.bytes.len();
            }
            ProviderSkillStatus {
                provider: provider.clone(),
                skill: skill.clone(),
                files: files.len(),
                bytes,
                sha256: hex_digest(hash.finalize().as_slice()),
            }
        })
        .collect();
    create_skill_directory(out)?;
    for (_, files) in skills.values() {
        for file in files {
            let path = out.join(&file.path);
            let mut directory = out.to_path_buf();
            for segment in Path::new(&file.path)
                .parent()
                .into_iter()
                .flat_map(Path::components)
            {
                directory.push(segment);
                create_skill_directory(&directory)?;
            }
            let mut output = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o644)
                .open(&path)
                .map_err(|source| {
                    ProviderManagerError::io_at("create skill file", &path, source)
                })?;
            output
                .set_permissions(fs::Permissions::from_mode(0o644))
                .map_err(|source| {
                    ProviderManagerError::io_at("set skill file mode", &path, source)
                })?;
            output
                .write_all(&file.bytes)
                .map_err(|source| ProviderManagerError::io_at("write skill file", &path, source))?;
        }
    }
    Ok(reports)
}

fn create_skill_directory(path: &Path) -> Result<(), ProviderManagerError> {
    fs::create_dir_all(path)
        .map_err(|source| ProviderManagerError::io_at("create skill directory", path, source))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o755))
        .map_err(|source| ProviderManagerError::io_at("set skill directory mode", path, source))
}

pub(crate) async fn load_locked_sources(
    lock_path: &Path,
    store_path: &Path,
    expected_uid: u32,
) -> Result<Vec<LockedProviderSource>, ProviderManagerError> {
    load_locked_digest(lock_path, store_path, expected_uid)
        .await
        .map(|(sources, _)| sources)
}

pub(crate) async fn load_locked_digest(
    lock_path: &Path,
    store_path: &Path,
    expected_uid: u32,
) -> Result<(Vec<LockedProviderSource>, String), ProviderManagerError> {
    let bytes = read_secure_file(lock_path, expected_uid, HARD_MAX_PROVIDER_STATE_BYTES).await?;
    let lock = decode_lock(lock_path, &bytes)?;
    let store = ProviderStore::open(store_path, expected_uid, false)?;
    let sources = lock.sources(&store)?;
    for source in &sources {
        socket::validate_owned_file(source.path(), expected_uid)
            .map_err(|error| ProviderManagerError::file_security(source.path(), error))?;
    }
    Ok((sources, prefixed_sha256(&bytes)))
}

pub(crate) async fn lock_digest(
    lock_path: &Path,
    expected_uid: u32,
) -> Result<String, ProviderManagerError> {
    read_secure_file(lock_path, expected_uid, HARD_MAX_PROVIDER_STATE_BYTES)
        .await
        .map(|bytes| prefixed_sha256(&bytes))
}

#[derive(Clone)]
struct CandidateProvider {
    source: String,
    resolved_version: Option<Version>,
    manifest_digest: String,
    component_digest: String,
    component_bytes: u64,
    expected_provider_id: Option<ProviderId>,
}

impl CandidateProvider {
    fn from_locked(locked: &LockedProvider) -> Self {
        Self {
            source: locked.source.clone(),
            resolved_version: locked.resolved_version.clone(),
            manifest_digest: locked.manifest_digest.clone(),
            component_digest: locked.component_digest.clone(),
            component_bytes: locked.component_bytes,
            expected_provider_id: Some(locked.provider_id.clone()),
        }
    }

    fn from_resolved(resolved: ResolvedProvider) -> Self {
        Self {
            source: resolved.source,
            resolved_version: resolved.resolved_version,
            manifest_digest: resolved.manifest_digest,
            component_digest: resolved.layer.digest,
            component_bytes: resolved.layer.size,
            expected_provider_id: None,
        }
    }
}

async fn validate_candidates(
    mut candidates: Vec<CandidateProvider>,
    store: &ProviderStore,
) -> Result<(ProviderLock, dekopon_broker_host::CompiledCacheCounts), ProviderManagerError> {
    candidates.sort_by(|left, right| left.source.cmp(&right.source));
    let paths = candidates
        .iter()
        .map(|candidate| store.blob_path(&candidate.component_digest))
        .collect::<Result<Vec<_>, _>>()?;
    let registry = BrokerProviderRegistry::load_with_options(
        paths,
        BrokerHostLimits::default(),
        None,
        &store.cache_options(),
    )
    .await
    .map_err(ProviderManagerError::Host)?;
    let mut metadata = registry
        .loaded_provider_metadata()
        .map(|metadata| (metadata.source.clone(), metadata))
        .collect::<BTreeMap<_, _>>();

    let mut providers = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let path = store.blob_path(&candidate.component_digest)?;
        let loaded = metadata.remove(&path).ok_or_else(|| {
            ProviderManagerError::lock_detail(
                "validated provider set omitted a component",
                path.display().to_string(),
            )
        })?;
        if loaded.artifact_bytes != candidate.component_bytes {
            return Err(ProviderManagerError::digest_mismatch(
                BLOB_SIZE_MISMATCH,
                candidate.component_bytes.to_string(),
                loaded.artifact_bytes.to_string(),
            ));
        }
        let expected_digest = digest_hex(&candidate.component_digest)?;
        if loaded.artifact_sha256 != expected_digest {
            return Err(ProviderManagerError::digest_mismatch(
                BLOB_DIGEST_MISMATCH,
                candidate.component_digest,
                format!("sha256:{}", loaded.artifact_sha256),
            ));
        }
        if let Some(expected) = candidate.expected_provider_id
            && loaded.manifest.id != expected
        {
            return Err(ProviderManagerError::lock_detail(
                "locked provider identity does not match the component description",
                format!(
                    "{}: locked {expected}, described {}",
                    candidate.source, loaded.manifest.id
                ),
            ));
        }
        providers.push(LockedProvider {
            source: candidate.source,
            resolved_version: candidate.resolved_version,
            manifest_digest: candidate.manifest_digest,
            component_digest: candidate.component_digest,
            component_bytes: candidate.component_bytes,
            provider_id: loaded.manifest.id.clone(),
            access: Some(loaded.into()),
        });
    }
    providers.sort_by(|left, right| left.source.cmp(&right.source));
    let lock = ProviderLock {
        api_version: ProviderLockApiVersion::V1Alpha1,
        providers,
    };
    validate_lock_shape(&lock)?;
    Ok((lock, registry.compiled_cache_counts()))
}

async fn compare_access(
    previous: ProviderLock,
    next: &ProviderLock,
    encoded: &[u8],
    store: &ProviderStore,
) -> Result<AccessComparison, ProviderManagerError> {
    let before = encode_lock(&previous)?;
    let changes = access_changes(previous, next, store).await?;
    if changes.is_empty() {
        return Ok(AccessComparison::Unchanged);
    }
    let digest = Sha256::new()
        .chain_update(Sha256::digest(before))
        .chain_update(encoded)
        .finalize();
    Ok(AccessComparison::Changed {
        changes,
        approval: format!("sha256:{}", hex_digest(&digest)),
    })
}

async fn access_changes(
    mut previous: ProviderLock,
    next: &ProviderLock,
    store: &ProviderStore,
) -> Result<Vec<String>, ProviderManagerError> {
    let mut baseline = BTreeMap::new();
    let mut repositories = BTreeMap::new();
    for provider in &mut previous.providers {
        repositories.insert(
            ParsedSource::parse(&provider.source)?.repository_key(),
            provider.provider_id.clone(),
        );
        if let Some(access) = provider.access.take() {
            baseline.insert(provider.provider_id.clone(), access);
        }
    }
    // Older locks pin the evidence in the installed component alone.
    previous
        .providers
        .retain(|provider| !baseline.contains_key(&provider.provider_id));
    if !previous.providers.is_empty() {
        for loaded in validate_lock(&previous, store, store.cache_options()).await? {
            baseline.insert(loaded.manifest.id.clone(), loaded.into());
        }
    }
    let effects = baseline
        .values()
        .flat_map(|access| &access.effects)
        .map(|(id, effect)| (id, *effect))
        .collect::<BTreeMap<_, _>>();
    let mut changes = Vec::new();
    for provider in &next.providers {
        let id = &provider.provider_id;
        let access = provider.access.as_ref().ok_or_else(|| {
            ProviderManagerError::lock("validated provider lacks access metadata")
        })?;
        let repository = ParsedSource::parse(&provider.source)?.repository_key();
        if let Some(old) = baseline.get(id).or_else(|| {
            repositories
                .get(&repository)
                .and_then(|prior| baseline.get(prior))
        }) {
            for name in access.imports.difference(&old.imports) {
                changes.push(format!("{id} adds host import {name}"));
            }
        }
        for (capability, effect) in &access.effects {
            if *effect == EffectKind::ReadOnly
                && let Some(old) = effects.get(capability)
                && *old != EffectKind::ReadOnly
            {
                changes.push(format!("{id} changes {capability} from {old} to read-only"));
            }
        }
    }
    Ok(changes)
}

async fn validate_lock(
    lock: &ProviderLock,
    store: &ProviderStore,
    options: BrokerHostOptions,
) -> Result<Vec<LoadedProviderMetadata>, ProviderManagerError> {
    let uid = socket::current_uid();
    for provider in &lock.providers {
        let path = store.blob_path(&provider.component_digest)?;
        verify_blob(&path, provider, uid).await?;
    }
    let registry = BrokerProviderRegistry::load_locked_with_options(
        lock.sources(store)?,
        BrokerHostLimits::default(),
        None,
        &options,
    )
    .await
    .map_err(ProviderManagerError::Host)?;
    Ok(registry.loaded_provider_metadata().collect())
}

fn require_desired_lock_match(
    desired: &ProviderSet,
    lock: &ProviderLock,
) -> Result<(), ProviderManagerError> {
    let desired = desired
        .providers
        .iter()
        .map(|provider| provider.source.as_str())
        .collect::<BTreeSet<_>>();
    let locked = lock
        .providers
        .iter()
        .map(|provider| provider.source.as_str())
        .collect::<BTreeSet<_>>();
    if desired != locked {
        return Err(ProviderManagerError::lock(
            "provider set changed relative to the lock; rerun without --locked to resolve it",
        ));
    }
    Ok(())
}

async fn load_provider_set(
    path: &Path,
    expected_uid: u32,
) -> Result<ProviderSet, ProviderManagerError> {
    let bytes = read_secure_file(path, expected_uid, HARD_MAX_PROVIDER_STATE_BYTES).await?;
    let mut set = ProviderManagerError::decode_yaml::<ProviderSet>(
        path,
        &bytes,
        "provider set is not strict valid YAML",
    )?;
    if set.providers.is_empty() {
        return Err(ProviderManagerError::config(
            "provider set must contain at least one provider",
        ));
    }
    if set.providers.len() > HARD_MAX_PROVIDERS {
        return Err(ProviderManagerError::config_detail(
            "provider set has too many providers",
            format!("maximum is {HARD_MAX_PROVIDERS}"),
        ));
    }
    let mut repositories = BTreeSet::new();
    let mut sources = BTreeSet::new();
    let mut conflicts = BTreeSet::new();
    for provider in &mut set.providers {
        let parsed = ParsedSource::parse(&provider.source)?;
        let repository = parsed.repository_key();
        if !repositories.insert(repository.clone()) {
            conflicts.insert(format!("duplicate repository {repository}"));
        }
        provider.source = parsed.canonical;
        if !sources.insert(provider.source.clone()) {
            conflicts.insert(format!("duplicate source {}", provider.source));
        }
    }
    if !conflicts.is_empty() {
        return Err(ProviderManagerError::StateConflicts {
            problems: conflicts.into_iter().collect(),
        });
    }
    Ok(set)
}

async fn load_optional_lock(
    path: &Path,
    expected_uid: u32,
) -> Result<Option<ProviderLock>, ProviderManagerError> {
    match read_secure_file(path, expected_uid, HARD_MAX_PROVIDER_STATE_BYTES).await {
        Ok(bytes) => decode_lock(path, &bytes).map(Some),
        Err(ProviderManagerError::Io { reason, source, .. })
            if reason == READ_PROVIDER_STATE && source.kind() == io::ErrorKind::NotFound =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(crate) async fn load_lock(
    path: &Path,
    expected_uid: u32,
) -> Result<ProviderLock, ProviderManagerError> {
    let bytes = read_secure_file(path, expected_uid, HARD_MAX_PROVIDER_STATE_BYTES).await?;
    decode_lock(path, &bytes)
}

fn decode_lock(path: &Path, bytes: &[u8]) -> Result<ProviderLock, ProviderManagerError> {
    let mut lock = ProviderManagerError::decode_yaml::<ProviderLock>(
        path,
        bytes,
        "provider lock is not strict valid YAML",
    )?;
    lock.providers
        .sort_by(|left, right| left.source.cmp(&right.source));
    validate_lock_shape(&lock)?;
    Ok(lock)
}

fn validate_lock_shape(lock: &ProviderLock) -> Result<(), ProviderManagerError> {
    if lock.providers.is_empty() {
        return Err(ProviderManagerError::config(
            "provider set must contain at least one provider",
        ));
    }
    if lock.providers.len() > HARD_MAX_PROVIDERS {
        return Err(ProviderManagerError::config_detail(
            "provider set has too many providers",
            format!("maximum is {HARD_MAX_PROVIDERS}"),
        ));
    }
    let mut sources = BTreeSet::new();
    let mut repositories = BTreeSet::new();
    let mut provider_ids = BTreeSet::new();
    let mut conflicts = BTreeSet::new();
    for provider in &lock.providers {
        let parsed = ParsedSource::parse(&provider.source)?;
        if parsed.canonical != provider.source {
            return Err(ProviderManagerError::lock_detail(
                "provider lock source is not canonical",
                format!("{}; expected {}", provider.source, parsed.canonical),
            ));
        }
        if !sources.insert(provider.source.clone()) {
            conflicts.insert(format!("duplicate source {}", provider.source));
        }
        let repository = parsed.repository_key();
        if !repositories.insert(repository.clone()) {
            conflicts.insert(format!("duplicate repository {repository}"));
        }
        if !provider_ids.insert(provider.provider_id.clone()) {
            conflicts.insert(format!("duplicate provider ID {}", provider.provider_id));
        }
        validate_digest(&provider.manifest_digest)?;
        validate_digest(&provider.component_digest)?;
        if let Some(expected) = parsed.reference.digest()
            && provider.manifest_digest != expected
        {
            return Err(ProviderManagerError::digest_mismatch(
                MANIFEST_DIGEST_MISMATCH,
                expected,
                provider.manifest_digest.clone(),
            ));
        }
        let resolved_version = parsed
            .reference
            .tag()
            .and_then(|tag| tag.parse::<Version>().ok());
        if provider.resolved_version != resolved_version {
            return Err(ProviderManagerError::lock_detail(
                RESOLVED_VERSION_MISMATCH,
                format!(
                    "{}; exact tag implies {resolved_version:?}, lock records {:?}",
                    provider.source, provider.resolved_version
                ),
            ));
        }
        if provider.component_bytes == 0
            || provider.component_bytes > HARD_MAX_PROVIDER_COMPONENT_BYTES
        {
            return Err(ProviderManagerError::config_detail(
                COMPONENT_SIZE,
                format!(
                    "provider component is {} bytes; maximum is {HARD_MAX_PROVIDER_COMPONENT_BYTES}",
                    provider.component_bytes
                ),
            ));
        }
    }
    if !conflicts.is_empty() {
        return Err(ProviderManagerError::StateConflicts {
            problems: conflicts.into_iter().collect(),
        });
    }
    Ok(())
}

fn encode_lock(lock: &ProviderLock) -> Result<Vec<u8>, ProviderManagerError> {
    let mut lock = lock.clone();
    lock.providers
        .sort_by(|left, right| left.source.cmp(&right.source));
    validate_lock_shape(&lock)?;
    let mut bytes = serde_yaml::to_string(&lock)
        .map_err(|source| {
            ProviderManagerError::config_decode("could not encode provider lock", source)
        })?
        .into_bytes();
    if !bytes.ends_with(b"\n") {
        bytes.push(b'\n');
    }
    if bytes.len() > HARD_MAX_PROVIDER_STATE_BYTES {
        return Err(ProviderManagerError::config_detail(
            STATE_TOO_LARGE,
            format!(
                "provider state is {} bytes; maximum is {HARD_MAX_PROVIDER_STATE_BYTES}",
                bytes.len()
            ),
        ));
    }
    Ok(bytes)
}

#[derive(Clone)]
struct OciReference {
    registry: String,
    repository: String,
    tag: Option<String>,
    digest: Option<String>,
}

impl OciReference {
    fn parse(source: &str) -> Result<Self, ProviderManagerError> {
        if source.is_empty() || source.len() > 512 || source.contains("://") {
            return Err(ProviderManagerError::config_detail(
                "expected a bounded OCI reference rather than a URL",
                source,
            ));
        }
        let (name, tag, digest) = if let Some((name, digest)) = source.rsplit_once('@') {
            if name.contains('@') || digest.is_empty() {
                return Err(ProviderManagerError::config_detail(
                    "invalid manifest-digest selector",
                    source,
                ));
            }
            validate_digest(digest)?;
            (name, None, Some(digest.to_owned()))
        } else {
            let slash = source
                .rfind('/')
                .ok_or_else(|| ProviderManagerError::config_detail(UNQUALIFIED_SOURCE, source))?;
            let colon = source[slash + 1..]
                .rfind(':')
                .map(|relative| slash + 1 + relative)
                .ok_or_else(|| ProviderManagerError::config_detail(MISSING_SELECTOR, source))?;
            let tag = &source[colon + 1..];
            validate_tag(tag, source)?;
            (&source[..colon], Some(tag.to_owned()), None)
        };
        let (registry, repository) = name
            .split_once('/')
            .ok_or_else(|| ProviderManagerError::config_detail(UNQUALIFIED_SOURCE, source))?;
        validate_registry(registry, source)?;
        validate_repository(repository, source)?;
        Ok(Self {
            registry: registry.to_owned(),
            repository: repository.to_owned(),
            tag,
            digest,
        })
    }

    fn registry(&self) -> &str {
        &self.registry
    }

    fn repository(&self) -> &str {
        &self.repository
    }

    fn tag(&self) -> Option<&str> {
        self.tag.as_deref()
    }

    fn digest(&self) -> Option<&str> {
        self.digest.as_deref()
    }

    fn canonical(&self) -> String {
        let mut canonical = format!("{}/{}", self.registry, self.repository);
        if let Some(tag) = &self.tag {
            canonical.push(':');
            canonical.push_str(tag);
        }
        if let Some(digest) = &self.digest {
            canonical.push('@');
            canonical.push_str(digest);
        }
        canonical
    }
}

fn validate_registry(registry: &str, source: &str) -> Result<(), ProviderManagerError> {
    if registry.is_empty()
        || registry.bytes().any(|byte| {
            !(byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'.' | b'-' | b':'))
        })
        || registry.matches(':').count() > 1
    {
        return Err(ProviderManagerError::config_detail(
            "registry authority is not canonical lowercase host[:port]",
            source,
        ));
    }
    let (host, port) = registry
        .rsplit_once(':')
        .map_or((registry, None), |(host, port)| (host, Some(port)));
    if host.is_empty()
        || host.starts_with('.')
        || host.starts_with('-')
        || host.ends_with('.')
        || host.ends_with('-')
        || host
            .split('.')
            .any(|segment| segment.is_empty() || segment.starts_with('-') || segment.ends_with('-'))
        || port.is_some_and(|port| port.parse::<u16>().is_err())
        || !(host == "localhost" || host.contains('.') || port.is_some())
    {
        return Err(ProviderManagerError::config_detail(
            UNQUALIFIED_SOURCE,
            source,
        ));
    }
    Ok(())
}

fn validate_repository(repository: &str, source: &str) -> Result<(), ProviderManagerError> {
    if repository.is_empty()
        || repository.len() > 255
        || repository.split('/').any(|segment| {
            segment.is_empty()
                || !segment.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'.' | b'_' | b'-')
                })
                || !segment
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                || !segment
                    .as_bytes()
                    .last()
                    .is_some_and(u8::is_ascii_alphanumeric)
        })
    {
        return Err(ProviderManagerError::config_detail(
            "repository is not a canonical lowercase OCI name",
            source,
        ));
    }
    Ok(())
}

fn validate_tag(tag: &str, source: &str) -> Result<(), ProviderManagerError> {
    if tag.is_empty()
        || tag.len() > 128
        || !tag
            .as_bytes()
            .first()
            .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
        || !tag
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
    {
        return Err(ProviderManagerError::config_detail(
            "tag is not a canonical OCI tag",
            source,
        ));
    }
    Ok(())
}

struct ParsedSource {
    reference: OciReference,
    canonical: String,
}

impl ParsedSource {
    fn parse(source: &str) -> Result<Self, ProviderManagerError> {
        let reference = OciReference::parse(source)?;
        let canonical = reference.canonical();
        Ok(Self {
            reference,
            canonical,
        })
    }

    fn repository_key(&self) -> String {
        format!(
            "{}/{}",
            self.reference.registry(),
            self.reference.repository()
        )
    }
}

#[derive(Clone)]
struct ResolvedProvider {
    source: String,
    resolved_version: Option<Version>,
    manifest_digest: String,
    layer: LayerDescriptor,
}

#[derive(Clone)]
struct LayerDescriptor {
    digest: String,
    size: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct OciProviderManifest {
    schema_version: u8,
    media_type: String,
    artifact_type: String,
    config: OciDescriptor,
    layers: Vec<OciDescriptor>,
    #[serde(default)]
    subject: Option<OciDescriptor>,
    #[serde(default, rename = "annotations")]
    _annotations: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct OciDescriptor {
    media_type: String,
    digest: String,
    size: i64,
    #[serde(default)]
    urls: Option<Vec<String>>,
    #[serde(default, rename = "annotations")]
    _annotations: Option<BTreeMap<String, String>>,
    #[serde(default)]
    artifact_type: Option<String>,
    #[serde(default)]
    data: Option<String>,
}

#[derive(Debug)]
struct RegistryCaBundle(Vec<reqwest::Certificate>);

impl RegistryCaBundle {
    const MAX_BYTES: usize = 65_536;
}

async fn load_registry_ca_bundle(
    value: Option<&std::ffi::OsStr>,
    expected_uid: u32,
) -> Result<Option<RegistryCaBundle>, ProviderManagerError> {
    let Some(value) = value.filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    let path = Path::new(value);
    let refusal = |cause| ProviderManagerError::RegistryCaBundle {
        path: path.to_owned(),
        cause,
    };
    let pem = read_secure_file(path, expected_uid, RegistryCaBundle::MAX_BYTES)
        .await
        .map_err(|source| refusal(RegistryCaBundleCause::File(Box::new(source))))?;
    #[expect(
        clippy::map_err_ignore,
        reason = "reqwest's parser error is only the fixed text \"invalid certificate encoding\""
    )]
    let certificates = reqwest::Certificate::from_pem_bundle(&pem)
        .map_err(|_| refusal(RegistryCaBundleCause::NoPemCertificate))?;
    if certificates.is_empty() {
        return Err(refusal(RegistryCaBundleCause::NoPemCertificate));
    }
    Ok(Some(RegistryCaBundle(certificates)))
}

struct RegistryClient {
    client: reqwest::Client,
    plaintext: BTreeSet<String>,
    tokens: Arc<dekopon_concurrency::Mutex<BTreeMap<String, RegistryToken>>>,
}

#[derive(Clone)]
struct RegistryToken(String);

impl RegistryClient {
    async fn with_operator_ca(plaintext: Vec<String>) -> Result<Self, ProviderManagerError> {
        let bundle = load_registry_ca_bundle(
            std::env::var_os(REGISTRY_CA_BUNDLE_ENV).as_deref(),
            socket::current_uid(),
        )
        .await?;
        Self::new(plaintext, bundle)
    }

    async fn probe_set(
        &self,
        path: &Path,
        concurrency: NonZeroUsize,
        timings: Option<&mut CheckTimings>,
    ) -> Result<(), ProviderManagerError> {
        let desired = load_provider_set(path, socket::current_uid()).await?;
        let count = desired.providers.len();
        let started = std::time::Instant::now();
        let mut failures = stream::iter(desired.providers.into_iter().enumerate())
            .map(|(index, provider)| async move {
                self.probe(&provider.source)
                    .await
                    .err()
                    .map(|error| (index, (provider.source, error.for_probe())))
            })
            .buffer_unordered(concurrency.get())
            .filter_map(std::future::ready)
            .collect::<Vec<_>>()
            .await;
        if let Some(timings) = timings {
            let concurrency = concurrency.get().min(count);
            timings.download_concurrency = Some(concurrency);
            timings.probe = Some(CheckPhase::record(
                "relaxed_probe",
                started,
                count,
                None,
                failures.is_empty(),
                Some(concurrency),
            ));
        }
        if failures.is_empty() {
            return Ok(());
        }
        failures.sort_unstable_by_key(|(index, _)| *index);
        Err(ProviderManagerError::ProbeFailed {
            failures: failures.into_iter().map(|(_, failure)| failure).collect(),
        })
    }

    async fn probe(&self, source: &str) -> Result<(), ProviderManagerError> {
        let resolved = self.resolve(source).await?;
        let parsed = ParsedSource::parse(&resolved.source)?;
        let url = self.registry_url(
            &parsed.reference,
            &format!("blobs/{}", resolved.layer.digest),
        )?;
        let response = self
            .request_authorized(
                &parsed.reference,
                Method::HEAD,
                url,
                None,
                RegistryOperation::Blob,
            )
            .await?;
        if let Some(header) = response.headers().get(CONTENT_LENGTH) {
            let length = header
                .to_str()
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or_else(|| {
                    ProviderManagerError::registry("OCI blob Content-Length is invalid")
                })?;
            if length != resolved.layer.size {
                return Err(ProviderManagerError::digest_mismatch(
                    BLOB_SIZE_MISMATCH,
                    resolved.layer.size.to_string(),
                    length.to_string(),
                ));
            }
        }
        Ok(())
    }

    fn new(
        plaintext: Vec<String>,
        bundle: Option<RegistryCaBundle>,
    ) -> Result<Self, ProviderManagerError> {
        let mut allowed = BTreeSet::new();
        for registry in plaintext {
            if !is_literal_loopback_registry(&registry) {
                return Err(ProviderManagerError::config_detail(
                    "plaintext OCI registry must be a literal loopback authority",
                    registry,
                ));
            }
            allowed.insert(registry);
        }
        let mut builder = reqwest::Client::builder()
            .connect_timeout(REGISTRY_CONNECT_TIMEOUT)
            .no_proxy()
            .http1_only()
            .redirect(registry_redirect_policy(allowed.clone()))
            .user_agent(concat!("dekopon-brokerd/", env!("CARGO_PKG_VERSION")));
        if let Some(bundle) = bundle {
            for certificate in bundle.0 {
                builder = builder.add_root_certificate(certificate);
            }
        }
        let client = builder.build().map_err(|source| {
            ProviderManagerError::registry_source(
                "could not initialize bounded OCI registry client",
                source,
            )
        })?;
        Ok(Self {
            client,
            plaintext: allowed,
            tokens: Arc::new(dekopon_concurrency::Mutex::new(
                "registry.tokens",
                BTreeMap::new(),
            )),
        })
    }

    async fn resolve(&self, source: &str) -> Result<ResolvedProvider, ProviderManagerError> {
        let parsed = ParsedSource::parse(source)?;
        let selector = parsed
            .reference
            .digest()
            .or_else(|| parsed.reference.tag())
            .ok_or_else(|| ProviderManagerError::config_detail(MISSING_SELECTOR, source))?;
        let url = self.registry_url(&parsed.reference, &format!("manifests/{selector}"))?;
        let response = self
            .request_authorized(
                &parsed.reference,
                Method::GET,
                url,
                Some(OCI_MANIFEST_MEDIA_TYPE),
                RegistryOperation::Manifest,
            )
            .await?;
        let headers = response.headers().clone();
        let content_type = headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .map(str::trim);
        if content_type != Some(OCI_MANIFEST_MEDIA_TYPE) {
            return Err(ProviderManagerError::registry_detail(
                "OCI manifest response content type is not the image manifest media type",
                content_type.unwrap_or("missing"),
            ));
        }
        let bytes =
            bounded_response_bytes(response, HARD_MAX_PROVIDER_MANIFEST_BYTES, "manifest").await?;
        let manifest_digest = prefixed_sha256(&bytes);
        if let Some(expected) = parsed.reference.digest()
            && manifest_digest != expected
        {
            return Err(ProviderManagerError::digest_mismatch(
                MANIFEST_DIGEST_MISMATCH,
                expected,
                manifest_digest,
            ));
        }
        if let Some(header) = headers.get(DOCKER_CONTENT_DIGEST) {
            let header = header.to_str().map_err(|source| {
                ProviderManagerError::registry_source(
                    "OCI registry manifest digest header is invalid",
                    source,
                )
            })?;
            validate_digest(header)?;
            if header != manifest_digest {
                return Err(ProviderManagerError::digest_mismatch(
                    MANIFEST_DIGEST_MISMATCH,
                    header,
                    manifest_digest,
                ));
            }
        }
        let manifest = serde_json::from_slice::<OciProviderManifest>(&bytes).map_err(|source| {
            ProviderManagerError::registry_source(
                "OCI provider manifest is not strict valid JSON",
                source,
            )
        })?;
        let layer = validate_manifest(&manifest)?;
        let resolved_version = parsed
            .reference
            .tag()
            .and_then(|tag| tag.parse::<Version>().ok());
        Ok(ResolvedProvider {
            source: parsed.canonical,
            resolved_version,
            manifest_digest,
            layer,
        })
    }

    async fn download_blob(
        &self,
        source: &str,
        descriptor: &LayerDescriptor,
        output: &mut tokio::fs::File,
    ) -> Result<(), ProviderManagerError> {
        if descriptor.size == 0 || descriptor.size > HARD_MAX_PROVIDER_COMPONENT_BYTES {
            return Err(ProviderManagerError::registry_detail(
                COMPONENT_SIZE,
                format!(
                    "provider component is {} bytes; maximum is {HARD_MAX_PROVIDER_COMPONENT_BYTES}",
                    descriptor.size
                ),
            ));
        }
        let parsed = ParsedSource::parse(source)?;
        let url = self.registry_url(&parsed.reference, &format!("blobs/{}", descriptor.digest))?;
        let response = self
            .request_authorized(
                &parsed.reference,
                Method::GET,
                url,
                None,
                RegistryOperation::Blob,
            )
            .await?;
        if let Some(length) = response.content_length()
            && length != descriptor.size
        {
            return Err(ProviderManagerError::digest_mismatch(
                BLOB_SIZE_MISMATCH,
                descriptor.size.to_string(),
                length.to_string(),
            ));
        }
        let mut stream = response.bytes_stream();
        let mut digest = Sha256::new();
        let mut length = 0_u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|source| {
                ProviderManagerError::registry_transport(
                    REGISTRY_STREAM_FAILED,
                    "blob",
                    source.without_url(),
                )
            })?;
            length = length.checked_add(chunk.len() as u64).ok_or_else(|| {
                ProviderManagerError::registry_detail(
                    COMPONENT_SIZE,
                    format!("provider component exceeds {HARD_MAX_PROVIDER_COMPONENT_BYTES} bytes"),
                )
            })?;
            if length > descriptor.size || length > HARD_MAX_PROVIDER_COMPONENT_BYTES {
                return Err(ProviderManagerError::digest_mismatch(
                    BLOB_SIZE_MISMATCH,
                    descriptor.size.to_string(),
                    length.to_string(),
                ));
            }
            digest.update(&chunk);
            output.write_all(&chunk).await.map_err(|source| {
                ProviderManagerError::io("could not write provider blob", source)
            })?;
        }
        if length != descriptor.size {
            return Err(ProviderManagerError::digest_mismatch(
                BLOB_SIZE_MISMATCH,
                descriptor.size.to_string(),
                length.to_string(),
            ));
        }
        let actual = format!("sha256:{}", hex_digest(digest.finalize().as_slice()));
        if actual != descriptor.digest {
            return Err(ProviderManagerError::digest_mismatch(
                BLOB_DIGEST_MISMATCH,
                descriptor.digest.clone(),
                actual,
            ));
        }
        Ok(())
    }

    fn registry_url(
        &self,
        reference: &OciReference,
        suffix: &str,
    ) -> Result<Url, ProviderManagerError> {
        let registry = reference.registry();
        let scheme = if self.plaintext.contains(registry) {
            "http"
        } else {
            "https"
        };
        Url::parse(&format!(
            "{scheme}://{registry}/v2/{}/{suffix}",
            reference.repository()
        ))
        .map_err(|source| {
            ProviderManagerError::registry_source("could not construct OCI registry URL", source)
        })
    }

    async fn request_authorized(
        &self,
        reference: &OciReference,
        method: Method,
        url: Url,
        accept: Option<&str>,
        operation: RegistryOperation,
    ) -> Result<reqwest::Response, ProviderManagerError> {
        let key = format!("{}/{}", reference.registry(), reference.repository());
        let cached = self.tokens.lock().get(&key).cloned();
        let mut authentication = if cached.is_some() {
            RegistryAuthentication::Bearer
        } else {
            RegistryAuthentication::Anonymous
        };
        let mut response = self
            .send_request(
                method.clone(),
                url.clone(),
                accept,
                cached.as_ref(),
                operation,
            )
            .await?;
        if response.status() == StatusCode::UNAUTHORIZED {
            let challenge = Self::bearer_challenge(response.headers()).map_err(|error| {
                ProviderManagerError::RegistryStatus {
                    status: StatusCode::UNAUTHORIZED,
                    operation,
                    authentication,
                    source: Some(Box::new(error)),
                }
            })?;
            // Registry response text is untrusted and must never reach the surfaced error or
            // ordinary logs.
            bounded_response_bytes(response, HARD_MAX_REGISTRY_ERROR_BYTES, operation.label())
                .await?;
            let token = self.fetch_token(reference, &challenge).await?;
            self.tokens.lock().insert(key, token.clone());
            authentication = RegistryAuthentication::Bearer;
            response = self
                .send_request(method, url, accept, Some(&token), operation)
                .await?;
        }
        Self::require_success(response, operation, authentication).await
    }

    fn bearer_challenge(
        headers: &reqwest::header::HeaderMap,
    ) -> Result<String, ProviderManagerError> {
        headers
            .get(WWW_AUTHENTICATE)
            .ok_or_else(|| ProviderManagerError::registry(MISSING_CHALLENGE))?
            .to_str()
            .map(str::to_owned)
            .map_err(|source| {
                ProviderManagerError::registry_source(
                    "OCI registry authentication challenge header is invalid",
                    source,
                )
            })
    }

    async fn require_success(
        response: reqwest::Response,
        operation: RegistryOperation,
        authentication: RegistryAuthentication,
    ) -> Result<reqwest::Response, ProviderManagerError> {
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let source =
            bounded_response_bytes(response, HARD_MAX_REGISTRY_ERROR_BYTES, operation.label())
                .await
                .err()
                .map(Box::new);
        Err(ProviderManagerError::RegistryStatus {
            status,
            operation,
            authentication,
            source,
        })
    }

    async fn send_request(
        &self,
        method: Method,
        url: Url,
        accept: Option<&str>,
        token: Option<&RegistryToken>,
        operation: RegistryOperation,
    ) -> Result<reqwest::Response, ProviderManagerError> {
        let mut request = self
            .client
            .request(method, url)
            .timeout(REGISTRY_OPERATION_TIMEOUT);
        if let Some(accept) = accept {
            request = request.header(ACCEPT, accept);
        }
        if let Some(token) = token {
            let value = HeaderValue::from_str(&format!("Bearer {}", token.0))
                .map_err(|source| {
                    ProviderManagerError::registry_source(
                        "OCI registry returned a token that cannot form an HTTP authorization header",
                        source,
                    )
                })?;
            request = request.header(AUTHORIZATION, value);
        }
        request.send().await.map_err(|source| {
            ProviderManagerError::registry_transport(
                REGISTRY_REQUEST_FAILED,
                operation.label(),
                source.without_url(),
            )
        })
    }

    async fn fetch_token(
        &self,
        reference: &OciReference,
        challenge: &str,
    ) -> Result<RegistryToken, ProviderManagerError> {
        let challenge = parse_bearer_challenge(challenge)?;
        let mut realm = Url::parse(&challenge.realm).map_err(|source| {
            ProviderManagerError::registry_source(
                "OCI registry token realm is not a valid URL",
                source,
            )
        })?;
        if realm.scheme() != "https" {
            let authority = url_authority(&realm)?;
            if realm.scheme() != "http" || !self.plaintext.contains(&authority) {
                return Err(ProviderManagerError::registry(
                    "OCI registry token realm may not use plaintext HTTP",
                ));
            }
        }
        {
            let mut query = realm.query_pairs_mut();
            if let Some(service) = &challenge.service {
                query.append_pair("service", service);
            }
            query.append_pair(
                "scope",
                challenge
                    .scope
                    .as_deref()
                    .unwrap_or(&format!("repository:{}:pull", reference.repository())),
            );
        }
        let response = self
            .send_request(Method::GET, realm, None, None, RegistryOperation::Token)
            .await?;
        let response = Self::require_success(
            response,
            RegistryOperation::Token,
            RegistryAuthentication::Anonymous,
        )
        .await?;
        let bytes = bounded_response_bytes(response, HARD_MAX_TOKEN_BYTES, "token").await?;
        let document = serde_json::from_slice::<TokenDocument>(&bytes).map_err(|source| {
            ProviderManagerError::registry_source("OCI registry token response is invalid", source)
        })?;
        let token = match (document.token, document.access_token) {
            (Some(token), None) | (None, Some(token)) => token,
            (Some(token), Some(access)) if token == access => token,
            (Some(_), Some(_)) => {
                return Err(ProviderManagerError::registry(
                    "OCI registry token response supplied conflicting token fields",
                ));
            }
            (None, None) => {
                return Err(ProviderManagerError::registry(
                    "OCI registry token response omitted token",
                ));
            }
        };
        if token.is_empty() || token.len() > HARD_MAX_TOKEN_BYTES {
            return Err(ProviderManagerError::registry(
                "OCI registry token is blank or exceeds its hard byte ceiling",
            ));
        }
        Ok(RegistryToken(token))
    }
}

#[derive(Deserialize)]
struct TokenDocument {
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    access_token: Option<String>,
}

#[derive(Debug)]
struct BearerChallenge {
    realm: String,
    service: Option<String>,
    scope: Option<String>,
}

fn parse_bearer_challenge(value: &str) -> Result<BearerChallenge, ProviderManagerError> {
    for parsed in ChallengeParser::new(value) {
        let Ok(parsed) = parsed else {
            return Err(ProviderManagerError::registry(
                "OCI registry authentication challenge is invalid",
            ));
        };
        if !parsed.scheme.eq_ignore_ascii_case("Bearer") {
            continue;
        }
        let mut realm = None;
        let mut service = None;
        let mut scope = None;
        for (key, value) in parsed.params {
            match key.to_ascii_lowercase().as_str() {
                "realm" => realm = Some(value.to_unescaped()),
                "service" => service = Some(value.to_unescaped()),
                "scope" => scope = Some(value.to_unescaped()),
                _ => {}
            }
        }
        return Ok(BearerChallenge {
            realm: realm.ok_or_else(|| {
                ProviderManagerError::registry("OCI registry Bearer challenge omitted realm")
            })?,
            service,
            scope,
        });
    }
    Err(ProviderManagerError::registry(MISSING_CHALLENGE))
}

fn validate_manifest(
    manifest: &OciProviderManifest,
) -> Result<LayerDescriptor, ProviderManagerError> {
    if manifest.schema_version != 2 || manifest.media_type != OCI_MANIFEST_MEDIA_TYPE {
        return Err(ProviderManagerError::registry_detail(
            "OCI provider manifest is not one OCI v1 image manifest",
            format!(
                "schema {}, media type {}",
                manifest.schema_version, manifest.media_type
            ),
        ));
    }
    if manifest.artifact_type != PROVIDER_ARTIFACT_TYPE {
        return Err(ProviderManagerError::registry_detail(
            "OCI artifact type is not the Dekopon provider type",
            manifest.artifact_type.clone(),
        ));
    }
    if manifest.subject.is_some() {
        return Err(ProviderManagerError::registry(
            "OCI provider manifest must not carry a subject",
        ));
    }
    validate_digest(&manifest.config.digest)?;
    if manifest.config.media_type != OCI_EMPTY_CONFIG_MEDIA_TYPE
        || manifest.config.digest != OCI_EMPTY_CONFIG_DIGEST
        || manifest.config.size != 2
        || manifest
            .config
            .data
            .as_deref()
            .is_some_and(|data| data != OCI_EMPTY_CONFIG_DATA)
        || manifest
            .config
            .urls
            .as_ref()
            .is_some_and(|urls| !urls.is_empty())
        || manifest.config.artifact_type.is_some()
    {
        return Err(ProviderManagerError::registry(
            "OCI provider config descriptor is invalid",
        ));
    }
    if manifest.layers.len() != 1 {
        return Err(ProviderManagerError::registry_detail(
            "OCI provider manifest must carry exactly one layer",
            format!("{} layers", manifest.layers.len()),
        ));
    }
    let layer = &manifest.layers[0];
    if layer.media_type != PROVIDER_LAYER_MEDIA_TYPE {
        return Err(ProviderManagerError::registry_detail(
            "OCI provider layer media type is not application/wasm",
            layer.media_type.clone(),
        ));
    }
    if layer.urls.as_ref().is_some_and(|urls| !urls.is_empty())
        || layer.artifact_type.is_some()
        || layer.data.is_some()
    {
        return Err(ProviderManagerError::registry(
            "OCI provider layer descriptor contains unsupported indirection",
        ));
    }
    validate_digest(&layer.digest)?;
    // Report the raw layer size on overflow instead of a hardcoded zero, so the value the registry
    // actually sent isn't hidden.
    let Ok(size) = u64::try_from(layer.size) else {
        return Err(ProviderManagerError::registry_detail(
            COMPONENT_SIZE,
            format!(
                "provider component is {} bytes; maximum is {HARD_MAX_PROVIDER_COMPONENT_BYTES}",
                layer.size
            ),
        ));
    };
    if size == 0 || size > HARD_MAX_PROVIDER_COMPONENT_BYTES {
        return Err(ProviderManagerError::registry_detail(
            COMPONENT_SIZE,
            format!(
                "provider component is {size} bytes; maximum is {HARD_MAX_PROVIDER_COMPONENT_BYTES}"
            ),
        ));
    }
    // OCI manifest annotations are accepted but never trusted for filenames, identity,
    // authorization, or I/O.
    Ok(LayerDescriptor {
        digest: layer.digest.clone(),
        size,
    })
}

struct ProviderStore {
    root: PathBuf,
    sha256: PathBuf,
    uid: u32,
    usage: dekopon_concurrency::Mutex<StoreUsage>,
    capacity_changed: tokio::sync::Notify,
}

#[derive(Default)]
struct StoreUsage {
    occupied: Option<(usize, u64)>,
    pending: usize,
}

struct BlobReservation<'a> {
    store: &'a ProviderStore,
    bytes: Option<u64>,
}

impl BlobReservation<'_> {
    fn published(mut self) {
        self.bytes = None;
    }
}

impl Drop for BlobReservation<'_> {
    fn drop(&mut self) {
        let mut usage = self.store.usage.lock();
        usage.pending -= 1;
        if let (Some((blobs, occupied)), Some(bytes)) = (&mut usage.occupied, self.bytes) {
            *blobs -= 1;
            *occupied -= bytes;
        }
        drop(usage);
        self.store.capacity_changed.notify_waiters();
    }
}

impl ProviderStore {
    fn open(path: &Path, expected_uid: u32, create: bool) -> Result<Self, ProviderManagerError> {
        let root = absolute(path)?;
        if create {
            ensure_private_directory(&root, expected_uid)?;
            ensure_private_directory(&root.join("blobs"), expected_uid)?;
            ensure_private_directory(&root.join("blobs/sha256"), expected_uid)?;
        }
        let root = fs::canonicalize(&root)
            .map_err(|source| ProviderManagerError::io_at(INSPECT_STORE_PATH, root, source))?;
        validate_directory(&root, expected_uid, true)?;
        let blobs = root.join("blobs");
        validate_directory(&blobs, expected_uid, true)?;
        let sha256 = blobs.join("sha256");
        validate_directory(&sha256, expected_uid, true)?;
        Ok(Self {
            root,
            sha256,
            uid: expected_uid,
            usage: dekopon_concurrency::Mutex::new("registry.usage", Default::default()),
            capacity_changed: tokio::sync::Notify::new(),
        })
    }

    fn lock(&self) -> Result<FileLockGuard, ProviderManagerError> {
        open_operation_lock(&self.root.join(".provider-manager.lock"), self.uid)
    }

    fn cache_options(&self) -> BrokerHostOptions {
        BrokerHostOptions {
            cwasm_dir: Some(self.root.join("cwasm")),
            compiled_cache_mode: CompiledCacheMode::Publisher,
            ..BrokerHostOptions::default()
        }
    }

    fn blob_path(&self, digest: &str) -> Result<PathBuf, ProviderManagerError> {
        Ok(self.sha256.join(format!("{}.wasm", digest_hex(digest)?)))
    }

    async fn install_resolved(
        &self,
        registry: &RegistryClient,
        resolved: &ResolvedProvider,
    ) -> Result<bool, ProviderManagerError> {
        self.install_blob(registry, &resolved.source, &resolved.layer)
            .await
    }

    async fn ensure_locked_blob(
        &self,
        registry: &RegistryClient,
        locked: &LockedProvider,
    ) -> Result<bool, ProviderManagerError> {
        let path = self.blob_path(&locked.component_digest)?;
        match verify_blob(&path, locked, self.uid).await {
            Ok(()) => return Ok(false),
            Err(ProviderManagerError::Io { reason, source, .. })
                if reason == READ_PROVIDER_STATE && source.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let descriptor = LayerDescriptor {
            digest: locked.component_digest.clone(),
            size: locked.component_bytes,
        };
        self.install_blob(registry, &locked.source, &descriptor)
            .await
    }

    async fn install_blob(
        &self,
        registry: &RegistryClient,
        source: &str,
        descriptor: &LayerDescriptor,
    ) -> Result<bool, ProviderManagerError> {
        let destination = self.blob_path(&descriptor.digest)?;
        let reservation = loop {
            let capacity_changed = self.capacity_changed.notified();
            if destination.exists() {
                verify_component_file(&destination, &descriptor.digest, descriptor.size, self.uid)
                    .await?;
                return Ok(false);
            }
            if let Some(reservation) = self.ensure_capacity(descriptor.size)? {
                break reservation;
            }
            dekopon_concurrency::wait("provider.store_capacity", capacity_changed).await;
        };
        let temporary = tempfile::Builder::new()
            .prefix(BLOB_TEMPORARY_PREFIX)
            .tempfile_in(&self.sha256)
            .map_err(|source| {
                ProviderManagerError::io_at(
                    "could not create provider blob temporary file",
                    &self.sha256,
                    source,
                )
            })?;
        let std_file = temporary.reopen().map_err(|source| {
            ProviderManagerError::io_at(
                "could not create provider blob temporary file",
                &self.sha256,
                source,
            )
        })?;
        let mut file = tokio::fs::File::from_std(std_file);
        let downloaded = registry.download_blob(source, descriptor, &mut file).await;
        let flushed = file.flush().await;
        downloaded?;
        flushed
            .map_err(|source| ProviderManagerError::io("could not write provider blob", source))?;
        file.sync_all().await.map_err(|source| {
            ProviderManagerError::io("could not synchronize provider blob", source)
        })?;
        drop(file);
        match replace_private_file_noclobber(&destination, temporary.into_temp_path()) {
            Ok(()) => reservation.published(),
            Err(error) if error.path == self.sha256 => {
                reservation.published();
                return Err(ProviderManagerError::io_at(
                    SYNC_PROVIDER_DIRECTORY,
                    error.path,
                    error.source,
                ));
            }
            Err(error) if error.source.kind() == io::ErrorKind::AlreadyExists => {
                drop(reservation);
                verify_component_file(&destination, &descriptor.digest, descriptor.size, self.uid)
                    .await?;
                return Ok(false);
            }
            Err(error) => {
                return Err(ProviderManagerError::io_at(
                    "could not atomically publish provider blob",
                    error.path,
                    error.source,
                ));
            }
        }
        socket::validate_owned_file(&destination, self.uid)
            .map_err(|error| ProviderManagerError::file_security(&destination, error))?;
        Ok(true)
    }

    fn ensure_capacity(
        &self,
        requested: u64,
    ) -> Result<Option<BlobReservation<'_>>, ProviderManagerError> {
        let mut usage = self.usage.lock();
        let (blobs, bytes) = match usage.occupied {
            Some(occupied) => occupied,
            None => self.scan_usage(requested)?,
        };
        usage.occupied = Some((blobs, bytes));
        if blobs >= HARD_MAX_PROVIDER_STORE_BLOBS
            || bytes
                .checked_add(requested)
                .is_none_or(|total| total > HARD_MAX_PROVIDER_STORE_BYTES)
        {
            if usage.pending > 0 {
                return Ok(None);
            }
            return Err(ProviderManagerError::StoreFull {
                blobs,
                bytes,
                requested,
                maximum_blobs: HARD_MAX_PROVIDER_STORE_BLOBS,
                maximum_bytes: HARD_MAX_PROVIDER_STORE_BYTES,
            });
        }
        usage.occupied = Some((blobs + 1, bytes + requested));
        usage.pending += 1;
        Ok(Some(BlobReservation {
            store: self,
            bytes: Some(requested),
        }))
    }

    fn remove_unreferenced(&self, lock: &ProviderLock, report: &mut ProviderSyncReport) {
        let locked = lock
            .providers
            .iter()
            .filter_map(|provider| digest_hex(&provider.component_digest).ok())
            .collect::<BTreeSet<_>>();
        let entries = match fs::read_dir(&self.sha256) {
            Ok(entries) => entries,
            Err(error) => {
                report.removal_failures += 1;
                warn_blob_not_removed(&self.sha256, &error);
                return;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    report.removal_failures += 1;
                    warn_blob_not_removed(&self.sha256, &error);
                    continue;
                }
            };
            let name = entry.file_name();
            let Some(hex) = name.to_str().and_then(|name| name.strip_suffix(".wasm")) else {
                continue;
            };
            if !is_sha256_hex(hex) || locked.contains(hex) {
                continue;
            }
            let path = entry.path();
            let removed = socket::validate_owned_file(&path, self.uid)
                .map_err(|error| ProviderManagerError::file_security(&path, error))
                .and_then(|()| {
                    fs::symlink_metadata(&path)
                        .map_err(|source| ProviderManagerError::io_at(REMOVE_BLOB, &path, source))
                })
                .and_then(|metadata| {
                    fs::remove_file(&path)
                        .map(|()| metadata.len())
                        .map_err(|source| ProviderManagerError::io_at(REMOVE_BLOB, &path, source))
                });
            match removed {
                Ok(bytes) => {
                    report.removed_files += 1;
                    report.removed_bytes = report.removed_bytes.saturating_add(bytes);
                }
                Err(error) => {
                    report.removal_failures += 1;
                    warn_blob_not_removed(&path, &error);
                }
            }
        }
    }

    fn scan_usage(&self, requested: u64) -> Result<(usize, u64), ProviderManagerError> {
        let mut blobs = 0_usize;
        let mut bytes = 0_u64;
        let entries = fs::read_dir(&self.sha256).map_err(|source| {
            ProviderManagerError::io_at(SCAN_STORE_DIRECTORY, &self.sha256, source)
        })?;
        for entry in entries {
            let entry = entry.map_err(|source| {
                ProviderManagerError::io_at(SCAN_STORE_DIRECTORY, &self.sha256, source)
            })?;
            let path = entry.path();
            socket::validate_owned_file(&path, self.uid)
                .map_err(|error| ProviderManagerError::file_security(&path, error))?;
            if entry
                .file_name()
                .as_encoded_bytes()
                .starts_with(BLOB_TEMPORARY_PREFIX.as_bytes())
            {
                fs::remove_file(&path).map_err(|source| {
                    ProviderManagerError::io_at(
                        "could not remove abandoned provider blob temporary file",
                        &path,
                        source,
                    )
                })?;
                continue;
            }
            let metadata = entry.metadata().map_err(|source| {
                ProviderManagerError::io_at(SCAN_STORE_DIRECTORY, path.clone(), source)
            })?;
            blobs = blobs.saturating_add(1);
            bytes = bytes
                .checked_add(metadata.len())
                .ok_or(ProviderManagerError::StoreFull {
                    blobs,
                    bytes: u64::MAX,
                    requested,
                    maximum_blobs: HARD_MAX_PROVIDER_STORE_BLOBS,
                    maximum_bytes: HARD_MAX_PROVIDER_STORE_BYTES,
                })?;
        }
        Ok((blobs, bytes))
    }
}

fn warn_blob_not_removed(path: &Path, error: &(dyn std::error::Error + 'static)) {
    dekopon_core::warn_event!(
        event: "provider_blob_not_removed",
        class: "remove",
        error: error,
        path = %path.display()
    );
}

fn lock_activation(
    lock_file: &Path,
    expected_uid: u32,
) -> Result<FileLockGuard, ProviderManagerError> {
    let lock_file = absolute(lock_file)?;
    validate_file_parent(&lock_file, expected_uid)?;
    open_operation_lock(&lock_file.with_extension("manager.lock"), expected_uid)
}

fn open_operation_lock(
    path: &Path,
    expected_uid: u32,
) -> Result<FileLockGuard, ProviderManagerError> {
    let mut options = fs::OpenOptions::new();
    options
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW);
    let file = options
        .open(path)
        .map_err(|source| ProviderManagerError::io_at(LOCK_STORE_OPERATION, path, source))?;
    validate_file_metadata(
        &file
            .metadata()
            .map_err(|source| ProviderManagerError::io_at(LOCK_STORE_OPERATION, path, source))?,
        path,
        expected_uid,
        true,
    )?;
    FileLock::new(
        "provider.operation",
        Duration::ZERO,
        FileLock::HOLD_THRESHOLD,
    )
    .try_acquire(file, None)
    .map_err(|error| match error {
        FileLockError::Refused(_) => ProviderManagerError::OperationInProgress {
            path: path.to_path_buf(),
        },
        FileLockError::Io(source) => {
            ProviderManagerError::io_at(LOCK_STORE_OPERATION, path, source)
        }
    })
}

async fn verify_blob(
    path: &Path,
    locked: &LockedProvider,
    expected_uid: u32,
) -> Result<(), ProviderManagerError> {
    verify_component_file(
        path,
        &locked.component_digest,
        locked.component_bytes,
        expected_uid,
    )
    .await
}

async fn verify_component_file(
    path: &Path,
    component_digest: &str,
    component_bytes: u64,
    expected_uid: u32,
) -> Result<(), ProviderManagerError> {
    fs::symlink_metadata(path)
        .map_err(|source| ProviderManagerError::io_at(READ_PROVIDER_STATE, path, source))?;
    socket::validate_owned_file(path, expected_uid)
        .map_err(|error| ProviderManagerError::file_security(path, error))?;
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true).custom_flags(libc::O_NOFOLLOW);
    let mut file = options
        .open(path)
        .await
        .map_err(|source| ProviderManagerError::io_at(READ_PROVIDER_STATE, path, source))?;
    let metadata = file
        .metadata()
        .await
        .map_err(|source| ProviderManagerError::io_at(READ_PROVIDER_STATE, path, source))?;
    if metadata.len() != component_bytes {
        return Err(ProviderManagerError::digest_mismatch(
            BLOB_SIZE_MISMATCH,
            component_bytes.to_string(),
            metadata.len().to_string(),
        ));
    }
    let mut digest = Sha256::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    let mut length = 0_u64;
    loop {
        let read = file
            .read(&mut buffer)
            .await
            .map_err(|source| ProviderManagerError::io_at(READ_PROVIDER_STATE, path, source))?;
        if read == 0 {
            break;
        }
        length += read as u64;
        if length > component_bytes || length > HARD_MAX_PROVIDER_COMPONENT_BYTES {
            return Err(ProviderManagerError::digest_mismatch(
                BLOB_SIZE_MISMATCH,
                component_bytes.to_string(),
                length.to_string(),
            ));
        }
        digest.update(&buffer[..read]);
    }
    let actual = format!("sha256:{}", hex_digest(digest.finalize().as_slice()));
    if actual != component_digest {
        return Err(ProviderManagerError::digest_mismatch(
            BLOB_DIGEST_MISMATCH,
            component_digest,
            actual,
        ));
    }
    Ok(())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn read_secure_file(
    path: &Path,
    expected_uid: u32,
    maximum: usize,
) -> Result<Vec<u8>, ProviderManagerError> {
    let path = absolute(path)?;
    validate_file_parent(&path, expected_uid)?;
    let owned = path.clone();
    offload(move || read_trusted_file(&owned, expected_uid, FileTier::NotWorldWritable, maximum))
        .await
        .map_err(|join| {
            ProviderManagerError::io_at(
                READ_PROVIDER_STATE,
                path.clone(),
                io::Error::other(dekopon_core::TaskOutcome::from(join)),
            )
        })?
        .map_err(|error| match error {
            FileHygieneError::Io { path, source } => {
                ProviderManagerError::io_at(READ_PROVIDER_STATE, path, source)
            }
            FileHygieneError::TooLarge {
                length, maximum, ..
            } => ProviderManagerError::config_detail(
                STATE_TOO_LARGE,
                format!("provider state is {length} bytes; maximum is {maximum}"),
            ),
            insecure => ProviderManagerError::file_hygiene(path, insecure),
        })
}

fn validate_file_metadata(
    metadata: &fs::Metadata,
    path: &Path,
    expected_uid: u32,
    private: bool,
) -> Result<(), ProviderManagerError> {
    let tier = if private {
        FileTier::Private
    } else {
        FileTier::NotWorldWritable
    };
    check_trusted_metadata(path, metadata, expected_uid, tier)
        .map_err(|source| ProviderManagerError::file_hygiene(path, source))
}

fn validate_file_parent(path: &Path, expected_uid: u32) -> Result<(), ProviderManagerError> {
    let parent = path.parent().ok_or_else(|| {
        ProviderManagerError::config_detail(PATH_HAS_NO_PARENT, path.display().to_string())
    })?;
    let parent = fs::canonicalize(parent)
        .map_err(|source| ProviderManagerError::io_at(INSPECT_STORE_PATH, parent, source))?;
    validate_directory(&parent, expected_uid, false)
}

fn validate_directory(
    path: &Path,
    expected_uid: u32,
    private: bool,
) -> Result<(), ProviderManagerError> {
    validate_ancestors(path)?;
    let metadata = fs::symlink_metadata(path)
        .map_err(|source| ProviderManagerError::io_at(INSPECT_STORE_PATH, path, source))?;
    let forbidden = if private { 0o077 } else { 0o022 };
    if !metadata.file_type().is_dir()
        || metadata.uid() != expected_uid
        || metadata.permissions().mode() & forbidden != 0
    {
        return Err(ProviderManagerError::insecure(
            "provider directory is not protected and owned by this UID",
            path,
        ));
    }
    Ok(())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn validate_ancestors(path: &Path) -> Result<(), ProviderManagerError> {
    let policy = AncestorPolicy {
        canonicalize: true,
        include_self: true,
        owners: AncestorOwners::Any,
    };
    check_trusted_ancestors(path, policy).map_err(|error| match error {
        FileHygieneError::Io { path, source } => {
            ProviderManagerError::io_at(INSPECT_STORE_PATH, path, source)
        }
        refusal => ProviderManagerError::insecure(
            "provider path ancestor permits unprotected group/world writes",
            refusal.path(),
        ),
    })
}

fn ensure_private_directory(path: &Path, expected_uid: u32) -> Result<(), ProviderManagerError> {
    match fs::symlink_metadata(path) {
        Ok(_) => validate_directory(path, expected_uid, true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let parent = path.parent().ok_or_else(|| {
                ProviderManagerError::config_detail(PATH_HAS_NO_PARENT, path.display().to_string())
            })?;
            validate_directory(parent, expected_uid, false)?;
            let mut builder = fs::DirBuilder::new();
            builder.mode(0o700);
            match builder.create(path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(source) => {
                    return Err(ProviderManagerError::io_at(
                        "could not create protected provider store directory",
                        path,
                        source,
                    ));
                }
            }
            validate_directory(path, expected_uid, true)?;
            sync_directory(parent).map_err(|source| {
                ProviderManagerError::io_at(SYNC_PROVIDER_DIRECTORY, parent, source)
            })
        }
        Err(source) => Err(ProviderManagerError::io_at(
            INSPECT_STORE_PATH,
            path,
            source,
        )),
    }
}

fn atomic_write(path: &Path, bytes: &[u8], expected_uid: u32) -> Result<(), ProviderManagerError> {
    let path = absolute(path)?;
    validate_file_parent(&path, expected_uid)?;
    if let Ok(metadata) = fs::symlink_metadata(&path) {
        validate_file_metadata(&metadata, &path, expected_uid, false)?;
    }
    for outcome in sweep_private_temporaries(&path) {
        if let TemporarySweep::Failed { path, source } = outcome {
            return Err(ProviderManagerError::io_at(
                "could not remove abandoned provider-lock temporary file",
                path,
                source,
            ));
        }
    }
    replace_private_file(&path, bytes).map_err(|error| {
        ProviderManagerError::io_at(
            "could not durably publish provider lock",
            error.path,
            error.source,
        )
    })
}

async fn bounded_response_bytes(
    response: reqwest::Response,
    maximum: usize,
    operation: &'static str,
) -> Result<Vec<u8>, ProviderManagerError> {
    if let Some(length) = response.headers().get(CONTENT_LENGTH) {
        let length = length
            .to_str()
            .ok()
            .and_then(|value| value.parse::<u64>().ok());
        if length.is_some_and(|length| length > maximum as u64) {
            return Err(ProviderManagerError::registry_detail(
                RESPONSE_TOO_LARGE,
                format!("{operation}: maximum is {maximum} bytes"),
            ));
        }
    }
    let mut stream = response.bytes_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|source| {
            ProviderManagerError::registry_transport(
                REGISTRY_STREAM_FAILED,
                operation,
                source.without_url(),
            )
        })?;
        if bytes
            .len()
            .checked_add(chunk.len())
            .is_none_or(|length| length > maximum)
        {
            return Err(ProviderManagerError::registry_detail(
                RESPONSE_TOO_LARGE,
                format!("{operation}: maximum is {maximum} bytes"),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn validate_digest(digest: &str) -> Result<(), ProviderManagerError> {
    let _ = digest_hex(digest)?;
    Ok(())
}

fn digest_hex(digest: &str) -> Result<&str, ProviderManagerError> {
    match digest.strip_prefix("sha256:") {
        Some(hex) if is_sha256_hex(hex) => Ok(hex),
        Some(_) | None => Err(ProviderManagerError::config_detail(INVALID_DIGEST, digest)),
    }
}

fn is_sha256_hex(hex: &str) -> bool {
    hex.len() == 64
        && hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn prefixed_sha256(bytes: &[u8]) -> String {
    format!("sha256:{}", hex_digest(Sha256::digest(bytes).as_slice()))
}

fn hex_digest(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut text, byte| {
            use std::fmt::Write as _;
            write!(&mut text, "{byte:02x}").expect("writing to a String cannot fail");
            text
        })
}

fn absolute(path: &Path) -> Result<PathBuf, ProviderManagerError> {
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    std::env::current_dir()
        .map(|directory| directory.join(path))
        .map_err(|source| {
            ProviderManagerError::io("could not determine the current directory", source)
        })
}

fn registry_redirect_policy(plaintext: BTreeSet<String>) -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= 5 {
            return attempt.error("OCI registry redirect limit exceeded");
        }
        if redirect_target_allowed(attempt.url(), &plaintext) {
            attempt.follow()
        } else {
            attempt.error("OCI registry redirect attempted an unapproved plaintext target")
        }
    })
}

fn redirect_target_allowed(target: &Url, plaintext: &BTreeSet<String>) -> bool {
    if !target.username().is_empty() || target.password().is_some() {
        return false;
    }
    if target.scheme() == "https" {
        return true;
    }
    let authority = target.host_str().map(|host| match target.port() {
        Some(port) if host.contains(':') => format!("[{host}]:{port}"),
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    });
    target.scheme() == "http" && authority.is_some_and(|value| plaintext.contains(&value))
}

fn is_literal_loopback_registry(registry: &str) -> bool {
    if registry.starts_with('[') {
        return false;
    }
    let host = registry.split(':').next().unwrap_or(registry);
    host == "localhost"
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

fn url_authority(url: &Url) -> Result<String, ProviderManagerError> {
    let host = url
        .host_str()
        .ok_or_else(|| ProviderManagerError::registry("OCI registry token realm is invalid"))?;
    Ok(match url.port() {
        Some(port) if host.contains(':') => format!("[{host}]:{port}"),
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    })
}

const READ_PROVIDER_STATE: &str = "could not read provider state";
const INSPECT_STORE_PATH: &str = "could not inspect provider store path";
const SCAN_STORE_DIRECTORY: &str = "could not inspect provider store directory";
const REMOVE_BLOB: &str = "could not remove unreferenced provider blob";
const LOCK_STORE_OPERATION: &str = "could not lock provider store operation";
const SYNC_PROVIDER_DIRECTORY: &str = "could not synchronize provider directory";
const STATE_TOO_LARGE: &str = "provider state exceeds its hard byte ceiling";
const COMPONENT_SIZE: &str = "provider component size is outside its hard bounds";
const INVALID_DIGEST: &str =
    "provider digest must be sha256 followed by sixty-four lowercase hexadecimal characters";
const UNQUALIFIED_SOURCE: &str =
    "provider source must be fully qualified with an explicit registry";
const MISSING_SELECTOR: &str = "provider source must name an explicit tag or manifest digest";
const PATH_HAS_NO_PARENT: &str = "path has no parent";
const BLOB_SIZE_MISMATCH: &str = "provider blob length does not match its descriptor";
const BLOB_DIGEST_MISMATCH: &str = "provider blob digest does not match its descriptor";
const MANIFEST_DIGEST_MISMATCH: &str = "OCI manifest digest does not match the selected digest";
const RESOLVED_VERSION_MISMATCH: &str =
    "provider lock resolvedVersion does not match its exact tag";
const REGISTRY_REQUEST_FAILED: &str = "OCI registry request failed";
const REGISTRY_STREAM_FAILED: &str = "OCI registry response failed while streaming";
const RESPONSE_TOO_LARGE: &str = "OCI registry response exceeds its byte ceiling";
const MISSING_CHALLENGE: &str =
    "OCI registry required authentication without a WWW-Authenticate challenge";

fn detail_suffix(detail: &Option<String>) -> String {
    detail
        .as_ref()
        .map_or_else(String::new, |detail| format!(": {detail}"))
}

fn path_suffix(path: &Option<PathBuf>) -> String {
    path.as_ref()
        .map_or_else(String::new, |path| format!(" at {}", path.display()))
}

#[derive(Debug, Error)]
pub enum RegistryCaBundleCause {
    #[error(transparent)]
    File(Box<ProviderManagerError>),
    #[error("no PEM certificate")]
    NoPemCertificate,
}

#[derive(Debug, Error)]
pub enum ProviderManagerError {
    #[error(
        "provider update refused: {}. To accept this update, rerun provider sync with --accept-access-change {approval}",
        changes.join("; ")
    )]
    AccessChanged {
        changes: Vec<String>,
        approval: String,
    },
    #[error("provider sync failed: {}", render_provider_failures(.failures))]
    SyncFailed { failures: Vec<(String, Self)> },
    #[error("relaxed verification failed: {}", render_provider_failures(.failures))]
    ProbeFailed { failures: Vec<(String, Self)> },
    #[error("pinned artifact {outcome}")]
    Probe {
        outcome: ProbeOutcome,
        #[source]
        source: Box<Self>,
    },
    #[error("{REGISTRY_CA_BUNDLE_ENV} names {}, which cannot be used", path.display())]
    RegistryCaBundle {
        path: PathBuf,
        #[source]
        cause: RegistryCaBundleCause,
    },
    #[error("could not join skill export")]
    SkillExportTask {
        #[source]
        source: dekopon_core::TaskOutcome,
    },
    #[error("provider skills refused")]
    SkillRead {
        #[source]
        source: dekopon_broker_host::skills::SkillReadError,
    },
    #[error("skill output is not a directory: {}", path.display())]
    SkillOutputNotDirectory { path: PathBuf },
    #[error("skill output is not empty: {}", path.display())]
    SkillOutputNotEmpty { path: PathBuf },
    #[error("skill exported by multiple providers: {skill}")]
    DuplicateSkill { skill: String },
    #[error("{reason}{}", detail_suffix(detail))]
    Configuration {
        reason: &'static str,
        detail: Option<String>,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
    #[error("{} has YAML aliases that expand past the {budget}-byte decode budget", path.display())]
    Expansion { path: PathBuf, budget: usize },
    #[error(
        "provider state has {} conflict(s): {}",
        problems.len(),
        problems.join("; ")
    )]
    StateConflicts { problems: Vec<String> },
    #[error("{reason}: {}", path.display())]
    FileSecurity {
        reason: &'static str,
        path: PathBuf,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
    #[error("{reason}{}", detail_suffix(detail))]
    Registry {
        reason: &'static str,
        detail: Option<String>,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },
    #[error("OCI registry returned an unsuccessful HTTP status: {}: HTTP {status}", operation.label())]
    RegistryStatus {
        operation: RegistryOperation,
        status: StatusCode,
        authentication: RegistryAuthentication,
        #[source]
        source: Option<Box<Self>>,
    },
    #[error("{reason}: {operation}")]
    RegistryTransport {
        reason: &'static str,
        operation: &'static str,
        #[source]
        source: reqwest::Error,
    },
    #[error("{reason}: expected {expected}, got {actual}")]
    DigestMismatch {
        reason: &'static str,
        expected: String,
        actual: String,
    },
    #[error("{reason}{}", detail_suffix(detail))]
    LockMismatch {
        reason: &'static str,
        detail: Option<String>,
    },
    #[error(
        "provider store holds {blobs} file(s) and {bytes} bytes; adding {requested} bytes would exceed {maximum_blobs} files or {maximum_bytes} bytes"
    )]
    StoreFull {
        blobs: usize,
        bytes: u64,
        requested: u64,
        maximum_blobs: usize,
        maximum_bytes: u64,
    },
    #[error("another provider-manager operation is in progress at {}", path.display())]
    OperationInProgress { path: PathBuf },
    #[error("provider set failed broker-host validation")]
    Host(#[source] BrokerHostError),
    #[error("{reason}{}", path_suffix(path))]
    Io {
        reason: &'static str,
        path: Option<PathBuf>,
        #[source]
        source: io::Error,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistryOperation {
    Manifest,
    Blob,
    Token,
}

impl RegistryOperation {
    const fn label(self) -> &'static str {
        match self {
            Self::Manifest => "manifest",
            Self::Blob => "blob",
            Self::Token => "token",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistryAuthentication {
    Anonymous,
    Bearer,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProbeOutcome {
    Missing,
    Inconclusive,
    Invalid,
}

impl std::fmt::Display for ProbeOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Missing => "is missing",
            Self::Inconclusive => "availability is inconclusive",
            Self::Invalid => "is invalid",
        })
    }
}

fn render_provider_failures(failures: &[(String, ProviderManagerError)]) -> String {
    failures
        .iter()
        .map(|(source, error)| format!("{source}: {}", dekopon_core::error_chain(error)))
        .collect::<Vec<_>>()
        .join("; ")
}

impl ProviderManagerError {
    fn for_probe(self) -> Self {
        let outcome = match &self {
            Self::RegistryStatus {
                status: StatusCode::NOT_FOUND,
                operation: RegistryOperation::Manifest | RegistryOperation::Blob,
                authentication: RegistryAuthentication::Bearer,
                source,
            } => {
                if let Some(Self::RegistryTransport { .. }) = source.as_deref() {
                    ProbeOutcome::Inconclusive
                } else {
                    ProbeOutcome::Missing
                }
            }
            Self::RegistryStatus { .. } | Self::RegistryTransport { .. } => {
                ProbeOutcome::Inconclusive
            }
            Self::RegistryCaBundle { .. }
            | Self::SkillExportTask { .. }
            | Self::SkillRead { .. }
            | Self::SkillOutputNotDirectory { .. }
            | Self::SkillOutputNotEmpty { .. }
            | Self::DuplicateSkill { .. }
            | Self::Configuration { .. }
            | Self::Expansion { .. }
            | Self::AccessChanged { .. }
            | Self::StateConflicts { .. }
            | Self::FileSecurity { .. }
            | Self::Registry { .. }
            | Self::DigestMismatch { .. }
            | Self::LockMismatch { .. }
            | Self::StoreFull { .. }
            | Self::OperationInProgress { .. }
            | Self::Host(_)
            | Self::Io { .. }
            | Self::SyncFailed { .. }
            | Self::ProbeFailed { .. }
            | Self::Probe { .. } => ProbeOutcome::Invalid,
        };
        Self::Probe {
            outcome,
            source: Box::new(self),
        }
    }

    fn config(reason: &'static str) -> Self {
        Self::Configuration {
            reason,
            detail: None,
            source: None,
        }
    }

    fn config_detail(reason: &'static str, detail: impl Into<String>) -> Self {
        Self::Configuration {
            reason,
            detail: Some(detail.into()),
            source: None,
        }
    }

    fn decode_yaml<T: serde::de::DeserializeOwned>(
        path: &Path,
        bytes: &[u8],
        reason: &'static str,
    ) -> Result<T, Self> {
        yaml::from_slice(bytes).map_err(|error| match error {
            YamlError::Syntax(source) => Self::config_decode(reason, source),
            YamlError::Expansion { budget } => Self::Expansion {
                path: path.to_path_buf(),
                budget,
            },
        })
    }

    fn config_decode(reason: &'static str, source: serde_yaml::Error) -> Self {
        Self::Configuration {
            reason,
            detail: source
                .location()
                .map(|location| format!("line {}, column {}", location.line(), location.column())),
            source: None,
        }
    }

    fn registry(reason: &'static str) -> Self {
        Self::Registry {
            reason,
            detail: None,
            source: None,
        }
    }

    fn registry_detail(reason: &'static str, detail: impl Into<String>) -> Self {
        Self::Registry {
            reason,
            detail: Some(detail.into()),
            source: None,
        }
    }

    fn registry_source(
        reason: &'static str,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self::Registry {
            reason,
            detail: None,
            source: Some(Box::new(source)),
        }
    }

    fn registry_transport(
        reason: &'static str,
        operation: &'static str,
        source: reqwest::Error,
    ) -> Self {
        Self::RegistryTransport {
            reason,
            operation,
            source,
        }
    }

    fn lock(reason: &'static str) -> Self {
        Self::LockMismatch {
            reason,
            detail: None,
        }
    }

    fn lock_detail(reason: &'static str, detail: impl Into<String>) -> Self {
        Self::LockMismatch {
            reason,
            detail: Some(detail.into()),
        }
    }

    fn insecure(reason: &'static str, path: impl Into<PathBuf>) -> Self {
        Self::FileSecurity {
            reason,
            path: path.into(),
            source: None,
        }
    }

    fn file_hygiene(path: impl Into<PathBuf>, source: FileHygieneError) -> Self {
        Self::FileSecurity {
            reason: "provider state must be regular, single-link, owned by this UID, and not group/world writable",
            path: path.into(),
            source: Some(Box::new(source)),
        }
    }

    fn file_security(path: impl Into<PathBuf>, source: socket::SocketError) -> Self {
        Self::FileSecurity {
            reason: "provider blob failed broker file-security validation",
            path: path.into(),
            source: Some(Box::new(source)),
        }
    }

    fn digest_mismatch(
        reason: &'static str,
        expected: impl Into<String>,
        actual: impl Into<String>,
    ) -> Self {
        Self::DigestMismatch {
            reason,
            expected: expected.into(),
            actual: actual.into(),
        }
    }

    fn io(reason: &'static str, source: io::Error) -> Self {
        Self::Io {
            reason,
            path: None,
            source,
        }
    }

    fn io_at(reason: &'static str, path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self::Io {
            reason,
            path: Some(path.into()),
            source,
        }
    }
}

#[cfg(test)]
#[path = "../tests/fixture/spawn_component.rs"]
mod spawn_component;

#[cfg(test)]
mod tests {
    use std::sync::{
        OnceLock,
        atomic::{AtomicUsize, Ordering},
    };

    use tracing::{
        field::{Field, Visit},
        span::{Attributes, Id},
    };
    use tracing_subscriber::{
        layer::{Context, SubscriberExt as _},
        registry::LookupSpan,
        util::SubscriberInitExt as _,
    };

    use axum::{
        Router,
        body::Body,
        extract::{Path as AxumPath, State},
        http::{HeaderMap as AxumHeaderMap, HeaderValue as AxumHeaderValue, Response},
        routing::get,
    };
    use tokio::sync::oneshot;

    use super::*;

    #[tokio::test]
    async fn private_ca_registry_requires_the_bundle() {
        use crate::test_tls::{TestTls, TokenApi, response};
        let tls = TestTls::new();
        let path = "/v2/example/provider/manifests/1.0.0";
        let refused = TokenApi::serving(&tls, vec![response("200 OK", "{}")]);
        let client = RegistryClient::new(Vec::new(), None).expect("client");
        assert!(
            client
                .send_request(
                    Method::GET,
                    Url::parse(&format!("{}{path}", refused.endpoint)).expect("URL"),
                    None,
                    None,
                    RegistryOperation::Manifest,
                )
                .await
                .is_err()
        );
        assert!(
            refused
                .requests
                .recv_timeout(Duration::from_secs(5))
                .is_err()
        );

        let reached = TokenApi::serving(&tls, vec![response("200 OK", "{}")]);
        let directory = tempfile::tempdir().expect("CA directory");
        let file = directory.path().join("ca.pem");
        fs::write(&file, &tls.ca_pem).expect("write CA");
        let bundle = load_registry_ca_bundle(Some(file.as_os_str()), socket::current_uid())
            .await
            .expect("bundle");
        let client = RegistryClient::new(Vec::new(), bundle).expect("client");
        client
            .send_request(
                Method::GET,
                Url::parse(&format!("{}{path}", reached.endpoint)).expect("URL"),
                None,
                None,
                RegistryOperation::Manifest,
            )
            .await
            .expect("trusted registry");
        let requests: Vec<_> = reached.requests.iter().collect();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].starts_with(format!("GET {path} HTTP/1.1\r\n").as_bytes()));
    }

    async fn registry_ca_bundle_refusal(path: &Path) -> RegistryCaBundleCause {
        match load_registry_ca_bundle(Some(path.as_os_str()), socket::current_uid()).await {
            Err(ProviderManagerError::RegistryCaBundle {
                path: actual,
                cause,
            }) => {
                assert_eq!(actual, path);
                cause
            }
            other => panic!("expected typed refusal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unusable_registry_ca_bundles_are_typed_refusals() {
        let root = tempfile::tempdir().expect("fixtures");
        let path = |name: &str, contents: &[u8]| {
            let path = root.path().join(name);
            fs::write(&path, contents).expect("fixture");
            path
        };
        assert!(matches!(
            registry_ca_bundle_refusal(&path("empty", b"")).await,
            RegistryCaBundleCause::NoPemCertificate
        ));
        assert!(matches!(
            registry_ca_bundle_refusal(&path("text", b"not PEM")).await,
            RegistryCaBundleCause::NoPemCertificate
        ));
        assert!(matches!(
            registry_ca_bundle_refusal(&path("large", &[0; 65_537])).await,
            RegistryCaBundleCause::File(file) if matches!(
                *file,
                ProviderManagerError::Configuration { reason: STATE_TOO_LARGE, .. }
            )
        ));
        assert!(matches!(
            registry_ca_bundle_refusal(&root.path().join("missing")).await,
            RegistryCaBundleCause::File(file) if matches!(
                *file,
                ProviderManagerError::Io { ref source, .. }
                    if source.kind() == io::ErrorKind::NotFound
            )
        ));
    }

    #[tokio::test]
    async fn a_registry_ca_bundle_another_user_can_replace_is_refused() {
        use std::os::unix::fs::symlink;
        let tls = crate::test_tls::TestTls::new();
        let root = tempfile::tempdir().expect("fixtures");
        let writable = root.path().join("world-writable.pem");
        fs::write(&writable, &tls.ca_pem).expect("bundle");
        fs::set_permissions(&writable, fs::Permissions::from_mode(0o666)).expect("mode");
        assert!(matches!(
            registry_ca_bundle_refusal(&writable).await,
            RegistryCaBundleCause::File(file) if matches!(
                *file,
                ProviderManagerError::FileSecurity { source: Some(ref hygiene), .. }
                    if matches!(
                        hygiene.downcast_ref::<FileHygieneError>(),
                        Some(FileHygieneError::InsecureMode { .. })
                    )
            )
        ));

        let target = root.path().join("target.pem");
        fs::write(&target, &tls.ca_pem).expect("bundle");
        let linked = root.path().join("linked.pem");
        symlink(&target, &linked).expect("symlink");
        assert!(matches!(
            registry_ca_bundle_refusal(&linked).await,
            RegistryCaBundleCause::File(file) if matches!(
                *file,
                ProviderManagerError::FileSecurity { source: Some(ref hygiene), .. }
                    if matches!(
                        hygiene.downcast_ref::<FileHygieneError>(),
                        Some(FileHygieneError::NotRegular { .. })
                    )
            )
        ));
    }

    #[tokio::test]
    async fn unset_or_empty_registry_ca_bundle_leaves_the_client_unchanged() {
        for value in [None, Some(std::ffi::OsStr::new(""))] {
            let bundle = load_registry_ca_bundle(value, socket::current_uid())
                .await
                .expect("no bundle");
            assert!(bundle.is_none());
            RegistryClient::new(Vec::new(), bundle).expect("default client");
        }
    }

    #[derive(Default)]
    struct SyncCompileState {
        stages: BTreeMap<PathBuf, usize>,
    }

    struct SyncCompileStages(Arc<parking_lot::Mutex<SyncCompileState>>);
    struct TrackedSource(PathBuf);

    #[derive(Default)]
    struct StageFields {
        path: String,
        stage: String,
    }

    impl Visit for StageFields {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            match field.name() {
                "path" => self.path = format!("{value:?}"),
                "stage" => self.stage = format!("{value:?}"),
                _ => {}
            }
        }
    }

    impl<S> tracing_subscriber::Layer<S> for SyncCompileStages
    where
        S: tracing::Subscriber + for<'lookup> LookupSpan<'lookup>,
    {
        fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
            let mut fields = StageFields::default();
            attributes.record(&mut fields);
            if attributes.metadata().name() == "provider.compile" {
                let source = self
                    .0
                    .lock()
                    .stages
                    .keys()
                    .find(|source| fields.path.contains(&source.display().to_string()))
                    .cloned();
                if let Some(source) = source
                    && let Some(span) = context.span(id)
                {
                    span.extensions_mut().insert(TrackedSource(source));
                }
            } else if attributes.metadata().name() == "provider.load_stage"
                && fields.stage == "\"compile\""
                && let Some(source) =
                    context
                        .span(id)
                        .and_then(|span| span.parent())
                        .and_then(|parent| {
                            parent
                                .extensions()
                                .get::<TrackedSource>()
                                .map(|tracked| tracked.0.clone())
                        })
                && let Some(count) = self.0.lock().stages.get_mut(&source)
            {
                *count += 1;
            }
        }
    }

    fn sync_compile_probe() -> Arc<parking_lot::Mutex<SyncCompileState>> {
        static PROBE: OnceLock<Arc<parking_lot::Mutex<SyncCompileState>>> = OnceLock::new();
        Arc::clone(PROBE.get_or_init(|| {
            let state = Arc::new(parking_lot::Mutex::new(SyncCompileState::default()));
            tracing_subscriber::registry()
                .with(SyncCompileStages(Arc::clone(&state)))
                .init();
            state
        }))
    }

    #[derive(Clone)]
    struct RegistryState {
        manifest: Arc<Vec<u8>>,
        manifest_digest: String,
        component: Arc<Vec<u8>>,
        manifests: Arc<AtomicUsize>,
        blobs: Arc<AtomicUsize>,
        heads: Arc<AtomicUsize>,
        competing_blob: Option<PathBuf>,
        manifest_failures: Arc<parking_lot::Mutex<BTreeMap<String, (StatusCode, Duration)>>>,
        manifest_failure_bytes: Arc<AtomicUsize>,
        blob_head: Arc<parking_lot::Mutex<Option<(StatusCode, u64)>>>,
        token_status: Arc<parking_lot::Mutex<Option<StatusCode>>>,
    }

    #[derive(Clone)]
    struct RedirectState {
        location: String,
    }

    async fn redirect_source(State(state): State<RedirectState>) -> Response<Body> {
        Response::builder()
            .status(StatusCode::FOUND)
            .header(reqwest::header::LOCATION, state.location)
            .body(Body::empty())
            .expect("redirect fixture")
    }

    async fn redirect_target(
        State(saw_authorization): State<Arc<std::sync::atomic::AtomicBool>>,
        headers: AxumHeaderMap,
    ) -> Response<Body> {
        saw_authorization.store(headers.contains_key(AUTHORIZATION), Ordering::Relaxed);
        Response::new(Body::from("redirected"))
    }

    struct TestRegistry {
        authority: String,
        state: RegistryState,
        shutdown: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<Result<(), io::Error>>,
    }

    impl TestRegistry {
        async fn start(component: Vec<u8>) -> Self {
            Self::start_with_competing_blob(component, None).await
        }

        async fn start_with_competing_blob(
            component: Vec<u8>,
            competing_blob: Option<PathBuf>,
        ) -> Self {
            let component_digest = prefixed_sha256(&component);
            let manifest = serde_json::to_vec(&serde_json::json!({
                "schemaVersion": 2,
                "mediaType": OCI_MANIFEST_MEDIA_TYPE,
                "artifactType": PROVIDER_ARTIFACT_TYPE,
                "config": {
                    "mediaType": OCI_EMPTY_CONFIG_MEDIA_TYPE,
                    "digest": OCI_EMPTY_CONFIG_DIGEST,
                    "size": 2,
                    "data": OCI_EMPTY_CONFIG_DATA
                },
                "layers": [{
                    "mediaType": PROVIDER_LAYER_MEDIA_TYPE,
                    "digest": component_digest,
                    "size": component.len(),
                    "annotations": {"org.opencontainers.image.title": "provider.wasm"}
                }]
            }))
            .expect("manifest fixture encodes");
            let state = RegistryState {
                manifest_digest: prefixed_sha256(&manifest),
                manifest: Arc::new(manifest),
                component: Arc::new(component),
                manifests: Arc::new(AtomicUsize::new(0)),
                blobs: Arc::new(AtomicUsize::new(0)),
                heads: Arc::new(AtomicUsize::new(0)),
                competing_blob,
                manifest_failures: Arc::default(),
                manifest_failure_bytes: Arc::default(),
                blob_head: Arc::default(),
                token_status: Arc::default(),
            };
            let app = Router::new()
                .route("/v2/{*path}", get(registry_response))
                .route("/token", get(registry_token_response))
                .with_state(state.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind registry fixture");
            let authority = listener.local_addr().expect("registry address").to_string();
            let (shutdown, receiver) = oneshot::channel();
            let task = tokio::spawn(async move {
                axum::serve(listener, app)
                    .with_graceful_shutdown(async move {
                        drop(receiver.await);
                    })
                    .await
            });
            Self {
                authority,
                state,
                shutdown,
                task,
            }
        }

        async fn stop(self) {
            self.shutdown.send(()).expect("registry still running");
            self.task
                .await
                .expect("registry task joins")
                .expect("registry serves cleanly");
        }
    }

    async fn registry_response(
        AxumPath(path): AxumPath<String>,
        State(state): State<RegistryState>,
        method: Method,
        headers: AxumHeaderMap,
    ) -> Response<Body> {
        if state.token_status.lock().is_some()
            && headers
                .get(AUTHORIZATION)
                .is_none_or(|value| value != "Bearer fixture")
        {
            let host = headers
                .get(reqwest::header::HOST)
                .unwrap()
                .to_str()
                .unwrap();
            return Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .header(
                    WWW_AUTHENTICATE,
                    format!("Bearer realm=\"http://{host}/token\""),
                )
                .body(Body::empty())
                .unwrap();
        }
        if path.contains("/manifests/") {
            state.manifests.fetch_add(1, Ordering::Relaxed);
            let failure = state.manifest_failures.lock().get(&path).copied();
            if let Some((status, delay)) = failure {
                tokio::time::sleep(delay).await;
                return Response::builder()
                    .status(status)
                    .body(Body::from(vec![
                        0;
                        state
                            .manifest_failure_bytes
                            .load(Ordering::Relaxed)
                    ]))
                    .unwrap();
            }
            let mut response = Response::new(Body::from(state.manifest.as_ref().clone()));
            response.headers_mut().insert(
                reqwest::header::CONTENT_TYPE,
                AxumHeaderValue::from_static(OCI_MANIFEST_MEDIA_TYPE),
            );
            response.headers_mut().insert(
                reqwest::header::HeaderName::from_static(DOCKER_CONTENT_DIGEST),
                AxumHeaderValue::from_str(&state.manifest_digest).expect("digest header"),
            );
            return response;
        }
        if path.contains("/blobs/") {
            if method == Method::HEAD {
                state.heads.fetch_add(1, Ordering::Relaxed);
                let (status, length) = state
                    .blob_head
                    .lock()
                    .unwrap_or((StatusCode::OK, state.component.len() as u64));
                return Response::builder()
                    .status(status)
                    .header(CONTENT_LENGTH, length)
                    .body(Body::empty())
                    .unwrap();
            }
            let previous = state.blobs.fetch_add(1, Ordering::Relaxed);
            if previous == 0
                && let Some(path) = &state.competing_blob
            {
                fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(path)
                    .expect("publish competing blob")
                    .write_all(&state.component)
                    .expect("write competing blob");
            }
            return Response::new(Body::from(state.component.as_ref().clone()));
        }
        Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::empty())
            .expect("404 fixture")
    }

    async fn registry_token_response(State(state): State<RegistryState>) -> Response<Body> {
        let status = state
            .token_status
            .lock()
            .unwrap_or(StatusCode::UNAUTHORIZED);
        Response::builder()
            .status(status)
            .body(Body::from(r#"{"token":"fixture"}"#))
            .unwrap()
    }

    fn cli_probe_component() -> Vec<u8> {
        example_component("cli-probe")
    }

    fn example_component(name: &str) -> Vec<u8> {
        fs::read(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .join(format!("examples/providers/{name}-provider.wasm")),
        )
        .expect("checked example component")
    }

    fn plant_blob(store: &Path, bytes: &[u8]) -> PathBuf {
        let path = store.join("blobs/sha256").join(format!(
            "{}.wasm",
            hex_digest(Sha256::digest(bytes).as_slice())
        ));
        fs::write(&path, bytes).expect("plant blob");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("secure blob");
        path
    }

    fn blob_names(store: &Path) -> Vec<String> {
        let mut names = fs::read_dir(store.join("blobs/sha256"))
            .expect("blob directory")
            .map(|entry| {
                entry
                    .expect("blob entry")
                    .file_name()
                    .into_string()
                    .expect("UTF-8 blob name")
            })
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    fn write_set(path: &Path, sources: &[String]) {
        let providers = sources
            .iter()
            .map(|source| DesiredProvider {
                source: source.clone(),
            })
            .collect();
        let set = ProviderSet {
            api_version: ProviderSetApiVersion::V1Alpha1,
            providers,
        };
        fs::write(path, serde_yaml::to_string(&set).expect("set encodes"))
            .expect("write provider set");
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure provider set");
    }

    async fn test_manager(
        directory: &Path,
        authority: &str,
        sources: &[String],
    ) -> (ProviderManager, ProviderManagerPaths) {
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
            .expect("private fixture directory");
        let paths = ProviderManagerPaths {
            provider_set: Some(directory.join("providers.yaml")),
            lock_file: directory.join("providers.lock.yaml"),
            store: directory.join("store"),
        };
        write_set(
            paths.provider_set.as_deref().expect("provider set path"),
            sources,
        );
        let manager = ProviderManager::new(ProviderManagerOptions {
            paths: paths.clone(),
            plaintext_loopback_registries: vec![authority.to_owned()],
        })
        .await
        .expect("manager fixture");
        (manager, paths)
    }

    #[tokio::test]
    async fn blob_download_clears_abandoned_staging_and_verifies_a_competing_blob() {
        let directory = tempfile::tempdir().expect("manager fixture");
        let store =
            ProviderStore::open(&directory.path().join("store"), socket::current_uid(), true)
                .unwrap();
        let _operation = store.lock().unwrap();
        let component = cli_probe_component();
        let descriptor = LayerDescriptor {
            digest: prefixed_sha256(&component),
            size: component.len() as u64,
        };
        let destination = store.blob_path(&descriptor.digest).unwrap();
        let abandoned = store
            .sha256
            .join(format!("{BLOB_TEMPORARY_PREFIX}abandoned"));
        fs::write(&abandoned, b"partial").unwrap();
        let registry =
            TestRegistry::start_with_competing_blob(component.clone(), Some(destination.clone()))
                .await;
        let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
        let source = format!("{}/test/provider:1.0.0", registry.authority);

        assert!(
            !store
                .install_blob(&client, &source, &descriptor)
                .await
                .unwrap()
        );
        assert!(!abandoned.exists());
        assert_eq!(fs::read(&destination).unwrap(), component);
        assert!(
            !store
                .install_blob(&client, &source, &descriptor)
                .await
                .unwrap()
        );

        fs::remove_file(&destination).unwrap();
        assert!(
            store
                .install_blob(&client, &source, &descriptor)
                .await
                .unwrap()
        );
        assert_eq!(fs::read(&destination).unwrap(), component);
        assert_eq!(fs::metadata(&destination).unwrap().mode() & 0o7777, 0o600);
        assert_eq!(fs::read_dir(&store.sha256).unwrap().count(), 1);
        registry.stop().await;
    }

    #[test]
    fn rejected_blob_holds_its_slot_until_pending_writes_are_drained() {
        tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let directory = tempfile::tempdir().unwrap();
                let store = ProviderStore::open(
                    &directory.path().join("store"),
                    socket::current_uid(),
                    true,
                )
                .unwrap();
                let _operation = store.lock().unwrap();
                store.usage.lock().occupied = Some((HARD_MAX_PROVIDER_STORE_BLOBS - 1, 0));
                let registry = TestRegistry::start(vec![0]).await;
                let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
                let source = format!("{}/test/provider:1.0.0", registry.authority);
                let descriptor = LayerDescriptor {
                    digest: prefixed_sha256(&[1]),
                    size: 1,
                };
                let (started, wait_until_started) = oneshot::channel();
                let (unblock, wait_until_unblocked) = oneshot::channel::<()>();
                let blocker = tokio::task::spawn_blocking(move || {
                    started.send(()).unwrap();
                    wait_until_unblocked.blocking_recv()
                });
                wait_until_started.await.unwrap();

                let mut download =
                    std::pin::pin!(store.install_blob(&client, &source, &descriptor));
                let completion =
                    tokio::time::timeout(Duration::from_secs(1), download.as_mut()).await;
                let slot_reserved = store.ensure_capacity(1).unwrap().is_none();
                unblock.send(()).unwrap();
                blocker.await.unwrap().unwrap();

                assert_eq!(registry.state.blobs.load(Ordering::Relaxed), 1);
                assert!(completion.is_err(), "{completion:?}");
                assert!(slot_reserved);
                assert!(matches!(
                    download.await,
                    Err(ProviderManagerError::DigestMismatch {
                        reason: BLOB_DIGEST_MISMATCH,
                        ..
                    })
                ));
                assert_eq!(fs::read_dir(&store.sha256).unwrap().count(), 0);
                assert!(store.ensure_capacity(1).unwrap().is_some());
                registry.stop().await;
            });
    }

    #[tokio::test]
    async fn sync_reports_all_fetch_failures_in_provider_set_order() {
        let directory = tempfile::tempdir().expect("manager fixture");
        let registry = TestRegistry::start(cli_probe_component()).await;
        let sources = [
            format!("{}/test/throttled:1.0.0", registry.authority),
            format!("{}/test/missing:1.0.0", registry.authority),
        ];
        registry.state.manifest_failures.lock().extend([
            (
                "test/throttled/manifests/1.0.0".to_owned(),
                (StatusCode::TOO_MANY_REQUESTS, Duration::from_millis(40)),
            ),
            (
                "test/missing/manifests/1.0.0".to_owned(),
                (StatusCode::NOT_FOUND, Duration::ZERO),
            ),
        ]);
        let (manager, paths) = test_manager(directory.path(), &registry.authority, &sources).await;
        let err = manager
            .sync_for_check(NonZeroUsize::new(2).unwrap(), None)
            .await
            .unwrap_err();
        let ProviderManagerError::SyncFailed { failures } = err else {
            panic!("expected provider failures, got {err:?}");
        };
        assert_eq!(
            failures
                .iter()
                .map(|(source, _)| source)
                .collect::<Vec<_>>(),
            sources.iter().collect::<Vec<_>>()
        );
        assert_eq!(registry.state.manifests.load(Ordering::Relaxed), 2);
        assert!(!paths.lock_file.exists());
        registry.stop().await;
    }

    #[tokio::test]
    async fn relaxed_probe_uses_head_and_refuses_a_size_mismatch() {
        let registry = TestRegistry::start(cli_probe_component()).await;
        let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
        let source = format!("{}/test/provider:1.0.0", registry.authority);
        client.probe(&source).await.unwrap();
        *registry.state.blob_head.lock() = Some((StatusCode::OK, 1));
        assert!(matches!(
            client.probe(&source).await,
            Err(ProviderManagerError::DigestMismatch {
                reason: BLOB_SIZE_MISMATCH,
                ..
            })
        ));
        assert_eq!(registry.state.heads.load(Ordering::Relaxed), 2);
        assert_eq!(registry.state.blobs.load(Ordering::Relaxed), 0);
        registry.stop().await;
    }

    #[tokio::test]
    async fn relaxed_probe_distinguishes_authenticated_missing_from_inconclusive_responses() {
        let registry = TestRegistry::start(cli_probe_component()).await;
        let source = format!("{}/test/provider:1.0.0", registry.authority);
        let manifest = "test/provider/manifests/1.0.0".to_owned();
        let oversized = HARD_MAX_REGISTRY_ERROR_BYTES + 1;
        registry
            .state
            .manifest_failure_bytes
            .store(oversized, Ordering::Relaxed);
        for (token, failure, operation, authentication, outcome) in [
            (
                None,
                StatusCode::NOT_FOUND,
                RegistryOperation::Manifest,
                RegistryAuthentication::Anonymous,
                ProbeOutcome::Inconclusive,
            ),
            (
                Some(StatusCode::UNAUTHORIZED),
                StatusCode::UNAUTHORIZED,
                RegistryOperation::Token,
                RegistryAuthentication::Anonymous,
                ProbeOutcome::Inconclusive,
            ),
            (
                Some(StatusCode::FORBIDDEN),
                StatusCode::FORBIDDEN,
                RegistryOperation::Token,
                RegistryAuthentication::Anonymous,
                ProbeOutcome::Inconclusive,
            ),
            (
                Some(StatusCode::OK),
                StatusCode::NOT_FOUND,
                RegistryOperation::Manifest,
                RegistryAuthentication::Bearer,
                ProbeOutcome::Missing,
            ),
            (
                Some(StatusCode::OK),
                StatusCode::NOT_FOUND,
                RegistryOperation::Blob,
                RegistryAuthentication::Bearer,
                ProbeOutcome::Missing,
            ),
            (
                Some(StatusCode::OK),
                StatusCode::TOO_MANY_REQUESTS,
                RegistryOperation::Blob,
                RegistryAuthentication::Bearer,
                ProbeOutcome::Inconclusive,
            ),
            (
                Some(StatusCode::OK),
                StatusCode::SERVICE_UNAVAILABLE,
                RegistryOperation::Manifest,
                RegistryAuthentication::Bearer,
                ProbeOutcome::Inconclusive,
            ),
        ] {
            *registry.state.token_status.lock() = token;
            registry.state.manifest_failures.lock().clear();
            *registry.state.blob_head.lock() = None;
            match operation {
                RegistryOperation::Manifest => {
                    registry
                        .state
                        .manifest_failures
                        .lock()
                        .insert(manifest.clone(), (failure, Duration::ZERO));
                }
                RegistryOperation::Blob => {
                    *registry.state.blob_head.lock() = Some((failure, oversized as u64))
                }
                RegistryOperation::Token => {}
            }
            let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
            let error = client.probe(&source).await.unwrap_err().for_probe();
            assert!(
                matches!(
                    &error,
                    ProviderManagerError::Probe { outcome: result, source }
                        if *result == outcome && matches!(
                            &**source,
                            ProviderManagerError::RegistryStatus {
                                operation: actual_operation, status, authentication: actual_authentication, ..
                            } if *actual_operation == operation && *status == failure && *actual_authentication == authentication
                        )
                ),
                "{error:?}"
            );
        }
        let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
        registry.stop().await;
        let probe = client.probe(&source).await.unwrap_err().for_probe();
        let ProviderManagerError::Probe {
            outcome: ProbeOutcome::Inconclusive,
            source: transport,
        } = probe
        else {
            panic!("expected an inconclusive transport failure, got {probe:?}");
        };
        assert!(matches!(
            *transport,
            ProviderManagerError::RegistryTransport { .. }
        ));
        let interrupted_404 = ProviderManagerError::RegistryStatus {
            operation: RegistryOperation::Manifest,
            status: StatusCode::NOT_FOUND,
            authentication: RegistryAuthentication::Bearer,
            source: Some(transport),
        };
        assert!(matches!(
            interrupted_404.for_probe(),
            ProviderManagerError::Probe {
                outcome: ProbeOutcome::Inconclusive,
                ..
            }
        ));
    }

    #[test]
    fn a_provider_lock_write_leaves_sibling_locks_named_like_legacy_temporaries() {
        let directory = tempfile::tempdir().expect("manager fixture");
        let uid = socket::current_uid();
        let sibling = directory.path().join("providers.tmp-123");
        let path = directory.path().join("providers.tmp-456");
        atomic_write(&sibling, b"sibling lock", uid).unwrap();
        atomic_write(&path, b"previous lock", uid).unwrap();

        let abandoned = directory
            .path()
            .join("providers.tmp-456.tmp-private-abandoned");
        fs::write(&abandoned, b"partial").unwrap();
        atomic_write(&path, b"replacement lock", uid).unwrap();

        assert!(!abandoned.exists());
        assert_eq!(fs::read(&sibling).unwrap(), b"sibling lock");
        assert_eq!(fs::read(&path).unwrap(), b"replacement lock");
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o600);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sync_publishes_what_it_compiles() {
        let registry = TestRegistry::start(cli_probe_component()).await;
        let directory = tempfile::tempdir().expect("manager fixture");
        let source = format!("{}/test/provider:1.0.0", registry.authority);
        let (manager, paths) = test_manager(directory.path(), &registry.authority, &[source]).await;
        manager.sync().await.expect("initial sync publishes");
        let lock = load_lock(&paths.lock_file, socket::current_uid())
            .await
            .expect("lock");
        let blob = paths.store.join("blobs/sha256").join(format!(
            "{}.wasm",
            digest_hex(&lock.providers[0].component_digest).expect("digest")
        ));
        let cache = paths.store.join("cwasm/v1");
        let indexes = fs::read_dir(&cache)
            .expect("cache")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| path.is_dir() && path.file_name().is_some_and(|name| name != "sha256"))
            .expect("engine generation");
        let index = fs::read_dir(indexes)
            .expect("indexes")
            .next()
            .expect("published index")
            .expect("index entry")
            .path();
        let before = fs::read(&index).expect("index bytes");
        BrokerProviderRegistry::load_locked_with_options(
            lock.sources(
                &ProviderStore::open(&paths.store, socket::current_uid(), false).expect("store"),
            )
            .expect("sources"),
            BrokerHostLimits::default(),
            None,
            &BrokerHostOptions {
                cwasm_dir: Some(paths.store.join("cwasm")),
                ..BrokerHostOptions::default()
            },
        )
        .await
        .expect("broker reads published artifact");
        let probe = sync_compile_probe();
        probe.lock().stages.insert(blob.clone(), 0);
        manager.sync().await.expect("second sync");
        assert_eq!(
            probe.lock().stages.get(&blob),
            Some(&0),
            "unchanged sync must not enter compile stage"
        );
        assert_eq!(fs::read(&index).expect("warm index preserved"), before);
        fs::remove_file(&index).expect("force locked-sync cache miss");
        manager
            .sync_locked()
            .await
            .expect("locked sync publishes missing index");
        assert_eq!(
            probe.lock().stages.get(&blob),
            Some(&1),
            "locked miss enters compile stage"
        );
        manager.sync_locked().await.expect("warm locked sync");
        assert_eq!(
            probe.lock().stages.get(&blob),
            Some(&1),
            "unchanged locked sync skips compile"
        );
        probe.lock().stages.remove(&blob);
        assert_eq!(fs::read(&index).expect("locked sync republished"), before);
        BrokerProviderRegistry::load_locked_with_options(
            lock.sources(
                &ProviderStore::open(&paths.store, socket::current_uid(), false).expect("store"),
            )
            .expect("sources"),
            BrokerHostLimits::default(),
            None,
            &BrokerHostOptions {
                cwasm_dir: Some(paths.store.join("cwasm")),
                ..BrokerHostOptions::default()
            },
        )
        .await
        .expect("broker reads locked-sync publication");
        assert!(blob.exists());
    }

    async fn local_precompile_fixture(
        directory: &Path,
        names: &[&str],
    ) -> (ProviderManager, ProviderManagerPaths) {
        let components = names
            .iter()
            .map(|name| {
                let bytes = fs::read(
                    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                        .join("../..")
                        .join(format!("examples/providers/{name}-provider.wasm")),
                )
                .expect("checked component");
                (*name, bytes)
            })
            .collect::<Vec<_>>();
        local_locked_fixture(directory, &components).await
    }

    async fn local_locked_fixture(
        directory: &Path,
        components: &[(&str, Vec<u8>)],
    ) -> (ProviderManager, ProviderManagerPaths) {
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
            .expect("private fixture directory");
        let paths = ProviderManagerPaths {
            provider_set: None,
            lock_file: directory.join("providers.lock.yaml"),
            store: directory.join("store"),
        };
        let store = ProviderStore::open(&paths.store, socket::current_uid(), true).expect("store");
        let providers = components
            .iter()
            .map(|(name, bytes)| {
                let digest = prefixed_sha256(bytes);
                let path = store.blob_path(&digest).expect("blob path");
                fs::write(&path, bytes).expect("install component");
                fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("secure blob");
                LockedProvider {
                    source: format!("ghcr.io/example/{name}:1.0.0"),
                    resolved_version: Some(Version::new(1, 0, 0)),
                    manifest_digest: format!("sha256:{}", "a".repeat(64)),
                    component_digest: digest,
                    component_bytes: bytes.len() as u64,
                    provider_id: name.parse().expect("provider id"),
                    access: None,
                }
            })
            .collect();
        let lock = ProviderLock {
            api_version: ProviderLockApiVersion::V1Alpha1,
            providers,
        };
        fs::write(&paths.lock_file, encode_lock(&lock).expect("lock")).expect("write lock");
        fs::set_permissions(&paths.lock_file, fs::Permissions::from_mode(0o600))
            .expect("secure lock");
        let manager = ProviderManager::new(ProviderManagerOptions {
            paths: paths.clone(),
            plaintext_loopback_registries: Vec::new(),
        })
        .await
        .expect("manager");
        (manager, paths)
    }

    fn skill_component(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut text = String::from("(component");
        for (path, bytes) in files {
            use std::fmt::Write as _;
            write!(&mut text, " (@custom \"dekopon:skill/{path}\" \"").unwrap();
            for byte in *bytes {
                write!(&mut text, "\\{byte:02x}").unwrap();
            }
            text.push_str("\")");
        }
        text.push(')');
        wat::parse_str(text).expect("generated skill component")
    }

    #[tokio::test]
    async fn skills_exports_exact_bytes_modes_and_deterministic_rows_without_changing_store() {
        let directory = tempfile::tempdir().unwrap();
        let first = skill_component(&[
            ("gh/SKILL.md", b"skill\r\n"),
            ("gh/references/a", b"resource"),
            ("gh-review/SKILL.md", b"review"),
        ]);
        let second = skill_component(&[("other/SKILL.md", b"other")]);
        let (manager, paths) =
            local_locked_fixture(directory.path(), &[("gh", first), ("other", second)]).await;
        let before = dekopon_test_support::snapshot_tree(&paths.store);
        let lock = fs::read(&paths.lock_file).unwrap();
        let out = directory.path().join("out");
        let rows = manager.skills(&out).await.unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| (
                    row.provider.as_str(),
                    row.skill.as_str(),
                    row.files,
                    row.bytes
                ))
                .collect::<Vec<_>>(),
            vec![
                ("gh", "gh", 2, 15),
                ("gh", "gh-review", 1, 6),
                ("other", "other", 1, 5)
            ]
        );
        let tree = dekopon_test_support::snapshot_tree(&out);
        let files = tree
            .iter()
            .filter(|entry| !entry.is_dir)
            .map(|entry| (entry.relative.to_str().unwrap(), entry.contents.as_slice()))
            .collect::<Vec<_>>();
        assert_eq!(
            files,
            vec![
                ("gh/SKILL.md", &b"skill\r\n"[..]),
                ("gh/references/a", &b"resource"[..]),
                ("gh-review/SKILL.md", &b"review"[..]),
                ("other/SKILL.md", &b"other"[..])
            ]
        );
        assert!(
            tree.iter()
                .all(|entry| entry.mode & 0o777 == if entry.is_dir { 0o755 } else { 0o644 })
        );
        assert_eq!(fs::metadata(&out).unwrap().mode() & 0o777, 0o755);
        let again = directory.path().join("again");
        assert_eq!(manager.skills(&again).await.unwrap(), rows);
        let again_tree = dekopon_test_support::snapshot_tree(&again);
        assert_eq!(again_tree, tree);
        assert_eq!(dekopon_test_support::snapshot_tree(&paths.store), before);
        assert_eq!(fs::read(&paths.lock_file).unwrap(), lock);
    }

    #[tokio::test]
    async fn skill_digest_covers_file_paths_and_payloads() {
        let mut digests = BTreeSet::new();
        for (path, payload) in [
            ("gh/a", &b"first"[..]),
            ("gh/b", &b"first"[..]),
            ("gh/a", &b"other"[..]),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let (manager, _) = local_locked_fixture(
                directory.path(),
                &[(
                    "gh",
                    skill_component(&[("gh/SKILL.md", b"s"), (path, payload)]),
                )],
            )
            .await;
            let rows = manager.skills(&directory.path().join("out")).await.unwrap();
            assert!(digests.insert(rows[0].sha256.clone()));
        }
    }

    #[tokio::test]
    async fn duplicate_provider_skill_names_refuse_before_writing() {
        let directory = tempfile::tempdir().unwrap();
        let component = skill_component(&[("gh-review/SKILL.md", b"review")]);
        let (manager, _) = local_locked_fixture(
            directory.path(),
            &[("gh", component.clone()), ("gh-review", component)],
        )
        .await;
        let out = directory.path().join("out");
        fs::create_dir(&out).unwrap();
        let before = dekopon_test_support::snapshot_tree(&out);
        assert!(matches!(
            manager.skills(&out).await,
            Err(ProviderManagerError::DuplicateSkill { .. })
        ));
        assert_eq!(dekopon_test_support::snapshot_tree(&out), before);
    }

    #[tokio::test]
    async fn nonempty_skill_output_is_preserved() {
        let directory = tempfile::tempdir().unwrap();
        let (manager, _) = local_locked_fixture(
            directory.path(),
            &[("gh", skill_component(&[("gh/SKILL.md", b"s")]))],
        )
        .await;
        let out = directory.path().join("out");
        fs::create_dir(&out).unwrap();
        fs::write(out.join("keep"), b"keep").unwrap();
        let before = dekopon_test_support::snapshot_tree(&out);
        assert!(matches!(
            manager.skills(&out).await,
            Err(ProviderManagerError::SkillOutputNotEmpty { .. })
        ));
        assert_eq!(dekopon_test_support::snapshot_tree(&out), before);
    }

    #[tokio::test]
    async fn mismatched_locked_blob_refuses_before_writing() {
        let directory = tempfile::tempdir().unwrap();
        let (manager, paths) = local_locked_fixture(
            directory.path(),
            &[("gh", skill_component(&[("gh/SKILL.md", b"s")]))],
        )
        .await;
        let source = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
            .await
            .unwrap()
            .remove(0);
        let mut bytes = fs::read(source.path()).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(source.path(), bytes).unwrap();
        let out = directory.path().join("out");
        fs::create_dir(&out).unwrap();
        let before = dekopon_test_support::snapshot_tree(&out);
        assert!(matches!(
            manager.skills(&out).await,
            Err(ProviderManagerError::Host(
                BrokerHostError::ArtifactDigestMismatch { .. }
            ))
        ));
        assert_eq!(dekopon_test_support::snapshot_tree(&out), before);
    }

    async fn boot_locked(paths: &ProviderManagerPaths) {
        let sources = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
            .await
            .expect("locked sources");
        BrokerProviderRegistry::load_locked_with_options(
            sources,
            BrokerHostLimits::default(),
            None,
            &BrokerHostOptions {
                cwasm_dir: Some(paths.store.join("cwasm")),
                ..Default::default()
            },
        )
        .await
        .expect("broker maps every compiled component");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn precompile_then_boot_maps_every_component_without_compiling() {
        let directory = tempfile::tempdir().expect("fixture");
        let (manager, paths) =
            local_precompile_fixture(directory.path(), &["cli-probe", "clock-probe"]).await;
        use tracing::instrument::WithSubscriber as _;
        use tracing_subscriber::prelude::*;
        let capture = dekopon_test_support::CaptureLayer::new();
        let cold = manager
            .precompile()
            .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
            .await
            .expect("cold precompile");
        #[cfg(target_os = "linux")]
        {
            assert!(
                serde_json::to_value(&cold).expect("JSON report")["peakRssBytes"]
                    .as_u64()
                    .expect("RSS number")
                    > 0
            );
            let records = capture.records();
            let span = records
                .iter()
                .find(|record| {
                    matches!(
                        record,
                        dekopon_test_support::Record::Span {
                            name: "provider.precompile",
                            ..
                        }
                    ) && record.field("peak_rss_bytes").is_some()
                })
                .expect("precompile span");
            assert!(
                span.field("peak_rss_bytes")
                    .expect("RSS attribute")
                    .parse::<u64>()
                    .expect("integer RSS")
                    > 0
            );
        }
        assert_eq!((cold.providers, cold.compiled, cold.repaired), (2, 2, 0));
        let warm = manager.precompile().await.expect("warm precompile");
        let mut json = serde_json::to_value(&warm).expect("JSON report");
        let peak = json
            .as_object_mut()
            .expect("report object")
            .remove("peakRssBytes")
            .expect("RSS key always present");
        #[cfg(target_os = "linux")]
        assert!(peak.as_u64().expect("RSS number") > 0);
        #[cfg(not(target_os = "linux"))]
        assert!(peak.is_null());
        assert_eq!(
            json,
            serde_json::json!({
                "providers": 2, "compiled": 0, "repaired": 0,
                "removedFiles": 0, "removedBytes": 0,
            })
        );
        let sources = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
            .await
            .expect("sources");
        let probe = sync_compile_probe();
        for source in &sources {
            probe.lock().stages.insert(source.path().to_owned(), 0);
        }
        boot_locked(&paths).await;
        for source in &sources {
            assert_eq!(
                probe.lock().stages.remove(source.path()),
                Some(0),
                "boot must not compile {}",
                source.path().display()
            );
        }
    }

    #[tokio::test]
    async fn check_loads_cached_components_and_compiles_only_when_needed() {
        use crate::tests::write_owner_only;

        for (seeded, compile_on_load, expected) in
            [(2, false, [0, 0]), (1, false, [0, 1]), (2, true, [1, 1])]
        {
            let directory = tempfile::tempdir().expect("candidate store");
            let (_, paths) =
                local_precompile_fixture(directory.path(), &["cli-probe", "clock-probe"]).await;
            let uid = socket::current_uid();
            let lock = load_lock(&paths.lock_file, uid)
                .await
                .expect("fixture lock");
            let provider_set = directory.path().join("providers.yaml");
            write_set(
                &provider_set,
                &lock
                    .providers
                    .into_iter()
                    .map(|provider| provider.source)
                    .collect::<Vec<_>>(),
            );
            let sources = load_locked_sources(&paths.lock_file, &paths.store, uid)
                .await
                .expect("candidate sources");
            dekopon_broker_host::precompile(sources[..seeded].to_vec(), paths.store.join("cwasm"))
                .await
                .expect("seed compiled cache");

            let config = directory.path().join("broker.yaml");
            write_owner_only(
                &config,
                &serde_json::to_vec(&serde_json::json!({
                    "apiVersion": crate::config::CONFIG_API_VERSION,
                    "socketPath": "broker.sock",
                    "providerSet": {"lockPath": "runtime.lock.yaml", "storePath": "runtime-store"},
                    "compileOnLoad": compile_on_load,
                }))
                .expect("encode broker config"),
            );
            let orphan = plant_blob(&paths.store, b"orphan");
            let probe = sync_compile_probe();
            for source in &sources {
                probe.lock().stages.insert(source.path().to_owned(), 0);
            }
            let report = crate::check(
                &config,
                Some(crate::CheckProviders {
                    provider_set,
                    store: directory.path().to_owned(),
                    download_concurrency: crate::DEFAULT_DOWNLOAD_CONCURRENCY,
                    verification: crate::ProviderVerification::Strict,
                }),
                None,
            )
            .await;
            let counts = sources
                .iter()
                .map(|source| {
                    probe
                        .lock()
                        .stages
                        .remove(source.path())
                        .expect("tracked source")
                })
                .collect::<Vec<_>>();
            assert!(report.problems.is_empty(), "{report:?}");
            assert_eq!(
                counts, expected,
                "seeded: {seeded}, compileOnLoad: {compile_on_load}"
            );
            assert!(!orphan.exists(), "check removes an unreferenced blob");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn precompile_repairs_a_truncated_object_and_a_dangling_index() {
        let directory = tempfile::tempdir().expect("fixture");
        let (manager, paths) =
            local_precompile_fixture(directory.path(), &["cli-probe", "clock-probe"]).await;
        manager.precompile().await.expect("populate cache");
        let root = paths.store.join("cwasm/v1");
        let indexes = fs::read_dir(&root)
            .expect("generations")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| path.is_dir() && path.file_name().is_some_and(|name| name != "sha256"))
            .expect("current generation");
        let mut indexes = fs::read_dir(indexes)
            .expect("indexes")
            .map(|entry| entry.expect("entry").path())
            .collect::<Vec<_>>();
        indexes.sort();
        assert_eq!(indexes.len(), 2);
        let objects = indexes
            .iter()
            .map(|path| {
                let entry: serde_json::Value =
                    serde_json::from_slice(&fs::read(path).expect("index")).expect("entry");
                root.join("sha256").join(format!(
                    "{}.cwasm",
                    entry["sha256"].as_str().expect("digest")
                ))
            })
            .collect::<Vec<_>>();
        let bytes = fs::read(&objects[0]).expect("compiled bytes");
        fs::write(&objects[0], &bytes[..bytes.len() / 2]).expect("truncate first object");
        fs::remove_file(&objects[1]).expect("dangling second index");
        let repaired = manager.precompile().await.expect("repair both faults");
        assert_eq!((repaired.compiled, repaired.repaired), (2, 2));
        boot_locked(&paths).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn precompile_replaces_a_short_object_left_at_its_own_address() {
        let directory = tempfile::tempdir().expect("fixture");
        let (manager, paths) = local_precompile_fixture(directory.path(), &["cli-probe"]).await;
        manager.precompile().await.expect("populate cache");
        let root = paths.store.join("cwasm/v1");
        let generation = fs::read_dir(&root)
            .expect("generations")
            .map(|entry| entry.expect("entry").path())
            .find(|path| path.is_dir() && path.file_name().is_some_and(|name| name != "sha256"))
            .expect("current generation");
        let index = fs::read_dir(generation)
            .expect("indexes")
            .next()
            .expect("index")
            .expect("entry")
            .path();
        let entry: serde_json::Value =
            serde_json::from_slice(&fs::read(&index).expect("index")).expect("entry");
        let object = root.join("sha256").join(format!(
            "{}.cwasm",
            entry["sha256"].as_str().expect("digest")
        ));
        let bytes = fs::read(&object).expect("compiled bytes");
        fs::write(&object, &bytes[..bytes.len() / 2]).expect("power cut leaves short object");
        fs::remove_file(&index).expect("index not published");
        let report = manager.precompile().await.expect("repair short object");
        assert_eq!((report.compiled, report.repaired), (1, 1));
        boot_locked(&paths).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn precompile_refuses_a_component_whose_declared_id_differs_from_its_lock() {
        let directory = tempfile::tempdir().expect("fixture");
        let (manager, _) = local_locked_fixture(
            directory.path(),
            &[("clock-probe", example_component("cli-probe"))],
        )
        .await;
        assert!(matches!(
            manager.precompile().await,
            Err(ProviderManagerError::Host(
                BrokerHostError::ProviderIdentityMismatch { .. }
            ))
        ));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn precompile_does_not_prune_after_a_source_failure() {
        let directory = tempfile::tempdir().expect("fixture");
        let (manager, paths) = local_precompile_fixture(directory.path(), &["cli-probe"]).await;
        manager.precompile().await.expect("populate cache");
        let stale = paths.store.join("cwasm/v1/old-engine/stale.json");
        fs::create_dir_all(stale.parent().expect("parent")).expect("old generation");
        fs::write(&stale, b"stale").expect("old index");
        let source = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
            .await
            .expect("sources")
            .remove(0);
        fs::write(source.path(), b"damaged").expect("damage blob");
        assert!(matches!(
            manager.precompile().await,
            Err(ProviderManagerError::Host(
                BrokerHostError::ArtifactSizeMismatch { .. }
            ))
        ));
        assert!(
            stale.exists(),
            "failed publish leaves the old generation untouched"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn precompile_refuses_while_sync_holds_the_store() {
        let directory = tempfile::tempdir().expect("fixture");
        let (manager, paths) = local_precompile_fixture(directory.path(), &["cli-probe"]).await;
        let store = ProviderStore::open(&paths.store, socket::current_uid(), false).expect("store");
        let _owner = store.lock().expect("sync owns store");
        assert!(matches!(
            manager.precompile().await,
            Err(ProviderManagerError::OperationInProgress { .. })
        ));
    }

    #[test]
    fn exact_sources_require_a_registry_and_selector() {
        assert!(ParsedSource::parse("ghcr.io/org/provider:1.2.3").is_ok());
        assert!(
            ParsedSource::parse(
                "ghcr.io/org/provider@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            )
            .is_ok()
        );
        assert!(ParsedSource::parse("127.0.0.1:5000/org/provider:test").is_ok());
        assert!(ParsedSource::parse("org/provider:1.2.3").is_err());
        assert!(ParsedSource::parse("ghcr.io/org/provider").is_err());
        assert!(ParsedSource::parse("ghcr.io/Org/provider:1.2.3").is_err());
        assert!(ParsedSource::parse("https://ghcr.io/org/provider:1.2.3").is_err());
    }

    #[test]
    fn bearer_challenge_parsing_preserves_required_fields() {
        let challenge = parse_bearer_challenge(
            r#"Bearer realm="https://ghcr.io/token",service="ghcr.io",scope="repository:org/provider:pull""#,
        )
        .expect("challenge parses");
        assert_eq!(challenge.realm, "https://ghcr.io/token");
        assert_eq!(challenge.service.as_deref(), Some("ghcr.io"));
        assert_eq!(
            challenge.scope.as_deref(),
            Some("repository:org/provider:pull")
        );
    }

    #[test]
    fn a_negative_layer_size_is_reported_as_itself() {
        let manifest: OciProviderManifest = serde_json::from_value(serde_json::json!({
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST_MEDIA_TYPE,
            "artifactType": PROVIDER_ARTIFACT_TYPE,
            "config": {
                "mediaType": OCI_EMPTY_CONFIG_MEDIA_TYPE,
                "digest": OCI_EMPTY_CONFIG_DIGEST,
                "size": 2,
                "data": OCI_EMPTY_CONFIG_DATA
            },
            "layers": [{
                "mediaType": PROVIDER_LAYER_MEDIA_TYPE,
                "digest": OCI_EMPTY_CONFIG_DIGEST,
                "size": -4096
            }]
        }))
        .expect("manifest fixture decodes");

        let Err(error) = validate_manifest(&manifest) else {
            panic!("a negative size is refused");
        };
        let rendered = error.to_string();
        assert!(rendered.contains("-4096"), "{rendered}");
        assert!(!rendered.contains("is 0 bytes"), "{rendered}");
    }

    #[test]
    fn malformed_authentication_input_never_reaches_rendered_errors() {
        let sentinel = "registry-secret-sentinel";
        let challenge = format!(r#"Bearer realm="unterminated-{sentinel}"#);
        let error = parse_bearer_challenge(&challenge).expect_err("challenge is malformed");
        assert!(!error.to_string().contains(sentinel));
        assert!(!format!("{error:?}").contains(sentinel));

        let realm = Url::parse(&format!("file:///{sentinel}?token={sentinel}"))
            .expect("syntactically valid hostless URL");
        let error = url_authority(&realm).expect_err("hostless realm fails");
        assert!(!error.to_string().contains(sentinel));
        assert!(!format!("{error:?}").contains(sentinel));
    }

    #[tokio::test]
    async fn request_errors_strip_registry_urls_from_the_complete_source_chain() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve port");
        let authority = listener.local_addr().expect("reserved address");
        drop(listener);
        let registry = RegistryClient::new(vec![authority.to_string()], None).expect("client");
        let sentinel = "request-secret-sentinel";
        let url = Url::parse(&format!("http://{authority}/{sentinel}?token={sentinel}"))
            .expect("request URL");
        let error = registry
            .send_request(Method::GET, url, None, None, RegistryOperation::Manifest)
            .await
            .expect_err("closed port refuses request");
        let mut rendered = error.to_string();
        let mut source = std::error::Error::source(&error);
        while let Some(current) = source {
            use std::fmt::Write as _;
            write!(&mut rendered, ": {current}").expect("write error chain");
            source = current.source();
        }
        assert!(!rendered.contains(sentinel), "{rendered}");
    }

    #[test]
    fn redirect_policy_rejects_downgrades_except_exact_loopback_opt_ins() {
        let plaintext = BTreeSet::from(["127.0.0.1:5000".to_owned()]);
        assert!(redirect_target_allowed(
            &Url::parse("https://cdn.example/provider.wasm").expect("HTTPS target"),
            &plaintext
        ));
        assert!(!redirect_target_allowed(
            &Url::parse("http://registry.example/provider.wasm").expect("HTTP target"),
            &plaintext
        ));
        assert!(!redirect_target_allowed(
            &Url::parse("http://127.0.0.1:5001/provider.wasm").expect("wrong loopback target"),
            &plaintext
        ));
        assert!(redirect_target_allowed(
            &Url::parse("http://127.0.0.1:5000/provider.wasm").expect("allowed loopback target"),
            &plaintext
        ));
    }

    #[tokio::test]
    async fn cross_authority_redirects_strip_bearer_tokens_and_loops_are_bounded() {
        let saw_authorization = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("target listener");
        let target_authority = target_listener.local_addr().expect("target address");
        let target_saw_authorization = Arc::clone(&saw_authorization);
        let target_task = tokio::spawn(async move {
            axum::serve(
                target_listener,
                Router::new()
                    .route("/target", get(redirect_target))
                    .with_state(target_saw_authorization),
            )
            .await
        });

        let source_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("source listener");
        let source_authority = source_listener.local_addr().expect("source address");
        let source_task = tokio::spawn(async move {
            axum::serve(
                source_listener,
                Router::new()
                    .route("/source", get(redirect_source))
                    .with_state(RedirectState {
                        location: format!("http://{target_authority}/target"),
                    }),
            )
            .await
        });
        let client = RegistryClient::new(
            vec![source_authority.to_string(), target_authority.to_string()],
            None,
        )
        .expect("redirect client");
        let response = client
            .send_request(
                Method::GET,
                Url::parse(&format!("http://{source_authority}/source")).expect("source URL"),
                None,
                Some(&RegistryToken("bearer-secret-sentinel".to_owned())),
                RegistryOperation::Blob,
            )
            .await
            .expect("approved cross-authority redirect follows");
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            !saw_authorization.load(Ordering::Relaxed),
            "reqwest must strip Authorization when redirect authority changes"
        );

        source_task.abort();
        target_task.abort();
        assert!(
            source_task
                .await
                .expect_err("source task cancelled")
                .is_cancelled()
        );
        assert!(
            target_task
                .await
                .expect_err("target task cancelled")
                .is_cancelled()
        );

        let loop_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("loop listener");
        let loop_authority = loop_listener.local_addr().expect("loop address");
        let loop_task = tokio::spawn(async move {
            axum::serve(
                loop_listener,
                Router::new()
                    .route("/loop", get(redirect_source))
                    .with_state(RedirectState {
                        location: format!("http://{loop_authority}/loop"),
                    }),
            )
            .await
        });
        let client =
            RegistryClient::new(vec![loop_authority.to_string()], None).expect("loop client");
        let error = client
            .send_request(
                Method::GET,
                Url::parse(&format!("http://{loop_authority}/loop")).expect("loop URL"),
                None,
                None,
                RegistryOperation::Manifest,
            )
            .await
            .expect_err("redirect loop reaches the hard hop ceiling");
        assert!(matches!(
            error,
            ProviderManagerError::RegistryTransport { .. }
        ));
        loop_task.abort();
        assert!(
            loop_task
                .await
                .expect_err("loop task cancelled")
                .is_cancelled()
        );
    }

    #[test]
    fn lock_encoding_is_sorted_stable_and_timestamp_free() {
        let lock = ProviderLock {
            api_version: ProviderLockApiVersion::V1Alpha1,
            providers: vec![
                LockedProvider {
                    source: "ghcr.io/org/z:1.0.0".to_owned(),
                    resolved_version: Some("1.0.0".parse().expect("version")),
                    manifest_digest: format!("sha256:{}", "1".repeat(64)),
                    component_digest: format!("sha256:{}", "2".repeat(64)),
                    component_bytes: 12,
                    provider_id: "z".parse().expect("provider"),
                    access: None,
                },
                LockedProvider {
                    source: "ghcr.io/org/a@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                    resolved_version: None,
                    manifest_digest: format!("sha256:{}", "a".repeat(64)),
                    component_digest: format!("sha256:{}", "b".repeat(64)),
                    component_bytes: 34,
                    provider_id: "a".parse().expect("provider"),
                    access: None,
                },
            ],
        };
        let first = encode_lock(&lock).expect("lock encodes");
        let second = encode_lock(&lock).expect("lock encodes identically");
        assert_eq!(first, second);
        let text = String::from_utf8(first).expect("YAML is UTF-8");
        assert!(text.find("providerId: a").unwrap() < text.find("providerId: z").unwrap());
        assert!(!text.to_ascii_lowercase().contains("time"));
        assert!(text.ends_with('\n'));
    }

    #[test]
    fn lock_rejects_duplicate_sources_and_provider_ids() {
        let source = "ghcr.io/org/provider:1.0.0".to_owned();
        let provider = LockedProvider {
            source: source.clone(),
            resolved_version: Some("1.0.0".parse().expect("version")),
            manifest_digest: format!("sha256:{}", "1".repeat(64)),
            component_digest: format!("sha256:{}", "2".repeat(64)),
            component_bytes: 12,
            provider_id: "same".parse().expect("provider"),
            access: None,
        };
        let lock = ProviderLock {
            api_version: ProviderLockApiVersion::V1Alpha1,
            providers: vec![provider.clone(), provider],
        };
        let error = validate_lock_shape(&lock).expect_err("duplicates conflict");
        let ProviderManagerError::StateConflicts { problems } = error else {
            panic!("unexpected error: {error}");
        };
        assert_eq!(problems.len(), 3, "{problems:?}");
        assert!(problems.iter().any(|problem| problem.contains("source")));
        assert!(
            problems
                .iter()
                .any(|problem| problem.contains("repository"))
        );
        assert!(
            problems
                .iter()
                .any(|problem| problem.contains("provider ID"))
        );
    }

    #[test]
    fn lock_binds_digest_sources_and_resolved_versions() {
        let base = LockedProvider {
            source: format!("ghcr.io/org/provider@sha256:{}", "a".repeat(64)),
            resolved_version: None,
            manifest_digest: format!("sha256:{}", "b".repeat(64)),
            component_digest: format!("sha256:{}", "c".repeat(64)),
            component_bytes: 12,
            provider_id: "provider".parse().expect("provider ID"),
            access: None,
        };
        let lock = ProviderLock {
            api_version: ProviderLockApiVersion::V1Alpha1,
            providers: vec![base.clone()],
        };
        assert!(matches!(
            validate_lock_shape(&lock),
            Err(ProviderManagerError::DigestMismatch { reason, .. }) if reason == MANIFEST_DIGEST_MISMATCH
        ));

        let mut tagged = base;
        tagged.source = "ghcr.io/org/provider:1.2.3".to_owned();
        tagged.manifest_digest = format!("sha256:{}", "d".repeat(64));
        tagged.resolved_version = Some("1.2.4".parse().expect("version"));
        let lock = ProviderLock {
            api_version: ProviderLockApiVersion::V1Alpha1,
            providers: vec![tagged],
        };
        assert!(matches!(
            validate_lock_shape(&lock),
            Err(ProviderManagerError::LockMismatch { reason, .. }) if reason == RESOLVED_VERSION_MISMATCH
        ));
    }

    #[test]
    fn an_alias_bomb_provider_state_file_is_refused_as_expansion() {
        assert!(matches!(
            ProviderManagerError::decode_yaml::<serde_yaml::Value>(
                Path::new("providers.lock"),
                crate::config::alias_bomb().as_bytes(),
                "provider lock is not strict valid YAML",
            ),
            Err(ProviderManagerError::Expansion { path, .. }) if path == Path::new("providers.lock")
        ));
    }

    #[test]
    fn strict_yaml_rejects_unknown_fields() {
        let error = serde_yaml::from_str::<ProviderSet>(
            r#"
apiVersion: dekopon.dev/provider-set/v1alpha1
providers:
  - source: ghcr.io/org/provider:1.0.0
    typo: true
"#,
        )
        .expect_err("unknown desired field fails");
        assert!(error.to_string().contains("unknown field"));

        let duplicate = serde_yaml::from_str::<ProviderSet>(
            r#"
apiVersion: dekopon.dev/provider-set/v1alpha1
providers:
  - source: ghcr.io/org/provider:1.0.0
    source: ghcr.io/org/provider:2.0.0
"#,
        )
        .expect_err("duplicate mapping key fails");
        assert!(duplicate.to_string().contains("duplicate field"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sync_pins_tags_and_locked_sync_fetches_only_missing_blobs() {
        let registry = TestRegistry::start(cli_probe_component()).await;
        let directory = tempfile::tempdir().expect("manager fixture");
        let source = format!("{}/test/provider:1.0.0", registry.authority);
        let (manager, _paths) =
            test_manager(directory.path(), &registry.authority, &[source]).await;

        let first = manager
            .sync()
            .await
            .expect("first sync resolves and fetches");
        assert_eq!(first.providers, 1);
        assert_eq!(first.fetched, 1);
        assert!(first.lock_changed);
        assert_eq!(registry.state.manifests.load(Ordering::Relaxed), 1);
        assert_eq!(registry.state.blobs.load(Ordering::Relaxed), 1);

        let second = manager
            .sync()
            .await
            .expect("unchanged exact tag stays pinned");
        assert_eq!(second.fetched, 0);
        assert!(!second.lock_changed);
        assert_eq!(
            registry.state.manifests.load(Ordering::Relaxed),
            1,
            "an unchanged exact tag is not resolved again"
        );
        assert_eq!(registry.state.blobs.load(Ordering::Relaxed), 1);

        let status = manager.list().await.expect("offline list");
        assert_eq!(status.len(), 1);
        assert_eq!(status[0].local_status, "verified");
        assert!(status[0].local_reason.is_none());
        fs::remove_file(&status[0].path).expect("remove installed blob");
        let locked = manager
            .sync_locked()
            .await
            .expect("locked sync materializes by component digest");
        assert_eq!(locked.fetched, 1);
        assert!(!locked.lock_changed);
        assert_eq!(
            registry.state.manifests.load(Ordering::Relaxed),
            1,
            "locked sync must not fetch a tag manifest"
        );
        assert_eq!(registry.state.blobs.load(Ordering::Relaxed), 2);

        registry.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn manifest_digest_sources_lock_the_selected_manifest_identity() {
        let registry = TestRegistry::start(cli_probe_component()).await;
        let directory = tempfile::tempdir().expect("manager fixture");
        let source = format!(
            "{}/test/provider@{}",
            registry.authority, registry.state.manifest_digest
        );
        let (manager, paths) = test_manager(directory.path(), &registry.authority, &[source]).await;
        manager.sync().await.expect("digest source syncs");
        let lock = load_lock(&paths.lock_file, socket::current_uid())
            .await
            .expect("load generated lock");
        assert_eq!(
            lock.providers[0].manifest_digest,
            registry.state.manifest_digest
        );
        assert!(lock.providers[0].resolved_version.is_none());
        registry.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn precompile_rejects_missing_insecure_linked_and_symlinked_blobs() {
        use std::os::unix::fs::symlink;

        let registry = TestRegistry::start(cli_probe_component()).await;
        let directory = tempfile::tempdir().expect("manager fixture");
        let source = format!("{}/test/provider:1.0.0", registry.authority);
        let (manager, _paths) =
            test_manager(directory.path(), &registry.authority, &[source]).await;
        manager.sync().await.expect("provider activates");
        let blob = manager.list().await.expect("list")[0].path.clone();
        let bytes = fs::read(&blob).expect("read blob fixture");

        fs::set_permissions(&blob, fs::Permissions::from_mode(0o666)).expect("loosen blob");
        let status = manager.list().await.expect("list insecure blob");
        assert_eq!(status[0].local_status, "invalid");
        assert_eq!(status[0].local_reason.as_deref(), Some("insecure-metadata"));
        assert!(matches!(
            manager.precompile().await,
            Err(ProviderManagerError::FileSecurity { .. })
        ));
        fs::set_permissions(&blob, fs::Permissions::from_mode(0o600)).expect("restore blob");

        let hard_link = blob.with_extension("hard-link");
        fs::hard_link(&blob, &hard_link).expect("hard-link blob");
        assert!(matches!(
            manager.precompile().await,
            Err(ProviderManagerError::FileSecurity { .. })
        ));
        fs::remove_file(&hard_link).expect("remove hard link");

        let target = blob.with_extension("target");
        fs::write(&target, &bytes).expect("write symlink target");
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).expect("secure target");
        fs::remove_file(&blob).expect("remove blob for symlink");
        symlink(&target, &blob).expect("symlink blob");
        assert!(matches!(
            manager.precompile().await,
            Err(ProviderManagerError::FileSecurity { .. })
        ));
        fs::remove_file(&blob).expect("remove symlink");
        fs::write(&blob, &bytes).expect("restore blob");
        fs::set_permissions(&blob, fs::Permissions::from_mode(0o600)).expect("secure blob");
        fs::remove_file(&target).expect("remove target");

        fs::remove_file(&blob).expect("remove blob");
        let status = manager.list().await.expect("list missing blob");
        assert_eq!(status[0].local_status, "missing");
        assert_eq!(status[0].local_reason.as_deref(), Some("not-installed"));
        assert!(matches!(
            manager.precompile().await,
            Err(ProviderManagerError::FileSecurity { .. })
        ));

        registry.stop().await;
    }

    async fn update_manager(
        directory: &Path,
        registry: &TestRegistry,
        version: u32,
    ) -> ProviderManager {
        test_manager(
            directory,
            &registry.authority,
            &[format!(
                "{}/test/provider:{version}.0.0",
                registry.authority
            )],
        )
        .await
        .0
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_kept_check_store_can_validate_new_imports_before_installation_approval() {
        let check = tempfile::tempdir().unwrap();
        let installed = tempfile::tempdir().unwrap();
        let original = TestRegistry::start(cli_probe_component()).await;
        let first = update_manager(check.path(), &original, 1)
            .await
            .sync_for_check(crate::DEFAULT_DOWNLOAD_CONCURRENCY, None)
            .await
            .unwrap();
        assert_eq!(first.access, AccessComparison::NoPreviousLock);
        update_manager(installed.path(), &original, 1)
            .await
            .sync()
            .await
            .unwrap();
        original.stop().await;

        let spawn = TestRegistry::start(fs::read(spawn_component::component()).unwrap()).await;
        let candidate = update_manager(check.path(), &spawn, 2).await;
        let update = update_manager(installed.path(), &spawn, 2).await;
        let checked = candidate
            .sync_for_check(crate::DEFAULT_DOWNLOAD_CONCURRENCY, None)
            .await
            .unwrap();
        assert!(checked.lock_changed);
        candidate.precompile().await.unwrap();
        let refusal = update.sync().await.unwrap_err();
        let ProviderManagerError::AccessChanged { changes, approval } = refusal else {
            panic!("{refusal:?}");
        };
        assert_eq!(
            changes,
            ["cli-probe adds host import dekopon:spawn/run@0.1.0"]
        );
        assert_eq!(
            checked.access,
            AccessComparison::Changed {
                changes,
                approval: approval.clone(),
            }
        );
        update.sync_accepting(&approval).await.unwrap();
        assert_eq!(
            fs::read(&candidate.paths.lock_file).unwrap(),
            fs::read(&update.paths.lock_file).unwrap()
        );
        spawn.stop().await;

        let bump = TestRegistry::start(
            fs::read(spawn_component::component_for("printf updated")).unwrap(),
        )
        .await;
        let checked = update_manager(check.path(), &bump, 3)
            .await
            .sync_for_check(crate::DEFAULT_DOWNLOAD_CONCURRENCY, None)
            .await
            .unwrap();
        assert!(checked.lock_changed);
        assert_eq!(checked.access, AccessComparison::Unchanged);
        bump.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_check_reports_a_relabel_and_survives_a_baseline_it_cannot_read() {
        for baseline_present in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let writes = spawn_component::component_with_effects(
                spawn_component::SCRIPT,
                EffectKind::ReadOnly,
                EffectKind::ExternalWrite,
            );
            local_locked_fixture(
                directory.path(),
                &[("cli-probe", fs::read(writes).unwrap())],
            )
            .await;
            let reads = spawn_component::component_with_effects(
                spawn_component::SCRIPT,
                EffectKind::ReadOnly,
                EffectKind::ReadOnly,
            );
            let registry = TestRegistry::start(fs::read(reads).unwrap()).await;
            let update = update_manager(directory.path(), &registry, 2).await;
            if !baseline_present {
                fs::remove_file(update.list().await.unwrap().remove(0).path).unwrap();
            }
            let checked = update
                .sync_for_check(crate::DEFAULT_DOWNLOAD_CONCURRENCY, None)
                .await
                .unwrap();
            assert!(checked.lock_changed);
            if baseline_present {
                assert!(
                    matches!(
                        &checked.access,
                        AccessComparison::Changed { changes, .. }
                            if changes == &["cli-probe changes cli-probe.write from external-write to read-only"]
                    ),
                    "{checked:?}"
                );
            } else {
                assert!(
                    matches!(&checked.access, AccessComparison::Failed { .. }),
                    "{checked:?}"
                );
            }
            registry.stop().await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refusing_spawn_preserves_the_installed_command_and_approval_is_specific() {
        let directory = tempfile::tempdir().unwrap();
        let original = TestRegistry::start(cli_probe_component()).await;
        let manager = update_manager(directory.path(), &original, 1).await;
        manager.sync().await.unwrap();
        original.stop().await;
        let paths = &manager.paths;
        let installed = fs::read(&paths.lock_file).unwrap();
        let lock = decode_lock(&paths.lock_file, &installed).unwrap();
        let access = lock.providers[0].access.as_ref().unwrap();
        assert_eq!(
            access.imports,
            BTreeSet::from(["dekopon:stdio/streams@0.1.0".to_owned()])
        );

        let spawn = TestRegistry::start(fs::read(spawn_component::component()).unwrap()).await;
        let update = update_manager(directory.path(), &spawn, 2).await;
        let refusal = update.sync().await.unwrap_err();
        let ProviderManagerError::AccessChanged { changes, approval } = &refusal else {
            panic!("{refusal:?}");
        };
        assert_eq!(
            changes,
            &["cli-probe adds host import dekopon:spawn/run@0.1.0"]
        );
        validate_digest(approval).unwrap();
        assert_eq!(fs::read(&paths.lock_file).unwrap(), installed);
        let sources = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
            .await
            .unwrap();
        let active = BrokerProviderRegistry::load_locked_with_options(
            sources,
            BrokerHostLimits::default(),
            None,
            &BrokerHostOptions {
                cwasm_dir: Some(paths.store.join("cwasm")),
                ..BrokerHostOptions::default()
            },
        )
        .await
        .unwrap();
        assert!(matches!(
            active
                .run_command("probe", &["--help".to_owned()], false)
                .await
                .unwrap(),
            dekopon_broker_host::CommandRunOutcome::Rendered { status: 0, .. }
        ));

        let changed = TestRegistry::start(
            fs::read(spawn_component::component_for("printf changed")).unwrap(),
        )
        .await;
        let other = update_manager(directory.path(), &changed, 2).await;
        assert!(matches!(
            other.sync_accepting(approval).await,
            Err(ProviderManagerError::AccessChanged { approval: different, .. }) if &different != approval
        ));
        changed.stop().await;

        let retry = update_manager(directory.path(), &spawn, 2).await;
        assert!(retry.sync_accepting(approval).await.unwrap().lock_changed);
        assert!(!retry.sync().await.unwrap().lock_changed);
        spawn.stop().await;

        let bump = TestRegistry::start(
            fs::read(spawn_component::component_for("printf updated")).unwrap(),
        )
        .await;
        let update = update_manager(directory.path(), &bump, 3).await;
        assert!(update.sync().await.unwrap().lock_changed);
        bump.stop().await;
        let accepted = fs::read(&paths.lock_file).unwrap();
        let relabeled = spawn_component::component_with_effects(
            "printf updated",
            EffectKind::ReadOnly,
            EffectKind::ReadOnly,
        );
        let relabeled = TestRegistry::start(fs::read(relabeled).unwrap()).await;
        let update = update_manager(directory.path(), &relabeled, 4).await;
        let refusal = update.sync_accepting(approval).await.unwrap_err();
        let ProviderManagerError::AccessChanged {
            changes,
            approval: next,
        } = refusal
        else {
            panic!("{refusal:?}");
        };
        assert_ne!(approval, &next);
        assert_eq!(
            changes,
            ["cli-probe changes cli-probe.write from external-write to read-only"]
        );
        assert_eq!(fs::read(&paths.lock_file).unwrap(), accepted);
        assert!(update.sync_accepting(&next).await.unwrap().lock_changed);
        relabeled.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn legacy_lock_uses_the_pinned_component_to_report_all_relabels() {
        let directory = tempfile::tempdir().unwrap();
        let writes = spawn_component::component_with_effects(
            spawn_component::SCRIPT,
            EffectKind::LocalWrite,
            EffectKind::ExternalWrite,
        );
        let (_, paths) = local_locked_fixture(
            directory.path(),
            &[("cli-probe", fs::read(writes).unwrap())],
        )
        .await;
        let original = fs::read(&paths.lock_file).unwrap();
        let reads = spawn_component::component_with_effects(
            spawn_component::SCRIPT,
            EffectKind::ReadOnly,
            EffectKind::ReadOnly,
        );
        let registry = TestRegistry::start(fs::read(reads).unwrap()).await;
        let update = update_manager(directory.path(), &registry, 2).await;
        let refusal = update.sync().await.unwrap_err();
        let ProviderManagerError::AccessChanged { changes, .. } = refusal else {
            panic!("{refusal:?}");
        };
        assert_eq!(
            changes,
            [
                "cli-probe changes cli-probe.upper from local-write to read-only",
                "cli-probe changes cli-probe.write from external-write to read-only",
            ]
        );
        let old = update.list().await.unwrap().remove(0);
        fs::remove_file(old.path).unwrap();
        assert!(matches!(
            update.sync().await,
            Err(ProviderManagerError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound
        ));
        assert_eq!(fs::read(&paths.lock_file).unwrap(), original);
        registry.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn failed_complete_set_validation_leaves_the_active_lock_unchanged() {
        let registry = TestRegistry::start(cli_probe_component()).await;
        let directory = tempfile::tempdir().expect("manager fixture");
        let first_source = format!("{}/one/provider:1.0.0", registry.authority);
        let second_source = format!("{}/two/provider:1.0.0", registry.authority);
        let (manager, paths) = test_manager(
            directory.path(),
            &registry.authority,
            std::slice::from_ref(&first_source),
        )
        .await;
        manager.sync().await.expect("initial provider activates");
        let active = fs::read(&paths.lock_file).expect("read active lock");

        write_set(
            paths.provider_set.as_deref().expect("provider set path"),
            &[first_source, second_source],
        );
        let error = manager
            .sync()
            .await
            .expect_err("two components declaring cli-probe conflict as one complete set");
        assert!(
            matches!(
                error,
                ProviderManagerError::Host(BrokerHostError::ConflictingProviders { .. })
            ),
            "{error:?}"
        );
        assert_eq!(
            fs::read(&paths.lock_file).expect("read retained lock"),
            active,
            "validation must finish before the activation lock is replaced"
        );

        registry.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_sync_that_replaces_a_provider_leaves_only_the_locked_blobs() {
        let first = TestRegistry::start(cli_probe_component()).await;
        let second = TestRegistry::start(example_component("clock-probe")).await;
        let directory = tempfile::tempdir().expect("manager fixture");
        let (manager, _) = test_manager(
            directory.path(),
            &first.authority,
            &[format!("{}/test/cli:1.0.0", first.authority)],
        )
        .await;
        manager.sync().await.expect("first provider activates");
        let (manager, paths) = test_manager(
            directory.path(),
            &second.authority,
            &[format!("{}/test/clock:1.0.0", second.authority)],
        )
        .await;
        let report = manager.sync().await.expect("replacement activates");
        assert!(report.lock_changed);
        assert_eq!(
            (
                report.removed_files,
                report.removed_bytes,
                report.removal_failures
            ),
            (1, cli_probe_component().len() as u64, 0)
        );
        let lock = load_lock(&paths.lock_file, socket::current_uid())
            .await
            .expect("lock");
        assert_eq!(
            blob_names(&paths.store),
            [format!(
                "{}.wasm",
                digest_hex(&lock.providers[0].component_digest).expect("digest")
            )]
        );
        first.stop().await;
        second.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_unreferenced_blob_goes_on_the_next_sync_and_other_files_stay() {
        let registry = TestRegistry::start(cli_probe_component()).await;
        let directory = tempfile::tempdir().expect("manager fixture");
        let source = format!("{}/test/provider:1.0.0", registry.authority);
        let (manager, paths) = test_manager(directory.path(), &registry.authority, &[source]).await;
        manager.sync().await.expect("provider activates");
        let sha256 = paths.store.join("blobs/sha256");
        let temporary = sha256.join(format!("{BLOB_TEMPORARY_PREFIX}abandoned"));
        let other = sha256.join("notes.txt");
        for path in [&temporary, &other] {
            fs::write(path, b"kept").expect("plant file");
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure file");
        }

        let orphan = plant_blob(&paths.store, b"orphan");
        let report = manager.sync().await.expect("unchanged sync");
        assert!(!report.lock_changed);
        assert_eq!(
            (
                report.removed_files,
                report.removed_bytes,
                report.removal_failures
            ),
            (1, 6, 0)
        );
        assert!(!orphan.exists());

        let orphan = plant_blob(&paths.store, b"locked orphan");
        let report = manager.sync_locked().await.expect("locked sync");
        assert_eq!(
            (
                report.removed_files,
                report.removed_bytes,
                report.removal_failures
            ),
            (1, 13, 0)
        );
        assert!(!orphan.exists());
        assert!(temporary.exists());
        assert!(other.exists());
        registry.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_check_sync_removes_an_unreferenced_blob_and_other_files_stay() {
        let registry = TestRegistry::start(cli_probe_component()).await;
        let directory = tempfile::tempdir().expect("manager fixture");
        let source = format!("{}/test/provider:1.0.0", registry.authority);
        let (manager, paths) = test_manager(directory.path(), &registry.authority, &[source]).await;
        manager
            .sync_for_check(NonZeroUsize::MIN, None)
            .await
            .expect("candidate syncs");
        let sha256 = paths.store.join("blobs/sha256");
        let temporary = sha256.join(format!("{BLOB_TEMPORARY_PREFIX}abandoned"));
        let other = sha256.join("notes.txt");
        for path in [&temporary, &other] {
            fs::write(path, b"kept").expect("plant file");
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure file");
        }

        let orphan = plant_blob(&paths.store, b"orphan");
        let report = manager
            .sync_for_check(NonZeroUsize::MIN, None)
            .await
            .expect("unchanged candidate syncs");
        assert_eq!(
            (
                report.removed_files,
                report.removed_bytes,
                report.removal_failures
            ),
            (1, 6, 0)
        );
        assert!(!orphan.exists());
        assert!(temporary.exists());
        assert!(other.exists());
        registry.stop().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_blob_that_cannot_be_removed_is_reported_and_the_new_lock_stays_active() {
        let registry = TestRegistry::start(cli_probe_component()).await;
        let directory = tempfile::tempdir().expect("manager fixture");
        let replacement = format!("{}/test/two:1.0.0", registry.authority);
        let (manager, paths) = test_manager(
            directory.path(),
            &registry.authority,
            &[format!("{}/test/one:1.0.0", registry.authority)],
        )
        .await;
        manager.sync().await.expect("first provider activates");
        let linked = plant_blob(&paths.store, b"hard-linked orphan");
        fs::hard_link(&linked, directory.path().join("second-link")).expect("hard-link orphan");
        let orphan = plant_blob(&paths.store, b"orphan");

        write_set(
            paths.provider_set.as_deref().expect("provider set path"),
            std::slice::from_ref(&replacement),
        );
        let report = manager
            .sync()
            .await
            .expect("a refused removal does not fail the sync");
        assert!(report.lock_changed);
        assert_eq!((report.removed_files, report.removal_failures), (1, 1));
        assert!(linked.exists());
        assert!(!orphan.exists());
        let lock = load_lock(&paths.lock_file, socket::current_uid())
            .await
            .expect("lock");
        assert_eq!(lock.providers[0].source, replacement);
        registry.stop().await;
    }

    #[test]
    fn store_lifetime_capacity_bounds_orphan_growth() {
        let directory = tempfile::tempdir().expect("store fixture");
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
            .expect("private fixture");
        let store =
            ProviderStore::open(&directory.path().join("store"), socket::current_uid(), true)
                .expect("store opens");
        for path in [&store.root, &store.root.join("blobs"), &store.sha256] {
            assert_eq!(
                fs::metadata(path)
                    .expect("store metadata")
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
        let orphan = store.sha256.join("stale.wasm");
        let file = fs::File::create(&orphan).expect("create sparse orphan");
        file.set_len(HARD_MAX_PROVIDER_STORE_BYTES)
            .expect("size sparse orphan");
        fs::set_permissions(&orphan, fs::Permissions::from_mode(0o600)).expect("secure orphan");
        assert!(matches!(
            store.ensure_capacity(1),
            Err(ProviderManagerError::StoreFull { .. })
        ));
    }

    #[test]
    fn store_reserves_bytes_and_slots_until_downloads_publish_or_drop() {
        let directory = tempfile::tempdir().expect("store fixture");
        let store =
            ProviderStore::open(&directory.path().join("store"), socket::current_uid(), true)
                .expect("store opens");
        let _operation = store.lock().unwrap();
        for occupied in [
            (0, HARD_MAX_PROVIDER_STORE_BYTES - 1),
            (HARD_MAX_PROVIDER_STORE_BLOBS - 1, 0),
        ] {
            store.usage.lock().occupied = Some(occupied);
            let first = store.ensure_capacity(1).unwrap().unwrap();
            assert!(store.ensure_capacity(1).unwrap().is_none());
            drop(first);
            store.ensure_capacity(1).unwrap().unwrap().published();
            assert!(matches!(
                store.ensure_capacity(1),
                Err(ProviderManagerError::StoreFull { .. })
            ));
        }
    }

    #[test]
    fn manager_operation_lock_serializes_competing_writers() {
        let directory = tempfile::tempdir().expect("lock fixture");
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
            .expect("private fixture");
        let lock_file = directory.path().join("providers.lock.yaml");
        let first = lock_activation(&lock_file, socket::current_uid()).expect("first owner");
        assert!(matches!(
            lock_activation(&lock_file, socket::current_uid()),
            Err(ProviderManagerError::OperationInProgress { .. })
        ));
        drop(first);
        let _next =
            lock_activation(&lock_file, socket::current_uid()).expect("lock releases on close");
    }

    #[tokio::test]
    async fn locked_sync_acquires_activation_ownership_before_reading_state() {
        let directory = tempfile::tempdir().expect("activation fixture");
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
            .expect("private fixture");
        let paths = ProviderManagerPaths {
            provider_set: Some(directory.path().join("missing-providers.yaml")),
            lock_file: directory.path().join("providers.lock.yaml"),
            store: directory.path().join("store"),
        };
        let manager = ProviderManager::new(ProviderManagerOptions {
            paths: paths.clone(),
            plaintext_loopback_registries: Vec::new(),
        })
        .await
        .expect("manager");
        let owner = lock_activation(&paths.lock_file, socket::current_uid()).expect("lock owner");
        assert!(matches!(
            manager.sync_locked().await,
            Err(ProviderManagerError::OperationInProgress { .. })
        ));
        drop(owner);
    }

    #[test]
    fn plaintext_is_limited_to_literal_loopback() {
        assert!(is_literal_loopback_registry("localhost:5000"));
        assert!(is_literal_loopback_registry("127.0.0.1:5000"));
        assert!(!is_literal_loopback_registry("registry.example.com"));
        assert!(!is_literal_loopback_registry("localhost.example.com:5000"));
    }
}
