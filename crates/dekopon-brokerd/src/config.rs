use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use dekopon_broker::{
    AgentCredentials, AttestorGrant, AuthenticatedContext, BrokerLimits, ChatMemory, ContextError,
    CredentialProblem,
};
use dekopon_broker_host::{
    BrokerHostLimits, BrokerHostOptions, DEFAULT_MAX_TOTAL_MEMORY_BYTES, LockedProviderSource,
    NonPublicHttpsAuthority, PlaintextHostError, PlaintextHosts,
};
use dekopon_broker_protocol::{
    DEFAULT_IO_TIMEOUT, DEFAULT_MAX_FRAME_BYTES, FrameLimits, ProtocolError,
    gateway_control::ConfigFile,
};
use dekopon_concurrency::offload;
use dekopon_core::{
    Actor, AgentId, CapabilityId, FileHygieneError, FileTier, GroupId,
    PROVIDER_COMPONENT_EXTENSION, PrincipalId, ProviderId, Subject,
    fragments::{self, FragmentConflict, FragmentError, MergeRules, Selection},
    projection::{Projection, ProjectionError},
    read_trusted_file,
    yaml::{self, YamlError},
};
use dekopon_storage_host::StorageLimits;
use dekopon_telemetry::{ExporterSettings, TelemetryError, Transport};
use rustls::pki_types::{CertificateDer, pem::PemObject as _};
use serde::Deserialize;

use crate::{
    capabilities::ProviderCapabilities,
    decode_refusal::{self, DecodeRefusal, known_key},
    lock_watch::LoadedLock,
};
use thiserror::Error;

pub use crate::HARD_MAX_PROVIDERS;
use crate::provider_manager;

pub const CONFIG_API_VERSION: &str = "dekopon.dev/brokerd/v1alpha1";
pub const HARD_MAX_CONFIG_BYTES: usize = 1024 * 1024;
pub const HARD_MAX_POLICY_BYTES: usize = 1024 * 1024;
pub const HARD_MAX_CONNECTIONS: usize = 1_024;
pub const MINIMUM_RESPONSE_OVERHEAD_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_CONNECTIONS: usize = 64;
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(120);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
pub enum ConfigApiVersion {
    #[serde(rename = "dekopon.dev/brokerd/v1alpha1")]
    V1Alpha1,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct BrokerdConfig {
    pub api_version: ConfigApiVersion,
    pub socket_path: PathBuf,
    #[serde(default)]
    pub secret_map_path: Option<PathBuf>,
    #[serde(default)]
    pub providers: Vec<PathBuf>,
    #[serde(default)]
    pub provider_set: Option<ManagedProviderSetConfig>,
    #[serde(default)]
    pub compile_on_load: bool,
    #[serde(default)]
    pub strict: bool,
    #[serde(default)]
    pub identities: Vec<PeerIdentity>,
    #[serde(default)]
    pub principals: BTreeMap<PrincipalId, PrincipalConfig>,
    #[serde(default)]
    pub agents: BTreeMap<AgentId, AgentBindingConfig>,
    #[serde(default)]
    pub policies_path: Option<PathBuf>,
    #[serde(default)]
    pub capabilities: BTreeMap<ProviderId, ProviderCapabilities>,
    #[serde(default)]
    pub provider_settings: BTreeMap<ProviderId, serde_json::Value>,
    #[serde(default)]
    pub http: HttpConfig,
    #[serde(default)]
    pub host_limits: HostLimitsConfig,
    #[serde(default)]
    pub broker_limits: BrokerLimits,
    #[serde(default)]
    pub server_limits: ServerLimitsConfig,
    #[serde(default)]
    pub assets: Option<AssetsConfig>,
    #[serde(default)]
    pub storage: Option<StorageConfig>,
    #[serde(default)]
    pub chat_memory: Option<ChatMemory>,
    #[serde(default)]
    pub telemetry: Option<TelemetryConfig>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct HttpConfig {
    pub usage_receipts: BTreeMap<ProviderId, dekopon_http_host::UsageFormat>,
    pub plaintext_hosts: Vec<String>,
    #[serde(rename = "extraCABundles")]
    pub extra_ca_bundles: Vec<PathBuf>,
    pub non_public_https: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ManagedProviderSetConfig {
    pub lock_path: PathBuf,
    pub store_path: PathBuf,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AssetsConfig {
    pub root_path: PathBuf,
    pub max_in_flight_bytes: u64,
    #[serde(default = "dekopon_http_host::asset::AssetDirectory::default_max_live_spools")]
    pub max_live_spools_per_invocation: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct StorageConfig {
    pub root_path: PathBuf,
    #[serde(flatten)]
    pub limits: StorageLimits,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TelemetryConfig {
    pub endpoint: String,
    #[serde(default)]
    pub transport: Transport,
    pub service_name: String,
    pub export_timeout_ms: u64,
}

#[derive(Clone, Debug)]
pub struct ResolvedTelemetry {
    pub settings: ExporterSettings,
}

impl TelemetryConfig {
    fn resolve(&self) -> Result<ResolvedTelemetry, ConfigError> {
        ExporterSettings::new(
            &self.endpoint,
            self.transport,
            &self.service_name,
            "dekopon-brokerd",
            env!("CARGO_PKG_VERSION"),
            Duration::from_millis(self.export_timeout_ms),
        )
        .map(|settings| ResolvedTelemetry { settings })
        .map_err(|source| ConfigError::Telemetry { source })
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PeerIdentity {
    pub uid: u32,
    pub principal: PrincipalId,
    #[serde(default)]
    pub actor: Option<Actor>,
    #[serde(default)]
    pub attestor: Option<AttestorGrant>,
}

impl PeerIdentity {
    pub fn context(&self) -> Result<AuthenticatedContext, ContextError> {
        let actor = self.actor.clone().unwrap_or_else(|| Actor::Service {
            principal: self.principal.clone(),
        });
        AuthenticatedContext::new(self.principal.clone(), actor)
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentBindingConfig {
    pub credentials: AgentCredentials,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetiredRemedy {
    MoveToAgentCredentials,
    KeepOnlyContinuityPolicy,
    DeleteRoute,
    UseAnother,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetiredKey {
    pub file: PathBuf,
    pub key: String,
    pub setting: String,
    pub remedy: RetiredRemedy,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WrittenNames {
    Shown,
    Withheld,
}

fn joined<T>(separator: &str, items: &[T], render: impl FnMut(&T) -> String) -> String {
    items.iter().map(render).collect::<Vec<_>>().join(separator)
}

impl WrittenNames {
    fn retired(self, keys: &[RetiredKey]) -> String {
        joined("; ", keys, |key| {
            let name = match self {
                Self::Shown => &key.key,
                Self::Withheld => &key.setting,
            };
            let refusal = match key.remedy {
                RetiredRemedy::MoveToAgentCredentials => {
                    "is retired; move it to `agents.<id>.credentials`"
                }
                RetiredRemedy::KeepOnlyContinuityPolicy => {
                    "is refused; `chatMemory` takes only `continuityPolicy`"
                }
                RetiredRemedy::DeleteRoute => {
                    "is retired; delete it, the broker keeps no chat memory"
                }
                RetiredRemedy::UseAnother => {
                    "is retired; use another, or delete the capability if it served chat memory"
                }
            };
            format!("{}: {name} {refusal}", key.file.display())
        })
    }

    fn conflicts(self, conflicts: &[FragmentConflict]) -> String {
        joined("; ", conflicts, |conflict| match self {
            Self::Shown => conflict.to_string(),
            Self::Withheld => {
                let (section, entry) = match conflict.key.split_once('.') {
                    Some((section, _)) => (section, "an entry under "),
                    None => (conflict.key.as_str(), ""),
                };
                let files = joined(", ", &conflict.files, |file| name(file).to_string());
                match known_key(section) {
                    Some(section) => format!("{entry}{section} is set in {files}"),
                    None => format!("a key dekopon doesn't know is set in {files}"),
                }
            }
        })
    }
}

fn retired_keys(file: &Path, config: &serde_yaml::Mapping) -> Vec<RetiredKey> {
    use RetiredRemedy::{
        DeleteRoute, KeepOnlyContinuityPolicy, MoveToAgentCredentials, UseAnother,
    };
    let entries = |value: Option<&serde_yaml::Value>| {
        value
            .and_then(serde_yaml::Value::as_mapping)
            .into_iter()
            .flatten()
            .filter_map(|(name, value)| Some((name.as_str()?.to_owned(), value.clone())))
            .collect::<Vec<_>>()
    };
    let mut keys = Vec::new();
    let mut retire = |written: &str, place: &str, setting: &str, remedy| {
        keys.push(RetiredKey {
            file: file.to_path_buf(),
            key: format!("{written}{setting}"),
            setting: format!("{place}{setting}"),
            remedy,
        });
    };
    let storage = |block: &serde_yaml::Value| {
        [("scope", "private-conversation"), ("interface", "jsonl")]
            .into_iter()
            .filter(|(field, word)| {
                block
                    .get("constraints")
                    .and_then(|constraints| constraints.get("storage"))
                    .and_then(|storage| storage.get(field))
                    .and_then(serde_yaml::Value::as_str)
                    == Some(word)
            })
            .map(|(field, word)| format!(".constraints.storage.{field}: {word}"))
            .collect::<Vec<_>>()
    };
    for (key, _) in entries(config.get("chatMemory")) {
        if key != "continuityPolicy" {
            let at = format!("chatMemory.{key}");
            retire(&at, "chatMemory.<key>", "", KeepOnlyContinuityPolicy);
        }
    }
    for (agent, block) in entries(config.get("agents")) {
        if block.get("secrets").is_some() {
            let at = format!("agents.{agent}");
            retire(&at, "agents.<id>", ".secrets", MoveToAgentCredentials);
        }
    }
    for (provider, block) in entries(config.get("capabilities")) {
        let at = format!("capabilities.{provider}");
        let place = "capabilities.<provider>";
        if block.get("defaultSecretUse").is_some() {
            retire(&at, place, ".defaultSecretUse", MoveToAgentCredentials);
        }
        for setting in storage(&block) {
            retire(&at, place, &setting, UseAnother);
        }
        for (capability, block) in entries(block.get("capabilities")) {
            let at = format!("{at}.capabilities.{capability}");
            let place = "capabilities.<provider>.capabilities.<capability>";
            if block.get("defaultSecretUse").is_some() {
                retire(&at, place, ".defaultSecretUse", MoveToAgentCredentials);
            }
            if block
                .get("egressProfile")
                .is_some_and(|profile| profile.get("agents").is_some())
            {
                retire(&at, place, ".egressProfile.agents", MoveToAgentCredentials);
            }
            if block.get("route").is_some() {
                retire(&at, place, ".route", DeleteRoute);
            }
            for setting in storage(&block) {
                retire(&at, place, &setting, UseAnother);
            }
        }
    }
    keys
}

#[derive(Clone, Debug, Default)]
pub(crate) struct CredentialFiles(BTreeMap<(&'static str, String), PathBuf>);

impl CredentialFiles {
    fn record(&mut self, file: &Path, config: &serde_yaml::Mapping) {
        for section in ["agents", "capabilities"] {
            for name in config
                .get(section)
                .and_then(serde_yaml::Value::as_mapping)
                .into_iter()
                .flat_map(serde_yaml::Mapping::keys)
                .filter_map(serde_yaml::Value::as_str)
            {
                self.0
                    .insert((section, name.to_owned()), file.to_path_buf());
            }
        }
    }

    pub(crate) fn locate(&self, problem: &CredentialProblem) -> Option<&Path> {
        let key = match problem {
            CredentialProblem::UnknownProvider { agent, .. }
            | CredentialProblem::OverlappingDefaults { agent, .. }
            | CredentialProblem::AmbiguousCredential { agent, .. } => {
                ("agents", agent.as_str().to_owned())
            }
            CredentialProblem::UnlistedEgressProfile { provider, .. } => {
                ("capabilities", provider.as_str().to_owned())
            }
        };
        self.0.get(&key).map(PathBuf::as_path)
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct PrincipalConfig {
    pub github_login: Option<dekopon_core::github::GithubLogin>,
    pub subjects: Vec<Subject>,
    pub groups: BTreeSet<GroupId>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct HostLimitsConfig {
    pub max_memory_bytes: usize,
    pub max_table_elements: usize,
    pub max_instances: usize,
    pub max_tables: usize,
    pub max_memories: usize,
    pub max_input_bytes: usize,
    pub max_output_bytes: usize,
    pub max_http_requests: u32,
    pub max_http_request_bytes: u64,
    pub max_http_response_bytes: u64,
    pub max_http_headers: usize,
    pub max_http_header_bytes: usize,
    pub fuel: u64,
    pub fuel_by_capability: BTreeMap<CapabilityId, NonZeroU64>,
    pub max_timeout_ms: u64,
    pub max_total_memory_bytes: Option<usize>,
}

impl Default for HostLimitsConfig {
    fn default() -> Self {
        let defaults = BrokerHostLimits::default();
        Self {
            max_memory_bytes: defaults.max_memory_bytes,
            max_table_elements: defaults.max_table_elements,
            max_instances: defaults.max_instances,
            max_tables: defaults.max_tables,
            max_memories: defaults.max_memories,
            max_input_bytes: defaults.max_input_bytes,
            max_output_bytes: defaults.max_output_bytes,
            max_http_requests: defaults.max_http_requests,
            max_http_request_bytes: defaults.max_http_request_bytes,
            max_http_response_bytes: defaults.max_http_response_bytes,
            max_http_headers: defaults.max_http_headers,
            max_http_header_bytes: defaults.max_http_header_bytes,
            fuel: defaults.fuel,
            fuel_by_capability: defaults.fuel_by_capability,
            max_timeout_ms: u64::try_from(defaults.max_timeout.as_millis()).unwrap_or(u64::MAX),
            max_total_memory_bytes: Some(DEFAULT_MAX_TOTAL_MEMORY_BYTES),
        }
    }
}

impl HostLimitsConfig {
    pub fn runtime(&self) -> BrokerHostLimits {
        BrokerHostLimits {
            max_memory_bytes: self.max_memory_bytes,
            max_table_elements: self.max_table_elements,
            max_instances: self.max_instances,
            max_tables: self.max_tables,
            max_memories: self.max_memories,
            max_input_bytes: self.max_input_bytes,
            max_output_bytes: self.max_output_bytes,
            max_http_requests: self.max_http_requests,
            max_http_request_bytes: self.max_http_request_bytes,
            max_http_response_bytes: self.max_http_response_bytes,
            max_http_headers: self.max_http_headers,
            max_http_header_bytes: self.max_http_header_bytes,
            fuel: self.fuel,
            fuel_by_capability: self.fuel_by_capability.clone(),
            max_timeout: Duration::from_millis(self.max_timeout_ms),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ServerLimitsConfig {
    pub max_frame_bytes: Option<usize>,
    pub io_timeout_ms: u64,
    pub max_connections: usize,
    pub shutdown_grace_ms: u64,
}

impl Default for ServerLimitsConfig {
    fn default() -> Self {
        Self {
            max_frame_bytes: None,
            io_timeout_ms: u64::try_from(DEFAULT_IO_TIMEOUT.as_millis()).unwrap_or(u64::MAX),
            max_connections: DEFAULT_MAX_CONNECTIONS,
            shutdown_grace_ms: u64::try_from(DEFAULT_SHUTDOWN_GRACE.as_millis())
                .unwrap_or(u64::MAX),
        }
    }
}

impl ServerLimitsConfig {
    pub fn frame_limits(&self) -> Result<FrameLimits, ConfigError> {
        FrameLimits {
            max_frame_bytes: self.max_frame_bytes.unwrap_or(DEFAULT_MAX_FRAME_BYTES),
            io_timeout: Duration::from_millis(self.io_timeout_ms),
        }
        .validate()
        .map_err(|source| ConfigError::InvalidFrameLimits { source })
    }

    pub fn shutdown_grace(&self) -> Duration {
        Duration::from_millis(self.shutdown_grace_ms)
    }
}

#[derive(Clone, Copy, Debug)]
enum Disposition {
    Swap,
    Restart,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Resident {
    Storage,
    Assets,
}

#[derive(Debug, serde::Serialize)]
pub struct BrokerChanges {
    pub restart_required: Vec<String>,
    pub swap: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub managed_set_validation_skipped: Vec<&'static str>,
}

const PROVIDER_LOCK_DIGEST: &str = "providerLockDigest";

#[derive(Clone, Debug, Default)]
pub(crate) struct ConfigSnapshot(BTreeMap<String, (Disposition, serde_yaml::Value)>);

impl ConfigSnapshot {
    fn from_bytes(path: &Path, bytes: &[u8]) -> Result<Self, ConfigError> {
        let mapping = yaml::from_slice::<serde_yaml::Mapping>(bytes)
            .map_err(|error| ConfigError::refused(path, error, None))?;
        Ok(Self::from_mapping(&mapping))
    }

    pub(crate) fn from_mapping(mapping: &serde_yaml::Mapping) -> Self {
        const SWAP: &[&str] = &[
            "secretMapPath",
            "strict",
            "identities",
            "principals",
            "agents",
            "policiesPath",
            "capabilities",
        ];
        Self(
            mapping
                .iter()
                .filter_map(|(key, value)| {
                    let key = key.as_str()?;
                    let disposition = if SWAP.contains(&key) {
                        Disposition::Swap
                    } else {
                        Disposition::Restart
                    };
                    Some((key.to_owned(), (disposition, value.clone())))
                })
                .collect(),
        )
    }

    pub(crate) async fn record_sources(
        &mut self,
        policies: &str,
        providers: &[PathBuf],
        locked_prefix: usize,
        ca_bundles: &[Vec<u8>],
    ) -> Result<(), ConfigError> {
        use sha2::{Digest as _, Sha256};
        use tokio::io::AsyncReadExt as _;

        let policy_hash = Sha256::digest(policies.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        self.0.insert(
            "policies".to_owned(),
            (Disposition::Swap, serde_yaml::Value::String(policy_hash)),
        );
        let mut digests = Vec::with_capacity(providers.len());
        for path in providers.iter().skip(locked_prefix) {
            let mut file =
                tokio::fs::File::open(path)
                    .await
                    .map_err(|source| ConfigError::Read {
                        path: path.clone(),
                        source,
                    })?;
            let mut digest = Sha256::new();
            let mut buffer = [0; 8192];
            loop {
                let count = file
                    .read(&mut buffer)
                    .await
                    .map_err(|source| ConfigError::Read {
                        path: path.clone(),
                        source,
                    })?;
                if count == 0 {
                    break;
                }
                digest.update(&buffer[..count]);
            }
            let hash = digest
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            digests.push(serde_yaml::Value::String(format!(
                "{}:{hash}",
                path.display()
            )));
        }
        self.0.insert(
            "providerArtifacts".to_owned(),
            (Disposition::Restart, serde_yaml::Value::Sequence(digests)),
        );
        let bundles = ca_bundles
            .iter()
            .map(|pem| {
                serde_yaml::Value::String(
                    Sha256::digest(pem)
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect(),
                )
            })
            .collect();
        self.0.insert(
            "caBundles".to_owned(),
            (Disposition::Restart, serde_yaml::Value::Sequence(bundles)),
        );
        Ok(())
    }

    pub(crate) fn record_authority_references(
        &mut self,
        secret_map: Option<&[u8]>,
    ) -> Result<(), ConfigError> {
        if let Some(bytes) = secret_map {
            let value = yaml::from_slice(bytes).map_err(|error| match error {
                YamlError::Expansion { budget } => ConfigError::SecretMapExpansion { budget },
                YamlError::Syntax(source) => ConfigError::SecretMapDecode {
                    diagnostic: format!(
                        "invalid YAML/JSON at {}",
                        source.location().map_or_else(
                            || "unknown position".to_owned(),
                            |location| format!(
                                "line {}, column {}",
                                location.line(),
                                location.column()
                            )
                        )
                    ),
                },
            })?;
            self.0
                .insert("secretMapReferences".to_owned(), (Disposition::Swap, value));
        }
        Ok(())
    }

    pub(crate) fn record_lock(&mut self, lock: Option<&LoadedLock>) {
        if let Some(lock) = lock {
            self.0.insert(
                PROVIDER_LOCK_DIGEST.to_owned(),
                (
                    Disposition::Restart,
                    serde_yaml::Value::String(lock.digest.clone()),
                ),
            );
        }
    }

    pub(crate) fn digest(&self) -> Result<String, serde_json::Error> {
        use sha2::{Digest as _, Sha256};
        // Arbitrary provider settings can contain private values; their contents are not evidence.
        let sources = self
            .0
            .iter()
            .filter(|(key, _)| key.as_str() != "providerSettings")
            .map(|(key, (_, value))| (key, value))
            .collect::<BTreeMap<_, _>>();
        let canonical = sources
            .into_iter()
            .map(|(key, value)| Ok((key, canonical_value(value)?)))
            .collect::<Result<BTreeMap<_, serde_json::Value>, serde_json::Error>>()?;
        let encoded = serde_json::to_vec(&canonical)?;
        Ok(Sha256::digest(encoded)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect())
    }

    fn changed_sources<'a>(
        &'a self,
        next: &'a Self,
    ) -> impl Iterator<Item = (&'a str, Disposition)> {
        self.0
            .keys()
            .chain(next.0.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(move |category| {
                let null = serde_yaml::Value::Null;
                let current = self.0.get(category);
                let proposed = next.0.get(category);
                let (disposition, _) = current.or(proposed)?;
                let old = current.map_or(&null, |(_, value)| value);
                let new = proposed.map_or(&null, |(_, value)| value);
                (old != new).then_some((category.as_str(), *disposition))
            })
    }

    pub(crate) fn changed_categories(&self, next: &Self) -> Vec<String> {
        self.changed_sources(next)
            .map(|(category, _)| category.to_owned())
            .collect()
    }

    pub(crate) fn keeps(&self, next: &Self, resident: Resident) -> bool {
        let category = match resident {
            Resident::Storage => "storage",
            Resident::Assets => "assets",
        };
        let null = serde_yaml::Value::Null;
        self.0.get(category).map_or(&null, |(_, value)| value)
            == next.0.get(category).map_or(&null, |(_, value)| value)
    }

    pub(crate) fn restart_required(&self, next: &Self) -> Vec<String> {
        self.changes(next).restart_required
    }

    pub(crate) fn changes(&self, next: &Self) -> BrokerChanges {
        let mut restart_required = BTreeSet::new();
        let mut swap = Vec::new();
        for (category, disposition) in self.changed_sources(next) {
            match disposition {
                Disposition::Swap => swap.push(category.to_owned()),
                Disposition::Restart => {
                    restart_required.insert(match category {
                        "providerArtifacts" => "providers",
                        "caBundles" => "http",
                        other => other,
                    });
                }
            }
        }
        BrokerChanges {
            restart_required: restart_required.into_iter().map(str::to_owned).collect(),
            swap,
            managed_set_validation_skipped: Vec::new(),
        }
    }
}

fn canonical_value(value: &serde_yaml::Value) -> Result<serde_json::Value, serde_json::Error> {
    match value {
        serde_yaml::Value::Mapping(mapping) => {
            let fields = mapping
                .iter()
                .map(|(key, value)| {
                    Ok((
                        key.as_str()
                            .map(str::to_owned)
                            .unwrap_or(serde_json::to_string(key)?),
                        canonical_value(value)?,
                    ))
                })
                .collect::<Result<BTreeMap<_, _>, serde_json::Error>>()?;
            serde_json::to_value(fields)
        }
        serde_yaml::Value::Sequence(values) => {
            let values = values
                .iter()
                .map(canonical_value)
                .collect::<Result<Vec<_>, _>>()?;
            serde_json::to_value(values)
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

#[derive(Debug)]
pub struct ResolvedConfig {
    pub source: PathBuf,
    pub(crate) snapshot: ConfigSnapshot,
    pub(crate) files: Vec<ConfigFile>,
    pub socket_path: PathBuf,
    pub secret_map_path: Option<PathBuf>,
    pub providers: Vec<PathBuf>,
    pub locked_providers: Option<Vec<LockedProviderSource>>,
    pub provider_lock: Option<LoadedLock>,
    pub(crate) managed_set_validation_skipped: bool,
    pub strict: bool,
    pub identities: Vec<PeerIdentity>,
    pub principals: BTreeMap<PrincipalId, PrincipalConfig>,
    pub agents: BTreeMap<AgentId, AgentBindingConfig>,
    pub(crate) credential_files: CredentialFiles,
    pub policies_path: Option<PathBuf>,
    pub policies: String,
    pub capabilities: BTreeMap<ProviderId, ProviderCapabilities>,
    pub host_limits: BrokerHostLimits,
    pub(crate) compile_on_load: bool,
    pub host_options: BrokerHostOptions,
    pub plaintext_hosts: PlaintextHosts,
    pub broker_limits: BrokerLimits,
    pub server_limits: ServerLimitsConfig,
    pub(crate) call_allowance: Duration,
    pub storage: Option<StorageConfig>,
    pub assets: Option<AssetsConfig>,
    pub chat_memory: ChatMemory,
    pub telemetry: Option<ResolvedTelemetry>,
}

pub(crate) struct DiffSnapshot {
    pub(crate) source: PathBuf,
    pub(crate) providers: Vec<PathBuf>,
    pub(crate) snapshot: ConfigSnapshot,
    pub(crate) managed_set_validation_skipped: bool,
}

impl DiffSnapshot {
    pub(crate) fn changes(mut self, mut next: Self) -> Result<BrokerChanges, ConfigError> {
        self.relativize_provider_artifacts(&next.providers)?;
        next.relativize_provider_artifacts(&self.providers)?;
        let skipped: Vec<_> = [
            self.managed_set_validation_skipped.then_some("previous"),
            next.managed_set_validation_skipped.then_some("proposed"),
        ]
        .into_iter()
        .flatten()
        .collect();
        if !skipped.is_empty() {
            self.snapshot.0.remove(PROVIDER_LOCK_DIGEST);
            next.snapshot.0.remove(PROVIDER_LOCK_DIGEST);
        }
        let mut changes = self.snapshot.changes(&next.snapshot);
        changes.managed_set_validation_skipped = skipped;
        Ok(changes)
    }

    fn relativize_provider_artifacts(
        &mut self,
        other_providers: &[PathBuf],
    ) -> Result<(), ConfigError> {
        let base = self.source.parent().ok_or(ConfigError::MissingParent)?;
        let Some((_, serde_yaml::Value::Sequence(artifacts))) =
            self.snapshot.0.get_mut("providerArtifacts")
        else {
            return Ok(());
        };
        for (path, artifact) in self.providers.iter().zip(artifacts) {
            if other_providers.contains(path) {
                continue;
            }
            if let serde_yaml::Value::String(artifact) = artifact
                && let Some((_, hash)) = artifact.rsplit_once(':')
                && let Some((levels, suffix)) =
                    base.ancestors().enumerate().find_map(|(levels, ancestor)| {
                        path.strip_prefix(ancestor)
                            .ok()
                            .map(|suffix| (levels, suffix))
                    })
            {
                let mut relative: PathBuf = std::iter::repeat_n("..", levels).collect();
                relative.push(suffix);
                *artifact = format!("{}:{hash}", relative.display());
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub enum LoadMode<'a> {
    Boot,
    Reload {
        locked_providers: Option<&'a [LockedProviderSource]>,
        provider_lock: Option<&'a LoadedLock>,
    },
    Check,
    Diff,
}

impl LoadMode<'_> {
    fn written_names(self) -> WrittenNames {
        match self {
            Self::Boot | Self::Reload { .. } => WrittenNames::Withheld,
            Self::Check | Self::Diff => WrittenNames::Shown,
        }
    }

    fn runtime_path(
        self,
        path: PathBuf,
        boot: impl FnOnce(PathBuf) -> Result<PathBuf, ConfigError>,
    ) -> Result<PathBuf, ConfigError> {
        match self {
            Self::Boot | Self::Reload { .. } => boot(path),
            Self::Check | Self::Diff => Ok(path),
        }
    }
}

pub async fn load(
    path: impl AsRef<Path>,
    expected_uid: u32,
) -> Result<ResolvedConfig, ConfigError> {
    load_in(path, expected_uid, LoadMode::Boot)
        .await
        .map(|(resolved, _)| resolved)
}

#[allow(
    clippy::map_err_ignore,
    reason = "the policy file's FromUtf8Error would carry its offending bytes back into a log line; PolicyNotUtf8 names the file and deliberately stops there"
)]
pub async fn load_in(
    path: impl AsRef<Path>,
    expected_uid: u32,
    mode: LoadMode<'_>,
) -> Result<(ResolvedConfig, Option<ConfigError>), ConfigError> {
    let path = absolute(path.as_ref())?;
    if std::fs::symlink_metadata(&path).is_ok_and(|metadata| metadata.file_type().is_dir()) {
        let projection = Projection::is_root(&path)
            .then(|| resolve_directory_projection(&path, expected_uid))
            .transpose()?;
        return load_directory(path, projection, expected_uid, mode).await;
    }
    let bytes = read_config_source(&path, expected_uid, HARD_MAX_CONFIG_BYTES).await?;
    let config = match decode_refusal::decode::<BrokerdConfig>(&bytes) {
        Ok(config) => config,
        Err((error, place)) => {
            let raw = match yaml::from_slice::<serde_yaml::Mapping>(&bytes) {
                Ok(raw) => raw,
                Err(error) => return Err(ConfigError::refused(&path, error, None)),
            };
            let keys = retired_keys(&path, &raw);
            return Err(if keys.is_empty() {
                ConfigError::refused(&path, error, Some(&place))
            } else {
                ConfigError::RetiredKeys {
                    keys,
                    names: mode.written_names(),
                }
            });
        }
    };
    if !config.capabilities.is_empty() && config.policies_path.is_none() {
        return Err(ConfigError::MissingPoliciesPath);
    }
    let file = path.clone();
    let snapshot = ConfigSnapshot::from_bytes(&path, &bytes)?;
    let mut resolved = resolve(config, path, expected_uid, mode).await?;
    resolved.credential_files.record(
        &file,
        &yaml::from_slice(&bytes).map_err(|error| ConfigError::refused(&file, error, None))?,
    );
    resolved.snapshot = snapshot;
    resolved.files.push(ConfigFile::at_root(&file, &bytes));
    if let Some(policies_path) = resolved.policies_path.clone() {
        let bytes = read_config_source(&policies_path, expected_uid, HARD_MAX_POLICY_BYTES).await?;
        resolved
            .files
            .push(ConfigFile::at_root(&policies_path, &bytes));
        resolved.policies = String::from_utf8(bytes).map_err(|_| ConfigError::PolicyNotUtf8 {
            path: policies_path,
        })?;
    }
    resolved
        .snapshot
        .record_sources(
            &resolved.policies,
            &resolved.providers,
            resolved.locked_providers.as_ref().map_or(0, Vec::len),
            &resolved.host_options.extra_ca_bundles,
        )
        .await?;
    resolved
        .snapshot
        .record_lock(resolved.provider_lock.as_ref());
    Ok((resolved, None))
}

#[derive(Deserialize)]
struct TelemetrySection {
    telemetry: Option<TelemetryConfig>,
}

#[derive(Eq, PartialEq)]
pub(crate) enum SettingsFiles {
    One { file: PathBuf, bytes: Vec<u8> },
    Folder(Vec<(PathBuf, Vec<u8>)>),
}

impl SettingsFiles {
    pub(crate) async fn read(path: &Path, expected_uid: u32) -> Result<Self, ConfigError> {
        let path = absolute(path)?;
        if !std::fs::symlink_metadata(&path).is_ok_and(|metadata| metadata.file_type().is_dir()) {
            let bytes = read_config_source(&path, expected_uid, HARD_MAX_CONFIG_BYTES).await?;
            return Ok(Self::One { file: path, bytes });
        }
        let projection = Projection::is_root(&path)
            .then(|| resolve_directory_projection(&path, expected_uid))
            .transpose()?;
        let folder = ConfigFolder::scan(&path, projection.as_ref(), expected_uid)?;
        let mut files = Vec::with_capacity(folder.fragments.len());
        for file in folder.fragments {
            let bytes = read_owner_only(&file, folder.owner, HARD_MAX_CONFIG_BYTES).await?;
            files.push((file, bytes));
        }
        if let Some(mount) = projection {
            mount.confirm()?;
        }
        Ok(Self::Folder(files))
    }

    // The exporter's credentials come from the environment, so a guess at which collector was
    // meant could hand them to the wrong one.
    pub(crate) fn telemetry(self) -> Result<Option<ResolvedTelemetry>, ConfigError> {
        let files = match self {
            Self::One { file, bytes } => {
                let section = decode_refusal::decode::<TelemetrySection>(&bytes).map_err(
                    |(error, place)| match yaml::from_slice::<serde_yaml::Mapping>(&bytes) {
                        Ok(_) => ConfigError::refused(&file, error, Some(&place)),
                        Err(error) => ConfigError::refused(&file, error, None),
                    },
                )?;
                return section
                    .telemetry
                    .as_ref()
                    .map(TelemetryConfig::resolve)
                    .transpose();
            }
            Self::Folder(files) => files,
        };
        let mut sections = Vec::new();
        for (file, bytes) in files {
            let document = yaml::from_slice::<serde_yaml::Mapping>(&bytes)
                .map_err(|error| ConfigError::refused(&file, error, None))?;
            for (key, section) in document {
                match key.as_str().and_then(known_key) {
                    None => return Ok(None),
                    Some("telemetry") => sections.push((file.clone(), section)),
                    Some(_) => {}
                }
            }
        }
        let Ok([(file, section)]) = <[_; 1]>::try_from(sections) else {
            return Ok(None);
        };
        serde_yaml::from_value::<Option<TelemetryConfig>>(section)
            .map_err(|error| ConfigError::Decode {
                file,
                line: None,
                column: None,
                refusal: DecodeRefusal::under("telemetry", &error),
            })?
            .as_ref()
            .map(TelemetryConfig::resolve)
            .transpose()
    }
}

const MERGE_RULES: MergeRules = MergeRules {
    merged_by_name: &["principals", "agents", "capabilities", "providerSettings"],
    concatenated: &["identities", "providers"],
};
const FRAGMENT_EXTENSION: &str = "yaml";
const POLICY_EXTENSION: &str = "cedar";

struct ConfigFolder<'a> {
    source: &'a Path,
    owner: u32,
    fragments: Vec<PathBuf>,
    policy_files: Vec<PathBuf>,
}

impl<'a> ConfigFolder<'a> {
    fn scan(
        directory: &'a Path,
        projection: Option<&'a Projection>,
        expected_uid: u32,
    ) -> Result<Self, FragmentError> {
        let (source, owner, selection) = match projection {
            Some(mount) => (mount.target(), mount.owner(), Selection::VisibleMatching),
            None => (directory, expected_uid, Selection::Strict),
        };
        let [fragments, policy_files] = fragments::scan_entries(
            source,
            owner,
            [FRAGMENT_EXTENSION, POLICY_EXTENSION],
            selection,
        )?;
        Ok(Self {
            source,
            owner,
            fragments,
            policy_files,
        })
    }
}

fn resolve_directory_projection(
    root: &Path,
    expected_uid: u32,
) -> Result<Projection, ProjectionError> {
    #[cfg(test)]
    if crate::tests::READ_ONLY_MOUNT.with_borrow(|mount| mount.as_deref() == Some(root)) {
        return Projection::verify_root(root, expected_uid, true);
    }
    Projection::resolve_root(root, expected_uid)
}

#[allow(
    clippy::map_err_ignore,
    reason = "the policy file's FromUtf8Error would carry its offending bytes back into a log line; PolicyNotUtf8 names the file and deliberately stops there"
)]
async fn load_directory(
    directory: PathBuf,
    projection: Option<Projection>,
    expected_uid: u32,
    mode: LoadMode<'_>,
) -> Result<(ResolvedConfig, Option<ConfigError>), ConfigError> {
    let ConfigFolder {
        source,
        owner,
        fragments,
        policy_files,
    } = ConfigFolder::scan(&directory, projection.as_ref(), expected_uid)?;
    if projection.is_some()
        && fragments.contains(&source.join("peers@chart.yaml"))
        && fragments.contains(&source.join("peers.yaml"))
    {
        return Err(ConfigError::PeersCollision);
    }
    let first = fragments
        .first()
        .and_then(|path| path.file_name())
        .map(|name| directory.join(name))
        .ok_or_else(|| ConfigError::EmptyConfigDirectory {
            path: directory.clone(),
        })?;
    let mut files = Vec::with_capacity(fragments.len() + policy_files.len());
    let mut parsed = Vec::with_capacity(fragments.len());
    let mut sources = Vec::with_capacity(fragments.len());
    let mut credential_files = CredentialFiles::default();
    let mut retired = Vec::new();
    for path in fragments {
        let bytes = read_owner_only(&path, owner, HARD_MAX_CONFIG_BYTES).await?;
        files.push(ConfigFile::at_root(&path, &bytes));
        let mapping = match yaml::from_slice::<serde_yaml::Mapping>(&bytes) {
            Ok(mapping) => mapping,
            Err(YamlError::Expansion { budget }) => {
                return Err(ConfigError::Expansion { path, budget });
            }
            Err(YamlError::Syntax(source)) => {
                let location = source.location();
                return Err(ConfigError::DecodeFragment {
                    file: path,
                    line: location.as_ref().map(serde_yaml::Location::line),
                    column: location.as_ref().map(serde_yaml::Location::column),
                });
            }
        };
        let file = path
            .file_name()
            .map_or_else(|| path.clone(), |name| directory.join(name));
        credential_files.record(&file, &mapping);
        retired.extend(retired_keys(&file, &mapping));
        parsed.push((path.clone(), mapping));
        sources.push((path, bytes));
    }
    if !retired.is_empty() {
        return Err(ConfigError::RetiredKeys {
            keys: retired,
            names: mode.written_names(),
        });
    }
    let (merged, refusal) = fragments::merge_reporting(parsed, &MERGE_RULES);
    let refusal = refusal.map(|refusal| match refusal {
        FragmentError::Conflicts { conflicts } => ConfigError::Conflicts {
            conflicts,
            names: mode.written_names(),
        },
        refusal @ (FragmentError::InsecureDirectory { .. }
        | FragmentError::Read { .. }
        | FragmentError::Unrecognised { .. }
        | FragmentError::MixedApiVersions) => refusal.into(),
    });
    let refusal = match (refusal, mode) {
        (Some(refusal), LoadMode::Boot | LoadMode::Reload { .. }) => return Err(refusal),
        (refusal, _) => refusal,
    };
    // A later refusal is reported as the collision it may well be caused by.
    let later = |error: ConfigError, refusal: Option<ConfigError>| refusal.unwrap_or(error);
    let snapshot = ConfigSnapshot::from_mapping(&merged);
    let config = match serde_yaml::from_value::<BrokerdConfig>(serde_yaml::Value::Mapping(merged)) {
        Ok(config) => config,
        Err(source) => {
            let error = ConfigError::refused_fragment(&directory, sources, &source);
            return Err(later(error, refusal));
        }
    };
    if config.policies_path.is_some() {
        return Err(later(ConfigError::PoliciesPathInDirectory, refusal));
    }
    if !config.capabilities.is_empty() && policy_files.is_empty() {
        return Err(later(ConfigError::MissingPoliciesPath, refusal));
    }
    let mut resolved = match resolve(config, first, expected_uid, mode).await {
        Ok(resolved) => resolved,
        Err(error) => return Err(later(error, refusal)),
    };
    resolved.credential_files = credential_files;
    resolved.snapshot = snapshot;
    let mut policies = String::new();
    for path in policy_files {
        let bytes = read_owner_only(&path, owner, HARD_MAX_POLICY_BYTES).await?;
        files.push(ConfigFile::at_root(&path, &bytes));
        let text = String::from_utf8(bytes).map_err(|_| ConfigError::PolicyNotUtf8 { path })?;
        policies.push_str(&text);
        policies.push('\n');
        if policies.len() > HARD_MAX_POLICY_BYTES {
            return Err(ConfigError::TooLarge {
                length: policies.len() as u64,
                maximum: HARD_MAX_POLICY_BYTES,
            });
        }
    }
    if let Some(mount) = projection {
        mount.confirm()?;
    }
    resolved.files = files;
    resolved.policies = policies;
    resolved
        .snapshot
        .record_sources(
            &resolved.policies,
            &resolved.providers,
            resolved.locked_providers.as_ref().map_or(0, Vec::len),
            &resolved.host_options.extra_ca_bundles,
        )
        .await?;
    resolved
        .snapshot
        .record_lock(resolved.provider_lock.as_ref());
    Ok((resolved, refusal))
}

async fn read_config_source(
    path: &Path,
    expected_uid: u32,
    maximum: usize,
) -> Result<Vec<u8>, ConfigError> {
    if let Some(bytes) =
        read_broker_source(path, expected_uid, maximum, Projection::resolve).await?
    {
        return Ok(bytes);
    }
    read_owner_only(path, expected_uid, maximum).await
}

fn projected_entry(path: &Path) -> Option<PathBuf> {
    let link = std::fs::read_link(path).ok()?;
    let name = path.file_name()?;
    let alias = Path::new(".@live").join(name);
    if link == alias {
        return Some(path.with_file_name(alias));
    }
    (link == Path::new("..data").join(name) || Projection::is_claimed(path))
        .then(|| path.to_path_buf())
}

pub(crate) async fn read_broker_source(
    path: &Path,
    expected_uid: u32,
    maximum: usize,
    resolve: impl FnOnce(&Path, u32) -> Result<Projection, ProjectionError> + Send + 'static,
) -> Result<Option<Vec<u8>>, ConfigError> {
    let owned = path.to_path_buf();
    offload(move || read_broker_source_with(&owned, expected_uid, maximum, resolve))
        .await
        .map_err(|join| ConfigError::Read {
            path: path.to_path_buf(),
            source: io::Error::other(dekopon_core::TaskOutcome::from(join)),
        })?
}

fn read_broker_source_with(
    path: &Path,
    expected_uid: u32,
    maximum: usize,
    resolve: impl FnOnce(&Path, u32) -> Result<Projection, ProjectionError>,
) -> Result<Option<Vec<u8>>, ConfigError> {
    let Some(entry) = projected_entry(path) else {
        return Ok(None);
    };
    let projection = resolve(&entry, expected_uid)?;
    let bytes = read_trusted_file(
        projection.target(),
        projection.owner(),
        FileTier::NotWorldWritable,
        maximum,
    )
    .map_err(|error| trusted_read_error(path, error))?;
    projection.confirm()?;
    Ok(Some(bytes))
}

async fn read_owner_only(
    path: &Path,
    expected_uid: u32,
    maximum: usize,
) -> Result<Vec<u8>, ConfigError> {
    read_not_world_writable(path, expected_uid, maximum)
        .await
        .map_err(|error| trusted_read_error(path, error))
}

pub(crate) async fn read_not_world_writable(
    path: &Path,
    expected_uid: u32,
    maximum: usize,
) -> Result<Vec<u8>, FileHygieneError> {
    let owned = path.to_path_buf();
    offload(move || read_trusted_file(&owned, expected_uid, FileTier::NotWorldWritable, maximum))
        .await
        .map_err(|join| FileHygieneError::Io {
            path: path.to_path_buf(),
            source: io::Error::other(dekopon_core::TaskOutcome::from(join)),
        })?
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn trusted_read_error(path: &Path, error: FileHygieneError) -> ConfigError {
    match error {
        FileHygieneError::NotRegular { path, .. } => ConfigError::NotRegular { path },
        FileHygieneError::TooLarge {
            length, maximum, ..
        } => ConfigError::TooLarge { length, maximum },
        FileHygieneError::Io { path, source } => ConfigError::Read { path, source },
        insecure => ConfigError::InsecureFile {
            path: path.to_path_buf(),
            source: insecure,
        },
    }
}

fn absolute(path: &Path) -> Result<PathBuf, ConfigError> {
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    std::env::current_dir()
        .map(|directory| directory.join(path))
        .map_err(|source| ConfigError::CurrentDirectory { source })
}

fn resolve_future_path(path: PathBuf) -> Result<PathBuf, ConfigError> {
    let parent = path.parent().ok_or(ConfigError::MissingParent)?;
    let name = path.file_name().ok_or(ConfigError::MissingFileName)?;
    let parent = std::fs::canonicalize(parent).map_err(|source| ConfigError::ResolvePath {
        path: parent.to_path_buf(),
        source,
    })?;
    Ok(parent.join(name))
}

fn expand_provider_entry(path: &Path, expected_uid: u32) -> Result<Vec<PathBuf>, ConfigError> {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    // `symlink_metadata` rather than `metadata`: the path is already canonical, so a symlink here
    // would be one planted between canonicalization and now.
    let metadata = std::fs::symlink_metadata(path).map_err(|source| ConfigError::ResolvePath {
        path: path.to_path_buf(),
        source,
    })?;
    if !metadata.file_type().is_dir() {
        return Ok(vec![path.to_path_buf()]);
    }
    if metadata.uid() != expected_uid || metadata.permissions().mode() & 0o022 != 0 {
        return Err(ConfigError::InsecureProviderDirectory {
            path: path.to_path_buf(),
        });
    }

    let entries = std::fs::read_dir(path).map_err(|source| ConfigError::ResolvePath {
        path: path.to_path_buf(),
        source,
    })?;
    let mut providers = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| ConfigError::ResolvePath {
            path: path.to_path_buf(),
            source,
        })?;
        let candidate = entry.path();
        if candidate
            .extension()
            .is_some_and(|extension| extension == PROVIDER_COMPONENT_EXTENSION)
            && entry
                .file_type()
                .map_err(|source| ConfigError::ResolvePath {
                    path: candidate.clone(),
                    source,
                })?
                .is_file()
        {
            providers.push(candidate);
        }
    }
    if providers.is_empty() {
        return Err(ConfigError::EmptyProviderDirectory {
            path: path.to_path_buf(),
        });
    }
    providers.sort();
    Ok(providers)
}

#[expect(
    clippy::too_many_lines,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn resolve(
    config: BrokerdConfig,
    source: PathBuf,
    expected_uid: u32,
    mode: LoadMode<'_>,
) -> Result<ResolvedConfig, ConfigError> {
    if config.provider_set.is_some() && !config.providers.is_empty() {
        return Err(ConfigError::MixedProviderSources);
    }
    if config.provider_set.is_none() && config.providers.is_empty() {
        return Err(ConfigError::NoProviders);
    }
    if config.providers.len() > HARD_MAX_PROVIDERS {
        return Err(ConfigError::TooManyProviders {
            maximum: HARD_MAX_PROVIDERS,
        });
    }
    if config.identities.is_empty()
        && match mode {
            LoadMode::Boot | LoadMode::Reload { .. } => true,
            LoadMode::Check | LoadMode::Diff => false,
        }
    {
        return Err(ConfigError::NoIdentities);
    }
    let source_parent = source.parent().ok_or(ConfigError::MissingParent)?;
    let base = std::fs::canonicalize(source_parent).map_err(|source| ConfigError::ResolvePath {
        path: source_parent.to_path_buf(),
        source,
    })?;
    let resolve_path = |path: PathBuf| {
        if path.is_absolute() {
            path
        } else {
            base.join(path)
        }
    };
    let source = resolve_future_path(source)?;
    let socket_path = mode.runtime_path(resolve_path(config.socket_path), resolve_future_path)?;
    // Preserve the leaf so the map loader can verify a projection or apply O_NOFOLLOW.
    let secret_map_path = config
        .secret_map_path
        .map(|path| mode.runtime_path(resolve_path(path), resolve_future_path))
        .transpose()?;
    let policies_path = config
        .policies_path
        .map(|path| {
            let unresolved = resolve_path(path);
            if projected_entry(&unresolved).is_some() {
                return resolve_future_path(unresolved);
            }
            std::fs::canonicalize(&unresolved).map_err(|source| ConfigError::ResolvePath {
                path: unresolved,
                source,
            })
        })
        .transpose()?;
    let storage = config
        .storage
        .map(|mut storage| {
            storage.root_path = mode.runtime_path(resolve_path(storage.root_path), |path| {
                dekopon_storage_host::resolve_storage_root_path(&path)
                    .map_err(|source| ConfigError::StoragePath { source })
            })?;
            storage
                .limits
                .validate()
                .map_err(|source| ConfigError::InvalidStorage { source })?;
            Ok::<_, ConfigError>(storage)
        })
        .transpose()?;
    let assets = config
        .assets
        .map(|mut assets| {
            if assets.max_live_spools_per_invocation == 0 {
                return Err(ConfigError::InvalidAssetSpoolLimit);
            }
            assets.root_path = mode.runtime_path(resolve_path(assets.root_path), |path| {
                dekopon_storage_host::resolve_storage_root_path(&path)
                    .map_err(|source| ConfigError::AssetsPath { source })
            })?;
            Ok::<_, ConfigError>(assets)
        })
        .transpose()?;
    let mut managed_set_validation_skipped = false;
    let managed_provider_paths = config
        .provider_set
        .map(|managed| {
            let lock_path = resolve_path(managed.lock_path);
            let store_path = resolve_path(managed.store_path);
            managed_set_validation_skipped = match mode {
                LoadMode::Diff => managed_artifacts_absent(&lock_path, &store_path)?,
                LoadMode::Boot | LoadMode::Reload { .. } | LoadMode::Check => false,
            };
            let provider_path = |unresolved| match mode {
                LoadMode::Check => Ok(unresolved),
                LoadMode::Diff if managed_set_validation_skipped => Ok(unresolved),
                LoadMode::Boot | LoadMode::Reload { .. } | LoadMode::Diff => {
                    std::fs::canonicalize(&unresolved).map_err(|source| ConfigError::ResolvePath {
                        path: unresolved,
                        source,
                    })
                }
            };
            let lock_path = match mode {
                LoadMode::Reload {
                    provider_lock: Some(lock),
                    ..
                } => lock.path.clone(),
                LoadMode::Boot | LoadMode::Reload { .. } | LoadMode::Check | LoadMode::Diff => {
                    provider_path(lock_path)?
                }
            };
            let store_path = provider_path(store_path)?;
            Ok::<_, ConfigError>((lock_path, store_path))
        })
        .transpose()?;
    let (locked_providers, provider_lock) = match (&managed_provider_paths, mode) {
        (None, _) | (Some(_), LoadMode::Check) => (None, None),
        (Some(_), LoadMode::Diff) if managed_set_validation_skipped => (None, None),
        (
            Some(_),
            LoadMode::Reload {
                locked_providers,
                provider_lock,
            },
        ) => (
            if provider_lock.is_some() {
                locked_providers.map(<[LockedProviderSource]>::to_vec)
            } else {
                None
            },
            provider_lock.cloned(),
        ),
        (Some((lock_path, store_path)), LoadMode::Boot | LoadMode::Diff) => {
            let (sources, digest) =
                provider_manager::load_locked_digest(lock_path, store_path, expected_uid)
                    .await
                    .map_err(|source| ConfigError::ProviderLock {
                        path: lock_path.as_path().into(),
                        source,
                    })?;
            (
                Some(sources),
                Some(LoadedLock {
                    path: lock_path.clone(),
                    digest,
                }),
            )
        }
    };
    let mut provider_set = BTreeSet::new();
    let mut providers = locked_providers
        .as_ref()
        .map(|providers| {
            providers
                .iter()
                .map(|provider| provider.path().to_path_buf())
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| Vec::with_capacity(config.providers.len()));
    for entry in config.providers {
        let unresolved = resolve_path(entry);
        let entry =
            std::fs::canonicalize(&unresolved).map_err(|source| ConfigError::ResolvePath {
                path: unresolved,
                source,
            })?;
        for provider in expand_provider_entry(&entry, expected_uid)? {
            if !provider_set.insert(provider.clone()) {
                return Err(ConfigError::DuplicateProviderPath { path: provider });
            }
            providers.push(provider);
        }
    }
    if providers.len() > HARD_MAX_PROVIDERS {
        return Err(ConfigError::TooManyProviders {
            maximum: HARD_MAX_PROVIDERS,
        });
    }
    let require_providers = match mode {
        LoadMode::Boot => true,
        LoadMode::Diff => !managed_set_validation_skipped,
        LoadMode::Reload { .. } | LoadMode::Check => managed_provider_paths.is_none(),
    };
    if providers.is_empty() && require_providers {
        return Err(ConfigError::NoProviders);
    }
    let mut reserved = vec![source.clone(), socket_path.clone()];
    if let Some(secret_map_path) = &secret_map_path {
        reserved.push(secret_map_path.clone());
    }
    if let Some(policies_path) = &policies_path {
        reserved.push(policies_path.clone());
    }
    if let Some((lock_path, store_path)) = &managed_provider_paths {
        reserved.push(lock_path.clone());
        if reserved.iter().any(|path| {
            path == store_path || path.starts_with(store_path) || store_path.starts_with(path)
        }) {
            return Err(ConfigError::ProviderStateCollision);
        }
    }
    if let Some(storage) = &storage
        && (reserved
            .iter()
            .any(|path| path == &storage.root_path || path.starts_with(&storage.root_path))
            || providers
                .iter()
                .any(|path| path == &storage.root_path || path.starts_with(&storage.root_path))
            || managed_provider_paths
                .as_ref()
                .is_some_and(|(_, store_path)| {
                    store_path == &storage.root_path
                        || store_path.starts_with(&storage.root_path)
                        || storage.root_path.starts_with(store_path)
                }))
    {
        return Err(ConfigError::StorageStateCollision);
    }
    if let Some(assets) = &assets {
        let overlaps =
            |path: &Path| path.starts_with(&assets.root_path) || assets.root_path.starts_with(path);
        if reserved.iter().any(|path| overlaps(path))
            || providers.iter().any(|path| overlaps(path))
            || storage
                .as_ref()
                .is_some_and(|storage| overlaps(&storage.root_path))
            || managed_provider_paths
                .as_ref()
                .is_some_and(|(_, store)| overlaps(store))
        {
            return Err(ConfigError::AssetsStateCollision);
        }
    }
    if reserved.iter().collect::<BTreeSet<_>>().len() != reserved.len()
        || providers
            .iter()
            .any(|provider| reserved.iter().any(|path| path == provider))
    {
        return Err(ConfigError::ConflictingPaths);
    }

    let mut uids = BTreeSet::new();
    for identity in &config.identities {
        if !uids.insert(identity.uid) {
            return Err(ConfigError::DuplicateUid { uid: identity.uid });
        }
        identity
            .context()
            .map_err(|source| ConfigError::Identity { source })?;
        if let Some(attestor) = &identity.attestor {
            attestor
                .validate()
                .map_err(|source| ConfigError::Attestor { source })?;
        }
    }
    let mut mapped_subjects = BTreeSet::new();
    let mut duplicate_subjects = BTreeSet::new();
    for subject in config
        .principals
        .values()
        .flat_map(|principal| &principal.subjects)
    {
        if !mapped_subjects.insert(subject.canonical()) {
            duplicate_subjects.insert(subject.canonical());
        }
    }
    if !duplicate_subjects.is_empty() {
        return Err(ConfigError::DuplicateSubjects {
            subjects: duplicate_subjects.into_iter().collect(),
        });
    }
    let mut mixed_principals = Vec::new();
    for (principal, entry) in &config.principals {
        let kinds = entry
            .subjects
            .iter()
            .map(Subject::principal_kind)
            .collect::<BTreeSet<_>>();
        if kinds.len() > 1 {
            mixed_principals.push(principal.clone());
        }
    }
    if !mixed_principals.is_empty() {
        return Err(ConfigError::MixedSubjectKinds {
            principals: mixed_principals,
        });
    }
    if config.server_limits.max_connections == 0
        || config.server_limits.max_connections > HARD_MAX_CONNECTIONS
        || config.server_limits.shutdown_grace_ms == 0
    {
        return Err(ConfigError::InvalidServerLimits);
    }
    let plaintext_hosts = PlaintextHosts::new(&config.http.plaintext_hosts)
        .map_err(|source| ConfigError::InvalidPlaintextHost { source })?;
    if config.http.extra_ca_bundles.len() > 8 || config.http.non_public_https.len() > 8 {
        return Err(ConfigError::InvalidHttpsConfiguration);
    }
    let mut extra_ca_bundles = Vec::new();
    for path in &config.http.extra_ca_bundles {
        if !path.is_absolute() {
            return Err(ConfigError::InvalidHttpsConfiguration);
        }
        match mode {
            LoadMode::Check | LoadMode::Diff => continue,
            LoadMode::Boot | LoadMode::Reload { .. } => {}
        }
        let metadata =
            std::fs::metadata(path).map_err(|_error| ConfigError::InvalidHttpsConfiguration)?;
        if !metadata.is_file() || metadata.len() == 0 || metadata.len() > 65_536 {
            return Err(ConfigError::InvalidHttpsConfiguration);
        }
        let pem = std::fs::read(path).map_err(|_error| ConfigError::InvalidHttpsConfiguration)?;
        let mut roots = rustls::RootCertStore::empty();
        let certificates = CertificateDer::pem_slice_iter(&pem).collect::<Result<Vec<_>, _>>();
        if certificates.map_or(true, |certs| {
            certs.is_empty() || certs.into_iter().any(|cert| roots.add(cert).is_err())
        }) {
            return Err(ConfigError::InvalidHttpsConfiguration);
        }
        extra_ca_bundles.push(pem);
    }
    let mut non_public_https = Vec::new();
    for authority in &config.http.non_public_https {
        let entry = NonPublicHttpsAuthority::new(authority)
            .map_err(|_error| ConfigError::InvalidHttpsConfiguration)?;
        if non_public_https
            .iter()
            .any(|existing: &NonPublicHttpsAuthority| existing.authority == entry.authority)
        {
            return Err(ConfigError::InvalidHttpsConfiguration);
        }
        non_public_https.push(entry);
    }
    if config.provider_settings.len() > HARD_MAX_PROVIDERS {
        return Err(ConfigError::InvalidProviderSettings);
    }
    let mut provider_settings = BTreeMap::new();
    for (id, settings) in &config.provider_settings {
        if !settings.is_object() {
            return Err(ConfigError::InvalidProviderSettings);
        }
        let json = serde_json::to_string(settings)
            .map_err(|_error| ConfigError::InvalidProviderSettings)?;
        if json.len() > 4096 {
            return Err(ConfigError::InvalidProviderSettings);
        }
        provider_settings.insert(id.clone(), json);
    }
    let host_limits = config.host_limits.runtime();
    if host_limits.max_timeout.is_zero() {
        return Err(ConfigError::InvalidHostLimits);
    }
    if config
        .host_limits
        .max_total_memory_bytes
        .is_some_and(|maximum| maximum < host_limits.max_memory_bytes)
    {
        return Err(ConfigError::InvalidHostLimits);
    }
    let maximum_response = host_limits
        .max_output_bytes
        .max(host_limits.max_input_bytes)
        .checked_add(MINIMUM_RESPONSE_OVERHEAD_BYTES)
        .ok_or(ConfigError::InvalidHostLimits)?;
    let mut server_limits = config.server_limits;
    server_limits.max_frame_bytes = Some(
        server_limits
            .max_frame_bytes
            .unwrap_or_else(|| maximum_response.max(DEFAULT_MAX_FRAME_BYTES)),
    );
    let frame_limits = server_limits.frame_limits()?;
    if frame_limits.max_frame_bytes < maximum_response {
        return Err(ConfigError::SmallResponseFrame {
            minimum: maximum_response,
        });
    }
    let mut set_aside = frame_limits
        .io_timeout
        .checked_mul(2)
        .ok_or(ConfigError::InvalidServerLimits)?;
    if let Some(storage) = &storage {
        set_aside = set_aside
            .checked_add(Duration::from_millis(storage.limits.lock_timeout_ms))
            .and_then(|duration| {
                duration.checked_add(Duration::from_millis(storage.limits.finalization_budget_ms))
            })
            .ok_or(ConfigError::InvalidServerLimits)?;
    }
    let call_allowance = server_limits
        .shutdown_grace()
        .checked_sub(set_aside)
        .filter(|allowance| !allowance.is_zero())
        .ok_or(ConfigError::ShortShutdownGrace)?;

    let telemetry = config
        .telemetry
        .as_ref()
        .map(TelemetryConfig::resolve)
        .transpose()?;

    Ok(ResolvedConfig {
        source,
        snapshot: ConfigSnapshot::default(),
        files: Vec::new(),
        socket_path,
        secret_map_path,
        providers,
        locked_providers,
        provider_lock,
        managed_set_validation_skipped,
        strict: config.strict,
        identities: config.identities,
        principals: config.principals,
        agents: config.agents,
        credential_files: CredentialFiles::default(),
        policies_path,
        policies: String::new(),
        capabilities: config.capabilities,
        host_limits,
        compile_on_load: config.compile_on_load,
        host_options: BrokerHostOptions {
            cwasm_dir: managed_provider_paths
                .as_ref()
                .filter(|_| {
                    !config.compile_on_load
                        && match mode {
                            LoadMode::Boot | LoadMode::Reload { .. } => true,
                            LoadMode::Check | LoadMode::Diff => false,
                        }
                })
                .map(|(_, store)| store.join("cwasm")),
            compiled_cache_mode: dekopon_broker_host::CompiledCacheMode::Reader,
            max_total_memory_bytes: config.host_limits.max_total_memory_bytes,
            plaintext_hosts: plaintext_hosts.clone(),
            extra_ca_bundles: Arc::new(extra_ca_bundles),
            non_public_https: Arc::new(non_public_https),
            usage_receipts: Arc::new(config.http.usage_receipts),
            provider_settings: Arc::new(provider_settings),
            test_clock: None,
            loopback_https_pin: None,
        },
        plaintext_hosts,
        broker_limits: config.broker_limits,
        server_limits,
        call_allowance,
        storage,
        assets,
        chat_memory: config.chat_memory.unwrap_or_default(),
        telemetry,
    })
}

fn managed_artifacts_absent(lock_path: &Path, store_path: &Path) -> Result<bool, ConfigError> {
    let paths = [lock_path, store_path];
    let metadata = paths.map(std::fs::symlink_metadata);
    if metadata
        .iter()
        .all(|result| matches!(result, Err(error) if error.kind() == io::ErrorKind::NotFound))
    {
        return Ok(true);
    }
    for (path, result) in paths.into_iter().zip(metadata) {
        result.map_err(|source| ConfigError::ResolvePath {
            path: path.to_path_buf(),
            source,
        })?;
    }
    Ok(false)
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error(transparent)]
    Projection(#[from] ProjectionError),
    #[error("could not determine the current directory")]
    CurrentDirectory {
        #[source]
        source: io::Error,
    },
    #[error("could not read broker configuration at {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("broker configuration path is not a regular non-symlink file: {path}")]
    NotRegular { path: PathBuf },
    #[error(
        "broker configuration must be single-link, owned by the server UID, and not group/world writable: {path}"
    )]
    InsecureFile {
        path: PathBuf,
        #[source]
        source: FileHygieneError,
    },
    #[error("broker configuration is {length} bytes; maximum is {maximum}")]
    TooLarge { length: u64, maximum: usize },
    #[error("broker configuration in {}{}{refusal}", name(file), match refusal {
        DecodeRefusal::Document => position(*line, *column),
        DecodeRefusal::Setting { .. } => position(*line, None),
    })]
    Decode {
        file: PathBuf,
        line: Option<usize>,
        column: Option<usize>,
        refusal: DecodeRefusal,
    },
    #[error("secret map references could not be decoded: {diagnostic}")]
    SecretMapDecode { diagnostic: String },
    #[error("secret map YAML aliases expand past the {budget}-byte decode budget")]
    SecretMapExpansion { budget: usize },
    #[error(
        "broker configuration {path} has YAML aliases that expand past the {budget}-byte decode budget"
    )]
    Expansion { path: PathBuf, budget: usize },
    #[error("{}", names.retired(keys))]
    RetiredKeys {
        keys: Vec<RetiredKey>,
        names: WrittenNames,
    },
    #[error("configured path has no parent")]
    MissingParent,
    #[error("configured socket path has no file name")]
    MissingFileName,
    #[error("could not resolve configured path: {path}")]
    ResolvePath {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("broker configuration must name at least one provider")]
    NoProviders,
    #[error("broker configuration must use either providers or providerSet, not both")]
    MixedProviderSources,
    #[error("managed provider lock or store is invalid")]
    ProviderLock {
        path: Box<Path>,
        #[source]
        source: provider_manager::ProviderManagerError,
    },
    #[error("managed provider store must be disjoint from broker-owned state paths")]
    ProviderStateCollision,
    #[error(
        "provider directory {path} is not owned by this user or is group/world writable; anyone \
         who can write it can add a provider this broker would execute"
    )]
    InsecureProviderDirectory { path: PathBuf },
    #[error("provider directory {path} contains no *.wasm component")]
    EmptyProviderDirectory { path: PathBuf },
    #[error("broker configuration has too many providers; maximum is {maximum}")]
    TooManyProviders { maximum: usize },
    #[error("broker configuration must map at least one peer identity")]
    NoIdentities,
    #[error("configuration, socket, lock, temporary, and provider paths must not conflict")]
    ConflictingPaths,
    #[error("provider component path is repeated: {path}")]
    DuplicateProviderPath { path: PathBuf },
    #[error("peer UID {uid} is mapped more than once")]
    DuplicateUid { uid: u32 },
    #[error("peer identity is not transport-bindable")]
    Identity {
        #[source]
        source: ContextError,
    },
    #[error(
        "capabilities requires a policy (policiesPath, or a *.cedar file in a directory); a \
             broker with capabilities and no policy would refuse every request"
    )]
    MissingPoliciesPath,
    #[error(
        "a configuration directory holds its policies as *.cedar files; policiesPath is not allowed there"
    )]
    PoliciesPathInDirectory,
    #[error(
        "peers.yaml collides with the chart-rendered identities. Rename it or set broker.configDirectory.peers=false"
    )]
    PeersCollision,
    #[error("configuration directory {path} holds no *.yaml fragment")]
    EmptyConfigDirectory { path: PathBuf },
    #[error(
        "broker configuration in {}{}{}",
        name(file),
        position(*line, *column),
        DecodeRefusal::Document
    )]
    DecodeFragment {
        file: PathBuf,
        line: Option<usize>,
        column: Option<usize>,
    },
    #[error("configuration fragments conflict: {}", names.conflicts(conflicts))]
    Conflicts {
        conflicts: Vec<FragmentConflict>,
        names: WrittenNames,
    },
    #[error(transparent)]
    Fragments(#[from] FragmentError),
    #[error("broker policy file is not valid UTF-8: {path}")]
    PolicyNotUtf8 { path: PathBuf },
    #[error("peer attestor grant is invalid")]
    Attestor {
        #[source]
        source: dekopon_broker::BrokerBuildError,
    },
    #[error("subjects mapped to more than one principal: {subjects:?}")]
    DuplicateSubjects { subjects: Vec<String> },
    #[error("principals with subjects of different kinds: {principals:?}")]
    MixedSubjectKinds { principals: Vec<PrincipalId> },
    #[error("server limits must be positive and within hard ceilings")]
    InvalidServerLimits,
    #[error("invalid broker frame limits")]
    InvalidFrameLimits {
        #[source]
        source: ProtocolError,
    },
    #[error("host timeout must be positive")]
    InvalidHostLimits,
    #[error("http.plaintextHosts is invalid: {source}")]
    InvalidPlaintextHost {
        #[source]
        source: PlaintextHostError,
    },
    #[error(
        "http.extraCABundles requires absolute readable PEM files (64 KiB maximum); http.nonPublicHttps requires unique exact DNS authorities"
    )]
    InvalidHttpsConfiguration,
    #[error(
        "providerSettings must contain at most one bounded JSON object per provider (4 KiB each)"
    )]
    InvalidProviderSettings,
    #[error("could not safely resolve assets.rootPath")]
    AssetsPath {
        #[source]
        source: dekopon_storage_host::StorageHostError,
    },
    #[error("assets.rootPath must not overlap broker files, provider storage or provider paths")]
    AssetsStateCollision,
    #[error("assets.maxLiveSpoolsPerInvocation must be positive")]
    InvalidAssetSpoolLimit,
    #[error("could not safely resolve a configured provider storage path")]
    StoragePath {
        #[source]
        source: dekopon_storage_host::StorageHostError,
    },
    #[error("invalid provider storage limits")]
    InvalidStorage {
        #[source]
        source: dekopon_storage_host::StorageConfigError,
    },
    #[error("provider storage root/key and broker-owned files must be disjoint")]
    StorageStateCollision,
    #[error("response frame maximum must be at least {minimum} bytes for configured host output")]
    SmallResponseFrame { minimum: usize },
    #[error(
        "serverLimits.shutdownGraceMs must be more than twice serverLimits.ioTimeoutMs plus storage.lockTimeoutMs and storage.finalizationBudgetMs"
    )]
    ShortShutdownGrace,
    #[error("invalid broker telemetry configuration")]
    Telemetry {
        #[source]
        source: TelemetryError,
    },
}

fn name(file: &Path) -> std::path::Display<'_> {
    file.file_name().map_or(file, Path::new).display()
}

fn position(line: Option<usize>, column: Option<usize>) -> String {
    match (line, column) {
        (Some(line), Some(column)) => format!(", line {line}, column {column}"),
        (Some(line), None) => format!(", line {line}"),
        (None, _) => String::new(),
    }
}

impl ConfigError {
    fn refused(path: &Path, error: YamlError, place: Option<&serde_path_to_error::Path>) -> Self {
        match error {
            YamlError::Syntax(source) => {
                let location = source.location();
                Self::Decode {
                    file: path.to_path_buf(),
                    line: location.as_ref().map(serde_yaml::Location::line),
                    column: location.as_ref().map(serde_yaml::Location::column),
                    refusal: place.map_or(DecodeRefusal::Document, |place| {
                        DecodeRefusal::at(place, &source)
                    }),
                }
            }
            YamlError::Expansion { budget } => Self::Expansion {
                path: path.to_path_buf(),
                budget,
            },
        }
    }

    fn refused_fragment(
        directory: &Path,
        fragments: Vec<(PathBuf, Vec<u8>)>,
        merged: &serde_yaml::Error,
    ) -> Self {
        let (file, refusal) = fragments
            .into_iter()
            .find_map(|(file, bytes)| {
                let refusal = DecodeRefusal::of(&yaml::from_slice(&bytes).ok()?)?;
                (!refusal.is_missing_from_document()).then_some((file, refusal))
            })
            .unwrap_or_else(|| (directory.to_path_buf(), DecodeRefusal::at_top_level(merged)));
        Self::Decode {
            file,
            line: None,
            column: None,
            refusal,
        }
    }
}

#[cfg(test)]
pub(crate) fn alias_bomb() -> String {
    format!(
        "anchor: &a {}\ncopies: [{}*a]\n",
        "x".repeat(300 * 1024),
        "*a,".repeat(230_000)
    )
}

#[cfg(test)]
mod secret_map_reference_tests {
    use super::*;

    #[test]
    fn an_alias_bomb_secret_map_reference_is_refused_as_expansion() {
        let error = ConfigSnapshot::default()
            .record_authority_references(Some(alias_bomb().as_bytes()))
            .expect_err("alias bomb");
        assert!(matches!(error, ConfigError::SecretMapExpansion { .. }));
    }

    #[test]
    fn invalid_reference_yaml_does_not_echo_a_token_shaped_value() {
        let sentinel = "sensitive-token-in-invalid-map-reference";
        let bytes = format!("source: [{{invalid: {sentinel}}}");
        let error = ConfigSnapshot::default()
            .record_authority_references(Some(bytes.as_bytes()))
            .expect_err("invalid YAML");
        assert!(matches!(error, ConfigError::SecretMapDecode { .. }));
        assert!(!dekopon_core::error_chain(&error).contains(sentinel));
    }
}

#[cfg(test)]
mod decode_diagnostic_tests {
    use std::{fs, os::unix::fs::PermissionsExt};

    use super::*;

    fn owner_only(path: &Path, contents: &str) {
        fs::write(path, contents).expect("write fixture");
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure fixture");
    }

    async fn refusal_in(path: &Path, mode: LoadMode<'_>) -> ConfigError {
        load_in(path, crate::socket::current_uid(), mode)
            .await
            .expect_err("malformed configuration")
    }

    async fn refusal(path: &Path) -> ConfigError {
        refusal_in(path, LoadMode::Check).await
    }

    async fn single_file(contents: &str) -> ConfigError {
        let directory = tempfile::tempdir().expect("temp dir");
        let path = directory.path().join("brokerd.yaml");
        owner_only(&path, contents);
        refusal(&path).await
    }

    fn folder(fragments: &[(&str, &str)]) -> tempfile::TempDir {
        let directory = tempfile::tempdir().expect("temp dir");
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
            .expect("secure directory");
        for (name, contents) in fragments {
            owner_only(&directory.path().join(name), contents);
        }
        directory
    }

    async fn directory(fragments: &[(&str, &str)]) -> ConfigError {
        refusal(folder(fragments).path()).await
    }

    #[tokio::test]
    async fn a_directory_switch_during_a_fragment_read_refuses_the_generation() {
        use std::os::unix::fs::symlink;

        let root = tempfile::tempdir().unwrap();
        let directory = root.path();
        let uid = crate::current_uid();
        let first = directory.join("..first");
        fs::create_dir(&first).unwrap();
        owner_only(
            &first.join("broker.yaml"),
            "apiVersion: dekopon.dev/brokerd/v1alpha1
socketPath: ../broker.sock
providerSet: {lockPath: ../providers.lock.yaml, storePath: ../store}",
        );
        owner_only(
            &first.join("policy.cedar"),
            "forbid(principal, action, resource);",
        );
        symlink("..first", directory.join("..data")).unwrap();
        let projection = Projection::verify_root(directory, uid, true).unwrap();
        fs::create_dir(directory.join("..next")).unwrap();
        symlink("..next", directory.join("..data_tmp")).unwrap();
        fs::rename(directory.join("..data_tmp"), directory.join("..data")).unwrap();
        let error = load_directory(
            directory.to_path_buf(),
            Some(projection),
            uid,
            LoadMode::Check,
        )
        .await
        .expect_err("generation changed after resolution");
        assert!(
            matches!(
                error,
                ConfigError::Projection(ProjectionError::Switched { .. })
            ),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn decode_refusals_keep_only_their_location() {
        let base = "apiVersion: dekopon.dev/brokerd/v1alpha1\nsocketPath: /run/broker.sock\n";
        assert!(matches!(
            single_file(&format!("{base}strict: \"open\n")).await,
            ConfigError::Decode {
                line: Some(4),
                column: Some(1),
                ..
            }
        ));
        assert!(matches!(
            single_file(&format!("{base}strict: maybe\n")).await,
            ConfigError::Decode {
                line: Some(3),
                column: Some(9),
                ..
            }
        ));
        assert!(matches!(
            directory(&[("00-base.yaml", base), ("10-bad.yaml", "strict: \"open\n")]).await,
            ConfigError::DecodeFragment {
                line: Some(2),
                column: Some(1),
                ..
            }
        ));
        assert!(matches!(
            directory(&[("00-base.yaml", base), ("10-bad.yaml", "strict: maybe\n")]).await,
            ConfigError::Decode {
                line: None,
                column: None,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn a_refused_setting_names_its_place_and_nothing_the_file_wrote() {
        const WRITTEN: &str = "sentinel-7b4e926a";
        const NUMBER: &str = "4155550100";
        let base = "apiVersion: dekopon.dev/brokerd/v1alpha1\nsocketPath: /run/broker.sock\n";
        for (settings, expected) in [
            (
                format!("strict: true\n{WRITTEN}: 1\n"),
                "line 4, at the top level: a key dekopon doesn't know",
            ),
            (
                format!("{NUMBER}: 1\n"),
                "line 3, at the top level: a key dekopon doesn't know",
            ),
            (
                format!("\"x: missing field `{WRITTEN}`\": 1\n"),
                "line 3, at the top level: a key dekopon doesn't know",
            ),
            (
                format!("hostLimits: {{\"x: missing field `{WRITTEN}\": 1}}\n"),
                "line 3, under hostLimits: a key dekopon doesn't know",
            ),
            (
                format!("hostLimits:\n  fuel: 1\n  {WRITTEN}: 1\n"),
                "line 5, under hostLimits: a key dekopon doesn't know",
            ),
            (
                format!("strict: {WRITTEN}\n"),
                "line 3, under strict: a value dekopon can't use",
            ),
            (
                "identities:\n  - uid: 1\n".to_owned(),
                "line 4, under identities: missing key principal",
            ),
            (
                format!(
                    "telemetry: {{endpoint: 12, serviceName: a, exportTimeoutMs: 1}}\n{WRITTEN}: 1\n"
                ),
                "line 4, at the top level: a key dekopon doesn't know",
            ),
            (
                format!("identities: [{{uid: 1, principal: {NUMBER}}}, {{uid: 2}}]\n"),
                "line 3, under identities: missing key principal",
            ),
            (
                format!("{WRITTEN}: 1\nstrict: \"open\n"),
                "line 5, column 1: not strict valid YAML/JSON",
            ),
        ] {
            let error = single_file(&format!("{base}{settings}")).await;
            assert_eq!(
                error.to_string(),
                format!("broker configuration in brokerd.yaml, {expected}")
            );
            let debug = format!("{error:?}");
            assert!(
                !debug.contains(WRITTEN) && !debug.contains(NUMBER),
                "{debug}"
            );
        }
        for (settings, expected) in [
            (
                format!("hostLimits: {{{WRITTEN}: 1}}"),
                "under hostLimits: a key dekopon doesn't know",
            ),
            (
                format!("{WRITTEN}: 1"),
                "at the top level: a key dekopon doesn't know",
            ),
            (
                format!("{NUMBER}: 1"),
                "at the top level: a key dekopon doesn't know",
            ),
            (
                format!("capabilities: {{{WRITTEN}: {{constraints: {{http: {{{WRITTEN}: 1}}}}}}}}"),
                "under capabilities: a key dekopon doesn't know",
            ),
            (
                "identities: [{uid: 2}]".to_owned(),
                "under identities: missing key principal",
            ),
        ] {
            let error = directory(&[
                ("00-base.yaml", base),
                ("10-peers.yaml", "identities: [{uid: 1, principal: alice}]"),
                ("20-bad.yaml", &settings),
            ])
            .await;
            assert_eq!(
                error.to_string(),
                format!("broker configuration in 20-bad.yaml, {expected}")
            );
            let debug = format!("{error:?}");
            assert!(
                !debug.contains(WRITTEN) && !debug.contains(NUMBER),
                "{debug}"
            );
        }
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("broker.d");
        fs::create_dir(&folder).unwrap();
        fs::set_permissions(&folder, fs::Permissions::from_mode(0o700)).unwrap();
        owner_only(
            &folder.join("base.yaml"),
            "apiVersion: dekopon.dev/brokerd/v1alpha1",
        );
        assert_eq!(
            refusal(&folder).await.to_string(),
            "broker configuration in broker.d, at the top level: missing key socketPath"
        );
    }

    #[tokio::test]
    async fn only_check_shows_the_names_a_collision_or_a_retired_key_wrote() {
        const WRITTEN: &str = "sentinel-7b4e926a";
        let twice = format!("agents: {{{WRITTEN}: {{}}}}\n{WRITTEN}: 1\nstrict: true\n");
        let retired = format!(
            "agents: {{{WRITTEN}: {{secrets: {{}}}}}}\ncapabilities: {{{WRITTEN}: {{defaultSecretUse: {{}}}}}}\n"
        );
        for (fragments, withheld) in [
            (
                folder(&[("a.yaml", &twice), ("b.yaml", &twice)]),
                "configuration fragments conflict: \
                 an entry under agents is set in a.yaml, b.yaml; \
                 a key dekopon doesn't know is set in a.yaml, b.yaml; \
                 strict is set in a.yaml, b.yaml",
            ),
            (
                folder(&[("a.yaml", &retired)]),
                "a.yaml: agents.<id>.secrets is retired; move it to `agents.<id>.credentials`; \
                 a.yaml: capabilities.<provider>.defaultSecretUse is retired; move it to \
                 `agents.<id>.credentials`",
            ),
        ] {
            let root = format!("{}/", fragments.path().display());
            let boot = refusal_in(fragments.path(), LoadMode::Boot)
                .await
                .to_string();
            assert_eq!(boot.replace(&root, ""), withheld);
            let check = refusal(fragments.path()).await.to_string();
            assert_eq!(check.matches(WRITTEN).count(), 2, "{check}");
        }
    }

    #[tokio::test]
    async fn an_alias_bomb_fragment_is_refused_before_it_expands() {
        let base = "apiVersion: dekopon.dev/brokerd/v1alpha1\nsocketPath: /run/broker.sock\n";
        assert!(matches!(
            directory(&[("00-base.yaml", base), ("10-bomb.yaml", &alias_bomb())]).await,
            ConfigError::Expansion { path, .. } if path.ends_with("10-bomb.yaml")
        ));
    }
}
