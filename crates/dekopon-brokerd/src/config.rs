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
    CredentialProblem, MemoryConfig,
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
    Actor, AgentId, CapabilityId, FileHygieneError, FileTier, GroupId, MemoryName,
    PROVIDER_COMPONENT_EXTENSION, PrincipalId, ProviderId, RoomName, Subject, ToolSetName,
    fragments::{self, FragmentError, MergeRules, Selection},
    projection::{Projection, ProjectionError},
    read_trusted_file,
    yaml::{self, YamlError},
};
use dekopon_storage_host::{StorageBounds, StorageLimits};
use dekopon_telemetry::{ExporterSettings, TelemetryError, Transport};
use rustls::pki_types::{
    CertificateDer,
    pem::{self, PemObject as _},
};
use serde::Deserialize;

use crate::{
    capabilities::ProviderCapabilities,
    decode_refusal::{self, DecodeRefusal},
    lock_watch::LoadedLock,
    tools::{Room, ToolProblem, ToolSet},
};
use thiserror::Error;
use url::{Position, Url};

pub use crate::HARD_MAX_PROVIDERS;
use crate::provider_manager;

mod model_mounts;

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
    #[serde(default, deserialize_with = "strict_tools")]
    pub(crate) action_groups: BTreeMap<String, BTreeSet<CapabilityId>>,
    #[serde(default, deserialize_with = "strict_tools")]
    pub(crate) tool_sets: BTreeMap<ToolSetName, ToolSet>,
    #[serde(default, deserialize_with = "strict_tools")]
    pub(crate) rooms: BTreeMap<RoomName, Room>,
    #[serde(default)]
    pub agents: BTreeMap<AgentId, AgentBindingConfig>,
    #[serde(default)]
    pub policies_path: Option<PathBuf>,
    #[serde(default)]
    pub capabilities: BTreeMap<ProviderId, ProviderCapabilities>,
    #[serde(default)]
    pub memories: BTreeMap<MemoryName, MemoryConfig>,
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
    #[serde(rename = "hostCABundles", deserialize_with = "host_ca_paths")]
    pub host_ca_bundles: Vec<(String, PathBuf)>,
    pub non_public_https: Vec<String>,
}

fn host_ca_paths<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Vec<(String, PathBuf)>, D::Error> {
    let entries = serde_yaml::Mapping::deserialize(input)?;
    if entries.is_empty() {
        return Err(serde::de::Error::custom(
            "expected a host to CA path mapping",
        ));
    }
    entries
        .into_iter()
        .map(|(host, path)| match (host, path) {
            (serde_yaml::Value::String(host), serde_yaml::Value::String(path)) => {
                Ok((host, PathBuf::from(path)))
            }
            _ => Err(serde::de::Error::custom(
                "expected a host and CA path as strings",
            )),
        })
        .collect()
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
    fn resolve(&self) -> Result<ExporterSettings, ConfigError> {
        ExporterSettings::new(
            &self.endpoint,
            self.transport,
            &self.service_name,
            "dekopon-brokerd",
            env!("CARGO_PKG_VERSION"),
            Duration::from_millis(self.export_timeout_ms),
        )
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
    pub remedy: RetiredRemedy,
}

impl std::fmt::Display for RetiredKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let refusal = match self.remedy {
            RetiredRemedy::MoveToAgentCredentials => {
                "is retired; move it to `agents.<id>.credentials`"
            }
            RetiredRemedy::KeepOnlyContinuityPolicy => {
                "is refused; `chatMemory` takes only `continuityPolicy`"
            }
            RetiredRemedy::DeleteRoute => "is retired; delete it, the broker keeps no chat memory",
            RetiredRemedy::UseAnother => {
                "is retired; use another, or delete the capability if it served chat memory"
            }
        };
        write!(formatter, "{}: {} {refusal}", self.file.display(), self.key)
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
    let storage = |at: &str, block: &serde_yaml::Value| {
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
            .map(|(field, word)| {
                (
                    format!("{at}.constraints.storage.{field}: {word}"),
                    UseAnother,
                )
            })
            .collect::<Vec<_>>()
    };
    let mut keys = Vec::new();
    for (key, _) in entries(config.get("chatMemory")) {
        if key != "continuityPolicy" {
            keys.push((format!("chatMemory.{key}"), KeepOnlyContinuityPolicy));
        }
    }
    for (agent, block) in entries(config.get("agents")) {
        if block.get("secrets").is_some() {
            keys.push((format!("agents.{agent}.secrets"), MoveToAgentCredentials));
        }
    }
    for (provider, block) in entries(config.get("capabilities")) {
        let at = format!("capabilities.{provider}");
        if block.get("defaultSecretUse").is_some() {
            keys.push((format!("{at}.defaultSecretUse"), MoveToAgentCredentials));
        }
        keys.extend(storage(&at, &block));
        for (capability, block) in entries(block.get("capabilities")) {
            let at = format!("{at}.capabilities.{capability}");
            if block.get("defaultSecretUse").is_some() {
                keys.push((format!("{at}.defaultSecretUse"), MoveToAgentCredentials));
            }
            if block
                .get("egressProfile")
                .is_some_and(|profile| profile.get("agents").is_some())
            {
                keys.push((format!("{at}.egressProfile.agents"), MoveToAgentCredentials));
            }
            if block.get("route").is_some() {
                keys.push((format!("{at}.route"), DeleteRoute));
            }
            keys.extend(storage(&at, &block));
        }
    }
    keys.into_iter()
        .map(|(key, remedy)| RetiredKey {
            file: file.to_path_buf(),
            key,
            remedy,
        })
        .collect()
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
            CredentialProblem::UnlistedEgressProfile { provider, .. }
            | CredentialProblem::WildcardEgressBearer { provider, .. } => {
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
    #[serde(rename = "use", deserialize_with = "strict_tools")]
    pub(crate) tools: Vec<ToolSetName>,
}

fn strict_tools<'de, D: serde::Deserializer<'de>, T: serde::de::DeserializeOwned>(
    input: D,
) -> Result<T, D::Error> {
    serde_json::from_value(serde_json::Value::deserialize(input)?).map_err(serde::de::Error::custom)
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
pub(crate) struct ConfigSnapshot {
    sources: BTreeMap<String, (Disposition, serde_yaml::Value)>,
    authored_policies: Option<(Disposition, serde_yaml::Value)>,
}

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
            "actionGroups",
            "toolSets",
            "rooms",
            "agents",
            "policiesPath",
            "capabilities",
            "memories",
        ];
        Self {
            sources: mapping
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
            authored_policies: None,
        }
    }

    pub(crate) fn record_policies(&mut self, policies: &str, generated: &str) {
        use sha2::{Digest as _, Sha256};
        let policy_hash = Sha256::new()
            .chain_update(policies)
            .chain_update(generated)
            .finalize()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        self.authored_policies = self.sources.insert(
            "policies".to_owned(),
            (Disposition::Swap, serde_yaml::Value::String(policy_hash)),
        );
    }

    async fn record_sources(
        &mut self,
        policies: &str,
        providers: &[PathBuf],
        locked_prefix: usize,
        options: &BrokerHostOptions,
    ) -> Result<(), ConfigError> {
        use sha2::{Digest as _, Sha256};
        use tokio::io::AsyncReadExt as _;

        self.record_policies(policies, "");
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
        self.sources.insert(
            "providerArtifacts".to_owned(),
            (Disposition::Restart, serde_yaml::Value::Sequence(digests)),
        );
        let bundles = options
            .extra_ca_bundles
            .iter()
            .chain(options.host_ca_bundles.values())
            .map(|pem| {
                serde_yaml::Value::String(
                    Sha256::digest(pem)
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect(),
                )
            })
            .collect();
        self.sources.insert(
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
            self.sources
                .insert("secretMapReferences".to_owned(), (Disposition::Swap, value));
        }
        Ok(())
    }

    pub(crate) fn record_lock(&mut self, lock: Option<&LoadedLock>) {
        if let Some(lock) = lock {
            self.sources.insert(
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
        let sources = self
            .sources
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
        self.sources
            .keys()
            .chain(next.sources.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(move |category| {
                let null = serde_yaml::Value::Null;
                let current = self.sources.get(category);
                let proposed = next.sources.get(category);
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
        self.sources.get(category).map_or(&null, |(_, value)| value)
            == next.sources.get(category).map_or(&null, |(_, value)| value)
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
    pub(crate) model_mounts: Option<model_mounts::Inputs>,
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
    pub(crate) action_groups: BTreeMap<String, BTreeSet<CapabilityId>>,
    pub(crate) tool_sets: BTreeMap<ToolSetName, ToolSet>,
    pub(crate) rooms: BTreeMap<RoomName, Room>,
    pub capabilities: BTreeMap<ProviderId, ProviderCapabilities>,
    pub memories: BTreeMap<MemoryName, MemoryConfig>,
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
            for snapshot in [&mut self.snapshot, &mut next.snapshot] {
                snapshot.sources.remove(PROVIDER_LOCK_DIGEST);
                if let Some(authored) = snapshot.authored_policies.take() {
                    snapshot.sources.insert("policies".to_owned(), authored);
                }
            }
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
            self.snapshot.sources.get_mut("providerArtifacts")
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
    let config = match decode_refusal::decode(&bytes) {
        Ok(config) => config,
        Err((error, place)) => {
            let raw = yaml::from_slice::<serde_yaml::Mapping>(&bytes)
                .map_err(|error| ConfigError::refused(&path, error, None))?;
            let keys = retired_keys(&path, &raw);
            return Err(if keys.is_empty() {
                ConfigError::refused(&path, error, Some(&place))
            } else {
                ConfigError::RetiredKeys { keys }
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
    for (provider, block) in &mut resolved.capabilities {
        block.locate_invalid(provider, &file, &bytes);
    }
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
            &resolved.host_options,
        )
        .await?;
    resolved
        .snapshot
        .record_lock(resolved.provider_lock.as_ref());
    Ok((resolved, None))
}

const MERGE_RULES: MergeRules = MergeRules {
    merged_by_name: &[
        "principals",
        "actionGroups",
        "toolSets",
        "rooms",
        "agents",
        "capabilities",
        "memories",
        "providerSettings",
    ],
    concatenated: &["identities", "providers"],
};
const MAX_NON_PUBLIC_HTTPS: usize = 8;
const FRAGMENT_EXTENSION: &str = "yaml";
const POLICY_EXTENSION: &str = "cedar";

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
    let (source, owner, selection) = match &projection {
        Some(mount) => (mount.target(), mount.owner(), Selection::VisibleMatching),
        None => (directory.as_path(), expected_uid, Selection::Strict),
    };
    let [fragments, policy_files] = fragments::scan_entries(
        source,
        owner,
        [FRAGMENT_EXTENSION, POLICY_EXTENSION],
        selection,
    )?;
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
    let mut capability_files = BTreeMap::new();
    let mut retired = Vec::new();
    let mut refusals = Vec::new();
    for path in fragments {
        let bytes = match read_owner_only(&path, owner, HARD_MAX_CONFIG_BYTES).await {
            Ok(bytes) => bytes,
            Err(error) => {
                refusals.push(error);
                continue;
            }
        };
        let mapping = match yaml::from_slice::<serde_yaml::Mapping>(&bytes) {
            Ok(mapping) => mapping,
            Err(error) => {
                refusals.push(ConfigError::refused(&path, error, None));
                continue;
            }
        };
        files.push(ConfigFile::at_root(&path, &bytes));
        let file = path
            .file_name()
            .map_or_else(|| path.clone(), |name| directory.join(name));
        credential_files.record(&file, &mapping);
        if mapping.contains_key("capabilities") {
            capability_files.insert(file.clone(), bytes);
        }
        retired.extend(retired_keys(&file, &mapping));
        sources.push((path.clone(), serde_yaml::Value::Mapping(mapping.clone())));
        parsed.push((path, mapping));
    }
    if refusals.len() > 1 {
        return Err(ConfigError::MalformedFragments { problems: refusals });
    }
    if let Some(error) = refusals.pop() {
        return Err(error);
    }
    if !retired.is_empty() {
        return Err(ConfigError::RetiredKeys { keys: retired });
    }
    let (merged, refusal) = fragments::merge_reporting(parsed, &MERGE_RULES);
    let refusal = match (refusal, mode) {
        (Some(refusal), LoadMode::Boot | LoadMode::Reload { .. }) => return Err(refusal.into()),
        (refusal, _) => refusal.map(ConfigError::from),
    };
    let later = |error: ConfigError, refusal: Option<ConfigError>| refusal.unwrap_or(error);
    let snapshot = ConfigSnapshot::from_mapping(&merged);
    let config = match serde_yaml::from_value::<BrokerdConfig>(serde_yaml::Value::Mapping(merged)) {
        Ok(config) => config,
        Err(source) => {
            let error = ConfigError::refused_fragment(directory, sources, &source);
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
    for (provider, block) in &mut resolved.capabilities {
        if let Some(file) = credential_files
            .0
            .get(&("capabilities", provider.to_string()))
            && let Some(bytes) = capability_files.get(file)
        {
            block.locate_invalid(provider, file, bytes);
        }
    }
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
            &resolved.host_options,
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

pub(super) async fn resolve_map_path(path: &Path) -> Result<PathBuf, ConfigError> {
    let owned = path.to_path_buf();
    offload(move || resolve_future_path(owned))
        .await
        .map_err(|join| ConfigError::ResolvePath {
            path: path.to_path_buf(),
            source: io::Error::other(dekopon_core::TaskOutcome::from(join)),
        })?
}

fn expand_provider_entry(path: &Path, expected_uid: u32) -> Result<Vec<PathBuf>, ConfigError> {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    // The path is already canonical, so a symlink here was planted since, and `metadata` would
    // follow it.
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
    if config.http.non_public_https.len() > MAX_NON_PUBLIC_HTTPS {
        return Err(ConfigError::TooManyNonPublicHttps {
            maximum: MAX_NON_PUBLIC_HTTPS,
        });
    }
    let (extra_ca_bundles, host_ca_bundles) = config.http.ca_bundles(mode).await?;
    let mut non_public_https = Vec::new();
    for (index, authority) in config.http.non_public_https.iter().enumerate() {
        let entry = NonPublicHttpsAuthority::new(authority).map_err(|reason| {
            ConfigError::InvalidNonPublicHttps {
                entry: refused_authority_label(index, authority),
                reason,
            }
        })?;
        if non_public_https
            .iter()
            .any(|existing: &NonPublicHttpsAuthority| existing.authority == entry.authority)
        {
            return Err(ConfigError::DuplicateNonPublicHttps {
                entry: authority.clone(),
            });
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
        return Err(ConfigError::TotalMemoryBelowStore);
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
    if storage.is_some() {
        let bounds = StorageBounds::default();
        set_aside = set_aside
            .checked_add(bounds.lock_timeout)
            .and_then(|duration| duration.checked_add(bounds.finalization_budget))
            .ok_or(ConfigError::InvalidServerLimits)?;
    }
    let call_allowance = server_limits
        .shutdown_grace()
        .checked_sub(set_aside)
        .filter(|allowance| !allowance.is_zero())
        .ok_or(ConfigError::ShortShutdownGrace { set_aside })?;

    let telemetry = config
        .telemetry
        .as_ref()
        .map(|telemetry| {
            Ok::<_, ConfigError>(ResolvedTelemetry {
                settings: telemetry.resolve()?,
            })
        })
        .transpose()?;

    Ok(ResolvedConfig {
        source,
        model_mounts: None,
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
        action_groups: config.action_groups,
        tool_sets: config.tool_sets,
        rooms: config.rooms,
        agents: config.agents,
        credential_files: CredentialFiles::default(),
        policies_path,
        policies: String::new(),
        capabilities: config.capabilities,
        memories: config.memories,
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
            host_ca_bundles: Arc::new(host_ca_bundles),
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

#[derive(Debug, Error)]
pub enum CaProblem {
    #[error("http.{setting} permits at most {maximum} files")]
    Limit {
        setting: &'static str,
        maximum: usize,
    },
    #[error("http.hostCABundles entry {entry}: {source}")]
    Authority {
        entry: String,
        source: dekopon_http_host::ConfigurationError,
    },
    #[error("http.hostCABundles repeats {authority}")]
    Duplicate { authority: String },
    #[error("http.{setting} entry #{entry}: {source}")]
    Entry {
        setting: &'static str,
        entry: usize,
        source: CaFileError,
    },
    #[error("http.{setting} file {path}: {source}")]
    File {
        setting: &'static str,
        path: PathBuf,
        source: CaFileError,
    },
}

#[derive(Debug, Error)]
pub enum CaFileError {
    #[error("use an absolute path")]
    Relative,
    #[error("use a regular PEM file of 1 to 65536 bytes")]
    InvalidFile,
    #[error("no certificates in PEM file")]
    Empty,
    #[error(transparent)]
    Read(#[from] io::Error),
    #[error("missing PEM section end")]
    MissingSectionEnd,
    #[error("invalid PEM section start")]
    InvalidSectionStart,
    #[error("invalid PEM base64")]
    InvalidBase64,
    #[error("invalid PEM file")]
    InvalidPem,
    #[error(transparent)]
    Certificate(#[from] rustls::Error),
}

impl From<pem::Error> for CaFileError {
    fn from(error: pem::Error) -> Self {
        match error {
            pem::Error::MissingSectionEnd { .. } => Self::MissingSectionEnd,
            pem::Error::IllegalSectionStart { .. } => Self::InvalidSectionStart,
            pem::Error::Base64Decode(_) => Self::InvalidBase64,
            pem::Error::Io(source) => Self::Read(source),
            pem::Error::NoItemsFound => Self::Empty,
            pem::Error::SectionTooLarge => Self::InvalidFile,
            _ => Self::InvalidPem,
        }
    }
}

async fn load_ca_bundle(
    setting: &'static str,
    index: usize,
    path: &Path,
) -> Result<Vec<u8>, CaProblem> {
    let entry = |source| CaProblem::Entry {
        setting,
        entry: index + 1,
        source,
    };
    if !path.is_absolute() {
        return Err(entry(CaFileError::Relative));
    }
    read_ca_bundle(path).await.map_err(|source| {
        let bytes = path.as_os_str().as_encoded_bytes();
        if bytes.contains(&b'?') || bytes.starts_with(b"//") {
            entry(source)
        } else {
            CaProblem::File {
                setting,
                path: path.to_owned(),
                source,
            }
        }
    })
}

async fn read_ca_bundle(path: &Path) -> Result<Vec<u8>, CaFileError> {
    use tokio::io::AsyncReadExt as _;
    const MAX_BYTES: u64 = 65_536;
    let metadata = tokio::fs::metadata(path).await?;
    if !metadata.is_file() || !(1..=MAX_BYTES).contains(&metadata.len()) {
        return Err(CaFileError::InvalidFile);
    }
    let mut pem = Vec::new();
    tokio::fs::File::open(path)
        .await?
        .take(MAX_BYTES + 1)
        .read_to_end(&mut pem)
        .await?;
    if pem.len() as u64 > MAX_BYTES {
        return Err(CaFileError::InvalidFile);
    }
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(&pem) {
        roots.add(cert?)?;
    }
    if roots.is_empty() {
        return Err(CaFileError::Empty);
    }
    Ok(pem)
}

impl HttpConfig {
    async fn ca_bundles(
        &self,
        mode: LoadMode<'_>,
    ) -> Result<(Vec<Vec<u8>>, BTreeMap<String, Vec<u8>>), ConfigError> {
        const MAX_FILES: usize = 8;
        let mut problems = Vec::new();
        for (setting, count) in [
            ("extraCABundles", self.extra_ca_bundles.len()),
            ("hostCABundles", self.host_ca_bundles.len()),
        ] {
            if count > MAX_FILES {
                problems.push(CaProblem::Limit {
                    setting,
                    maximum: MAX_FILES,
                });
            }
        }
        let mut global = Vec::new();
        let mut hosts = BTreeMap::new();
        for (index, path) in self.extra_ca_bundles.iter().take(MAX_FILES).enumerate() {
            if path.is_absolute() && matches!(mode, LoadMode::Check | LoadMode::Diff) {
                continue;
            }
            match load_ca_bundle("extraCABundles", index, path).await {
                Ok(pem) => global.push(pem),
                Err(problem) => problems.push(problem),
            }
        }
        let mut seen = BTreeSet::new();
        for (index, (host, path)) in self.host_ca_bundles.iter().take(MAX_FILES).enumerate() {
            let authority = match dekopon_http_host::https_authority(host) {
                Ok(authority) if seen.insert(authority.clone()) => Some(authority),
                Ok(authority) => {
                    problems.push(CaProblem::Duplicate { authority });
                    None
                }
                Err(source) => {
                    problems.push(CaProblem::Authority {
                        entry: refused_authority_label(index, host),
                        source,
                    });
                    None
                }
            };
            match load_ca_bundle("hostCABundles", index, path).await {
                Ok(pem) => hosts.extend(authority.map(|host| (host, pem))),
                Err(problem) => problems.push(problem),
            }
        }
        if problems.is_empty() {
            Ok((global, hosts))
        } else {
            Err(ConfigError::InvalidHttpsConfiguration { problems })
        }
    }
}

// A pasted URL can carry a password or token, and this label reaches the start-up error and telemetry.
fn refused_authority_label(index: usize, entry: &str) -> String {
    if entry
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || "-._:*[]".contains(c))
    {
        return format!("`{entry}`");
    }
    let number = index + 1;
    let url = if entry.contains("://") {
        Url::parse(entry)
    } else {
        Url::parse(&format!("https://{entry}"))
    };
    // An `@` after the authority means an unescaped password ended it early, so the host is part of the secret.
    match url
        .as_ref()
        .ok()
        .filter(|url| !url[Position::AfterPort..].contains('@'))
        .and_then(Url::host_str)
    {
        Some(host) => format!("number {number}, for host `{host}`,"),
        None => format!("number {number}"),
    }
}

impl ResolvedConfig {
    pub(crate) fn use_locked(&mut self, sources: Vec<LockedProviderSource>, store: &Path) {
        self.host_options.cwasm_dir = (!self.compile_on_load).then(|| store.join("cwasm"));
        self.providers = sources
            .iter()
            .map(|source| source.path().to_path_buf())
            .collect();
        self.locked_providers = Some(sources);
    }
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
    #[error("invalid gateway model mounts at {path}: {}", dekopon_core::bounded_problems(.problems.iter().cloned()))]
    ModelMounts {
        path: PathBuf,
        problems: Vec<String>,
    },
    #[error("could not build gateway model permits")]
    ModelPolicy(#[source] dekopon_broker::PolicyBuildError),
    #[error("invalid tool lists: {}", dekopon_core::bounded_problems(.problems.iter().map(ToString::to_string)))]
    Tools { problems: Vec<ToolProblem> },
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
        "broker configuration must be single-link, owned by a trusted UID, and not group/world writable: {path}"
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
    #[error("{}", keys.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    RetiredKeys { keys: Vec<RetiredKey> },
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
    #[error(transparent)]
    Fragments(#[from] FragmentError),
    #[error("{}", dekopon_core::bounded_problems(.problems.iter().map(ToString::to_string)))]
    MalformedFragments { problems: Vec<ConfigError> },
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
    #[error("hostLimits.maxTotalMemoryBytes must be at least hostLimits.maxMemoryBytes")]
    TotalMemoryBelowStore,
    #[error("http.plaintextHosts is invalid: {source}")]
    InvalidPlaintextHost {
        #[source]
        source: PlaintextHostError,
    },
    #[error("{}", dekopon_core::bounded_problems(.problems.iter().map(ToString::to_string)))]
    InvalidHttpsConfiguration { problems: Vec<CaProblem> },
    #[error("http.nonPublicHttps has too many entries; maximum is {maximum}")]
    TooManyNonPublicHttps { maximum: usize },
    #[error("http.nonPublicHttps entry {entry} is invalid: {reason}")]
    InvalidNonPublicHttps { entry: String, reason: &'static str },
    #[error("http.nonPublicHttps entry `{entry}` is a duplicate")]
    DuplicateNonPublicHttps { entry: String },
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
        "serverLimits.shutdownGraceMs must be more than {}: twice serverLimits.ioTimeoutMs, plus the fixed waits of provider storage when it is configured",
        set_aside.as_millis()
    )]
    ShortShutdownGrace { set_aside: Duration },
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
        directory: PathBuf,
        fragments: Vec<(PathBuf, serde_yaml::Value)>,
        merged: &serde_yaml::Error,
    ) -> Self {
        let (file, refusal) = fragments
            .into_iter()
            .find_map(|(file, fragment)| {
                DecodeRefusal::of(&fragment)
                    .filter(|refusal| !refusal.is_missing_from_document())
                    .map(|refusal| (file, refusal))
            })
            .unwrap_or_else(|| (directory, DecodeRefusal::at_top_level(merged)));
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

    async fn refusal(path: &Path) -> ConfigError {
        load_in(path, crate::socket::current_uid(), LoadMode::Check)
            .await
            .expect_err("malformed configuration")
    }

    async fn single_file(contents: &str) -> ConfigError {
        let directory = tempfile::tempdir().expect("temp dir");
        let path = directory.path().join("brokerd.yaml");
        owner_only(&path, contents);
        refusal(&path).await
    }

    async fn directory(fragments: &[(&str, &str)]) -> ConfigError {
        let directory = tempfile::tempdir().expect("temp dir");
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
            .expect("secure directory");
        for (name, contents) in fragments {
            owner_only(&directory.path().join(name), contents);
        }
        refusal(directory.path()).await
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
            ConfigError::Decode {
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
        for (document, expected) in [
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
        ]
        .map(|(settings, expected)| (format!("{base}{settings}"), expected))
        .into_iter()
        .chain([(
            format!("apiVersion: !x%3A%20missing%20field%20%60{WRITTEN}%60%20at%20y example\n"),
            "line 1, under apiVersion: a value dekopon can't use",
        )]) {
            let error = single_file(&document).await;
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
    async fn an_alias_bomb_fragment_is_refused_before_it_expands() {
        let base = "apiVersion: dekopon.dev/brokerd/v1alpha1\nsocketPath: /run/broker.sock\n";
        assert!(matches!(
            directory(&[("00-base.yaml", base), ("10-bomb.yaml", &alias_bomb())]).await,
            ConfigError::Expansion { path, .. } if path.ends_with("10-bomb.yaml")
        ));
    }
}
