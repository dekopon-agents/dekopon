#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]
#![deny(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]

use std::{
    collections::BTreeMap,
    fmt,
    io::Read as _,
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use dekopon_broker_protocol::DerivedAsset;
use dekopon_capability::{
    AuthorizedInvocation, ChatSlotValues, ExecutionConstraints, StorageInterface,
};
use dekopon_concurrency::offload;
use dekopon_core::{CallUsage, CapabilityId, ProviderId, SpanOutcome};
use dekopon_provider_sdk::Reuse;
pub use dekopon_provider_sdk::{
    CapabilityNeed, CommandRunOutcome, ComponentFailure, ProviderApiVersion, ProviderCapability,
    ProviderManifest,
};
use dekopon_storage_host::{StorageEvidence, StorageFailureClass, StorageGrant, StorageHost};
pub use host::ProviderConflicts;
use host::{
    CommandExport, CommandExportProblem, ConflictScan, EngineError, RUN_COMMAND_EXPORT,
    StoreLimits, check_command_export, command_export, command_input_bytes,
};
use serde::Serialize;
use serde_json::Value;
use thiserror::Error;
use tokio::time::timeout;
use tracing::Instrument as _;
use wasmtime::component::{HasSelf, Linker};
use wasmtime::{Engine, Store};

mod allowance;
pub mod asset;
mod clock;
mod cwasm;
mod derivation;
pub mod host;
mod http;
mod memory;
mod metadata;
#[cfg(feature = "native-test")]
mod native_workspace;
mod random;
mod rss;
mod signed_download;
pub use rss::peak_rss_bytes;
mod settings;
pub mod skills;
mod spawn;
mod stdio;
mod storage;
mod test_component_memo;
pub use allowance::{CallAllowance, OpenCall};
use clock::ClockState;
pub use dekopon_broker_protocol::{Streams, UpcallStdin, UpcallStreams};
pub use dekopon_http_host::{
    AskedLogin, AssertionScope, Header as HttpHeader, HostLogin, HostLogins, HttpHostCeilings,
    HttpRequestFacts, LOGIN_CLOSED, LOGIN_UNBOUND, LoginRefusal, LoginRequest, PolicyViolation,
    Request as HttpRequest, RequestAuthorizer, RequestDenial, RequestRefusal, RequestRules,
    SECRET_DENIED, SECRET_UNBOUND, SiteIssuer, TokenExchange, UnusableLogin, VmLogin,
    VmLoginRefusal, check_basic_secret, check_token_secret, is_vm_exec_path, vm_login_message,
};
pub use http::{
    BoundCredential, EgressPushHeaders, HttpCallEvidence, HttpConfigurationError, HttpInvocation,
    NonPublicHttpsAuthority, PlaintextHostError, PlaintextHosts, destinations_cover,
};
use http::{HttpCeilings, HttpState};
pub use metadata::LoadedProviderMetadata;
use metadata::identify_bytes;
#[cfg(feature = "native-test")]
pub use native_workspace::{TestWorkspace, TestWorkspaceSession};
use settings::SettingsState;
pub use spawn::ScriptRequest;
pub use stdio::{
    MAX_READ_BYTES, MAX_STDERR_BYTES, STDERR_TRUNCATION_MARKER, StdioAdmissionError, StdioTrap,
    ZERO_FAILURE_STATUS_NOTE,
};
pub use test_component_memo::{TestComponentMemoization, enable_test_component_memoization};

pub(crate) mod bindings {
    wasmtime::component::bindgen!({
        path: "wit",
        world: "provider",
        imports: { default: async | trappable },
        exports: { default: async },
        with: {
            "dekopon:storage/durable-files@0.2.0.file": crate::storage::FileResource,
            "dekopon:storage/workspace.file": crate::storage::WorkspaceFileResource,
            "dekopon:storage/workspace.staged-file": crate::storage::StagedFileResource,
            "dekopon:asset/asset.handle": crate::asset::HandleResource,
            "dekopon:asset/asset.writer": crate::asset::WriterResource,
            "dekopon:stdio/streams.reader": crate::stdio::ReaderResource,
            "dekopon:stdio/streams.writer": crate::stdio::WriterResource,
            "dekopon:spawn/run@0.2.0.status": crate::spawn::StatusResource,
        },
    });
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HostCallRejection {
    Http(dekopon_http_host::PolicyViolation),
    MonotonicOverflow,
    RandomTooLarge,
    RandomEntropy,
    AssetCallRejected(dekopon_provider_sdk::asset::AssetError),
}

impl HostCallRejection {
    pub const fn label(&self) -> &'static str {
        match self {
            Self::Http(violation) => violation.label(),
            Self::MonotonicOverflow => "monotonic-overflow",
            Self::RandomTooLarge => "random-too-large",
            Self::RandomEntropy => "random-entropy",
            Self::AssetCallRejected(_) => "asset-call-rejected",
        }
    }

    const fn span_outcome(&self) -> SpanOutcome {
        use dekopon_provider_sdk::asset::AssetErrorCode;
        match self {
            Self::MonotonicOverflow | Self::RandomEntropy => SpanOutcome::Failed,
            Self::Http(violation) => violation.span_outcome(),
            Self::RandomTooLarge => SpanOutcome::OverLimit,
            Self::AssetCallRejected(rejection) => match rejection.code {
                AssetErrorCode::Io | AssetErrorCode::Internal => SpanOutcome::Failed,
                AssetErrorCode::SendsExhausted
                | AssetErrorCode::TooLarge
                | AssetErrorCode::OverBudget
                | AssetErrorCode::TooManyAssets => SpanOutcome::OverLimit,
                AssetErrorCode::UnknownReference
                | AssetErrorCode::Denied
                | AssetErrorCode::AlreadySent
                | AssetErrorCode::NotSeekable
                | AssetErrorCode::InvalidEncoding
                | AssetErrorCode::Unconfigured => SpanOutcome::RefusedByPolicy,
            },
        }
    }
}

impl fmt::Display for HostCallRejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.label())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageRejection {
    Class(StorageFailureClass),
    Limit {
        limit: dekopon_storage_host::StorageLimit,
        saved: bool,
    },
    Disabled,
    Interface,
}

impl StorageRejection {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Class(class) => class.label(),
            Self::Limit { .. } => StorageFailureClass::Quota.label(),
            Self::Disabled => "disabled",
            Self::Interface => "interface",
        }
    }
}

impl fmt::Display for StorageRejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.label())
    }
}

pub const PROVIDER_WIT: &str = include_str!("../wit/deps/provider.wit");
pub const HTTP_WIT: &str = include_str!("../wit/deps/http.wit");
pub const STORAGE_WIT: &str = include_str!("../wit/deps/storage.wit");

pub const HARD_MAX_PROVIDER_COMPONENT_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_MAX_HTTP_REQUESTS: u32 = 32;
pub const DEFAULT_MAX_HTTP_REQUEST_BYTES: u64 = 1024 * 1024;
pub const DEFAULT_MAX_HTTP_RESPONSE_BYTES: u64 = 4 * 1024 * 1024;
pub const DEFAULT_MAX_HTTP_HEADERS: usize = 128;
pub const DEFAULT_MAX_HTTP_HEADER_BYTES: usize = 64 * 1024;
pub const DEFAULT_FUEL: u64 = 8_000_000_000;
pub const DEFAULT_MAX_TIMEOUT: Duration = Duration::from_secs(30);
pub const DEFAULT_MAX_TOTAL_MEMORY_BYTES: usize = 256 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BrokerHostLimits {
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
    pub max_timeout: Duration,
}

impl Default for BrokerHostLimits {
    fn default() -> Self {
        Self {
            max_memory_bytes: host::DEFAULT_MAX_MEMORY_BYTES,
            max_table_elements: host::DEFAULT_MAX_TABLE_ELEMENTS,
            max_instances: host::DEFAULT_MAX_INSTANCES,
            max_tables: host::DEFAULT_MAX_TABLES,
            max_memories: host::DEFAULT_MAX_MEMORIES,
            max_input_bytes: host::DEFAULT_MAX_INPUT_BYTES,
            max_output_bytes: host::DEFAULT_MAX_OUTPUT_BYTES,
            max_http_requests: DEFAULT_MAX_HTTP_REQUESTS,
            max_http_request_bytes: DEFAULT_MAX_HTTP_REQUEST_BYTES,
            max_http_response_bytes: DEFAULT_MAX_HTTP_RESPONSE_BYTES,
            max_http_headers: DEFAULT_MAX_HTTP_HEADERS,
            max_http_header_bytes: DEFAULT_MAX_HTTP_HEADER_BYTES,
            fuel: DEFAULT_FUEL,
            fuel_by_capability: BTreeMap::new(),
            max_timeout: DEFAULT_MAX_TIMEOUT,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct TestImports {
    #[cfg(feature = "native-test")]
    pub http_transport: Option<dekopon_http_host::test_transport::Transport>,
    #[cfg(feature = "native-test")]
    pub credential: Option<BoundCredential>,
    pub assets: Option<dekopon_http_host::asset::AssetDirectory>,
    pub clock: Option<std::time::SystemTime>,
    pub loopback_https_pin: Option<dekopon_http_host::LoopbackHttpsPin>,
    pub settings: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CompiledCacheMode {
    #[default]
    Reader,
    Publisher,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BrokerHostOptions {
    pub cwasm_dir: Option<PathBuf>,
    pub compiled_cache_mode: CompiledCacheMode,
    pub max_total_memory_bytes: Option<usize>,
    pub plaintext_hosts: PlaintextHosts,
    pub extra_ca_bundles: Arc<Vec<Vec<u8>>>,
    pub host_ca_bundles: Arc<BTreeMap<String, Vec<u8>>>,
    pub non_public_https: Arc<Vec<NonPublicHttpsAuthority>>,
    pub usage_receipts: Arc<BTreeMap<ProviderId, dekopon_http_host::UsageFormat>>,
    pub provider_settings: Arc<BTreeMap<ProviderId, String>>,
    pub test_clock: Option<std::time::SystemTime>,
    pub loopback_https_pin: Option<dekopon_http_host::LoopbackHttpsPin>,
}

impl Default for BrokerHostOptions {
    fn default() -> Self {
        Self {
            cwasm_dir: None,
            compiled_cache_mode: CompiledCacheMode::Reader,
            max_total_memory_bytes: Some(DEFAULT_MAX_TOTAL_MEMORY_BYTES),
            plaintext_hosts: PlaintextHosts::default(),
            extra_ca_bundles: Arc::new(Vec::new()),
            host_ca_bundles: Arc::default(),
            non_public_https: Arc::new(Vec::new()),
            usage_receipts: Arc::default(),
            provider_settings: Arc::new(BTreeMap::new()),
            test_clock: None,
            loopback_https_pin: None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LockedProviderSource {
    path: PathBuf,
    artifact_bytes: u64,
    artifact_sha256: String,
    provider_id: ProviderId,
}

impl LockedProviderSource {
    pub fn new(
        path: impl Into<PathBuf>,
        artifact_bytes: u64,
        artifact_sha256: impl Into<String>,
        provider_id: ProviderId,
    ) -> Result<Self, BrokerHostError> {
        let artifact_sha256 = artifact_sha256.into();
        if artifact_bytes == 0 || artifact_bytes > HARD_MAX_PROVIDER_COMPONENT_BYTES {
            return Err(BrokerHostError::InvalidArtifactSize {
                size: artifact_bytes,
                maximum: HARD_MAX_PROVIDER_COMPONENT_BYTES,
            });
        }
        if artifact_sha256.len() != 64
            || !artifact_sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(BrokerHostError::InvalidArtifactDigest);
        }
        Ok(Self {
            path: path.into(),
            artifact_bytes,
            artifact_sha256,
            provider_id,
        })
    }

    pub fn read(&self) -> Result<Vec<u8>, BrokerHostError> {
        read_source(&self.path, Some(self)).map(|(bytes, _)| bytes)
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub const fn artifact_bytes(&self) -> u64 {
        self.artifact_bytes
    }

    #[must_use]
    pub fn artifact_sha256(&self) -> &str {
        &self.artifact_sha256
    }

    #[must_use]
    pub fn provider_id(&self) -> &ProviderId {
        &self.provider_id
    }
}

enum ProviderSource {
    File(PathBuf),
    Candidate { path: PathBuf, reference: String },
    Locked(LockedProviderSource),
}

impl ProviderSource {
    fn path(&self) -> &Path {
        match self {
            Self::File(path) | Self::Candidate { path, .. } => path,
            Self::Locked(locked) => locked.path(),
        }
    }

    fn label(&self) -> String {
        match self {
            Self::File(path) => path.display().to_string(),
            Self::Candidate { reference, .. } => reference.clone(),
            Self::Locked(locked) => locked.provider_id.to_string(),
        }
    }
}

// Fewer pauses speed long computations but make short requests beside busy plugins wait longer.
const MAX_FUEL_YIELD_INTERVAL: u64 = 300_000;

const fn fuel_yield_interval(fuel: u64) -> u64 {
    if fuel < MAX_FUEL_YIELD_INTERVAL {
        fuel
    } else {
        MAX_FUEL_YIELD_INTERVAL
    }
}

// Bounds one word's cached `--help` page: enough for a top-level usage/subcommand listing, not
// enough for a runaway component to bloat every session's baked-in prompt prefix.
const MAX_COMMAND_WORD_HELP_BYTES: usize = 2048;

impl BrokerHostLimits {
    #[must_use]
    pub const fn fuel_yield_interval(&self) -> u64 {
        fuel_yield_interval(self.fuel)
    }

    #[must_use]
    pub fn fuel_for_capability(&self, capability: &CapabilityId) -> u64 {
        self.fuel_by_capability
            .get(capability)
            .map_or(self.fuel, |fuel| fuel.get())
    }

    fn store_bounds(&self) -> StoreLimits {
        StoreLimits {
            max_memory_bytes: self.max_memory_bytes,
            max_table_elements: self.max_table_elements,
            max_instances: self.max_instances,
            max_tables: self.max_tables,
            max_memories: self.max_memories,
        }
    }
}

#[derive(Debug)]
pub struct BrokerInvocationFailure {
    pub error: Box<BrokerHostError>,
    pub interrupted_stderr: Box<str>,
    pub http_calls: Vec<HttpCallEvidence>,
    pub storage: Option<StorageEvidence>,
    pub usage: Option<CallUsage>,
}

#[must_use]
pub fn invocation_outcome(
    result: &Result<BrokerInvocationOutput, BrokerInvocationFailure>,
) -> SpanOutcome {
    match result {
        Ok(_) => SpanOutcome::Succeeded,
        Err(failure) => failure.error.span_outcome(),
    }
}

impl From<BrokerHostError> for BrokerInvocationFailure {
    fn from(error: BrokerHostError) -> Self {
        Self {
            error: Box::new(error),
            interrupted_stderr: Box::default(),
            http_calls: Vec::new(),
            storage: None,
            usage: None,
        }
    }
}

impl fmt::Display for BrokerInvocationFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(formatter)
    }
}

impl std::error::Error for BrokerInvocationFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error.as_ref())
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerInvocationOutput {
    #[serde(skip)]
    pub assets: asset::AssetOutputs,
    pub provider: ProviderId,
    pub capability: CapabilityId,
    pub stderr: String,
    pub http_calls: Vec<HttpCallEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<CallUsage>,
}

struct StoreProfile<'a> {
    provider: &'a str,
    fuel: u64,
}

struct Runtime {
    engine: Engine,
    engine_key: String,
    cwasm: Option<cwasm::Cache>,
    compiled_cache_mode: CompiledCacheMode,
    linker: Linker<StoreState>,
    limits: BrokerHostLimits,
    memory_budget: Option<Arc<memory::MemoryBudget>>,
    plaintext_hosts: PlaintextHosts,
    extra_ca_bundles: Arc<Vec<Vec<u8>>>,
    host_ca_bundles: Arc<BTreeMap<String, Vec<u8>>>,
    non_public_https: Arc<Vec<NonPublicHttpsAuthority>>,
    usage_receipts: Arc<BTreeMap<ProviderId, dekopon_http_host::UsageFormat>>,
    provider_settings: Arc<BTreeMap<ProviderId, String>>,
    test_clock: Option<std::time::SystemTime>,
    loopback_https_pin: Option<dekopon_http_host::LoopbackHttpsPin>,
}

impl Runtime {
    fn new(limits: BrokerHostLimits, options: &BrokerHostOptions) -> Result<Self, BrokerHostError> {
        validate_limits(&limits)?;
        if options
            .max_total_memory_bytes
            .is_some_and(|maximum| maximum < limits.max_memory_bytes)
        {
            return Err(BrokerHostError::InvalidLimit {
                name: "max_total_memory_bytes",
            });
        }
        let config = host::config();
        let engine = host::engine(config).map_err(|error| match error {
            EngineError::Engine { source } => BrokerHostError::Engine { source },
        })?;
        let cwasm = options
            .cwasm_dir
            .clone()
            .map(|root| cwasm::Cache::new(root, &engine));
        let mut linker = Linker::new(&engine);
        signed_download::bindings::dekopon::http0_1_0::signed_download::add_to_linker::<
            _,
            HasSelf<_>,
        >(&mut linker, StoreState::host_call)
        .map_err(|source| BrokerHostError::Linker { source })?;
        bindings::Provider::add_to_linker::<_, HasSelf<_>>(&mut linker, StoreState::host_call)
            .map_err(|source| BrokerHostError::Linker { source })?;
        asset::link_bounded_writer(&mut linker)
            .map_err(|source| BrokerHostError::Linker { source })?;
        Ok(Self {
            engine_key: cwasm::compatibility_key(&engine),
            engine,
            cwasm,
            compiled_cache_mode: options.compiled_cache_mode,
            linker,
            limits,
            memory_budget: options
                .max_total_memory_bytes
                .map(|maximum| Arc::new(memory::MemoryBudget::new(maximum))),
            plaintext_hosts: options.plaintext_hosts.clone(),
            extra_ca_bundles: Arc::clone(&options.extra_ca_bundles),
            host_ca_bundles: Arc::clone(&options.host_ca_bundles),
            non_public_https: Arc::clone(&options.non_public_https),
            usage_receipts: Arc::clone(&options.usage_receipts),
            provider_settings: Arc::clone(&options.provider_settings),
            test_clock: options.test_clock,
            loopback_https_pin: options.loopback_https_pin.clone(),
        })
    }

    fn store_for_provider(
        &self,
        provider: &str,
        http: HttpState,
        storage: storage::StorageState,
        clock: ClockState,
        settings: SettingsState,
    ) -> Result<Store<StoreState>, BrokerHostError> {
        self.store_with_fuel(
            StoreProfile {
                provider,
                fuel: self.limits.fuel,
            },
            http,
            storage,
            clock,
            settings,
        )
    }

    fn store_with_fuel(
        &self,
        StoreProfile { provider, fuel }: StoreProfile<'_>,
        mut http: HttpState,
        storage: storage::StorageState,
        clock: ClockState,
        settings: SettingsState,
    ) -> Result<Store<StoreState>, BrokerHostError> {
        let limits = memory::MemoryLimiter::new(
            self.limits.store_bounds(),
            self.memory_budget.clone(),
            provider,
        );
        if let Some(reserve) = limits.body_reserve() {
            http.client.set_body_reserve(reserve);
        }
        let mut store = Store::new(
            &self.engine,
            StoreState {
                limits,
                http,
                storage,
                clock,
                settings,
                assets: asset::AssetState::disabled(),
                stdio: stdio::StdioState::none(),
                spawn: spawn::SpawnState::default(),
                table: storage::new_table(),
                instantiations: 0,
            },
        );
        store.limiter(|state| &mut state.limits);
        store
            .set_fuel(fuel)
            .map_err(|source| BrokerHostError::Store { source })?;
        store
            .fuel_async_yield_interval(Some(fuel_yield_interval(fuel)))
            .map_err(|source| BrokerHostError::Store { source })?;
        tracing::Span::current().record("stores", 1_u64);
        Ok(store)
    }

    fn http_ceilings(&self) -> HttpCeilings {
        HttpCeilings {
            max_requests: self.limits.max_http_requests,
            max_request_bytes: self.limits.max_http_request_bytes,
            max_response_bytes: self.limits.max_http_response_bytes,
            max_headers: self.limits.max_http_headers,
            max_header_bytes: self.limits.max_http_header_bytes,
            plaintext_hosts: self.plaintext_hosts.clone(),
            extra_ca_bundles: Arc::clone(&self.extra_ca_bundles),
            host_ca_bundles: Arc::clone(&self.host_ca_bundles),
            non_public_https: Arc::clone(&self.non_public_https),
            loopback_https_pin: self.loopback_https_pin.clone(),
        }
    }
}

struct StoreState {
    assets: asset::AssetState,
    limits: memory::MemoryLimiter,
    http: HttpState,
    storage: storage::StorageState,
    clock: ClockState,
    settings: SettingsState,
    stdio: stdio::StdioState,
    spawn: spawn::SpawnState,
    table: wasmtime::component::ResourceTable,
    instantiations: u64,
}

struct InvocationFinalization {
    limits: memory::MemoryLimiter,
    storage: storage::StorageState,
    assets: asset::AssetOutputs,
    http_calls: Vec<HttpCallEvidence>,
}

impl StoreState {
    // The component copies a returned body before it can call the host again, so the broker's copy is gone here.
    fn host_call(&mut self) -> &mut Self {
        self.limits.release_responses();
        self
    }

    fn finish_guest(self, derivable: Option<derivation::Derivable>) -> Box<InvocationFinalization> {
        let Self {
            mut assets,
            mut limits,
            http,
            storage,
            stdio,
            table,
            ..
        } = self;
        // Workspace commits have moved to the session, leaving unfinished stages in the table.
        drop(table);
        limits.release_memory();
        let mut outputs = assets.finish();
        if let Some(derivable) = derivable
            && derivable.retained().is_none()
            && let Some(stdout) = stdio.stdout_trace.complete()
        {
            derivable.mark_output(&mut outputs, stdout);
        }
        Box::new(InvocationFinalization {
            limits,
            storage,
            assets: outputs,
            http_calls: http.into_evidence(),
        })
    }
}

impl bindings::dekopon::http1_1_0::client::Host for StoreState {
    async fn stream(
        &mut self,
        request: bindings::dekopon::http1_1_0::client::StreamedRequest,
    ) -> wasmtime::Result<
        Result<
            bindings::dekopon::http1_1_0::client::StreamedResponse,
            bindings::dekopon::http1_1_0::client::HttpError,
        >,
    > {
        use bindings::dekopon::http1_1_0::client as wit;
        let Some(directory) = self.assets.directory()? else {
            self.assets.reject(
                bindings::dekopon::asset::asset::ErrorCode::Unconfigured,
                "configure assets.rootPath before streaming HTTP",
            );
            return Ok(Err(wit::HttpError {
                code: wit::ErrorCode::Internal,
                message: "unconfigured: configure assets.rootPath before streaming HTTP".to_owned(),
            }));
        };
        let mut body = Vec::with_capacity(request.body.len());
        for part in request.body {
            body.push(match part {
                wit::Part::Literal(bytes) => dekopon_http_host::Part::Literal(bytes),
                wit::Part::Asset(part) => {
                    let part = self.table.get(&part.handle)?.http_part(part.encoding);
                    if let Err(error) = self.assets.charge_stream(part.decoded_bytes) {
                        return Ok(Err(wit::HttpError {
                            code: wit::ErrorCode::RequestTooLarge,
                            message: error.message,
                        }));
                    }
                    dekopon_http_host::Part::Asset(part)
                }
            });
        }
        let response = self
            .http
            .client
            .stream(
                dekopon_http_host::StreamedRequest {
                    method: request.method,
                    uri: request.uri,
                    headers: request
                        .headers
                        .into_iter()
                        .map(|header| dekopon_http_host::Header {
                            name: header.name,
                            value: header.value,
                        })
                        .collect(),
                    body,
                },
                &directory,
            )
            .await;
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                if self.http.client.asset_over_budget() {
                    self.assets.reject(
                        bindings::dekopon::asset::asset::ErrorCode::OverBudget,
                        "broker asset disk capacity exhausted",
                    );
                } else if self.http.client.asset_spool_failed() {
                    self.assets.reject(
                        bindings::dekopon::asset::asset::ErrorCode::Io,
                        "could not store the streamed HTTP response",
                    );
                }
                return Ok(Err(http::map_error(error)));
            }
        };
        let content_type = response
            .headers
            .iter()
            .find(|header| header.name.eq_ignore_ascii_case("content-type"))
            .and_then(|header| std::str::from_utf8(&header.value).ok())
            .unwrap_or("application/octet-stream")
            .to_owned();
        let handle = match asset::HandleResource::from_output(
            response.body,
            content_type,
            bindings::dekopon::asset::asset::Encoding::Identity,
            "response".to_owned(),
        )
        .await
        {
            Ok(handle) => handle,
            Err(error) => {
                self.assets.reject(error.code, &error.message);
                return Ok(Err(wit::HttpError {
                    code: wit::ErrorCode::Internal,
                    message: error.message,
                }));
            }
        };
        Ok(Ok(wit::StreamedResponse {
            status: response.status,
            headers: response
                .headers
                .into_iter()
                .map(|header| wit::Header {
                    name: header.name,
                    value: header.value,
                })
                .collect(),
            body: self.table.push(handle)?,
        }))
    }

    async fn send(
        &mut self,
        request: bindings::dekopon::http1_1_0::client::Request,
    ) -> wasmtime::Result<
        Result<
            bindings::dekopon::http1_1_0::client::Response,
            bindings::dekopon::http1_1_0::client::HttpError,
        >,
    > {
        let response = self.http.send(request).await;
        self.limits.check_responses()?;
        Ok(response)
    }
}
struct CompiledComponent {
    source: PathBuf,
    expected_provider_id: Option<ProviderId>,
    artifact_bytes: u64,
    artifact_sha256: String,
    compile_ms: u64,
    publication: Option<cwasm::Publication>,
    pre: bindings::ProviderPre<StoreState>,
    command_export: CommandExport,
}

#[derive(Clone)]
pub struct BrokerWasmProvider {
    runtime: Arc<Runtime>,
    pre: bindings::ProviderPre<StoreState>,
    source: PathBuf,
    artifact_bytes: u64,
    artifact_sha256: String,
    manifest: ProviderManifest,
    command_export: CommandExport,
    command_word_help: BTreeMap<String, String>,
}

impl fmt::Debug for BrokerWasmProvider {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BrokerWasmProvider")
            .field("source", &self.source)
            .field("manifest", &self.manifest)
            .finish_non_exhaustive()
    }
}

fn compile_component(
    runtime: &Runtime,
    source: ProviderSource,
) -> Result<CompiledComponent, BrokerHostError> {
    let span = tracing::info_span!(
        "provider.compile",
        path = %source.path().display(),
        artifact_bytes = tracing::field::Empty,
        artifact_sha256 = tracing::field::Empty,
        cache = if runtime.cwasm.is_some() { "lookup" } else { "bypass" },
        engine_key = %runtime.engine_key,
        cwasm_bytes = tracing::field::Empty,
        cwasm_sha256 = tracing::field::Empty,
        source_verify_us = tracing::field::Empty,
        cache_wait_us = tracing::field::Empty,
        elapsed_us = tracing::field::Empty,
        elapsed_ms = tracing::field::Empty,
        outcome = tracing::field::Empty,
        peak_rss_bytes = tracing::field::Empty,
    );
    span.in_scope(|| {
        let started = Instant::now();
        let mut result = prepare_component(runtime, source);
        let elapsed_us = cwasm::micros(started);
        let elapsed_ms = elapsed_us / 1000;
        if let Ok(compiled) = &mut result {
            compiled.compile_ms = elapsed_ms;
        }
        let outcome = if result.is_ok() {
            "succeeded"
        } else {
            "failed"
        };
        span.record("elapsed_us", elapsed_us);
        span.record("elapsed_ms", elapsed_ms);
        span.record("outcome", outcome);
        if let Some(bytes) = peak_rss_bytes() {
            span.record("peak_rss_bytes", bytes);
        }
        match &result {
            Ok(_) => tracing::info!(name: "provider.load.finished", elapsed_us, outcome, "provider.load.finished"),
            Err(error) => dekopon_core::error_event!(
                event: "provider_load_failed",
                class: "load",
                error: error,
                elapsed_us,
                outcome
            ),
        }
        result
    })
}

fn prepare_component(
    runtime: &Runtime,
    source: ProviderSource,
) -> Result<CompiledComponent, BrokerHostError> {
    let started = Instant::now();
    let expected = match &source {
        ProviderSource::File(_) | ProviderSource::Candidate { .. } => None,
        ProviderSource::Locked(locked) => Some(locked),
    };
    let (bytes, artifact) = read_source(source.path(), expected)?;
    let span = tracing::Span::current();
    span.record("artifact_bytes", artifact.bytes);
    span.record("artifact_sha256", &artifact.sha256);
    let source_verify_us = cwasm::micros(started);
    span.record("source_verify_us", source_verify_us);
    tracing::info!(
        name: "provider.source.verified",
        source_verify_us,
        artifact_bytes = artifact.bytes,
        "provider.source.verified"
    );
    let (component, publication) = match &runtime.cwasm {
        Some(cache) => match runtime.compiled_cache_mode {
            CompiledCacheMode::Reader => match cache
                .load(&runtime.engine, &artifact.sha256)
                .map_err(|error| BrokerHostError::CompiledArtifact {
                    path: source.path().to_owned(),
                    source: error,
                })? {
                cwasm::Lookup::Mapped(component) => (component, Some(cwasm::Publication::Hit)),
                cwasm::Lookup::Missing => {
                    return Err(BrokerHostError::CompiledArtifactMissing {
                        path: source.path().to_owned(),
                        engine_key: runtime.engine_key.clone(),
                    });
                }
            },
            CompiledCacheMode::Publisher => cache
                .publish_component(&runtime.engine, &bytes, &artifact.sha256)
                .map(|(component, publication)| (component, Some(publication)))
                .map_err(|error| BrokerHostError::CompiledArtifact {
                    path: source.path().to_owned(),
                    source: error,
                })?,
        },
        None => cwasm::stage("compile", artifact.bytes, || {
            test_component_memo::compile(
                &runtime.engine,
                &runtime.engine_key,
                &artifact.sha256,
                &bytes,
            )
        })
        .map(|component| (component, None))
        .map_err(|error| BrokerHostError::Compile {
            path: source.path().to_owned(),
            source: error,
        })?,
    };
    drop(bytes);
    let command_export = command_export(&runtime.engine, &component);
    let pre = runtime
        .linker
        .instantiate_pre(&component)
        .map_err(|error| BrokerHostError::Instantiate {
            path: source.path().to_owned(),
            stage: InstantiationStage::Link {
                provider: source.label(),
            },
            source: error,
        })?;
    let pre = bindings::ProviderPre::new(pre).map_err(|error| BrokerHostError::Instantiate {
        path: source.path().to_owned(),
        stage: InstantiationStage::Component,
        source: error,
    })?;
    let (source, expected_provider_id) = match source {
        ProviderSource::File(path) | ProviderSource::Candidate { path, .. } => (path, None),
        ProviderSource::Locked(locked) => (locked.path, Some(locked.provider_id)),
    };
    Ok(CompiledComponent {
        source,
        expected_provider_id,
        artifact_bytes: artifact.bytes,
        artifact_sha256: artifact.sha256,
        compile_ms: 0,
        publication,
        pre,
        command_export,
    })
}

fn read_source(
    path: &Path,
    expected: Option<&LockedProviderSource>,
) -> Result<(Vec<u8>, metadata::ArtifactIdentity), BrokerHostError> {
    // Reads once, capped one byte over the limit, since a second read can't prove it matches what
    // Cranelift consumed and concurrent growth could otherwise allocate unbounded memory.
    let file = std::fs::File::open(path).map_err(|error| BrokerHostError::ArtifactMetadata {
        path: path.to_path_buf(),
        source: error,
    })?;
    let metadata = file
        .metadata()
        .map_err(|error| BrokerHostError::ArtifactMetadata {
            path: path.to_path_buf(),
            source: error,
        })?;
    let maximum = expected.map_or(HARD_MAX_PROVIDER_COMPONENT_BYTES, |expected| {
        expected.artifact_bytes
    });
    if let Some(expected) = expected
        && metadata.len() != expected.artifact_bytes
    {
        return Err(BrokerHostError::ArtifactSizeMismatch {
            path: path.to_path_buf(),
            expected: expected.artifact_bytes,
            actual: metadata.len(),
        });
    }
    if metadata.len() > maximum {
        return Err(BrokerHostError::ArtifactTooLarge {
            path: path.to_path_buf(),
            actual: metadata.len(),
            maximum,
        });
    }
    let mut bytes = Vec::new();
    file.take(maximum.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|error| BrokerHostError::ArtifactMetadata {
            path: path.to_path_buf(),
            source: error,
        })?;
    let actual = bytes.len() as u64;
    if actual > maximum {
        return match expected {
            Some(expected) => Err(BrokerHostError::ArtifactSizeMismatch {
                path: path.to_path_buf(),
                expected: expected.artifact_bytes,
                actual,
            }),
            None => Err(BrokerHostError::ArtifactTooLarge {
                path: path.to_path_buf(),
                actual,
                maximum,
            }),
        };
    }
    let artifact = identify_bytes(&bytes);
    if let Some(expected) = expected {
        if artifact.bytes != expected.artifact_bytes {
            return Err(BrokerHostError::ArtifactSizeMismatch {
                path: path.to_path_buf(),
                expected: expected.artifact_bytes,
                actual: artifact.bytes,
            });
        }
        if artifact.sha256 != expected.artifact_sha256 {
            return Err(BrokerHostError::ArtifactDigestMismatch {
                path: path.to_path_buf(),
                expected: expected.artifact_sha256.clone(),
                actual: artifact.sha256,
            });
        }
    }
    Ok((bytes, artifact))
}

impl BrokerWasmProvider {
    async fn load(
        runtime: Arc<Runtime>,
        compiled: CompiledComponent,
    ) -> Result<Self, BrokerHostError> {
        let CompiledComponent {
            publication: _,
            source,
            expected_provider_id,
            artifact_bytes,
            artifact_sha256,
            compile_ms,
            pre,
            command_export,
        } = compiled;
        let manifest_json =
            describe_component(&runtime, &pre, &source, expected_provider_id.as_ref())
                .instrument(tracing::info_span!(
                    "provider.describe",
                    path = %source.display(),
                    stores = tracing::field::Empty,
                    instantiations = tracing::field::Empty,
                    fuel.consumed = tracing::field::Empty,
                ))
                .await?;
        if manifest_json.len() > runtime.limits.max_output_bytes {
            return Err(BrokerHostError::OutputTooLarge {
                provider: source.display().to_string(),
                length: manifest_json.len(),
                maximum: runtime.limits.max_output_bytes,
            });
        }
        let manifest =
            serde_json::from_str::<ProviderManifest>(&manifest_json).map_err(|error| {
                BrokerHostError::InvalidManifest {
                    path: source.clone(),
                    source: error,
                }
            })?;
        validate_manifest(&manifest, &source)?;
        if let Some(expected) = expected_provider_id
            && manifest.id != expected
        {
            return Err(BrokerHostError::ProviderIdentityMismatch {
                path: source,
                expected,
                actual: manifest.id,
            });
        }
        // Checked at load from the component's own type, so a manifest promising command words it
        // can't run fails immediately rather than mid-session on first use.
        if let Err(problem) = check_command_export(&manifest, &command_export) {
            return Err(match problem {
                CommandExportProblem::Missing => BrokerHostError::MissingCommandExport {
                    provider: manifest.id.clone(),
                    path: source.clone(),
                },
                CommandExportProblem::Mismatched { found } => {
                    BrokerHostError::CommandExportSignature {
                        provider: manifest.id.clone(),
                        path: source.clone(),
                        found,
                    }
                }
            });
        }
        tracing::info!(
            name: "provider.loaded",
            provider = %manifest.id,
            path = %source.display(),
            artifact_bytes,
            artifact_sha256 = &artifact_sha256[..artifact_sha256.len().min(12)],
            compile_ms,
            capabilities = manifest.capabilities.len(),
            command_words = manifest.command_words.len(),
            command_export = command_export_name(&command_export),
            "provider.loaded"
        );
        let mut provider = Self {
            runtime,
            pre,
            source,
            artifact_bytes,
            artifact_sha256,
            manifest,
            command_export,
            command_word_help: BTreeMap::new(),
        };
        provider.command_word_help = provider.render_command_word_help().await;
        Ok(provider)
    }

    pub async fn run_command(
        &self,
        argv: &[String],
        stdin_piped: bool,
    ) -> Result<String, BrokerHostError> {
        let length = command_input_bytes(argv);
        if length > self.runtime.limits.max_input_bytes {
            return Err(BrokerHostError::CommandInputTooLarge {
                provider: self.manifest.id.clone(),
                length,
                maximum: self.runtime.limits.max_input_bytes,
            });
        }
        match &self.command_export {
            CommandExport::Present => {}
            CommandExport::Absent => {
                return Err(BrokerHostError::MissingCommandExport {
                    provider: self.manifest.id.clone(),
                    path: self.source.clone(),
                });
            }
            CommandExport::Mismatched { found } => {
                return Err(BrokerHostError::CommandExportSignature {
                    provider: self.manifest.id.clone(),
                    path: self.source.clone(),
                    found: found.clone(),
                });
            }
        }
        let operation_timeout = self.runtime.limits.max_timeout;
        let http = HttpState::describe(self.runtime.http_ceilings(), operation_timeout)
            .map_err(|source| BrokerHostError::HttpConfiguration { source })?;
        let mut store = self.runtime.store_for_provider(
            self.manifest.id.as_str(),
            http,
            storage::StorageState::disabled(),
            ClockState::describe(),
            SettingsState::describe(),
        )?;
        let argv = argv.to_vec();
        let signature = |source: wasmtime::Error| BrokerHostError::CommandExportSignature {
            provider: self.manifest.id.clone(),
            path: self.source.clone(),
            found: source.to_string(),
        };
        let failed = |source: wasmtime::Error| BrokerHostError::RunCommand {
            provider: self.manifest.id.clone(),
            source,
        };
        let operation = async {
            let instance = self
                .pre
                .instance_pre()
                .instantiate_async(&mut store)
                .await
                .map_err(|source| BrokerHostError::Instantiate {
                    path: self.source.clone(),
                    stage: InstantiationStage::Component,
                    source,
                })?;
            store.data_mut().instantiations += 1;
            let function = instance
                .get_typed_func::<(Vec<String>, bool), (String,)>(&mut store, RUN_COMMAND_EXPORT)
                .map_err(signature)?;
            let (output,) = function
                .call_async(&mut store, (argv, stdin_piped))
                .await
                .map_err(failed)?;
            Ok::<_, BrokerHostError>(output)
        };
        #[allow(
            clippy::map_err_ignore,
            reason = "`tokio::time::error::Elapsed` carries only \"deadline has elapsed\"; the \
                      Timeout variant already names the operation and the budget it exceeded"
        )]
        let output =
            timeout(operation_timeout, operation)
                .await
                .map_err(|_| BrokerHostError::Timeout {
                    operation: format!("{RUN_COMMAND_EXPORT} {}", self.manifest.id),
                    timeout_ms: operation_timeout.as_millis() as u64,
                });
        record_store_outcome(&mut store, Some(self.runtime.limits.fuel));
        // Check refused host reads before the trap surfaces or their cause is lost.
        if store.data().clock.attempted() || store.data().settings.attempted() {
            return Err(BrokerHostError::RunCommandUsedHostImport {
                path: self.source.clone(),
            });
        }
        let output = output
            .flatten()
            .map_err(|error| invocation_budget_failure(error, store.data().limits.refusal()))?;
        if store.data().http.attempted()
            || store.data().storage.attempted()
            || store.data().assets.attempted()
        {
            return Err(BrokerHostError::RunCommandUsedHostImport {
                path: self.source.clone(),
            });
        }
        if output.len() > self.runtime.limits.max_output_bytes {
            return Err(BrokerHostError::OutputTooLarge {
                provider: self.manifest.id.to_string(),
                length: output.len(),
                maximum: self.runtime.limits.max_output_bytes,
            });
        }
        Ok(output)
    }

    async fn render_command_word_help(&self) -> BTreeMap<String, String> {
        let mut pages = BTreeMap::new();
        if self.manifest.command_words.is_empty() {
            return pages;
        }
        if let Some(page) = self.render_provider_help(&[]).await {
            pages.extend(
                self.manifest
                    .command_words
                    .iter()
                    .map(|word| (word.clone(), page.clone())),
            );
        }
        for alias in &self.manifest.aliases {
            let runs = [alias.word.as_str()]
                .into_iter()
                .chain(alias.args.iter().map(String::as_str))
                .collect::<Vec<_>>()
                .join(" ");
            let mut page = format!("`{}` runs `{runs}`.\n", alias.name);
            if let Some(help) = self.render_provider_help(&alias.args).await {
                page.push('\n');
                page.push_str(&help);
            }
            pages.insert(alias.name.clone(), bounded_command_word_help(page));
        }
        pages
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    async fn render_provider_help(&self, args: &[String]) -> Option<String> {
        let argv = args
            .iter()
            .cloned()
            .chain(["--help".to_owned()])
            .collect::<Vec<_>>();
        let json = match self.run_command(&argv, false).await {
            Ok(json) => json,
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "provider_help_failed",
                    class: "provider",
                    error: &error,
                    provider = %self.manifest.id
                );
                return None;
            }
        };
        let outcome = match serde_json::from_str::<CommandRunOutcome>(&json) {
            Ok(outcome) => outcome,
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "provider_help_failed",
                    class: "decode",
                    error: &error,
                    provider = %self.manifest.id
                );
                return None;
            }
        };
        match outcome {
            CommandRunOutcome::Rendered { stdout, status, .. }
                if status == 0 && !stdout.is_empty() =>
            {
                Some(bounded_command_word_help(stdout))
            }
            _ => {
                dekopon_core::warn_event!(
                    event: "provider_help_failed",
                    class: "no-help",
                    provider = %self.manifest.id
                );
                None
            }
        }
    }

    #[allow(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "the invocation keeps separate authority grants, cancellation, and cleanup in one owned store"
    )]
    async fn invoke(
        &self,
        test_imports: Option<&TestImports>,
        capability: &CapabilityId,
        input: &Value,
        constraints: &ExecutionConstraints,
        credential: Option<BoundCredential>,
        http: HttpInvocation,
        storage_transaction: Option<storage::Transaction>,
        mut assets: asset::AssetInputs,
        directory: Option<dekopon_http_host::asset::AssetDirectory>,
    ) -> Result<BrokerInvocationOutput, BrokerInvocationFailure> {
        validate_authorized_constraints(constraints, &self.runtime.limits)?;
        let Some(declared) = self
            .manifest
            .capabilities
            .iter()
            .find(|candidate| &candidate.id == capability)
        else {
            return Err(BrokerHostError::ProviderDoesNotImplement {
                provider: self.manifest.id.clone(),
                capability: capability.clone(),
            }
            .into());
        };
        if !input.is_object() {
            return Err(BrokerHostError::InputNotObject {
                capability: capability.clone(),
            }
            .into());
        }
        let input_json = serde_json::to_string(input)
            .map_err(|source| BrokerHostError::SerializeInput { source })?;
        if input_json.len() > self.runtime.limits.max_input_bytes {
            return Err(BrokerHostError::InputTooLarge {
                capability: capability.clone(),
                length: input_json.len(),
                maximum: self.runtime.limits.max_input_bytes,
            }
            .into());
        }

        let settings = test_imports
            .and_then(|imports| imports.settings.clone())
            .or_else(|| {
                self.runtime
                    .provider_settings
                    .get(&self.manifest.id)
                    .cloned()
            });
        let derivable = match declared.reuse {
            // The key covers the login a call was authorized with, which is not known yet here.
            Reuse::Derived if http.logins.is_some() => None,
            Reuse::Derived => derivation::Derivable::for_invocation(
                &derivation::Origin {
                    provider: self.manifest.id.as_str(),
                    capability: capability.as_str(),
                    artifact_sha256: &self.artifact_sha256,
                    settings: settings.as_deref(),
                },
                input,
                constraints,
                &assets,
            ),
            Reuse::Never => None,
        };
        let reused = derivable.as_ref().and_then(derivation::Derivable::retained);

        let operation_timeout = Duration::from_millis(constraints.timeout_ms);
        let mut ceilings = self.runtime.http_ceilings();
        if let Some(pin) = test_imports.and_then(|imports| imports.loopback_https_pin.as_ref()) {
            ceilings.loopback_https_pin = Some(pin.clone());
        }
        let mut http = match HttpState::invoke(
            constraints.http.clone(),
            constraints.secret_use.clone(),
            credential,
            http,
            ceilings,
            operation_timeout,
        ) {
            Ok(http) => http,
            Err(source) => return Err(BrokerHostError::HttpConfiguration { source }.into()),
        };
        if let Some(&format) = self.runtime.usage_receipts.get(&self.manifest.id) {
            http.client.set_usage_format(format);
        }
        #[cfg(feature = "native-test")]
        let http = match test_imports.and_then(|imports| imports.http_transport.clone()) {
            Some(transport) => HttpState {
                client: http.client.with_test_transport(transport),
            },
            None => http,
        };
        let storage_state = storage::StorageState::granted(storage_transaction);
        let fuel = self.runtime.limits.fuel_for_capability(capability);
        tracing::Span::current().record("fuel.limit", fuel);
        let mut store = self.runtime.store_with_fuel(
            StoreProfile {
                provider: self.manifest.id.as_str(),
                fuel,
            },
            http,
            storage_state,
            ClockState::invoke(
                test_imports
                    .and_then(|imports| imports.clock)
                    .or(self.runtime.test_clock),
            ),
            SettingsState::invoke(settings),
        )?;
        let end = CallEnd {
            peer_gone: assets.cancel.take(),
            call: std::mem::take(&mut assets.call),
        };
        store.data_mut().stdio = stdio::StdioState::invoke(assets.streams.take())
            .map_err(|source| BrokerHostError::StdioAdmission { source })?;
        store.data_mut().spawn =
            spawn::SpawnState::invoke(assets.upcalls.take(), self.runtime.limits.max_input_bytes);
        store.data_mut().assets = asset::AssetState::invoke(
            assets,
            constraints.asset.clone().unwrap_or_default(),
            directory,
            format!("provider:{capability}"),
        )
        .await
        .map_err(|source| BrokerHostError::AssetInput { source })?;
        // Reads the actual initial fuel balance rather than assuming the configured budget applies,
        // since an unavailable observation must not be treated as zero usage.
        let initial_fuel = store.get_fuel().ok();
        store
            .data_mut()
            .limits
            .observe_invocation(capability.as_str(), initial_fuel);
        let started = tokio::time::Instant::now();
        // The store outlives the guest on every path, including a timeout dropping the operation
        // future, so dispatched-call evidence is harvested exactly once regardless of outcome.
        let mut executed = self
            .execute_in_store(
                &mut store,
                capability,
                &input_json,
                reused,
                constraints,
                operation_timeout,
                end,
            )
            .await;
        executed = executed
            .map_err(|error| invocation_budget_failure(error, store.data().limits.refusal()));
        store.data_mut().stdio.close();
        store.data_mut().spawn = spawn::SpawnState::default();
        let clock = store.data().stdio.clock.clone();
        if let Err(dekopon_http_host::asset::DrainTimeout) = store
            .data()
            .assets
            .drain(clock.remaining(operation_timeout, started))
            .await
        {
            executed = Err(BrokerHostError::Timeout {
                operation: format!("drain assets for {capability}"),
                timeout_ms: constraints.timeout_ms,
            });
        }
        // A caught, typed disk failure stays terminal even if later guest work times out or is
        // refused; never infer exhaustion from cancellation itself.
        if matches!(
            store.data().assets.violation().map(|failure| failure.code),
            Some(dekopon_provider_sdk::asset::AssetErrorCode::OverBudget)
        ) {
            executed = Err(BrokerHostError::AssetOverBudget);
        }
        record_stream_trace(&store.data().stdio);
        if derivable.is_some() {
            tracing::Span::current().record("asset.reused", reused.is_some());
        }
        let mut stderr = store.data_mut().stdio.take_stderr();
        executed = match executed {
            Ok(0) => Ok(0),
            Ok(status) => Err(BrokerHostError::ProviderFailure {
                provider: self.manifest.id.clone(),
                capability: capability.clone(),
                status,
                last_http: store.data().http.client.last_outcome(),
                stderr: std::mem::take(&mut stderr),
            }),
            Err(error) => Err(error),
        };
        let commit = executed.is_ok();
        let usage = record_store_outcome(&mut store, initial_fuel);
        let mut data = store.into_data().finish_guest(derivable.filter(|_| commit));
        if let Err(source) = data.storage.finish(commit).await {
            executed = Err(BrokerHostError::Storage { source });
        }
        data.limits.finish(match &executed {
            Ok(_) => "succeeded",
            Err(BrokerHostError::ProviderFailure { .. }) => "provider-error",
            Err(BrokerHostError::Timeout { .. }) => "timeout",
            Err(BrokerHostError::PeerDisconnected) => "peer-disconnected",
            Err(BrokerHostError::BrokerStopping) => "broker-stopping",
            Err(BrokerHostError::MemoryBudgetExhausted { .. }) => "host-memory-budget",
            Err(error) if error.is_fuel_exhausted() => "fuel-exhausted",
            Err(BrokerHostError::Invoke { .. }) => "trap",
            Err(BrokerHostError::Instantiate { .. }) => "instantiation-error",
            Err(_) => "host-error",
        });
        let storage = data.storage.take_evidence();
        let http_calls = data.http_calls;
        match executed {
            Ok(_) => Ok(BrokerInvocationOutput {
                provider: self.manifest.id.clone(),
                capability: capability.clone(),
                stderr,
                assets: data.assets,
                http_calls,
                storage,
                usage,
            }),
            Err(error) => Err(BrokerInvocationFailure {
                error: Box::new(error),
                interrupted_stderr: stderr.into_boxed_str(),
                http_calls,
                storage,
                usage,
            }),
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the host keeps the authorized budget and peer cancellation separate from guest inputs"
    )]
    async fn execute_in_store(
        &self,
        store: &mut Store<StoreState>,
        capability: &CapabilityId,
        input_json: &str,
        reused: Option<&DerivedAsset>,
        constraints: &ExecutionConstraints,
        operation_timeout: Duration,
        end: CallEnd,
    ) -> Result<u8, BrokerHostError> {
        let clock = store.data().stdio.clock.clone();
        let operation = async {
            if let Some(retained) = reused {
                let stdio = &mut store.data_mut().stdio;
                if stdio
                    .write_stdout(retained.derivation.stdout.as_bytes())
                    .await
                    .is_err()
                {
                    stdio.append_stderr("output-closed: stdout's reader has gone\n");
                    return Ok(Err(141));
                }
                stdio.append_stderr(&format!(
                    "chat-asset:{} reused from an earlier identical call, not sent\n",
                    retained.id
                ));
                return Ok(Ok(()));
            }
            let bindings = self
                .pre
                .instantiate_async(&mut *store)
                .await
                .map_err(|source| BrokerHostError::Instantiate {
                    path: self.source.clone(),
                    stage: InstantiationStage::Component,
                    source,
                })?;
            store.data_mut().instantiations += 1;
            bindings
                .call_invoke(&mut *store, capability.as_str(), input_json)
                .await
                .map_err(|source| BrokerHostError::Invoke {
                    provider: self.manifest.id.clone(),
                    capability: capability.clone(),
                    source,
                })
        };
        #[allow(
            clippy::map_err_ignore,
            reason = "`tokio::time::error::Elapsed` carries only \"deadline has elapsed\"; the \
                      Timeout variant already names the operation and the budget it exceeded"
        )]
        let operation_result = tokio::select! {
            biased;
            result = clock.run(operation_timeout, operation) => result,
            error = end.reached() => return Err(error),
        }
        .ok_or_else(|| BrokerHostError::Timeout {
            operation: format!("invoke {capability}"),
            timeout_ms: constraints.timeout_ms,
        })?;
        // Host policy violations win even if the guest catches the error or a failing destructor
        // turns it into a trap; check policy before trusting the guest's result.
        if let Some(reason) = store.data().clock.failure() {
            return Err(BrokerHostError::HostCallRejected {
                provider: self.manifest.id.clone(),
                capability: capability.clone(),
                reason,
            });
        }
        let data = store.data_mut();
        if let Some(reason) = data.http.client.take_policy_violation(data.stdio.stderr()) {
            return Err(BrokerHostError::HostCallRejected {
                provider: self.manifest.id.clone(),
                capability: capability.clone(),
                reason: HostCallRejection::Http(reason),
            });
        }
        if let Some(failure) = store.data().assets.violation() {
            return Err(BrokerHostError::HostCallRejected {
                provider: self.manifest.id.clone(),
                capability: capability.clone(),
                reason: HostCallRejection::AssetCallRejected(failure.clone()),
            });
        }
        if let Some(reason) = store.data().storage.violation() {
            return Err(BrokerHostError::StorageCallRejected {
                provider: self.manifest.id.clone(),
                capability: capability.clone(),
                reason,
            });
        }
        match operation_result? {
            Ok(()) => Ok(0),
            Err(0) => {
                store.data_mut().stdio.note_zero_status();
                Ok(1)
            }
            Err(status) => Ok(status),
        }
    }
}

#[derive(Default)]
struct CallEnd {
    peer_gone: Option<tokio::sync::watch::Receiver<bool>>,
    call: OpenCall,
}

impl CallEnd {
    async fn reached(mut self) -> BrokerHostError {
        let peer_gone = async {
            if let Some(signal) = self.peer_gone.as_mut()
                && signal.wait_for(|gone| *gone).await.is_ok()
            {
                return;
            }
            std::future::pending().await
        };
        tokio::select! {
            biased;
            () = peer_gone => BrokerHostError::PeerDisconnected,
            () = self.call.spent() => BrokerHostError::BrokerStopping,
        }
    }
}

#[derive(Clone, Debug)]
enum Storage {
    Host(StorageHost),
    Validation,
}

#[derive(Clone, Debug)]
pub struct BrokerProviderRegistry {
    providers: Vec<BrokerWasmProvider>,
    routes: BTreeMap<CapabilityId, usize>,
    storage: Option<Storage>,
    assets: Option<dekopon_http_host::asset::AssetDirectory>,
    #[cfg(feature = "native-test")]
    test_imports: Option<TestImports>,
    compiled_cache: CompiledCacheCounts,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct CompiledCacheCounts {
    pub hits: usize,
    pub misses: usize,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PrecompileReport {
    pub providers: usize,
    pub compiled: usize,
    pub repaired: usize,
    pub removed_files: u64,
    pub removed_bytes: u64,
}

pub async fn precompile(
    sources: Vec<LockedProviderSource>,
    cwasm_dir: PathBuf,
) -> Result<PrecompileReport, BrokerHostError> {
    let parent = tracing::Span::current();
    offload(move || parent.in_scope(|| precompile_sources(&sources, &cwasm_dir)))
        .await
        .map_err(|source| BrokerHostError::PrecompileWorker {
            source: dekopon_core::TaskOutcome::from(source),
        })?
}

fn precompile_sources(
    sources: &[LockedProviderSource],
    cwasm_dir: &Path,
) -> Result<PrecompileReport, BrokerHostError> {
    let engine = host::engine(host::config()).map_err(|error| match error {
        EngineError::Engine { source } => BrokerHostError::Engine { source },
    })?;
    let mut report = PrecompileReport {
        providers: sources.len(),
        ..PrecompileReport::default()
    };
    let span = tracing::Span::current();
    for locked in sources {
        let (bytes, artifact) = read_source(locked.path(), Some(locked))?;
        let cache = cwasm::Cache::new(cwasm_dir.to_owned(), &engine);
        let publication = cache
            .precompile_component(&engine, &bytes, &artifact.sha256)
            .map_err(|source| BrokerHostError::CompiledArtifact {
                path: locked.path().to_owned(),
                source,
            })?;
        match publication {
            cwasm::Publication::Hit => {}
            cwasm::Publication::Compiled => report.compiled += 1,
            cwasm::Publication::Repaired => {
                report.compiled += 1;
                report.repaired += 1;
            }
        }
        span.record("compiled", report.compiled);
        span.record("repaired", report.repaired);
    }
    let cache = cwasm::Cache::new(cwasm_dir.to_owned(), &engine);
    let removed = cache
        .prune(sources.iter().map(LockedProviderSource::artifact_sha256))
        .map_err(|source| BrokerHostError::CacheMaintenance {
            path: cwasm_dir.to_owned(),
            source,
        })?;
    report.removed_files = removed.files;
    report.removed_bytes = removed.bytes;
    span.record("removed_files", report.removed_files);
    span.record("removed_bytes", report.removed_bytes);
    Ok(report)
}

impl BrokerProviderRegistry {
    pub async fn load<I, P>(sources: I, limits: BrokerHostLimits) -> Result<Self, BrokerHostError>
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        Self::load_with_storage(sources, limits, None).await
    }

    pub async fn load_with_storage<I, P>(
        sources: I,
        limits: BrokerHostLimits,
        storage_host: Option<StorageHost>,
    ) -> Result<Self, BrokerHostError>
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        Self::load_with_options(sources, limits, storage_host, &BrokerHostOptions::default()).await
    }

    pub async fn load_with_options<I, P>(
        sources: I,
        limits: BrokerHostLimits,
        storage_host: Option<StorageHost>,
        options: &BrokerHostOptions,
    ) -> Result<Self, BrokerHostError>
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        Self::load_paths(sources, limits, storage_host.map(Storage::Host), options).await
    }

    pub async fn load_for_validation<I, P>(
        sources: I,
        limits: BrokerHostLimits,
        options: &BrokerHostOptions,
    ) -> Result<Self, BrokerHostError>
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        Self::load_paths(sources, limits, Some(Storage::Validation), options).await
    }

    async fn load_paths<I, P>(
        sources: I,
        limits: BrokerHostLimits,
        storage: Option<Storage>,
        options: &BrokerHostOptions,
    ) -> Result<Self, BrokerHostError>
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        Self::load_sources(
            sources
                .into_iter()
                .map(|source| ProviderSource::File(source.into())),
            limits,
            storage,
            options,
        )
        .await
    }

    pub async fn load_candidates(
        candidates: Vec<(PathBuf, String)>,
        options: &BrokerHostOptions,
    ) -> Result<Self, BrokerHostError> {
        Self::load_sources(
            candidates
                .into_iter()
                .map(|(path, reference)| ProviderSource::Candidate { path, reference }),
            BrokerHostLimits::default(),
            None,
            options,
        )
        .await
    }

    pub async fn load_locked_with_options<I>(
        sources: I,
        limits: BrokerHostLimits,
        storage_host: Option<StorageHost>,
        options: &BrokerHostOptions,
    ) -> Result<Self, BrokerHostError>
    where
        I: IntoIterator<Item = LockedProviderSource>,
    {
        Self::load_sources(
            sources.into_iter().map(ProviderSource::Locked),
            limits,
            storage_host.map(Storage::Host),
            options,
        )
        .await
    }

    pub async fn load_locked_for_validation<I>(
        sources: I,
        limits: BrokerHostLimits,
        options: &BrokerHostOptions,
    ) -> Result<Self, BrokerHostError>
    where
        I: IntoIterator<Item = LockedProviderSource>,
    {
        Self::load_sources(
            sources.into_iter().map(ProviderSource::Locked),
            limits,
            Some(Storage::Validation),
            options,
        )
        .await
    }

    async fn load_sources<I>(
        sources: I,
        limits: BrokerHostLimits,
        storage: Option<Storage>,
        options: &BrokerHostOptions,
    ) -> Result<Self, BrokerHostError>
    where
        I: IntoIterator<Item = ProviderSource>,
    {
        let sources = sources.into_iter().collect::<Vec<_>>();
        let span = tracing::info_span!(
            "provider.registry_load",
            providers = sources.len(),
            mmap = options.cwasm_dir.is_some(),
            elapsed_us = tracing::field::Empty,
            outcome = tracing::field::Empty
        );
        let started = Instant::now();
        let mut compiled_cache = CompiledCacheCounts::default();
        let result = async {
            if sources.is_empty() {
                return Err(BrokerHostError::NoProviders);
            }
            let runtime = Arc::new(Runtime::new(limits, options)?);
            let mut providers = Vec::with_capacity(sources.len());
            let mut scan = ConflictScan::new();
            for source in sources {
                let task_runtime = Arc::clone(&runtime);
                let path = source.path().to_owned();
                let span = tracing::Span::current();
                let compiling =
                    offload(move || span.in_scope(|| compile_component(&task_runtime, source)));
                let compiled = compiling.await.map_err(|join| BrokerHostError::Compile {
                    path,
                    source: wasmtime::Error::new(dekopon_core::TaskOutcome::from(join)),
                })??;
                match compiled.publication {
                    Some(cwasm::Publication::Hit) => compiled_cache.hits += 1,
                    Some(cwasm::Publication::Compiled | cwasm::Publication::Repaired) => {
                        compiled_cache.misses += 1;
                    }
                    None => {}
                }
                let provider = BrokerWasmProvider::load(Arc::clone(&runtime), compiled).await?;
                scan.record(&provider.manifest, providers.len());
                providers.push(provider);
            }

            let routes = scan
                .finish()
                .map_err(|report| BrokerHostError::ConflictingProviders {
                    report: Box::new(report),
                })?;
            Ok(Self {
                providers,
                routes,
                storage,
                assets: None,
                #[cfg(feature = "native-test")]
                test_imports: None,
                compiled_cache,
            })
        }
        .instrument(span.clone())
        .await;
        let elapsed_us = cwasm::micros(started);
        let outcome = if result.is_ok() {
            "succeeded"
        } else {
            "failed"
        };
        span.record("elapsed_us", elapsed_us);
        span.record("outcome", outcome);
        span.in_scope(|| {
            tracing::info!(
                name: "provider.registry.loaded",
                elapsed_us,
                outcome,
                compiled_cache_hits = compiled_cache.hits,
                compiled_cache_misses = compiled_cache.misses,
                "provider.registry.loaded"
            );
        });
        result
    }

    #[must_use]
    pub const fn compiled_cache_counts(&self) -> CompiledCacheCounts {
        self.compiled_cache
    }

    pub fn command_names_by_provider(&self) -> impl Iterator<Item = (&ProviderId, &str)> {
        self.providers.iter().flat_map(|provider| {
            provider
                .manifest
                .command_names()
                .map(|name| (&provider.manifest.id, name))
        })
    }

    #[must_use]
    pub fn command_word_help(&self) -> BTreeMap<String, String> {
        let mut pages = BTreeMap::new();
        for provider in &self.providers {
            pages.extend(
                provider
                    .command_word_help
                    .iter()
                    .map(|(word, page)| (word.clone(), page.clone())),
            );
        }
        pages
    }

    #[must_use]
    pub fn command_words(&self) -> Vec<String> {
        let mut words = self
            .providers
            .iter()
            .flat_map(|provider| provider.manifest.command_names().map(str::to_owned))
            .collect::<Vec<_>>();
        words.sort();
        words.dedup();
        words
    }

    pub async fn run_command(
        &self,
        word: &str,
        argv: &[String],
        stdin_piped: bool,
    ) -> Result<CommandRunOutcome, BrokerHostError> {
        let (provider, word, argv) = self
            .providers
            .iter()
            .find_map(|provider| {
                provider
                    .manifest
                    .command_target(word)
                    .map(|target| (provider, target.word, target.argv(argv)))
            })
            .ok_or_else(|| BrokerHostError::UnknownCommandWord {
                word: word.to_owned(),
            })?;
        let span = tracing::info_span!(
            "provider.run_command",
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            provider = %provider.manifest.id,
            word,
            command.export = command_export_name(&provider.command_export),
            command.arguments = tracing::field::Empty,
            command.arguments.bytes = tracing::field::Empty,
            command.stdin.piped = stdin_piped,
            command.output = tracing::field::Empty,
            command.output.bytes = tracing::field::Empty,
            stores = tracing::field::Empty,
            instantiations = tracing::field::Empty,
            fuel.consumed = tracing::field::Empty,
        );
        let arguments = Value::Array(argv.iter().cloned().map(Value::String).collect()).to_string();
        span.record(
            "command.arguments",
            &*dekopon_core::bounded_attribute(&arguments),
        );
        span.record("command.arguments.bytes", arguments.len());
        let mut pending = PendingCommand(&span, SpanOutcome::OutcomeUnknown);
        let result = provider
            .run_command(&argv, stdin_piped)
            .instrument(span.clone())
            .await
            .and_then(|json| {
                span.record("command.output", &*dekopon_core::bounded_attribute(&json));
                span.record("command.output.bytes", json.len());
                serde_json::from_str::<CommandRunOutcome>(&json).map_err(|source| {
                    BrokerHostError::InvalidCommandRun {
                        provider: provider.manifest.id.clone(),
                        source,
                    }
                })
            });
        pending.1 = command_outcome(&result);
        result
    }

    pub fn manifests(&self) -> impl ExactSizeIterator<Item = &ProviderManifest> {
        self.providers.iter().map(|provider| &provider.manifest)
    }

    #[must_use]
    pub fn artifact_sha256(&self, id: &ProviderId) -> Option<&str> {
        self.providers
            .iter()
            .find(|provider| &provider.manifest.id == id)
            .map(|provider| provider.artifact_sha256.as_str())
    }

    pub fn loaded_provider_metadata(
        &self,
    ) -> impl ExactSizeIterator<Item = LoadedProviderMetadata> + '_ {
        self.providers
            .iter()
            .map(|provider| LoadedProviderMetadata {
                source: provider.source.clone(),
                artifact_bytes: provider.artifact_bytes,
                artifact_sha256: provider.artifact_sha256.clone(),
                manifest: provider.manifest.clone(),
            })
    }

    #[expect(
        clippy::expect_used,
        reason = "load_sources rejects empty input and loads every provider before constructing the immutable registry"
    )]
    fn runtime(&self) -> &Runtime {
        &self
            .providers
            .first()
            .expect("a registry is constructed with at least one provider")
            .runtime
    }

    pub fn set_assets(&mut self, directory: dekopon_http_host::asset::AssetDirectory) {
        self.assets = Some(directory);
    }

    #[must_use]
    pub fn http_ceilings(&self) -> HttpHostCeilings {
        self.runtime().http_ceilings()
    }

    #[must_use]
    pub fn storage_host(&self) -> Option<StorageHost> {
        match &self.storage {
            Some(Storage::Host(host)) => Some(host.clone()),
            Some(Storage::Validation) | None => None,
        }
    }

    #[must_use]
    pub fn capability(
        &self,
        capability: &CapabilityId,
    ) -> Option<(&ProviderId, &ProviderCapability)> {
        let provider = &self.providers[*self.routes.get(capability)?];
        let capability = provider
            .manifest
            .capabilities
            .iter()
            .find(|candidate| &candidate.id == capability)?;
        Some((&provider.manifest.id, capability))
    }

    pub fn capabilities(&self) -> impl Iterator<Item = (&ProviderId, &ProviderCapability)> {
        self.routes.keys().filter_map(|id| self.capability(id))
    }

    pub fn validate_constraints(
        &self,
        constraints: &ExecutionConstraints,
    ) -> Result<(), BrokerHostError> {
        if constraints.storage.is_some() && self.storage.is_none() {
            return Err(BrokerHostError::StorageDisabled);
        }
        let runtime = self.runtime();
        validate_authorized_constraints(constraints, &runtime.limits)
    }

    pub async fn invoke(
        &self,
        authorized: AuthorizedInvocation,
        credential: Option<BoundCredential>,
        assets: asset::AssetInputs,
    ) -> Result<BrokerInvocationOutput, BrokerInvocationFailure> {
        self.invoke_with_storage(
            authorized,
            credential,
            None,
            HttpInvocation::default(),
            assets,
        )
        .await
    }

    #[cfg(feature = "native-test")]
    #[must_use]
    pub fn with_test_http_transport(
        mut self,
        transport: dekopon_http_host::test_transport::Transport,
    ) -> Self {
        self.test_imports = Some(TestImports {
            http_transport: Some(transport),
            ..TestImports::default()
        });
        self
    }

    pub async fn invoke_with_storage(
        &self,
        authorized: AuthorizedInvocation,
        credential: Option<BoundCredential>,
        storage_grant: Option<StorageGrant>,
        invocation: HttpInvocation,
        assets: asset::AssetInputs,
    ) -> Result<BrokerInvocationOutput, BrokerInvocationFailure> {
        #[cfg(feature = "native-test")]
        let test_imports = self.test_imports.as_ref();
        #[cfg(not(feature = "native-test"))]
        let test_imports = None;
        self.invoke_authorized(
            authorized,
            credential,
            storage_grant,
            invocation,
            assets,
            test_imports,
        )
        .await
    }

    pub async fn invoke_with_test_imports(
        &self,
        authorized: AuthorizedInvocation,
        slots: ChatSlotValues,
        assets: asset::AssetInputs,
        test_imports: Option<&TestImports>,
    ) -> Result<BrokerInvocationOutput, BrokerInvocationFailure> {
        #[cfg(feature = "native-test")]
        let credential = test_imports.and_then(|imports| imports.credential.clone());
        #[cfg(not(feature = "native-test"))]
        let credential = None;
        self.invoke_authorized(
            authorized,
            credential,
            None,
            HttpInvocation {
                slots,
                ..HttpInvocation::default()
            },
            assets,
            test_imports,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the authorization, credential, storage grant and chat slots are separate grants \
                  the broker hands over once each"
    )]
    async fn invoke_authorized(
        &self,
        authorized: AuthorizedInvocation,
        credential: Option<BoundCredential>,
        storage_grant: Option<StorageGrant>,
        http: HttpInvocation,
        assets: asset::AssetInputs,
        test_imports: Option<&TestImports>,
    ) -> Result<BrokerInvocationOutput, BrokerInvocationFailure> {
        let storage_backed = authorized.constraints().storage.is_some();
        let proposal = authorized.proposal();
        let provider_index = self
            .routes
            .get(&proposal.capability)
            .copied()
            .ok_or_else(|| BrokerHostError::UnknownCapability {
                capability: proposal.capability.clone(),
            })?;
        let provider = &self.providers[provider_index];
        if &provider.manifest.id != authorized.provider() {
            return Err(BrokerHostError::AuthorizedProviderMismatch {
                capability: proposal.capability.clone(),
                authorized: authorized.provider().clone(),
                routed: provider.manifest.id.clone(),
            }
            .into());
        }
        let secret_grant = authorized.constraints().secret_use.as_ref();
        if credential
            .as_ref()
            .is_some_and(|credential| !credential.matches_secret_grant(secret_grant))
            || (secret_grant.is_some() && credential.is_none())
        {
            return Err(BrokerHostError::SecretCredentialMismatch.into());
        }
        let storage_transaction = match (&authorized.constraints().storage, storage_grant) {
            (None, None) => None,
            (None, Some(_)) => return Err(BrokerHostError::UnexpectedStorageGrant.into()),
            (Some(_), None) => return Err(BrokerHostError::MissingStorageGrant.into()),
            #[allow(
                clippy::map_err_ignore,
                reason = "an offload join failure distinguishes only a panic from \
                          runtime cancellation, and the panic hook has already printed the panic \
                          with its location; `storage::StorageState::call` classes the same \
                          failure as `Io` for the same reason"
            )]
            (Some(constraints), Some(grant)) => {
                if grant.invocation() != &proposal.id
                    || grant.capability() != &proposal.capability
                    || grant.provider() != authorized.provider()
                    || grant.interface() != constraints.interface
                    || grant.access() != constraints.access
                    || grant.scope() != constraints.scope
                    || grant.shared_namespace() != constraints.namespace.as_ref()
                {
                    return Err(BrokerHostError::StorageGrantMismatch.into());
                }
                let host = self
                    .storage_host()
                    .ok_or(BrokerHostError::StorageDisabled)?;
                Some(
                    storage::offload_storage(move || {
                        if grant.interface() == StorageInterface::Workspace {
                            host.begin_workspace(grant)
                                .map(|session| storage::Transaction::Workspace(Box::new(session)))
                        } else {
                            host.begin(grant)
                                .map(|handle| storage::Transaction::Namespace(Box::new(handle)))
                        }
                    })
                    .await
                    .map_err(|_| BrokerHostError::Storage {
                        source: dekopon_storage_host::StorageHostError::Io,
                    })?
                    .map_err(|source| BrokerHostError::Storage { source })?,
                )
            }
        };
        let span = tracing::info_span!(
            "provider.invoke",
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            capability = %proposal.capability,
            provider = %provider.manifest.id,
            input = tracing::field::Empty,
            input.bytes = tracing::field::Empty,
            stdin.bytes = tracing::field::Empty,
            stdin.prefix = tracing::field::Empty,
            stdout.bytes = tracing::field::Empty,
            stdout.prefix = tracing::field::Empty,
            stderr.bytes = tracing::field::Empty,
            stderr.prefix = tracing::field::Empty,
            storage = tracing::field::Empty,
            stores = tracing::field::Empty,
            instantiations = tracing::field::Empty,
            fuel.limit = tracing::field::Empty,
            fuel.consumed = tracing::field::Empty,
            asset.reused = tracing::field::Empty,
        );
        let input = dekopon_core::bounded_display(&proposal.input);
        span.record("input", tracing::field::display(input.text()));
        span.record("input.bytes", input.bytes());
        if storage_backed {
            span.record("storage", true);
        }
        let result = provider
            .invoke(
                test_imports,
                &proposal.capability,
                &proposal.input,
                authorized.constraints(),
                credential,
                http,
                storage_transaction,
                assets,
                test_imports
                    .and_then(|imports| imports.assets.as_ref())
                    .or(self.assets.as_ref())
                    .cloned(),
            )
            .instrument(span.clone())
            .await;
        invocation_outcome(&result).record(&span);
        result
    }
}

fn record_stream_trace(stream: &stdio::StdioState) {
    let span = tracing::Span::current();
    for (name, trace) in [
        ("stdin", &stream.stdin_trace),
        ("stdout", &stream.stdout_trace),
        ("stderr", &stream.stderr_trace),
    ] {
        span.record(format!("{name}.bytes").as_str(), trace.bytes);
        span.record(format!("{name}.prefix").as_str(), trace.prefix().as_str());
    }
}

fn record_store_outcome(store: &mut Store<StoreState>, supplied: Option<u64>) -> Option<CallUsage> {
    let span = tracing::Span::current();
    span.record("instantiations", store.data().instantiations);
    let remaining = store.get_fuel().ok();
    let consumed = supplied
        .zip(remaining)
        .map(|(supplied, remaining)| supplied.saturating_sub(remaining));
    if let Some(consumed) = consumed {
        span.record("fuel.consumed", consumed);
    }
    let limits = &mut store.data_mut().limits;
    limits.record_remaining_fuel(remaining);
    consumed.map(|fuel| CallUsage {
        fuel,
        peak_memory_bytes: limits.peak_bytes(),
    })
}

const fn command_export_name(export: &CommandExport) -> &'static str {
    match export {
        CommandExport::Present => RUN_COMMAND_EXPORT,
        CommandExport::Absent | CommandExport::Mismatched { .. } => "none",
    }
}

fn bounded_command_word_help(mut page: String) -> String {
    if page.len() <= MAX_COMMAND_WORD_HELP_BYTES {
        return page;
    }
    let mut end = MAX_COMMAND_WORD_HELP_BYTES;
    while !page.is_char_boundary(end) {
        end -= 1;
    }
    page.truncate(end);
    page.push_str(&format!("\n[--help truncated at {end} bytes]"));
    page
}

async fn describe_component(
    runtime: &Runtime,
    pre: &bindings::ProviderPre<StoreState>,
    source: &Path,
    provider: Option<&ProviderId>,
) -> Result<String, BrokerHostError> {
    let operation_timeout = runtime.limits.max_timeout;
    let http = HttpState::describe(runtime.http_ceilings(), operation_timeout)
        .map_err(|source| BrokerHostError::HttpConfiguration { source })?;
    let mut store = runtime.store_for_provider(
        provider
            .map(ProviderId::as_str)
            .unwrap_or_else(|| source.to_str().unwrap_or("unknown-provider")),
        http,
        storage::StorageState::disabled(),
        ClockState::describe(),
        SettingsState::describe(),
    )?;
    let operation = async {
        let bindings = pre.instantiate_async(&mut store).await.map_err(|error| {
            BrokerHostError::Instantiate {
                path: source.to_path_buf(),
                stage: InstantiationStage::Component,
                source: error,
            }
        })?;
        store.data_mut().instantiations += 1;
        bindings
            .call_describe(&mut store)
            .await
            .map_err(|error| BrokerHostError::Describe {
                path: source.to_path_buf(),
                source: error,
            })
    };
    #[allow(
        clippy::map_err_ignore,
        reason = "`tokio::time::error::Elapsed` carries only \"deadline has elapsed\"; the Timeout \
                  variant already names the operation and the budget it exceeded"
    )]
    let manifest =
        timeout(operation_timeout, operation)
            .await
            .map_err(|_| BrokerHostError::Timeout {
                operation: format!("describe {}", source.display()),
                timeout_ms: operation_timeout.as_millis() as u64,
            });
    record_store_outcome(&mut store, Some(runtime.limits.fuel));
    // Check refused host reads before the trap surfaces or their cause is lost.
    if store.data().clock.attempted() || store.data().settings.attempted() {
        return Err(BrokerHostError::DescribeUsedHostImport {
            path: source.to_path_buf(),
        });
    }
    let manifest = manifest??;
    if store.data().http.attempted()
        || store.data().storage.attempted()
        || store.data().assets.attempted()
    {
        return Err(BrokerHostError::DescribeUsedHostImport {
            path: source.to_path_buf(),
        });
    }
    Ok(manifest)
}

fn invocation_budget_failure(
    error: BrokerHostError,
    refusal: Option<memory::BudgetRefusal>,
) -> BrokerHostError {
    match refusal {
        Some(refusal) => BrokerHostError::MemoryBudgetExhausted {
            requested: refusal.requested,
            maximum: refusal.maximum,
        },
        None => error,
    }
}

fn validate_limits(limits: &BrokerHostLimits) -> Result<(), BrokerHostError> {
    host::validate_limits(
        &limits.store_bounds(),
        &[
            ("max_input_bytes", limits.max_input_bytes as u128),
            ("max_output_bytes", limits.max_output_bytes as u128),
            ("max_http_requests", u128::from(limits.max_http_requests)),
            (
                "max_http_request_bytes",
                u128::from(limits.max_http_request_bytes),
            ),
            (
                "max_http_response_bytes",
                u128::from(limits.max_http_response_bytes),
            ),
            ("max_http_headers", limits.max_http_headers as u128),
            (
                "max_http_header_bytes",
                limits.max_http_header_bytes as u128,
            ),
            ("fuel", u128::from(limits.fuel)),
            ("max_timeout", limits.max_timeout.as_nanos()),
        ],
    )
    .map_err(|zero| BrokerHostError::InvalidLimit { name: zero.name })
}

fn validate_authorized_constraints(
    constraints: &ExecutionConstraints,
    limits: &BrokerHostLimits,
) -> Result<(), BrokerHostError> {
    if constraints.timeout_ms == 0
        || Duration::from_millis(constraints.timeout_ms) > limits.max_timeout
    {
        return Err(BrokerHostError::AuthorizationExceedsHostLimit {
            field: "timeout_ms",
        });
    }
    if let Some(secret) = &constraints.secret_use {
        secret
            .validate()
            .map_err(|source| BrokerHostError::InvalidSecretAuthorization { source })?;
        let Some(http) = &constraints.http else {
            return Err(BrokerHostError::SecretAuthorizationExceedsHttp);
        };
        if secret.max_injections > http.max_requests
            || secret
                .allowed_hosts
                .iter()
                .any(|host| !http.allowed_hosts.contains(host))
            || secret
                .allowed_methods
                .iter()
                .any(|method| !http.allowed_methods.contains(method))
        {
            return Err(BrokerHostError::SecretAuthorizationExceedsHttp);
        }
    }
    if let Some(http) = &constraints.http {
        if http.allowed_hosts.is_empty()
            || http.allowed_methods.is_empty()
            || http.max_requests == 0
            || http.max_request_bytes == 0
            || http.max_response_bytes == 0
        {
            return Err(BrokerHostError::InvalidHttpAuthorization);
        }
        if http.max_requests > limits.max_http_requests
            || http.max_request_bytes > limits.max_http_request_bytes
            || http.max_response_bytes > limits.max_http_response_bytes
        {
            return Err(BrokerHostError::AuthorizationExceedsHostLimit { field: "http" });
        }
    }
    Ok(())
}

fn validate_manifest(manifest: &ProviderManifest, source: &Path) -> Result<(), BrokerHostError> {
    host::validate_manifest(manifest)
        .map_err(|rejection| invalid_manifest(source, rejection.to_string()))
}

fn invalid_manifest(source: &Path, message: impl Into<String>) -> BrokerHostError {
    BrokerHostError::Manifest {
        path: source.to_path_buf(),
        message: message.into(),
    }
}

#[derive(Debug)]
pub enum InstantiationStage {
    Link { provider: String },
    Component,
}

impl InstantiationStage {
    fn message(&self, path: &Path, source: &wasmtime::Error) -> String {
        match self {
            Self::Link { provider } => format!("update provider {provider}: {source}"),
            Self::Component => {
                format!(
                    "could not instantiate broker provider component {}",
                    path.display()
                )
            }
        }
    }
}

#[derive(Debug, Error)]
pub enum BrokerHostError {
    #[error("broker peer disconnected during invocation")]
    PeerDisconnected,
    #[error("broker stopped before the invocation finished")]
    BrokerStopping,
    #[error("over-budget: broker asset disk capacity exhausted")]
    AssetOverBudget,
    #[error("invalid invocation assets")]
    AssetInput {
        #[source]
        source: asset::AssetAdmissionError,
    },

    #[error("at least one broker provider component is required")]
    NoProviders,
    #[error("broker host limit {name} must be greater than zero")]
    InvalidLimit { name: &'static str },
    #[error("authorization constraint {field} exceeds the broker host ceiling")]
    AuthorizationExceedsHostLimit { field: &'static str },
    #[error("HTTP authorization must contain destinations, methods, and positive limits")]
    InvalidHttpAuthorization,
    #[error("secret-use authorization is invalid")]
    InvalidSecretAuthorization {
        #[source]
        source: dekopon_capability::SecretUseGrantError,
    },
    #[error("secret-use authorization exceeds HTTP authority")]
    SecretAuthorizationExceedsHttp,
    #[error("resolved secret credential does not match authorized secret use")]
    SecretCredentialMismatch,
    #[error("provider storage is disabled")]
    StorageDisabled,
    #[error("authorized storage invocation is missing its storage grant")]
    MissingStorageGrant,
    #[error("storage grant accompanied an invocation with no storage authority")]
    UnexpectedStorageGrant,
    #[error("storage grant does not match authorized invocation")]
    StorageGrantMismatch,
    #[error("broker provider storage failed")]
    Storage {
        #[source]
        source: dekopon_storage_host::StorageHostError,
    },
    #[error("could not initialize the bounded HTTP execution context")]
    HttpConfiguration {
        #[source]
        source: dekopon_http_host::ConfigurationError,
    },
    #[error("could not initialize the broker Wasmtime engine")]
    Engine {
        #[source]
        source: wasmtime::Error,
    },
    #[error("could not initialize a bounded broker Wasmtime store")]
    Store {
        #[source]
        source: wasmtime::Error,
    },
    #[error("could not register broker host interfaces")]
    Linker {
        #[source]
        source: wasmtime::Error,
    },
    #[error("locked provider artifact is {size} bytes; maximum is {maximum}")]
    InvalidArtifactSize { size: u64, maximum: u64 },
    #[error("locked provider artifact digest must be sixty-four lowercase hexadecimal characters")]
    InvalidArtifactDigest,
    #[error(
        "broker provider component {} is {actual} bytes; maximum is {maximum}",
        path.display()
    )]
    ArtifactTooLarge {
        path: PathBuf,
        actual: u64,
        maximum: u64,
    },
    #[error(
        "broker provider component {} is {actual} bytes; provider lock expects {expected}",
        path.display()
    )]
    ArtifactSizeMismatch {
        path: PathBuf,
        expected: u64,
        actual: u64,
    },
    #[error(
        "broker provider component {} has SHA-256 {actual}; provider lock expects {expected}",
        path.display()
    )]
    ArtifactDigestMismatch {
        path: PathBuf,
        expected: String,
        actual: String,
    },
    #[error(
        "broker provider component {} describes provider {actual}; provider lock expects {expected}",
        path.display()
    )]
    ProviderIdentityMismatch {
        path: PathBuf,
        expected: ProviderId,
        actual: ProviderId,
    },
    #[error("could not inspect broker provider artifact {}", path.display())]
    ArtifactMetadata {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("no compiled artifact for {} under engine {engine_key}; delete the pod; `provider precompile` repairs it, or set compileOnLoad: true", path.display())]
    CompiledArtifactMissing { path: PathBuf, engine_key: String },
    #[error("compiled artifact load failed for {}; delete the pod; `provider precompile` repairs it, or set compileOnLoad: true", path.display())]
    CompiledArtifact {
        path: PathBuf,
        #[source]
        source: wasmtime::Error,
    },
    #[error("could not maintain the cwasm cache at {}", path.display())]
    CacheMaintenance {
        path: PathBuf,
        #[source]
        source: wasmtime::Error,
    },
    #[error("precompile worker failed")]
    PrecompileWorker {
        #[source]
        source: dekopon_core::TaskOutcome,
    },
    #[error(
        "guest memory growth exceeds the {maximum}-byte aggregate guest memory ceiling; \
         another {requested} bytes cannot be admitted"
    )]
    MemoryBudgetExhausted { requested: usize, maximum: usize },
    #[error("could not compile broker provider component {}", path.display())]
    Compile {
        path: PathBuf,
        #[source]
        source: wasmtime::Error,
    },
    #[error("{}", .stage.message(.path, .source))]
    Instantiate {
        path: PathBuf,
        stage: InstantiationStage,
        #[source]
        source: wasmtime::Error,
    },
    #[error("provider component {} attempted a host import during describe", path.display())]
    DescribeUsedHostImport { path: PathBuf },
    #[error("{report}")]
    ConflictingProviders { report: Box<ProviderConflicts> },
    #[error("provider {provider} returned an unreadable command run outcome")]
    InvalidCommandRun {
        provider: ProviderId,
        #[source]
        source: serde_json::Error,
    },
    #[error("no loaded provider declares the command word {word:?}")]
    UnknownCommandWord { word: String },
    #[error(
        "provider {provider} declares command words but component {} exports no run-command; \
         rebuild it against the dekopon:provider/provider-cli world",
        path.display()
    )]
    MissingCommandExport { provider: ProviderId, path: PathBuf },
    #[error(
        "provider {provider} exports run-command from component {} as {found}, not the function \
         the dekopon:provider package declares",
        path.display()
    )]
    CommandExportSignature {
        provider: ProviderId,
        path: PathBuf,
        found: String,
    },
    #[error("command input for provider {provider} is {length} bytes; broker maximum is {maximum}")]
    CommandInputTooLarge {
        provider: ProviderId,
        length: usize,
        maximum: usize,
    },
    #[error("provider {provider} failed while running a command word")]
    RunCommand {
        provider: ProviderId,
        #[source]
        source: wasmtime::Error,
    },
    #[error(
        "provider component {} attempted a host import during a command run",
        path.display()
    )]
    RunCommandUsedHostImport { path: PathBuf },
    #[error("broker provider component {} failed while describing itself", path.display())]
    Describe {
        path: PathBuf,
        #[source]
        source: wasmtime::Error,
    },
    #[error("broker provider component {} returned an invalid manifest", path.display())]
    InvalidManifest {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("broker provider component {} has an invalid manifest: {message}", path.display())]
    Manifest { path: PathBuf, message: String },
    #[error("no broker provider implements authorized capability {capability}")]
    UnknownCapability { capability: CapabilityId },
    #[error(
        "authorization selected provider {authorized} for {capability}, but route selects {routed}"
    )]
    AuthorizedProviderMismatch {
        capability: CapabilityId,
        authorized: ProviderId,
        routed: ProviderId,
    },
    #[error("broker provider {provider} does not implement capability {capability}")]
    ProviderDoesNotImplement {
        provider: ProviderId,
        capability: CapabilityId,
    },
    #[error("input for broker capability {capability} must be a JSON object")]
    InputNotObject { capability: CapabilityId },
    #[error("could not serialize broker provider input")]
    SerializeInput {
        #[source]
        source: serde_json::Error,
    },
    #[error("input for {capability} is {length} bytes; broker maximum is {maximum}")]
    InputTooLarge {
        capability: CapabilityId,
        length: usize,
        maximum: usize,
    },
    #[error("broker provider {provider} returned {length} bytes; maximum is {maximum}")]
    OutputTooLarge {
        provider: String,
        length: usize,
        maximum: usize,
    },
    #[error("broker provider operation {operation} exceeded {timeout_ms} ms")]
    Timeout { operation: String, timeout_ms: u64 },
    #[error("broker rejected host call {reason} from provider {provider} capability {capability}")]
    HostCallRejected {
        provider: ProviderId,
        capability: CapabilityId,
        reason: HostCallRejection,
    },
    #[error(
        "broker rejected storage call {reason} from provider {provider} capability {capability}"
    )]
    StorageCallRejected {
        provider: ProviderId,
        capability: CapabilityId,
        reason: StorageRejection,
    },
    #[error("broker provider {provider} failed while invoking {capability}")]
    Invoke {
        provider: ProviderId,
        capability: CapabilityId,
        #[source]
        source: wasmtime::Error,
    },
    #[error("broker provider {provider} exited with status {status} from {capability}")]
    ProviderFailure {
        provider: ProviderId,
        capability: CapabilityId,
        status: u8,
        last_http: Option<SpanOutcome>,
        stderr: String,
    },
    #[error("broker could not admit an invocation stream")]
    StdioAdmission {
        #[source]
        source: stdio::StdioAdmissionError,
    },
}

struct PendingCommand<'a>(&'a tracing::Span, SpanOutcome);

impl Drop for PendingCommand<'_> {
    fn drop(&mut self) {
        self.1.record(self.0);
    }
}

#[must_use]
pub fn command_outcome(result: &Result<CommandRunOutcome, BrokerHostError>) -> SpanOutcome {
    match result {
        Ok(CommandRunOutcome::Proposed { .. }) => SpanOutcome::Succeeded,
        Ok(CommandRunOutcome::Rendered { status, .. }) => SpanOutcome::from_exit(*status),
        Ok(CommandRunOutcome::Failed { .. }) => SpanOutcome::ExitedNonzero,
        Err(error) => error.span_outcome(),
    }
}

impl BrokerHostError {
    #[must_use]
    pub fn span_outcome(&self) -> SpanOutcome {
        use dekopon_storage_host::StorageHostError;
        match self {
            Self::ProviderFailure {
                status, last_http, ..
            } => {
                let exit = SpanOutcome::from_exit(*status);
                if exit == SpanOutcome::ExitedNonzero
                    && let Some(last) = last_http
                    && *last != SpanOutcome::Succeeded
                {
                    return *last;
                }
                exit
            }
            Self::UnknownCommandWord { .. } => SpanOutcome::ExitedNonzero,
            Self::PeerDisconnected => SpanOutcome::Cancelled,
            Self::BrokerStopping => SpanOutcome::OutcomeUnknown,
            Self::HostCallRejected { reason, .. } => reason.span_outcome(),
            Self::Timeout { .. }
            | Self::Storage {
                source: StorageHostError::Timeout,
            }
            | Self::StorageCallRejected {
                reason: StorageRejection::Class(StorageFailureClass::Timeout),
                ..
            } => SpanOutcome::TimedOut,
            Self::InvalidHttpAuthorization
            | Self::InvalidSecretAuthorization { .. }
            | Self::SecretAuthorizationExceedsHttp
            | Self::SecretCredentialMismatch
            | Self::StorageDisabled
            | Self::MissingStorageGrant
            | Self::UnexpectedStorageGrant
            | Self::StorageGrantMismatch
            | Self::StorageCallRejected {
                reason: StorageRejection::Disabled,
                ..
            }
            | Self::HttpConfiguration { .. } => SpanOutcome::RefusedByPolicy,
            Self::AuthorizationExceedsHostLimit { .. }
            | Self::AssetOverBudget
            | Self::MemoryBudgetExhausted { .. }
            | Self::CommandInputTooLarge { .. }
            | Self::InputTooLarge { .. }
            | Self::OutputTooLarge { .. }
            | Self::Storage {
                source: StorageHostError::QuotaExceeded | StorageHostError::Limit(_),
            }
            | Self::StorageCallRejected {
                reason:
                    StorageRejection::Limit { .. } | StorageRejection::Class(StorageFailureClass::Quota),
                ..
            } => SpanOutcome::OverLimit,
            Self::StorageCallRejected {
                reason:
                    StorageRejection::Class(
                        StorageFailureClass::Corrupt
                        | StorageFailureClass::Denied
                        | StorageFailureClass::Io,
                    )
                    | StorageRejection::Interface,
                ..
            }
            | Self::Storage { .. }
            | Self::AssetInput { .. }
            | Self::NoProviders
            | Self::InvalidLimit { .. }
            | Self::Engine { .. }
            | Self::Store { .. }
            | Self::Linker { .. }
            | Self::InvalidArtifactSize { .. }
            | Self::InvalidArtifactDigest
            | Self::ArtifactTooLarge { .. }
            | Self::ArtifactSizeMismatch { .. }
            | Self::ArtifactDigestMismatch { .. }
            | Self::ProviderIdentityMismatch { .. }
            | Self::ArtifactMetadata { .. }
            | Self::CompiledArtifactMissing { .. }
            | Self::CompiledArtifact { .. }
            | Self::CacheMaintenance { .. }
            | Self::PrecompileWorker { .. }
            | Self::Compile { .. }
            | Self::Instantiate { .. }
            | Self::DescribeUsedHostImport { .. }
            | Self::ConflictingProviders { .. }
            | Self::InvalidCommandRun { .. }
            | Self::MissingCommandExport { .. }
            | Self::CommandExportSignature { .. }
            | Self::RunCommand { .. }
            | Self::RunCommandUsedHostImport { .. }
            | Self::Describe { .. }
            | Self::InvalidManifest { .. }
            | Self::Manifest { .. }
            | Self::UnknownCapability { .. }
            | Self::AuthorizedProviderMismatch { .. }
            | Self::ProviderDoesNotImplement { .. }
            | Self::InputNotObject { .. }
            | Self::SerializeInput { .. }
            | Self::Invoke { .. }
            | Self::StdioAdmission { .. } => SpanOutcome::Failed,
        }
    }

    #[must_use]
    pub fn is_fuel_exhausted(&self) -> bool {
        matches!(
            self,
            Self::Invoke { source, .. } | Self::Instantiate { source, .. }
                if source.downcast_ref::<wasmtime::Trap>() == Some(&wasmtime::Trap::OutOfFuel)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_COMMAND_WORD_HELP_BYTES, bounded_command_word_help};
    use wasmtime::ResourceLimiter as _;

    #[test]
    fn failed_invocation_with_budget_refusal_maps_to_host_memory_budget() {
        let mut limiter = super::memory::MemoryLimiter::new(
            super::host::StoreLimits {
                max_memory_bytes: 4 * 65_536,
                ..Default::default()
            },
            Some(std::sync::Arc::new(super::memory::MemoryBudget::new(
                65_536,
            ))),
            "probe",
        );
        assert!(!limiter.memory_growing(0, 2 * 65_536, None).unwrap());
        let mapped = super::invocation_budget_failure(
            super::BrokerHostError::Store {
                source: wasmtime::Error::msg("synthetic trap"),
            },
            limiter.refusal(),
        );
        assert!(matches!(
            mapped,
            super::BrokerHostError::MemoryBudgetExhausted {
                requested: 131_072,
                maximum: 65_536
            }
        ));
    }

    #[test]
    fn a_page_is_passed_through_at_the_bound_and_cut_at_a_character_boundary_past_it() {
        let at_bound = "x".repeat(MAX_COMMAND_WORD_HELP_BYTES);
        assert_eq!(bounded_command_word_help(at_bound.clone()), at_bound);

        // Each "€" is three bytes, so byte 2048 falls mid-character; the cut lands two bytes
        // earlier, at the last complete character, rather than splitting one.
        let past_bound = "€".repeat(700);
        let bounded = bounded_command_word_help(past_bound.clone());
        assert_eq!(&bounded[..2046], &past_bound[..2046]);
        assert!(bounded[2046..].starts_with("\n[--help truncated at 2046 bytes]"));
    }
}
