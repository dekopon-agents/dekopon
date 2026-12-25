use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroU64,
    path::{Component, Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use dekopon_broker::{
    BrokerBuildError, LoginFailure, MAX_SECRET_BINDINGS, SecretCatalog, SecretMaterial,
    SecretResolutionError, SecretResolver, SecretUseBinding, SignedLogin,
};
use dekopon_capability::{HttpPathRule, SecretUseGrantError};
use dekopon_concurrency::{OffloadTrace, offload};
use dekopon_core::{
    CapabilityId, FileHygieneError, FileTier, Redacted, SecretDrn, SecretSinkKind,
    projection::{Projection as MountedFile, ProjectionError},
    read_trusted_file,
    yaml::{self, YamlError},
};
use dekopon_telemetry::egress::{Timeout, client_builder};
use futures_util::StreamExt as _;
use hmac::{Hmac, KeyInit as _, Mac as _};
use reqwest::{
    Url,
    header::{self, HeaderName},
};
use serde::{
    Deserialize,
    de::{MapAccess, SeqAccess, Visitor},
};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use time::{
    OffsetDateTime,
    format_description::{BorrowedFormatItem, well_known::Rfc3339},
    macros::format_description,
};
use tokio::{
    fs::OpenOptions,
    io::AsyncReadExt as _,
    sync::watch,
    time::{Instant, timeout_at},
};
use tracing::Instrument as _;

use crate::github_app::{
    Downscope, GithubAppCredential, GithubAppError, GithubAppKey, HARD_MAX_GITHUB_APP_KEY_BYTES,
    Installation,
};

use crate::secret_lints::Finding;
use crate::token_issuer::{Issuer, JwtSource, SelfSignedIssuer, SignedJwtConfigError};

pub(crate) mod chatgpt;
pub(crate) mod oauth2;
mod slot;

pub use slot::{SecretSlot, SecretSlotError};

pub const SECRET_MAP_API_VERSION: &str = "dekopon.dev/secret-map/v1alpha1";
pub const HARD_MAX_SECRET_MAP_BYTES: usize = 1024 * 1024;
pub const HARD_MAX_SECRETS: usize = 256;
pub const HARD_MAX_SECRET_BYTES: usize = dekopon_http_host::MAX_CREDENTIAL_BYTES;
pub const HARD_MAX_SOURCE_RESPONSE_BYTES: usize = 1024 * 1024;
const DEFAULT_TIMEOUT_MS: u64 = 10_000;
const MAX_TIMEOUT_MS: u64 = 120_000;
const MAX_BOOTSTRAP_TOKEN_BYTES: usize = 16 * 1024;
const MAX_DOCUMENT_SCALAR_BYTES: usize = 64 * 1024;
const MAX_SOURCE_RESPONSE_HEADERS: usize = 128;
const MAX_SOURCE_RESPONSE_HEADER_BYTES: usize = 64 * 1024;
const MAX_BINDINGS_PER_SECRET: usize = 64;

pub(crate) const REFRESH_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) const REAUTHORIZATION_CODES: [&str; 4] = [
    "invalid_grant",
    "refresh_token_reused",
    "refresh_token_invalidated",
    "refresh_token_expired",
];

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub(crate) enum RefreshError {
    #[error("the credential's authorization is gone and must be renewed by an operator")]
    ReauthorizationRequired,
    #[error("the credential could not be refreshed ({category})")]
    Unavailable {
        category: &'static str,
        failure: LoginFailure,
    },
}

impl RefreshError {
    const fn category(self) -> &'static str {
        match self {
            Self::ReauthorizationRequired => "reauthorization-required",
            Self::Unavailable { category, .. } => category,
        }
    }

    const fn failure(self) -> LoginFailure {
        match self {
            Self::ReauthorizationRequired => LoginFailure::Permanent,
            Self::Unavailable { failure, .. } => failure,
        }
    }
}

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
enum SecretMapApiVersion {
    #[serde(rename = "dekopon.dev/secret-map/v1alpha1")]
    V1Alpha1,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SecretMapFile<S = SecretSource> {
    #[allow(
        dead_code,
        reason = "strict enum deserialization validates the version"
    )]
    api_version: SecretMapApiVersion,
    map_revision: String,
    secrets: Vec<SecretEntry<S>>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SecretEntry<S = SecretSource> {
    drn: SecretDrn,
    #[serde(default)]
    destinations: Vec<String>,
    source: Option<S>,
    #[serde(default)]
    projection: Projection,
    bindings: Vec<Binding>,
}

enum SourceShape {
    Resolved(SecretSource),
    Template { persona: bool, subscription: bool },
}

impl SourceShape {
    fn is_persona(&self) -> bool {
        match self {
            Self::Resolved(source) => source.is_persona(),
            Self::Template { persona, .. } => *persona,
        }
    }

    fn is_subscription(&self) -> bool {
        match self {
            Self::Resolved(source) => source.is_subscription(),
            Self::Template { subscription, .. } => *subscription,
        }
    }
}

impl SecretEntry {
    fn shape(self) -> SecretEntry<SourceShape> {
        SecretEntry {
            drn: self.drn,
            destinations: self.destinations,
            source: self.source.map(SourceShape::Resolved),
            projection: self.projection,
            bindings: self.bindings,
        }
    }
}

impl<'de> Deserialize<'de> for SourceShape {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_yaml::Value::deserialize(deserializer)?;
        match serde_yaml::from_value::<SecretSource>(value.clone()) {
            Ok(source) => Ok(Self::Resolved(source)),
            Err(_)
                if has_template(&value)
                    && value.get("runnerSecret").is_none()
                    && value.get("helper").is_none() =>
            {
                Ok(Self::Template {
                    persona: value.get("kind").and_then(serde_yaml::Value::as_str)
                        == Some("signedJwt")
                        && JwtSource::is_persona(&value),
                    subscription: value.get("kind").and_then(serde_yaml::Value::as_str)
                        == Some("chatgptSubscription"),
                })
            }
            Err(error) => Err(serde::de::Error::custom(error)),
        }
    }
}

// Unquoted `{{ .name }}` is valid YAML: a mapping whose only key is itself a mapping.
fn has_template(value: &serde_yaml::Value) -> bool {
    match value {
        serde_yaml::Value::String(text) => text.contains("{{"),
        serde_yaml::Value::Sequence(items) => items.iter().any(has_template),
        serde_yaml::Value::Mapping(fields) => fields
            .iter()
            .any(|(key, value)| key.is_mapping() || has_template(value)),
        serde_yaml::Value::Null
        | serde_yaml::Value::Bool(_)
        | serde_yaml::Value::Number(_)
        | serde_yaml::Value::Tagged(_) => false,
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(
    tag = "kind",
    deny_unknown_fields,
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum SecretSource {
    SecureFile {
        path: PathBuf,
    },
    KubernetesProjection {
        root: PathBuf,
        key: String,
        declared_origin: KubernetesProjectionOrigin,
        #[serde(default)]
        acknowledge_non_secret_source: bool,
    },
    OnePasswordConnect {
        endpoint: String,
        token_file: PathBuf,
        vault: String,
        item: String,
        field: String,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    VaultKv1 {
        endpoint: String,
        token_file: PathBuf,
        #[serde(default)]
        namespace: Option<String>,
        mount: String,
        path: String,
        key: String,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    VaultKv2 {
        endpoint: String,
        token_file: PathBuf,
        #[serde(default)]
        namespace: Option<String>,
        mount: String,
        path: String,
        key: String,
        #[serde(default)]
        version: Option<u64>,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    AwsSecretsManager {
        #[serde(default)]
        endpoint: Option<String>,
        region: String,
        credentials_file: PathBuf,
        secret_id: String,
        #[serde(default)]
        version_id: Option<String>,
        #[serde(default)]
        version_stage: Option<String>,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    AwsSsmParameter {
        #[serde(default)]
        endpoint: Option<String>,
        region: String,
        credentials_file: PathBuf,
        name: String,
        #[serde(default)]
        selector: Option<String>,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    GcpSecretManager {
        #[serde(default)]
        endpoint: Option<String>,
        token_file: PathBuf,
        project: String,
        #[serde(default)]
        location: Option<String>,
        secret: String,
        version: String,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    AzureKeyVault {
        vault_url: String,
        token_file: PathBuf,
        secret: String,
        #[serde(default)]
        version: Option<String>,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    #[serde(rename = "oauth2Refresh")]
    OAuth2Refresh {
        record_path: PathBuf,
        token_endpoint: String,
        client_id: String,
        #[serde(default)]
        refresh: OAuth2RefreshMode,
        #[serde(default)]
        seed_path: Option<PathBuf>,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    KubernetesTokenRequest {
        endpoint: String,
        bootstrap_root: PathBuf,
        token_key: String,
        ca_key: String,
        namespace: String,
        service_account: String,
        audience: String,
        expiration_seconds: u32,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    KubernetesApi {
        endpoint: String,
        token_file: PathBuf,
        namespace: String,
        object_kind: KubernetesObjectKind,
        name: String,
        key: String,
        #[serde(default)]
        acknowledge_non_secret_source: bool,
        #[serde(default = "default_timeout_ms")]
        timeout_ms: u64,
    },
    ChatgptSubscription {
        auth_file: PathBuf,
    },
    GithubApp {
        app_id: NonZeroU64,
        installation_id: NonZeroU64,
        private_key: PathBuf,
        #[serde(default)]
        repositories: Option<Vec<String>>,
        #[serde(default)]
        permissions: Option<BTreeMap<String, String>>,
    },
    #[serde(rename = "signedJwt")]
    SignedJwt(Box<JwtSource>),
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
enum OAuth2RefreshMode {
    #[default]
    Lazy,
    Scheduled,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
enum KubernetesObjectKind {
    Secret,
    ConfigMap,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
enum KubernetesProjectionOrigin {
    Secret,
    ConfigMap,
    ServiceAccountToken,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Projection {
    #[serde(default)]
    format: DocumentFormat,
    #[serde(default)]
    pointer: Option<String>,
    #[serde(default)]
    decode_base64: bool,
}

impl Projection {
    const fn is_raw(&self) -> bool {
        match self.format {
            DocumentFormat::Raw => self.pointer.is_none() && !self.decode_base64,
            DocumentFormat::Utf8 | DocumentFormat::Json | DocumentFormat::Yaml => false,
        }
    }

    fn pointer_problems(&self) -> impl Iterator<Item = &'static str> {
        let non_document = matches!(self.format, DocumentFormat::Raw | DocumentFormat::Utf8);
        [
            (non_document && self.pointer.is_some())
                .then_some("uses a pointer with a non-document projection"),
            self.pointer
                .as_deref()
                .is_some_and(|pointer| !valid_json_pointer(pointer))
                .then_some("uses an invalid RFC 6901 pointer"),
        ]
        .into_iter()
        .flatten()
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
enum DocumentFormat {
    #[default]
    Raw,
    Utf8,
    Json,
    Yaml,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Binding {
    operation: Option<String>,
    id: String,
    capabilities: BTreeSet<CapabilityId>,
    sink: SecretSinkKind,
    #[serde(default)]
    basic_username: Option<String>,
    #[serde(default)]
    header: Option<String>,
    allowed_hosts: Vec<String>,
    allowed_methods: Vec<String>,
    #[serde(default)]
    allowed_paths: Vec<HttpPathRule>,
    #[serde(default)]
    allow_query: bool,
    #[serde(default = "default_max_injections")]
    max_injections: u32,
}

const fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

const fn default_max_injections() -> u32 {
    1
}

#[derive(Clone)]
struct ResolvedEntry {
    source: SecretSource,
    projection: Projection,
    client: reqwest::Client,
    minted: Option<Arc<Minted>>,
    record_invalid: OnceLock<Arc<AtomicBool>>,
}

enum Minted {
    Chatgpt(chatgpt::ChatGptSubscription),
    GithubApp(Box<GithubAppCredential>),
    SignedJwt(Issuer),
}

impl Minted {
    async fn resolve(&self) -> Result<SecretMaterial, RefreshError> {
        match self {
            Self::Chatgpt(source) => source.resolve().await,
            Self::GithubApp(source) => source
                .resolve()
                .await
                .map(|token| SecretMaterial::new(token.into_inner().into_bytes())),
            Self::SignedJwt(Issuer::Http(source)) => {
                let key = source
                    .confirmed()
                    .await
                    .map_err(|error| RefreshError::Unavailable {
                        category: error.category(),
                        failure: LoginFailure::Permanent,
                    })?;
                Ok(SecretMaterial::signed(key, source.login.clone()))
            }
            Self::SignedJwt(Issuer::Persona(_)) => Err(RefreshError::Unavailable {
                category: "vm-precondition-required",
                failure: LoginFailure::Permanent,
            }),
        }
    }
}

struct MapResolver {
    entries: BTreeMap<SecretDrn, ResolvedEntry>,
    expected_uid: u32,
    rotations: OnceLock<watch::Sender<()>>,
}

#[derive(Clone, Default)]
pub(crate) struct ScheduledCatalog {
    resolver: Option<Arc<MapResolver>>,
}

impl ScheduledCatalog {
    pub(crate) fn same_generation(&self, other: &Self) -> bool {
        match (&self.resolver, &other.resolver) {
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            (None, None) => true,
            _ => false,
        }
    }

    fn entry(&self, drn: &SecretDrn) -> Option<&ResolvedEntry> {
        self.resolver.as_ref()?.entries.get(drn)
    }

    pub(crate) fn count_rotations(&self, rotations: &watch::Sender<()>) {
        if let Some(resolver) = &self.resolver {
            resolver.rotations.get_or_init(|| rotations.clone());
        }
    }

    pub(crate) fn inherit_record_markers(&self, active: &Self) {
        let Some(resolver) = &self.resolver else {
            return;
        };
        for (drn, entry) in &resolver.entries {
            if let SecretSource::OAuth2Refresh { record_path, .. } = &entry.source {
                entry.record_invalid.get_or_init(|| {
                    active
                        .entry(drn)
                        .and_then(|prior| {
                            if let SecretSource::OAuth2Refresh {
                                record_path: prior_path,
                                ..
                            } = &prior.source
                                && prior_path == record_path
                            {
                                return prior.record_invalid.get();
                            }
                            None
                        })
                        .cloned()
                        .unwrap_or_default()
                });
            }
        }
    }

    pub(crate) async fn inspect_records(&self, generation: Option<&str>) {
        let Some(resolver) = &self.resolver else {
            return;
        };
        for (drn, entry) in &resolver.entries {
            if let SecretSource::OAuth2Refresh {
                record_path,
                seed_path,
                ..
            } = &entry.source
            {
                let invalid = Arc::clone(entry.record_invalid.get_or_init(Arc::default));
                let path = record_path.clone();
                let seed_path = seed_path.clone();
                let credential = drn.clone();
                let uid = resolver.expected_uid;
                let generation = generation.map(str::to_owned);
                let trace = OffloadTrace::capture(None);
                if let Err(error) = offload(move || {
                    trace.in_scope(|| {
                        match oauth2::inspect_boot(&path, seed_path.as_deref(), uid, &credential) {
                            oauth2::RecordInspection::Valid => {
                                if let Some(generation) = generation
                                    && invalid.swap(false, Ordering::Relaxed)
                                {
                                    let digest: String = Sha256::digest(credential.as_str())
                                        .iter()
                                        .map(|byte| format!("{byte:02x}"))
                                        .collect();
                                    tracing::info!(
                                        event = "broker_credential_record_recovered",
                                        generation.digest = generation,
                                        credential.digest = %digest,
                                        "broker.credential.record.recovered"
                                    );
                                }
                            }
                            oauth2::RecordInspection::Invalid => {
                                invalid.store(true, Ordering::Relaxed);
                            }
                            oauth2::RecordInspection::Missing => {}
                        }
                    });
                })
                .await
                {
                    dekopon_core::error_event!(
                        event: "broker_credential_record_inspection_failed",
                        class: dekopon_core::TaskOutcome::from(error).category()
                    );
                }
            }
        }
    }

    pub(crate) fn mark_record_invalid(&self, drn: &SecretDrn) {
        if let Some(entry) = self.entry(drn) {
            entry
                .record_invalid
                .get_or_init(Arc::default)
                .store(true, Ordering::Relaxed);
        }
    }

    pub(crate) fn log_chatgpt_loads(&self, previous: Option<&Self>) {
        let Some(resolver) = &self.resolver else {
            return;
        };
        for (drn, entry) in &resolver.entries {
            let Some(Minted::Chatgpt(source)) = entry.minted.as_deref() else {
                continue;
            };
            let before = previous
                .and_then(|catalog| catalog.entry(drn))
                .and_then(|entry| entry.minted.as_deref());
            if let Some(Minted::Chatgpt(before)) = before
                && source.same_generation(before)
            {
                continue;
            }
            source.log_loaded();
        }
    }

    pub(crate) fn entries(&self) -> Vec<(SecretDrn, PathBuf, bool)> {
        self.resolver
            .iter()
            .flat_map(|resolver| &resolver.entries)
            .filter_map(|(drn, entry)| match &entry.source {
                SecretSource::OAuth2Refresh {
                    record_path,
                    seed_path,
                    refresh: OAuth2RefreshMode::Scheduled,
                    ..
                } => Some((drn.clone(), record_path.clone(), seed_path.is_some())),
                SecretSource::OAuth2Refresh {
                    refresh: OAuth2RefreshMode::Lazy,
                    ..
                }
                | SecretSource::SecureFile { .. }
                | SecretSource::KubernetesProjection { .. }
                | SecretSource::OnePasswordConnect { .. }
                | SecretSource::VaultKv1 { .. }
                | SecretSource::VaultKv2 { .. }
                | SecretSource::AwsSecretsManager { .. }
                | SecretSource::AwsSsmParameter { .. }
                | SecretSource::GcpSecretManager { .. }
                | SecretSource::AzureKeyVault { .. }
                | SecretSource::KubernetesTokenRequest { .. }
                | SecretSource::KubernetesApi { .. }
                | SecretSource::ChatgptSubscription { .. }
                | SecretSource::GithubApp { .. }
                | SecretSource::SignedJwt(_) => None,
            })
            .collect()
    }

    pub(crate) fn refresh(
        &self,
        drn: &SecretDrn,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> impl Future<Output = Result<(), SourceError>> + Send + 'static {
        let catalog = self.clone();
        let drn = drn.clone();
        async move { catalog.refresh_task(&drn, clock)?.await.map(drop) }
    }

    fn refresh_task(
        &self,
        drn: &SecretDrn,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> Result<impl Future<Output = Result<Vec<u8>, SourceError>> + Send + 'static, SourceError>
    {
        let resolver = self.resolver.as_ref().ok_or(SourceError::Missing)?;
        let entry = resolver.entries.get(drn).ok_or(SourceError::Missing)?;
        let SecretSource::OAuth2Refresh {
            record_path,
            seed_path,
            token_endpoint,
            client_id,
            timeout_ms,
            refresh: OAuth2RefreshMode::Scheduled,
        } = &entry.source
        else {
            return Err(SourceError::Config);
        };
        let span = tracing::info_span!(target: "credential", "broker.credential.refresh",
            credential = %drn, trigger = "scheduled", outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            secret.source.kind = "oauth2-refresh", duration_ms = tracing::field::Empty,
            credential.expires_at_unix_ms = tracing::field::Empty);
        Ok(oauth2::refresh_task(
            oauth2::RefreshInputs {
                credential: Some(drn.clone()),
                path: record_path.clone(),
                seed_path: seed_path.clone(),
                endpoint: token_endpoint.clone(),
                client_id: client_id.clone(),
                timeout: Duration::from_millis(*timeout_ms),
                uid: resolver.expected_uid,
                client: entry.client.clone(),
                clock,
                scheduled: true,
            },
            span,
        ))
    }
}

impl fmt::Debug for MapResolver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MapResolver")
            .field("entries", &self.entries.len())
            .field("sources", &"[BROKER-PRIVATE]")
            .finish()
    }
}

impl MapResolver {
    fn vm_issuer(
        &self,
        secret: &SecretDrn,
    ) -> Result<&SelfSignedIssuer, dekopon_broker::VmLoginError> {
        match self
            .entries
            .get(secret)
            .and_then(|entry| entry.minted.as_deref())
        {
            Some(Minted::SignedJwt(Issuer::Persona(issuer))) => Ok(issuer),
            Some(
                Minted::SignedJwt(Issuer::Http(_)) | Minted::Chatgpt(_) | Minted::GithubApp(_),
            )
            | None => Err(dekopon_broker::VmLoginError::Unavailable),
        }
    }
}

#[async_trait]
impl SecretResolver for MapResolver {
    fn signed_login(&self, secret: &SecretDrn) -> Option<&SignedLogin> {
        match self.entries.get(secret)?.minted.as_deref()? {
            Minted::SignedJwt(Issuer::Http(issuer)) => Some(&issuer.login),
            Minted::SignedJwt(Issuer::Persona(_)) | Minted::Chatgpt(_) | Minted::GithubApp(_) => {
                None
            }
        }
    }

    fn vm_sites(&self, secret: &SecretDrn) -> Option<String> {
        self.vm_issuer(secret).ok().map(SelfSignedIssuer::sites)
    }

    fn check_vm_site(
        &self,
        secret: &SecretDrn,
        site: Option<&str>,
    ) -> Result<(), dekopon_broker::VmLoginError> {
        self.vm_issuer(secret)?.site(secret, site).map(drop)
    }

    async fn vm_login(
        &self,
        secret: &SecretDrn,
        site: Option<&str>,
    ) -> Result<dekopon_broker::IssuedToken, dekopon_broker::VmLoginError> {
        let issuer = self.vm_issuer(secret)?;
        let site = issuer.site(secret, site)?;
        issuer.issue(site).await.map_err(|error| {
            dekopon_core::warn_event!(
                event: "secret_source_resolution_failed",
                class: error.category(),
                error: &error,
                secret = %secret,
                source_kind = "signed-jwt"
            );
            error.vm_failure()
        })
    }

    async fn egress_profile(
        &self,
        profile: &SecretDrn,
    ) -> Result<dekopon_broker::EgressProfileMaterial, SecretResolutionError> {
        let entry = self
            .entries
            .get(profile)
            .ok_or(SecretResolutionError::permanent("missing"))?;
        let source = match entry.minted.as_deref() {
            Some(Minted::Chatgpt(source)) => source,
            Some(Minted::GithubApp(_) | Minted::SignedJwt(_)) | None => {
                return Err(SecretResolutionError::permanent(
                    "egress-profile-unsupported",
                ));
            }
        };
        let token = source.pushed_token().await.map_err(|error| {
            dekopon_core::warn_event!(
                event: "secret_source_resolution_failed",
                class: error.category(),
                error: &error,
                secret = %profile,
                source_kind = "chatgpt-subscription"
            );
            SecretResolutionError {
                category: error.category(),
                failure: error.failure(),
            }
        })?;
        Ok(dekopon_broker::EgressProfileMaterial {
            cookies: dekopon_broker::CookieSet::default(),
            tokens: vec![token],
        })
    }

    async fn resolve(&self, secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        let Some(entry) = self.entries.get(secret) else {
            return Err(SecretResolutionError::permanent("missing"));
        };
        let span = match &entry.source {
            SecretSource::OAuth2Refresh { .. } => tracing::info_span!(
                target: "credential",
                "broker.credential.refresh",
                credential = %secret,
                trigger = "use",
                outcome = tracing::field::Empty,
                otel.status_code = tracing::field::Empty,
                secret.source.kind = "oauth2-refresh",
                duration_ms = tracing::field::Empty,
                credential.expires_at_unix_ms = tracing::field::Empty,
            ),
            SecretSource::SecureFile { .. }
            | SecretSource::KubernetesProjection { .. }
            | SecretSource::OnePasswordConnect { .. }
            | SecretSource::VaultKv1 { .. }
            | SecretSource::VaultKv2 { .. }
            | SecretSource::AwsSecretsManager { .. }
            | SecretSource::AwsSsmParameter { .. }
            | SecretSource::GcpSecretManager { .. }
            | SecretSource::AzureKeyVault { .. }
            | SecretSource::KubernetesTokenRequest { .. }
            | SecretSource::KubernetesApi { .. }
            | SecretSource::ChatgptSubscription { .. }
            | SecretSource::GithubApp { .. }
            | SecretSource::SignedJwt(_) => tracing::Span::none(),
        };
        if let Some(minted) = &entry.minted {
            return minted.resolve().await.map_err(|error| {
                dekopon_core::warn_event!(
                    event: "secret_source_resolution_failed",
                    class: error.category(),
                    error: &error,
                    secret = %secret,
                    source_kind = entry.source.kind()
                );
                SecretResolutionError {
                    category: error.category(),
                    failure: error.failure(),
                }
            });
        }
        let bytes = self
            .resolve_source_for(Some(secret), &entry.source, &entry.client)
            .instrument(span)
            .await
            .map_err(|error| {
                dekopon_core::warn_event!(
                    event: "secret_source_resolution_failed",
                    class: error.category(),
                    error: &error,
                    secret = %secret,
                    source_kind = entry.source.kind()
                );
                SecretResolutionError {
                    category: error.category(),
                    failure: error.failure(),
                }
            })?;
        project(bytes, &entry.projection)
            .map(SecretMaterial::new)
            .map_err(|error| {
                dekopon_core::warn_event!(
                    event: "secret_projection_failed",
                    class: error.category(),
                    error: &error,
                    secret = %secret,
                    source_kind = entry.source.kind()
                );
                SecretResolutionError {
                    category: error.category(),
                    failure: error.failure(),
                }
            })
    }
}

impl MapResolver {
    #[cfg(test)]
    async fn resolve_source(
        &self,
        source: &SecretSource,
        client: &reqwest::Client,
    ) -> Result<Vec<u8>, SourceError> {
        self.resolve_source_for(None, source, client).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "reshaped by the unit that next rewrites this"
    )]
    async fn resolve_source_for(
        &self,
        credential: Option<&SecretDrn>,
        source: &SecretSource,
        client: &reqwest::Client,
    ) -> Result<Vec<u8>, SourceError> {
        match source {
            SecretSource::ChatgptSubscription { .. }
            | SecretSource::GithubApp { .. }
            | SecretSource::SignedJwt(_) => Err(SourceError::Config),
            SecretSource::SecureFile { path } => {
                read_private_file(path, self.expected_uid, HARD_MAX_SOURCE_RESPONSE_BYTES).await
            }
            SecretSource::KubernetesProjection { root, key, .. } => {
                read_kubernetes_projection(root, key).await
            }
            SecretSource::OAuth2Refresh {
                record_path,
                token_endpoint,
                client_id,
                timeout_ms,
                refresh,
                seed_path,
            } => {
                let _mode = refresh;
                oauth2::resolve_for(
                    credential,
                    oauth2::OAuth2Source {
                        path: record_path,
                        seed_path: seed_path.as_deref(),
                        endpoint: token_endpoint,
                        client_id,
                        timeout_ms: *timeout_ms,
                    },
                    self.expected_uid,
                    client,
                    self.rotations.get().map(watch::Sender::subscribe),
                )
                .await
            }
            SecretSource::OnePasswordConnect {
                endpoint,
                token_file,
                vault,
                item,
                field,
                timeout_ms,
            } => {
                let row = TokenGet {
                    endpoint,
                    token_file,
                    header: TokenHeader::Bearer,
                    path: vec!["v1", "vaults", vault.as_str(), "items", item.as_str()],
                    query: None,
                    timeout_ms: *timeout_ms,
                    pick: Pick::OnePasswordField(field),
                };
                self.token_get(client, row).await
            }
            SecretSource::VaultKv1 {
                endpoint,
                token_file,
                namespace,
                mount,
                path,
                key,
                timeout_ms,
            } => {
                let parts = logical_parts(path)
                    .map_err(|source| classified(SourceError::Config, &source))?;
                let row = TokenGet {
                    endpoint,
                    token_file,
                    header: TokenHeader::Vault {
                        namespace: namespace.as_deref(),
                    },
                    path: [&["v1", mount.as_str()][..], &parts].concat(),
                    query: None,
                    timeout_ms: *timeout_ms,
                    pick: Pick::VaultData {
                        object: "/data",
                        key,
                    },
                };
                self.token_get(client, row).await
            }
            SecretSource::VaultKv2 {
                endpoint,
                token_file,
                namespace,
                mount,
                path,
                key,
                version,
                timeout_ms,
            } => {
                let parts = logical_parts(path)
                    .map_err(|source| classified(SourceError::Config, &source))?;
                let version = version.map(|version| version.to_string());
                let row = TokenGet {
                    endpoint,
                    token_file,
                    header: TokenHeader::Vault {
                        namespace: namespace.as_deref(),
                    },
                    path: [&["v1", mount.as_str(), "data"][..], &parts].concat(),
                    query: version.as_deref().map(|version| ("version", version)),
                    timeout_ms: *timeout_ms,
                    pick: Pick::VaultData {
                        object: "/data/data",
                        key,
                    },
                };
                self.token_get(client, row).await
            }
            SecretSource::AwsSecretsManager {
                endpoint,
                region,
                credentials_file,
                secret_id,
                version_id,
                version_stage,
                timeout_ms,
            } => {
                let endpoint = endpoint
                    .clone()
                    .unwrap_or_else(|| format!("https://secretsmanager.{region}.amazonaws.com"));
                let mut body = serde_json::Map::from_iter([(
                    "SecretId".to_owned(),
                    Value::String(secret_id.clone()),
                )]);
                if let Some(value) = version_id {
                    body.insert("VersionId".to_owned(), Value::String(value.clone()));
                }
                if let Some(value) = version_stage {
                    body.insert("VersionStage".to_owned(), Value::String(value.clone()));
                }
                let (value, credentials) = self
                    .aws_post(
                        client,
                        AwsPost {
                            endpoint: &endpoint,
                            region,
                            service: "secretsmanager",
                            target: "secretsmanager.GetSecretValue",
                            credentials_file,
                            body: Value::Object(body),
                            timeout_ms: *timeout_ms,
                        },
                    )
                    .await?;
                let material = if let Some(text) = value.get("SecretString") {
                    scalar_bytes(text)?
                } else {
                    base64_at(&value, "/SecretBinary")?
                };
                reject_bootstrap_reflection(
                    material,
                    &[
                        credentials.secret_access_key.expose(),
                        credentials
                            .session_token
                            .as_ref()
                            .map_or("", |token| token.expose()),
                    ],
                )
            }
            SecretSource::AwsSsmParameter {
                endpoint,
                region,
                credentials_file,
                name,
                selector,
                timeout_ms,
            } => {
                let endpoint = endpoint
                    .clone()
                    .unwrap_or_else(|| format!("https://ssm.{region}.amazonaws.com"));
                let selected = selector
                    .as_ref()
                    .map_or_else(|| name.clone(), |selector| format!("{name}:{selector}"));
                let (value, credentials) = self
                    .aws_post(
                        client,
                        AwsPost {
                            endpoint: &endpoint,
                            region,
                            service: "ssm",
                            target: "AmazonSSM.GetParameter",
                            credentials_file,
                            body: serde_json::json!({"Name": selected, "WithDecryption": true}),
                            timeout_ms: *timeout_ms,
                        },
                    )
                    .await?;
                reject_bootstrap_reflection(
                    scalar_bytes(
                        value
                            .pointer("/Parameter/Value")
                            .ok_or(SourceError::Missing)?,
                    )?,
                    &[
                        credentials.secret_access_key.expose(),
                        credentials
                            .session_token
                            .as_ref()
                            .map_or("", |token| token.expose()),
                    ],
                )
            }
            SecretSource::GcpSecretManager {
                endpoint,
                token_file,
                project,
                location,
                secret,
                version,
                timeout_ms,
            } => {
                let access = format!("{version}:access");
                let row = TokenGet {
                    endpoint: endpoint
                        .as_deref()
                        .unwrap_or("https://secretmanager.googleapis.com"),
                    token_file,
                    header: TokenHeader::Bearer,
                    path: ["v1", "projects", project.as_str()]
                        .into_iter()
                        .chain(
                            location
                                .iter()
                                .flat_map(|location| ["locations", location.as_str()]),
                        )
                        .chain(["secrets", secret.as_str(), "versions", access.as_str()])
                        .collect(),
                    query: None,
                    timeout_ms: *timeout_ms,
                    pick: Pick::GcpPayload,
                };
                self.token_get(client, row).await
            }
            SecretSource::AzureKeyVault {
                vault_url,
                token_file,
                secret,
                version,
                timeout_ms,
            } => {
                let row = TokenGet {
                    endpoint: vault_url,
                    token_file,
                    header: TokenHeader::Bearer,
                    path: ["secrets", secret.as_str()]
                        .into_iter()
                        .chain(version.as_deref())
                        .collect(),
                    query: Some(("api-version", "7.4")),
                    timeout_ms: *timeout_ms,
                    pick: Pick::AzureValue,
                };
                self.token_get(client, row).await
            }
            SecretSource::KubernetesTokenRequest {
                endpoint,
                bootstrap_root,
                token_key,
                namespace,
                service_account,
                audience,
                expiration_seconds,
                timeout_ms,
                ..
            } => {
                let token =
                    parse_token(read_kubernetes_projection(bootstrap_root, token_key).await?)?;
                let mut url = endpoint_url(endpoint, false)?;
                url.path_segments_mut()
                    .map_err(|source| classified(SourceError::Config, &source))?
                    .clear()
                    .extend([
                        "api",
                        "v1",
                        "namespaces",
                        namespace,
                        "serviceaccounts",
                        service_account,
                        "token",
                    ]);
                let body = serde_json::to_vec(&serde_json::json!({
                    "apiVersion": "authentication.k8s.io/v1",
                    "kind": "TokenRequest",
                    "spec": {
                        "audiences": [audience],
                        "expirationSeconds": expiration_seconds,
                    },
                }))
                .map_err(|source| classified(SourceError::Malformed, &source))?;
                let value = bounded_json(
                    client
                        .post(url)
                        .bearer_auth(token.expose())
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(body),
                    *timeout_ms,
                )
                .await?;
                let expiration = value
                    .pointer("/status/expirationTimestamp")
                    .and_then(Value::as_str)
                    .ok_or(SourceError::Malformed)?;
                let expiration = OffsetDateTime::parse(expiration, &Rfc3339)
                    .map_err(|source| classified(SourceError::Malformed, &source))?;
                if expiration <= OffsetDateTime::now_utc() {
                    return Err(SourceError::Expired);
                }
                let material = value.pointer("/status/token").ok_or(SourceError::Missing)?;
                let material = parse_token(scalar_bytes(material)?)?;
                reject_bootstrap_reflection(material.into_inner().into_bytes(), &[token.expose()])
            }
            SecretSource::KubernetesApi {
                endpoint,
                token_file,
                namespace,
                object_kind,
                name,
                key,
                acknowledge_non_secret_source: _,
                timeout_ms,
            } => {
                let (collection, pick) = match object_kind {
                    KubernetesObjectKind::Secret => ("secrets", Pick::KubernetesSecret(key)),
                    KubernetesObjectKind::ConfigMap => {
                        ("configmaps", Pick::KubernetesConfigMap(key))
                    }
                };
                let row = TokenGet {
                    endpoint,
                    token_file,
                    header: TokenHeader::Bearer,
                    path: vec![
                        "api",
                        "v1",
                        "namespaces",
                        namespace.as_str(),
                        collection,
                        name.as_str(),
                    ],
                    query: None,
                    timeout_ms: *timeout_ms,
                    pick,
                };
                self.token_get(client, row).await
            }
        }
    }

    async fn token_get(
        &self,
        client: &reqwest::Client,
        row: TokenGet<'_>,
    ) -> Result<Vec<u8>, SourceError> {
        let token = read_token(row.token_file, self.expected_uid).await?;
        let mut url = endpoint_url(row.endpoint, true)?;
        url.path_segments_mut()
            .map_err(|source| classified(SourceError::Config, &source))?
            .extend(row.path);
        if let Some((name, value)) = row.query {
            url.query_pairs_mut().append_pair(name, value);
        }
        let request = client.get(url);
        let request = match row.header {
            TokenHeader::Bearer => request.bearer_auth(token.expose()),
            TokenHeader::Vault { namespace } => {
                let request = request.header("x-vault-token", token.expose());
                match namespace {
                    Some(namespace) => request.header("x-vault-namespace", namespace),
                    None => request,
                }
            }
        };
        let value = bounded_json(request, row.timeout_ms).await?;
        reject_bootstrap_reflection(row.pick.material(&value)?, &[token.expose()])
    }

    async fn aws_post(
        &self,
        client: &reqwest::Client,
        row: AwsPost<'_>,
    ) -> Result<(Value, AwsCredentialsFile), SourceError> {
        let AwsPost {
            endpoint,
            region,
            service,
            target,
            credentials_file,
            body,
            timeout_ms,
        } = row;
        let credentials = read_aws_credentials(credentials_file, self.expected_uid).await?;
        let url = endpoint_url(endpoint, true)?;
        let host = url.host_str().ok_or(SourceError::Config)?;
        let authority = url
            .port()
            .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"));
        let body = serde_json::to_vec(&body)
            .map_err(|source| classified(SourceError::Malformed, &source))?;
        let now = OffsetDateTime::now_utc();
        const AMZ: &[BorrowedFormatItem<'_>] =
            format_description!("[year][month][day]T[hour][minute][second]Z");
        const DAY: &[BorrowedFormatItem<'_>] = format_description!("[year][month][day]");
        let amz_date = now
            .format(AMZ)
            .map_err(|source| classified(SourceError::Internal, &source))?;
        let date = now
            .format(DAY)
            .map_err(|source| classified(SourceError::Internal, &source))?;
        let payload_hash = hex_sha256(&body);
        let mut canonical_headers = format!(
            "content-type:application/x-amz-json-1.1\nhost:{authority}\nx-amz-date:{amz_date}\n"
        );
        let mut signed_headers = "content-type;host;x-amz-date".to_owned();
        if let Some(token) = &credentials.session_token {
            canonical_headers.push_str(&format!("x-amz-security-token:{}\n", token.expose()));
            signed_headers.push_str(";x-amz-security-token");
        }
        canonical_headers.push_str(&format!("x-amz-target:{target}\n"));
        signed_headers.push_str(";x-amz-target");
        let canonical_request = format!(
            "POST\n{}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
            if url.path().is_empty() {
                "/"
            } else {
                url.path()
            }
        );
        let scope = format!("{date}/{region}/{service}/aws4_request");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex_sha256(canonical_request.as_bytes())
        );
        let date_key = hmac(
            format!("AWS4{}", credentials.secret_access_key.expose()).as_bytes(),
            date.as_bytes(),
        )?;
        let region_key = hmac(&date_key, region.as_bytes())?;
        let service_key = hmac(&region_key, service.as_bytes())?;
        let signing_key = hmac(&service_key, b"aws4_request")?;
        let signature = hex(&hmac(&signing_key, string_to_sign.as_bytes())?);
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            credentials.access_key_id
        );
        let mut request = client
            .post(url)
            .header(header::CONTENT_TYPE, "application/x-amz-json-1.1")
            .header(header::HOST, authority)
            .header("x-amz-date", amz_date)
            .header("x-amz-target", target)
            .header(header::AUTHORIZATION, authorization)
            .body(body);
        if let Some(token) = &credentials.session_token {
            request = request.header("x-amz-security-token", token.expose());
        }
        let value = bounded_json(request, timeout_ms).await?;
        Ok((value, credentials))
    }
}

struct TokenGet<'a> {
    endpoint: &'a str,
    token_file: &'a Path,
    header: TokenHeader<'a>,
    path: Vec<&'a str>,
    query: Option<(&'static str, &'a str)>,
    timeout_ms: u64,
    pick: Pick<'a>,
}

enum TokenHeader<'a> {
    Bearer,
    Vault { namespace: Option<&'a str> },
}

enum Pick<'a> {
    OnePasswordField(&'a str),
    VaultData { object: &'static str, key: &'a str },
    GcpPayload,
    AzureValue,
    KubernetesSecret(&'a str),
    KubernetesConfigMap(&'a str),
}

impl Pick<'_> {
    fn material(self, value: &Value) -> Result<Vec<u8>, SourceError> {
        match self {
            Self::OnePasswordField(field) => {
                let fields = value
                    .get("fields")
                    .and_then(Value::as_array)
                    .ok_or(SourceError::Malformed)?;
                let mut matches = fields.iter().filter(|candidate| {
                    candidate.get("id").and_then(Value::as_str) == Some(field)
                        || candidate.get("label").and_then(Value::as_str) == Some(field)
                });
                let selected = matches.next().ok_or(SourceError::Missing)?;
                if matches.next().is_some() {
                    return Err(SourceError::Malformed);
                }
                scalar_bytes(selected.get("value").ok_or(SourceError::Missing)?)
            }
            Self::VaultData { object, key } => {
                let data = value
                    .pointer(object)
                    .and_then(Value::as_object)
                    .ok_or(SourceError::Malformed)?;
                scalar_bytes(data.get(key).ok_or(SourceError::Missing)?)
            }
            Self::GcpPayload => {
                let material = base64_at(value, "/payload/data")?;
                let expected_crc = value
                    .pointer("/payload/dataCrc32c")
                    .and_then(|value| {
                        value
                            .as_str()
                            .and_then(|value| value.parse::<u32>().ok())
                            .or_else(|| value.as_u64().and_then(|value| u32::try_from(value).ok()))
                    })
                    .ok_or(SourceError::Malformed)?;
                if crc32c(&material) != expected_crc {
                    return Err(SourceError::Integrity);
                }
                Ok(material)
            }
            Self::AzureValue => scalar_bytes(value.get("value").ok_or(SourceError::Missing)?),
            Self::KubernetesSecret(key) => {
                base64_at(value, &format!("/data/{}", escape_pointer(key)))
            }
            Self::KubernetesConfigMap(key) => {
                match value
                    .pointer(&format!("/data/{}", escape_pointer(key)))
                    .and_then(Value::as_str)
                {
                    Some(text) => Ok(text.as_bytes().to_vec()),
                    None => base64_at(value, &format!("/binaryData/{}", escape_pointer(key))),
                }
            }
        }
    }
}

fn base64_at(value: &Value, pointer: &str) -> Result<Vec<u8>, SourceError> {
    let encoded = value
        .pointer(pointer)
        .and_then(Value::as_str)
        .ok_or(SourceError::Missing)?;
    STANDARD
        .decode(encoded)
        .map_err(|source| classified(SourceError::Malformed, &source))
}

struct AwsPost<'a> {
    endpoint: &'a str,
    region: &'a str,
    service: &'static str,
    target: &'static str,
    credentials_file: &'a Path,
    body: Value,
    timeout_ms: u64,
}

enum Check<'a> {
    Absolute(&'a Path),
    Endpoint(&'a str),
    HttpsEndpoint(&'a str),
    Text(&'a str),
    Segment(&'a str),
    OneComponent(&'a str),
    LogicalPath(&'a str),
    TimeoutMs(u64),
    Refuse(&'static str),
}

impl Check<'_> {
    fn run(self) -> Result<(), &'static str> {
        match self {
            Self::Absolute(path) => validate_absolute(path),
            Self::Endpoint(endpoint) => validate_endpoint(endpoint, true),
            Self::HttpsEndpoint(endpoint) => validate_endpoint(endpoint, false),
            Self::Text(value) => validate_text(value),
            Self::Segment(value) => validate_locator_segment(value),
            Self::OneComponent(value) => validate_one_component(value),
            Self::LogicalPath(path) => logical_parts(path).map(drop),
            Self::TimeoutMs(value) => validate_timeout(value),
            Self::Refuse(reason) => Err(reason),
        }
    }
}

impl SecretSource {
    fn is_subscription(&self) -> bool {
        matches!(self, Self::ChatgptSubscription { .. })
    }

    fn is_persona(&self) -> bool {
        matches!(self, Self::SignedJwt(source) if matches!(source.as_ref(), JwtSource::Persona(_)))
    }

    fn bootstrap_path(&self) -> Option<PathBuf> {
        match self {
            Self::OnePasswordConnect { token_file, .. }
            | Self::VaultKv1 { token_file, .. }
            | Self::VaultKv2 { token_file, .. }
            | Self::GcpSecretManager { token_file, .. }
            | Self::AzureKeyVault { token_file, .. }
            | Self::KubernetesApi { token_file, .. } => Some(token_file.clone()),
            Self::KubernetesTokenRequest {
                bootstrap_root,
                token_key,
                ..
            } => Some(bootstrap_root.join(token_key)),
            Self::AwsSecretsManager {
                credentials_file, ..
            }
            | Self::AwsSsmParameter {
                credentials_file, ..
            } => Some(credentials_file.clone()),
            Self::OAuth2Refresh { seed_path, .. } => seed_path.clone(),
            Self::GithubApp { private_key, .. } => Some(private_key.clone()),
            Self::SignedJwt(config) => Some(config.private_key().to_path_buf()),
            Self::ChatgptSubscription { auth_file } => Some(auth_file.clone()),
            Self::SecureFile { .. } | Self::KubernetesProjection { .. } => None,
        }
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn material_file(&self) -> Option<PathBuf> {
        match self {
            Self::SecureFile { path } => Some(path.clone()),
            Self::KubernetesProjection { root, key, .. } => Some(root.join(key)),
            Self::OAuth2Refresh { record_path, .. } => Some(record_path.clone()),
            _ => None,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::SecureFile { .. } => "secure-file",
            Self::KubernetesProjection { .. } => "kubernetes-projection",
            Self::OnePasswordConnect { .. } => "one-password-connect",
            Self::VaultKv1 { .. } => "vault-kv1",
            Self::VaultKv2 { .. } => "vault-kv2",
            Self::AwsSecretsManager { .. } => "aws-secrets-manager",
            Self::AwsSsmParameter { .. } => "aws-ssm-parameter",
            Self::GcpSecretManager { .. } => "gcp-secret-manager",
            Self::AzureKeyVault { .. } => "azure-key-vault",
            Self::KubernetesApi { .. } => "kubernetes-api",
            Self::KubernetesTokenRequest { .. } => "kubernetes-token-request",
            Self::OAuth2Refresh { .. } => "oauth2-refresh",
            Self::ChatgptSubscription { .. } => "chatgpt-subscription",
            Self::GithubApp { .. } => "github-app",
            Self::SignedJwt(_) => "signed-jwt",
        }
    }

    fn validate(&self) -> Result<(), &'static str> {
        self.checks().into_iter().flatten().try_for_each(Check::run)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one check row per SecretSource variant"
    )]
    fn checks(&self) -> Vec<Option<Check<'_>>> {
        use Check::{
            Absolute, Endpoint, HttpsEndpoint, LogicalPath, OneComponent, Refuse, Segment, Text,
            TimeoutMs,
        };
        match self {
            Self::SecureFile { path } | Self::ChatgptSubscription { auth_file: path } => {
                vec![Some(Absolute(path))]
            }
            Self::SignedJwt(_) => Vec::new(),
            Self::GithubApp {
                app_id: _,
                installation_id: _,
                private_key,
                repositories,
                permissions,
            } => vec![
                Some(Absolute(private_key)),
                (repositories.as_ref().is_some_and(Vec::is_empty)
                    || permissions.as_ref().is_some_and(BTreeMap::is_empty))
                .then_some(Refuse(
                    "an empty repositories or permissions downscope; omit it to keep \
                                the installation's full grant",
                )),
            ],
            Self::OAuth2Refresh {
                record_path,
                token_endpoint,
                client_id,
                timeout_ms,
                seed_path,
                refresh: _,
            } => vec![
                Some(Absolute(record_path)),
                seed_path.as_deref().map(Absolute),
                Some(Endpoint(token_endpoint)),
                Some(Text(client_id)),
                Some(TimeoutMs(*timeout_ms)),
            ],
            Self::KubernetesProjection {
                root,
                key,
                declared_origin,
                acknowledge_non_secret_source,
            } => {
                let refuse = match declared_origin {
                    KubernetesProjectionOrigin::ConfigMap => !acknowledge_non_secret_source,
                    KubernetesProjectionOrigin::Secret
                    | KubernetesProjectionOrigin::ServiceAccountToken => false,
                };
                vec![
                    Some(Absolute(root)),
                    Some(OneComponent(key)),
                    refuse.then_some(Refuse(
                        "ConfigMap projection requires acknowledgeNonSecretSource: true",
                    )),
                ]
            }
            Self::OnePasswordConnect {
                endpoint,
                token_file,
                vault,
                item,
                field,
                timeout_ms,
            } => vec![
                Some(Endpoint(endpoint)),
                Some(Absolute(token_file)),
                Some(Text(vault)),
                Some(Text(item)),
                Some(Text(field)),
                Some(TimeoutMs(*timeout_ms)),
            ],
            Self::VaultKv1 {
                endpoint,
                token_file,
                namespace,
                mount,
                path,
                key,
                timeout_ms,
            } => vec![
                Some(Endpoint(endpoint)),
                Some(Absolute(token_file)),
                Some(Text(mount)),
                Some(Text(path)),
                Some(Text(key)),
                Some(Segment(mount)),
                Some(LogicalPath(path)),
                namespace.as_deref().map(Text),
                Some(TimeoutMs(*timeout_ms)),
            ],
            Self::VaultKv2 {
                endpoint,
                token_file,
                namespace,
                mount,
                path,
                key,
                version,
                timeout_ms,
            } => vec![
                Some(Endpoint(endpoint)),
                Some(Absolute(token_file)),
                Some(Text(mount)),
                Some(Text(path)),
                Some(Text(key)),
                Some(Segment(mount)),
                Some(LogicalPath(path)),
                (*version == Some(0))
                    .then_some(Refuse("Vault KV v2 version must be greater than zero")),
                namespace.as_deref().map(Text),
                Some(TimeoutMs(*timeout_ms)),
            ],
            Self::AwsSecretsManager {
                endpoint,
                region,
                credentials_file,
                secret_id,
                version_id,
                version_stage,
                timeout_ms,
            } => vec![
                (version_id.is_some() && version_stage.is_some()).then_some(Refuse(
                    "AWS versionId and versionStage are mutually exclusive",
                )),
                endpoint.as_deref().map(Endpoint),
                Some(Absolute(credentials_file)),
                Some(Text(region)),
                Some(Text(secret_id)),
                Some(Segment(region)),
                version_id.as_deref().map(Text),
                version_stage.as_deref().map(Text),
                Some(TimeoutMs(*timeout_ms)),
            ],
            Self::AwsSsmParameter {
                endpoint,
                region,
                credentials_file,
                name,
                selector,
                timeout_ms,
            } => vec![
                endpoint.as_deref().map(Endpoint),
                Some(Absolute(credentials_file)),
                Some(Text(region)),
                Some(Text(name)),
                Some(Segment(region)),
                selector.as_deref().map(Text),
                Some(TimeoutMs(*timeout_ms)),
            ],
            Self::GcpSecretManager {
                endpoint,
                token_file,
                project,
                location,
                secret,
                version,
                timeout_ms,
            } => vec![
                (location.is_some() && endpoint.is_none()).then_some(Refuse(
                    "regional GCP secrets require an explicit regional endpoint",
                )),
                endpoint.as_deref().map(Endpoint),
                Some(Absolute(token_file)),
                Some(Text(project)),
                Some(Text(secret)),
                Some(Text(version)),
                Some(Segment(project)),
                Some(Segment(secret)),
                Some(Segment(version)),
                location.as_deref().map(Text),
                location.as_deref().map(Segment),
                Some(TimeoutMs(*timeout_ms)),
            ],
            Self::AzureKeyVault {
                vault_url,
                token_file,
                secret,
                version,
                timeout_ms,
            } => vec![
                Some(Endpoint(vault_url)),
                Some(Absolute(token_file)),
                Some(Text(secret)),
                Some(Segment(secret)),
                version.as_deref().map(Text),
                version.as_deref().map(Segment),
                Some(TimeoutMs(*timeout_ms)),
            ],
            Self::KubernetesTokenRequest {
                endpoint,
                bootstrap_root,
                token_key,
                ca_key,
                namespace,
                service_account,
                audience,
                expiration_seconds,
                timeout_ms,
            } => vec![
                Some(HttpsEndpoint(endpoint)),
                Some(Absolute(bootstrap_root)),
                Some(OneComponent(token_key)),
                Some(OneComponent(ca_key)),
                Some(Text(namespace)),
                Some(Text(service_account)),
                Some(Text(audience)),
                Some(Segment(namespace)),
                Some(Segment(service_account)),
                (*expiration_seconds < 600).then_some(Refuse(
                    "TokenRequest expirationSeconds must be at least 600",
                )),
                Some(TimeoutMs(*timeout_ms)),
            ],
            Self::KubernetesApi {
                endpoint,
                token_file,
                namespace,
                object_kind,
                name,
                key,
                acknowledge_non_secret_source,
                timeout_ms,
            } => {
                let refuse = match object_kind {
                    KubernetesObjectKind::ConfigMap => !acknowledge_non_secret_source,
                    KubernetesObjectKind::Secret => false,
                };
                vec![
                    Some(Endpoint(endpoint)),
                    Some(Absolute(token_file)),
                    Some(Text(namespace)),
                    Some(Text(name)),
                    Some(Text(key)),
                    Some(Segment(namespace)),
                    Some(Segment(name)),
                    Some(Segment(key)),
                    refuse.then_some(Refuse(
                        "ConfigMap source requires acknowledgeNonSecretSource: true",
                    )),
                    Some(TimeoutMs(*timeout_ms)),
                ]
            }
        }
    }
}

fn sanitized_yaml_diagnostic(error: &serde_yaml::Error, bytes: &[u8]) -> String {
    let message = error.to_string();
    let class = if message.contains("unknown field") {
        "unknown field"
    } else if message.contains("unknown variant") {
        "unknown variant"
    } else if message.contains("missing field") {
        "missing field"
    } else if message.contains("invalid type") {
        "invalid type"
    } else if message.contains("invalid value") {
        "invalid value"
    } else {
        "invalid document"
    };
    // Only fixed schema names can enter diagnostics; an unknown key may itself be a token.
    const FIELDS: &[&str] = &[
        "refresh",
        "seedPath",
        "recordPath",
        "tokenEndpoint",
        "clientId",
        "timeoutMs",
        "cycle",
        "buffer",
        "extraFormFields",
        "kind",
        "bindings",
        "projection",
        "iss",
        "jwksUri",
        "helper",
    ];
    let named_field = message
        .split_once("unknown field `")
        .or_else(|| message.split_once("missing field `"))
        .and_then(|(_, rest)| rest.split_once('`'))
        .map(|(name, _)| name);
    let field = if let Some(name) = named_field {
        FIELDS.iter().copied().find(|field| *field == name)
    } else if class == "unknown variant" && message.contains("`lazy` or `scheduled`") {
        Some("refresh")
    } else if class == "unknown variant" {
        Some("kind")
    } else if class == "invalid type" && message.contains("expected u64") {
        Some("timeoutMs")
    } else {
        error.location().and_then(|location| {
            let line = bytes
                .split(|byte| *byte == b'\n')
                .nth(location.line().saturating_sub(1))?;
            let prefix = line
                .get(..location.column().saturating_sub(1))
                .unwrap_or(line);
            let text = std::str::from_utf8(prefix).ok()?;
            FIELDS
                .iter()
                .filter_map(|field| {
                    let yaml = format!("{field}:");
                    let json = format!("\"{field}\":");
                    text.rfind(&json)
                        .or_else(|| text.rfind(&yaml))
                        .map(|offset| (offset, *field))
                })
                .max_by_key(|(offset, _)| *offset)
                .map(|(_, field)| field)
        })
    }
    .unwrap_or("unrecognized field");
    match error.location() {
        Some(location) => format!(
            "{class} at line {}, column {} ({field})",
            location.line(),
            location.column()
        ),
        None => format!("{class} ({field})"),
    }
}

#[cfg(test)]
async fn load(path: &Path, expected_uid: u32) -> Result<SecretCatalog, SecretMapError> {
    load_with_bytes(path, expected_uid)
        .await
        .map(|loaded| loaded.catalog)
}

pub(crate) struct LoadedMap {
    pub(crate) catalog: SecretCatalog,
    pub(crate) bytes: Vec<u8>,
    pub(crate) scheduled: ScheduledCatalog,
    pub(crate) chatgpt: Vec<Arc<dekopon_model_auth::chatgpt::CredentialFile>>,
    pub(crate) minted_digest: [u8; 32],
    pub(crate) lints: Vec<String>,
}

pub(crate) async fn load_with_bytes(
    path: &Path,
    expected_uid: u32,
) -> Result<LoadedMap, SecretMapError> {
    load_with_bytes_resolving(path, expected_uid, MountedFile::resolve).await
}

async fn load_with_bytes_resolving(
    path: &Path,
    expected_uid: u32,
    resolve: impl FnOnce(&Path, u32) -> Result<MountedFile, ProjectionError> + Send + 'static,
) -> Result<LoadedMap, SecretMapError> {
    let bytes = read_map_bytes(path, expected_uid, resolve).await?;
    let file = decode_map::<SecretMapFile>(path, &bytes)?;
    let LocalFindings { unusable, warnings } = local_findings(&file.secrets, expected_uid).await;
    let validated = validate_map(file, path, expected_uid).await?;
    Ok(LoadedMap {
        catalog: validated.catalog,
        bytes,
        scheduled: validated.scheduled,
        chatgpt: validated.chatgpt,
        minted_digest: validated.minted_digest,
        lints: unusable
            .iter()
            .map(ToString::to_string)
            .chain(warnings)
            .collect(),
    })
}

#[derive(Default)]
struct LocalFindings {
    unusable: Vec<SecretMapError>,
    warnings: Vec<String>,
}

async fn local_findings(entries: &[SecretEntry], uid: u32) -> LocalFindings {
    let mut findings = LocalFindings::default();
    for entry in entries {
        let Some(source) = &entry.source else {
            continue;
        };
        let (field, path, bytes) = match source {
            SecretSource::SecureFile { path } => {
                let bytes = match validate_absolute(path) {
                    Ok(()) => read_private_file(path, uid, HARD_MAX_SOURCE_RESPONSE_BYTES)
                        .await
                        .map_err(MaterialError::from),
                    Err(problem) => Err(MaterialError::Config(problem)),
                };
                ("secureFile", path.clone(), bytes)
            }
            SecretSource::KubernetesProjection { root, key, .. } => (
                "kubernetesProjection",
                root.join(key),
                read_kubernetes_projection(root, key)
                    .await
                    .map_err(MaterialError::from),
            ),
            SecretSource::OnePasswordConnect { .. }
            | SecretSource::VaultKv1 { .. }
            | SecretSource::VaultKv2 { .. }
            | SecretSource::AwsSecretsManager { .. }
            | SecretSource::AwsSsmParameter { .. }
            | SecretSource::GcpSecretManager { .. }
            | SecretSource::AzureKeyVault { .. }
            | SecretSource::OAuth2Refresh { .. }
            | SecretSource::KubernetesTokenRequest { .. }
            | SecretSource::KubernetesApi { .. }
            | SecretSource::ChatgptSubscription { .. }
            | SecretSource::GithubApp { .. }
            | SecretSource::SignedJwt(_) => continue,
        };
        let mut unusable = |reason| {
            findings.unusable.push(SecretMapError::Material {
                drn: entry.drn.clone(),
                field,
                path: path.clone(),
                reason,
            });
        };
        let found = match bytes.and_then(|bytes| material_findings(entry, bytes)) {
            Ok(found) => found,
            Err(error) => {
                unusable(dekopon_core::error_chain(&error));
                continue;
            }
        };
        for finding in found {
            match finding {
                Finding::Unusable(reason) => unusable(reason),
                Finding::Warning(warning) => findings.warnings.push(warning),
            }
        }
    }
    findings
}

fn material_findings(entry: &SecretEntry, bytes: Vec<u8>) -> Result<Vec<Finding>, MaterialError> {
    if let Some(problem) = entry.projection.pointer_problems().next() {
        return Err(MaterialError::Config(problem));
    }
    let material = project(bytes, &entry.projection)?;
    let capabilities = entry
        .bindings
        .iter()
        .flat_map(|binding| &binding.capabilities)
        .collect::<Vec<_>>();
    let view = crate::secret_lints::SecretView {
        drn: &entry.drn,
        capabilities: &capabilities,
        sinks: entry.bindings.iter().map(|binding| binding.sink).collect(),
        bytes: &material,
    };
    Ok(crate::secret_lints::run(&view).collect())
}

pub(crate) async fn load_shapes(
    path: &Path,
    expected_uid: u32,
    mut material_problems: Option<&mut Vec<SecretMapError>>,
    lints: &mut Vec<String>,
) -> Result<(SecretCatalog, Vec<u8>), SecretMapError> {
    let bytes = read_map_bytes(path, expected_uid, MountedFile::resolve).await?;
    let templated = material_problems.is_none()
        && yaml::from_slice::<serde_yaml::Value>(&bytes).is_ok_and(|map| has_template(&map));
    let secrets = if templated {
        decode_map::<SecretMapFile<SourceShape>>(path, &bytes)?.secrets
    } else {
        let secrets = decode_map::<SecretMapFile>(path, &bytes)?.secrets;
        if let Some(problems) = material_problems.as_deref_mut() {
            let found = local_findings(&secrets, expected_uid).await;
            problems.extend(found.unusable);
            lints.extend(found.warnings);
        }
        secrets.into_iter().map(SecretEntry::shape).collect()
    };
    let mut problems = Vec::new();
    problems.extend(entry_count_problem(&secrets));
    let mut seen = BTreeSet::new();
    let mut personas = BTreeSet::new();
    let mut subscriptions = BTreeSet::new();
    let mut audience_problems = Vec::new();
    let mut ledger = BindingLedger::default();
    for mut entry in secrets {
        if !seen.insert(entry.drn.clone()) {
            problems.push(format!("duplicate DRN {}", entry.drn));
        }
        problems.extend(binding_count_problem(&entry.drn, entry.bindings.len()));
        problems.extend(source_problem(&entry));
        if entry.source.as_ref().is_some_and(SourceShape::is_persona) {
            personas.insert(entry.drn.clone());
        }
        if entry
            .source
            .as_ref()
            .is_some_and(SourceShape::is_subscription)
        {
            subscriptions.insert(entry.drn.clone());
        }
        let source = match &mut entry.source {
            None => BoundSource::Absent,
            Some(SourceShape::Resolved(source)) => BoundSource::Resolved(source),
            Some(SourceShape::Template { .. }) => {
                lints.push(format!(
                    "{} has a templated source here; only its destinations and bindings were checked",
                    entry.drn
                ));
                BoundSource::Templated
            }
        };
        ledger.admit(
            entry_bindings(
                &entry.drn,
                &entry.destinations,
                entry.bindings,
                source,
                &mut problems,
            ),
            &mut problems,
        );
        let Some(SourceShape::Resolved(source)) = entry.source else {
            continue;
        };
        if let Some(problems) = material_problems.as_deref_mut() {
            if let Err(error) = check_material(entry.drn, source, expected_uid).await {
                problems.push(error);
            }
        } else if let SecretSource::SignedJwt(config) = source {
            audience_problems.extend(config.audience_problem().map(|source| SignedJwtProblem {
                secret: entry.drn,
                source,
            }));
        }
    }
    let bindings = ledger.finish(&mut problems);
    let mut jwt_problems = signed_jwt_binding_problems(&personas, &bindings);
    jwt_problems.extend(audience_problems);
    if !jwt_problems.is_empty() {
        return Err(SecretMapError::SignedJwtValidation {
            problems,
            jwt_problems,
        });
    }
    if !problems.is_empty() {
        return Err(SecretMapError::Validation { problems });
    }
    SecretCatalog::unresolved(bindings)
        .map(|catalog| (catalog.with_subscription_profiles(subscriptions), bytes))
        .map_err(|source| SecretMapError::Catalog { source })
}

fn entry_count_problem<S>(secrets: &[SecretEntry<S>]) -> Option<String> {
    (!(1..=HARD_MAX_SECRETS).contains(&secrets.len()))
        .then(|| format!("secrets must contain between one and {HARD_MAX_SECRETS} entries"))
}

async fn check_material(
    drn: SecretDrn,
    source: SecretSource,
    uid: u32,
) -> Result<(), SecretMapError> {
    let failure = |field, path, reason: MaterialError| SecretMapError::Material {
        drn: drn.clone(),
        field,
        path,
        reason: dekopon_core::error_chain(&reason),
    };
    match source {
        SecretSource::OAuth2Refresh {
            record_path,
            seed_path,
            ..
        } => {
            let seed = oauth2::read_seed(seed_path.as_deref(), uid)
                .await
                .map_err(|reason| {
                    let path = seed_path.unwrap_or_default();
                    failure("seedPath", path, reason.into())
                })?;
            oauth2::check_record(&record_path, seed.as_ref(), uid)
                .await
                .map_err(|reason| failure("recordPath", record_path, reason))
        }
        SecretSource::GithubApp { private_key, .. } => check_github_app_key(&private_key, uid)
            .await
            .map_err(|reason| failure("privateKey", private_key, reason)),
        SecretSource::SignedJwt(config) => {
            let path = config.private_key().to_path_buf();
            offload(move || config.open(uid, &mut Sha256::new()))
                .await
                .map_err(|error| failure("privateKey", path, MaterialError::Task(error.into())))?
                .map(drop)
                .map_err(|errors| SecretMapError::SignedJwtValidation {
                    problems: Vec::new(),
                    jwt_problems: errors
                        .into_iter()
                        .map(|source| SignedJwtProblem {
                            secret: drn.clone(),
                            source,
                        })
                        .collect(),
                })
        }
        SecretSource::ChatgptSubscription { auth_file } => {
            validate_absolute(&auth_file).map_err(|problem| {
                failure(
                    "authFile",
                    auth_file.clone(),
                    MaterialError::Config(problem),
                )
            })?;
            let credential = drn.clone();
            let path = auth_file.clone();
            offload(move || chatgpt::ChatGptSubscription::open(&credential, &path, uid))
                .await
                .map_err(|error| failure("authFile", auth_file, MaterialError::Task(error.into())))?
                .map(drop)
                .map_err(|problem| SecretMapError::Validation {
                    problems: vec![problem],
                })
        }
        SecretSource::KubernetesTokenRequest {
            bootstrap_root,
            ca_key,
            timeout_ms,
            ..
        } => kubernetes_client(&bootstrap_root, &ca_key, Duration::from_millis(timeout_ms))
            .await
            .map(drop)
            .map_err(|reason| failure("caKey", bootstrap_root.join(&ca_key), reason.into())),
        SecretSource::SecureFile { .. }
        | SecretSource::KubernetesProjection { .. }
        | SecretSource::OnePasswordConnect { .. }
        | SecretSource::VaultKv1 { .. }
        | SecretSource::VaultKv2 { .. }
        | SecretSource::AwsSecretsManager { .. }
        | SecretSource::AwsSsmParameter { .. }
        | SecretSource::GcpSecretManager { .. }
        | SecretSource::AzureKeyVault { .. }
        | SecretSource::KubernetesApi { .. } => Ok(()),
    }
}

#[derive(Debug, Error)]
enum MaterialError {
    #[error("{0}")]
    Config(&'static str),
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    File(#[from] FileHygieneError),
    #[error(transparent)]
    Key(#[from] GithubAppError),
    #[error("validation {0}")]
    Task(#[from] dekopon_core::TaskOutcome),
}

async fn check_github_app_key(path: &Path, uid: u32) -> Result<(), MaterialError> {
    validate_absolute(path).map_err(MaterialError::Config)?;
    let path = path.to_path_buf();
    offload(move || {
        let pem = read_github_app_pem(&path, uid)?;
        GithubAppKey::from_pem(&pem)?;
        Ok(())
    })
    .await
    .map_err(dekopon_core::TaskOutcome::from)?
}

fn source_problem<S>(entry: &SecretEntry<S>) -> Option<String> {
    let drn = &entry.drn;
    let nothing = entry
        .bindings
        .iter()
        .filter(|binding| binding.sink == SecretSinkKind::Nothing)
        .count();
    if nothing == 0 {
        return entry
            .source
            .is_none()
            .then(|| format!("{drn} needs a source"));
    }
    if nothing < entry.bindings.len() {
        return Some(format!(
            "{drn} has a `sink: none` binding, so it takes no other sink"
        ));
    }
    (entry.source.is_some() || !entry.projection.is_raw())
        .then(|| format!("{drn} sends nothing, so it takes no source and no projection"))
}

fn binding_count_problem(drn: &SecretDrn, count: usize) -> Option<String> {
    (count == 0 || count > MAX_BINDINGS_PER_SECRET)
        .then(|| format!("{drn} has an invalid binding count"))
}

#[derive(Default)]
struct BindingLedger {
    ids: BTreeSet<String>,
    keys: BTreeSet<(SecretDrn, CapabilityId, SecretSinkKind, Option<String>)>,
    bindings: Vec<SecretUseBinding>,
}

impl BindingLedger {
    fn admit(&mut self, entry: Vec<SecretUseBinding>, problems: &mut Vec<String>) {
        for (position, resolved) in entry.into_iter().enumerate() {
            if !self.ids.insert(resolved.binding_id.clone()) {
                problems.push(format!(
                    "{} binding #{} repeats an earlier binding identifier",
                    resolved.secret,
                    position + 1
                ));
            }
            if resolved.capabilities.is_empty() {
                problems.push(format!(
                    "{} binding #{} names no capabilities",
                    resolved.secret,
                    position + 1
                ));
            }
            for capability in &resolved.capabilities {
                if !self.keys.insert((
                    resolved.secret.clone(),
                    capability.clone(),
                    resolved.sink,
                    resolved.basic_username.clone(),
                )) {
                    problems.push(format!(
                        "{} has conflicting bindings for capability {capability}",
                        resolved.secret
                    ));
                }
            }
            self.bindings.push(resolved);
        }
    }

    fn finish(self, problems: &mut Vec<String>) -> Vec<SecretUseBinding> {
        if self.bindings.len() > MAX_SECRET_BINDINGS {
            problems.push(format!(
                "secret bindings contain {} entries; maximum is {MAX_SECRET_BINDINGS}",
                self.bindings.len()
            ));
        }
        self.bindings
    }
}

enum BoundSource<'a> {
    Absent,
    Templated,
    Resolved(&'a mut SecretSource),
}

enum SignedBinding<'a> {
    Control(&'a mut BTreeMap<String, Arc<str>>),
    Mail,
}

fn entry_bindings(
    drn: &SecretDrn,
    destinations: &[String],
    entry: Vec<Binding>,
    source: BoundSource<'_>,
    problems: &mut Vec<String>,
) -> Vec<SecretUseBinding> {
    if destinations.is_empty()
        || destinations
            .iter()
            .any(|destination| !valid_destination(destination))
    {
        problems.push(format!(
            "{drn} destinations must be a nonempty list of host or host:port authorities"
        ));
    }
    let (checks_operation, source) = match source {
        BoundSource::Absent => (true, None),
        BoundSource::Templated => (false, None),
        BoundSource::Resolved(source) => (true, Some(source)),
    };
    let mut signed = source.and_then(|source| match source {
        SecretSource::SignedJwt(config) => match config.as_mut() {
            JwtSource::Control(config) => Some(SignedBinding::Control(&mut config.operations)),
            JwtSource::Mail(_) => Some(SignedBinding::Mail),
            JwtSource::Persona(_) => None,
        },
        SecretSource::SecureFile { .. }
        | SecretSource::KubernetesProjection { .. }
        | SecretSource::OnePasswordConnect { .. }
        | SecretSource::VaultKv1 { .. }
        | SecretSource::VaultKv2 { .. }
        | SecretSource::AwsSecretsManager { .. }
        | SecretSource::AwsSsmParameter { .. }
        | SecretSource::GcpSecretManager { .. }
        | SecretSource::AzureKeyVault { .. }
        | SecretSource::KubernetesTokenRequest { .. }
        | SecretSource::KubernetesApi { .. }
        | SecretSource::ChatgptSubscription { .. }
        | SecretSource::GithubApp { .. }
        | SecretSource::OAuth2Refresh { .. } => None,
    });
    let egress = entry
        .iter()
        .filter(|binding| binding.sink == SecretSinkKind::VmEgressProfile)
        .count();
    if egress > 0 && egress < entry.len() {
        problems.push(format!(
            "{} has a vmEgressProfile binding, so it takes no other sink",
            drn
        ));
    }
    let mut bindings = Vec::with_capacity(entry.len());
    for (position, binding) in entry.into_iter().enumerate() {
        let resolved = SecretUseBinding {
            binding_id: binding.id,
            secret: drn.clone(),
            capabilities: binding.capabilities,
            sink: binding.sink,
            basic_username: binding.basic_username,
            header: binding.header.map(|header| header.to_ascii_lowercase()),
            allowed_hosts: binding.allowed_hosts,
            allowed_methods: binding.allowed_methods,
            allowed_paths: binding.allowed_paths,
            allow_query: binding.allow_query,
            max_injections: binding.max_injections,
        };
        if let Some(SignedBinding::Control(operations)) = &mut signed {
            let operation = binding.operation.filter(|operation| {
                !operation.is_empty()
                    && operation
                        .bytes()
                        .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
            });
            if operation.is_none()
                || dekopon_http_host::AssertionScope::try_from(&resolved.grant()).is_err()
            {
                problems.push(format!("{} binding #{} requires a signedJwt control operation of [a-z0-9._-] on one exact GET or PATCH, or one segment-prefix POST, with an httpBearer sink and no query", drn, position + 1));
            }
            if let Some(operation) = operation {
                operations.insert(resolved.binding_id.clone(), operation.into());
            }
        } else if checks_operation && binding.operation.is_some() {
            problems.push(format!(
                "{} binding #{} operation requires a control signedJwt",
                drn,
                position + 1
            ));
        }
        if let Some(SignedBinding::Mail) = signed
            && let Err(error) = dekopon_http_host::check_mail_grant(&resolved.grant())
        {
            problems.push(format!(
                "{} binding #{} is invalid: {error}",
                drn,
                position + 1
            ));
        }

        if let Some(host) = resolved
            .allowed_hosts
            .iter()
            .find(|host| !dekopon_http_host::destinations_cover(destinations, host.as_str()))
        {
            problems.push(format!(
                "{} binding #{} allows host {host:?} outside the entry's destinations",
                drn,
                position + 1
            ));
        }
        if let Some(name) = resolved
            .header
            .as_deref()
            .and_then(|header| header.parse::<HeaderName>().ok())
            .filter(dekopon_http_host::is_forbidden_request_header)
        {
            problems.push(format!(
                "{} binding #{} header {name} is reserved; name the service's own key header",
                drn,
                position + 1
            ));
        }
        if let Err(error) = resolved.validate() {
            let reason = if let SecretUseGrantError::InvalidPath { .. } = error {
                "secret path is not canonical".to_owned()
            } else {
                error.to_string()
            };
            problems.push(format!(
                "{} binding #{} is invalid: {reason}",
                drn,
                position + 1
            ));
        }
        bindings.push(resolved);
    }
    bindings
}

fn valid_destination(value: &str) -> bool {
    !value.is_empty()
        && value.trim() == value
        && !value
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
        && !value.contains(['/', '?', '#', '@', '*'])
}

async fn read_map_bytes(
    path: &Path,
    expected_uid: u32,
    resolve: impl FnOnce(&Path, u32) -> Result<MountedFile, ProjectionError> + Send + 'static,
) -> Result<Vec<u8>, SecretMapError> {
    match crate::config::read_broker_source(path, expected_uid, HARD_MAX_SECRET_MAP_BYTES, resolve)
        .await?
    {
        Some(bytes) => Ok(bytes),
        None => read_private_file(path, expected_uid, HARD_MAX_SECRET_MAP_BYTES)
            .await
            .map_err(|source| SecretMapError::Read {
                path: path.to_path_buf(),
                source,
            }),
    }
}

fn decode_map<T: serde::de::DeserializeOwned>(
    path: &Path,
    bytes: &[u8],
) -> Result<T, SecretMapError> {
    let file = match yaml::from_slice::<T>(bytes) {
        Ok(file) => Ok(file),
        Err(YamlError::Expansion { budget }) => {
            return Err(SecretMapError::Expansion {
                path: path.to_path_buf(),
                budget,
            });
        }
        Err(YamlError::Syntax(source)) => Err(SecretMapError::Decode {
            diagnostic: sanitized_yaml_diagnostic(&source, bytes),
        }),
    };
    file.map_err(|error| removed_signed_jwt_field_error(path, bytes).unwrap_or(error))
}

fn removed_signed_jwt_field_error(path: &Path, bytes: &[u8]) -> Option<SecretMapError> {
    let document = match yaml::from_slice::<serde_yaml::Value>(bytes) {
        Ok(document) => document,
        Err(YamlError::Expansion { budget }) => {
            return Some(SecretMapError::Expansion {
                path: path.to_path_buf(),
                budget,
            });
        }
        Err(YamlError::Syntax(_)) => return None,
    };
    let mut jwt_problems = Vec::new();
    for entry in document.get("secrets")?.as_sequence()? {
        let Some(secret) = entry
            .get("drn")
            .and_then(serde_yaml::Value::as_str)
            .and_then(|value| value.parse::<SecretDrn>().ok())
        else {
            continue;
        };
        let mut report = |source| {
            jwt_problems.push(SignedJwtProblem {
                secret: secret.clone(),
                source,
            })
        };
        if let Some(source) = entry.get("source") {
            match source.get("kind").and_then(serde_yaml::Value::as_str) {
                Some("httpAssertion") => report(SignedJwtConfigError::AssertionRemoved),
                Some("signedJwt") => {
                    for (key, error) in [
                        ("kid", SignedJwtConfigError::KidRemoved),
                        ("runnerSecret", SignedJwtConfigError::RunnerRemoved),
                        ("helper", SignedJwtConfigError::HelperRemoved),
                    ] {
                        if source.get(key).is_some() {
                            report(error);
                        }
                    }
                }
                _ => {}
            }
        }
        if entry
            .get("bindings")
            .and_then(serde_yaml::Value::as_sequence)
            .is_some_and(|bindings| {
                bindings.iter().any(|binding| {
                    binding.get("sink").and_then(serde_yaml::Value::as_str) == Some("vmExecStdin")
                })
            })
        {
            report(SignedJwtConfigError::StdinRemoved);
        }
    }
    (!jwt_problems.is_empty()).then_some(SecretMapError::SignedJwtValidation {
        problems: Vec::new(),
        jwt_problems,
    })
}

#[expect(
    clippy::too_many_lines,
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
async fn validate_map(
    file: SecretMapFile,
    map_path: &Path,
    expected_uid: u32,
) -> Result<ValidatedMap, SecretMapError> {
    let mut problems = Vec::new();
    if file.map_revision.is_empty()
        || file.map_revision.len() > 128
        || file.map_revision.trim() != file.map_revision
        || file
            .map_revision
            .bytes()
            .any(|byte| byte.is_ascii_control())
    {
        problems.push("mapRevision must be nonempty and at most 128 bytes".to_owned());
    }
    problems.extend(entry_count_problem(&file.secrets));
    let mut seen = BTreeSet::new();
    let mut self_rotated_paths = BTreeSet::new();
    let mut file_owners: BTreeMap<PathBuf, BTreeSet<SecretDrn>> = BTreeMap::new();
    let mut bootstrap_paths = BTreeSet::new();
    let mut material_paths = BTreeSet::new();
    let mut ledger = BindingLedger::default();
    let mut entries = Vec::new();
    for entry in file.secrets {
        if !seen.insert(entry.drn.clone()) {
            problems.push(format!("duplicate DRN {}", entry.drn));
        }
        problems.extend(source_problem(&entry));
        if let Some(source) = &entry.source {
            if let Err(reason) = source.validate() {
                problems.push(format!("{} source is invalid: {reason}", entry.drn));
            }
            if let SecretSource::OAuth2Refresh { record_path, .. } = source {
                self_rotated_paths.insert(record_path.clone());
            }
            if let SecretSource::ChatgptSubscription { auth_file } = source {
                self_rotated_paths.insert(auth_file.clone());
            }
            if let Some(path) = source.bootstrap_path() {
                bootstrap_paths.insert(path.clone());
                file_owners
                    .entry(path)
                    .or_default()
                    .insert(entry.drn.clone());
            }
            if let Some(path) = source.material_file() {
                material_paths.insert(path.clone());
                file_owners
                    .entry(path)
                    .or_default()
                    .insert(entry.drn.clone());
            }
        }
        problems.extend(binding_count_problem(&entry.drn, entry.bindings.len()));
        problems.extend(
            entry
                .projection
                .pointer_problems()
                .map(|problem| format!("{} {problem}", entry.drn)),
        );
        if matches!(
            entry.source,
            Some(
                SecretSource::ChatgptSubscription { .. }
                    | SecretSource::GithubApp { .. }
                    | SecretSource::SignedJwt(_)
            )
        ) && !entry.projection.is_raw()
        {
            problems.push(format!(
                "{} mints its own token and takes no projection",
                entry.drn
            ));
        }
        let SecretEntry {
            drn,
            destinations,
            mut source,
            projection,
            bindings: entry,
        } = entry;
        ledger.admit(
            entry_bindings(
                &drn,
                &destinations,
                entry,
                source
                    .as_mut()
                    .map_or(BoundSource::Absent, BoundSource::Resolved),
                &mut problems,
            ),
            &mut problems,
        );
        if let Some(source) = source {
            entries.push((drn, (source, projection)));
        }
    }
    if bootstrap_paths.contains(map_path) {
        problems
            .push("private secret map cannot be used as a backend bootstrap credential".to_owned());
    }
    for path in material_paths {
        if path == map_path {
            problems.push("private secret map cannot be used as secret material".to_owned());
        }
        if bootstrap_paths.contains(&path) {
            problems.push(format!(
                "secret material path {} is also a backend bootstrap credential",
                path.display()
            ));
        }
    }
    for (path, owners) in &file_owners {
        if self_rotated_paths.contains(path) && owners.len() > 1 {
            problems.push(format!(
                "secret path {} is used by secret-map entries {}",
                path.display(),
                owners
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
    }
    let bindings = ledger.finish(&mut problems);
    entries.sort_by(|(left, _), (right, _)| left.cmp(right));
    for (drn, (source, _)) in &entries {
        if let SecretSource::OAuth2Refresh {
            seed_path: Some(path),
            ..
        } = source
        {
            match tokio::fs::symlink_metadata(path).await {
                Ok(_) => {
                    if read_token(path, expected_uid).await.is_err() {
                        problems.push(format!("{drn} seedPath is not a protected private token"));
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => problems.push(format!("{drn} seedPath cannot be inspected")),
            }
        }
    }
    let personas = entries
        .iter()
        .filter(|(_, (source, _))| source.is_persona())
        .map(|(drn, _)| drn.clone())
        .collect();
    let jwt_problems = signed_jwt_binding_problems(&personas, &bindings);
    let minting = entries
        .iter()
        .filter(|(_, (source, _))| {
            matches!(source, SecretSource::SignedJwt(_))
                || (problems.is_empty()
                    && jwt_problems.is_empty()
                    && matches!(
                        source,
                        SecretSource::ChatgptSubscription { .. } | SecretSource::GithubApp { .. }
                    ))
        })
        .map(|(drn, (source, _))| (drn.clone(), source.clone()))
        .collect::<Vec<_>>();
    let trace = OffloadTrace::capture(None);
    let mut minted = offload(move || {
        trace.in_scope(|| mint_sources(minting, expected_uid, problems, jwt_problems))
    })
    .await
    .map_err(|_join| SecretMapError::Validation {
        problems: vec!["minted secret sources could not be opened".to_owned()],
    })??;
    let client = client_builder(
        reqwest::Client::builder(),
        Timeout::Request(Duration::from_millis(MAX_TIMEOUT_MS)),
        crate::EGRESS_USER_AGENT,
        [],
    )
    .build()
    .map_err(|source| SecretMapError::Client { source })?;
    let mut resolved_entries = BTreeMap::new();
    for (drn, (source, projection)) in entries {
        let minted_source = minted.sources.remove(&drn);
        let client = match &source {
            SecretSource::KubernetesTokenRequest {
                bootstrap_root,
                ca_key,
                timeout_ms,
                ..
            } => kubernetes_client(bootstrap_root, ca_key, Duration::from_millis(*timeout_ms))
                .await
                .map_err(|source| SecretMapError::Source { source })?,
            _ => client.clone(),
        };
        resolved_entries.insert(
            drn,
            ResolvedEntry {
                source,
                projection,
                client,
                minted: minted_source,
                record_invalid: OnceLock::new(),
            },
        );
    }
    let resolver = Arc::new(MapResolver {
        entries: resolved_entries,
        expected_uid,
        rotations: OnceLock::new(),
    });
    let dyn_resolver: Arc<dyn SecretResolver> = Arc::<MapResolver>::clone(&resolver);
    let subscriptions = resolver
        .entries
        .iter()
        .filter(|(_, entry)| entry.source.is_subscription())
        .map(|(drn, _)| drn.clone())
        .collect();
    let catalog = SecretCatalog::new(bindings, dyn_resolver)
        .map(|catalog| catalog.with_subscription_profiles(subscriptions))
        .and_then(|catalog| catalog.with_authority_revision(file.map_revision))
        .map_err(|source| SecretMapError::Catalog { source })?;
    Ok(ValidatedMap {
        catalog,
        scheduled: ScheduledCatalog {
            resolver: Some(resolver),
        },
        chatgpt: minted.chatgpt,
        minted_digest: minted.minted_digest,
    })
}

struct ValidatedMap {
    catalog: SecretCatalog,
    scheduled: ScheduledCatalog,
    chatgpt: Vec<Arc<dekopon_model_auth::chatgpt::CredentialFile>>,
    minted_digest: [u8; 32],
}

struct MintedSources {
    sources: BTreeMap<SecretDrn, Arc<Minted>>,
    chatgpt: Vec<Arc<dekopon_model_auth::chatgpt::CredentialFile>>,
    minted_digest: [u8; 32],
}

fn signed_jwt_binding_problems(
    personas: &BTreeSet<SecretDrn>,
    bindings: &[SecretUseBinding],
) -> Vec<SignedJwtProblem> {
    let mut problems = Vec::new();
    for binding in bindings {
        let jwt = personas.contains(&binding.secret);
        if jwt != (binding.sink == SecretSinkKind::VmPrecondition)
            || jwt
                && (binding.allow_query
                    || binding.max_injections != 1
                    || binding.allowed_methods.as_slice() != ["POST"])
        {
            problems.push(SignedJwtProblem {
                secret: binding.secret.clone(),
                source: SignedJwtConfigError::SinkBinding,
            });
        }
    }
    problems
}

fn mint_sources(
    minting: Vec<(SecretDrn, SecretSource)>,
    expected_uid: u32,
    mut problems: Vec<String>,
    mut jwt_problems: Vec<SignedJwtProblem>,
) -> Result<MintedSources, SecretMapError> {
    let mut sources = BTreeMap::new();
    let mut chatgpt = Vec::new();
    let mut minted_digest = Sha256::new();
    for (drn, source) in minting {
        let opened = match source {
            SecretSource::ChatgptSubscription { auth_file } => {
                chatgpt::ChatGptSubscription::open(&drn, &auth_file, expected_uid).map(|source| {
                    minted_digest.update([1]);
                    minted_digest.update(source.auth_digest());
                    chatgpt.push(source.file());
                    Minted::Chatgpt(source)
                })
            }
            SecretSource::GithubApp {
                app_id,
                installation_id,
                private_key,
                repositories,
                permissions,
            } => open_github_app(
                &drn,
                &private_key,
                expected_uid,
                &mut minted_digest,
                Installation {
                    app_id,
                    installation_id,
                    downscope: (repositories.is_some() || permissions.is_some()).then_some(
                        Downscope {
                            repositories,
                            permissions,
                        },
                    ),
                },
            )
            .map(|credential| Minted::GithubApp(Box::new(credential))),
            SecretSource::SignedJwt(config) => {
                match config.open(expected_uid, &mut minted_digest) {
                    Ok(issuer) => Ok(Minted::SignedJwt(issuer)),
                    Err(errors) => {
                        jwt_problems.extend(errors.into_iter().map(|source| SignedJwtProblem {
                            secret: drn.clone(),
                            source,
                        }));
                        continue;
                    }
                }
            }
            SecretSource::SecureFile { .. }
            | SecretSource::KubernetesProjection { .. }
            | SecretSource::OnePasswordConnect { .. }
            | SecretSource::VaultKv1 { .. }
            | SecretSource::VaultKv2 { .. }
            | SecretSource::AwsSecretsManager { .. }
            | SecretSource::AwsSsmParameter { .. }
            | SecretSource::GcpSecretManager { .. }
            | SecretSource::AzureKeyVault { .. }
            | SecretSource::OAuth2Refresh { .. }
            | SecretSource::KubernetesTokenRequest { .. }
            | SecretSource::KubernetesApi { .. } => continue,
        };
        match opened {
            Ok(minted) => {
                sources.insert(drn, Arc::new(minted));
            }
            Err(problem) => problems.push(problem),
        }
    }
    if !jwt_problems.is_empty() {
        return Err(SecretMapError::SignedJwtValidation {
            problems,
            jwt_problems,
        });
    }
    if !problems.is_empty() {
        return Err(SecretMapError::Validation { problems });
    }
    Ok(MintedSources {
        sources,
        chatgpt,
        minted_digest: minted_digest.finalize().into(),
    })
}

fn read_github_app_pem(path: &Path, uid: u32) -> Result<Vec<u8>, FileHygieneError> {
    let pem = read_trusted_file(path, uid, FileTier::Private, HARD_MAX_GITHUB_APP_KEY_BYTES);
    #[cfg(test)]
    crate::private_read_witness::record(path, &pem);
    pem
}

fn open_github_app(
    drn: &SecretDrn,
    private_key: &Path,
    expected_uid: u32,
    minted_digest: &mut Sha256,
    installation: Installation,
) -> Result<GithubAppCredential, String> {
    let pem = read_github_app_pem(private_key, expected_uid).map_err(|source| {
        format!(
            "{drn} privateKey {} is not trusted input ({}): {}",
            private_key.display(),
            source.category(),
            dekopon_core::error_chain(&source)
        )
    })?;
    minted_digest.update([0]);
    minted_digest.update(pem.len().to_le_bytes());
    minted_digest.update(&pem);
    let key = GithubAppKey::from_pem(&pem)
        .map_err(|source| format!("{drn} privateKey {}: {source}", private_key.display()))?;
    GithubAppCredential::new(drn.to_string(), installation, key).map_err(|source| {
        format!(
            "{drn} could not be built: {}",
            dekopon_core::error_chain(&source)
        )
    })
}

async fn kubernetes_client(
    root: &Path,
    ca_key: &str,
    timeout: Duration,
) -> Result<reqwest::Client, SourceError> {
    let pem = read_kubernetes_projection(root, ca_key).await?;
    let certificates = reqwest::Certificate::from_pem_bundle(&pem)
        .map_err(|source| classified(SourceError::Config, &source))?;
    if certificates.is_empty() {
        return Err(SourceError::Config);
    }
    client_builder(
        reqwest::Client::builder()
            .https_only(true)
            .tls_built_in_root_certs(false),
        Timeout::Request(timeout),
        crate::EGRESS_USER_AGENT,
        certificates,
    )
    .build()
    .map_err(|source| classified(SourceError::Config, &source))
}

fn validate_timeout(value: u64) -> Result<(), &'static str> {
    (1..=MAX_TIMEOUT_MS)
        .contains(&value)
        .then_some(())
        .ok_or("timeout must be between 1 and 120000 milliseconds")
}

fn validate_absolute(path: &Path) -> Result<(), &'static str> {
    if !path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        return Err("path must be canonical absolute with no dot segments");
    }
    Ok(())
}

fn validate_one_component(value: &str) -> Result<(), &'static str> {
    let path = Path::new(value);
    if value.is_empty()
        || path.components().count() != 1
        || !matches!(path.components().next(), Some(Component::Normal(_)))
    {
        return Err("value must be one relative path component");
    }
    Ok(())
}

fn validate_locator_segment(value: &str) -> Result<(), &'static str> {
    if value.is_empty() || value.contains(['/', '\\', '?', '#']) || matches!(value, "." | "..") {
        return Err("locator part must be one non-dot path segment");
    }
    Ok(())
}

fn validate_text(value: &str) -> Result<(), &'static str> {
    if value.is_empty()
        || value.len() > 4096
        || value.trim() != value
        || value.bytes().any(|byte| byte.is_ascii_control())
    {
        return Err("locator parts must be nonempty bounded text without controls");
    }
    Ok(())
}

fn validate_endpoint(endpoint: &str, allow_loopback_http: bool) -> Result<(), &'static str> {
    let url = Url::parse(endpoint).map_err(|source| {
        tracing::debug!(
            event = "secret_source_configuration_cause",
            category = "invalid-endpoint",
            reason = %source,
            "secret.source.configuration.cause"
        );
        "endpoint is not an absolute URL"
    })?;
    let host = url.host_str().ok_or("endpoint has no host")?;
    let loopback = host
        .parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback());
    if url.username() != ""
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !(url.scheme() == "https" || (allow_loopback_http && url.scheme() == "http" && loopback))
    {
        return Err("endpoint must be credential-free HTTPS or explicit literal loopback HTTP");
    }
    Ok(())
}

fn endpoint_url(endpoint: &str, allow_loopback_http: bool) -> Result<Url, SourceError> {
    validate_endpoint(endpoint, allow_loopback_http)
        .map_err(|source| classified(SourceError::Config, &source))?;
    Url::parse(endpoint).map_err(|source| classified(SourceError::Config, &source))
}

fn logical_parts(path: &str) -> Result<Vec<&str>, &'static str> {
    let parts = path.split('/').collect::<Vec<_>>();
    if parts.is_empty()
        || parts.iter().any(|part| {
            part.is_empty() || matches!(*part, "." | "..") || part.contains(['\\', '?', '#'])
        })
    {
        return Err("logical path is not canonical");
    }
    Ok(parts)
}

async fn read_token(path: &Path, uid: u32) -> Result<Redacted<String>, SourceError> {
    let bytes = read_private_file(path, uid, MAX_BOOTSTRAP_TOKEN_BYTES).await?;
    parse_token(bytes)
}

fn parse_token(bytes: Vec<u8>) -> Result<Redacted<String>, SourceError> {
    if bytes.len() > MAX_BOOTSTRAP_TOKEN_BYTES {
        return Err(SourceError::TooLarge);
    }
    let text =
        String::from_utf8(bytes).map_err(|source| classified(SourceError::Malformed, &source))?;
    let text = text.trim_end_matches(['\r', '\n']);
    if text.is_empty()
        || text
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return Err(SourceError::Malformed);
    }
    Ok(Redacted::new(text.to_owned()))
}

async fn read_private_file(path: &Path, uid: u32, maximum: usize) -> Result<Vec<u8>, SourceError> {
    let owned = path.to_path_buf();
    offload(move || {
        let result = read_trusted_file(&owned, uid, FileTier::Private, maximum);
        #[cfg(test)]
        crate::private_read_witness::record(&owned, &result);
        result
    })
    .await
    .map_err(|join| classified(SourceError::Internal, &join))?
    .map_err(refused_file)
}

fn refused_file(error: FileHygieneError) -> SourceError {
    trace_source_cause(file_category(&error), &error);
    SourceError::File(error)
}

fn file_category(error: &FileHygieneError) -> &'static str {
    match error {
        FileHygieneError::Io { source, .. } => unread(source).category(),
        FileHygieneError::TooLarge { .. } => SourceError::TooLarge.category(),
        FileHygieneError::NotRegular { .. }
        | FileHygieneError::InsecureMode { .. }
        | FileHygieneError::WrongOwner { .. }
        | FileHygieneError::HardLinked { .. }
        | FileHygieneError::UnsafeAncestor { .. }
        | FileHygieneError::UntrustedAncestorOwner { .. } => SourceError::Insecure.category(),
    }
}

fn unread(error: &std::io::Error) -> SourceError {
    if error.kind() == std::io::ErrorKind::NotFound {
        SourceError::Missing
    } else {
        SourceError::Io
    }
}

async fn read_kubernetes_projection(root: &Path, key: &str) -> Result<Vec<u8>, SourceError> {
    validate_absolute(root).map_err(|source| classified(SourceError::Config, &source))?;
    validate_one_component(key).map_err(|source| classified(SourceError::Config, &source))?;
    let root_metadata = tokio::fs::symlink_metadata(root)
        .await
        .map_err(|source| classified(unread(&source), &source))?;
    use std::os::unix::fs::PermissionsExt as _;
    if !root_metadata.is_dir() {
        return Err(SourceError::Insecure);
    }
    if root_metadata.permissions().mode() & 0o022 != 0 {
        // Kubelet's AtomicWriter root is commonly mode 01777; that's safe only because the chart
        // always mounts it read-only, otherwise another process could swap data mid-snapshot.
        let filesystem =
            rustix::fs::statvfs(root).map_err(|source| classified(SourceError::Io, &source))?;
        if !filesystem
            .f_flag
            .contains(rustix::fs::StatVfsMountFlags::RDONLY)
        {
            return Err(SourceError::Insecure);
        }
    }
    let target = tokio::fs::read_link(root.join("..data"))
        .await
        .map_err(|source| classified(unread(&source), &source))?;
    if target.components().count() != 1
        || !matches!(target.components().next(), Some(Component::Normal(_)))
    {
        return Err(SourceError::Insecure);
    }
    let generation = root.join(target);
    let generation_metadata = tokio::fs::symlink_metadata(&generation)
        .await
        .map_err(|source| classified(SourceError::Io, &source))?;
    if !generation_metadata.is_dir() || generation_metadata.file_type().is_symlink() {
        return Err(SourceError::Insecure);
    }
    let path = generation.join(key);
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(libc::O_NOFOLLOW);
    let file = options
        .open(path)
        .await
        .map_err(|source| classified(unread(&source), &source))?;
    let metadata = file
        .metadata()
        .await
        .map_err(|source| classified(SourceError::Io, &source))?;
    if !metadata.is_file() || metadata.len() > HARD_MAX_SOURCE_RESPONSE_BYTES as u64 {
        return Err(SourceError::Insecure);
    }
    let mut bytes = Vec::new();
    file.take((HARD_MAX_SOURCE_RESPONSE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .await
        .map_err(|source| classified(SourceError::Io, &source))?;
    if bytes.len() > HARD_MAX_SOURCE_RESPONSE_BYTES {
        return Err(SourceError::TooLarge);
    }
    Ok(bytes)
}

fn headers_within_limits(response: &reqwest::Response) -> bool {
    response.headers().len() <= MAX_SOURCE_RESPONSE_HEADERS
        && response
            .headers()
            .iter()
            .try_fold(0_usize, |size, (name, value)| {
                size.checked_add(name.as_str().len())?
                    .checked_add(value.as_bytes().len())?
                    .checked_add(4)
            })
            .is_some_and(|size| size <= MAX_SOURCE_RESPONSE_HEADER_BYTES)
}

async fn bounded_json(
    request: reqwest::RequestBuilder,
    timeout_ms: u64,
) -> Result<Value, SourceError> {
    let deadline = Instant::now()
        .checked_add(Duration::from_millis(timeout_ms))
        .ok_or(SourceError::Config)?;
    let response = timeout_at(deadline, request.send())
        .await
        .map_err(|source| classified(SourceError::Timeout, &source))?
        .map_err(|source| classify_http_failure(&source))?;
    if !response.status().is_success() {
        tracing::debug!(
            event = "secret_source_cause_classified",
            category = "rejected",
            cause_type = "http-status",
            http.response.status_code = response.status().as_u16(),
            "secret.source.cause.classified"
        );
        return Err(if response.status() == reqwest::StatusCode::NOT_FOUND {
            SourceError::Missing
        } else {
            SourceError::Rejected
        });
    }
    if !headers_within_limits(&response) {
        return Err(SourceError::TooLarge);
    }
    if response
        .content_length()
        .is_some_and(|length| length > HARD_MAX_SOURCE_RESPONSE_BYTES as u64)
    {
        return Err(SourceError::TooLarge);
    }
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = timeout_at(deadline, stream.next())
        .await
        .map_err(|source| classified(SourceError::Timeout, &source))?
    {
        let chunk = chunk.map_err(|source| classify_http_failure(&source))?;
        if bytes.len().saturating_add(chunk.len()) > HARD_MAX_SOURCE_RESPONSE_BYTES {
            return Err(SourceError::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    let mut deserializer = serde_json::Deserializer::from_slice(&bytes);
    let value = StrictDocument::deserialize(&mut deserializer)
        .map_err(|source| classified(SourceError::Malformed, &source))?
        .0;
    deserializer
        .end()
        .map_err(|source| classified(SourceError::Malformed, &source))?;
    validate_document(&value)?;
    Ok(value)
}

struct StrictDocument(Value);

impl<'de> Deserialize<'de> for StrictDocument {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct StrictVisitor;

        impl<'de> Visitor<'de> for StrictVisitor {
            type Value = StrictDocument;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a bounded JSON/YAML value with unique string keys")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
                Ok(StrictDocument(Value::Bool(value)))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(StrictDocument(Value::Number(value.into())))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(StrictDocument(Value::Number(value.into())))
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                serde_json::Number::from_f64(value)
                    .map(Value::Number)
                    .map(StrictDocument)
                    .ok_or_else(|| E::custom("non-finite number is not supported"))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
                Ok(StrictDocument(Value::String(value.to_owned())))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
                Ok(StrictDocument(Value::String(value)))
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(StrictDocument(Value::Null))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(StrictDocument(Value::Null))
            }

            fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut values = Vec::new();
                while let Some(value) = sequence.next_element::<StrictDocument>()? {
                    values.push(value.0);
                }
                Ok(StrictDocument(Value::Array(values)))
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut values = serde_json::Map::new();
                while let Some(key) = map.next_key::<String>()? {
                    if values.contains_key(&key) {
                        return Err(serde::de::Error::custom(format!(
                            "duplicate document key {key:?}"
                        )));
                    }
                    let value = map.next_value::<StrictDocument>()?;
                    values.insert(key, value.0);
                }
                Ok(StrictDocument(Value::Object(values)))
            }
        }

        deserializer.deserialize_any(StrictVisitor)
    }
}

fn validate_document(value: &Value) -> Result<(), SourceError> {
    let mut entries = 0_usize;
    validate_document_bounds(value, 0, &mut entries)
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn validate_document_bounds(
    value: &Value,
    depth: usize,
    entries: &mut usize,
) -> Result<(), SourceError> {
    if depth > 32 || *entries > 4096 {
        return Err(SourceError::TooLarge);
    }
    *entries = (*entries).saturating_add(1);
    match value {
        Value::Array(values) => {
            for value in values {
                validate_document_bounds(value, depth + 1, entries)?;
            }
        }
        Value::Object(values) => {
            for (key, value) in values {
                if key.len() > 4096 {
                    return Err(SourceError::TooLarge);
                }
                validate_document_bounds(value, depth + 1, entries)?;
            }
        }
        Value::String(value) if value.len() > MAX_DOCUMENT_SCALAR_BYTES => {
            return Err(SourceError::TooLarge);
        }
        _ => {}
    }
    Ok(())
}

fn project(bytes: Vec<u8>, projection: &Projection) -> Result<Vec<u8>, SourceError> {
    let selected = match projection.format {
        DocumentFormat::Raw => bytes,
        DocumentFormat::Utf8 => {
            std::str::from_utf8(&bytes)
                .map_err(|source| classified(SourceError::Malformed, &source))?;
            bytes
        }
        DocumentFormat::Json => {
            let mut deserializer = serde_json::Deserializer::from_slice(&bytes);
            let value = StrictDocument::deserialize(&mut deserializer)
                .map_err(|source| classified(SourceError::Malformed, &source))?
                .0;
            deserializer
                .end()
                .map_err(|source| classified(SourceError::Malformed, &source))?;
            validate_document(&value)?;
            selected_document_scalar(&value, projection.pointer.as_deref())?
        }
        DocumentFormat::Yaml => {
            // YAML alias and tag syntax is rejected before parsing to block alias-expansion attacks
            // and hidden scalar reinterpretation; JSON or raw projection is the escape hatch.
            if bytes.iter().any(|byte| matches!(byte, b'&' | b'*' | b'!')) {
                return Err(SourceError::Malformed);
            }
            let value = source_yaml::<StrictDocument>(&bytes)?.0;
            validate_document(&value)?;
            selected_document_scalar(&value, projection.pointer.as_deref())?
        }
    };
    let mut result = if projection.decode_base64 {
        let text = std::str::from_utf8(&selected)
            .map_err(|source| classified(SourceError::Malformed, &source))?;
        STANDARD
            .decode(without_final_newline(text.as_bytes()))
            .map_err(|source| classified(SourceError::Malformed, &source))?
    } else {
        selected
    };
    // Editors and kubectl add it; the injected header and the echo scan must see the same bytes.
    result.truncate(without_final_newline(&result).len());
    if result.is_empty() {
        return Err(SourceError::Empty);
    }
    if result.len() > HARD_MAX_SECRET_BYTES {
        return Err(SourceError::TooLarge);
    }
    Ok(result)
}

fn without_final_newline(bytes: &[u8]) -> &[u8] {
    bytes
        .strip_suffix(b"\r\n")
        .or_else(|| bytes.strip_suffix(b"\n"))
        .unwrap_or(bytes)
}

fn valid_json_pointer(pointer: &str) -> bool {
    if pointer.len() > 4096 || (!pointer.is_empty() && !pointer.starts_with('/')) {
        return false;
    }
    let mut bytes = pointer.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'~'
            && !bytes
                .next()
                .is_some_and(|escaped| matches!(escaped, b'0' | b'1'))
        {
            return false;
        }
    }
    true
}

fn selected_document_scalar(value: &Value, pointer: Option<&str>) -> Result<Vec<u8>, SourceError> {
    let value = match pointer {
        Some(pointer) => {
            if !pointer.is_empty() && !pointer.starts_with('/') {
                return Err(SourceError::Config);
            }
            value.pointer(pointer).ok_or(SourceError::Missing)?
        }
        None => value,
    };
    scalar_bytes(value)
}

fn bootstrap_reflected(material: &[u8], bootstrap_values: &[&str]) -> bool {
    bootstrap_values.iter().any(|bootstrap| {
        !bootstrap.is_empty()
            && material
                .windows(bootstrap.len())
                .any(|window| window == bootstrap.as_bytes())
    })
}

fn reject_bootstrap_reflection(
    material: Vec<u8>,
    bootstrap_values: &[&str],
) -> Result<Vec<u8>, SourceError> {
    if bootstrap_reflected(&material, bootstrap_values) {
        return Err(SourceError::BootstrapReflected);
    }
    Ok(material)
}

fn scalar_bytes(value: &Value) -> Result<Vec<u8>, SourceError> {
    value
        .as_str()
        .map(|value| value.as_bytes().to_vec())
        .ok_or(SourceError::Malformed)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct AwsCredentialsFile {
    access_key_id: String,
    secret_access_key: Redacted<String>,
    #[serde(default)]
    session_token: Option<Redacted<String>>,
}

async fn read_aws_credentials(path: &Path, uid: u32) -> Result<AwsCredentialsFile, SourceError> {
    let bytes = read_private_file(path, uid, 64 * 1024).await?;
    let credentials = source_yaml::<AwsCredentialsFile>(&bytes)?;
    if credentials.access_key_id.is_empty()
        || credentials.access_key_id.len() > 256
        || credentials.secret_access_key.expose().is_empty()
        || credentials.secret_access_key.expose().len() > MAX_BOOTSTRAP_TOKEN_BYTES
        || credentials
            .access_key_id
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
        || credentials
            .secret_access_key
            .expose()
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
        || credentials.session_token.as_ref().is_some_and(|token| {
            token.expose().is_empty()
                || token.expose().len() > MAX_BOOTSTRAP_TOKEN_BYTES
                || token
                    .expose()
                    .bytes()
                    .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
        })
    {
        return Err(SourceError::Malformed);
    }
    Ok(credentials)
}

fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82f6_3b78 & (0_u32.wrapping_sub(crc & 1)));
        }
    }
    !crc
}

fn hmac(key: &[u8], value: &[u8]) -> Result<Vec<u8>, SourceError> {
    let mut mac = HmacSha256::new_from_slice(key)
        .map_err(|source| classified(SourceError::Internal, &source))?;
    mac.update(value);
    Ok(mac.finalize().into_bytes().to_vec())
}

fn hex_sha256(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(DIGITS[usize::from(byte >> 4)]));
        output.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    output
}

fn escape_pointer(value: &str) -> String {
    value.replace('~', "~0").replace('/', "~1")
}

#[derive(Debug, Error)]
pub enum SourceError {
    #[error("source configuration is invalid")]
    Config,
    #[error("source file is insecure")]
    Insecure,
    #[error(transparent)]
    File(FileHygieneError),
    #[error("source I/O failed")]
    Io,
    #[error("source request timed out")]
    Timeout,
    #[error("source transport failed")]
    Transport,
    #[error("source rejected the request")]
    Rejected,
    #[error("source requires reauthorization")]
    ReauthorizationRequired,
    #[error("source value is missing")]
    Missing,
    #[error("source response failed an integrity check")]
    Integrity,
    #[error("source response reflected its bootstrap credential")]
    BootstrapReflected,
    #[error("source value is empty")]
    Empty,
    #[error("source token has expired")]
    Expired,
    #[error("source response is malformed")]
    Malformed,
    #[error("source response is too large")]
    TooLarge,
    #[error("internal source operation failed")]
    Internal,
}

fn io_cause<'a>(error: &'a (dyn std::error::Error + 'static)) -> Option<&'a std::io::Error> {
    let mut source = error.source();
    while let Some(current) = source {
        if let Some(cause) = current.downcast_ref::<std::io::Error>() {
            return Some(cause);
        }
        source = current.source();
    }
    None
}

fn classify_http_failure(source: &reqwest::Error) -> SourceError {
    let error = if source.is_timeout() {
        SourceError::Timeout
    } else {
        SourceError::Transport
    };
    classified(error, source)
}

fn source_yaml<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, SourceError> {
    yaml::from_slice(bytes).map_err(|error| match error {
        YamlError::Syntax(source) => classified(SourceError::Malformed, &source),
        YamlError::Expansion { .. } => SourceError::TooLarge,
    })
}

fn classified<E: fmt::Debug + 'static>(error: SourceError, source: &E) -> SourceError {
    trace_source_cause(error.category(), source);
    error
}

pub(crate) fn trace_source_cause<E: fmt::Debug + 'static>(category: &str, source: &E) {
    let any = source as &dyn std::any::Any;
    if let Some(source) = any.downcast_ref::<std::io::Error>() {
        tracing::debug!(
            event = "secret_source_cause_classified",
            category,
            cause_type = "io",
            error.kind = ?source.kind(),
            error.errno = source.raw_os_error(),
            "secret.source.cause.classified"
        );
    } else if let Some(source) = any.downcast_ref::<reqwest::Error>() {
        tracing::debug!(
            event = "secret_source_cause_classified",
            category,
            cause_type = "http",
            error.timeout = source.is_timeout(),
            error.connect = source.is_connect(),
            http.response.status_code = source.status().map(|status| status.as_u16()),
            "secret.source.cause.classified"
        );
    } else if let Some(source) = any.downcast_ref::<FileHygieneError>() {
        // EACCES on a private secret file is a FileHygieneError::Io, not an io::Error, so it skips
        // the branch above; its errno appears one hop down the chain.
        let cause = io_cause(source);
        tracing::debug!(
            event = "secret_source_cause_classified",
            category,
            cause_type = "file-hygiene",
            error.check = source.category(),
            error.kind = ?cause.map(std::io::Error::kind),
            error.errno = cause.and_then(std::io::Error::raw_os_error),
            "secret.source.cause.classified"
        );
    } else if let Some(source) = any.downcast_ref::<serde_json::Error>() {
        tracing::debug!(
            event = "secret_source_cause_classified",
            category,
            cause_type = "json",
            error.class = ?source.classify(),
            error.line = source.line(),
            error.column = source.column(),
            "secret.source.cause.classified"
        );
    } else {
        // Unrecognized dependency error types are logged only by type name and category, since
        // rendering them directly could leak secret-derived byte offsets.
        tracing::debug!(
            event = "secret_source_cause_classified",
            category,
            cause_type = std::any::type_name::<E>(),
            "secret.source.cause.classified"
        );
    }
}

impl SourceError {
    const fn failure(&self) -> LoginFailure {
        match self {
            Self::Timeout | Self::Transport => LoginFailure::Unanswered,
            Self::Rejected => LoginFailure::Refused,
            Self::Config
            | Self::Insecure
            | Self::File(_)
            | Self::Io
            | Self::ReauthorizationRequired
            | Self::Missing
            | Self::Integrity
            | Self::BootstrapReflected
            | Self::Empty
            | Self::Expired
            | Self::Malformed
            | Self::TooLarge
            | Self::Internal => LoginFailure::Permanent,
        }
    }

    pub(crate) fn category(&self) -> &'static str {
        match self {
            Self::Config => "configuration",
            Self::Insecure => "insecure-file",
            Self::File(error) => file_category(error),
            Self::Io => "io",
            Self::Timeout => "timeout",
            Self::Transport => "transport",
            Self::Rejected => "rejected",
            Self::ReauthorizationRequired => "reauthorization-required",
            Self::Missing => "missing",
            Self::Integrity => "integrity",
            Self::BootstrapReflected => "bootstrap-reflected",
            Self::Empty => "empty",
            Self::Expired => "expired",
            Self::Malformed => "malformed",
            Self::TooLarge => "too-large",
            Self::Internal => "internal",
        }
    }
}

#[derive(Debug, Error)]
pub enum SecretMapError {
    #[error("could not load projected secret map")]
    Projection(#[from] crate::config::ConfigError),
    #[error("could not read private secret map at {path}")]
    Read {
        path: PathBuf,
        #[source]
        source: SourceError,
    },
    #[error("private secret map is not strict valid YAML or JSON: {diagnostic}")]
    Decode { diagnostic: String },
    #[error(
        "private secret map {path} has YAML aliases that expand past the {budget}-byte decode budget"
    )]
    Expansion { path: PathBuf, budget: usize },
    #[error("{drn} {field} {path}: {reason}")]
    Material {
        drn: SecretDrn,
        field: &'static str,
        path: PathBuf,
        reason: String,
    },
    #[error("private secret map has conflicts: {}", problems.join("; "))]
    Validation { problems: Vec<String> },
    #[error(
        "private secret map has conflicts: {}",
        secret_map_conflict_text(problems, jwt_problems)
    )]
    SignedJwtValidation {
        problems: Vec<String>,
        jwt_problems: Vec<SignedJwtProblem>,
    },
    #[error("private secret map HTTP client could not be built")]
    Client {
        #[source]
        source: reqwest::Error,
    },
    #[error("private secret source could not be initialized")]
    Source {
        #[source]
        source: SourceError,
    },
    #[error("private secret catalog could not be built")]
    Catalog {
        #[source]
        source: BrokerBuildError,
    },
}

#[derive(Debug, Error)]
#[error("{secret}: {}", dekopon_core::error_chain(source))]
pub struct SignedJwtProblem {
    secret: SecretDrn,
    #[source]
    source: SignedJwtConfigError,
}

fn secret_map_conflict_text(problems: &[String], jwt_problems: &[SignedJwtProblem]) -> String {
    problems
        .iter()
        .cloned()
        .chain(jwt_problems.iter().map(ToString::to_string))
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod mail_login_tests;
#[cfg(test)]
mod oauth2_tests;
#[cfg(test)]
mod push_token_tests;
#[cfg(test)]
mod record_path_exclusivity;
#[cfg(test)]
pub(crate) mod signed_jwt_tests;
#[cfg(test)]
mod source_row_tests;
#[cfg(test)]
mod token_request_tests;

#[cfg(test)]
mod tests {
    use std::{
        io::{Read as _, Write as _},
        net::TcpListener,
        os::unix::fs::PermissionsExt as _,
        sync::mpsc,
        thread,
    };

    use super::{DocumentFormat, MapResolver, Projection, SecretMapError, SecretSource, load};

    fn uid() -> u32 {
        rustix::process::geteuid().as_raw()
    }

    #[test]
    fn a_secret_file_that_cannot_be_opened_still_names_its_errno() {
        use std::{fs, os::unix::fs::OpenOptionsExt as _};

        use tracing_subscriber::{layer::SubscriberExt as _, registry};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("token");
        fs::write(&path, b"secret-bytes").expect("fixture file");
        let path = path.join("beneath");

        let expected = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .expect_err("nothing opens beneath a regular file")
            .raw_os_error()
            .expect("an unreadable file fails with an errno");

        let capture = dekopon_test_support::CaptureLayer::workspace();
        let refused = tracing::subscriber::with_default(registry().with(capture.clone()), || {
            runtime
                .block_on(super::read_private_file(&path, uid(), 4096))
                .expect_err("an unreadable secret file is refused")
        });

        assert_eq!(refused.category(), "io", "{refused:?}");
        let records = capture.events_where(
            "dekopon_brokerd::secrets",
            &[("event", "secret_source_cause_classified")],
        );
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].field("cause_type"), Some("file-hygiene"));
        assert_eq!(records[0].field("error.check"), Some("io"));
        assert_eq!(
            records[0].field("error.errno"),
            Some(expected.to_string().as_str())
        );
        let events = capture.events_text();
        assert!(!events.contains("secret-bytes"), "{events}");
        assert!(!events.contains(&path.display().to_string()), "{events}");
    }

    pub(super) async fn write(path: &std::path::Path, bytes: &[u8]) {
        tokio::fs::write(path, bytes).await.expect("write fixture");
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .await
            .expect("chmod fixture");
    }

    pub(super) fn mock_json(
        body: &str,
    ) -> (String, mpsc::Receiver<String>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
        let authority = listener.local_addr().expect("address").to_string();
        let body = body.to_owned();
        let (sender, receiver) = mpsc::channel();
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut bytes = vec![0_u8; 32 * 1024];
            let read = stream.read(&mut bytes).expect("read request");
            bytes.truncate(read);
            sender
                .send(String::from_utf8(bytes).expect("request text"))
                .expect("record request");
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream
                .write_all(response.as_bytes())
                .expect("write response");
        });
        (format!("http://{authority}"), receiver, handle)
    }

    pub(super) fn resolver() -> (MapResolver, reqwest::Client) {
        (
            MapResolver {
                entries: std::collections::BTreeMap::new(),
                expected_uid: uid(),
                rotations: Default::default(),
            },
            reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .build()
                .expect("client"),
        )
    }

    #[test]
    fn private_map_camel_case_contract_decodes_every_current_source_variant() {
        let yaml = r#"
apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: all-sources
secrets:
  - { drn: drn:secret:file/value, source: { kind: secureFile, path: /run/value }, bindings: [] }
  - drn: drn:secret:projection/value
    source: { kind: kubernetesProjection, root: /run/projected, key: value, declaredOrigin: configMap, acknowledgeNonSecretSource: true }
    bindings: []
  - drn: drn:secret:op/value
    source: { kind: onePasswordConnect, endpoint: https://op.example, tokenFile: /run/op, vault: v, item: i, field: f, timeoutMs: 1000 }
    bindings: []
  - drn: drn:secret:vault1/value
    source: { kind: vaultKv1, endpoint: https://vault.example, tokenFile: /run/vault, mount: secret, path: app, key: value }
    bindings: []
  - drn: drn:secret:vault2/value
    source: { kind: vaultKv2, endpoint: https://vault.example, tokenFile: /run/vault, namespace: team, mount: secret, path: app, key: value, version: 2 }
    bindings: []
  - drn: drn:secret:aws/value
    source: { kind: awsSecretsManager, region: us-east-1, credentialsFile: /run/aws, secretId: arn:example, versionStage: AWSCURRENT }
    bindings: []
  - drn: drn:secret:ssm/value
    source: { kind: awsSsmParameter, region: us-east-1, credentialsFile: /run/aws, name: /app/value, selector: CURRENT }
    bindings: []
  - drn: drn:secret:gcp/value
    source: { kind: gcpSecretManager, endpoint: https://secretmanager.googleapis.com, tokenFile: /run/gcp, project: p, location: us-central1, secret: app, version: latest }
    bindings: []
  - drn: drn:secret:azure/value
    source: { kind: azureKeyVault, vaultUrl: https://vault.azure.net, tokenFile: /run/azure, secret: app, version: v1 }
    bindings: []
  - drn: drn:secret:token-request/value
    source: { kind: kubernetesTokenRequest, endpoint: https://kubernetes.default.svc, bootstrapRoot: /run/kube, tokenKey: token, caKey: ca.crt, namespace: dekopon, serviceAccount: gylmar-vm, audience: vm-runner, expirationSeconds: 600 }
    bindings: []
  - drn: drn:secret:kube/value
    source: { kind: kubernetesApi, endpoint: https://kubernetes.default.svc, tokenFile: /run/kube, namespace: default, objectKind: configMap, name: app, key: value, acknowledgeNonSecretSource: true }
    bindings: []
"#;
        let parsed = serde_yaml::from_str::<super::SecretMapFile>(yaml)
            .expect("documented camelCase source fields decode");
        assert_eq!(parsed.secrets.len(), 11);
    }

    #[test]
    fn service_account_token_origin_parses_without_non_secret_acknowledgement() {
        let source: SecretSource = serde_yaml::from_str(
            "kind: kubernetesProjection\nroot: /run/projected\nkey: token\ndeclaredOrigin: serviceAccountToken\n",
        )
        .expect("projected token source");
        assert!(matches!(
            &source,
            SecretSource::KubernetesProjection {
                declared_origin: super::KubernetesProjectionOrigin::ServiceAccountToken,
                acknowledge_non_secret_source: false,
                ..
            }
        ));
        assert!(source.validate().is_ok());
    }

    #[tokio::test]
    async fn config_map_projection_requires_non_secret_acknowledgement() {
        let yaml = r#"
apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: test
secrets:
  - drn: drn:secret:projection/value
    source: { kind: kubernetesProjection, root: /run/projected, key: value, declaredOrigin: configMap }
    destinations: [api.example.test]
    bindings:
      - id: api-token
        capabilities: [http-probe.fetch]
        sink: httpBearer
        allowedHosts: [api.example.test]
        allowedMethods: [GET]
        allowedPaths: [{ match: exact, path: /v1/thing }]
"#;
        let mut map: super::SecretMapFile = serde_yaml::from_str(yaml).expect("projection map");
        let path = std::path::Path::new("/run/map.yaml");
        assert!(matches!(
            super::validate_map(map.clone(), path, uid()).await,
            Err(SecretMapError::Validation { .. })
        ));
        let Some(SecretSource::KubernetesProjection {
            acknowledge_non_secret_source,
            ..
        }) = &mut map.secrets[0].source
        else {
            panic!("projection fixture");
        };
        *acknowledge_non_secret_source = true;
        assert!(super::validate_map(map, path, uid()).await.is_ok());
    }

    #[tokio::test]
    async fn an_alias_bomb_secret_map_is_refused_as_expansion() {
        let directory = tempfile::tempdir().expect("tempdir");
        let map = directory.path().join("map.yaml");
        write(&map, crate::config::alias_bomb().as_bytes()).await;
        assert!(matches!(
            load(&map, uid()).await,
            Err(SecretMapError::Expansion { path, .. }) if path.ends_with("map.yaml")
        ));
    }

    #[test]
    fn an_alias_bomb_source_document_is_refused_as_too_large() {
        assert!(matches!(
            super::source_yaml::<serde_yaml::Value>(crate::config::alias_bomb().as_bytes()),
            Err(super::SourceError::TooLarge)
        ));
    }

    #[tokio::test]
    async fn secure_file_map_resolves_only_after_catalog_construction() {
        let directory = tempfile::tempdir().expect("tempdir");
        let secret = directory.path().join("secret");
        write(&secret, b"fixture-token").await;
        let map = directory.path().join("map.yaml");
        let document = format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:api/token\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [api.example.test]\n    bindings:\n      - id: api-token\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [api.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            secret.display()
        );
        write(&map, document.as_bytes()).await;
        let catalog = load(&map, uid()).await.expect("load map");
        assert_eq!(catalog.drns().count(), 1);
    }

    #[tokio::test]
    async fn fine_grained_pat_bound_to_checks_warns_at_preflight_and_boot() {
        let directory = tempfile::tempdir().expect("tempdir");
        let secret = directory.path().join("secret");
        write(&secret, b"github_pat_fixturevalue").await;
        let map = directory.path().join("map.yaml");
        let document = format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:github/pat\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [api.github.com]\n    bindings:\n      - id: gh\n        capabilities: [gh.pull-request.status]\n        sink: httpBearer\n        allowedHosts: [api.github.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: segmentPrefix, path: / }}]\n",
            secret.display()
        );
        write(&map, document.as_bytes()).await;
        let mut quiet = Vec::new();
        super::load_shapes(&map, uid(), None, &mut quiet)
            .await
            .expect("shapes");
        assert!(quiet.is_empty());
        let mut preflight = Vec::new();
        super::load_shapes(&map, uid(), Some(&mut Vec::new()), &mut preflight)
            .await
            .expect("materialized shapes");
        let boot = super::load_with_bytes(&map, uid())
            .await
            .expect("boot")
            .lints;
        assert_eq!(preflight, boot);
        assert_eq!(
            boot,
            [
                "drn:secret:github/pat is a fine-grained PAT; gh.pull-request.status needs Checks: Read (GitHub App only), expect 403s"
            ]
        );
    }

    #[tokio::test]
    async fn a_shared_secret_is_named_once_for_what_its_projection_yields() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("tempdir");
        let root = directory.path().join("mounted");
        std::fs::create_dir_all(root.join("..gen")).expect("projection");
        symlink("..gen", root.join("..data")).expect("data link");
        let good = "made-up-fixture-key";
        std::fs::write(
            root.join("..gen/document"),
            format!(r#"{{"key": "{good}"}}"#),
        )
        .expect("document");
        std::fs::write(root.join("..gen/short"), "made-up").expect("short key");
        let binding = |id: &str, sink: &str| {
            serde_json::json!({
                "id": id,
                "capabilities": ["http-probe.fetch"],
                "sink": sink,
                "allowedHosts": ["api.example.test"],
                "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "exact", "path": "/v1/thing"}]
            })
        };
        let entry = |key: &str, projection: serde_json::Value| {
            serde_json::json!({
                "drn": format!("drn:secret:mounted/{key}"),
                "source": {
                    "kind": "kubernetesProjection",
                    "root": root,
                    "key": key,
                    "declaredOrigin": "secret"
                },
                "projection": projection,
                "destinations": ["api.example.test"],
                "bindings": [
                    binding(&format!("{key}-bearer"), "httpBearer"),
                    binding(&format!("{key}-bot"), "httpBot")
                ]
            })
        };
        let map = directory.path().join("map.yaml");
        let document = serde_json::json!({
            "apiVersion": "dekopon.dev/secret-map/v1alpha1",
            "mapRevision": "test",
            "secrets": [
                entry("document", serde_json::json!({"format": "json", "pointer": "/key"})),
                entry("short", serde_json::json!({})),
                entry("absent", serde_json::json!({}))
            ]
        });
        write(&map, document.to_string().as_bytes()).await;

        let mut problems = Vec::new();
        let mut warnings = Vec::new();
        super::load_shapes(&map, uid(), Some(&mut problems), &mut warnings)
            .await
            .expect("materialized shapes");
        assert!(warnings.is_empty(), "{warnings:?}");
        let problems: Vec<_> = problems.iter().map(ToString::to_string).collect();
        let path = |key| root.join(key).display().to_string();
        assert_eq!(
            problems,
            [
                format!(
                    "drn:secret:mounted/short kubernetesProjection {}: bound credential is invalid: token secret is shorter than the 16-byte minimum",
                    path("short")
                ),
                format!(
                    "drn:secret:mounted/absent kubernetesProjection {}: source value is missing",
                    path("absent")
                ),
            ]
        );
        let booted = super::load_with_bytes(&map, uid()).await.expect("boot");
        assert_eq!(booted.lints, problems);
    }

    #[test]
    fn only_the_final_newline_is_dropped_from_a_key() {
        let raw = Projection::default();
        let encoded = Projection {
            decode_base64: true,
            ..Projection::default()
        };
        for (document, projection, key) in [
            (&b"key"[..], &raw, &b"key"[..]),
            (b"key\n", &raw, b"key"),
            (b"key\r\n", &raw, b"key"),
            (b"key\n\n", &raw, b"key\n"),
            (b" key \n", &raw, b" key "),
            (b"a2V5Cg==\n", &encoded, b"key"),
        ] {
            assert_eq!(
                super::project(document.to_vec(), projection).expect("a key"),
                key
            );
        }
        assert!(matches!(
            super::project(b"\n".to_vec(), &raw),
            Err(super::SourceError::Empty)
        ));
    }

    #[tokio::test]
    async fn a_templated_source_does_not_hide_another_entrys_mistake() {
        let directory = tempfile::tempdir().expect("tempdir");
        let map = directory.path().join("map.yaml");
        let document = |appended: &str| {
            format!(
                "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:example/app\n    source: {{ kind: githubApp, appId: \"{{{{ .app }}}}\", installationId: 1, privateKey: /absent }}\n    destinations: [api.example.test]\n    bindings:\n      - id: app\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [api.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n{appended}"
            )
        };
        write(&map, document("").as_bytes()).await;
        super::load_shapes(&map, uid(), None, &mut Vec::new())
            .await
            .expect("a templated source passes check");
        write(&map, document("  - drn: drn:secret:example/other\n    source: { kind: secureFile, path: /absent }\n    destinations: [api.example.test]\n").as_bytes()).await;
        assert!(matches!(
            super::load_shapes(&map, uid(), None, &mut Vec::new()).await,
            Err(SecretMapError::Decode { diagnostic })
                if diagnostic.starts_with("missing field") && diagnostic.ends_with("(bindings)")
        ));
    }

    #[tokio::test]
    async fn the_example_mail_bindings_pass_check_and_name_the_gateways_operations_and_routes() {
        use dekopon_broker_protocol::gateway_control as gateway;

        let bindings: Vec<super::Binding> = serde_yaml::from_str(include_str!(
            "../../../examples/providers/gateway-control/mail-bindings.yaml"
        ))
        .expect("the example decodes");
        let signed: Vec<_> = bindings
            .iter()
            .map(|binding| {
                (
                    binding.operation.as_deref(),
                    binding.allowed_paths[0].path(),
                )
            })
            .collect();
        assert_eq!(
            signed,
            [
                (Some(gateway::MAIL_LIST_OPERATION), gateway::MAIL_PATH),
                (Some(gateway::MAIL_READ_OPERATION), gateway::MAIL_READ_PATH),
                (Some(gateway::MAIL_WHO_OPERATION), gateway::MAIL_WHO_PATH),
                (Some(gateway::MAIL_SEND_OPERATION), gateway::MAIL_SEND_PATH),
                (
                    Some(gateway::MAIL_SEND_ACROSS_OPERATION),
                    gateway::MAIL_SEND_ACROSS_PATH
                ),
            ]
        );

        let document: serde_json::Value = serde_yaml::from_str(include_str!(
            "../../../examples/providers/gateway-control/mail-bindings.yaml"
        ))
        .expect("the example is YAML");
        let directory = tempfile::tempdir().expect("tempdir");
        let map = directory.path().join("map.yaml");
        let entry = serde_json::json!({
            "apiVersion": "dekopon.dev/secret-map/v1alpha1",
            "mapRevision": "test",
            "secrets": [{
                "drn": "drn:secret:control/assertion",
                "source": {
                    "kind": "signedJwt",
                    "privateKey": "/absent/control.pem",
                    "iss": "https://issuer.example",
                    "jwksUri": "/absent/jwks.json"
                },
                "destinations": ["gateway.example"],
                "bindings": document
            }]
        });
        write(&map, &serde_json::to_vec(&entry).expect("map serializes")).await;
        super::load_shapes(&map, uid(), None, &mut Vec::new())
            .await
            .expect("the example bindings pass check");
    }

    #[tokio::test]
    async fn check_refuses_the_binding_shapes_serve_refuses_under_a_templated_source() {
        let directory = tempfile::tempdir().expect("tempdir");
        let map = directory.path().join("map.yaml");
        let binding = |id: &str, capabilities: &[&str], sink: &str, method: &str| {
            serde_json::json!({
                "id": id,
                "capabilities": capabilities,
                "sink": sink,
                "allowedHosts": ["api.example.test"],
                "allowedMethods": [method],
                "allowedPaths": [{"match": "segmentPrefix", "path": "/v1"}]
            })
        };
        let document = |persona: serde_json::Value, extra: Option<serde_json::Value>| {
            let mut secrets = vec![
                serde_json::json!({
                    "drn": "drn:secret:example/login",
                    "source": {
                        "kind": "signedJwt",
                        "privateKey": "/absent/persona.pem",
                        "ttl": "{{ .ttl }}"
                    },
                    "destinations": ["api.example.test"],
                    "bindings": [persona]
                }),
                serde_json::json!({
                    "drn": "drn:secret:example/runner",
                    "source": {"kind": "secureFile", "path": "/absent/runner"},
                    "destinations": ["api.example.test"],
                    "bindings": [binding("runner", &["http-probe.fetch"], "httpBearer", "POST")]
                }),
            ];
            secrets.extend(extra);
            serde_json::to_vec(&serde_json::json!({
                "apiVersion": "dekopon.dev/secret-map/v1alpha1",
                "mapRevision": "test",
                "secrets": secrets
            }))
            .expect("map serializes")
        };
        let fetch = binding("login", &["http-probe.fetch"], "vmPrecondition", "POST");
        write(&map, &document(fetch.clone(), None)).await;
        super::load_shapes(&map, uid(), None, &mut Vec::new())
            .await
            .expect("a valid persona and runner pass check");

        let refused = async |persona| {
            write(&map, &document(persona, None)).await;
            match super::load_shapes(&map, uid(), None, &mut Vec::new()).await {
                Err(SecretMapError::SignedJwtValidation { jwt_problems, .. }) => jwt_problems,
                other => panic!("check accepts a persona serve refuses: {other:?}"),
            }
        };
        let get = binding("login", &["http-probe.fetch"], "vmPrecondition", "GET");
        assert!(matches!(
            refused(get).await.as_slice(),
            [super::SignedJwtProblem {
                source: super::SignedJwtConfigError::SinkBinding,
                ..
            }]
        ));

        write(
            &map,
            &document(
                fetch,
                Some(serde_json::json!({
                    "drn": "drn:secret:example/spare",
                    "source": {"kind": "secureFile", "path": "/absent/spare"},
                    "destinations": ["api.example.test"],
                    "bindings": []
                })),
            ),
        )
        .await;
        assert!(matches!(
            super::load_shapes(&map, uid(), None, &mut Vec::new()).await,
            Err(SecretMapError::Validation { problems })
                if problems == ["drn:secret:example/spare has an invalid binding count"]
        ));
    }

    #[tokio::test]
    async fn an_entry_that_sends_nothing_takes_no_source_and_every_other_entry_needs_one() {
        let directory = tempfile::tempdir().expect("tempdir");
        let map = directory.path().join("map.yaml");
        let binding = |id: &str, sink: &str| {
            serde_json::json!({
                "id": id, "capabilities": ["http-probe.fetch"], "sink": sink,
                "allowedHosts": ["api.example.test"], "allowedMethods": ["GET"],
                "allowedPaths": [{"match": "segmentPrefix", "path": "/"}]
            })
        };
        let source = serde_json::json!({"kind": "secureFile", "path": "/run/token"});
        for (source, projection, bindings, problem) in [
            (None, None, vec![binding("a", "none")], None),
            (
                Some(&source),
                None,
                vec![binding("a", "none")],
                Some("sends nothing, so it takes no source and no projection"),
            ),
            (
                None,
                Some(serde_json::json!({"format": "json", "pointer": "/token"})),
                vec![binding("a", "none")],
                Some("sends nothing, so it takes no source and no projection"),
            ),
            (
                None,
                None,
                vec![binding("a", "httpBearer")],
                Some("needs a source"),
            ),
            (
                Some(&source),
                None,
                vec![binding("a", "none"), binding("b", "httpBearer")],
                Some("has a `sink: none` binding, so it takes no other sink"),
            ),
        ] {
            let mut entry = serde_json::json!({
                "drn": "drn:secret:example/entry",
                "destinations": ["api.example.test"],
                "bindings": bindings
            });
            if let Some(source) = source {
                entry["source"] = source.clone();
            }
            if let Some(projection) = projection {
                entry["projection"] = projection;
            }
            write(
                &map,
                &serde_json::to_vec(&serde_json::json!({
                    "apiVersion": "dekopon.dev/secret-map/v1alpha1",
                    "mapRevision": "test",
                    "secrets": [entry]
                }))
                .expect("map serializes"),
            )
            .await;
            let checked = super::load_shapes(&map, uid(), None, &mut Vec::new())
                .await
                .map(drop);
            let served = super::load_with_bytes(&map, uid()).await.map(drop);
            for loaded in [checked, served] {
                match (loaded, problem) {
                    (Ok(()), None) => {}
                    (Err(SecretMapError::Validation { problems }), Some(problem)) => {
                        assert_eq!(problems, [format!("drn:secret:example/entry {problem}")]);
                    }
                    (loaded, problem) => panic!("expected {problem:?}: {loaded:?}"),
                }
            }
        }
    }

    #[tokio::test]
    async fn load_shapes_refuses_every_entry_count_serve_refuses() {
        let directory = tempfile::tempdir().expect("tempdir");
        let map = directory.path().join("map.yaml");
        let document = |count: usize| {
            let secrets = (0..count)
                .map(|index| {
                    serde_json::json!({
                        "drn": format!("drn:secret:api/token-{index}"),
                        "source": {"kind": "secureFile", "path": format!("/run/token-{index}")},
                        "destinations": ["api.example.test"],
                        "bindings": [{
                            "id": format!("token-{index}"),
                            "capabilities": ["http-probe.fetch"],
                            "sink": "httpBearer",
                            "allowedHosts": ["api.example.test"],
                            "allowedMethods": ["GET"],
                            "allowedPaths": [{"match": "exact", "path": "/v1/thing"}]
                        }]
                    })
                })
                .collect::<Vec<_>>();
            serde_json::to_vec(&serde_json::json!({
                "apiVersion": "dekopon.dev/secret-map/v1alpha1",
                "mapRevision": "test",
                "secrets": secrets
            }))
            .expect("map serializes")
        };
        for count in [0, super::HARD_MAX_SECRETS + 1] {
            write(&map, &document(count)).await;
            let Err(SecretMapError::Validation { problems: checked }) =
                super::load_shapes(&map, uid(), None, &mut Vec::new()).await
            else {
                panic!("check accepts {count} entries");
            };
            let Err(SecretMapError::Validation { problems: served }) =
                super::load_with_bytes(&map, uid()).await
            else {
                panic!("serve accepts {count} entries");
            };
            assert_eq!(checked, served);
        }
        write(&map, &document(super::HARD_MAX_SECRETS)).await;
        super::load_shapes(&map, uid(), None, &mut Vec::new())
            .await
            .expect("the largest map serve accepts passes check");
    }

    #[tokio::test]
    async fn the_retired_assertion_source_names_the_new_binding() {
        let directory = tempfile::tempdir().unwrap();
        let map = directory.path().join("map.yaml");
        write(
            &map,
            br"apiVersion: dekopon.dev/secret-map/v1alpha1
mapRevision: test
secrets:
  - drn: drn:secret:gateway/assertion
    source: {kind: httpAssertion}
    bindings: []
",
        )
        .await;
        let Err(SecretMapError::SignedJwtValidation { jwt_problems, .. }) = load(&map, uid()).await
        else {
            panic!("expected replacement diagnostic")
        };
        assert!(matches!(
            jwt_problems.as_slice(),
            [super::SignedJwtProblem {
                source: super::SignedJwtConfigError::AssertionRemoved,
                ..
            }]
        ));
    }

    #[tokio::test]
    #[expect(clippy::too_many_lines, reason = "one long test scenario")]
    async fn remote_adapters_decode_their_native_response_shapes() {
        let directory = tempfile::tempdir().expect("tempdir");
        let token = directory.path().join("token");
        write(&token, b"bootstrap-token\n").await;
        let aws = directory.path().join("aws.yaml");
        write(
            &aws,
            b"accessKeyId: AKIDEXAMPLE\nsecretAccessKey: fixture-secret-key\nsessionToken: fixture-session\n",
        )
        .await;
        let (resolver, client) = resolver();

        let (endpoint, request, server) =
            mock_json(r#"{"fields":[{"id":"password","label":"password","value":"op-value"}]}"#);
        let value = resolver
            .resolve_source(
                &SecretSource::OnePasswordConnect {
                    endpoint,
                    token_file: token.clone(),
                    vault: "vault-id".to_owned(),
                    item: "item-id".to_owned(),
                    field: "password".to_owned(),
                    timeout_ms: 5_000,
                },
                &client,
            )
            .await
            .expect("1Password response");
        assert_eq!(value, b"op-value");
        let request = request.recv().expect("request");
        assert!(
            request.starts_with("GET /v1/vaults/vault-id/items/item-id "),
            "{request}"
        );
        assert!(
            request.contains("authorization: Bearer bootstrap-token"),
            "{request}"
        );
        server.join().expect("server");

        let (endpoint, request, server) =
            mock_json(r#"{"data":{"data":{"password":"vault-value"}}}"#);
        let value = resolver
            .resolve_source(
                &SecretSource::VaultKv2 {
                    endpoint,
                    token_file: token.clone(),
                    namespace: Some("tenant".to_owned()),
                    mount: "secret".to_owned(),
                    path: "apps/api".to_owned(),
                    key: "password".to_owned(),
                    version: Some(3),
                    timeout_ms: 5_000,
                },
                &client,
            )
            .await
            .expect("Vault v2 response");
        assert_eq!(value, b"vault-value");
        let request = request.recv().expect("request");
        assert!(
            request.starts_with("GET /v1/secret/data/apps/api?version=3 "),
            "{request}"
        );
        assert!(
            request.contains("x-vault-token: bootstrap-token"),
            "{request}"
        );
        assert!(
            request
                .to_ascii_lowercase()
                .contains("x-vault-namespace: tenant"),
            "{request}"
        );
        server.join().expect("server");

        let (endpoint, request, server) = mock_json(r#"{"data":{"password":"vault1-value"}}"#);
        let value = resolver
            .resolve_source(
                &SecretSource::VaultKv1 {
                    endpoint,
                    token_file: token.clone(),
                    namespace: None,
                    mount: "secret".to_owned(),
                    path: "apps/api".to_owned(),
                    key: "password".to_owned(),
                    timeout_ms: 5_000,
                },
                &client,
            )
            .await
            .expect("Vault v1 response");
        assert_eq!(value, b"vault1-value");
        let request = request.recv().expect("request");
        assert!(request.starts_with("GET /v1/secret/apps/api "), "{request}");
        assert!(
            request.contains("x-vault-token: bootstrap-token"),
            "{request}"
        );
        assert!(
            !request.to_ascii_lowercase().contains("x-vault-namespace"),
            "{request}"
        );
        server.join().expect("server");

        let (endpoint, request, server) = mock_json(r#"{"SecretString":"aws-value"}"#);
        let value = resolver
            .resolve_source(
                &SecretSource::AwsSecretsManager {
                    endpoint: Some(endpoint),
                    region: "us-east-1".to_owned(),
                    credentials_file: aws.clone(),
                    secret_id: "arn:aws:secretsmanager:us-east-1:123:secret:test".to_owned(),
                    version_id: None,
                    version_stage: Some("AWSCURRENT".to_owned()),
                    timeout_ms: 5_000,
                },
                &client,
            )
            .await
            .expect("AWS response");
        assert_eq!(value, b"aws-value");
        let request = request.recv().expect("request");
        assert!(
            request.contains("x-amz-target: secretsmanager.GetSecretValue"),
            "{request}"
        );
        assert!(
            request.contains("authorization: AWS4-HMAC-SHA256"),
            "{request}"
        );
        server.join().expect("server");

        let (endpoint, request, server) = mock_json(r#"{"Parameter":{"Value":"ssm-value"}}"#);
        let value = resolver
            .resolve_source(
                &SecretSource::AwsSsmParameter {
                    endpoint: Some(endpoint),
                    region: "us-east-1".to_owned(),
                    credentials_file: aws,
                    name: "/prod/api/password".to_owned(),
                    selector: Some("CURRENT".to_owned()),
                    timeout_ms: 5_000,
                },
                &client,
            )
            .await
            .expect("SSM response");
        assert_eq!(value, b"ssm-value");
        let request = request.recv().expect("request");
        assert!(
            request.contains("x-amz-target: AmazonSSM.GetParameter"),
            "{request}"
        );
        server.join().expect("server");

        let (endpoint, request, server) =
            mock_json(r#"{"payload":{"data":"Z2NwLXZhbHVl","dataCrc32c":"1275512963"}}"#);
        let value = resolver
            .resolve_source(
                &SecretSource::GcpSecretManager {
                    endpoint: Some(endpoint),
                    token_file: token.clone(),
                    project: "project-1".to_owned(),
                    location: Some("us-central1".to_owned()),
                    secret: "api".to_owned(),
                    version: "latest".to_owned(),
                    timeout_ms: 5_000,
                },
                &client,
            )
            .await
            .expect("GCP response");
        assert_eq!(value, b"gcp-value");
        let request = request.recv().expect("request");
        assert!(
            request.contains(
                "/projects/project-1/locations/us-central1/secrets/api/versions/latest:access"
            ),
            "{request}"
        );
        assert!(
            request.contains("authorization: Bearer bootstrap-token"),
            "{request}"
        );
        server.join().expect("server");

        let (endpoint, request, server) = mock_json(r#"{"value":"azure-value"}"#);
        let value = resolver
            .resolve_source(
                &SecretSource::AzureKeyVault {
                    vault_url: endpoint,
                    token_file: token.clone(),
                    secret: "api".to_owned(),
                    version: Some("version-1".to_owned()),
                    timeout_ms: 5_000,
                },
                &client,
            )
            .await
            .expect("Azure response");
        assert_eq!(value, b"azure-value");
        let request = request.recv().expect("request");
        assert!(
            request.starts_with("GET /secrets/api/version-1?api-version=7.4 "),
            "{request}"
        );
        assert!(
            request.contains("authorization: Bearer bootstrap-token"),
            "{request}"
        );
        server.join().expect("server");

        let (endpoint, request, server) = mock_json(r#"{"data":{"password":"a3ViZS12YWx1ZQ=="}}"#);
        let value = resolver
            .resolve_source(
                &SecretSource::KubernetesApi {
                    endpoint,
                    token_file: token.clone(),
                    namespace: "default".to_owned(),
                    object_kind: super::KubernetesObjectKind::Secret,
                    name: "api".to_owned(),
                    key: "password".to_owned(),
                    acknowledge_non_secret_source: false,
                    timeout_ms: 5_000,
                },
                &client,
            )
            .await
            .expect("Kubernetes response");
        assert_eq!(value, b"kube-value");
        let request = request.recv().expect("request");
        assert!(
            request.starts_with("GET /api/v1/namespaces/default/secrets/api "),
            "{request}"
        );
        assert!(
            request.contains("authorization: Bearer bootstrap-token"),
            "{request}"
        );
        server.join().expect("server");

        for (body, expected) in [
            (
                r#"{"data":{"password":"config-text"}}"#,
                &b"config-text"[..],
            ),
            (
                r#"{"data":{},"binaryData":{"password":"Y29uZmlnLWJpbmFyeQ=="}}"#,
                &b"config-binary"[..],
            ),
        ] {
            let (endpoint, request, server) = mock_json(body);
            let value = resolver
                .resolve_source(
                    &SecretSource::KubernetesApi {
                        endpoint,
                        token_file: token.clone(),
                        namespace: "default".to_owned(),
                        object_kind: super::KubernetesObjectKind::ConfigMap,
                        name: "api".to_owned(),
                        key: "password".to_owned(),
                        acknowledge_non_secret_source: true,
                        timeout_ms: 5_000,
                    },
                    &client,
                )
                .await
                .expect("ConfigMap response");
            assert_eq!(value, expected);
            let request = request.recv().expect("request");
            assert!(
                request.starts_with("GET /api/v1/namespaces/default/configmaps/api "),
                "{request}"
            );
            server.join().expect("server");
        }
    }

    fn chatgpt_auth_document() -> String {
        use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&serde_json::json!({
                "https://api.openai.com/auth": {"chatgpt_account_id": "acct-fixture"}
            }))
            .expect("serialize JWT fixture"),
        );
        serde_json::json!({
            "version": 1,
            "access": format!("header.{payload}.signature"),
            "refresh": "fixture-refresh-token",
            "expiresAt": 4_102_444_800_000_u64,
            "accountId": "acct-fixture",
        })
        .to_string()
    }

    fn minted_map(entry: &str) -> String {
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n{entry}    bindings:\n      - id: minted\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [chatgpt.com]\n        allowedMethods: [POST]\n        allowedPaths: [{{ match: exact, path: /backend-api/codex/responses }}]\n"
        )
    }

    #[tokio::test]
    async fn an_entry_needs_destinations_that_cover_every_binding_host() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let map = directory.path().join("map.yaml");
        for (entry, expected) in [
            (
                "  - drn: drn:secret:chatgpt/image\n    source: { kind: secureFile, path: /run/token }\n",
                "destinations must be a nonempty list",
            ),
            (
                "  - drn: drn:secret:chatgpt/image\n    destinations: [api.openai.com]\n    source: { kind: secureFile, path: /run/token }\n",
                "allows host \"chatgpt.com\" outside the entry's destinations",
            ),
        ] {
            write(&map, minted_map(entry).as_bytes()).await;
            let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
                panic!("an unpinned entry must be refused");
            };
            assert!(
                problems.iter().any(|problem| problem.contains(expected)),
                "{problems:?}"
            );
        }
    }

    #[tokio::test]
    async fn an_http_bot_binding_loads_without_a_username_and_refuses_one() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let map = directory.path().join("map.yaml");
        let entry = |username: &str| {
            format!(
                "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:discord/dekopon\n    destinations: [discord.com]\n    source: {{ kind: secureFile, path: /run/discord-token }}\n    bindings:\n      - id: discord-bot\n        capabilities: [http-probe.fetch]\n        sink: httpBot\n{username}        allowedHosts: [discord.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: segmentPrefix, path: /api }}]\n"
            )
        };
        write(&map, entry("").as_bytes()).await;
        load(&map, uid())
            .await
            .expect("a Bot binding takes no username");
        write(&map, entry("        basicUsername: bot\n").as_bytes()).await;
        let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
            panic!("a Bot binding with a username must be refused");
        };
        assert!(
            problems
                .iter()
                .any(|problem| problem.contains("binding #1 is invalid")),
            "{problems:?}"
        );
    }

    #[tokio::test]
    async fn check_and_boot_name_the_binding_of_every_refused_header() {
        const MISSING: &str = "is invalid: an httpHeader binding needs `header`, the request header that carries the secret";
        const MALFORMED: &str = "is invalid: `header` is not an HTTP header name";
        let rows = [
            ("httpHeader", Some("X-Subscription-Token"), None),
            ("httpHeader", None, Some(MISSING)),
            ("httpHeader", Some(""), Some(MALFORMED)),
            ("httpHeader", Some("X Api Key"), Some(MALFORMED)),
            (
                "httpBearer",
                Some("X-Api-Key"),
                Some("is invalid: only an httpHeader binding takes `header`"),
            ),
            (
                "httpHeader",
                Some("Authorization"),
                Some("header authorization is reserved; name the service's own key header"),
            ),
            (
                "httpHeader",
                Some("COOKIE"),
                Some("header cookie is reserved; name the service's own key header"),
            ),
            (
                "httpHeader",
                Some("host"),
                Some("header host is reserved; name the service's own key header"),
            ),
        ];
        let bindings = rows
            .iter()
            .enumerate()
            .map(|(index, (sink, header, _))| {
                serde_json::json!({
                    "id": format!("key-{index}"), "capabilities": [format!("http-probe.c{index}")],
                    "sink": sink, "header": header,
                    "allowedHosts": ["api.example.test"], "allowedMethods": ["GET"],
                    "allowedPaths": [{"match": "exact", "path": "/v1/search"}]
                })
            })
            .collect::<Vec<_>>();
        let expected = rows
            .iter()
            .enumerate()
            .filter_map(|(index, (_, _, problem))| {
                problem.map(|problem| {
                    format!("drn:secret:search/key binding #{} {problem}", index + 1)
                })
            })
            .collect::<Vec<_>>();
        let directory = tempfile::tempdir().expect("temporary directory");
        let map = directory.path().join("map.yaml");
        write(
            &map,
            &serde_json::to_vec(&serde_json::json!({
                "apiVersion": "dekopon.dev/secret-map/v1alpha1",
                "mapRevision": "test",
                "secrets": [{
                    "drn": "drn:secret:search/key",
                    "source": {"kind": "secureFile", "path": "/run/search-key"},
                    "destinations": ["api.example.test"],
                    "bindings": bindings
                }]
            }))
            .expect("map serializes"),
        )
        .await;

        let checked = super::load_shapes(&map, uid(), None, &mut Vec::new())
            .await
            .map(|_| ());
        let booted = load(&map, uid()).await.map(|_| ());
        for refused in [checked, booted] {
            let Err(SecretMapError::Validation { problems }) = refused else {
                panic!("refused header names must not load: {refused:?}");
            };
            assert_eq!(problems, expected);
        }
    }

    #[tokio::test]
    async fn a_chatgpt_auth_file_cannot_become_another_entrys_secret_material() {
        let directory = tempfile::tempdir().expect("temporary directory");
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))
            .expect("private directory");
        let auth = directory.path().join("auth.json");
        write(&auth, chatgpt_auth_document().as_bytes()).await;
        let map = directory.path().join("map.yaml");
        let chatgpt = format!(
            "  - drn: drn:secret:chatgpt/image\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
            auth.display()
        );
        let projected = format!(
            "  - drn: drn:secret:chatgpt/refresh\n    destinations: [chatgpt.com]\n    source: {{ kind: secureFile, path: {} }}\n    projection: {{ format: json, pointer: /refresh }}\n",
            auth.display()
        );
        let both = format!(
            "{}{}",
            minted_map(&chatgpt),
            minted_map(&projected)
                .split_once("secrets:\n")
                .expect("one entry")
                .1
                .replace("id: minted", "id: projected")
        );
        write(&map, both.as_bytes()).await;
        let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
            panic!("the auth file must stay bootstrap, never material");
        };
        assert!(
            problems
                .iter()
                .any(|problem| problem.contains("is also a backend bootstrap credential")),
            "{problems:?}"
        );
    }

    #[tokio::test]
    async fn chatgpt_credential_load_is_reported_only_at_boot_and_when_a_change_applies() {
        use crate::tests::{ManagedBroker, candidate_or_refusal, write_config, write_owner_only};
        use tracing::instrument::WithSubscriber as _;
        use tracing_subscriber::prelude::*;

        let broker = ManagedBroker::gateway();
        broker.publish_lock('1');
        let directory = broker.directory.path().canonicalize().unwrap();
        let auth = directory.join("auth.json");
        let before = chatgpt_auth_document();
        write_owner_only(&auth, before.as_bytes());
        const ROTATED: &str = "rotated-fixture-refresh-token";
        const BEFORE_EXPIRY: &str = "4102444800000";
        const AFTER_EXPIRY: &str = "4102444800001";
        let rotated = before
            .replace("fixture-refresh-token", ROTATED)
            .replace(BEFORE_EXPIRY, AFTER_EXPIRY);
        let replacement = directory.join("replacement.json");
        write_owner_only(&replacement, rotated.as_bytes());
        let reads = crate::private_read_witness::TrackedRead::new(&auth);
        reads.replace_after_next_read(replacement);

        let mut config: serde_json::Value =
            serde_json::from_slice(&std::fs::read(broker.config()).unwrap()).unwrap();
        config["secretMapPath"] = serde_json::json!("map.yaml");
        config["capabilities"]["cli-probe"]["constraints"]["http"] = serde_json::json!({
            "allowedHosts": ["chatgpt.com"], "allowedMethods": ["POST"], "maxRequests": 1,
            "maxRequestBytes": 1024, "maxResponseBytes": 1024
        });
        write_config(&broker.config(), &config);
        let entry = format!(
            "  - drn: drn:secret:chatgpt/image\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
            auth.display()
        );
        let map = minted_map(&entry).replace("http-probe.fetch", "cli-probe.upper");
        write_owner_only(&directory.join("map.yaml"), map.as_bytes());

        let capture = dekopon_test_support::CaptureLayer::new();
        let loaded = || {
            capture.events_where(
                "dekopon_brokerd",
                &[("event", "broker_chatgpt_credential_loaded")],
            )
        };
        async {
            let (candidate, report) =
                candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
            assert!(report.problems.is_empty(), "{report:?}");
            let owner = crate::Coordination::new(broker.config(), candidate.unwrap());
            let digest = owner.active().digest.clone();
            assert_eq!(loaded().len(), 1);
            assert_eq!(loaded()[0].field("expires_at"), Some(BEFORE_EXPIRY));
            assert_eq!(std::fs::read(&auth).unwrap(), rotated.as_bytes());
            assert_eq!(
                crate::tests::reloaded(&owner).await,
                (digest.clone(), crate::tests::Reload::Applied)
            );
            for _ in 0..10 {
                assert_eq!(
                    crate::tests::reloaded(&owner).await,
                    (digest.clone(), crate::tests::Reload::Unchanged)
                );
            }
        }
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;

        assert_eq!(reads.count(), 12);
        let events = loaded();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].field("expires_at"), Some(AFTER_EXPIRY));
        for event in events {
            assert_eq!(event.field("credential"), Some("drn:secret:chatgpt/image"));
            assert_eq!(event.field("path"), auth.to_str());
        }
        let captured = capture.text();
        let fixture: serde_json::Value = serde_json::from_str(&before).unwrap();
        for secret in [
            "fixture-refresh-token",
            ROTATED,
            fixture["access"].as_str().unwrap(),
        ] {
            assert!(!captured.contains(secret));
        }
    }

    #[tokio::test]
    async fn a_chatgpt_auth_file_cannot_serve_two_entries() {
        let directory = tempfile::tempdir().expect("temporary directory");
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))
            .expect("private directory");
        let auth = directory.path().join("auth.json");
        write(&auth, chatgpt_auth_document().as_bytes()).await;
        let map = directory.path().join("map.yaml");
        let first = format!(
            "  - drn: drn:secret:chatgpt/first\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
            auth.display()
        );
        let second = format!(
            "  - drn: drn:secret:chatgpt/second\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
            auth.display()
        );
        let document = format!(
            "{}{}",
            minted_map(&first),
            minted_map(&second)
                .split_once("secrets:\n")
                .expect("one entry")
                .1
                .replace("id: minted", "id: second")
        );
        write(&map, document.as_bytes()).await;

        let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
            panic!("one authFile must belong to one entry");
        };
        assert!(
            problems.iter().any(|problem| {
                problem
                    == &format!(
                        "secret path {} is used by secret-map entries drn:secret:chatgpt/first, drn:secret:chatgpt/second",
                        auth.display()
                    )
            }),
            "{problems:?}"
        );
    }

    #[tokio::test]
    async fn chatgpt_and_github_app_entries_open_their_locators_and_take_no_projection() {
        let directory = tempfile::tempdir().expect("temporary directory");
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))
            .expect("private directory");
        let auth = directory.path().join("auth.json");
        write(&auth, chatgpt_auth_document().as_bytes()).await;
        let key = directory.path().join("github-app.pem");
        write(
            &key,
            include_bytes!("../tests/fixture/github-app-test-only.pem"),
        )
        .await;
        let map = directory.path().join("map.yaml");
        let chatgpt = format!(
            "  - drn: drn:secret:chatgpt/image\n    destinations: [chatgpt.com]\n    source: {{ kind: chatgptSubscription, authFile: {} }}\n",
            auth.display()
        );
        let github = format!(
            "  - drn: drn:secret:github/app\n    destinations: [chatgpt.com]\n    source: {{ kind: githubApp, appId: 1000001, installationId: 2000002, privateKey: {} }}\n",
            key.display()
        );
        let both = format!(
            "{}{}",
            minted_map(&chatgpt),
            minted_map(&github)
                .split_once("secrets:\n")
                .expect("one entry")
                .1
                .replace("id: minted", "id: minted-app")
        );
        write(&map, both.as_bytes()).await;
        let loaded = super::load_with_bytes(&map, uid())
            .await
            .expect("both minted sources open");
        assert_eq!(loaded.chatgpt.len(), 1);
        assert_eq!(loaded.catalog.drns().count(), 2);

        write(
            &map,
            minted_map(&format!(
                "{chatgpt}    projection: {{ format: json, pointer: /token }}\n"
            ))
            .as_bytes(),
        )
        .await;
        let Err(SecretMapError::Validation { problems }) = load(&map, uid()).await else {
            panic!("a minted source refuses a projection");
        };
        assert!(
            problems
                .iter()
                .any(|problem| problem.contains("mints its own token and takes no projection")),
            "{problems:?}"
        );
    }

    #[test]
    fn crc32c_matches_the_standard_check_vector() {
        assert_eq!(super::crc32c(b"123456789"), 0xe306_9283);
    }

    #[test]
    fn backend_bootstrap_values_cannot_become_resolved_application_material() {
        let error = super::reject_bootstrap_reflection(
            b"prefix-bootstrap-token-suffix".to_vec(),
            &["bootstrap-token"],
        )
        .expect_err("bootstrap reflection refuses");
        assert_eq!(error.category(), "bootstrap-reflected");
    }

    #[test]
    fn strict_document_projection_rejects_duplicate_json_and_yaml_keys() {
        for (format, bytes) in [
            (
                DocumentFormat::Json,
                br#"{"password":"one","password":"two"}"#.as_slice(),
            ),
            (
                DocumentFormat::Yaml,
                b"password: one\npassword: two\n".as_slice(),
            ),
            (
                DocumentFormat::Yaml,
                b"value: &shared one\npassword: *shared\n".as_slice(),
            ),
        ] {
            let error = super::project(
                bytes.to_vec(),
                &Projection {
                    format,
                    pointer: Some("/password".to_owned()),
                    decode_base64: false,
                },
            )
            .expect_err("duplicate keys refuse");
            assert_eq!(error.category(), "malformed");
        }
    }

    #[tokio::test]
    async fn service_account_token_projection_reads_one_atomic_writer_generation_per_resolution() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("tempdir");
        let root = directory.path().join("projection");
        tokio::fs::create_dir(&root).await.expect("root");
        let first = b"eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJmaXh0dXJlLW9uZSJ9.c2lnbmF0dXJl";
        let second = b"eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJmaXh0dXJlLXR3byJ9.c2lnbmF0dXJl";
        for (generation, value) in [("..gen-one", first), ("..gen-two", second)] {
            let path = root.join(generation);
            tokio::fs::create_dir(&path).await.expect("generation");
            tokio::fs::write(path.join("token"), value)
                .await
                .expect("projected value");
        }
        symlink("..gen-one", root.join("..data")).expect("initial data link");
        symlink("..data/token", root.join("token")).expect("key link");
        let replacement = root.join("..data-next");
        let data_link = root.join("..data");
        let source = SecretSource::KubernetesProjection {
            root,
            key: "token".to_owned(),
            declared_origin: super::KubernetesProjectionOrigin::ServiceAccountToken,
            acknowledge_non_secret_source: false,
        };
        let (resolver, client) = resolver();
        assert_eq!(
            resolver
                .resolve_source(&source, &client)
                .await
                .expect("first snapshot"),
            first
        );
        symlink("..gen-two", &replacement).expect("replacement link");
        std::fs::rename(replacement, data_link).expect("atomic swap");
        assert_eq!(
            resolver
                .resolve_source(&source, &client)
                .await
                .expect("second snapshot"),
            second
        );
    }

    #[tokio::test]
    async fn map_and_backend_bootstrap_files_cannot_become_agent_selected_material() {
        let directory = tempfile::tempdir().expect("tempdir");
        let map = directory.path().join("map.yaml");
        let token = directory.path().join("bootstrap-token");
        write(&token, b"bootstrap").await;
        let document = format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:map/value\n    source: {{ kind: secureFile, path: {} }}\n    bindings: []\n  - drn: drn:secret:bootstrap/value\n    source: {{ kind: secureFile, path: {} }}\n    bindings: []\n  - drn: drn:secret:remote/value\n    source:\n      kind: onePasswordConnect\n      endpoint: https://connect.example.test\n      tokenFile: {}\n      vault: vault\n      item: item\n      field: password\n    bindings: []\n",
            map.display(),
            token.display(),
            token.display()
        );
        write(&map, document.as_bytes()).await;
        let error = super::load(&map, uid())
            .await
            .expect_err("collisions refuse");
        let SecretMapError::Validation { problems } = error else {
            panic!("unexpected: {error:?}");
        };
        assert!(
            problems
                .iter()
                .any(|problem| problem.contains("map cannot be used")),
            "{problems:?}"
        );
        assert!(
            problems
                .iter()
                .any(|problem| problem.contains("bootstrap credential")),
            "{problems:?}"
        );
    }

    #[tokio::test]
    async fn projected_map_loads_while_projected_credential_is_refused() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("tempdir");
        let root = directory.path().join(".@live");
        let generation = root.join("..generation");
        tokio::fs::create_dir_all(&generation)
            .await
            .expect("generation");
        let material = directory.path().join("value");
        write(&material, b"fixture").await;
        let map = generation.join("secret-map.yaml");
        write(
            &map,
            format!(
                "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: projected\nsecrets:\n  - drn: drn:secret:file/value\n    destinations: [example.com]\n    source: {{ kind: secureFile, path: {} }}\n    bindings:\n      - id: file\n        capabilities: [http-probe.fetch]\n        sink: httpBearer\n        allowedHosts: [example.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1 }}]\n",
                material.display()
            )
            .as_bytes(),
        )
        .await;
        tokio::fs::set_permissions(&map, std::fs::Permissions::from_mode(0o444))
            .await
            .expect("projection mode");
        write(&generation.join("token"), b"fixture").await;
        symlink("..generation", root.join("..data")).expect("generation link");
        symlink("..data/secret-map.yaml", root.join("secret-map.yaml")).expect("map link");
        symlink("..data/token", root.join("token")).expect("credential link");
        let alias = directory.path().join("secret-map.yaml");
        symlink(".@live/secret-map.yaml", &alias).expect("chart path");

        let owner = uid();
        let loaded = super::load_with_bytes_resolving(&alias, owner, |path, owner| {
            dekopon_core::projection::Projection::verify(path, owner, true)
        })
        .await
        .expect("map loads through the projection");
        assert_eq!(loaded.catalog.drns().count(), 1);
        assert!(matches!(
            super::read_private_file(&root.join("token"), owner, 4096).await,
            Err(super::SourceError::File(
                super::FileHygieneError::NotRegular { .. }
            ))
        ));
    }

    #[tokio::test]
    async fn private_map_rejects_symlinks_and_group_readability() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().expect("tempdir");
        let target = directory.path().join("map.yaml");
        write(
            &target,
            b"apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets: []\n",
        )
        .await;
        let link = directory.path().join("link.yaml");
        symlink(&target, &link).expect("symlink");
        assert!(super::load(&link, uid()).await.is_err());
        tokio::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640))
            .await
            .expect("chmod");
        assert!(super::load(&target, uid()).await.is_err());
    }

    #[tokio::test]
    async fn validation_reports_multiple_conflicts_together() {
        let directory = tempfile::tempdir().expect("tempdir");
        let map = directory.path().join("map.yaml");
        let document = "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: ''\nsecrets:\n  - drn: drn:secret:a/value\n    source: { kind: secureFile, path: relative }\n    bindings: []\n  - drn: drn:secret:a/value\n    source: { kind: secureFile, path: also-relative }\n    bindings: []\n";
        write(&map, document.as_bytes()).await;
        let error = load(&map, uid()).await.expect_err("conflicts refuse");
        let SecretMapError::Validation { problems } = error else {
            panic!("unexpected error: {error:?}");
        };
        assert!(problems.len() >= 4, "{problems:?}");
    }
}
