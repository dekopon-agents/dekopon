//! ```compile_fail
//! use dekopon_capability::{AuthorizedInvocation, ExecutionConstraints, ProposedInvocation};
//!
//! fn fabricate(proposal: ProposedInvocation, constraints: ExecutionConstraints) {
//!     // Ordinary callers cannot use a struct literal to cross the authority boundary.
//!     let _forged = AuthorizedInvocation {
//!         proposal,
//!         provider: todo!(),
//!         receipt: todo!(),
//!         constraints,
//!     };
//! }
//! ```
//! ```compile_fail
//! use dekopon_capability::AuthorizedInvocation;
//! use serde::de::DeserializeOwned;
//!
//! fn require_deserializable<T: DeserializeOwned>() {}
//!
//! fn main() {
//!     require_deserializable::<AuthorizedInvocation>();
//! }
//! ```
//! ```compile_fail
//! use dekopon_capability::AuthorizedInvocation;
//!
//! fn require_clone<T: Clone>() {}
//!
//! fn main() {
//!     require_clone::<AuthorizedInvocation>();
//! }
//! ```

#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]
mod template;

use std::{collections::BTreeSet, fmt, num::NonZeroU8};

use dekopon_core::{
    Actor, CallUsage, CapabilityId, InvocationId, PrincipalId, ProviderFailureDetail, ProviderId,
    SecretDrn, SecretSinkKind, SecretUseProposal, TraceId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub use template::{
    ChatSlot, ChatSlotValues, MAX_TEMPLATE_PATH_BYTES, MAX_TEMPLATE_QUERY_KEY_BYTES, PathSegment,
    PathTemplate, PathTemplateError, QueryTemplate, RequestTemplate,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum EffectKind {
    ReadOnly,
    LocalWrite,
    ExternalWrite,
}

impl fmt::Display for EffectKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match self {
            Self::ReadOnly => "read-only",
            Self::LocalWrite => "local-write",
            Self::ExternalWrite => "external-write",
        };
        formatter.write_str(value)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Permission {
    pub operation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ProposedInvocation {
    pub id: InvocationId,
    pub capability: CapabilityId,
    pub actor: Actor,
    pub trace: TraceId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_use: Option<SecretUseProposal>,
    pub input: Value,
}

impl ProposedInvocation {
    #[must_use]
    pub fn new(
        id: InvocationId,
        capability: CapabilityId,
        actor: Actor,
        trace: TraceId,
        input: Value,
    ) -> Self {
        Self {
            id,
            capability,
            actor,
            trace,
            secret_use: None,
            input,
        }
    }

    #[must_use]
    pub fn with_secret_use(mut self, secret_use: Option<SecretUseProposal>) -> Self {
        self.secret_use = secret_use;
        self
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct HttpConstraints {
    pub allowed_hosts: Vec<String>,
    pub allowed_methods: Vec<String>,
    pub max_requests: u32,
    pub max_request_bytes: u64,
    pub max_response_bytes: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_plaintext_loopback: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub propagate_trace: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub request_templates: Vec<RequestTemplate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_download: Option<SignedDownload>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SignedDownload {
    GithubActionsLogsV1,
}

const fn is_false(value: &bool) -> bool {
    !*value
}

pub const MAX_HTTP_SCOPE_ENTRIES: usize = 64;
pub const MAX_HTTP_HOST_BYTES: usize = 512;
pub const MAX_HTTP_METHOD_BYTES: usize = 64;

impl HttpConstraints {
    pub fn validate(&self) -> Result<(), HttpConstraintsError> {
        if self.allowed_hosts.is_empty() {
            return Err(HttpConstraintsError::NoHosts);
        }
        if self.allowed_methods.is_empty() {
            return Err(HttpConstraintsError::NoMethods);
        }
        if self.allowed_hosts.len() > MAX_HTTP_SCOPE_ENTRIES
            || self.allowed_methods.len() > MAX_HTTP_SCOPE_ENTRIES
        {
            return Err(HttpConstraintsError::TooManyEntries {
                maximum: MAX_HTTP_SCOPE_ENTRIES,
            });
        }
        if let Some(value) = self
            .allowed_hosts
            .iter()
            .find(|value| !is_authority_scope(value))
        {
            return Err(HttpConstraintsError::InvalidHost {
                value: value.clone(),
            });
        }
        if let Some(value) = self
            .allowed_methods
            .iter()
            .find(|value| value.len() > MAX_HTTP_METHOD_BYTES || !is_http_token(value))
        {
            return Err(HttpConstraintsError::InvalidMethod {
                value: value.clone(),
            });
        }
        if self.max_requests == 0 || self.max_request_bytes == 0 || self.max_response_bytes == 0 {
            return Err(HttpConstraintsError::ZeroLimit);
        }
        self.validate_request_templates()
    }

    #[must_use]
    pub fn template_slots(&self) -> BTreeSet<ChatSlot> {
        self.request_templates
            .iter()
            .flat_map(RequestTemplate::slots)
            .collect()
    }

    fn validate_request_templates(&self) -> Result<(), HttpConstraintsError> {
        if self.request_templates.len() > MAX_HTTP_SCOPE_ENTRIES {
            return Err(HttpConstraintsError::TooManyEntries {
                maximum: MAX_HTTP_SCOPE_ENTRIES,
            });
        }
        let unsafe_rules = self
            .request_templates
            .iter()
            .filter(|template| !matches!(template.method.as_str(), "GET" | "HEAD"))
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        if !unsafe_rules.is_empty() {
            return Err(HttpConstraintsError::TemplateMethodNotReadOnly {
                rules: unsafe_rules,
            });
        }
        let mut routes = BTreeSet::new();
        for template in &self.request_templates {
            let rule = template.to_string();
            if !self.allowed_methods.contains(&template.method) {
                return Err(HttpConstraintsError::TemplateMethodNotAllowed { rule });
            }
            if !routes.insert((&template.method, &template.path)) {
                return Err(HttpConstraintsError::DuplicateTemplate { rule });
            }
            let query = &template.query;
            if query.pinned.len() + query.allowed.len() > MAX_HTTP_SCOPE_ENTRIES {
                return Err(HttpConstraintsError::TooManyEntries {
                    maximum: MAX_HTTP_SCOPE_ENTRIES,
                });
            }
            if let Some(key) = query
                .pinned
                .keys()
                .chain(&query.allowed)
                .find(|key| !template::is_query_key(key))
            {
                return Err(HttpConstraintsError::InvalidTemplateQueryKey {
                    rule,
                    key: key.clone(),
                });
            }
            if let Some(key) = query
                .allowed
                .iter()
                .find(|key| query.pinned.contains_key(*key))
            {
                return Err(HttpConstraintsError::TemplateKeyPinnedAndAllowed {
                    rule,
                    key: key.clone(),
                });
            }
        }
        Ok(())
    }
}

fn is_authority_scope(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_HTTP_HOST_BYTES
        && value.trim() == value
        && !value
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
        && !value.contains(['/', '?', '#', '@', '*'])
}

fn is_http_token(value: &str) -> bool {
    !value.is_empty()
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum HttpConstraintsError {
    #[error("HTTP authorization requires at least one allowed host")]
    NoHosts,
    #[error("HTTP authorization requires at least one allowed method")]
    NoMethods,
    #[error("HTTP authorization allows at most {maximum} host or method entries")]
    TooManyEntries { maximum: usize },
    #[error("HTTP allowed host {value:?} is not an exact authority")]
    InvalidHost { value: String },
    #[error("HTTP allowed method {value:?} is not an exact HTTP method token")]
    InvalidMethod { value: String },
    #[error("HTTP authorization limits must be greater than zero")]
    ZeroLimit,
    #[error(
        "HTTP request templates {rules:?} name a method other than GET or HEAD; send templates \
         come with the send capability's body grammar"
    )]
    TemplateMethodNotReadOnly { rules: Vec<String> },
    #[error("HTTP request template {rule:?} names a method allowedMethods does not grant")]
    TemplateMethodNotAllowed { rule: String },
    #[error("HTTP request template {rule:?} appears more than once")]
    DuplicateTemplate { rule: String },
    #[error("HTTP request template {rule:?} has an invalid query key {key:?}")]
    InvalidTemplateQueryKey { rule: String, key: String },
    #[error("HTTP request template {rule:?} both pins and allows query key {key:?}")]
    TemplateKeyPinnedAndAllowed { rule: String, key: String },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "match", rename_all = "camelCase", deny_unknown_fields)]
pub enum HttpPathRule {
    Exact { path: String },
    SegmentPrefix { path: String },
}

impl HttpPathRule {
    pub fn validate(&self) -> Result<(), SecretUseGrantError> {
        let path = self.path();
        if !canonical_secret_path(path) {
            return Err(SecretUseGrantError::InvalidPath {
                path: path.to_owned(),
            });
        }
        match self {
            Self::SegmentPrefix { path } if path != "/" && path.ends_with('/') => {
                Err(SecretUseGrantError::TrailingSlashInSegmentPrefix { path: path.clone() })
            }
            Self::Exact { .. } | Self::SegmentPrefix { .. } => Ok(()),
        }
    }

    #[must_use]
    pub fn path(&self) -> &str {
        match self {
            Self::Exact { path } | Self::SegmentPrefix { path } => path,
        }
    }

    #[must_use]
    pub fn matches(&self, candidate: &str) -> bool {
        match self {
            Self::Exact { path } => candidate == path,
            Self::SegmentPrefix { path } if path == "/" => candidate.starts_with('/'),
            Self::SegmentPrefix { path } => {
                candidate == path
                    || candidate
                        .strip_prefix(path)
                        .is_some_and(|suffix| suffix.starts_with('/'))
            }
        }
    }
}

fn canonical_secret_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= 4096
        && !path.contains(['%', '\\', '?', '#'])
        && !path.contains("//")
        && !path
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
        && path
            .split('/')
            .skip(1)
            .all(|segment| !matches!(segment, "." | ".."))
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SecretUseGrant {
    pub secret: SecretDrn,
    pub sink: SecretSinkKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub basic_username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
    pub allowed_hosts: Vec<String>,
    pub allowed_methods: Vec<String>,
    pub allowed_paths: Vec<HttpPathRule>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_query: bool,
    pub max_injections: u32,
    pub binding_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub map_revision: Option<String>,
}

impl SecretUseGrant {
    pub fn validate(&self) -> Result<(), SecretUseGrantError> {
        if self.allowed_hosts.is_empty()
            || self.allowed_methods.is_empty()
            || self.allowed_paths.is_empty()
        {
            return Err(SecretUseGrantError::EmptyScope);
        }
        if self.max_injections == 0 {
            return Err(SecretUseGrantError::ZeroInjections);
        }
        if self.binding_id.is_empty()
            || self.binding_id.len() > 128
            || !self
                .binding_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        {
            return Err(SecretUseGrantError::InvalidBindingId);
        }
        if self.map_revision.as_ref().is_some_and(|revision| {
            revision.is_empty()
                || revision.len() > 128
                || revision.trim() != revision
                || revision.bytes().any(|byte| byte.is_ascii_control())
        }) {
            return Err(SecretUseGrantError::InvalidMapRevision);
        }
        if self.allowed_hosts.len() > MAX_HTTP_SCOPE_ENTRIES
            || self.allowed_methods.len() > MAX_HTTP_SCOPE_ENTRIES
            || self.allowed_paths.len() > MAX_HTTP_SCOPE_ENTRIES
            || self
                .allowed_hosts
                .iter()
                .any(|value| !is_authority_scope(value))
            || self
                .allowed_methods
                .iter()
                .any(|value| value.len() > MAX_HTTP_METHOD_BYTES || !is_http_token(value))
        {
            return Err(SecretUseGrantError::InvalidScope);
        }
        for path in &self.allowed_paths {
            path.validate()?;
            match (self.sink, path) {
                (SecretSinkKind::VmEgressProfile, HttpPathRule::SegmentPrefix { .. }) => {
                    return Err(SecretUseGrantError::InexactEgressPath);
                }
                (SecretSinkKind::VmEgressProfile, HttpPathRule::Exact { .. })
                | (
                    SecretSinkKind::HttpBearer
                    | SecretSinkKind::HttpBasic
                    | SecretSinkKind::HttpBot
                    | SecretSinkKind::HttpHeader
                    | SecretSinkKind::VmPrecondition,
                    HttpPathRule::Exact { .. } | HttpPathRule::SegmentPrefix { .. },
                ) => {}
            }
        }
        match (self.sink, self.basic_username.as_deref()) {
            (SecretSinkKind::HttpBasic, Some(username))
                if !username.is_empty()
                    && username.len() <= dekopon_core::MAX_SECRET_USERNAME_LENGTH
                    && !username.contains(':')
                    && !username.bytes().any(|byte| byte.is_ascii_control()) => {}
            (
                SecretSinkKind::HttpBearer
                | SecretSinkKind::HttpBot
                | SecretSinkKind::HttpHeader
                | SecretSinkKind::VmPrecondition
                | SecretSinkKind::VmEgressProfile,
                None,
            ) => {}
            _ => return Err(SecretUseGrantError::InvalidUsername),
        }
        match (self.sink, self.header.as_deref()) {
            (SecretSinkKind::HttpHeader, Some(header)) if is_http_token(header) => Ok(()),
            (SecretSinkKind::HttpHeader, Some(_)) => Err(SecretUseGrantError::InvalidHeader),
            (SecretSinkKind::HttpHeader, None) => Err(SecretUseGrantError::MissingHeader),
            (
                SecretSinkKind::HttpBearer
                | SecretSinkKind::HttpBasic
                | SecretSinkKind::HttpBot
                | SecretSinkKind::VmPrecondition
                | SecretSinkKind::VmEgressProfile,
                None,
            ) => Ok(()),
            (
                SecretSinkKind::HttpBearer
                | SecretSinkKind::HttpBasic
                | SecretSinkKind::HttpBot
                | SecretSinkKind::VmPrecondition
                | SecretSinkKind::VmEgressProfile,
                Some(_),
            ) => Err(SecretUseGrantError::UnexpectedHeader),
        }
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum SecretUseGrantError {
    #[error("secret use requires nonempty host, method, and path scopes")]
    EmptyScope,
    #[error("secret use scopes are oversized or structurally invalid")]
    InvalidScope,
    #[error("secret path {path:?} is not canonical")]
    InvalidPath { path: String },
    #[error(
        "segmentPrefix {path:?} ends in a slash. Use {:?} instead.",
        .path.trim_end_matches('/')
    )]
    TrailingSlashInSegmentPrefix { path: String },
    #[error("a vmEgressProfile binding takes only exact paths")]
    InexactEgressPath,
    #[error("secret use maximum injections must be greater than zero")]
    ZeroInjections,
    #[error("secret use binding identifier is invalid")]
    InvalidBindingId,
    #[error("secret use private-map revision is invalid")]
    InvalidMapRevision,
    #[error("secret sink and Basic username do not agree")]
    InvalidUsername,
    #[error("an httpHeader binding needs `header`, the request header that carries the secret")]
    MissingHeader,
    #[error("`header` is not an HTTP header name")]
    InvalidHeader,
    #[error("only an httpHeader binding takes `header`")]
    UnexpectedHeader,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum StorageInterface {
    Jsonl,
    DurableFiles,
    Workspace,
}

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize,
)]
#[serde(rename_all = "camelCase")]
pub enum ConversationLevel {
    #[default]
    Thread,
    Channel,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContinuityPolicy {
    Relaxed,
    #[default]
    Paranoid,
}

impl ContinuityPolicy {
    #[must_use]
    pub fn is_paranoid(&self) -> bool {
        *self == Self::Paranoid
    }
}

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize,
)]
#[serde(rename_all = "kebab-case")]
pub enum StorageIsolation {
    #[default]
    Shared,
    Provider,
}

impl StorageIsolation {
    #[must_use]
    pub fn is_shared(&self) -> bool {
        *self == Self::Shared
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum StorageAccess {
    ReadOnly,
    ReadWrite,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum StorageScope {
    PrivateConversation,
    SharedConversation,
    Agent,
    Space,
    Instance,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum StorageRetention {
    #[default]
    Keep,
    IdleTtl(std::time::Duration),
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum StorageRetentionMode {
    Keep,
    IdleTtl,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct StorageRetentionWire {
    mode: StorageRetentionMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    idle_ttl_ms: Option<std::num::NonZeroU64>,
}

impl Serialize for StorageRetention {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Keep => StorageRetentionWire {
                mode: StorageRetentionMode::Keep,
                idle_ttl_ms: None,
            },
            Self::IdleTtl(duration) => {
                let millis = u64::try_from(duration.as_millis())
                    .ok()
                    .and_then(std::num::NonZeroU64::new)
                    .ok_or_else(|| {
                        serde::ser::Error::custom(
                            "idle TTL must be a positive number of milliseconds fitting in u64",
                        )
                    })?;
                StorageRetentionWire {
                    mode: StorageRetentionMode::IdleTtl,
                    idle_ttl_ms: Some(millis),
                }
            }
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for StorageRetention {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = StorageRetentionWire::deserialize(deserializer)?;
        match (wire.mode, wire.idle_ttl_ms) {
            (StorageRetentionMode::Keep, None) => Ok(Self::Keep),
            (StorageRetentionMode::IdleTtl, Some(millis)) => Ok(Self::IdleTtl(
                std::time::Duration::from_millis(millis.get()),
            )),
            _ => Err(serde::de::Error::custom(
                "idleTtlMs must occur exactly when mode is idle-ttl",
            )),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct StorageConstraints {
    pub interface: StorageInterface,
    pub access: StorageAccess,
    pub scope: StorageScope,
    #[serde(default)]
    pub retention: StorageRetention,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<ProviderId>,
    #[serde(default, skip_serializing_if = "StorageIsolation::is_shared")]
    pub isolation: StorageIsolation,
}

#[cfg(test)]
mod storage_retention_tests {
    use super::{StorageConstraints, StorageRetention, StorageScope};

    #[test]
    fn storage_scope_and_retention_are_strict_and_default_to_keep() {
        let configured = r#"{"interface":"durable-files","access":"read-only","scope":"agent"}"#;
        let parsed: StorageConstraints = serde_json::from_str(configured).expect("scope");
        assert_eq!(parsed.scope, StorageScope::Agent);
        let space: StorageConstraints =
            serde_json::from_str(r#"{"interface":"jsonl","access":"read-only","scope":"space"}"#)
                .expect("space scope");
        assert_eq!(space.scope, StorageScope::Space);
        let instance: StorageConstraints =
            serde_json::from_str(&configured.replace("\"agent\"", "\"instance\""))
                .expect("instance scope");
        assert_eq!(instance.scope, StorageScope::Instance);
        assert_eq!(
            serde_json::to_value(instance.scope).expect("encode scope"),
            "instance"
        );
        assert_eq!(parsed.retention, StorageRetention::Keep);
        let ttl = r#"{"interface":"durable-files","access":"read-only","scope":"shared-conversation","retention":{"mode":"idle-ttl","idleTtlMs":60000}}"#;
        let parsed: StorageConstraints = serde_json::from_str(ttl).expect("idle TTL");
        assert_eq!(
            parsed.retention,
            StorageRetention::IdleTtl(std::time::Duration::from_secs(60))
        );
        assert_eq!(serde_json::to_string(&parsed).expect("encode"), ttl);
        for invalid in [
            r#"{"mode":"idle-ttl","idleTtlMs":0}"#,
            r#"{"mode":"idle-ttl","idleTtlMs":18446744073709551616}"#,
            r#"{"mode":"idle-ttl","idleTtlMs":1,"other":true}"#,
            r#"{"mode":"idle-ttl"}"#,
            r#"{"mode":"keep","idleTtlMs":1}"#,
            r#"{"mode":"later"}"#,
        ] {
            assert!(
                serde_json::from_str::<StorageRetention>(invalid).is_err(),
                "{invalid}"
            );
        }
        for invalid in [
            r#"{"interface":"jsonl","access":"read-only","namespace":"chat"}"#,
            r#"{"interface":"durable-files","access":"read-only","scope":"agent","namespace":"-turso"}"#,
            r#"{"interface":"durable-files","access":"read-only","scope":"agent","path":"turso"}"#,
        ] {
            assert!(
                serde_json::from_str::<StorageConstraints>(invalid).is_err(),
                "{invalid}"
            );
        }
        assert_eq!(parsed.namespace, None);
        let shared = r#"{"interface":"durable-files","access":"read-write","scope":"agent","retention":{"mode":"keep"},"namespace":"turso"}"#;
        let parsed: StorageConstraints = serde_json::from_str(shared).expect("shared namespace");
        assert_eq!(parsed.namespace, Some("turso".parse().expect("provider")));
        assert_eq!(serde_json::to_string(&parsed).expect("encode"), shared);
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AssetConstraints {
    #[serde(default)]
    pub attach: bool,
    #[serde(default)]
    pub remove: bool,
    #[serde(default)]
    pub send: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ExecutionConstraints {
    pub timeout_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpConstraints>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<StorageConstraints>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset: Option<AssetConstraints>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_use: Option<SecretUseGrant>,
}

impl Default for ExecutionConstraints {
    fn default() -> Self {
        Self {
            timeout_ms: 30_000,
            http: None,
            storage: None,
            asset: None,
            secret_use: None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizationReceipt {
    decision_id: String,
    authorized_by: PrincipalId,
    policy_digest: String,
}

impl AuthorizationReceipt {
    #[must_use]
    pub fn decision_id(&self) -> &str {
        &self.decision_id
    }

    #[must_use]
    pub fn authorized_by(&self) -> &PrincipalId {
        &self.authorized_by
    }

    #[must_use]
    pub fn policy_digest(&self) -> &str {
        &self.policy_digest
    }
}

#[derive(Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizedInvocation {
    proposal: ProposedInvocation,
    provider: ProviderId,
    receipt: AuthorizationReceipt,
    constraints: ExecutionConstraints,
}

impl AuthorizedInvocation {
    #[must_use]
    pub fn proposal(&self) -> &ProposedInvocation {
        &self.proposal
    }

    #[must_use]
    pub fn provider(&self) -> &ProviderId {
        &self.provider
    }

    #[must_use]
    pub fn receipt(&self) -> &AuthorizationReceipt {
        &self.receipt
    }

    #[must_use]
    pub fn constraints(&self) -> &ExecutionConstraints {
        &self.constraints
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DecisionReference {
    pub decision_id: String,
    pub authorized_by: PrincipalId,
    #[serde(deserialize_with = "deserialize_policy_digest")]
    pub policy_digest: String,
}

fn valid_policy_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn deserialize_policy_digest<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<String, D::Error> {
    let digest = String::deserialize(deserializer)?;
    if valid_policy_digest(&digest) {
        Ok(digest)
    } else {
        Err(serde::de::Error::custom(
            "policyDigest must be 64 lowercase hexadecimal characters",
        ))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Evidence {
    pub kind: String,
    pub digest: String,
    pub media_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub enum InvocationOutcome {
    Succeeded,
    Denied,
    Failed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct InvocationResult {
    pub invocation: InvocationId,
    pub decision: DecisionReference,
    pub outcome: InvocationOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_status: Option<NonZeroU8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<ProviderFailureDetail>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<Evidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<CallUsage>,
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum AuthorizationError {
    #[error("authorization decision identifier must not be empty")]
    EmptyDecisionId,
    #[error("authorization policy digest must be 64 lowercase hexadecimal characters")]
    InvalidPolicyDigest,
    #[error("authorization timeout must be greater than zero")]
    ZeroTimeout,
    #[error(transparent)]
    InvalidHttp(#[from] HttpConstraintsError),
    #[error("authorization secret-use proposal does not match its effective grant")]
    SecretUseMismatch,
    #[error(transparent)]
    InvalidSecretUse(#[from] SecretUseGrantError),
}

pub mod broker {
    use dekopon_core::{PrincipalId, ProviderId};

    use super::{
        AuthorizationError, AuthorizationReceipt, AuthorizedInvocation, ExecutionConstraints,
        ProposedInvocation,
    };

    #[derive(Debug)]
    pub struct AuthorizationGate {
        _private: (),
    }

    #[allow(
        clippy::new_without_default,
        reason = "authority transitions should require an explicit broker-owned constructor"
    )]
    impl AuthorizationGate {
        #[must_use]
        pub const fn new() -> Self {
            Self { _private: () }
        }

        #[expect(
            clippy::too_many_arguments,
            reason = "reshaped by the unit that next rewrites this"
        )]
        pub fn authorize(
            &self,
            proposal: ProposedInvocation,
            provider: ProviderId,
            decision_id: String,
            authorized_by: PrincipalId,
            policy_digest: String,
            constraints: ExecutionConstraints,
        ) -> Result<AuthorizedInvocation, AuthorizationError> {
            if decision_id.trim().is_empty() {
                return Err(AuthorizationError::EmptyDecisionId);
            }
            if !super::valid_policy_digest(&policy_digest) {
                return Err(AuthorizationError::InvalidPolicyDigest);
            }
            if constraints.timeout_ms == 0 {
                return Err(AuthorizationError::ZeroTimeout);
            }
            if let Some(http) = &constraints.http {
                http.validate()?;
            }
            if let Some(secret) = &constraints.secret_use {
                secret.validate()?;
            }
            let secret_matches = match (&proposal.secret_use, &constraints.secret_use) {
                (None, None) => true,
                (Some(proposal), Some(grant)) => {
                    proposal.secret() == &grant.secret
                        && proposal.sink() == grant.sink
                        && proposal.username() == grant.basic_username.as_deref()
                        && constraints.http.is_some()
                }
                _ => false,
            };
            if !secret_matches {
                return Err(AuthorizationError::SecretUseMismatch);
            }

            Ok(AuthorizedInvocation {
                proposal,
                provider,
                receipt: AuthorizationReceipt {
                    decision_id,
                    authorized_by,
                    policy_digest,
                },
                constraints,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use dekopon_core::{Actor, AgentId, CapabilityId, InvocationId, PrincipalId, TraceId};
    use serde_json::json;

    use super::{
        AuthorizationError, EffectKind, ExecutionConstraints, HttpConstraints,
        HttpConstraintsError, HttpPathRule, MAX_HTTP_SCOPE_ENTRIES, ProposedInvocation,
        SecretUseGrantError, broker,
    };

    fn proposal() -> ProposedInvocation {
        ProposedInvocation::new(
            "invoke-1".parse::<InvocationId>().expect("valid fixture"),
            "github.pull-request.comment"
                .parse::<CapabilityId>()
                .expect("valid fixture"),
            Actor::Agent {
                agent: "reviewer".parse::<AgentId>().expect("valid fixture"),
            },
            "0000000000000000000000000000f1c7"
                .parse::<TraceId>()
                .expect("valid fixture"),
            json!({"body": "Looks good"}),
        )
    }

    #[test]
    fn display_matches_the_serde_rendering_for_every_variant() {
        for effect in [
            EffectKind::ReadOnly,
            EffectKind::LocalWrite,
            EffectKind::ExternalWrite,
        ] {
            assert_eq!(
                serde_json::to_value(effect).expect("effect serializes"),
                json!(effect.to_string()),
            );
        }
    }

    #[test]
    fn broker_gate_performs_explicit_authority_transition() {
        let authorized = broker::AuthorizationGate::new()
            .authorize(
                proposal(),
                "github".parse().expect("valid provider fixture"),
                "decision-1".to_owned(),
                "broker".parse::<PrincipalId>().expect("valid fixture"),
                "a".repeat(64),
                ExecutionConstraints::default(),
            )
            .expect("valid broker decision");

        assert_eq!(authorized.proposal().id.as_str(), "invoke-1");
        assert_eq!(authorized.provider().as_str(), "github");
        assert_eq!(authorized.receipt().decision_id(), "decision-1");
        assert_eq!(authorized.constraints().timeout_ms, 30_000);
    }

    #[test]
    fn broker_gate_rejects_unbounded_execution() {
        let constraints = ExecutionConstraints {
            timeout_ms: 0,
            ..ExecutionConstraints::default()
        };
        let error = broker::AuthorizationGate::new()
            .authorize(
                proposal(),
                "github".parse().expect("valid provider fixture"),
                "decision-1".to_owned(),
                "broker".parse::<PrincipalId>().expect("valid fixture"),
                "a".repeat(64),
                constraints,
            )
            .expect_err("zero timeout must fail");

        assert_eq!(error, AuthorizationError::ZeroTimeout);
    }

    #[test]
    fn broker_gate_rejects_incomplete_http_authority() {
        let valid = HttpConstraints {
            allowed_hosts: vec!["api.example.test".to_owned()],
            allowed_methods: vec!["GET".to_owned()],
            max_requests: 1,
            max_request_bytes: 1024,
            max_response_bytes: 1024,
            allow_plaintext_loopback: false,
            propagate_trace: false,
            request_templates: Vec::new(),
            signed_download: None,
        };
        let cases = [
            (
                HttpConstraints {
                    allowed_hosts: Vec::new(),
                    ..valid.clone()
                },
                HttpConstraintsError::NoHosts,
            ),
            (
                HttpConstraints {
                    allowed_methods: Vec::new(),
                    ..valid.clone()
                },
                HttpConstraintsError::NoMethods,
            ),
            (
                HttpConstraints {
                    max_requests: 0,
                    ..valid.clone()
                },
                HttpConstraintsError::ZeroLimit,
            ),
            (
                HttpConstraints {
                    allowed_hosts: vec![" api.github.com".to_owned()],
                    ..valid.clone()
                },
                HttpConstraintsError::InvalidHost {
                    value: " api.github.com".to_owned(),
                },
            ),
            (
                HttpConstraints {
                    allowed_hosts: vec!["*".to_owned()],
                    ..valid.clone()
                },
                HttpConstraintsError::InvalidHost {
                    value: "*".to_owned(),
                },
            ),
            (
                HttpConstraints {
                    allowed_hosts: vec!["a/b".to_owned()],
                    ..valid.clone()
                },
                HttpConstraintsError::InvalidHost {
                    value: "a/b".to_owned(),
                },
            ),
            (
                HttpConstraints {
                    allowed_hosts: vec![String::new()],
                    ..valid.clone()
                },
                HttpConstraintsError::InvalidHost {
                    value: String::new(),
                },
            ),
            (
                HttpConstraints {
                    allowed_methods: vec!["GET POST".to_owned()],
                    ..valid.clone()
                },
                HttpConstraintsError::InvalidMethod {
                    value: "GET POST".to_owned(),
                },
            ),
            (
                HttpConstraints {
                    allowed_hosts: (0..=MAX_HTTP_SCOPE_ENTRIES)
                        .map(|index| format!("host{index}.example.test"))
                        .collect(),
                    ..valid
                },
                HttpConstraintsError::TooManyEntries {
                    maximum: MAX_HTTP_SCOPE_ENTRIES,
                },
            ),
        ];

        for (http, expected) in cases {
            let error = broker::AuthorizationGate::new()
                .authorize(
                    proposal(),
                    "github".parse().expect("valid provider fixture"),
                    "decision-1".to_owned(),
                    "broker".parse::<PrincipalId>().expect("valid fixture"),
                    "a".repeat(64),
                    ExecutionConstraints {
                        http: Some(http),
                        ..ExecutionConstraints::default()
                    },
                )
                .expect_err("incomplete HTTP authority must fail");
            assert_eq!(error, AuthorizationError::InvalidHttp(expected));
        }
    }

    #[test]
    fn only_non_root_segment_prefixes_forbid_a_trailing_slash() {
        let prefix = |path: &str| HttpPathRule::SegmentPrefix { path: path.into() };
        assert_eq!(
            prefix("/v1/sessions/").validate(),
            Err(SecretUseGrantError::TrailingSlashInSegmentPrefix {
                path: "/v1/sessions/".into(),
            })
        );
        for rule in [
            prefix("/"),
            prefix("/v1/sessions"),
            HttpPathRule::Exact {
                path: "/v1/sessions/".into(),
            },
        ] {
            assert_eq!(rule.validate(), Ok(()), "{rule:?}");
        }
    }

    #[test]
    fn request_templates_must_be_reachable_unique_and_unambiguous() {
        let with = |templates: serde_json::Value| HttpConstraints {
            allowed_hosts: vec!["slack.com".to_owned()],
            allowed_methods: vec!["GET".to_owned()],
            max_requests: 1,
            max_request_bytes: 1,
            max_response_bytes: 1,
            allow_plaintext_loopback: false,
            propagate_trace: false,
            signed_download: None,
            request_templates: serde_json::from_value(templates).expect("template fixtures"),
        };
        let replies = json!({"method": "GET", "path": "/api/conversations.replies",
            "query": {"pinned": {"channel": "conversation.id"}, "allowed": ["limit"]}});
        assert_eq!(with(json!([replies])).validate(), Ok(()));
        assert!(matches!(
            with(json!([{"method": "HEAD", "path": "/api/conversations.replies"}])).validate(),
            Err(HttpConstraintsError::TemplateMethodNotAllowed { .. })
        ));
        let send = HttpConstraints {
            allowed_methods: vec!["GET".to_owned(), "POST".to_owned(), "PUT".to_owned()],
            ..with(json!([
                replies,
                {"method": "POST", "path": "/api/chat.postMessage",
                    "query": {"pinned": {"channel": "conversation.id"}}},
                {"method": "PUT", "path": "/api/chat.update"}
            ]))
        };
        assert_eq!(
            send.validate(),
            Err(HttpConstraintsError::TemplateMethodNotReadOnly {
                rules: vec![
                    "POST /api/chat.postMessage".to_owned(),
                    "PUT /api/chat.update".to_owned()
                ]
            })
        );
        assert!(matches!(
            with(json!([replies, {"method": "GET", "path": "/api/conversations.replies"}]))
                .validate(),
            Err(HttpConstraintsError::DuplicateTemplate { .. })
        ));
        assert!(matches!(
            with(json!([{"method": "GET", "path": "/api",
                "query": {"pinned": {"channel": "conversation.id"}, "allowed": ["channel"]}}]))
            .validate(),
            Err(HttpConstraintsError::TemplateKeyPinnedAndAllowed { .. })
        ));
        assert!(matches!(
            with(json!([{"method": "GET", "path": "/api", "query": {"allowed": [""]}}])).validate(),
            Err(HttpConstraintsError::InvalidTemplateQueryKey { .. })
        ));
    }

    #[test]
    fn broker_gate_accepts_exact_http_authority() {
        let http = HttpConstraints {
            allowed_hosts: vec!["api.example.test".to_owned(), "127.0.0.1:8080".to_owned()],
            allowed_methods: vec![
                "GET".to_owned(),
                "POST".to_owned(),
                "PATCH".to_owned(),
                "DELETE".to_owned(),
            ],
            max_requests: 4,
            max_request_bytes: 65_536,
            max_response_bytes: 1_048_576,
            allow_plaintext_loopback: true,
            propagate_trace: false,
            request_templates: Vec::new(),
            signed_download: None,
        };

        http.validate().expect("an exact grant is enforceable");
    }

    #[test]
    fn policy_digest_is_required_and_has_the_same_shape_on_receipt_and_reference() {
        for invalid in ["", "policy-1", &"A".repeat(64), &"g".repeat(64)] {
            let err = broker::AuthorizationGate::new()
                .authorize(
                    proposal(),
                    "github".parse().unwrap(),
                    "decision-1".into(),
                    "broker".parse().unwrap(),
                    invalid.into(),
                    ExecutionConstraints::default(),
                )
                .expect_err("malformed receipt digest must fail");
            assert!(matches!(err, AuthorizationError::InvalidPolicyDigest));
            let value = json!({"decisionId": "decision-1", "authorizedBy": "broker", "policyDigest": invalid});
            assert!(serde_json::from_value::<super::DecisionReference>(value).is_err());
        }
        let old = json!({"decisionId": "decision-1", "authorizedBy": "broker", "policyRevision": "a".repeat(64)});
        assert!(serde_json::from_value::<super::DecisionReference>(old).is_err());
        let valid = json!({"decisionId": "decision-1", "authorizedBy": "broker", "policyDigest": "a".repeat(64)});
        let reference: super::DecisionReference =
            serde_json::from_value(valid.clone()).expect("new record decodes");
        assert_eq!(serde_json::to_value(reference).unwrap(), valid);
    }

    #[test]
    fn authorized_invocation_serialization_preserves_linkage() {
        let constraints = ExecutionConstraints {
            http: Some(HttpConstraints {
                allowed_hosts: vec!["api.github.com".to_owned()],
                allowed_methods: vec!["POST".to_owned()],
                max_requests: 1,
                max_request_bytes: 65_536,
                max_response_bytes: 1_048_576,
                allow_plaintext_loopback: false,
                propagate_trace: false,
                request_templates: Vec::new(),
                signed_download: None,
            }),
            ..ExecutionConstraints::default()
        };
        let authorized = broker::AuthorizationGate::new()
            .authorize(
                proposal(),
                "github".parse().expect("valid provider fixture"),
                "decision-1".to_owned(),
                "broker".parse::<PrincipalId>().expect("valid fixture"),
                "a".repeat(64),
                constraints,
            )
            .expect("valid broker decision");
        let value = serde_json::to_value(authorized).expect("authorization serializes");

        assert_eq!(
            value,
            json!({
                "proposal": {
                    "id": "invoke-1",
                    "capability": "github.pull-request.comment",
                    "actor": {"type": "agent", "agent": "reviewer"},
                    "trace": "0000000000000000000000000000f1c7",
                    "input": {"body": "Looks good"}
                },
                "provider": "github",
                "receipt": {
                    "decisionId": "decision-1",
                    "authorizedBy": "broker",
                    "policyDigest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                },
                "constraints": {
                    "timeoutMs": 30_000,
                    "http": {
                        "allowedHosts": ["api.github.com"],
                        "allowedMethods": ["POST"],
                        "maxRequests": 1,
                        "maxRequestBytes": 65_536,
                        "maxResponseBytes": 1_048_576
                    }
                }
            })
        );
    }
}
