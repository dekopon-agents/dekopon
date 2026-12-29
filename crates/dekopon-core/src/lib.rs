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
pub mod asset;
pub mod github;
pub mod strict_json;

#[cfg(feature = "native")]
pub mod base64;

mod accept;
mod attribute;
mod backoff;
#[cfg(feature = "cli")]
mod cli_error;
mod diagnostics;
#[cfg(unix)]
pub mod env_file;
mod event;
mod failure;
#[cfg(unix)]
pub mod fragments;
mod http_error;
#[cfg(unix)]
pub mod private_file;
#[cfg(unix)]
pub mod projection;
mod redaction;
#[cfg(all(feature = "cli", feature = "tokio-task"))]
mod runtime_threads;
mod skill;
mod space;
mod subject;
mod task;
mod trace;
#[cfg(unix)]
mod trusted_file;
mod usage;
mod vm;
mod wit_codes;
#[cfg(unix)]
pub mod yaml;

use std::{fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use thiserror::Error;

pub use accept::{ACCEPT_BACKOFF_MS, MAX_ACCEPT_BACKOFF_MS, retryable_accept_error};
pub use attribute::{
    BoundedDisplay, MAX_ATTRIBUTE_BYTES, bounded_attribute, bounded_display, display_with_limit,
};
pub use backoff::Backoff;
#[cfg(feature = "cli")]
pub use cli_error::render_cli_error;
pub use diagnostics::{
    MAX_PROBLEM_BYTES, MAX_RENDERED_PROBLEMS, RemoteText, bounded_problems, cause_chain,
    error_chain,
};
#[doc(hidden)]
pub use event::{EventMessage, is_event_name};
pub use failure::{MAX_FAILURE_CODE_BYTES, MAX_FAILURE_MESSAGE_BYTES, ProviderFailureDetail};
pub use http_error::HttpErrorCode;
pub use redaction::{REDACTION_MARKER, Redacted, redaction_marker, serialize_exposed};
#[cfg(all(feature = "cli", feature = "tokio-task"))]
pub use runtime_threads::{MAX_RUNTIME_THREADS, RuntimeThreads, Workers};
pub use skill::{
    MAX_SKILL_FILE_BYTES, MAX_SKILL_NAME_LENGTH, MAX_SKILL_RESOURCE_BYTES,
    MAX_SKILL_RESOURCE_DEPTH, MAX_SKILL_RESOURCES, MAX_SKILL_TOTAL_BYTES, SKILL_FILE_NAME, SkillId,
    SkillIdError,
};
pub use space::{SpaceBinding, SpaceChannel, SpaceKey, SpaceTransport, SpaceWorkspace};
pub use subject::{
    AttestedSubject, Namespace, PrincipalKind, Subject, SubjectError, SubjectField, SubjectKind,
    SubjectScope,
};
pub use task::{TaskOutcome, install_panic_hook};
pub use trace::{SpanOutcome, TraceId, TraceIdError};
#[cfg(unix)]
pub use trusted_file::{
    AncestorOwners, AncestorPolicy, FileHygieneError, FileTier, check_trusted_ancestors,
    check_trusted_metadata, read_trusted_file, read_trusted_file_with_handle,
};
pub use usage::{CallUsage, Effort};
pub use vm::{VM_SESSION_HEADER, VmSession};

#[cfg(feature = "tls")]
#[must_use]
#[expect(
    deprecated,
    reason = "rustls 0.23 has only one ring provider constructor"
)]
pub fn ring_provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    rustls::crypto::ring::default_provider().into()
}

// The fs provider reads at most this much in one call, so one `fs cat` reaches every spooled byte.
pub const MAX_SPOOLED_OUTPUT_BYTES: u64 = 16 * 1024 * 1024;

pub mod spool;
pub mod tool_output;

// macOS sets CLOEXEC separately after socketpair and recvmsg, so spawning in between can prevent EOF.
#[cfg(all(target_os = "macos", feature = "spawn-lock"))]
#[expect(
    clippy::disallowed_types,
    reason = "dekopon-concurrency depends on core"
)]
pub static SPAWN_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

pub(crate) const MAX_IDENTIFIER_LENGTH: usize = 253;
pub const MAX_SECRET_DRN_LENGTH: usize = 512;
pub const MAX_SECRET_USERNAME_LENGTH: usize = 256;

pub const PROVIDER_COMPONENT_EXTENSION: &str = "wasm";

pub const RESERVED_COMMAND_WORDS: &[&str] = &[
    ".", ":", "[", "[[", "]]", "ask", "awk", "base64", "bash", "bg", "break", "cap", "case", "cat",
    "command", "continue", "cut", "declare", "do", "done", "echo", "elif", "else", "esac", "eval",
    "exec", "exit", "export", "false", "fg", "fi", "for", "function", "grep", "head", "if", "in",
    "jobs", "jq", "kill", "local", "nl", "printf", "progress", "read", "return", "sed", "select",
    "set", "sh", "shift", "sleep", "sort", "source", "tail", "test", "then", "tr", "trap", "true",
    "type", "uniq", "unset", "until", "wait", "wake", "wc", "while", "xargs",
];

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum IdentifierError {
    #[error("{kind} identifier must not be empty")]
    Empty { kind: &'static str },
    #[error("{kind} identifier is {length} bytes; the maximum is {maximum}")]
    TooLong {
        kind: &'static str,
        length: usize,
        maximum: usize,
    },
    #[error(
        "{kind} identifier must start with a lowercase ASCII letter or digit, found {character:?}"
    )]
    InvalidStart { kind: &'static str, character: char },
    #[error(
        "{kind} identifier must end with a lowercase ASCII letter or digit, found {character:?}"
    )]
    InvalidEnd { kind: &'static str, character: char },
    #[error(
        "{kind} identifier contains invalid character {character:?} at byte {index}; use lowercase ASCII letters, digits, '.', '-', or '_'"
    )]
    InvalidCharacter {
        kind: &'static str,
        index: usize,
        character: char,
    },
    #[error("{kind} identifier contains adjacent separators at byte {index}")]
    AdjacentSeparators { kind: &'static str, index: usize },
}

#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(DIGITS[(byte >> 4) as usize]));
        output.push(char::from(DIGITS[(byte & 0x0f) as usize]));
    }
    output
}

fn is_edge_character(character: char) -> bool {
    character.is_ascii_lowercase() || character.is_ascii_digit()
}

fn is_separator(character: char) -> bool {
    matches!(character, '.' | '-' | '_')
}

fn validate_identifier(value: &str, kind: &'static str) -> Result<(), IdentifierError> {
    if value.is_empty() {
        return Err(IdentifierError::Empty { kind });
    }
    if value.len() > MAX_IDENTIFIER_LENGTH {
        return Err(IdentifierError::TooLong {
            kind,
            length: value.len(),
            maximum: MAX_IDENTIFIER_LENGTH,
        });
    }

    let mut characters = value.char_indices();
    let (_, first) = characters.next().ok_or(IdentifierError::Empty { kind })?;
    if !is_edge_character(first) {
        return Err(IdentifierError::InvalidStart {
            kind,
            character: first,
        });
    }

    let mut previous_was_separator = false;
    for (index, character) in value.char_indices() {
        if !is_edge_character(character) && !is_separator(character) {
            return Err(IdentifierError::InvalidCharacter {
                kind,
                index,
                character,
            });
        }
        if is_separator(character) && previous_was_separator {
            return Err(IdentifierError::AdjacentSeparators { kind, index });
        }
        previous_was_separator = is_separator(character);
    }

    let last = value
        .chars()
        .next_back()
        .ok_or(IdentifierError::Empty { kind })?;
    if !is_edge_character(last) {
        return Err(IdentifierError::InvalidEnd {
            kind,
            character: last,
        });
    }

    Ok(())
}

macro_rules! identifier {
    ($name:ident, $label:literal, $docs:literal) => {
        #[doc = $docs]
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.0)
            }
        }

        impl FromStr for $name {
            type Err = IdentifierError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                validate_identifier(value, $label)?;
                Ok(Self(value.to_owned()))
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdentifierError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                validate_identifier(&value, $label)?;
                Ok(Self(value))
            }
        }

        impl TryFrom<&str> for $name {
            type Error = IdentifierError;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                value.parse()
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                Self::try_from(String::deserialize(deserializer)?).map_err(D::Error::custom)
            }
        }
    };
}

identifier!(AgentId, "agent", "A validated agent resource identifier.");
identifier!(
    CapabilityId,
    "capability",
    "A validated capability resource identifier."
);
identifier!(
    ProviderId,
    "provider",
    "A validated capability-provider identifier."
);
identifier!(TaskId, "task", "A validated task identifier.");
identifier!(
    InvocationId,
    "invocation",
    "A validated capability invocation identifier."
);
identifier!(
    TransportId,
    "transport",
    "A validated owner-configured chat transport identifier."
);
identifier!(
    PrincipalId,
    "principal",
    "A validated authenticated principal identifier."
);
identifier!(ToolSetName, "tool set", "A named set of tools.");
identifier!(RoomName, "room", "A named conversation.");
identifier!(GroupId, "group", "A validated principal group identifier.");
identifier!(MemoryName, "memory", "A validated memory name.");

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct SecretDrn(String);

impl SecretDrn {
    pub fn parse_entry(mut value: String) -> Result<Self, SecretDrnError> {
        value.make_ascii_lowercase();
        validate_secret_drn(value.strip_suffix("/*").unwrap_or(&value), value.len())?;
        Ok(Self(value))
    }

    #[must_use]
    pub fn family_prefix(&self) -> Option<&str> {
        self.0.strip_suffix("/*")
    }

    #[must_use]
    pub fn role<'a>(&self, requested: &'a Self) -> Option<&'a str> {
        requested
            .as_str()
            .strip_prefix(self.family_prefix()?)?
            .strip_prefix('/')
    }

    pub fn parents(&self) -> impl Iterator<Item = Self> + '_ {
        self.0
            .match_indices('/')
            .map(|(end, _)| Self(self.0[..end].to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SecretDrn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for SecretDrn {
    type Err = SecretDrnError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::try_from(value.to_owned())
    }
}

impl TryFrom<String> for SecretDrn {
    type Error = SecretDrnError;

    fn try_from(mut value: String) -> Result<Self, Self::Error> {
        value.make_ascii_lowercase();
        validate_secret_drn(&value, value.len())?;
        Ok(Self(value))
    }
}

impl<'de> Deserialize<'de> for SecretDrn {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::try_from(String::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

fn validate_secret_drn(concrete: &str, length: usize) -> Result<(), SecretDrnError> {
    if length > MAX_SECRET_DRN_LENGTH {
        return Err(SecretDrnError::TooLong {
            length,
            maximum: MAX_SECRET_DRN_LENGTH,
        });
    }
    let path = concrete
        .strip_prefix("drn:secret:")
        .ok_or(SecretDrnError::Malformed)?;
    if path
        .split('/')
        .any(|segment| !valid_drn_component(segment) || matches!(segment, "." | ".."))
    {
        return Err(SecretDrnError::Malformed);
    }
    Ok(())
}

fn valid_drn_component(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_IDENTIFIER_LENGTH
        && value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && value
            .bytes()
            .next_back()
            .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum SecretDrnError {
    #[error("secret DRN must be `drn:secret:<path>`")]
    Malformed,
    #[error("secret DRN is {length} bytes; maximum is {maximum}")]
    TooLong { length: usize, maximum: usize },
}

#[derive(Clone, Eq, PartialEq)]
pub struct SecretBytes(Vec<u8>);

impl SecretBytes {
    #[must_use]
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn expose(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for SecretBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum SecretSinkKind {
    HttpBearer,
    HttpBasic,
    HttpBot,
    HttpHeader,
    AwsSigV4,
    VmPrecondition,
    VmEgressProfile,
    #[serde(rename = "none")]
    Nothing,
}

impl fmt::Display for SecretSinkKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::HttpBearer => "httpBearer",
            Self::HttpBasic => "httpBasic",
            Self::HttpBot => "httpBot",
            Self::HttpHeader => "httpHeader",
            Self::AwsSigV4 => "awsSigV4",
            Self::VmPrecondition => "vmPrecondition",
            Self::VmEgressProfile => "vmEgressProfile",
            Self::Nothing => "none",
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(from = "SentSecretUse", tag = "kind", rename_all = "camelCase")]
pub enum SecretUseProposal {
    HttpBearer {
        secret: SecretDrn,
    },
    HttpBasic {
        secret: SecretDrn,
        username: String,
    },
    HttpBot {
        secret: SecretDrn,
    },
    HttpHeader {
        secret: SecretDrn,
    },
    AwsSigV4 {
        secret: SecretDrn,
        service: String,
        region: String,
    },
    VmPreconditions {
        secret: SecretDrn,
        preconditions: Vec<VmPrecondition>,
    },
    #[serde(rename = "vmPreconditions")]
    VmPreconditionsWithDefault {
        preconditions: Vec<VmPrecondition>,
    },
}

// Serde picks a variant by `kind` alone, and both VM variants are sent as `vmPreconditions`.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum SentSecretUse {
    HttpBearer {
        secret: SecretDrn,
    },
    HttpBasic {
        secret: SecretDrn,
        #[serde(deserialize_with = "deserialize_secret_username")]
        username: String,
    },
    HttpBot {
        secret: SecretDrn,
    },
    HttpHeader {
        secret: SecretDrn,
    },
    AwsSigV4 {
        secret: SecretDrn,
        service: String,
        region: String,
    },
    VmPreconditions {
        secret: Option<SecretDrn>,
        preconditions: Vec<VmPrecondition>,
    },
}

impl From<SentSecretUse> for SecretUseProposal {
    fn from(sent: SentSecretUse) -> Self {
        match sent {
            SentSecretUse::HttpBearer { secret } => Self::HttpBearer { secret },
            SentSecretUse::HttpBasic { secret, username } => Self::HttpBasic { secret, username },
            SentSecretUse::HttpBot { secret } => Self::HttpBot { secret },
            SentSecretUse::HttpHeader { secret } => Self::HttpHeader { secret },
            SentSecretUse::AwsSigV4 {
                secret,
                service,
                region,
            } => Self::AwsSigV4 {
                secret,
                service,
                region,
            },
            SentSecretUse::VmPreconditions {
                secret: Some(secret),
                preconditions,
            } => Self::VmPreconditions {
                secret,
                preconditions,
            },
            SentSecretUse::VmPreconditions {
                secret: None,
                preconditions,
            } => Self::VmPreconditionsWithDefault { preconditions },
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VmPrecondition {
    pub name: String,
    pub secret: SecretDrn,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site: Option<String>,
}

impl SecretUseProposal {
    #[must_use]
    pub const fn secret(&self) -> Option<&SecretDrn> {
        match self {
            Self::HttpBearer { secret }
            | Self::HttpBasic { secret, .. }
            | Self::HttpBot { secret }
            | Self::HttpHeader { secret }
            | Self::AwsSigV4 { secret, .. }
            | Self::VmPreconditions { secret, .. } => Some(secret),
            Self::VmPreconditionsWithDefault { .. } => None,
        }
    }

    pub fn named(self) -> Result<SecretUse, Vec<VmPrecondition>> {
        let (secret, form) = match self {
            Self::HttpBearer { secret } => (secret, SecretUseForm::HttpBearer),
            Self::HttpBasic { secret, username } => (secret, SecretUseForm::HttpBasic { username }),
            Self::HttpBot { secret } => (secret, SecretUseForm::HttpBot),
            Self::HttpHeader { secret } => (secret, SecretUseForm::HttpHeader),
            Self::AwsSigV4 {
                secret,
                service,
                region,
            } => (secret, SecretUseForm::AwsSigV4 { service, region }),
            Self::VmPreconditions {
                secret,
                preconditions,
            } => (secret, SecretUseForm::VmPreconditions { preconditions }),
            Self::VmPreconditionsWithDefault { preconditions } => return Err(preconditions),
        };
        Ok(SecretUse { secret, form })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct SecretUse {
    pub secret: SecretDrn,
    #[serde(flatten)]
    pub form: SecretUseForm,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SecretUseForm {
    HttpBearer,
    HttpBasic { username: String },
    HttpBot,
    HttpHeader,
    AwsSigV4 { service: String, region: String },
    VmPreconditions { preconditions: Vec<VmPrecondition> },
}

impl SecretUse {
    #[must_use]
    pub const fn sink(&self) -> SecretSinkKind {
        match self.form {
            SecretUseForm::HttpBearer | SecretUseForm::VmPreconditions { .. } => {
                SecretSinkKind::HttpBearer
            }
            SecretUseForm::HttpBasic { .. } => SecretSinkKind::HttpBasic,
            SecretUseForm::HttpBot => SecretSinkKind::HttpBot,
            SecretUseForm::HttpHeader => SecretSinkKind::HttpHeader,
            SecretUseForm::AwsSigV4 { .. } => SecretSinkKind::AwsSigV4,
        }
    }

    #[must_use]
    pub fn username(&self) -> Option<&str> {
        match &self.form {
            SecretUseForm::HttpBasic { username } => Some(username),
            SecretUseForm::HttpBearer
            | SecretUseForm::HttpBot
            | SecretUseForm::HttpHeader
            | SecretUseForm::AwsSigV4 { .. }
            | SecretUseForm::VmPreconditions { .. } => None,
        }
    }
}

fn deserialize_secret_username<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let username = String::deserialize(deserializer)?;
    if username.is_empty()
        || username.len() > MAX_SECRET_USERNAME_LENGTH
        || username.contains(':')
        || username
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == 0x7f)
    {
        return Err(D::Error::custom(
            "HTTP Basic username must be nonempty, bounded, colon-free, and contain no controls",
        ));
    }
    Ok(username)
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
pub enum Actor {
    Human { principal: PrincipalId },
    Agent { agent: AgentId },
    Service { principal: PrincipalId },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "PascalCase")]
pub enum RiskLevel {
    Low,
    Medium,
    High,
    Critical,
}

impl fmt::Display for RiskLevel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "PascalCase")]
pub enum AgentStatus {
    Disabled,
    Pending,
    Ready,
    Error,
}

impl fmt::Display for AgentStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AgentId, IdentifierError, RiskLevel, SecretDrn, SecretSinkKind, SecretUseProposal,
    };

    #[test]
    fn accepts_portable_identifiers() {
        for value in ["reviewer", "github.pull-request.read", "agent_2"] {
            let parsed = value.parse::<AgentId>();
            assert!(parsed.is_ok(), "{value} should be valid: {parsed:?}");
        }
    }

    #[test]
    fn rejects_invalid_identifiers_with_context() {
        assert!(matches!(
            "Reviewer".parse::<AgentId>(),
            Err(IdentifierError::InvalidStart { .. })
        ));
        assert!(matches!(
            "github..read".parse::<AgentId>(),
            Err(IdentifierError::AdjacentSeparators { .. })
        ));
        assert!(matches!(
            "reviewer/one".parse::<AgentId>(),
            Err(IdentifierError::InvalidCharacter { index: 8, .. })
        ));
        assert!(matches!(
            "reviewer-".parse::<AgentId>(),
            Err(IdentifierError::InvalidEnd { .. })
        ));
    }

    #[test]
    fn deserialization_cannot_bypass_validation() {
        let error = serde_json::from_str::<AgentId>(r#""not valid""#)
            .expect_err("whitespace must be rejected");
        assert!(error.to_string().contains("invalid character"));
    }

    #[test]
    fn display_is_stable() {
        assert_eq!(RiskLevel::High.to_string(), "High");
    }

    #[test]
    fn secret_drns_fold_to_one_lowercase_spelling() {
        let parsed = "DRN:Secret:Payments/Blah-API-basic"
            .parse::<SecretDrn>()
            .expect("mixed case folds");
        assert_eq!(parsed.as_str(), "drn:secret:payments/blah-api-basic");
        let round_trip = serde_json::from_str::<SecretDrn>(
            &serde_json::to_string(&parsed).expect("serialize DRN"),
        )
        .expect("deserialize DRN");
        assert_eq!(round_trip, parsed);
    }

    #[test]
    fn secret_drns_reject_physical_ambiguous_or_legacy_spellings() {
        for value in [
            "drn:secret:",
            "drn:secret:a//b",
            "drn:secret:a/../b",
            "drn:secret:a/./b",
            "drn:secret:a%2fb",
            "drn:secret:a?version=2",
            "drn:secret:a:b",
            "drn:secret:-a",
            "drn:com.xrl:secret:prod:name",
            "drn:slack:user:t1:u1",
        ] {
            assert!(value.parse::<SecretDrn>().is_err(), "accepted {value}");
        }
    }

    #[test]
    fn a_vm_login_carries_a_site_only_when_one_is_named() {
        for proposal in [
            r#"{"kind":"vmPreconditions","secret":"drn:secret:vm/runner","preconditions":[{"name":"site","secret":"drn:secret:site/buyer"}]}"#,
            r#"{"kind":"vmPreconditions","secret":"drn:secret:vm/runner","preconditions":[{"name":"site","secret":"drn:secret:site/buyer","site":"https://pr-1.site.example"}]}"#,
        ] {
            let decoded = serde_json::from_str::<SecretUseProposal>(proposal).expect("proposal");
            assert_eq!(
                serde_json::to_string(&decoded).expect("proposal JSON"),
                proposal
            );
        }
    }

    #[test]
    fn typed_secret_use_rejects_basic_username_confusion() {
        let valid = serde_json::from_str::<SecretUseProposal>(
            r#"{"kind":"httpBasic","secret":"drn:secret:api/basic","username":"user-a"}"#,
        )
        .expect("valid Basic proposal")
        .named()
        .expect("a named secret");
        assert_eq!(valid.sink(), SecretSinkKind::HttpBasic);
        assert_eq!(valid.username(), Some("user-a"));

        for username in ["", "user:password", "line\nbreak"] {
            let document = format!(
                r#"{{"kind":"httpBasic","secret":"drn:secret:api/basic","username":{}}}"#,
                serde_json::to_string(username).expect("username JSON")
            );
            assert!(
                serde_json::from_str::<SecretUseProposal>(&document).is_err(),
                "accepted {username:?}"
            );
        }
    }

    #[test]
    fn only_vm_preconditions_may_leave_the_secret_out() {
        let preconditions =
            serde_json::json!([{ "name": "site", "secret": "drn:secret:farm/site" }]);
        for (sent, secret) in [
            (
                serde_json::json!({ "kind": "vmPreconditions", "preconditions": preconditions }),
                None,
            ),
            (
                serde_json::json!({
                    "kind": "vmPreconditions",
                    "secret": "drn:secret:farm/runner",
                    "preconditions": preconditions,
                }),
                Some("drn:secret:farm/runner"),
            ),
        ] {
            let proposal = serde_json::from_value::<SecretUseProposal>(sent.clone())
                .expect("preconditions with or without the runner's secret");
            assert_eq!(proposal.secret().map(SecretDrn::as_str), secret);
            assert_eq!(serde_json::to_value(&proposal).expect("JSON"), sent);
        }

        for malformed in [
            serde_json::json!({ "kind": "httpBearer" }),
            serde_json::json!({ "kind": "httpBasic", "username": "user-a" }),
            serde_json::json!({ "kind": "httpBot" }),
            serde_json::json!({ "kind": "httpHeader" }),
            serde_json::json!({ "kind": "awsSigV4", "service":"s3", "region":"us-east-1" }),
            serde_json::json!({ "kind": "vmPreconditions" }),
        ] {
            assert!(
                serde_json::from_value::<SecretUseProposal>(malformed.clone()).is_err(),
                "accepted {malformed}"
            );
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum CommandWordConflictKind {
    Reserved,
    Duplicate,
    Repeated,
}

impl CommandWordConflictKind {
    #[must_use]
    pub const fn explanation(self) -> &'static str {
        match self {
            Self::Reserved => "is reserved by the sandboxed shell and could never dispatch",
            Self::Duplicate => "is claimed by more than one provider",
            Self::Repeated => "is declared more than once by the same provider",
        }
    }

    #[must_use]
    pub const fn remedy(self) -> &'static str {
        match self {
            Self::Duplicate => {
                "rename one command word or alias, or drop a provider from the search path"
            }
            Self::Reserved => "rename the command word or alias; this name is reserved",
            Self::Repeated => {
                "remove the repeated entry from that provider's command words and aliases"
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommandWordConflict {
    pub word: String,
    pub claimants: Vec<String>,
    pub kind: CommandWordConflictKind,
}

#[must_use]
pub fn command_word_conflicts(declared: &[(String, Vec<String>)]) -> Vec<CommandWordConflict> {
    use std::collections::BTreeMap;

    let mut claimants: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for (provider, words) in declared {
        for word in words {
            claimants
                .entry(word.as_str())
                .or_default()
                .push(provider.clone());
        }
    }

    let mut conflicts = Vec::new();
    for (word, providers) in claimants {
        let mut distinct = Vec::with_capacity(providers.len());
        for provider in &providers {
            if !distinct.contains(provider) {
                distinct.push(provider.clone());
            }
        }
        let kind = if RESERVED_COMMAND_WORDS.contains(&word) {
            CommandWordConflictKind::Reserved
        } else if distinct.len() > 1 {
            CommandWordConflictKind::Duplicate
        } else if distinct.len() < providers.len() {
            CommandWordConflictKind::Repeated
        } else {
            continue;
        };
        conflicts.push(CommandWordConflict {
            word: word.to_owned(),
            claimants: distinct,
            kind,
        });
    }
    conflicts
}

#[cfg(test)]
mod command_word_tests {
    use super::{CommandWordConflictKind, RESERVED_COMMAND_WORDS, command_word_conflicts};

    fn declared(entries: &[(&str, &[&str])]) -> Vec<(String, Vec<String>)> {
        entries
            .iter()
            .map(|(provider, words)| {
                (
                    (*provider).to_owned(),
                    words.iter().map(|word| (*word).to_owned()).collect(),
                )
            })
            .collect()
    }

    #[test]
    fn a_word_no_one_else_claims_is_no_conflict() {
        assert!(
            command_word_conflicts(&declared(&[("fly", &["fly"]), ("k8s", &["kubectl"])]))
                .is_empty()
        );
    }

    #[test]
    fn a_provider_may_claim_gh_now_that_no_builtin_owns_it() {
        assert!(command_word_conflicts(&declared(&[("gh", &["gh"])])).is_empty());
    }

    #[test]
    fn each_class_of_conflict_is_recognized() {
        for (word, kind) in [
            ("jq", CommandWordConflictKind::Reserved),
            ("eval", CommandWordConflictKind::Reserved),
            ("break", CommandWordConflictKind::Reserved),
        ] {
            let conflicts = command_word_conflicts(&declared(&[("some-provider", &[word])]));
            assert_eq!(conflicts.len(), 1, "{word}: {conflicts:?}");
            assert_eq!(conflicts[0].kind, kind, "{word}");
            assert_eq!(conflicts[0].word, word);
        }
    }

    #[test]
    fn one_provider_repeating_a_word_is_not_reported_as_two_providers() {
        let conflicts = command_word_conflicts(&declared(&[("fly", &["deploy", "deploy"])]));

        assert_eq!(conflicts.len(), 1, "{conflicts:?}");
        assert_eq!(conflicts[0].kind, CommandWordConflictKind::Repeated);
        assert_eq!(conflicts[0].claimants, ["fly"]);
        assert!(
            conflicts[0]
                .kind
                .explanation()
                .contains("more than once by the same provider"),
            "{}",
            conflicts[0].kind.explanation()
        );

        let conflicts = command_word_conflicts(&declared(&[
            ("fly", &["deploy", "deploy"]),
            ("k8s", &["deploy"]),
        ]));
        assert_eq!(conflicts.len(), 1, "{conflicts:?}");
        assert_eq!(conflicts[0].kind, CommandWordConflictKind::Duplicate);
        assert_eq!(conflicts[0].claimants, ["fly", "k8s"]);
    }

    #[test]
    fn a_word_containing_a_separator_follows_the_ordinary_rules() {
        assert!(
            command_word_conflicts(&declared(&[(
                "some-provider",
                &["gh.pr", "wiki-page", "wikipedia_page"]
            )]))
            .is_empty()
        );

        let conflicts =
            command_word_conflicts(&declared(&[("fly", &["gh.pr"]), ("k8s", &["gh.pr"])]));
        assert_eq!(conflicts.len(), 1, "{conflicts:?}");
        assert_eq!(conflicts[0].kind, CommandWordConflictKind::Duplicate);
        assert_eq!(conflicts[0].claimants, ["fly", "k8s"]);
    }

    #[test]
    fn two_providers_claiming_one_word_names_both() {
        let conflicts =
            command_word_conflicts(&declared(&[("fly", &["deploy"]), ("k8s", &["deploy"])]));
        assert_eq!(conflicts.len(), 1, "{conflicts:?}");
        assert_eq!(conflicts[0].kind, CommandWordConflictKind::Duplicate);
        assert_eq!(conflicts[0].claimants, ["fly", "k8s"]);
    }

    #[test]
    fn conflicts_of_several_classes_are_all_reported_at_once() {
        let conflicts = command_word_conflicts(&declared(&[
            ("fly", &["deploy", "jq"]),
            ("k8s", &["deploy", "gh.pr"]),
            ("danger", &["eval"]),
        ]));

        let mut found = conflicts
            .iter()
            .map(|conflict| (conflict.word.as_str(), conflict.kind))
            .collect::<Vec<_>>();
        found.sort();
        assert_eq!(
            found,
            [
                ("deploy", CommandWordConflictKind::Duplicate),
                ("eval", CommandWordConflictKind::Reserved),
                ("jq", CommandWordConflictKind::Reserved),
            ]
        );
    }

    #[test]
    fn a_reserved_word_is_reported_as_reserved_even_when_contested() {
        let conflicts = command_word_conflicts(&declared(&[("one", &["jq"]), ("two", &["jq"])]));
        assert_eq!(conflicts.len(), 1);
        assert_eq!(conflicts[0].kind, CommandWordConflictKind::Reserved);
        assert_eq!(conflicts[0].claimants, ["one", "two"]);
    }

    #[test]
    fn the_reserved_list_is_sorted_and_free_of_duplicates() {
        let mut sorted = RESERVED_COMMAND_WORDS.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(
            sorted, RESERVED_COMMAND_WORDS,
            "keep this list sorted and unique"
        );
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct AssetNumber(std::num::NonZeroU64);

impl AssetNumber {
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    pub fn parse(text: &str) -> Option<Self> {
        let digits = text.strip_prefix("chat-asset:")?;
        if digits.starts_with('0') || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        digits.parse().ok().map(Self)
    }
}

impl TryFrom<u64> for AssetNumber {
    type Error = std::num::TryFromIntError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        std::num::NonZeroU64::try_from(value).map(Self)
    }
}

impl From<AssetNumber> for u64 {
    fn from(value: AssetNumber) -> Self {
        value.get()
    }
}

impl fmt::Display for AssetNumber {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "chat-asset:{}", self.0)
    }
}

#[cfg(test)]
mod space_key_tests {
    use super::*;

    #[test]
    fn space_keys_separate_delimiters_optional_workspaces_and_agents() {
        let key = |agent: &str, workspace: Option<&str>, channel: &str| SpaceKey {
            agent: agent.parse().expect("agent"),
            transport: "team-slack".to_owned().into(),
            workspace: workspace.map(|value| value.to_owned().into()),
            channel: channel.to_owned().into(),
        };
        assert_ne!(
            key("reviewer", Some("a:b"), "c").encode(),
            key("reviewer", Some("a"), "b:c").encode()
        );
        assert_ne!(
            key("reviewer", None, "c").encode(),
            key("reviewer", Some(""), "c").encode()
        );
        assert_ne!(
            key("reviewer", None, "c").encode(),
            key("helper", None, "c").encode()
        );
    }
}
