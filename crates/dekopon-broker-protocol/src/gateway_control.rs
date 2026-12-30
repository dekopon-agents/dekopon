use std::{sync::Arc, time::Duration};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_core::{
    AgentId, InvocationId, PrincipalId, ProviderId, Redacted, Subject, TransportId,
};
#[cfg(feature = "jwks")]
use ring::signature::{RSA_PKCS1_2048_8192_SHA256, RsaPublicKeyComponents};
use ring::{
    digest,
    rand::{SecureRandom as _, SystemRandom},
    signature::{RSA_PKCS1_SHA256, RsaKeyPair},
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::time::Instant;

use crate::{ChatTransportKind, Conversation};

#[cfg(feature = "jwks")]
pub mod jwks;

pub const INSPECT_PATH: &str = "/v1/agent";
pub const SETTINGS_PATH: &str = "/v1/settings";
pub const SETTINGS_READ_OPERATION: &str = "settings.read";
pub const SETTINGS_PATCH_OPERATION: &str = "settings.patch";
pub const MAX_SETTINGS_BODY_BYTES: usize = 4096;
pub const SUBAGENTS_PATH: &str = "/v1/subagents";
pub const LOGS_PATH: &str = "/v1/subagent-logs";
pub const LOGS_OPERATION: &str = "agent.logs";
pub const LOGS_CAPABILITY: &str = "gateway-control.agent.logs";
pub const MESSAGE_PATH: &str = "/v1/arrivals/message";
pub const MESSAGE_OPERATION: &str = "agent.message";
pub const MESSAGE_CAPABILITY: &str = "gateway-control.agent.message";
pub const MAIL_PATH: &str = "/v1/mail";
pub const MAIL_LIST_OPERATION: &str = "mail.list";
pub const MAIL_READ_PATH: &str = "/v1/mail/read";
pub const MAIL_READ_OPERATION: &str = "mail.read";
pub const MAIL_SEND_PATH: &str = "/v1/mail/send";
pub const MAIL_SEND_OPERATION: &str = "mail.send";
pub const MAIL_SEND_ACROSS_PATH: &str = "/v1/mail/send-across";
pub const MAIL_SEND_ACROSS_OPERATION: &str = "mail.send-across";
pub const MAIL_WHO_PATH: &str = "/v1/mail/who";
pub const MAIL_WHO_OPERATION: &str = "mail.who";
pub const MODELS_CAPABILITY: &str = "gateway-control.agent.models";
pub const MODELS_OPERATION: &str = "agent.models";
pub const SPAWN_OPERATION: &str = "agent.spawn";
pub const SPAWN_CAPABILITY: &str = "gateway-control.agent.spawn";
pub const SUBAGENT_MAX_REQUEST_BYTES: usize = 1024 * 1024;
pub const ASSERTION_LIFETIME_SECONDS: u64 = 15;

pub fn model_advice(granted: impl FnOnce(&str) -> bool) -> &'static str {
    if granted(MODELS_CAPABILITY) {
        "run `dekopon agent models` to see what you can use"
    } else {
        "Do the work yourself or ask for another model."
    }
}

const CONTROL_TYPE: &str = "dekopon-control+jwt";
const PUBLICATION_WINDOW: Duration = Duration::from_secs(300);
const ASSERTION_MAX_BYTES: usize = 4096;

pub const INSPECT_OPERATION: &str = "agent.inspect";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Scope {
    pub principal: PrincipalId,
    pub agent: AgentId,
    pub subject: Subject,
    pub transport: TransportId,
    pub transport_kind: ChatTransportKind,
    pub conversation: Conversation,
    pub invocation: InvocationId,
    pub provider: Option<ProviderId>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Call {
    subject: Subject,
    transport: TransportId,
    transport_kind: ChatTransportKind,
    conversation: Conversation,
    invocation: InvocationId,
    // Only a token for a question carries it: an older gateway refuses a claim it doesn't know.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    provider: Option<ProviderId>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Actor {
    sub: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    alg: String,
    typ: String,
    kid: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Assertion {
    iss: String,
    sub: String,
    act: Actor,
    aud: String,
    iat: u64,
    exp: u64,
    jti: String,
    operation: String,
    scope: Call,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    body_sha256: Option<[u8; 32]>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentInspection {
    #[schemars(with = "String")]
    pub agent: AgentId,
    pub configured_model: String,
    pub max_steps: u32,
    pub max_capability_calls: u32,
    #[schemars(
        description = "Files of the serving generation, excluding the secret map, mounted secrets, certificates and provider lock."
    )]
    pub config: ServingConfig,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ServingConfig {
    pub gateway: Vec<ConfigFile>,
    pub broker: Vec<ConfigFile>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ConfigFile {
    #[schemars(
        description = "Path relative to the source directory, including the skill directory for mounted skills."
    )]
    pub path: String,
    #[schemars(description = "Git SHA-1 blob ID of the exact bytes loaded.")]
    pub blob: String,
}

impl ConfigFile {
    #[must_use]
    pub fn from_bytes(path: &std::path::Path, bytes: &[u8]) -> Self {
        let mut hash = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
        hash.update(format!("blob {}\0", bytes.len()).as_bytes());
        hash.update(bytes);
        Self {
            path: path.to_string_lossy().into_owned(),
            blob: hash
                .finish()
                .as_ref()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        }
    }

    #[must_use]
    pub fn at_root(path: &std::path::Path, bytes: &[u8]) -> Self {
        Self::from_bytes(
            std::path::Path::new(path.file_name().unwrap_or_default()),
            bytes,
        )
    }
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SubagentListing<'a> {
    pub you: Option<&'a str>,
    pub models: Vec<SubagentModel<'a>>,
}

#[derive(Serialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SubagentModel<'a> {
    pub name: &'a str,
    pub upstream: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum AssertionError {
    #[error("signing key is no longer published")]
    Stale,
    #[error("could not generate a token identifier")]
    Random,
    #[error("RS256 signing failed")]
    Signing,
    #[error("invalid gateway control assertion")]
    Invalid,
    #[error("gateway control assertion expired or outside its lifetime")]
    Lifetime,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    Clock,
    Unreachable,
    InvalidSet,
    UnknownKey,
    Malformed,
    Signature,
    Issuer,
    Audience,
    Operation,
    Expired,
    NotYetValid,
    LifetimeTooLong,
    DigestMissing,
    DigestUnexpected,
}

impl Refusal {
    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Clock => "clock",
            Self::Unreachable => "jwks-unreachable",
            Self::InvalidSet => "jwks-malformed",
            Self::UnknownKey => "jwks-kid-not-served",
            Self::Malformed => "malformed",
            Self::Signature => "signature",
            Self::Issuer => "issuer",
            Self::Audience => "audience",
            Self::Operation => "operation",
            Self::Expired => "expired",
            Self::NotYetValid => "not yet valid",
            Self::LifetimeTooLong => "lifetime too long",
            Self::DigestMissing => "digest missing",
            Self::DigestUnexpected => "digest unexpected",
        }
    }
}

#[must_use]
pub fn thumbprint(n: &str, e: &str) -> String {
    let canonical = format!(r#"{{"e":"{e}","kty":"RSA","n":"{n}"}}"#);
    URL_SAFE_NO_PAD.encode(digest::digest(&digest::SHA256, canonical.as_bytes()))
}

#[derive(Deserialize)]
pub struct KeySet {
    keys: Vec<PublishedKey>,
    #[serde(skip, default = "Instant::now")]
    fetched: Instant,
}

#[derive(Deserialize)]
struct PublishedKey {
    kty: String,
    kid: Option<String>,
    n: Option<String>,
    e: Option<String>,
    alg: Option<String>,
    #[serde(rename = "use")]
    usage: Option<String>,
}

impl KeySet {
    fn fresh(&self) -> bool {
        self.fetched.elapsed() < PUBLICATION_WINDOW
    }

    fn find(&self, kid: &str) -> Option<(&str, &str)> {
        self.keys.iter().find_map(|key| {
            let (n, e) = (key.n.as_deref()?, key.e.as_deref()?);
            (key.kty == "RSA"
                && key.kid.as_deref() == Some(kid)
                && key.alg.as_deref().is_none_or(|alg| alg == "RS256")
                && key.usage.as_deref().is_none_or(|usage| usage == "sig")
                && thumbprint(n, e) == kid)
                .then_some((n, e))
        })
    }

    #[must_use]
    pub fn serves(&self, kid: &str) -> bool {
        self.fresh() && self.find(kid).is_some()
    }
}

pub struct ControlKey {
    pair: RsaKeyPair,
    issuer: String,
    kid: String,
}

impl ControlKey {
    #[must_use]
    pub fn new(key: RsaKeyPair, issuer: String) -> Self {
        let components = ring::rsa::PublicKeyComponents::<Vec<u8>>::from(key.public());
        let kid = thumbprint(
            &URL_SAFE_NO_PAD.encode(components.n),
            &URL_SAFE_NO_PAD.encode(components.e),
        );
        Self {
            pair: key,
            issuer,
            kid,
        }
    }
}

#[derive(Clone)]
pub struct ConfirmedKey {
    key: Arc<ControlKey>,
    publication: tokio::sync::watch::Receiver<Option<Arc<KeySet>>>,
}

enum Purpose {
    Control(Option<[u8; 32]>),
    WebIdentity,
}

impl ConfirmedKey {
    pub fn sign_http(
        &self,
        audience: &str,
        operation: &str,
        scope: &Scope,
        window: std::ops::Range<u64>,
        body_sha256: Option<[u8; 32]>,
    ) -> Result<Redacted<String>, AssertionError> {
        self.sign(
            audience,
            operation,
            scope,
            window,
            Purpose::Control(body_sha256),
        )
    }

    pub fn sign_web_identity(
        &self,
        audience: &str,
        operation: &str,
        scope: &Scope,
        window: std::ops::Range<u64>,
    ) -> Result<Redacted<String>, AssertionError> {
        self.sign(audience, operation, scope, window, Purpose::WebIdentity)
    }

    fn sign(
        &self,
        audience: &str,
        operation: &str,
        scope: &Scope,
        window: std::ops::Range<u64>,
        purpose: Purpose,
    ) -> Result<Redacted<String>, AssertionError> {
        let (typ, body_sha256) = match purpose {
            Purpose::Control(digest) => (CONTROL_TYPE, digest),
            Purpose::WebIdentity => ("JWT", None),
        };
        let now = window.start;
        let expires = window
            .end
            .min(now.saturating_add(ASSERTION_LIFETIME_SECONDS));
        if expires <= now {
            return Err(AssertionError::Lifetime);
        }
        let mut id = [0; 16];
        SystemRandom::new()
            .fill(&mut id)
            .map_err(|_random| AssertionError::Random)?;
        let claims = Assertion {
            iss: self.key.issuer.clone(),
            aud: audience.to_owned(),
            sub: format!("drn:principal:{}", scope.principal),
            act: Actor {
                sub: format!("drn:agent:{}", scope.agent),
            },
            iat: now,
            exp: expires,
            jti: URL_SAFE_NO_PAD.encode(id),
            operation: operation.to_owned(),
            scope: Call {
                subject: scope.subject.clone(),
                transport: scope.transport.clone(),
                transport_kind: scope.transport_kind,
                conversation: scope.conversation.clone(),
                invocation: scope.invocation.clone(),
                provider: scope.provider.clone(),
            },
            body_sha256,
        };
        let header = Header {
            alg: "RS256".into(),
            typ: typ.into(),
            kid: self.key.kid.clone(),
        };
        let mut message = format!("{}.{}", encode(&header)?, encode(&claims)?);
        let mut signature = vec![0; self.key.pair.public().modulus_len()];
        let publication = self.publication.borrow();
        if publication
            .as_ref()
            .and_then(|keys| keys.find(&self.key.kid))
            .is_none()
        {
            return Err(AssertionError::Stale);
        }
        self.key
            .pair
            .sign(
                &RSA_PKCS1_SHA256,
                &SystemRandom::new(),
                message.as_bytes(),
                &mut signature,
            )
            .map_err(|_sign| AssertionError::Signing)?;
        drop(publication);
        message.push('.');
        URL_SAFE_NO_PAD.encode_string(signature, &mut message);
        if message.len() > ASSERTION_MAX_BYTES {
            return Err(AssertionError::Invalid);
        }
        Ok(Redacted::new(message))
    }
}

fn encode(value: &impl Serialize) -> Result<String, AssertionError> {
    serde_json::to_vec(value)
        .map(|bytes| URL_SAFE_NO_PAD.encode(bytes))
        .map_err(|_json| AssertionError::Invalid)
}

#[derive(Clone, Copy)]
pub enum RequestBody {
    Empty,
    Sha256,
}

pub struct VerifiedAssertion {
    pub scope: Scope,
    pub body_sha256: Option<[u8; 32]>,
    pub expires_at: u64,
}

#[cfg(feature = "jwks")]
struct Signed<'a> {
    kid: String,
    input: &'a str,
    payload: &'a str,
    signature: Vec<u8>,
}

#[cfg(feature = "jwks")]
fn decode(input: &str) -> Result<Vec<u8>, Refusal> {
    URL_SAFE_NO_PAD
        .decode(input)
        .map_err(|_base64| Refusal::Malformed)
}

#[cfg(feature = "jwks")]
impl<'a> Signed<'a> {
    fn parse(token: &'a str) -> Result<Self, Refusal> {
        if token.len() > ASSERTION_MAX_BYTES {
            return Err(Refusal::Malformed);
        }
        let (input, signature) = token.rsplit_once('.').ok_or(Refusal::Malformed)?;
        let (header, payload) = input.split_once('.').ok_or(Refusal::Malformed)?;
        let header: Header =
            serde_json::from_slice(&decode(header)?).map_err(|_json| Refusal::Malformed)?;
        if header.alg != "RS256" || header.typ != CONTROL_TYPE || header.kid.is_empty() {
            return Err(Refusal::Malformed);
        }
        Ok(Self {
            kid: header.kid,
            input,
            payload,
            signature: decode(signature)?,
        })
    }

    fn authenticate(&self, keys: &KeySet) -> Result<Assertion, Refusal> {
        let (n, e) = keys.find(&self.kid).ok_or(Refusal::UnknownKey)?;
        RsaPublicKeyComponents {
            n: decode(n)?,
            e: decode(e)?,
        }
        .verify(
            &RSA_PKCS1_2048_8192_SHA256,
            self.input.as_bytes(),
            &self.signature,
        )
        .map_err(|_signature| Refusal::Signature)?;
        serde_json::from_slice(&decode(self.payload)?).map_err(|_json| Refusal::Malformed)
    }
}

#[cfg(feature = "jwks")]
pub struct Verifier {
    issuer: String,
    audience: String,
    keys: jwks::PublishedKeys,
}

#[cfg(feature = "jwks")]
impl Verifier {
    #[must_use]
    pub fn new(issuer: String, audience: String, keys: jwks::PublishedKeys) -> Self {
        Self {
            issuer,
            audience,
            keys,
        }
    }

    #[must_use]
    pub fn audience(&self) -> &str {
        &self.audience
    }

    fn check(
        &self,
        assertion: Assertion,
        operation: &str,
        now: u64,
        request_body: RequestBody,
    ) -> Result<VerifiedAssertion, Refusal> {
        if decode(&assertion.jti)?.len() != 16 {
            return Err(Refusal::Malformed);
        }
        let expects_digest = match request_body {
            RequestBody::Empty => false,
            RequestBody::Sha256 => true,
        };
        let has_digest = assertion.body_sha256.is_some();
        let latest_expiry = assertion.iat.saturating_add(ASSERTION_LIFETIME_SECONDS);
        let refused = [
            (assertion.iss != self.issuer, Refusal::Issuer),
            (assertion.aud != self.audience, Refusal::Audience),
            (assertion.operation != operation, Refusal::Operation),
            (expects_digest && !has_digest, Refusal::DigestMissing),
            (!expects_digest && has_digest, Refusal::DigestUnexpected),
            (assertion.iat > now, Refusal::NotYetValid),
            (assertion.exp <= now, Refusal::Expired),
            (assertion.exp > latest_expiry, Refusal::LifetimeTooLong),
        ]
        .into_iter()
        .find_map(|(failed, refusal)| failed.then_some(refusal));
        if let Some(refusal) = refused {
            return Err(refusal);
        }
        Ok(VerifiedAssertion {
            scope: Scope {
                principal: assertion
                    .sub
                    .strip_prefix("drn:principal:")
                    .ok_or(Refusal::Malformed)?
                    .parse()
                    .map_err(|_id| Refusal::Malformed)?,
                agent: assertion
                    .act
                    .sub
                    .strip_prefix("drn:agent:")
                    .ok_or(Refusal::Malformed)?
                    .parse()
                    .map_err(|_id| Refusal::Malformed)?,
                subject: assertion.scope.subject,
                transport: assertion.scope.transport,
                transport_kind: assertion.scope.transport_kind,
                conversation: assertion.scope.conversation,
                invocation: assertion.scope.invocation,
                provider: assertion.scope.provider,
            },
            body_sha256: assertion.body_sha256,
            expires_at: assertion.exp,
        })
    }
}
