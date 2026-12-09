use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use dekopon_core::{AgentId, InvocationId, PrincipalId, Redacted, Subject, TransportId};
use ring::signature::{ED25519, Ed25519KeyPair, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{ChatTransportKind, Conversation};

pub const INSPECT_PATH: &str = "/v1/agent";
pub const SETTINGS_PATH: &str = "/v1/settings";
pub const SETTINGS_READ_OPERATION: &str = "settings.read";
pub const SETTINGS_PATCH_OPERATION: &str = "settings.patch";
pub const MAX_SETTINGS_BODY_BYTES: usize = 4096;
pub const SUBAGENTS_PATH: &str = "/v1/subagents";
pub const SPAWN_OPERATION: &str = "agent.spawn";
pub const SUBAGENT_MAX_REQUEST_BYTES: usize = 1024 * 1024;
pub const ASSERTION_LIFETIME_SECONDS: u64 = 15;

const PROTECTED_HEADER: &str = "eyJhbGciOiJFZERTQSIsInR5cCI6ImRla29wb24tY29udHJvbCtqd3QifQ";
const ASSERTION_MAX_BYTES: usize = 4096;

pub const INSPECT_OPERATION: &str = "agent.inspect";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub principal: PrincipalId,
    pub subject: Subject,
    pub agent: AgentId,
    pub transport: TransportId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_kind: Option<ChatTransportKind>,
    pub conversation: Conversation,
    pub invocation: InvocationId,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Assertion {
    iss: String,
    aud: String,
    iat: u64,
    exp: u64,
    operation: String,
    scope: Scope,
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
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum AssertionError {
    #[error("invalid gateway control signing key")]
    Key,
    #[error("invalid gateway control assertion")]
    Invalid,
    #[error("gateway control assertion expired or outside its lifetime")]
    Lifetime,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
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

pub struct Signer {
    key: Ed25519KeyPair,
    issuer: String,
    audience: String,
}

impl Signer {
    pub fn from_pkcs8(
        key: &[u8],
        issuer: String,
        audience: String,
    ) -> Result<Self, AssertionError> {
        // OpenSSL emits PKCS#8 v1 without a public key. ring verifies consistency whenever one is present.
        let key = Ed25519KeyPair::from_pkcs8_maybe_unchecked(key)
            .map_err(|_rejected| AssertionError::Key)?;
        Ok(Self {
            key,
            issuer,
            audience,
        })
    }

    #[must_use]
    pub fn audience(&self) -> &str {
        &self.audience
    }

    pub fn sign(
        &self,
        operation: &str,
        scope: Scope,
        now: u64,
        request_deadline: u64,
    ) -> Result<Redacted<String>, AssertionError> {
        self.sign_http(operation, scope, now, request_deadline, None)
    }

    pub fn sign_http(
        &self,
        operation: &str,
        scope: Scope,
        now: u64,
        request_deadline: u64,
        body_sha256: Option<[u8; 32]>,
    ) -> Result<Redacted<String>, AssertionError> {
        let expires = request_deadline.min(now.saturating_add(ASSERTION_LIFETIME_SECONDS));
        if expires <= now {
            return Err(AssertionError::Lifetime);
        }
        self.encode(&Assertion {
            iss: self.issuer.clone(),
            aud: self.audience.clone(),
            iat: now,
            exp: expires,
            operation: operation.to_owned(),
            scope,
            body_sha256,
        })
    }

    fn encode(&self, claims: &Assertion) -> Result<Redacted<String>, AssertionError> {
        let encoded = serde_json::to_vec(claims).map_err(|_error| AssertionError::Invalid)?;
        let mut message = format!("{PROTECTED_HEADER}.{}", URL_SAFE_NO_PAD.encode(encoded));
        let signature = self.key.sign(message.as_bytes());
        message.push('.');
        URL_SAFE_NO_PAD.encode_string(signature.as_ref(), &mut message);
        if message.len() > ASSERTION_MAX_BYTES {
            return Err(AssertionError::Invalid);
        }
        Ok(Redacted::new(message))
    }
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

pub struct Verifier {
    issuer: String,
    audience: String,
    key: UnparsedPublicKey<[u8; 32]>,
}

impl Verifier {
    #[must_use]
    pub fn new(issuer: String, audience: String, public_key: [u8; 32]) -> Self {
        Self {
            issuer,
            audience,
            key: UnparsedPublicKey::new(&ED25519, public_key),
        }
    }

    pub fn verify(&self, token: &str, operation: &str, now: u64) -> Result<Scope, Refusal> {
        self.verify_http(token, operation, now, RequestBody::Empty)
            .map(|assertion| assertion.scope)
    }

    pub fn verify_http(
        &self,
        token: &str,
        operation: &str,
        now: u64,
        request_body: RequestBody,
    ) -> Result<VerifiedAssertion, Refusal> {
        if token.len() > ASSERTION_MAX_BYTES {
            return Err(Refusal::Malformed);
        }
        let (signed, signature) = token.rsplit_once('.').ok_or(Refusal::Malformed)?;
        let body = signed
            .strip_prefix(PROTECTED_HEADER)
            .and_then(|remaining| remaining.strip_prefix('.'))
            .ok_or(Refusal::Malformed)?;
        let signature = URL_SAFE_NO_PAD
            .decode(signature)
            .map_err(|_error| Refusal::Malformed)?;
        self.key
            .verify(signed.as_bytes(), &signature)
            .map_err(|_error| Refusal::Signature)?;
        let body = URL_SAFE_NO_PAD
            .decode(body)
            .map_err(|_error| Refusal::Malformed)?;
        let assertion: Assertion =
            serde_json::from_slice(&body).map_err(|_error| Refusal::Malformed)?;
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
            scope: assertion.scope,
            body_sha256: assertion.body_sha256,
            expires_at: assertion.exp,
        })
    }
}

#[cfg(test)]
mod tests {
    use ring::{rand::SystemRandom, signature::KeyPair as _};

    use super::*;

    fn scope() -> Scope {
        Scope {
            principal: "alice".parse().unwrap(),
            subject: "drn:slack:user:t0123abc:u9xyz".parse().unwrap(),
            agent: "reviewer".parse().unwrap(),
            transport: "slack".parse().unwrap(),
            transport_kind: Some(ChatTransportKind::Slack),
            conversation: Conversation {
                kind: crate::ConversationKind::DirectMessage,
                container: Some("t0123abc".to_owned()),
                id: "d123".to_owned(),
                thread: None,
            },
            invocation: "inspect-test".parse().unwrap(),
        }
    }

    #[test]
    fn an_assertion_binds_the_service_scope_and_expires_at_the_request_deadline() {
        let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let issuer = "https://broker.example";
        let audience = "https://gateway.example";
        let signer =
            Signer::from_pkcs8(key.as_ref(), issuer.to_owned(), audience.to_owned()).unwrap();
        let public = signer.key.public_key().as_ref().try_into().unwrap();
        let expected_scope = scope();
        let verifier = Verifier::new(issuer.to_owned(), audience.to_owned(), public);
        let assertion = signer
            .sign(INSPECT_OPERATION, expected_scope.clone(), 100, 110)
            .unwrap();
        assert_eq!(
            verifier.verify(assertion.expose(), INSPECT_OPERATION, 109),
            Ok(expected_scope)
        );
        assert_eq!(
            verifier.verify(assertion.expose(), INSPECT_OPERATION, 110),
            Err(Refusal::Expired)
        );
    }

    #[test]
    fn each_refused_assertion_names_its_own_reason() {
        use RequestBody::{Empty, Sha256};

        const OTHER: &str = "https://other.example";
        let issuer = "https://broker.example";
        let audience = "https://gateway.example";
        let signer =
            |key: &[u8]| Signer::from_pkcs8(key, issuer.to_owned(), audience.to_owned()).unwrap();
        let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let stranger = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let (signer, stranger) = (signer(key.as_ref()), signer(stranger.as_ref()));
        let verifier = Verifier::new(
            issuer.to_owned(),
            audience.to_owned(),
            signer.key.public_key().as_ref().try_into().unwrap(),
        );
        let claims = |edit: fn(&mut Assertion)| {
            let mut claims = Assertion {
                iss: issuer.to_owned(),
                aud: audience.to_owned(),
                iat: 100,
                exp: 110,
                operation: INSPECT_OPERATION.to_owned(),
                scope: scope(),
                body_sha256: None,
            };
            edit(&mut claims);
            claims
        };
        let refusal = |token: Redacted<String>, now, body| {
            verifier
                .verify_http(token.expose(), INSPECT_OPERATION, now, body)
                .err()
        };
        let signed = |edit| signer.encode(&claims(edit)).unwrap();
        let cases = [
            (
                refusal(Redacted::new("garbage".to_owned()), 105, Empty),
                Refusal::Malformed,
            ),
            (
                refusal(stranger.encode(&claims(|_| {})).unwrap(), 105, Empty),
                Refusal::Signature,
            ),
            (
                refusal(signed(|claims| claims.iss = OTHER.to_owned()), 105, Empty),
                Refusal::Issuer,
            ),
            (
                refusal(signed(|claims| claims.aud = OTHER.to_owned()), 105, Empty),
                Refusal::Audience,
            ),
            (
                refusal(
                    signed(|claims| claims.operation = OTHER.to_owned()),
                    105,
                    Empty,
                ),
                Refusal::Operation,
            ),
            (refusal(signed(|_| {}), 110, Empty), Refusal::Expired),
            (refusal(signed(|_| {}), 99, Empty), Refusal::NotYetValid),
            (
                refusal(signed(|claims| claims.exp = 116), 105, Empty),
                Refusal::LifetimeTooLong,
            ),
            (refusal(signed(|_| {}), 105, Sha256), Refusal::DigestMissing),
            (
                refusal(
                    signed(|claims| claims.body_sha256 = Some([0; 32])),
                    105,
                    Empty,
                ),
                Refusal::DigestUnexpected,
            ),
        ];
        for (refused, expected) in cases {
            assert_eq!(refused, Some(expected), "{}", expected.reason());
        }
        let reasons = cases
            .iter()
            .map(|(_, expected)| expected.reason())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(reasons.len(), cases.len());
    }
}
