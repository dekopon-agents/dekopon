use std::collections::BTreeSet;

use dekopon_broker_host::{BoundCredential, EgressPushHeaders, HttpConfigurationError};
use dekopon_broker_protocol::{Grant, Tally};
use dekopon_capability::HttpPathRule;
use dekopon_core::{
    CapabilityId, InvocationId, ProviderId, Redacted, SecretBytes, SecretDrn, SecretSinkKind,
    base64::{Engine as _, URL_SAFE_NO_PAD},
};
use dekopon_policy::SecretSelection;
use serde::{Deserialize, Serialize};
use thiserror::Error;

const WIRE_VERSION: &str = "v1.";
const MAX_EGRESS_HEADER_BYTES: usize = 16_384;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct EgressProfile {
    pub drn: SecretDrn,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CookieEntry {
    pub host: String,
    pub name: String,
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    pub value: Redacted<String>,
    pub seed: u64,
    pub rev: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CookieSet(Vec<CookieEntry>);

impl CookieSet {
    pub fn new(entries: Vec<CookieEntry>) -> Result<Self, EgressError> {
        let mut seen = BTreeSet::new();
        if entries
            .iter()
            .all(|entry| seen.insert((entry.host.as_str(), entry.name.as_str())))
        {
            Ok(Self(entries))
        } else {
            Err(EgressError::DuplicateCookie)
        }
    }

    #[must_use]
    pub fn entries(&self) -> &[CookieEntry] {
        &self.0
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "form", rename_all = "camelCase", deny_unknown_fields)]
pub enum TokenTarget {
    Bearer {
        host: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        paths: Option<Vec<String>>,
    },
    Token {
        host: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        paths: Option<Vec<String>>,
    },
    Basic {
        host: String,
        user: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        paths: Option<Vec<String>>,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PushedToken {
    #[serde(serialize_with = "dekopon_core::serialize_exposed")]
    pub token: Redacted<String>,
    pub on: Vec<TokenTarget>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EgressProfileMaterial {
    pub cookies: CookieSet,
    pub tokens: Vec<PushedToken>,
}

impl EgressProfileMaterial {
    fn pushed_secrets(&self) -> Vec<SecretBytes> {
        self.tokens
            .iter()
            .map(|token| token.token.expose().as_bytes())
            .chain(
                self.cookies
                    .entries()
                    .iter()
                    .map(|cookie| cookie.value.expose().as_bytes()),
            )
            .map(|bytes| SecretBytes::new(bytes.to_vec()))
            .collect()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EgressPush {
    pub profile: SecretDrn,
    pub grant: Option<Grant>,
    pub material: EgressProfileMaterial,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PushWire<'a> {
    profile: &'a SecretDrn,
    #[serde(skip_serializing_if = "Option::is_none")]
    grant: Option<&'a Grant>,
    cookies: &'a [CookieEntry],
    tokens: &'a [PushedToken],
}

impl EgressPush {
    pub fn encode(&self) -> Result<EgressHeaderValue, EgressError> {
        let json = serde_json::to_vec(&PushWire {
            profile: &self.profile,
            grant: self.grant.as_ref(),
            cookies: self.material.cookies.entries(),
            tokens: &self.material.tokens,
        })
        .map_err(|_error| EgressError::Encode)?;
        if WIRE_VERSION.len() + (json.len() * 4).div_ceil(3) > MAX_EGRESS_HEADER_BYTES {
            return Err(EgressError::PushTooLarge {
                profile: self.profile.clone(),
            });
        }
        let mut value = String::with_capacity(MAX_EGRESS_HEADER_BYTES);
        value.push_str(WIRE_VERSION);
        URL_SAFE_NO_PAD.encode_string(&json, &mut value);
        Ok(EgressHeaderValue(Redacted::new(value)))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EgressHeaderValue(Redacted<String>);

impl EgressHeaderValue {
    #[must_use]
    pub fn expose(&self) -> &str {
        self.0.expose().as_str()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EgressReturn {
    NotApplied,
    Applied {
        rotations: Vec<CookieEntry>,
        tallies: Vec<Tally>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ReturnWire {
    applied: bool,
    #[serde(default)]
    rotations: Vec<CookieEntry>,
    #[serde(default)]
    tallies: Vec<Tally>,
}

impl EgressReturn {
    #[must_use]
    pub fn decode(value: &[u8]) -> Option<Self> {
        if value.len() > MAX_EGRESS_HEADER_BYTES {
            return None;
        }
        let encoded = value.strip_prefix(WIRE_VERSION.as_bytes())?;
        let json = URL_SAFE_NO_PAD.decode(encoded).ok()?;
        let wire: ReturnWire = serde_json::from_slice(&json).ok()?;
        Some(if wire.applied {
            Self::Applied {
                rotations: wire.rotations,
                tallies: wire.tallies,
            }
        } else {
            Self::NotApplied
        })
    }
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum EgressError {
    #[error("the egress push for profile {profile} exceeds the header bound")]
    PushTooLarge { profile: SecretDrn },
    #[error("an egress profile needs a secret-bound runner credential")]
    Unbound,
    #[error("a cookie set names one cookie twice")]
    DuplicateCookie,
    #[error("the egress push could not be encoded")]
    Encode,
    #[error("the secret for egress profile {profile} is not one printable ASCII token")]
    InvalidToken {
        profile: SecretDrn,
        #[source]
        source: HttpConfigurationError,
    },
}

pub(crate) fn check_egress_token(secret: &[u8]) -> Result<&str, HttpConfigurationError> {
    std::str::from_utf8(secret)
        .ok()
        .map(|text| text.trim_end_matches(['\r', '\n']))
        .filter(|token| !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()))
        .ok_or(HttpConfigurationError::InvalidCredential {
            reason: "a VM login must be one printable ASCII token",
        })
}

impl EgressError {
    #[must_use]
    pub const fn profile(&self) -> Option<&SecretDrn> {
        match self {
            Self::PushTooLarge { profile } | Self::InvalidToken { profile, .. } => Some(profile),
            Self::Unbound | Self::DuplicateCookie | Self::Encode => None,
        }
    }

    #[must_use]
    pub const fn category(&self) -> &'static str {
        match self {
            Self::PushTooLarge { .. } => "egress-push-too-large",
            Self::Unbound => "egress-unbound",
            Self::DuplicateCookie => "egress-duplicate-cookie",
            Self::Encode => "egress-encode",
            Self::InvalidToken { .. } => "egress-invalid-token",
        }
    }
}

pub(crate) struct EgressDecision<'a> {
    pub(crate) profile: &'a SecretDrn,
    pub(crate) provider: &'a ProviderId,
    pub(crate) decision: crate::EvaluatedDecision,
}

impl EgressDecision<'_> {
    pub(crate) fn denial(&self) -> &'static str {
        crate::denial_reason(&self.decision, "egress-denied")
    }
}

impl crate::Broker {
    pub(crate) fn egress_decision<'a>(
        &'a self,
        context: &crate::AuthenticatedContext,
        capability: &CapabilityId,
        set: &'a crate::ConstraintSet,
    ) -> Option<EgressDecision<'a>> {
        let profile = self.constraints.egress_profile(set, context.actor())?;
        let decision = self.authorize_secret_sink(
            context,
            capability,
            set,
            (profile, SecretSinkKind::VmEgressProfile),
            SecretSelection::Egress,
        );
        Some(EgressDecision {
            profile,
            provider: &set.provider,
            decision,
        })
    }

    pub(crate) fn allowed_egress_profile<'a>(
        &'a self,
        context: &crate::AuthenticatedContext,
        capability: &CapabilityId,
        set: &'a crate::ConstraintSet,
    ) -> Option<&'a SecretDrn> {
        self.egress_decision(context, capability, set)
            .filter(|egress| egress.decision.allowed)
            .map(|egress| egress.profile)
    }

    pub(crate) fn record_egress_decision(
        &self,
        context: &crate::AuthenticatedContext,
        invocation: &InvocationId,
        capability: &CapabilityId,
        egress: &EgressDecision<'_>,
    ) {
        let decision = &egress.decision;
        let mut authority = crate::decision_authority(
            context,
            self.identities.principal_kind(context.principal()),
            decision.space.clone(),
        );
        authority.github_denial = decision.github_denial.clone();
        crate::emit_audit_event(&crate::AuditEvent::Decision {
            authority,
            invocation: invocation.clone(),
            principal: Some(context.principal().clone()),
            actor: Some(context.actor().clone()),
            via: context.via().cloned(),
            attested_subject: context.attested_subject().cloned(),
            capability: capability.clone(),
            secret: Some(egress.profile.clone()),
            secret_sink: Some(SecretSinkKind::VmEgressProfile),
            provider: Some(egress.provider.clone()),
            authorized_by: Some(self.broker_principal.clone()),
            decision_id: format!("egress-{invocation}"),
            policy_ids: decision.determining_policy_ids.clone(),
            policy_error_ids: decision.erroring_policy_ids.clone(),
            policy_errors_present: Some(decision.errors_present),
            decision_point: "egress-profile".to_owned(),
            policy_digest: Some(self.policy_digest.clone()),
            allowed: decision.allowed,
            reason: (!decision.allowed).then(|| egress.denial().to_owned()),
            storage_scope_commitment: None,
            storage: None,
        });
    }

    async fn egress_material(
        &self,
        capability: &CapabilityId,
        profile: &SecretDrn,
    ) -> Result<EgressProfileMaterial, crate::CredentialFailure> {
        let Some(binding) =
            self.secrets
                .binding_for_sink(capability, profile, SecretSinkKind::VmEgressProfile)
        else {
            return self
                .secrets
                .resolver
                .egress_profile(profile)
                .await
                .map_err(|source| crate::CredentialFailure::resolution(profile, source));
        };
        let paths = binding
            .allowed_paths
            .iter()
            .map(|rule| match rule {
                HttpPathRule::Exact { path } => Ok(path.clone()),
                HttpPathRule::SegmentPrefix { .. } => Err(crate::CredentialFailure::Binding),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let material = self
            .secrets
            .resolver
            .resolve(profile)
            .await
            .map_err(|source| crate::CredentialFailure::resolution(profile, source))?;
        let token = check_egress_token(material.bytes.expose()).map_err(|source| {
            EgressError::InvalidToken {
                profile: profile.clone(),
                source,
            }
        })?;
        Ok(EgressProfileMaterial {
            cookies: CookieSet::default(),
            tokens: vec![PushedToken {
                token: Redacted::new(token.to_owned()),
                on: binding
                    .allowed_hosts
                    .iter()
                    .map(|host| TokenTarget::Bearer {
                        host: host.clone(),
                        paths: Some(paths.clone()),
                    })
                    .collect(),
            }],
        })
    }

    pub(crate) async fn egress_push(
        &self,
        capability: &CapabilityId,
        profile: &SecretDrn,
        grant: Option<Grant>,
    ) -> Result<(EgressPushHeaders, Vec<SecretBytes>), crate::CredentialFailure> {
        let mut push = EgressPush {
            profile: profile.clone(),
            grant: None,
            material: self.egress_material(capability, profile).await?,
        };
        let every = push.encode()?;
        let exec = match grant {
            Some(grant) => {
                push.grant = Some(grant);
                push.encode()?
            }
            None => every.clone(),
        };
        Ok((
            EgressPushHeaders {
                every: every.0,
                exec: exec.0,
            },
            push.material.pushed_secrets(),
        ))
    }

    pub(crate) async fn attach_egress_push(
        &self,
        capability: &CapabilityId,
        profile: Option<&SecretDrn>,
        grant: Option<Grant>,
        credential: Option<BoundCredential>,
    ) -> Result<Option<BoundCredential>, crate::CredentialFailure> {
        let Some(profile) = profile else {
            return Ok(credential);
        };
        let (headers, pushed) = self.egress_push(capability, profile, grant).await?;
        let credential = credential.ok_or(EgressError::Unbound)?;
        credential
            .with_egress_push(headers, pushed)
            .map(Some)
            .map_err(|source| crate::CredentialFailure::material(profile, source))
    }
}
