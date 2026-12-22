use std::collections::{BTreeMap, BTreeSet};

use dekopon_broker_host::{BoundCredential, HttpConfigurationError};
use dekopon_capability::SecretUseGrant;
use dekopon_core::{
    CapabilityId, ProviderFailureDetail, SecretBytes, SecretSinkKind, VmPrecondition,
    base64::{Engine as _, URL_SAFE_NO_PAD},
};
use serde::Serialize;
use thiserror::Error;
use tracing::Instrument as _;

use crate::{Broker, CredentialFailure, SecretResolutionError};

const PREFIX: &str = "v1.";
const MAX_HEADER_BYTES: usize = 16_384;

pub struct IssuedToken {
    pub token: SecretBytes,
    pub jti: String,
    pub exp: u64,
}

#[derive(Debug, Error, Eq, Ord, PartialEq, PartialOrd)]
pub enum VmLoginError {
    #[error("login unavailable (retryable=false)")]
    Unavailable,
    #[error("{0} (retryable=false)")]
    Permanent(&'static str),
    #[error("{0} (retryable=true)")]
    Retry(&'static str),
}

#[derive(Debug, Error, Eq, Ord, PartialEq, PartialOrd)]
enum Problem {
    #[error("specify at least one VM login (retryable=false)")]
    Empty,
    #[error("use 1-255 ASCII letters, digits, - or _ (retryable=false)")]
    Name,
    #[error("duplicate slot (retryable=false)")]
    Duplicate,
    #[error("secret-denied (retryable=false)")]
    Denied,
    #[error(transparent)]
    Signing(VmLoginError),
    #[error("reduce VM logins to fit the {MAX_HEADER_BYTES}-byte header (retryable=false)")]
    Oversize,
}

#[derive(Debug, Error)]
enum RunnerFailure {
    #[error("secret-denied (retryable=false)")]
    Denied,
    #[error("{0}. Check the runner secret source before retrying")]
    Resolution(#[from] SecretResolutionError),
    #[error("use a runner bearer (retryable=false)")]
    WrongSource,
    #[error("{0} (retryable=false)")]
    Invalid(#[from] HttpConfigurationError),
}

#[derive(Debug, Default)]
pub(super) struct Failures {
    runner: Option<RunnerFailure>,
    slots: BTreeMap<Problem, Vec<usize>>,
}

impl Failures {
    pub(super) fn check(
        runner_allowed: bool,
        slots: &[VmPrecondition],
        mut allowed: impl FnMut(&VmPrecondition) -> bool,
    ) -> Self {
        let mut failures = Self::default();
        if !runner_allowed {
            failures.runner = Some(RunnerFailure::Denied);
        }
        if slots.is_empty() {
            failures.slots.insert(Problem::Empty, Vec::new());
        }
        let mut names = BTreeSet::new();
        for (index, slot) in slots.iter().enumerate() {
            let name = &slot.name;
            if !(1..=255).contains(&name.len())
                || !name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            {
                failures.slots.entry(Problem::Name).or_default().push(index);
                continue;
            }
            if !names.insert(name) {
                failures
                    .slots
                    .entry(Problem::Duplicate)
                    .or_default()
                    .push(index);
            }
            if !allowed(slot) {
                failures
                    .slots
                    .entry(Problem::Denied)
                    .or_default()
                    .push(index);
            }
        }
        failures
    }

    pub(super) fn detail(&self, slots: &[VmPrecondition]) -> Option<ProviderFailureDetail> {
        if self.runner.is_none() && self.slots.is_empty() {
            return None;
        }
        let render = |by_position: bool| {
            let mut messages = Vec::new();
            if let Some(problem) = &self.runner {
                messages.push(format!("runner bearer: {problem}"));
            }
            for (problem, positions) in &self.slots {
                if positions.is_empty() {
                    messages.push(problem.to_string());
                } else {
                    let labels = positions
                        .iter()
                        .map(|&index| {
                            if by_position || *problem == Problem::Name {
                                format!("#{}", index + 1)
                            } else {
                                slots[index].name.clone()
                            }
                        })
                        .collect::<Vec<_>>();
                    messages.push(format!("{}: {problem}", labels.join(", ")));
                }
            }
            messages.join("; ")
        };
        let mut message = render(false);
        if message.len() > dekopon_core::MAX_FAILURE_MESSAGE_BYTES {
            message = render(true);
        }
        Some(ProviderFailureDetail::new(
            "vm-precondition-failed",
            &message,
        ))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Entry<'a> {
    name: &'a str,
    kind: &'static str,
    value: &'a str,
    id: &'a str,
    expires_at: u64,
}

impl Broker {
    async fn runner_bearer(
        &self,
        bearer: &SecretUseGrant,
    ) -> Result<BoundCredential, RunnerFailure> {
        let runner = self.secrets.resolver.resolve(&bearer.secret).await?;
        if runner.control.is_some() || runner.chatgpt_account.is_some() {
            return Err(RunnerFailure::WrongSource);
        }
        Ok(BoundCredential::secret_bearer(runner.bytes, bearer)?)
    }

    pub(super) async fn resolve_preconditions(
        &self,
        capability: &CapabilityId,
        bearer: &SecretUseGrant,
        slots: &[VmPrecondition],
    ) -> Result<BoundCredential, CredentialFailure> {
        let mut failures = Failures::default();
        let mut logins = Vec::new();
        let mut expires_at = u64::MAX;
        let mut json = vec![b'['];
        for (index, slot) in slots.iter().enumerate() {
            let binding = self
                .secrets
                .binding_for_sink(capability, &slot.secret, SecretSinkKind::VmPrecondition)
                .ok_or(CredentialFailure::Binding)?;
            let span = tracing::info_span!("broker.vm_login", secret.jti = tracing::field::Empty, slot = %slot.name);
            let IssuedToken { token, jti, exp } = match self
                .secrets
                .resolver
                .vm_login(&slot.secret)
                .instrument(span.clone())
                .await
            {
                Ok(issued) => issued,
                Err(error) => {
                    failures
                        .slots
                        .entry(Problem::Signing(error))
                        .or_default()
                        .push(index);
                    continue;
                }
            };
            span.record("secret.jti", jti.as_str());
            let value = std::str::from_utf8(token.expose()).map_err(|error| {
                dekopon_core::error_event!(event: "vm_precondition_encode_failed", class: "invalid-jwt", error: &error);
                CredentialFailure::Binding
            })?;
            let entry = Entry {
                name: &slot.name,
                kind: "jwt",
                value,
                id: &jti,
                expires_at: exp,
            };
            if !logins.is_empty() {
                json.push(b',');
            }
            serde_json::to_writer(&mut json, &entry).map_err(|error| {
                dekopon_core::error_event!(event: "vm_precondition_encode_failed", class: "json", error: &error);
                CredentialFailure::Binding
            })?;
            if PREFIX.len() + ((json.len() + 1) * 4).div_ceil(3) > MAX_HEADER_BYTES {
                failures.slots.insert(Problem::Oversize, Vec::new());
                break;
            }
            expires_at = expires_at.min(exp);
            logins.push((self.secrets.grant(binding), token));
        }
        let runner = match self.runner_bearer(bearer).await {
            Ok(runner) => Some(runner),
            Err(error) => {
                failures.runner = Some(error);
                None
            }
        };
        if let Some(detail) = failures.detail(slots) {
            return Err(CredentialFailure::Preconditions(detail));
        }
        json.push(b']');
        let mut header = PREFIX.to_owned();
        URL_SAFE_NO_PAD.encode_string(&json, &mut header);
        Ok(runner
            .ok_or(CredentialFailure::Binding)?
            .with_vm_preconditions(SecretBytes::new(header.into_bytes()), logins, expires_at)?)
    }
}
