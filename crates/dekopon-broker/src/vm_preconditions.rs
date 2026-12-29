use std::{
    collections::{BTreeMap, BTreeSet},
    time::{SystemTime, UNIX_EPOCH},
};

use dekopon_broker_host::{
    BoundCredential, HttpConfigurationError, VmLogin, VmLoginRefusal, is_vm_exec_path,
    vm_login_message,
};
use dekopon_capability::{HttpPathRule, SecretUseGrant};
use dekopon_core::{
    BoundedDisplay, CapabilityId, InvocationId, ProviderFailureDetail, SecretBytes, SecretDrn,
    SecretUseProposal, VmPrecondition,
    base64::{Engine as _, URL_SAFE_NO_PAD},
    bounded_display,
};
use serde::Serialize;
use thiserror::Error;
use tracing::Instrument as _;
use url::Url;

use crate::{
    AuthenticatedContext, Broker, CredentialFailure, LoginFailure, SecretResolutionError,
    SecretUseBinding, credentials::same_destination, warn_unusable_secret,
};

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
    #[error(
        "{secret} is good for one site of https://*.{domain} at a time. Name it: {secret}@https://NAME.{domain}"
    )]
    NoSite { secret: SecretDrn, domain: String },
    #[error(
        "{secret} is good only for a site of https://*.{domain}. Name one, with no port or path: {secret}@https://NAME.{domain}"
    )]
    OutsideFamily { secret: SecretDrn, domain: String },
    #[error("{secret} is good only for {aud}. Leave the site out: {secret}")]
    OtherSite { secret: SecretDrn, aud: String },
}

#[must_use]
pub fn is_exact_https_origin(text: &str) -> bool {
    Url::parse(text)
        .is_ok_and(|url| url.scheme() == "https" && url.origin().ascii_serialization() == text)
}

// A site is recorded before it is checked, and a pasted URL can carry a token in its query or userinfo.
fn recorded_site(slot: &VmPrecondition) -> Option<BoundedDisplay> {
    let site = slot.site.as_deref()?;
    Some(bounded_display(&if is_exact_https_origin(site) {
        site
    } else {
        "[not an exact HTTPS origin]"
    }))
}

pub(super) type NamedSite = (SecretDrn, BoundedDisplay);

pub(super) fn named_sites(proposal: Option<&SecretUseProposal>) -> Vec<NamedSite> {
    let Some(
        SecretUseProposal::VmPreconditions { preconditions, .. }
        | SecretUseProposal::VmPreconditionsWithDefault { preconditions },
    ) = proposal
    else {
        return Vec::new();
    };
    preconditions
        .iter()
        .filter_map(|slot| Some((slot.secret.clone(), recorded_site(slot)?)))
        .collect()
}

#[derive(Debug, Error, Eq, Ord, PartialEq, PartialOrd)]
enum Problem {
    #[error("specify at least one VM login (retryable=false)")]
    Empty,
    #[error("use 1-255 ASCII letters, digits, - or _ (retryable=false)")]
    Name,
    #[error("duplicate slot (retryable=false)")]
    Duplicate,
    #[error("this login can't be used here (retryable=false)")]
    Unusable,
    #[error("this role can't be used here. Try another role or see --help (retryable=false)")]
    Role,
    #[error(transparent)]
    Signing(VmLoginError),
    #[error("no shared exec scope with runner bearer (retryable=false)")]
    Disjoint,
    #[error(transparent)]
    Login(VmLoginRefusal),
    #[error("reduce VM logins to fit the {MAX_HEADER_BYTES}-byte header (retryable=false)")]
    Oversize,
}

#[derive(Debug, Error)]
enum RunnerFailure {
    #[error("{0} (retryable=false)")]
    Refused(String),
    #[error("{}", .0.failure)]
    Resolution(#[from] SecretResolutionError),
    #[error("use a runner bearer (retryable=false)")]
    WrongSource,
    #[error("could not check VM login expiry: {0} (retryable=true)")]
    Clock(std::time::SystemTimeError),
    #[error("{}", LoginFailure::Permanent)]
    Invalid(#[from] HttpConfigurationError),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum LoginAccess {
    Open,
    Refused,
    RoleRefused,
}

#[derive(Debug, Default)]
pub(super) struct Failures {
    runner: Option<RunnerFailure>,
    slots: BTreeMap<Problem, Vec<usize>>,
}

impl Failures {
    pub(super) fn check(
        runner: Option<String>,
        slots: &[VmPrecondition],
        mut access: impl FnMut(&VmPrecondition) -> LoginAccess,
    ) -> Self {
        let mut failures = Self {
            runner: runner.map(RunnerFailure::Refused),
            ..Self::default()
        };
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
            let problem = match access(slot) {
                LoginAccess::Open => continue,
                LoginAccess::RoleRefused => Problem::Role,
                LoginAccess::Refused => Problem::Unusable,
            };
            failures.slots.entry(problem).or_default().push(index);
        }
        failures
    }

    pub(super) fn detail(&self, slots: &[VmPrecondition]) -> Option<ProviderFailureDetail> {
        if self.runner.is_none() && self.slots.is_empty() {
            return None;
        }
        let mut message = self
            .runner
            .as_ref()
            .map(|reason| format!("runner bearer: {reason}"))
            .unwrap_or_default();
        if !self.slots.is_empty() {
            if !message.is_empty() {
                message.push_str("; ");
            }
            message.push_str(&vm_login_message(
                &self.slots,
                |problem, index| {
                    if *problem == Problem::Role {
                        Some(slots[index].secret.as_str())
                    } else {
                        (*problem != Problem::Name).then_some(slots[index].name.as_str())
                    }
                },
                dekopon_core::MAX_FAILURE_MESSAGE_BYTES.saturating_sub(message.len()),
            ));
        }
        Some(ProviderFailureDetail::new(
            "vm-precondition-failed",
            &message,
        ))
    }
}

fn shared_exec_scope(bearer: &SecretUseGrant, bindings: &[&SecretUseBinding]) -> bool {
    if !bearer.allowed_methods.iter().any(|method| method == "POST")
        || !bearer.allowed_hosts.iter().any(|runner| {
            bindings.iter().all(|binding| {
                binding
                    .allowed_hosts
                    .iter()
                    .any(|login| same_destination(login, runner))
            })
        })
    {
        return false;
    }
    let paths = std::iter::once(&bearer.allowed_paths)
        .chain(bindings.iter().map(|binding| &binding.allowed_paths));
    // A shared route has an exact exec path or extends the longest matching segment prefix.
    let mut checked = BTreeSet::new();
    paths
        .clone()
        .flatten()
        .map(HttpPathRule::path)
        .filter(|path| checked.insert(*path))
        .any(|candidate| {
            paths.clone().all(|rules| {
                rules.iter().any(|rule| {
                    rule.matches(candidate)
                        && match rule {
                            HttpPathRule::Exact { path } => is_vm_exec_path(path),
                            HttpPathRule::SegmentPrefix { .. } => true,
                        }
                })
            })
        })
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
        invocation: &InvocationId,
        bearer: &SecretUseGrant,
    ) -> Result<BoundCredential, RunnerFailure> {
        let runner = self.secrets.resolver.resolve(&bearer.secret).await?;
        if runner.signing.is_some() || runner.chatgpt_account.is_some() {
            return Err(RunnerFailure::WrongSource);
        }
        Ok(BoundCredential::secret_bearer(runner.bytes, bearer)
            .inspect_err(|error| warn_unusable_secret(&bearer.secret, error, invocation))?)
    }

    pub(super) async fn resolve_preconditions(
        &self,
        context: &AuthenticatedContext,
        invocation: &InvocationId,
        capability: &CapabilityId,
        bearer: &SecretUseGrant,
        slots: &[VmPrecondition],
    ) -> Result<BoundCredential, CredentialFailure> {
        let mut failures = Failures::default();
        let mut bindings = Vec::new();
        for (index, slot) in slots.iter().enumerate() {
            let binding = self
                .secrets
                .vm_binding(capability, &slot.secret)
                .ok_or(CredentialFailure::Binding)?;
            if !shared_exec_scope(bearer, &[binding]) {
                failures
                    .slots
                    .entry(Problem::Disjoint)
                    .or_default()
                    .push(index);
            }
            bindings.push(binding);
        }
        if failures.slots.is_empty() && !shared_exec_scope(bearer, &bindings) {
            failures
                .slots
                .insert(Problem::Disjoint, (0..slots.len()).collect());
        }
        for (index, (slot, binding)) in slots.iter().zip(&bindings).enumerate() {
            if let Err(error) = self.secrets.resolver.check_vm_site(&binding.secret, slot) {
                failures
                    .slots
                    .entry(Problem::Signing(error))
                    .or_default()
                    .push(index);
            }
        }
        if let Some(detail) = failures.detail(slots) {
            return Err(CredentialFailure::Preconditions(detail));
        }

        let mut logins = BTreeMap::new();
        let mut json = vec![b'['];
        for (index, (slot, binding)) in slots.iter().zip(bindings).enumerate() {
            let site = recorded_site(slot);
            let span = tracing::info_span!(
                "broker.vm_login",
                secret = %slot.secret,
                secret.jti = tracing::field::Empty,
                slot = %slot.name,
                site = site.as_ref().map(BoundedDisplay::text),
            );
            let IssuedToken { token, jti, exp } = match self
                .secrets
                .resolver
                .vm_login(&binding.secret, slot, context)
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
            let mut grant = self.secrets.grant(binding);
            grant.secret = slot.secret.clone();
            logins.insert(
                index,
                (
                    VmLogin {
                        name: slot.name.clone(),
                        grant,
                        expires_at: exp,
                    },
                    token,
                ),
            );
        }
        let runner = match self.runner_bearer(invocation, bearer).await {
            Ok(runner) => Some(runner),
            Err(error) => {
                failures.runner = Some(error);
                None
            }
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|source| {
                CredentialFailure::Preconditions(ProviderFailureDetail::new(
                    "vm-precondition-failed",
                    &RunnerFailure::Clock(source).to_string(),
                ))
            })?;
        for (&index, (login, _)) in &logins {
            if let Err(reason) = login.check_expiry(now.as_secs()) {
                failures
                    .slots
                    .entry(Problem::Login(reason))
                    .or_default()
                    .push(index);
            }
        }
        if let Some(detail) = failures.detail(slots) {
            return Err(CredentialFailure::Preconditions(detail));
        }
        json.push(b']');
        let mut header = PREFIX.to_owned();
        URL_SAFE_NO_PAD.encode_string(&json, &mut header);
        runner
            .ok_or(CredentialFailure::Binding)?
            .with_vm_preconditions(
                SecretBytes::new(header.into_bytes()),
                logins.into_values().collect(),
            )
            .map_err(|source| CredentialFailure::material(&bearer.secret, source))
    }
}
