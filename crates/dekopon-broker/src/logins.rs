use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
};

use dekopon_broker_host::{
    HostLogin, LOGIN_CLOSED, LOGIN_UNBOUND, LoginRefusal, LoginRequest, SECRET_DENIED,
    SECRET_UNBOUND, UnusableLogin, WorkByHost,
};
use dekopon_broker_protocol::pre_execution_denial;
use dekopon_concurrency::Receiver;
use dekopon_core::{
    Actor, CapabilityId, InvocationId, ProviderFailureDetail, SecretDrn, SecretSinkKind, SecretUse,
    SecretUseForm, SecretUseProposal,
};
use dekopon_policy::SecretSelection;
use tracing::Instrument as _;

use crate::{
    AuditEvent, AuthenticatedContext, Broker, CapabilityDecision, ConstraintSet, CredentialFailure,
    EvaluatedDecision, LoginFailure, Refusal, SecretUseBinding, actor_id, broker_stopping,
    credentials::{CommandLogin, SelectedSecret},
    decision_authority, denial_reason, determined_refusal, emit_audit_event, joined, mark_fault,
    warn_unusable_secret,
};

const NO_MAIL_ADDRESS: &str = "no-mail-address";
const NEEDS_NAME: &str = "name a login with --secret";
const NEEDS_RUNNER: &str =
    "no default login for the runner: name the runner's secret with --secret";
const LEAVE_OUT: &str = "; this command has a default login: leave out `--secret` to use it";

fn told(code: &str, capability: &CapabilityId, sentence: String) -> ProviderFailureDetail {
    ProviderFailureDetail::new(code, &pre_execution_denial(capability.as_str(), sentence))
}

fn missing_login<'a>(
    sentence: &str,
    capability: &CapabilityId,
    listed: impl IntoIterator<Item = &'a SecretDrn>,
    policy_ids: Vec<String>,
) -> Refusal {
    Refusal {
        detail: Some(Box::new(told(
            SECRET_UNBOUND,
            capability,
            sentence.to_owned(),
        ))),
        secrets: listed.into_iter().cloned().collect(),
        ..determined_refusal(SECRET_UNBOUND, policy_ids)
    }
}

fn naming(refusal: Refusal, secret_use: Option<&SecretUse>) -> Refusal {
    match secret_use {
        Some(secret_use) if refusal.secrets.is_empty() => Refusal {
            secrets: vec![secret_use.secret.clone()],
            ..refusal
        },
        Some(_) | None => refusal,
    }
}

pub(crate) fn drns(secrets: &[SecretDrn]) -> Option<String> {
    joined(&secrets.iter().map(ToString::to_string).collect::<Vec<_>>())
}

enum LoginOutcome<'a> {
    Unbound,
    Decided(&'a EvaluatedDecision),
}

pub(crate) struct LoginUse<'a> {
    pub(crate) context: &'a AuthenticatedContext,
    pub(crate) invocation: &'a InvocationId,
    pub(crate) capability: &'a CapabilityId,
    pub(crate) set: &'a ConstraintSet,
    pub(crate) nth: u32,
}

pub(crate) struct LoginDesk<'a> {
    pub(crate) broker: &'a Broker,
    pub(crate) context: &'a AuthenticatedContext,
    pub(crate) invocation: &'a InvocationId,
    pub(crate) capability: &'a CapabilityId,
    pub(crate) set: &'a ConstraintSet,
    pub(crate) defaults: &'a [&'a SecretUseBinding],
    pub(crate) listed: &'a BTreeSet<SecretDrn>,
    pub(crate) egress_profile: Option<&'a SecretDrn>,
    pub(crate) work: WorkByHost,
}

impl LoginDesk<'_> {
    // One login is decided and resolved at most once a call, however many requests spend it.
    pub(crate) async fn serve(self, mut requests: Receiver<LoginRequest>) -> Infallible {
        let mut picked = BTreeMap::new();
        let mut nth = 0_u32;
        while let Some(request) = requests.recv().await {
            nth = nth.saturating_add(1);
            let login = self.pick(&request, nth, &mut picked).await;
            request.answer(login);
        }
        std::future::pending().await
    }

    fn login_use(&self, nth: u32) -> LoginUse<'_> {
        LoginUse {
            context: self.context,
            invocation: self.invocation,
            capability: self.capability,
            set: self.set,
            nth,
        }
    }

    async fn pick(
        &self,
        request: &LoginRequest,
        nth: u32,
        picked: &mut BTreeMap<String, HostLogin>,
    ) -> Result<HostLogin, LoginRefusal> {
        let host = request.host();
        let Some(binding) = self.defaults.iter().find(|binding| {
            binding
                .allowed_hosts
                .iter()
                .any(|allowed| request.reaches(allowed))
        }) else {
            self.broker.record_unbound_host(
                &self.login_use(nth),
                self.listed.iter().cloned().collect(),
                &host,
            );
            return Err(LoginRefusal::Unbound { host });
        };
        let login = if let Some(login) = picked.get(&binding.binding_id) {
            login.clone()
        } else {
            let span = login_span(
                self.context.actor(),
                self.capability,
                &host,
                binding.secret.as_str(),
            );
            self.open(binding, nth)
                .instrument(span)
                .await
                .inspect(|login| {
                    picked.insert(binding.binding_id.clone(), login.clone());
                })?
        };
        let work_login = (!binding.sends_nothing()).then(|| binding.secret.clone());
        // A job starts only once the gateway can match a Stop to it.
        self.work.settle(work_login).await.map_err(|error| {
            tracing::debug!(
                event = "broker_work_undeclared",
                invocation = %self.invocation,
                %error,
                "broker.work.undeclared"
            );
            LoginRefusal::Failed(UnusableLogin {
                code: "work-undeclared",
                detail: None,
            })
        })?;
        Ok(login)
    }

    async fn open(&self, binding: &SecretUseBinding, nth: u32) -> Result<HostLogin, LoginRefusal> {
        let span = tracing::Span::current();
        let decision = self.broker.authorize_secret_sink(
            self.context,
            self.capability,
            self.set,
            (&binding.secret, binding.sink),
            SecretSelection::Default,
        );
        self.broker.record_login(
            &self.login_use(nth),
            vec![binding.secret.clone()],
            Some(binding.sink),
            &LoginOutcome::Decided(&decision),
        );
        if !decision.allowed {
            if decision.errors_present {
                dekopon_core::warn_event!(
                    event: "broker_policy_evaluation_error",
                    class: "policy-error",
                    invocation = %self.invocation,
                    policy.target = "secret"
                );
            }
            span.record("outcome", SECRET_DENIED);
            return Err(LoginRefusal::Closed);
        }
        let grant = self.broker.secrets.grant(binding);
        let resolved = async {
            let credential = self
                .broker
                .resolve_credential(
                    self.context,
                    self.invocation,
                    self.capability,
                    binding.secret_use().as_ref(),
                    Some(&grant),
                )
                .await?;
            self.broker
                .attach_egress_push(self.capability, self.egress_profile, None, credential)
                .await
        }
        .await;
        match resolved {
            Ok(credential) => {
                span.record("outcome", "allowed");
                Ok(match credential {
                    Some(credential) => HostLogin::Credential(Box::new(credential)),
                    None => HostLogin::Nothing(Box::new(grant)),
                })
            }
            Err(error) => {
                let failure = credential_failure(error, self.invocation);
                span.record("outcome", failure.code);
                mark_fault(&span, failure.code);
                Err(LoginRefusal::Failed(failure))
            }
        }
    }
}

fn login_span(actor: &Actor, capability: &CapabilityId, host: &str, secret: &str) -> tracing::Span {
    tracing::info_span!(
        "broker.login",
        secret,
        agent = actor_id(actor),
        capability = %capability,
        server.address = host,
        outcome = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
    )
}

pub(crate) fn credential_failure(
    error: CredentialFailure,
    invocation: &InvocationId,
) -> UnusableLogin {
    let (code, detail) = match error {
        CredentialFailure::Resolution { secret, source } => {
            dekopon_core::warn_event!(
                event: "broker_secret_resolution_failed",
                class: source.category,
                error: &source,
                secret = %secret,
                invocation = %invocation
            );
            ("secret-resolution", Some(source.failure.detail()))
        }
        CredentialFailure::Binding => ("secret-authorization", None),
        CredentialFailure::NoMailAddress(source) => (
            NO_MAIL_ADDRESS,
            Some(ProviderFailureDetail::new(
                NO_MAIL_ADDRESS,
                &source.to_string(),
            )),
        ),
        CredentialFailure::Stopping => ("broker-stopping", Some(broker_stopping())),
        CredentialFailure::Preconditions(detail) => ("vm-precondition-failed", Some(detail)),
        CredentialFailure::Material { secret, source } => {
            warn_unusable_secret(&secret, &source, invocation);
            ("secret-credential", Some(LoginFailure::Permanent.detail()))
        }
        CredentialFailure::Egress(source) => {
            dekopon_core::warn_event!(
                event: "broker_egress_push_failed",
                class: source.category(),
                error: &source,
                invocation = %invocation,
                profile = source.profile().map(SecretDrn::as_str)
            );
            let detail = if source.profile().is_some() {
                LoginFailure::Permanent.detail()
            } else {
                ProviderFailureDetail::new(source.category(), &source.to_string())
            };
            (source.category(), Some(detail))
        }
    };
    UnusableLogin { code, detail }
}

impl Broker {
    pub(crate) fn command_login(
        &self,
        actor: &Actor,
        capability: &CapabilityId,
        proposal: Option<SecretUseProposal>,
    ) -> (CommandLogin<'_>, Option<SecretUse>) {
        let preconditions = match proposal.map(SecretUseProposal::named) {
            Some(Ok(named)) => return (CommandLogin::Named, Some(named)),
            Some(Err(preconditions)) => Some(preconditions),
            None => None,
        };
        let login = self.unnamed_login(actor, capability);
        let Some(preconditions) = preconditions else {
            let secret_use = match &login {
                CommandLogin::One { binding, .. } => binding.secret_use(),
                CommandLogin::Named
                | CommandLogin::Anonymous
                | CommandLogin::ByHost { .. }
                | CommandLogin::Unbound(_)
                | CommandLogin::NeedsName(_)
                | CommandLogin::NeedsRunner(_) => None,
            };
            return (login, secret_use);
        };
        match login {
            CommandLogin::One { binding, .. } if binding.sink == SecretSinkKind::HttpBearer => {
                let secret_use = SecretUse {
                    secret: binding.secret.clone(),
                    form: SecretUseForm::VmPreconditions { preconditions },
                };
                (login, Some(secret_use))
            }
            CommandLogin::One { listed, .. }
            | CommandLogin::ByHost { listed, .. }
            | CommandLogin::Unbound(listed)
            | CommandLogin::NeedsName(listed) => (CommandLogin::NeedsRunner(Some(listed)), None),
            CommandLogin::Named | CommandLogin::Anonymous | CommandLogin::NeedsRunner(_) => {
                (CommandLogin::NeedsRunner(None), None)
            }
        }
    }

    pub fn check_login(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        proposal: Option<SecretUseProposal>,
        decision: &mut CapabilityDecision,
    ) -> Result<(), Refusal> {
        let (login, secret_use) = self.command_login(context.actor(), capability, proposal);
        match &login {
            CommandLogin::ByHost { bindings, .. } => {
                self.one_open_login(context, capability, bindings, decision)
            }
            CommandLogin::Named
            | CommandLogin::Anonymous
            | CommandLogin::One { .. }
            | CommandLogin::Unbound(_)
            | CommandLogin::NeedsName(_)
            | CommandLogin::NeedsRunner(_) => self
                .bind_login(context, capability, secret_use.as_ref(), &login, decision)
                .map_err(|refusal| naming(refusal, secret_use.as_ref())),
        }
    }

    fn one_open_login(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        bindings: &[&SecretUseBinding],
        decision: &CapabilityDecision,
    ) -> Result<(), Refusal> {
        let mut policy_ids = decision.policy_ids.clone();
        for binding in bindings {
            let evaluated = self.authorize_secret_sink(
                context,
                capability,
                &decision.set,
                (&binding.secret, binding.sink),
                SecretSelection::Default,
            );
            if evaluated.allowed {
                return Ok(());
            }
            policy_ids.extend(evaluated.policy.determining_policy_ids);
        }
        policy_ids.sort();
        policy_ids.dedup();
        Err(Refusal {
            detail: Some(Box::new(told(
                SECRET_DENIED,
                capability,
                LOGIN_CLOSED.to_owned(),
            ))),
            secrets: bindings
                .iter()
                .map(|binding| binding.secret.clone())
                .collect(),
            ..determined_refusal(SECRET_DENIED, policy_ids)
        })
    }

    pub(crate) fn bind_login(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        secret_use: Option<&SecretUse>,
        login: &CommandLogin<'_>,
        decision: &mut CapabilityDecision,
    ) -> Result<(), Refusal> {
        match login {
            CommandLogin::Unbound(listed) => Err(missing_login(
                LOGIN_UNBOUND,
                capability,
                *listed,
                decision.policy_ids.clone(),
            )),
            CommandLogin::NeedsName(listed) => Err(missing_login(
                NEEDS_NAME,
                capability,
                *listed,
                decision.policy_ids.clone(),
            )),
            CommandLogin::NeedsRunner(listed) => Err(missing_login(
                NEEDS_RUNNER,
                capability,
                listed.iter().copied().flatten(),
                decision.policy_ids.clone(),
            )),
            CommandLogin::Named
            | CommandLogin::Anonymous
            | CommandLogin::One { .. }
            | CommandLogin::ByHost { .. } => {
                self.bind_secret_use(context, capability, decision, secret_use)
            }
        }
    }

    pub(crate) fn closed_login(
        &self,
        actor: &Actor,
        capability: &CapabilityId,
        selected: &SelectedSecret<'_>,
    ) -> ProviderFailureDetail {
        let mut sentence = LOGIN_CLOSED.to_owned();
        let has_default = match selected.selection {
            SecretSelection::Proposed => match self.unnamed_login(actor, capability) {
                CommandLogin::One { .. } | CommandLogin::ByHost { .. } => true,
                CommandLogin::Named
                | CommandLogin::Anonymous
                | CommandLogin::Unbound(_)
                | CommandLogin::NeedsName(_)
                | CommandLogin::NeedsRunner(_) => false,
            },
            SecretSelection::Default | SecretSelection::Egress => false,
        };
        if has_default {
            sentence.push_str(LEAVE_OUT);
        }
        told(SECRET_DENIED, capability, sentence)
    }

    pub(crate) fn record_unbound_grant(
        &self,
        login_use: &LoginUse<'_>,
        login: &CommandLogin<'_>,
        host: &str,
    ) {
        let secrets = match login {
            CommandLogin::One { listed, .. } => listed.iter().cloned().collect(),
            CommandLogin::Named => login_use
                .set
                .constraints
                .secret_use
                .iter()
                .map(|grant| grant.secret.clone())
                .collect(),
            CommandLogin::ByHost { .. }
            | CommandLogin::Anonymous
            | CommandLogin::Unbound(_)
            | CommandLogin::NeedsName(_)
            | CommandLogin::NeedsRunner(_) => return,
        };
        self.record_unbound_host(login_use, secrets, host);
    }

    fn record_unbound_host(&self, login: &LoginUse<'_>, secrets: Vec<SecretDrn>, host: &str) {
        let named = drns(&secrets).unwrap_or_default();
        let span = login_span(login.context.actor(), login.capability, host, &named);
        span.record("outcome", SECRET_UNBOUND);
        span.in_scope(|| self.record_login(login, secrets, None, &LoginOutcome::Unbound));
    }

    fn record_login(
        &self,
        login: &LoginUse<'_>,
        secrets: Vec<SecretDrn>,
        secret_sink: Option<SecretSinkKind>,
        outcome: &LoginOutcome<'_>,
    ) {
        let LoginUse {
            context,
            invocation,
            capability,
            set,
            nth,
        } = login;
        let decision = match outcome {
            LoginOutcome::Unbound => None,
            LoginOutcome::Decided(decision) => Some(decision),
        };
        let mut authority = decision_authority(
            context,
            self.identities.principal_kind(context.principal()),
            decision.and_then(|decision| decision.space.clone()),
        );
        authority.github_denial = decision.and_then(|decision| decision.github_denial.clone());
        let reason = match outcome {
            LoginOutcome::Unbound => Some(SECRET_UNBOUND),
            LoginOutcome::Decided(decision) => {
                (!decision.allowed).then(|| denial_reason(decision, SECRET_DENIED))
            }
        };
        emit_audit_event(&AuditEvent::Decision {
            authority,
            invocation: (*invocation).clone(),
            principal: Some(context.principal().clone()),
            actor: Some(context.actor().clone()),
            via: context.via().cloned(),
            attested_subject: context.attested_subject().cloned(),
            capability: (*capability).clone(),
            secrets,
            secret_sink,
            provider: Some(set.provider.clone()),
            authorized_by: Some(self.broker_principal.clone()),
            decision_id: format!("login-{invocation}-{nth}"),
            policy_ids: decision
                .map(|decision| decision.determining_policy_ids.clone())
                .unwrap_or_default(),
            policy_error_ids: decision
                .map(|decision| decision.erroring_policy_ids.clone())
                .unwrap_or_default(),
            policy_errors_present: decision.map(|decision| decision.errors_present),
            decision_point: "secret.use".to_owned(),
            policy_digest: Some(self.policy_digest.clone()),
            allowed: reason.is_none(),
            reason: reason.map(str::to_owned),
            storage_scope_commitment: None,
            storage: None,
        });
    }
}
