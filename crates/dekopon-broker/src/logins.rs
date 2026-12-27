use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
};

use dekopon_broker_host::{
    AskedLogin, HostLogin, LOGIN_CLOSED, LOGIN_UNBOUND, LoginRefusal, LoginRequest, RequestDenial,
    SECRET_DENIED, SECRET_UNBOUND, UnusableLogin, WorkByHost,
};
use dekopon_broker_protocol::pre_execution_denial;
use dekopon_concurrency::Receiver;
use dekopon_core::{
    Actor, CapabilityId, InvocationId, ProviderFailureDetail, ProviderId, SecretDrn,
    SecretSinkKind, SecretUse, SecretUseForm, SecretUseProposal,
};
use dekopon_policy::SecretSelection;
use tracing::Instrument as _;

use crate::{
    AuditEvent, AuthenticatedContext, Broker, CapabilityDecision, ConstraintSet, CredentialFailure,
    EvaluatedDecision, LoginFailure, Refusal, SecretUseBinding, actor_id, broker_stopping,
    credentials::{CommandKind, CommandLogin},
    decision_authority, denial_reason, determined_refusal, emit_audit_event, joined, mark_fault,
    warn_unusable_secret,
};

const NEEDS_NAME: &str = "name a login with --secret";
const NEEDS_RUNNER: &str =
    "no default login for the runner: name the runner's secret with --secret";

pub(crate) fn told(
    code: &str,
    capability: &CapabilityId,
    sentence: String,
) -> ProviderFailureDetail {
    ProviderFailureDetail::new(code, &pre_execution_denial(capability.as_str(), sentence))
}

fn missing_login<'a>(
    sentence: String,
    capability: &CapabilityId,
    listed: impl IntoIterator<Item = &'a SecretDrn>,
    policy_ids: Vec<String>,
) -> Refusal {
    Refusal {
        detail: Some(Box::new(told(SECRET_UNBOUND, capability, sentence))),
        secrets: listed.into_iter().cloned().collect(),
        ..determined_refusal(SECRET_UNBOUND, policy_ids)
    }
}

fn among(sentence: &str, open: &[&SecretDrn]) -> String {
    if open.is_empty() {
        return sentence.to_owned();
    }
    let open = open.iter().map(|secret| secret.as_str());
    format!("{sentence}: {}", open.collect::<Vec<_>>().join(", "))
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LoginNaming {
    Named,
    Unnamed,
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
        let work_login = binding.secret.clone();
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
                .attach_egress_push(self.capability, self.egress_profile, credential)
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
    pub(crate) fn login_open(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
        binding: &SecretUseBinding,
        selection: SecretSelection,
    ) -> bool {
        let decision = self.authorize_secret_sink(
            context,
            capability,
            set,
            (&binding.secret, binding.sink),
            selection,
        );
        if decision.errors_present {
            tracing::debug!(
                event = "broker_login_policy_error",
                secret = %binding.secret,
                %capability,
                policy.error_ids = joined(&decision.erroring_policy_ids),
                "broker.login.policy_error"
            );
        }
        decision.allowed
    }

    pub(crate) fn unnamed_login(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        kind: CommandKind,
    ) -> CommandLogin<'_> {
        let Some((set, list)) = self.constraints.get(capability).and_then(|set| {
            Some((
                set,
                self.constraints.listed(context.actor(), &set.provider)?,
            ))
        }) else {
            return CommandLogin::Anonymous;
        };
        let listed = self.secrets.unnamed_login(list, capability, set);
        let closed = |binding: &SecretUseBinding| {
            !self.login_open(context, capability, set, binding, SecretSelection::Default)
        };
        let picks = self.secrets.sendable_picks(list, capability, kind);
        let no_default_open = !picks.is_empty()
            && match &listed {
                CommandLogin::NeedsName { .. } => true,
                CommandLogin::One { binding, .. } => closed(binding),
                CommandLogin::ByHost { bindings, .. } => {
                    bindings.iter().all(|binding| closed(binding))
                }
                CommandLogin::Named
                | CommandLogin::Anonymous
                | CommandLogin::LonePick(_)
                | CommandLogin::Unbound(_)
                | CommandLogin::NeedsRunner { .. } => false,
            };
        if !no_default_open {
            return listed;
        }
        let open = picks
            .into_iter()
            .filter(|binding| {
                self.login_open(context, capability, set, binding, SecretSelection::Proposed)
            })
            .collect::<Vec<_>>();
        match open.as_slice() {
            [] => listed,
            [only] => CommandLogin::LonePick(only),
            [_, ..] => CommandLogin::NeedsName {
                listed: &list.pick,
                open: open.iter().map(|binding| &binding.secret).collect(),
            },
        }
    }

    pub(crate) fn command_login(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        proposal: Option<SecretUseProposal>,
    ) -> (CommandLogin<'_>, Option<SecretUse>) {
        let preconditions = match proposal.map(SecretUseProposal::named) {
            Some(Ok(named)) => {
                return match self.named_anonymous(context, capability, &named) {
                    Some(login) => (login, None),
                    None => (CommandLogin::Named, Some(named)),
                };
            }
            Some(Err(preconditions)) => Some(preconditions),
            None => None,
        };
        let Some(preconditions) = preconditions else {
            let login = self.unnamed_login(context, capability, CommandKind::Http);
            let secret_use = match &login {
                CommandLogin::One { binding, .. } | CommandLogin::LonePick(binding) => {
                    binding.secret_use()
                }
                CommandLogin::Named
                | CommandLogin::Anonymous
                | CommandLogin::ByHost { .. }
                | CommandLogin::Unbound(_)
                | CommandLogin::NeedsName { .. }
                | CommandLogin::NeedsRunner { .. } => None,
            };
            return (login, secret_use);
        };
        let login = self.unnamed_login(context, capability, CommandKind::Vm);
        let (listed, open) = match login {
            CommandLogin::One { binding, .. } | CommandLogin::LonePick(binding)
                if CommandKind::Vm.sends(binding) =>
            {
                let secret_use = SecretUse {
                    secret: binding.secret.clone(),
                    form: SecretUseForm::VmPreconditions { preconditions },
                };
                return (login, Some(secret_use));
            }
            CommandLogin::NeedsName { listed, open } => (Some(listed), open),
            CommandLogin::One { listed, .. }
            | CommandLogin::ByHost { listed, .. }
            | CommandLogin::Unbound(listed) => (Some(listed), Vec::new()),
            CommandLogin::Named
            | CommandLogin::Anonymous
            | CommandLogin::LonePick(_)
            | CommandLogin::NeedsRunner { .. } => (None, Vec::new()),
        };
        (CommandLogin::NeedsRunner { listed, open }, None)
    }

    // Stop names the `sink: none` entry a job started under, and that name never takes a login.
    fn named_anonymous(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        named: &SecretUse,
    ) -> Option<CommandLogin<'_>> {
        match CommandKind::of(Some(named)) {
            CommandKind::Http => {}
            CommandKind::Vm => return None,
        }
        let set = self.constraints.get(capability)?;
        let list = self.constraints.listed(context.actor(), &set.provider)?;
        let binding = self
            .secrets
            .default_bindings(list, capability)
            .into_iter()
            .find(|binding| binding.secret == named.secret && binding.sends_nothing())?;
        self.login_open(context, capability, set, binding, SecretSelection::Default)
            .then(|| CommandLogin::ByHost {
                bindings: vec![binding],
                listed: &list.default,
            })
    }

    // Stop always names the login the work started with: an unnamed cancel could take whichever
    // login is open by then, and end another account's job of the same name.
    #[must_use]
    pub fn stop_login(&self, cancel: &CapabilityId, started: SecretDrn) -> SecretUseProposal {
        self.secrets
            .http_binding(cancel, &started)
            .and_then(SecretUseBinding::proposal)
            .unwrap_or(SecretUseProposal::HttpBearer { secret: started })
    }

    fn login_when_unnamed(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
        kind: CommandKind,
    ) -> Option<String> {
        let word = self.command_of(&set.provider);
        let everywhere = || format!("this chat has a login for {word}");
        let goes = |binding: &SecretUseBinding| {
            kind.sends(binding)
                && self.login_open(context, capability, set, binding, SecretSelection::Default)
        };
        match (self.unnamed_login(context, capability, kind), kind) {
            (CommandLogin::LonePick(_), _) => Some(everywhere()),
            (CommandLogin::One { binding, .. }, _) => goes(binding).then(everywhere),
            (CommandLogin::ByHost { bindings, .. }, CommandKind::Http) => {
                let (open, shut): (Vec<_>, Vec<_>) =
                    bindings.into_iter().partition(|binding| goes(binding));
                if shut.is_empty() {
                    return Some(everywhere());
                }
                let hosts = open.iter().flat_map(|binding| &binding.allowed_hosts);
                let hosts = hosts.map(String::as_str).collect::<Vec<_>>();
                (!hosts.is_empty()).then(|| format!("{} on {}", everywhere(), hosts.join(", ")))
            }
            (CommandLogin::ByHost { .. }, CommandKind::Vm)
            | (
                CommandLogin::Named
                | CommandLogin::Anonymous
                | CommandLogin::Unbound(_)
                | CommandLogin::NeedsName { .. }
                | CommandLogin::NeedsRunner { .. },
                _,
            ) => None,
        }
    }

    // One sentence whether the login is closed, unlisted or unknown, so it never says which exist.
    pub(crate) fn unusable_login(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        secret_use: &SecretUse,
    ) -> String {
        let mut sentence = format!("{} can't be used here", secret_use.secret);
        if let Some(set) = self.constraints.get(capability)
            && let Some(login) =
                self.login_when_unnamed(context, capability, set, CommandKind::of(Some(secret_use)))
        {
            sentence.push_str(&format!(". Leave out --secret: {login}"));
        }
        sentence
    }

    fn command_of<'a>(&'a self, provider: &'a ProviderId) -> &'a str {
        self.registry
            .manifests()
            .find(|manifest| &manifest.id == provider)
            .and_then(|manifest| match manifest.command_words.as_slice() {
                [only] => Some(only.as_str()),
                [] | [_, _, ..] => None,
            })
            .unwrap_or(provider.as_str())
    }

    pub(crate) fn denied_request(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
        (login, kind): (&CommandLogin<'_>, CommandKind),
        denial: &RequestDenial,
    ) -> ProviderFailureDetail {
        let Some(asked) = denial.asked_of_a_login() else {
            return denial.detail("");
        };
        let open = |binding: &&SecretUseBinding, selection| {
            asked.covered_by(&binding.grant())
                && self.login_open(context, capability, set, binding, selection)
        };
        let covering = self
            .constraints
            .listed(context.actor(), &set.provider)
            .into_iter()
            .flat_map(|list| {
                let defaults = self.secrets.default_bindings(list, capability);
                defaults
                    .into_iter()
                    .filter(|binding| {
                        kind.sends(binding) && open(binding, SecretSelection::Default)
                    })
                    .chain(
                        self.secrets
                            .sendable_picks(list, capability, kind)
                            .into_iter()
                            .filter(|binding| open(binding, SecretSelection::Proposed)),
                    )
            })
            .map(|binding| binding.secret.as_str())
            .collect::<Vec<_>>();
        let mut way_on = match (denial.outside_login(), login) {
            (None | Some(AskedLogin::SendsNothing), _)
            | (Some(AskedLogin::Sends(_)), CommandLogin::Named) => String::new(),
            (
                Some(AskedLogin::Sends(_)),
                CommandLogin::Anonymous
                | CommandLogin::One { .. }
                | CommandLogin::LonePick(_)
                | CommandLogin::ByHost { .. }
                | CommandLogin::Unbound(_)
                | CommandLogin::NeedsName { .. }
                | CommandLogin::NeedsRunner { .. },
            ) => ", the login used when you name none".to_owned(),
        };
        match covering.as_slice() {
            [] if denial.outside_login().is_some() => {
                way_on.push_str(". No login you hold for this command covers it.");
            }
            [] => {}
            [only] => way_on.push_str(&format!(". {only} covers it.")),
            several => way_on.push_str(&format!(". {} cover it.", several.join(", "))),
        }
        denial.detail(&way_on)
    }

    pub fn check_login(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        proposal: Option<SecretUseProposal>,
        decision: &mut CapabilityDecision,
    ) -> Result<(), Refusal> {
        let (login, secret_use) = self.command_login(context, capability, proposal);
        match &login {
            CommandLogin::ByHost { bindings, .. } => {
                self.one_open_login(context, capability, bindings, decision)
            }
            CommandLogin::Named
            | CommandLogin::Anonymous
            | CommandLogin::One { .. }
            | CommandLogin::LonePick(_)
            | CommandLogin::Unbound(_)
            | CommandLogin::NeedsName { .. }
            | CommandLogin::NeedsRunner { .. } => self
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
        let mut evaluation = crate::PolicyEvaluation::default();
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
            evaluation.errors_present |= evaluated.errors_present;
            crate::PolicyDenial::merge(&mut evaluation.denial, evaluated.denial);
            crate::merge_space_decision(&mut evaluation.space, evaluated.space);
            evaluation.github_denial = evaluation.github_denial.or(evaluated.github_denial);
            evaluation.cause = evaluation.cause.or(evaluated.policy.refusal);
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
            evaluation: Some(Box::new(evaluation)),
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
        let naming = match login {
            CommandLogin::Unbound(listed) => {
                return Err(missing_login(
                    LOGIN_UNBOUND.to_owned(),
                    capability,
                    *listed,
                    decision.policy_ids.clone(),
                ));
            }
            CommandLogin::NeedsName { listed, open } => {
                return Err(missing_login(
                    among(NEEDS_NAME, open),
                    capability,
                    *listed,
                    decision.policy_ids.clone(),
                ));
            }
            CommandLogin::NeedsRunner { listed, open } => {
                return Err(missing_login(
                    among(NEEDS_RUNNER, open),
                    capability,
                    listed.iter().copied().flatten(),
                    decision.policy_ids.clone(),
                ));
            }
            CommandLogin::Named => LoginNaming::Named,
            CommandLogin::Anonymous
            | CommandLogin::One { .. }
            | CommandLogin::LonePick(_)
            | CommandLogin::ByHost { .. } => LoginNaming::Unnamed,
        };
        self.bind_secret_use(context, capability, decision, secret_use, naming)
    }

    pub(crate) fn record_unbound_grant(
        &self,
        login_use: &LoginUse<'_>,
        login: &CommandLogin<'_>,
        host: &str,
    ) {
        let secrets = match login {
            CommandLogin::One { listed, .. } => listed.iter().cloned().collect(),
            CommandLogin::LonePick(binding) => vec![binding.secret.clone()],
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
            | CommandLogin::NeedsName { .. }
            | CommandLogin::NeedsRunner { .. } => return,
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
        authority.denial = decision.and_then(|decision| decision.denial.clone());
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
            memory: None,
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
