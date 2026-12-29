use std::sync::Arc;

use dekopon_broker_host::{
    AssertionScope, HttpHeader, HttpRequest, HttpRequestFacts, RequestAuthorizer, RequestRules,
};
use dekopon_broker_protocol::{AskedRequest, Attestation, SendQuestion};
use dekopon_capability::{ChatSlotValues, HttpConstraints, SecretUseGrant};
use dekopon_core::{CapabilityId, InvocationId, SecretUse};
use thiserror::Error;

use crate::{
    AttestorGrant, AuthenticatedContext, Broker, SecretUseBinding,
    credentials::{CommandKind, CommandLogin},
    logins::{LoginNaming, credential_failure},
    policy_facts,
};

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("a provider may ask only about its own capabilities")]
pub struct ForeignCapability;

struct Sender {
    http: HttpConstraints,
    secret: SecretUseGrant,
    assertion: Option<AssertionScope>,
    slots: ChatSlotValues,
    authorizer: RequestAuthorizer,
}

impl Broker {
    pub fn would_pass(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        claim: &Attestation,
        invocation: &InvocationId,
        question: SendQuestion,
    ) -> Result<Vec<bool>, ForeignCapability> {
        let SendQuestion {
            provider,
            capability,
            requests,
        } = question;
        if !self
            .registry
            .capabilities()
            .any(|(owner, declared)| *owner == provider && declared.id == capability)
        {
            return Err(ForeignCapability);
        }
        let (context, refusal) = self.resolve_context(peer, grant, claim);
        let (senders, reason) = match refusal {
            Some(refusal) => (Vec::new(), Some(refusal.reason)),
            None => self.senders(&context, invocation, &capability),
        };
        let asked = requests.len();
        let ceilings = self.registry.http_ceilings();
        let rules = senders
            .iter()
            .map(|sender| RequestRules {
                grant: &sender.http,
                secret: Some(&sender.secret),
                logins: &[],
                assertion: sender.assertion.as_ref(),
                slots: &sender.slots,
                ceilings: &ceilings,
                authorizer: Some(&sender.authorizer),
            })
            .collect::<Vec<_>>();
        let passes = requests
            .into_iter()
            .enumerate()
            .map(|(index, request)| {
                let request = native(request);
                rules
                    .iter()
                    .any(|rules| match rules.check(request.clone()) {
                        Ok(()) => true,
                        Err(error) => {
                            tracing::debug!(
                                event = "broker_request_would_not_pass",
                                invocation = %invocation,
                                capability = %capability,
                                secret = rules.secret.map(|grant| grant.secret.as_str()),
                                index,
                                %error,
                                "broker.request.would.not.pass"
                            );
                            false
                        }
                    })
            })
            .collect::<Vec<_>>();
        tracing::info!(
            event = "broker_requests_asked",
            invocation = %invocation,
            capability = %capability,
            provider = %provider,
            principal = %context.principal(),
            agent = %claim.agent,
            asked,
            passed = passes.iter().filter(|passed| **passed).count(),
            reason,
            "broker.requests.asked"
        );
        Ok(passes)
    }

    fn senders(
        &self,
        context: &AuthenticatedContext,
        invocation: &InvocationId,
        capability: &CapabilityId,
    ) -> (Vec<Sender>, Option<&'static str>) {
        let bindings = match self.unnamed_login(context, capability, CommandKind::Http) {
            CommandLogin::One { binding, .. } | CommandLogin::LonePick(binding) => vec![binding],
            CommandLogin::ByHost { bindings, .. } => bindings,
            CommandLogin::Named
            | CommandLogin::Anonymous
            | CommandLogin::Unbound(_)
            | CommandLogin::NeedsName { .. }
            | CommandLogin::NeedsRunner { .. } => Vec::new(),
        };
        let logins = bindings
            .into_iter()
            .filter_map(SecretUseBinding::secret_use)
            .collect::<Vec<_>>();
        // A send without a credential is allowed out, and the store it reaches refuses it.
        let mut reason = logins.is_empty().then_some("no-credential");
        let mut senders = Vec::with_capacity(logins.len());
        for login in &logins {
            match self.sender(context, invocation, capability, login) {
                Ok(sender) => senders.push(sender),
                Err(refused) => reason = reason.or(Some(refused)),
            }
        }
        (senders, reason)
    }

    fn sender(
        &self,
        context: &AuthenticatedContext,
        invocation: &InvocationId,
        capability: &CapabilityId,
        secret_use: &SecretUse,
    ) -> Result<Sender, &'static str> {
        let mut decision = self
            .authorize_invocation(context, capability, None)
            .map_err(|refusal| refusal.reason)?;
        self.bind_secret_use(
            context,
            capability,
            &mut decision,
            Some(secret_use),
            LoginNaming::Unnamed,
        )
        .map_err(|refusal| refusal.reason)?;
        if let Some(egress) = self.egress_decision(context, capability, &decision.set)
            && !egress.decision.allowed
        {
            return Err(egress.denial());
        }
        let policy = self.request_policy(context, decision.set.policy_target(capability, None));
        let constraints = decision.set.constraints;
        let (Some(http), Some(secret)) = (constraints.http, constraints.secret_use) else {
            return Err("no-http");
        };
        let assertion = self
            .secrets
            .resolver
            .signed_login(&secret_use.secret)
            .map(|login| {
                self.attested_caller(
                    context,
                    invocation,
                    capability,
                    (&secret, &secret_use.form),
                    login,
                )
                .map(|caller| caller.requests)
            })
            .transpose()
            .map_err(|failure| credential_failure(failure, invocation).code)?;
        Ok(Sender {
            http,
            secret,
            assertion,
            slots: decision.slots,
            authorizer: Arc::new(move |facts: HttpRequestFacts| {
                policy.decide(policy_facts(facts)).verdict()
            }),
        })
    }
}

fn native(request: AskedRequest) -> HttpRequest {
    HttpRequest {
        method: request.method,
        uri: request.url,
        headers: request
            .headers
            .into_iter()
            .map(|(name, value)| HttpHeader {
                name,
                value: value.into_bytes(),
            })
            .collect(),
        body: request.body.into_bytes(),
    }
}
