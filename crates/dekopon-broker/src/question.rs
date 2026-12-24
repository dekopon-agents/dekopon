use std::sync::Arc;

use dekopon_broker_host::{
    AssertionScope, HttpHeader, HttpRequest, HttpRequestFacts, RequestAuthorizer, RequestRules,
};
use dekopon_broker_protocol::{AskedRequest, Attestation, SendQuestion};
use dekopon_capability::{ChatSlotValues, HttpConstraints, SecretUseGrant};
use dekopon_core::{CapabilityId, InvocationId};
use thiserror::Error;

use crate::{AttestorGrant, AuthenticatedContext, Broker, policy_facts};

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
        let sender = match refusal {
            Some(refusal) => Err(refusal.reason),
            None => self.sender(&context, invocation, &capability),
        };
        let asked = requests.len();
        let passes = match &sender {
            Ok(sender) => {
                let ceilings = self.registry.http_ceilings();
                let rules = RequestRules {
                    grant: &sender.http,
                    secret: Some(&sender.secret),
                    assertion: sender.assertion.as_ref(),
                    slots: &sender.slots,
                    ceilings: &ceilings,
                    authorizer: Some(&sender.authorizer),
                };
                requests
                    .into_iter()
                    .enumerate()
                    .map(|(index, request)| match rules.check(native(request)) {
                        Ok(()) => true,
                        Err(error) => {
                            tracing::debug!(
                                event = "broker_request_would_not_pass",
                                invocation = %invocation,
                                capability = %capability,
                                index,
                                %error,
                                "broker.request.would.not.pass"
                            );
                            false
                        }
                    })
                    .collect()
            }
            Err(_) => vec![false; asked],
        };
        tracing::info!(
            event = "broker_requests_asked",
            invocation = %invocation,
            capability = %capability,
            provider = %provider,
            principal = %context.principal(),
            agent = %claim.agent,
            asked,
            passed = passes.iter().filter(|passed| **passed).count(),
            reason = sender.err(),
            "broker.requests.asked"
        );
        Ok(passes)
    }

    fn sender(
        &self,
        context: &AuthenticatedContext,
        invocation: &InvocationId,
        capability: &CapabilityId,
    ) -> Result<Sender, &'static str> {
        let mut decision = self
            .authorize_invocation(context, capability)
            .map_err(|refusal| refusal.reason)?;
        // A send without a credential is allowed out, and the store it reaches refuses it.
        let proposal = self
            .secret_use_or_default(context.actor(), capability, None)
            .ok_or("no-credential")?;
        self.bind_secret_use(context, capability, &mut decision, Some(&proposal))
            .map_err(|refusal| refusal.reason)?;
        if let Some(egress) = self.egress_decision(context, capability, &decision.set)
            && !egress.decision.allowed
        {
            return Err(egress.denial());
        }
        let policy = self.request_policy(context, capability, &decision.set);
        let constraints = decision.set.constraints;
        let (Some(http), Some(secret)) = (constraints.http, constraints.secret_use) else {
            return Err("no-http");
        };
        let assertion = self
            .secrets
            .resolver
            .control_operations(proposal.secret())
            .map(|operations| {
                self.control_scope(context, invocation, capability, &secret, operations)
                    .ok_or("secret-authorization")?;
                AssertionScope::try_from(&secret).map_err(|_invalid| "secret-authorization")
            })
            .transpose()?;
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
