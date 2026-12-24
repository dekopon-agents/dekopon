use std::{collections::BTreeMap, sync::Arc};

use dekopon_broker_host::{AssertionScope, BoundCredential, MailCheck, MailRefusal};
use dekopon_broker_protocol::{
    ChatScopeClaim,
    gateway_control::{
        ConfirmedKey, Scope,
        mail::{MailDomain, MailSender},
    },
};
use dekopon_capability::SecretUseGrant;
use dekopon_core::{Actor, AgentId, CapabilityId, InvocationId};
use dekopon_policy::MailFact;

use crate::{AuthenticatedContext, Broker, CONSOLE_SMOKE_TRANSPORT, CredentialFailure};

#[derive(Clone, Debug)]
pub enum SignedLogin {
    Control(Arc<BTreeMap<String, Arc<str>>>),
    Mail(MailDomain),
}

pub(crate) enum AttestedCaller {
    Control {
        operation: Arc<str>,
        scope: Box<Scope>,
    },
    Mail(MailSender),
}

pub(crate) fn chat_agent(context: &AuthenticatedContext) -> Option<(&ChatScopeClaim, &AgentId)> {
    let chat = context
        .chat_scope()
        .filter(|chat| chat.transport.as_str() != CONSOLE_SMOKE_TRANSPORT)?;
    match context.actor() {
        Actor::Agent { agent } => Some((chat, agent)),
        Actor::Human { .. } | Actor::Service { .. } => None,
    }
}

impl Broker {
    pub(crate) fn attested_caller(
        &self,
        context: &AuthenticatedContext,
        invocation: &InvocationId,
        capability: &CapabilityId,
        grant: &SecretUseGrant,
        login: &SignedLogin,
    ) -> Result<AttestedCaller, CredentialFailure> {
        match login {
            SignedLogin::Control(operations) => self
                .control_scope(context, invocation, capability, grant, operations)
                .map(|(operation, scope)| AttestedCaller::Control {
                    operation,
                    scope: Box::new(scope),
                })
                .ok_or(CredentialFailure::Binding),
            SignedLogin::Mail(domain) => {
                let (_chat, agent) = chat_agent(context).ok_or(CredentialFailure::Binding)?;
                Ok(AttestedCaller::Mail(MailSender::new(
                    agent,
                    context.principal(),
                    domain,
                )?))
            }
        }
    }
}

impl AttestedCaller {
    pub(crate) fn requests(
        &self,
        grant: &SecretUseGrant,
    ) -> Result<AssertionScope, CredentialFailure> {
        match self {
            Self::Control { .. } => AssertionScope::try_from(grant),
            Self::Mail(sender) => AssertionScope::mail(grant, mail_check(sender.clone())),
        }
        .map_err(|source| CredentialFailure::material(&grant.secret, source))
    }

    pub(crate) fn credential(
        self,
        key: ConfirmedKey,
        grant: &SecretUseGrant,
    ) -> Result<BoundCredential, CredentialFailure> {
        let requests = self.requests(grant)?;
        let kind = match &self {
            Self::Control { .. } => "gateway-control",
            Self::Mail(_) => "mail",
        };
        let issue = Arc::new(move |origin: &str, window, body_sha256| {
            let signed = match &self {
                Self::Control { operation, scope } => {
                    key.sign_http(origin, operation, scope, window, body_sha256)
                }
                Self::Mail(sender) => key.sign_mail(origin, sender, window),
            };
            match signed {
                Ok(token) => Some(token),
                Err(error) => {
                    dekopon_core::warn_event!(
                        event: "gateway_control_signing_failed",
                        class: "signing",
                        error: &error,
                        login = kind
                    );
                    None
                }
            }
        });
        Ok(BoundCredential::attested_bearer(grant, requests, issue))
    }
}

fn mail_check(sender: MailSender) -> MailCheck {
    Arc::new(move |content_type, body| {
        let own = sender.address();
        match MailFact::posted(content_type, body) {
            Some(MailFact::To { from, .. }) if from != own => Err(MailRefusal::From {
                own: own.to_owned(),
                from,
            }),
            Some(MailFact::To { envelope_from, .. }) if envelope_from != own => {
                Err(MailRefusal::Envelope {
                    own: own.to_owned(),
                    mail_from: envelope_from,
                })
            }
            Some(MailFact::Opaque(reason)) => Err(MailRefusal::Opaque {
                reason: reason.label(),
            }),
            Some(MailFact::To { .. }) | None => Ok(()),
        }
    })
}
