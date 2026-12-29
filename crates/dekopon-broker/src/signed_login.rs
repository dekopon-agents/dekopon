use std::{collections::BTreeMap, sync::Arc};

use dekopon_broker_host::{AssertionScope, BoundCredential, TokenExchange};
use dekopon_broker_protocol::{
    ChatScopeClaim,
    gateway_control::{ConfirmedKey, Scope},
};
use dekopon_capability::SecretUseGrant;
use dekopon_core::{Actor, AgentId, CapabilityId, InvocationId, SecretSinkKind, SecretUseForm};

use crate::{AuthenticatedContext, Broker, CONSOLE_SMOKE_TRANSPORT, CredentialFailure};

#[derive(Clone)]
pub struct SignedLogin {
    pub operations: Arc<BTreeMap<String, Arc<str>>>,
    pub exchange: Option<Arc<TokenExchange>>,
}

pub(crate) struct AttestedCaller {
    operation: Arc<str>,
    scope: Scope,
    exchange: Option<Arc<TokenExchange>>,
    pub(crate) requests: AssertionScope,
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
        (grant, form): (&SecretUseGrant, &SecretUseForm),
        login: &SignedLogin,
    ) -> Result<AttestedCaller, CredentialFailure> {
        let (operation, scope) = self
            .control_scope(context, invocation, capability, grant, &login.operations)
            .ok_or(CredentialFailure::Binding)?;
        let requests = match form {
            SecretUseForm::AwsSigV4 { service, region } => AssertionScope::aws(service, region),
            SecretUseForm::HttpBearer
            | SecretUseForm::HttpBasic { .. }
            | SecretUseForm::HttpHeader
            | SecretUseForm::HttpBot
            | SecretUseForm::VmPreconditions { .. } => AssertionScope::try_from(grant),
        }
        .map_err(|source| CredentialFailure::material(&grant.secret, source))?;
        Ok(AttestedCaller {
            operation,
            exchange: login.exchange.clone(),
            scope,
            requests,
        })
    }
}

impl AttestedCaller {
    pub(crate) fn credential(self, key: ConfirmedKey, grant: &SecretUseGrant) -> BoundCredential {
        let Self {
            operation,
            exchange,
            scope,
            requests,
        } = self;
        let exchange =
            exchange.map(|source| source.bind(grant, scope.principal.clone(), scope.agent.clone()));
        let web_identity = grant.sink == SecretSinkKind::AwsSigV4;
        let issue = Arc::new(move |origin: &str, window, body_sha256| {
            let issued = if web_identity {
                key.sign_web_identity(origin, &operation, &scope, window)
            } else {
                key.sign_http(origin, &operation, &scope, window, body_sha256)
            };
            match issued {
                Ok(token) => Some(token),
                Err(error) => {
                    dekopon_core::warn_event!(
                        event: "gateway_control_signing_failed",
                        class: "signing",
                        error: &error
                    );
                    None
                }
            }
        });
        BoundCredential::attested_bearer(grant, requests, issue, exchange)
    }
}
