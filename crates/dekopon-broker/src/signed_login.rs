use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dekopon_broker_host::{AssertionScope, BoundCredential, TokenExchange};
use dekopon_broker_protocol::{
    Attestation, ChatScopeClaim, TraceParent,
    aws::{AwsHeaders, AwsRefusal, AwsTarget},
    gateway_control::{ConfirmedKey, Scope},
};
use dekopon_capability::SecretUseGrant;
use dekopon_core::{
    Actor, AgentId, CapabilityId, InvocationId, SecretDrn, SecretSinkKind, SecretUseForm,
};

use dekopon_policy::{PolicyTarget, SecretSelection};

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

pub(crate) fn scope(context: &AuthenticatedContext, invocation: &InvocationId) -> Option<Scope> {
    let (chat, agent) = chat_agent(context)?;
    Some(Scope {
        principal: context.principal().clone(),
        subject: context.attested_subject()?.clone(),
        agent: agent.clone(),
        transport: chat.transport.clone(),
        transport_kind: chat.kind,
        conversation: chat.conversation.clone(),
        invocation: invocation.clone(),
        provider: None,
    })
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

#[derive(Clone, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GatewayAws {
    pub service: String,
    pub region: String,
    pub paths: BTreeSet<String>,
}

#[derive(Default)]
pub struct GatewayLogins(BTreeMap<SecretDrn, Option<(GatewayAws, Vec<String>)>>);

impl crate::SecretCatalog {
    pub fn policy_drns(&self) -> impl Iterator<Item = &SecretDrn> {
        self.drns().chain(
            self.gateway_logins
                .0
                .iter()
                .filter_map(|(name, binding)| binding.as_ref().map(|_| name)),
        )
    }

    #[must_use]
    pub fn with_gateway_logins(mut self, logins: GatewayLogins) -> Self {
        self.gateway_logins = logins;
        self
    }
}

impl GatewayLogins {
    pub fn register(&mut self, login: SecretDrn, scope: Option<GatewayAws>, hosts: &[String]) {
        self.0
            .insert(login, scope.map(|scope| (scope, hosts.to_vec())));
    }

    pub fn problems(&self, target: &AwsTarget) -> Vec<AwsRefusal> {
        let (scope, hosts) = match self.0.get(&target.login) {
            None => return vec![AwsRefusal::Missing],
            Some(None) => return vec![AwsRefusal::Role],
            Some(Some(binding)) => binding,
        };
        [
            (
                !hosts
                    .iter()
                    .any(|host| host.eq_ignore_ascii_case(&target.host)),
                AwsRefusal::Host,
            ),
            (scope.service != target.service, AwsRefusal::Service),
            (scope.region != target.region, AwsRefusal::Region),
            (!scope.paths.contains(&target.path), AwsRefusal::Path),
        ]
        .into_iter()
        .filter_map(|(wrong, why)| wrong.then_some(why))
        .collect()
    }
}

impl Broker {
    pub async fn sign_aws_post(
        &self,
        (peer, grant): (&AuthenticatedContext, Option<&crate::AttestorGrant>),
        claim: &Attestation,
        trace: TraceParent,
        (target, sha256): (&AwsTarget, [u8; 32]),
        remaining: Duration,
    ) -> Result<AwsHeaders, AwsRefusal> {
        let (context, refusal) = self.resolve_context(peer, grant, claim);
        if let Some(refusal) = refusal {
            self.report_inspection_refusal(&refusal, peer, claim.subjects.name(), &claim.agent);
            return Err(AwsRefusal::Caller);
        }
        let scope = scope(&context, &trace.trace().invocation(0)).ok_or(AwsRefusal::Caller)?;
        if let Some(reason) = self
            .secrets
            .gateway_logins
            .problems(target)
            .into_iter()
            .next()
        {
            return Err(reason);
        }
        const GATEWAY_POST: &str = "gateway.post";
        let invalid = |error: dekopon_core::IdentifierError| {
            dekopon_core::warn_event!(event: "broker_aws_policy_failed", class: "identifier", error: &error);
            AwsRefusal::Policy
        };
        let decision = self.authorize_in_context(
            &context,
            PolicyTarget::SecretUse {
                secret: target.login.clone(),
                capability: GATEWAY_POST.parse().map_err(invalid)?,
                provider: "gateway".parse().map_err(invalid)?,
                sink: SecretSinkKind::AwsSigV4,
                selection: SecretSelection::Model,
            },
        );
        let span = tracing::Span::current();
        span.record(
            "policy.ids",
            crate::joined(&decision.policy.determining_policy_ids),
        );
        span.record(
            "policy.error_ids",
            crate::joined(&decision.policy.erroring_policy_ids),
        );
        span.record("policy.allowed", decision.policy.allowed);
        if !decision.policy.allowed {
            return Err(AwsRefusal::Policy);
        }
        let material = self
            .secrets
            .resolver
            .resolve(&target.login)
            .await
            .map_err(|_reported_by_resolver| AwsRefusal::Identity)?;
        let (key, login) = material.signing.ok_or(AwsRefusal::Role)?;
        let mut exchange = login.exchange.ok_or(AwsRefusal::Role)?.gateway(
            target.login.clone(),
            scope.principal.clone(),
            scope.agent.clone(),
        );
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| {
                dekopon_core::warn_event!(event: "broker_aws_clock_failed", class: "clock", error: &error);
                AwsRefusal::Identity
            })?;
        let token = key
            .sign_web_identity(
                &exchange.audience(),
                GATEWAY_POST,
                &scope,
                now.as_secs()..now.saturating_add(remaining).as_secs(),
            )
            .map_err(|error| {
            dekopon_core::warn_event!(event: "broker_aws_identity_failed", class: "identity", error: &error);
            AwsRefusal::Identity
        })?;
        exchange
            .sign_post(
                &token,
                &self.registry.http_ceilings(),
                remaining,
                target,
                sha256,
            )
            .await
    }
}
