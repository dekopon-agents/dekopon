use std::collections::BTreeMap;

use dekopon_core::{CapabilityId, PrincipalId, Subject};
use dekopon_policy::{Access, ChatPartition, PolicyRequest, PolicyTarget, RequestError, Unknown};

use crate::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, CapabilityRoute, policy_context,
};

#[derive(Debug, Eq, PartialEq)]
pub struct SessionAccess {
    pub principal: Option<PrincipalId>,
    pub prompt: Access,
    pub space: Option<PrincipalId>,
    pub tools: BTreeMap<CapabilityId, ToolAccess>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct ToolAccess {
    pub grant: Access,
    pub http: Option<Access>,
}

impl Broker {
    pub fn subjects(&self) -> impl Iterator<Item = (&Subject, &PrincipalId)> {
        self.identities.mappings()
    }

    pub fn spaces(
        &self,
        transport: crate::ChatTransportKind,
        conversation: crate::ConversationKind,
    ) -> impl Iterator<Item = &Subject> {
        let kind = crate::space_kind(transport, conversation);
        self.subjects()
            .filter_map(move |(subject, _)| (Some(subject.kind()) == kind).then_some(subject))
    }

    pub fn chat_partition(&self) -> Result<ChatPartition, RequestError> {
        self.policy.chat_partition()
    }

    pub fn preview_session(
        &self,
        chats: &ChatPartition,
        peer: &AuthenticatedContext,
        grant: &AttestorGrant,
        claim: &Attestation,
        unknown: &[Unknown],
    ) -> Result<SessionAccess, RequestError> {
        let (context, refusal) = self.resolve_context(peer, Some(grant), claim);
        let mut session = SessionAccess {
            principal: context.via().map(|_| context.principal().clone()),
            prompt: Access::Denied,
            space: context.space.clone(),
            tools: BTreeMap::new(),
        };
        // Only the prompt decision can vary with the unknowns after attestation succeeds.
        if context.via().is_none() {
            return Ok(session);
        }
        let evaluate = |target: PolicyTarget, fields: &[Unknown]| {
            let mut access = Access::Allowed;
            for principal in std::iter::once(context.principal()).chain(context.space.as_ref()) {
                let request = PolicyRequest {
                    principal: principal.clone(),
                    target: target.clone(),
                    context: policy_context(&context),
                };
                access = access.intersect(self.policy.preview(chats, request, fields)?);
            }
            Ok::<_, RequestError>(access)
        };
        session.prompt = if unknown.is_empty() {
            if refusal.is_some() {
                Access::Denied
            } else {
                Access::Allowed
            }
        } else {
            evaluate(
                PolicyTarget::AgentPrompt {
                    agent: claim.agent.clone(),
                },
                unknown,
            )?
        };
        if session.prompt == Access::Denied {
            return Ok(session);
        }
        let mut http_fields = unknown.to_vec();
        http_fields.push(Unknown::Request);
        for (id, set) in self
            .constraints
            .iter()
            .filter(|(_, set)| set.available_in(&context))
        {
            let access = evaluate(set.policy_target(id), unknown)?;
            if access == Access::Denied {
                continue;
            }
            let http = set
                .constraints
                .http
                .as_ref()
                .map(|_| evaluate(set.policy_target(id), &http_fields))
                .transpose()?;
            session.tools.insert(
                id.clone(),
                ToolAccess {
                    grant: access,
                    http,
                },
            );
        }
        if self.configured_memory(&context, &claim.agent).is_some() {
            let mut access = Access::Allowed;
            let mut retrieval = Vec::new();
            for route in CapabilityRoute::CHAT_MEMORY {
                let Some((id, set)) = self.constraints.routed(route) else {
                    return Ok(session);
                };
                access = access.intersect(evaluate(set.policy_target(id), unknown)?);
                if route.is_chat_memory_retrieval() {
                    retrieval.push(id);
                }
            }
            if access != Access::Denied {
                for id in retrieval {
                    session.tools.insert(
                        id.clone(),
                        ToolAccess {
                            grant: access.clone(),
                            http: None,
                        },
                    );
                }
            }
        }
        Ok(session)
    }
}
