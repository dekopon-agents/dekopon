use std::collections::{BTreeMap, BTreeSet};

use dekopon_core::{
    CapabilityId, PrincipalId, SecretDrn, SecretSinkKind, Subject,
    github::{
        DELIVER_WAKE_CAPABILITY, FOLLOW_CAPABILITY, FOLLOW_COMMENTS_CAPABILITY,
        SUBSCRIBE_CAPABILITY,
    },
};
use dekopon_policy::{
    Access, ChatPartition, PolicyRequest, PolicyTarget, RequestError, SecretSelection, Unknown,
    WatchTarget,
};

use crate::{
    Attestation, AttestorGrant, AuthenticatedContext, Broker, ConstraintSet, SecretUseBinding,
    policy_context,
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
    pub login: Option<LoginProblem>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LoginProblem {
    Unlisted,
    Closed(ClosedLogins),
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ClosedLogins {
    pub listed: BTreeSet<SecretDrn>,
    pub open_unlisted: BTreeSet<SecretDrn>,
}

fn watch_access(left: Access, right: Access) -> Access {
    if left == right {
        return left;
    }
    let mut fields = BTreeSet::from([Unknown::WatchTarget]);
    for access in [left, right] {
        if let Access::Conditional(conditions) = access {
            fields.extend(conditions);
        }
    }
    Access::Conditional(fields)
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
        let evaluate = |target: PolicyTarget, fields: &[Unknown], watch| {
            let mut access = Access::Allowed;
            for principal in std::iter::once(context.principal()).chain(context.space.as_ref()) {
                let request = PolicyRequest {
                    principal: principal.clone(),
                    target: target.clone(),
                    context: policy_context(&context),
                };
                access = access.intersect(self.policy.preview(chats, request, fields, watch)?);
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
                None,
            )?
        };
        if session.prompt == Access::Denied {
            return Ok(session);
        }
        let mut http_fields = unknown.to_vec();
        http_fields.push(Unknown::Request);
        let mut watch_fields = unknown.to_vec();
        watch_fields.push(Unknown::WatchTarget);
        for (id, set) in self
            .constraints
            .iter()
            .filter(|(_, set)| set.available_in(&context))
        {
            let targets = self.targets(&context, id, set);
            let reach = |fields: &[Unknown], watch| {
                targets.iter().try_fold(Access::Denied, |access, target| {
                    Ok::<_, RequestError>(access.union(evaluate(target.clone(), fields, watch)?))
                })
            };
            let watch = |target| reach(&watch_fields, Some(target));
            let follow = || {
                Ok::<_, RequestError>(watch_access(
                    watch(WatchTarget::Numbered)?,
                    watch(WatchTarget::Run)?,
                ))
            };
            let access = match id.as_str() {
                SUBSCRIBE_CAPABILITY | FOLLOW_COMMENTS_CAPABILITY => watch(WatchTarget::Numbered)?,
                FOLLOW_CAPABILITY => follow()?,
                DELIVER_WAKE_CAPABILITY => watch_access(follow()?, reach(unknown, None)?),
                _ => reach(unknown, None)?,
            };
            if access == Access::Denied {
                continue;
            }
            let http = set
                .constraints
                .http
                .as_ref()
                .map(|_| reach(&http_fields, None))
                .transpose()?;
            let login = match &http {
                None | Some(Access::Denied) => None,
                Some(Access::Allowed | Access::Conditional(_)) => {
                    self.login_problem(&context, id, set, |target| evaluate(target, unknown, None))?
                }
            };
            session.tools.insert(
                id.clone(),
                ToolAccess {
                    grant: access,
                    http,
                    login,
                },
            );
        }
        Ok(session)
    }

    fn login_problem(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
        decide: impl Fn(PolicyTarget) -> Result<Access, RequestError>,
    ) -> Result<Option<LoginProblem>, RequestError> {
        let Some(list) = self.constraints.listed(context.actor(), &set.provider) else {
            return Ok(None);
        };
        let open = |secret: &SecretDrn, sink: SecretSinkKind, selection: SecretSelection| {
            let access = decide(PolicyTarget::SecretUse {
                secret: secret.clone(),
                capability: capability.clone(),
                provider: set.provider.clone(),
                sink,
                selection,
            })?;
            Ok::<_, RequestError>(match access {
                Access::Allowed | Access::Conditional(_) => true,
                Access::Denied => false,
            })
        };
        let defaults = list
            .default
            .iter()
            .map(|secret| (secret, SecretSelection::Default));
        let picks = list
            .pick
            .difference(&list.default)
            .map(|secret| (secret, SecretSelection::Proposed));
        let logins = defaults.chain(picks).collect::<Vec<_>>();
        if logins.is_empty() {
            return Ok(None);
        }
        let usable = |binding: &SecretUseBinding, selection| match selection {
            SecretSelection::Default => true,
            SecretSelection::Model => false,
            SecretSelection::Proposed | SecretSelection::Egress => !binding.sends_nothing(),
        };
        let mut closed = ClosedLogins {
            listed: BTreeSet::new(),
            open_unlisted: BTreeSet::new(),
        };
        let mut unlisted = Vec::new();
        for (secret, selection) in logins {
            match self
                .secrets
                .http_binding(capability, secret)
                .filter(|binding| usable(binding, selection))
            {
                Some(binding) if open(secret, binding.sink, selection)? => return Ok(None),
                Some(_) => {
                    closed.listed.insert(secret.clone());
                }
                None => unlisted.push((secret, selection)),
            }
        }
        if closed.listed.is_empty() {
            return Ok(Some(LoginProblem::Unlisted));
        }
        for (secret, selection) in unlisted {
            for binding in self.secrets.bindings.iter().filter(|binding| {
                &binding.secret == secret && binding.serves_http() && usable(binding, selection)
            }) {
                if open(secret, binding.sink, selection)? {
                    closed.open_unlisted.insert(secret.clone());
                }
            }
        }
        Ok(Some(LoginProblem::Closed(closed)))
    }
}
