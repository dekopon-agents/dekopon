use std::collections::{BTreeMap, BTreeSet};

use cedar_policy::{Effect, PolicySet, PrincipalConstraint, RequestBuilder};
use dekopon_core::{AgentId, SecretDrn};
use serde::Serialize;
use serde_json::Value;

use crate::{
    AGENT_TYPE, GROUP_TYPE, PRINCIPAL_TYPE, PolicyBuildError, PolicyEngine, SECRET_TYPE,
    SECRET_USE_ACTION, entity_uid, references_request,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum SecretUseEffect {
    Permit,
    Forbid,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretUsePolicy {
    pub id: String,
    pub effect: SecretUseEffect,
    pub flags: BTreeSet<SecretUseFlag>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum SecretUseFlag {
    AnySecret,
    NamesPrincipal,
    TestsTransport,
    TestsSelection,
}

impl SecretUseFlag {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AnySecret => "any secret",
            Self::NamesPrincipal => "names principal",
            Self::TestsTransport => "tests transport",
            Self::TestsSelection => "tests selection",
        }
    }
}

#[derive(Default)]
pub(crate) struct SecretUseIndex {
    pub(super) resources: BTreeSet<SecretDrn>,
    roles: BTreeMap<SecretDrn, Vec<SecretDrn>>,
    policies: BTreeMap<String, Shape>,
    agents: BTreeSet<String>,
    agent_patterns: Vec<Vec<Option<String>>>,
}

struct Shape {
    secrets: BTreeSet<String>,
    flags: BTreeSet<SecretUseFlag>,
}

impl SecretUseIndex {
    pub(crate) fn of(
        policies: &PolicySet,
        world: &crate::PolicyWorld,
        resources: BTreeSet<SecretDrn>,
    ) -> Result<Self, PolicyBuildError> {
        let mut index = Self {
            resources,
            ..Self::default()
        };
        for policy in policies.policies() {
            let est = policy.to_json().map_err(|source| PolicyBuildError::Parse {
                messages: vec![source.to_string()],
                offsets: Vec::new(),
            })?;
            index.name_agents(&est);
            let mut secrets = BTreeSet::new();
            let mut names_principal = match policy.principal_constraint() {
                PrincipalConstraint::Any | PrincipalConstraint::Is(_) => false,
                PrincipalConstraint::In(_)
                | PrincipalConstraint::Eq(_)
                | PrincipalConstraint::IsIn(..) => true,
            };
            for uid in policy.entity_literals() {
                match uid.type_name().to_string().as_str() {
                    PRINCIPAL_TYPE | GROUP_TYPE => names_principal = true,
                    SECRET_TYPE => {
                        secrets.insert(uid.id().unescaped().to_owned());
                    }
                    AGENT_TYPE => {
                        index.agents.insert(uid.id().unescaped().to_owned());
                    }
                    _ => {}
                }
            }
            // A request policy runs only on a provider's HTTP request, never on a secret.use.
            if references_request(&est) {
                continue;
            }
            let flags = [
                (names_principal, SecretUseFlag::NamesPrincipal),
                (
                    reads_context(&est, "transport"),
                    SecretUseFlag::TestsTransport,
                ),
                (
                    reads_context(&est, "selection"),
                    SecretUseFlag::TestsSelection,
                ),
            ]
            .into_iter()
            .filter_map(|(set, flag)| set.then_some(flag))
            .collect();
            index
                .policies
                .insert(policy.id().to_string(), Shape { secrets, flags });
        }
        index.index_roles(world)?;
        Ok(index)
    }

    fn index_roles(&mut self, world: &crate::PolicyWorld) -> Result<(), PolicyBuildError> {
        self.resources.extend(
            world
                .secrets()
                .filter(|entry| entry.family_prefix().is_none())
                .cloned(),
        );
        let parents = world
            .secrets()
            .chain(&self.resources)
            .flat_map(SecretDrn::parents)
            .collect::<BTreeSet<_>>();
        self.resources.extend(parents);
        for family in world
            .secrets()
            .filter(|entry| entry.family_prefix().is_some())
        {
            let mut roles = Vec::new();
            for name in &self.resources {
                if family.role(name).is_some() {
                    if !world.bound_secrets.contains(name) {
                        roles.push(name.clone());
                    }
                } else if Some(name.as_str()) != family.family_prefix() {
                    continue;
                }
                // Outside named branches every descendant has the same Cedar ancestors and equality tests.
                let suffixes = ('a'..='z')
                    .map(|c| c.to_string())
                    .chain((0..=self.resources.len()).map(|n| n.to_string()));
                for suffix in suffixes {
                    let child = match SecretDrn::try_from(format!("{name}/{suffix}")) {
                        Ok(child) => child,
                        Err(dekopon_core::SecretDrnError::TooLong { .. }) => break,
                        Err(error) => {
                            return Err(PolicyBuildError::Entities {
                                message: error.to_string(),
                            });
                        }
                    };
                    if !self.resources.contains(&child) {
                        roles.push(child);
                        break;
                    }
                }
            }
            self.roles.insert(family.clone(), roles);
        }
        self.resources
            .extend(self.roles.values().flatten().cloned());
        Ok(())
    }

    fn name_agents(&mut self, est: &Value) {
        match est {
            Value::Object(fields) => {
                for operator in ["==", "!=", "contains", "containsAny", "containsAll"] {
                    let Some(operands) = fields.get(operator) else {
                        continue;
                    };
                    let (left, right) = (&operands["left"], &operands["right"]);
                    for (subject, other) in [(left, right), (right, left)] {
                        if reads_context(subject, "agent") {
                            strings(other, &mut self.agents);
                        }
                    }
                }
                if let Some(like) = fields.get("like")
                    && reads_context(&like["left"], "agent")
                {
                    self.agent_patterns.push(
                        like["pattern"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .map(|piece| piece["Literal"].as_str().map(str::to_owned))
                            .collect(),
                    );
                }
                for value in fields.values() {
                    self.name_agents(value);
                }
            }
            Value::Array(values) => {
                for value in values {
                    self.name_agents(value);
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
    }
}

fn reads_context(value: &Value, attribute: &str) -> bool {
    match value {
        Value::Object(fields) => {
            fields.get(".").is_some_and(|access| {
                access["left"]["Var"] == "context" && access["attr"] == attribute
            }) || fields
                .values()
                .any(|nested| reads_context(nested, attribute))
        }
        Value::Array(values) => values.iter().any(|nested| reads_context(nested, attribute)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => false,
    }
}

// Cedar leaves `principal == … && false` as a residual, because the unknown side could still error.
fn never_applies(residual: &Value) -> bool {
    residual["conditions"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|condition| match condition["kind"].as_str() {
            Some("when") => is_never(&condition["body"], false),
            Some("unless") => is_never(&condition["body"], true),
            Some(_) | None => false,
        })
}

fn is_never(expression: &Value, wanted: bool) -> bool {
    if let Some(value) = expression["Value"].as_bool() {
        return value == wanted;
    }
    let both = |operator: &str| {
        expression
            .get(operator)
            .map(|operands| ["left", "right"].map(|side| is_never(&operands[side], wanted)))
    };
    if let Some([left, right]) = both("&&") {
        return if wanted { left && right } else { left || right };
    }
    if let Some([left, right]) = both("||") {
        return if wanted { left || right } else { left && right };
    }
    expression
        .get("!")
        .is_some_and(|negated| is_never(&negated["arg"], !wanted))
}

fn strings(value: &Value, found: &mut BTreeSet<String>) {
    if let Some(text) = value["Value"].as_str() {
        found.insert(text.to_owned());
    }
    for element in value["Set"].as_array().into_iter().flatten() {
        strings(element, found);
    }
}

fn matches_pattern(pieces: &[Option<String>], text: &str) -> bool {
    match pieces {
        [] => text.is_empty(),
        [Some(literal), rest @ ..] => text
            .strip_prefix(literal.as_str())
            .is_some_and(|text| matches_pattern(rest, text)),
        [None, rest @ ..] => text
            .char_indices()
            .map(|(offset, _)| offset)
            .chain([text.len()])
            .any(|offset| matches_pattern(rest, &text[offset..])),
    }
}

impl PolicyEngine {
    #[must_use]
    pub fn names_agent(&self, agent: &AgentId) -> bool {
        self.secret_use.agents.contains(agent.as_str())
            || self
                .secret_use
                .agent_patterns
                .iter()
                .any(|pattern| matches_pattern(pattern, agent.as_str()))
    }

    pub fn secret_resources<'a>(&'a self, secret: &'a SecretDrn) -> &'a [SecretDrn] {
        self.secret_use
            .roles
            .get(secret)
            .map_or_else(|| std::slice::from_ref(secret), Vec::as_slice)
    }

    #[must_use]
    pub fn secret_use_policies(&self, secret: &SecretDrn) -> Vec<SecretUsePolicy> {
        let mut found = self
            .secret_resources(secret)
            .iter()
            .flat_map(|resource| self.resource_policies(resource))
            .collect::<Vec<_>>();
        found.sort_by(|left, right| left.id.cmp(&right.id));
        found.dedup_by(|other, kept| {
            if other.id != kept.id {
                return false;
            }
            kept.flags.append(&mut other.flags);
            true
        });
        found
    }

    fn resource_policies(&self, secret: &SecretDrn) -> Vec<SecretUsePolicy> {
        // The principal and the whole context stay unknown, so a policy drops out only when Cedar
        // proves it can't apply to this secret, whatever its conditions look like.
        let request = RequestBuilder::default()
            .action(entity_uid(&self.entity_types.action, SECRET_USE_ACTION))
            .resource(entity_uid(&self.entity_types.secret, secret.as_str()))
            .build();
        let response =
            self.authorizer
                .is_authorized_partial(&request, &self.policies, &self.entities);
        response
            .definitely_satisfied()
            .chain(response.nontrivial_residuals())
            .filter_map(|policy| {
                let id = policy.id().to_string();
                let shape = self.secret_use.policies.get(&id)?;
                if policy
                    .to_json()
                    .is_ok_and(|residual| never_applies(&residual))
                {
                    return None;
                }
                let mut flags = shape.flags.clone();
                if !shape.secrets.contains(secret.as_str())
                    && !secret
                        .parents()
                        .any(|parent| shape.secrets.contains(parent.as_str()))
                {
                    flags.insert(SecretUseFlag::AnySecret);
                }
                Some(SecretUsePolicy {
                    id,
                    effect: match policy.effect() {
                        Effect::Permit => SecretUseEffect::Permit,
                        Effect::Forbid => SecretUseEffect::Forbid,
                    },
                    flags,
                })
            })
            .collect()
    }
}
