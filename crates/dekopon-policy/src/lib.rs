//! ```
//! use dekopon_core::{CapabilityId, PrincipalId, ProviderId};
//! use dekopon_policy::{PolicyContext, PolicyEngine, PolicyRequest, PolicyTarget, PolicyWorld};
//! use dekopon_capability::EffectKind;
//! use dekopon_core::RiskLevel;
//!
//! let world = PolicyWorld::new(
//!     ["alice".parse::<PrincipalId>()?],
//!     [(
//!         "cli-probe.upper".parse::<CapabilityId>()?,
//!         "cli-probe".parse::<ProviderId>()?,
//!     )],
//! )?;
//! let engine = PolicyEngine::new(
//!     r#"@id("alice-may-cli-probe-upper")
//!        permit(principal == Dekopon::Principal::"alice",
//!               action == Dekopon::Action::"cli-probe.upper",
//!               resource == Dekopon::Provider::"cli-probe");"#,
//!     &world,
//! )?;
//! let decision = engine.authorize(PolicyRequest {
//!     principal: "alice".parse()?,
//!     target: PolicyTarget::Capability {
//!         capability: "cli-probe.upper".parse()?,
//!         provider: "cli-probe".parse()?,
//!         effect: EffectKind::ReadOnly,
//!         risk: RiskLevel::Low,
//!     },
//!     context: PolicyContext {
//!         via: Some("dekopon-gatewayd".to_owned()),
//!         agent: Some("reviewer".to_owned()),
//!         ..PolicyContext::default()
//!     },
//! });
//! assert!(decision.allowed);
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![forbid(unsafe_code)]
#![cfg_attr(test, allow(clippy::unwrap_used))]
#![cfg_attr(
    test,
    allow(
        clippy::disallowed_methods,
        clippy::disallowed_types,
        reason = "tests spawn, join and drain freely; production sites carry their own expectation"
    )
)]
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fmt,
    str::FromStr as _,
};

use cedar_policy::{
    ActionConstraint, Authorizer, Context, Decision, Effect, Entities, Entity, EntityId,
    EntityTypeName, EntityUid, PolicyId, PolicySet, RestrictedExpression, Schema, ValidationMode,
    Validator,
};
use dekopon_capability::EffectKind;
use dekopon_core::{
    AgentId, CapabilityId, GroupId, IdentifierError, MemoryName, Namespace, PrincipalId,
    PrincipalKind, ProviderId, RiskLevel, SecretDrn, SecretSinkKind, Subject,
};
use miette::Diagnostic as _;
use serde_json::json;
use sha2::{Digest as _, Sha256};
use thiserror::Error;

mod preview;
pub use preview::ChatPartition;
mod github;
mod request;
mod secret_use;
pub use request::{HttpRequestFacts, OpaqueBody, RequestBody};
pub use secret_use::{SecretUseEffect, SecretUseFlag, SecretUsePolicy};

pub const NAMESPACE: &str = "Dekopon";
pub const AGENT_PROMPT_ACTION: &str = "agent.prompt";
pub const SECRET_USE_ACTION: &str = "secret.use";
pub const MAX_POLICY_BYTES: usize = 1024 * 1024;
pub const MAX_POLICIES: usize = 1_024;
pub const MAX_POLICY_ID_BYTES: usize = 128;
pub const RESERVED_POLICY_ID_PREFIX: &str = "dekopon-broker-";
pub const DEFAULT_SECRET_USE_POLICY_ID: &str = "dekopon-broker-default-secret-use";
const DEFAULT_SECRET_USE_POLICY: &str = r#"@id("dekopon-broker-default-secret-use")
permit(principal, action == Dekopon::Action::"secret.use", resource)
when { context.selection == "default" };"#;

const PRINCIPAL_TYPE: &str = "Dekopon::Principal";
const PROVIDER_TYPE: &str = "Dekopon::Provider";
const AGENT_TYPE: &str = "Dekopon::Agent";
const SECRET_TYPE: &str = "Dekopon::Secret";
const MEMORY_TYPE: &str = "Dekopon::Memory";
const ACTION_TYPE: &str = "Dekopon::Action";
const GROUP_TYPE: &str = "Dekopon::Group";
const PROVIDER_GROUP_SUFFIX: &str = ":*";
const READ_ONLY_GROUP_SUFFIX: &str = ":read-only";
const DIGEST_DOMAIN: &[u8] = b"dekopon-policy-v1\0";

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PolicyWorld {
    principals: BTreeSet<PrincipalId>,
    memberships: BTreeMap<PrincipalId, BTreeSet<GroupId>>,
    subjects: BTreeMap<Subject, PrincipalId>,
    providers: BTreeSet<ProviderId>,
    capabilities: BTreeMap<CapabilityId, ProviderId>,
    read_only: BTreeSet<CapabilityId>,
    configured_groups: BTreeMap<String, BTreeSet<CapabilityId>>,
    bound_secrets: BTreeSet<SecretDrn>,
    listed_secrets: BTreeSet<SecretDrn>,
    memories: BTreeSet<MemoryName>,
    memory_capabilities: BTreeSet<CapabilityId>,
    phantom_capabilities: BTreeSet<CapabilityId>,
    phantom_providers: BTreeSet<ProviderId>,
    phantom_action_groups: BTreeSet<String>,
}

impl PolicyWorld {
    pub fn new(
        principals: impl IntoIterator<Item = PrincipalId>,
        capabilities: impl IntoIterator<Item = (CapabilityId, ProviderId)>,
    ) -> Result<Self, PolicyBuildError> {
        let mut world = Self::default();
        for principal in principals {
            world.principals.insert(principal);
        }
        let mut reserved = BTreeSet::new();
        let mut duplicates = BTreeSet::new();
        for (capability, provider) in capabilities {
            if reserved_action(capability.as_str()) {
                reserved.insert(capability.clone());
            }
            world.providers.insert(provider.clone());
            if world
                .capabilities
                .insert(capability.clone(), provider)
                .is_some()
            {
                duplicates.insert(capability);
            }
        }
        if !reserved.is_empty() || !duplicates.is_empty() {
            return Err(PolicyBuildError::WorldConflicts {
                reserved: reserved.into_iter().collect(),
                duplicates: duplicates.into_iter().collect(),
            });
        }
        Ok(world)
    }

    pub fn principals(&self) -> impl Iterator<Item = &PrincipalId> {
        self.principals.iter()
    }

    pub fn providers(&self) -> impl Iterator<Item = &ProviderId> {
        self.providers.iter()
    }

    pub fn capabilities(&self) -> impl Iterator<Item = (&CapabilityId, &ProviderId)> {
        self.capabilities.iter()
    }

    #[must_use]
    pub fn with_secrets(mut self, secrets: impl IntoIterator<Item = SecretDrn>) -> Self {
        self.bound_secrets.extend(secrets);
        self
    }

    #[must_use]
    pub fn with_listed_secrets(mut self, secrets: impl IntoIterator<Item = SecretDrn>) -> Self {
        self.listed_secrets.extend(secrets);
        self
    }

    pub fn secrets(&self) -> impl Iterator<Item = &SecretDrn> {
        self.bound_secrets.union(&self.listed_secrets)
    }

    #[must_use]
    pub fn covers_secret(&self, secret: &SecretDrn) -> bool {
        self.secrets()
            .any(|entry| entry == secret || entry.role(secret).is_some())
    }

    #[must_use]
    pub fn with_memories(
        mut self,
        memories: impl IntoIterator<Item = MemoryName>,
        capabilities: impl IntoIterator<Item = CapabilityId>,
    ) -> Self {
        self.memories.extend(memories);
        self.memory_capabilities.extend(capabilities);
        self
    }

    #[must_use]
    pub fn with_group_members(
        mut self,
        members: impl IntoIterator<Item = (PrincipalId, GroupId)>,
    ) -> Self {
        for (principal, group) in members {
            self.principals.insert(principal.clone());
            self.memberships.entry(principal).or_default().insert(group);
        }
        self
    }

    #[must_use]
    pub fn with_read_only(mut self, capabilities: impl IntoIterator<Item = CapabilityId>) -> Self {
        self.read_only.extend(capabilities);
        self
    }

    #[must_use]
    pub fn with_action_groups(mut self, groups: BTreeMap<String, BTreeSet<CapabilityId>>) -> Self {
        self.configured_groups = groups;
        self
    }

    fn classify_action_groups(
        &self,
        handling: Handling,
    ) -> Result<Vec<UnresolvedName>, PolicyBuildError> {
        let mut problems = Vec::new();
        let mut unresolved = Vec::new();
        for (group, members) in &self.configured_groups {
            if !group.contains(':')
                || group.ends_with(PROVIDER_GROUP_SUFFIX)
                || group.ends_with(READ_ONLY_GROUP_SUFFIX)
            {
                problems.push(ActionGroupProblem::Name {
                    group: group.clone(),
                });
            }
            for member in members {
                if reserved_action(member.as_str()) {
                    problems.push(ActionGroupProblem::Reserved {
                        group: group.clone(),
                        member: member.clone(),
                    });
                } else if !self.capabilities.contains_key(member) {
                    match handling {
                        Handling::Refuse => problems.push(ActionGroupProblem::Unknown {
                            group: group.clone(),
                            member: member.clone(),
                        }),
                        Handling::Tolerate => unresolved.push(UnresolvedName {
                            policy: format!("actionGroups.{group}"),
                            name: member.to_string(),
                            kind: UnresolvedKind::Capability,
                        }),
                    }
                }
            }
        }
        if problems.is_empty() {
            Ok(unresolved)
        } else {
            Err(PolicyBuildError::ActionGroups { problems })
        }
    }

    fn groups(&self) -> BTreeSet<&GroupId> {
        self.memberships.values().flatten().collect()
    }

    fn action_groups_of(&self, capability: &CapabilityId, provider: &ProviderId) -> Vec<String> {
        let mut groups = vec![format!("{provider}{PROVIDER_GROUP_SUFFIX}")];
        if self.read_only.contains(capability) {
            groups.push(format!("{provider}{READ_ONLY_GROUP_SUFFIX}"));
        }
        groups
    }

    #[must_use]
    pub fn possible_provider_action(value: &str) -> bool {
        !reserved_action(value)
            && (action_group_provider(value).is_some() || value.parse::<CapabilityId>().is_ok())
    }

    pub fn action_groups(&self) -> BTreeMap<String, BTreeSet<&CapabilityId>> {
        let mut groups = BTreeMap::<String, BTreeSet<&CapabilityId>>::new();
        for (capability, provider) in &self.capabilities {
            for group in self.action_groups_of(capability, provider) {
                groups.entry(group).or_default().insert(capability);
            }
        }
        for (name, members) in &self.configured_groups {
            groups.insert(
                name.clone(),
                members
                    .iter()
                    .filter(|id| self.capabilities.contains_key(*id))
                    .collect(),
            );
        }
        for phantom in &self.phantom_action_groups {
            groups.entry(phantom.clone()).or_default();
        }
        groups
    }

    #[must_use]
    fn with_phantoms(&self, unresolved: &[UnresolvedName]) -> Self {
        let mut world = self.clone();
        for entry in unresolved {
            match entry.kind {
                UnresolvedKind::Capability => {
                    if let Ok(capability) = entry.name.parse::<CapabilityId>() {
                        world.phantom_capabilities.insert(capability);
                    }
                }
                UnresolvedKind::Provider => {
                    if let Ok(provider) = entry.name.parse::<ProviderId>() {
                        world.phantom_providers.insert(provider);
                    }
                }
                UnresolvedKind::ActionGroup => {
                    world.phantom_action_groups.insert(entry.name.clone());
                }
            }
        }
        world
    }

    #[must_use]
    pub fn with_subjects(
        mut self,
        subjects: impl IntoIterator<Item = (Subject, PrincipalId)>,
    ) -> Self {
        self.subjects.extend(subjects);
        self
    }

    #[must_use]
    pub fn principal_kind(&self, principal: &PrincipalId) -> PrincipalKind {
        self.subjects
            .iter()
            .find_map(|(subject, mapped)| (mapped == principal).then(|| subject.principal_kind()))
            .unwrap_or(PrincipalKind::Service)
    }

    #[must_use]
    pub fn identity_digest(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(b"dekopon-identity-v1\0");
        hasher.update(b"subjects\0");
        for (subject, principal) in &self.subjects {
            hasher.update(subject.canonical().as_bytes());
            hasher.update([0]);
            hasher.update(principal.as_str().as_bytes());
            hasher.update([0]);
        }
        hasher.update(b"memberships\0");
        for principal in &self.principals {
            hasher.update(b"principal\0");
            hasher.update(principal.as_str().as_bytes());
            hasher.update([0]);
            for group in self.memberships.get(principal).into_iter().flatten() {
                hasher.update(b"group\0");
                hasher.update(group.as_str().as_bytes());
                hasher.update([0]);
            }
        }
        finish_digest(hasher)
    }

    fn schema_json(&self) -> serde_json::Value {
        // Every routing attribute must be declared optional in the schema, or Cedar's strict
        // validator rejects any policy referencing an absent one.
        const ROUTING: [&str; 5] = [
            "subject",
            "transportKind",
            "transport",
            "trigger",
            "startedBy",
        ];
        let mut routing_attributes = serde_json::Map::from_iter(ROUTING.map(|name| {
            (
                name.to_owned(),
                json!({ "type": "String", "required": false }),
            )
        }));
        // Conversation is a nested record, not flat strings, so a policy reading container must
        // guard with has first or Cedar's strict validator refuses it at load time.
        routing_attributes.insert(
            "conversation".to_owned(),
            json!({
                "type": "Record",
                "required": false,
                "attributes": {
                    "kind": { "type": "String" },
                    "container": { "type": "String", "required": false },
                    "id": { "type": "String" },
                    "thread": { "type": "String", "required": false },
                },
            }),
        );
        routing_attributes.insert("github".to_owned(), github::schema());
        routing_attributes.insert(
            "comment".to_owned(),
            json!({
                "type": "Record", "required": false,
                "attributes": {
                    "owner": { "type": "String" },
                    "repo": { "type": "String" },
                    "number": { "type": "Long" }
                }
            }),
        );
        // Fields added here must be schema-required only if the broker always stamps them on the
        // request, or Cedar evaluation can fail.
        let context = |required: &[&str]| {
            let mut attributes = routing_attributes.clone();
            attributes.extend(
                ["via", "agent"].map(|name| (name.to_owned(), json!({ "type": "String" }))),
            );
            attributes.extend(
                required
                    .iter()
                    .map(|name| ((*name).to_owned(), json!({ "type": "String" }))),
            );
            json!({ "type": "Record", "attributes": attributes })
        };

        let entity_shape = json!({ "shape": { "type": "Record", "attributes": {} } });
        let mut capability_context = context(&["effect", "risk"]);
        capability_context["attributes"]["event"] = json!({
            "type": "Record", "required": false,
            "attributes": {
                "source": { "type": "String" },
                "owner": { "type": "String" },
                "repo": { "type": "String" },
                "number": { "type": "Long", "required": false },
            }
        });
        let prompt_context = context(&[]);
        // Capability, provider and sink are required together on secret.use so a request cannot
        // satisfy policy via a binding different from the one it is actually trusted for.
        let secret_context = context(&["capability", "provider", "sink", "selection"]);

        let mut actions = serde_json::Map::new();
        let groups = self.action_groups();
        let mut memberships = BTreeMap::<_, Vec<_>>::new();
        for (group, members) in &groups {
            for &member in members {
                memberships
                    .entry(member)
                    .or_default()
                    .push(json!({ "id": group }));
            }
        }
        for (capability, resources) in self
            .capabilities
            .keys()
            .map(|capability| {
                let resources: &[&str] = if self.memory_capabilities.contains(capability) {
                    &["Memory"]
                } else {
                    &["Provider"]
                };
                (capability, resources)
            })
            // An unloaded capability's configuration isn't known, so a rule may name either.
            .chain(
                self.phantom_capabilities
                    .iter()
                    .map(|capability| (capability, &["Provider", "Memory"][..])),
            )
        {
            let member_of = memberships.remove(capability).unwrap_or_default();
            actions.insert(
                capability.as_str().to_owned(),
                json!({
                    "memberOf": member_of,
                    "appliesTo": {
                        "principalTypes": ["Principal"],
                        "resourceTypes": resources,
                        "context": capability_context,
                    }
                }),
            );
        }
        for group in groups.into_keys() {
            actions.insert(group, json!({}));
        }
        actions.insert(
            AGENT_PROMPT_ACTION.to_owned(),
            json!({
                "appliesTo": {
                    "principalTypes": ["Principal"],
                    "resourceTypes": ["Agent"],
                    "context": prompt_context,
                }
            }),
        );
        let mut entity_types = serde_json::Map::from_iter([
            (
                "Principal".to_owned(),
                json!({ "memberOfTypes": ["Group"], "shape": { "type": "Record", "attributes": { "kind": { "type": "String" } } } }),
            ),
            ("Group".to_owned(), entity_shape.clone()),
            ("Provider".to_owned(), entity_shape.clone()),
            ("Agent".to_owned(), entity_shape.clone()),
            ("Memory".to_owned(), entity_shape),
        ]);
        actions.insert(
            SECRET_USE_ACTION.to_owned(),
            json!({
                "appliesTo": {
                    "principalTypes": ["Principal"],
                    "resourceTypes": ["Secret"],
                    "context": secret_context,
                }
            }),
        );
        entity_types.insert(
            "Secret".to_owned(),
            json!({ "memberOfTypes": ["Secret"], "shape": { "type": "Record", "attributes": {} } }),
        );

        json!({
            NAMESPACE: {
                "entityTypes": entity_types,
                "actions": actions,
            }
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PolicyTarget {
    Capability {
        capability: CapabilityId,
        provider: ProviderId,
        effect: EffectKind,
        risk: RiskLevel,
    },
    Memory {
        memory: MemoryName,
        capability: CapabilityId,
        effect: EffectKind,
        risk: RiskLevel,
    },
    AgentPrompt {
        agent: AgentId,
    },
    SecretUse {
        secret: SecretDrn,
        capability: CapabilityId,
        provider: ProviderId,
        sink: SecretSinkKind,
        selection: SecretSelection,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SecretSelection {
    Default,
    Proposed,
    Egress,
}

impl SecretSelection {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Proposed => "proposed",
            Self::Egress => "egress",
        }
    }
}

impl PolicyTarget {
    #[must_use]
    pub fn action(&self) -> &str {
        match self {
            Self::Capability { capability, .. } | Self::Memory { capability, .. } => {
                capability.as_str()
            }
            Self::AgentPrompt { .. } => AGENT_PROMPT_ACTION,
            Self::SecretUse { .. } => SECRET_USE_ACTION,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PolicyContext {
    pub via: Option<String>,
    pub subject: Option<String>,
    pub agent: Option<String>,
    pub transport_kind: Option<String>,
    pub transport: Option<String>,
    pub trigger: Option<String>,
    pub started_by: Option<String>,
    pub conversation: Option<PolicyConversation>,
    pub github: Option<serde_json::Value>,
    pub event: Option<dekopon_core::github::WakeEvent>,
    pub comment: Option<dekopon_core::github::PullRequestRef>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PolicyConversation {
    pub kind: String,
    pub container: Option<String>,
    pub id: String,
    pub thread: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PolicyRequest {
    pub principal: PrincipalId,
    pub target: PolicyTarget,
    pub context: PolicyContext,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PolicyDecision {
    pub allowed: bool,
    pub determining_policy_ids: Vec<String>,
    pub erroring_policy_ids: Vec<String>,
    pub errors_present: bool,
    pub refusal: Option<String>,
    pub opaque_body: Option<OpaqueBody>,
}

impl PolicyDecision {
    fn refused(error: &RequestError) -> Self {
        Self {
            allowed: false,
            determining_policy_ids: Vec::new(),
            erroring_policy_ids: Vec::new(),
            errors_present: true,
            refusal: Some(error.to_string()),
            opaque_body: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum UnresolvedKind {
    Capability,
    Provider,
    ActionGroup,
}

impl UnresolvedKind {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Capability => "capability",
            Self::Provider => "provider",
            Self::ActionGroup => "action group",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnresolvedName {
    pub policy: String,
    pub name: String,
    pub kind: UnresolvedKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Handling {
    Refuse,
    Tolerate,
}

pub struct PolicyEngine {
    policies: PolicySet,
    actions: ActionIndex,
    schema: Schema,
    entities: Entities,
    entity_types: EntityTypes,
    authorizer: Authorizer,
    referenced_capabilities: BTreeSet<CapabilityId>,
    permit_reach: PermitReach,
    secret_use: secret_use::SecretUseIndex,
    policy_count: usize,
    digest: String,
}

struct ActionIndex {
    named: BTreeMap<String, PolicySet>,
    any: PolicySet,
}

impl ActionIndex {
    fn new(
        policies: &PolicySet,
        schema: &Schema,
        entities: &Entities,
    ) -> Result<Self, PolicyBuildError> {
        let scopes = policies
            .policies()
            .map(|policy| (policy, policy.action_constraint()))
            .collect::<Vec<_>>();
        let select = |action: Option<&EntityUid>| {
            scopes
                .iter()
                .filter(|(_, scope)| match scope {
                    ActionConstraint::Any => true,
                    ActionConstraint::Eq(uid) => action == Some(uid),
                    ActionConstraint::In(uids) => action.is_some_and(|action| {
                        uids.iter()
                            .any(|uid| uid == action || entities.is_ancestor_of(uid, action))
                    }),
                })
                .map(|(policy, _)| *policy)
                .collect::<Vec<_>>()
        };
        let subset = |selected: Vec<&cedar_policy::Policy>| {
            PolicySet::from_policies(selected.into_iter().cloned()).map_err(|source| {
                PolicyBuildError::Parse {
                    messages: vec![source.to_string()],
                    offsets: Vec::new(),
                }
            })
        };
        let any = subset(select(None))?;
        let mut named = BTreeMap::new();
        for action in schema.actions() {
            let selected = select(Some(action));
            if selected.len() > any.num_of_policies() {
                named.insert(action.id().unescaped().to_owned(), subset(selected)?);
            }
        }
        Ok(Self { named, any })
    }

    fn for_action(&self, action: &str) -> &PolicySet {
        self.named.get(action).unwrap_or(&self.any)
    }
}

enum PermitReach {
    AnyAction,
    Named(BTreeSet<CapabilityId>),
}

#[derive(Debug)]
struct EntityTypes {
    principal: EntityTypeName,
    action: EntityTypeName,
    provider: EntityTypeName,
    agent: EntityTypeName,
    secret: EntityTypeName,
    memory: EntityTypeName,
}

impl EntityTypes {
    fn parse() -> Result<Self, PolicyBuildError> {
        Ok(Self {
            principal: entity_type_name(PRINCIPAL_TYPE)?,
            action: entity_type_name(ACTION_TYPE)?,
            provider: entity_type_name(PROVIDER_TYPE)?,
            agent: entity_type_name(AGENT_TYPE)?,
            secret: entity_type_name(SECRET_TYPE)?,
            memory: entity_type_name(MEMORY_TYPE)?,
        })
    }
}

impl fmt::Debug for PolicyEngine {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PolicyEngine")
            .field("digest", &self.digest)
            .field("policies", &self.policy_count)
            .field(
                "referenced_capabilities",
                &self.referenced_capabilities.len(),
            )
            .finish()
    }
}

struct PreparedPolicies {
    policies: PolicySet,
    ordinary_policies: PolicySet,
    policy_count: usize,
}

impl PolicyEngine {
    pub fn new(policy_text: &str, world: &PolicyWorld) -> Result<Self, PolicyBuildError> {
        let (engine, unresolved) = Self::build(policy_text, "", world, Handling::Refuse)?;
        debug_assert!(
            unresolved.is_empty(),
            "Handling::Refuse returns an error rather than tolerating a name"
        );
        Ok(engine)
    }

    pub fn new_lenient(
        policy_text: &str,
        world: &PolicyWorld,
    ) -> Result<(Self, Vec<UnresolvedName>), PolicyBuildError> {
        Self::build(policy_text, "", world, Handling::Tolerate)
    }

    fn prepare_source(
        policy_text: &str,
        generated: &str,
    ) -> Result<PreparedPolicies, PolicyBuildError> {
        let length = policy_text.len() + generated.len();
        if length > MAX_POLICY_BYTES {
            return Err(PolicyBuildError::PolicyTooLarge {
                length,
                maximum: MAX_POLICY_BYTES,
            });
        }
        let policies = if policy_text.trim().is_empty() {
            PolicySet::new()
        } else {
            PolicySet::from_str(policy_text).map_err(|source| PolicyBuildError::Parse {
                messages: source.iter().map(ToString::to_string).collect(),
                offsets: source
                    .iter()
                    .filter_map(|error| error.labels()?.next().map(|label| label.offset()))
                    .collect(),
            })?
        };
        if policies.num_of_templates() > 0 {
            return Err(PolicyBuildError::TemplateUnsupported);
        }
        if policies.num_of_policies() > MAX_POLICIES {
            return Err(PolicyBuildError::TooManyPolicies {
                count: policies.num_of_policies(),
                maximum: MAX_POLICIES,
            });
        }
        let mut policies = apply_annotated_ids(&policies)?;
        refuse_non_canonical_literals(&policies)?;
        add_broker_permits(&mut policies, generated)?;
        let policy_count = policies.num_of_policies() - 1;
        if policy_count > MAX_POLICIES {
            return Err(PolicyBuildError::TooManyPolicies {
                count: policy_count,
                maximum: MAX_POLICIES,
            });
        }
        let (ordinary_policies, invalid_request_shapes) = inspect_request_shapes(&policies)?;
        if !invalid_request_shapes.is_empty() {
            return Err(PolicyBuildError::InvalidRequestShapes {
                policies: invalid_request_shapes,
            });
        }
        Ok(PreparedPolicies {
            policies,
            ordinary_policies,
            policy_count,
        })
    }

    pub fn build(
        policy_text: &str,
        generated: &str,
        world: &PolicyWorld,
        handling: Handling,
    ) -> Result<(Self, Vec<UnresolvedName>), PolicyBuildError> {
        let PreparedPolicies {
            policies,
            ordinary_policies,
            policy_count,
        } = Self::prepare_source(policy_text, generated)?;

        // Classification must run before schema generation; a tolerated name needs to already be in
        // the schema before Cedar's strict validator runs.
        let mut resources = BTreeSet::new();
        let (referenced_capabilities, unresolved) =
            classify_policies(&policies, world, handling, &mut resources)?;
        let permit_reach = permit_reach(&policies, world);
        let secret_use = secret_use::SecretUseIndex::of(&policies, world, resources)?;
        let effective = world.with_phantoms(&unresolved);

        let schema = Schema::from_json_value(effective.schema_json()).map_err(|source| {
            PolicyBuildError::Schema {
                message: source.to_string(),
            }
        })?;
        let validation =
            Validator::new(schema.clone()).validate(&ordinary_policies, ValidationMode::Strict);
        if !validation.validation_passed() {
            let mut messages = validation
                .validation_errors()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            messages.sort();
            return Err(PolicyBuildError::Validation { messages });
        }

        let entities = build_entities(&effective, &schema, &secret_use)?;
        let digest = policy_digest(&policies, world, &unresolved)?;
        let actions = ActionIndex::new(&policies, &schema, &entities)?;

        let engine = Self {
            policy_count,
            policies,
            actions,
            schema,
            entities,
            entity_types: EntityTypes::parse()?,
            authorizer: Authorizer::new(),
            referenced_capabilities,
            permit_reach,
            secret_use,
            digest,
        };
        #[cfg(test)]
        tests::assert_action_decisions(&engine, &effective);
        Ok((engine, unresolved))
    }

    #[must_use]
    pub fn authorize(&self, request: PolicyRequest) -> PolicyDecision {
        self.authorize_with_facts(request, None)
    }

    #[must_use]
    pub fn authorize_http(
        &self,
        request: PolicyRequest,
        facts: HttpRequestFacts,
    ) -> PolicyDecision {
        self.authorize_with_facts(request, Some(facts))
    }

    fn request_entities(
        &self,
        target: &PolicyTarget,
    ) -> Result<std::borrow::Cow<'_, Entities>, RequestError> {
        if let PolicyTarget::SecretUse { secret, .. } = target
            && !self.secret_use.resources.contains(secret)
        {
            return self
                .entities
                .clone()
                .add_entities([secret_entity(&self.entity_types.secret, secret)], None)
                .map(std::borrow::Cow::Owned)
                .map_err(|source| RequestError::Context {
                    message: source.to_string(),
                });
        }
        Ok(std::borrow::Cow::Borrowed(&self.entities))
    }

    fn authorize_with_facts(
        &self,
        request: PolicyRequest,
        facts: Option<HttpRequestFacts>,
    ) -> PolicyDecision {
        let facts = facts.map_or(RequestFacts::Absent, RequestFacts::Known);
        let policies = self.actions.for_action(request.target.action());
        let entities = match self.request_entities(&request.target) {
            Ok(entities) => entities,
            Err(error) => return PolicyDecision::refused(&error),
        };
        let (cedar_request, opaque_body) = match self.build_request(request, facts) {
            Ok(built) => built,
            Err(error) => return PolicyDecision::refused(&error),
        };
        let response = self
            .authorizer
            .is_authorized(&cedar_request, policies, &entities);
        #[cfg(test)]
        assert_eq!(
            response,
            self.authorizer
                .is_authorized(&cedar_request, &self.policies, &entities)
        );
        let mut erroring_policy_ids = response
            .diagnostics()
            .errors()
            .map(|error| match error {
                cedar_policy::AuthorizationError::PolicyEvaluationError(error) => {
                    error.policy_id().to_string()
                }
            })
            .collect::<Vec<_>>();
        erroring_policy_ids.sort();
        erroring_policy_ids.dedup();
        let errors_present = !erroring_policy_ids.is_empty();
        let mut determining_policy_ids = response
            .diagnostics()
            .reason()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        determining_policy_ids.sort();
        determining_policy_ids.dedup();
        PolicyDecision {
            allowed: matches!(response.decision(), Decision::Allow) && !errors_present,
            determining_policy_ids,
            erroring_policy_ids,
            errors_present,
            refusal: None,
            opaque_body,
        }
    }

    pub fn could_follow(&self, request: PolicyRequest) -> Result<bool, RequestError> {
        let numbered_only = matches!(&request.target, PolicyTarget::Capability { capability, .. } if matches!(capability.as_str(), dekopon_core::github::SUBSCRIBE_CAPABILITY | dekopon_core::github::FOLLOW_COMMENTS_CAPABILITY));
        let targets = std::iter::once(WatchTarget::Numbered)
            .chain((!numbered_only).then_some(WatchTarget::Run));
        for target in targets {
            let (request, _) = self.build_request(
                request.clone(),
                RequestFacts::Preview(vec![watch_event(target)?]),
            )?;
            let response =
                self.authorizer
                    .is_authorized_partial(&request, &self.policies, &self.entities);
            if response.definitely_errored().next().is_none()
                && response.decision() != Some(Decision::Deny)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn preview(
        &self,
        chats: &ChatPartition,
        mut request: PolicyRequest,
        unknown: &[Unknown],
        watch: Option<WatchTarget>,
    ) -> Result<Access, RequestError> {
        let mut extra = Vec::new();
        if let Some(conversation) = request.context.conversation.take() {
            let field = |key: Unknown, value| {
                if unknown.contains(&key) {
                    RestrictedExpression::new_unknown(key.name())
                } else {
                    RestrictedExpression::new_string(value)
                }
            };
            let mut fields = vec![
                (
                    "kind".to_owned(),
                    RestrictedExpression::new_string(conversation.kind),
                ),
                ("id".to_owned(), field(Unknown::Id, conversation.id)),
            ];
            if let Some(container) = conversation.container {
                fields.push(("container".to_owned(), field(Unknown::Container, container)));
            }
            if let Some(thread) = conversation.thread {
                fields.push(("thread".to_owned(), field(Unknown::Thread, thread)));
            }
            let record = RestrictedExpression::new_record(fields).map_err(|source| {
                RequestError::Context {
                    message: source.to_string(),
                }
            })?;
            extra.push(("conversation".to_owned(), record));
        }
        if unknown.contains(&Unknown::Subject) {
            request.context.subject = None;
        }
        if let Some(target) = watch {
            extra.push(watch_event(target)?);
        }
        for key in [Unknown::Subject, Unknown::Github, Unknown::Request] {
            let name = key.name();
            if unknown.contains(&key) {
                extra.push((name.to_owned(), RestrictedExpression::new_unknown(name)));
            }
        }
        let entities = self.request_entities(&request.target)?;
        let (request, _) = self.build_request(request, RequestFacts::Preview(extra))?;
        let mut access = Access::Allowed;
        for policies in chats.policies(unknown) {
            let response = self
                .authorizer
                .is_authorized_partial(&request, policies, &entities);
            access = access.intersect(Self::preview_decision(&response, unknown)?);
        }
        Ok(access)
    }

    fn preview_decision(
        response: &cedar_policy::PartialResponse,
        unknown: &[Unknown],
    ) -> Result<Access, RequestError> {
        if response.definitely_errored().next().is_some() {
            return Ok(Access::Denied);
        }
        match response.decision() {
            Some(Decision::Deny) => return Ok(Access::Denied),
            Some(Decision::Allow) => return Ok(Access::Allowed),
            None => {}
        }
        let permitted = response
            .definitely_satisfied()
            .any(|policy| policy.effect() == Effect::Permit);
        let mut pending = BTreeSet::new();
        for residual in response.nontrivial_residuals() {
            if permitted && residual.effect() == Effect::Permit {
                continue;
            }
            let expr = residual
                .to_json()
                .map_err(|source| RequestError::Residual {
                    message: source.to_string(),
                })?;
            residual_fields(&expr, unknown, &mut pending);
        }
        if pending.is_empty() {
            pending.extend(unknown);
        }
        Ok(Access::Conditional(pending))
    }

    pub fn referenced_capabilities(&self) -> impl Iterator<Item = &CapabilityId> {
        self.referenced_capabilities.iter()
    }

    #[must_use]
    pub fn names_in_a_permit(&self, capability: &CapabilityId) -> bool {
        match &self.permit_reach {
            PermitReach::AnyAction => true,
            PermitReach::Named(named) => named.contains(capability),
        }
    }

    #[must_use]
    pub fn policy_count(&self) -> usize {
        self.policy_count
    }

    #[must_use]
    pub fn digest(&self) -> &str {
        &self.digest
    }

    fn build_request(
        &self,
        request: PolicyRequest,
        request_facts: RequestFacts,
    ) -> Result<(cedar_policy::Request, Option<OpaqueBody>), RequestError> {
        let PolicyRequest {
            principal,
            target,
            context,
        } = request;
        let skip_schema = match request_facts {
            RequestFacts::Absent => false,
            RequestFacts::Known(_) | RequestFacts::Preview(_) => true,
        };
        let action = entity_uid(&self.entity_types.action, target.action());
        let principal = entity_uid(&self.entity_types.principal, principal.as_str());
        let judged = |effect: EffectKind, risk: RiskLevel| {
            serde_json::Map::from_iter([
                ("effect".to_owned(), json!(effect.to_string())),
                ("risk".to_owned(), json!(risk.to_string())),
            ])
        };
        let (resource, mut attributes) = match target {
            PolicyTarget::Capability {
                provider,
                effect,
                risk,
                ..
            } => (
                entity_uid(&self.entity_types.provider, provider.as_str()),
                judged(effect, risk),
            ),
            PolicyTarget::Memory {
                memory,
                effect,
                risk,
                ..
            } => (
                entity_uid(&self.entity_types.memory, memory.as_str()),
                judged(effect, risk),
            ),
            PolicyTarget::AgentPrompt { agent } => (
                entity_uid(&self.entity_types.agent, agent.as_str()),
                serde_json::Map::new(),
            ),
            PolicyTarget::SecretUse {
                secret,
                capability,
                provider,
                sink,
                selection,
            } => (
                entity_uid(&self.entity_types.secret, secret.as_str()),
                serde_json::Map::from_iter([
                    ("capability".to_owned(), json!(capability.to_string())),
                    ("provider".to_owned(), json!(provider.to_string())),
                    ("sink".to_owned(), json!(sink.to_string())),
                    ("selection".to_owned(), json!(selection.as_str())),
                ]),
            ),
        };
        for (name, value) in [
            ("via", context.via),
            ("subject", context.subject),
            ("agent", context.agent),
            ("transportKind", context.transport_kind),
            ("transport", context.transport),
            ("trigger", context.trigger),
            ("startedBy", context.started_by),
        ] {
            if let Some(value) = value {
                attributes.insert(name.to_owned(), json!(value));
            }
        }
        if let Some(conversation) = context.conversation {
            let mut fields = serde_json::Map::from_iter([
                ("kind".to_owned(), json!(conversation.kind)),
                ("id".to_owned(), json!(conversation.id)),
            ]);
            if let Some(container) = conversation.container {
                fields.insert("container".to_owned(), json!(container));
            }
            if let Some(thread) = conversation.thread {
                fields.insert("thread".to_owned(), json!(thread));
            }
            attributes.insert("conversation".to_owned(), fields.into());
        }
        if let Some(comment) = context.comment {
            let (owner, repo) = comment.repository.as_str().split_once('/').ok_or_else(|| {
                RequestError::Context {
                    message: "expected a GitHub owner and repository".to_owned(),
                }
            })?;
            attributes.insert(
                "comment".to_owned(),
                json!({"owner":owner, "repo":repo, "number":comment.number}),
            );
        }
        if let Some(event) = context.event {
            let (owner, repo) = event.repository().as_str().split_once('/').ok_or_else(|| {
                RequestError::Context {
                    message: "expected a GitHub owner and repository".to_owned(),
                }
            })?;
            let mut facts = json!({"source": "github", "owner": owner, "repo": repo});
            if let dekopon_core::github::WakeEvent::Numbered(target) = event {
                facts["number"] = json!(target.number);
            }
            attributes.insert("event".to_owned(), facts);
        }
        let github_schema = if let Some(github) = context.github {
            attributes.insert("github".to_owned(), github);
            Some((&self.schema, &action))
        } else {
            None
        };
        let context =
            Context::from_json_value(attributes.into(), github_schema).map_err(|source| {
                RequestError::Context {
                    message: source.to_string(),
                }
            })?;
        let merge_error = |source: cedar_policy::ContextCreationError| RequestError::Context {
            message: source.to_string(),
        };
        let (context, opaque_body) = match request_facts {
            RequestFacts::Known(facts) => {
                let (request, opaque_body) = facts.context()?;
                (context.merge(request).map_err(merge_error)?, opaque_body)
            }
            RequestFacts::Preview(extra) => (context.merge(extra).map_err(merge_error)?, None),
            RequestFacts::Absent => (context, None),
        };
        let schema = if skip_schema {
            None
        } else {
            Some(&self.schema)
        };
        cedar_policy::Request::new(principal, action, resource, context, schema)
            .map(|request| (request, opaque_body))
            .map_err(|source| RequestError::Schema {
                message: source.to_string(),
            })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Access {
    Denied,
    Conditional(BTreeSet<Unknown>),
    Allowed,
}

impl Access {
    #[must_use]
    pub fn intersect(self, other: Self) -> Self {
        match (self, other) {
            (Self::Denied, _) | (_, Self::Denied) => Self::Denied,
            (Self::Allowed, access) | (access, Self::Allowed) => access,
            (Self::Conditional(mut fields), Self::Conditional(other)) => {
                fields.extend(other);
                Self::Conditional(fields)
            }
        }
    }

    #[must_use]
    pub fn union(self, other: Self) -> Self {
        match (self, other) {
            (Self::Allowed, _) | (_, Self::Allowed) => Self::Allowed,
            (Self::Denied, access) | (access, Self::Denied) => access,
            (Self::Conditional(mut fields), Self::Conditional(other)) => {
                fields.extend(other);
                Self::Conditional(fields)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Unknown {
    Id,
    Container,
    Thread,
    Subject,
    Github,
    Request,
    WatchTarget,
}

impl Unknown {
    const fn name(self) -> &'static str {
        match self {
            Self::Id => "id",
            Self::Container => "container",
            Self::Thread => "thread",
            Self::Subject => "subject",
            Self::Github => "github",
            Self::Request => "request",
            Self::WatchTarget => "event",
        }
    }
}

#[derive(Clone, Copy)]
pub enum WatchTarget {
    Numbered,
    Run,
}

fn watch_event(target: WatchTarget) -> Result<(String, RestrictedExpression), RequestError> {
    let name = Unknown::WatchTarget.name();
    let source = (
        "source".to_owned(),
        RestrictedExpression::new_string("github".to_owned()),
    );
    let number = match target {
        WatchTarget::Numbered => Some("number"),
        WatchTarget::Run => None,
    };
    let target = ["owner", "repo"].into_iter().chain(number).map(|field| {
        (
            field.to_owned(),
            RestrictedExpression::new_unknown(format!("{name}.{field}")),
        )
    });
    let event = RestrictedExpression::new_record(std::iter::once(source).chain(target)).map_err(
        |source| RequestError::Context {
            message: source.to_string(),
        },
    )?;
    Ok((name.to_owned(), event))
}

fn residual_fields(expr: &serde_json::Value, unknown: &[Unknown], fields: &mut BTreeSet<Unknown>) {
    use serde_json::Value;
    match expr {
        Value::Object(object) => {
            if let Some(name) = object
                .get("unknown")
                .and_then(|call| call[0]["Value"].as_str())
            {
                let root = name.split_once('.').map_or(name, |(root, _)| root);
                fields.extend(unknown.iter().copied().filter(|field| field.name() == root));
            }
            for child in object.values() {
                residual_fields(child, unknown, fields);
            }
        }
        Value::Array(values) => {
            for child in values {
                residual_fields(child, unknown, fields);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

enum RequestFacts {
    Preview(Vec<(String, RestrictedExpression)>),
    Absent,
    Known(HttpRequestFacts),
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum RequestError {
    #[error("could not inspect the conditional policy: {message}")]
    Residual { message: String },
    #[error("trusted routing context could not be assembled: {message}")]
    Context { message: String },
    #[error("request does not validate against the policy schema: {message}")]
    Schema { message: String },
}

fn apply_annotated_ids(policies: &PolicySet) -> Result<PolicySet, PolicyBuildError> {
    let mut renamed = PolicySet::new();
    let mut seen = BTreeSet::new();
    for policy in policies.policies() {
        let id = match policy.annotation("id") {
            Some(annotation) => {
                if annotation.is_empty()
                    || annotation.len() > MAX_POLICY_ID_BYTES
                    || !annotation.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_')
                    })
                {
                    return Err(PolicyBuildError::InvalidPolicyId {
                        policy: policy.id().to_string(),
                    });
                }
                PolicyId::new(annotation)
            }
            None => {
                return Err(PolicyBuildError::MissingPolicyId {
                    policy: policy.id().to_string(),
                });
            }
        };
        if !seen.insert(id.to_string()) {
            return Err(PolicyBuildError::DuplicatePolicyId {
                policy: id.to_string(),
            });
        }
        renamed
            .add(policy.new_id(id))
            .map_err(|source| PolicyBuildError::Parse {
                messages: vec![source.to_string()],
                offsets: Vec::new(),
            })?;
    }
    Ok(renamed)
}

fn add_broker_permits(policies: &mut PolicySet, generated: &str) -> Result<(), PolicyBuildError> {
    if let Some(policy) = policies.policies().find(|policy| {
        policy
            .id()
            .to_string()
            .starts_with(RESERVED_POLICY_ID_PREFIX)
    }) {
        return Err(PolicyBuildError::ReservedPolicyId {
            policy: policy.id().to_string(),
        });
    }
    let parse = |messages: Vec<String>| PolicyBuildError::Parse {
        messages,
        offsets: Vec::new(),
    };
    let builtin = PolicySet::from_str(&format!("{DEFAULT_SECRET_USE_POLICY}\n{generated}"))
        .map_err(|source| parse(source.iter().map(ToString::to_string).collect()))?;
    for policy in apply_annotated_ids(&builtin)?.policies() {
        policies
            .add(policy.clone())
            .map_err(|source| parse(vec![source.to_string()]))?;
    }
    Ok(())
}

fn inspect_request_shapes(
    policies: &PolicySet,
) -> Result<(PolicySet, Vec<String>), PolicyBuildError> {
    let mut ordinary = PolicySet::new();
    let mut invalid = Vec::new();
    for policy in policies.policies() {
        let est = policy.to_json().map_err(|source| PolicyBuildError::Parse {
            messages: vec![source.to_string()],
            offsets: Vec::new(),
        })?;
        if !references_request(&est) {
            ordinary
                .add(policy.clone())
                .map_err(|source| PolicyBuildError::Parse {
                    messages: vec![source.to_string()],
                    offsets: Vec::new(),
                })?;
            continue;
        }
        let guard = json!({"kind": "when", "body": {"has": {
            "left": {"Var": "context"}, "attr": "request"
        }}});
        if policy.effect() != Effect::Forbid || est["conditions"][0] != guard {
            invalid.push(policy.id().to_string());
        }
    }
    invalid.sort();
    Ok((ordinary, invalid))
}

fn references_request(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(fields) => {
            let refers = [".", "has"].into_iter().any(|op| {
                fields.get(op).is_some_and(|expr| {
                    expr.get("left") == Some(&json!({"Var": "context"}))
                        && (expr.get("attr") == Some(&json!("request"))
                            || expr
                                .get("attr")
                                .and_then(serde_json::Value::as_array)
                                .and_then(|path| path.first())
                                == Some(&json!("request")))
                })
            });
            refers || fields.values().any(references_request)
        }
        serde_json::Value::Array(values) => values.iter().any(references_request),
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_) => false,
    }
}

fn refuse_non_canonical_literals(policies: &PolicySet) -> Result<(), PolicyBuildError> {
    for policy in policies.policies() {
        let est = policy.to_json().map_err(|source| PolicyBuildError::Parse {
            messages: vec![source.to_string()],
            offsets: Vec::new(),
        })?;
        let id = policy.id().to_string();
        literal_walk(&est, &id)?;
    }
    Ok(())
}

fn literal_walk(value: &serde_json::Value, policy: &str) -> Result<(), PolicyBuildError> {
    let serde_json::Value::Object(fields) = value else {
        if let serde_json::Value::Array(values) = value {
            for value in values {
                literal_walk(value, policy)?;
            }
        }
        return Ok(());
    };
    if let Some(serde_json::Value::String(literal)) = fields.get("Value")
        && is_drn_text(literal)
        && literal.bytes().any(|byte| byte.is_ascii_uppercase())
    {
        return Err(non_canonical_drn(policy, literal));
    }
    if let Some(like) = fields.get("like") {
        // The EST may hold a literal run as one piece per character, so runs are rejoined.
        let mut pieces = vec![String::new()];
        for piece in like
            .get("pattern")
            .and_then(serde_json::Value::as_array)
            .into_iter()
            .flatten()
        {
            match (
                piece.get("Literal").and_then(serde_json::Value::as_str),
                pieces.last_mut(),
            ) {
                (Some(literal), Some(run)) => run.push_str(literal),
                (Some(_), None) | (None, _) => pieces.push(String::new()),
            }
        }
        let subject = is_context_subject(like.get("left"));
        let checked = subject || pieces.iter().any(|piece| is_drn_text_anywhere(piece));
        if checked
            && pieces
                .iter()
                .any(|piece| piece.bytes().any(|byte| byte.is_ascii_uppercase()))
        {
            return Err(PolicyBuildError::NonCanonicalPattern {
                policy: policy.to_owned(),
            });
        }
        if subject
            && pieces.first().is_some_and(|prefix| {
                Namespace::Github.kinds().iter().any(|kind| {
                    kind.is_id_form()
                        && prefix.starts_with(&format!("drn:github:{}:", kind.as_str()))
                })
            })
        {
            return Err(PolicyBuildError::IdFormSubject {
                policy: policy.to_owned(),
                value: pieces.join("*"),
            });
        }
    }
    for operator in ["==", "!=", "contains", "containsAny", "containsAll"] {
        let Some(operands) = fields.get(operator) else {
            continue;
        };
        let (left, right) = (operands.get("left"), operands.get("right"));
        for (subject, other) in [(left, right), (right, left)] {
            if mentions_context_subject(subject) {
                subject_literals(other, policy)?;
            }
        }
    }
    for value in fields.values() {
        literal_walk(value, policy)?;
    }
    Ok(())
}

fn is_drn_text(value: &str) -> bool {
    value
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("drn:"))
}

fn is_drn_text_anywhere(value: &str) -> bool {
    value.to_ascii_lowercase().contains("drn:")
}

fn is_context_subject(value: Option<&serde_json::Value>) -> bool {
    value.is_some_and(|value| {
        value.get(".") == Some(&json!({"left": {"Var": "context"}, "attr": "subject"}))
    })
}

fn mentions_context_subject(value: Option<&serde_json::Value>) -> bool {
    is_context_subject(value)
        || value
            .and_then(|value| value.get("Set"))
            .and_then(serde_json::Value::as_array)
            .is_some_and(|elements| {
                elements
                    .iter()
                    .any(|element| is_context_subject(Some(element)))
            })
}

fn subject_literals(
    value: Option<&serde_json::Value>,
    policy: &str,
) -> Result<(), PolicyBuildError> {
    let Some(value) = value else {
        return Ok(());
    };
    let elements = value
        .get("Set")
        .and_then(serde_json::Value::as_array)
        .map_or_else(|| std::slice::from_ref(value), Vec::as_slice);
    for element in elements {
        let Some(literal) = element.get("Value").and_then(serde_json::Value::as_str) else {
            continue;
        };
        match literal.parse::<Subject>() {
            Ok(subject) if subject.canonical() != literal => {
                return Err(non_canonical_drn(policy, literal));
            }
            Ok(subject) if subject.kind().is_id_form() => {
                return Err(PolicyBuildError::IdFormSubject {
                    policy: policy.to_owned(),
                    value: literal.to_owned(),
                });
            }
            Ok(_) => {}
            Err(_) => return Err(non_canonical_drn(policy, literal)),
        }
    }
    Ok(())
}

fn non_canonical_drn(policy: &str, value: &str) -> PolicyBuildError {
    PolicyBuildError::NonCanonicalDrn {
        policy: policy.to_owned(),
        value: value.to_owned(),
    }
}

fn entity_type_name(type_name: &str) -> Result<EntityTypeName, PolicyBuildError> {
    EntityTypeName::from_str(type_name).map_err(|source| PolicyBuildError::Entities {
        message: format!("could not parse entity type {type_name}: {source}"),
    })
}

fn entity_uid(type_name: &EntityTypeName, id: &str) -> EntityUid {
    EntityUid::from_type_name_and_id(type_name.clone(), EntityId::new(id))
}

fn classify_policies(
    policies: &PolicySet,
    world: &PolicyWorld,
    handling: Handling,
    resources: &mut BTreeSet<SecretDrn>,
) -> Result<(BTreeSet<CapabilityId>, Vec<UnresolvedName>), PolicyBuildError> {
    let mut referenced_capabilities = BTreeSet::new();
    let mut unresolved = world.classify_action_groups(handling)?;
    let action_groups = world.action_groups();
    for policy in policies.policies() {
        let id = policy.id().to_string();
        for uid in policy.entity_literals() {
            let type_name = uid.type_name().to_string();
            let value = uid.id().unescaped().to_owned();
            match type_name.as_str() {
                PRINCIPAL_TYPE => {
                    let principal = value.parse::<PrincipalId>().map_err(|source| {
                        PolicyBuildError::MalformedPrincipal {
                            policy: id.clone(),
                            principal: value.clone(),
                            source,
                        }
                    })?;
                    if !world.principals.contains(&principal) {
                        return Err(PolicyBuildError::UnknownPrincipal {
                            policy: id.clone(),
                            principal: value,
                        });
                    }
                }
                PROVIDER_TYPE => {
                    let parsed = value.parse::<ProviderId>().ok();
                    let declared = parsed
                        .as_ref()
                        .is_some_and(|provider| world.providers.contains(provider));
                    if !declared {
                        // A literal outside the identifier grammar is treated as a typo, not
                        // tolerated, since tolerating it would drop it from the phantom set and
                        // surface as an unexplained raw Cedar failure.
                        if parsed.is_none() || handling == Handling::Refuse {
                            return Err(PolicyBuildError::UnknownProvider {
                                policy: id.clone(),
                                provider: value,
                            });
                        }
                        unresolved.push(UnresolvedName {
                            policy: id.clone(),
                            name: value,
                            kind: UnresolvedKind::Provider,
                        });
                    }
                }
                GROUP_TYPE => {
                    let group = value.parse::<GroupId>().map_err(|source| {
                        PolicyBuildError::MalformedGroup {
                            policy: id.clone(),
                            group: value.clone(),
                            source,
                        }
                    })?;
                    if !world.groups().contains(&group) {
                        return Err(PolicyBuildError::UnknownGroup {
                            policy: id.clone(),
                            group: value,
                        });
                    }
                }
                SECRET_TYPE => {
                    let secret = value.parse::<SecretDrn>().map_err(|source| {
                        PolicyBuildError::MalformedSecret {
                            policy: id.clone(),
                            secret: value.clone(),
                            source,
                        }
                    })?;
                    if secret.as_str() != value {
                        return Err(PolicyBuildError::NonCanonicalSecret {
                            policy: id.clone(),
                            secret: value,
                        });
                    }
                    if !world.covers_secret(&secret)
                        && !world
                            .secrets()
                            .flat_map(SecretDrn::parents)
                            .any(|parent| parent == secret)
                    {
                        return Err(PolicyBuildError::UnknownSecret {
                            policy: id.clone(),
                            secret: value,
                        });
                    }
                    resources.insert(secret);
                }
                MEMORY_TYPE => {
                    if !world.memories.iter().any(|memory| memory.as_str() == value) {
                        return Err(PolicyBuildError::UnknownMemory {
                            policy: id.clone(),
                            memory: value,
                        });
                    }
                }
                ACTION_TYPE if reserved_action(&value) => continue,
                ACTION_TYPE => {
                    if let Some(members) = action_groups.get(&value) {
                        if world.configured_groups.contains_key(&value) {
                            referenced_capabilities
                                .extend(members.iter().map(|&capability| capability.clone()));
                        }
                        continue;
                    }
                    if action_group_provider(&value).is_some() {
                        if handling == Handling::Refuse {
                            return Err(PolicyBuildError::UnknownAction {
                                policy: id.clone(),
                                action: value,
                            });
                        }
                        unresolved.push(UnresolvedName {
                            policy: id.clone(),
                            name: value,
                            kind: UnresolvedKind::ActionGroup,
                        });
                        continue;
                    }
                    let parsed = value.parse::<CapabilityId>().ok();
                    match parsed
                        .clone()
                        .filter(|capability| world.capabilities.contains_key(capability))
                    {
                        Some(capability) => {
                            referenced_capabilities.insert(capability);
                        }
                        None => {
                            if parsed.is_none() || handling == Handling::Refuse {
                                return Err(PolicyBuildError::UnknownAction {
                                    policy: id.clone(),
                                    action: value,
                                });
                            }
                            unresolved.push(UnresolvedName {
                                policy: id.clone(),
                                name: value,
                                kind: UnresolvedKind::Capability,
                            });
                        }
                    }
                }
                AGENT_TYPE => {}
                other => {
                    return Err(PolicyBuildError::UnknownEntityType {
                        policy: id.clone(),
                        entity_type: other.to_owned(),
                    });
                }
            }
        }
    }
    Ok((referenced_capabilities, unresolved))
}

fn permit_reach(policies: &PolicySet, world: &PolicyWorld) -> PermitReach {
    let groups = world.action_groups();
    let mut named = BTreeSet::new();
    for policy in policies.policies() {
        match policy.effect() {
            Effect::Permit => {}
            Effect::Forbid => continue,
        }
        match policy.action_constraint() {
            ActionConstraint::Any => return PermitReach::AnyAction,
            ActionConstraint::In(_) | ActionConstraint::Eq(_) => {}
        }
        for uid in policy.entity_literals() {
            if uid.type_name().to_string() != ACTION_TYPE {
                continue;
            }
            let value = uid.id().unescaped();
            if let Some(members) = groups.get(value) {
                named.extend(members.iter().map(|&capability| capability.clone()));
            } else if let Ok(capability) = value.parse::<CapabilityId>()
                && world.capabilities.contains_key(&capability)
            {
                named.insert(capability);
            }
        }
    }
    PermitReach::Named(named)
}

fn reserved_action(value: &str) -> bool {
    matches!(value, AGENT_PROMPT_ACTION | SECRET_USE_ACTION)
}

fn action_group_provider(value: &str) -> Option<ProviderId> {
    value
        .strip_suffix(PROVIDER_GROUP_SUFFIX)
        .or_else(|| value.strip_suffix(READ_ONLY_GROUP_SUFFIX))?
        .parse()
        .ok()
}

fn secret_entity(kind: &EntityTypeName, secret: &SecretDrn) -> Entity {
    Entity::new_no_attrs(
        entity_uid(kind, secret.as_str()),
        secret
            .parents()
            .map(|parent| entity_uid(kind, parent.as_str()))
            .collect(),
    )
}

fn build_entities(
    world: &PolicyWorld,
    schema: &Schema,
    index: &secret_use::SecretUseIndex,
) -> Result<Entities, PolicyBuildError> {
    let principal_type = entity_type_name(PRINCIPAL_TYPE)?;
    let group_type = entity_type_name(GROUP_TYPE)?;
    let mut entities = Vec::new();
    for principal in &world.principals {
        let parents = world
            .memberships
            .get(principal)
            .into_iter()
            .flatten()
            .map(|group| entity_uid(&group_type, group.as_str()))
            .collect::<HashSet<_>>();
        entities.push(
            Entity::new(
                entity_uid(&principal_type, principal.as_str()),
                [(
                    "kind".to_owned(),
                    RestrictedExpression::new_string(
                        world.principal_kind(principal).as_str().to_owned(),
                    ),
                )]
                .into_iter()
                .collect(),
                parents,
            )
            .map_err(|source| PolicyBuildError::Entities {
                message: source.to_string(),
            })?,
        );
    }
    for group in world.groups() {
        entities.push(Entity::new_no_attrs(
            entity_uid(&group_type, group.as_str()),
            HashSet::new(),
        ));
    }
    for (type_name, ids) in [
        (
            PROVIDER_TYPE,
            world
                .providers
                .iter()
                .chain(world.phantom_providers.iter())
                .map(ProviderId::as_str)
                .collect::<Vec<_>>(),
        ),
        (
            MEMORY_TYPE,
            world
                .memories
                .iter()
                .map(MemoryName::as_str)
                .collect::<Vec<_>>(),
        ),
    ] {
        let type_name = entity_type_name(type_name)?;
        for id in ids {
            entities.push(Entity::new_no_attrs(
                entity_uid(&type_name, id),
                HashSet::new(),
            ));
        }
    }
    let secret_type = entity_type_name(SECRET_TYPE)?;
    entities.extend(
        index
            .resources
            .iter()
            .map(|secret| secret_entity(&secret_type, secret)),
    );
    let actions = schema
        .action_entities()
        .map_err(|source| PolicyBuildError::Entities {
            message: source.to_string(),
        })?;
    Entities::from_entities(entities.into_iter().chain(actions), Some(schema)).map_err(|source| {
        PolicyBuildError::Entities {
            message: source.to_string(),
        }
    })
}

fn policy_digest(
    policies: &PolicySet,
    world: &PolicyWorld,
    unresolved: &[UnresolvedName],
) -> Result<String, PolicyBuildError> {
    let canonical = policies
        .policies()
        .map(|policy| {
            let json = policy
                .to_json()
                .map_err(|source| PolicyBuildError::Digest {
                    policy: policy.id().to_string(),
                    message: source.to_string(),
                })?
                .to_string();
            Ok((policy.id().to_string(), json))
        })
        .collect::<Result<BTreeMap<_, _>, PolicyBuildError>>()?;

    let mut hasher = Sha256::new();
    hasher.update(DIGEST_DOMAIN);
    hasher.update(b"policies\0");
    for (id, text) in &canonical {
        hasher.update(id.as_bytes());
        hasher.update([0]);
        hasher.update(text.as_bytes());
        hasher.update([0]);
    }
    hasher.update(b"entities\0");
    for principal in &world.principals {
        hasher.update(format!("{PRINCIPAL_TYPE}::{:?}", principal.as_str()).as_bytes());
        hasher.update([0]);
        hasher.update(world.principal_kind(principal).as_str().as_bytes());
        hasher.update([0]);
        for group in world.memberships.get(principal).into_iter().flatten() {
            hasher.update(format!("in {GROUP_TYPE}::{:?}", group.as_str()).as_bytes());
            hasher.update([0]);
        }
    }
    for provider in &world.providers {
        hasher.update(format!("{PROVIDER_TYPE}::{:?}", provider.as_str()).as_bytes());
        hasher.update([0]);
    }
    for secret in world.secrets() {
        hasher.update(format!("{SECRET_TYPE}::{:?}", secret.as_str()).as_bytes());
        hasher.update([0]);
    }
    for memory in &world.memories {
        hasher.update(format!("{MEMORY_TYPE}::{:?}", memory.as_str()).as_bytes());
        hasher.update([0]);
    }
    for capability in &world.memory_capabilities {
        hasher.update(format!("{capability} takes {MEMORY_TYPE}").as_bytes());
        hasher.update([0]);
    }
    hasher.update(b"actions\0");
    let mut actions = world
        .capabilities
        .keys()
        .map(|capability| capability.as_str())
        .collect::<Vec<_>>();
    actions.push(AGENT_PROMPT_ACTION);
    if world.secrets().next().is_some() {
        actions.push(SECRET_USE_ACTION);
    }
    actions.sort_unstable();
    for action in actions {
        hasher.update(action.as_bytes());
        hasher.update([0]);
    }
    hasher.update(b"action-groups\0");
    for (group, members) in world.action_groups() {
        hasher.update(group.as_bytes());
        hasher.update([0]);
        for member in members {
            hasher.update(member.as_str().as_bytes());
            hasher.update([0]);
        }
    }

    hasher.update(b"phantoms\0");
    let mut phantoms = unresolved
        .iter()
        .map(|entry| format!("{}::{}", entry.kind.label(), entry.name))
        .collect::<Vec<_>>();
    phantoms.sort_unstable();
    phantoms.dedup();
    for phantom in phantoms {
        hasher.update(phantom.as_bytes());
        hasher.update([0]);
    }

    Ok(finish_digest(hasher))
}

fn finish_digest(hasher: Sha256) -> String {
    let mut hex = String::with_capacity(64 + 7);
    hex.push_str("sha256:");
    for byte in hasher.finalize() {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        hex.push(char::from(HEX[usize::from(byte >> 4)]));
        hex.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    hex
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum ActionGroupProblem {
    #[error(
        "actionGroups.{group} must contain ':' and cannot end in '{PROVIDER_GROUP_SUFFIX}' or '{READ_ONLY_GROUP_SUFFIX}'"
    )]
    Name { group: String },
    #[error("actionGroups.{group} names reserved action {member}")]
    Reserved { group: String, member: CapabilityId },
    #[error("actionGroups.{group} names undeclared action {member}")]
    Unknown { group: String, member: CapabilityId },
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum PolicyBuildError {
    #[error("invalid action groups: {}", dekopon_core::bounded_problems(.problems.iter().map(ToString::to_string)))]
    ActionGroups { problems: Vec<ActionGroupProblem> },
    #[error("policy source is {length} bytes; maximum is {maximum}")]
    PolicyTooLarge { length: usize, maximum: usize },
    #[error("policy set contains {count} policies; maximum is {maximum}")]
    TooManyPolicies { count: usize, maximum: usize },
    #[error("policy source could not be parsed: {}", messages.join("; "))]
    Parse {
        messages: Vec<String>,
        offsets: Vec<usize>,
    },
    #[error("policy templates are not supported; write static policies instead")]
    TemplateUnsupported,
    #[error("policy schema could not be generated: {message}")]
    Schema { message: String },
    #[error("policy set failed strict validation: {}", messages.join("; "))]
    Validation { messages: Vec<String> },
    #[error("request policy shape invalid for IDs: {}", policies.join(", "))]
    InvalidRequestShapes { policies: Vec<String> },
    #[error("policy {policy} names undeclared principal {principal:?}")]
    UnknownPrincipal { policy: String, principal: String },
    #[error("policy {policy} names malformed principal {principal:?}")]
    MalformedPrincipal {
        policy: String,
        principal: String,
        #[source]
        source: IdentifierError,
    },
    #[error("policy {policy} names undeclared secret {secret:?}")]
    UnknownSecret { policy: String, secret: String },
    #[error(
        "policy {policy} names undeclared memory {memory:?}; `memories` declares none by that name"
    )]
    UnknownMemory { policy: String, memory: String },
    #[error("policy {policy} names malformed secret DRN {secret:?}")]
    MalformedSecret {
        policy: String,
        secret: String,
        #[source]
        source: dekopon_core::SecretDrnError,
    },
    #[error("policy {policy} names group {group:?}, which no principal belongs to")]
    UnknownGroup { policy: String, group: String },
    #[error("policy {policy} names malformed group {group:?}")]
    MalformedGroup {
        policy: String,
        group: String,
        #[source]
        source: IdentifierError,
    },
    #[error("policy {policy} names undeclared provider {provider:?}")]
    UnknownProvider { policy: String, provider: String },
    #[error("policy {policy} names undeclared action {action:?}")]
    UnknownAction { policy: String, action: String },
    #[error("policy {policy} compares a DRN that is not canonical lowercase: {value:?}")]
    NonCanonicalDrn { policy: String, value: String },
    #[error("policy {policy} has a DRN `like` pattern that is not canonical lowercase")]
    NonCanonicalPattern { policy: String },
    #[error("policy {policy} names secret {secret:?}, which is not canonical lowercase")]
    NonCanonicalSecret { policy: String, secret: String },
    #[error(
        "policy {policy} compares context.subject with the id form {value:?}; context.subject is \
         always the name form, so the comparison never matches"
    )]
    IdFormSubject { policy: String, value: String },
    #[error("policy identifier {policy:?} uses the prefix reserved for the broker's own policies")]
    ReservedPolicyId { policy: String },
    #[error("policy {policy} names unknown entity type {entity_type}")]
    UnknownEntityType { policy: String, entity_type: String },
    #[error("policy {policy} has an @id annotation that is not a bounded portable identifier")]
    InvalidPolicyId { policy: String },
    #[error(
        "policy {policy} has no @id annotation; every statement needs one so audit records name it \
         stably"
    )]
    MissingPolicyId { policy: String },
    #[error("policy identifier {policy:?} is used by more than one policy")]
    DuplicatePolicyId { policy: String },
    #[error(
        "policy world conflicts: reserved actions {reserved:?}; duplicate capabilities {duplicates:?}"
    )]
    WorldConflicts {
        reserved: Vec<CapabilityId>,
        duplicates: Vec<CapabilityId>,
    },
    #[error("policy entity store could not be built: {message}")]
    Entities { message: String },
    #[error("policy {policy} could not be canonicalized for the policy digest: {message}")]
    Digest { policy: String, message: String },
}

#[cfg(test)]
mod github_fixture_tests;
#[cfg(test)]
mod tests;
