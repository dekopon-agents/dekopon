//! ```compile_fail
//! use dekopon_broker::AuthenticatedContext;
//! use serde::de::DeserializeOwned;
//!
//! fn require_deserializable<T: DeserializeOwned>() {}
//!
//! fn main() {
//!     require_deserializable::<AuthenticatedContext>();
//! }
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
    collections::{BTreeMap, BTreeSet},
    fmt,
    ops::ControlFlow,
    sync::Arc,
    time::Instant,
};

mod access;
pub use access::{SessionAccess, ToolAccess};
pub use dekopon_policy::{Access, ChatPartition, RequestError, Unknown};
mod continuity;
mod credentials;
mod egress;
mod question;
mod vm_preconditions;
pub use vm_preconditions::{IssuedToken, VmLoginError};

pub use continuity::{
    CandidateReport, ContinuityCandidate, ContinuityDigest, ContinuityDigestError,
    ContinuityMigration, ContinuityReport, HostLimitFields, HostLimitOverrides, MemoryOverrides,
    OperationalOverrides, StorageOverrides,
};
use continuity::{ContinuityState, OperationalSnapshot};
pub use credentials::{
    AgentCredentials, BoundCapability, CredentialAccess, CredentialListing, CredentialProblem,
    CredentialRole, CredentialRow, CredentialWarning, ProviderCredentials, UncredentialedRow,
};
pub use egress::{
    CookieEntry, CookieSet, EgressError, EgressHeaderValue, EgressProfile, EgressProfileMaterial,
    EgressPush, EgressReturn, PushedToken, TokenTarget,
};

pub fn check_secret(
    sink: SecretSinkKind,
    secret: &[u8],
) -> Result<(), dekopon_broker_host::HttpConfigurationError> {
    match sink {
        SecretSinkKind::HttpBearer | SecretSinkKind::HttpBot | SecretSinkKind::HttpHeader => {
            dekopon_broker_host::check_token_secret(secret).map(drop)
        }
        SecretSinkKind::HttpBasic => dekopon_broker_host::check_basic_secret(secret),
        SecretSinkKind::VmEgressProfile => egress::check_egress_token(secret).map(drop),
        // Only a signed JWT source binds here, and it issues its own token.
        SecretSinkKind::VmPrecondition => Ok(()),
    }
}

use async_trait::async_trait;
use dekopon_broker_host::{
    BoundCredential, BrokerHostError, BrokerProviderRegistry, CommandRunOutcome, HttpCallEvidence,
    ProviderCapability, ProviderManifest, StorageRejection,
};
use dekopon_broker_protocol::gateway_control::{ConfirmedKey, MAIL_WHO_OPERATION, Scope};
pub use dekopon_broker_protocol::{
    Attestation, AvailableCapability, ChatMemorySurface, ChatScopeClaim, ChatTransportKind,
    Conversation, ConversationKind, ConversationKindMatch, ConversationMatch,
    ConversationMatchProblem, DeliveredAnswer, DeliveredTurnRequest, DeliveryIdentity,
    InvocationRequest, RouteKind, Trigger,
};
use dekopon_capability::{
    AuthorizationError, ChatSlot, ChatSlotValues, DecisionReference, EffectKind, Evidence,
    ExecutionConstraints, HttpConstraints, HttpConstraintsError, InvocationOutcome,
    InvocationResult, ProposedInvocation, SecretUseGrant, StorageAccess, StorageConstraints,
    StorageInterface, StorageIsolation, StorageRetention, StorageScope, broker::AuthorizationGate,
};
use dekopon_concurrency::offload;
use dekopon_core::{
    Actor, AgentId, AttestedSubject, CapabilityId, InvocationId, PrincipalId, PrincipalKind,
    ProviderFailureDetail, ProviderId, Redacted, RiskLevel, SecretBytes, SecretDrn, SecretSinkKind,
    SecretUseProposal, Subject, SubjectKind, SubjectScope, TraceId,
};
pub use dekopon_policy::{AGENT_PROMPT_ACTION, PolicyBuildError, PolicyEngine, PolicyWorld};
use dekopon_policy::{
    PolicyContext, PolicyConversation, PolicyDecision, PolicyRequest, PolicyTarget, SecretSelection,
};
pub use dekopon_storage_host::Carried;
use dekopon_storage_host::{
    AttestedConversation, ContinuityPolicy, Failure, GrantContinuity, MemoryContinuity, PoolCarry,
    PoolIdentity, PoolIsolation, QuotaLimit, QuotaRefusal, RetentionPolicies, StorageEvidence,
    StorageFailureClass, StorageGrantPreparation, StorageGrantRequest, StorageScopeCommitment,
    WorkspaceError,
};
pub use question::ForeignCapability;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use tracing::Instrument as _;

const MAX_POLICY_SCOPE_ENTRIES: usize = 64;
const POLICY_STACK_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_SECRET_BINDINGS: usize = 1024;
const EVIDENCE_HASH_DOMAIN: &[u8] = b"dekopon-evidence-v1\0";
const POLICY_EVIDENCE_MEDIA_TYPE: &str = "application/vnd.dekopon.policy-decision+json";
const HTTP_EVIDENCE_MEDIA_TYPE: &str = "application/vnd.dekopon.http-evidence+json";
const STORAGE_EVIDENCE_MEDIA_TYPE: &str = "application/vnd.dekopon.storage-evidence+json";

const UNROUTED_RECORD_CAPABILITY: &str = "memory.chat.record";
const MEMORY_MIN_TURN_LINE_BYTES: u64 = 241;
const MEMORY_PROVIDER_INPUT_OVERHEAD_BYTES: u64 = 4 * 1024;
const MEMORY_QUERY_JSON_EXPANSION: u64 = 6;
const MEMORY_WORKING_SET_OVERHEAD_BYTES: u64 = 4 * 1024 * 1024;
const MEMORY_MIN_RESULT_BYTES: u64 = 30;
const MEMORY_LOGICAL_FILES: u64 = 1;
const MEMORY_RECORD_FIXED_HOST_CALLS: u64 = 3;
const MEMORY_FUEL_BASE: u64 = 10_000_000;
const MEMORY_FUEL_PER_WORK_BYTE: u64 = 256;
const MEMORY_READ_CHUNK_BYTES: u64 = 256 * 1024;

#[derive(Clone, Debug, Deserialize)]
#[serde(untagged, deny_unknown_fields, rename_all_fields = "camelCase")]
pub enum ChatMemory {
    Journal { continuity_policy: ContinuityPolicy },
    Durable(ChatMemoryConfig),
}

impl ChatMemory {
    #[must_use]
    pub fn durable(&self) -> Option<&ChatMemoryConfig> {
        match self {
            Self::Journal { .. } => None,
            Self::Durable(config) => Some(config),
        }
    }

    #[must_use]
    pub fn continuity_policy(&self) -> ContinuityPolicy {
        match self {
            Self::Journal { continuity_policy } => *continuity_policy,
            Self::Durable(config) => config.continuity_policy,
        }
    }
}

impl From<ChatMemoryConfig> for ChatMemory {
    fn from(config: ChatMemoryConfig) -> Self {
        Self::Durable(config)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ChatMemoryConfig {
    #[serde(default)]
    pub continuity_policy: ContinuityPolicy,
    pub enabled_agents: Vec<AgentId>,
    pub max_lookback_turns: u32,
    pub max_recent_turns: u32,
    pub max_search_results: u32,
    pub max_query_bytes: u64,
    pub max_result_bytes: u64,
    pub max_turn_bytes: u64,
    pub compaction_target_bytes: u64,
    pub compaction_threshold_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuity_migration: Option<ContinuityMigration>,
}

impl ChatMemoryConfig {
    pub fn validate(
        &self,
        storage: &dekopon_storage_host::StorageLimits,
    ) -> Result<(), BrokerBuildError> {
        let positive = [
            u64::from(self.max_lookback_turns),
            u64::from(self.max_recent_turns),
            u64::from(self.max_search_results),
            self.max_query_bytes,
            self.max_result_bytes,
            self.max_turn_bytes,
            self.compaction_target_bytes,
            self.compaction_threshold_bytes,
        ];
        let unique_agents = self.enabled_agents.iter().collect::<BTreeSet<_>>();
        if self.enabled_agents.is_empty()
            || unique_agents.len() != self.enabled_agents.len()
            || positive.contains(&0)
            || self.max_recent_turns > self.max_lookback_turns
            || self.max_search_results > self.max_lookback_turns
            || self.compaction_target_bytes >= self.compaction_threshold_bytes
            || self.compaction_threshold_bytes > storage.max_file_bytes
            || self.max_turn_bytes < MEMORY_MIN_TURN_LINE_BYTES
            || self.max_result_bytes < MEMORY_MIN_RESULT_BYTES
            || self
                .continuity_migration
                .as_ref()
                .is_some_and(|migration| !migration.valid())
        {
            return Err(BrokerBuildError::InvalidChatMemory);
        }
        let retained = u64::from(self.max_lookback_turns)
            .checked_mul(self.max_turn_bytes)
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        // read-file charges a full CHUNK even on a partial final call.
        let read_budget = round_up(self.compaction_threshold_bytes, MEMORY_READ_CHUNK_BYTES)?;
        let host_calls = read_budget
            .checked_div(MEMORY_READ_CHUNK_BYTES)
            .and_then(|value| value.checked_add(MEMORY_RECORD_FIXED_HOST_CALLS))
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        let write_budget = self
            .compaction_target_bytes
            .checked_add(self.max_turn_bytes)
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        let threshold_with_append = self
            .compaction_threshold_bytes
            .checked_add(self.max_turn_bytes)
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        let namespace_headroom = threshold_with_append
            .checked_add(32 * 4_096)
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        if retained > self.compaction_target_bytes
            || MEMORY_READ_CHUNK_BYTES > storage.max_read_bytes_per_call
            || self.max_turn_bytes > storage.max_write_bytes_per_call
            || self.compaction_target_bytes > storage.max_write_bytes_per_call
            || threshold_with_append > storage.max_file_bytes
            || read_budget > storage.max_read_bytes_per_invocation
            || write_budget > storage.max_write_bytes_per_invocation
            || host_calls > storage.max_host_calls_per_invocation
            || storage.max_files_per_namespace < MEMORY_LOGICAL_FILES
            || namespace_headroom > storage.max_namespace_bytes
            || self.max_query_bytes > 256 * 1024
            || self.max_result_bytes > 1024 * 1024
        {
            return Err(BrokerBuildError::InvalidChatMemory);
        }
        Ok(())
    }

    fn maximum_provider_input_bytes(&self) -> Result<u64, BrokerBuildError> {
        let record = self
            .max_turn_bytes
            .checked_add(MEMORY_PROVIDER_INPUT_OVERHEAD_BYTES)
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        let search = self
            .max_query_bytes
            .checked_mul(MEMORY_QUERY_JSON_EXPANSION)
            .and_then(|value| value.checked_add(MEMORY_PROVIDER_INPUT_OVERHEAD_BYTES))
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        Ok(record.max(search))
    }

    fn maximum_provider_working_set_bytes(&self) -> Result<u64, BrokerBuildError> {
        self.compaction_threshold_bytes
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(self.compaction_target_bytes.checked_mul(2)?))
            .and_then(|bytes| bytes.checked_add(self.max_turn_bytes))
            .and_then(|bytes| bytes.checked_add(self.max_result_bytes))
            .and_then(|bytes| bytes.checked_add(MEMORY_WORKING_SET_OVERHEAD_BYTES))
            .ok_or(BrokerBuildError::InvalidChatMemory)
    }

    fn minimum_provider_fuel(&self) -> Result<u64, BrokerBuildError> {
        let record_work = self
            .compaction_threshold_bytes
            .checked_add(self.compaction_target_bytes)
            .and_then(|value| value.checked_add(self.max_turn_bytes))
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        let search_work = self
            .compaction_threshold_bytes
            .checked_add(self.max_query_bytes)
            .and_then(|value| value.checked_add(self.max_result_bytes))
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        record_work
            .max(search_work)
            .checked_mul(MEMORY_FUEL_PER_WORK_BYTE)
            .and_then(|value| value.checked_add(MEMORY_FUEL_BASE))
            .ok_or(BrokerBuildError::InvalidChatMemory)
    }

    pub fn validate_host_limits(
        &self,
        host: &dekopon_broker_host::BrokerHostLimits,
    ) -> Result<(), BrokerBuildError> {
        let max_input = u64::try_from(host.max_input_bytes).unwrap_or(u64::MAX);
        let max_memory = u64::try_from(host.max_memory_bytes).unwrap_or(u64::MAX);
        if self.maximum_provider_input_bytes()? > max_input
            || self.maximum_provider_working_set_bytes()? > max_memory
            || self.minimum_provider_fuel()? > host.fuel
        {
            return Err(BrokerBuildError::InvalidChatMemory);
        }
        Ok(())
    }

    #[must_use]
    pub fn enabled_for(&self, agent: &AgentId) -> bool {
        self.enabled_agents.contains(agent)
    }
}

fn round_up(value: u64, multiple: u64) -> Result<u64, BrokerBuildError> {
    value
        .checked_add(multiple.saturating_sub(1))
        .map(|value| value / multiple * multiple)
        .ok_or(BrokerBuildError::InvalidChatMemory)
}

pub const DEFAULT_MAX_CONSTRAINT_SETS: usize = 1_024;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthenticatedContext {
    principal: PrincipalId,
    actor: Actor,
    #[serde(skip_serializing_if = "Option::is_none")]
    via: Option<PrincipalId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attested_subject: Option<Subject>,
    #[serde(skip_serializing_if = "Option::is_none")]
    chat_scope: Option<ChatScopeClaim>,
    #[serde(skip_serializing_if = "Option::is_none")]
    space: Option<PrincipalId>,
}

impl AuthenticatedContext {
    pub fn space_binding(&self) -> Option<dekopon_core::SpaceBinding> {
        let principal = self.space.as_ref()?;
        let scope = self.chat_scope()?;
        let agent = match self.actor() {
            Actor::Agent { agent } => agent,
            Actor::Human { .. } | Actor::Service { .. } => return None,
        };
        Some(dekopon_core::SpaceBinding {
            key: dekopon_core::SpaceKey {
                agent: agent.clone(),
                transport: scope.transport.to_string().into(),
                workspace: scope.conversation.container.clone().map(Into::into),
                channel: scope.conversation.id.clone().into(),
            },
            principal: principal.clone(),
        })
    }

    pub fn new(principal: PrincipalId, actor: Actor) -> Result<Self, ContextError> {
        Self::build(principal, actor, None, None, None)
    }

    pub fn attested(
        principal: PrincipalId,
        actor: Actor,
        via: PrincipalId,
        subject: Subject,
    ) -> Result<Self, ContextError> {
        Self::build(principal, actor, Some(via), Some(subject), None)
    }

    pub fn attested_chat(
        principal: PrincipalId,
        actor: Actor,
        via: PrincipalId,
        subject: Subject,
        scope: ChatScopeClaim,
    ) -> Result<Self, ContextError> {
        Self::build(principal, actor, Some(via), Some(subject), Some(scope))
    }

    fn build(
        principal: PrincipalId,
        actor: Actor,
        via: Option<PrincipalId>,
        attested_subject: Option<Subject>,
        chat_scope: Option<ChatScopeClaim>,
    ) -> Result<Self, ContextError> {
        let actor_principal = match &actor {
            Actor::Human { principal } | Actor::Service { principal } => Some(principal),
            Actor::Agent { .. } => None,
        };
        if actor_principal.is_some_and(|actor_principal| actor_principal != &principal) {
            return Err(ContextError::PrincipalMismatch);
        }
        Ok(Self {
            principal,
            actor,
            via,
            attested_subject,
            chat_scope,
            space: None,
        })
    }

    #[must_use]
    fn with_refused_subject(&self, subject: Subject) -> Self {
        Self {
            principal: self.principal.clone(),
            actor: self.actor.clone(),
            via: None,
            attested_subject: Some(subject),
            chat_scope: None,
            space: None,
        }
    }

    #[must_use]
    pub fn principal(&self) -> &PrincipalId {
        &self.principal
    }

    #[must_use]
    pub fn actor(&self) -> &Actor {
        &self.actor
    }

    #[must_use]
    pub fn via(&self) -> Option<&PrincipalId> {
        self.via.as_ref()
    }

    #[must_use]
    pub fn attested_subject(&self) -> Option<&Subject> {
        self.attested_subject.as_ref()
    }

    #[must_use]
    pub fn chat_scope(&self) -> Option<&ChatScopeClaim> {
        self.chat_scope.as_ref()
    }
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum ContextError {
    #[error("authenticated principal does not match the human or service actor")]
    PrincipalMismatch,
}

#[derive(Debug)]
pub struct AssetInvocationResult {
    pub result: InvocationResult,
    pub assets: dekopon_broker_host::asset::AssetOutputs,
}

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize,
)]
#[serde(rename_all = "camelCase")]
pub enum CapabilityRoute {
    #[default]
    Generic,
    ChatMemoryRecord,
    ChatMemoryRecent,
    ChatMemorySearch,
    ChatMemoryForget,
}

impl CapabilityRoute {
    pub(crate) const CHAT_MEMORY: [Self; 3] = [
        Self::ChatMemoryRecord,
        Self::ChatMemoryRecent,
        Self::ChatMemorySearch,
    ];

    #[must_use]
    pub const fn is_generic(&self) -> bool {
        matches!(self, Self::Generic)
    }

    #[must_use]
    pub const fn is_chat_memory(self) -> bool {
        !self.is_generic()
    }

    #[must_use]
    pub const fn is_chat_memory_retrieval(self) -> bool {
        matches!(self, Self::ChatMemoryRecent | Self::ChatMemorySearch)
    }

    const fn is_chat_memory_proposal(self) -> bool {
        self.is_chat_memory_retrieval() || matches!(self, Self::ChatMemoryForget)
    }

    const fn chat_memory_access(self) -> Option<StorageAccess> {
        match self {
            Self::Generic => None,
            Self::ChatMemoryRecord | Self::ChatMemoryForget => Some(StorageAccess::ReadWrite),
            Self::ChatMemoryRecent | Self::ChatMemorySearch => Some(StorageAccess::ReadOnly),
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Generic => "generic",
            Self::ChatMemoryRecord => "chatMemoryRecord",
            Self::ChatMemoryRecent => "chatMemoryRecent",
            Self::ChatMemorySearch => "chatMemorySearch",
            Self::ChatMemoryForget => "chatMemoryForget",
        }
    }
}

impl fmt::Display for CapabilityRoute {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ConstraintSet {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_profile: Option<EgressProfile>,
    #[serde(default, skip_serializing_if = "CapabilityRoute::is_generic")]
    pub route: CapabilityRoute,
    pub provider: ProviderId,
    pub effect: EffectKind,
    pub risk: RiskLevel,
    pub constraints: ExecutionConstraints,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Leniency {
    #[default]
    Strict,
    Tolerant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StartupWarning {
    UnroutedConstraintSet { capability: CapabilityId },
    UnconstrainedCapability { capability: CapabilityId },
    UnreachableCapability { capability: CapabilityId },
}

impl StartupWarning {
    #[must_use]
    pub const fn reason(&self) -> &'static str {
        match self {
            Self::UnroutedConstraintSet { .. } => "unrouted-constraint-set",
            Self::UnconstrainedCapability { .. } => "unconstrained-capability",
            Self::UnreachableCapability { .. } => "unreachable-capability",
        }
    }

    #[must_use]
    pub const fn capability(&self) -> &CapabilityId {
        match self {
            Self::UnroutedConstraintSet { capability }
            | Self::UnconstrainedCapability { capability }
            | Self::UnreachableCapability { capability } => capability,
        }
    }
}

impl fmt::Display for StartupWarning {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnroutedConstraintSet { capability } => write!(
                formatter,
                "constraint set for {capability} names no loaded provider route; it was ignored"
            ),
            Self::UnconstrainedCapability { capability } => write!(
                formatter,
                "policy could permit {capability}, which has no constraint set; every invocation \
                 of it will be denied unconstrained-capability"
            ),
            Self::UnreachableCapability { capability } => write!(
                formatter,
                "constraint set for {capability} is named by no permit policy, directly or \
                 through an action group; every invocation of it will be denied"
            ),
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ConstraintCatalog {
    sets: BTreeMap<CapabilityId, ConstraintSet>,
    agents: BTreeMap<AgentId, AgentCredentials>,
}

impl ConstraintCatalog {
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn new(
        entries: impl IntoIterator<Item = (CapabilityId, ConstraintSet)>,
    ) -> Result<Self, BrokerBuildError> {
        let mut sets = BTreeMap::new();
        for (capability, set) in entries {
            if sets.insert(capability.clone(), set).is_some() {
                return Err(BrokerBuildError::DuplicateConstraintSet { capability });
            }
        }
        Ok(Self {
            sets,
            agents: BTreeMap::new(),
        })
    }

    pub fn retain_routed(&mut self, registry: &BrokerProviderRegistry) -> Vec<CapabilityId> {
        let routed = registry
            .capabilities()
            .map(|(_, capability)| capability.id.clone())
            .collect::<BTreeSet<_>>();
        let dropped = self
            .sets
            .keys()
            .filter(|capability| !routed.contains(*capability))
            .cloned()
            .collect::<Vec<_>>();
        for capability in &dropped {
            self.sets.remove(capability);
        }
        dropped
    }

    #[must_use]
    pub fn get(&self, capability: &CapabilityId) -> Option<&ConstraintSet> {
        self.sets.get(capability)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&CapabilityId, &ConstraintSet)> {
        self.sets.iter()
    }

    fn routed(&self, route: CapabilityRoute) -> Option<(&CapabilityId, &ConstraintSet)> {
        self.sets.iter().find(|(_, set)| set.route == route)
    }

    fn chat_memory_provider(&self) -> Option<&ProviderId> {
        self.sets
            .values()
            .find(|set| set.route.is_chat_memory())
            .map(|set| &set.provider)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.sets.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sets.is_empty()
    }

    fn validate(
        &self,
        registry: &BrokerProviderRegistry,
        maximum: usize,
    ) -> Result<(), BrokerBuildError> {
        if self.sets.len() > maximum {
            return Err(BrokerBuildError::TooManyConstraintSets {
                count: self.sets.len(),
                maximum,
            });
        }
        self.validate_routes()?;
        self.validate_storage_namespaces()?;
        self.retention_policies()?;
        for (capability_id, set) in &self.sets {
            validate_set_constraints(set)?;
            registry
                .validate_constraints(&set.constraints)
                .map_err(|source| BrokerBuildError::HostConstraint { source })?;
            let (provider, capability) = registry
                .capabilities()
                .find(|(_, capability)| &capability.id == capability_id)
                .ok_or_else(|| BrokerBuildError::UnknownCapability {
                    capability: capability_id.clone(),
                })?;
            validate_trusted_metadata(capability_id, set, provider, capability)?;
        }
        Ok(())
    }

    fn retention_policies(&self) -> Result<RetentionPolicies, BrokerBuildError> {
        let mut policies = RetentionPolicies::new();
        for set in self.sets.values() {
            let Some(storage) = &set.constraints.storage else {
                continue;
            };
            if let StorageRetention::IdleTtl(ttl) = storage.retention
                && (ttl.as_millis() == 0 || ttl.as_millis() > u128::from(u64::MAX))
            {
                return Err(BrokerBuildError::InvalidStorageRetention);
            }
            if let Some(key) = set.workspace_isolation() {
                if let Some(previous) = policies.workspace.insert(key.clone(), storage.retention)
                    && previous != storage.retention
                {
                    return Err(BrokerBuildError::ConflictingWorkspaceRetention { isolation: key });
                }
                continue;
            }
            let namespace = storage.namespace.as_ref().unwrap_or(&set.provider).clone();
            let key = (namespace, storage.scope);
            if let Some(previous) = policies.namespaces.insert(key.clone(), storage.retention)
                && previous != storage.retention
            {
                return Err(BrokerBuildError::ConflictingStorageRetention {
                    namespace: key.0,
                    scope: key.1,
                });
            }
        }
        Ok(policies)
    }

    fn validate_storage_namespaces(&self) -> Result<(), BrokerBuildError> {
        let mut conflicts = Vec::new();
        let mut members = BTreeMap::<&ProviderId, Vec<(&CapabilityId, &StorageConstraints)>>::new();
        for (capability, set) in &self.sets {
            let Some(storage) = &set.constraints.storage else {
                continue;
            };
            let workspace = storage.interface == StorageInterface::Workspace;
            if (workspace
                && (storage.scope != StorageScope::SharedConversation
                    || storage.namespace.is_some()))
                || (!workspace && storage.isolation != StorageIsolation::Shared)
            {
                conflicts.push(NamespaceConflict::Workspace {
                    capability: capability.clone(),
                });
                continue;
            }
            if workspace {
                continue;
            }
            if !matches!(storage.scope, StorageScope::Agent | StorageScope::Instance) {
                if let Some(namespace) = &storage.namespace {
                    conflicts.push(NamespaceConflict::UnsupportedScope {
                        capability: capability.clone(),
                        namespace: namespace.clone(),
                        scope: storage.scope,
                    });
                }
                continue;
            }
            members
                .entry(storage.namespace.as_ref().unwrap_or(&set.provider))
                .or_default()
                .push((capability, storage));
        }
        for (namespace, sets) in members {
            if sets.iter().all(|(_, storage)| storage.namespace.is_none()) {
                continue;
            }
            let scopes = sets
                .iter()
                .map(|(_, storage)| storage.scope)
                .collect::<BTreeSet<_>>();
            if scopes.len() > 1 {
                conflicts.push(NamespaceConflict::ScopeMismatch {
                    namespace: namespace.clone(),
                    capabilities: sets
                        .iter()
                        .map(|(capability, storage)| ((*capability).clone(), storage.scope))
                        .collect(),
                });
            }
            let interfaces = sets
                .iter()
                .map(|(_, storage)| storage.interface)
                .collect::<BTreeSet<_>>();
            if interfaces.len() > 1 {
                conflicts.push(NamespaceConflict::Mismatch {
                    namespace: namespace.clone(),
                    capabilities: sets
                        .iter()
                        .map(|(capability, storage)| ((*capability).clone(), storage.interface))
                        .collect(),
                });
            }
        }
        if conflicts.is_empty() {
            Ok(())
        } else {
            Err(BrokerBuildError::ConflictingStorageNamespaces { conflicts })
        }
    }

    fn validate_routes(&self) -> Result<(), BrokerBuildError> {
        let mut conflicts = Vec::new();
        for route in CapabilityRoute::CHAT_MEMORY
            .into_iter()
            .chain([CapabilityRoute::ChatMemoryForget])
        {
            let claimants = self
                .sets
                .iter()
                .filter(|(_, set)| set.route == route)
                .map(|(capability, _)| capability.clone())
                .collect::<Vec<_>>();
            if claimants.len() > 1 {
                conflicts.push(RouteConflict::DuplicateRole {
                    route,
                    capabilities: claimants,
                });
            }
        }
        let providers = self
            .sets
            .values()
            .filter(|set| set.route.is_chat_memory())
            .map(|set| set.provider.clone())
            .collect::<BTreeSet<_>>();
        if providers.len() > 1 {
            conflicts.push(RouteConflict::SplitProvider {
                providers: providers.into_iter().collect(),
            });
        }
        for (capability, set) in &self.sets {
            let Some(access) = set.route.chat_memory_access() else {
                continue;
            };
            let declared = set.constraints.storage.as_ref().filter(|storage| {
                storage.interface == StorageInterface::Jsonl
                    && storage.scope == StorageScope::PrivateConversation
                    && storage.access == access
            });
            if declared.is_none() {
                conflicts.push(RouteConflict::MissingChatStorage {
                    capability: capability.clone(),
                    route: set.route,
                    access,
                });
            }
        }
        if conflicts.is_empty() {
            Ok(())
        } else {
            Err(BrokerBuildError::ConflictingRoutes { conflicts })
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SecretUseBinding {
    pub binding_id: String,
    pub secret: SecretDrn,
    pub capabilities: BTreeSet<CapabilityId>,
    pub sink: SecretSinkKind,
    pub basic_username: Option<String>,
    pub header: Option<String>,
    pub allowed_hosts: Vec<String>,
    pub allowed_methods: Vec<String>,
    pub allowed_paths: Vec<dekopon_capability::HttpPathRule>,
    pub allow_query: bool,
    pub max_injections: u32,
}

impl SecretUseBinding {
    pub fn validate(&self) -> Result<(), dekopon_capability::SecretUseGrantError> {
        self.grant().validate()
    }

    fn grant(&self) -> SecretUseGrant {
        SecretUseGrant {
            secret: self.secret.clone(),
            sink: self.sink,
            basic_username: self.basic_username.clone(),
            header: self.header.clone(),
            allowed_hosts: self.allowed_hosts.clone(),
            allowed_methods: self.allowed_methods.clone(),
            allowed_paths: self.allowed_paths.clone(),
            allow_query: self.allow_query,
            max_injections: self.max_injections,
            binding_id: self.binding_id.clone(),
            map_revision: None,
        }
    }

    fn proposal(&self) -> Option<SecretUseProposal> {
        let secret = self.secret.clone();
        match self.sink {
            SecretSinkKind::HttpBearer => Some(SecretUseProposal::HttpBearer { secret }),
            SecretSinkKind::HttpBasic => Some(SecretUseProposal::HttpBasic {
                secret,
                username: self.basic_username.clone()?,
            }),
            SecretSinkKind::HttpBot => Some(SecretUseProposal::HttpBot { secret }),
            SecretSinkKind::HttpHeader => Some(SecretUseProposal::HttpHeader { secret }),
            SecretSinkKind::VmPrecondition | SecretSinkKind::VmEgressProfile => None,
        }
    }

    fn matches(&self, capability: &CapabilityId, proposal: &SecretUseProposal) -> bool {
        self.capabilities.contains(capability)
            && &self.secret == proposal.secret()
            && self.sink == proposal.sink()
            && self.basic_username.as_deref() == proposal.username()
    }
}

#[derive(Clone)]
pub struct SecretMaterial {
    bytes: SecretBytes,
    chatgpt_account: Option<Redacted<String>>,
    control: Option<ControlSigning>,
}

#[derive(Clone)]
struct ControlSigning {
    key: ConfirmedKey,
    operations: Arc<BTreeMap<String, Arc<str>>>,
}

impl SecretMaterial {
    #[must_use]
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes: SecretBytes::new(bytes),
            chatgpt_account: None,
            control: None,
        }
    }

    #[must_use]
    pub fn control(key: ConfirmedKey, operations: Arc<BTreeMap<String, Arc<str>>>) -> Self {
        Self {
            control: Some(ControlSigning { key, operations }),
            ..Self::new(Vec::new())
        }
    }

    #[must_use]
    pub fn with_chatgpt_account(mut self, account: Redacted<String>) -> Self {
        self.chatgpt_account = Some(account);
        self
    }
}

impl fmt::Debug for SecretMaterial {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretMaterial([REDACTED])")
    }
}

#[async_trait]
pub trait SecretResolver: Send + Sync + fmt::Debug {
    async fn resolve(&self, secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError>;

    // A resolver whose `resolve` returns `SecretMaterial::control` returns the same operations here.
    fn control_operations(&self, _secret: &SecretDrn) -> Option<&BTreeMap<String, Arc<str>>> {
        None
    }

    async fn vm_login(&self, _secret: &SecretDrn) -> Result<IssuedToken, VmLoginError> {
        Err(VmLoginError::Unavailable)
    }

    async fn egress_profile(
        &self,
        _profile: &SecretDrn,
    ) -> Result<EgressProfileMaterial, SecretResolutionError> {
        Err(SecretResolutionError::permanent("missing"))
    }
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
#[error("secret source resolution failed ({category})")]
pub struct SecretResolutionError {
    pub category: &'static str,
    pub failure: LoginFailure,
}

impl SecretResolutionError {
    #[must_use]
    pub const fn permanent(category: &'static str) -> Self {
        Self {
            category,
            failure: LoginFailure::Permanent,
        }
    }
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub enum LoginFailure {
    #[error("The login service didn't answer. Try again in a few minutes.")]
    Unanswered,
    #[error(
        "The login service refused. Try once more; if it refuses again, the operator has to look."
    )]
    Refused,
    #[error("This login needs the operator. Trying again won't help.")]
    Permanent,
}

impl LoginFailure {
    fn detail(self) -> ProviderFailureDetail {
        ProviderFailureDetail::new("login", &self.to_string())
    }
}

#[derive(Debug)]
struct EmptySecretResolver;

#[async_trait]
impl SecretResolver for EmptySecretResolver {
    async fn resolve(&self, _secret: &SecretDrn) -> Result<SecretMaterial, SecretResolutionError> {
        Err(SecretResolutionError::permanent("missing"))
    }
}

pub struct SecretCatalog {
    bindings: Vec<SecretUseBinding>,
    resolver: Arc<dyn SecretResolver>,
    authority_revision: Option<String>,
    subscription_profiles: BTreeSet<SecretDrn>,
}

impl fmt::Debug for SecretCatalog {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SecretCatalog")
            .field("bindings", &self.bindings.len())
            .field("resolver", &"[BROKER-PRIVATE]")
            .field("authority_revision", &self.authority_revision)
            .finish()
    }
}

impl Default for SecretCatalog {
    fn default() -> Self {
        Self {
            bindings: Vec::new(),
            resolver: Arc::new(EmptySecretResolver),
            authority_revision: None,
            subscription_profiles: BTreeSet::new(),
        }
    }
}

impl SecretCatalog {
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn new(
        bindings: Vec<SecretUseBinding>,
        resolver: Arc<dyn SecretResolver>,
    ) -> Result<Self, BrokerBuildError> {
        if bindings.len() > MAX_SECRET_BINDINGS {
            return Err(BrokerBuildError::TooManySecretBindings {
                count: bindings.len(),
                maximum: MAX_SECRET_BINDINGS,
            });
        }
        let mut ids = BTreeSet::new();
        let mut tuples = BTreeSet::new();
        for binding in &bindings {
            if binding.capabilities.is_empty() {
                return Err(BrokerBuildError::SecretBindingWithoutCapability {
                    binding: binding.binding_id.clone(),
                });
            }
            binding.grant().validate().map_err(|source| {
                BrokerBuildError::InvalidSecretBinding {
                    binding: binding.binding_id.clone(),
                    source,
                }
            })?;
            if !ids.insert(binding.binding_id.clone()) {
                return Err(BrokerBuildError::DuplicateSecretBinding {
                    binding: binding.binding_id.clone(),
                });
            }
            for capability in &binding.capabilities {
                let tuple = (
                    binding.secret.clone(),
                    capability.clone(),
                    binding.sink,
                    binding.basic_username.clone(),
                );
                if !tuples.insert(tuple) {
                    return Err(BrokerBuildError::ConflictingSecretBinding {
                        secret: binding.secret.clone(),
                        capability: capability.clone(),
                    });
                }
            }
        }
        Ok(Self {
            bindings,
            resolver,
            ..Self::default()
        })
    }

    #[must_use]
    pub fn with_subscription_profiles(mut self, profiles: BTreeSet<SecretDrn>) -> Self {
        self.subscription_profiles = profiles;
        self
    }

    pub fn unresolved(bindings: Vec<SecretUseBinding>) -> Result<Self, BrokerBuildError> {
        Self::new(bindings, Arc::new(EmptySecretResolver))
    }

    pub fn drns(&self) -> impl Iterator<Item = &SecretDrn> {
        self.bindings.iter().map(|binding| &binding.secret)
    }

    pub fn with_authority_revision(mut self, revision: String) -> Result<Self, BrokerBuildError> {
        if revision.is_empty()
            || revision.len() > 128
            || revision.trim() != revision
            || revision.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(BrokerBuildError::InvalidSecretMapRevision);
        }
        self.authority_revision = Some(revision);
        Ok(self)
    }

    fn grant(&self, binding: &SecretUseBinding) -> SecretUseGrant {
        let mut grant = binding.grant();
        grant.map_revision = self.authority_revision.clone();
        grant
    }

    fn authority_revision(&self) -> Option<&str> {
        self.authority_revision.as_deref()
    }

    fn authority_bindings(&self) -> Vec<&SecretUseBinding> {
        let mut bindings = self.bindings.iter().collect::<Vec<_>>();
        bindings.sort_by(|left, right| left.binding_id.cmp(&right.binding_id));
        bindings
    }

    fn validate(&self, constraints: &ConstraintCatalog) -> Result<(), BrokerBuildError> {
        for binding in &self.bindings {
            for capability in &binding.capabilities {
                let set = constraints.get(capability).ok_or_else(|| {
                    BrokerBuildError::SecretBindingUnknownCapability {
                        binding: binding.binding_id.clone(),
                        capability: capability.clone(),
                    }
                })?;
                let http = set.constraints.http.as_ref().ok_or_else(|| {
                    BrokerBuildError::SecretBindingWithoutHttp {
                        binding: binding.binding_id.clone(),
                    }
                })?;
                let reaches_hosts = match binding.sink {
                    SecretSinkKind::HttpBearer
                    | SecretSinkKind::HttpBasic
                    | SecretSinkKind::HttpBot
                    | SecretSinkKind::HttpHeader
                    | SecretSinkKind::VmPrecondition => true,
                    // The runner sends these requests; the capability itself never reaches the host.
                    SecretSinkKind::VmEgressProfile => false,
                };
                if reaches_hosts
                    && (binding.max_injections > http.max_requests
                        || binding
                            .allowed_hosts
                            .iter()
                            .any(|host| !http.allowed_hosts.contains(host))
                        || binding
                            .allowed_methods
                            .iter()
                            .any(|method| !http.allowed_methods.contains(method)))
                {
                    return Err(BrokerBuildError::SecretBindingExceedsCapability {
                        binding: binding.binding_id.clone(),
                    });
                }
            }
        }
        Ok(())
    }

    fn binding_for_sink(
        &self,
        capability: &CapabilityId,
        secret: &SecretDrn,
        sink: SecretSinkKind,
    ) -> Option<&SecretUseBinding> {
        self.bindings.iter().find(|binding| {
            binding.capabilities.contains(capability)
                && &binding.secret == secret
                && binding.sink == sink
        })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AttestorGrant {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespaces: Option<Vec<SubjectScope>>,
}

impl AttestorGrant {
    pub fn validate(&self) -> Result<(), BrokerBuildError> {
        match &self.namespaces {
            Some(namespaces)
                if namespaces.is_empty() || namespaces.len() > MAX_POLICY_SCOPE_ENTRIES =>
            {
                Err(BrokerBuildError::InvalidAttestorScope {
                    scope: namespaces.len().to_string(),
                })
            }
            Some(_) | None => Ok(()),
        }
    }

    #[must_use]
    pub fn permits(&self, subjects: &AttestedSubject) -> bool {
        subjects.forms().all(|subject| self.covers(subject))
    }

    #[must_use]
    pub fn covers(&self, subject: &Subject) -> bool {
        self.namespaces
            .as_ref()
            .is_none_or(|scopes| scopes.iter().any(|scope| scope.covers(subject)))
    }
}

#[derive(Debug, Default)]
pub struct IdentityDirectory {
    mappings: BTreeMap<Subject, PrincipalId>,
}

impl IdentityDirectory {
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn new(
        entries: impl IntoIterator<Item = (Subject, PrincipalId)>,
    ) -> Result<Self, BrokerBuildError> {
        let mut mappings = BTreeMap::new();
        for (subject, principal) in entries {
            if mappings.contains_key(&subject) {
                return Err(BrokerBuildError::DuplicateSubjectMapping {
                    subject: subject.canonical(),
                });
            }
            mappings.insert(subject, principal);
        }
        Ok(Self { mappings })
    }

    #[must_use]
    pub fn resolve(&self, subject: &Subject) -> Option<&PrincipalId> {
        self.mappings.get(subject)
    }

    fn mappings(&self) -> impl ExactSizeIterator<Item = (&Subject, &PrincipalId)> {
        self.mappings.iter()
    }

    pub fn resolve_attested(
        &self,
        subjects: &AttestedSubject,
    ) -> Result<Option<&PrincipalId>, SplitSubject> {
        let name = self.resolve(subjects.name());
        let id = subjects.id_form().and_then(|id| self.resolve(id));
        match (name, id) {
            (Some(name_principal), Some(id_principal)) if name_principal != id_principal => {
                Err(SplitSubject {
                    name_principal: name_principal.clone(),
                    id_principal: id_principal.clone(),
                })
            }
            (Some(principal), _) | (None, Some(principal)) => Ok(Some(principal)),
            (None, None) => Ok(None),
        }
    }

    #[must_use]
    pub fn principal_kind(&self, principal: &PrincipalId) -> PrincipalKind {
        self.mappings
            .iter()
            .find_map(|(subject, mapped)| (mapped == principal).then(|| subject.principal_kind()))
            .unwrap_or(PrincipalKind::Service)
    }

    pub fn principals(&self) -> impl Iterator<Item = &PrincipalId> {
        self.mappings.values()
    }
}

#[derive(Debug)]
pub struct SplitSubject {
    name_principal: PrincipalId,
    id_principal: PrincipalId,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct BrokerLimits {
    pub max_constraint_sets: usize,
}

impl Default for BrokerLimits {
    fn default() -> Self {
        Self {
            max_constraint_sets: DEFAULT_MAX_CONSTRAINT_SETS,
        }
    }
}

impl ConstraintSet {
    fn workspace_isolation(&self) -> Option<PoolIsolation> {
        let storage = self.constraints.storage.as_ref()?;
        (storage.interface == StorageInterface::Workspace).then(|| match storage.isolation {
            StorageIsolation::Shared => PoolIsolation::Shared,
            StorageIsolation::Provider => PoolIsolation::Provider(self.provider.clone()),
        })
    }

    fn policy_target(&self, capability: &CapabilityId) -> PolicyTarget {
        PolicyTarget::Capability {
            capability: capability.clone(),
            provider: self.provider.clone(),
            effect: self.effect,
            risk: self.risk,
        }
    }

    fn available_in(&self, context: &AuthenticatedContext) -> bool {
        self.route.is_generic()
            && storage_scope_permits(context, self)
            && (self.constraints.storage.is_none() || context.chat_scope().is_some())
            && render_chat_slots(self.constraints.http.as_ref(), context.chat_scope()).is_ok()
            && probe_permits(context, self.effect)
    }
}

fn space_kind(transport: ChatTransportKind, conversation: ConversationKind) -> Option<SubjectKind> {
    match conversation {
        ConversationKind::Channel | ConversationKind::Thread => {}
        ConversationKind::GroupDirectMessage if transport == ChatTransportKind::Slack => {}
        ConversationKind::DirectMessage | ConversationKind::GroupDirectMessage => return None,
    }
    match transport {
        ChatTransportKind::Fauxlack => Some(SubjectKind::FauxlackChannel),
        ChatTransportKind::Slack => Some(SubjectKind::SlackChannel),
        ChatTransportKind::Discord => Some(SubjectKind::DiscordChannel),
        ChatTransportKind::Telegram
        | ChatTransportKind::Whatsapp
        | ChatTransportKind::Github
        | ChatTransportKind::Local => None,
    }
}

fn space_subject(scope: &ChatScopeClaim) -> Option<Subject> {
    let kind = space_kind(scope.kind, scope.conversation.kind)?;
    let container = scope.conversation.container.as_deref()?;
    Subject::new(kind, container, &scope.conversation.id).ok()
}

fn policy_contexts(
    context: &PolicyContext,
    github: Option<&dekopon_core::github::GithubBatch>,
) -> Result<Vec<(PolicyContext, Option<GithubDenial>)>, GithubDenial> {
    let Some(batch) = github else {
        return Ok(vec![(context.clone(), None)]);
    };
    let mut contexts = Vec::new();
    for event in batch.events() {
        let full = serde_json::to_value(event).map_err(|source| {
            dekopon_core::warn_event!(
                event: "broker_policy_context_failed",
                class: "encode",
                error: &source
            );
            GithubDenial {
                phase: GithubDenier::Facts,
                delivery: event.delivery.clone(),
            }
        })?;
        let mut stripped = full.clone();
        if let Some(record) = stripped.as_object_mut() {
            record.remove("authorSet");
        }
        for (value, phase) in [
            (stripped, GithubDenier::Facts),
            (full, GithubDenier::AuthorSet),
        ] {
            let mut pass = context.clone();
            pass.github = Some(value);
            contexts.push((
                pass,
                Some(GithubDenial {
                    phase,
                    delivery: event.delivery.clone(),
                }),
            ));
        }
    }
    Ok(contexts)
}

fn policy_context(context: &AuthenticatedContext) -> PolicyContext {
    PolicyContext {
        via: context.via().map(|via| via.as_str().to_owned()),
        subject: context.attested_subject().map(Subject::canonical),
        agent: match context.actor() {
            Actor::Agent { agent } => Some(agent.as_str().to_owned()),
            Actor::Human { .. } | Actor::Service { .. } => None,
        },
        transport_kind: context.chat_scope().map(|scope| scope.kind.to_string()),
        transport: context
            .chat_scope()
            .map(|scope| scope.transport.to_string()),
        started_by: turn_started_by(context).map(|started| started.as_str().to_owned()),
        trigger: context
            .chat_scope()
            .map(|scope| scope.trigger.as_str().to_owned()),
        github: None,
        conversation: context.chat_scope().map(|scope| PolicyConversation {
            kind: scope.conversation.kind.as_str().to_owned(),
            container: scope.conversation.container.clone(),
            id: scope.conversation.id.clone(),
            thread: scope.conversation.thread.clone(),
        }),
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum TurnStartedBy {
    Person,
    Message,
    Wake,
    Job,
    Probe,
}

impl TurnStartedBy {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Person => "person",
            Self::Message => "message",
            Self::Wake => "wake",
            Self::Job => "job",
            Self::Probe => "probe",
        }
    }
}

fn turn_started_by(context: &AuthenticatedContext) -> Option<TurnStartedBy> {
    context.chat_scope().map(|scope| match scope.trigger {
        Trigger::Message
            if context
                .attested_subject()
                .is_some_and(|subject| subject.principal_kind() == PrincipalKind::Person) =>
        {
            TurnStartedBy::Person
        }
        Trigger::Message => TurnStartedBy::Message,
        Trigger::Wake => TurnStartedBy::Wake,
        Trigger::Job => TurnStartedBy::Job,
        Trigger::Probe => TurnStartedBy::Probe,
    })
}

fn probe_permits(context: &AuthenticatedContext, effect: EffectKind) -> bool {
    context
        .chat_scope()
        .is_none_or(|scope| scope.trigger != Trigger::Probe)
        || probe_admits(effect)
}

const fn probe_admits(effect: EffectKind) -> bool {
    match effect {
        EffectKind::ReadOnly => true,
        EffectKind::LocalWrite | EffectKind::ExternalWrite => false,
    }
}

fn validate_trusted_metadata(
    capability_id: &CapabilityId,
    set: &ConstraintSet,
    provider: &ProviderId,
    capability: &ProviderCapability,
) -> Result<(), BrokerBuildError> {
    if &set.provider != provider {
        return Err(BrokerBuildError::ProviderMismatch {
            capability: capability_id.clone(),
            expected: set.provider.clone(),
            actual: provider.clone(),
        });
    }
    for (field, matches) in [
        ("effect", set.effect == capability.effect),
        ("risk", set.risk == capability.risk),
    ] {
        if !matches {
            return Err(BrokerBuildError::CapabilityMetadataMismatch {
                capability: capability_id.clone(),
                field,
            });
        }
    }
    Ok(())
}

fn validate_set_constraints(set: &ConstraintSet) -> Result<(), BrokerBuildError> {
    let constraints = &set.constraints;
    if constraints.timeout_ms == 0 || constraints.secret_use.is_some() {
        return Err(BrokerBuildError::InvalidPolicyConstraints);
    }
    if let Some(storage) = &constraints.storage {
        let valid_effect = matches!(
            (storage.access, set.effect),
            (StorageAccess::ReadOnly, EffectKind::ReadOnly)
                | (StorageAccess::ReadWrite, EffectKind::LocalWrite)
        );
        if !valid_effect || set.effect == EffectKind::ExternalWrite {
            return Err(BrokerBuildError::InvalidPolicyConstraints);
        }
    }
    if let Some(asset) = &constraints.asset
        && ((asset.send && set.effect != EffectKind::ExternalWrite)
            || ((asset.attach || asset.remove) && set.effect == EffectKind::ReadOnly))
    {
        return Err(BrokerBuildError::InvalidPolicyConstraints);
    }
    let Some(http) = &constraints.http else {
        return Ok(());
    };
    http.validate()
        .map_err(|source| BrokerBuildError::InvalidHttpConstraints { source })?;
    Ok(())
}

const MEMORY_PROMPT_NOTE: &str = "`memory recent` and `memory search` retrieve older turns of \
this chat. Do not claim to remember anything you have not retrieved.";

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RouteConflict {
    DuplicateRole {
        route: CapabilityRoute,
        capabilities: Vec<CapabilityId>,
    },
    SplitProvider {
        providers: Vec<ProviderId>,
    },
    MissingChatStorage {
        capability: CapabilityId,
        route: CapabilityRoute,
        access: StorageAccess,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NamespaceConflict {
    Workspace {
        capability: CapabilityId,
    },
    UnsupportedScope {
        capability: CapabilityId,
        namespace: ProviderId,
        scope: StorageScope,
    },
    Mismatch {
        namespace: ProviderId,
        capabilities: Vec<(CapabilityId, StorageInterface)>,
    },
    ScopeMismatch {
        namespace: ProviderId,
        capabilities: Vec<(CapabilityId, StorageScope)>,
    },
}

impl fmt::Display for NamespaceConflict {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Workspace { capability } => write!(
                formatter,
                "capability {capability} declares workspace storage wrongly: workspace takes \
                 scope shared-conversation and no namespace, and only workspace takes isolation"
            ),
            Self::UnsupportedScope {
                capability,
                namespace,
                scope,
            } => write!(
                formatter,
                "capability {capability} names storage namespace {namespace} at scope {scope:?}; \
                 agent or instance scope may name a namespace"
            ),
            Self::Mismatch {
                namespace,
                capabilities,
            } => {
                write!(formatter, "storage namespace {namespace} is shared by")?;
                for (capability, interface) in capabilities {
                    write!(formatter, " {capability} ({interface:?})")?;
                }
                write!(
                    formatter,
                    "; capabilities sharing a namespace must declare the same interface"
                )
            }
            Self::ScopeMismatch {
                namespace,
                capabilities,
            } => {
                write!(formatter, "storage namespace {namespace} is shared by")?;
                for (capability, scope) in capabilities {
                    write!(formatter, " {capability} ({scope:?})")?;
                }
                write!(
                    formatter,
                    "; capabilities sharing a namespace must declare the same scope"
                )
            }
        }
    }
}

impl fmt::Display for RouteConflict {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateRole {
                route,
                capabilities,
            } => {
                write!(formatter, "route {route} is claimed by")?;
                for capability in capabilities {
                    write!(formatter, " {capability}")?;
                }
                write!(
                    formatter,
                    "; exactly one constraint set may declare each chat-memory role"
                )
            }
            Self::SplitProvider { providers } => {
                write!(formatter, "chat-memory routes name providers")?;
                for provider in providers {
                    write!(formatter, " {provider}")?;
                }
                write!(formatter, "; one provider must own the whole surface")
            }
            Self::MissingChatStorage {
                capability,
                route,
                access,
            } => write!(
                formatter,
                "capability {capability} declares route {route} without jsonl chat storage at \
                 {access:?} access"
            ),
        }
    }
}

#[derive(Debug, Error)]
pub enum BrokerBuildError {
    #[error("broker limit {field} must be greater than zero")]
    ZeroLimit { field: &'static str },
    #[error("operating system entropy is unavailable for the broker boot nonce")]
    BootEntropy {
        #[source]
        source: std::io::Error,
    },
    #[error("configuration contains {count} constraint sets; broker maximum is {maximum}")]
    TooManyConstraintSets { count: usize, maximum: usize },
    #[error("policy permits capability {capability}, which has no constraint set")]
    UnconstrainedCapability { capability: CapabilityId },
    #[error("configuration duplicates a constraint set for capability {capability}")]
    DuplicateConstraintSet { capability: CapabilityId },
    #[error("constraint set capability {capability} has no loaded provider route")]
    UnknownCapability { capability: CapabilityId },
    #[error(
        "constraint set expected provider {expected} for {capability}, but route selects {actual}"
    )]
    ProviderMismatch {
        capability: CapabilityId,
        expected: ProviderId,
        actual: ProviderId,
    },
    #[error("constraint set metadata {field} does not match loaded capability {capability}")]
    CapabilityMetadataMismatch {
        capability: CapabilityId,
        field: &'static str,
    },
    #[error("execution constraints are incomplete or overbroad")]
    InvalidPolicyConstraints,
    #[error("storage idle TTL must be a positive whole number of milliseconds fitting in u64")]
    InvalidStorageRetention,
    #[error("workspace storage retention conflicts for {isolation:?} pools")]
    ConflictingWorkspaceRetention { isolation: PoolIsolation },
    #[error("storage retention conflicts for namespace {namespace} and scope {scope:?}")]
    ConflictingStorageRetention {
        namespace: ProviderId,
        scope: StorageScope,
    },
    #[error("http execution constraints are invalid")]
    InvalidHttpConstraints {
        #[source]
        source: HttpConstraintsError,
    },
    #[error("execution constraints exceed component host ceilings")]
    HostConstraint {
        #[source]
        source: BrokerHostError,
    },
    #[error("agent credentials are invalid: {}",
        problems.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    Credentials { problems: Vec<CredentialProblem> },
    #[error("secret binding {binding} names no capability")]
    SecretBindingWithoutCapability { binding: String },
    #[error("configuration contains {count} secret bindings; broker maximum is {maximum}")]
    TooManySecretBindings { count: usize, maximum: usize },
    #[error("private secret map revision is invalid")]
    InvalidSecretMapRevision,
    #[error("secret binding {binding:?} is invalid")]
    InvalidSecretBinding {
        binding: String,
        #[source]
        source: dekopon_capability::SecretUseGrantError,
    },
    #[error("secret binding identifier {binding:?} is duplicated")]
    DuplicateSecretBinding { binding: String },
    #[error("secret {secret} has conflicting bindings for capability {capability}")]
    ConflictingSecretBinding {
        secret: SecretDrn,
        capability: CapabilityId,
    },
    #[error("secret binding {binding:?} names capability {capability} with no constraint set")]
    SecretBindingUnknownCapability {
        binding: String,
        capability: CapabilityId,
    },
    #[error("secret binding {binding:?} names a capability with no HTTP authority")]
    SecretBindingWithoutHttp { binding: String },
    #[error("secret binding {binding:?} exceeds its capability HTTP constraints")]
    SecretBindingExceedsCapability { binding: String },
    #[error("attestor namespace scope {scope:?} is not a canonical subject prefix")]
    InvalidAttestorScope { scope: String },
    #[error("chat-memory bounds do not compose with provider/storage ceilings")]
    InvalidChatMemory,
    #[error(
        "chatMemory is configured but no constraint set declares route: {}; the surface is all \
         three roles — chatMemoryRecord, chatMemoryRecent, chatMemorySearch — with exactly one \
         constraint set declaring each and all of them naming one provider",
        roles.iter().map(|role| role.as_str()).collect::<Vec<_>>().join(", ")
    )]
    UnroutedChatMemory { roles: Vec<CapabilityRoute> },
    #[error("constraint sets declare {} conflicting capability route(s): {}", conflicts.len(),
        conflicts.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    ConflictingRoutes { conflicts: Vec<RouteConflict> },
    #[error("constraint sets declare {} conflicting storage namespace(s): {}", conflicts.len(),
        conflicts.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    ConflictingStorageNamespaces { conflicts: Vec<NamespaceConflict> },
    #[error("identity mapping duplicates subject {subject:?}")]
    DuplicateSubjectMapping { subject: String },
}

pub(crate) enum AuditEvent {
    Decision {
        authority: Box<DecisionAuthority>,
        invocation: InvocationId,
        principal: Option<PrincipalId>,
        actor: Option<Actor>,
        via: Option<PrincipalId>,
        attested_subject: Option<Subject>,
        capability: CapabilityId,
        secret: Option<SecretDrn>,
        secret_sink: Option<SecretSinkKind>,
        provider: Option<ProviderId>,
        authorized_by: Option<PrincipalId>,
        decision_id: String,
        policy_ids: Vec<String>,
        policy_error_ids: Vec<String>,
        policy_errors_present: Option<bool>,
        decision_point: String,
        policy_digest: Option<String>,
        allowed: bool,
        reason: Option<String>,
        storage_scope_commitment: Option<StorageScopeCommitment>,
        storage: Option<StorageEvidence>,
    },
    Execution {
        invocation: InvocationId,
        principal: Option<PrincipalId>,
        actor: Option<Actor>,
        via: Option<PrincipalId>,
        attested_subject: Option<Subject>,
        capability: CapabilityId,
        secret: Option<SecretDrn>,
        secret_sink: Option<SecretSinkKind>,
        provider: Option<ProviderId>,
        authorized_by: Option<PrincipalId>,
        decision_id: String,
        policy_ids: Vec<String>,
        policy_digest: Option<String>,
        provider_artifact_sha256: Option<String>,
        effect: EffectKind,
        risk: RiskLevel,
        outcome: InvocationOutcome,
        exit_status: Option<std::num::NonZeroU8>,
        duration_ms: u64,
        error: Option<String>,
        error_detail: Option<ProviderFailureDetail>,
        error_cause: Option<dekopon_core::BoundedDisplay>,
        http_calls: Vec<HttpCallEvidence>,
        storage_scope_commitment: Option<StorageScopeCommitment>,
        storage: Option<StorageEvidence>,
    },
}

#[derive(Debug)]
pub struct Broker {
    registry: BrokerProviderRegistry,
    policy: Arc<PolicyEngine>,
    policy_digest: String,
    constraints: ConstraintCatalog,
    secrets: SecretCatalog,
    identities: IdentityDirectory,
    broker_principal: PrincipalId,
    gate: AuthorizationGate,
    chat_memory: ChatMemory,
    continuity: Option<ContinuityState>,
    console_smoke_nonce: [u8; 16],
}

fn ungranted_word(word: &str) -> String {
    format!(
        "dekopon-shell: {word}: nothing in {word} is granted in this chat. `cap --list` shows what is.\n"
    )
}

fn missing_grant_line(
    manifest: &ProviderManifest,
    granted: &BTreeSet<&CapabilityId>,
) -> Option<String> {
    let mut missing = manifest
        .capabilities
        .iter()
        .filter(|capability| !granted.contains(&capability.id))
        .map(|capability| capability.id.as_str())
        .collect::<Vec<_>>();
    if missing.is_empty() {
        return None;
    }
    missing.sort_unstable();
    Some(format!(
        "In this plugin but not granted in this chat: {}.\n",
        missing.join(", ")
    ))
}

fn append_help_line(page: &mut String, line: &str) {
    if !page.ends_with('\n') {
        page.push('\n');
    }
    page.push_str(line);
}

impl Broker {
    pub fn new(
        registry: BrokerProviderRegistry,
        broker_principal: PrincipalId,
        policy: PolicyEngine,
        constraints: ConstraintCatalog,
        identities: IdentityDirectory,
        limits: BrokerLimits,
    ) -> Result<Self, BrokerBuildError> {
        Self::start(
            registry,
            broker_principal,
            policy,
            constraints,
            identities,
            limits,
            Leniency::Strict,
        )
        .map(|(broker, _)| broker)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "each trusted input is a separate owner-controlled store; bundling them into one \
                  struct would let a caller assemble policy, constraints and identity \
                  mapping from mismatched sources without the type system noticing"
    )]
    pub fn start(
        registry: BrokerProviderRegistry,
        broker_principal: PrincipalId,
        policy: PolicyEngine,
        constraints: ConstraintCatalog,
        identities: IdentityDirectory,
        limits: BrokerLimits,
        leniency: Leniency,
    ) -> Result<(Self, Vec<StartupWarning>), BrokerBuildError> {
        let mut constraints = constraints;
        let mut warnings = Vec::new();
        if limits.max_constraint_sets == 0 {
            return Err(BrokerBuildError::ZeroLimit {
                field: "max_constraint_sets",
            });
        }
        if leniency == Leniency::Tolerant {
            // Unrouted constraint sets must be dropped before validate runs, since validate cannot
            // prove a set with no route either way.
            for capability in constraints.retain_routed(&registry) {
                warnings.push(StartupWarning::UnroutedConstraintSet { capability });
            }
        }
        constraints.validate(&registry, limits.max_constraint_sets)?;
        for capability in constraints.sets.keys() {
            if !policy.names_in_a_permit(capability) {
                warnings.push(StartupWarning::UnreachableCapability {
                    capability: capability.clone(),
                });
            }
        }
        for capability in policy.referenced_capabilities() {
            if constraints.get(capability).is_none() {
                match leniency {
                    Leniency::Strict => {
                        return Err(BrokerBuildError::UnconstrainedCapability {
                            capability: capability.clone(),
                        });
                    }
                    Leniency::Tolerant => {
                        warnings.push(StartupWarning::UnconstrainedCapability {
                            capability: capability.clone(),
                        });
                    }
                }
            }
        }
        let mut console_smoke_nonce = [0; 16];
        getrandom::fill(&mut console_smoke_nonce).map_err(|source| {
            BrokerBuildError::BootEntropy {
                source: std::io::Error::other(source),
            }
        })?;
        Ok((
            Self {
                registry,
                policy_digest: policy.digest().to_owned(),
                policy: Arc::new(policy),
                constraints,
                secrets: SecretCatalog::empty(),
                identities,
                broker_principal,
                gate: AuthorizationGate::new(),
                chat_memory: ChatMemory::Journal {
                    continuity_policy: ContinuityPolicy::default(),
                },
                continuity: None,
                console_smoke_nonce,
            },
            warnings,
        ))
    }

    pub fn with_secret_catalog(mut self, secrets: SecretCatalog) -> Result<Self, BrokerBuildError> {
        secrets.validate(&self.constraints)?;
        let providers = self
            .registry
            .manifests()
            .map(|manifest| manifest.id.clone())
            .collect();
        let problems = secrets.credential_problems(&self.constraints, &providers);
        if !problems.is_empty() {
            return Err(BrokerBuildError::Credentials { problems });
        }
        self.secrets = secrets;
        Ok(self)
    }

    #[must_use]
    pub fn policy_digest(&self) -> &str {
        &self.policy_digest
    }

    #[must_use]
    pub fn storage_retention_policies(&self) -> RetentionPolicies {
        self.constraints
            .retention_policies()
            .expect("validated storage retention policy")
    }

    #[must_use]
    pub fn chat_memory(&self) -> &ChatMemory {
        &self.chat_memory
    }

    pub fn with_chat_memory(
        mut self,
        memory: impl Into<ChatMemory>,
    ) -> Result<Self, BrokerBuildError> {
        self.chat_memory = memory.into();
        let Some(config) = self.chat_memory.durable() else {
            self.continuity = None;
            return Ok(self);
        };
        let storage = self
            .registry
            .storage_limits()
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        config.validate(storage)?;
        config.validate_host_limits(self.registry.host_limits())?;
        let expected = [
            (
                CapabilityRoute::ChatMemoryRecord,
                EffectKind::LocalWrite,
                RiskLevel::Medium,
            ),
            (
                CapabilityRoute::ChatMemoryRecent,
                EffectKind::ReadOnly,
                RiskLevel::High,
            ),
            (
                CapabilityRoute::ChatMemorySearch,
                EffectKind::ReadOnly,
                RiskLevel::High,
            ),
        ];
        // This unrouted-role check must run before the shape-check loop below, whose expect call
        // would panic if a role stayed unrouted.
        let unrouted = expected
            .iter()
            .map(|(route, ..)| *route)
            .filter(|route| self.constraints.routed(*route).is_none())
            .collect::<Vec<_>>();
        if !unrouted.is_empty() {
            return Err(BrokerBuildError::UnroutedChatMemory { roles: unrouted });
        }
        let forget = self
            .constraints
            .routed(CapabilityRoute::ChatMemoryForget)
            .map(|_| {
                (
                    CapabilityRoute::ChatMemoryForget,
                    EffectKind::LocalWrite,
                    RiskLevel::High,
                )
            });
        let minimum_fuel = config.minimum_provider_fuel()?;
        let mut routed = BTreeSet::new();
        for (route, effect, risk) in expected.into_iter().chain(forget) {
            let (capability, set) = self
                .constraints
                .routed(route)
                .expect("every chat-memory role was proved routed above");
            routed.insert(capability.as_str());
            if set.effect != effect
                || set.risk != risk
                || set.constraints.http.is_some()
                || self.registry.host_limits().fuel_for_capability(capability) < minimum_fuel
            {
                return Err(BrokerBuildError::InvalidChatMemory);
            }
        }
        // The routed provider must own exactly its routed capabilities and no more, since an
        // unrouted one on that same component would be reachable under the storage authority the
        // memory surface grants it.
        let provider = self
            .constraints
            .chat_memory_provider()
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        let memory_provider = self
            .registry
            .manifests()
            .find(|manifest| &manifest.id == provider)
            .ok_or(BrokerBuildError::InvalidChatMemory)?;
        let declared = memory_provider
            .capabilities
            .iter()
            .map(|capability| capability.id.as_str())
            .collect::<BTreeSet<_>>();
        if declared != routed {
            return Err(BrokerBuildError::InvalidChatMemory);
        }
        #[allow(
            clippy::map_err_ignore,
            reason = "the only failure is missing storage limits, which this method refused above"
        )]
        let current = self
            .current_operational()
            .map_err(|_| BrokerBuildError::InvalidChatMemory)?;
        self.continuity =
            Some(self.continuity_state(&current, config.continuity_migration.as_ref()));
        Ok(self)
    }

    fn capability_uses_storage(&self, capability: &CapabilityId) -> bool {
        self.constraints
            .get(capability)
            .is_some_and(|set| set.constraints.storage.is_some() || set.route.is_chat_memory())
    }

    pub fn authorize_invocation(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
    ) -> Result<CapabilityDecision, Refusal> {
        // This check is the actual enforcement under Leniency::Tolerant, not just defense in
        // depth; never weaken it into an assertion or fold it into the policy decision, or an
        // unrouted but policy-anticipated capability would stop being denied.
        let Some(set) = self.constraints.get(capability).cloned() else {
            return Err(unevaluated_refusal("unconstrained-capability"));
        };
        if !probe_permits(context, set.effect) {
            return Err(unevaluated_refusal("probe-write"));
        }
        if set.constraints.storage.is_some() && context.chat_scope().is_none() {
            return Err(unevaluated_refusal("chat-scope-required"));
        }
        if !storage_scope_permits(context, &set) {
            return Err(unevaluated_refusal("policy-denied"));
        }
        let slots = render_chat_slots(set.constraints.http.as_ref(), context.chat_scope())
            .map_err(unevaluated_refusal)?;
        let decision = self.authorize_capability(context, capability, &set, None);
        if !decision.allowed {
            let reason = denial_reason(&decision, "policy-denied");
            return Err(Refusal {
                evaluation: Some(Box::new(PolicyEvaluation {
                    errors_present: decision.policy.errors_present,
                    cause: decision.policy.refusal,
                    space: decision.space,
                    github_denial: decision.github_denial,
                })),
                ..determined_refusal(reason, decision.policy.determining_policy_ids)
            });
        }
        Ok(CapabilityDecision {
            set,
            policy_ids: decision.policy.determining_policy_ids,
            slots,
            space: decision.space,
            errors_present: decision.policy.errors_present,
        })
    }

    #[must_use]
    pub fn secret_use_or_default(
        &self,
        actor: &Actor,
        capability: &CapabilityId,
        proposed: Option<SecretUseProposal>,
    ) -> Option<SecretUseProposal> {
        proposed.or_else(|| self.default_binding(actor, capability)?.proposal())
    }

    pub fn bind_secret_use(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        decision: &mut CapabilityDecision,
        secret_use: Option<&SecretUseProposal>,
    ) -> Result<(), Refusal> {
        let Some(secret_use) = secret_use else {
            decision.set.constraints.secret_use = None;
            return Ok(());
        };
        let selected = self.select_secret(context.actor(), capability, secret_use);
        if let Some(selected) = &selected {
            let span = tracing::Span::current();
            span.record("secret", secret_use.secret().as_str());
            span.record("secret.selection", selected.selection.as_str());
        }
        let mut denied = None;
        let mut check = |selected: Option<&credentials::SelectedSecret<'_>>| {
            let Some(selected) = selected else {
                return false;
            };
            let binding = selected.binding;
            let evaluated = self.authorize_secret_sink(
                context,
                capability,
                &decision.set,
                (&binding.secret, binding.sink),
                selected.selection,
            );
            decision.errors_present |= evaluated.errors_present;
            merge_space_decision(&mut decision.space, evaluated.space);
            decision
                .policy_ids
                .extend(evaluated.policy.determining_policy_ids);
            if !evaluated.policy.allowed {
                denied = Some(evaluated.github_denial);
            }
            evaluated.policy.allowed
        };
        let allowed = check(selected.as_ref());
        let detail = if let SecretUseProposal::VmPreconditions { preconditions, .. } = secret_use {
            vm_preconditions::Failures::check(allowed, preconditions, |login| {
                let binding = self.secrets.binding_for_sink(
                    capability,
                    &login.secret,
                    SecretSinkKind::VmPrecondition,
                );
                check(
                    binding
                        .and_then(|binding| {
                            self.select_binding(context.actor(), capability, binding)
                        })
                        .as_ref(),
                )
            })
            .detail(preconditions)
        } else {
            None
        };
        decision.policy_ids.sort();
        decision.policy_ids.dedup();
        if let Some(selected) = selected.filter(|_| allowed && detail.is_none()) {
            decision.set.constraints.secret_use = Some(self.secrets.grant(selected.binding));
            return Ok(());
        }
        Err(Refusal {
            detail: detail.map(Box::new),
            evaluation: denied.map(|github_denial| {
                Box::new(PolicyEvaluation {
                    errors_present: decision.errors_present,
                    cause: None,
                    space: decision.space.clone(),
                    github_denial,
                })
            }),
            ..determined_refusal("secret-denied", decision.policy_ids.clone())
        })
    }

    fn authorize_capability(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
        facts: Option<dekopon_policy::HttpRequestFacts>,
    ) -> EvaluatedDecision {
        #[cfg(test)]
        tests::CAPABILITY_CHECKS.with(|checks| checks.set(checks.get() + 1));
        let request = PolicyRequest {
            principal: context.principal().clone(),
            target: set.policy_target(capability),
            context: policy_context(context),
        };
        Self::evaluate(
            &self.policy,
            request,
            facts,
            context.space.as_ref(),
            context.chat_scope().and_then(|scope| scope.github.as_ref()),
        )
    }

    fn request_policy(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
    ) -> RequestPolicy {
        RequestPolicy {
            engine: Arc::clone(&self.policy),
            request: PolicyRequest {
                principal: context.principal().clone(),
                target: set.policy_target(capability),
                context: policy_context(context),
            },
            space: context.space.clone(),
            github: context.chat_scope().and_then(|scope| scope.github.clone()),
        }
    }

    fn evaluate(
        policy: &PolicyEngine,
        request: PolicyRequest,
        facts: Option<dekopon_policy::HttpRequestFacts>,
        space: Option<&PrincipalId>,
        github: Option<&dekopon_core::github::GithubBatch>,
    ) -> EvaluatedDecision {
        let evaluate = |request, facts| match facts {
            Some(facts) => policy.authorize_http(request, facts),
            None => policy.authorize(request),
        };
        let contexts = match policy_contexts(&request.context, github) {
            Ok(contexts) => contexts,
            Err(denial) => {
                return EvaluatedDecision {
                    policy: PolicyDecision {
                        errors_present: true,
                        refusal: Some("github-context".to_owned()),
                        ..PolicyDecision::default()
                    },
                    space: None,
                    github_denial: Some(denial),
                };
            }
        };
        let mut result = EvaluatedDecision {
            policy: PolicyDecision {
                allowed: true,
                ..PolicyDecision::default()
            },
            space: None,
            github_denial: None,
        };
        for (context, coordinate) in contexts {
            let request = PolicyRequest {
                context,
                ..request.clone()
            };
            let asker = evaluate(request.clone(), facts.clone());
            let mut pass = EvaluatedDecision {
                policy: asker,
                space: None,
                github_denial: None,
            };
            if let Some(id) = space.filter(|id| **id == request.principal) {
                pass.space = Some(SpaceDecision {
                    id: id.clone(),
                    asker_allowed: None,
                    allowed: Some(pass.policy.allowed),
                    policy_ids: pass.policy.determining_policy_ids.clone(),
                    denied_by: None,
                });
            } else if let Some(id) = space {
                let mut verdict = evaluate(
                    PolicyRequest {
                        principal: id.clone(),
                        ..request
                    },
                    facts.clone(),
                );
                pass.space = Some(SpaceDecision {
                    id: id.clone(),
                    asker_allowed: Some(pass.policy.allowed),
                    allowed: Some(verdict.allowed),
                    policy_ids: std::mem::take(&mut verdict.determining_policy_ids),
                    denied_by: denying_principal(pass.policy.allowed, verdict.allowed),
                });
                merge_policy_decision(&mut pass.policy, verdict);
            }
            if !pass.policy.allowed && result.github_denial.is_none() {
                result.github_denial = coordinate;
            }
            merge_policy_decision(&mut result.policy, pass.policy);
            merge_space_decision(&mut result.space, pass.space);
        }
        result
    }

    fn authorize_secret_sink(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
        (secret, sink): (&SecretDrn, SecretSinkKind),
        selection: SecretSelection,
    ) -> EvaluatedDecision {
        Self::evaluate(
            &self.policy,
            PolicyRequest {
                principal: context.principal().clone(),
                target: PolicyTarget::SecretUse {
                    secret: secret.clone(),
                    capability: capability.clone(),
                    provider: set.provider.clone(),
                    sink,
                    selection,
                },
                context: policy_context(context),
            },
            None,
            context.space.as_ref(),
            context.chat_scope().and_then(|scope| scope.github.as_ref()),
        )
    }

    fn authorize_agent_prompt(
        &self,
        context: &AuthenticatedContext,
        agent: &AgentId,
    ) -> EvaluatedDecision {
        Self::evaluate(
            &self.policy,
            PolicyRequest {
                principal: context.principal().clone(),
                target: PolicyTarget::AgentPrompt {
                    agent: agent.clone(),
                },
                context: policy_context(context),
            },
            None,
            context.space.as_ref(),
            context.chat_scope().and_then(|scope| scope.github.as_ref()),
        )
    }

    fn set_authorized(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
    ) -> bool {
        set.available_in(context)
            && self
                .authorize_capability(context, capability, set, None)
                .allowed
    }

    fn authorized_sets(
        &self,
        context: &AuthenticatedContext,
    ) -> Vec<(&CapabilityId, &ConstraintSet)> {
        self.constraints
            .iter()
            .filter(|(capability, set)| self.set_authorized(context, capability, set))
            .collect()
    }

    #[must_use]
    pub fn command_words(&self, context: &AuthenticatedContext) -> Vec<String> {
        self.reachable_command_words(context, &self.authorized_sets(context))
    }

    #[must_use]
    pub fn command_word_help(&self, context: &AuthenticatedContext) -> BTreeMap<String, String> {
        let authorized = self.authorized_sets(context);
        let words = self.reachable_command_words(context, &authorized);
        self.command_word_help_for(&words, &authorized)
    }

    fn command_word_help_for(
        &self,
        words: &[String],
        authorized: &[(&CapabilityId, &ConstraintSet)],
    ) -> BTreeMap<String, String> {
        let mut all = self.registry.command_word_help();
        let mut pages = words
            .iter()
            .filter_map(|word| all.remove_entry(word))
            .collect::<BTreeMap<_, _>>();
        let granted = authorized.iter().map(|(id, _)| *id).collect();
        let memory = self.constraints.chat_memory_provider();
        for manifest in self.registry.manifests() {
            if memory == Some(&manifest.id)
                || !manifest
                    .command_names()
                    .any(|word| pages.contains_key(word))
            {
                continue;
            }
            if let Some(line) = missing_grant_line(manifest, &granted) {
                for word in manifest.command_names() {
                    if let Some(page) = pages.get_mut(word) {
                        append_help_line(page, &line);
                    }
                }
            }
        }
        pages
    }

    fn reachable_providers(
        &self,
        context: &AuthenticatedContext,
        authorized: &[(&CapabilityId, &ConstraintSet)],
    ) -> BTreeSet<ProviderId> {
        let reachable = authorized
            .iter()
            .map(|(_, set)| set.provider.clone())
            .collect::<BTreeSet<_>>();
        let storage_providers = self
            .constraints
            .iter()
            .map(|(_, set)| set)
            .filter(|set| set.constraints.storage.is_some())
            .map(|set| set.provider.clone())
            .collect::<BTreeSet<_>>();
        let reserved = self.constraints.chat_memory_provider().cloned();
        reachable
            .into_iter()
            .filter(|provider| {
                Some(provider) != reserved.as_ref()
                    && (context.chat_scope().is_some() || !storage_providers.contains(provider))
            })
            .collect()
    }

    fn reachable_command_words(
        &self,
        context: &AuthenticatedContext,
        authorized: &[(&CapabilityId, &ConstraintSet)],
    ) -> Vec<String> {
        let reachable = self.reachable_providers(context, authorized);
        let mut words = self
            .registry
            .command_names_by_provider()
            .filter(|(provider, _)| reachable.contains(*provider))
            .map(|(_, name)| name.to_owned())
            .collect::<Vec<_>>();
        words.sort();
        words.dedup();
        words
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub async fn run_command(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: Option<&Attestation>,
        word: &str,
        argv: &[String],
        stdin_piped: bool,
    ) -> Result<CommandRunOutcome, BrokerHostError> {
        let attested = match attestation {
            Some(claim) => {
                let (context, refusal) = self.resolve_context(peer, grant, claim);
                if let Some(refusal) = refusal {
                    report_inspection_refusal(&refusal, peer, claim.subjects.name(), &claim.agent);
                    if refusal.reason == CONSOLE_REAL_SCOPE_REASON {
                        return Ok(CommandRunOutcome::Rendered {
                            stdout: String::new(),
                            stderr: format!("{CONSOLE_REAL_SCOPE_REFUSAL}\n"),
                            status: 2,
                        });
                    }
                    return Err(BrokerHostError::UnknownCommandWord {
                        word: word.to_owned(),
                    });
                }
                Some((context, claim))
            }
            None => None,
        };
        let (owner, target) = self
            .registry
            .manifests()
            .find_map(|manifest| {
                manifest
                    .command_target(word)
                    .map(|target| (manifest, target))
            })
            .ok_or_else(|| BrokerHostError::UnknownCommandWord {
                word: word.to_owned(),
            })?;
        let argv = target.argv(argv);
        let (word, argv) = (target.word, argv.as_ref());
        let sets = || {
            owner
                .capabilities
                .iter()
                .filter_map(|capability| self.constraints.get(&capability.id))
        };
        let memory_word = sets().any(|set| set.route.is_chat_memory());
        let context = attested.as_ref().map_or(peer, |(context, _)| context);
        let granted =
            |capability: &&ProviderCapability| self.capability_granted(context, &capability.id);
        let mut remaining = owner.capabilities.iter();
        let mut first_grant = None;
        let reachable = if memory_word {
            attested.as_ref().is_some_and(|(context, claim)| {
                self.memory_surface(context, &claim.agent).is_some()
            })
        } else if context.chat_scope().is_none()
            && sets().any(|set| set.constraints.storage.is_some())
        {
            false
        } else {
            first_grant = remaining.find(granted);
            first_grant.is_some()
        };
        if !reachable {
            return Ok(CommandRunOutcome::Rendered {
                stdout: String::new(),
                stderr: ungranted_word(word),
                status: 127,
            });
        }
        let mut outcome = self.registry.run_command(word, argv, stdin_piped).await?;
        if let Some(first) = first_grant
            && let CommandRunOutcome::Rendered {
                stdout, status: 0, ..
            } = &mut outcome
            && !stdout.is_empty()
            && argv
                .iter()
                .any(|arg| matches!(arg.as_str(), "--help" | "-h" | "help"))
        {
            let authorized = std::iter::once(first)
                .chain(remaining.filter(granted))
                .map(|capability| &capability.id)
                .collect();
            if let Some(line) = missing_grant_line(owner, &authorized) {
                append_help_line(stdout, &line);
            }
        }
        if matches!(
            &outcome,
            CommandRunOutcome::Proposed { capability, .. } if {
                let route = self.route(capability);
                if memory_word { !route.is_chat_memory_proposal() } else { route.is_chat_memory() }
            }
        ) {
            return Err(BrokerHostError::UnknownCommandWord {
                word: word.to_owned(),
            });
        }
        Ok(outcome)
    }

    /// The command word `name` runs: `name` itself, or the word it is an alias for.
    #[must_use]
    pub fn command_word(&self, name: &str) -> Option<&str> {
        self.registry
            .manifests()
            .find_map(|manifest| manifest.command_target(name))
            .map(|target| target.word)
    }

    #[must_use]
    pub fn capabilities(&self, context: &AuthenticatedContext) -> Vec<AvailableCapability> {
        self.available_capabilities(&self.authorized_sets(context))
    }

    #[must_use]
    #[allow(
        clippy::type_complexity,
        reason = "a session's reachable capabilities, command words, and each reachable word's \
                  --help page, in that order; a named struct would only rename what the three \
                  call sites already destructure by position"
    )]
    pub fn capability_view(
        &self,
        context: &AuthenticatedContext,
    ) -> (
        Vec<AvailableCapability>,
        Vec<String>,
        BTreeMap<String, String>,
    ) {
        let authorized = self.authorized_sets(context);
        let words = self.reachable_command_words(context, &authorized);
        let help = self.command_word_help_for(&words, &authorized);
        (self.available_capabilities(&authorized), words, help)
    }

    fn available_capabilities(
        &self,
        authorized: &[(&CapabilityId, &ConstraintSet)],
    ) -> Vec<AvailableCapability> {
        let mut capabilities = authorized
            .iter()
            .map(|(capability_id, set)| {
                let (_, manifest_capability) = self
                    .registry
                    .capability(capability_id)
                    .expect("constraint validation proves every capability route");
                let mut capability = manifest_capability.clone();
                capability.effect = set.effect;
                capability.risk = set.risk;
                AvailableCapability {
                    provider: set.provider.clone(),
                    capability,
                }
            })
            .collect::<Vec<_>>();
        capabilities.sort_by(|left, right| left.capability.id.cmp(&right.capability.id));
        capabilities
    }

    #[must_use]
    #[allow(clippy::type_complexity, reason = "see capability_view")]
    pub fn capability_ceiling(
        &self,
    ) -> (
        Vec<AvailableCapability>,
        Vec<String>,
        BTreeMap<String, String>,
    ) {
        let mut capabilities = self
            .constraints
            .iter()
            .filter_map(|(capability, _)| self.available_capability(capability))
            .collect::<Vec<_>>();
        capabilities.sort_by(|left, right| left.capability.id.cmp(&right.capability.id));
        let words = self.registry.command_words();
        let help = self.command_word_help_for(&words, &[]);
        (capabilities, words, help)
    }

    #[must_use]
    pub fn display_principal(&self, subjects: &AttestedSubject) -> Option<PrincipalId> {
        self.identities
            .resolve_attested(subjects)
            .ok()
            .flatten()
            .cloned()
    }

    #[must_use]
    pub fn principal_ceiling(&self) -> Option<PrincipalId> {
        self.identities
            .principals()
            .max_by_key(|principal| principal.as_str().len())
            .cloned()
    }

    #[must_use]
    pub fn chat_memory_ceiling(&self) -> Option<ChatMemorySurface> {
        let config = self.chat_memory.durable()?;
        Some(ChatMemorySurface {
            max_lookback_turns: config.max_lookback_turns,
            prompt_note: MEMORY_PROMPT_NOTE.to_owned(),
        })
    }

    #[must_use]
    #[allow(clippy::type_complexity, reason = "see capability_view")]
    pub fn capability_surface(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: Option<&Attestation>,
    ) -> Option<(
        Vec<AvailableCapability>,
        Vec<String>,
        BTreeMap<String, String>,
        Option<ChatMemorySurface>,
    )> {
        self.session_surface(peer, grant, attestation).ok()
    }

    #[allow(clippy::type_complexity, reason = "see capability_view")]
    pub fn session_surface(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: Option<&Attestation>,
    ) -> Result<
        (
            Vec<AvailableCapability>,
            Vec<String>,
            BTreeMap<String, String>,
            Option<ChatMemorySurface>,
        ),
        Refusal,
    > {
        let Some(claim) = attestation else {
            let (capabilities, words, help) = self.capability_view(peer);
            return Ok((capabilities, words, help, None));
        };
        let (context, refusal) = self.resolve_context(peer, grant, claim);
        if let Some(refusal) = refusal {
            report_inspection_refusal(&refusal, peer, claim.subjects.name(), &claim.agent);
            return Err(refusal);
        }
        let (mut capabilities, mut words, mut help) = self.capability_view(&context);
        let memory = self.memory_surface(&context, &claim.agent);
        if memory.is_some() {
            for capability in self.memory_proposals(&context) {
                capabilities.push(
                    self.available_capability(capability)
                        .ok_or_else(|| unevaluated_refusal("memory-route-unavailable"))?,
                );
            }
            capabilities.sort_by(|left, right| left.capability.id.cmp(&right.capability.id));
            let chat_memory_words = self.chat_memory_words();
            help.extend(self.command_word_help_for(&chat_memory_words, &[]));
            words.extend(chat_memory_words);
            words.sort();
            words.dedup();
        }
        Ok((capabilities, words, help, memory))
    }

    #[must_use]
    pub fn proposal_refusal(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: Option<&Attestation>,
        word: &str,
        capability: &CapabilityId,
    ) -> Option<String> {
        let attested;
        let context = if let Some(claim) = attestation {
            let (context, refusal) = self.resolve_context(peer, grant, claim);
            if let Some(refusal) = refusal {
                report_inspection_refusal(&refusal, peer, claim.subjects.name(), &claim.agent);
                return Some(ungranted_word(word));
            }
            attested = context;
            &attested
        } else {
            peer
        };
        let granted = |id: &CapabilityId| {
            self.capability_granted(context, id)
                || attestation.is_some_and(|claim| {
                    self.constraints.get(id).is_some_and(|set| {
                        set.route.is_chat_memory_proposal()
                            && self.memory_surface(context, &claim.agent).is_some()
                            && self.memory_proposal_granted(context, id, set)
                    })
                })
        };
        if granted(capability) {
            return None;
        }
        let mut alternatives = self
            .registry
            .manifests()
            .find(|manifest| manifest.command_target(word).is_some())
            .into_iter()
            .flat_map(|manifest| &manifest.capabilities)
            .filter(|candidate| &candidate.id != capability && granted(&candidate.id))
            .map(|candidate| candidate.id.as_str())
            .collect::<Vec<_>>();
        if alternatives.is_empty() {
            return Some(ungranted_word(word));
        }
        alternatives.sort_unstable();
        let reason = format!(
            "dekopon-shell: {word}: {capability} isn't granted in this chat. Granted here: {}. `{word} --help` shows command syntax.",
            alternatives.join(", ")
        );
        Some(dekopon_broker_protocol::pre_execution_denial(capability.as_str(), reason) + "\n")
    }

    fn memory_proposals(&self, context: &AuthenticatedContext) -> Vec<&CapabilityId> {
        [
            CapabilityRoute::ChatMemoryRecent,
            CapabilityRoute::ChatMemorySearch,
            CapabilityRoute::ChatMemoryForget,
        ]
        .into_iter()
        .filter_map(|route| self.constraints.routed(route))
        .filter(|(capability, set)| self.memory_proposal_granted(context, capability, set))
        .map(|(capability, _)| capability)
        .collect()
    }

    // The memory surface already authorized recent and search; forget needs its own grant.
    fn memory_proposal_granted(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        set: &ConstraintSet,
    ) -> bool {
        set.route.is_chat_memory_retrieval()
            || self
                .authorize_capability(context, capability, set, None)
                .allowed
    }

    fn capability_granted(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
    ) -> bool {
        self.constraints
            .get(capability)
            .is_some_and(|set| self.set_authorized(context, capability, set))
    }

    pub fn space_grants(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: Option<&Attestation>,
    ) -> Option<Vec<CapabilityId>> {
        let claim = attestation?;
        let (mut context, refusal) = self.resolve_context(peer, grant, claim);
        if refusal.is_some() {
            return None;
        }
        context.principal = context.space.as_ref()?.clone();
        let mut capabilities = self.capabilities(&context);
        if self.memory_surface(&context, &claim.agent).is_some() {
            for capability in self.memory_proposals(&context) {
                capabilities.push(self.available_capability(capability)?);
            }
        }
        capabilities.sort_by(|left, right| left.capability.id.cmp(&right.capability.id));
        Some(
            capabilities
                .into_iter()
                .map(|available| available.capability.id)
                .collect(),
        )
    }

    pub async fn invoke(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: Option<&Attestation>,
        mut request: InvocationRequest,
        assets: dekopon_broker_host::asset::AssetInputs,
    ) -> Result<AssetInvocationResult, BrokerError> {
        let (context, refusal) = tracing::info_span!("broker.admit", invocation = %request.id)
            .in_scope(|| {
                let (context, mut refusal) = match attestation {
                    Some(claim) => self.resolve_context(peer, grant, claim),
                    None => (peer.clone(), None),
                };
                let chat = attestation.filter(|claim| claim.scope.is_some());
                if chat.is_some() {
                    refusal = refusal.map(|refusal| {
                        if refusal.reason == CONSOLE_REAL_SCOPE_REASON {
                            refusal
                        } else {
                            refusal.opaque()
                        }
                    });
                }
                if let Some(claim) = chat
                    && refusal.is_none()
                    && !claim.binds(&request.id)
                {
                    refusal = Some(unevaluated_refusal(CHAT_REFUSAL));
                }
                let route = self.route(&request.capability);
                if refusal.is_none() {
                    if let Some(claim) = chat {
                        match route {
                            CapabilityRoute::Generic => {}
                            // Recording is reachable only through `record_delivered_turn`,
                            // whatever a proposal names and whatever attestation carries it.
                            CapabilityRoute::ChatMemoryRecord => {
                                refusal = Some(unevaluated_refusal("record-operation-required"));
                            }
                            CapabilityRoute::ChatMemoryRecent
                            | CapabilityRoute::ChatMemorySearch
                            | CapabilityRoute::ChatMemoryForget => {
                                if self.memory_surface(&context, &claim.agent).is_none() {
                                    refusal = Some(unevaluated_refusal("memory-unavailable"));
                                } else if let Err(reason) =
                                    self.curate_memory_input(route, &mut request)
                                {
                                    refusal = Some(unevaluated_refusal(reason));
                                }
                            }
                        }
                    } else if route.is_chat_memory() {
                        refusal = Some(unevaluated_refusal("chat-scope-required"));
                    }
                }
                (context, refusal)
            });
        let mut outputs = dekopon_broker_host::asset::AssetOutputs::default();
        let result = self
            .invoke_inner(&context, request, refusal, assets, &mut outputs)
            .await?;
        Ok(AssetInvocationResult {
            result,
            assets: outputs,
        })
    }

    pub async fn record_delivered_turn(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: &Attestation,
        mut turn: DeliveredTurnRequest,
        call: dekopon_broker_host::OpenCall,
    ) -> Result<InvocationResult, BrokerError> {
        let (context, claim_refusal) = self.resolve_context(peer, grant, attestation);
        if let Some(scope) = context.chat_scope()
            && scope.transport.as_str() == CONSOLE_SMOKE_TRANSPORT
        {
            turn.delivery = console_smoke_delivery(scope, turn.delivery);
        }
        let refusal = claim_refusal
            .map(|refusal| {
                if refusal.reason == CONSOLE_REAL_SCOPE_REASON {
                    refusal
                } else {
                    refusal.opaque()
                }
            })
            .or_else(|| {
                if !attestation.binds(&turn.id) {
                    Some(unevaluated_refusal(CHAT_REFUSAL))
                } else if self.memory_surface(&context, &attestation.agent).is_none() {
                    Some(unevaluated_refusal("memory-unavailable"))
                } else if !turn.is_bounded()
                    || !context
                        .chat_scope()
                        .is_some_and(|scope| turn.delivery.is_canonical_for(scope))
                {
                    Some(unevaluated_refusal("invalid-turn"))
                } else {
                    None
                }
            });
        let capability = self
            .constraints
            .routed(CapabilityRoute::ChatMemoryRecord)
            .map_or_else(
                || {
                    UNROUTED_RECORD_CAPABILITY
                        .parse()
                        .expect("reserved record label is a valid capability identifier")
                },
                |(capability, _)| capability.clone(),
            );
        let input = serde_json::json!({
            "delivery": turn.delivery,
            "user": turn.user(),
            "assistant": turn.assistant(),
        });
        let request = InvocationRequest {
            id: turn.id,
            capability,
            trace_parent: turn.trace_parent,
            secret_use: None,
            input,
        };
        self.invoke_inner(
            &context,
            request,
            refusal,
            dekopon_broker_host::asset::AssetInputs {
                call,
                ..Default::default()
            },
            &mut Default::default(),
        )
        .await
    }

    pub fn workspace_isolations(
        &self,
        capabilities: &[AvailableCapability],
    ) -> impl Iterator<Item = PoolIsolation> {
        capabilities.iter().filter_map(|available| {
            self.constraints
                .get(&available.capability.id)?
                .workspace_isolation()
        })
    }

    pub fn session_workspaces(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        claim: &Attestation,
        capabilities: &[AvailableCapability],
    ) -> Option<(
        dekopon_storage_host::StorageHost,
        std::collections::HashSet<PoolIdentity>,
    )> {
        let (context, refusal) = self.resolve_context(peer, grant, claim);
        if refusal.is_some() {
            return None;
        }
        let scope = context.chat_scope()?;
        let host = self.registry.storage_host()?;
        let conversation = AttestedConversation {
            transport_kind: scope.kind.to_string(),
            transport: scope.transport.to_string(),
            channel: scope.conversation.id.clone(),
            thread: scope.conversation.thread.clone(),
        };
        let pools: std::collections::HashSet<_> = self
            .workspace_isolations(capabilities)
            .map(|isolation| {
                PoolIdentity::new(
                    claim.agent.as_str(),
                    scope.level.unwrap_or_default(),
                    isolation,
                    &conversation,
                )
            })
            .collect();
        (!pools.is_empty()).then_some((host, pools))
    }

    pub async fn carry_workspace(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: &Attestation,
        carry: WorkspaceCarry,
    ) -> Result<Carried, CarryError> {
        let (context, refusal) = self.resolve_context(peer, grant, attestation);
        if let Some(refusal) = refusal {
            report_inspection_refusal(
                &refusal,
                peer,
                attestation.subjects.name(),
                &attestation.agent,
            );
            return Err(CarryError::Refused("attestation refused"));
        }
        let (Some(scope), Actor::Agent { agent }) = (context.chat_scope(), context.actor()) else {
            return Err(CarryError::Refused("not an agent's chat scope"));
        };
        let source = Conversation {
            id: carry.from,
            thread: None,
            ..scope.conversation.clone()
        };
        let refused = if scope.conversation.kind != ConversationKind::GroupDirectMessage {
            Some("not a group DM")
        } else if source.id == scope.conversation.id {
            Some("source is the destination")
        } else if carry.threads.len() > dekopon_broker_protocol::MAX_CARRIED_THREADS {
            Some("too many threads")
        } else if !source.is_bounded()
            || carry.threads.iter().any(|thread| {
                !Conversation {
                    thread: Some(thread.clone()),
                    ..source.clone()
                }
                .is_bounded()
            })
        {
            Some("unbounded id")
        } else {
            None
        };
        if let Some(reason) = refused {
            return Err(CarryError::Refused(reason));
        }
        let Some(host) = self.registry.storage_host() else {
            return Ok(Carried::default());
        };
        let (agent, level, kind, transport, to) = (
            agent.to_string(),
            scope.level.unwrap_or_default(),
            scope.kind.to_string(),
            scope.transport.to_string(),
            scope.conversation.id.clone(),
        );
        let span = tracing::Span::current();
        offload(move || {
            span.in_scope(|| {
                host.carry_pools(&PoolCarry {
                    agent: &agent,
                    level,
                    transport_kind: &kind,
                    transport: &transport,
                    from: &source.id,
                    to: &to,
                    threads: &carry.threads,
                    moved_at: carry.moved_at,
                })
            })
        })
        .await
        .map_err(|source| CarryError::Task(dekopon_core::TaskOutcome::from(source)))?
        .map_err(|error| {
            if let Failure::QuotaExceeded(refusal) = error.failure {
                CarryError::Quota(refusal)
            } else {
                CarryError::Failed(error.failure)
            }
        })
    }

    pub async fn manage_spools(
        &self,
        operation: dekopon_broker_protocol::SpoolOperation,
    ) -> Result<Vec<dekopon_core::spool::SpoolInfo>, SpoolError> {
        use dekopon_broker_protocol::SpoolOperation;
        let Some(host) = self.registry.storage_host() else {
            return Ok(Vec::new());
        };
        offload(move || match operation {
            SpoolOperation::List { before, after } => host.list_spools(before, after.as_deref()),
            SpoolOperation::Remove { id } => host.remove_spool(&id).map(|()| Vec::new()),
        })
        .await
        .map_err(|source| SpoolError::Task(dekopon_core::TaskOutcome::from(source)))?
        .map_err(SpoolError::Failed)
    }

    pub async fn spool_output(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        attestation: &Attestation,
        spool: OutputSpool,
    ) -> Result<String, SpoolError> {
        let (context, refusal) = self.resolve_context(peer, grant, attestation);
        if let Some(refusal) = refusal {
            report_inspection_refusal(
                &refusal,
                peer,
                attestation.subjects.name(),
                &attestation.agent,
            );
            return Err(SpoolError::AttestationRefused);
        }
        let (Some(scope), Actor::Agent { agent }) = (context.chat_scope(), context.actor()) else {
            return Err(SpoolError::NotAnAgentChat);
        };
        let Some(host) = self.registry.storage_host() else {
            return Err(SpoolError::Absent);
        };
        if !self.constraints.iter().any(|(capability, set)| {
            capability.as_str() == "fs.read"
                && set.constraints.storage.as_ref().is_some_and(|storage| {
                    storage.interface == StorageInterface::Workspace
                        && storage.isolation == StorageIsolation::Shared
                })
        }) {
            return Err(SpoolError::Unreadable);
        }
        let identity = PoolIdentity::new(
            agent.as_str(),
            scope.level.unwrap_or_default(),
            PoolIsolation::Shared,
            &AttestedConversation {
                transport_kind: scope.kind.to_string(),
                transport: scope.transport.to_string(),
                channel: scope.conversation.id.clone(),
                thread: scope.conversation.thread.clone(),
            },
        );
        let span = tracing::Span::current();
        let OutputSpool {
            name,
            source,
            bytes,
        } = spool;
        let spooled =
            offload(move || span.in_scope(|| host.spool_output(&identity, &name, &source, bytes)))
                .await
                .map_err(|source| SpoolError::Task(dekopon_core::TaskOutcome::from(source)))?;
        match spooled {
            Ok(path) => Ok(path),
            Err(WorkspaceError {
                failure: Failure::QuotaExceeded(refusal),
                ..
            }) => Err(SpoolError::Quota(refusal)),
            Err(error) => Err(SpoolError::Failed(error)),
        }
    }

    pub fn resolve_context(
        &self,
        peer: &AuthenticatedContext,
        grant: Option<&AttestorGrant>,
        claim: &Attestation,
    ) -> (AuthenticatedContext, Option<Refusal>) {
        let refused = || {
            let mut context = peer.with_refused_subject(claim.subjects.name().clone());
            context.chat_scope = claim.scope.clone();
            context
        };
        let Some(grant) = grant else {
            return (refused(), Some(unevaluated_refusal("attestation-denied")));
        };
        if self.console_real_scope_refused(peer, claim) {
            return (refused(), Some(console_real_scope_refusal()));
        }
        let resolved = match self.identities.resolve_attested(&claim.subjects) {
            Ok(resolved) => resolved,
            Err(split) => {
                if !grant.permits(&claim.subjects) {
                    return (refused(), Some(unevaluated_refusal("attestation-denied")));
                }
                dekopon_core::warn_event!(
                    event: "broker_subject_split",
                    class: "split-identity",
                    subject = %claim.subjects.name(),
                    subject_id = claim.subjects.id_form().map(ToString::to_string),
                    principal = %split.name_principal,
                    id_principal = %split.id_principal,
                    via = %peer.principal()
                );
                return (refused(), Some(unevaluated_refusal("split-subject")));
            }
        };
        let Some(principal) = resolved else {
            let mut refusal = unevaluated_refusal("unmapped-subject");
            if grant.permits(&claim.subjects) {
                refusal.session = dekopon_broker_protocol::SessionRefusal::UnmappedSubject;
            }
            return (refused(), Some(refusal));
        };
        if self.identities.principal_kind(principal) == PrincipalKind::Space
            && !claim.scope.as_ref().is_some_and(|scope| {
                let started_by_the_channel = match scope.trigger {
                    Trigger::Wake | Trigger::Probe | Trigger::Job => true,
                    Trigger::Message => false,
                };
                started_by_the_channel
                    && scope.participant.is_none()
                    && scope.github.is_none()
                    && scope.delivery.is_none()
                    && matches!(
                        scope.conversation.kind,
                        ConversationKind::Channel | ConversationKind::Thread
                    )
                    && space_subject(scope).as_ref() == Some(claim.subjects.name())
            })
        {
            return (refused(), Some(unevaluated_refusal("attestation-denied")));
        }
        let actor = Actor::Agent {
            agent: claim.agent.clone(),
        };
        if !grant.permits(&claim.subjects) {
            return (refused(), Some(unevaluated_refusal("attestation-denied")));
        }
        let scope = match &claim.scope {
            Some(scope) if scope.transport.as_str() == CONSOLE_SMOKE_TRANSPORT => {
                if !is_console_smoke_literal(scope) {
                    return (refused(), Some(unevaluated_refusal(CONSOLE_SMOKE_REFUSAL)));
                }
                let mut derived = scope.clone();
                derived.conversation.id = self.console_smoke_conversation(
                    peer.principal(),
                    claim.subjects.name(),
                    &claim.agent,
                );
                Some(derived)
            }
            scope => scope.clone(),
        };
        let derived = match scope {
            Some(scope) => {
                if !scope
                    .conversation
                    .is_canonical_for(scope.kind, claim.subjects.name())
                {
                    return (refused(), Some(unevaluated_refusal("attestation-denied")));
                }
                if scope
                    .delivery
                    .as_ref()
                    .is_some_and(|delivery| !delivery.is_canonical_for(&scope))
                {
                    return (refused(), Some(unevaluated_refusal("attestation-denied")));
                }
                if let Some(batch) = &scope.github {
                    let subject = match (claim.subjects.name().tenant(), claim.subjects.name().id())
                    {
                        (Some(owner), repo) => format!("{owner}/{repo}"),
                        _ => String::new(),
                    };
                    if scope.kind != ChatTransportKind::Github
                        || scope.trigger != Trigger::Message
                        || !matches!(&scope.delivery,Some(DeliveryIdentity::Github{delivery}) if delivery==batch.lead().delivery.as_str())
                        || batch.events().iter().any(|event| {
                            event.repository.full_name.as_str() != subject
                                || scope.conversation.thread.as_deref()
                                    != Some(event.thread().to_string().as_str())
                        })
                    {
                        return (refused(), Some(unevaluated_refusal("attestation-denied")));
                    }
                }
                AuthenticatedContext::attested_chat(
                    principal.clone(),
                    actor,
                    peer.principal().clone(),
                    claim.subjects.name().clone(),
                    scope,
                )
            }
            None => AuthenticatedContext::attested(
                principal.clone(),
                actor,
                peer.principal().clone(),
                claim.subjects.name().clone(),
            ),
        };
        let Ok(mut context) = derived else {
            return (refused(), Some(unevaluated_refusal("attestation-denied")));
        };
        context.space = context
            .chat_scope()
            .and_then(space_subject)
            .and_then(|subject| {
                self.identities
                    .resolve(&subject)
                    .filter(|mapped| self.identities.principal_kind(mapped) == PrincipalKind::Space)
                    .cloned()
            });
        let refusal = self.session_refusal(&context, claim);
        (context, refusal)
    }

    fn session_refusal(
        &self,
        context: &AuthenticatedContext,
        claim: &Attestation,
    ) -> Option<Refusal> {
        let decision = self.authorize_agent_prompt(context, &claim.agent);
        if decision.allowed {
            if let Some(scope) = context.chat_scope()
                && scope.transport.as_str() == CONSOLE_SMOKE_TRANSPORT
                && let Some(host) = self.registry.storage_host()
            {
                match dekopon_broker_protocol::workspace_session_key(claim) {
                    Ok(key) => host.follow_workspace_session(&key, &scope.conversation.id),
                    Err(error) => {
                        dekopon_core::warn_event!(
                            event: "broker_workspace_session_failed",
                            class: error.kind(),
                            error: &error
                        );
                        return Some(unevaluated_refusal(CONSOLE_SMOKE_REFUSAL));
                    }
                }
            }
            None
        } else {
            let named_denial = !decision.errors_present
                && match decision.space.as_ref().and_then(|space| space.denied_by) {
                    Some(DenyingPrincipal::Space) => false,
                    Some(DenyingPrincipal::Asker | DenyingPrincipal::Both) | None => true,
                };
            let mut refusal = decided_refusal(decision, "agent-denied");
            if named_denial {
                refusal.session = dekopon_broker_protocol::SessionRefusal::AgentDenied {
                    principal: context.principal().clone(),
                };
            }
            Some(refusal)
        }
    }

    #[must_use]
    pub fn console_real_scope_refused(
        &self,
        peer: &AuthenticatedContext,
        claim: &Attestation,
    ) -> bool {
        peer.principal().as_str() == "dekopon-console"
            && claim
                .scope
                .as_ref()
                .is_some_and(|scope| scope.transport.as_str() != CONSOLE_SMOKE_TRANSPORT)
    }

    fn console_smoke_conversation(
        &self,
        via: &PrincipalId,
        subject: &Subject,
        agent: &AgentId,
    ) -> String {
        let mut hasher = Sha256::new();
        hasher.update(CONSOLE_SMOKE_DOMAIN);
        hasher.update(self.console_smoke_nonce);
        for part in [via.as_str(), subject.canonical().as_str(), agent.as_str()] {
            hasher.update(part);
            hasher.update([0]);
        }
        // The hyphen keeps the id outside the Slack, Discord, Telegram and WhatsApp id grammars.
        format!("smoke-{}", hex_bytes(&hasher.finalize()))
    }

    fn route(&self, capability: &CapabilityId) -> CapabilityRoute {
        self.constraints
            .get(capability)
            .map_or(CapabilityRoute::Generic, |set| set.route)
    }

    fn chat_memory_words(&self) -> Vec<String> {
        let Some(provider) = self.constraints.chat_memory_provider() else {
            return Vec::new();
        };
        self.registry
            .command_names_by_provider()
            .filter(|(candidate, _)| *candidate == provider)
            .map(|(_, name)| name.to_owned())
            .collect()
    }

    fn configured_memory(
        &self,
        context: &AuthenticatedContext,
        agent: &AgentId,
    ) -> Option<ChatMemorySurface> {
        let config = self.chat_memory.durable()?;
        if !config.enabled_for(agent) || context.chat_scope().is_none() {
            return None;
        }
        Some(ChatMemorySurface {
            max_lookback_turns: config.max_lookback_turns,
            prompt_note: MEMORY_PROMPT_NOTE.to_owned(),
        })
    }

    fn memory_surface(
        &self,
        context: &AuthenticatedContext,
        agent: &AgentId,
    ) -> Option<ChatMemorySurface> {
        let surface = self.configured_memory(context, agent)?;
        for route in CapabilityRoute::CHAT_MEMORY {
            let (capability, set) = self.constraints.routed(route)?;
            if !self
                .authorize_capability(context, capability, set, None)
                .allowed
            {
                return None;
            }
        }
        Some(surface)
    }

    fn available_capability(&self, capability: &CapabilityId) -> Option<AvailableCapability> {
        let set = self.constraints.get(capability)?;
        let (_, manifest) = self.registry.capability(capability)?;
        let mut capability = manifest.clone();
        capability.effect = set.effect;
        capability.risk = set.risk;
        Some(AvailableCapability {
            provider: set.provider.clone(),
            capability,
        })
    }

    fn effective_authority(
        &self,
        context: &AuthenticatedContext,
        memory_route: bool,
    ) -> Vec<(&CapabilityId, &ConstraintSet)> {
        let effective_memory_surface = memory_route
            && match context.actor() {
                Actor::Agent { agent } => self.memory_surface(context, agent).is_some(),
                Actor::Human { .. } | Actor::Service { .. } => false,
            };
        self.constraints
            .iter()
            .filter(|(capability, set)| {
                (set.route.is_generic() || effective_memory_surface)
                    && storage_scope_permits(context, set)
                    && self
                        .authorize_capability(context, capability, set, None)
                        .allowed
            })
            .collect()
    }

    fn authorized_bindings<'a>(
        &'a self,
        context: &AuthenticatedContext,
        effective_capabilities: &BTreeSet<CapabilityId>,
    ) -> Vec<(&'a SecretUseBinding, &'a CapabilityId)> {
        self.secrets
            .authority_bindings()
            .into_iter()
            .flat_map(|binding| {
                binding
                    .capabilities
                    .iter()
                    .map(move |capability| (binding, capability))
            })
            .filter(|(binding, capability)| {
                effective_capabilities.contains(*capability)
                    && self
                        .constraints
                        .get(capability)
                        .is_some_and(|set| match binding.sink {
                            SecretSinkKind::VmEgressProfile => self
                                .allowed_egress_profile(context, capability, set)
                                .is_some_and(|profile| profile == &binding.secret),
                            SecretSinkKind::HttpBearer
                            | SecretSinkKind::HttpBasic
                            | SecretSinkKind::HttpBot
                            | SecretSinkKind::HttpHeader
                            | SecretSinkKind::VmPrecondition => self
                                .select_binding(context.actor(), capability, binding)
                                .is_some_and(|selected| {
                                    self.authorize_secret_sink(
                                        context,
                                        capability,
                                        set,
                                        (&binding.secret, binding.sink),
                                        selected.selection,
                                    )
                                    .allowed
                                }),
                        })
            })
            .collect()
    }

    fn current_operational(&self) -> Result<OperationalSnapshot, BrokerError> {
        Ok(OperationalSnapshot {
            host: self.registry.host_limits().clone(),
            storage: self
                .registry
                .storage_limits()
                .ok_or(BrokerError::MemoryUnavailable)?
                .clone(),
            memory: self.chat_memory.durable().cloned(),
        })
    }

    fn authority_surface_v1(
        &self,
        context: &AuthenticatedContext,
        interface: StorageInterface,
        memory_route: bool,
        operational: &OperationalSnapshot,
    ) -> Result<Vec<u8>, BrokerError> {
        let mut encoded = AuthorityEncoder::new();
        encoded.text("format", "dekopon-authority-surface-v1");
        encoded.text(
            "backend",
            if memory_route {
                "jsonl@0.1.0/chat-memory-format-v1"
            } else {
                match interface {
                    StorageInterface::Jsonl => "jsonl@0.1.0",
                    StorageInterface::DurableFiles => "durable-files@0.1.0/rollback-journal-v1",
                    StorageInterface::Workspace => "workspace@0.1.2",
                }
            },
        );
        // This authority encoding excludes principal mapping deliberately; remapping the same
        // subject without changing effective authority must never rotate the generation.

        let artifacts = self
            .registry
            .loaded_provider_metadata()
            .map(|metadata| {
                (
                    metadata.manifest.id.clone(),
                    metadata.artifact_sha256.clone(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let effective = self.effective_authority(context, memory_route);
        let effective_capabilities = effective
            .iter()
            .map(|(capability, _)| (*capability).clone())
            .collect::<BTreeSet<_>>();
        encoded.number("capabilityCount", effective.len() as u128);
        for (capability, set) in effective {
            let digest = artifacts
                .get(&set.provider)
                .ok_or(BrokerError::MemoryUnavailable)?;
            encode_capability_authority(
                &mut encoded,
                capability,
                set,
                self.secret_use_or_default(context.actor(), capability, None)
                    .as_ref(),
                self.allowed_egress_profile(context, capability, set),
                digest,
            );
            let fuel = operational.host.fuel_for_capability(capability);
            if fuel != operational.host.fuel {
                encoded.number("capability.fuel", u128::from(fuel));
            }
        }

        let secret_bindings = self.authorized_bindings(context, &effective_capabilities);
        if !secret_bindings.is_empty() {
            encoded.number("secretBindingCount", secret_bindings.len() as u128);
            encoded.optional_text("secretMapRevision", self.secrets.authority_revision());
        }
        for (binding, capability) in secret_bindings {
            encoded.text("secretBinding", &binding.binding_id);
            encoded.text("secretDrn", binding.secret.as_str());
            encoded.text("secretCapability", capability.as_str());
            encoded.text("secretSink", &binding.sink.to_string());
            encoded.optional_text("secretBasicUsername", binding.basic_username.as_deref());
            encode_secret_header(&mut encoded, binding);
            let mut hosts = binding.allowed_hosts.clone();
            hosts.sort();
            hosts.dedup();
            encoded.number("secretHostCount", hosts.len() as u128);
            for host in hosts {
                encoded.text("secretHost", &host);
            }
            let mut methods = binding.allowed_methods.clone();
            methods.sort();
            methods.dedup();
            encoded.number("secretMethodCount", methods.len() as u128);
            for method in methods {
                encoded.text("secretMethod", &method);
            }
            let mut paths = binding
                .allowed_paths
                .iter()
                .map(|rule| match rule {
                    dekopon_capability::HttpPathRule::Exact { path } => {
                        format!("exact:{path}")
                    }
                    dekopon_capability::HttpPathRule::SegmentPrefix { path } => {
                        format!("segment-prefix:{path}")
                    }
                })
                .collect::<Vec<_>>();
            paths.sort();
            paths.dedup();
            encoded.number("secretPathCount", paths.len() as u128);
            for path in paths {
                encoded.text("secretPath", &path);
            }
            encoded.boolean("secretAllowQuery", binding.allow_query);
            encoded.number("secretMaxInjections", u128::from(binding.max_injections));
        }

        encode_host_limits(&mut encoded, &operational.host);
        self.registry
            .storage_host()
            .ok_or(BrokerError::MemoryUnavailable)?;
        encode_storage_limits(&mut encoded, &operational.storage);
        if let Some(memory) = operational.memory.as_ref().filter(|_| memory_route) {
            encode_memory_config(&mut encoded, memory);
        }
        Ok(encoded.finish())
    }

    fn prepare_storage_grant(
        &self,
        context: &AuthenticatedContext,
        request: &InvocationRequest,
        set: &ConstraintSet,
    ) -> Result<Option<StorageGrantPreparation>, BrokerError> {
        let Some(storage) = &set.constraints.storage else {
            return Ok(None);
        };
        let scope = context.chat_scope().ok_or(BrokerError::MemoryUnavailable)?;
        let subject = context
            .attested_subject()
            .ok_or(BrokerError::MemoryUnavailable)?;
        let agent = match context.actor() {
            Actor::Agent { agent } => agent.clone(),
            Actor::Human { .. } | Actor::Service { .. } => {
                return Err(BrokerError::MemoryUnavailable);
            }
        };
        let continuity = if set.route.is_chat_memory() {
            GrantContinuity::Memory(match self.chat_memory.continuity_policy() {
                ContinuityPolicy::Relaxed => MemoryContinuity::Relaxed,
                ContinuityPolicy::Paranoid => MemoryContinuity::Paranoid {
                    surface: self.memory_surface_v2(context)?,
                    legacy: self.legacy_continuity(context)?,
                    on_unproven: self
                        .chat_memory
                        .durable()
                        .and_then(|config| config.continuity_migration.as_ref())
                        .map(|migration| migration.on_unproven)
                        .unwrap_or_default(),
                },
            })
        } else {
            match storage.scope {
                StorageScope::PrivateConversation => GrantContinuity::Paranoid {
                    surface: self.authority_surface_v1(
                        context,
                        storage.interface,
                        false,
                        &self.current_operational()?,
                    )?,
                },
                StorageScope::SharedConversation
                | StorageScope::Agent
                | StorageScope::Space
                | StorageScope::Instance => GrantContinuity::Relaxed,
            }
        };
        let host = self
            .registry
            .storage_host()
            .ok_or(BrokerError::MemoryUnavailable)?;
        let grant_request = StorageGrantRequest::new(
            request.id.clone(),
            request.capability.clone(),
            set.provider.clone(),
            storage.interface,
            storage.access,
            storage.scope,
            agent,
            subject.clone(),
            scope.kind.to_string(),
            scope.transport.to_string(),
            scope.conversation.id.clone(),
            scope.conversation.key(),
            continuity,
        )
        .with_shared_namespace(storage.namespace.clone())
        .with_workspace(
            scope.level.unwrap_or_default(),
            storage.isolation,
            scope.conversation.thread.clone(),
        )
        .with_principal(context.principal().clone())
        .with_space_key(context.space_binding().map(|binding| binding.key));
        host.prepare_grant(grant_request)
            .map(Some)
            .map_err(|source| BrokerError::Storage { source })
    }

    fn curate_memory_input(
        &self,
        route: CapabilityRoute,
        request: &mut InvocationRequest,
    ) -> Result<(), &'static str> {
        let config = self.chat_memory.durable().ok_or("memory-unavailable")?;
        request.input = match route {
            CapabilityRoute::ChatMemoryRecent => {
                let last = request
                    .input
                    .as_object()
                    .filter(|object| object.len() == 1)
                    .and_then(|object| object.get("last"))
                    .and_then(serde_json::Value::as_u64)
                    .filter(|last| *last > 0 && *last <= u64::from(config.max_recent_turns))
                    .ok_or("invalid-memory-input")?;
                serde_json::json!({
                    "operation": "recent", "last": last,
                    "maxLookbackTurns": config.max_lookback_turns,
                    "maxRecentTurns": config.max_recent_turns,
                    "maxResultBytes": config.max_result_bytes,
                })
            }
            CapabilityRoute::ChatMemorySearch => {
                let query = request
                    .input
                    .as_object()
                    .filter(|object| object.len() == 1)
                    .and_then(|object| object.get("query"))
                    .and_then(serde_json::Value::as_str)
                    .filter(|query| {
                        !query.is_empty() && query.len() as u64 <= config.max_query_bytes
                    })
                    .ok_or("invalid-memory-input")?;
                serde_json::json!({
                    "operation": "search", "query": query,
                    "maxLookbackTurns": config.max_lookback_turns,
                    "maxSearchResults": config.max_search_results,
                    "maxResultBytes": config.max_result_bytes,
                })
            }
            CapabilityRoute::ChatMemoryForget => {
                let object = request
                    .input
                    .as_object()
                    .filter(|object| object.len() == 2)
                    .ok_or("invalid-memory-input")?;
                let about = object
                    .get("about")
                    .and_then(serde_json::Value::as_str)
                    .filter(|about| {
                        !about.is_empty() && about.len() as u64 <= config.max_query_bytes
                    })
                    .ok_or("invalid-memory-input")?;
                let ids = object
                    .get("ids")
                    .and_then(serde_json::Value::as_array)
                    .filter(|ids| {
                        !ids.is_empty()
                            && ids.len() as u64 <= u64::from(config.max_lookback_turns)
                            && ids.iter().all(|id| id.as_str().is_some_and(is_record_id))
                    })
                    .ok_or("invalid-memory-input")?;
                serde_json::json!({"operation": "forget", "about": about, "ids": ids})
            }
            CapabilityRoute::Generic | CapabilityRoute::ChatMemoryRecord => {
                return Err("invalid-memory-input");
            }
        };
        Ok(())
    }

    async fn invoke_inner(
        &self,
        context: &AuthenticatedContext,
        mut request: InvocationRequest,
        refusal: Option<Refusal>,
        assets: dekopon_broker_host::asset::AssetInputs,
        outputs: &mut dekopon_broker_host::asset::AssetOutputs,
    ) -> Result<InvocationResult, BrokerError> {
        let authorize = tracing::info_span!(
            "broker.authorize",
            invocation = %request.id,
            capability = %request.capability,
            subject = tracing::field::Empty,
            via = tracing::field::Empty,
            trigger = tracing::field::Empty,
            outcome = tracing::field::Empty,
            policy.errors_present = tracing::field::Empty,
            secret = tracing::field::Empty,
            secret.selection = tracing::field::Empty,
            input = tracing::field::Empty,
            input.bytes = tracing::field::Empty,
        );
        if let Some(subject) = context.attested_subject() {
            authorize.record("subject", tracing::field::display(subject));
        }
        if let Some(via) = context.via() {
            authorize.record("via", tracing::field::display(via));
        }
        if let Some(scope) = context.chat_scope() {
            authorize.record("trigger", scope.trigger.as_str());
        }
        let input = dekopon_core::bounded_display(&request.input);
        authorize.record("input", tracing::field::display(input.text()));
        authorize.record("input.bytes", input.bytes());
        let authorized = authorize.in_scope(|| {
            if let Some(refusal) = refusal {
                authorize.record("outcome", refusal.reason);
                return self
                    .deny(context, &request, refusal)
                    .map(ControlFlow::Break);
            }
            // Before the decision: a denial still records the defaulted secret it refused.
            request.secret_use = self.secret_use_or_default(
                context.actor(),
                &request.capability,
                request.secret_use.take(),
            );
            let mut decision = match self.authorize_invocation(context, &request.capability) {
                Ok(authorized) => authorized,
                Err(refusal) => {
                    // A policy error denies exactly like a non-match; this is recorded as a flag
                    // rather than the error text so denial explanations can't become a
                    // per-request channel leaking policy source or entity data.
                    if let Some(evaluation) = &refusal.evaluation {
                        authorize.record("policy.errors_present", evaluation.errors_present);
                        if evaluation.errors_present {
                            dekopon_core::warn_event!(
                                event: "broker_policy_evaluation_error",
                                class: "policy-error",
                                invocation = %request.id,
                                policy.target = "capability"
                            );
                        }
                        if let Some(cause) = &evaluation.cause {
                            dekopon_core::warn_event!(
                                target: "dekopon_broker::audit",
                                {
                                    audit.event = "policy.request.refused",
                                    capability.id = %request.capability,
                                    error.reason = %cause,
                                },
                                "policy.request.refused"
                            );
                        }
                    }
                    authorize.record("outcome", refusal.reason);
                    return self
                        .deny(context, &request, refusal)
                        .map(ControlFlow::Break);
                }
            };
            let bound = self.bind_secret_use(
                context,
                &request.capability,
                &mut decision,
                request.secret_use.as_ref(),
            );
            authorize.record("policy.errors_present", decision.errors_present);
            if let Err(refusal) = bound {
                authorize.record("outcome", refusal.reason);
                if refusal
                    .evaluation
                    .as_ref()
                    .is_some_and(|evaluation| evaluation.errors_present)
                {
                    dekopon_core::warn_event!(
                        event: "broker_policy_evaluation_error",
                        class: "policy-error",
                        invocation = %request.id,
                        policy.target = "secret"
                    );
                }
                return self
                    .deny(context, &request, refusal)
                    .map(ControlFlow::Break);
            }
            authorize.record("outcome", "allowed");
            Ok(ControlFlow::Continue(decision))
        })?;
        let decision = match authorized {
            ControlFlow::Break(denied) => return Ok(denied),
            ControlFlow::Continue(allowed) => allowed,
        };
        let CapabilityDecision {
            set,
            policy_ids,
            slots,
            space,
            ..
        } = decision;
        let execute = tracing::info_span!(
            "broker.execute",
            provider = %set.provider,
            storage = tracing::field::Empty,
            storage.namespace = tracing::field::Empty,
            storage.reset = tracing::field::Empty,
            outcome = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
            otel.status_description = tracing::field::Empty,
            error = tracing::field::Empty,
            error.code = tracing::field::Empty,
            error.message = tracing::field::Empty,
        );
        if set.constraints.storage.is_some() {
            execute.record("storage", true);
        }
        self.execute(
            context, request, set, policy_ids, slots, space, assets, outputs,
        )
        .instrument(execute)
        .await
    }

    fn deny(
        &self,
        context: &AuthenticatedContext,
        request: &InvocationRequest,
        refusal: Refusal,
    ) -> Result<InvocationResult, BrokerError> {
        let Refusal {
            reason,
            wire,
            detail,
            policy_ids,
            evaluation,
            ..
        } = refusal;
        let mut authority = decision_authority(
            context,
            self.identities.principal_kind(context.principal()),
            evaluation
                .as_ref()
                .and_then(|evaluation| evaluation.space.clone()),
        );
        authority.github_denial = evaluation
            .as_ref()
            .and_then(|evaluation| evaluation.github_denial.clone());
        let decision_id = format!("deny-{}", request.id);
        let decision = self.decision_reference(&decision_id);
        let trace = request.trace_parent.trace();
        let material = DecisionMaterial {
            invocation: &request.id,
            trace,
            principal: context.principal(),
            actor: context.actor(),
            via: context.via(),
            attested_subject: context.attested_subject(),
            capability: &request.capability,
            secret_use: request.secret_use.as_ref(),
            provider: None,
            authorized_by: &self.broker_principal,
            policy_ids: &policy_ids,
            policy_digest: &self.policy_digest,
            constraints: None,
            allowed: false,
            reason: Some(reason),
            space: authority.space.as_ref(),
        };
        let storage_host = self.registry.storage_host();
        let storage_backed =
            storage_host.is_some() && self.capability_uses_storage(&request.capability);
        let digest = if storage_backed {
            let bytes = serde_json::to_vec(&material)
                .map_err(|source| BrokerError::DecisionEvidence { source })?;
            storage_host
                .as_ref()
                .expect("storage_backed proves a configured host")
                .evidence_commitment("policy-decision", &bytes)
        } else {
            decision_evidence_digest("policy-decision", &material)?
        };
        emit_audit_event(&AuditEvent::Decision {
            authority,
            invocation: request.id.clone(),
            principal: Some(context.principal().clone()),
            actor: Some(context.actor().clone()),
            via: context.via().cloned(),
            attested_subject: context.attested_subject().cloned(),
            capability: request.capability.clone(),
            secret: request
                .secret_use
                .as_ref()
                .map(|secret| secret.secret().clone()),
            secret_sink: request.secret_use.as_ref().map(SecretUseProposal::sink),
            provider: None,
            authorized_by: Some(self.broker_principal.clone()),
            decision_id: decision_id.clone(),
            policy_ids,
            policy_error_ids: Vec::new(),
            policy_errors_present: evaluation
                .as_ref()
                .and_then(|evaluation| context.space.as_ref().map(|_| evaluation.errors_present)),
            decision_point: "invocation".to_owned(),
            policy_digest: Some(self.policy_digest.clone()),
            allowed: false,
            reason: Some(reason.to_owned()),
            storage_scope_commitment: None,
            storage: None,
        });
        Ok(InvocationResult {
            invocation: request.id.clone(),
            decision,
            outcome: InvocationOutcome::Denied,
            exit_status: None,
            error: Some(wire.to_owned()),
            detail: detail.map(|value| *value),
            evidence: vec![Evidence {
                kind: "policy-decision".to_owned(),
                digest,
                media_type: POLICY_EVIDENCE_MEDIA_TYPE.to_owned(),
                uri: None,
            }],
            usage: None,
        })
    }

    fn control_scope(
        &self,
        context: &AuthenticatedContext,
        invocation: &InvocationId,
        capability: &CapabilityId,
        grant: &SecretUseGrant,
        operations: &BTreeMap<String, Arc<str>>,
    ) -> Option<(Arc<str>, Scope)> {
        let operation = Arc::clone(operations.get(&grant.binding_id)?);
        let chat = context
            .chat_scope()
            .filter(|chat| chat.transport.as_str() != CONSOLE_SMOKE_TRANSPORT)?;
        let agent = match context.actor() {
            Actor::Agent { agent } => agent.clone(),
            Actor::Human { .. } | Actor::Service { .. } => return None,
        };
        let provider = (*operation == *MAIL_WHO_OPERATION)
            .then(|| self.constraints.get(capability))
            .flatten()
            .map(|set| set.provider.clone());
        let scope = Scope {
            principal: context.principal().clone(),
            subject: context.attested_subject()?.clone(),
            agent,
            transport: chat.transport.clone(),
            transport_kind: chat.kind,
            conversation: chat.conversation.clone(),
            invocation: invocation.clone(),
            provider,
        };
        Some((operation, scope))
    }

    async fn resolve_credential(
        &self,
        context: &AuthenticatedContext,
        invocation: &InvocationId,
        capability: &CapabilityId,
        proposal: Option<&SecretUseProposal>,
        grant: Option<&SecretUseGrant>,
    ) -> Result<Option<BoundCredential>, CredentialFailure> {
        let Some(proposal) = proposal else {
            return Ok(None);
        };
        let grant = grant.ok_or(CredentialFailure::Binding)?;
        if let SecretUseProposal::VmPreconditions { preconditions, .. } = proposal {
            return self
                .resolve_preconditions(invocation, capability, grant, preconditions)
                .await
                .map(Some);
        }
        let secret = proposal.secret();
        let SecretMaterial {
            bytes,
            chatgpt_account,
            control,
        } = self
            .secrets
            .resolver
            .resolve(secret)
            .await
            .map_err(|source| CredentialFailure::resolution(secret, source))?;
        let unusable = |source| CredentialFailure::material(secret, source);
        if let Some(ControlSigning { key, operations }) = control {
            let (operation, scope) = self
                .control_scope(context, invocation, capability, grant, &operations)
                .ok_or(CredentialFailure::Binding)?;
            let issue = Arc::new(move |origin: &str, window, body_sha256| {
                match key.sign_http(origin, &operation, &scope, window, body_sha256) {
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
            return BoundCredential::attested_bearer(grant, issue)
                .map(Some)
                .map_err(unusable);
        }
        let credential = match proposal.sink() {
            SecretSinkKind::HttpBearer => BoundCredential::secret_bearer(bytes, grant),
            SecretSinkKind::HttpBasic => BoundCredential::secret_basic(bytes, grant),
            SecretSinkKind::HttpBot => BoundCredential::secret_bot(bytes, grant),
            SecretSinkKind::HttpHeader => BoundCredential::secret_header(bytes, grant),
            SecretSinkKind::VmPrecondition | SecretSinkKind::VmEgressProfile => {
                return Err(CredentialFailure::Binding);
            }
        };
        match chatgpt_account {
            Some(account) => {
                credential.and_then(|credential| credential.with_chatgpt_account(account.expose()))
            }
            None => credential,
        }
        .map(Some)
        .map_err(unusable)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the terminal record takes the exact authorization identity and policy material \
                  already in scope; bundling it would create a second partial invocation type"
    )]
    fn fail_authorized_before_provider(
        &self,
        context: &AuthenticatedContext,
        invocation: &InvocationId,
        capability: &CapabilityId,
        decision_id: &str,
        decision: DecisionReference,
        set: &ConstraintSet,
        policy_ids: &[String],
        policy_evidence: Evidence,
        reason: &'static str,
        detail: Option<ProviderFailureDetail>,
    ) -> InvocationResult {
        let artifact = self
            .registry
            .loaded_provider_metadata()
            .find(|metadata| metadata.manifest.id == set.provider)
            .map(|metadata| metadata.artifact_sha256);
        let event = execution_event(
            context,
            invocation,
            capability,
            decision_id,
            policy_ids,
            &self.policy_digest,
            artifact.as_deref(),
            &self.broker_principal,
            set,
            InvocationOutcome::Failed,
            None,
            0,
            Some(reason.to_owned()),
            detail.clone(),
            Vec::new(),
            None,
            None,
        );
        let execution = tracing::Span::current();
        execution.record("outcome", "failed");
        execution.record("error", reason);
        emit_audit_event(&event);
        InvocationResult {
            invocation: invocation.clone(),
            decision,
            outcome: InvocationOutcome::Failed,
            exit_status: None,
            error: Some(reason.to_owned()),
            detail,
            evidence: vec![policy_evidence],
            usage: None,
        }
    }

    #[expect(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "reshaped by the unit that next rewrites this"
    )]
    async fn execute(
        &self,
        context: &AuthenticatedContext,
        mut request: InvocationRequest,
        set: ConstraintSet,
        policy_ids: Vec<String>,
        slots: ChatSlotValues,
        space: Option<SpaceDecision>,
        assets: dekopon_broker_host::asset::AssetInputs,
        outputs: &mut dekopon_broker_host::asset::AssetOutputs,
    ) -> Result<InvocationResult, BrokerError> {
        // Deliberately non-mutating here: the authorization decision must be recorded before
        // materialize can create a namespace, rotate a generation pointer, or update lifecycle
        // state.
        let authority = decision_authority(
            context,
            self.identities.principal_kind(context.principal()),
            space,
        );
        let mut storage_preparation = tracing::info_span!("broker.storage_grant")
            .in_scope(|| self.prepare_storage_grant(context, &request, &set))?;
        if let Some(preparation) = &storage_preparation {
            tracing::Span::current().record("storage.namespace", preparation.namespace());
        }
        let storage_scope_commitment = storage_preparation
            .as_ref()
            .map(StorageGrantPreparation::scope_commitment);
        if set.route == CapabilityRoute::ChatMemoryRecord {
            let config = self
                .chat_memory
                .durable()
                .ok_or(BrokerError::MemoryUnavailable)?;
            let object = request
                .input
                .as_object()
                .filter(|object| object.len() == 3)
                .ok_or(BrokerError::InvalidMemoryInput)?;
            #[allow(
                clippy::map_err_ignore,
                reason = "not wire input: every externally reachable entry point refuses \
                          the record route, so the only proposal reaching here is the one \
                          `record_delivered_turn` builds from a typed DeliveryIdentity \
                          — this is that value's own round trip, and serde has no malformed \
                          input to name"
            )]
            let delivery: DeliveryIdentity = object
                .get("delivery")
                .cloned()
                .ok_or(BrokerError::InvalidMemoryInput)
                .and_then(|value| {
                    serde_json::from_value(value).map_err(|_| BrokerError::InvalidMemoryInput)
                })?;
            #[allow(
                clippy::map_err_ignore,
                reason = "`DeliveryIdentity` is a derived-Serialize enum of strings and integers, \
                          so serde_json has no failure to describe"
            )]
            let delivery =
                serde_json::to_vec(&delivery).map_err(|_| BrokerError::InvalidMemoryInput)?;
            let user = object
                .get("user")
                .and_then(serde_json::Value::as_str)
                .ok_or(BrokerError::InvalidMemoryInput)?;
            let assistant = object
                .get("assistant")
                .and_then(serde_json::Value::as_str)
                .ok_or(BrokerError::InvalidMemoryInput)?;
            let preparation = storage_preparation
                .as_ref()
                .ok_or(BrokerError::MemoryUnavailable)?;
            request.input = serde_json::json!({
                "operation": "record",
                "id": preparation.record_id(&delivery),
                "commitment": preparation.content_commitment(user, assistant),
                "user": user,
                "assistant": assistant,
                "maxTurnBytes": config.max_turn_bytes,
                "maxLookbackTurns": config.max_lookback_turns,
                "compactionTargetBytes": config.compaction_target_bytes,
                "compactionThresholdBytes": config.compaction_threshold_bytes,
            });
        }
        let decision_id = format!("allow-{}", request.id);
        let decision = self.decision_reference(&decision_id);
        let invocation_id = request.id.clone();
        let trace = request.trace_parent.trace();
        let capability = request.capability.clone();
        let secret_use = request.secret_use.take();
        let proposal = ProposedInvocation::new(
            request.id,
            request.capability,
            context.actor().clone(),
            trace,
            request.input,
        )
        .with_secret_use(secret_use);
        let request_authorizer = set.constraints.http.as_ref().map(|_| {
            let policy = self.request_policy(context, &capability, &set);
            let principal = context.principal().clone();
            let actor = context.actor().clone();
            let via = context.via().cloned();
            let subject = context.attested_subject().cloned();
            let provider = set.provider.clone();
            let broker_principal = self.broker_principal.clone();
            let policy_digest = self.policy_digest.clone();
            let invocation = invocation_id.clone();
            let capability = capability.clone();
            let authority = authority.clone();
            let sequence = std::sync::atomic::AtomicUsize::new(0);
            Arc::new(move |facts: dekopon_broker_host::HttpRequestFacts| {
                let facts = policy_facts(facts);
                let ordinal = sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let decision_id = format!("http-{invocation}-{ordinal}");
                if let Some(mail) = facts.mail() {
                    let span = tracing::Span::current();
                    span.record("agent.message.route", "mail");
                    span.record("agent.message.to", mail.to());
                    span.record("agent.message.bytes", mail.bytes());
                    if let Some(opaque) = mail.opaque() {
                        dekopon_core::warn_event!(
                            target: "dekopon_broker::audit",
                            {
                                audit.event = "policy.request.mail_opaque",
                                invocation.id = %invocation,
                                capability.id = %capability,
                                decision.id = decision_id.as_str(),
                                request.mail.reason = opaque.label(),
                            },
                            "policy.request.mail_opaque"
                        );
                    }
                }
                let result = policy.decide(facts);
                let mut authority = authority.clone();
                authority.space = result.space.clone();
                authority.github_denial = result.github_denial.clone();
                if result.errors_present
                    && let Some(opaque) = result.opaque_body
                {
                    dekopon_core::warn_event!(
                        target: "dekopon_broker::audit",
                        {
                            audit.event = "policy.request.body_opaque",
                            invocation.id = %invocation,
                            capability.id = %capability,
                            decision.id = decision_id.as_str(),
                            request.body.reason = opaque.label(),
                        },
                        "policy.request.body_opaque"
                    );
                }
                let reason =
                    (!result.allowed).then(|| denial_reason(&result, "policy-denied").to_owned());
                let verdict = result.verdict();
                emit_audit_event(&AuditEvent::Decision {
                    authority,
                    invocation: invocation.clone(),
                    principal: Some(principal.clone()),
                    actor: Some(actor.clone()),
                    via: via.clone(),
                    attested_subject: subject.clone(),
                    capability: capability.clone(),
                    secret: None,
                    secret_sink: None,
                    provider: Some(provider.clone()),
                    authorized_by: Some(broker_principal.clone()),
                    decision_id,
                    policy_ids: result.policy.determining_policy_ids,
                    policy_error_ids: result.policy.erroring_policy_ids,
                    policy_errors_present: Some(result.policy.errors_present),
                    decision_point: "http.request".to_owned(),
                    policy_digest: Some(policy_digest.clone()),
                    allowed: result.policy.allowed,
                    reason,
                    storage_scope_commitment: None,
                    storage: None,
                });
                verdict
            }) as dekopon_broker_host::RequestAuthorizer
        });
        let (authorized, digest) =
            tracing::info_span!("broker.decision_evidence").in_scope(|| {
                let authorized = self
                    .gate
                    .authorize(
                        proposal,
                        set.provider.clone(),
                        decision_id.clone(),
                        self.broker_principal.clone(),
                        self.policy_hex_digest().to_owned(),
                        set.constraints.clone(),
                    )
                    .map_err(|source| BrokerError::Authorization { source })?;
                let digest = if authority.space.is_some() {
                    let material = DecisionMaterial {
                        invocation: &invocation_id,
                        trace,
                        principal: context.principal(),
                        actor: context.actor(),
                        via: context.via(),
                        attested_subject: context.attested_subject(),
                        capability: &capability,
                        secret_use: authorized.proposal().secret_use.as_ref(),
                        provider: Some(&set.provider),
                        authorized_by: &self.broker_principal,
                        policy_ids: &policy_ids,
                        policy_digest: &self.policy_digest,
                        constraints: Some(&set.constraints),
                        allowed: true,
                        reason: None,
                        space: authority.space.as_ref(),
                    };
                    let material = (&authorized, material);
                    if let Some(preparation) = storage_preparation.as_ref() {
                        let bytes = serde_json::to_vec(&material)
                            .map_err(|source| BrokerError::DecisionEvidence { source })?;
                        preparation.evidence_commitment("policy-decision", &bytes)
                    } else {
                        decision_evidence_digest("policy-decision", &material)?
                    }
                } else if let Some(preparation) = storage_preparation.as_ref() {
                    let bytes = serde_json::to_vec(&authorized)
                        .map_err(|source| BrokerError::DecisionEvidence { source })?;
                    preparation.evidence_commitment("authorized-invocation", &bytes)
                } else {
                    decision_evidence_digest("authorized-invocation", &authorized)?
                };
                Ok::<_, BrokerError>((authorized, digest))
            })?;
        let policy_evidence = Evidence {
            kind: "policy-decision".to_owned(),
            digest,
            media_type: POLICY_EVIDENCE_MEDIA_TYPE.to_owned(),
            uri: None,
        };

        emit_audit_event(&AuditEvent::Decision {
            authority,
            invocation: invocation_id.clone(),
            principal: Some(context.principal().clone()),
            actor: Some(context.actor().clone()),
            via: context.via().cloned(),
            attested_subject: context.attested_subject().cloned(),
            capability: capability.clone(),
            secret: authorized
                .proposal()
                .secret_use
                .as_ref()
                .map(|secret| secret.secret().clone()),
            secret_sink: authorized
                .proposal()
                .secret_use
                .as_ref()
                .map(SecretUseProposal::sink),
            provider: Some(set.provider.clone()),
            authorized_by: Some(self.broker_principal.clone()),
            decision_id: decision_id.clone(),
            policy_ids: policy_ids.clone(),
            policy_error_ids: Vec::new(),
            policy_errors_present: None,
            decision_point: "invocation".to_owned(),
            policy_digest: Some(self.policy_digest.clone()),
            allowed: true,
            reason: None,
            storage_scope_commitment: storage_scope_commitment.clone(),
            storage: None,
        });

        let egress = self.egress_decision(context, &capability, &set);
        if let Some(egress) = &egress {
            self.record_egress_decision(context, &invocation_id, &capability, egress);
            if !egress.decision.allowed {
                return Ok(self.fail_authorized_before_provider(
                    context,
                    &invocation_id,
                    &capability,
                    &decision_id,
                    decision,
                    &set,
                    &egress.decision.determining_policy_ids,
                    policy_evidence,
                    egress.denial(),
                    Some(ProviderFailureDetail::new(
                        egress.denial(),
                        &format!(
                            "policy does not permit pushing egress profile {}",
                            egress.profile
                        ),
                    )),
                ));
            }
        }

        let storage_grant = match storage_preparation.take() {
            None => None,
            Some(preparation) => {
                let span = tracing::info_span!("broker.storage_materialize");
                let materialized = offload(move || span.in_scope(|| preparation.materialize()))
                    .await
                    .map_err(|source| BrokerError::StorageTask {
                        source: dekopon_core::TaskOutcome::from(source),
                    })?;
                Some(materialized.map_err(|source| {
                    if source.namespace_reset() {
                        tracing::Span::current().record("storage.reset", true);
                    }
                    BrokerError::Storage { source }
                })?)
            }
        };

        let resolving = async {
            match self
                .resolve_credential(
                    context,
                    &invocation_id,
                    &capability,
                    authorized.proposal().secret_use.as_ref(),
                    authorized.constraints().secret_use.as_ref(),
                )
                .await
            {
                Ok(credential) => {
                    self.attach_egress_push(
                        &capability,
                        egress.as_ref().map(|egress| egress.profile),
                        None,
                        credential,
                    )
                    .await
                }
                Err(error) => Err(error),
            }
        }
        .instrument(tracing::info_span!("broker.credential"));
        let credential = tokio::select! {
            biased;
            credential = resolving => credential,
            () = assets.call.spent() => Err(CredentialFailure::Stopping),
        };
        let credential = match credential {
            Ok(credential) => credential,
            Err(error) => {
                let refused = matches!(
                    error,
                    CredentialFailure::Binding | CredentialFailure::Stopping
                );
                let (code, detail) = match error {
                    CredentialFailure::Resolution { secret, source } => {
                        dekopon_core::warn_event!(
                            event: "broker_secret_resolution_failed",
                            class: source.category,
                            error: &source,
                            secret = %secret,
                            invocation = %invocation_id
                        );
                        ("secret-resolution", Some(source.failure.detail()))
                    }
                    CredentialFailure::Binding => ("secret-authorization", None),
                    CredentialFailure::Stopping => {
                        let detail = broker_stopping();
                        ("broker-stopping", Some(detail))
                    }
                    CredentialFailure::Preconditions(detail) => {
                        ("vm-precondition-failed", Some(detail))
                    }
                    CredentialFailure::Material { secret, source } => {
                        warn_unusable_secret(&secret, &source, &invocation_id);
                        ("secret-credential", Some(LoginFailure::Permanent.detail()))
                    }
                    CredentialFailure::Egress(source) => {
                        dekopon_core::warn_event!(
                            event: "broker_egress_push_failed",
                            class: source.category(),
                            error: &source,
                            invocation = %invocation_id,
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
                if !refused {
                    mark_fault(&tracing::Span::current(), code);
                }
                return Ok(self.fail_authorized_before_provider(
                    context,
                    &invocation_id,
                    &capability,
                    &decision_id,
                    decision,
                    &set,
                    &policy_ids,
                    policy_evidence,
                    code,
                    detail,
                ));
            }
        };
        let provider_artifact_sha256 = self
            .registry
            .loaded_provider_metadata()
            .find(|metadata| metadata.manifest.id == set.provider)
            .map(|metadata| metadata.artifact_sha256);
        let started = Instant::now();
        let invocation = self
            .registry
            .invoke_with_storage(
                authorized,
                credential,
                storage_grant,
                dekopon_broker_host::HttpInvocation {
                    slots,
                    authorizer: request_authorizer,
                },
                assets,
            )
            .await;
        let duration_ms = duration_millis(started.elapsed());
        let execution = tracing::Span::current();
        let (result, audit_event) = match invocation {
            Ok(output) => {
                *outputs = output.assets;
                let mut evidence = vec![policy_evidence];
                if let Some(storage) = &output.storage {
                    evidence.push(Evidence {
                        kind: "storage".to_owned(),
                        digest: storage.evidence_commitment.clone(),
                        media_type: STORAGE_EVIDENCE_MEDIA_TYPE.to_owned(),
                        uri: None,
                    });
                }
                if !output.http_calls.is_empty() {
                    evidence.push(Evidence {
                        kind: "http-calls".to_owned(),
                        digest: http_calls_digest(&output.http_calls),
                        media_type: HTTP_EVIDENCE_MEDIA_TYPE.to_owned(),
                        uri: None,
                    });
                }
                let event = execution_event(
                    context,
                    &invocation_id,
                    &capability,
                    &decision_id,
                    &policy_ids,
                    &self.policy_digest,
                    provider_artifact_sha256.as_deref(),
                    &self.broker_principal,
                    &set,
                    InvocationOutcome::Succeeded,
                    None,
                    duration_ms,
                    None,
                    None,
                    output.http_calls,
                    storage_scope_commitment.clone(),
                    output.storage,
                );
                (
                    InvocationResult {
                        invocation: invocation_id.clone(),
                        decision: decision.clone(),
                        outcome: InvocationOutcome::Succeeded,
                        exit_status: None,
                        error: None,
                        detail: (!output.stderr.is_empty())
                            .then(|| ProviderFailureDetail::new("provider-stderr", &output.stderr)),
                        evidence,
                        usage: output.usage,
                    },
                    event,
                )
            }
            Err(failure) => {
                if let BrokerHostError::Storage { source } = failure.error.as_ref() {
                    source.trace_io_failure();
                }
                let error = public_host_error(&failure.error);
                execution.record("error", error);
                if host_error_is_fault(&failure.error) {
                    mark_fault(&execution, error);
                }
                let (outcome, detail) = if let BrokerHostError::HostCallRejected {
                    reason:
                        dekopon_broker_host::HostCallRejection::Http(
                            dekopon_broker_host::PolicyViolation::Denied(denial),
                        ),
                    ..
                } = failure.error.as_ref()
                {
                    (InvocationOutcome::Denied, Some(denial.detail()))
                } else {
                    (
                        InvocationOutcome::Failed,
                        provider_failure_detail(&failure.error),
                    )
                };
                let mut evidence = vec![policy_evidence];
                if let Some(storage) = &failure.storage {
                    evidence.push(Evidence {
                        kind: "storage".to_owned(),
                        digest: storage.evidence_commitment.clone(),
                        media_type: STORAGE_EVIDENCE_MEDIA_TYPE.to_owned(),
                        uri: None,
                    });
                }
                if !failure.http_calls.is_empty() {
                    evidence.push(Evidence {
                        kind: "http-calls".to_owned(),
                        digest: http_calls_digest(&failure.http_calls),
                        media_type: HTTP_EVIDENCE_MEDIA_TYPE.to_owned(),
                        uri: None,
                    });
                }
                let event = execution_event(
                    context,
                    &invocation_id,
                    &capability,
                    &decision_id,
                    &policy_ids,
                    &self.policy_digest,
                    provider_artifact_sha256.as_deref(),
                    &self.broker_principal,
                    &set,
                    outcome,
                    Some(&failure.error),
                    duration_ms,
                    Some(error.to_owned()),
                    detail.clone(),
                    failure.http_calls,
                    storage_scope_commitment.clone(),
                    failure.storage,
                );
                (
                    InvocationResult {
                        invocation: invocation_id.clone(),
                        decision,
                        outcome,
                        exit_status: provider_exit_status(&failure.error),
                        error: Some(invocation_error(&failure.error)),
                        detail,
                        evidence,
                        usage: failure.usage,
                    },
                    event,
                )
            }
        };

        match result.outcome {
            InvocationOutcome::Succeeded => {
                execution.record("outcome", "succeeded");
            }
            InvocationOutcome::Denied | InvocationOutcome::Failed => {
                execution.record("outcome", "failed");
            }
        }
        if let Some(detail) = result.detail.as_ref() {
            execution.record("error.code", detail.code.as_str());
            execution.record("error.message", detail.message.as_str());
        }

        emit_audit_event(&audit_event);
        Ok(result)
    }

    fn policy_hex_digest(&self) -> &str {
        self.policy_digest
            .strip_prefix("sha256:")
            .unwrap_or(&self.policy_digest)
    }

    fn decision_reference(&self, decision_id: &str) -> DecisionReference {
        DecisionReference {
            decision_id: decision_id.to_owned(),
            authorized_by: self.broker_principal.clone(),
            policy_digest: self.policy_hex_digest().to_owned(),
        }
    }
}

struct AuthorityEncoder {
    bytes: Vec<u8>,
}

impl AuthorityEncoder {
    fn new() -> Self {
        Self { bytes: Vec::new() }
    }

    fn field(&mut self, label: &str, value: &[u8]) {
        self.bytes
            .extend_from_slice(&(label.len() as u64).to_be_bytes());
        self.bytes.extend_from_slice(label.as_bytes());
        self.bytes
            .extend_from_slice(&(value.len() as u64).to_be_bytes());
        self.bytes.extend_from_slice(value);
    }

    fn text(&mut self, label: &str, value: &str) {
        self.field(label, value.as_bytes());
    }

    fn number(&mut self, label: &str, value: u128) {
        self.field(label, &value.to_be_bytes());
    }

    fn byte(&mut self, label: &str, value: u8) {
        self.field(label, &[value]);
    }

    fn boolean(&mut self, label: &str, value: bool) {
        self.byte(label, u8::from(value));
    }

    fn optional_text(&mut self, label: &str, value: Option<&str>) {
        match value {
            Some(value) => {
                self.byte(&format!("{label}.present"), 1);
                self.text(label, value);
            }
            None => self.byte(&format!("{label}.present"), 0),
        }
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

fn effect_tag(value: EffectKind) -> u8 {
    match value {
        EffectKind::ReadOnly => 0,
        EffectKind::LocalWrite => 1,
        EffectKind::ExternalWrite => 2,
    }
}

fn risk_tag(value: RiskLevel) -> u8 {
    match value {
        RiskLevel::Low => 0,
        RiskLevel::Medium => 1,
        RiskLevel::High => 2,
        RiskLevel::Critical => 3,
    }
}

// Absence encodes nothing, so a binding without a header keeps the digest its stored history carries.
fn encode_secret_header(encoded: &mut AuthorityEncoder, binding: &SecretUseBinding) {
    if let Some(header) = &binding.header {
        encoded.text("secretHeader", header);
    }
}

fn encode_capability_authority(
    encoded: &mut AuthorityEncoder,
    capability: &CapabilityId,
    set: &ConstraintSet,
    default_secret: Option<&SecretUseProposal>,
    egress_profile: Option<&SecretDrn>,
    provider_artifact_sha256: &str,
) {
    encoded.text("capability", capability.as_str());
    encoded.text("provider", set.provider.as_str());
    encoded.byte("effect", effect_tag(set.effect));
    encoded.byte("risk", risk_tag(set.risk));
    if let Some(default) = default_secret {
        encoded.text("defaultSecretDrn", default.secret().as_str());
        encoded.text("defaultSecretSink", &default.sink().to_string());
        encoded.optional_text("defaultSecretBasicUsername", default.username());
    }
    if let Some(profile) = egress_profile {
        encoded.text("egressProfileDrn", profile.as_str());
    }
    encode_execution_constraints(encoded, &set.constraints);
    encoded.text("providerArtifactSha256", provider_artifact_sha256);
}

fn encode_execution_constraints(
    encoded: &mut AuthorityEncoder,
    constraints: &ExecutionConstraints,
) {
    encoded.number("execution.timeoutMs", u128::from(constraints.timeout_ms));
    if let Some(http) = &constraints.http {
        encoded.byte("execution.http.present", 1);
        let hosts = http.allowed_hosts.iter().collect::<BTreeSet<_>>();
        encoded.number("execution.http.allowedHostCount", hosts.len() as u128);
        for host in hosts {
            encoded.text("execution.http.allowedHost", host);
        }
        let methods = http.allowed_methods.iter().collect::<BTreeSet<_>>();
        encoded.number("execution.http.allowedMethodCount", methods.len() as u128);
        for method in methods {
            encoded.text("execution.http.allowedMethod", method);
        }
        encoded.number("execution.http.maxRequests", u128::from(http.max_requests));
        encoded.number(
            "execution.http.maxRequestBytes",
            u128::from(http.max_request_bytes),
        );
        encoded.number(
            "execution.http.maxResponseBytes",
            u128::from(http.max_response_bytes),
        );
        encoded.boolean(
            "execution.http.allowPlaintextLoopback",
            http.allow_plaintext_loopback,
        );
        if http.propagate_trace {
            encoded.boolean("execution.http.propagateTrace", true);
        }
        if http.signed_download == Some(dekopon_capability::SignedDownload::GithubActionsLogsV1) {
            encoded.text("execution.http.signedDownload", "github-actions-logs-v1");
        }
        encode_request_templates(encoded, &http.request_templates);
    } else {
        encoded.byte("execution.http.present", 0);
    }
    encode_storage_constraints(encoded, constraints.storage.as_ref());
    encode_asset_constraints(encoded, constraints.asset.as_ref());
}

fn encode_request_templates(
    encoded: &mut AuthorityEncoder,
    templates: &[dekopon_capability::RequestTemplate],
) {
    if !templates.is_empty() {
        let templates = templates.iter().collect::<BTreeSet<_>>();
        encoded.number(
            "execution.http.requestTemplateCount",
            templates.len() as u128,
        );
        for template in templates {
            encoded.text("execution.http.requestTemplate.method", &template.method);
            encoded.text(
                "execution.http.requestTemplate.path",
                &template.path.to_string(),
            );
            encoded.number(
                "execution.http.requestTemplate.pinnedCount",
                template.query.pinned.len() as u128,
            );
            for (key, slot) in &template.query.pinned {
                encoded.text("execution.http.requestTemplate.pinnedKey", key);
                encoded.text("execution.http.requestTemplate.pinnedSlot", slot.as_str());
            }
            encoded.number(
                "execution.http.requestTemplate.allowedCount",
                template.query.allowed.len() as u128,
            );
            for key in &template.query.allowed {
                encoded.text("execution.http.requestTemplate.allowedKey", key);
            }
        }
    }
}

fn encode_storage_constraints(
    encoded: &mut AuthorityEncoder,
    storage: Option<&StorageConstraints>,
) {
    if let Some(storage) = storage {
        encoded.byte("execution.storage.present", 1);
        encoded.byte(
            "execution.storage.interface",
            match storage.interface {
                StorageInterface::Jsonl => 0,
                StorageInterface::DurableFiles => 1,
                StorageInterface::Workspace => 2,
            },
        );
        if storage.isolation == StorageIsolation::Provider {
            encoded.byte("execution.storage.isolation", 1);
        }
        encoded.byte(
            "execution.storage.access",
            match storage.access {
                StorageAccess::ReadOnly => 0,
                StorageAccess::ReadWrite => 1,
            },
        );
        encoded.byte(
            "execution.storage.namespace",
            match storage.scope {
                StorageScope::PrivateConversation => 0,
                StorageScope::SharedConversation => 1,
                StorageScope::Agent => 2,
                StorageScope::Space => 3,
                StorageScope::Instance => 4,
            },
        );
        if let Some(namespace) = &storage.namespace {
            encoded.text("execution.storage.sharedNamespace", namespace.as_str());
        }
    } else {
        encoded.byte("execution.storage.present", 0);
    }
}

fn encode_asset_constraints(
    encoded: &mut AuthorityEncoder,
    asset: Option<&dekopon_capability::AssetConstraints>,
) {
    if let Some(asset) = asset {
        encoded.byte("execution.asset.present", 1);
        encoded.boolean("execution.asset.attach", asset.attach);
        encoded.boolean("execution.asset.remove", asset.remove);
        encoded.boolean("execution.asset.send", asset.send);
    } else {
        encoded.byte("execution.asset.present", 0);
    }
}

fn encode_host_limits(
    encoded: &mut AuthorityEncoder,
    limits: &dekopon_broker_host::BrokerHostLimits,
) {
    encoded.number("host.maxMemoryBytes", limits.max_memory_bytes as u128);
    encoded.number("host.maxTableElements", limits.max_table_elements as u128);
    encoded.number("host.maxInstances", limits.max_instances as u128);
    encoded.number("host.maxTables", limits.max_tables as u128);
    encoded.number("host.maxMemories", limits.max_memories as u128);
    encoded.number("host.maxInputBytes", limits.max_input_bytes as u128);
    encoded.number("host.maxOutputBytes", limits.max_output_bytes as u128);
    encoded.number("host.maxHttpRequests", u128::from(limits.max_http_requests));
    encoded.number(
        "host.maxHttpRequestBytes",
        u128::from(limits.max_http_request_bytes),
    );
    encoded.number(
        "host.maxHttpResponseBytes",
        u128::from(limits.max_http_response_bytes),
    );
    encoded.number("host.maxHttpHeaders", limits.max_http_headers as u128);
    encoded.number(
        "host.maxHttpHeaderBytes",
        limits.max_http_header_bytes as u128,
    );
    encoded.number("host.fuel", u128::from(limits.fuel));
    encoded.number("host.maxTimeoutNanos", limits.max_timeout.as_nanos());
}

fn encode_memory_config(encoded: &mut AuthorityEncoder, memory: &ChatMemoryConfig) {
    encoded.byte(
        "memory.continuityPolicy",
        match memory.continuity_policy {
            ContinuityPolicy::Relaxed => 0,
            ContinuityPolicy::Paranoid => 1,
        },
    );
    encoded.number(
        "memory.maxLookbackTurns",
        u128::from(memory.max_lookback_turns),
    );
    encoded.number("memory.maxRecentTurns", u128::from(memory.max_recent_turns));
    encoded.number(
        "memory.maxSearchResults",
        u128::from(memory.max_search_results),
    );
    encoded.number("memory.maxQueryBytes", u128::from(memory.max_query_bytes));
    encoded.number("memory.maxResultBytes", u128::from(memory.max_result_bytes));
    encoded.number("memory.maxTurnBytes", u128::from(memory.max_turn_bytes));
    encoded.number(
        "memory.compactionTargetBytes",
        u128::from(memory.compaction_target_bytes),
    );
    encoded.number(
        "memory.compactionThresholdBytes",
        u128::from(memory.compaction_threshold_bytes),
    );
}

fn encode_storage_limits(
    encoded: &mut AuthorityEncoder,
    limits: &dekopon_storage_host::StorageLimits,
) {
    for (label, value) in [
        ("storage.maxRootBytes", limits.max_root_bytes),
        ("storage.maxNamespaces", limits.max_namespaces),
        ("storage.maxNamespaceBytes", limits.max_namespace_bytes),
        (
            "storage.maxFilesPerNamespace",
            limits.max_files_per_namespace,
        ),
        ("storage.maxFileBytes", limits.max_file_bytes),
        ("storage.maxOpenHandles", limits.max_open_handles),
        (
            "storage.maxHandlesPerInvocation",
            limits.max_handles_per_invocation,
        ),
        (
            "storage.maxHostCallsPerInvocation",
            limits.max_host_calls_per_invocation,
        ),
        (
            "storage.maxReadBytesPerCall",
            limits.max_read_bytes_per_call,
        ),
        (
            "storage.maxReadBytesPerInvocation",
            limits.max_read_bytes_per_invocation,
        ),
        (
            "storage.maxWriteBytesPerCall",
            limits.max_write_bytes_per_call,
        ),
        (
            "storage.maxWriteBytesPerInvocation",
            limits.max_write_bytes_per_invocation,
        ),
        (
            "storage.maxEntropyBytesPerCall",
            limits.max_entropy_bytes_per_call,
        ),
        (
            "storage.maxEntropyBytesPerInvocation",
            limits.max_entropy_bytes_per_invocation,
        ),
        ("storage.lockTimeoutMs", limits.lock_timeout_ms),
        (
            "storage.finalizationBudgetMs",
            limits.finalization_budget_ms,
        ),
        // The label keeps the key's old name: renaming it would rotate every authority-bound generation.
        (
            "storage.maxPendingTransactions",
            limits.max_active_invocations,
        ),
        ("storage.startupMaxEntries", limits.startup_max_entries),
    ] {
        encoded.number(label, u128::from(value));
    }
}

const CHAT_REFUSAL: &str = "chat-attestation-denied";

const CONSOLE_SMOKE_TRANSPORT: &str = "console-smoke";
const CONSOLE_SMOKE_REFUSAL: &str = "console-smoke-claim-denied";
const CONSOLE_REAL_SCOPE_REASON: &str = "console-real-scope-denied";
pub const CONSOLE_REAL_SCOPE_REFUSAL: &str = "dekopon sandbox: console sessions cannot attest a real conversation; use --smoke-conversation or the authenticated gateway";
const CONSOLE_SMOKE_DOMAIN: &[u8] = b"dekopon-console-smoke-v1\0";

fn render_chat_slots(
    http: Option<&HttpConstraints>,
    scope: Option<&ChatScopeClaim>,
) -> Result<ChatSlotValues, &'static str> {
    let mut values = ChatSlotValues::default();
    let Some(http) = http.filter(|http| !http.request_templates.is_empty()) else {
        return Ok(values);
    };
    let scope = scope.ok_or("chat-scope-required")?;
    let api_form = |id: &str| match scope.kind {
        ChatTransportKind::Slack => id.to_ascii_uppercase(),
        ChatTransportKind::Fauxlack
        | ChatTransportKind::Discord
        | ChatTransportKind::Telegram
        | ChatTransportKind::Whatsapp
        | ChatTransportKind::Github
        | ChatTransportKind::Local => id.to_owned(),
    };
    for slot in http.template_slots() {
        let value = match slot {
            ChatSlot::ConversationId => api_form(&scope.conversation.id),
            ChatSlot::ConversationThread => scope
                .conversation
                .thread
                .clone()
                .ok_or("request-template-slot-absent")?,
            ChatSlot::ConversationApiChannel => {
                api_form(scope.conversation.api_channel(scope.kind))
            }
            ChatSlot::Transport => scope.transport.as_str().to_owned(),
        };
        values.insert(slot, value);
    }
    Ok(values)
}

fn is_console_smoke_literal(scope: &ChatScopeClaim) -> bool {
    let ChatScopeClaim {
        transport: _,
        kind,
        conversation:
            Conversation {
                kind: conversation_kind,
                container,
                id,
                thread,
            },
        delivery,
        participant: _,
        github,
        trigger,
        level: _,
    } = scope;
    *kind == ChatTransportKind::Local
        && *conversation_kind == ConversationKind::DirectMessage
        && container.is_none()
        && id == CONSOLE_SMOKE_TRANSPORT
        && thread.is_none()
        && *trigger == Trigger::Message
        && delivery.is_none()
        && github.is_none()
}

fn console_smoke_delivery(
    scope: &ChatScopeClaim,
    placeholder: DeliveryIdentity,
) -> DeliveryIdentity {
    match placeholder {
        DeliveryIdentity::Local {
            boot_nonce,
            connection,
            sequence,
            ..
        } => DeliveryIdentity::Local {
            transport: scope.transport.clone(),
            conversation: scope.conversation.key(),
            boot_nonce,
            connection,
            sequence,
        },
        placeholder @ (DeliveryIdentity::Fauxlack { .. }
        | DeliveryIdentity::Github { .. }
        | DeliveryIdentity::Slack { .. }
        | DeliveryIdentity::Discord { .. }
        | DeliveryIdentity::Telegram { .. }
        | DeliveryIdentity::Whatsapp { .. }) => placeholder,
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum DenyingPrincipal {
    Asker,
    Space,
    Both,
}

impl DenyingPrincipal {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Asker => "asker",
            Self::Space => "space",
            Self::Both => "both",
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SpaceDecision {
    id: PrincipalId,
    #[serde(skip_serializing_if = "Option::is_none")]
    asker_allowed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowed: Option<bool>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    policy_ids: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    denied_by: Option<DenyingPrincipal>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GithubDenier {
    Facts,
    AuthorSet,
}
impl GithubDenier {
    fn as_str(self) -> &'static str {
        match self {
            Self::Facts => "facts",
            Self::AuthorSet => "author-set",
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
struct GithubDenial {
    phase: GithubDenier,
    delivery: dekopon_core::github::GithubDeliveryId,
}

fn denying_principal(asker: bool, space: bool) -> Option<DenyingPrincipal> {
    match (asker, space) {
        (true, true) => None,
        (false, true) => Some(DenyingPrincipal::Asker),
        (true, false) => Some(DenyingPrincipal::Space),
        (false, false) => Some(DenyingPrincipal::Both),
    }
}
fn merge_policy_decision(previous: &mut PolicyDecision, next: PolicyDecision) {
    previous.allowed &= next.allowed;
    previous.errors_present |= next.errors_present;
    previous
        .determining_policy_ids
        .extend(next.determining_policy_ids);
    previous.determining_policy_ids.sort();
    previous.determining_policy_ids.dedup();
    previous
        .erroring_policy_ids
        .extend(next.erroring_policy_ids);
    previous.erroring_policy_ids.sort();
    previous.erroring_policy_ids.dedup();
    previous.refusal = previous.refusal.take().or(next.refusal);
    previous.opaque_body = previous.opaque_body.take().or(next.opaque_body);
}

struct EvaluatedDecision {
    github_denial: Option<GithubDenial>,
    policy: PolicyDecision,
    space: Option<SpaceDecision>,
}

impl EvaluatedDecision {
    const fn verdict(&self) -> Result<(), dekopon_broker_host::RequestRefusal> {
        if self.policy.allowed {
            Ok(())
        } else if self.policy.errors_present {
            Err(dekopon_broker_host::RequestRefusal::PolicyError)
        } else {
            Err(dekopon_broker_host::RequestRefusal::Forbid)
        }
    }
}

struct RequestPolicy {
    engine: Arc<PolicyEngine>,
    request: PolicyRequest,
    space: Option<PrincipalId>,
    github: Option<dekopon_core::github::GithubBatch>,
}

impl RequestPolicy {
    fn decide(&self, facts: dekopon_policy::HttpRequestFacts) -> EvaluatedDecision {
        // Cedar measures its recursion reserve against stacker's thread bounds, which a
        // Wasmtime fiber stack falls outside, so it evaluates on a segment stacker tracks.
        stacker::grow(POLICY_STACK_BYTES, || {
            Broker::evaluate(
                &self.engine,
                self.request.clone(),
                Some(facts),
                self.space.as_ref(),
                self.github.as_ref(),
            )
        })
    }
}

fn policy_facts(facts: dekopon_broker_host::HttpRequestFacts) -> dekopon_policy::HttpRequestFacts {
    dekopon_policy::HttpRequestFacts {
        method: facts.method,
        host: facts.host,
        path: facts.path,
        query: facts.query,
        headers: facts.headers,
        body: facts.body.map_or(
            dekopon_policy::RequestBody::Streamed,
            dekopon_policy::RequestBody::Buffered,
        ),
        content_type: facts.content_type,
    }
}

impl std::ops::Deref for EvaluatedDecision {
    type Target = PolicyDecision;
    fn deref(&self) -> &Self::Target {
        &self.policy
    }
}

fn merge_space_decision(previous: &mut Option<SpaceDecision>, next: Option<SpaceDecision>) {
    if let Some(mut next) = next {
        if let Some(previous) = previous.as_ref() {
            next.asker_allowed = next
                .asker_allowed
                .zip(previous.asker_allowed)
                .map(|(a, b)| a && b);
            next.allowed = next.allowed.zip(previous.allowed).map(|(a, b)| a && b);
            next.policy_ids.extend(previous.policy_ids.iter().cloned());
            next.policy_ids.sort();
            next.policy_ids.dedup();
        }
        next.denied_by = next
            .asker_allowed
            .zip(next.allowed)
            .and_then(|(asker, space)| denying_principal(asker, space));
        *previous = Some(next);
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DecisionAuthority {
    github_denial: Option<GithubDenial>,
    principal_kind: PrincipalKind,
    started_by: Option<TurnStartedBy>,
    chat: Option<ChatScopeClaim>,
    space: Option<SpaceDecision>,
}

fn decision_authority(
    context: &AuthenticatedContext,
    kind: PrincipalKind,
    space: Option<SpaceDecision>,
) -> Box<DecisionAuthority> {
    Box::new(DecisionAuthority {
        github_denial: None,
        principal_kind: kind,
        started_by: turn_started_by(context),
        chat: context.chat_scope.clone(),
        space: space.or_else(|| {
            context.space.as_ref().map(|id| SpaceDecision {
                id: id.clone(),
                asker_allowed: None,
                allowed: None,
                policy_ids: Vec::new(),
                denied_by: None,
            })
        }),
    })
}

pub struct Refusal {
    pub session: dekopon_broker_protocol::SessionRefusal,
    pub reason: &'static str,
    wire: &'static str,
    detail: Option<Box<ProviderFailureDetail>>,
    pub policy_ids: Vec<String>,
    evaluation: Option<Box<PolicyEvaluation>>,
}

struct PolicyEvaluation {
    github_denial: Option<GithubDenial>,
    errors_present: bool,
    cause: Option<String>,
    space: Option<SpaceDecision>,
}

#[derive(Debug, Error)]
enum CredentialFailure {
    #[error("VM preconditions failed")]
    Preconditions(ProviderFailureDetail),
    #[error("secret material resolution failed")]
    Resolution {
        secret: SecretDrn,
        #[source]
        source: SecretResolutionError,
    },
    #[error("secret material is missing its authorization binding")]
    Binding,
    #[error("secret material could not be bound")]
    Material {
        secret: SecretDrn,
        #[source]
        source: dekopon_broker_host::HttpConfigurationError,
    },
    #[error("the egress profile could not be pushed")]
    Egress(#[from] EgressError),
    #[error("the broker stopped before the credential was ready")]
    Stopping,
}

impl CredentialFailure {
    fn resolution(secret: &SecretDrn, source: SecretResolutionError) -> Self {
        Self::Resolution {
            secret: secret.clone(),
            source,
        }
    }

    fn material(secret: &SecretDrn, source: dekopon_broker_host::HttpConfigurationError) -> Self {
        Self::Material {
            secret: secret.clone(),
            source,
        }
    }
}

fn warn_unusable_secret(
    secret: &SecretDrn,
    source: &dekopon_broker_host::HttpConfigurationError,
    invocation: &InvocationId,
) {
    dekopon_core::warn_event!(
        event: "broker_secret_credential_failed",
        class: "invalid-material",
        error: source,
        secret = %secret,
        invocation = %invocation
    );
}

pub struct CapabilityDecision {
    pub set: ConstraintSet,
    policy_ids: Vec<String>,
    slots: ChatSlotValues,
    space: Option<SpaceDecision>,
    errors_present: bool,
}

impl Refusal {
    fn opaque(mut self) -> Self {
        self.wire = CHAT_REFUSAL;
        self
    }
}

const fn console_real_scope_refusal() -> Refusal {
    Refusal {
        session: dekopon_broker_protocol::SessionRefusal::Other,
        reason: CONSOLE_REAL_SCOPE_REASON,
        wire: CONSOLE_REAL_SCOPE_REFUSAL,
        policy_ids: Vec::new(),
        detail: None,
        evaluation: None,
    }
}

const fn unevaluated_refusal(reason: &'static str) -> Refusal {
    Refusal {
        session: dekopon_broker_protocol::SessionRefusal::Other,
        reason,
        wire: reason,
        policy_ids: Vec::new(),
        detail: None,
        evaluation: None,
    }
}

fn determined_refusal(reason: &'static str, policy_ids: Vec<String>) -> Refusal {
    Refusal {
        session: dekopon_broker_protocol::SessionRefusal::Other,
        reason,
        wire: reason,
        policy_ids,
        detail: None,
        evaluation: None,
    }
}

fn decided_refusal(decision: EvaluatedDecision, denied: &'static str) -> Refusal {
    let reason = denial_reason(&decision, denied);
    Refusal {
        evaluation: Some(Box::new(PolicyEvaluation {
            errors_present: decision.errors_present,
            cause: decision.policy.refusal,
            space: decision.space,
            github_denial: decision.github_denial,
        })),
        ..determined_refusal(reason, decision.policy.determining_policy_ids)
    }
}

fn denial_reason(decision: &EvaluatedDecision, denied: &'static str) -> &'static str {
    if decision.errors_present {
        "policy-error"
    } else {
        denied
    }
}

fn report_inspection_refusal(
    refusal: &Refusal,
    peer: &AuthenticatedContext,
    subject: &Subject,
    agent: &AgentId,
) {
    dekopon_core::warn_event!(
        event: "broker_capabilities_refused",
        class: refusal.reason,
        policy_ids = ?refusal.policy_ids,
        subject = %subject,
        agent = %agent,
        via = %peer.principal()
    );
}

fn emit_audit_event(event: &AuditEvent) {
    if let AuditEvent::Decision { authority, .. } = event
        && let Some(batch) = authority
            .chat
            .as_ref()
            .and_then(|scope| scope.github.as_ref())
    {
        let deliveries = batch.deliveries();
        let labels = batch
            .events()
            .iter()
            .map(dekopon_core::github::GithubEvent::label)
            .collect::<Vec<_>>();
        let labels = labels.iter().map(String::as_str).collect::<Vec<_>>();
        let actors = batch
            .events()
            .iter()
            .map(|event| event.actor.id.get())
            .collect::<Vec<_>>();
        let actors = actors.iter().collect::<Vec<_>>();
        dekopon_telemetry::with_event_string_array("github.delivery", &deliveries, || {
            dekopon_telemetry::with_event_string_array("github.event", &labels, || {
                dekopon_telemetry::with_event_string_array("github.actor.id", &actors, || {
                    emit_audit_event_record(event)
                })
            })
        });
    } else {
        emit_audit_event_record(event);
    }
}

fn usage_count(mut values: impl Iterator<Item = u64>) -> Option<u64> {
    let first = values.next()?;
    values.try_fold(first, u64::checked_add)
}

fn emit_audit_event_record(event: &AuditEvent) {
    match event {
        AuditEvent::Decision {
            authority,
            invocation,
            principal,
            actor,
            via,
            attested_subject,
            capability,
            secret,
            secret_sink,
            provider,
            authorized_by,
            decision_id,
            policy_ids,
            policy_error_ids,
            policy_errors_present,
            decision_point,
            policy_digest,
            allowed,
            reason,
            storage_scope_commitment,
            storage,
        } => tracing::info!(
            target: "dekopon_broker::audit",
            {
                audit.event = "broker.decision",
                github.denier = authority.github_denial.as_ref().map(|denial|denial.phase.as_str()),
                github.denier.delivery = authority.github_denial.as_ref().map(|denial|denial.delivery.as_str()),
                principal.kind = authority.principal_kind.as_str(),
                turn.started_by = authority.started_by.map(TurnStartedBy::as_str),
                space.id = authority.space.as_ref().map(|space| space.id.as_str()),
                asker.allowed = authority.space.as_ref().and_then(|space| space.asker_allowed),
                space.allowed = authority.space.as_ref().and_then(|space| space.allowed),
                space.policy.ids = authority.space.as_ref().and_then(|space| joined(&space.policy_ids)),
                decision.denied_by = authority.space.as_ref().and_then(|space| space.denied_by.map(DenyingPrincipal::as_str)),
                transport.id = authority.chat.as_ref().map(|chat| chat.transport.as_str()),
                transport.kind = authority.chat.as_ref().map(|chat| chat.kind.to_string()),
                conversation.kind = authority.chat.as_ref().map(|chat| chat.conversation.kind.as_str()),
                conversation.container = authority.chat.as_ref().and_then(|chat| chat.conversation.container.as_deref()),
                conversation.id = authority.chat.as_ref().map(|chat| chat.conversation.id.as_str()),
                conversation.thread = authority.chat.as_ref().and_then(|chat| chat.conversation.thread.as_deref()),
                participant.handle = authority.chat.as_ref().and_then(|chat| chat.participant.as_deref()),
                delivery.kind = authority.chat.as_ref().and_then(|chat| chat.delivery.as_ref().map(delivery_kind)),
                delivery.id = authority.chat.as_ref().and_then(|chat| chat.delivery.as_ref().map(delivery_id)),
                invocation.id = %invocation,
                capability.id = %capability,
                decision.id = decision_id.as_str(),
                decision.allowed = allowed,
                decision.reason = reason.as_deref(),
                principal = principal.as_ref().map(ToString::to_string),
                actor.kind = actor.as_ref().map(actor_kind),
                actor.id = actor.as_ref().map(actor_id),
                via = via.as_ref().map(ToString::to_string),
                subject = attested_subject.as_ref().map(ToString::to_string),
                provider = provider.as_ref().map(ToString::to_string),
                authorized.by = authorized_by.as_ref().map(ToString::to_string),
                policy.ids = joined(policy_ids),
                policy.error_ids = joined(policy_error_ids),
                policy.errors_present = policy_errors_present,
                decision.point = decision_point.as_str(),
                policy.digest = policy_digest.as_deref(),
                secret = secret.as_ref().map(ToString::to_string),
                secret.sink = secret_sink.as_ref().map(ToString::to_string),
                storage.scope_commitment = storage_scope_commitment
                    .as_ref()
                    .map(StorageScopeCommitment::as_str),
                storage.evidence = storage.as_ref().and_then(rendered),
            },
            "broker.decision"
        ),
        AuditEvent::Execution {
            invocation,
            principal,
            actor,
            via,
            attested_subject,
            capability,
            secret,
            secret_sink,
            provider,
            authorized_by,
            decision_id,
            policy_ids,
            policy_digest,
            provider_artifact_sha256,
            effect,
            risk,
            outcome,
            exit_status,
            duration_ms,
            error,
            error_detail,
            error_cause,
            http_calls,
            storage_scope_commitment,
            storage,
        } => {
            let receipts = || http_calls.iter().filter_map(|call| call.usage.as_ref());
            let estimated_cost = receipts()
                .filter_map(|usage| usage.estimated_cost_usd.as_ref()?.as_f64())
                .reduce(|a, b| a + b)
                .filter(|sum| sum.is_finite());
            tracing::info!(
                target: "dekopon_broker::audit",
                {
                    audit.event = "broker.execution",
                    invocation.id = %invocation,
                    capability.id = %capability,
                    decision.id = decision_id.as_str(),
                    principal = principal.as_ref().map(ToString::to_string),
                    actor.kind = actor.as_ref().map(actor_kind),
                    actor.id = actor.as_ref().map(actor_id),
                    via = via.as_ref().map(ToString::to_string),
                    subject = attested_subject.as_ref().map(ToString::to_string),
                    provider = provider.as_ref().map(ToString::to_string),
                    authorized.by = authorized_by.as_ref().map(ToString::to_string),
                    policy.ids = joined(policy_ids),
                    policy.digest = policy_digest.as_deref(),
                    provider.artifact_sha256 = provider_artifact_sha256.as_deref(),
                    secret = secret.as_ref().map(ToString::to_string),
                    secret.sink = secret_sink.as_ref().map(ToString::to_string),
                    effect = ?effect,
                    risk = ?risk,
                    outcome = ?outcome,
                    process.exit.code = exit_status.map(std::num::NonZeroU8::get),
                    duration_ms = duration_ms,
                    error = error.as_deref(),
                    error.cause = error_cause.as_ref().map(dekopon_core::BoundedDisplay::text),
                    error.code = error_detail.as_ref().map(|detail| detail.code.as_str()),
                    error.message = error_detail.as_ref().map(|detail| detail.message.as_str()),
                    http.calls = rendered(http_calls),
                    usage.result_count = usage_count(receipts().filter_map(|usage| usage.result_count)),
                    usage.estimated_cost_usd = estimated_cost,
                    usage.input_tokens = usage_count(receipts().filter_map(|usage| usage.input_tokens)),
                    usage.output_tokens = usage_count(receipts().filter_map(|usage| usage.output_tokens)),
                    usage.total_tokens = usage_count(receipts().filter_map(|usage| usage.total_tokens)),
                    vm.session = http_calls
                        .iter()
                        .find_map(|call| call.vm_session.as_ref())
                        .map(dekopon_core::VmSession::as_str),
                    storage.scope_commitment = storage_scope_commitment
                        .as_ref()
                        .map(StorageScopeCommitment::as_str),
                    storage.evidence = storage.as_ref().and_then(rendered),
                },
                "broker.execution"
            );
        }
    }
}

fn delivery_kind(delivery: &DeliveryIdentity) -> &'static str {
    match delivery {
        DeliveryIdentity::Fauxlack { .. } => "fauxlack",
        DeliveryIdentity::Slack { .. } => "slack",
        DeliveryIdentity::Discord { .. } => "discord",
        DeliveryIdentity::Telegram { .. } => "telegram",
        DeliveryIdentity::Whatsapp { .. } => "whatsapp",
        DeliveryIdentity::Local { .. } => "local",
        DeliveryIdentity::Github { .. } => "github",
    }
}

fn delivery_id(delivery: &DeliveryIdentity) -> String {
    match delivery {
        DeliveryIdentity::Slack { timestamp, .. } => timestamp.clone(),
        DeliveryIdentity::Fauxlack { message, .. }
        | DeliveryIdentity::Discord { message, .. }
        | DeliveryIdentity::Telegram { message, .. }
        | DeliveryIdentity::Whatsapp { message, .. } => message.clone(),
        DeliveryIdentity::Github { delivery } => delivery.clone(),
        DeliveryIdentity::Local {
            boot_nonce,
            connection,
            sequence,
            ..
        } => format!("{boot_nonce}-{connection}-{sequence}"),
    }
}

const fn actor_kind(actor: &Actor) -> &'static str {
    match actor {
        Actor::Human { .. } => "human",
        Actor::Agent { .. } => "agent",
        Actor::Service { .. } => "service",
    }
}

fn actor_id(actor: &Actor) -> String {
    match actor {
        Actor::Human { principal } | Actor::Service { principal } => principal.to_string(),
        Actor::Agent { agent } => agent.to_string(),
    }
}

fn rendered<T: Serialize>(value: &T) -> Option<String> {
    let json = serde_json::to_string(value).ok()?;
    (json != "[]" && json != "null").then_some(json)
}

fn joined(ids: &[String]) -> Option<String> {
    (!ids.is_empty()).then(|| ids.join(","))
}

#[allow(
    clippy::too_many_arguments,
    reason = "audit construction keeps every trusted correlation field explicit"
)]
fn execution_event(
    context: &AuthenticatedContext,
    invocation: &InvocationId,
    capability: &CapabilityId,
    decision_id: &str,
    policy_ids: &[String],
    policy_digest: &str,
    provider_artifact_sha256: Option<&str>,
    authorized_by: &PrincipalId,
    set: &ConstraintSet,
    outcome: InvocationOutcome,
    provider_failure: Option<&BrokerHostError>,
    duration_ms: u64,
    error: Option<String>,
    error_detail: Option<ProviderFailureDetail>,
    http_calls: Vec<HttpCallEvidence>,
    storage_scope_commitment: Option<StorageScopeCommitment>,
    storage: Option<StorageEvidence>,
) -> AuditEvent {
    AuditEvent::Execution {
        invocation: invocation.clone(),
        principal: Some(context.principal().clone()),
        actor: Some(context.actor().clone()),
        via: context.via().cloned(),
        attested_subject: context.attested_subject().cloned(),
        capability: capability.clone(),
        secret: set
            .constraints
            .secret_use
            .as_ref()
            .map(|secret| secret.secret.clone()),
        secret_sink: set
            .constraints
            .secret_use
            .as_ref()
            .map(|secret| secret.sink),
        provider: Some(set.provider.clone()),
        authorized_by: Some(authorized_by.clone()),
        decision_id: decision_id.to_owned(),
        policy_ids: policy_ids.to_vec(),
        policy_digest: Some(policy_digest.to_owned()),
        provider_artifact_sha256: provider_artifact_sha256.map(str::to_owned),
        effect: set.effect,
        risk: set.risk,
        outcome,
        exit_status: provider_failure.and_then(provider_execution_exit_status),
        duration_ms,
        error,
        error_detail,
        error_cause: provider_failure.and_then(|failure| {
            if let BrokerHostError::Invoke { source, .. }
            | BrokerHostError::Instantiate { source, .. } = failure
            {
                Some(dekopon_core::bounded_display(&source.root_cause()))
            } else {
                None
            }
        }),
        http_calls,
        storage_scope_commitment,
        storage,
    }
}

#[must_use]
pub fn broker_stopping() -> ProviderFailureDetail {
    ProviderFailureDetail::new(
        "broker-stopping",
        "The broker is restarting and ended this command. Part of it may have happened, so check before you run it again.",
    )
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn provider_failure_detail(error: &BrokerHostError) -> Option<ProviderFailureDetail> {
    match error {
        BrokerHostError::Storage { .. } => error.workspace_failure_detail(),
        BrokerHostError::ProviderFailure { stderr, .. } => {
            Some(ProviderFailureDetail::new("provider-exit", stderr))
        }
        BrokerHostError::HostCallRejected {
            reason: dekopon_broker_host::HostCallRejection::AssetCallRejected(detail),
            ..
        } => Some(ProviderFailureDetail::new(
            detail.code.as_str(),
            &detail.message,
        )),
        BrokerHostError::BrokerStopping => Some(broker_stopping()),
        BrokerHostError::AssetOverBudget => Some(ProviderFailureDetail::new(
            "asset-storage",
            "The broker ran out of asset storage or byte budget. Try a smaller output or ask the operator to free space.",
        )),
        BrokerHostError::AssetInput { source } => Some(ProviderFailureDetail::new(
            "asset-input",
            &source.to_string(),
        )),
        BrokerHostError::HostCallRejected {
            reason:
                dekopon_broker_host::HostCallRejection::Http(
                    dekopon_broker_host::PolicyViolation::RedirectRefused,
                ),
            ..
        } => Some(ProviderFailureDetail::new(
            "redirect-refused",
            "signed download redirect refused",
        )),
        BrokerHostError::HostCallRejected {
            reason:
                dekopon_broker_host::HostCallRejection::Http(
                    dekopon_broker_host::PolicyViolation::ByteLimit(Some(exceeded)),
                ),
            ..
        } => Some(ProviderFailureDetail::new(
            exceeded.key.as_str(),
            &exceeded.to_string(),
        )),
        _ => None,
    }
}

fn provider_execution_exit_status(error: &BrokerHostError) -> Option<std::num::NonZeroU8> {
    match error {
        BrokerHostError::ProviderFailure { .. } => provider_exit_status(error),
        BrokerHostError::PeerDisconnected
        | BrokerHostError::BrokerStopping
        | BrokerHostError::AssetOverBudget
        | BrokerHostError::AssetInput { .. }
        | BrokerHostError::NoProviders
        | BrokerHostError::InvalidLimit { .. }
        | BrokerHostError::AuthorizationExceedsHostLimit { .. }
        | BrokerHostError::InvalidHttpAuthorization
        | BrokerHostError::InvalidSecretAuthorization { .. }
        | BrokerHostError::SecretAuthorizationExceedsHttp
        | BrokerHostError::SecretCredentialMismatch
        | BrokerHostError::StorageDisabled
        | BrokerHostError::MissingStorageGrant
        | BrokerHostError::UnexpectedStorageGrant
        | BrokerHostError::StorageGrantMismatch
        | BrokerHostError::Storage { .. }
        | BrokerHostError::HttpConfiguration { .. }
        | BrokerHostError::Engine { .. }
        | BrokerHostError::Store { .. }
        | BrokerHostError::Linker { .. }
        | BrokerHostError::InvalidArtifactSize { .. }
        | BrokerHostError::InvalidArtifactDigest
        | BrokerHostError::ArtifactTooLarge { .. }
        | BrokerHostError::ArtifactSizeMismatch { .. }
        | BrokerHostError::ArtifactDigestMismatch { .. }
        | BrokerHostError::ProviderIdentityMismatch { .. }
        | BrokerHostError::ArtifactMetadata { .. }
        | BrokerHostError::CompiledArtifactMissing { .. }
        | BrokerHostError::CompiledArtifact { .. }
        | BrokerHostError::CacheMaintenance { .. }
        | BrokerHostError::PrecompileWorker { .. }
        | BrokerHostError::MemoryBudgetExhausted { .. }
        | BrokerHostError::Compile { .. }
        | BrokerHostError::Instantiate { .. }
        | BrokerHostError::DescribeUsedHostImport { .. }
        | BrokerHostError::ConflictingProviders { .. }
        | BrokerHostError::InvalidCommandRun { .. }
        | BrokerHostError::UnknownCommandWord { .. }
        | BrokerHostError::MissingCommandExport { .. }
        | BrokerHostError::CommandExportSignature { .. }
        | BrokerHostError::CommandInputTooLarge { .. }
        | BrokerHostError::RunCommand { .. }
        | BrokerHostError::RunCommandUsedHostImport { .. }
        | BrokerHostError::Describe { .. }
        | BrokerHostError::InvalidManifest { .. }
        | BrokerHostError::Manifest { .. }
        | BrokerHostError::UnknownCapability { .. }
        | BrokerHostError::AuthorizedProviderMismatch { .. }
        | BrokerHostError::ProviderDoesNotImplement { .. }
        | BrokerHostError::InputNotObject { .. }
        | BrokerHostError::SerializeInput { .. }
        | BrokerHostError::InputTooLarge { .. }
        | BrokerHostError::OutputTooLarge { .. }
        | BrokerHostError::Timeout { .. }
        | BrokerHostError::HostCallRejected { .. }
        | BrokerHostError::StorageCallRejected { .. }
        | BrokerHostError::Invoke { .. }
        | BrokerHostError::StdioAdmission { .. } => None,
    }
}

/// Marks a span red with its reason. `otel.status_description` alone turns an exported span
/// red, so it is written only here, for a fault, never for a refusal, a limit or an exit code.
fn mark_fault(span: &tracing::Span, reason: &str) {
    span.record("otel.status_code", "error");
    span.record("otel.status_description", reason);
}

fn host_error_is_fault(error: &BrokerHostError) -> bool {
    use dekopon_storage_host::StorageHostError;
    match error {
        BrokerHostError::ProviderFailure { .. }
        | BrokerHostError::BrokerStopping
        | BrokerHostError::AuthorizationExceedsHostLimit { .. }
        | BrokerHostError::InvalidHttpAuthorization
        | BrokerHostError::InvalidSecretAuthorization { .. }
        | BrokerHostError::SecretAuthorizationExceedsHttp
        | BrokerHostError::SecretCredentialMismatch
        | BrokerHostError::StorageDisabled
        | BrokerHostError::MissingStorageGrant
        | BrokerHostError::UnexpectedStorageGrant
        | BrokerHostError::StorageGrantMismatch
        | BrokerHostError::HttpConfiguration { .. }
        | BrokerHostError::AssetOverBudget
        | BrokerHostError::MemoryBudgetExhausted { .. }
        | BrokerHostError::CommandInputTooLarge { .. }
        | BrokerHostError::InputTooLarge { .. }
        | BrokerHostError::OutputTooLarge { .. }
        | BrokerHostError::Storage {
            source: StorageHostError::QuotaExceeded,
        }
        | BrokerHostError::StorageCallRejected {
            reason: StorageRejection::Class(StorageFailureClass::Quota) | StorageRejection::Disabled,
            ..
        } => false,
        BrokerHostError::HostCallRejected { reason, .. } => reason.is_fault(),
        BrokerHostError::StorageCallRejected {
            reason:
                StorageRejection::Class(
                    StorageFailureClass::Timeout
                    | StorageFailureClass::Corrupt
                    | StorageFailureClass::Denied
                    | StorageFailureClass::Io,
                )
                | StorageRejection::Interface,
            ..
        }
        | BrokerHostError::Storage { .. }
        | BrokerHostError::PeerDisconnected
        | BrokerHostError::AssetInput { .. }
        | BrokerHostError::NoProviders
        | BrokerHostError::InvalidLimit { .. }
        | BrokerHostError::Engine { .. }
        | BrokerHostError::Store { .. }
        | BrokerHostError::Linker { .. }
        | BrokerHostError::InvalidArtifactSize { .. }
        | BrokerHostError::InvalidArtifactDigest
        | BrokerHostError::ArtifactTooLarge { .. }
        | BrokerHostError::ArtifactSizeMismatch { .. }
        | BrokerHostError::ArtifactDigestMismatch { .. }
        | BrokerHostError::ProviderIdentityMismatch { .. }
        | BrokerHostError::ArtifactMetadata { .. }
        | BrokerHostError::CompiledArtifactMissing { .. }
        | BrokerHostError::CompiledArtifact { .. }
        | BrokerHostError::CacheMaintenance { .. }
        | BrokerHostError::PrecompileWorker { .. }
        | BrokerHostError::Compile { .. }
        | BrokerHostError::Instantiate { .. }
        | BrokerHostError::DescribeUsedHostImport { .. }
        | BrokerHostError::ConflictingProviders { .. }
        | BrokerHostError::InvalidCommandRun { .. }
        | BrokerHostError::UnknownCommandWord { .. }
        | BrokerHostError::MissingCommandExport { .. }
        | BrokerHostError::CommandExportSignature { .. }
        | BrokerHostError::RunCommand { .. }
        | BrokerHostError::RunCommandUsedHostImport { .. }
        | BrokerHostError::Describe { .. }
        | BrokerHostError::InvalidManifest { .. }
        | BrokerHostError::Manifest { .. }
        | BrokerHostError::UnknownCapability { .. }
        | BrokerHostError::AuthorizedProviderMismatch { .. }
        | BrokerHostError::ProviderDoesNotImplement { .. }
        | BrokerHostError::InputNotObject { .. }
        | BrokerHostError::SerializeInput { .. }
        | BrokerHostError::Timeout { .. }
        | BrokerHostError::Invoke { .. }
        | BrokerHostError::StdioAdmission { .. } => true,
    }
}

fn provider_exit_status(error: &BrokerHostError) -> Option<std::num::NonZeroU8> {
    if let BrokerHostError::ProviderFailure { status, .. } = error {
        std::num::NonZeroU8::new(*status)
    } else if let BrokerHostError::HostCallRejected {
        reason:
            dekopon_broker_host::HostCallRejection::Http(
                dekopon_broker_host::PolicyViolation::RedirectRefused,
            ),
        ..
    } = error
    {
        std::num::NonZeroU8::new(3)
    } else {
        None
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DecisionMaterial<'a> {
    invocation: &'a InvocationId,
    trace: TraceId,
    principal: &'a PrincipalId,
    actor: &'a Actor,
    via: Option<&'a PrincipalId>,
    attested_subject: Option<&'a Subject>,
    capability: &'a CapabilityId,
    #[serde(skip_serializing_if = "Option::is_none")]
    secret_use: Option<&'a SecretUseProposal>,
    provider: Option<&'a ProviderId>,
    authorized_by: &'a PrincipalId,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    policy_ids: &'a [String],
    policy_digest: &'a str,
    constraints: Option<&'a ExecutionConstraints>,
    allowed: bool,
    reason: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    space: Option<&'a SpaceDecision>,
}

fn decision_evidence_digest(label: &str, value: &impl Serialize) -> Result<String, BrokerError> {
    evidence_digest(label, value).map_err(|source| BrokerError::DecisionEvidence { source })
}

fn http_calls_digest(calls: &[HttpCallEvidence]) -> String {
    evidence_digest("http-calls", &calls).expect("HTTP call evidence serializes")
}

fn evidence_digest(label: &str, value: &impl Serialize) -> Result<String, serde_json::Error> {
    Ok(digest_parts(
        EVIDENCE_HASH_DOMAIN,
        &[label.as_bytes(), &[0], &serde_json::to_vec(value)?],
    ))
}

fn digest_parts(domain: &[u8], parts: &[&[u8]]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(domain);
    for part in parts {
        hasher.update(part);
    }
    format!("sha256:{}", hex_bytes(&hasher.finalize()))
}

fn is_record_id(id: &str) -> bool {
    id.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

fn hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(HEX[usize::from(byte >> 4)]));
        output.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    output
}

fn duration_millis(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn invocation_error(error: &BrokerHostError) -> String {
    if let BrokerHostError::HostCallRejected {
        reason:
            dekopon_broker_host::HostCallRejection::Http(
                dekopon_broker_host::PolicyViolation::HostCallLimit {
                    max_requests: Some(limit),
                },
            ),
        ..
    } = error
    {
        let requests = if *limit == 1 { "request" } else { "requests" };
        return format!(
            "the grant allows {limit} HTTP {requests} in one call and this needed more. A smaller request may fit. If it doesn't, an operator has to raise the limit."
        );
    }
    public_host_error(error).to_owned()
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn public_host_error(error: &BrokerHostError) -> &'static str {
    match error {
        error if error.is_fuel_exhausted() => "provider-fuel-exhausted",
        BrokerHostError::AuthorizationExceedsHostLimit { .. }
        | BrokerHostError::InvalidHttpAuthorization
        | BrokerHostError::StorageDisabled
        | BrokerHostError::MissingStorageGrant
        | BrokerHostError::UnexpectedStorageGrant
        | BrokerHostError::StorageGrantMismatch
        | BrokerHostError::InvalidSecretAuthorization { .. }
        | BrokerHostError::SecretAuthorizationExceedsHttp
        | BrokerHostError::SecretCredentialMismatch
        | BrokerHostError::HttpConfiguration { .. } => "authorization-constraint",
        BrokerHostError::UnknownCapability { .. }
        | BrokerHostError::ProviderDoesNotImplement { .. }
        | BrokerHostError::UnknownCommandWord { .. } => "capability-unavailable",
        // These startup-only variants are named explicitly rather than wildcarded, so a future
        // variant can never be silently misclassified here.
        BrokerHostError::ConflictingProviders { .. }
        | BrokerHostError::MissingCommandExport { .. }
        | BrokerHostError::CommandExportSignature { .. }
        | BrokerHostError::InvalidArtifactSize { .. }
        | BrokerHostError::InvalidArtifactDigest
        | BrokerHostError::ArtifactTooLarge { .. }
        | BrokerHostError::ArtifactSizeMismatch { .. }
        | BrokerHostError::ArtifactDigestMismatch { .. }
        | BrokerHostError::ProviderIdentityMismatch { .. } => "provider-configuration",
        BrokerHostError::MemoryBudgetExhausted { .. } => "host-memory-budget",
        BrokerHostError::AssetOverBudget => "over-budget",
        BrokerHostError::AuthorizedProviderMismatch { .. } => "authorized-provider-mismatch",
        BrokerHostError::AssetInput { .. }
        | BrokerHostError::InputNotObject { .. }
        | BrokerHostError::SerializeInput { .. }
        | BrokerHostError::InputTooLarge { .. }
        | BrokerHostError::CommandInputTooLarge { .. } => "invalid-input",
        BrokerHostError::OutputTooLarge { .. } => "invalid-provider-output",
        BrokerHostError::RunCommand { .. }
        | BrokerHostError::RunCommandUsedHostImport { .. }
        | BrokerHostError::InvalidCommandRun { .. } => "command-rewrite-failed",
        BrokerHostError::Timeout { .. } => "provider-timeout",
        BrokerHostError::PeerDisconnected => "peer-disconnected",
        BrokerHostError::BrokerStopping => "broker-stopping",
        BrokerHostError::HostCallRejected { reason, .. } => reason.label(),
        BrokerHostError::StorageCallRejected { reason, .. } => match reason {
            StorageRejection::Class(StorageFailureClass::Quota) => "storage-quota",
            StorageRejection::Class(StorageFailureClass::Timeout) => "storage-timeout",
            StorageRejection::Class(StorageFailureClass::Corrupt) => "storage-corrupt",
            StorageRejection::Class(StorageFailureClass::Denied | StorageFailureClass::Io)
            | StorageRejection::Disabled
            | StorageRejection::Interface => "storage-io",
        },
        BrokerHostError::Storage { source } => match source {
            dekopon_storage_host::StorageHostError::QuotaExceeded => "storage-quota",
            dekopon_storage_host::StorageHostError::Busy => "storage-busy",
            dekopon_storage_host::StorageHostError::Timeout => "storage-timeout",
            dekopon_storage_host::StorageHostError::Corrupt { .. }
            | dekopon_storage_host::StorageHostError::CorruptLayout { .. } => "storage-corrupt",
            _ => "storage-io",
        },
        BrokerHostError::Invoke { .. } => "provider-trap",
        BrokerHostError::ProviderFailure { .. } => "provider-failure",
        BrokerHostError::StdioAdmission { .. } => "invalid-input",
        BrokerHostError::NoProviders
        | BrokerHostError::InvalidLimit { .. }
        | BrokerHostError::Engine { .. }
        | BrokerHostError::Store { .. }
        | BrokerHostError::Linker { .. }
        | BrokerHostError::ArtifactMetadata { .. }
        | BrokerHostError::CompiledArtifact { .. }
        | BrokerHostError::CompiledArtifactMissing { .. }
        | BrokerHostError::CacheMaintenance { .. }
        | BrokerHostError::PrecompileWorker { .. }
        | BrokerHostError::Compile { .. }
        | BrokerHostError::Instantiate { .. }
        | BrokerHostError::DescribeUsedHostImport { .. }
        | BrokerHostError::Describe { .. }
        | BrokerHostError::InvalidManifest { .. }
        | BrokerHostError::Manifest { .. } => "broker-host-failure",
    }
}

pub struct WorkspaceCarry {
    pub from: String,
    pub moved_at: std::time::SystemTime,
    pub threads: Vec<String>,
}

#[derive(Debug, Error)]
pub enum CarryError {
    #[error("the attestation does not admit this workspace carry: {0}")]
    Refused(&'static str),
    #[error("workspace carry did not complete: {}", .0.category())]
    Task(dekopon_core::TaskOutcome),
    #[error(
        "workspace carry stopped at storage.fs {}: {} against {}, needed {} more",
        .0.limit.label(),
        .0.used,
        .0.cap,
        .0.requested
    )]
    Quota(QuotaRefusal),
    #[error("workspace carry failed: {0:?}")]
    Failed(Failure),
}

impl CarryError {
    // A fault, a closing host or a race can clear; a name or file type the destination refuses
    // or a panic comes back on every attempt.
    #[must_use]
    pub const fn may_pass(&self) -> bool {
        match self {
            Self::Task(outcome) => matches!(outcome, dekopon_core::TaskOutcome::Cancelled),
            Self::Failed(failure) => matches!(
                failure,
                Failure::Io
                    | Failure::Closed
                    | Failure::NotFound
                    | Failure::AlreadyExists
                    | Failure::NotEmpty
            ),
            Self::Refused(_) | Self::Quota(_) => false,
        }
    }
}

pub struct OutputSpool {
    pub name: String,
    pub source: std::fs::File,
    pub bytes: u64,
}

fn quota_text(refusal: &QuotaRefusal) -> String {
    let QuotaRefusal {
        limit,
        used,
        cap,
        requested,
    } = *refusal;
    let label = limit.label();
    match limit {
        QuotaLimit::FreeDisk => format!(
            "the disk is nearly full: storage.fs.{label} leaves {used} bytes free, floor {cap}, needed {requested} more"
        ),
        QuotaLimit::PoolBytes
        | QuotaLimit::PoolFiles
        | QuotaLimit::FileBytes
        | QuotaLimit::TotalBytes => format!(
            "the workspace is full: storage.fs.{label} used {used} of {cap}, needed {requested} more"
        ),
    }
}

#[derive(Debug, Error)]
pub enum SpoolError {
    #[error("this agent can't read the workspace")]
    Unreadable,
    #[error("the attestation does not admit this spool")]
    AttestationRefused,
    #[error("only an agent's chat conversation has a workspace to spool into")]
    NotAnAgentChat,
    #[error("this conversation has no workspace")]
    Absent,
    #[error("the spool write did not complete: {}", .0.category())]
    Task(dekopon_core::TaskOutcome),
    #[error("{}", quota_text(.0))]
    Quota(QuotaRefusal),
    #[error("the spool write failed: {0}")]
    Failed(WorkspaceError),
}

#[derive(Debug, Error)]
pub enum BrokerError {
    #[error("chat memory is unavailable")]
    MemoryUnavailable,
    #[error("chat memory input is invalid")]
    InvalidMemoryInput,
    #[error("broker storage authority failed")]
    Storage {
        #[source]
        source: dekopon_storage_host::StorageHostError,
    },
    #[error("broker storage materialization did not complete")]
    StorageTask {
        #[source]
        source: dekopon_core::TaskOutcome,
    },
    #[error("broker could not create constrained authorization")]
    Authorization {
        #[source]
        source: AuthorizationError,
    },
    #[error("broker could not serialize bounded decision evidence")]
    DecisionEvidence {
        #[source]
        source: serde_json::Error,
    },
}

impl BrokerError {
    #[must_use]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub const fn storage_failure_code(&self) -> Option<&'static str> {
        let source = match self {
            Self::Storage { source } => source,
            Self::StorageTask { .. } => return Some("storage-io"),
            _ => return None,
        };
        Some(match source {
            dekopon_storage_host::StorageHostError::QuotaExceeded
            | dekopon_storage_host::StorageHostError::Arithmetic => "storage-quota",
            dekopon_storage_host::StorageHostError::Busy => "storage-busy",
            dekopon_storage_host::StorageHostError::Timeout => "storage-timeout",
            dekopon_storage_host::StorageHostError::Corrupt { .. }
            | dekopon_storage_host::StorageHostError::CorruptLayout { .. } => "storage-corrupt",
            _ => "storage-io",
        })
    }

    #[must_use]
    pub fn storage_namespace_reset(&self) -> bool {
        matches!(self, Self::Storage { source } if source.namespace_reset())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod egress_tests;

fn storage_scope_permits(context: &AuthenticatedContext, set: &ConstraintSet) -> bool {
    match set
        .constraints
        .storage
        .as_ref()
        .map(|storage| storage.scope)
    {
        Some(StorageScope::Space) => context.space.is_some(),
        Some(StorageScope::Agent | StorageScope::Instance) => context.space.is_none(),
        Some(StorageScope::PrivateConversation | StorageScope::SharedConversation) | None => true,
    }
}
