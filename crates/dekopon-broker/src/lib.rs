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
pub use access::{ClosedLogins, LoginProblem, SessionAccess, ToolAccess};
pub use dekopon_policy::{Access, ChatPartition, RequestError, Unknown};
mod credentials;
mod egress;
mod login_help;
mod logins;
mod memories;
use logins::LoginNaming;
pub use memories::{MemoryConfig, MemoryOwner, MemoryProblem};
mod question;
mod signed_login;
pub use signed_login::SignedLogin;
mod vm_preconditions;
pub use vm_preconditions::{IssuedToken, VmLoginError, is_exact_https_origin};
use vm_preconditions::{LoginAccess, NamedSite};

pub use credentials::{
    AgentCredentials, BoundCapability, CredentialAccess, CredentialListing, CredentialProblem,
    CredentialRole, CredentialRow, CredentialWarning, LoginGap, ProviderCredentials,
    UncredentialedRow, UnnamedCall,
};
use credentials::{CommandKind, CommandLogin};
pub use egress::{
    CookieEntry, CookieSet, EgressError, EgressHeaderValue, EgressProfile, EgressProfileMaterial,
    EgressPush, EgressReturn, PushedToken, TokenTarget,
};
use logins::{LoginDesk, LoginUse, credential_failure, drns};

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
        SecretSinkKind::AwsSigV4 | SecretSinkKind::VmPrecondition | SecretSinkKind::Nothing => {
            Ok(())
        }
    }
}

use async_trait::async_trait;
use dekopon_broker_host::{
    BoundCredential, BrokerHostError, BrokerProviderRegistry, CommandRunOutcome, HostLogins,
    HttpCallEvidence, ProviderCapability, ProviderManifest, StorageRejection, UnusableLogin,
};
use dekopon_broker_protocol::gateway_control::{
    ConfirmedKey, MAIL_WHO_OPERATION, MODELS_OPERATION, Scope,
};
pub use dekopon_broker_protocol::{
    Attestation, AvailableCapability, ChatScopeClaim, ChatTransportKind, Conversation,
    ConversationKind, ConversationKindMatch, ConversationMatch, ConversationMatchProblem,
    DeliveryIdentity, InvocationRequest, RouteKind, Trigger,
};
use dekopon_capability::{
    AuthorizationError, ChatSlot, ChatSlotValues, ContinuityPolicy, EffectKind,
    ExecutionConstraints, HttpConstraints, HttpConstraintsError, InvocationOutcome,
    InvocationResult, ProposedInvocation, SecretUseGrant, StorageAccess, StorageConstraints,
    StorageInterface, StorageIsolation, StorageRetention, StorageScope, broker::AuthorizationGate,
};
use dekopon_concurrency::{Mutex, offload};
use dekopon_core::github::{
    DELIVER_WAKE_CAPABILITY, FOLLOW_CAPABILITY, FOLLOW_COMMENTS_CAPABILITY, SUBSCRIBE_CAPABILITY,
    WakeEvent,
};
use dekopon_core::{
    Actor, AgentId, AttestedSubject, CapabilityId, InvocationId, MemoryName, PrincipalId,
    PrincipalKind, ProviderFailureDetail, ProviderId, Redacted, RiskLevel, SecretBytes, SecretDrn,
    SecretSinkKind, SecretUse, SecretUseForm, Subject, SubjectKind, SubjectScope,
};
pub use dekopon_policy::{
    AGENT_PROMPT_ACTION, Handling, PolicyBuildError, PolicyEngine, PolicyWorld,
    RESERVED_POLICY_ID_PREFIX,
};
use dekopon_policy::{
    PolicyContext, PolicyConversation, PolicyDecision, PolicyRequest, PolicyTarget, SecretSelection,
};
pub use dekopon_storage_host::Carried;
use dekopon_storage_host::{
    AttestedConversation, Failure, PoolCarry, PoolIdentity, PoolIsolation, QuotaLimit,
    QuotaRefusal, RetentionPolicies, StorageEvidence, StorageFailureClass, StorageGrantPreparation,
    StorageGrantRequest, StorageLimit, StorageScopeCommitment, WorkspaceError,
};
pub use question::ForeignCapability;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use tracing::Instrument as _;

const MAX_POLICY_SCOPE_ENTRIES: usize = 64;
const POLICY_STACK_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_SECRET_BINDINGS: usize = 1024;

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ChatMemory {
    pub continuity_policy: ContinuityPolicy,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    comment: Option<dekopon_core::github::PullRequestRef>,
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
            comment: None,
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
            comment: None,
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

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ConstraintSet {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub egress_profile: Option<EgressProfile>,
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
    memories: BTreeMap<MemoryName, memories::Memory>,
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
            ..Self::default()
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
    ) -> Result<RetentionPolicies, BrokerBuildError> {
        if self.sets.len() > maximum {
            return Err(BrokerBuildError::TooManyConstraintSets {
                count: self.sets.len(),
                maximum,
            });
        }
        self.validate_storage_namespaces()?;
        let retention = self.retention_policies()?;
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
        Ok(retention)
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
            if set.takes_memory() {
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
        self.keep_memories(&mut policies);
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
        }
        if conflicts.is_empty() {
            Ok(())
        } else {
            Err(BrokerBuildError::ConflictingStorageNamespaces { conflicts })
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

    #[must_use]
    pub fn grant(&self) -> SecretUseGrant {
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

    fn secret_use(&self) -> Option<SecretUse> {
        let form = match self.sink {
            SecretSinkKind::HttpBearer => SecretUseForm::HttpBearer,
            SecretSinkKind::HttpBasic => SecretUseForm::HttpBasic {
                username: self.basic_username.clone()?,
            },
            SecretSinkKind::HttpBot => SecretUseForm::HttpBot,
            SecretSinkKind::HttpHeader => SecretUseForm::HttpHeader,
            SecretSinkKind::AwsSigV4
            | SecretSinkKind::VmPrecondition
            | SecretSinkKind::VmEgressProfile
            | SecretSinkKind::Nothing => return None,
        };
        Some(SecretUse {
            secret: self.secret.clone(),
            form,
        })
    }

    const fn sends_nothing(&self) -> bool {
        match self.sink {
            SecretSinkKind::Nothing => true,
            SecretSinkKind::HttpBearer
            | SecretSinkKind::HttpBasic
            | SecretSinkKind::HttpBot
            | SecretSinkKind::HttpHeader
            | SecretSinkKind::AwsSigV4
            | SecretSinkKind::VmPrecondition
            | SecretSinkKind::VmEgressProfile => false,
        }
    }
}

#[derive(Clone)]
pub struct SecretMaterial {
    bytes: SecretBytes,
    chatgpt_account: Option<Redacted<String>>,
    signing: Option<(ConfirmedKey, SignedLogin)>,
}

impl SecretMaterial {
    #[must_use]
    pub fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes: SecretBytes::new(bytes),
            chatgpt_account: None,
            signing: None,
        }
    }

    #[must_use]
    pub fn signed(key: ConfirmedKey, login: SignedLogin) -> Self {
        Self {
            signing: Some((key, login)),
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

    // A resolver whose `resolve` returns `SecretMaterial::signed` returns the same login here.
    fn signed_login(&self, _secret: &SecretDrn) -> Option<&SignedLogin> {
        None
    }

    fn site_issuer(
        &self,
        _entry: &SecretDrn,
        _secret: &SecretDrn,
        _context: &AuthenticatedContext,
    ) -> Option<dekopon_broker_host::SiteIssuer> {
        None
    }

    // Every slot of a command passes this before any of them is signed.
    fn check_vm_site(
        &self,
        _entry: &SecretDrn,
        _slot: &dekopon_core::VmPrecondition,
    ) -> Result<(), VmLoginError> {
        Err(VmLoginError::Unavailable)
    }

    async fn vm_login(
        &self,
        _entry: &SecretDrn,
        _slot: &dekopon_core::VmPrecondition,
        _context: &AuthenticatedContext,
    ) -> Result<IssuedToken, VmLoginError> {
        Err(VmLoginError::Unavailable)
    }

    fn vm_sites(&self, _secret: &SecretDrn) -> Option<String> {
        None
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

impl From<LoginFailure> for UnusableLogin {
    fn from(failure: LoginFailure) -> Self {
        Self {
            code: "secret-resolution",
            detail: Some(failure.detail()),
        }
    }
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
            binding
                .validate()
                .map_err(|source| BrokerBuildError::InvalidSecretBinding {
                    binding: binding.binding_id.clone(),
                    source,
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
                    | SecretSinkKind::AwsSigV4
                    | SecretSinkKind::VmPrecondition
                    | SecretSinkKind::Nothing => true,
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

    fn vm_binding(
        &self,
        capability: &CapabilityId,
        requested: &SecretDrn,
    ) -> Option<&SecretUseBinding> {
        self.binding_for_sink(
            capability,
            self.entry(requested)?,
            SecretSinkKind::VmPrecondition,
        )
    }

    fn entry(&self, requested: &SecretDrn) -> Option<&SecretDrn> {
        self.drns()
            .find(|name| *name == requested)
            .or_else(|| self.drns().find(|name| name.role(requested).is_some()))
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

    fn policy_target(
        &self,
        capability: &CapabilityId,
        memory: Option<&MemoryName>,
    ) -> PolicyTarget {
        match memory {
            None => PolicyTarget::Capability {
                capability: capability.clone(),
                provider: self.provider.clone(),
                effect: self.effect,
                risk: self.risk,
            },
            Some(memory) => PolicyTarget::Memory {
                memory: memory.clone(),
                capability: capability.clone(),
                effect: self.effect,
                risk: self.risk,
            },
        }
    }

    fn available_in(&self, context: &AuthenticatedContext) -> bool {
        storage_scope_permits(context, self)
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

fn take_wake_event(
    capability: &CapabilityId,
    input: &mut serde_json::Value,
) -> Result<Option<WakeEvent>, Refusal> {
    if !matches!(
        capability.as_str(),
        SUBSCRIBE_CAPABILITY
            | FOLLOW_COMMENTS_CAPABILITY
            | FOLLOW_CAPABILITY
            | DELIVER_WAKE_CAPABILITY
    ) {
        return Ok(None);
    }
    let Some(fields) = input.as_object() else {
        return Err(unevaluated_refusal("invalid-wake-target"));
    };
    if fields.is_empty() && capability.as_str() != FOLLOW_COMMENTS_CAPABILITY {
        return Ok(None);
    }
    // The target belongs to the broker's decision. The gateway-actions component takes no input.
    let target = std::mem::replace(input, serde_json::json!({}));
    let event = if matches!(
        capability.as_str(),
        SUBSCRIBE_CAPABILITY | FOLLOW_COMMENTS_CAPABILITY
    ) {
        serde_json::from_value(target).map(WakeEvent::Numbered)
    } else {
        serde_json::from_value(target)
    };
    event.map(Some).map_err(|error| {
        dekopon_core::warn_event!(event: "broker_policy_context_failed", class: "wake-target", error: &error);
        unevaluated_refusal("invalid-wake-target")
    })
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
        comment: context.comment.clone(),
        event: None,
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
    #[error("constraint sets declare {} conflicting storage namespace(s): {}", conflicts.len(),
        conflicts.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    ConflictingStorageNamespaces { conflicts: Vec<NamespaceConflict> },
    #[error("memories are invalid: {}",
        problems.iter().map(ToString::to_string).collect::<Vec<_>>().join("; "))]
    InvalidMemories { problems: Vec<MemoryProblem> },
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
        memory: Option<MemoryName>,
        secrets: Vec<SecretDrn>,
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
    retention: RetentionPolicies,
    registry: BrokerProviderRegistry,
    policy: Arc<PolicyEngine>,
    policy_digest: String,
    constraints: ConstraintCatalog,
    secrets: SecretCatalog,
    identities: IdentityDirectory,
    broker_principal: PrincipalId,
    gate: AuthorizationGate,
    chat_memory: ChatMemory,
    console_smoke_nonce: [u8; 16],
    warned_unmapped: Mutex<BTreeSet<Subject>>,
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

fn granted_help(page: &mut String, owner: &ProviderManifest, granted: &BTreeSet<&CapabilityId>) {
    if !page.contains("[if ") {
        return;
    }
    let mut visible = String::with_capacity(page.len());
    for line in page.split_inclusive('\n') {
        if let Some((prefix, rest)) = line.split_once("[if ")
            && (prefix.is_empty() || prefix.starts_with(' '))
            && let Some((name, text)) = rest.split_once("] ")
            && let Some(cap) = owner.capabilities.iter().find(|cap| {
                cap.id
                    .as_str()
                    .strip_prefix(owner.id.as_str())
                    .and_then(|id| id.strip_prefix('.'))
                    == Some(name)
            })
        {
            if granted.contains(&cap.id) {
                visible.push_str(prefix);
                visible.push_str(text);
            } else if prefix.is_empty() {
                // A title covers the rest of the page even when the SDK prepends a usage error.
                break;
            }
        } else {
            visible.push_str(line);
        }
    }
    *page = visible;
}

fn append_help_line(page: &mut String, line: &str) {
    if !page.is_empty() && !page.ends_with('\n') {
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
        let retention = constraints.validate(&registry, limits.max_constraint_sets)?;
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
                retention,
                policy_digest: policy.digest().to_owned(),
                policy: Arc::new(policy),
                constraints,
                secrets: SecretCatalog::empty(),
                identities,
                broker_principal,
                gate: AuthorizationGate::new(),
                chat_memory: ChatMemory::default(),
                console_smoke_nonce,
                warned_unmapped: Mutex::new("broker.warned_unmapped", BTreeSet::new()),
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
        self.retention.clone()
    }

    #[must_use]
    pub fn chat_memory(&self) -> ChatMemory {
        self.chat_memory
    }

    #[must_use]
    pub fn with_chat_memory(mut self, memory: ChatMemory) -> Self {
        self.chat_memory = memory;
        self
    }

    pub fn authorize_invocation(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        memory: Option<&MemoryName>,
    ) -> Result<CapabilityDecision, Refusal> {
        self.authorize_with_event(context, capability, memory, None)
    }

    fn authorize_request(
        &self,
        context: &AuthenticatedContext,
        request: &mut InvocationRequest,
    ) -> Result<CapabilityDecision, Refusal> {
        let event = take_wake_event(&request.capability, &mut request.input)?;
        self.authorize_with_event(context, &request.capability, request.memory.as_ref(), event)
    }

    fn authorize_with_event(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        memory: Option<&MemoryName>,
        event: Option<WakeEvent>,
    ) -> Result<CapabilityDecision, Refusal> {
        // This check is the actual enforcement under Leniency::Tolerant, not just defense in
        // depth; never weaken it into an assertion or fold it into the policy decision, or an
        // unrouted but policy-anticipated capability would stop being denied.
        let Some(mut set) = self.constraints.get(capability).cloned() else {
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
        let opened = self.named_memory(context, capability, &set, memory)?;
        let decision =
            self.authorize_capability(context, set.policy_target(capability, memory), event);
        if !decision.allowed {
            let refusal = decided_refusal(decision, "policy-denied");
            return Err(match opened {
                Some(_) => self.memory_closed(context, capability, memory, refusal),
                None => refusal,
            });
        }
        if let (Some(opened), Some(storage)) = (opened, set.constraints.storage.as_mut()) {
            opened.open_in(storage);
        }
        Ok(CapabilityDecision {
            set,
            policy_ids: decision.policy.determining_policy_ids,
            slots,
            space: decision.space,
            errors_present: decision.policy.errors_present,
        })
    }

    pub(crate) fn bind_secret_use(
        &self,
        context: &AuthenticatedContext,
        capability: &CapabilityId,
        decision: &mut CapabilityDecision,
        secret_use: Option<&SecretUse>,
        naming: LoginNaming,
    ) -> Result<(), Refusal> {
        let Some(secret_use) = secret_use else {
            decision.set.constraints.secret_use = None;
            return Ok(());
        };
        let selected = self.select_secret(context.actor(), capability, secret_use);
        if let Some(selected) = &selected {
            let span = tracing::Span::current();
            span.record("secret", secret_use.secret.as_str());
            span.record("secret.selection", selected.selection.as_str());
        }
        let mut denied = None;
        let mut denial = None;
        let mut closed = BTreeSet::new();
        let mut check = |secret: &SecretDrn, selected: Option<&credentials::SelectedSecret<'_>>| {
            let Some(selected) = selected else {
                return LoginAccess::Refused;
            };
            let binding = selected.binding;
            let evaluated = self.authorize_secret_sink(
                context,
                capability,
                &decision.set,
                (secret, binding.sink),
                selected.selection,
            );
            decision.errors_present |= evaluated.errors_present;
            merge_space_decision(&mut decision.space, evaluated.space);
            decision
                .policy_ids
                .extend(evaluated.policy.determining_policy_ids);
            if evaluated.policy.allowed {
                return LoginAccess::Open;
            }
            denied = Some(evaluated.github_denial);
            PolicyDenial::merge(&mut denial, evaluated.denial);
            closed.insert(secret.clone());
            if binding.secret.family_prefix().is_some() {
                LoginAccess::RoleRefused
            } else {
                LoginAccess::Refused
            }
        };
        let access = check(&secret_use.secret, selected.as_ref());
        let refused = match (access, naming) {
            (LoginAccess::Open, _) => None,
            (LoginAccess::Refused | LoginAccess::RoleRefused, LoginNaming::Named) => {
                Some(self.unusable_login(context, capability, secret_use))
            }
            (LoginAccess::Refused | LoginAccess::RoleRefused, LoginNaming::Unnamed) => {
                Some(dekopon_broker_host::LOGIN_CLOSED.to_owned())
            }
        };
        let detail = if let SecretUseForm::VmPreconditions { preconditions } = &secret_use.form {
            vm_preconditions::Failures::check(refused, preconditions, |login| {
                let selected = self
                    .secrets
                    .vm_binding(capability, &login.secret)
                    .and_then(|binding| self.select_binding(context.actor(), capability, binding));
                check(&login.secret, selected.as_ref())
            })
            .detail(preconditions)
        } else {
            let end = match naming {
                LoginNaming::Named => ".",
                LoginNaming::Unnamed => "",
            };
            refused.map(|sentence| {
                logins::told(
                    dekopon_broker_host::SECRET_DENIED,
                    capability,
                    sentence + end,
                )
            })
        };
        decision.policy_ids.sort();
        decision.policy_ids.dedup();
        if let Some(selected) = selected.filter(|_| access == LoginAccess::Open && detail.is_none())
        {
            let mut grant = self.secrets.grant(selected.binding);
            grant.secret = secret_use.secret.clone();
            decision.set.constraints.secret_use = Some(grant);
            return Ok(());
        }
        Err(Refusal {
            detail: detail.map(Box::new),
            secrets: closed.into_iter().collect(),
            evaluation: denied.map(|github_denial| {
                Box::new(PolicyEvaluation {
                    denial,
                    errors_present: decision.errors_present,
                    cause: None,
                    space: decision.space.clone(),
                    github_denial,
                })
            }),
            ..determined_refusal(
                dekopon_broker_host::SECRET_DENIED,
                decision.policy_ids.clone(),
            )
        })
    }

    fn authorize_capability(
        &self,
        context: &AuthenticatedContext,
        target: PolicyTarget,
        event: Option<WakeEvent>,
    ) -> EvaluatedDecision {
        #[cfg(test)]
        tests::CAPABILITY_CHECKS.with(|checks| checks.set(checks.get() + 1));
        let request = PolicyRequest {
            principal: context.principal().clone(),
            target,
            context: PolicyContext {
                event,
                ..policy_context(context)
            },
        };
        Self::evaluate(
            &self.policy,
            request,
            None,
            context.space.as_ref(),
            context.chat_scope().and_then(|scope| scope.github.as_ref()),
        )
    }

    fn request_policy(
        &self,
        context: &AuthenticatedContext,
        target: PolicyTarget,
    ) -> RequestPolicy {
        RequestPolicy {
            engine: Arc::clone(&self.policy),
            request: PolicyRequest {
                principal: context.principal().clone(),
                target,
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
                    denial: None,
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
            denial: None,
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
                denial: PolicyDenial::of(&asker),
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
                PolicyDenial::merge(&mut pass.denial, PolicyDenial::of(&verdict));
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
            PolicyDenial::merge(&mut result.denial, pass.denial);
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
                .targets(context, capability, set)
                .into_iter()
                .any(|target| match capability.as_str() {
                    SUBSCRIBE_CAPABILITY | FOLLOW_COMMENTS_CAPABILITY | FOLLOW_CAPABILITY => {
                        self.could_follow(context, &target)
                    }
                    DELIVER_WAKE_CAPABILITY if self.could_follow(context, &target) => true,
                    _ => self.authorize_capability(context, target, None).allowed,
                })
    }

    fn could_follow(&self, context: &AuthenticatedContext, target: &PolicyTarget) -> bool {
        let facts = policy_context(context);
        if facts.via.is_none() || facts.agent.is_none() {
            return false;
        }
        let github = context.chat_scope().and_then(|scope| scope.github.as_ref());
        let Ok(contexts) = policy_contexts(&facts, github) else {
            return false;
        };
        contexts.into_iter().all(|(facts, _)| {
            std::iter::once(context.principal()).chain(context.space.as_ref()).all(|principal| {
                match self.policy.could_follow(PolicyRequest {
                    principal: principal.clone(),
                    target: target.clone(),
                    context: facts.clone(),
                }) {
                    Ok(possible) => possible,
                    Err(error) => {
                        dekopon_core::warn_event!(event: "broker_policy_context_failed", class: "event-preview", error: &error);
                        false
                    }
                }
            })
        })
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
        self.command_word_help_for(&words, &authorized, Some(context.actor()))
    }

    fn command_word_help_for(
        &self,
        words: &[String],
        authorized: &[(&CapabilityId, &ConstraintSet)],
        actor: Option<&Actor>,
    ) -> BTreeMap<String, String> {
        let mut all = self.registry.command_word_help();
        let mut pages = words
            .iter()
            .filter_map(|word| all.remove_entry(word))
            .collect::<BTreeMap<_, _>>();
        let granted = authorized.iter().map(|(id, _)| *id).collect();
        for manifest in self.registry.manifests() {
            if !manifest
                .command_names()
                .any(|word| pages.contains_key(word))
            {
                continue;
            }
            let missing = missing_grant_line(manifest, &granted);
            // Read from the agent's list and never the person's, so a speaker change keeps the prompt cache.
            let logins = self
                .lists_picks(actor, &manifest.id)
                .then_some(login_help::LISTS_LOGINS);
            for word in manifest.command_names() {
                if let Some(page) = pages.get_mut(word) {
                    granted_help(page, manifest, &granted);
                    for line in missing.as_deref().into_iter().chain(logins) {
                        append_help_line(page, line);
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
        reachable
            .into_iter()
            .filter(|provider| {
                context.chat_scope().is_some() || !storage_providers.contains(provider)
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
                    self.report_inspection_refusal(
                        &refusal,
                        peer,
                        claim.subjects.name(),
                        &claim.agent,
                    );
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
        let only_help = matches!(argv, [only] if only == "--help");
        let argv = target.argv(argv);
        let typed = word;
        let (word, argv) = (target.word, argv.as_ref());
        let sets = || {
            owner
                .capabilities
                .iter()
                .filter_map(|capability| self.constraints.get(&capability.id))
        };
        let context = attested.as_ref().map_or(peer, |(context, _)| context);
        let granted =
            |capability: &&ProviderCapability| self.capability_granted(context, &capability.id);
        let mut remaining = owner.capabilities.iter();
        let mut first_grant = None;
        let reachable = if context.chat_scope().is_none()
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
        // A provider with no help page may read `--help` as work to do.
        if only_help && matches!(&outcome, CommandRunOutcome::Proposed { .. }) {
            return Ok(CommandRunOutcome::Rendered {
                stdout: String::new(),
                stderr: format!("{typed}: help is unavailable\n"),
                status: 2,
            });
        }
        if let Some(first) = first_grant
            && let CommandRunOutcome::Rendered {
                stdout,
                stderr,
                status,
            } = &mut outcome
        {
            let help = *status == 0
                && !stdout.is_empty()
                && argv
                    .iter()
                    .any(|arg| matches!(arg.as_str(), "--help" | "-h" | "help"));
            if !help && !stderr.contains("[if ") {
                return Ok(outcome);
            }
            let authorized = std::iter::once(first)
                .chain(remaining.filter(granted))
                .map(|capability| &capability.id)
                .collect();
            granted_help(stderr, owner, &authorized);
            if !help {
                return Ok(outcome);
            }
            granted_help(stdout, owner, &authorized);
            for line in [
                missing_grant_line(owner, &authorized),
                self.held_logins(context, typed, &authorized),
            ]
            .into_iter()
            .flatten()
            {
                append_help_line(stdout, &line);
            }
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
        let help = self.command_word_help_for(&words, &authorized, Some(context.actor()));
        (self.available_capabilities(&authorized), words, help)
    }

    fn available_capabilities(
        &self,
        authorized: &[(&CapabilityId, &ConstraintSet)],
    ) -> Vec<AvailableCapability> {
        let mut capabilities = authorized
            .iter()
            .filter_map(|(capability_id, set)| {
                let (_, manifest_capability) = self.registry.capability(capability_id)?;
                let mut capability = manifest_capability.clone();
                capability.effect = set.effect;
                capability.risk = set.risk;
                Some(AvailableCapability {
                    provider: set.provider.clone(),
                    capability,
                })
            })
            .collect::<Vec<_>>();
        capabilities.sort_by(|left, right| left.capability.id.cmp(&right.capability.id));
        capabilities
    }

    #[must_use]
    pub fn resolve_writer(
        &self,
        grant: Option<&AttestorGrant>,
        writer: &AttestedSubject,
    ) -> dekopon_broker_protocol::WriterResolution {
        use dekopon_broker_protocol::WriterResolution;
        if writer.name().kind() != SubjectKind::GithubUser
            || writer.name().id() == "ghost"
            || !grant.is_some_and(|grant| grant.permits(writer))
        {
            return WriterResolution::Refused;
        }
        match self.identities.resolve_attested(writer) {
            Err(split) => {
                dekopon_core::warn_event!(
                    event: "broker_subject_split", class: "split-identity",
                    subject = %writer, principal = %split.name_principal,
                    id_principal = %split.id_principal
                );
                WriterResolution::Refused
            }
            Ok(Some(principal))
                if writer.id_form().and_then(|id| self.identities.resolve(id))
                    == Some(principal)
                    && self.identities.principal_kind(principal) == PrincipalKind::Person =>
            {
                WriterResolution::Mapped {
                    principal: principal.clone(),
                }
            }
            Ok(Some(_)) => WriterResolution::Refused,
            Ok(None) => WriterResolution::Unmapped,
        }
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
        ),
        Refusal,
    > {
        let Some(claim) = attestation else {
            return Ok(self.capability_view(peer));
        };
        let (context, refusal) = self.resolve_context(peer, grant, claim);
        if let Some(refusal) = refusal {
            self.report_inspection_refusal(&refusal, peer, claim.subjects.name(), &claim.agent);
            return Err(refusal);
        }
        Ok(self.capability_view(&context))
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
                self.report_inspection_refusal(&refusal, peer, claim.subjects.name(), &claim.agent);
                return Some(ungranted_word(word));
            }
            attested = context;
            &attested
        } else {
            peer
        };
        let granted = |id: &CapabilityId| self.capability_granted(context, id);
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
        // The invocation refuses a memory itself, with the names open here and an audit record.
        if self
            .constraints
            .get(capability)
            .is_some_and(ConstraintSet::takes_memory)
        {
            return None;
        }
        alternatives.sort_unstable();
        let reason = format!(
            "dekopon-shell: {word}: {capability} isn't granted in this chat. Granted here: {}. `{word} --help` shows command syntax.",
            alternatives.join(", ")
        );
        Some(
            dekopon_broker_protocol::pre_execution_denial(capability.as_str(), reason, |id| {
                alternatives.contains(&id)
            }) + "\n",
        )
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
        Some(
            self.capabilities(&context)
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
        request: InvocationRequest,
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

    fn workspace_isolations(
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
            self.report_inspection_refusal(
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
            self.report_inspection_refusal(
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
        let destination = if let Some(comment) = &claim.comment {
            if !claim.scope.as_ref().is_some_and(|scope| {
                matches!(scope.trigger, Trigger::Wake | Trigger::Job)
                    && scope.kind != ChatTransportKind::Github
                    && (comment.destination.name().principal_kind() != PrincipalKind::Space
                        || space_subject(scope).as_ref() == Some(comment.destination.name()))
                    && scope.github.is_none()
                    && scope.delivery.is_none()
                    && scope.participant.is_none()
                    && scope.transport.as_str() != CONSOLE_SMOKE_TRANSPORT
            }) || !grant.permits(&comment.destination)
                || !matches!(self.resolve_writer(Some(grant), &claim.subjects),
                    dekopon_broker_protocol::WriterResolution::Mapped { principal } if principal == comment.principal)
            {
                return (refused(), Some(unevaluated_refusal("attestation-denied")));
            }
            comment.destination.name()
        } else {
            claim.subjects.name()
        };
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
            let mut refusal = unevaluated_refusal(UNMAPPED_SUBJECT_REASON);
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
                if !scope.conversation.is_canonical_for(scope.kind, destination) {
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
                        || scope.delivery.as_ref().map(DeliveryIdentity::as_str)
                            != Some(batch.lead().delivery.as_str())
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
        context.comment = claim.comment.as_ref().map(|origin| origin.target.clone());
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

    fn report_inspection_refusal(
        &self,
        refusal: &Refusal,
        peer: &AuthenticatedContext,
        subject: &Subject,
        agent: &AgentId,
    ) {
        macro_rules! report {
            ($event:ident) => {
                dekopon_core::$event!(
                    event: "broker_capabilities_refused",
                    class: refusal.reason,
                    policy_ids = ?refusal.policy_ids,
                    policy.denial = refusal.policy_denial().map(PolicyDenial::label),
                    policy.forbid_ids = refusal.policy_denial().and_then(PolicyDenial::forbids),
                    subject = %subject,
                    agent = %agent,
                    via = %peer.principal()
                )
            };
        }
        if refusal.reason == UNMAPPED_SUBJECT_REASON && !self.first_unmapped(subject) {
            report!(info_event);
        } else {
            report!(warn_event);
        }
    }

    fn first_unmapped(&self, subject: &Subject) -> bool {
        let mut warned = self.warned_unmapped.lock();
        if warned.contains(subject) {
            return false;
        }
        // Strangers choose these names, so the set is emptied when full instead of growing.
        if warned.len() >= MAX_WARNED_UNMAPPED {
            warned.clear();
        }
        warned.insert(subject.clone())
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

    fn prepare_storage_grant(
        &self,
        context: &AuthenticatedContext,
        request: &InvocationRequest,
        set: &ConstraintSet,
    ) -> Result<Option<StorageGrantPreparation>, BrokerError> {
        let Some(storage) = &set.constraints.storage else {
            return Ok(None);
        };
        let scope = context
            .chat_scope()
            .ok_or(BrokerError::StorageUnavailable)?;
        let agent = match context.actor() {
            Actor::Agent { agent } => agent,
            Actor::Human { .. } | Actor::Service { .. } => {
                return Err(BrokerError::StorageUnavailable);
            }
        };
        let agent = request
            .memory
            .as_ref()
            .and_then(|name| self.constraints.memories.get(name)?.agent())
            .unwrap_or(agent)
            .clone();
        let host = self
            .registry
            .storage_host()
            .ok_or(BrokerError::StorageUnavailable)?;
        let grant_request = StorageGrantRequest::new(
            request.id.clone(),
            request.capability.clone(),
            set.provider.clone(),
            storage.interface,
            storage.access,
            storage.scope,
            agent,
            scope.kind.to_string(),
            scope.transport.to_string(),
            scope.conversation.id.clone(),
            scope.conversation.key(),
        )
        .with_shared_namespace(storage.namespace.clone())
        .with_workspace(
            scope.level.unwrap_or_default(),
            storage.isolation,
            scope.conversation.thread.clone(),
        )
        .with_principal(context.principal().clone())
        .with_memory(request.memory.clone())
        .with_space_key(context.space_binding().map(|binding| binding.key));
        host.prepare_grant(grant_request)
            .map(Some)
            .map_err(|source| BrokerError::Storage { source })
    }

    async fn invoke_inner(
        &self,
        context: &AuthenticatedContext,
        mut request: InvocationRequest,
        refusal: Option<Refusal>,
        assets: dekopon_broker_host::asset::AssetInputs,
        outputs: &mut dekopon_broker_host::asset::AssetOutputs,
    ) -> Result<InvocationResult, BrokerError> {
        let name = request.memory.as_ref();
        let authorize = tracing::info_span!(
            "broker.authorize",
            invocation = %request.id,
            agent = actor_id(context.actor()),
            capability = %request.capability,
            subject = tracing::field::Empty,
            via = tracing::field::Empty,
            trigger = tracing::field::Empty,
            outcome = tracing::field::Empty,
            policy.errors_present = tracing::field::Empty,
            memory = name.map(MemoryName::as_str),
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
        let proposal = request.secret_use.take();
        let sites = vm_preconditions::named_sites(proposal.as_ref());
        let authorized = authorize.in_scope(|| {
            if let Some(refusal) = refusal {
                authorize.record("outcome", refusal.reason);
                let named = proposal.and_then(|proposal| proposal.named().ok());
                return ControlFlow::Break(self.deny(
                    context,
                    &request,
                    named.as_ref(),
                    &sites,
                    refusal,
                ));
            }
            // Before the decision: a denial still records the defaulted secret it refused.
            let (login, secret_use) = self.command_login(context, &request.capability, proposal);
            let mut decision = match self.authorize_request(context, &mut request) {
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
                    return ControlFlow::Break(self.deny(
                        context,
                        &request,
                        secret_use.as_ref(),
                        &sites,
                        refusal,
                    ));
                }
            };
            let bound = self.bind_login(
                context,
                &request.capability,
                secret_use.as_ref(),
                &login,
                &mut decision,
            );
            authorize.record("policy.errors_present", decision.errors_present);
            if let Err(refusal) = bound {
                authorize.record("outcome", refusal.reason);
                if let Some(secrets) = drns(&refusal.secrets) {
                    authorize.record("secret", secrets);
                }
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
                return ControlFlow::Break(self.deny(
                    context,
                    &request,
                    secret_use.as_ref(),
                    &sites,
                    refusal,
                ));
            }
            authorize.record("outcome", "allowed");
            ControlFlow::Continue((decision, login, secret_use))
        });
        let (decision, login, secret_use) = match authorized {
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
            context, request, secret_use, &sites, set, login, policy_ids, slots, space, assets,
            outputs,
        )
        .instrument(execute)
        .await
    }

    fn deny(
        &self,
        context: &AuthenticatedContext,
        request: &InvocationRequest,
        secret_use: Option<&SecretUse>,
        sites: &[NamedSite],
        refusal: Refusal,
    ) -> InvocationResult {
        let Refusal {
            reason,
            wire,
            detail,
            policy_ids,
            secrets,
            evaluation,
            ..
        } = refusal;
        let secrets = match secret_use {
            Some(secret_use) if secrets.is_empty() => vec![secret_use.secret.clone()],
            Some(_) | None => secrets,
        };
        let mut authority = decision_authority(
            context,
            self.identities.principal_kind(context.principal()),
            evaluation
                .as_ref()
                .and_then(|evaluation| evaluation.space.clone()),
        );
        authority.denial = evaluation
            .as_ref()
            .and_then(|evaluation| evaluation.denial.clone());
        authority.github_denial = evaluation
            .as_ref()
            .and_then(|evaluation| evaluation.github_denial.clone());
        let decision = AuditEvent::Decision {
            authority,
            invocation: request.id.clone(),
            principal: Some(context.principal().clone()),
            actor: Some(context.actor().clone()),
            via: context.via().cloned(),
            attested_subject: context.attested_subject().cloned(),
            capability: request.capability.clone(),
            memory: request.memory.clone(),
            secrets,
            secret_sink: secret_use.map(SecretUse::sink),
            provider: None,
            authorized_by: Some(self.broker_principal.clone()),
            decision_id: format!("deny-{}", request.id),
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
        };
        emit_invocation_decision(&decision, sites);
        InvocationResult {
            invocation: request.id.clone(),
            outcome: InvocationOutcome::Denied,
            exit_status: None,
            error: Some(wire.to_owned()),
            detail: detail.map(|value| *value),
            usage: None,
        }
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
        let (chat, agent) = signed_login::chat_agent(context)?;
        let provider = [MAIL_WHO_OPERATION, MODELS_OPERATION]
            .contains(&&*operation)
            .then(|| self.constraints.get(capability))
            .flatten()
            .map(|set| set.provider.clone());
        let scope = Scope {
            principal: context.principal().clone(),
            subject: context.attested_subject()?.clone(),
            agent: agent.clone(),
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
        secret_use: Option<&SecretUse>,
        grant: Option<&SecretUseGrant>,
    ) -> Result<Option<BoundCredential>, CredentialFailure> {
        let Some(secret_use) = secret_use else {
            return Ok(None);
        };
        let grant = grant.ok_or(CredentialFailure::Binding)?;
        if let SecretUseForm::VmPreconditions { preconditions } = &secret_use.form {
            return self
                .resolve_preconditions(context, invocation, capability, grant, preconditions)
                .await
                .map(Some);
        }
        let secret = &secret_use.secret;
        let unusable = |source| CredentialFailure::material(secret, source);
        let entry = self
            .secrets
            .entry(secret)
            .ok_or(CredentialFailure::Binding)?;
        if let Some(issue) = self.secrets.resolver.site_issuer(entry, secret, context) {
            return BoundCredential::site_bearer(grant, issue)
                .map(Some)
                .map_err(unusable);
        }
        let SecretMaterial {
            bytes,
            chatgpt_account,
            signing,
        } = self
            .secrets
            .resolver
            .resolve(secret)
            .await
            .map_err(|source| CredentialFailure::resolution(secret, source))?;
        if let Some((key, login)) = signing {
            let caller = self.attested_caller(
                context,
                invocation,
                capability,
                (grant, &secret_use.form),
                &login,
            )?;
            return Ok(Some(caller.credential(key, grant)));
        }
        let credential = match secret_use.sink() {
            SecretSinkKind::HttpBearer => BoundCredential::secret_bearer(bytes, grant),
            SecretSinkKind::HttpBasic => BoundCredential::secret_basic(bytes, grant),
            SecretSinkKind::HttpBot => BoundCredential::secret_bot(bytes, grant),
            SecretSinkKind::HttpHeader => BoundCredential::secret_header(bytes, grant),
            SecretSinkKind::Nothing
            | SecretSinkKind::AwsSigV4
            | SecretSinkKind::VmPrecondition
            | SecretSinkKind::VmEgressProfile => {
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
        set: &ConstraintSet,
        policy_ids: &[String],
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
            outcome: InvocationOutcome::Failed,
            exit_status: None,
            error: Some(reason.to_owned()),
            detail,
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
        request: InvocationRequest,
        secret_use: Option<SecretUse>,
        sites: &[NamedSite],
        set: ConstraintSet,
        login: CommandLogin<'_>,
        policy_ids: Vec<String>,
        slots: ChatSlotValues,
        space: Option<SpaceDecision>,
        assets: dekopon_broker_host::asset::AssetInputs,
        outputs: &mut dekopon_broker_host::asset::AssetOutputs,
    ) -> Result<InvocationResult, BrokerError> {
        // Deliberately non-mutating here: the authorization decision must be recorded before
        // materialize can create a namespace or update lifecycle state.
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
        let kind = CommandKind::of(secret_use.as_ref());
        let decision_id = format!("allow-{}", request.id);
        let invocation_id = request.id.clone();
        let trace = request.trace_parent.trace();
        let capability = request.capability.clone();
        let memory = request.memory;
        let proposal = ProposedInvocation::new(
            request.id,
            request.capability,
            context.actor().clone(),
            trace,
            request.input,
        )
        .with_secret_use(secret_use);
        let request_authorizer = set.constraints.http.as_ref().map(|_| {
            let policy =
                self.request_policy(context, set.policy_target(&capability, memory.as_ref()));
            let principal = context.principal().clone();
            let actor = context.actor().clone();
            let via = context.via().cloned();
            let subject = context.attested_subject().cloned();
            let provider = set.provider.clone();
            let broker_principal = self.broker_principal.clone();
            let policy_digest = self.policy_digest.clone();
            let invocation = invocation_id.clone();
            let capability = capability.clone();
            let memory = memory.clone();
            let authority = authority.clone();
            let sequence = std::sync::atomic::AtomicUsize::new(0);
            Arc::new(move |facts: dekopon_broker_host::HttpRequestFacts| {
                let ordinal = sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let decision_id = format!("http-{invocation}-{ordinal}");
                let result = policy.decide(policy_facts(facts));
                let mut authority = authority.clone();
                authority.space = result.space.clone();
                authority.denial = result.denial.clone();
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
                    memory: memory.clone(),
                    secrets: Vec::new(),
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
        let authorized = self
            .gate
            .authorize(proposal, set.provider.clone(), set.constraints.clone())
            .map_err(|source| BrokerError::Authorization { source })?;

        let decision = AuditEvent::Decision {
            authority,
            invocation: invocation_id.clone(),
            principal: Some(context.principal().clone()),
            actor: Some(context.actor().clone()),
            via: context.via().cloned(),
            attested_subject: context.attested_subject().cloned(),
            capability: capability.clone(),
            memory,
            secrets: authorized
                .proposal()
                .secret_use
                .iter()
                .map(|secret_use| secret_use.secret.clone())
                .collect(),
            secret_sink: authorized
                .proposal()
                .secret_use
                .as_ref()
                .map(SecretUse::sink),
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
        };
        emit_invocation_decision(&decision, sites);

        let egress = self.egress_decision(context, &capability, &set);
        if let Some(egress) = &egress {
            self.record_egress_decision(context, &invocation_id, &capability, egress);
            if !egress.decision.allowed {
                return Ok(self.fail_authorized_before_provider(
                    context,
                    &invocation_id,
                    &capability,
                    &decision_id,
                    &set,
                    &egress.decision.determining_policy_ids,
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
            match &login {
                // The desk resolves the login a request picks and hangs the egress push on it.
                CommandLogin::ByHost { .. } => return Ok(None),
                CommandLogin::Named
                | CommandLogin::Anonymous
                | CommandLogin::One { .. }
                | CommandLogin::LonePick(_)
                | CommandLogin::Unbound(_)
                | CommandLogin::NeedsName { .. }
                | CommandLogin::NeedsRunner { .. } => {}
            }
            let credential = self
                .resolve_credential(
                    context,
                    &invocation_id,
                    &capability,
                    authorized.proposal().secret_use.as_ref(),
                    authorized.constraints().secret_use.as_ref(),
                )
                .await?;
            self.attach_egress_push(
                &capability,
                egress.as_ref().map(|egress| egress.profile),
                credential,
            )
            .await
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
                let (refused, exit_status) = match &error {
                    CredentialFailure::Stopping => (
                        true,
                        provider_exit_status(&BrokerHostError::BrokerStopping, &[]),
                    ),
                    CredentialFailure::Binding => (true, None),
                    CredentialFailure::Preconditions(_)
                    | CredentialFailure::Resolution { .. }
                    | CredentialFailure::Material { .. }
                    | CredentialFailure::Egress(_) => (false, None),
                };
                let UnusableLogin { code, detail } = credential_failure(error, &invocation_id);
                if !refused {
                    mark_fault(&tracing::Span::current(), code);
                }
                let mut result = self.fail_authorized_before_provider(
                    context,
                    &invocation_id,
                    &capability,
                    &decision_id,
                    &set,
                    &policy_ids,
                    code,
                    detail,
                );
                result.exit_status = exit_status;
                return Ok(result);
            }
        };
        let provider_artifact_sha256 = self
            .registry
            .loaded_provider_metadata()
            .find(|metadata| metadata.manifest.id == set.provider)
            .map(|metadata| metadata.artifact_sha256);
        let (logins, desk) = match &login {
            CommandLogin::ByHost { bindings, listed } => {
                let (logins, requests) = HostLogins::queue(
                    bindings
                        .iter()
                        .map(|binding| self.secrets.grant(binding))
                        .collect(),
                );
                let desk = LoginDesk {
                    broker: self,
                    context,
                    invocation: &invocation_id,
                    capability: &capability,
                    set: &set,
                    defaults: bindings,
                    listed,
                    egress_profile: egress.as_ref().map(|egress| egress.profile),
                };
                (Some(logins), Some((desk, requests)))
            }
            CommandLogin::Named
            | CommandLogin::Anonymous
            | CommandLogin::One { .. }
            | CommandLogin::LonePick(_)
            | CommandLogin::Unbound(_)
            | CommandLogin::NeedsName { .. }
            | CommandLogin::NeedsRunner { .. } => (None, None),
        };
        let started = Instant::now();
        let invocation = self.registry.invoke_with_storage(
            authorized,
            credential,
            storage_grant,
            dekopon_broker_host::HttpInvocation {
                slots,
                authorizer: request_authorizer,
                logins,
            },
            assets,
        );
        let invocation = match desk {
            None => invocation.await,
            Some((desk, requests)) => tokio::select! {
                invocation = invocation => invocation,
                never = desk.serve(requests) => match never {},
            },
        };
        let duration_ms = duration_millis(started.elapsed());
        let execution = tracing::Span::current();
        let (result, audit_event) = match invocation {
            Ok(output) => {
                *outputs = output.assets;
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
                        outcome: InvocationOutcome::Succeeded,
                        exit_status: None,
                        error: None,
                        detail: (!output.stderr.is_empty())
                            .then(|| ProviderFailureDetail::new("provider-stderr", &output.stderr)),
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
                    // A login picked by host records its own refusal; one bound up front does here.
                    if let Some(host) = denial.unbound_login_host() {
                        self.record_unbound_grant(
                            &LoginUse {
                                context,
                                invocation: &invocation_id,
                                capability: &capability,
                                set: &set,
                                nth: 1,
                            },
                            &login,
                            host,
                        );
                    }
                    (
                        InvocationOutcome::Denied,
                        Some(self.denied_request(
                            context,
                            &capability,
                            &set,
                            (&login, kind),
                            denial,
                        )),
                    )
                } else {
                    (
                        InvocationOutcome::Failed,
                        provider_failure_detail(
                            &failure.error,
                            &failure.http_calls,
                            &failure.interrupted_stderr,
                        ),
                    )
                };
                let exit_status = provider_exit_status(&failure.error, &failure.http_calls);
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
                        outcome,
                        exit_status,
                        error: Some(invocation_error(&failure.error)),
                        detail,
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
}

const CHAT_REFUSAL: &str = "chat-attestation-denied";

const CONSOLE_SMOKE_TRANSPORT: &str = "console-smoke";
const CONSOLE_SMOKE_REFUSAL: &str = "console-smoke-claim-denied";
const CONSOLE_REAL_SCOPE_REASON: &str = "console-real-scope-denied";
pub const CONSOLE_REAL_SCOPE_REFUSAL: &str = "dekopon sandbox: console sessions cannot attest a real conversation; use `dekopon-console run`, which has its own, or ask the agent in that chat";
const UNMAPPED_SUBJECT_REASON: &str = "unmapped-subject";
const MAX_WARNED_UNMAPPED: usize = 1024;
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

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PolicyDenial {
    NoPermit,
    Forbid(Vec<String>),
}

impl PolicyDenial {
    fn of(decision: &PolicyDecision) -> Option<Self> {
        if decision.allowed || decision.errors_present {
            None
        } else if decision.determining_policy_ids.is_empty() {
            Some(Self::NoPermit)
        } else {
            Some(Self::Forbid(decision.determining_policy_ids.clone()))
        }
    }

    fn merge(previous: &mut Option<Self>, next: Option<Self>) {
        match (&mut *previous, next) {
            (_, None) | (Some(_), Some(Self::NoPermit)) => {}
            (Some(Self::Forbid(ids)), Some(Self::Forbid(more))) => {
                ids.extend(more);
                ids.sort();
                ids.dedup();
            }
            (None | Some(Self::NoPermit), next) => *previous = next,
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::NoPermit => "no permit matched",
            Self::Forbid(_) => "forbid",
        }
    }

    fn forbids(&self) -> Option<String> {
        match self {
            Self::NoPermit => None,
            Self::Forbid(ids) => joined(ids),
        }
    }
}

impl fmt::Display for PolicyDenial {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.label())?;
        if let Self::Forbid(ids) = self {
            write!(formatter, " {}", ids.join(", "))?;
        }
        Ok(())
    }
}

struct EvaluatedDecision {
    denial: Option<PolicyDenial>,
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
    denial: Option<PolicyDenial>,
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
        denial: None,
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
    pub detail: Option<Box<ProviderFailureDetail>>,
    pub policy_ids: Vec<String>,
    pub secrets: Vec<SecretDrn>,
    evaluation: Option<Box<PolicyEvaluation>>,
}

#[derive(Default)]
struct PolicyEvaluation {
    denial: Option<PolicyDenial>,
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
    #[must_use]
    pub fn policy_denial(&self) -> Option<&PolicyDenial> {
        self.evaluation.as_ref()?.denial.as_ref()
    }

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
        secrets: Vec::new(),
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
        secrets: Vec::new(),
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
        secrets: Vec::new(),
        detail: None,
        evaluation: None,
    }
}

fn decided_refusal(decision: EvaluatedDecision, denied: &'static str) -> Refusal {
    let reason = denial_reason(&decision, denied);
    Refusal {
        evaluation: Some(Box::new(PolicyEvaluation {
            denial: decision.denial,
            errors_present: decision.policy.errors_present,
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

fn emit_invocation_decision(event: &AuditEvent, sites: &[NamedSite]) {
    if sites.is_empty() {
        return emit_audit_event(event);
    }
    let (logins, sites): (Vec<_>, Vec<_>) = sites
        .iter()
        .map(|(login, site)| (login.as_str(), site.text()))
        .unzip();
    dekopon_telemetry::with_event_string_array("vm_login.secret", &logins, || {
        dekopon_telemetry::with_event_string_array("vm_login.site", &sites, || {
            emit_audit_event(event);
        });
    });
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
            memory,
            secrets,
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
                delivery.kind = authority.chat.as_ref().and_then(|chat| chat.delivery.as_ref().map(|_| chat.kind.to_string())),
                delivery.id = authority.chat.as_ref().and_then(|chat| chat.delivery.as_ref().map(DeliveryIdentity::as_str)),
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
                policy.denial = authority.denial.as_ref().map(PolicyDenial::label),
                policy.forbid_ids = authority.denial.as_ref().and_then(PolicyDenial::forbids),
                policy.error_ids = joined(policy_error_ids),
                policy.errors_present = policy_errors_present,
                decision.point = decision_point.as_str(),
                policy.digest = policy_digest.as_deref(),
                memory = memory.as_ref().map(MemoryName::as_str),
                secret = drns(secrets),
                secret.sink = secret_sink.as_ref().map(ToString::to_string),
                storage.scope_commitment = storage_scope_commitment.as_ref().map(StorageScopeCommitment::as_str),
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
                    storage.scope_commitment = storage_scope_commitment.as_ref().map(StorageScopeCommitment::as_str),
                    storage.evidence = storage.as_ref().and_then(rendered),
                },
                "broker.execution"
            );
        }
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

fn broker_stopping() -> ProviderFailureDetail {
    ProviderFailureDetail::new(
        dekopon_broker_protocol::ERROR_BROKER_STOPPING,
        "The broker is restarting and ended this command. Part of it may have happened, so check before you run it again.",
    )
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn provider_failure_detail(
    error: &BrokerHostError,
    http_calls: &[HttpCallEvidence],
    stderr: &str,
) -> Option<ProviderFailureDetail> {
    let interrupted = |mut message: String| {
        if !stderr.is_empty() {
            message.push('\n');
            message.push_str(stderr);
        }
        (!message.is_empty())
            .then(|| ProviderFailureDetail::new(public_host_error(error), &message))
    };
    match error {
        BrokerHostError::Invoke { .. } => interrupted(String::new()),
        error if error.is_fuel_exhausted() => interrupted(String::new()),
        BrokerHostError::MemoryBudgetExhausted { .. } => {
            let mut message = "The broker ran out of memory for this call.".to_owned();
            if http_calls.is_empty() {
                message.push_str(" This command sent no request itself.");
            } else if let Some(writes) = answered_writes(http_calls) {
                message.push(' ');
                message.push_str(&writes);
            }
            interrupted(message)
        }
        BrokerHostError::Timeout { .. } => {
            let pending = http_calls
                .iter()
                .rev()
                .filter(|call| call.status.is_none())
                .find_map(HttpCallEvidence::write_target)
                .map(|write| format!(
                    "The {write} got no answer in time, so it may have gone through. Check before trying again."
                ));
            let message = match (pending, answered_writes(http_calls)) {
                (Some(pending), Some(answered)) => format!("{pending} {answered}"),
                (Some(message), None) | (None, Some(message)) => message,
                (None, None) => {
                    "The command ran out of time. Its own web requests only read.".to_owned()
                }
            };
            interrupted(message)
        }
        BrokerHostError::Storage {
            source: dekopon_storage_host::StorageHostError::Limit(limit),
        }
        | BrokerHostError::StorageCallRejected {
            reason: StorageRejection::Limit { limit, .. },
            ..
        } => {
            let mut message = match limit {
                StorageLimit::FileBytes(bytes) | StorageLimit::NamespaceBytes(bytes) => format!(
                    "This command's storage is full: its limit is {bytes} bytes. Remove what isn't needed, or ask the operator to raise the limit."
                ),
                StorageLimit::RootBytes => {
                    "The storage all commands share is full. An operator has to make room."
                        .to_owned()
                }
                StorageLimit::ReadBytes(bytes) => format!(
                    "This call tried to read more than {bytes} bytes in one storage operation. Smaller parts fit."
                ),
                StorageLimit::WriteBytes(bytes) => format!(
                    "This call tried to write more than {bytes} bytes in one storage operation. Smaller parts fit."
                ),
                StorageLimit::OpenFiles => {
                    "Too many stored files are open right now. It may work in a moment.".to_owned()
                }
            };
            if let BrokerHostError::StorageCallRejected {
                reason: StorageRejection::Limit { saved: true, .. },
                ..
            } = error
            {
                message.push_str(" What it saved before this stays saved.");
            }
            Some(ProviderFailureDetail::new(
                public_host_error(error),
                &message,
            ))
        }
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
                    dekopon_broker_host::PolicyViolation::Login(failure),
                ),
            ..
        } => failure.detail.clone(),
        BrokerHostError::HostCallRejected {
            reason:
                dekopon_broker_host::HostCallRejection::Http(
                    dekopon_broker_host::PolicyViolation::WriteResponseTooLarge {
                        exceeded,
                        target,
                    },
                ),
            ..
        } => Some(ProviderFailureDetail::new(
            exceeded.key.as_str(),
            &format!(
                "{exceeded}. The {target} may have gone through. Sending it again could do it twice."
            ),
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

fn answered_writes(http_calls: &[HttpCallEvidence]) -> Option<String> {
    let writes = http_calls
        .iter()
        .filter(|call| call.status.is_some())
        .filter_map(HttpCallEvidence::write_target)
        .collect::<Vec<_>>();
    match writes.as_slice() {
        [] => None,
        [write] => Some(format!(
            "The {write} was sent and answered, so it may have gone through. Check before trying again."
        )),
        // Keep the advice ahead of a list whose middle may be cut.
        writes => Some(format!(
            "These were sent and answered, so they may have gone through. Check before trying again: {}.",
            writes.join(", ")
        )),
    }
}

fn provider_execution_exit_status(error: &BrokerHostError) -> Option<std::num::NonZeroU8> {
    if let BrokerHostError::ProviderFailure { status, .. } = error {
        std::num::NonZeroU8::new(*status)
    } else {
        None
    }
}

fn provider_exit_status(
    error: &BrokerHostError,
    calls: &[HttpCallEvidence],
) -> Option<std::num::NonZeroU8> {
    use dekopon_broker_host::{HostCallRejection::Http, PolicyViolation};
    use dekopon_storage_host::StorageHostError;
    let status = match error {
        BrokerHostError::Timeout { .. } | BrokerHostError::MemoryBudgetExhausted { .. }
            if calls.iter().any(HttpCallEvidence::is_write) =>
        {
            5
        }
        BrokerHostError::Timeout { .. } => 124,
        BrokerHostError::MemoryBudgetExhausted { .. } => 75,
        BrokerHostError::BrokerStopping
        | BrokerHostError::HostCallRejected {
            reason: Http(PolicyViolation::WriteResponseTooLarge { .. }),
            ..
        } => 5,
        BrokerHostError::HostCallRejected {
            reason: Http(PolicyViolation::RedirectRefused),
            ..
        } => 3,
        BrokerHostError::Storage {
            source: StorageHostError::Limit(StorageLimit::OpenFiles),
        }
        | BrokerHostError::StorageCallRejected {
            reason:
                StorageRejection::Limit {
                    limit: StorageLimit::OpenFiles,
                    ..
                },
            ..
        } => 75,
        BrokerHostError::ProviderFailure { .. }
        | BrokerHostError::PeerDisconnected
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
        | BrokerHostError::HostCallRejected { .. }
        | BrokerHostError::StorageCallRejected { .. }
        | BrokerHostError::Invoke { .. }
        | BrokerHostError::StdioAdmission { .. } => return provider_execution_exit_status(error),
    };
    std::num::NonZeroU8::new(status)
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
            source: StorageHostError::QuotaExceeded | StorageHostError::Limit(_),
        }
        | BrokerHostError::StorageCallRejected {
            reason:
                StorageRejection::Limit { .. }
                | StorageRejection::Class(StorageFailureClass::Quota)
                | StorageRejection::Disabled,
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
        BrokerHostError::MemoryBudgetExhausted { .. } => dekopon_broker_protocol::ERROR_HOST_MEMORY,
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
        BrokerHostError::BrokerStopping => dekopon_broker_protocol::ERROR_BROKER_STOPPING,
        BrokerHostError::HostCallRejected { reason, .. } => reason.label(),
        BrokerHostError::StorageCallRejected { reason, .. } => match reason {
            StorageRejection::Limit { .. }
            | StorageRejection::Class(StorageFailureClass::Quota) => "storage-quota",
            StorageRejection::Class(StorageFailureClass::Timeout) => "storage-timeout",
            StorageRejection::Class(StorageFailureClass::Corrupt) => "storage-corrupt",
            StorageRejection::Class(StorageFailureClass::Denied | StorageFailureClass::Io)
            | StorageRejection::Disabled
            | StorageRejection::Interface => "storage-io",
        },
        BrokerHostError::Storage { source } => match source {
            dekopon_storage_host::StorageHostError::Limit(_)
            | dekopon_storage_host::StorageHostError::QuotaExceeded => "storage-quota",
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
        | QuotaLimit::TotalBytes
        | QuotaLimit::ReclaimBudgetBytes => format!(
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
    #[error("storage needs an agent's chat and a configured storage root")]
    StorageUnavailable,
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
            | dekopon_storage_host::StorageHostError::Limit(_)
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
        Some(StorageScope::SharedConversation | StorageScope::Memory) | None => true,
    }
}
