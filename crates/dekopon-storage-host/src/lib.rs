//! ```compile_fail
//! use dekopon_storage_host::StorageGrant;
//!
//! fn fabricate() -> StorageGrant {
//!     StorageGrant { host_id: [0; 32] }
//! }
//! ```
//! ```compile_fail
//! use dekopon_storage_host::StorageGrant;
//! fn require_clone<T: Clone>() {}
//! fn main() { require_clone::<StorageGrant>(); }
//! ```
//! ```compile_fail
//! use dekopon_storage_host::StorageGrant;
//! use serde::Serialize;
//! fn require_serialize<T: Serialize>() {}
//! fn main() { require_serialize::<StorageGrant>(); }
//! ```
//! ```compile_fail
//! use dekopon_storage_host::StorageGrant;
//! use serde::de::DeserializeOwned;
//! fn require_deserialize<T: DeserializeOwned>() {}
//! fn main() { require_deserialize::<StorageGrant>(); }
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
use parking_lot::{Mutex, MutexGuard};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    fs::File,
    path::{Component, Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

pub use dekopon_capability::ContinuityPolicy;
use dekopon_capability::{
    ConversationLevel, StorageAccess, StorageInterface, StorageIsolation, StorageScope,
};
use dekopon_core::{AgentId, CapabilityId, InvocationId, PrincipalId, ProviderId, Subject};
use serde::{Deserialize, Serialize};
use thiserror::Error;

mod config;
mod fs_quota;
mod handle;
mod jsonl;
mod key;
mod layout;
mod namespace;
mod path_lock;
mod pool_identity;
mod quota;
mod sweep;
mod vfs;
mod workspace;
mod workspace_path;

pub use config::{StorageConfigError, StorageLimits};
pub use fs_quota::{
    FsConfig, OverrideMatch, PoolLimits, PoolOverride, PoolUsage, QuotaLimit, QuotaRefusal,
};
pub use handle::StorageHandle;
pub use jsonl::JsonlChunk;
pub use namespace::{StorageCopyError, copy_agent_database};
pub use path_lock::LockSnapshot;
pub use pool_identity::{AttestedConversation, PoolCarry, PoolIdentity, PoolIsolation};
pub use sweep::{RetentionPolicies, SweepSummary};
pub use vfs::{Durability, FileStat, OpenOptions};
pub use workspace::{
    Carried, CommitFilesError, DirEntry, EntryKind, EntryStat, Failure, FileWrite, Listing,
    MAX_LIST_ENTRIES, Pool, Spooled, StageFrom, StagedFile, WorkspaceError, WorkspaceFile,
    WorkspaceSession,
};

use key::{
    DOMAIN_AUDIT_SCOPE, DOMAIN_CONTENT, DOMAIN_DECISION_EVIDENCE, DOMAIN_NAMESPACE_PATH,
    DOMAIN_RECORD_ID, commitment, random_bytes, token,
};
use layout::{Layout, scan_root_usage, scan_usage, usage_with_directory_entry};
use namespace::{ContinuityOutcome, Namespace, NamespacePlan, Reset, deadline_after};
use quota::QuotaLedger;

const AGENT_SCOPE_VERSION: &str = "agent-v1";
const INSTANCE_SCOPE_VERSION: &str = "instance-v1";
const WORKSPACE_SCOPE_VERSION: &str = "workspace-v1";

fn agent_values(provider: String, agent: String) -> Vec<String> {
    vec![AGENT_SCOPE_VERSION.to_owned(), provider, agent]
}

fn instance_values(provider: String, agent: String, principal: String) -> Vec<String> {
    vec![
        INSTANCE_SCOPE_VERSION.to_owned(),
        provider,
        agent,
        principal,
    ]
}

fn namespace_token(values: &[String]) -> String {
    let fields = values.iter().map(String::as_bytes).collect::<Vec<_>>();
    token(DOMAIN_NAMESPACE_PATH, &fields)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContinuityCheck {
    Absent,
    DigestMismatch,
    SpaceBound,
    RoutingDependent,
    IdOnlySubject,
    NoCandidate,
}

impl ContinuityCheck {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Absent => "absent",
            Self::DigestMismatch => "digest-mismatch",
            Self::SpaceBound => "space-bound",
            Self::RoutingDependent => "routing-dependent",
            Self::IdOnlySubject => "id-only-subject",
            Self::NoCandidate => "no-candidate",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum UnprovenDisposition {
    #[default]
    Refuse,
    FreshEpoch,
}

pub enum LegacyContinuity {
    Unproven(ContinuityCheck),
    Candidates(Vec<Vec<u8>>),
}

pub enum MemoryContinuity {
    Relaxed,
    Paranoid {
        surface: Vec<u8>,
        legacy: LegacyContinuity,
        on_unproven: UnprovenDisposition,
    },
}

pub enum GrantContinuity {
    Relaxed,
    Paranoid { surface: Vec<u8> },
    Memory(MemoryContinuity),
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StorageScopeCommitment(String);

impl StorageScopeCommitment {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for StorageScopeCommitment {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("StorageScopeCommitment([REDACTED])")
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct StorageEvidence {
    pub operations: u64,
    pub syncs: u64,
    pub quota_denials: u64,
    pub read_bytes: u64,
    pub write_bytes: u64,
    pub evidence_commitment: String,
}

pub struct StorageGrantRequest {
    invocation: InvocationId,
    capability: CapabilityId,
    provider: ProviderId,
    interface: StorageInterface,
    access: StorageAccess,
    scope: StorageScope,
    agent: AgentId,
    subject: Subject,
    transport_kind: String,
    transport: String,
    channel: String,
    conversation: String,
    continuity: GrantContinuity,
    shared_namespace: Option<ProviderId>,
    space_key: Option<dekopon_core::SpaceKey>,
    principal: Option<PrincipalId>,
    level: ConversationLevel,
    isolation: StorageIsolation,
    thread: Option<String>,
}

impl fmt::Debug for StorageGrantRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("StorageGrantRequest([REDACTED])")
    }
}

impl StorageGrantRequest {
    #[expect(
        clippy::too_many_arguments,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub fn new(
        invocation: InvocationId,
        capability: CapabilityId,
        provider: ProviderId,
        interface: StorageInterface,
        access: StorageAccess,
        scope: StorageScope,
        agent: AgentId,
        subject: Subject,
        transport_kind: impl Into<String>,
        transport: impl Into<String>,
        channel: impl Into<String>,
        conversation: impl Into<String>,
        continuity: GrantContinuity,
    ) -> Self {
        Self {
            invocation,
            capability,
            provider,
            interface,
            access,
            scope,
            agent,
            subject,
            transport_kind: transport_kind.into(),
            transport: transport.into(),
            channel: channel.into(),
            conversation: conversation.into(),
            continuity,
            shared_namespace: None,
            space_key: None,
            principal: None,
            level: ConversationLevel::Thread,
            isolation: StorageIsolation::Shared,
            thread: None,
        }
    }

    #[must_use]
    pub fn with_workspace(
        mut self,
        level: ConversationLevel,
        isolation: StorageIsolation,
        thread: Option<String>,
    ) -> Self {
        self.level = level;
        self.isolation = isolation;
        self.thread = thread;
        self
    }

    fn pool_identity(&self) -> PoolIdentity {
        PoolIdentity::new(
            self.agent.as_str(),
            self.level,
            match self.isolation {
                StorageIsolation::Shared => PoolIsolation::Shared,
                StorageIsolation::Provider => PoolIsolation::Provider(self.provider.clone()),
            },
            &AttestedConversation {
                transport_kind: self.transport_kind.clone(),
                transport: self.transport.clone(),
                channel: self.channel.clone(),
                thread: self.thread.clone(),
            },
        )
    }

    #[must_use]
    pub fn with_shared_namespace(mut self, namespace: Option<ProviderId>) -> Self {
        self.shared_namespace = namespace;
        self
    }

    #[must_use]
    pub fn with_space_key(mut self, key: Option<dekopon_core::SpaceKey>) -> Self {
        self.space_key = key;
        self
    }

    #[must_use]
    pub fn with_principal(mut self, principal: PrincipalId) -> Self {
        self.principal = Some(principal);
        self
    }

    pub(crate) fn scope_values(&self) -> Vec<String> {
        if self.interface == StorageInterface::Workspace {
            return std::iter::once(WORKSPACE_SCOPE_VERSION.to_owned())
                .chain(self.pool_identity().components())
                .collect();
        }
        let provider = self
            .shared_namespace
            .as_ref()
            .unwrap_or(&self.provider)
            .to_string();
        let agent = self.agent.to_string();
        match self.scope {
            StorageScope::PrivateConversation => vec![
                provider,
                agent,
                self.subject.canonical(),
                self.transport_kind.clone(),
                self.transport.clone(),
                self.channel.clone(),
                self.conversation.clone(),
            ],
            StorageScope::SharedConversation => vec![
                "shared-conversation-v1".to_owned(),
                provider,
                agent,
                self.transport_kind.clone(),
                self.transport.clone(),
                self.channel.clone(),
                self.conversation.clone(),
            ],
            StorageScope::Agent => agent_values(provider, agent),
            StorageScope::Instance => instance_values(
                provider,
                agent,
                self.principal
                    .as_ref()
                    .map_or_else(String::new, ToString::to_string),
            ),
            StorageScope::Space => vec![
                "space-v1".to_owned(),
                provider,
                self.space_key.as_ref().map_or_else(String::new, |key| {
                    key.encode()
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect()
                }),
            ],
        }
    }
    pub(crate) fn scope(&self) -> StorageScope {
        self.scope
    }
    pub(crate) const fn continuity(&self) -> &GrantContinuity {
        &self.continuity
    }
}

pub struct StorageGrantPreparation {
    host: StorageHost,
    request: StorageGrantRequest,
    base_token: String,
    scope_commitment: StorageScopeCommitment,
}

impl fmt::Debug for StorageGrantPreparation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("StorageGrantPreparation([REDACTED])")
    }
}

impl StorageGrantPreparation {
    #[must_use]
    pub fn scope_commitment(&self) -> StorageScopeCommitment {
        self.scope_commitment.clone()
    }

    #[must_use]
    pub fn namespace(&self) -> &str {
        &self.base_token
    }

    #[must_use]
    pub fn record_id(&self, delivery: &[u8]) -> String {
        record_id(&self.base_token, delivery)
    }

    #[must_use]
    pub fn evidence_commitment(&self, label: &str, bytes: &[u8]) -> String {
        commitment(
            DOMAIN_DECISION_EVIDENCE,
            &[self.base_token.as_bytes(), label.as_bytes(), bytes],
        )
    }

    #[must_use]
    pub fn content_commitment(&self, user: &str, assistant: &str) -> String {
        content_commitment(&self.base_token, user, assistant)
    }

    pub fn materialize(self) -> Result<StorageGrant, StorageHostError> {
        self.host.materialize_grant(self.request, self.base_token)
    }
}

pub struct StorageGrant {
    host_id: [u8; 32],
    invocation: InvocationId,
    capability: CapabilityId,
    provider: ProviderId,
    shared_namespace: Option<ProviderId>,
    interface: StorageInterface,
    access: StorageAccess,
    scope_kind: StorageScope,
    target: GrantTarget,
    limits: StorageLimits,
}

enum GrantTarget {
    Namespace(Namespace),
    Pool {
        pool: Arc<Pool>,
        base_token: String,
        scope_commitment: String,
    },
}

impl GrantTarget {
    fn base_token(&self) -> &str {
        match self {
            Self::Namespace(namespace) => &namespace.base_token,
            Self::Pool { base_token, .. } => base_token,
        }
    }

    fn scope_commitment(&self) -> &str {
        match self {
            Self::Namespace(namespace) => &namespace.scope_commitment,
            Self::Pool {
                scope_commitment, ..
            } => scope_commitment,
        }
    }
}

impl fmt::Debug for StorageGrant {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("StorageGrant([REDACTED])")
    }
}

impl StorageGrant {
    #[must_use]
    pub fn invocation(&self) -> &InvocationId {
        &self.invocation
    }
    #[must_use]
    pub fn capability(&self) -> &CapabilityId {
        &self.capability
    }
    #[must_use]
    pub fn provider(&self) -> &ProviderId {
        &self.provider
    }
    #[must_use]
    pub fn shared_namespace(&self) -> Option<&ProviderId> {
        self.shared_namespace.as_ref()
    }
    #[must_use]
    pub const fn interface(&self) -> StorageInterface {
        self.interface
    }
    #[must_use]
    pub const fn access(&self) -> StorageAccess {
        self.access
    }
    #[must_use]
    pub const fn scope(&self) -> StorageScope {
        self.scope_kind
    }
    #[must_use]
    pub fn scope_commitment(&self) -> StorageScopeCommitment {
        StorageScopeCommitment(self.target.scope_commitment().to_owned())
    }
    #[must_use]
    pub fn record_id(&self, delivery: &[u8]) -> String {
        record_id(self.target.base_token(), delivery)
    }
    #[must_use]
    pub fn evidence_commitment(&self, label: &str, bytes: &[u8]) -> String {
        commitment(
            DOMAIN_DECISION_EVIDENCE,
            &[self.target.base_token().as_bytes(), label.as_bytes(), bytes],
        )
    }

    #[must_use]
    pub fn content_commitment(&self, user: &str, assistant: &str) -> String {
        content_commitment(self.target.base_token(), user, assistant)
    }
}

fn record_id(base_token: &str, delivery: &[u8]) -> String {
    commitment(DOMAIN_RECORD_ID, &[base_token.as_bytes(), delivery])
}

fn content_commitment(base_token: &str, user: &str, assistant: &str) -> String {
    commitment(
        DOMAIN_CONTENT,
        &[base_token.as_bytes(), user.as_bytes(), assistant.as_bytes()],
    )
}

#[derive(Debug)]
struct HostInner {
    id: [u8; 32],
    layout: Layout,
    ledger: Arc<QuotaLedger>,
    limits: StorageLimits,
    namespace_locks: Mutex<BTreeMap<String, Arc<Mutex<()>>>>,
    namespace_observation_lock: Mutex<()>,
    workspace: workspace::Workspace,
}

#[derive(Clone)]
pub struct StorageHost {
    inner: Arc<HostInner>,
}

impl fmt::Debug for StorageHost {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("StorageHost([REDACTED])")
    }
}

impl StorageHost {
    pub fn open(root: impl AsRef<Path>, limits: StorageLimits) -> Result<Self, StorageHostError> {
        limits.validate()?;
        let root = resolve_storage_root_path(root.as_ref())?;
        Self::validate_layout_capacity(&root, &limits)?;
        let layout = Layout::open(&root)?;
        let (usage, namespace_count) = scan_root_usage(&layout, limits.startup_max_entries)?;
        if usage.bytes > limits.max_root_bytes {
            return Err(StorageHostError::QuotaExceeded);
        }
        tracing::info!(
            event = "storage_namespace_capacity",
            storage.namespace.count = namespace_count,
            storage.namespace.limit = limits.max_namespaces,
            "storage.namespace.capacity"
        );
        let workspace =
            workspace::Workspace::boot(&root.join(layout::WORKSPACE), limits.fs.clone())?;
        let ledger = QuotaLedger::new(limits.clone(), usage);
        #[allow(
            clippy::map_err_ignore,
            reason = "the discarded value is the rejected raw-entropy Vec<u8> itself, whose only \
                      reportable property is the length EntropyLength already names"
        )]
        let id: [u8; 32] = random_bytes(32)?
            .try_into()
            .map_err(|_| StorageHostError::EntropyLength)?;
        Ok(Self {
            inner: Arc::new(HostInner {
                id,
                layout,
                ledger,
                limits,
                namespace_locks: Mutex::new(BTreeMap::new()),
                namespace_observation_lock: Mutex::new(()),
                workspace,
            }),
        })
    }

    #[must_use]
    pub fn evidence_commitment(&self, label: &str, bytes: &[u8]) -> String {
        commitment(
            DOMAIN_DECISION_EVIDENCE,
            &[b"denied-storage", label.as_bytes(), bytes],
        )
    }

    pub fn prepare_grant(
        &self,
        request: StorageGrantRequest,
    ) -> Result<StorageGrantPreparation, StorageHostError> {
        if request.scope == StorageScope::Space
            && !request
                .space_key
                .as_ref()
                .is_some_and(|key| key.agent == request.agent)
        {
            return Err(StorageHostError::InvalidArgument);
        }
        if request.scope == StorageScope::Instance && request.principal.is_none() {
            return Err(StorageHostError::InvalidArgument);
        }
        let workspace = request.interface == StorageInterface::Workspace;
        if (workspace
            && (request.scope != StorageScope::SharedConversation
                || request.shared_namespace.is_some()))
            || (!workspace && request.isolation != StorageIsolation::Shared)
        {
            return Err(StorageHostError::InvalidArgument);
        }
        let values = request.scope_values();
        let fields = values.iter().map(String::as_bytes).collect::<Vec<_>>();
        Ok(StorageGrantPreparation {
            host: self.clone(),
            base_token: namespace_token(&values),
            scope_commitment: StorageScopeCommitment(commitment(DOMAIN_AUDIT_SCOPE, &fields)),
            request,
        })
    }

    pub fn grant(&self, request: StorageGrantRequest) -> Result<StorageGrant, StorageHostError> {
        self.prepare_grant(request)?.materialize()
    }

    fn materialize_grant(
        &self,
        request: StorageGrantRequest,
        base: String,
    ) -> Result<StorageGrant, StorageHostError> {
        debug_assert_eq!(base, namespace_token(&request.scope_values()));
        if request.interface == StorageInterface::Workspace {
            return self.materialize_pool(request, base);
        }
        // One deadline covers all of a grant's waits; per-wait timeouts would let the k-th
        // contender behind the lease wait k times as long.
        let deadline = deadline_after(self.inner.limits.lock_timeout_ms)?;
        let namespace_lock = namespace_lock(&self.inner.namespace_locks, &base);
        let _namespace = lock_before(&namespace_lock, deadline)?;
        let mut namespace_reservation = Some({
            // The observation lock is dropped before any base lease wait, preserving concurrency
            // between distinct namespaces.
            let _observation = self.inner.namespace_observation_lock.lock();
            let observed_namespaces = self
                .inner
                .layout
                .namespaces()
                .entries_bounded(self.inner.limits.startup_max_entries)?
                .into_iter()
                .collect::<BTreeSet<_>>();
            self.inner
                .ledger
                .reserve_namespace(base.clone(), observed_namespaces)?
        });
        // Rescanning here would race another namespace's commit, publishing a stale lower total
        // after that commit releases its reservation.
        let mut plan = NamespacePlan::prepare(
            self.inner.layout.namespaces(),
            &request,
            deadline,
            self.inner.limits.startup_max_entries,
        )?;
        let reset = plan.take_reset();
        let continuity = plan.take_continuity();
        if plan.maximum_generation_peak_bytes() > self.inner.limits.max_namespace_bytes {
            return Err(StorageHostError::QuotaExceeded);
        }
        let before_namespace = plan.before_usage();
        let housekeeping_reservation = self
            .inner
            .ledger
            .reserve_root(plan.reserved_bytes(), plan.reserved_entries())?;
        // This critical section must stay free of lease waits, or it would serialize an unrelated
        // namespace behind a blocked lease.
        let _observation = self.inner.namespace_observation_lock.lock();
        self.inner.ledger.observe_namespaces(
            self.inner
                .layout
                .namespaces()
                .entries_bounded(self.inner.limits.startup_max_entries)?,
        );
        let namespace = match plan.apply(self.inner.layout.namespaces(), deadline) {
            Ok(namespace) => namespace,
            Err(error) => {
                // A namespace mutation may partially complete before failing, so a physically
                // present base still owns its slot afterward.
                if self.inner.layout.namespaces().exists(&base).unwrap_or(true) {
                    namespace_reservation
                        .take()
                        .expect("namespace reservation")
                        .commit();
                }
                housekeeping_reservation.retain();
                return Err(error);
            }
        };
        let base_directory = match self.inner.layout.namespaces().open_directory(&base) {
            Ok(directory) => directory,
            Err(error) => {
                namespace_reservation
                    .take()
                    .expect("namespace reservation")
                    .commit();
                housekeeping_reservation.retain();
                return Err(error);
            }
        };
        let scanned = match scan_usage(&base_directory, self.inner.limits.startup_max_entries) {
            Ok(usage) => usage,
            Err(error) => {
                namespace_reservation
                    .take()
                    .expect("namespace reservation")
                    .commit();
                housekeeping_reservation.retain();
                return Err(error);
            }
        };
        let after_namespace = match usage_with_directory_entry(scanned) {
            Ok(usage) => usage,
            Err(error) => {
                namespace_reservation
                    .take()
                    .expect("namespace reservation")
                    .commit();
                housekeeping_reservation.retain();
                return Err(error);
            }
        };
        if let Err(error) = housekeeping_reservation.commit(before_namespace, after_namespace) {
            namespace_reservation
                .take()
                .expect("namespace reservation")
                .commit();
            return Err(error);
        }
        namespace_reservation
            .take()
            .expect("namespace reservation")
            .commit();
        if let Some(cause) = reset {
            return Err(report_namespace_reset(cause, &namespace));
        }
        match continuity {
            Some(ContinuityOutcome::Migrated) => tracing::info!(
                event = "storage_continuity_migrated",
                category = "storage",
                storage.namespace = %namespace.base_token,
                storage.generation = %namespace.generation_token,
                "storage.continuity.migrated"
            ),
            Some(ContinuityOutcome::FreshEpoch { check }) => dekopon_core::warn_event!(
                event: "storage_continuity_fresh_epoch",
                class: check.label(),
                category = "storage",
                storage.namespace = %namespace.base_token,
                storage.generation = %namespace.generation_token
            ),
            None => {}
        }
        Ok(StorageGrant {
            host_id: self.inner.id,
            invocation: request.invocation,
            capability: request.capability,
            provider: request.provider,
            shared_namespace: request.shared_namespace,
            interface: request.interface,
            access: request.access,
            scope_kind: request.scope,
            target: GrantTarget::Namespace(namespace),
            limits: self.inner.limits.clone(),
        })
    }

    fn materialize_pool(
        &self,
        request: StorageGrantRequest,
        base: String,
    ) -> Result<StorageGrant, StorageHostError> {
        let pool = self.inner.workspace.pool(&request.pool_identity())?;
        let values = request.scope_values();
        let fields = values.iter().map(String::as_bytes).collect::<Vec<_>>();
        Ok(StorageGrant {
            host_id: self.inner.id,
            invocation: request.invocation,
            capability: request.capability,
            provider: request.provider,
            shared_namespace: None,
            interface: request.interface,
            access: request.access,
            scope_kind: request.scope,
            target: GrantTarget::Pool {
                pool,
                base_token: base,
                scope_commitment: commitment(DOMAIN_AUDIT_SCOPE, &fields),
            },
            limits: self.inner.limits.clone(),
        })
    }

    pub fn begin(&self, grant: StorageGrant) -> Result<StorageHandle, StorageHostError> {
        if grant.host_id != self.inner.id {
            return Err(StorageHostError::GrantHostMismatch);
        }
        StorageHandle::begin(grant, Arc::clone(&self.inner.ledger))
    }

    pub fn begin_workspace(
        &self,
        grant: StorageGrant,
    ) -> Result<WorkspaceSession, StorageHostError> {
        if grant.host_id != self.inner.id {
            return Err(StorageHostError::GrantHostMismatch);
        }
        let GrantTarget::Pool {
            pool, base_token, ..
        } = grant.target
        else {
            return Err(StorageHostError::InvalidArgument);
        };
        Ok(WorkspaceSession::begin(
            pool,
            grant.invocation,
            grant.access,
            base_token,
            grant.limits,
        ))
    }

    pub fn carry_pools(&self, carry: &PoolCarry<'_>) -> Result<Carried, WorkspaceError> {
        self.inner.workspace.carry(carry)
    }

    pub fn list_spools(
        &self,
        before: std::time::SystemTime,
        after: Option<&str>,
    ) -> Result<Vec<dekopon_core::spool::SpoolInfo>, WorkspaceError> {
        self.inner.workspace.list_spools(before, after)
    }

    pub fn remove_spool(&self, id: &str) -> Result<(), WorkspaceError> {
        self.inner.workspace.remove_spool(id)
    }

    pub fn spool_output(
        &self,
        identity: &PoolIdentity,
        name: &str,
        source: &std::fs::File,
        len: u64,
    ) -> Result<Spooled, WorkspaceError> {
        self.inner.workspace.spool(identity, name, source, len)
    }

    #[must_use]
    pub fn workspace_used_bytes(&self) -> u64 {
        self.inner.workspace.used_bytes()
    }

    #[must_use]
    pub fn workspace_lock_stats(&self) -> LockSnapshot {
        self.inner.workspace.lock_stats()
    }

    pub fn flush_workspace(&self) {
        self.inner.workspace.flush();
    }

    pub fn validate_layout_capacity(
        root: &Path,
        limits: &StorageLimits,
    ) -> Result<(), StorageHostError> {
        let minimum = Layout::minimum_usage(root)?;
        if minimum.bytes > limits.max_root_bytes || minimum.entries > limits.startup_max_entries {
            return Err(StorageHostError::QuotaExceeded);
        }
        Ok(())
    }

    #[must_use]
    pub fn limits(&self) -> &StorageLimits {
        &self.inner.limits
    }
}

fn lock_before(
    lock: &Mutex<()>,
    deadline: Instant,
) -> Result<MutexGuard<'_, ()>, StorageHostError> {
    loop {
        match lock.try_lock() {
            Some(guard) => return Ok(guard),
            None if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(5));
            }
            None => return Err(StorageHostError::Timeout),
        }
    }
}

fn namespace_lock(
    registry: &Mutex<BTreeMap<String, Arc<Mutex<()>>>>,
    base: &str,
) -> Arc<Mutex<()>> {
    let mut locks = registry.lock();
    locks.retain(|_, lock| Arc::strong_count(lock) > 1);
    Arc::clone(
        locks
            .entry(base.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(()))),
    )
}

pub fn resolve_storage_root_path(path: &Path) -> Result<PathBuf, StorageHostError> {
    let io_error = |path: &Path, source: std::io::Error| StorageHostError::RootIo {
        path: path.to_path_buf(),
        source,
    };
    let unsafe_path = |path: &Path| StorageHostError::UnsafeRoot {
        path: path.to_path_buf(),
    };
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|source| io_error(path, source))?
            .join(path)
    };
    let mut components = Vec::new();
    for component in absolute.components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::Normal(component) => components.push(component.to_os_string()),
            Component::ParentDir | Component::Prefix(_) => return Err(unsafe_path(&absolute)),
        }
    }
    if components.is_empty() {
        return Err(unsafe_path(&absolute));
    }

    let root_fd = rustix::fs::open(
        "/",
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::DIRECTORY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .map_err(|source| io_error(Path::new("/"), std::io::Error::from(source)))?;
    let mut directory = File::from(root_fd);
    let mut traversed = PathBuf::from("/");
    for component in &components[..components.len() - 1] {
        traversed.push(component);
        let fd = rustix::fs::openat(
            &directory,
            component,
            rustix::fs::OFlags::RDONLY
                | rustix::fs::OFlags::DIRECTORY
                | rustix::fs::OFlags::NOFOLLOW
                | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )
        .map_err(|source| io_error(&traversed, std::io::Error::from(source)))?;
        directory = File::from(fd);
    }
    traversed.push(components.last().expect("non-empty path components"));
    Ok(traversed)
}

fn report_namespace_reset(reset: Reset, fresh: &Namespace) -> StorageHostError {
    dekopon_core::error_event!(
        event: "storage_namespace_reset",
        class: reset.check,
        category = "storage",
        storage.namespace = %fresh.base_token,
        storage.generation = %fresh.generation_token,
        storage.previous_generation = reset.previous_generation.as_deref(),
        storage.path = reset.path.as_deref().map(|path| tracing::field::display(path.display()))
    );
    StorageHostError::Corrupt {
        scope: reset.check,
        site: Some(Box::new(CorruptionSite {
            namespace: Some(fresh.base_token.clone()),
            generation: reset.previous_generation,
            path: reset.path,
            reset: Some(fresh.generation_token.clone()),
        })),
    }
}

pub(crate) fn report_decode_failure(document: &'static str, error: &serde_json::Error) {
    dekopon_core::warn_event!(
        event: "storage_document_decode_failed",
        class: "decode",
        error: error,
        category = "storage",
        storage.document = document,
        decode.class = ?error.classify()
    );
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum StorageFailureClass {
    Quota,
    Timeout,
    Corrupt,
    Denied,
    Io,
}

impl StorageFailureClass {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Quota => "quota",
            Self::Timeout => "timeout",
            Self::Corrupt => "corrupt",
            Self::Denied => "denied",
            Self::Io => "io",
        }
    }
}

impl std::fmt::Display for StorageFailureClass {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.label())
    }
}

#[derive(Debug, Error)]
pub enum StorageHostError {
    #[error(transparent)]
    Configuration(#[from] StorageConfigError),
    #[error("storage root input/output failed at {}", path.display())]
    RootIo {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("storage root or ancestor is unsafe: {}", path.display())]
    UnsafeRoot { path: PathBuf },
    #[error("another conforming storage writer holds the root")]
    SecondWriter,
    #[error("storage layout is corrupt: {}", path.display())]
    CorruptLayout { path: PathBuf },
    #[error("storage corruption detected: {scope}{}", SiteSuffix(.site))]
    Corrupt {
        scope: &'static str,
        site: Option<Box<CorruptionSite>>,
    },
    #[error("storage quota exceeded")]
    QuotaExceeded,
    #[error("storage resource is busy")]
    Busy,
    #[error("storage operation timed out")]
    Timeout,
    #[error("storage permission denied")]
    PermissionDenied,
    #[error("storage logical name is invalid")]
    InvalidName,
    #[error("storage argument is invalid")]
    InvalidArgument,
    #[error("storage object was not found")]
    NotFound,
    #[error("storage object already exists")]
    AlreadyExists,
    #[error("storage operation is unsupported")]
    Unsupported,
    #[error("storage input/output failed")]
    Io,
    #[error("storage arithmetic overflowed")]
    Arithmetic,
    #[error("storage entropy failed")]
    Entropy {
        #[source]
        source: std::io::Error,
    },
    #[error("storage entropy returned an invalid length")]
    EntropyLength,
    #[error("storage clock failed")]
    Clock,
    #[error("storage startup scan saw {count} entries, above {maximum}")]
    StartupEntryLimit { count: u64, maximum: u64 },
    #[error("storage grant belongs to another host instance")]
    GrantHostMismatch,
    #[error("broker memory continuity could not be proved: {}", check.label())]
    ContinuityUnproven { check: ContinuityCheck },
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CorruptionSite {
    pub namespace: Option<String>,
    pub generation: Option<String>,
    pub path: Option<PathBuf>,
    pub reset: Option<String>,
}

struct SiteSuffix<'a>(&'a Option<Box<CorruptionSite>>);

impl fmt::Display for SiteSuffix<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(site) = self.0 else {
            return Ok(());
        };
        if let Some(namespace) = &site.namespace {
            write!(formatter, " in namespace {namespace}")?;
        }
        if let Some(generation) = &site.generation {
            write!(formatter, " generation {generation}")?;
        }
        if let Some(path) = &site.path {
            write!(formatter, " at {}", path.display())?;
        }
        if let Some(reset) = &site.reset {
            write!(formatter, "; reset to generation {reset}")?;
        }
        Ok(())
    }
}

fn trace_io_failure(source: &std::io::Error) {
    tracing::info!(
        error.kind = ?source.kind(),
        error.errno = source.raw_os_error(),
        "storage.io.failed"
    );
}

impl StorageHostError {
    pub fn trace_io_failure(&self) {
        if let Self::RootIo { source, .. } | Self::Entropy { source } = self {
            trace_io_failure(source);
        }
    }

    #[must_use]
    pub const fn corrupt(scope: &'static str) -> Self {
        Self::Corrupt { scope, site: None }
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn site_mut(&mut self) -> Option<&mut CorruptionSite> {
        match self {
            Self::Corrupt { site, .. } => Some(site.get_or_insert_with(Box::default)),
            _ => None,
        }
    }

    pub(crate) fn at(mut self, entry: PathBuf) -> Self {
        if let Some(site) = self.site_mut() {
            site.path.get_or_insert(entry);
        }
        self
    }

    pub(crate) fn in_namespace(mut self, base: &str, generation_token: Option<&str>) -> Self {
        if let Some(site) = self.site_mut() {
            site.namespace.get_or_insert_with(|| base.to_owned());
            if let Some(token) = generation_token {
                site.generation.get_or_insert_with(|| token.to_owned());
            }
        }
        self
    }

    #[must_use]
    pub fn namespace_reset(&self) -> bool {
        matches!(self, Self::Corrupt { site: Some(site), .. } if site.reset.is_some())
    }

    #[must_use]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub const fn class(&self) -> StorageFailureClass {
        match self {
            Self::QuotaExceeded | Self::Arithmetic => StorageFailureClass::Quota,
            Self::Timeout => StorageFailureClass::Timeout,
            Self::Corrupt { .. } | Self::CorruptLayout { .. } => StorageFailureClass::Corrupt,
            Self::PermissionDenied | Self::GrantHostMismatch | Self::ContinuityUnproven { .. } => {
                StorageFailureClass::Denied
            }
            _ => StorageFailureClass::Io,
        }
    }
}
