use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

use dekopon_capability::{StorageRetention, StorageScope};
use dekopon_core::ProviderId;
use dekopon_sync::{FileLock, FileLockError};

use crate::{
    PoolIsolation, StorageHost, StorageHostError,
    layout::{Directory, EntryKind, scan_usage, usage_with_directory_entry},
    namespace::{is_token, marker_time, read_identity},
};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RetentionPolicies {
    pub namespaces: BTreeMap<(ProviderId, StorageScope), StorageRetention>,
    pub workspace: BTreeMap<PoolIsolation, StorageRetention>,
}

impl RetentionPolicies {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl<const N: usize> From<[((ProviderId, StorageScope), StorageRetention); N]>
    for RetentionPolicies
{
    fn from(namespaces: [((ProviderId, StorageScope), StorageRetention); N]) -> Self {
        Self {
            namespaces: BTreeMap::from(namespaces),
            workspace: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Default, Eq, PartialEq)]
pub struct SweepSummary {
    pub examined: u64,
    pub deleted: u64,
    pub skipped: u64,
    pub errors: u64,
}

impl StorageHost {
    pub fn sweep(&self, policies: &RetentionPolicies) -> Result<SweepSummary, StorageHostError> {
        let namespaces = self.inner.layout.namespaces();
        let mut summary = SweepSummary::default();
        let now = SystemTime::now();
        for token in namespaces.entries_bounded(self.inner.limits.startup_max_entries)? {
            summary.examined += 1;
            match self.sweep_one(&token, policies, now) {
                Ok(true) => summary.deleted += 1,
                Ok(false) => summary.skipped += 1,
                Err(error) => {
                    summary.errors += 1;
                    dekopon_core::warn_event!(
                        event: "storage_sweep_failed",
                        class: error.class(),
                        error: &error,
                        storage.namespace = %token
                    );
                }
            }
        }
        let pools = self.inner.workspace.sweep(policies, now);
        summary.examined += pools.examined;
        summary.deleted += pools.deleted;
        summary.skipped += pools.examined - pools.deleted;
        tracing::info!(
            examined = summary.examined,
            deleted = summary.deleted,
            skipped = summary.skipped,
            errors = summary.errors,
            "storage.sweep.finished"
        );
        Ok(summary)
    }

    fn sweep_one(
        &self,
        token: &str,
        policies: &RetentionPolicies,
        now: SystemTime,
    ) -> Result<bool, StorageHostError> {
        if !is_token(token) {
            return Err(StorageHostError::corrupt("namespace-token"));
        }
        let namespaces = self.inner.layout.namespaces();
        let base = namespaces.open_directory(token)?;
        if !eligible(&base, token, policies, now)? {
            return Ok(false);
        }
        let mutex = crate::namespace_lock(&self.inner.namespace_locks, token);
        let _guard = match mutex.try_lock() {
            Some(guard) => guard,
            None => return Ok(false),
        };
        let lease = base.open_private("base.lock", false)?;
        let _lease = match FileLock::new(
            "storage.sweep_lease",
            Duration::ZERO,
            FileLock::HOLD_THRESHOLD,
        )
        .try_acquire(lease, None)
        {
            Ok(guard) => guard,
            Err(FileLockError::Refused(_)) => return Ok(false),
            Err(FileLockError::Io(source)) => return Err(base.io_error(source)),
        };
        if !namespaces.retains_child(token, &base)? {
            return Err(StorageHostError::Busy);
        }
        if !eligible(&base, token, policies, now)? {
            return Ok(false);
        }
        let before =
            usage_with_directory_entry(scan_usage(&base, self.inner.limits.startup_max_entries)?)?;
        let mut remaining = self.inner.limits.startup_max_entries;
        let deletion = (|| {
            // The current pointer must survive a failed data removal, or the next grant can
            // silently select a new authority generation without the reset refusal.
            for name in base.entries_bounded(remaining)? {
                if name != "base.lock"
                    && name != "identity"
                    && name != "last-used"
                    && name != "current"
                {
                    remove_entry(&base, &name, &mut remaining)?;
                }
            }
            Ok::<_, StorageHostError>(())
        })();
        // Other bases can make progress while the bounded tree is removed; observation fences only
        // unlink of the namespace pathname and the matching ledger/slot update.
        let _observation = self.inner.namespace_observation_lock.lock();
        let deletion = deletion.and_then(|()| {
            base.remove_file_if_exists("current")?;
            base.remove_file("last-used")?;
            base.remove_file("identity")?;
            base.remove_file("base.lock")?;
            namespaces.remove_directory(token)?;
            namespaces.sync()
        });
        let removed = !namespaces.exists(token)?;
        let after = if removed {
            Default::default()
        } else {
            usage_with_directory_entry(scan_usage(&base, self.inner.limits.startup_max_entries)?)?
        };
        self.inner
            .ledger
            .account_sweep(token, before, after, removed)?;
        if removed {
            tracing::info!(storage.namespace = %token, reason = "idle-ttl", bytes = before.bytes, "storage.sweep.deleted");
        }
        deletion?;
        Ok(removed)
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn eligible(
    base: &Directory,
    token: &str,
    policies: &RetentionPolicies,
    now: SystemTime,
) -> Result<bool, StorageHostError> {
    let Some((scope, values)) = read_identity(base)? else {
        dekopon_core::warn_event!(
            event: "storage_sweep_preserved",
            class: "no-identity",
            storage.namespace = %token
        );
        return Ok(false);
    };
    if crate::namespace_token(&values) != token {
        return Err(base.corrupt("identity", "storage-resource-identity"));
    }
    let provider = match scope {
        StorageScope::PrivateConversation if values.len() == 7 => &values[0],
        StorageScope::SharedConversation
            if values.len() == 7 && values[0] == "shared-conversation-v1" =>
        {
            &values[1]
        }
        StorageScope::Agent if values.len() == 3 && values[0] == crate::AGENT_SCOPE_VERSION => {
            &values[1]
        }
        StorageScope::Instance
            if values.len() == 4 && values[0] == crate::INSTANCE_SCOPE_VERSION =>
        {
            &values[1]
        }
        StorageScope::Space if values.len() == 3 && values[0] == "space-v1" => &values[1],
        _ => return Err(base.corrupt("identity", "storage-resource-identity")),
    };
    let provider = provider.parse::<ProviderId>().map_err(|error| {
        dekopon_core::warn_event!(
            event: "storage_sweep_identity_invalid",
            class: "provider-id",
            error: &error,
            storage.namespace = %token
        );
        base.corrupt("identity", "storage-resource-identity")
    })?;
    let Some(policy) = policies.namespaces.get(&(provider, scope)) else {
        dekopon_core::warn_event!(
            event: "storage_sweep_preserved",
            class: "no-policy",
            storage.namespace = %token
        );
        return Ok(false);
    };
    let Some(last_used) = marker_time(base)? else {
        dekopon_core::warn_event!(
            event: "storage_sweep_preserved",
            class: "no-marker",
            storage.namespace = %token
        );
        return Ok(false);
    };
    let StorageRetention::IdleTtl(ttl) = policy else {
        return Ok(false);
    };
    Ok(now.duration_since(last_used).is_ok_and(|age| age >= *ttl))
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
pub(crate) fn remove_entry(
    parent: &Directory,
    name: &str,
    remaining: &mut u64,
) -> Result<(), StorageHostError> {
    if *remaining == 0 {
        return Err(StorageHostError::StartupEntryLimit {
            count: 1,
            maximum: 0,
        });
    }
    *remaining -= 1;
    let metadata = parent
        .metadata(name)?
        .ok_or_else(|| parent.corrupt(name, "vanished-entry"))?;
    match metadata.kind {
        EntryKind::File if metadata.nlink == 1 => {
            let _file = parent.open_private(name, false)?;
            parent.remove_file(name)
        }
        EntryKind::Directory => {
            let child = parent.open_directory(name)?;
            for entry in child.entries_bounded(*remaining)? {
                remove_entry(&child, &entry, remaining)?;
            }
            if !parent.retains_child(name, &child)? {
                return Err(parent.corrupt(name, "directory-identity"));
            }
            parent.remove_directory(name)
        }
        _ => Err(parent.corrupt(name, "sweep-entry")),
    }
}
