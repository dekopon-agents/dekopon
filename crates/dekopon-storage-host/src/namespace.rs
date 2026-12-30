use std::{
    fs::{File, FileTimes},
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

use dekopon_capability::StorageScope;
use dekopon_concurrency::{FileLock, FileLockError, FileLockGuard};
use dekopon_core::{AgentId, PrincipalId, ProviderId};
use serde::{Deserialize, Serialize};

use crate::{
    StorageGrantRequest, StorageHostError, StorageLimits, agent_values, instance_values,
    key::{
        DOMAIN_AUDIT_SCOPE, DOMAIN_GENERATION, commitment, logical_path_token, random_bytes, token,
    },
    layout::{
        Directory, ENTRY_CHARGE, EntryKind, EntryMetadata, Layout, Usage, scan_root_usage,
        scan_usage, usage_with_directory_entry,
    },
    namespace_token, resolve_storage_root_path,
};

const IDENTITY_VERSION: &str = "dekopon.dev/storage-resource/v1alpha1";
const DATABASE: &str = "main.db";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum StoredScope {
    // Folders of this scope are still on disk, so their identity must decode, but no grant opens one.
    PrivateConversation,
    #[serde(untagged)]
    Granted(StorageScope),
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ResourceIdentity {
    api_version: String,
    scope: StoredScope,
    values: Vec<String>,
}

impl ResourceIdentity {
    fn new(scope: StorageScope, values: Vec<String>) -> Self {
        Self {
            api_version: IDENTITY_VERSION.to_owned(),
            scope: StoredScope::Granted(scope),
            values,
        }
    }

    fn valid(&self) -> bool {
        self.api_version == IDENTITY_VERSION
            && self.values.len() <= 7
            && self.values.iter().enumerate().all(|(index, value)| {
                let maximum = match self.scope {
                    StoredScope::Granted(StorageScope::Space) if index == 2 => 4_096,
                    StoredScope::PrivateConversation
                    | StoredScope::Granted(
                        StorageScope::Space
                        | StorageScope::SharedConversation
                        | StorageScope::Agent
                        | StorageScope::Instance
                        | StorageScope::Memory,
                    ) => 1024,
                };
                value.len() <= maximum
            })
    }

    fn encode(&self) -> Result<Vec<u8>, StorageHostError> {
        if !self.valid() {
            return Err(StorageHostError::InvalidArgument);
        }
        let bytes = serde_json::to_vec(self).map_err(|error| {
            dekopon_core::error_event!(
                event: "storage_identity_unencodable",
                class: "encode",
                error: &error
            );
            StorageHostError::Arithmetic
        })?;
        if bytes.len() > 4_096 {
            return Err(StorageHostError::QuotaExceeded);
        }
        Ok(bytes)
    }
}

fn identity(request: &StorageGrantRequest) -> ResourceIdentity {
    ResourceIdentity::new(request.scope(), request.scope_values())
}

#[derive(Debug, thiserror::Error)]
pub enum StorageCopyError {
    #[error(transparent)]
    Storage(#[from] StorageHostError),
    #[error(
        "checkpoint the agent database before copying because source main.db has pending WAL data"
    )]
    UncheckpointedDatabase,
}

pub fn copy_agent_database(
    root: &Path,
    limits: &StorageLimits,
    provider: &ProviderId,
    agent: &AgentId,
    principal: &PrincipalId,
) -> Result<(), StorageCopyError> {
    limits.validate().map_err(StorageHostError::from)?;
    let root = resolve_storage_root_path(root)?;
    crate::StorageHost::validate_layout_capacity(&root, limits)?;
    let layout = Layout::open(&root)?;
    let namespaces = layout.namespaces();
    let destination = ResourceIdentity::new(
        StorageScope::Instance,
        instance_values(
            provider.to_string(),
            agent.to_string(),
            principal.to_string(),
        ),
    );
    let destination_token = namespace_token(&destination.values);
    if namespaces.exists(&destination_token)? {
        return Err(StorageHostError::AlreadyExists.into());
    }

    let (mut database, length) = open_agent_database(namespaces, provider, agent)?;
    let (root_usage, _) = scan_root_usage(&layout, limits.max_entries())?;
    let encoded_identity = destination.encode()?;
    // The whole copy must fit before its first entry: a copy that is stopped leaves its folder
    // behind, and a store above `maxRootBytes` can't be opened again.
    let generation_bytes = (4 * ENTRY_CHARGE)
        .checked_add(length)
        .ok_or(StorageHostError::Arithmetic)?;
    let root_after = (4 * ENTRY_CHARGE)
        .checked_add(encoded_identity.len() as u64)
        .and_then(|bytes| bytes.checked_add(generation_bytes))
        .and_then(|bytes| bytes.checked_add(root_usage.bytes))
        .ok_or(StorageHostError::Arithmetic)?;
    if length > limits.max_file_bytes
        || generation_bytes > limits.max_namespace_bytes
        || root_after > limits.max_root_bytes
    {
        return Err(StorageHostError::QuotaExceeded.into());
    }

    // The layout holds the exclusive writer lock through publication and cleanup.
    let temporary = namespaces.unique_temporary_name()?;
    let result = (|| {
        let staged = namespaces.ensure_directory(&temporary)?;
        staged.create_private("base.lock")?;
        staged.replace_private("identity", &encoded_identity)?;
        touch_marker(&staged, true)?;
        let destination_generation = generation_token(&destination_token);
        let (_, data) = ensure_generation(&staged, &destination_generation)?;
        let mut output = data.create_private(&logical_path_token(
            &destination_token,
            &destination_generation,
            DATABASE,
        ))?;
        std::io::copy(&mut database, &mut output)
            .and_then(|_| output.sync_all())
            .map_err(|error| data.io_error(error))?;
        data.sync()?;
        staged.sync()?;
        namespaces.rename_to(&temporary, namespaces, &destination_token)?;
        namespaces.sync()
    })();
    if result.is_err() {
        let cleanup = (|| {
            if namespaces.exists(&temporary)? {
                let mut remaining = limits.max_entries();
                crate::sweep::remove_entry(namespaces, &temporary, &mut remaining)?;
            }
            Ok::<_, StorageHostError>(())
        })();
        if let Err(error) = cleanup {
            dekopon_core::warn_event!(
                event: "storage_copy_cleanup",
                class: error.class(),
                error: &error
            );
        }
    }
    result.map_err(StorageCopyError::from)
}

fn open_agent_database(
    namespaces: &Directory,
    provider: &ProviderId,
    agent: &AgentId,
) -> Result<(File, u64), StorageCopyError> {
    let values = agent_values(provider.to_string(), agent.to_string());
    let base_token = namespace_token(&values);
    let base = namespaces.open_directory(&base_token)?;
    if read_identity(&base)? != Some((StoredScope::Granted(StorageScope::Agent), values))
        || marker_time(&base)?.is_none()
    {
        return Err(base.corrupt("identity", "storage-resource-identity").into());
    }
    let generation = generation_token(&base_token);
    let data = base.open_directory(&generation)?.open_directory("data")?;
    let wal = logical_path_token(&base_token, &generation, "main.db-wal");
    if data.exists(&wal)? {
        let wal = data.open_private(&wal, false)?;
        if wal.metadata().map_err(|error| data.io_error(error))?.len() != 0 {
            return Err(StorageCopyError::UncheckpointedDatabase);
        }
    }
    let database = data.open_private(
        &logical_path_token(&base_token, &generation, DATABASE),
        false,
    )?;
    let length = database
        .metadata()
        .map_err(|error| data.io_error(error))?
        .len();
    Ok((database, length))
}

pub(crate) fn read_identity(
    base: &Directory,
) -> Result<Option<(StoredScope, Vec<String>)>, StorageHostError> {
    if !base.exists("identity")? {
        return Ok(None);
    }
    let document: ResourceIdentity = serde_json::from_slice(&base.read_bounded("identity", 4_096)?)
        .map_err(|error| {
            crate::report_decode_failure("storage-resource", &error);
            base.corrupt("identity", "storage-resource")
        })?;
    if !document.valid() {
        return Err(base.corrupt("identity", "storage-resource"));
    }
    Ok(Some((document.scope, document.values)))
}

pub(crate) fn marker_time(base: &Directory) -> Result<Option<SystemTime>, StorageHostError> {
    if !base.exists("last-used")? {
        return Ok(None);
    }
    let file = base.open_private("last-used", false)?;
    let metadata = file.metadata().map_err(|source| base.io_error(source))?;
    if metadata.len() != 0 {
        return Err(base.corrupt("last-used", "last-used"));
    }
    metadata
        .modified()
        .map(Some)
        .map_err(|source| base.io_error(source))
}

fn touch_marker(base: &Directory, create: bool) -> Result<(), StorageHostError> {
    let file = if create {
        base.create_private("last-used")?
    } else {
        base.open_private("last-used", false)?
    };
    if file
        .metadata()
        .map_err(|source| base.io_error(source))?
        .len()
        != 0
    {
        return Err(base.corrupt("last-used", "last-used"));
    }
    let now = SystemTime::now();
    let previous = file
        .metadata()
        .and_then(|metadata| metadata.modified())
        .map_err(|source| base.io_error(source))?;
    file.set_times(FileTimes::new().set_modified(now.max(previous)))
        .map_err(|source| base.io_error(source))
}

#[derive(Debug)]
pub(crate) struct Namespace {
    pub(crate) base_token: String,
    pub(crate) generation_token: String,
    pub(crate) directory: Directory,
    pub(crate) data_directory: Directory,
    pub(crate) scope_commitment: String,
    pub(crate) _base_lease: FileLockGuard,
}

#[derive(Debug)]
pub(crate) struct Reset {
    pub(crate) check: &'static str,
    pub(crate) previous_generation: Option<String>,
    pub(crate) path: Option<PathBuf>,
}

#[derive(Clone, Copy)]
enum ResourceMetadata {
    Missing,
    Unmarked,
    Complete,
}

pub(crate) struct NamespacePlan {
    base_token: String,
    scope_commitment: String,
    generation_token: String,
    selection: Selection,
    reset: Option<Reset>,
    existing_base: Option<Directory>,
    existing_base_lease: Option<FileLockGuard>,
    resource_identity: Vec<u8>,
    metadata: ResourceMetadata,
    before_usage: Usage,
    growth_bytes: u64,
    generation_bytes: u64,
}

enum Selection {
    Retained {
        directory: Directory,
        data: Directory,
        bytes: u64,
    },
    Create {
        set_aside: Option<String>,
    },
}

impl NamespacePlan {
    pub(crate) fn prepare(
        namespaces_root: &Directory,
        request: &StorageGrantRequest,
        deadline: Instant,
        maximum_entries: u64,
    ) -> Result<Self, StorageHostError> {
        let values = request.scope_values();
        let fields = values.iter().map(String::as_bytes).collect::<Vec<_>>();
        let base_token = crate::namespace_token(&values);
        let scope_commitment = commitment(DOMAIN_AUDIT_SCOPE, &fields);
        debug_assert_ne!(base_token, scope_commitment);

        let (existing_base, existing_base_lease, before_usage) = (|| {
            if !namespaces_root.exists(&base_token)? {
                return Ok((None, None, Usage::default()));
            }
            let base = namespaces_root.open_directory(&base_token)?;
            // The lock is the first file made and the last removed, so without it the folder is new.
            if !base.exists("base.lock")? {
                let usage = usage_with_directory_entry(scan_usage(&base, maximum_entries)?)?;
                return Ok((None, None, usage));
            }
            let lease = base.open_private("base.lock", false)?;
            let lease = base_lease(lease, deadline)?;
            if !namespaces_root.retains_child(&base_token, &base)? {
                return Err(StorageHostError::Busy);
            }
            let usage = usage_with_directory_entry(scan_usage(&base, maximum_entries)?)?;
            Ok((Some(base), Some(lease), usage))
        })()
        .map_err(|error: StorageHostError| error.in_namespace(&base_token, None))?;

        let expected = identity(request);
        let resource_identity = expected.encode()?;
        let base = existing_base.as_ref();
        let metadata = match base {
            None => ResourceMetadata::Missing,
            Some(base) => match (read_identity(base)?, marker_time(base)?) {
                (None, None) => ResourceMetadata::Missing,
                (Some((scope, values)), marker)
                    if scope == expected.scope && values == expected.values =>
                {
                    match marker {
                        None => ResourceMetadata::Unmarked,
                        Some(_) => ResourceMetadata::Complete,
                    }
                }
                (Some(_), _) | (None, Some(_)) => {
                    return Err(base.corrupt("identity", "storage-resource-identity"));
                }
            },
        };
        let generation_token = generation_token(&base_token);
        let select =
            |reset| select_generation(base, &base_token, &generation_token, maximum_entries, reset);
        let (selection, reset) = match select(false) {
            Ok(selection) => (selection, None),
            Err(StorageHostError::Corrupt { scope, site }) => {
                let site = site.map(|site| *site).unwrap_or_default();
                (
                    select(true)?,
                    Some(Reset {
                        check: scope,
                        previous_generation: site.generation,
                        path: site.path,
                    }),
                )
            }
            Err(error) => return Err(error),
        };

        let mut growth = 0_u64;
        let mut create_entry = |length: u64| {
            growth = growth
                .checked_add(ENTRY_CHARGE)
                .and_then(|bytes| bytes.checked_add(length))
                .ok_or(StorageHostError::Arithmetic)?;
            Ok::<_, StorageHostError>(())
        };
        if base.is_none() {
            create_entry(0)?;
            create_entry(0)?;
        }
        let generation_bytes = match &selection {
            Selection::Retained { bytes, .. } => *bytes,
            Selection::Create { .. } => {
                create_entry(0)?;
                create_entry(0)?;
                create_entry(0)?;
                3 * ENTRY_CHARGE
            }
        };
        match metadata {
            ResourceMetadata::Missing => {
                create_entry(resource_identity.len() as u64)?;
                create_entry(0)?;
            }
            ResourceMetadata::Unmarked => create_entry(0)?,
            ResourceMetadata::Complete => {}
        }
        Ok(Self {
            base_token,
            scope_commitment,
            generation_token,
            selection,
            reset,
            existing_base,
            existing_base_lease,
            resource_identity,
            metadata,
            before_usage,
            growth_bytes: growth,
            generation_bytes,
        })
    }

    pub(crate) const fn before_usage(&self) -> Usage {
        self.before_usage
    }

    pub(crate) const fn growth_bytes(&self) -> u64 {
        self.growth_bytes
    }

    pub(crate) const fn generation_bytes(&self) -> u64 {
        self.generation_bytes
    }

    pub(crate) const fn take_reset(&mut self) -> Option<Reset> {
        self.reset.take()
    }

    pub(crate) fn apply(
        mut self,
        namespaces_root: &Directory,
        deadline: Instant,
    ) -> Result<Namespace, StorageHostError> {
        let (base, base_lease) = match (self.existing_base.take(), self.existing_base_lease.take())
        {
            (Some(base), Some(lease)) => (base, lease),
            (None, None) => {
                let base = namespaces_root.ensure_directory(&self.base_token)?;
                let lease = base.open_private("base.lock", true)?;
                let lease = base_lease(lease, deadline)?;
                (base, lease)
            }
            _ => return Err(StorageHostError::corrupt("namespace-plan")),
        };

        let (directory, data_directory) = match self.selection {
            Selection::Retained {
                directory, data, ..
            } => (directory, data),
            Selection::Create { set_aside } => {
                if let Some(aside) = set_aside {
                    base.rename_to(&self.generation_token, &base, &aside)?;
                    base.sync()?;
                }
                ensure_generation(&base, &self.generation_token)?
            }
        };
        match self.metadata {
            ResourceMetadata::Missing => {
                base.replace_private("identity", &self.resource_identity)?;
                touch_marker(&base, true)?;
            }
            ResourceMetadata::Unmarked => touch_marker(&base, true)?,
            ResourceMetadata::Complete => touch_marker(&base, false)?,
        }
        Ok(Namespace {
            base_token: self.base_token,
            generation_token: self.generation_token,
            directory,
            data_directory,
            scope_commitment: self.scope_commitment,
            _base_lease: base_lease,
        })
    }
}

fn select_generation(
    base: Option<&Directory>,
    base_token: &str,
    generation_token: &str,
    maximum_entries: u64,
    reset: bool,
) -> Result<Selection, StorageHostError> {
    let create = Selection::Create { set_aside: None };
    let Some(base) = base else {
        return Ok(create);
    };
    if reset && base.exists(generation_token)? {
        return Ok(Selection::Create {
            set_aside: Some(crate::key::hex(&random_bytes(32)?)),
        });
    }
    let located = |error: StorageHostError| error.in_namespace(base_token, Some(generation_token));
    let generation = match base.metadata(generation_token).map_err(located)? {
        None => return Ok(create),
        Some(metadata) if metadata.kind == EntryKind::Directory => {
            base.open_directory(generation_token).map_err(located)?
        }
        Some(_) => return Err(located(base.corrupt(generation_token, "generation-type"))),
    };
    (|| {
        let leased = generation.exists("lease.lock")?;
        let data = match generation.metadata("data")? {
            Some(metadata) if metadata.kind == EntryKind::Directory => {
                generation.open_directory("data")?
            }
            None if !leased => return Ok(create),
            _ => return Err(generation.corrupt("data", "generation-layout")),
        };
        if !leased {
            // The lease is made last, so an empty generation without one was never granted.
            if data.entries_prefix(1)?.is_empty() {
                return Ok(create);
            }
            return Err(generation.corrupt("lease.lock", "generation-layout"));
        }
        let _ = generation.open_private("lease.lock", false)?;
        for token in data.entries_bounded(maximum_entries)? {
            logical_file(&data, &token)?;
        }
        Ok(Selection::Retained {
            bytes: usage_with_directory_entry(scan_usage(&generation, maximum_entries)?)?.bytes,
            directory: generation,
            data,
        })
    })()
    .map_err(located)
}

pub(crate) fn logical_file(
    data: &Directory,
    token: &str,
) -> Result<EntryMetadata, StorageHostError> {
    if !is_token(token) {
        return Err(data.corrupt(token, "logical-token"));
    }
    let metadata = data
        .metadata(token)?
        .ok_or_else(|| data.corrupt(token, "logical-token"))?;
    if metadata.kind != EntryKind::File || metadata.nlink != 1 {
        return Err(data.corrupt(token, "logical-file"));
    }
    let _ = data.open_private(token, false)?;
    Ok(metadata)
}

fn ensure_generation(
    base_directory: &Directory,
    generation: &str,
) -> Result<(Directory, Directory), StorageHostError> {
    let directory = base_directory.ensure_directory(generation)?;
    let data = directory.ensure_directory("data")?;
    let lease = directory.open_private("lease.lock", true)?;
    directory.sync_file(&lease)?;
    directory.sync()?;
    Ok((directory, data))
}

fn generation_token(base: &str) -> String {
    token(DOMAIN_GENERATION, &[base.as_bytes(), b"stable"])
}

pub(crate) fn deadline_after(timeout: Duration) -> Result<Instant, StorageHostError> {
    Instant::now()
        .checked_add(timeout)
        .ok_or(StorageHostError::Arithmetic)
}

#[cfg(test)]
thread_local! {
    pub(crate) static GRANT_DEADLINE: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
    pub(crate) static LEASE_DEADLINE: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

fn base_lease(file: File, deadline: Instant) -> Result<FileLockGuard, StorageHostError> {
    #[cfg(test)]
    LEASE_DEADLINE.set(Some(deadline));
    FileLock::new(
        "storage.base_lease",
        deadline.saturating_duration_since(Instant::now()),
        None,
    )
    .acquire_blocking(file, Some(deadline))
    .map_err(lease_error)
}

pub(crate) fn lease_error(error: FileLockError) -> StorageHostError {
    match error {
        FileLockError::Refused(_) => StorageHostError::Timeout,
        FileLockError::Io(source) => {
            crate::trace_io_failure(&source);
            StorageHostError::Io
        }
    }
}

pub(crate) fn is_token(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
mod tests {
    use std::{
        fs::File,
        time::{Duration, Instant},
    };

    use super::{base_lease, deadline_after};
    use crate::StorageHostError;

    #[test]
    fn a_lease_another_holder_still_has_reports_timeout_rather_than_io() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("base.lock");
        let held = File::create(&path).expect("lease file");
        let held = base_lease(held, Instant::now()).expect("the first holder takes the lease");

        let contender = File::open(&path).expect("a second handle on the same lease");
        let started = Instant::now();
        let refused = base_lease(
            contender,
            deadline_after(Duration::from_millis(30)).expect("deadline"),
        );

        assert!(
            matches!(refused, Err(StorageHostError::Timeout)),
            "{refused:?}"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(30),
            "the deadline was reported without being waited out"
        );

        drop(held);
        let _lease = base_lease(
            File::open(&path).unwrap(),
            deadline_after(Duration::from_millis(30)).unwrap(),
        )
        .expect("an uncontended lease is taken");
    }
}
