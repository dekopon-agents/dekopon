use std::{
    fs::{File, FileTimes, TryLockError},
    io::Write as _,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

use dekopon_capability::StorageScope;
use dekopon_core::{AgentId, PrincipalId, ProviderId};
use serde::{Deserialize, Serialize};

use crate::{
    Comparison, ContinuityCheck, ContinuityPolicy, LegacyContinuity, MemoryContinuity,
    StorageGrantRequest, StorageHostError, StorageLimits, UnprovenDisposition, agent_values,
    instance_values,
    key::{
        DOMAIN_AUDIT_SCOPE, DOMAIN_AUTHORITY, DOMAIN_GENERATION, commitment, logical_path_token,
        random_bytes, token,
    },
    layout::{
        Directory, ENTRY_CHARGE, EntryKind, EntryMetadata, Layout, Usage, is_temporary_name,
        scan_root_usage, scan_usage, usage_with_directory_entry,
    },
    namespace_token, resolve_storage_root_path,
};

const POINTER_V1: &str = "dekopon.dev/storage-authority-pointer/v1alpha1";
const POINTER_V2: &str = "dekopon.dev/storage-authority-pointer/v1alpha2";
const IDENTITY_VERSION: &str = "dekopon.dev/storage-resource/v1alpha1";
const DATABASE: &str = "main.db";
const STABLE_EPOCH: &str = "stable";

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ResourceIdentity {
    api_version: String,
    scope: dekopon_capability::StorageScope,
    values: Vec<String>,
}

impl ResourceIdentity {
    fn new(scope: StorageScope, values: Vec<String>) -> Self {
        Self {
            api_version: IDENTITY_VERSION.to_owned(),
            scope,
            values,
        }
    }

    fn valid(&self) -> bool {
        self.api_version == IDENTITY_VERSION
            && self.values.len() <= 7
            && self.values.iter().enumerate().all(|(index, value)| {
                let maximum = match self.scope {
                    dekopon_capability::StorageScope::Space if index == 2 => 4_096,
                    dekopon_capability::StorageScope::Space
                    | dekopon_capability::StorageScope::PrivateConversation
                    | dekopon_capability::StorageScope::SharedConversation
                    | dekopon_capability::StorageScope::Agent
                    | dekopon_capability::StorageScope::Instance => 1024,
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

fn write_identity(base: &Directory, identity: &[u8]) -> Result<(), StorageHostError> {
    let mut file = base.create_private("identity")?;
    file.write_all(identity)
        .and_then(|()| file.sync_all())
        .map_err(|source| base.io_error(source))?;
    base.sync()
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
    let (root_usage, namespace_count) = scan_root_usage(&layout, limits.startup_max_entries)?;
    if namespace_count as u64 >= limits.max_namespaces || length > limits.max_file_bytes {
        return Err(StorageHostError::QuotaExceeded.into());
    }
    let encoded_identity = destination.encode()?;

    // The layout holds the exclusive writer lock through publication and cleanup.
    let temporary = namespaces.unique_temporary_name()?;
    let result = (|| {
        let staged = namespaces.ensure_directory(&temporary)?;
        staged.create_private("base.lock")?;
        write_identity(&staged, &encoded_identity)?;
        touch_marker(&staged, true)?;
        let destination_generation = generation_token(&destination_token, STABLE_EPOCH);
        let (generation, data) = ensure_generation(&staged, &destination_generation)?;
        let with_database =
            |usage: Usage| usage.bytes.checked_add(ENTRY_CHARGE)?.checked_add(length);
        let generation_usage =
            usage_with_directory_entry(scan_usage(&generation, limits.startup_max_entries)?)?;
        let staged_usage =
            usage_with_directory_entry(scan_usage(&staged, limits.startup_max_entries)?)?;
        if with_database(generation_usage).is_none_or(|bytes| bytes > limits.max_namespace_bytes)
            || with_database(staged_usage)
                .and_then(|bytes| root_usage.bytes.checked_add(bytes))
                .is_none_or(|bytes| bytes > limits.max_root_bytes)
            || root_usage
                .entries
                .checked_add(staged_usage.entries)
                .and_then(|entries| entries.checked_add(1))
                .is_none_or(|entries| entries > limits.startup_max_entries)
        {
            return Err(StorageHostError::QuotaExceeded);
        }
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
                let mut remaining = limits.startup_max_entries;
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
    if read_identity(&base)? != Some((StorageScope::Agent, values)) || marker_time(&base)?.is_none()
    {
        return Err(base.corrupt("identity", "storage-resource-identity").into());
    }
    let pointer = read_pointer(&base, &base_token)?;
    let epoch = pointer
        .as_ref()
        .map_or(STABLE_EPOCH, |(_, pointer)| pointer.epoch.as_str());
    let generation = generation_token(&base_token, epoch);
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
) -> Result<Option<(dekopon_capability::StorageScope, Vec<String>)>, StorageHostError> {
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
    pub(crate) _base_lease: File,
}

#[derive(Debug)]
pub(crate) struct Reset {
    pub(crate) check: &'static str,
    pub(crate) previous_generation: Option<String>,
    pub(crate) path: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ContinuityOutcome {
    Migrated,
    FreshEpoch { check: ContinuityCheck },
}

pub(crate) struct NamespacePlan {
    continuity: Option<ContinuityOutcome>,
    base_token: String,
    scope_commitment: String,
    generation_token: String,
    authority_pointer: Option<Vec<u8>>,
    remove_authority_pointer: bool,
    set_aside: Option<String>,
    reset: Option<Reset>,
    existing_base: Option<Directory>,
    existing_base_lease: Option<File>,
    resource_identity: Vec<u8>,
    new_metadata: bool,
    before_usage: Usage,
    reserved_bytes: u64,
    reserved_entries: u64,
    maximum_generation_peak_bytes: u64,
}

struct Selection {
    continuity: Option<ContinuityOutcome>,
    generation_token: String,
    authority_pointer: Option<Vec<u8>>,
    removed_pointer_length: Option<u64>,
    retained_peak_bytes: Option<u64>,
    set_aside: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct PointerDocument {
    api_version: String,
    authority: String,
    epoch: String,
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

        let (existing_base, existing_base_lease, before_usage, pointer_length) = (|| {
            if !namespaces_root.exists(&base_token)? {
                return Ok((None, None, Usage::default(), None));
            }
            let base = namespaces_root.open_directory(&base_token)?;
            let lease = base.open_private("base.lock", false)?;
            lock_exclusive(&lease, deadline)?;
            if !namespaces_root.retains_child(&base_token, &base)? {
                return Err(StorageHostError::Busy);
            }
            let usage = usage_with_directory_entry(scan_usage(&base, maximum_entries)?)?;
            let pointer_length = file_length(&base, "current")?;
            Ok((Some(base), Some(lease), usage, pointer_length))
        })()
        .map_err(|error: StorageHostError| error.in_namespace(&base_token, None))?;

        let expected = identity(request);
        let resource_identity = expected.encode()?;
        let base = existing_base.as_ref();
        let new_metadata = if let Some(base) = base {
            match (read_identity(base)?, marker_time(base)?) {
                (Some((scope, values)), Some(_))
                    if scope == expected.scope && values == expected.values =>
                {
                    false
                }
                (None, None)
                    if request.scope() == dekopon_capability::StorageScope::PrivateConversation =>
                {
                    true
                }
                (Some(_), Some(_)) | (None, Some(_)) | (None, None) => {
                    return Err(base.corrupt("identity", "storage-resource-identity"));
                }
                (Some(_), None) => {
                    return Err(base.corrupt("last-used", "storage-resource-metadata"));
                }
            }
        } else {
            true
        };
        let select = |reset| {
            select_generation(
                base,
                &base_token,
                request.comparison(),
                pointer_length,
                maximum_entries,
                reset,
            )
        };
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

        let mut simulation = Simulation::default();
        if base.is_none() {
            simulation.create_entry(0)?;
            simulation.create_entry(0)?;
        }
        let maximum_generation_peak_bytes = match selection.retained_peak_bytes {
            Some(peak) => peak,
            None => {
                simulation.create_entry(0)?;
                simulation.create_entry(0)?;
                simulation.create_entry(0)?;
                3_u64
                    .checked_mul(ENTRY_CHARGE)
                    .ok_or(StorageHostError::Arithmetic)?
            }
        };
        if new_metadata {
            simulation.create_entry(resource_identity.len() as u64)?;
            simulation.create_entry(0)?;
        }
        if let Some(pointer) = &selection.authority_pointer {
            simulation.replace(pointer_length, pointer.len() as u64)?;
        } else if let Some(length) = selection.removed_pointer_length {
            simulation.remove(length)?;
        }
        Ok(Self {
            continuity: selection.continuity,
            base_token,
            scope_commitment,
            generation_token: selection.generation_token,
            authority_pointer: selection.authority_pointer,
            remove_authority_pointer: selection.removed_pointer_length.is_some(),
            set_aside: selection.set_aside,
            reset,
            existing_base,
            existing_base_lease,
            resource_identity,
            new_metadata,
            before_usage,
            reserved_bytes: simulation.peak_bytes,
            reserved_entries: simulation.peak_entries,
            maximum_generation_peak_bytes,
        })
    }

    pub(crate) const fn before_usage(&self) -> Usage {
        self.before_usage
    }

    pub(crate) const fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes
    }

    pub(crate) const fn reserved_entries(&self) -> u64 {
        self.reserved_entries
    }

    pub(crate) const fn maximum_generation_peak_bytes(&self) -> u64 {
        self.maximum_generation_peak_bytes
    }

    pub(crate) const fn take_reset(&mut self) -> Option<Reset> {
        self.reset.take()
    }

    pub(crate) const fn take_continuity(&mut self) -> Option<ContinuityOutcome> {
        self.continuity.take()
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
                lock_exclusive(&lease, deadline)?;
                (base, lease)
            }
            _ => return Err(StorageHostError::corrupt("namespace-plan")),
        };

        if let Some(aside) = &self.set_aside {
            base.rename_to(&self.generation_token, &base, aside)?;
            base.sync()?;
        }
        let (directory, data_directory) = ensure_generation(&base, &self.generation_token)?;
        if let Some(pointer) = &self.authority_pointer {
            base.replace_private("current", pointer)?;
        } else if self.remove_authority_pointer {
            base.remove_file("current")?;
            base.sync()?;
        }
        if self.new_metadata {
            write_identity(&base, &self.resource_identity)?;
        }
        touch_marker(&base, self.new_metadata)?;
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
    comparison: &Comparison,
    pointer_length: Option<u64>,
    maximum_entries: u64,
    reset: bool,
) -> Result<Selection, StorageHostError> {
    match comparison {
        Comparison::Provider {
            policy: ContinuityPolicy::Relaxed,
            ..
        } => select_relaxed(base, base_token, pointer_length, maximum_entries, reset),
        Comparison::Provider {
            policy: ContinuityPolicy::Paranoid,
            surface,
        } => {
            let authority = token(DOMAIN_AUTHORITY, &[surface]);
            let previous = match base {
                Some(base) if !reset => read_pointer(base, base_token)?,
                _ => None,
            };
            let (Some(base), Some((scheme, pointer))) = (base, previous) else {
                return mint_epoch(
                    base,
                    base_token,
                    PointerScheme::V1,
                    authority,
                    maximum_entries,
                    None,
                );
            };
            match scheme {
                PointerScheme::V1 if pointer.authority == authority => reuse_epoch(
                    base,
                    base_token,
                    &pointer.epoch,
                    maximum_entries,
                    None,
                    None,
                ),
                PointerScheme::V1 => mint_epoch(
                    Some(base),
                    base_token,
                    PointerScheme::V1,
                    authority,
                    maximum_entries,
                    None,
                ),
                PointerScheme::V2 => Err(base
                    .corrupt("current", "authority-pointer")
                    .in_namespace(base_token, None)),
            }
        }
        Comparison::Memory(MemoryContinuity::Relaxed) => select_relaxed(
            base,
            base_token,
            pointer_length,
            maximum_entries,
            // Entering relaxed from paranoid must not reopen a stable generation an earlier
            // relaxed period left behind.
            reset || pointer_length.is_some(),
        ),
        Comparison::Memory(MemoryContinuity::Paranoid {
            surface,
            legacy,
            on_unproven,
        }) => {
            let authority = token(DOMAIN_AUTHORITY, &[surface]);
            let previous = match base {
                Some(base) if !reset => read_pointer(base, base_token)?,
                _ => None,
            };
            let (Some(base), Some((scheme, pointer))) = (base, previous) else {
                return mint_epoch(
                    base,
                    base_token,
                    PointerScheme::V2,
                    authority,
                    maximum_entries,
                    None,
                );
            };
            match scheme {
                PointerScheme::V2 if pointer.authority == authority => reuse_epoch(
                    base,
                    base_token,
                    &pointer.epoch,
                    maximum_entries,
                    None,
                    None,
                ),
                PointerScheme::V2 => mint_epoch(
                    Some(base),
                    base_token,
                    PointerScheme::V2,
                    authority,
                    maximum_entries,
                    None,
                ),
                PointerScheme::V1 => {
                    let proved = match legacy {
                        LegacyContinuity::Unproven(check) => Err(*check),
                        LegacyContinuity::Candidates(candidates) => candidates
                            .iter()
                            .any(|candidate| {
                                token(DOMAIN_AUTHORITY, &[candidate]) == pointer.authority
                            })
                            .then_some(())
                            .ok_or(ContinuityCheck::NoCandidate),
                    };
                    match (proved, on_unproven) {
                        (Ok(()), UnprovenDisposition::Refuse | UnprovenDisposition::FreshEpoch) => {
                            let migrated = encode_pointer(
                                PointerScheme::V2,
                                authority,
                                pointer.epoch.clone(),
                            )?;
                            reuse_epoch(
                                base,
                                base_token,
                                &pointer.epoch,
                                maximum_entries,
                                Some(migrated),
                                Some(ContinuityOutcome::Migrated),
                            )
                        }
                        (Err(check), UnprovenDisposition::Refuse) => {
                            dekopon_core::warn_event!(
                                event: "storage_continuity_unproven",
                                class: check.label(),
                                category = "storage",
                                storage.namespace = %base_token
                            );
                            Err(StorageHostError::ContinuityUnproven { check })
                        }
                        (Err(check), UnprovenDisposition::FreshEpoch) => mint_epoch(
                            Some(base),
                            base_token,
                            PointerScheme::V2,
                            authority,
                            maximum_entries,
                            Some(ContinuityOutcome::FreshEpoch { check }),
                        ),
                    }
                }
            }
        }
    }
}

fn select_relaxed(
    base: Option<&Directory>,
    base_token: &str,
    pointer_length: Option<u64>,
    maximum_entries: u64,
    set_aside_existing: bool,
) -> Result<Selection, StorageHostError> {
    let generation_token = generation_token(base_token, STABLE_EPOCH);
    let set_aside = match base {
        Some(base) if set_aside_existing && base.exists(&generation_token)? => {
            Some(crate::key::hex(&random_bytes(32)?))
        }
        _ => None,
    };
    let retained_peak_bytes = match base {
        Some(base) if set_aside.is_none() => {
            retained_generation(base, base_token, &generation_token, maximum_entries)?
        }
        _ => None,
    };
    // A stale authority pointer must not survive relaxed continuity, or paranoid A to relaxed to A
    // would reopen A's old epoch instead of minting a new non-reusing generation.
    Ok(Selection {
        continuity: None,
        generation_token,
        authority_pointer: None,
        removed_pointer_length: pointer_length,
        retained_peak_bytes,
        set_aside,
    })
}

fn reuse_epoch(
    base: &Directory,
    base_token: &str,
    epoch: &str,
    maximum_entries: u64,
    authority_pointer: Option<Vec<u8>>,
    continuity: Option<ContinuityOutcome>,
) -> Result<Selection, StorageHostError> {
    let generation_token = generation_token(base_token, epoch);
    let retained = retained_generation(base, base_token, &generation_token, maximum_entries)?
        .ok_or_else(|| {
            base.corrupt(&generation_token, "missing-current-generation")
                .in_namespace(base_token, Some(&generation_token))
        })?;
    Ok(Selection {
        continuity,
        generation_token,
        authority_pointer,
        removed_pointer_length: None,
        retained_peak_bytes: Some(retained),
        set_aside: None,
    })
}

fn mint_epoch(
    base: Option<&Directory>,
    base_token: &str,
    scheme: PointerScheme,
    authority: String,
    maximum_entries: u64,
    continuity: Option<ContinuityOutcome>,
) -> Result<Selection, StorageHostError> {
    let epoch = crate::key::hex(&random_bytes(32)?);
    let generation_token = generation_token(base_token, &epoch);
    let authority_pointer = encode_pointer(scheme, authority, epoch)?;
    let retained_peak_bytes = match base {
        Some(base) => retained_generation(base, base_token, &generation_token, maximum_entries)?,
        None => None,
    };
    Ok(Selection {
        continuity,
        generation_token,
        authority_pointer: Some(authority_pointer),
        removed_pointer_length: None,
        retained_peak_bytes,
        set_aside: None,
    })
}

fn retained_generation(
    base: &Directory,
    base_token: &str,
    generation_token: &str,
    maximum_entries: u64,
) -> Result<Option<u64>, StorageHostError> {
    let located = |error: StorageHostError| error.in_namespace(base_token, Some(generation_token));
    let generation = match base.metadata(generation_token).map_err(located)? {
        None => return Ok(None),
        Some(metadata) if metadata.kind == EntryKind::Directory => {
            base.open_directory(generation_token).map_err(located)?
        }
        Some(_) => return Err(located(base.corrupt(generation_token, "generation-type"))),
    };
    (|| {
        let data = match generation.metadata("data")? {
            Some(metadata) if metadata.kind == EntryKind::Directory => {
                generation.open_directory("data")?
            }
            _ => return Err(generation.corrupt("data", "generation-layout")),
        };
        if !generation.exists("lease.lock")? {
            return Err(generation.corrupt("lease.lock", "generation-layout"));
        }
        let _ = generation.open_private("lease.lock", false)?;
        for token in data.entries_bounded(maximum_entries)? {
            // The base lease is held, so no live replace can still own this temporary.
            if is_temporary_name(&token) {
                data.remove_file(&token)?;
            } else {
                logical_file(&data, &token)?;
            }
        }
        Ok(Some(
            usage_with_directory_entry(scan_usage(&generation, maximum_entries)?)?.bytes,
        ))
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

#[derive(Default)]
struct Simulation {
    current_bytes: i128,
    current_entries: i128,
    peak_bytes: u64,
    peak_entries: u64,
}

impl Simulation {
    fn create_entry(&mut self, length: u64) -> Result<(), StorageHostError> {
        self.current_entries = self
            .current_entries
            .checked_add(1)
            .ok_or(StorageHostError::Arithmetic)?;
        self.current_bytes = self
            .current_bytes
            .checked_add(i128::from(ENTRY_CHARGE))
            .and_then(|value| value.checked_add(i128::from(length)))
            .ok_or(StorageHostError::Arithmetic)?;
        self.observe()
    }

    fn replace(
        &mut self,
        old_length: Option<u64>,
        new_length: u64,
    ) -> Result<(), StorageHostError> {
        self.create_entry(new_length)?;
        if let Some(old_length) = old_length {
            self.current_entries = self
                .current_entries
                .checked_sub(1)
                .ok_or(StorageHostError::Arithmetic)?;
            self.current_bytes = self
                .current_bytes
                .checked_sub(i128::from(ENTRY_CHARGE) + i128::from(old_length))
                .ok_or(StorageHostError::Arithmetic)?;
        }
        self.observe()
    }

    fn remove(&mut self, old_length: u64) -> Result<(), StorageHostError> {
        self.current_entries = self
            .current_entries
            .checked_sub(1)
            .ok_or(StorageHostError::Arithmetic)?;
        self.current_bytes = self
            .current_bytes
            .checked_sub(i128::from(ENTRY_CHARGE) + i128::from(old_length))
            .ok_or(StorageHostError::Arithmetic)?;
        self.observe()
    }

    #[allow(
        clippy::map_err_ignore,
        reason = "both discarded values are TryFromIntError over a positive i128 accumulator, \
                  carrying only out-of-range, which Arithmetic already states"
    )]
    fn observe(&mut self) -> Result<(), StorageHostError> {
        if self.current_bytes > 0 {
            self.peak_bytes = self
                .peak_bytes
                .max(u64::try_from(self.current_bytes).map_err(|_| StorageHostError::Arithmetic)?);
        }
        if self.current_entries > 0 {
            self.peak_entries = self.peak_entries.max(
                u64::try_from(self.current_entries).map_err(|_| StorageHostError::Arithmetic)?,
            );
        }
        Ok(())
    }
}

fn file_length(parent: &Directory, name: &str) -> Result<Option<u64>, StorageHostError> {
    match parent.metadata(name)? {
        None => Ok(None),
        Some(metadata) if metadata.kind == EntryKind::File && metadata.nlink == 1 => {
            let _ = parent.open_private(name, false)?;
            Ok(Some(metadata.len))
        }
        Some(_) => Err(parent.corrupt(name, "housekeeping-file")),
    }
}

#[allow(
    clippy::map_err_ignore,
    reason = "serializing this owned all-string pointer struct has no failing case; serde_json \
              fails only on a non-string map key or a Serialize implementation error, and neither \
              exists here"
)]
fn encode_pointer(
    scheme: PointerScheme,
    authority: String,
    epoch: String,
) -> Result<Vec<u8>, StorageHostError> {
    serde_json::to_vec(&PointerDocument {
        api_version: match scheme {
            PointerScheme::V1 => POINTER_V1,
            PointerScheme::V2 => POINTER_V2,
        }
        .to_owned(),
        authority,
        epoch,
    })
    .map_err(|_| StorageHostError::corrupt("authority-pointer"))
}

fn ensure_generation(
    base_directory: &Directory,
    generation: &str,
) -> Result<(Directory, Directory), StorageHostError> {
    let directory = base_directory.ensure_directory(generation)?;
    let data = directory.ensure_directory("data")?;
    let lease = directory.open_private("lease.lock", true)?;
    lease
        .sync_all()
        .map_err(|source| directory.io_error(source))?;
    directory.sync()?;
    Ok((directory, data))
}

fn generation_token(base: &str, epoch: &str) -> String {
    token(DOMAIN_GENERATION, &[base.as_bytes(), epoch.as_bytes()])
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PointerScheme {
    V1,
    V2,
}

fn read_pointer(
    base_directory: &Directory,
    base_token: &str,
) -> Result<Option<(PointerScheme, PointerDocument)>, StorageHostError> {
    if !base_directory.exists("current")? {
        return Ok(None);
    }
    let document: PointerDocument = serde_json::from_slice(
        &base_directory.read_bounded("current", 4_096)?,
    )
    .map_err(|error| {
        crate::report_decode_failure("authority-pointer", &error);
        base_directory.corrupt("current", "authority-pointer")
    })?;
    let scheme = match document.api_version.as_str() {
        POINTER_V1 => Some(PointerScheme::V1),
        POINTER_V2 => Some(PointerScheme::V2),
        _ => None,
    };
    if scheme.is_none() || !is_token(&document.epoch) || !is_token(&document.authority) {
        let previous =
            is_token(&document.epoch).then(|| generation_token(base_token, &document.epoch));
        return Err(base_directory
            .corrupt("current", "authority-pointer")
            .in_namespace(base_token, previous.as_deref()));
    }
    Ok(scheme.map(|scheme| (scheme, document)))
}

pub(crate) fn deadline_after(timeout_ms: u64) -> Result<Instant, StorageHostError> {
    Instant::now()
        .checked_add(Duration::from_millis(timeout_ms))
        .ok_or(StorageHostError::Arithmetic)
}

pub(crate) fn lock_exclusive(file: &File, deadline: Instant) -> Result<(), StorageHostError> {
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(error) => match lease_lock_failure(error, Instant::now() >= deadline) {
                Some(failure) => return Err(failure),
                None => std::thread::sleep(Duration::from_millis(5)),
            },
        }
    }
}

fn lease_lock_failure(error: TryLockError, expired: bool) -> Option<StorageHostError> {
    match error {
        TryLockError::WouldBlock if !expired => None,
        TryLockError::WouldBlock => Some(StorageHostError::Timeout),
        TryLockError::Error(source) => {
            crate::trace_io_failure(&source);
            Some(StorageHostError::Io)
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
        fs::{File, TryLockError},
        io::{Error, ErrorKind},
        time::{Duration, Instant},
    };

    use super::{deadline_after, lease_lock_failure, lock_exclusive};
    use crate::StorageHostError;

    #[test]
    fn a_lease_another_holder_still_has_reports_timeout_rather_than_io() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("base.lock");
        let held = File::create(&path).expect("lease file");
        held.try_lock().expect("the first holder takes the lease");

        let contender = File::open(&path).expect("a second handle on the same lease");
        let started = Instant::now();
        let refused = lock_exclusive(&contender, deadline_after(30).expect("deadline"));

        assert!(
            matches!(refused, Err(StorageHostError::Timeout)),
            "{refused:?}"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(30),
            "the deadline was reported without being waited out"
        );

        held.unlock().expect("the first holder releases the lease");
        lock_exclusive(&contender, deadline_after(30).expect("deadline"))
            .expect("an uncontended lease is taken");
    }

    #[test]
    fn a_lock_failure_that_is_not_contention_is_io_at_either_side_of_the_deadline() {
        use tracing_subscriber::layer::SubscriberExt as _;

        let capture = dekopon_test_support::CaptureLayer::new();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(tracing_subscriber::filter::LevelFilter::INFO)
                .with(capture.clone()),
        );
        assert!(lease_lock_failure(TryLockError::WouldBlock, false).is_none());
        assert!(matches!(
            lease_lock_failure(TryLockError::WouldBlock, true),
            Some(StorageHostError::Timeout)
        ));

        for expired in [false, true] {
            let failure = lease_lock_failure(
                TryLockError::Error(Error::from(ErrorKind::Unsupported)),
                expired,
            );
            assert!(matches!(failure, Some(StorageHostError::Io)), "{failure:?}");
        }
        let events = capture.events_where("dekopon_storage_host", &[("error.kind", "Unsupported")]);
        assert_eq!(events.len(), 2);
    }
}
