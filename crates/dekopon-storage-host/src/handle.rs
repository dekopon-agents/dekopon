use crate::{
    StorageBounds, StorageEvidence, StorageGrant, StorageHostError, StorageLimit, StorageLimits,
    key::logical_path_token,
    layout::{ENTRY_CHARGE, EntryKind, Usage, scan_usage, usage_with_directory_entry},
    namespace::{Namespace, lease_error, logical_file},
    quota::QuotaLedger,
};
use dekopon_capability::{StorageAccess, StorageInterface};
use dekopon_concurrency::{FileLock, FileLockGuard};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write as _,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
#[derive(Clone, Debug)]
pub(crate) struct FileEntry {
    exists: bool,
    size: u64,
    pub(crate) identity: u64,
}

impl FileEntry {
    pub(crate) const fn exists(&self) -> bool {
        self.exists
    }

    pub(crate) fn size(&self) -> Option<u64> {
        self.exists.then_some(self.size)
    }

    pub(crate) fn present(&mut self, size: u64) {
        self.exists = true;
        self.size = size;
    }

    pub(crate) fn absent(&mut self) {
        self.exists = false;
        self.size = 0;
        self.identity = 0;
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HandleState {
    pub(crate) token: String,
    pub(crate) read: bool,
    pub(crate) write: bool,
    pub(crate) delete_on_close: bool,
}

#[derive(Debug)]
struct PlannedChange {
    token: String,
    before: Option<u64>,
    after: Option<u64>,
}

#[derive(Debug)]
pub(crate) struct PlannedMutation {
    changes: Vec<PlannedChange>,
    usage: Usage,
    counted_bytes: u64,
}

pub struct StorageHandle {
    pub(crate) interface: StorageInterface,
    pub(crate) access: StorageAccess,
    pub(crate) namespace: Namespace,
    limits: StorageLimits,
    pub(crate) bounds: StorageBounds,
    pub(crate) ledger: Arc<QuotaLedger>,
    pub(crate) entries: BTreeMap<String, FileEntry>,
    usage: Usage,
    pub(crate) handles: BTreeMap<u64, HandleState>,
    pub(crate) pending_delete: BTreeSet<String>,
    pub(crate) next_handle: u64,
    pub(crate) next_file_identity: u64,
    pub(crate) evidence: StorageEvidence,
    lease: Option<FileLockGuard>,
    finalized: bool,
    failed: bool,
    saved: bool,
    _writer_lock: Arc<dekopon_concurrency::FileLockGuard>,
}

impl std::fmt::Debug for StorageHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("StorageHandle([REDACTED])")
    }
}

impl StorageHandle {
    pub(crate) fn begin(
        grant: StorageGrant,
        limits: StorageLimits,
        bounds: StorageBounds,
        ledger: Arc<QuotaLedger>,
        writer_lock: Arc<dekopon_concurrency::FileLockGuard>,
    ) -> Result<Self, StorageHostError> {
        let crate::GrantTarget::Namespace(namespace) = grant.target else {
            return Err(StorageHostError::InvalidArgument);
        };
        let (lease, usage) =
            Self::open_generation(&namespace, &limits, bounds).map_err(|error| {
                error.in_namespace(&namespace.base_token, Some(&namespace.generation_token))
            })?;
        if usage.bytes > limits.max_namespace_bytes {
            return Err(StorageHostError::Limit(StorageLimit::NamespaceBytes(
                limits.max_namespace_bytes,
            )));
        }
        Ok(Self {
            _writer_lock: writer_lock,
            interface: grant.interface,
            access: grant.access,
            namespace,
            limits,
            bounds,
            ledger,
            entries: BTreeMap::new(),
            usage,
            handles: BTreeMap::new(),
            pending_delete: BTreeSet::new(),
            next_handle: 1,
            next_file_identity: 1,
            evidence: StorageEvidence::default(),
            lease: Some(lease),
            finalized: false,
            failed: false,
            saved: false,
        })
    }

    fn open_generation(
        namespace: &Namespace,
        limits: &StorageLimits,
        bounds: StorageBounds,
    ) -> Result<(FileLockGuard, Usage), StorageHostError> {
        // This is the one defined lock order: `Namespace::resolve` already holds the base lease
        // before the generation lease is taken here.
        let lease = namespace.directory.open_private("lease.lock", false)?;
        let lease = FileLock::new("storage.generation_lease", bounds.lock_timeout, None)
            .acquire_blocking(lease, None)
            .map_err(lease_error)?;

        let usage =
            usage_with_directory_entry(scan_usage(&namespace.directory, limits.max_entries())?)?;
        let data = &namespace.data_directory;
        for token in data.entries_bounded(limits.max_entries())? {
            if logical_file(data, &token)?.len > limits.max_file_bytes {
                return Err(StorageHostError::Limit(StorageLimit::FileBytes(
                    limits.max_file_bytes,
                )));
            }
        }
        Ok((lease, usage))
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
    pub fn open_handle_count(&self) -> usize {
        self.handles.len()
    }

    #[must_use]
    pub const fn has_saved(&self) -> bool {
        self.saved
    }

    pub(crate) fn note_call(&mut self) -> Result<(), StorageHostError> {
        if self.failed {
            return Err(StorageHostError::Io);
        }
        self.evidence.operations = self
            .evidence
            .operations
            .checked_add(1)
            .ok_or(StorageHostError::Arithmetic)?;
        Ok(())
    }

    pub(crate) fn charge_read(&mut self, bytes: u64) -> Result<(), StorageHostError> {
        if bytes > self.bounds.read_bytes_per_call {
            return Err(StorageHostError::Limit(StorageLimit::ReadBytes(
                self.bounds.read_bytes_per_call,
            )));
        }
        self.evidence.read_bytes = self
            .evidence
            .read_bytes
            .checked_add(bytes)
            .ok_or(StorageHostError::Arithmetic)?;
        Ok(())
    }

    pub(crate) fn charge_write(&mut self, bytes: u64) -> Result<(), StorageHostError> {
        if self.access != StorageAccess::ReadWrite {
            return Err(StorageHostError::PermissionDenied);
        }
        if bytes > self.bounds.write_bytes_per_call {
            return Err(StorageHostError::Limit(StorageLimit::WriteBytes(
                self.bounds.write_bytes_per_call,
            )));
        }
        self.evidence.write_bytes = self
            .evidence
            .write_bytes
            .checked_add(bytes)
            .ok_or(StorageHostError::Arithmetic)?;
        Ok(())
    }

    pub(crate) fn note_quota_denial(&mut self) {
        self.evidence.quota_denials = self.evidence.quota_denials.saturating_add(1);
    }

    pub(crate) fn validate_name(name: &str) -> Result<(), StorageHostError> {
        if name.is_empty()
            || name.len() > 128
            || !name.as_bytes()[0].is_ascii_lowercase() && !name.as_bytes()[0].is_ascii_digit()
            || !name.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'.' | b'_' | b'-')
            })
            || name == "."
            || name == ".."
        {
            return Err(StorageHostError::InvalidName);
        }
        Ok(())
    }

    pub(crate) fn logical_token(&self, name: &str) -> Result<String, StorageHostError> {
        Self::validate_name(name)?;
        Ok(logical_path_token(
            &self.namespace.base_token,
            &self.namespace.generation_token,
            name,
        ))
    }

    pub(crate) fn ensure_entry(&mut self, name: &str) -> Result<String, StorageHostError> {
        let token = self.logical_token(name)?;
        if !self.entries.contains_key(&token) {
            let metadata = self.namespace.data_directory.metadata(&token)?;
            let (exists, size) = match metadata {
                Some(metadata)
                    if metadata.kind == EntryKind::File
                        && metadata.nlink == 1
                        && metadata.len <= self.limits.max_file_bytes =>
                {
                    let _ = self.namespace.data_directory.open_private(&token, false)?;
                    (true, metadata.len)
                }
                Some(_) => {
                    return Err(self
                        .namespace
                        .data_directory
                        .corrupt(&token, "logical-file"));
                }
                None => (false, 0),
            };
            let identity = if exists {
                self.allocate_file_identity()?
            } else {
                0
            };
            self.entries.insert(
                token.clone(),
                FileEntry {
                    exists,
                    size,
                    identity,
                },
            );
        }
        Ok(token)
    }

    pub(crate) fn allocate_file_identity(&mut self) -> Result<u64, StorageHostError> {
        let identity = self.next_file_identity;
        self.next_file_identity = self
            .next_file_identity
            .checked_add(1)
            .ok_or(StorageHostError::Arithmetic)?;
        Ok(identity)
    }

    // Growth must be counted before private data is touched, or concurrent root users could
    // overrun the accounted quota.
    pub(crate) fn reserve_candidate(
        &mut self,
        changes: &[(&str, Option<u64>)],
    ) -> Result<PlannedMutation, StorageHostError> {
        let mut planned = Vec::with_capacity(changes.len());
        for (token, after) in changes {
            if after.is_some_and(|length| length > self.limits.max_file_bytes) {
                return Err(StorageHostError::Limit(StorageLimit::FileBytes(
                    self.limits.max_file_bytes,
                )));
            }
            let before = self
                .namespace
                .data_directory
                .metadata(token)?
                .map(|metadata| metadata.len);
            planned.push(PlannedChange {
                token: (*token).to_owned(),
                before,
                after: *after,
            });
        }
        let usage = self.usage_after(planned.iter().map(|change| (change.before, change.after)))?;
        let counted_bytes = usage.bytes.max(self.usage.bytes);
        let grown = self
            .ledger
            .grow(counted_bytes, counted_bytes - self.usage.bytes);
        if matches!(grown, Err(StorageHostError::Limit(_))) {
            self.note_quota_denial();
        }
        grown?;
        Ok(PlannedMutation {
            changes: planned,
            usage,
            counted_bytes,
        })
    }

    pub(crate) fn write_direct(
        &mut self,
        token: &str,
        bytes: Option<&[u8]>,
        planned: PlannedMutation,
    ) -> Result<(), StorageHostError> {
        let directory = &self.namespace.data_directory;
        let result = match bytes {
            Some(bytes) => (|| {
                let mut file = directory.open_private(token, true)?;
                file.write_all(bytes)
                    .map_err(|source| directory.io_error(source))?;
                file.set_len(bytes.len() as u64)
                    .map_err(|source| directory.io_error(source))
            })(),
            None => directory.remove_file(token),
        };
        self.after_mutation(result, planned)
    }

    pub(crate) fn write_range(
        &mut self,
        token: &str,
        offset: u64,
        bytes: &[u8],
        planned: PlannedMutation,
    ) -> Result<(), StorageHostError> {
        use std::os::unix::fs::FileExt as _;
        let directory = &self.namespace.data_directory;
        let result = (|| {
            let file = directory.open_private(token, false)?;
            file.write_all_at(bytes, offset)
                .map_err(|source| directory.io_error(source))
        })();
        self.after_mutation(result, planned)
    }

    pub(crate) fn truncate_direct(
        &mut self,
        token: &str,
        size: u64,
        planned: PlannedMutation,
    ) -> Result<(), StorageHostError> {
        let directory = &self.namespace.data_directory;
        let result = (|| {
            directory
                .open_private(token, false)?
                .set_len(size)
                .map_err(|source| directory.io_error(source))
        })();
        self.after_mutation(result, planned)
    }

    pub(crate) fn after_mutation(
        &mut self,
        result: Result<(), StorageHostError>,
        planned: PlannedMutation,
    ) -> Result<(), StorageHostError> {
        let measured = match &result {
            Ok(()) => {
                self.saved = true;
                Ok(planned.usage)
            }
            Err(_) => self
                .observed_usage(&planned)
                .inspect_err(StorageHostError::trace_io_failure),
        };
        // An unmeasured result leaves the planned growth counted, so the total is never too low.
        let settled = measured.and_then(|usage| {
            self.ledger.settle(planned.counted_bytes, usage.bytes)?;
            self.usage = usage;
            Ok(())
        });
        let result = result.and(settled);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn observed_usage(&self, planned: &PlannedMutation) -> Result<Usage, StorageHostError> {
        let mut sizes = Vec::with_capacity(planned.changes.len());
        for change in &planned.changes {
            let after = self
                .namespace
                .data_directory
                .metadata(&change.token)?
                .map(|metadata| metadata.len);
            sizes.push((change.before, after));
        }
        self.usage_after(sizes)
    }

    fn usage_after(
        &self,
        sizes: impl IntoIterator<Item = (Option<u64>, Option<u64>)>,
    ) -> Result<Usage, StorageHostError> {
        let mut usage = self.usage;
        for sizes in sizes {
            match sizes {
                (None, None) => {}
                (None, Some(length)) => {
                    usage.entries = usage
                        .entries
                        .checked_add(1)
                        .ok_or(StorageHostError::Arithmetic)?;
                    usage.bytes = usage
                        .bytes
                        .checked_add(ENTRY_CHARGE)
                        .and_then(|bytes| bytes.checked_add(length))
                        .ok_or(StorageHostError::Arithmetic)?;
                }
                (Some(length), None) => {
                    usage.entries = usage
                        .entries
                        .checked_sub(1)
                        .ok_or(StorageHostError::Arithmetic)?;
                    usage.bytes = usage
                        .bytes
                        .checked_sub(ENTRY_CHARGE)
                        .and_then(|bytes| bytes.checked_sub(length))
                        .ok_or(StorageHostError::Arithmetic)?;
                }
                (Some(previous), Some(length)) => {
                    usage.bytes = usage
                        .bytes
                        .checked_sub(previous)
                        .and_then(|bytes| bytes.checked_add(length))
                        .ok_or(StorageHostError::Arithmetic)?;
                }
            }
        }
        Ok(usage)
    }

    pub fn abort(mut self) -> StorageEvidence {
        self.close_all_handles();
        self.finalized = true;
        self.lease.take();
        std::mem::take(&mut self.evidence)
    }
    pub fn finish_read(self) -> Result<StorageEvidence, StorageHostError> {
        if self.failed {
            return Err(StorageHostError::Io);
        }
        if !self.handles.is_empty() {
            return Err(StorageHostError::Busy);
        }
        Ok(self.abort())
    }
    #[must_use]
    pub fn finalization_budget(&self) -> Duration {
        self.bounds.finalization_budget
    }
    pub fn commit(self) -> Result<StorageEvidence, StorageHostError> {
        self.finish_read()
    }
    pub fn commit_before(self, deadline: Instant) -> Result<StorageEvidence, StorageHostError> {
        if Instant::now() >= deadline {
            return Err(StorageHostError::Timeout);
        }
        self.finish_read()
    }
    fn close_all_handles(&mut self) {
        let count = self.handles.len();
        self.handles.clear();
        for _ in 0..count {
            self.ledger.release_handle();
        }
    }
}

impl Drop for StorageHandle {
    fn drop(&mut self) {
        if self.finalized {
            return;
        }
        self.close_all_handles();
        self.lease.take();
        self.finalized = true;
    }
}

pub(crate) fn monotonic_ns() -> Result<u64, StorageHostError> {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    u64::try_from(START.get_or_init(Instant::now).elapsed().as_nanos())
        .or(Err(StorageHostError::Arithmetic))
}
pub(crate) fn wall_ms() -> Result<u64, StorageHostError> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .or(Err(StorageHostError::Clock))?
            .as_millis(),
    )
    .or(Err(StorageHostError::Arithmetic))
}

#[cfg(test)]
mod tests {
    use crate::{
        Durability, OpenOptions, StorageGrantRequest, StorageHandle, StorageHost, StorageHostError,
        StorageLimits,
        layout::{scan_root_usage, scan_usage, usage_with_directory_entry},
    };
    use dekopon_capability::{StorageAccess, StorageInterface, StorageScope};

    fn probe_host(limits: StorageLimits) -> (tempfile::TempDir, StorageHost) {
        let temporary = tempfile::tempdir().expect("temporary directory");
        let directory = temporary.path().canonicalize().expect("canonical tempdir");
        let host =
            StorageHost::open(directory.join("storage"), limits).expect("durable-files host");
        (temporary, host)
    }

    fn vfs_request(invocation: &str, access: StorageAccess) -> StorageGrantRequest {
        StorageGrantRequest::new(
            invocation.parse().expect("invocation"),
            "probe.vfs".parse().expect("capability"),
            "storage-probe".parse().expect("provider"),
            StorageInterface::DurableFiles,
            access,
            StorageScope::SharedConversation,
            "reviewer".parse().expect("agent"),
            "slack",
            "test-slack",
            "c0123abc",
            "c0123abc:1712345678.000100",
        )
    }

    fn vfs_transaction(host: &StorageHost, invocation: &str) -> StorageHandle {
        let grant = host
            .grant(vfs_request(invocation, StorageAccess::ReadWrite))
            .expect("grant");
        host.begin(grant).expect("transaction")
    }

    #[test]
    fn every_contender_for_a_held_namespace_times_out_within_one_lock_timeout() {
        use crate::{
            StorageBounds,
            namespace::{GRANT_DEADLINE, LEASE_DEADLINE},
        };
        use std::{sync::Barrier, thread, time::Duration};

        let temporary = tempfile::tempdir().unwrap();
        let host = StorageHost::open_with_bounds(
            temporary.path().canonicalize().unwrap().join("storage"),
            StorageLimits::default(),
            StorageBounds {
                lock_timeout: Duration::from_millis(200),
                ..StorageBounds::default()
            },
        )
        .unwrap();
        let grant = host
            .grant(vfs_request("lease-held", StorageAccess::ReadOnly))
            .unwrap();
        let held = host.begin(grant).unwrap();

        const CONTENDERS: usize = 3;
        let barrier = Barrier::new(CONTENDERS);
        thread::scope(|scope| {
            let workers = (0..CONTENDERS)
                .map(|index| {
                    let request =
                        vfs_request(&format!("lease-contender-{index}"), StorageAccess::ReadOnly);
                    let host = &host;
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        let result = host.grant(request).map(|_| ());
                        assert!(
                            matches!(result, Err(StorageHostError::Timeout)),
                            "{result:?}"
                        );
                        (GRANT_DEADLINE.get().unwrap(), LEASE_DEADLINE.get())
                    })
                })
                .collect::<Vec<_>>();
            let mut leases = 0;
            for worker in workers {
                let (deadline, lease) = worker.join().unwrap();
                if let Some(lease) = lease {
                    assert_eq!(lease, deadline);
                    leases += 1;
                }
            }
            assert!(leases > 0, "no contender reached the file lock");
        });
        held.finish_read().unwrap();
    }

    #[test]
    fn only_a_new_or_unfinished_generation_syncs_its_lease_and_directory() {
        use crate::layout::SYNCED_INODES;
        use std::{fs, os::unix::fs::MetadataExt as _};

        let (temporary, host) = probe_host(StorageLimits::default());
        let check_creation = |host: &StorageHost, invocation: &str| {
            let handle = vfs_transaction(host, invocation);
            let directory = handle.namespace.directory.path();
            let lease = directory.join("lease.lock");
            let expected = [
                fs::metadata(&lease).unwrap().ino(),
                fs::metadata(directory).unwrap().ino(),
            ];
            assert!(SYNCED_INODES.take().windows(2).any(|pair| pair == expected));
            lease
        };
        let lease = check_creation(&host, "first");
        drop(vfs_transaction(&host, "second"));
        assert!(SYNCED_INODES.take().is_empty());
        drop(host);

        let root = temporary.path().canonicalize().unwrap().join("storage");
        let host = StorageHost::open(root, StorageLimits::default()).unwrap();
        SYNCED_INODES.take();
        drop(vfs_transaction(&host, "reopened"));
        assert!(SYNCED_INODES.take().is_empty());
        fs::remove_file(lease).unwrap();
        check_creation(&host, "unfinished");
    }

    #[test]
    fn a_missing_vfs_entry_reports_handle_corruption() {
        let (_temporary, host) = probe_host(StorageLimits::default());
        let mut invocation = vfs_transaction(&host, "missing");
        assert!(matches!(
            invocation.vfs_entry("missing"),
            Err(StorageHostError::Corrupt {
                scope: "handle-entry",
                ..
            })
        ));
    }

    #[test]
    fn writes_are_visible_before_finalization_and_survive_abort() {
        let (_temporary, host) = probe_host(StorageLimits::default());
        let mut invocation = vfs_transaction(&host, "direct-write");
        let handle = invocation
            .vfs_open(
                "direct.db",
                OpenOptions {
                    read: true,
                    write: true,
                    create: true,
                    ..OpenOptions::default()
                },
            )
            .expect("open");
        invocation
            .vfs_write_at(handle, 0, b"visible")
            .expect("write");
        let token = invocation.logical_token("direct.db").expect("token");
        assert_eq!(
            invocation
                .namespace
                .data_directory
                .read_bounded(&token, 64)
                .expect("native read"),
            b"visible"
        );
        invocation.abort();
        let mut next = vfs_transaction(&host, "after-abort");
        let handle = next
            .vfs_open(
                "direct.db",
                OpenOptions {
                    read: true,
                    ..OpenOptions::default()
                },
            )
            .expect("reopen");
        assert_eq!(next.vfs_read_at(handle, 0, 64).expect("read"), b"visible");
        next.vfs_close(handle).expect("close");
        next.finish_read().expect("finish");
    }

    #[test]
    fn a_mutation_reads_no_directory_and_leaves_the_cached_usage_exact() {
        const SCANS_ALLOWED: u64 = 0;
        const FILES: u64 = 8;
        const FRAMES: u64 = 64;
        const FRAME: u64 = 512;

        let (_temporary, host) = probe_host(StorageLimits::default());
        let mut transaction = vfs_transaction(&host, "incremental-accounting");
        let opened = crate::layout::directory_scans();
        assert!(opened > 0, "directory-scan instrumentation is dead");
        let mut handles = Vec::new();
        for index in 0..FILES {
            handles.push(
                transaction
                    .vfs_open(
                        &format!("shard{index}.db"),
                        OpenOptions {
                            read: true,
                            write: true,
                            create: true,
                            ..OpenOptions::default()
                        },
                    )
                    .expect("open"),
            );
        }
        let created = crate::layout::directory_scans();
        assert_eq!(
            created - opened,
            SCANS_ALLOWED,
            "creating {FILES} files read the namespace"
        );

        for handle in handles.drain(1..) {
            transaction.vfs_close(handle).expect("close");
        }
        let frame = vec![0x5a_u8; usize::try_from(FRAME).expect("bounded frame")];
        for index in 0..FRAMES {
            transaction
                .vfs_write_at(handles[0], index * FRAME, &frame)
                .expect("append");
        }
        let appended = crate::layout::directory_scans();
        assert_eq!(
            appended - created,
            SCANS_ALLOWED,
            "{FRAMES} appends read the namespace: accounting is rescanning the tree per write"
        );

        transaction
            .vfs_rename_atomic("shard1.db", "shard1.moved.db", true, Durability::Full)
            .expect("rename");
        transaction
            .vfs_remove("shard2.db", Durability::Full)
            .expect("remove");
        assert_eq!(
            crate::layout::directory_scans() - appended,
            SCANS_ALLOWED,
            "a rename and a removal read the namespace"
        );

        let walked = usage_with_directory_entry(
            scan_usage(
                &transaction.namespace.directory,
                transaction.limits.max_entries(),
            )
            .expect("ground truth"),
        )
        .expect("ground truth");
        assert_eq!(
            transaction.usage, walked,
            "the usage carried across {FILES} creations, {FRAMES} appends, a rename, and a \
             removal disagrees with the tree it describes"
        );

        transaction.vfs_close(handles[0]).expect("close");
        transaction.commit().expect("finish");
    }

    #[test]
    fn growth_whose_result_cannot_be_measured_stays_counted() {
        const MAX: u64 = 1024 * 1024;
        const GROWTH: u64 = 64 * 1024;
        let (_temporary, host) = probe_host(StorageLimits {
            max_root_bytes: MAX,
            max_namespace_bytes: MAX,
            max_file_bytes: MAX,
            ..StorageLimits::default()
        });
        let mut writer = vfs_transaction(&host, "unknown-outcome");
        let handle = writer
            .vfs_open(
                "main.db",
                OpenOptions {
                    write: true,
                    create: true,
                    ..OpenOptions::default()
                },
            )
            .expect("open");
        let (used, _) = scan_root_usage(&host.inner.layout, MAX).expect("usage");
        let token = writer.logical_token("main.db").expect("token");
        let mut planned = writer
            .reserve_candidate(&[(&token, Some(GROWTH))])
            .expect("the growth fits");
        "not/a/name".clone_into(&mut planned.changes[0].token);
        assert!(matches!(
            writer.after_mutation(Err(StorageHostError::Io), planned),
            Err(StorageHostError::Io)
        ));
        assert!(matches!(writer.vfs_size(handle), Err(StorageHostError::Io)));
        drop(writer);

        let free = MAX - used.bytes - GROWTH;
        assert!(matches!(
            host.inner.ledger.grow(0, free + 1),
            Err(StorageHostError::Limit(crate::StorageLimit::RootBytes))
        ));
        host.inner
            .ledger
            .grow(0, free)
            .expect("only the growth is held");
        vfs_transaction(&host, "next").commit().expect("next visit");
    }

    #[test]
    fn appending_frames_never_recommits_to_the_whole_file() {
        const FRAME: u64 = 4096;
        const FRAMES: u64 = 1_000;

        let (_temporary, host) = probe_host(StorageLimits::default());
        let mut transaction = vfs_transaction(&host, "append-cost");
        let handle = transaction
            .vfs_open(
                "wal.db",
                OpenOptions {
                    read: true,
                    write: true,
                    create: true,
                    ..OpenOptions::default()
                },
            )
            .expect("open");
        let frame = vec![0x5a_u8; usize::try_from(FRAME).expect("bounded frame")];
        let before = crate::key::hashed_bytes();
        let started = std::time::Instant::now();
        for index in 0..FRAMES {
            transaction
                .vfs_write_at(handle, index * FRAME, &frame)
                .expect("append");
        }
        let hashed = crate::key::hashed_bytes() - before;
        let elapsed = started.elapsed();
        let written = FRAMES * FRAME;
        println!("{FRAMES} appends of {FRAME} B hashed {hashed} bytes in {elapsed:?}");
        assert!(
            hashed <= written,
            "{FRAMES} appends totalling {written} bytes hashed {hashed} bytes: \
             the reservation path is committing to complete file contents"
        );

        transaction.vfs_close(handle).expect("close");
        transaction.commit().expect("finish");
    }
}
