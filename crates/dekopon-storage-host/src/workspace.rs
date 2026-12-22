use dekopon_sync::Mutex;
use std::{
    collections::{BinaryHeap, HashMap, HashSet, VecDeque},
    fmt,
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Write as _},
    os::unix::fs::{DirBuilderExt as _, FileExt as _, MetadataExt as _, OpenOptionsExt as _},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dekopon_capability::{StorageAccess, StorageRetention};
use dekopon_core::{InvocationId, spool::SpoolInfo};
use dekopon_sync::{KeyedLock, KeyedLockGuard, Refused};

use crate::{
    RetentionPolicies, StorageEvidence, StorageHostError, StorageLimits,
    fs_quota::{BrokerLedger, FsConfig, PoolLedger, PoolUsage, QuotaLimit, QuotaRefusal},
    key::{DOMAIN_DECISION_EVIDENCE, commitment},
    pool_identity::{PoolCarry, PoolIdentity},
    workspace_path::{MAX_HOST_PATH_BYTES, WsPath, decode_component},
};

pub const MAX_LIST_ENTRIES: u32 = 1_024;
const BLOCK: u64 = 4_096;
const SPOOL_DIR: &str = "spool";
const SPOOL_RECORDS: &str = "spools";
const SPOOL_COPY_CHUNK: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    NotFound,
    AlreadyExists,
    InvalidPath,
    NameTooLong,
    NotADirectory,
    IsADirectory,
    NotEmpty,
    PermissionDenied,
    QuotaExceeded(QuotaRefusal),
    Closed,
    Io,
}

impl Failure {
    const fn label(self) -> &'static str {
        match self {
            Self::NotFound => "not-found",
            Self::AlreadyExists => "already-exists",
            Self::InvalidPath => "invalid-path",
            Self::NameTooLong => "name-too-long",
            Self::NotADirectory => "not-a-directory",
            Self::IsADirectory => "is-a-directory",
            Self::NotEmpty => "not-empty",
            Self::PermissionDenied => "permission-denied",
            Self::QuotaExceeded(refusal) => refusal.limit.label(),
            Self::Closed => "closed",
            Self::Io => "io",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkspaceError {
    pub path: String,
    pub failure: Failure,
}

impl WorkspaceError {
    pub(crate) fn new(path: &WsPath, failure: Failure) -> Self {
        Self::at(&path.to_string(), failure)
    }

    #[must_use]
    pub fn at(path: &str, failure: Failure) -> Self {
        Self {
            path: path.to_owned(),
            failure,
        }
    }

    fn io(path: &WsPath, error: &io::Error) -> Self {
        let failure = failure_of(error);
        if failure == Failure::Io {
            crate::trace_io_failure(error);
        }
        Self::new(path, failure)
    }
}

impl std::error::Error for WorkspaceError {}

impl fmt::Display for WorkspaceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.failure {
            Failure::QuotaExceeded(refusal) if refusal.limit == QuotaLimit::FreeDisk => write!(
                f,
                "write to {} refused by {}: {} bytes free, floor {}, needed {} more",
                self.path,
                refusal.limit.label(),
                refusal.used,
                refusal.cap,
                refusal.requested
            ),
            Failure::QuotaExceeded(refusal) => write!(
                f,
                "write to {} refused by {}: used {} of {}, needed {} more",
                self.path,
                refusal.limit.label(),
                refusal.used,
                refusal.cap,
                refusal.requested
            ),
            Failure::NotFound
            | Failure::AlreadyExists
            | Failure::InvalidPath
            | Failure::NameTooLong
            | Failure::NotADirectory
            | Failure::IsADirectory
            | Failure::NotEmpty
            | Failure::PermissionDenied
            | Failure::Closed
            | Failure::Io => write!(f, "{}: {:?}", self.path, self.failure),
        }
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "io::ErrorKind is non-exhaustive; every other kind is an I/O failure"
)]
fn failure_of(error: &io::Error) -> Failure {
    match error.kind() {
        io::ErrorKind::NotFound => Failure::NotFound,
        io::ErrorKind::AlreadyExists => Failure::AlreadyExists,
        io::ErrorKind::NotADirectory => Failure::NotADirectory,
        io::ErrorKind::IsADirectory => Failure::IsADirectory,
        io::ErrorKind::DirectoryNotEmpty => Failure::NotEmpty,
        io::ErrorKind::InvalidFilename => Failure::NameTooLong,
        _ => Failure::Io,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EntryKind {
    File,
    Directory,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EntryStat {
    pub kind: EntryKind,
    pub size: u64,
    pub modified_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirEntry {
    pub name: String,
    pub stat: EntryStat,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Listing {
    pub entries: Vec<DirEntry>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageFrom {
    Empty,
    Current,
}

#[derive(Debug)]
struct Shared {
    ledger: BrokerLedger,
    lock_timeout: Duration,
    stage_seq: AtomicU64,
}

// The map's lock never covers pool file I/O: only pool creation and the sweeper's rename.
#[derive(Debug)]
pub(crate) struct Workspace {
    pools_root: PathBuf,
    trash: PathBuf,
    config: FsConfig,
    shared: Arc<Shared>,
    pools: Mutex<HashMap<PoolIdentity, Arc<PoolState>>>,
    trash_seq: AtomicU64,
    carrying: Mutex<()>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Carried {
    pub pools: u64,
    pub files: u64,
    pub newer: u64,
    pub present: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct WorkspaceSweep {
    pub(crate) examined: u64,
    pub(crate) deleted: u64,
}

fn private_dir(path: &Path) -> io::Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(path)
}

impl Workspace {
    // Stage files were never committed, so boot deletes them.
    pub(crate) fn boot(root: &Path, limits: &StorageLimits) -> Result<Self, StorageHostError> {
        let config = limits.fs.clone();
        let io_error = |path: &Path| {
            let path = path.to_owned();
            move |source| StorageHostError::RootIo { path, source }
        };
        let pools_root = root.join("pools");
        let trash = root.join("trash");
        if trash.is_dir() {
            for entry in fs::read_dir(&trash).map_err(io_error(&trash))? {
                let path = entry.map_err(io_error(&trash))?.path();
                fs::remove_dir_all(&path).map_err(io_error(&path))?;
            }
        }
        let mut found = Vec::new();
        if pools_root.is_dir() {
            discover(&pools_root, &mut Vec::new(), &mut found).map_err(io_error(&pools_root))?;
        }
        let mut counted = Vec::with_capacity(found.len());
        let mut total = 0_u64;
        let mut stale = 0_u64;
        let mut entries = 0_u64;
        for (identity, dir) in found {
            let stage = dir.join("stage");
            private_dir(&stage).map_err(io_error(&stage))?;
            for file in fs::read_dir(&stage).map_err(io_error(&stage))? {
                let path = file.map_err(io_error(&stage))?.path();
                fs::remove_file(&path).map_err(io_error(&path))?;
                stale += 1;
            }
            let tree = dir.join("tree");
            private_dir(&tree).map_err(io_error(&tree))?;
            let (bytes, files) = recount(&tree).map_err(io_error(&tree))?;
            total = total.saturating_add(bytes);
            entries = entries.saturating_add(files);
            counted.push((identity, dir, bytes, files));
        }
        let shared = Arc::new(Shared {
            ledger: BrokerLedger::new(&config, root.to_owned(), total),
            lock_timeout: Duration::from_millis(limits.lock_timeout_ms),
            stage_seq: AtomicU64::new(0),
        });
        let pools = counted
            .into_iter()
            .map(|(identity, dir, bytes, files)| {
                let pool = PoolState::new(&config, &shared, identity.clone(), dir, bytes, files);
                (identity, Arc::new(pool))
            })
            .collect::<HashMap<_, _>>();
        tracing::info!(
            event = "storage_fs_boot",
            storage.fs.pools = pools.len(),
            storage.fs.used_bytes = total,
            storage.fs.entries = entries,
            storage.fs.max_total_bytes = config.max_total_bytes,
            storage.fs.headroom_bytes = config.max_total_bytes.saturating_sub(total),
            storage.fs.stale_stage_files = stale,
            "storage.fs.boot"
        );
        Ok(Self {
            pools_root,
            trash,
            config,
            shared,
            pools: Mutex::new("workspace.pools", pools),
            trash_seq: AtomicU64::new(0),
            carrying: Mutex::new("workspace.carry", ()),
        })
    }

    pub(crate) fn pool(&self, identity: &PoolIdentity) -> Result<Arc<Pool>, StorageHostError> {
        let mut pools = self.pools.lock();
        if let Some(pool) = pools.get(identity) {
            return Ok(Pool::handle(Arc::clone(pool)));
        }
        // Made here, not at boot, so a broker that never grants `workspace` leaves the root as an
        // older broker expects it.
        let dir = self.pools_root.join(identity.key_path());
        for sub in ["tree", "stage"] {
            let path = dir.join(sub);
            private_dir(&path).map_err(|source| StorageHostError::RootIo { path, source })?;
        }
        let pool = Arc::new(PoolState::new(
            &self.config,
            &self.shared,
            identity.clone(),
            dir,
            0,
            0,
        ));
        pools.insert(identity.clone(), Arc::clone(&pool));
        Ok(Pool::handle(pool))
    }

    pub(crate) fn carry(&self, carry: &PoolCarry<'_>) -> Result<Carried, WorkspaceError> {
        let _carrying = self.carrying.lock();
        let threads = carry
            .threads
            .iter()
            .map(String::as_str)
            .collect::<HashSet<_>>();
        let mut sources = self
            .pools
            .lock()
            .iter()
            .filter_map(|(identity, pool)| {
                identity
                    .carried_to(carry, &threads)
                    .map(|into| (identity.components(), Arc::clone(pool), into))
            })
            .collect::<Vec<_>>();
        sources.sort_by(|left, right| left.0.cmp(&right.0));
        let mut carried = Carried::default();
        let result = sources.into_iter().try_for_each(|(_, from, into)| {
            let into = self.pool(&into).map_err(|error| {
                let source = if let StorageHostError::RootIo { source, .. } = &error {
                    Some(source)
                } else {
                    None
                };
                dekopon_core::warn_event!(
                    event: "storage_fs_carry_pool_failed",
                    class: error.class(),
                    error: &error,
                    error.kind = source.map(|source| tracing::field::debug(source.kind()))
                );
                WorkspaceError::at("/", source.map_or(Failure::Io, failure_of))
            })?;
            into.touch();
            carried.pools += 1;
            carry_tree(&from, &into, carry.moved_at, &mut carried)
        });
        match &result {
            Ok(()) => tracing::info!(
                event = "storage_fs_carried",
                storage.fs.pools = carried.pools,
                storage.fs.files.copied = carried.files,
                storage.fs.files.skipped.newer = carried.newer,
                storage.fs.files.skipped.present = carried.present,
                "storage.fs.carried"
            ),
            Err(error) => dekopon_core::warn_event!(
                event: "storage_fs_carry_stopped",
                class: error.failure.label(),
                error: error,
                storage.fs.pools = carried.pools,
                storage.fs.files.copied = carried.files,
                storage.fs.files.skipped.newer = carried.newer,
                storage.fs.files.skipped.present = carried.present
            ),
        }
        result.map(|()| carried)
    }

    pub(crate) fn spool(
        &self,
        identity: &PoolIdentity,
        name: &str,
        source: &File,
        len: u64,
    ) -> Result<String, WorkspaceError> {
        let raw = format!("{SPOOL_DIR}/{name}");
        if name.is_empty() || name.contains(['/', '\n', '\r']) {
            return Err(WorkspaceError::at(&raw, Failure::InvalidPath));
        }
        let path = WsPath::parse(&raw).map_err(|failure| WorkspaceError::at(&raw, failure))?;
        if !self.pools.lock().contains_key(identity) {
            if let Some(root) = self.pools_root.parent() {
                private_dir(root).map_err(host_failure(&path))?;
            }
            self.shared
                .ledger
                .check_first_spool(&self.config, identity.agent(), 0..len, allocation(len))
                .map_err(|cause| WorkspaceError::new(&path, Failure::QuotaExceeded(cause)))?;
        }
        let pool = self.pool(identity).map_err(|error| {
            error.trace_io_failure();
            WorkspaceError::new(&path, Failure::Io)
        })?;
        pool.touch();
        if !pool.make_parents(&path)? {
            return Err(WorkspaceError::new(&path, Failure::NotADirectory));
        }
        let staged = loop {
            let attempt = pool.stage(&raw, StageFrom::Empty).and_then(|mut staged| {
                staged.staging.copy_range(source, len)?;
                Ok(staged)
            });
            match attempt {
                Ok(staged) => break staged,
                Err(error) if evictable(&error) && pool.remove_recorded(None)? => {}
                Err(error) => return Err(error),
            }
        };
        if !pool.publish_spool(name.to_owned(), path.clone(), staged)? {
            return Err(WorkspaceError::new(&path, Failure::AlreadyExists));
        }
        Ok(raw)
    }

    pub(crate) fn list_spools(
        &self,
        before: SystemTime,
        after: Option<&str>,
    ) -> Result<Vec<SpoolInfo>, WorkspaceError> {
        let mut page = std::collections::BTreeMap::new();
        let pools: Vec<_> = self.pools.lock().values().cloned().collect();
        for pool in pools {
            for record in pool.spools.lock().iter() {
                if after.is_some_and(|cursor| record.id.as_str() <= cursor) {
                    continue;
                }
                let Some(meta) = pool.recorded(record)? else {
                    continue;
                };
                let modified = meta.modified().map_err(host_failure(&record.path))?;
                if modified < before {
                    page.insert(
                        record.id.clone(),
                        SpoolInfo {
                            id: record.id.clone(),
                            bytes: record.version.len,
                            modified,
                        },
                    );
                    if page.len() > 256 {
                        page.pop_last();
                    }
                }
            }
        }
        Ok(page.into_values().collect())
    }

    pub(crate) fn remove_spool(&self, id: &str) -> Result<(), WorkspaceError> {
        // A carry must publish its destination before removal takes the pool snapshot.
        let _carrying = self.carrying.lock();
        let pools: Vec<_> = self.pools.lock().values().cloned().collect();
        for pool in pools {
            pool.remove_recorded(Some(id))?;
        }
        Ok(())
    }

    pub(crate) fn used_bytes(&self) -> u64 {
        self.shared.ledger.used()
    }

    pub(crate) fn sweep(&self, policies: &RetentionPolicies, now: SystemTime) -> WorkspaceSweep {
        let mut summary = WorkspaceSweep::default();
        let candidates = self
            .pools
            .lock()
            .iter()
            .map(|(identity, pool)| (identity.clone(), Arc::clone(pool)))
            .collect::<Vec<_>>();
        for (identity, pool) in candidates {
            summary.examined += 1;
            let Some(StorageRetention::IdleTtl(ttl)) = policies.workspace.get(identity.isolation())
            else {
                continue;
            };
            if !pool.idle_for(*ttl, now) {
                continue;
            }
            let target = self
                .trash
                .join(self.trash_seq.fetch_add(1, Ordering::AcqRel).to_string());
            let moved = {
                let mut pools = self.pools.lock();
                // No session can take the pool while this lock is held, but one may have used it since the
                // first check.
                if Arc::strong_count(&pool) != 2 || !pool.idle_for(*ttl, now) {
                    continue;
                }
                match private_dir(&self.trash).and_then(|()| fs::rename(&pool.dir, &target)) {
                    Ok(()) => {
                        pools.remove(&identity);
                        true
                    }
                    Err(error) => {
                        dekopon_core::warn_event!(
                            event: "storage_fs_sweep_failed",
                            class: error.kind(),
                            error: &error,
                            storage.fs.check = "sweep-rename"
                        );
                        false
                    }
                }
            };
            if moved {
                self.shared.ledger.forget_pool(&pool.ledger);
                if let Err(error) = fs::remove_dir_all(&target) {
                    dekopon_core::warn_event!(
                        event: "storage_fs_sweep_failed",
                        class: error.kind(),
                        error: &error,
                        storage.fs.check = "sweep-remove"
                    );
                }
                summary.deleted += 1;
                tracing::info!(
                    reason = "idle-ttl",
                    bytes = pool.ledger.used(),
                    "storage.fs.sweep.deleted"
                );
            }
        }
        summary
    }

    // Publishes never sync, so this flushes workspace file data as well as the renames.
    pub(crate) fn flush(&self) {
        if !self.pools_root.is_dir() {
            return;
        }
        #[cfg(target_os = "linux")]
        let flushed = File::open(&self.pools_root)
            .and_then(|root| rustix::fs::syncfs(&root).map_err(std::io::Error::from));
        #[cfg(not(target_os = "linux"))]
        let flushed: std::io::Result<()> = {
            rustix::fs::sync();
            Ok(())
        };
        let used = self.used_bytes();
        match flushed {
            Ok(()) => tracing::info!(
                event = "storage_fs_flushed",
                storage.fs.used_bytes = used,
                storage.fs.max_total_bytes = self.config.max_total_bytes,
                "storage.fs.flushed"
            ),
            Err(error) => dekopon_core::warn_event!(
                event: "storage_fs_flush_failed",
                class: "flush",
                error: &error,
                storage.fs.used_bytes = used
            ),
        }
    }
}

fn discover(
    dir: &Path,
    components: &mut Vec<String>,
    found: &mut Vec<(PoolIdentity, PathBuf)>,
) -> io::Result<()> {
    if components.len() >= 3
        && PoolIdentity::depth(&components[1], &components[2]) == Some(components.len())
    {
        if let Some(identity) = PoolIdentity::from_components(components) {
            found.push((identity, dir.to_owned()));
        }
        return Ok(());
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        components.push(name);
        discover(&entry.path(), components, found)?;
        components.pop();
    }
    Ok(())
}

fn recount(dir: &Path) -> io::Result<(u64, u64)> {
    let mut bytes = 0_u64;
    let mut entries = 0_u64;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let meta = fs::symlink_metadata(entry.path())?;
        entries += 1;
        if meta.is_dir() {
            let (sub_bytes, sub_entries) = recount(&entry.path())?;
            bytes = bytes.saturating_add(sub_bytes);
            entries = entries.saturating_add(sub_entries);
        } else {
            bytes = bytes.saturating_add(meta.len());
        }
    }
    Ok((bytes, entries))
}

fn carry_tree(
    from: &PoolState,
    into: &Arc<Pool>,
    moved_at: SystemTime,
    carried: &mut Carried,
) -> Result<(), WorkspaceError> {
    let mut directories = vec![String::new()];
    while let Some(directory) = directories.pop() {
        let mut cursor = None;
        loop {
            let listing = from.list(&directory, cursor.as_deref(), MAX_LIST_ENTRIES)?;
            for entry in listing.entries {
                let raw = format!("{directory}/{}", entry.name);
                match entry.stat.kind {
                    EntryKind::Directory => directories.push(raw),
                    EntryKind::File => carry_file(from, into, &raw, moved_at, carried)?,
                }
            }
            match listing.next_cursor {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
    }
    Ok(())
}

// The mtime and the bytes come from one descriptor: a turn may replace the source file meanwhile.
fn carry_file(
    from: &PoolState,
    into: &Arc<Pool>,
    raw: &str,
    moved_at: SystemTime,
    carried: &mut Carried,
) -> Result<(), WorkspaceError> {
    let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
    let records = from.spools.lock();
    let mut source = match File::open(from.host_path(&path)) {
        Ok(source) => source,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            carried.newer += 1;
            return Ok(());
        }
        Err(error) => return Err(WorkspaceError::io(&path, &error)),
    };
    let meta = source.metadata().map_err(host_failure(&path))?;
    let spool = records
        .iter()
        .find(|record| record.path == path && record.matches(&meta))
        .map(|record| record.id.clone());
    drop(records);
    let modified = meta.modified().map_err(host_failure(&path))?;
    if meta.is_dir() || modified > moved_at {
        carried.newer += 1;
        return Ok(());
    }
    if !into.make_parents(&path)? || into.stat(raw)?.is_some() {
        carried.present += 1;
        return Ok(());
    }
    #[cfg(test)]
    tests::CARRY_GAP.with_borrow_mut(|gap| {
        if let Some(gap) = gap.as_mut() {
            gap();
        }
    });
    let mut staged = into.stage(raw, StageFrom::Empty)?;
    staged.staging.copy_open(&mut source)?;
    staged
        .staging
        .file
        .set_modified(modified)
        .map_err(host_failure(&path))?;
    let published = match spool {
        Some(id) => into.publish_spool(id, path, staged)?,
        None => staged.publish_absent()?,
    };
    if published {
        carried.files += 1;
    } else {
        carried.present += 1;
    }
    Ok(())
}

#[derive(Debug)]
pub struct Pool {
    state: Arc<PoolState>,
    placed: Mutex<HashSet<FileVersion>>,
}

impl std::ops::Deref for Pool {
    type Target = PoolState;

    fn deref(&self) -> &PoolState {
        &self.state
    }
}

#[derive(Debug)]
pub struct PoolState {
    identity: PoolIdentity,
    dir: PathBuf,
    tree: PathBuf,
    stage: PathBuf,
    ledger: PoolLedger,
    locks: KeyedLock<WsPath>,
    shared: Arc<Shared>,
    spools: Mutex<VecDeque<SpoolRecord>>,
}

// A path alone could name a file an agent wrote over a spool, so eviction also matches the inode,
// length and mtime the broker wrote. The device is left out because a remount may renumber it.
#[derive(Debug)]
struct SpoolRecord {
    id: String,
    path: WsPath,
    version: FileVersion,
}

#[derive(Debug, Eq, Hash, PartialEq)]
struct FileVersion {
    ino: u64,
    len: u64,
    mtime: (i64, i64),
}

impl FileVersion {
    fn of(meta: &fs::Metadata) -> Self {
        Self {
            ino: meta.ino(),
            len: meta.len(),
            mtime: (meta.mtime(), meta.mtime_nsec()),
        }
    }
}

impl SpoolRecord {
    fn of(id: String, path: WsPath, meta: &fs::Metadata) -> Self {
        Self {
            id,
            path,
            version: FileVersion::of(meta),
        }
    }

    fn matches(&self, meta: &fs::Metadata) -> bool {
        meta.is_file() && self.version == FileVersion::of(meta)
    }

    fn live(&self, tree: &Path) -> bool {
        match fs::symlink_metadata(tree.join(self.path.encoded())) {
            Ok(meta) => self.matches(&meta),
            Err(error) => error.kind() != io::ErrorKind::NotFound,
        }
    }

    fn line(&self) -> String {
        let (seconds, nanos) = self.version.mtime;
        format!(
            "{} {} {seconds} {nanos} {}\n",
            self.version.ino, self.version.len, self.path
        )
    }

    fn parse(line: &str) -> Option<Self> {
        let mut fields = line.splitn(5, ' ');
        let ino = fields.next()?.parse().ok()?;
        let len = fields.next()?.parse().ok()?;
        let seconds = fields.next()?.parse().ok()?;
        let nanos = fields.next()?.parse().ok()?;
        let raw = fields.next()?;
        let id = raw.strip_prefix("/spool/")?;
        if id.contains('/') || id.is_empty() {
            return None;
        }
        let path = WsPath::parse(raw).ok()?;
        Some(Self {
            id: id.to_owned(),
            path,
            version: FileVersion {
                ino,
                len,
                mtime: (seconds, nanos),
            },
        })
    }
}

// Oldest first, so eviction order survives a restart; records whose file is gone are dropped.
fn load_spools(dir: &Path, tree: &Path) -> VecDeque<SpoolRecord> {
    let text = match fs::read_to_string(dir.join(SPOOL_RECORDS)) {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return VecDeque::new(),
        Err(error) => {
            dekopon_core::warn_event!(
                event: "storage_fs_spool_records_unread",
                class: error.kind(),
                error: &error,
                errno = error.raw_os_error()
            );
            return VecDeque::new();
        }
    };
    let mut unparsed = 0_u64;
    let records = text
        .lines()
        .filter_map(|line| {
            let record = SpoolRecord::parse(line);
            unparsed += u64::from(record.is_none());
            record
        })
        .filter(|record| record.live(tree))
        .collect();
    if unparsed > 0 {
        dekopon_core::warn_event!(
            event: "storage_fs_spool_records_unparsed",
            class: "malformed-record",
            storage.fs.records = unparsed
        );
    }
    records
}

const fn evictable(error: &WorkspaceError) -> bool {
    match error.failure {
        Failure::QuotaExceeded(refusal) => match refusal.limit {
            QuotaLimit::PoolBytes | QuotaLimit::PoolFiles => true,
            QuotaLimit::FileBytes | QuotaLimit::TotalBytes | QuotaLimit::FreeDisk => false,
        },
        Failure::NotFound
        | Failure::AlreadyExists
        | Failure::InvalidPath
        | Failure::NameTooLong
        | Failure::NotADirectory
        | Failure::IsADirectory
        | Failure::NotEmpty
        | Failure::PermissionDenied
        | Failure::Closed
        | Failure::Io => false,
    }
}

fn host_failure(path: &WsPath) -> impl Fn(io::Error) -> WorkspaceError + '_ {
    move |error| WorkspaceError::io(path, &error)
}

impl PoolState {
    fn new(
        config: &FsConfig,
        shared: &Arc<Shared>,
        identity: PoolIdentity,
        dir: PathBuf,
        bytes: u64,
        entries: u64,
    ) -> Self {
        let limits = config.limits_for(identity.agent());
        let tree = dir.join("tree");
        let spools = load_spools(&dir, &tree);
        Self {
            tree,
            stage: dir.join("stage"),
            dir,
            identity,
            ledger: PoolLedger::new(limits, bytes, entries),
            locks: KeyedLock::new("workspace.paths", shared.lock_timeout),
            shared: Arc::clone(shared),
            spools: Mutex::new("workspace.spools", spools),
        }
    }
}

impl Pool {
    fn handle(state: Arc<PoolState>) -> Arc<Self> {
        Arc::new(Self {
            state,
            placed: Mutex::new("workspace.placed", Default::default()),
        })
    }

    fn publish_spool(
        &self,
        id: String,
        path: WsPath,
        staged: StagedFile,
    ) -> Result<bool, WorkspaceError> {
        let meta = staged
            .staging
            .file
            .metadata()
            .map_err(host_failure(&path))?;
        let mut spools = self.spools.lock();
        spools.retain(|record| record.live(&self.tree));
        spools.push_back(SpoolRecord::of(id, path, &meta));
        let published = self.persist_spools(&spools).and_then(|()| {
            #[cfg(test)]
            if tests::FAIL_PUBLISH.replace(false) {
                return Err(WorkspaceError::at(SPOOL_DIR, Failure::Io));
            }
            staged.publish_absent()
        });
        if published != Ok(true) {
            spools.pop_back();
        }
        published
    }
}

impl PoolState {
    #[track_caller]
    fn lock_paths(&self, paths: &[&WsPath]) -> Result<KeyedLockGuard<'_, WsPath>, WorkspaceError> {
        self.locks
            .lock(paths.iter().flat_map(|path| path.with_ancestors()), None)
            .map_err(|Refused { .. }| {
                let path = paths
                    .first()
                    .map_or_else(|| "/".to_owned(), ToString::to_string);
                WorkspaceError {
                    path,
                    failure: Failure::Io,
                }
            })
    }

    fn recorded(&self, record: &SpoolRecord) -> Result<Option<fs::Metadata>, WorkspaceError> {
        match fs::symlink_metadata(self.host_path(&record.path)) {
            Ok(meta) => Ok(record.matches(&meta).then_some(meta)),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                Ok(None)
            }
            Err(error) => Err(WorkspaceError::io(&record.path, &error)),
        }
    }

    fn remove_recorded(&self, id: Option<&str>) -> Result<bool, WorkspaceError> {
        let mut spools = self.spools.lock();
        let mut changed = false;
        let mut removed = false;
        while let Some(index) = spools
            .iter()
            .position(|record| id.is_none_or(|id| record.id == id))
        {
            let record = &spools[index];
            let _guard = self.lock_paths(&[&record.path])?;
            if let Some(meta) = self.recorded(record)? {
                fs::remove_file(self.host_path(&record.path))
                    .map_err(host_failure(&record.path))?;
                self.shared.ledger.release_bytes(&self.ledger, meta.len());
                BrokerLedger::release_entry(&self.ledger);
                removed = true;
                if id.is_none() {
                    tracing::info!(
                        event = "storage_fs_spool_evicted",
                        storage.fs.bytes = meta.len(),
                        "storage.fs.spool.evicted"
                    );
                }
            }
            spools.remove(index);
            changed = true;
            if removed {
                break;
            }
        }
        if changed {
            self.persist_spools(&spools)?;
        }
        Ok(removed)
    }

    fn persist_spools(&self, spools: &VecDeque<SpoolRecord>) -> Result<(), WorkspaceError> {
        let path = self.dir.join(SPOOL_RECORDS);
        let next = self.dir.join("spools.next");
        let write = || -> io::Result<()> {
            let mut file = io::BufWriter::new(
                OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .mode(0o600)
                    .open(&next)?,
            );
            for record in spools {
                file.write_all(record.line().as_bytes())?;
            }
            file.flush()?;
            fs::rename(&next, &path)
        };
        write().map_err(|error| {
            dekopon_core::warn_event!(event: "storage_fs_spool_records_unwritten", class: error.kind(), error: &error, errno = error.raw_os_error());
            WorkspaceError::at(SPOOL_RECORDS, failure_of(&error))
        })
    }

    #[must_use]
    pub const fn identity(&self) -> &PoolIdentity {
        &self.identity
    }

    fn host_path(&self, path: &WsPath) -> PathBuf {
        self.tree.join(path.encoded())
    }

    fn touch(&self) {
        let marker = self.dir.join("last-used");
        let touched = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(&marker)
            .and_then(|file| file.set_modified(SystemTime::now()));
        if let Err(error) = touched {
            dekopon_core::warn_event!(
                event: "storage_fs_touch_failed",
                class: error.kind(),
                error: &error,
                storage.fs.check = "last-used"
            );
        }
    }

    fn idle_for(&self, ttl: Duration, now: SystemTime) -> bool {
        fs::metadata(self.dir.join("last-used"))
            .and_then(|meta| meta.modified())
            .is_ok_and(|used| now.duration_since(used).is_ok_and(|age| age >= ttl))
    }

    fn refuse(&self, path: &WsPath, refusal: QuotaRefusal) -> WorkspaceError {
        let usage = self.usage();
        let error = WorkspaceError::new(path, Failure::QuotaExceeded(refusal));
        dekopon_core::warn_event!(
            event: "storage_fs_refused",
            class: refusal.limit.label(),
            error: &error,
            storage.fs.used_bytes = usage.used_bytes,
            storage.fs.max_bytes = usage.max_bytes,
            storage.fs.headroom_bytes = usage.headroom_bytes,
            storage.fs.broker_headroom_bytes = usage.broker_headroom_bytes
        );
        error
    }

    // Lock-free: the handle pins the opened file, so later commits, renames and removes don't
    // change what it reads.
    pub fn open(&self, raw: &str) -> Result<WorkspaceFile, WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        let file = File::open(self.host_path(&path)).map_err(host_failure(&path))?;
        if file.metadata().map_err(host_failure(&path))?.is_dir() {
            return Err(WorkspaceError::new(&path, Failure::IsADirectory));
        }
        Ok(WorkspaceFile { path, file })
    }

    pub fn stat(&self, raw: &str) -> Result<Option<EntryStat>, WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        match fs::symlink_metadata(self.host_path(&path)) {
            Ok(meta) => Ok(Some(entry_stat(&meta))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(WorkspaceError::io(&path, &error)),
        }
    }

    pub fn list(
        &self,
        raw: &str,
        cursor: Option<&str>,
        max_entries: u32,
    ) -> Result<Listing, WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        let dir = self.host_path(&path);
        let max = usize::try_from(max_entries.clamp(1, MAX_LIST_ENTRIES)).unwrap_or(1);
        // The page plus one, to learn whether more follow; memory stays bounded by the page.
        let mut smallest = BinaryHeap::with_capacity(max + 2);
        for entry in fs::read_dir(&dir).map_err(host_failure(&path))? {
            let Ok(entry) = entry else { continue };
            let Some(host) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some(name) = decode_component(&host) else {
                continue;
            };
            if cursor.is_some_and(|after| name.as_str() <= after) {
                continue;
            }
            smallest.push((name, host));
            if smallest.len() > max + 1 {
                smallest.pop();
            }
        }
        let mut names = smallest.into_sorted_vec();
        let more = names.len() > max;
        names.truncate(max);
        let entries = names
            .into_iter()
            .filter_map(|(name, host)| {
                let meta = fs::symlink_metadata(dir.join(host)).ok()?;
                Some(DirEntry {
                    name,
                    stat: entry_stat(&meta),
                })
            })
            .collect::<Vec<_>>();
        let next_cursor = more
            .then(|| entries.last().map(|entry| entry.name.clone()))
            .flatten();
        Ok(Listing {
            entries,
            next_cursor,
        })
    }
}

impl Pool {
    pub fn stage(
        self: &Arc<Self>,
        raw: &str,
        from: StageFrom,
    ) -> Result<StagedFile, WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        if path.is_root() {
            return Err(WorkspaceError::new(&path, Failure::IsADirectory));
        }
        let dest = self.host_path(&path);
        match dest.parent().map(fs::metadata) {
            Some(Ok(meta)) if meta.is_dir() => {}
            Some(Ok(_)) => return Err(WorkspaceError::new(&path, Failure::NotADirectory)),
            Some(Err(error)) => return Err(WorkspaceError::io(&path, &error)),
            None => return Err(WorkspaceError::new(&path, Failure::InvalidPath)),
        }
        if dest.is_dir() {
            return Err(WorkspaceError::new(&path, Failure::IsADirectory));
        }
        BrokerLedger::reserve_entry(&self.ledger).map_err(|refusal| self.refuse(&path, refusal))?;
        let temp = self.stage_name();
        let file = match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)
        {
            Ok(file) => file,
            Err(error) => {
                BrokerLedger::release_entry(&self.ledger);
                return Err(WorkspaceError::io(&path, &error));
            }
        };
        let mut staging = Staging {
            pool: Arc::clone(self),
            path,
            file,
            temp,
            reserved: 0,
            published: false,
        };
        if from == StageFrom::Current {
            staging.copy_from(&dest)?;
        }
        Ok(StagedFile { staging })
    }
}

impl PoolState {
    fn stage_name(&self) -> PathBuf {
        let seq = self.shared.stage_seq.fetch_add(1, Ordering::AcqRel);
        self.stage.join(seq.to_string())
    }

    pub fn create_directory(&self, raw: &str) -> Result<(), WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        if path.is_root() {
            return Err(WorkspaceError::new(&path, Failure::AlreadyExists));
        }
        let _guard = self.lock_paths(&[&path])?;
        BrokerLedger::reserve_entry(&self.ledger).map_err(|refusal| self.refuse(&path, refusal))?;
        DirBuilder::new()
            .mode(0o700)
            .create(self.host_path(&path))
            .map_err(|error| {
                BrokerLedger::release_entry(&self.ledger);
                WorkspaceError::io(&path, &error)
            })
    }

    fn make_parents(&self, path: &WsPath) -> Result<bool, WorkspaceError> {
        let mut ancestors = path.with_ancestors().collect::<Vec<_>>();
        ancestors.pop();
        for ancestor in ancestors {
            match self.stat(&ancestor.to_string())? {
                Some(EntryStat {
                    kind: EntryKind::Directory,
                    ..
                }) => {}
                Some(EntryStat {
                    kind: EntryKind::File,
                    ..
                }) => return Ok(false),
                None => match self.create_directory(&ancestor.to_string()) {
                    Ok(()) => {}
                    Err(WorkspaceError {
                        failure: Failure::AlreadyExists,
                        ..
                    }) => {}
                    Err(error) => return Err(error),
                },
            }
        }
        Ok(true)
    }

    pub fn remove(&self, raw: &str) -> Result<(), WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        if path.is_root() {
            return Err(WorkspaceError::new(&path, Failure::InvalidPath));
        }
        let host = self.host_path(&path);
        let _guard = self.lock_paths(&[&path])?;
        let meta = fs::symlink_metadata(&host).map_err(host_failure(&path))?;
        if meta.is_dir() {
            fs::remove_dir(&host).map_err(host_failure(&path))?;
        } else {
            fs::remove_file(&host).map_err(host_failure(&path))?;
            self.shared.ledger.release_bytes(&self.ledger, meta.len());
        }
        BrokerLedger::release_entry(&self.ledger);
        Ok(())
    }

    pub fn rename(&self, from_raw: &str, to_raw: &str) -> Result<(), WorkspaceError> {
        let from =
            WsPath::parse(from_raw).map_err(|failure| WorkspaceError::at(from_raw, failure))?;
        let to = WsPath::parse(to_raw).map_err(|failure| WorkspaceError::at(to_raw, failure))?;
        if from.is_root() || to.is_root() {
            return Err(WorkspaceError::new(&from, Failure::InvalidPath));
        }
        if from == to {
            return fs::symlink_metadata(self.host_path(&from))
                .map(drop)
                .map_err(host_failure(&from));
        }
        if to.starts_with(&from) {
            return Err(WorkspaceError::new(&to, Failure::InvalidPath));
        }
        let _guard = self.lock_paths(&[&from, &to])?;
        let source_path = self.host_path(&from);
        let destination = self.host_path(&to);
        let source = fs::symlink_metadata(&source_path).map_err(host_failure(&from))?;
        let replaced = match fs::symlink_metadata(&destination) {
            Ok(meta) if meta.is_dir() && !source.is_dir() => {
                return Err(WorkspaceError::new(&to, Failure::IsADirectory));
            }
            Ok(meta) if !meta.is_dir() && source.is_dir() => {
                return Err(WorkspaceError::new(&to, Failure::NotADirectory));
            }
            Ok(meta) => Some(meta),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(WorkspaceError::io(&to, &error)),
        };
        let growth = destination
            .as_os_str()
            .len()
            .saturating_sub(source_path.as_os_str().len());
        if source.is_dir() && growth > 0 {
            check_moved_paths(&source_path, growth).map_err(host_failure(&to))?;
        }
        fs::rename(source_path, destination).map_err(host_failure(&to))?;
        if let Some(meta) = replaced {
            if !meta.is_dir() {
                self.shared.ledger.release_bytes(&self.ledger, meta.len());
            }
            BrokerLedger::release_entry(&self.ledger);
        }
        Ok(())
    }

    #[must_use]
    pub fn usage(&self) -> PoolUsage {
        self.shared.ledger.usage(&self.ledger)
    }
}

fn check_moved_paths(source: &Path, growth: usize) -> io::Result<()> {
    let children = |dir: &Path| -> io::Result<Vec<_>> {
        let prefix = dir.as_os_str().len() + growth + 1;
        let mut directories = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if prefix + name.len() > MAX_HOST_PATH_BYTES {
                return Err(io::ErrorKind::InvalidFilename.into());
            }
            if entry.file_type()?.is_dir() {
                directories.push(name);
            }
        }
        Ok(directories)
    };
    let mut dir = source.to_owned();
    let mut stack = vec![children(&dir)?];
    while let Some(siblings) = stack.last_mut() {
        if let Some(child) = siblings.pop() {
            dir.push(child);
            stack.push(children(&dir)?);
        } else {
            stack.pop();
            dir.pop();
        }
    }
    Ok(())
}

fn entry_stat(meta: &fs::Metadata) -> EntryStat {
    let modified_ms = meta
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        });
    EntryStat {
        kind: if meta.is_dir() {
            EntryKind::Directory
        } else {
            EntryKind::File
        },
        size: if meta.is_dir() { 0 } else { meta.len() },
        modified_ms,
    }
}

fn read_at(
    path: &WsPath,
    file: &File,
    offset: u64,
    max_bytes: u32,
) -> Result<Vec<u8>, WorkspaceError> {
    let want = usize::try_from(max_bytes).unwrap_or(0);
    let mut buffer = vec![0; want];
    let mut filled = 0;
    while filled < want {
        let at = offset.saturating_add(filled as u64);
        let read = file
            .read_at(&mut buffer[filled..], at)
            .map_err(host_failure(path))?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    buffer.truncate(filled);
    Ok(buffer)
}

#[derive(Debug)]
pub struct WorkspaceFile {
    path: WsPath,
    file: File,
}

impl WorkspaceFile {
    pub fn read_at(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, WorkspaceError> {
        read_at(&self.path, &self.file, offset, max_bytes)
    }

    pub fn stat(&self) -> Result<EntryStat, WorkspaceError> {
        Ok(entry_stat(
            &self.file.metadata().map_err(host_failure(&self.path))?,
        ))
    }
}

// Dropping it unpublished deletes the file and returns its quota: discard, a failed invocation
// and an abandoned handle all end here.
#[derive(Debug)]
struct Staging {
    pool: Arc<Pool>,
    path: WsPath,
    file: File,
    temp: PathBuf,
    reserved: u64,
    published: bool,
}

const fn allocation(end: u64) -> u64 {
    end.div_ceil(BLOCK).saturating_mul(BLOCK)
}

impl Staging {
    fn grow_to(&mut self, end: u64) -> Result<(), WorkspaceError> {
        if end <= self.reserved {
            return Ok(());
        }
        self.pool
            .shared
            .ledger
            .reserve_growth(&self.pool.ledger, self.reserved..end)
            .map_err(|refusal| self.pool.refuse(&self.path, refusal))?;
        self.reserved = end;
        Ok(())
    }

    // Admission counts allocation, not length: filling a hole allocates without growing the file,
    // and the filesystem allocates whole blocks.
    fn reserve_write(&mut self, offset: u64, end: u64) -> Result<DiskHold, WorkspaceError> {
        let start = offset.min(self.reserved) / BLOCK * BLOCK;
        self.grow_to(end)?;
        let bytes = allocation(end) - start;
        let shared = Arc::clone(&self.pool.shared);
        if let Err(refusal) = shared.ledger.hold_disk(bytes) {
            self.reconcile()?;
            return Err(self.pool.refuse(&self.path, refusal));
        }
        Ok(DiskHold { shared, bytes })
    }

    fn reconcile(&mut self) -> Result<FileVersion, WorkspaceError> {
        let meta = self.file.metadata().map_err(host_failure(&self.path))?;
        let len = meta.len();
        if len < self.reserved {
            self.pool
                .shared
                .ledger
                .release_bytes(&self.pool.ledger, self.reserved - len);
            self.reserved = len;
        }
        Ok(FileVersion::of(&meta))
    }

    fn copy_from(&mut self, dest: &Path) -> Result<(), WorkspaceError> {
        match File::open(dest) {
            Ok(mut source) => self.copy_open(&mut source),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(WorkspaceError::io(&self.path, &error)),
        }
    }

    // Positional reads leave the sender's file offset alone, and the claimed length is reserved
    // up front so a quota refusal comes before any byte is copied.
    fn copy_range(&mut self, source: &File, len: u64) -> Result<(), WorkspaceError> {
        let _hold = self.reserve_write(0, len)?;
        let mut buffer = vec![0_u8; SPOOL_COPY_CHUNK];
        let mut offset = 0_u64;
        let copied = loop {
            let want = usize::try_from(len.saturating_sub(offset))
                .map_or(SPOOL_COPY_CHUNK, |left| left.min(SPOOL_COPY_CHUNK));
            if want == 0 {
                break Ok(());
            }
            match source.read_at(&mut buffer[..want], offset) {
                Ok(0) => break Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(read) => match self.file.write_all_at(&buffer[..read], offset) {
                    Ok(()) => offset = offset.saturating_add(read as u64),
                    Err(error) => break Err(error),
                },
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => break Err(error),
            }
        };
        self.reconcile()?;
        copied.map_err(host_failure(&self.path))
    }

    // Committed files are only ever replaced, never written in place, so the open handle's
    // bytes can't change after its length is reserved.
    fn copy_open(&mut self, source: &mut File) -> Result<(), WorkspaceError> {
        let meta = source.metadata().map_err(host_failure(&self.path))?;
        if meta.is_dir() {
            return Err(WorkspaceError::new(&self.path, Failure::IsADirectory));
        }
        let _hold = self.reserve_write(0, meta.len())?;
        let copied = io::copy(source, &mut self.file);
        self.reconcile()?;
        copied.map(drop).map_err(host_failure(&self.path))
    }
}

struct DiskHold {
    shared: Arc<Shared>,
    bytes: u64,
}

impl Drop for DiskHold {
    fn drop(&mut self) {
        self.shared.ledger.settle_disk(self.bytes);
    }
}

struct Swap {
    dest: PathBuf,
    backup: Option<(PathBuf, fs::Metadata)>,
}

impl Swap {
    fn undo(self) {
        let undone = match &self.backup {
            Some((backup, _)) => fs::rename(backup, &self.dest),
            None => fs::remove_file(&self.dest),
        };
        if let Err(error) = undone {
            dekopon_core::error_event!(
                event: "storage_fs_publish_undo_failed",
                class: error.kind(),
                error: &error,
                storage.fs.check = "publish-undo"
            );
        }
    }
}

// Each replaced file is hard-linked aside under the per-path lock before its rename, so an
// error renames earlier swaps back and two publishes can't both credit the same replaced bytes.
fn publish_all(
    pool: &Pool,
    mut writes: Vec<Staging>,
    deferred: Option<&Invocation>,
) -> Result<(), WorkspaceError> {
    let versions = writes
        .iter_mut()
        .map(Staging::reconcile)
        .collect::<Result<Vec<_>, _>>()?;
    let paths = writes
        .iter()
        .map(|staging| &staging.path)
        .collect::<Vec<_>>();
    let _guard = pool.lock_paths(&paths)?;
    let mut swaps = Vec::with_capacity(writes.len());
    for staging in &writes {
        match swap_in(pool, staging) {
            Ok(swap) => swaps.push(swap),
            Err(error) => {
                for swap in swaps.into_iter().rev() {
                    swap.undo();
                }
                return Err(error);
            }
        }
    }
    for ((staging, swap), version) in writes.iter_mut().zip(swaps).zip(versions) {
        staging.published = true;
        if let Some((backup, meta)) = swap.backup {
            remove_stage_file(&backup);
            pool.shared.ledger.release_bytes(&pool.ledger, meta.len());
            BrokerLedger::release_entry(&pool.ledger);
            if let Some(invocation) = deferred
                && invocation.changed_since_start(&meta)
                && !pool.placed.lock().contains(&FileVersion::of(&meta))
            {
                dekopon_core::warn_event!(
                    event: "storage_fs_commit_replaced_newer",
                    class: "replaced-newer",
                    storage.fs.path = %staging.path,
                    invocation.id = %invocation.id
                );
            }
        }
        pool.placed.lock().insert(version);
    }
    Ok(())
}

fn swap_in(pool: &Pool, staging: &Staging) -> Result<Swap, WorkspaceError> {
    let path = &staging.path;
    let dest = pool.host_path(path);
    let backup = match fs::symlink_metadata(&dest) {
        Ok(meta) if meta.is_dir() => return Err(WorkspaceError::new(path, Failure::IsADirectory)),
        Ok(meta) => {
            let backup = pool.stage_name();
            fs::hard_link(&dest, &backup).map_err(host_failure(path))?;
            Some((backup, meta))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(WorkspaceError::io(path, &error)),
    };
    if let Err(error) = fs::rename(&staging.temp, &dest) {
        if let Some((backup, _)) = &backup {
            remove_stage_file(backup);
        }
        return Err(WorkspaceError::io(path, &error));
    }
    Ok(Swap { dest, backup })
}

impl Drop for Staging {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        remove_stage_file(&self.temp);
        self.pool
            .shared
            .ledger
            .release_bytes(&self.pool.ledger, self.reserved);
        BrokerLedger::release_entry(&self.pool.ledger);
    }
}

fn remove_stage_file(path: &Path) {
    if let Err(error) = fs::remove_file(path)
        && error.kind() != io::ErrorKind::NotFound
    {
        dekopon_core::warn_event!(
            event: "storage_fs_stage_remove_failed",
            class: error.kind(),
            error: &error,
            storage.fs.check = "stage-remove"
        );
    }
}

#[derive(Debug)]
pub struct StagedFile {
    staging: Staging,
}

impl StagedFile {
    pub fn write_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), WorkspaceError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let end = offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| WorkspaceError::new(&self.staging.path, Failure::Io))?;
        let _hold = self.staging.reserve_write(offset, end)?;
        if let Err(error) = self.staging.file.write_all_at(bytes, offset) {
            self.staging.reconcile()?;
            return Err(WorkspaceError::io(&self.staging.path, &error));
        }
        Ok(())
    }

    pub fn read_at(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, WorkspaceError> {
        read_at(&self.staging.path, &self.staging.file, offset, max_bytes)
    }

    pub fn stat(&self) -> Result<EntryStat, WorkspaceError> {
        Ok(entry_stat(
            &self
                .staging
                .file
                .metadata()
                .map_err(host_failure(&self.staging.path))?,
        ))
    }

    pub fn publish(self) -> Result<(), WorkspaceError> {
        let pool = Arc::clone(&self.staging.pool);
        publish_all(&pool, vec![self.staging], None)
    }

    // Under the path lock every publisher takes, so nothing lands between the check and the rename.
    fn publish_absent(self) -> Result<bool, WorkspaceError> {
        let mut staging = self.staging;
        staging.reconcile()?;
        let pool = Arc::clone(&staging.pool);
        let _guard = pool.lock_paths(&[&staging.path])?;
        let dest = pool.host_path(&staging.path);
        match fs::symlink_metadata(&dest) {
            Ok(_) => return Ok(false),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) if error.kind() == io::ErrorKind::NotADirectory => return Ok(false),
            Err(error) => return Err(WorkspaceError::io(&staging.path, &error)),
        }
        match fs::rename(&staging.temp, &dest) {
            Ok(()) => {
                staging.published = true;
                Ok(true)
            }
            Err(error) if error.kind() == io::ErrorKind::NotADirectory => Ok(false),
            Err(error) => Err(WorkspaceError::io(&staging.path, &error)),
        }
    }

    pub fn discard(self) {}
}

#[derive(Debug)]
pub struct FileWrite {
    pub path: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, thiserror::Error)]
pub enum CommitFilesError {
    #[error("the files exceed this invocation's storage limits")]
    Limit(#[source] StorageHostError),
    #[error(transparent)]
    Entry(#[from] WorkspaceError),
}

#[derive(Debug)]
struct Invocation {
    id: InvocationId,
    started: SystemTime,
}

impl Invocation {
    fn changed_since_start(&self, meta: &fs::Metadata) -> bool {
        let changed = i128::from(meta.ctime()) * 1_000_000_000 + i128::from(meta.ctime_nsec());
        let started = self.started.duration_since(UNIX_EPOCH).map_or_else(
            |before| -(before.duration().as_nanos() as i128),
            |after| after.as_nanos() as i128,
        );
        changed >= started
    }
}

#[derive(Debug)]
pub struct WorkspaceSession {
    pool: Arc<Pool>,
    invocation: Invocation,
    access: StorageAccess,
    base_token: String,
    limits: StorageLimits,
    committed: Vec<Staging>,
    pub(crate) operations: u64,
    pub(crate) read_bytes: u64,
    pub(crate) write_bytes: u64,
    pub(crate) quota_denials: u64,
}

impl WorkspaceSession {
    pub(crate) fn begin(
        pool: Arc<Pool>,
        id: InvocationId,
        access: StorageAccess,
        base_token: String,
        limits: StorageLimits,
    ) -> Self {
        let invocation = Invocation {
            id,
            started: SystemTime::now(),
        };
        pool.touch();
        Self {
            pool,
            invocation,
            access,
            base_token,
            limits,
            committed: Vec::new(),
            operations: 0,
            read_bytes: 0,
            write_bytes: 0,
            quota_denials: 0,
        }
    }

    #[must_use]
    pub fn pool(&self) -> Arc<Pool> {
        Arc::clone(&self.pool)
    }

    pub fn writable(&self, path: &str) -> Result<(), WorkspaceError> {
        match self.access {
            StorageAccess::ReadWrite => Ok(()),
            StorageAccess::ReadOnly => Err(WorkspaceError::at(path, Failure::PermissionDenied)),
        }
    }

    pub fn charge_read(&mut self, max_bytes: u32) -> Result<u32, StorageHostError> {
        self.charge_call()?;
        let left = self
            .limits
            .max_read_bytes_per_invocation
            .saturating_sub(self.read_bytes);
        if left == 0 && max_bytes > 0 {
            return Err(StorageHostError::QuotaExceeded);
        }
        let allowed = u64::from(max_bytes)
            .min(self.limits.max_read_bytes_per_call)
            .min(left);
        Ok(u32::try_from(allowed).unwrap_or(u32::MAX))
    }

    pub fn note_read(&mut self, bytes: usize) {
        self.read_bytes = self.read_bytes.saturating_add(bytes as u64);
    }

    pub fn charge_write(&mut self, bytes: usize) -> Result<(), StorageHostError> {
        self.charge_call()?;
        let bytes = bytes as u64;
        let total = self.write_bytes.saturating_add(bytes);
        if bytes > self.limits.max_write_bytes_per_call
            || total > self.limits.max_write_bytes_per_invocation
        {
            return Err(StorageHostError::QuotaExceeded);
        }
        self.write_bytes = total;
        Ok(())
    }

    pub fn charge_call(&mut self) -> Result<(), StorageHostError> {
        self.operations = self.operations.saturating_add(1);
        if self.operations > self.limits.max_host_calls_per_invocation {
            return Err(StorageHostError::QuotaExceeded);
        }
        Ok(())
    }

    pub fn note_failure(&mut self, error: &WorkspaceError) {
        if matches!(error.failure, Failure::QuotaExceeded(_)) {
            self.quota_denials = self.quota_denials.saturating_add(1);
        }
    }

    pub fn commit(&mut self, staged: StagedFile) {
        self.committed.push(staged.staging);
    }

    pub fn commit_files(&mut self, files: &[FileWrite]) -> Result<(), CommitFilesError> {
        self.writable(files.first().map_or("", |file| file.path.as_str()))?;
        let bytes = files
            .iter()
            .fold(0_usize, |sum, file| sum.saturating_add(file.bytes.len()));
        self.charge_write(bytes).map_err(CommitFilesError::Limit)?;
        let staged = files
            .iter()
            .map(|file| {
                let mut staged = self.pool.stage(&file.path, StageFrom::Empty)?;
                staged.write_at(0, &file.bytes)?;
                Ok(staged.staging)
            })
            .collect::<Result<Vec<_>, WorkspaceError>>()?;
        self.committed.extend(staged);
        Ok(())
    }

    #[must_use]
    pub fn has_commits(&self) -> bool {
        !self.committed.is_empty()
    }

    // All or none on error only: a crash between renames leaves the earlier ones published.
    pub fn finish(self, succeeded: bool) -> Result<StorageEvidence, StorageHostError> {
        let committed = self.committed.len() as u64;
        let published =
            succeeded.then(|| publish_all(&self.pool, self.committed, Some(&self.invocation)));
        if let Some(Err(error)) = &published {
            dekopon_core::warn_event!(
                event: "storage_fs_publish_failed",
                class: error.failure.label(),
                error: error
            );
        }
        let counters = [
            self.operations,
            committed,
            self.quota_denials,
            self.read_bytes,
            self.write_bytes,
        ]
        .map(u64::to_be_bytes);
        let mut fields = vec![self.base_token.as_bytes(), b"workspace".as_slice()];
        fields.extend(counters.iter().map(<[u8; 8]>::as_slice));
        let evidence = StorageEvidence {
            operations: self.operations,
            syncs: 0,
            quota_denials: self.quota_denials,
            read_bytes: self.read_bytes,
            write_bytes: self.write_bytes,
            evidence_commitment: commitment(DOMAIN_DECISION_EVIDENCE, &fields),
        };
        if matches!(published, Some(Err(_))) {
            return Err(StorageHostError::Io);
        }
        Ok(evidence)
    }
}

#[cfg(test)]
mod tests {
    use dekopon_capability::ConversationLevel;

    use super::*;
    use crate::pool_identity::{AttestedConversation, PoolIsolation};

    const MIB: u64 = 1024 * 1024;
    const FLOOR: u64 = 1024 * MIB;

    thread_local! {
        pub(super) static FAIL_PUBLISH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        pub(super) static CARRY_GAP: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
            const { std::cell::RefCell::new(None) };
    }

    fn pool(workspace: &Workspace) -> Arc<Pool> {
        let identity = PoolIdentity::new(
            "ergo",
            ConversationLevel::Thread,
            PoolIsolation::Shared,
            &AttestedConversation {
                transport_kind: "local".to_owned(),
                transport: "local".to_owned(),
                channel: "c".to_owned(),
                thread: None,
            },
        );
        workspace.pool(&identity).unwrap()
    }

    #[test]
    fn a_held_path_allows_reading_and_staging_but_publish_times_out_as_io() {
        use dekopon_test_support::{CaptureLayer, Record};
        use tracing_subscriber::prelude::*;

        let dir = tempfile::tempdir().unwrap();
        let limits = StorageLimits {
            lock_timeout_ms: 20,
            ..StorageLimits::default()
        };
        let workspace = Workspace::boot(dir.path(), &limits).unwrap();
        let pool = pool(&workspace);
        put(&pool, "file", b"old");
        let held = pool
            .locks
            .try_lock([WsPath::parse("file").unwrap()])
            .unwrap();
        let current = pool.open("file").unwrap();
        assert_eq!(current.read_at(0, 8).unwrap(), b"old");
        let mut staged = pool.stage("file", StageFrom::Empty).unwrap();
        staged.write_at(0, b"replacement").unwrap();

        let capture = CaptureLayer::new();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let started = std::time::Instant::now();
        assert_eq!(
            staged.publish().unwrap_err(),
            WorkspaceError::at("/file", Failure::Io)
        );
        assert!(started.elapsed() >= Duration::from_millis(limits.lock_timeout_ms));
        let spans = capture.records();
        if tracing::level_filters::STATIC_MAX_LEVEL == tracing::level_filters::LevelFilter::TRACE {
            let waits = spans
                .iter()
                .filter(|r| {
                    matches!(
                        r,
                        Record::Span {
                            name: "sync.wait",
                            ..
                        }
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(
                waits
                    .iter()
                    .filter_map(|r| r.field("sync.name"))
                    .collect::<Vec<_>>(),
                ["workspace.paths"]
            );
            assert_eq!(
                waits
                    .iter()
                    .filter_map(|r| r.field("sync.outcome"))
                    .collect::<Vec<_>>(),
                ["refused"]
            );
        }
        assert_eq!(pool.open("file").unwrap().read_at(0, 8).unwrap(), b"old");
        assert_eq!(pool.usage().used_bytes, 3);
        assert_eq!(pool.usage().files, 1);
        drop(held);
        put(&pool, "file", b"retry");
        assert_eq!(pool.open("file").unwrap().read_at(0, 8).unwrap(), b"retry");
    }

    #[test]
    fn writers_share_ancestor_keys_only_in_the_same_pool() {
        let dir = tempfile::tempdir().unwrap();
        let limits = StorageLimits {
            lock_timeout_ms: 10,
            ..StorageLimits::default()
        };
        let workspace = Workspace::boot(dir.path(), &limits).unwrap();
        let pool = channel_pool(&workspace, "first");
        let other = channel_pool(&workspace, "second");
        pool.create_directory("dir").unwrap();
        let _held = pool
            .lock_paths(&[&WsPath::parse("dir/a").unwrap()])
            .unwrap();
        other.create_directory("dir").unwrap();
        put(&other, "dir/a", b"other");
        put(&pool, "file", b"original");
        assert_eq!(
            pool.rename("file", "dir/b").unwrap_err().failure,
            Failure::Io
        );
        assert_eq!(
            pool.open("file").unwrap().read_at(0, 8).unwrap(),
            b"original"
        );
        assert!(pool.stat("dir/b").unwrap().is_none());
    }

    #[test]
    fn a_directory_rename_counts_encoded_bytes_through_the_last_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let workspace = Workspace::boot(&root, &StorageLimits::default()).unwrap();
        let pool = pool(&workspace);
        pool.create_directory("d").unwrap();
        let mut suffix = String::new();
        let mut remaining = libc::PATH_MAX as usize - 1 - pool.tree.join("dd").as_os_str().len();
        while remaining > 0 {
            let bytes = if remaining > 256 { 201 } else { remaining };
            suffix.push('/');
            suffix.push_str(&"x".repeat(bytes - 1));
            pool.create_directory(&format!("d{suffix}")).unwrap();
            remaining -= bytes;
        }
        pool.rename("d", "dd").unwrap();
        let error = pool.rename("dd", "A").unwrap_err();
        assert_eq!(error.failure, Failure::NameTooLong);
        assert_eq!(error.path, "/A");
        pool.rename("dd", "bb").unwrap();
        pool.remove(&format!("bb{suffix}")).unwrap();
        pool.rename("bb", "A").unwrap();
    }

    #[test]
    fn a_workspace_read_failure_logs_errno_without_the_path() {
        use tracing_subscriber::prelude::*;

        let dir = tempfile::tempdir().unwrap();
        let file = WorkspaceFile {
            path: WsPath::parse("/private-name").unwrap(),
            file: File::create(dir.path().join("write-only")).unwrap(),
        };
        let capture = dekopon_test_support::CaptureLayer::new();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(tracing_subscriber::filter::LevelFilter::INFO)
                .with(capture.clone()),
        );
        assert_eq!(file.read_at(0, 1).unwrap_err().failure, Failure::Io);
        let events = capture.events_where("dekopon_storage_host", &[]);
        assert_eq!(events.len(), 1);
        let errno = rustix::io::Errno::BADF.raw_os_error().to_string();
        assert_eq!(events[0].field("error.errno"), Some(errno.as_str()));
        assert!(!capture.text().contains("private-name"));
    }

    fn refused(error: WorkspaceError) -> QuotaRefusal {
        let Failure::QuotaExceeded(refusal) = error.failure else {
            panic!("expected a quota refusal, got {error:?}");
        };
        refusal
    }

    #[test]
    fn a_write_into_a_hole_is_admitted_against_the_disk_it_fills() {
        let dir = tempfile::tempdir().unwrap();
        let config = FsConfig {
            min_free_disk_bytes: FLOOR,
            ..FsConfig::default()
        };
        let workspace = Workspace::boot(
            dir.path(),
            &StorageLimits {
                fs: config,
                ..StorageLimits::default()
            },
        )
        .unwrap();
        let headroom = |bytes| {
            workspace
                .shared
                .ledger
                .fake_free
                .store(FLOOR + bytes, Ordering::Release);
        };
        headroom(64 * MIB);
        let pool = pool(&workspace);
        let mut sparse = pool.stage("sparse", StageFrom::Empty).unwrap();
        sparse.write_at(8 * MIB - 1, b"x").unwrap();
        let mut other = pool.stage("other", StageFrom::Empty).unwrap();
        other.write_at(0, &vec![1; 16 * MIB as usize]).unwrap();
        headroom(4 * MIB);

        let fill = refused(
            sparse
                .write_at(0, &vec![2; 8 * MIB as usize - 1])
                .unwrap_err(),
        );
        assert_eq!(
            (fill.limit, fill.used, fill.requested),
            (QuotaLimit::FreeDisk, FLOOR + 4 * MIB, 8 * MIB)
        );
        let extend = refused(
            sparse
                .write_at(5 * MIB, &vec![3; 5 * MIB as usize])
                .unwrap_err(),
        );
        assert_eq!(
            (extend.limit, extend.requested),
            (QuotaLimit::FreeDisk, 5 * MIB)
        );

        let usage = pool.usage();
        assert_eq!(usage.used_bytes, 24 * MIB, "logical lengths are unchanged");
        assert_eq!(
            (usage.limiting, usage.headroom_bytes),
            (QuotaLimit::FreeDisk, 4 * MIB),
            "refused holds are settled"
        );
        sparse.write_at(0, &vec![4; 4 * MIB as usize]).unwrap();
        assert_eq!(pool.usage().headroom_bytes, 4 * MIB);
    }

    #[test]
    fn a_failed_record_write_never_publishes_a_spool() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::boot(dir.path(), &StorageLimits::default()).unwrap();
        let pool = pool(&workspace);
        let source = tempfile::tempfile().unwrap();
        source.write_all_at(b"abc", 0).unwrap();
        std::fs::create_dir(pool.dir.join("spools.next")).unwrap();
        assert!(workspace.spool(pool.identity(), "id", &source, 3).is_err());
        assert!(pool.stat("spool/id").unwrap().is_none());
        assert!(pool.spools.lock().is_empty());
    }

    #[test]
    fn a_restart_between_record_and_publish_discards_the_unpublished_spool() {
        let dir = tempfile::tempdir().unwrap();
        let boot = || Workspace::boot(dir.path(), &StorageLimits::default()).unwrap();
        let workspace = boot();
        let source = tempfile::tempfile().unwrap();
        source.write_all_at(b"abc", 0).unwrap();
        let identity = pool(&workspace).identity().clone();
        FAIL_PUBLISH.set(true);
        assert_eq!(
            workspace
                .spool(&identity, "id", &source, 3)
                .unwrap_err()
                .failure,
            Failure::Io
        );
        assert!(
            !std::fs::read(pool(&workspace).dir.join(SPOOL_RECORDS))
                .unwrap()
                .is_empty()
        );
        drop(workspace);
        let workspace = boot();
        assert!(pool(&workspace).spools.lock().is_empty());
        assert!(pool(&workspace).stat("spool/id").unwrap().is_none());
        workspace.spool(&identity, "id", &source, 3).unwrap();
    }

    fn channel_pool(workspace: &Workspace, channel: &str) -> Arc<Pool> {
        let identity = PoolIdentity::new(
            "ergo",
            ConversationLevel::Channel,
            PoolIsolation::Shared,
            &AttestedConversation {
                transport_kind: "local".to_owned(),
                transport: "local".to_owned(),
                channel: channel.to_owned(),
                thread: None,
            },
        );
        workspace.pool(&identity).unwrap()
    }

    fn put(pool: &Arc<Pool>, raw: &str, bytes: &[u8]) {
        let mut staged = pool.stage(raw, StageFrom::Empty).unwrap();
        staged.write_at(0, bytes).unwrap();
        staged.publish().unwrap();
    }

    fn host(pool: &Pool, raw: &str) -> PathBuf {
        pool.host_path(&WsPath::parse(raw).unwrap())
    }

    fn carry_through_gap(workspace: &Workspace, gap: impl FnMut() + 'static) -> Carried {
        CARRY_GAP.set(Some(Box::new(gap)));
        let carried = workspace.carry(&PoolCarry {
            agent: "ergo",
            level: ConversationLevel::Channel,
            transport_kind: "local",
            transport: "local",
            from: "c",
            to: "moved",
            threads: &[],
            moved_at: SystemTime::now() + Duration::from_secs(60),
        });
        CARRY_GAP.set(None);
        carried.unwrap()
    }

    #[test]
    fn a_carry_copies_the_bytes_of_the_source_file_whose_mtime_it_checked() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::boot(dir.path(), &StorageLimits::default()).unwrap();
        let source = channel_pool(&workspace, "c");
        put(&source, "plan.md", b"before the move");
        let checked = fs::metadata(host(&source, "plan.md"))
            .unwrap()
            .modified()
            .unwrap();
        let replacing = Arc::clone(&source);

        let carried = carry_through_gap(&workspace, move || {
            std::thread::sleep(Duration::from_millis(20));
            put(&replacing, "plan.md", b"after the move");
        });

        assert_eq!(
            carried,
            Carried {
                pools: 1,
                files: 1,
                ..Carried::default()
            }
        );
        let copy = host(&channel_pool(&workspace, "moved"), "plan.md");
        assert_eq!(fs::read(&copy).unwrap(), b"before the move");
        assert_eq!(fs::metadata(&copy).unwrap().modified().unwrap(), checked);
        assert_eq!(
            fs::read(host(&source, "plan.md")).unwrap(),
            b"after the move"
        );
    }

    #[test]
    fn a_destination_file_published_after_the_carry_checked_its_path_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let workspace = Workspace::boot(dir.path(), &StorageLimits::default()).unwrap();
        put(&channel_pool(&workspace, "c"), "plan.md", b"source copy");
        let destination = channel_pool(&workspace, "moved");
        let publishing = Arc::clone(&destination);

        let carried = carry_through_gap(&workspace, move || {
            put(&publishing, "plan.md", b"destination's own");
        });

        assert_eq!(
            carried,
            Carried {
                pools: 1,
                present: 1,
                ..Carried::default()
            }
        );
        assert_eq!(
            fs::read(host(&destination, "plan.md")).unwrap(),
            b"destination's own"
        );
        assert_eq!(
            destination.usage().used_bytes,
            b"destination's own".len() as u64,
            "the unpublished copy returns its quota"
        );
    }
}
