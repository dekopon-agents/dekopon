use dekopon_concurrency::Mutex;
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
use dekopon_concurrency::{KeyedLock, KeyedLockGuard, Refused};
use dekopon_core::{InvocationId, spool::SpoolInfo};

use crate::{
    RetentionPolicies, StorageBounds, StorageEvidence, StorageHostError, StorageLimits,
    fs_quota::{BrokerLedger, FsConfig, PoolLedger, PoolUsage, QuotaLimit, QuotaRefusal},
    pool_identity::{PoolCarry, PoolIdentity, PoolIsolation},
    workspace_path::{MAX_HOST_PATH_BYTES, WsPath, decode_component},
};

mod activity;
mod queue;
mod reclaim;
use activity::Activity;
pub use queue::{CommitRefusal, Expect, Op};
use queue::{Location, Pending, Roots, apply, resolve};
pub use reclaim::RetiredWorkspace;

pub const MAX_LIST_ENTRIES: u32 = 1_024;
const BLOCK: u64 = 4_096;
const COUNTS: &str = "counts";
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
    Changed,
    Closed,
    Io,
}

impl Failure {
    #[must_use]
    pub const fn label(self) -> &'static str {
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
            Self::Changed => "changed",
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
            | Failure::Changed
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
    _writer_lock: Arc<dekopon_concurrency::FileLockGuard>,
    ledger: BrokerLedger,
    bounds: StorageBounds,
    stage_seq: AtomicU64,
}

#[derive(Debug)]
pub(crate) struct Workspace {
    pools_root: PathBuf,
    trash: PathBuf,
    config: FsConfig,
    shared: Arc<Shared>,
    pools: Mutex<HashMap<PoolIdentity, Arc<PoolState>>>,
    records: PathBuf,
    retired: Mutex<HashMap<String, reclaim::Retired>>,
    reclaiming: KeyedLock<()>,
    sessions: PathBuf,
    activity: Mutex<Vec<Activity>>,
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
    pub(crate) errors: u64,
}

fn private_dir(path: &Path) -> io::Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(path)
}

impl Workspace {
    #[cfg(test)]
    pub(crate) fn boot(
        root: &Path,
        limits: &StorageLimits,
        writer_lock: Arc<dekopon_concurrency::FileLockGuard>,
    ) -> Result<Arc<Self>, StorageHostError> {
        Self::boot_with_bounds(root, limits, StorageBounds::default(), writer_lock)
    }

    pub(crate) fn boot_with_bounds(
        root: &Path,
        limits: &StorageLimits,
        bounds: StorageBounds,
        writer_lock: Arc<dekopon_concurrency::FileLockGuard>,
    ) -> Result<Arc<Self>, StorageHostError> {
        let config = limits.fs.clone();
        let io_error = |path: &Path| {
            let path = path.to_owned();
            move |source| StorageHostError::RootIo { path, source }
        };
        let pools_root = root.join("pools");
        let trash = root.join("trash");
        let records = root.join("retired");
        reclaim::recover(&trash, &records)?;
        let mut found = Vec::new();
        if pools_root.try_exists().map_err(io_error(&pools_root))? {
            discover(&pools_root, &mut Vec::new(), &mut found).map_err(io_error(&pools_root))?;
        }
        let first = found.iter().map(|(_, dir)| dir).min();
        let mut file = Err(io::Error::from(io::ErrorKind::NotFound));
        let mut trees = Vec::with_capacity(found.len());
        let mut stale = 0_u64;
        let prepared = found.iter().try_for_each(|(_, dir)| {
            let stage = dir.join("stage");
            private_dir(&stage).map_err(io_error(&stage))?;
            for entry in fs::read_dir(&stage).map_err(io_error(&stage))? {
                let path = entry.map_err(io_error(&stage))?.path();
                if path.ends_with(COUNTS) && Some(dir) == first {
                    file = File::options()
                        .read(true)
                        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                        .open(&path);
                }
                if fs::symlink_metadata(&path)
                    .map_err(io_error(&path))?
                    .is_dir()
                {
                    fs::remove_dir_all(&path)
                } else {
                    fs::remove_file(&path)
                }
                .map_err(io_error(&path))?;
                if path.ends_with(COUNTS) {
                    dekopon_core::private_file::sync_directory(&stage).map_err(io_error(&stage))?;
                } else {
                    stale += 1;
                }
            }
            let tree = dir.join("tree");
            private_dir(&tree).map_err(io_error(&tree))?;
            trees.push((tree, Ok((0, 0))));
            Ok::<_, StorageHostError>(())
        });
        let saved = file.and_then(|file| restore_counts(file, &found, &mut trees));
        if saved.is_err() {
            Self::recount_trees(&mut trees).map_err(io_error(&pools_root))?;
        }
        let mut counted = Vec::with_capacity(trees.len());
        let mut total = 0_u64;
        let mut entries = 0_u64;
        for ((identity, dir), (tree, count)) in found.into_iter().zip(trees) {
            let (bytes, files) =
                count.map_err(|source| StorageHostError::RootIo { path: tree, source })?;
            total = total.saturating_add(bytes);
            entries = entries.saturating_add(files);
            counted.push((identity, dir, bytes, files));
        }
        prepared?;
        let shared = Arc::new(Shared {
            _writer_lock: writer_lock,
            ledger: BrokerLedger::new(&config, root.to_owned(), total),
            bounds,
            stage_seq: AtomicU64::new(0),
        });
        let pools = counted
            .into_iter()
            .map(|(identity, dir, bytes, files)| {
                let pool = PoolState::new(&config, &shared, identity.clone(), dir, bytes, files)?;
                Ok((identity, Arc::new(pool)))
            })
            .collect::<Result<HashMap<_, _>, StorageHostError>>()?;
        tracing::info!(
            name: "storage.fs.boot",
            { storage.fs.count_source = if saved.is_ok() { "saved" } else { "counted" },
            storage.fs.recount_reason = saved.as_ref().err().map(tracing::field::display),
            storage.fs.pools = pools.len(),
            storage.fs.used_bytes = total,
            storage.fs.entries = entries,
            storage.fs.max_total_bytes = config.max_total_bytes,
            storage.fs.reclaim_budget_bytes = config.reclaim_budget(),
            storage.fs.headroom_bytes = shared.ledger.headroom(),
            storage.fs.stale_stage_files = stale },
            "storage.fs.boot"
        );
        // A notice is worth less than a serving broker, so unreadable records cost only the notices.
        let retired = reclaim::newest_records(&records).unwrap_or_else(|error| {
            dekopon_core::warn_event!(
                event: "storage_fs_retired_records_unread",
                class: "records",
                error: &error,
                error.kind = tracing::field::debug(error.kind())
            );
            HashMap::new()
        });
        let sessions = root.join("sessions");
        let activity = Activity::restore(&sessions, &pools).map_err(io_error(&sessions))?;
        Ok(Arc::new(Self {
            pools_root,
            trash,
            config,
            reclaiming: KeyedLock::new("workspace.reclaim", shared.bounds.lock_timeout),
            shared,
            pools: Mutex::new("workspace.pools", pools),
            records,
            retired: Mutex::new("workspace.retired", retired),
            sessions,
            activity: Mutex::new("workspace.activity", activity),
            carrying: Mutex::new("workspace.carry", ()),
        }))
    }

    fn recount_trees(trees: &mut [TreeCount]) -> io::Result<()> {
        let workers = trees.len().min(8);
        let pending = Mutex::new("workspace.recount", trees.iter_mut());
        let next = || pending.lock().next();
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: workspace boot; bound: at most eight workers joined by the scope"
        )]
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(workers);
            let started = (0..workers).try_for_each(|_| {
                std::thread::Builder::new()
                    .name("workspace-count".into())
                    .spawn_scoped(scope, || {
                        while let Some((tree, count)) = next() {
                            *count = recount(tree, fs::Metadata::len);
                            if count.is_err() {
                                *pending.lock() = Default::default();
                                break;
                            }
                        }
                    })
                    .map(|handle| handles.push(handle))
            });
            for handle in handles {
                if let Err(panic) = handle.join() {
                    std::panic::resume_unwind(panic);
                }
            }
            started
        })
    }

    pub(crate) fn pool(
        self: &Arc<Self>,
        identity: &PoolIdentity,
    ) -> Result<Arc<Pool>, StorageHostError> {
        let mut pools = self.pools.lock();
        if let Some(pool) = pools.get(identity) {
            return Pool::handle(self, Arc::clone(pool));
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
        )?);
        pools.insert(identity.clone(), Arc::clone(&pool));
        Pool::handle(self, pool)
    }

    pub(crate) fn carry(
        self: &Arc<Self>,
        carry: &PoolCarry<'_>,
    ) -> Result<Carried, WorkspaceError> {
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
                name: "storage.fs.carried",
                { storage.fs.pools = carried.pools,
                storage.fs.files.copied = carried.files,
                storage.fs.files.skipped.newer = carried.newer,
                storage.fs.files.skipped.present = carried.present },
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
        self: &Arc<Self>,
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
        let meta = source.metadata().map_err(host_failure(&path))?;
        if !meta.is_file() || meta.len() < len {
            return Err(WorkspaceError::io(
                &path,
                &io::ErrorKind::UnexpectedEof.into(),
            ));
        }
        if !self.pools.lock().contains_key(identity) {
            if let Some(root) = self.pools_root.parent() {
                private_dir(root).map_err(host_failure(&path))?;
            }
            self.admit(allocation(len), || {
                self.shared.ledger.check_first_spool(
                    &self.config,
                    identity.agent(),
                    0..len,
                    allocation(len),
                )
            })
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

    pub(crate) fn save_counts(&mut self) -> io::Result<()> {
        self.flush()?;
        let pools = self.pools.get_mut();
        // A rollback must invalidate the save too, and older brokers empty every stage at boot.
        let Some(first) = pools.values().map(|pool| &pool.dir).min() else {
            return Ok(());
        };
        let counts = pools
            .iter()
            .map(|(id, pool)| (id.token(), (pool.ledger.used(), pool.ledger.files())))
            .collect();
        dekopon_core::private_file::replace_private_file_with(
            &first.join("stage").join(COUNTS),
            |file| {
                let mut writer = io::BufWriter::new(file);
                serde_json::to_writer(&mut writer, &SavedCounts::V1(counts))?;
                writer.flush()
            },
        )
        .map_err(|error| error.source)
    }

    // Publishes never sync, so this flushes workspace file data as well as the renames.
    pub(crate) fn flush(&self) -> io::Result<()> {
        if !self.pools_root.try_exists()? {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        let flushed = File::open(&self.pools_root)
            .and_then(|root| rustix::fs::syncfs(&root).map_err(std::io::Error::from));
        #[cfg(not(target_os = "linux"))]
        let flushed: std::io::Result<()> = {
            rustix::fs::sync();
            Ok(())
        };
        flushed?;
        tracing::info!(
            name: "storage.fs.flushed",
            { storage.fs.used_bytes = self.used_bytes(),
            storage.fs.max_total_bytes = self.config.max_total_bytes },
            "storage.fs.flushed"
        );
        Ok(())
    }
}

type TreeCount = (PathBuf, io::Result<(u64, u64)>);

#[derive(serde::Serialize, serde::Deserialize)]
enum SavedCounts {
    V1(Vec<(String, (u64, u64))>),
}

fn restore_counts(
    file: File,
    found: &[(PoolIdentity, PathBuf)],
    trees: &mut [TreeCount],
) -> io::Result<()> {
    // Each row has a 64-byte pool token and two decimal u64s.
    if file.metadata()?.len() > 128 * (found.len() as u64 + 1) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let SavedCounts::V1(rows) = serde_json::from_reader(io::BufReader::new(file))?;
    let mismatch = || io::Error::new(io::ErrorKind::InvalidData, "workspace set changed");
    if rows.len() != found.len() {
        return Err(mismatch());
    }
    let mut usage: HashMap<_, _> = rows.into_iter().collect();
    for ((id, _), (_, count)) in found.iter().zip(trees) {
        *count = Ok(usage.remove(&id.token()).ok_or_else(mismatch)?);
    }
    Ok(())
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

fn recount(dir: &Path, size: fn(&fs::Metadata) -> u64) -> io::Result<(u64, u64)> {
    let mut bytes = 0_u64;
    let mut entries = 0_u64;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        entries += 1;
        if meta.is_dir() {
            let (sub_bytes, sub_entries) = recount(&entry.path(), size)?;
            bytes = bytes.saturating_add(sub_bytes);
            entries = entries.saturating_add(sub_entries);
        } else {
            bytes = bytes.saturating_add(size(&meta));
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
    if !into.make_parents(&path)? || {
        let _guard = into.lock_paths(&[&path])?;
        into.stat(raw)?.is_some()
    } {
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
    workspace: Arc<Workspace>,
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
    generation: String,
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

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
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
            QuotaLimit::FileBytes
            | QuotaLimit::TotalBytes
            | QuotaLimit::ReclaimBudgetBytes
            | QuotaLimit::FreeDisk => false,
        },
        Failure::NotFound
        | Failure::AlreadyExists
        | Failure::InvalidPath
        | Failure::NameTooLong
        | Failure::NotADirectory
        | Failure::IsADirectory
        | Failure::NotEmpty
        | Failure::PermissionDenied
        | Failure::Changed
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
    ) -> Result<Self, StorageHostError> {
        let limits = config.limits_for(identity.agent());
        let tree = dir.join("tree");
        let spools = load_spools(&dir, &tree);
        Ok(Self {
            generation: reclaim::generation(&dir)?,
            tree,
            stage: dir.join("stage"),
            dir,
            identity,
            ledger: PoolLedger::new(limits, bytes, entries),
            locks: KeyedLock::new("workspace.paths", shared.bounds.lock_timeout),
            shared: Arc::clone(shared),
            spools: Mutex::new("workspace.spools", spools),
        })
    }
}

impl Pool {
    fn handle(
        workspace: &Arc<Workspace>,
        state: Arc<PoolState>,
    ) -> Result<Arc<Self>, StorageHostError> {
        let mut turns = workspace.activity.lock();
        if !turns.is_empty() {
            let token = state.identity.token();
            for turn in turns.iter_mut() {
                turn.opened(&token, &state)?;
            }
        }
        Ok(Arc::new(Self {
            workspace: Arc::clone(workspace),
            state,
            placed: Mutex::new("workspace.placed", Default::default()),
        }))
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
        {
            let paths = spools.iter().map(|record| &record.path).collect::<Vec<_>>();
            let _guard = self.lock_paths(&paths)?;
            spools.retain(|record| record.live(&self.tree));
        }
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
            .map_err(|Refused { key, .. }| {
                let path = paths.iter().copied().find(|path| path.starts_with(&key));
                WorkspaceError::new(path.unwrap_or(&key), Failure::Io)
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
                        name: "storage.fs.spool.evicted",
                        { storage.fs.bytes = meta.len() },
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
}

impl Pool {
    // Lock-free: the handle pins the opened file, so later commits, renames and removes don't
    // change what it reads.
    pub fn open(&self, raw: &str) -> Result<WorkspaceFile, WorkspaceError> {
        self.open_in(&Roots::new(), raw)
    }

    fn open_in(&self, roots: &Roots, raw: &str) -> Result<WorkspaceFile, WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        let file = resolve(self, roots, &path)?
            .open()
            .map_err(host_failure(&path))?;
        if file.metadata().map_err(host_failure(&path))?.is_dir() {
            return Err(WorkspaceError::new(&path, Failure::IsADirectory));
        }
        Ok(WorkspaceFile {
            path,
            held: Mutex::new("workspace.held", Default::default()),
            file,
            _pool: Arc::clone(&self.state),
        })
    }
}

impl PoolState {
    pub fn stat(&self, raw: &str) -> Result<Option<EntryStat>, WorkspaceError> {
        self.stat_in(&Roots::new(), raw)
    }

    fn stat_in(&self, roots: &Roots, raw: &str) -> Result<Option<EntryStat>, WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        match resolve(self, roots, &path)?.metadata() {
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
        self.list_in(&Roots::new(), raw, cursor, max_entries)
    }

    fn list_in(
        &self,
        roots: &Roots,
        raw: &str,
        cursor: Option<&str>,
        max_entries: u32,
    ) -> Result<Listing, WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        let dir = resolve(self, roots, &path)?;
        let max = usize::try_from(max_entries.clamp(1, MAX_LIST_ENTRIES)).unwrap_or(1);
        // The page plus one, to learn whether more follow; memory stays bounded by the page.
        let mut smallest = BinaryHeap::with_capacity(max + 2);
        let _guard = (!path.is_root() && queue::edge(roots, &path).is_none())
            .then(|| self.lock_paths(&[&path]))
            .transpose()?;
        let opened = dir.open().map_err(host_failure(&path))?;
        let failure = |err: rustix::io::Errno| WorkspaceError::io(&path, &err.into());
        for entry in rustix::fs::Dir::read_from(&opened).map_err(failure)? {
            let entry = entry.map_err(failure)?;
            let Some(host) = entry.file_name().to_str().ok().map(str::to_owned) else {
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
        let next_cursor = names.last().filter(|_| more).map(|(name, _)| name.clone());
        #[cfg(test)]
        tests::LIST_GAP.with_borrow_mut(|hook| {
            if let Some(run) = hook.take() {
                run();
            }
        });
        let mut entries = Vec::with_capacity(names.len());
        for (name, host) in names {
            use rustix::fs::{AtFlags, statat};
            let stat = match statat(&opened, host.as_str(), AtFlags::SYMLINK_NOFOLLOW) {
                Ok(meta) => EntryStat::from_unix(
                    rustix::fs::FileType::from_raw_mode(meta.st_mode),
                    u64::try_from(meta.st_size).unwrap_or(0),
                    meta.st_mtime,
                    i128::from(meta.st_mtime_nsec),
                ),
                Err(rustix::io::Errno::NOENT) => continue,
                Err(error) => return Err(failure(error)),
            };
            entries.push(DirEntry { name, stat });
        }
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
        self.stage_in(&Roots::new(), raw, from)
    }

    fn stage_in(
        self: &Arc<Self>,
        roots: &Roots,
        raw: &str,
        from: StageFrom,
    ) -> Result<StagedFile, WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        if path.is_root() {
            return Err(WorkspaceError::new(&path, Failure::InvalidPath));
        }
        let dest = resolve(self, roots, &path)?;
        if !roots.contains_key(&path) {
            dest.check_parent(&path)?;
        }
        self.stage_file(
            path,
            raw.len(),
            (from == StageFrom::Current).then_some(dest),
        )
    }

    fn stage_file(
        self: &Arc<Self>,
        path: WsPath,
        path_bytes: usize,
        current: Option<Location>,
    ) -> Result<StagedFile, WorkspaceError> {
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
            path_bytes,
            file,
            temp,
            reserved: 0,
            published: false,
        };
        if let Some(dest) = current {
            staging.copy_from(&dest)?;
        }
        Ok(StagedFile {
            staging,
            owner: None,
        })
    }
}

impl PoolState {
    fn stage_name(&self) -> PathBuf {
        let seq = self.shared.stage_seq.fetch_add(1, Ordering::AcqRel);
        self.stage.join(seq.to_string())
    }

    pub fn create_directory(&self, raw: &str) -> Result<(), WorkspaceError> {
        self.create_directory_in(&Roots::new(), raw)
    }

    fn create_directory_in(&self, roots: &Roots, raw: &str) -> Result<(), WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        if path.is_root() {
            return Err(WorkspaceError::new(&path, Failure::InvalidPath));
        }
        if roots.contains_key(&path) {
            return Err(WorkspaceError::new(&path, Failure::AlreadyExists));
        }
        let dest = resolve(self, roots, &path)?;
        let _guard = self.lock_paths(&[&path])?;
        BrokerLedger::reserve_entry(&self.ledger).map_err(|refusal| self.refuse(&path, refusal))?;
        dest.mkdir().map_err(|error| {
            BrokerLedger::release_entry(&self.ledger);
            WorkspaceError::io(&path, &error)
        })?;
        queue::account(
            roots,
            &path,
            queue::Counts::one(0),
            queue::Counts::default(),
        );
        Ok(())
    }

    fn make_parents(&self, path: &WsPath) -> Result<bool, WorkspaceError> {
        let mut ancestors = path.with_ancestors().collect::<Vec<_>>();
        ancestors.pop();
        for ancestor in ancestors {
            let present = {
                let _guard = self.lock_paths(&[&ancestor])?;
                self.stat(&ancestor.to_string())?
            };
            match present {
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
        self.remove_in(&Roots::new(), raw)
    }

    fn remove_in(&self, roots: &Roots, raw: &str) -> Result<(), WorkspaceError> {
        let path = WsPath::parse(raw).map_err(|failure| WorkspaceError::at(raw, failure))?;
        if path.is_root() || roots.contains_key(&path) {
            return Err(WorkspaceError::new(&path, Failure::InvalidPath));
        }
        let host = resolve(self, roots, &path)?;
        let _guard = self.lock_paths(&[&path])?;
        let meta = host.metadata().map_err(host_failure(&path))?;
        host.unlink(entry_stat(&meta).kind)
            .map_err(host_failure(&path))?;
        if !meta.is_dir() {
            self.shared.ledger.release_bytes(&self.ledger, meta.len());
        }
        BrokerLedger::release_entry(&self.ledger);
        queue::account(
            roots,
            &path,
            queue::Counts::default(),
            queue::Counts::one(entry_stat(&meta).size),
        );
        Ok(())
    }

    pub fn rename(&self, from_raw: &str, to_raw: &str) -> Result<(), WorkspaceError> {
        self.rename_in(&Roots::new(), from_raw, to_raw)
    }

    fn rename_in(&self, roots: &Roots, from_raw: &str, to_raw: &str) -> Result<(), WorkspaceError> {
        let from =
            WsPath::parse(from_raw).map_err(|failure| WorkspaceError::at(from_raw, failure))?;
        let to = WsPath::parse(to_raw).map_err(|failure| WorkspaceError::at(to_raw, failure))?;
        if from.is_root()
            || to.is_root()
            || roots.contains_key(&from)
            || roots.contains_key(&to)
            || queue::edge(roots, &from) != queue::edge(roots, &to)
        {
            return Err(WorkspaceError::new(&from, Failure::InvalidPath));
        }
        if from == to {
            return resolve(self, roots, &from)?
                .metadata()
                .map(drop)
                .map_err(host_failure(&from));
        }
        if to.starts_with(&from) {
            return Err(WorkspaceError::new(&to, Failure::InvalidPath));
        }
        let _guard = self.lock_paths(&[&from, &to])?;
        let source_path = resolve(self, roots, &from)?;
        let destination = resolve(self, roots, &to)?;
        let source = source_path.metadata().map_err(host_failure(&from))?;
        let replaced = match destination.metadata() {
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
        let visible = self.host_path(&to).as_os_str().len();
        if source.is_dir() && visible > self.host_path(&from).as_os_str().len() {
            check_moved_paths(source_path.clone(), visible).map_err(host_failure(&to))?;
        }
        source_path
            .rename(&destination)
            .map_err(host_failure(&to))?;
        if let Some(meta) = replaced {
            queue::account(
                roots,
                &to,
                queue::Counts::default(),
                queue::Counts::one(entry_stat(&meta).size),
            );
            if !meta.is_dir() {
                self.shared.ledger.release_bytes(&self.ledger, meta.len());
            }
            BrokerLedger::release_entry(&self.ledger);
        }
        Ok(())
    }

    #[must_use]
    pub fn usage(&self) -> PoolUsage {
        self.shared
            .ledger
            .usage(&self.ledger, self.shared.bounds.write_bytes_per_call)
    }
}

fn check_moved_paths(mut dir: Location, visible: usize) -> io::Result<()> {
    use std::os::unix::ffi::OsStrExt as _;
    let base = dir.name.as_os_str().len();
    let children = |dir: &Location| -> io::Result<Vec<_>> {
        let opened = dir.open()?;
        let prefix = visible + (dir.name.as_os_str().len() - base) + 1;
        let mut directories = Vec::new();
        for entry in Location::children(&opened)? {
            let entry = entry?;
            let name = std::ffi::OsStr::from_bytes(entry.file_name().to_bytes());
            if prefix + name.len() > MAX_HOST_PATH_BYTES {
                return Err(io::ErrorKind::InvalidFilename.into());
            }
            if rustix::fs::FileType::from_raw_mode(
                rustix::fs::statat(&opened, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW)?.st_mode,
            ) == rustix::fs::FileType::Directory
            {
                directories.push(name.to_owned());
            }
        }
        Ok(directories)
    };
    let mut stack = vec![children(&dir)?];
    while let Some(siblings) = stack.last_mut() {
        if let Some(child) = siblings.pop() {
            dir.name.push(child);
            stack.push(children(&dir)?);
        } else {
            stack.pop();
            dir.name.pop();
        }
    }
    Ok(())
}

impl EntryStat {
    fn from_unix(kind: rustix::fs::FileType, len: u64, seconds: i64, nanos: i128) -> Self {
        use rustix::fs::FileType;

        let directory = kind == FileType::Directory;
        let millis = i128::from(seconds) * 1000 + nanos / 1_000_000;
        Self {
            kind: if directory {
                EntryKind::Directory
            } else {
                EntryKind::File
            },
            size: if directory { 0 } else { len },
            modified_ms: u64::try_from(millis.max(0)).unwrap_or(u64::MAX),
        }
    }
}

fn entry_stat(meta: &fs::Metadata) -> EntryStat {
    EntryStat::from_unix(
        if meta.is_dir() {
            rustix::fs::FileType::Directory
        } else {
            rustix::fs::FileType::RegularFile
        },
        meta.len(),
        meta.mtime(),
        i128::from(meta.mtime_nsec()),
    )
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
    held: Mutex<std::sync::Weak<File>>,
    path: WsPath,
    file: File,
    _pool: Arc<PoolState>,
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
    path_bytes: usize,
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

impl Pool {
    fn reserve_growth(
        &self,
        path: &WsPath,
        reserved: u64,
        write: std::ops::Range<u64>,
    ) -> Result<(), WorkspaceError> {
        let end = write.end;
        if end <= reserved {
            return Ok(());
        }
        self.workspace
            .admit(allocation(end) - write.start, || {
                self.shared
                    .ledger
                    .reserve_growth(&self.ledger, reserved..end)
            })
            .map_err(|refusal| self.refuse(path, refusal))
    }

    fn hold_write(&self, path: &WsPath, start: u64, end: u64) -> Result<DiskHold, WorkspaceError> {
        let bytes = allocation(end) - start;
        self.shared
            .ledger
            .hold_disk(bytes)
            .map_err(|refusal| self.refuse(path, refusal))?;
        Ok(DiskHold {
            shared: Arc::clone(&self.shared),
            bytes,
        })
    }
}

impl Staging {
    // Admission counts allocation, not length: filling a hole allocates without growing the file,
    // and the filesystem allocates whole blocks.
    fn reserve_write(&mut self, offset: u64, end: u64) -> Result<DiskHold, WorkspaceError> {
        let start = offset.min(self.reserved) / BLOCK * BLOCK;
        self.pool
            .reserve_growth(&self.path, self.reserved, start..end)?;
        self.reserved = self.reserved.max(end);
        match self.pool.hold_write(&self.path, start, end) {
            Ok(hold) => Ok(hold),
            Err(error) => {
                self.reconcile()?;
                Err(error)
            }
        }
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

    fn copy_from(&mut self, dest: &Location) -> Result<(), WorkspaceError> {
        match dest.open() {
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

#[derive(Debug)]
struct DiskHold {
    shared: Arc<Shared>,
    bytes: u64,
}

impl Drop for DiskHold {
    fn drop(&mut self) {
        self.shared.ledger.settle_disk(self.bytes);
    }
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
    owner: Option<std::sync::Weak<Mutex<SessionRoots>>>,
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
        let Some(owner) = &self.owner else {
            return self.publish_in(&Roots::new());
        };
        let owner = owner
            .upgrade()
            .ok_or_else(|| WorkspaceError::new(&self.staging.path, Failure::Closed))?;
        let state = owner.lock();
        if state.closed {
            return Err(WorkspaceError::new(&self.staging.path, Failure::Closed));
        }
        self.publish_in(&state.roots)
    }

    fn publish_in(mut self, roots: &Roots) -> Result<(), WorkspaceError> {
        let pool = Arc::clone(&self.staging.pool);
        let write = Pending::write(&mut self.staging, Expect::Any)?;
        let _guard = pool.lock_paths(&[&write.path])?;
        apply(&pool, roots, &mut [write], None).map(drop)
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

#[derive(Debug, thiserror::Error)]
pub enum QueueError {
    #[error("operation at {path} exceeds the storage limits for one call")]
    Limit {
        path: String,
        source: StorageHostError,
    },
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
struct SessionRoots {
    roots: Roots,
    closed: bool,
}

#[derive(Debug)]
pub struct WorkspaceSession {
    pool: Arc<Pool>,
    invocation: Invocation,
    access: StorageAccess,
    pending: Vec<Pending>,
    private_conditions: HashMap<std::os::fd::RawFd, Arc<File>>,
    roots: Arc<Mutex<SessionRoots>>,
    pub(crate) operations: u64,
    pub(crate) read_bytes: u64,
    pub(crate) write_bytes: u64,
    pub(crate) quota_denials: u64,
}

impl Drop for WorkspaceSession {
    fn drop(&mut self) {
        self.roots.lock().closed = true;
    }
}

impl WorkspaceSession {
    pub(crate) fn begin(pool: Arc<Pool>, id: InvocationId, access: StorageAccess) -> Self {
        let invocation = Invocation {
            id,
            started: SystemTime::now(),
        };
        pool.touch();
        Self {
            pool,
            invocation,
            access,
            pending: Vec::new(),
            private_conditions: HashMap::new(),
            roots: Arc::new(Mutex::new(
                "workspace.roots",
                SessionRoots {
                    roots: Roots::new(),
                    closed: false,
                },
            )),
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

    pub fn charge_read(&mut self, max_bytes: u32) -> u32 {
        self.note_call();
        let allowed = u64::from(max_bytes).min(self.bounds().read_bytes_per_call);
        u32::try_from(allowed).unwrap_or(u32::MAX)
    }

    pub fn note_read(&mut self, bytes: usize) {
        self.read_bytes = self.read_bytes.saturating_add(bytes as u64);
    }

    pub fn charge_write(&mut self, bytes: usize) -> Result<(), StorageHostError> {
        self.note_call();
        let bytes = bytes as u64;
        if bytes > self.bounds().write_bytes_per_call {
            return Err(StorageHostError::QuotaExceeded);
        }
        self.write_bytes = self.write_bytes.saturating_add(bytes);
        Ok(())
    }

    fn bounds(&self) -> StorageBounds {
        self.pool.shared.bounds
    }

    pub fn note_call(&mut self) {
        self.operations = self.operations.saturating_add(1);
    }

    pub fn note_failure(&mut self, error: &WorkspaceError) {
        if matches!(error.failure, Failure::QuotaExceeded(_)) {
            self.quota_denials = self.quota_denials.saturating_add(1);
        }
    }

    // All or none on error only: a crash between renames leaves the earlier ones published.
    pub fn finish(mut self, succeeded: bool) -> Result<StorageEvidence, StorageHostError> {
        self.roots.lock().closed = true;
        if succeeded && !self.pending.is_empty() {
            let paths = self.pending.iter().map(|op| &op.path).collect::<Vec<_>>();
            self.pool
                .lock_paths(&paths)
                .and_then(|_guard| {
                    apply(
                        &self.pool,
                        &Roots::new(),
                        &mut self.pending,
                        Some(&self.invocation),
                    )
                })
                .map_err(|error| {
                    dekopon_core::warn_event!(
                        event: "storage_fs_publish_failed",
                        class: error.failure.label(),
                        error: &error,
                        storage.fs.path = %error.path,
                        invocation.id = %self.invocation.id
                    );
                    StorageHostError::QueueRefused(error)
                })?;
        }
        Ok(StorageEvidence {
            operations: self.operations,
            syncs: 0,
            quota_denials: self.quota_denials,
            read_bytes: self.read_bytes,
            write_bytes: self.write_bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use dekopon_capability::ConversationLevel;

    use super::*;
    use crate::pool_identity::{AttestedConversation, PoolIsolation};

    const MIB: u64 = 1024 * 1024;
    const FLOOR: u64 = 1024 * MIB;

    type RemoveRetired = Box<dyn FnOnce(&Path) -> io::Result<()>>;

    thread_local! {
        pub(super) static BEFORE_RETIRE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
        pub(super) static RETIRED: std::cell::RefCell<Option<fn(&Path)>> = const { std::cell::RefCell::new(None) };
        pub(super) static REMOVE_RETIRED: std::cell::RefCell<Option<RemoveRetired>> = const { std::cell::RefCell::new(None) };
        pub(super) static LIST_GAP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
        pub(super) static APPLY_GAP: std::cell::RefCell<Option<Box<dyn FnMut()>>> = const { std::cell::RefCell::new(None) };
        pub(super) static RESERVE_GAP: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
        pub(super) static FAIL_PUBLISH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
        pub(super) static CARRY_GAP: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
            const { std::cell::RefCell::new(None) };
    }

    fn pool(workspace: &Arc<Workspace>) -> Arc<Pool> {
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
        let bounds = StorageBounds {
            lock_timeout: Duration::from_millis(20),
            ..StorageBounds::default()
        };
        let workspace = Workspace::boot_with_bounds(
            dir.path(),
            &StorageLimits::default(),
            bounds,
            writer_lock(),
        )
        .unwrap();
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
        assert!(started.elapsed() >= bounds.lock_timeout);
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
        let bounds = StorageBounds {
            lock_timeout: Duration::from_millis(10),
            ..StorageBounds::default()
        };
        let workspace = Workspace::boot_with_bounds(
            dir.path(),
            &StorageLimits::default(),
            bounds,
            writer_lock(),
        )
        .unwrap();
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
            pool.rename("file", "dir/b").unwrap_err(),
            WorkspaceError::at("/dir/b", Failure::Io)
        );
        assert_eq!(
            pool.open("file").unwrap().read_at(0, 8).unwrap(),
            b"original"
        );
        assert!(pool.stat("dir/b").unwrap().is_none());
    }

    #[test]
    fn a_queue_lock_deadline_leaves_every_path_and_reservation_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let bounds = StorageBounds {
            lock_timeout: Duration::from_millis(10),
            ..StorageBounds::default()
        };
        let workspace = Workspace::boot_with_bounds(
            dir.path(),
            &StorageLimits::default(),
            bounds,
            writer_lock(),
        )
        .unwrap();
        let pool = pool(&workspace);
        let mut call = WorkspaceSession::begin(
            Arc::clone(&pool),
            "queue".parse().unwrap(),
            StorageAccess::ReadWrite,
        );
        call.queue(&[
            Op::CreateDirectory("a"),
            Op::Write {
                path: "z",
                bytes: b"new",
                expect: Expect::Any,
            },
        ])
        .unwrap();
        let _held = pool.lock_paths(&[&WsPath::parse("z").unwrap()]).unwrap();
        assert!(matches!(
            call.finish(true),
            Err(StorageHostError::QueueRefused(error)) if error == WorkspaceError::at("/z", Failure::Io)
        ));
        assert_eq!(pool.stat("a").unwrap(), None);
        assert_eq!(pool.stat("z").unwrap(), None);
        assert_eq!(pool.usage().files, 0);
        assert_eq!(pool.usage().used_bytes, 0);
    }

    #[test]
    fn a_directory_rename_counts_encoded_bytes_through_the_last_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let workspace = Workspace::boot(&root, &StorageLimits::default(), writer_lock()).unwrap();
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
        let workspace =
            Workspace::boot(dir.path(), &StorageLimits::default(), writer_lock()).unwrap();
        let file = WorkspaceFile {
            held: Mutex::new("workspace.held", Default::default()),
            _pool: Arc::clone(&pool(&workspace).state),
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

    pub(super) fn writer_lock() -> Arc<dekopon_concurrency::FileLockGuard> {
        Arc::new(
            dekopon_concurrency::FileLock::new("test", Duration::ZERO, None)
                .try_acquire(tempfile::tempfile().unwrap(), None)
                .unwrap(),
        )
    }

    #[test]
    fn boot_matches_serial_counts_for_uneven_workspaces() {
        use dekopon_test_support::CaptureLayer;
        use tracing_subscriber::prelude::*;

        let root = tempfile::tempdir().unwrap();
        let pools = root.path().join("pools");
        let mut expected = HashMap::new();
        for i in 0..24 {
            let identity = channel_identity(&i.to_string());
            let tree = pools.join(identity.key_path()).join("tree");
            let nested = tree.join("nested");
            private_dir(&nested).unwrap();
            let files = if i == 7 { 1024 } else { i };
            let contents = vec![0; i + 1];
            for file in 0..files {
                fs::write(nested.join(file.to_string()), &contents).unwrap();
            }
            expected.insert(identity, recount(&tree, fs::Metadata::len).unwrap());
        }
        let capture = CaptureLayer::new();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let bytes = expected.values().map(|(bytes, _)| bytes).sum::<u64>();
        let entries = expected.values().map(|(_, files)| files).sum::<u64>();
        for source in ["counted", "saved"] {
            let mut workspace =
                Workspace::boot(root.path(), &StorageLimits::default(), writer_lock()).unwrap();
            assert_eq!(workspace.used_bytes(), bytes);
            let boot = capture.events_where(
                "dekopon_storage_host",
                &[("storage.fs.count_source", source)],
            );
            assert_eq!(
                boot[0].field("storage.fs.entries").unwrap(),
                entries.to_string()
            );
            assert_eq!(
                boot[0].field("storage.fs.recount_reason").is_some(),
                source == "counted"
            );
            let pools = workspace.pools.lock();
            assert_eq!(pools.len(), expected.len());
            for (identity, count) in &expected {
                let ledger = &pools[identity].ledger;
                assert_eq!((ledger.used(), ledger.files()), *count);
            }
            drop(pools);
            Arc::get_mut(&mut workspace).unwrap().save_counts().unwrap();
        }
    }

    #[test]
    fn boot_reports_the_first_unreadable_tree_in_discovery_order() {
        use std::os::unix::fs::PermissionsExt as _;

        let root = tempfile::tempdir().unwrap();
        let pools = root.path().join("pools");
        for i in 0..12 {
            let dir = pools.join(channel_identity(&i.to_string()).key_path());
            private_dir(&dir.join("tree")).unwrap();
        }
        let mut found = Vec::new();
        discover(&pools, &mut Vec::new(), &mut found).unwrap();
        let first = found[2].1.join("tree");
        let blocked = [first.join("nested"), found[5].1.join("tree")];
        private_dir(&blocked[0]).unwrap();
        for path in &blocked {
            fs::set_permissions(path, fs::Permissions::from_mode(0o000)).unwrap();
        }
        let stage = found[9].1.join("stage");
        fs::write(&stage, []).unwrap();
        let boot = || Workspace::boot(root.path(), &StorageLimits::default(), writer_lock());
        assert!(
            matches!(boot(), Err(StorageHostError::RootIo { path, source })
            if path == first && source.kind() == io::ErrorKind::PermissionDenied)
        );
        for path in blocked {
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        fs::remove_file(stage).unwrap();
        assert_eq!(boot().unwrap().pools.lock().len(), found.len());
    }

    fn writer() -> (tempfile::TempDir, WorkspaceSession) {
        let root = tempfile::tempdir().unwrap();
        let workspace =
            Workspace::boot(root.path(), &StorageLimits::default(), writer_lock()).unwrap();
        (
            root,
            WorkspaceSession::begin(
                pool(&workspace),
                "writer".parse().unwrap(),
                StorageAccess::ReadWrite,
            ),
        )
    }

    fn list_during_write(pool: &Arc<Pool>, write: impl FnOnce() + Send) -> Listing {
        use std::sync::mpsc::sync_channel;

        let reader = WorkspaceSession::begin(
            Arc::clone(pool),
            "reader".parse().unwrap(),
            StorageAccess::ReadOnly,
        );
        let (start, ready) = sync_channel(0);
        let (blocked, waiting) = sync_channel(0);
        std::thread::scope(|scope| {
            scope.spawn(move || {
                ready.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!(pool.locks.try_lock([WsPath::parse("d").unwrap()]).is_err());
                blocked.send(()).unwrap();
                write();
            });
            LIST_GAP.set(Some(Box::new(move || {
                start.send(()).unwrap();
                waiting.recv_timeout(Duration::from_secs(5)).unwrap();
            })));
            reader.list("d", None, 10).unwrap()
        })
    }

    #[test]
    fn a_queued_directory_replacement_waits_for_the_whole_listing() {
        let (_root, mut call) = writer();
        let pool = call.pool();
        pool.create_directory("d").unwrap();
        put(&pool, "d/x", b"old");
        let before = pool.list("d", None, 10).unwrap();
        call.queue(&[
            Op::Remove {
                path: "d/x",
                unchanged: None,
            },
            Op::Remove {
                path: "d",
                unchanged: None,
            },
            Op::CreateDirectory("d"),
            Op::Write {
                path: "d/x",
                bytes: b"longer",
                expect: Expect::Any,
            },
        ])
        .unwrap();
        let listing = list_during_write(&pool, move || {
            call.finish(true).unwrap();
        });
        assert_eq!(listing, before);
        assert_eq!(listing.entries[0].stat.size, 3);
        assert_eq!(pool.stat("d/x").unwrap().unwrap().size, 6);
    }

    #[test]
    fn another_session_removing_a_child_waits_for_the_whole_listing() {
        let (_root, mut call) = writer();
        let pool = call.pool();
        pool.create_directory("d").unwrap();
        put(&pool, "d/x", b"old");
        put(&pool, "d/y", b"kept");
        let before = pool.list("d", None, 10).unwrap();
        let listing = list_during_write(&pool, move || call.remove("d/x").unwrap());
        assert_eq!(listing, before);
        assert_eq!(listing.entries.len(), 2);
        assert_eq!(pool.stat("d/x").unwrap(), None);
    }

    #[test]
    fn a_root_listing_skips_a_vanished_entry_and_can_resume() {
        let (_root, mut call) = writer();
        let pool = call.pool();
        put(&pool, "x", b"old");
        put(&pool, "y", b"kept");
        LIST_GAP.set(Some(Box::new(move || call.remove("x").unwrap())));
        let page = pool.list("/", None, 1).unwrap();
        assert!(page.entries.is_empty());
        assert_eq!(page.next_cursor.as_deref(), Some("x"));
        let rest = pool.list("/", page.next_cursor.as_deref(), 1).unwrap();
        assert_eq!(rest.entries[0].name, "y");
    }

    #[test]
    fn listing_stats_a_dangling_link_without_following_it() {
        let (_root, call) = writer();
        let pool = call.pool();
        std::os::unix::fs::symlink("missing", host(&pool, "link")).unwrap();
        let listing = call.list("/", None, 10).unwrap();
        assert_eq!(listing.entries[0].stat, call.stat("link").unwrap().unwrap());
    }

    #[test]
    fn a_reader_between_apply_steps_never_sees_a_missing_replaced_child_or_cancelled_write() {
        let (_root, mut call) = writer();
        let pool = call.pool();
        pool.create_directory("d").unwrap();
        put(&pool, "d/x", b"old");
        let remove = |path| Op::Remove {
            path,
            unchanged: None,
        };
        let write = |path| Op::Write {
            path,
            bytes: b"new",
            expect: Expect::Any,
        };
        call.queue(&[
            remove("d/x"),
            remove("d"),
            Op::CreateDirectory("d"),
            write("d/x"),
            write("x"),
            remove("x"),
            write("z"),
        ])
        .unwrap();
        let reader =
            WorkspaceSession::begin(pool, "observer".parse().unwrap(), StorageAccess::ReadOnly);
        let steps = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&steps);
        APPLY_GAP.set(Some(Box::new(move || {
            assert_eq!(reader.open("d/x").unwrap().read_at(0, 4).unwrap(), b"new");
            assert_eq!(reader.stat("x").unwrap(), None);
            assert_eq!(
                reader.stat("z").unwrap().is_some(),
                seen.fetch_add(1, Ordering::Relaxed) != 0
            );
        })));
        call.finish(true).unwrap();
        APPLY_GAP.set(None);
        assert_eq!(steps.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_process_exit_between_steps_leaves_whole_trees_and_boot_discards_staging() {
        const ROOT: &str = "DEKOPON_TEST_WORKSPACE_EXIT_ROOT";
        if let Some(root) = std::env::var_os(ROOT) {
            let workspace =
                Workspace::boot(Path::new(&root), &StorageLimits::default(), writer_lock())
                    .unwrap();
            let pool = pool(&workspace);
            pool.create_directory("a").unwrap();
            let mut call = WorkspaceSession::begin(
                pool,
                "interrupted".parse().unwrap(),
                StorageAccess::ReadWrite,
            );
            for (dir, path) in [("a", "a/file"), ("b", "b/file")] {
                call.queue(&[
                    Op::CreateDirectory(dir),
                    Op::Write {
                        path,
                        bytes: b"whole",
                        expect: Expect::Absent,
                    },
                ])
                .unwrap();
            }
            APPLY_GAP.set(Some(Box::new(|| std::process::exit(86))));
            call.finish(true).unwrap();
            panic!("missing interruption");
        }
        let root = tempfile::tempdir().unwrap();
        let mut workspace =
            Workspace::boot(root.path(), &StorageLimits::default(), writer_lock()).unwrap();
        let counts = pool(&workspace).stage.join(COUNTS);
        Arc::get_mut(&mut workspace).unwrap().save_counts().unwrap();
        drop(workspace);
        assert!(counts.is_file());
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "workspace::tests::a_process_exit_between_steps_leaves_whole_trees_and_boot_discards_staging"])
            .env(ROOT, root.path())
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(86), "{child:?}");
        assert!(!counts.exists());
        for _ in 0..2 {
            let workspace =
                Workspace::boot(root.path(), &StorageLimits::default(), writer_lock()).unwrap();
            let pool = pool(&workspace);
            assert_eq!(
                pool.open("a/file").unwrap().read_at(0, 10).unwrap(),
                b"whole"
            );
            assert_eq!(pool.stat("b").unwrap(), None);
            assert_eq!(fs::read_dir(&pool.stage).unwrap().count(), 0);
            assert_eq!((pool.usage().files, pool.usage().used_bytes), (2, 5));
        }
    }

    #[test]
    fn private_writes_create_in_place_and_undo_partial_creation() {
        let (_root, mut call) = writer();
        call.queue(&[Op::CreateDirectory("d")]).unwrap();
        let pool = call.pool();
        let seq = pool.shared.stage_seq.load(Ordering::Relaxed);
        let write = |path| Op::Write {
            path,
            bytes: b"new",
            expect: Expect::Any,
        };
        call.queue(&[Op::CreateDirectory("d/sub"), write("d/sub/x")])
            .unwrap();
        assert_eq!(pool.shared.stage_seq.load(Ordering::Relaxed), seq);
        let before = pool.usage();
        let private = fs::read_dir(&pool.stage)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let obstacle = private.join("z");
        let blocker = obstacle.clone();
        APPLY_GAP.set(Some(Box::new(move || {
            File::create(&blocker).unwrap();
        })));
        assert!(call.queue(&[write("d/a"), write("d/z")]).is_err());
        APPLY_GAP.set(None);
        fs::remove_file(obstacle).unwrap();
        assert_eq!(call.stat("d/a").unwrap(), None);
        assert_eq!(pool.usage().files, before.files);
        assert_eq!(pool.usage().used_bytes, before.used_bytes);
    }

    #[test]
    fn dropping_a_private_tree_releases_only_the_reservations_it_made() {
        let (_root, mut call) = writer();
        let pool = call.pool();
        let write = |path| Op::Write {
            path,
            bytes: b"new",
            expect: Expect::Any,
        };
        call.queue(&[
            Op::CreateDirectory("d"),
            Op::CreateDirectory("d/sub"),
            write("d/sub/x"),
        ])
        .unwrap();
        let private = fs::read_dir(&pool.stage)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        call.rename("d/sub/x", "d/y").unwrap();
        call.remove("d/sub").unwrap();
        call.create_directory("d/sub").unwrap();
        call.queue(&[write("d/sub/x"), write("d/y")]).unwrap();
        call.rename("d/y", "d/sub/x").unwrap();
        fs::write(private.join("unaccounted"), b"foreign").unwrap();
        drop(call);
        assert_eq!(pool.usage().files, 0);
        assert_eq!(pool.usage().used_bytes, 0);
    }

    #[test]
    fn a_private_call_reserves_the_whole_batch_before_creating_any_entry() {
        let (_root, mut call) = writer();
        call.queue(&[Op::CreateDirectory("d")]).unwrap();
        let pool = call.pool();
        pool.shared.ledger.fake_free.store(
            FsConfig::default().min_free_disk_bytes + BLOCK,
            Ordering::Release,
        );
        let write = |path| Op::Write {
            path,
            bytes: b"x",
            expect: Expect::Any,
        };
        APPLY_GAP.set(Some(Box::new(|| panic!("acted before admission"))));
        let result = call.queue(&[write("d/a"), write("d/b")]);
        APPLY_GAP.set(None);
        let Err(QueueError::Entry(error)) = result else {
            panic!("expected a disk refusal")
        };
        assert_eq!(refused(error).limit, QuotaLimit::FreeDisk);
        assert_eq!(pool.usage().files, 1);
        assert_eq!(pool.usage().used_bytes, 0);
        call.queue(&[write("d/b")]).unwrap();
    }

    #[test]
    fn repeated_conditions_share_one_duplicate_until_the_queue_drops() {
        let (_root, mut call) = writer();
        put(&call.pool(), "x", b"old");
        let file = call.open("x").unwrap();
        for _ in 0..64 {
            call.queue(&[Op::Remove {
                path: "x",
                unchanged: Some(&file),
            }])
            .unwrap();
        }
        assert_eq!(file.held.lock().strong_count(), 64);
        drop(call);
        assert_eq!(file.held.lock().strong_count(), 0);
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
            writer_lock(),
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
        let workspace =
            Workspace::boot(dir.path(), &StorageLimits::default(), writer_lock()).unwrap();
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
        let boot =
            || Workspace::boot(dir.path(), &StorageLimits::default(), writer_lock()).unwrap();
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

    #[derive(Clone, Copy)]
    enum Trigger {
        Pressure,
        Sweep,
    }

    fn reclaim_limits() -> StorageLimits {
        StorageLimits {
            fs: FsConfig {
                reclaim_budget_bytes: Some(6),
                min_free_disk_bytes: 0,
                ..FsConfig::default()
            },
            ..StorageLimits::default()
        }
    }

    #[test]
    fn an_impossible_queue_leaves_idle_files_and_records_untouched() {
        for (first, second, directory) in [
            ("a", "b", None),
            ("d/a", "d/b", Some("d")),
            ("a", "d/b", Some("d")),
        ] {
            for (limit, last) in [
                (QuotaLimit::ReclaimBudgetBytes, &b"34"[..]),
                (QuotaLimit::FreeDisk, b"3"),
                (QuotaLimit::PoolFiles, b"3"),
                (QuotaLimit::PoolBytes, b"34"),
                (QuotaLimit::FileBytes, b"3456"),
            ] {
                let root = tempfile::tempdir().unwrap();
                let mut limits = reclaim_limits();
                limits.fs.reclaim_budget_bytes = Some(3);
                match limit {
                    QuotaLimit::PoolFiles => {
                        limits.fs.per_pool.max_files = 1 + u64::from(directory.is_some())
                    }
                    QuotaLimit::PoolBytes => {
                        limits.fs.per_pool.max_bytes = 3;
                        limits.fs.per_pool.max_file_bytes = 3;
                    }
                    QuotaLimit::FileBytes => limits.fs.per_pool.max_file_bytes = 3,
                    QuotaLimit::FreeDisk => limits.fs.min_free_disk_bytes = FLOOR,
                    QuotaLimit::TotalBytes | QuotaLimit::ReclaimBudgetBytes => {}
                }
                let workspace = Workspace::boot(root.path(), &limits, writer_lock()).unwrap();
                workspace
                    .shared
                    .ledger
                    .fake_free
                    .store(FLOOR + BLOCK, Ordering::Release);
                let victim = channel_pool(&workspace, "old");
                victim.touch();
                put(&victim, "f", b"old");
                let path = host(&victim, "f");
                drop(victim);
                let mut call = WorkspaceSession::begin(
                    pool(&workspace),
                    "queue".parse().unwrap(),
                    StorageAccess::ReadWrite,
                );
                let mut ops = Vec::new();
                if let Some(dir) = directory {
                    ops.push(Op::CreateDirectory(dir));
                }
                for (path, bytes) in [(first, &b"12"[..]), (second, last)] {
                    ops.push(Op::Write {
                        path,
                        bytes,
                        expect: Expect::Any,
                    });
                }
                for _ in 0..2 {
                    let Err(QueueError::Entry(error)) = call.queue(&ops) else {
                        panic!("expected {limit:?} for {ops:?}");
                    };
                    assert_eq!(refused(error).limit, limit);
                    assert!(!workspace.records.exists(), "{limit:?} for {ops:?}");
                    assert_eq!(fs::read(&path).unwrap(), b"old");
                    assert_eq!(workspace.used_bytes(), 3);
                    assert_eq!((call.pool.ledger.used(), call.pool.ledger.files()), (0, 0));
                }
            }
        }
    }

    fn full_budget() -> (tempfile::TempDir, Arc<Workspace>, WorkspaceSession) {
        let root = tempfile::tempdir().unwrap();
        let limits = reclaim_limits();
        let workspace = Workspace::boot(root.path(), &limits, writer_lock()).unwrap();
        let writer = pool(&workspace);
        put(&writer, "x", b"new");
        let victim = channel_pool(&workspace, "old");
        victim.touch();
        put(&victim, "f", b"old");
        let call =
            WorkspaceSession::begin(writer, "queue".parse().unwrap(), StorageAccess::ReadWrite);
        (root, workspace, call)
    }

    #[test]
    fn a_write_whose_condition_already_fails_leaves_idle_workspaces_alone() {
        for changed in [false, true] {
            let (_root, workspace, mut call) = full_budget();
            let opened = call.open("x").unwrap();
            fs::remove_file(host(&call.pool, "x")).unwrap();
            fs::write(host(&call.pool, "x"), b"new").unwrap();
            let (expect, failure) = if changed {
                (Expect::Unchanged(&opened), Failure::Changed)
            } else {
                (Expect::Absent, Failure::AlreadyExists)
            };
            let refusal = call.queue(&[Op::Write {
                path: "x",
                bytes: b"two",
                expect,
            }]);
            let victim = channel_pool(&workspace, "old");
            assert_eq!(victim.open("f").unwrap().read_at(0, 3).unwrap(), b"old");
            let Err(QueueError::Entry(error)) = refusal else {
                panic!("expected {failure:?}, got {refusal:?}");
            };
            assert_eq!((error.path.as_str(), error.failure), ("/x", failure));
            assert!(!workspace.records.exists());
            assert_eq!(workspace.used_bytes(), 6);
            assert_eq!((call.pool.ledger.used(), call.pool.ledger.files()), (3, 1));
        }
    }

    #[test]
    fn a_queue_over_its_own_limit_leaves_idle_workspaces_alone_when_room_appears() {
        let root = tempfile::tempdir().unwrap();
        let mut limits = reclaim_limits();
        limits.fs.per_pool.max_bytes = 4;
        limits.fs.per_pool.max_file_bytes = 4;
        let workspace = Workspace::boot(root.path(), &limits, writer_lock()).unwrap();
        let writer = pool(&workspace);
        put(&writer, "x", b"ab");
        put(&writer, "y", b"c");
        let victim = channel_pool(&workspace, "old");
        victim.touch();
        put(&victim, "f", b"old");
        let kept = host(&victim, "f");
        drop(victim);
        let mut call = WorkspaceSession::begin(
            Arc::clone(&writer),
            "queue".parse().unwrap(),
            StorageAccess::ReadWrite,
        );
        RESERVE_GAP.set(Some(Box::new(move || writer.remove("y").unwrap())));
        let refusal = call.queue(&[Op::Write {
            path: "x",
            bytes: b"12",
            expect: Expect::Absent,
        }]);
        assert_eq!(fs::read(kept).unwrap(), b"old");
        assert!(!workspace.records.exists());
        let Err(QueueError::Entry(error)) = refusal else {
            panic!("expected a refusal, got {refusal:?}");
        };
        assert_eq!(refused(error).limit, QuotaLimit::PoolBytes);
        assert_eq!((call.pool.ledger.used(), call.pool.ledger.files()), (2, 1));
        assert_eq!(workspace.used_bytes(), 5);
    }

    #[test]
    fn a_remove_queued_before_a_create_still_makes_room_for_it() {
        let remove = || Op::Remove {
            path: "x",
            unchanged: None,
        };
        let create = || Op::Write {
            path: "x",
            bytes: b"two",
            expect: Expect::Absent,
        };
        for calls in [
            vec![vec![remove(), create()]],
            vec![vec![remove()], vec![create()]],
        ] {
            let (_root, workspace, mut call) = full_budget();
            for ops in &calls {
                call.queue(ops).unwrap();
            }
            let writer = call.pool();
            call.finish(true).unwrap();
            assert_eq!(writer.open("x").unwrap().read_at(0, 3).unwrap(), b"two");
            let victim = channel_pool(&workspace, "old");
            assert!(victim.stat("f").unwrap().is_none());
        }
    }

    #[test]
    fn a_short_spool_source_cannot_retire_idle_workspaces() {
        for existing in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let mut limits = reclaim_limits();
            limits.fs.reclaim_budget_bytes = Some(3);
            let workspace = Workspace::boot(root.path(), &limits, writer_lock()).unwrap();
            let victim = channel_pool(&workspace, "old");
            victim.touch();
            put(&victim, "f", b"old");
            let path = host(&victim, "f");
            drop(victim);
            let identity = channel_identity("dest");
            if existing {
                drop(workspace.pool(&identity).unwrap());
            }
            let source = tempfile::tempfile().unwrap();
            source.set_len(1).unwrap();
            let error = workspace
                .spool(&identity, "result", &source, 2)
                .unwrap_err();
            assert_eq!(error.failure, Failure::Io);
            assert!(!workspace.records.exists());
            assert_eq!(workspace.pools.lock().contains_key(&identity), existing);
            assert_eq!(fs::read(path).unwrap(), b"old");
            assert_eq!(workspace.used_bytes(), 3);
            workspace.spool(&identity, "result", &source, 1).unwrap();
            assert_eq!(workspace.used_bytes(), 1);
        }
    }

    fn fill_budget(workspace: &Arc<Workspace>) {
        for (index, name) in ["first", "second", "third"].into_iter().enumerate() {
            let victim = channel_pool(workspace, name);
            put(&victim, "f", &b"abc"[..=index]);
            File::create(victim.dir.join("last-used"))
                .unwrap()
                .set_modified(UNIX_EPOCH + Duration::from_secs(index as u64))
                .unwrap();
        }
    }

    #[test]
    fn a_stale_prefix_is_replanned_before_any_workspace_moves() {
        for size in [3, 5] {
            let root = tempfile::tempdir().unwrap();
            let workspace = Workspace::boot(root.path(), &reclaim_limits(), writer_lock()).unwrap();
            fill_budget(&workspace);
            let during = Arc::clone(&workspace);
            let (send, receive) = std::sync::mpsc::sync_channel(1);
            BEFORE_RETIRE.set(Some(Box::new(move || {
                send.send(channel_pool(&during, "second")).unwrap();
            })));
            let mut file = pool(&workspace).stage("new", StageFrom::Empty).unwrap();
            let result = file.write_at(0, &b"12345"[..size]);
            let opened = receive.try_recv().unwrap();
            assert_eq!(opened.open("f").unwrap().read_at(0, 3).unwrap(), b"ab");
            if size == 3 {
                result.unwrap();
                assert_eq!(workspace.used_bytes(), 5);
                assert_eq!(fs::read_dir(&workspace.records).unwrap().count(), 2);
            } else {
                assert_eq!(
                    refused(result.unwrap_err()).limit,
                    QuotaLimit::ReclaimBudgetBytes
                );
                assert_eq!(workspace.used_bytes(), 6);
                assert!(!workspace.records.exists());
            }
            for name in ["first", "third"] {
                assert_eq!(
                    channel_pool(&workspace, name).stat("f").unwrap().is_some(),
                    size == 5
                );
            }
        }
    }

    #[test]
    fn the_whole_prefix_moves_before_cleanup_can_reopen_a_victim() {
        let root = tempfile::tempdir().unwrap();
        let workspace = Workspace::boot(root.path(), &reclaim_limits(), writer_lock()).unwrap();
        fill_budget(&workspace);
        let during = Arc::clone(&workspace);
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        REMOVE_RETIRED.set(Some(Box::new(move |path| {
            let opened = channel_pool(&during, "second");
            send.send(opened).unwrap();
            fs::remove_dir_all(path)
        })));
        put(&pool(&workspace), "new", b"123");
        let reopened = receive.try_recv().unwrap();
        assert!(reopened.stat("f").unwrap().is_none());
        assert!(
            channel_pool(&workspace, "first")
                .stat("f")
                .unwrap()
                .is_none()
        );
        assert!(
            channel_pool(&workspace, "third")
                .stat("f")
                .unwrap()
                .is_some()
        );
        assert_eq!(workspace.used_bytes(), 6);
        assert_eq!(fs::read_dir(&workspace.records).unwrap().count(), 2);
    }

    #[test]
    fn an_unreachable_disk_floor_preserves_idle_work_for_staging_queues_and_first_spools() {
        let root = tempfile::tempdir().unwrap();
        let mut limits = reclaim_limits();
        limits.fs.min_free_disk_bytes = FLOOR;
        let workspace = Workspace::boot(root.path(), &limits, writer_lock()).unwrap();
        let ledger = &workspace.shared.ledger;
        ledger.fake_free.store(FLOOR + BLOCK, Ordering::Release);
        let victim = channel_pool(&workspace, "old");
        victim.touch();
        put(&victim, "a", b"abcdef");
        drop(victim);
        let writer = pool(&workspace);
        let mut call = WorkspaceSession::begin(
            Arc::clone(&writer),
            "queue".parse().unwrap(),
            StorageAccess::ReadWrite,
        );
        let source = tempfile::tempfile().unwrap();
        source.set_len(1).unwrap();
        let identity = channel_identity("new");
        for free in [FLOOR - 128 * MIB, FLOOR + BLOCK - 7] {
            ledger.fake_free.store(free, Ordering::Release);
            let mut staged = writer.stage("x", StageFrom::Empty).unwrap();
            assert_eq!(
                refused(staged.write_at(0, b"x").unwrap_err()).limit,
                QuotaLimit::FreeDisk
            );
            let queued = call.queue(&[
                Op::CreateDirectory("dir"),
                Op::Write {
                    path: "dir/x",
                    bytes: b"x",
                    expect: Expect::Any,
                },
            ]);
            assert!(matches!(
                queued,
                Err(QueueError::Entry(WorkspaceError {
                    failure: Failure::QuotaExceeded(QuotaRefusal {
                        limit: QuotaLimit::FreeDisk,
                        ..
                    }),
                    ..
                }))
            ));
            assert_eq!(
                refused(
                    workspace
                        .spool(&identity, "output", &source, 1)
                        .unwrap_err()
                )
                .limit,
                QuotaLimit::FreeDisk
            );
            assert!(!workspace.pools.lock().contains_key(&identity));
            assert_eq!(workspace.used_bytes(), 6);
            assert!(!workspace.records.exists());
        }
        ledger.fake_free.store(FLOOR + BLOCK, Ordering::Release);
        workspace.spool(&identity, "output", &source, 1).unwrap();
        assert_eq!(workspace.used_bytes(), 1);
    }

    #[derive(Clone, Copy, Debug)]
    enum Admission {
        Stage,
        Queue,
        FirstSpool,
    }

    impl Admission {
        fn write(self, workspace: &Arc<Workspace>) -> Result<(), WorkspaceError> {
            match self {
                Self::Stage => {
                    let mut staged = pool(workspace).stage("x", StageFrom::Empty)?;
                    staged.write_at(0, b"x")?;
                    staged.publish()
                }
                Self::Queue => {
                    let mut call = WorkspaceSession::begin(
                        pool(workspace),
                        "queue".parse().unwrap(),
                        StorageAccess::ReadWrite,
                    );
                    match call.queue(&[Op::Write {
                        path: "x",
                        bytes: b"x",
                        expect: Expect::Any,
                    }]) {
                        Ok(()) => {
                            call.finish(true).unwrap();
                            Ok(())
                        }
                        Err(QueueError::Entry(error)) => Err(error),
                        Err(error) => panic!("unexpected queue refusal: {error:?}"),
                    }
                }
                Self::FirstSpool => {
                    let source = tempfile::tempfile().unwrap();
                    source.set_len(1).unwrap();
                    workspace
                        .spool(&channel_identity("new"), "output", &source, 1)
                        .map(drop)
                }
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Backing {
        Allocated,
        Sparse,
        Linked,
    }

    fn check_disk_reclaim(admission: Admission, backing: Backing) {
        use std::io::Read as _;
        const LARGE: u64 = 64 * MIB;
        let root = tempfile::tempdir().unwrap();
        let mut limits = reclaim_limits();
        limits.fs.min_free_disk_bytes = FLOOR;
        limits.fs.reclaim_budget_bytes = Some(match backing {
            Backing::Allocated => LARGE + 2,
            Backing::Sparse | Backing::Linked => LARGE,
        });
        let boot = || Workspace::boot(root.path(), &limits, writer_lock()).unwrap();
        let large_path = {
            let workspace = boot();
            let large = channel_pool(&workspace, "large");
            large.touch();
            let path = host(&large, "data");
            let mut file = File::create(&path).unwrap();
            match backing {
                Backing::Allocated | Backing::Linked => {
                    io::copy(&mut io::repeat(1).take(LARGE), &mut file).unwrap();
                    file.sync_all().unwrap();
                    if let Backing::Linked = backing {
                        fs::hard_link(&path, root.path().join("outside")).unwrap();
                    } else {
                        for (name, time) in [
                            ("old", UNIX_EPOCH),
                            ("recent", SystemTime::now() + Duration::from_secs(60)),
                        ] {
                            let other = channel_pool(&workspace, name);
                            put(&other, "f", b"x");
                            File::create(other.dir.join("last-used"))
                                .unwrap()
                                .set_modified(time)
                                .unwrap();
                        }
                    }
                }
                Backing::Sparse => file.set_len(LARGE).unwrap(),
            }
            path
        };
        let workspace = boot();
        let ledger = &workspace.shared.ledger;
        ledger.fake_free.store(FLOOR - 32 * MIB, Ordering::Release);
        if let Backing::Allocated = backing {
            let shared = Arc::clone(&workspace.shared);
            REMOVE_RETIRED.set(Some(Box::new(move |path| {
                fs::remove_dir_all(path)?;
                shared.ledger.fake_free.fetch_add(1, Ordering::Release);
                REMOVE_RETIRED.set(Some(Box::new(move |path| {
                    fs::remove_dir_all(path)?;
                    shared.ledger.fake_free.fetch_add(LARGE, Ordering::Release);
                    Ok(())
                })));
                Ok(())
            })));
        }
        let result = admission.write(&workspace);
        match backing {
            Backing::Allocated => {
                result.unwrap();
                assert!(!large_path.exists());
                assert!(channel_pool(&workspace, "old").stat("f").unwrap().is_none());
                assert!(
                    channel_pool(&workspace, "recent")
                        .stat("f")
                        .unwrap()
                        .is_some()
                );
                assert_eq!(fs::read_dir(&workspace.records).unwrap().count(), 2);
                assert_eq!(workspace.used_bytes(), 2);
            }
            Backing::Sparse | Backing::Linked => {
                assert_eq!(refused(result.unwrap_err()).limit, QuotaLimit::FreeDisk);
                assert_eq!(fs::metadata(&large_path).unwrap().len(), LARGE);
                assert_eq!(workspace.used_bytes(), LARGE);
                assert!(!workspace.records.exists());
            }
        }
    }

    #[test]
    fn retirement_stops_at_the_first_prefix_that_meets_both_limits() {
        for admission in [Admission::Stage, Admission::Queue, Admission::FirstSpool] {
            check_disk_reclaim(admission, Backing::Allocated);
        }
    }

    #[test]
    fn sparse_files_and_hard_links_cannot_fund_the_disk_floor() {
        for admission in [Admission::Stage, Admission::Queue, Admission::FirstSpool] {
            for backing in [Backing::Sparse, Backing::Linked] {
                check_disk_reclaim(admission, backing);
            }
        }
    }

    fn reclaim(workspace: &Arc<Workspace>, trigger: Trigger) {
        let victim = channel_pool(workspace, "old");
        victim.touch();
        put(&victim, "a", b"old");
        put(&victim, "b", b"old");
        drop(victim);
        match trigger {
            Trigger::Pressure => {
                let writer = pool(workspace);
                let mut file = writer.stage("new", StageFrom::Empty).unwrap();
                let refusal = refused(file.write_at(0, b"four").unwrap_err());
                assert_eq!(refusal.limit, QuotaLimit::ReclaimBudgetBytes);
            }
            Trigger::Sweep => {
                let mut policies = RetentionPolicies::new();
                policies.workspace.insert(
                    PoolIsolation::Shared,
                    StorageRetention::IdleTtl(Duration::ZERO),
                );
                let result = workspace.sweep(&policies, SystemTime::now() + Duration::from_secs(1));
                assert_eq!((result.deleted, result.errors), (0, 1));
            }
        }
    }

    fn check_record(workspace: &Arc<Workspace>, since: SystemTime) {
        let pool = channel_pool(workspace, "old");
        let mut records = fs::read_dir(&workspace.records).unwrap();
        let record = records.next().unwrap().unwrap();
        assert!(records.next().is_none());
        let name = record.file_name().into_string().unwrap();
        let mut fields = name.split('.');
        assert_eq!(
            fields.next().unwrap(),
            crate::namespace_token(&pool.identity.scope_values())
        );
        let when = fields.next().unwrap().parse::<u128>().unwrap();
        let nanos = |time: SystemTime| time.duration_since(UNIX_EPOCH).unwrap().as_nanos();
        assert!((nanos(since)..=nanos(SystemTime::now())).contains(&when));
        let generation = fields.next().unwrap();
        assert_eq!(
            crate::key::hex(&fs::read(record.path()).unwrap()),
            generation
        );
        assert_ne!(pool.generation, generation);
        let told = workspace.retired.lock();
        let told = told.get(&pool.identity.token()).unwrap();
        assert_eq!(told.generation, generation);
        assert_eq!(nanos(told.at), when);
    }

    #[test]
    fn restart_finishes_an_interrupted_retirement_once_for_either_trigger() {
        const ROOT: &str = "DEKOPON_TEST_RETIRE_ROOT";
        if let Some(root) = std::env::var_os(ROOT) {
            let workspace =
                Workspace::boot(Path::new(&root), &reclaim_limits(), writer_lock()).unwrap();
            let trigger = if std::env::var_os("DEKOPON_TEST_SWEEP").is_some() {
                Trigger::Sweep
            } else {
                Trigger::Pressure
            };
            RETIRED.set(Some(|_| std::process::exit(86)));
            reclaim(&workspace, trigger);
            panic!("retirement did not run");
        }
        for trigger in [Trigger::Pressure, Trigger::Sweep] {
            let root = tempfile::tempdir().unwrap();
            let since = SystemTime::now();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child.args(["--exact", "workspace::tests::restart_finishes_an_interrupted_retirement_once_for_either_trigger"])
                .env(ROOT, root.path());
            if matches!(trigger, Trigger::Sweep) {
                child.env("DEKOPON_TEST_SWEEP", "1");
            }
            let child = child.output().unwrap();
            assert_eq!(child.status.code(), Some(86), "{child:?}");
            let trash = root.path().join("trash");
            assert_eq!(fs::read_dir(&trash).unwrap().count(), 1);
            REMOVE_RETIRED.set(Some(Box::new(|path| fs::remove_dir(path))));
            assert!(matches!(
                Workspace::boot(root.path(), &reclaim_limits(), writer_lock()),
                Err(StorageHostError::RootIo { path, source })
                    if path.parent() == Some(&trash) && source.kind() == io::ErrorKind::DirectoryNotEmpty
            ));
            use tracing_subscriber::prelude::*;
            let capture = dekopon_test_support::CaptureLayer::new();
            let _subscriber = tracing::subscriber::set_default(
                tracing_subscriber::registry().with(capture.clone()),
            );
            for _ in 0..2 {
                let workspace =
                    Workspace::boot(root.path(), &reclaim_limits(), writer_lock()).unwrap();
                assert_eq!(workspace.used_bytes(), 0);
                assert_eq!(fs::read_dir(&workspace.trash).unwrap().count(), 0);
                assert!(channel_pool(&workspace, "old").stat("a").unwrap().is_none());
                check_record(&workspace, since);
            }
            let events =
                capture.events_where("dekopon_storage_host", &[("message", "storage.fs.retired")]);
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].field("storage.fs.retired_bytes"), Some("6"));
            assert_eq!(events[0].field("storage.fs.freed_bytes"), Some("6"));
            assert_eq!(events[0].field("storage.fs.remaining_bytes"), Some("0"));
        }
    }

    #[test]
    fn partial_cleanup_keeps_remaining_bytes_charged_and_never_removes_the_next_generation() {
        use tracing_subscriber::prelude::*;
        for trigger in [Trigger::Pressure, Trigger::Sweep] {
            let root = tempfile::tempdir().unwrap();
            let since = SystemTime::now();
            let boot = || Workspace::boot(root.path(), &reclaim_limits(), writer_lock()).unwrap();
            let workspace = boot();
            let capture = dekopon_test_support::CaptureLayer::new();
            let _subscriber = tracing::subscriber::set_default(
                tracing_subscriber::registry().with(capture.clone()),
            );
            REMOVE_RETIRED.set(Some(Box::new(|path| {
                let tree = path.join("tree");
                let entry = fs::read_dir(tree)?.next().unwrap()?;
                fs::remove_file(entry.path())?;
                fs::remove_dir(path)
            })));
            reclaim(&workspace, trigger);
            let events =
                capture.events_where("dekopon_storage_host", &[("message", "storage.fs.retired")]);
            assert_eq!(events.len(), 1);
            for (name, value) in [
                ("storage.fs.retired_bytes", "6"),
                ("storage.fs.freed_bytes", "3"),
                ("storage.fs.remaining_bytes", "3"),
                ("storage.fs.removed", "false"),
            ] {
                assert_eq!(events[0].field(name), Some(value));
            }
            check_record(&workspace, since);
            assert_eq!(workspace.used_bytes(), 3);
            let next = channel_pool(&workspace, "old");
            assert_eq!(next.usage().files, 0);
            put(&next, "a", b"new");
            assert_eq!(workspace.used_bytes(), 6);
            drop((next, workspace));
            for _ in 0..2 {
                let workspace = boot();
                assert_eq!(workspace.used_bytes(), 3);
                assert_eq!(fs::read_dir(&workspace.trash).unwrap().count(), 0);
                assert_eq!(
                    channel_pool(&workspace, "old")
                        .open("a")
                        .unwrap()
                        .read_at(0, 3)
                        .unwrap(),
                    b"new"
                );
                check_record(&workspace, since);
            }
        }
    }

    pub(super) fn channel_pool(workspace: &Arc<Workspace>, channel: &str) -> Arc<Pool> {
        workspace.pool(&channel_identity(channel)).unwrap()
    }

    fn channel_identity(channel: &str) -> PoolIdentity {
        PoolIdentity::new(
            "ergo",
            ConversationLevel::Channel,
            PoolIsolation::Shared,
            &AttestedConversation {
                transport_kind: "local".to_owned(),
                transport: "local".to_owned(),
                channel: channel.to_owned(),
                thread: None,
            },
        )
    }

    pub(super) fn put(pool: &Arc<Pool>, raw: &str, bytes: &[u8]) {
        let mut staged = pool.stage(raw, StageFrom::Empty).unwrap();
        staged.write_at(0, bytes).unwrap();
        staged.publish().unwrap();
    }

    fn host(pool: &Pool, raw: &str) -> PathBuf {
        pool.host_path(&WsPath::parse(raw).unwrap())
    }

    fn carry_through_gap(workspace: &Arc<Workspace>, gap: impl FnMut() + 'static) -> Carried {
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
        let workspace =
            Workspace::boot(dir.path(), &StorageLimits::default(), writer_lock()).unwrap();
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
        let workspace =
            Workspace::boot(dir.path(), &StorageLimits::default(), writer_lock()).unwrap();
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
