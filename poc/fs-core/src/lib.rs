//! Proof of concept for `dekopon:storage/workspace`: a durable, path-addressed file tree per
//! conversation pool, with lock-free reads, staged writes published by atomic rename at a
//! successful invocation's finish, and a quota that refuses writes and keeps serving.
//!
//! Layout under the broker's root:
//!
//! ```text
//! pools/<pool identity key path>/tree/<encoded path>   committed files and directories
//! pools/<pool identity key path>/stage/<n>             private temp files of staged writes
//! ```

#![forbid(unsafe_code)]

pub mod identity;
pub mod lock;
pub mod path;
pub mod quota;
pub mod sim;

use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant, UNIX_EPOCH},
};

use parking_lot::Mutex;

use identity::PoolIdentity;
use lock::{LockSnapshot, LockStats, PathLocks};
use path::{WsPath, decode_component};
use quota::{BrokerLedger, ConfigError, FreeSpace, FsConfig, PoolLedger, QuotaRefusal, Usage};

/// One read returns at most this much, like the existing storage interfaces' chunk bound.
pub const MAX_READ_BYTES: u32 = 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkspaceError {
    NotFound,
    AlreadyExists,
    InvalidPath,
    NotADirectory,
    IsADirectory,
    NotEmpty,
    QuotaExceeded(QuotaRefusal),
    Io { kind: io::ErrorKind },
}

impl From<io::Error> for WorkspaceError {
    fn from(error: io::Error) -> Self {
        match error.kind() {
            io::ErrorKind::NotFound => Self::NotFound,
            io::ErrorKind::AlreadyExists => Self::AlreadyExists,
            io::ErrorKind::NotADirectory => Self::NotADirectory,
            io::ErrorKind::IsADirectory => Self::IsADirectory,
            io::ErrorKind::DirectoryNotEmpty => Self::NotEmpty,
            io::ErrorKind::InvalidInput => Self::InvalidPath,
            kind => Self::Io { kind },
        }
    }
}

impl From<QuotaRefusal> for WorkspaceError {
    fn from(refusal: QuotaRefusal) -> Self {
        Self::QuotaExceeded(refusal)
    }
}

#[derive(Debug)]
pub enum BootError {
    Config(ConfigError),
    Io(io::Error),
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
pub struct Entry {
    pub name: String,
    pub stat: EntryStat,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Listing {
    pub entries: Vec<Entry>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageStart {
    Empty,
    Current,
}

/// How a commit flushes before its rename. `Full` is `File::sync_data`, which is `F_FULLFSYNC`
/// on macOS and `fdatasync` on Linux; `Fsync` is plain `fsync(2)`, which on macOS does not reach
/// the drive's cache.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublishSync {
    Full,
    Fsync,
    None,
}

impl PublishSync {
    const fn code(self) -> u8 {
        match self {
            Self::Full => 0,
            Self::Fsync => 1,
            Self::None => 2,
        }
    }

    const fn from_code(code: u8) -> Self {
        match code {
            1 => Self::Fsync,
            2 => Self::None,
            _ => Self::Full,
        }
    }
}

#[derive(Debug)]
struct BrokerShared {
    ledger: BrokerLedger,
    lock_stats: LockStats,
    stage_seq: AtomicU64,
    publish_seq: AtomicU64,
    publish_sync: AtomicU8,
}

#[derive(Debug)]
pub struct Broker {
    root: PathBuf,
    config: FsConfig,
    shared: Arc<BrokerShared>,
    pools: Mutex<HashMap<PoolIdentity, Arc<Pool>>>,
}

#[derive(Clone, Debug)]
pub struct BootReport {
    pub pools: Vec<PoolIdentity>,
    pub bytes: u64,
    pub entries: u64,
    pub stale_stage_files: u64,
    pub elapsed: Duration,
}

impl Broker {
    /// Validates the quota config, then recounts every pool's usage from its tree. Stale stage
    /// files (a crash mid-write) are deleted: they were never committed.
    pub fn boot(
        root: &Path,
        config: FsConfig,
        disk: FreeSpace,
    ) -> Result<(Self, BootReport), BootError> {
        config.validate().map_err(BootError::Config)?;
        let started = Instant::now();
        let pools_root = root.join("pools");
        fs::create_dir_all(&pools_root).map_err(BootError::Io)?;
        let mut found = Vec::new();
        discover(&pools_root, &mut Vec::new(), &mut found).map_err(BootError::Io)?;
        let shared = Arc::new(BrokerShared {
            ledger: BrokerLedger {
                used: AtomicU64::new(0),
                max_total_bytes: config.max_total_bytes,
                min_free_disk_bytes: config.min_free_disk_bytes,
                disk,
                cas_retries: AtomicU64::new(0),
            },
            lock_stats: LockStats::default(),
            stage_seq: AtomicU64::new(0),
            publish_seq: AtomicU64::new(0),
            publish_sync: AtomicU8::new(PublishSync::Full.code()),
        });
        let mut report = BootReport {
            pools: Vec::new(),
            bytes: 0,
            entries: 0,
            stale_stage_files: 0,
            elapsed: Duration::ZERO,
        };
        let mut pools = HashMap::new();
        for (identity, dir) in found {
            let stage = dir.join("stage");
            fs::create_dir_all(&stage).map_err(BootError::Io)?;
            for stale in fs::read_dir(&stage).map_err(BootError::Io)? {
                fs::remove_file(stale.map_err(BootError::Io)?.path()).map_err(BootError::Io)?;
                report.stale_stage_files += 1;
            }
            let tree = dir.join("tree");
            fs::create_dir_all(&tree).map_err(BootError::Io)?;
            let (bytes, entries) = recount(&tree).map_err(BootError::Io)?;
            report.bytes += bytes;
            report.entries += entries;
            report.pools.push(identity.clone());
            let pool = Pool::new(&config, &shared, identity.clone(), dir, bytes, entries);
            pools.insert(identity, Arc::new(pool));
        }
        shared.ledger.used.store(report.bytes, Ordering::Release);
        report.elapsed = started.elapsed();
        let broker = Self {
            root: root.to_owned(),
            config,
            shared,
            pools: Mutex::new(pools),
        };
        Ok((broker, report))
    }

    pub fn pool(&self, identity: &PoolIdentity) -> Result<Arc<Pool>, WorkspaceError> {
        let mut pools = self.pools.lock();
        if let Some(pool) = pools.get(identity) {
            return Ok(Arc::clone(pool));
        }
        let dir = self.root.join("pools").join(identity.key_path());
        fs::create_dir_all(dir.join("tree"))?;
        fs::create_dir_all(dir.join("stage"))?;
        let pool = Arc::new(Pool::new(
            &self.config,
            &self.shared,
            identity.clone(),
            dir,
            0,
            0,
        ));
        pools.insert(identity.clone(), Arc::clone(&pool));
        Ok(pool)
    }

    pub fn set_publish_sync(&self, sync: PublishSync) {
        self.shared
            .publish_sync
            .store(sync.code(), Ordering::Release);
    }

    /// Zeroes the max wait and max hold, so a demo section reports its own.
    pub fn reset_lock_maxima(&self) {
        self.shared
            .lock_stats
            .wait_ns_max
            .store(0, Ordering::Release);
        self.shared
            .lock_stats
            .held_ns_max
            .store(0, Ordering::Release);
    }

    pub fn lock_stats(&self) -> LockSnapshot {
        self.shared.lock_stats.snapshot()
    }

    pub fn cas_retries(&self) -> u64 {
        self.shared.ledger.cas_retries.load(Ordering::Acquire)
    }

    pub fn used_bytes(&self) -> u64 {
        self.shared.ledger.used.load(Ordering::Acquire)
    }
}

/// Walks `pools/`; a directory whose depth matches the depth its level and isolation imply is
/// a pool.
fn discover(
    dir: &Path,
    components: &mut Vec<String>,
    found: &mut Vec<(PoolIdentity, PathBuf)>,
) -> io::Result<()> {
    if components.len() >= 3
        && PoolIdentity::depth(&components[1], &components[2]) == Some(components.len())
    {
        if let Some(identity) = PoolIdentity::from_key_path(components) {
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
    let mut bytes = 0;
    let mut entries = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let meta = entry.metadata()?;
        entries += 1;
        if meta.is_dir() {
            let (sub_bytes, sub_entries) = recount(&entry.path())?;
            bytes += sub_bytes;
            entries += sub_entries;
        } else {
            bytes += meta.len();
        }
    }
    Ok((bytes, entries))
}

#[derive(Debug)]
pub struct Pool {
    identity: PoolIdentity,
    tree: PathBuf,
    stage: PathBuf,
    ledger: PoolLedger,
    locks: PathLocks,
    shared: Arc<BrokerShared>,
}

impl Pool {
    fn new(
        config: &FsConfig,
        shared: &Arc<BrokerShared>,
        identity: PoolIdentity,
        dir: PathBuf,
        bytes: u64,
        entries: u64,
    ) -> Self {
        let limits = config.limits_for(identity.agent());
        Self {
            identity,
            tree: dir.join("tree"),
            stage: dir.join("stage"),
            ledger: PoolLedger {
                used: AtomicU64::new(bytes),
                files: AtomicU64::new(entries),
                limits,
            },
            locks: PathLocks::default(),
            shared: Arc::clone(shared),
        }
    }

    pub fn identity(&self) -> &PoolIdentity {
        &self.identity
    }

    fn host_path(&self, path: &WsPath) -> PathBuf {
        self.tree.join(path.encoded())
    }

    /// Opens a committed file for reading. Takes no lock: the handle pins the file it opened, so
    /// a later commit, rename or remove of the path never changes what it reads.
    pub fn open(&self, raw: &str) -> Result<Reader, WorkspaceError> {
        let path = WsPath::parse(raw)?;
        let file = File::open(self.host_path(&path))?;
        if file.metadata()?.is_dir() {
            return Err(WorkspaceError::IsADirectory);
        }
        Ok(Reader { file })
    }

    pub fn stat(&self, raw: &str) -> Result<Option<EntryStat>, WorkspaceError> {
        let path = WsPath::parse(raw)?;
        match fs::symlink_metadata(self.host_path(&path)) {
            Ok(meta) => Ok(Some(entry_stat(&meta))),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Names in byte order, after `cursor` (the last name of the previous page).
    pub fn list(
        &self,
        raw: &str,
        cursor: Option<&str>,
        max_entries: u32,
    ) -> Result<Listing, WorkspaceError> {
        let path = WsPath::parse(raw)?;
        let dir = self.host_path(&path);
        let mut names = fs::read_dir(&dir)?
            .filter_map(Result::ok)
            .filter_map(|entry| {
                let host = entry.file_name().to_str()?.to_owned();
                Some((decode_component(&host)?, host))
            })
            .filter(|(name, _)| cursor.is_none_or(|after| name.as_str() > after))
            .collect::<Vec<_>>();
        names.sort_unstable();
        let max = usize::try_from(max_entries).unwrap_or(usize::MAX);
        let more = names.len() > max;
        names.truncate(max);
        let entries = names
            .into_iter()
            .filter_map(|(name, host)| {
                let meta = fs::symlink_metadata(dir.join(host)).ok()?;
                Some(Entry {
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

    /// Starts a staged write. The bytes go to a private file in `stage/`; nothing at `path`
    /// changes until the write is committed and its invocation finishes successfully.
    pub fn stage(
        self: &Arc<Self>,
        raw: &str,
        start: StageStart,
    ) -> Result<StagedFile, WorkspaceError> {
        let path = WsPath::parse(raw)?;
        if path.is_root() {
            return Err(WorkspaceError::IsADirectory);
        }
        let dest = self.host_path(&path);
        match dest.parent().map(fs::metadata) {
            Some(Ok(meta)) if meta.is_dir() => {}
            Some(Ok(_)) => return Err(WorkspaceError::NotADirectory),
            Some(Err(error)) => return Err(error.into()),
            None => return Err(WorkspaceError::InvalidPath),
        }
        self.shared.ledger.reserve_entry(&self.ledger, &path)?;
        let seq = self.shared.stage_seq.fetch_add(1, Ordering::AcqRel);
        let temp = self.stage.join(seq.to_string());
        let opened = (|| -> Result<(File, u64), WorkspaceError> {
            let current = match start {
                StageStart::Empty => false,
                StageStart::Current => match fs::symlink_metadata(&dest) {
                    Ok(meta) if meta.is_dir() => return Err(WorkspaceError::IsADirectory),
                    Ok(_) => true,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => false,
                    Err(error) => return Err(error.into()),
                },
            };
            if current {
                // A clone on APFS (fclonefileat), copy_file_range on Linux.
                let len = fs::copy(&dest, &temp)?;
                let file = OpenOptions::new().read(true).write(true).open(&temp)?;
                return Ok((file, len));
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&temp)?;
            Ok((file, 0))
        })();
        let (file, len) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                let _ = fs::remove_file(&temp);
                BrokerLedger::release_entry(&self.ledger);
                return Err(error);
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
        staging.grow_to(len)?;
        Ok(StagedFile { staging })
    }

    pub fn make_directory(&self, raw: &str) -> Result<(), WorkspaceError> {
        let path = WsPath::parse(raw)?;
        if path.is_root() {
            return Err(WorkspaceError::AlreadyExists);
        }
        let _guard = self.locks.lock(&[&path], &self.shared.lock_stats);
        self.shared.ledger.reserve_entry(&self.ledger, &path)?;
        fs::create_dir(self.host_path(&path)).map_err(|error| {
            BrokerLedger::release_entry(&self.ledger);
            WorkspaceError::from(error)
        })
    }

    /// Removes a file or an empty directory.
    pub fn remove(&self, raw: &str) -> Result<(), WorkspaceError> {
        let path = WsPath::parse(raw)?;
        if path.is_root() {
            return Err(WorkspaceError::InvalidPath);
        }
        let host = self.host_path(&path);
        let _guard = self.locks.lock(&[&path], &self.shared.lock_stats);
        let meta = fs::symlink_metadata(&host)?;
        if meta.is_dir() {
            fs::remove_dir(&host)?;
        } else {
            fs::remove_file(&host)?;
            self.shared.ledger.release_bytes(&self.ledger, meta.len());
        }
        BrokerLedger::release_entry(&self.ledger);
        Ok(())
    }

    /// Atomic. Replaces a file at `to`; last rename wins.
    pub fn rename(&self, from_raw: &str, to_raw: &str) -> Result<(), WorkspaceError> {
        let from = WsPath::parse(from_raw)?;
        let to = WsPath::parse(to_raw)?;
        if from.is_root() || to.is_root() {
            return Err(WorkspaceError::InvalidPath);
        }
        if from == to {
            return Ok(());
        }
        if to.starts_with(&from) {
            return Err(WorkspaceError::InvalidPath);
        }
        let _guard = self.locks.lock(&[&from, &to], &self.shared.lock_stats);
        let source = fs::symlink_metadata(self.host_path(&from))?;
        let replaced = match fs::symlink_metadata(self.host_path(&to)) {
            Ok(meta) if meta.is_dir() && !source.is_dir() => {
                return Err(WorkspaceError::IsADirectory);
            }
            Ok(meta) if !meta.is_dir() && source.is_dir() => {
                return Err(WorkspaceError::NotADirectory);
            }
            Ok(meta) => Some(meta),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        fs::rename(self.host_path(&from), self.host_path(&to))?;
        if let Some(meta) = replaced {
            if !meta.is_dir() {
                self.shared.ledger.release_bytes(&self.ledger, meta.len());
            }
            BrokerLedger::release_entry(&self.ledger);
        }
        Ok(())
    }

    pub fn usage(&self) -> Usage {
        self.shared.ledger.usage(&self.ledger)
    }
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

#[derive(Debug)]
pub struct Reader {
    file: File,
}

impl Reader {
    pub fn read_at(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, WorkspaceError> {
        let want = usize::try_from(max_bytes.min(MAX_READ_BYTES)).unwrap_or(0);
        let mut buffer = vec![0; want];
        let mut filled = 0;
        while filled < want {
            let read = self
                .file
                .read_at(&mut buffer[filled..], offset + filled as u64)?;
            if read == 0 {
                break;
            }
            filled += read;
        }
        buffer.truncate(filled);
        Ok(buffer)
    }

    pub fn size(&self) -> Result<u64, WorkspaceError> {
        Ok(self.file.metadata()?.len())
    }
}

/// The private temp file behind a staged write. Dropping it unpublished deletes the temp file
/// and returns its reservation, which is how discard, a failed invocation and an abandoned
/// handle all end.
#[derive(Debug)]
struct Staging {
    pool: Arc<Pool>,
    path: WsPath,
    file: File,
    temp: PathBuf,
    reserved: u64,
    published: bool,
}

impl Staging {
    fn grow_to(&mut self, end: u64) -> Result<(), WorkspaceError> {
        if end <= self.reserved {
            return Ok(());
        }
        let limits = self.pool.ledger.limits;
        if end > limits.max_file_bytes {
            return Err(WorkspaceError::QuotaExceeded(QuotaRefusal {
                limit: quota::Limit::FileBytes,
                path: self.path.to_string(),
                used: self.reserved,
                cap: limits.max_file_bytes,
                requested: end - self.reserved,
            }));
        }
        self.pool.shared.ledger.reserve_bytes(
            &self.pool.ledger,
            &self.path,
            end - self.reserved,
        )?;
        self.reserved = end;
        Ok(())
    }

    /// Flush, then a rename under the per-path lock. The lock covers the old file's size lookup,
    /// the rename and the ledger update, so two commits to one path can't both credit the same
    /// replaced bytes.
    fn publish(mut self) -> Result<u64, WorkspaceError> {
        let pool = Arc::clone(&self.pool);
        match PublishSync::from_code(pool.shared.publish_sync.load(Ordering::Acquire)) {
            PublishSync::Full => self.file.sync_data()?,
            PublishSync::Fsync => rustix::fs::fsync(&self.file).map_err(io::Error::from)?,
            PublishSync::None => {}
        }
        let dest = pool.host_path(&self.path);
        let _guard = pool.locks.lock(&[&self.path], &pool.shared.lock_stats);
        let replaced = match fs::symlink_metadata(&dest) {
            Ok(meta) if meta.is_dir() => return Err(WorkspaceError::IsADirectory),
            Ok(meta) => Some(meta.len()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        fs::rename(&self.temp, &dest)?;
        self.published = true;
        if let Some(bytes) = replaced {
            pool.shared.ledger.release_bytes(&pool.ledger, bytes);
            BrokerLedger::release_entry(&pool.ledger);
        }
        Ok(pool.shared.publish_seq.fetch_add(1, Ordering::AcqRel))
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        if self.published {
            return;
        }
        let _ = fs::remove_file(&self.temp);
        self.pool
            .shared
            .ledger
            .release_bytes(&self.pool.ledger, self.reserved);
        BrokerLedger::release_entry(&self.pool.ledger);
    }
}

#[derive(Debug)]
pub struct StagedFile {
    staging: Staging,
}

impl StagedFile {
    /// Quota is reserved per byte as the file grows; no lock is taken.
    pub fn write_at(&mut self, offset: u64, bytes: &[u8]) -> Result<(), WorkspaceError> {
        let end = offset
            .checked_add(bytes.len() as u64)
            .ok_or(WorkspaceError::InvalidPath)?;
        self.staging.grow_to(end)?;
        self.staging.file.write_all_at(bytes, offset)?;
        Ok(())
    }

    /// Marks the bytes for publication when the invocation finishes successfully.
    pub fn commit(self, invocation: &mut Invocation) {
        invocation.committed.push(self.staging);
    }

    /// Drops the staged bytes. The file at the path is untouched.
    pub fn discard(self) {}
}

/// The per-invocation half: what `broker-host` `storage.finish(commit)` does at the end of
/// every invocation.
#[derive(Debug, Default)]
pub struct Invocation {
    committed: Vec<Staging>,
}

#[derive(Debug)]
pub struct Finished {
    pub published: Vec<(String, u64)>,
    pub failed: Vec<(String, WorkspaceError)>,
}

impl Invocation {
    pub fn new() -> Self {
        Self::default()
    }

    /// On success, publishes each committed write in commit order; on failure, drops them all.
    pub fn finish(self, succeeded: bool) -> Finished {
        let mut finished = Finished {
            published: Vec::new(),
            failed: Vec::new(),
        };
        if !succeeded {
            return finished;
        }
        for staging in self.committed {
            let path = staging.path.to_string();
            match staging.publish() {
                Ok(seq) => finished.published.push((path, seq)),
                Err(error) => finished.failed.push((path, error)),
            }
        }
        finished
    }
}
