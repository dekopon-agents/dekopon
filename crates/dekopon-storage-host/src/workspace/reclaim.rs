use std::io::Read as _;

use super::*;

const GENERATION_BYTES: usize = 16;
pub const GENERATION_CHARS: usize = GENERATION_BYTES * 2;

#[derive(Clone, Copy)]
enum Reason<'a> {
    Budget,
    Idle(&'a RetentionPolicies, SystemTime),
}

impl Reason<'_> {
    fn label(self) -> &'static str {
        match self {
            Self::Budget => "budget",
            Self::Idle(..) => "idle-ttl",
        }
    }

    fn eligible(self, pool: &PoolState, used: SystemTime) -> bool {
        match self {
            Self::Budget => pool.ledger.used() != 0,
            Self::Idle(policies, now) => {
                matches!(policies.workspace.get(pool.identity.isolation()),
                    Some(StorageRetention::IdleTtl(ttl)) if now.duration_since(used).is_ok_and(|age| age >= *ttl))
            }
        }
    }
}

enum Retirement {
    InUse,
    Removed,
}

struct Candidate {
    pool: Arc<PoolState>,
    used: SystemTime,
    bytes: u64,
}

fn recoverable(meta: &fs::Metadata) -> u64 {
    if meta.is_file() && meta.nlink() == 1 {
        meta.len().min(meta.blocks().saturating_mul(512))
    } else {
        0
    }
}

impl PoolState {
    fn last_used(&self) -> Option<SystemTime> {
        match fs::metadata(self.dir.join("last-used")).and_then(|m| m.modified()) {
            Ok(used) => Some(used),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => {
                crate::trace_io_failure(&error);
                None
            }
        }
    }
}

impl Workspace {
    fn candidates(&self, reason: Reason<'_>) -> (u64, Vec<Candidate>) {
        self.activity.lock().retain_mut(Activity::live);
        let (examined, idle) = {
            let pools = self.pools.lock();
            (
                pools.len() as u64,
                pools
                    .values()
                    .filter(|pool| Arc::strong_count(pool) == 1)
                    .cloned()
                    .collect::<Vec<_>>(),
            )
        };
        let candidates = idle
            .into_iter()
            .filter_map(|pool| {
                let used = pool.last_used()?;
                reason.eligible(&pool, used).then_some(Candidate {
                    bytes: pool.ledger.used(),
                    pool,
                    used,
                })
            })
            .collect();
        (examined, candidates)
    }

    pub(super) fn admit(
        &self,
        allocation: u64,
        reserve: impl Fn() -> Result<(), QuotaRefusal>,
    ) -> Result<(), QuotaRefusal> {
        let Err(refusal) = reserve() else {
            return Ok(());
        };
        if self.config.reclaim_budget().is_none() || refusal.limit != QuotaLimit::TotalBytes {
            return Err(refusal);
        }
        let Ok(_guard) = self.reclaiming.lock([()], None) else {
            tracing::info!(event = "storage_fs_reclaim_busy", "storage.fs.reclaim.busy");
            return reserve();
        };
        let started = std::time::Instant::now();
        loop {
            let Err(refusal) = reserve() else {
                return Ok(());
            };
            if refusal.limit != QuotaLimit::TotalBytes || refusal.requested > refusal.cap {
                return Err(refusal);
            }
            let (_, mut idle) = self.candidates(Reason::Budget);
            idle.sort_unstable_by(|a, b| {
                a.used
                    .cmp(&b.used)
                    .then_with(|| a.pool.dir.cmp(&b.pool.dir))
            });
            let prefix = self.reclaim_prefix(&idle, refusal, allocation)?;
            #[cfg(test)]
            if let Some(open) = tests::BEFORE_RETIRE.take() {
                open();
            }
            match self.retire(prefix, Reason::Budget) {
                Ok(Retirement::InUse) if started.elapsed() < self.shared.bounds.lock_timeout => {
                    continue;
                }
                Ok(Retirement::InUse | Retirement::Removed) => {}
                Err(error) => crate::trace_io_failure(&error),
            }
            return reserve();
        }
    }

    fn reclaim_prefix<'a>(
        &self,
        idle: &'a [Candidate],
        refusal: QuotaRefusal,
        allocation: u64,
    ) -> Result<&'a [Candidate], QuotaRefusal> {
        let mut needed = refusal.used.saturating_sub(refusal.cap - refusal.requested);
        let mut disk_bytes = 0_u64;
        let mut disk = self.shared.ledger.check_disk(allocation, disk_bytes);
        for (index, candidate) in idle.iter().enumerate() {
            needed = needed.saturating_sub(candidate.bytes);
            if let Err(short) = disk {
                let (bytes, _) = recount(&candidate.pool.tree, recoverable).map_err(|error| {
                    crate::trace_io_failure(&error);
                    short
                })?;
                disk_bytes = disk_bytes.saturating_add(bytes);
                disk = self.shared.ledger.check_disk(allocation, disk_bytes);
            }
            if needed == 0 && disk.is_ok() {
                return Ok(&idle[..=index]);
            }
        }
        if needed == 0 {
            disk?;
        }
        Err(refusal)
    }

    pub(crate) fn sweep(&self, policies: &RetentionPolicies, now: SystemTime) -> WorkspaceSweep {
        let _guard = loop {
            if let Ok(guard) = self.reclaiming.lock([()], None) {
                break guard;
            }
        };
        let reason = Reason::Idle(policies, now);
        let (examined, idle) = self.candidates(reason);
        let mut summary = WorkspaceSweep {
            examined,
            ..WorkspaceSweep::default()
        };
        for candidate in idle {
            match self.retire(std::slice::from_ref(&candidate), reason) {
                Ok(Retirement::Removed) => summary.deleted += 1,
                Ok(Retirement::InUse) => {}
                Err(error) => {
                    crate::trace_io_failure(&error);
                    summary.errors += 1;
                }
            }
        }
        summary
    }

    fn retire(&self, candidates: &[Candidate], reason: Reason<'_>) -> io::Result<Retirement> {
        let mut moved = Vec::with_capacity(candidates.len());
        let mut result = {
            let mut pools = self.pools.lock();
            // Only the map and this snapshot may hold each pool, and a completed call may have touched it.
            if candidates.iter().any(|candidate| {
                Arc::strong_count(&candidate.pool) != 2
                    || candidate.pool.last_used() != Some(candidate.used)
                    || candidate.pool.ledger.used() != candidate.bytes
            }) {
                return Ok(Retirement::InUse);
            }
            candidates.iter().try_for_each(|candidate| {
                let path = self.move_aside(&candidate.pool)?;
                pools.remove(&candidate.pool.identity);
                moved.push((path, candidate.bytes));
                Ok(())
            })
        };
        for (path, bytes) in moved {
            #[cfg(test)]
            if let Some(interrupt) = tests::RETIRED.take() {
                interrupt(&path);
            }
            if let Err(error) = cleanup(
                &path,
                &self.records,
                Cleanup::Retired {
                    ledger: &self.shared.ledger,
                    bytes,
                    reason,
                },
            ) {
                if result.is_err() {
                    crate::trace_io_failure(&error);
                } else {
                    result = Err(error);
                }
            }
        }
        result.map(|()| Retirement::Removed)
    }

    fn move_aside(&self, pool: &PoolState) -> io::Result<PathBuf> {
        private_dir(&self.trash)?;
        private_dir(&self.records)?;
        let workspace = pool.identity.token();
        let at = SystemTime::now();
        let now = at
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos();
        let path = self.trash.join(format!(
            "{}-{workspace}.{now}.{}",
            pool.ledger.used(),
            pool.generation
        ));
        fs::rename(&pool.dir, &path)?;
        self.retired.lock().insert(
            workspace,
            Retired {
                at,
                generation: pool.generation.clone(),
            },
        );
        Ok(path)
    }
}

#[derive(Clone, Debug)]
pub(super) struct Retired {
    pub(super) at: SystemTime,
    pub(super) generation: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetiredWorkspace {
    pub generation: String,
    pub at: SystemTime,
    pub isolation: PoolIsolation,
    pub empty: bool,
}

impl crate::StorageHost {
    #[must_use]
    pub fn retired_workspaces(&self, pools: &HashSet<PoolIdentity>) -> Vec<RetiredWorkspace> {
        let workspace = &self.inner.workspace;
        let mut found = {
            // `retire` takes the same two locks in this order, so a retirement shows in both or neither.
            let live = workspace.pools.lock();
            let retired = workspace.retired.lock();
            pools
                .iter()
                .filter_map(|id| {
                    let Retired { at, generation } = retired.get(&id.token())?.clone();
                    Some(RetiredWorkspace {
                        generation,
                        at,
                        isolation: id.isolation().clone(),
                        empty: live.get(id).is_none_or(|pool| pool.ledger.files() == 0),
                    })
                })
                .collect::<Vec<_>>()
        };
        found.sort_unstable_by(|a, b| a.isolation.cmp(&b.isolation));
        found
    }
}

// Records are written only by `finish`, as `<workspace token>.<unix nanoseconds>.<generation>`.
fn parse_record(name: &str) -> Option<(&str, Retired)> {
    let mut fields = name.split('.');
    let workspace = fields.next()?;
    let nanos = fields.next()?.parse().ok()?;
    let generation = fields.next()?.to_owned();
    let at = UNIX_EPOCH.checked_add(Duration::from_nanos(nanos))?;
    Some((workspace, Retired { at, generation }))
}

pub(super) fn newest_records(records: &Path) -> io::Result<HashMap<String, Retired>> {
    let mut newest = HashMap::<String, Retired>::new();
    let entries = match fs::read_dir(records) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(newest),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let name = entry?.file_name();
        let Some((workspace, retired)) = name.to_str().and_then(parse_record) else {
            crate::trace_io_failure(&io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid retirement record {name:?}"),
            ));
            continue;
        };
        if newest
            .get(workspace)
            .is_none_or(|known| known.at < retired.at)
        {
            newest.insert(workspace.to_owned(), retired);
        }
    }
    Ok(newest)
}

enum Cleanup<'a> {
    Retired {
        ledger: &'a BrokerLedger,
        bytes: u64,
        reason: Reason<'a>,
    },
    Restart,
}

fn bytes_left(path: &Path) -> Option<u64> {
    match recount(&path.join("tree"), fs::Metadata::len) {
        Ok((bytes, _)) => Some(bytes),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Some(0),
        Err(error) => {
            crate::trace_io_failure(&error);
            None
        }
    }
}

fn cleanup(path: &Path, records: &Path, cleanup: Cleanup<'_>) -> io::Result<()> {
    let (reason, bytes) = match cleanup {
        Cleanup::Retired { bytes, reason, .. } => (reason.label(), Some(bytes)),
        Cleanup::Restart => ("restart", bytes_left(path)),
    };
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or(io::ErrorKind::InvalidData)?;
    let (original, record) = match name.split_once('-') {
        Some((size, record)) => (Some(size.parse::<u64>().map_err(io::Error::other)?), record),
        None => (None, name),
    };
    let result = finish(path, records, record);
    let remaining = if result.is_ok() {
        Some(0)
    } else {
        bytes_left(path)
    };
    let freed = bytes
        .zip(remaining)
        .map(|(total, left)| total.saturating_sub(left));
    let retired = match cleanup {
        Cleanup::Retired { ledger, bytes, .. } => {
            if let Some(freed) = freed {
                ledger.freed(freed);
            }
            Some(bytes)
        }
        Cleanup::Restart => original,
    };
    tracing::info!(
        event = "storage_fs_retired",
        reason,
        storage.fs.retired_bytes = retired,
        storage.fs.removed = result.is_ok(),
        storage.fs.generation = path.extension().and_then(|generation| generation.to_str()),
        storage.fs.freed_bytes = freed,
        storage.fs.remaining_bytes = remaining,
        "storage.fs.retired"
    );
    result
}

pub(super) fn generation(dir: &Path) -> Result<String, StorageHostError> {
    let path = dir.join("generation");
    let io = |source| StorageHostError::RootIo {
        path: path.clone(),
        source,
    };
    match File::open(&path) {
        Ok(mut file) => {
            let mut bytes = [0; GENERATION_BYTES];
            file.read_exact(&mut bytes).map_err(io)?;
            Ok(crate::key::hex(&bytes))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let bytes = crate::random_bytes(GENERATION_BYTES)?;
            let next = dir.join("generation.next");
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .mode(0o600)
                .open(&next)
                .map_err(io)?;
            file.write_all(&bytes).map_err(io)?;
            file.sync_all().map_err(io)?;
            fs::rename(next, &path).map_err(io)?;
            Ok(crate::key::hex(&bytes))
        }
        Err(error) => Err(io(error)),
    }
}

// The trash name commits the record with the rename, so boot can finish either side of moving the generation file.
fn finish(path: &Path, records: &Path, name: &str) -> io::Result<()> {
    if name.contains('.') {
        let record = records.join(name);
        if !record.try_exists()? {
            fs::rename(path.join("generation"), &record)?;
        }
        File::open(&record)?.sync_all()?;
        File::open(records)?.sync_all()?;
    }
    #[cfg(test)]
    if let Some(remove) = tests::REMOVE_RETIRED.take() {
        return remove(path);
    }
    fs::remove_dir_all(path)
}

pub(super) fn recover(trash: &Path, records: &Path) -> Result<(), StorageHostError> {
    let io = |source| StorageHostError::RootIo {
        path: trash.to_owned(),
        source,
    };
    let entries = match fs::read_dir(trash) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(io(error)),
    };
    for entry in entries {
        let path = entry.map_err(io)?.path();
        cleanup(&path, records, Cleanup::Restart)
            .map_err(|source| StorageHostError::RootIo { path, source })?;
    }
    Ok(())
}

#[cfg(test)]
mod races {
    use super::super::tests::{channel_pool, put, writer_lock};
    use super::*;

    #[test]
    fn a_call_starting_after_selection_invalidates_the_candidate() {
        let root = tempfile::tempdir().unwrap();
        let workspace =
            Workspace::boot(root.path(), &StorageLimits::default(), writer_lock()).unwrap();
        let victim = channel_pool(&workspace, "old");
        put(&victim, "f", b"data");
        File::create(victim.dir.join("last-used"))
            .unwrap()
            .set_modified(UNIX_EPOCH)
            .unwrap();
        drop(victim);
        let candidate = workspace.candidates(Reason::Budget).1.pop().unwrap();
        let opened = channel_pool(&workspace, "old");
        assert!(matches!(
            workspace.retire(std::slice::from_ref(&candidate), Reason::Budget),
            Ok(Retirement::InUse)
        ));
        opened.touch();
        drop(opened);
        assert!(matches!(
            workspace.retire(std::slice::from_ref(&candidate), Reason::Budget),
            Ok(Retirement::InUse)
        ));
        assert_eq!(workspace.used_bytes(), 4);
        assert_eq!(
            channel_pool(&workspace, "old")
                .open("f")
                .unwrap()
                .read_at(0, 4)
                .unwrap(),
            b"data"
        );
    }
}
