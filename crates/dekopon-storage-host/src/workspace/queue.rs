use rustix::fs::{
    AtFlags, CWD, Dir, Mode, OFlags, RenameFlags, linkat, mkdirat, openat, renameat, renameat_with,
    unlinkat,
};
use std::collections::BTreeMap;
use std::os::{
    fd::{AsFd, BorrowedFd},
    unix::ffi::OsStrExt as _,
};

use super::*;

#[derive(Clone, Copy, Debug)]
pub enum Expect<'a> {
    Any,
    Absent,
    Unchanged(&'a WorkspaceFile),
}

#[derive(Debug)]
pub enum Op<'a> {
    CreateDirectory(&'a str),
    Write {
        path: &'a str,
        bytes: &'a [u8],
        expect: Expect<'a>,
    },
    Remove {
        path: &'a str,
        unchanged: Option<&'a WorkspaceFile>,
    },
    PruneDirectory(&'a str),
}

impl<'a> Op<'a> {
    fn path(&self) -> &'a str {
        match self {
            Self::CreateDirectory(path)
            | Self::PruneDirectory(path)
            | Self::Write { path, .. }
            | Self::Remove { path, .. } => path,
        }
    }

    fn write_bytes(&self) -> usize {
        self.path().len().saturating_add(match self {
            Self::Write { bytes, .. } => bytes.len(),
            Self::CreateDirectory(_) | Self::PruneDirectory(_) | Self::Remove { .. } => 0,
        })
    }
}

#[derive(Debug)]
pub struct CommitRefusal {
    pub file: StagedFile,
    pub error: QueueError,
}

#[derive(Debug, Clone)]
pub(super) struct Private {
    dir: Arc<File>,
    tally: Arc<Mutex<Counts>>,
}

pub(super) type Roots = BTreeMap<WsPath, Private>;

#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub(super) struct Counts {
    bytes: u64,
    entries: u64,
}

impl Counts {
    pub(super) fn one(bytes: u64) -> Self {
        Self { bytes, entries: 1 }
    }

    fn absorb_children(&mut self, changes: &mut Plan, dest: &Path) {
        let covered = descendants(changes, dest)
            .map(|(child, _)| child.clone())
            .collect::<Vec<_>>();
        for child in covered {
            if let Some(child) = changes.remove(&child) {
                self.entries += child.counts.entries;
                self.bytes += child.counts.bytes;
            }
        }
    }

    fn release(self, pool: &Pool) {
        pool.shared.ledger.release_bytes(&pool.ledger, self.bytes);
        for _ in 0..self.entries {
            BrokerLedger::release_entry(&pool.ledger);
        }
    }
}

pub(super) fn account(roots: &Roots, path: &WsPath, added: Counts, removed: Counts) {
    if let Some(root) = edge(roots, path) {
        let mut tally = roots[root].tally.lock();
        tally.bytes = tally.bytes + added.bytes - removed.bytes;
        tally.entries = tally.entries + added.entries - removed.entries;
    }
}

pub(super) fn edge<'a>(roots: &'a Roots, path: &WsPath) -> Option<&'a WsPath> {
    roots
        .range(..=path)
        .next_back()
        .map(|(root, _)| root)
        .filter(|root| path.starts_with(root))
}

#[derive(Clone, Debug)]
pub(super) struct Location {
    base: Option<Arc<File>>,
    pub(super) name: PathBuf,
}

impl Location {
    fn fd(&self) -> BorrowedFd<'_> {
        self.base.as_ref().map_or(CWD, |base| base.as_fd())
    }

    fn at(&self, name: &Path, flags: OFlags, mode: Mode) -> io::Result<File> {
        let name = if name.as_os_str().is_empty() {
            Path::new(".")
        } else {
            name
        };
        Ok(openat(self.fd(), name, flags | OFlags::CLOEXEC, mode)?.into())
    }

    pub(super) fn open(&self) -> io::Result<File> {
        self.at(&self.name, OFlags::RDONLY, Mode::empty())
    }

    pub(super) fn metadata(&self) -> io::Result<fs::Metadata> {
        match self.base {
            None => fs::symlink_metadata(&self.name),
            Some(_) => self.open()?.metadata(),
        }
    }

    pub(super) fn check_parent(&self, path: &WsPath) -> Result<(), WorkspaceError> {
        let parent = self
            .name
            .parent()
            .ok_or_else(|| WorkspaceError::new(path, Failure::InvalidPath))?;
        self.at(parent, OFlags::RDONLY | OFlags::DIRECTORY, Mode::empty())
            .map(drop)
            .map_err(host_failure(path))
    }

    fn write_new(&self, bytes: &[u8]) -> io::Result<()> {
        let mut file = self.at(
            &self.name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL,
            Mode::RUSR | Mode::WUSR,
        )?;
        file.write_all(bytes).inspect_err(|_| {
            if let Err(error) = self.unlink(EntryKind::File) {
                crate::trace_io_failure(&error);
            }
        })
    }

    pub(super) fn mkdir(&self) -> io::Result<()> {
        Ok(mkdirat(self.fd(), &self.name, Mode::RWXU)?)
    }

    pub(super) fn unlink(&self, kind: EntryKind) -> io::Result<()> {
        let flags = match kind {
            EntryKind::Directory => AtFlags::REMOVEDIR,
            EntryKind::File => AtFlags::empty(),
        };
        Ok(unlinkat(self.fd(), &self.name, flags)?)
    }

    pub(super) fn rename(&self, to: &Self) -> io::Result<()> {
        Ok(renameat(self.fd(), &self.name, to.fd(), &to.name)?)
    }

    fn insert(&self, source: &Path) -> io::Result<()> {
        Ok(renameat(CWD, source, self.fd(), &self.name)?)
    }

    fn move_aside(&self, backup: &Path) -> io::Result<()> {
        Ok(renameat(self.fd(), &self.name, CWD, backup)?)
    }

    fn exchange(&self, source: &Path) -> io::Result<()> {
        Ok(renameat_with(
            CWD,
            source,
            self.fd(),
            &self.name,
            RenameFlags::EXCHANGE,
        )?)
    }

    pub(super) fn children(
        opened: &File,
    ) -> io::Result<impl Iterator<Item = io::Result<rustix::fs::DirEntry>>> {
        let dir = Dir::read_from(opened)?;
        Ok(dir.filter_map(|item| match item {
            Ok(entry) if matches!(entry.file_name().to_bytes(), b"." | b"..") => None,
            other => Some(other.map_err(Into::into)),
        }))
    }
}

pub(super) fn resolve(
    pool: &PoolState,
    roots: &Roots,
    path: &WsPath,
) -> Result<Location, WorkspaceError> {
    let visible = pool.host_path(path);
    if visible.as_os_str().len() > MAX_HOST_PATH_BYTES {
        return Err(WorkspaceError::new(path, Failure::NameTooLong));
    }
    Ok(match edge(roots, path) {
        Some(root) => Location {
            base: Some(Arc::clone(&roots[root].dir)),
            name: path.encoded_below(root),
        },
        None => Location {
            base: None,
            name: visible,
        },
    })
}

#[derive(Debug)]
enum Condition {
    Any,
    Absent,
    Unchanged(Arc<File>),
}

impl Condition {
    fn hold(expect: Expect<'_>, path: &WsPath) -> Result<Self, WorkspaceError> {
        match expect {
            Expect::Any => Ok(Self::Any),
            Expect::Absent => Ok(Self::Absent),
            Expect::Unchanged(handle) => {
                let mut held = handle.held.lock();
                if let Some(file) = held.upgrade() {
                    return Ok(Self::Unchanged(file));
                }
                let file = Arc::new(handle.file.try_clone().map_err(host_failure(path))?);
                *held = Arc::downgrade(&file);
                Ok(Self::Unchanged(file))
            }
        }
    }
}

#[derive(Debug)]
enum Action {
    Directory,
    Write(Condition, Option<FileVersion>),
    Remove(Condition),
    Prune,
}

#[derive(Debug)]
pub(super) struct Pending {
    pub(super) path: WsPath,
    action: Action,
    staged: Option<Temporary>,
    reservation: Option<Reservation>,
}

#[derive(Debug)]
struct Reservation {
    pool: Arc<Pool>,
    charge: Option<Charge>,
}

impl Reservation {
    fn new(pool: &Arc<Pool>, path: &WsPath, charge: Charge) -> Result<Self, WorkspaceError> {
        BrokerLedger::reserve_entry(&pool.ledger).map_err(|err| pool.refuse(path, err))?;
        Ok(Self {
            pool: Arc::clone(pool),
            charge: Some(charge),
        })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(charge) = self.charge.take() {
            charge.counts().release(&self.pool);
        }
    }
}

#[derive(Debug)]
struct Temporary {
    pool: Arc<Pool>,
    name: PathBuf,
    charge: Option<Charge>,
}

#[derive(Debug)]
enum Charge {
    Tree(Arc<Mutex<Counts>>),
    File(u64),
}

impl Drop for Temporary {
    fn drop(&mut self) {
        if let Some(charge) = self.charge.take() {
            discard(&self.pool, &self.name, charge);
        }
    }
}

impl Charge {
    fn counts(&self) -> Counts {
        match self {
            Self::Tree(tally) => *tally.lock(),
            Self::File(bytes) => Counts::one(*bytes),
        }
    }
}

fn discard(pool: &Pool, name: &Path, charge: Charge) {
    let counts = charge.counts();
    match charge {
        Charge::Tree(_) => {
            if let Err(error) = fs::remove_dir_all(name) {
                dekopon_core::error_event!(
                    event: "storage_fs_stage_remove_failed", class: error.kind(), error: &error,
                    storage.fs.check = "tree-remove"
                );
            }
        }
        Charge::File(_) => remove_stage_file(name),
    }
    counts.release(pool);
}

impl Pending {
    pub(super) fn write(staging: &mut Staging, expect: Expect<'_>) -> Result<Self, WorkspaceError> {
        let condition = Condition::hold(expect, &staging.path)?;
        let version = staging.reconcile()?;
        staging.published = true;
        Ok(Self {
            path: staging.path.clone(),
            reservation: None,
            action: Action::Write(condition, Some(version)),
            staged: Some(Temporary {
                pool: Arc::clone(&staging.pool),
                name: staging.temp.clone(),
                charge: Some(Charge::File(staging.reserved)),
            }),
        })
    }

    fn prepare(
        pool: &Arc<Pool>,
        path: WsPath,
        op: &Op<'_>,
        inside: bool,
    ) -> Result<Self, WorkspaceError> {
        let mut staged = None;
        let mut reservation = None;
        let action = match op {
            Op::CreateDirectory(_) if inside => {
                reservation = Some(Reservation::new(
                    pool,
                    &path,
                    Charge::Tree(Arc::new(Mutex::new("workspace.tally", Counts::one(0)))),
                )?);
                Action::Directory
            }
            Op::Write { expect, .. } => {
                reservation = Some(Reservation::new(pool, &path, Charge::File(0))?);
                Action::Write(Condition::hold(*expect, &path)?, None)
            }
            Op::CreateDirectory(_) => {
                let dest = pool.host_path(&path);
                let parent = dest
                    .parent()
                    .ok_or_else(|| WorkspaceError::new(&path, Failure::InvalidPath))?;
                if !fs::metadata(parent).map_err(host_failure(&path))?.is_dir() {
                    return Err(WorkspaceError::new(&path, Failure::NotADirectory));
                }
                BrokerLedger::reserve_entry(&pool.ledger).map_err(|err| pool.refuse(&path, err))?;
                let name = pool.stage_name();
                if let Err(err) = DirBuilder::new().mode(0o700).create(&name) {
                    BrokerLedger::release_entry(&pool.ledger);
                    return Err(WorkspaceError::io(&path, &err));
                }
                staged = Some(Temporary {
                    pool: Arc::clone(pool),
                    name,
                    charge: Some(Charge::Tree(Arc::new(Mutex::new(
                        "workspace.tally",
                        Counts::one(0),
                    )))),
                });
                Action::Directory
            }
            Op::Remove { unchanged, .. } => Action::Remove(Condition::hold(
                unchanged.map_or(Expect::Any, Expect::Unchanged),
                &path,
            )?),
            Op::PruneDirectory(_) => Action::Prune,
        };
        Ok(Self {
            path,
            action,
            staged,
            reservation,
        })
    }
}

impl WorkspaceSession {
    pub fn open(&self, path: &str) -> Result<WorkspaceFile, WorkspaceError> {
        self.pool.open_in(&self.roots.lock().roots, path)
    }

    pub fn stat(&self, path: &str) -> Result<Option<EntryStat>, WorkspaceError> {
        self.pool.stat_in(&self.roots.lock().roots, path)
    }

    pub fn list(
        &self,
        path: &str,
        cursor: Option<&str>,
        max: u32,
    ) -> Result<Listing, WorkspaceError> {
        self.pool
            .list_in(&self.roots.lock().roots, path, cursor, max)
    }

    pub fn stage(&self, path: &str, from: StageFrom) -> Result<StagedFile, WorkspaceError> {
        self.writable(path)?;
        let mut file = self.pool.stage_in(&self.roots.lock().roots, path, from)?;
        file.owner = Some(Arc::downgrade(&self.roots));
        Ok(file)
    }

    pub fn publish(&mut self, file: StagedFile) -> Result<(), WorkspaceError> {
        self.check_file(&file)?;
        file.publish_in(&self.roots.lock().roots)
    }

    fn check_file(&self, file: &StagedFile) -> Result<(), WorkspaceError> {
        let path = &file.staging.path;
        self.writable(&path.to_string())?;
        if !Arc::ptr_eq(&self.pool, &file.staging.pool)
            || file
                .owner
                .as_ref()
                .is_some_and(|owner| !owner.ptr_eq(&Arc::downgrade(&self.roots)))
        {
            return Err(WorkspaceError::new(path, Failure::InvalidPath));
        }
        Ok(())
    }

    pub fn create_directory(&mut self, path: &str) -> Result<(), WorkspaceError> {
        self.writable(path)?;
        self.pool
            .create_directory_in(&self.roots.lock().roots, path)
    }

    pub fn remove(&mut self, path: &str) -> Result<(), WorkspaceError> {
        self.writable(path)?;
        self.pool.remove_in(&self.roots.lock().roots, path)
    }

    pub fn rename(&mut self, from: &str, to: &str) -> Result<(), WorkspaceError> {
        self.writable(from)?;
        self.pool.rename_in(&self.roots.lock().roots, from, to)
    }

    pub fn commit(
        &mut self,
        mut file: StagedFile,
        expect: Expect<'_>,
    ) -> Result<(), Box<CommitRefusal>> {
        let before = self.write_bytes;
        let result = self.commit_one(&mut file, expect);
        result.map_err(|error| {
            self.write_bytes = before;
            Box::new(CommitRefusal { file, error })
        })
    }

    fn commit_one(&mut self, file: &mut StagedFile, expect: Expect<'_>) -> Result<(), QueueError> {
        self.check_file(file)?;
        self.charge_write(file.staging.path_bytes)
            .map_err(|source| QueueError::Limit {
                path: file.staging.path.to_string(),
                source,
            })?;
        let mut write = Pending::write(&mut file.staging, expect)?;
        let state = self.roots.lock();
        if edge(&state.roots, &write.path).is_none() {
            self.pending.push(write);
        } else if let Err(error) = apply(
            &self.pool,
            &state.roots,
            std::slice::from_mut(&mut write),
            None,
        ) {
            if let Some(temp) = &mut write.staged {
                temp.charge = None;
            }
            file.staging.published = false;
            return Err(error.into());
        } else {
            Self::retain_condition(&mut self.private_conditions, &write);
        }
        Ok(())
    }

    fn retain_condition(held: &mut HashMap<std::os::fd::RawFd, Arc<File>>, item: &Pending) {
        use std::os::fd::AsRawFd as _;
        if let Action::Write(Condition::Unchanged(file), _)
        | Action::Remove(Condition::Unchanged(file)) = &item.action
        {
            held.entry(file.as_raw_fd())
                .or_insert_with(|| Arc::clone(file));
        }
    }

    pub fn queue(&mut self, ops: &[Op<'_>]) -> Result<(), QueueError> {
        let first = ops.first().map_or("", Op::path);
        self.writable(first)?;
        self.note_call();
        let allowance = self.bounds().write_bytes_per_call;
        let mut bytes = 0u64;
        let mut state = self.roots.lock();
        let mut roots = state.roots.clone();
        let mut inputs = Vec::new();
        let mut visible = Vec::new();
        let mut private = Vec::new();
        let mut changes = Plan::new();
        for op in ops {
            let raw = op.path();
            bytes = bytes.saturating_add(op.write_bytes() as u64);
            if bytes > allowance {
                return Err(QueueError::Limit {
                    path: raw.to_owned(),
                    source: StorageHostError::QuotaExceeded,
                });
            }
            let path = WsPath::parse(raw).map_err(|err| WorkspaceError::at(raw, err))?;
            if self.pool.host_path(&path).as_os_str().len() > MAX_HOST_PATH_BYTES {
                return Err(WorkspaceError::new(&path, Failure::NameTooLong).into());
            }
            if path.is_root() {
                return Err(WorkspaceError::new(&path, Failure::InvalidPath).into());
            }
            let inside = edge(&roots, &path).is_some();
            if roots.contains_key(&path) {
                let failure = match op {
                    Op::CreateDirectory(_) => Failure::AlreadyExists,
                    Op::Write { expect, .. } => match expect {
                        Expect::Any => Failure::IsADirectory,
                        Expect::Absent => Failure::AlreadyExists,
                        Expect::Unchanged(_) => Failure::Changed,
                    },
                    Op::Remove { .. } | Op::PruneDirectory(_) => Failure::InvalidPath,
                };
                return Err(WorkspaceError::new(&path, failure).into());
            }
            if let Op::CreateDirectory(_) = op
                && roots
                    .range(&path..)
                    .next()
                    .is_some_and(|(root, _)| root.starts_with(&path))
            {
                return Err(WorkspaceError::new(&path, Failure::InvalidPath).into());
            }
            let item = Pending::prepare(&self.pool, path, op, inside)?;
            if inside {
                item.plan(&self.pool, &roots, &mut changes, private.len())?;
                private.push(item);
                inputs.push(op);
            } else {
                if let Some(Temporary {
                    name,
                    charge: Some(Charge::Tree(tally)),
                    ..
                }) = &item.staged
                {
                    roots.insert(
                        item.path.clone(),
                        Private {
                            dir: Arc::new(File::open(name).map_err(host_failure(&item.path))?),
                            tally: Arc::clone(tally),
                        },
                    );
                }
                visible.push((item, op));
            }
        }
        let _hold = reserve_writes(
            &self.pool,
            &self.pending,
            &mut visible,
            &mut private,
            &inputs,
        )?;
        for (item, input) in &mut visible {
            if let Op::Write { bytes, .. } = input {
                let mut reservation = item
                    .reservation
                    .take()
                    .ok_or_else(|| WorkspaceError::new(&item.path, Failure::Io))?;
                let target = Location {
                    base: None,
                    name: self.pool.stage_name(),
                };
                target.write_new(bytes).map_err(host_failure(&item.path))?;
                item.staged = Some(Temporary {
                    pool: Arc::clone(&self.pool),
                    name: target.name,
                    charge: reservation.charge.take(),
                });
            }
        }
        apply_inputs(&self.pool, &roots, &mut private, None, &inputs, changes)?;
        for item in &private {
            Self::retain_condition(&mut self.private_conditions, item);
        }
        self.write_bytes += bytes;
        state.roots = roots;
        self.pending
            .extend(visible.into_iter().map(|(item, _)| item));
        Ok(())
    }
}

fn reserve_writes(
    pool: &Pool,
    pending: &[Pending],
    visible: &mut [(Pending, &Op<'_>)],
    private: &mut [Pending],
    inputs: &[&Op<'_>],
) -> Result<Option<DiskHold>, WorkspaceError> {
    let mut first = None;
    let mut total = 0_u64;
    let mut disk = 0_u64;
    for (item, input) in visible
        .iter()
        .map(|(item, op)| (item, *op))
        .chain(private.iter().zip(inputs.iter().copied()))
    {
        if let Op::Write { bytes, .. } = input {
            let len = BrokerLedger::file_growth(&pool.ledger, 0..bytes.len() as u64)
                .map_err(|err| pool.refuse(&item.path, err))?;
            total += len;
            disk = disk.saturating_add(allocation(len));
            first.get_or_insert(&item.path);
        }
    }
    let Some(path) = first.cloned() else {
        return Ok(None);
    };
    let reserve = || pool.shared.ledger.reserve_bytes(&pool.ledger, total);
    if let Err(refusal) = reserve() {
        #[cfg(test)]
        if let Some(gap) = tests::RESERVE_GAP.take() {
            gap();
        }
        // Making room deletes another workspace for good, so a queue that already fails stops here.
        if !refusal.limit.spans_all_pools() {
            return Err(pool.refuse(&path, refusal));
        }
        plan_all(
            pool,
            &Roots::new(),
            pending.iter().chain(visible.iter().map(|(item, _)| item)),
        )?;
        pool.workspace
            .admit(disk, reserve)
            .map_err(|err| pool.refuse(&path, err))?;
    }
    for (item, input) in visible
        .iter_mut()
        .map(|(item, op)| (item, *op))
        .chain(private.iter_mut().zip(inputs.iter().copied()))
    {
        if let (Op::Write { bytes, .. }, Some(reservation)) = (input, &mut item.reservation) {
            reservation.charge = Some(Charge::File(bytes.len() as u64));
        }
    }
    pool.hold_write(&path, 0, disk).map(Some)
}

struct Change {
    location: Location,
    old: Option<fs::Metadata>,
    counts: Counts,
    op: usize,
    new: Option<EntryKind>,
}

type Plan = BTreeMap<PathBuf, Change>;

fn prior(
    plan: &Plan,
    dest: &Path,
    location: &Location,
    path: &WsPath,
) -> Result<Option<fs::Metadata>, WorkspaceError> {
    let parent = dest
        .parent()
        .ok_or_else(|| WorkspaceError::new(path, Failure::InvalidPath))?;
    for ancestor in parent.ancestors().take(path.depth().saturating_sub(1)) {
        if let Some(change) = plan.get(ancestor) {
            return match change.new {
                Some(EntryKind::Directory) if ancestor == parent => Ok(None),
                Some(EntryKind::File) => Err(WorkspaceError::new(path, Failure::NotADirectory)),
                Some(EntryKind::Directory) | None => {
                    Err(WorkspaceError::new(path, Failure::NotFound))
                }
            };
        }
    }
    match location.metadata() {
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            location.check_parent(path)?;
            Ok(None)
        }
        Err(error) => Err(WorkspaceError::io(path, &error)),
    }
}

fn descendants<'a>(
    plan: &'a Plan,
    dir: &'a Path,
) -> impl Iterator<Item = (&'a PathBuf, &'a Change)> {
    use std::ops::Bound::{Excluded, Unbounded};
    plan.range::<Path, _>((Excluded(dir), Unbounded))
        .take_while(move |(path, _)| path.starts_with(dir))
}

fn empty(
    plan: &Plan,
    dest: &Path,
    location: &Location,
    path: &WsPath,
) -> Result<bool, WorkspaceError> {
    if descendants(plan, dest).any(|(_, change)| change.new.is_some()) {
        return Ok(false);
    }
    if !plan.contains_key(dest) {
        let opened = location.open().map_err(host_failure(path))?;
        for entry in Location::children(&opened).map_err(host_failure(path))? {
            let entry = entry.map_err(host_failure(path))?;
            if !plan
                .contains_key(&dest.join(std::ffi::OsStr::from_bytes(entry.file_name().to_bytes())))
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn check(
    condition: &Condition,
    path: &WsPath,
    current: Option<EntryKind>,
    original: Option<&fs::Metadata>,
) -> Result<(), WorkspaceError> {
    match condition {
        Condition::Any => Ok(()),
        Condition::Absent if current.is_some() => {
            Err(WorkspaceError::new(path, Failure::AlreadyExists))
        }
        Condition::Absent => Ok(()),
        Condition::Unchanged(file) => {
            let held = file.metadata().map_err(host_failure(path))?;
            if original.is_some_and(|meta| meta.dev() == held.dev() && meta.ino() == held.ino()) {
                Ok(())
            } else {
                Err(WorkspaceError::new(path, Failure::Changed))
            }
        }
    }
}

impl Pending {
    fn plan(
        &self,
        pool: &Pool,
        roots: &Roots,
        changes: &mut Plan,
        index: usize,
    ) -> Result<(), WorkspaceError> {
        let path = &self.path;
        let location = resolve(pool, roots, path)?;
        let dest = pool.host_path(path);
        let previous = changes.get(&dest);
        let original = if previous.is_some() {
            None
        } else {
            match prior(changes, &dest, &location, path) {
                Ok(meta) => meta,
                Err(error)
                    if error.failure == Failure::NotFound
                        || error.failure == Failure::NotADirectory =>
                {
                    match &self.action {
                        Action::Remove(Condition::Any) | Action::Prune => return Ok(()),
                        Action::Write(Condition::Unchanged(_), _)
                        | Action::Remove(Condition::Unchanged(_)) => {
                            return Err(WorkspaceError::new(path, Failure::Changed));
                        }
                        Action::Write(Condition::Any | Condition::Absent, _)
                        | Action::Directory
                        | Action::Remove(Condition::Absent) => return Err(error),
                    }
                }
                Err(error) => return Err(error),
            }
        };
        let current = previous.map_or_else(
            || original.as_ref().map(|meta| entry_stat(meta).kind),
            |change| change.new,
        );
        let new = match &self.action {
            Action::Directory => {
                if current == Some(EntryKind::File) {
                    return Err(WorkspaceError::new(path, Failure::AlreadyExists));
                }
                if current == Some(EntryKind::Directory) && !empty(changes, &dest, &location, path)?
                {
                    return Err(WorkspaceError::new(path, Failure::NotEmpty));
                }
                Some(EntryKind::Directory)
            }
            Action::Write(condition, _) => {
                check(condition, path, current, original.as_ref())?;
                if current == Some(EntryKind::Directory) {
                    return Err(WorkspaceError::new(path, Failure::IsADirectory));
                }
                Some(EntryKind::File)
            }
            Action::Remove(condition) => {
                check(condition, path, current, original.as_ref())?;
                if current.is_none() {
                    return Ok(());
                }
                if current == Some(EntryKind::Directory) && !empty(changes, &dest, &location, path)?
                {
                    return Err(WorkspaceError::new(path, Failure::NotEmpty));
                }
                None
            }
            Action::Prune => {
                if current != Some(EntryKind::Directory) || !empty(changes, &dest, &location, path)?
                {
                    return Ok(());
                }
                None
            }
        };
        let (old, mut counts) = match changes.remove(&dest) {
            Some(change) => (change.old, change.counts),
            None => {
                let counts = original
                    .as_ref()
                    .map_or_else(Counts::default, |meta| Counts::one(entry_stat(meta).size));
                (original, counts)
            }
        };
        if current == Some(EntryKind::Directory) {
            counts.absorb_children(changes, &dest);
        }
        if old.is_some() || new.is_some() {
            changes.insert(
                dest,
                Change {
                    old,
                    location,
                    counts,
                    op: index,
                    new,
                },
            );
        }
        Ok(())
    }
}

enum Step {
    Create(EntryKind),
    Insert { source: PathBuf },
    Replace { source: PathBuf, backup: PathBuf },
    Remove { backup: PathBuf },
    Exchange { source: PathBuf },
}

impl Step {
    fn prepare(
        pool: &Arc<Pool>,
        change: &Change,
        op: &mut Pending,
        inputs: &[&Op<'_>],
    ) -> Result<Self, WorkspaceError> {
        if let Some(reservation) = &mut op.reservation {
            let temporary = change.old.as_ref().map(|_| Location {
                base: None,
                name: pool.stage_name(),
            });
            let target = temporary.as_ref().unwrap_or(&change.location);
            let kind = match inputs.get(change.op) {
                Some(Op::Write { bytes, .. }) => {
                    target.write_new(bytes).map_err(host_failure(&op.path))?;
                    EntryKind::File
                }
                Some(Op::CreateDirectory(_)) => {
                    target.mkdir().map_err(host_failure(&op.path))?;
                    EntryKind::Directory
                }
                Some(Op::Remove { .. } | Op::PruneDirectory(_)) | None => {
                    return Err(WorkspaceError::new(&op.path, Failure::Io));
                }
            };
            let Some(temp) = temporary else {
                return Ok(Self::Create(kind));
            };
            op.staged = Some(Temporary {
                pool: Arc::clone(pool),
                name: temp.name,
                charge: reservation.charge.take(),
            });
        }
        Ok(Self::new(pool, change, op))
    }

    fn new(pool: &Pool, change: &Change, op: &Pending) -> Self {
        let Some(temp) = &op.staged else {
            return Self::Remove {
                backup: pool.stage_name(),
            };
        };
        let source = temp.name.clone();
        match &change.old {
            None => Self::Insert { source },
            Some(meta) if meta.is_file() && change.new == Some(EntryKind::File) => Self::Replace {
                source,
                backup: pool.stage_name(),
            },
            Some(_) => Self::Exchange { source },
        }
    }

    fn act(&self, dest: &Location) -> io::Result<()> {
        match self {
            Self::Create(_) => Ok(()),
            Self::Insert { source } => dest.insert(source),
            Self::Replace { source, backup } => {
                linkat(dest.fd(), &dest.name, CWD, backup, AtFlags::empty())?;
                dest.insert(source)
                    .inspect_err(|_| remove_stage_file(backup))
            }
            Self::Remove { backup } => dest.move_aside(backup),
            Self::Exchange { source } => dest.exchange(source),
        }
    }

    fn undo(&self, dest: &Location) {
        let result = match self {
            Self::Create(kind) => dest.unlink(*kind),
            Self::Insert { source } => dest.move_aside(source),
            Self::Replace { backup, .. } | Self::Remove { backup } => dest.insert(backup),
            Self::Exchange { source } => dest.exchange(source),
        };
        if let Err(error) = result {
            dekopon_core::error_event!(
                event: "storage_fs_publish_undo_failed", class: error.kind(), error: &error,
                storage.fs.check = "publish-undo"
            );
        }
    }

    fn settle(
        self,
        pool: &Pool,
        op: &mut Pending,
        roots: &Roots,
        change: Change,
        deferred: Option<&Invocation>,
    ) {
        let added = op
            .staged
            .as_mut()
            .and_then(|temp| temp.charge.take())
            .or_else(|| op.reservation.as_mut().and_then(|r| r.charge.take()))
            .map_or_else(Counts::default, |charge| charge.counts());
        account(roots, &op.path, added, change.counts);
        if let Some(meta) = change.old {
            let backup = match self {
                Self::Create(_) | Self::Insert { .. } => return,
                Self::Replace { backup, .. } | Self::Remove { backup } => backup,
                Self::Exchange { source } => source,
            };
            discard(
                pool,
                &backup,
                if meta.is_dir() {
                    Charge::Tree(Arc::new(Mutex::new("workspace.tally", change.counts)))
                } else {
                    Charge::File(meta.len())
                },
            );
            if let Some(invocation) = deferred
                && let Action::Write(Condition::Any, _) = &op.action
                && meta.is_file()
                && invocation.changed_since_start(&meta)
                && !pool.placed.lock().contains(&FileVersion::of(&meta))
            {
                dekopon_core::warn_event!(
                    event: "storage_fs_commit_replaced_newer",
                    class: "replaced-newer",
                    storage.fs.path = %op.path,
                    invocation.id = %invocation.id
                );
            }
        }
        if deferred.is_none()
            && let Action::Write(_, Some(version)) = &op.action
        {
            pool.placed.lock().insert(version.clone());
        }
    }
}

fn plan_all<'a>(
    pool: &Pool,
    roots: &Roots,
    ops: impl Iterator<Item = &'a Pending>,
) -> Result<Plan, WorkspaceError> {
    let mut changes = Plan::new();
    for (index, item) in ops.enumerate() {
        item.plan(pool, roots, &mut changes, index)?;
    }
    Ok(changes)
}

pub(super) fn apply(
    pool: &Arc<Pool>,
    roots: &Roots,
    ops: &mut [Pending],
    deferred: Option<&Invocation>,
) -> Result<(), WorkspaceError> {
    let changes = plan_all(pool, roots, ops.iter())?;
    apply_inputs(pool, roots, ops, deferred, &[], changes)
}

fn apply_inputs(
    pool: &Arc<Pool>,
    roots: &Roots,
    ops: &mut [Pending],
    deferred: Option<&Invocation>,
    inputs: &[&Op<'_>],
    changes: Plan,
) -> Result<(), WorkspaceError> {
    let mut done: Vec<(Step, Change)> = Vec::with_capacity(changes.len());
    for change in changes.into_values() {
        let op = &mut ops[change.op];
        let step = Step::prepare(pool, &change, op, inputs).and_then(|step| {
            step.act(&change.location).map_err(|error| {
                crate::trace_io_failure(&error);
                WorkspaceError::new(&op.path, Failure::Io)
            })?;
            Ok(step)
        });
        let step = match step {
            Ok(step) => step,
            Err(error) => {
                for (step, change) in done.into_iter().rev() {
                    step.undo(&change.location);
                }
                return Err(error);
            }
        };
        done.push((step, change));
        #[cfg(test)]
        tests::APPLY_GAP.with_borrow_mut(|hook| {
            if let Some(run) = hook {
                run();
            }
        });
    }
    for (step, change) in done {
        step.settle(pool, &mut ops[change.op], roots, change, deferred);
    }
    Ok(())
}
