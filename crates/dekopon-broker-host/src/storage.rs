use dekopon_concurrency::Mutex;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use dekopon_concurrency::offload;
use dekopon_storage_host::{
    Durability, Expect, FileStat, Op, OpenOptions, QueueError, QuotaLimit, StagedFile,
    StorageEvidence, StorageHandle, StorageHostError, WorkspaceError, WorkspaceFile,
    WorkspaceSession,
};
use wasmtime::component::{Resource, ResourceTable};

use crate::{StorageRejection, StoreState, bindings};

use bindings::dekopon::storage::workspace as ws;

impl crate::BrokerHostError {
    #[must_use]
    pub fn workspace_failure_detail(&self) -> Option<dekopon_core::ProviderFailureDetail> {
        if let Self::Storage {
            source: StorageHostError::QueueRefused(error),
        } = self
        {
            let reason = error.failure.label();
            Some(dekopon_core::ProviderFailureDetail::new(
                reason,
                &error.path,
            ))
        } else {
            None
        }
    }
}

#[doc(hidden)]
#[derive(Debug)]
pub struct FileResource {
    handle: u64,
}

#[doc(hidden)]
#[derive(Debug)]
pub struct WorkspaceFileResource {
    file: Arc<WorkspaceFile>,
}

#[doc(hidden)]
#[derive(Debug)]
pub struct StagedFileResource {
    staged: Option<StagedFile>,
}

#[derive(Debug)]
pub(crate) enum Transaction {
    Namespace(Box<StorageHandle>),
    Workspace(Box<WorkspaceSession>),
}

#[derive(Debug)]
pub(crate) struct ActiveStorage {
    transaction: Arc<Mutex<Option<StorageHandle>>>,
    finalization_budget: Duration,
}

#[derive(Debug)]
pub(crate) enum StorageState {
    Disabled {
        attempted: bool,
    },
    Active {
        active: ActiveStorage,
        violation: Option<StorageRejection>,
        evidence: Option<StorageEvidence>,
    },
    Workspace {
        session: Option<Box<WorkspaceSession>>,
        violation: Option<StorageRejection>,
        evidence: Option<StorageEvidence>,
    },
}

#[derive(Clone, Copy)]
enum Charge {
    Read(u32),
    Write(usize),
    Mutate,
    Call,
}

impl StorageState {
    pub(crate) const fn disabled() -> Self {
        Self::Disabled { attempted: false }
    }
    pub(crate) fn granted(transaction: Option<Transaction>) -> Self {
        match transaction {
            None => Self::disabled(),
            Some(Transaction::Namespace(handle)) => Self::active(*handle),
            Some(Transaction::Workspace(session)) => Self::Workspace {
                session: Some(session),
                violation: None,
                evidence: None,
            },
        }
    }
    pub(crate) fn active(transaction: StorageHandle) -> Self {
        let finalization_budget = transaction.finalization_budget();
        Self::Active {
            active: ActiveStorage {
                transaction: Arc::new(Mutex::new("storage.transaction", Some(transaction))),
                finalization_budget,
            },
            violation: None,
            evidence: None,
        }
    }
    pub(crate) const fn attempted(&self) -> bool {
        match self {
            Self::Disabled { attempted } => *attempted,
            Self::Active { .. } | Self::Workspace { .. } => false,
        }
    }
    pub(crate) const fn violation(&self) -> Option<StorageRejection> {
        match self {
            Self::Active { violation, .. } | Self::Workspace { violation, .. } => *violation,
            Self::Disabled { attempted: true } => Some(StorageRejection::Disabled),
            Self::Disabled { attempted: false } => None,
        }
    }

    async fn call<R, F>(&mut self, operation: F) -> Result<R, StorageHostError>
    where
        R: Send + 'static,
        F: FnOnce(&mut StorageHandle) -> Result<R, StorageHostError> + Send + 'static,
    {
        let active = match self {
            Self::Disabled { attempted } => {
                *attempted = true;
                return Err(StorageHostError::PermissionDenied);
            }
            Self::Workspace { violation, .. } => {
                *violation = Some(StorageRejection::Interface);
                return Err(StorageHostError::PermissionDenied);
            }
            Self::Active { active, .. } => active,
        };
        let transaction = Arc::clone(&active.transaction);
        let result = match offload(move || {
            let mut slot = transaction.lock();
            let transaction = slot
                .as_mut()
                .ok_or((StorageHostError::corrupt("finalized-transaction"), false))?;
            operation(transaction).map_err(|error| (error, transaction.has_saved()))
        })
        .await
        {
            Ok(result) => result,
            // A worker panic or cancellation must still pass through the terminal-state path below;
            // returning early would let the guest report success despite the failure.
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "storage_worker_failed",
                    class: dekopon_core::TaskOutcome::from(error).category()
                );
                Err((StorageHostError::Io, false))
            }
        };
        result.map_err(|(error, saved)| {
            if terminal(&error)
                && let Self::Active { violation, .. } = self
            {
                error.trace_io_failure();
                *violation = Some(if let StorageHostError::Limit(limit) = error {
                    StorageRejection::Limit { limit, saved }
                } else {
                    StorageRejection::Class(error.class())
                });
            }
            error
        })
    }

    pub(crate) async fn finish(
        &mut self,
        commit: bool,
    ) -> Result<Option<StorageEvidence>, StorageHostError> {
        if let Self::Workspace {
            session,
            violation,
            evidence,
        } = self
        {
            let Some(session) = session.take() else {
                // A cancelled call leaves the worker owning the session, whose drop discards the queue.
                if !commit {
                    return Ok(None);
                }
                return Err(StorageHostError::corrupt("finalized-transaction"));
            };
            let publish = commit && violation.is_none();
            #[allow(
                clippy::map_err_ignore,
                reason = "an offload join failure distinguishes only a panic from runtime \
                          cancellation, and the panic hook has already printed the panic"
            )]
            let finished = offload_storage(move || (*session).finish(publish))
                .await
                .map_err(|_| StorageHostError::Io)??;
            *evidence = Some(finished.clone());
            return Ok(Some(finished));
        }
        let Self::Active {
            active,
            violation,
            evidence,
        } = self
        else {
            return Ok(None);
        };
        let transaction = Arc::clone(&active.transaction);
        let rejected = violation.is_some();
        let deadline = Instant::now()
            .checked_add(active.finalization_budget)
            .ok_or(StorageHostError::Arithmetic)?;
        #[allow(
            clippy::map_err_ignore,
            reason = "an offload join failure distinguishes only a panic from runtime \
                      cancellation, and the panic hook has already printed the panic with its \
                      location; `call` above classes the same failure as `Io` for the same reason"
        )]
        let finished = offload(move || {
            let transaction = transaction
                .lock()
                .take()
                .ok_or(StorageHostError::corrupt("finalized-transaction"))?;
            if commit && !rejected && Instant::now() >= deadline {
                transaction.abort();
                return Err(StorageHostError::Timeout);
            }
            let result = if !commit || rejected {
                transaction.abort()
            } else if transaction.access() == dekopon_capability::StorageAccess::ReadOnly {
                transaction.finish_read()?
            } else {
                transaction.commit_before(deadline)?
            };
            Ok::<StorageEvidence, StorageHostError>(result)
        })
        .await
        .map_err(|_| StorageHostError::Io)??;
        *evidence = Some(finished.clone());
        Ok(Some(finished))
    }

    pub(crate) fn take_evidence(&mut self) -> Option<StorageEvidence> {
        match self {
            Self::Active { evidence, .. } | Self::Workspace { evidence, .. } => evidence.take(),
            Self::Disabled { .. } => None,
        }
    }

    fn charge(&mut self, path: &str, charge: Charge) -> Result<u32, ws::StorageError> {
        let (session, violation) = match self {
            Self::Workspace {
                session: Some(session),
                violation,
                ..
            } => (session, violation),
            Self::Disabled { attempted } => {
                *attempted = true;
                return Err(ws_failure(path, ws::Failure::PermissionDenied));
            }
            Self::Active { violation, .. } | Self::Workspace { violation, .. } => {
                *violation = Some(StorageRejection::Interface);
                return Err(ws_failure(path, ws::Failure::PermissionDenied));
            }
        };
        if matches!(charge, Charge::Write(_) | Charge::Mutate) {
            session.writable(path).map_err(ws_error)?;
        }
        let charged = match charge {
            Charge::Read(max_bytes) => Ok(session.charge_read(max_bytes)),
            Charge::Write(bytes) => session.charge_write(bytes).map(|()| 0),
            Charge::Mutate | Charge::Call => {
                session.note_call();
                Ok(0)
            }
        };
        match charged {
            Ok(allowed) => Ok(allowed),
            Err(error) => {
                *violation = Some(StorageRejection::Class(error.class()));
                Err(ws_failure(path, ws::Failure::Io))
            }
        }
    }

    async fn workspace<T: Send + 'static>(
        &mut self,
        work: impl FnOnce(&mut WorkspaceSession) -> Result<T, QueueError> + Send + 'static,
    ) -> Result<T, ws::StorageError> {
        let (slot, violation) = match self {
            Self::Workspace {
                session, violation, ..
            } => (session, violation),
            Self::Disabled { attempted } => {
                *attempted = true;
                return Err(ws_failure("", ws::Failure::PermissionDenied));
            }
            Self::Active { violation, .. } => {
                *violation = Some(StorageRejection::Interface);
                return Err(ws_failure("", ws::Failure::PermissionDenied));
            }
        };
        let Some(mut session) = slot.take() else {
            *violation = Some(StorageRejection::Interface);
            return Err(ws_failure("", ws::Failure::PermissionDenied));
        };
        let (session, result) = offload_storage(move || {
            let result = work(&mut session);
            (session, result)
        })
        .await
        .map_err(|error| {
            dekopon_core::warn_event!(
                event: "storage_workspace_worker_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            );
            ws_failure("", ws::Failure::Io)
        })?;
        *slot = Some(session);
        result.map_err(|error| self.workspace_error(error))
    }

    fn workspace_error(&mut self, error: QueueError) -> ws::StorageError {
        match error {
            QueueError::Limit { path, source } => {
                if let Self::Workspace { violation, .. } = self {
                    *violation = Some(StorageRejection::Class(source.class()));
                }
                ws_failure(&path, ws::Failure::Io)
            }
            QueueError::Entry(error) => {
                if let Self::Workspace {
                    session: Some(session),
                    ..
                } = self
                {
                    session.note_failure(&error);
                }
                ws_error(error)
            }
        }
    }

    async fn path_call<T: Send + 'static>(
        &mut self,
        path: String,
        charge: Charge,
        work: impl FnOnce(&mut WorkspaceSession, &str) -> Result<T, WorkspaceError> + Send + 'static,
    ) -> Result<T, ws::StorageError> {
        self.charge(&path, charge)?;
        self.workspace(move |session| work(session, &path).map_err(Into::into))
            .await
    }

    fn settle<T>(
        &mut self,
        result: Result<T, WorkspaceError>,
        read: impl FnOnce(&T) -> usize,
    ) -> Result<T, ws::StorageError> {
        if let Self::Workspace {
            session: Some(session),
            ..
        } = self
        {
            match &result {
                Ok(value) => session.note_read(read(value)),
                Err(error) => session.note_failure(error),
            }
        }
        result.map_err(ws_error)
    }
}

fn ws_failure(path: &str, failure: ws::Failure) -> ws::StorageError {
    ws::StorageError {
        path: path.to_owned(),
        failure,
    }
}

const fn ws_limit(limit: QuotaLimit) -> ws::QuotaLimit {
    match limit {
        QuotaLimit::FileBytes => ws::QuotaLimit::FileBytes,
        QuotaLimit::PoolBytes => ws::QuotaLimit::PoolBytes,
        QuotaLimit::PoolFiles => ws::QuotaLimit::PoolFiles,
        QuotaLimit::TotalBytes | QuotaLimit::ReclaimBudgetBytes => ws::QuotaLimit::TotalBytes,
        QuotaLimit::FreeDisk => ws::QuotaLimit::FreeDisk,
    }
}

fn ws_error(error: WorkspaceError) -> ws::StorageError {
    use dekopon_storage_host::Failure;
    ws::StorageError {
        path: error.path,
        failure: match error.failure {
            Failure::NotFound => ws::Failure::NotFound,
            Failure::AlreadyExists => ws::Failure::AlreadyExists,
            Failure::Changed => ws::Failure::Changed,
            Failure::InvalidPath => ws::Failure::InvalidPath,
            Failure::NameTooLong => ws::Failure::NameTooLong,
            Failure::NotADirectory => ws::Failure::NotADirectory,
            Failure::IsADirectory => ws::Failure::IsADirectory,
            Failure::NotEmpty => ws::Failure::NotEmpty,
            Failure::PermissionDenied => ws::Failure::PermissionDenied,
            Failure::QuotaExceeded(refusal) => ws::Failure::QuotaExceeded(ws::QuotaRefusal {
                limit: ws_limit(refusal.limit),
                used: refusal.used,
                cap: refusal.cap,
                requested: refusal.requested,
            }),
            Failure::Closed => ws::Failure::Closed,
            Failure::Io => ws::Failure::Io,
        },
    }
}

fn ws_stat(stat: dekopon_storage_host::EntryStat) -> ws::EntryStat {
    ws::EntryStat {
        kind: match stat.kind {
            dekopon_storage_host::EntryKind::File => ws::EntryKind::File,
            dekopon_storage_host::EntryKind::Directory => ws::EntryKind::Directory,
        },
        size: stat.size,
        modified_ms: stat.modified_ms,
    }
}

pub(super) fn offload_storage<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> dekopon_concurrency::Offload<T> {
    let trace = dekopon_concurrency::OffloadTrace::capture(Some(tracing::Span::current()));
    offload(move || trace.in_scope(work))
}

async fn blocking<T: Send + 'static>(
    path: &str,
    work: impl FnOnce() -> Result<T, WorkspaceError> + Send + 'static,
) -> Result<T, WorkspaceError> {
    offload_storage(work)
        .await
        .unwrap_or_else(|_| Err(WorkspaceError::at(path, dekopon_storage_host::Failure::Io)))
}

impl ws::HostFile for StoreState {
    async fn read_at(
        &mut self,
        file: Resource<WorkspaceFileResource>,
        offset: u64,
        max_bytes: u32,
    ) -> wasmtime::Result<Result<Vec<u8>, ws::StorageError>> {
        let file = Arc::clone(&self.table.get(&file)?.file);
        let allowed = match self.storage.charge("", Charge::Read(max_bytes)) {
            Ok(allowed) => allowed,
            Err(error) => return Ok(Err(error)),
        };
        let read = blocking("", move || file.read_at(offset, allowed)).await;
        Ok(self.storage.settle(read, Vec::len))
    }

    async fn stat(
        &mut self,
        file: Resource<WorkspaceFileResource>,
    ) -> wasmtime::Result<Result<ws::EntryStat, ws::StorageError>> {
        let file = Arc::clone(&self.table.get(&file)?.file);
        if let Err(error) = self.storage.charge("", Charge::Call) {
            return Ok(Err(error));
        }
        let stat = blocking("", move || file.stat()).await;
        Ok(self.storage.settle(stat, |_| 0).map(ws_stat))
    }

    async fn drop(&mut self, file: Resource<WorkspaceFileResource>) -> wasmtime::Result<()> {
        self.table.delete(file)?;
        Ok(())
    }
}

enum Held {
    Any,
    Absent,
    Unchanged(Arc<WorkspaceFile>),
}

impl Held {
    fn borrow(&self) -> Expect<'_> {
        match self {
            Self::Any => Expect::Any,
            Self::Absent => Expect::Absent,
            Self::Unchanged(file) => Expect::Unchanged(file),
        }
    }
}

enum Request {
    Directory(String),
    Write(String, Vec<u8>, Held),
    Remove(String, Option<Arc<WorkspaceFile>>),
    Prune(String),
}

impl Request {
    fn borrow(&self) -> Op<'_> {
        match self {
            Self::Directory(path) => Op::CreateDirectory(path),
            Self::Write(path, bytes, expect) => Op::Write {
                path,
                bytes,
                expect: expect.borrow(),
            },
            Self::Remove(path, unchanged) => Op::Remove {
                path,
                unchanged: unchanged.as_deref(),
            },
            Self::Prune(path) => Op::PruneDirectory(path),
        }
    }
}

impl StoreState {
    fn held(&self, expect: ws::Expect) -> wasmtime::Result<Held> {
        Ok(match expect {
            ws::Expect::Any => Held::Any,
            ws::Expect::Absent => Held::Absent,
            ws::Expect::Unchanged(file) => {
                Held::Unchanged(Arc::clone(&self.table.get(&file)?.file))
            }
        })
    }

    fn take_staged(
        &mut self,
        staged: &Resource<StagedFileResource>,
    ) -> wasmtime::Result<Result<StagedFile, ws::StorageError>> {
        Ok(self
            .table
            .get_mut(staged)?
            .staged
            .take()
            .ok_or_else(|| ws_failure("", ws::Failure::Closed)))
    }

    fn return_staged(
        &mut self,
        resource: &Resource<StagedFileResource>,
        staged: StagedFile,
    ) -> wasmtime::Result<()> {
        self.table.get_mut(resource)?.staged = Some(staged);
        Ok(())
    }

    async fn with_staged<T: Send + 'static>(
        &mut self,
        resource: &Resource<StagedFileResource>,
        charge: Charge,
        work: impl FnOnce(&mut StagedFile, u32) -> Result<T, WorkspaceError> + Send + 'static,
        read: impl FnOnce(&T) -> usize,
    ) -> wasmtime::Result<Result<T, ws::StorageError>> {
        let mut staged = match self.take_staged(resource)? {
            Ok(staged) => staged,
            Err(error) => return Ok(Err(error)),
        };
        let allowed = match self.storage.charge("", charge) {
            Ok(allowed) => allowed,
            Err(error) => {
                self.return_staged(resource, staged)?;
                return Ok(Err(error));
            }
        };
        let joined = offload_storage(move || {
            let result = work(&mut staged, allowed);
            (staged, result)
        })
        .await;
        let Ok((staged, result)) = joined else {
            return Ok(Err(ws_failure("", ws::Failure::Io)));
        };
        self.return_staged(resource, staged)?;
        Ok(self.storage.settle(result, read))
    }
}

impl ws::HostStagedFile for StoreState {
    async fn write_at(
        &mut self,
        staged: Resource<StagedFileResource>,
        offset: u64,
        bytes: Vec<u8>,
    ) -> wasmtime::Result<Result<(), ws::StorageError>> {
        let charge = Charge::Write(bytes.len());
        self.with_staged(
            &staged,
            charge,
            move |file, _| file.write_at(offset, &bytes),
            |()| 0,
        )
        .await
    }

    async fn read_at(
        &mut self,
        staged: Resource<StagedFileResource>,
        offset: u64,
        max_bytes: u32,
    ) -> wasmtime::Result<Result<Vec<u8>, ws::StorageError>> {
        self.with_staged(
            &staged,
            Charge::Read(max_bytes),
            move |file, allowed| file.read_at(offset, allowed),
            Vec::len,
        )
        .await
    }

    async fn stat(
        &mut self,
        staged: Resource<StagedFileResource>,
    ) -> wasmtime::Result<Result<ws::EntryStat, ws::StorageError>> {
        Ok(self
            .with_staged(&staged, Charge::Call, |file, _| file.stat(), |_| 0)
            .await?
            .map(ws_stat))
    }

    async fn publish(
        &mut self,
        staged: Resource<StagedFileResource>,
    ) -> wasmtime::Result<Result<(), ws::StorageError>> {
        let file = match self.take_staged(&staged)? {
            Ok(file) => file,
            Err(error) => return Ok(Err(error)),
        };
        if let Err(error) = self.storage.charge("", Charge::Mutate) {
            drop(offload(move || drop(file)).await);
            return Ok(Err(error));
        }
        Ok(self
            .storage
            .workspace(move |session| session.publish(file).map_err(Into::into))
            .await)
    }

    async fn commit(
        &mut self,
        staged: Resource<StagedFileResource>,
        expect: ws::Expect,
    ) -> wasmtime::Result<Result<(), ws::StorageError>> {
        let held = self.held(expect)?;
        let file = match self.take_staged(&staged)? {
            Ok(file) => file,
            Err(error) => return Ok(Err(error)),
        };
        match self
            .storage
            .workspace(move |session| Ok(session.commit(file, held.borrow())))
            .await
        {
            Err(error) => Ok(Err(error)),
            Ok(Ok(())) => Ok(Ok(())),
            Ok(Err(refused)) => {
                self.return_staged(&staged, refused.file)?;
                Ok(Err(self.storage.workspace_error(refused.error)))
            }
        }
    }

    async fn discard(&mut self, staged: Resource<StagedFileResource>) -> wasmtime::Result<()> {
        if let Some(file) = self.table.get_mut(&staged)?.staged.take() {
            drop(offload(move || file.discard()).await);
        }
        Ok(())
    }

    async fn drop(&mut self, staged: Resource<StagedFileResource>) -> wasmtime::Result<()> {
        if let Some(file) = self.table.delete(staged)?.staged {
            drop(offload(move || drop(file)).await);
        }
        Ok(())
    }
}

impl ws::Host for StoreState {
    async fn open(
        &mut self,
        path: String,
    ) -> wasmtime::Result<Result<Resource<WorkspaceFileResource>, ws::StorageError>> {
        let opened = self
            .storage
            .path_call(path, Charge::Call, |session, path| session.open(path))
            .await;
        Ok(match opened {
            Ok(file) => Ok(self.table.push(WorkspaceFileResource {
                file: Arc::new(file),
            })?),
            Err(error) => Err(error),
        })
    }

    async fn stage(
        &mut self,
        path: String,
        start: ws::StageFrom,
    ) -> wasmtime::Result<Result<Resource<StagedFileResource>, ws::StorageError>> {
        let from = match start {
            ws::StageFrom::Empty => dekopon_storage_host::StageFrom::Empty,
            ws::StageFrom::Current => dekopon_storage_host::StageFrom::Current,
        };
        let staged = self
            .storage
            .path_call(path, Charge::Mutate, move |session, path| {
                session.stage(path, from)
            })
            .await;
        Ok(match staged {
            Ok(staged) => Ok(self.table.push(StagedFileResource {
                staged: Some(staged),
            })?),
            Err(error) => Err(error),
        })
    }

    async fn queue(&mut self, ops: Vec<ws::Op>) -> wasmtime::Result<Result<(), ws::StorageError>> {
        let mut requests = Vec::with_capacity(ops.len());
        for op in ops {
            requests.push(match op {
                ws::Op::CreateDirectory(path) => Request::Directory(path),
                ws::Op::Write(write) => {
                    Request::Write(write.path, write.bytes, self.held(write.expect)?)
                }
                ws::Op::Remove(remove) => Request::Remove(
                    remove.path,
                    match remove.unchanged {
                        Some(file) => Some(Arc::clone(&self.table.get(&file)?.file)),
                        None => None,
                    },
                ),
                ws::Op::PruneDirectory(path) => Request::Prune(path),
            });
        }
        Ok(self
            .storage
            .workspace(move |session| {
                session.queue(&requests.iter().map(Request::borrow).collect::<Vec<_>>())
            })
            .await)
    }

    async fn stat(
        &mut self,
        path: String,
    ) -> wasmtime::Result<Result<Option<ws::EntryStat>, ws::StorageError>> {
        Ok(self
            .storage
            .path_call(path, Charge::Call, |session, path| session.stat(path))
            .await
            .map(|stat| stat.map(ws_stat)))
    }

    async fn list(
        &mut self,
        dir: String,
        cursor: Option<String>,
        max_entries: u32,
    ) -> wasmtime::Result<Result<ws::Listing, ws::StorageError>> {
        Ok(self
            .storage
            .path_call(dir, Charge::Call, move |session, dir| {
                session.list(dir, cursor.as_deref(), max_entries)
            })
            .await
            .map(|listing| ws::Listing {
                entries: listing
                    .entries
                    .into_iter()
                    .map(|entry| ws::DirEntry {
                        name: entry.name,
                        stat: ws_stat(entry.stat),
                    })
                    .collect(),
                next_cursor: listing.next_cursor,
            }))
    }

    async fn create_directory(
        &mut self,
        path: String,
    ) -> wasmtime::Result<Result<(), ws::StorageError>> {
        Ok(self
            .storage
            .path_call(path, Charge::Mutate, move |session, path| {
                session.create_directory(path)
            })
            .await)
    }

    async fn remove(&mut self, path: String) -> wasmtime::Result<Result<(), ws::StorageError>> {
        Ok(self
            .storage
            .path_call(path, Charge::Mutate, move |session, path| {
                session.remove(path)
            })
            .await)
    }

    async fn rename(
        &mut self,
        from: String,
        to: String,
    ) -> wasmtime::Result<Result<(), ws::StorageError>> {
        Ok(self
            .storage
            .path_call(from, Charge::Mutate, move |session, from| {
                session.rename(from, &to)
            })
            .await)
    }

    async fn usage(&mut self) -> wasmtime::Result<ws::PoolUsage> {
        let usage = self
            .storage
            .path_call(String::new(), Charge::Call, |session, _| {
                Ok(session.pool().usage())
            })
            .await
            .ok();
        Ok(usage.map_or(
            ws::PoolUsage {
                used_bytes: 0,
                max_bytes: 0,
                files: 0,
                max_files: 0,
                max_file_bytes: 0,
                max_call_bytes: 0,
                broker_headroom_bytes: 0,
                headroom_bytes: 0,
                limiting: ws::QuotaLimit::PoolBytes,
            },
            |usage| ws::PoolUsage {
                used_bytes: usage.used_bytes,
                max_bytes: usage.max_bytes,
                files: usage.files,
                max_files: usage.max_files,
                max_file_bytes: usage.max_file_bytes,
                max_call_bytes: usage.max_call_bytes,
                broker_headroom_bytes: usage.broker_headroom_bytes,
                headroom_bytes: usage.headroom_bytes,
                limiting: ws_limit(usage.limiting),
            },
        ))
    }
}

pub(crate) fn new_table() -> ResourceTable {
    ResourceTable::new()
}

mod namespace;

fn terminal(error: &StorageHostError) -> bool {
    !matches!(
        error,
        StorageHostError::NotFound
            | StorageHostError::AlreadyExists
            | StorageHostError::InvalidName
            | StorageHostError::InvalidArgument
            | StorageHostError::Busy
    )
}
#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use dekopon_capability::{StorageAccess, StorageInterface, StorageScope};
    use dekopon_storage_host::{
        OpenOptions, StorageBounds, StorageGrantRequest, StorageHost, StorageHostError,
        StorageLimits,
    };

    use super::StorageState;

    fn request(invocation: &str) -> StorageGrantRequest {
        StorageGrantRequest::new(
            invocation.parse().expect("invocation"),
            "storage-probe.run".parse().expect("capability"),
            "storage-probe".parse().expect("provider"),
            StorageInterface::DurableFiles,
            StorageAccess::ReadWrite,
            StorageScope::SharedConversation,
            "provider-test".parse().expect("agent"),
            "slack",
            "probe-transport",
            "c0123abc",
            "c0123abc:1712345678.000100",
        )
    }

    #[tokio::test]
    async fn only_successful_changes_count_as_saved_when_an_open_is_refused() {
        use dekopon_storage_host::StorageLimit;
        let dir = tempfile::tempdir().unwrap();
        let host = StorageHost::open(
            dir.path().canonicalize().unwrap().join("root"),
            StorageLimits {
                max_open_handles: 1,
                max_file_bytes: 4,
                ..StorageLimits::default()
            },
        )
        .unwrap();
        let open = |transaction: &mut dekopon_storage_host::StorageHandle| {
            transaction.vfs_open(
                "a.db",
                OpenOptions {
                    write: true,
                    create: true,
                    ..OpenOptions::default()
                },
            )
        };
        let mut seed = host.begin(host.grant(request("seed")).unwrap()).unwrap();
        let file = open(&mut seed).unwrap();
        seed.vfs_close(file).unwrap();
        seed.commit().unwrap();
        let mut state =
            StorageState::active(host.begin(host.grant(request("write")).unwrap()).unwrap());
        let file = state.call(open).await.unwrap();
        state
            .call(move |store| store.vfs_write_at(file, 0, b"large"))
            .await
            .unwrap_err();
        assert_eq!(
            state.violation(),
            Some(crate::StorageRejection::Limit {
                limit: StorageLimit::FileBytes(4),
                saved: false
            })
        );
        state
            .call(move |store| store.vfs_write_at(file, 0, b"kept"))
            .await
            .unwrap();
        state.call(open).await.unwrap_err();
        assert_eq!(
            state.violation(),
            Some(crate::StorageRejection::Limit {
                limit: StorageLimit::OpenFiles,
                saved: true
            })
        );
        state.finish(false).await.unwrap();
    }

    #[tokio::test]
    async fn a_terminal_storage_call_logs_the_disk_error_before_classification() {
        use tracing_subscriber::prelude::*;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let host = StorageHost::open(root.join("root"), StorageLimits::default()).unwrap();
        let transaction = host
            .begin(host.grant(request("io-failure")).unwrap())
            .unwrap();
        let mut state = StorageState::active(transaction);
        let capture = dekopon_test_support::CaptureLayer::new();
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(tracing_subscriber::filter::LevelFilter::INFO)
                .with(capture.clone()),
        );
        let path = root.join("private-name");
        let result = state
            .call(move |_| {
                std::fs::File::open(&path)
                    .map_err(|source| StorageHostError::RootIo { path, source })
            })
            .await;
        assert!(matches!(result, Err(StorageHostError::RootIo { .. })));
        assert_eq!(
            state.violation(),
            Some(crate::StorageRejection::Class(
                dekopon_storage_host::StorageFailureClass::Io
            ))
        );
        let events = capture.events_where("dekopon_storage_host", &[("error.kind", "NotFound")]);
        assert_eq!(events.len(), 1);
        assert!(!capture.text().contains("private-name"));
        state.finish(false).await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn finalization_budget_includes_draining_an_already_started_host_job() {
        let directory = tempfile::tempdir().expect("storage directory");
        let directory = directory
            .path()
            .canonicalize()
            .expect("canonical directory");
        let root = directory.join("root");
        let host = StorageHost::open_with_bounds(
            &root,
            StorageLimits::default(),
            StorageBounds {
                finalization_budget: Duration::from_millis(30),
                ..StorageBounds::default()
            },
        )
        .expect("host");
        let mut transaction = host
            .begin(host.grant(request("drain-budget")).expect("grant"))
            .expect("transaction");
        let file = transaction
            .vfs_open(
                "turns.db",
                OpenOptions {
                    write: true,
                    create: true,
                    ..OpenOptions::default()
                },
            )
            .expect("open");
        transaction
            .vfs_write_at(file, 0, b"provisional")
            .expect("provisional write");
        let mut state = StorageState::active(transaction);
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        assert!(
            tokio::time::timeout(
                Duration::from_millis(5),
                state.call(move |_transaction| {
                    started_tx.send(()).expect("test is listening");
                    std::thread::sleep(Duration::from_millis(100));
                    Ok(())
                }),
            )
            .await
            .is_err(),
            "the host-call future should be cancelled while its blocking job drains"
        );
        started_rx
            .recv()
            .expect("the orphaned job holds the transaction");
        let started = Instant::now();
        assert!(matches!(
            state.finish(true).await,
            Err(StorageHostError::Timeout)
        ));
        assert!(started.elapsed() >= Duration::from_millis(70));

        let mut reader = host
            .begin(
                host.grant(request("drain-budget-read"))
                    .expect("read grant"),
            )
            .expect("reader");
        let file = reader
            .vfs_open(
                "turns.db",
                OpenOptions {
                    read: true,
                    ..OpenOptions::default()
                },
            )
            .expect("persisted file");
        assert_eq!(
            reader.vfs_read_at(file, 0, 1024).expect("persisted bytes"),
            b"provisional"
        );
        reader.vfs_close(file).expect("close");
        reader.finish_read().expect("finish reader");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelling_a_host_call_drains_its_blocking_job_before_releasing_the_lease() {
        let directory = tempfile::tempdir().expect("storage directory");
        let directory = directory
            .path()
            .canonicalize()
            .expect("canonical directory");
        let root = directory.join("root");
        let host = StorageHost::open_with_bounds(
            &root,
            StorageLimits::default(),
            StorageBounds {
                lock_timeout: Duration::from_secs(1),
                ..StorageBounds::default()
            },
        )
        .expect("host");
        let transaction = host
            .begin(host.grant(request("cancel-held")).expect("grant"))
            .expect("transaction");
        let (started_send, started_receive) = tokio::sync::oneshot::channel();
        let operation = tokio::spawn(async move {
            let mut state = StorageState::active(transaction);
            state
                .call(move |_transaction| {
                    #[allow(
                        clippy::let_underscore_must_use,
                        reason = "the oneshot only unblocks the test below; a dropped receiver \
                                  means the test already failed on `started_receive`"
                    )]
                    let _ = started_send.send(());
                    std::thread::sleep(Duration::from_millis(150));
                    Ok(())
                })
                .await
        });
        started_receive.await.expect("blocking operation started");
        operation.abort();

        let competing_host = host.clone();
        let competing =
            tokio::task::spawn_blocking(move || competing_host.grant(request("cancel-competing")));
        assert!(
            tokio::time::timeout(Duration::from_millis(40), competing)
                .await
                .is_err(),
            "cancellation released a lease while its native job was still running"
        );
        tokio::time::sleep(Duration::from_millis(180)).await;
        let followup_host = host.clone();
        let followup =
            tokio::task::spawn_blocking(move || followup_host.grant(request("cancel-followup")));
        tokio::time::timeout(Duration::from_secs(2), followup)
            .await
            .expect("drained job retained the lease forever")
            .expect("blocking task")
            .expect("followup grant");
    }
}

#[cfg(test)]
mod workspace_tests {
    use std::{path::PathBuf, time::Duration};

    use dekopon_capability::{
        ConversationLevel, StorageAccess, StorageInterface, StorageIsolation, StorageScope,
    };
    use dekopon_storage_host::{StorageBounds, StorageGrantRequest, StorageHost, StorageLimits};
    use wasmtime::component::Resource;

    use super::{StorageState, Transaction, ws};
    use crate::bindings::dekopon::storage::durable_files;
    use crate::{
        BrokerHostLimits, BrokerHostOptions, Runtime, StorageRejection, StoreState,
        clock::ClockState, http::HttpState, settings::SettingsState,
    };
    use ws::{Host as _, HostStagedFile as _};

    struct Fixture {
        _directory: tempfile::TempDir,
        host: StorageHost,
    }

    impl Fixture {
        fn new() -> Self {
            let directory = tempfile::tempdir().expect("storage directory");
            let root: PathBuf = directory
                .path()
                .canonicalize()
                .expect("canonical directory")
                .join("root");
            let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
            Self {
                _directory: directory,
                host,
            }
        }

        fn state(&self, access: StorageAccess) -> StoreState {
            let request = StorageGrantRequest::new(
                "workspace-glue".parse().expect("invocation"),
                "fs.put".parse().expect("capability"),
                "provider-fs".parse().expect("provider"),
                StorageInterface::Workspace,
                access,
                StorageScope::SharedConversation,
                "ergo".parse().expect("agent"),
                "slack",
                "scientist-slack",
                "c0cdh8pfhkk",
                "unused",
            )
            .with_workspace(
                ConversationLevel::Thread,
                StorageIsolation::Shared,
                Some("1765100000.000100".to_owned()),
            );
            let session = self
                .host
                .begin_workspace(self.host.grant(request).expect("grant"))
                .expect("session");
            let runtime = Runtime::new(BrokerHostLimits::default(), &BrokerHostOptions::default())
                .expect("runtime");
            let http =
                HttpState::describe(runtime.http_ceilings(), Duration::from_secs(5)).expect("http");
            runtime
                .store_for_provider(
                    "provider-fs",
                    http,
                    StorageState::granted(Some(Transaction::Workspace(Box::new(session)))),
                    ClockState::invoke(None),
                    SettingsState::invoke(None),
                )
                .expect("store")
                .into_data()
        }

        async fn read(&self, path: &str) -> Option<Vec<u8>> {
            let mut state = self.state(StorageAccess::ReadOnly);
            let file = state.open(path.to_owned()).await.expect("host").ok()?;
            Some(
                ws::HostFile::read_at(&mut state, file, 0, 1024)
                    .await
                    .expect("host")
                    .expect("read"),
            )
        }
    }

    async fn stage(
        state: &mut StoreState,
        path: &str,
        bytes: &[u8],
    ) -> Resource<super::StagedFileResource> {
        let staged = state
            .stage(path.to_owned(), ws::StageFrom::Empty)
            .await
            .expect("host")
            .expect("stage");
        let rep = staged.rep();
        state
            .write_at(staged, 0, bytes.to_vec())
            .await
            .expect("host")
            .expect("write");
        Resource::new_own(rep)
    }

    async fn commit(state: &mut StoreState, path: &str, bytes: &[u8]) {
        let staged = stage(state, path, bytes).await;
        state
            .commit(staged, ws::Expect::Any)
            .await
            .expect("host")
            .expect("commit");
    }

    #[tokio::test]
    async fn a_commit_publishes_only_when_the_invocation_succeeds_without_a_violation() {
        let fixture = Fixture::new();
        let mut seed = fixture.state(StorageAccess::ReadWrite);
        commit(&mut seed, "f", b"old").await;
        seed.storage.finish(true).await.expect("seed");

        let mut failed = fixture.state(StorageAccess::ReadWrite);
        commit(&mut failed, "f", b"failed").await;
        failed.storage.finish(false).await.expect("finish");
        assert_eq!(fixture.read("f").await.as_deref(), Some(&b"old"[..]));

        let mut violated = fixture.state(StorageAccess::ReadWrite);
        commit(&mut violated, "f", b"violated").await;
        assert!(
            durable_files::Host::stat(&mut violated, "turns.db".to_owned())
                .await
                .expect("host")
                .is_err()
        );
        assert_eq!(
            violated.storage.violation(),
            Some(StorageRejection::Interface)
        );
        violated.storage.finish(true).await.expect("finish");
        assert_eq!(fixture.read("f").await.as_deref(), Some(&b"old"[..]));

        let mut succeeded = fixture.state(StorageAccess::ReadWrite);
        commit(&mut succeeded, "f", b"new").await;
        assert_eq!(fixture.read("f").await.as_deref(), Some(&b"old"[..]));
        let evidence = succeeded.storage.finish(true).await.expect("finish");
        assert_eq!(evidence.map(|evidence| evidence.syncs), Some(0));
        assert!(matches!(
            succeeded.storage.finish(true).await,
            Err(dekopon_storage_host::StorageHostError::Corrupt {
                scope: "finalized-transaction",
                ..
            })
        ));
        assert_eq!(fixture.read("f").await.as_deref(), Some(&b"new"[..]));
    }

    #[tokio::test]
    async fn a_read_only_grant_refuses_every_write_and_changes_nothing() {
        let fixture = Fixture::new();
        let mut seed = fixture.state(StorageAccess::ReadWrite);
        commit(&mut seed, "f", b"kept").await;
        seed.storage.finish(true).await.expect("seed");

        let mut reader = fixture.state(StorageAccess::ReadOnly);
        let denied = |result: Result<(), ws::StorageError>| {
            matches!(
                result,
                Err(ws::StorageError {
                    failure: ws::Failure::PermissionDenied,
                    ..
                })
            )
        };
        assert!(denied(
            reader
                .stage("g".to_owned(), ws::StageFrom::Empty)
                .await
                .expect("host")
                .map(drop)
        ));
        assert!(denied(
            reader
                .queue(vec![ws::Op::CreateDirectory("d".to_owned())])
                .await
                .expect("host")
        ));
        assert!(denied(reader.remove("f".to_owned()).await.expect("host")));
        assert!(denied(
            reader
                .rename("f".to_owned(), "g".to_owned())
                .await
                .expect("host")
        ));
        assert!(denied(
            reader.create_directory("d".to_owned()).await.expect("host")
        ));
        assert_eq!(reader.storage.violation(), None);
        reader.storage.finish(true).await.expect("finish");
        assert_eq!(fixture.read("f").await.as_deref(), Some(&b"kept"[..]));
        for path in ["g", "d"] {
            let mut probe = fixture.state(StorageAccess::ReadOnly);
            assert!(
                ws::Host::stat(&mut probe, path.to_owned())
                    .await
                    .expect("host")
                    .expect("stat")
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn one_run_reads_and_writes_past_the_former_run_limits() {
        const CALLS: u64 = 2_100;
        const CHUNK: usize = 8 * 1024 + 1;
        let fixture = Fixture::new();
        let mut state = fixture.state(StorageAccess::ReadWrite);
        let staged = stage(&mut state, "clone", b"").await.rep();
        for index in 0..CALLS {
            state
                .write_at(
                    Resource::new_own(staged),
                    index * CHUNK as u64,
                    vec![7; CHUNK],
                )
                .await
                .expect("host")
                .expect("write");
        }
        for index in 0..CALLS {
            let read = ws::HostStagedFile::read_at(
                &mut state,
                Resource::new_own(staged),
                index * CHUNK as u64,
                u32::try_from(CHUNK).expect("fits"),
            )
            .await
            .expect("host")
            .expect("read");
            assert_eq!(read.len(), CHUNK);
        }
        state
            .commit(Resource::new_own(staged), ws::Expect::Any)
            .await
            .expect("host")
            .expect("commit");
        let evidence = state
            .storage
            .finish(true)
            .await
            .expect("finish")
            .expect("evidence");
        let bytes = CALLS * CHUNK as u64;
        assert!(bytes > 16 * 1024 * 1024 && evidence.operations > 4_096);
        assert_eq!(evidence.read_bytes, bytes);
        assert_eq!(evidence.write_bytes, bytes + "clone".len() as u64);
        assert_eq!(fixture.read("clone").await, Some(vec![7; 1024]));
    }

    #[tokio::test]
    async fn a_staged_read_spends_the_read_budget_like_a_committed_one() {
        let fixture = Fixture::new();
        let per_call = StorageBounds::default().read_bytes_per_call;
        let mut state = fixture.state(StorageAccess::ReadWrite);
        let bytes = vec![7_u8; usize::try_from(per_call).expect("fits") * 2];
        let staged = stage(&mut state, "big", &bytes).await;
        let read = ws::HostStagedFile::read_at(&mut state, staged, 0, u32::MAX)
            .await
            .expect("host")
            .expect("read");
        assert_eq!(read.len() as u64, per_call);
        let evidence = state
            .storage
            .finish(false)
            .await
            .expect("finish")
            .expect("evidence");
        assert_eq!(evidence.read_bytes, per_call);
    }
}
