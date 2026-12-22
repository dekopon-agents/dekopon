use dekopon_sync::Mutex;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use dekopon_core::CallUsage;
use dekopon_storage_host::{
    CommitFilesError, Durability, FileStat, FileWrite, OpenOptions, Pool, QuotaLimit, StagedFile,
    StorageEvidence, StorageHandle, StorageHostError, WorkspaceError, WorkspaceFile,
    WorkspaceSession,
};
use dekopon_sync::offload;
use wasmtime::component::{Resource, ResourceTable};

use crate::{StorageRejection, StoreState, bindings};

use bindings::dekopon::storage::{durable_files as durable, jsonl, workspace as ws};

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
pub struct CommitHold {
    pub held: tokio::sync::oneshot::Sender<Option<CallUsage>>,
    pub write: tokio::sync::oneshot::Receiver<dekopon_broker_protocol::HeldWrite>,
}

pub(crate) enum Settled {
    Write(dekopon_broker_protocol::HeldWrite),
    Gone,
    Expired,
}

impl CommitHold {
    pub(crate) async fn wait(self, usage: Option<CallUsage>, remaining: Duration) -> Settled {
        if remaining.is_zero() {
            return Settled::Expired;
        }
        let deadline = tokio::time::Instant::now().checked_add(remaining);
        if self.held.send(usage).is_err() {
            return Settled::Gone;
        }
        let decision = match deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, self.write).await {
                // A ready write wins Tokio's timeout race even when the deadline already passed.
                Ok(decision) if tokio::time::Instant::now() < deadline => decision,
                Ok(_) | Err(_) => return Settled::Expired,
            },
            None => self.write.await,
        };
        match decision {
            Ok(write) => Settled::Write(write),
            Err(_) => Settled::Gone,
        }
    }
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
    pub(crate) fn holds_commits(&self) -> bool {
        match self {
            Self::Workspace {
                session, violation, ..
            } => {
                violation.is_none()
                    && session
                        .as_ref()
                        .is_some_and(|session| session.has_commits())
            }
            Self::Disabled { .. } | Self::Active { .. } => false,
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
                .ok_or(StorageHostError::corrupt("finalized-transaction"))?;
            operation(transaction)
        })
        .await
        {
            Ok(result) => result,
            // A worker panic or cancellation must still pass through the terminal-state path below;
            // returning early would let the guest report success despite the failure.
            Err(_) => Err(StorageHostError::Io),
        };
        if let Err(error) = &result
            && terminal(error)
            && let Self::Active { violation, .. } = self
        {
            error.trace_io_failure();
            *violation = Some(StorageRejection::Class(error.class()));
        }
        result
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

    fn charge(&mut self, path: &str, charge: Charge) -> Result<(Arc<Pool>, u32), ws::StorageError> {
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
            Charge::Read(max_bytes) => session.charge_read(max_bytes),
            Charge::Write(bytes) => session.charge_write(bytes).map(|()| 0),
            Charge::Mutate | Charge::Call => session.charge_call().map(|()| 0),
        };
        match charged {
            Ok(allowed) => Ok((session.pool(), allowed)),
            Err(error) => {
                *violation = Some(StorageRejection::Class(error.class()));
                Err(ws_failure(path, ws::Failure::Io))
            }
        }
    }

    // The session leaves its slot for the blocking work and returns to it after; a worker panic
    // leaves the slot empty, so `finish` fails the invocation instead of publishing.
    async fn commit_files(&mut self, files: Vec<FileWrite>) -> Result<(), ws::StorageError> {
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
        let (mut session, result) = offload_storage(move || {
            let result = session.commit_files(&files);
            (session, result)
        })
        .await
        .map_err(|error| {
            dekopon_core::warn_event!(
                event: "storage_commit_files_worker_failed",
                class: dekopon_core::TaskOutcome::from(error).category()
            );
            ws_failure("", ws::Failure::Io)
        })?;
        let result = match result {
            Ok(()) => Ok(()),
            Err(CommitFilesError::Limit(error)) => {
                *violation = Some(StorageRejection::Class(error.class()));
                Err(ws_failure("", ws::Failure::Io))
            }
            Err(CommitFilesError::Entry(error)) => {
                session.note_failure(&error);
                Err(ws_error(error))
            }
        };
        *slot = Some(session);
        result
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
        QuotaLimit::TotalBytes => ws::QuotaLimit::TotalBytes,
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
) -> dekopon_sync::Offload<T> {
    let trace = dekopon_sync::OffloadTrace::capture(Some(tracing::Span::current()));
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
            Ok((_, allowed)) => allowed,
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

impl StoreState {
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
            Ok((_, allowed)) => allowed,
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
        let published = blocking("", move || file.publish()).await;
        Ok(self.storage.settle(published, |()| 0))
    }

    async fn commit(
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
        if let StorageState::Workspace {
            session: Some(session),
            ..
        } = &mut self.storage
        {
            session.commit(file);
        }
        Ok(Ok(()))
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
        let pool = match self.storage.charge(&path, Charge::Call) {
            Ok((pool, _)) => pool,
            Err(error) => return Ok(Err(error)),
        };
        let at = path.clone();
        let opened = blocking(&at, move || pool.open(&path)).await;
        let opened = self.storage.settle(opened, |_| 0);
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
        let pool = match self.storage.charge(&path, Charge::Mutate) {
            Ok((pool, _)) => pool,
            Err(error) => return Ok(Err(error)),
        };
        let from = match start {
            ws::StageFrom::Empty => dekopon_storage_host::StageFrom::Empty,
            ws::StageFrom::Current => dekopon_storage_host::StageFrom::Current,
        };
        let at = path.clone();
        let staged = blocking(&at, move || pool.stage(&path, from)).await;
        Ok(match self.storage.settle(staged, |_| 0) {
            Ok(staged) => Ok(self.table.push(StagedFileResource {
                staged: Some(staged),
            })?),
            Err(error) => Err(error),
        })
    }

    async fn commit_files(
        &mut self,
        files: Vec<ws::FileWrite>,
    ) -> wasmtime::Result<Result<(), ws::StorageError>> {
        let files = files
            .into_iter()
            .map(|file| FileWrite {
                path: file.path,
                bytes: file.bytes,
            })
            .collect();
        Ok(self.storage.commit_files(files).await)
    }

    async fn stat(
        &mut self,
        path: String,
    ) -> wasmtime::Result<Result<Option<ws::EntryStat>, ws::StorageError>> {
        let pool = match self.storage.charge(&path, Charge::Call) {
            Ok((pool, _)) => pool,
            Err(error) => return Ok(Err(error)),
        };
        let at = path.clone();
        let stat = blocking(&at, move || pool.stat(&path)).await;
        Ok(self
            .storage
            .settle(stat, |_| 0)
            .map(|stat| stat.map(ws_stat)))
    }

    async fn list(
        &mut self,
        dir: String,
        cursor: Option<String>,
        max_entries: u32,
    ) -> wasmtime::Result<Result<ws::Listing, ws::StorageError>> {
        let pool = match self.storage.charge(&dir, Charge::Call) {
            Ok((pool, _)) => pool,
            Err(error) => return Ok(Err(error)),
        };
        let at = dir.clone();
        let listing = blocking(&at, move || pool.list(&dir, cursor.as_deref(), max_entries)).await;
        Ok(self
            .storage
            .settle(listing, |_| 0)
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
        let pool = match self.storage.charge(&path, Charge::Mutate) {
            Ok((pool, _)) => pool,
            Err(error) => return Ok(Err(error)),
        };
        let at = path.clone();
        let created = blocking(&at, move || pool.create_directory(&path)).await;
        Ok(self.storage.settle(created, |()| 0))
    }

    async fn remove(&mut self, path: String) -> wasmtime::Result<Result<(), ws::StorageError>> {
        let pool = match self.storage.charge(&path, Charge::Mutate) {
            Ok((pool, _)) => pool,
            Err(error) => return Ok(Err(error)),
        };
        let at = path.clone();
        let removed = blocking(&at, move || pool.remove(&path)).await;
        Ok(self.storage.settle(removed, |()| 0))
    }

    async fn rename(
        &mut self,
        from: String,
        to: String,
    ) -> wasmtime::Result<Result<(), ws::StorageError>> {
        let pool = match self.storage.charge(&from, Charge::Mutate) {
            Ok((pool, _)) => pool,
            Err(error) => return Ok(Err(error)),
        };
        let at = from.clone();
        let renamed = blocking(&at, move || pool.rename(&from, &to)).await;
        Ok(self.storage.settle(renamed, |()| 0))
    }

    async fn usage(&mut self) -> wasmtime::Result<ws::PoolUsage> {
        let pool = self
            .storage
            .charge("", Charge::Call)
            .ok()
            .map(|(pool, _)| pool);
        let usage = match pool {
            Some(pool) => offload(move || pool.usage()).await.ok(),
            None => None,
        };
        Ok(usage.map_or(
            ws::PoolUsage {
                used_bytes: 0,
                max_bytes: 0,
                files: 0,
                max_files: 0,
                max_file_bytes: 0,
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
                broker_headroom_bytes: usage.broker_headroom_bytes,
                headroom_bytes: usage.headroom_bytes,
                limiting: ws_limit(usage.limiting),
            },
        ))
    }
}

impl jsonl::Host for StoreState {
    async fn size(&mut self, name: String) -> wasmtime::Result<Result<u64, jsonl::StorageError>> {
        Ok(self
            .storage
            .call(move |tx| tx.jsonl_size(&name))
            .await
            .map_err(map_jsonl_error))
    }

    async fn read_chunk(
        &mut self,
        name: String,
        offset: u64,
        max_bytes: u32,
    ) -> wasmtime::Result<Result<jsonl::Chunk, jsonl::StorageError>> {
        Ok(self
            .storage
            .call(move |tx| tx.jsonl_read_chunk(&name, offset, max_bytes))
            .await
            .map(|chunk| jsonl::Chunk {
                bytes: chunk.bytes,
                next_offset: chunk.next_offset,
                eof: chunk.eof,
            })
            .map_err(map_jsonl_error))
    }

    async fn append(
        &mut self,
        name: String,
        expected_size: u64,
        record: Vec<u8>,
    ) -> wasmtime::Result<Result<u64, jsonl::StorageError>> {
        Ok(self
            .storage
            .call(move |tx| tx.jsonl_append(&name, expected_size, &record))
            .await
            .map_err(map_jsonl_error))
    }

    async fn replace(
        &mut self,
        name: String,
        expected_size: u64,
        contents: Vec<u8>,
    ) -> wasmtime::Result<Result<(), jsonl::StorageError>> {
        Ok(self
            .storage
            .call(move |tx| tx.jsonl_replace(&name, expected_size, &contents))
            .await
            .map_err(map_jsonl_error))
    }
}

impl durable::HostFile for StoreState {
    async fn read_at(
        &mut self,
        file: Resource<FileResource>,
        offset: u64,
        max_bytes: u32,
    ) -> wasmtime::Result<Result<Vec<u8>, durable::StorageError>> {
        let handle = self.table.get(&file)?.handle;
        Ok(self
            .storage
            .call(move |tx| tx.vfs_read_at(handle, offset, max_bytes))
            .await
            .map_err(map_durable_error))
    }

    async fn write_at(
        &mut self,
        file: Resource<FileResource>,
        offset: u64,
        bytes: Vec<u8>,
    ) -> wasmtime::Result<Result<(), durable::StorageError>> {
        let handle = self.table.get(&file)?.handle;
        Ok(self
            .storage
            .call(move |tx| tx.vfs_write_at(handle, offset, &bytes))
            .await
            .map_err(map_durable_error))
    }

    async fn size(
        &mut self,
        file: Resource<FileResource>,
    ) -> wasmtime::Result<Result<u64, durable::StorageError>> {
        let handle = self.table.get(&file)?.handle;
        Ok(self
            .storage
            .call(move |tx| tx.vfs_size(handle))
            .await
            .map_err(map_durable_error))
    }

    async fn truncate(
        &mut self,
        file: Resource<FileResource>,
        size: u64,
    ) -> wasmtime::Result<Result<(), durable::StorageError>> {
        let handle = self.table.get(&file)?.handle;
        Ok(self
            .storage
            .call(move |tx| tx.vfs_truncate(handle, size))
            .await
            .map_err(map_durable_error))
    }

    async fn sync(
        &mut self,
        file: Resource<FileResource>,
        mode: durable::Durability,
    ) -> wasmtime::Result<Result<(), durable::StorageError>> {
        let handle = self.table.get(&file)?.handle;
        Ok(self
            .storage
            .call(move |tx| tx.vfs_sync(handle, map_durability(mode)))
            .await
            .map_err(map_durable_error))
    }

    async fn drop(&mut self, file: Resource<FileResource>) -> wasmtime::Result<()> {
        let resource = self.table.delete(file)?;
        self.storage
            .call(move |tx| tx.vfs_close(resource.handle))
            .await
            .map_err(wasmtime::Error::new)
    }
}

impl durable::Host for StoreState {
    async fn open(
        &mut self,
        name: String,
        flags: durable::OpenFlags,
    ) -> wasmtime::Result<Result<Resource<FileResource>, durable::StorageError>> {
        let options = OpenOptions {
            read: flags.contains(durable::OpenFlags::READ),
            write: flags.contains(durable::OpenFlags::WRITE),
            create: flags.contains(durable::OpenFlags::CREATE),
            create_new: flags.contains(durable::OpenFlags::CREATE_NEW),
            delete_on_close: flags.contains(durable::OpenFlags::DELETE_ON_CLOSE),
        };
        let opened = self
            .storage
            .call(move |tx| tx.vfs_open(&name, options))
            .await;
        Ok(match opened {
            #[allow(
                clippy::map_err_ignore,
                reason = "`ResourceTable::push` fails only with `ResourceTableError::Full`, so the \
                          discarded value is single-valued and adds nothing to the guest's `Io`"
            )]
            Ok(handle) => self
                .table
                .push(FileResource { handle })
                .map_err(wasmtime::Error::new)
                .map_err(|_| durable::StorageError::Io),
            Err(error) => Err(map_durable_error(error)),
        })
    }

    async fn stat(
        &mut self,
        name: String,
    ) -> wasmtime::Result<Result<Option<durable::FileStat>, durable::StorageError>> {
        Ok(self
            .storage
            .call(move |tx| tx.vfs_stat(&name))
            .await
            .map(|value| value.map(map_stat))
            .map_err(map_durable_error))
    }

    async fn remove(
        &mut self,
        name: String,
        mode: durable::Durability,
    ) -> wasmtime::Result<Result<(), durable::StorageError>> {
        Ok(self
            .storage
            .call(move |tx| tx.vfs_remove(&name, map_durability(mode)))
            .await
            .map_err(map_durable_error))
    }

    async fn rename_atomic(
        &mut self,
        from: String,
        to: String,
        replace: bool,
        mode: durable::Durability,
    ) -> wasmtime::Result<Result<(), durable::StorageError>> {
        Ok(self
            .storage
            .call(move |tx| tx.vfs_rename_atomic(&from, &to, replace, map_durability(mode)))
            .await
            .map_err(map_durable_error))
    }

    async fn random_bytes(
        &mut self,
        length: u32,
    ) -> wasmtime::Result<Result<Vec<u8>, durable::StorageError>> {
        Ok(self
            .storage
            .call(move |tx| tx.vfs_random_bytes(length))
            .await
            .map_err(map_durable_error))
    }

    async fn monotonic_time_ns(&mut self) -> wasmtime::Result<Result<u64, durable::StorageError>> {
        Ok(self
            .storage
            .call(StorageHandle::vfs_monotonic_time_ns)
            .await
            .map_err(map_durable_error))
    }

    async fn wall_time_ms(&mut self) -> wasmtime::Result<Result<u64, durable::StorageError>> {
        Ok(self
            .storage
            .call(StorageHandle::vfs_wall_time_ms)
            .await
            .map_err(map_durable_error))
    }
}

pub(crate) fn new_table() -> ResourceTable {
    ResourceTable::new()
}

fn map_stat(stat: FileStat) -> durable::FileStat {
    durable::FileStat {
        size: stat.size,
        identity: stat.identity,
    }
}
fn map_durability(value: durable::Durability) -> Durability {
    match value {
        durable::Durability::Data => Durability::Data,
        durable::Durability::DataAndMetadata => Durability::DataAndMetadata,
        durable::Durability::Full => Durability::Full,
    }
}
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn map_jsonl_error(error: StorageHostError) -> jsonl::StorageError {
    match error {
        StorageHostError::NotFound => jsonl::StorageError::NotFound,
        StorageHostError::AlreadyExists => jsonl::StorageError::AlreadyExists,
        StorageHostError::InvalidName => jsonl::StorageError::InvalidName,
        StorageHostError::InvalidArgument => jsonl::StorageError::InvalidArgument,
        StorageHostError::PermissionDenied | StorageHostError::GrantHostMismatch => {
            jsonl::StorageError::PermissionDenied
        }
        StorageHostError::QuotaExceeded | StorageHostError::Arithmetic => {
            jsonl::StorageError::QuotaExceeded
        }
        StorageHostError::Busy => jsonl::StorageError::Busy,
        StorageHostError::Timeout => jsonl::StorageError::Timeout,
        StorageHostError::Unsupported => jsonl::StorageError::Unsupported,
        StorageHostError::Corrupt { .. } | StorageHostError::CorruptLayout { .. } => {
            jsonl::StorageError::Corrupt
        }
        _ => jsonl::StorageError::Io,
    }
}
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn map_durable_error(error: StorageHostError) -> durable::StorageError {
    match error {
        StorageHostError::NotFound => durable::StorageError::NotFound,
        StorageHostError::AlreadyExists => durable::StorageError::AlreadyExists,
        StorageHostError::InvalidName => durable::StorageError::InvalidName,
        StorageHostError::InvalidArgument => durable::StorageError::InvalidArgument,
        StorageHostError::PermissionDenied | StorageHostError::GrantHostMismatch => {
            durable::StorageError::PermissionDenied
        }
        StorageHostError::QuotaExceeded | StorageHostError::Arithmetic => {
            durable::StorageError::QuotaExceeded
        }
        StorageHostError::Busy => durable::StorageError::Busy,
        StorageHostError::Timeout => durable::StorageError::Timeout,
        StorageHostError::Unsupported => durable::StorageError::Unsupported,
        StorageHostError::Corrupt { .. } | StorageHostError::CorruptLayout { .. } => {
            durable::StorageError::Corrupt
        }
        _ => durable::StorageError::Io,
    }
}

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
        GrantContinuity, StorageGrantRequest, StorageHost, StorageHostError, StorageLimits,
    };

    use super::StorageState;

    fn request(invocation: &str) -> StorageGrantRequest {
        StorageGrantRequest::new(
            invocation.parse().expect("invocation"),
            "storage-probe.run".parse().expect("capability"),
            "storage-probe".parse().expect("provider"),
            StorageInterface::DurableFiles,
            StorageAccess::ReadWrite,
            StorageScope::PrivateConversation,
            "provider-test".parse().expect("agent"),
            "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
            "slack",
            "probe-transport",
            "c0123abc",
            "c0123abc:1712345678.000100",
            GrantContinuity::Relaxed,
        )
    }

    fn jsonl_request(invocation: &str, access: StorageAccess) -> StorageGrantRequest {
        StorageGrantRequest::new(
            invocation.parse().expect("invocation"),
            "memory.chat.record".parse().expect("capability"),
            "memory-chat".parse().expect("provider"),
            StorageInterface::Jsonl,
            access,
            StorageScope::PrivateConversation,
            "provider-test".parse().expect("agent"),
            "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
            "slack",
            "probe-transport",
            "c0123abc",
            "c0123abc:1712345678.000100",
            GrantContinuity::Relaxed,
        )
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
        let host = StorageHost::open(
            &root,
            StorageLimits {
                finalization_budget_ms: 30,
                ..StorageLimits::default()
            },
        )
        .expect("host");
        let mut transaction = host
            .begin(
                host.grant(jsonl_request("drain-budget", StorageAccess::ReadWrite))
                    .expect("grant"),
            )
            .expect("transaction");
        transaction
            .jsonl_append("turns.jsonl", 0, br#"{"provisional":true}"#)
            .expect("provisional append");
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
                host.grant(jsonl_request("drain-budget-read", StorageAccess::ReadOnly))
                    .expect("read grant"),
            )
            .expect("reader");
        let expected = b"{\"provisional\":true}\n";
        assert_eq!(
            reader.jsonl_size("turns.jsonl").expect("persisted size"),
            expected.len() as u64
        );
        let chunk = reader
            .jsonl_read_chunk("turns.jsonl", 0, 1024)
            .expect("persisted record");
        assert_eq!(chunk.bytes, expected);
        assert_eq!(chunk.next_offset, expected.len() as u64);
        assert!(chunk.eof);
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
        let host = StorageHost::open(
            &root,
            StorageLimits {
                lock_timeout_ms: 1_000,
                ..StorageLimits::default()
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
    use dekopon_storage_host::{GrantContinuity, StorageGrantRequest, StorageHost, StorageLimits};
    use wasmtime::component::Resource;

    use super::{CommitHold, Settled, StorageState, Transaction, jsonl, ws};
    use crate::{
        BrokerHostLimits, BrokerHostOptions, Runtime, StorageRejection, StoreState,
        clock::ClockState, http::HttpState, settings::SettingsState,
    };
    use ws::{Host as _, HostStagedFile as _};

    #[tokio::test(start_paused = true)]
    async fn a_ready_commit_loses_to_an_elapsed_hold_deadline() {
        use dekopon_broker_protocol::HeldWrite;
        use tokio::sync::oneshot;

        let (held, signal) = oneshot::channel();
        let (send, write) = oneshot::channel();
        let remaining = Duration::from_secs(1);
        let settlement = CommitHold { held, write }.wait(None, remaining);
        tokio::pin!(settlement);
        tokio::select! {
            biased;
            _ = &mut settlement => panic!("the hold settled without a decision"),
            signal = signal => assert_eq!(signal.unwrap(), None),
        }
        tokio::time::advance(remaining).await;
        send.send(HeldWrite::Commit).unwrap();
        assert!(matches!(settlement.await, Settled::Expired));
    }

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
                "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
                "slack",
                "scientist-slack",
                "c0cdh8pfhkk",
                "unused",
                GrantContinuity::Relaxed,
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
        state.commit(staged).await.expect("host").expect("commit");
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
            jsonl::Host::size(&mut violated, "turns.jsonl".to_owned())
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
    async fn a_staged_read_spends_the_read_budget_like_a_committed_one() {
        let fixture = Fixture::new();
        let per_call = StorageLimits::default().max_read_bytes_per_call;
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
