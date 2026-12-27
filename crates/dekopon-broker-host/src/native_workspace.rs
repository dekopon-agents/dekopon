use std::{path::Path, time::Duration};

use dekopon_capability::{
    ConversationLevel, StorageAccess, StorageInterface, StorageIsolation, StorageScope,
};
use dekopon_core::{CapabilityId, ProviderId};
use dekopon_provider_sdk::provider::{NativeWorkspace, workspace as sdk};
use dekopon_storage_host::{StorageBounds, StorageGrantRequest, StorageHost, StorageLimits};
use tokio::runtime::Handle;
use wasmtime::component::Resource;

use crate::{
    BrokerHostError, BrokerHostLimits, BrokerHostOptions, Runtime, StoreState,
    bindings::dekopon::storage0_2_0::workspace as ws,
    clock::ClockState,
    http::HttpState,
    settings::SettingsState,
    storage::{StagedFileResource, StorageState, Transaction, WorkspaceFileResource},
};

pub struct TestWorkspace {
    runtime: Runtime,
    host: StorageHost,
}

impl TestWorkspace {
    pub fn open(root: &Path) -> Result<Self, BrokerHostError> {
        Self::with_call_limit(root, StorageBounds::default().write_bytes_per_call)
    }

    pub fn with_call_limit(
        root: &Path,
        write_bytes_per_call: u64,
    ) -> Result<Self, BrokerHostError> {
        Ok(Self {
            runtime: Runtime::new(BrokerHostLimits::default(), &BrokerHostOptions::default())?,
            host: StorageHost::open_with_bounds(
                root,
                StorageLimits::default(),
                StorageBounds {
                    write_bytes_per_call,
                    ..StorageBounds::default()
                },
            )
            .map_err(|source| BrokerHostError::Storage { source })?,
        })
    }

    pub fn begin(
        &self,
        provider: &ProviderId,
        capability: &CapabilityId,
        access: StorageAccess,
        handle: Handle,
    ) -> Result<TestWorkspaceSession, BrokerHostError> {
        #[expect(
            clippy::expect_used,
            reason = "both fixture IDs are short ASCII words joined by one hyphen"
        )]
        let request = StorageGrantRequest::new(
            "native-workspace"
                .parse()
                .expect("a constant invocation ID"),
            capability.clone(),
            provider.clone(),
            StorageInterface::Workspace,
            access,
            StorageScope::SharedConversation,
            "native-agent".parse().expect("a constant agent ID"),
            "slack",
            "t0123abc",
            "c0123abc",
            "c0123abc:1700000000.000100",
        )
        .with_workspace(
            ConversationLevel::Thread,
            StorageIsolation::Shared,
            Some("1700000000.000100".to_owned()),
        );
        let session = self
            .host
            .grant(request)
            .and_then(|grant| self.host.begin_workspace(grant))
            .map_err(|source| BrokerHostError::Storage { source })?;
        let http = HttpState::describe(self.runtime.http_ceilings(), Duration::from_secs(5))
            .map_err(|source| BrokerHostError::HttpConfiguration { source })?;
        let state = self
            .runtime
            .store_for_provider(
                provider.as_str(),
                http,
                StorageState::granted(Some(Transaction::Workspace(Box::new(session)))),
                ClockState::invoke(None),
                SettingsState::invoke(None),
            )?
            .into_data();
        Ok(TestWorkspaceSession {
            state,
            handle,
            provider: provider.clone(),
            capability: capability.clone(),
        })
    }
}

pub struct TestWorkspaceSession {
    state: StoreState,
    handle: Handle,
    provider: ProviderId,
    capability: CapabilityId,
}

impl TestWorkspaceSession {
    pub fn finish(mut self, succeeded: bool) -> Result<u64, BrokerHostError> {
        let violation = self.state.storage.violation();
        let evidence = self
            .handle
            .block_on(self.state.storage.finish(succeeded))
            .map_err(|source| BrokerHostError::Storage { source })?;
        match violation {
            Some(reason) => Err(BrokerHostError::StorageCallRejected {
                provider: self.provider,
                capability: self.capability,
                reason,
            }),
            None => Ok(evidence.map_or(0, |evidence| evidence.operations)),
        }
    }
}

// A host error here is a trap in a real component, so the native call panics as the guest would die.
fn trap<T>(result: wasmtime::Result<T>) -> T {
    result.unwrap_or_else(|error| panic!("the workspace host trapped: {error:#}"))
}

fn condition(expect: sdk::Expect<&sdk::File>) -> ws::Expect {
    match expect {
        sdk::Expect::Any => ws::Expect::Any,
        sdk::Expect::Absent => ws::Expect::Absent,
        sdk::Expect::Unchanged(file) => {
            ws::Expect::Unchanged(Resource::new_borrow(file.native_handle()))
        }
    }
}

impl NativeWorkspace for TestWorkspaceSession {
    fn queue(&mut self, ops: &[sdk::Op]) -> Result<(), sdk::StorageError> {
        let ops = ops
            .iter()
            .map(|op| match op {
                sdk::Op::CreateDirectory(path) => ws::Op::CreateDirectory(path.to_owned()),
                sdk::Op::PruneDirectory(path) => ws::Op::PruneDirectory(path.to_owned()),
                sdk::Op::Write {
                    path,
                    bytes,
                    expect,
                } => ws::Op::Write(ws::QueuedWrite {
                    path: path.to_owned(),
                    bytes: bytes.to_vec(),
                    expect: condition(expect.as_ref()),
                }),
                sdk::Op::Remove { path, unchanged } => ws::Op::Remove(ws::QueuedRemove {
                    path: path.to_owned(),
                    unchanged: Some(Resource::new_borrow(unchanged.native_handle())),
                }),
                sdk::Op::RemoveAny(path) => ws::Op::Remove(ws::QueuedRemove {
                    path: path.clone(),
                    unchanged: None,
                }),
            })
            .collect();
        trap(self.handle.block_on(ws::Host::queue(&mut self.state, ops))).map_err(error)
    }

    fn commit(
        &mut self,
        staged: u32,
        expect: sdk::Expect<&sdk::File>,
    ) -> Result<(), sdk::StorageError> {
        trap(self.handle.block_on(ws::HostStagedFile::commit(
            &mut self.state,
            Resource::new_borrow(staged),
            condition(expect),
        )))
        .map_err(error)
    }

    fn open(&mut self, path: &str) -> Result<u32, sdk::StorageError> {
        let opened = self
            .handle
            .block_on(ws::Host::open(&mut self.state, path.to_owned()));
        trap(opened).map(|file| file.rep()).map_err(error)
    }

    fn stage(&mut self, path: &str, start: sdk::StageFrom) -> Result<u32, sdk::StorageError> {
        let staged = self.handle.block_on(ws::Host::stage(
            &mut self.state,
            path.to_owned(),
            start.into(),
        ));
        trap(staged).map(|staged| staged.rep()).map_err(error)
    }

    fn stat(&mut self, path: &str) -> Result<Option<sdk::EntryStat>, sdk::StorageError> {
        let stat = self
            .handle
            .block_on(ws::Host::stat(&mut self.state, path.to_owned()));
        trap(stat).map(|stat| stat.map(entry_stat)).map_err(error)
    }

    fn list(
        &mut self,
        dir: &str,
        cursor: Option<&str>,
        max_entries: u32,
    ) -> Result<sdk::Listing, sdk::StorageError> {
        let listing = self.handle.block_on(ws::Host::list(
            &mut self.state,
            dir.to_owned(),
            cursor.map(str::to_owned),
            max_entries,
        ));
        trap(listing)
            .map(|listing| sdk::Listing {
                entries: listing
                    .entries
                    .into_iter()
                    .map(|entry| sdk::DirEntry {
                        name: entry.name,
                        stat: entry_stat(entry.stat),
                    })
                    .collect(),
                next_cursor: listing.next_cursor,
            })
            .map_err(error)
    }

    fn create_directory(&mut self, path: &str) -> Result<(), sdk::StorageError> {
        let created = self
            .handle
            .block_on(ws::Host::create_directory(&mut self.state, path.to_owned()));
        trap(created).map_err(error)
    }

    fn remove(&mut self, path: &str) -> Result<(), sdk::StorageError> {
        let removed = self
            .handle
            .block_on(ws::Host::remove(&mut self.state, path.to_owned()));
        trap(removed).map_err(error)
    }

    fn rename(&mut self, from: &str, to: &str) -> Result<(), sdk::StorageError> {
        let renamed = self.handle.block_on(ws::Host::rename(
            &mut self.state,
            from.to_owned(),
            to.to_owned(),
        ));
        trap(renamed).map_err(error)
    }

    fn usage(&mut self) -> sdk::PoolUsage {
        let usage = trap(self.handle.block_on(ws::Host::usage(&mut self.state)));
        sdk::PoolUsage {
            used_bytes: usage.used_bytes,
            max_bytes: usage.max_bytes,
            files: usage.files,
            max_files: usage.max_files,
            max_file_bytes: usage.max_file_bytes,
            max_call_bytes: usage.max_call_bytes,
            broker_headroom_bytes: usage.broker_headroom_bytes,
            headroom_bytes: usage.headroom_bytes,
            limiting: usage.limiting.into(),
        }
    }

    fn read_file(
        &mut self,
        file: u32,
        offset: u64,
        max_bytes: u32,
    ) -> Result<Vec<u8>, sdk::StorageError> {
        let read = self.handle.block_on(ws::HostFile::read_at(
            &mut self.state,
            Resource::<WorkspaceFileResource>::new_borrow(file),
            offset,
            max_bytes,
        ));
        trap(read).map_err(error)
    }

    fn stat_file(&mut self, file: u32) -> Result<sdk::EntryStat, sdk::StorageError> {
        let stat = self.handle.block_on(ws::HostFile::stat(
            &mut self.state,
            Resource::<WorkspaceFileResource>::new_borrow(file),
        ));
        trap(stat).map(entry_stat).map_err(error)
    }

    fn drop_file(&mut self, file: u32) {
        trap(self.handle.block_on(ws::HostFile::drop(
            &mut self.state,
            Resource::<WorkspaceFileResource>::new_own(file),
        )));
    }

    fn write_staged(
        &mut self,
        staged: u32,
        offset: u64,
        bytes: &[u8],
    ) -> Result<(), sdk::StorageError> {
        let written = self.handle.block_on(ws::HostStagedFile::write_at(
            &mut self.state,
            Resource::<StagedFileResource>::new_borrow(staged),
            offset,
            bytes.to_vec(),
        ));
        trap(written).map_err(error)
    }

    fn read_staged(
        &mut self,
        staged: u32,
        offset: u64,
        max_bytes: u32,
    ) -> Result<Vec<u8>, sdk::StorageError> {
        let read = self.handle.block_on(ws::HostStagedFile::read_at(
            &mut self.state,
            Resource::<StagedFileResource>::new_borrow(staged),
            offset,
            max_bytes,
        ));
        trap(read).map_err(error)
    }

    fn stat_staged(&mut self, staged: u32) -> Result<sdk::EntryStat, sdk::StorageError> {
        let stat = self.handle.block_on(ws::HostStagedFile::stat(
            &mut self.state,
            Resource::<StagedFileResource>::new_borrow(staged),
        ));
        trap(stat).map(entry_stat).map_err(error)
    }

    fn publish(&mut self, staged: u32) -> Result<(), sdk::StorageError> {
        let published = self.handle.block_on(ws::HostStagedFile::publish(
            &mut self.state,
            Resource::<StagedFileResource>::new_borrow(staged),
        ));
        trap(published).map_err(error)
    }

    fn discard(&mut self, staged: u32) {
        trap(self.handle.block_on(ws::HostStagedFile::discard(
            &mut self.state,
            Resource::<StagedFileResource>::new_borrow(staged),
        )));
    }

    fn drop_staged(&mut self, staged: u32) {
        trap(self.handle.block_on(ws::HostStagedFile::drop(
            &mut self.state,
            Resource::<StagedFileResource>::new_own(staged),
        )));
    }
}

dekopon_core::wit_codes!(sdk::StageFrom => ws::StageFrom { Empty, Current });
dekopon_core::wit_codes!(ws::QuotaLimit => sdk::QuotaLimit {
    FileBytes, PoolBytes, PoolFiles, TotalBytes, FreeDisk,
});
dekopon_core::wit_codes!(ws::EntryKind => sdk::EntryKind { File, Directory });

fn entry_stat(stat: ws::EntryStat) -> sdk::EntryStat {
    sdk::EntryStat {
        kind: stat.kind.into(),
        size: stat.size,
        modified_ms: stat.modified_ms,
    }
}

fn error(error: ws::StorageError) -> sdk::StorageError {
    sdk::StorageError {
        path: error.path,
        failure: match error.failure {
            ws::Failure::NotFound => sdk::Failure::NotFound,
            ws::Failure::AlreadyExists => sdk::Failure::AlreadyExists,
            ws::Failure::InvalidPath => sdk::Failure::InvalidPath,
            ws::Failure::NameTooLong => sdk::Failure::NameTooLong,
            ws::Failure::NotADirectory => sdk::Failure::NotADirectory,
            ws::Failure::IsADirectory => sdk::Failure::IsADirectory,
            ws::Failure::NotEmpty => sdk::Failure::NotEmpty,
            ws::Failure::PermissionDenied => sdk::Failure::PermissionDenied,
            ws::Failure::QuotaExceeded(refusal) => sdk::Failure::QuotaExceeded(sdk::QuotaRefusal {
                limit: refusal.limit.into(),
                used: refusal.used,
                cap: refusal.cap,
                requested: refusal.requested,
            }),
            ws::Failure::Changed => sdk::Failure::Changed,
            ws::Failure::Closed => sdk::Failure::Closed,
            ws::Failure::Io => sdk::Failure::Io,
        },
    }
}
