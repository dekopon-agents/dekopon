use super::*;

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
