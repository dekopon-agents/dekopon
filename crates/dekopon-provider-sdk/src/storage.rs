mod jsonl_bindings {
    wit_bindgen::generate!({
        path: "wit",
        world: "jsonl-client",
        generate_all,
    });
}

mod workspace_bindings {
    wit_bindgen::generate!({
        path: "wit",
        world: "workspace-client",
        generate_all,
    });
}

mod durable_bindings {
    wit_bindgen::generate!({
        path: "wit",
        world: "durable-files-client",
        generate_all,
    });
}

pub mod jsonl {

    use std::{error::Error, fmt};

    use super::jsonl_bindings::dekopon::storage::jsonl as wit;

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct Chunk {
        pub bytes: Vec<u8>,
        pub next_offset: u64,
        pub eof: bool,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum StorageError {
        NotFound,
        AlreadyExists,
        InvalidName,
        InvalidArgument,
        PermissionDenied,
        QuotaExceeded,
        Busy,
        Timeout,
        Unsupported,
        Corrupt,
        Io,
    }

    impl fmt::Display for StorageError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                formatter,
                "{}",
                match self {
                    Self::NotFound => "not found",
                    Self::AlreadyExists => "already exists",
                    Self::InvalidName => "invalid logical name",
                    Self::InvalidArgument => "invalid argument",
                    Self::PermissionDenied => "permission denied",
                    Self::QuotaExceeded => "quota exceeded",
                    Self::Busy => "busy",
                    Self::Timeout => "timeout",
                    Self::Unsupported => "unsupported",
                    Self::Corrupt => "corrupt",
                    Self::Io => "storage I/O failed",
                }
            )
        }
    }

    impl Error for StorageError {}

    pub(crate) fn size(name: &str) -> Result<u64, StorageError> {
        wit::size(name).map_err(StorageError::from)
    }

    pub(crate) fn read_chunk(
        name: &str,
        offset: u64,
        max_bytes: u32,
    ) -> Result<Chunk, StorageError> {
        wit::read_chunk(name, offset, max_bytes)
            .map(|chunk| Chunk {
                bytes: chunk.bytes,
                next_offset: chunk.next_offset,
                eof: chunk.eof,
            })
            .map_err(StorageError::from)
    }

    pub(crate) fn append(
        name: &str,
        expected_size: u64,
        record: &[u8],
    ) -> Result<u64, StorageError> {
        wit::append(name, expected_size, record).map_err(StorageError::from)
    }

    pub(crate) fn replace(
        name: &str,
        expected_size: u64,
        contents: &[u8],
    ) -> Result<(), StorageError> {
        wit::replace(name, expected_size, contents).map_err(StorageError::from)
    }

    dekopon_core::wit_codes!(wit::StorageError => StorageError {
        NotFound, AlreadyExists, InvalidName, InvalidArgument, PermissionDenied, QuotaExceeded,
        Busy, Timeout, Unsupported, Corrupt, Io,
    });
}

pub mod durable_files {

    use std::{error::Error, fmt};

    use super::durable_bindings::dekopon::storage::durable_files as wit;

    #[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
    #[expect(
        clippy::struct_excessive_bools,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub struct OpenOptions {
        pub read: bool,
        pub write: bool,
        pub create: bool,
        pub create_new: bool,
        pub delete_on_close: bool,
    }

    impl OpenOptions {
        #[must_use]
        pub const fn new() -> Self {
            Self {
                read: false,
                write: false,
                create: false,
                create_new: false,
                delete_on_close: false,
            }
        }

        #[must_use]
        pub const fn read(mut self, enabled: bool) -> Self {
            self.read = enabled;
            self
        }
        #[must_use]
        pub const fn write(mut self, enabled: bool) -> Self {
            self.write = enabled;
            self
        }
        #[must_use]
        pub const fn create(mut self, enabled: bool) -> Self {
            self.create = enabled;
            self
        }
        #[must_use]
        pub const fn create_new(mut self, enabled: bool) -> Self {
            self.create_new = enabled;
            self
        }
        #[must_use]
        pub const fn delete_on_close(mut self, enabled: bool) -> Self {
            self.delete_on_close = enabled;
            self
        }
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Durability {
        Data,
        DataAndMetadata,
        Full,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct FileStat {
        pub size: u64,
        pub identity: u64,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum StorageError {
        NotFound,
        AlreadyExists,
        InvalidName,
        InvalidArgument,
        PermissionDenied,
        QuotaExceeded,
        Busy,
        Timeout,
        Unsupported,
        Corrupt,
        Io,
    }

    impl fmt::Display for StorageError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                formatter,
                "{}",
                match self {
                    Self::NotFound => "not found",
                    Self::AlreadyExists => "already exists",
                    Self::InvalidName => "invalid logical name",
                    Self::InvalidArgument => "invalid argument",
                    Self::PermissionDenied => "permission denied",
                    Self::QuotaExceeded => "quota exceeded",
                    Self::Busy => "busy",
                    Self::Timeout => "timeout",
                    Self::Unsupported => "unsupported",
                    Self::Corrupt => "corrupt",
                    Self::Io => "storage I/O failed",
                }
            )
        }
    }

    impl Error for StorageError {}

    pub struct File(wit::File);

    impl File {
        pub fn read_at(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, StorageError> {
            self.0
                .read_at(offset, max_bytes)
                .map_err(StorageError::from)
        }
        pub fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<(), StorageError> {
            self.0.write_at(offset, bytes).map_err(StorageError::from)
        }
        pub fn size(&self) -> Result<u64, StorageError> {
            self.0.size().map_err(StorageError::from)
        }
        pub fn truncate(&self, size: u64) -> Result<(), StorageError> {
            self.0.truncate(size).map_err(StorageError::from)
        }
        pub fn sync(&self, mode: Durability) -> Result<(), StorageError> {
            self.0
                .sync(map_durability(mode))
                .map_err(StorageError::from)
        }
    }

    pub(crate) fn open(name: &str, options: OpenOptions) -> Result<File, StorageError> {
        let mut flags = wit::OpenFlags::empty();
        flags.set(wit::OpenFlags::READ, options.read);
        flags.set(wit::OpenFlags::WRITE, options.write);
        flags.set(wit::OpenFlags::CREATE, options.create);
        flags.set(wit::OpenFlags::CREATE_NEW, options.create_new);
        flags.set(wit::OpenFlags::DELETE_ON_CLOSE, options.delete_on_close);
        wit::open(name, flags).map(File).map_err(StorageError::from)
    }

    pub(crate) fn stat(name: &str) -> Result<Option<FileStat>, StorageError> {
        wit::stat(name)
            .map(|value| {
                value.map(|stat| FileStat {
                    size: stat.size,
                    identity: stat.identity,
                })
            })
            .map_err(StorageError::from)
    }

    pub(crate) fn remove(name: &str, mode: Durability) -> Result<(), StorageError> {
        wit::remove(name, map_durability(mode)).map_err(StorageError::from)
    }

    pub(crate) fn rename_atomic(
        from: &str,
        to: &str,
        replace: bool,
        mode: Durability,
    ) -> Result<(), StorageError> {
        wit::rename_atomic(from, to, replace, map_durability(mode)).map_err(StorageError::from)
    }

    pub(crate) fn random_bytes(length: u32) -> Result<Vec<u8>, StorageError> {
        wit::random_bytes(length).map_err(StorageError::from)
    }
    pub(crate) fn monotonic_time_ns() -> Result<u64, StorageError> {
        wit::monotonic_time_ns().map_err(StorageError::from)
    }
    pub(crate) fn wall_time_ms() -> Result<u64, StorageError> {
        wit::wall_time_ms().map_err(StorageError::from)
    }

    fn map_durability(value: Durability) -> wit::Durability {
        match value {
            Durability::Data => wit::Durability::Data,
            Durability::DataAndMetadata => wit::Durability::DataAndMetadata,
            Durability::Full => wit::Durability::Full,
        }
    }

    dekopon_core::wit_codes!(wit::StorageError => StorageError {
        NotFound, AlreadyExists, InvalidName, InvalidArgument, PermissionDenied, QuotaExceeded,
        Busy, Timeout, Unsupported, Corrupt, Io,
    });
}

pub mod workspace {
    use super::workspace_bindings::dekopon::storage::workspace as wit;

    #[cfg(not(target_arch = "wasm32"))]
    use crate::provider::native_workspace as host;
    #[cfg(target_arch = "wasm32")]
    use wit as host;

    pub use wit::{
        DirEntry, EntryKind, EntryStat, Failure, Listing, PoolUsage, QuotaLimit, QuotaRefusal,
        StageFrom, StorageError,
    };

    #[derive(Clone, Copy)]
    pub enum Expect<F = File> {
        Any,
        Absent,
        Unchanged(F),
    }

    impl Expect {
        #[must_use]
        pub fn as_ref(&self) -> Expect<&File> {
            match self {
                Self::Any => Expect::Any,
                Self::Absent => Expect::Absent,
                Self::Unchanged(file) => Expect::Unchanged(file),
            }
        }
    }

    pub enum Op {
        CreateDirectory(String),
        Write {
            path: String,
            bytes: Vec<u8>,
            expect: Expect,
        },
        Remove {
            path: String,
            unchanged: File,
        },
        RemoveAny(String),
        PruneDirectory(String),
    }

    impl Op {
        #[must_use]
        pub fn remove(path: impl Into<String>, unchanged: File) -> Self {
            Self::Remove {
                path: path.into(),
                unchanged,
            }
        }

        #[must_use]
        pub fn remove_any(path: impl Into<String>) -> Self {
            Self::RemoveAny(path.into())
        }

        fn cost(&self) -> u64 {
            match self {
                Self::CreateDirectory(path)
                | Self::PruneDirectory(path)
                | Self::RemoveAny(path)
                | Self::Remove { path, .. } => path.len() as u64,
                Self::Write { path, bytes, .. } => {
                    (path.len() as u64).saturating_add(bytes.len() as u64)
                }
            }
        }
    }

    pub(crate) fn queue_batched(ops: &[Op]) -> Result<(), StorageError> {
        let limit = usage().max_call_bytes;
        let mut start = 0;
        let mut used = 0;
        for (i, op) in ops.iter().enumerate() {
            let cost = op.cost();
            if cost > limit - used && i > start {
                queue(&ops[start..i])?;
                start = i;
                used = 0;
            }
            if cost > limit {
                if let Op::Write {
                    path,
                    bytes,
                    expect,
                } = op
                    && path.len() as u64 <= limit
                    && limit > 0
                {
                    let file = stage(path, StageFrom::Empty)?;
                    let mut offset = 0;
                    for chunk in bytes.chunks(usize::try_from(limit).unwrap_or(usize::MAX)) {
                        file.write_at(offset, chunk)?;
                        offset += chunk.len() as u64;
                    }
                    file.commit(expect.as_ref())?;
                } else {
                    queue(std::slice::from_ref(op))?;
                }
                start = i + 1;
            } else {
                used += cost;
            }
        }
        if start < ops.len() {
            queue(&ops[start..])?;
        }
        Ok(())
    }

    pub(crate) fn queue_directory(path: &str) -> Result<(), StorageError> {
        let mut current = path.strip_suffix('/').unwrap_or(path);
        let mut missing = vec![Op::CreateDirectory(path.to_owned())];
        while let Some((parent, _)) = current.rsplit_once('/') {
            if parent.is_empty() || stat(parent)?.is_some() {
                break;
            }
            missing.push(Op::CreateDirectory(parent.to_owned()));
            current = parent;
        }
        missing.reverse();
        queue_batched(&missing)
    }

    #[cfg(target_arch = "wasm32")]
    impl<'a> From<Expect<&'a File>> for wit::Expect<'a> {
        fn from(value: Expect<&'a File>) -> Self {
            match value {
                Expect::Any => Self::Any,
                Expect::Absent => Self::Absent,
                Expect::Unchanged(file) => Self::Unchanged(&file.0),
            }
        }
    }

    pub struct File(host::File);

    impl File {
        #[cfg(not(target_arch = "wasm32"))]
        #[doc(hidden)]
        #[must_use]
        pub fn native_handle(&self) -> u32 {
            self.0.handle()
        }

        pub fn read_at(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, StorageError> {
            self.0.read_at(offset, max_bytes)
        }
        pub fn stat(&self) -> Result<EntryStat, StorageError> {
            self.0.stat()
        }
    }

    pub struct StagedFile(host::StagedFile);

    impl StagedFile {
        pub fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<(), StorageError> {
            self.0.write_at(offset, bytes)
        }
        pub fn read_at(&self, offset: u64, max_bytes: u32) -> Result<Vec<u8>, StorageError> {
            self.0.read_at(offset, max_bytes)
        }
        pub fn stat(&self) -> Result<EntryStat, StorageError> {
            self.0.stat()
        }
        pub fn publish(self) -> Result<(), StorageError> {
            self.0.publish()
        }
        pub fn commit(&self, expect: Expect<&File>) -> Result<(), StorageError> {
            #[cfg(target_arch = "wasm32")]
            {
                self.0.commit(&expect.into())
            }
            #[cfg(not(target_arch = "wasm32"))]
            {
                self.0.commit(expect)
            }
        }
        pub fn discard(self) {
            self.0.discard();
        }
    }

    pub(crate) fn open(path: &str) -> Result<File, StorageError> {
        host::open(path).map(File)
    }
    pub(crate) fn stage(path: &str, start: StageFrom) -> Result<StagedFile, StorageError> {
        host::stage(path, start).map(StagedFile)
    }
    #[cfg(target_arch = "wasm32")]
    pub(crate) fn queue(ops: &[Op]) -> Result<(), StorageError> {
        let ops = ops
            .iter()
            .map(|op| match op {
                Op::CreateDirectory(path) => wit::Op::CreateDirectory(path.to_owned()),
                Op::PruneDirectory(path) => wit::Op::PruneDirectory(path.to_owned()),
                Op::Write {
                    path,
                    bytes,
                    expect,
                } => wit::Op::Write(wit::QueuedWrite {
                    path: path.to_owned(),
                    bytes: bytes.to_vec(),
                    expect: expect.as_ref().into(),
                }),
                Op::Remove { path, unchanged } => wit::Op::Remove(wit::QueuedRemove {
                    path: path.to_owned(),
                    unchanged: Some(&unchanged.0),
                }),
                Op::RemoveAny(path) => wit::Op::Remove(wit::QueuedRemove {
                    path: path.clone(),
                    unchanged: None,
                }),
            })
            .collect::<Vec<_>>();
        wit::queue(&ops)
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn queue(ops: &[Op]) -> Result<(), StorageError> {
        host::queue(ops)
    }
    pub(crate) fn stat(path: &str) -> Result<Option<EntryStat>, StorageError> {
        host::stat(path)
    }
    pub(crate) fn list(
        dir: &str,
        cursor: Option<&str>,
        max_entries: u32,
    ) -> Result<Listing, StorageError> {
        host::list(dir, cursor, max_entries)
    }
    pub(crate) fn create_directory(path: &str) -> Result<(), StorageError> {
        host::create_directory(path)
    }
    pub(crate) fn remove(path: &str) -> Result<(), StorageError> {
        host::remove(path)
    }
    pub(crate) fn rename(from: &str, to: &str) -> Result<(), StorageError> {
        host::rename(from, to)
    }
    pub(crate) fn usage() -> PoolUsage {
        host::usage()
    }
}
