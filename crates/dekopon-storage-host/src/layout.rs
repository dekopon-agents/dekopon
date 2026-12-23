use std::{
    fs::{self, File},
    io::{Read as _, Seek as _, SeekFrom, Write as _},
    os::unix::fs::{MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use dekopon_concurrency::{FileLock, FileLockError, FileLockGuard};
use dekopon_core::{AncestorOwners, AncestorPolicy, FileHygieneError, check_trusted_ancestors};
use rustix::fs::{AtFlags, FileType, Mode, OFlags};
use serde::{Deserialize, Serialize};

use crate::{StorageHostError, key::random_bytes};

pub(crate) const ENTRY_CHARGE: u64 = 4_096;
const LAYOUT_VERSION: &str = "dekopon.dev/provider-storage-layout/v1alpha2";
// The previous release refuses an unknown layout version at open, before any namespace is
// selected, so this upgrade keeps it from rotating memory in pointers it cannot read.
const LEGACY_LAYOUT_VERSION: &str = "dekopon.dev/provider-storage-layout/v1alpha1";
const HARD_MAX_DIRECTORY_ENTRIES: u64 = 1_000_000;

#[derive(Clone)]
pub(crate) struct Directory {
    file: Arc<File>,
    diagnostic_path: Arc<PathBuf>,
}

impl std::fmt::Debug for Directory {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Directory([RETAINED])")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EntryKind {
    File,
    Directory,
    Symlink,
    Other,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct EntryMetadata {
    pub(crate) kind: EntryKind,
    pub(crate) len: u64,
    pub(crate) nlink: u64,
}

#[derive(Debug)]
pub(crate) struct Layout {
    pub(crate) root: Directory,
    namespaces: Directory,
    lost_and_found: bool,
    pub(crate) writer_lock: Arc<FileLockGuard>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct LayoutDocument {
    api_version: String,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Usage {
    pub(crate) bytes: u64,
    pub(crate) entries: u64,
    pub(crate) files: u64,
}

pub(crate) fn usage_with_directory_entry(mut usage: Usage) -> Result<Usage, StorageHostError> {
    usage.entries = usage
        .entries
        .checked_add(1)
        .ok_or(StorageHostError::Arithmetic)?;
    usage.bytes = usage
        .bytes
        .checked_add(ENTRY_CHARGE)
        .ok_or(StorageHostError::Arithmetic)?;
    Ok(usage)
}

const LOST_AND_FOUND: &str = "lost+found";
pub(crate) const WORKSPACE: &str = "workspace";

pub(crate) fn is_temporary_name(name: &str) -> bool {
    name.strip_prefix("tmp-").is_some_and(|suffix| {
        suffix.len() == 32
            && suffix
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

fn encode_layout(path: PathBuf) -> Result<Vec<u8>, StorageHostError> {
    #[allow(
        clippy::map_err_ignore,
        reason = "serializing this owned one-string document has no failing case"
    )]
    let mut encoded = serde_json::to_vec(&LayoutDocument {
        api_version: LAYOUT_VERSION.to_owned(),
    })
    .map_err(|_| StorageHostError::CorruptLayout { path })?;
    encoded.push(b'\n');
    Ok(encoded)
}

impl Layout {
    pub(crate) fn minimum_usage(root: &Path) -> Result<Usage, StorageHostError> {
        let document = LayoutDocument {
            api_version: LAYOUT_VERSION.to_owned(),
        };
        #[allow(
            clippy::map_err_ignore,
            reason = "serializing this owned one-string document has no failing case, and \
                      TryFromIntError carries only out-of-range, which Arithmetic already states"
        )]
        let encoded = u64::try_from(
            serde_json::to_vec(&document)
                .map_err(|_| StorageHostError::CorruptLayout {
                    path: root.join("layout"),
                })?
                .len(),
        )
        .map_err(|_| StorageHostError::Arithmetic)?
        .checked_add(1)
        .ok_or(StorageHostError::Arithmetic)?;
        Ok(Usage {
            bytes: 3_u64
                .checked_mul(ENTRY_CHARGE)
                .and_then(|bytes| bytes.checked_add(encoded))
                .ok_or(StorageHostError::Arithmetic)?,
            entries: 3,
            files: 2,
        })
    }

    pub(crate) fn open(root: &Path) -> Result<Self, StorageHostError> {
        validate_ancestors(root)?;
        ensure_root_directory(root)?;
        let root = Directory::open_path(root, true)?;
        let corrupt_layout = |path: PathBuf| StorageHostError::CorruptLayout { path };
        let lost_and_found = root
            .metadata(LOST_AND_FOUND)?
            .is_some_and(|metadata| matches!(metadata.kind, EntryKind::Directory));
        let storage_entries = |maximum: u64| -> Result<Vec<String>, StorageHostError> {
            let mut entries = root.entries_prefix(maximum + u64::from(lost_and_found) + 1)?;
            entries.retain(|name| (!lost_and_found || name != LOST_AND_FOUND) && name != WORKSPACE);
            entries.truncate(usize::try_from(maximum).unwrap_or(usize::MAX));
            Ok(entries)
        };
        let mut initial_entries = storage_entries(5)?;
        let upgrade_temporaries = initial_entries
            .iter()
            .filter(|name| is_temporary_name(name))
            .cloned()
            .collect::<Vec<_>>();
        initial_entries.retain(|name| !is_temporary_name(name));
        if initial_entries.len() > 3 || upgrade_temporaries.len() > 1 {
            return Err(corrupt_layout(root.path().to_path_buf()));
        }
        let has_layout = initial_entries.iter().any(|name| name == "layout");
        let has_writer = initial_entries.iter().any(|name| name == "writer.lock");

        // Once `layout` exists, every required root entry must already exist; recreating a missing
        // one here would silently turn data loss into an apparently healthy empty store.
        if has_layout && !has_writer {
            return Err(corrupt_layout(root.path().to_path_buf()));
        }
        if !has_layout
            && (!upgrade_temporaries.is_empty()
                || !(initial_entries.is_empty()
                    || initial_entries.as_slice() == ["writer.lock".to_owned()]))
        {
            return Err(corrupt_layout(root.path().to_path_buf()));
        }

        let writer = root.open_private("writer.lock", !has_writer)?;
        if writer
            .metadata()
            .map_err(|source| root.io_error(source))?
            .len()
            != 0
        {
            return Err(corrupt_layout(root.diagnostic_child("writer.lock")));
        }
        let writer = FileLock::new("storage.root_writer", Duration::ZERO, None)
            .try_acquire(writer, None)
            .map_err(|source| writer_lock_failure(&root, source))?;

        let namespaces = if has_layout {
            // Only an interrupted layout upgrade leaves a root temporary, and only the writer-lock
            // holder may remove it, or a second opener could delete a live writer's file.
            for temporary in &upgrade_temporaries {
                drop(root.open_private(temporary, false)?);
                root.remove_file(temporary)?;
                root.sync()?;
            }
            let encoded = root.read_bounded("layout", 4_096)?;
            let document: LayoutDocument = serde_json::from_slice(&encoded).map_err(|error| {
                crate::report_decode_failure("layout", &error);
                corrupt_layout(root.diagnostic_child("layout"))
            })?;
            let upgrade = match document.api_version.as_str() {
                LAYOUT_VERSION => false,
                LEGACY_LAYOUT_VERSION => true,
                _ => return Err(corrupt_layout(root.diagnostic_child("layout"))),
            };
            let expected = ["layout", "namespaces", "writer.lock"];
            let retained = storage_entries(expected.len() as u64 + 1)?;
            if retained.len() != expected.len() || retained.iter().map(String::as_str).ne(expected)
            {
                return Err(corrupt_layout(root.path().to_path_buf()));
            }
            let namespaces = root.open_directory("namespaces")?;
            if upgrade {
                root.replace_private("layout", &encode_layout(root.diagnostic_child("layout"))?)?;
            }
            namespaces
        } else {
            let namespaces = root.ensure_directory("namespaces")?;
            let encoded = encode_layout(root.diagnostic_child("layout"))?;
            let mut file = root.create_private("layout")?;
            file.write_all(&encoded)
                .and_then(|()| file.sync_all())
                .map_err(|source| root.io_error(source))?;
            root.sync()?;
            namespaces
        };

        Ok(Self {
            root,
            namespaces,
            lost_and_found,
            writer_lock: Arc::new(writer),
        })
    }

    pub(crate) const fn namespaces(&self) -> &Directory {
        &self.namespaces
    }
}

impl Directory {
    fn open_path(path: &Path, private: bool) -> Result<Self, StorageHostError> {
        let fd = rustix::fs::open(
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|source| StorageHostError::RootIo {
            path: path.to_path_buf(),
            source: std::io::Error::from(source),
        })?;
        let directory = Self {
            file: Arc::new(File::from(fd)),
            diagnostic_path: Arc::new(path.to_path_buf()),
        };
        directory.validate_self(private)?;
        Ok(directory)
    }

    pub(crate) fn path(&self) -> &Path {
        self.diagnostic_path.as_path()
    }

    pub(crate) fn diagnostic_child(&self, name: &str) -> PathBuf {
        self.path().join(name)
    }

    pub(crate) fn io_error(&self, source: std::io::Error) -> StorageHostError {
        StorageHostError::RootIo {
            path: self.path().to_path_buf(),
            source,
        }
    }

    pub(crate) fn corrupt(&self, name: &str, scope: &'static str) -> StorageHostError {
        StorageHostError::corrupt(scope).at(self.diagnostic_child(name))
    }

    fn validate_self(&self, private: bool) -> Result<(), StorageHostError> {
        let metadata = self
            .file
            .metadata()
            .map_err(|source| self.io_error(source))?;
        let invalid_mode = if private {
            metadata.permissions().mode() & 0o077 != 0
        } else {
            false
        };
        if !metadata.is_dir()
            || metadata.uid() != rustix::process::geteuid().as_raw()
            || invalid_mode
        {
            return Err(StorageHostError::UnsafeRoot {
                path: self.path().to_path_buf(),
            });
        }
        Ok(())
    }

    pub(crate) fn ensure_directory(&self, name: &str) -> Result<Self, StorageHostError> {
        validate_component(name)?;
        match rustix::fs::mkdirat(self.file.as_ref(), name, Mode::from_raw_mode(0o700)) {
            Ok(()) => self.sync()?,
            Err(rustix::io::Errno::EXIST) => {}
            Err(source) => return Err(self.io_error(std::io::Error::from(source))),
        }
        self.open_directory(name)
    }

    pub(crate) fn open_directory(&self, name: &str) -> Result<Self, StorageHostError> {
        validate_component(name)?;
        let before = rustix::fs::statat(self.file.as_ref(), name, AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|source| self.io_error(std::io::Error::from(source)))?;
        if FileType::from_raw_mode(before.st_mode) != FileType::Directory {
            return Err(self.corrupt(name, "directory-type"));
        }
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let fd = rustix::fs::openat(self.file.as_ref(), name, flags, Mode::empty())
            .map_err(|source| self.io_error(std::io::Error::from(source)))?;
        let child = Self {
            file: Arc::new(File::from(fd)),
            diagnostic_path: Arc::new(self.diagnostic_child(name)),
        };
        child.validate_self(true)?;
        let opened = child
            .file
            .metadata()
            .map_err(|source| child.io_error(source))?;
        if !opened.is_dir()
            || opened.dev() != before.st_dev as u64
            || opened.ino() != before.st_ino as u64
        {
            return Err(self.corrupt(name, "directory-identity"));
        }
        Ok(child)
    }

    pub(crate) fn retains_child(&self, name: &str, child: &Self) -> Result<bool, StorageHostError> {
        validate_component(name)?;
        let stat = match rustix::fs::statat(self.file.as_ref(), name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(rustix::io::Errno::NOENT) => return Ok(false),
            Err(source) => return Err(self.io_error(std::io::Error::from(source))),
        };
        if FileType::from_raw_mode(stat.st_mode) != FileType::Directory {
            return Ok(false);
        }
        let metadata = child
            .file
            .metadata()
            .map_err(|source| child.io_error(source))?;
        Ok(metadata.dev() == stat.st_dev as u64 && metadata.ino() == stat.st_ino as u64)
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub(crate) fn metadata(&self, name: &str) -> Result<Option<EntryMetadata>, StorageHostError> {
        validate_component(name)?;
        let stat = match rustix::fs::statat(self.file.as_ref(), name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(source) => return Err(self.io_error(std::io::Error::from(source))),
        };
        let kind = match FileType::from_raw_mode(stat.st_mode) {
            FileType::RegularFile => EntryKind::File,
            FileType::Directory => EntryKind::Directory,
            FileType::Symlink => EntryKind::Symlink,
            _ => EntryKind::Other,
        };
        Ok(Some(EntryMetadata {
            kind,
            len: stat.st_size.try_into().unwrap_or(u64::MAX),
            nlink: stat.st_nlink as u64,
        }))
    }

    pub(crate) fn exists(&self, name: &str) -> Result<bool, StorageHostError> {
        Ok(self.metadata(name)?.is_some())
    }

    pub(crate) fn entries_prefix(&self, maximum: u64) -> Result<Vec<String>, StorageHostError> {
        self.read_entries(maximum.min(HARD_MAX_DIRECTORY_ENTRIES), false)
    }

    pub(crate) fn entries_bounded(&self, maximum: u64) -> Result<Vec<String>, StorageHostError> {
        self.read_entries(maximum.min(HARD_MAX_DIRECTORY_ENTRIES), true)
    }

    fn read_entries(
        &self,
        maximum: u64,
        fail_on_excess: bool,
    ) -> Result<Vec<String>, StorageHostError> {
        #[cfg(test)]
        note_directory_scan();
        let mut directory = rustix::fs::Dir::read_from(self.file.as_ref())
            .map_err(|source| self.io_error(std::io::Error::from(source)))?;
        let mut entries = Vec::new();
        for entry in &mut directory {
            let entry = entry.map_err(|source| self.io_error(std::io::Error::from(source)))?;
            #[allow(
                clippy::map_err_ignore,
                reason = "Utf8Error reports only the offending byte offset inside a physical name \
                          this crate never exports; the `non-utf8-entry` scope is the complete \
                          diagnosis"
            )]
            let name = entry.file_name().to_str().map_err(|_| {
                StorageHostError::corrupt("non-utf8-entry").at(self.path().to_path_buf())
            })?;
            if name == "." || name == ".." {
                continue;
            }
            validate_component(name)?;
            if entries.len() as u64 >= maximum {
                if fail_on_excess {
                    return Err(StorageHostError::StartupEntryLimit {
                        count: entries.len() as u64 + 1,
                        maximum,
                    });
                }
                break;
            }
            entries.push(name.to_owned());
        }
        entries.sort();
        Ok(entries)
    }

    pub(crate) fn open_private(&self, name: &str, create: bool) -> Result<File, StorageHostError> {
        validate_component(name)?;
        let mut flags = OFlags::RDWR | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        if create {
            flags |= OFlags::CREATE;
        }
        let fd = rustix::fs::openat(self.file.as_ref(), name, flags, Mode::from_raw_mode(0o600))
            .map_err(|source| self.io_error(std::io::Error::from(source)))?;
        let file = File::from(fd);
        self.validate_private_file(name, &file)?;
        Ok(file)
    }

    pub(crate) fn create_private(&self, name: &str) -> Result<File, StorageHostError> {
        validate_component(name)?;
        let fd = rustix::fs::openat(
            self.file.as_ref(),
            name,
            OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )
        .map_err(|source| self.io_error(std::io::Error::from(source)))?;
        let file = File::from(fd);
        self.validate_private_file(name, &file)?;
        Ok(file)
    }

    pub(crate) fn validate_private_file(
        &self,
        name: &str,
        file: &File,
    ) -> Result<(), StorageHostError> {
        let metadata = file.metadata().map_err(|source| self.io_error(source))?;
        // Every retained file is broker-owned, so group- or world-readable permissions are already
        // a security loss; which check failed is logged, not returned, since `Corrupt` stays opaque
        // to the guest.
        if let Err(error) = dekopon_core::check_trusted_metadata(
            &self.diagnostic_child(name),
            &metadata,
            rustix::process::geteuid().as_raw(),
            dekopon_core::FileTier::Private,
        ) {
            dekopon_core::warn_event!(
                event: "storage_file_refused",
                class: error.category(),
                error: &error,
                storage.file = %self.diagnostic_child(name).display()
            );
            return Err(self.corrupt(name, "private-file"));
        }
        let stat = rustix::fs::statat(self.file.as_ref(), name, AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|source| self.io_error(std::io::Error::from(source)))?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
            || metadata.dev() != stat.st_dev as u64
            || metadata.ino() != stat.st_ino as u64
        {
            return Err(self.corrupt(name, "private-file-identity"));
        }
        Ok(())
    }

    pub(crate) fn read_bounded(
        &self,
        name: &str,
        maximum: u64,
    ) -> Result<Vec<u8>, StorageHostError> {
        let file = self.open_private(name, false)?;
        let metadata = file.metadata().map_err(|source| self.io_error(source))?;
        if metadata.len() > maximum {
            return Err(self.corrupt(name, "oversized-file"));
        }
        #[allow(
            clippy::map_err_ignore,
            reason = "TryFromIntError carries only out-of-range, which Arithmetic already states"
        )]
        let capacity = usize::try_from(metadata.len()).map_err(|_| StorageHostError::Arithmetic)?;
        let mut bytes = Vec::with_capacity(capacity);
        file.take(maximum.saturating_add(1))
            .read_to_end(&mut bytes)
            .map_err(|source| self.io_error(source))?;
        if bytes.len() as u64 > maximum {
            return Err(self.corrupt(name, "oversized-file"));
        }
        Ok(bytes)
    }

    pub(crate) fn read_at(
        &self,
        name: &str,
        offset: u64,
        maximum: usize,
    ) -> Result<Vec<u8>, StorageHostError> {
        let mut file = self.open_private(name, false)?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|source| self.io_error(source))?;
        let mut bytes = vec![0_u8; maximum];
        let read = file
            .read(&mut bytes)
            .map_err(|source| self.io_error(source))?;
        bytes.truncate(read);
        Ok(bytes)
    }

    pub(crate) fn replace_private(
        &self,
        target: &str,
        bytes: &[u8],
    ) -> Result<(), StorageHostError> {
        validate_component(target)?;
        let temporary = self.unique_temporary_name()?;
        let result = (|| {
            let mut file = self.create_private(&temporary)?;
            file.write_all(bytes)
                .and_then(|()| file.sync_all())
                .map_err(|source| self.io_error(source))?;
            rustix::fs::renameat(
                self.file.as_ref(),
                temporary.as_str(),
                self.file.as_ref(),
                target,
            )
            .map_err(|source| self.io_error(std::io::Error::from(source)))?;
            self.sync()
        })();
        if result.is_err() {
            #[allow(
                clippy::let_underscore_must_use,
                reason = "unique-name rollback cleanup: the create/write/rename failure in `result` \
                          is the reported cause, and a leftover `tmp-` entry is recognized \
                          reservation the next scan still charges"
            )]
            let _ = self.remove_file_if_exists(&temporary);
        }
        result
    }

    pub(crate) fn replace_unsynced(
        &self,
        temporary: &str,
        target: &str,
        bytes: &[u8],
    ) -> Result<(), StorageHostError> {
        let result = (|| {
            self.create_private(temporary)?
                .write_all(bytes)
                .map_err(|source| self.io_error(source))?;
            self.rename_to(temporary, self, target)
        })();
        if result.is_err()
            && let Err(error) = self.remove_file_if_exists(temporary)
        {
            dekopon_core::warn_event!(
                event: "storage_replace_cleanup",
                class: error.class(),
                error: &error
            );
        }
        result
    }

    pub(crate) fn unique_temporary_name(&self) -> Result<String, StorageHostError> {
        for _ in 0..16 {
            let bytes = random_bytes(16)?;
            let mut name = String::from("tmp-");
            for byte in bytes {
                use std::fmt::Write as _;
                write!(&mut name, "{byte:02x}")
                    .expect("writing a hexadecimal byte to String cannot fail");
            }
            if !self.exists(&name)? {
                return Ok(name);
            }
        }
        Err(StorageHostError::Busy)
    }

    pub(crate) fn rename_to(
        &self,
        name: &str,
        target: &Directory,
        target_name: &str,
    ) -> Result<(), StorageHostError> {
        validate_component(name)?;
        validate_component(target_name)?;
        rustix::fs::renameat(self.file.as_ref(), name, target.file.as_ref(), target_name)
            .map_err(|source| self.io_error(std::io::Error::from(source)))
    }

    pub(crate) fn remove_directory(&self, name: &str) -> Result<(), StorageHostError> {
        validate_component(name)?;
        rustix::fs::unlinkat(self.file.as_ref(), name, AtFlags::REMOVEDIR)
            .map_err(|source| self.io_error(std::io::Error::from(source)))
    }

    pub(crate) fn remove_file(&self, name: &str) -> Result<(), StorageHostError> {
        validate_component(name)?;
        rustix::fs::unlinkat(self.file.as_ref(), name, AtFlags::empty())
            .map_err(|source| self.io_error(std::io::Error::from(source)))
    }

    pub(crate) fn remove_file_if_exists(&self, name: &str) -> Result<(), StorageHostError> {
        match self.remove_file(name) {
            Ok(()) => Ok(()),
            Err(StorageHostError::RootIo { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) fn sync(&self) -> Result<(), StorageHostError> {
        self.file.sync_all().map_err(|source| self.io_error(source))
    }
}

fn writer_lock_failure(root: &Directory, source: FileLockError) -> StorageHostError {
    match source {
        FileLockError::Refused(_) => StorageHostError::SecondWriter,
        FileLockError::Io(source) => root.io_error(source),
    }
}

fn ensure_root_directory(root: &Path) -> Result<(), StorageHostError> {
    if fs::symlink_metadata(root).is_ok() {
        return Ok(());
    }
    let parent = root.parent().ok_or_else(|| StorageHostError::UnsafeRoot {
        path: root.to_path_buf(),
    })?;
    let name = root
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| StorageHostError::UnsafeRoot {
            path: root.to_path_buf(),
        })?;
    validate_component(name)?;
    let parent_fd = rustix::fs::open(
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|source| StorageHostError::RootIo {
        path: parent.to_path_buf(),
        source: std::io::Error::from(source),
    })?;
    match rustix::fs::mkdirat(&parent_fd, name, Mode::from_raw_mode(0o700)) {
        Ok(()) | Err(rustix::io::Errno::EXIST) => Ok(()),
        Err(source) => Err(StorageHostError::RootIo {
            path: root.to_path_buf(),
            source: std::io::Error::from(source),
        }),
    }
}

fn validate_component(name: &str) -> Result<(), StorageHostError> {
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\', '\0']) {
        return Err(StorageHostError::corrupt("physical-component"));
    }
    Ok(())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn validate_ancestors(path: &Path) -> Result<(), StorageHostError> {
    let policy = AncestorPolicy {
        canonicalize: false,
        include_self: false,
        owners: AncestorOwners::Any,
    };
    check_trusted_ancestors(path, policy).map_err(|error| match error {
        FileHygieneError::Io { path, source } => StorageHostError::RootIo { path, source },
        refusal => StorageHostError::UnsafeRoot {
            path: refusal.path().to_path_buf(),
        },
    })
}

#[cfg(test)]
thread_local! {
    static DIRECTORY_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn note_directory_scan() {
    DIRECTORY_SCANS.with(|cell| cell.set(cell.get().saturating_add(1)));
}

#[cfg(test)]
pub(crate) fn directory_scans() -> u64 {
    DIRECTORY_SCANS.with(std::cell::Cell::get)
}

pub(crate) fn scan_usage(
    directory: &Directory,
    maximum_entries: u64,
) -> Result<Usage, StorageHostError> {
    #[cfg(test)]
    note_directory_scan();
    let mut usage = Usage::default();
    scan(directory, maximum_entries, &mut usage)?;
    Ok(usage)
}

fn scan(
    directory: &Directory,
    maximum_entries: u64,
    usage: &mut Usage,
) -> Result<(), StorageHostError> {
    let remaining = maximum_entries.saturating_sub(usage.entries);
    let entries = directory.entries_prefix(remaining.saturating_add(1))?;
    if entries.len() as u64 > remaining {
        return Err(StorageHostError::StartupEntryLimit {
            count: usage.entries.saturating_add(entries.len() as u64),
            maximum: maximum_entries,
        });
    }
    for name in entries {
        scan_entry(directory, &name, maximum_entries, usage)?;
    }
    Ok(())
}

fn scan_entry(
    directory: &Directory,
    name: &str,
    maximum_entries: u64,
    usage: &mut Usage,
) -> Result<(), StorageHostError> {
    let metadata = directory
        .metadata(name)?
        .ok_or_else(|| directory.corrupt(name, "vanished-entry"))?;
    usage.entries = usage
        .entries
        .checked_add(1)
        .ok_or(StorageHostError::Arithmetic)?;
    if usage.entries > maximum_entries {
        return Err(StorageHostError::StartupEntryLimit {
            count: usage.entries,
            maximum: maximum_entries,
        });
    }
    usage.bytes = usage
        .bytes
        .checked_add(ENTRY_CHARGE)
        .ok_or(StorageHostError::Arithmetic)?;
    match metadata.kind {
        EntryKind::File => {
            let _ = directory.open_private(name, false)?;
            usage.files = usage
                .files
                .checked_add(1)
                .ok_or(StorageHostError::Arithmetic)?;
            usage.bytes = usage
                .bytes
                .checked_add(metadata.len)
                .ok_or(StorageHostError::Arithmetic)?;
        }
        EntryKind::Directory => {
            let child = directory.open_directory(name)?;
            scan(&child, maximum_entries, usage)?;
        }
        EntryKind::Symlink => return Err(directory.corrupt(name, "symlink")),
        EntryKind::Other => return Err(directory.corrupt(name, "file-type")),
    }
    Ok(())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
pub(crate) fn scan_root_usage(
    layout: &Layout,
    maximum_entries: u64,
) -> Result<(Usage, usize), StorageHostError> {
    let mut usage = Usage::default();
    let mut namespace_count = 0;
    let root_entries = layout
        .root
        .entries_bounded(maximum_entries.saturating_add(u64::from(layout.lost_and_found) + 1))?;
    for name in root_entries {
        if (layout.lost_and_found && name == LOST_AND_FOUND) || name == WORKSPACE {
            continue;
        }
        if name != "namespaces" {
            scan_entry(&layout.root, &name, maximum_entries, &mut usage)?;
            continue;
        }
        usage = usage_with_directory_entry(usage)?;
        let namespaces = layout.namespaces();
        for base in namespaces.entries_bounded(maximum_entries)? {
            namespace_count += 1;
            let mut charged = usage;
            match scan_entry(namespaces, &base, maximum_entries, &mut charged) {
                Ok(()) => usage = charged,
                Err(error) => {
                    let check = match &error {
                        StorageHostError::Corrupt { scope, .. } => *scope,
                        StorageHostError::UnsafeRoot { .. } => "unsafe-directory",
                        StorageHostError::RootIo { .. } => "io",
                        _ => return Err(error),
                    };
                    dekopon_core::warn_event!(
                        event: "storage_root_entry_ignored",
                        class: check,
                        error: &error,
                        category = "storage",
                        storage.namespace = %base,
                        storage.path = %namespaces.diagnostic_child(&base).display()
                    );
                }
            }
        }
    }
    Ok((usage, namespace_count))
}

#[cfg(test)]
mod tests {
    use std::io::{Error, ErrorKind};

    use super::{Directory, FileLockError, writer_lock_failure};
    use crate::StorageHostError;

    #[test]
    fn a_writer_lock_io_error_keeps_its_cause() {
        let temporary = tempfile::tempdir().expect("temporary root");
        let root = Directory::open_path(temporary.path(), false).expect("root directory");
        assert!(matches!(
            writer_lock_failure(&root, FileLockError::Io(Error::from(ErrorKind::Unsupported))),
            StorageHostError::RootIo { source, .. } if source.kind() == ErrorKind::Unsupported
        ));
    }
}
