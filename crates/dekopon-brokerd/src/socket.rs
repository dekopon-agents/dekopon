use std::{
    fs, io,
    os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    time::Duration,
};

use dekopon_broker_protocol::{ipc_socket_mode, secure_socket, secure_socket_parent};
use dekopon_core::{AncestorOwners, AncestorPolicy, FileHygieneError, check_trusted_ancestors};
use rustix::fs::{CWD, RenameFlags, renameat_with};
use thiserror::Error;
use tokio::{
    net::{UnixListener, UnixStream},
    time::timeout,
};

const SOCKET_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

#[must_use]
pub fn current_uid() -> u32 {
    rustix::process::geteuid().as_raw()
}

pub fn validate_private_parent(path: &Path, expected_uid: u32) -> Result<(), SocketError> {
    let parent = path.parent().ok_or_else(|| SocketError::MissingParent {
        path: path.to_path_buf(),
    })?;
    let parent = fs::canonicalize(parent).map_err(|source| SocketError::Metadata {
        path: parent.to_path_buf(),
        source,
    })?;
    validate_ancestors(&parent)?;
    let metadata = fs::symlink_metadata(&parent).map_err(|source| SocketError::Metadata {
        path: parent.clone(),
        source,
    })?;
    if !metadata.file_type().is_dir()
        || metadata.uid() != expected_uid
        || metadata.permissions().mode() & 0o077 != 0
    {
        return Err(SocketError::InsecureParent { path: parent });
    }
    Ok(())
}

pub fn validate_socket_parent(path: &Path, expected_uid: u32) -> Result<fs::Metadata, SocketError> {
    let parent = path.parent().ok_or_else(|| SocketError::MissingParent {
        path: path.to_path_buf(),
    })?;
    let metadata = fs::symlink_metadata(parent).map_err(|source| SocketError::Metadata {
        path: parent.to_path_buf(),
        source,
    })?;
    if !secure_socket_parent(&metadata, expected_uid) {
        return Err(SocketError::InsecureParent {
            path: parent.to_path_buf(),
        });
    }
    let canonical = fs::canonicalize(parent).map_err(|source| SocketError::Metadata {
        path: parent.to_path_buf(),
        source,
    })?;
    validate_ancestors(&canonical)?;
    Ok(metadata)
}

pub fn validate_owned_file(path: &Path, expected_uid: u32) -> Result<(), SocketError> {
    let parent = path.parent().ok_or_else(|| SocketError::MissingParent {
        path: path.to_path_buf(),
    })?;
    let parent = fs::canonicalize(parent).map_err(|source| SocketError::Metadata {
        path: parent.to_path_buf(),
        source,
    })?;
    validate_ancestors(&parent)?;
    let parent_metadata =
        fs::symlink_metadata(&parent).map_err(|source| SocketError::Metadata {
            path: parent.clone(),
            source,
        })?;
    if !parent_metadata.file_type().is_dir()
        || parent_metadata.uid() != expected_uid
        || parent_metadata.permissions().mode() & 0o022 != 0
    {
        return Err(SocketError::InsecureFileParent { path: parent });
    }
    let metadata = fs::symlink_metadata(path).map_err(|source| SocketError::Metadata {
        path: path.to_path_buf(),
        source,
    })?;
    if !metadata.file_type().is_file()
        || metadata.uid() != expected_uid
        || metadata.permissions().mode() & 0o022 != 0
        || metadata.nlink() != 1
    {
        return Err(SocketError::InsecureFile {
            path: path.to_path_buf(),
        });
    }
    Ok(())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn validate_ancestors(path: &Path) -> Result<(), SocketError> {
    let policy = AncestorPolicy {
        canonicalize: false,
        include_self: true,
        owners: AncestorOwners::Any,
    };
    check_trusted_ancestors(path, policy).map_err(|error| match error {
        FileHygieneError::Io { path, source } => SocketError::Metadata { path, source },
        refusal => SocketError::InsecureAncestor {
            path: refusal.path().to_path_buf(),
        },
    })
}

pub async fn bind(
    path: &Path,
    expected_uid: u32,
) -> Result<(UnixListener, SocketGuard), SocketError> {
    let parent = validate_socket_parent(path, expected_uid)?;
    remove_stale(path, expected_uid, &parent).await?;
    bind_new(path, expected_uid, &parent)
}

fn bind_new(
    path: &Path,
    expected_uid: u32,
    parent: &fs::Metadata,
) -> Result<(UnixListener, SocketGuard), SocketError> {
    let (Some(directory), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(SocketError::MissingParent {
            path: path.to_path_buf(),
        });
    };
    let bind_error = |source| SocketError::Bind {
        path: path.to_path_buf(),
        source,
    };
    // Bind a name of the same byte length so the Unix socket address limit still applies.
    let (listener, mut staged) = tempfile::Builder::new()
        .prefix("")
        .rand_bytes(name.len())
        .make_in(directory, |candidate| {
            if candidate
                .file_name()
                .is_some_and(|leaf| leaf.eq_ignore_ascii_case(name))
            {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            UnixListener::bind(candidate)
        })
        .map_err(bind_error)?
        .into_parts();
    let permissions_error = |source| SocketError::Permissions {
        path: path.to_path_buf(),
        source,
    };
    let mode = ipc_socket_mode(parent);
    if mode == 0o660 {
        std::os::unix::fs::chown(&staged, None, Some(parent.gid())).map_err(permissions_error)?;
    }
    fs::set_permissions(&staged, fs::Permissions::from_mode(mode)).map_err(permissions_error)?;
    let metadata = fs::symlink_metadata(&staged).map_err(|source| SocketError::Metadata {
        path: path.to_path_buf(),
        source,
    })?;
    if !secure_socket(&metadata, expected_uid, parent) {
        return Err(SocketError::InsecureSocket {
            path: path.to_path_buf(),
        });
    }
    // A hard-link fallback would briefly expose two links, which clients reject.
    renameat_with(CWD, &*staged, CWD, path, RenameFlags::NOREPLACE)
        .map_err(|error| bind_error(error.into()))?;
    staged.disable_cleanup(true);
    Ok((
        listener,
        SocketGuard {
            path: path.to_path_buf(),
            device: metadata.dev(),
            inode: metadata.ino(),
        },
    ))
}

async fn remove_stale(
    path: &Path,
    expected_uid: u32,
    parent: &fs::Metadata,
) -> Result<(), SocketError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(SocketError::Metadata {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    if !secure_socket(&metadata, expected_uid, parent) {
        return Err(SocketError::InsecureSocket {
            path: path.to_path_buf(),
        });
    }
    match timeout(SOCKET_PROBE_TIMEOUT, UnixStream::connect(path)).await {
        Ok(Ok(_)) => Err(SocketError::AlreadyRunning {
            path: path.to_path_buf(),
        }),
        Ok(Err(error))
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
            ) =>
        {
            fs::remove_file(path).map_err(|source| SocketError::RemoveStale {
                path: path.to_path_buf(),
                source,
            })
        }
        Ok(Err(source)) => Err(SocketError::Probe {
            path: path.to_path_buf(),
            source,
        }),
        Err(_) => Err(SocketError::ProbeTimeout {
            path: path.to_path_buf(),
        }),
    }
}

#[derive(Debug)]
pub struct SocketGuard {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl SocketGuard {
    pub fn cleanup(&mut self) -> Result<(), SocketError> {
        let metadata = match fs::symlink_metadata(&self.path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(source) => {
                return Err(SocketError::Metadata {
                    path: self.path.clone(),
                    source,
                });
            }
        };
        if !metadata.file_type().is_socket()
            || metadata.dev() != self.device
            || metadata.ino() != self.inode
        {
            return Err(SocketError::SocketReplaced {
                path: self.path.clone(),
            });
        }
        fs::remove_file(&self.path).map_err(|source| SocketError::Cleanup {
            path: self.path.clone(),
            source,
        })?;
        Ok(())
    }
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        #[allow(
            clippy::let_underscore_must_use,
            reason = "the last-resort teardown for a guard nobody called `cleanup` on; a Drop cannot report a SocketError and the explicit path already does"
        )]
        let _ = self.cleanup();
    }
}

#[derive(Debug, Error)]
pub enum SocketError {
    #[error("path has no parent: {path}")]
    MissingParent { path: PathBuf },
    #[error("could not inspect path: {path}")]
    Metadata {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error(
        "parent directory must be server-owned, non-symlink, private or IPC-group traversable, without group writes or others access: {path}"
    )]
    InsecureParent { path: PathBuf },
    #[error("path ancestor must be a directory without unprotected group/world writes: {path}")]
    InsecureAncestor { path: PathBuf },
    #[error("file parent must be owned by the server UID and not group/world writable: {path}")]
    InsecureFileParent { path: PathBuf },
    #[error(
        "file must be regular, single-link, owned by the server UID, and not group/world writable: {path}"
    )]
    InsecureFile { path: PathBuf },
    #[error(
        "socket must be server-owned and single-link, mode 0600 or 0660 in its parent IPC group: {path}"
    )]
    InsecureSocket { path: PathBuf },
    #[error("a broker is already listening at {path}")]
    AlreadyRunning { path: PathBuf },
    #[error("could not safely probe existing broker socket at {path}")]
    Probe {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("timed out while probing existing broker socket at {path}")]
    ProbeTimeout { path: PathBuf },
    #[error("could not remove stale broker socket at {path}")]
    RemoveStale {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not bind broker socket at {path}")]
    Bind {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("could not make broker socket private at {path}")]
    Permissions {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("broker socket path was replaced; refusing to remove it: {path}")]
    SocketReplaced { path: PathBuf },
    #[error("could not remove broker socket at {path}")]
    Cleanup {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

#[tokio::test]
async fn publication_preserves_a_socket_created_after_the_stale_check() {
    let uid = current_uid();
    let directory = tempfile::tempdir().unwrap();
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = directory.path().join("broker.sock");
    let parent = validate_socket_parent(&path, uid).unwrap();
    remove_stale(&path, uid, &parent).await.unwrap();
    let (_listener, mut guard) = bind(&path, uid).await.unwrap();

    assert!(matches!(
        bind_new(&path, uid, &parent),
        Err(SocketError::Bind { source, .. }) if source.kind() == io::ErrorKind::AlreadyExists
    ));
    UnixStream::connect(&path).await.unwrap();
    guard
        .cleanup()
        .expect("the first broker still owns the socket");
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
}
