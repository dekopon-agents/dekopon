use std::{
    fs::{self, Metadata, Permissions},
    io,
    os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    fs as files,
    net::{UnixListener, UnixStream},
    time::timeout,
};

use crate::transport::TransportError;

fn insecure(path: &Path) -> TransportError {
    TransportError::InsecureSocket {
        path: path.display().to_string(),
    }
}

fn private(metadata: &Metadata) -> bool {
    metadata.uid() == rustix::process::geteuid().as_raw() && metadata.mode() & 0o077 == 0
}

fn private_socket(metadata: &Metadata) -> bool {
    metadata.file_type().is_socket() && private(metadata) && metadata.nlink() == 1
}

pub(super) async fn bind(path: &Path) -> Result<(UnixListener, SocketGuard), TransportError> {
    let parent = path.parent().ok_or_else(|| insecure(path))?;
    let directory = files::metadata(parent).await.map_err(TransportError::Io)?;
    if !directory.is_dir() || !private(&directory) {
        return Err(insecure(parent));
    }
    let stale = match files::symlink_metadata(path).await {
        Ok(existing) => {
            if !private_socket(&existing) {
                return Err(insecure(path));
            }
            match timeout(Duration::from_secs(1), UnixStream::connect(path)).await {
                Ok(Err(error)) if error.kind() == io::ErrorKind::ConnectionRefused => {
                    tracing::debug!(name: "gateway.fauxlack.stale_socket", %error, "gateway.fauxlack.stale_socket");
                }
                Ok(Ok(_)) => return Err(TransportError::Io(io::ErrorKind::AddrInUse.into())),
                Ok(Err(error)) => return Err(TransportError::Io(error)),
                Err(error) => return Err(TransportError::Io(error.into())),
            }
            Some(existing)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(TransportError::Io(error)),
    };
    publish(path, stale.as_ref())
}

fn publish(
    path: &Path,
    stale: Option<&Metadata>,
) -> Result<(UnixListener, SocketGuard), TransportError> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(insecure(path));
    };
    // Bind before unlinking so a stale listener's guard cannot mistake a reused inode for its own.
    let (listener, staged) = tempfile::Builder::new()
        .prefix("")
        .rand_bytes(name.len())
        .make_in(parent, |candidate| {
            if candidate
                .file_name()
                .is_some_and(|leaf| leaf.eq_ignore_ascii_case(name))
            {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            UnixListener::bind(candidate)
        })
        .map_err(TransportError::Io)?
        .into_parts();
    fs::set_permissions(&staged, Permissions::from_mode(0o600)).map_err(TransportError::Io)?;
    let metadata = fs::symlink_metadata(&staged).map_err(TransportError::Io)?;
    if !private_socket(&metadata) {
        return Err(insecure(path));
    }
    if let Some(existing) = stale {
        let current = fs::symlink_metadata(path).map_err(TransportError::Io)?;
        if !private_socket(&current) || !same_file(existing, &current) {
            return Err(insecure(path));
        }
        fs::remove_file(path).map_err(TransportError::Io)?;
    }
    staged
        .persist_noclobber(path)
        .map_err(|error| TransportError::Io(error.error))?;
    let guard = SocketGuard {
        path: path.to_owned(),
        metadata,
    };
    Ok((listener, guard))
}

fn same_file(first: &Metadata, second: &Metadata) -> bool {
    first.dev() == second.dev() && first.ino() == second.ino()
}

pub(super) struct SocketGuard {
    path: PathBuf,
    metadata: Metadata,
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        let removed = fs::symlink_metadata(&self.path).and_then(|current| {
            if current.file_type().is_socket() && same_file(&self.metadata, &current) {
                fs::remove_file(&self.path)?;
            }
            Ok(())
        });
        if let Err(error) = removed
            && error.kind() != io::ErrorKind::NotFound
        {
            dekopon_core::warn_event!(event: "gateway_fauxlack_cleanup_failed", class: error.kind(), error: &error);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::temporary;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[tokio::test]
    async fn a_stale_socket_is_replaced_and_the_old_guard_leaves_the_new_socket_alone() {
        let directory = temporary();
        let path = directory.path().join("pretend.sock");
        let (first, old_guard) = bind(&path).await.unwrap();
        drop(first);
        let (_second, guard) = bind(&path).await.unwrap();
        drop(old_guard);
        UnixStream::connect(&path).await.unwrap();
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
        drop(guard);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn a_second_gateway_leaves_the_first_reachable_at_its_path() {
        let directory = temporary();
        let path = directory.path().join("pretend.sock");
        let (first, _guard) = bind(&path).await.unwrap();
        assert!(
            matches!(bind(&path).await, Err(TransportError::Io(error)) if error.kind() == io::ErrorKind::AddrInUse)
        );
        let mut caller = UnixStream::connect(&path).await.unwrap();
        caller.write_all(b"hello").await.unwrap();
        let mut bytes = [0; 5];
        timeout(Duration::from_secs(2), async {
            loop {
                let (mut stream, _) = first.accept().await.unwrap();
                if stream.read(&mut bytes).await.unwrap() != 0 {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(&bytes, b"hello");
    }

    #[tokio::test]
    async fn a_file_where_the_socket_belongs_is_refused_and_kept() {
        let directory = temporary();
        let path = directory.path().join("taken.sock");
        fs::write(&path, "not a socket").unwrap();
        fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
        assert!(
            matches!(bind(&path).await, Err(TransportError::InsecureSocket { path: refused }) if refused == path.display().to_string())
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "not a socket");
    }

    #[tokio::test]
    async fn only_a_private_single_link_socket_in_a_private_directory_is_replaceable() {
        let directory = temporary();
        let path = directory.path().join("pretend.sock");
        fs::set_permissions(directory.path(), Permissions::from_mode(0o755)).unwrap();
        assert!(matches!(
            bind(&path).await,
            Err(TransportError::InsecureSocket { .. })
        ));
        fs::set_permissions(directory.path(), Permissions::from_mode(0o700)).unwrap();
        drop(UnixListener::bind(&path).unwrap());
        fs::set_permissions(&path, Permissions::from_mode(0o666)).unwrap();
        assert!(matches!(
            bind(&path).await,
            Err(TransportError::InsecureSocket { .. })
        ));
        fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
        let link = directory.path().join("alias");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(matches!(
            bind(&link).await,
            Err(TransportError::InsecureSocket { .. })
        ));
        fs::hard_link(&path, directory.path().join("second")).unwrap();
        assert!(matches!(
            bind(&path).await,
            Err(TransportError::InsecureSocket { .. })
        ));
        assert_eq!(fs::metadata(&path).unwrap().nlink(), 2);
    }
}
