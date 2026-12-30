use std::{
    collections::BTreeMap,
    io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

use tokio::{fs, net::UnixStream};

use crate::current_uid;

pub(super) const GATEWAYS: &str = "/tmp";
const LINK: &str = "fauxlack-0.sock";

fn prefix() -> String {
    format!("dekopon-gatewayd-{}-", current_uid())
}

pub(crate) async fn announce(socket: Option<&Path>) -> Option<tempfile::TempDir> {
    announce_in(Path::new(GATEWAYS), socket?).await
}

async fn announce_in(root: &Path, socket: &Path) -> Option<tempfile::TempDir> {
    match running(root).await {
        Ok(gateways) => {
            for gateway in gateways {
                if let Err(error) = remove_if_stale(&gateway).await {
                    tracing::debug!(name: "gateway.fauxlack.cleanup_failed", %error, "gateway.fauxlack.cleanup_failed");
                }
            }
        }
        Err(error) => {
            tracing::debug!(name: "gateway.fauxlack.scan_failed", %error, "gateway.fauxlack.scan_failed")
        }
    }
    let opened = directory(root).and_then(|directory| {
        link(directory.path(), socket)?;
        Ok(directory)
    });
    match opened {
        Ok(directory) => Some(directory),
        // `fauxlack post --socket` still reaches this gateway.
        Err(error) => {
            dekopon_core::warn_event!(
                event: "gateway_fauxlack_discovery_failed",
                class: error.kind(),
                error: &error
            );
            None
        }
    }
}

// Commands run by the same user find this process here, so the directory lives as long as it does.
fn directory(root: &Path) -> io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .prefix(&format!("{}{}-", prefix(), std::process::id()))
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(root)
}

fn link(directory: &Path, socket: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(std::path::absolute(socket)?, directory.join(LINK))
}

async fn running(directory: &Path) -> io::Result<Vec<PathBuf>> {
    let mut entries = fs::read_dir(directory).await?;
    let prefix = prefix();
    let mut found = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        if !entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(prefix.as_bytes())
        {
            continue;
        }
        let metadata = match entry.metadata().await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                tracing::debug!(name: "gateway.fauxlack.directory_gone", %error, "gateway.fauxlack.directory_gone");
                continue;
            }
            result => result?,
        };
        if metadata.is_dir() && metadata.uid() == current_uid() {
            found.push(entry.path());
        }
    }
    Ok(found)
}

async fn remove_if_stale(gateway: &Path) -> io::Result<()> {
    let link = gateway.join(LINK);
    if fs::symlink_metadata(&link).await?.is_symlink()
        && tokio::time::timeout(std::time::Duration::from_secs(1), connect(&link))
            .await??
            .is_none()
    {
        fs::remove_file(link).await?;
        fs::remove_dir(gateway).await?;
    }
    Ok(())
}

async fn connect(socket: &Path) -> io::Result<Option<UnixStream>> {
    match UnixStream::connect(socket).await {
        Ok(stream) => Ok(Some(stream)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
            ) =>
        {
            tracing::debug!(name: "gateway.fauxlack.stale_socket", %error, "gateway.fauxlack.stale_socket");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

async fn reach(socket: &Path, owner: u32) -> io::Result<Option<UnixStream>> {
    let Some(stream) = connect(socket).await? else {
        return Ok(None);
    };
    match stream.peer_cred() {
        Ok(peer) if peer.uid() == owner => Ok(Some(stream)),
        Ok(peer) => {
            tracing::debug!(name: "gateway.fauxlack.foreign_socket", { peer.uid = peer.uid() }, "gateway.fauxlack.foreign_socket");
            Ok(None)
        }
        Err(error) => {
            tracing::debug!(name: "gateway.fauxlack.unidentified_socket", %error, "gateway.fauxlack.unidentified_socket");
            Ok(None)
        }
    }
}

pub(super) async fn fauxlacks(directory: &Path) -> io::Result<BTreeMap<PathBuf, UnixStream>> {
    let mut found = BTreeMap::new();
    for gateway in running(directory).await? {
        let link = gateway.join(LINK);
        if let Some(stream) = reach(&link, current_uid()).await? {
            found.insert(fs::read_link(link).await?, stream);
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UnixListener;

    #[tokio::test]
    async fn fauxlack_reaches_a_socket_only_when_the_kernel_says_its_user_holds_it() {
        let sockets = crate::tests::temporary();
        let socket = sockets.path().join("dev.sock");
        let _listener = UnixListener::bind(&socket).unwrap();
        assert!(reach(&socket, current_uid()).await.unwrap().is_some());
        assert!(
            reach(&socket, current_uid().wrapping_add(1))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn fauxlack_finds_each_running_gateway_once_and_skips_a_dead_one() {
        let directory = crate::tests::temporary();
        let sockets = crate::tests::temporary();
        let live = sockets.path().join("dev.sock");
        let dead = sockets.path().join("dead.sock");
        let _listener = UnixListener::bind(&live).unwrap();
        drop(UnixListener::bind(&dead).unwrap());
        for (pid, socket) in [(1, &live), (2, &live), (3, &dead)] {
            let gateway = directory.path().join(format!("{}{pid}-", prefix()));
            std::fs::create_dir(&gateway).unwrap();
            link(&gateway, socket).unwrap();
        }
        let found = fauxlacks(directory.path()).await.unwrap();
        assert_eq!(found.into_keys().collect::<Vec<_>>(), [live]);
    }

    #[tokio::test]
    async fn announcing_removes_only_dead_gateway_links_and_their_empty_directories() {
        let directory = crate::tests::temporary();
        let root = directory.path();
        let [live, new, missing, refused] =
            ["live", "new", "missing", "refused"].map(|name| root.join(name));
        let _listeners = [&live, &new].map(|path| UnixListener::bind(path).unwrap());
        drop(UnixListener::bind(&refused).unwrap());
        let [running, gone, closed, pending, occupied, ordinary] = [1, 2, 3, 4, 5, 6].map(|pid| {
            let path = root.join(format!("{}{pid}-", prefix()));
            std::fs::create_dir(&path).unwrap();
            path
        });
        let other = root.join(format!(
            "dekopon-gatewayd-{}-1-",
            current_uid().wrapping_add(1)
        ));
        std::fs::create_dir(&other).unwrap();
        link(&running, &live).unwrap();
        link(&closed, &refused).unwrap();
        for gateway in [&gone, &other, &occupied] {
            link(gateway, &missing).unwrap();
        }
        std::fs::write(ordinary.join(LINK), "keep").unwrap();
        std::fs::write(occupied.join("extra"), "keep").unwrap();

        let announced = announce_in(root, &new).await.unwrap();
        assert!(!gone.exists() && !closed.exists());
        assert_eq!(std::fs::read_link(running.join(LINK)).unwrap(), live);
        assert_eq!(
            std::fs::read_link(announced.path().join(LINK)).unwrap(),
            new
        );
        assert!(pending.is_dir() && refused.exists());
        assert_eq!(std::fs::read_link(other.join(LINK)).unwrap(), missing);
        assert!(ordinary.join(LINK).is_file());
        assert!(occupied.join("extra").is_file());
        assert!(!occupied.join(LINK).is_symlink());
    }

    #[tokio::test]
    async fn fauxlack_ignores_other_links_in_the_gateway_directory() {
        let directory = crate::tests::temporary();
        let sockets = crate::tests::temporary();
        let [chat, pretend] = ["dev.sock", "pretend.sock"].map(|name| sockets.path().join(name));
        let _listeners = [&chat, &pretend].map(|path| UnixListener::bind(path).unwrap());
        let gateway = directory.path().join(format!("{}1-", prefix()));
        std::fs::create_dir(&gateway).unwrap();
        std::os::unix::fs::symlink(chat, gateway.join("other.sock")).unwrap();
        link(&gateway, &pretend).unwrap();
        let found = fauxlacks(directory.path()).await.unwrap();
        assert_eq!(found.into_keys().collect::<Vec<_>>(), [pretend]);
    }
}
