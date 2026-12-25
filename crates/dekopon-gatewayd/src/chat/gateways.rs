use std::{
    collections::BTreeMap,
    io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

use tokio::net::UnixStream;

use crate::{ResolvedConfig, TransportConfig, current_uid};

pub(super) const GATEWAYS: &str = "/tmp";
const CHAT_LINK: &str = "chat-";
const FAUXLACK_LINK: &str = "fauxlack-";

fn prefix() -> String {
    format!("dekopon-gatewayd-{}-", current_uid())
}

pub(crate) fn open_command_sockets(config: &ResolvedConfig) -> Option<tempfile::TempDir> {
    let chats: Vec<_> = config
        .transports
        .iter()
        .filter_map(TransportConfig::local_socket)
        .collect();
    if chats.is_empty() && config.fauxlack_socket.is_none() {
        return None;
    }
    let opened = directory().and_then(|directory| {
        link_chats(directory.path(), chats.into_iter())?;
        link(
            directory.path(),
            FAUXLACK_LINK,
            config.fauxlack_socket.as_deref().into_iter(),
        )?;
        Ok(directory)
    });
    match opened {
        Ok(directory) => Some(directory),
        // `chat --socket` still reaches this gateway.
        Err(error) => {
            dekopon_core::warn_event!(
                event: "gateway_chat_discovery_failed",
                class: error.kind(),
                error: &error
            );
            None
        }
    }
}

// Commands run by the same user find this process here, so the directory lives as long as it does.
fn directory() -> io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .prefix(&format!("{}{}-", prefix(), std::process::id()))
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(GATEWAYS)
}

fn link_chats<'a>(directory: &Path, sockets: impl Iterator<Item = &'a Path>) -> io::Result<()> {
    link(directory, CHAT_LINK, sockets)
}

fn link<'a>(
    directory: &Path,
    name: &str,
    sockets: impl Iterator<Item = &'a Path>,
) -> io::Result<()> {
    for (index, socket) in sockets.enumerate() {
        std::os::unix::fs::symlink(
            std::path::absolute(socket)?,
            directory.join(format!("{name}{index}.sock")),
        )?;
    }
    Ok(())
}

async fn running(directory: &Path) -> io::Result<Vec<PathBuf>> {
    let mut entries = tokio::fs::read_dir(directory).await?;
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
        let metadata = entry.metadata().await?;
        if metadata.is_dir() && metadata.uid() == current_uid() {
            found.push(entry.path());
        }
    }
    Ok(found)
}

async fn reach(socket: &Path, owner: u32) -> io::Result<Option<UnixStream>> {
    let stream = match UnixStream::connect(socket).await {
        Ok(stream) => stream,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
            ) =>
        {
            tracing::debug!(%error, "gateway.chat.stale_socket");
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    match stream.peer_cred() {
        Ok(peer) if peer.uid() == owner => Ok(Some(stream)),
        Ok(peer) => {
            tracing::debug!(peer.uid = peer.uid(), "gateway.chat.foreign_socket");
            Ok(None)
        }
        Err(error) => {
            tracing::debug!(%error, "gateway.chat.unidentified_socket");
            Ok(None)
        }
    }
}

pub(super) async fn chats(directory: &Path) -> io::Result<BTreeMap<PathBuf, UnixStream>> {
    linked(directory, CHAT_LINK).await
}

pub(super) async fn fauxlacks(directory: &Path) -> io::Result<BTreeMap<PathBuf, UnixStream>> {
    linked(directory, FAUXLACK_LINK).await
}

async fn linked(directory: &Path, name: &str) -> io::Result<BTreeMap<PathBuf, UnixStream>> {
    let mut found = BTreeMap::new();
    for gateway in running(directory).await? {
        let mut links = tokio::fs::read_dir(gateway).await?;
        while let Some(link) = links.next_entry().await? {
            if !link
                .file_name()
                .as_encoded_bytes()
                .starts_with(name.as_bytes())
            {
                continue;
            }
            // A socket path can be longer than the kernel accepts for a direct connection, and the
            // short link to it is not.
            if let Some(stream) = reach(&link.path(), current_uid()).await? {
                found.insert(tokio::fs::read_link(link.path()).await?, stream);
            }
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UnixListener;

    #[tokio::test]
    async fn chat_reaches_a_socket_only_when_the_kernel_says_its_user_holds_it() {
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
    async fn chat_finds_each_running_gateway_once_and_skips_a_dead_one() {
        let directory = crate::tests::temporary();
        let sockets = crate::tests::temporary();
        let live = sockets.path().join("dev.sock");
        let dead = sockets.path().join("dead.sock");
        let _listener = UnixListener::bind(&live).unwrap();
        drop(UnixListener::bind(&dead).unwrap());
        for (pid, socket) in [(1, &live), (2, &live), (3, &dead)] {
            let gateway = directory.path().join(format!("{}{pid}-", prefix()));
            std::fs::create_dir(&gateway).unwrap();
            link_chats(&gateway, [socket.as_path()].into_iter()).unwrap();
        }
        let found = chats(directory.path()).await.unwrap();
        assert_eq!(found.into_keys().collect::<Vec<_>>(), [live]);
    }

    #[tokio::test]
    async fn chat_and_fauxlack_each_find_only_their_own_socket_of_one_gateway() {
        let directory = crate::tests::temporary();
        let sockets = crate::tests::temporary();
        let [chat, pretend] = ["dev.sock", "pretend.sock"].map(|name| sockets.path().join(name));
        let _listeners = [&chat, &pretend].map(|path| UnixListener::bind(path).unwrap());
        let gateway = directory.path().join(format!("{}1-", prefix()));
        std::fs::create_dir(&gateway).unwrap();
        link_chats(&gateway, [chat.as_path()].into_iter()).unwrap();
        link(&gateway, FAUXLACK_LINK, [pretend.as_path()].into_iter()).unwrap();
        let found = chats(directory.path()).await.unwrap();
        assert_eq!(found.into_keys().collect::<Vec<_>>(), [chat]);
        let found = fauxlacks(directory.path()).await.unwrap();
        assert_eq!(found.into_keys().collect::<Vec<_>>(), [pretend]);
    }
}
