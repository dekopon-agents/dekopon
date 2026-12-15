use std::{
    io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
    sync::Arc,
    time::Duration,
};

use thiserror::Error;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    task::JoinSet,
    time::timeout,
};

use super::{History, Message};
use crate::current_uid;

const SOCKET: &str = "status.sock";
const DEADLINE: Duration = Duration::from_secs(2);
const LIMIT: u64 = 4096;

#[derive(Debug, Error)]
pub enum LookupError {
    #[error(
        "expected a Slack message link (https://workspace.slack.com/archives/CHANNEL/pTIMESTAMP)"
    )]
    Link,
    #[error("message lookup requires the gateway user")]
    Owner,
    #[error("no running Slack gateway found for this user")]
    Unavailable,
    #[error("multiple gateways found, specify --pid")]
    Ambiguous,
    #[error("message lookup failed")]
    Io(#[from] io::Error),
    #[error("message lookup timed out")]
    Timeout(#[from] tokio::time::error::Elapsed),
}

fn prefix(pid: Option<u32>) -> String {
    let mut prefix = format!("dekopon-gatewayd-{}-", current_uid());
    if let Some(pid) = pid {
        prefix.push_str(&format!("{pid}-"));
    }
    prefix
}

fn check_peer(stream: &UnixStream, owner: u32) -> Result<(), LookupError> {
    if stream.peer_cred()?.uid() != owner {
        return Err(LookupError::Owner);
    }
    Ok(())
}

pub(crate) fn listen(history: Arc<History>, tasks: &mut JoinSet<()>) -> io::Result<()> {
    let directory = tempfile::Builder::new()
        .prefix(&prefix(Some(std::process::id())))
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in("/tmp")?;
    let listener = UnixListener::bind(directory.path().join(SOCKET))?;
    tasks.spawn(async move {
        let _directory = directory;
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(peer) => peer,
                Err(error) => {
                    dekopon_core::error_event!(
                        event: "gateway_message_status_listener_failed",
                        class: error.kind(),
                        error: &error
                    );
                    return;
                }
            };
            if let Err(error) = respond(stream, &history).await {
                dekopon_core::warn_event!(
                    event: "gateway_message_status_request_failed",
                    class: "lookup",
                    error: &error
                );
            }
        }
    });
    Ok(())
}

async fn read(stream: &mut UnixStream) -> io::Result<String> {
    let mut text = String::new();
    let size = stream.take(LIMIT + 1).read_to_string(&mut text).await?;
    if size == 0 || text.len() as u64 > LIMIT {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(text)
}

async fn respond(mut stream: UnixStream, history: &History) -> Result<(), LookupError> {
    check_peer(&stream, current_uid())?;
    timeout(DEADLINE, async {
        let message = Message::from_link(&read(&mut stream).await?)?;
        stream
            .write_all(history.answer(&message).as_bytes())
            .await?;
        Ok(())
    })
    .await?
}

async fn connect(directory: &Path, pid: Option<u32>) -> Result<UnixStream, LookupError> {
    let mut entries = tokio::fs::read_dir(directory).await?;
    let prefix = prefix(pid);
    let mut found = None;
    while let Some(entry) = entries.next_entry().await? {
        if !entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(prefix.as_bytes())
        {
            continue;
        }
        let metadata = entry.metadata().await?;
        if !metadata.is_dir() || metadata.uid() != current_uid() {
            continue;
        }
        match UnixStream::connect(entry.path().join(SOCKET)).await {
            Ok(stream) => {
                check_peer(&stream, current_uid())?;
                if found.replace(stream).is_some() {
                    return Err(LookupError::Ambiguous);
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
                ) =>
            {
                tracing::debug!(%error, "gateway.message_status.stale_socket");
            }
            Err(error) => return Err(error.into()),
        }
    }
    found.ok_or(LookupError::Unavailable)
}

pub async fn lookup(link: &str, pid: Option<u32>) -> Result<String, LookupError> {
    let message = Message::from_link(link)?;
    let request = format!(
        "https://{}/archives/{}/p{}",
        message.workspace, message.channel, message.stamp
    );
    timeout(DEADLINE, async {
        let mut stream = connect(Path::new("/tmp"), pid).await?;
        stream.write_all(request.as_bytes()).await?;
        stream.shutdown().await?;
        Ok(read(&mut stream).await?)
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn the_socket_checks_the_kernel_uid_and_bounds_a_stalled_request() {
        let (server, _client) = UnixStream::pair().unwrap();
        assert!(matches!(
            check_peer(&server, current_uid().wrapping_add(1)),
            Err(LookupError::Owner)
        ));
        assert!(matches!(
            respond(server, &History::default()).await,
            Err(LookupError::Timeout(_))
        ));
    }

    #[tokio::test]
    async fn a_stale_socket_after_a_crash_cannot_answer_for_a_restarted_gateway() {
        let directory = crate::tests::temporary();
        let stale = directory.path().join(prefix(None));
        std::fs::create_dir(&stale).unwrap();
        drop(UnixListener::bind(stale.join(SOCKET)).unwrap());
        assert!(matches!(
            connect(directory.path(), None).await,
            Err(LookupError::Unavailable)
        ));
        let live = directory.path().join(prefix(Some(1)));
        std::fs::create_dir(&live).unwrap();
        let listener = UnixListener::bind(live.join(SOCKET)).unwrap();
        let _client = connect(directory.path(), None).await.unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        check_peer(&stream, current_uid()).unwrap();
    }
}
