use std::{fs, io, os::unix::fs::PermissionsExt as _, path::Path, sync::Arc, time::Duration};

use dekopon_core::Redacted;

use super::{CredentialFile, CredentialMemory, RefreshClient, Subscription, load};

type PendingWrite = (
    Redacted<Vec<u8>>,
    tokio::sync::oneshot::Sender<Result<(), io::ErrorKind>>,
);

pub(crate) fn held_persist<S: Subscription>(
    endpoints: S::Endpoints,
    original: &S::Credentials,
) -> (
    Arc<CredentialMemory<S>>,
    tokio::sync::mpsc::Receiver<PendingWrite>,
) {
    let (writes, pending) = tokio::sync::mpsc::channel(2);
    let memory = CredentialMemory::with_endpoints(
        &serde_json::to_vec(original).unwrap(),
        move |document| {
            let (done, wait) = tokio::sync::oneshot::channel();
            writes.try_send((document, done)).unwrap();
            async move { wait.await.unwrap() }
        },
        endpoints,
    )
    .unwrap();
    (Arc::new(memory), pending)
}

pub(crate) async fn interrupted_drain<S: Subscription>(
    endpoints: S::Endpoints,
    original: &S::Credentials,
    client: &RefreshClient,
) {
    let (memory, mut pending) = held_persist::<S>(endpoints, original);
    let mut first = Box::pin(memory.current(client));
    let (document, release) = tokio::select! {
        _ = &mut first => panic!("returned before persistence"),
        write = pending.recv() => write.unwrap(),
    };
    release.send(Err(io::ErrorKind::Interrupted)).unwrap();
    first.await.unwrap();

    let (retried, cancelled) = tokio::select! {
        () = memory.drain() => panic!("drain skipped the pending document"),
        write = pending.recv() => write.unwrap(),
    };
    assert!(cancelled.is_closed());
    assert!(retried == document);

    for result in [Err(io::ErrorKind::PermissionDenied), Ok(())] {
        let mut drain = Box::pin(memory.drain());
        let (retried, release) = tokio::select! {
            () = &mut drain => panic!("drain lost the pending document"),
            write = pending.recv() => write.unwrap(),
        };
        assert!(retried == document);
        release.send(result).unwrap();
        drain.await;
    }
    assert!(memory.admission.is_closed());
    memory.drain().await;
    assert!(pending.try_recv().is_err());
}

pub(crate) const WRITABLE: u32 = 0o700;
pub(crate) const READ_ONLY: u32 = 0o500;
// A file here can be replaced, but the folder cannot be opened, so the sync after the rename fails.
pub(crate) const UNSYNCABLE: u32 = 0o300;

pub(crate) fn set_mode(folder: &Path, mode: u32) {
    fs::set_permissions(folder, fs::Permissions::from_mode(mode)).unwrap();
}

pub(crate) async fn rotate_as_the_folder_turns_read_only<S: Subscription>(
    holder: &Arc<CredentialFile<S>>,
    client: &RefreshClient,
    accepted: tokio::sync::oneshot::Receiver<()>,
    release: std::sync::mpsc::Sender<()>,
) -> S::Resolved {
    let mut rotation = Box::pin(holder.current(client));
    tokio::select! {
        _ = &mut rotation => panic!("returned before the token endpoint answered"),
        ready = accepted => ready.unwrap(),
    }
    set_mode(holder.path().parent().unwrap(), READ_ONLY);
    release.send(()).unwrap();
    rotation.await.unwrap()
}

pub(crate) async fn rotate_into_a_read_only_folder<S: Subscription>(
    holder: &Arc<CredentialFile<S>>,
    client: &RefreshClient,
    accepted: tokio::sync::oneshot::Receiver<()>,
    release: std::sync::mpsc::Sender<()>,
) {
    let spent = load::<S>(holder.path()).unwrap();
    rotate_as_the_folder_turns_read_only(holder, client, accepted, release).await;
    assert!(load::<S>(holder.path()).unwrap() == spent);
    assert!(holder.snapshot().unwrap() != spent);
}

pub(crate) async fn unsaved_until_the_folder_is_writable<S: Subscription>(
    holder: &Arc<CredentialFile<S>>,
    client: &RefreshClient,
    accepted: tokio::sync::oneshot::Receiver<()>,
    release: std::sync::mpsc::Sender<()>,
    save_failed: &str,
) -> [S::Resolved; 2] {
    use tracing_subscriber::prelude::*;

    let capture = dekopon_test_support::CaptureLayer::new();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .set_default();
    let failures = || {
        capture
            .records()
            .iter()
            .filter(|record| record.field("message") == Some(save_failed))
            .count()
    };
    let path = holder.path();
    let spent = load::<S>(path).unwrap();
    rotate_into_a_read_only_folder(holder, client, accepted, release).await;
    let rotated = holder.snapshot().unwrap();
    assert_eq!(failures(), 1);

    let unsaved = holder.current(client).await.unwrap();
    assert!(load::<S>(path).unwrap() == spent);
    assert!(holder.snapshot().unwrap() == rotated);
    assert_eq!(failures(), 2);

    set_mode(path.parent().unwrap(), WRITABLE);
    let saved = holder.current(client).await.unwrap();
    assert!(load::<S>(path).unwrap() == rotated);
    assert_eq!(failures(), 2);
    [unsaved, saved]
}

pub(crate) async fn used_in_a_turn_while_busy<S: Subscription>(
    holder: &Arc<CredentialFile<S>>,
    client: &RefreshClient,
) -> [S::Resolved; 2] {
    tokio::time::pause();
    let turn = async || {
        tokio::select! {
            biased;
            () = tokio::time::sleep(client.timeout) => panic!("the turn's deadline came first"),
            resolved = holder.current(client) => resolved.unwrap(),
        }
    };

    let (file, _) = dekopon_core::private_file::open_lock_file(holder.path()).unwrap();
    let other_process = dekopon_concurrency::FileLock::new("test.holder", Duration::ZERO, None)
        .try_acquire(file, None)
        .unwrap();
    let locked = turn().await;
    drop(other_process);

    let other_use = holder.admission.acquire().await.unwrap();
    let queued = turn().await;
    drop(other_use);
    tokio::time::resume();
    [locked, queued]
}
