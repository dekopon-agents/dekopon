use std::{io, sync::Arc};

use dekopon_core::Redacted;

use super::{CredentialMemory, RefreshClient, Subscription};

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
