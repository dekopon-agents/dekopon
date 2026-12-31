use super::*;

#[tokio::test]
async fn socket_is_ready_as_soon_as_its_path_appears() {
    use std::{io, os::unix::net::UnixStream, time::Instant};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.sock");
    let uid = current_uid();
    for mode in [0o700, 0o710] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        let parent = fs::metadata(directory.path()).unwrap();
        for _ in 0..16 {
            let runtime = tokio::runtime::Handle::current();
            std::thread::scope(|scope| {
                let binding = scope.spawn(|| runtime.block_on(socket::bind(&path, uid)).unwrap());
                let deadline = Instant::now() + std::time::Duration::from_secs(5);
                let metadata = loop {
                    match fs::symlink_metadata(&path) {
                        Ok(metadata) => break metadata,
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {
                            assert!(Instant::now() < deadline, "socket did not appear");
                        }
                        Err(error) => panic!("inspect socket: {error}"),
                    }
                };
                assert_eq!(
                    metadata.permissions().mode() & 0o7777,
                    dekopon_broker_protocol::ipc_socket_mode(&parent)
                );
                assert!(dekopon_broker_protocol::secure_socket(
                    &metadata, uid, &parent
                ));
                UnixStream::connect(&path).expect("connect at first sight");
                drop(binding.join().unwrap());
            });
        }
    }
}

#[tokio::test]
async fn socket_binding_requires_private_parent_and_refuses_live_replacement() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create socket fixture");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("secure socket parent");
    let path = directory.path().join("broker.sock");
    let (_listener, mut guard) = socket::bind(&path, uid)
        .await
        .expect("bind private broker socket");
    assert!(socket::bind(&path, uid).await.is_err());
    guard.cleanup().expect("remove exact socket inode");
    assert!(!path.exists());
}

#[tokio::test]
async fn stale_socket_is_replaced_but_guard_never_removes_a_new_inode() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create stale socket fixture");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("secure socket parent");
    let path = directory.path().join("broker.sock");
    let (listener, guard) = socket::bind(&path, uid).await.expect("bind first socket");
    drop(listener);
    let parked = directory.path().join("parked.sock");
    fs::rename(&path, &parked).expect("park stale socket around guard cleanup");
    drop(guard);
    fs::rename(&parked, &path).expect("restore stale socket fixture");
    let (listener, mut guard) = socket::bind(&path, uid)
        .await
        .expect("replace safe stale socket");
    fs::remove_file(&path).expect("remove guarded socket before replacement");
    let replacement = tokio::net::UnixListener::bind(&path).expect("bind replacement socket");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
        .expect("secure replacement socket");
    assert!(guard.cleanup().is_err());
    assert!(path.exists());
    drop(replacement);
    drop(listener);
    fs::remove_file(path).expect("remove replacement fixture");
}
