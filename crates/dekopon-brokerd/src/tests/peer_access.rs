use super::*;

#[tokio::test]
async fn every_peer_uid_a_private_socket_parent_excludes_is_named_at_startup() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("private fixture directory");
    let path = directory.path().join("broker.yaml");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    let component = fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join("examples/providers/cli-probe-provider.wasm"),
    )
    .expect("checked cli-probe component");
    write_owner_only(&directory.path().join("cli-probe.wasm"), &component);
    let socket_parent = directory.path().join("run");
    fs::create_dir(&socket_parent).expect("create socket parent");
    fs::set_permissions(&socket_parent, fs::Permissions::from_mode(0o700))
        .expect("private socket parent");

    let mut document = attested_document(uid);
    document["socketPath"] = json!("run/broker.sock");
    write_config(&path, &document);
    let error = crate::run(&path, async {}, crate::ShutdownDeadline::default())
        .await
        .expect_err("an owner-only socket cannot admit the gateway or the console peer");
    let crate::BrokerdError::UnreachablePeerUids { configured, server } = &error else {
        panic!("the refusal must name the peers it is about: {error}");
    };
    assert_eq!(*configured, vec![uid + 1, uid + 2]);
    assert_eq!(*server, uid);
    let message = error.to_string();
    for named in [uid + 1, uid + 2, uid] {
        assert!(
            message.contains(&named.to_string()),
            "UID {named} is missing from the refusal: {message}"
        );
    }

    fs::set_permissions(&socket_parent, fs::Permissions::from_mode(0o710))
        .expect("IPC socket parent");
    crate::run(&path, async {}, crate::ShutdownDeadline::default())
        .await
        .expect("a group-traversable socket parent admits every configured peer");
}

#[tokio::test]
async fn ipc_group_socket_keeps_private_paths_private_and_replaces_only_safe_stale_sockets() {
    use dekopon_broker_protocol::{BrokerClient, ClientError, FrameLimits};
    use std::os::unix::fs::MetadataExt as _;

    let uid = current_uid();
    let directory = tempfile::tempdir().expect("IPC fixture");
    let path = directory.path().join("broker.sock");
    for mode in [0o700, 0o710, 0o750, 0o2710] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        let (listener, mut guard) = socket::bind(&path, uid).await.expect("safe IPC parent");
        let metadata = fs::symlink_metadata(&path).unwrap();
        assert_eq!(metadata.uid(), uid);
        assert_eq!(
            metadata.permissions().mode() & 0o7777,
            if mode == 0o700 { 0o600 } else { 0o660 }
        );
        if mode != 0o700 {
            assert_eq!(
                metadata.gid(),
                fs::metadata(directory.path()).unwrap().gid()
            );
            assert!(
                socket::validate_private_parent(&path, uid).is_err(),
                "cache parents stay private"
            );
        }
        assert!(matches!(
            socket::bind(&path, uid).await,
            Err(crate::SocketError::AlreadyRunning { .. })
        ));
        drop(listener);
        let parked = directory.path().join("parked.sock");
        fs::rename(&path, &parked).unwrap();
        guard.cleanup().unwrap();
        fs::rename(&parked, &path).unwrap();
        let (listener, mut replacement) = socket::bind(&path, uid)
            .await
            .expect("safe stale IPC socket");
        drop(listener);
        replacement.cleanup().unwrap();
    }
    for mode in [0o770, 0o730, 0o740, 0o711, 0o751, 0o777, 0o1770] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        assert!(
            matches!(
                socket::bind(&path, uid).await,
                Err(crate::SocketError::InsecureParent { .. })
            ),
            "unsafe parent {mode:o}"
        );
    }
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o710)).unwrap();
    assert!(socket::bind(&path, uid.wrapping_add(1)).await.is_err());
    let alias = directory.path().join("alias");
    std::os::unix::fs::symlink(directory.path(), &alias).unwrap();
    assert!(socket::bind(&alias.join("broker.sock"), uid).await.is_err());
    fs::remove_file(&alias).unwrap();
    fs::write(&path, "not a socket").unwrap();
    assert!(socket::bind(&path, uid).await.is_err());
    fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink("missing", &path).unwrap();
    assert!(socket::bind(&path, uid).await.is_err());
    fs::remove_file(&path).unwrap();

    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    for mode in [0o666, 0o661, 0o670, 0o760, 0o1660] {
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        assert!(matches!(
            socket::bind(&path, uid).await,
            Err(crate::SocketError::InsecureSocket { .. })
        ));
        let client = BrokerClient::new(&path, uid, FrameLimits::default()).unwrap();
        assert!(matches!(
            client.capabilities().await,
            Err(ClientError::UnsafeSocket)
        ));
    }

    fs::set_permissions(&path, fs::Permissions::from_mode(0o660)).unwrap();
    let limits = FrameLimits {
        max_frame_bytes: 64 * 1024,
        io_timeout: std::time::Duration::from_millis(200),
    };
    for mode in [0o770, 0o730, 0o740, 0o711, 0o751, 0o777, 0o1770, 0o700] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        assert!(
            socket::bind(&path, uid).await.is_err(),
            "the broker bound under parent {mode:o}"
        );
        let client = BrokerClient::new(&path, uid, limits).unwrap();
        assert!(
            matches!(client.capabilities().await, Err(ClientError::UnsafeSocket)),
            "the client trusted parent {mode:o}"
        );
    }
    for mode in [0o710, 0o750, 0o2710] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        let client = BrokerClient::new(&path, uid, limits).unwrap();
        assert!(
            !matches!(client.capabilities().await, Err(ClientError::UnsafeSocket)),
            "the client refused parent {mode:o} the broker binds under"
        );
    }
    drop(listener);
    fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn peer_identity_edit_is_published_with_the_broker_generation() {
    use dekopon_broker_protocol::{
        Attestation, BrokerClient, ClientError, ERROR_UNAUTHENTICATED, FrameLimits,
        GenerationOutcome,
    };
    let fixture = ManagedBroker::gateway();
    fixture.publish_lock('1');
    let (active, report) = candidate_or_refusal(&fixture.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = fixture.serve(async {
        stopped.await.unwrap();
    });
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
    client.session_surface(Some(claim.clone())).await.unwrap();
    let (old, GenerationOutcome::Active) =
        digest_outcome(client.observe_generation().await.unwrap())
    else {
        panic!("boot generation must be active");
    };
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
    document["identities"][0]["attestor"] = json!({"namespaces": ["drn:slack:*:other:*"]});
    write_config(&fixture.config(), &document);
    let (next, report) =
        candidate_or_refusal(&fixture.config(), crate::Mode::Reload(&active.unwrap())).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let digest = next.unwrap().digest;
    assert_eq!(polled_past(&client, &old).await, digest);
    assert!(matches!(client.session_surface(Some(claim)).await,
        Err(ClientError::Remote { code, .. }) if code == ERROR_UNAUTHENTICATED));
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
}
