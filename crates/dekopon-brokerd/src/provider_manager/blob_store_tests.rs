use std::sync::atomic::Ordering;

use tokio::sync::oneshot;

use super::test_support::{
    TestRegistry, blob_names, cli_probe_component, example_component, plant_blob, test_manager,
    write_set,
};
use super::*;

#[tokio::test]
async fn blob_download_clears_abandoned_staging_and_verifies_a_competing_blob() {
    let directory = tempfile::tempdir().expect("manager fixture");
    let store =
        ProviderStore::open(&directory.path().join("store"), socket::current_uid(), true).unwrap();
    let _operation = store.lock().unwrap();
    let component = cli_probe_component();
    let descriptor = LayerDescriptor {
        digest: prefixed_sha256(&component),
        size: component.len() as u64,
    };
    let destination = store.blob_path(&descriptor.digest).unwrap();
    let abandoned = store
        .sha256
        .join(format!("{BLOB_TEMPORARY_PREFIX}abandoned"));
    fs::write(&abandoned, b"partial").unwrap();
    let registry =
        TestRegistry::start_with_competing_blob(component.clone(), Some(destination.clone())).await;
    let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
    let source = format!("{}/test/provider:1.0.0", registry.authority);

    assert!(
        !store
            .install_blob(&client, &source, &descriptor)
            .await
            .unwrap()
    );
    assert!(!abandoned.exists());
    assert_eq!(fs::read(&destination).unwrap(), component);
    assert!(
        !store
            .install_blob(&client, &source, &descriptor)
            .await
            .unwrap()
    );

    fs::remove_file(&destination).unwrap();
    assert!(
        store
            .install_blob(&client, &source, &descriptor)
            .await
            .unwrap()
    );
    assert_eq!(fs::read(&destination).unwrap(), component);
    assert_eq!(fs::metadata(&destination).unwrap().mode() & 0o7777, 0o600);
    assert_eq!(fs::read_dir(&store.sha256).unwrap().count(), 1);
    registry.stop().await;
}

#[test]
fn rejected_blob_holds_its_slot_until_pending_writes_are_drained() {
    tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let directory = tempfile::tempdir().unwrap();
            let store =
                ProviderStore::open(&directory.path().join("store"), socket::current_uid(), true)
                    .unwrap();
            let _operation = store.lock().unwrap();
            store.usage.lock().occupied = Some((HARD_MAX_PROVIDER_STORE_BLOBS - 1, 0));
            let registry = TestRegistry::start(vec![0]).await;
            let client = RegistryClient::new(vec![registry.authority.clone()], None).unwrap();
            let source = format!("{}/test/provider:1.0.0", registry.authority);
            let descriptor = LayerDescriptor {
                digest: prefixed_sha256(&[1]),
                size: 1,
            };
            let (started, wait_until_started) = oneshot::channel();
            let (unblock, wait_until_unblocked) = oneshot::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                wait_until_unblocked.blocking_recv()
            });
            wait_until_started.await.unwrap();

            let mut download = std::pin::pin!(store.install_blob(&client, &source, &descriptor));
            let completion = tokio::time::timeout(Duration::from_secs(1), download.as_mut()).await;
            let slot_reserved = store.ensure_capacity(1).unwrap().is_none();
            unblock.send(()).unwrap();
            blocker.await.unwrap().unwrap();

            assert_eq!(registry.state.blobs.load(Ordering::Relaxed), 1);
            assert!(completion.is_err(), "{completion:?}");
            assert!(slot_reserved);
            assert!(matches!(
                download.await,
                Err(ProviderManagerError::DigestMismatch {
                    reason: BLOB_DIGEST_MISMATCH,
                    ..
                })
            ));
            assert_eq!(fs::read_dir(&store.sha256).unwrap().count(), 0);
            assert!(store.ensure_capacity(1).unwrap().is_some());
            registry.stop().await;
        });
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sync_that_replaces_a_provider_leaves_only_the_locked_blobs() {
    let first = TestRegistry::start(cli_probe_component()).await;
    let second = TestRegistry::start(example_component("clock-probe")).await;
    let directory = tempfile::tempdir().expect("manager fixture");
    let (manager, _) = test_manager(
        directory.path(),
        &first.authority,
        &[format!("{}/test/cli:1.0.0", first.authority)],
    )
    .await;
    manager.sync().await.expect("first provider activates");
    let (manager, paths) = test_manager(
        directory.path(),
        &second.authority,
        &[format!("{}/test/clock:1.0.0", second.authority)],
    )
    .await;
    let report = manager.sync().await.expect("replacement activates");
    assert!(report.lock_changed);
    assert_eq!(
        (
            report.removed_files,
            report.removed_bytes,
            report.removal_failures
        ),
        (1, cli_probe_component().len() as u64, 0)
    );
    let lock = load_lock(&paths.lock_file, socket::current_uid())
        .await
        .expect("lock");
    assert_eq!(
        blob_names(&paths.store),
        [format!(
            "{}.wasm",
            digest_hex(&lock.providers[0].component_digest).expect("digest")
        )]
    );
    first.stop().await;
    second.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreferenced_blob_goes_on_the_next_sync_and_other_files_stay() {
    let registry = TestRegistry::start(cli_probe_component()).await;
    let directory = tempfile::tempdir().expect("manager fixture");
    let source = format!("{}/test/provider:1.0.0", registry.authority);
    let (manager, paths) = test_manager(directory.path(), &registry.authority, &[source]).await;
    manager.sync().await.expect("provider activates");
    let sha256 = paths.store.join("blobs/sha256");
    let temporary = sha256.join(format!("{BLOB_TEMPORARY_PREFIX}abandoned"));
    let other = sha256.join("notes.txt");
    for path in [&temporary, &other] {
        fs::write(path, b"kept").expect("plant file");
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).expect("secure file");
    }

    let orphan = plant_blob(&paths.store, b"orphan");
    let report = manager.sync().await.expect("unchanged sync");
    assert!(!report.lock_changed);
    assert_eq!(
        (
            report.removed_files,
            report.removed_bytes,
            report.removal_failures
        ),
        (1, 6, 0)
    );
    assert!(!orphan.exists());

    let orphan = plant_blob(&paths.store, b"locked orphan");
    let report = manager.sync_locked().await.expect("locked sync");
    assert_eq!(
        (
            report.removed_files,
            report.removed_bytes,
            report.removal_failures
        ),
        (1, 13, 0)
    );
    assert!(!orphan.exists());
    assert!(temporary.exists());
    assert!(other.exists());
    registry.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_blob_that_cannot_be_removed_is_reported_and_the_new_lock_stays_active() {
    let registry = TestRegistry::start(cli_probe_component()).await;
    let directory = tempfile::tempdir().expect("manager fixture");
    let replacement = format!("{}/test/two:1.0.0", registry.authority);
    let (manager, paths) = test_manager(
        directory.path(),
        &registry.authority,
        &[format!("{}/test/one:1.0.0", registry.authority)],
    )
    .await;
    manager.sync().await.expect("first provider activates");
    let linked = plant_blob(&paths.store, b"hard-linked orphan");
    fs::hard_link(&linked, directory.path().join("second-link")).expect("hard-link orphan");
    let orphan = plant_blob(&paths.store, b"orphan");

    write_set(
        paths.provider_set.as_deref().expect("provider set path"),
        std::slice::from_ref(&replacement),
    );
    let report = manager
        .sync()
        .await
        .expect("a refused removal does not fail the sync");
    assert!(report.lock_changed);
    assert_eq!((report.removed_files, report.removal_failures), (1, 1));
    assert!(linked.exists());
    assert!(!orphan.exists());
    let lock = load_lock(&paths.lock_file, socket::current_uid())
        .await
        .expect("lock");
    assert_eq!(lock.providers[0].source, replacement);
    registry.stop().await;
}

#[test]
fn store_lifetime_capacity_bounds_orphan_growth() {
    let directory = tempfile::tempdir().expect("store fixture");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("private fixture");
    let store = ProviderStore::open(&directory.path().join("store"), socket::current_uid(), true)
        .expect("store opens");
    for path in [&store.root, &store.root.join("blobs"), &store.sha256] {
        assert_eq!(
            fs::metadata(path)
                .expect("store metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }
    let orphan = store.sha256.join("stale.wasm");
    let file = fs::File::create(&orphan).expect("create sparse orphan");
    fs::set_permissions(&orphan, fs::Permissions::from_mode(0o600)).expect("secure orphan");
    file.set_len(100 * 1024 * 1024).expect("size sparse orphan");
    assert!(store.ensure_capacity(1).unwrap().is_some());

    file.set_len(HARD_MAX_PROVIDER_STORE_BYTES)
        .expect("fill store");
    let store = ProviderStore::open(&store.root, socket::current_uid(), false).unwrap();
    assert!(matches!(
        store.ensure_capacity(1),
        Err(ProviderManagerError::StoreFull { .. })
    ));
}

#[test]
fn store_reserves_bytes_and_slots_until_downloads_publish_or_drop() {
    let directory = tempfile::tempdir().expect("store fixture");
    let store = ProviderStore::open(&directory.path().join("store"), socket::current_uid(), true)
        .expect("store opens");
    let _operation = store.lock().unwrap();
    for occupied in [
        (0, HARD_MAX_PROVIDER_STORE_BYTES - 1),
        (HARD_MAX_PROVIDER_STORE_BLOBS - 1, 0),
    ] {
        store.usage.lock().occupied = Some(occupied);
        let first = store.ensure_capacity(1).unwrap().unwrap();
        assert!(store.ensure_capacity(1).unwrap().is_none());
        drop(first);
        store.ensure_capacity(1).unwrap().unwrap().published();
        assert!(matches!(
            store.ensure_capacity(1),
            Err(ProviderManagerError::StoreFull { .. })
        ));
    }
}
