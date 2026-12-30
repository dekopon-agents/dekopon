use std::sync::atomic::Ordering;

use super::test_support::{
    TestRegistry, cli_probe_component, sync_compile_probe, test_manager, write_set,
};
use super::*;

#[path = "../../tests/fixture/spawn_component.rs"]
mod spawn_component;

#[tokio::test]
async fn sync_for_the_next_pod_keeps_serving_until_the_same_pins_target_this_pod() {
    use crate::tests::{LOCK_POLL, ManagedBroker, answered, connect, stopped_within};

    const OWN: &str = "0123456789abcdef";
    if std::env::var_os("DEKOPON_POD_ID").as_deref() != Some(OWN.as_ref()) {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("sync_for_the_next_pod_keeps_serving_until_the_same_pins_target_this_pod")
            .env("DEKOPON_POD_ID", OWN)
            .output()
            .unwrap();
        dekopon_test_support::assert_child_test_passed(&output);
        return;
    }

    let broker = ManagedBroker::new();
    let registry = TestRegistry::start(cli_probe_component()).await;
    let source = |version| format!("{}/test/provider:{version}.0.0", registry.authority);
    let (manager, paths) =
        test_manager(broker.directory.path(), &registry.authority, &[source(1)]).await;
    let next = || {
        manager.sync_inner(
            NonZeroUsize::MIN,
            None,
            SyncTarget::Installation(Some(PodId(*b"fedcba9876543210"))),
        )
    };
    manager.sync().await.unwrap();
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    write_set(paths.provider_set.as_ref().unwrap(), &[source(2)]);
    assert!(next().await.unwrap().lock_changed);
    let foreign = fs::read_to_string(&paths.lock_file).unwrap();
    assert!(foreign.starts_with("# dekopon-pod: fedcba9876543210\n"));
    assert_eq!(
        decode_lock(&paths.lock_file, foreign.as_bytes())
            .unwrap()
            .providers[0]
            .source,
        source(2)
    );
    tokio::time::sleep(LOCK_POLL * 10).await;
    answered(connect(&broker).await).await;

    assert!(manager.sync().await.unwrap().lock_changed);
    let restored = fs::read_to_string(&paths.lock_file).unwrap();
    assert_eq!(restored, foreign.replacen("fedcba9876543210", OWN, 1));
    stopped_within(task).await.unwrap();
    let inode = fs::metadata(&paths.lock_file).unwrap().ino();
    assert!(!manager.sync().await.unwrap().lock_changed);
    assert_eq!(fs::metadata(&paths.lock_file).unwrap().ino(), inode);

    assert!(next().await.unwrap().lock_changed);
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    broker.publish_lock('3');
    stopped_within(task).await.unwrap();
    registry.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_accepts_a_new_host_import_over_a_lock_with_access() {
    let directory = tempfile::tempdir().unwrap();
    let (_, paths) = test_support::local_precompile_fixture(directory.path(), &["cli-probe"]).await;
    let mut previous: serde_json::Value =
        serde_yaml::from_slice(&fs::read(&paths.lock_file).unwrap()).unwrap();
    previous["providers"][0]["access"] = serde_json::json!({
        "imports": ["dekopon:stdio/streams@0.1.0"],
        "effects": {"cli-probe.upper": "read-only"}
    });
    fs::write(&paths.lock_file, serde_yaml::to_string(&previous).unwrap()).unwrap();

    let registry = TestRegistry::start(fs::read(spawn_component::component()).unwrap()).await;
    let source = format!("{}/test/provider:2.0.0", registry.authority);
    let (manager, _) = test_manager(directory.path(), &registry.authority, &[source]).await;
    assert!(manager.sync().await.unwrap().lock_changed);
    let updated: serde_json::Value =
        serde_yaml::from_slice(&fs::read(&paths.lock_file).unwrap()).unwrap();
    let row = &updated["providers"][0];
    assert_eq!(
        row["componentDigest"],
        prefixed_sha256(&registry.state.component)
    );
    assert!(row.get("access").is_none());
    assert!(!manager.sync_locked().await.unwrap().lock_changed);
    registry.stop().await;
}

#[tokio::test]
async fn sync_and_check_name_the_candidate_and_refused_spawn_version_before_activation() {
    let import = "dekopon:spawn/run@0.1.0";
    let bytes = wat::parse_str(format!(
        r#"(component (import "{import}" (instance (export "status" (type (sub resource))))))"#
    ))
    .unwrap();
    let registry = TestRegistry::start(bytes).await;
    let directory = tempfile::tempdir().unwrap();
    let source = format!("{}/test/provider:1.0.0", registry.authority);
    let (manager, paths) = test_manager(
        directory.path(),
        &registry.authority,
        std::slice::from_ref(&source),
    )
    .await;
    for error in [
        manager.sync().await.unwrap_err(),
        manager
            .sync_for_check(crate::DEFAULT_DOWNLOAD_CONCURRENCY, None)
            .await
            .unwrap_err(),
    ] {
        test_support::assert_refused_import(&error, &source, import);
    }
    assert!(!paths.lock_file.exists());
    registry.stop().await;
}

#[tokio::test]
async fn sync_reports_all_fetch_failures_in_provider_set_order() {
    let directory = tempfile::tempdir().expect("manager fixture");
    let registry = TestRegistry::start(cli_probe_component()).await;
    let sources = [
        format!("{}/test/throttled:1.0.0", registry.authority),
        format!("{}/test/missing:1.0.0", registry.authority),
    ];
    registry.state.manifest_failures.lock().extend([
        (
            "test/throttled/manifests/1.0.0".to_owned(),
            (StatusCode::TOO_MANY_REQUESTS, Duration::from_millis(40)),
        ),
        (
            "test/missing/manifests/1.0.0".to_owned(),
            (StatusCode::NOT_FOUND, Duration::ZERO),
        ),
    ]);
    let (manager, paths) = test_manager(directory.path(), &registry.authority, &sources).await;
    let err = manager
        .sync_for_check(NonZeroUsize::new(2).unwrap(), None)
        .await
        .unwrap_err();
    let ProviderManagerError::SyncFailed { failures } = err else {
        panic!("expected provider failures, got {err:?}");
    };
    assert_eq!(
        failures
            .iter()
            .map(|(source, _)| source)
            .collect::<Vec<_>>(),
        sources.iter().collect::<Vec<_>>()
    );
    assert_eq!(registry.state.manifests.load(Ordering::Relaxed), 2);
    assert!(!paths.lock_file.exists());
    registry.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_publishes_what_it_compiles() {
    let registry = TestRegistry::start(cli_probe_component()).await;
    let directory = tempfile::tempdir().expect("manager fixture");
    let source = format!("{}/test/provider:1.0.0", registry.authority);
    let (manager, paths) = test_manager(directory.path(), &registry.authority, &[source]).await;
    manager.sync().await.expect("initial sync publishes");
    let lock = load_lock(&paths.lock_file, socket::current_uid())
        .await
        .expect("lock");
    let blob = paths.store.join("blobs/sha256").join(format!(
        "{}.wasm",
        digest_hex(&lock.providers[0].component_digest).expect("digest")
    ));
    let cache = paths.store.join("cwasm/v1");
    let indexes = fs::read_dir(&cache)
        .expect("cache")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.is_dir() && path.file_name().is_some_and(|name| name != "sha256"))
        .expect("engine generation");
    let index = fs::read_dir(indexes)
        .expect("indexes")
        .next()
        .expect("published index")
        .expect("index entry")
        .path();
    let before = fs::read(&index).expect("index bytes");
    BrokerProviderRegistry::load_locked_with_options(
        lock.sources(
            &ProviderStore::open(&paths.store, socket::current_uid(), false).expect("store"),
        )
        .expect("sources"),
        BrokerHostLimits::default(),
        None,
        &BrokerHostOptions {
            cwasm_dir: Some(paths.store.join("cwasm")),
            ..BrokerHostOptions::default()
        },
    )
    .await
    .expect("broker reads published artifact");
    let probe = sync_compile_probe();
    probe.lock().stages.insert(blob.clone(), 0);
    manager.sync().await.expect("second sync");
    assert_eq!(
        probe.lock().stages.get(&blob),
        Some(&0),
        "unchanged sync must not enter compile stage"
    );
    assert_eq!(fs::read(&index).expect("warm index preserved"), before);
    fs::remove_file(&index).expect("force locked-sync cache miss");
    manager
        .sync_locked()
        .await
        .expect("locked sync publishes missing index");
    assert_eq!(
        probe.lock().stages.get(&blob),
        Some(&1),
        "locked miss enters compile stage"
    );
    manager.sync_locked().await.expect("warm locked sync");
    assert_eq!(
        probe.lock().stages.get(&blob),
        Some(&1),
        "unchanged locked sync skips compile"
    );
    probe.lock().stages.remove(&blob);
    assert_eq!(fs::read(&index).expect("locked sync republished"), before);
    BrokerProviderRegistry::load_locked_with_options(
        lock.sources(
            &ProviderStore::open(&paths.store, socket::current_uid(), false).expect("store"),
        )
        .expect("sources"),
        BrokerHostLimits::default(),
        None,
        &BrokerHostOptions {
            cwasm_dir: Some(paths.store.join("cwasm")),
            ..BrokerHostOptions::default()
        },
    )
    .await
    .expect("broker reads locked-sync publication");
    assert!(blob.exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn sync_pins_tags_and_locked_sync_fetches_only_missing_blobs() {
    let registry = TestRegistry::start(cli_probe_component()).await;
    let directory = tempfile::tempdir().expect("manager fixture");
    let source = format!("{}/test/provider:1.0.0", registry.authority);
    let (manager, _paths) = test_manager(directory.path(), &registry.authority, &[source]).await;

    manager.sync().await.expect("pin the tag");

    let second = manager
        .sync()
        .await
        .expect("unchanged exact tag stays pinned");
    assert_eq!(second.fetched, 0);
    assert!(!second.lock_changed);
    assert_eq!(
        registry.state.manifests.load(Ordering::Relaxed),
        1,
        "an unchanged exact tag is not resolved again"
    );
    assert_eq!(registry.state.blobs.load(Ordering::Relaxed), 1);

    let status = manager.list().await.expect("offline list");
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].local_status, "verified");
    assert!(status[0].local_reason.is_none());
    fs::remove_file(&status[0].path).expect("remove installed blob");
    let locked = manager
        .sync_locked()
        .await
        .expect("locked sync materializes by component digest");
    assert_eq!(locked.fetched, 1);
    assert!(!locked.lock_changed);
    assert_eq!(
        registry.state.manifests.load(Ordering::Relaxed),
        1,
        "locked sync must not fetch a tag manifest"
    );
    assert_eq!(registry.state.blobs.load(Ordering::Relaxed), 2);

    registry.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn manifest_digest_sources_lock_the_selected_manifest_identity() {
    let registry = TestRegistry::start(cli_probe_component()).await;
    let directory = tempfile::tempdir().expect("manager fixture");
    let source = format!(
        "{}/test/provider@{}",
        registry.authority, registry.state.manifest_digest
    );
    let (manager, paths) = test_manager(directory.path(), &registry.authority, &[source]).await;
    manager.sync().await.expect("digest source syncs");
    let lock = load_lock(&paths.lock_file, socket::current_uid())
        .await
        .expect("load generated lock");
    assert_eq!(
        lock.providers[0].manifest_digest,
        registry.state.manifest_digest
    );
    assert!(lock.providers[0].resolved_version.is_none());
    registry.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_complete_set_validation_leaves_the_active_lock_unchanged() {
    let registry = TestRegistry::start(cli_probe_component()).await;
    let directory = tempfile::tempdir().expect("manager fixture");
    let first_source = format!("{}/one/provider:1.0.0", registry.authority);
    let second_source = format!("{}/two/provider:1.0.0", registry.authority);
    let (manager, paths) = test_manager(
        directory.path(),
        &registry.authority,
        std::slice::from_ref(&first_source),
    )
    .await;
    manager.sync().await.expect("initial provider activates");
    let active = fs::read(&paths.lock_file).expect("read active lock");

    write_set(
        paths.provider_set.as_deref().expect("provider set path"),
        &[first_source, second_source],
    );
    let error = manager
        .sync()
        .await
        .expect_err("two components declaring cli-probe conflict as one complete set");
    assert!(
        matches!(
            error,
            ProviderManagerError::Host(BrokerHostError::ConflictingProviders { .. })
        ),
        "{error:?}"
    );
    assert_eq!(
        fs::read(&paths.lock_file).expect("read retained lock"),
        active,
        "validation must finish before the activation lock is replaced"
    );

    registry.stop().await;
}

#[test]
fn manager_operation_lock_serializes_competing_writers() {
    let directory = tempfile::tempdir().expect("lock fixture");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("private fixture");
    let lock_file = directory.path().join("providers.lock.yaml");
    let first = lock_activation(&lock_file, socket::current_uid()).expect("first owner");
    assert!(matches!(
        lock_activation(&lock_file, socket::current_uid()),
        Err(ProviderManagerError::OperationInProgress { .. })
    ));
    drop(first);
    let _next = lock_activation(&lock_file, socket::current_uid()).expect("lock releases on close");
}

#[tokio::test]
async fn locked_sync_acquires_activation_ownership_before_reading_state() {
    let directory = tempfile::tempdir().expect("activation fixture");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("private fixture");
    let paths = ProviderManagerPaths {
        provider_set: Some(directory.path().join("missing-providers.yaml")),
        lock_file: directory.path().join("providers.lock.yaml"),
        store: directory.path().join("store"),
    };
    let manager = ProviderManager::new(ProviderManagerOptions {
        paths: paths.clone(),
        plaintext_loopback_registries: Vec::new(),
    })
    .await
    .expect("manager");
    let owner = lock_activation(&paths.lock_file, socket::current_uid()).expect("lock owner");
    assert!(matches!(
        manager.sync_locked().await,
        Err(ProviderManagerError::OperationInProgress { .. })
    ));
    drop(owner);
}
