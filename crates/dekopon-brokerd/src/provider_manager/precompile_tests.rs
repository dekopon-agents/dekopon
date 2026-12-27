use super::test_support::{
    TestRegistry, cli_probe_component, example_component, local_locked_fixture,
    local_precompile_fixture, plant_blob, sync_compile_probe, test_manager, write_set,
};
use super::*;

async fn boot_locked(paths: &ProviderManagerPaths) {
    let sources = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
        .await
        .expect("locked sources");
    BrokerProviderRegistry::load_locked_with_options(
        sources,
        BrokerHostLimits::default(),
        None,
        &BrokerHostOptions {
            cwasm_dir: Some(paths.store.join("cwasm")),
            ..Default::default()
        },
    )
    .await
    .expect("broker maps every compiled component");
}

#[tokio::test]
async fn precompile_names_the_locked_provider_and_refused_durable_files_version() {
    for import in [
        "dekopon:storage/durable-files@0.1.3",
        "dekopon:storage/durable-files@0.1.1",
    ] {
        let bytes = wat::parse_str(format!(
            r#"(component (import "{import}" (instance (export "file" (type (sub resource))))))"#
        ))
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let (manager, _) = local_locked_fixture(directory.path(), &[("db-probe", bytes)]).await;
        let error = manager.precompile().await.unwrap_err();
        test_support::assert_refused_import(&error, "db-probe", import);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn precompile_then_boot_maps_every_component_without_compiling() {
    let directory = tempfile::tempdir().expect("fixture");
    let (manager, paths) =
        local_precompile_fixture(directory.path(), &["cli-probe", "clock-probe"]).await;
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;
    let capture = dekopon_test_support::CaptureLayer::new();
    let cold = manager
        .precompile()
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await
        .expect("cold precompile");
    #[cfg(target_os = "linux")]
    {
        assert!(
            serde_json::to_value(&cold).expect("JSON report")["peakRssBytes"]
                .as_u64()
                .expect("RSS number")
                > 0
        );
        let records = capture.records();
        let span = records
            .iter()
            .find(|record| {
                matches!(
                    record,
                    dekopon_test_support::Record::Span {
                        name: "provider.precompile",
                        ..
                    }
                ) && record.field("peak_rss_bytes").is_some()
            })
            .expect("precompile span");
        assert!(
            span.field("peak_rss_bytes")
                .expect("RSS attribute")
                .parse::<u64>()
                .expect("integer RSS")
                > 0
        );
    }
    assert_eq!((cold.providers, cold.compiled, cold.repaired), (2, 2, 0));
    let warm = manager.precompile().await.expect("warm precompile");
    let mut json = serde_json::to_value(&warm).expect("JSON report");
    let peak = json
        .as_object_mut()
        .expect("report object")
        .remove("peakRssBytes")
        .expect("RSS key always present");
    #[cfg(target_os = "linux")]
    assert!(peak.as_u64().expect("RSS number") > 0);
    #[cfg(not(target_os = "linux"))]
    assert!(peak.is_null());
    assert_eq!(
        json,
        serde_json::json!({
            "providers": 2, "compiled": 0, "repaired": 0,
            "removedFiles": 0, "removedBytes": 0,
        })
    );
    let sources = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
        .await
        .expect("sources");
    let probe = sync_compile_probe();
    for source in &sources {
        probe.lock().stages.insert(source.path().to_owned(), 0);
    }
    boot_locked(&paths).await;
    for source in &sources {
        assert_eq!(
            probe.lock().stages.remove(source.path()),
            Some(0),
            "boot must not compile {}",
            source.path().display()
        );
    }
}

#[tokio::test]
async fn check_loads_cached_components_and_compiles_only_when_needed() {
    use crate::tests::write_owner_only;

    for (seeded, compile_on_load, expected) in
        [(2, false, [0, 0]), (1, false, [0, 1]), (2, true, [1, 1])]
    {
        let directory = tempfile::tempdir().expect("candidate store");
        let (_, paths) =
            local_precompile_fixture(directory.path(), &["cli-probe", "clock-probe"]).await;
        let uid = socket::current_uid();
        let lock = load_lock(&paths.lock_file, uid)
            .await
            .expect("fixture lock");
        let provider_set = directory.path().join("providers.yaml");
        write_set(
            &provider_set,
            &lock
                .providers
                .into_iter()
                .map(|provider| provider.source)
                .collect::<Vec<_>>(),
        );
        let sources = load_locked_sources(&paths.lock_file, &paths.store, uid)
            .await
            .expect("candidate sources");
        dekopon_broker_host::precompile(sources[..seeded].to_vec(), paths.store.join("cwasm"))
            .await
            .expect("seed compiled cache");

        let config = directory.path().join("broker.yaml");
        write_owner_only(
            &config,
            &serde_json::to_vec(&serde_json::json!({
                "apiVersion": crate::config::CONFIG_API_VERSION,
                "socketPath": "broker.sock",
                "providerSet": {"lockPath": "runtime.lock.yaml", "storePath": "runtime-store"},
                "compileOnLoad": compile_on_load,
            }))
            .expect("encode broker config"),
        );
        let orphan = plant_blob(&paths.store, b"orphan");
        let probe = sync_compile_probe();
        for source in &sources {
            probe.lock().stages.insert(source.path().to_owned(), 0);
        }
        let report = crate::check(
            &config,
            Some(crate::CheckProviders {
                provider_set,
                store: directory.path().to_owned(),
                download_concurrency: crate::DEFAULT_DOWNLOAD_CONCURRENCY,
                verification: crate::ProviderVerification::Strict,
            }),
            None,
        )
        .await;
        let counts = sources
            .iter()
            .map(|source| {
                probe
                    .lock()
                    .stages
                    .remove(source.path())
                    .expect("tracked source")
            })
            .collect::<Vec<_>>();
        assert!(report.problems.is_empty(), "{report:?}");
        assert_eq!(
            counts, expected,
            "seeded: {seeded}, compileOnLoad: {compile_on_load}"
        );
        assert!(!orphan.exists(), "check removes an unreferenced blob");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn precompile_repairs_a_truncated_object_and_a_dangling_index() {
    let directory = tempfile::tempdir().expect("fixture");
    let (manager, paths) =
        local_precompile_fixture(directory.path(), &["cli-probe", "clock-probe"]).await;
    manager.precompile().await.expect("populate cache");
    let root = paths.store.join("cwasm/v1");
    let indexes = fs::read_dir(&root)
        .expect("generations")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.is_dir() && path.file_name().is_some_and(|name| name != "sha256"))
        .expect("current generation");
    let mut indexes = fs::read_dir(indexes)
        .expect("indexes")
        .map(|entry| entry.expect("entry").path())
        .collect::<Vec<_>>();
    indexes.sort();
    assert_eq!(indexes.len(), 2);
    let objects = indexes
        .iter()
        .map(|path| {
            let entry: serde_json::Value =
                serde_json::from_slice(&fs::read(path).expect("index")).expect("entry");
            root.join("sha256").join(format!(
                "{}.cwasm",
                entry["sha256"].as_str().expect("digest")
            ))
        })
        .collect::<Vec<_>>();
    let bytes = fs::read(&objects[0]).expect("compiled bytes");
    fs::write(&objects[0], &bytes[..bytes.len() / 2]).expect("truncate first object");
    fs::remove_file(&objects[1]).expect("dangling second index");
    let repaired = manager.precompile().await.expect("repair both faults");
    assert_eq!((repaired.compiled, repaired.repaired), (2, 2));
    boot_locked(&paths).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn precompile_refuses_a_component_whose_declared_id_differs_from_its_lock() {
    let directory = tempfile::tempdir().expect("fixture");
    let (manager, _) = local_locked_fixture(
        directory.path(),
        &[("clock-probe", example_component("cli-probe"))],
    )
    .await;
    assert!(matches!(
        manager.precompile().await,
        Err(ProviderManagerError::Host(
            BrokerHostError::ProviderIdentityMismatch { .. }
        ))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn precompile_does_not_prune_after_a_source_failure() {
    let directory = tempfile::tempdir().expect("fixture");
    let (manager, paths) = local_precompile_fixture(directory.path(), &["cli-probe"]).await;
    manager.precompile().await.expect("populate cache");
    let stale = paths.store.join("cwasm/v1/old-engine/stale.json");
    fs::create_dir_all(stale.parent().expect("parent")).expect("old generation");
    fs::write(&stale, b"stale").expect("old index");
    let source = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
        .await
        .expect("sources")
        .remove(0);
    fs::write(source.path(), b"damaged").expect("damage blob");
    assert!(matches!(
        manager.precompile().await,
        Err(ProviderManagerError::Host(
            BrokerHostError::ArtifactSizeMismatch { .. }
        ))
    ));
    assert!(
        stale.exists(),
        "failed publish leaves the old generation untouched"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn precompile_refuses_while_sync_holds_the_store() {
    let directory = tempfile::tempdir().expect("fixture");
    let (manager, paths) = local_precompile_fixture(directory.path(), &["cli-probe"]).await;
    let store = ProviderStore::open(&paths.store, socket::current_uid(), false).expect("store");
    let _owner = store.lock().expect("sync owns store");
    assert!(matches!(
        manager.precompile().await,
        Err(ProviderManagerError::OperationInProgress { .. })
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn precompile_rejects_missing_insecure_linked_and_symlinked_blobs() {
    use std::os::unix::fs::symlink;

    let registry = TestRegistry::start(cli_probe_component()).await;
    let directory = tempfile::tempdir().expect("manager fixture");
    let source = format!("{}/test/provider:1.0.0", registry.authority);
    let (manager, _paths) = test_manager(directory.path(), &registry.authority, &[source]).await;
    manager.sync().await.expect("provider activates");
    let blob = manager.list().await.expect("list")[0].path.clone();
    let bytes = fs::read(&blob).expect("read blob fixture");

    fs::set_permissions(&blob, fs::Permissions::from_mode(0o666)).expect("loosen blob");
    let status = manager.list().await.expect("list insecure blob");
    assert_eq!(status[0].local_status, "invalid");
    assert_eq!(status[0].local_reason.as_deref(), Some("insecure-metadata"));
    assert!(matches!(
        manager.precompile().await,
        Err(ProviderManagerError::FileSecurity { .. })
    ));
    fs::set_permissions(&blob, fs::Permissions::from_mode(0o600)).expect("restore blob");

    let hard_link = blob.with_extension("hard-link");
    fs::hard_link(&blob, &hard_link).expect("hard-link blob");
    assert!(matches!(
        manager.precompile().await,
        Err(ProviderManagerError::FileSecurity { .. })
    ));
    fs::remove_file(&hard_link).expect("remove hard link");

    let target = blob.with_extension("target");
    fs::write(&target, &bytes).expect("write symlink target");
    fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).expect("secure target");
    fs::remove_file(&blob).expect("remove blob for symlink");
    symlink(&target, &blob).expect("symlink blob");
    assert!(matches!(
        manager.precompile().await,
        Err(ProviderManagerError::FileSecurity { .. })
    ));
    fs::remove_file(&blob).expect("remove symlink");
    fs::write(&blob, &bytes).expect("restore blob");
    fs::set_permissions(&blob, fs::Permissions::from_mode(0o600)).expect("secure blob");
    fs::remove_file(&target).expect("remove target");

    fs::remove_file(&blob).expect("remove blob");
    let status = manager.list().await.expect("list missing blob");
    assert_eq!(status[0].local_status, "missing");
    assert_eq!(status[0].local_reason.as_deref(), Some("not-installed"));
    assert!(matches!(
        manager.precompile().await,
        Err(ProviderManagerError::FileSecurity { .. })
    ));

    registry.stop().await;
}
