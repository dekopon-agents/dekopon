use super::test_support::{TestRegistry, cli_probe_component, local_locked_fixture, test_manager};
use super::*;

#[path = "../../tests/fixture/spawn_component.rs"]
mod spawn_component;

async fn update_manager(
    directory: &Path,
    registry: &TestRegistry,
    version: u32,
) -> ProviderManager {
    test_manager(
        directory,
        &registry.authority,
        &[format!(
            "{}/test/provider:{version}.0.0",
            registry.authority
        )],
    )
    .await
    .0
}

#[tokio::test(flavor = "multi_thread")]
async fn a_kept_check_store_can_validate_new_imports_before_installation_approval() {
    let check = tempfile::tempdir().unwrap();
    let installed = tempfile::tempdir().unwrap();
    let original = TestRegistry::start(cli_probe_component()).await;
    let first = update_manager(check.path(), &original, 1)
        .await
        .sync_for_check(crate::DEFAULT_DOWNLOAD_CONCURRENCY, None)
        .await
        .unwrap();
    assert_eq!(first.access, AccessComparison::NoPreviousLock);
    update_manager(installed.path(), &original, 1)
        .await
        .sync()
        .await
        .unwrap();
    original.stop().await;

    let spawn = TestRegistry::start(fs::read(spawn_component::component()).unwrap()).await;
    let candidate = update_manager(check.path(), &spawn, 2).await;
    let update = update_manager(installed.path(), &spawn, 2).await;
    let checked = candidate
        .sync_for_check(crate::DEFAULT_DOWNLOAD_CONCURRENCY, None)
        .await
        .unwrap();
    assert!(checked.lock_changed);
    candidate.precompile().await.unwrap();
    let refusal = update.sync().await.unwrap_err();
    let ProviderManagerError::AccessChanged { changes, approval } = refusal else {
        panic!("{refusal:?}");
    };
    assert_eq!(
        changes,
        ["cli-probe adds host import dekopon:spawn/run@0.1.0"]
    );
    assert_eq!(
        checked.access,
        AccessComparison::Changed {
            changes,
            approval: approval.clone(),
        }
    );
    update.sync_accepting(&approval).await.unwrap();
    assert_eq!(
        fs::read(&candidate.paths.lock_file).unwrap(),
        fs::read(&update.paths.lock_file).unwrap()
    );
    spawn.stop().await;

    let bump =
        TestRegistry::start(fs::read(spawn_component::component_for("printf updated")).unwrap())
            .await;
    let checked = update_manager(check.path(), &bump, 3)
        .await
        .sync_for_check(crate::DEFAULT_DOWNLOAD_CONCURRENCY, None)
        .await
        .unwrap();
    assert!(checked.lock_changed);
    assert_eq!(checked.access, AccessComparison::Unchanged);
    bump.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_reports_a_relabel_and_survives_a_baseline_it_cannot_read() {
    for baseline_present in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let writes = spawn_component::component_with_effects(
            spawn_component::SCRIPT,
            EffectKind::ReadOnly,
            EffectKind::ExternalWrite,
        );
        local_locked_fixture(
            directory.path(),
            &[("cli-probe", fs::read(writes).unwrap())],
        )
        .await;
        let reads = spawn_component::component_with_effects(
            spawn_component::SCRIPT,
            EffectKind::ReadOnly,
            EffectKind::ReadOnly,
        );
        let registry = TestRegistry::start(fs::read(reads).unwrap()).await;
        let update = update_manager(directory.path(), &registry, 2).await;
        if !baseline_present {
            fs::remove_file(update.list().await.unwrap().remove(0).path).unwrap();
        }
        let checked = update
            .sync_for_check(crate::DEFAULT_DOWNLOAD_CONCURRENCY, None)
            .await
            .unwrap();
        assert!(checked.lock_changed);
        if baseline_present {
            assert!(
                matches!(
                    &checked.access,
                    AccessComparison::Changed { changes, .. }
                        if changes == &["cli-probe changes cli-probe.write from external-write to read-only"]
                ),
                "{checked:?}"
            );
        } else {
            assert!(
                matches!(&checked.access, AccessComparison::Failed { .. }),
                "{checked:?}"
            );
        }
        registry.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn refusing_spawn_preserves_the_installed_command_and_approval_is_specific() {
    let directory = tempfile::tempdir().unwrap();
    let original = TestRegistry::start(cli_probe_component()).await;
    let manager = update_manager(directory.path(), &original, 1).await;
    manager.sync().await.unwrap();
    original.stop().await;
    let paths = &manager.paths;
    let installed = fs::read(&paths.lock_file).unwrap();
    let lock = decode_lock(&paths.lock_file, &installed).unwrap();
    let access = lock.providers[0].access.as_ref().unwrap();
    assert_eq!(
        access.imports,
        BTreeSet::from(["dekopon:stdio/streams@0.1.0".to_owned()])
    );

    let spawn = TestRegistry::start(fs::read(spawn_component::component()).unwrap()).await;
    let update = update_manager(directory.path(), &spawn, 2).await;
    let refusal = update.sync().await.unwrap_err();
    let ProviderManagerError::AccessChanged { changes, approval } = &refusal else {
        panic!("{refusal:?}");
    };
    assert_eq!(
        changes,
        &["cli-probe adds host import dekopon:spawn/run@0.1.0"]
    );
    validate_digest(approval).unwrap();
    assert_eq!(fs::read(&paths.lock_file).unwrap(), installed);
    let sources = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
        .await
        .unwrap();
    let active = BrokerProviderRegistry::load_locked_with_options(
        sources,
        BrokerHostLimits::default(),
        None,
        &BrokerHostOptions {
            cwasm_dir: Some(paths.store.join("cwasm")),
            ..BrokerHostOptions::default()
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        active
            .run_command("probe", &["--help".to_owned()], false)
            .await
            .unwrap(),
        dekopon_broker_host::CommandRunOutcome::Rendered { status: 0, .. }
    ));

    let changed =
        TestRegistry::start(fs::read(spawn_component::component_for("printf changed")).unwrap())
            .await;
    let other = update_manager(directory.path(), &changed, 2).await;
    assert!(matches!(
        other.sync_accepting(approval).await,
        Err(ProviderManagerError::AccessChanged { approval: different, .. }) if &different != approval
    ));
    changed.stop().await;

    let retry = update_manager(directory.path(), &spawn, 2).await;
    assert!(retry.sync_accepting(approval).await.unwrap().lock_changed);
    assert!(!retry.sync().await.unwrap().lock_changed);
    spawn.stop().await;

    let bump =
        TestRegistry::start(fs::read(spawn_component::component_for("printf updated")).unwrap())
            .await;
    let update = update_manager(directory.path(), &bump, 3).await;
    assert!(update.sync().await.unwrap().lock_changed);
    bump.stop().await;
    let accepted = fs::read(&paths.lock_file).unwrap();
    let relabeled = spawn_component::component_with_effects(
        "printf updated",
        EffectKind::ReadOnly,
        EffectKind::ReadOnly,
    );
    let relabeled = TestRegistry::start(fs::read(relabeled).unwrap()).await;
    let update = update_manager(directory.path(), &relabeled, 4).await;
    let refusal = update.sync_accepting(approval).await.unwrap_err();
    let ProviderManagerError::AccessChanged {
        changes,
        approval: next,
    } = refusal
    else {
        panic!("{refusal:?}");
    };
    assert_ne!(approval, &next);
    assert_eq!(
        changes,
        ["cli-probe changes cli-probe.write from external-write to read-only"]
    );
    assert_eq!(fs::read(&paths.lock_file).unwrap(), accepted);
    assert!(update.sync_accepting(&next).await.unwrap().lock_changed);
    relabeled.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn legacy_lock_uses_the_pinned_component_to_report_all_relabels() {
    let directory = tempfile::tempdir().unwrap();
    let writes = spawn_component::component_with_effects(
        spawn_component::SCRIPT,
        EffectKind::LocalWrite,
        EffectKind::ExternalWrite,
    );
    let (_, paths) = local_locked_fixture(
        directory.path(),
        &[("cli-probe", fs::read(writes).unwrap())],
    )
    .await;
    let original = fs::read(&paths.lock_file).unwrap();
    let reads = spawn_component::component_with_effects(
        spawn_component::SCRIPT,
        EffectKind::ReadOnly,
        EffectKind::ReadOnly,
    );
    let registry = TestRegistry::start(fs::read(reads).unwrap()).await;
    let update = update_manager(directory.path(), &registry, 2).await;
    let refusal = update.sync().await.unwrap_err();
    let ProviderManagerError::AccessChanged { changes, .. } = refusal else {
        panic!("{refusal:?}");
    };
    assert_eq!(
        changes,
        [
            "cli-probe changes cli-probe.upper from local-write to read-only",
            "cli-probe changes cli-probe.write from external-write to read-only",
        ]
    );
    let old = update.list().await.unwrap().remove(0);
    fs::remove_file(old.path).unwrap();
    assert!(matches!(
        update.sync().await,
        Err(ProviderManagerError::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound
    ));
    assert_eq!(fs::read(&paths.lock_file).unwrap(), original);
    registry.stop().await;
}
