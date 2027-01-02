use super::*;

#[tokio::test]
async fn same_byte_unmanaged_provider_made_writable_refuses_instead_of_answering_active() {
    let fixture = ResidentFixture::boot().await;
    let digest = fixture.active.digest.clone();
    let provider = fixture.root.path().join("cli-probe.wasm");
    let owner = crate::Coordination::new(fixture.path.clone(), fixture.active);
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    fs::set_permissions(&provider, fs::Permissions::from_mode(0o666)).unwrap();
    let (refused, report) =
        crate::load_candidate(&fixture.path, None, crate::Mode::Reload(&owner.active())).await;
    assert!(refused.is_none());
    assert!(
        report.problems.iter().any(|problem| matches!(
            problem,
            crate::BrokerdError::Socket(socket::SocketError::InsecureFile { .. })
        )),
        "{report:?}"
    );
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Refused));
    fs::set_permissions(&provider, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
}

#[tokio::test]
async fn lock_only_replacement_keeps_reload_candidate_on_the_active_registry() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.expect("managed provider boot candidate");
    let loaded = active.provider_lock.as_ref().expect("active provider lock");

    broker.publish_lock('2');
    let (current, _) = crate::provider_manager::lock_digest(&broker.lock(), current_uid())
        .await
        .unwrap();
    assert_ne!(current, loaded.digest);
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (next, report) = candidate_or_refusal(&broker.config(), crate::Mode::Reload(&active)).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let next = next.expect("lock-only change belongs to lock_watch, not reload refusal");
    assert_eq!(
        next.provider_lock
            .as_ref()
            .expect("carried provider lock")
            .digest,
        loaded.digest
    );
}

#[tokio::test]
async fn restart_required_managed_edit_never_loads_another_provider() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["serverLimits"] = json!({"maxConnections": 12});
    write_config(&broker.config(), &document);
    let capture = dekopon_test_support::CaptureLayer::new();
    let (_, report) = candidate_or_refusal(&broker.config(), crate::Mode::Reload(&active.unwrap()))
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert!(report.problems.iter().any(|problem| matches!(problem,
        crate::BrokerdError::RestartRequired { categories } if categories == &["serverLimits"])));
    assert!(
        capture
            .events_where("dekopon_broker_host", &[("provider", "cli-probe")])
            .is_empty()
    );
}

#[tokio::test]
async fn reload_uses_active_managed_registry_without_the_lock_file() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.expect("managed boot candidate");
    fs::remove_file(broker.lock()).unwrap();
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (next, report) = candidate_or_refusal(&broker.config(), crate::Mode::Reload(&active)).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(next.is_some());
}

#[tokio::test]
async fn reload_uses_active_managed_registry_without_pruned_old_blob() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.expect("managed boot candidate");
    fs::remove_file(
        broker
            .directory
            .path()
            .join("store/blobs/sha256")
            .join(format!("{}.wasm", broker.component_digest)),
    )
    .unwrap();
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (next, report) = candidate_or_refusal(&broker.config(), crate::Mode::Reload(&active)).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(next.is_some());
}

#[tokio::test]
async fn managed_to_direct_provider_checks_candidate_manifest() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), crate::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document.as_object_mut().unwrap().remove("providerSet");
    document["providers"] = json!(["bad.wasm"]);
    write_owner_only(
        &broker.directory.path().join("bad.wasm"),
        b"not a component",
    );
    write_config(&broker.config(), &document);
    let (_, report) =
        candidate_or_refusal(&broker.config(), crate::Mode::Reload(&active.unwrap())).await;
    assert!(
        report
            .problems
            .iter()
            .any(|problem| matches!(problem, crate::BrokerdError::Host(_))),
        "{report:?}"
    );
}
