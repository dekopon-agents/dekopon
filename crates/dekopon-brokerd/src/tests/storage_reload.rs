use super::*;

#[tokio::test(start_paused = true)]
async fn reaper_sweeps_with_the_committed_generation_retention() {
    use dekopon_broker_protocol::GenerationOutcome;
    use dekopon_broker_protocol::{BrokerClient, FrameLimits};
    use dekopon_capability::{StorageAccess, StorageInterface, StorageScope};
    use dekopon_storage_host::StorageGrantRequest;

    let fixture = ResidentFixture::boot_with(|root, document| {
        write_owner_only(
            &root.join("storage-probe.wasm"),
            &fs::read(example_path(
                "examples/providers/storage-probe-provider.wasm",
            ))
            .unwrap(),
        );
        document["providers"]
            .as_array_mut()
            .unwrap()
            .push(json!("storage-probe.wasm"));
        document["capabilities"]["storage-probe"] = json!({
            "constraints": {
                "timeoutMs": 30_000,
                "storage": {"interface": "durable-files", "access": "read-write", "scope": "agent"}
            },
            "capabilities": {"storage-probe.run": {}}
        });
    })
    .await;
    let host = fixture.active.storage.as_ref().unwrap().clone();
    let request = StorageGrantRequest::new(
        "reaper-invocation".parse().unwrap(),
        "storage-probe.run".parse().unwrap(),
        "storage-probe".parse().unwrap(),
        StorageInterface::DurableFiles,
        StorageAccess::ReadWrite,
        StorageScope::Agent,
        "chat-agent".parse().unwrap(),
        "slack",
        "work",
        "c123",
        "c123:123.456",
    );
    drop(host.grant(request).unwrap());
    let namespace = fixture.root.path().join("provider-storage/namespaces");
    let resource = fs::read_dir(&namespace)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    fs::File::options()
        .write(true)
        .open(resource.join("last-used"))
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    drop(host);
    let ResidentFixture {
        root,
        path,
        mut document,
        active,
        ..
    } = fixture;
    drop(active);
    let broker = ManagedBroker {
        provider: "cli-probe",
        directory: root,
        component_digest: String::new(),
        component_bytes: 0,
    };
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let (old, GenerationOutcome::Active) =
        digest_outcome(client.observe_generation().await.unwrap())
    else {
        panic!("boot generation active");
    };
    assert!(resource.exists(), "boot retention keeps expired storage");
    document["capabilities"]["storage-probe"]["constraints"]["storage"]["retention"] =
        json!({"mode": "idle-ttl", "idleTtlMs": 60_000});
    write_config(&path, &document);
    polled_past(&client, &old).await;
    tokio::time::advance(std::time::Duration::from_secs(12 * 60 * 60)).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while resource.exists() && std::time::Instant::now() < deadline {
        tokio::task::yield_now().await;
    }
    assert!(
        !resource.exists(),
        "the next production sweep must use the reloaded retention"
    );
    task.abort();
    task.await.unwrap_err();
}

#[tokio::test]
async fn a_valid_policy_reload_prepares_with_an_active_storage_writer() {
    let fixture = ResidentFixture::boot().await;
    write_owner_only(
        &fixture.cedar,
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (prepared, report) =
        candidate_or_refusal(&fixture.path, crate::Mode::Reload(&fixture.active)).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(
        prepared.is_some(),
        "valid policy edit must prepare alongside the active writer"
    );
    assert_eq!(fs::read(&fixture.live).unwrap(), b"active asset");
}

#[tokio::test]
async fn a_refused_policy_reload_keeps_the_live_asset() {
    use crate::BrokerdError;
    use dekopon_broker::PolicyBuildError;
    let fixture = ResidentFixture::boot().await;
    write_owner_only(&fixture.cedar, b"not cedar");
    let (prepared, report) =
        candidate_or_refusal(&fixture.path, crate::Mode::Reload(&fixture.active)).await;
    assert!(prepared.is_none());
    assert_eq!(fs::read(&fixture.live).unwrap(), b"active asset");
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Policy {
            source: PolicyBuildError::Parse { .. },
            ..
        }
    )));
}

#[tokio::test]
async fn changed_storage_refuses_without_creating_the_candidate_root() {
    use crate::BrokerdError;
    let mut fixture = ResidentFixture::boot().await;
    fixture.document["storage"]["rootPath"] = json!("other-storage");
    write_config(&fixture.path, &fixture.document);
    let (prepared, report) =
        candidate_or_refusal(&fixture.path, crate::Mode::Reload(&fixture.active)).await;
    assert!(prepared.is_none());
    assert!(matches!(report.problems.as_slice(),
        [BrokerdError::RestartRequired { categories }] if categories == &["storage"]));
    assert!(!fixture.root.path().join("other-storage").exists());
}
