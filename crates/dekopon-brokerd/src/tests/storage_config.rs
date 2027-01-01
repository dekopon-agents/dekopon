use super::*;

#[tokio::test]
async fn storage_root_rejects_future_socket_and_broker_file_collisions() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("configuration fixture");
    let path = directory.path().join("broker.yaml");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    write_owner_only(
        &directory.path().join("cli-probe.wasm"),
        b"component fixture",
    );
    fs::create_dir(directory.path().join("provider-storage")).expect("storage root");

    let mut document = attested_document(uid);
    document["socketPath"] = json!("provider-storage/broker.sock");
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default())
        .expect("storage limits serialize");
    storage
        .as_object_mut()
        .expect("storage object")
        .extend([("rootPath".to_owned(), json!("provider-storage"))]);
    document["storage"] = storage;
    write_config(&path, &document);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::StorageStateCollision)
    ));

    write_owner_only(
        &directory.path().join("provider-storage/inside.wasm"),
        b"component fixture",
    );
    let mut document = attested_document(uid);
    document["providers"] = json!(["provider-storage/inside.wasm"]);
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default())
        .expect("storage limits serialize");
    storage
        .as_object_mut()
        .expect("storage object")
        .extend([("rootPath".to_owned(), json!("provider-storage"))]);
    document["storage"] = storage;
    write_config(&path, &document);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::StorageStateCollision)
    ));
}

#[tokio::test]
async fn configured_storage_ancestor_symlinks_are_not_canonicalized_away() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("configuration fixture");
    let path = directory.path().join("broker.yaml");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    write_owner_only(
        &directory.path().join("cli-probe.wasm"),
        b"component fixture",
    );
    let actual = directory.path().join("actual-storage-parent");
    fs::create_dir(&actual).expect("actual parent");
    fs::set_permissions(&actual, fs::Permissions::from_mode(0o700)).expect("parent mode");
    std::os::unix::fs::symlink(&actual, directory.path().join("storage-parent"))
        .expect("ancestor symlink");

    let mut document = attested_document(uid);
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default())
        .expect("storage limits serialize");
    storage.as_object_mut().expect("storage object").extend([(
        "rootPath".to_owned(),
        json!("storage-parent/provider-storage"),
    )]);
    document["storage"] = storage;
    write_config(&path, &document);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::StoragePath { .. })
    ));
    assert!(!actual.join("provider-storage").exists());
}

#[tokio::test]
async fn refused_storage_and_frame_bounds_keep_the_field_that_refused_them() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("configuration fixture");
    let path = directory.path().join("broker.yaml");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    write_owner_only(
        &directory.path().join("cli-probe.wasm"),
        b"component fixture",
    );
    fs::create_dir(directory.path().join("provider-storage")).expect("storage root");

    let mut document = attested_document(uid);
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default())
        .expect("storage limits serialize");
    storage.as_object_mut().expect("storage object").extend([
        ("rootPath".to_owned(), json!("provider-storage")),
        ("maxFileBytes".to_owned(), json!(0)),
    ]);
    document["storage"] = storage;
    write_config(&path, &document);
    let error = config::load(&path, uid)
        .await
        .expect_err("a zero storage ceiling is not a deployable configuration");
    let config::ConfigError::InvalidStorage {
        source: dekopon_storage_host::StorageConfigError::Zero { field },
    } = error
    else {
        panic!("the refused storage field must survive into the configuration error: {error}");
    };
    assert_eq!(field, "maxFileBytes");

    let mut document = attested_document(uid);
    document["serverLimits"] = json!({
        "maxFrameBytes": dekopon_broker_protocol::DEFAULT_MAX_FRAME_BYTES,
        "ioTimeoutMs": 0,
        "maxConnections": config::DEFAULT_MAX_CONNECTIONS,
        "shutdownGraceMs": 120_000
    });
    write_config(&path, &document);
    let error = config::load(&path, uid)
        .await
        .expect_err("a zero frame I/O timeout is not a deployable configuration");
    assert!(
        matches!(
            error,
            config::ConfigError::InvalidFrameLimits {
                source: dekopon_broker_protocol::ProtocolError::ZeroTimeout
            }
        ),
        "a zero I/O timeout must be distinguishable from an out-of-range frame ceiling: {error}"
    );
}

#[test]
fn storage_section_is_optional_all_or_nothing_and_strict() {
    let uid = current_uid();
    let mut document = attested_document(uid);
    assert!(serde_json::from_value::<config::BrokerdConfig>(document.clone()).is_ok());

    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default())
        .expect("storage limits serialize");
    let object = storage.as_object_mut().expect("limits object");
    object.insert(
        "rootPath".to_owned(),
        json!("/var/lib/dekopon-provider-storage"),
    );
    document["storage"] = storage.clone();
    let decoded = serde_json::from_value::<config::BrokerdConfig>(document.clone())
        .expect("complete strict storage section decodes");
    assert_eq!(
        decoded.storage.expect("storage").limits.max_root_bytes,
        2 * 1024 * 1024 * 1024
    );

    document["storage"]
        .as_object_mut()
        .expect("storage object")
        .remove("maxRootBytes");
    assert!(
        serde_json::from_value::<config::BrokerdConfig>(document.clone()).is_err(),
        "presence requires every storage field"
    );

    document["storage"] = storage;
    document["storage"]["namespaceKeyPath"] = json!("/etc/dekopon-storage-key/storage-key.yaml");
    let refused = serde_json::from_value::<config::BrokerdConfig>(document)
        .expect_err("a retired storage field is refused");
    assert!(
        refused.to_string().contains("namespaceKeyPath"),
        "{refused}"
    );
}

#[tokio::test]
async fn check_requires_the_listed_commands_storage_interface_after_overrides() {
    use crate::{BrokerdError, capabilities::CapabilityProblem};
    use dekopon_capability::StorageInterface;

    let fixture = WorkflowFixture::new();
    let root = fixture._root.path();
    let mut document = attested_document(current_uid());
    serve_notes(root, &mut document);
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default())
        .expect("fixture config");
    storage["rootPath"] = json!("provider-storage");
    document["storage"] = storage;
    write_owner_only(
        &root.join("policies.cedar"),
        br#"@id("notes") permit(principal, action, resource);"#,
    );
    document["capabilities"]["storage-probe"]["capabilities"] = json!({"storage-probe.run": {}});
    let grant = |interface| json!({"interface": interface, "access": "read-only", "scope": "shared-conversation"});
    for configured in [
        None,
        Some(StorageInterface::Workspace),
        Some(StorageInterface::DurableFiles),
    ] {
        if let Some(interface) = configured {
            document["capabilities"]["storage-probe"]["constraints"]["storage"] =
                grant(StorageInterface::DurableFiles);
            document["capabilities"]["storage-probe"]["capabilities"]["storage-probe.run"] =
                json!({"constraints": {"storage": grant(interface)}});
        }
        write_config(&fixture.config, &document);
        let report = crate::check(&fixture.config, None, None).await;
        if configured == Some(StorageInterface::DurableFiles) {
            assert!(report.problems.is_empty(), "{report:?}");
        } else {
            let [BrokerdError::Capabilities { problems }] = report.problems.as_slice() else {
                panic!("{report:?}");
            };
            assert_eq!(
                *problems,
                [CapabilityProblem::MissingStorage {
                    capability: "storage-probe.run".parse().expect("fixture capability"),
                    required: StorageInterface::DurableFiles,
                    configured
                }]
            );
        }
    }
}

#[test]
fn scratch_storage_directory_is_owner_only() {
    let storage = crate::StorageConfig {
        root_path: "provider-storage".into(),
        limits: dekopon_storage_host::StorageLimits::default(),
    };
    let (scratch, _host) = crate::scratch_storage(&storage).unwrap();
    let mode = fs::metadata(scratch.path()).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o700);
}

#[tokio::test]
async fn check_accepts_read_only_storage_for_a_writer() {
    let fixture = WorkflowFixture::new();
    let root = fixture._root.path();
    let mut document = attested_document(current_uid());
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default()).unwrap();
    storage["rootPath"] = json!("provider-storage");
    document["storage"] = storage;
    serve_notes(root, &mut document);
    for id in ["storage-probe.read-note", "storage-probe.write-note"] {
        let grant = &mut document["capabilities"]["storage-probe"]["capabilities"][id]["constraints"]
            ["storage"];
        grant["scope"] = json!("shared-conversation");
        grant["access"] = json!("read-only");
    }
    write_config(&fixture.config, &document);
    write_owner_only(
        &root.join("policies.cedar"),
        br#"@id("notes") permit(principal, action, resource);"#,
    );
    let report = crate::check(&fixture.config, None, None).await;
    assert!(report.problems.is_empty(), "{report:?}");
}

#[tokio::test]
async fn each_storage_fs_quota_conflict_fails_at_boot() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("configuration fixture");
    let path = directory.path().join("broker.yaml");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    write_owner_only(
        &directory.path().join("cli-probe.wasm"),
        b"component fixture",
    );
    fs::create_dir(directory.path().join("provider-storage")).expect("storage root");
    let developer = json!([{"match": {"agent": "scientist-developer"}, "maxBytes": 8}]);
    for (fs_config, conflict, pool_over_total) in [
        (
            json!({"maxTotalBytes": 4, "perPool": {"maxBytes": 8, "maxFileBytes": 1}}),
            "pool over total",
            true,
        ),
        (
            json!({"maxTotalBytes": 64, "perPool": {"maxBytes": 8, "maxFileBytes": 16}}),
            "file over pool",
            false,
        ),
        (
            json!({"maxTotalBytes": 4, "perPool": {"maxBytes": 2, "maxFileBytes": 1}, "overrides": developer}),
            "override over total",
            true,
        ),
        (
            json!({"maxTotalBytes": 64, "perPool": {"maxBytes": 32, "maxFileBytes": 16}, "overrides": developer}),
            "file over override",
            false,
        ),
    ] {
        let mut document = attested_document(uid);
        let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default())
            .expect("storage limits serialize");
        storage.as_object_mut().expect("storage object").extend([
            ("rootPath".to_owned(), json!("provider-storage")),
            ("fs".to_owned(), fs_config),
        ]);
        document["storage"] = storage;
        write_config(&path, &document);
        let error = config::load(&path, uid).await.expect_err(conflict);
        let matched = if pool_over_total {
            matches!(
                error,
                config::ConfigError::InvalidStorage {
                    source: dekopon_storage_host::StorageConfigError::PoolCapOverTotal { .. }
                }
            )
        } else {
            matches!(
                error,
                config::ConfigError::InvalidStorage {
                    source: dekopon_storage_host::StorageConfigError::FileCapOverPoolCap { .. }
                }
            )
        };
        assert!(matched, "{conflict}: {error}");
    }
}
