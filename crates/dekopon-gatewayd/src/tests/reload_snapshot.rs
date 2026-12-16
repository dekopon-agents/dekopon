use super::*;

#[tokio::test]
async fn resident_gateway_edits_refuse_the_whole_reload_and_preserve_the_old_snapshot() {
    let root = catalog_root();
    let path = write_config(root.path(), &document(root.path()));
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let active_routes = active_routes(&active);
    let old_sources = gateway_sources(&active).await;
    let mut edited = document(root.path());
    edited["broker"]["serverUid"] = json!(502);
    edited["sessions"] = json!({"maxConcurrent": 7});
    write_config(root.path(), &edited);
    let (candidate, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Boot,
        None,
        Some((&active, &old_sources, &active_routes)),
    )
    .await;
    assert!(candidate.is_none());
    assert!(
        report.problems.iter().any(|problem| matches!(problem,
            crate::GatewaydError::Config(ConfigError::RestartRequired { categories })
                if categories == &["broker"]
        )),
        "{report:?}"
    );
    assert_eq!(
        old_sources.config.0.get(&path),
        Some(&serde_json::to_vec(&document(root.path())).unwrap())
    );
    write_config(root.path(), &document(root.path()));
    let (candidate, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Boot,
        None,
        Some((&active, &old_sources, &active_routes)),
    )
    .await;
    assert!(candidate.is_some(), "{report:?}");
}

#[tokio::test]
async fn active_reload_ignores_unset_transport_token_but_still_checks_model_credentials() {
    const BOT_TOKEN: &str = "DEKOPON_GATEWAYD_TEST_UNSET_RELOAD_BOT_E82C";
    const MODEL_KEY: &str = "DEKOPON_GATEWAYD_TEST_UNSET_RELOAD_MODEL_E82C";
    assert!(std::env::var_os(BOT_TOKEN).is_none());
    assert!(std::env::var_os(MODEL_KEY).is_none());
    let root = catalog_root();
    let mut config = document(root.path());
    config["transports"] = json!([{
        "name": "dev", "kind": "telegramLongPoll", "botTokenEnv": BOT_TOKEN,
        "endpoint": "http://127.0.0.1:1"
    }]);
    let path = write_config(root.path(), &config);
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let active_routes = active_routes(&active);
    let sources = gateway_sources(&active).await;
    let (candidate, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Boot,
        None,
        Some((&active, &sources, &active_routes)),
    )
    .await;
    let candidate = candidate.unwrap_or_else(|| panic!("active reload rejected: {report:?}"));
    assert!(
        candidate.prepared.is_none(),
        "reload must not build transports"
    );
    assert!(
        !report
            .problems
            .iter()
            .any(|problem| matches!(problem, crate::GatewaydError::Startup { .. }))
    );

    config["models"][0]["apiKeyEnv"] = json!(MODEL_KEY);
    write_config(root.path(), &config);
    let (candidate, report) = crate::load_candidate_against(
        &path,
        None,
        config::LoadMode::Boot,
        None,
        Some((&active, &sources, &active_routes)),
    )
    .await;
    assert!(candidate.is_none());
    assert!(report.problems.iter().any(|problem| matches!(problem,
        crate::GatewaydError::Startup { problems } if problems.iter().any(|problem| matches!(problem,
            crate::StartupProblem::ModelCredential(error) if error.variable == MODEL_KEY
        ))
    )), "model credential must still be checked: {report:?}");
}

#[tokio::test]
async fn snapshot_classifies_resident_changes_separately_from_models_and_indicators() {
    let root = temporary();
    let path = write_config(root.path(), &document(root.path()));
    let before = config::GatewaySources {
        ca_bundles: Default::default(),
        config: config::source_snapshot(&path, None, crate::current_uid())
            .await
            .unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    let mut edited = document(root.path());
    edited["broker"]["serverUid"] = json!(502);
    edited["sessions"] = json!({"maxConcurrent": 7, "indicators": {"mode": "off"}});
    edited["models"][0]["model"] = json!("changed-qwen");
    edited["telemetry"] = serde_json::Value::Null;
    write_config(root.path(), &edited);
    let after = config::GatewaySources {
        ca_bundles: Default::default(),
        config: config::source_snapshot(&path, None, crate::current_uid())
            .await
            .unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    let changes = before.changes(&after).unwrap();
    assert_eq!(changes.restart_required, ["broker"]);
    assert_eq!(changes.swap, ["models", "indicators", "maxConcurrent"]);
    edited = document(root.path());
    edited["metering"] = json!({});
    edited["sessions"] = json!({});
    edited["telemetry"] = serde_json::Value::Null;
    write_config(root.path(), &edited);
    let equivalent = config::GatewaySources {
        ca_bundles: Default::default(),
        config: config::source_snapshot(&path, None, crate::current_uid())
            .await
            .unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    assert_eq!(
        before.changes(&equivalent).unwrap(),
        config::GatewayChanges::default()
    );
    edited["sessions"]["maxConcurrent"] = json!(config::SessionsConfig::default().max_concurrent);
    write_config(root.path(), &edited);
    let explicit_default = config::GatewaySources {
        ca_bundles: Default::default(),
        config: config::source_snapshot(&path, None, crate::current_uid())
            .await
            .unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    assert_eq!(
        before.changes(&explicit_default).unwrap(),
        config::GatewayChanges::default()
    );
    edited["futureLive"] = json!(true);
    write_config(root.path(), &edited);
    let unknown = config::GatewaySources {
        ca_bundles: Default::default(),
        config: config::source_snapshot(&path, None, crate::current_uid())
            .await
            .unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    assert!(matches!(
        before.changes(&unknown),
        Err(ConfigError::UnclassifiedSource)
    ));
    edited = document(root.path());
    edited["transports"][0]["indicators"] = json!({"mode": "off"});
    write_config(root.path(), &edited);
    config::load(&path, crate::current_uid())
        .await
        .expect("05 indicator schema resolves");
    let indicators = config::GatewaySources {
        ca_bundles: Default::default(),
        config: config::source_snapshot(&path, None, crate::current_uid())
            .await
            .unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    let changes = before.changes(&indicators).unwrap();
    assert!(changes.restart_required.is_empty());
    assert_eq!(changes.swap, ["indicators"]);
}

#[tokio::test]
async fn instruction_source_change_is_part_of_the_prepared_catalog_snapshot() {
    let root = temporary();
    let catalog_path = root.path().join("dekopon.yaml");
    fs::write(
        &catalog_path,
        catalog_text(true, Some("reasoning")).replace(
            "instructions: Answer briefly and never claim authority.",
            "instructionsFile: instructions.txt",
        ),
    )
    .unwrap();
    let instructions = root.path().join("instructions.txt");
    fs::write(&instructions, "use current evidence").unwrap();
    let path = write_config(root.path(), &document(root.path()));
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let snapshot = gateway_sources(&active).await;
    assert_eq!(
        snapshot.catalog.0.get(&instructions).map(Vec::as_slice),
        Some(b"use current evidence".as_slice())
    );
    fs::write(&instructions, "use older evidence").unwrap();
    assert!(
        !snapshot
            .still_current(&path, &catalog_path, crate::current_uid())
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn catalog_snapshot_refuses_sources_changed_after_catalog_load() {
    for changed in [
        "instructions",
        "skill",
        "resource",
        "new resource",
        "new catalog file",
    ] {
        let root = temporary();
        let directory = root.path().join("catalog");
        fs::create_dir(&directory).unwrap();
        let skill = mounted_skill(&directory.join("skills"), "counting");
        let text = catalog_text(true, Some("reasoning")).replace(
            "instructions: Answer briefly and never claim authority.",
            "instructionsFile: instructions.txt",
        );
        fs::write(
            directory.join("agent.yaml"),
            format!("{text}  skills:\n    - skills/counting\n"),
        )
        .unwrap();
        let instructions = directory.join("instructions.txt");
        fs::write(&instructions, "original instructions").unwrap();
        let catalog = LocalCatalog::load(&directory).unwrap();
        match changed {
            "instructions" => fs::write(&instructions, "new instructions").unwrap(),
            "skill" => fs::write(
                skill.source().join("SKILL.md"),
                format!(
                    "{}\nNew body.\n",
                    fs::read_to_string(skill.source().join("SKILL.md")).unwrap()
                ),
            )
            .unwrap(),
            "resource" => fs::write(
                skill.source().join("references/table.md"),
                "changed resource",
            )
            .unwrap(),
            "new resource" => fs::write(
                skill.source().join("references/more.md"),
                "another resource",
            )
            .unwrap(),
            "new catalog file" => fs::write(
                directory.join("second.yaml"),
                text.replace("name: reviewer", "name: second"),
            )
            .unwrap(),
            _ => unreachable!("test cases are closed"),
        }
        assert!(
            matches!(
                config::source_snapshot(&directory, Some(&catalog), crate::current_uid()).await,
                Err(ConfigError::ChangedDuringLoad)
            ),
            "{changed}"
        );
        let repaired = LocalCatalog::load(&directory).unwrap();
        let snapshot = config::source_snapshot(&directory, Some(&repaired), crate::current_uid())
            .await
            .unwrap();
        let id = "reviewer".parse().unwrap();
        assert_eq!(
            snapshot.0.get(&instructions).map(Vec::as_slice),
            repaired
                .agent(&id)
                .unwrap()
                .spec
                .instructions
                .as_ref()
                .map(String::as_bytes)
        );
    }
}

#[tokio::test]
async fn catalog_snapshot_includes_skill_resource_membership() {
    let root = temporary();
    let skill = mounted_skill(&root.path().join("skills"), "counting");
    let catalog_path = root.path().join("dekopon.yaml");
    fs::write(
        &catalog_path,
        format!(
            "{}  skills:\n    - skills/counting\n",
            catalog_text(true, Some("reasoning"))
        ),
    )
    .unwrap();
    let path = write_config(root.path(), &document(root.path()));
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let old = gateway_sources(&active).await;
    let resource = skill.source().join("references/table.md");
    assert_eq!(
        old.catalog.0.get(&resource).map(Vec::as_slice),
        Some(b"one two three\n".as_slice())
    );
    let added = skill.source().join("references/more.md");
    fs::write(&added, "new reference").unwrap();
    assert!(
        !old.still_current(&path, &catalog_path, crate::current_uid())
            .await
            .unwrap()
    );
    let new = gateway_sources(&active).await;
    assert!(new.catalog.0.contains_key(&added));
    assert_eq!(old.changes(&new).unwrap().swap, ["catalog"]);
}

#[tokio::test]
async fn gateway_source_snapshot_changes_for_bytes_and_directory_membership() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let first = config::source_snapshot(&directory, None, crate::current_uid())
        .await
        .unwrap();
    let path = directory.join("host.yaml");
    let mtime = fs::metadata(&path).unwrap().modified().unwrap();
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] = b' ';
    fs::write(&path, bytes).unwrap();
    fs::File::open(&path).unwrap().set_modified(mtime).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), mtime);
    let second = config::source_snapshot(&directory, None, crate::current_uid())
        .await
        .unwrap();
    assert_ne!(first, second);
    let added = directory.join("more.yaml");
    fs::write(&added, b"apiVersion: dekopon/v1\n").unwrap();
    let third = config::source_snapshot(&directory, None, crate::current_uid())
        .await
        .unwrap();
    assert_ne!(second, third);
    fs::remove_file(added).unwrap();
    assert_eq!(
        second,
        config::source_snapshot(&directory, None, crate::current_uid())
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn a_changed_gateway_source_permission_or_missing_file_cannot_prepare() {
    let root = temporary();
    let path = write_config(root.path(), &document(root.path()));
    fs::set_permissions(&path, fs::Permissions::from_mode(0o666)).unwrap();
    assert!(matches!(
        config::source_snapshot(&path, None, crate::current_uid()).await,
        Err(ConfigError::InsecureFile {
            source: dekopon_core::FileHygieneError::InsecureMode { .. },
            ..
        })
    ));
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        config::source_snapshot(&path, None, crate::current_uid()).await,
        Err(ConfigError::Read { .. })
    ));
}

#[tokio::test]
async fn regular_gateway_source_read_checks_injected_root_and_mount_ownership() {
    let root = temporary();
    let path = write_config(root.path(), &document(root.path()));
    let bytes = fs::read(&path).unwrap();
    let uid = crate::current_uid();
    let read_as = |owner, read_only| {
        config::read_gateway_regular_file_at(
            &path,
            65533,
            owner,
            read_only,
            |file, accepted_uid, tier, maximum| {
                assert_eq!(accepted_uid, owner);
                dekopon_core::read_trusted_file(file, uid, tier, maximum)
            },
        )
    };
    assert_eq!(read_as(0, true).unwrap(), bytes);
    assert!(matches!(
        read_as(0, false),
        Err(dekopon_core::FileHygieneError::WrongOwner {
            owner: 0,
            expected: 65533,
            ..
        })
    ));
    assert_eq!(read_as(65533, false).unwrap(), bytes);
    assert_eq!(
        config::read_config_file(path.clone(), uid).await.unwrap(),
        bytes
    );
    fs::set_permissions(&path, fs::Permissions::from_mode(0o666)).unwrap();
    assert!(matches!(
        read_as(0, true),
        Err(dekopon_core::FileHygieneError::InsecureMode { .. })
    ));
}

fn read_projection(path: &Path, after_read: impl FnOnce()) -> Result<Vec<u8>, ConfigError> {
    let projection = dekopon_config::Projection::verify(path, crate::current_uid(), true)
        .map_err(config::projection_refusal)?;
    config::read_projected_file(path, &projection, after_read)
}

#[test]
fn a_projection_switch_during_read_is_a_changed_candidate() {
    let root = temporary();
    for generation in ["..old", "..new"] {
        let directory = root.path().join(generation);
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("gateway.yaml"), b"valid bytes").unwrap();
    }
    let data = root.path().join("..data");
    let path = root.path().join("gateway.yaml");
    std::os::unix::fs::symlink("..old", &data).unwrap();
    std::os::unix::fs::symlink("..data/gateway.yaml", &path).unwrap();
    assert!(matches!(
        read_projection(&path, || {
            let next = root.path().join("..next");
            std::os::unix::fs::symlink("..new", &next).unwrap();
            fs::rename(next, &data).unwrap();
        }),
        Err(ConfigError::ChangedDuringLoad)
    ));
}

#[test]
fn a_read_only_projection_follows_the_replaced_data_generation() {
    let root = temporary();
    for (generation, contents) in [
        ("..old", b"first".as_slice()),
        ("..new", b"second".as_slice()),
    ] {
        let directory = root.path().join(generation);
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("gateway.yaml"), contents).unwrap();
    }
    let data = root.path().join("..data");
    let key = root.path().join("gateway.yaml");
    std::os::unix::fs::symlink("..old", &data).unwrap();
    std::os::unix::fs::symlink("..data/gateway.yaml", &key).unwrap();
    assert_eq!(read_projection(&key, || {}).unwrap(), b"first");
    std::os::unix::fs::symlink("..new", root.path().join("..next")).unwrap();
    fs::rename(root.path().join("..next"), &data).unwrap();
    assert_eq!(read_projection(&key, || {}).unwrap(), b"second");
    fs::set_permissions(
        root.path().join("..new/gateway.yaml"),
        fs::Permissions::from_mode(0o666),
    )
    .unwrap();
    assert!(matches!(
        read_projection(&key, || {}),
        Err(ConfigError::InsecureProjection { .. })
    ));
}

#[test]
fn a_projected_skill_directory_snapshots_the_listing_of_its_data_generation() {
    let root = temporary();
    let skill = root.path().join("..2026_10_16/pull-request-review");
    fs::create_dir_all(skill.join("references")).unwrap();
    fs::write(skill.join("SKILL.md"), b"skill").unwrap();
    std::os::unix::fs::symlink("..2026_10_16", root.path().join("..data")).unwrap();
    let entry = root.path().join("pull-request-review");
    std::os::unix::fs::symlink("..data/pull-request-review", &entry).unwrap();
    let projection =
        dekopon_config::Projection::verify(&entry, crate::current_uid(), true).unwrap();
    let mut expected = Vec::new();
    for name in ["SKILL.md", "references"] {
        expected.extend_from_slice(&u32::try_from(name.len()).unwrap().to_be_bytes());
        expected.extend_from_slice(name.as_bytes());
    }
    assert_eq!(
        config::read_projected_listing(&entry, &projection).unwrap(),
        expected
    );
    fs::create_dir(root.path().join("..2026_10_17")).unwrap();
    std::os::unix::fs::symlink("..2026_10_17", root.path().join("..next")).unwrap();
    fs::rename(root.path().join("..next"), root.path().join("..data")).unwrap();
    assert!(matches!(
        config::read_projected_listing(&entry, &projection),
        Err(ConfigError::ChangedDuringLoad)
    ));
}

#[tokio::test]
async fn a_whole_configmap_skill_root_snapshots_its_data_generation_and_sees_the_next() {
    let root = temporary();
    let skill = root.path().join("pull-request-review");
    let publish = |generation: &str, names: &[&str]| {
        let directory = skill.join(generation);
        fs::create_dir_all(&directory).unwrap();
        for name in names {
            fs::write(directory.join(name), name.as_bytes()).unwrap();
        }
        std::os::unix::fs::symlink(generation, skill.join("..next")).unwrap();
        fs::rename(skill.join("..next"), skill.join("..data")).unwrap();
    };
    let listing = |names: &[&str]| {
        let mut bytes = Vec::new();
        for name in names {
            bytes.extend_from_slice(&u32::try_from(name.len()).unwrap().to_be_bytes());
            bytes.extend_from_slice(name.as_bytes());
        }
        bytes
    };
    publish("..2026_10_16", &["SKILL.md"]);
    std::os::unix::fs::symlink("..data/SKILL.md", skill.join("SKILL.md")).unwrap();
    let verify = || dekopon_config::Projection::verify_root(&skill, crate::current_uid(), true);

    let first = verify().unwrap();
    for _ in 0..2 {
        assert_eq!(
            config::read_projected_listing(&skill, &first).unwrap(),
            listing(&["SKILL.md"])
        );
    }

    publish("..2026_10_17", &["SKILL.md", "notes.md"]);
    assert!(matches!(
        config::read_projected_listing(&skill, &first),
        Err(ConfigError::ChangedDuringLoad)
    ));
    assert_eq!(
        config::read_projected_listing(&skill, &verify().unwrap()).unwrap(),
        listing(&["SKILL.md", "notes.md"])
    );
    assert!(matches!(
        config::read_source_entry(skill.clone(), crate::current_uid()).await,
        Err(ConfigError::InsecureProjection { path }) if path == skill
    ));
}

#[tokio::test]
async fn a_writable_projection_is_refused_even_when_its_target_is_valid() {
    let root = temporary();
    let generation = root.path().join("..2026_10_15");
    fs::create_dir(&generation).expect("generation");
    fs::write(
        generation.join("gateway.yaml"),
        serde_json::to_vec(&document(root.path())).unwrap(),
    )
    .expect("projection contents");
    std::os::unix::fs::symlink("..2026_10_15", root.path().join("..data")).expect("data link");
    std::os::unix::fs::symlink("..data/gateway.yaml", root.path().join("gateway.yaml"))
        .expect("key link");
    let error = config::load(root.path().join("gateway.yaml"), crate::current_uid())
        .await
        .expect_err("writable projection cannot be trusted");
    assert!(matches!(error, ConfigError::InsecureProjection { .. }));
}
