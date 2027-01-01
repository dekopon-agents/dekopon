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
    config["routes"] = json!({"/telegram/dev/dm":{"agent":"reviewer"}});
    config["models"]["helper"] = config["models"]["local-qwen"].clone();
    config["models"]["helper"]["classes"] = json!([]);
    config["models"]["helper"]["mount"] = json!(false);
    config["models"]["helper"]["apiKeyEnv"] = json!(MODEL_KEY);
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

    config["routes"]["/telegram/dev/dm"]["models"] = json!(["helper"]);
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
            crate::StartupProblem::ModelCredential(error) if error.variable == MODEL_KEY && error.model == "helper"
        ))
    )), "model credential must still be checked: {report:?}");
}

#[tokio::test]
async fn snapshot_classifies_resident_changes_separately_from_models_and_indicators() {
    let root = temporary();
    let path = write_config(root.path(), &document(root.path()));
    let before = config::GatewaySources {
        ca_bundles: Default::default(),
        config: settings_sources(&path).unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    let mut edited = document(root.path());
    edited["broker"]["serverUid"] = json!(502);
    edited["sessions"] = json!({"maxConcurrent": 7});
    edited["routes"]["/fauxlack/dev/dm"]["indicators"] = json!({"reaction":{"working":"on"}});
    edited["models"]["local-qwen"]["model"] = json!("changed-qwen");
    edited["telemetry"] = serde_json::Value::Null;
    write_config(root.path(), &edited);
    let after = config::GatewaySources {
        ca_bundles: Default::default(),
        config: settings_sources(&path).unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    let changes = before.changes(&after).unwrap();
    assert_eq!(changes.restart_required, ["broker"]);
    assert_eq!(changes.swap, ["models", "routes", "maxConcurrent"]);
    edited = document(root.path());
    edited["metering"] = json!({});
    edited["sessions"] = json!({});
    edited["telemetry"] = serde_json::Value::Null;
    write_config(root.path(), &edited);
    let equivalent = config::GatewaySources {
        ca_bundles: Default::default(),
        config: settings_sources(&path).unwrap(),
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
        config: settings_sources(&path).unwrap(),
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
        config: settings_sources(&path).unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    assert!(matches!(
        before.changes(&unknown),
        Err(ConfigError::UnclassifiedSource)
    ));
    edited = document(root.path());
    edited["routes"]["/fauxlack/dev/dm"]["indicators"] = json!({"reaction":{"working":"on"}});
    write_config(root.path(), &edited);
    config::load(&path, crate::current_uid())
        .await
        .expect("05 indicator schema resolves");
    let indicators = config::GatewaySources {
        ca_bundles: Default::default(),
        config: settings_sources(&path).unwrap(),
        catalog: config::SourceSnapshot(Default::default()),
    };
    let changes = before.changes(&indicators).unwrap();
    assert!(changes.restart_required.is_empty());
    assert_eq!(changes.swap, ["routes"]);
}

#[tokio::test]
async fn instruction_source_change_is_part_of_the_prepared_catalog_snapshot() {
    let root = temporary();
    let catalog_path = root.path().join("dekopon.yaml");
    write_source(
        &catalog_path,
        catalog_text(true, Some("reasoning")).replace(
            "instructions: Answer briefly and never claim authority.",
            "instructionsFile: instructions.txt",
        ),
    );
    let instructions = root.path().join("instructions.txt");
    write_source(&instructions, "use current evidence");
    let path = write_config(root.path(), &document(root.path()));
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let snapshot = gateway_sources(&active).await;
    assert_eq!(
        snapshot.catalog.0.get(&instructions).map(Vec::as_slice),
        Some(b"use current evidence".as_slice())
    );
    fs::write(&instructions, "use older evidence").unwrap();
    let edited = gateway_sources(&active).await;
    assert_eq!(snapshot.changes(&edited).unwrap().swap, ["catalog"]);
}

#[tokio::test]
async fn catalog_snapshot_includes_skill_resource_membership() {
    let root = temporary();
    let skill = mounted_skill(&root.path().join("skills"), "counting");
    let catalog_path = root.path().join("dekopon.yaml");
    write_source(
        &catalog_path,
        format!(
            "{}  skills:\n    - skills/counting\n",
            catalog_text(true, Some("reasoning"))
        ),
    );
    let path = write_config(root.path(), &document(root.path()));
    let active = config::load(&path, crate::current_uid()).await.unwrap();
    let old = gateway_sources(&active).await;
    let resource = skill.source().join("references/table.md");
    assert_eq!(
        old.catalog.0.get(&resource).map(Vec::as_slice),
        Some(b"one two three\n".as_slice())
    );
    let added = skill.source().join("references/more.md");
    write_source(&added, "new reference");
    let new = gateway_sources(&active).await;
    assert!(new.catalog.0.contains_key(&added));
    assert_eq!(old.changes(&new).unwrap().swap, ["catalog"]);
}

#[tokio::test]
async fn gateway_source_snapshot_changes_for_bytes_and_directory_membership() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let first = settings_sources(&directory).unwrap();
    let path = directory.join("host.yaml");
    let mtime = fs::metadata(&path).unwrap().modified().unwrap();
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] = b' ';
    fs::write(&path, bytes).unwrap();
    fs::File::open(&path).unwrap().set_modified(mtime).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), mtime);
    let second = settings_sources(&directory).unwrap();
    assert_ne!(first, second);
    let added = directory.join("more.yaml");
    write_source(&added, b"apiVersion: dekopon/v1\n");
    let third = settings_sources(&directory).unwrap();
    assert_ne!(second, third);
    fs::remove_file(added).unwrap();
    assert_eq!(second, settings_sources(&directory).unwrap());
}

#[test]
fn shared_gateway_settings_accept_only_root_or_the_gateway_as_owner() {
    let root = temporary();
    let directory = check_fixture(root.path(), "reviewer", &[]);
    let file = directory.join("host.yaml");
    let service = config::InProcess::default();
    let owner = crate::current_uid();
    let other = if owner == 65533 { 65532 } else { 65533 };
    for path in [&directory, &file] {
        let read = service.reader(other).settings(path);
        if owner == 0 {
            assert_eq!(read.unwrap(), settings_sources(path).unwrap());
        } else if path == &directory {
            assert!(matches!(
                read,
                Err(ConfigError::Fragments(
                    dekopon_core::fragments::FragmentError::InsecureDirectory { .. }
                ))
            ));
        } else {
            assert!(matches!(
                read,
                Err(ConfigError::InsecureFile {
                    source: dekopon_core::FileHygieneError::WrongOwner { .. },
                    ..
                })
            ));
        }
    }
}

#[tokio::test]
async fn a_changed_gateway_source_permission_or_missing_file_cannot_prepare() {
    let root = temporary();
    let path = write_config(root.path(), &document(root.path()));
    fs::set_permissions(&path, fs::Permissions::from_mode(0o666)).unwrap();
    assert!(matches!(
        settings_sources(&path),
        Err(ConfigError::InsecureFile {
            source: dekopon_core::FileHygieneError::InsecureMode { .. },
            ..
        })
    ));
    fs::remove_file(&path).unwrap();
    assert!(matches!(
        settings_sources(&path),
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
    assert_eq!(settings_sources(&path).unwrap().0[&path], bytes);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o666)).unwrap();
    assert!(matches!(
        read_as(0, true),
        Err(dekopon_core::FileHygieneError::InsecureMode { .. })
    ));
}

fn untrusted_file(problem: &crate::GatewaydError) -> &dekopon_core::FileHygieneError {
    let crate::GatewaydError::Config(ConfigError::InsecureFile { source, .. }) = problem else {
        panic!("refused for another reason: {problem:?}");
    };
    source
}

fn catalog_with_instructions_and_skill(root: &Path) -> PathBuf {
    mounted_skill(&root.join("skills"), "counting");
    write_source(root.join("instructions.txt"), "use current evidence");
    let text = catalog_text(true, Some("reasoning")).replace(
        "instructions: Answer briefly and never claim authority.",
        "instructionsFile: instructions.txt",
    );
    write_source(
        root.join("dekopon.yaml"),
        format!("{text}  skills:\n    - skills/counting\n"),
    );
    write_config(root, &document(root))
}

#[tokio::test]
async fn a_catalog_source_another_user_can_write_is_refused_by_name_at_start_and_on_reload() {
    use dekopon_core::FileHygieneError;
    let foreign = crate::current_uid().wrapping_add(1);
    for file in [
        "dekopon.yaml",
        "instructions.txt",
        "skills/counting/SKILL.md",
        "skills/counting/references/table.md",
    ] {
        for owned_by_another in [false, true] {
            let root = temporary();
            let path = catalog_with_instructions_and_skill(root.path());
            let service = config::InProcess::default();
            let (active, _) = crate::boot_candidate_with_service(&path, &service)
                .await
                .unwrap();
            let file = root.path().join(file);
            if owned_by_another {
                service.disk.owned_by(&file, foreign);
            } else {
                fs::set_permissions(&file, fs::Permissions::from_mode(0o664)).unwrap();
            }
            let Err(started) = crate::boot_candidate_with_service(&path, &service).await else {
                panic!("{} is refused at start", file.display());
            };
            let (reloaded, report) = crate::load_candidate_with_service(
                &path,
                None,
                config::LoadMode::Boot,
                None,
                Some((&active.config, &active.sources, &active.routes)),
                &service,
            )
            .await;
            assert!(reloaded.is_none(), "{} on a reload", file.display());
            let [reload] = report.problems.as_slice() else {
                panic!("one refusal: {report:?}");
            };
            for problem in [&started, reload] {
                let refusal = untrusted_file(problem);
                assert_eq!(refusal.path(), file);
                assert!(if owned_by_another {
                    matches!(refusal, FileHygieneError::WrongOwner { owner, .. } if *owner == foreign)
                } else {
                    matches!(refusal, FileHygieneError::InsecureMode { mode: 0o664, .. })
                });
            }
        }
    }
}

fn untrusted_folder(problem: &crate::GatewaydError) -> &Path {
    let crate::GatewaydError::Config(ConfigError::Fragments(
        dekopon_core::fragments::FragmentError::InsecureDirectory { path },
    )) = problem
    else {
        panic!("refused for another reason: {problem:?}");
    };
    path
}

#[tokio::test]
async fn a_catalog_or_skill_folder_another_user_can_write_is_refused_by_name() {
    let foreign = crate::current_uid().wrapping_add(1);
    for (folder, owned_by_another) in [
        ("catalog", false),
        ("catalog/skills/counting", false),
        ("catalog/skills/counting", true),
        ("catalog/skills/counting/references", false),
        ("catalog/skills/counting/references", true),
    ] {
        let root = temporary();
        let catalog = root.path().join("catalog");
        create_source_dir(&catalog);
        fs::rename(
            catalog_with_instructions_and_skill(&catalog),
            root.path().join("moved.json"),
        )
        .unwrap();
        let mut config = document(root.path());
        config["catalogPath"] = json!(catalog);
        let path = write_config(root.path(), &config);
        let service = config::InProcess::default();
        crate::boot_candidate_with_service(&path, &service)
            .await
            .unwrap();
        let folder = root.path().join(folder);
        if owned_by_another {
            service.disk.owned_by(&folder, foreign);
        } else {
            fs::set_permissions(&folder, fs::Permissions::from_mode(0o775)).unwrap();
        }
        let Err(refused) = crate::boot_candidate_with_service(&path, &service).await else {
            panic!("{} is refused", folder.display());
        };
        assert_eq!(untrusted_folder(&refused), folder);
    }
}

#[tokio::test]
async fn one_reload_reads_each_source_once_even_when_two_agents_share_it() {
    let root = temporary();
    let path = catalog_with_instructions_and_skill(root.path());
    let catalog = root.path().join("dekopon.yaml");
    let first = fs::read_to_string(&catalog).unwrap();
    let second = first.replace("name: reviewer", "name: second");
    fs::write(&catalog, format!("{first}---\n{second}")).unwrap();
    let service = config::InProcess::default();
    let mut expected = [
        "dekopon-gatewayd.json",
        "dekopon.yaml",
        "instructions.txt",
        "skills/counting/SKILL.md",
        "skills/counting/references/table.md",
    ]
    .map(|file| root.path().join(file));
    expected.sort();
    let (active, _) = crate::boot_candidate_with_service(&path, &service)
        .await
        .unwrap();
    let mut started = service.disk.take_reads();
    started.sort();
    assert_eq!(started, expected);
    let (reloaded, report) = crate::load_candidate_with_service(
        &path,
        None,
        config::LoadMode::Boot,
        None,
        Some((&active.config, &active.sources, &active.routes)),
        &service,
    )
    .await;
    assert!(reloaded.is_some(), "{report:?}");
    let mut reads = service.disk.take_reads();
    reads.sort();
    assert_eq!(reads, expected);
}

fn publish_version(mount: &Path, version: &str, files: &[(&str, &str)]) {
    for (name, text) in files {
        let file = mount.join(version).join(name);
        create_source_dir(file.parent().unwrap());
        write_source(file, text);
        let top = Path::new(name).components().next().unwrap();
        let link = mount.join(top);
        if fs::symlink_metadata(&link).is_err() {
            std::os::unix::fs::symlink(Path::new("..data").join(top), link).unwrap();
        }
    }
    let next = mount.join("..next");
    std::os::unix::fs::symlink(version, &next).unwrap();
    fs::rename(next, mount.join("..data")).unwrap();
}

fn agent_reading_instructions(name: &str, instructions: &str) -> String {
    catalog_text(true, Some("reasoning"))
        .replace("name: reviewer", &format!("name: {name}"))
        .replace(
            "instructions: Answer briefly and never claim authority.",
            &format!("instructionsFile: {instructions}"),
        )
}

async fn a_swap_before_reading_is_refused(
    path: &Path,
    catalog: Option<&Path>,
    mount: &Path,
    files: &[(&str, &str)],
    second: &Path,
) {
    publish_version(mount, "..first", files);
    let service = config::InProcess::default();
    service.disk.mounted_read_only(mount);
    let load = || {
        crate::load_candidate_with_service(
            path,
            catalog,
            config::LoadMode::Check,
            None,
            None,
            &service,
        )
    };
    let (steady, report) = load().await;
    assert!(steady.is_some(), "{}: {report:?}", second.display());

    let swapped = mount.to_path_buf();
    let next = files
        .iter()
        .map(|(name, text)| ((*name).to_owned(), format!("{text}\n")))
        .collect::<Vec<_>>();
    service.disk.before_reading(second, move || {
        let next = next
            .iter()
            .map(|(name, text)| (name.as_str(), text.as_str()))
            .collect::<Vec<_>>();
        publish_version(&swapped, "..second", &next);
        fs::remove_dir_all(swapped.join("..first")).unwrap();
    });
    let (mixed, report) = load().await;
    assert!(mixed.is_none(), "{}", second.display());
    assert!(
        matches!(
            report.problems.as_slice(),
            [crate::GatewaydError::Config(ConfigError::ChangedDuringLoad)]
        ),
        "{}: {report:?}",
        second.display()
    );
    let (settled, report) = load().await;
    assert!(settled.is_some(), "{}: {report:?}", second.display());
}

#[tokio::test]
async fn a_folder_swapped_between_two_reads_never_mixes_its_versions() {
    let root = temporary();
    let settings = check_fixture(root.path(), "reviewer", &[]);
    let fragments = ["chat.yaml", "host.yaml"]
        .map(|name| (name, fs::read_to_string(settings.join(name)).unwrap()));
    let mount = root.path().join("settings-mount");
    a_swap_before_reading_is_refused(
        &mount,
        None,
        &mount,
        &fragments
            .each_ref()
            .map(|(name, text)| (*name, text.as_str())),
        &mount.join("host.yaml"),
    )
    .await;

    let reviewer = agent_reading_instructions("reviewer", "instructions.txt");
    let other = agent_reading_instructions("second", "instructions.txt");
    let files = [
        ("a.yaml", reviewer.as_str()),
        ("b.yaml", other.as_str()),
        ("instructions.txt", "use current evidence"),
    ];
    let folder = root.path().join("folder");
    let file = root.path().join("file");
    for (mount, catalog, second) in [
        (&folder, folder.clone(), "b.yaml"),
        (&file, file.join("a.yaml"), "instructions.txt"),
    ] {
        a_swap_before_reading_is_refused(
            &settings,
            Some(&catalog),
            mount,
            &files,
            &mount.join(second),
        )
        .await;
    }
}

#[tokio::test]
async fn files_below_a_linked_folder_of_a_mount_come_from_one_version() {
    let root = temporary();
    let settings = check_fixture(root.path(), "reviewer", &[]);
    let agent = agent_reading_instructions("reviewer", "instructions.txt");
    for (mount, catalog, second) in [
        ("file", "config/agents/a.yaml", "instructions.txt"),
        ("folder", "config/agents", "a.yaml"),
    ] {
        let mount = root.path().join(mount);
        a_swap_before_reading_is_refused(
            &settings,
            Some(&mount.join(catalog)),
            &mount,
            &[
                ("config/agents/a.yaml", &agent),
                ("config/agents/instructions.txt", "use current evidence"),
            ],
            &mount.join("config/agents").join(second),
        )
        .await;
    }

    let skill = mounted_skill(&root.path().join("plain"), "counting");
    let mount = root.path().join("shared");
    let catalog = root.path().join("outside.yaml");
    let agent = agent_reading_instructions("reviewer", "shared/prompts/instructions.txt");
    write_source(
        &catalog,
        format!("{agent}  skills:\n    - shared/skills/counting\n"),
    );
    for second in [
        "skills/counting/references/table.md",
        "prompts/instructions.txt",
    ] {
        if mount.exists() {
            fs::remove_dir_all(&mount).unwrap();
        }
        a_swap_before_reading_is_refused(
            &settings,
            Some(&catalog),
            &mount,
            &[
                ("skills/counting/SKILL.md", skill.file()),
                ("skills/counting/references/table.md", "one two three\n"),
                ("prompts/instructions.txt", "use current evidence"),
            ],
            &mount.join(second),
        )
        .await;
    }
}

#[tokio::test]
async fn a_path_that_leaves_a_mounted_folder_through_its_parent_loads_the_file_it_names() {
    let root = temporary();
    let beside = root.path().join("prompts/instructions.txt");
    create_source_dir(beside.parent().unwrap());
    write_source(&beside, "use current evidence");
    mounted_skill(&root.path().join("skills"), "counting");
    let agent = |instructions: &str, skill: &str| {
        let agent = agent_reading_instructions("reviewer", instructions);
        format!("{agent}  skills:\n    - {skill}\n")
    };
    write_source(
        root.path().join("dekopon.yaml"),
        agent("prompts/instructions.txt", "skills/counting"),
    );
    let mount = root.path().join("mount.d");
    let mut settings = document(root.path());
    settings["catalogPath"] = json!("../dekopon.yaml");
    let from_the_mount = agent("../prompts/instructions.txt", "../skills/counting");
    publish_version(
        &mount,
        "..first",
        &[
            ("gateway.yaml", &settings.to_string()),
            ("dekopon.yaml", "not the catalog that was named"),
            ("agent.yaml", &from_the_mount),
        ],
    );
    let service = config::InProcess::default();
    service.disk.mounted_read_only(&mount);
    let path = mount.join("gateway.yaml");
    for (catalog, instructions) in [
        (None, beside),
        (
            Some(mount.join("agent.yaml")),
            mount.join("../prompts/instructions.txt"),
        ),
    ] {
        let load = async |active: Option<&crate::Candidate>| {
            let (loaded, report) = crate::load_candidate_with_service(
                &path,
                catalog.as_deref(),
                config::LoadMode::Boot,
                None,
                active.map(|active| (&active.config, &active.sources, &active.routes)),
                &service,
            )
            .await;
            loaded.unwrap_or_else(|| panic!("{catalog:?}: {report:?}"))
        };
        let started = load(None).await;
        let reloaded = load(Some(&started)).await;
        for loaded in [&started, &reloaded] {
            let bytes = loaded.sources.catalog.0.iter().find_map(|(path, bytes)| {
                let same =
                    fs::canonicalize(path).unwrap() == fs::canonicalize(&instructions).unwrap();
                same.then_some(bytes.as_slice())
            });
            assert_eq!(bytes, Some(b"use current evidence".as_slice()));
            assert_eq!(loaded.sources.catalog.0.len(), 4);
        }
    }
}

#[tokio::test]
async fn a_skill_mounted_as_a_folder_loads_its_version_and_a_new_file_in_the_next_is_a_change() {
    let root = temporary();
    let path = catalog_with_instructions_and_skill(root.path());
    let skill = root.path().join("skills/counting");
    let text = fs::read_to_string(skill.join("SKILL.md")).unwrap();
    fs::remove_dir_all(&skill).unwrap();
    publish_version(&skill, "..first", &[("SKILL.md", &text)]);
    let service = config::InProcess::default();
    let Err(refused) = crate::boot_candidate_with_service(&path, &service).await else {
        panic!("a writable mount is refused");
    };
    assert!(matches!(refused, crate::GatewaydError::Catalog(_)));

    service.disk.mounted_read_only(&skill);
    let (active, _) = crate::boot_candidate_with_service(&path, &service)
        .await
        .unwrap();
    let files = |sources: &config::GatewaySources| {
        let paths = sources.catalog.0.keys();
        paths
            .filter_map(|path| path.strip_prefix(&skill).ok().map(Path::to_path_buf))
            .collect::<Vec<_>>()
    };
    assert_eq!(files(&active.sources), [Path::new("SKILL.md")]);
    publish_version(
        &skill,
        "..second",
        &[("SKILL.md", &text), ("notes.md", "count again")],
    );
    let (next, _) = crate::boot_candidate_with_service(&path, &service)
        .await
        .unwrap();
    assert_eq!(
        files(&next.sources),
        [Path::new("SKILL.md"), Path::new("notes.md")]
    );
    assert_eq!(
        active.sources.changes(&next.sources).unwrap().swap,
        ["catalog"]
    );
}

fn read_projection(
    path: &Path,
    after_read: impl FnOnce() + Send + 'static,
) -> Result<Vec<u8>, ConfigError> {
    let service = config::InProcess::default();
    let root = path.parent().unwrap();
    service.disk.mounted_read_only(root);
    let version = fs::read_link(root.join("..data")).unwrap();
    service.disk.after_reading(
        &root.join(version).join(path.file_name().unwrap()),
        after_read,
    );
    let mut read = service.reader(crate::current_uid()).settings(path)?;
    Ok(read.0.remove(path).unwrap())
}

#[test]
fn a_projection_switch_during_read_is_a_changed_candidate() {
    let root = temporary();
    for generation in ["..old", "..new"] {
        let directory = root.path().join(generation);
        create_source_dir(&directory);
        write_source(directory.join("gateway.yaml"), b"valid bytes");
    }
    let data = root.path().join("..data");
    let path = root.path().join("gateway.yaml");
    std::os::unix::fs::symlink("..old", &data).unwrap();
    std::os::unix::fs::symlink("..data/gateway.yaml", &path).unwrap();
    let mount = root.path().to_path_buf();
    assert!(matches!(
        read_projection(&path, move || {
            let next = mount.join("..next");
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
        create_source_dir(&directory);
        write_source(directory.join("gateway.yaml"), contents);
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

#[tokio::test]
async fn a_writable_projection_is_refused_even_when_its_target_is_valid() {
    let root = temporary();
    let generation = root.path().join("..2026_10_15");
    create_source_dir(&generation);
    write_source(
        generation.join("gateway.yaml"),
        serde_json::to_vec(&document(root.path())).unwrap(),
    );
    std::os::unix::fs::symlink("..2026_10_15", root.path().join("..data")).expect("data link");
    std::os::unix::fs::symlink("..data/gateway.yaml", root.path().join("gateway.yaml"))
        .expect("key link");
    let error = config::load(root.path().join("gateway.yaml"), crate::current_uid())
        .await
        .expect_err("writable projection cannot be trusted");
    assert!(matches!(error, ConfigError::InsecureProjection { .. }));
}

#[test]
fn reordering_folders_leaves_the_serving_settings_unchanged() {
    let root = temporary();
    let path = root.path().join("routes.yaml");
    let snapshot = |first: &str, second: &str| {
        write_source(&path, format!("routes:\n  {first}\n  {second}\n"));
        config::GatewaySources {
            ca_bundles: Default::default(),
            config: settings_sources(&path).unwrap(),
            catalog: config::SourceSnapshot(Default::default()),
        }
    };
    let defaults = "/: {agent: reviewer}";
    let child = "/fauxlack/dev: {limits: {maxSteps: 3}}";
    let before = snapshot(defaults, child);
    let reordered = snapshot(child, defaults);
    assert_eq!(
        before.changes(&reordered).unwrap(),
        config::GatewayChanges::default()
    );
    let changed = snapshot("/fauxlack/dev: {limits: {maxSteps: 4}}", defaults);
    assert_eq!(before.changes(&changed).unwrap().swap, ["routes"]);
}
