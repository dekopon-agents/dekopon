use super::*;

#[tokio::test]
async fn provider_set_and_lock_decode_errors_never_expose_document_bytes() {
    use crate::provider_manager::{ProviderManagerError, load_lock, probe_provider_set};

    let sentinel = "Bearer-provider-config-redaction-sentinel-6c7f";
    let directory = tempfile::tempdir().expect("create provider configuration fixture");
    let path = directory.path().join("providers.yaml");
    for document in [sentinel.to_owned(), format!("{sentinel}: true\n")] {
        write_owner_only(&path, document.as_bytes());
        let errors = [
            load_lock(&path, current_uid()).await.unwrap_err(),
            probe_provider_set(&path, std::num::NonZeroUsize::MIN, None)
                .await
                .unwrap_err(),
        ];
        for error in errors {
            assert!(matches!(
                &error,
                ProviderManagerError::Configuration {
                    detail: Some(_),
                    source: None,
                    ..
                }
            ));
            for rendered in [
                error.to_string(),
                format!("{error:?}"),
                dekopon_core::error_chain(&error),
            ] {
                assert!(!rendered.contains(sentinel), "{rendered}");
            }
        }
    }
}

#[tokio::test]
async fn managed_provider_configuration_is_strict_and_network_free() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create managed-provider fixture");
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
    let digest = Sha256::digest(&component)
        .iter()
        .fold(String::new(), |mut text, byte| {
            use std::fmt::Write as _;
            write!(&mut text, "{byte:02x}").expect("writing to a String cannot fail");
            text
        });
    let store = directory.path().join("store");
    let blobs = store.join("blobs");
    let sha = blobs.join("sha256");
    for directory in [&store, &blobs, &sha] {
        fs::create_dir(directory).expect("create store directory");
        fs::set_permissions(directory, fs::Permissions::from_mode(0o700))
            .expect("private store directory");
    }
    let blob = sha.join(format!("{digest}.wasm"));
    write_owner_only(&blob, &component);
    let lock = format!(
        "apiVersion: dekopon.dev/provider-lock/v1alpha1\nproviders:\n  - source: ghcr.io/example/cli-probe:1.0.0\n    resolvedVersion: 1.0.0\n    manifestDigest: sha256:{}\n    componentDigest: sha256:{digest}\n    componentBytes: {}\n    providerId: cli-probe\n",
        "1".repeat(64),
        component.len()
    );
    write_owner_only(
        &directory.path().join("providers.lock.yaml"),
        lock.as_bytes(),
    );

    let mut document = attested_document(uid);
    document
        .as_object_mut()
        .expect("config object")
        .remove("providers");
    document["providerSet"] = json!({
        "lockPath": "providers.lock.yaml",
        "storePath": "store"
    });
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("managed provider lock resolves locally");
    assert_eq!(
        resolved.providers,
        vec![fs::canonicalize(&blob).expect("canonical blob")]
    );
    assert_eq!(resolved.locked_providers.as_ref().map(Vec::len), Some(1));
    assert_eq!(
        resolved.host_options.cwasm_dir,
        Some(store.canonicalize().expect("canonical store").join("cwasm"))
    );

    let mut runnable = document.clone();
    runnable["identities"] = json!([document["identities"][0].clone()]);
    write_config(&path, &runnable);
    dekopon_broker_host::BrokerProviderRegistry::load_locked_with_options(
        resolved.locked_providers.clone().expect("locked sources"),
        dekopon_broker_host::BrokerHostLimits::default(),
        None,
        &dekopon_broker_host::BrokerHostOptions {
            cwasm_dir: resolved.host_options.cwasm_dir.clone(),
            compiled_cache_mode: dekopon_broker_host::CompiledCacheMode::Publisher,
            ..Default::default()
        },
    )
    .await
    .expect("publisher fills managed cache before boot");
    crate::run(&path, async {}, crate::ShutdownDeadline::default())
        .await
        .expect("daemon reads compiled artifacts before binding");
    crate::run(&path, async {}, crate::ShutdownDeadline::default())
        .await
        .expect("warm daemon loads mapped artifacts");

    runnable["compileOnLoad"] = json!(true);
    write_config(&path, &runnable);
    let bypass = config::load(&path, uid)
        .await
        .expect("explicit bypass config");
    assert_eq!(bypass.host_options.cwasm_dir, None);

    let mut retired = document.clone();
    retired["compileCachePath"] = json!("old-cache");
    write_config(&path, &retired);
    let error = config::load(&path, uid)
        .await
        .expect_err("retired cache setting is not ignored");
    assert!(
        matches!(
            error,
            config::ConfigError::Decode {
                line: Some(1),
                column: Some(_),
                ..
            }
        ),
        "{error:?}"
    );

    let mut mixed = document.clone();
    mixed["providers"] = json!(["cli-probe.wasm"]);
    write_config(&path, &mixed);
    let error = config::load(&path, uid)
        .await
        .expect_err("legacy and managed provider sources are mutually exclusive");
    assert!(matches!(error, config::ConfigError::MixedProviderSources));

    write_config(&path, &document);
    let second = directory.path().join("blob-hard-link.wasm");
    fs::hard_link(&blob, &second).expect("hard-link blob");
    let error = config::load(&path, uid)
        .await
        .expect_err("a locked blob with another link is not trusted startup input");
    assert!(matches!(error, config::ConfigError::ProviderLock { .. }));
}

#[tokio::test]
async fn a_provider_directory_expands_in_filename_order() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let providers = directory.path().join("providers");
    fs::create_dir(&providers).expect("create provider directory");
    fs::set_permissions(&providers, fs::Permissions::from_mode(0o755))
        .expect("secure provider directory");

    for name in ["middle.wasm", "alpha.wasm", "zulu.wasm"] {
        fs::write(providers.join(name), b"component fixture").expect("write component fixture");
    }
    fs::write(providers.join("notes.txt"), b"not a component").expect("write decoy");
    fs::create_dir(providers.join("nested.wasm")).expect("create decoy directory");

    write_config(&path, &provider_config(uid, json!(["providers"])));
    let resolved = config::load(&path, uid)
        .await
        .expect("directory config loads");
    let canonical = fs::canonicalize(&providers).expect("canonical provider directory");
    assert_eq!(
        resolved.providers,
        [
            canonical.join("alpha.wasm"),
            canonical.join("middle.wasm"),
            canonical.join("zulu.wasm"),
        ]
    );
}

#[tokio::test]
async fn provider_directories_refuse_empty_writable_and_duplicate_entries() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let providers = directory.path().join("providers");
    fs::create_dir(&providers).expect("create provider directory");
    fs::set_permissions(&providers, fs::Permissions::from_mode(0o755))
        .expect("secure provider directory");
    write_config(&path, &provider_config(uid, json!(["providers"])));

    let error = config::load(&path, uid)
        .await
        .expect_err("an empty provider directory refuses to load");
    assert!(
        matches!(error, config::ConfigError::EmptyProviderDirectory { .. }),
        "{error:?}"
    );

    fs::write(providers.join("cli-probe.wasm"), b"component fixture")
        .expect("write component fixture");
    fs::set_permissions(&providers, fs::Permissions::from_mode(0o775))
        .expect("loosen provider directory");
    let error = config::load(&path, uid)
        .await
        .expect_err("a group-writable provider directory refuses to load");
    assert!(
        matches!(error, config::ConfigError::InsecureProviderDirectory { .. }),
        "{error:?}"
    );
    fs::set_permissions(&providers, fs::Permissions::from_mode(0o755))
        .expect("secure provider directory");
    config::load(&path, uid)
        .await
        .expect("a private provider directory loads");
    fs::write(directory.path().join("solo.wasm"), b"component fixture").expect("write solo");

    write_config(
        &path,
        &provider_config(uid, json!(["solo.wasm", "providers"])),
    );
    let resolved = config::load(&path, uid).await.expect("mixed config loads");
    assert_eq!(resolved.providers.len(), 2);

    write_config(
        &path,
        &provider_config(uid, json!(["providers/cli-probe.wasm", "providers"])),
    );
    let error = config::load(&path, uid)
        .await
        .expect_err("one component reached two ways is a duplicate");
    assert!(
        matches!(error, config::ConfigError::DuplicateProviderPath { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_directory_expanding_past_the_provider_ceiling_refuses_to_load() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let providers = directory.path().join("providers");
    fs::create_dir(&providers).expect("create provider directory");
    fs::set_permissions(&providers, fs::Permissions::from_mode(0o755))
        .expect("secure provider directory");
    for index in 0..=config::HARD_MAX_PROVIDERS {
        fs::write(
            providers.join(format!("component-{index:03}.wasm")),
            b"component fixture",
        )
        .expect("write component fixture");
    }

    write_config(&path, &provider_config(uid, json!(["providers"])));
    let error = config::load(&path, uid)
        .await
        .expect_err("expanding past the ceiling refuses to load");
    assert!(
        matches!(error, config::ConfigError::TooManyProviders { .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn provider_set_check_prunes_stale_cache_entries_and_keeps_the_current_object() {
    let root = tempfile::tempdir().expect("create configuration fixture");
    let store = root.path().join("check-store");
    let blobs = store.join("store/blobs/sha256");
    for directory in [
        store.clone(),
        store.join("store"),
        store.join("store/blobs"),
        blobs.clone(),
    ] {
        fs::create_dir(&directory).expect("create store directory");
        fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
            .expect("private store directory");
    }
    let component = fs::read(example_path("examples/providers/http-probe-provider.wasm"))
        .expect("checked http-probe component");
    let digest = Sha256::digest(&component)
        .iter()
        .fold(String::new(), |mut text, byte| {
            use std::fmt::Write as _;
            write!(&mut text, "{byte:02x}").expect("writing to a String cannot fail");
            text
        });
    write_owner_only(&blobs.join(format!("{digest}.wasm")), &component);
    let manifest = format!("sha256:{}", "1".repeat(64));
    let source = format!("ghcr.io/example/http-probe@{manifest}");
    write_owner_only(
        &store.join("providers.lock.yaml"),
        format!(
            "apiVersion: dekopon.dev/provider-lock/v1alpha1\nproviders:\n  - source: {source}\n    manifestDigest: {manifest}\n    componentDigest: sha256:{digest}\n    componentBytes: {}\n    providerId: http-probe\n",
            component.len()
        ).as_bytes(),
    );
    let provider_set = root.path().join("providers.yaml");
    write_owner_only(
        &provider_set,
        format!(
            "apiVersion: dekopon.dev/provider-set/v1alpha1\nproviders:\n  - source: {source}\n"
        )
        .as_bytes(),
    );
    let mut document = attested_document(current_uid());
    document
        .as_object_mut()
        .expect("config object")
        .remove("providers");
    document["providerSet"] = json!({"lockPath": "providers.lock.yaml", "storePath": "store"});
    document["capabilities"] = json!({"http-probe": {
        "constraints": {"timeoutMs": 30000},
        "capabilities": {"http-probe.fetch": {}}
    }});
    let config = root.path().join("broker.yaml");
    write_config(&config, &document);
    write_owner_only(
        &root.path().join("policies.cedar"),
        WORKFLOW_POLICIES.as_bytes(),
    );
    let assert_missing_http = |report: &crate::CheckReport| {
        assert!(
            matches!(report.problems.as_slice(),
                [crate::BrokerdError::Capabilities { problems }] if matches!(problems.as_slice(),
                    [crate::capabilities::CapabilityProblem::MissingHttp { capability }]
                        if capability.as_str() == "http-probe.fetch"
                )
            ),
            "{report:?}"
        );
    };
    let check = || {
        crate::check(
            &config,
            Some(crate::CheckProviders {
                provider_set: provider_set.clone(),
                store: store.clone(),
                download_concurrency: crate::DEFAULT_DOWNLOAD_CONCURRENCY,
                verification: crate::ProviderVerification::Strict,
            }),
            None,
        )
    };
    let report = check().await;
    assert_missing_http(&report);
    #[cfg(target_os = "linux")]
    assert!(report.peak_rss_bytes.expect("process peak RSS") > 0);
    let timings = report.timings.expect("check timings");
    let validate = timings.validate_load.expect("validate load timing");
    assert_eq!(
        (validate.compiled_cache_hits, validate.compiled_cache_misses),
        (Some(0), Some(1))
    );
    let prepare = timings.prepare_load.expect("prepare load timing");
    assert_eq!(
        (prepare.compiled_cache_hits, prepare.compiled_cache_misses),
        (Some(1), Some(0))
    );
    let cache = store.join("store/cwasm/v1");
    let objects = cache.join("sha256");
    let current_object = fs::read_dir(&objects)
        .expect("compiled objects")
        .next()
        .expect("current object")
        .expect("object entry")
        .path();
    let old_generation = cache.join("old-engine");
    fs::create_dir(&old_generation).expect("old generation");
    write_owner_only(&old_generation.join("stale.json"), b"stale");
    let unreferenced = objects.join("unreferenced.cwasm");
    write_owner_only(&unreferenced, b"unreferenced");
    let report = check().await;
    assert_missing_http(&report);
    let validate = report
        .timings
        .expect("check timings")
        .validate_load
        .expect("validate load timing");
    assert_eq!(
        (validate.compiled_cache_hits, validate.compiled_cache_misses),
        (Some(1), Some(0))
    );
    assert!(!old_generation.exists());
    assert!(!unreferenced.exists());
    assert!(current_object.is_file());

    document["capabilities"]["http-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["example.test"], "allowedMethods": ["GET"],
        "maxRequests": 1, "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&config, &document);
    let report = check().await;
    assert!(report.problems.is_empty(), "{report:?}");
}

#[tokio::test]
async fn strict_check_rejects_corrupt_wasm() {
    let fixture = WorkflowFixture::new();
    write_owner_only(
        &fixture._root.path().join("cli-probe.wasm"),
        b"corrupt wasm",
    );

    let report = crate::check(&fixture.config, None, None).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [crate::BrokerdError::Host(
                dekopon_broker_host::BrokerHostError::Compile { .. }
            )]
        ),
        "{report:?}"
    );
}

#[tokio::test]
async fn strict_check_rejects_conflicting_provider_routes() {
    let fixture = WorkflowFixture::new();
    let component = fs::read(fixture._root.path().join("cli-probe.wasm")).unwrap();
    write_owner_only(&fixture._root.path().join("http-probe.wasm"), &component);

    let report = crate::check(&fixture.config, None, None).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [crate::BrokerdError::Host(
                dekopon_broker_host::BrokerHostError::ConflictingProviders { report }
            )] if report.capabilities.iter().any(|capability| capability.as_str() == "cli-probe.upper")
        ),
        "{report:?}"
    );
}
