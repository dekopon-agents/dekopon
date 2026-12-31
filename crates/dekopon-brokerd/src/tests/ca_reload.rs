use super::*;

#[test]
fn host_ca_bundles_require_a_nonempty_mapping_of_distinct_hosts_to_paths() {
    for value in [
        "null",
        "[]",
        "{}",
        "{api.example: 1}",
        "{api.example: null}",
        "{api.example: [/ca.pem]}",
        "{api.example: /a, api.example: /b}",
    ] {
        assert!(
            serde_yaml::from_str::<config::HttpConfig>(&format!("hostCABundles: {value}")).is_err(),
            "{value}"
        );
    }
}

#[tokio::test]
async fn rejected_ca_paths_are_identified_without_echoing_their_values() {
    use config::LoadMode;

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("broker.yaml");
    let ca = root.path().join("ca.pem");
    write_owner_only(&root.path().join("cli-probe.wasm"), b"fixture");
    write_owner_only(&ca, crate::test_tls::TestTls::new().ca_pem.as_bytes());
    let document = provider_config(current_uid(), json!(["cli-probe.wasm"]));
    let config = format!(
        "{}\nhttp:
  extraCABundles: [{ca}, relative-sentinel.pem]
  hostCABundles:
    other.example: https://files.example/ca?signature=url-sentinel
    api.example: {ca}
",
        serde_yaml::to_string(&document).unwrap(),
        ca = ca.display(),
    );
    write_owner_only(&path, config.as_bytes());
    for mode in [
        LoadMode::Check,
        LoadMode::Diff,
        LoadMode::Boot,
        LoadMode::Reload {
            locked_providers: None,
            provider_lock: None,
        },
    ] {
        let error = config::load_in(&path, current_uid(), mode)
            .await
            .unwrap_err();
        assert!(!format!("{error:?}").contains("sentinel"));
        let expected = "http.extraCABundles entry #2: use an absolute path; http.hostCABundles entry #1: use an absolute path";
        assert_eq!(error.to_string(), expected);
        assert_eq!(
            crate::reload_entries(&crate::BrokerdError::Config(error)),
            [format!("broker configuration is invalid: {expected}")]
        );
    }
}

#[tokio::test]
async fn ca_file_errors_name_ordinary_files_and_hide_url_like_paths() {
    use config::LoadMode;

    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).unwrap();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let path = directory.join("broker.yaml");
    let provider = root.path().join("cli-probe.wasm");
    write_owner_only(&provider, b"fixture");
    let mut document = provider_config(current_uid(), json!([provider]));
    let query = "/ca.pem?signature=MARK";
    let network = "//files.example/MARK.pem";
    let missing = root.path().join("missing.pem");
    document["http"] = json!({
        "extraCABundles": [query, network, missing],
        "hostCABundles": {"a.example": query, "b.example": network, "c.example": missing}
    });
    write_config(&path, &document);
    let cause = std::io::Error::from_raw_os_error(libc::ENOENT);
    let expected = |setting| {
        format!(
            "http.{setting} entry #1: {cause}; http.{setting} entry #2: {cause}; http.{setting} file {}: {cause}",
            missing.display()
        )
    };
    let host = expected("hostCABundles");
    let both = format!("{}; {host}", expected("extraCABundles"));
    let reload = LoadMode::Reload {
        locked_providers: None,
        provider_lock: None,
    };
    for source in [&path, &directory] {
        for (mode, expected) in [
            (LoadMode::Boot, &both),
            (reload, &both),
            (LoadMode::Check, &host),
            (LoadMode::Diff, &host),
        ] {
            let error = config::load_in(source, current_uid(), mode)
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), *expected);
            assert!(!format!("{error:?}").contains("MARK"));
            assert_eq!(
                crate::reload_entries(&crate::BrokerdError::Config(error)),
                [format!("broker configuration is invalid: {expected}")]
            );
        }
    }
}

#[tokio::test]
async fn ca_pem_errors_report_the_cause_without_the_line_or_label() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("broker.yaml");
    let ca = root.path().join("roots.pem");
    write_owner_only(&root.path().join("cli-probe.wasm"), b"fixture");
    let mut document = provider_config(current_uid(), json!(["cli-probe.wasm"]));
    document["http"] = json!({
        "extraCABundles": [ca],
        "hostCABundles": {"api.example": ca}
    });
    write_config(&path, &document);
    let certificate = crate::test_tls::TestTls::new().ca_pem;
    let marker = "M".repeat(64);
    for (block, cause) in [
        (
            format!("-----BEGIN PRIVATE KEY----- {marker} -----END PRIVATE KEY-----"),
            "missing PEM section end",
        ),
        (
            format!(r"-----BEGIN PRIVATE KEY-----\n{marker}\n-----END PRIVATE KEY-----\n"),
            "invalid PEM section start",
        ),
        (
            format!("-----BEGIN PRIVATE KEY-----\n{marker}!\n-----END PRIVATE KEY-----"),
            "invalid PEM base64",
        ),
    ] {
        write_owner_only(&ca, format!("{certificate}\n{block}").as_bytes());
        let mode = config::LoadMode::Reload {
            locked_providers: None,
            provider_lock: None,
        };
        let error = config::load_in(&path, current_uid(), mode)
            .await
            .unwrap_err();
        let expected = format!(
            "http.extraCABundles file {ca}: {cause}; http.hostCABundles file {ca}: {cause}",
            ca = ca.display(),
        );
        let debug = format!("{error:?}");
        assert!(!debug.contains(&marker) && !debug.contains("77, 77, 77, 77"));
        assert_eq!(error.to_string(), expected);
        let entries = crate::reload_entries(&crate::BrokerdError::Config(error));
        assert_eq!(
            dekopon_core::bounded_problems(entries.into_iter()),
            format!("broker configuration is invalid: {expected}")
        );
    }
}

#[tokio::test]
async fn host_ca_problems_are_named_together_at_check_and_boot() {
    use config::{CaFileError, CaProblem, ConfigError};

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("broker.yaml");
    let missing = root.path().join("missing.pem");
    let invalid = root.path().join("bad.pem");
    write_owner_only(&root.path().join("cli-probe.wasm"), b"fixture");
    write_owner_only(
        &invalid,
        b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
    );
    let mut document = provider_config(current_uid(), json!(["cli-probe.wasm"]));
    document["http"] = json!({"hostCABundles": {
        "*.example": "", "API.EXAMPLE": missing, "api.example:443": invalid
    }});
    write_config(&path, &document);
    for report in [
        crate::check(&path, None, None).await,
        candidate_or_refusal(&path, crate::Mode::Boot).await.1,
    ] {
        let [crate::BrokerdError::Config(ConfigError::InvalidHttpsConfiguration { problems })] =
            report.problems.as_slice()
        else {
            panic!("{report:?}");
        };
        assert!(
            matches!(problems.as_slice(), [
            CaProblem::Authority { .. },
            CaProblem::Entry { setting: "hostCABundles", entry: 1, source: CaFileError::Relative },
            CaProblem::File { path: first, source: CaFileError::Read(error), .. },
            CaProblem::Duplicate { authority },
            CaProblem::File { path: second, source: CaFileError::Certificate(_), .. },
        ] if first == &missing && error.kind() == std::io::ErrorKind::NotFound
            && authority == "api.example:443" && second == &invalid),
            "{problems:?}"
        );
    }
}

#[tokio::test]
async fn ca_bundles_refuse_malformed_der_at_boot_and_reload() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("configuration fixture");
    let path = directory.path().join("broker.yaml");
    let ca = directory.path().join("roots.pem");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .unwrap();
    let mut document = provider_config(uid, json!(["cli-probe.wasm"]));
    document["http"] = json!({"extraCABundles": [ca]});
    write_config(&path, &document);
    let malformed = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
    let valid = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])
        .unwrap()
        .cert
        .pem();
    for pem in [malformed.to_owned(), format!("{valid}{malformed}")] {
        fs::write(&ca, pem).unwrap();
        assert!(
            config::load_in(&path, uid, config::LoadMode::Check)
                .await
                .is_ok()
        );
        for mode in [
            config::LoadMode::Boot,
            config::LoadMode::Reload {
                locked_providers: None,
                provider_lock: None,
            },
        ] {
            assert!(matches!(
                config::load_in(&path, uid, mode).await,
                Err(config::ConfigError::InvalidHttpsConfiguration { .. })
            ));
        }
    }
}

#[tokio::test]
async fn changed_ca_bytes_require_restart_even_with_the_same_http_path() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("broker.yaml");
    let ca = root.path().join("root.pem");
    write_owner_only(&root.path().join("cli-probe.wasm"), b"fixture");
    let mut document = provider_config(current_uid(), json!(["cli-probe.wasm"]));
    for http in [
        json!({"extraCABundles": [ca]}),
        json!({"hostCABundles": {"api.example": ca}}),
    ] {
        document["http"] = http;
        write_config(&path, &document);
        let load = async || {
            write_owner_only(&ca, crate::test_tls::TestTls::new().ca_pem.as_bytes());
            config::load(&path, current_uid()).await.unwrap()
        };
        let active = load().await;
        let next = load().await;
        assert_eq!(active.snapshot.restart_required(&next.snapshot), ["http"]);
    }
}
