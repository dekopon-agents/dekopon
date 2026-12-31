use super::*;

#[tokio::test]
async fn config_decode_errors_never_expose_document_bytes() {
    let sentinel = "Bearer-config-redaction-sentinel-7b4e926a";
    let root = tempfile::tempdir().expect("create configuration fixture");
    let path = root.path().join("broker.yaml");
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).expect("create fragment directory");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))
        .expect("secure fragment directory");
    for document in [sentinel.to_owned(), format!("{sentinel}: true\n")] {
        write_owner_only(&path, document.as_bytes());
        write_owner_only(&directory.join("broker.yaml"), document.as_bytes());
        for input in [&path, &directory] {
            let error = config::load(input, current_uid())
                .await
                .expect_err("secret-bearing document refuses startup");
            match (&error, input == &directory, document == sentinel) {
                (
                    config::ConfigError::Decode {
                        line: Some(1),
                        column: Some(1),
                        ..
                    },
                    false,
                    _,
                )
                | (
                    config::ConfigError::Decode {
                        line: Some(1),
                        column: Some(1),
                        ..
                    },
                    true,
                    true,
                )
                | (
                    config::ConfigError::Decode {
                        line: None,
                        column: None,
                        ..
                    },
                    true,
                    false,
                ) => {}
                _ => panic!("unexpected decode refusal: {error:?}"),
            }
            for rendered in [
                error.to_string(),
                format!("{error:?}"),
                dekopon_core::error_chain(&error),
            ] {
                assert!(!rendered.contains(sentinel), "{rendered}");
            }
            assert!(std::error::Error::source(&error).is_none());
        }
    }
}

#[tokio::test]
async fn configuration_rejects_symlinks_and_hard_links() {
    use std::os::unix::fs::symlink;

    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration security fixture");
    let target = directory.path().join("target.yaml");
    let link = directory.path().join("link.yaml");
    let hard_link = directory.path().join("hard-link.yaml");
    fs::write(&target, b"{}").expect("write target fixture");
    fs::set_permissions(&target, fs::Permissions::from_mode(0o600)).expect("secure target fixture");
    symlink(&target, &link).expect("create symlink fixture");
    assert!(config::load(&link, uid).await.is_err());
    fs::hard_link(&target, &hard_link).expect("create hard-link fixture");
    assert!(config::load(&target, uid).await.is_err());
}

#[tokio::test]
async fn a_configuration_directory_merges_fragments_and_refuses_every_collision() {
    use std::os::unix::fs::PermissionsExt as _;

    let uid = current_uid();
    let root = tempfile::tempdir().expect("create configuration fixture");
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).expect("create broker.d");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).expect("restrict broker.d");
    fs::write(root.path().join("cli-probe.wasm"), b"component fixture")
        .expect("write provider path fixture");

    let mut host = attested_document(uid);
    let object = host.as_object_mut().expect("config object");
    let principals = object.remove("principals").expect("principals");
    let capabilities = object.remove("capabilities").expect("capabilities");
    object.remove("policiesPath");
    for (key, value) in object.iter_mut() {
        if key == "providers" {
            *value = json!(["../cli-probe.wasm"]);
        }
    }
    write_config(&directory.join("host.yaml"), &host);
    write_config(
        &directory.join(".people.yaml"),
        &json!({"apiVersion": config::CONFIG_API_VERSION, "principals": principals}),
    );
    write_config(
        &directory.join("probe.yaml"),
        &json!({"apiVersion": config::CONFIG_API_VERSION, "capabilities": capabilities}),
    );
    write_owner_only(&directory.join(".probe.cedar"), POLICIES.as_bytes());

    let resolved = config::load(&directory, uid)
        .await
        .expect("disjoint fragments resolve");
    assert_eq!(resolved.principals.len(), 1);
    assert_eq!(resolved.capabilities.len(), 1);
    assert!(resolved.policies.contains("chat-agent-upper"));

    write_config(
        &directory.join("twice.yaml"),
        &json!({
            "apiVersion": config::CONFIG_API_VERSION,
            "socketPath": "/elsewhere.sock",
            "principals": {"cpetersen": {"subjects": ["drn:slack:user:t0123abc:uother"]}}
        }),
    );
    let Err(config::ConfigError::Fragments(dekopon_core::fragments::FragmentError::Conflicts {
        conflicts,
    })) = config::load(&directory, uid).await
    else {
        panic!("colliding fragments must refuse startup");
    };
    let keys = conflicts
        .iter()
        .map(|conflict| conflict.key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(keys, ["principals.cpetersen", "socketPath"]);
}

#[tokio::test]
async fn a_configuration_directory_refuses_unrecognised_entries_at_boot_and_check() {
    use std::os::unix::fs::PermissionsExt as _;

    let uid = current_uid();
    let root = tempfile::tempdir().expect("create configuration fixture");
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).expect("create broker.d");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).expect("restrict broker.d");
    write_config(&directory.join("host.yaml"), &attested_document(uid));
    write_owner_only(&directory.join("typo.yml"), b"socketPath: /x.sock\n");
    write_owner_only(&directory.join("policies.cedr"), POLICIES.as_bytes());

    for mode in [config::LoadMode::Boot, config::LoadMode::Check] {
        let Err(config::ConfigError::Fragments(
            dekopon_core::fragments::FragmentError::Unrecognised { entries, .. },
        )) = config::load_in(&directory, uid, mode).await
        else {
            panic!("unrecognised entries must refuse {mode:?}");
        };
        let names = entries
            .iter()
            .map(|entry| entry.file_name().and_then(|name| name.to_str()))
            .collect::<Vec<_>>();
        assert_eq!(names, [Some("policies.cedr"), Some("typo.yml")]);
    }
}

#[tokio::test]
async fn broker_refuses_a_projection_on_a_writable_mount() {
    use crate::{BrokerdError, Mode};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("broker.yaml");
    let generation = root.path().join("..2026");
    fs::create_dir(&generation).unwrap();
    write_config(
        &generation.join("broker.yaml"),
        &attested_document(current_uid()),
    );
    std::os::unix::fs::symlink("..2026", root.path().join("..data")).unwrap();
    std::os::unix::fs::symlink("..data/broker.yaml", &path).unwrap();
    for report in [
        crate::check(&path, None, None).await,
        candidate_or_refusal(&path, Mode::Boot).await.1,
    ] {
        assert!(
            report.problems.iter().any(|problem| matches!(
                problem,
                BrokerdError::Config(config::ConfigError::Projection(
                    dekopon_core::projection::ProjectionError::Untrusted { path: refused }
                )) if refused == &path
            )),
            "{report:?}"
        );
    }
}
