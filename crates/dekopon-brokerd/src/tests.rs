use std::{fs, os::unix::fs::PermissionsExt as _, path::Path};

use dekopon_core::ProviderId;
use serde_json::json;
use sha2::{Digest as _, Sha256};

use super::{config, current_uid, socket};

pub(crate) fn digest_outcome(
    reply: dekopon_broker_protocol::Generation,
) -> (String, dekopon_broker_protocol::GenerationOutcome) {
    (reply.digest, reply.outcome)
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Reload {
    Applied,
    Unchanged,
    Refused,
}

pub(crate) async fn reloaded(owner: &super::Coordination) -> (String, Reload) {
    let before = owner.active();
    owner.reload().await;
    let after = owner.active();
    let outcome = if !std::sync::Arc::ptr_eq(&before, &after) {
        Reload::Applied
    } else if owner.state.lock().reported.is_some() {
        Reload::Refused
    } else {
        Reload::Unchanged
    };
    (after.digest.clone(), outcome)
}

async fn polled_past(client: &dekopon_broker_protocol::BrokerClient, old: &str) -> String {
    let bound = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let (digest, outcome) = digest_outcome(client.observe_generation().await.unwrap());
        assert_eq!(outcome, dekopon_broker_protocol::GenerationOutcome::Active);
        if digest != old {
            return digest;
        }
        assert!(
            std::time::Instant::now() < bound,
            "the broker never applied its own edit"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

pub(super) const POLICIES: &str = r#"
@id("chat-agent-session")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"agent.prompt",
       resource == Dekopon::Agent::"chat-agent")
when { context.via == "gateway" };

@id("chat-agent-upper")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"cli-probe.upper",
       resource == Dekopon::Provider::"cli-probe")
when { context.via == "gateway"
    && context.agent == "chat-agent" };
"#;

fn probe_capabilities() -> serde_json::Value {
    json!({
        "cli-probe": {
            "constraints": {"timeoutMs": 30_000},
            "capabilities": {"cli-probe.upper": {}}
        }
    })
}

pub(super) fn write_owner_only(path: &Path, contents: &[u8]) {
    // A serving broker polls while a test edits, so a file appears whole or not at all.
    let name = path
        .file_name()
        .expect("fixture file name")
        .to_string_lossy();
    let staged = path.with_file_name(format!(".{name}.staged"));
    fs::write(&staged, contents).expect("write fixture");
    fs::set_permissions(&staged, fs::Permissions::from_mode(0o600)).expect("secure fixture");
    fs::rename(staged, path).expect("publish fixture");
}

pub(crate) async fn candidate_or_refusal(
    config_path: &Path,
    mode: super::Mode<'_>,
) -> (Option<super::Candidate>, super::CheckReport) {
    let (loaded, report) = super::load_candidate(config_path, mode).await;
    let candidate = match loaded {
        Some(super::Loaded::Candidate(candidate)) => Some(*candidate),
        Some(super::Loaded::Unchanged(_) | super::Loaded::Diff(_)) => {
            panic!("this load expects a candidate or a refusal")
        }
        None => None,
    };
    (candidate, report)
}

pub(super) fn write_config(path: &Path, document: &serde_json::Value) {
    dekopon_broker_host::enable_test_component_memoization();
    write_owner_only(
        path,
        &serde_json::to_vec(document).expect("config serializes"),
    );
}

fn attested_document(uid: u32) -> serde_json::Value {
    json!({
        "apiVersion": config::CONFIG_API_VERSION,
        "socketPath": "broker.sock",
        "policiesPath": "policies.cedar",
        "providers": ["cli-probe.wasm"],
        "identities": [
            {
                "uid": uid,
                "principal": "caller",
                "actor": {"type": "agent", "agent": "brokerd-test"}
            },
            {
                "uid": uid + 1,
                "principal": "gateway",
                "actor": {"type": "service", "principal": "gateway"},
                "attestor": {"namespaces": ["drn:slack:*:t0123abc:*"]}
            },
            {
                "uid": uid + 2,
                "principal": "console",
                "actor": {"type": "service", "principal": "console"}
            }
        ],
        "principals": {
            "cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}
        },
        "capabilities": probe_capabilities()
    })
}

#[tokio::test]
async fn policy_and_constraint_configuration_is_resolved_and_owner_only() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let policies = directory.path().join("policies.cedar");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(&policies, POLICIES.as_bytes());

    let document = attested_document(uid);
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("a complete attested path resolves");
    assert_eq!(resolved.principals.len(), 1);
    assert_eq!(
        resolved.principals[&"cpetersen".parse().expect("principal")].subjects[0].canonical(),
        "drn:slack:user:t0123abc:u9xyz"
    );
    assert!(
        resolved.identities[1].attestor.is_some(),
        "the gateway keeps its owner-configured grant"
    );
    assert_eq!(
        resolved.policies_path.as_deref(),
        Some(
            fs::canonicalize(&policies)
                .expect("canonical policy fixture")
                .as_path()
        )
    );
    assert!(resolved.policies.contains("agent.prompt"));
    assert_eq!(
        resolved.capabilities[&"cli-probe".parse::<ProviderId>().expect("provider")]
            .capabilities
            .keys()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        ["cli-probe.upper"]
    );

    let mut orphaned = document.clone();
    orphaned
        .as_object_mut()
        .expect("config object")
        .remove("policiesPath");
    write_config(&path, &orphaned);
    let error = config::load(&path, uid)
        .await
        .expect_err("constraint sets without a policy file are a configuration mistake");
    assert!(matches!(error, config::ConfigError::MissingPoliciesPath));

    write_config(&path, &document);
    fs::set_permissions(&policies, fs::Permissions::from_mode(0o666))
        .expect("loosen policy fixture");
    let error = config::load(&path, uid)
        .await
        .expect_err("a group/world-writable policy file must fail closed");
    assert!(matches!(error, config::ConfigError::InsecureFile { .. }));
    fs::set_permissions(&policies, fs::Permissions::from_mode(0o600))
        .expect("restore policy fixture");

    let hard_link = directory.path().join("policies-hard-link.cedar");
    fs::hard_link(&policies, &hard_link).expect("create policy hard-link fixture");
    let error = config::load(&path, uid)
        .await
        .expect_err("a multiply linked policy file must fail closed");
    assert!(matches!(error, config::ConfigError::InsecureFile { .. }));
    fs::remove_file(&hard_link).expect("remove policy hard-link fixture");
    config::load(&path, uid)
        .await
        .expect("the restored policy file loads");

    let mut document = provider_config(uid, json!(["cli-probe.wasm"]));
    document["policiesPath"] = json!("policies.cedar");
    document["capabilities"] = probe_capabilities();
    write_config(&path, &document);
    let resolved = config::load(&path, uid).await.expect("strict config loads");
    let canonical_directory =
        fs::canonicalize(directory.path()).expect("canonical fixture directory");
    assert_eq!(
        resolved.socket_path,
        canonical_directory.join("broker.sock")
    );
    assert_eq!(
        resolved.providers,
        [canonical_directory.join("cli-probe.wasm")]
    );

    let mut conflicting = document.clone();
    conflicting["policiesPath"] = json!("broker.yaml");
    write_config(&path, &conflicting);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::ConflictingPaths)
    ));

    let mut invalid = document;
    invalid["principal"] = json!("payload-forgery");
    fs::write(
        &path,
        serde_json::to_vec(&invalid).expect("invalid fixture serializes"),
    )
    .expect("replace config fixture");
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::Decode {
            line: Some(1),
            column: Some(_),
            ..
        })
    ));
}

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
async fn provider_set_and_lock_decode_errors_never_expose_document_bytes() {
    use super::provider_manager::{ProviderManagerError, load_lock, probe_provider_set};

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
    super::run(&path, async {}, super::ShutdownDeadline::default())
        .await
        .expect("daemon reads compiled artifacts before binding");
    super::run(&path, async {}, super::ShutdownDeadline::default())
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
async fn every_peer_uid_a_private_socket_parent_excludes_is_named_at_startup() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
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
    write_owner_only(&directory.path().join("cli-probe.wasm"), &component);
    let socket_parent = directory.path().join("run");
    fs::create_dir(&socket_parent).expect("create socket parent");
    fs::set_permissions(&socket_parent, fs::Permissions::from_mode(0o700))
        .expect("private socket parent");

    let mut document = attested_document(uid);
    document["socketPath"] = json!("run/broker.sock");
    write_config(&path, &document);
    let error = super::run(&path, async {}, super::ShutdownDeadline::default())
        .await
        .expect_err("an owner-only socket cannot admit the gateway or the console peer");
    let super::BrokerdError::UnreachablePeerUids { configured, server } = &error else {
        panic!("the refusal must name the peers it is about: {error}");
    };
    assert_eq!(*configured, vec![uid + 1, uid + 2]);
    assert_eq!(*server, uid);
    let message = error.to_string();
    for named in [uid + 1, uid + 2, uid] {
        assert!(
            message.contains(&named.to_string()),
            "UID {named} is missing from the refusal: {message}"
        );
    }

    fs::set_permissions(&socket_parent, fs::Permissions::from_mode(0o710))
        .expect("IPC socket parent");
    super::run(&path, async {}, super::ShutdownDeadline::default())
        .await
        .expect("a group-traversable socket parent admits every configured peer");
}

#[tokio::test]
async fn mixed_subject_kinds_report_every_offending_principal() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    let document = attested_document(uid);

    let mut mixed = document;
    mixed["principals"] = json!({
        "cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz", "drn:slack:channel:t0123abc:c0123abc"]},
        "someone-else": {"subjects": ["drn:discord:user::123", "drn:discord:channel:456:789"]}
    });
    write_config(&path, &mixed);
    let error = config::load(&path, uid)
        .await
        .expect_err("mixed kinds refused");
    let config::ConfigError::MixedSubjectKinds { principals } = error else {
        panic!("expected mixed subject kinds, got {error:?}");
    };
    assert_eq!(
        principals.iter().map(|id| id.as_str()).collect::<Vec<_>>(),
        ["cpetersen", "someone-else"]
    );
}

#[tokio::test]
async fn attestor_grants_and_subject_mappings_are_strictly_validated() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    let document = attested_document(uid);

    let mut duplicated = document.clone();
    duplicated["principals"] = json!({
        "cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz", "drn:discord:user::1"]},
        "someone-else": {"subjects": ["DRN:Slack:User:T0123ABC:U9XYZ", "drn:discord:user::1"]}
    });
    write_config(&path, &duplicated);
    let error = config::load(&path, uid)
        .await
        .expect_err("one subject must not name two principals");
    assert!(matches!(
        error,
        config::ConfigError::DuplicateSubjects { subjects }
            if subjects == ["drn:discord:user::1", "drn:slack:user:t0123abc:u9xyz"]
    ));

    for namespaces in [
        json!(["sms"]),
        json!(["slack.t0123abc"]),
        json!(["drn:slack:*:t0123*:*"]),
        json!(["drn:*:user:t0123abc:*"]),
        json!([]),
    ] {
        let mut invalid = document.clone();
        invalid["identities"][1]["attestor"]["namespaces"] = namespaces.clone();
        write_config(&path, &invalid);
        assert!(
            config::load(&path, uid).await.is_err(),
            "accepted attestor namespaces {namespaces}"
        );
    }
}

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
            super::reload_entries(&super::BrokerdError::Config(error)),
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
                super::reload_entries(&super::BrokerdError::Config(error)),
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
        let entries = super::reload_entries(&super::BrokerdError::Config(error));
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
        super::check(&path, None, None).await,
        candidate_or_refusal(&path, super::Mode::Boot).await.1,
    ] {
        let [super::BrokerdError::Config(ConfigError::InvalidHttpsConfiguration { problems })] =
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
async fn a_refused_non_public_https_entry_is_named() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let mut listed = provider_config(uid, json!(["cli-probe.wasm"]));
    listed["policiesPath"] = json!("policies.cedar");
    listed["capabilities"] = probe_capabilities();
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );

    listed["http"] =
        json!({"nonPublicHttps": ["mail.internal.example:443", "mail.internal.example:8443"]});
    write_config(&path, &listed);
    let resolved = config::load(&path, uid)
        .await
        .expect("one host may be listed on two ports, 443 among them");
    assert_eq!(resolved.host_options.non_public_https.len(), 2);

    for (entry, label) in [
        ("files.internal.example", "`files.internal.example`"),
        (
            "files.internal.example:https",
            "`files.internal.example:https`",
        ),
        ("10.43.0.1:443", "`10.43.0.1:443`"),
        (
            "https://files.internal.example:443",
            "number 2, for host `files.internal.example`,",
        ),
        (
            "alice:hunter2@files.internal.example:443",
            "number 2, for host `files.internal.example`,",
        ),
        (
            "https://alice:hunter2@files.internal.example:443/",
            "number 2, for host `files.internal.example`,",
        ),
        (
            "files.internal.example:443/hunter2?token=hunter2#hunter2",
            "number 2, for host `files.internal.example`,",
        ),
        ("hunter2/x@files.internal.example:443", "number 2"),
        ("alice:hunter2/x@files.internal.example:443", "number 2"),
        ("alice:hunter2%40files.internal.example:443", "number 2"),
    ] {
        listed["http"]["nonPublicHttps"][1] = json!(entry);
        write_config(&path, &listed);
        let error = config::load(&path, uid)
            .await
            .expect_err("a malformed entry must refuse startup");
        let reason = dekopon_broker_host::NonPublicHttpsAuthority::new(entry)
            .expect_err("the entry is malformed");
        assert_eq!(
            error.to_string(),
            format!("http.nonPublicHttps entry {label} is invalid: {reason}")
        );
        assert!(!format!("{error:?}").contains("hunter2"), "{error:?}");
    }

    listed["http"]["nonPublicHttps"][1] = json!("MAIL.internal.example:443");
    write_config(&path, &listed);
    let error = config::load(&path, uid)
        .await
        .expect_err("a repeated entry must refuse startup");
    assert!(
        matches!(&error, config::ConfigError::DuplicateNonPublicHttps { entry }
            if entry == "MAIL.internal.example:443"),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .ends_with("`MAIL.internal.example:443` is a duplicate"),
        "{error}"
    );

    listed["http"]["nonPublicHttps"] = (1..=9)
        .map(|port| json!(format!("mail.internal.example:{port}")))
        .collect();
    write_config(&path, &listed);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::TooManyNonPublicHttps { maximum: 8 })
    ));
}

#[tokio::test]
async fn plaintext_hosts_are_validated_at_startup() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let mut document = provider_config(uid, json!(["cli-probe.wasm"]));
    document["policiesPath"] = json!("policies.cedar");
    document["capabilities"] = probe_capabilities();
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );

    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("a config without an http section loads");
    assert!(resolved.plaintext_hosts.is_empty());
    assert!(resolved.host_options.plaintext_hosts.is_empty());

    let mut allowed = document.clone();
    allowed["http"] = json!({"plaintextHosts": ["RPi.LAN", "openobserve.openobserve.svc"]});
    write_config(&path, &allowed);
    let resolved = config::load(&path, uid)
        .await
        .expect("a config naming plaintext hosts loads");
    assert_eq!(
        resolved.plaintext_hosts.iter().collect::<Vec<_>>(),
        ["openobserve.openobserve.svc", "rpi.lan"]
    );
    assert!(resolved.host_options.plaintext_hosts.contains("rpi.lan"));

    let ca_file = directory.path().join("root.pem");
    fs::write(
        &ca_file,
        include_bytes!("../../dekopon-http-host/tests/fixtures/private-root.pem"),
    )
    .expect("write public test root");
    let mut private = document.clone();
    private["http"] = json!({
        "extraCABundles": [ca_file],
        "nonPublicHttps": ["openobserve-tls.openobserve.svc.cluster.local:5443"]
    });
    write_config(&path, &private);
    let resolved = config::load(&path, uid)
        .await
        .expect("valid independent HTTPS trust and egress settings");
    assert_eq!(resolved.host_options.extra_ca_bundles.len(), 1);
    assert_eq!(resolved.host_options.non_public_https.len(), 1);
    private["providerSettings"] = json!({"openobserve": {
        "url": "https://openobserve-tls.openobserve.svc.cluster.local:5443/openobserve",
        "org": "default", "stream": "dekopon"
    }});
    write_config(&path, &private);
    let resolved = config::load(&path, uid)
        .await
        .expect("owner provider settings");
    assert_eq!(resolved.host_options.provider_settings.len(), 1);
    assert!(
        resolved
            .host_options
            .provider_settings
            .values()
            .next()
            .unwrap()
            .contains("dekopon")
    );
    private["providerSettings"]["openobserve"] = json!("invalid scalar");
    write_config(&path, &private);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::InvalidProviderSettings)
    ));
    private["providerSettings"]["openobserve"] = json!({"url": "https://openobserve-tls.openobserve.svc.cluster.local:5443/openobserve", "org": "default", "stream": "dekopon"});
    fs::write(&ca_file, b"not pem").expect("replace public test root");
    write_config(&path, &private);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::InvalidHttpsConfiguration { .. })
    ));

    for entry in [
        "http://rpi.lan",
        "rpi.lan:5080",
        "rpi.lan/ingest",
        "*.lan",
        "",
    ] {
        let mut invalid = document.clone();
        invalid["http"] = json!({"plaintextHosts": [entry]});
        write_config(&path, &invalid);
        let error = config::load(&path, uid)
            .await
            .expect_err("an entry that is not a bare hostname must refuse startup");
        assert!(
            matches!(error, config::ConfigError::InvalidPlaintextHost { .. }),
            "{entry}: {error}"
        );
        assert!(
            error.to_string().contains("http.plaintextHosts"),
            "the refusal names the field: {error}"
        );
    }

    let mut typo = document;
    typo["http"] = json!({"plainTextHosts": ["rpi.lan"]});
    write_config(&path, &typo);
    let error = config::load(&path, uid)
        .await
        .expect_err("a misspelled field inside http is unknown");
    assert!(
        matches!(
            &error,
            config::ConfigError::Decode {
                line: Some(1),
                column: Some(_),
                ..
            }
        ),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn telemetry_section_is_optional_and_strict() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let mut base = provider_config(uid, json!(["cli-probe.wasm"]));
    base["policiesPath"] = json!("policies.cedar");
    base["capabilities"] = probe_capabilities();
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );

    let write = |document: &serde_json::Value| write_config(&path, document);

    write(&base);
    assert!(
        config::load(&path, uid)
            .await
            .expect("config without telemetry loads")
            .telemetry
            .is_none()
    );

    let mut enabled = base.clone();
    enabled["telemetry"] = json!({
        "endpoint": "http://rpi.localdomain",
        "serviceName": "dekopon-brokerd",
        "exportTimeoutMs": 5000
    });
    write(&enabled);
    let resolved = config::load(&path, uid)
        .await
        .expect("config with telemetry and the default transport loads");
    let settings = resolved.telemetry.expect("telemetry resolved");
    assert_eq!(
        settings.settings.timeout(),
        std::time::Duration::from_millis(5_000)
    );
    let mut grpc = enabled.clone();
    grpc["telemetry"]["transport"] = json!("grpc");
    write(&grpc);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::Telemetry {
            source: dekopon_telemetry::TelemetryError::GrpcTransport
        })
    ));
    for broken in [
        json!({"endpoint": "http://rpi.localdomain", "transport": "http"}),
        json!({
            "endpoint": "http://rpi.localdomain",
            "transport": "thrift",
            "serviceName": "dekopon-brokerd",
            "exportTimeoutMs": 5000
        }),
        json!({
            "endpoint": "http://rpi.localdomain",
            "transport": "http",
            "serviceName": "dekopon-brokerd",
            "exportTimeoutMs": 0
        }),
        json!({
            "endpoint": "  ",
            "transport": "http",
            "serviceName": "dekopon-brokerd",
            "exportTimeoutMs": 5000
        }),
        json!({
            "endpoint": "http://rpi.localdomain",
            "transport": "http",
            "serviceName": "dekopon-brokerd",
            "exportTimeoutMs": 5000,
            "telemetryPayloads": false
        }),
        json!({
            "endpoint": "http://rpi.localdomain",
            "transport": "http",
            "serviceName": "dekopon-brokerd",
            "exportTimeoutMs": 5000,
            "authorization": "Basic c2VjcmV0"
        }),
    ] {
        let mut invalid = base.clone();
        invalid["telemetry"] = broken.clone();
        write(&invalid);
        assert!(
            config::load(&path, uid).await.is_err(),
            "accepted telemetry section {broken}"
        );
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
async fn socket_is_ready_as_soon_as_its_path_appears() {
    use std::{io, os::unix::net::UnixStream, time::Instant};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.sock");
    let uid = current_uid();
    for mode in [0o700, 0o710] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        let parent = fs::metadata(directory.path()).unwrap();
        for _ in 0..16 {
            let runtime = tokio::runtime::Handle::current();
            std::thread::scope(|scope| {
                let binding = scope.spawn(|| runtime.block_on(socket::bind(&path, uid)).unwrap());
                let deadline = Instant::now() + std::time::Duration::from_secs(5);
                let metadata = loop {
                    match fs::symlink_metadata(&path) {
                        Ok(metadata) => break metadata,
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {
                            assert!(Instant::now() < deadline, "socket did not appear");
                        }
                        Err(error) => panic!("inspect socket: {error}"),
                    }
                };
                assert_eq!(
                    metadata.permissions().mode() & 0o7777,
                    dekopon_broker_protocol::ipc_socket_mode(&parent)
                );
                assert!(dekopon_broker_protocol::secure_socket(
                    &metadata, uid, &parent
                ));
                UnixStream::connect(&path).expect("connect at first sight");
                drop(binding.join().unwrap());
            });
        }
    }
}

#[tokio::test]
async fn socket_binding_requires_private_parent_and_refuses_live_replacement() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create socket fixture");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("secure socket parent");
    let path = directory.path().join("broker.sock");
    let (_listener, mut guard) = socket::bind(&path, uid)
        .await
        .expect("bind private broker socket");
    assert!(socket::bind(&path, uid).await.is_err());
    guard.cleanup().expect("remove exact socket inode");
    assert!(!path.exists());
}

#[tokio::test]
async fn stale_socket_is_replaced_but_guard_never_removes_a_new_inode() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create stale socket fixture");
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
        .expect("secure socket parent");
    let path = directory.path().join("broker.sock");
    let (listener, guard) = socket::bind(&path, uid).await.expect("bind first socket");
    drop(listener);
    let parked = directory.path().join("parked.sock");
    fs::rename(&path, &parked).expect("park stale socket around guard cleanup");
    drop(guard);
    fs::rename(&parked, &path).expect("restore stale socket fixture");
    let (listener, mut guard) = socket::bind(&path, uid)
        .await
        .expect("replace safe stale socket");
    fs::remove_file(&path).expect("remove guarded socket before replacement");
    let replacement = tokio::net::UnixListener::bind(&path).expect("bind replacement socket");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
        .expect("secure replacement socket");
    assert!(guard.cleanup().is_err());
    assert!(path.exists());
    drop(replacement);
    drop(listener);
    fs::remove_file(path).expect("remove replacement fixture");
}

fn provider_config(uid: u32, providers: serde_json::Value) -> serde_json::Value {
    json!({
        "apiVersion": config::CONFIG_API_VERSION,
        "socketPath": "broker.sock",
        "providers": providers,
        "identities": [{
            "uid": uid,
            "principal": "caller",
            "actor": {"type": "agent", "agent": "brokerd-test"}
        }],
    })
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

fn host_limits_document(max_total_memory_bytes: Option<u64>) -> serde_json::Value {
    let defaults = dekopon_broker_host::BrokerHostLimits::default();
    let mut limits = json!({
        "maxMemoryBytes": defaults.max_memory_bytes,
        "maxTableElements": defaults.max_table_elements,
        "maxInstances": defaults.max_instances,
        "maxTables": defaults.max_tables,
        "maxMemories": defaults.max_memories,
        "maxInputBytes": defaults.max_input_bytes,
        "maxOutputBytes": defaults.max_output_bytes,
        "maxHttpRequests": defaults.max_http_requests,
        "maxHttpRequestBytes": defaults.max_http_request_bytes,
        "maxHttpResponseBytes": defaults.max_http_response_bytes,
        "maxHttpHeaders": defaults.max_http_headers,
        "maxHttpHeaderBytes": defaults.max_http_header_bytes,
        "fuel": defaults.fuel,
        "maxTimeoutMs": u64::try_from(defaults.max_timeout.as_millis()).unwrap_or(u64::MAX),
    });
    if let Some(maximum) = max_total_memory_bytes {
        limits["maxTotalMemoryBytes"] = json!(maximum);
    }
    limits
}

#[tokio::test]
async fn aggregate_memory_defaults_and_partial_limits_are_resolved_and_validated() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    let policies = directory.path().join("policies.cedar");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(&policies, POLICIES.as_bytes());

    let mut document = attested_document(uid);
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("an absent host-limits block loads");
    assert_eq!(
        resolved.host_options.max_total_memory_bytes,
        Some(dekopon_broker_host::DEFAULT_MAX_TOTAL_MEMORY_BYTES)
    );
    assert_eq!(
        dekopon_broker_host::DEFAULT_MAX_TOTAL_MEMORY_BYTES,
        256 * 1024 * 1024,
        "the documented default and the constant are one fact"
    );

    document["hostLimits"] = host_limits_document(None);
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("a complete block without the aggregate ceiling loads");
    assert_eq!(
        resolved.host_options.max_total_memory_bytes,
        Some(dekopon_broker_host::DEFAULT_MAX_TOTAL_MEMORY_BYTES)
    );

    document["hostLimits"] = json!({ "maxTotalMemoryBytes": serde_json::Value::Null });
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("an explicitly null aggregate ceiling loads");
    assert_eq!(resolved.host_options.max_total_memory_bytes, None);

    let mut document = attested_document(uid);
    document["compileOnLoad"] = json!(true);
    document["hostLimits"] = host_limits_document(Some(256 * 1024 * 1024));
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("an aggregate ceiling above one store loads");
    assert_eq!(resolved.host_options.cwasm_dir, None);
    assert_eq!(
        resolved.host_options.max_total_memory_bytes,
        Some(256 * 1024 * 1024)
    );

    document["hostLimits"] = host_limits_document(Some(
        u64::try_from(dekopon_broker_host::BrokerHostLimits::default().max_memory_bytes)
            .expect("default fits u64")
            - 1,
    ));
    write_config(&path, &document);
    let error = config::load(&path, uid)
        .await
        .expect_err("an unusable aggregate ceiling refuses to load");
    assert!(
        matches!(error, config::ConfigError::InvalidHostLimits),
        "{error:?}"
    );

    let defaults = dekopon_broker_host::BrokerHostLimits::default();
    let mut document = attested_document(uid);
    document["hostLimits"] = json!({"maxTotalMemoryBytes": 256 * 1024 * 1024});
    document["brokerLimits"] = json!({"maxConstraintSets": 2_048});
    write_config(&path, &document);
    let resolved = config::load(&path, uid)
        .await
        .expect("a partial limits block loads on the absent-block defaults");
    assert_eq!(resolved.host_limits, defaults);
    assert_eq!(
        resolved.host_options.max_total_memory_bytes,
        Some(256 * 1024 * 1024)
    );
    assert_eq!(resolved.broker_limits.max_constraint_sets, 2_048);

    document["hostLimits"] = json!({"maxTotalMemoryBytes": defaults.max_memory_bytes - 1});
    write_config(&path, &document);
    let error = config::load(&path, uid)
        .await
        .expect_err("an aggregate ceiling below the defaulted per-store ceiling refuses");
    assert!(
        matches!(error, config::ConfigError::InvalidHostLimits),
        "{error:?}"
    );

    document["hostLimits"] = json!({"maxTotalMemoryBytes": 256 * 1024 * 1024, "typo": 1});
    write_config(&path, &document);
    let error = config::load(&path, uid)
        .await
        .expect_err("an unknown host-limit field is still refused");
    assert!(
        matches!(error, config::ConfigError::Decode { .. }),
        "{error:?}"
    );

    let mut document = attested_document(uid);
    document["serverLimits"] = json!({"shutdownGraceMs": 420_000});
    write_config(&path, &document);
    let resolved = config::load(&path, uid).await.expect("config resolves");
    assert_eq!(
        resolved.server_limits.max_connections,
        config::DEFAULT_MAX_CONNECTIONS
    );
    assert_eq!(resolved.server_limits.shutdown_grace_ms, 420_000);

    document["serverLimits"] = json!({"shutdownGraceMs": 420_000, "typo": 1});
    write_config(&path, &document);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::Decode {
            line: Some(1),
            column: Some(_),
            ..
        })
    ));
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
fn host_limits_deserialize_positive_exact_capability_fuel_overrides() {
    let default = config::HostLimitsConfig::default().runtime();
    assert!(default.fuel_by_capability.is_empty());
    let limits: config::HostLimitsConfig = serde_yaml::from_str(
        "fuel: 24000000000\nfuelByCapability:\n  picture.convert: 100000000000\n",
    )
    .expect("an exact capability may have a separate fuel budget");
    let limits = limits.runtime();
    assert_eq!(limits.fuel, 24_000_000_000);
    assert_eq!(
        limits.fuel_for_capability(&"picture.convert".parse().unwrap()),
        100_000_000_000,
    );
    assert_eq!(
        limits.fuel_for_capability(&"picture.inspect".parse().unwrap()),
        limits.fuel,
    );
    for invalid in [
        "fuelByCapability: { picture.convert: 0 }",
        "fuelByCapability: { 'picture.*': 50000 }",
    ] {
        assert!(
            serde_yaml::from_str::<config::HostLimitsConfig>(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[tokio::test]
async fn a_journal_only_policy_reaches_the_session_without_granting_durable_memory() {
    use dekopon_broker_protocol::{BrokerClient, ContinuityPolicy, FrameLimits};
    let fixture = ManagedBroker::gateway();
    fixture.publish_lock('1');
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
    for invalid in [
        json!({"continuityPolicy": "unknown"}),
        json!({"continuityPolicy": "relaxed", "enabledAgents": ["chat-agent"]}),
    ] {
        document["chatMemory"] = invalid;
        assert!(serde_json::from_value::<config::BrokerdConfig>(document.clone()).is_err());
    }
    document["chatMemory"] = json!({"continuityPolicy": "relaxed"});
    write_config(&fixture.config(), &document);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = fixture.serve(async { stopped.await.unwrap() });
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let session = client
        .session_surface(Some(mapped_slack_channel_claim()))
        .await
        .unwrap();
    stop.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(session.continuity_policy, ContinuityPolicy::Relaxed);
}

#[tokio::test]
async fn each_retired_chat_memory_setting_is_refused_at_boot_by_name() {
    let uid = current_uid();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.yaml");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    write_owner_only(
        &directory.path().join("cli-probe.wasm"),
        b"component fixture",
    );
    let document = attested_document(uid);
    write_config(&path, &document);
    config::load(&path, uid).await.unwrap();

    let capability = "capabilities.cli-probe.capabilities.cli-probe.upper";
    let storage = |interface: &str, scope: &str| {
        json!({"constraints": {"storage": {
            "interface": interface, "access": "read-write", "scope": scope
        }}})
    };
    let retired = [
        (
            "/chatMemory",
            json!({"enabledAgents": ["chat-agent"]}),
            "chatMemory.enabledAgents".to_owned(),
        ),
        (
            "/chatMemory",
            json!({"continuityMigration": {"undeterminedPointer": "refuse"}}),
            "chatMemory.continuityMigration".to_owned(),
        ),
        (
            "/capabilities/cli-probe/capabilities/cli-probe.upper",
            json!({"route": "chatMemoryRecent"}),
            format!("{capability}.route"),
        ),
        (
            "/capabilities/cli-probe/capabilities/cli-probe.upper",
            storage("durable-files", "private-conversation"),
            format!("{capability}.constraints.storage.scope: private-conversation"),
        ),
        (
            "/capabilities/cli-probe/capabilities/cli-probe.upper",
            storage("jsonl", "agent"),
            format!("{capability}.constraints.storage.interface: jsonl"),
        ),
    ];
    for (pointer, value, expected) in retired {
        let mut document = document.clone();
        document["chatMemory"] = json!({});
        *document.pointer_mut(pointer).unwrap() = value;
        assert!(
            serde_json::from_value::<config::BrokerdConfig>(document.clone()).is_err(),
            "{expected}"
        );
        write_config(&path, &document);
        let refused = config::load(&path, uid).await.unwrap_err();
        let config::ConfigError::RetiredKeys { keys } = &refused else {
            panic!("{expected}: {refused:?}");
        };
        assert_eq!(
            keys.iter().map(|key| key.key.as_str()).collect::<Vec<_>>(),
            [expected.as_str()]
        );
        let message = dekopon_core::error_chain(&refused);
        assert!(message.contains(&expected), "{message}");
    }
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

fn mapped_slack_channel_claim() -> dekopon_broker_protocol::Attestation {
    dekopon_broker_protocol::Attestation::for_chat(
        dekopon_core::AttestedSubject::one(
            "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
        )
        .expect("subject"),
        "chat-agent"
            .parse::<dekopon_core::AgentId>()
            .expect("agent"),
        dekopon_broker_protocol::ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "scientist-slack".parse().expect("transport"),
            kind: dekopon_broker_protocol::ChatTransportKind::Slack,
            conversation: dekopon_broker_protocol::Conversation {
                kind: dekopon_broker_protocol::ConversationKind::Channel,
                container: Some("t0123abc".to_owned()),
                id: "cspace".to_owned(),
                thread: Some("1712345678.000100".to_owned()),
            },
            trigger: dekopon_broker_protocol::Trigger::Message,
            delivery: None,
        },
    )
}

#[tokio::test]
async fn ipc_group_socket_keeps_private_paths_private_and_replaces_only_safe_stale_sockets() {
    use dekopon_broker_protocol::{BrokerClient, ClientError, FrameLimits};
    use std::os::unix::fs::MetadataExt as _;

    let uid = current_uid();
    let directory = tempfile::tempdir().expect("IPC fixture");
    let path = directory.path().join("broker.sock");
    for mode in [0o700, 0o710, 0o750, 0o2710] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        let (listener, mut guard) = socket::bind(&path, uid).await.expect("safe IPC parent");
        let metadata = fs::symlink_metadata(&path).unwrap();
        assert_eq!(metadata.uid(), uid);
        assert_eq!(
            metadata.permissions().mode() & 0o7777,
            if mode == 0o700 { 0o600 } else { 0o660 }
        );
        if mode != 0o700 {
            assert_eq!(
                metadata.gid(),
                fs::metadata(directory.path()).unwrap().gid()
            );
            assert!(
                socket::validate_private_parent(&path, uid).is_err(),
                "cache parents stay private"
            );
        }
        assert!(matches!(
            socket::bind(&path, uid).await,
            Err(super::SocketError::AlreadyRunning { .. })
        ));
        drop(listener);
        let parked = directory.path().join("parked.sock");
        fs::rename(&path, &parked).unwrap();
        guard.cleanup().unwrap();
        fs::rename(&parked, &path).unwrap();
        let (listener, mut replacement) = socket::bind(&path, uid)
            .await
            .expect("safe stale IPC socket");
        drop(listener);
        replacement.cleanup().unwrap();
    }
    for mode in [0o770, 0o730, 0o740, 0o711, 0o751, 0o777, 0o1770] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        assert!(
            matches!(
                socket::bind(&path, uid).await,
                Err(super::SocketError::InsecureParent { .. })
            ),
            "unsafe parent {mode:o}"
        );
    }
    fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o710)).unwrap();
    assert!(socket::bind(&path, uid.wrapping_add(1)).await.is_err());
    let alias = directory.path().join("alias");
    std::os::unix::fs::symlink(directory.path(), &alias).unwrap();
    assert!(socket::bind(&alias.join("broker.sock"), uid).await.is_err());
    fs::remove_file(&alias).unwrap();
    fs::write(&path, "not a socket").unwrap();
    assert!(socket::bind(&path, uid).await.is_err());
    fs::remove_file(&path).unwrap();
    std::os::unix::fs::symlink("missing", &path).unwrap();
    assert!(socket::bind(&path, uid).await.is_err());
    fs::remove_file(&path).unwrap();

    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    for mode in [0o666, 0o661, 0o670, 0o760, 0o1660] {
        fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
        assert!(matches!(
            socket::bind(&path, uid).await,
            Err(super::SocketError::InsecureSocket { .. })
        ));
        let client = BrokerClient::new(&path, uid, FrameLimits::default()).unwrap();
        assert!(matches!(
            client.capabilities().await,
            Err(ClientError::UnsafeSocket)
        ));
    }

    fs::set_permissions(&path, fs::Permissions::from_mode(0o660)).unwrap();
    let limits = FrameLimits {
        max_frame_bytes: 64 * 1024,
        io_timeout: std::time::Duration::from_millis(200),
    };
    for mode in [0o770, 0o730, 0o740, 0o711, 0o751, 0o777, 0o1770, 0o700] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        assert!(
            socket::bind(&path, uid).await.is_err(),
            "the broker bound under parent {mode:o}"
        );
        let client = BrokerClient::new(&path, uid, limits).unwrap();
        assert!(
            matches!(client.capabilities().await, Err(ClientError::UnsafeSocket)),
            "the client trusted parent {mode:o}"
        );
    }
    for mode in [0o710, 0o750, 0o2710] {
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(mode)).unwrap();
        let client = BrokerClient::new(&path, uid, limits).unwrap();
        assert!(
            !matches!(client.capabilities().await, Err(ClientError::UnsafeSocket)),
            "the client refused parent {mode:o} the broker binds under"
        );
    }
    drop(listener);
    fs::remove_file(path).unwrap();
}

#[test]
fn assets_config_is_optional_but_present_sections_require_both_keys_and_reject_unknowns() {
    for document in [
        json!({"rootPath": "assets"}),
        json!({"maxInFlightBytes": 1}),
        json!({"rootPath": "assets", "maxInFlightBytes": 1, "enabled": true}),
    ] {
        assert!(serde_json::from_value::<config::AssetsConfig>(document).is_err());
    }
    let parsed: config::AssetsConfig =
        serde_json::from_value(json!({"rootPath": "assets", "maxInFlightBytes": 0})).unwrap();
    assert_eq!(parsed.max_in_flight_bytes, 0);
    assert_eq!(parsed.max_live_spools_per_invocation, 32);
    assert_eq!(parsed.root_path, Path::new("assets"));
    let configured: config::AssetsConfig = serde_json::from_value(json!({
        "rootPath": "assets",
        "maxInFlightBytes": 0,
        "maxLiveSpoolsPerInvocation": 8
    }))
    .unwrap();
    assert_eq!(configured.max_live_spools_per_invocation, 8);
    assert!(
        serde_json::from_value::<config::AssetsConfig>(json!({
            "rootPath": "assets",
            "maxInFlightBytes": 0,
            "maxLiveSpoolsPerComponent": 8
        }))
        .is_err()
    );
}

#[tokio::test]
async fn assets_paths_are_resolved_and_refuse_overlap_in_both_directions() {
    let uid = current_uid();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.yaml");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    write_owner_only(
        &directory.path().join("cli-probe.wasm"),
        b"component fixture",
    );
    let mut document = attested_document(uid);
    document["assets"] = json!({"rootPath": "assets", "maxInFlightBytes": 100});
    write_config(&path, &document);
    let resolved = config::load(&path, uid).await.unwrap();
    assert_eq!(
        resolved.assets.unwrap().root_path,
        directory.path().canonicalize().unwrap().join("assets")
    );
    for assets in [
        ".",
        "broker.sock/child",
        "cli-probe.wasm/child",
        "policies.cedar/child",
    ] {
        document["assets"]["rootPath"] = json!(assets);
        write_config(&path, &document);
        assert!(
            matches!(
                config::load(&path, uid).await,
                Err(config::ConfigError::AssetsStateCollision
                    | config::ConfigError::AssetsPath { .. })
            ),
            "{assets}"
        );
    }
    document["assets"]["rootPath"] = json!("assets");
    fs::create_dir(directory.path().join("assets")).unwrap();
    document["socketPath"] = json!("assets/broker.sock");
    write_config(&path, &document);
    assert!(matches!(
        config::load(&path, uid).await,
        Err(config::ConfigError::AssetsStateCollision)
    ));
}

#[tokio::test]
async fn zero_live_asset_spool_limit_is_refused_at_load() {
    let uid = current_uid();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("broker.yaml");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    write_owner_only(
        &directory.path().join("cli-probe.wasm"),
        b"component fixture",
    );
    let mut document = attested_document(uid);
    document["assets"] = json!({
        "rootPath": "assets",
        "maxInFlightBytes": 100,
        "maxLiveSpoolsPerInvocation": 0
    });
    write_config(&path, &document);
    let refused = config::load(&path, uid).await.unwrap_err();
    assert!(matches!(
        refused,
        config::ConfigError::InvalidAssetSpoolLimit
    ));
    assert_eq!(
        refused.to_string(),
        "assets.maxLiveSpoolsPerInvocation must be positive"
    );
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
async fn an_unset_frame_ceiling_fits_the_largest_configured_request_or_response() {
    let uid = current_uid();
    let directory = tempfile::tempdir().expect("create configuration fixture");
    let path = directory.path().join("broker.yaml");
    fs::write(
        directory.path().join("cli-probe.wasm"),
        b"component fixture",
    )
    .expect("write provider path fixture");
    write_owner_only(
        &directory.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    let mut document = attested_document(uid);
    document["hostLimits"] = json!({"maxInputBytes": 12_582_912, "maxOutputBytes": 4_194_304});
    write_config(&path, &document);
    let resolved = config::load(&path, uid).await.expect("config resolves");
    assert_eq!(
        resolved.server_limits.max_frame_bytes,
        Some(12_582_912 + config::MINIMUM_RESPONSE_OVERHEAD_BYTES)
    );
}

fn example_path(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(name)
}

#[test]
fn broker_categories_refuse_resident_changes_and_allow_authority_references() {
    let original = serde_yaml::from_str::<serde_yaml::Mapping>(
        "socketPath: broker.sock\nsecretMapPath: a\nproviders: [provider.wasm]\n",
    )
    .unwrap();
    let active = config::ConfigSnapshot::from_mapping(&original);
    for (key, value, expected) in [
        ("socketPath", "elsewhere.sock", "socketPath"),
        (
            "providerSettings",
            "{cli-probe: {key: changed}}",
            "providerSettings",
        ),
        (
            "telemetry",
            "{endpoint: http://localhost:4318}",
            "telemetry",
        ),
        ("http", "{plaintextHosts: [localhost]}", "http"),
        ("serverLimits", "{maxConnections: 12}", "serverLimits"),
        (
            "assets",
            "{rootPath: different, maxInFlightBytes: 12}",
            "assets",
        ),
        ("storage", "{rootPath: different}", "storage"),
        ("chatMemory", "{continuityPolicy: relaxed}", "chatMemory"),
    ] {
        let mut edited = original.clone();
        edited.insert(
            serde_yaml::Value::String(key.to_owned()),
            serde_yaml::from_str::<serde_yaml::Value>(value).unwrap(),
        );
        let next = config::ConfigSnapshot::from_mapping(&edited);
        assert_eq!(active.restart_required(&next), [expected], "{key}");
    }
    for key in [
        "apiVersion",
        "providers",
        "providerSet",
        "compileOnLoad",
        "hostLimits",
        "brokerLimits",
    ] {
        let mut edited = original.clone();
        edited.insert(
            serde_yaml::Value::String(key.to_owned()),
            serde_yaml::Value::String("changed".to_owned()),
        );
        let next = config::ConfigSnapshot::from_mapping(&edited);
        assert_eq!(active.restart_required(&next), [key], "{key}");
    }
    for key in [
        "secretMapPath",
        "strict",
        "identities",
        "principals",
        "agents",
        "policiesPath",
        "capabilities",
    ] {
        let mut edited = original.clone();
        edited.insert(
            serde_yaml::Value::String(key.to_owned()),
            serde_yaml::Value::String("changed".to_owned()),
        );
        let next = config::ConfigSnapshot::from_mapping(&edited);
        assert!(active.restart_required(&next).is_empty(), "{key}");
    }
}

#[test]
fn an_unlisted_config_category_refuses_in_either_direction() {
    let original =
        serde_yaml::from_str::<serde_yaml::Mapping>("socketPath: broker.sock\n").unwrap();
    let mut edited = original.clone();
    edited.insert(
        serde_yaml::Value::String("futureEffectiveInput".to_owned()),
        serde_yaml::Value::String("value".to_owned()),
    );
    let active = config::ConfigSnapshot::from_mapping(&original);
    let proposed = config::ConfigSnapshot::from_mapping(&edited);
    assert_eq!(active.restart_required(&proposed), ["futureEffectiveInput"]);
    assert_eq!(proposed.restart_required(&active), ["futureEffectiveInput"]);
    edited.insert(
        serde_yaml::Value::String("futureEffectiveInput".to_owned()),
        serde_yaml::Value::Null,
    );
    let omitted = config::ConfigSnapshot::from_mapping(&edited);
    assert!(active.restart_required(&omitted).is_empty());
}

#[test]
fn activation_digest_excludes_arbitrary_provider_setting_values() {
    let original: serde_yaml::Mapping = serde_yaml::from_str(
        "providerSettings: {cli-probe: {private: sentinel-secret-one}}\npoliciesPath: policy.cedar\n"
    ).unwrap();
    let changed: serde_yaml::Mapping = serde_yaml::from_str(
        "providerSettings: {cli-probe: {private: sentinel-secret-two}}\npoliciesPath: policy.cedar\n"
    ).unwrap();
    let old = config::ConfigSnapshot::from_mapping(&original);
    let new = config::ConfigSnapshot::from_mapping(&changed);
    assert_eq!(old.digest().unwrap(), new.digest().unwrap());
    assert_eq!(old.restart_required(&new), ["providerSettings"]);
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

#[tokio::test]
async fn broker_refuses_a_projection_on_a_writable_mount() {
    use super::{BrokerdError, Mode};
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
        super::check(&path, None, None).await,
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

#[tokio::test]
async fn reload_refuses_resident_category_and_invalid_authority_without_replacing_active() {
    use super::{BrokerdError, Mode};
    use dekopon_broker::PolicyBuildError;

    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = root.path().join("broker.yaml");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    let cedar = root.path().join("policies.cedar");
    write_owner_only(&cedar, POLICIES.as_bytes());
    let mut document = attested_document(current_uid());
    document["identities"].as_array_mut().unwrap().truncate(1);
    write_config(&path, &document);
    let (active, report) = candidate_or_refusal(&path, Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.expect("boot candidate");
    let digest = active.ready.broker.policy_digest().to_owned();

    document["serverLimits"] = json!({"maxConnections": 12});
    write_config(&path, &document);
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(problem,
        BrokerdError::RestartRequired { categories } if categories == &["serverLimits"])));

    document.as_object_mut().unwrap().remove("serverLimits");
    write_config(&path, &document);
    write_owner_only(&root.path().join("cli-probe.wasm"), b"not a component");
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(problem,
        BrokerdError::RestartRequired { categories } if categories == &["providers"])));
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);

    write_owner_only(&cedar, b"not cedar");
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Policy {
            source: PolicyBuildError::Parse { .. },
            ..
        }
    )));

    write_owner_only(&cedar, format!("{POLICIES}\n@id(\"unrecognized\") permit(principal in Dekopon::Group::\"strangers\", action, resource);\n").as_bytes());
    document["capabilities"]["cli-probe"]["constraints"] = json!({});
    write_config(&path, &document);
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(problem,
        BrokerdError::Policy { source: PolicyBuildError::UnknownGroup { group, .. }, .. } if group == "strangers")));
    assert!(report.problems.iter().any(|problem| matches!(problem,
        BrokerdError::Capabilities { problems } if problems.iter().any(|problem| matches!(problem,
            super::capabilities::CapabilityProblem::MissingField { field: "timeoutMs", .. })) )));

    document["capabilities"] = probe_capabilities();
    document["identities"][0]["attestor"] = json!({"namespaces": []});
    write_config(&path, &document);
    let (rejected, report) = candidate_or_refusal(&path, Mode::Reload(&active)).await;
    assert!(rejected.is_none());
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Config(config::ConfigError::Attestor { .. })
    )));

    document["identities"][0]
        .as_object_mut()
        .unwrap()
        .remove("attestor");
    write_config(&path, &document);
    write_owner_only(
        &cedar,
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;
    let capture = dekopon_test_support::CaptureLayer::new();
    let (next, report) = candidate_or_refusal(&path, Mode::Reload(&active))
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(
        capture
            .events_where("dekopon_broker_host", &[("provider", "cli-probe")])
            .is_empty()
    );
    assert_ne!(next.unwrap().ready.broker.policy_digest(), digest);
}

struct ResidentFixture {
    root: tempfile::TempDir,
    path: std::path::PathBuf,
    cedar: std::path::PathBuf,
    document: serde_json::Value,
    active: super::Candidate,
    live: std::path::PathBuf,
}

impl ResidentFixture {
    async fn boot() -> Self {
        Self::boot_with(|_, _| {}).await
    }

    async fn boot_with(configure: impl FnOnce(&Path, &mut serde_json::Value)) -> Self {
        let root = tempfile::tempdir().unwrap();
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let path = root.path().join("broker.yaml");
        let cedar = root.path().join("policies.cedar");
        let component =
            fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
        write_owner_only(&root.path().join("cli-probe.wasm"), &component);
        write_owner_only(&cedar, POLICIES.as_bytes());
        let mut document = attested_document(current_uid());
        document["identities"] = json!([{
            "uid": current_uid(),
            "principal": "dekopon-gatewayd",
            "actor": {"type": "service", "principal": "dekopon-gatewayd"},
            "attestor": {}
        }]);
        let mut storage =
            serde_json::to_value(dekopon_storage_host::StorageLimits::default()).unwrap();
        storage["rootPath"] = json!("provider-storage");
        document["storage"] = storage;
        document["assets"] = json!({"rootPath": "assets", "maxInFlightBytes": 1_048_576});
        configure(root.path(), &mut document);
        write_config(&path, &document);
        let (active, report) = candidate_or_refusal(&path, super::Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let live = root.path().join("assets/live");
        write_owner_only(&live, b"active asset");
        Self {
            root,
            path,
            cedar,
            document,
            active: active.expect("boot with storage and assets"),
            live,
        }
    }
}

#[tokio::test]
async fn a_policy_edit_swaps_in_one_step_and_records_what_it_loaded() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let fixture = ResidentFixture::boot().await;
    let old_digest = fixture.active.digest.clone();
    let old_policy = fixture.active.ready.broker.policy_digest().to_owned();
    let owner = super::Coordination::new(fixture.path.clone(), fixture.active);
    write_owner_only(
        &fixture.cedar,
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let capture = dekopon_test_support::CaptureLayer::new();
    let (next_digest, outcome) = reloaded(&owner)
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert_eq!(outcome, Reload::Applied);
    assert_ne!(next_digest, old_digest);
    assert_ne!(owner.active().ready.broker.policy_digest(), old_policy);
    let loaded = capture.events_where(
        "dekopon_broker::audit",
        &[("audit.event", "broker.policy.loaded")],
    );
    assert_eq!(loaded.len(), 1);
    assert_eq!(
        loaded[0].field("policy.digest"),
        Some(owner.active().ready.broker.policy_digest())
    );
    assert_eq!(
        loaded[0].field("identity.digest"),
        Some(owner.active().ready.identity_digest.as_str())
    );
    let applied = capture.events_where("dekopon_brokerd", &[("message", "broker.reload.applied")]);
    assert_eq!(applied.len(), 1);
    assert_eq!(
        applied[0].field("generation.digest"),
        Some(next_digest.as_str())
    );
    assert_eq!(applied[0].field("category.count"), Some("1"));
    assert_eq!(applied[0].field("categories"), Some("policies"));
    assert!(
        capture
            .events_where(
                "dekopon_broker::audit",
                &[("audit.event", "broker_reload_applied")]
            )
            .is_empty()
    );
}

#[tokio::test]
async fn unreadable_reload_source_reports_monitor_failure_not_activation() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let fixture = ResidentFixture::boot().await;
    let old_digest = fixture.active.digest.clone();
    let owner = super::Coordination::new(fixture.path.clone(), fixture.active);
    fs::remove_file(&fixture.path).unwrap();
    let capture = dekopon_test_support::CaptureLayer::new();
    async {
        assert_eq!(
            reloaded(&owner).await,
            (old_digest.clone(), Reload::Refused)
        );
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    assert_eq!(owner.active().digest, old_digest);
    let failed = capture.events_where(
        "dekopon_brokerd",
        &[("message", "broker.reload.monitor.failed")],
    );
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].field("applied"), Some("false"));
    assert_eq!(
        failed[0].field("active_generation.digest"),
        Some(old_digest.as_str())
    );
    let rejected = failed[0].field("rejected_generation.digest").unwrap();
    assert_eq!(rejected.len(), 64);
    assert!(rejected.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let reason = failed[0]
        .field("error")
        .expect("sanitized monitor diagnostic");
    assert!(reason.contains("broker configuration"), "{reason}");
    assert!(
        reason.contains(&fixture.path.display().to_string()),
        "{reason}"
    );
    assert!(
        capture
            .events_where("dekopon_brokerd", &[("message", "broker.reload.applied")])
            .is_empty()
    );
}

#[test]
fn broker_reload_diagnostics_do_not_walk_untrusted_source_errors() {
    let problem = super::BrokerdError::Config(config::ConfigError::Read {
        path: "broker.yaml".into(),
        source: std::io::Error::other("private-source-sentinel"),
    });
    let entries = super::reload_entries(&problem);
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0],
        "broker configuration is invalid: could not read broker configuration at broker.yaml"
    );
    assert!(!entries[0].contains("private-source-sentinel"));
}

#[test]
fn private_map_and_capability_aggregates_flatten_before_the_record_bound() {
    let secrets = super::BrokerdError::Secrets(super::SecretMapError::Validation {
        problems: (0..12).map(|index| format!("conflict #{index}")).collect(),
    });
    let entries = super::reload_entries(&secrets);
    assert_eq!(entries.len(), 12);
    assert!(dekopon_core::bounded_problems(entries.into_iter()).ends_with("and 4 more"));

    let capabilities = super::BrokerdError::Capabilities {
        problems: (0..12)
            .map(|_| super::capabilities::CapabilityProblem::MissingField {
                capability: "test-capability".parse().unwrap(),
                field: "scope",
            })
            .collect(),
    };
    let entries = super::reload_entries(&capabilities);
    assert_eq!(entries.len(), 12);
    assert!(dekopon_core::bounded_problems(entries.into_iter()).ends_with("and 4 more"));
}

#[tokio::test]
async fn broker_refusal_repeats_only_after_a_distinct_edit_or_repair() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let fixture = ResidentFixture::boot().await;
    let old = fixture.active.digest.clone();
    let owner = super::Coordination::new(fixture.path.clone(), fixture.active);
    let capture = dekopon_test_support::CaptureLayer::new();
    let invalid = format!("{POLICIES}\n@id(\"broken\") permit(principal, action, resource\n");
    write_owner_only(&fixture.cedar, invalid.as_bytes());
    async {
        for _ in 0..3 {
            assert_eq!(reloaded(&owner).await, (old.clone(), Reload::Refused));
        }
        let refused =
            || capture.events_where("dekopon_brokerd", &[("message", "broker.reload.refused")]);
        assert_eq!(refused().len(), 1);
        write_owner_only(&fixture.cedar, format!("{invalid}\n").as_bytes());
        assert_eq!(reloaded(&owner).await, (old.clone(), Reload::Refused));
        assert_eq!(refused().len(), 2);
        write_owner_only(&fixture.cedar, POLICIES.as_bytes());
        assert_eq!(reloaded(&owner).await, (old.clone(), Reload::Unchanged));
        write_owner_only(&fixture.cedar, format!("{invalid}\n").as_bytes());
        assert_eq!(reloaded(&owner).await, (old.clone(), Reload::Refused));
        assert_eq!(refused().len(), 3);
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    assert_eq!(owner.active().digest, old);
}

const GITHUB_APP_KEY: &[u8] = include_bytes!("../tests/fixture/github-app-test-only.pem");

async fn generation_with_github_app_map() -> (ManagedBroker, std::path::PathBuf, super::Coordination)
{
    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let directory = broker.directory.path().canonicalize().unwrap();
    let key = directory.join("github-app.pem");
    write_owner_only(&key, GITHUB_APP_KEY);
    let map = directory.join("secret-map.yaml");
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["secretMapPath"] = json!("secret-map.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["api.github.com"],
        "allowedMethods": ["GET"], "maxRequests": 1,
        "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&broker.config(), &document);
    write_owner_only(
        &map,
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: one\nsecrets:\n  - drn: drn:secret:github/app\n    destinations: [api.github.com]\n    source: {{ kind: githubApp, appId: 1000001, installationId: 2000002, privateKey: {} }}\n    bindings:\n      - id: github-app\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [api.github.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            key.display()
        )
        .as_bytes(),
    );
    let (candidate, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let owner = super::Coordination::new(broker.config(), candidate.expect("boot generation"));
    (broker, key, owner)
}

#[tokio::test]
async fn unchanged_private_inputs_emit_no_broker_activation() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let (_broker, _key, owner) = generation_with_github_app_map().await;
    let digest = owner.active().digest.clone();
    let capture = dekopon_test_support::CaptureLayer::new();
    async {
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
        assert_eq!(owner.active().digest, digest);
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    assert!(
        capture
            .events_where("dekopon_brokerd", &[("message", "broker.reload.applied")])
            .is_empty()
    );
}

#[tokio::test]
async fn rotating_only_a_github_app_key_applies_once_and_reads_it_once_per_poll() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let (_broker, key, owner) = generation_with_github_app_map().await;
    let reads = super::private_read_witness::TrackedRead::new(&key);
    let digest = owner.active().digest.clone();
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    assert_eq!(reads.count(), 1, "one key read per poll");
    write_owner_only(&key, &[b"\n".as_slice(), GITHUB_APP_KEY].concat());
    let capture = dekopon_test_support::CaptureLayer::new();
    async {
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Applied));
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    assert_eq!(reads.count(), 3, "one key read per poll");
    let applied = capture.events_where("dekopon_brokerd", &[("message", "broker.reload.applied")]);
    assert_eq!(applied.len(), 1);
}

#[tokio::test]
async fn a_lock_and_settings_changed_between_two_ticks_end_the_broker_with_the_lock_change() {
    use super::self_reload::{BrokerStop, poll};

    let (broker, key, owner) = generation_with_github_app_map().await;
    let owner = std::sync::Arc::new(owner);
    let booted = owner.active().digest.clone();
    let settings_reads = super::private_read_witness::TrackedRead::new(&key);
    broker.publish_lock('2');
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );

    let stop = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        poll(std::sync::Arc::clone(&owner), LOCK_POLL),
    )
    .await
    .expect("the changed lock ends the task");

    assert!(matches!(stop, BrokerStop::LockChanged), "{stop:?}");
    assert_ne!(owner.active().digest, booted);
    assert_eq!(
        settings_reads.count(),
        1,
        "the tick that confirms the lock change ends before the settings"
    );
}

#[tokio::test]
async fn a_broker_without_a_provider_lock_still_reloads_its_settings() {
    let fixture = ResidentFixture::boot().await;
    assert!(fixture.active.provider_lock.is_none());
    let booted = fixture.active.digest.clone();
    let owner = std::sync::Arc::new(super::Coordination::new(
        fixture.path.clone(),
        fixture.active,
    ));
    write_owner_only(
        &fixture.cedar,
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );

    let applied = async {
        while owner.active().digest == booted {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::select! {
            stop = super::self_reload::poll(std::sync::Arc::clone(&owner), LOCK_POLL) => {
                panic!("the task ended: {stop:?}")
            }
            () = applied => {}
        }
    })
    .await
    .expect("the edit is applied");
}

#[tokio::test]
async fn a_refused_reload_is_reported_once_until_a_repair_commits() {
    use std::os::unix::fs::PermissionsExt as _;

    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let (_broker, key, owner) = generation_with_github_app_map().await;
    fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
    let digest = owner.active().digest.clone();
    let capture = dekopon_test_support::CaptureLayer::new();
    let recovered =
        || capture.events_where("dekopon_brokerd", &[("message", "broker.reload.recovered")]);
    async {
        for _ in 0..3 {
            assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Refused));
        }
        assert_eq!(owner.active().digest, digest);
        assert!(recovered().is_empty());
        write_owner_only(&key, &[b"\n".as_slice(), GITHUB_APP_KEY].concat());
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Applied));
        assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
    let refused = capture.events_where("dekopon_brokerd", &[("message", "broker.reload.refused")]);
    assert_eq!(refused.len(), 1);
    assert_eq!(
        refused[0].field("active_generation.digest"),
        Some(digest.as_str())
    );
    let rejected = refused[0].field("rejected_generation.digest").unwrap();
    assert_eq!(rejected.len(), 64);
    assert!(rejected.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let recovered = recovered();
    assert_eq!(recovered.len(), 1);
    assert_eq!(
        recovered[0].field("generation.digest"),
        Some(digest.as_str())
    );
    assert_eq!(
        recovered[0].field("rejected_generation.digest"),
        Some(rejected)
    );
    let error = refused[0].field("error").expect("refusal reason");
    assert!(
        error.contains(&format!(
            "drn:secret:github/app privateKey {} is not trusted input (insecure-mode)",
            key.display()
        )),
        "{error}"
    );
    assert!(error.contains("has mode 0644"), "{error}");
    assert!(!error.contains("PRIVATE KEY"), "{error}");
}

fn enable_managed_oauth(broker: &ManagedBroker) -> std::path::PathBuf {
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["secretMapPath"] = json!("bindings.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["a.example.test"],
        "allowedMethods": ["GET"], "maxRequests": 1,
        "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&broker.config(), &document);
    broker.directory.path().join("bindings.yaml")
}

fn managed_oauth_map(record: &Path, revision: &str, name: &str) -> String {
    format!(
        "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: {revision}\nsecrets:\n  - drn: drn:secret:oauth/{name}\n    source: {{ kind: oauth2Refresh, recordPath: {}, tokenEndpoint: https://auth.example.test/token, clientId: public-client-id }}\n    destinations: [a.example.test]\n    bindings:\n      - id: api-token\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [a.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
        record.display()
    )
}

const SEALED_OAUTH_RECORD: &[u8] =
    br#"{"version":2,"state":"sealed","since":10,"cause":"reauthorization-required"}"#;

#[tokio::test]
async fn a_malformed_oauth_record_is_reported_at_boot_and_per_real_change_not_per_poll() {
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::prelude::*;

    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let record = broker
        .directory
        .path()
        .canonicalize()
        .unwrap()
        .join("record.json");
    write_owner_only(&record, b"{\"state\":");
    let bindings = enable_managed_oauth(&broker);
    let map = |revision: &str| managed_oauth_map(&record, revision, "one");
    write_owner_only(&bindings, map("one").as_bytes());
    let capture = dekopon_test_support::CaptureLayer::new();
    let reported = || {
        capture
            .events_where(
                "dekopon_brokerd",
                &[("message", "broker.credential.record.invalid")],
            )
            .len()
    };
    let recoveries = || {
        capture.events_where(
            "dekopon_brokerd",
            &[("message", "broker.credential.record.recovered")],
        )
    };
    async {
        let (active, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
        assert!(report.problems.is_empty(), "{report:?}");
        assert_eq!(reported(), 1, "boot reports the record");
        let owner = super::Coordination::new(broker.config(), active.unwrap());
        let digest = owner.active().digest.clone();
        for _ in 0..2 {
            assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
        }
        assert_eq!(reported(), 1, "an unchanged poll does not inspect");
        write_owner_only(&bindings, map("two").as_bytes());
        let (next, outcome) = reloaded(&owner).await;
        assert_eq!(outcome, Reload::Applied);
        assert_eq!(reloaded(&owner).await, (next.clone(), Reload::Unchanged));
        assert_eq!(reported(), 2, "an applied change reports once");
        assert!(recoveries().is_empty());

        fs::remove_file(&record).unwrap();
        write_owner_only(&bindings, map("three").as_bytes());
        let (_, outcome) = reloaded(&owner).await;
        assert_eq!(outcome, Reload::Applied);
        assert!(
            recoveries().is_empty(),
            "a missing record is not a valid record"
        );

        write_owner_only(&record, SEALED_OAUTH_RECORD);
        write_owner_only(&bindings, map("four").as_bytes());
        let (repaired, outcome) = reloaded(&owner).await;
        assert_eq!(outcome, Reload::Applied);
        let recovered = recoveries();
        assert_eq!(recovered.len(), 1);
        assert_eq!(
            recovered[0].field("generation.digest"),
            Some(repaired.as_str())
        );
        let record_digest: String = Sha256::digest("drn:secret:oauth/one")
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            recovered[0].field("credential.digest"),
            Some(record_digest.as_str())
        );

        write_owner_only(&bindings, map("five").as_bytes());
        let (_, outcome) = reloaded(&owner).await;
        assert_eq!(outcome, Reload::Applied);
        assert_eq!(recoveries().len(), 1);
    }
    .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
    .await;
}

#[tokio::test]
async fn an_unchanged_poll_keeps_the_active_generation_without_preparing_a_broker() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let (_broker, key, owner) = generation_with_github_app_map().await;
    let reads = super::private_read_witness::TrackedRead::new(&key);
    let prepares = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&prepares);
    let active = owner.active();
    let digest = active.digest.clone();
    super::BEFORE_BROKER_PREPARE
        .scope(
            Arc::new(move || {
                counter.fetch_add(1, Ordering::SeqCst);
            }),
            async {
                for _ in 0..2 {
                    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
                }
                assert_eq!(prepares.load(Ordering::SeqCst), 0);
                assert_eq!(reads.count(), 2, "one trusted private read per poll");
                assert!(Arc::ptr_eq(&owner.active(), &active));
                write_owner_only(&key, &[b"\n".as_slice(), GITHUB_APP_KEY].concat());
                assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Applied));
                assert_eq!(prepares.load(Ordering::SeqCst), 1);
            },
        )
        .await;
}

#[tokio::test]
async fn same_byte_unmanaged_provider_made_writable_refuses_instead_of_answering_active() {
    let fixture = ResidentFixture::boot().await;
    let digest = fixture.active.digest.clone();
    let provider = fixture.root.path().join("cli-probe.wasm");
    let owner = super::Coordination::new(fixture.path.clone(), fixture.active);
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    fs::set_permissions(&provider, fs::Permissions::from_mode(0o666)).unwrap();
    let (refused, report) =
        super::load_candidate(&fixture.path, super::Mode::Reload(&owner.active())).await;
    assert!(refused.is_none());
    assert!(
        report.problems.iter().any(|problem| matches!(
            problem,
            super::BrokerdError::Socket(socket::SocketError::InsecureFile { .. })
        )),
        "{report:?}"
    );
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Refused));
    fs::set_permissions(&provider, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
}

#[tokio::test]
async fn a_fragment_edit_after_unchanged_polls_applies() {
    let uid = current_uid();
    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).unwrap();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    let mut host = attested_document(uid);
    let object = host.as_object_mut().unwrap();
    let principals = object.remove("principals").unwrap();
    object.remove("capabilities");
    object.remove("policiesPath");
    object.insert("providers".to_owned(), json!(["../cli-probe.wasm"]));
    object.insert(
        "identities".to_owned(),
        json!([{
            "uid": uid,
            "principal": "dekopon-gatewayd",
            "actor": {"type": "service", "principal": "dekopon-gatewayd"},
            "attestor": {}
        }]),
    );
    write_config(&directory.join("host.yaml"), &host);
    write_config(
        &directory.join("people.yaml"),
        &json!({"apiVersion": config::CONFIG_API_VERSION, "principals": principals}),
    );
    let mut probe = json!({
        "apiVersion": config::CONFIG_API_VERSION,
        "capabilities": probe_capabilities()
    });
    write_config(&directory.join("probe.yaml"), &probe);
    write_owner_only(&directory.join("probe.cedar"), POLICIES.as_bytes());
    let (active, report) = candidate_or_refusal(&directory, super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let owner = super::Coordination::new(directory.clone(), active.expect("fragment boot"));
    let digest = owner.active().digest.clone();
    assert_eq!(reloaded(&owner).await, (digest.clone(), Reload::Unchanged));
    probe["capabilities"]["cli-probe"]["constraints"]["timeoutMs"] = json!(20_000);
    write_config(&directory.join("probe.yaml"), &probe);
    let (next, outcome) = reloaded(&owner).await;
    assert_eq!(outcome, Reload::Applied);
    assert_ne!(next, digest);
    assert_eq!(reloaded(&owner).await, (next.clone(), Reload::Unchanged));
}

#[tokio::test]
async fn unchanged_poll_reads_the_private_file_once_before_answering_active() {
    let (_broker, key, owner) = generation_with_github_app_map().await;
    let tracked = super::private_read_witness::TrackedRead::new(&key);
    let digest = owner.active().digest.clone();
    let polled = reloaded(&owner).await;
    assert_eq!(tracked.count(), 1, "one validated private read per poll");
    assert_eq!(polled, (digest, Reload::Unchanged));
}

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
async fn preparation_uses_the_validated_private_read_for_runtime_and_digest() {
    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let bindings = broker.directory.path().join("bindings.yaml");
    let secret = broker.directory.path().join("token");
    write_owner_only(&secret, b"fixture-token");
    let map = |host: &str| {
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:api/token\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [{host}]\n    bindings:\n      - id: api-token\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [{host}]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            secret.display()
        )
    };
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["secretMapPath"] = json!("bindings.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["a.example.test", "b.example.test"],
        "allowedMethods": ["GET"], "maxRequests": 1,
        "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&broker.config(), &document);
    write_owner_only(&bindings, map("a.example.test").as_bytes());
    let binding_reads = super::private_read_witness::TrackedRead::new(&bindings);
    let (active, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert_eq!(binding_reads.count(), 1, "boot secret map read once");
    let active = active.unwrap();
    let mut observed = active.snapshot.clone();
    observed
        .record_authority_references(Some(&binding_reads.last_bytes()))
        .unwrap();
    assert_eq!(
        active.digest,
        observed.digest().unwrap(),
        "boot reference digest comes from runtime input"
    );
    binding_reads.reset();
    let owner = super::Coordination::new(broker.config(), active);
    let old = owner.active().digest.clone();
    write_owner_only(&bindings, map("b.example.test").as_bytes());
    let hook: std::sync::Arc<dyn Fn() + Send + Sync> = std::sync::Arc::new(move || {
        write_owner_only(&bindings, b"not-a-secret-map");
    });
    let (digest, outcome) = super::AFTER_PRIVATE_READ
        .scope(hook, reloaded(&owner))
        .await;
    assert_eq!(outcome, Reload::Applied);
    assert_eq!(binding_reads.count(), 1, "reload secret map read once");
    let mut observed = owner.active().snapshot.clone();
    observed
        .record_authority_references(Some(&binding_reads.last_bytes()))
        .unwrap();
    assert_eq!(
        digest,
        observed.digest().unwrap(),
        "reloaded digest comes from runtime input"
    );
    assert_ne!(digest, old);
    assert_eq!(reloaded(&owner).await, (digest, Reload::Refused));
}

#[tokio::test]
async fn secret_map_reference_edits_change_digest_but_reordering_does_not() {
    let root = tempfile::tempdir().unwrap();
    let bindings = root.path().join("bindings.yaml");
    let map = |destination: &str| {
        format!("secrets:\n  - drn: example\n    bindings:\n      - destination: {destination}\n")
    };
    write_owner_only(&bindings, map("first").as_bytes());
    let snapshot = || {
        let mut snapshot = super::config::ConfigSnapshot::default();
        snapshot
            .record_authority_references(Some(&std::fs::read(&bindings).unwrap()))
            .unwrap();
        snapshot.digest().unwrap()
    };
    let initial = snapshot();
    write_owner_only(&bindings, map("second").as_bytes());
    let binding = snapshot();
    assert_ne!(initial, binding);
    write_owner_only(
        &bindings,
        b"secrets:\n  - bindings:\n      - destination: second\n    drn: example\n",
    );
    assert_eq!(binding, snapshot());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_serve_activates_the_edited_configuration() {
    use dekopon_broker_protocol::{BrokerClient, FrameLimits, GenerationOutcome};
    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let first = broker.serve(std::future::pending());
    broker.ready(&first).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let (old, GenerationOutcome::Active) =
        digest_outcome(client.observe_generation().await.unwrap())
    else {
        panic!("first serve has an active generation");
    };
    first.abort();
    first.await.unwrap_err();
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (expected, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let expected = expected.unwrap().digest;
    let second = broker.serve(std::future::pending());
    broker.ready(&second).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let (active, outcome) = digest_outcome(client.observe_generation().await.unwrap());
    assert_eq!(outcome, GenerationOutcome::Active);
    assert_ne!(active, old);
    assert_eq!(
        active, expected,
        "second serve activates the edited candidate"
    );
    second.abort();
    second.await.unwrap_err();
}

pub(super) fn generation_invocation(
    id: &str,
    piped: bool,
) -> dekopon_broker_protocol::InvocationRequest {
    use dekopon_broker_protocol::InvocationRequest;
    InvocationRequest {
        id: id.parse().unwrap(),
        capability: "cli-probe.upper".parse().unwrap(),
        trace_parent: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
            .parse()
            .unwrap(),
        memory: None,
        secret_use: None,
        input: json!({"text": "hello", "piped": piped}),
    }
}

thread_local! {
    pub(super) static READ_ONLY_MOUNT: std::cell::RefCell<Option<std::path::PathBuf>> = const { std::cell::RefCell::new(None) };
}

#[tokio::test]
async fn projected_grants_change_on_one_live_broker_and_a_bad_edit_keeps_the_last_policy() {
    use std::os::unix::fs::symlink;

    use dekopon_broker_protocol::{Attestation, BrokerClient, FrameLimits};
    use tracing_subscriber::prelude::*;

    let fixture = ManagedBroker::gateway();
    fixture.publish_lock('1');
    let root = fixture.directory.path().join("broker.d");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o777)).unwrap();
    let mut host: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
    let peers = host.as_object_mut().unwrap().remove("identities").unwrap();
    host.as_object_mut().unwrap().remove("policiesPath");
    host["socketPath"] = json!("../broker.sock");
    host["providerSet"] = json!({"lockPath": "../providers.lock.yaml", "storePath": "../store"});
    let policy = fs::read_to_string(fixture.directory.path().join("policies.cedar")).unwrap();
    let (prompt, grant) = policy.split_at(policy.find("@id(\"chat-agent-upper\")").unwrap());
    let publish = |name: &str, extra: &[(&str, &str)]| {
        let generation = root.join(name);
        fs::create_dir(&generation).unwrap();
        write_config(&generation.join("host.yaml"), &host);
        write_config(
            &generation.join("peers@chart.yaml"),
            &json!({"apiVersion": config::CONFIG_API_VERSION, "identities": peers}),
        );
        fs::write(generation.join("prompt.cedar"), prompt).unwrap();
        for (key, body) in extra {
            fs::write(generation.join(key), body).unwrap();
        }
        symlink(name, root.join("..data_tmp")).unwrap();
        fs::rename(root.join("..data_tmp"), root.join("..data")).unwrap();
        for entry in fs::read_dir(&generation).unwrap() {
            let key = entry.unwrap().file_name();
            fs::set_permissions(generation.join(&key), fs::Permissions::from_mode(0o444)).unwrap();
            if !root.join(&key).is_symlink() {
                symlink(Path::new("..data").join(&key), root.join(key)).unwrap();
            }
        }
        for entry in fs::read_dir(&root).unwrap() {
            let path = entry.unwrap().path();
            if path.is_symlink() && !path.exists() {
                fs::remove_file(path).unwrap();
            }
        }
    };

    publish("..initial", &[(".disabled.cedar", grant)]);
    assert!(matches!(
        config::load(&root, current_uid()).await,
        Err(config::ConfigError::Projection(
            dekopon_core::projection::ProjectionError::Untrusted { .. }
        ))
    ));
    READ_ONLY_MOUNT.set(Some(root.clone()));
    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(super::serve(
        root.clone(),
        async { stopped.await.unwrap() },
        super::ShutdownDeadline::default(),
        LOCK_POLL,
    ));
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let granted = async || {
        let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
        let surface = client.session_surface(Some(claim)).await.unwrap();
        surface
            .capabilities
            .iter()
            .any(|item| item.capability.id.as_str() == "cli-probe.upper")
    };
    let polled = async |want: bool| {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while granted().await != want {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the broker applies its own edit");
    };
    let refused_for = |reason: &str| {
        capture
            .events_where("dekopon_brokerd", &[("message", "broker.reload.refused")])
            .iter()
            .any(|event| event.field("error") == Some(reason))
    };

    assert!(!granted().await);
    publish("..added", &[("grant.cedar", grant)]);
    polled(true).await;
    publish(
        "..removed",
        &[
            (".disabled.cedar", grant),
            (".disabled.yaml", "socketPath: /elsewhere.sock"),
            ("README", "notes"),
        ],
    );
    polled(false).await;

    let active = client.observe_generation().await.unwrap().digest;
    for (name, key, body, reason) in [
        (
            "..collision",
            "peers.yaml",
            "{}",
            "broker configuration is invalid: peers.yaml collides with the chart-rendered identities. Rename it or set broker.configDirectory.peers=false",
        ),
        (
            "..resident",
            "limits.yaml",
            "serverLimits: {maxConnections: 12}",
            r#"broker configuration changed restart-required categories: ["serverLimits"]"#,
        ),
        (
            "..invalid-policy",
            "bad.cedar",
            "permit(principal, action, resource);",
            "policy policy0 has no @id annotation; every statement needs one so audit records name it stably",
        ),
        (
            "..broken",
            "bad.yaml",
            "strict: \"open\n",
            "broker configuration is invalid: broker configuration in bad.yaml, line 2, column 1: not strict valid YAML/JSON",
        ),
    ] {
        publish(name, &[("grant.cedar", grant), (key, body)]);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !refused_for(reason) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{name} is refused with its reason"));
        assert_eq!(client.observe_generation().await.unwrap().digest, active);
        assert!(!granted().await);
    }
    publish("..repaired", &[("grant.cedar", grant)]);
    polled(true).await;
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
    READ_ONLY_MOUNT.set(None);
}

#[tokio::test]
async fn a_refused_live_edit_names_what_boot_names_and_the_old_settings_keep_serving() {
    use dekopon_broker_protocol::{Attestation, BrokerClient, FrameLimits};
    use tracing_subscriber::prelude::*;

    let broker = ManagedBroker::gateway();
    broker.publish_lock('1');
    let token = broker.directory.path().join("token");
    write_owner_only(&token, b"fixture-token");
    let policy_path = broker.directory.path().join("policies.cedar");
    let map_path = broker.directory.path().join("secret-map.yaml");
    let policy = |secret: &str| {
        format!(
            r#"@id("support-may-pick-audit")
            permit(principal, action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"{secret}");"#
        )
    };
    let map = |capability: &str| {
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:tracker/audit\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [api.example.test]\n    bindings:\n      - id: tracker-support\n        capabilities: [{capability}]\n        sink: httpBearer\n        allowedHosts: [api.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            token.display()
        )
    };
    let good_policy = format!(
        "{}\n{}",
        fs::read_to_string(&policy_path).unwrap(),
        policy("drn:secret:tracker/audit")
    );
    let good_map = map("cli-probe.upper");
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["secretMapPath"] = json!("secret-map.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["api.example.test"],
        "allowedMethods": ["GET"], "maxRequests": 1,
        "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    write_config(&broker.config(), &document);
    write_owner_only(&policy_path, good_policy.as_bytes());
    write_owner_only(&map_path, good_map.as_bytes());

    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = broker.serve(async { stopped.await.unwrap() });
    broker.ready(&task).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let active = client.observe_generation().await.unwrap().digest;
    let refused_for = |reason: &str| {
        capture
            .events_where("dekopon_brokerd", &[("message", "broker.reload.refused")])
            .iter()
            .any(|event| event.field("error") == Some(reason))
    };

    let misspelled_login = policy("drn:secret:tracker/adit");
    let misspelled_capability = map("curl.fetch");
    for (bad_policy, bad_map, reason) in [
        (
            misspelled_login.as_str(),
            good_map.as_str(),
            r#"policy support-may-pick-audit names undeclared secret "drn:secret:tracker/adit""#,
        ),
        (
            good_policy.as_str(),
            misspelled_capability.as_str(),
            r#"broker policy could not start: secret binding "tracker-support" names capability curl.fetch with no constraint set"#,
        ),
    ] {
        write_owner_only(&policy_path, bad_policy.as_bytes());
        write_owner_only(&map_path, bad_map.as_bytes());
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !refused_for(reason) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the broker refuses its own edit: {reason}"));
        assert_eq!(client.observe_generation().await.unwrap().digest, active);
        let (_, boot) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
        assert!(
            matches!(boot.problems.as_slice(), [problem]
                if dekopon_core::error_chain(problem).ends_with(reason)),
            "{boot:?}"
        );
        let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
        let surface = client.session_surface(Some(claim)).await.unwrap();
        assert!(
            surface
                .capabilities
                .iter()
                .any(|item| item.capability.id.as_str() == "cli-probe.upper")
        );
    }
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
}

#[test]
fn a_reload_shows_only_the_position_of_policy_text_cedar_cannot_parse() {
    let sentinel = "private_policy_sentinel";
    let source = dekopon_broker::PolicyBuildError::Parse {
        messages: vec![format!("unexpected token `{sentinel}`")],
        offsets: vec![7],
    };
    assert_eq!(
        super::reload_entries(&super::BrokerdError::Policy { path: None, source }),
        ["policy source could not be parsed (byte offsets 7)"]
    );
}

#[tokio::test]
async fn captured_old_broker_leg_retains_its_grant_after_new_policy_activates() {
    use dekopon_broker_protocol::{
        Attestation, BrokerClient, FrameLimits, GenerationOutcome, InvocationOutcome, InvokeAssets,
        Streams,
    };
    use tracing_subscriber::prelude::*;

    let fixture = ManagedBroker::gateway();
    fixture.publish_lock('1');
    let (active, report) = candidate_or_refusal(&fixture.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.unwrap();
    let old_policy = active.ready.broker.policy_digest().to_owned();
    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(super::serve(
        fixture.config(),
        async {
            stopped.await.unwrap();
        },
        super::ShutdownDeadline::default(),
        LOCK_POLL,
    ));
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let (old_digest, outcome) = digest_outcome(client.observe_generation().await.unwrap());
    assert_eq!(outcome, GenerationOutcome::Active);
    let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
    let (stdin, mut feeder) = std::os::unix::net::UnixStream::pair().unwrap();
    let (stdout, mut receiver) = std::os::unix::net::UnixStream::pair().unwrap();
    let old_client = client.clone();
    let old_leg = tokio::spawn(async move {
        old_client
            .invoke(
                Some(claim.clone()),
                generation_invocation("leg-old", true),
                InvokeAssets {
                    streams: Some(Streams {
                        stdin: Some(stdin.into()),
                        stdout: stdout.into(),
                    }),
                    ..Default::default()
                },
                async |_upcall| unreachable!(),
            )
            .await
            .unwrap()
            .result
            .outcome
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while capture
            .events_where(
                "dekopon_broker::audit",
                &[
                    ("audit.event", "broker.decision"),
                    ("invocation.id", "leg-old"),
                    ("decision.allowed", "true"),
                ],
            )
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!old_leg.is_finished());
    write_owner_only(
        &fixture.directory.path().join("policies.cedar"),
        POLICIES
            .split("@id(\"chat-agent-upper\")")
            .next()
            .unwrap()
            .replace(
                "context.via == \"gateway\"",
                "context.via == \"dekopon-gatewayd\"",
            )
            .as_bytes(),
    );
    let (next, report) =
        candidate_or_refusal(&fixture.config(), super::Mode::Reload(&active)).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let digest = next.unwrap().digest;
    assert_eq!(polled_past(&client, &old_digest).await, digest);
    let denied = client
        .invoke(
            Some(Attestation::for_subject(
                slack_subjects(),
                "chat-agent".parse().unwrap(),
            )),
            generation_invocation("leg-new", false),
            InvokeAssets::default(),
            async |_upcall| unreachable!(),
        )
        .await
        .unwrap();
    assert_eq!(denied.result.outcome, InvocationOutcome::Denied);
    std::io::Write::write_all(&mut feeder, b"hello").unwrap();
    drop(feeder);
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(10), old_leg)
            .await
            .unwrap()
            .unwrap(),
        InvocationOutcome::Succeeded
    );
    let old_decision = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.decision"),
            ("invocation.id", "leg-old"),
        ],
    );
    assert_eq!(
        old_decision[0].field("policy.digest"),
        Some(old_policy.as_str())
    );
    let new_decision = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.decision"),
            ("invocation.id", "leg-new"),
        ],
    );
    assert_ne!(
        new_decision[0].field("policy.digest"),
        Some(old_policy.as_str())
    );
    let mut output = Vec::new();
    std::io::Read::read_to_end(&mut receiver, &mut output).unwrap();
    assert_eq!(output, b"{\"text\":\"HELLOHELLO\"}\n");
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
}

#[tokio::test]
async fn github_login_edits_leave_tools_and_broker_decisions_unchanged() {
    use dekopon_broker_protocol::{
        Attestation, BrokerClient, ClientError, FrameLimits, InvocationOutcome, InvokeAssets,
        SessionRefusal, Streams,
    };
    let fixture = ManagedBroker::gateway();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
    document["principals"]["bob"] = json!({
        "subjects": ["drn:slack:user:t0123abc:ubob"], "githubLogin": "bob-dev"
    });
    write_config(&fixture.config(), &document);
    fixture.publish_lock('1');
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = fixture.serve(async { stopped.await.unwrap() });
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
    let baseline = client.session_surface(Some(claim.clone())).await.unwrap();
    let speaker = baseline.participant.as_ref().unwrap();
    assert_eq!(speaker.github_login, None);
    assert_eq!(baseline.capabilities.len(), 1);
    assert_eq!(
        baseline.capabilities[0].capability.id.as_str(),
        "cli-probe.upper"
    );
    for (index, login) in [None, Some("alice-dev"), Some("Alice-New"), None]
        .into_iter()
        .enumerate()
    {
        if index != 0 {
            let entry = &mut document["principals"][speaker.principal.as_str()];
            if let Some(login) = login {
                entry["githubLogin"] = json!(login);
            } else {
                entry.as_object_mut().unwrap().remove("githubLogin");
            }
            let old = client.observe_generation().await.unwrap().digest;
            write_config(&fixture.config(), &document);
            polled_past(&client, &old).await;
        }
        let mut surface = client.session_surface(Some(claim.clone())).await.unwrap();
        let actual = surface.participant.as_mut().unwrap().github_login.take();
        assert_eq!(actual.as_ref().map(|name| name.as_str()), login);
        assert_eq!(surface, baseline);
        let github = dekopon_core::AttestedSubject::github_user("alice-dev", 42).unwrap();
        assert!(matches!(
            client
                .session_surface(Some(Attestation::for_subject(github, claim.agent.clone())))
                .await,
            Err(ClientError::SessionRefused(SessionRefusal::UnmappedSubject))
        ));
        for (agent, outcome) in [
            ("chat-agent", InvocationOutcome::Succeeded),
            ("other-agent", InvocationOutcome::Denied),
        ] {
            let (stdout, _reader) = std::os::unix::net::UnixStream::pair().unwrap();
            let result = client
                .invoke(
                    Some(Attestation::for_subject(
                        slack_subjects(),
                        agent.parse().unwrap(),
                    )),
                    generation_invocation(&format!("login-{agent}-{index}"), false),
                    InvokeAssets {
                        streams: Some(Streams {
                            stdin: None,
                            stdout: stdout.into(),
                        }),
                        ..Default::default()
                    },
                    async |_upcall| unreachable!(),
                )
                .await
                .unwrap();
            assert_eq!(result.result.outcome, outcome);
        }
    }
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
}

#[tokio::test]
async fn peer_identity_edit_is_published_with_the_broker_generation() {
    use dekopon_broker_protocol::{
        Attestation, BrokerClient, ClientError, ERROR_UNAUTHENTICATED, FrameLimits,
        GenerationOutcome,
    };
    let fixture = ManagedBroker::gateway();
    fixture.publish_lock('1');
    let (active, report) = candidate_or_refusal(&fixture.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = fixture.serve(async {
        stopped.await.unwrap();
    });
    fixture.ready(&task).await;
    let client =
        BrokerClient::new(fixture.socket(), current_uid(), FrameLimits::default()).unwrap();
    let claim = Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap());
    client.session_surface(Some(claim.clone())).await.unwrap();
    let (old, GenerationOutcome::Active) =
        digest_outcome(client.observe_generation().await.unwrap())
    else {
        panic!("boot generation must be active");
    };
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
    document["identities"][0]["attestor"] = json!({"namespaces": ["drn:slack:*:other:*"]});
    write_config(&fixture.config(), &document);
    let (next, report) =
        candidate_or_refusal(&fixture.config(), super::Mode::Reload(&active.unwrap())).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let digest = next.unwrap().digest;
    assert_eq!(polled_past(&client, &old).await, digest);
    assert!(matches!(client.session_surface(Some(claim)).await,
        Err(ClientError::Remote { code, .. }) if code == ERROR_UNAUTHENTICATED));
    stop.send(()).unwrap();
    stopped_within(task).await.unwrap();
}

#[tokio::test]
async fn a_valid_policy_reload_prepares_with_an_active_storage_writer() {
    let fixture = ResidentFixture::boot().await;
    write_owner_only(
        &fixture.cedar,
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (prepared, report) =
        candidate_or_refusal(&fixture.path, super::Mode::Reload(&fixture.active)).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(
        prepared.is_some(),
        "valid policy edit must prepare alongside the active writer"
    );
    assert_eq!(fs::read(&fixture.live).unwrap(), b"active asset");
}

#[tokio::test]
async fn a_refused_policy_reload_keeps_the_live_asset() {
    use super::BrokerdError;
    use dekopon_broker::PolicyBuildError;
    let fixture = ResidentFixture::boot().await;
    write_owner_only(&fixture.cedar, b"not cedar");
    let (prepared, report) =
        candidate_or_refusal(&fixture.path, super::Mode::Reload(&fixture.active)).await;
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
    use super::BrokerdError;
    let mut fixture = ResidentFixture::boot().await;
    fixture.document["storage"]["rootPath"] = json!("other-storage");
    write_config(&fixture.path, &fixture.document);
    let (prepared, report) =
        candidate_or_refusal(&fixture.path, super::Mode::Reload(&fixture.active)).await;
    assert!(prepared.is_none());
    assert!(matches!(report.problems.as_slice(),
        [BrokerdError::RestartRequired { categories }] if categories == &["storage"]));
    assert!(!fixture.root.path().join("other-storage").exists());
}

#[tokio::test]
async fn check_distinguishes_an_unreadable_secret_map_from_an_unset_key() {
    let mut fixture = ResidentFixture::boot().await;
    let secret = "drn:secret:api/token";
    write_owner_only(&fixture.cedar, format!(
        r#"{POLICIES}
        @id("checkout-secret") permit(principal, action == Dekopon::Action::"secret.use", resource == Dekopon::Secret::"{secret}");"#
    ).as_bytes());
    let identity_digest = fixture.active.ready.identity_digest.clone();
    drop(fixture.active);
    for map in [Some("chart-mounted-secrets.yaml"), None] {
        match map {
            Some(path) => fixture.document["secretMapPath"] = json!(path),
            None => {
                fixture
                    .document
                    .as_object_mut()
                    .unwrap()
                    .remove("secretMapPath");
            }
        }
        write_config(&fixture.path, &fixture.document);
        let report = super::check(&fixture.path, None, None).await;
        assert!(report.policy_digest.is_none());
        assert_eq!(
            report.identity_digest.as_deref(),
            Some(identity_digest.as_str())
        );
        match map {
            Some(_) => {
                assert!(report.problems.is_empty(), "{report:?}");
                assert!(report.warnings.iter().any(|warning| matches!(warning,
                    super::StartupWarning::SecretRequired { policy, secret: required }
                        if policy == "checkout-secret" && required == secret)));
            }
            None => {
                let boot_report = candidate_or_refusal(&fixture.path, super::Mode::Boot)
                    .await
                    .1;
                for report in [report, boot_report] {
                    assert!(
                        matches!(report.problems.as_slice(),
                        [super::BrokerdError::Policy { source: dekopon_broker::PolicyBuildError::UnknownSecret { policy, secret: unknown }, .. }]
                            if policy == "checkout-secret" && unknown == secret),
                        "{report:?}"
                    );
                    assert!(!report.warnings.iter().any(|warning| matches!(
                        warning,
                        super::StartupWarning::SecretRequired { .. }
                    )));
                }
            }
        }
    }
}

#[tokio::test]
async fn check_and_boot_have_equal_digests_for_private_map_names_absent_from_policy() {
    let fixture = ResidentFixture::boot_with(|root, document| {
        document["secretMapPath"] = json!("bindings.yaml");
        document["agents"]["chat-agent"]["credentials"]["cli-probe"] =
            json!(["drn:secret:api/token"]);
        document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
            "allowedHosts": ["api.example.test"], "allowedMethods": ["GET"],
            "maxRequests": 1, "maxRequestBytes": 1024, "maxResponseBytes": 1024
        });
        write_owner_only(&root.join("token"), b"private-map-equality-fixture");
        write_owner_only(&root.join("bindings.yaml"), format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:api/token\n    source: {{ kind: secureFile, path: {} }}\n    destinations: [api.example.test]\n    bindings:\n      - id: api-token\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [api.example.test]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            root.join("token").display()
        ).as_bytes());
    }).await;
    let reads = super::private_read_witness::TrackedRead::new(&fixture.root.path().join("token"));
    let report = super::check(&fixture.path, None, None).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert_eq!(
        report.policy_digest.as_deref(),
        Some(fixture.active.ready.broker.policy_digest())
    );
    assert_eq!(
        report.identity_digest.as_deref(),
        Some(fixture.active.ready.identity_digest.as_str())
    );
    assert_eq!(reads.count(), 0, "check never opens the secret source");
}

#[tokio::test]
async fn materialized_check_reports_each_failed_secret_without_exposing_material() {
    use super::{BrokerdError, SecretMapError};

    let mut fixture = ResidentFixture::boot_with(|_, document| {
        document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
            "allowedHosts": ["api.example.test"], "allowedMethods": ["GET"],
            "maxRequests": 1, "maxRequestBytes": 1024, "maxResponseBytes": 1024
        });
    })
    .await;
    let missing = fixture.root.path().join("missing-token");
    let projected = fixture.root.path().join("token.json");
    let key = fixture.root.path().join("app.pem");
    let map = fixture.root.path().join("secret-map.yaml");
    let sentinel = "fixture-secret-material";
    write_owner_only(&projected, sentinel.as_bytes());
    write_owner_only(&key, sentinel.as_bytes());

    let binding = |id| {
        json!({
            "id": id,
            "capabilities": ["cli-probe.upper"],
            "sink": "httpBearer",
            "allowedHosts": ["api.example.test"],
            "allowedMethods": ["GET"],
            "allowedPaths": [{"match": "exact", "path": "/v1/thing"}]
        })
    };
    write_config(
        &map,
        &json!({
            "apiVersion": "dekopon.dev/secret-map/v1alpha1",
            "mapRevision": "test",
            "secrets": [
                {
                    "drn": "drn:secret:api/missing",
                    "source": {"kind": "secureFile", "path": missing},
                    "destinations": ["api.example.test"],
                    "bindings": [binding("missing")]
                },
                {
                    "drn": "drn:secret:api/projected",
                    "source": {"kind": "secureFile", "path": projected},
                    "projection": {"format": "json", "pointer": "/token"},
                    "destinations": ["api.example.test"],
                    "bindings": [binding("projected")]
                },
                {
                    "drn": "drn:secret:github/app",
                    "source": {
                        "kind": "githubApp", "appId": 1, "installationId": 2, "privateKey": key
                    },
                    "destinations": ["api.example.test"],
                    "bindings": [binding("app")]
                }
            ]
        }),
    );
    fixture.document["secretMapPath"] = json!(map);
    fixture.document["agents"]["chat-agent"]["credentials"]["cli-probe"] = json!({
        "pick": ["drn:secret:api/missing", "drn:secret:api/projected", "drn:secret:github/app"]
    });
    write_config(&fixture.path, &fixture.document);

    let flagless = super::check(&fixture.path, None, None).await;
    assert!(flagless.problems.is_empty(), "{flagless:?}");

    let report = super::check(super::CheckConfig::Materialized(&fixture.path), None, None).await;
    let expected = [
        ("drn:secret:api/missing", "secureFile", &missing),
        ("drn:secret:api/projected", "secureFile", &projected),
        ("drn:secret:github/app", "privateKey", &key),
    ];
    assert_eq!(report.problems.len(), expected.len(), "{report:?}");
    for (problem, (expected_drn, expected_field, expected_path)) in
        report.problems.iter().zip(expected)
    {
        let BrokerdError::Secrets(SecretMapError::Material {
            drn, field, path, ..
        }) = problem
        else {
            panic!("expected a material problem, got {problem:?}");
        };
        assert_eq!(
            (drn.as_str(), *field, path),
            (expected_drn, expected_field, expected_path)
        );
        assert!(!dekopon_core::error_chain(problem).contains(sentinel));
        assert!(!format!("{problem:?}").contains(sentinel));
    }
    assert!(report.policy_digest.is_some());
}

#[tokio::test]
async fn check_refuses_a_malformed_secret_map_and_passes_one_that_binds_the_listed_default() {
    use super::{BrokerdError, Mode};
    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = root.path().join("broker.yaml");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_owner_only(&root.path().join("policies.cedar"), POLICIES.as_bytes());
    let mut document = attested_document(current_uid());
    document["identities"].as_array_mut().unwrap().truncate(1);
    write_config(&path, &document);
    let (active, report) = candidate_or_refusal(&path, Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.unwrap();
    write_owner_only(&root.path().join("bad-secrets.yaml"), b"not-a-secret-map");
    document["secretMapPath"] = json!("bad-secrets.yaml");
    write_config(&path, &document);
    let checked = super::check(&path, None, None).await;
    assert!(
        matches!(checked.problems.as_slice(), [BrokerdError::Secrets(_)]),
        "{checked:?}"
    );
    for report in [
        candidate_or_refusal(&path, Mode::Boot).await.1,
        candidate_or_refusal(&path, Mode::Reload(&active)).await.1,
    ] {
        assert!(
            report
                .problems
                .iter()
                .any(|problem| matches!(problem, BrokerdError::Secrets(_)))
        );
    }

    write_owner_only(
        &root.path().join("valid-secrets.yaml"),
        format!(
            "apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets:\n  - drn: drn:secret:present\n    destinations: [api.example.com]\n    source: {{ kind: secureFile, path: {} }}\n    bindings:\n      - id: present\n        capabilities: [cli-probe.upper]\n        sink: httpBearer\n        allowedHosts: [api.example.com]\n        allowedMethods: [GET]\n        allowedPaths: [{{ match: exact, path: /v1/thing }}]\n",
            root.path().join("token").display()
        )
        .as_bytes(),
    );
    document["secretMapPath"] = json!("valid-secrets.yaml");
    document["capabilities"]["cli-probe"]["constraints"]["http"] = json!({
        "allowedHosts": ["api.example.com"], "allowedMethods": ["GET"],
        "maxRequests": 1, "maxRequestBytes": 1024, "maxResponseBytes": 1024
    });
    document["agents"] =
        json!({"chat-agent": {"credentials": {"cli-probe": ["drn:secret:present"]}}});
    write_config(&path, &document);
    let checked = super::check(&path, None, None).await;
    assert!(checked.problems.is_empty(), "{checked:?}");
}

#[tokio::test]
async fn check_refuses_an_empty_secret_map_with_the_problem_boot_reports() {
    use super::{BrokerdError, Mode, SecretMapError};
    let root = tempfile::tempdir().unwrap();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = root.path().join("broker.yaml");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm")).unwrap();
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_owner_only(&root.path().join("policies.cedar"), POLICIES.as_bytes());
    write_owner_only(
        &root.path().join("secrets.yaml"),
        b"apiVersion: dekopon.dev/secret-map/v1alpha1\nmapRevision: test\nsecrets: []\n",
    );
    let mut document = attested_document(current_uid());
    document["secretMapPath"] = json!("secrets.yaml");
    write_config(&path, &document);
    let report = super::check(&path, None, None).await;
    let [BrokerdError::Secrets(SecretMapError::Validation { problems: checked })] =
        report.problems.as_slice()
    else {
        panic!("{report:?}");
    };
    let (_, booted) = candidate_or_refusal(&path, Mode::Boot).await;
    assert!(
        booted.problems.iter().any(|problem| matches!(problem,
            BrokerdError::Secrets(SecretMapError::Validation { problems }) if problems == checked)),
        "{booted:?}"
    );
}

#[tokio::test]
async fn check_and_boot_refuse_request_shapes_from_the_same_policy_file() {
    use super::{BrokerdError, Mode};
    use dekopon_broker::PolicyBuildError;

    let root = tempfile::tempdir().expect("create configuration fixture");
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))
        .expect("private configuration directory");
    let config_path = root.path().join("broker.yaml");
    let mut document = attested_document(current_uid());
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm"))
        .expect("checked cli-probe component");
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_owner_only(
        &root.path().join("policies.cedar"),
        br#"@id("request-permit") permit(principal, action, resource)
            when { context.request.method == "POST" };
            @id("request-forbid") forbid(principal, action, resource)
            when { context.request has body };"#,
    );
    for strict in [true, false] {
        document["strict"] = json!(strict);
        write_config(&config_path, &document);
        for report in [
            super::check(&config_path, None, None).await,
            candidate_or_refusal(&config_path, Mode::Boot).await.1,
        ] {
            assert!(
                report.problems.iter().any(|problem| matches!(
                    problem,
                    BrokerdError::Policy {
                        source: PolicyBuildError::InvalidRequestShapes { policies },
                        ..
                    } if policies == &["request-forbid", "request-permit"]
                )),
                "{report:?}"
            );
        }
    }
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
    let assert_missing_http = |report: &super::CheckReport| {
        assert!(
            matches!(report.problems.as_slice(),
                [super::BrokerdError::Capabilities { problems }] if matches!(problems.as_slice(),
                    [super::capabilities::CapabilityProblem::MissingHttp { capability }]
                        if capability.as_str() == "http-probe.fetch"
                )
            ),
            "{report:?}"
        );
    };
    let check = || {
        super::check(
            &config,
            Some(super::CheckProviders {
                provider_set: provider_set.clone(),
                store: store.clone(),
                download_concurrency: super::DEFAULT_DOWNLOAD_CONCURRENCY,
                verification: super::ProviderVerification::Strict,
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
async fn boot_and_check_report_each_bad_file_limit_even_when_overridden() {
    let fixture = WorkflowFixture::new();
    let mut document = attested_document(current_uid());
    document["identities"].as_array_mut().unwrap().truncate(1);
    write_owner_only(
        &fixture._root.path().join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    let path = &fixture.config;
    document["capabilities"]["cli-probe"]["constraints"]["asset"] =
        json!({"attach": true, "maxFileBytes": 41943040});
    write_config(path, &document);
    let (active, report) = candidate_or_refusal(path, super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.unwrap();
    let provider = &mut document["capabilities"]["cli-probe"];
    provider["constraints"]["asset"] = json!({"attach": true, "maxFileBytes": 0});
    provider["capabilities"]["cli-probe.reverse"]["constraints"]["asset"] =
        json!({"attach": true, "maxFileBytes": -1});
    provider["capabilities"]["cli-probe.upper"]["constraints"]["asset"] =
        json!({"attach": true, "maxFileBytes": 41943041});
    write_config(path, &document);
    let (candidate, reload) = candidate_or_refusal(path, super::Mode::Reload(&active)).await;
    assert!(candidate.is_none());
    let (candidate, boot) = candidate_or_refusal(path, super::Mode::Boot).await;
    assert!(candidate.is_none());
    for report in [boot, reload, super::check(path, None, None).await] {
        let [super::BrokerdError::Capabilities { problems }] = report.problems.as_slice() else {
            panic!("{report:?}");
        };
        let invalid = [
            ("cli-probe", 0_i128),
            ("cli-probe.reverse", -1),
            ("cli-probe.upper", 41943041),
        ];
        assert_eq!(problems.len(), invalid.len());
        for (problem, (name, value)) in problems.iter().zip(invalid) {
            assert!(
                matches!(problem, super::capabilities::CapabilityProblem::InvalidFileBytes { source, .. }
                if *source == dekopon_capability::FileBytes::try_from(value).unwrap_err())
            );
            assert_eq!(
                problem.to_string(),
                format!(
                    "{name}: maxFileBytes takes 1 to 41943040, the most one call may write; got {value}"
                )
            );
        }
    }
}

#[tokio::test]
async fn check_names_the_command_and_the_original_constraint_line_in_files_and_fragments() {
    use super::{BrokerdError, capabilities::CapabilityProblem};
    use dekopon_broker::PolicyConstraintProblem;

    let fixture = WorkflowFixture::new();
    let root = fixture._root.path();
    let settings = r#"capabilities:
  cli-probe:
    constraints:
      timeoutMs: 0
    capabilities:
      cli-probe.reverse: {constraints: {timeoutMs: 500}}
      cli-probe.upper:
        constraints:
          secretUse:
            secret: drn:secret:example/login
            sink: httpBearer
            allowedHosts: []
            allowedMethods: []
            allowedPaths: []
            maxInjections: 1
            bindingId: login
"#;
    let mut host = attested_document(current_uid());
    host.as_object_mut()
        .expect("fixture config")
        .remove("capabilities");
    let single = format!(
        "{settings}{}",
        serde_yaml::to_string(&host).expect("fixture config")
    );
    write_owner_only(&fixture.config, single.as_bytes());
    write_owner_only(&root.join("policies.cedar"), POLICIES.as_bytes());
    let dir = root.join("broker.d");
    fs::create_dir(&dir).expect("private fixture directory");
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
        .expect("private fixture directory");
    host.as_object_mut()
        .expect("fixture config")
        .remove("policiesPath");
    host["providers"] = json!(["../cli-probe.wasm"]);
    write_config(&dir.join("host.yaml"), &host);
    let fragment = dir.join("limits.yaml");
    write_owner_only(&fragment, format!("# limits\n{settings}").as_bytes());
    write_owner_only(&dir.join("policy.cedar"), POLICIES.as_bytes());

    for (path, source, offset) in [(&fixture.config, &fixture.config, 0), (&dir, &fragment, 1)] {
        let report = super::check(path, None, None).await;
        let [BrokerdError::Capabilities { problems }] = report.problems.as_slice() else {
            panic!("{report:?}");
        };
        assert_eq!(
            *problems,
            [
                (PolicyConstraintProblem::ZeroTimeout, 4),
                (PolicyConstraintProblem::SecretUse, 9),
            ]
            .map(
                |(problem, line)| CapabilityProblem::InvalidPolicyConstraints {
                    capability: "cli-probe.upper".parse().expect("fixture capability"),
                    problem,
                    file: source.clone(),
                    line: Some(line + offset)
                }
            )
        );
    }
}

#[tokio::test]
async fn non_strict_check_refuses_undeclared_capabilities_but_warns_for_unloaded_providers() {
    use super::{BrokerdError, StartupWarning, capabilities::CapabilityProblem};

    let root = tempfile::tempdir().expect("create configuration fixture");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm"))
        .expect("checked cli-probe component");
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_owner_only(&root.path().join("policies.cedar"), POLICIES.as_bytes());
    let mut document = attested_document(current_uid());
    document["strict"] = json!(false);
    document["capabilities"]["cli-probe"]["capabilities"]["cli-probe.nonexistent"] = json!({});
    document["capabilities"]["absent"] = json!({"capabilities": {}});
    let config = root.path().join("broker.yaml");
    write_config(&config, &document);
    let report = super::check(&config, None, None).await;
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Capabilities { problems } if problems.iter().any(|problem| matches!(
            problem, CapabilityProblem::UnknownCapability { provider, capability }
                if provider.as_str() == "cli-probe" && capability.as_str() == "cli-probe.nonexistent"
        ))
    )), "{report:?}");
    assert!(
        report.warnings.iter().any(|warning| matches!(
            warning,
            StartupWarning::UnloadedCapability(CapabilityProblem::UnknownProvider { provider })
                if provider.as_str() == "absent"
        )),
        "{report:?}"
    );
}

#[tokio::test]
async fn check_passes_the_conditional_write_example_in_place() {
    let report = super::check(
        example_path("examples/conditional-write/broker.yaml"),
        None,
        None,
    )
    .await;
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| matches!(warning, super::StartupWarning::CredentialsUnchecked)),
        "the copied secret map is not in the checkout: {report:?}"
    );
    assert!(report.identity_digest.is_some());
    assert!(
        report.problems.is_empty(),
        "{:?}",
        report
            .problems
            .iter()
            .map(|problem| dekopon_core::error_chain(problem))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn check_reports_a_fragment_collision_an_unknown_group_and_a_missing_field_together() {
    use super::{BrokerdError, capabilities::CapabilityProblem};
    use dekopon_broker::PolicyBuildError;
    use dekopon_core::fragments::FragmentError;

    let uid = current_uid();
    let root = tempfile::tempdir().expect("create configuration fixture");
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).expect("create broker.d");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).expect("restrict broker.d");
    let component = fs::read(example_path("examples/providers/cli-probe-provider.wasm"))
        .expect("checked cli-probe component");
    write_owner_only(&root.path().join("cli-probe.wasm"), &component);
    write_config(
        &directory.join("host.yaml"),
        &json!({
            "apiVersion": config::CONFIG_API_VERSION,
            "socketPath": "../run/broker.sock",
            "providers": ["../cli-probe.wasm"],
            "identities": [{
                "uid": uid,
                "principal": "gateway",
                "actor": {"type": "service", "principal": "gateway"},
                "attestor": {"namespaces": ["drn:slack:*:t0123abc:*"]}
            }],
            "principals": {"cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz"]}}
        }),
    );
    write_config(
        &directory.join("probe.yaml"),
        &json!({
            "apiVersion": config::CONFIG_API_VERSION,
            "socketPath": "/elsewhere.sock",
            "capabilities": {"cli-probe": {"capabilities": {"cli-probe.upper": {}}}}
        }),
    );
    write_owner_only(
        &directory.join("probe.cedar"),
        format!(
            "{POLICIES}\n@id(\"strangers-upper\")\npermit(principal in Dekopon::Group::\"strangers\", \
             action == Dekopon::Action::\"cli-probe.upper\", resource);\n"
        )
        .as_bytes(),
    );

    let report = super::check(&directory, None, None).await;

    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Config(config::ConfigError::Fragments(FragmentError::Conflicts { conflicts }))
            if conflicts.iter().any(|conflict| conflict.key == "socketPath")
    )));
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Policy { source: PolicyBuildError::UnknownGroup { group, .. }, .. }
            if group == "strangers"
    )));
    assert!(report.problems.iter().any(|problem| matches!(
        problem,
        BrokerdError::Capabilities { problems }
            if problems.iter().any(|problem| matches!(
                problem,
                CapabilityProblem::MissingField { field: "timeoutMs", .. }
            ))
    )));
}

#[tokio::test]
async fn check_keeps_going_past_a_collision_and_names_the_stage_it_could_not_run() {
    use super::{BrokerdError, Stage, StartupWarning};
    use dekopon_core::fragments::FragmentError;

    let root = tempfile::tempdir().expect("create configuration fixture");
    let directory = root.path().join("broker.d");
    fs::create_dir(&directory).expect("create broker.d");
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).expect("restrict broker.d");
    write_config(
        &directory.join("host.yaml"),
        &json!({
            "apiVersion": config::CONFIG_API_VERSION,
            "socketPath": "../run/broker.sock",
            "providerSet": {"lockPath": "../providers.lock.yaml", "storePath": "../store"}
        }),
    );
    write_config(
        &directory.join("other.yaml"),
        &json!({"apiVersion": config::CONFIG_API_VERSION, "socketPath": "/elsewhere.sock"}),
    );

    let report = super::check(&directory, None, None).await;

    assert!(
        matches!(
            report.problems.as_slice(),
            [
                BrokerdError::Config(config::ConfigError::Fragments(
                    FragmentError::Conflicts { .. }
                )),
                BrokerdError::ProviderSetRequired,
            ]
        ),
        "{:?}",
        report.problems
    );
    assert!(report.warnings.iter().any(|warning| matches!(
        warning,
        StartupWarning::Skipped {
            stage: Stage::Providers
        }
    )));

    let materialized = super::check(super::CheckConfig::Materialized(&directory), None, None).await;
    assert!(matches!(
        materialized.problems.as_slice(),
        [
            BrokerdError::Config(config::ConfigError::Fragments(
                FragmentError::Conflicts { .. }
            )),
            BrokerdError::ProviderSetRequired,
            BrokerdError::CheckSkipped {
                stage: Stage::Providers
            },
        ]
    ));
    assert!(
        !materialized
            .warnings
            .iter()
            .any(|warning| matches!(warning, StartupWarning::Skipped { .. }))
    );
}

#[tokio::test]
async fn check_binds_no_socket_and_reports_the_digests_boot_serves() {
    use super::StartupWarning;

    let directory = tempfile::tempdir().expect("create configuration fixture");
    let example = example_path("examples/conditional-write");
    let mut document = serde_yaml::from_str::<serde_json::Value>(
        &fs::read_to_string(example.join("broker.yaml")).expect("example broker.yaml"),
    )
    .expect("example decodes");
    let socket = directory.path().join("run/broker.sock");
    let secret_map = directory.path().join("secret-map.yaml");
    document["identities"][0]["uid"] = json!(current_uid());
    document["socketPath"] = json!(socket);
    document["secretMapPath"] = json!(secret_map);
    document["providers"] =
        json!([
            fs::canonicalize(example_path("examples/providers/http-probe-provider.wasm"))
                .expect("checked http-probe component")
        ]);
    let path = directory.path().join("broker.yaml");
    write_config(&path, &document);
    write_owner_only(
        &directory.path().join("policies.cedar"),
        &fs::read(example.join("policies.cedar")).expect("example policies"),
    );

    let unread = super::check(&path, None, None).await;
    assert!(unread.problems.is_empty(), "{:?}", unread.problems);
    assert!(
        unread
            .warnings
            .iter()
            .any(|warning| matches!(warning, StartupWarning::CredentialsUnchecked))
    );
    let materialized = super::check(super::CheckConfig::Materialized(&path), None, None).await;
    assert!(matches!(
        materialized.problems.as_slice(),
        [
            super::BrokerdError::Secrets(super::SecretMapError::Read { path, .. }),
            super::BrokerdError::CheckSkipped { stage: super::Stage::Providers },
        ] if path == &secret_map
    ));
    assert!(
        !materialized
            .warnings
            .iter()
            .any(|warning| matches!(warning, StartupWarning::CredentialsUnchecked))
    );

    write_owner_only(
        &secret_map,
        fs::read_to_string(example.join("secret-map.yaml.example"))
            .expect("example secret map")
            .replace(
                "/home/you/.config/dekopon/api-token",
                &directory.path().join("api-token").display().to_string(),
            )
            .as_bytes(),
    );

    let report = super::check(&path, None, None).await;

    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert!(
        !report
            .warnings
            .iter()
            .any(|warning| matches!(warning, StartupWarning::CredentialsUnchecked)),
        "{:?}",
        report.warnings
    );
    assert!(!socket.parent().expect("socket parent").exists());
    fs::create_dir(socket.parent().expect("socket parent")).expect("private socket parent");
    fs::set_permissions(
        socket.parent().expect("socket parent"),
        fs::Permissions::from_mode(0o700),
    )
    .expect("restrict socket parent");
    let (candidate, boot_report) = candidate_or_refusal(&path, super::Mode::Boot).await;
    assert!(boot_report.problems.is_empty(), "{boot_report:?}");
    let candidate = candidate.expect("serving conditional-write configuration");
    assert_eq!(
        report.policy_digest.as_deref(),
        Some(candidate.ready.broker.policy_digest())
    );
    assert_eq!(
        report.identity_digest.as_deref(),
        Some(candidate.ready.identity_digest.as_str())
    );
}

fn serve_notes(root: &Path, document: &mut serde_json::Value) {
    write_owner_only(
        &root.join("storage-probe.wasm"),
        &fs::read(example_path(
            "examples/providers/storage-probe-provider.wasm",
        ))
        .unwrap(),
    );
    document["providers"] = json!(["storage-probe.wasm"]);
    let storage = |access| json!({"storage": {"interface": "durable-files", "access": access, "scope": "memory"}});
    document["capabilities"] = json!({"storage-probe": {
        "constraints": {"timeoutMs": 30_000},
        "capabilities": {
            "storage-probe.read-note": {"constraints": storage("read-only")},
            "storage-probe.write-note": {"constraints": storage("read-write")}
        }
    }});
}

#[tokio::test]
async fn check_requires_the_listed_commands_storage_interface_after_overrides() {
    use super::{BrokerdError, capabilities::CapabilityProblem};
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
        let report = super::check(&fixture.config, None, None).await;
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
    let report = super::check(&fixture.config, None, None).await;
    assert!(report.problems.is_empty(), "{report:?}");
}

fn note_claim() -> dekopon_broker_protocol::Attestation {
    use dekopon_broker_protocol::{
        Attestation, ChatScopeClaim, ChatTransportKind, Conversation, ConversationKind, Trigger,
    };
    Attestation::for_chat(
        dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u9xyz".parse().unwrap())
            .unwrap(),
        "chat-agent".parse().unwrap(),
        ChatScopeClaim {
            level: None,
            participant: None,
            github: None,
            transport: "example-slack".parse().unwrap(),
            kind: ChatTransportKind::Slack,
            conversation: Conversation {
                kind: ConversationKind::DirectMessage,
                container: Some("t0123abc".to_owned()),
                id: "d0123abc".to_owned(),
                thread: None,
            },
            trigger: Trigger::Message,
            delivery: None,
        },
    )
}

async fn run_note(
    client: &dekopon_broker_protocol::BrokerClient,
    claim: &dekopon_broker_protocol::Attestation,
    argv: &[&str],
) -> (dekopon_broker_protocol::RunOutcome, String) {
    use dekopon_broker_protocol::{Arg, InvokeAssets, RunRequest, Streams};
    use std::io::Read as _;

    let (mut reader, stdout) = std::os::unix::net::UnixStream::pair().unwrap();
    let ran = client
        .run(
            Some(claim.clone()),
            RunRequest {
                invocation: argv.join("-").replace("--", "").parse().unwrap(),
                trace_parent: "00-0000000000000000000000000000f1c7-00000000000000f1-00"
                    .parse()
                    .unwrap(),
                word: "storageprobe".to_owned(),
                argv: argv
                    .iter()
                    .map(|arg| Arg::Text((*arg).to_owned()))
                    .collect(),
            },
            InvokeAssets {
                streams: Some(Streams {
                    stdin: None,
                    stdout: stdout.into(),
                }),
                ..Default::default()
            },
            async |_| unreachable!(),
        )
        .await
        .unwrap();
    let mut text = String::new();
    reader.read_to_string(&mut text).unwrap();
    (ran.outcome, text)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_memory_and_its_permit_added_to_a_running_broker_open_without_a_restart() {
    use dekopon_broker_protocol::{
        BrokerClient, FrameLimits, OpenMemory, RunOutcome, StorageAccess,
    };

    let prompt =
        r#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);"#;
    let ResidentFixture {
        root,
        path,
        cedar,
        mut document,
        active,
        ..
    } = ResidentFixture::boot_with(|root, document| {
        write_owner_only(&root.join("policies.cedar"), prompt.as_bytes());
        serve_notes(root, document);
    })
    .await;
    drop(active);
    let broker = ManagedBroker {
        provider: "storage-probe",
        directory: root,
        component_digest: String::new(),
        component_bytes: 0,
    };
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let claim = note_claim();
    let before = client.session_surface(Some(claim.clone())).await.unwrap();
    assert!(before.memories.is_empty() && before.capabilities.is_empty());

    let (old, _) = digest_outcome(client.observe_generation().await.unwrap());
    document["memories"] = json!({"house": {"about": "how the house runs"}});
    write_config(&path, &document);
    let declared = polled_past(&client, &old).await;
    write_owner_only(
        &cedar,
        format!(
            r#"{prompt} @id("house") permit(principal == Dekopon::Principal::"cpetersen", action, resource == Dekopon::Memory::"house");"#
        )
        .as_bytes(),
    );
    polled_past(&client, &declared).await;

    let session = client.session_surface(Some(claim.clone())).await.unwrap();
    assert_eq!(
        session.memories,
        [OpenMemory {
            name: "house".parse().unwrap(),
            about: "how the house runs".to_owned(),
            access: StorageAccess::ReadWrite,
        }]
    );
    for (argv, printed) in [
        (&["note", "--memory", "house", "milk"][..], "written\n"),
        (&["note", "--memory", "house"], "milk"),
    ] {
        let (outcome, text) = run_note(&client, &claim, argv).await;
        assert!(
            matches!(&outcome, RunOutcome::Invoked { result, .. }
                if result.outcome == dekopon_capability::InvocationOutcome::Succeeded),
            "{outcome:?}"
        );
        assert_eq!(text, printed);
    }
    task.abort();
    task.await.unwrap_err();
}

#[tokio::test]
async fn a_command_refused_a_memory_is_told_which_are_open_and_the_audit_keeps_the_name() {
    use dekopon_broker_protocol::{BrokerClient, FrameLimits, RunOutcome};
    use tracing_subscriber::prelude::*;

    let ResidentFixture { root, active, .. } = ResidentFixture::boot_with(|root, document| {
        write_owner_only(
            &root.join("policies.cedar"),
            br#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
                @id("house") permit(principal, action == Dekopon::Action::"storage-probe.read-note", resource == Dekopon::Memory::"house");"#,
        );
        serve_notes(root, document);
        document["memories"] =
            json!({"house": {"about": "how the house runs"}, "team": {"about": "closed"}});
    })
    .await;
    drop(active);
    let capture = dekopon_test_support::CaptureLayer::new();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let broker = ManagedBroker {
        provider: "storage-probe",
        directory: root,
        component_digest: String::new(),
        component_bytes: 0,
    };
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    for (argv, told, asked) in [
        (
            &["note", "--memory", "house", "changed"][..],
            "can't open a memory named house here.",
            Some("house"),
        ),
        (
            &["note", "--memory", "team", "changed"],
            "can't open a memory named team here.",
            Some("team"),
        ),
        (
            &["note", "--memory", "tame", "changed"],
            "can't open a memory named tame here.",
            Some("tame"),
        ),
        (&["note", "changed"], "needs the name of a memory.", None),
    ] {
        capture.clear();
        let (outcome, text) = run_note(&client, &note_claim(), argv).await;
        let RunOutcome::Invoked { result, .. } = &outcome else {
            panic!("{outcome:?}")
        };
        assert_eq!(
            result.outcome,
            dekopon_capability::InvocationOutcome::Denied
        );
        assert_eq!(
            result.detail.as_ref().unwrap().message,
            format!(
                "storage-probe.write-note {told} Open here:\n- house (read-only): how the house runs"
            )
        );
        assert!(text.is_empty());
        let decided = capture.events_where(
            "dekopon_broker::audit",
            &[("audit.event", "broker.decision")],
        );
        assert_eq!(decided.len(), 1);
        assert_eq!(decided[0].field("decision.allowed"), Some("false"));
        assert_eq!(decided[0].field("memory"), asked);
    }
    task.abort();
    task.await.unwrap_err();
}

#[tokio::test]
async fn check_reports_a_bad_memory_beside_a_policy_that_names_an_undeclared_one() {
    use super::BrokerdError;

    let fixture = WorkflowFixture::new();
    let root = fixture._root.path();
    let mut document = attested_document(current_uid());
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default()).unwrap();
    storage["rootPath"] = json!("provider-storage");
    document["storage"] = storage;
    document["memories"] = json!({"mine": {"about": "your own", "per": "person"}});
    serve_notes(root, &mut document);
    write_config(&fixture.config, &document);
    write_owner_only(
        &root.join("policies.cedar"),
        br#"@id("hose") permit(principal, action, resource == Dekopon::Memory::"hose");"#,
    );
    let report = super::check(&fixture.config, None, None).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [
                BrokerdError::Policy { .. },
                BrokerdError::Broker(dekopon_broker::BrokerBuildError::InvalidMemories { problems }),
            ] if problems.len() == 1
        ),
        "{report:?}"
    );
}

pub(super) struct ManagedBroker {
    pub(super) directory: tempfile::TempDir,
    provider: &'static str,
    component_digest: String,
    component_bytes: usize,
}

impl ManagedBroker {
    pub(super) fn new() -> Self {
        Self::of("cli-probe")
    }

    pub(super) fn of(provider: &'static str) -> Self {
        let uid = current_uid();
        let directory = tempfile::tempdir().expect("create managed broker fixture");
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700))
            .expect("private fixture directory");
        write_owner_only(
            &directory.path().join("policies.cedar"),
            POLICIES.as_bytes(),
        );
        let component = fs::read(example_path(&format!(
            "examples/providers/{provider}-provider.wasm"
        )))
        .expect("checked provider component");
        let component_digest =
            Sha256::digest(&component)
                .iter()
                .fold(String::new(), |mut text, byte| {
                    use std::fmt::Write as _;
                    write!(&mut text, "{byte:02x}").expect("writing to a String cannot fail");
                    text
                });
        let sha = directory.path().join("store/blobs/sha256");
        fs::create_dir_all(&sha).expect("create store");
        for private in [
            directory.path().join("store"),
            directory.path().join("store/blobs"),
            sha.clone(),
        ] {
            fs::set_permissions(private, fs::Permissions::from_mode(0o700))
                .expect("private store directory");
        }
        write_owner_only(&sha.join(format!("{component_digest}.wasm")), &component);
        let mut document = attested_document(uid);
        document["identities"] = json!([document["identities"][0].clone()]);
        document
            .as_object_mut()
            .expect("config object")
            .remove("providers");
        document["providerSet"] = json!({
            "lockPath": "providers.lock.yaml",
            "storePath": "store"
        });
        document["compileOnLoad"] = json!(true);
        write_config(&directory.path().join("broker.yaml"), &document);
        Self {
            directory,
            provider,
            component_digest,
            component_bytes: component.len(),
        }
    }

    pub(super) fn gateway() -> Self {
        let fixture = Self::new();
        let mut document: serde_json::Value =
            serde_json::from_slice(&fs::read(fixture.config()).unwrap()).unwrap();
        document["identities"] = json!([{
            "uid": current_uid(),
            "principal": "dekopon-gatewayd",
            "actor": {"type": "service", "principal": "dekopon-gatewayd"},
            "attestor": {}
        }]);
        write_config(&fixture.config(), &document);
        write_owner_only(
            &fixture.directory.path().join("policies.cedar"),
            POLICIES
                .replace(
                    "context.via == \"gateway\"",
                    "context.via == \"dekopon-gatewayd\"",
                )
                .as_bytes(),
        );
        fixture
    }

    pub(super) fn config(&self) -> std::path::PathBuf {
        self.directory.path().join("broker.yaml")
    }

    fn lock(&self) -> std::path::PathBuf {
        self.directory.path().join("providers.lock.yaml")
    }

    pub(super) fn socket(&self) -> std::path::PathBuf {
        self.directory.path().join("broker.sock")
    }

    pub(super) fn publish_lock(&self, revision: char) {
        let provider = self.provider;
        let staged = self.directory.path().join("providers.lock.yaml.staged");
        write_owner_only(
            &staged,
            format!(
                "apiVersion: dekopon.dev/provider-lock/v1alpha1\nproviders:\n  - source: ghcr.io/example/{provider}:1.0.0\n    resolvedVersion: 1.0.0\n    manifestDigest: sha256:{}\n    componentDigest: sha256:{}\n    componentBytes: {}\n    providerId: {provider}\n",
                revision.to_string().repeat(64),
                self.component_digest,
                self.component_bytes
            )
            .as_bytes(),
        );
        fs::rename(staged, self.lock()).expect("atomic lock replacement");
    }

    pub(super) fn serve<F>(
        &self,
        shutdown: F,
    ) -> tokio::task::JoinHandle<Result<(), super::BrokerdError>>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        tokio::spawn(super::serve(
            self.config(),
            shutdown,
            super::ShutdownDeadline::default(),
            LOCK_POLL,
        ))
    }

    pub(super) async fn ready(
        &self,
        task: &tokio::task::JoinHandle<Result<(), super::BrokerdError>>,
    ) {
        tokio::time::timeout(std::time::Duration::from_secs(120), async {
            let parent = fs::symlink_metadata(self.directory.path()).unwrap();
            loop {
                assert!(!task.is_finished(), "broker exited before binding");
                if fs::symlink_metadata(self.socket()).is_ok_and(|socket| {
                    dekopon_broker_protocol::secure_socket(&socket, current_uid(), &parent)
                }) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("broker binds its socket");
    }
}

#[tokio::test]
async fn lock_only_replacement_keeps_reload_candidate_on_the_active_registry() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.expect("managed provider boot candidate");
    let loaded = active.provider_lock.as_ref().expect("active provider lock");

    broker.publish_lock('2');
    let (current, _) = super::provider_manager::lock_digest(&broker.lock(), current_uid())
        .await
        .unwrap();
    assert_ne!(current, loaded.digest);
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (next, report) = candidate_or_refusal(&broker.config(), super::Mode::Reload(&active)).await;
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
    let (active, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["serverLimits"] = json!({"maxConnections": 12});
    write_config(&broker.config(), &document);
    let capture = dekopon_test_support::CaptureLayer::new();
    let (_, report) = candidate_or_refusal(&broker.config(), super::Mode::Reload(&active.unwrap()))
        .with_subscriber(tracing_subscriber::registry().with(capture.clone()))
        .await;
    assert!(report.problems.iter().any(|problem| matches!(problem,
        super::BrokerdError::RestartRequired { categories } if categories == &["serverLimits"])));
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
    let (active, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let active = active.expect("managed boot candidate");
    fs::remove_file(broker.lock()).unwrap();
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (next, report) = candidate_or_refusal(&broker.config(), super::Mode::Reload(&active)).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(next.is_some());
}

#[tokio::test]
async fn reload_uses_active_managed_registry_without_pruned_old_blob() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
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
    let (next, report) = candidate_or_refusal(&broker.config(), super::Mode::Reload(&active)).await;
    assert!(report.problems.is_empty(), "{report:?}");
    assert!(next.is_some());
}

#[tokio::test]
async fn managed_to_direct_provider_checks_candidate_manifest() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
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
        candidate_or_refusal(&broker.config(), super::Mode::Reload(&active.unwrap())).await;
    assert!(
        report
            .problems
            .iter()
            .any(|problem| matches!(problem, super::BrokerdError::Host(_))),
        "{report:?}"
    );
}

#[tokio::test]
async fn observe_names_the_people_and_no_other_principal_and_follows_a_reload() {
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["principals"] = json!({
        "cpetersen": {"subjects": ["drn:slack:user:t0123abc:u9xyz", "drn:github:user::octocat"]},
        "team": {"subjects": ["drn:slack:channel:t0123abc:c0123abc"]},
        "project": {"subjects": ["drn:github:repo-id::42"]},
        "nobody": {"subjects": []}
    });
    write_config(&broker.config(), &document);
    let (active, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let owner = super::Coordination::new(broker.config(), active.unwrap());
    let people = || {
        let people = owner.observed().people;
        people.iter().map(ToString::to_string).collect::<Vec<_>>()
    };
    assert_eq!(people(), ["cpetersen"]);

    document["principals"]["bob"] = json!({"subjects": ["drn:slack:user:t0123abc:u0bob"]});
    write_config(&broker.config(), &document);
    assert_eq!(reloaded(&owner).await.1, Reload::Applied);
    assert_eq!(people(), ["bob", "cpetersen"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn observe_names_the_served_files_and_follows_the_brokers_own_reload() {
    use dekopon_broker_protocol::{BrokerClient, FrameLimits, GenerationOutcome};
    let broker = ManagedBroker::new();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["identities"] = json!([{
        "uid": current_uid(),
        "principal": "dekopon-gatewayd",
        "actor": {"type": "service", "principal": "dekopon-gatewayd"},
        "attestor": {}
    }]);
    write_config(&broker.config(), &document);
    broker.publish_lock('1');
    let (active, report) = candidate_or_refusal(&broker.config(), super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let client = BrokerClient::new(broker.socket(), current_uid(), FrameLimits::default()).unwrap();
    let observed = client.observe_generation().await.unwrap();
    assert_eq!(observed.outcome, GenerationOutcome::Active);
    assert_eq!(
        observed
            .files
            .iter()
            .map(|file| file.path.as_str())
            .collect::<Vec<_>>(),
        ["broker.yaml", "policies.cedar"]
    );
    let old = observed.digest;
    write_owner_only(
        &broker.directory.path().join("policies.cedar"),
        format!("{POLICIES}\n@id(\"new\") permit(principal, action, resource);\n").as_bytes(),
    );
    let (next, report) =
        candidate_or_refusal(&broker.config(), super::Mode::Reload(&active.unwrap())).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let digest = next.unwrap().digest;
    assert_ne!(old, digest);
    assert_eq!(polled_past(&client, &old).await, digest);
    task.abort();
    task.await.unwrap_err();
}

pub(super) const LOCK_POLL: std::time::Duration = std::time::Duration::from_millis(50);

pub(super) async fn stopped_within(
    task: tokio::task::JoinHandle<Result<(), super::BrokerdError>>,
) -> Result<(), super::BrokerdError> {
    tokio::time::timeout(std::time::Duration::from_secs(10), task)
        .await
        .expect("the broker stops within the drain")
        .expect("broker task")
}

pub(super) async fn connect(broker: &ManagedBroker) -> tokio::net::UnixStream {
    tokio::net::UnixStream::connect(broker.socket())
        .await
        .expect("the broker accepts connections")
}

pub(super) async fn answered(mut call: tokio::net::UnixStream) {
    use dekopon_broker_protocol::{
        BrokerResponse, FrameLimits, RequestEnvelope, ResponseEnvelope, read_frame, write_frame,
    };

    let limits = FrameLimits::default();
    write_frame(
        &mut call,
        &RequestEnvelope::capabilities(None, None),
        limits,
    )
    .await
    .expect("send the request");
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        read_frame::<_, ResponseEnvelope>(&mut call, limits),
    )
    .await
    .expect("the broker answers without waiting for another call")
    .expect("read the response");
    assert!(matches!(
        response.response,
        BrokerResponse::Capabilities { .. }
    ));
}

pub(super) async fn logged(
    capture: &dekopon_test_support::CaptureLayer,
    event: &str,
) -> dekopon_test_support::Record {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let Some(record) = capture
                .events_where("dekopon_brokerd", &[("message", event)])
                .pop()
            {
                return record;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{event} is logged"))
}

async fn socket_removed(broker: &ManagedBroker) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while broker.socket().exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("admission close removes the socket pathname");
}

#[tokio::test]
async fn a_changed_lock_keeps_serving_new_calls_until_no_call_is_open() {
    use tracing_subscriber::prelude::*;

    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let broker = ManagedBroker::new();
    broker.publish_lock('1');
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let held = connect(&broker).await;
    answered(connect(&broker).await).await;

    broker.publish_lock('2');
    logged(&capture, "broker.provider.lock.changed").await;
    let waiting = std::time::Duration::from_millis(200);
    tokio::time::sleep(waiting).await;
    answered(connect(&broker).await).await;
    assert!(!task.is_finished(), "the held call keeps the broker up");

    answered(held).await;
    stopped_within(task)
        .await
        .expect("an idle broker stops successfully after a lock change");
    assert!(!broker.socket().exists());
    let stop = logged(&capture, "broker.provider.lock.stop").await;
    assert_eq!(stop.field("idle"), Some("true"));
    let waited: u128 = stop.field("waited_ms").unwrap().parse().unwrap();
    assert!(waited >= waiting.as_millis(), "waited {waited} ms");
}

#[tokio::test]
async fn a_changed_lock_stops_a_broker_that_is_never_idle_at_the_shutdown_grace() {
    use tracing_subscriber::prelude::*;

    let capture = dekopon_test_support::CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let broker = ManagedBroker::new();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["serverLimits"] = json!({"shutdownGraceMs": 1100, "ioTimeoutMs": 500});
    document["hostLimits"] = json!({"maxTimeoutMs": 100});
    for capabilities in document["capabilities"]
        .as_object_mut()
        .unwrap()
        .values_mut()
    {
        capabilities["constraints"]["timeoutMs"] = json!(100);
    }
    write_config(&broker.config(), &document);
    broker.publish_lock('1');
    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let mut open = connect(&broker).await;

    broker.publish_lock('2');
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Ok(next) = tokio::net::UnixStream::connect(broker.socket()).await {
            answered(std::mem::replace(&mut open, next)).await;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the broker stops admitting calls at the bound");
    let stop = logged(&capture, "broker.provider.lock.stop").await;
    assert_eq!(stop.field("idle"), Some("false"));
    let waited: u64 = stop.field("waited_ms").unwrap().parse().unwrap();
    assert!(waited >= 1100, "waited {waited} ms");

    answered(open).await;
    stopped_within(task)
        .await
        .expect("the call open at the bound still finishes");
}

#[tokio::test]
async fn a_stop_signal_closes_admission_at_once_and_a_connected_call_still_finishes() {
    use tracing_subscriber::prelude::*;

    for lock_changed_first in [false, true] {
        let capture = dekopon_test_support::CaptureLayer::new();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let broker = ManagedBroker::new();
        broker.publish_lock('1');
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = broker.serve(async {
            drop(stopped.await);
        });
        broker.ready(&task).await;
        let connected = connect(&broker).await;
        if lock_changed_first {
            broker.publish_lock('2');
            logged(&capture, "broker.provider.lock.changed").await;
            answered(connect(&broker).await).await;
        }

        stop.send(()).expect("broker still serving");
        socket_removed(&broker).await;
        assert!(
            !task.is_finished(),
            "the connected call holds the drain open"
        );
        answered(connected).await;
        stopped_within(task).await.expect("signal shutdown");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_distinct_lock_change_drains_once_an_identical_rewrite_never_and_a_lost_lock_fails_closed()
 {
    let broker = ManagedBroker::new();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(broker.config()).unwrap()).unwrap();
    document["storage"] =
        serde_json::to_value(dekopon_storage_host::StorageLimits::default()).unwrap();
    document["storage"]["rootPath"] = json!("storage");
    write_config(&broker.config(), &document);
    let storage = broker.directory.path().join("storage");
    drop(dekopon_storage_host::StorageHost::open(&storage, Default::default()).unwrap());
    let pool = storage.join("workspace/pools/example/channel/shared/local/local/channel");
    fs::create_dir_all(pool.join("tree")).unwrap();
    fs::write(pool.join("tree/file"), b"stored").unwrap();
    let counts = pool.join("stage/counts");
    broker.publish_lock('1');
    for next in ['2', '3'] {
        let task = broker.serve(std::future::pending());
        broker.ready(&task).await;
        assert!(!counts.exists());
        broker.publish_lock(next);
        stopped_within(task)
            .await
            .expect("each distinct change gives one clean drain and exit");
        assert!(counts.is_file());
        assert!(!broker.socket().exists());
    }

    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = broker.serve(async {
        drop(stopped.await);
    });
    broker.ready(&task).await;
    broker.publish_lock('3');
    tokio::time::sleep(LOCK_POLL * 10).await;
    assert!(
        !task.is_finished(),
        "identical bytes never restart the broker"
    );
    assert!(broker.socket().exists());
    stop.send(()).expect("broker still serving");
    stopped_within(task).await.expect("signal shutdown");

    let task = broker.serve(std::future::pending());
    broker.ready(&task).await;
    let connected = connect(&broker).await;
    fs::remove_file(broker.lock()).expect("remove lock");
    socket_removed(&broker).await;
    answered(connected).await;
    assert!(matches!(
        stopped_within(task).await,
        Err(super::BrokerdError::ProviderLockUnsettled)
    ));
    assert!(!counts.exists());
}

pub(super) const WORKFLOW_POLICIES: &str = r#"
@id("fetch-for-chat-agent")
permit(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"http-probe.fetch",
       resource == Dekopon::Provider::"http-probe")
when { context.via == "gateway" && context.agent == "chat-agent" };
"#;

struct WorkflowFixture {
    _root: tempfile::TempDir,
    config: std::path::PathBuf,
    workflows: std::path::PathBuf,
}

impl WorkflowFixture {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("create workflow fixture");
        fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))
            .expect("private fixture directory");
        for provider in ["cli-probe", "http-probe"] {
            let component = fs::read(example_path(&format!(
                "examples/providers/{provider}-provider.wasm"
            )))
            .expect("checked provider component");
            write_owner_only(&root.path().join(format!("{provider}.wasm")), &component);
        }
        write_owner_only(
            &root.path().join("policies.cedar"),
            format!("{POLICIES}{WORKFLOW_POLICIES}").as_bytes(),
        );
        let mut document = attested_document(current_uid());
        document["providers"] = json!(["cli-probe.wasm", "http-probe.wasm"]);
        document["capabilities"]["http-probe"] = json!({
            "constraints": {
                "timeoutMs": 30_000,
                "http": {
                    "allowedHosts": ["example.test"], "allowedMethods": ["GET"],
                    "maxRequests": 2, "maxRequestBytes": 1024, "maxResponseBytes": 1024
                }
            },
            "capabilities": {"http-probe.fetch": {}}
        });
        let config = root.path().join("broker.yaml");
        write_config(&config, &document);
        let workflows = root.path().join("workflows.d");
        fs::create_dir(&workflows).expect("create workflows directory");
        fs::set_permissions(&workflows, fs::Permissions::from_mode(0o700))
            .expect("private workflows directory");
        Self {
            _root: root,
            config,
            workflows,
        }
    }

    fn log_in(&self, credentials: &serde_json::Value, bound_to: &str, policy: &str) {
        let root = self._root.path();
        let mut document: serde_json::Value =
            serde_json::from_slice(&fs::read(&self.config).expect("read fixture config"))
                .expect("fixture config is JSON");
        document["secretMapPath"] = json!("secret-map.yaml");
        document["agents"] = json!({"chat-agent": {"credentials": {"http-probe": credentials}}});
        document["capabilities"]["http-probe"]["capabilities"]["http-probe.conditional-write"] =
            json!({});
        write_config(&self.config, &document);
        write_config(
            &root.join("secret-map.yaml"),
            &json!({
                "apiVersion": super::SECRET_MAP_API_VERSION,
                "mapRevision": "fixture",
                "secrets": [{
                    "drn": WORKFLOW_LOGIN,
                    "source": {"kind": "secureFile", "path": root.join("token")},
                    "destinations": ["example.test"],
                    "bindings": [{
                        "id": "login", "capabilities": [bound_to], "sink": "httpBearer",
                        "allowedHosts": ["example.test"], "allowedMethods": ["GET"],
                        "allowedPaths": [{"match": "segmentPrefix", "path": "/"}]
                    }]
                }]
            }),
        );
        write_owner_only(
            &root.join("policies.cedar"),
            format!("{POLICIES}{WORKFLOW_POLICIES}{policy}").as_bytes(),
        );
    }

    fn add_login(&self, secret: &str, bound_to: &str, host: &str) {
        let root = self._root.path();
        let edit = |file: &Path, change: &dyn Fn(&mut serde_json::Value)| {
            let mut document = serde_json::from_slice(&fs::read(file).expect("read fixture file"))
                .expect("fixture file is JSON");
            change(&mut document);
            write_config(file, &document);
        };
        edit(&root.join("secret-map.yaml"), &|map| {
            let mut entry = map["secrets"][0].clone();
            entry["drn"] = json!(secret);
            entry["destinations"] = json!([host]);
            entry["bindings"][0]["id"] = json!("added");
            entry["bindings"][0]["capabilities"] = json!([bound_to]);
            entry["bindings"][0]["allowedHosts"] = json!([host]);
            map["secrets"].as_array_mut().expect("secrets").push(entry);
        });
        edit(&self.config, &|config| {
            config["capabilities"]["http-probe"]["constraints"]["http"]["allowedHosts"]
                .as_array_mut()
                .expect("hosts")
                .push(json!(host));
        });
    }

    async fn assert_login_refused(&self, told: &str, matched: &str) {
        use super::workflows::{GrantRefusal, Refused};

        let refusals = self.refusals().await;
        let [refusal] = refusals.as_slice() else {
            panic!("expected one refusal: {refusals:?}");
        };
        assert!(
            matches!(
                &refusal.refused,
                Refused::Grant(GrantRefusal::Login { logins, reason: "secret-denied", .. })
                    if logins.as_slice() == [WORKFLOW_LOGIN.parse().expect("DRN")]
            ),
            "{refusal:?}"
        );
        assert_eq!(
            refusal.to_string(),
            format!(
                "approve: fetch: grant: secret-denied: login {WORKFLOW_LOGIN}{told}; the secret map must \
                 bind it to this call, and the agent's credentials and the policies must allow it \
                 (policies that matched: {matched})"
            )
        );
    }

    fn write(&self, subject: &str, steps: &str) {
        let file = format!(
            "apiVersion: dekopon.dev/workflow/v1alpha1\nkind: EssentialWorkflows\nagent: chat-agent\nsubject: {subject}\nvia: gateway\nscope: {{transport: nestedset, transportKind: slack, conversation: directMessage}}\nworkflows:\n  approve:\n{steps}"
        );
        write_owner_only(&self.workflows.join("chat-agent.yaml"), file.as_bytes());
    }

    async fn refusals(&self) -> Vec<super::workflows::StepRefusal> {
        let report = super::check(&self.config, None, Some(&self.workflows)).await;
        report
            .problems
            .into_iter()
            .map(|problem| {
                if let super::BrokerdError::Workflow(refusal) = problem {
                    refusal
                } else {
                    panic!(
                        "unexpected problem: {}",
                        dekopon_core::error_chain(&problem)
                    )
                }
            })
            .collect()
    }
}

#[tokio::test]
async fn strict_check_rejects_corrupt_wasm() {
    let fixture = WorkflowFixture::new();
    write_owner_only(
        &fixture._root.path().join("cli-probe.wasm"),
        b"corrupt wasm",
    );

    let report = super::check(&fixture.config, None, None).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [super::BrokerdError::Host(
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

    let report = super::check(&fixture.config, None, None).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [super::BrokerdError::Host(
                dekopon_broker_host::BrokerHostError::ConflictingProviders { report }
            )] if report.capabilities.iter().any(|capability| capability.as_str() == "cli-probe.upper")
        ),
        "{report:?}"
    );
}

#[tokio::test]
async fn strict_check_rejects_workflow_arguments_that_propose_the_wrong_capability() {
    use super::workflows::{ParseFailure, Refused};

    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: wrong, argv: [probe, upper, --text, hi], capability: http-probe.fetch}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Parse(parse) if matches!(
                &parse.failure,
                ParseFailure::Proposed { capability } if capability.as_str() == "cli-probe.upper"
            )
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn relaxed_check_skips_workflow_loading_and_leaves_the_store_unopened() {
    let fixture = WorkflowFixture::new();
    let mut document = attested_document(current_uid());
    document.as_object_mut().unwrap().remove("providers");
    document["providerSet"] = json!({"lockPath": "providers.lock.yaml", "storePath": "store"});
    write_config(&fixture.config, &document);
    let store = fixture._root.path().join("store");
    let missing_set = fixture._root.path().join("providers.yaml");
    let report = super::check(
        &fixture.config,
        Some(super::CheckProviders {
            provider_set: missing_set,
            store: store.clone(),
            download_concurrency: super::DEFAULT_DOWNLOAD_CONCURRENCY,
            verification: super::ProviderVerification::Relaxed,
        }),
        Some(&fixture.workflows.join("missing")),
    )
    .await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [super::BrokerdError::ProviderSet(_)]
        ),
        "{report:?}"
    );
    assert!(
        matches!(
            report.warnings.as_slice(),
            [
                super::StartupWarning::RelaxedVerification {
                    stage: super::Stage::Providers
                },
                super::StartupWarning::RelaxedVerification {
                    stage: super::Stage::Workflows
                },
                ..
            ]
        ),
        "{report:?}"
    );
    assert!(!store.exists());
}

const MAPPED_SUBJECT: &str = "drn:slack:user:t0123abc:u9xyz";

#[tokio::test]
async fn a_step_whose_argv_renders_a_usage_error_is_refused_as_parse() {
    use super::workflows::{ParseFailure, ParseRefusal, Refused};

    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n    - {step: bogus, argv: [probe, bogus], capability: cli-probe.upper}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].workflow, "approve");
    assert_eq!(refusals[0].step, "bogus");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Parse(parse) if matches!(
                &**parse,
                ParseRefusal {
                    failure: ParseFailure::Rendered { status: 2, .. },
                    provider: Some(_),
                    ..
                }
            )
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn a_step_for_an_unmapped_subject_is_refused_as_grant() {
    use super::workflows::{GrantRefusal, Refused};

    let fixture = WorkflowFixture::new();
    let step =
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n";
    fixture.write(MAPPED_SUBJECT, step);
    assert!(fixture.refusals().await.is_empty());

    fixture.write("drn:slack:user:t0123abc:u0other", step);
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Grant(GrantRefusal::Refused {
                reason: "unmapped-subject",
                ..
            })
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn a_step_is_checked_against_the_memory_its_command_names() {
    use super::workflows::{GrantRefusal, Refused};

    let fixture = WorkflowFixture::new();
    let root = fixture._root.path();
    let mut document = attested_document(current_uid());
    let mut storage = serde_json::to_value(dekopon_storage_host::StorageLimits::default()).unwrap();
    storage["rootPath"] = json!("provider-storage");
    document["storage"] = storage;
    document["memories"] = json!({"house": {"about": "how the house runs"}});
    serve_notes(root, &mut document);
    write_config(&fixture.config, &document);
    write_owner_only(
        &root.join("policies.cedar"),
        br#"@id("prompt") permit(principal, action == Dekopon::Action::"agent.prompt", resource);
            @id("house") permit(principal, action == Dekopon::Action::"storage-probe.read-note", resource == Dekopon::Memory::"house");"#,
    );
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: open, argv: [storageprobe, note, --memory, house], capability: storage-probe.read-note}\n    - {step: closed, argv: [storageprobe, note, --memory, hose], capability: storage-probe.read-note}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].step, "closed");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Grant(GrantRefusal::Refused {
                reason: "memory-denied",
                ..
            })
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn a_step_declaring_more_requests_than_its_capability_allows_is_refused_as_budget() {
    use super::workflows::Refused;

    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: two, argv: [httpprobe, fetch, --uri, \"https://example.test/\"], capability: http-probe.fetch, requests: 2}\n    - {step: three, argv: [httpprobe, fetch, --uri, \"https://example.test/\"], capability: http-probe.fetch, requests: 3}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].step, "three");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Budget { declared, maximum: 2 } if declared.get() == 3
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn a_workflow_file_with_an_unknown_key_is_refused() {
    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper, expectedHeadSha: abc}\n",
    );
    let report = super::check(&fixture.config, None, Some(&fixture.workflows)).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [super::BrokerdError::WorkflowFile(
                super::workflows::WorkflowFileError::Decode { .. }
            )]
        ),
        "{report:?}"
    );
}

#[tokio::test]
async fn a_repeated_workflow_name_is_refused_rather_than_replacing_its_steps() {
    let fixture = WorkflowFixture::new();
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: bogus, argv: [probe, bogus], capability: cli-probe.upper}\n  approve:\n    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n",
    );
    let report = super::check(&fixture.config, None, Some(&fixture.workflows)).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [super::BrokerdError::WorkflowFile(
                super::workflows::WorkflowFileError::Decode { .. }
            )]
        ),
        "{report:?}"
    );
}

#[tokio::test]
async fn a_step_whose_capability_the_policy_does_not_permit_is_refused_as_grant() {
    use super::workflows::{GrantRefusal, Refused};

    let fixture = WorkflowFixture::new();
    write_owner_only(
        &fixture
            .config
            .parent()
            .expect("fixture root")
            .join("policies.cedar"),
        POLICIES.as_bytes(),
    );
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n    - {step: fetch, argv: [httpprobe, fetch, --uri, \"https://example.test/\"], capability: http-probe.fetch}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert_eq!(refusals[0].step, "fetch");
    assert_eq!(
        refusals[0].to_string(),
        "approve: fetch: grant: policy-denied: no permit matched"
    );
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Grant(GrantRefusal::Refused {
                reason: "policy-denied",
                ..
            })
        ),
        "{refusals:?}"
    );
}

const WORKFLOW_LOGIN: &str = "drn:secret:example/login";
const LOGIN_FORBIDDEN: &str = r#"
@id("no-login")
forbid(principal == Dekopon::Principal::"cpetersen",
       action == Dekopon::Action::"secret.use",
       resource == Dekopon::Secret::"drn:secret:example/login");
"#;
const LOGIN_UNUSABLE: &str = ": drn:secret:example/login can't be used here";
const LOGIN_CLOSED_HERE: &str = ": this login isn't open to the person asking";
const FETCH_WITH_LOGIN: &str = "    - {step: fetch, argv: [httpprobe, fetch, --uri, \"https://example.test/\", --bearer, \"drn:secret:example/login\"], capability: http-probe.fetch}\n";
const FETCH: &str = "    - {step: fetch, argv: [httpprobe, fetch, --uri, \"https://example.test/\"], capability: http-probe.fetch}\n";

#[tokio::test]
async fn a_step_naming_a_login_the_secret_map_does_not_bind_to_its_call_is_refused() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH_WITH_LOGIN);
    fixture.log_in(&json!([WORKFLOW_LOGIN]), "http-probe.conditional-write", "");
    fixture
        .assert_login_refused(LOGIN_UNUSABLE, "fetch-for-chat-agent")
        .await;

    fixture.log_in(&json!([WORKFLOW_LOGIN]), "http-probe.fetch", "");
    assert!(fixture.refusals().await.is_empty());
}

#[tokio::test]
async fn a_step_naming_a_login_the_policy_forbids_its_person_is_refused() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH_WITH_LOGIN);
    let pick = json!([WORKFLOW_LOGIN]);
    fixture.log_in(&pick, "http-probe.fetch", LOGIN_FORBIDDEN);
    fixture
        .assert_login_refused(
            &format!("{LOGIN_UNUSABLE}: forbid no-login"),
            "fetch-for-chat-agent, no-login",
        )
        .await;

    fixture.log_in(&pick, "http-probe.fetch", "");
    assert!(fixture.refusals().await.is_empty());
}

#[tokio::test]
async fn a_step_naming_no_login_is_refused_when_the_policy_forbids_its_default() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH);
    let default = json!({"default": [WORKFLOW_LOGIN]});
    fixture.log_in(&default, "http-probe.fetch", LOGIN_FORBIDDEN);
    fixture
        .assert_login_refused(
            &format!("{LOGIN_CLOSED_HERE}: forbid no-login"),
            "fetch-for-chat-agent, no-login",
        )
        .await;

    fixture.log_in(&default, "http-probe.fetch", "");
    assert!(fixture.refusals().await.is_empty());
}

#[tokio::test]
async fn a_step_that_uses_no_login_passes_whatever_the_policy_says_of_logins() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH);
    fixture.log_in(&json!([]), "http-probe.conditional-write", LOGIN_FORBIDDEN);
    let report = super::check(&fixture.config, None, Some(&fixture.workflows)).await;
    assert!(
        !report
            .problems
            .iter()
            .any(|problem| matches!(problem, super::BrokerdError::Workflow(_))),
        "{report:?}"
    );
}

#[tokio::test]
async fn a_step_is_refused_when_its_command_has_no_login_or_only_one_to_name() {
    for (credentials, bound_to, told) in [
        (
            json!([WORKFLOW_LOGIN]),
            "http-probe.conditional-write",
            "this command's login isn't set up here",
        ),
        (
            json!({"pick": [WORKFLOW_LOGIN]}),
            "http-probe.fetch",
            "name a login with --secret",
        ),
    ] {
        let fixture = WorkflowFixture::new();
        fixture.write(MAPPED_SUBJECT, FETCH);
        fixture.log_in(&credentials, bound_to, "");
        let refusals = fixture.refusals().await;
        let [refusal] = refusals.as_slice() else {
            panic!("expected one refusal: {refusals:?}");
        };
        assert!(
            refusal.to_string().starts_with(&format!(
                "approve: fetch: grant: secret-unbound: login {WORKFLOW_LOGIN}: {told}; "
            )),
            "{refusal}"
        );
    }
}

#[tokio::test]
async fn a_step_naming_no_login_passes_with_the_one_pick_open_to_its_person() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, FETCH);
    let permit = LOGIN_FORBIDDEN
        .replace("no-login", "own-login")
        .replace("forbid", "permit");
    fixture.log_in(
        &json!({"pick": [WORKFLOW_LOGIN]}),
        "http-probe.fetch",
        &permit,
    );
    assert!(fixture.refusals().await.is_empty());
}

#[tokio::test]
async fn a_step_with_a_default_for_each_host_passes_while_one_of_them_is_open() {
    const OTHER: &str = "drn:secret:example/other";
    let defaults = json!({"default": [WORKFLOW_LOGIN, OTHER]});
    let forbid_other = LOGIN_FORBIDDEN
        .replace("no-login", "no-other")
        .replace(WORKFLOW_LOGIN, OTHER);
    for (policy, passes) in [
        (String::new(), true),
        (LOGIN_FORBIDDEN.to_owned(), true),
        (forbid_other.clone(), true),
        (format!("{LOGIN_FORBIDDEN}{forbid_other}"), false),
    ] {
        let fixture = WorkflowFixture::new();
        fixture.write(MAPPED_SUBJECT, FETCH);
        fixture.log_in(&defaults, "http-probe.fetch", &policy);
        fixture.add_login(OTHER, "http-probe.fetch", "other.test");
        let refusals = fixture.refusals().await;
        if passes {
            assert!(refusals.is_empty(), "{policy}: {refusals:?}");
            continue;
        }
        let [refusal] = refusals.as_slice() else {
            panic!("expected one refusal: {refusals:?}");
        };
        let told = refusal.to_string();
        assert!(
            told.starts_with(&format!(
                "approve: fetch: grant: secret-denied: login {WORKFLOW_LOGIN}, \
                 {OTHER}{LOGIN_CLOSED_HERE}: forbid no-login, no-other; "
            )) && told
                .ends_with("(policies that matched: fetch-for-chat-agent, no-login, no-other)"),
            "{told}"
        );
    }
}

#[test]
fn a_refused_vm_login_prints_which_one_failed() {
    use super::workflows::{GrantRefusal, Refused};

    let refused = Refused::Grant(GrantRefusal::Login {
        denial: None,
        logins: vec![WORKFLOW_LOGIN.parse().expect("DRN")],
        reason: "secret-denied",
        policy_ids: Box::new(["fetch-for-chat-agent".to_owned()]),
        detail: Some(Box::new(dekopon_core::ProviderFailureDetail::new(
            "vm-precondition-failed",
            "runner bearer: secret-denied",
        ))),
    });
    assert!(refused.to_string().starts_with(&format!(
        "secret-denied: login {WORKFLOW_LOGIN}: vm-precondition-failed: runner bearer: secret-denied;"
    )));
}

#[tokio::test]
async fn an_unreadable_secret_map_leaves_step_logins_unchecked_and_says_so_once() {
    let fixture = WorkflowFixture::new();
    fixture.write(MAPPED_SUBJECT, &format!("{FETCH_WITH_LOGIN}{FETCH}"));
    for credentials in [json!([WORKFLOW_LOGIN]), json!([])] {
        fixture.log_in(&credentials, "http-probe.fetch", LOGIN_FORBIDDEN);
        fs::remove_file(fixture._root.path().join("secret-map.yaml")).expect("remove map");
        let report = super::check(&fixture.config, None, Some(&fixture.workflows)).await;
        assert!(report.problems.is_empty(), "{report:?}");
        assert_eq!(
            report
                .warnings
                .iter()
                .filter(|warning| matches!(warning, super::StartupWarning::CredentialsUnchecked))
                .count(),
            1,
            "{report:?}"
        );
    }
}

#[tokio::test]
async fn a_via_principal_that_two_identities_share_is_refused_as_grant() {
    use super::workflows::{GrantRefusal, Refused};

    let fixture = WorkflowFixture::new();
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(&fixture.config).expect("read fixture config"))
            .expect("fixture config is JSON");
    document["identities"]
        .as_array_mut()
        .expect("identities list")
        .push(json!({
            "uid": current_uid() + 3,
            "principal": "gateway",
            "actor": {"type": "service", "principal": "gateway"},
            "attestor": {"namespaces": ["drn:slack:*:t0other:*"]}
        }));
    write_config(&fixture.config, &document);
    fixture.write(
        MAPPED_SUBJECT,
        "    - {step: upper, argv: [probe, upper, --text, hi], capability: cli-probe.upper}\n",
    );
    let refusals = fixture.refusals().await;
    assert_eq!(refusals.len(), 1, "{refusals:?}");
    assert!(
        matches!(
            &refusals[0].refused,
            Refused::Grant(GrantRefusal::AmbiguousVia { via, identities: 2 })
                if via.as_str() == "gateway"
        ),
        "{refusals:?}"
    );
}

#[tokio::test]
async fn an_oversized_workflow_file_is_refused_as_a_workflow_file() {
    let fixture = WorkflowFixture::new();
    write_owner_only(
        &fixture.workflows.join("chat-agent.yaml"),
        &vec![b'#'; config::HARD_MAX_CONFIG_BYTES + 1],
    );
    let report = super::check(&fixture.config, None, Some(&fixture.workflows)).await;
    assert!(
        matches!(
            report.problems.as_slice(),
            [super::BrokerdError::WorkflowFile(
                super::workflows::WorkflowFileError::Read(
                    dekopon_core::FileHygieneError::TooLarge { .. }
                )
            )]
        ),
        "{report:?}"
    );
}

fn slack_subjects() -> dekopon_core::AttestedSubject {
    dekopon_core::AttestedSubject::one("drn:slack:user:t0123abc:u9xyz".parse().unwrap()).unwrap()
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

struct UsageProbe {
    execution: dekopon_test_support::Record,
    call: serde_json::Value,
    output: Vec<u8>,
}

async fn probe_usage(
    format: Option<&str>,
    body: &str,
    input: serde_json::Value,
    expected: dekopon_capability::InvocationOutcome,
) -> UsageProbe {
    use dekopon_broker_host::{Streams, asset::AssetInputs};
    use dekopon_test_support::{CaptureLayer, LoopbackServer};
    use tokio::io::AsyncReadExt as _;
    use tracing_subscriber::prelude::*;

    let fixture = WorkflowFixture::new();
    let server = LoopbackServer::once(format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ).as_bytes());
    let mut document: serde_json::Value =
        serde_json::from_slice(&fs::read(&fixture.config).unwrap()).unwrap();
    document["identities"] = json!([document["identities"][1]]);
    document["identities"][0]["uid"] = json!(current_uid());
    if let Some(format) = format {
        document["http"] = json!({"usageReceipts": {"http-probe": format}});
    }
    document["assets"] = json!({"rootPath":"assets", "maxInFlightBytes": 1_048_576});
    document["capabilities"]["http-probe"]["constraints"]["http"] = json!({
        "allowedHosts":[server.authority()], "allowPlaintextLoopback":true,
        "allowedMethods":["POST"], "maxRequests":1, "maxRequestBytes":1024,
        "maxResponseBytes":1_048_576
    });
    write_config(&fixture.config, &document);
    let (candidate, report) = candidate_or_refusal(&fixture.config, super::Mode::Boot).await;
    assert!(report.problems.is_empty(), "{report:?}");
    let ready = candidate.unwrap().ready;
    let peer = &ready.identities[&current_uid()];
    let mut request = generation_invocation("usage-probe", false);
    request.capability = "http-probe.fetch".parse().unwrap();
    request.input = input;
    request.input["uri"] = json!(format!("{}/v1/probe", server.url()));
    let claim =
        dekopon_broker::Attestation::for_subject(slack_subjects(), "chat-agent".parse().unwrap())
            .bound_to(request.id.clone());
    let capture = CaptureLayer::workspace();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let (stdout, mut reader) = tokio::net::UnixStream::pair().unwrap();
    let assets = AssetInputs {
        streams: Some(Streams {
            stdin: None,
            stdout: stdout.into_std().unwrap().into(),
        }),
        ..Default::default()
    };
    let mut output = Vec::new();
    let (result, read) = tokio::join!(
        ready.broker.invoke(
            &peer.context,
            peer.attestor.as_ref(),
            Some(&claim),
            request,
            assets
        ),
        reader.read_to_end(&mut output)
    );
    read.unwrap();
    let result = result.unwrap();
    assert_eq!(result.result.outcome, expected, "{:?}", result.result);
    let wire = server.request_text();
    assert!(wire.starts_with("POST /v1/probe HTTP/1.1\r\n"));
    let headers = wire.to_ascii_lowercase();
    assert!(headers.contains(&format!("\r\nhost: {}\r\n", server.authority())));
    assert!(!headers.contains("authorization:") && !headers.contains("cookie:"));
    assert!(server.recorded().is_empty());
    server.join();
    let records = capture.events_where(
        "dekopon_broker::audit",
        &[
            ("audit.event", "broker.execution"),
            ("invocation.id", "usage-probe"),
        ],
    );
    let [execution] = records.try_into().expect("one execution");
    let calls: Vec<serde_json::Value> =
        serde_json::from_str(execution.field("http.calls").unwrap()).unwrap();
    let [call] = calls.try_into().expect("one HTTP request");
    assert_eq!(call["status"], 200);
    assert_eq!(execution.field("capability.id"), Some("http-probe.fetch"));
    assert_eq!(
        execution.field("principal"),
        document["principals"]
            .as_object()
            .unwrap()
            .keys()
            .next()
            .map(String::as_str)
    );
    assert!(!format!("{execution:?}").contains("PRIVATE"));
    UsageProbe {
        execution,
        call,
        output,
    }
}

#[tokio::test]
async fn exa_usage_survives_truncated_probe_output() {
    let body = format!(
        r#"{{"results":[{{"text":"PRIVATE{}"}},{{}}],"costDollars":{{"total":0.007}}}}"#,
        "x".repeat(65536)
    );
    let UsageProbe {
        execution,
        call,
        output,
    } = probe_usage(
        Some("exa"),
        &body,
        json!({"method":"POST"}),
        dekopon_capability::InvocationOutcome::Succeeded,
    )
    .await;
    let value: serde_json::Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(value["bodyTruncated"], true);
    assert_eq!(
        call["usage"],
        json!({"resultCount": 2, "estimatedCostUsd": 0.007})
    );
    assert_eq!(execution.field("usage.result_count"), Some("2"));
    assert_eq!(execution.field("usage.estimated_cost_usd"), Some("0.007"));
    assert_eq!(execution.field("usage.input_tokens"), None);
}

#[tokio::test]
async fn image_usage_survives_a_denied_attachment_after_streaming() {
    let body = format!(
        r#"{{"data":[{{"b64_json":"PRIVATE{}"}}],"usage":{{"input_tokens":3,"output_tokens":5,"total_tokens":8,"extra":"PRIVATE"}}}}"#,
        "A".repeat(131072)
    );
    let UsageProbe {
        execution, call, ..
    } = probe_usage(
        Some("gptImage"),
        &body,
        json!({"assetMode":"stream","references":[]}),
        dekopon_capability::InvocationOutcome::Failed,
    )
    .await;
    assert_eq!(execution.field("outcome"), Some("Failed"));
    assert_eq!(execution.field("error.code"), Some("denied"));
    assert_eq!(
        call["usage"],
        json!({"inputTokens": 3, "outputTokens": 5, "totalTokens": 8})
    );
    assert_eq!(execution.field("usage.input_tokens"), Some("3"));
    assert_eq!(execution.field("usage.output_tokens"), Some("5"));
    assert_eq!(execution.field("usage.total_tokens"), Some("8"));
    assert_eq!(execution.field("usage.result_count"), None);
}

#[tokio::test]
async fn partial_image_usage_keeps_zero_and_omits_the_missing_total() {
    let UsageProbe {
        execution, call, ..
    } = probe_usage(
        Some("gptImage"),
        r#"{"usage":{"input_tokens":0,"output_tokens":42},"results":[{}]}"#,
        json!({"method":"POST"}),
        dekopon_capability::InvocationOutcome::Succeeded,
    )
    .await;
    assert_eq!(call["usage"], json!({"inputTokens":0, "outputTokens":42}));
    assert_eq!(execution.field("usage.input_tokens"), Some("0"));
    assert_eq!(execution.field("usage.output_tokens"), Some("42"));
    assert_eq!(execution.field("usage.total_tokens"), None);
    assert_eq!(execution.field("usage.result_count"), None);
}

#[tokio::test]
async fn unconfigured_or_unreadable_usage_leaves_execution_unchanged() {
    for (format, body) in [
        (
            None,
            r#"{"results":[],"costDollars":{"total":2},"usage":{"total_tokens":9}}"#,
        ),
        (Some("exa"), r#"{"text":"PRIVATE"}"#),
        (Some("gptImage"), r#"{"usage":{"input_tokens":"PRIVATE"}}"#),
        (Some("exa"), r#"{"results":[],"costDollars":"#),
    ] {
        let UsageProbe {
            execution, call, ..
        } = probe_usage(
            format,
            body,
            json!({"method":"POST"}),
            dekopon_capability::InvocationOutcome::Succeeded,
        )
        .await;
        for key in [
            "usage.result_count",
            "usage.estimated_cost_usd",
            "usage.input_tokens",
            "usage.output_tokens",
            "usage.total_tokens",
        ] {
            assert_eq!(execution.field(key), None, "{execution:?}");
        }
        assert!(call.get("usage").is_none());
    }
}
