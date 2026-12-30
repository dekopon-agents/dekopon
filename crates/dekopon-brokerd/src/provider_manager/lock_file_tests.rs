use super::*;

#[tokio::test]
async fn the_v1alpha1_lock_reader_accepts_a_pod_comment() {
    let directory = tempfile::tempdir().unwrap();
    let (_, paths) =
        test_support::local_locked_fixture(directory.path(), &[("probe", vec![1])]).await;
    let bytes = fs::read(&paths.lock_file).unwrap();
    let marked = [b"# dekopon-pod: 0123456789abcdef\n".as_slice(), &bytes].concat();
    assert_eq!(
        decode_lock(&paths.lock_file, &marked).unwrap(),
        decode_lock(&paths.lock_file, &bytes).unwrap()
    );
}

#[test]
fn a_provider_lock_write_leaves_sibling_locks_named_like_legacy_temporaries() {
    let directory = tempfile::tempdir().expect("manager fixture");
    let uid = socket::current_uid();
    let sibling = directory.path().join("providers.tmp-123");
    let path = directory.path().join("providers.tmp-456");
    atomic_write(&sibling, b"sibling lock", uid).unwrap();
    atomic_write(&path, b"previous lock", uid).unwrap();

    let abandoned = directory
        .path()
        .join("providers.tmp-456.tmp-private-abandoned");
    fs::write(&abandoned, b"partial").unwrap();
    atomic_write(&path, b"replacement lock", uid).unwrap();

    assert!(!abandoned.exists());
    assert_eq!(fs::read(&sibling).unwrap(), b"sibling lock");
    assert_eq!(fs::read(&path).unwrap(), b"replacement lock");
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o600);
}

#[test]
fn lock_encoding_is_sorted_stable_and_timestamp_free() {
    let mut lock = ProviderLock {
        api_version: ProviderLockApiVersion::V1Alpha1,
        providers: vec![
            LockedProvider {
                source: "ghcr.io/org/z:1.0.0".to_owned(),
                resolved_version: Some("1.0.0".parse().expect("version")),
                manifest_digest: format!("sha256:{}", "1".repeat(64)),
                component_digest: format!("sha256:{}", "2".repeat(64)),
                component_bytes: 12,
                provider_id: "z".parse().expect("provider"),
                legacy_access: serde::de::IgnoredAny,
            },
            LockedProvider {
                source: "ghcr.io/org/a@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                resolved_version: None,
                manifest_digest: format!("sha256:{}", "a".repeat(64)),
                component_digest: format!("sha256:{}", "b".repeat(64)),
                component_bytes: 34,
                provider_id: "a".parse().expect("provider"),
                legacy_access: serde::de::IgnoredAny,
            },
        ],
    };
    for index in 1..=18 {
        lock.providers.push(LockedProvider {
            source: format!("ghcr.io/org/plugin-{index}:1.0.0"),
            provider_id: format!("plugin-{index}").parse().unwrap(),
            ..lock.providers[0].clone()
        });
    }
    let first = encode_lock(&lock, None).expect("lock encodes");
    let second = encode_lock(&lock, None).expect("lock encodes identically");
    assert_eq!(first, second);
    let text = String::from_utf8(first).expect("YAML is UTF-8");
    assert!(text.find("providerId: a").unwrap() < text.find("providerId: z").unwrap());
    assert!(!text.to_ascii_lowercase().contains("time"));
    assert!(text.ends_with('\n'));
}

#[test]
fn lock_rejects_duplicate_sources_and_provider_ids() {
    let source = "ghcr.io/org/provider:1.0.0".to_owned();
    let provider = LockedProvider {
        source: source.clone(),
        resolved_version: Some("1.0.0".parse().expect("version")),
        manifest_digest: format!("sha256:{}", "1".repeat(64)),
        component_digest: format!("sha256:{}", "2".repeat(64)),
        component_bytes: 12,
        provider_id: "same".parse().expect("provider"),
        legacy_access: serde::de::IgnoredAny,
    };
    let lock = ProviderLock {
        api_version: ProviderLockApiVersion::V1Alpha1,
        providers: vec![provider.clone(), provider],
    };
    let error = validate_lock_shape(&lock).expect_err("duplicates conflict");
    let ProviderManagerError::StateConflicts { problems } = error else {
        panic!("unexpected error: {error}");
    };
    assert_eq!(problems.len(), 3, "{problems:?}");
    assert!(problems.iter().any(|problem| problem.contains("source")));
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("repository"))
    );
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("provider ID"))
    );
}

#[test]
fn lock_binds_digest_sources_and_resolved_versions() {
    let base = LockedProvider {
        source: format!("ghcr.io/org/provider@sha256:{}", "a".repeat(64)),
        resolved_version: None,
        manifest_digest: format!("sha256:{}", "b".repeat(64)),
        component_digest: format!("sha256:{}", "c".repeat(64)),
        component_bytes: 12,
        provider_id: "provider".parse().expect("provider ID"),
        legacy_access: serde::de::IgnoredAny,
    };
    let lock = ProviderLock {
        api_version: ProviderLockApiVersion::V1Alpha1,
        providers: vec![base.clone()],
    };
    assert!(matches!(
        validate_lock_shape(&lock),
        Err(ProviderManagerError::DigestMismatch { reason, .. }) if reason == MANIFEST_DIGEST_MISMATCH
    ));

    let mut tagged = base;
    tagged.source = "ghcr.io/org/provider:1.2.3".to_owned();
    tagged.manifest_digest = format!("sha256:{}", "d".repeat(64));
    tagged.resolved_version = Some("1.2.4".parse().expect("version"));
    let lock = ProviderLock {
        api_version: ProviderLockApiVersion::V1Alpha1,
        providers: vec![tagged],
    };
    assert!(matches!(
        validate_lock_shape(&lock),
        Err(ProviderManagerError::LockMismatch { reason, .. }) if reason == RESOLVED_VERSION_MISMATCH
    ));
}

#[test]
fn an_alias_bomb_provider_state_file_is_refused_as_expansion() {
    assert!(matches!(
        ProviderManagerError::decode_yaml::<serde_yaml::Value>(
            Path::new("providers.lock"),
            crate::config::alias_bomb().as_bytes(),
            "provider lock is not strict valid YAML",
        ),
        Err(ProviderManagerError::Expansion { path, .. }) if path == Path::new("providers.lock")
    ));
}

#[test]
fn strict_yaml_rejects_unknown_fields() {
    let error = serde_yaml::from_str::<ProviderSet>(
        r#"
apiVersion: dekopon.dev/provider-set/v1alpha1
providers:
  - source: ghcr.io/org/provider:1.0.0
    typo: true
"#,
    )
    .expect_err("unknown desired field fails");
    assert!(error.to_string().contains("unknown field"));

    let duplicate = serde_yaml::from_str::<ProviderSet>(
        r#"
apiVersion: dekopon.dev/provider-set/v1alpha1
providers:
  - source: ghcr.io/org/provider:1.0.0
    source: ghcr.io/org/provider:2.0.0
"#,
    )
    .expect_err("duplicate mapping key fails");
    assert!(duplicate.to_string().contains("duplicate field"));
}
