use super::test_support::local_locked_fixture;
use super::*;

fn skill_component(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut text = String::from("(component");
    for (path, bytes) in files {
        use std::fmt::Write as _;
        write!(&mut text, " (@custom \"dekopon:skill/{path}\" \"").unwrap();
        for byte in *bytes {
            write!(&mut text, "\\{byte:02x}").unwrap();
        }
        text.push_str("\")");
    }
    text.push(')');
    wat::parse_str(text).expect("generated skill component")
}

#[tokio::test]
async fn skills_exports_exact_bytes_modes_and_deterministic_rows_without_changing_store() {
    let directory = tempfile::tempdir().unwrap();
    let first = skill_component(&[
        ("gh/SKILL.md", b"skill\r\n"),
        ("gh/references/a", b"resource"),
        ("gh-review/SKILL.md", b"review"),
    ]);
    let second = skill_component(&[("other/SKILL.md", b"other")]);
    let (manager, paths) =
        local_locked_fixture(directory.path(), &[("gh", first), ("other", second)]).await;
    let before = dekopon_test_support::snapshot_tree(&paths.store);
    let lock = fs::read(&paths.lock_file).unwrap();
    let out = directory.path().join("out");
    let rows = manager.skills(&out).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (
                row.provider.as_str(),
                row.skill.as_str(),
                row.files,
                row.bytes
            ))
            .collect::<Vec<_>>(),
        vec![
            ("gh", "gh", 2, 15),
            ("gh", "gh-review", 1, 6),
            ("other", "other", 1, 5)
        ]
    );
    let tree = dekopon_test_support::snapshot_tree(&out);
    let files = tree
        .iter()
        .filter(|entry| !entry.is_dir)
        .map(|entry| (entry.relative.to_str().unwrap(), entry.contents.as_slice()))
        .collect::<Vec<_>>();
    assert_eq!(
        files,
        vec![
            ("gh/SKILL.md", &b"skill\r\n"[..]),
            ("gh/references/a", &b"resource"[..]),
            ("gh-review/SKILL.md", &b"review"[..]),
            ("other/SKILL.md", &b"other"[..])
        ]
    );
    assert!(
        tree.iter()
            .all(|entry| entry.mode & 0o777 == if entry.is_dir { 0o755 } else { 0o644 })
    );
    assert_eq!(fs::metadata(&out).unwrap().mode() & 0o777, 0o755);
    let again = directory.path().join("again");
    assert_eq!(manager.skills(&again).await.unwrap(), rows);
    let again_tree = dekopon_test_support::snapshot_tree(&again);
    assert_eq!(again_tree, tree);
    assert_eq!(dekopon_test_support::snapshot_tree(&paths.store), before);
    assert_eq!(fs::read(&paths.lock_file).unwrap(), lock);
}

#[tokio::test]
async fn skill_digest_covers_file_paths_and_payloads() {
    let mut digests = BTreeSet::new();
    for (path, payload) in [
        ("gh/a", &b"first"[..]),
        ("gh/b", &b"first"[..]),
        ("gh/a", &b"other"[..]),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let (manager, _) = local_locked_fixture(
            directory.path(),
            &[(
                "gh",
                skill_component(&[("gh/SKILL.md", b"s"), (path, payload)]),
            )],
        )
        .await;
        let rows = manager.skills(&directory.path().join("out")).await.unwrap();
        assert!(digests.insert(rows[0].sha256.clone()));
    }
}

#[tokio::test]
async fn duplicate_provider_skill_names_refuse_before_writing() {
    let directory = tempfile::tempdir().unwrap();
    let component = skill_component(&[("gh-review/SKILL.md", b"review")]);
    let (manager, _) = local_locked_fixture(
        directory.path(),
        &[("gh", component.clone()), ("gh-review", component)],
    )
    .await;
    let out = directory.path().join("out");
    fs::create_dir(&out).unwrap();
    let before = dekopon_test_support::snapshot_tree(&out);
    assert!(matches!(
        manager.skills(&out).await,
        Err(ProviderManagerError::DuplicateSkill { .. })
    ));
    assert_eq!(dekopon_test_support::snapshot_tree(&out), before);
}

#[tokio::test]
async fn nonempty_skill_output_is_preserved() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, _) = local_locked_fixture(
        directory.path(),
        &[("gh", skill_component(&[("gh/SKILL.md", b"s")]))],
    )
    .await;
    let out = directory.path().join("out");
    fs::create_dir(&out).unwrap();
    fs::write(out.join("keep"), b"keep").unwrap();
    let before = dekopon_test_support::snapshot_tree(&out);
    assert!(matches!(
        manager.skills(&out).await,
        Err(ProviderManagerError::SkillOutputNotEmpty { .. })
    ));
    assert_eq!(dekopon_test_support::snapshot_tree(&out), before);
}

#[tokio::test]
async fn mismatched_locked_blob_refuses_before_writing() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, paths) = local_locked_fixture(
        directory.path(),
        &[("gh", skill_component(&[("gh/SKILL.md", b"s")]))],
    )
    .await;
    let source = load_locked_sources(&paths.lock_file, &paths.store, socket::current_uid())
        .await
        .unwrap()
        .remove(0);
    let mut bytes = fs::read(source.path()).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(source.path(), bytes).unwrap();
    let out = directory.path().join("out");
    fs::create_dir(&out).unwrap();
    let before = dekopon_test_support::snapshot_tree(&out);
    assert!(matches!(
        manager.skills(&out).await,
        Err(ProviderManagerError::Host(
            BrokerHostError::ArtifactDigestMismatch { .. }
        ))
    ));
    assert_eq!(dekopon_test_support::snapshot_tree(&out), before);
}
