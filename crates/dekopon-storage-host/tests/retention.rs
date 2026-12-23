#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests own their threads and synchronization"
)]

use std::{
    fs::{self, File, FileTimes},
    os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _},
    time::{Duration, SystemTime},
};

use dekopon_capability::{StorageAccess, StorageInterface, StorageRetention, StorageScope};
use dekopon_storage_host::{
    GrantContinuity, RetentionPolicies, StorageGrantRequest, StorageHost, StorageLimits,
};

fn request(
    scope: StorageScope,
    subject: &str,
    agent: &str,
    provider: &str,
    conversation: &str,
    surface: &[u8],
) -> StorageGrantRequest {
    request_at(
        scope,
        subject,
        agent,
        provider,
        "slack",
        "scientist-slack",
        conversation,
        surface,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "reshaped by the unit that next rewrites this"
)]
fn request_at(
    scope: StorageScope,
    subject: &str,
    agent: &str,
    provider: &str,
    kind: &str,
    transport: &str,
    conversation: &str,
    surface: &[u8],
) -> StorageGrantRequest {
    StorageGrantRequest::new(
        "retention-invocation".parse().unwrap(),
        "probe.vfs".parse().unwrap(),
        provider.parse().unwrap(),
        StorageInterface::Jsonl,
        StorageAccess::ReadWrite,
        scope,
        agent.parse().unwrap(),
        subject.parse().unwrap(),
        kind,
        transport,
        "c0123abc",
        conversation,
        if scope == StorageScope::PrivateConversation {
            GrantContinuity::Paranoid {
                surface: surface.to_vec(),
            }
        } else {
            GrantContinuity::Relaxed
        },
    )
}

fn policies(retention: StorageRetention) -> RetentionPolicies {
    RetentionPolicies::from([(
        ("storage-probe".parse().unwrap(), StorageScope::Agent),
        retention,
    )])
}

fn base(root: &std::path::Path, token: &str) -> std::path::PathBuf {
    root.join("namespaces").join(token)
}

fn logical_usage(directory: &std::path::Path) -> (u64, u64) {
    let mut bytes = 0;
    let mut entries = 0;
    for entry in fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        // The workspace pools keep their own quota, outside the namespace root's.
        if entry.file_name() == "workspace" {
            continue;
        }
        let metadata = entry.metadata().unwrap();
        entries += 1;
        bytes += 4096;
        if metadata.is_dir() {
            let (child_bytes, child_entries) = logical_usage(&entry.path());
            bytes += child_bytes;
            entries += child_entries;
        } else {
            bytes += metadata.len();
        }
    }
    (bytes, entries)
}

fn old_marker(path: &std::path::Path) {
    File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_times(FileTimes::new().set_modified(SystemTime::now() - Duration::from_secs(60)))
        .unwrap();
}

#[test]
fn an_instance_survives_transport_changes_and_is_private_to_its_agent_and_principal() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let at = |agent, principal, discord| {
        let (subject, kind, transport, conversation) = if discord {
            (
                "drn:discord:user::123",
                "discord",
                "scientist-discord",
                "456",
            )
        } else {
            (
                "drn:slack:user:t0123abc:u9xyz",
                "slack",
                "scientist-slack",
                "thread-1",
            )
        };
        request_at(
            StorageScope::Instance,
            subject,
            agent,
            "storage-probe",
            kind,
            transport,
            conversation,
            b"same",
        )
        .with_principal(principal)
    };
    let alice = "alice".parse::<dekopon_core::PrincipalId>().unwrap();
    let slack = host
        .prepare_grant(at("reviewer", alice.clone(), false))
        .unwrap();
    let namespace = slack.namespace().to_owned();
    assert_eq!(
        namespace,
        host.prepare_grant(at("reviewer", alice.clone(), true))
            .unwrap()
            .namespace()
    );
    assert_ne!(
        namespace,
        host.prepare_grant(at("reviewer", "bob".parse().unwrap(), false))
            .unwrap()
            .namespace()
    );
    assert_ne!(
        namespace,
        host.prepare_grant(at("other", alice, false))
            .unwrap()
            .namespace()
    );

    drop(slack.materialize().unwrap());
    old_marker(&base(&root, &namespace).join("last-used"));
    let policies = RetentionPolicies::from([(
        ("storage-probe".parse().unwrap(), StorageScope::Instance),
        StorageRetention::IdleTtl(Duration::from_secs(30)),
    )]);
    assert_eq!(host.sweep(&policies).unwrap().deleted, 1);
    assert!(!base(&root, &namespace).exists());
}

#[test]
fn private_shared_and_agent_scopes_have_distinct_resolved_identities() {
    let temporary = tempfile::tempdir().unwrap();
    let host = StorageHost::open(
        temporary.path().canonicalize().unwrap().join("storage"),
        StorageLimits::default(),
    )
    .unwrap();
    let token = |scope, subject, agent, provider, conversation| {
        host.prepare_grant(request(
            scope,
            subject,
            agent,
            provider,
            conversation,
            b"same",
        ))
        .unwrap()
        .namespace()
        .to_owned()
    };
    let private = StorageScope::PrivateConversation;
    let shared = StorageScope::SharedConversation;
    let agent = StorageScope::Agent;
    let a = "drn:slack:user:t0123abc:u9xyz";
    let b = "drn:slack:user:t0123abc:u8xyz";
    assert_eq!(
        token(private, a, "reviewer", "storage-probe", "thread-1"),
        "6b2bba73389f531924dac95bb3fe66cd5c38298c911047b79a41c01cbd1494da"
    );
    assert_ne!(
        token(private, a, "reviewer", "storage-probe", "thread-1"),
        token(private, b, "reviewer", "storage-probe", "thread-1")
    );
    assert_eq!(
        token(shared, a, "reviewer", "storage-probe", "thread-1"),
        token(shared, b, "reviewer", "storage-probe", "thread-1")
    );
    assert_ne!(
        token(shared, a, "reviewer", "storage-probe", "thread-1"),
        token(shared, a, "reviewer", "storage-probe", "thread-2")
    );
    assert_eq!(
        token(agent, a, "reviewer", "storage-probe", "thread-1"),
        token(agent, b, "reviewer", "storage-probe", "thread-2")
    );
    assert_ne!(
        token(agent, a, "reviewer", "storage-probe", "thread-1"),
        token(agent, a, "other", "storage-probe", "thread-1")
    );
    assert_ne!(
        token(agent, a, "reviewer", "storage-probe", "thread-1"),
        token(agent, a, "reviewer", "other-probe", "thread-1")
    );
    assert_ne!(
        token(agent, a, "reviewer", "storage-probe", "thread-1"),
        token(shared, a, "reviewer", "storage-probe", "thread-1")
    );
    let cross_transport = |scope| {
        host.prepare_grant(request_at(
            scope,
            "drn:discord:user::123456789012345678",
            "reviewer",
            "storage-probe",
            "discord",
            "discord-server",
            "other-thread",
            b"same",
        ))
        .unwrap()
        .namespace()
        .to_owned()
    };
    assert_eq!(
        token(agent, a, "reviewer", "storage-probe", "thread-1"),
        cross_transport(agent)
    );
    assert_ne!(
        token(shared, a, "reviewer", "storage-probe", "thread-1"),
        cross_transport(shared)
    );
    for (scope, file, conversation) in [
        (agent, "shared.jsonl", "thread-2"),
        (shared, "conversation.jsonl", "thread-1"),
    ] {
        let make = |subject, conversation, surface: &[u8]| {
            request(
                scope,
                subject,
                "reviewer",
                "storage-probe",
                conversation,
                surface,
            )
        };
        let mut writer = host
            .begin(host.grant(make(a, "thread-1", b"broad")).unwrap())
            .unwrap();
        writer.jsonl_append(file, 0, br#"{"shared":true}"#).unwrap();
        writer.commit().unwrap();
        let mut reader = host
            .begin(host.grant(make(b, conversation, b"narrow")).unwrap())
            .unwrap();
        assert!(reader.jsonl_size(file).unwrap() > 0);
        match scope {
            StorageScope::Agent => {
                reader.commit().unwrap();
                let mut third = host
                    .begin(
                        host.grant(request_at(
                            agent,
                            "drn:discord:user::123456789012345678",
                            "reviewer",
                            "storage-probe",
                            "discord",
                            "discord-server",
                            "other-thread",
                            b"other-authority",
                        ))
                        .unwrap(),
                    )
                    .unwrap();
                assert!(third.jsonl_size(file).unwrap() > 0);
                third.commit().unwrap();
            }
            StorageScope::SharedConversation => {
                reader.finish_read().unwrap();
                let mut elsewhere = host
                    .begin(host.grant(make(b, "thread-2", b"narrow")).unwrap())
                    .unwrap();
                assert!(matches!(
                    elsewhere.jsonl_size(file),
                    Err(dekopon_storage_host::StorageHostError::NotFound)
                ));
                elsewhere.finish_read().unwrap();
            }
            StorageScope::PrivateConversation | StorageScope::Space | StorageScope::Instance => {
                unreachable!()
            }
        }
    }
}

#[test]
fn keep_and_legacy_are_preserved_while_expired_agent_data_is_removed_and_quota_reused() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let limits = StorageLimits {
        max_namespaces: 1,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits).unwrap();
    let first = request(
        StorageScope::Agent,
        "drn:slack:user:t0123abc:u9xyz",
        "reviewer",
        "storage-probe",
        "thread-1",
        b"first",
    );
    let token = host
        .prepare_grant(request(
            StorageScope::Agent,
            "drn:slack:user:t0123abc:u9xyz",
            "reviewer",
            "storage-probe",
            "thread-1",
            b"first",
        ))
        .unwrap()
        .namespace()
        .to_owned();
    host.begin(host.grant(first).unwrap())
        .unwrap()
        .commit()
        .unwrap();
    old_marker(&base(&root, &token).join("last-used"));
    assert_eq!(host.sweep(&RetentionPolicies::new()).unwrap().deleted, 0);
    assert_eq!(
        host.sweep(&policies(StorageRetention::Keep))
            .unwrap()
            .deleted,
        0
    );
    assert_eq!(
        host.sweep(&policies(StorageRetention::IdleTtl(Duration::from_secs(
            30
        ))))
        .unwrap()
        .deleted,
        1
    );
    assert!(!base(&root, &token).exists());
    let second = request(
        StorageScope::PrivateConversation,
        "drn:slack:user:t0123abc:u9xyz",
        "reviewer",
        "storage-probe",
        "thread-2",
        b"second",
    );
    host.begin(host.grant(second).unwrap())
        .unwrap()
        .commit()
        .unwrap();
    let private_base = fs::read_dir(root.join("namespaces"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    fs::remove_file(private_base.join("identity")).unwrap();
    fs::remove_file(private_base.join("last-used")).unwrap();
    assert_eq!(
        host.sweep(&RetentionPolicies::from([(
            (
                "storage-probe".parse().unwrap(),
                StorageScope::PrivateConversation
            ),
            StorageRetention::IdleTtl(Duration::from_millis(1))
        )]))
        .unwrap()
        .deleted,
        0
    );
    assert!(private_base.exists());
    host.begin(
        host.grant(request(
            StorageScope::PrivateConversation,
            "drn:slack:user:t0123abc:u9xyz",
            "reviewer",
            "storage-probe",
            "thread-2",
            b"second",
        ))
        .unwrap(),
    )
    .unwrap()
    .finish_read()
    .unwrap();
    assert!(private_base.join("identity").exists());
    assert!(private_base.join("last-used").exists());
}

#[test]
fn admitted_reads_refresh_mtime_and_future_markers_and_busy_leases_are_not_expired() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let make = || {
        request(
            StorageScope::Agent,
            "drn:slack:user:t0123abc:u9xyz",
            "reviewer",
            "storage-probe",
            "thread-1",
            b"same",
        )
    };
    let token = host.prepare_grant(make()).unwrap().namespace().to_owned();
    host.begin(host.grant(make()).unwrap())
        .unwrap()
        .finish_read()
        .unwrap();
    let marker = base(&root, &token).join("last-used");
    old_marker(&marker);
    let old = fs::metadata(&marker).unwrap().modified().unwrap();
    host.begin(host.grant(make()).unwrap())
        .unwrap()
        .finish_read()
        .unwrap();
    assert!(fs::metadata(&marker).unwrap().modified().unwrap() > old);
    let ttl = policies(StorageRetention::IdleTtl(Duration::from_secs(10)));
    assert_eq!(host.sweep(&ttl).unwrap().deleted, 0);
    File::options()
        .write(true)
        .open(&marker)
        .unwrap()
        .set_times(FileTimes::new().set_modified(SystemTime::now() + Duration::from_secs(60)))
        .unwrap();
    let future = fs::metadata(&marker).unwrap().modified().unwrap();
    host.begin(host.grant(make()).unwrap())
        .unwrap()
        .finish_read()
        .unwrap();
    assert!(fs::metadata(&marker).unwrap().modified().unwrap() >= future);
    assert_eq!(host.sweep(&ttl).unwrap().deleted, 0);
    old_marker(&marker);
    let held = host.grant(make()).unwrap();
    old_marker(&marker);
    assert_eq!(host.sweep(&ttl).unwrap().deleted, 0);
    drop(held);
    assert_eq!(host.sweep(&ttl).unwrap().deleted, 1);
}

#[test]
fn missing_or_corrupt_metadata_cannot_authorize_deletion() {
    use std::os::unix::fs::PermissionsExt as _;
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let make = || {
        request(
            StorageScope::Agent,
            "drn:slack:user:t0123abc:u9xyz",
            "reviewer",
            "storage-probe",
            "thread-1",
            b"same",
        )
    };
    let token = host.prepare_grant(make()).unwrap().namespace().to_owned();
    host.begin(host.grant(make()).unwrap())
        .unwrap()
        .commit()
        .unwrap();
    let path = base(&root, &token);
    old_marker(&path.join("last-used"));
    let ttl = policies(StorageRetention::IdleTtl(Duration::from_secs(10)));
    fs::remove_file(path.join("last-used")).unwrap();
    assert_eq!(host.sweep(&ttl).unwrap().deleted, 0);
    fs::write(path.join("last-used"), b"not-a-marker").unwrap();
    fs::set_permissions(path.join("last-used"), fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(host.sweep(&ttl).unwrap().errors, 1);
    let refusal = host.grant(make());
    assert!(
        matches!(
            refusal,
            Err(dekopon_storage_host::StorageHostError::Corrupt {
                scope: "last-used",
                ..
            })
        ),
        "{refusal:?}"
    );
    fs::write(path.join("last-used"), b"").unwrap();
    fs::write(path.join("identity"), b"broken").unwrap();
    assert_eq!(host.sweep(&ttl).unwrap().errors, 1);
    assert!(path.exists());
}

fn in_every_conversation_and_agent_scope(
    check: impl Fn(&StorageHost, &std::path::Path, &dyn Fn() -> StorageGrantRequest),
) {
    for scope in [
        StorageScope::PrivateConversation,
        StorageScope::SharedConversation,
        StorageScope::Agent,
        StorageScope::Instance,
    ] {
        println!("{scope:?}");
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap().join("storage");
        let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
        let make = || {
            request(
                scope,
                "drn:slack:user:t0123abc:u9xyz",
                "reviewer",
                "storage-probe",
                "thread-1",
                b"same",
            )
            .with_principal("alice".parse().unwrap())
        };
        let path = base(&root, host.prepare_grant(make()).unwrap().namespace());
        check(&host, &path, &make);
    }
}

fn empty_private_file(path: &std::path::Path) {
    File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
}

#[test]
fn a_used_folder_that_lost_its_last_files_opens_with_its_data() {
    for lost in [&["last-used"][..], &["last-used", "identity"]] {
        in_every_conversation_and_agent_scope(|host, path, make| {
            let mut writer = host.begin(host.grant(make()).unwrap()).unwrap();
            let size = writer
                .jsonl_append("turns.jsonl", 0, br#"{"one":true}"#)
                .unwrap();
            writer.commit().unwrap();
            let identity = fs::read(path.join("identity")).unwrap();
            for name in lost {
                fs::remove_file(path.join(name)).unwrap();
            }
            let mut reader = host.begin(host.grant(make()).unwrap()).unwrap();
            assert_eq!(reader.jsonl_size("turns.jsonl").unwrap(), size);
            reader.finish_read().unwrap();
            assert_eq!(fs::read(path.join("identity")).unwrap(), identity);
            assert_eq!(fs::read(path.join("last-used")).unwrap(), b"");
        });
    }
}

#[test]
fn a_new_folder_cut_off_before_its_last_files_is_finished() {
    for made in [&["base.lock"][..], &[]] {
        in_every_conversation_and_agent_scope(|host, path, make| {
            fs::DirBuilder::new().mode(0o700).create(path).unwrap();
            for name in made {
                empty_private_file(&path.join(name));
            }
            drop(host.grant(make()).unwrap());
            assert!(path.join("identity").exists());
            assert!(path.join("last-used").exists());
        });
    }
}

#[test]
fn a_folder_with_a_wrong_or_unreadable_identity_stays_refused() {
    in_every_conversation_and_agent_scope(|host, path, make| {
        drop(host.grant(make()).unwrap());
        let other = fs::read_to_string(path.join("identity"))
            .unwrap()
            .replace("reviewer", "intruder");
        for wrong in [other.as_str(), "broken", ""] {
            fs::write(path.join("identity"), wrong).unwrap();
            for marked in [true, false] {
                if !marked {
                    fs::remove_file(path.join("last-used")).unwrap();
                }
                let refusal = host.grant(make());
                assert!(
                    matches!(
                        refusal,
                        Err(dekopon_storage_host::StorageHostError::Corrupt { .. })
                    ),
                    "{wrong:?} {marked} {refusal:?}"
                );
                assert_eq!(path.join("last-used").exists(), marked);
            }
            empty_private_file(&path.join("last-used"));
        }
    });
}

#[test]
fn concurrent_grant_and_sweep_never_recreate_a_path_behind_an_unlinked_lease() {
    use std::sync::{Arc, Barrier};
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let make = || {
        request(
            StorageScope::Agent,
            "drn:slack:user:t0123abc:u9xyz",
            "reviewer",
            "storage-probe",
            "thread-1",
            b"same",
        )
    };
    let token = host.prepare_grant(make()).unwrap().namespace().to_owned();
    let ttl = policies(StorageRetention::IdleTtl(Duration::from_secs(10)));
    host.begin(host.grant(make()).unwrap())
        .unwrap()
        .commit()
        .unwrap();
    for _ in 0..20 {
        old_marker(&base(&root, &token).join("last-used"));
        let barrier = Arc::new(Barrier::new(2));
        let worker = host.clone();
        let start = Arc::clone(&barrier);
        let policy = ttl.clone();
        let sweep = std::thread::spawn(move || {
            start.wait();
            worker.sweep(&policy).unwrap()
        });
        barrier.wait();
        host.begin(host.grant(make()).unwrap())
            .unwrap()
            .finish_read()
            .unwrap();
        let _ = sweep.join().unwrap();
        assert!(base(&root, &token).join("base.lock").exists());
        assert!(base(&root, &token).join("identity").exists());
        host.begin(host.grant(make()).unwrap())
            .unwrap()
            .finish_read()
            .unwrap();
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    clippy::wildcard_enum_match_arm,
    reason = "one long test scenario"
)]
fn partial_sweep_preserves_metadata_and_releases_quota() {
    use std::os::unix::fs::PermissionsExt as _;

    #[derive(Clone, Copy, Debug)]
    enum Ceiling {
        Namespaces,
        Bytes,
        Entries,
    }
    for ceiling in [Ceiling::Namespaces, Ceiling::Bytes, Ceiling::Entries] {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap().join("storage");
        let seed = StorageHost::open(
            &root,
            StorageLimits {
                max_namespaces: match ceiling {
                    Ceiling::Namespaces => 1,
                    _ => StorageLimits::default().max_namespaces,
                },
                ..StorageLimits::default()
            },
        )
        .unwrap();
        let make = |surface: &[u8]| {
            request(
                StorageScope::PrivateConversation,
                "drn:slack:user:t0123abc:u9xyz",
                "reviewer",
                "storage-probe",
                "thread-1",
                surface,
            )
        };
        let token = seed
            .prepare_grant(make(b"a"))
            .unwrap()
            .namespace()
            .to_owned();
        let path = base(&root, &token);
        let mut first_generation = None;
        let mut pointers = Vec::new();
        for surface in [b"a".as_slice(), b"b"] {
            let mut handle = seed.begin(seed.grant(make(surface)).unwrap()).unwrap();
            handle
                .jsonl_append("turns.jsonl", 0, br#"{"one":true}"#)
                .unwrap();
            handle.commit().unwrap();
            pointers.push(fs::read(path.join("current")).unwrap());
            if first_generation.is_none() {
                first_generation = Some(
                    fs::read_dir(&path)
                        .unwrap()
                        .map(|entry| entry.unwrap().path())
                        .find(|entry| entry.is_dir())
                        .unwrap(),
                );
            }
        }
        let mut generations = fs::read_dir(&path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|entry| entry.is_dir())
            .collect::<Vec<_>>();
        generations.sort();
        assert_eq!(generations.len(), 2);
        let current = match ceiling {
            Ceiling::Namespaces => 0,
            Ceiling::Bytes | Ceiling::Entries => 1,
        };
        let (retained_pointer, current_surface): (&[u8], &[u8]) =
            if generations[current] == first_generation.unwrap() {
                (&pointers[0], b"a")
            } else {
                (&pointers[1], b"b")
            };
        fs::write(path.join("current"), retained_pointer).unwrap();
        let baseline = logical_usage(&root);
        let limits = StorageLimits {
            max_root_bytes: if matches!(ceiling, Ceiling::Bytes) {
                baseline.0
            } else {
                StorageLimits::default().max_root_bytes
            },
            startup_max_entries: if matches!(ceiling, Ceiling::Entries) {
                baseline.1
            } else {
                StorageLimits::default().startup_max_entries
            },
            max_namespaces: 2,
            max_namespace_bytes: 32 * 1024,
            max_file_bytes: 4096,
            max_files_per_namespace: 4,
            ..StorageLimits::default()
        };
        let host = match ceiling {
            Ceiling::Namespaces => seed,
            Ceiling::Bytes | Ceiling::Entries => {
                drop(seed);
                let host = StorageHost::open(&root, limits).unwrap();
                let mut before = host
                    .begin(host.grant(make(current_surface)).unwrap())
                    .unwrap();
                assert!(
                    matches!(
                        before.jsonl_append("extra.jsonl", 0, br#"{"extra":true}"#),
                        Err(dekopon_storage_host::StorageHostError::QuotaExceeded)
                    ),
                    "{ceiling:?}"
                );
                drop(before);
                host
            }
        };

        let protected = generations[1].join("data");
        fs::set_permissions(&protected, fs::Permissions::from_mode(0o500)).unwrap();
        old_marker(&path.join("last-used"));
        let ttl = RetentionPolicies::from([(
            (
                "storage-probe".parse().unwrap(),
                StorageScope::PrivateConversation,
            ),
            StorageRetention::IdleTtl(Duration::from_secs(10)),
        )]);
        assert_eq!(host.sweep(&ttl).unwrap().errors, 1, "{ceiling:?}");
        fs::set_permissions(&protected, fs::Permissions::from_mode(0o700)).unwrap();
        match ceiling {
            Ceiling::Namespaces => {
                assert!(path.join("identity").exists());
                assert!(path.join("last-used").exists());
                assert_eq!(fs::read(path.join("current")).unwrap(), retained_pointer);
                let reset = host.grant(make(current_surface)).unwrap_err();
                assert!(reset.namespace_reset(), "{reset:?}");
            }
            Ceiling::Bytes | Ceiling::Entries => {
                let after_partial = logical_usage(&root);
                assert!(
                    after_partial.0 < baseline.0 && after_partial.1 < baseline.1,
                    "{ceiling:?}"
                );
                assert!(path.join("current").exists(), "{ceiling:?}");
                let mut after = host
                    .begin(host.grant(make(current_surface)).unwrap())
                    .unwrap();
                assert!(after.jsonl_size("turns.jsonl").unwrap() > 0, "{ceiling:?}");
                after
                    .jsonl_append("extra.jsonl", 0, br#"{"extra":true}"#)
                    .unwrap();
                after.commit().unwrap();
            }
        }

        old_marker(&path.join("last-used"));
        assert_eq!(host.sweep(&ttl).unwrap().deleted, 1, "{ceiling:?}");
        assert!(!path.exists(), "{ceiling:?}");
        host.begin(
            host.grant(request(
                StorageScope::Agent,
                "drn:slack:user:t0123abc:u9xyz",
                "reviewer",
                "storage-probe",
                "thread-2",
                b"new",
            ))
            .unwrap(),
        )
        .unwrap()
        .commit()
        .unwrap();
    }
}

#[test]
fn idle_space_storage_is_swept_with_its_configured_retention() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let make = || {
        request(
            StorageScope::Space,
            "drn:slack:user:t0123abc:u9xyz",
            "reviewer",
            "storage-probe",
            "thread-1",
            b"same",
        )
        .with_space_key(Some(dekopon_core::SpaceKey {
            agent: "reviewer".parse().unwrap(),
            transport: "scientist-slack".to_owned().into(),
            workspace: Some("t0123abc".to_owned().into()),
            channel: "c0123abc".to_owned().into(),
        }))
    };
    let token = host.prepare_grant(make()).unwrap().namespace().to_owned();
    host.begin(host.grant(make()).unwrap())
        .unwrap()
        .commit()
        .unwrap();
    old_marker(&base(&root, &token).join("last-used"));
    let policies = RetentionPolicies::from([(
        ("storage-probe".parse().unwrap(), StorageScope::Space),
        StorageRetention::IdleTtl(Duration::from_secs(30)),
    )]);
    assert_eq!(host.sweep(&policies).unwrap().deleted, 1);
}

#[test]
fn a_long_space_identity_can_be_reopened_read_and_swept() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let agent = "a".repeat(253);
    let transport = "t".repeat(253);
    let make = || {
        request_at(
            StorageScope::Space,
            "drn:slack:user:t0123abc:u9xyz",
            &agent,
            "storage-probe",
            "slack",
            &transport,
            "thread-1",
            b"same",
        )
        .with_space_key(Some(dekopon_core::SpaceKey {
            agent: agent.parse().unwrap(),
            transport: transport.clone().into(),
            workspace: Some("t0123abc".to_owned().into()),
            channel: "cspace".to_owned().into(),
        }))
    };
    let token = {
        let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
        let prepared = host.prepare_grant(make()).unwrap();
        let token = prepared.namespace().to_owned();
        let mut writer = host.begin(prepared.materialize().unwrap()).unwrap();
        writer
            .jsonl_append("rows.jsonl", 0, br#"{"space":true}"#)
            .unwrap();
        writer.commit().unwrap();
        token
    };
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let mut reader = host.begin(host.grant(make()).unwrap()).unwrap();
    assert_eq!(
        reader.jsonl_read_chunk("rows.jsonl", 0, 64).unwrap().bytes,
        b"{\"space\":true}\n"
    );
    reader.finish_read().unwrap();
    old_marker(&base(&root, &token).join("last-used"));
    let policies = RetentionPolicies::from([(
        ("storage-probe".parse().unwrap(), StorageScope::Space),
        StorageRetention::IdleTtl(Duration::from_secs(30)),
    )]);
    assert_eq!(host.sweep(&policies).unwrap().deleted, 1);
}
