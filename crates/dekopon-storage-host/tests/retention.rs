#![cfg(test)]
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

mod common;

use common::{save, size};
use dekopon_capability::{StorageAccess, StorageInterface, StorageRetention, StorageScope};
use dekopon_storage_host::{
    RetentionPolicies, StorageGrantRequest, StorageHost, StorageHostError, StorageLimit,
    StorageLimits,
};
use dekopon_test_support::{CaptureLayer, Record, snapshot_tree};
use tracing_subscriber::layer::SubscriberExt as _;

fn request(
    scope: StorageScope,
    agent: &str,
    provider: &str,
    conversation: &str,
) -> StorageGrantRequest {
    request_at(
        scope,
        agent,
        provider,
        "slack",
        "scientist-slack",
        conversation,
    )
}

fn request_at(
    scope: StorageScope,
    agent: &str,
    provider: &str,
    kind: &str,
    transport: &str,
    conversation: &str,
) -> StorageGrantRequest {
    StorageGrantRequest::new(
        "retention-invocation".parse().unwrap(),
        "probe.vfs".parse().unwrap(),
        provider.parse().unwrap(),
        StorageInterface::DurableFiles,
        StorageAccess::ReadWrite,
        scope,
        agent.parse().unwrap(),
        kind,
        transport,
        "c0123abc",
        conversation,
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
        let (kind, transport, conversation) = if discord {
            ("discord", "scientist-discord", "456")
        } else {
            ("slack", "scientist-slack", "thread-1")
        };
        request_at(
            StorageScope::Instance,
            agent,
            "storage-probe",
            kind,
            transport,
            conversation,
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
fn a_named_memory_is_one_folder_for_every_agent_and_is_never_swept() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let named = |agent, provider, name: &str| {
        request(StorageScope::Memory, agent, provider, "thread-1")
            .with_memory(Some(name.parse().unwrap()))
    };
    let token = |request| host.prepare_grant(request).unwrap().namespace().to_owned();
    let house = token(named("reviewer", "storage-probe", "house"));
    assert_eq!(house, token(named("other", "other-probe", "house")));
    assert_ne!(house, token(named("reviewer", "storage-probe", "team")));
    assert!(matches!(
        host.prepare_grant(request(
            StorageScope::Memory,
            "reviewer",
            "storage-probe",
            "thread-1"
        )),
        Err(StorageHostError::InvalidArgument)
    ));
    let mut writer = host
        .begin(
            host.grant(named("reviewer", "storage-probe", "house"))
                .unwrap(),
        )
        .unwrap();
    save(&mut writer, "kept.db", 0, b"kept").unwrap();
    writer.commit().unwrap();
    old_marker(&base(&root, &house).join("last-used"));
    let swept = host
        .sweep(&policies(StorageRetention::IdleTtl(Duration::from_secs(
            30,
        ))))
        .unwrap();
    assert_eq!((swept.deleted, swept.errors), (0, 0));
    assert!(base(&root, &house).exists());
}

#[test]
fn shared_and_agent_scopes_have_distinct_resolved_identities() {
    let temporary = tempfile::tempdir().unwrap();
    let host = StorageHost::open(
        temporary.path().canonicalize().unwrap().join("storage"),
        StorageLimits::default(),
    )
    .unwrap();
    let token = |scope, agent, provider, conversation| {
        host.prepare_grant(request(scope, agent, provider, conversation))
            .unwrap()
            .namespace()
            .to_owned()
    };
    let shared = StorageScope::SharedConversation;
    let agent = StorageScope::Agent;
    assert_ne!(
        token(shared, "reviewer", "storage-probe", "thread-1"),
        token(shared, "reviewer", "storage-probe", "thread-2")
    );
    assert_eq!(
        token(agent, "reviewer", "storage-probe", "thread-1"),
        token(agent, "reviewer", "storage-probe", "thread-2")
    );
    assert_ne!(
        token(agent, "reviewer", "storage-probe", "thread-1"),
        token(agent, "other", "storage-probe", "thread-1")
    );
    assert_ne!(
        token(agent, "reviewer", "storage-probe", "thread-1"),
        token(agent, "reviewer", "other-probe", "thread-1")
    );
    assert_ne!(
        token(agent, "reviewer", "storage-probe", "thread-1"),
        token(shared, "reviewer", "storage-probe", "thread-1")
    );
    let on_discord = |scope| {
        request_at(
            scope,
            "reviewer",
            "storage-probe",
            "discord",
            "discord-server",
            "other-thread",
        )
    };
    for (scope, reaches_every_chat) in [(agent, true), (shared, false)] {
        let on_slack = |conversation| request(scope, "reviewer", "storage-probe", conversation);
        let mut writer = host
            .begin(host.grant(on_slack("thread-1")).unwrap())
            .unwrap();
        save(&mut writer, "kept.db", 0, b"kept").unwrap();
        writer.commit().unwrap();
        for (reader, found) in [
            (on_slack("thread-1"), true),
            (on_slack("thread-2"), reaches_every_chat),
            (on_discord(scope), reaches_every_chat),
        ] {
            let mut reader = host.begin(host.grant(reader).unwrap()).unwrap();
            assert_eq!(size(&mut reader, "kept.db").is_some(), found, "{scope:?}");
            reader.finish_read().unwrap();
        }
    }
}

const PRIVATE_FOLDER: &str = "6b2bba73389f531924dac95bb3fe66cd5c38298c911047b79a41c01cbd1494da";

fn write_private_folder(root: &std::path::Path) {
    let folder = base(root, PRIVATE_FOLDER);
    let generation = folder.join("1".repeat(64));
    for directory in [&folder, &generation, &generation.join("data")] {
        fs::DirBuilder::new().mode(0o700).create(directory).unwrap();
    }
    for (path, contents) in [
        (folder.join("base.lock"), ""),
        (folder.join("last-used"), ""),
        (
            folder.join("identity"),
            concat!(
                r#"{"apiVersion":"dekopon.dev/storage-resource/v1alpha1","#,
                r#""scope":"private-conversation","values":["storage-probe","reviewer","#,
                r#""drn:slack:user:t0123abc:u9xyz","slack","scientist-slack","c0123abc","#,
                r#""thread-1"]}"#,
            ),
        ),
        (folder.join("current"), "{}"),
        (generation.join("lease.lock"), ""),
        (
            generation.join("data").join("2".repeat(64)),
            "{\"turn\":1}\n",
        ),
    ] {
        empty_private_file(&path);
        fs::write(path, contents).unwrap();
    }
    old_marker(&folder.join("last-used"));
}

#[test]
fn an_old_private_folder_is_kept_quietly_and_still_counts() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    drop(StorageHost::open(&root, StorageLimits::default()).unwrap());
    let empty = logical_usage(&root).0;
    write_private_folder(&root);
    let used = logical_usage(&root).0;
    let folder = snapshot_tree(&base(&root, PRIVATE_FOLDER));

    let capture = CaptureLayer::workspace();
    tracing::subscriber::with_default(tracing_subscriber::registry().with(capture.clone()), || {
        let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
        for retention in [
            RetentionPolicies::new(),
            policies(StorageRetention::IdleTtl(Duration::from_secs(1))),
        ] {
            let swept = host.sweep(&retention).unwrap();
            assert_eq!((swept.deleted, swept.errors), (0, 0));
        }
    });
    let loud = capture
        .records()
        .into_iter()
        .filter(|record| {
            matches!(
                record,
                Record::Event {
                    level: "WARN" | "ERROR",
                    ..
                }
            )
        })
        .collect::<Vec<_>>();
    assert!(loud.is_empty(), "{loud:?}");
    assert_eq!(snapshot_tree(&base(&root, PRIVATE_FOLDER)), folder);

    let new_folder = |max_root_bytes| {
        let host = StorageHost::open(
            &root,
            StorageLimits {
                max_root_bytes,
                max_namespace_bytes: 32 * 1024,
                max_file_bytes: 4096,
                ..StorageLimits::default()
            },
        )
        .unwrap();
        host.grant(request(
            StorageScope::Agent,
            "reviewer",
            "storage-probe",
            "thread-1",
        ))
        .map(drop)
    };
    assert!(used > empty);
    assert!(matches!(
        new_folder(used),
        Err(StorageHostError::Limit(StorageLimit::RootBytes))
    ));
    assert!(matches!(new_folder(used + 32 * 1024), Ok(())));
}

#[test]
fn keep_and_legacy_are_preserved_while_expired_agent_data_is_removed_and_quota_reused() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let first = request(StorageScope::Agent, "reviewer", "storage-probe", "thread-1");
    let token = host
        .prepare_grant(request(
            StorageScope::Agent,
            "reviewer",
            "storage-probe",
            "thread-1",
        ))
        .unwrap()
        .namespace()
        .to_owned();
    host.begin(host.grant(first).unwrap())
        .unwrap()
        .commit()
        .unwrap();
    drop(host);
    let limits = StorageLimits {
        max_root_bytes: logical_usage(&root).0 + 4 * 4_096,
        max_namespace_bytes: 32 * 1024,
        max_file_bytes: 4_096,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits).unwrap();
    let second = || {
        host.grant(request(
            StorageScope::SharedConversation,
            "reviewer",
            "storage-probe",
            "thread-2",
        ))
    };
    assert!(matches!(
        second(),
        Err(StorageHostError::Limit(StorageLimit::RootBytes))
    ));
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
    host.begin(second().unwrap()).unwrap().commit().unwrap();
    let shared_base = fs::read_dir(root.join("namespaces"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    fs::remove_file(shared_base.join("identity")).unwrap();
    fs::remove_file(shared_base.join("last-used")).unwrap();
    assert_eq!(
        host.sweep(&RetentionPolicies::from([(
            (
                "storage-probe".parse().unwrap(),
                StorageScope::SharedConversation
            ),
            StorageRetention::IdleTtl(Duration::from_millis(1))
        )]))
        .unwrap()
        .deleted,
        0
    );
    assert!(shared_base.exists());
    host.begin(second().unwrap())
        .unwrap()
        .finish_read()
        .unwrap();
    assert!(shared_base.join("identity").exists());
    assert!(shared_base.join("last-used").exists());
}

#[test]
fn admitted_reads_refresh_mtime_and_future_markers_and_busy_leases_are_not_expired() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let make = || request(StorageScope::Agent, "reviewer", "storage-probe", "thread-1");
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
    let make = || request(StorageScope::Agent, "reviewer", "storage-probe", "thread-1");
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
        StorageScope::SharedConversation,
        StorageScope::Agent,
        StorageScope::Instance,
    ] {
        println!("{scope:?}");
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap().join("storage");
        let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
        let make = || {
            request(scope, "reviewer", "storage-probe", "thread-1")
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
            save(&mut writer, "kept.db", 0, b"kept").unwrap();
            writer.commit().unwrap();
            let identity = fs::read(path.join("identity")).unwrap();
            for name in lost {
                fs::remove_file(path.join(name)).unwrap();
            }
            let mut reader = host.begin(host.grant(make()).unwrap()).unwrap();
            assert_eq!(size(&mut reader, "kept.db"), Some(4));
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
    let make = || request(StorageScope::Agent, "reviewer", "storage-probe", "thread-1");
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
fn partial_sweep_preserves_metadata_and_releases_quota() {
    use std::os::unix::fs::PermissionsExt as _;

    #[derive(Clone, Copy, Debug)]
    enum Ceiling {
        Namespaces,
        Bytes,
    }
    for ceiling in [Ceiling::Namespaces, Ceiling::Bytes] {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap().join("storage");
        let seed = StorageHost::open(&root, StorageLimits::default()).unwrap();
        let make = || {
            request(
                StorageScope::SharedConversation,
                "reviewer",
                "storage-probe",
                "thread-1",
            )
        };
        let token = seed.prepare_grant(make()).unwrap().namespace().to_owned();
        let path = base(&root, &token);
        let mut writer = seed.begin(seed.grant(make()).unwrap()).unwrap();
        save(&mut writer, "kept.db", 0, b"kept").unwrap();
        writer.commit().unwrap();
        let current = fs::read_dir(&path)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|entry| entry.is_dir())
            .unwrap();
        // The sweep removes generations in name order and stops at the protected one.
        let (other, protected) = match ceiling {
            Ceiling::Namespaces => {
                let other = path.join("f".repeat(64));
                (other.clone(), other)
            }
            Ceiling::Bytes => (path.join("0".repeat(64)), current),
        };
        for directory in [&other, &other.join("data")] {
            fs::DirBuilder::new().mode(0o700).create(directory).unwrap();
        }
        empty_private_file(&other.join("lease.lock"));
        empty_private_file(&other.join("data").join("a".repeat(64)));
        let protected = protected.join("data");
        let baseline = logical_usage(&root);
        let limits = StorageLimits {
            max_root_bytes: if matches!(ceiling, Ceiling::Bytes) {
                baseline.0
            } else {
                StorageLimits::default().max_root_bytes
            },
            max_namespace_bytes: 32 * 1024,
            max_file_bytes: 4096,
            ..StorageLimits::default()
        };
        drop(seed);
        let host = StorageHost::open(&root, limits).unwrap();
        match ceiling {
            Ceiling::Namespaces => {}
            Ceiling::Bytes => {
                let mut before = host.begin(host.grant(make()).unwrap()).unwrap();
                assert!(
                    matches!(
                        save(&mut before, "extra.db", 0, b"extra"),
                        Err(StorageHostError::Limit(StorageLimit::RootBytes))
                    ),
                    "{ceiling:?}"
                );
            }
        }

        fs::set_permissions(&protected, fs::Permissions::from_mode(0o500)).unwrap();
        old_marker(&path.join("last-used"));
        let ttl = RetentionPolicies::from([(
            (
                "storage-probe".parse().unwrap(),
                StorageScope::SharedConversation,
            ),
            StorageRetention::IdleTtl(Duration::from_secs(10)),
        )]);
        assert_eq!(host.sweep(&ttl).unwrap().errors, 1, "{ceiling:?}");
        fs::set_permissions(&protected, fs::Permissions::from_mode(0o700)).unwrap();
        match ceiling {
            Ceiling::Namespaces => {
                assert!(path.join("identity").exists());
                assert!(path.join("last-used").exists());
                let mut after = host.begin(host.grant(make()).unwrap()).unwrap();
                assert_eq!(size(&mut after, "kept.db"), None);
                after.finish_read().unwrap();
            }
            Ceiling::Bytes => {
                let after_partial = logical_usage(&root);
                assert!(
                    after_partial.0 < baseline.0 && after_partial.1 < baseline.1,
                    "{ceiling:?}"
                );
                let mut after = host.begin(host.grant(make()).unwrap()).unwrap();
                assert_eq!(size(&mut after, "kept.db"), Some(4), "{ceiling:?}");
                save(&mut after, "extra.db", 0, b"extra").unwrap();
                after.commit().unwrap();
            }
        }

        old_marker(&path.join("last-used"));
        let swept = host.sweep(&ttl).unwrap();
        assert_eq!(swept.deleted, 1, "{ceiling:?} {swept:?}");
        assert!(!path.exists(), "{ceiling:?}");
        host.begin(
            host.grant(request(
                StorageScope::Agent,
                "reviewer",
                "storage-probe",
                "thread-2",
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
        request(StorageScope::Space, "reviewer", "storage-probe", "thread-1").with_space_key(Some(
            dekopon_core::SpaceKey {
                agent: "reviewer".parse().unwrap(),
                transport: "scientist-slack".to_owned().into(),
                workspace: Some("t0123abc".to_owned().into()),
                channel: "c0123abc".to_owned().into(),
            },
        ))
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
fn a_long_space_identity_can_be_reopened_and_swept() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap().join("storage");
    let agent = "a".repeat(253);
    let transport = "t".repeat(253);
    let make = || {
        request_at(
            StorageScope::Space,
            &agent,
            "storage-probe",
            "slack",
            &transport,
            "thread-1",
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
        save(&mut writer, "shared.db", 0, b"space").unwrap();
        writer.commit().unwrap();
        token
    };
    let host = StorageHost::open(&root, StorageLimits::default()).unwrap();
    let mut reader = host.begin(host.grant(make()).unwrap()).unwrap();
    assert_eq!(size(&mut reader, "shared.db"), Some(5));
    reader.finish_read().unwrap();
    old_marker(&base(&root, &token).join("last-used"));
    let policies = RetentionPolicies::from([(
        ("storage-probe".parse().unwrap(), StorageScope::Space),
        StorageRetention::IdleTtl(Duration::from_secs(30)),
    )]);
    assert_eq!(host.sweep(&policies).unwrap().deleted, 1);
}
