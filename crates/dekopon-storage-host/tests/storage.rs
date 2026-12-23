#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::{
    fs,
    os::unix::fs::{MetadataExt as _, PermissionsExt as _, chown, symlink},
    path::Path,
    sync::{Arc, Barrier, mpsc},
    thread,
};

use dekopon_capability::{StorageAccess, StorageInterface, StorageScope};
use dekopon_core::error_chain;
use dekopon_storage_host::{
    ContinuityCheck, ContinuityPolicy, Durability, GrantContinuity, LegacyContinuity,
    MemoryContinuity, OpenOptions, StorageGrantRequest, StorageHost, StorageHostError,
    StorageLimits, UnprovenDisposition,
};
use dekopon_test_support::{CaptureLayer, snapshot_tree};
use tempfile::TempDir;
use tracing_subscriber::layer::SubscriberExt as _;

fn captured<T>(body: impl FnOnce() -> T) -> (T, CaptureLayer) {
    let capture = CaptureLayer::workspace();
    let value = tracing::subscriber::with_default(
        tracing_subscriber::registry().with(capture.clone()),
        body,
    );
    (value, capture)
}

fn only_base(root: &Path) -> std::path::PathBuf {
    let mut bases = fs::read_dir(root.join("namespaces"))
        .expect("namespace root")
        .map(|entry| entry.expect("base entry").path())
        .collect::<Vec<_>>();
    assert_eq!(bases.len(), 1, "{bases:?}");
    bases.remove(0)
}

fn generations(base: &Path) -> Vec<String> {
    let mut names = fs::read_dir(base)
        .expect("base entries")
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    names.sort();
    names
}

fn fixture() -> (TempDir, std::path::PathBuf) {
    let temporary = tempfile::tempdir().expect("temporary directory");
    let root = temporary
        .path()
        .canonicalize()
        .expect("canonical temporary directory")
        .join("storage");
    (temporary, root)
}

fn vfs_request(invocation: &str, access: StorageAccess) -> StorageGrantRequest {
    StorageGrantRequest::new(
        invocation.parse().expect("invocation"),
        "probe.vfs".parse().expect("capability"),
        "storage-probe".parse().expect("provider"),
        StorageInterface::DurableFiles,
        access,
        StorageScope::PrivateConversation,
        "reviewer".parse().expect("agent"),
        "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
        "slack",
        "scientist-slack",
        "c0123abc",
        "c0123abc:1712345678.000100",
        GrantContinuity::Relaxed,
    )
}

fn scoped_request(
    surface: &[u8],
    continuity: ContinuityPolicy,
    invocation: &str,
    access: StorageAccess,
    subject: &str,
) -> StorageGrantRequest {
    StorageGrantRequest::new(
        invocation.parse().expect("invocation"),
        "memory.chat.record".parse().expect("capability"),
        "memory-chat".parse().expect("provider"),
        StorageInterface::Jsonl,
        access,
        StorageScope::PrivateConversation,
        "reviewer".parse().expect("agent"),
        subject.parse().expect("subject"),
        "slack",
        "scientist-slack",
        "c0123abc",
        "c0123abc:1712345678.000100",
        match continuity {
            ContinuityPolicy::Relaxed => GrantContinuity::Relaxed,
            ContinuityPolicy::Paranoid => GrantContinuity::Paranoid {
                surface: surface.to_vec(),
            },
        },
    )
}

fn request(
    surface: &[u8],
    continuity: ContinuityPolicy,
    invocation: &str,
    access: StorageAccess,
) -> StorageGrantRequest {
    scoped_request(
        surface,
        continuity,
        invocation,
        access,
        "drn:slack:user:t0123abc:u9xyz",
    )
}

fn agent_request(
    invocation: &str,
    provider: &str,
    agent: &str,
    access: StorageAccess,
    namespace: Option<&str>,
) -> StorageGrantRequest {
    durable_request(
        invocation,
        provider,
        agent,
        access,
        namespace,
        StorageScope::Agent,
    )
}

fn durable_request(
    invocation: &str,
    provider: &str,
    agent: &str,
    access: StorageAccess,
    namespace: Option<&str>,
    scope: StorageScope,
) -> StorageGrantRequest {
    StorageGrantRequest::new(
        invocation.parse().expect("invocation"),
        format!("{provider}.exec").parse().expect("capability"),
        provider.parse().expect("provider"),
        StorageInterface::DurableFiles,
        access,
        scope,
        agent.parse().expect("agent"),
        "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
        "slack",
        "scientist-slack",
        "c0123abc",
        "c0123abc:1712345678.000100",
        GrantContinuity::Relaxed,
    )
    .with_shared_namespace(namespace.map(|name| name.parse().expect("namespace")))
}

fn read_shared(host: &StorageHost, request: StorageGrantRequest) -> Option<Vec<u8>> {
    let mut reader = host
        .begin(host.grant(request).expect("reader grant"))
        .expect("reader transaction");
    let read = OpenOptions {
        read: true,
        ..OpenOptions::default()
    };
    let contents = match reader.vfs_open("shared.db", read) {
        Ok(handle) => {
            let bytes = reader.vfs_read_at(handle, 0, 64).expect("read");
            reader.vfs_close(handle).expect("close");
            Some(bytes)
        }
        Err(StorageHostError::NotFound) => None,
        Err(error) => panic!("unexpected open failure: {error:?}"),
    };
    reader.finish_read().expect("finish read");
    contents
}

#[test]
fn an_agent_namespace_without_a_shared_name_keeps_its_directory() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let today = "a4ef29b4cf1b6c037c8569d780da3239a010f7668c2067233823442b0fb3a720";
    for namespace in [None, Some("turso")] {
        let preparation = host
            .prepare_grant(agent_request(
                "default-directory",
                "turso",
                "reviewer",
                StorageAccess::ReadOnly,
                namespace,
            ))
            .expect("preparation");
        assert_eq!(preparation.namespace(), today, "{namespace:?}");
    }
}

#[test]
fn an_instance_request_without_an_authenticated_principal_is_refused() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    assert!(matches!(
        host.prepare_grant(durable_request(
            "missing-principal",
            "turso",
            "reviewer",
            StorageAccess::ReadOnly,
            None,
            StorageScope::Instance,
        )),
        Err(StorageHostError::InvalidArgument)
    ));
}

#[test]
fn a_named_instance_namespace_uses_the_same_token_across_providers() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let prepare = |provider, namespace| {
        host.prepare_grant(
            durable_request(
                "named-instance",
                provider,
                "reviewer",
                StorageAccess::ReadOnly,
                namespace,
                StorageScope::Instance,
            )
            .with_principal("alice".parse().expect("principal")),
        )
        .expect("preparation")
    };
    let turso = prepare("turso", None);
    assert_eq!(
        turso.namespace(),
        prepare("python", Some("turso")).namespace()
    );
    assert_ne!(turso.namespace(), prepare("python", None).namespace());
}

#[test]
fn two_providers_share_one_named_agent_namespace_and_no_other_agent_reaches_it() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let mut writer = host
        .begin(
            host.grant(agent_request(
                "turso-writes",
                "turso",
                "reviewer",
                StorageAccess::ReadWrite,
                None,
            ))
            .expect("writer grant"),
        )
        .expect("writer transaction");
    let handle = writer
        .vfs_open(
            "shared.db",
            OpenOptions {
                read: true,
                write: true,
                create: true,
                ..OpenOptions::default()
            },
        )
        .expect("open");
    writer
        .vfs_write_at(handle, 0, b"from turso")
        .expect("write");
    writer.vfs_close(handle).expect("close");
    writer.commit().expect("commit");

    let mut python = host
        .begin(
            host.grant(agent_request(
                "python-writes",
                "python",
                "reviewer",
                StorageAccess::ReadWrite,
                Some("turso"),
            ))
            .expect("python grant"),
        )
        .expect("python transaction");
    assert_eq!(
        python
            .vfs_stat("shared.db")
            .expect("stat")
            .expect("shared")
            .size,
        10
    );
    let handle = python
        .vfs_open(
            "shared.db",
            OpenOptions {
                read: true,
                write: true,
                ..OpenOptions::default()
            },
        )
        .expect("open shared");
    python.vfs_write_at(handle, 5, b"python").expect("write");
    python.vfs_close(handle).expect("close");
    python.commit().expect("commit");

    assert_eq!(
        read_shared(
            &host,
            agent_request(
                "turso-reads",
                "turso",
                "reviewer",
                StorageAccess::ReadOnly,
                None
            )
        )
        .as_deref(),
        Some(b"from python".as_slice())
    );
    for (invocation, provider, agent, namespace) in [
        ("other-agent", "python", "assistant", Some("turso")),
        ("other-agent-own", "turso", "assistant", None),
        ("python-own", "python", "reviewer", None),
        ("third-name", "python", "reviewer", Some("sqlite")),
    ] {
        assert_eq!(
            read_shared(
                &host,
                agent_request(
                    invocation,
                    provider,
                    agent,
                    StorageAccess::ReadOnly,
                    namespace
                )
            ),
            None,
            "{invocation}"
        );
    }
    assert_eq!(
        fs::read_dir(root.join("namespaces"))
            .expect("namespaces")
            .count(),
        4
    );
}

#[test]
fn authority_bound_never_reopens_an_epoch_after_continuity_changes() {
    for (surface, continuity, limits) in [
        (b"a".as_slice(), ContinuityPolicy::Relaxed, None),
        (b"b".as_slice(), ContinuityPolicy::Paranoid, None),
        (
            b"b".as_slice(),
            ContinuityPolicy::Paranoid,
            Some(StorageLimits {
                max_namespace_bytes: 20 * 1024,
                max_file_bytes: 1,
                ..StorageLimits::default()
            }),
        ),
    ] {
        let (_temporary, root) = fixture();
        let host = StorageHost::open(&root, StorageLimits::default()).expect("host");

        let mut first = host
            .begin(
                host.grant(request(
                    b"a",
                    ContinuityPolicy::Paranoid,
                    "authority-before-change",
                    StorageAccess::ReadWrite,
                ))
                .expect("first authority grant"),
            )
            .expect("first authority transaction");
        first
            .jsonl_append("turns.jsonl", 0, br#"{"oldAuthority":true}"#)
            .expect("first append");
        first.commit().expect("first commit");
        let host = match limits {
            Some(limits) => {
                drop(host);
                StorageHost::open(&root, limits).expect("historical quota is not corruption")
            }
            None => host,
        };
        let mut middle = host
            .begin(
                host.grant(request(
                    surface,
                    continuity,
                    "between-authorities",
                    StorageAccess::ReadOnly,
                ))
                .expect("middle grant"),
            )
            .expect("middle transaction");
        assert!(matches!(
            middle.jsonl_size("turns.jsonl"),
            Err(StorageHostError::NotFound)
        ));
        middle.finish_read().expect("finish middle");

        let mut after = host
            .begin(
                host.grant(request(
                    b"a",
                    ContinuityPolicy::Paranoid,
                    "authority-after-change",
                    StorageAccess::ReadOnly,
                ))
                .expect("second authority grant"),
            )
            .expect("second authority transaction");
        assert!(matches!(
            after.jsonl_size("turns.jsonl"),
            Err(StorageHostError::NotFound)
        ));
        after.finish_read().expect("finish second authority");

        assert_eq!(
            generations(&only_base(&root)).len(),
            3,
            "returning to the original authority must use three generations"
        );
    }
}

#[test]
fn a_second_writer_fails_closed() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("first host");
    assert!(matches!(
        StorageHost::open(&root, StorageLimits::default()),
        Err(StorageHostError::SecondWriter)
    ));
    drop(host);
    StorageHost::open(&root, StorageLimits::default()).expect("the lock went with the first host");
}

#[test]
fn namespace_tokens_are_stable_across_processes() {
    let (_temporary, root) = fixture();
    let (_elsewhere, other_root) = fixture();
    let scope = |invocation: &str, access| {
        request(b"authority", ContinuityPolicy::Paranoid, invocation, access)
    };

    let first = StorageHost::open(&root, StorageLimits::default()).expect("first host");
    let preparation = first
        .prepare_grant(scope("stable-token-write", StorageAccess::ReadWrite))
        .expect("preparation");
    let token = preparation.namespace().to_owned();
    let mut writer = first
        .begin(preparation.materialize().expect("grant"))
        .expect("transaction");
    assert_eq!(
        writer
            .jsonl_append("turns.jsonl", 0, br#"{"turn":1}"#)
            .expect("append"),
        11
    );
    writer.commit().expect("commit");
    drop(first);
    assert_eq!(
        only_base(&root)
            .file_name()
            .expect("base name")
            .to_string_lossy(),
        token
    );

    let second = StorageHost::open(&root, StorageLimits::default()).expect("second host");
    let preparation = second
        .prepare_grant(scope("stable-token-read", StorageAccess::ReadOnly))
        .expect("preparation");
    assert_eq!(preparation.namespace(), token);
    let mut reader = second
        .begin(preparation.materialize().expect("grant"))
        .expect("transaction");
    assert_eq!(reader.jsonl_size("turns.jsonl").expect("retained"), 11);
    assert_eq!(
        reader
            .jsonl_read_chunk("turns.jsonl", 0, 64)
            .expect("read")
            .bytes,
        b"{\"turn\":1}\n"
    );
    reader.finish_read().expect("finish");
    let tree = snapshot_tree(&root)
        .into_iter()
        .map(|entry| entry.relative.to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join(" ");
    for sentinel in [
        "memory-chat",
        "reviewer",
        "drn:slack:user:t0123abc:u9xyz",
        "scientist-slack",
        "c0123abc",
        "turns.jsonl",
    ] {
        assert!(!tree.contains(sentinel), "raw sentinel leaked: {sentinel}");
    }

    let elsewhere = StorageHost::open(&other_root, StorageLimits::default()).expect("other root");
    assert_eq!(
        elsewhere
            .prepare_grant(scope("stable-token-other-root", StorageAccess::ReadOnly))
            .expect("preparation")
            .namespace(),
        token
    );
}

#[test]
fn a_root_from_the_keyed_layout_is_refused_at_open() {
    let keyed = concat!(
        r#"{"apiVersion":"dekopon.dev/provider-storage-layout/v1alpha1","#,
        r#""keyCommitment":"hmac-sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}"#,
        "\n"
    );

    let (_temporary, root) = fixture();
    drop(StorageHost::open(&root, StorageLimits::default()).expect("host"));
    fs::write(root.join("layout"), keyed).expect("keyed layout");
    let retired = root.join("quarantine");
    fs::create_dir(&retired).expect("retired quarantine directory");
    fs::set_permissions(&retired, fs::Permissions::from_mode(0o700)).expect("retired mode");
    let before = tree_snapshot(&root);
    let refused = StorageHost::open(&root, StorageLimits::default());
    let Err(StorageHostError::CorruptLayout { path }) = &refused else {
        panic!("expected a corrupt layout, got {refused:?}");
    };
    assert_eq!(*path, root);
    assert_eq!(
        before,
        tree_snapshot(&root),
        "a refused root keeps every byte"
    );

    fs::remove_dir(&retired).expect("remove quarantine");
    let refused = StorageHost::open(&root, StorageLimits::default());
    let Err(StorageHostError::CorruptLayout { path }) = &refused else {
        panic!("expected a corrupt layout, got {refused:?}");
    };
    assert_eq!(*path, root.join("layout"));
}

#[test]
fn every_trusted_scope_dimension_isolated_from_the_others() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let grant = host
        .grant(request(
            b"authority",
            ContinuityPolicy::Relaxed,
            "writer",
            StorageAccess::ReadWrite,
        ))
        .expect("writer grant");
    let mut transaction = host.begin(grant).expect("writer transaction");
    transaction
        .jsonl_append("turns.jsonl", 0, br#"{"private":true}"#)
        .expect("append");
    transaction.commit().expect("commit");

    let cases: &[&[(usize, &str)]] = &[
        &[(0, "other-provider")],
        &[(1, "other-agent")],
        &[(2, "drn:slack:user:t0123abc:uother")],
        &[(3, "local")],
        &[(4, "other-transport")],
        &[(5, "c999999"), (6, "c999999:1712345678.000100")],
        &[(6, "c0123abc:1712345678.000200")],
    ];
    for (index, replacements) in cases.iter().enumerate() {
        let mut scope = [
            "memory-chat",
            "reviewer",
            "drn:slack:user:t0123abc:u9xyz",
            "slack",
            "scientist-slack",
            "c0123abc",
            "c0123abc:1712345678.000100",
        ];
        for &(dimension, value) in *replacements {
            scope[dimension] = value;
        }
        let [
            provider,
            agent,
            subject,
            kind,
            transport,
            channel,
            conversation,
        ] = scope;
        let grant = host
            .grant(StorageGrantRequest::new(
                format!("reader-{index}").parse().expect("invocation"),
                "memory.chat.recent".parse().expect("capability"),
                provider.parse().expect("provider"),
                StorageInterface::Jsonl,
                StorageAccess::ReadOnly,
                StorageScope::PrivateConversation,
                agent.parse().expect("agent"),
                subject.parse().expect("subject"),
                kind,
                transport,
                channel,
                conversation,
                GrantContinuity::Relaxed,
            ))
            .expect("reader grant");
        let mut transaction = host.begin(grant).expect("reader transaction");
        assert!(matches!(
            transaction.jsonl_size("turns.jsonl"),
            Err(StorageHostError::NotFound)
        ));
        transaction.finish_read().expect("finish read");
    }
}

#[test]
fn exact_file_quota_succeeds_and_one_byte_overflow_mutates_nothing() {
    let (_temporary, root) = fixture();
    let limits = StorageLimits {
        max_file_bytes: 11,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits).expect("host");
    let grant = host
        .grant(request(
            b"authority",
            ContinuityPolicy::Relaxed,
            "quota-write",
            StorageAccess::ReadWrite,
        ))
        .expect("grant");
    let mut transaction = host.begin(grant).expect("transaction");
    assert_eq!(
        transaction
            .jsonl_append("turns.jsonl", 0, br#"{"turn":1}"#)
            .expect("exact bound"),
        11
    );
    transaction.commit().expect("commit exact bound");

    let grant = host
        .grant(request(
            b"authority",
            ContinuityPolicy::Relaxed,
            "quota-deny",
            StorageAccess::ReadWrite,
        ))
        .expect("grant");
    let mut transaction = host.begin(grant).expect("transaction");
    assert!(matches!(
        transaction.jsonl_append("turns.jsonl", 11, b"0"),
        Err(StorageHostError::QuotaExceeded)
    ));
    transaction.abort();

    let grant = host
        .grant(request(
            b"authority",
            ContinuityPolicy::Relaxed,
            "quota-read",
            StorageAccess::ReadOnly,
        ))
        .expect("grant");
    let mut transaction = host.begin(grant).expect("transaction");
    assert_eq!(
        transaction
            .jsonl_size("turns.jsonl")
            .expect("old file remains"),
        11
    );
    transaction.finish_read().expect("finish");
}

#[test]
fn root_initialization_quota_denial_creates_no_layout_entry() {
    let (_temporary, root) = fixture();
    let parent = root.parent().expect("root parent");
    let before = tree_snapshot(parent);
    let limits = StorageLimits {
        max_root_bytes: 3 * 4_096,
        max_namespace_bytes: 8 * 1024,
        max_file_bytes: 1,
        max_files_per_namespace: 1,
        startup_max_entries: 9,
        ..StorageLimits::default()
    };
    assert!(matches!(
        StorageHost::open(&root, limits),
        Err(StorageHostError::QuotaExceeded)
    ));
    assert!(!root.exists());
    assert_eq!(tree_snapshot(parent), before);
}

#[test]
fn namespace_housekeeping_quota_denial_precedes_every_mutation() {
    let (_temporary, root) = fixture();
    let limits = StorageLimits {
        max_namespace_bytes: 3 * 4_096 - 1,
        max_file_bytes: 1,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits).expect("host");
    let before = tree_snapshot(&root);
    let (result, events) = captured(|| {
        host.grant(request(
            b"authority",
            ContinuityPolicy::Relaxed,
            "namespace-housekeeping-denied",
            StorageAccess::ReadOnly,
        ))
    });
    assert!(matches!(result, Err(StorageHostError::QuotaExceeded)));
    assert!(
        events
            .events_where(
                "dekopon_storage_host",
                &[("event", "storage_namespace_slot_refused")]
            )
            .is_empty()
    );
    assert_eq!(before, tree_snapshot(&root));
    assert_eq!(
        fs::read_dir(root.join("namespaces"))
            .expect("namespace root")
            .count(),
        0
    );
}

#[test]
fn read_only_vfs_rejects_every_write_bearing_open_before_a_handle_exists() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let mut writer = host
        .begin(
            host.grant(vfs_request("vfs-seed", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("transaction");
    let handle = writer
        .vfs_open(
            "main.db",
            OpenOptions {
                read: true,
                write: true,
                create: true,
                ..OpenOptions::default()
            },
        )
        .expect("open");
    writer.vfs_write_at(handle, 0, b"seed").expect("write");
    writer.vfs_close(handle).expect("close");
    writer.commit().expect("commit");

    for (index, options) in [
        OpenOptions {
            read: true,
            write: true,
            ..OpenOptions::default()
        },
        OpenOptions {
            read: true,
            write: true,
            delete_on_close: true,
            ..OpenOptions::default()
        },
    ]
    .into_iter()
    .enumerate()
    {
        let mut reader = host
            .begin(
                host.grant(vfs_request(
                    &format!("vfs-read-only-{index}"),
                    StorageAccess::ReadOnly,
                ))
                .expect("grant"),
            )
            .expect("transaction");
        assert!(matches!(
            reader.vfs_open("main.db", options),
            Err(StorageHostError::PermissionDenied)
        ));
        assert_eq!(reader.open_handle_count(), 0);
        reader.abort();
    }
}

#[test]
fn logical_names_reject_traversal_and_separators_without_creating_data_entries() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let mut transaction = host
        .begin(
            host.grant(request(
                b"authority",
                ContinuityPolicy::Relaxed,
                "invalid-logical-names",
                StorageAccess::ReadWrite,
            ))
            .expect("grant"),
        )
        .expect("transaction");
    for name in [
        "../turns.jsonl",
        "/turns.jsonl",
        "nested/turns.jsonl",
        "nested\\turns",
    ] {
        assert!(matches!(
            transaction.jsonl_append(name, 0, br#"{"turn":1}"#),
            Err(StorageHostError::InvalidName)
        ));
    }
    transaction.abort();

    let data_entries = tree_snapshot(&root)
        .into_iter()
        .filter(|(path, _)| path.contains("/data/"))
        .count();
    assert_eq!(
        data_entries, 0,
        "invalid names must not create physical data"
    );
}

#[test]
fn startup_reports_physical_namespace_count_without_names() {
    let (_temporary, root) = fixture();
    let (host, startup) = captured(|| StorageHost::open(&root, StorageLimits::default()));
    let _host = host.expect("host opens");
    let events = startup.events_where(
        "dekopon_storage_host",
        &[("event", "storage_namespace_capacity")],
    );
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].field("storage.namespace.count"), Some("0"));
    let limit = StorageLimits::default().max_namespaces.to_string();
    assert_eq!(
        events[0].field("storage.namespace.limit"),
        Some(limit.as_str())
    );
}

#[test]
fn a_hard_linked_logical_file_fails_its_own_grant_and_not_the_broker() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let mut writer = host
        .begin(
            host.grant(request(
                b"authority",
                ContinuityPolicy::Relaxed,
                "hard-link-seed",
                StorageAccess::ReadWrite,
            ))
            .expect("grant"),
        )
        .expect("transaction");
    writer
        .jsonl_append("turns.jsonl", 0, br#"{"turn":1}"#)
        .expect("append");
    writer.commit().expect("commit");
    drop(host);

    let base = only_base(&root);
    let generation = base.join(generations(&base).remove(0));
    let data = generation.join("data");
    let original = fs::read_dir(&data)
        .expect("data")
        .next()
        .expect("one file")
        .expect("entry")
        .path();
    fs::hard_link(&original, data.join("c".repeat(64))).expect("hard link");

    let (host, startup) = captured(|| StorageHost::open(&root, StorageLimits::default()));
    let host = host.expect("one namespace's hard link does not stop the broker");
    let events = startup.events_where(
        "dekopon_storage_host",
        &[("event", "storage_root_entry_ignored")],
    );
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].field("error.type"), Some("private-file"));
    assert_eq!(
        events[0].field("storage.path"),
        Some(base.to_string_lossy().as_ref())
    );

    let before = tree_snapshot(&root);
    let refused = host.grant(request(
        b"authority",
        ContinuityPolicy::Relaxed,
        "hard-link-read",
        StorageAccess::ReadOnly,
    ));
    let Err(
        error @ StorageHostError::Corrupt {
            scope: "private-file",
            site: Some(site),
        },
    ) = &refused
    else {
        panic!("expected a private-file refusal naming its site, got {refused:?}");
    };
    assert!(!error.namespace_reset(), "{error}");
    let path = site.path.as_ref().expect("the refusal names the file");
    assert!(path.starts_with(&data), "{}", path.display());
    assert_eq!(
        before,
        tree_snapshot(&root),
        "a refused grant changes nothing"
    );
}

#[test]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
fn a_database_larger_than_the_read_budget_is_extended_and_read_back_in_short_reads() {
    const PAGE: u64 = 4_096;
    const PAGES: u64 = 64;
    const SEEDED: u64 = 32;
    const FILE_BYTES: u64 = PAGE * PAGES;
    const READ_BUDGET: u64 = 8 * 1_024;

    fn page_contents(page: u64) -> Vec<u8> {
        let byte = u8::try_from(page % 200 + 1).expect("page byte");
        vec![byte; usize::try_from(PAGE).expect("page size")]
    }

    let (_temporary, root) = fixture();
    let limits = StorageLimits {
        max_read_bytes_per_call: PAGE,
        max_read_bytes_per_invocation: READ_BUDGET,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits).expect("host");

    let mut creating = host
        .begin(
            host.grant(vfs_request("sqlite-create", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("transaction");
    let database = creating
        .vfs_open(
            "main.db",
            OpenOptions {
                read: true,
                write: true,
                create: true,
                ..OpenOptions::default()
            },
        )
        .expect("create database");
    for page in 0..SEEDED {
        creating
            .vfs_write_at(database, page * PAGE, &page_contents(page))
            .expect("seed page");
    }
    let journal = creating
        .vfs_open(
            "main.db-wal",
            OpenOptions {
                read: true,
                write: true,
                create: true,
                ..OpenOptions::default()
            },
        )
        .expect("create journal");
    creating
        .vfs_write_at(journal, 0, b"committed")
        .expect("journal write");
    creating.vfs_close(journal).expect("close journal");
    creating.vfs_close(database).expect("close database");
    creating.commit().expect("commit");

    let mut extending = host
        .begin(
            host.grant(vfs_request("sqlite-extend", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("transaction");
    assert_eq!(
        extending
            .vfs_stat("main.db")
            .expect("stat")
            .expect("present")
            .size,
        SEEDED * PAGE
    );
    let database = extending
        .vfs_open(
            "main.db",
            OpenOptions {
                read: true,
                write: true,
                ..OpenOptions::default()
            },
        )
        .expect("reopen database");
    for page in SEEDED..PAGES {
        extending
            .vfs_write_at(database, page * PAGE, &page_contents(page))
            .expect("append page to a database larger than the read budget");
    }
    assert_eq!(extending.vfs_size(database).expect("size"), FILE_BYTES);
    assert_eq!(
        extending
            .vfs_read_at(database, 0, u32::try_from(PAGE).expect("page"))
            .expect("first page"),
        page_contents(0)
    );
    assert_eq!(
        extending
            .vfs_read_at(
                database,
                (PAGES - 1) * PAGE,
                u32::try_from(PAGE).expect("page")
            )
            .expect("last page"),
        page_contents(PAGES - 1)
    );
    assert!(matches!(
        extending.vfs_read_at(database, PAGE, 1),
        Err(StorageHostError::QuotaExceeded)
    ));
    extending.vfs_close(database).expect("close database");
    extending
        .vfs_rename_atomic("main.db", "main.db.bak", false, Durability::Full)
        .expect("rename a file larger than the read budget");
    extending
        .vfs_remove("main.db-wal", Durability::Full)
        .expect("remove journal");
    assert_eq!(
        extending
            .vfs_stat("main.db.bak")
            .expect("stat")
            .expect("renamed")
            .size,
        FILE_BYTES
    );
    assert!(extending.vfs_stat("main.db").expect("stat").is_none());
    assert!(extending.vfs_stat("main.db-wal").expect("stat").is_none());
    extending.commit().expect("commit");

    let mut shrinking = host
        .begin(
            host.grant(vfs_request("sqlite-truncate", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("transaction");
    let database = shrinking
        .vfs_open(
            "main.db.bak",
            OpenOptions {
                read: true,
                write: true,
                ..OpenOptions::default()
            },
        )
        .expect("reopen renamed database");
    shrinking
        .vfs_truncate(database, PAGE)
        .expect("truncate a file larger than the read budget");
    assert_eq!(shrinking.vfs_size(database).expect("size"), PAGE);
    assert_eq!(
        shrinking
            .vfs_read_at(database, 0, u32::try_from(PAGE).expect("page"))
            .expect("surviving page"),
        page_contents(0)
    );
    shrinking.vfs_close(database).expect("close database");
    shrinking.commit().expect("commit");
}

#[test]
fn counted_resource_drop_cannot_mask_an_exhausted_host_call_budget() {
    let (_temporary, root) = fixture();
    let limits = StorageLimits {
        max_host_calls_per_invocation: 1,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits).expect("host");
    let mut transaction = host
        .begin(
            host.grant(vfs_request("drop-budget", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("transaction");
    let handle = transaction
        .vfs_open(
            "main.db",
            OpenOptions {
                write: true,
                create_new: true,
                ..OpenOptions::default()
            },
        )
        .expect("first and only admitted call");
    assert!(matches!(
        transaction.vfs_close(handle),
        Err(StorageHostError::QuotaExceeded)
    ));
    assert_eq!(transaction.open_handle_count(), 0);
    transaction.abort();

    let mut invalid = host
        .begin(
            host.grant(vfs_request("invalid-drop-budget", StorageAccess::ReadOnly))
                .expect("grant"),
        )
        .expect("transaction");
    assert!(
        invalid
            .vfs_stat("missing.db")
            .expect("first call")
            .is_none()
    );
    assert!(matches!(
        invalid.vfs_close(999),
        Err(StorageHostError::QuotaExceeded)
    ));
    invalid.abort();
}

#[test]
fn rename_then_recreate_assigns_a_fresh_live_identity() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let mut transaction = host
        .begin(
            host.grant(vfs_request("vfs-incarnation", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("transaction");
    let original = transaction
        .vfs_open(
            "a.db",
            OpenOptions {
                read: true,
                write: true,
                create: true,
                ..OpenOptions::default()
            },
        )
        .expect("open original");
    transaction.vfs_close(original).expect("close original");
    transaction
        .vfs_rename_atomic("a.db", "b.db", false, Durability::Full)
        .expect("rename");
    let recreated = transaction
        .vfs_open(
            "a.db",
            OpenOptions {
                read: true,
                write: true,
                create: true,
                ..OpenOptions::default()
            },
        )
        .expect("recreate");
    transaction.vfs_close(recreated).expect("close recreated");
    let a = transaction.vfs_stat("a.db").expect("stat a").expect("a");
    let b = transaction.vfs_stat("b.db").expect("stat b").expect("b");
    assert_ne!(a.identity, b.identity);
    transaction.abort();
}

#[test]
fn barrier_concurrent_first_grants_publish_one_epoch_and_authority_changes_publish_two() {
    for (surfaces, expected_generations) in [
        (vec![b"same".as_slice(); 8], 1),
        (
            vec![b"authority-a".as_slice(), b"authority-b".as_slice()],
            2,
        ),
    ] {
        let (_temporary, root) = fixture();
        let host = Arc::new(StorageHost::open(&root, StorageLimits::default()).expect("host"));
        let barrier = Arc::new(Barrier::new(surfaces.len() + 1));
        let workers = surfaces
            .into_iter()
            .enumerate()
            .map(|(index, surface)| {
                let host = Arc::clone(&host);
                let barrier = Arc::clone(&barrier);
                let surface = surface.to_vec();
                thread::spawn(move || {
                    barrier.wait();
                    let grant = host.grant(request(
                        &surface,
                        ContinuityPolicy::Paranoid,
                        &format!("first-grant-{index}"),
                        StorageAccess::ReadOnly,
                    ))?;
                    host.begin(grant)?.finish_read().map(|_| ())
                })
            })
            .collect::<Vec<_>>();
        barrier.wait();
        for worker in workers {
            worker.join().expect("worker").expect("concurrent grant");
        }
        let base = fs::read_dir(root.join("namespaces"))
            .expect("namespace")
            .next()
            .expect("one namespace")
            .expect("entry")
            .path();
        assert_eq!(
            fs::read_dir(base)
                .expect("base entries")
                .filter_map(Result::ok)
                .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
                .count(),
            expected_generations
        );
    }
}

#[test]
fn same_namespace_serializes_while_a_distinct_namespace_can_overlap() {
    let (_temporary, root) = fixture();
    let host = Arc::new(StorageHost::open(&root, StorageLimits::default()).expect("host"));
    let held = host
        .grant(scoped_request(
            b"authority",
            ContinuityPolicy::Relaxed,
            "lease-held",
            StorageAccess::ReadOnly,
            "drn:slack:user:t0123abc:uone",
        ))
        .expect("held grant");
    let held = host.begin(held).expect("held transaction");

    let (same_send, same_receive) = mpsc::channel();
    let same_host = Arc::clone(&host);
    let same = thread::spawn(move || {
        let result = same_host
            .grant(scoped_request(
                b"authority",
                ContinuityPolicy::Relaxed,
                "lease-same",
                StorageAccess::ReadOnly,
                "drn:slack:user:t0123abc:uone",
            ))
            .and_then(|grant| same_host.begin(grant))
            .and_then(|transaction| transaction.finish_read());
        same_send.send(result).expect("send same result");
    });
    assert!(
        same_receive
            .recv_timeout(std::time::Duration::from_millis(50))
            .is_err(),
        "a second grant on one base must wait for the first transaction"
    );

    let (other_send, other_receive) = mpsc::channel();
    let other_host = Arc::clone(&host);
    let other = thread::spawn(move || {
        let result = other_host
            .grant(scoped_request(
                b"authority",
                ContinuityPolicy::Relaxed,
                "lease-distinct",
                StorageAccess::ReadOnly,
                "drn:slack:user:t0123abc:utwo",
            ))
            .and_then(|grant| other_host.begin(grant))
            .and_then(|transaction| transaction.finish_read());
        other_send.send(result).expect("send distinct result");
    });
    other_receive
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("distinct namespace did not block")
        .expect("distinct namespace succeeds");

    held.finish_read().expect("release held namespace");
    same_receive
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("same namespace resumes")
        .expect("same namespace succeeds after release");
    same.join().expect("same thread");
    other.join().expect("other thread");
}

#[test]
fn slot_refusal_reports_present_plus_pending_and_byte_refusals_do_not() {
    let (_temporary, root) = fixture();
    let limits = StorageLimits {
        max_namespaces: 1,
        ..StorageLimits::default()
    };
    let seed = StorageHost::open(&root, limits.clone()).expect("seed host");
    seed.grant(scoped_request(
        b"authority",
        ContinuityPolicy::Relaxed,
        "seed",
        StorageAccess::ReadOnly,
        "drn:slack:user:t0123abc:uone",
    ))
    .expect("one namespace fits");
    drop(seed);
    let (host, startup) = captured(|| StorageHost::open(&root, limits));
    let host = host.expect("reopen");
    let events = startup.events_where(
        "dekopon_storage_host",
        &[("event", "storage_namespace_capacity")],
    );
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].field("storage.namespace.count"), Some("1"));
    let (result, refusal) = captured(|| {
        host.grant(scoped_request(
            b"authority",
            ContinuityPolicy::Relaxed,
            "second",
            StorageAccess::ReadOnly,
            "drn:slack:user:t0123abc:utwo",
        ))
    });
    assert!(matches!(result, Err(StorageHostError::QuotaExceeded)));
    let events = refusal.events_where(
        "dekopon_storage_host",
        &[("event", "storage_namespace_slot_refused")],
    );
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].field("storage.namespace.count"), Some("1"));
    let logged = refusal.events_text();
    assert!(!logged.contains("drn:slack:*:t0123abc:*"), "{logged}");
}

#[test]
fn concurrent_namespace_and_root_caps_are_atomic_and_denials_are_byte_identical() {
    let (_seed_temporary, seed_root) = fixture();
    let seed_limits = StorageLimits {
        max_namespace_bytes: 32 * 1024,
        max_file_bytes: 1,
        max_files_per_namespace: 1,
        ..StorageLimits::default()
    };
    let seed = StorageHost::open(&seed_root, seed_limits.clone()).expect("seed host");
    let seed_grant = seed
        .grant(scoped_request(
            b"authority",
            ContinuityPolicy::Relaxed,
            "root-cap-seed",
            StorageAccess::ReadOnly,
            "drn:slack:user:t0123abc:uone",
        ))
        .expect("one namespace fits");
    drop(seed_grant);
    drop(seed);
    let exact = logical_tree_usage(&seed_root);

    for limits in [
        StorageLimits {
            max_namespaces: 1,
            ..StorageLimits::default()
        },
        StorageLimits {
            max_root_bytes: exact.0,
            startup_max_entries: exact.1,
            ..seed_limits
        },
    ] {
        let (_temporary, root) = fixture();
        let host = Arc::new(StorageHost::open(&root, limits).expect("exact-cap host"));
        let barrier = Arc::new(Barrier::new(3));
        let mut workers = Vec::new();
        for (index, subject) in [
            "drn:slack:user:t0123abc:uone",
            "drn:slack:user:t0123abc:utwo",
        ]
        .into_iter()
        .enumerate()
        {
            let host = Arc::clone(&host);
            let barrier = Arc::clone(&barrier);
            workers.push(thread::spawn(move || {
                barrier.wait();
                host.grant(scoped_request(
                    b"authority",
                    ContinuityPolicy::Relaxed,
                    &format!("root-cap-race-{index}"),
                    StorageAccess::ReadOnly,
                    subject,
                ))
                .and_then(|grant| host.begin(grant))
                .and_then(|transaction| transaction.finish_read())
            }));
        }
        barrier.wait();
        let results = workers
            .into_iter()
            .map(|worker| worker.join().expect("worker"))
            .collect::<Vec<_>>();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(StorageHostError::QuotaExceeded)))
                .count(),
            1
        );
        drop(results);
        assert_eq!(
            fs::read_dir(root.join("namespaces"))
                .expect("namespaces")
                .count(),
            1
        );
        assert_eq!(logical_tree_usage(&root), exact);

        let before = tree_snapshot(&root);
        assert!(matches!(
            host.grant(scoped_request(
                b"authority",
                ContinuityPolicy::Relaxed,
                "root-cap-plus-one",
                StorageAccess::ReadOnly,
                "drn:slack:user:t0123abc:uthree",
            )),
            Err(StorageHostError::QuotaExceeded)
        ));
        assert_eq!(tree_snapshot(&root), before);
        assert_eq!(logical_tree_usage(&root), exact);
    }
}

#[test]
fn relaxed_provider_reactivation_survives_restart() {
    let (_temporary, root) = fixture();
    let limits = StorageLimits {
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits.clone()).expect("host");
    let stable = host
        .grant(request(
            b"authority-a",
            ContinuityPolicy::Relaxed,
            "stable-reactivation-write",
            StorageAccess::ReadWrite,
        ))
        .expect("stable grant");
    let mut stable = host.begin(stable).expect("stable transaction");
    stable
        .jsonl_append("turns.jsonl", 0, br#"{"stable":true}"#)
        .expect("stable append");
    stable.commit().expect("stable commit");

    drop(
        host.grant(request(
            b"authority-b",
            ContinuityPolicy::Paranoid,
            "stable-reactivation-bound",
            StorageAccess::ReadOnly,
        ))
        .expect("paranoid generation"),
    );
    let reactivated = host
        .grant(request(
            b"authority-c",
            ContinuityPolicy::Relaxed,
            "stable-reactivation-return",
            StorageAccess::ReadOnly,
        ))
        .expect("stable reactivation");
    host.begin(reactivated)
        .expect("reactivated transaction")
        .finish_read()
        .expect("reactivated read");

    thread::sleep(std::time::Duration::from_millis(5));
    let reader = host
        .grant(request(
            b"authority-d",
            ContinuityPolicy::Relaxed,
            "stable-reactivation-read",
            StorageAccess::ReadOnly,
        ))
        .expect("stable survived GC");
    let mut reader = host.begin(reader).expect("reader");
    assert_eq!(reader.jsonl_size("turns.jsonl").expect("stable data"), 16);
    reader.finish_read().expect("finish reader");
    drop(host);

    let host = StorageHost::open(&root, limits).expect("restart");
    let reader = host
        .grant(request(
            b"authority-e",
            ContinuityPolicy::Relaxed,
            "stable-reactivation-restart",
            StorageAccess::ReadOnly,
        ))
        .expect("stable survived restart");
    let mut reader = host.begin(reader).expect("restart reader");
    assert_eq!(reader.jsonl_size("turns.jsonl").expect("stable data"), 16);
    reader.finish_read().expect("finish restart reader");
}

#[test]
#[expect(clippy::too_many_lines, reason = "one long test scenario")]
fn corrupt_namespaces_reset_once_without_losing_the_previous_generation_or_neighbour() {
    for continuity in [ContinuityPolicy::Paranoid, ContinuityPolicy::Relaxed] {
        let (_temporary, root) = fixture();
        let first_scope = |invocation: &str, access| {
            scoped_request(
                b"authority",
                continuity,
                invocation,
                access,
                "drn:slack:user:t0123abc:uone",
            )
        };
        let second_scope = |invocation: &str, access| {
            scoped_request(
                b"authority",
                continuity,
                invocation,
                access,
                "drn:slack:user:t0123abc:utwo",
            )
        };
        let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
        let mut first = host
            .begin(
                host.grant(first_scope("corrupt-first", StorageAccess::ReadWrite))
                    .expect("first grant"),
            )
            .expect("first transaction");
        first
            .jsonl_append("turns.jsonl", 0, br#"{"scope":"first"}"#)
            .expect("first append");
        first.commit().expect("first commit");
        let first_base = only_base(&root);
        let mut second = host
            .begin(
                host.grant(second_scope("corrupt-second", StorageAccess::ReadWrite))
                    .expect("second grant"),
            )
            .expect("second transaction");
        second
            .jsonl_append("turns.jsonl", 0, br#"{"scope":"second"}"#)
            .expect("second append");
        second.commit().expect("second commit");
        let token = first_base
            .file_name()
            .expect("base token")
            .to_string_lossy()
            .into_owned();
        let [previous] = <[String; 1]>::try_from(generations(&first_base)).expect("one generation");
        let (host, damaged, expected_scope) = match continuity {
            ContinuityPolicy::Paranoid => {
                drop(host);
                let pointer = first_base.join("current");
                let mut document: serde_json::Value =
                    serde_json::from_slice(&fs::read(&pointer).expect("pointer"))
                        .expect("pointer document");
                document["authority"] = serde_json::Value::from("not-a-token");
                fs::write(&pointer, serde_json::to_vec(&document).expect("encode"))
                    .expect("corrupt pointer");
                (
                    StorageHost::open(&root, StorageLimits::default())
                        .expect("a corrupt namespace does not stop the broker"),
                    pointer,
                    "authority-pointer",
                )
            }
            ContinuityPolicy::Relaxed => {
                let stray = first_base.join(&previous).join("data").join("not-a-token");
                fs::write(&stray, b"stray").expect("stray logical entry");
                fs::set_permissions(&stray, fs::Permissions::from_mode(0o600)).expect("stray mode");
                (host, stray, "logical-token")
            }
        };

        let (refused, log) =
            captured(|| host.grant(first_scope("corrupt-reset", StorageAccess::ReadOnly)));
        let error = refused.expect_err("the invocation that finds the corruption fails");
        assert!(error.namespace_reset(), "{error}");
        let StorageHostError::Corrupt {
            scope,
            site: Some(site),
        } = &error
        else {
            panic!("expected a reset namespace corruption, got {error:?}");
        };
        assert_eq!(*scope, expected_scope);
        assert_eq!(site.namespace.as_deref(), Some(token.as_str()));
        assert_eq!(site.generation.as_deref(), Some(previous.as_str()));
        assert_eq!(site.path.as_deref(), Some(damaged.as_path()));
        let fresh = site.reset.as_ref().expect("the fresh generation is named");
        match continuity {
            ContinuityPolicy::Paranoid => assert_ne!(*fresh, previous),
            ContinuityPolicy::Relaxed => {
                assert_eq!(*fresh, previous);
                let kept = generations(&first_base);
                assert_eq!(kept.len(), 2, "{kept:?}");
                let aside = kept
                    .iter()
                    .find(|name| **name != previous)
                    .expect("the set-aside generation");
                assert!(
                    first_base
                        .join(aside)
                        .join("data")
                        .join("not-a-token")
                        .exists()
                );
            }
        }
        let events = log.events_where(
            "dekopon_storage_host",
            &[("event", "storage_namespace_reset")],
        );
        assert_eq!(events.len(), 1, "{events:?}");
        for (field, value) in [
            ("storage.namespace", token.as_str()),
            ("storage.previous_generation", previous.as_str()),
            ("storage.generation", fresh.as_str()),
            ("error.type", expected_scope),
        ] {
            assert_eq!(events[0].field(field), Some(value), "{field}: {events:?}");
        }
        let rendered = error_chain(&error);
        assert!(rendered.contains(&token), "{rendered}");
        assert!(rendered.contains(expected_scope), "{rendered}");

        let (retried, log) = captured(|| {
            let mut retried = host
                .begin(
                    host.grant(first_scope("corrupt-retry", StorageAccess::ReadOnly))
                        .expect("the retry is granted"),
                )
                .expect("retry transaction");
            let size = retried.jsonl_size("turns.jsonl");
            retried.finish_read().expect("finish retry");
            size
        });
        assert!(
            matches!(retried, Err(StorageHostError::NotFound)),
            "{retried:?}"
        );
        assert!(
            log.events_where(
                "dekopon_storage_host",
                &[("event", "storage_namespace_reset")]
            )
            .is_empty(),
            "the reset repeated"
        );
        let kept = generations(&first_base);
        assert_eq!(kept.len(), 2, "{kept:?}");
        assert!(kept.contains(&previous) && kept.contains(fresh), "{kept:?}");

        let mut neighbour = host
            .begin(
                host.grant(second_scope("neighbour-read", StorageAccess::ReadOnly))
                    .expect("neighbour grant"),
            )
            .expect("neighbour transaction");
        assert_eq!(
            neighbour.jsonl_size("turns.jsonl").expect("neighbour data"),
            19
        );
        neighbour.finish_read().expect("finish neighbour");
    }
}

#[test]
fn symlink_substitution_is_never_followed_at_any_namespace_tree_level() {
    for level in ["base", "generation", "data", "logical-file"] {
        let (temporary, root) = fixture();
        let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
        let mut transaction = host
            .begin(
                host.grant(request(
                    b"authority",
                    ContinuityPolicy::Relaxed,
                    &format!("substitution-{level}"),
                    StorageAccess::ReadWrite,
                ))
                .expect("grant"),
            )
            .expect("transaction");
        transaction
            .jsonl_append("turns.jsonl", 0, br#"{"turn":1}"#)
            .expect("append");
        transaction.commit().expect("commit");
        drop(host);

        let base = fs::read_dir(root.join("namespaces"))
            .expect("base")
            .next()
            .expect("one base")
            .expect("entry")
            .path();
        let generation = fs::read_dir(&base)
            .expect("generation")
            .filter_map(Result::ok)
            .find(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .expect("generation entry")
            .path();
        let data = generation.join("data");
        let logical = fs::read_dir(&data)
            .expect("logical file")
            .next()
            .expect("one logical file")
            .expect("entry")
            .path();
        let victim = match level {
            "base" => base,
            "generation" => generation,
            "data" => data,
            "logical-file" => logical,
            _ => unreachable!(),
        };
        let replacement = temporary.path().join(format!("substituted-{level}"));
        fs::rename(&victim, &replacement).expect("move trusted entry out of tree");
        symlink(&replacement, &victim).expect("substitute symlink");
        let outside = snapshot_tree(temporary.path())
            .into_iter()
            .filter(|entry| !entry.relative.starts_with("storage"))
            .map(|entry| (entry.relative, entry.contents))
            .collect::<Vec<_>>();

        let host = StorageHost::open(&root, StorageLimits::default())
            .unwrap_or_else(|error| panic!("level {level} stopped the broker: {error}"));
        let refused = host.grant(request(
            b"authority",
            ContinuityPolicy::Relaxed,
            &format!("substitution-{level}-read"),
            StorageAccess::ReadOnly,
        ));
        assert!(
            matches!(&refused, Err(error @ StorageHostError::Corrupt { .. }) if !error.namespace_reset()),
            "level {level} was followed or reset instead of refused: {refused:?}"
        );
        assert_eq!(
            outside,
            snapshot_tree(temporary.path())
                .into_iter()
                .filter(|entry| !entry.relative.starts_with("storage"))
                .map(|entry| (entry.relative, entry.contents))
                .collect::<Vec<_>>(),
            "level {level}: the symlink target changed"
        );
    }
}

#[test]
fn a_configured_root_ancestor_symlink_is_rejected_before_canonicalization() {
    let temporary = tempfile::tempdir().expect("tempdir");
    let directory = temporary.path().canonicalize().expect("canonical tempdir");
    let actual_parent = directory.join("actual-parent");
    fs::create_dir(&actual_parent).expect("actual parent");
    fs::set_permissions(&actual_parent, fs::Permissions::from_mode(0o700)).expect("parent mode");
    let alias_parent = directory.join("alias-parent");
    symlink(&actual_parent, &alias_parent).expect("ancestor symlink");

    assert!(matches!(
        StorageHost::open(alias_parent.join("storage"), StorageLimits::default()),
        Err(StorageHostError::RootIo { .. } | StorageHostError::UnsafeRoot { .. })
    ));
    assert!(!actual_parent.join("storage").exists());
}

#[test]
fn root_and_root_layout_symlinks_fail_globally_without_being_followed() {
    let (temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    drop(host);
    let actual = temporary.path().join("actual-root");
    fs::rename(&root, &actual).expect("move root");
    symlink(&actual, &root).expect("root symlink");
    assert!(StorageHost::open(&root, StorageLimits::default()).is_err());

    fs::remove_file(&root).expect("remove root symlink");
    fs::rename(&actual, &root).expect("restore root");
    let namespaces = root.join("namespaces");
    let actual_namespaces = temporary.path().join("actual-namespaces");
    fs::rename(&namespaces, &actual_namespaces).expect("move namespaces");
    symlink(&actual_namespaces, &namespaces).expect("namespace-root symlink");
    assert!(StorageHost::open(&root, StorageLimits::default()).is_err());
}

#[test]
fn initialized_root_never_recreates_missing_layout_entries_or_accepts_unknown_ones() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    drop(host);

    fs::remove_dir(root.join("namespaces")).expect("remove required directory");
    let before = tree_snapshot(&root);
    assert!(matches!(
        StorageHost::open(&root, StorageLimits::default()),
        Err(StorageHostError::CorruptLayout { .. })
    ));
    assert_eq!(
        before,
        tree_snapshot(&root),
        "startup must not repair data loss"
    );

    fs::create_dir(root.join("namespaces")).expect("restore required directory");
    fs::set_permissions(root.join("namespaces"), fs::Permissions::from_mode(0o700))
        .expect("namespace directory mode");
    let unknown = root.join("unknown-root-entry");
    fs::write(&unknown, b"unknown").expect("write unknown root entry");
    fs::set_permissions(&unknown, fs::Permissions::from_mode(0o600)).expect("unknown mode");
    assert!(matches!(
        StorageHost::open(&root, StorageLimits::default()),
        Err(StorageHostError::CorruptLayout { .. })
    ));
}

#[test]
fn a_fresh_ext4_root_with_lost_and_found_initializes() {
    let (_temporary, root) = fixture();
    fs::create_dir(&root).expect("create root");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("root mode");
    let lost_and_found = root.join("lost+found");
    fs::create_dir(&lost_and_found).expect("create lost+found");
    fs::set_permissions(&lost_and_found, fs::Permissions::from_mode(0o700))
        .expect("lost+found mode");
    if fs::metadata(&root).expect("root metadata").uid() == 0 {
        chown(&lost_and_found, Some(65_534), Some(65_534)).expect("chown lost+found");
    }
    let before = fs::metadata(&lost_and_found).expect("lost+found metadata");
    let limits = StorageLimits {
        max_root_bytes: 4 * 4_096 - 1,
        max_namespace_bytes: 8 * 1024,
        max_file_bytes: 1,
        max_files_per_namespace: 1,
        startup_max_entries: 9,
        ..StorageLimits::default()
    };

    drop(StorageHost::open(&root, limits.clone()).expect("fresh root initializes"));
    drop(StorageHost::open(&root, limits.clone()).expect("initialized root reopens"));

    let after = fs::metadata(&lost_and_found).expect("lost+found metadata");
    assert!(after.is_dir());
    assert_eq!(
        (after.uid(), after.mode(), after.ino()),
        (before.uid(), before.mode(), before.ino())
    );
    assert_eq!(
        fs::read_dir(&lost_and_found)
            .expect("read lost+found")
            .count(),
        0
    );
    let mut names = fs::read_dir(&root)
        .expect("root entries")
        .map(|entry| {
            entry
                .expect("root entry")
                .file_name()
                .into_string()
                .expect("utf-8")
        })
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, ["layout", "lost+found", "namespaces", "writer.lock"]);

    let unknown = root.join("unknown-root-entry");
    fs::write(&unknown, b"unknown").expect("write unknown root entry");
    fs::set_permissions(&unknown, fs::Permissions::from_mode(0o600)).expect("unknown mode");
    assert!(matches!(
        StorageHost::open(&root, StorageLimits::default()),
        Err(StorageHostError::CorruptLayout { .. })
    ));

    let (_temporary, fresh) = fixture();
    fs::create_dir(&fresh).expect("create fresh root");
    fs::set_permissions(&fresh, fs::Permissions::from_mode(0o700)).expect("fresh root mode");
    fs::create_dir(fresh.join("lost+found")).expect("create lost+found");
    fs::write(fresh.join("unknown-root-entry"), b"unknown").expect("write unknown root entry");
    assert!(matches!(
        StorageHost::open(&fresh, StorageLimits::default()),
        Err(StorageHostError::CorruptLayout { .. })
    ));
}

#[test]
fn lost_and_found_must_be_a_directory() {
    let (_temporary, root) = fixture();
    fs::create_dir(&root).expect("create root");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("root mode");
    fs::write(root.join("lost+found"), b"").expect("lost+found file");
    assert!(matches!(
        StorageHost::open(&root, StorageLimits::default()),
        Err(StorageHostError::CorruptLayout { .. })
    ));

    let (temporary, root) = fixture();
    fs::create_dir(&root).expect("create root");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("root mode");
    let target = temporary.path().join("elsewhere");
    fs::create_dir(&target).expect("symlink target");
    symlink(&target, root.join("lost+found")).expect("lost+found symlink");
    assert!(matches!(
        StorageHost::open(&root, StorageLimits::default()),
        Err(StorageHostError::CorruptLayout { .. })
    ));

    let (_temporary, root) = fixture();
    drop(StorageHost::open(&root, StorageLimits::default()).expect("host"));
    fs::write(root.join("lost+found"), b"").expect("lost+found file");
    fs::set_permissions(root.join("lost+found"), fs::Permissions::from_mode(0o600))
        .expect("lost+found mode");
    assert!(matches!(
        StorageHost::open(&root, StorageLimits::default()),
        Err(StorageHostError::CorruptLayout { .. })
    ));
}

fn tree_snapshot(root: &Path) -> Vec<(String, Vec<u8>)> {
    snapshot_tree(root)
        .into_iter()
        .map(|entry| {
            (
                entry.relative.to_string_lossy().into_owned(),
                entry.contents,
            )
        })
        .collect()
}

fn logical_tree_usage(root: &Path) -> (u64, u64) {
    let entries = snapshot_tree(root);
    let bytes = entries
        .iter()
        .map(|entry| 4_096 + if entry.is_dir { 0 } else { entry.len })
        .sum();
    (bytes, entries.len() as u64)
}

#[test]
fn empty_positional_growth_matches_live_reads_stat_and_reopen() {
    let (_temporary, root) = fixture();
    let limits = StorageLimits {
        max_file_bytes: 8,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits).expect("host");
    let mut writer = host
        .begin(
            host.grant(vfs_request("empty-growth", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("writer");
    let handle = writer
        .vfs_open(
            "main.db",
            OpenOptions {
                read: true,
                write: true,
                create: true,
                ..OpenOptions::default()
            },
        )
        .expect("open");
    writer
        .vfs_write_at(handle, 8, b"")
        .expect("empty sparse growth");
    assert_eq!(writer.vfs_size(handle).expect("size"), 8);
    assert_eq!(
        writer
            .vfs_stat("main.db")
            .expect("stat")
            .expect("file")
            .size,
        8
    );
    assert_eq!(
        writer.vfs_read_at(handle, 0, 8).expect("live zeros"),
        vec![0; 8]
    );
    let before = tree_snapshot(&root);
    assert!(matches!(
        writer.vfs_write_at(handle, 9, b""),
        Err(StorageHostError::QuotaExceeded)
    ));
    assert_eq!(tree_snapshot(&root), before);
    writer.abort();
    let mut reader = host
        .begin(
            host.grant(vfs_request("empty-reopen", StorageAccess::ReadOnly))
                .expect("grant"),
        )
        .expect("reader");
    let handle = reader
        .vfs_open(
            "main.db",
            OpenOptions {
                read: true,
                ..OpenOptions::default()
            },
        )
        .expect("reopen");
    assert_eq!(reader.vfs_size(handle).expect("reopened size"), 8);
    assert_eq!(
        reader
            .vfs_stat("main.db")
            .expect("stat")
            .expect("file")
            .size,
        8
    );
    assert_eq!(
        reader.vfs_read_at(handle, 0, 8).expect("reopened zeros"),
        vec![0; 8]
    );
    reader.vfs_close(handle).expect("close reopened handle");
    reader.finish_read().expect("finish");
}

#[test]
fn b1_original_load_budget_and_write_growth_are_independent() {
    let (_temporary, root) = fixture();
    let storage = StorageHost::open(&root, StorageLimits::default()).expect("seed host");
    let grant = storage
        .grant(request(
            b"b1",
            ContinuityPolicy::Relaxed,
            "b1-seed",
            StorageAccess::ReadWrite,
        ))
        .expect("grant");
    let mut handle = storage.begin(grant).expect("handle");
    for name in ["a.jsonl", "b.jsonl", "c.jsonl"] {
        handle.jsonl_replace(name, 0, b"0\n").expect("seed");
    }
    handle.commit().expect("finish");
    drop(storage);
    let limits = StorageLimits {
        max_read_bytes_per_call: 4,
        max_read_bytes_per_invocation: 4,
        max_write_bytes_per_call: 4,
        max_write_bytes_per_invocation: 12,
        ..StorageLimits::default()
    };
    let storage = StorageHost::open(&root, limits).expect("bounded host");
    let grant = storage
        .grant(request(
            b"b1",
            ContinuityPolicy::Relaxed,
            "b1-write",
            StorageAccess::ReadWrite,
        ))
        .expect("grant");
    let mut handle = storage.begin(grant).expect("handle");
    assert_eq!(
        handle
            .jsonl_append("a.jsonl", 2, b"100")
            .expect("write at call limit"),
        6
    );
    assert_eq!(
        handle
            .jsonl_append("b.jsonl", 2, b"0")
            .expect("original loads exactly at ceiling"),
        4
    );
    assert_eq!(
        handle
            .jsonl_append("a.jsonl", 6, b"0")
            .expect("load only once"),
        8
    );
    let before = tree_snapshot(&root);
    assert!(matches!(
        handle.jsonl_append("c.jsonl", 2, b"0"),
        Err(StorageHostError::QuotaExceeded)
    ));
    assert_eq!(
        tree_snapshot(&root),
        before,
        "load ceiling refuses before mutation"
    );
    assert!(matches!(
        handle.jsonl_append("a.jsonl", 8, b"1000"),
        Err(StorageHostError::QuotaExceeded)
    ));
    assert_eq!(
        tree_snapshot(&root),
        before,
        "per-call write ceiling refuses before mutation"
    );
    assert_eq!(
        handle
            .jsonl_append("a.jsonl", 8, b"0")
            .expect("write exactly at invocation ceiling including denied load charge"),
        10
    );
    let before = tree_snapshot(&root);
    assert!(matches!(
        handle.jsonl_append("a.jsonl", 10, b"0"),
        Err(StorageHostError::QuotaExceeded)
    ));
    assert_eq!(
        tree_snapshot(&root),
        before,
        "invocation write ceiling refuses before mutation"
    );
    assert_eq!(
        handle
            .jsonl_read_chunk("b.jsonl", 0, 4)
            .expect("independent read request")
            .bytes,
        b"0\n0\n"
    );
    assert!(matches!(
        handle.jsonl_read_chunk("c.jsonl", 0, 1),
        Err(StorageHostError::QuotaExceeded)
    ));
    assert_eq!(
        tree_snapshot(&root),
        before,
        "read ceiling preserves exact tree"
    );
    assert!(before.iter().any(|(_, bytes)| bytes == b"0\n100\n0\n0\n"));
    assert!(before.iter().any(|(_, bytes)| bytes == b"0\n0\n"));
    assert!(before.iter().any(|(_, bytes)| bytes == b"0\n"));
    handle.commit().expect("finish");
}

#[test]
fn a_generation_lease_timeout_releases_the_base_for_retry() {
    use std::time::{Duration, Instant};

    let (_temporary, root) = fixture();
    let limits = StorageLimits {
        lock_timeout_ms: 30,
        ..StorageLimits::default()
    };
    let timeout = Duration::from_millis(limits.lock_timeout_ms);
    let host = StorageHost::open(&root, limits).unwrap();
    let grant = || {
        host.grant(vfs_request("lease", StorageAccess::ReadOnly))
            .unwrap()
    };
    let first = grant();
    let base = only_base(&root);
    let lease = base.join(generations(&base).remove(0)).join("lease.lock");
    let lock = dekopon_concurrency::FileLock::new("test.generation", Duration::ZERO, None);
    let take = || lock.try_acquire(fs::File::open(&lease).unwrap(), None);
    let holder = take().unwrap();
    let start = Instant::now();
    assert!(matches!(host.begin(first), Err(StorageHostError::Timeout)));
    assert!(start.elapsed() >= timeout);
    drop(holder);

    let handle = host.begin(grant()).unwrap();
    assert!(matches!(
        take(),
        Err(dekopon_concurrency::FileLockError::Refused(_))
    ));
    handle.finish_read().unwrap();
    drop(take().unwrap());
}

#[test]
fn every_contender_for_a_held_namespace_times_out_within_one_lock_timeout() {
    const TIMEOUT_MS: u64 = 200;
    let (_temporary, root) = fixture();
    let host = Arc::new(
        StorageHost::open(
            &root,
            StorageLimits {
                lock_timeout_ms: TIMEOUT_MS,
                ..StorageLimits::default()
            },
        )
        .expect("host"),
    );
    let held = host
        .grant(scoped_request(
            b"authority",
            ContinuityPolicy::Relaxed,
            "lease-held",
            StorageAccess::ReadOnly,
            "drn:slack:user:t0123abc:uone",
        ))
        .expect("held grant");
    let held = host.begin(held).expect("held transaction");

    let contenders = 3;
    let barrier = Arc::new(Barrier::new(contenders + 1));
    let workers = (0..contenders)
        .map(|index| {
            let host = Arc::clone(&host);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                let started = std::time::Instant::now();
                let result = host.grant(scoped_request(
                    b"authority",
                    ContinuityPolicy::Relaxed,
                    &format!("lease-contender-{index}"),
                    StorageAccess::ReadOnly,
                    "drn:slack:user:t0123abc:uone",
                ));
                (result.map(|_| ()), started.elapsed())
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    for worker in workers {
        let (result, elapsed) = worker.join().expect("contender");
        assert!(
            matches!(result, Err(StorageHostError::Timeout)),
            "{result:?}"
        );
        assert!(
            elapsed < std::time::Duration::from_millis(2 * TIMEOUT_MS),
            "a contender waited {elapsed:?}, past one {TIMEOUT_MS} ms deadline"
        );
    }
    held.finish_read().expect("held transaction finishes");
}

#[test]
fn space_storage_separates_channels_and_shares_threads_across_speakers() {
    for interface in [StorageInterface::Jsonl, StorageInterface::DurableFiles] {
        for transport in ["slack", "discord"] {
            let (_temporary, root) = fixture();
            let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
            let scoped = |channel: &str, thread: &str, subject: &str| {
                StorageGrantRequest::new(
                    "space-storage".parse().expect("invocation"),
                    "storage-probe.run".parse().expect("capability"),
                    "storage-probe".parse().expect("provider"),
                    interface,
                    StorageAccess::ReadWrite,
                    StorageScope::Space,
                    "reviewer".parse().expect("agent"),
                    subject.parse().expect("subject"),
                    transport,
                    transport,
                    channel,
                    thread,
                    GrantContinuity::Relaxed,
                )
                .with_space_key(Some(dekopon_core::SpaceKey {
                    agent: "reviewer".parse().expect("agent"),
                    transport: transport.to_owned().into(),
                    workspace: Some("workspace".to_owned().into()),
                    channel: channel.to_owned().into(),
                }))
            };
            let subjects = if transport == "slack" {
                [
                    "drn:slack:user:t0123abc:u9xyz",
                    "drn:slack:user:t0123abc:u8xyz",
                ]
            } else {
                ["drn:discord:user::123", "drn:discord:user::124"]
            };
            let first = host
                .prepare_grant(scoped("channel-a", "thread-1", subjects[0]))
                .expect("first");
            let namespace = first.namespace().to_owned();
            let mut writer = host
                .begin(first.materialize().expect("grant"))
                .expect("writer");
            match interface {
                StorageInterface::Jsonl => {
                    writer
                        .jsonl_append("rows.jsonl", 0, br#"{"space":true}"#)
                        .expect("append");
                }
                StorageInterface::DurableFiles => {
                    let handle = writer
                        .vfs_open(
                            "shared.db",
                            OpenOptions {
                                read: true,
                                write: true,
                                create: true,
                                ..OpenOptions::default()
                            },
                        )
                        .expect("open");
                    writer.vfs_write_at(handle, 0, b"space").expect("write");
                    writer.vfs_close(handle).expect("close");
                }
                StorageInterface::Workspace => unreachable!("not a namespace interface"),
            }
            writer.commit().expect("commit");
            for (channel, thread, same) in [
                ("channel-a", "", true),
                ("channel-a", "thread-2", true),
                ("channel-b", "thread-1", false),
            ] {
                let next = host
                    .prepare_grant(scoped(channel, thread, subjects[1]))
                    .expect("second");
                assert_eq!(next.namespace() == namespace, same);
                let mut reader = host
                    .begin(next.materialize().expect("grant"))
                    .expect("reader");
                match interface {
                    StorageInterface::Jsonl => {
                        let contents = reader.jsonl_read_chunk("rows.jsonl", 0, 64);
                        if same {
                            assert_eq!(contents.expect("shared row").bytes, b"{\"space\":true}\n");
                        } else {
                            assert!(matches!(contents, Err(StorageHostError::NotFound)));
                        }
                    }
                    StorageInterface::DurableFiles => {
                        assert_eq!(reader.vfs_stat("shared.db").expect("stat").is_some(), same);
                    }
                    StorageInterface::Workspace => unreachable!("not a namespace interface"),
                }
                reader.finish_read().expect("finish");
            }
            assert_eq!(
                generations(&root.join("namespaces").join(&namespace)).len(),
                1
            );
        }
    }
}

fn continuity_events(capture: &CaptureLayer, event: &str) -> Vec<dekopon_test_support::Record> {
    capture.events_where("dekopon_storage_host", &[("event", event)])
}

fn memory_request(
    invocation: &str,
    access: StorageAccess,
    continuity: MemoryContinuity,
) -> StorageGrantRequest {
    StorageGrantRequest::new(
        invocation.parse().expect("invocation"),
        "memory.chat.record".parse().expect("capability"),
        "memory-chat".parse().expect("provider"),
        StorageInterface::Jsonl,
        access,
        StorageScope::PrivateConversation,
        "reviewer".parse().expect("agent"),
        "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
        "slack",
        "scientist-slack",
        "c0123abc",
        "c0123abc:1712345678.000100",
        GrantContinuity::Memory(continuity),
    )
}

fn paranoid(
    surface: &[u8],
    legacy: LegacyContinuity,
    on_unproven: UnprovenDisposition,
) -> MemoryContinuity {
    MemoryContinuity::Paranoid {
        surface: surface.to_vec(),
        legacy,
        on_unproven,
    }
}

fn append_turn(host: &StorageHost, request: StorageGrantRequest, line: &[u8]) {
    let mut handle = host
        .begin(host.grant(request).expect("write grant"))
        .expect("writer");
    let offset = handle.jsonl_size("turns.jsonl").unwrap_or(0);
    handle
        .jsonl_append("turns.jsonl", offset, line)
        .expect("append turn");
    handle.commit().expect("commit turn");
}

fn turn_bytes(host: &StorageHost, request: StorageGrantRequest) -> Result<u64, StorageHostError> {
    let mut handle = host.begin(host.grant(request)?).expect("reader");
    let size = handle.jsonl_size("turns.jsonl").unwrap_or(0);
    handle.finish_read().expect("finish read");
    Ok(size)
}

fn pointer_version(base: &Path) -> String {
    let pointer: serde_json::Value =
        serde_json::from_slice(&fs::read(base.join("current")).expect("pointer")).expect("json");
    pointer["apiVersion"].as_str().expect("version").to_owned()
}

#[test]
fn a_legacy_pointer_migrates_in_place_when_a_candidate_reproduces_it() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    append_turn(
        &host,
        request(
            b"v1-surface",
            ContinuityPolicy::Paranoid,
            "legacy-write",
            StorageAccess::ReadWrite,
        ),
        br#"{"turn":1}"#,
    );
    let base = only_base(&root);
    let legacy_generations = generations(&base);
    assert!(pointer_version(&base).ends_with("/v1alpha1"));

    let migrate = |invocation: &str| {
        memory_request(
            invocation,
            StorageAccess::ReadOnly,
            paranoid(
                b"v2-surface",
                LegacyContinuity::Candidates(vec![b"other".to_vec(), b"v1-surface".to_vec()]),
                UnprovenDisposition::Refuse,
            ),
        )
    };
    let (migrated, capture) = captured(|| turn_bytes(&host, migrate("migrate")));
    assert_eq!(migrated.expect("migrated read"), 11);
    assert_eq!(
        continuity_events(&capture, "storage_continuity_migrated").len(),
        1
    );
    assert!(pointer_version(&base).ends_with("/v1alpha2"));
    assert_eq!(generations(&base), legacy_generations);
    drop(host);

    let host = StorageHost::open(&root, StorageLimits::default()).expect("restart");
    let (again, capture) = captured(|| turn_bytes(&host, migrate("after-restart")));
    assert_eq!(again.expect("idempotent read"), 11);
    assert!(continuity_events(&capture, "storage_continuity_migrated").is_empty());
}

#[test]
fn an_interrupted_migration_is_retried_from_the_legacy_pointer() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    append_turn(
        &host,
        request(
            b"v1-surface",
            ContinuityPolicy::Paranoid,
            "legacy-write",
            StorageAccess::ReadWrite,
        ),
        br#"{"turn":1}"#,
    );
    let base = only_base(&root);
    let legacy_pointer = fs::read(base.join("current")).expect("legacy pointer");
    let migrate = |invocation: &str| {
        memory_request(
            invocation,
            StorageAccess::ReadOnly,
            paranoid(
                b"v2-surface",
                LegacyContinuity::Candidates(vec![b"v1-surface".to_vec()]),
                UnprovenDisposition::Refuse,
            ),
        )
    };
    assert_eq!(turn_bytes(&host, migrate("first")).expect("first"), 11);
    drop(host);
    // A crash before the atomic rename leaves the legacy pointer in place.
    fs::write(base.join("current"), &legacy_pointer).expect("restore legacy pointer");
    let host = StorageHost::open(&root, StorageLimits::default()).expect("restart");
    assert_eq!(turn_bytes(&host, migrate("retry")).expect("retry"), 11);
    assert!(pointer_version(&base).ends_with("/v1alpha2"));
}

#[test]
fn an_unproven_legacy_pointer_is_refused_and_left_byte_identical() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    append_turn(
        &host,
        request(
            b"v1-surface",
            ContinuityPolicy::Paranoid,
            "legacy-write",
            StorageAccess::ReadWrite,
        ),
        br#"{"turn":1}"#,
    );
    let base = only_base(&root);
    let before = snapshot_tree(&root);
    for (legacy, expected) in [
        (
            LegacyContinuity::Candidates(vec![b"changed-authority".to_vec()]),
            ContinuityCheck::NoCandidate,
        ),
        (
            LegacyContinuity::Unproven(ContinuityCheck::DigestMismatch),
            ContinuityCheck::DigestMismatch,
        ),
    ] {
        let (refused, capture) = captured(|| {
            host.grant(memory_request(
                "unproven",
                StorageAccess::ReadOnly,
                paranoid(b"v2-surface", legacy, UnprovenDisposition::Refuse),
            ))
        });
        assert!(
            matches!(refused, Err(StorageHostError::ContinuityUnproven { check }) if check == expected)
        );
        assert_eq!(
            continuity_events(&capture, "storage_continuity_unproven").len(),
            1
        );
        assert!(continuity_events(&capture, "storage_namespace_reset").is_empty());
    }
    assert_eq!(snapshot_tree(&root), before);
    assert!(pointer_version(&base).ends_with("/v1alpha1"));
}

#[test]
fn a_fresh_epoch_disposition_starts_empty_and_keeps_the_old_generation() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    append_turn(
        &host,
        request(
            b"v1-surface",
            ContinuityPolicy::Paranoid,
            "legacy-write",
            StorageAccess::ReadWrite,
        ),
        br#"{"turn":1}"#,
    );
    let base = only_base(&root);
    let legacy_generations = generations(&base);
    let (fresh, capture) = captured(|| {
        turn_bytes(
            &host,
            memory_request(
                "fresh",
                StorageAccess::ReadOnly,
                paranoid(
                    b"v2-surface",
                    LegacyContinuity::Unproven(ContinuityCheck::Absent),
                    UnprovenDisposition::FreshEpoch,
                ),
            ),
        )
    });
    assert_eq!(fresh.expect("fresh read"), 0);
    assert_eq!(
        continuity_events(&capture, "storage_continuity_fresh_epoch").len(),
        1
    );
    let after = generations(&base);
    assert_eq!(after.len(), legacy_generations.len() + 1);
    assert!(legacy_generations.iter().all(|old| after.contains(old)));
    assert!(pointer_version(&base).ends_with("/v1alpha2"));
}

#[test]
fn paranoid_memory_never_reuses_an_epoch_across_an_authority_round_trip() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let grant = |surface: &[u8], invocation: &str, access| {
        memory_request(
            invocation,
            access,
            paranoid(
                surface,
                LegacyContinuity::Unproven(ContinuityCheck::Absent),
                UnprovenDisposition::Refuse,
            ),
        )
    };
    append_turn(
        &host,
        grant(b"a", "a-write", StorageAccess::ReadWrite),
        br#"{"turn":1}"#,
    );
    assert_eq!(
        turn_bytes(&host, grant(b"a", "a-read", StorageAccess::ReadOnly)).unwrap(),
        11
    );
    assert_eq!(
        turn_bytes(&host, grant(b"b", "b-read", StorageAccess::ReadOnly)).unwrap(),
        0
    );
    assert_eq!(
        turn_bytes(&host, grant(b"a", "a-again", StorageAccess::ReadOnly)).unwrap(),
        0
    );
}

#[test]
fn entering_relaxed_memory_after_paranoid_never_reopens_an_earlier_relaxed_generation() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let relaxed =
        |invocation: &str, access| memory_request(invocation, access, MemoryContinuity::Relaxed);
    append_turn(
        &host,
        relaxed("relaxed-write", StorageAccess::ReadWrite),
        br#"{"turn":1}"#,
    );
    drop(host);
    let host = StorageHost::open(&root, StorageLimits::default()).expect("restart");
    assert_eq!(
        turn_bytes(&host, relaxed("relaxed-restart", StorageAccess::ReadOnly)).unwrap(),
        11,
        "a relaxed deployment keeps its generation"
    );
    drop(
        host.grant(memory_request(
            "paranoid",
            StorageAccess::ReadOnly,
            paranoid(
                b"a",
                LegacyContinuity::Unproven(ContinuityCheck::Absent),
                UnprovenDisposition::Refuse,
            ),
        ))
        .expect("paranoid generation"),
    );
    assert_eq!(
        turn_bytes(&host, relaxed("relaxed-return", StorageAccess::ReadOnly)).unwrap(),
        0
    );
    assert!(!only_base(&root).join("current").exists());
}

fn layout_version(root: &Path) -> String {
    let layout: serde_json::Value =
        serde_json::from_slice(&fs::read(root.join("layout")).expect("layout")).expect("json");
    layout["apiVersion"].as_str().expect("version").to_owned()
}

#[test]
fn opening_a_legacy_layout_upgrades_it_so_the_previous_release_refuses_the_root() {
    let (_temporary, root) = fixture();
    drop(StorageHost::open(&root, StorageLimits::default()).expect("create"));
    fs::write(
        root.join("layout"),
        b"{\"apiVersion\":\"dekopon.dev/provider-storage-layout/v1alpha1\"}\n",
    )
    .expect("legacy layout");
    drop(StorageHost::open(&root, StorageLimits::default()).expect("upgrade"));
    assert_eq!(
        layout_version(&root),
        "dekopon.dev/provider-storage-layout/v1alpha2"
    );
}

#[test]
fn an_interrupted_layout_upgrade_temporary_is_removed_by_the_writer_only() {
    let (_temporary, root) = fixture();
    drop(StorageHost::open(&root, StorageLimits::default()).expect("create"));
    let temporary = root.join(format!("tmp-{}", "0a".repeat(16)));
    fs::write(&temporary, b"partial").expect("temporary");
    fs::set_permissions(&temporary, fs::Permissions::from_mode(0o600)).expect("private");

    let writer = StorageHost::open(&root, StorageLimits::default()).expect("writer recovers");
    assert!(!temporary.exists());
    fs::write(&temporary, b"partial").expect("second temporary");
    fs::set_permissions(&temporary, fs::Permissions::from_mode(0o600)).expect("private");
    assert!(matches!(
        StorageHost::open(&root, StorageLimits::default()),
        Err(StorageHostError::SecondWriter)
    ));
    assert!(temporary.exists());
    drop(writer);
    fs::remove_file(&temporary).expect("cleanup");

    for name in ["tmp-short".to_owned(), "unrelated".to_owned()] {
        fs::write(root.join(&name), b"x").expect("stray entry");
        assert!(matches!(
            StorageHost::open(&root, StorageLimits::default()),
            Err(StorageHostError::CorruptLayout { .. })
        ));
        fs::remove_file(root.join(&name)).expect("cleanup");
    }
}

#[test]
fn moving_the_current_pointer_out_while_stopped_resets_one_paranoid_conversation() {
    let (temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let grant = |invocation: &str, access| {
        memory_request(
            invocation,
            access,
            paranoid(
                b"surface",
                LegacyContinuity::Unproven(ContinuityCheck::Absent),
                UnprovenDisposition::Refuse,
            ),
        )
    };
    append_turn(
        &host,
        grant("write", StorageAccess::ReadWrite),
        br#"{"turn":1}"#,
    );
    drop(host);
    let base = only_base(&root);
    let retained = generations(&base);
    fs::rename(base.join("current"), temporary.path().join("current.moved")).expect("move");

    let host = StorageHost::open(&root, StorageLimits::default()).expect("restart");
    assert_eq!(
        turn_bytes(&host, grant("read", StorageAccess::ReadOnly)).unwrap(),
        0
    );
    let after = generations(&base);
    assert!(retained.iter().all(|generation| after.contains(generation)));
    assert_eq!(after.len(), retained.len() + 1);
}
