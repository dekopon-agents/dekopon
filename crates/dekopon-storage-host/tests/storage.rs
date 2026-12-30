#![cfg(test)]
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

mod common;

use common::{save, size};
use dekopon_capability::{StorageAccess, StorageInterface, StorageScope};
use dekopon_core::error_chain;
use dekopon_storage_host::{
    Durability, OpenOptions, StorageBounds, StorageCopyError, StorageGrantRequest, StorageHost,
    StorageHostError, StorageLimit, StorageLimits, copy_agent_database,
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

fn scoped_request(
    invocation: &str,
    access: StorageAccess,
    conversation: &str,
) -> StorageGrantRequest {
    StorageGrantRequest::new(
        invocation.parse().expect("invocation"),
        "probe.vfs".parse().expect("capability"),
        "storage-probe".parse().expect("provider"),
        StorageInterface::DurableFiles,
        access,
        StorageScope::SharedConversation,
        "reviewer".parse().expect("agent"),
        "slack",
        "scientist-slack",
        "c0123abc",
        conversation,
    )
}

fn request(invocation: &str, access: StorageAccess) -> StorageGrantRequest {
    scoped_request(invocation, access, "c0123abc:1712345678.000100")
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
        "slack",
        "scientist-slack",
        "c0123abc",
        "c0123abc:1712345678.000100",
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
    let scope = |invocation: &str, access| request(invocation, access);

    let first = StorageHost::open(&root, StorageLimits::default()).expect("first host");
    let preparation = first
        .prepare_grant(scope("stable-token-write", StorageAccess::ReadWrite))
        .expect("preparation");
    let token = preparation.namespace().to_owned();
    let mut writer = first
        .begin(preparation.materialize().expect("grant"))
        .expect("transaction");
    save(&mut writer, "shared.db", 0, b"stable").expect("write");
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
    drop(preparation);
    assert_eq!(
        read_shared(
            &second,
            scope("stable-token-reread", StorageAccess::ReadOnly)
        )
        .as_deref(),
        Some(b"stable".as_slice())
    );
    let tree = snapshot_tree(&root)
        .into_iter()
        .map(|entry| entry.relative.to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join(" ");
    for sentinel in [
        "storage-probe",
        "reviewer",
        "scientist-slack",
        "c0123abc",
        "shared.db",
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
        .grant(request("writer", StorageAccess::ReadWrite))
        .expect("writer grant");
    let mut transaction = host.begin(grant).expect("writer transaction");
    save(&mut transaction, "shared.db", 0, b"private").expect("write");
    transaction.commit().expect("commit");

    let cases: &[&[(usize, &str)]] = &[
        &[(0, "other-provider")],
        &[(1, "other-agent")],
        &[(2, "local")],
        &[(3, "other-transport")],
        &[(4, "c999999"), (5, "c999999:1712345678.000100")],
        &[(5, "c0123abc:1712345678.000200")],
    ];
    for (index, replacements) in cases.iter().enumerate() {
        let mut scope = [
            "storage-probe",
            "reviewer",
            "slack",
            "scientist-slack",
            "c0123abc",
            "c0123abc:1712345678.000100",
        ];
        for &(dimension, value) in *replacements {
            scope[dimension] = value;
        }
        let [provider, agent, kind, transport, channel, conversation] = scope;
        let reader = StorageGrantRequest::new(
            format!("reader-{index}").parse().expect("invocation"),
            "probe.vfs".parse().expect("capability"),
            provider.parse().expect("provider"),
            StorageInterface::DurableFiles,
            StorageAccess::ReadOnly,
            StorageScope::SharedConversation,
            agent.parse().expect("agent"),
            kind,
            transport,
            channel,
            conversation,
        );
        assert_eq!(read_shared(&host, reader), None, "{replacements:?}");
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
        .grant(request("quota-write", StorageAccess::ReadWrite))
        .expect("grant");
    let mut transaction = host.begin(grant).expect("transaction");
    save(&mut transaction, "shared.db", 0, b"exact bound").expect("exact bound");
    transaction.commit().expect("commit exact bound");

    let grant = host
        .grant(request("quota-deny", StorageAccess::ReadWrite))
        .expect("grant");
    let mut transaction = host.begin(grant).expect("transaction");
    assert!(matches!(
        save(&mut transaction, "shared.db", 11, b"0"),
        Err(StorageHostError::Limit(StorageLimit::FileBytes(11)))
    ));
    transaction.abort();

    let grant = host
        .grant(request("quota-read", StorageAccess::ReadOnly))
        .expect("grant");
    let mut transaction = host.begin(grant).expect("transaction");
    assert_eq!(size(&mut transaction, "shared.db"), Some(11));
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
    let result = host.grant(request(
        "namespace-housekeeping-denied",
        StorageAccess::ReadOnly,
    ));
    assert!(matches!(
        result,
        Err(StorageHostError::Limit(StorageLimit::NamespaceBytes(_)))
    ));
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
            host.grant(request("vfs-seed", StorageAccess::ReadWrite))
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
                host.grant(request(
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
            host.grant(request("invalid-logical-names", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("transaction");
    for name in [
        "../shared.db",
        "/shared.db",
        "nested/shared.db",
        "nested\\shared",
    ] {
        assert!(matches!(
            save(&mut transaction, name, 0, b"seed"),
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
    let host = host.expect("host opens");
    for conversation in ["c0123abc:1712345678.000100", "c0123abc:1712345678.000200"] {
        host.grant(scoped_request(
            "seed",
            StorageAccess::ReadWrite,
            conversation,
        ))
        .expect("seed grant");
    }
    drop(host);
    let (reopened, restart) = captured(|| StorageHost::open(&root, StorageLimits::default()));
    reopened.expect("host reopens");
    for (events, count) in [(startup, "0"), (restart, "2")] {
        let events = events.events_where(
            "dekopon_storage_host",
            &[("message", "storage.namespace.capacity")],
        );
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].field("storage.namespace.count"), Some(count));
        assert_eq!(events[0].field("storage.namespace.limit"), None);
    }
}

#[test]
fn a_hard_linked_logical_file_fails_its_own_grant_and_not_the_broker() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let mut writer = host
        .begin(
            host.grant(request("hard-link-seed", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("transaction");
    save(&mut writer, "shared.db", 0, b"seed").expect("write");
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
        &[("message", "storage.root.entry.ignored")],
    );
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0].field("error.type"), Some("private-file"));
    assert_eq!(
        events[0].field("storage.path"),
        Some(base.to_string_lossy().as_ref())
    );

    let before = tree_snapshot(&root);
    let refused = host.grant(request("hard-link-read", StorageAccess::ReadOnly));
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
fn a_database_larger_than_the_read_budget_is_extended_and_read_back_in_short_reads() {
    const PAGE: u64 = 4_096;
    const PAGES: u64 = 64;
    const SEEDED: u64 = 32;
    const FILE_BYTES: u64 = PAGE * PAGES;

    fn page_contents(page: u64) -> Vec<u8> {
        let byte = u8::try_from(page % 200 + 1).expect("page byte");
        vec![byte; usize::try_from(PAGE).expect("page size")]
    }

    let (_temporary, root) = fixture();
    let bounds = StorageBounds {
        read_bytes_per_call: PAGE,
        ..StorageBounds::default()
    };
    let host =
        StorageHost::open_with_bounds(&root, StorageLimits::default(), bounds).expect("host");

    let mut creating = host
        .begin(
            host.grant(request("sqlite-create", StorageAccess::ReadWrite))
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
            host.grant(request("sqlite-extend", StorageAccess::ReadWrite))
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
            host.grant(request("sqlite-truncate", StorageAccess::ReadWrite))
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
fn rename_then_recreate_assigns_a_fresh_live_identity() {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let mut transaction = host
        .begin(
            host.grant(request("vfs-incarnation", StorageAccess::ReadWrite))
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
fn same_namespace_serializes_while_a_distinct_namespace_can_overlap() {
    let (_temporary, root) = fixture();
    let host = Arc::new(StorageHost::open(&root, StorageLimits::default()).expect("host"));
    let held = host
        .grant(scoped_request(
            "lease-held",
            StorageAccess::ReadOnly,
            "c0123abc:1712345678.000100",
        ))
        .expect("held grant");
    let held = host.begin(held).expect("held transaction");

    let (same_send, same_receive) = mpsc::channel();
    let same_host = Arc::clone(&host);
    let same = thread::spawn(move || {
        let result = same_host
            .grant(scoped_request(
                "lease-same",
                StorageAccess::ReadOnly,
                "c0123abc:1712345678.000100",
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
                "lease-distinct",
                StorageAccess::ReadOnly,
                "c0123abc:1712345678.000200",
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
fn concurrent_namespace_and_root_caps_are_atomic_and_denials_are_byte_identical() {
    let (_seed_temporary, seed_root) = fixture();
    let seed_limits = StorageLimits {
        max_namespace_bytes: 32 * 1024,
        max_file_bytes: 1,
        ..StorageLimits::default()
    };
    let seed = StorageHost::open(&seed_root, seed_limits.clone()).expect("seed host");
    let seed_grant = seed
        .grant(scoped_request(
            "root-cap-seed",
            StorageAccess::ReadOnly,
            "c0123abc:1712345678.000100",
        ))
        .expect("one namespace fits");
    drop(seed_grant);
    drop(seed);
    let exact = logical_tree_usage(&seed_root);

    let limits = StorageLimits {
        max_root_bytes: exact.0,
        ..seed_limits
    };
    let (_temporary, root) = fixture();
    let host = Arc::new(StorageHost::open(&root, limits).expect("exact-cap host"));
    let barrier = Arc::new(Barrier::new(3));
    let mut workers = Vec::new();
    for (index, conversation) in ["c0123abc:1712345678.000100", "c0123abc:1712345678.000200"]
        .into_iter()
        .enumerate()
    {
        let host = Arc::clone(&host);
        let barrier = Arc::clone(&barrier);
        workers.push(thread::spawn(move || {
            barrier.wait();
            host.grant(scoped_request(
                &format!("root-cap-race-{index}"),
                StorageAccess::ReadOnly,
                conversation,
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
            .filter(|result| matches!(
                result,
                Err(StorageHostError::Limit(StorageLimit::RootBytes))
            ))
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
            "root-cap-plus-one",
            StorageAccess::ReadOnly,
            "c0123abc:1712345678.000300",
        )),
        Err(StorageHostError::Limit(StorageLimit::RootBytes))
    ));
    assert_eq!(tree_snapshot(&root), before);
    assert_eq!(logical_tree_usage(&root), exact);
}

#[test]
fn two_folders_growing_at_once_never_pass_the_root_cap() {
    const ROUNDS: usize = 500;
    const GROWTH: usize = 512;
    let conversations = ["c0123abc:1712345678.000100", "c0123abc:1712345678.000200"];
    let (_temporary, root) = fixture();
    let seed = StorageHost::open(&root, StorageLimits::default()).expect("seed host");
    for conversation in conversations {
        let grant = seed
            .grant(scoped_request(
                "seed",
                StorageAccess::ReadWrite,
                conversation,
            ))
            .expect("seed grant");
        let mut writer = seed.begin(grant).expect("seed writer");
        save(&mut writer, "shared.db", 0, b"").expect("empty file");
        writer.commit().expect("seed");
    }
    drop(seed);
    let limits = StorageLimits {
        max_root_bytes: logical_tree_usage(&root).0 + 2 * GROWTH as u64 - 1,
        max_namespace_bytes: 32 * 1024,
        max_file_bytes: 4_096,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits.clone()).expect("host");
    let barrier = Barrier::new(2);
    let [first, second] = thread::scope(|scope| {
        conversations
            .map(|conversation| {
                let (host, barrier) = (&host, &barrier);
                scope.spawn(move || {
                    let grant = host
                        .grant(scoped_request(
                            "grow",
                            StorageAccess::ReadWrite,
                            conversation,
                        ))
                        .expect("grant");
                    let mut writer = host.begin(grant).expect("writer");
                    let write = OpenOptions {
                        write: true,
                        ..OpenOptions::default()
                    };
                    let file = writer.vfs_open("shared.db", write).expect("open");
                    (0..ROUNDS)
                        .map(|_| {
                            // Every round starts with both files empty.
                            let emptied = writer.vfs_truncate(file, 0);
                            barrier.wait();
                            let grown = writer.vfs_write_at(file, 0, &[b'a'; GROWTH]);
                            barrier.wait();
                            emptied.and(grown)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .map(|worker| worker.join().expect("worker"))
    });
    for (round, pair) in first.iter().zip(&second).enumerate() {
        assert!(
            matches!(
                pair,
                (
                    Ok(()),
                    Err(StorageHostError::Limit(StorageLimit::RootBytes))
                ) | (
                    Err(StorageHostError::Limit(StorageLimit::RootBytes)),
                    Ok(())
                )
            ),
            "round {round}: {pair:?}"
        );
    }
    drop(host);
    let reopened = StorageHost::open(&root, limits).expect("the store still opens");
    let mut sizes = conversations.map(|conversation| {
        let grant = reopened
            .grant(scoped_request(
                "read",
                StorageAccess::ReadOnly,
                conversation,
            ))
            .expect("read grant");
        size(&mut reopened.begin(grant).expect("reader"), "shared.db")
    });
    sizes.sort_unstable();
    assert_eq!(sizes, [Some(0), Some(GROWTH as u64)]);
}

#[test]
fn a_rename_fits_a_full_store_and_a_removal_makes_room() {
    let (_temporary, root) = fixture();
    let seed = StorageHost::open(&root, StorageLimits::default()).expect("seed host");
    let writer = |host: &StorageHost, invocation: &str| {
        host.begin(
            host.grant(request(invocation, StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("writer")
    };
    let mut filling = writer(&seed, "fill");
    save(&mut filling, "old.db", 0, &[b'a'; 4_096]).expect("fill");
    filling.commit().expect("commit");
    drop(seed);
    let full = logical_tree_usage(&root).0;
    let limits = StorageLimits {
        max_root_bytes: full,
        max_namespace_bytes: full,
        max_file_bytes: 8_192,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits).expect("a full store opens");
    let mut moving = writer(&host, "move");
    moving
        .vfs_rename_atomic("old.db", "new.db", false, Durability::Full)
        .expect("a rename grows nothing");
    assert!(matches!(
        save(&mut moving, "extra.db", 0, b""),
        Err(StorageHostError::Limit(StorageLimit::RootBytes))
    ));
    moving
        .vfs_remove("new.db", Durability::Full)
        .expect("a removal needs no room");
    save(&mut moving, "extra.db", 0, &[b'b'; 4_096]).expect("the removal's bytes are free");
    assert_eq!(moving.commit().expect("commit").quota_denials, 1);
    assert_eq!(logical_tree_usage(&root).0, full);
}

#[test]
fn one_run_passes_every_former_run_limit_and_keeps_its_counts() {
    const CALLS: u64 = 4_200;
    const PAGE: usize = 4_096;
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let mut run = host
        .begin(
            host.grant(request("long-run", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("run");
    let create = OpenOptions {
        read: true,
        write: true,
        create: true,
        ..OpenOptions::default()
    };
    let files = (0..70)
        .map(|index| run.vfs_open(&format!("{index}.db"), create).expect("open"))
        .collect::<Vec<_>>();
    for _ in 0..CALLS {
        run.vfs_write_at(files[0], 0, &[b'a'; PAGE]).expect("write");
        let page = run.vfs_read_at(files[0], 0, 4_096).expect("read");
        assert_eq!(page.len(), PAGE);
    }
    for _ in 0..17 {
        assert_eq!(run.vfs_random_bytes(256).expect("random").len(), 256);
    }
    assert!(matches!(
        run.vfs_random_bytes(257),
        Err(StorageHostError::QuotaExceeded)
    ));
    for file in files {
        run.vfs_close(file).expect("close");
    }
    let evidence = run.commit().expect("finish");
    assert_eq!(evidence.operations, 70 + 2 * CALLS + 18 + 70);
    assert_eq!(evidence.read_bytes, CALLS * PAGE as u64);
    assert_eq!(evidence.write_bytes, CALLS * PAGE as u64);
}

#[test]
fn open_files_share_one_ceiling_across_runs() {
    let (_temporary, root) = fixture();
    let limits = StorageLimits {
        max_open_handles: 2,
        ..StorageLimits::default()
    };
    let host = StorageHost::open(&root, limits).expect("host");
    let create = OpenOptions {
        write: true,
        create: true,
        ..OpenOptions::default()
    };
    let [mut first, mut second] =
        ["c0123abc:1712345678.000100", "c0123abc:1712345678.000200"].map(|conversation| {
            host.begin(
                host.grant(scoped_request(
                    "open-files",
                    StorageAccess::ReadWrite,
                    conversation,
                ))
                .expect("grant"),
            )
            .expect("run")
        });
    first.vfs_open("a.db", create).expect("first file");
    let file = first.vfs_open("b.db", create).expect("second file");
    let before = tree_snapshot(&root);
    assert!(matches!(
        second.vfs_open("a.db", create),
        Err(StorageHostError::Limit(StorageLimit::OpenFiles))
    ));
    assert_eq!(tree_snapshot(&root), before);
    first.vfs_close(file).expect("close");
    second.vfs_open("a.db", create).expect("the freed handle");
    first.abort();
    second
        .vfs_open("b.db", create)
        .expect("the ended run's handle");
}

#[test]
fn a_copy_that_does_not_fit_is_refused_before_it_makes_a_folder() {
    let (_temporary, root) = fixture();
    let copy = |limits: &StorageLimits| {
        copy_agent_database(
            &root,
            limits,
            &"turso".parse().expect("provider"),
            &"reviewer".parse().expect("agent"),
            &"alice".parse().expect("principal"),
        )
    };
    let refused = |result| {
        matches!(
            result,
            Err(StorageCopyError::Storage(StorageHostError::QuotaExceeded))
        )
    };

    let no_layout = StorageLimits {
        max_root_bytes: 3 * 4_096,
        max_namespace_bytes: 4_096,
        max_file_bytes: 1,
        ..StorageLimits::default()
    };
    assert!(refused(copy(&no_layout)));
    assert!(!root.exists());

    let host = StorageHost::open(&root, StorageLimits::default()).expect("seed host");
    let mut writer = host
        .begin(
            host.grant(agent_request(
                "copy-source",
                "turso",
                "reviewer",
                StorageAccess::ReadWrite,
                None,
            ))
            .expect("grant"),
        )
        .expect("writer");
    save(&mut writer, "main.db", 0, b"current").expect("source");
    writer.commit().expect("commit");
    drop(host);
    let seeded = logical_tree_usage(&root).0;

    let identity = r#"{"apiVersion":"dekopon.dev/storage-resource/v1alpha1","scope":"instance","values":["instance-v1","turso","reviewer","alice"]}"#;
    let exact = StorageLimits {
        max_root_bytes: seeded + 8 * 4_096 + (identity.len() + b"current".len()) as u64,
        max_namespace_bytes: 4 * 4_096 + b"current".len() as u64,
        max_file_bytes: b"current".len() as u64,
        ..StorageLimits::default()
    };
    let namespaces = fs::File::open(root.join("namespaces")).expect("folders");
    let untouched = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000);
    for limits in [
        StorageLimits {
            max_root_bytes: seeded + 4_095,
            ..exact.clone()
        },
        StorageLimits {
            max_root_bytes: exact.max_root_bytes - 1,
            ..exact.clone()
        },
        StorageLimits {
            max_namespace_bytes: exact.max_namespace_bytes - 1,
            ..exact.clone()
        },
        StorageLimits {
            max_file_bytes: exact.max_file_bytes - 1,
            ..exact.clone()
        },
    ] {
        namespaces.set_modified(untouched).expect("set time");
        assert!(refused(copy(&limits)), "{limits:?}");
        // A folder that was made and removed again would still have changed this time.
        assert_eq!(
            namespaces
                .metadata()
                .and_then(|metadata| metadata.modified())
                .expect("time"),
            untouched,
            "{limits:?}"
        );
    }

    copy(&exact).expect("a copy that fits exactly");
    assert_eq!(logical_tree_usage(&root).0, exact.max_root_bytes);
    StorageHost::open(&root, exact).expect("the full store opens");
}

#[test]
fn storage_operation_limits_refuse_before_any_byte_changes() {
    let (_temporary, root) = fixture();
    let bounds = StorageBounds {
        read_bytes_per_call: 64,
        write_bytes_per_call: 4,
        ..StorageBounds::default()
    };
    let host =
        StorageHost::open_with_bounds(&root, StorageLimits::default(), bounds).expect("host");
    let mut writer = host
        .begin(
            host.grant(request("write-budget", StorageAccess::ReadWrite))
                .expect("grant"),
        )
        .expect("writer");
    save(&mut writer, "shared.db", 0, b"0123").expect("write at the call limit");
    let file = writer
        .vfs_open(
            "shared.db",
            OpenOptions {
                read: true,
                ..OpenOptions::default()
            },
        )
        .unwrap();
    let before = tree_snapshot(&root);
    assert!(matches!(
        writer.vfs_read_at(file, 0, 128),
        Err(StorageHostError::Limit(StorageLimit::ReadBytes(64)))
    ));
    writer.vfs_close(file).unwrap();
    assert!(matches!(
        save(&mut writer, "shared.db", 4, b"45678"),
        Err(StorageHostError::Limit(StorageLimit::WriteBytes(4)))
    ));
    assert_eq!(tree_snapshot(&root), before);
    save(&mut writer, "shared.db", 4, b"4567").expect("a second write at the call limit");
    writer.commit().expect("commit");
    assert_eq!(
        read_shared(&host, request("budget-read", StorageAccess::ReadOnly)).as_deref(),
        Some(b"01234567".as_slice())
    );
}

#[test]
fn concurrent_first_grants_publish_one_generation() {
    let (_temporary, root) = fixture();
    let host = Arc::new(StorageHost::open(&root, StorageLimits::default()).expect("host"));
    let barrier = Arc::new(Barrier::new(9));
    let workers = (0..8)
        .map(|index| {
            let host = Arc::clone(&host);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                let grant = host.grant(request(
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
    assert_eq!(generations(&only_base(&root)).len(), 1);
}

#[test]
fn a_corrupt_namespace_resets_once_without_losing_its_generation_or_neighbour() {
    let (_temporary, root) = fixture();
    let first_scope =
        |invocation: &str, access| scoped_request(invocation, access, "c0123abc:1712345678.000100");
    let second_scope =
        |invocation: &str, access| scoped_request(invocation, access, "c0123abc:1712345678.000200");
    let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
    let mut first = host
        .begin(
            host.grant(first_scope("corrupt-first", StorageAccess::ReadWrite))
                .expect("first grant"),
        )
        .expect("first transaction");
    save(&mut first, "shared.db", 0, b"first").expect("first write");
    first.commit().expect("first commit");
    let first_base = only_base(&root);
    let mut second = host
        .begin(
            host.grant(second_scope("corrupt-second", StorageAccess::ReadWrite))
                .expect("second grant"),
        )
        .expect("second transaction");
    save(&mut second, "shared.db", 0, b"second").expect("second write");
    second.commit().expect("second commit");
    let token = first_base
        .file_name()
        .expect("base token")
        .to_string_lossy()
        .into_owned();
    let [previous] = <[String; 1]>::try_from(generations(&first_base)).expect("one generation");
    let damaged = first_base.join(&previous).join("data").join("not-a-token");
    fs::write(&damaged, b"stray").expect("stray logical entry");
    fs::set_permissions(&damaged, fs::Permissions::from_mode(0o600)).expect("stray mode");

    let (refused, log) =
        captured(|| host.grant(first_scope("corrupt-reset", StorageAccess::ReadOnly)));
    let error = refused.expect_err("the invocation that finds the corruption fails");
    assert!(error.namespace_reset(), "{error}");
    let StorageHostError::Corrupt {
        scope: "logical-token",
        site: Some(site),
    } = &error
    else {
        panic!("expected a reset namespace corruption, got {error:?}");
    };
    assert_eq!(site.namespace.as_deref(), Some(token.as_str()));
    assert_eq!(site.generation.as_deref(), Some(previous.as_str()));
    assert_eq!(site.path.as_deref(), Some(damaged.as_path()));
    assert_eq!(site.reset.as_deref(), Some(previous.as_str()));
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
    let events = log.events_where(
        "dekopon_storage_host",
        &[("message", "storage.namespace.reset")],
    );
    assert_eq!(events.len(), 1, "{events:?}");
    for (field, value) in [
        ("storage.namespace", token.as_str()),
        ("storage.previous_generation", previous.as_str()),
        ("storage.generation", previous.as_str()),
        ("error.type", "logical-token"),
    ] {
        assert_eq!(events[0].field(field), Some(value), "{field}: {events:?}");
    }
    let rendered = error_chain(&error);
    assert!(rendered.contains(&token), "{rendered}");
    assert!(rendered.contains("logical-token"), "{rendered}");

    let (retried, log) =
        captured(|| read_shared(&host, first_scope("corrupt-retry", StorageAccess::ReadOnly)));
    assert_eq!(retried, None);
    assert!(
        log.events_where(
            "dekopon_storage_host",
            &[("message", "storage.namespace.reset")]
        )
        .is_empty(),
        "the reset repeated"
    );
    assert_eq!(generations(&first_base), kept);
    assert_eq!(
        read_shared(
            &host,
            second_scope("neighbour-read", StorageAccess::ReadOnly)
        )
        .as_deref(),
        Some(b"second".as_slice())
    );
}

#[test]
fn space_storage_separates_channels_and_shares_threads() {
    for transport in ["slack", "discord"] {
        let (_temporary, root) = fixture();
        let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
        let scoped = |channel: &str, thread: &str| {
            StorageGrantRequest::new(
                "space-storage".parse().expect("invocation"),
                "storage-probe.run".parse().expect("capability"),
                "storage-probe".parse().expect("provider"),
                StorageInterface::DurableFiles,
                StorageAccess::ReadWrite,
                StorageScope::Space,
                "reviewer".parse().expect("agent"),
                transport,
                transport,
                channel,
                thread,
            )
            .with_space_key(Some(dekopon_core::SpaceKey {
                agent: "reviewer".parse().expect("agent"),
                transport: transport.to_owned().into(),
                workspace: Some("workspace".to_owned().into()),
                channel: channel.to_owned().into(),
            }))
        };
        let first = host
            .prepare_grant(scoped("channel-a", "thread-1"))
            .expect("first");
        let namespace = first.namespace().to_owned();
        let mut writer = host
            .begin(first.materialize().expect("grant"))
            .expect("writer");
        save(&mut writer, "shared.db", 0, b"space").expect("write");
        writer.commit().expect("commit");
        for (channel, thread, same) in [
            ("channel-a", "", true),
            ("channel-a", "thread-2", true),
            ("channel-b", "thread-1", false),
        ] {
            let next = host.prepare_grant(scoped(channel, thread)).expect("second");
            assert_eq!(next.namespace() == namespace, same);
            assert_eq!(
                read_shared(&host, scoped(channel, thread)).is_some(),
                same,
                "{channel} {thread}"
            );
        }
        assert_eq!(
            generations(&root.join("namespaces").join(&namespace)).len(),
            1
        );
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
                    &format!("substitution-{level}"),
                    StorageAccess::ReadWrite,
                ))
                .expect("grant"),
            )
            .expect("transaction");
        save(&mut transaction, "shared.db", 0, b"seed").expect("write");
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
            host.grant(request("empty-growth", StorageAccess::ReadWrite))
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
        Err(StorageHostError::Limit(StorageLimit::FileBytes(8)))
    ));
    assert_eq!(tree_snapshot(&root), before);
    writer.abort();
    let mut reader = host
        .begin(
            host.grant(request("empty-reopen", StorageAccess::ReadOnly))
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
fn a_generation_lease_timeout_releases_the_base_for_retry() {
    use std::time::{Duration, Instant};

    let (_temporary, root) = fixture();
    let timeout = Duration::from_millis(30);
    let bounds = StorageBounds {
        lock_timeout: timeout,
        ..StorageBounds::default()
    };
    let host = StorageHost::open_with_bounds(&root, StorageLimits::default(), bounds).unwrap();
    let grant = || {
        host.grant(request("lease", StorageAccess::ReadOnly))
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
        StorageHost::open_with_bounds(
            &root,
            StorageLimits::default(),
            StorageBounds {
                lock_timeout: std::time::Duration::from_millis(TIMEOUT_MS),
                ..StorageBounds::default()
            },
        )
        .expect("host"),
    );
    let held = host
        .grant(scoped_request(
            "lease-held",
            StorageAccess::ReadOnly,
            "c0123abc:1712345678.000100",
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
                    &format!("lease-contender-{index}"),
                    StorageAccess::ReadOnly,
                    "c0123abc:1712345678.000100",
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
