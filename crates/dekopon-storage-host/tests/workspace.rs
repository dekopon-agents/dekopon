#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests own their threads and synchronization"
)]

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dekopon_capability::{
    ConversationLevel, StorageAccess, StorageInterface, StorageIsolation, StorageRetention,
    StorageScope,
};
use dekopon_storage_host::{
    Carried, CommitFilesError, EntryKind, Failure, FileWrite, FsConfig, GrantContinuity,
    MAX_LIST_ENTRIES, OverrideMatch, Pool, PoolCarry, PoolIsolation, PoolLimits, PoolOverride,
    QuotaLimit, QuotaRefusal, RetentionPolicies, StageFrom, StorageConfigError,
    StorageGrantRequest, StorageHost, StorageHostError, StorageLimits, WorkspaceError,
    WorkspaceSession,
};
use dekopon_test_support::{CaptureLayer, Record};
use tracing_subscriber::prelude::*;

const MIB: u64 = 1024 * 1024;
const PIPE_CHUNK: usize = 4096;
const PIPE_SLOTS: usize = 16;

struct Fixture {
    _temporary: tempfile::TempDir,
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap().join("storage");
        Self {
            _temporary: temporary,
            root,
        }
    }

    fn open(&self, fs: FsConfig) -> StorageHost {
        StorageHost::open(&self.root, limits(fs)).unwrap()
    }
}

fn limits(fs: FsConfig) -> StorageLimits {
    StorageLimits {
        fs,
        ..StorageLimits::default()
    }
}

fn small(max_total: u64, pool: u64, file: u64, files: u64) -> FsConfig {
    FsConfig {
        max_total_bytes: max_total,
        min_free_disk_bytes: 0,
        per_pool: PoolLimits {
            max_bytes: pool,
            max_files: files,
            max_file_bytes: file,
        },
        overrides: Vec::new(),
    }
}

#[derive(Clone, Copy)]
struct At<'a> {
    agent: &'a str,
    provider: &'a str,
    kind: &'a str,
    channel: &'a str,
    thread: Option<&'a str>,
    level: ConversationLevel,
    isolation: StorageIsolation,
    access: StorageAccess,
}

const TRANSPORT: &str = "example-slack";
const AT: At<'static> = At {
    agent: "ergo",
    provider: "provider-fs",
    kind: "slack",
    channel: "c0cdh8pfhkk",
    thread: Some("1765100000.000100"),
    level: ConversationLevel::Thread,
    isolation: StorageIsolation::Shared,
    access: StorageAccess::ReadWrite,
};

fn session(host: &StorageHost, at: At<'_>) -> WorkspaceSession {
    named_session(host, at, "workspace-invocation")
}

fn named_session(host: &StorageHost, at: At<'_>, invocation: &str) -> WorkspaceSession {
    let request = StorageGrantRequest::new(
        invocation.parse().unwrap(),
        "fs.put".parse().unwrap(),
        at.provider.parse().unwrap(),
        StorageInterface::Workspace,
        at.access,
        StorageScope::SharedConversation,
        at.agent.parse().unwrap(),
        "drn:slack:user:t0123abc:u9xyz".parse().unwrap(),
        at.kind,
        TRANSPORT,
        at.channel,
        "unused",
        GrantContinuity::Relaxed,
    )
    .with_workspace(at.level, at.isolation, at.thread.map(str::to_owned));
    host.begin_workspace(host.grant(request).unwrap()).unwrap()
}

fn pool_of(host: &StorageHost) -> Arc<Pool> {
    session(host, AT).pool()
}

fn put(pool: &Arc<Pool>, path: &str, bytes: &[u8]) -> Result<(), WorkspaceError> {
    let mut staged = pool.stage(path, StageFrom::Empty)?;
    for (index, chunk) in bytes.chunks(MIB as usize).enumerate() {
        staged.write_at(index as u64 * MIB, chunk)?;
    }
    staged.publish()
}

fn read_all(pool: &Pool, path: &str) -> Result<Vec<u8>, WorkspaceError> {
    let file = pool.open(path)?;
    let mut out = Vec::new();
    loop {
        let chunk = file.read_at(out.len() as u64, MIB as u32)?;
        if chunk.is_empty() {
            return Ok(out);
        }
        out.extend_from_slice(&chunk);
    }
}

fn text(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|index| match index % 64 {
            63 => b'\n',
            column => b'a' + ((column as u8).wrapping_add(seed)) % 26,
        })
        .collect()
}

fn held(pool: &Pool) -> (u64, u64) {
    let usage = pool.usage();
    (usage.used_bytes, usage.files)
}

fn refusal(error: WorkspaceError) -> QuotaRefusal {
    let Failure::QuotaExceeded(refusal) = error.failure else {
        panic!("expected a quota refusal, got {error:?}");
    };
    refusal
}

#[test]
fn the_path_index_survives_a_restart_and_usage_is_recounted() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    pool.create_directory("Src").unwrap();
    pool.create_directory("src").unwrap();
    pool.create_directory("src/Deep Dir").unwrap();
    put(&pool, "Src/Main.rs", b"upper").unwrap();
    put(&pool, "src/main.rs", b"lower!").unwrap();
    put(&pool, "src/Deep Dir/résumé.md", &text(10_000, 1)).unwrap();
    put(&pool, "README.md", b"# readme\n").unwrap();
    let before = pool.usage();
    let listing = pool.list("/", None, 100).unwrap();
    std::mem::forget(pool.stage("never-committed", StageFrom::Empty).unwrap());
    drop(pool);
    drop(host);

    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    assert_eq!(pool.list("/", None, 100).unwrap(), listing);
    assert_eq!(
        listing
            .entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        ["README.md", "Src", "src"]
    );
    assert_eq!(read_all(&pool, "Src/Main.rs").unwrap(), b"upper");
    assert_eq!(read_all(&pool, "src/main.rs").unwrap(), b"lower!");
    assert_eq!(
        read_all(&pool, "/src/Deep Dir/résumé.md/").unwrap(),
        text(10_000, 1)
    );
    let after = pool.usage();
    assert_eq!(after.used_bytes, before.used_bytes);
    assert_eq!(after.files, before.files);
    assert_eq!(after.used_bytes, 5 + 6 + 10_000 + 9);
    assert_eq!(after.files, 7);
    assert_eq!(host.workspace_used_bytes(), after.used_bytes);
    let stat = pool.stat("src/Deep Dir").unwrap().unwrap();
    assert_eq!(stat.kind, EntryKind::Directory);
    assert!(pool.stat("missing").unwrap().is_none());
}

#[test]
fn a_listing_pages_by_cursor_in_byte_order() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    for name in ["b", "a", "C", "d"] {
        put(&pool, name, name.as_bytes()).unwrap();
    }
    let first = pool.list("", None, 3).unwrap();
    assert_eq!(
        first
            .entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        ["C", "a", "b"]
    );
    let rest = pool.list("", first.next_cursor.as_deref(), 3).unwrap();
    assert_eq!(rest.entries.len(), 1);
    assert_eq!(rest.entries[0].name, "d");
    assert_eq!(rest.next_cursor, None);
}

#[test]
fn a_read_during_a_rename_of_the_same_path_never_tears() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    let size = 256 * 1024;
    let versions = (0..8_u8).map(|seed| text(size, seed)).collect::<Vec<_>>();
    put(&pool, "f", &versions[0]).unwrap();
    let done = AtomicBool::new(false);
    let reads = AtomicU64::new(0);
    thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    if let Ok(bytes) = read_all(&pool, "f") {
                        assert!(versions.contains(&bytes), "a read tore");
                        reads.fetch_add(1, Ordering::AcqRel);
                    }
                }
            });
        }
        for round in 0..40 {
            let next = &versions[round % versions.len()];
            put(&pool, "next", next).unwrap();
            pool.rename("next", "f").unwrap();
        }
        done.store(true, Ordering::Release);
    });
    assert!(reads.load(Ordering::Acquire) > 0);
    assert_eq!(host.workspace_lock_stats().wait_ns_max, 0);
}

fn fs_cat(pool: &Pool, path: &str, out: &SyncSender<Vec<u8>>) -> u64 {
    let file = pool.open(path).unwrap();
    let mut offset = 0;
    loop {
        let chunk = file.read_at(offset, PIPE_CHUNK as u32).unwrap();
        if chunk.is_empty() || out.send(chunk.clone()).is_err() {
            return offset;
        }
        offset += chunk.len() as u64;
    }
}

fn fs_put(session: &mut WorkspaceSession, path: &str, input: Receiver<Vec<u8>>) -> u64 {
    let mut staged = session.pool().stage(path, StageFrom::Empty).unwrap();
    let mut offset = 0;
    for chunk in &input {
        staged.write_at(offset, &chunk).unwrap();
        offset += chunk.len() as u64;
    }
    session.commit(staged);
    offset
}

#[test]
fn a_reader_and_a_writer_on_one_pool_never_wait_in_either_start_order() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let source = text(4 * MIB as usize, 3);
    put(&pool_of(&host), "a", &source).unwrap();
    let base = host.workspace_lock_stats();
    for (writer_first, dst) in [(false, "b"), (true, "b2"), (false, "a"), (true, "a")] {
        let before = host.workspace_lock_stats();
        let cat_pool = pool_of(&host);
        let mut writer = session(&host, AT);
        let (tx, rx) = sync_channel::<Vec<u8>>(PIPE_SLOTS);
        let (sent, written) = thread::scope(|scope| {
            let cat_pool = &cat_pool;
            let start_cat = || {
                scope.spawn(move || {
                    let sent = fs_cat(cat_pool, "a", &tx);
                    drop(tx);
                    sent
                })
            };
            let writer = &mut writer;
            if writer_first {
                let put = scope.spawn(move || fs_put(writer, dst, rx));
                thread::sleep(Duration::from_millis(20));
                let cat = start_cat();
                (cat.join().unwrap(), put.join().unwrap())
            } else {
                let cat = start_cat();
                thread::sleep(Duration::from_millis(20));
                let put = scope.spawn(move || fs_put(writer, dst, rx));
                (cat.join().unwrap(), put.join().unwrap())
            }
        });
        assert_eq!(sent, source.len() as u64);
        assert_eq!(written, sent);
        let streaming = host.workspace_lock_stats();
        assert_eq!(
            streaming.acquisitions, before.acquisitions,
            "streaming took a lock"
        );
        writer.finish(true).unwrap();
        assert_eq!(read_all(&cat_pool, dst).unwrap(), source);
    }
    let after = host.workspace_lock_stats();
    assert_eq!(after.acquisitions - base.acquisitions, 4, "one per publish");
    assert_eq!(after.contended, 0);
}

#[test]
fn the_last_publish_wins() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    let mut first = pool.stage("f", StageFrom::Empty).unwrap();
    let mut second = pool.stage("f", StageFrom::Empty).unwrap();
    first.write_at(0, b"first").unwrap();
    second.write_at(0, b"second").unwrap();
    second.publish().unwrap();
    first.publish().unwrap();
    assert_eq!(read_all(&pool, "f").unwrap(), b"first");
    assert_eq!(pool.usage().used_bytes, 5);
    assert_eq!(pool.usage().files, 1);
}

#[test]
fn an_explicit_discard_keeps_the_old_file_and_a_failed_invocation_commits_nothing() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    put(&pool, "f", b"old").unwrap();
    let baseline = held(&pool);

    let mut staged = pool.stage("f", StageFrom::Empty).unwrap();
    staged.write_at(0, b"discarded").unwrap();
    staged.discard();
    assert_eq!(read_all(&pool, "f").unwrap(), b"old");
    assert_eq!(held(&pool), baseline);

    let mut failed = session(&host, AT);
    let mut staged = failed.pool().stage("f", StageFrom::Current).unwrap();
    staged.write_at(3, b"+failed").unwrap();
    assert_eq!(staged.read_at(0, 64).unwrap(), b"old+failed");
    failed.commit(staged);
    assert_eq!(
        read_all(&pool, "f").unwrap(),
        b"old",
        "no read-your-writes before finish"
    );
    failed.finish(false).unwrap();
    assert_eq!(read_all(&pool, "f").unwrap(), b"old");
    assert_eq!(held(&pool), baseline);

    let mut succeeded = session(&host, AT);
    let mut staged = succeeded.pool().stage("f", StageFrom::Current).unwrap();
    staged.write_at(3, b"+new").unwrap();
    succeeded.commit(staged);
    succeeded.finish(true).unwrap();
    assert_eq!(read_all(&pool, "f").unwrap(), b"old+new");
    assert_eq!(pool.usage().used_bytes, 7);
}

#[test]
fn a_published_file_survives_a_failed_invocation_that_removed_the_old_one() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    put(&pool_of(&host), "old", b"old").unwrap();
    let invocation = session(&host, AT);
    let pool = invocation.pool();
    let mut staged = pool.stage("new", StageFrom::Empty).unwrap();
    staged.write_at(0, b"new").unwrap();
    staged.publish().unwrap();
    pool.remove("old").unwrap();
    invocation.finish(false).unwrap();
    assert_eq!(read_all(&pool, "new").unwrap(), b"new");
    assert_eq!(
        read_all(&pool, "old").unwrap_err().failure,
        Failure::NotFound
    );
}

#[test]
fn a_staged_file_reads_back_and_stats_its_own_bytes() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    let mut staged = pool.stage("pack", StageFrom::Empty).unwrap();
    staged.write_at(0, b"0123456789").unwrap();
    staged.write_at(10, b"abc").unwrap();
    assert_eq!(staged.read_at(8, 4).unwrap(), b"89ab");
    let stat = staged.stat().unwrap();
    assert_eq!((stat.kind, stat.size), (EntryKind::File, 13));
    assert!(stat.modified_ms > 0);
    assert!(pool.stat("pack").unwrap().is_none());
}

#[test]
fn a_component_over_255_encoded_bytes_is_name_too_long() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    put(&pool, &"a".repeat(255), b"ok").unwrap();
    put(&pool, &"A".repeat(85), b"ok").unwrap();
    for name in ["A".repeat(86), "é".repeat(43), "a".repeat(256)] {
        let error = pool.stage(&name, StageFrom::Empty).unwrap_err();
        assert_eq!(error.failure, Failure::NameTooLong);
        assert_eq!(error.path, name);
    }
    for escape in ["..", "a/../b", "a//b", "./a"] {
        assert_eq!(pool.open(escape).unwrap_err().failure, Failure::InvalidPath);
    }
}

#[test]
fn directory_renames_keep_descendants_readable_across_restart() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    pool.create_directory("d").unwrap();
    put(&pool, "d/f", b"data").unwrap();
    let mut top = String::from("d");
    let mut file = String::from("d/f");
    for step in 0..30 {
        let parent = format!("n{step:0199}");
        pool.create_directory(&parent).unwrap();
        let dest = format!("{parent}/{top}");
        if let Err(error) = pool.rename(&top, &dest) {
            assert!(step > 0, "the first move fits");
            assert_eq!(error.failure, Failure::NameTooLong);
            assert_eq!(pool.stat(&top).unwrap().unwrap().kind, EntryKind::Directory);
            assert_eq!(pool.stat(&dest).unwrap(), None);
            assert_eq!(read_all(&pool, &file).unwrap(), b"data");
            drop(pool);
            drop(host);
            let reopened = fixture.open(FsConfig::default());
            assert_eq!(read_all(&pool_of(&reopened), &file).unwrap(), b"data");
            return;
        }
        file = format!("{parent}/{file}");
        assert_eq!(read_all(&pool, &file).unwrap(), b"data");
        top = parent;
    }
    panic!("no rename refused an overlong descendant");
}

#[test]
fn byte_entry_and_rename_quotas_refuse_with_their_names_and_reads_keep_serving() {
    let fixture = Fixture::new();
    let host = fixture.open(small(64 * MIB, 4 * MIB, 2 * MIB, 4));
    let pool = pool_of(&host);
    put(&pool, "one", &text(2 * MIB as usize, 1)).unwrap();

    let too_big = put(&pool, "big", &text(2 * MIB as usize + 1, 2)).unwrap_err();
    assert_eq!(too_big.path, "/big");
    assert_eq!(refusal(too_big).limit, QuotaLimit::FileBytes);

    put(&pool, "two", &text(MIB as usize, 3)).unwrap();
    let error = put(&pool, "three", &text(2 * MIB as usize, 4)).unwrap_err();
    let pool_bytes = refusal(error.clone());
    assert_eq!(pool_bytes.limit, QuotaLimit::PoolBytes);
    assert_eq!(
        (pool_bytes.used, pool_bytes.cap, pool_bytes.requested),
        (4 * MIB, 4 * MIB, MIB)
    );
    assert_eq!(error.path, "/three");
    assert_eq!(read_all(&pool, "one").unwrap(), text(2 * MIB as usize, 1));

    let rewrite = put(&pool, "one", &text(2 * MIB as usize, 5)).unwrap_err();
    assert_eq!(
        refusal(rewrite).limit,
        QuotaLimit::PoolBytes,
        "a rewrite needs headroom for both copies"
    );

    pool.create_directory("d").unwrap();
    put(&pool, "d/x", b"x").unwrap();
    let entries = pool.create_directory("e").unwrap_err();
    assert_eq!(refusal(entries).limit, QuotaLimit::PoolFiles);
    pool.rename("d/x", "two").unwrap();
    assert_eq!(
        pool.usage().files,
        3,
        "a rename over a file frees its entry"
    );
    assert_eq!(pool.usage().used_bytes, 2 * MIB + 1);
    pool.create_directory("e").unwrap();
    assert_eq!(read_all(&pool, "two").unwrap(), b"x");
}

#[test]
fn a_write_is_refused_at_the_broker_wide_cap() {
    let fixture = Fixture::new();
    let host = fixture.open(small(3 * MIB, 2 * MIB, 2 * MIB, 100));
    let first = pool_of(&host);
    put(&first, "f", &text(2 * MIB as usize, 1)).unwrap();
    let second = session(
        &host,
        At {
            channel: "c-other",
            ..AT
        },
    )
    .pool();
    put(&second, "g", &text(MIB as usize, 2)).unwrap();
    let total = refusal(put(&second, "h", b"!").unwrap_err());
    assert_eq!(total.limit, QuotaLimit::TotalBytes);
    assert_eq!((total.used, total.cap), (3 * MIB, 3 * MIB));
    assert_eq!(second.usage().limiting, QuotaLimit::TotalBytes);
    assert_eq!(second.usage().broker_headroom_bytes, 0);
    assert_eq!(read_all(&first, "f").unwrap().len(), 2 * MIB as usize);
}

#[test]
fn a_write_is_refused_at_the_free_disk_floor() {
    let fixture = Fixture::new();
    let mut config = small(64 * MIB, 8 * MIB, 8 * MIB, 100);
    config.min_free_disk_bytes = u64::MAX / 2;
    let host = fixture.open(config);
    let pool = pool_of(&host);
    let floor = refusal(put(&pool, "f", b"x").unwrap_err());
    assert_eq!(floor.limit, QuotaLimit::FreeDisk);
    assert_eq!(floor.cap, u64::MAX / 2);
    let usage = pool.usage();
    assert_eq!(
        (usage.limiting, usage.headroom_bytes),
        (QuotaLimit::FreeDisk, 0)
    );
    assert_eq!(usage.used_bytes, 0);
}

#[test]
fn usage_matches_the_ledger_and_names_the_limiting_headroom() {
    let fixture = Fixture::new();
    let host = fixture.open(small(64 * MIB, 4 * MIB, 4 * MIB, 50));
    let pool = pool_of(&host);
    pool.create_directory("d").unwrap();
    put(&pool, "d/a", &text(1000, 1)).unwrap();
    put(&pool, "b", &text(500, 2)).unwrap();
    let mut staged = pool.stage("c", StageFrom::Empty).unwrap();
    staged.write_at(0, &text(300, 3)).unwrap();
    let usage = pool.usage();
    assert_eq!(
        usage.used_bytes, 1800,
        "a staged write counts until it ends"
    );
    assert_eq!(usage.files, 4);
    assert_eq!((usage.max_bytes, usage.max_files), (4 * MIB, 50));
    assert_eq!(usage.max_file_bytes, 4 * MIB);
    assert_eq!(usage.headroom_bytes, 4 * MIB - 1800);
    assert_eq!(usage.limiting, QuotaLimit::PoolBytes);
    assert_eq!(usage.broker_headroom_bytes, 64 * MIB - 1800);
    drop(staged);
    pool.remove("b").unwrap();
    assert_eq!(pool.usage().used_bytes, 1000);
    assert_eq!(pool.usage().files, 2);
    assert_eq!(host.workspace_used_bytes(), 1000);
}

#[test]
fn an_override_raises_one_agents_cap() {
    let fixture = Fixture::new();
    let mut config = small(64 * MIB, MIB, MIB, 100);
    config.overrides.push(PoolOverride {
        matches: OverrideMatch {
            agent: "scientist-developer".parse().unwrap(),
        },
        max_bytes: 3 * MIB,
    });
    let host = fixture.open(config);
    let developer = session(
        &host,
        At {
            agent: "scientist-developer",
            ..AT
        },
    );
    assert_eq!(developer.pool().usage().max_bytes, 3 * MIB);
    assert_eq!(pool_of(&host).usage().max_bytes, MIB);
}

#[test]
fn two_agents_pools_are_isolated() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let ergo = pool_of(&host);
    let other = session(
        &host,
        At {
            agent: "reviewer",
            ..AT
        },
    )
    .pool();
    put(&ergo, "secret", b"ergo").unwrap();
    assert_eq!(other.open("secret").unwrap_err().failure, Failure::NotFound);
    assert!(other.list("", None, 10).unwrap().entries.is_empty());
    assert_ne!(ergo.identity(), other.identity());
}

#[test]
fn levels_isolation_and_providers_key_pools_apart() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let identity = |at: At<'_>| session(&host, at).pool().identity().clone();
    let thread = identity(AT);
    let channel = identity(At {
        level: ConversationLevel::Channel,
        ..AT
    });
    let channel_other_thread = identity(At {
        level: ConversationLevel::Channel,
        thread: Some("1765100000.000200"),
        ..AT
    });
    let other_thread = identity(At {
        thread: Some("1765100000.000200"),
        ..AT
    });
    let discord = identity(At {
        kind: "discord",
        ..AT
    });
    let shared_other_provider = identity(At {
        provider: "provider-git",
        ..AT
    });
    let isolated = identity(At {
        isolation: StorageIsolation::Provider,
        ..AT
    });
    let isolated_other_provider = identity(At {
        isolation: StorageIsolation::Provider,
        provider: "provider-git",
        ..AT
    });
    assert_ne!(thread, channel);
    assert_eq!(
        channel, channel_other_thread,
        "a channel pool spans its threads"
    );
    assert_ne!(thread, other_thread);
    assert_ne!(thread, discord);
    assert_eq!(
        thread, shared_other_provider,
        "a shared pool spans providers"
    );
    assert_ne!(thread, isolated);
    assert_ne!(isolated, isolated_other_provider);
    assert_eq!(
        isolated.isolation(),
        &PoolIsolation::Provider("provider-fs".parse().unwrap())
    );
}

#[test]
fn the_sweeper_applies_retention_to_a_workspace_pool_by_its_identity() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    put(&pool_of(&host), "f", b"shared").unwrap();
    let isolated = At {
        isolation: StorageIsolation::Provider,
        ..AT
    };
    put(&session(&host, isolated).pool(), "f", b"isolated").unwrap();
    let held = session(
        &host,
        At {
            channel: "c-held",
            ..AT
        },
    );
    put(&held.pool(), "f", b"held").unwrap();
    thread::sleep(Duration::from_millis(20));

    let mut policies = RetentionPolicies::new();
    policies.workspace.insert(
        PoolIsolation::Shared,
        StorageRetention::IdleTtl(Duration::from_millis(1)),
    );
    let summary = host.sweep(&policies).unwrap();
    assert_eq!(summary.deleted, 1, "{summary:?}");
    assert_eq!(
        pool_of(&host).open("f").unwrap_err().failure,
        Failure::NotFound
    );
    assert_eq!(
        read_all(&session(&host, isolated).pool(), "f").unwrap(),
        b"isolated",
        "the provider pool has no policy"
    );
    assert_eq!(read_all(&held.pool(), "f").unwrap(), b"held", "in use");
    assert_eq!(host.workspace_used_bytes(), 8 + 4);
}

#[test]
fn a_read_only_session_refuses_writes() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let reader = session(
        &host,
        At {
            access: StorageAccess::ReadOnly,
            ..AT
        },
    );
    assert_eq!(
        reader.writable("f").unwrap_err().failure,
        Failure::PermissionDenied
    );
    assert!(session(&host, AT).writable("f").is_ok());
}

#[test]
fn quota_conflicts_fail_at_boot() {
    let fixture = Fixture::new();
    let conflict = |config: FsConfig| {
        StorageHost::open(&fixture.root, limits(config))
            .map(drop)
            .unwrap_err()
    };
    let pool_over_total = conflict(small(MIB, 2 * MIB, MIB, 10));
    assert!(matches!(
        pool_over_total,
        StorageHostError::Configuration(StorageConfigError::PoolCapOverTotal { agent: None, .. })
    ));
    let file_over_pool = conflict(small(4 * MIB, MIB, 2 * MIB, 10));
    assert!(matches!(
        file_over_pool,
        StorageHostError::Configuration(StorageConfigError::FileCapOverPoolCap { agent: None, .. })
    ));
    let override_case = |max_bytes| {
        let mut config = small(4 * MIB, 2 * MIB, MIB, 10);
        config.overrides.push(PoolOverride {
            matches: OverrideMatch {
                agent: "scientist-developer".parse().unwrap(),
            },
            max_bytes,
        });
        conflict(config)
    };
    assert!(matches!(
        override_case(8 * MIB),
        StorageHostError::Configuration(StorageConfigError::PoolCapOverTotal {
            agent: Some(_),
            ..
        })
    ));
    assert!(matches!(
        override_case(MIB / 2),
        StorageHostError::Configuration(StorageConfigError::FileCapOverPoolCap {
            agent: Some(_),
            ..
        })
    ));
    assert!(matches!(
        conflict(small(4 * MIB, MIB, MIB, 0)),
        StorageHostError::Configuration(StorageConfigError::Zero { .. })
    ));
    let mut twice = small(4 * MIB, 2 * MIB, MIB, 10);
    for max_bytes in [2 * MIB, 3 * MIB] {
        twice.overrides.push(PoolOverride {
            matches: OverrideMatch {
                agent: "scientist-developer".parse().unwrap(),
            },
            max_bytes,
        });
    }
    let StorageHostError::Configuration(StorageConfigError::DuplicateOverride { agent }) =
        conflict(twice.clone())
    else {
        panic!("a repeated override agent fails boot");
    };
    assert_eq!(agent, "scientist-developer");
    twice.per_pool.max_files = 0;
    twice.overrides[1].max_bytes = 8 * MIB;
    let StorageHostError::Configuration(StorageConfigError::Conflicts(all)) = conflict(twice)
    else {
        panic!("several conflicts are reported together");
    };
    assert_eq!(all.len(), 3, "{all:?}");
    let d1: FsConfig =
        serde_json::from_str(r#"{"maxTotalBytes":42949672960,"perPool":{"maxBytes":262144000}}"#)
            .unwrap();
    assert_eq!(d1, FsConfig::default());
    d1.validate().unwrap();
}

#[test]
fn the_workspace_root_appears_with_the_first_pool_and_leaves_the_namespace_layout_intact() {
    let fixture = Fixture::new();
    drop(fixture.open(FsConfig::default()));
    let workspace = Path::new(&fixture.root).join("workspace");
    assert!(
        !workspace.exists(),
        "a broker without workspace grants stays revertible"
    );
    let host = fixture.open(FsConfig::default());
    put(&pool_of(&host), "f", b"x").unwrap();
    assert!(workspace.join("pools").is_dir());
    drop(host);
    let host = fixture.open(FsConfig::default());
    assert_eq!(read_all(&pool_of(&host), "f").unwrap(), b"x");
}

fn stage_files(fixture: &Fixture) -> usize {
    walk(&fixture.root.join("workspace/pools"))
        .into_iter()
        .filter(|path| path.parent().is_some_and(|dir| dir.ends_with("stage")))
        .count()
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(walk(&path));
        } else {
            out.push(path);
        }
    }
    out
}

fn commit(session: &mut WorkspaceSession, path: &str, bytes: &[u8]) {
    let mut staged = session.pool().stage(path, StageFrom::Empty).unwrap();
    staged.write_at(0, bytes).unwrap();
    session.commit(staged);
}

fn replacements(capture: &CaptureLayer) -> Vec<Record> {
    capture.events_where(
        "dekopon_storage_host",
        &[("event", "storage_fs_commit_replaced_newer")],
    )
}

#[test]
fn a_deferred_commit_warns_once_when_it_replaces_another_writers_newer_file() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let writer = named_session(&host, AT, "writer");
    let pool = writer.pool();
    pool.create_directory("dir").unwrap();
    put(&pool, "dir/Existing file", b"original").unwrap();
    for path in ["dir/New file", "dir/Existing file"] {
        let mut concurrent = pool.stage(path, StageFrom::Empty).unwrap();
        concurrent.write_at(0, b"concurrent").unwrap();
        let capture = CaptureLayer::new();
        let _subscriber =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let mut invocation = named_session(&host, AT, "checkout");
        commit(&mut invocation, path, b"committed");
        // Linux filesystem timestamps can lag the wall clock by a tick.
        thread::sleep(Duration::from_millis(20));
        concurrent.publish().unwrap();
        assert!(replacements(&capture).is_empty());
        invocation.finish(true).unwrap();

        assert_eq!(read_all(&pool, path).unwrap(), b"committed");
        let events = replacements(&capture);
        assert_eq!(events.len(), 1);
        assert!(matches!(events[0], Record::Event { level: "WARN", .. }));
        assert_eq!(
            events[0].field("storage.fs.path"),
            Some(format!("/{path}").as_str())
        );
        assert_eq!(events[0].field("invocation.id"), Some("checkout"));
    }
}

#[test]
fn deferred_commits_ignore_missing_unchanged_and_own_files() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let other = pool_of(&host);
    put(&other, "unchanged", b"original").unwrap();
    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let mut invocation = named_session(&host, AT, "batch");
    let pool = invocation.pool();
    thread::sleep(Duration::from_millis(20));
    put(&pool, "own", b"published").unwrap();
    put(&pool, "changed", b"published").unwrap();
    put(&other, "changed", b"other").unwrap();
    commit(&mut invocation, "twice", b"first");
    let files = writes(&[
        ("unchanged", b"updated"),
        ("missing", b"created"),
        ("own", b"committed"),
        ("twice", b"second"),
        ("changed", b"last"),
    ]);
    invocation.commit_files(&files).unwrap();
    assert!(replacements(&capture).is_empty());
    invocation.finish(true).unwrap();
    for file in files {
        assert_eq!(read_all(&pool, &file.path).unwrap(), file.bytes);
    }
    let events = replacements(&capture);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].field("storage.fs.path"), Some("/changed"));
    assert_eq!(events[0].field("invocation.id"), Some("batch"));
}

#[test]
fn a_commit_that_cannot_publish_at_finish_publishes_none_of_the_invocations_writes() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    put(&pool, "a", b"old a").unwrap();
    put(&pool, "b", b"old b").unwrap();
    pool.create_directory("d").unwrap();
    let baseline = held(&pool);

    let mut invocation = session(&host, AT);
    commit(&mut invocation, "a", b"new a");
    commit(&mut invocation, "c", b"new c");
    commit(&mut invocation, "d/f", b"new d/f");
    commit(&mut invocation, "b", b"new b");
    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    thread::sleep(Duration::from_millis(20));
    put(&pool, "a", b"other").unwrap();
    pool.remove("d").unwrap();
    assert!(matches!(invocation.finish(true), Err(StorageHostError::Io)));
    assert!(replacements(&capture).is_empty());
    assert_eq!(read_all(&pool, "a").unwrap(), b"other");
    assert_eq!(read_all(&pool, "b").unwrap(), b"old b");
    assert!(pool.stat("c").unwrap().is_none());
    pool.create_directory("d").unwrap();
    assert_eq!(held(&pool), baseline);
    assert_eq!(stage_files(&fixture), 0);

    let mut invocation = session(&host, AT);
    commit(&mut invocation, "a", b"first");
    commit(&mut invocation, "a", b"second a");
    commit(&mut invocation, "d/f", b"f");
    assert_eq!(
        invocation.finish(true).unwrap().syncs,
        0,
        "a workspace publish makes no disk sync"
    );
    assert_eq!(read_all(&pool, "a").unwrap(), b"second a");
    assert_eq!(read_all(&pool, "d/f").unwrap(), b"f");
    assert_eq!(pool.usage().used_bytes, 8 + 5 + 1);
    assert_eq!(pool.usage().files, baseline.1 + 1);
    assert_eq!(stage_files(&fixture), 0);
}

#[test]
fn an_empty_write_reserves_nothing() {
    let fixture = Fixture::new();
    let host = fixture.open(small(64 * MIB, 4 * MIB, 4 * MIB, 50));
    let pool = pool_of(&host);
    for _ in 0..3 {
        let mut staged = pool.stage("empty", StageFrom::Empty).unwrap();
        staged.write_at(3 * MIB, &[]).unwrap();
        assert_eq!(pool.usage().used_bytes, 0);
        staged.publish().unwrap();
        assert_eq!(pool.usage().used_bytes, 0);
        pool.remove("empty").unwrap();
    }
    assert_eq!(pool.usage().used_bytes, 0);
    assert_eq!(host.workspace_used_bytes(), 0);
}

#[test]
fn staging_the_current_file_is_refused_before_it_is_copied() {
    let fixture = Fixture::new();
    let host = fixture.open(small(64 * MIB, 3 * MIB, 2 * MIB, 50));
    let pool = pool_of(&host);
    put(&pool, "f", &text(2 * MIB as usize, 1)).unwrap();
    let refused = refusal(pool.stage("f", StageFrom::Current).unwrap_err());
    assert_eq!(
        (refused.limit, refused.used, refused.requested),
        (QuotaLimit::PoolBytes, 2 * MIB, 2 * MIB)
    );
    assert_eq!(stage_files(&fixture), 0);
    assert_eq!(pool.usage().used_bytes, 2 * MIB);
    assert_eq!(pool.usage().files, 1);
}

#[test]
fn staging_onto_a_directory_is_refused_at_stage() {
    let fixture = Fixture::new();
    let host = fixture.open(small(64 * MIB, 4 * MIB, 4 * MIB, 50));
    let pool = pool_of(&host);
    pool.create_directory("d").unwrap();
    for from in [StageFrom::Empty, StageFrom::Current] {
        let error = pool.stage("d", from).unwrap_err();
        assert_eq!(error.failure, Failure::IsADirectory);
    }
    assert_eq!(held(&pool), (0, 1));
    assert_eq!(stage_files(&fixture), 0);
}

fn writes(files: &[(&str, &[u8])]) -> Vec<FileWrite> {
    files
        .iter()
        .map(|(path, bytes)| FileWrite {
            path: (*path).to_owned(),
            bytes: bytes.to_vec(),
        })
        .collect()
}

fn entry_error(error: CommitFilesError) -> WorkspaceError {
    match error {
        CommitFilesError::Entry(error) => error,
        CommitFilesError::Limit(error) => panic!("expected an entry error, got {error:?}"),
    }
}

#[test]
fn five_hundred_files_in_one_commit_files_are_one_host_call_and_publish_on_success() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    let files = (0..500)
        .map(|index| FileWrite {
            path: format!("f{index:03}"),
            bytes: format!("file {index}").into_bytes(),
        })
        .collect::<Vec<_>>();

    let mut invocation = session(&host, AT);
    invocation.commit_files(&files).unwrap();
    assert!(pool.stat("f000").unwrap().is_none());
    assert_eq!(stage_files(&fixture), 500);
    let evidence = invocation.finish(true).unwrap();
    assert_eq!(evidence.operations, 1);
    for file in &files {
        assert_eq!(read_all(&pool, &file.path).unwrap(), file.bytes);
    }
    assert_eq!(pool.usage().files, 500);
    assert_eq!(stage_files(&fixture), 0);
}

#[test]
fn an_empty_commit_files_is_one_call_that_commits_nothing() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut invocation = session(&host, AT);
    invocation.commit_files(&[]).unwrap();
    assert!(!invocation.has_commits());
    let evidence = invocation.finish(true).unwrap();
    assert_eq!((evidence.operations, evidence.syncs), (1, 0));
}

#[test]
fn files_from_commit_files_publish_nothing_when_the_invocation_fails() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    put(&pool, "a", b"old a").unwrap();
    let baseline = held(&pool);

    let mut invocation = session(&host, AT);
    invocation
        .commit_files(&writes(&[("a", b"new a"), ("b", b"new b")]))
        .unwrap();
    let evidence = invocation.finish(false).unwrap();
    assert_eq!(evidence.syncs, 0);
    assert_eq!(read_all(&pool, "a").unwrap(), b"old a");
    assert!(pool.stat("b").unwrap().is_none());
    assert_eq!(held(&pool), baseline);
    assert_eq!(stage_files(&fixture), 0);
}

#[test]
fn a_failing_entry_stages_nothing_from_its_list_and_names_its_path() {
    let fixture = Fixture::new();
    let host = fixture.open(small(64 * MIB, 4 * MIB, 8, 50));
    let pool = pool_of(&host);
    pool.create_directory("d").unwrap();
    let over = Failure::QuotaExceeded(QuotaRefusal {
        limit: QuotaLimit::FileBytes,
        used: 0,
        cap: 8,
        requested: 10,
    });
    let cases: [(&str, &[u8], &str, Failure); 4] = [
        ("d/../x", b"x", "d/../x", Failure::InvalidPath),
        ("missing/x", b"x", "/missing/x", Failure::NotFound),
        ("d", b"x", "/d", Failure::IsADirectory),
        ("big", b"over eight", "/big", over),
    ];
    for (path, bytes, named, failure) in cases {
        let mut invocation = session(&host, AT);
        commit(&mut invocation, "prior", b"kept");
        let baseline = held(&pool);
        let error = entry_error(
            invocation
                .commit_files(&writes(&[("a", b"a"), (path, bytes), ("c", b"c")]))
                .unwrap_err(),
        );
        assert_eq!(error, WorkspaceError::at(named, failure));
        assert_eq!(stage_files(&fixture), 1);
        assert_eq!(held(&pool), baseline);
        invocation.finish(true).unwrap();
        assert_eq!(read_all(&pool, "prior").unwrap(), b"kept");
        assert!(pool.stat("a").unwrap().is_none());
        assert!(pool.stat("c").unwrap().is_none());
        assert_eq!(stage_files(&fixture), 0);
    }
}

#[test]
fn a_list_over_the_write_limits_is_refused_before_anything_is_staged() {
    let fixture = Fixture::new();
    let host = StorageHost::open(
        &fixture.root,
        StorageLimits {
            max_write_bytes_per_call: 8,
            max_write_bytes_per_invocation: 12,
            ..limits(FsConfig::default())
        },
    )
    .unwrap();

    let mut invocation = session(&host, AT);
    assert!(matches!(
        invocation.commit_files(&writes(&[("a", b"12345"), ("b", b"6789")])),
        Err(CommitFilesError::Limit(StorageHostError::QuotaExceeded))
    ));
    assert_eq!(stage_files(&fixture), 0);
    invocation
        .commit_files(&writes(&[("a", b"1234"), ("b", b"5678")]))
        .unwrap();
    assert!(matches!(
        invocation.commit_files(&writes(&[("c", b"12345")])),
        Err(CommitFilesError::Limit(StorageHostError::QuotaExceeded))
    ));
    assert_eq!(stage_files(&fixture), 2);
    assert_eq!(invocation.finish(false).unwrap().write_bytes, 8);
    assert_eq!(stage_files(&fixture), 0);
}

#[test]
fn commit_and_commit_files_publish_together_and_the_later_write_of_a_path_wins() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);

    let mut invocation = session(&host, AT);
    commit(&mut invocation, "a", b"first a");
    invocation
        .commit_files(&writes(&[("a", b"second a"), ("b", b"one"), ("b", b"two")]))
        .unwrap();
    commit(&mut invocation, "c", b"c");
    assert!(pool.stat("a").unwrap().is_none());
    invocation.finish(true).unwrap();
    assert_eq!(read_all(&pool, "a").unwrap(), b"second a");
    assert_eq!(read_all(&pool, "b").unwrap(), b"two");
    assert_eq!(read_all(&pool, "c").unwrap(), b"c");
    assert_eq!(held(&pool), (8 + 3 + 1, 3));
    assert_eq!(stage_files(&fixture), 0);

    let mut invocation = session(&host, AT);
    commit(&mut invocation, "a", b"lost");
    invocation.commit_files(&writes(&[("b", b"lost")])).unwrap();
    invocation.finish(false).unwrap();
    assert_eq!(read_all(&pool, "a").unwrap(), b"second a");
    assert_eq!(read_all(&pool, "b").unwrap(), b"two");
}

#[test]
fn a_read_only_session_refuses_commit_files_without_charging_a_call() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut reader = session(
        &host,
        At {
            access: StorageAccess::ReadOnly,
            ..AT
        },
    );
    let error = entry_error(reader.commit_files(&writes(&[("a", b"a")])).unwrap_err());
    assert_eq!(error, WorkspaceError::at("a", Failure::PermissionDenied));
    assert_eq!(reader.finish(true).unwrap().operations, 0);
}

const MOVED_TO: &str = "c0moved";

fn carry(
    host: &StorageHost,
    level: ConversationLevel,
    threads: &[String],
    moved_at: SystemTime,
) -> Result<Carried, WorkspaceError> {
    host.carry_pools(&PoolCarry {
        agent: AT.agent,
        level,
        transport_kind: AT.kind,
        transport: TRANSPORT,
        from: AT.channel,
        to: MOVED_TO,
        threads,
        moved_at,
    })
}

fn modified(pool: &Pool, path: &str) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(pool.stat(path).unwrap().unwrap().modified_ms)
}

#[test]
fn a_carry_copies_files_from_before_the_move_and_keeps_the_destinations_own() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let channel = At {
        level: ConversationLevel::Channel,
        ..AT
    };
    let source = session(&host, channel).pool();
    let destination = session(
        &host,
        At {
            channel: MOVED_TO,
            ..channel
        },
    )
    .pool();
    source.create_directory("notes").unwrap();
    put(&source, "notes/plan.md", b"moved plan").unwrap();
    put(&source, "clash.txt", b"source copy").unwrap();
    put(&destination, "clash.txt", b"destination's own").unwrap();
    let moved_at = modified(&source, "clash.txt") + Duration::from_millis(1);
    thread::sleep(Duration::from_millis(20));
    put(&source, "notes/after.md", b"written after the move").unwrap();

    let carried = carry(&host, ConversationLevel::Channel, &[], moved_at).unwrap();

    assert_eq!(
        carried,
        Carried {
            pools: 1,
            files: 1,
            newer: 1,
            present: 1,
        }
    );
    assert_eq!(
        read_all(&destination, "notes/plan.md").unwrap(),
        b"moved plan"
    );
    assert_eq!(
        read_all(&destination, "clash.txt").unwrap(),
        b"destination's own"
    );
    assert_eq!(
        destination.stat("notes/after.md").unwrap(),
        None,
        "a file modified after the move stays behind"
    );
    assert_eq!(
        destination
            .stat("notes/plan.md")
            .unwrap()
            .unwrap()
            .modified_ms,
        source.stat("notes/plan.md").unwrap().unwrap().modified_ms
    );
    assert_eq!(read_all(&source, "notes/plan.md").unwrap(), b"moved plan");
    assert_eq!(held(&destination), (10 + 17, 3));
}

#[test]
fn a_carry_over_the_destination_pool_quota_stops_at_the_limit_and_names_it() {
    let fixture = Fixture::new();
    let host = fixture.open(small(64 * MIB, 3 * MIB, 2 * MIB, 50));
    let channel = At {
        level: ConversationLevel::Channel,
        ..AT
    };
    let source = session(&host, channel).pool();
    let destination = session(
        &host,
        At {
            channel: MOVED_TO,
            ..channel
        },
    )
    .pool();
    put(&source, "big.bin", &text(2 * MIB as usize, 1)).unwrap();
    put(&destination, "own.bin", &text(2 * MIB as usize, 2)).unwrap();

    let error = carry(
        &host,
        ConversationLevel::Channel,
        &[],
        SystemTime::now() + Duration::from_secs(60),
    )
    .unwrap_err();

    assert!(
        error.to_string().contains(QuotaLimit::PoolBytes.label()),
        "{error}"
    );
    assert_eq!(refusal(error).limit, QuotaLimit::PoolBytes);
    assert_eq!(destination.stat("big.bin").unwrap(), None);
    assert_eq!(held(&destination), (2 * MIB, 1));
    assert_eq!(stage_files(&fixture), 0);
    assert_eq!(
        read_all(&destination, "own.bin").unwrap(),
        text(2 * MIB as usize, 2)
    );
}

#[test]
fn a_thread_level_carry_moves_only_the_named_threads_pools_whatever_their_isolation() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let (moved, stayed) = ("1765100000.000100", "1765100000.000200");
    let pool = |channel: &'static str, thread: &'static str, isolation: StorageIsolation| {
        session(
            &host,
            At {
                channel,
                thread: Some(thread),
                isolation,
                ..AT
            },
        )
        .pool()
    };
    put(
        &pool(AT.channel, moved, StorageIsolation::Shared),
        "shared.txt",
        b"s",
    )
    .unwrap();
    put(
        &pool(AT.channel, moved, StorageIsolation::Provider),
        "own.txt",
        b"p",
    )
    .unwrap();
    put(
        &pool(AT.channel, stayed, StorageIsolation::Shared),
        "left.txt",
        b"l",
    )
    .unwrap();

    let carried = carry(
        &host,
        ConversationLevel::Thread,
        &[moved.to_owned()],
        SystemTime::now() + Duration::from_secs(60),
    )
    .unwrap();

    assert_eq!((carried.pools, carried.files), (2, 2));
    assert_eq!(
        read_all(
            &pool(MOVED_TO, moved, StorageIsolation::Shared),
            "shared.txt"
        )
        .unwrap(),
        b"s"
    );
    assert_eq!(
        read_all(
            &pool(MOVED_TO, moved, StorageIsolation::Provider),
            "own.txt"
        )
        .unwrap(),
        b"p"
    );
    assert_eq!(
        pool(MOVED_TO, stayed, StorageIsolation::Shared)
            .stat("left.txt")
            .unwrap(),
        None
    );
    assert_eq!(
        carry(&host, ConversationLevel::Channel, &[], SystemTime::now()).unwrap(),
        Carried::default(),
        "a channel-level move never takes a thread pool"
    );
}

fn spool_source(bytes: &[u8]) -> std::fs::File {
    use std::io::Write as _;
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(bytes).unwrap();
    file
}

fn spool(host: &StorageHost, name: &str, bytes: &[u8]) -> Result<String, WorkspaceError> {
    let identity = dekopon_storage_host::PoolIdentity::new(
        AT.agent,
        AT.level,
        PoolIsolation::Shared,
        &dekopon_storage_host::AttestedConversation {
            transport_kind: AT.kind.to_owned(),
            transport: TRANSPORT.to_owned(),
            channel: AT.channel.to_owned(),
            thread: AT.thread.map(str::to_owned),
        },
    );
    host.spool_output(&identity, name, &spool_source(bytes), bytes.len() as u64)
}

#[test]
fn a_first_spool_refused_by_quota_leaves_no_pool_or_charge() {
    let mut no_disk = small(MIB, MIB, MIB, 100);
    no_disk.min_free_disk_bytes = u64::MAX;
    for (config, limit) in [
        (small(MIB, MIB, 64 * 1024, 100), QuotaLimit::FileBytes),
        (small(MIB, MIB, MIB, 1), QuotaLimit::PoolFiles),
        (no_disk, QuotaLimit::FreeDisk),
    ] {
        let fixture = Fixture::new();
        let host = fixture.open(config);
        let error = spool(&host, "result", &text(100 * 1024, 3)).unwrap_err();
        assert_eq!(refusal(error).limit, limit);
        assert_eq!(host.workspace_used_bytes(), 0);
        assert!(!fixture.root.join("workspace/pools").exists());
    }
}

#[test]
fn a_first_spool_opens_the_ordinary_pool_with_its_quota_and_idle_lifetime() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let bytes = text(100 * 1024, 3);
    let pools = fixture.root.join("workspace/pools");
    assert!(!pools.exists());
    let path = spool(&host, "0001-call_a.txt", &bytes).unwrap();

    assert_eq!(path, "spool/0001-call_a.txt");
    let pool = pool_of(&host);
    assert_eq!(read_all(&pool, &path).unwrap(), bytes);
    let listing = pool.list("spool", None, MAX_LIST_ENTRIES).unwrap();
    assert_eq!(listing.entries.len(), 1);
    assert_eq!(listing.entries[0].name, "0001-call_a.txt");
    assert_eq!(listing.entries[0].stat.kind, EntryKind::File);
    assert_eq!(listing.entries[0].stat.size, bytes.len() as u64);
    assert_eq!(held(&pool).0, bytes.len() as u64);
    assert_eq!(host.workspace_used_bytes(), bytes.len() as u64);
    drop(pool);
    let mut policies = RetentionPolicies::new();
    policies.workspace.insert(
        PoolIsolation::Shared,
        StorageRetention::IdleTtl(Duration::from_millis(1)),
    );
    thread::sleep(Duration::from_millis(20));
    assert_eq!(host.sweep(&policies).unwrap().deleted, 1);
    assert_eq!(host.workspace_used_bytes(), 0);
}

#[test]
fn a_full_pool_evicts_its_oldest_spool_and_never_an_agents_file() {
    let fixture = Fixture::new();
    let host = fixture.open(small(10 * MIB, 100 * 1024, 100 * 1024, 100));
    let pool = pool_of(&host);
    put(&pool, "notes.txt", &text(30 * 1024, 1)).unwrap();
    spool(&host, "0001-call_a.txt", &text(30 * 1024, 2)).unwrap();
    spool(&host, "0002-call_b.txt", &text(30 * 1024, 3)).unwrap();

    spool(&host, "0003-call_c.txt", &text(30 * 1024, 4)).unwrap();

    let names = pool
        .list("spool", None, MAX_LIST_ENTRIES)
        .unwrap()
        .entries
        .into_iter()
        .map(|entry| entry.name)
        .collect::<Vec<_>>();
    assert_eq!(names, ["0002-call_b.txt", "0003-call_c.txt"]);
    assert_eq!(read_all(&pool, "notes.txt").unwrap(), text(30 * 1024, 1));
}

#[test]
fn a_file_an_agent_wrote_over_a_spool_is_not_evicted() {
    let fixture = Fixture::new();
    let host = fixture.open(small(10 * MIB, 100 * 1024, 100 * 1024, 100));
    let pool = pool_of(&host);
    spool(&host, "0001-call_a.txt", &text(40 * 1024, 2)).unwrap();
    put(&pool, "spool/0001-call_a.txt", &text(40 * 1024, 7)).unwrap();

    let error = spool(&host, "0002-call_b.txt", &text(70 * 1024, 3)).unwrap_err();

    assert_eq!(refusal(error).limit, QuotaLimit::PoolBytes);
    assert_eq!(
        read_all(&pool, "spool/0001-call_a.txt").unwrap(),
        text(40 * 1024, 7)
    );
    assert_eq!(pool.stat("spool/0002-call_b.txt").unwrap(), None);
}

fn spool_names(pool: &Pool) -> Vec<String> {
    pool.list("spool", None, MAX_LIST_ENTRIES)
        .unwrap()
        .entries
        .into_iter()
        .map(|entry| entry.name)
        .collect()
}

#[test]
fn a_restarted_broker_still_evicts_its_oldest_spool_first() {
    let fixture = Fixture::new();
    let config = || small(10 * MIB, 40 * 1024, 40 * 1024, 100);
    let host = fixture.open(config());
    spool(&host, "0001-call_a.txt", &text(20 * 1024, 2)).unwrap();
    spool(&host, "0002-call_b.txt", &text(20 * 1024, 3)).unwrap();
    drop(host);

    let host = fixture.open(config());
    spool(&host, "0003-call_c.txt", &text(20 * 1024, 4)).unwrap();

    assert_eq!(
        spool_names(&pool_of(&host)),
        ["0002-call_b.txt", "0003-call_c.txt"]
    );
}

#[test]
fn eviction_order_holds_past_a_thousand_spools() {
    let fixture = Fixture::new();
    let host = fixture.open(small(10 * MIB, MIB, MIB, 1_026));
    for index in 1..=1_026 {
        spool(&host, &format!("{index:04}.txt"), b"x").unwrap();
    }

    let pool = pool_of(&host);
    assert_eq!(pool.stat("spool/0001.txt").unwrap(), None);
    assert!(pool.stat("spool/0002.txt").unwrap().is_some());
    assert!(pool.stat("spool/1026.txt").unwrap().is_some());
}

#[test]
fn a_source_shorter_than_its_claim_publishes_nothing() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let identity = pool_of(&host).identity().clone();

    let error = host
        .spool_output(&identity, "0001-call_a.txt", &spool_source(b"abc"), 20_000)
        .unwrap_err();

    assert_eq!(error.failure, Failure::Io);
    assert_eq!(pool_of(&host).stat("spool/0001-call_a.txt").unwrap(), None);
}

#[test]
fn removal_by_id_releases_only_the_recorded_file_and_its_usage() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    spool(&host, "first", b"first").unwrap();
    spool(&host, "second", b"second").unwrap();
    put(&pool, "spool/second", b"mine").unwrap();
    put(&pool, "spool/own", b"notes").unwrap();
    let before = SystemTime::now() + Duration::from_secs(1);
    let entries = host.list_spools(before, None).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].id, "first");
    assert_eq!(entries[0].bytes, 5);
    assert!(
        host.list_spools(entries[0].modified, None)
            .unwrap()
            .is_empty()
    );
    let used = host.workspace_used_bytes();
    for id in ["first", "second", "own", "unknown", "first"] {
        host.remove_spool(id).unwrap();
    }
    assert_eq!(host.workspace_used_bytes(), used - 5);
    assert_eq!(held(&pool).0, 9);
    assert_eq!(pool.stat("spool/first").unwrap(), None);
    assert_eq!(read_all(&pool, "spool/second").unwrap(), b"mine");
    assert_eq!(read_all(&pool, "spool/own").unwrap(), b"notes");
    assert!(host.list_spools(before, None).unwrap().is_empty());
}

#[test]
fn a_carried_spool_and_a_legacy_record_are_found_across_keep_pools_after_restart() {
    let fixture = Fixture::new();
    let before = SystemTime::now() + Duration::from_secs(60);
    let channel = At {
        level: ConversationLevel::Channel,
        ..AT
    };
    let destination = At {
        channel: MOVED_TO,
        ..channel
    };
    {
        let host = fixture.open(FsConfig::default());
        let source = session(&host, channel).pool();
        host.spool_output(source.identity(), "carried", &spool_source(b"one"), 3)
            .unwrap();
        carry(&host, channel.level, &[], before).unwrap();
        assert_eq!(
            read_all(&session(&host, destination).pool(), "spool/carried").unwrap(),
            b"one"
        );
        spool(&host, "legacy.txt", b"two").unwrap();
        let record = walk(&fixture.root)
            .into_iter()
            .find(|path| {
                path.ends_with("spools")
                    && std::fs::read_to_string(path)
                        .unwrap()
                        .contains("legacy.txt")
            })
            .unwrap();
        let line = std::fs::read_to_string(&record).unwrap();
        assert_eq!(line.split_whitespace().count(), 5);
        assert!(line.ends_with(" /spool/legacy.txt\n"));
    }
    let host = fixture.open(FsConfig::default());
    let listed = host.list_spools(before, None).unwrap();
    assert_eq!(
        listed.iter().map(|row| row.id.as_str()).collect::<Vec<_>>(),
        ["carried", "legacy.txt"]
    );
    assert_eq!(
        host.list_spools(before, Some("carried")).unwrap(),
        listed[1..]
    );
    host.remove_spool("carried").unwrap();
    for at in [channel, destination] {
        assert!(
            session(&host, at)
                .pool()
                .stat("spool/carried")
                .unwrap()
                .is_none()
        );
    }
    host.remove_spool("legacy.txt").unwrap();
    assert!(pool_of(&host).stat("spool/legacy.txt").unwrap().is_none());
    assert_eq!(host.workspace_used_bytes(), 0);
}
