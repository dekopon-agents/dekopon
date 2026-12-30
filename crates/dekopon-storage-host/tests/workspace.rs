#![cfg(unix)]
#![allow(clippy::unwrap_used)]
#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests own their threads and synchronization"
)]

use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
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
    Carried, EntryKind, Expect, Failure, FsConfig, MAX_LIST_ENTRIES, Op, OverrideMatch, Pool,
    PoolCarry, PoolIsolation, PoolLimits, PoolOverride, QueueError, QuotaLimit, QuotaRefusal,
    RetentionPolicies, RetiredWorkspace, StageFrom, StorageBounds, StorageConfigError,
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
        reclaim_budget_bytes: None,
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
        at.kind,
        TRANSPORT,
        at.channel,
        "unused",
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
fn a_clean_restart_restores_usage_without_walking_the_tree_and_keeps_the_path_index() {
    use std::{fs, os::unix::fs::PermissionsExt as _};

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
    let stage = stage_dir(&fixture);
    std::fs::write(stage.join("leftover"), b"stale").unwrap();
    std::fs::create_dir_all(stage.join("private/child")).unwrap();
    std::fs::write(stage.join("private/child/file"), b"stale").unwrap();
    drop(pool);
    host.save_workspace_counts().unwrap();

    let nested = stage.with_file_name("tree").join("src");
    fs::set_permissions(&nested, fs::Permissions::from_mode(0o000)).unwrap();
    let host = fixture.open(FsConfig::default());
    fs::set_permissions(&nested, fs::Permissions::from_mode(0o700)).unwrap();
    let pool = pool_of(&host);
    assert_eq!(std::fs::read_dir(stage).unwrap().count(), 0);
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
fn unusable_counts_force_a_full_recount_even_for_unchanged_pool_names() {
    use std::{fs, os::unix::fs::PermissionsExt as _};

    let fixture = Fixture::new();
    let open = || fixture.open(FsConfig::default());
    let mut host = open();
    put(&pool_of(&host), "f", b"a").unwrap();
    let tree = stage_dir(&fixture).with_file_name("tree");
    let other = tree.parent().unwrap().with_file_name("other");
    let counts = tree.with_file_name("stage").join("counts");
    let different = other.with_file_name("different");
    for i in 1..=6 {
        host.save_workspace_counts().unwrap();
        match i {
            1 => fs::write(&counts, br#"{"V1":["#).unwrap(),
            2 => {
                let saved = fs::read_to_string(&counts).unwrap();
                fs::write(&counts, saved.replace("V1", "V2")).unwrap();
            }
            3 => fs::set_permissions(&counts, fs::Permissions::from_mode(0o000)).unwrap(),
            4 => fs::create_dir(&other).unwrap(),
            5 => fs::rename(&other, &different).unwrap(),
            _ => fs::remove_dir_all(&different).unwrap(),
        }
        fs::write(tree.join("f"), vec![0; i + 1]).unwrap();
        let capture = CaptureLayer::new();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        host = open();
        let boot = capture.events_where(
            "dekopon_storage_host",
            &[("storage.fs.count_source", "counted")],
        );
        assert_eq!(boot.len(), 1);
        assert!(boot[0].field("storage.fs.recount_reason").is_some());
        assert_eq!(held(&pool_of(&host)), (i as u64 + 1, 1));
        assert_eq!(host.workspace_used_bytes(), i as u64 + 1);
    }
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
    const ROUNDS: usize = 40;
    thread::scope(|scope| {
        let readers = (0..3)
            .map(|_| {
                let (opened, ready) = sync_channel(1);
                let (renamed, resume) = sync_channel(1);
                let pool = &pool;
                let versions = &versions;
                scope.spawn(move || {
                    for round in 0..ROUNDS {
                        let file = pool.open("f").unwrap();
                        let mut bytes = file.read_at(0, (size / 2) as u32).unwrap();
                        assert_eq!(bytes.len(), size / 2);
                        opened.send(()).unwrap();
                        resume.recv().unwrap();
                        bytes.extend(file.read_at(bytes.len() as u64, size as u32).unwrap());
                        assert!(
                            bytes == versions[round % versions.len()],
                            "a read tore at round {round}"
                        );
                    }
                });
                (ready, renamed)
            })
            .collect::<Vec<_>>();
        for round in 1..=ROUNDS {
            let next = &versions[round % versions.len()];
            put(&pool, "next", next).unwrap();
            for (ready, _) in &readers {
                ready.recv().unwrap();
            }
            pool.rename("next", "f").unwrap();
            for (_, renamed) in &readers {
                renamed.send(()).unwrap();
            }
        }
    });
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
    session.commit(staged, Expect::Any).unwrap();
    offset
}

#[test]
fn a_reader_and_a_writer_on_one_pool_never_wait_in_either_start_order() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let source = text(4 * MIB as usize, 3);
    put(&pool_of(&host), "a", &source).unwrap();
    for (writer_first, dst) in [(false, "b"), (true, "b2"), (false, "a"), (true, "a")] {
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
        writer.finish(true).unwrap();
        assert_eq!(read_all(&cat_pool, dst).unwrap(), source);
    }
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
    failed.commit(staged, Expect::Any).unwrap();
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
    succeeded.commit(staged, Expect::Any).unwrap();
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

fn stage_dir(fixture: &Fixture) -> PathBuf {
    walk(&fixture.root.join("workspace/pools"))
        .into_iter()
        .find(|path| path.ends_with("last-used"))
        .unwrap()
        .with_file_name("stage")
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
    session.commit(staged, Expect::Any).unwrap();
}

fn replacements(capture: &CaptureLayer) -> Vec<Record> {
    capture.events_where(
        "dekopon_storage_host",
        &[("message", "storage.fs.commit.replaced.newer")],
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
    let files: [(&str, &[u8]); 5] = [
        ("unchanged", b"updated"),
        ("missing", b"created"),
        ("own", b"committed"),
        ("twice", b"second"),
        ("changed", b"last"),
    ];
    invocation
        .queue(&files.map(|(path, bytes)| write(path, bytes)))
        .unwrap();
    assert!(replacements(&capture).is_empty());
    invocation.finish(true).unwrap();
    for (path, bytes) in files {
        assert_eq!(read_all(&pool, path).unwrap(), bytes);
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
    assert_refused(invocation, "/d/f", Failure::NotFound);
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
fn a_directory_refuses_copying_at_stage_and_an_empty_write_at_publish() {
    let fixture = Fixture::new();
    let host = fixture.open(small(64 * MIB, 4 * MIB, 4 * MIB, 50));
    let pool = pool_of(&host);
    pool.create_directory("d").unwrap();
    let error = pool.stage("d", StageFrom::Current).unwrap_err();
    assert_eq!(error.failure, Failure::IsADirectory);
    let empty = pool.stage("d", StageFrom::Empty).unwrap();
    assert_eq!(empty.publish().unwrap_err().failure, Failure::IsADirectory);
    assert_eq!(held(&pool), (0, 1));
    assert_eq!(stage_files(&fixture), 0);
}

fn entry_error(error: QueueError) -> WorkspaceError {
    match error {
        QueueError::Entry(error) => error,
        QueueError::Limit { source: error, .. } => panic!("expected an entry error, got {error:?}"),
    }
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

fn assert_refused(call: WorkspaceSession, path: &str, failure: Failure) {
    let Err(StorageHostError::QueueRefused(err)) = call.finish(true) else {
        panic!("expected a refused queue at {path}");
    };
    assert_eq!(err, WorkspaceError::at(path, failure));
}

fn write<'a>(path: &'a str, bytes: &'a [u8]) -> Op<'a> {
    Op::Write {
        path,
        bytes,
        expect: Expect::Any,
    }
}

fn remove(path: &str) -> Op<'_> {
    Op::Remove {
        path,
        unchanged: None,
    }
}

#[test]
fn a_private_directory_routes_every_call_and_lands_whole() {
    for existing in [false, true] {
        let fixture = Fixture::new();
        let host = fixture.open(FsConfig::default());
        let mut call = session(&host, AT);
        let mut other = session(&host, AT);
        if existing {
            other.create_directory("app").unwrap();
        }
        call.queue(&[
            Op::CreateDirectory("app"),
            Op::CreateDirectory("app/src"),
            write("app/src/x", b"one"),
        ])
        .unwrap();
        assert_eq!(
            call.list("/", None, 10).unwrap().entries.len(),
            usize::from(existing)
        );
        assert_eq!(call.list("app/src", None, 10).unwrap().entries[0].name, "x");
        assert_eq!(
            call.open("app/src/x").unwrap().read_at(0, 3).unwrap(),
            b"one"
        );
        assert_eq!(call.stat("app/src/x").unwrap().unwrap().size, 3);
        let mut file = call.stage("app/src/x", StageFrom::Current).unwrap();
        file.write_at(3, b"two").unwrap();
        call.publish(file).unwrap();
        call.create_directory("app/out").unwrap();
        call.rename("app/src/x", "app/out/y").unwrap();
        call.remove("app/src").unwrap();
        assert_eq!(
            call.open("app/out/y").unwrap().read_at(0, 7).unwrap(),
            b"onetwo"
        );
        assert_eq!(other.stat("app/out").unwrap(), None);
        assert_eq!(other.stat("app").unwrap().is_some(), existing);
        call.finish(true).unwrap();
        assert_eq!(
            other.open("app/out/y").unwrap().read_at(0, 7).unwrap(),
            b"onetwo"
        );
        assert_eq!(held(&other.pool()), (6, 3));
    }
}

#[test]
fn failed_dropped_and_conflicting_private_trees_return_their_quota() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut other = session(&host, AT);
    let pool = other.pool();
    let build = || {
        let mut call = session(&host, AT);
        call.queue(&[Op::CreateDirectory("app"), write("app/ours", b"ours")])
            .unwrap();
        call
    };
    drop(build());
    assert_eq!(held(&pool), (0, 0));
    build().finish(false).unwrap();
    assert_eq!(other.stat("app").unwrap(), None);
    assert_eq!(held(&pool), (0, 0));
    other.create_directory("app").unwrap();
    let call = build();
    let mut theirs = other.stage("app/theirs", StageFrom::Empty).unwrap();
    theirs.write_at(0, b"mine").unwrap();
    other.publish(theirs).unwrap();
    assert_eq!(call.stat("app/theirs").unwrap(), None);
    assert_eq!(held(&pool), (8, 4));
    assert_refused(call, "/app", Failure::NotEmpty);
    assert_eq!(other.stat("app/ours").unwrap(), None);
    assert_eq!(held(&pool), (4, 2));
    assert_eq!(read_all(&pool, "app/theirs").unwrap(), b"mine");
    assert_eq!(std::fs::read_dir(stage_dir(&fixture)).unwrap().count(), 0);
}

#[test]
fn a_private_condition_fails_before_a_later_invalid_path() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    call.queue(&[Op::CreateDirectory("p"), write("p/x", b"old")])
        .unwrap();
    let error = call
        .queue(&[
            Op::Write {
                path: "p/x",
                bytes: b"new",
                expect: Expect::Absent,
            },
            remove("p"),
        ])
        .unwrap_err();
    assert_eq!(
        entry_error(error),
        WorkspaceError::at("/p/x", Failure::AlreadyExists)
    );
    call.finish(true).unwrap();
    assert_eq!(read_all(&pool_of(&host), "p/x").unwrap(), b"old");
}

#[test]
fn private_edges_reject_renames_removal_and_enclosing_claims() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    call.create_directory("outer").unwrap();
    call.queue(&[
        Op::CreateDirectory("outer/p"),
        Op::CreateDirectory("q"),
        write("q/x", b"x"),
    ])
    .unwrap();
    for (from, to) in [
        ("q/x", "outer/p/x"),
        ("q/x", "x"),
        ("x", "q/x"),
        ("outer/p", "p"),
        ("x", "outer/p"),
    ] {
        assert_eq!(
            call.rename(from, to).unwrap_err().failure,
            Failure::InvalidPath
        );
    }
    assert_eq!(
        call.remove("outer/p").unwrap_err().failure,
        Failure::InvalidPath
    );
    assert_eq!(
        call.create_directory("q").unwrap_err().failure,
        Failure::AlreadyExists
    );
    let file = call.open("q/x").unwrap();
    for (op, reason) in [
        (
            Op::Write {
                path: "q",
                bytes: b"x",
                expect: Expect::Unchanged(&file),
            },
            Failure::Changed,
        ),
        (
            Op::Write {
                path: "q",
                bytes: b"x",
                expect: Expect::Absent,
            },
            Failure::AlreadyExists,
        ),
        (Op::CreateDirectory("/outer/p/"), Failure::AlreadyExists),
        (Op::CreateDirectory("outer"), Failure::InvalidPath),
        (remove("outer/p"), Failure::InvalidPath),
        (Op::PruneDirectory("q"), Failure::InvalidPath),
        (write("q", b"x"), Failure::IsADirectory),
        (write("q/../x", b"x"), Failure::InvalidPath),
        (
            write(&format!("q/{}", "A".repeat(86)), b"x"),
            Failure::NameTooLong,
        ),
    ] {
        assert_eq!(entry_error(call.queue(&[op]).unwrap_err()).failure, reason);
    }
    call.finish(true).unwrap();
    assert_eq!(read_all(&pool_of(&host), "q/x").unwrap(), b"x");
}

#[test]
fn root_ops_and_read_only_changes_are_refused() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    for op in [
        Op::CreateDirectory("/"),
        write("", b""),
        remove("/"),
        Op::PruneDirectory("/"),
    ] {
        assert_eq!(
            entry_error(call.queue(&[op]).unwrap_err()).failure,
            Failure::InvalidPath
        );
    }
    assert_eq!(
        call.create_directory("/").unwrap_err().failure,
        Failure::InvalidPath
    );
    assert_eq!(call.remove("/").unwrap_err().failure, Failure::InvalidPath);
    assert_eq!(
        call.rename("/", "f").unwrap_err().failure,
        Failure::InvalidPath
    );
    assert_eq!(
        call.stage("", StageFrom::Empty).unwrap_err().failure,
        Failure::InvalidPath
    );
    let mut reader = session(
        &host,
        At {
            access: StorageAccess::ReadOnly,
            ..AT
        },
    );
    assert_eq!(
        entry_error(reader.queue(&[remove("f")]).unwrap_err()).failure,
        Failure::PermissionDenied
    );
    assert_eq!(
        reader.create_directory("f").unwrap_err().failure,
        Failure::PermissionDenied
    );
}

#[test]
fn a_refused_mixed_call_leaves_earlier_ops_private_bytes_and_budget_intact() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    let pool = call.pool();
    call.queue(&[
        write("a", b"a"),
        Op::CreateDirectory("p"),
        write("p/x", b"old"),
    ])
    .unwrap();
    let before = held(&pool);
    let refused = call
        .queue(&[
            remove("a"),
            write("b", b"b"),
            Op::CreateDirectory("q"),
            write("q/y", b"new"),
            write("p/x", b"new"),
            Op::Write {
                path: "p/x",
                bytes: b"another",
                expect: Expect::Absent,
            },
            remove("p/x"),
        ])
        .unwrap_err();
    assert_eq!(
        entry_error(refused),
        WorkspaceError::at("/p/x", Failure::AlreadyExists)
    );
    assert_eq!(held(&pool), before);
    assert_eq!(call.open("p/x").unwrap().read_at(0, 4).unwrap(), b"old");
    assert_eq!(call.stat("q").unwrap(), None);
    assert_eq!(call.finish(true).unwrap().write_bytes, 9);
    assert_eq!(read_all(&pool, "a").unwrap(), b"a");
    assert_eq!(pool.stat("b").unwrap(), None);
}

#[test]
fn visible_conditions_run_in_call_order_and_immediate_changes_stay_visible() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    let pool = call.pool();
    put(&pool, "x", b"old").unwrap();
    let held_file = call.open("x").unwrap();
    call.queue(&[Op::Remove {
        path: "x",
        unchanged: Some(&held_file),
    }])
    .unwrap();
    drop(held_file);
    let mut staged = call.stage("x", StageFrom::Empty).unwrap();
    staged.write_at(0, b"next").unwrap();
    call.commit(staged, Expect::Absent).unwrap();
    call.queue(&[
        write("x", b"last"),
        remove("missing"),
        Op::PruneDirectory("x"),
    ])
    .unwrap();
    assert_eq!(call.open("x").unwrap().read_at(0, 6).unwrap(), b"old");
    call.create_directory("visible").unwrap();
    assert!(pool.stat("visible").unwrap().is_some());
    call.finish(true).unwrap();
    assert_eq!(read_all(&pool, "x").unwrap(), b"last");
    assert_eq!(held(&pool), (4, 2));
}

#[test]
fn a_staged_destination_resolves_at_commit_or_publish_and_a_refusal_preserves_the_handle() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    call.create_directory("p").unwrap();
    let mut first = call.stage("p/x", StageFrom::Empty).unwrap();
    first.write_at(0, b"first").unwrap();
    let second = call.stage("p/y", StageFrom::Empty).unwrap();
    call.queue(&[Op::CreateDirectory("p"), write("p/x", b"old")])
        .unwrap();
    let refusal = call.commit(first, Expect::Absent).unwrap_err();
    assert_eq!(entry_error(refusal.error).failure, Failure::AlreadyExists);
    let mut file = refusal.file;
    file.write_at(5, b"!").unwrap();
    let old = call.open("p/x").unwrap();
    call.commit(file, Expect::Unchanged(&old)).unwrap();
    call.publish(second).unwrap();
    assert_eq!(call.open("p/x").unwrap().read_at(0, 8).unwrap(), b"first!");
    assert!(call.stat("p/y").unwrap().is_some());
    assert_eq!(call.pool().stat("p/y").unwrap(), None);
    call.finish(true).unwrap();
}

#[test]
fn restoring_the_first_file_refuses_a_condition_on_the_file_read_in_between() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    let pool = pool_of(&host);
    put(&pool, "x", b"first").unwrap();
    pool.rename("x", "aside").unwrap();
    put(&pool, "x", b"other").unwrap();
    let file = call.open("x").unwrap();
    assert_eq!(file.read_at(0, 5).unwrap(), b"other");
    pool.rename("aside", "x").unwrap();
    call.queue(&[
        write("a", b"before"),
        Op::Write {
            path: "x",
            bytes: b"later",
            expect: Expect::Unchanged(&file),
        },
        remove("x"),
    ])
    .unwrap();
    drop(file);
    let capture = CaptureLayer::new();
    let _subscriber =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    assert_refused(call, "/x", Failure::Changed);
    assert_eq!(read_all(&pool, "x").unwrap(), b"first");
    assert_eq!(pool.stat("a").unwrap(), None);
    let warnings = capture.events_where(
        "dekopon_storage_host",
        &[("message", "storage.fs.publish.failed")],
    );
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0].field("storage.fs.path"), Some("/x"));
    assert_eq!(
        warnings[0].field("invocation.id"),
        Some("workspace-invocation")
    );
    assert!(replacements(&capture).is_empty());
}

#[test]
fn the_first_refusal_leaves_every_visible_path_untouched() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    pool.create_directory("d").unwrap();
    put(&pool, "d/f", b"f").unwrap();
    put(&pool, "f", b"f").unwrap();
    let opened = pool.open("f").unwrap();
    for (op, path, reason) in [
        (write("d", b""), "/d", Failure::IsADirectory),
        (remove("d"), "/d", Failure::NotEmpty),
        (Op::CreateDirectory("f"), "/f", Failure::AlreadyExists),
        (write("missing/x", b""), "/missing/x", Failure::NotFound),
        (write("f/x", b""), "/f/x", Failure::NotADirectory),
        (
            Op::Write {
                path: "f",
                bytes: b"x",
                expect: Expect::Absent,
            },
            "/f",
            Failure::AlreadyExists,
        ),
        (
            Op::Remove {
                path: "absent",
                unchanged: Some(&opened),
            },
            "/absent",
            Failure::Changed,
        ),
        (
            Op::Remove {
                path: "d/f",
                unchanged: Some(&opened),
            },
            "/d/f",
            Failure::Changed,
        ),
    ] {
        let mut call = session(&host, AT);
        call.queue(&[write("first", b"1"), op, write("bad/last", b"2")])
            .unwrap();
        assert_refused(call, path, reason);
        assert_eq!(pool.stat("first").unwrap(), None);
        assert_eq!(held(&pool), (2, 3));
    }
    let mut call = session(&host, AT);
    call.queue(&[
        write("f", b"f"),
        Op::Remove {
            path: "f",
            unchanged: Some(&opened),
        },
    ])
    .unwrap();
    assert_refused(call, "/f", Failure::Changed);
}

#[test]
fn pruning_sees_only_empty_directories_after_prior_changes() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    for dir in ["empty", "kept", "removed"] {
        pool.create_directory(dir).unwrap();
    }
    put(&pool, "removed/f", b"f").unwrap();
    let mut call = session(&host, AT);
    call.queue(&[
        Op::PruneDirectory("empty"),
        write("kept/f", b"f"),
        Op::PruneDirectory("kept"),
        Op::PruneDirectory("removed"),
        remove("removed/f"),
        Op::PruneDirectory("removed"),
        Op::PruneDirectory("missing"),
    ])
    .unwrap();
    call.finish(true).unwrap();
    assert_eq!(pool.stat("empty").unwrap(), None);
    assert_eq!(pool.stat("removed").unwrap(), None);
    assert_eq!(read_all(&pool, "kept/f").unwrap(), b"f");
    assert_eq!(held(&pool), (1, 2));
}

#[test]
fn all_step_kinds_land_or_reverse_together_after_a_disk_error() {
    for fail in [false, true] {
        let fixture = Fixture::new();
        let host = fixture.open(FsConfig::default());
        let pool = pool_of(&host);
        for path in ["b", "c", "e"] {
            put(&pool, path, b"old").unwrap();
        }
        for path in ["d", "f"] {
            pool.create_directory(path).unwrap();
            put(&pool, &format!("{path}/x"), b"child").unwrap();
        }
        let before = held(&pool);
        let mut call = session(&host, AT);
        let mut staged = call.stage("d", StageFrom::Empty).unwrap();
        staged.write_at(0, b"new").unwrap();
        call.queue(&[
            write("a", b"new"),
            write("b", b"new"),
            remove("c"),
            remove("d/x"),
            remove("d"),
            remove("e"),
            Op::CreateDirectory("e"),
            write("e/y", b"new"),
            remove("f/x"),
            remove("f"),
        ])
        .unwrap();
        call.commit(staged, Expect::Absent).unwrap();
        if fail {
            call.queue(&[write("z", b"disk error")]).unwrap();
            let last = walk(&stage_dir(&fixture))
                .into_iter()
                .find(|file| std::fs::read(file).unwrap() == b"disk error")
                .unwrap();
            std::fs::remove_file(last).unwrap();
            assert_refused(call, "/z", Failure::Io);
            assert_eq!(pool.stat("a").unwrap(), None);
            for path in ["b", "c", "e"] {
                assert_eq!(read_all(&pool, path).unwrap(), b"old");
            }
            for path in ["d/x", "f/x"] {
                assert_eq!(read_all(&pool, path).unwrap(), b"child");
            }
            assert_eq!(held(&pool), before);
        } else {
            call.finish(true).unwrap();
            for path in ["a", "b", "d", "e/y"] {
                assert_eq!(read_all(&pool, path).unwrap(), b"new");
            }
            for path in ["c", "f"] {
                assert_eq!(pool.stat(path).unwrap(), None);
            }
            assert_eq!(held(&pool), (12, 5));
        }
        assert_eq!(std::fs::read_dir(stage_dir(&fixture)).unwrap().count(), 0);
    }
}

#[test]
fn the_root_cannot_reopen_while_any_one_holder_survives() {
    let fixture = Fixture::new();
    for kind in 0..4 {
        let host = fixture.open(FsConfig::default());
        let held_host = (kind == 3).then(|| host.clone());
        let call = session(&host, AT);
        put(&call.pool(), "x", b"x").unwrap();
        let held_session = (kind == 0).then(|| session(&host, AT));
        let staged = (kind == 1).then(|| call.stage("y", StageFrom::Empty).unwrap());
        let opened = (kind == 2).then(|| call.open("x").unwrap());
        drop(call);
        if kind == 2 {
            drop(host);
        } else {
            assert_eq!(
                host.save_workspace_counts().unwrap_err().kind(),
                std::io::ErrorKind::ResourceBusy
            );
            assert!(!stage_dir(&fixture).join("counts").exists());
        }
        assert!(matches!(
            StorageHost::open(&fixture.root, limits(FsConfig::default())),
            Err(StorageHostError::SecondWriter)
        ));
        drop((held_host, held_session, staged, opened));
    }
    drop(fixture.open(FsConfig::default()));
}

#[test]
fn direct_publish_uses_the_owners_current_private_mapping() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    let mut other = session(&host, AT);
    other.create_directory("p").unwrap();
    put(&other.pool(), "p/x", b"other").unwrap();
    let before = call.stage("p/x", StageFrom::Empty).unwrap();
    call.queue(&[Op::CreateDirectory("p")]).unwrap();
    before.publish().unwrap();
    assert_eq!(call.stat("p/x").unwrap().unwrap().size, 0);
    let mut after = call.stage("p/x", StageFrom::Empty).unwrap();
    after.write_at(0, b"private").unwrap();
    after.publish().unwrap();
    assert_eq!(call.open("p/x").unwrap().read_at(0, 8).unwrap(), b"private");
    let late = call.stage("p/x", StageFrom::Empty).unwrap();
    call.finish(false).unwrap();
    assert_eq!(late.publish().unwrap_err().failure, Failure::Closed);
    assert_eq!(read_all(&other.pool(), "p/x").unwrap(), b"other");
    assert_eq!(held(&other.pool()), (5, 2));
}

#[test]
fn a_directory_needs_its_parent_at_admission_and_publication() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    let pool = call.pool();
    let directory = || Op::CreateDirectory("d/p");
    assert_eq!(
        entry_error(call.queue(&[directory()]).unwrap_err()).failure,
        Failure::NotFound
    );
    put(&pool, "d", b"file").unwrap();
    assert_eq!(
        entry_error(call.queue(&[directory()]).unwrap_err()).failure,
        Failure::NotADirectory
    );
    pool.remove("d").unwrap();
    pool.create_directory("d").unwrap();
    call.queue(&[directory()]).unwrap();
    pool.remove("d").unwrap();
    assert_refused(call, "/d/p", Failure::NotFound);
    assert_eq!(held(&pool), (0, 0));
}

#[test]
fn moving_a_maximum_length_tree_aside_returns_its_full_quota() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    let pool = call.pool();
    let stage = stage_dir(&fixture);
    let limit = if cfg!(target_vendor = "apple") {
        1024
    } else {
        4096
    };
    let room = limit - 1 - stage.with_file_name("tree").as_os_str().len() - 1;
    let mut path = String::from("d");
    let mut paths = vec![path.clone()];
    pool.create_directory(&path).unwrap();
    while room - path.len() > 256 {
        path.push('/');
        path.push_str(&"a".repeat(200));
        pool.create_directory(&path).unwrap();
        paths.push(path.clone());
    }
    path.push('/');
    path.push_str(&"b".repeat(room - path.len()));
    put(&pool, &path, b"child").unwrap();
    paths.push(path);
    call.queue(
        &paths
            .iter()
            .rev()
            .map(|path| remove(path))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    call.finish(true).unwrap();
    assert_eq!(held(&pool), (0, 0));
    assert_eq!(std::fs::read_dir(stage).unwrap().count(), 0);
}

#[test]
fn every_queued_path_spends_the_write_allowance_even_without_a_payload() {
    let fixture = Fixture::new();
    let host = StorageHost::open_with_bounds(
        &fixture.root,
        StorageLimits::default(),
        StorageBounds {
            write_bytes_per_call: 8,
            ..StorageBounds::default()
        },
    )
    .unwrap();
    let mut call = session(&host, AT);
    assert_eq!(call.pool().usage().max_call_bytes, 8);
    assert!(matches!(
        call.queue(&[write("a", b"1234"), remove("long"), remove("b")]),
        Err(QueueError::Limit {path, source:StorageHostError::QuotaExceeded}) if path == "long"
    ));
    assert_eq!(held(&call.pool()), (0, 0));
    call.queue(&[
        remove("abc"),
        Op::PruneDirectory("def"),
        Op::CreateDirectory("g"),
    ])
    .unwrap();
    let file = call.stage("hi", StageFrom::Empty).unwrap();
    call.commit(file, Expect::Any).unwrap();
    call.queue(&[remove("h")]).unwrap();
    assert_eq!(call.finish(true).unwrap().write_bytes, 10);
}

#[test]
fn private_entries_fit_their_landing_paths_and_rename_checks_every_descendant() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut call = session(&host, AT);
    let observer = session(&host, AT);
    call.queue(&[Op::CreateDirectory("p"), Op::CreateDirectory("p/d")])
        .unwrap();
    let tree = stage_dir(&fixture).with_file_name("tree");
    let mut path = "p/d".to_owned();
    let mut remaining = libc::PATH_MAX as usize - 1 - tree.join(&path).as_os_str().len();
    while remaining > 256 {
        path.push('/');
        path.push_str(&"x".repeat(199));
        remaining -= 200;
        call.create_directory(&path).unwrap();
    }
    path.push('/');
    path.push_str(&"y".repeat(remaining - 1));
    call.queue(&[write(&path, b"old")]).unwrap();
    let mut staged = call.stage(&path, StageFrom::Current).unwrap();
    staged.write_at(0, b"new").unwrap();
    staged.publish().unwrap();
    assert_eq!(
        call.rename("p/d", "p/A").unwrap_err().failure,
        Failure::NameTooLong
    );
    assert_eq!(call.stat("p/A").unwrap(), None);
    assert_eq!(call.open(&path).unwrap().read_at(0, 8).unwrap(), b"new");
    assert_eq!(observer.stat("p").unwrap(), None);
    call.finish(true).unwrap();
    assert_eq!(observer.open(&path).unwrap().read_at(0, 8).unwrap(), b"new");
}

#[test]
fn replacing_an_opened_file_with_equal_bytes_refuses_both_conditional_changes() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let mut writer = session(&host, AT);
    let mut remover = session(&host, AT);
    let other = pool_of(&host);
    put(&other, "x", b"same").unwrap();
    let opened = writer.open("x").unwrap();
    writer
        .queue(&[Op::Write {
            path: "x",
            bytes: b"mine",
            expect: Expect::Unchanged(&opened),
        }])
        .unwrap();
    remover
        .queue(&[Op::Remove {
            path: "x",
            unchanged: Some(&remover.open("x").unwrap()),
        }])
        .unwrap();
    drop(opened);
    put(&other, "x", b"same").unwrap();
    assert_refused(writer, "/x", Failure::Changed);
    assert_refused(remover, "/x", Failure::Changed);
    assert_eq!(read_all(&other, "x").unwrap(), b"same");
}

#[test]
fn each_predecessor_has_only_one_successful_conditional_successor() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let pool = pool_of(&host);
    put(&pool, "counter", &[0]).unwrap();
    for n in 0..16 {
        let mut writers = Vec::new();
        for _ in 0..8 {
            let mut call = session(&host, AT);
            let file = call.open("counter").unwrap();
            assert_eq!(file.read_at(0, 1).unwrap(), [n]);
            call.queue(&[Op::Write {
                path: "counter",
                bytes: &[n + 1],
                expect: Expect::Unchanged(&file),
            }])
            .unwrap();
            writers.push(call);
        }
        let mut winners = 0;
        thread::scope(|scope| {
            let workers = writers
                .into_iter()
                .map(|call| scope.spawn(move || call.finish(true)))
                .collect::<Vec<_>>();
            for worker in workers {
                match worker.join().unwrap() {
                    Ok(_) => winners += 1,
                    Err(StorageHostError::QueueRefused(error)) => {
                        assert_eq!(error, WorkspaceError::at("/counter", Failure::Changed))
                    }
                    Err(error) => panic!("unexpected failure {error}"),
                }
            }
        });
        assert_eq!(winners, 1);
    }
    assert_eq!(read_all(&pool, "counter").unwrap(), [16]);
    assert_eq!(held(&pool), (1, 1));
}

fn budget(bytes: u64) -> FsConfig {
    FsConfig {
        reclaim_budget_bytes: Some(bytes),
        ..small(64, 64, 64, 100)
    }
}

fn channel(host: &StorageHost, channel: &str) -> Arc<Pool> {
    session(host, At { channel, ..AT }).pool()
}

#[test]
fn reclaiming_starts_at_25_gib_unless_a_size_or_zero_is_configured() {
    const GIB: u64 = 1024 * MIB;
    for (config, idle, kept) in [
        (r#"{"minFreeDiskBytes":0}"#, 25 * GIB, false),
        (r#"{"minFreeDiskBytes":0}"#, 25 * GIB - 1, true),
        (
            r#"{"minFreeDiskBytes":0,"reclaimBudgetBytes":26843545601}"#,
            25 * GIB,
            true,
        ),
        (r#"{"minFreeDiskBytes":0,"reclaimBudgetBytes":4}"#, 4, false),
        (
            r#"{"minFreeDiskBytes":0,"reclaimBudgetBytes":0}"#,
            25 * GIB,
            true,
        ),
        (
            r#"{"minFreeDiskBytes":0,"maxTotalBytes":4,"perPool":{"maxBytes":4,"maxFileBytes":4}}"#,
            4,
            false,
        ),
    ] {
        let fixture = Fixture::new();
        let config: FsConfig = serde_json::from_str(config).unwrap();
        let host = fixture.open(config.clone());
        put(&channel(&host, "old"), "f", b"data").unwrap();
        drop(host);
        let file = walk(&fixture.root.join("workspace/pools"))
            .into_iter()
            .find(|path| path.ends_with("tree/f"))
            .unwrap();
        std::fs::File::options()
            .write(true)
            .open(file)
            .unwrap()
            .set_len(idle)
            .unwrap();
        let config = serde_json::from_value(serde_json::to_value(config).unwrap()).unwrap();
        let host = fixture.open(config);
        put(&pool_of(&host), "new", b"x").unwrap();
        assert_eq!(
            channel(&host, "old").stat("f").unwrap().is_some(),
            kept,
            "{idle}"
        );
    }
}

#[test]
fn a_budget_of_zero_refuses_at_the_total_and_a_budget_above_it_is_refused() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig {
        reclaim_budget_bytes: Some(0),
        ..small(4, 4, 4, 100)
    });
    put(&channel(&host, "old"), "f", b"data").unwrap();
    assert_eq!(
        refusal(put(&pool_of(&host), "new", b"x").unwrap_err()).limit,
        QuotaLimit::TotalBytes
    );
    assert_eq!(read_all(&channel(&host, "old"), "f").unwrap(), b"data");
    assert!(!fixture.root.join("workspace/retired").exists());
    assert!(matches!(
        budget(65).validate(),
        Err(StorageConfigError::Relationship { .. })
    ));
}

fn retired(host: &StorageHost, name: &str) -> Vec<RetiredWorkspace> {
    host.retired_workspaces(&[channel(host, name).identity().clone()].into())
}

#[test]
fn the_newest_retirement_of_a_workspace_is_kept_across_restarts_and_names_no_other() {
    let fixture = Fixture::new();
    let mut host = fixture.open(budget(3));
    let mut last: Option<RetiredWorkspace> = None;
    for _ in 0..2 {
        put(&channel(&host, "old"), "f", b"abc").unwrap();
        let before = SystemTime::now();
        put(&channel(&host, "other"), "f", b"xyz").unwrap();
        let after = SystemTime::now();
        let [told] = retired(&host, "old").try_into().unwrap();
        assert!((before..=after).contains(&told.at));
        assert!(told.empty);
        assert_eq!(told.isolation, PoolIsolation::Shared);
        assert!(last.is_none_or(|last| last.generation != told.generation));
        std::fs::write(fixture.root.join("workspace/retired/stray"), []).unwrap();
        drop(host);
        host = fixture.open(budget(3));
        assert_eq!(retired(&host, "old"), std::slice::from_ref(&told));
        assert_eq!(retired(&host, "never"), []);
        last = Some(told);
    }
    put(&channel(&host, "old"), "f", b"new").unwrap();
    let last = last.unwrap();
    assert_eq!(
        retired(&host, "old"),
        [RetiredWorkspace {
            empty: false,
            ..last
        }]
    );
}

#[test]
fn a_rollback_that_frees_space_spares_the_idle_workspace_on_upgrade() {
    let fixture = Fixture::new();
    let host = fixture.open(budget(10));
    put(&channel(&host, "idle"), "keep", b"123456789").unwrap();
    put(&channel(&host, "active"), "remove", b"x").unwrap();
    host.save_workspace_counts().unwrap();

    // Older brokers empty every stage at boot and unlink published files without saving counts.
    let files = walk(&fixture.root.join("workspace/pools"));
    for path in &files {
        if path.parent().unwrap().ends_with("stage") {
            std::fs::remove_file(path).unwrap();
        }
    }
    std::fs::remove_file(files.iter().find(|p| p.ends_with("tree/remove")).unwrap()).unwrap();

    let host = fixture.open(budget(10));
    put(&channel(&host, "active"), "new", b"y").unwrap();
    assert_eq!(
        read_all(&channel(&host, "idle"), "keep").unwrap(),
        b"123456789"
    );
    assert_eq!(host.workspace_used_bytes(), 10);
}

#[test]
fn budget_uses_persistent_lru_order_and_skips_a_live_workspace() {
    for restart in [false, true] {
        for reuse in [false, true] {
            let fixture = Fixture::new();
            let mut host = fixture.open(budget(4));
            for (age, name) in ["held", "old", "middle", "recent"].into_iter().enumerate() {
                put(&channel(&host, name), "f", b"x").unwrap();
                let marker = walk(&fixture.root.join("workspace/pools"))
                    .into_iter()
                    .find(|path| {
                        path.ends_with("last-used")
                            && path.components().any(|part| part.as_os_str() == name)
                    })
                    .unwrap();
                std::fs::File::open(marker)
                    .unwrap()
                    .set_modified(UNIX_EPOCH + Duration::from_secs(age as u64 + 1))
                    .unwrap();
            }
            if reuse {
                assert_eq!(read_all(&channel(&host, "old"), "f").unwrap(), b"x");
            }
            if restart {
                drop(host);
                host = fixture.open(budget(4));
            }
            let held = channel(&host, "held");
            let writer = pool_of(&host);
            assert_eq!(writer.usage().broker_headroom_bytes, 0);
            put(&writer, "one", b"!").unwrap();
            let (first, second, last) = if reuse {
                ("middle", "recent", "old")
            } else {
                ("old", "middle", "recent")
            };
            assert!(channel(&host, first).stat("f").unwrap().is_none());
            assert_eq!(host.workspace_used_bytes(), 4);
            put(&writer, "two", b"!!").unwrap();
            for name in [second, last] {
                assert!(channel(&host, name).stat("f").unwrap().is_none());
            }
            assert_eq!(read_all(&held, "f").unwrap(), b"x");
            assert_eq!(host.workspace_used_bytes(), 4);
            assert_eq!(walk(&fixture.root.join("workspace/retired")).len(), 3);
            drop((held, writer, host));
            let host = fixture.open(budget(4));
            assert_eq!(host.workspace_used_bytes(), 4);
            assert_eq!(read_all(&pool_of(&host), "two").unwrap(), b"!!");
        }
    }
}

#[test]
fn a_handle_and_an_unfinished_private_queue_pin_their_workspaces() {
    let fixture = Fixture::new();
    let host = fixture.open(budget(4));
    let reader = channel(&host, "reader");
    put(&reader, "f", b"ab").unwrap();
    let file = reader.open("f").unwrap();
    drop(reader);
    let mut call = session(
        &host,
        At {
            channel: "queued",
            ..AT
        },
    );
    call.queue(&[
        Op::CreateDirectory("private"),
        Op::Write {
            path: "private/f",
            bytes: b"cd",
            expect: Expect::Absent,
        },
    ])
    .unwrap();
    let writer = pool_of(&host);
    let denied = refusal(put(&writer, "f", b"x").unwrap_err());
    assert_eq!(
        denied,
        QuotaRefusal {
            limit: QuotaLimit::ReclaimBudgetBytes,
            used: 4,
            cap: 4,
            requested: 1
        }
    );
    assert_eq!(file.read_at(0, 2).unwrap(), b"ab");
    assert_eq!(read_all(&channel(&host, "reader"), "f").unwrap(), b"ab");
    drop(file);
    put(&writer, "f", b"xy").unwrap();
    assert_eq!(
        call.open("private/f").unwrap().read_at(0, 2).unwrap(),
        b"cd"
    );
    drop(call);
    assert_eq!(host.workspace_used_bytes(), 2);
    assert!(channel(&host, "reader").stat("f").unwrap().is_none());
    assert!(channel(&host, "queued").stat("private").unwrap().is_none());
}

#[test]
fn impossible_growth_and_per_file_refusals_leave_idle_files_alone() {
    let fixture = Fixture::new();
    let mut config = budget(3);
    config.per_pool.max_file_bytes = 4;
    let host = fixture.open(config);
    put(&channel(&host, "other"), "f", b"abc").unwrap();
    let writer = pool_of(&host);
    for (data, limit) in [
        ("1234", QuotaLimit::ReclaimBudgetBytes),
        ("12345", QuotaLimit::FileBytes),
    ] {
        assert_eq!(
            refusal(put(&writer, "f", data.as_bytes()).unwrap_err()).limit,
            limit
        );
        assert_eq!(read_all(&channel(&host, "other"), "f").unwrap(), b"abc");
        assert_eq!(host.workspace_used_bytes(), 3);
    }
}

#[test]
fn a_failed_move_keeps_the_workspace_charged_and_leaves_no_record() {
    let fixture = Fixture::new();
    let host = fixture.open(budget(3));
    put(&channel(&host, "old"), "f", b"abc").unwrap();
    let trash = fixture.root.join("workspace/trash");
    std::fs::write(&trash, []).unwrap();
    assert_eq!(
        refusal(put(&pool_of(&host), "f", b"new").unwrap_err()).limit,
        QuotaLimit::ReclaimBudgetBytes
    );
    assert_eq!(host.workspace_used_bytes(), 3);
    assert_eq!(read_all(&channel(&host, "old"), "f").unwrap(), b"abc");
    assert!(!fixture.root.join("workspace/retired").exists());
    assert_eq!(retired(&host, "old"), []);
    std::fs::remove_file(trash).unwrap();
    put(&pool_of(&host), "f", b"new").unwrap();
    assert_eq!(walk(&fixture.root.join("workspace/retired")).len(), 1);
}

#[test]
fn startup_sweep_restores_opened_pools_and_leaves_unopened_pools_idle() {
    let fixture = Fixture::new();
    let key = "a".repeat(64);
    let directory = fixture.root.join("workspace/sessions").join(&key);
    let host = fixture.open(FsConfig::default());
    let mut pools = std::collections::HashSet::new();
    for name in ["opened", "idle"] {
        let pool = channel(&host, name);
        put(&pool, "f", name.as_bytes()).unwrap();
        pools.insert(pool.identity().clone());
    }
    let lease = host.hold_workspaces(pools, &key).unwrap();
    assert_eq!(read_all(&channel(&host, "opened"), "f").unwrap(), b"opened");
    drop(host);
    let mut policies = RetentionPolicies::new();
    policies.workspace.insert(
        PoolIsolation::Shared,
        StorageRetention::IdleTtl(Duration::ZERO),
    );
    for expected in [1, 0] {
        let host = fixture.open(FsConfig::default());
        assert_eq!(host.sweep(&policies).unwrap().deleted, expected);
        assert_eq!(host.workspace_used_bytes(), 6);
        assert_eq!(read_all(&channel(&host, "opened"), "f").unwrap(), b"opened");
    }
    drop(lease);
    let host = fixture.open(FsConfig::default());
    assert_eq!(host.sweep(&policies).unwrap().deleted, 1);
    assert_eq!(host.workspace_used_bytes(), 0);
    assert!(!directory.exists());
}

fn hold_over_a_leftover(markers: &[&str]) {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let key = "a".repeat(64);
    let directory = fixture.root.join("workspace/sessions").join(&key);
    std::fs::create_dir_all(&directory).unwrap();
    for marker in markers {
        std::fs::write(directory.join(marker), []).unwrap();
    }
    let _lease = host.hold_workspaces(Default::default(), &key).unwrap();
    assert_eq!(names(&directory), ["live"]);
}

#[test]
fn an_empty_leftover_session_folder_does_not_refuse_the_next_turn() {
    hold_over_a_leftover(&[]);
}

#[test]
fn a_leftover_session_folder_with_markers_does_not_refuse_the_next_turn() {
    hold_over_a_leftover(&["live", &"b".repeat(64)]);
}

#[test]
fn a_clean_up_that_fails_halfway_does_not_refuse_turns_once_it_can_finish() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let key = "a".repeat(64);
    let directory = fixture.root.join("workspace/sessions").join(&key);
    drop(host.hold_workspaces(Default::default(), &key).unwrap());
    let stuck = directory.join("b".repeat(64));
    std::fs::create_dir(&stuck).unwrap();
    for _ in 0..2 {
        assert!(matches!(
            host.hold_workspaces(Default::default(), &key),
            Err(StorageHostError::RootIo { .. })
        ));
    }
    std::fs::remove_dir(stuck).unwrap();
    let _lease = host.hold_workspaces(Default::default(), &key).unwrap();
    assert_eq!(names(&directory), ["live"]);
}

#[test]
fn a_session_folder_another_turn_holds_is_left_as_it_is() {
    let fixture = Fixture::new();
    let host = fixture.open(FsConfig::default());
    let key = "a".repeat(64);
    let directory = fixture.root.join("workspace/sessions").join(&key);
    let pool = channel(&host, "held").identity().clone();
    let first = host.hold_workspaces([pool].into(), &key).unwrap();
    let before = names(&directory);
    assert_eq!(before.len(), 2);
    let second = host.hold_workspaces(Default::default(), &key).unwrap();
    assert_eq!(names(&directory), before);
    assert_eq!(
        first.metadata().unwrap().ino(),
        second.metadata().unwrap().ino()
    );
}

fn names(directory: &Path) -> Vec<String> {
    let mut names = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    names.sort();
    names
}
