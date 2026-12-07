//! One test per claim the fs-core card's PoC must show.

#![allow(
    clippy::disallowed_methods,
    reason = "PoC pipeline stages and test workers; the real shell admits threads through ShellThreads"
)]

use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};

use fs_core_poc::{
    BootError, Broker, EntryKind, Invocation, StageStart, WorkspaceError,
    identity::{Isolation, Level, PoolIdentity},
    quota::{ConfigError, FreeSpace, FsConfig, Limit, MIB, Override, PoolLimits},
    sim::{
        PIPE_BYTES, StartOrder, put_bytes, read_all, run_pipeline, scratch, slack, text,
        thread_pool, uppercase,
    },
};

const AGENT: &str = "drn:dekopon:agent:dekoponville:ergo";
const DEVELOPER: &str = "drn:dekopon:agent:scientist:scientist-developer";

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

fn boot(root: &std::path::Path, config: FsConfig) -> Broker {
    Broker::boot(root, config, FreeSpace::Statvfs(root.to_owned()))
        .map(|(broker, _)| broker)
        .unwrap()
}

fn refusal(error: WorkspaceError) -> fs_core_poc::quota::QuotaRefusal {
    match error {
        WorkspaceError::QuotaExceeded(refusal) => refusal,
        other => panic!("expected a quota refusal, got {other:?}"),
    }
}

#[test]
fn the_path_index_survives_a_restart_and_usage_is_recounted() {
    let root = scratch("restart");
    let broker = boot(&root, FsConfig::d1());
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    pool.make_directory("Src").unwrap();
    pool.make_directory("src").unwrap();
    pool.make_directory("src/Deep Dir").unwrap();
    put_bytes(&pool, "Src/Main.rs", b"upper").unwrap();
    put_bytes(&pool, "src/main.rs", b"lower!").unwrap();
    put_bytes(&pool, "src/Deep Dir/résumé.md", &text(10_000, 1)).unwrap();
    put_bytes(&pool, "README.md", b"# readme\n").unwrap();
    let before = pool.usage();
    let listing = pool.list("/", None, 100).unwrap();
    let crashed = pool.stage("never-committed", StageStart::Empty).unwrap();
    std::mem::forget(crashed);
    drop(pool);
    drop(broker);

    let (broker, report) =
        Broker::boot(&root, FsConfig::d1(), FreeSpace::Statvfs(root.clone())).unwrap();
    assert_eq!(report.pools, vec![thread_pool(AGENT)]);
    assert_eq!(report.stale_stage_files, 1);
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    let after = pool.usage();
    assert_eq!(
        (after.used_bytes, after.files),
        (before.used_bytes, before.files)
    );
    assert_eq!((after.used_bytes, after.files), (5 + 6 + 10_000 + 9, 7));
    assert_eq!(pool.list("/", None, 100).unwrap(), listing);
    let names = listing
        .entries
        .iter()
        .map(|e| e.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, ["README.md", "Src", "src"]);
    assert_eq!(read_all(&pool, "Src/Main.rs").unwrap(), b"upper");
    assert_eq!(read_all(&pool, "src/main.rs").unwrap(), b"lower!");
    assert_eq!(
        read_all(&pool, "/src/Deep Dir/résumé.md/").unwrap(),
        text(10_000, 1)
    );
    assert_eq!(pool.stat("never-committed").unwrap(), None);
    let _ = fs::remove_dir_all(root);
}

#[test]
fn a_listing_pages_with_a_cursor() {
    let root = scratch("list");
    let broker = boot(&root, FsConfig::d1());
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    for index in 0..25 {
        put_bytes(&pool, &format!("f{index:02}"), b"x").unwrap();
    }
    let mut cursor = None;
    let mut seen = Vec::new();
    loop {
        let page = pool.list("", cursor.as_deref(), 10).unwrap();
        seen.extend(page.entries.into_iter().map(|entry| entry.name));
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    assert_eq!(
        seen,
        (0..25).map(|i| format!("f{i:02}")).collect::<Vec<_>>()
    );
    let _ = fs::remove_dir_all(root);
}

#[test]
fn a_read_during_a_rename_of_the_same_path_never_tears() {
    let root = scratch("rename-read");
    let broker = boot(&root, FsConfig::d1());
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    let version = |v: u8| vec![v; 64 * 1024 + usize::from(v) * 4096];
    put_bytes(&pool, "data.bin", &version(0)).unwrap();
    let done = AtomicBool::new(false);
    let spanned = AtomicU64::new(0);
    let reads = AtomicU64::new(0);
    thread::scope(|scope| {
        scope.spawn(|| {
            for v in 1..=200u8 {
                put_bytes(&pool, "next.bin", &version(v)).unwrap();
                pool.rename("next.bin", "data.bin").unwrap();
            }
            done.store(true, Ordering::Release);
        });
        for _ in 0..2 {
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    let reader = pool.open("data.bin").unwrap();
                    let first = reader.read_at(0, 1).unwrap()[0];
                    let mut bytes = Vec::new();
                    loop {
                        let chunk = reader.read_at(bytes.len() as u64, 4096).unwrap();
                        if chunk.is_empty() {
                            break;
                        }
                        bytes.extend_from_slice(&chunk);
                        thread::yield_now();
                    }
                    assert_eq!(bytes, version(first), "a torn read");
                    let now = read_all(&pool, "data.bin").unwrap()[0];
                    if now != first {
                        spanned.fetch_add(1, Ordering::Relaxed);
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    assert!(reads.load(Ordering::Relaxed) > 0);
    assert!(
        spanned.load(Ordering::Relaxed) > 0,
        "no read overlapped a rename"
    );
    eprintln!(
        "reads {} (spanning a rename {}), renames 200",
        reads.load(Ordering::Relaxed),
        spanned.load(Ordering::Relaxed)
    );
    let _ = fs::remove_dir_all(root);
}

#[test]
fn a_streamed_write_takes_no_lock_until_its_atomic_rename() {
    let root = scratch("stream");
    let broker = boot(&root, FsConfig::d1());
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    put_bytes(&pool, "out.txt", b"old").unwrap();
    let before = broker.lock_stats();
    let mut staged = pool.stage("out.txt", StageStart::Empty).unwrap();
    let body = text(4 * MIB as usize, 3);
    for (index, chunk) in body.chunks(4096).enumerate() {
        staged.write_at((index * 4096) as u64, chunk).unwrap();
    }
    let mut invocation = Invocation::new();
    staged.commit(&mut invocation);
    assert_eq!(broker.lock_stats().acquisitions, before.acquisitions);
    assert_eq!(
        read_all(&pool, "out.txt").unwrap(),
        b"old",
        "commit publishes at finish"
    );
    let finished = invocation.finish(true);
    assert!(finished.failed.is_empty());
    assert_eq!(broker.lock_stats().acquisitions, before.acquisitions + 1);
    assert_eq!(read_all(&pool, "out.txt").unwrap(), body);
    assert_eq!(pool.usage().used_bytes, body.len() as u64);
    let _ = fs::remove_dir_all(root);
}

#[test]
fn a_reader_and_a_writer_on_one_pool_never_wait_in_either_start_order() {
    let root = scratch("pipeline");
    let broker = boot(&root, FsConfig::d1());
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    let source = text(16 * PIPE_BYTES, 5);
    put_bytes(&pool, "a.txt", &source).unwrap();
    for order in [StartOrder::ReaderFirst, StartOrder::WriterFirst] {
        for (dst, map) in [("b.txt", Some(uppercase as fn(&mut [u8]))), ("a.txt", None)] {
            let run = run_pipeline(&broker, &pool, "a.txt", dst, order, map).unwrap();
            assert_eq!(run.bytes, source.len() as u64);
            assert_eq!(
                run.locks_before_finish.acquisitions,
                run.locks_before.acquisitions
            );
            assert_eq!(
                run.locks_after.acquisitions,
                run.locks_before.acquisitions + 1
            );
            assert_eq!(
                run.locks_after.contended, 0,
                "{order:?} {dst} waited on a lock"
            );
            assert!(run.elapsed < Duration::from_secs(5));
        }
        assert_eq!(
            read_all(&pool, "b.txt").unwrap(),
            source.to_ascii_uppercase()
        );
        assert_eq!(
            read_all(&pool, "a.txt").unwrap(),
            source,
            "cat a | put a keeps a"
        );
    }
    let _ = fs::remove_dir_all(root);
}

#[test]
fn the_last_rename_wins() {
    let root = scratch("last-wins");
    let broker = boot(&root, FsConfig::d1());
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    let mut first = pool.stage("x", StageStart::Empty).unwrap();
    let mut second = pool.stage("x", StageStart::Empty).unwrap();
    first.write_at(0, b"first").unwrap();
    second.write_at(0, b"second").unwrap();
    let (mut one, mut two) = (Invocation::new(), Invocation::new());
    second.commit(&mut two);
    first.commit(&mut one);
    two.finish(true);
    one.finish(true);
    assert_eq!(read_all(&pool, "x").unwrap(), b"first");

    let last = parking_lot::Mutex::new((0u64, 0u8));
    thread::scope(|scope| {
        for writer in 1..=8u8 {
            let pool = &pool;
            let last = &last;
            scope.spawn(move || {
                for _ in 0..25 {
                    let mut staged = pool.stage("y", StageStart::Empty).unwrap();
                    staged.write_at(0, &vec![writer; 8192]).unwrap();
                    let mut invocation = Invocation::new();
                    staged.commit(&mut invocation);
                    let (_, seq) = invocation.finish(true).published[0];
                    let mut last = last.lock();
                    if seq >= last.0 {
                        *last = (seq, writer);
                    }
                }
            });
        }
    });
    let winner = last.lock().1;
    assert_eq!(read_all(&pool, "y").unwrap(), vec![winner; 8192]);
    assert_eq!(pool.usage().used_bytes, 5 + 8192);
    let stats = broker.lock_stats();
    eprintln!(
        "200 concurrent commits to one path: contended {}, max wait {} us, max held {} us",
        stats.contended,
        stats.wait_ns_max / 1000,
        stats.held_ns_max / 1000
    );
    let _ = fs::remove_dir_all(root);
}

#[test]
fn commit_and_discard_are_explicit_and_a_failed_invocation_publishes_nothing() {
    let root = scratch("commit");
    let broker = boot(&root, FsConfig::d1());
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    put_bytes(&pool, "keep.txt", b"original").unwrap();
    let baseline = pool.usage();

    let mut discarded = pool.stage("keep.txt", StageStart::Empty).unwrap();
    discarded.write_at(0, b"discarded").unwrap();
    discarded.discard();
    assert_eq!(read_all(&pool, "keep.txt").unwrap(), b"original");

    let mut failed = pool.stage("keep.txt", StageStart::Empty).unwrap();
    failed.write_at(0, b"failed invocation").unwrap();
    let mut new_file = pool.stage("new.txt", StageStart::Empty).unwrap();
    new_file.write_at(0, b"also failed").unwrap();
    let mut invocation = Invocation::new();
    failed.commit(&mut invocation);
    new_file.commit(&mut invocation);
    let finished = invocation.finish(false);
    assert!(finished.published.is_empty());
    assert_eq!(read_all(&pool, "keep.txt").unwrap(), b"original");
    assert_eq!(pool.stat("new.txt").unwrap(), None);

    let mut uncommitted = pool.stage("keep.txt", StageStart::Empty).unwrap();
    uncommitted.write_at(0, b"never committed").unwrap();
    drop(uncommitted);
    assert!(Invocation::new().finish(true).published.is_empty());
    assert_eq!(read_all(&pool, "keep.txt").unwrap(), b"original");

    let mut appended = pool.stage("keep.txt", StageStart::Current).unwrap();
    appended.write_at(8, b" + appended").unwrap();
    let mut invocation = Invocation::new();
    appended.commit(&mut invocation);
    invocation.finish(true);
    assert_eq!(read_all(&pool, "keep.txt").unwrap(), b"original + appended");
    let usage = pool.usage();
    assert_eq!(usage.used_bytes, baseline.used_bytes + 11);
    assert_eq!(usage.files, baseline.files);
    let _ = fs::remove_dir_all(root);
}

/// D1 for real: 250 MiB of bytes on disk, then the next byte is refused.
#[test]
fn a_write_is_refused_at_the_pool_cap_and_reads_keep_serving() {
    let root = scratch("pool-cap");
    let broker = boot(&root, FsConfig::d1());
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    let chunk = vec![b'z'; 4 * MIB as usize];
    let mut written = 0u64;
    let mut refused = None;
    'files: for index in 0.. {
        let path = format!("big/{index}.bin");
        if index == 0 {
            pool.make_directory("big").unwrap();
        }
        let mut staged = pool.stage(&path, StageStart::Empty).unwrap();
        let mut offset = 0;
        while offset < 100 * MIB {
            if let Err(error) = staged.write_at(offset, &chunk) {
                refused = Some(error);
                let mut invocation = Invocation::new();
                staged.commit(&mut invocation);
                invocation.finish(true);
                break 'files;
            }
            offset += chunk.len() as u64;
            written += chunk.len() as u64;
        }
        let mut invocation = Invocation::new();
        staged.commit(&mut invocation);
        invocation.finish(true);
    }
    let refusal = refusal(refused.unwrap());
    assert_eq!(refusal.limit, Limit::PoolBytes);
    assert_eq!(refusal.path, "/big/2.bin");
    assert_eq!((refusal.used, refusal.cap), (written, 250 * MIB));
    assert_eq!(written, 248 * MIB);
    eprintln!("{refusal}");
    let tail = pool.stage("tail", StageStart::Empty);
    let mut tail = tail.unwrap();
    tail.write_at(0, &vec![b't'; 2 * MIB as usize]).unwrap();
    let edge = refusal_of(tail.write_at(2 * MIB, b"!"));
    assert_eq!(
        (edge.limit, edge.used, edge.cap),
        (Limit::PoolBytes, 250 * MIB, 250 * MIB)
    );
    assert_eq!(
        read_all(&pool, "big/0.bin").unwrap().len() as u64,
        100 * MIB
    );
    let usage = pool.usage();
    assert_eq!((usage.used_bytes, usage.headroom_bytes), (250 * MIB, 0));
    assert_eq!(usage.limiting, Limit::PoolBytes);
    let _ = fs::remove_dir_all(root);
}

fn refusal_of(result: Result<(), WorkspaceError>) -> fs_core_poc::quota::QuotaRefusal {
    refusal(result.unwrap_err())
}

#[test]
fn a_write_is_refused_at_the_broker_wide_cap() {
    let root = scratch("total-cap");
    let broker = boot(&root, small(6 * MIB, 4 * MIB, 4 * MIB, 100));
    let first = broker.pool(&thread_pool(AGENT)).unwrap();
    let second = broker.pool(&thread_pool(DEVELOPER)).unwrap();
    put_bytes(&first, "a.bin", &vec![1; 4 * MIB as usize]).unwrap();
    put_bytes(&second, "b.bin", &vec![2; MIB as usize]).unwrap();
    let mut staged = second.stage("c.bin", StageStart::Empty).unwrap();
    staged.write_at(0, &vec![3; MIB as usize]).unwrap();
    let refusal = refusal_of(staged.write_at(MIB, b"x"));
    assert_eq!(refusal.limit, Limit::TotalBytes);
    assert_eq!(refusal.path, "/c.bin");
    assert_eq!((refusal.used, refusal.cap), (6 * MIB, 6 * MIB));
    eprintln!("{refusal}");
    assert_eq!(
        second.usage().used_bytes,
        2 * MIB,
        "the second pool is under its own cap"
    );
    assert_eq!(read_all(&first, "a.bin").unwrap().len() as u64, 4 * MIB);
    staged.discard();
    assert_eq!(broker.used_bytes(), 5 * MIB);
    let _ = fs::remove_dir_all(root);
}

#[test]
fn a_write_is_refused_at_the_free_disk_floor() {
    let root = scratch("disk-floor");
    let free = Arc::new(AtomicU64::new(10 * MIB));
    let mut config = small(100 * MIB, 50 * MIB, 50 * MIB, 100);
    config.min_free_disk_bytes = 8 * MIB;
    let (broker, _) = Broker::boot(&root, config, FreeSpace::Fixed(Arc::clone(&free))).unwrap();
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    put_bytes(&pool, "ok.bin", &vec![1; MIB as usize]).unwrap();
    free.store(9 * MIB, Ordering::Release);
    let mut staged = pool.stage("late.bin", StageStart::Empty).unwrap();
    let refusal = refusal_of(staged.write_at(0, &vec![2; 2 * MIB as usize]));
    assert_eq!(refusal.limit, Limit::FreeDisk);
    assert_eq!(
        (refusal.used, refusal.cap, refusal.requested),
        (9 * MIB, 8 * MIB, 2 * MIB)
    );
    eprintln!("{refusal}");
    assert_eq!(read_all(&pool, "ok.bin").unwrap().len() as u64, MIB);
    let usage = pool.usage();
    assert_eq!(
        (usage.headroom_bytes, usage.limiting),
        (MIB, Limit::FreeDisk)
    );
    let _ = fs::remove_dir_all(root);
}

#[test]
fn file_size_and_entry_count_limits_refuse_with_their_names() {
    let root = scratch("files");
    let broker = boot(&root, small(10 * MIB, 4 * MIB, MIB, 3));
    let pool = broker.pool(&thread_pool(AGENT)).unwrap();
    let mut staged = pool.stage("big", StageStart::Empty).unwrap();
    let file = refusal_of(staged.write_at(0, &vec![0; MIB as usize + 1]));
    assert_eq!((file.limit, file.cap), (Limit::FileBytes, MIB));
    staged.discard();
    pool.make_directory("d").unwrap();
    put_bytes(&pool, "d/one", b"1").unwrap();
    put_bytes(&pool, "d/two", b"2").unwrap();
    let entries = refusal(pool.stage("d/three", StageStart::Empty).unwrap_err());
    assert_eq!(
        (entries.limit, entries.used, entries.cap),
        (Limit::PoolFiles, 3, 3)
    );
    assert_eq!(entries.path, "/d/three");
    pool.rename("d/two", "d/one").unwrap();
    assert_eq!(
        pool.usage().files,
        2,
        "a rename over a file frees its entry"
    );
    put_bytes(&pool, "d/three", b"3").unwrap();
    let _ = fs::remove_dir_all(root);
}

#[test]
fn an_override_raises_one_agents_cap() {
    let root = scratch("override");
    let mut config = small(16 * MIB, MIB, MIB, 100);
    config.overrides.push(Override {
        agent: DEVELOPER.to_owned(),
        max_bytes: 3 * MIB,
    });
    let broker = boot(&root, config);
    let developer = broker.pool(&thread_pool(DEVELOPER)).unwrap();
    let other = broker.pool(&thread_pool(AGENT)).unwrap();
    assert_eq!(developer.usage().max_bytes, 3 * MIB);
    assert_eq!(other.usage().max_bytes, MIB);
    for index in 0..3 {
        put_bytes(&developer, &format!("{index}"), &vec![0; MIB as usize]).unwrap();
    }
    put_bytes(&other, "0", &vec![0; MIB as usize]).unwrap();
    let refused = refusal(put_bytes(&other, "1", b"x").unwrap_err());
    assert_eq!((refused.limit, refused.cap), (Limit::PoolBytes, MIB));
    let _ = fs::remove_dir_all(root);
}

#[test]
fn quota_conflicts_fail_at_boot() {
    let root = scratch("boot");
    let cases = [
        (small(MIB, 2 * MIB, MIB, 1), "per-pool cap over the total"),
        (
            small(4 * MIB, 2 * MIB, 3 * MIB, 1),
            "file cap over the pool cap",
        ),
        (
            FsConfig {
                overrides: vec![Override {
                    agent: DEVELOPER.to_owned(),
                    max_bytes: 5 * MIB,
                }],
                ..small(4 * MIB, MIB, MIB, 1)
            },
            "override over the total",
        ),
    ];
    let errors = cases
        .into_iter()
        .map(
            |(config, why)| match Broker::boot(&root, config, FreeSpace::Statvfs(root.clone())) {
                Err(BootError::Config(error)) => error,
                other => panic!("{why}: {other:?}"),
            },
        )
        .collect::<Vec<_>>();
    assert!(matches!(errors[0], ConfigError::PoolCapOverTotal { .. }));
    assert!(matches!(
        errors[1],
        ConfigError::FileCapOverPoolCap { agent: None, .. }
    ));
    assert!(matches!(
        errors[2],
        ConfigError::OverrideCapOverTotal { .. }
    ));
    assert!(FsConfig::d1().validate().is_ok());
    let _ = fs::remove_dir_all(root);
}

#[test]
fn pool_identity_keeps_agents_levels_and_providers_apart() {
    let in_thread = slack("C1", Some("111.1"));
    let other_thread = slack("C1", Some("222.2"));
    let discord = attested_on("discord", "C1", Some("111.1"));
    let id = |agent, level, isolation: Isolation, conversation| {
        PoolIdentity::new(agent, level, isolation, conversation)
    };
    let shared = || Isolation::Shared;
    let provider = |name: &str| Isolation::Provider(name.to_owned());
    let base = id(AGENT, Level::Thread, shared(), &in_thread);
    let distinct = [
        id(DEVELOPER, Level::Thread, shared(), &in_thread),
        id(AGENT, Level::Channel, shared(), &in_thread),
        id(AGENT, Level::Thread, shared(), &other_thread),
        id(AGENT, Level::Thread, shared(), &discord),
        id(AGENT, Level::Thread, provider("fs"), &in_thread),
        id(AGENT, Level::Thread, provider("git"), &in_thread),
    ];
    for other in &distinct {
        assert_ne!(other.key_path(), base.key_path(), "{other:?}");
    }
    assert_ne!(
        distinct[4].key_path(),
        distinct[5].key_path(),
        "two providers' pools"
    );
    assert_eq!(
        id(AGENT, Level::Channel, shared(), &in_thread).key_path(),
        id(AGENT, Level::Channel, shared(), &other_thread).key_path(),
        "a channel pool spans its threads"
    );
    let dm = id(AGENT, Level::Thread, shared(), &slack("D1", None));
    for identity in distinct.iter().chain([&base, &dm]) {
        let components = identity
            .key_path()
            .iter()
            .map(|c| c.to_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(
            PoolIdentity::from_key_path(&components).as_ref(),
            Some(identity)
        );
    }

    let root = scratch("identity");
    let broker = boot(&root, FsConfig::d1());
    for identity in distinct.iter().chain([&base, &dm]) {
        let pool = broker.pool(identity).unwrap();
        put_bytes(&pool, "who", format!("{identity:?}").as_bytes()).unwrap();
    }
    drop(broker);
    let (broker, report) =
        Broker::boot(&root, FsConfig::d1(), FreeSpace::Statvfs(root.clone())).unwrap();
    assert_eq!(
        report.pools.len(),
        8,
        "the sweeper's walk finds every pool by identity"
    );
    for identity in distinct.iter().chain([&base, &dm]) {
        let pool = broker.pool(identity).unwrap();
        assert_eq!(
            read_all(&pool, "who").unwrap(),
            format!("{identity:?}").as_bytes()
        );
        assert_eq!(
            pool.list("", None, 10).unwrap().entries[0].stat.kind,
            EntryKind::File
        );
    }
    let _ = fs::remove_dir_all(root);
}

fn attested_on(
    kind: &str,
    channel: &str,
    thread: Option<&str>,
) -> fs_core_poc::identity::AttestedConversation {
    fs_core_poc::identity::AttestedConversation {
        transport_kind: kind.to_owned(),
        ..slack(channel, thread)
    }
}

#[test]
fn usage_reports_used_cap_and_headroom() {
    let root = scratch("usage");
    let broker = boot(&root, small(10 * MIB, 4 * MIB, 4 * MIB, 50));
    let first = broker.pool(&thread_pool(AGENT)).unwrap();
    let second = broker.pool(&thread_pool(DEVELOPER)).unwrap();
    put_bytes(&first, "a", &vec![0; MIB as usize]).unwrap();
    let usage = first.usage();
    assert_eq!((usage.used_bytes, usage.max_bytes), (MIB, 4 * MIB));
    assert_eq!(
        (usage.headroom_bytes, usage.limiting),
        (3 * MIB, Limit::PoolBytes)
    );
    put_bytes(&second, "b", &vec![0; 4 * MIB as usize]).unwrap();
    put_bytes(&first, "c", &vec![0; 3 * MIB as usize + MIB as usize / 2]).unwrap_err();
    put_bytes(&first, "c", &vec![0; 2 * MIB as usize]).unwrap();
    let usage = first.usage();
    assert_eq!(usage.broker_used_bytes, 7 * MIB);
    assert_eq!(
        (usage.headroom_bytes, usage.limiting),
        (MIB, Limit::PoolBytes)
    );
    let rewrite = refusal(put_bytes(&second, "b", &vec![0; 2 * MIB as usize]).unwrap_err());
    assert_eq!(
        (rewrite.limit, rewrite.used),
        (Limit::PoolBytes, 4 * MIB),
        "a rewrite needs headroom for both copies until it publishes"
    );
    first.remove("c").unwrap();
    assert_eq!(first.usage().used_bytes, MIB);
    assert_eq!(broker.used_bytes(), 5 * MIB);
    let _ = fs::remove_dir_all(root);
}
