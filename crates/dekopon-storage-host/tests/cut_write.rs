#![allow(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "tests spawn, join and drain freely"
)]
#![cfg(unix)]

use std::{
    path::{Path, PathBuf},
    process::{Command, Output},
};

use dekopon_capability::{StorageAccess, StorageInterface, StorageScope};
use dekopon_storage_host::{
    GrantContinuity, StorageGrantRequest, StorageHandle, StorageHost, StorageHostError,
    StorageLimits,
};
use dekopon_test_support::snapshot_tree;
use tempfile::TempDir;

// A process being spawned briefly holds copies of every open writer lock, so these tests have
// their own binary and take turns.
static SPAWNING: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

fn fixture() -> (TempDir, PathBuf) {
    let temporary = tempfile::tempdir().expect("temporary directory");
    let root = temporary
        .path()
        .canonicalize()
        .expect("canonical temporary directory")
        .join("storage");
    (temporary, root)
}

const CUT_WRITE_ROOT: &str = "DEKOPON_TEST_CUT_WRITE_ROOT";

fn cut_write_child(test: &str, root: &Path, prelude: &str) -> Output {
    Command::new("/bin/sh")
        .args(["-c", &format!("{prelude} exec \"$@\""), "sh"])
        .arg(std::env::current_exe().expect("test binary"))
        .args(["--exact", test, "--nocapture"])
        .env(CUT_WRITE_ROOT, root)
        .output()
        .expect("child test process")
}

fn limit_file_size(bytes: Option<u64>) {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let maximum = getrlimit(Resource::Fsize).maximum;
    setrlimit(
        Resource::Fsize,
        Rlimit {
            current: bytes.or(maximum),
            maximum,
        },
    )
    .expect("file size limit");
}

fn history_request(invocation: &str) -> StorageGrantRequest {
    StorageGrantRequest::new(
        invocation.parse().expect("invocation"),
        "memory.chat.record".parse().expect("capability"),
        "memory-chat".parse().expect("provider"),
        StorageInterface::Jsonl,
        StorageAccess::ReadWrite,
        StorageScope::PrivateConversation,
        "reviewer".parse().expect("agent"),
        "drn:slack:user:t0123abc:u9xyz".parse().expect("subject"),
        "slack",
        "example-slack",
        "c0123abc",
        "c0123abc:1712345678.000100",
        GrantContinuity::Relaxed,
    )
}

fn history_writer(host: &StorageHost, invocation: &str) -> StorageHandle {
    host.begin(host.grant(history_request(invocation)).expect("grant"))
        .expect("writer")
}

fn history(host: &StorageHost) -> Vec<u8> {
    let mut reader = history_writer(host, "read-history");
    let bytes = reader
        .jsonl_read_chunk("turns.jsonl", 0, 65_536)
        .expect("readable history")
        .bytes;
    reader.finish_read().expect("finish");
    bytes
}

fn history_files(root: &Path) -> Vec<PathBuf> {
    snapshot_tree(root)
        .into_iter()
        .filter(|entry| {
            !entry.is_dir
                && entry
                    .relative
                    .parent()
                    .is_some_and(|parent| parent.ends_with("data"))
        })
        .map(|entry| entry.relative)
        .collect()
}

fn history_lines(turn: &str, count: usize) -> Vec<u8> {
    format!("{{\"turn\":\"{}\"}}\n", turn.repeat(500))
        .repeat(count)
        .into_bytes()
}

fn line_of_size(bytes: usize) -> Vec<u8> {
    let line = serde_json::to_vec(&"x".repeat(bytes - 3)).expect("line");
    assert_eq!(line.len() + 1, bytes);
    line
}

fn limits_filled_by(history: &[u8]) -> StorageLimits {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("reference host");
    let mut writer = history_writer(&host, "reference");
    writer
        .jsonl_replace("turns.jsonl", 0, history)
        .expect("reference history");
    writer.commit().expect("commit");
    let budget = snapshot_tree(&root)
        .iter()
        .filter(|entry| !entry.relative.starts_with("workspace"))
        .map(|entry| 4_096 + if entry.is_dir { 0 } else { entry.len })
        .sum();
    StorageLimits {
        max_root_bytes: budget,
        max_namespace_bytes: budget,
        max_file_bytes: budget,
        ..StorageLimits::default()
    }
}

fn fill_root_exactly(host: &StorageHost, before: &[u8], line: &[u8]) {
    let mut writer = history_writer(host, "fill");
    let size = writer
        .jsonl_append("turns.jsonl", before.len() as u64, line)
        .expect("usage is not overcounted");
    writer.commit().expect("commit");
    let mut writer = history_writer(host, "overflow");
    assert!(
        matches!(
            writer.jsonl_append("turns.jsonl", size, b"0"),
            Err(StorageHostError::QuotaExceeded)
        ),
        "usage is undercounted"
    );
    writer.abort();
    assert_eq!(history(host), [before, line, b"\n"].concat());
}

#[test]
fn a_save_that_fails_partway_keeps_the_history_and_its_accounting() {
    let Some(root) = std::env::var_os(CUT_WRITE_ROOT) else {
        let _turn = SPAWNING.lock();
        let (_temporary, root) = fixture();
        // An ignored SIGXFSZ survives exec and turns a write past the limit into an error.
        let output = cut_write_child(
            "a_save_that_fails_partway_keeps_the_history_and_its_accounting",
            &root,
            "trap '' XFSZ;",
        );
        assert!(output.status.success(), "{output:?}");
        return;
    };
    let root = Path::new(&root);
    let seed = history_lines("a", 4);
    // The line outweighs the temporary that the replace has to reserve.
    let line = &line_of_size(8_192)[..];
    let limits = limits_filled_by(&[&seed[..], line, b"\n"].concat());
    let host = StorageHost::open(root, limits).expect("host");

    let mut writer = history_writer(&host, "first-append");
    limit_file_size(Some(4));
    let failed = writer.jsonl_append("turns.jsonl", 0, line);
    limit_file_size(None);
    assert!(
        matches!(failed, Err(StorageHostError::RootIo { .. })),
        "{failed:?}"
    );
    drop(writer);
    assert!(history_files(root).is_empty());

    let mut writer = history_writer(&host, "seed");
    writer
        .jsonl_replace("turns.jsonl", 0, &seed)
        .expect("seed after a failed first append");
    writer.commit().expect("commit");

    let mut writer = history_writer(&host, "append");
    limit_file_size(Some(seed.len() as u64 + 4));
    let failed = writer.jsonl_append("turns.jsonl", seed.len() as u64, line);
    limit_file_size(None);
    assert!(
        matches!(failed, Err(StorageHostError::RootIo { .. })),
        "{failed:?}"
    );
    drop(writer);
    assert_eq!(history(&host), seed);

    let mut writer = history_writer(&host, "replace");
    limit_file_size(Some(700));
    let failed = writer.jsonl_replace("turns.jsonl", seed.len() as u64, &history_lines("b", 2));
    limit_file_size(None);
    assert!(
        matches!(failed, Err(StorageHostError::RootIo { .. })),
        "{failed:?}"
    );
    drop(writer);
    assert_eq!(history(&host), seed);
    assert_eq!(history_files(root).len(), 1);

    fill_root_exactly(&host, &seed, line);
}

#[test]
fn a_folder_whose_first_file_is_cut_off_is_finished_by_the_next_grant() {
    let Some(root) = std::env::var_os(CUT_WRITE_ROOT) else {
        let _turn = SPAWNING.lock();
        let (_temporary, root) = fixture();
        let output = cut_write_child(
            "a_folder_whose_first_file_is_cut_off_is_finished_by_the_next_grant",
            &root,
            "trap '' XFSZ;",
        );
        assert!(output.status.success(), "{output:?}");
        return;
    };
    let host = StorageHost::open(root, StorageLimits::default()).expect("host");
    limit_file_size(Some(4));
    let failed = host.grant(history_request("cut-off"));
    limit_file_size(None);
    assert!(
        matches!(failed, Err(StorageHostError::RootIo { .. })),
        "{failed:?}"
    );
    let line = history_lines("a", 1);
    let mut writer = history_writer(&host, "next");
    writer
        .jsonl_replace("turns.jsonl", 0, &line)
        .expect("write after the cut-off grant");
    writer.commit().expect("commit");
    assert_eq!(history(&host), line);
}

#[test]
fn a_first_visit_cut_off_by_spent_file_handles_is_finished_by_the_next_grant() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    use std::os::fd::AsRawFd as _;

    if std::env::var_os(CUT_WRITE_ROOT).is_none() {
        let _turn = SPAWNING.lock();
        let (_temporary, root) = fixture();
        let output = cut_write_child(
            "a_first_visit_cut_off_by_spent_file_handles_is_finished_by_the_next_grant",
            &root,
            "",
        );
        assert!(output.status.success(), "{output:?}");
        return;
    }
    let ordinary = getrlimit(Resource::Nofile);
    let mut left_half_made = 0;
    for spare in 0..64 {
        let (_temporary, root) = fixture();
        let host = StorageHost::open(&root, StorageLimits::default()).expect("host");
        let next = std::fs::File::open("/dev/null")
            .expect("free handle")
            .as_raw_fd();
        setrlimit(
            Resource::Nofile,
            Rlimit {
                current: Some(u64::try_from(next).expect("handle number") + spare),
                maximum: ordinary.maximum,
            },
        )
        .expect("file handle limit");
        let first = host.grant(history_request("first"));
        setrlimit(Resource::Nofile, ordinary).expect("ordinary limit");
        if first.is_ok() {
            assert!(left_half_made > 1, "{left_half_made}");
            return;
        }
        if !snapshot_tree(&root.join("namespaces")).is_empty() {
            left_half_made += 1;
        }
        let finished = host.grant(history_request("next"));
        assert!(finished.is_ok(), "{spare} spare handles: {finished:?}");
    }
    panic!("the first visit never got enough handles");
}

#[test]
fn a_replace_killed_partway_at_the_root_limits_keeps_the_history_and_its_accounting() {
    let seed = history_lines("a", 4);
    let shorter = history_lines("b", 2);
    // Filling the root after the replace takes exactly the bytes that the replace peaks at.
    let line = line_of_size(4_096 + seed.len());
    let limits = StorageLimits {
        // The eleven entries around and including one history file, then the temporary.
        startup_max_entries: 12,
        max_files_per_namespace: 4,
        ..limits_filled_by(&[&shorter[..], &line, b"\n"].concat())
    };
    if let Some(root) = std::env::var_os(CUT_WRITE_ROOT) {
        let host = StorageHost::open(root, limits).expect("host");
        let mut writer = history_writer(&host, "killed-replace");
        limit_file_size(Some(700));
        let outcome = writer.jsonl_replace("turns.jsonl", seed.len() as u64, &shorter);
        unreachable!("SIGXFSZ kills the process inside the write: {outcome:?}");
    }
    let _turn = SPAWNING.lock();
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, limits.clone()).expect("host");
    let mut writer = history_writer(&host, "seed");
    writer
        .jsonl_replace("turns.jsonl", 0, &seed)
        .expect("seed history");
    writer.commit().expect("commit");
    drop(host);

    for too_small in [
        StorageLimits {
            max_root_bytes: limits.max_root_bytes - 1,
            max_namespace_bytes: limits.max_root_bytes - 1,
            max_file_bytes: limits.max_root_bytes - 1,
            ..limits.clone()
        },
        StorageLimits {
            startup_max_entries: limits.startup_max_entries - 1,
            ..limits.clone()
        },
    ] {
        let host = StorageHost::open(&root, too_small).expect("host without room to replace");
        let mut writer = history_writer(&host, "refused-replace");
        let refused = writer.jsonl_replace("turns.jsonl", seed.len() as u64, &shorter);
        assert!(
            matches!(refused, Err(StorageHostError::QuotaExceeded)),
            "{refused:?}"
        );
        drop(writer);
        assert_eq!(history(&host), seed);
    }

    // macOS can deliver SIGXFSZ after the failed write has already removed its temporary.
    let abandoned = (0..32).any(|_| {
        let output = cut_write_child(
            "a_replace_killed_partway_at_the_root_limits_keeps_the_history_and_its_accounting",
            &root,
            "",
        );
        assert_eq!(
            std::os::unix::process::ExitStatusExt::signal(&output.status),
            Some(rustix::process::Signal::XFSZ.as_raw()),
            "{output:?}"
        );
        history_files(&root).len() == 2
    });
    assert!(abandoned, "no kill left a temporary");

    let host = StorageHost::open(&root, limits).expect("restart within unchanged limits");
    assert_eq!(history(&host), seed);
    assert_eq!(history_files(&root).len(), 1);

    let mut writer = history_writer(&host, "replace-after-restart");
    writer
        .jsonl_replace("turns.jsonl", seed.len() as u64, &shorter)
        .expect("replace after the restart");
    writer.commit().expect("commit");
    fill_root_exactly(&host, &shorter, &line);
}
