#![cfg(test)]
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

mod common;

use common::{save, size};
use dekopon_capability::{StorageAccess, StorageInterface, StorageScope};
use dekopon_storage_host::{
    StorageGrantRequest, StorageHandle, StorageHost, StorageHostError, StorageLimit, StorageLimits,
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

fn file_request(invocation: &str) -> StorageGrantRequest {
    StorageGrantRequest::new(
        invocation.parse().expect("invocation"),
        "probe.vfs".parse().expect("capability"),
        "storage-probe".parse().expect("provider"),
        StorageInterface::DurableFiles,
        StorageAccess::ReadWrite,
        StorageScope::SharedConversation,
        "reviewer".parse().expect("agent"),
        "slack",
        "example-slack",
        "c0123abc",
        "c0123abc:1712345678.000100",
    )
}

fn file_writer(host: &StorageHost, invocation: &str) -> StorageHandle {
    host.begin(host.grant(file_request(invocation)).expect("grant"))
        .expect("writer")
}

fn limits_filled_by(bytes: &[u8]) -> StorageLimits {
    let (_temporary, root) = fixture();
    let host = StorageHost::open(&root, StorageLimits::default()).expect("reference host");
    let mut writer = file_writer(&host, "reference");
    save(&mut writer, "history.db", 0, bytes).expect("reference file");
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

#[test]
fn a_save_that_fails_partway_keeps_its_accounting() {
    let Some(root) = std::env::var_os(CUT_WRITE_ROOT) else {
        let _turn = SPAWNING.lock();
        let (_temporary, root) = fixture();
        // An ignored SIGXFSZ survives exec and turns a write past the limit into an error.
        let output = cut_write_child(
            "a_save_that_fails_partway_keeps_its_accounting",
            &root,
            "trap '' XFSZ;",
        );
        assert!(output.status.success(), "{output:?}");
        return;
    };
    let full = [b'a'; 8_192];
    let host = StorageHost::open(root, limits_filled_by(&full)).expect("host");
    for (offset, cut) in [(0, 4), (4, 700)] {
        let mut writer = file_writer(&host, "cut-off");
        limit_file_size(Some(cut));
        let failed = save(&mut writer, "history.db", offset, &full[..4_096]);
        limit_file_size(None);
        assert!(
            matches!(failed, Err(StorageHostError::RootIo { .. })),
            "{failed:?}"
        );
        drop(writer);
        let mut reader = file_writer(&host, "after-cut-off");
        let left = size(&mut reader, "history.db").expect("the file was created");
        assert!(left <= cut, "{left}");
        reader.finish_read().expect("finish");
    }

    let mut writer = file_writer(&host, "fill");
    save(&mut writer, "history.db", 0, &full).expect("usage is not overcounted");
    writer.commit().expect("commit");
    let mut writer = file_writer(&host, "overflow");
    assert!(
        matches!(
            save(&mut writer, "history.db", full.len() as u64, b"0"),
            Err(StorageHostError::Limit(StorageLimit::RootBytes))
        ),
        "usage is undercounted"
    );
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
    let host = StorageHost::open(root, limits_filled_by(b"kept")).expect("host");
    limit_file_size(Some(4));
    let failed = host.grant(file_request("cut-off"));
    limit_file_size(None);
    assert!(
        matches!(failed, Err(StorageHostError::RootIo { .. })),
        "{failed:?}"
    );
    let mut writer = file_writer(&host, "next");
    save(&mut writer, "history.db", 0, b"kept").expect("write after the cut-off grant");
    writer.commit().expect("commit");
    let mut reader = file_writer(&host, "read");
    assert_eq!(size(&mut reader, "history.db"), Some(4));
    reader.finish_read().expect("finish");
}

#[test]
fn a_folder_cut_off_before_its_lock_is_counted_once() {
    use std::os::unix::fs::DirBuilderExt as _;

    let _turn = SPAWNING.lock();
    let (_temporary, root) = fixture();
    let limits = limits_filled_by(b"kept");
    let host = StorageHost::open(&root, limits.clone()).expect("host");
    let token = host
        .prepare_grant(file_request("name"))
        .expect("prepared")
        .namespace()
        .to_owned();
    drop(host);
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("namespaces").join(token))
        .expect("the folder alone");
    let host = StorageHost::open(&root, limits).expect("reopen");
    let mut writer = file_writer(&host, "next");
    save(&mut writer, "history.db", 0, b"kept").expect("usage is not overcounted");
    writer.commit().expect("commit");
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
        let first = host.grant(file_request("first"));
        setrlimit(Resource::Nofile, ordinary).expect("ordinary limit");
        if first.is_ok() {
            assert!(left_half_made > 1, "{left_half_made}");
            return;
        }
        if !snapshot_tree(&root.join("namespaces")).is_empty() {
            left_half_made += 1;
        }
        let finished = host.grant(file_request("next"));
        assert!(finished.is_ok(), "{spare} spare handles: {finished:?}");
    }
    panic!("the first visit never got enough handles");
}
