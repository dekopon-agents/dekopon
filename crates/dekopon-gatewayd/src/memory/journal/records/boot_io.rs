use super::tests::fixture;
use super::*;
use std::{fs, os::unix::fs::PermissionsExt as _, time::Duration};

const STEM: &str = "reviewer/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn boot(dir: &std::path::Path) -> Result<(Journal, Boot), JournalError> {
    Journal::open_records(
        dir,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        64.try_into().unwrap(),
    )
}

fn running(dir: &std::path::Path) -> std::path::PathBuf {
    let (journal, _boot) = boot(dir).unwrap();
    let mut record = fixture();
    record.summaries[0] = Slot::Running;
    journal.append_record(STEM, &record, Vec::new()).unwrap();
    journal.path(STEM)
}

fn chmod(path: &std::path::Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

#[test]
fn a_journal_that_cannot_be_appended_fails_boot_and_survives_the_next_one() {
    if crate::current_uid() == 0 {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = running(dir.path());
    chmod(&path, 0o400);
    let failed = boot(dir.path());
    chmod(&path, 0o600);
    assert!(matches!(failed, Err(JournalError::Io { .. })));
    assert!(!dir.path().join("loading.marker").exists());
    let (journal, boot) = boot(dir.path()).unwrap();
    assert_eq!(boot.reset, 0);
    assert_eq!(boot.crashed_files, 0);
    assert_eq!(boot.requeued, 1);
    let snapshot = journal.record_snapshot(STEM, true).unwrap().unwrap();
    assert_eq!(snapshot.records.len(), 1);
}

#[test]
fn an_unreadable_journal_fails_boot_and_is_kept() {
    if crate::current_uid() == 0 {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let path = running(dir.path());
    chmod(&path, 0o000);
    let failed = boot(dir.path());
    let kept = path.exists();
    if kept {
        chmod(&path, 0o600);
    }
    assert!(matches!(failed, Err(JournalError::Io { .. })));
    assert!(kept);
    assert!(!dir.path().join("loading.marker").exists());
    let (_journal, boot) = boot(dir.path()).unwrap();
    assert_eq!(boot.reset, 0);
    assert_eq!(boot.crashed_files, 0);
}

#[test]
fn a_partial_boot_append_is_truncated_before_boot_fails() {
    let dir = tempfile::tempdir().unwrap();
    let path = running(dir.path());
    let length = fs::metadata(&path).unwrap().len();
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{\"s\":{")
        .unwrap();
    fail_next_boot_append();
    let failed = boot(dir.path());
    assert!(matches!(failed, Err(JournalError::Io { .. })));
    assert_eq!(fs::metadata(&path).unwrap().len(), length);
    assert!(!dir.path().join("loading.marker").exists());
    let (journal, boot) = boot(dir.path()).unwrap();
    assert_eq!(boot.reset, 0);
    assert_eq!(boot.crashed_files, 0);
    assert_eq!(boot.requeued, 1);
    let snapshot = journal.record_snapshot(STEM, true).unwrap().unwrap();
    assert_eq!(snapshot.records[0].header.summaries[0], Slot::Queued);
}

#[test]
fn an_attachment_with_more_summaries_than_parts_is_reset_at_boot() {
    let dir = tempfile::tempdir().unwrap();
    let (journal, _boot) = boot(dir.path()).unwrap();
    let mut record = fixture();
    record.original = vec![
        Item::User(Kept::new("user", 1024)),
        Item::Asset(1.try_into().unwrap()),
    ];
    let mut summaries = vec![Slot::Queued; usize::from(u8::MAX)];
    summaries.push(Slot::Running);
    let arrived = ArrivedAsset {
        item: 1,
        number: 1.try_into().unwrap(),
        kind: dekopon_core::asset::AssetKind::Image,
        bytes: Some(12),
        summaries,
    };
    journal.append_record(STEM, &record, vec![arrived]).unwrap();
    let path = journal.path(STEM);
    drop(journal);
    let (_journal, boot) = boot(dir.path()).unwrap();
    assert_eq!(boot.reset, 1);
    assert!(boot.tasks.is_empty());
    assert!(!path.exists());
    assert!(!dir.path().join("loading.marker").exists());
}
