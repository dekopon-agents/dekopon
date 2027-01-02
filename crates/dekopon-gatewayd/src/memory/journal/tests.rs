use parking_lot::Mutex;
use std::{
    num::{NonZeroU8, NonZeroU32},
    os::unix::fs::{FileExt as _, MetadataExt as _, PermissionsExt as _},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize},
    },
    time::Instant,
};

use dekopon_agent::{
    memory::Kept,
    memory_tools::{MemoryRead, MemoryRefusal, MemoryTools as _, Rung},
    prompt::HistoryLimits,
};
use dekopon_model::{
    model::{Backend, ModelKey, ModelMessage},
    text::Text,
};
use serde_json::json;

use super::*;
use crate::{
    asset::{AssetAccess, AssetFence, AssetStore},
    config::MemoryLevel,
    conversation::ConversationKey,
    memory::{
        project::{ProjectionInput, project},
        record::{ChoiceLine, PinLine, SlotLine, Subject, SummaryError, SummaryFailure},
    },
    tests::{captured, journal_lines, journal_records, message_text},
};
use tools::Admission;

const RETENTION: Duration = Duration::from_secs(3600);
const STEM: &str = "reviewer/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn grant() -> GrantDigest {
    GrantDigest::of(&["probe.read".to_owned()])
}

fn window() -> MemoryWindow {
    MemoryWindow {
        level: MemoryLevel::Thread,
        idle_timeout: Duration::from_secs(300),
        limits: HistoryLimits {
            max_turns: 8,
            max_bytes: 64 * 1024,
        },
        forget_after: RETENTION,
    }
}

fn open(dir: &Path) -> Journal {
    Journal::open(dir, RETENTION).unwrap()
}

fn plan(parts: usize) -> SummaryPlan {
    SummaryPlan {
        claim: None,
        model: "summary".to_owned(),
        parts: vec![NonZeroU32::new(8).unwrap(); parts],
        max_input_bytes: NonZeroU32::new(128 * 1024).unwrap(),
    }
}

fn append_turn(
    journal: &Journal,
    stem: &str,
    at: SystemTime,
    turn: &CapturedTurn,
    plan: Option<SummaryPlan>,
) -> RecordId {
    journal
        .append(
            stem,
            &Entry {
                at,
                grant: &grant(),
                captured: turn,
                room_message: None,
                plan,
                attachments: Default::default(),
                arrivals: &[],
                inventory: &[],
                next_asset_id: 1,
            },
        )
        .unwrap()
        .expect("within the agent cap")
        .id
}

fn append_user(journal: &Journal, stem: &str, at: SystemTime, user: &str) -> RecordId {
    append_turn(journal, stem, at, &captured(user, Some("answer")), None)
}

fn slot(record: RecordId, part: u8, slot: Slot) -> SlotLine {
    SlotLine {
        at_ms: 1,
        record,
        part: NonZeroU8::new(part).unwrap(),
        slot,
        subject: Subject::Record,
    }
}

fn pin(record: RecordId, rung: Option<Rung>) -> PinLine {
    PinLine {
        at_ms: 1,
        record,
        pin: rung,
        subject: Subject::Record,
    }
}

fn tools_for(journal: &Arc<Journal>, grant: GrantDigest) -> JournalMemoryTools {
    JournalMemoryTools::new(
        journal,
        STEM.to_owned(),
        Admission {
            audience: Audience::Grant(grant),
            horizon_ms: 0,
        },
    )
}

fn persist_pins(journal: &Journal, tools: JournalMemoryTools) {
    for (turn, line) in tools.take_pins() {
        assert!(journal.write_pin_for(STEM, line, turn).unwrap());
    }
}

fn recalled_pins(journal: &Journal) -> Vec<Option<Rung>> {
    journal
        .recall(STEM, &Audience::Grant(grant()), window(), SystemTime::now())
        .unwrap()
        .snapshot
        .unwrap()
        .records
        .iter()
        .map(|head| head.header.pin)
        .collect()
}

fn users(path: &Path) -> Vec<String> {
    journal_records(path)
        .iter()
        .map(|(_, body)| body[0]["user"]["text"].as_str().unwrap().to_owned())
        .collect()
}

fn side_records(path: &Path) -> Vec<u64> {
    journal_lines(path)
        .iter()
        .filter_map(|line| ["s", "p", "c"].iter().find_map(|tag| line.get(*tag)))
        .map(|side| side["record"].as_u64().unwrap())
        .collect()
}

fn header_ids(path: &Path) -> Vec<u64> {
    journal_records(path)
        .iter()
        .map(|(header, _)| header["id"].as_u64().unwrap())
        .collect()
}

fn leave_tail(path: &Path, bytes: &[u8]) {
    OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

#[test]
fn boot_keeps_complete_turns_and_pins_before_an_interrupted_write() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    append_user(&journal, STEM, now, "first");
    let second = append_user(&journal, STEM, now, "second");
    journal
        .write_pin(STEM, pin(second, Some(Rung::Native)))
        .unwrap();
    let path = journal.path(STEM);
    let before = fs::read(&path).unwrap();
    let inode = fs::metadata(&path).unwrap().ino();
    drop(journal);
    for tail in [
        b"{".as_slice(),
        b"{\"b\":[\"text",
        b"{\"b\":[]}\n",
        b"{\"b\":[]}\n{\"h\":{",
        b"{\"s\":{",
    ] {
        leave_tail(&path, tail);
        let (capture, _guard) = crate::tests::capture_spans();
        let (journal, boot) = Journal::boot(
            dir.path(),
            Limits::of_age(RETENTION),
            RETENTION,
            NonZeroUsize::MIN,
            now,
        )
        .unwrap();
        assert_eq!(boot.reset, 0, "{tail:?}");
        assert!(
            capture
                .events_where("dekopon_gatewayd", &[("message", "gateway.journal.reset")])
                .is_empty()
        );
        let warnings = capture.events_where(
            "dekopon_gatewayd",
            &[("message", "gateway.journal.tail.truncated")],
        );
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].field("error.type"), Some("incomplete-record"));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
        assert_eq!(recalled_pins(&journal), [None, Some(Rung::Native)]);
    }
}

#[test]
fn a_stop_notice_is_recalled_after_a_reopen_until_it_expires_and_only_for_its_audience() {
    use dekopon_agent::arrival::PreviousTurn;
    let now = SystemTime::now();
    for notice in [
        PreviousTurn::Stopped {
            reason: "cancelled".into(),
        },
        PreviousTurn::StoppedPartway {
            rest: true,
            reason: "cancelled".into(),
        },
        PreviousTurn::Refused {
            rest: false,
            said: "refused".into(),
        },
        PreviousTurn::UndeliveredFiles(dekopon_agent::arrival::UndeliveredFiles {
            failed: Vec::new(),
            unconfirmed: vec!["asset-1.pdf (chat-asset:1)".into()],
        }),
        PreviousTurn::TimedOut,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let journal = open(dir.path());
        let entry = Entry {
            at: now,
            grant: &grant(),
            captured: &captured("stopped", None),
            room_message: None,
            plan: None,
            attachments: Default::default(),
            arrivals: &[],
            inventory: &[],
            next_asset_id: 1,
        };
        journal
            .append_turn(STEM, Vec::new(), Some(notice), Vec::new(), &entry)
            .unwrap()
            .unwrap();
        drop(journal);
        let journal = open(dir.path());
        let recall = |at, grant| {
            journal
                .recall(STEM, &Audience::Grant(grant), window(), at)
                .unwrap()
        };
        assert!(recall(now, grant()).next_notice.is_some());
        assert!(recall(now, GrantDigest::of(&[])).next_notice.is_none());
        assert!(
            recall(now + RETENTION + Duration::from_secs(1), grant())
                .next_notice
                .is_none()
        );
    }
}

#[test]
fn a_notice_commits_with_its_turn_across_a_torn_header_and_an_append_retry() {
    use dekopon_agent::arrival::PreviousTurn;

    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    append_user(&journal, STEM, now, "first");
    let entry = Entry {
        at: now,
        grant: &grant(),
        captured: &captured("second", None),
        room_message: None,
        plan: None,
        attachments: Default::default(),
        arrivals: &[],
        inventory: &[],
        next_asset_id: 1,
    };
    let append = |journal: &Journal| {
        journal.append_turn(
            STEM,
            Vec::new(),
            Some(PreviousTurn::Unconfirmed {
                rest: true,
                said: "response".into(),
            }),
            Vec::new(),
            &entry,
        )
    };
    let path = journal.path(STEM);
    journal.fail_next_append();
    assert!(matches!(
        append(&journal),
        Err(AppendError::Lost(JournalError::Io {
            kind: io::ErrorKind::StorageFull
        }))
    ));
    assert_eq!(users(&path), ["first"]);
    append(&journal).unwrap().unwrap();
    let bytes = fs::read(&path).unwrap();
    drop(journal);
    let header = bytes.iter().rposition(|b| *b == b'\n').unwrap();
    let body = bytes[..header].iter().rposition(|b| *b == b'\n').unwrap();
    for cut in [body + 1, header] {
        fs::write(&path, &bytes[..cut]).unwrap();
        let recovered = open(dir.path());
        assert_eq!(users(&path), ["first"]);
        append(&recovered).unwrap().unwrap();
        drop(recovered);
        let reopened = open(dir.path());
        let snapshot = reopened.record_snapshot(STEM, true).unwrap().unwrap();
        assert_eq!(users(&path), ["first", "second"]);
        assert!(snapshot.records[0].header.next_notice.is_none());
        assert!(matches!(&snapshot.records[1].header.next_notice,
            Some(PreviousTurn::Unconfirmed { rest: true, said }) if said == "response"));
    }
}

#[test]
fn the_next_writer_discards_only_the_unfinished_tail() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    let first = append_user(&journal, STEM, now, "first");
    let path = journal.path(STEM);
    leave_tail(&path, b"{\"b\":[]}\n{\"h\":");
    assert!(
        journal
            .write_pin(STEM, pin(first, Some(Rung::Native)))
            .unwrap()
    );
    leave_tail(&path, b"{\"p\":{");
    append_user(&journal, STEM, now, "second");
    leave_tail(&path, b"{\"b\":[]}\n");
    journal.maintain(STEM, now, 1, &mut |_| {});
    assert_eq!(recalled_pins(&journal), [Some(Rung::Native), None]);
    assert_eq!(users(&path), ["first", "second"]);
    assert_eq!(header_ids(&path), [1, 2]);
}

#[test]
fn an_interrupted_write_in_another_chat_does_not_cost_a_turn_at_the_agent_cap() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    let now = SystemTime::now();
    let other = format!("reviewer/room-{}", "a".repeat(64));
    append_user(&journal, STEM, now - Duration::from_secs(1), "older");
    append_user(&journal, &other, now, "newer");
    let path = journal.path(&other);
    journal.max_bytes_per_agent =
        fs::metadata(journal.path(STEM)).unwrap().len() + fs::metadata(&path).unwrap().len();
    leave_tail(&path, b"{\"b\":[");
    journal.maintain(STEM, now, 1, &mut |_| {});
    assert_eq!(users(&journal.path(STEM)), ["older"]);
    assert_eq!(users(&path), ["newer"]);
}

#[test]
fn boot_resets_a_damaged_middle_even_with_a_torn_tail() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    append_user(&journal, STEM, now, "first");
    let path = journal.path(STEM);
    let middle = fs::metadata(&path).unwrap().len();
    append_user(&journal, STEM, now, "second");
    append_user(&journal, STEM, now, "third");
    File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all_at(b"!", middle)
        .unwrap();
    leave_tail(&path, b"{\"b\":[");
    drop(journal);
    let (_, boot) = Journal::boot(
        dir.path(),
        Limits::of_age(RETENTION),
        RETENTION,
        NonZeroUsize::MIN,
        now,
    )
    .unwrap();
    assert_eq!(boot.reset, 1);
    assert!(!path.exists());
}

fn assert_reset(
    capture: &dekopon_test_support::CaptureLayer,
    path: &Path,
    bytes: u64,
    reason: &str,
    kind: Option<&str>,
) {
    let events = capture.events_where("dekopon_gatewayd", &[("message", "gateway.journal.reset")]);
    let [
        dekopon_test_support::Record::Event {
            level: "WARN",
            fields,
            ..
        },
    ] = events.as_slice()
    else {
        panic!("expected one reset warning, got {events:?}");
    };
    assert_eq!(fields.get("agent"), Some("reviewer"));
    assert_eq!(fields.get("file.name"), path.file_name().unwrap().to_str());
    assert_eq!(fields.get("file.size"), Some(bytes.to_string().as_str()));
    assert_eq!(fields.get("error.type"), Some(reason));
    assert_eq!(fields.get("memory.unknown_kind"), kind);
    assert_eq!(fields.values().count(), 5 + usize::from(kind.is_some()));
    assert!(!capture.events_text().contains("private chat text"));
}

fn replace_field(path: &Path, field: serde_json::Value) -> u64 {
    let data = fs::read_to_string(path).unwrap();
    let (body, header) = data.split_once('\n').unwrap();
    let mut line: serde_json::Value = serde_json::from_str(header).unwrap();
    line["h"]["spans"][0]["field"] = field;
    let changed = format!("{body}\n{line}\n");
    fs::write(path, &changed).unwrap();
    changed.len() as u64
}

#[tokio::test]
async fn boot_names_the_unknown_field_and_the_chat_can_start_again() {
    use crate::tests::{
        ModelScript, RecordingDriver, answer, capture_spans, journal_route, journaled_runner,
        listings, message, run_settled, stub_broker, temporary,
    };
    let dir = temporary();
    let journal = open(dir.path());
    let route = journal_route();
    let inbound = message("new question");
    let stem = ConversationKey::of(
        &route.agent,
        &route.transport,
        &inbound.conversation,
        Some(inbound.state_owner()),
    )
    .journal_stem();
    let now = SystemTime::now();
    append_user(&journal, &stem, now, "private chat text");
    append_user(&journal, STEM, now, "untouched");
    let path = journal.path(&stem);
    let other = journal.path(STEM);
    let before = fs::read(&other).unwrap();
    drop(journal);
    let bytes = replace_field(&path, json!({"Hologram": {}}));
    let broker_dir = temporary();
    let (broker, _) = stub_broker(broker_dir.path(), listings(1, &["cli-probe.upper"])).await;
    let models = ModelScript::new([answer("new answer")]);
    let (capture, _guard) = capture_spans();
    let runner = journaled_runner(broker, Arc::new(models), dir.path());
    assert!(!path.exists());
    assert_eq!(fs::read(&other).unwrap(), before);
    assert_reset(&capture, &path, bytes, "newer_format", Some("Hologram"));

    let driver = Arc::new(RecordingDriver::default());
    run_settled(
        runner,
        route,
        inbound,
        Arc::clone(&driver) as Arc<dyn crate::transport::ChatDriver>,
    )
    .await;
    assert_eq!(driver.replies(), ["new answer"]);
    let records = journal_records(&path);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].0["id"], 1);
    let body = records[0].1.as_array().unwrap();
    assert!(
        body.iter().any(|item| item["user"]["text"]
            .as_str()
            .is_some_and(|text| text.contains("new question"))),
        "{body:?}"
    );
    assert_eq!(body.last().unwrap()["assistant"]["text"], "new answer");
}

#[test]
fn boot_names_an_unknown_line_tag_even_when_the_file_has_expired() {
    for age in [Duration::ZERO, RETENTION + Duration::from_secs(1)] {
        let dir = tempfile::tempdir().unwrap();
        let journal = open(dir.path());
        append_user(&journal, STEM, SystemTime::now(), "private chat text");
        let path = journal.path(STEM);
        leave_tail(&path, b"{\"x\":{\"record\":1}}\n");
        let bytes = fs::metadata(&path).unwrap().len();
        drop(journal);
        let (capture, _guard) = crate::tests::capture_spans();
        let (_, boot) = Journal::boot(
            dir.path(),
            Limits::of_age(RETENTION),
            RETENTION,
            NonZeroUsize::MIN,
            SystemTime::now() + age,
        )
        .unwrap();
        assert!(!path.exists());
        assert_reset(&capture, &path, bytes, "newer_format", Some("x"));
        assert_eq!(boot.reset, 1);
    }
}

#[test]
fn recall_names_an_unknown_line_tag_when_the_history_is_reset() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    append_user(&journal, STEM, now, "private chat text");
    let path = journal.path(STEM);
    leave_tail(&path, b"{\"x\":{\"record\":1}}\n");
    let bytes = fs::metadata(&path).unwrap().len();
    let (capture, _guard) = crate::tests::capture_spans();
    let Err(RecallFailure::Corrupt(corrupt)) =
        journal.recall(STEM, &Audience::Grant(grant()), window(), now)
    else {
        panic!("expected an unreadable journal");
    };
    journal.reset(corrupt);
    assert!(!path.exists());
    assert_reset(&capture, &path, bytes, "newer_format", Some("x"));
}

#[test]
fn the_agent_cap_reports_only_the_unreadable_room_it_removes() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    let now = SystemTime::now();
    let room = format!("reviewer/room-{}", "b".repeat(64));
    append_user(&journal, STEM, now, "retained");
    append_user(&journal, &room, now, "private chat text");
    let path = journal.path(&room);
    let bytes = replace_field(&path, json!({"Hologram": {}}));
    journal.max_bytes_per_agent = fs::metadata(journal.path(STEM)).unwrap().len();
    let (capture, _guard) = crate::tests::capture_spans();
    journal.maintain(STEM, now, 1, &mut |_| {});
    assert!(!path.exists());
    assert_eq!(users(&journal.path(STEM)), ["retained"]);
    assert_reset(&capture, &path, bytes, "newer_format", Some("Hologram"));
}

#[test]
fn readers_and_writers_report_the_same_reset_only_when_they_delete() {
    let resets: &[fn(&Journal)] = &[
        |journal| {
            assert_eq!(
                journal.load_summary_tasks(NonZeroUsize::MIN).unwrap().reset,
                1
            );
        },
        |journal| journal.maintain(STEM, SystemTime::now(), 1, &mut |_| {}),
        |journal| {
            journal
                .expire(SystemTime::now() + RETENTION + Duration::from_secs(1))
                .unwrap();
        },
        |journal| {
            append_user(journal, STEM, SystemTime::now(), "replacement");
            assert_eq!(users(&journal.path(STEM)), ["replacement"]);
        },
        |journal| {
            let from = format!("reviewer/room-{}", "c".repeat(64));
            append_user(journal, &from, SystemTime::now(), "source");
            journal.adopt(&from, STEM, |_| true, &mut |_| {}).unwrap();
        },
        |journal| {
            let read = || match journal.recall(
                STEM,
                &Audience::Grant(grant()),
                window(),
                SystemTime::now(),
            ) {
                Err(RecallFailure::Corrupt(corrupt)) => corrupt,
                _ => panic!("expected an unreadable journal"),
            };
            let first = read();
            let second = read();
            journal.reset(first);
            journal.reset(second);
        },
    ];
    for reset in resets {
        let dir = tempfile::tempdir().unwrap();
        let journal = open(dir.path());
        append_user(&journal, STEM, SystemTime::now(), "private chat text");
        let path = journal.path(STEM);
        let bytes = replace_field(&path, json!({"Hologram": {"text": "private chat text"}}));
        let (capture, _guard) = crate::tests::capture_spans();
        reset(&journal);
        assert_reset(&capture, &path, bytes, "newer_format", Some("Hologram"));
    }
}

#[test]
fn a_damaged_field_never_supplies_chat_text_as_a_kind() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let path = journal.path(STEM);
    for field in [
        json!({"private chat text": {}}),
        json!({"User": {"original_bytes": "private chat text"}}),
    ] {
        append_user(&journal, STEM, SystemTime::now(), "private chat text");
        let bytes = replace_field(&path, field);
        let (capture, _guard) = crate::tests::capture_spans();
        journal.load_summary_tasks(NonZeroUsize::MIN).unwrap();
        assert!(!path.exists());
        assert_reset(&capture, &path, bytes, "damaged", None);
    }
}

#[test]
fn boot_resets_only_the_damaged_chat_with_or_without_a_leftover_loading_marker() {
    let other = "reviewer/".to_owned() + &"e".repeat(64);
    for marked in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let journal = open(dir.path());
        let now = SystemTime::now();
        append_user(&journal, STEM, now, "private chat text");
        append_user(&journal, &other, now, "good");
        let (damaged, good) = (journal.path(STEM), journal.path(&other));
        drop(journal);
        leave_tail(&damaged, b"{\"b\":[]}\n{\"h\":{\n");
        let bytes = fs::metadata(&damaged).unwrap().len();
        let (capture, _guard) = crate::tests::capture_spans();
        if marked {
            fs::write(dir.path().join("loading.marker"), STEM).unwrap();
        }
        let (_journal, boot) = Journal::boot(
            dir.path(),
            Limits::of_age(RETENTION),
            RETENTION,
            NonZeroUsize::MIN,
            now,
        )
        .unwrap();
        assert_eq!(boot.reset, 1, "marked: {marked}");
        assert!(!damaged.exists(), "marked: {marked}");
        assert_reset(&capture, &damaged, bytes, "damaged", None);
        assert_eq!(users(&good), ["good"], "marked: {marked}");
    }
}

#[test]
fn an_unlocked_reader_never_resets_a_journal() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let first = append_user(&journal, STEM, SystemTime::now(), "first");
    let done = AtomicBool::new(false);
    let reads = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            while !done.load(Ordering::Acquire) {
                let lookup = journal.record_lookup(STEM, first).unwrap().unwrap();
                assert_eq!(lookup.records[0].header.id, first);
                let recalled = journal
                    .recall(STEM, &Audience::Grant(grant()), window(), SystemTime::now())
                    .unwrap();
                assert_eq!(recalled.snapshot.unwrap().records[0].header.id, first);
                reads.fetch_add(1, Ordering::Relaxed);
            }
        });
        for _ in 0..4 {
            append_user(&journal, STEM, SystemTime::now(), &"x".repeat(256 * 1024));
        }
        done.store(true, Ordering::Release);
        reader.join().unwrap();
    });
    assert!(reads.load(Ordering::Relaxed) > 0);
    let snapshot = journal.record_snapshot(STEM, true).unwrap().unwrap();
    assert_eq!(
        snapshot
            .records
            .iter()
            .map(|head| head.header.id.0.get())
            .collect::<Vec<_>>(),
        [1, 2, 3, 4, 5]
    );
}

#[test]
fn an_unlocked_reader_keeps_its_snapshot_across_maintain() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = Arc::new(open(dir.path()));
    let now = SystemTime::now();
    append_user(&journal, STEM, now - Duration::from_secs(1), "evicted turn");
    let kept = append_user(&journal, STEM, now, "kept turn");
    let path = journal.path(STEM);
    let inode = fs::metadata(&path).unwrap().ino();
    let snapshot = journal
        .recall(STEM, &Audience::Grant(grant()), window(), now)
        .unwrap()
        .snapshot
        .unwrap();
    let model = ModelKey::new(Backend::OpenAiCompatible, "model");
    let projected = project(&ProjectionInput {
        thread_reader: None,
        projection: crate::config::memory::JournalProjection::Ladder,
        file: &snapshot.file,
        records: &snapshot.records,
        prior: &[],
        hot_turns: 8,
        max_turns: 8,
        max_bytes: 64 * 1024,
        model: &model,
        assets: None,
    })
    .unwrap();
    let before: Vec<_> = projected.messages.iter().map(message_text).collect();
    assert!(before.iter().any(|(_, text)| text.contains("evicted turn")));
    std::thread::scope(|scope| {
        let guard = journal.hold_io_for_test();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let reader = &journal;
        let worker = scope.spawn(move || {
            let recalled = reader
                .recall(STEM, &Audience::Grant(grant()), window(), now)
                .is_ok();
            let headers = reader.record_snapshot(STEM, true).is_ok();
            let read = tools_for(reader, grant()).read(
                dekopon_agent::memory_tools::Target::Record(kept.0.get()),
                "native",
                None,
            );
            tx.send((recalled, headers, read)).unwrap();
        });
        let result = rx.recv_timeout(Duration::from_secs(3));
        drop(guard);
        worker.join().unwrap();
        let (recalled, headers, read) = result.expect("readers never wait on the writer lock");
        assert!(recalled && headers);
        assert!(matches!(read.unwrap(), MemoryRead::Replay(text) if text.contains("kept turn")));
    });
    let len = fs::metadata(&path).unwrap().len();
    Arc::get_mut(&mut journal)
        .unwrap()
        .agent_bytes
        .insert("reviewer".to_owned(), len - 1);
    journal.maintain(STEM, now, 1, &mut |_| {});
    assert_ne!(fs::metadata(&path).unwrap().ino(), inode);
    let after: Vec<_> = projected.messages.iter().map(message_text).collect();
    assert_eq!(after, before);
    let fresh = journal
        .recall(STEM, &Audience::Grant(grant()), window(), now)
        .unwrap()
        .snapshot
        .unwrap();
    assert_eq!(
        fresh
            .records
            .iter()
            .map(|head| head.header.id)
            .collect::<Vec<_>>(),
        [kept]
    );
}

#[test]
fn an_evicted_record_leaves_no_side_lines() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    let now = SystemTime::now();
    let swept = append_turn(
        &journal,
        STEM,
        now - 2 * RETENTION,
        &captured("swept", None),
        Some(plan(2)),
    );
    let evicted = append_turn(
        &journal,
        STEM,
        now - Duration::from_secs(1),
        &captured("evicted", None),
        Some(plan(2)),
    );
    let kept = append_user(&journal, STEM, now, "kept");
    for record in [swept, evicted] {
        assert!(
            journal
                .write_slot(STEM, slot(record, 1, Slot::Generated("part".to_owned())))
                .unwrap()
        );
        assert!(
            journal
                .write_slot(
                    STEM,
                    SlotLine {
                        subject: Subject::Asset(1.try_into().unwrap()),
                        ..slot(record, 1, Slot::Running)
                    }
                )
                .unwrap()
        );
        assert!(
            journal
                .write_pin(STEM, pin(record, Some(Rung::Metadata)))
                .unwrap()
        );
        assert!(
            journal
                .write_choice(
                    STEM,
                    ChoiceLine {
                        at_ms: 1,
                        record,
                        choice: Rung::Native,
                    }
                )
                .unwrap()
        );
    }
    assert!(
        journal
            .write_pin(STEM, pin(kept, Some(Rung::Native)))
            .unwrap()
    );
    let path = journal.path(STEM);
    journal.maintain(STEM, now, 1, &mut |_| {});
    assert_eq!(header_ids(&path), [evicted.0.get(), kept.0.get()]);
    assert!(!side_records(&path).contains(&swept.0.get()));
    assert!(side_records(&path).contains(&evicted.0.get()));
    let len = fs::metadata(&path).unwrap().len();
    journal.agent_bytes.insert("reviewer".to_owned(), len - 1);
    journal.maintain(STEM, now, 1, &mut |_| {});
    assert_eq!(header_ids(&path), [kept.0.get()]);
    assert!(side_records(&path).is_empty());
    assert_eq!(recalled_pins(&journal), [Some(Rung::Native)]);
}

#[test]
fn no_reader_decodes_a_body() {
    records::DECODED_BYTES.set(0);
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    let now = SystemTime::now();
    let large = captured(&"x".repeat(2 * 1024 * 1024), None);
    let mut ids = Vec::new();
    for at in [
        now - 2 * RETENTION,
        now - Duration::from_secs(2),
        now - Duration::from_secs(1),
        now,
    ] {
        let record = append_turn(&journal, STEM, at, &large, Some(plan(2)));
        assert!(
            journal
                .write_slot(
                    STEM,
                    slot(record, 1, Slot::Generated("part one".to_owned()))
                )
                .unwrap()
        );
        assert!(
            journal
                .write_choice(
                    STEM,
                    ChoiceLine {
                        at_ms: 1,
                        record,
                        choice: Rung::Summary(NonZeroU8::MIN),
                    }
                )
                .unwrap()
        );
        assert!(
            journal
                .write_pin(STEM, pin(record, Some(Rung::Metadata)))
                .unwrap()
        );
        ids.push(record);
    }
    journal.maintain(STEM, now, 1, &mut |_| {});
    let bodies = |journal: &Journal| -> Vec<(RecordId, Vec<u8>)> {
        let snapshot = journal.record_snapshot(STEM, true).unwrap().unwrap();
        snapshot
            .records
            .iter()
            .map(|head| {
                let mut body = vec![0; usize::try_from(head.header.body_len).unwrap()];
                snapshot
                    .file
                    .read_exact_at(&mut body, head.body_at)
                    .unwrap();
                (head.header.id, body)
            })
            .collect()
    };
    let swept = bodies(&journal);
    assert_eq!(swept.len(), 3);
    let len = fs::metadata(journal.path(STEM)).unwrap().len();
    journal.agent_bytes.insert("reviewer".to_owned(), len - 1);
    journal.maintain(STEM, now, 1, &mut |_| {});
    let capped = bodies(&journal);
    assert_eq!(capped.as_slice(), &swept[1..]);
    drop(journal);
    let journal = Arc::new(open(dir.path()));
    let recalled = journal
        .recall(STEM, &Audience::Grant(grant()), window(), now)
        .unwrap()
        .snapshot
        .unwrap();
    assert_eq!(
        recalled
            .records
            .iter()
            .map(|head| head.header.id)
            .collect::<Vec<_>>(),
        ids[2..]
    );
    for head in &recalled.records {
        assert_eq!(
            head.header.summaries[0],
            Slot::Generated("part one".to_owned())
        );
        assert_eq!(head.header.choice, Some(Rung::Summary(NonZeroU8::MIN)));
        assert_eq!(head.header.pin, Some(Rung::Metadata));
    }
    let tools = tools_for(&journal, grant());
    assert!(
        tools
            .read(
                dekopon_agent::memory_tools::Target::Record(ids[3].0.get()),
                "metadata",
                None
            )
            .is_ok()
    );
    tools
        .set_pin(
            dekopon_agent::memory_tools::Target::Record(ids[3].0.get()),
            "native",
        )
        .unwrap();
    persist_pins(&journal, tools);
    assert_eq!(bodies(&journal), capped);
    let decoded = records::DECODED_BYTES.get();
    assert!(decoded < 256 * 1024, "decoded {decoded} bytes");
}

#[test]
fn pin_ids_map_to_rungs() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Arc::new(open(dir.path()));
    let now = SystemTime::now();
    let other = append_user(&journal, STEM, now - Duration::from_secs(1), "other");
    let record = append_turn(
        &journal,
        STEM,
        now,
        &captured("the original", Some("its answer")),
        Some(plan(2)),
    );
    for (part, text) in [(1, "part one text"), (2, "part two text")] {
        assert!(
            journal
                .write_slot(STEM, slot(record, part, Slot::Generated(text.to_owned())))
                .unwrap()
        );
    }
    let id = record.0.get();
    let tools = tools_for(&journal, grant());
    assert_eq!(
        tools
            .read(
                dekopon_agent::memory_tools::Target::Record(id),
                "summary-2",
                None
            )
            .unwrap(),
        MemoryRead::Replay("part two text".into())
    );
    assert!(matches!(
        tools.read(dekopon_agent::memory_tools::Target::Record(id), "summary two", None),
        Err(MemoryRefusal::UnknownRepresentation { available })
            if available == [
                Rung::Native,
                Rung::Summary(NonZeroU8::new(1).unwrap()),
                Rung::Summary(NonZeroU8::new(2).unwrap()),
                Rung::Metadata,
            ]
    ));
    tools
        .set_pin(dekopon_agent::memory_tools::Target::Record(id), "summary-2")
        .unwrap();
    tools
        .set_pin(
            dekopon_agent::memory_tools::Target::Record(other.0.get()),
            "native",
        )
        .unwrap();
    persist_pins(&journal, tools);
    assert_eq!(
        recalled_pins(&journal),
        [
            Some(Rung::Native),
            Some(Rung::Summary(NonZeroU8::new(2).unwrap()))
        ]
    );
    let tools = tools_for(&journal, grant());
    tools
        .set_pin(dekopon_agent::memory_tools::Target::Record(id), "metadata")
        .unwrap();
    persist_pins(&journal, tools);
    assert_eq!(
        recalled_pins(&journal),
        [Some(Rung::Native), Some(Rung::Metadata)]
    );
    let tools = tools_for(&journal, grant());
    tools.clear_pin(None).unwrap();
    persist_pins(&journal, tools);
    journal.rewrite_records(STEM, |_| true).unwrap();
    assert_eq!(recalled_pins(&journal), [None, None]);
}

#[test]
fn a_full_summary_read_reserves_room_for_attribution_and_guidance() {
    use crate::asset::{MemoryAssets, NativeInputs};
    use crate::memory::engine::tests::assets::World;
    use crate::session::quotes::REMINDER;
    use dekopon_agent::memory::{Item, Quote, Unregistered};
    use dekopon_agent::memory_tools::Target;

    let world = World::new();
    let mut record = records::tests::fixture();
    let by = Unregistered {
        source: "GitHub comment on issue 17".into(),
        speaker: "Nemi".into(),
    };
    let number = AssetNumber::try_from(1).unwrap();
    record.original.push(Item::Quote(Quote {
        by: by.clone(),
        words: json!("Nine").to_string(),
    }));
    record.original.push(Item::Asset(number));
    let summary = format!("skipHEAD{}TAILstop", "🛳".repeat(4092));
    let caption = summary.replace("HEAD", "FILE");
    record.summaries[0] = Slot::Generated(summary.clone());
    let asset = ArrivedAsset {
        item: 2,
        number,
        kind: AssetKind::Image,
        bytes: Some(12),
        summaries: vec![Slot::Generated(caption.clone())],
    };
    world
        .journal
        .append_record(STEM, &record, vec![asset])
        .unwrap();

    let id = Target::Record(record.id.0.get());
    for (target, part, range) in [
        (id, &summary, Some((0, 16384))),
        (id, &summary, Some((4, 16380))),
        (id, &summary, None),
        (Target::Asset(number), &caption, None),
    ] {
        let tools = tools_for(&world.journal, record.grant.clone()).with_assets(MemoryAssets {
            store: Arc::clone(&world.store),
            access: world.access.clone(),
            native_inputs: NativeInputs::ALL,
        });
        let read = |range| {
            let MemoryRead::Quoted(page) = tools.read(target, "summary-1", range).unwrap() else {
                panic!("missing attribution")
            };
            assert!(page.len() <= 16384);
            assert!(page.contains("Generated account of mixed material"));
            assert!(page.contains(&by.header()));
            page
        };
        let first = read(range);
        assert!(first.starts_with(REMINDER));
        let (header, prefix) = first.split_once(&format!("{}\n", by.header())).unwrap();
        let next = header
            .lines()
            .find_map(|line| {
                line.strip_prefix(&format!(
                    "[gateway: To continue, run record read {target} summary-1 --range "
                ))
                .and_then(|range| range.strip_suffix(".]"))
            })
            .expect("missing continuation");
        let (from, to) = next.split_once(' ').unwrap();
        let (from, to) = (from.parse::<u64>().unwrap(), to.parse::<u64>().unwrap());
        let (start, end) = range.unwrap_or((0, part.len() as u64));
        assert_eq!((from, to), (start + prefix.len() as u64, end));
        assert!(prefix.ends_with('🛳'));
        let last = read(Some((from, to)));
        assert!(!last.contains(REMINDER));
        assert!(!last.contains("record read"));
        let (_, suffix) = last.split_once(&format!("{}\n", by.header())).unwrap();
        assert_eq!(
            format!("{prefix}{suffix}"),
            part[start as usize..end as usize]
        );
    }
}

#[test]
fn a_summary_read_refuses_to_drop_attribution_when_no_character_fits() {
    use dekopon_agent::memory::{Quote, Unregistered};
    use dekopon_agent::memory_tools::Target;

    let dir = tempfile::tempdir().unwrap();
    let journal = Arc::new(open(dir.path()));
    let tools = tools_for(&journal, grant());
    let add = |speaker: String| {
        let mut turn = captured("question", None);
        turn.original.push(Item::Quote(Quote {
            by: Unregistered {
                source: "issue 17".into(),
                speaker,
            },
            words: json!("Nine").to_string(),
        }));
        let record = append_turn(&journal, STEM, SystemTime::now(), &turn, Some(plan(1)));
        assert!(
            journal
                .write_slot(STEM, slot(record, 1, Slot::Generated("🛳".into())))
                .unwrap()
        );
        record.0.get()
    };
    let short = Target::Record(add("Nemi".into()));
    let MemoryRead::Quoted(page) = tools_for(&journal, grant())
        .read(short, "summary-1", None)
        .unwrap()
    else {
        panic!("missing short summary")
    };
    assert!(page.starts_with(crate::session::quotes::REMINDER));
    assert!(page.ends_with("\n🛳"));
    assert!(!page.contains("record read"));

    let exact = 16384 - page.len() + "Nemi".len();
    for width in [exact + 1, 16384] {
        assert!(matches!(
            tools.read(Target::Record(add("x".repeat(width))), "summary-1", None),
            Err(dekopon_agent::memory_tools::MemoryRefusal::SummaryAttributionTooLarge)
        ));
    }
    assert_eq!(
        tools.read(short, "summary-1", None).unwrap(),
        MemoryRead::Quoted(page)
    );
}

#[test]
fn a_summary_that_is_not_generated_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Arc::new(open(dir.path()));
    let now = SystemTime::now();
    let record = append_turn(
        &journal,
        STEM,
        now,
        &captured("original canary", None),
        Some(plan(1)),
    );
    let id = record.0.get();
    let tools = tools_for(&journal, grant());
    for state in [
        Slot::Error(SummaryError {
            kind: SummaryFailure::Refused,
            detail: "detail canary".to_owned(),
        }),
        Slot::Queued,
        Slot::Running,
    ] {
        assert!(journal.write_slot(STEM, slot(record, 1, state)).unwrap());
        for refusal in [
            tools
                .read(
                    dekopon_agent::memory_tools::Target::Record(id),
                    "summary-1",
                    None,
                )
                .unwrap_err(),
            tools
                .set_pin(dekopon_agent::memory_tools::Target::Record(id), "summary-1")
                .unwrap_err(),
        ] {
            let shown = refusal.to_string();
            assert!(!shown.contains("canary"), "{shown}");
            assert!(matches!(
                refusal,
                MemoryRefusal::RepresentationUnavailable { available }
                    if available == [Rung::Native, Rung::Metadata]
            ));
        }
    }
    assert!(tools.take_pins().is_empty());
    let tools = tools_for(&journal, grant());
    assert!(matches!(
        tools.read(
            dekopon_agent::memory_tools::Target::Record(id),
            "native",
            Some((4, 2))
        ),
        Err(MemoryRefusal::Range { .. })
    ));
    assert!(matches!(
        tools.read(
            dekopon_agent::memory_tools::Target::Record(999),
            "native",
            None
        ),
        Err(MemoryRefusal::RecordUnknown)
    ));
    let changed = tools_for(&journal, GrantDigest::of(&["probe.write".to_owned()]));
    assert!(matches!(
        changed.read(
            dekopon_agent::memory_tools::Target::Record(id),
            "native",
            None
        ),
        Err(MemoryRefusal::RecordIneligible)
    ));
    assert!(matches!(
        changed.set_pin(dekopon_agent::memory_tools::Target::Record(id), "native"),
        Err(MemoryRefusal::RecordIneligible)
    ));
    journal
        .expire(now + 2 * RETENTION + Duration::from_secs(1))
        .unwrap();
    assert!(!journal.path(STEM).exists());
    assert!(matches!(
        tools.read(
            dekopon_agent::memory_tools::Target::Record(id),
            "native",
            None
        ),
        Err(MemoryRefusal::RecordUnknown)
    ));
}

#[test]
fn reading_metadata_returns_the_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let journal = Arc::new(open(dir.path()));
    let record = append_user(&journal, STEM, SystemTime::now(), "user canary");
    let (header, _) = journal_records(&journal.path(STEM)).remove(0);
    let at = UNIX_EPOCH + Duration::from_millis(header["atMs"].as_u64().unwrap());
    let expected = format!(
        "[memory #{} · {} · 2 items · {} B]",
        record.0,
        humantime::format_rfc3339_seconds(at),
        header["bodyLen"]
    );
    let tools = tools_for(&journal, grant());
    assert_eq!(
        tools
            .read(
                dekopon_agent::memory_tools::Target::Record(record.0.get()),
                "metadata",
                None
            )
            .unwrap(),
        MemoryRead::Replay(expected)
    );
    assert_eq!(
        tools
            .read(
                dekopon_agent::memory_tools::Target::Record(record.0.get()),
                "metadata",
                Some((0, 7))
            )
            .unwrap(),
        MemoryRead::Replay("[memory".into())
    );
}

#[test]
fn only_relaxed_replay_keeps_another_grants_transcript_and_files() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let mut row = records::tests::fixture();
    row.assets.push(AssetRow {
        id: 1,
        at_ms: row.at_ms,
        name: "photo.jpg".into(),
        mime: "image/jpeg".into(),
        size: None,
        source: Some(AssetSourceRef::WhatsApp {
            media_id: "photo".into(),
            mime: "image/jpeg".into(),
        }),
    });
    row.next_asset_id = 2;
    journal.append_record(STEM, &row, vec![]).unwrap();
    let now = UNIX_EPOCH + Duration::from_millis(row.at_ms);
    assert_ne!(row.grant, grant());
    for (audience, kept) in [(Audience::Relaxed, 1), (Audience::Grant(grant()), 0)] {
        let recalled = journal.recall(STEM, &audience, window(), now).unwrap();
        assert_eq!(recalled.snapshot.unwrap().records.len(), kept);
        assert_eq!(recalled.assets.len(), kept);
        assert_eq!(recalled.next_asset_id, kept as u64 + 1);
        assert_eq!(recalled.grant_boundary, kept == 0);
    }
}

#[test]
fn boot_keeps_both_turns_when_a_retired_upload_is_in_the_inventory() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    let source = AssetSourceRef::Telegram {
        file_id: "upload".into(),
    };
    let inventory = [PendingAsset {
        name: "notes.txt".into(),
        mime: "text/plain".into(),
        size: Some(12),
        source: Some(source.clone()),
    }
    .registered(1, now)];
    for (user, arrivals) in [("upload", vec![vec![1]]), ("later", vec![])] {
        journal
            .append(
                STEM,
                &Entry {
                    at: now,
                    grant: &grant(),
                    captured: &captured(user, Some("answer")),
                    room_message: None,
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &arrivals,
                    inventory: &inventory,
                    next_asset_id: 2,
                },
            )
            .unwrap()
            .unwrap();
    }
    let path = journal.path(STEM);
    drop(journal);
    let data = fs::read_to_string(&path).unwrap();
    let marker = serde_json::to_string(&source).unwrap();
    assert_eq!(data.matches(&marker).count(), 2);
    fs::write(&path, data.replace(&marker, r#"{"kind":"local"}"#)).unwrap();

    let (journal, boot) = Journal::boot(
        dir.path(),
        Limits::of_age(RETENTION),
        RETENTION,
        NonZeroUsize::MIN,
        now,
    )
    .unwrap();
    assert_eq!(boot.reset, 0);
    assert_eq!(users(&path), ["upload", "later"]);
    let recalled = journal
        .recall(STEM, &Audience::Grant(grant()), window(), now)
        .unwrap();
    assert_eq!(recalled.snapshot.unwrap().records.len(), 2);
    assert_eq!(recalled.assets.len(), 1);
    assert_eq!(recalled.assets[0].name, "notes.txt");
    assert_eq!(recalled.assets[0].source, None);
    assert_eq!(recalled.next_asset_id, 2);
}

#[test]
fn a_source_less_row_survives_two_append_reopen_cycles() {
    let key = ConversationKey::private(
        &"reviewer".parse().unwrap(),
        "whatsapp-test",
        "15550001111",
        &"drn:tel:number::16034700182".parse().unwrap(),
    );
    let stem = key.journal_stem();
    let whatsapp = |index: usize| AssetSourceRef::WhatsApp {
        media_id: format!("media-{index}"),
        mime: "image/jpeg".to_owned(),
    };
    let window = MemoryWindow {
        forget_after: Duration::from_secs(30 * 24 * 60 * 60),
        ..window()
    };
    for source in [None, Some(whatsapp(0))] {
        let dir = tempfile::tempdir().unwrap();
        let at = UNIX_EPOCH + Duration::from_millis(millis(SystemTime::now()));
        let store = AssetStore::new(8, RETENTION);
        let access = AssetAccess::persistent(key.clone(), 1, Arc::new(AssetFence::new()));
        let pending = (0..2)
            .map(|index| PendingAsset {
                name: format!("photo-{index}.jpg"),
                mime: "image/jpeg".to_owned(),
                size: Some(1000),
                source: Some(whatsapp(index)),
            })
            .collect();
        let mut inventory = store
            .assets_for_access(&access, pending, Instant::now())
            .inventory;
        inventory[0].source = source;
        let arrived = if inventory[0].source.is_some() {
            at - WHATSAPP_MEDIA_LIFETIME - Duration::from_millis(1)
        } else {
            at
        };
        inventory[0].arrived = arrived;
        inventory[1].source = Some(AssetSourceRef::Generated {
            capability: "image.generate".into(),
            invocation: "generated".into(),
            derivation: None,
        });
        let turn = captured("attachments", Some("kept"));
        for _ in 0..2 {
            let journal = open(dir.path());
            journal
                .append(
                    &stem,
                    &Entry {
                        at,
                        grant: &grant(),
                        captured: &turn,
                        room_message: None,
                        plan: None,
                        attachments: Default::default(),
                        arrivals: &[],
                        inventory: &inventory,
                        next_asset_id: 3,
                    },
                )
                .unwrap()
                .unwrap();
            drop(journal);
            let journal = open(dir.path());
            let recalled = journal
                .recall(&stem, &Audience::Grant(grant()), window, at)
                .unwrap();
            assert_eq!(recalled.next_asset_id, 3);
            assert_eq!(recalled.assets.len(), 2);
            let row = &recalled.assets[0];
            assert_eq!(row.id, 1);
            assert_eq!(row.name, "photo-0.jpg");
            assert_eq!(row.mime, "image/jpeg");
            assert_eq!(row.size, Some(1000));
            assert_eq!(row.arrived, arrived);
            assert!(row.source.is_none());
            let store = AssetStore::new(8, RETENTION);
            let access = AssetAccess::persistent(key.clone(), 1, Arc::new(AssetFence::new()));
            store.restore(
                &access,
                recalled.assets,
                recalled.next_asset_id,
                Instant::now(),
            );
            assert_eq!(access.next_asset_id(), 3);
            inventory = store.inventory(&access);
        }
    }
}

#[test]
fn agent_directories_keep_independent_record_sequences() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    let first =
        ConversationKey::shared(&"reviewer".parse().unwrap(), "slack", "same").journal_stem();
    let other =
        ConversationKey::shared(&"another".parse().unwrap(), "slack", "same").journal_stem();
    append_user(&journal, &first, now, "first");
    append_user(&journal, &other, now, "other");
    append_user(&journal, &first, now, "second");
    assert_eq!(header_ids(&journal.path(&first)), [1, 2]);
    assert_eq!(header_ids(&journal.path(&other)), [1]);
    assert_ne!(journal.path(&first).parent(), journal.path(&other).parent());
}

#[test]
fn the_agent_cap_evicts_the_oldest_whole_record_across_conversations() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    let now = SystemTime::now();
    let agent = "reviewer".parse().unwrap();
    let first = ConversationKey::shared(&agent, "slack", "first").journal_stem();
    let second = ConversationKey::shared(&agent, "slack", "second")
        .slack_room(None)
        .journal_stem();
    assert!(second.starts_with("reviewer/room-"));
    assert!(!first.starts_with("reviewer/room-"));
    let other =
        ConversationKey::shared(&"another".parse().unwrap(), "slack", "third").journal_stem();
    append_user(&journal, &first, now - Duration::from_secs(2), "middle");
    append_user(&journal, &second, now - Duration::from_secs(3), "old");
    append_user(&journal, &first, now - Duration::from_secs(1), "new");
    append_user(&journal, &other, now, "other agent");
    let size = |stem: &str| fs::metadata(journal.path(stem)).map_or(0, |meta| meta.len());
    let limit = size(&first);
    let other_before = fs::read(journal.path(&other)).unwrap();
    journal.agent_bytes.insert("reviewer".to_owned(), limit);
    journal.maintain(&first, now, 1, &mut |_| {});
    assert_eq!(users(&journal.path(&first)), ["middle", "new"]);
    assert!(!journal.path(&second).exists());
    assert_eq!(fs::read(journal.path(&other)).unwrap(), other_before);
    append_user(&journal, &first, now, "after cap");
    assert_eq!(header_ids(&journal.path(&first)), [1, 2, 3]);
}

#[test]
fn a_turn_larger_than_the_agent_cap_is_refused_without_evicting_older_turns() {
    let dir = tempfile::tempdir().unwrap();
    let mut journal = open(dir.path());
    let now = SystemTime::now();
    let agent = "reviewer".parse().unwrap();
    let stem = ConversationKey::shared(&agent, "slack", "first").journal_stem();
    let other = ConversationKey::shared(&agent, "slack", "other").journal_stem();
    append_user(&journal, &stem, now - Duration::from_secs(2), "kept");
    append_user(&journal, &other, now - Duration::from_secs(1), "also kept");
    let before = [
        fs::read(journal.path(&stem)).unwrap(),
        fs::read(journal.path(&other)).unwrap(),
    ];
    let cap = before.iter().map(|bytes| bytes.len() as u64).sum::<u64>() + 64;
    journal.agent_bytes.insert("reviewer".to_owned(), cap);
    let (capture, _guard) = crate::tests::capture_spans();
    let oversized = captured(&"x".repeat(usize::try_from(cap).unwrap()), None);
    assert!(
        journal
            .append(
                &stem,
                &Entry {
                    at: now,
                    grant: &grant(),
                    captured: &oversized,
                    room_message: None,
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[],
                    inventory: &[],
                    next_asset_id: 1,
                },
            )
            .unwrap()
            .is_none()
    );
    journal.maintain(&stem, now, 1, &mut |_| {});
    let failures = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("message", "gateway.memory.retention.failed"),
            ("error.type", "agent-byte-cap"),
        ],
    );
    assert_eq!(failures.len(), 1);
    assert_eq!(
        [
            fs::read(journal.path(&stem)).unwrap(),
            fs::read(journal.path(&other)).unwrap()
        ],
        before
    );
}

#[test]
fn a_file_untouched_past_the_retention_is_deleted() {
    use tracing_subscriber::prelude::*;
    #[derive(Clone, Default)]
    struct RecordIds(Arc<parking_lot::Mutex<Vec<Vec<String>>>>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RecordIds {
        fn on_event(
            &self,
            _event: &tracing::Event<'_>,
            _context: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if let Some(array) = opentelemetry::Context::current()
                .get::<dekopon_telemetry::EventStringArray>()
                .filter(|array| array.name == "memory.record.ids")
            {
                self.0.lock().push(array.values.clone());
            }
        }
    }
    let capture = dekopon_test_support::CaptureLayer::workspace();
    let ids = RecordIds::default();
    let _guard = tracing_subscriber::registry()
        .with(capture.clone())
        .with(ids.clone())
        .set_default();
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    let agent = "reviewer".parse().unwrap();
    let [stale, fresh] = ["stale", "fresh"]
        .map(|conversation| ConversationKey::shared(&agent, "slack", conversation).journal_stem());
    let first = append_user(&journal, &stale, now, "stale");
    let second = append_user(&journal, &stale, now, "stale again");
    append_user(&journal, &fresh, now, "fresh");
    File::options()
        .write(true)
        .open(journal.path(&stale))
        .unwrap()
        .set_modified(now - RETENTION - Duration::from_secs(1))
        .unwrap();
    journal.maintain(&fresh, now, 1, &mut |_| {});
    assert!(!journal.path(&stale).exists());
    assert_eq!(users(&journal.path(&fresh)), ["fresh"]);
    let expired = capture.events_where(
        "dekopon_gatewayd",
        &[
            ("message", "gateway.journal.expired"),
            ("memory.expiry.reason", "file-age"),
        ],
    );
    assert_eq!(expired.len(), 1);
    assert_eq!(expired[0].field("memory.records.evicted"), Some("2"));
    assert_eq!(
        *ids.0.lock(),
        [vec![first.0.to_string(), second.0.to_string()]]
    );
}

#[test]
fn the_directory_and_its_files_are_private_to_the_daemon() {
    let parent = tempfile::tempdir().unwrap();
    let dir = parent.path().join("journal");
    let journal = open(&dir);
    append_user(&journal, STEM, SystemTime::now(), "one");
    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&dir), 0o700);
    assert_eq!(mode(&dir.join("reviewer")), 0o700);
    assert_eq!(mode(&journal.path(STEM)), 0o600);
}

#[test]
fn a_warm_window_repacks_down_to_max_turns_on_count_alone() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    let mut limits = window();
    limits.limits.max_turns = 4;
    limits.limits.max_bytes = 1024 * 1024;
    let model = ModelKey::new(Backend::OpenAiCompatible, "model");
    let mut prior = Vec::new();
    let mut shown_after_repack = Vec::new();
    for turn in 0..12 {
        append_user(&journal, STEM, now, &format!("turn {turn}"));
        let snapshot = journal
            .recall(STEM, &Audience::Grant(grant()), limits, now)
            .unwrap()
            .snapshot
            .unwrap();
        let projected = project(&ProjectionInput {
            thread_reader: None,
            projection: crate::config::memory::JournalProjection::Ladder,
            file: &snapshot.file,
            records: &snapshot.records,
            prior: &prior,
            hot_turns: 4,
            max_turns: 4,
            max_bytes: limits.limits.max_bytes,
            model: &model,
            assets: None,
        })
        .unwrap();
        if projected.repacked {
            shown_after_repack.push(
                projected
                    .prior
                    .iter()
                    .filter(|prior| prior.rung.is_some())
                    .count(),
            );
        }
        prior = projected.prior;
    }
    assert!(!shown_after_repack.is_empty());
    assert!(shown_after_repack.iter().all(|shown| *shown == 4));
}

#[test]
fn a_metadata_pin_hides_the_thread_root() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let now = SystemTime::now();
    let root = append_user(&journal, STEM, now, "root");
    append_user(&journal, STEM, now, "reply");
    assert!(
        journal
            .write_pin(STEM, pin(root, Some(Rung::Metadata)))
            .unwrap()
    );
    let snapshot = journal
        .recall(STEM, &Audience::Grant(grant()), window(), now)
        .unwrap()
        .snapshot
        .unwrap();
    let projected = project(&ProjectionInput {
        thread_reader: None,
        projection: crate::config::memory::JournalProjection::Ladder,
        file: &snapshot.file,
        records: &snapshot.records,
        prior: &[],
        hot_turns: 1,
        max_turns: 8,
        max_bytes: 64 * 1024,
        model: &ModelKey::new(Backend::OpenRouter, "model"),
        assets: None,
    })
    .unwrap();
    assert_eq!(projected.rungs.metadata, 1);
    assert!(!projected.remembers_root(&snapshot, "100"));
}

fn project_native(journal: &Journal) -> Vec<ModelMessage> {
    let snapshot = journal
        .recall(STEM, &Audience::Grant(grant()), window(), SystemTime::now())
        .unwrap()
        .snapshot
        .unwrap();
    project(&ProjectionInput {
        thread_reader: None,
        projection: crate::config::memory::JournalProjection::Ladder,
        file: &snapshot.file,
        records: &snapshot.records,
        prior: &[],
        hot_turns: 8,
        max_turns: 8,
        max_bytes: 4 * 1024 * 1024,
        model: &ModelKey::new(Backend::OpenAiCompatible, "model"),
        assets: None,
    })
    .unwrap()
    .messages
}

#[test]
fn an_argument_past_the_scratch_buffer_is_validated_without_leaving_the_journal() {
    use dekopon_agent::memory::{Call, Exchange, Outcome, Tool, ToolResult};
    use dekopon_model::replay::ReplayMessage;
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let large = "é\\\"".repeat(48 * 1024);
    let exchange = |id: &str, arguments: String| {
        Item::Exchange(Exchange {
            call: Call {
                id: id.into(),
                tool: Tool::Bash,
                arguments: Kept::new(&arguments, usize::MAX),
            },
            result: ToolResult {
                receipt: None,
                outcome: Outcome::Exit(0),
                text: Kept::new("done", usize::MAX),
            },
        })
    };
    let mut turn = captured("question", Some("answer"));
    turn.original
        .insert(1, exchange("object", json!({"command": large}).to_string()));
    turn.original
        .insert(2, exchange("array", json!([large]).to_string()));
    append_turn(&journal, STEM, SystemTime::now(), &turn, None);
    let messages = project_native(&journal);
    assert!(messages.iter().any(|message| matches!(
        message,
        ModelMessage::Journal {
            message: ReplayMessage::User(texts),
        } if texts.iter().any(|text| matches!(text, Text::File { .. }))
    )));
    let arguments: Vec<_> = messages
        .into_iter()
        .filter_map(|message| match message {
            ModelMessage::Journal {
                message: ReplayMessage::Assistant { calls, .. },
            } => Some(calls),
            ModelMessage::Journal {
                message: ReplayMessage::User(_) | ReplayMessage::Tool { .. },
            }
            | ModelMessage::System { .. }
            | ModelMessage::User { .. }
            | ModelMessage::Assistant { .. }
            | ModelMessage::ToolResults { .. } => None,
        })
        .flatten()
        .map(|call| (call.id.as_str().to_owned(), call.arguments))
        .collect();
    assert_eq!(arguments.len(), 2);
    assert!(
        matches!(&arguments[0], (id, Text::File { len, .. }) if id == "object" && len > &(64 * 1024))
    );
    assert!(
        matches!(&arguments[1], (id, Text::Owned(cut)) if id == "array" && cut.starts_with("{\"cut\":"))
    );
}

#[test]
fn asset_markers_replay_as_nothing_beside_native_user_and_steer_text() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let mut turn = captured("question", None);
    turn.original = vec![
        Item::User(Kept::new("question", usize::MAX)),
        Item::Asset(1.try_into().unwrap()),
        Item::Steer(Kept::new("steer text", usize::MAX)),
        Item::Asset(2.try_into().unwrap()),
    ];
    append_turn(&journal, STEM, SystemTime::now(), &turn, None);
    drop(journal);
    let journal = open(dir.path());
    let messages = project_native(&journal);
    let texts: Vec<_> = messages.iter().map(message_text).collect();
    assert_eq!(
        texts
            .iter()
            .filter(|(role, _)| role == "user")
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>(),
        ["question", "steer text"]
    );
    for message in &messages {
        let encoded = serde_json::to_string(&message_text(message)).unwrap();
        assert!(!encoded.contains("asset"), "{encoded}");
    }
}

mod forget;

fn spool_turn(id: &str) -> CapturedTurn {
    use dekopon_agent::memory::{Call, Exchange, Outcome, Tool, ToolResult};
    use dekopon_core::spool::{CopyStatus, Receipt};
    let mut turn = captured("run", Some("done"));
    turn.original.insert(
        1,
        Item::Exchange(Exchange {
            call: Call {
                id: "call".into(),
                tool: Tool::Bash,
                arguments: Kept::new("{}", 2),
            },
            result: ToolResult {
                outcome: Outcome::Exit(0),
                text: Kept::new(&"x".repeat(1024), 1024),
                receipt: Some(Receipt {
                    bytes: 4096,
                    lines: 1,
                    copy: CopyStatus::Whole { id: id.into() },
                }),
            },
        }),
    );
    turn
}

#[test]
fn replay_slices_the_preview_and_receipt_together_without_altering_the_journal() {
    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let mut turn = spool_turn("example");
    let Item::Exchange(exchange) = &mut turn.original[1] else {
        panic!("missing tool exchange");
    };
    exchange.result.text = Kept::new(&"\\".repeat(1024), 1024);
    append_turn(&journal, STEM, SystemTime::now(), &turn, None);
    let snapshot = journal.record_snapshot(STEM, true).unwrap().unwrap();
    let replay = |max_bytes| {
        project(&ProjectionInput {
            thread_reader: None,
            projection: crate::config::memory::JournalProjection::Ladder,
            file: &snapshot.file,
            records: &snapshot.records,
            prior: &[],
            hot_turns: 1,
            max_turns: 8,
            max_bytes,
            model: &ModelKey::new(Backend::OpenRouter, "model"),
            assets: None,
        })
        .unwrap()
        .messages
    };
    let result = |limit| {
        replay(limit)
            .iter()
            .map(message_text)
            .find(|(role, _)| role == "tool")
            .unwrap()
            .1
    };
    let full = result(4096);
    let (_, receipt) = full.split_once('\n').unwrap();
    assert!(receipt.contains("the whole output is in spool/example"));
    let trimmed = result(512);
    assert!(trimmed.starts_with('\\') && trimmed.contains(" tokens truncated…"));
    assert!(trimmed.ends_with(receipt));
    assert!(trimmed.len() <= 512);
    assert!(!result(160).contains("the whole output is in spool/example"));
    assert_eq!(result(4096), full);
    assert!(replay(40).is_empty());
}

fn forget_at(journal: &Journal, stem: &str, index: usize) {
    let turn = journal
        .record_snapshot(stem, true)
        .unwrap()
        .unwrap()
        .records[index]
        .header
        .turn;
    tokio::task::block_in_place(|| {
        let turns = BTreeSet::from([turn]);
        assert_eq!(journal.forget(stem, &turns, &mut |_| {}).unwrap(), turns);
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn only_leaving_persisted_history_releases_the_spool_with_the_eviction_reason() {
    use crate::tests::spooled_output::{Files, spool_files};
    let (capture, _guard) = crate::tests::capture_spans();
    for reason in ["forget", "record-age", "file-age", "agent-cap"] {
        let dir = crate::tests::temporary();
        let files = Arc::new(Mutex::new(Files::default()));
        let broker = spool_files(dir.path(), Arc::clone(&files)).await;
        let mut journal = open(dir.path());
        journal.attach_spools(broker.leg_client().unwrap());
        let now = SystemTime::now();
        append_user(&journal, STEM, now, "first");
        let live = crate::spools::Live::default();
        let held = live.mint().unwrap();
        let mut turn = spool_turn(reason);
        turn.original
            .insert(2, spool_turn(&held).original.remove(1));
        append_turn(&journal, STEM, now, &turn, None);
        append_user(&journal, STEM, now, "last");
        forget_at(&journal, STEM, 0);
        forget_at(&journal, STEM, 1);
        assert_eq!(header_ids(&journal.path(STEM)), [3]);
        assert!(journal.marked_spools().unwrap().contains(&held));
        assert!(files.lock().removed.is_empty());
        match reason {
            "forget" => forget_at(&journal, STEM, 0),
            "agent-cap" => {
                journal.max_bytes_per_agent = 1;
                tokio::task::block_in_place(|| journal.maintain(STEM, now, 1, &mut |_| {}));
            }
            "record-age" => tokio::task::block_in_place(|| {
                journal.maintain(STEM, now + 2 * RETENTION, 1, &mut |_| {})
            }),
            "file-age" => {
                tokio::task::block_in_place(|| journal.expire(now + 2 * RETENTION)).unwrap();
            }
            _ => unreachable!(),
        }
        assert_eq!(files.lock().removed, [reason]);
        assert!(
            capture
                .records()
                .iter()
                .any(|record| record.field("spool.id") == Some(reason)
                    && record.field("spool.reason") == Some(reason)
                    && record.field("spool.bytes") == Some("4096"))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copied_room_spool_survives_until_both_journals_let_go_even_across_restart() {
    use crate::tests::spooled_output::{Files, spool_files};
    for restart in [false, true] {
        let dir = crate::tests::temporary();
        let files = Arc::new(Mutex::new(Files::default()));
        let broker = spool_files(dir.path(), Arc::clone(&files)).await;
        let client = broker.leg_client().unwrap();
        let mut journal = open(dir.path());
        journal.attach_spools(client.clone());
        let from = format!("reviewer/room-{}", "1".repeat(64));
        let into = format!("reviewer/room-{}", "2".repeat(64));
        crate::tests::append_captured_at(
            &journal,
            &from,
            &[],
            &spool_turn("shared"),
            SystemTime::now(),
            Some(RoomMessage {
                author: "drn:slack:user:t0123abc:u1".parse().unwrap(),
                message_id: "1700000000.000001".into(),
                native_root: "1700000000.000001".into(),
                others: Vec::new(),
            }),
        );
        assert!(journal.marked_spools().unwrap().contains("shared"));
        assert_eq!(
            journal
                .adopt(&from, &into, |_| true, &mut |_| {})
                .unwrap()
                .copied,
            1
        );
        if restart {
            drop(journal);
            journal = open(dir.path());
            journal.attach_spools(client.clone());
        }
        forget_at(&journal, &from, 0);
        assert!(files.lock().removed.is_empty());
        forget_at(&journal, &into, 0);
        crate::spools::sweep(
            &client,
            Some(&Arc::new(journal)),
            Duration::from_millis(1),
            SystemTime::now() + RETENTION,
        )
        .await
        .unwrap();
        assert_eq!(files.lock().removed, ["shared"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn incomplete_header_scans_never_authorize_spool_removal() {
    use crate::tests::spooled_output::{Files, spool_files};
    use dekopon_core::spool::SpoolInfo;
    use std::os::unix::fs::symlink;

    for directory in [false, true] {
        let dir = crate::tests::temporary();
        let files = Arc::new(Mutex::new(Files::default()));
        let broker = spool_files(dir.path(), Arc::clone(&files)).await;
        let client = broker.leg_client().unwrap();
        let journal = Arc::new(open(dir.path()));
        journal.attach_spools(client.clone());
        let now = SystemTime::now();
        let room = format!("another/room-{}", "2".repeat(64));
        for stem in [STEM, &room] {
            append_turn(&journal, stem, now, &spool_turn("shared"), None);
        }
        let path = if directory {
            dir.path().join("another")
        } else {
            journal.path(&room)
        };
        let saved = dir.path().join(".saved");
        fs::rename(&path, &saved).unwrap();
        symlink("missing", &path).unwrap();
        files.lock().entries.push(SpoolInfo {
            id: "shared".into(),
            bytes: 4096,
            modified: now,
        });
        forget_at(&journal, STEM, 0);
        crate::spools::sweep(
            &client,
            Some(&journal),
            Duration::from_millis(1),
            now + RETENTION,
        )
        .await
        .unwrap();
        assert!(files.lock().removed.is_empty());
        assert!(matches!(
            journal.marked_spools(),
            Err(JournalError::Io {
                kind: io::ErrorKind::NotFound
            })
        ));
        fs::remove_file(&path).unwrap();
        fs::rename(saved, &path).unwrap();
        assert!(journal.marked_spools().unwrap().contains("shared"));
        forget_at(&journal, &room, 0);
        assert_eq!(files.lock().removed, ["shared"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_age_sweep_keeps_live_and_stored_spools_and_cleans_up_misses_without_a_turn() {
    use crate::tests::spooled_output::{Files, spool_files};
    use dekopon_core::spool::SpoolInfo;
    let (capture, _guard) = crate::tests::capture_spans();
    let dir = crate::tests::temporary();
    let files = Arc::new(Mutex::new(Files::default()));
    let broker = spool_files(dir.path(), Arc::clone(&files)).await;
    let client = broker.leg_client().unwrap();
    let journal = Arc::new(open(dir.path()));
    journal.attach_spools(
        dekopon_broker_protocol::BrokerClient::new(
            dir.path().join("offline.sock"),
            broker.server_uid,
            broker.frame,
        )
        .unwrap(),
    );
    let now = SystemTime::now();
    let age = Duration::from_millis(1);
    let live = crate::spools::Live::default();
    let pending = live.mint().unwrap();
    let abandoned = live.mint().unwrap();
    let old = now - Duration::from_secs(10);
    for id in [
        "legacy",
        "keep",
        "missed",
        "reset",
        "failed",
        "young",
        pending.as_str(),
        abandoned.as_str(),
    ] {
        files.lock().entries.push(SpoolInfo {
            id: id.to_owned(),
            bytes: 4096,
            modified: if id == "young" { now } else { old },
        });
    }
    append_turn(&journal, STEM, now, &spool_turn("missed"), None);
    forget_at(&journal, STEM, 0);
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("message", "gateway.spool.remove.failed"),
                    ("spool.id", "missed")
                ]
            )
            .len(),
        1
    );
    append_turn(&journal, STEM, now, &spool_turn("reset"), None);
    fs::write(journal.path(STEM), b"broken\n").unwrap();
    journal.reset(CorruptStem {
        stem: STEM.into(),
        reason: ResetReason::Damaged,
    });
    journal.fail_next_append();
    assert!(
        journal
            .append(
                STEM,
                &Entry {
                    at: now,
                    grant: &grant(),
                    captured: &spool_turn("failed"),
                    room_message: None,
                    plan: None,
                    attachments: Default::default(),
                    arrivals: &[],
                    inventory: &[],
                    next_asset_id: 1,
                }
            )
            .is_err()
    );
    assert!(files.lock().removed.is_empty());
    crate::spools::sweep(&client, Some(&journal), age, now)
        .await
        .unwrap();
    assert_eq!(
        files.lock().removed,
        ["failed", "keep", "legacy", "missed", "reset"]
    );
    for id in ["failed", "keep", "legacy", "missed", "reset"] {
        assert_eq!(
            capture
                .events_where(
                    "dekopon_gatewayd",
                    &[
                        ("message", "gateway.spool.stale"),
                        ("spool.id", id),
                        ("spool.age_ms", "10000"),
                        ("spool.bytes", "4096")
                    ]
                )
                .len(),
            1
        );
        assert!(
            capture
                .records()
                .iter()
                .any(|record| record.field("spool.id") == Some(id)
                    && record.field("spool.reason") == Some("sweep"))
        );
    }
    append_turn(&journal, STEM, now, &spool_turn(&pending), None);
    drop(live);
    assert_eq!(files.lock().removed.len(), 5);
    crate::spools::sweep(&client, Some(&journal), age, now)
        .await
        .unwrap();
    assert_eq!(files.lock().removed.last(), Some(&abandoned));
    assert_eq!(files.lock().removed.len(), 6);
    assert!(journal.marked_spools().unwrap().contains(&pending));
    drop(journal);
    assert_eq!(files.lock().removed.len(), 6);
    crate::spools::sweep(&client, None, age, now + RETENTION)
        .await
        .unwrap();
    assert!(files.lock().entries.is_empty());
}

#[test]
fn historical_wake_exchanges_still_replay_after_reopening_the_journal() {
    use dekopon_agent::memory::Tool;
    use dekopon_model::replay::ReplayMessage;
    let dir = tempfile::tempdir().unwrap();
    let mut turn = spool_turn("example");
    let Item::Exchange(exchange) = &mut turn.original[1] else {
        panic!("missing tool exchange");
    };
    exchange.call.tool = Tool::Wake;
    exchange.call.arguments = Kept::new(r#"{"action":"list"}"#, 64);
    exchange.result.receipt = None;
    exchange.result.text = Kept::new("No pending wakes.", 64);
    append_turn(&open(dir.path()), STEM, SystemTime::now(), &turn, None);
    let messages = project_native(&open(dir.path()));
    assert!(messages.iter().any(|message| matches!(message,
        ModelMessage::Journal {message: ReplayMessage::Assistant {calls, ..}}
        if calls.iter().any(|call| call.name == "wake")
    )));
}

#[test]
fn historical_memory_exchanges_and_pins_survive_reopening_the_journal() {
    use dekopon_agent::memory::Tool;
    use dekopon_model::replay::ReplayMessage;

    let dir = tempfile::tempdir().unwrap();
    let journal = open(dir.path());
    let calls = [
        (
            Tool::ReadMemoryRecord,
            "read_memory_record",
            json!({"recordId":1,"representationId":"native"}),
        ),
        (
            Tool::SetMemoryPin,
            "set_memory_pin",
            json!({"recordId":1,"representationId":"native"}),
        ),
        (
            Tool::ClearMemoryPin,
            "clear_memory_pin",
            json!({"recordId":2}),
        ),
        (
            Tool::FindMemoryRecords,
            "find_memory_records",
            json!({"terms":["invoice"]}),
        ),
        (
            Tool::ForgetMemoryRecords,
            "forget_memory_records",
            json!({"topic":"invoice","recordIds":[2]}),
        ),
    ];
    let root = append_user(&journal, STEM, SystemTime::now(), "keep this");
    for (tool, name, args) in &calls {
        let mut turn = spool_turn("example");
        let Item::Exchange(exchange) = &mut turn.original[1] else {
            panic!("missing tool exchange");
        };
        exchange.call.tool = tool.clone();
        exchange.call.id = (*name).into();
        exchange.call.arguments = Kept::new(&args.to_string(), 256);
        exchange.result.receipt = None;
        exchange.result.text = Kept::new("done", 64);
        append_turn(&journal, STEM, SystemTime::now(), &turn, None);
    }
    assert!(
        journal
            .write_pin(STEM, pin(root, Some(Rung::Native)))
            .unwrap()
    );
    drop(journal);

    let reopened = open(dir.path());
    let messages = project_native(&reopened);
    for (_, name, _) in calls {
        assert!(
            messages.iter().any(|message| matches!(message,
                ModelMessage::Journal {message: ReplayMessage::Assistant {calls, ..}}
                if calls.iter().any(|call| call.name == name)
            )),
            "{name}"
        );
    }
    assert_eq!(recalled_pins(&reopened)[0], Some(Rung::Native));
}
