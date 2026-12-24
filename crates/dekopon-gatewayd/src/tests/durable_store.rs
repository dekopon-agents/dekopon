use std::{
    io::{self, BufRead, BufReader, Write as _},
    os::unix::{ffi::OsStrExt as _, fs::symlink},
    process::{Command, Stdio},
    time::SystemTime,
};

use dekopon_agent::wake::{ListedWake, WakeId};
use dekopon_process::JobId;

use super::*;
use crate::{
    config::WakeBounds,
    follow::{FollowHome, FollowTable, FollowTicket},
    journal::FollowMarker,
    store::{
        Acquired, Change, ConversationKey, DurableSettings, DurableStore, FollowConversion,
        FollowRow, JobRow, LegacyInputs, Persistence, StoreError, StoreFailed, SyncMode,
        testing::{MigrationStep, STEPS, SchemaVersion, acquire_with, backup},
    },
    transport::ThreadClaim,
    wake::{
        Anchor, Delivery, DeliveryDisposition, Probe, Replay, Resolved, Verdict, WakeStore,
        store::Schedule,
    },
};

#[path = "wake_dispatch.rs"]
mod wake_dispatch;

const HOLDER: &str = "DEKOPON_TEST_STORE_HOLDER";

fn settings(path: &Path) -> DurableSettings {
    DurableSettings {
        path: path.to_path_buf(),
        sync: SyncMode::Normal,
    }
}

fn acquire(path: &Path) -> Acquired {
    DurableStore::acquire(&settings(path), &LegacyInputs::default()).expect("the store opens")
}

fn reviewer_and_planner() -> LocalCatalog {
    let reviewer = catalog_text(true, Some("reasoning"));
    let planner = reviewer.replace("name: reviewer", "name: planner");
    LocalCatalog::from_str(
        Path::new("dekopon.yaml"),
        &format!("{reviewer}---\n{planner}"),
    )
    .unwrap()
}

fn bounds() -> WakeBounds {
    worker_executable();
    WakeBounds {
        max_per_subject: 8,
        max_subscriptions_per_agent: 64,
        subscription_expiry: Duration::from_secs(14 * 24 * 60 * 60),
        min_interval: Duration::from_secs(1),
        watch_probe_max_runtime: Duration::from_secs(1),
        max_horizon: Duration::from_secs(40 * 24 * 60 * 60),
    }
}

fn anchor() -> Anchor {
    Anchor::from_inbound(&wakes::slack_message("anchor"), &journal_route()).expect("anchorable")
}

fn anchor_in(conversation: &str) -> Anchor {
    let mut message = wakes::slack_message("anchor");
    message.conversation.id = conversation.to_owned();
    Anchor::from_inbound(&message, &journal_route()).expect("anchorable")
}

#[test]
fn a_channel_level_anchor_attests_its_level_across_a_restart() {
    use dekopon_broker_protocol::ConversationLevel;
    let mut route = journal_route();
    if let crate::config::MemoryPolicy::Persistent(window) = &mut route.memory {
        window.level = crate::config::MemoryLevel::Channel;
    }
    let channel =
        Anchor::from_inbound(&wakes::slack_message("anchor"), &route).expect("anchorable");
    let level = |anchor: &Anchor| {
        anchor
            .claim(dekopon_broker_protocol::Trigger::Probe)
            .scope
            .and_then(|scope| scope.level)
    };
    assert_eq!(level(&channel), Some(ConversationLevel::Channel));
    let restored = Anchor::restored(channel.row()).expect("restores");
    assert_eq!(level(&restored), Some(ConversationLevel::Channel));
    assert_eq!(level(&anchor()), Some(ConversationLevel::Thread));
}

fn restored(acquired: &Acquired, now: SystemTime) -> (Arc<WakeStore>, Replay) {
    let rows = acquired.store.restore(now).expect("the store restores");
    WakeStore::restored(
        Some(&acquired.store),
        rows.wakes.into_iter().map(|(_, row)| row).collect(),
        None,
        rows.interrupted_jobs,
        bounds(),
    )
}

fn once(store: &WakeStore, anchor: Anchor, note: &str, now: SystemTime) -> WakeId {
    store
        .register(
            anchor,
            note.to_owned(),
            now,
            Schedule::Once {
                after: Duration::from_secs(1),
            },
        )
        .expect("registered")
        .id
}

fn due(store: &WakeStore, at: SystemTime) -> Vec<Delivery> {
    store.take_due(at).expect("the store writes").fired
}

fn digest_anchor() -> Anchor {
    Anchor::from_inbound(&owned_slack_message("digest", false), &journal_route())
        .expect("anchorable")
        .as_space()
        .expect("a mapped channel")
}

fn digest(store: &WakeStore, now: SystemTime) -> WakeId {
    store
        .register(
            digest_anchor(),
            "daily".to_owned(),
            now,
            Schedule::Watch {
                probe: Probe::scripted_for_test("echo waiting").into_digest(),
                every: Duration::from_secs(86_400),
                until: Duration::from_secs(3 * 86_400),
            },
        )
        .expect("registered")
        .id
}

fn job(anchor: &Anchor, id: u64, deadline_ms: u64) -> JobRow {
    JobRow {
        id: JobId::new(id),
        anchor: anchor.row(),
        script_head: "sleep 600".to_owned(),
        deadline_ms,
        phase: crate::store::JobPhase::Running,
    }
}

fn restored_row(notice: &crate::wake::JobNotice) -> &JobRow {
    match &notice.report {
        crate::wake::JobReport::Restored(job) => &job.row,
        crate::wake::JobReport::Finished(job) => panic!("job {} finished in this boot", job.id()),
    }
}

fn claim(thread: &str) -> ThreadClaim {
    ThreadClaim::Slack {
        team_id: "t0123abc".to_owned(),
        channel_id: "c0123abc".to_owned(),
        thread_ts: thread.to_owned(),
        user_id: "u0123abc".to_owned(),
    }
}

fn follow_row(key: &str, now: SystemTime) -> FollowRow {
    let at_ms = crate::store::millis(now);
    FollowRow {
        key: key.to_owned(),
        marker: FollowMarker {
            at_ms,
            until_ms: at_ms + 86_400_000,
        },
    }
}

fn legacy_line(id: u32, note: &str, next_at: SystemTime) -> String {
    let mut line = serde_json::to_value(anchor().row()).expect("anchor encodes");
    let object = line.as_object_mut().expect("anchor object");
    object.insert("id".to_owned(), json!(id));
    object.insert("note".to_owned(), json!(note));
    object.insert("nextAtMs".to_owned(), json!(crate::store::millis(next_at)));
    format!("{line}\n")
}

fn legacy(directory: &Path) -> LegacyInputs {
    LegacyInputs {
        wakes: Some(directory.join("wakes.jsonl")),
        journal: Some(directory.join("journal")),
    }
}

fn raw(path: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).expect("a raw connection opens")
}

#[test]
fn a_crash_between_the_due_commit_and_handling_replays_the_delivery_at_boot() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let id = {
        let acquired = acquire(&path);
        let (store, _replay) = restored(&acquired, now);
        let id = once(&store, anchor(), "call mom", now);
        let fired = due(&store, now + Duration::from_secs(2));
        assert_eq!(fired.len(), 1);
        drop(fired);
        id
    };
    let acquired = acquire(&path);
    let (_store, replay) = restored(&acquired, now);
    let replayed: Vec<WakeId> = replay
        .wakes
        .iter()
        .map(|delivery| delivery.fired.id())
        .collect();
    assert_eq!(replayed, [id]);
}

#[test]
fn a_store_moved_to_a_new_path_restores_every_conversation() {
    let directory = temporary();
    let first = directory.path().join("v1");
    let second = directory.path().join("v2");
    fs::create_dir_all(&first).unwrap();
    symlink("v1", directory.path().join("..data")).unwrap();
    symlink("..data/state.sqlite", directory.path().join("state.sqlite")).unwrap();
    let projected = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&first.join("state.sqlite"));
        let (store, _replay) = restored(&acquired, now);
        once(&store, anchor_in("d0123abc"), "first", now);
        once(&store, anchor_in("d0456def"), "second", now);
    }
    fs::create_dir_all(&second).unwrap();
    fs::copy(first.join("state.sqlite"), second.join("state.sqlite")).unwrap();
    let swap = directory.path().join("..data.swap");
    symlink("v2", &swap).unwrap();
    fs::rename(&swap, directory.path().join("..data")).unwrap();
    fs::remove_dir_all(&first).unwrap();

    let acquired = acquire(&projected);
    let rows = acquired.store.restore(now).unwrap();
    let mut notes: Vec<String> = rows.wakes.into_iter().map(|(_, row)| row.note).collect();
    notes.sort();
    assert_eq!(notes, ["first", "second"]);
    assert_eq!(acquired.store.records_for_test().len(), 2);
}

#[test]
fn a_record_with_nothing_pending_is_deleted_and_a_wait_expires_after_thirty_days() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let acquired = acquire(&path);
    let (store, _replay) = restored(&acquired, now);
    let id = once(&store, anchor(), "short", now);
    assert_eq!(acquired.store.records_for_test().len(), 1);
    store.cancel_for(&anchor(), None, id).unwrap();
    assert!(acquired.store.records_for_test().is_empty());

    let old = now - Duration::from_secs(31 * 24 * 60 * 60);
    once(&store, anchor(), "stale", old);
    drop(store);
    let rows = acquired.store.restore(now).unwrap();
    assert!(rows.wakes.is_empty());
    assert!(acquired.store.records_for_test().is_empty());
}

#[test]
fn a_wake_registered_before_a_restart_fires_once_from_its_row() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&path);
        let (store, _replay) = restored(&acquired, now);
        once(&store, anchor(), "after the restart", now);
    }
    {
        let acquired = acquire(&path);
        let (store, replay) = restored(&acquired, now);
        assert!(replay.wakes.is_empty());
        let mut fired = due(&store, now + Duration::from_secs(2));
        assert_eq!(fired.len(), 1);
        let delivery = fired.pop().unwrap();
        assert!(
            delivery
                .fired
                .into_inbound()
                .text
                .contains("after the restart")
        );
        delivery
            .ticket
            .settle(DeliveryDisposition::Handled)
            .unwrap();
        assert!(due(&store, now + Duration::from_secs(60)).is_empty());
    }
    let acquired = acquire(&path);
    assert!(acquired.store.restore(now).unwrap().wakes.is_empty());
}

#[test]
fn a_contender_fails_at_once_and_activates_no_agent() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let _owner = acquire(&path);
    let contender = Persistence::at_boot(Some(&settings(&path)), &LegacyInputs::default());
    assert!(matches!(contender, Err(StoreError::Owned { path: owned }) if owned == path));
}

#[test]
fn after_the_owner_exits_a_new_instance_acquires_the_store_and_restores() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let owner = acquire(&path);
    let (store, _replay) = restored(&owner, now);
    once(&store, anchor(), "kept", now);
    assert!(matches!(
        DurableStore::acquire(&settings(&path), &LegacyInputs::default()),
        Err(StoreError::Owned { .. })
    ));
    drop((store, owner));
    let next = acquire(&path);
    assert_eq!(next.store.restore(now).unwrap().wakes.len(), 1);
}

#[test]
fn one_connection_serializes_every_write_so_a_row_has_one_writer() {
    let directory = temporary();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let key = anchor().key();
    std::thread::scope(|scope| {
        for index in 0..8_u64 {
            let (store, key) = (&acquired.store, key.clone());
            scope.spawn(move || {
                store
                    .commit(vec![(
                        key,
                        Change::JobStarted(job(&anchor(), index + 1, 1)),
                    )])
                    .unwrap();
            });
        }
    });
    let snapshot = acquired.store.snapshot_for_test(&key).unwrap();
    assert_eq!(snapshot.jobs.len(), 8);
}

#[test]
fn ownership_is_observed_before_activation_on_a_store_that_needs_no_migration() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    drop(acquire(&path));
    let owner = acquire(&path);
    assert!(owner.report.migration.is_none());
    assert_eq!(owner.report.schema, SchemaVersion::CURRENT);
    assert!(matches!(
        DurableStore::acquire(&settings(&path), &LegacyInputs::default()),
        Err(StoreError::Owned { .. })
    ));
}

#[test]
fn an_interrupted_conversion_retries_and_converts_each_wake_once() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let lines = format!(
        "{}{}",
        legacy_line(1, "first", now),
        legacy_line(2, "second", now)
    );
    fs::write(
        directory.path().join("wakes.jsonl"),
        format!("{lines}{{\"id\":\n"),
    )
    .unwrap();
    assert!(matches!(
        DurableStore::acquire(&settings(&path), &legacy(directory.path())),
        Err(StoreError::LegacyWakes { line: 3, .. })
    ));
    fs::write(directory.path().join("wakes.jsonl"), &lines).unwrap();
    {
        let acquired = DurableStore::acquire(&settings(&path), &legacy(directory.path())).unwrap();
        let conversion = acquired.report.conversion.expect("converted");
        assert_eq!(conversion.wakes, 2);
        assert_eq!(acquired.store.restore(now).unwrap().wakes.len(), 2);
    }
    let acquired = DurableStore::acquire(&settings(&path), &legacy(directory.path())).unwrap();
    assert!(acquired.report.conversion.is_none());
    assert_eq!(acquired.store.restore(now).unwrap().wakes.len(), 2);
}

#[test]
fn a_converted_store_keeps_wakes_jsonl_as_converted_and_never_reads_it_again() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let lines = legacy_line(1, "converted", now);
    fs::write(directory.path().join("wakes.jsonl"), &lines).unwrap();
    drop(DurableStore::acquire(&settings(&path), &legacy(directory.path())).unwrap());
    assert_eq!(
        fs::read_to_string(directory.path().join("wakes.jsonl.converted")).unwrap(),
        lines
    );
    assert!(!directory.path().join("wakes.jsonl").exists());
    fs::write(directory.path().join("wakes.jsonl"), "not json\n").unwrap();
    let acquired = DurableStore::acquire(&settings(&path), &legacy(directory.path())).unwrap();
    assert!(acquired.report.conversion.is_none());
    assert_eq!(acquired.store.restore(now).unwrap().wakes.len(), 1);
    assert_eq!(
        fs::read_to_string(directory.path().join("wakes.jsonl")).unwrap(),
        "not json\n"
    );
}

#[test]
fn conversion_streams_the_legacy_wake_file_line_by_line() {
    let directory = temporary();
    let fifo = directory.path().join("wakes.jsonl");
    assert!(
        Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    let (release, released) = std::sync::mpsc::channel::<()>();
    let writer = std::thread::spawn(move || {
        let mut pipe = fs::OpenOptions::new().write(true).open(&fifo).unwrap();
        pipe.write_all(b"{\"id\":\n").unwrap();
        pipe.flush().unwrap();
        released.recv().unwrap();
    });
    let result = DurableStore::acquire(
        &settings(&directory.path().join("state.sqlite")),
        &legacy(directory.path()),
    );
    release.send(()).unwrap();
    writer.join().unwrap();
    assert!(matches!(
        result,
        Err(StoreError::LegacyWakes { line: 1, .. })
    ));
}

#[test]
fn thread_ownership_without_persisted_evidence_is_marked_lost_at_cutover() {
    let directory = temporary();
    let now = SystemTime::now();
    fs::write(
        directory.path().join("wakes.jsonl"),
        legacy_line(1, "kept", now),
    )
    .unwrap();
    let acquired = DurableStore::acquire(
        &settings(&directory.path().join("state.sqlite")),
        &legacy(directory.path()),
    )
    .unwrap();
    assert!(acquired.report.conversion.is_some());
    let rows = acquired.store.restore(now).unwrap();
    assert_eq!(rows.wakes.len(), 1);
    assert!(rows.ownership.is_empty());
}

#[test]
fn a_corrupt_legacy_wake_line_fails_boot_naming_the_line() {
    let directory = temporary();
    let now = SystemTime::now();
    let wakes = directory.path().join("wakes.jsonl");
    fs::write(&wakes, format!("{}not json\n", legacy_line(1, "kept", now))).unwrap();
    let result = DurableStore::acquire(
        &settings(&directory.path().join("state.sqlite")),
        &legacy(directory.path()),
    );
    assert!(matches!(
        result,
        Err(StoreError::LegacyWakes { path, line: 2 }) if path == wakes
    ));
    assert!(wakes.exists());
}

fn later_step(to: u32, sql: &'static str) -> MigrationStep {
    MigrationStep {
        to: SchemaVersion::new(to),
        sql,
    }
}

#[test]
fn upgrading_a_v1_store_for_settings_preserves_pending_wakes_and_jobs() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let deadline_ms = crate::store::millis(now) + 60_000;
    {
        let prior = acquire_with(&settings(&path), &LegacyInputs::default(), &STEPS[..1]).unwrap();
        assert_eq!(prior.report.schema, SchemaVersion::new(1));
        let (store, _replay) = restored(&prior, now);
        once(&store, anchor(), "pending", now);
        prior
            .store
            .commit(vec![(
                anchor().key(),
                Change::JobStarted(job(&anchor(), 1, deadline_ms)),
            )])
            .unwrap();
    }
    let upgraded = acquire(&path);
    assert_eq!(
        upgraded.report.migration.unwrap().from,
        SchemaVersion::new(1)
    );
    let recovered = upgraded.store.restore(now).unwrap();
    assert_eq!(recovered.wakes.len(), 1);
    assert_eq!(recovered.interrupted_jobs.len(), 1);
    assert_eq!(recovered.interrupted_jobs[0].1.deadline_ms, deadline_ms);
}

#[test]
fn a_gateway_from_before_private_prompts_refuses_the_store_that_can_hold_one() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let before = &STEPS[..2];
    let prior = acquire_with(&settings(&path), &LegacyInputs::default(), before).unwrap();
    assert_eq!(prior.report.schema, SchemaVersion::new(2));
    drop(prior);
    let (owner, agent) = ("alice".parse().unwrap(), "reviewer".parse().unwrap());
    {
        let upgraded = acquire(&path);
        assert_eq!(
            upgraded.report.migration.unwrap().from,
            SchemaVersion::new(2)
        );
        let patch = serde_json::from_value(serde_json::json!(
            {"set": {"promptInstructions": "Private."}}
        ))
        .unwrap();
        upgraded
            .store
            .patch_settings(&owner, &agent, patch)
            .unwrap();
    }
    assert!(matches!(
        acquire_with(&settings(&path), &LegacyInputs::default(), before),
        Err(StoreError::SchemaTooNew { found, known })
            if found == SchemaVersion::CURRENT && known == SchemaVersion::new(2)
    ));
    let reopened = acquire(&path);
    assert_eq!(
        reopened
            .store
            .settings(&owner, &agent)
            .unwrap()
            .prompt_instructions(),
        Some("Private.")
    );
}

#[test]
fn a_failed_migration_keeps_the_backup_and_names_the_one_line_restore() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&path);
        let (store, _replay) = restored(&acquired, now);
        once(&store, anchor(), "before", now);
    }
    let mut steps = STEPS.to_vec();
    steps.push(later_step(
        SchemaVersion::CURRENT.number() + 1,
        "CREATE TABLE conversations (key TEXT);",
    ));
    let result = acquire_with(&settings(&path), &LegacyInputs::default(), &steps);
    let Err(StoreError::MigrationFailed {
        from,
        backup,
        source,
    }) = result
    else {
        panic!("the migration must fail");
    };
    assert!(source.to_string().starts_with(&format!(
        "the durable store at {} failed: table conversations already exists",
        path.display()
    )));
    assert_eq!(from, SchemaVersion::CURRENT);
    assert_eq!(
        backup,
        directory.path().join(format!(
            "state.sqlite.schema-{}.bak",
            SchemaVersion::CURRENT
        ))
    );
    fs::rename(&backup, &path).unwrap();
    let acquired = acquire(&path);
    assert_eq!(acquired.store.restore(now).unwrap().wakes.len(), 1);
}

fn migrated_backup_restores_one_wake(stale: impl FnOnce(&Path, &Path)) {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&path);
        let (store, _replay) = restored(&acquired, now);
        once(&store, anchor(), "current", now);
    }
    let existing = directory.path().join(format!(
        "state.sqlite.schema-{}.bak",
        SchemaVersion::CURRENT
    ));
    stale(directory.path(), &existing);
    let mut steps = STEPS.to_vec();
    steps.push(later_step(
        SchemaVersion::CURRENT.number() + 1,
        "CREATE TABLE later (id INTEGER) STRICT;",
    ));
    let migrated = acquire_with(&settings(&path), &LegacyInputs::default(), &steps).unwrap();
    let backup = migrated
        .report
        .migration
        .as_ref()
        .map(|migration| migration.backup.clone())
        .expect("the migration reports its backup");
    drop(migrated);
    assert_eq!(backup, existing);
    fs::rename(&backup, &path).unwrap();
    let acquired = acquire(&path);
    assert_eq!(acquired.store.restore(now).unwrap().wakes.len(), 1);
}

#[test]
fn a_stale_backup_is_replaced_at_the_next_migration() {
    migrated_backup_restores_one_wake(|directory, existing| {
        let older = directory.join("older.sqlite");
        drop(acquire(&older));
        fs::rename(&older, existing).unwrap();
    });
}

#[test]
fn a_torn_backup_is_replaced() {
    migrated_backup_restores_one_wake(|_, existing| fs::write(existing, b"torn").unwrap());
}

#[test]
fn a_newer_schema_or_an_unupgradable_record_fails_boot_listing_every_one() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    drop(acquire(&path));
    raw(&path).pragma_update(None, "user_version", 8).unwrap();
    assert!(matches!(
        DurableStore::acquire(&settings(&path), &LegacyInputs::default()),
        Err(StoreError::SchemaTooNew { found, known }) if found == SchemaVersion::new(8) && known == SchemaVersion::CURRENT
    ));
    raw(&path)
        .pragma_update(None, "user_version", SchemaVersion::CURRENT.number())
        .unwrap();
    let connection = raw(&path);
    for key in ["dev:[\"first\"]", "dev:[\"second\"]"] {
        connection
            .execute(
                "INSERT INTO conversations (key, version, snapshot, updated_ms) VALUES (?1, 9, '{}', 0)",
                [key],
            )
            .unwrap();
    }
    drop(connection);
    let Err(StoreError::Unupgradable { records, backup }) =
        DurableStore::acquire(&settings(&path), &LegacyInputs::default())
    else {
        panic!("unupgradable records refuse boot");
    };
    assert_eq!(records.len(), 2);
    assert!(backup.exists());
}

fn edit_only_snapshot(path: &Path, edit: impl FnOnce(&mut Value)) {
    let connection = raw(path);
    let stored: String = connection
        .query_row("SELECT snapshot FROM conversations", [], |row| row.get(0))
        .unwrap();
    let mut snapshot = serde_json::from_str(&stored).unwrap();
    edit(&mut snapshot);
    connection
        .execute(
            "UPDATE conversations SET snapshot = ?1",
            [snapshot.to_string()],
        )
        .unwrap();
}

#[test]
fn fields_a_newer_release_added_anywhere_in_a_saved_row_are_ignored() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let deadline_ms = crate::store::millis(now) + 60_000;
    let id = {
        let acquired = acquire(&path);
        let (store, _replay) = restored(&acquired, now);
        let id = once(&store, anchor(), "call mom", now);
        acquired
            .store
            .commit(vec![
                (
                    anchor().key(),
                    Change::JobStarted(job(&anchor(), 4, deadline_ms)),
                ),
                (anchor().key(), Change::Follow(follow_row("follow", now))),
                (anchor().key(), Change::Claim(claim("1700000000.000100"))),
            ])
            .unwrap();
        id
    };
    let mut known = Value::Null;
    edit_only_snapshot(&path, |snapshot| {
        let wake = snapshot["wakes"][0].clone();
        let kinds = [
            json!({"type": "repeat", "everySeconds": 60, "check": {
                "script": "true", "prev": {"waiting": ""}, "state": "ready",
            }}),
            json!({"type": "subscription", "target": {"repository": "example/project", "number": 7}}),
            json!({
                "type": "watch", "script": "true", "prev": "", "everyMs": 1000, "untilMs": deadline_ms,
            }),
        ];
        for (offset, kind) in kinds.into_iter().enumerate() {
            let mut wake = wake.clone();
            wake["id"] = json!(100 + offset);
            wake["kind"] = kind;
            wake["pending"] = json!({"text": "due", "notice": "due"});
            snapshot["wakes"].as_array_mut().unwrap().push(wake);
        }
        known = snapshot.clone();
        add_unknown_fields(snapshot);
    });

    let acquired = acquire(&path);
    let rows = acquired.store.restore(now).unwrap();
    let wakes: Vec<_> = rows.wakes.into_iter().map(|(_, row)| row).collect();
    assert_eq!(wakes[0].id, id);
    assert_eq!(json!(wakes), known["wakes"]);
    assert_eq!(rows.interrupted_jobs.len(), 1);
    assert_eq!(rows.follows.len(), 1);
    assert_eq!(rows.ownership.len(), 1);
}

#[test]
fn a_saved_row_whose_known_field_is_missing_or_mistyped_refuses_boot() {
    let missing: fn(&mut Value) = |snapshot| {
        snapshot["wakes"][0].as_object_mut().unwrap().remove("note");
    };
    let mistyped: fn(&mut Value) = |snapshot| snapshot["wakes"][0]["note"] = json!(7);
    let unbounded: fn(&mut Value) =
        |snapshot| snapshot["wakes"][0]["anchor"]["conversation"]["id"] = json!("a/b");
    for edit in [missing, mistyped, unbounded] {
        let directory = temporary();
        let path = directory.path().join("state.sqlite");
        let now = SystemTime::now();
        let acquired = acquire(&path);
        once(&restored(&acquired, now).0, anchor(), "call mom", now);
        drop(acquired);
        edit_only_snapshot(&path, edit);
        let Err(StoreError::Unupgradable { records, .. }) =
            DurableStore::acquire(&settings(&path), &LegacyInputs::default())
        else {
            panic!("the damaged row refuses boot");
        };
        assert_eq!(records, [anchor().key()]);
    }
}

#[test]
fn an_upgrade_that_meets_an_unreadable_record_leaves_the_store_at_its_old_schema_at_every_start() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let before = &STEPS[..STEPS.len() - 1];
    let old = {
        let prior = acquire_with(&settings(&path), &LegacyInputs::default(), before).unwrap();
        let (store, _replay) = restored(&prior, now);
        once(&store, anchor(), "unreadable", now);
        once(&store, anchor_in("d0456def"), "readable", now);
        prior.report.schema
    };
    let changed = raw(&path)
        .execute(
            "UPDATE conversations SET snapshot = '{\"wakes\": 7}' WHERE key = ?1",
            [anchor().key().to_string()],
        )
        .unwrap();
    assert_eq!(changed, 1);
    let copy = |schema| {
        directory
            .path()
            .join(format!("state.sqlite.schema-{schema}.bak"))
    };
    for _start in 0..2 {
        let Err(StoreError::UpgradeUndone {
            from,
            records,
            backup,
        }) = DurableStore::acquire(&settings(&path), &LegacyInputs::default())
        else {
            panic!("an unreadable record undoes the upgrade");
        };
        assert_eq!(from, old);
        assert_eq!(records, [anchor().key()]);
        assert_eq!(backup, copy(old));
        for file in [&path, &backup] {
            assert_eq!(SchemaVersion::read(&raw(file)).unwrap(), old);
        }
        assert!(!copy(SchemaVersion::CURRENT).exists());
    }
}

#[test]
fn a_backup_is_as_private_as_the_store_whatever_an_interrupted_one_left() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let before = &STEPS[..STEPS.len() - 1];
    let prior = acquire_with(&settings(&path), &LegacyInputs::default(), before).unwrap();
    let old = prior.report.schema;
    drop(prior);
    let partial = directory
        .path()
        .join(format!("state.sqlite.schema-{old}.bak.partial"));
    fs::write(&partial, b"torn").unwrap();
    fs::set_permissions(&partial, fs::Permissions::from_mode(0o644)).unwrap();
    let backup = acquire(&path).report.migration.unwrap().backup;
    assert_eq!(
        fs::metadata(&backup).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(SchemaVersion::read(&raw(&backup)).unwrap(), old);
    assert!(!partial.exists());
}

#[test]
fn a_backup_whose_path_sqlite_cannot_take_as_text_is_refused_before_any_file_is_made() {
    let directory = temporary();
    let path = directory
        .path()
        .join(std::ffi::OsStr::from_bytes(b"state-\xff.sqlite"));
    let connection = rusqlite::Connection::open_in_memory().unwrap();
    let Err(StoreError::Io {
        path: Some(refused),
        kind: io::ErrorKind::InvalidFilename,
    }) = backup(&connection, &path, SchemaVersion::CURRENT)
    else {
        panic!("a path that is not UTF-8 is refused");
    };
    assert_eq!(refused.parent(), Some(directory.path()));
    assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[test]
fn a_migration_writes_one_backup_per_old_schema_version() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    drop(acquire(&path));
    let mut steps = STEPS.to_vec();
    let first = SchemaVersion::CURRENT.number();
    steps.push(later_step(
        first + 1,
        "CREATE TABLE second (id INTEGER) STRICT;",
    ));
    let migrated = acquire_with(&settings(&path), &LegacyInputs::default(), &steps).unwrap();
    assert_eq!(
        migrated
            .report
            .migration
            .as_ref()
            .map(|migration| migration.from),
        Some(SchemaVersion::CURRENT)
    );
    drop(migrated);
    steps.push(later_step(
        first + 2,
        "CREATE TABLE third (id INTEGER) STRICT;",
    ));
    drop(acquire_with(&settings(&path), &LegacyInputs::default(), &steps).unwrap());
    drop(acquire_with(&settings(&path), &LegacyInputs::default(), &steps).unwrap());
    let mut backups: Vec<String> = fs::read_dir(directory.path())
        .unwrap()
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| name.ends_with(".bak"))
        .collect();
    backups.sort();
    assert_eq!(
        backups,
        [
            format!("state.sqlite.schema-{first}.bak"),
            format!("state.sqlite.schema-{}.bak", first + 1),
        ]
    );
}

#[test]
fn every_record_is_migrated_forward_at_boot() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&path);
        let (store, _replay) = restored(&acquired, now);
        once(&store, anchor_in("d0123abc"), "first", now);
        once(&store, anchor_in("d0456def"), "second", now);
    }
    let mut steps = STEPS.to_vec();
    let next = SchemaVersion::CURRENT.number() + 1;
    steps.push(later_step(
        next,
        "ALTER TABLE conversations ADD COLUMN note TEXT;",
    ));
    let acquired = acquire_with(&settings(&path), &LegacyInputs::default(), &steps).unwrap();
    assert_eq!(acquired.report.schema, SchemaVersion::new(next));
    assert_eq!(acquired.store.restore(now).unwrap().wakes.len(), 2);
}

#[test]
fn an_unacknowledged_delivery_replays_and_a_duplicate_is_accepted() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let acquired = acquire(&path);
    let (store, _replay) = restored(&acquired, now);
    once(&store, anchor(), "twice", now);
    let first = due(&store, now + Duration::from_secs(2));
    assert_eq!(first.len(), 1);
    drop(first);
    let later = SystemTime::now() + Duration::from_secs(31);
    let second = due(&store, later);
    assert_eq!(second.len(), 1);
    drop(second);
    drop((store, acquired));
    let acquired = acquire(&path);
    let (store, replay) = restored(&acquired, now);
    assert_eq!(replay.wakes.len(), 1);
    for delivery in replay.wakes {
        delivery
            .ticket
            .settle(DeliveryDisposition::Handled)
            .unwrap();
    }
    assert!(store.next_at().is_none());
}

#[test]
fn an_acknowledgement_commits_in_the_same_transaction_as_its_wake_change() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let acquired = acquire(&path);
    let (store, _replay) = restored(&acquired, now);
    let id = digest(&store, now);
    let tick = store
        .take_due(now + Duration::from_secs(86_401))
        .unwrap()
        .ticks
        .pop()
        .expect("the digest ticks");
    let Resolved::Fired(delivery) = tick
        .resolve(
            &store,
            Verdict::Fire {
                output: "stale PR".into(),
            },
            now + Duration::from_secs(86_401),
        )
        .unwrap()
    else {
        panic!("a changed digest fires");
    };
    let key = digest_anchor().key();
    let pending = acquired.store.snapshot_for_test(&key).unwrap();
    assert!(pending.wakes[0].pending.is_some());
    delivery
        .ticket
        .settle(DeliveryDisposition::Handled)
        .unwrap();
    let settled = acquired.store.snapshot_for_test(&key).unwrap();
    assert_eq!(settled.wakes.len(), 1);
    assert_eq!(settled.wakes[0].id, id);
    assert!(settled.wakes[0].pending.is_none());
}

#[test]
fn a_recurring_wake_holds_at_most_one_pending_delivery() {
    let directory = temporary();
    let now = SystemTime::now();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, _replay) = restored(&acquired, now);
    digest(&store, now);
    let first = now + Duration::from_secs(86_401);
    let tick = store.take_due(first).unwrap().ticks.pop().unwrap();
    let fired = tick
        .resolve(
            &store,
            Verdict::Fire {
                output: "one".into(),
            },
            first,
        )
        .unwrap();
    assert!(matches!(fired, Resolved::Fired(_)));
    let second = now + Duration::from_secs(2 * 86_401);
    assert!(store.take_due(second).unwrap().ticks.is_empty());
    let snapshot = acquired
        .store
        .snapshot_for_test(&digest_anchor().key())
        .unwrap();
    assert_eq!(
        snapshot
            .wakes
            .iter()
            .filter(|wake| wake.pending.is_some())
            .count(),
        1
    );
    drop(fired);
}

#[test]
fn an_interrupted_job_is_reported_with_its_deadline_within_one_boot() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let deadline_ms = crate::store::millis(now) + 60_000;
    {
        let acquired = acquire(&path);
        acquired
            .store
            .commit(vec![(
                anchor().key(),
                Change::JobStarted(job(&anchor(), 4, deadline_ms)),
            )])
            .unwrap();
    }
    let acquired = acquire(&path);
    let (store, replay) = restored(&acquired, now);
    assert_eq!(replay.jobs.len(), 1);
    assert_eq!(restored_row(&replay.jobs[0]).id, JobId::new(4));
    assert_eq!(restored_row(&replay.jobs[0]).deadline_ms, deadline_ms);
    assert_eq!(store.reserved_job_ids(), Some(JobId::new(4)));
}

fn surviving_jobs_after_shutdown(owner_stops_first: bool) -> usize {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&path);
        let jobs = Arc::new(
            crate::jobs::Jobs::new(1, crate::threads::Owner::new(4))
                .with_durable(Some(Arc::clone(&acquired.store)), None),
        );
        let message = wakes::slack_message("anchor");
        let admitted = jobs
            .admit(
                (
                    crate::jobs::JobOwner::of(&message),
                    message.received_at.into_std(),
                ),
                anchor(),
                None,
                Arc::from("sleep 600"),
                &dekopon_test_support::shell_threads(),
            )
            .expect("the job is admitted");
        acquired
            .store
            .commit(vec![(
                anchor().key(),
                Change::JobStarted(job(&anchor(), 1, crate::store::millis(now) + 60_000)),
            )])
            .unwrap();
        if owner_stops_first {
            let request = crate::transport::CancelRequest {
                transport: message.transport.clone(),
                place: crate::transport::StopPlace::Conversation(message.conversation.clone()),
                subject: message.subject.name().canonical(),
                via: dekopon_agent::CancelVia::StopReply,
            };
            let stopped = jobs.cancel_owner_work(&request, crate::transport::OwnerStop::All);
            assert_eq!(stopped.len(), 1);
        }
        jobs.seal();
        drop(admitted);
    }
    let acquired = acquire(&path);
    let (_store, replay) = restored(&acquired, now);
    replay.jobs.len()
}

#[test]
fn a_job_stopped_by_shutdown_is_reported_at_the_next_boot() {
    assert_eq!(surviving_jobs_after_shutdown(false), 1);
}

#[test]
fn a_job_cancelled_by_its_owner_leaves_no_row() {
    assert_eq!(surviving_jobs_after_shutdown(true), 0);
}

#[test]
fn a_leave_drops_the_follow_and_the_thread_ownership_in_one_transaction() {
    let directory = temporary();
    let now = SystemTime::now();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let key = anchor().key();
    acquired
        .store
        .commit(vec![
            (
                key.clone(),
                Change::Follow(follow_row(&"a".repeat(64), now)),
            ),
            (key.clone(), Change::Claim(claim("1700000000.000001"))),
        ])
        .unwrap();
    acquired
        .store
        .commit(vec![(
            key.clone(),
            Change::Leave {
                follow: "a".repeat(64),
            },
        )])
        .unwrap();
    assert!(acquired.store.snapshot_for_test(&key).is_none());
}

#[test]
fn follows_and_thread_ownership_survive_a_restart() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let key = anchor().key();
    {
        let acquired = acquire(&path);
        let table = Arc::new(FollowTable::restored(
            Some(Arc::clone(&acquired.store)),
            Vec::new(),
            now,
        ));
        table
            .stay_and_write(&"b".repeat(64), FollowHome::Conversation(key.clone()), now)
            .unwrap();
        acquired
            .store
            .commit(vec![(
                key.clone(),
                Change::Claim(claim("1700000000.000002")),
            )])
            .unwrap();
    }
    let acquired = acquire(&path);
    let rows = acquired.store.restore(now).unwrap();
    assert_eq!(rows.ownership, [(key.clone(), claim("1700000000.000002"))]);
    let follows = rows
        .follows
        .into_iter()
        .map(|(key, row)| {
            (
                key.map_or(FollowHome::Retained, FollowHome::Conversation),
                row,
            )
        })
        .collect();
    let table = FollowTable::restored(Some(Arc::clone(&acquired.store)), follows, now);
    assert!(matches!(
        table.ticket(&"b".repeat(64), now),
        FollowTicket::Active { .. }
    ));
}

#[test]
fn a_damaged_store_refuses_to_open_and_says_which_file_and_what_to_do() {
    let directory = temporary();
    let garbage = directory.path().join("garbage.sqlite");
    fs::write(&garbage, "not a database ".repeat(1024)).unwrap();
    let half = directory.path().join("half.sqlite");
    drop(acquire(&half));
    let whole = fs::read(&half).unwrap();
    fs::write(&half, &whole[..whole.len() / 2]).unwrap();

    for (path, reason) in [
        (&garbage, "file is not a database"),
        (&half, "database disk image is malformed"),
    ] {
        let error = DurableStore::acquire(&settings(path), &LegacyInputs::default())
            .err()
            .expect("a damaged store refuses to open");
        assert_eq!(
            dekopon_core::cause_chain(&crate::GatewaydError::Store(error)),
            format!(
                "the durable store at {} is damaged ({reason}). Move it and any {}-wal beside it \
                 away, then restore a copy, or start without what it held: pending wakes, jobs, \
                 followed threads, settings and mail.",
                path.display(),
                path.file_name().unwrap().display()
            )
        );
    }
}

#[tokio::test]
async fn a_write_that_finds_no_room_says_the_disk_is_full_and_names_the_store() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let mut acquired = acquire(&path);
    acquired
        .store
        .hold_for_test()
        .query_row("PRAGMA max_page_count = 1", [], |_| Ok(()))
        .unwrap();
    let now = SystemTime::now();
    let (store, _replay) = restored(&acquired, now);
    assert_eq!(
        store.register(
            anchor(),
            "x".repeat(64 * 1024),
            now,
            Schedule::Once {
                after: Duration::from_secs(1)
            }
        ),
        Err(dekopon_agent::wake::WakeRefusal::Store)
    );
    assert_eq!(
        dekopon_core::cause_chain(&acquired.fatal.failed().await),
        format!(
            "the durable store at {} can't be written: the disk is full. Free some space, then \
             start the gateway again.",
            path.display()
        )
    );
}

#[test]
fn a_store_failure_names_the_file_that_failed_and_the_reason() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let refused = |legacy: &LegacyInputs| {
        DurableStore::acquire(&settings(&path), legacy)
            .err()
            .expect("the store refuses to open")
            .to_string()
    };

    let wakes = directory.path().join("wakes.jsonl");
    fs::create_dir(&wakes).unwrap();
    assert_eq!(
        refused(&LegacyInputs {
            wakes: Some(wakes.clone()),
            journal: None,
        }),
        format!(
            "could not read or write {}: is a directory",
            wakes.display()
        )
    );

    let acquired = acquire(&path);
    acquired
        .store
        .hold_for_test()
        .execute_batch("DROP TABLE conversations")
        .unwrap();
    let missing = format!(
        "the durable store at {} failed: no such table: conversations",
        path.display()
    );
    let error = acquired.store.restore(SystemTime::now()).err().unwrap();
    assert!(error.to_string().starts_with(&missing), "{error}");
    drop(acquired);
    let error = refused(&LegacyInputs::default());
    assert!(error.starts_with(&missing), "{error}");

    let lock = directory.path().join("state.sqlite.lock");
    assert_eq!(
        StoreError::Io {
            path: Some(lock.clone()),
            kind: std::io::ErrorKind::StorageFull,
        }
        .to_string(),
        format!(
            "the durable store at {} can't be written: the disk is full. Free some space, then \
             start the gateway again.",
            lock.display()
        )
    );
}

#[test]
fn store_errors_preserve_extended_sqlite_codes() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE items (id INTEGER UNIQUE)")
        .unwrap();
    let error = db
        .execute("INSERT INTO items VALUES (1), (1)", [])
        .unwrap_err();
    assert!(matches!(
        StoreError::from(error),
        StoreError::Sqlite {
            code: Some(rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE),
            ..
        }
    ));
    assert!(matches!(
        StoreError::from(rusqlite::Error::QueryReturnedNoRows),
        StoreError::Sqlite { code: None, .. }
    ));
}

#[tokio::test]
async fn a_denied_wake_store_write_yields_one_cause_bearing_exit_and_a_nonzero_status() {
    let directory = temporary();
    let now = SystemTime::now();
    let mut acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, _replay) = restored(&acquired, now);
    acquired.store.deny_writes_for_test(true);
    assert_eq!(
        store.register(
            anchor(),
            "denied".into(),
            now,
            Schedule::Once {
                after: Duration::from_secs(1)
            }
        ),
        Err(dekopon_agent::wake::WakeRefusal::Store)
    );
    let cause = acquired.fatal.failed().await;
    assert!(matches!(cause, StoreError::Sqlite { .. }));
    let outcome = crate::ServeOutcome::StoreFailed(cause);
    assert!(!outcome.is_clean());
}

#[test]
fn a_store_that_is_writable_again_after_the_restart_recovers() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&path);
        let (store, _replay) = restored(&acquired, now);
        once(&store, anchor(), "kept", now);
        acquired.store.deny_writes_for_test(true);
        assert!(store.take_due(now + Duration::from_secs(2)).is_err());
    }
    raw(&path)
        .execute_batch(
            "DROP TRIGGER deny_insert; DROP TRIGGER deny_update; DROP TRIGGER deny_delete;",
        )
        .unwrap();
    let acquired = acquire(&path);
    let (store, _replay) = restored(&acquired, now);
    assert_eq!(due(&store, now + Duration::from_secs(2)).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fatal_exit_joins_every_owned_task_within_the_shutdown_grace() {
    let directory = temporary();
    let now = SystemTime::now();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, replay) = restored(&acquired, now);
    once(&store, anchor(), "orphaned", now - Duration::from_secs(2));
    let driver = Arc::new(RecordingDriver::default());
    let drivers: BTreeMap<String, Arc<dyn ChatDriver>> =
        BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut runner = Arc::into_inner(runner(
        ResolvedBroker {
            socket_path: directory.path().join("absent.sock"),
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        ModelScript::forbidden(),
        4,
    ))
    .unwrap();
    runner.wakes = Some(Arc::clone(&store));
    let Acquired {
        store: durable,
        fatal,
        ..
    } = acquired;
    let (_sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let serving = tokio::spawn(
        crate::gateway::Gateway::new(
            Arc::new(runner),
            Arc::new(crate::routes::RoutingTable::default()),
            Arc::default(),
            Arc::new(drivers),
            Arc::default(),
        )
        .with_durable(Some(Arc::clone(&durable)), Some(fatal), Some(replay))
        .serve(receiver, std::future::pending(), Duration::from_secs(2)),
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while durable.snapshot_for_test(&anchor().key()).is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the orphan wake settles");
    durable.deny_writes_for_test(true);
    assert!(
        durable
            .commit(vec![(
                anchor().key(),
                Change::JobStarted(job(&anchor(), 9, 1))
            )])
            .is_err()
    );
    let outcome = tokio::time::timeout(Duration::from_secs(5), serving)
        .await
        .expect("serving ends within the grace")
        .expect("serving joins");
    assert!(matches!(outcome, crate::ServeOutcome::StoreFailed(_)));
    assert!(driver.replies().is_empty());
}

#[test]
fn a_restart_after_a_fatal_exit_resumes_from_the_store() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&path);
        let (store, _replay) = restored(&acquired, now);
        once(&store, anchor(), "survives", now);
        acquired.store.deny_writes_for_test(true);
        assert_eq!(
            acquired
                .store
                .commit(vec![(anchor().key(), Change::JobEnded(JobId::new(1)))]),
            Err(StoreFailed)
        );
        acquired.store.deny_writes_for_test(false);
    }
    let acquired = acquire(&path);
    let rows = acquired.store.restore(now).unwrap();
    assert_eq!(rows.wakes.len(), 1);
    assert_eq!(rows.wakes[0].1.note, "survives");
}

#[tokio::test]
async fn the_store_is_acquired_once_at_initial_boot_and_never_by_check_or_reload() {
    let directory = temporary();
    let path = directory.path().join("state").join("state.sqlite");
    let mut input = document(directory.path());
    input["sessions"] = json!({
        "wakes": {},
        "durable": {"path": path, "sync": "full"},
    });
    let catalog_path = directory.path().join("dekopon.yaml");
    fs::write(&catalog_path, catalog_text(true, Some("reasoning"))).unwrap();
    fs::set_permissions(&catalog_path, fs::Permissions::from_mode(0o600)).unwrap();
    let _owner = acquire(&path);
    let report = crate::check(write_config(directory.path(), &input), None, None).await;
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    let config = resolved(directory.path(), &input).await;
    assert_eq!(
        config.durable.as_ref().map(|durable| durable.sync),
        Some(SyncMode::Full)
    );
}

#[test]
#[ignore = "the child process of a_second_gateway_process_on_the_same_store_fails_at_once"]
fn durable_store_holder_child() {
    let Some(path) = std::env::var_os(HOLDER) else {
        return;
    };
    let _owner = match DurableStore::acquire(&settings(Path::new(&path)), &LegacyInputs::default())
    {
        Ok(owner) => owner,
        Err(StoreError::Owned { .. }) => {
            println!("store-owned");
            return;
        }
        Err(error) => panic!("the holder could not open the store: {error}"),
    };
    println!("store-held");
    std::io::stdout().flush().unwrap();
    let mut line = String::new();
    drop(std::io::stdin().read_line(&mut line));
}

#[test]
fn a_second_gateway_process_on_the_same_store_fails_at_once() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "tests::durable_store::durable_store_holder_child",
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(HOLDER, &path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(
        lines
            .by_ref()
            .map_while(Result::ok)
            .any(|line| line.ends_with("store-held")),
        "the first process holds the store"
    );
    assert!(matches!(
        DurableStore::acquire(&settings(&path), &LegacyInputs::default()),
        Err(StoreError::Owned { .. })
    ));
    drop(child.stdin.take());
    assert!(child.wait().unwrap().success());
    drop(acquire(&path));
}

#[test]
fn conversion_reads_legacy_inputs_through_a_projected_symlink() {
    let directory = temporary();
    let now = SystemTime::now();
    let data = directory.path().join("v1");
    fs::create_dir_all(&data).unwrap();
    fs::write(data.join("wakes.jsonl"), legacy_line(1, "projected", now)).unwrap();
    symlink("v1", directory.path().join("..data")).unwrap();
    symlink("..data/wakes.jsonl", directory.path().join("wakes.jsonl")).unwrap();
    let acquired = DurableStore::acquire(
        &settings(&directory.path().join("state.sqlite")),
        &LegacyInputs {
            wakes: Some(directory.path().join("wakes.jsonl")),
            journal: None,
        },
    )
    .unwrap();
    let rows = acquired.store.restore(now).unwrap();
    assert_eq!(rows.wakes.len(), 1);
    assert_eq!(rows.wakes[0].1.note, "projected");
}

#[test]
fn legacy_follow_markers_are_retained_and_counted_never_keyed_by_guess() {
    let directory = temporary();
    let now = SystemTime::now();
    let journal = directory.path().join("journal");
    fs::create_dir_all(&journal).unwrap();
    for key in ["c".repeat(64), "d".repeat(64)] {
        fs::write(
            journal.join(format!("{key}.followed")),
            serde_json::to_vec(&follow_row(&key, now).marker).unwrap(),
        )
        .unwrap();
    }
    let acquired = DurableStore::acquire(
        &settings(&directory.path().join("state.sqlite")),
        &legacy(directory.path()),
    )
    .unwrap();
    let conversion = acquired.report.conversion.as_ref().expect("converted");
    assert!(matches!(
        conversion.follows,
        FollowConversion::Retained { markers: 2 }
    ));
    let rows = acquired.store.restore(now).unwrap();
    assert_eq!(rows.follows.len(), 2);
    assert!(rows.follows.iter().all(|(key, _)| key.is_none()));
    assert!(acquired.store.records_for_test().is_empty());
    assert!(
        !journal
            .join(format!("{}.followed", "c".repeat(64)))
            .exists()
    );
}

#[tokio::test]
async fn a_durable_off_gateway_keeps_waits_in_memory_and_warns_they_are_lost_on_restart() {
    let directory = temporary();
    let mut input = document(directory.path());
    input["sessions"] = json!({"wakes": {}});
    let config = resolved(directory.path(), &input).await;
    let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
    let (capture, _guard) = capture_spans();
    let (durable, fatal, restored) = crate::acquire_store(&config, &routes).await.unwrap();
    assert!(durable.is_none() && fatal.is_none());
    assert!(restored.wakes.is_empty());
    assert_eq!(
        capture
            .events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_store_memory"),
                    ("warning", "waits-lost-on-restart")
                ]
            )
            .len(),
        1
    );
    let store = WakeStore::in_memory(bounds());
    once(&store, anchor(), "memory", SystemTime::now());
    assert_eq!(store.list(anchor().subject(), SystemTime::now()).len(), 1);
    assert!(fs::read_dir(directory.path()).unwrap().all(|entry| {
        !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".sqlite")
    }));
}

#[test]
fn first_served_is_recorded_once_after_a_migration() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    drop(acquire(&path));
    let mut steps = STEPS.to_vec();
    steps.push(later_step(
        SchemaVersion::CURRENT.number() + 1,
        "CREATE TABLE second (id INTEGER) STRICT;",
    ));
    let acquired = acquire_with(&settings(&path), &LegacyInputs::default(), &steps).unwrap();
    let first = SystemTime::now();
    acquired.store.first_served(first).unwrap();
    acquired
        .store
        .first_served(first + Duration::from_secs(60))
        .unwrap();
    assert_eq!(
        acquired.store.meta_for_test("first-served"),
        [crate::store::millis(first).to_string()]
    );
    drop(acquired);
    let unmigrated = acquire_with(&settings(&path), &LegacyInputs::default(), &steps).unwrap();
    unmigrated.store.first_served(SystemTime::now()).unwrap();
    assert_eq!(unmigrated.store.meta_for_test("first-served").len(), 1);
}

#[tokio::test]
async fn every_serving_write_failure_raises_one_first_cause_fatal() {
    let directory = temporary();
    let mut acquired = acquire(&directory.path().join("state.sqlite"));
    let key = anchor().key();
    acquired.store.deny_writes_for_test(true);
    for id in 1..=3 {
        assert_eq!(
            acquired.store.commit(vec![(
                key.clone(),
                Change::JobStarted(job(&anchor(), id, 1))
            )]),
            Err(StoreFailed)
        );
    }
    acquired.store.deny_writes_for_test(false);
    assert_eq!(
        acquired
            .store
            .commit(vec![(key, Change::JobStarted(job(&anchor(), 4, 1)))]),
        Err(StoreFailed)
    );
    assert!(matches!(
        acquired.fatal.failed().await,
        StoreError::Sqlite { .. }
    ));
}

#[test]
fn a_queued_wake_turn_settles_its_ticket_only_when_the_turn_completes() {
    let directory = temporary();
    let now = SystemTime::now();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, _replay) = restored(&acquired, now);
    let id = once(&store, anchor(), "queued", now);
    let delivery = due(&store, now + Duration::from_secs(2)).pop().unwrap();
    let mut running = crate::collection::Dispositions::new(Vec::new());
    let mut queued =
        crate::collection::Dispositions::new(Vec::new()).with_delivery(Some(delivery.ticket));
    running.absorb(&mut queued);
    drop(queued);
    let pending = acquired.store.snapshot_for_test(&anchor().key()).unwrap();
    assert_eq!(pending.wakes[0].id, id);
    assert!(pending.wakes[0].pending.is_some());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(running.settle(DeliveryDisposition::Handled));
    assert!(acquired.store.snapshot_for_test(&anchor().key()).is_none());
}

#[test]
fn an_orphaned_or_rejected_wake_delivery_settles_by_its_disposition() {
    let directory = temporary();
    let now = SystemTime::now();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, _replay) = restored(&acquired, now);
    once(&store, anchor_in("d0123abc"), "rejected", now);
    once(&store, anchor_in("d0456def"), "orphaned", now);
    let mut fired = due(&store, now + Duration::from_secs(2));
    fired.sort_by_key(|delivery| delivery.fired.id());
    let mut fired = fired.into_iter();
    let rejected = fired.next().unwrap();
    let orphaned = fired.next().unwrap();
    rejected
        .ticket
        .settle(DeliveryDisposition::Rejected)
        .unwrap();
    orphaned
        .ticket
        .settle(DeliveryDisposition::Orphaned)
        .unwrap();
    assert!(
        acquired
            .store
            .snapshot_for_test(&anchor_in("d0456def").key())
            .is_none()
    );
    assert!(
        acquired
            .store
            .snapshot_for_test(&anchor_in("d0123abc").key())
            .is_some_and(|snapshot| snapshot.wakes[0].pending.is_some())
    );
    assert!(due(&store, SystemTime::now()).is_empty());
    let mut offered = due(&store, SystemTime::now() + Duration::from_secs(31));
    assert_eq!(offered.len(), 1);
    let offered = offered.pop().unwrap();
    assert!(offered.fired.into_inbound().text.contains("rejected"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restored_delivery_without_a_route_is_settled_silently() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&path);
        let (store, _replay) = restored(&acquired, now);
        once(&store, anchor(), "replayed", now);
        drop(due(&store, now + Duration::from_secs(2)));
    }
    let acquired = acquire(&path);
    let (store, replay) = restored(&acquired, now);
    assert_eq!(replay.wakes.len(), 1);
    let driver = Arc::new(RecordingDriver::default());
    let drivers: BTreeMap<String, Arc<dyn ChatDriver>> =
        BTreeMap::from([("dev".to_owned(), Arc::clone(&driver) as Arc<dyn ChatDriver>)]);
    let mut runner = Arc::into_inner(runner(
        ResolvedBroker {
            socket_path: directory.path().join("absent.sock"),
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        ModelScript::forbidden(),
        4,
    ))
    .unwrap();
    runner.wakes = Some(Arc::clone(&store));
    let (_sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(
        crate::gateway::Gateway::new(
            Arc::new(runner),
            Arc::new(crate::routes::RoutingTable::default()),
            Arc::default(),
            Arc::new(drivers),
            Arc::default(),
        )
        .with_durable(Some(Arc::clone(&acquired.store)), None, Some(replay))
        .serve(
            receiver,
            async move {
                drop(shutdown_rx.await);
            },
            Duration::from_secs(1),
        ),
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while acquired.store.snapshot_for_test(&anchor().key()).is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the replayed delivery settles");
    shutdown_tx.send(()).unwrap();
    serving.await.unwrap();
    assert!(
        driver.replies().is_empty(),
        "replayed wakes without a route are settled silently"
    );
}

#[test]
fn a_subscription_synchronize_while_pending_keeps_the_pending_delivery() {
    let directory = temporary();
    let now = SystemTime::now();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, _replay) = restored(&acquired, now);
    let anchor = subscriptions::subscription_anchor();
    let target = subscriptions::subscription_target("acme/widget", 17);
    store.subscribe(anchor.clone(), target, now).unwrap();
    let event = subscriptions::synchronize_event("acme/widget", 17);
    let first = store
        .deliver_subscriptions(anchor.agent(), &event, now)
        .unwrap();
    assert_eq!(first.fired.len(), 1);
    let second = store
        .deliver_subscriptions(anchor.agent(), &event, now)
        .unwrap();
    assert!(second.matched);
    assert!(second.fired.is_empty());
    let snapshot = acquired.store.snapshot_for_test(&anchor.key()).unwrap();
    assert!(snapshot.wakes[0].pending.is_some());
    drop(first);
}

#[test]
fn an_interrupted_job_notice_replays_after_a_crash_before_its_acknowledgement() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    {
        let acquired = acquire(&path);
        acquired
            .store
            .commit(vec![(
                anchor().key(),
                Change::JobStarted(job(&anchor(), 2, crate::store::millis(now))),
            )])
            .unwrap();
    }
    {
        let acquired = acquire(&path);
        let (_store, replay) = restored(&acquired, now);
        assert_eq!(replay.jobs.len(), 1);
        drop(replay);
    }
    {
        let acquired = acquire(&path);
        let (_store, replay) = restored(&acquired, now);
        assert_eq!(replay.jobs.len(), 1);
        for notice in replay.jobs {
            notice.ticket.settle(DeliveryDisposition::Handled).unwrap();
        }
    }
    let acquired = acquire(&path);
    let (_store, replay) = restored(&acquired, now);
    assert!(replay.jobs.is_empty());
}

#[test]
fn a_tick_result_keeps_its_wake_id_on_every_outcome() {
    let directory = temporary();
    let now = SystemTime::now();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let (store, _replay) = restored(&acquired, now);
    let broker = ResolvedBroker {
        socket_path: directory.path().join("absent.sock"),
        server_uid: crate::current_uid(),
        frame: FrameLimits::default(),
        connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let id = store
        .register(
            anchor(),
            "watch".into(),
            now,
            Schedule::Watch {
                probe: Probe::scripted_for_test("echo pass"),
                every: Duration::from_secs(60),
                until: Duration::from_secs(600),
            },
        )
        .unwrap()
        .id;
    let tick = store
        .take_due(now + Duration::from_secs(61))
        .unwrap()
        .ticks
        .pop()
        .unwrap();
    let ended = crate::wake::run_tick(tick, &store, &broker, runtime.handle(), None, None);
    assert_eq!(ended.wake, id);
    assert!(matches!(ended.result, crate::wake::TickResult::Fired(_)));
    store.cancel_for(&anchor(), None, id).unwrap();
    let gone = crate::wake::run_tick(
        crate::wake::Tick::for_test(id, anchor()),
        &store,
        &broker,
        runtime.handle(),
        None,
        None,
    );
    assert_eq!(gone.wake, id);
    assert!(matches!(gone.result, crate::wake::TickResult::Gone));
}

fn holder(path: &Path) -> std::process::Child {
    Command::new(std::env::current_exe().unwrap())
        .args([
            "tests::durable_store::durable_store_holder_child",
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(HOLDER, path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

type ChildLines = std::io::Lines<BufReader<std::process::ChildStdout>>;

fn outcome(child: &mut std::process::Child) -> (String, ChildLines) {
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let found = lines
        .by_ref()
        .map_while(Result::ok)
        .find_map(|line| {
            ["store-held", "store-owned"]
                .into_iter()
                .find(|outcome| line.ends_with(outcome))
                .map(str::to_owned)
        })
        .expect("the holder reports its outcome");
    (found, lines)
}

#[test]
fn two_gateway_processes_started_at_once_leave_exactly_one_owner() {
    for _ in 0..10 {
        let directory = temporary();
        let path = directory.path().join("state.sqlite");
        let mut children = [holder(&path), holder(&path)];
        let mut reports: Vec<(String, ChildLines)> = children.iter_mut().map(outcome).collect();
        let mut outcomes: Vec<&str> = reports.iter().map(|(found, _)| found.as_str()).collect();
        outcomes.sort_unstable();
        assert_eq!(outcomes, ["store-held", "store-owned"]);
        for (child, (_, lines)) in children.iter_mut().zip(&mut reports) {
            drop(child.stdin.take());
            lines.by_ref().for_each(drop);
            assert!(child.wait().unwrap().success());
        }
    }
}

#[test]
fn a_revoke_differing_only_in_case_removes_the_persisted_claim() {
    let directory = temporary();
    let acquired = acquire(&directory.path().join("state.sqlite"));
    let key = anchor().key();
    let claimed = ThreadClaim::Slack {
        team_id: "T0123ABC".to_owned(),
        channel_id: "C0123ABC".to_owned(),
        thread_ts: "1700000000.000001".to_owned(),
        user_id: "U0123ABC".to_owned(),
    };
    acquired
        .store
        .commit(vec![
            (key.clone(), Change::Claim(claimed)),
            (key.clone(), Change::Claim(claim("1700000000.000001"))),
        ])
        .unwrap();
    assert_eq!(
        acquired
            .store
            .snapshot_for_test(&key)
            .unwrap()
            .ownership
            .len(),
        1
    );
    acquired
        .store
        .commit(vec![(
            key.clone(),
            Change::Revoke(claim("1700000000.000001")),
        )])
        .unwrap();
    assert!(acquired.store.snapshot_for_test(&key).is_none());
}

#[tokio::test]
async fn restored_ownership_follows_the_recall_policy_of_its_conversations_route() {
    for (memory, kept) in [
        (json!({"mode": "oneShot"}), 0),
        (json!({"mode": "persistent", "summaries": "off"}), 1),
    ] {
        let directory = temporary();
        let path = directory.path().join("state").join("state.sqlite");
        let key = ConversationKey::of(
            &"dev".parse().unwrap(),
            &dekopon_broker_protocol::Conversation {
                kind: ConversationKind::DirectMessage,
                container: None,
                id: "d0123abc".to_owned(),
                thread: None,
            },
        );
        {
            let acquired = acquire(&path);
            acquired
                .store
                .commit(vec![(
                    key.clone(),
                    Change::Claim(claim("1700000000.000003")),
                )])
                .unwrap();
        }
        let mut input = document(directory.path());
        input["transports"][0] = json!({"name": "dev", "kind": "slackSocketMode", "appTokenEnv": "APP", "botTokenEnv": "BOT"});
        input["routes"][0]["conversation"] = json!({"kind": ["channel"]});
        input["routes"][0]["memory"] = memory;
        input["sessions"] = json!({
            "durable": {"path": path},
            "memory": {"path": directory.path().join("journal")},
            "assets": {"path": directory.path().join("assets")},
        });
        let config = resolved(directory.path(), &input).await;
        let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        let (_durable, _fatal, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        assert_eq!(restored.ownership.len(), kept);
    }
}

fn slack_thread(kind: ConversationKind) -> dekopon_broker_protocol::Conversation {
    dekopon_broker_protocol::Conversation {
        kind,
        container: Some("t0123abc".to_owned()),
        id: "c0123abc".to_owned(),
        thread: Some("1700000000.000001".to_owned()),
    }
}

#[test]
fn a_channel_opening_and_its_thread_replies_share_one_conversation_key() {
    let transport = "workspace".parse().unwrap();
    assert_eq!(
        ConversationKey::of(&transport, &slack_thread(ConversationKind::Channel)),
        ConversationKey::of(&transport, &slack_thread(ConversationKind::Thread)),
    );
}

#[test]
fn a_claim_on_the_opening_revoked_from_a_reply_is_not_owned_after_a_restart() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let transport = "workspace".parse().unwrap();
    let opening = ConversationKey::of(&transport, &slack_thread(ConversationKind::Channel));
    let reply = ConversationKey::of(&transport, &slack_thread(ConversationKind::Thread));
    {
        let acquired = acquire(&path);
        acquired
            .store
            .commit(vec![(opening, Change::Claim(claim("1700000000.000001")))])
            .unwrap();
        assert_eq!(acquired.store.records_for_test().len(), 1);
        acquired
            .store
            .commit(vec![(reply, Change::Revoke(claim("1700000000.000001")))])
            .unwrap();
    }
    let acquired = acquire(&path);
    assert!(
        acquired
            .store
            .restore(SystemTime::now())
            .unwrap()
            .ownership
            .is_empty()
    );
    assert!(acquired.store.records_for_test().is_empty());
}

#[test]
fn a_second_ticketed_job_notice_queues_and_replays_until_its_own_turn_settles() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let route = jobs_e2e::job_route(Duration::from_secs(10), Duration::from_secs(10));
    let person = wakes::slack_message("person");
    let anchor = Anchor::for_job(&person, &journal_route()).unwrap();
    {
        let acquired = acquire(&path);
        acquired
            .store
            .commit(vec![
                (
                    anchor.key(),
                    Change::JobStarted(job(&anchor, 21, crate::store::millis(now))),
                ),
                (
                    anchor.key(),
                    Change::JobStarted(job(&anchor, 22, crate::store::millis(now))),
                ),
            ])
            .unwrap();
    }
    {
        let acquired = acquire(&path);
        let (_store, replay) = restored(&acquired, now);
        let gate = crate::session::SessionGate::new(1);
        let crate::session::Admit::Admitted(admission, _, _) = gate.admit(
            &route,
            person.clone(),
            crate::collection::Dispositions::new(Vec::new()),
        ) else {
            panic!("the running turn is admitted");
        };
        let mut notices = replay.jobs;
        notices.sort_by_key(|notice| restored_row(notice).id.get());
        for notice in notices {
            let message = Anchor::restored(restored_row(&notice).anchor.clone())
                .unwrap()
                .job_inbound(restored_row(&notice).id, "interrupted".to_owned(), None);
            assert!(matches!(
                gate.admit(
                    &route,
                    message,
                    crate::collection::Dispositions::new(Vec::new())
                        .with_delivery(Some(notice.ticket)),
                ),
                crate::session::Admit::Queued
            ));
        }
        let (admission, mut first) = admission
            .next_or_release()
            .expect("the first notice follows");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(first.receipts.settle(DeliveryDisposition::Handled));
        drop((admission, gate));
    }
    let acquired = acquire(&path);
    let (_store, replay) = restored(&acquired, now);
    let replayed: Vec<u64> = replay
        .jobs
        .iter()
        .map(|notice| restored_row(notice).id.get())
        .collect();
    assert_eq!(replayed, [22]);
}

#[test]
fn a_live_job_notice_without_a_ticket_still_steers_the_running_turn() {
    let gate = crate::session::SessionGate::new(1);
    let route = jobs_e2e::job_route(Duration::from_secs(10), Duration::from_secs(10));
    let person = message("person");
    let crate::session::Admit::Admitted(_admission, _, _) = gate.admit(
        &route,
        person.clone(),
        crate::collection::Dispositions::new(Vec::new()),
    ) else {
        panic!("the running turn is admitted");
    };
    let notice = Anchor::for_job(&person, &journal_route())
        .unwrap()
        .job_inbound(JobId::new(5), "finished".to_owned(), None);
    assert!(matches!(
        gate.admit(
            &route,
            notice,
            crate::collection::Dispositions::new(Vec::new())
        ),
        crate::session::Admit::Steered
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_job_whose_anchor_cannot_be_restored_settles_as_orphaned() {
    let directory = temporary();
    let path = directory.path().join("state.sqlite");
    let now = SystemTime::now();
    let mut local = job(&anchor(), 31, crate::store::millis(now));
    local.anchor.reply = ReplyTarget::Local {
        connection: 0,
        place: Default::default(),
    };
    let key = anchor().key();
    {
        let acquired = acquire(&path);
        acquired
            .store
            .commit(vec![(key.clone(), Change::JobStarted(local))])
            .unwrap();
    }
    let acquired = acquire(&path);
    let (store, replay) = restored(&acquired, now);
    assert_eq!(replay.jobs.len(), 1);
    let mut runner = Arc::into_inner(runner(
        ResolvedBroker {
            socket_path: directory.path().join("absent.sock"),
            server_uid: crate::current_uid(),
            frame: FrameLimits::default(),
            connect_window: crate::config::DEFAULT_CONNECT_WINDOW,
        },
        ModelScript::forbidden(),
        4,
    ))
    .unwrap();
    runner.wakes = Some(Arc::clone(&store));
    let (_sender, receiver) = dekopon_concurrency::Queue::backpressure("gateway.inbound", 4);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(
        crate::gateway::Gateway::new(
            Arc::new(runner),
            Arc::new(crate::routes::RoutingTable::default()),
            Arc::default(),
            Arc::default(),
            Arc::default(),
        )
        .with_durable(Some(Arc::clone(&acquired.store)), None, Some(replay))
        .serve(
            receiver,
            async move {
                drop(shutdown_rx.await);
            },
            Duration::from_secs(1),
        ),
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while acquired.store.snapshot_for_test(&key).is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the unrestorable notice settles as orphaned");
    shutdown_tx.send(()).unwrap();
    serving.await.unwrap();
    assert!(store.next_at().is_none());
}

#[tokio::test]
async fn restored_follows_keep_only_rows_a_journal_recall_follow_route_keyed() {
    for (follow, kept) in [(false, 0), (true, 1)] {
        let directory = temporary();
        let path = directory.path().join("state").join("state.sqlite");
        let mut input = document(directory.path());
        input["transports"][0] = json!({"name": "discord", "kind": "discordGateway", "botTokenEnv": "DEKOPON_GATEWAYD_DISCORD_BOT_TOKEN", "messageContent": true});
        input["routes"][0]["transport"] = json!("discord");
        input["routes"][0]["conversation"] = json!({"kind": ["channel"]});
        input["routes"][0]["memory"] = json!({"mode": "persistent", "summaries": "off"});
        input["sessions"] = json!({
            "durable": {"path": path},
            "memory": {"path": directory.path().join("journal")},
            "assets": {"path": directory.path().join("assets")},
        });
        let config = resolved(directory.path(), &input).await;
        let bound = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        let route = &bound.routes()[0];
        let conversation = dekopon_broker_protocol::Conversation {
            kind: ConversationKind::Channel,
            container: None,
            id: "c0123abc".to_owned(),
            thread: None,
        };
        let row_key = crate::follow::follow_key(
            &route.transport,
            route.agent.as_str(),
            None,
            &conversation.key(),
        );
        let key = ConversationKey::of(&"discord".parse().unwrap(), &conversation);
        {
            let acquired = acquire(&path);
            acquired
                .store
                .commit(vec![(
                    key,
                    Change::Follow(follow_row(&row_key, SystemTime::now())),
                )])
                .unwrap();
        }
        if !follow {
            input["transports"][0]["messageContent"] = json!(false);
        }
        let config = resolved(directory.path(), &input).await;
        let routes = RoutingTable::bind(&config, &catalog(true, Some("reasoning"))).unwrap();
        let (_durable, _fatal, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        assert_eq!(restored.follows.len(), kept);
    }
}

#[tokio::test]
async fn a_restored_follow_survives_a_selector_edit_and_not_an_agent_change() {
    let directory = temporary();
    let path = directory.path().join("state").join("state.sqlite");
    let mut input = document(directory.path());
    input["transports"][0] = json!({"name": "discord", "kind": "discordGateway", "botTokenEnv": "DEKOPON_GATEWAYD_DISCORD_BOT_TOKEN", "messageContent": true});
    input["routes"][0]["transport"] = json!("discord");
    input["routes"][0]["conversation"] = json!({"kind": ["channel"], "ids": ["12345"]});
    input["routes"][0]["memory"] = json!({"mode": "persistent", "summaries": "off"});
    input["sessions"] = json!({
        "durable": {"path": path},
        "memory": {"path": directory.path().join("journal")},
        "assets": {"path": directory.path().join("assets")},
    });
    let catalog = reviewer_and_planner();
    let conversation = dekopon_broker_protocol::Conversation {
        kind: ConversationKind::Channel,
        container: Some("77".to_owned()),
        id: "12345".to_owned(),
        thread: None,
    };
    let config = resolved(directory.path(), &input).await;
    let written = RoutingTable::bind(&config, &catalog).unwrap();
    let row_key = written.routes()[0].follow_key(&conversation);
    {
        let acquired = acquire(&path);
        acquired
            .store
            .commit(vec![(
                ConversationKey::of(&"discord".parse().unwrap(), &conversation),
                Change::Follow(follow_row(&row_key, SystemTime::now())),
            )])
            .unwrap();
    }
    input["routes"][0]["conversation"] = json!({"kind": "any"});
    for (agent, active) in [("reviewer", true), ("planner", false)] {
        input["routes"][0]["agent"] = json!(agent);
        let config = resolved(directory.path(), &input).await;
        let routes = RoutingTable::bind(&config, &catalog).unwrap();
        let (durable, _fatal, restored) = crate::acquire_store(&config, &routes).await.unwrap();
        let now = SystemTime::now();
        let table = FollowTable::restored(durable, restored.follows, now);
        let ticket = table.ticket(&routes.routes()[0].follow_key(&conversation), now);
        assert_eq!(
            matches!(ticket, FollowTicket::Active { .. }),
            active,
            "{agent}"
        );
        assert_eq!(matches!(ticket, FollowTicket::Absent), !active, "{agent}");
    }
}
