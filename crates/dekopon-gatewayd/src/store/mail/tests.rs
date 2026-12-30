use std::time::Duration;

use crate::{
    store::{
        DurableSettings, SyncMode,
        testing::{MigrationStep, STEPS, acquire_with},
    },
    tests::capture_spans,
};

use super::*;

fn address(agent: &str, principal: &str) -> MailAddress {
    MailAddress {
        agent: agent.parse().unwrap(),
        principal: principal.parse().unwrap(),
    }
}

fn text(text: &str) -> MailText {
    text.to_owned().try_into().unwrap()
}

fn durable(directory: &std::path::Path, steps: &[MigrationStep]) -> crate::store::Acquired {
    let settings = DurableSettings {
        path: directory.join("state.sqlite"),
        sync: SyncMode::Normal,
    };
    acquire_with(&settings, steps).unwrap()
}

fn id(delivery: Result<Delivery, StoreFailed>) -> MailId {
    match delivery {
        Ok(Delivery::Stored(id)) => id,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_full_mailbox_drops_its_oldest_read_mail_or_refuses_and_other_mailboxes_have_room() {
    let directory = tempfile::tempdir().unwrap();
    let acquired = durable(directory.path(), STEPS);
    for store in [
        MailStore::at_boot(Some(&acquired.store)).unwrap(),
        MailStore::at_boot(None).unwrap(),
    ] {
        let (planner, reviewer) = (address("planner", "alice"), address("reviewer", "alice"));
        let bobs = address("reviewer", "bob");
        let send = |to| store.put(&planner, to, &text("hello"));
        let ids: Vec<_> = (0..HELD).map(|_| id(send(&reviewer))).collect();
        assert_eq!(send(&reviewer), Ok(Delivery::Full));
        id(send(&bobs));

        for read in [ids[7], ids[3]] {
            store.read(&reviewer, read).unwrap().unwrap();
        }
        id(send(&reviewer));
        assert!(store.read(&reviewer, ids[3]).unwrap().is_none());
        assert!(store.read(&reviewer, ids[7]).unwrap().is_some());
        id(send(&reviewer));
        assert!(store.read(&reviewer, ids[7]).unwrap().is_none());
        assert_eq!(send(&reviewer), Ok(Delivery::Full));
        assert_eq!(store.list(&reviewer).unwrap().len(), HELD as usize);
    }
}

#[test]
fn mail_survives_the_step_from_the_schema_before_it_and_a_restart_and_an_older_gateway_refuses() {
    let directory = tempfile::tempdir().unwrap();
    let before = &STEPS[..4];
    let (planner, reviewer) = (address("planner", "bob"), address("reviewer", "alice"));
    let patch = serde_json::from_value(serde_json::json!({"set": {"progressDetail": "off"}}));
    durable(directory.path(), before)
        .store
        .patch_settings(&reviewer.principal, &reviewer.agent, patch.unwrap())
        .unwrap();
    let (seen, waiting) = {
        let acquired = durable(directory.path(), STEPS);
        assert_eq!(
            acquired.report.migration.unwrap().from,
            SchemaVersion::new(4)
        );
        let kept = acquired
            .store
            .settings(&reviewer.principal, &reviewer.agent)
            .unwrap();
        assert_eq!(kept.as_value()["progressDetail"], "off");
        let store = MailStore::at_boot(Some(&acquired.store)).unwrap();
        let seen = id(store.put(&planner, &reviewer, &text("first")));
        let waiting = id(store.put(&planner, &reviewer, &text("second")));
        store.read(&reviewer, seen).unwrap().unwrap();
        (seen, waiting)
    };
    let settings = DurableSettings {
        path: directory.path().join("state.sqlite"),
        sync: SyncMode::Normal,
    };
    assert!(matches!(
        acquire_with(&settings, before),
        Err(StoreError::SchemaTooNew { found, known })
            if found == SchemaVersion::CURRENT && known == SchemaVersion::new(4)
    ));

    let acquired = durable(directory.path(), STEPS);
    let store = MailStore::at_boot(Some(&acquired.store)).unwrap();
    let unread = store.list(&reviewer).unwrap();
    assert_eq!(unread.len(), 1);
    assert_eq!(unread[0].id, waiting.to_string());
    assert_eq!(
        store.read(&reviewer, waiting).unwrap().unwrap().text,
        "second"
    );
    assert_eq!(store.read(&reviewer, seen).unwrap().unwrap().text, "first");
    assert!(id(store.put(&planner, &reviewer, &text("third"))).row() > waiting.row());
}

#[test]
fn a_send_that_fails_halfway_keeps_the_mail_it_would_have_pushed_out_and_stops_the_store() {
    let directory = tempfile::tempdir().unwrap();
    let (planner, reviewer) = (address("planner", "alice"), address("reviewer", "alice"));
    let oldest = {
        let mut acquired = durable(directory.path(), STEPS);
        let store = MailStore::at_boot(Some(&acquired.store)).unwrap();
        let ids: Vec<_> = (0..HELD)
            .map(|_| id(store.put(&planner, &reviewer, &text("hello"))))
            .collect();
        store.read(&reviewer, ids[0]).unwrap().unwrap();
        acquired
            .store
            .hold_for_test()
            .execute_batch(
                "CREATE TEMP TRIGGER cut BEFORE INSERT ON main.agent_mail
                 BEGIN SELECT RAISE(ABORT, 'cut'); END;",
            )
            .unwrap();
        assert_eq!(
            store.put(&planner, &reviewer, &text("hello")),
            Err(StoreFailed)
        );
        assert!(matches!(
            acquired.fatal.0.try_recv(),
            Ok(StoreError::Sqlite { code: Some(_), .. })
        ));
        assert!(matches!(store.unread(&reviewer), Err(StoreFailed)));
        ids[0]
    };
    let acquired = durable(directory.path(), STEPS);
    let store = MailStore::at_boot(Some(&acquired.store)).unwrap();
    assert!(store.read(&reviewer, oldest).unwrap().is_some());
    id(store.put(&planner, &reviewer, &text("hello")));
}

fn day(day: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs((20_000 + day) * 24 * 60 * 60)
}

#[test]
fn only_a_mailbox_absent_for_thirty_days_in_a_row_loses_its_mail_and_the_log_names_it() {
    let directory = tempfile::tempdir().unwrap();
    let acquired = durable(directory.path(), STEPS);
    let store = MailStore::at_boot(Some(&acquired.store)).unwrap();
    let marks = || acquired.store.meta_for_test(ABSENT_SINCE).len();
    let (kept, gone) = (address("planner", "alice"), address("reviewer", "alice"));
    let person = address("planner", "bob");
    for to in [&kept, &gone, &person] {
        let read = id(store.put(&kept, to, &text("read text")));
        store.read(to, read).unwrap().unwrap();
        id(store.put(&kept, to, &text("unread text")));
    }
    let holds = |mailbox: &MailAddress| store.list(mailbox).unwrap().len();
    let (capture, _guard) = capture_spans();
    let expired =
        || capture.events_where("dekopon_gatewayd", &[("message", "gateway.mail.expired")]);
    let away = |at| {
        acquired
            .store
            .expire_absent_mail(day(at), |mailbox| *mailbox == kept)
            .unwrap();
    };
    let back = |at| {
        acquired
            .store
            .expire_absent_mail(day(at), |_| true)
            .unwrap()
    };

    away(0);
    assert_eq!(marks(), 2);
    away(29);
    assert_eq!((holds(&gone), holds(&person), marks()), (1, 1, 2));
    back(29);
    assert_eq!(marks(), 0);

    away(40);
    away(60);
    back(60);
    away(61);
    away(81);
    assert_eq!((holds(&gone), holds(&person)), (1, 1));

    back(200);
    away(300);
    away(100);
    away(329);
    assert_eq!((holds(&gone), holds(&person)), (1, 1));
    assert!(expired().is_empty());

    away(330);
    assert_eq!((holds(&gone), holds(&person), marks()), (0, 0, 0));
    assert_eq!(holds(&kept), 1);
    let logged: Vec<_> = expired()
        .iter()
        .map(|event| {
            let field = |name| event.field(name).unwrap().to_owned();
            (field("mail.to"), field("mail.count"))
        })
        .collect();
    assert_eq!(
        logged,
        [("planner@bob", "2"), ("reviewer@alice", "2")]
            .map(|(to, count)| (to.to_owned(), count.to_owned()))
    );
    assert!(!capture.text().contains("read text"));
}

#[test]
fn a_mailbox_back_before_any_check_keeps_its_mail_however_old_its_mark() {
    let directory = tempfile::tempdir().unwrap();
    let acquired = durable(directory.path(), STEPS);
    let store = MailStore::at_boot(Some(&acquired.store)).unwrap();
    let reviewer = address("reviewer", "alice");
    id(store.put(&reviewer, &reviewer, &text("hello")));
    acquired
        .store
        .expire_absent_mail(day(0), |_| false)
        .unwrap();
    acquired
        .store
        .expire_absent_mail(day(90), |_| true)
        .unwrap();
    assert_eq!(store.list(&reviewer).unwrap().len(), 1);
    assert!(acquired.store.meta_for_test(ABSENT_SINCE).is_empty());
}

#[test]
fn a_store_that_marks_absent_mailboxes_still_opens_at_schema_seven() {
    let directory = tempfile::tempdir().unwrap();
    let seven = &STEPS[..7];
    let reviewer = address("reviewer", "alice");
    {
        let acquired = durable(directory.path(), seven);
        let store = MailStore::at_boot(Some(&acquired.store)).unwrap();
        id(store.put(&reviewer, &reviewer, &text("hello")));
        acquired
            .store
            .expire_absent_mail(day(0), |_| false)
            .unwrap();
    }
    let acquired = durable(directory.path(), seven);
    assert_eq!(acquired.report.schema, SchemaVersion::new(7));
    assert!(acquired.report.migration.is_none());
    assert_eq!(acquired.store.meta_for_test(ABSENT_SINCE).len(), 1);
    let store = MailStore::at_boot(Some(&acquired.store)).unwrap();
    assert_eq!(store.list(&reviewer).unwrap().len(), 1);
}
