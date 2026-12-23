use crate::store::{
    DurableSettings, LegacyInputs, SyncMode,
    testing::{MigrationStep, STEPS, acquire_with},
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
    acquire_with(&settings, &LegacyInputs::default(), steps).unwrap()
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
        for reader in [&reviewer, &bobs] {
            assert!(store.opened(reader).unwrap().is_none());
        }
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
        assert!(store.opened(&reviewer).unwrap().is_none());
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
        acquire_with(&settings, &LegacyInputs::default(), before),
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
        assert!(store.opened(&reviewer).unwrap().is_none());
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
