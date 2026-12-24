use std::sync::Arc;

use dekopon_core::{AgentId, PrincipalId};
use rusqlite::{Connection, OptionalExtension as _, TransactionBehavior, params};
use thiserror::Error;

use crate::{
    config::ModelConfig,
    settings::{Overrides, Owner, Patch, PatchError, PrivateThread, ThreadTurn, ValidatedPatch},
};

use super::{DurableStore, StoreError, StoreFailed};

#[derive(Debug, Error)]
pub(crate) enum SettingsWriteError {
    #[error(transparent)]
    Patch(#[from] PatchError),
    #[error("the durable settings store is unavailable")]
    Store,
}

impl DurableStore {
    pub(crate) fn settings(
        &self,
        owner: impl Into<Owner>,
        agent: &AgentId,
    ) -> Result<Overrides, StoreFailed> {
        load(&self.connection.lock(), &owner.into(), agent).map_err(|error| {
            self.failed(error);
            StoreFailed
        })
    }

    pub(crate) fn thread_settings(
        &self,
        principal: &PrincipalId,
        agent: &AgentId,
        thread: &PrivateThread,
    ) -> Result<(Overrides, Option<Arc<ModelConfig>>), StoreFailed> {
        if self.fatal.first.lock().is_none() {
            return Err(StoreFailed);
        }
        let connection = self.connection.lock();
        let settings = match thread.turn {
            ThreadTurn::Opening(_) | ThreadTurn::Reply => {
                load(&connection, &principal.into(), agent)
            }
            ThreadTurn::Background => Ok(Overrides::default()),
        };
        let result = settings.and_then(|overrides| {
            let pinned: Option<String> = connection
                .query_row(
                    "SELECT model FROM private_thread_models WHERE principal = ?1 AND conversation = ?2",
                    params![principal.as_str(), thread.stem],
                    |row| row.get(0),
                )
                .optional()?;
            let model = match (pinned, &thread.turn) {
                (Some(name), _) => thread.choices.get(&name),
                (None, ThreadTurn::Reply | ThreadTurn::Background) => None,
                (None, ThreadTurn::Opening(default)) => {
                    let model = overrides.thread_model().and_then(|name| thread.choices.get(name));
                    connection.execute(
                        "INSERT INTO private_thread_models (principal, conversation, model) VALUES (?1, ?2, ?3)",
                        params![principal.as_str(), thread.stem, model.unwrap_or(default).name()],
                    )?;
                    model
                }
            };
            Ok((overrides, model.cloned()))
        });
        drop(connection);
        result.map_err(|error| {
            self.failed(error);
            StoreFailed
        })
    }

    pub(crate) fn patch_settings(
        &self,
        owner: impl Into<Owner>,
        agent: &AgentId,
        patch: Patch,
    ) -> Result<Overrides, SettingsWriteError> {
        let owner = owner.into();
        let preview = patch.preview;
        let patch = patch.validate()?;
        if preview {
            let mut overrides = self
                .settings(owner, agent)
                .map_err(|StoreFailed| SettingsWriteError::Store)?;
            overrides.apply(patch);
            return Ok(overrides);
        }
        self.commit_settings(&owner, agent, patch)
    }

    fn commit_settings(
        &self,
        owner: &Owner,
        agent: &AgentId,
        patch: ValidatedPatch,
    ) -> Result<Overrides, SettingsWriteError> {
        if self.fatal.first.lock().is_none() {
            return Err(SettingsWriteError::Store);
        }
        let result = update(&mut self.connection.lock(), owner, agent, patch);
        result.map_err(|error| {
            self.failed(error);
            SettingsWriteError::Store
        })
    }
}

struct Statements {
    load: &'static str,
    delete: &'static str,
    save: &'static str,
}

impl Statements {
    const fn of(owner: &Owner) -> Self {
        match owner {
            Owner::Person(_) => Self {
                load: "SELECT overrides FROM personal_settings WHERE principal = ?1 AND agent = ?2",
                delete: "DELETE FROM personal_settings WHERE principal = ?1 AND agent = ?2",
                save:
                    "INSERT INTO personal_settings (principal, agent, overrides) VALUES (?1, ?2, ?3)
                 ON CONFLICT (principal, agent) DO UPDATE SET overrides = excluded.overrides",
            },
            Owner::Room(_) => Self {
                load: "SELECT overrides FROM room_settings WHERE room = ?1 AND agent = ?2",
                delete: "DELETE FROM room_settings WHERE room = ?1 AND agent = ?2",
                save: "INSERT INTO room_settings (room, agent, overrides) VALUES (?1, ?2, ?3)
                 ON CONFLICT (room, agent) DO UPDATE SET overrides = excluded.overrides",
            },
        }
    }
}

fn load(connection: &Connection, owner: &Owner, agent: &AgentId) -> Result<Overrides, StoreError> {
    let stored: Option<String> = connection
        .query_row(
            Statements::of(owner).load,
            params![owner.key(), agent.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let values = stored
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(std::io::Error::from)?
        .unwrap_or_default();
    Ok(Overrides::from_value(values))
}

fn update(
    connection: &mut Connection,
    owner: &Owner,
    agent: &AgentId,
    patch: ValidatedPatch,
) -> Result<Overrides, StoreError> {
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(StoreError::from)?;
    let mut overrides = load(&transaction, owner, agent)?;
    overrides.apply(patch);
    if overrides.as_value().is_empty() {
        transaction
            .execute(
                Statements::of(owner).delete,
                params![owner.key(), agent.as_str()],
            )
            .map_err(StoreError::from)?;
    } else {
        let value = serde_json::to_string(overrides.as_value())
            .map_err(std::io::Error::from)
            .map_err(StoreError::from)?;
        transaction
            .execute(
                Statements::of(owner).save,
                params![owner.key(), agent.as_str(), value],
            )
            .map_err(StoreError::from)?;
    }
    transaction.commit().map_err(StoreError::from)?;
    Ok(overrides)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use crate::progress::ProgressDetail;
    use crate::store::schema::{STEPS, SchemaVersion};

    use super::*;

    #[test]
    fn a_failed_thread_pin_stops_the_turn_and_reports_the_store_error() {
        use crate::store::{DurableSettings, LegacyInputs, SyncMode};
        let directory = tempfile::tempdir().unwrap();
        let mut acquired = DurableStore::acquire(
            &DurableSettings {
                path: directory.path().join("state.sqlite"),
                sync: SyncMode::Normal,
            },
            &LegacyInputs::default(),
        )
        .unwrap();
        let thread = PrivateThread {
            stem: "reviewer/thread".to_owned(),
            turn: ThreadTurn::Opening(crate::tests::journal_route().model),
            choices: Arc::default(),
        };
        acquired
            .store
            .hold_for_test()
            .pragma_update(None, "query_only", true)
            .unwrap();
        assert!(matches!(
            acquired.store.thread_settings(
                &"alice".parse().unwrap(),
                &"reviewer".parse().unwrap(),
                &thread
            ),
            Err(StoreFailed)
        ));
        assert!(matches!(
            acquired.fatal.0.try_recv(),
            Ok(StoreError::Sqlite { code: Some(_), .. })
        ));
    }

    #[test]
    fn settings_migration_preserves_prior_data_and_patches_only_the_owned_row() {
        let mut db = Connection::open_in_memory().unwrap();
        let transaction = db.transaction().unwrap();
        SchemaVersion::EMPTY
            .migrate(&transaction, &STEPS[..1])
            .unwrap();
        transaction.commit().unwrap();
        db.execute("INSERT INTO meta VALUES ('prior-record', 'preserved')", [])
            .unwrap();
        let version = SchemaVersion::read(&db).unwrap();
        let transaction = db.transaction().unwrap();
        assert_eq!(
            version.migrate(&transaction, STEPS).unwrap(),
            SchemaVersion::CURRENT
        );
        transaction.commit().unwrap();
        let prior: String = db
            .query_row(
                "SELECT value FROM meta WHERE name = 'prior-record'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(prior, "preserved");

        let alice = "alice".parse::<PrincipalId>().unwrap();
        let bob = "bob".parse::<PrincipalId>().unwrap();
        let agent = "reviewer".parse::<AgentId>().unwrap();
        db.execute(
            "INSERT INTO personal_settings VALUES (?1, ?2, ?3)",
            params![alice.as_str(), agent.as_str(), r#"{"retired":true}"#],
        )
        .unwrap();
        let set: Patch =
            serde_json::from_value(json!({"set": {"progressDetail": "detailed"}})).unwrap();
        let updated = update(&mut db, &(&alice).into(), &agent, set.validate().unwrap()).unwrap();
        assert_eq!(updated.progress_detail(), Some(ProgressDetail::Detailed));
        assert_eq!(updated.as_value()["retired"], true);
        assert!(
            load(&db, &(&bob).into(), &agent)
                .unwrap()
                .as_value()
                .is_empty()
        );

        let invalid: Patch = serde_json::from_value(
            json!({"set": {"progressDetail": "off"}, "reset": ["progressDetail"]}),
        )
        .unwrap();
        assert!(matches!(
            invalid.validate(),
            Err(PatchError::SetAndReset(names)) if names == ["progressDetail"]
        ));
        assert_eq!(
            load(&db, &(&alice).into(), &agent)
                .unwrap()
                .progress_detail(),
            Some(ProgressDetail::Detailed)
        );
        let reset: Patch = serde_json::from_value(json!({"reset": ["progressDetail"]})).unwrap();
        let reset = update(&mut db, &(&alice).into(), &agent, reset.validate().unwrap()).unwrap();
        assert_eq!(reset.progress_detail(), None);
        assert_eq!(reset.as_value()["retired"], true);
    }

    #[test]
    fn a_rooms_choice_arrives_with_its_own_step_and_leaves_a_persons_as_it_was() {
        use crate::store::{DurableSettings, LegacyInputs, SyncMode, testing::acquire_with};
        use dekopon_broker_protocol::{Conversation, ConversationKind};

        let directory = tempfile::tempdir().unwrap();
        let settings = DurableSettings {
            path: directory.path().join("settings.sqlite"),
            sync: SyncMode::Normal,
        };
        let open = |steps| acquire_with(&settings, &LegacyInputs::default(), steps);
        let alice = "alice".parse::<PrincipalId>().unwrap();
        let agent = "reviewer".parse::<AgentId>().unwrap();
        let choose = |detail: &str| -> Patch {
            serde_json::from_value(json!({"set": {"progressDetail": detail}})).unwrap()
        };
        let room = |thread: Option<&str>| {
            let conversation = Conversation {
                kind: ConversationKind::Channel,
                container: None,
                id: "c0123abc".to_owned(),
                thread: thread.map(str::to_owned),
            };
            Owner::of("team-chat", &conversation, Some(&alice)).unwrap()
        };
        let before = open(&STEPS[..6]).unwrap();
        before
            .store
            .patch_settings(&alice, &agent, choose("off"))
            .unwrap();
        drop(before);
        let upgraded = open(STEPS).unwrap();
        upgraded
            .store
            .patch_settings(room(Some("1700000000.000001")), &agent, choose("detailed"))
            .unwrap();
        drop(upgraded);

        let restarted = open(STEPS).unwrap();
        let saved = |owner: Owner| {
            let saved = restarted.store.settings(owner, &agent).unwrap();
            saved.progress_detail()
        };
        assert_eq!(saved((&alice).into()), Some(ProgressDetail::Off));
        assert_eq!(saved(room(None)), Some(ProgressDetail::Detailed));
    }

    #[test]
    fn restarting_with_an_invalid_override_restores_the_authored_default() {
        use super::super::{DurableSettings, LegacyInputs, SyncMode};
        use crate::settings::Defaults;

        let directory = tempfile::tempdir().unwrap();
        let settings = DurableSettings {
            path: directory.path().join("settings.sqlite"),
            sync: SyncMode::Normal,
        };
        let owner = "alice".parse::<PrincipalId>().unwrap();
        let agent = "reviewer".parse::<AgentId>().unwrap();
        {
            let acquired = DurableStore::acquire(&settings, &LegacyInputs::default()).unwrap();
            acquired
                .store
                .connection
                .lock()
                .execute(
                    "INSERT INTO personal_settings VALUES (?1, ?2, ?3)",
                    params![
                        owner.as_str(),
                        agent.as_str(),
                        r#"{"progressDetail":"retired"}"#
                    ],
                )
                .unwrap();
        }

        let acquired = DurableStore::acquire(&settings, &LegacyInputs::default()).unwrap();
        let saved = acquired.store.settings(&owner, &agent).unwrap();
        let view = json!(saved.view(Defaults {
            progress_detail: ProgressDetail::Plain,
            has_authored_prompt: false,
            private_prompt_overrides: false,
            ..Defaults::default()
        }));
        assert_eq!(view["effective"]["progressDetail"], "plain");
        assert_eq!(view["overrides"]["progressDetail"]["value"], "retired");
        assert_eq!(
            view["overrides"]["progressDetail"]["status"],
            "invalidValue"
        );
    }

    #[test]
    fn concurrent_patches_for_two_owners_keep_separate_values() {
        use super::super::{DurableSettings, LegacyInputs, SyncMode};
        use std::{sync::Barrier, thread};

        let directory = tempfile::tempdir().unwrap();
        let acquired = DurableStore::acquire(
            &DurableSettings {
                path: directory.path().join("settings.sqlite"),
                sync: SyncMode::Normal,
            },
            &LegacyInputs::default(),
        )
        .unwrap();
        let store = &acquired.store;
        let agent = "reviewer".parse::<AgentId>().unwrap();
        let owners = [
            ("alice", ProgressDetail::Off),
            ("bob", ProgressDetail::Detailed),
        ];
        let start = Barrier::new(owners.len());
        thread::scope(|scope| {
            for (owner, detail) in owners {
                let (agent, start) = (&agent, &start);
                scope.spawn(move || {
                    let patch =
                        serde_json::from_value(json!({"set": {"progressDetail": detail}})).unwrap();
                    start.wait();
                    store
                        .patch_settings(&owner.parse().unwrap(), agent, patch)
                        .unwrap();
                });
            }
        });
        for (owner, detail) in owners {
            assert_eq!(
                store
                    .settings(&owner.parse().unwrap(), &agent)
                    .unwrap()
                    .progress_detail(),
                Some(detail)
            );
        }
    }

    #[test]
    fn concurrent_disjoint_patches_merge_on_an_initially_absent_row() {
        use std::{sync::Barrier, thread};

        #[derive(serde::Serialize)]
        struct FixtureValues {
            #[serde(skip_serializing_if = "Option::is_none")]
            flag: Option<bool>,
            #[serde(skip_serializing_if = "Option::is_none")]
            order: Option<i64>,
        }

        let directory = tempfile::tempdir().unwrap();
        let acquired = DurableStore::acquire(
            &super::super::DurableSettings {
                path: directory.path().join("settings.sqlite"),
                sync: super::super::SyncMode::Normal,
            },
            &super::super::LegacyInputs::default(),
        )
        .unwrap();
        let owner = "alice".parse::<PrincipalId>().unwrap();
        let agent = "reviewer".parse::<AgentId>().unwrap();
        let store = acquired.store;
        assert!(
            store
                .settings(&owner, &agent)
                .unwrap()
                .as_value()
                .is_empty()
        );

        let start = Barrier::new(2);
        thread::scope(|scope| {
            for values in [
                FixtureValues {
                    flag: Some(true),
                    order: None,
                },
                FixtureValues {
                    flag: None,
                    order: Some(7),
                },
            ] {
                let store = &store;
                let (owner, agent, start) = (&owner, &agent, &start);
                scope.spawn(move || {
                    let patch = ValidatedPatch::fixture(values);
                    start.wait();
                    store.commit_settings(&owner.into(), agent, patch).unwrap();
                });
            }
        });

        let saved = store.settings(&owner, &agent).unwrap();
        assert_eq!(saved.as_value()["flag"], true);
        assert_eq!(saved.as_value()["order"], 7);
    }
}
