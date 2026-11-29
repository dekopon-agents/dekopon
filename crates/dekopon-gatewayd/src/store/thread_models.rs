use dekopon_core::{AgentId, PrincipalId};
use rusqlite::{TransactionBehavior, params};

use super::{ConversationKey, DurableStore, StoreError, StoreFailed};

impl DurableStore {
    pub(crate) fn pin_private_thread_model(
        &self,
        principal: &PrincipalId,
        agent: &AgentId,
        conversation: &ConversationKey,
        preferred: &str,
    ) -> Result<String, StoreFailed> {
        if self.fatal.first.lock().is_none() {
            return Err(StoreFailed);
        }
        self.private_thread_model(principal, agent, conversation, preferred)
            .map_err(|error| {
                self.failed(error);
                StoreFailed
            })
    }

    fn private_thread_model(
        &self,
        principal: &PrincipalId,
        agent: &AgentId,
        conversation: &ConversationKey,
        preferred: &str,
    ) -> Result<String, StoreError> {
        let mut connection = self.connection.lock();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let key = conversation.to_string();
        transaction.execute(
            "INSERT INTO private_thread_models (principal, agent, conversation, alias)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (principal, agent, conversation) DO NOTHING",
            params![principal.as_str(), agent.as_str(), key, preferred],
        )?;
        let alias = transaction.query_row(
            "SELECT alias FROM private_thread_models
             WHERE principal = ?1 AND agent = ?2 AND conversation = ?3",
            params![principal.as_str(), agent.as_str(), key],
            |row| row.get(0),
        )?;
        transaction.commit()?;
        Ok(alias)
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Barrier, thread};

    use dekopon_broker_protocol::{Conversation, ConversationKind};

    use super::*;
    use crate::store::{DurableSettings, LegacyInputs, SyncMode};

    fn conversation(thread: &str) -> ConversationKey {
        ConversationKey::of(
            &"slack-test".parse().unwrap(),
            &Conversation {
                kind: ConversationKind::DirectMessage,
                container: Some("t0123abc".to_owned()),
                id: "d0123abc".to_owned(),
                thread: Some(thread.to_owned()),
            },
        )
    }

    #[test]
    fn one_model_wins_the_thread_race_and_survives_restart() {
        let directory = tempfile::tempdir().unwrap();
        let settings = DurableSettings {
            path: directory.path().join("thread-models.sqlite"),
            sync: SyncMode::Normal,
        };
        let inputs = LegacyInputs::default();
        let owner = "alice".parse().unwrap();
        let agent = "reviewer".parse().unwrap();
        let first = conversation("1700000000.000001");
        let pin = {
            let store = DurableStore::acquire(&settings, &inputs).unwrap().store;
            let start = Barrier::new(2);
            thread::scope(|scope| {
                let compete = |model| {
                    let (start, store, owner, agent, first) =
                        (&start, &store, &owner, &agent, &first);
                    scope.spawn(move || {
                        start.wait();
                        store
                            .pin_private_thread_model(owner, agent, first, model)
                            .unwrap()
                    })
                };
                let left = compete("registered-a");
                let right = compete("registered-b");
                let pin = left.join().unwrap();
                assert_eq!(pin, right.join().unwrap());
                pin
            })
        };

        let store = DurableStore::acquire(&settings, &inputs).unwrap().store;
        let bob = "bob".parse().unwrap();
        let second = conversation("1700000000.000009");
        for (principal, conversation, expected) in [
            (&owner, &first, pin.as_str()),
            (&owner, &second, "registered-c"),
            (&bob, &first, "registered-c"),
        ] {
            assert_eq!(
                store
                    .pin_private_thread_model(principal, &agent, conversation, "registered-c")
                    .unwrap(),
                expected
            );
        }
    }
}
