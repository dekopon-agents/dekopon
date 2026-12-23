use std::io;

use dekopon_model_token_governor::{
    AdmittedCall, HistoryRow, Metering, Openings, RowId, Tokens, UnixMillis,
};
use rusqlite::{Connection, Transaction, TransactionBehavior, params};

use super::{DurableStore, StoreError, StoreFailed, mail::identifier};

impl DurableStore {
    pub(crate) fn restore_spend(
        &self,
        metering: &Metering,
    ) -> Result<(Openings, Vec<HistoryRow>), StoreError> {
        self.read_spend(metering)
            .map_err(|error| error.at(&self.path))
    }

    fn read_spend(&self, metering: &Metering) -> Result<(Openings, Vec<HistoryRow>), StoreError> {
        let now = metering.now();
        let mut connection = self.connection.lock();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // The meters charge a call when it settles, so a call the last process left open settles now.
        transaction.execute(
            "UPDATE budgeted_calls SET settled_ms = max(admitted_ms, ?1), tokens = estimate
             WHERE settled_ms IS NULL",
            [now.0],
        )?;
        let since = now.saturating_sub(metering.lookback(now));
        let old = settled_before(&transaction, since)?;
        let openings = carry_forward(&transaction, metering, now, since, &old)?;
        let rows = settled_before(&transaction, UnixMillis(i64::MAX))?;
        transaction.commit()?;
        Ok((openings, rows))
    }

    pub(crate) fn call_admitted(&self, call: AdmittedCall<'_>) -> Result<RowId, StoreFailed> {
        self.serving(|connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let since = call.at.saturating_sub(call.metering.lookback(call.at));
            let old = settled_before(&transaction, since)?;
            if !old.is_empty() {
                carry_forward(&transaction, call.metering, call.at, since, &old)?;
            }
            transaction
                .prepare_cached(
                    "INSERT INTO budgeted_calls (agent, model, admitted_ms, estimate)
                     VALUES (?1, ?2, ?3, ?4)",
                )?
                .execute(params![
                    call.agent.as_str(),
                    call.model,
                    call.at.0,
                    call.estimate.0.cast_signed()
                ])?;
            let row = RowId(transaction.last_insert_rowid());
            transaction.commit()?;
            Ok(row)
        })
    }

    pub(crate) fn call_settled(
        &self,
        row: RowId,
        at: UnixMillis,
        tokens: Tokens,
    ) -> Result<(), StoreFailed> {
        self.serving(|connection| {
            connection
                .prepare_cached(
                    "UPDATE budgeted_calls SET settled_ms = ?2, tokens = ?3 WHERE id = ?1",
                )?
                .execute(params![row.0, at.0, tokens.0.cast_signed()])?;
            Ok(())
        })
    }
}

fn settled_before(
    connection: &Connection,
    until: UnixMillis,
) -> Result<Vec<HistoryRow>, StoreError> {
    let rows = connection
        .prepare_cached(
            "SELECT agent, model, settled_ms, tokens FROM budgeted_calls WHERE settled_ms < ?1",
        )?
        .query_map([until.0], |row| {
            Ok(HistoryRow {
                agent: identifier(row, 0)?,
                model: row.get(1)?,
                at: UnixMillis(row.get(2)?),
                tokens: Tokens(row.get::<_, i64>(3)?.cast_unsigned()),
            })
        })?
        .collect::<Result<_, _>>()?;
    Ok(rows)
}

fn carry_forward(
    transaction: &Transaction<'_>,
    metering: &Metering,
    now: UnixMillis,
    since: UnixMillis,
    old: &[HistoryRow],
) -> Result<Openings, StoreError> {
    let stored = transaction
        .prepare_cached("SELECT agent, meters FROM budget_openings")?
        .query_map([], |row| {
            Ok((identifier(row, 0)?, row.get::<_, String>(1)?))
        })?
        .map(|row| {
            let (agent, meters) = row?;
            Ok((
                agent,
                serde_json::from_str(&meters).map_err(io::Error::from)?,
            ))
        })
        .collect::<Result<Openings, StoreError>>()?;
    let openings = metering.openings_after(now, &stored, old);
    for agent in stored.keys().filter(|agent| !openings.contains_key(agent)) {
        transaction.execute(
            "DELETE FROM budget_openings WHERE agent = ?1",
            [agent.as_str()],
        )?;
    }
    for (agent, meters) in &openings {
        if stored.get(agent) != Some(meters) {
            let meters = serde_json::to_string(meters).map_err(io::Error::from)?;
            transaction
                .prepare_cached(
                    "INSERT OR REPLACE INTO budget_openings (agent, meters) VALUES (?1, ?2)",
                )?
                .execute(params![agent.as_str(), meters])?;
        }
    }
    transaction
        .prepare_cached("DELETE FROM budgeted_calls WHERE settled_ms < ?1")?
        .execute([since.0])?;
    Ok(openings)
}

#[cfg(test)]
mod tests {
    use std::{io, sync::mpsc, thread, time::Duration};

    use super::super::{DurableSettings, DurableStore, LegacyInputs, StoreFailed, SyncMode};

    #[test]
    fn a_write_waiting_behind_a_failed_one_is_refused() {
        let directory = tempfile::tempdir().unwrap();
        let settings = DurableSettings {
            path: directory.path().join("state.sqlite"),
            sync: SyncMode::Off,
        };
        let acquired = DurableStore::acquire(&settings, &LegacyInputs::default()).unwrap();
        let store = &acquired.store;
        let failing = store.connection.lock();
        let (sender, started) = mpsc::channel();
        thread::scope(|scope| {
            let waiting = scope.spawn(move || {
                sender.send(()).unwrap();
                store.serving(|_| Ok(()))
            });
            started.recv().unwrap();
            thread::sleep(Duration::from_millis(50));
            store.failed(io::Error::from(io::ErrorKind::Other).into());
            drop(failing);
            assert_eq!(waiting.join().unwrap(), Err(StoreFailed));
        });
    }
}
