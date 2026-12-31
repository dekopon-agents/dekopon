use std::{io, ops::Range};

use dekopon_model_token_governor::{
    AdmittedCall, HistoryRow, LimitChange, Metering, Openings, RowId, Settlement, Tokens,
    UnixMillis,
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
        transaction.execute(
            "UPDATE budgeted_calls SET settled_ms = max(admitted_ms, ?1), tokens = estimate
             WHERE settled_ms IS NULL",
            [now.0],
        )?;
        metering.advance_windows(now);
        let mut rows = Vec::new();
        collect(
            &transaction,
            UnixMillis(i64::MIN)..UnixMillis(i64::MAX),
            &mut rows,
        )?;
        let openings = carry_forward(&transaction, metering, now, &rows)?;
        transaction.commit()?;
        Ok((
            openings,
            rows.into_iter()
                .filter_map(|(_, row)| metering.retains(&row).then_some(row))
                .collect(),
        ))
    }

    pub(crate) fn call_admitted(&self, call: AdmittedCall<'_>) -> Result<RowId, StoreFailed> {
        self.serving(|connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let mut old = Vec::new();
            for range in call.metering.advance_windows(call.at) {
                collect(&transaction, range, &mut old)?;
            }
            if !old.is_empty() {
                carry_forward(&transaction, call.metering, call.at, &old)?;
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

    pub(crate) fn reload_limits(&self, change: LimitChange<'_>) -> Result<(), StoreFailed> {
        self.serving(|connection| {
            let openings = change.apply();
            if !openings.is_empty() {
                let transaction =
                    connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                for (agent, meters) in &openings {
                    save_opening(&transaction, agent, meters)?;
                }
                transaction.commit()?;
            }
            Ok(())
        })
    }

    pub(crate) fn call_settled(&self, settlement: Settlement<'_>) -> Result<(), StoreFailed> {
        self.serving(|connection| {
            // Reload must never include a debit whose row would still recover as an estimate.
            let (row, at, tokens) = settlement.finish();
            connection
                .prepare_cached(
                    "UPDATE budgeted_calls SET settled_ms = ?2, tokens = ?3 WHERE id = ?1",
                )?
                .execute(params![row.0, at.0, tokens.0.cast_signed()])?;
            Ok(())
        })
    }
}

fn collect(
    connection: &Connection,
    range: Range<UnixMillis>,
    rows: &mut Vec<(RowId, HistoryRow)>,
) -> Result<(), StoreError> {
    let mut statement = connection.prepare_cached(
        "SELECT id, agent, model, settled_ms, tokens FROM budgeted_calls
         WHERE settled_ms >= ?1 AND settled_ms < ?2",
    )?;
    let mut query = statement.query(params![range.start.0, range.end.0])?;
    while let Some(row) = query.next()? {
        rows.push((
            RowId(row.get(0)?),
            HistoryRow {
                agent: identifier(row, 1)?,
                model: row.get(2)?,
                at: UnixMillis(row.get(3)?),
                tokens: Tokens(row.get::<_, i64>(4)?.cast_unsigned()),
            },
        ));
    }
    Ok(())
}

fn carry_forward(
    transaction: &Transaction<'_>,
    metering: &Metering,
    now: UnixMillis,
    rows: &[(RowId, HistoryRow)],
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
    let openings = metering.openings_after(now, &stored, rows);
    for agent in stored.keys().filter(|agent| !openings.contains_key(agent)) {
        transaction.execute(
            "DELETE FROM budget_openings WHERE agent = ?1",
            [agent.as_str()],
        )?;
    }
    for (agent, meters) in &openings {
        if stored.get(agent) != Some(meters) {
            save_opening(transaction, agent, meters)?;
        }
    }
    let mut delete = transaction.prepare_cached("DELETE FROM budgeted_calls WHERE id = ?1")?;
    for (id, row) in rows {
        if !metering.retains(row) {
            delete.execute([id.0])?;
        }
    }
    Ok(openings)
}

fn save_opening(
    transaction: &Transaction<'_>,
    agent: &dekopon_core::AgentId,
    meters: &[dekopon_model_token_governor::Opening],
) -> Result<(), StoreError> {
    let meters = serde_json::to_string(meters).map_err(io::Error::from)?;
    transaction
        .prepare_cached("INSERT OR REPLACE INTO budget_openings (agent, meters) VALUES (?1, ?2)")?
        .execute(params![agent.as_str(), meters])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{io, sync::mpsc, thread, time::Duration};

    use super::super::{DurableSettings, DurableStore, StoreFailed, SyncMode};

    #[test]
    fn a_write_waiting_behind_a_failed_one_is_refused() {
        let directory = tempfile::tempdir().unwrap();
        let settings = DurableSettings {
            path: directory.path().join("state.sqlite"),
            sync: SyncMode::Off,
        };
        let acquired = DurableStore::acquire(&settings).unwrap();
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
