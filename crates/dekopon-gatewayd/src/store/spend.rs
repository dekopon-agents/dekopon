use dekopon_model_token_governor::{AdmittedCall, HistoryRow, RowId, Tokens, UnixMillis};
use rusqlite::{Connection, TransactionBehavior, params};

use super::{DurableStore, StoreError, StoreFailed, mail::identifier};

impl DurableStore {
    pub(crate) fn restore_spend(
        &self,
        now: UnixMillis,
        since: UnixMillis,
    ) -> Result<Vec<HistoryRow>, StoreError> {
        let mut connection = self.connection.lock();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // The meters charge a call when it settles, so a call the last process left open settles now.
        transaction.execute(
            "UPDATE budgeted_calls SET settled_ms = max(admitted_ms, ?1), tokens = estimate
             WHERE settled_ms IS NULL",
            [now.0],
        )?;
        forget(&transaction, since)?;
        let rows = transaction
            .prepare("SELECT agent, model, settled_ms, tokens FROM budgeted_calls")?
            .query_map([], |row| {
                let tokens: i64 = row.get(3)?;
                Ok(HistoryRow {
                    agent: identifier(row, 0)?,
                    model: row.get(1)?,
                    at: UnixMillis(row.get(2)?),
                    tokens: Tokens(u64::try_from(tokens).map_err(|_negative| {
                        rusqlite::Error::IntegralValueOutOfRange(3, tokens)
                    })?),
                })
            })?
            .collect::<Result<_, _>>()?;
        transaction.commit()?;
        Ok(rows)
    }

    pub(crate) fn call_admitted(&self, call: AdmittedCall<'_>) -> Result<RowId, StoreFailed> {
        self.serving(|connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            forget(&transaction, call.keep_since)?;
            transaction
                .prepare_cached(
                    "INSERT INTO budgeted_calls (agent, model, admitted_ms, estimate)
                     VALUES (?1, ?2, ?3, ?4)",
                )?
                .execute(params![
                    call.agent.as_str(),
                    call.model,
                    call.at.0,
                    integer(call.estimate)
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
                .execute(params![row.0, at.0, integer(tokens)])?;
            Ok(())
        })
    }
}

fn forget(connection: &Connection, since: UnixMillis) -> Result<(), StoreError> {
    connection
        .prepare_cached("DELETE FROM budgeted_calls WHERE settled_ms < ?1")?
        .execute([since.0])?;
    Ok(())
}

fn integer(tokens: Tokens) -> i64 {
    i64::try_from(tokens.0).unwrap_or(i64::MAX)
}
