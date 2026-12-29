use super::{DurableStore, StoreError, StoreFailed, millis};
use crate::children::HelperId;
use rusqlite::params;
use std::time::SystemTime;

fn timestamp(time: SystemTime) -> i64 {
    i64::try_from(millis(time)).unwrap_or(i64::MAX)
}

impl DurableStore {
    pub(crate) fn save_helper(
        &self,
        id: HelperId,
        identity: &impl serde::Serialize,
        request: &str,
        pending: &[&str],
    ) -> Result<(), StoreFailed> {
        self.serving(|db| {
            let identity = serde_json::to_string(identity)?;
            let pending = serde_json::to_string(pending)?;
            db.execute(
                "INSERT OR REPLACE INTO helper_histories (id, updated_ms, identity, request, pending)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![id.to_string(), timestamp(SystemTime::now()), identity, request, pending],
            )?;
            Ok(())
        })
    }

    pub(crate) fn waiting_for_helper(
        &self,
        parent: HelperId,
        child: HelperId,
    ) -> Result<(), StoreFailed> {
        self.serving(|db| {
            db.execute(
                "UPDATE helper_histories SET identity = json_insert(identity, '$.waiting[#]', json(?2)) WHERE id = ?1",
                params![parent.to_string(), child.0.to_string()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn helper_message(
        &self,
        id: HelperId,
        text: &str,
        files: &crate::asset::SharedFiles,
    ) -> Result<(), StoreFailed> {
        self.serving(|db| {
            db.execute(
                "UPDATE helper_histories SET pending = json_insert(pending, '$[#]', ?2), updated_ms = ?3, identity = json_set(identity, '$.files', json(?4)) WHERE id = ?1",
                params![id.to_string(), text, timestamp(SystemTime::now()), serde_json::to_string(files)?],
            )?;
            Ok(())
        })
    }

    pub(crate) fn open_helper_room(&self, ids: &[HelperId], room: &str) -> Result<(), StoreFailed> {
        self.serving(|db| {
            let tx = db.transaction()?;
            for id in ids {
                tx.execute(
                    "UPDATE helper_histories SET identity = json_set(identity, '$.room', ?2) WHERE id = ?1",
                    params![id.to_string(), room],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
    }

    pub(crate) fn forget_helpers(&self, memory: &str) -> Result<(), StoreFailed> {
        self.serving(|db| {
            db.execute(
                "DELETE FROM helper_histories WHERE json_extract(identity, '$.memory') = ?1
                 OR json_extract(identity, '$.room') = ?1",
                [memory],
            )?;
            Ok(())
        })
    }

    pub(crate) fn remove_helper(&self, id: HelperId) -> Result<(), StoreFailed> {
        self.serving(|db| {
            db.execute(
                "DELETE FROM helper_histories WHERE id = ?1",
                [id.to_string()],
            )?;
            Ok(())
        })
    }

    pub(crate) fn read_helpers(
        &self,
        since: SystemTime,
        mut load: impl FnMut(&str, &str, &str, u64) -> Result<bool, serde_json::Error>,
    ) -> Result<(), StoreError> {
        let mut read = || -> Result<(), StoreError> {
            let mut connection = self.connection.lock();
            let tx = connection.transaction()?;
            tx.execute(
                "DELETE FROM helper_histories WHERE updated_ms <= ?1",
                [timestamp(since)],
            )?;
            let mut stmt = tx.prepare(
                "SELECT id, identity, request, pending, updated_ms FROM helper_histories ORDER BY updated_ms DESC, rowid DESC",
            )?;
            let mut rows = stmt.query([])?;
            let mut discarded = Vec::new();
            while let Some(row) = rows.next()? {
                if !load(
                    &row.get::<_, String>(1)?,
                    &row.get::<_, String>(2)?,
                    &row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?.cast_unsigned(),
                )? {
                    discarded.push(row.get::<_, String>(0)?);
                }
            }
            drop(rows);
            drop(stmt);
            for id in discarded {
                tx.execute("DELETE FROM helper_histories WHERE id = ?1", [id])?;
            }
            tx.commit()?;
            Ok(())
        };
        read().map_err(|error| error.at(&self.path))
    }
}
