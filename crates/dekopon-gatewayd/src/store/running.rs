use std::io::{BufRead as _, BufReader};

use super::*;

#[derive(Clone)]
pub(crate) struct Running {
    pub(crate) store: Arc<DurableStore>,
    pub(crate) name: String,
}

pub(crate) enum Write {
    Step,
    Output,
}

pub(crate) struct Rows<'a> {
    db: &'a rusqlite::Connection,
    name: &'a str,
    at: i64,
}

impl DurableStore {
    pub(crate) fn running(self: &Arc<Self>, name: String) -> Running {
        Running {
            store: Arc::clone(self),
            name,
        }
    }

    pub(crate) fn names(&self, pattern: &str) -> Vec<String> {
        self.serving(|db| {
            let mut query =
                db.prepare("SELECT name FROM running WHERE seq=0 AND name GLOB ?1 ORDER BY name")?;
            Ok(query
                .query_map([pattern], |row| row.get(0))?
                .collect::<Result<_, _>>()?)
        })
        .unwrap_or_default()
    }
}

impl Running {
    pub(crate) fn job_number(name: &str) -> Option<u64> {
        name.strip_prefix("job-")?
            .strip_suffix(".jsonl")?
            .parse()
            .ok()
    }

    pub(crate) fn read(&self) -> Result<(SystemTime, Vec<Vec<u8>>), StoreFailed> {
        self.store.serving(|db| {
            let mut query =
                db.prepare("SELECT written_ms, line FROM running WHERE name=?1 ORDER BY seq")?;
            let mut rows = query.query([&self.name])?;
            let mut written = UNIX_EPOCH;
            let mut lines = Vec::new();
            while let Some(row) = rows.next()? {
                written = UNIX_EPOCH + Duration::from_millis(row.get::<_, i64>(0)?.unsigned_abs());
                lines.push(row.get(1)?);
            }
            Ok((written, lines))
        })
    }

    pub(crate) fn rows<'a>(&'a self, db: &'a rusqlite::Transaction<'_>) -> Rows<'a> {
        Rows {
            db,
            name: &self.name,
            at: i64::try_from(millis(SystemTime::now())).unwrap_or(i64::MAX),
        }
    }

    pub(crate) fn write(
        &self,
        kind: Write,
        change: impl FnOnce(&Rows<'_>) -> Result<(), StoreError>,
    ) -> Result<(), StoreFailed> {
        self.store.serving(|db| {
            let relax = match kind {
                Write::Step => false,
                Write::Output => self.store.sync == SyncMode::Full,
            };
            if relax {
                db.pragma_update(None, "synchronous", SyncMode::Normal.pragma())?;
            }
            let tx = db.transaction()?;
            change(&self.rows(&tx))?;
            #[cfg(test)]
            if tx.pragma_query_value(None, "synchronous", |row| row.get::<_, i32>(0))? == 2 {
                self.store
                    .waiting
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            tx.commit()?;
            if relax {
                db.pragma_update(None, "synchronous", self.store.sync.pragma())?;
            }
            Ok(())
        })
    }

    pub(crate) fn append(&self, line: &impl serde::Serialize) {
        self.write(Write::Step, |rows| rows.append(line).map(drop))
            .unwrap_or(());
    }

    pub(crate) fn remove(&self) {
        self.write(Write::Step, |rows| rows.remove()).unwrap_or(());
    }
}

impl Rows<'_> {
    pub(crate) fn remove(&self) -> Result<(), StoreError> {
        self.remove_named(self.name)
    }

    pub(crate) fn remove_named(&self, name: &str) -> Result<(), StoreError> {
        self.db
            .execute("DELETE FROM running WHERE name=?1", [name])?;
        Ok(())
    }

    pub(crate) fn start(&self, first: &impl serde::Serialize) -> Result<(), StoreError> {
        self.insert(0, &serde_json::to_vec(first).map_err(io::Error::from)?)
    }

    fn insert(&self, seq: i64, bytes: &[u8]) -> Result<(), StoreError> {
        self.db.execute(
            "INSERT INTO running VALUES (?1, ?2, ?3, ?4)",
            params![self.name, seq, self.at, bytes],
        )?;
        Ok(())
    }

    pub(crate) fn append(&self, line: &impl serde::Serialize) -> Result<usize, StoreError> {
        let bytes = serde_json::to_vec(line).map_err(io::Error::from)?;
        // A late delivery note must not recreate a job withdrawn by a stop.
        self.db.execute(
            "INSERT INTO running SELECT name, seq+1, ?2, ?3 FROM running
            WHERE name=?1 ORDER BY seq DESC LIMIT 1",
            params![self.name, self.at, bytes],
        )?;
        Ok(bytes.len() + 1)
    }

    pub(crate) fn amend<T: serde::de::DeserializeOwned + serde::Serialize>(
        &self,
        change: impl FnOnce(&mut T) -> io::Result<()>,
    ) -> Result<(), StoreError> {
        let bytes: Vec<u8> = self.db.query_row(
            "SELECT line FROM running WHERE name=?1 AND seq=0",
            [self.name],
            |row| row.get(0),
        )?;
        let mut first = serde_json::from_slice(&bytes).map_err(io::Error::from)?;
        change(&mut first)?;
        self.db.execute(
            "UPDATE running SET line=?2 WHERE name=?1 AND seq=0",
            params![
                self.name,
                serde_json::to_vec(&first).map_err(io::Error::from)?
            ],
        )?;
        Ok(())
    }
}

pub(super) fn transfer(
    db: &mut rusqlite::Connection,
    path: &Path,
    sync: SyncMode,
    reserved_job: &mut u64,
) -> Result<Vec<PathBuf>, StoreError> {
    let dir = path.with_file_name("running");
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound || dir == path => {
            return Ok(Vec::new());
        }
        Err(error) => return Err(StoreError::from(error).at(&dir)),
    };
    db.pragma_update(None, "synchronous", SyncMode::Full.pragma())?;
    let mut copied = Vec::new();
    let mut tx = db.transaction()?;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.ends_with(".jsonl") || !(name.starts_with("turn-") || name.starts_with("job-")) {
            continue;
        }
        let path = entry.path();
        if !tx
            .prepare("SELECT 1 FROM running WHERE name=?1")?
            .exists([name])?
        {
            let save = tx.savepoint()?;
            let copy = || -> Result<(), StoreError> {
                if !entry.file_type()?.is_file() {
                    return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
                }
                let file = fs::File::open(&path)?;
                let rows = Rows {
                    db: &save,
                    name,
                    at: i64::try_from(millis(file.metadata()?.modified()?)).unwrap_or(i64::MAX),
                };
                for (seq, line) in (0..).zip(BufReader::new(file).split(b'\n')) {
                    rows.insert(seq, &line?)?;
                }
                Ok(())
            };
            if let Err(error) = copy() {
                if let StoreError::Io { kind, .. } = error {
                    if let Some(id) = Running::job_number(name) {
                        *reserved_job = (*reserved_job).max(id);
                    }
                    dekopon_core::warn_event!(event: "gateway_running_import_failed", class: kind, path = %path.display());
                    continue;
                }
                return Err(error);
            }
            save.commit()?;
        }
        copied.push(path);
    }
    tx.commit()?;
    db.pragma_update(None, "synchronous", sync.pragma())?;
    Ok(copied)
}
