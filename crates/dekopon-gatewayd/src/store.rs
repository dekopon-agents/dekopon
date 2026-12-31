mod helpers;
mod lock;
mod mail;
mod record;
mod running;
pub(crate) use running::{Running, Write};
mod schema;
mod settings;
mod spend;
pub(crate) use mail::{Delivery, Listed, MailAddress, MailStore, MailText, Message};
pub(crate) use settings::SettingsWriteError;

use std::{
    collections::BTreeMap,
    fs::{self, DirBuilder, OpenOptions},
    io,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use dekopon_concurrency::Mutex;
use rusqlite::{OpenFlags, OptionalExtension, TransactionBehavior, ffi, params};
use serde::Deserialize;
use thiserror::Error;
use tokio::sync::oneshot;

use crate::{memory::journal::FollowMarker, transport::ThreadClaim};

pub use record::ConversationKey;
use record::RecordVersion;
pub(crate) use record::Snapshot;
pub(crate) use record::wake_id;
pub(crate) use record::{
    AnchorRow, CameDue, Change, CheckOutput, CheckState, FollowRow, JobPhase, JobRow, Owed,
    PendingDelivery, ReminderState, RepeatCheck, RepeatRow, WaitLine, WakeRow, WakeRowKind,
    WatchRow,
};
pub use schema::SchemaVersion;
use schema::{STEPS, Step};

const RETENTION: Duration = Duration::from_secs(30 * 24 * 60 * 60);
const FOLLOW_STOP: &str = "follow-stop/";
const FIRST_SERVED: &str = "first-served";

#[derive(Default)]
pub(crate) struct FollowStops(BTreeMap<String, (SystemTime, bool)>);

impl FollowStops {
    pub(crate) fn covering(&mut self, key: &str, asked: SystemTime) -> Option<SystemTime> {
        let (at, needed) = self.0.get_mut(key)?;
        if asked > *at {
            return None;
        }
        *needed = true;
        Some(*at)
    }
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("a saved helper conversation could not be encoded or decoded")]
    Helper(#[from] serde_json::Error),
    #[error("{}", io_failure(path.as_deref(), *kind))]
    Io {
        path: Option<PathBuf>,
        kind: io::ErrorKind,
    },
    #[error("{}", sqlite_failure(path.as_deref(), *code, reason))]
    Sqlite {
        path: Option<PathBuf>,
        code: Option<i32>,
        reason: String,
    },
    #[error("another gateway owns the durable store at {path}")]
    Owned { path: PathBuf },
    #[error("the gateway could not release the durable store before the shutdown deadline")]
    ShutdownTimeout,
    #[error("the final chat checkpoint task failed")]
    CheckpointTask(#[source] dekopon_core::TaskOutcome),
    #[error("the durable store schema {found} is newer than this gateway's {known}")]
    SchemaTooNew {
        found: SchemaVersion,
        known: SchemaVersion,
    },
    #[error("migrating the durable store from schema {from} failed; restore {backup} to roll back")]
    MigrationFailed {
        from: SchemaVersion,
        backup: PathBuf,
        #[source]
        source: Box<StoreError>,
    },
    #[error(
        "this release can't read {} of the durable store's records, so its upgrade was undone and it is still at schema {from}; {backup} is a copy from before the upgrade and holds the same records",
        records.len()
    )]
    UpgradeUndone {
        from: SchemaVersion,
        records: Vec<ConversationKey>,
        backup: PathBuf,
    },
    #[error(
        "this release can't read {} of the durable store's records; {backup} is a copy of the store as it is and holds the same records",
        records.len()
    )]
    Unupgradable {
        records: Vec<ConversationKey>,
        backup: PathBuf,
    },
    #[error("a durable record did not parse")]
    Corrupt { conversation: ConversationKey },
}

impl StoreError {
    pub(crate) const fn category(&self) -> &'static str {
        match self {
            Self::Helper(_) => "helper",
            Self::Io { .. } => "io",
            Self::Sqlite { .. } => "sqlite",
            Self::Owned { .. } => "owned",
            Self::ShutdownTimeout => "shutdown-timeout",
            Self::CheckpointTask(_) => "checkpoint-task",
            Self::SchemaTooNew { .. } => "schema-too-new",
            Self::MigrationFailed { .. } => "migration-failed",
            Self::UpgradeUndone { .. } => "upgrade-undone",
            Self::Unupgradable { .. } => "unupgradable",
            Self::Corrupt { .. } => "corrupt",
        }
    }

    fn at(mut self, file: &Path) -> Self {
        match &mut self {
            Self::Io { path, .. } | Self::Sqlite { path, .. } => {
                path.get_or_insert_with(|| file.to_path_buf());
            }
            Self::Helper(_)
            | Self::Owned { .. }
            | Self::ShutdownTimeout
            | Self::CheckpointTask(_)
            | Self::SchemaTooNew { .. }
            | Self::MigrationFailed { .. }
            | Self::UpgradeUndone { .. }
            | Self::Unupgradable { .. }
            | Self::Corrupt { .. } => {}
        }
        self
    }
}

fn io_failure(path: Option<&Path>, kind: io::ErrorKind) -> String {
    match (path, kind) {
        (Some(path), io::ErrorKind::StorageFull) => disk_full(path),
        (Some(path), kind) => format!("could not read or write {}: {kind}", path.display()),
        (None, kind) => format!("could not read or write the in-memory store: {kind}"),
    }
}

fn sqlite_failure(path: Option<&Path>, code: Option<i32>, reason: &str) -> String {
    let Some(path) = path else {
        return format!("the in-memory store failed: {reason}");
    };
    match code.map(|code| code & 0xff) {
        Some(ffi::SQLITE_FULL) => disk_full(path),
        Some(ffi::SQLITE_CORRUPT | ffi::SQLITE_NOTADB) => format!(
            "the durable store at {} is damaged ({reason}). Move it and any {}-wal beside it away, \
             then restore a copy, or start without what it held: pending wakes, jobs, followed \
             threads, settings and mail.",
            path.display(),
            path.file_name().unwrap_or_default().display()
        ),
        Some(_) | None => format!("the durable store at {} failed: {reason}", path.display()),
    }
}

fn disk_full(path: &Path) -> String {
    format!(
        "the durable store at {} can't be written: the disk is full. Free some space, then start \
         the gateway again.",
        path.display()
    )
}

impl From<io::Error> for StoreError {
    fn from(error: io::Error) -> Self {
        Self::Io {
            path: None,
            kind: error.kind(),
        }
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite {
            path: None,
            code: error.sqlite_error().map(|error| error.extended_code.get()),
            reason: error.to_string(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum SyncMode {
    Off,
    #[default]
    Normal,
    Full,
}

impl SyncMode {
    const fn pragma(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::Normal => "NORMAL",
            Self::Full => "FULL",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Durability {
    Durable,
    Memory,
}

#[derive(Clone, Debug)]
pub(crate) struct DurableSettings {
    pub(crate) path: PathBuf,
    pub(crate) sync: SyncMode,
}

pub(crate) enum Persistence {
    Durable(Box<Acquired>),
    Memory,
}

pub(crate) struct DurableStore {
    path: PathBuf,
    connection: Mutex<rusqlite::Connection>,
    sync: SyncMode,
    pub(crate) reserved_job: u64,
    #[cfg(test)]
    pub(crate) waiting: std::sync::atomic::AtomicUsize,
    migrated: bool,
    // Drop SQLite before releasing the sidecar, then close the fatal channel to signal release.
    _owner: dekopon_concurrency::FileLockGuard,
    fatal: StoreFatal,
}

pub(crate) struct Acquired {
    pub(crate) store: Arc<DurableStore>,
    pub(crate) report: BootReport,
    pub(crate) fatal: FatalWatch,
}

pub(crate) struct Restored {
    pub(crate) wakes: Vec<(ConversationKey, WakeRow)>,
    pub(crate) follows: Vec<(Option<ConversationKey>, FollowRow)>,
    pub(crate) ownership: Vec<(ConversationKey, ThreadClaim)>,
    pub(crate) interrupted_jobs: Vec<(ConversationKey, JobRow)>,
}

pub(crate) struct BootReport {
    pub(crate) schema: SchemaVersion,
    pub(crate) migration: Option<Migrated>,
    pub(crate) old_wakes: Option<PathBuf>,
}

pub(crate) struct Migrated {
    pub(crate) from: SchemaVersion,
    pub(crate) backup: PathBuf,
}

struct StoreFatal {
    first: Mutex<Option<oneshot::Sender<StoreError>>>,
}

pub(crate) struct FatalWatch(oneshot::Receiver<StoreError>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct StoreFailed;

#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Raised {
    First,
    Already,
}

impl Persistence {
    pub(crate) fn at_boot(settings: Option<&DurableSettings>) -> Result<Self, StoreError> {
        match settings {
            Some(settings) => Ok(Self::Durable(Box::new(DurableStore::acquire(settings)?))),
            None => Ok(Self::Memory),
        }
    }
}

impl DurableStore {
    pub(crate) fn acquire(settings: &DurableSettings) -> Result<Acquired, StoreError> {
        Self::acquire_with(settings, STEPS)
    }

    fn acquire_with(settings: &DurableSettings, steps: &[Step]) -> Result<Acquired, StoreError> {
        Self::open(settings, steps)
            .and_then(|(acquired, files)| {
                if !files.is_empty() {
                    let dir = settings.path.with_file_name("running");
                    for path in &files {
                        fs::remove_file(path).map_err(|error| StoreError::from(error).at(path))?;
                    }
                    fs::File::open(dir)?.sync_all()?;
                }
                Ok(acquired)
            })
            .map_err(|error| error.at(&settings.path))
    }

    fn open(
        settings: &DurableSettings,
        steps: &[Step],
    ) -> Result<(Acquired, Vec<PathBuf>), StoreError> {
        let path = &settings.path;
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)
                .map_err(|error| StoreError::from(error).at(parent))?;
        }
        let owner = lock::sidecar(path)?;
        OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)?;
        let mut connection = rusqlite::Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        lock::own(&mut connection, path, settings.sync)?;
        let (schema, migration) = upgrade(&mut connection, path, steps)?;
        let mut reserved_job = 0;
        let files = running::transfer(&mut connection, path, settings.sync, &mut reserved_job)?;
        let (sender, receiver) = oneshot::channel();
        Ok((
            Acquired {
                store: Arc::new(Self {
                    path: path.clone(),
                    connection: Mutex::new("gateway.store", connection),
                    sync: settings.sync,
                    reserved_job,
                    #[cfg(test)]
                    waiting: Default::default(),
                    migrated: migration.is_some(),
                    _owner: owner,
                    fatal: StoreFatal {
                        first: Mutex::new("store.first_error", Some(sender)),
                    },
                }),
                report: BootReport {
                    schema,
                    migration,
                    old_wakes: Some(path.with_file_name("wakes.jsonl"))
                        .filter(|old| old != path && fs::symlink_metadata(old).is_ok()),
                },
                fatal: FatalWatch(receiver),
            },
            files,
        ))
    }

    #[cfg(test)]
    pub(crate) fn restore(&self, now: SystemTime) -> Result<Restored, StoreError> {
        self.restore_for(now, None)
    }

    pub(crate) fn restore_for(
        &self,
        now: SystemTime,
        routes: Option<&crate::routes::RoutingTable>,
    ) -> Result<Restored, StoreError> {
        self.read_back(now, routes)
            .map_err(|error| error.at(&self.path))
    }

    fn read_back(
        &self,
        now: SystemTime,
        routes: Option<&crate::routes::RoutingTable>,
    ) -> Result<Restored, StoreError> {
        let now_ms = millis(now);
        let retention_ms = u64::try_from(RETENTION.as_millis()).unwrap_or(u64::MAX);
        let mut connection = self.connection.lock();
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut restored = Restored {
            wakes: Vec::new(),
            follows: Vec::new(),
            ownership: Vec::new(),
            interrupted_jobs: Vec::new(),
        };
        let records = read_records(&transaction)?;
        for (key, stored) in records {
            let mut snapshot = stored.map_err(|()| StoreError::Corrupt {
                conversation: key.clone(),
            })?;
            let mut changed = false;
            for wake in &mut snapshot.wakes {
                if let WakeRowKind::Once { state } = &mut wake.kind
                    && wake.next_at_ms <= now_ms
                    && let Some(routes) = routes
                {
                    let next = state
                        .at_destination(routes.saved_destination(&wake.anchor), &wake.anchor.agent);
                    changed |= next != *state;
                    *state = next;
                }
                changed |= wake.bound_news();
            }
            changed |= snapshot.expire(now_ms, retention_ms);
            if changed {
                write_record(&transaction, &key, &snapshot, now_ms)?;
            }
            for wake in snapshot.wakes {
                restored.wakes.push((key.clone(), wake));
            }
            for follow in snapshot.follows {
                restored.follows.push((Some(key.clone()), follow));
            }
            for claim in snapshot.ownership {
                restored.ownership.push((key.clone(), claim));
            }
            for job in snapshot.jobs {
                restored.interrupted_jobs.push((key.clone(), job));
            }
        }
        transaction.execute(
            "DELETE FROM retained_follows WHERE json_extract(marker, '$.untilMs') <= ?1",
            [i64::try_from(now_ms).unwrap_or(i64::MAX)],
        )?;
        let mut statement = transaction.prepare("SELECT key, marker FROM retained_follows")?;
        let follows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        drop(statement);
        for (key, marker) in follows {
            if let Ok(marker) = serde_json::from_str::<FollowMarker>(&marker) {
                restored.follows.push((None, FollowRow { key, marker }));
            }
        }
        transaction.commit()?;
        Ok(restored)
    }

    pub(crate) fn commit(
        &self,
        changes: Vec<(ConversationKey, Change)>,
    ) -> Result<(), StoreFailed> {
        self.commit_with(changes, |_| Ok(()))
    }

    pub(crate) fn commit_with(
        &self,
        changes: Vec<(ConversationKey, Change)>,
        extra: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<(), StoreError>,
    ) -> Result<(), StoreFailed> {
        if changes.is_empty() {
            return Ok(());
        }
        let now_ms = millis(SystemTime::now());
        let mut grouped: BTreeMap<ConversationKey, Vec<Change>> = BTreeMap::new();
        for (key, change) in changes {
            grouped.entry(key).or_default().push(change);
        }
        self.serving(|connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for (key, changes) in grouped {
                let mut snapshot = read_record(&transaction, &key)?.unwrap_or_default();
                for change in changes {
                    snapshot.apply(change);
                }
                write_record(&transaction, &key, &snapshot, now_ms)?;
            }
            extra(&transaction)?;
            transaction.commit()?;
            Ok(())
        })
    }

    pub(crate) fn stop_bids(&self, key: &str, at: SystemTime) -> Result<(), StoreFailed> {
        self.serving(|db| save_follow_stop(db, key, at))
    }

    pub(crate) fn recover_follow_stops(
        &self,
        apply: impl FnOnce(&mut FollowStops),
    ) -> Result<(), StoreError> {
        let read = || -> Result<(), StoreError> {
            let mut connection = self.connection.lock();
            let prune = !self.has_failed();
            let tx = connection.transaction()?;
            let mut query = tx.prepare("SELECT name, value FROM meta WHERE name GLOB ?1")?;
            let mut rows = query.query([format!("{FOLLOW_STOP}*")])?;
            let mut stops = FollowStops::default();
            while let Some(row) = rows.next()? {
                let name: String = row.get(0)?;
                let nanos =
                    serde_json::from_str(&row.get::<_, String>(1)?).map_err(io::Error::from)?;
                let at = UNIX_EPOCH + Duration::from_nanos(nanos);
                stops
                    .0
                    .insert(name.trim_start_matches(FOLLOW_STOP).to_owned(), (at, false));
            }
            drop(rows);
            drop(query);
            apply(&mut stops);
            for (key, (_, needed)) in stops.0 {
                if prune && !needed {
                    tx.execute(
                        "DELETE FROM meta WHERE name = ?1",
                        [format!("{FOLLOW_STOP}{key}")],
                    )?;
                }
            }
            tx.commit()?;
            Ok(())
        };
        read().map_err(|error| error.at(&self.path))
    }

    pub(crate) fn leave_follow(
        &self,
        follow: &str,
        owner: Option<&ConversationKey>,
        stopped_at: Option<SystemTime>,
    ) -> Result<(), StoreFailed> {
        self.serving(|db| {
            let transaction = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            Self::erase_follow(&transaction, follow, owner)?;
            if let Some(at) = stopped_at {
                save_follow_stop(&transaction, follow, at)?;
            }
            transaction.commit()?;
            Ok(())
        })
    }

    fn erase_follow(
        transaction: &rusqlite::Transaction<'_>,
        follow: &str,
        owner: Option<&ConversationKey>,
    ) -> Result<(), StoreError> {
        let mut statement = transaction.prepare(
            "SELECT key FROM conversations WHERE EXISTS (
                SELECT 1 FROM json_each(snapshot, '$.follows') AS marker
                WHERE json_extract(marker.value, '$.key') = ?1
            )",
        )?;
        let mut homes = statement
            .query_map([follow], |row| row.get::<_, String>(0))?
            .map(|key| key.map(ConversationKey::stored))
            .collect::<Result<Vec<_>, _>>()?;
        drop(statement);
        if let Some(owner) = owner
            && !homes.contains(owner)
        {
            homes.push(owner.clone());
        }
        let now = millis(SystemTime::now());
        for home in homes {
            if let Some(mut snapshot) = read_record(transaction, &home)? {
                let change = if Some(&home) == owner {
                    Change::Leave {
                        follow: follow.to_owned(),
                    }
                } else {
                    Change::Unfollow {
                        follow: follow.to_owned(),
                    }
                };
                snapshot.apply(change);
                write_record(transaction, &home, &snapshot, now)?;
            }
        }
        transaction.execute("DELETE FROM retained_follows WHERE key = ?1", [follow])?;
        Ok(())
    }

    pub(crate) fn forget_retained_follow(&self, key: &str) -> Result<(), StoreFailed> {
        let result = self
            .connection
            .lock()
            .execute("DELETE FROM retained_follows WHERE key = ?1", [key])
            .map(drop)
            .map_err(StoreError::from);
        result.map_err(|error| {
            self.failed(error);
            StoreFailed
        })
    }

    pub(crate) fn retain_follow(&self, key: &str, marker: FollowMarker) -> Result<(), StoreFailed> {
        let result = serde_json::to_string(&marker)
            .map_err(|error| StoreError::from(io::Error::from(error)))
            .and_then(|marker| {
                self.connection
                    .lock()
                    .execute(
                        "INSERT OR REPLACE INTO retained_follows (key, marker) VALUES (?1, ?2)",
                        params![key, marker],
                    )
                    .map(drop)
                    .map_err(StoreError::from)
            });
        result.map_err(|error| {
            self.failed(error);
            StoreFailed
        })
    }

    pub(crate) fn first_served(&self, at: SystemTime) -> Result<(), StoreFailed> {
        if !self.migrated {
            return Ok(());
        }
        let result = self
            .connection
            .lock()
            .execute(
                "INSERT OR IGNORE INTO meta (name, value) VALUES (?1, ?2)",
                params![
                    format!("{FIRST_SERVED}-{}", SchemaVersion::CURRENT),
                    millis(at).to_string()
                ],
            )
            .map(drop)
            .map_err(StoreError::from);
        result.map_err(|error| {
            self.failed(error);
            StoreFailed
        })
    }

    pub(crate) fn read_meta<T: serde::de::DeserializeOwned>(
        &self,
        name: &str,
    ) -> Result<Option<T>, StoreFailed> {
        self.serving(|connection| read_meta(connection, name))
    }

    pub(crate) fn update_meta<T: serde::de::DeserializeOwned + serde::Serialize + Default>(
        &self,
        name: &str,
        change: impl FnOnce(&mut T),
    ) -> Result<(), StoreFailed> {
        self.serving(|connection| {
            let mut value = read_meta(connection, name)?.unwrap_or_default();
            change(&mut value);
            write_meta(connection, name, &value)
        })
    }

    pub(crate) fn write_meta<T: serde::Serialize>(
        &self,
        name: &str,
        snapshot: impl FnOnce() -> Option<T>,
    ) -> Result<(), StoreFailed> {
        self.serving(|connection| {
            if let Some(value) = snapshot() {
                write_meta(connection, name, &value)?;
            }
            Ok(())
        })
    }

    #[track_caller]
    fn serving<T>(
        &self,
        work: impl FnOnce(&mut rusqlite::Connection) -> Result<T, StoreError>,
    ) -> Result<T, StoreFailed> {
        // Checked and marked under the connection lock, so no write follows a failed one.
        let mut connection = self.connection.lock();
        if self.has_failed() {
            return Err(StoreFailed);
        }
        work(&mut connection).map_err(|error| {
            self.failed(error);
            StoreFailed
        })
    }

    pub(crate) fn has_failed(&self) -> bool {
        self.fatal.first.lock().is_none()
    }

    fn failed(&self, error: StoreError) {
        let error = error.at(&self.path);
        dekopon_core::error_event!(
            event: "gateway_store_failed",
            class: error.category(),
            error: &error
        );
        match self.raise(error) {
            Raised::First | Raised::Already => {}
        }
    }

    fn raise(&self, error: StoreError) -> Raised {
        match self.fatal.first.lock().take() {
            Some(sender) => {
                drop(sender.send(error));
                Raised::First
            }
            None => Raised::Already,
        }
    }
}

fn read_meta<T: serde::de::DeserializeOwned>(
    connection: &rusqlite::Connection,
    name: &str,
) -> Result<Option<T>, StoreError> {
    let value: Option<String> = connection
        .query_row("SELECT value FROM meta WHERE name = ?1", [name], |row| {
            row.get(0)
        })
        .optional()?;
    value
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|error| StoreError::from(io::Error::from(error)))
}

fn write_meta(
    connection: &rusqlite::Connection,
    name: &str,
    value: &impl serde::Serialize,
) -> Result<(), StoreError> {
    let value =
        serde_json::to_string(value).map_err(|error| StoreError::from(io::Error::from(error)))?;
    connection.execute(
        "INSERT OR REPLACE INTO meta (name, value) VALUES (?1, ?2)",
        params![name, value],
    )?;
    Ok(())
}

impl FatalWatch {
    pub(crate) async fn released(self) -> Result<(), StoreError> {
        match dekopon_concurrency::wait("gateway.store_release", self.0).await {
            Ok(error) => Err(error),
            Err(_closed) => Ok(()),
        }
    }

    pub(crate) async fn failed(&mut self) -> StoreError {
        match (&mut self.0).await {
            Ok(error) => error,
            Err(_) => std::future::pending().await,
        }
    }
}

fn upgrade(
    connection: &mut rusqlite::Connection,
    path: &Path,
    steps: &[Step],
) -> Result<(SchemaVersion, Option<Migrated>), StoreError> {
    let found = SchemaVersion::read(connection)?;
    let known = SchemaVersion::latest(steps);
    if found > known {
        return Err(StoreError::SchemaTooNew { found, known });
    }
    if found == known {
        check_records(connection, path, found)?;
        return Ok((found, None));
    }
    let backup = (found != SchemaVersion::EMPTY)
        .then(|| backup(connection, path, found))
        .transpose()?;
    let migrate = |connection: &mut rusqlite::Connection| {
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version = found.migrate(&transaction, steps)?;
        if let Some(backup) = &backup {
            let records = unreadable_records(&transaction)?;
            if !records.is_empty() {
                return Err(StoreError::UpgradeUndone {
                    from: found,
                    records,
                    backup: backup.clone(),
                });
            }
        }
        transaction.commit()?;
        Ok::<_, StoreError>(version)
    };
    let version = match (migrate(connection), backup) {
        (Ok(version), backup) => (version, backup),
        (Err(undone @ StoreError::UpgradeUndone { .. }), _) => return Err(undone),
        (Err(source), Some(backup)) => {
            return Err(StoreError::MigrationFailed {
                from: found,
                backup,
                source: Box::new(source.at(path)),
            });
        }
        (Err(source), None) => return Err(source),
    };
    match version {
        (version, Some(backup)) => {
            tracing::info!(
                name: "gateway.store.migrated",
                { store.schema.from = %found,
                store.schema.to = %version },
                "gateway.store.migrated"
            );
            Ok((
                version,
                Some(Migrated {
                    from: found,
                    backup,
                }),
            ))
        }
        (version, None) => Ok((version, None)),
    }
}

fn backup(
    connection: &rusqlite::Connection,
    path: &Path,
    version: SchemaVersion,
) -> Result<PathBuf, StoreError> {
    let backup = version.backup_path(path);
    let mut partial = backup.clone().into_os_string();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    let target = partial.to_str().ok_or_else(|| StoreError::Io {
        path: Some(partial.clone()),
        kind: io::ErrorKind::InvalidFilename,
    })?;
    match fs::remove_file(&partial) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            return Err(StoreError::from(error).at(&partial));
        }
        _ => {}
    }
    // VACUUM INTO fills an empty file and keeps its mode; a file it creates takes the umask's.
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&partial)
        .map_err(|error| StoreError::from(error).at(&partial))?;
    connection.execute("VACUUM INTO ?1", [target])?;
    fs::rename(&partial, &backup).map_err(|error| StoreError::from(error).at(&backup))?;
    Ok(backup)
}

fn check_records(
    connection: &rusqlite::Connection,
    path: &Path,
    schema: SchemaVersion,
) -> Result<(), StoreError> {
    let records = unreadable_records(connection)?;
    if records.is_empty() {
        return Ok(());
    }
    Err(StoreError::Unupgradable {
        records,
        backup: backup(connection, path, schema)?,
    })
}

fn unreadable_records(
    connection: &rusqlite::Connection,
) -> Result<Vec<ConversationKey>, StoreError> {
    Ok(read_records(connection)?
        .into_iter()
        .filter_map(|(key, snapshot)| snapshot.is_err().then_some(key))
        .collect())
}

type Stored = Result<Snapshot, ()>;

fn read_records(
    connection: &rusqlite::Connection,
) -> Result<Vec<(ConversationKey, Stored)>, StoreError> {
    let mut statement = connection.prepare("SELECT key, version, snapshot FROM conversations")?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;
    let mut records = Vec::new();
    for row in rows {
        let (key, version, snapshot) = row?;
        records.push((ConversationKey::stored(key), decode(version, &snapshot)));
    }
    Ok(records)
}

fn decode(version: i64, snapshot: &str) -> Stored {
    match RecordVersion::of(version) {
        Some(version) if version == RecordVersion::CURRENT => {
            serde_json::from_str(snapshot).map_err(drop)
        }
        Some(_) | None => Err(()),
    }
}

fn read_record(
    connection: &rusqlite::Connection,
    key: &ConversationKey,
) -> Result<Option<Snapshot>, StoreError> {
    let stored: Option<(i64, String)> = connection
        .query_row(
            "SELECT version, snapshot FROM conversations WHERE key = ?1",
            [key.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    stored
        .map(|(version, snapshot)| {
            decode(version, &snapshot).map_err(|()| StoreError::Corrupt {
                conversation: key.clone(),
            })
        })
        .transpose()
}

fn write_record(
    connection: &rusqlite::Connection,
    key: &ConversationKey,
    snapshot: &Snapshot,
    now_ms: u64,
) -> Result<(), StoreError> {
    if snapshot.is_empty() {
        connection.execute(
            "DELETE FROM conversations WHERE key = ?1",
            [key.to_string()],
        )?;
        return Ok(());
    }
    connection.execute(
        "INSERT INTO conversations (key, version, snapshot, updated_ms) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(key) DO UPDATE SET version = excluded.version,
            snapshot = excluded.snapshot, updated_ms = excluded.updated_ms",
        params![
            key.to_string(),
            RecordVersion::CURRENT.get(),
            serde_json::to_string(snapshot).map_err(io::Error::from)?,
            i64::try_from(now_ms).unwrap_or(i64::MAX),
        ],
    )?;
    Ok(())
}

fn save_follow_stop(
    db: &rusqlite::Connection,
    key: &str,
    at: SystemTime,
) -> Result<(), StoreError> {
    db.execute(
        "INSERT INTO meta (name, value) VALUES (?1, ?2)
         ON CONFLICT(name) DO UPDATE SET value = excluded.value
         WHERE CAST(meta.value AS INTEGER) < CAST(excluded.value AS INTEGER)",
        params![
            format!("{FOLLOW_STOP}{key}"),
            at.duration_since(UNIX_EPOCH)
                .map_or(0, |since| since.as_nanos())
                .to_string()
        ],
    )?;
    Ok(())
}

pub(crate) fn millis(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH).map_or(0, |since| {
        u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
    })
}

#[cfg(test)]
impl DurableStore {
    #[track_caller]
    pub(crate) fn hold_for_test(
        &self,
    ) -> dekopon_concurrency::MutexGuard<'_, rusqlite::Connection> {
        self.connection.lock()
    }

    pub(crate) fn deny_writes_for_test(&self, denied: bool) {
        let connection = self.connection.lock();
        let sql = if denied {
            "CREATE TRIGGER IF NOT EXISTS deny_insert BEFORE INSERT ON conversations
                BEGIN SELECT RAISE(ABORT, 'denied'); END;
             CREATE TRIGGER IF NOT EXISTS deny_update BEFORE UPDATE ON conversations
                BEGIN SELECT RAISE(ABORT, 'denied'); END;
             CREATE TRIGGER IF NOT EXISTS deny_delete BEFORE DELETE ON conversations
                BEGIN SELECT RAISE(ABORT, 'denied'); END;"
        } else {
            "DROP TRIGGER IF EXISTS deny_insert;
             DROP TRIGGER IF EXISTS deny_update;
             DROP TRIGGER IF EXISTS deny_delete;"
        };
        connection
            .execute_batch(sql)
            .expect("the test trigger applies");
    }

    pub(crate) fn records_for_test(&self) -> Vec<ConversationKey> {
        let connection = self.connection.lock();
        read_records(&connection)
            .expect("records read")
            .into_iter()
            .map(|(key, _)| key)
            .collect()
    }

    pub(crate) fn snapshot_for_test(&self, key: &ConversationKey) -> Option<Snapshot> {
        read_record(&self.connection.lock(), key).expect("record read")
    }

    pub(crate) fn meta_for_test(&self, name: &str) -> Vec<String> {
        let connection = self.connection.lock();
        let mut statement = connection
            .prepare("SELECT value FROM meta WHERE name LIKE ?1")
            .expect("prepared");
        statement
            .query_map([format!("{name}%")], |row| row.get(0))
            .expect("queried")
            .collect::<Result<_, _>>()
            .expect("read")
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use std::path::{Path, PathBuf};

    use super::{Acquired, DurableSettings, DurableStore, StoreError, schema::Step};

    pub(crate) use super::schema::{STEPS, SchemaVersion, Step as MigrationStep};

    pub(crate) fn acquire_with(
        settings: &DurableSettings,
        steps: &[Step],
    ) -> Result<Acquired, StoreError> {
        DurableStore::acquire_with(settings, steps)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn before_unlink(settings: &DurableSettings) -> Acquired {
        let (acquired, files) = DurableStore::open(settings, STEPS).unwrap();
        assert_eq!(files.len(), 3);
        acquired
    }

    pub(crate) fn backup(
        connection: &rusqlite::Connection,
        path: &Path,
        version: SchemaVersion,
    ) -> Result<PathBuf, StoreError> {
        super::backup(connection, path, version)
    }
}
