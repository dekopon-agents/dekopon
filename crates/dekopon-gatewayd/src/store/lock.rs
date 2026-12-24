use std::{fs::OpenOptions, os::unix::fs::OpenOptionsExt, path::Path, time::Duration};

use dekopon_concurrency::{FileLock, FileLockError, FileLockGuard};
use rusqlite::{ErrorCode, TransactionBehavior};

use super::{StoreError, SyncMode};

pub(super) fn own(
    connection: &mut rusqlite::Connection,
    path: &Path,
    sync: SyncMode,
) -> Result<(), StoreError> {
    let owned = |error: rusqlite::Error| match error.sqlite_error_code() {
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => StoreError::Owned {
            path: path.to_path_buf(),
        },
        Some(_) | None => StoreError::from(error),
    };
    connection.busy_timeout(Duration::ZERO).map_err(owned)?;
    connection
        .pragma_update(None, "locking_mode", "EXCLUSIVE")
        .map_err(owned)?;
    let mode: String = connection
        .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
        .map_err(owned)?;
    if !mode.eq_ignore_ascii_case("wal") {
        return Err(StoreError::Sqlite {
            path: None,
            code: None,
            reason: format!("its journal mode is {mode} and can't be changed to WAL"),
        });
    }
    connection
        .pragma_update(None, "synchronous", sync.pragma())
        .map_err(owned)?;
    // A write takes the exclusive lock, which the connection then holds until it closes.
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(owned)?;
    let version: i64 = transaction
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(owned)?;
    transaction
        .pragma_update(None, "user_version", version)
        .map_err(owned)?;
    transaction.commit().map_err(owned)?;
    Ok(())
}

// Two processes opening a fresh store at once can each see the other's SQLite lock and both
// refuse; the sidecar lock decides ownership before SQLite is touched.
pub(super) fn sidecar(path: &Path) -> Result<FileLockGuard, StoreError> {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".lock");
    let lock = path.with_file_name(name);
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(&lock)
        .map_err(|error| StoreError::from(error).at(&lock))?;
    FileLock::new("gateway.store_owner", Duration::ZERO, None)
        .try_acquire(file, None)
        .map_err(|error| match error {
            FileLockError::Refused(_) => StoreError::Owned {
                path: path.to_path_buf(),
            },
            FileLockError::Io(source) => StoreError::from(source).at(&lock),
        })
}
