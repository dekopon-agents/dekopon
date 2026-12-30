use std::{fmt, path::Path};

use rusqlite::Transaction;

use super::StoreError;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SchemaVersion(u32);

#[cfg(test)]
impl SchemaVersion {
    pub(crate) const fn new(version: u32) -> Self {
        Self(version)
    }

    pub(crate) const fn number(self) -> u32 {
        self.0
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Step {
    pub(crate) to: SchemaVersion,
    pub(crate) sql: &'static str,
}

pub(crate) const STEPS: &[Step] = &[
    Step {
        to: SchemaVersion(1),
        sql: "CREATE TABLE conversations (
            key TEXT PRIMARY KEY NOT NULL,
            version INTEGER NOT NULL,
            snapshot TEXT NOT NULL,
            updated_ms INTEGER NOT NULL
        ) STRICT;
        CREATE TABLE retained_follows (
            key TEXT PRIMARY KEY NOT NULL,
            marker TEXT NOT NULL
        ) STRICT;
        CREATE TABLE meta (
            name TEXT PRIMARY KEY NOT NULL,
            value TEXT NOT NULL
        ) STRICT;",
    },
    Step {
        to: SchemaVersion(2),
        sql: "CREATE TABLE personal_settings (
        principal TEXT NOT NULL,
        agent TEXT NOT NULL,
        overrides TEXT NOT NULL CHECK (json_type(overrides) = 'object'),
        PRIMARY KEY (principal, agent)
    ) STRICT;",
    },
    Step {
        to: SchemaVersion(3),
        sql: PRIVATE_PROMPT_FENCE,
    },
    Step {
        to: SchemaVersion(4),
        sql: "CREATE TABLE private_thread_models (
            principal TEXT NOT NULL,
            conversation TEXT NOT NULL,
            model TEXT NOT NULL,
            PRIMARY KEY (principal, conversation)
        ) STRICT;",
    },
    Step {
        to: SchemaVersion(5),
        sql: "CREATE TABLE agent_mailbox (
            agent TEXT NOT NULL,
            principal TEXT NOT NULL,
            PRIMARY KEY (agent, principal)
        ) STRICT;
        CREATE TABLE agent_mail (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            agent TEXT NOT NULL,
            principal TEXT NOT NULL,
            sender TEXT NOT NULL,
            sender_principal TEXT NOT NULL,
            subject TEXT NOT NULL,
            body TEXT NOT NULL,
            sent TEXT NOT NULL,
            read INTEGER NOT NULL DEFAULT 0
        ) STRICT;
        CREATE INDEX agent_mail_box ON agent_mail (agent, principal, read, id);",
    },
    Step {
        to: SchemaVersion(6),
        sql: "CREATE TABLE budgeted_calls (
            id INTEGER PRIMARY KEY,
            agent TEXT NOT NULL,
            model TEXT NOT NULL,
            admitted_ms INTEGER NOT NULL,
            estimate INTEGER NOT NULL,
            settled_ms INTEGER,
            tokens INTEGER,
            CHECK ((settled_ms IS NULL) = (tokens IS NULL))
        ) STRICT;
        CREATE INDEX budgeted_calls_settled ON budgeted_calls (settled_ms);
        CREATE TABLE budget_openings (
            agent TEXT PRIMARY KEY NOT NULL,
            meters TEXT NOT NULL
        ) STRICT;",
    },
    Step {
        to: SchemaVersion(7),
        sql: "CREATE TABLE room_settings (
            room TEXT NOT NULL,
            agent TEXT NOT NULL,
            overrides TEXT NOT NULL CHECK (json_type(overrides) = 'object'),
            PRIMARY KEY (room, agent)
        ) STRICT;",
    },
    Step {
        to: SchemaVersion(8),
        sql: "CREATE TABLE helper_histories (
            id TEXT PRIMARY KEY NOT NULL,
            updated_ms INTEGER NOT NULL,
            identity TEXT NOT NULL,
            request TEXT NOT NULL,
            pending TEXT NOT NULL
        ) STRICT;",
    },
    Step {
        to: SchemaVersion(9),
        sql: "CREATE TABLE running (
            name TEXT NOT NULL,
            seq INTEGER NOT NULL,
            written_ms INTEGER NOT NULL,
            line BLOB NOT NULL,
            PRIMARY KEY (name, seq)
        ) STRICT, WITHOUT ROWID;",
    },
];

const PRIVATE_PROMPT_FENCE: &str = "";

impl SchemaVersion {
    pub(crate) const CURRENT: Self = Self(9);
    pub(super) const EMPTY: Self = Self(0);

    pub(crate) fn read(connection: &rusqlite::Connection) -> Result<Self, StoreError> {
        let version: i64 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        Ok(Self(u32::try_from(version).unwrap_or(u32::MAX)))
    }

    pub(super) fn backup_path(self, store: &Path) -> std::path::PathBuf {
        let mut name = store.file_name().unwrap_or_default().to_os_string();
        name.push(format!(".schema-{}.bak", self.0));
        store.with_file_name(name)
    }

    pub(crate) fn migrate(
        self,
        transaction: &Transaction<'_>,
        steps: &[Step],
    ) -> Result<Self, StoreError> {
        let mut version = self;
        for step in steps.iter().filter(|step| step.to > self) {
            transaction.execute_batch(step.sql)?;
            version = step.to;
        }
        transaction.pragma_update(None, "user_version", version.0)?;
        Ok(version)
    }

    pub(super) fn latest(steps: &[Step]) -> Self {
        steps
            .iter()
            .map(|step| step.to)
            .max()
            .unwrap_or(Self::EMPTY)
    }
}

impl fmt::Display for SchemaVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::{STEPS, SchemaVersion};

    #[test]
    fn the_store_schema_file_holds_the_latest_schema_version() {
        let file = include_str!("../../store-schema");
        let latest = SchemaVersion::latest(STEPS);
        assert_eq!(
            file,
            format!("{latest}\n"),
            "crates/dekopon-gatewayd/store-schema holds {file:?}, but SchemaVersion::latest(STEPS) is {latest}: write \"{latest}\" and a line feed to the file"
        );
    }
}
