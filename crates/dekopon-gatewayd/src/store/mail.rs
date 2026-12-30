use std::{fmt, sync::Arc, time::SystemTime};

use dekopon_agent::arrival::{Correspondent, Envelope, MailId, UnreadMail};
use dekopon_concurrency::Mutex;
use dekopon_core::{AgentId, PrincipalId};
use rusqlite::{Connection, OptionalExtension as _, Row, TransactionBehavior, params, types::Type};
use thiserror::Error;

use super::{
    DurableStore, StoreError, StoreFailed, millis,
    schema::{STEPS, SchemaVersion},
};

const HELD: i64 = 100;
const KEPT_WHILE_ABSENT_MS: i64 = 30 * 24 * 60 * 60 * 1000;
const ABSENT_SINCE: &str = "mail-absent-since";

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct MailAddress {
    pub(crate) agent: AgentId,
    pub(crate) principal: PrincipalId,
}

impl MailAddress {
    pub(crate) fn as_seen_by(&self, person: &PrincipalId) -> Correspondent {
        if self.principal == *person {
            Correspondent::SamePerson(self.agent.clone())
        } else {
            Correspondent::Across(self.agent.clone(), self.principal.clone())
        }
    }
}

impl fmt::Display for MailAddress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}@{}", self.agent, self.principal)
    }
}

#[derive(Debug)]
pub(crate) struct MailText(String);

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub(crate) enum InvalidMail {
    #[error("the mail has no text")]
    Blank,
    #[error(
        "the mail is over {} bytes as JSON; shorten it",
        MailText::MAX_JSON_BYTES
    )]
    TooLarge,
}

impl MailText {
    pub(crate) const MAX_JSON_BYTES: usize = 8 * 1024;

    fn subject(&self) -> &str {
        const BYTES: usize = 120;
        let line = self.0.trim().lines().next().unwrap_or_default();
        &line[..line.floor_char_boundary(BYTES)]
    }
}

impl TryFrom<String> for MailText {
    type Error = InvalidMail;

    fn try_from(text: String) -> Result<Self, InvalidMail> {
        if text.trim().is_empty() {
            Err(InvalidMail::Blank)
        } else if serde_json::json!(text).to_string().len() > Self::MAX_JSON_BYTES {
            Err(InvalidMail::TooLarge)
        } else {
            Ok(Self(text))
        }
    }
}

#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Delivery {
    Stored(MailId),
    Full,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Listed {
    id: String,
    from: String,
    sent: String,
    #[schemars(description = "The first line the sender wrote.")]
    subject: String,
}

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct Message {
    from: String,
    sent: String,
    text: String,
}

struct Expired {
    mailbox: MailAddress,
    mails: usize,
}

pub(crate) enum MailStore {
    Durable(Arc<DurableStore>),
    Memory(Mutex<Connection>),
}

impl MailStore {
    pub(crate) fn at_boot(durable: Option<&Arc<DurableStore>>) -> Result<Self, StoreError> {
        if let Some(store) = durable {
            return Ok(Self::Durable(Arc::clone(store)));
        }
        let mut connection = Connection::open_in_memory()?;
        let transaction = connection.transaction()?;
        SchemaVersion::EMPTY.migrate(&transaction, STEPS)?;
        transaction.commit()?;
        Ok(Self::Memory(Mutex::new("gateway.mail", connection)))
    }

    #[track_caller]
    fn run<T>(
        &self,
        work: impl FnOnce(&mut Connection) -> Result<T, StoreError>,
    ) -> Result<T, StoreFailed> {
        match self {
            Self::Durable(store) => store.serving(work),
            Self::Memory(connection) => {
                let result = work(&mut connection.lock());
                result.map_err(|error| {
                    dekopon_core::error_event!(
                        event: "gateway_mail_store_failed",
                        class: error.category(),
                        error: &error
                    );
                    StoreFailed
                })
            }
        }
    }

    pub(crate) fn unread(&self, reader: &MailAddress) -> Result<Option<UnreadMail>, StoreFailed> {
        self.run(|connection| unread(connection, reader))
    }

    pub(crate) fn list(&self, reader: &MailAddress) -> Result<Vec<Listed>, StoreFailed> {
        self.run(|connection| {
            let listed = connection
                .prepare_cached(
                    "SELECT id, sender, sender_principal, sent, subject FROM agent_mail
                     WHERE agent = ?1 AND principal = ?2 AND read = 0 ORDER BY id",
                )?
                .query_map(
                    params![reader.agent.as_str(), reader.principal.as_str()],
                    |row| {
                        Ok(Listed {
                            id: MailId::new(row.get(0)?).to_string(),
                            from: sender(row, 1, reader)?.to_string(),
                            sent: row.get(3)?,
                            subject: row.get(4)?,
                        })
                    },
                )?
                .collect::<Result<_, _>>()?;
            Ok(listed)
        })
    }

    pub(crate) fn read(
        &self,
        reader: &MailAddress,
        id: MailId,
    ) -> Result<Option<Message>, StoreFailed> {
        self.run(|connection| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let message = transaction
                .query_row(
                    "UPDATE agent_mail SET read = 1
                     WHERE id = ?1 AND agent = ?2 AND principal = ?3
                     RETURNING sender, sender_principal, sent, body",
                    params![id.row(), reader.agent.as_str(), reader.principal.as_str()],
                    |row| {
                        Ok(Message {
                            from: sender(row, 0, reader)?.to_string(),
                            sent: row.get(2)?,
                            text: row.get(3)?,
                        })
                    },
                )
                .optional()?;
            transaction.commit()?;
            Ok(message)
        })
    }

    pub(crate) fn put(
        &self,
        from: &MailAddress,
        to: &MailAddress,
        text: &MailText,
    ) -> Result<Delivery, StoreFailed> {
        self.run(|connection| put(connection, from, to, text))
    }
}

impl DurableStore {
    pub(crate) fn expire_absent_mail(
        &self,
        now: SystemTime,
        is_good: impl Fn(&MailAddress) -> bool,
    ) -> Result<(), StoreFailed> {
        let expired = self.serving(|connection| expire_absent_mail(connection, now, is_good))?;
        for Expired { mailbox, mails } in expired {
            tracing::info!(
                name: "gateway.mail.expired",
                { mail.to = %mailbox,
                mail.count = mails },
                "gateway.mail.expired"
            );
        }
        Ok(())
    }
}

fn expire_absent_mail(
    connection: &mut Connection,
    now: SystemTime,
    is_good: impl Fn(&MailAddress) -> bool,
) -> Result<Vec<Expired>, StoreError> {
    let now = i64::try_from(millis(now)).unwrap_or(i64::MAX);
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mailboxes = transaction
        .prepare("SELECT DISTINCT agent, principal FROM agent_mail")?
        .query_map([], |row| address(row, 0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut expired = Vec::new();
    for mailbox in mailboxes {
        let mark = format!("{ABSENT_SINCE}-{mailbox}");
        let forget = "DELETE FROM meta WHERE name = ?1";
        if is_good(&mailbox) {
            transaction.execute(forget, [&mark])?;
            continue;
        }
        transaction.execute(
            "INSERT OR IGNORE INTO meta (name, value) VALUES (?1, ?2)",
            params![mark, now.to_string()],
        )?;
        let since: i64 = transaction.query_row(
            "SELECT CAST(value AS INTEGER) FROM meta WHERE name = ?1",
            [&mark],
            |row| row.get(0),
        )?;
        if now.saturating_sub(since) >= KEPT_WHILE_ABSENT_MS {
            let mails = transaction.execute(
                "DELETE FROM agent_mail WHERE agent = ?1 AND principal = ?2",
                params![mailbox.agent.as_str(), mailbox.principal.as_str()],
            )?;
            transaction.execute(forget, [&mark])?;
            expired.push(Expired { mailbox, mails });
        }
    }
    transaction.commit()?;
    Ok(expired)
}

fn put(
    connection: &mut Connection,
    from: &MailAddress,
    to: &MailAddress,
    text: &MailText,
) -> Result<Delivery, StoreError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mailbox = params![to.agent.as_str(), to.principal.as_str()];
    let held: i64 = transaction.query_row(
        "SELECT count(*) FROM agent_mail WHERE agent = ?1 AND principal = ?2",
        mailbox,
        |row| row.get(0),
    )?;
    if held >= HELD {
        let dropped = transaction.execute(
            "DELETE FROM agent_mail WHERE id = (SELECT min(id) FROM agent_mail
             WHERE agent = ?1 AND principal = ?2 AND read = 1)",
            mailbox,
        )?;
        if dropped == 0 {
            return Ok(Delivery::Full);
        }
    }
    transaction.execute(
        "INSERT INTO agent_mail
             (agent, principal, sender, sender_principal, subject, body, sent)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))",
        params![
            to.agent.as_str(),
            to.principal.as_str(),
            from.agent.as_str(),
            from.principal.as_str(),
            text.subject(),
            text.0
        ],
    )?;
    let id = MailId::new(transaction.last_insert_rowid());
    transaction.commit()?;
    Ok(Delivery::Stored(id))
}

fn unread(connection: &Connection, reader: &MailAddress) -> Result<Option<UnreadMail>, StoreError> {
    let unread = connection
        .prepare_cached(
            "SELECT id, sender, sender_principal, length(CAST(body AS BLOB)) FROM agent_mail
             WHERE agent = ?1 AND principal = ?2 AND read = 0 ORDER BY id",
        )?
        .query_map(
            params![reader.agent.as_str(), reader.principal.as_str()],
            |row| {
                Ok(Envelope {
                    id: MailId::new(row.get(0)?),
                    from: sender(row, 1, reader)?,
                    bytes: row.get(3)?,
                })
            },
        )?
        .collect::<Result<_, _>>()?;
    Ok(UnreadMail::new(unread))
}

fn sender(
    row: &Row<'_>,
    column: usize,
    reader: &MailAddress,
) -> Result<Correspondent, rusqlite::Error> {
    Ok(address(row, column)?.as_seen_by(&reader.principal))
}

fn address(row: &Row<'_>, column: usize) -> Result<MailAddress, rusqlite::Error> {
    Ok(MailAddress {
        agent: identifier(row, column)?,
        principal: identifier(row, column + 1)?,
    })
}

pub(super) fn identifier<T>(row: &Row<'_>, column: usize) -> Result<T, rusqlite::Error>
where
    T: TryFrom<String, Error = dekopon_core::IdentifierError>,
{
    T::try_from(row.get(column)?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(column, Type::Text, Box::new(error))
    })
}

#[cfg(test)]
mod tests;
