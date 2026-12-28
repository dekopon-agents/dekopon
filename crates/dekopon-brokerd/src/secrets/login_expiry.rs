use std::{collections::BTreeMap, fmt, io::Write as _, path::Path, sync::Arc};

use dekopon_concurrency::offload;
use dekopon_core::private_file::{
    Placed, PrivateFileError, place_private_file, place_private_file_with,
};
use dekopon_core::{FileHygieneError, FileTier, SecretDrn, read_trusted_file_with_handle};
use dekopon_model_auth::claude::setup_token;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use super::{
    DocumentFormat, HARD_MAX_SOURCE_RESPONSE_BYTES, MapResolver, Projection, ScheduledCatalog,
    SecretSource, file_category,
};

const HOUR: u64 = 3600;
const WINDOW: i64 = time::Duration::days(30).whole_seconds();
const KIND: &str = "Claude setup token";

#[derive(Default)]
pub(crate) struct LoginExpiries {
    next_check: u64,
    seen: BTreeMap<SecretDrn, Seen>,
}

#[derive(Default)]
struct Seen {
    last: Option<Expiry>,
    warned: Option<OffsetDateTime>,
}

#[derive(PartialEq)]
enum Expiry {
    Known(OffsetDateTime),
    Unknown(String),
}

#[derive(Debug, thiserror::Error)]
enum Unknown {
    #[error("secureFile unavailable ({})", file_category(.0))]
    File(#[from] FileHygieneError),
    #[error("{0}")]
    Metadata(#[from] setup_token::ExpiryError),
    #[error("cannot format the expiry")]
    Date(#[from] time::error::Format),
}

#[derive(Clone, Copy)]
pub enum LoginNotice {
    None,
    Estimated(time::Date),
    Unsupported,
    Unavailable(rustix::io::Errno),
}

impl fmt::Display for LoginNotice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => Ok(()),
            Self::Estimated(date) => write!(
                f,
                "; a Claude login lasts a year, so this one ends about {date} if it was made today"
            ),
            Self::Unsupported => f.write_str(
                "; only plain text supports Claude login dates, so no expiry warning will come",
            ),
            Self::Unavailable(error) => write!(
                f,
                "; could not save the Claude login date ({error}), so no expiry warning will come"
            ),
        }
    }
}

impl Projection {
    pub(super) fn save_key(
        &self,
        path: &Path,
        key: &[u8],
    ) -> Result<(Placed, LoginNotice), PrivateFileError> {
        if !key.starts_with(setup_token::TOKEN_PREFIX.as_bytes()) {
            return Ok((place_private_file(path, key)?, LoginNotice::None));
        }
        if !self.preserves_login() {
            return Ok((place_private_file(path, key)?, LoginNotice::Unsupported));
        }
        let mut notice = LoginNotice::None;
        let placed = place_private_file_with(path, |file| {
            file.write_all(key)?;
            notice = match setup_token::stamp(file, key, OffsetDateTime::now_utc()) {
                Ok(date) => LoginNotice::Estimated(date),
                Err(error) => LoginNotice::Unavailable(error),
            };
            Ok(())
        })?;
        Ok((placed, notice))
    }

    const fn preserves_login(&self) -> bool {
        match self.format {
            DocumentFormat::Raw | DocumentFormat::Utf8 => {
                self.pointer.is_none() && !self.decode_base64
            }
            DocumentFormat::Json | DocumentFormat::Yaml => false,
        }
    }
}

impl MapResolver {
    fn login_files(&self) -> impl Iterator<Item = (&SecretDrn, &Path)> {
        self.entries.iter().filter_map(|(drn, entry)| {
            if let SecretSource::SecureFile { path } = &entry.source
                && entry.projection.preserves_login()
            {
                Some((drn, path.as_path()))
            } else {
                None
            }
        })
    }

    fn inspect_logins(&self) -> BTreeMap<SecretDrn, Result<OffsetDateTime, Unknown>> {
        self.login_files()
            .filter_map(|(drn, path)| {
                let expiry = read_trusted_file_with_handle(
                    path,
                    self.expected_uid,
                    FileTier::Private,
                    HARD_MAX_SOURCE_RESPONSE_BYTES,
                )
                .map_err(Unknown::File)
                .and_then(|(file, bytes)| {
                    setup_token::expires_at(&file, &bytes).map_err(Unknown::Metadata)
                });
                expiry.transpose().map(|date| (drn.clone(), date))
            })
            .collect()
    }
}

impl LoginExpiries {
    pub(crate) fn reload(&mut self) {
        self.next_check = 0;
    }

    pub(crate) async fn check(
        &mut self,
        current: &ScheduledCatalog,
        active: &impl Fn() -> ScheduledCatalog,
        clock: impl Fn() -> u64,
    ) {
        let Some(resolver) = current
            .resolver
            .as_ref()
            .filter(|r| r.login_files().next().is_some())
        else {
            self.seen.clear();
            return;
        };
        let now = clock();
        if now < self.next_check {
            return;
        }
        let resolver = Arc::clone(resolver);
        let logins = match offload(move || resolver.inspect_logins()).await {
            Ok(logins) => logins,
            Err(error) => {
                dekopon_core::error_event!(
                    event: "credential_expiry_inspection_failed",
                    class: dekopon_core::TaskOutcome::from(error).category()
                );
                return;
            }
        };
        if !current.same_generation(&active()) {
            return;
        }
        self.next_check = now.saturating_add(HOUR);
        self.seen.retain(|drn, _| logins.contains_key(drn));
        for (drn, expiry) in logins {
            let seen = self.seen.entry(drn.clone()).or_default();
            if let Err(reason) = expiry.and_then(|date| seen.record(&drn, date, now))
                && seen.changed(Expiry::Unknown(reason.to_string()))
            {
                dekopon_core::info_event!(
                    event: "credential_expiry_unknown",
                    class: "unknown-expiry",
                    credential = %drn,
                    cause = %reason
                );
            }
        }
    }
}

impl Seen {
    fn changed(&mut self, expiry: Expiry) -> bool {
        if self.last.as_ref() == Some(&expiry) {
            return false;
        }
        self.last = Some(expiry);
        true
    }

    fn record(&mut self, drn: &SecretDrn, date: OffsetDateTime, now: u64) -> Result<(), Unknown> {
        let remaining = date
            .unix_timestamp()
            .saturating_sub(i64::try_from(now).unwrap_or(i64::MAX));
        let expiry = date.format(&Rfc3339)?;
        if self.changed(Expiry::Known(date)) {
            dekopon_core::info_event!(
                event: "credential_expiry",
                class: "login",
                credential = %drn,
                kind = KIND,
                expires_at = %expiry,
                remaining_seconds = remaining
            );
        }
        if remaining < WINDOW && self.warned != Some(date) {
            self.warned = Some(date);
            let status = if remaining <= 0 {
                "overdue".to_owned()
            } else {
                let left = std::time::Duration::from_secs(remaining.unsigned_abs());
                format!("{} remaining", humantime::format_duration(left))
            };
            dekopon_core::warn_event!(
                event: "credential_expiring",
                class: "expiring",
                credential = %drn,
                kind = KIND,
                expires_at = %expiry,
                remaining_seconds = remaining,
                cause = %format_args!("{drn} ({KIND}) expires at {expiry} ({status}). Renew with dekopon-gatewayd auth claude login --token-file PATH using this credential's secureFile path.")
            );
        }
        Ok(())
    }
}
