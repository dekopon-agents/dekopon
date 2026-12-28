use std::{fs::File, io::Write as _, path::Path};

use dekopon_core::{
    Redacted,
    private_file::{PrivateFileError, replace_private_file_with},
};
use rustix::fs::{XattrFlags, fgetxattr, fsetxattr};
use sha2::{Digest as _, Sha256};
use time::{Duration, OffsetDateTime};

pub const TOKEN_PREFIX: &str = "sk-ant-oat01-";
const ATTRIBUTE: &str = "user.dekopon.claude-setup-v1";
const LIFETIME: Duration = Duration::days(365);

#[derive(Debug, thiserror::Error)]
pub enum ExpiryError {
    #[error("mint metadata unavailable ({0})")]
    Unavailable(#[from] rustix::io::Errno),
    #[error("invalid mint metadata")]
    Invalid,
    #[error("invalid mint time")]
    Timestamp(#[from] time::error::ComponentRange),
    #[error("mint metadata does not match the login")]
    Mismatch,
}

// An in-place edit preserves the attribute, so bind the date to the exact word as well.
fn metadata(issued: [u8; 8], token: &[u8]) -> [u8; 40] {
    let mut bytes = [0; 40];
    bytes[..8].copy_from_slice(&issued);
    bytes[8..].copy_from_slice(
        &Sha256::new()
            .chain_update(issued)
            .chain_update(token)
            .finalize(),
    );
    bytes
}

pub fn store(
    path: &Path,
    token: &Redacted<String>,
    issued: OffsetDateTime,
) -> Result<(), PrivateFileError> {
    let bytes = token.expose().as_bytes();
    replace_private_file_with(path, |file| {
        file.write_all(bytes)?;
        if let Err(error) = stamp(file, bytes, issued) {
            dekopon_core::warn_event!(
                event: "claude_login_expiry_unknown",
                class: "metadata",
                error: &error
            );
        }
        Ok(())
    })
}

pub fn stamp(file: &File, bytes: &[u8], issued: OffsetDateTime) -> rustix::io::Result<time::Date> {
    let stamp = metadata(issued.unix_timestamp().to_be_bytes(), bytes);
    fsetxattr(file, ATTRIBUTE, &stamp, XattrFlags::empty())?;
    Ok(issued.saturating_add(LIFETIME).date())
}

pub fn expires_at(file: &File, bytes: &[u8]) -> Result<Option<OffsetDateTime>, ExpiryError> {
    if !bytes.starts_with(TOKEN_PREFIX.as_bytes()) {
        return Ok(None);
    }
    let mut stamp = [0; 40];
    if fgetxattr(file, ATTRIBUTE, &mut stamp[..])? != stamp.len() {
        return Err(ExpiryError::Invalid);
    }
    let issued = *stamp.first_chunk().ok_or(ExpiryError::Invalid)?;
    if stamp != metadata(issued, bytes) {
        return Err(ExpiryError::Mismatch);
    }
    let issued = OffsetDateTime::from_unix_timestamp(i64::from_be_bytes(issued))?;
    issued
        .checked_add(LIFETIME)
        .map(Some)
        .ok_or(ExpiryError::Invalid)
}
