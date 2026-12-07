//! Workspace paths and their on-disk encoding.
//!
//! The pool's directory tree is the name index: each logical component is stored as one host
//! directory entry, so a listing recovers the logical names and a rename is one `rename(2)`.
//! The encoding keeps `[a-z0-9._-]` and writes every other byte as `%XX` (uppercase hex), which
//! makes the encoding reversible, keeps mixed-case names apart on a case-insensitive volume
//! (APFS on the Mac), sidesteps Unicode normalization, and leaves no byte that can escape.

use std::path::PathBuf;

use crate::WorkspaceError;

/// The host's `NAME_MAX`: an encoded component never exceeds it.
const MAX_ENCODED_COMPONENT: usize = 255;
const MAX_PATH_BYTES: usize = 4096;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WsPath {
    components: Vec<String>,
}

impl WsPath {
    /// Parses a pool-relative path. `/` separates components, a leading `/` is the root and one
    /// trailing `/` is ignored.
    /// Refused: empty components, `.`, `..`, NUL, and anything whose encoding exceeds the host
    /// name limit.
    pub fn parse(raw: &str) -> Result<Self, WorkspaceError> {
        if raw.len() > MAX_PATH_BYTES {
            return Err(WorkspaceError::InvalidPath);
        }
        let trimmed = raw.strip_prefix('/').unwrap_or(raw);
        let trimmed = trimmed.strip_suffix('/').unwrap_or(trimmed);
        if trimmed.is_empty() {
            return Ok(Self {
                components: Vec::new(),
            });
        }
        let components = trimmed
            .split('/')
            .map(|part| match part {
                "" | "." | ".." => Err(WorkspaceError::InvalidPath),
                part if part.contains('\0') => Err(WorkspaceError::InvalidPath),
                part if encode_component(part).len() > MAX_ENCODED_COMPONENT => {
                    Err(WorkspaceError::InvalidPath)
                }
                part => Ok(part.to_owned()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { components })
    }

    pub fn is_root(&self) -> bool {
        self.components.is_empty()
    }

    pub fn encoded(&self) -> PathBuf {
        self.components
            .iter()
            .map(|part| encode_component(part))
            .collect()
    }

    /// The path and every ancestor, root excluded: the per-path lock covers all of them, so a
    /// rename of a directory and a commit beneath it serialize.
    pub fn with_ancestors(&self) -> impl Iterator<Item = Self> + '_ {
        (1..=self.components.len()).map(|len| Self {
            components: self.components[..len].to_vec(),
        })
    }

    pub fn starts_with(&self, other: &Self) -> bool {
        self.components.starts_with(&other.components)
    }
}

impl std::fmt::Display for WsPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "/{}", self.components.join("/"))
    }
}

pub fn encode_component(part: &str) -> String {
    let mut out = String::with_capacity(part.len());
    for byte in part.bytes() {
        match byte {
            b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-' => out.push(char::from(byte)),
            other => {
                out.push('%');
                out.push(hex_digit(other >> 4));
                out.push(hex_digit(other & 0x0f));
            }
        }
    }
    out
}

/// `None` for a host name this encoding could not have produced; listings skip it.
pub fn decode_component(encoded: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(encoded.len());
    let mut input = encoded.bytes();
    while let Some(byte) = input.next() {
        match byte {
            b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-' => bytes.push(byte),
            b'%' => {
                let high = hex_value(input.next()?)?;
                let low = hex_value(input.next()?)?;
                let decoded = (high << 4) | low;
                if matches!(decoded, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-') {
                    return None;
                }
                bytes.push(decoded);
            }
            _ => return None,
        }
    }
    let name = String::from_utf8(bytes).ok()?;
    if name.is_empty() || name == "." || name == ".." {
        return None;
    }
    Some(name)
}

const fn hex_digit(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'A' + nibble - 10) as char,
    }
}

const fn hex_value(digit: u8) -> Option<u8> {
    match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'A'..=b'F' => Some(digit - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_case_and_unicode_round_trip_distinctly() {
        for name in [
            "Main.rs",
            "main.rs",
            "MAIN.RS",
            "résumé.md",
            "a b",
            "%41",
            ".git",
        ] {
            let encoded = encode_component(name);
            assert_eq!(
                decode_component(&encoded).as_deref(),
                Some(name),
                "{encoded}"
            );
        }
        assert_ne!(
            encode_component("Main.rs").to_lowercase(),
            encode_component("main.rs").to_lowercase(),
            "names differing in case stay distinct on a case-insensitive volume"
        );
    }

    #[test]
    fn escapes_are_refused() {
        for raw in ["..", "a/../b", "a//b", "./a", "a/.", "a\0b", "a//"] {
            assert!(
                matches!(WsPath::parse(raw), Err(WorkspaceError::InvalidPath)),
                "{raw}"
            );
        }
        assert!(WsPath::parse(&"A".repeat(86)).is_err());
        assert!(WsPath::parse(&"a".repeat(255)).is_ok());
    }

    #[test]
    fn host_names_the_encoder_cannot_produce_are_not_decoded() {
        for host in ["%41%", "%4a", "%61", "A", "a b", ".."] {
            assert_eq!(decode_component(host), None, "{host}");
        }
    }
}
