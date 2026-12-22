use std::path::PathBuf;

use crate::workspace::Failure;

const MAX_ENCODED_COMPONENT: usize = 255;
const MAX_PATH_BYTES: usize = 4096;
pub(crate) const MAX_HOST_PATH_BYTES: usize = libc::PATH_MAX as usize - 1;

// Encoding never shortens a path, so fitting the full host path also proves the workspace bound.
const _: () = assert!(MAX_HOST_PATH_BYTES <= MAX_PATH_BYTES);

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct WsPath {
    components: Vec<String>,
}

impl WsPath {
    pub(crate) fn parse(raw: &str) -> Result<Self, Failure> {
        if raw.len() > MAX_PATH_BYTES {
            return Err(Failure::NameTooLong);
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
                "" | "." | ".." => Err(Failure::InvalidPath),
                part if part.contains('\0') => Err(Failure::InvalidPath),
                part if encoded_len(part) > MAX_ENCODED_COMPONENT => Err(Failure::NameTooLong),
                part => Ok(part.to_owned()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self { components })
    }

    pub(crate) fn is_root(&self) -> bool {
        self.components.is_empty()
    }

    pub(crate) fn depth(&self) -> usize {
        self.components.len()
    }

    pub(crate) fn encoded_below(&self, root: &Self) -> PathBuf {
        self.components
            .iter()
            .skip(root.components.len())
            .map(|part| encode_component(part))
            .collect()
    }

    pub(crate) fn encoded(&self) -> PathBuf {
        self.components
            .iter()
            .map(|part| encode_component(part))
            .collect()
    }

    // The per-path lock covers every ancestor, so a directory rename and a commit beneath it
    // serialize.
    pub(crate) fn with_ancestors(&self) -> impl Iterator<Item = Self> + '_ {
        (1..=self.components.len()).map(|len| Self {
            components: self.components[..len].to_vec(),
        })
    }

    pub(crate) fn starts_with(&self, other: &Self) -> bool {
        self.components.starts_with(&other.components)
    }
}

impl std::fmt::Display for WsPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "/{}", self.components.join("/"))
    }
}

const fn passes(byte: u8) -> bool {
    matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-')
}

fn encoded_len(part: &str) -> usize {
    part.bytes()
        .map(|byte| if passes(byte) { 1 } else { 3 })
        .sum()
}

pub(crate) fn encode_component(part: &str) -> String {
    let mut out = String::with_capacity(encoded_len(part));
    for byte in part.bytes() {
        if passes(byte) {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(hex_digit(byte >> 4));
            out.push(hex_digit(byte & 0x0f));
        }
    }
    out
}

// Listings skip host names this encoding could not have produced.
pub(crate) fn decode_component(encoded: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(encoded.len());
    let mut input = encoded.bytes();
    while let Some(byte) = input.next() {
        match byte {
            byte if passes(byte) => bytes.push(byte),
            b'%' => {
                let high = hex_value(input.next()?)?;
                let low = hex_value(input.next()?)?;
                let decoded = (high << 4) | low;
                if passes(decoded) {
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
            encode_component("main.rs").to_lowercase()
        );
    }

    #[test]
    fn escapes_are_refused_and_long_components_are_name_too_long() {
        for raw in ["..", "a/../b", "a//b", "./a", "a/.", "a\0b", "a//"] {
            assert_eq!(WsPath::parse(raw), Err(Failure::InvalidPath), "{raw}");
        }
        assert_eq!(WsPath::parse(&"A".repeat(86)), Err(Failure::NameTooLong));
        assert!(WsPath::parse(&"A".repeat(85)).is_ok());
        assert!(WsPath::parse(&"a".repeat(255)).is_ok());
        assert_eq!(WsPath::parse(&"a".repeat(256)), Err(Failure::NameTooLong));
    }

    #[test]
    fn host_names_the_encoder_cannot_produce_are_not_decoded() {
        for host in ["%41%", "%4a", "%61", "A", "a b", ".."] {
            assert_eq!(decode_component(host), None, "{host}");
        }
    }
}
