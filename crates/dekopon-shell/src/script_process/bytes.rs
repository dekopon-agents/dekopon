use std::{borrow::Cow, fmt};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{Error as _, SeqAccess, Visitor},
};

const PART: usize = 64 * 1024;

#[derive(Deserialize, Serialize)]
enum Encoded<'a> {
    Text(Cow<'a, str>),
    Base64(String),
}

// A character is at most four bytes, so text is never split inside one.
pub(crate) fn parts(mut bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        let mut end = bytes.len().min(PART);
        while end < bytes.len() && end > PART - 4 && bytes[end] & 0xC0 == 0x80 {
            end -= 1;
        }
        let (part, rest) = bytes.split_at(end);
        bytes = rest;
        (!part.is_empty()).then_some(part)
    })
}

// JSON holds each string it reads twice, so a long one crosses in parts.
pub(crate) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(parts(bytes).map(|part| match std::str::from_utf8(part) {
        Ok(text) => Encoded::Text(text.into()),
        Err(_binary) => Encoded::Base64(STANDARD.encode(part)),
    }))
}

struct Parts;

impl<'de> Visitor<'de> for Parts {
    type Value = Vec<u8>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("bytes in parts")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut parts: A) -> Result<Vec<u8>, A::Error> {
        let mut bytes = Vec::new();
        while let Some(part) = parts.next_element()? {
            match part {
                Encoded::Text(text) => bytes.extend_from_slice(text.as_bytes()),
                Encoded::Base64(text) => {
                    bytes.extend(STANDARD.decode(text).map_err(A::Error::custom)?);
                }
            }
        }
        bytes.shrink_to_fit();
        Ok(bytes)
    }
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    deserializer.deserialize_seq(Parts)
}

pub(crate) mod text {
    use super::{Deserializer, Serializer};
    use serde::de::Error as _;

    pub(crate) fn serialize<S: Serializer>(text: &str, serializer: S) -> Result<S::Ok, S::Error> {
        super::serialize(text.as_bytes(), serializer)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<String, D::Error> {
        String::from_utf8(super::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}
