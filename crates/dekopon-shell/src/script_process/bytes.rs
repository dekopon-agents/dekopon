use std::borrow::Cow;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

#[derive(Deserialize, Serialize)]
enum Encoded<'a> {
    Text(Cow<'a, str>),
    Base64(String),
}

pub(crate) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    match std::str::from_utf8(bytes) {
        Ok(text) => Encoded::Text(text.into()),
        Err(_binary) => Encoded::Base64(STANDARD.encode(bytes)),
    }
    .serialize(serializer)
}

pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    match Encoded::deserialize(deserializer)? {
        Encoded::Text(text) => Ok(text.into_owned().into_bytes()),
        Encoded::Base64(text) => STANDARD.decode(text).map_err(D::Error::custom),
    }
}
