use std::fmt;

use serde::{
    Deserialize as _, Deserializer,
    de::{Error as _, Visitor, value::Error},
    forward_to_deserialize_any,
};
use serde_path_to_error::Segment;
use serde_yaml::Value;

use crate::config::BrokerdConfig;

#[derive(Debug, Eq, PartialEq)]
pub enum DecodeRefusal {
    Document,
    Setting { place: Place, fault: Fault },
}

#[derive(Debug, Eq, PartialEq)]
pub enum Place {
    TopLevel,
    Under(&'static str),
}

#[derive(Debug, Eq, PartialEq)]
pub enum Fault {
    UnknownKey,
    MissingKey { key: String },
    Value,
}

impl fmt::Display for DecodeRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Document => formatter.write_str(": not strict valid YAML/JSON"),
            Self::Setting { place, fault } => {
                match place {
                    Place::TopLevel => formatter.write_str(", at the top level: ")?,
                    Place::Under(key) => write!(formatter, ", under {key}: ")?,
                }
                match fault {
                    Fault::UnknownKey => formatter.write_str("a key dekopon doesn't know"),
                    Fault::MissingKey { key } => write!(formatter, "missing key {key}"),
                    Fault::Value => formatter.write_str("a value dekopon can't use"),
                }
            }
        }
    }
}

impl DecodeRefusal {
    pub(crate) fn of(document: &Value) -> Option<(Self, serde_yaml::Error)> {
        let error = serde_path_to_error::deserialize::<_, BrokerdConfig>(document).err()?;
        let refusal = match error.path().iter().next() {
            None => Self::at_top_level(error.inner()),
            Some(section) => top_level_keys()
                .iter()
                .find(|known| match section {
                    Segment::Map { key } => key == *known,
                    Segment::Seq { .. } | Segment::Enum { .. } | Segment::Unknown => false,
                })
                .map_or(
                    Self::Setting {
                        place: Place::TopLevel,
                        fault: Fault::UnknownKey,
                    },
                    |key| Self::Setting {
                        place: Place::Under(key),
                        fault: Fault::of(error.inner()),
                    },
                ),
        };
        Some((refusal, error.into_inner()))
    }

    pub(crate) fn at_top_level(error: &serde_yaml::Error) -> Self {
        Self::Setting {
            place: Place::TopLevel,
            fault: Fault::of(error),
        }
    }

    pub(crate) fn is_missing_from_document(&self) -> bool {
        match self {
            Self::Setting {
                place: Place::TopLevel,
                fault: Fault::MissingKey { .. },
            } => true,
            Self::Document
            | Self::Setting {
                place: Place::TopLevel,
                fault: Fault::UnknownKey | Fault::Value,
            }
            | Self::Setting {
                place: Place::Under(_),
                ..
            } => false,
        }
    }
}

impl Fault {
    // Serde offers its verdict only as text, and the rest of that text can quote the file.
    fn of(error: &serde_yaml::Error) -> Self {
        let text = error.to_string();
        if text.starts_with("unknown field `") {
            return Self::UnknownKey;
        }
        text.strip_prefix("missing field `")
            .and_then(|rest| rest.split_once('`'))
            .map_or(Self::Value, |(key, _)| Self::MissingKey {
                key: key.to_owned(),
            })
    }
}

fn top_level_keys() -> &'static [&'static str] {
    let mut keys = StructKeys(&[]);
    match BrokerdConfig::deserialize(&mut keys) {
        Ok(_) | Err(_) => keys.0,
    }
}

struct StructKeys(&'static [&'static str]);

impl<'de> Deserializer<'de> for &mut StructKeys {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Error> {
        Err(Error::custom("only a struct names its keys"))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.0 = fields;
        self.deserialize_any(visitor)
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf option
        unit unit_struct newtype_struct seq tuple tuple_struct map enum identifier ignored_any
    }
}
