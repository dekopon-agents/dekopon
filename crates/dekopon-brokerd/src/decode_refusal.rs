use std::fmt;

use dekopon_core::yaml::{self, YamlError};
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeSeed, Error as _, Visitor, value::Error},
    forward_to_deserialize_any,
};
use serde_path_to_error::{Path, Segment, Track};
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

struct Tracked<'a>(&'a mut Track);

impl<'de> DeserializeSeed<'de> for Tracked<'_> {
    type Value = BrokerdConfig;

    fn deserialize<D: Deserializer<'de>>(self, document: D) -> Result<BrokerdConfig, D::Error> {
        BrokerdConfig::deserialize(serde_path_to_error::Deserializer::new(document, self.0))
    }
}

pub(crate) fn decode(bytes: &[u8]) -> Result<BrokerdConfig, (YamlError, Path)> {
    let mut track = Track::new();
    yaml::from_slice_seed(bytes, Tracked(&mut track)).map_err(|error| (error, track.path()))
}

impl DecodeRefusal {
    pub(crate) fn of(document: &Value) -> Option<Self> {
        let error = serde_path_to_error::deserialize::<_, BrokerdConfig>(document).err()?;
        Some(Self::at(error.path(), error.inner()))
    }

    pub(crate) fn at(path: &Path, error: &serde_yaml::Error) -> Self {
        let Some(section) = path.iter().next() else {
            return Self::at_top_level(error);
        };
        let known = match section {
            Segment::Map { key } => known_key(key),
            Segment::Seq { .. } | Segment::Enum { .. } | Segment::Unknown => None,
        };
        match known {
            Some(key) => Self::Setting {
                place: Place::Under(key),
                fault: Fault::of(error),
            },
            None => Self::Setting {
                place: Place::TopLevel,
                fault: Fault::UnknownKey,
            },
        }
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
    // Serde offers its verdict only as text, between a path and a position when it read a file,
    // and everything but the name of a missing key can quote that file.
    fn of(error: &serde_yaml::Error) -> Self {
        let text = error.to_string();
        // serde_yaml leaves the position out at 1:1, where an " at " can only be the file's own.
        let position = error
            .location()
            .map(|at| (at.line(), at.column()))
            .filter(|at| *at != (1, 1))
            .map(|(line, column)| format!(" at line {line} column {column}"));
        let verdict = position
            .and_then(|position| text.strip_suffix(&position))
            .unwrap_or(&text);
        let follows_path = |before: &str| before.is_empty() || before.ends_with(": ");
        if verdict
            .match_indices("unknown field `")
            .any(|(at, _)| follows_path(&verdict[..at]))
        {
            return Self::UnknownKey;
        }
        verdict
            .strip_suffix('`')
            .and_then(|rest| rest.rsplit_once("missing field `"))
            .filter(|(before, key)| follows_path(before) && !key.contains('`'))
            .map_or(Self::Value, |(_, key)| Self::MissingKey {
                key: key.to_owned(),
            })
    }
}

fn known_key(key: &str) -> Option<&'static str> {
    top_level_keys().iter().copied().find(|known| *known == key)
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

// YAML exposes key positions only on a decode error, so stop at the exact key in the already validated document.
pub(crate) fn key_line(bytes: &[u8], path: &[&str]) -> Option<usize> {
    match yaml::from_slice_seed(bytes, KeyPath(path)) {
        Err(YamlError::Syntax(error)) => error.location().map(|at| at.line()),
        Ok(()) => None,
        Err(error @ YamlError::Expansion { .. }) => {
            dekopon_core::warn_event!(
                event: "broker_constraint_location_unavailable",
                class: "yaml-expansion",
                error: &error
            );
            None
        }
    }
}

struct KeyPath<'a>(&'a [&'a str]);

impl<'de> DeserializeSeed<'de> for KeyPath<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, input: D) -> Result<(), D::Error> {
        input.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for KeyPath<'_> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a configuration mapping")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let Some((&name, rest)) = self.0.split_first() else {
            return Ok(());
        };
        while let Some(found) = map.next_key_seed(Key {
            name,
            last: rest.is_empty(),
        })? {
            if found {
                map.next_value_seed(KeyPath(rest))?;
            } else {
                map.next_value::<serde::de::IgnoredAny>()?;
            }
        }
        Ok(())
    }
}

struct Key<'a> {
    name: &'a str,
    last: bool,
}

impl<'de> DeserializeSeed<'de> for Key<'_> {
    type Value = bool;
    fn deserialize<D: Deserializer<'de>>(self, input: D) -> Result<bool, D::Error> {
        input.deserialize_str(self)
    }
}

impl Visitor<'_> for Key<'_> {
    type Value = bool;
    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a configuration key")
    }
    fn visit_str<E: serde::de::Error>(self, key: &str) -> Result<bool, E> {
        if self.last && key == self.name {
            return Err(E::custom("located setting"));
        }
        Ok(key == self.name)
    }
}
