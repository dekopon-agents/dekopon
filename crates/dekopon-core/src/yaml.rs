use std::{cell::Cell, fmt, marker::PhantomData};

use serde::de::{
    self, DeserializeOwned, DeserializeSeed, Deserializer, EnumAccess, MapAccess, SeqAccess,
    VariantAccess, Visitor,
};
use thiserror::Error;

const BUDGET_BYTES: usize = 64 * 1024 * 1024;
const NODE_BYTES: usize = 32;

#[derive(Debug, Error)]
pub enum YamlError {
    #[error(transparent)]
    Syntax(serde_yaml::Error),
    #[error("YAML aliases expand past the {budget}-byte decode budget")]
    Expansion { budget: usize },
}

pub fn from_slice<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, YamlError> {
    from_slice_seed(bytes, PhantomData)
}

pub fn from_slice_seed<T>(
    bytes: &[u8],
    seed: impl for<'de> DeserializeSeed<'de, Value = T>,
) -> Result<T, YamlError> {
    from_slice_within(bytes, seed, BUDGET_BYTES)
}

fn from_slice_within<T>(
    bytes: &[u8],
    seed: impl for<'de> DeserializeSeed<'de, Value = T>,
    limit: usize,
) -> Result<T, YamlError> {
    let budget = Budget(Cell::new(Some(limit)));
    seed.deserialize(Bounded {
        inner: serde_yaml::Deserializer::from_slice(bytes),
        budget: &budget,
    })
    .map_err(|source| match budget.0.get() {
        Some(_) => YamlError::Syntax(source),
        None => YamlError::Expansion { budget: limit },
    })
}

struct Budget(Cell<Option<usize>>);

impl Budget {
    fn charge<E: de::Error>(&self, bytes: usize) -> Result<(), E> {
        let remaining = self
            .0
            .get()
            .and_then(|remaining| remaining.checked_sub(NODE_BYTES.saturating_add(bytes)));
        self.0.set(remaining);
        match remaining {
            Some(_) => Ok(()),
            None => Err(E::custom("YAML aliases expand past the decode budget")),
        }
    }
}

struct Bounded<'b, D> {
    inner: D,
    budget: &'b Budget,
}

struct Charged<'b, V> {
    inner: V,
    budget: &'b Budget,
}

impl<'b, V> Charged<'b, V> {
    fn new(inner: V, budget: &'b Budget) -> Self {
        Self { inner, budget }
    }
}

macro_rules! forward_deserialize {
    ($($method:ident($($arg:ident: $ty:ty),*);)*) => {
        $(
            fn $method<V: Visitor<'de>>(self, $($arg: $ty,)* visitor: V) -> Result<V::Value, D::Error> {
                self.inner.$method($($arg,)* Charged::new(visitor, self.budget))
            }
        )*
    };
}

impl<'de, D: Deserializer<'de>> Deserializer<'de> for Bounded<'_, D> {
    type Error = D::Error;

    forward_deserialize! {
        deserialize_any();
        deserialize_bool();
        deserialize_i8();
        deserialize_i16();
        deserialize_i32();
        deserialize_i64();
        deserialize_i128();
        deserialize_u8();
        deserialize_u16();
        deserialize_u32();
        deserialize_u64();
        deserialize_u128();
        deserialize_f32();
        deserialize_f64();
        deserialize_char();
        deserialize_str();
        deserialize_string();
        deserialize_bytes();
        deserialize_byte_buf();
        deserialize_option();
        deserialize_unit();
        deserialize_unit_struct(name: &'static str);
        deserialize_newtype_struct(name: &'static str);
        deserialize_seq();
        deserialize_tuple(len: usize);
        deserialize_tuple_struct(name: &'static str, len: usize);
        deserialize_map();
        deserialize_struct(name: &'static str, fields: &'static [&'static str]);
        deserialize_enum(name: &'static str, variants: &'static [&'static str]);
        deserialize_identifier();
        deserialize_ignored_any();
    }

    fn is_human_readable(&self) -> bool {
        self.inner.is_human_readable()
    }
}

macro_rules! forward_visit {
    ($($method:ident($ty:ty) => $len:expr;)*) => {
        $(
            fn $method<E: de::Error>(self, value: $ty) -> Result<V::Value, E> {
                self.budget.charge($len(&value))?;
                self.inner.$method(value)
            }
        )*
    };
}

fn fixed<T>(_: &T) -> usize {
    0
}

fn text(value: &&str) -> usize {
    value.len()
}

fn bytes(value: &&[u8]) -> usize {
    value.len()
}

impl<'de, V: Visitor<'de>> Visitor<'de> for Charged<'_, V> {
    type Value = V::Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.expecting(formatter)
    }

    forward_visit! {
        visit_bool(bool) => fixed;
        visit_i8(i8) => fixed;
        visit_i16(i16) => fixed;
        visit_i32(i32) => fixed;
        visit_i64(i64) => fixed;
        visit_i128(i128) => fixed;
        visit_u8(u8) => fixed;
        visit_u16(u16) => fixed;
        visit_u32(u32) => fixed;
        visit_u64(u64) => fixed;
        visit_u128(u128) => fixed;
        visit_f32(f32) => fixed;
        visit_f64(f64) => fixed;
        visit_char(char) => fixed;
        visit_str(&str) => text;
        visit_borrowed_str(&'de str) => text;
        visit_string(String) => String::len;
        visit_bytes(&[u8]) => bytes;
        visit_borrowed_bytes(&'de [u8]) => bytes;
        visit_byte_buf(Vec<u8>) => Vec::len;
    }

    fn visit_none<E: de::Error>(self) -> Result<V::Value, E> {
        self.budget.charge(0)?;
        self.inner.visit_none()
    }

    fn visit_unit<E: de::Error>(self) -> Result<V::Value, E> {
        self.budget.charge(0)?;
        self.inner.visit_unit()
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<V::Value, D::Error> {
        self.budget.charge(0)?;
        self.inner.visit_some(Bounded {
            inner: deserializer,
            budget: self.budget,
        })
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<V::Value, D::Error> {
        self.budget.charge(0)?;
        self.inner.visit_newtype_struct(Bounded {
            inner: deserializer,
            budget: self.budget,
        })
    }

    fn visit_seq<A: SeqAccess<'de>>(self, access: A) -> Result<V::Value, A::Error> {
        self.budget.charge(0)?;
        self.inner.visit_seq(Charged::new(access, self.budget))
    }

    fn visit_map<A: MapAccess<'de>>(self, access: A) -> Result<V::Value, A::Error> {
        self.budget.charge(0)?;
        self.inner.visit_map(Charged::new(access, self.budget))
    }

    fn visit_enum<A: EnumAccess<'de>>(self, access: A) -> Result<V::Value, A::Error> {
        self.budget.charge(0)?;
        self.inner.visit_enum(Charged::new(access, self.budget))
    }
}

impl<'de, S: DeserializeSeed<'de>> DeserializeSeed<'de> for Charged<'_, S> {
    type Value = S::Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<S::Value, D::Error> {
        self.inner.deserialize(Bounded {
            inner: deserializer,
            budget: self.budget,
        })
    }
}

impl<'de, A: SeqAccess<'de>> SeqAccess<'de> for Charged<'_, A> {
    type Error = A::Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, A::Error> {
        self.inner
            .next_element_seed(Charged::new(seed, self.budget))
    }

    fn size_hint(&self) -> Option<usize> {
        self.inner.size_hint()
    }
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for Charged<'_, A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, A::Error> {
        self.inner.next_key_seed(Charged::new(seed, self.budget))
    }

    fn next_value_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<T::Value, A::Error> {
        self.inner.next_value_seed(Charged::new(seed, self.budget))
    }

    fn size_hint(&self) -> Option<usize> {
        self.inner.size_hint()
    }
}

impl<'b, 'de, A: EnumAccess<'de>> EnumAccess<'de> for Charged<'b, A> {
    type Error = A::Error;
    type Variant = Charged<'b, A::Variant>;

    fn variant_seed<T: DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<(T::Value, Self::Variant), A::Error> {
        let (value, variant) = self.inner.variant_seed(Charged::new(seed, self.budget))?;
        Ok((value, Charged::new(variant, self.budget)))
    }
}

impl<'de, A: VariantAccess<'de>> VariantAccess<'de> for Charged<'_, A> {
    type Error = A::Error;

    fn unit_variant(self) -> Result<(), A::Error> {
        self.inner.unit_variant()
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, A::Error> {
        self.inner
            .newtype_variant_seed(Charged::new(seed, self.budget))
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, A::Error> {
        self.inner
            .tuple_variant(len, Charged::new(visitor, self.budget))
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, A::Error> {
        self.inner
            .struct_variant(fields, Charged::new(visitor, self.budget))
    }
}

#[cfg(test)]
mod tests {
    use serde_yaml::Value;

    use super::*;

    #[test]
    fn an_alias_bomb_under_the_input_cap_is_refused() {
        let document = format!(
            "anchor: &a {}\ncopies: [{}*a]\n",
            "x".repeat(300 * 1024),
            "*a,".repeat(230_000)
        );
        assert!(document.len() < 1024 * 1024);
        assert!(matches!(
            from_slice::<Value>(document.as_bytes()),
            Err(YamlError::Expansion { .. })
        ));
    }

    #[test]
    fn aliased_small_nodes_are_charged_per_node() {
        let document = format!(
            "flat: &a [{}~]\ncopies: [{}*a]\n",
            "~,".repeat(599),
            "*a,".repeat(599)
        );
        assert!(matches!(
            from_slice_within(document.as_bytes(), PhantomData::<Value>, 1024 * 1024),
            Err(YamlError::Expansion { budget: 1_048_576 })
        ));
    }

    #[test]
    fn anchors_decode_equal_to_their_expansion() {
        let aliased = from_slice::<Value>(
            b"base: &base {name: ada, roles: [a, b]}\ncopy: *base\nlist: [*base, &x 7, *x]\n",
        )
        .expect("aliased document");
        let expanded = from_slice::<Value>(
            b"base: {name: ada, roles: [a, b]}\ncopy: {name: ada, roles: [a, b]}\nlist: [{name: ada, roles: [a, b]}, 7, 7]\n",
        )
        .expect("expanded document");
        assert_eq!(aliased, expanded);
    }
}
