use serde::{
    Deserialize, Serialize,
    de::{IgnoredAny, MapAccess, SeqAccess, Visitor, value::MapAccessDeserializer},
};
use serde_json::{Deserializer, Number};
use std::{fmt, marker::PhantomData};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum UsageFormat {
    Exa,
    GptImage,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct HttpUsage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub estimated_cost_usd: Option<Number>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Exa {
    #[serde(alias = "citations")]
    results: Option<Vec<IgnoredAny>>,
    cost_dollars: Option<Object<Cost>>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Cost {
    total: Amount,
}

#[derive(Deserialize)]
struct Image {
    usage: Option<Object<Tokens>>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Tokens {
    input_tokens: Amount,
    output_tokens: Amount,
    total_tokens: Amount,
}

impl UsageFormat {
    pub(crate) fn read<'de>(
        self,
        mut json: Deserializer<impl serde_json::de::Read<'de>>,
    ) -> Option<HttpUsage> {
        let parsed = match self {
            Self::Exa => Object::<Exa>::deserialize(&mut json).map(|Object(response)| HttpUsage {
                result_count: response.results.map(|results| results.len() as u64),
                estimated_cost_usd: response.cost_dollars.and_then(|Object(cost)| cost.total.0),
                ..HttpUsage::default()
            }),
            Self::GptImage => Object::<Image>::deserialize(&mut json).map(|Object(response)| {
                response
                    .usage
                    .map_or_else(HttpUsage::default, |Object(usage)| HttpUsage {
                        input_tokens: usage.input_tokens.count(),
                        output_tokens: usage.output_tokens.count(),
                        total_tokens: usage.total_tokens.count(),
                        ..HttpUsage::default()
                    })
            }),
        };
        match parsed.and_then(|usage| json.end().map(|()| usage)) {
            Ok(usage) => (usage != HttpUsage::default()).then_some(usage),
            Err(error) => {
                tracing::debug!(name: "http.usage.unreadable", category = ?error.classify(), kind = ?error.io_error_kind(), "http.usage.unreadable");
                None
            }
        }
    }
}

// Serde also decodes structs from positional arrays, which would turn unrelated values into charges.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Named<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Named<T> {
            type Value = Object<T>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }
        deserializer.deserialize_map(Named(PhantomData))
    }
}

#[derive(Default)]
struct Amount(Option<Number>);

impl Amount {
    fn count(self) -> Option<u64> {
        self.0?.as_u64()
    }
}

impl<'de> Deserialize<'de> for Amount {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Numeric;
        impl<'de> Visitor<'de> for Numeric {
            type Value = Amount;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a nonnegative number")
            }
            fn visit_u64<E>(self, value: u64) -> Result<Amount, E> {
                Ok(Amount(Some(value.into())))
            }
            fn visit_f64<E>(self, value: f64) -> Result<Amount, E> {
                Ok(Amount(Number::from_f64(value).filter(|_| value >= 0.0)))
            }
            fn visit_unit<E>(self) -> Result<Amount, E> {
                Ok(Amount(None))
            }
            fn visit_i64<E>(self, _: i64) -> Result<Amount, E> {
                Ok(Amount(None))
            }
            fn visit_str<E>(self, _: &str) -> Result<Amount, E> {
                Ok(Amount(None))
            }
            fn visit_bool<E>(self, _: bool) -> Result<Amount, E> {
                Ok(Amount(None))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Amount, A::Error> {
                IgnoredAny.visit_seq(seq).map(|_| Amount(None))
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Amount, A::Error> {
                IgnoredAny.visit_map(map).map(|_| Amount(None))
            }
        }
        deserializer.deserialize_any(Numeric)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn only_named_numbers_in_the_selected_format_count() {
        for (format, body, expected) in [
            (
                UsageFormat::Exa,
                r#"{"results":[],"usage":{"total_tokens":7}}"#,
                json!({"resultCount":0}),
            ),
            (
                UsageFormat::Exa,
                r#"{"citations":[{}],"costDollars":{"total":"private"}}"#,
                json!({"resultCount":1}),
            ),
            (
                UsageFormat::Exa,
                r#"{"costDollars":{"total":0}}"#,
                json!({"estimatedCostUsd":0}),
            ),
            (
                UsageFormat::GptImage,
                r#"{"usage":{"input_tokens":0,"output_tokens":"private","total_tokens":17}}"#,
                json!({"inputTokens":0,"totalTokens":17}),
            ),
            (
                UsageFormat::GptImage,
                r#"{"usage":{"input_tokens":-1,"output_tokens":2.5}}"#,
                json!(null),
            ),
            (UsageFormat::GptImage, r#"{"usage":[1,2,3]}"#, json!(null)),
            (UsageFormat::Exa, r#"{"results":[]}{}"#, json!(null)),
        ] {
            let usage = format.read(Deserializer::from_str(body));
            assert_eq!(serde_json::to_value(usage).unwrap(), expected, "{body}");
        }
    }
}
