use schemars::JsonSchema;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error as _, IntoDeserializer as _},
};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::progress::ProgressDetail;

const PROGRESS_DETAIL: &str = "progressDetail";

#[derive(Clone, Copy, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[schemars(description = "Personal settings for this agent in Slack direct messages.")]
pub(crate) struct Table {
    #[schemars(description = "Choose how much progress the agent shows while working.")]
    pub(crate) progress_detail: ProgressDetail,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Patch {
    #[serde(default, deserialize_with = "deserialize_values")]
    set: Values,
    #[serde(default)]
    reset: Vec<Property>,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Values {
    #[serde(default, deserialize_with = "present_string_enum")]
    #[schemars(with = "ProgressDetail", skip_serializing_if = "Option::is_none")]
    progress_detail: Option<ProgressDetail>,
}

fn deserialize_values<'de, D>(deserializer: D) -> Result<Values, D::Error>
where
    D: Deserializer<'de>,
{
    let fields = Map::<String, Value>::deserialize(deserializer)?;
    serde_json::from_value(Value::Object(fields)).map_err(D::Error::custom)
}

fn present_string_enum<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    deserialize_string_enum(deserializer).map(Some)
}

fn deserialize_string_enum<'de, T, D>(deserializer: D) -> Result<T, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    T::deserialize(value.into_deserializer())
}

#[derive(Clone, Copy, Debug, Eq, JsonSchema, PartialEq)]
#[schemars(rename_all = "camelCase")]
enum Property {
    ProgressDetail,
}

impl<'de> Deserialize<'de> for Property {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        match value.as_str() {
            PROGRESS_DETAIL => Ok(Self::ProgressDetail),
            _ => Err(D::Error::unknown_variant(&value, &[PROGRESS_DETAIL])),
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum PatchError {
    #[error("progressDetail appears in both set and reset")]
    SetAndResetProgressDetail,
    #[error("could not encode a validated setting")]
    Encode(#[from] serde_json::Error),
}

impl Patch {
    pub(crate) fn validate(self) -> Result<ValidatedPatch, PatchError> {
        let reset: Vec<_> = self.reset.into_iter().map(Property::key).collect();
        let mut set = Map::new();
        if let Some(value) = self.set.progress_detail {
            if reset.contains(&PROGRESS_DETAIL) {
                return Err(PatchError::SetAndResetProgressDetail);
            }
            set.insert(PROGRESS_DETAIL.to_owned(), serde_json::to_value(value)?);
        }
        Ok(ValidatedPatch { set, reset })
    }
}

impl Property {
    const fn key(self) -> &'static str {
        match self {
            Self::ProgressDetail => PROGRESS_DETAIL,
        }
    }
}

pub(crate) struct ValidatedPatch {
    set: Map<String, Value>,
    reset: Vec<&'static str>,
}

#[cfg(test)]
impl ValidatedPatch {
    pub(crate) fn fixture(values: impl Serialize) -> Self {
        let value = serde_json::to_value(values).unwrap();
        let Value::Object(set) = value else {
            panic!("fixture settings must serialize to an object");
        };
        Self {
            set,
            reset: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Overrides(Map<String, Value>);

impl Overrides {
    pub(crate) fn from_value(values: Map<String, Value>) -> Self {
        Self(values)
    }

    pub(crate) fn as_value(&self) -> &Map<String, Value> {
        &self.0
    }

    pub(crate) fn apply(&mut self, patch: ValidatedPatch) {
        for name in patch.reset {
            self.0.remove(name);
        }
        self.0.extend(patch.set);
    }

    pub(crate) fn progress_detail(&self) -> Option<ProgressDetail> {
        deserialize_string_enum(self.0.get(PROGRESS_DETAIL)?).ok()
    }

    pub(crate) fn view(self, defaults: Table) -> View {
        let active = self.progress_detail();
        let effective = Table {
            progress_detail: active.unwrap_or(defaults.progress_detail),
        };
        let overrides = self
            .0
            .into_iter()
            .map(|(name, value)| {
                let status = if name == PROGRESS_DETAIL {
                    if active.is_some() {
                        OverrideStatus::Active
                    } else {
                        OverrideStatus::InvalidValue
                    }
                } else {
                    OverrideStatus::UnknownProperty
                };
                (name, StoredOverride { value, status })
            })
            .collect();
        View {
            schema: schemars::schema_for!(Table),
            defaults,
            effective,
            overrides,
        }
    }
}

#[derive(Debug, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct View {
    #[schemars(with = "serde_json::Value")]
    schema: schemars::Schema,
    defaults: Table,
    effective: Table,
    overrides: std::collections::BTreeMap<String, StoredOverride>,
}

#[derive(Debug, JsonSchema, Serialize)]
struct StoredOverride {
    value: Value,
    status: OverrideStatus,
}

#[derive(Debug, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
enum OverrideStatus {
    Active,
    InvalidValue,
    UnknownProperty,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn typed_patch_refuses_bad_inputs_and_reset_inherits_the_authored_default() {
        for bad in [
            json!({"set": ["off"]}),
            json!({"set": {"progressDetail": {"off": null}}}),
            json!({"set": [{"detailed": null}]}),
            json!({"reset": [{"progressDetail": null}]}),
            json!({"set": {"progressDetail": null}}),
            json!({"set": {"progressDetail": 1}}),
            json!({"set": {"progressDetail": "unsupported"}}),
            json!({"set": {"unregistered": true}}),
            json!({"reset": ["unregistered"]}),
        ] {
            assert!(
                serde_json::from_value::<Patch>(bad.clone()).is_err(),
                "{bad}"
            );
        }

        let defaults = Table {
            progress_detail: ProgressDetail::Plain,
        };
        let mut overrides = Overrides::default();
        let set: Patch =
            serde_json::from_value(json!({"set": {"progressDetail": "detailed"}})).unwrap();
        overrides.apply(set.validate().unwrap());
        let contradictory: Patch = serde_json::from_value(
            json!({"set": {"progressDetail": "off"}, "reset": ["progressDetail"]}),
        )
        .unwrap();
        assert!(matches!(
            contradictory.validate(),
            Err(PatchError::SetAndResetProgressDetail)
        ));
        assert_eq!(overrides.progress_detail(), Some(ProgressDetail::Detailed));
        let reset: Patch = serde_json::from_value(json!({"reset": ["progressDetail"]})).unwrap();
        overrides.apply(reset.validate().unwrap());
        assert!(overrides.as_value().is_empty());
        let view = serde_json::to_value(overrides.view(defaults)).unwrap();
        assert_eq!(view["effective"]["progressDetail"], "plain");
        assert!(view["schema"]["description"].is_string());
        assert!(view["schema"]["properties"]["progressDetail"]["description"].is_string());
    }

    #[test]
    fn a_stored_value_outside_the_current_schema_remains_visible_and_inactive() {
        let stored = json!({"progressDetail": {"detailed": null}, "other": true});
        let overrides = Overrides::from_value(stored.as_object().unwrap().clone());
        let defaults = Table {
            progress_detail: ProgressDetail::Off,
        };
        let view = serde_json::to_value(overrides.view(defaults)).unwrap();
        assert_eq!(view["effective"]["progressDetail"], "off");
        assert_eq!(
            view["overrides"]["progressDetail"]["value"],
            json!({"detailed": null})
        );
        assert_eq!(
            view["overrides"]["progressDetail"]["status"],
            "invalidValue"
        );
        assert_eq!(view["overrides"]["other"]["status"], "unknownProperty");
    }
}
