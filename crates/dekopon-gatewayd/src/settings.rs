use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};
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
    #[serde(default)]
    set: Values,
    #[serde(default)]
    reset: Vec<Property>,
}

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Values {
    #[serde(default, deserialize_with = "present")]
    #[schemars(with = "ProgressDetail", skip_serializing_if = "Option::is_none")]
    progress_detail: Option<ProgressDetail>,
}

fn present<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Property {
    ProgressDetail,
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
        serde_json::from_value(self.0.get(PROGRESS_DETAIL)?.clone()).ok()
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
            json!({"set": {"progressDetail": null}}),
            json!({"set": {"progressDetail": 1}}),
            json!({"set": {"progressDetail": "unsupported"}}),
            json!({"set": {"unregistered": true}}),
            json!({"reset": ["unregistered"]}),
        ] {
            assert!(serde_json::from_value::<Patch>(bad).is_err());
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
        let stored = json!({"progressDetail": "retired", "other": true});
        let overrides = Overrides::from_value(stored.as_object().unwrap().clone());
        let defaults = Table {
            progress_detail: ProgressDetail::Off,
        };
        let view = serde_json::to_value(overrides.view(defaults)).unwrap();
        assert_eq!(view["effective"]["progressDetail"], "off");
        assert_eq!(view["overrides"]["progressDetail"]["value"], "retired");
        assert_eq!(
            view["overrides"]["progressDetail"]["status"],
            "invalidValue"
        );
        assert_eq!(view["overrides"]["other"]["status"], "unknownProperty");
    }
}
