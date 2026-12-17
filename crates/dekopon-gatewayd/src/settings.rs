use schemars::JsonSchema;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error as _, IntoDeserializer as _},
};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::progress::ProgressDetail;

const PROGRESS_DETAIL: &str = "progressDetail";
const PROMPT_INSTRUCTIONS: &str = "promptInstructions";
const PREFERRED_MODEL: &str = "preferredModel";
const MAX_PROMPT_CHARS: usize = 2_000;

#[derive(Clone, Debug, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Table {
    pub(crate) progress_detail: ProgressDetail,
    pub(crate) prompt_instructions: Option<String>,
    pub(crate) preferred_model: Option<String>,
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
#[schemars(description = "Personal settings for this agent in Slack direct messages.")]
struct Values {
    #[serde(default, deserialize_with = "present_string_enum")]
    #[schemars(
        with = "ProgressDetail",
        skip_serializing_if = "Option::is_none",
        description = "Choose how much progress the agent shows while working."
    )]
    progress_detail: Option<ProgressDetail>,
    #[serde(default, deserialize_with = "present_prompt_instructions")]
    #[schemars(
        with = "String",
        skip_serializing_if = "Option::is_none",
        length(max = MAX_PROMPT_CHARS),
        description = "Replace the authored instructions for your private Slack turns. An empty string removes that portion of the prompt."
    )]
    prompt_instructions: Option<String>,
    #[serde(default, deserialize_with = "present_string")]
    #[schemars(
        with = "String",
        skip_serializing_if = "Option::is_none",
        description = "Select a registered model for future private Slack threads from selectableModels."
    )]
    preferred_model: Option<String>,
}

fn present_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    String::deserialize(deserializer).map(Some)
}

fn present_prompt_instructions<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let text = String::deserialize(deserializer)?;
    if valid_prompt_instructions(&text) {
        return Ok(Some(text));
    }
    Err(D::Error::custom(
        "promptInstructions exceeds the character limit",
    ))
}

fn valid_prompt_instructions(text: &str) -> bool {
    text.chars().count() <= MAX_PROMPT_CHARS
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
    PromptInstructions,
    PreferredModel,
}

impl<'de> Deserialize<'de> for Property {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        match value.as_str() {
            PROGRESS_DETAIL => Ok(Self::ProgressDetail),
            PROMPT_INSTRUCTIONS => Ok(Self::PromptInstructions),
            PREFERRED_MODEL => Ok(Self::PreferredModel),
            _ => Err(D::Error::unknown_variant(
                &value,
                &[PROGRESS_DETAIL, PROMPT_INSTRUCTIONS, PREFERRED_MODEL],
            )),
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum PatchError {
    #[error("{0} appears in both set and reset")]
    SetAndReset(&'static str),
    #[error("could not encode a validated setting")]
    Encode(#[from] serde_json::Error),
}

impl Patch {
    pub(crate) fn preferred_model(&self) -> Option<&str> {
        self.set.preferred_model.as_deref()
    }

    pub(crate) fn validate(self) -> Result<ValidatedPatch, PatchError> {
        let reset: Vec<_> = self.reset.into_iter().map(Property::key).collect();
        let mut set = Map::new();
        if let Some(value) = self.set.progress_detail {
            set.insert(PROGRESS_DETAIL.to_owned(), serde_json::to_value(value)?);
        }
        if let Some(value) = self.set.prompt_instructions {
            set.insert(PROMPT_INSTRUCTIONS.to_owned(), Value::String(value));
        }
        if let Some(value) = self.set.preferred_model {
            set.insert(PREFERRED_MODEL.to_owned(), Value::String(value));
        }
        if let Some(name) = reset.iter().find(|name| set.contains_key(**name)) {
            return Err(PatchError::SetAndReset(name));
        }
        Ok(ValidatedPatch { set, reset })
    }
}

impl Property {
    const fn key(self) -> &'static str {
        match self {
            Self::ProgressDetail => PROGRESS_DETAIL,
            Self::PromptInstructions => PROMPT_INSTRUCTIONS,
            Self::PreferredModel => PREFERRED_MODEL,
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

    pub(crate) fn prompt_instructions(&self) -> Option<&str> {
        self.0
            .get(PROMPT_INSTRUCTIONS)?
            .as_str()
            .filter(|text| valid_prompt_instructions(text))
    }

    pub(crate) fn preferred_model(&self) -> Option<&str> {
        self.0.get(PREFERRED_MODEL)?.as_str()
    }

    pub(crate) fn view(self, defaults: Table, selectable_models: Vec<String>) -> View {
        let progress = self.progress_detail();
        let prompt = self.prompt_instructions();
        let model = self
            .preferred_model()
            .filter(|alias| selectable_models.iter().any(|choice| choice == alias));
        let effective = Table {
            progress_detail: progress.unwrap_or(defaults.progress_detail),
            prompt_instructions: prompt
                .map(str::to_owned)
                .or_else(|| defaults.prompt_instructions.clone()),
            preferred_model: model
                .map(str::to_owned)
                .or_else(|| defaults.preferred_model.clone()),
        };
        let prompt_active = prompt.is_some();
        let model_active = model.is_some();
        let overrides = self
            .0
            .into_iter()
            .map(|(name, value)| {
                let active = match name.as_str() {
                    PROGRESS_DETAIL => Some(progress.is_some()),
                    PROMPT_INSTRUCTIONS => Some(prompt_active),
                    PREFERRED_MODEL => Some(model_active),
                    _ => None,
                };
                let status = match active {
                    Some(true) => OverrideStatus::Active,
                    Some(false) => OverrideStatus::InvalidValue,
                    None => OverrideStatus::UnknownProperty,
                };
                (name, StoredOverride { value, status })
            })
            .collect();
        View {
            schema: schemars::schema_for!(Values),
            defaults,
            effective,
            overrides,
            selectable_models,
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
    selectable_models: Vec<String>,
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
            prompt_instructions: None,
            preferred_model: None,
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
            Err(PatchError::SetAndReset(PROGRESS_DETAIL))
        ));
        assert_eq!(overrides.progress_detail(), Some(ProgressDetail::Detailed));
        let reset: Patch = serde_json::from_value(json!({"reset": ["progressDetail"]})).unwrap();
        overrides.apply(reset.validate().unwrap());
        assert!(overrides.as_value().is_empty());
        let view = serde_json::to_value(overrides.view(defaults, Vec::new())).unwrap();
        assert_eq!(view["effective"]["progressDetail"], "plain");
        assert!(view["schema"]["description"].is_string());
        assert!(view["schema"]["properties"]["progressDetail"]["description"].is_string());
    }

    #[test]
    fn the_table_schema_describes_the_same_private_prompt_limit_as_the_decoder() {
        let authored = Table {
            progress_detail: ProgressDetail::Plain,
            prompt_instructions: Some("The authored default.".into()),
            preferred_model: None,
        };
        let view = json!(Overrides::default().view(authored, Vec::new()));
        let schema = &view["schema"]["properties"]["promptInstructions"];
        assert_eq!(schema["type"], "string");
        assert_eq!(schema["maxLength"], MAX_PROMPT_CHARS);
        assert!(schema["description"].is_string());
        assert_eq!(
            view["defaults"]["promptInstructions"],
            "The authored default."
        );
        for valid in ["".to_owned(), "é".repeat(MAX_PROMPT_CHARS)] {
            assert!(
                serde_json::from_value::<Patch>(json!({"set": {"promptInstructions": valid}}),)
                    .is_ok()
            );
        }
        for invalid in [
            json!(null),
            json!([]),
            json!({}),
            json!("a".repeat(MAX_PROMPT_CHARS + 1)),
        ] {
            assert!(
                serde_json::from_value::<Patch>(json!({"set": {"promptInstructions": invalid}}),)
                    .is_err()
            );
        }
        let overlap: Patch = serde_json::from_value(json!({
            "set":{"progressDetail":"detailed", "promptInstructions":"Private."},
            "reset":["promptInstructions"]
        }))
        .unwrap();
        assert!(matches!(
            overlap.validate(),
            Err(PatchError::SetAndReset(PROMPT_INSTRUCTIONS))
        ));
    }

    #[test]
    fn a_stored_value_outside_the_current_schema_remains_visible_and_inactive() {
        let stored = json!({"progressDetail": {"detailed": null}, "other": true});
        let overrides = Overrides::from_value(stored.as_object().unwrap().clone());
        let defaults = Table {
            progress_detail: ProgressDetail::Off,
            prompt_instructions: None,
            preferred_model: None,
        };
        let view = serde_json::to_value(overrides.view(defaults, Vec::new())).unwrap();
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
