use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime},
};

use dekopon_agent::meta::ReactionsView;
use dekopon_broker_protocol::{Conversation, ConversationKind};
use dekopon_core::PrincipalId;
use schemars::JsonSchema;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error as _, IntoDeserializer as _},
};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::{
    config::ModelConfig,
    progress::{FooterFields, FooterTemplate, ProgressDetail, ProgressShown, TemplateView},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Owner {
    Person(PrincipalId),
    // Names the channel or group and never the thread, so one choice covers every thread in it.
    Room(String),
}

impl Owner {
    pub(crate) fn of(
        transport: &str,
        conversation: &Conversation,
        person: Option<&PrincipalId>,
    ) -> Option<Self> {
        match conversation.kind {
            ConversationKind::DirectMessage => person.map(Self::from),
            ConversationKind::GroupDirectMessage
            | ConversationKind::Channel
            | ConversationKind::Thread => {
                Some(Self::Room(format!("{transport}/{}", conversation.id)))
            }
        }
    }

    pub(crate) fn key(&self) -> &str {
        match self {
            Self::Person(principal) => principal.as_str(),
            Self::Room(room) => room,
        }
    }
}

impl From<&PrincipalId> for Owner {
    fn from(principal: &PrincipalId) -> Self {
        Self::Person(principal.clone())
    }
}

pub(crate) struct PrivateThread {
    pub(crate) stem: String,
    pub(crate) turn: ThreadTurn,
    pub(crate) choices: Arc<BTreeMap<String, Arc<ModelConfig>>>,
}

pub(crate) enum ThreadTurn {
    Opening(Arc<ModelConfig>),
    Reply,
    Background,
}

const REPEATING_WAKES: &str = "repeatingWakes";

#[derive(Clone, Copy, Debug, Deserialize, Eq, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum RepeatChoice {
    Yes,
    NotFor30Days,
    Never,
}

#[derive(Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum RepeatPolicy {
    Ask,
    Yes,
    NotUntil(String),
    Never,
}

impl RepeatChoice {
    fn starting(self, now: SystemTime) -> RepeatPolicy {
        match self {
            Self::Yes => RepeatPolicy::Yes,
            Self::NotFor30Days => RepeatPolicy::NotUntil(
                humantime::format_rfc3339(now + Duration::from_secs(30 * 86400)).to_string(),
            ),
            Self::Never => RepeatPolicy::Never,
        }
    }
}

const THREAD_MODEL: &str = "threadModel";
const FOOTER: &str = "footer";
const FOOTER_TEMPLATE: &str = "footerTemplate";
const PROGRESS_DETAIL: &str = "progressDetail";
const PROMPT_INSTRUCTIONS: &str = "promptInstructions";
const MAX_PROMPT_CHARS: usize = 2_000;
const PROGRESS_DETAIL_DESCRIPTION: &str = "Progress cards show steps (plain), commands (detailed) or nothing (off). On a progress line, detailed adds turn and call counts.";

#[derive(Clone, Debug, Default, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Defaults {
    pub(crate) progress_detail: ProgressDetail,
    pub(crate) has_authored_prompt: bool,
    pub(crate) private_prompt_overrides: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) thread_model: Option<String>,
    pub(crate) allowed_thread_models: Vec<String>,
}

#[derive(Debug, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
struct Effective {
    repeating_wakes: RepeatPolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    thread_model: Option<String>,
    footer: FooterFields,
    footer_preview: String,
    progress_detail: ProgressDetail,
    prompt_instructions_source: PromptSource,
}

#[derive(Debug, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
enum PromptSource {
    Authored,
    Override,
    Removed,
    Unset,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct Patch {
    #[serde(default)]
    #[schemars(description = "Return the proposed values and sample footer without saving.")]
    pub(crate) preview: bool,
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
        with = "RepeatChoice",
        skip_serializing_if = "Option::is_none",
        description = "This agent’s suggested repeats and PR watches across chats. Reset to ask. Direct requests still work."
    )]
    repeating_wakes: Option<RepeatChoice>,
    #[serde(default, deserialize_with = "present_string_enum")]
    #[schemars(
        with = "String",
        skip_serializing_if = "Option::is_none",
        description = "New private Slack threads use a model from defaults.allowedThreadModels. Reset for the default. Existing threads keep allowed models."
    )]
    thread_model: Option<String>,
    #[serde(default, deserialize_with = "present_footer")]
    #[schemars(
        with = "FooterFields",
        skip_serializing_if = "Option::is_none",
        description = "Slack and Discord footer fields, in order, once each. First attempt 🔥 hit, ☃️ miss, ? unknown. Retries separate. Cost in dollars, + if incomplete. Use preview:true beside set or reset for effective.footerPreview."
    )]
    footer: Option<FooterFields>,
    #[serde(default, deserialize_with = "present_template")]
    #[schemars(
        with = "String",
        skip_serializing_if = "Option::is_none",
        description = "Overrides footer in this chat until the gateway restarts."
    )]
    footer_template: Option<FooterTemplate>,
    #[serde(default, deserialize_with = "present_string_enum")]
    #[schemars(
        with = "ProgressDetail",
        skip_serializing_if = "Option::is_none",
        description = PROGRESS_DETAIL_DESCRIPTION
    )]
    progress_detail: Option<ProgressDetail>,
    #[serde(default, deserialize_with = "present_prompt_instructions")]
    #[schemars(
        with = "String",
        skip_serializing_if = "Option::is_none",
        length(max = MAX_PROMPT_CHARS),
        description = "When enabled, replaces private Slack instructions. Empty removes them. Limit 2000 characters per value, 4096 bytes per request."
    )]
    prompt_instructions: Option<String>,
}

fn present_footer<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<FooterFields>, D::Error> {
    FooterFields::deserialize(deserializer).map(Some)
}

fn present_template<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<FooterTemplate>, D::Error> {
    FooterTemplate::deserialize(deserializer).map(Some)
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
    RepeatingWakes,
    ThreadModel,
    Footer,
    FooterTemplate,
    ProgressDetail,
    PromptInstructions,
}

impl<'de> Deserialize<'de> for Property {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        match value.as_str() {
            REPEATING_WAKES => Ok(Self::RepeatingWakes),
            THREAD_MODEL => Ok(Self::ThreadModel),
            FOOTER => Ok(Self::Footer),
            FOOTER_TEMPLATE => Ok(Self::FooterTemplate),
            PROGRESS_DETAIL => Ok(Self::ProgressDetail),
            PROMPT_INSTRUCTIONS => Ok(Self::PromptInstructions),
            _ => Err(D::Error::unknown_variant(
                &value,
                &[
                    REPEATING_WAKES,
                    THREAD_MODEL,
                    FOOTER,
                    FOOTER_TEMPLATE,
                    PROGRESS_DETAIL,
                    PROMPT_INSTRUCTIONS,
                ],
            )),
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum PatchError {
    #[error("properties in both set and reset: {}", .0.join(", "))]
    SetAndReset(Vec<&'static str>),
    #[error("could not encode a validated setting")]
    Encode(#[from] serde_json::Error),
}

impl Patch {
    pub(crate) fn repeating_wakes(choice: RepeatChoice) -> Self {
        Self {
            preview: false,
            set: Values {
                repeating_wakes: Some(choice),
                ..Values::default()
            },
            reset: Vec::new(),
        }
    }

    pub(crate) fn thread_model_allowed(&self, choices: &[String]) -> bool {
        self.set
            .thread_model
            .as_ref()
            .is_none_or(|model| choices.contains(model))
            && (!self.reset.contains(&Property::ThreadModel) || !choices.is_empty())
    }

    pub(crate) fn touches_prompt(&self) -> bool {
        self.set.prompt_instructions.is_some() || self.reset.contains(&Property::PromptInstructions)
    }

    pub(crate) fn personal(&self) -> Vec<&'static str> {
        self.set
            .names()
            .chain(self.reset.iter().map(|property| property.key()))
            .filter(|name| *name != PROGRESS_DETAIL && *name != FOOTER_TEMPLATE)
            .collect()
    }

    pub(crate) fn note(&self, shown: ProgressShown) -> Option<String> {
        let set = self.set.progress_detail;
        if set.is_none() && !self.reset.contains(&Property::ProgressDetail) {
            return None;
        }
        let line = match (shown, set) {
            (ProgressShown::Nothing, _) => {
                "This chat shows no progress card, so nothing changes here."
            }
            (ProgressShown::Line, Some(ProgressDetail::Detailed)) => {
                "This chat shows no progress card, so commands don't show here. When it shows a progress line, detailed adds turn and call counts to it."
            }
            (ProgressShown::Line, Some(ProgressDetail::Off | ProgressDetail::Plain) | None)
            | (ProgressShown::Card, _) => return None,
        };
        Some(if self.preview {
            line.to_owned()
        } else {
            format!("Saved. {line}")
        })
    }

    pub(crate) fn touches_saved(&self) -> bool {
        self.set.names().any(|name| name != FOOTER_TEMPLATE)
            || self
                .reset
                .iter()
                .any(|property| *property != Property::FooterTemplate)
    }

    pub(crate) fn take_template(&mut self) -> Result<Option<TemplateChange>, PatchError> {
        self.refuse_conflicts()?;
        if let Some(template) = self.set.footer_template.take() {
            return Ok(Some(TemplateChange::Set(template)));
        }
        let before = self.reset.len();
        self.reset
            .retain(|property| *property != Property::FooterTemplate);
        Ok((self.reset.len() < before).then_some(TemplateChange::Clear))
    }

    fn refuse_conflicts(&self) -> Result<(), PatchError> {
        let conflicts: Vec<_> = self
            .set
            .names()
            .filter(|name| self.reset.iter().any(|property| property.key() == *name))
            .collect();
        if conflicts.is_empty() {
            Ok(())
        } else {
            Err(PatchError::SetAndReset(conflicts))
        }
    }

    pub(crate) fn validate(self) -> Result<ValidatedPatch, PatchError> {
        self.refuse_conflicts()?;
        let reset: Vec<_> = self.reset.into_iter().map(Property::key).collect();
        let mut set = Map::new();
        if let Some(value) = self.set.repeating_wakes {
            set.insert(
                REPEATING_WAKES.to_owned(),
                serde_json::to_value(value.starting(SystemTime::now()))?,
            );
        }
        if let Some(value) = self.set.thread_model {
            set.insert(THREAD_MODEL.to_owned(), Value::String(value));
        }
        if let Some(value) = self.set.footer {
            set.insert(FOOTER.to_owned(), serde_json::to_value(value)?);
        }
        if let Some(value) = self.set.progress_detail {
            set.insert(PROGRESS_DETAIL.to_owned(), serde_json::to_value(value)?);
        }
        if let Some(value) = self.set.prompt_instructions {
            set.insert(PROMPT_INSTRUCTIONS.to_owned(), Value::String(value));
        }
        Ok(ValidatedPatch { set, reset })
    }
}

pub(crate) enum TemplateChange {
    Set(FooterTemplate),
    Clear,
}

impl Values {
    fn names(&self) -> impl Iterator<Item = &'static str> {
        [
            (PROGRESS_DETAIL, self.progress_detail.is_some()),
            (REPEATING_WAKES, self.repeating_wakes.is_some()),
            (THREAD_MODEL, self.thread_model.is_some()),
            (FOOTER, self.footer.is_some()),
            (FOOTER_TEMPLATE, self.footer_template.is_some()),
            (PROMPT_INSTRUCTIONS, self.prompt_instructions.is_some()),
        ]
        .into_iter()
        .filter_map(|(name, present)| present.then_some(name))
    }
}

impl Property {
    const fn key(self) -> &'static str {
        match self {
            Self::RepeatingWakes => REPEATING_WAKES,
            Self::ThreadModel => THREAD_MODEL,
            Self::Footer => FOOTER,
            Self::FooterTemplate => FOOTER_TEMPLATE,
            Self::ProgressDetail => PROGRESS_DETAIL,
            Self::PromptInstructions => PROMPT_INSTRUCTIONS,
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

    pub(crate) fn retain_footer(&mut self) {
        self.0.retain(|key, _| key == FOOTER);
    }

    pub(crate) fn repeating_wakes(&self, now: SystemTime) -> RepeatPolicy {
        let Some(value) = self.0.get(REPEATING_WAKES) else {
            return RepeatPolicy::Ask;
        };
        match RepeatPolicy::deserialize(value) {
            Ok(RepeatPolicy::NotUntil(date)) => match humantime::parse_rfc3339(&date) {
                Ok(until) if now < until => RepeatPolicy::NotUntil(date),
                Ok(_) => RepeatPolicy::Ask,
                Err(error) => {
                    dekopon_core::warn_event!(event: "invalid_repeat_expiry", class: "invalid", error: &error);
                    RepeatPolicy::Ask
                }
            },
            Ok(policy) => policy,
            Err(error) => {
                dekopon_core::warn_event!(event: "invalid_repeating_wakes", class: "invalid", error: &error);
                RepeatPolicy::Ask
            }
        }
    }

    pub(crate) fn footer(&self) -> Option<FooterFields> {
        match FooterFields::deserialize(self.0.get(FOOTER)?) {
            Ok(fields) => Some(fields),
            Err(error) => {
                dekopon_core::warn_event!(
                    event: "invalid_saved_footer",
                    class: "invalid",
                    error: &error
                );
                None
            }
        }
    }

    pub(crate) fn thread_model(&self) -> Option<&str> {
        self.0.get(THREAD_MODEL)?.as_str()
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

    pub(crate) fn applied_prompt(&self, enabled: bool) -> Option<&str> {
        self.prompt_instructions().filter(|_| enabled)
    }

    pub(crate) fn view(self, defaults: Defaults) -> View {
        let progress = self.progress_detail();
        let prompt = self.applied_prompt(defaults.private_prompt_overrides);
        let prompt_status = match (
            self.prompt_instructions().is_some(),
            defaults.private_prompt_overrides,
        ) {
            (true, true) => OverrideStatus::Active,
            (true, false) => OverrideStatus::Dormant,
            (false, _) => OverrideStatus::InvalidValue,
        };
        let footer = self.footer();
        let valid_footer = footer.is_some();
        let footer = footer.unwrap_or_default();
        let selected = self.thread_model().filter(|name| {
            defaults
                .allowed_thread_models
                .iter()
                .any(|choice| choice == name)
        });
        let active_model = selected.is_some();
        let effective = Effective {
            repeating_wakes: self.repeating_wakes(SystemTime::now()),
            thread_model: selected
                .map(str::to_owned)
                .or_else(|| defaults.thread_model.clone()),
            footer_preview: footer.preview(),
            footer,
            progress_detail: progress.unwrap_or(defaults.progress_detail),
            prompt_instructions_source: match prompt {
                Some("") => PromptSource::Removed,
                Some(_) => PromptSource::Override,
                None if defaults.has_authored_prompt => PromptSource::Authored,
                None => PromptSource::Unset,
            },
        };
        let overrides = self
            .0
            .into_iter()
            .map(|(name, value)| {
                let status = match name.as_str() {
                    REPEATING_WAKES => match effective.repeating_wakes {
                        RepeatPolicy::Ask => OverrideStatus::Dormant,
                        RepeatPolicy::Yes | RepeatPolicy::Never | RepeatPolicy::NotUntil(_) => {
                            OverrideStatus::Active
                        }
                    },
                    THREAD_MODEL if active_model => OverrideStatus::Active,
                    THREAD_MODEL if value.is_string() => OverrideStatus::Dormant,
                    THREAD_MODEL => OverrideStatus::InvalidValue,
                    FOOTER if valid_footer => OverrideStatus::Active,
                    FOOTER => OverrideStatus::InvalidValue,
                    PROGRESS_DETAIL if progress.is_some() => OverrideStatus::Active,
                    PROGRESS_DETAIL => OverrideStatus::InvalidValue,
                    PROMPT_INSTRUCTIONS => prompt_status,
                    _ => OverrideStatus::UnknownProperty,
                };
                let value = (name != PROMPT_INSTRUCTIONS).then_some(value);
                (name, StoredOverride { value, status })
            })
            .collect();
        let mut schema = crate::control::inline_schema::<Values>();
        schema.remove("$schema");
        View {
            schema,
            defaults,
            effective,
            overrides,
        }
    }
}

#[derive(Debug, Default, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Reply {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(description = "What a saved progressDetail does not change in this chat.")]
    pub(crate) note: Option<String>,
    #[serde(flatten)]
    pub(crate) saved: Option<View>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(description = "In a channel or group direct message, its one choice for everyone.")]
    pub(crate) progress_detail: Option<RoomProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(
        description = "The line template for this conversation, kept until the gateway restarts."
    )]
    pub(crate) footer_template: Option<TemplateView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(
        with = "Option<BTreeMap<String, String>>",
        description = "What a reaction on the agent's answers does in this conversation, by reaction. A change's reply leaves it out."
    )]
    pub(crate) reactions_on_my_answers_here: Option<ReactionsView>,
}

#[derive(Debug, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RoomProgress {
    value: ProgressDetail,
    default: ProgressDetail,
    applies_to: &'static str,
    choices: [ProgressDetail; 3],
    description: &'static str,
}

impl RoomProgress {
    pub(crate) fn new(
        saved: Option<ProgressDetail>,
        default: ProgressDetail,
        applies_to: &'static str,
    ) -> Self {
        Self {
            value: saved.unwrap_or(default),
            default,
            applies_to,
            choices: [
                ProgressDetail::Off,
                ProgressDetail::Plain,
                ProgressDetail::Detailed,
            ],
            description: PROGRESS_DETAIL_DESCRIPTION,
        }
    }
}

#[derive(Debug, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct View {
    #[schemars(with = "serde_json::Value")]
    schema: schemars::Schema,
    defaults: Defaults,
    effective: Effective,
    overrides: std::collections::BTreeMap<String, StoredOverride>,
}

#[derive(Debug, JsonSchema, Serialize)]
struct StoredOverride {
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<Value>,
    status: OverrideStatus,
}

#[derive(Clone, Copy, Debug, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
enum OverrideStatus {
    Active,
    Dormant,
    InvalidValue,
    UnknownProperty,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_saved_progress_detail_says_when_the_chat_draws_no_card() {
        use crate::config::{LivenessMode, LivenessSettings, ProgressSurface};
        let nothing = "This chat shows no progress card, so nothing changes here.";
        let line = "This chat shows no progress card, so commands don't show here. When it shows a progress line, detailed adds turn and call counts to it.";
        let (off, native) = (LivenessMode::Off, LivenessMode::Native);
        for (mode, progress, detailed, plain) in [
            (off, ProgressSurface::Card, Some(nothing), Some(nothing)),
            (native, ProgressSurface::Card, None, None),
            (native, ProgressSurface::Auto, Some(line), None),
            (native, ProgressSurface::Message, Some(line), None),
            (native, ProgressSurface::Off, Some(line), None),
        ] {
            let shown = ProgressShown::of(&LivenessSettings {
                mode,
                progress,
                ..Default::default()
            });
            for (change, expected) in [
                (json!({"set": {"progressDetail": "detailed"}}), detailed),
                (json!({"set": {"progressDetail": "off"}}), plain),
                (json!({"reset": ["progressDetail"]}), plain),
                (json!({"set": {"footer": ["steps"]}}), None),
            ] {
                let mut patch: Patch = serde_json::from_value(change).unwrap();
                let saved = expected.map(|line| format!("Saved. {line}"));
                assert_eq!(patch.note(shown), saved);
                patch.preview = true;
                assert_eq!(patch.note(shown).as_deref(), expected);
            }
        }
    }

    #[test]
    fn typed_patch_refuses_bad_inputs_and_reset_inherits_the_authored_default() {
        for bad in [
            json!({"set": {"threadModel": null}}),
            json!({"set": {"threadModel": 1}}),
            json!({"set": ["off"]}),
            json!({"set": {"footer": null}}),
            json!({"set": {"footer": []}}),
            json!({"set": {"footer": ["model", "model"]}}),
            json!({"set": {"footer": ["steps", "bogus"]}}),
            json!({"set": {"footer": ["model\nsteps"]}}),
            json!({"set": {"footer": [{"model": null}]}}),
            json!({"set": {"footer": [["model"], ["steps"]]}}),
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

        let defaults = Defaults {
            progress_detail: ProgressDetail::Plain,
            has_authored_prompt: false,
            private_prompt_overrides: false,
            ..Defaults::default()
        };
        let mut overrides = Overrides::default();
        let set: Patch =
            serde_json::from_value(json!({"set": {"progressDetail": "detailed"}})).unwrap();
        overrides.apply(set.validate().unwrap());
        let contradictory: Patch = serde_json::from_value(
            json!({"set": {"progressDetail": "off", "footer":["steps"]}, "reset": ["progressDetail","footer"]}),
        )
        .unwrap();
        assert!(matches!(
            contradictory.validate(),
            Err(PatchError::SetAndReset(names)) if names == [PROGRESS_DETAIL, FOOTER]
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
    fn the_table_schema_describes_the_same_private_prompt_limit_as_the_decoder() {
        let authored = Defaults {
            progress_detail: ProgressDetail::Plain,
            has_authored_prompt: true,
            private_prompt_overrides: true,
            ..Defaults::default()
        };
        let view = json!(Overrides::default().view(authored));
        let schema = &view["schema"]["properties"]["promptInstructions"];
        assert_eq!(schema["type"], "string");
        assert_eq!(schema["maxLength"], MAX_PROMPT_CHARS);
        let description = schema["description"].as_str().unwrap();
        for limit in [
            MAX_PROMPT_CHARS,
            dekopon_broker_protocol::gateway_control::MAX_SETTINGS_BODY_BYTES,
        ] {
            assert!(description.contains(&limit.to_string()), "{description}");
        }
        assert_eq!(view["defaults"]["hasAuthoredPrompt"], true);
        assert_eq!(view["effective"]["promptInstructionsSource"], "authored");
        assert!(view["defaults"].get("promptInstructions").is_none());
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
            Err(PatchError::SetAndReset(names)) if names == [PROMPT_INSTRUCTIONS]
        ));
    }

    #[test]
    fn prompt_state_reports_its_source_and_never_includes_the_stored_text() {
        let defaults = Defaults {
            progress_detail: ProgressDetail::Plain,
            has_authored_prompt: true,
            private_prompt_overrides: true,
            ..Defaults::default()
        };
        for (raw, source, status) in [
            (json!("personal text"), "override", "active"),
            (json!(""), "removed", "active"),
            (json!(false), "authored", "invalidValue"),
            (
                json!("a".repeat(MAX_PROMPT_CHARS + 1)),
                "authored",
                "invalidValue",
            ),
        ] {
            let stored = Map::from_iter([(PROMPT_INSTRUCTIONS.to_owned(), raw)]);
            let view = json!(Overrides::from_value(stored).view(defaults.clone()));
            assert_eq!(view["defaults"]["privatePromptOverrides"], true);
            assert_eq!(view["effective"]["promptInstructionsSource"], source);
            assert_eq!(view["overrides"]["promptInstructions"]["status"], status);
            assert!(
                view["overrides"]["promptInstructions"]
                    .get("value")
                    .is_none()
            );
            assert!(view["effective"].get("promptInstructions").is_none());
        }
    }

    #[test]
    fn a_disabled_switch_reports_a_saved_prompt_dormant_behind_the_authored_source() {
        for (authored, source) in [(true, "authored"), (false, "unset")] {
            let defaults = Defaults {
                progress_detail: ProgressDetail::Plain,
                has_authored_prompt: authored,
                private_prompt_overrides: false,
                ..Defaults::default()
            };
            for (raw, status) in [
                (json!("personal text"), "dormant"),
                (json!(""), "dormant"),
                (json!(false), "invalidValue"),
            ] {
                let stored = Map::from_iter([(PROMPT_INSTRUCTIONS.to_owned(), raw)]);
                let overrides = Overrides::from_value(stored);
                assert_eq!(overrides.applied_prompt(false), None);
                let view = json!(overrides.view(defaults.clone()));
                assert_eq!(view["defaults"]["privatePromptOverrides"], false);
                assert_eq!(view["effective"]["promptInstructionsSource"], source);
                assert_eq!(view["overrides"]["promptInstructions"]["status"], status);
                assert!(
                    view["overrides"]["promptInstructions"]
                        .get("value")
                        .is_none()
                );
            }
        }
    }

    #[test]
    fn a_stored_value_outside_the_current_schema_remains_visible_and_inactive() {
        let stored = json!({"progressDetail": {"detailed": null}, "other": true});
        let overrides = Overrides::from_value(stored.as_object().unwrap().clone());
        let defaults = Defaults {
            progress_detail: ProgressDetail::Off,
            has_authored_prompt: false,
            private_prompt_overrides: false,
            ..Defaults::default()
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
