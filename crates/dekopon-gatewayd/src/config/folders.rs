use std::collections::{BTreeMap, BTreeSet};

use dekopon_broker_protocol::{ChatIdProblem, ChatTransportKind, ConversationKind, FolderPath};
use dekopon_core::AgentId;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::{
    ConfigError, FailoverStepConfig, FailoverStickyConfig, GithubEvent, LivenessConfig,
    MemoryConfig, MessageTriggerConfig, ReactionConfig, RouteLimits, SourceSnapshot, Steering,
    github_events_present, null_as_default,
};
use crate::progress::ProgressDetail;

pub(super) type Folders = BTreeMap<FolderPath, FolderSettings>;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct FolderSettings {
    pub(crate) id: Option<String>,
    pub agent: Option<AgentId>,
    pub model: Option<String>,
    pub(crate) models: Vec<String>,
    pub(crate) menu: Option<Vec<String>>,
    pub(crate) failover: Option<Vec<FailoverStepConfig>>,
    pub(crate) failover_sticky: Option<FailoverStickyConfig>,
    pub(crate) steering: Option<Steering>,
    pub(crate) progress_detail: Option<ProgressDetail>,
    pub(crate) wake_on_thumbs_up: Option<bool>,
    pub(crate) trigger: Option<MessageTriggerConfig>,
    #[serde(deserialize_with = "github_events_present")]
    pub github_events: Option<Vec<GithubEvent>>,
    pub limits: RouteLimits,
    pub memory: MemoryConfig,
    #[serde(deserialize_with = "null_as_default")]
    pub indicators: LivenessConfig,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckedSetting {
    pub folder: String,
    pub key: &'static str,
    pub value: serde_yaml::Value,
    pub set_by: String,
}

pub(super) const MAP: &str = "a folder map, e.g. routes: {/slack/acme/dm: {agent: helper}}";

pub(super) fn read<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, FolderSettings>, D::Error> {
    use serde::de::Error as _;
    let value = serde_yaml::Value::deserialize(deserializer)?;
    if !value.is_mapping() {
        return Err(D::Error::custom(format!("expected {MAP}")));
    }
    let entries: BTreeMap<String, serde_yaml::Value> =
        serde_yaml::from_value(value).map_err(D::Error::custom)?;
    let mut folders = BTreeMap::new();
    let mut errors = Vec::new();
    for (name, settings) in entries {
        match serde_yaml::from_value(settings) {
            Ok(settings) => {
                folders.insert(name, settings);
            }
            Err(source) => errors.push(format!("{name}: {source}")),
        }
    }
    if errors.is_empty() {
        Ok(folders)
    } else {
        Err(D::Error::custom(errors.join("\n")))
    }
}

pub(crate) type Origins = BTreeMap<FolderPath, Sources>;

#[derive(Debug)]
pub(crate) struct Sources {
    pub(crate) keys: BTreeMap<&'static str, FolderPath>,
    pub(crate) mounts: BTreeMap<String, FolderPath>,
}

impl FolderSettings {
    fn references(&self) -> impl Iterator<Item = &String> {
        self.model
            .iter()
            .chain(self.failover.iter().flatten().map(|step| &step.model))
            .chain(self.menu.iter().flatten())
    }
}

impl Sources {
    pub(super) fn validate(
        &self,
        folder: &FolderPath,
        own: &FolderSettings,
        listen: Option<&String>,
        registered: &BTreeSet<String>,
        problems: &mut Vec<super::ConfigProblem>,
    ) {
        let summary = match &own.memory.summaries {
            Some(super::memory::SummariesConfig::On(parts)) => parts.model.as_ref(),
            Some(super::memory::SummariesConfig::Off(_)) | None => None,
        };
        for model in own
            .references()
            .chain(listen)
            .chain(summary)
            .collect::<BTreeSet<_>>()
        {
            if registered.contains(model) && !self.mounts.contains_key(model) {
                problems.push(
                    FolderProblem::UnmountedModel {
                        folder: folder.clone(),
                        model: model.clone(),
                    }
                    .into(),
                );
            }
        }
    }
}

pub(crate) fn checked(
    origins: &Origins,
    written: &SourceSnapshot,
) -> Result<Vec<CheckedSetting>, ConfigError> {
    let source = serde_yaml::Value::Mapping(super::merged_mapping(written)?);
    let mut settings = Vec::new();
    for (folder, sources) in origins {
        for (&key, owner) in &sources.keys {
            let set_by = owner.to_string();
            let mut value = key
                .split('.')
                .fold(&source["routes"][&set_by], |value, part| &value[part])
                .clone();
            if let ("menu", serde_yaml::Value::Sequence(names)) = (key, &mut value) {
                names.sort_unstable_by(|a, b| a.as_str().cmp(&b.as_str()));
                names.dedup();
            }
            settings.push(CheckedSetting {
                folder: folder.to_string(),
                key,
                value,
                set_by,
            });
        }
        for (model, owner) in &sources.mounts {
            settings.push(CheckedSetting {
                folder: folder.to_string(),
                key: "models",
                value: serde_yaml::Value::String(model.clone()),
                set_by: owner.to_string(),
            });
        }
    }
    Ok(settings)
}

struct Chain<'a> {
    folders: Vec<(&'a FolderPath, &'a FolderSettings)>,
    set_by: BTreeMap<&'static str, FolderPath>,
}

impl<'a> Chain<'a> {
    fn new(path: &FolderPath, folders: &'a Folders) -> Self {
        Self {
            folders: path
                .upward()
                .filter_map(|p| folders.get_key_value(&p))
                .collect(),
            set_by: BTreeMap::new(),
        }
    }

    fn nearest<T: Clone>(
        &mut self,
        key: &'static str,
        read: fn(&'a FolderSettings) -> Option<&'a T>,
    ) -> Option<T> {
        let (path, value) = self
            .folders
            .iter()
            .find_map(|(path, f)| read(f).map(|value| (*path, value)))?;
        self.set_by.insert(key, path.clone());
        Some(value.clone())
    }
}

pub(crate) fn inherit(
    path: &FolderPath,
    folders: &Folders,
    implicit: &BTreeSet<String>,
    warnings: &mut BTreeSet<FolderWarning>,
) -> (FolderSettings, Sources) {
    let mut up = Chain::new(path, folders);
    let mut mounts: BTreeMap<_, _> = implicit
        .iter()
        .map(|name| (name.clone(), FolderPath::Root))
        .collect();
    for &(folder, own) in up.folders.iter().rev() {
        for model in &own.models {
            match mounts.entry(model.clone()) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(folder.clone());
                }
                std::collections::btree_map::Entry::Occupied(_) if folder == path => {
                    warnings.insert(FolderWarning::RedundantMount {
                        folder: folder.clone(),
                        model: model.clone(),
                    });
                }
                std::collections::btree_map::Entry::Occupied(_) => {}
            }
        }
    }
    let settings = FolderSettings {
        id: folders.get(path).and_then(|own| own.id.clone()),
        agent: up.nearest("agent", |f| f.agent.as_ref()),
        models: mounts.keys().cloned().collect(),
        model: up.nearest("model", |f| f.model.as_ref()),
        menu: up.nearest("menu", |f| f.menu.as_ref()),
        failover: up.nearest("failover", |f| f.failover.as_ref()),
        failover_sticky: up.nearest("failoverSticky", |f| f.failover_sticky.as_ref()),
        steering: up.nearest("steering", |f| f.steering.as_ref()),
        progress_detail: up.nearest("progressDetail", |f| f.progress_detail.as_ref()),
        wake_on_thumbs_up: up.nearest("wakeOnThumbsUp", |f| f.wake_on_thumbs_up.as_ref()),
        trigger: up.nearest("trigger", |f| f.trigger.as_ref()),
        github_events: up.nearest("githubEvents", |f| f.github_events.as_ref()),
        limits: RouteLimits {
            max_steps: up.nearest("limits.maxSteps", |f| f.limits.max_steps.as_ref()),
            max_capability_calls: up.nearest("limits.maxCapabilityCalls", |f| {
                f.limits.max_capability_calls.as_ref()
            }),
            max_duration_ms: up.nearest("limits.maxDurationMs", |f| {
                f.limits.max_duration_ms.as_ref()
            }),
            script_timeout_ms: up.nearest("limits.scriptTimeoutMs", |f| {
                f.limits.script_timeout_ms.as_ref()
            }),
            background_job_max_runtime_ms: up.nearest("limits.backgroundJobMaxRuntimeMs", |f| {
                f.limits.background_job_max_runtime_ms.as_ref()
            }),
            tool_output: up.nearest("limits.toolOutput", |f| f.limits.tool_output.as_ref()),
        },
        memory: MemoryConfig {
            mode: up.nearest("memory.mode", |f| f.memory.mode.as_ref()),
            level: up.nearest("memory.level", |f| f.memory.level.as_ref()),
            idle_timeout_ms: up.nearest("memory.idleTimeoutMs", |f| {
                f.memory.idle_timeout_ms.as_ref()
            }),
            max_turns: up.nearest("memory.maxTurns", |f| f.memory.max_turns.as_ref()),
            max_bytes: up.nearest("memory.maxBytes", |f| f.memory.max_bytes.as_ref()),
            forget_after_ms: up.nearest("memory.forgetAfterMs", |f| {
                f.memory.forget_after_ms.as_ref()
            }),
            hot_turns: up.nearest("memory.hotTurns", |f| f.memory.hot_turns.as_ref()),
            summaries: up.nearest("memory.summaries", |f| f.memory.summaries.as_ref()),
            capture: up.nearest("memory.capture", |f| f.memory.capture.as_ref()),
            selection: up.nearest("memory.selection", |f| f.memory.selection.as_ref()),
            forgetting: up.nearest("memory.forgetting", |f| f.memory.forgetting.as_ref()),
        },
        indicators: LivenessConfig {
            reaction: ReactionConfig {
                working: up.nearest("indicators.reaction.working", |f| {
                    f.indicators.reaction.working.as_ref()
                }),
                seen: up.nearest("indicators.reaction.seen", |f| {
                    f.indicators.reaction.seen.as_ref()
                }),
            },
            progress: up.nearest("indicators.progress", |f| f.indicators.progress.as_ref()),
            stream: up.nearest("indicators.stream", |f| f.indicators.stream.as_ref()),
            strangers: up.nearest("indicators.strangers", |f| f.indicators.strangers.as_ref()),
        },
    };
    if settings.id.is_some() {
        up.set_by.insert("id", path.clone());
    }
    (
        settings,
        Sources {
            keys: up.set_by,
            mounts,
        },
    )
}

pub(super) fn covers_slack(path: &FolderPath, kind: ConversationKind) -> bool {
    matches!(path.service(), None | Some(ChatTransportKind::Slack)) && path.holds(kind)
}

pub(super) fn review(
    path: &FolderPath,
    written: &mut FolderSettings,
    models: &BTreeSet<String>,
    problems: &mut Vec<super::ConfigProblem>,
    warnings: &mut BTreeSet<FolderWarning>,
) -> Option<super::MessageTrigger> {
    let service = path.service();
    let unused = |key, because| FolderWarning::Unused {
        folder: path.clone(),
        key,
        because,
    };
    if let Some(menu) = &mut written.menu {
        if !menu.is_empty() && !covers_slack(path, ConversationKind::DirectMessage) {
            warnings.insert(unused(
                "menu",
                "only threads in one-to-one Slack DMs offer the model picker",
            ));
        }
        menu.sort_unstable();
        menu.dedup_by(|model, previous| {
            if model != previous {
                return false;
            }
            warnings.insert(FolderWarning::DuplicateMenuModel {
                folder: path.clone(),
                model: model.clone(),
            });
            true
        });
    }
    for model in written.references().chain(&written.models) {
        if !models.contains(model) {
            problems.push(
                FolderProblem::UnknownModel {
                    folder: path.clone(),
                    model: model.clone(),
                }
                .into(),
            );
        }
    }
    if written.id.is_some() && !matches!(path, FolderPath::Chat(..)) {
        warnings.insert(unused("id", "only a single chat has an id"));
    }
    if let Some(kind) = service {
        let slack = kind == ChatTransportKind::Slack;
        let github = kind == ChatTransportKind::Github;
        if !github && written.github_events.is_some() {
            warnings.insert(unused("githubEvents", "only GitHub delivers these events"));
        }
        if github && written.memory.mode == Some(super::MemoryMode::Persistent) {
            warnings.insert(unused("memory.mode", "GitHub always runs one-shot turns"));
        }
        if !slack && written.wake_on_thumbs_up == Some(true) {
            warnings.insert(unused("wakeOnThumbsUp", "only Slack wakes on reactions"));
        }
        let indicators = &written.indicators;
        if github || kind == ChatTransportKind::Local {
            if indicators != &LivenessConfig::default() {
                warnings.insert(unused("indicators", "webhooks have no chat indicators"));
            }
        } else {
            if kind == ChatTransportKind::Whatsapp && indicators.stream == Some(true) {
                warnings.insert(unused(
                    "indicators.stream",
                    "WhatsApp messages cannot be edited",
                ));
            }
            if !slack && indicators.progress == Some(super::ProgressSurface::Card) {
                warnings.insert(unused(
                    "indicators.progress",
                    "only Slack can draw the card",
                ));
            }
        }
    }
    let limits = &written.limits;
    for (key, zero) in [
        ("limits.maxSteps", limits.max_steps == Some(0)),
        (
            "limits.maxCapabilityCalls",
            limits.max_capability_calls == Some(0),
        ),
        ("limits.maxDurationMs", limits.max_duration_ms == Some(0)),
        (
            "limits.scriptTimeoutMs",
            limits.script_timeout_ms == Some(0),
        ),
        (
            "limits.backgroundJobMaxRuntimeMs",
            limits.background_job_max_runtime_ms == Some(0),
        ),
    ] {
        if zero {
            warnings.insert(FolderWarning::Zero {
                folder: path.clone(),
                key,
            });
        }
    }
    if let Some(ms) = limits.background_job_max_runtime_ms
        && (i64::try_from(ms).is_err()
            || std::time::Instant::now()
                .checked_add(std::time::Duration::from_millis(ms))
                .is_none())
    {
        problems.push(
            FolderProblem::JobRuntime {
                folder: path.clone(),
                ms,
            }
            .into(),
        );
    }
    let trigger = written.trigger.as_ref()?;
    match regex::RegexBuilder::new(&trigger.pattern)
        .size_limit(256 * 1024)
        .build()
    {
        Ok(pattern) => {
            if !covers_slack(path, ConversationKind::Channel) {
                warnings.insert(unused(
                    "trigger",
                    "only top-level Slack channel posts can trigger a turn",
                ));
            } else if pattern.is_match("") {
                warnings.insert(FolderWarning::LooseTrigger {
                    folder: path.clone(),
                });
            }
            Some(super::MessageTrigger {
                pattern,
                instructions: trigger.instructions.clone(),
            })
        }
        Err(source) => {
            problems.push(
                FolderProblem::Trigger {
                    folder: path.clone(),
                    source,
                }
                .into(),
            );
            None
        }
    }
}

#[derive(Debug, Error)]
pub enum FolderProblem {
    #[error("{path}: {source}")]
    Path {
        path: String,
        source: dekopon_broker_protocol::FolderPathError,
    },
    #[error("{folder}: no {service} transport has that name")]
    UnknownConnection {
        folder: FolderPath,
        service: ChatTransportKind,
    },
    #[error(transparent)]
    ChatId(#[from] ChatIdProblem),
    #[error("{folder} names an unknown model, {model:?}")]
    UnknownModel { folder: FolderPath, model: String },
    #[error("{folder}: model {model:?} is not mounted here. Add it to models here or above")]
    UnmountedModel { folder: FolderPath, model: String },
    #[error("{folder}: trigger.match isn't a pattern: {source}")]
    Trigger {
        folder: FolderPath,
        source: regex::Error,
    },
    #[error(
        "{folder}: limits.backgroundJobMaxRuntimeMs ({ms}) is further off than the clock can count"
    )]
    JobRuntime { folder: FolderPath, ms: u64 },
}

#[derive(Clone, Debug, Eq, Error, Ord, PartialEq, PartialOrd)]
pub enum FolderWarning {
    #[error("{folder}: model {model:?} is already mounted")]
    RedundantMount { folder: FolderPath, model: String },
    #[error("{folder}: menu repeats model {model:?}, which appears only once")]
    DuplicateMenuModel { folder: FolderPath, model: String },
    #[error("{folder} sets {key}, which does nothing there: {because}")]
    Unused {
        folder: FolderPath,
        key: &'static str,
        because: &'static str,
    },
    #[error("{folder} sets {key} to 0, which means none, not unlimited")]
    Zero {
        folder: FolderPath,
        key: &'static str,
    },
    #[error(
        "{folder}: {}memory.level: channel pools chat history only in group DMs. Threads in the same channel keep separate histories but can share a workspace.",
        if *one_shot { "One-shot turns keep no history, but persistent children can inherit this level. " } else { "" }
    )]
    ChannelMemory { folder: FolderPath, one_shot: bool },
    #[error(
        "{folder}: one-shot turns keep no history, but persistent children can inherit memory.level: thread"
    )]
    OneShotLevel { folder: FolderPath },
    #[error("{folder}: trigger.match fits empty text, so most likely every message starts a turn")]
    LooseTrigger { folder: FolderPath },
    #[error("{folder} has no agent, and neither has any folder above it, so it gets no answer")]
    NoAgent { folder: FolderPath },
    #[error("{folder} names agent {agent}, which the catalog disables, so it gets no answer")]
    DisabledAgent { folder: FolderPath, agent: AgentId },
    #[error("{folder}: neither the folder nor agent {agent} names a model, so it gets no answer")]
    NoModel { folder: FolderPath, agent: AgentId },
    #[error("{folder} has no githubEvents, so no delivery reaches its agent")]
    NoEvents { folder: FolderPath },
    #[error("{folder}: summaries on {model} don't count toward that model's token limit")]
    UncountedSummaries { folder: FolderPath, model: String },
    #[error("no folder on a connection has an agent, so nobody gets an answer")]
    NobodyAnswered,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::{catalog_root, document, write_config};
    use serde_json::json;

    #[tokio::test]
    async fn every_inheritable_setting_reaches_the_chat_and_check_names_its_source() {
        let root = catalog_root();
        let mut doc = document(root.path());
        let chat = "/fauxlack/dev/dm/person";
        doc["models"]["backup"] = doc["models"]["local-qwen"].clone();
        doc["routes"] = json!({
            "/":{
                "agent":"reviewer", "model":"local-qwen", "menu":["backup"], "failover":[{"model":"backup"}],
                "failoverSticky":"conversation", "steering":"queue", "progressDetail":"detailed",
                "wakeOnThumbsUp":true, "trigger":{"match":"please"}, "githubEvents":["issues"],
                "limits":{"maxSteps":12,"maxCapabilityCalls":8,"maxDurationMs":21000,
                    "scriptTimeoutMs":2000,"backgroundJobMaxRuntimeMs":6000,"toolOutput":"pi"},
                "memory":{"mode":"persistent","level":"thread","idleTimeoutMs":3000,"maxTurns":5,
                    "maxBytes":64000,"forgetAfterMs":5000,"hotTurns":2,"summaries":"off",
                    "capture":{"maxItemBytes":1024},"selection":"ladder","forgetting":"on"},
                "indicators":{"reaction":{"working":"on","seen":"off"},"stream":true,
                    "progress":"card","strangers":"silent"}
            },
            (chat):{"id":"u1"}
        });
        let folders: Folders = serde_json::from_value(doc["routes"].clone()).unwrap();
        let (settings, owners) = inherit(
            &chat.parse().unwrap(),
            &folders,
            &BTreeSet::new(),
            &mut BTreeSet::new(),
        );
        let FolderSettings {
            id: Some(id),
            agent: Some(_),
            model: Some(_),
            models: _,
            menu: Some(_),
            failover: Some(_),
            failover_sticky: Some(_),
            steering: Some(_),
            progress_detail: Some(_),
            wake_on_thumbs_up: Some(true),
            trigger: Some(_),
            github_events: Some(_),
            limits:
                RouteLimits {
                    max_steps: Some(12),
                    max_capability_calls: Some(8),
                    max_duration_ms: Some(21000),
                    script_timeout_ms: Some(2000),
                    background_job_max_runtime_ms: Some(6000),
                    tool_output: Some(_),
                },
            memory:
                MemoryConfig {
                    mode: Some(_),
                    level: Some(_),
                    idle_timeout_ms: Some(3000),
                    max_turns: Some(5),
                    max_bytes: Some(64000),
                    forget_after_ms: Some(5000),
                    hot_turns: Some(2),
                    summaries: Some(_),
                    capture: Some(_),
                    selection: Some(_),
                    forgetting: Some(_),
                },
            indicators:
                LivenessConfig {
                    reaction:
                        ReactionConfig {
                            working: Some(_),
                            seen: Some(_),
                        },
                    stream: Some(true),
                    progress: Some(_),
                    strangers: Some(_),
                },
        } = settings
        else {
            panic!("missing inherited setting: {settings:?}")
        };
        assert_eq!(id, "u1");
        assert_eq!(owners.keys.len(), 33);
        let path = write_config(root.path(), &doc);
        let report = crate::check(&path, None, None).await;
        assert!(report.problems.is_empty(), "{report:?}");
        let mut rows = report.settings.into_iter().filter(|row| row.folder == chat);
        for key in owners.keys.keys() {
            let row = rows.next().unwrap();
            let source = if *key == "id" { chat } else { "/" };
            assert_eq!(row.key, *key);
            assert_eq!(row.set_by, source);
            let value = key.split('.').fold(&doc["routes"][source], |v, k| &v[k]);
            assert_eq!(serde_json::to_value(row.value).unwrap(), *value);
        }
        assert_eq!(
            rows.map(|row| row.key).collect::<Vec<_>>(),
            ["models", "models"]
        );
    }

    #[test]
    fn overrides_keep_sibling_keys_and_replace_whole_values() {
        let folders: Folders = serde_json::from_value(json!({
            "/":{"limits":{"maxSteps":3,"maxDurationMs":700},"memory":{"maxTurns":5,"maxBytes":900},
                 "indicators":{"reaction":{"seen":"on","working":"off"},"stream":true},
                 "failover":[{"model":"one"},{"model":"two"}],"id":"ignored"},
            "/slack":{"limits":{"maxSteps":4},"memory":{"maxTurns":6}},
            "/slack/chat/dm":{"indicators":{"reaction":{"working":"on"}},"failover":[{"model":"three"}]}
        })).unwrap();
        let (chat, _) = inherit(
            &"/slack/chat/dm".parse().unwrap(),
            &folders,
            &BTreeSet::new(),
            &mut BTreeSet::new(),
        );
        assert_eq!(chat.id, None);
        assert_eq!(chat.limits.max_steps, Some(4));
        assert_eq!(chat.limits.max_duration_ms, Some(700));
        assert_eq!(chat.memory.max_turns, Some(6));
        assert_eq!(chat.memory.max_bytes, Some(900));
        assert_eq!(chat.indicators.stream, Some(true));
        assert_eq!(
            chat.indicators.reaction.seen,
            Some(crate::config::SeenReaction::On)
        );
        assert_eq!(
            chat.indicators.reaction.working,
            Some(crate::config::WorkingReaction::On)
        );
        assert_eq!(
            chat.failover
                .unwrap()
                .into_iter()
                .map(|step| step.model)
                .collect::<Vec<_>>(),
            ["three"]
        );
    }
}
