use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    path::PathBuf,
    time::Duration,
};

use dekopon_core::AgentId;
use serde::Deserialize;
use thiserror::Error;

use super::{FolderWarning, MemoryConfig};

pub(crate) const ATTACHMENT_QUEUE_DIVISOR: usize = 2;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MemorySettings {
    #[serde(default)]
    pub path: Option<PathBuf>,
    #[serde(default)]
    pub journal_projection: JournalProjection,
    #[serde(default)]
    pub retention: Retention,
    #[serde(default)]
    pub summaries: SummaryEngine,
    #[serde(default)]
    pub agents: BTreeMap<AgentId, AgentMemory>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum JournalProjection {
    #[default]
    Ladder,
    NativeOnly,
}

impl JournalProjection {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Ladder => "ladder",
            Self::NativeOnly => "nativeOnly",
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Retention {
    #[serde(default = "default_age")]
    pub spool_sweep_after_ms: NonZeroU64,
    #[serde(default = "default_age")]
    pub max_age_ms: NonZeroU64,
    #[serde(default = "default_agent_bytes")]
    pub max_bytes_per_agent: NonZeroU64,
}

impl Default for Retention {
    fn default() -> Self {
        Self {
            spool_sweep_after_ms: default_age(),
            max_age_ms: default_age(),
            max_bytes_per_agent: default_agent_bytes(),
        }
    }
}

fn default_age() -> NonZeroU64 {
    NonZeroU64::new(7 * 24 * 60 * 60 * 1000).unwrap_or(NonZeroU64::MIN)
}
fn default_agent_bytes() -> NonZeroU64 {
    NonZeroU64::new(64 * 1024 * 1024).unwrap_or(NonZeroU64::MIN)
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SummaryEngine {
    #[serde(default = "default_concurrency")]
    pub concurrency: NonZeroUsize,
    #[serde(default = "default_queue")]
    pub queue: NonZeroUsize,
}

impl Default for SummaryEngine {
    fn default() -> Self {
        Self {
            concurrency: default_concurrency(),
            queue: default_queue(),
        }
    }
}

fn default_concurrency() -> NonZeroUsize {
    NonZeroUsize::MIN
}
fn default_queue() -> NonZeroUsize {
    NonZeroUsize::new(64).unwrap_or(NonZeroUsize::MIN)
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentMemory {
    #[serde(default)]
    pub retention: Option<AgentRetention>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AgentRetention {
    pub max_age_ms: Option<NonZeroU64>,
    pub max_bytes: Option<NonZeroU64>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(untagged)]
pub enum SummariesConfig {
    Off(Off),
    On(SummaryParts),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
pub enum Off {
    #[serde(rename = "off")]
    Off,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SummaryParts {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default = "default_parts")]
    pub parts: Vec<u32>,
    #[serde(default = "default_max_input_bytes")]
    pub max_input_bytes: u32,
    #[serde(default)]
    pub attachments: AttachmentSummaries,
}

impl Default for SummaryParts {
    fn default() -> Self {
        Self {
            model: None,
            parts: default_parts(),
            max_input_bytes: default_max_input_bytes(),
            attachments: AttachmentSummaries::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AttachmentSummaries {
    #[serde(default)]
    pub images: Toggle,
    #[serde(default)]
    pub documents: Toggle,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Toggle {
    #[default]
    Off,
    Summarize,
}

impl AttachmentSummaries {
    pub(crate) fn memory_targets(self) -> dekopon_agent::memory_tools::AttachmentTargets {
        use dekopon_agent::memory_tools::AttachmentTargets;
        match (self.images, self.documents) {
            (Toggle::Off, Toggle::Off) => AttachmentTargets::Off,
            (Toggle::Summarize, Toggle::Off | Toggle::Summarize)
            | (Toggle::Off, Toggle::Summarize) => AttachmentTargets::On,
        }
    }

    pub(crate) fn summarizes(self, kind: dekopon_core::asset::AssetKind) -> bool {
        use dekopon_core::asset::AssetKind;
        match match kind {
            AssetKind::Image => self.images,
            AssetKind::TextDocument | AssetKind::BinaryDocument => self.documents,
            AssetKind::Audio | AssetKind::Video | AssetKind::Other => Toggle::Off,
        } {
            Toggle::Off => false,
            Toggle::Summarize => true,
        }
    }
}

fn default_parts() -> Vec<u32> {
    vec![200, 1024, 4096]
}

const fn default_max_input_bytes() -> u32 {
    128 * 1024
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CaptureConfig {
    pub max_item_bytes: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(untagged)]
pub enum SelectionConfig {
    Ladder(Ladder),
    Decider(DeciderSelection),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
pub enum Ladder {
    #[serde(rename = "ladder")]
    Ladder,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DeciderSelection {
    pub decider: Decider,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Decider {
    pub capability: String,
    pub backend: String,
    pub model: String,
    pub require_probabilities: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SummaryModel {
    Route,
    Named(String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedSummaries {
    pub model: SummaryModel,
    pub parts: Vec<NonZeroU32>,
    pub max_input_bytes: NonZeroU32,
    pub attachments: AttachmentSummaries,
}

impl ResolvedSummaries {
    pub(crate) fn doubts(
        &self,
        folder: &dekopon_broker_protocol::FolderPath,
        model: Option<&super::ModelConfig>,
        metering: &crate::metering::ResolvedMetering,
        queue: NonZeroUsize,
    ) -> Vec<FolderWarning> {
        let mut doubts = Vec::new();
        if let Some(model) = model
            && metering.models.contains_key(model.name())
        {
            doubts.push(FolderWarning::UncountedSummaries {
                folder: folder.clone(),
                model: model.name().to_owned(),
            });
        }
        if *folder == dekopon_broker_protocol::FolderPath::Root {
            return doubts;
        }
        let enabled = match (self.attachments.images, self.attachments.documents) {
            (Toggle::Off, Toggle::Off) => false,
            (Toggle::Summarize, Toggle::Off | Toggle::Summarize)
            | (Toggle::Off, Toggle::Summarize) => true,
        };
        if enabled && queue.get() < ATTACHMENT_QUEUE_DIVISOR {
            doubts.push(FolderWarning::Unused {
                folder: folder.clone(),
                key: "memory.summaries.attachments",
                because: "sessions.memory.summaries.queue leaves no room for attachments",
            });
        }
        match self.attachments.images {
            Toggle::Off => {}
            Toggle::Summarize => {
                if let Some(model) = model
                    && !model.accepts_images()
                {
                    doubts.push(FolderWarning::Unused {
                        folder: folder.clone(),
                        key: "memory.summaries.attachments.images",
                        because: "the summary model cannot see images",
                    });
                }
            }
        }
        doubts
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Selection {
    Ladder,
    Decider(Decider),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryKnobs {
    pub journal_projection: JournalProjection,
    pub hot_turns: usize,
    pub summaries: Option<ResolvedSummaries>,
    pub capture_max_item_bytes: u32,
    pub selection: Selection,
    pub forgetting: dekopon_agent::memory_tools::Forgetting,
}

pub const DEFAULT_HOT_TURNS: usize = 10;
pub const DEFAULT_CAPTURE_MAX_ITEM_BYTES: u32 = 256 * 1024;
pub const STORED_MEMORY_MAX_BYTES: usize = 512 * 1024;

#[derive(Clone, Debug)]
pub struct ResolvedSettings {
    pub retention: Retention,
    pub summaries: SummaryEngine,
    pub agents: BTreeMap<AgentId, ResolvedAgent>,
}

#[derive(Clone, Debug)]
pub struct ResolvedAgent {
    pub max_age: Duration,
    pub max_bytes: NonZeroU64,
}

#[derive(Clone, Debug, Error)]
pub enum PolicyProblem {
    #[error("unknown memory agent {0}")]
    UnknownAgent(AgentId),
    #[error("agent {0} memory retention exceeds global ceiling")]
    Retention(AgentId),
    #[error("memory field {0} exceeds the supported bound")]
    Bound(&'static str),
    #[error("summaries.parts must hold 1 to 255 entries")]
    Parts,
    #[error("summaries.model names an unknown model, {0:?}")]
    UnknownModel(String),
    #[error("selection.decider has an empty {0}")]
    Decider(&'static str),
}

pub fn resolve_settings(
    settings: &MemorySettings,
    agent_ids: &BTreeSet<AgentId>,
) -> Result<ResolvedSettings, PolicyProblem> {
    let max_age = settings.retention.max_age_ms.get();
    let max_bytes = settings.retention.max_bytes_per_agent.get();
    if max_age > i64::MAX as u64 {
        return Err(PolicyProblem::Bound("retention.maxAgeMs"));
    }
    if max_bytes > usize::MAX as u64 {
        return Err(PolicyProblem::Bound("retention.maxBytesPerAgent"));
    }
    if settings.summaries.queue.get() > dekopon_concurrency::Semaphore::MAX_PERMITS {
        return Err(PolicyProblem::Bound("summaries.queue"));
    }
    let mut agents = BTreeMap::new();
    for (id, entry) in &settings.agents {
        if !agent_ids.contains(id) {
            return Err(PolicyProblem::UnknownAgent(id.clone()));
        }
        let age = entry
            .retention
            .as_ref()
            .and_then(|r| r.max_age_ms)
            .map_or(max_age, NonZeroU64::get);
        let bytes = entry
            .retention
            .as_ref()
            .and_then(|r| r.max_bytes)
            .unwrap_or(settings.retention.max_bytes_per_agent);
        if age > max_age || bytes.get() > max_bytes {
            return Err(PolicyProblem::Retention(id.clone()));
        }
        agents.insert(
            id.clone(),
            ResolvedAgent {
                max_age: Duration::from_millis(age),
                max_bytes: bytes,
            },
        );
    }
    Ok(ResolvedSettings {
        retention: settings.retention.clone(),
        summaries: settings.summaries,
        agents,
    })
}

impl MemoryConfig {
    pub(super) fn doubts(
        &self,
        folder: &dekopon_broker_protocol::FolderPath,
        one_shot: bool,
        group_only: bool,
    ) -> Vec<FolderWarning> {
        let mut doubts = Vec::new();
        let specific = *folder != dekopon_broker_protocol::FolderPath::Root;
        let unused = |key| FolderWarning::Unused {
            folder: folder.clone(),
            key,
            because: "one-shot turns keep no history",
        };
        for (key, bound) in [
            ("memory.idleTimeoutMs", self.idle_timeout_ms),
            ("memory.maxTurns", self.max_turns.map(|n| n as u64)),
            ("memory.maxBytes", self.max_bytes.map(|n| n as u64)),
            ("memory.forgetAfterMs", self.forget_after_ms),
            ("memory.hotTurns", self.hot_turns.map(|n| n as u64)),
            (
                "memory.capture.maxItemBytes",
                self.capture.map(|c| u64::from(c.max_item_bytes)),
            ),
        ] {
            match bound {
                Some(0) => doubts.push(FolderWarning::Zero {
                    folder: folder.clone(),
                    key,
                }),
                Some(_) if specific && one_shot => doubts.push(unused(key)),
                Some(_) | None => {}
            }
        }
        if specific && one_shot {
            for (key, present) in [
                ("memory.summaries", self.summaries.is_some()),
                ("memory.selection", self.selection.is_some()),
                ("memory.forgetting", self.forgetting.is_some()),
            ] {
                if present {
                    doubts.push(unused(key));
                }
            }
        }
        if specific && let Some(level) = self.level {
            match level {
                super::MemoryLevel::Channel if one_shot || !group_only => {
                    doubts.push(FolderWarning::ChannelMemory {
                        folder: folder.clone(),
                        one_shot,
                    });
                }
                super::MemoryLevel::Thread if one_shot => {
                    doubts.push(FolderWarning::OneShotLevel {
                        folder: folder.clone(),
                    });
                }
                super::MemoryLevel::Thread | super::MemoryLevel::Channel => {}
            }
        }
        if let Some(SummariesConfig::On(parts)) = &self.summaries {
            if parts.max_input_bytes == 0 {
                doubts.push(FolderWarning::Zero {
                    folder: folder.clone(),
                    key: "memory.summaries.maxInputBytes",
                });
            }
            if parts.parts.contains(&0) {
                doubts.push(FolderWarning::Zero {
                    folder: folder.clone(),
                    key: "memory.summaries.parts",
                });
            }
        }
        doubts
    }
}

pub(super) fn resolve_knobs(
    memory: &mut MemoryConfig,
    journal_projection: JournalProjection,
    max_turns: usize,
    models: &BTreeSet<String>,
    mut report: impl FnMut(PolicyProblem),
) -> MemoryKnobs {
    let summaries = match memory.summaries.take() {
        None | Some(SummariesConfig::Off(Off::Off)) => None,
        Some(SummariesConfig::On(parts)) => {
            if parts.parts.is_empty() || parts.parts.len() > usize::from(u8::MAX) {
                report(PolicyProblem::Parts);
            }
            let model = match parts.model {
                None => SummaryModel::Route,
                Some(name) => {
                    if !models.contains(&name) {
                        report(PolicyProblem::UnknownModel(name.clone()));
                    }
                    SummaryModel::Named(name)
                }
            };
            let parts_kept: Vec<_> = parts
                .parts
                .into_iter()
                .filter_map(NonZeroU32::new)
                .collect();
            NonZeroU32::new(parts.max_input_bytes)
                .filter(|_| !parts_kept.is_empty())
                .map(|max_input_bytes| ResolvedSummaries {
                    model,
                    parts: parts_kept,
                    max_input_bytes,
                    attachments: parts.attachments,
                })
        }
    };
    let selection = match memory.selection.take() {
        None | Some(SelectionConfig::Ladder(Ladder::Ladder)) => Selection::Ladder,
        Some(SelectionConfig::Decider(DeciderSelection { decider })) => {
            for (field, value) in [
                ("capability", &decider.capability),
                ("backend", &decider.backend),
                ("model", &decider.model),
            ] {
                if value.trim().is_empty() {
                    report(PolicyProblem::Decider(field));
                }
            }
            Selection::Decider(decider)
        }
    };
    MemoryKnobs {
        journal_projection,
        hot_turns: memory.hot_turns.unwrap_or(DEFAULT_HOT_TURNS).min(max_turns),
        summaries,
        capture_max_item_bytes: memory
            .capture
            .map_or(DEFAULT_CAPTURE_MAX_ITEM_BYTES, |capture| {
                capture.max_item_bytes
            }),
        selection,
        forgetting: memory.forgetting.unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_agent::memory_tools::AttachmentTargets;

    #[test]
    fn spool_sweeps_default_to_seven_days_and_reject_zero() {
        let defaults: MemorySettings = serde_yaml::from_str("{}").unwrap();
        assert_eq!(defaults.retention.spool_sweep_after_ms.get(), 604_800_000);
        let settings: MemorySettings =
            serde_yaml::from_str("retention: {spoolSweepAfterMs: 1}").unwrap();
        assert_eq!(settings.retention.spool_sweep_after_ms.get(), 1);
        let error = serde_yaml::from_str::<MemorySettings>("retention: {spoolSweepAfterMs: 0}")
            .unwrap_err();
        assert!(error.location().is_some());
        assert!(error.to_string().contains("spoolSweepAfterMs"));
    }

    #[test]
    fn attachment_targets_follow_the_resolved_route_override() {
        let enabled = SummariesConfig::On(SummaryParts {
            attachments: AttachmentSummaries {
                images: Toggle::Summarize,
                documents: Toggle::Off,
            },
            ..SummaryParts::default()
        });
        for (summaries, expected) in [
            (None, AttachmentTargets::Off),
            (Some(SummariesConfig::Off(Off::Off)), AttachmentTargets::Off),
            (
                Some(SummariesConfig::On(SummaryParts::default())),
                AttachmentTargets::Off,
            ),
            (Some(enabled), AttachmentTargets::On),
            (
                Some(SummariesConfig::On(SummaryParts {
                    attachments: AttachmentSummaries {
                        images: Toggle::Off,
                        documents: Toggle::Summarize,
                    },
                    ..SummaryParts::default()
                })),
                AttachmentTargets::On,
            ),
        ] {
            let resolved = resolve_knobs(
                &mut MemoryConfig {
                    summaries,
                    ..MemoryConfig::default()
                },
                JournalProjection::Ladder,
                4,
                &BTreeSet::new(),
                |problem| panic!("{problem}"),
            );
            assert_eq!(
                resolved
                    .summaries
                    .map_or(AttachmentTargets::Off, |summaries| summaries
                        .attachments
                        .memory_targets()),
                expected
            );
        }
    }
}
