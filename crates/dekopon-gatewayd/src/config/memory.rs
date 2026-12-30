use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    path::PathBuf,
    time::Duration,
};

use dekopon_core::AgentId;
use serde::Deserialize;
use thiserror::Error;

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
    #[serde(default)]
    pub hot_turns: Option<NonZeroUsize>,
    #[serde(default)]
    pub summaries: Option<SummariesConfig>,
    #[serde(default)]
    pub capture: Option<CaptureConfig>,
    #[serde(default)]
    pub selection: Option<SelectionConfig>,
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
    pub parts: Vec<NonZeroU32>,
    #[serde(default = "default_max_input_bytes")]
    pub max_input_bytes: NonZeroU32,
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

fn default_parts() -> Vec<NonZeroU32> {
    [200, 1024, 4096]
        .into_iter()
        .filter_map(NonZeroU32::new)
        .collect()
}
fn default_max_input_bytes() -> NonZeroU32 {
    NonZeroU32::new(128 * 1024).unwrap_or(NonZeroU32::MIN)
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CaptureConfig {
    pub max_item_bytes: NonZeroU32,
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

#[derive(Clone, Debug, Default)]
pub struct KnobOverrides {
    pub hot_turns: Option<NonZeroUsize>,
    pub summaries: Option<SummariesConfig>,
    pub capture: Option<CaptureConfig>,
    pub selection: Option<SelectionConfig>,
    pub forgetting: dekopon_agent::memory_tools::Forgetting,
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
    pub(crate) fn validate_model(
        &self,
        model: Option<&super::ModelConfig>,
        metering: &crate::metering::ResolvedMetering,
        queue: NonZeroUsize,
    ) -> Vec<PolicyProblem> {
        let mut problems = Vec::new();
        if let Some(model) = model
            && metering.models.contains_key(model.name())
        {
            problems.push(PolicyProblem::LimitedSummaryModel {
                model: model.name().to_owned(),
            });
        }
        let enabled = match (self.attachments.images, self.attachments.documents) {
            (Toggle::Off, Toggle::Off) => false,
            (Toggle::Summarize, Toggle::Off | Toggle::Summarize)
            | (Toggle::Off, Toggle::Summarize) => true,
        };
        if enabled && queue.get() < ATTACHMENT_QUEUE_DIVISOR {
            problems.push(PolicyProblem::AttachmentSummariesNeedQueue { queue: queue.get() });
        }
        match self.attachments.images {
            Toggle::Off => {}
            Toggle::Summarize => {
                if let Some(model) = model
                    && !model.accepts_images()
                {
                    problems.push(PolicyProblem::ImageSummariesNeedImageModel {
                        model: model.name().to_owned(),
                    });
                }
            }
        }
        problems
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
    pub hot_turns: NonZeroUsize,
    pub summaries: Option<ResolvedSummaries>,
    pub capture_max_item_bytes: NonZeroU32,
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
    #[error("hotTurns {hot_turns} exceeds maxTurns {max_turns}")]
    HotTurns { hot_turns: usize, max_turns: usize },
    #[error("summaries.parts must hold 1 to 255 entries")]
    Parts,
    #[error(
        "{model:?} has a token limit. Summaries run outside budgets. Set summaries.model to a model without a limit in metering.models"
    )]
    LimitedSummaryModel { model: String },
    #[error("summaries.model names an unknown model")]
    UnknownModel,
    #[error("image attachment summaries need an image-capable summaries model: {model}")]
    ImageSummariesNeedImageModel { model: String },
    #[error("attachment summaries need a summary queue of at least two, got {queue}")]
    AttachmentSummariesNeedQueue { queue: usize },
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

pub struct KnobInputs<'a> {
    pub journal_projection: JournalProjection,
    pub route: &'a KnobOverrides,
    pub agent: Option<&'a AgentMemory>,
    pub max_turns: usize,
    pub models: &'a BTreeSet<String>,
}

pub fn resolve_knobs(inputs: &KnobInputs<'_>) -> Result<MemoryKnobs, PolicyProblem> {
    let agent = inputs.agent;
    let hot_turns = match inputs
        .route
        .hot_turns
        .or_else(|| agent.and_then(|agent| agent.hot_turns))
    {
        Some(hot_turns) if hot_turns.get() > inputs.max_turns => {
            return Err(PolicyProblem::HotTurns {
                hot_turns: hot_turns.get(),
                max_turns: inputs.max_turns,
            });
        }
        Some(hot_turns) => hot_turns,
        None => {
            NonZeroUsize::new(DEFAULT_HOT_TURNS.min(inputs.max_turns)).unwrap_or(NonZeroUsize::MIN)
        }
    };
    let summaries = inputs
        .route
        .summaries
        .clone()
        .or_else(|| agent.and_then(|agent| agent.summaries.clone()))
        .unwrap_or(SummariesConfig::Off(Off::Off));
    let summaries = match summaries {
        SummariesConfig::Off(Off::Off) => None,
        SummariesConfig::On(parts) => {
            if parts.parts.is_empty() || parts.parts.len() > usize::from(u8::MAX) {
                return Err(PolicyProblem::Parts);
            }
            let model = match parts.model {
                None => SummaryModel::Route,
                Some(name) if !inputs.models.contains(&name) => {
                    return Err(PolicyProblem::UnknownModel);
                }
                Some(name) => SummaryModel::Named(name),
            };
            Some(ResolvedSummaries {
                model,
                parts: parts.parts,
                max_input_bytes: parts.max_input_bytes,
                attachments: parts.attachments,
            })
        }
    };
    let capture_max_item_bytes = inputs
        .route
        .capture
        .or_else(|| agent.and_then(|agent| agent.capture))
        .map_or(
            NonZeroU32::new(DEFAULT_CAPTURE_MAX_ITEM_BYTES).unwrap_or(NonZeroU32::MIN),
            |capture| capture.max_item_bytes,
        );
    let selection = match inputs
        .route
        .selection
        .clone()
        .or_else(|| agent.and_then(|agent| agent.selection.clone()))
    {
        None | Some(SelectionConfig::Ladder(Ladder::Ladder)) => Selection::Ladder,
        Some(SelectionConfig::Decider(DeciderSelection { decider })) => {
            for (field, value) in [
                ("capability", &decider.capability),
                ("backend", &decider.backend),
                ("model", &decider.model),
            ] {
                if value.trim().is_empty() || value.trim() != value {
                    return Err(PolicyProblem::Decider(field));
                }
            }
            Selection::Decider(decider)
        }
    };
    Ok(MemoryKnobs {
        journal_projection: inputs.journal_projection,
        hot_turns,
        summaries,
        capture_max_item_bytes,
        selection,
        forgetting: inputs.route.forgetting,
    })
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
        for (agent, route, expected) in [
            (Some(enabled.clone()), None, AttachmentTargets::On),
            (
                Some(enabled.clone()),
                Some(SummariesConfig::Off(Off::Off)),
                AttachmentTargets::Off,
            ),
            (
                Some(enabled.clone()),
                Some(SummariesConfig::On(SummaryParts::default())),
                AttachmentTargets::Off,
            ),
            (None, Some(enabled), AttachmentTargets::On),
            (
                None,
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
            let agent = AgentMemory {
                summaries: agent,
                ..AgentMemory::default()
            };
            let route = KnobOverrides {
                summaries: route,
                ..KnobOverrides::default()
            };
            let resolved = resolve_knobs(&KnobInputs {
                journal_projection: JournalProjection::Ladder,
                route: &route,
                agent: Some(&agent),
                max_turns: 4,
                models: &BTreeSet::new(),
            })
            .unwrap();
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
