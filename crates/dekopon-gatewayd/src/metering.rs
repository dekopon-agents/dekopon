use std::{
    collections::{BTreeMap, BTreeSet},
    ops::ControlFlow,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use dekopon_core::AgentId;
use dekopon_model::{
    TurnEvent,
    error::InferenceError,
    inference::{AttemptOutcome, CallBudget, GenerateRequest},
    model::{AssistantTurn, ChatModel, CompletionOptions, ContentPart, ModelMessage, ModelTool},
};
use dekopon_model_token_governor::{
    Budget, Call, Clock, Estimate, InputHint, Ledger, MeterSpec, Metering, ReloadFailed, Sizes,
    Tokens, Unsaved, Via,
};
use serde::Deserialize;
use thiserror::Error;

use crate::{
    config::ModelConfig,
    jobs::ScriptDelivery,
    session::SharedModel,
    store::{DurableStore, StoreError, StoreFailed},
};

const MIN_PERIOD: Duration = Duration::from_secs(60);
const MAX_PERIOD: Duration = Duration::from_secs(366 * 86_400);

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct MeteringConfig {
    #[serde(default)]
    pub budgets: BTreeMap<String, BudgetConfig>,
    #[serde(default)]
    pub models: BTreeMap<String, ModelBudgetConfig>,
    #[serde(
        default,
        rename = "restore",
        deserialize_with = "crate::config::retired_key"
    )]
    retired_restore: Option<serde::de::IgnoredAny>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelBudgetConfig {
    meters: Vec<MeterConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct BudgetConfig {
    #[serde(default)]
    #[serde(rename = "meteredModels")]
    pub models: Option<Vec<String>>,
    #[serde(default, rename = "models", deserialize_with = "refuse_budget_models")]
    _retired_models: (),
    pub meters: Vec<MeterConfig>,
}

fn refuse_budget_models<'de, D: serde::Deserializer<'de>>(_: D) -> Result<(), D::Error> {
    Err(serde::de::Error::custom(
        "metering budget models was renamed to meteredModels",
    ))
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(
    tag = "kind",
    deny_unknown_fields,
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MeterConfig {
    Fixed {
        limit: u64,
        period: HumanDuration,
    },
    Rolling {
        limit: u64,
        period: HumanDuration,
    },
    Session {
        limit: u64,
        length: HumanDuration,
    },
    Credit {
        capacity: u64,
        refill: u64,
        per: HumanDuration,
        initial: Initial,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(untagged)]
pub enum Initial {
    Full(Full),
    Tokens(u64),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum Full {
    Full,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HumanDuration(pub Duration);

impl<'de> Deserialize<'de> for HumanDuration {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        humantime::parse_duration(&text)
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MeteringProblem {
    #[error("metering.budgets entry #{entry} names an agent no route serves")]
    UnknownAgent { entry: usize },
    #[error("metering.budgets entry #{entry}{} names an unknown model at meteredModels[{model}]", agent.as_ref().map_or_else(String::new, |agent| format!(" (agent {agent})")))]
    UnknownModel {
        entry: usize,
        agent: Option<AgentId>,
        model: usize,
    },
    #[error("metering.models names unknown model {model:?}")]
    UnknownBudgetModel { model: String },
    #[error("metering.models.{model}: meter {meter} must be rolling or fixed")]
    UnsupportedModelMeter { model: String, meter: usize },
    #[error("metering budget for {budget:?} lists no meters")]
    EmptyMeters { budget: String },
    #[error("metering budget for {agent:?} lists no models; omit models to cover every model")]
    EmptyModels { agent: String },
    #[error("metering budget for {budget:?}: meter {meter} must have a limit above zero")]
    ZeroLimit { budget: String, meter: usize },
    #[error(
        "metering budget for {budget:?}: meter {meter} starts with more credit than its capacity"
    )]
    InitialAboveCapacity { budget: String, meter: usize },
    #[error("metering budget for {budget:?}: meter {meter} has a period shorter than one minute")]
    PeriodTooShort { budget: String, meter: usize },
    #[error("metering budget for {budget:?}: meter {meter} has a period longer than 366 days")]
    PeriodTooLong { budget: String, meter: usize },
    #[error(
        "metering.restore was removed. Delete it and set sessions.durable.path: the durable store keeps what each budget has spent"
    )]
    RetiredRestore,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ResolvedMetering {
    pub budgets: Vec<ResolvedBudget>,
    pub models: BTreeMap<String, Vec<MeterSpec>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedBudget {
    pub agent: AgentId,
    pub models: Option<BTreeSet<String>>,
    pub meters: Vec<MeterSpec>,
}

pub(crate) fn resolve(
    config: Option<MeteringConfig>,
    agents: &BTreeSet<String>,
    models: &BTreeSet<String>,
    problems: &mut Vec<MeteringProblem>,
) -> ResolvedMetering {
    let Some(config) = config else {
        return ResolvedMetering::default();
    };
    let mut budgets = Vec::with_capacity(config.budgets.len());
    for (index, (agent, budget)) in config.budgets.into_iter().enumerate() {
        let id = agent
            .parse::<AgentId>()
            .ok()
            .filter(|_| agents.contains(&agent));
        if id.is_none() {
            problems.push(MeteringProblem::UnknownAgent { entry: index + 1 });
        }
        // Every validation branch uses the position for an unserved entry, never its raw key.
        let label = id
            .as_ref()
            .map_or_else(|| format!("entry #{}", index + 1), |_| agent.clone());
        if budget.meters.is_empty() {
            problems.push(MeteringProblem::EmptyMeters {
                budget: label.clone(),
            });
        }
        if budget.models.as_ref().is_some_and(Vec::is_empty) {
            problems.push(MeteringProblem::EmptyModels {
                agent: label.clone(),
            });
        }
        for (model, name) in budget.models.iter().flatten().enumerate() {
            if !models.contains(name) {
                problems.push(MeteringProblem::UnknownModel {
                    entry: index + 1,
                    agent: id.clone(),
                    model,
                });
            }
        }
        let meters = specs(&label, budget.meters, problems);
        if let Some(agent) = id {
            budgets.push(ResolvedBudget {
                agent,
                models: budget.models.map(|models| models.into_iter().collect()),
                meters,
            });
        }
    }
    let mut limits = BTreeMap::new();
    for (model, budget) in config.models {
        if !models.contains(&model) {
            problems.push(MeteringProblem::UnknownBudgetModel {
                model: model.clone(),
            });
        }
        let label = format!("metering.models.{model}");
        if budget.meters.is_empty() {
            problems.push(MeteringProblem::EmptyMeters {
                budget: label.clone(),
            });
        }
        let meters = specs(&label, budget.meters, problems);
        for (meter, spec) in meters.iter().enumerate() {
            match spec {
                MeterSpec::Fixed { .. } | MeterSpec::Rolling { .. } => {}
                MeterSpec::Session { .. } | MeterSpec::Credit { .. } => {
                    problems.push(MeteringProblem::UnsupportedModelMeter {
                        model: model.clone(),
                        meter,
                    });
                }
            }
        }
        limits.insert(model, meters);
    }
    if config.retired_restore.is_some() {
        problems.push(MeteringProblem::RetiredRestore);
    }
    ResolvedMetering {
        budgets,
        models: limits,
    }
}

fn specs(
    label: &str,
    meters: Vec<MeterConfig>,
    problems: &mut Vec<MeteringProblem>,
) -> Vec<MeterSpec> {
    meters
        .into_iter()
        .enumerate()
        .map(|(meter, config)| spec(label, meter, config, problems))
        .collect()
}

fn spec(
    budget: &str,
    meter: usize,
    config: MeterConfig,
    problems: &mut Vec<MeteringProblem>,
) -> MeterSpec {
    let (limit, period, spec) = match config {
        MeterConfig::Fixed { limit, period } => (
            limit,
            period.0,
            MeterSpec::Fixed {
                limit: Tokens(limit),
                period: period.0,
            },
        ),
        MeterConfig::Rolling { limit, period } => (
            limit,
            period.0,
            MeterSpec::Rolling {
                limit: Tokens(limit),
                period: period.0,
            },
        ),
        MeterConfig::Session { limit, length } => (
            limit,
            length.0,
            MeterSpec::Session {
                limit: Tokens(limit),
                length: length.0,
            },
        ),
        MeterConfig::Credit {
            capacity,
            refill,
            per,
            initial,
        } => {
            let initial = match initial {
                Initial::Full(Full::Full) => capacity,
                Initial::Tokens(tokens) => tokens,
            };
            if initial > capacity {
                problems.push(MeteringProblem::InitialAboveCapacity {
                    budget: budget.to_owned(),
                    meter,
                });
            }
            (
                capacity.min(refill),
                per.0,
                MeterSpec::Credit {
                    capacity: Tokens(capacity),
                    refill: Tokens(refill),
                    per: per.0,
                    initial: Tokens(initial),
                },
            )
        }
    };
    if limit == 0 {
        problems.push(MeteringProblem::ZeroLimit {
            budget: budget.to_owned(),
            meter,
        });
    }
    if period < MIN_PERIOD {
        problems.push(MeteringProblem::PeriodTooShort {
            budget: budget.to_owned(),
            meter,
        });
    }
    if period > MAX_PERIOD {
        problems.push(MeteringProblem::PeriodTooLong {
            budget: budget.to_owned(),
            meter,
        });
    }
    spec
}

impl ResolvedMetering {
    pub(crate) fn reload(&self, metering: &Metering) -> Result<(), ReloadFailed> {
        metering.reload_limits(
            self.budgets
                .iter()
                .map(|budget| (&budget.agent, budget.meters.as_slice()))
                .collect(),
            &self.models,
        )
    }
}

pub(crate) fn build(resolved: &ResolvedMetering, now: Clock) -> Metering {
    let since = now();
    let budgets = resolved
        .budgets
        .iter()
        .map(|budget| {
            Budget::new(
                budget.agent.clone(),
                budget.models.clone(),
                &budget.meters,
                since,
            )
        })
        .chain(
            resolved
                .models
                .iter()
                .map(|(name, meters)| Budget::for_model(name.clone(), meters, since)),
        )
        .collect();
    Metering::new(budgets, now)
}

pub(crate) fn at_boot(
    resolved: &ResolvedMetering,
    now: Clock,
    durable: Option<Arc<DurableStore>>,
) -> Result<Metering, StoreError> {
    let metering = build(resolved, now);
    let Some(store) = durable else {
        return Ok(metering);
    };
    let (openings, rows) = store.restore_spend(&metering)?;
    metering.restore(&openings, &rows);
    let settling = Arc::clone(&store);
    let reloading = Arc::clone(&store);
    Ok(metering.with_ledger(Ledger {
        admitted: Box::new(move |call| store.call_admitted(call).map_err(|StoreFailed| Unsaved)),
        reload: Box::new(move |change| {
            reloading
                .reload_limits(change)
                .map_err(|StoreFailed| ReloadFailed)
        }),
        settled: Box::new(move |settlement| {
            match settling.call_settled(settlement) {
                // Logging here would report the same store failure twice.
                Ok(()) | Err(StoreFailed) => {}
            }
        }),
    }))
}

impl ModelConfig {
    #[must_use]
    pub const fn backend(&self) -> &'static str {
        match self {
            Self::OpenaiCompatible { .. } => "openai-compatible",
            Self::Bedrock { .. } => "bedrock",
            Self::Openrouter { .. } => "openrouter",
            Self::ChatgptSubscription { .. } => "codex",
            Self::Anthropic { .. } => "anthropic",
        }
    }

    pub(crate) fn output_reserve(&self) -> Tokens {
        let max_output = match self {
            Self::Openrouter { generation, .. } => Some(
                dekopon_model::openrouter::settings::Generation::output_limit(generation.as_ref()),
            ),
            Self::OpenaiCompatible { generation, .. } => {
                Some(generation.unwrap_or_default().output_limit())
            }
            Self::Anthropic { .. } => Some(dekopon_model::model::DEFAULT_MAX_OUTPUT_TOKENS),
            Self::Bedrock { .. } | Self::ChatgptSubscription { .. } => None,
        };
        Estimate::output_reserve(
            max_output.map(|tokens| u64::from(tokens.get())),
            self.classes().iter().any(|class| class == "reasoning"),
        )
    }
}

pub(crate) enum Reports {
    Answering {
        steers: Arc<crate::session::SessionSteers>,
        progress: Arc<crate::progress::ProgressAdapter>,
        news: Option<Arc<crate::wake::store::NewsAdmission>>,
    },
    Listening(Arc<crate::progress::ProgressAdapter>),
    Helping {
        progress: Option<Arc<dyn dekopon_agent::ProgressSink>>,
        tally: Arc<crate::progress::Tally>,
    },
}

pub(crate) struct ChatProviderGovernor {
    inner: SharedModel,
    metering: Arc<Metering>,
    call: Call,
    reserve: Tokens,
    hint: InputHint,
    seen: AtomicUsize,
    reports: Option<Reports>,
}

impl ChatProviderGovernor {
    pub(crate) fn wrap(
        inner: SharedModel,
        metering: &Arc<Metering>,
        agent: &AgentId,
        model: &ModelConfig,
        reports: Option<Reports>,
    ) -> SharedModel {
        Arc::new(Self {
            inner,
            reports,
            metering: Arc::clone(metering),
            call: Call {
                agent: agent.clone(),
                model: model.name().to_owned(),
                backend: model.backend(),
                via: Via::Agent,
                effort: model.effort(),
            },
            reserve: model.output_reserve(),
            hint: InputHint::default(),
            seen: AtomicUsize::new(0),
        })
    }
}

impl ChatModel for ChatProviderGovernor {
    fn model_key(&self) -> dekopon_model::model::ModelKey {
        self.inner.model_key()
    }

    fn complete(
        &self,
        messages: &[ModelMessage],
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        self.complete_turn(&mut messages.to_vec(), tools, options, on_event)
    }

    fn complete_turn(
        &self,
        messages: &mut Vec<ModelMessage>,
        tools: &[ModelTool],
        options: &CompletionOptions,
        on_event: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
    ) -> Result<AssistantTurn, InferenceError> {
        let seen = self.seen.load(Ordering::Relaxed);
        let fresh = messages.get(seen..).unwrap_or(messages);
        let original_len = messages.len();
        let mut whole = Sizes {
            bytes: json_bytes(messages).saturating_add(serialized_bytes(tools)),
            images: images(messages),
        };
        let mut fresh = Sizes {
            bytes: json_bytes(fresh),
            images: images(fresh),
        };
        let mut estimate = Estimate::from_sizes(whole, Some((&self.hint, fresh)), self.reserve);
        let news = match &self.reports {
            Some(Reports::Answering { news, .. }) => news.as_deref(),
            _ => None,
        };
        let mut selected = Vec::new();
        let quotes = news.filter(|news| !news.offer.keys.is_empty());
        if let Some(news) = quotes {
            let keys = if let Some(consumed) = news.consumed() {
                consumed
            } else {
                // A temporary shortage must still take the ordinary budget refusal path.
                let limit = self
                    .metering
                    .limit(&self.call)
                    .map_or(u64::MAX, |limit| limit.0);
                let free = limit
                    .saturating_sub(estimate.input.0)
                    .saturating_sub(self.reserve.0);
                selected = news.offer.fit(Tokens(free));
                &selected
            };
            let extra = json_bytes(&news.offer.project(keys)).saturating_sub(1);
            whole.bytes = whole.bytes.saturating_add(extra);
            if seen == 0 {
                fresh.bytes = fresh.bytes.saturating_add(extra);
            }
            estimate = Estimate::from_sizes(whole, Some((&self.hint, fresh)), self.reserve);
        }
        let resolved;
        let options = if options.effort.is_none() && self.call.effort.is_some() {
            resolved = options.clone().with_effort(self.call.effort);
            &resolved
        } else {
            options
        };
        let mut budget = CallBudget {
            first: None,
            metering: &self.metering,
            call: &self.call,
            estimate,
            admitted: &|| {
                if let Some(reports) = &self.reports {
                    let tally = match reports {
                        Reports::Helping { tally, .. } => tally,
                        Reports::Listening(progress) | Reports::Answering { progress, .. } => {
                            &progress.tally
                        }
                    };
                    tally.admitted();
                    tally.update(|activity| activity.model(self.inner.model_key().upstream()));
                }
                if let Some(news) = news {
                    news.admit(&selected)
                        .map_err(|StoreFailed| InferenceError::Unsaved(Unsaved))?;
                }
                if let Some(Reports::Answering {
                    steers, progress, ..
                }) = &self.reports
                {
                    steers.script_delivery(ScriptDelivery::Admitted);
                    progress.admitted();
                }
                Ok(())
            },
            report: &|outcome, timing, wait| match &self.reports {
                Some(Reports::Answering {
                    steers, progress, ..
                }) => {
                    let delivery = match outcome {
                        AttemptOutcome::Failed(None) if timing.first_content.is_none() => {
                            ScriptDelivery::Refused
                        }
                        AttemptOutcome::Succeeded(_)
                        | AttemptOutcome::Cancelled(_)
                        | AttemptOutcome::Failed(_) => ScriptDelivery::Done,
                    };
                    steers.script_delivery(delivery);
                    progress.attempt(outcome, timing, wait, options.effort);
                }
                Some(Reports::Listening(progress)) => progress.listened(outcome, timing),
                Some(Reports::Helping { progress, tally }) => {
                    tally.call(outcome, timing);
                    if let Some(progress) = progress {
                        progress.helper_model(timing.duration);
                    }
                }
                None => {}
            },
        };
        let adjusted;
        let options = if let Some(news) = quotes {
            budget.first = Some(budget.admit(options)?);
            let extra = news.offer.project(news.consumed().unwrap_or_default());
            let at = options
                .stable_prefix()
                .unwrap_or(messages.len())
                .min(messages.len());
            adjusted = options.clone().with_stable_prefix(at + extra.len());
            messages.splice(at..at, extra);
            &adjusted
        } else {
            options
        };
        let result = self.inner.complete_metered(
            GenerateRequest {
                messages,
                tools,
                options,
            },
            on_event,
            budget,
        );
        if let Ok(AssistantTurn {
            usage: Some(usage), ..
        }) = &result
            && usage.input_tokens.is_some()
        {
            self.hint.observe(usage);
            self.seen.store(original_len, Ordering::Relaxed);
        }
        result
    }
}

struct ByteCount(usize);

impl std::io::Write for ByteCount {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buffer.len());
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn json_bytes(messages: &[ModelMessage]) -> usize {
    messages
        .iter()
        .map(ModelMessage::encoded_len)
        .fold(1, |total, bytes| {
            total.saturating_add(bytes).saturating_add(1)
        })
}

fn serialized_bytes<T: serde::Serialize + ?Sized>(value: &T) -> usize {
    match measure(value) {
        Ok(bytes) => bytes,
        Err(error) => {
            tracing::debug!(name: "meter.estimate.fallback", target: "meter", error = %error, "meter.estimate.fallback");
            0
        }
    }
}

pub(crate) fn measure<T: serde::Serialize + ?Sized>(value: &T) -> Result<usize, serde_json::Error> {
    let mut count = ByteCount(0);
    serde_json::to_writer(&mut count, value)?;
    Ok(count.0)
}

fn images(messages: &[ModelMessage]) -> usize {
    messages
        .iter()
        .filter_map(ModelMessage::parts)
        .flatten()
        .filter(|part| match part {
            ContentPart::Image { .. } => true,
            ContentPart::Text(_) | ContentPart::File { .. } | ContentPart::Audio { .. } => false,
        })
        .count()
}

#[cfg(test)]
mod tests {
    use crate::memory::{engine::tests::assert_failed_summary, record::Subject};
    use std::sync::atomic::AtomicI64;

    use dekopon_model::error::{ProtocolFailure, RequestError};
    use dekopon_model_token_governor::{ModelUsage, Retry, UnixMillis};
    use dekopon_test_support::{
        CaptureLayer, OPENAI_CHAT_COMPLETIONS_TWO_DELTAS, Record, ScriptedStreamModel,
    };
    use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

    use super::*;

    const LIMIT: u64 = 100_000;

    fn metering(limit: u64) -> Arc<Metering> {
        let clock = Arc::new(AtomicI64::new(1_000_000));
        let budget = Budget::new(
            "reviewer".parse().unwrap(),
            None,
            &[MeterSpec::Rolling {
                limit: Tokens(limit),
                period: Duration::from_secs(5 * 3_600),
            }],
            UnixMillis(0),
        );
        Arc::new(Metering::new(
            vec![budget],
            Arc::new(move || UnixMillis(clock.load(Ordering::Relaxed))),
        ))
    }

    fn model() -> ModelConfig {
        serde_json::from_value(serde_json::json!({"kind":"openaiCompatible", "name":"local", "endpoint":"http://127.0.0.1:9", "model":"fixture", "timeoutMs":2000})).unwrap()
    }

    fn used(metering: &Metering) -> u64 {
        metering.statuses(&"reviewer".parse().unwrap()).unwrap()[0]
            .1
            .used
            .0
    }

    fn governed(inner: SharedModel, metering: &Arc<Metering>) -> SharedModel {
        ChatProviderGovernor::wrap(
            inner,
            metering,
            &"reviewer".parse().unwrap(),
            &model(),
            None,
        )
    }

    fn turn(usage: Option<ModelUsage>) -> AssistantTurn {
        AssistantTurn::new(Some("one two".to_owned()), Vec::new(), usage)
    }

    fn streaming(usage: Option<ModelUsage>) -> Arc<ScriptedStreamModel> {
        let model = Arc::new(
            ScriptedStreamModel::from_transcript(
                OPENAI_CHAT_COMPLETIONS_TWO_DELTAS,
                dekopon_model::TranscriptDialect::ChatCompletions,
                turn(usage),
            )
            .unwrap(),
        );
        for _ in 0..8 {
            model.release_next();
        }
        model
    }

    fn ask(model: &SharedModel) -> Result<AssistantTurn, InferenceError> {
        model.complete(
            &[ModelMessage::user("x".repeat(400))],
            &[],
            &CompletionOptions::default(),
            &mut |_| ControlFlow::Continue(()),
        )
    }

    fn assert_refusal_effort(capture: &CaptureLayer, kind: &str, expected: Option<&str>) {
        let records = capture.records();
        let span = records
            .iter()
            .find(|record| {
                matches!(
                    record,
                    Record::Span {
                        name: "model.complete",
                        ..
                    }
                )
            })
            .unwrap();
        let charges = capture.events_where("meter", &[("message", "model.call.charged")]);
        assert_eq!(charges.len(), 1);
        for (record, effort) in [
            (span, "gen_ai.request.reasoning.level"),
            (&charges[0], "model.effort"),
        ] {
            assert_eq!(record.field("model.name"), Some("local"), "{kind}");
            assert_eq!(record.field(effort), expected, "{kind}");
        }
        assert!(
            records
                .iter()
                .any(|r| r.field("provider.code") == Some("invalid_effort"))
        );
        assert!(
            records
                .iter()
                .all(|r| r.field("reasoning.effort").is_none())
        );
    }

    #[test]
    fn every_model_sends_and_reports_the_request_effort_or_its_configured_default() {
        use dekopon_core::Effort;
        use dekopon_model::{blocking::BlockingModel, inference::ModelClient};
        use dekopon_test_support::LoopbackServer;
        use serde_json::{Value, json};

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let factory = crate::session::ConfiguredModels::default();
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("auth.json");
        std::fs::write(&path, r#"{"version":1,"access":"synthetic","refresh":"synthetic","expiresAt":18446744073709551615,"accountId":"synthetic"}"#).unwrap();
        let refusal = br#"{"error":{"code":"invalid_effort","message":"unsupported level"}}"#;
        let response = format!(
            "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            refusal.len()
        );
        for (kind, fields, key, baseline) in [
            (
                "anthropic",
                "apiKeyEnv: TEST_KEY".to_owned(),
                "output_config",
                r#"{"model":"fixture","stream":true,"max_tokens":32768,"messages":[]}"#,
            ),
            (
                "bedrock",
                "region: us-east-1\napiKeyEnv: TEST_KEY\ntimeoutMs: 5000".into(),
                "outputConfig",
                r#"{"messages":[]}"#,
            ),
            (
                "chatgptSubscription",
                format!("authFile: {}\ntimeoutMs: 5000", path.display()),
                "reasoning",
                r#"{"model":"fixture","store":false,"stream":true,"instructions":"You are a helpful assistant. Use only the supplied function tools when a tool is needed.","input":[],"tools":[],"tool_choice":"auto","parallel_tool_calls":true,"include":["reasoning.encrypted_content"],"text":{"verbosity":"low"}}"#,
            ),
            (
                "openaiCompatible",
                "endpoint: ENDPOINT\ntimeoutMs: 5000".into(),
                "reasoning_effort",
                r#"{"model":"fixture","messages":[],"max_tokens":32768,"stream":true,"stream_options":{"include_usage":true}}"#,
            ),
            (
                "openrouter",
                "apiKeyEnv: TEST_KEY\ntimeoutMs: 5000".into(),
                "reasoning",
                r#"{"model":"fixture","messages":[],"stream":true,"max_tokens":32768}"#,
            ),
        ] {
            let server = LoopbackServer::serving(&[response.as_bytes(), refusal].concat(), 3);
            let url = server.url();
            let decode = |extra: &str| {
                serde_yaml::from_str::<ModelConfig>(&format!(
                    "kind: {kind}\nname: local\nmodel: fixture\n{}\n{extra}",
                    fields.replace("ENDPOINT", &url)
                ))
            };
            assert!(decode("reasoning: {effort: high}").is_err(), "{kind}");
            let plain = decode("").unwrap();
            assert_eq!(plain.description(), None);
            let configured = decode("effort: high\ndescription: quick lookups").unwrap();
            assert_eq!(configured.description(), Some("quick lookups"));
            assert_eq!(configured.effort(), Some(Effort::High));
            let client = factory
                .construct_with(&configured, |_| Some("synthetic".into()))
                .unwrap();
            let client = match Arc::into_inner(client).unwrap() {
                ModelClient::Anthropic(c) => {
                    ModelClient::Anthropic(c.with_loopback_endpoint(&url).unwrap())
                }
                ModelClient::Bedrock(c) => {
                    ModelClient::Bedrock(c.with_loopback_endpoint(&url).unwrap())
                }
                ModelClient::Codex(c) => {
                    ModelClient::Codex(c.with_loopback_endpoint(&url).unwrap())
                }
                ModelClient::OpenRouter(c) => {
                    ModelClient::OpenRouter(c.with_loopback_endpoint(&url).unwrap())
                }
                c @ ModelClient::OpenAiCompatible(_) => c,
            };
            let client: SharedModel = Arc::new(BlockingModel::new(
                Arc::new(client),
                runtime.handle().clone(),
                tokio::sync::watch::channel(false).1,
                Duration::from_secs(5),
            ));
            for (config, requested, expected) in [
                (&plain, None, None),
                (&configured, None, Some("high")),
                (&configured, Some(Effort::Max), Some("max")),
            ] {
                let capture = CaptureLayer::new();
                let _guard = tracing_subscriber::registry()
                    .with(capture.clone())
                    .set_default();
                let model = ChatProviderGovernor::wrap(
                    Arc::clone(&client),
                    &metering(LIMIT),
                    &"reviewer".parse().unwrap(),
                    config,
                    None,
                );
                let result = model.complete(
                    &[],
                    &[],
                    &CompletionOptions::default().with_effort(requested),
                    &mut |_| ControlFlow::Continue(()),
                );
                assert!(
                    matches!(&result, Err(InferenceError::Provider(failure))
                    if failure.status == Some(400) && failure.code.as_deref() == Some("invalid_effort") && failure.diagnostic.as_str() == "unsupported level"),
                    "{kind}: {result:?}"
                );
                let request = server.request_text();
                let body = request.split_once("\r\n\r\n").unwrap().1;
                if let Some(level) = expected {
                    let mut wanted: Value = serde_json::from_str(baseline).unwrap();
                    wanted[key] = if key == "reasoning_effort" {
                        json!(level)
                    } else {
                        json!({"effort":level})
                    };
                    assert_eq!(
                        serde_json::from_str::<Value>(body).unwrap(),
                        wanted,
                        "{kind}"
                    );
                } else {
                    assert_eq!(body, baseline, "{kind}");
                }
                assert_refusal_effort(&capture, kind, expected);
            }
            server.join();
        }
    }

    #[test]
    fn reading_images_does_not_change_metered_json_bytes() {
        let data: dekopon_model::asset::BlobReference =
            dekopon_model::asset::DiskBlob::from_bytes(b"pixels")
                .unwrap()
                .into();
        let image = ContentPart::Image {
            mime: "image/png".to_owned(),
            data: data.clone(),
        };
        let messages = [ModelMessage::user_with_parts(vec![
            image.clone(),
            image,
            ContentPart::File {
                name: "pixels.bin".to_owned(),
                mime: "application/octet-stream".to_owned(),
                data: data.clone(),
            },
            ContentPart::Text(format!(" sha256:{}", "0".repeat(64))),
        ])];
        let before = json_bytes(&messages);
        assert_eq!(before, serialized_bytes(&messages));
        data.read().unwrap();
        assert_eq!(serialized_bytes(&messages), before + 2 * 72);
        assert_eq!(json_bytes(&messages), before);
    }

    #[test]
    fn a_refused_call_never_reaches_the_inner_model() {
        let metering = metering(10);
        let inner = streaming(None);
        let error = ask(&governed(Arc::clone(&inner) as SharedModel, &metering)).unwrap_err();
        assert!(matches!(
            error,
            InferenceError::OverBudget(ref refusal) if refusal.retry == Retry::Never
        ));
        assert_eq!(inner.emitted(), 0);
    }

    #[test]
    fn a_call_after_a_refused_one_still_counts_everything_the_refused_one_added() {
        use dekopon_model::model::Spending;

        struct ReportsOnce(AtomicUsize);
        impl ChatModel for ReportsOnce {
            fn complete(
                &self,
                _: &[ModelMessage],
                _: &[ModelTool],
                _: &CompletionOptions,
                _: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
            ) -> Result<AssistantTurn, InferenceError> {
                let first = self.0.fetch_add(1, Ordering::Relaxed) == 0;
                Ok(turn(first.then(|| ModelUsage {
                    input_tokens: Some(50_000),
                    output_tokens: Some(0),
                    ..ModelUsage::default()
                })))
            }
        }

        let meter = metering(LIMIT);
        let model = governed(Arc::new(ReportsOnce(AtomicUsize::new(0))), &meter);
        let ask = |messages: &[ModelMessage], spending| {
            model.complete(
                messages,
                &[],
                &CompletionOptions::default().with_spending(spending),
                &mut |_| ControlFlow::Continue(()),
            )
        };
        let mut messages = vec![ModelMessage::user("review")];
        ask(&messages, Spending::WithinBudget).unwrap();
        messages.push(ModelMessage::user("x".repeat(120_000)));
        let Err(InferenceError::OverBudget(refusal)) = ask(&messages, Spending::WithinBudget)
        else {
            panic!("the second call does not fit")
        };
        messages.push(ModelMessage::user("wrap up"));
        ask(&messages, Spending::PastLimit).unwrap();
        let input = refusal.requested.0 - super::tests::model().output_reserve().0;
        assert!(used(&meter) >= 50_000 + input, "{} {input}", used(&meter));
    }

    #[tokio::test]
    async fn a_retry_of_a_call_past_the_limit_is_charged_and_not_refused() {
        use dekopon_model::{
            blocking::BlockingModel, inference::ModelClient, model::Spending, openai::OpenAiClient,
        };
        use dekopon_test_support::LoopbackServer;

        let server = LoopbackServer::sequence(vec![
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"found\"},\"finish_reason\":\"stop\"}]}\n\n",
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":9}}\n\n",
                "data: [DONE]\n\n",
            )
            .as_bytes()
            .to_vec(),
        ]);
        let timeout = Duration::from_secs(30);
        let client = OpenAiClient::new(server.url(), "fixture", None, timeout, &[]).unwrap();
        let inner = BlockingModel::new(
            Arc::new(ModelClient::OpenAiCompatible(client)),
            tokio::runtime::Handle::current(),
            tokio::sync::watch::channel(false).1,
            timeout,
        );
        let meter = metering(10);
        let model = governed(Arc::new(inner), &meter);
        let turn = tokio::task::spawn_blocking(move || {
            model.complete(
                &[ModelMessage::user("wrap up")],
                &[],
                &CompletionOptions::default().with_spending(Spending::PastLimit),
                &mut |_| ControlFlow::Continue(()),
            )
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(turn.content.as_deref(), Some("found"));
        assert!(used(&meter) >= 109);
        assert_eq!(server.recorded().len(), 2);
        server.join();
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_attempt_settles_usage_before_retry_admission() {
        use dekopon_model::{
            blocking::BlockingModel, inference::ModelClient, openai::OpenAiClient,
        };
        use dekopon_test_support::LoopbackServer;

        let input = Tokens::from_bytes(
            json_bytes(&[ModelMessage::user("x".repeat(400))])
                + serialized_bytes::<[ModelTool]>(&[]),
        );
        let one = input.0 + model().output_reserve().0;
        for limit in [LIMIT, one] {
            let mut responses = vec![concat!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":9}}\n\n",
            ).as_bytes().to_vec()];
            if limit == LIMIT {
                responses.push(b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 600\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec());
            }
            let expected = responses.len();
            let server = LoopbackServer::sequence(responses);
            let timeout = Duration::from_secs(300);
            let client = OpenAiClient::new(server.url(), "fixture", None, timeout, &[]).unwrap();
            let inner = BlockingModel::new(
                Arc::new(ModelClient::OpenAiCompatible(client)),
                tokio::runtime::Handle::current(),
                tokio::sync::watch::channel(false).1,
                timeout,
            );
            let meter = metering(limit);
            let model = governed(Arc::new(inner), &meter);
            let task = tokio::task::spawn_blocking(move || ask(&model));
            while !task.is_finished() {
                tokio::time::advance(Duration::from_millis(1)).await;
            }
            let error = task.await.unwrap().unwrap_err();
            assert_eq!(used(&meter), 109);
            if limit == LIMIT {
                assert!(matches!(error, InferenceError::RateLimited(_)));
            } else {
                assert!(matches!(error, InferenceError::OverBudget(_)));
            }
            assert_eq!(server.recorded().len(), expected);
            server.join();
        }
    }

    async fn capture_chat<T: Send + 'static>(
        stream: bool,
        bodies: &[&str],
        run: impl FnOnce(SharedModel, &Arc<Metering>) -> T + Send + 'static,
    ) -> (T, CaptureLayer, u64) {
        use dekopon_model::{
            blocking::BlockingModel, inference::ModelClient, openai::OpenAiClient,
        };
        use dekopon_test_support::LoopbackServer;

        let content_type = if stream {
            "text/event-stream"
        } else {
            "application/json"
        };
        let response = |body: &str| {
            format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nConnection: close\r\n\r\n{body}"
            )
            .into_bytes()
        };
        let server = match bodies {
            [body] => LoopbackServer::until_stopped(&response(body)),
            _ => LoopbackServer::sequence(bodies.iter().copied().map(response)),
        };
        let timeout = Duration::from_secs(30);
        let client = OpenAiClient::new(server.url(), "fixture", None, timeout, &[])
            .unwrap()
            .with_streaming(stream);
        let inner = BlockingModel::new(
            Arc::new(ModelClient::OpenAiCompatible(client)),
            tokio::runtime::Handle::current(),
            tokio::sync::watch::channel(false).1,
            timeout,
        );
        let capture = CaptureLayer::new();
        let subscriber = tracing_subscriber::registry().with(capture.clone());
        let task = tokio::task::spawn_blocking(move || {
            let _guard = subscriber.set_default();
            let meter = metering(LIMIT);
            let result = run(Arc::new(inner), &meter);
            (result, used(&meter))
        });
        if bodies.len() > 1 {
            while !task.is_finished() {
                tokio::time::advance(Duration::from_millis(1)).await;
            }
        }
        let (result, used) = task.await.unwrap();
        if bodies.len() == 1 {
            assert_eq!(server.stop().len(), 1);
        } else {
            assert_eq!(server.recorded().len(), bodies.len());
            server.join();
        }
        (result, capture, used)
    }

    fn chat_charge(capture: &CaptureLayer) -> (Record, u64) {
        let mut charges = capture.events_where("meter", &[("message", "model.call.charged")]);
        assert_eq!(charges.len(), 1);
        let charge = charges.pop().unwrap();
        let estimate = charge
            .field("meter.estimate.input_tokens")
            .unwrap()
            .parse::<u64>()
            .unwrap();
        assert!(estimate > 0 && estimate != 700);
        (charge, estimate)
    }

    fn model_values<'a>(records: &'a [Record], field: &str) -> Vec<&'a str> {
        records
            .iter()
            .filter_map(|record| match record {
                Record::Span {
                    name: "model.complete",
                    fields,
                    ..
                } => fields.get(field),
                Record::Span { .. } | Record::Event { .. } => None,
            })
            .collect()
    }

    async fn metered_chat(
        stream: bool,
        body: &str,
        source: &str,
    ) -> Result<AssistantTurn, InferenceError> {
        let (result, capture, used) =
            capture_chat(stream, &[body], |inner, meter| ask(&governed(inner, meter))).await;
        let (charge, estimate) = chat_charge(&capture);
        let records = capture.records();
        let values = |field: &str| model_values(&records, field);
        let outcome = if result.is_ok() {
            "succeeded"
        } else {
            "failed"
        };
        assert_eq!(values("outcome"), [outcome]);
        assert_eq!(values("http.response.status_code"), ["200"]);
        assert_eq!(charge.field("usage.source"), Some(source), "{body}");
        if source == "reported" {
            assert_eq!(values("gen_ai.usage.input_tokens"), ["700"]);
            assert_eq!(values("gen_ai.usage.output_tokens"), ["90"]);
            assert_eq!(used, 790);
        } else {
            assert!(values("gen_ai.usage.input_tokens").is_empty());
            assert!(values("gen_ai.usage.output_tokens").is_empty());
            assert_eq!(used, estimate);
        }
        result
    }

    fn chat_usage() -> serde_json::Value {
        serde_json::json!({"prompt_tokens":700,"completion_tokens":90})
    }

    fn chat_error() -> serde_json::Value {
        serde_json::json!({"error":{"code":500,"message":"failed"}})
    }

    async fn failed_summary(
        subject: Subject,
        stream: bool,
        bodies: &[&str],
        source: &str,
        input: Option<u64>,
        output: u64,
    ) {
        let ((), capture, used) = capture_chat(stream, bodies, move |inner, _| {
            assert_failed_summary(inner.as_ref(), subject);
        })
        .await;
        assert_eq!(used, 0);
        let (charge, estimate) = chat_charge(&capture);
        assert_eq!(charge.field("meter.via"), Some("summary"));
        assert_eq!(charge.field("outcome"), Some("failed"));
        assert_eq!(charge.field("error.kind"), Some("provider"));
        assert_eq!(charge.field("usage.source"), Some(source));
        let tokens = |field| charge.field(field).unwrap().parse::<u64>().unwrap();
        assert_eq!(tokens("usage.input_tokens"), input.unwrap_or(estimate));
        assert_eq!(tokens("usage.output_tokens"), output);
        let records = capture.records();
        let values = |field: &str| model_values(&records, field);
        assert_eq!(values("outcome"), vec!["failed"; bodies.len()]);
        assert_eq!(
            values("http.response.status_code"),
            vec!["200"; bodies.len()]
        );
        if source == "reported" || bodies.len() == 2 {
            assert_eq!(values("gen_ai.usage.input_tokens"), ["700"]);
            assert_eq!(values("gen_ai.usage.output_tokens"), ["90"]);
        }
    }

    #[tokio::test]
    async fn failed_summaries_keep_reported_counts_and_fall_back_per_missing_count() {
        use serde_json::json;

        for subject in [Subject::Record, Subject::Asset(1.try_into().unwrap())] {
            for stream in [false, true] {
                for (usage, source, input, output) in [
                    (Some(chat_usage()), "reported", Some(700), 90),
                    (None, "estimated", None, 0),
                    (Some(json!({"completion_tokens":90})), "partial", None, 90),
                    (Some(json!({"prompt_tokens":700})), "partial", Some(700), 0),
                ] {
                    let mut error = chat_error();
                    if let Some(usage) = usage {
                        error["usage"] = usage;
                    }
                    let (body, expected_output) = if stream && source == "partial" && output == 0 {
                        let delta = json!({"choices":[{"delta":{"content":"hello"}}]});
                        (format!("data: {delta}\n\ndata: {error}\n\n"), 2)
                    } else if stream {
                        (format!("data: {error}\n\n"), output)
                    } else {
                        (error.to_string(), output)
                    };
                    failed_summary(subject, stream, &[&body], source, input, expected_output).await;
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_summary_never_borrows_usage_from_a_retryable_attempt() {
        let report = serde_json::json!({"choices":[],"usage":chat_usage()});
        let first = format!("data: {report}\n\n");
        let last = format!("data: {}\n\n", chat_error());
        failed_summary(
            Subject::Record,
            true,
            &[&first, &last],
            "estimated",
            None,
            0,
        )
        .await;
    }

    #[tokio::test]
    async fn a_chat_error_charges_the_latest_usage_even_on_the_error_event() {
        use serde_json::json;

        let failed = chat_error();
        let mut combined = chat_error();
        combined["usage"] = chat_usage();
        let report = json!({"choices":[],"usage":chat_usage()});
        let earlier = json!({"choices":[],"usage":{"prompt_tokens":700,"completion_tokens":8}});
        for (stream, body, source) in [
            (true, format!("data: {failed}\n\n"), "estimated"),
            (false, failed.to_string(), "estimated"),
            (
                true,
                format!("data: {report}\n\ndata: {failed}\n\n"),
                "reported",
            ),
            (true, format!("data: {combined}\n\n"), "reported"),
            (
                true,
                format!("data: {earlier}\n\ndata: {combined}\n\n"),
                "reported",
            ),
            (false, combined.to_string(), "reported"),
        ] {
            let error = metered_chat(stream, &body, source).await.unwrap_err();
            assert!(matches!(error, InferenceError::Provider(failure)
                if failure.status == Some(200) && failure.code.as_deref() == Some("500")));
        }
    }

    #[tokio::test]
    async fn a_length_limited_chat_charges_usage_even_when_tool_arguments_are_truncated() {
        use serde_json::json;

        for arguments in ["{}", "{"] {
            let message = json!({"tool_calls":[{"id":"call_1","type":"function",
                "function":{"name":"lookup","arguments":arguments}}]});
            for stream in [true, false] {
                let key = if stream { "delta" } else { "message" };
                let choices = json!([{(key):message,"finish_reason":"length"}]);
                let response = json!({"choices":choices,"usage":chat_usage()});
                let body = if stream {
                    format!("data: {response}\n\ndata: [DONE]\n\n")
                } else {
                    response.to_string()
                };
                let result = metered_chat(stream, &body, "reported").await;
                if arguments == "{" {
                    assert!(
                        matches!(result, Err(InferenceError::Protocol(ProtocolFailure::Decode(source))) if source.is_eof())
                    );
                } else {
                    let turn = result.unwrap();
                    assert_eq!(turn.tool_calls.len(), 1);
                    assert_eq!(turn.tool_calls[0].function.arguments, arguments);
                }
            }
        }
    }

    #[test]
    fn success_settles_to_the_reported_usage() {
        let metering = metering(LIMIT);
        let usage = ModelUsage {
            input_tokens: Some(700),
            output_tokens: Some(9),
            ..ModelUsage::default()
        };
        ask(&governed(streaming(Some(usage)), &metering)).unwrap();
        assert_eq!(used(&metering), 709);
    }

    #[test]
    fn usage_none_settles_the_estimate_and_the_streamed_text() {
        let metering = metering(LIMIT);
        ask(&governed(streaming(None), &metering)).unwrap();
        let input = Estimate::from_sizes(
            Sizes {
                bytes: json_bytes(&[ModelMessage::user("x".repeat(400))])
                    + serialized_bytes::<[ModelTool]>(&[]),
                images: 0,
            },
            None,
            Tokens(0),
        )
        .input
        .0;
        assert_eq!(
            used(&metering),
            input + Tokens::from_bytes("Echoed hello.".len()).0
        );
    }

    #[test]
    fn a_cancelled_stream_charges_the_text_it_already_streamed() {
        let metering = metering(LIMIT);
        let model = governed(streaming(None), &metering);
        let error = model
            .complete(
                &[ModelMessage::user("hi")],
                &[],
                &CompletionOptions::default(),
                &mut |_| ControlFlow::Break(()),
            )
            .unwrap_err();
        assert!(matches!(error, InferenceError::Cancelled));
        let streamed = Tokens::from_bytes("Echoed ".len()).0;
        assert!(
            used(&metering) > streamed,
            "the input estimate is charged too"
        );
    }

    struct Failing(fn() -> InferenceError);

    impl ChatModel for Failing {
        fn complete(
            &self,
            _: &[ModelMessage],
            _: &[ModelTool],
            _: &CompletionOptions,
            _: &mut (dyn FnMut(TurnEvent) -> ControlFlow<()> + Send),
        ) -> Result<AssistantTurn, InferenceError> {
            Err((self.0)())
        }
    }

    #[test]
    fn each_failure_charges_per_whether_the_request_was_sent() {
        let not_sent: [fn() -> InferenceError; 2] = [
            || InferenceError::InvalidRequest(RequestError::EmptyModel),
            || InferenceError::InvalidRequest(RequestError::ZeroTimeout),
        ];
        for failure in not_sent {
            let metering = metering(LIMIT);
            ask(&governed(Arc::new(Failing(failure)), &metering)).unwrap_err();
            assert_eq!(used(&metering), 0);
        }
        let sent: [fn() -> InferenceError; 3] = [
            || InferenceError::DeadlineExceeded,
            || InferenceError::Cancelled,
            || InferenceError::Protocol(ProtocolFailure::MissingTerminal),
        ];
        for failure in sent {
            let metering = metering(LIMIT);
            ask(&governed(Arc::new(Failing(failure)), &metering)).unwrap_err();
            assert!(used(&metering) >= 100, "the input estimate is charged");
        }
    }

    #[test]
    fn returned_model_failures_charge_one_typed_meter_record() {
        type FailureCase = (
            fn() -> InferenceError,
            &'static str,
            &'static str,
            &'static str,
            u64,
        );
        let estimated_input = Estimate::from_sizes(
            Sizes {
                bytes: json_bytes(&[ModelMessage::user("x".repeat(400))])
                    + serialized_bytes::<[ModelTool]>(&[]),
                images: 0,
            },
            None,
            Tokens(0),
        )
        .input
        .0;
        let cases: [FailureCase; 3] = [
            (
                || InferenceError::DeadlineExceeded,
                "deadline-exceeded",
                "failed",
                "estimated",
                estimated_input,
            ),
            (
                || InferenceError::Cancelled,
                "cancelled",
                "cancelled",
                "estimated",
                estimated_input,
            ),
            (
                || InferenceError::InvalidRequest(RequestError::EmptyModel),
                "invalid-request",
                "failed",
                "estimated",
                0,
            ),
        ];
        for (failure, kind, outcome, source, expected_input) in cases {
            let capture = CaptureLayer::new();
            let _guard = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let metering = metering(LIMIT);
            let error = ask(&governed(Arc::new(Failing(failure)), &metering)).unwrap_err();
            assert_eq!(error.kind().as_str(), kind);
            let records = capture.events_where("meter", &[("message", "model.call.charged")]);
            assert_eq!(records.len(), 1);
            let charge = &records[0];
            assert_eq!(charge.field("error.kind"), Some(kind));
            assert_eq!(charge.field("outcome"), Some(outcome));
            assert_eq!(charge.field("usage.source"), Some(source));
            assert_eq!(charge.field("meter.schema"), Some("1"));
            let input = expected_input.to_string();
            assert_eq!(charge.field("usage.input_tokens"), Some(input.as_str()));
            assert_eq!(charge.field("usage.output_tokens"), Some("0"));
        }
    }

    #[test]
    fn success_and_pre_admission_refusal_have_no_error_kind() {
        let capture = CaptureLayer::new();
        let _guard = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let allowed = metering(LIMIT);
        ask(&governed(
            streaming(Some(ModelUsage {
                input_tokens: Some(700),
                output_tokens: Some(9),
                ..ModelUsage::default()
            })),
            &allowed,
        ))
        .unwrap();
        let refused = metering(10);
        let error = ask(&governed(streaming(None), &refused)).unwrap_err();
        assert!(matches!(error, InferenceError::OverBudget(_)));
        let records = capture.events_where("meter", &[("message", "model.call.charged")]);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].field("error.kind"), None);
        assert_eq!(records[0].field("outcome"), Some("succeeded"));
        assert_eq!(records[0].field("usage.source"), Some("reported"));
        assert_eq!(records[0].field("usage.input_tokens"), Some("700"));
        assert_eq!(records[0].field("usage.output_tokens"), Some("9"));
        assert_eq!(records[1].field("error.kind"), None);
        assert_eq!(records[1].field("outcome"), Some("refused"));
        assert_eq!(records[1].field("usage.source"), Some("estimated"));
        assert_eq!(records[1].field("usage.input_tokens"), Some("0"));
        assert_eq!(records[1].field("usage.output_tokens"), Some("0"));
    }

    fn parse(yaml: &str) -> Result<MeteringConfig, serde_yaml::Error> {
        serde_yaml::from_str(yaml)
    }

    #[test]
    fn every_meter_kind_parses() {
        let config = parse(
            "budgets:\n  reviewer:\n    meteredModels: [local]\n    meters:\n    - {kind: rolling, limit: 200000, period: 5h}\n    - {kind: fixed, limit: 1000000, period: 1d}\n    - {kind: session, limit: 300000, length: 5h}\n    - {kind: credit, capacity: 2000000, refill: 500000, per: 1d, initial: full}\n    - {kind: credit, capacity: 20, refill: 5, per: 1h, initial: 3}\n",
        )
        .unwrap();
        let mut problems = Vec::new();
        let resolved = resolve(
            Some(config),
            &BTreeSet::from(["reviewer".to_owned()]),
            &BTreeSet::from(["local".to_owned()]),
            &mut problems,
        );
        assert_eq!(problems, []);
        assert_eq!(
            resolved.budgets[0].meters[3],
            MeterSpec::Credit {
                capacity: Tokens(2_000_000),
                refill: Tokens(500_000),
                per: Duration::from_secs(86_400),
                initial: Tokens(2_000_000),
            }
        );
        assert_eq!(resolved.budgets[0].meters.len(), 5);
        assert!(
            parse(
                "budgets: {reviewer: {meters: [{kind: rolling, limit: 1, period: 5h, extra: 1}]}}"
            )
            .is_err()
        );
        assert!(
            parse("budgets: {reviewer: {meters: [{kind: rolling, limit: 1, period: soon}]}}")
                .is_err()
        );
    }

    #[test]
    fn every_metering_problem_is_reported_at_once() {
        let config = parse(
            "budgets:\n  ghost:\n    meters: [{kind: rolling, limit: 0, period: 5h}]\n  idle:\n    meteredModels: []\n    meters: []\n  missing:\n    meteredModels: [absent]\n    meters: []\n  reviewer:\n    meteredModels: [nope]\n    meters:\n    - {kind: fixed, limit: 0, period: 1d}\n    - {kind: rolling, limit: 10, period: 30s}\n    - {kind: credit, capacity: 10, refill: 1, per: 1h, initial: 11}\n    - {kind: session, limit: 10, length: 400d}\nrestore: {kind: quickwit, endpoint: 'http://quickwit:7280', index: otel-logs-v0_9}\n",
        )
        .unwrap();
        let mut problems = Vec::new();
        resolve(
            Some(config),
            &BTreeSet::from(["idle".to_owned(), "reviewer".to_owned()]),
            &BTreeSet::from(["local".to_owned()]),
            &mut problems,
        );
        assert_eq!(
            problems,
            [
                MeteringProblem::UnknownAgent { entry: 1 },
                MeteringProblem::ZeroLimit {
                    budget: "entry #1".to_owned(),
                    meter: 0
                },
                MeteringProblem::EmptyMeters {
                    budget: "idle".to_owned()
                },
                MeteringProblem::EmptyModels {
                    agent: "idle".to_owned()
                },
                MeteringProblem::UnknownAgent { entry: 3 },
                MeteringProblem::EmptyMeters {
                    budget: "entry #3".to_owned()
                },
                MeteringProblem::UnknownModel {
                    entry: 3,
                    agent: None,
                    model: 0
                },
                MeteringProblem::UnknownModel {
                    entry: 4,
                    agent: Some("reviewer".parse().unwrap()),
                    model: 0
                },
                MeteringProblem::ZeroLimit {
                    budget: "reviewer".to_owned(),
                    meter: 0
                },
                MeteringProblem::PeriodTooShort {
                    budget: "reviewer".to_owned(),
                    meter: 1
                },
                MeteringProblem::InitialAboveCapacity {
                    budget: "reviewer".to_owned(),
                    meter: 2
                },
                MeteringProblem::PeriodTooLong {
                    budget: "reviewer".to_owned(),
                    meter: 3
                },
                MeteringProblem::RetiredRestore,
            ]
        );
        let printed = problems
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        for rejected in ["ghost", "missing", "absent", "nope"] {
            assert!(!printed.contains(rejected), "{printed}");
        }
    }
}
