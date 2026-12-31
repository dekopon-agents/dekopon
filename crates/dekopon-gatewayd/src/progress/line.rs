use std::{sync::Arc, time::Duration};

use dekopon_agent::ProgressEvent;
use dekopon_core::Effort;
use dekopon_model::inference::{AttemptOutcome, AttemptTiming};
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use tokio::time::Instant;

use super::{
    Footer,
    cost::{Bill, Tally},
    template::TemplateSlot,
};
use crate::transport::Arrival;

#[derive(Clone, Copy, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
enum Field {
    Model,
    Effort,
    Steps,
    Tokens,
    WorkTime,
    QueueWait,
    Retries,
    FailedAttempts,
    RetryWait,
    Cache,
    Cost,
}

#[derive(Clone, Debug, JsonSchema, Serialize)]
#[serde(transparent)]
pub(crate) struct FooterFields(
    #[schemars(length(min = 1), extend("uniqueItems" = true))] Vec<Field>,
);

impl<'de> Deserialize<'de> for FooterFields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let fields = Vec::<String>::deserialize(deserializer)?;
        if fields.is_empty() {
            return Err(D::Error::custom("footer needs at least one field"));
        }
        let mut parsed = Vec::new();
        let mut invalid = Vec::new();
        for name in fields {
            match Field::deserialize(serde::de::value::StrDeserializer::<D::Error>::new(&name)) {
                Ok(field) if !parsed.contains(&field) => parsed.push(field),
                Ok(_) => invalid.push(format!("duplicate {name}")),
                Err(error) => invalid.push(error.to_string()),
            }
        }
        if !invalid.is_empty() {
            return Err(D::Error::custom(invalid.join(", ")));
        }
        Ok(Self(parsed))
    }
}

impl Default for FooterFields {
    fn default() -> Self {
        Self(vec![Field::Model, Field::Steps, Field::WorkTime])
    }
}

pub(crate) struct TurnTiming {
    started: Instant,
    queue: Duration,
    arrival: Option<Arrival>,
}

impl TurnTiming {
    pub(crate) fn start(admitted: Instant, arrival: Option<Arrival>) -> Self {
        let started = Instant::now();
        Self {
            started,
            queue: started.duration_since(admitted),
            arrival,
        }
    }
}

pub(crate) struct CustomFooter {
    pub(crate) fields: Option<FooterFields>,
    pub(crate) template: Option<TemplateSlot>,
    pub(crate) timing: TurnTiming,
    pub(crate) tally: Arc<Tally>,
}

pub(super) struct Meter {
    footer: CustomFooter,
    stats: Stats,
    tools: ToolClock,
}

#[derive(Default)]
struct ToolClock {
    batch: bool,
    calls: u32,
    since: Option<Instant>,
    total: Duration,
}

impl ToolClock {
    fn settle(&mut self) {
        match (self.batch || self.calls > 0, self.since) {
            (true, None) => self.since = Some(Instant::now()),
            (false, Some(since)) => {
                self.total = self.total.saturating_add(since.elapsed());
                self.since = None;
            }
            (true, Some(_)) | (false, None) => {}
        }
    }

    fn observe(&mut self, event: &ProgressEvent) {
        match event {
            ProgressEvent::Answered { tool_calls, .. } => self.batch = *tool_calls > 0,
            ProgressEvent::ToolStarted { .. } => self.calls = self.calls.saturating_add(1),
            ProgressEvent::ToolFinished { .. } => self.calls = self.calls.saturating_sub(1),
            ProgressEvent::Started { .. }
            | ProgressEvent::ModelStep { .. }
            | ProgressEvent::Retrying { .. }
            | ProgressEvent::RetryAnswered
            | ProgressEvent::Steered { .. }
            | ProgressEvent::TextDelta { .. }
            | ProgressEvent::Note { .. }
            | ProgressEvent::StepStarted { .. }
            | ProgressEvent::StepFinished { .. }
            | ProgressEvent::Attachment { .. }
            | ProgressEvent::KeepAlive { .. }
            | ProgressEvent::Cancelled { .. }
            | ProgressEvent::Failed { .. }
            | ProgressEvent::Finished { .. } => return,
        }
        self.settle();
    }

    fn total(&self) -> Duration {
        self.total
            .saturating_add(self.since.map_or(Duration::ZERO, |since| since.elapsed()))
    }
}

#[derive(Default)]
pub(super) struct Stats {
    pub(super) effort: Option<Effort>,
    pub(super) tokens: Option<u64>,
    first: Option<Cache>,
    retry: Option<Cache>,
    pub(super) retries: u32,
    pub(super) failed: u32,
    pub(super) wait: Duration,
    request: Option<Instant>,
    content: Option<Instant>,
    pub(super) model_time: Option<Duration>,
}

pub(super) struct Reading<'a> {
    pub(super) model: &'a str,
    pub(super) steps: usize,
    pub(super) work: Duration,
    pub(super) queue: Duration,
    pub(super) stats: &'a Stats,
    pub(super) arrival: Option<Duration>,
    pub(super) prepare: Option<Duration>,
    pub(super) first_token: Option<Duration>,
    pub(super) tools: Duration,
    pub(super) total: Option<Duration>,
    pub(super) bill: Bill,
}

impl Reading<'_> {
    pub(super) fn sample<T>(read: impl FnOnce(&Reading<'_>) -> T) -> T {
        read(&Reading {
            model: "model-a",
            steps: 2,
            work: Duration::from_secs(10),
            queue: Duration::from_secs(180),
            stats: &Stats {
                effort: Some(Effort::High),
                tokens: Some(1234),
                first: Some(Cache::Hit),
                retry: Some(Cache::Miss),
                retries: 1,
                failed: 1,
                wait: Duration::from_secs(2),
                model_time: Some(Duration::from_millis(6500)),
                ..Stats::default()
            },
            arrival: Some(Duration::from_millis(400)),
            prepare: Some(Duration::from_millis(1200)),
            first_token: Some(Duration::from_millis(2100)),
            tools: Duration::from_secs(2),
            total: Some(Duration::from_millis(190_400)),
            bill: Bill::sample(),
        })
    }
}

impl Stats {
    pub(super) fn was_hot(&self) -> Option<bool> {
        match self.first? {
            Cache::Hit => Some(true),
            Cache::Miss => Some(false),
            Cache::Unknown => None,
        }
    }

    pub(super) fn cache(&self) -> String {
        let first = self.first.unwrap_or(Cache::Unknown).symbol();
        match self.retry {
            Some(cache) => format!("{first} (retry {})", cache.symbol()),
            None => first.to_owned(),
        }
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Cache {
    Hit,
    Unknown,
    Miss,
}

impl Cache {
    fn symbol(self) -> &'static str {
        match self {
            Self::Hit => "🔥",
            Self::Miss => "☃️",
            Self::Unknown => "?",
        }
    }
}

impl Meter {
    pub(super) fn new(footer: CustomFooter) -> Self {
        Self {
            footer,
            stats: Stats::default(),
            tools: ToolClock::default(),
        }
    }

    pub(super) fn observe(&mut self, event: &ProgressEvent) {
        self.tools.observe(event);
    }

    pub(super) fn tools_done(&mut self) {
        self.tools.batch = false;
        self.tools.settle();
    }

    pub(super) fn listened(&mut self, outcome: AttemptOutcome, timing: AttemptTiming) {
        self.footer.tally.call(outcome, timing);
        self.model_time(timing.duration);
    }

    pub(super) fn model_time(&mut self, duration: Duration) {
        let total = self.stats.model_time.get_or_insert_default();
        *total = total.saturating_add(duration);
    }

    pub(super) fn attempt(
        &mut self,
        outcome: AttemptOutcome,
        timing: AttemptTiming,
        wait: Option<Duration>,
        effort: Option<Effort>,
    ) {
        self.footer.tally.call(outcome, timing);
        self.model_time(timing.duration);
        let stats = &mut self.stats;
        stats.request = stats.request.or(timing.request_started);
        stats.content = stats.content.or(timing.first_content);
        let usage = match outcome {
            AttemptOutcome::Succeeded(usage) | AttemptOutcome::Cancelled(usage) => usage,
            AttemptOutcome::Failed(usage) => {
                stats.failed = stats.failed.saturating_add(1);
                usage
            }
        };
        let cache = match usage.and_then(|u| u.cached_input_tokens) {
            Some(0) => Cache::Miss,
            Some(_) => Cache::Hit,
            None => Cache::Unknown,
        };
        let tokens = usage.and_then(super::cost::tokens);
        stats.effort = effort;
        stats.tokens = if stats.first.is_none() {
            stats.first = Some(cache);
            tokens
        } else {
            stats
                .tokens
                .zip(tokens)
                .and_then(|(sum, n)| sum.checked_add(n))
        };
        if let Some(wait) = wait {
            stats.retries = stats.retries.saturating_add(1);
            stats.wait = stats.wait.saturating_add(wait);
            stats.retry = Some(stats.retry.map_or(cache, |prior| prior.max(cache)));
        }
    }

    pub(super) fn finish(
        self,
        models: &[String],
        steps: usize,
        elapsed: Duration,
    ) -> Option<Footer> {
        let Self {
            footer:
                CustomFooter {
                    fields,
                    template,
                    timing,
                    tally,
                },
            stats,
            tools,
        } = self;
        let names = models.join(" + ");
        let names = names.trim();
        let reading = |model| Reading {
            model,
            steps,
            work: timing.started.elapsed(),
            queue: timing.queue,
            stats: &stats,
            arrival: timing.arrival.map(|arrival| arrival.took),
            prepare: stats
                .request
                .map(|request| request.saturating_duration_since(timing.started)),
            first_token: stats
                .content
                .zip(stats.request)
                .map(|(content, request)| content.saturating_duration_since(request)),
            tools: tools.total(),
            total: timing.arrival.map(|arrival| arrival.elapsed()),
            bill: tally.bill(),
        };
        if let Some(template) = template.and_then(|slot| slot.current()) {
            match template.render(&reading(if names.is_empty() { "?" } else { names })) {
                Ok(line) => return (!line.is_empty()).then_some(Footer::Custom(line)),
                Err(error) => dekopon_core::warn_event!(
                    event: "footer_template_failed",
                    class: error.category(),
                    error: &error
                ),
            }
        }
        let Some(fields) = fields else {
            return Some(Footer::new(models, steps, elapsed));
        };
        let line = fields.render(&reading(names));
        let line = if names.is_empty()
            || line.contains(['\n', '\r'])
            || !crate::transport::slack::fits_trailer(&line)
        {
            fields.render(&reading("?"))
        } else {
            line
        };
        (!line.is_empty()).then_some(Footer::Custom(line))
    }
}

fn seconds(elapsed: Duration) -> u64 {
    elapsed
        .as_secs()
        .saturating_add(u64::from(elapsed.subsec_nanos() >= 500_000_000))
}

impl FooterFields {
    pub(crate) fn preview(&self) -> String {
        Reading::sample(|line| self.render(line))
    }

    fn render(&self, line: &Reading<'_>) -> String {
        let stats = line.stats;
        self.0
            .iter()
            .filter_map(|field| {
                Some(match field {
                    Field::Model => line.model.to_owned(),
                    Field::Effort => format!("effort {}", stats.effort.map_or("?", Effort::label)),
                    Field::Steps => return super::step_count(line.steps),
                    Field::Tokens => format!(
                        "{} tokens",
                        stats
                            .tokens
                            .map_or_else(|| "?".to_owned(), |n| n.to_string())
                    ),
                    Field::WorkTime => format!("{} s", seconds(line.work)),
                    Field::QueueWait => format!("queue {} s", seconds(line.queue)),
                    Field::Retries => format!("retries {}", stats.retries),
                    Field::FailedAttempts => format!("failed {}", stats.failed),
                    Field::RetryWait => format!("retry wait {} s", seconds(stats.wait)),
                    Field::Cache => stats.cache(),
                    Field::Cost => return line.bill.print(),
                })
            })
            .collect::<Vec<_>>()
            .join(" · ")
    }

    pub(super) fn standard(models: &[String], steps: usize, elapsed: Duration) -> String {
        Self::default().render(&Reading {
            model: &models.join(" + "),
            steps,
            work: elapsed,
            queue: Duration::ZERO,
            stats: &Stats::default(),
            arrival: None,
            prepare: None,
            first_token: None,
            tools: Duration::ZERO,
            total: None,
            bill: Bill::default(),
        })
    }
}
