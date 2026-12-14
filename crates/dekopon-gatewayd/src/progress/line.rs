use std::time::Duration;

use dekopon_model::{inference::AttemptOutcome, openrouter::settings::Effort};
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use tokio::time::Instant;

use super::Footer;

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
}

impl TurnTiming {
    pub(crate) fn start(admitted: Instant) -> Self {
        let started = Instant::now();
        Self {
            started,
            queue: started.duration_since(admitted),
        }
    }
}

pub(super) struct CustomFooter {
    fields: FooterFields,
    timing: TurnTiming,
    stats: Stats,
}

#[derive(Default)]
struct Stats {
    effort: Option<Effort>,
    tokens: Option<u64>,
    first: Option<Cache>,
    retry: Option<Cache>,
    retries: u32,
    failed: u32,
    wait: Duration,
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

impl CustomFooter {
    pub(super) fn new(fields: FooterFields, timing: TurnTiming) -> Self {
        Self {
            fields,
            timing,
            stats: Stats::default(),
        }
    }

    pub(super) fn attempt(
        &mut self,
        outcome: AttemptOutcome,
        wait: Option<Duration>,
        effort: Option<Effort>,
    ) {
        let stats = &mut self.stats;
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
        let tokens = usage.and_then(|u| {
            u.total_tokens
                .or_else(|| u.input_tokens?.checked_add(u.output_tokens?))
        });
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

    pub(super) fn finish(self, models: &[String], turns: u32) -> Footer {
        let work = self.timing.started.elapsed();
        let render = |model| {
            self.fields
                .render(model, turns, work, self.timing.queue, &self.stats)
        };
        let names = models.join(" + ");
        let line = render(names.trim());
        Footer::Custom(
            if names.trim().is_empty()
                || line.contains(['\n', '\r'])
                || !crate::transport::slack::fits_trailer(&line)
            {
                render("?")
            } else {
                line
            },
        )
    }
}

fn seconds(elapsed: Duration) -> u64 {
    elapsed
        .as_secs()
        .saturating_add(u64::from(elapsed.subsec_nanos() >= 500_000_000))
}

impl FooterFields {
    pub(crate) fn preview(&self) -> String {
        self.render(
            "model-a",
            2,
            Duration::from_secs(10),
            Duration::from_secs(180),
            &Stats {
                effort: Some(Effort::High),
                tokens: Some(1234),
                first: Some(Cache::Hit),
                retry: Some(Cache::Miss),
                retries: 1,
                failed: 1,
                wait: Duration::from_secs(2),
            },
        )
    }

    fn render(
        &self,
        model: &str,
        turns: u32,
        work: Duration,
        queue: Duration,
        stats: &Stats,
    ) -> String {
        self.0
            .iter()
            .map(|field| match field {
                Field::Model => model.to_owned(),
                Field::Effort => format!("effort {}", stats.effort.map_or("?", Effort::label)),
                Field::Steps => format!("{turns} {}", if turns == 1 { "step" } else { "steps" }),
                Field::Tokens => format!(
                    "{} tokens",
                    stats
                        .tokens
                        .map_or_else(|| "?".to_owned(), |n| n.to_string())
                ),
                Field::WorkTime => format!("{} s", seconds(work)),
                Field::QueueWait => format!("queue {} s", seconds(queue)),
                Field::Retries => format!("retries {}", stats.retries),
                Field::FailedAttempts => format!("failed {}", stats.failed),
                Field::RetryWait => format!("retry wait {} s", seconds(stats.wait)),
                Field::Cache => {
                    let first = stats.first.unwrap_or(Cache::Unknown).symbol();
                    match stats.retry {
                        Some(cache) => format!("{first} (retry {})", cache.symbol()),
                        None => first.to_owned(),
                    }
                }
            })
            .collect::<Vec<_>>()
            .join(" · ")
    }

    pub(super) fn standard(models: &[String], turns: u32, elapsed: Duration) -> String {
        Self::default().render(
            &models.join(" + "),
            turns,
            elapsed,
            Duration::ZERO,
            &Stats::default(),
        )
    }
}
