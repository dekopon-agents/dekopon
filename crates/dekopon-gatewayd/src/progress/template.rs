use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, LazyLock},
    time::Duration,
};

use dekopon_broker_protocol::ChatTransportKind;
use dekopon_concurrency::Mutex;
use minijinja::{
    Environment, Value,
    machinery::{Token, tokenize},
    syntax::SyntaxConfig,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::{footer::DISCORD_MARK, line::Reading};

struct Variable {
    name: &'static str,
    means: &'static str,
    read: fn(&Reading<'_>) -> Value,
}

const VARIABLES: &[Variable] = &[
    Variable {
        name: "model",
        means: "model that answered",
        read: |line| Value::from(line.model),
    },
    Variable {
        name: "effort",
        means: "its reasoning effort",
        read: |line| optional(line.stats.effort.map(dekopon_core::Effort::label)),
    },
    Variable {
        name: "steps",
        means: "model steps",
        read: |line| Value::from(line.steps),
    },
    Variable {
        name: "tokens",
        means: "tokens used",
        read: |line| optional(line.stats.tokens),
    },
    Variable {
        name: "work_time",
        means: "start of work to the line",
        read: |line| seconds(line.work),
    },
    Variable {
        name: "queue_wait",
        means: "wait before work started",
        read: |line| seconds(line.queue),
    },
    Variable {
        name: "retries",
        means: "model retries",
        read: |line| Value::from(line.stats.retries),
    },
    Variable {
        name: "failed_attempts",
        means: "failed model calls",
        read: |line| Value::from(line.stats.failed),
    },
    Variable {
        name: "retry_wait",
        means: "wait between retries",
        read: |line| seconds(line.stats.wait),
    },
    Variable {
        name: "cache",
        means: "🔥 hit, ☃️ miss or ? unknown on the first model call, then any retry's",
        read: |line| Value::from(line.stats.cache()),
    },
    Variable {
        name: "arrival",
        means: "chat service's timestamp to the gateway receiving the message",
        read: |line| measured(line.arrival),
    },
    Variable {
        name: "prepare",
        means: "start of work to the first byte of the first model request",
        read: |line| measured(line.prepare),
    },
    Variable {
        name: "first_token",
        means: "that byte to the first content the model sent, if it streams",
        read: |line| measured(line.first_token),
    },
    Variable {
        name: "model_time",
        means: "all model calls added up, subagents included, without retry_wait",
        read: |line| measured(line.stats.model_time),
    },
    Variable {
        name: "tool_time",
        means: "time with any tool running, subagents included",
        read: |line| seconds(line.tools),
    },
    Variable {
        name: "total",
        means: "chat service's timestamp to the line",
        read: |line| measured(line.total),
    },
    Variable {
        name: "cost",
        means: "dollars for all model calls that have a price, finished subagents included",
        read: |line| optional(line.bill.total.dollars()),
    },
    Variable {
        name: "helper_cost",
        means: "the finished subagents' part of cost",
        read: |line| optional(line.bill.helpers.dollars()),
    },
];

const EXAMPLE: &str = "{% if first_token > 5 %}🐌{% else %}⚡{% endif %} {{ first_token|default('?') }} s to first token · {{ cache }}";
const EXAMPLE_SAMPLE: &str = "⚡ 2.1 s to first token · 🔥 (retry ☃️)";
const FILTERS: &[&str] = &[
    "abs",
    "capitalize",
    "d",
    "default",
    "float",
    "format",
    "int",
    "lower",
    "replace",
    "round",
    "title",
    "trim",
    "upper",
];
const TESTS: &[&str] = &["defined", "endingwith", "startingwith", "undefined"];

const SYNTAX: &str = "Jinja with {{ }}, {% if %}, {% elif %}, {% else %}, comparisons, arithmetic and scalar filters such as round and default. No loops, set or lists. Prints one plain-text line, or none when empty. Times are seconds. A value nobody measured is undefined, not 0: test it with `is defined` or print it with |default('?'). If the template fails on real values, the usual line shows.";

static ENGINE: LazyLock<Environment<'static>> = LazyLock::new(|| {
    // One fuel pays for one instruction or 64 bytes, and is checked before an allocation.
    const FUEL: u64 = 10_000;
    let mut engine = Environment::new();
    engine.set_fuel(Some(FUEL));
    engine
});

fn optional<T: Into<Value>>(value: Option<T>) -> Value {
    value.map_or(Value::UNDEFINED, Into::into)
}

fn measured(elapsed: Option<Duration>) -> Value {
    elapsed.map_or(Value::UNDEFINED, seconds)
}

fn seconds(elapsed: Duration) -> Value {
    // The traces record whole milliseconds.
    let whole = Duration::from_millis(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX));
    Value::from(whole.as_secs_f64())
}

#[derive(Debug, Error)]
pub(crate) enum TemplateError {
    #[error("the template is {0} bytes; the limit is {MAX_SOURCE_BYTES}")]
    SourceTooLong(usize),
    #[error("{{% {0} %}} is not supported; use if, elif, else and endif")]
    Block(String),
    #[error("lists and maps are not supported")]
    Collection,
    #[error("unknown filter {0}; use {names}", names = FILTERS.join(", "))]
    Filter(String),
    #[error("unknown test {0}; use {names}", names = TESTS.join(", "))]
    Test(String),
    #[error("{0}")]
    Engine(#[from] minijinja::Error),
    #[error("unknown variable {}; use {}", .0.join(", "), names().join(", "))]
    Unknown(Vec<String>),
    #[error("the line is {0} bytes, over what fits under an answer; print less")]
    TooLong(usize),
}

impl TemplateError {
    pub(super) const fn category(&self) -> &'static str {
        match self {
            Self::SourceTooLong(_) => "source-too-long",
            Self::Block(_) => "unsupported-block",
            Self::Collection => "collection",
            Self::Filter(_) => "unknown-filter",
            Self::Test(_) => "unknown-test",
            Self::Engine(_) => "engine",
            Self::Unknown(_) => "unknown-variable",
            Self::TooLong(_) => "too-long",
        }
    }
}

// The parser and evaluator recurse once per chained operator, about 1 KiB of stack for each
// source byte in a debug build.
const MAX_SOURCE_BYTES: usize = 1024;

// Fuel does not count copying, comparing or printing lists, so without this a few nested ones
// take unbounded time and memory.
fn refuse_unbounded(source: &str) -> Result<(), TemplateError> {
    enum Expect {
        Block,
        Filter,
        Test,
        Any,
    }
    let known = |table: &[&str], name: &str| table.contains(&name);
    let mut expect = Expect::Any;
    let mut callable = false;
    let mut calls = Vec::new();
    for token in tokenize(source, false, SyntaxConfig::default()) {
        let (token, _) = token?;
        let mut names_callable = false;
        expect = match (expect, token) {
            (Expect::Block, Token::Ident("if" | "elif" | "else" | "endif")) => Expect::Any,
            (Expect::Block, Token::Ident(name)) => {
                return Err(TemplateError::Block(name.to_owned()));
            }
            (Expect::Filter, Token::Ident(name)) if known(FILTERS, name) => {
                names_callable = true;
                Expect::Any
            }
            (Expect::Filter, Token::Ident(name)) => {
                return Err(TemplateError::Filter(name.to_owned()));
            }
            (Expect::Test, Token::Ident("not")) => Expect::Test,
            (Expect::Test, Token::Ident(name)) if known(TESTS, name) => {
                names_callable = true;
                Expect::Any
            }
            (Expect::Test, Token::Ident(name)) => {
                return Err(TemplateError::Test(name.to_owned()));
            }
            (_, Token::BlockStart) => Expect::Block,
            (_, Token::Pipe) => Expect::Filter,
            (_, Token::Ident("is")) => Expect::Test,
            (_, Token::BracketOpen | Token::BraceOpen) => return Err(TemplateError::Collection),
            (_, Token::ParenOpen) => {
                calls.push(callable);
                Expect::Any
            }
            (_, Token::ParenClose) => {
                calls.pop();
                Expect::Any
            }
            (_, Token::Comma) if calls.last() != Some(&true) => {
                return Err(TemplateError::Collection);
            }
            (_, _) => Expect::Any,
        };
        callable = names_callable;
    }
    Ok(())
}

fn names() -> Vec<&'static str> {
    VARIABLES.iter().map(|variable| variable.name).collect()
}

#[derive(Clone, Debug, Deserialize, JsonSchema)]
#[serde(try_from = "String")]
#[schemars(with = "String")]
pub(crate) struct FooterTemplate {
    source: String,
    sample: String,
}

impl TryFrom<String> for FooterTemplate {
    type Error = TemplateError;

    fn try_from(source: String) -> Result<Self, Self::Error> {
        if source.len() > MAX_SOURCE_BYTES {
            return Err(TemplateError::SourceTooLong(source.len()));
        }
        refuse_unbounded(&source)?;
        let mut unknown: Vec<_> = ENGINE
            .template_from_str(&source)?
            .undeclared_variables(false)
            .into_iter()
            .filter(|name| !names().contains(&name.as_str()))
            .collect();
        if !unknown.is_empty() {
            unknown.sort_unstable();
            return Err(TemplateError::Unknown(unknown));
        }
        let sample = Reading::sample(|line| print(&source, line))?;
        Ok(Self { source, sample })
    }
}

impl FooterTemplate {
    pub(super) fn render(&self, line: &Reading<'_>) -> Result<String, TemplateError> {
        print(&self.source, line)
    }
}

fn print(source: &str, line: &Reading<'_>) -> Result<String, TemplateError> {
    let values: BTreeMap<_, _> = VARIABLES
        .iter()
        .map(|variable| (variable.name, (variable.read)(line)))
        .collect();
    let printed = ENGINE.template_from_str(source)?.render(values)?;
    let line = printed
        .split(|c: char| c.is_whitespace() || c.is_control() || c == DISCORD_MARK)
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if crate::transport::slack::fits_trailer(&line) {
        Ok(line)
    } else {
        Err(TemplateError::TooLong(line.len()))
    }
}

pub(crate) const fn takes_template(transport: ChatTransportKind) -> bool {
    match transport {
        ChatTransportKind::Slack | ChatTransportKind::Discord => true,
        ChatTransportKind::Fauxlack
        | ChatTransportKind::Telegram
        | ChatTransportKind::Whatsapp
        | ChatTransportKind::Github
        | ChatTransportKind::Local => false,
    }
}

struct Held {
    template: FooterTemplate,
    used: u64,
}

#[derive(Default)]
struct HeldAll {
    clock: u64,
    by_conversation: HashMap<String, Held>,
}

pub(crate) struct FooterTemplates {
    capacity: usize,
    held: Mutex<HeldAll>,
}

impl FooterTemplates {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            held: Mutex::new("progress.footer_templates", HeldAll::default()),
        }
    }

    pub(crate) fn get(&self, conversation: &str) -> Option<FooterTemplate> {
        let mut held = self.held.lock();
        held.clock += 1;
        let now = held.clock;
        let entry = held.by_conversation.get_mut(conversation)?;
        entry.used = now;
        Some(entry.template.clone())
    }

    pub(crate) fn set(&self, conversation: String, template: FooterTemplate) {
        let mut held = self.held.lock();
        held.clock += 1;
        let used = held.clock;
        held.by_conversation
            .insert(conversation, Held { template, used });
        if held.by_conversation.len() > self.capacity
            && let Some(oldest) = held
                .by_conversation
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(conversation, _)| conversation.clone())
        {
            held.by_conversation.remove(&oldest);
        }
    }

    pub(crate) fn clear(&self, conversation: &str) {
        self.held.lock().by_conversation.remove(conversation);
    }
}

pub(crate) struct TemplateSlot {
    pub(crate) templates: Arc<FooterTemplates>,
    pub(crate) conversation: String,
}

impl TemplateSlot {
    pub(super) fn current(&self) -> Option<FooterTemplate> {
        self.templates.get(&self.conversation)
    }
}

#[derive(Debug, JsonSchema, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TemplateView {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(description = "The template set for this conversation, absent when there is none.")]
    template: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(description = "A template to start from, shown while none is set.")]
    example: Option<&'static str>,
    #[schemars(description = "What the template, or else the example, prints for made-up values.")]
    sample: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    syntax: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(description = "Each variable and what it means.")]
    variables: Option<BTreeMap<&'static str, &'static str>>,
}

impl TemplateView {
    pub(crate) fn new(template: Option<FooterTemplate>) -> Self {
        let (template, example, sample) = match template {
            Some(FooterTemplate { source, sample }) => (Some(source), None, sample),
            None => (None, Some(EXAMPLE), EXAMPLE_SAMPLE.to_owned()),
        };
        Self {
            template,
            example,
            sample,
            syntax: None,
            variables: None,
        }
    }

    pub(crate) fn explained(self) -> Self {
        Self {
            syntax: Some(SYNTAX),
            variables: Some(
                VARIABLES
                    .iter()
                    .map(|variable| (variable.name, variable.means))
                    .collect(),
            ),
            ..self
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn template(source: &str) -> Result<FooterTemplate, TemplateError> {
        FooterTemplate::try_from(source.to_owned())
    }

    #[test]
    fn the_example_prints_its_sample() {
        assert_eq!(template(EXAMPLE).unwrap().sample, EXAMPLE_SAMPLE);
    }

    #[test]
    fn every_variable_reads_its_own_value_and_an_unmeasured_one_is_not_zero() {
        let all = VARIABLES
            .iter()
            .map(|variable| format!("{0}={{{{ {0} }}}}", variable.name))
            .collect::<Vec<_>>()
            .join(";");
        assert_eq!(
            template(&all).unwrap().sample,
            "model=model-a;effort=high;steps=2;tokens=1234;work_time=10.0;queue_wait=180.0;retries=1;\
             failed_attempts=1;retry_wait=2.0;cache=🔥 (retry ☃️);arrival=0.4;prepare=1.2;\
             first_token=2.1;model_time=6.5;tool_time=2.0;total=190.4;cost=0.12;helper_cost=0.09"
        );
        let measured = template(
            "{% if first_token is defined %}{{ first_token }}{% else %}?{% endif %} {{ tool_time }} {{ total|default('?') }} {{ first_token > 5 }} {{ cost|default('?') }}",
        )
        .unwrap();
        let unmeasured = Reading::sample(|line| {
            measured.render(&Reading {
                model: line.model,
                steps: line.steps,
                work: line.work,
                queue: line.queue,
                stats: line.stats,
                arrival: None,
                prepare: None,
                first_token: None,
                tools: Duration::ZERO,
                total: None,
                bill: Default::default(),
            })
        });
        assert_eq!(unmeasured.unwrap(), "? 0.0 ? False ?");
    }

    #[test]
    fn a_bad_template_is_refused_with_every_unknown_name() {
        assert!(matches!(
            template("{{ frist_token }} {% if totl > 1 %}{{ range }}{% endif %}"),
            Err(TemplateError::Unknown(names)) if names == ["frist_token", "range", "totl"]
        ));
        for bad in [
            "{% if steps %}",
            "{{ steps",
            "{{ steps + 'x' - 1 }}",
            "{{ steps(1) }}",
        ] {
            assert!(
                matches!(template(bad), Err(TemplateError::Engine(_))),
                "{bad}"
            );
        }
        for bad in [
            "set x = 1",
            "for x in steps",
            "include 'x'",
            "macro x()",
            "with x = 1",
        ] {
            assert!(
                matches!(
                    template(&format!("{{% {bad} %}}")),
                    Err(TemplateError::Block(_))
                ),
                "{bad}"
            );
        }
        assert!(matches!(
            template("{% if steps > 99 %}{{ total|rund(1) }}{% endif %}"),
            Err(TemplateError::Filter(name)) if name == "rund"
        ));
        assert!(matches!(
            template("{% if total is not know %}{% endif %}"),
            Err(TemplateError::Test(name)) if name == "know"
        ));
        assert!(matches!(
            template("{{ 'long ' * 300 }}"),
            Err(TemplateError::TooLong(_))
        ));
        assert!(matches!(
            template(&"x".repeat(MAX_SOURCE_BYTES + 1)),
            Err(TemplateError::SourceTooLong(_))
        ));
    }

    #[test]
    fn filters_tests_and_arithmetic_on_plain_values_work() {
        for (source, line) in [
            ("{{ (total / 60)|round(1) }} min", "3.2 min"),
            ("{{ '%.2f'|format(first_token) }}", "2.10"),
            ("{{ model|replace('model-', '')|upper }}", "A"),
            (
                "{% if model is startingwith('model') and not (steps > 3) %}ok{% endif %}",
                "ok",
            ),
            (
                "{% if arrival is not defined %}x{% elif arrival < 1 %}fast{% else %}y{% endif %}",
                "fast",
            ),
            (
                "{{ 'slow' if total > 60 else 'ok' }}, [a] {# note #}{% raw %}{x, y}{% endraw %}",
                "slow, [a] {x, y}",
            ),
        ] {
            assert_eq!(template(source).unwrap().sample, line, "{source}");
        }
    }

    #[test]
    fn a_list_or_map_is_refused_however_it_is_spelled() {
        for hostile in [
            "{{ [1] * 99999999 }}",
            "{{ {'a': 1} }}",
            "{{ (1, 1) }}",
            "{{ 1, 1 }}",
            "{% if (1, 1) %}{% endif %}",
            "{% if not (1, 1) %}{% endif %}",
            "{{ steps in (1, 2) }}",
            "{{ steps|default((1, 1)) }}",
            "{{ model[0] }}",
        ] {
            assert!(
                matches!(template(hostile), Err(TemplateError::Collection)),
                "{hostile}"
            );
        }
    }

    #[test]
    fn a_line_is_one_trimmed_row_without_the_discord_mark() {
        assert_eq!(
            template("  a\n\r\t b\u{2063}c\u{2028}\u{7}d  ")
                .unwrap()
                .sample,
            "a b c d"
        );
        assert_eq!(
            template("{% if steps > 9 %}x{% endif %}").unwrap().sample,
            ""
        );
    }

    #[test]
    fn building_a_huge_string_runs_out_of_fuel() {
        for hostile in [
            "{{ 'x' * 9999999 }}",
            "{{ ('x' * 9000)|replace('x', 'y' * 9000) }}",
            "{{ '%0999999999d'|format(1) }}",
        ] {
            assert!(
                matches!(
                    template(hostile),
                    Err(TemplateError::Engine(error)) if error.kind() == minijinja::ErrorKind::OutOfFuel
                ),
                "{hostile}"
            );
        }
    }

    #[test]
    fn the_longest_chain_of_any_operator_fits_a_two_mebibyte_stack() {
        let fill = |head: &str, unit: &str, tail: &str| {
            let count = (MAX_SOURCE_BYTES - head.len() - tail.len()) / unit.len();
            format!("{head}{}{tail}", unit.repeat(count))
        };
        let longest = [
            fill("{{ 1", "+1", " }}"),
            fill("{{ steps", "+1", " }}"),
            fill("{{ steps", "~1", " }}"),
            fill("{{ steps", "**1", " }}"),
            fill("{{ steps", "|int", " }}"),
            fill("{{ steps", ".a", " }}"),
            fill("{{ steps", "()", " }}"),
            fill("{{ ", "-", "1 }}"),
            fill("{{ ", "not ", "1 }}"),
            fill("{{ ", "(", "1 }}"),
            fill("{{ steps", " or 1", " }}"),
            fill("{{ 1", " if 1 else 1", " }}"),
            fill("{% if steps %}", "{%elif 1%}", "{% endif %}"),
            fill("", "{%if 1%}", ""),
        ];
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || longest.map(|source| template(&source).is_ok()))
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn a_full_store_forgets_the_conversation_used_longest_ago() {
        let templates = FooterTemplates::new(2);
        for name in ["a", "b"] {
            templates.set(name.to_owned(), template(name).unwrap());
        }
        assert!(templates.get("a").is_some());
        templates.set("c".to_owned(), template("c").unwrap());
        assert!(templates.get("b").is_none());
        assert!(templates.get("a").is_some());
        templates.clear("a");
        assert!(templates.get("a").is_none());
    }
}
