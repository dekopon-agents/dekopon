use super::ConfigProblem;
use dekopon_core::{
    MAX_SPOOLED_OUTPUT_BYTES,
    tool_output::{DEFAULT_NAME, Form, Strategy, Unit, builtins},
};
use serde::Deserialize;
use serde_yaml::Value;
use std::{collections::BTreeMap, sync::Arc};
use thiserror::Error;

#[derive(Clone, Default, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Config {
    default: Option<String>,
    #[serde(deserialize_with = "super::unique_map")]
    strategies: BTreeMap<String, Value>,
}

#[derive(Debug, Error)]
pub enum Problem {
    #[error("unknown strategy, choose from {0}")]
    Unknown(String),
    #[error("a built-in name cannot be redefined")]
    Builtin,
    #[error("from must name a built-in strategy")]
    Parent,
    #[error("expected a strategy name")]
    Missing,
    #[error("{0}")]
    Decode(#[from] serde_yaml::Error),
    #[error("unknown field in conditional text, expected whole or otherwise")]
    FormField,
    #[error("at least one unit is required")]
    Empty,
    #[error("amount must be positive")]
    Zero,
    #[error("amount exceeds the {MAX_SPOOLED_OUTPUT_BYTES} byte ceiling")]
    Ceiling,
    #[error("unit is absent from budget")]
    Unit,
    #[error("head plus tail exceeds budget")]
    Sum,
    #[error("elision needs both head and tail")]
    Elision,
    #[error("longLine requires wholeLines")]
    LongLine,
    #[error(transparent)]
    Template(dekopon_shell::TemplateError),
    #[error(
        "expanded text and receipt do not fit a {} byte job notice",
        crate::transport::MAX_INBOUND_TEXT_BYTES
    )]
    Notice,
    #[error("use limits.toolOutput instead")]
    Retired,
}

struct Check<'a> {
    name: &'a str,
    route: Option<usize>,
    problems: &'a mut Vec<ConfigProblem>,
}

impl Check<'_> {
    fn error(&mut self, field: &str, problem: Problem) {
        self.problems.push(ConfigProblem::ToolOutput {
            strategy: self.name.to_owned(),
            route: self.route,
            field: field.to_owned(),
            problem,
        });
    }

    fn resolve(&mut self, mut value: Value, base: Option<&Strategy>) -> Option<Strategy> {
        if let Some(base) = base {
            let mut original = match serde_yaml::to_value(base) {
                Ok(value) => value,
                Err(error) => {
                    self.error("strategy", Problem::Decode(error));
                    return None;
                }
            };
            if let (Some(fields), Some(overrides)) =
                (original.as_mapping_mut(), value.as_mapping_mut())
            {
                if let (Some(text), Some(changes)) = (
                    fields.get_mut("text").and_then(Value::as_mapping_mut),
                    overrides.get("text").and_then(Value::as_mapping),
                ) {
                    text.extend(changes.clone());
                    overrides.remove("text");
                }
                fields.extend(std::mem::take(overrides));
                value = original;
            }
        }
        if let Some(text) = value.get_mut("text").and_then(Value::as_mapping_mut) {
            text.retain(|key, entry| {
                let Some(field) = key.as_str() else {
                    return true;
                };
                if let Some(variants) = entry.as_mapping_mut() {
                    variants.retain(|key, _| match key.as_str() {
                        Some("whole" | "otherwise") | None => true,
                        Some(unknown) => {
                            self.error(&format!("text.{field}.{unknown}"), Problem::FormField);
                            false
                        }
                    });
                }
                if let Err(error) = serde_yaml::from_value::<Option<Form>>(entry.clone()) {
                    self.error(&format!("text.{field}"), Problem::Decode(error));
                    return false;
                }
                true
            });
        }
        let strategy = match serde_yaml::from_value::<Strategy>(value) {
            Ok(strategy) => strategy,
            Err(error) => {
                self.error("strategy", Problem::Decode(error));
                return None;
            }
        };
        self.validate(&strategy);
        Some(strategy)
    }

    fn validate(&mut self, strategy: &Strategy) {
        let budget = &strategy.budget;
        let keep = &strategy.keep;
        if budget.is_empty() {
            self.error("budget", Problem::Empty);
        }
        for (field, limits) in [
            ("budget", budget),
            ("keep.head", &keep.head),
            ("keep.tail", &keep.tail),
        ] {
            for (&unit, &amount) in limits {
                let key = format!("{field}.{}", unit.name());
                if amount == 0 {
                    self.error(&key, Problem::Zero);
                }
                if unit
                    .byte_width()
                    .is_some_and(|width| amount > MAX_SPOOLED_OUTPUT_BYTES / width)
                {
                    self.error(&key, Problem::Ceiling);
                }
                if !budget.contains_key(&unit) {
                    self.error(&key, Problem::Unit);
                }
            }
        }
        for (&unit, &limit) in budget {
            let head = keep.head.get(&unit).copied().unwrap_or_default();
            let tail = keep.tail.get(&unit).copied().unwrap_or_default();
            if head.checked_add(tail).is_none_or(|sum| sum > limit) {
                self.error(&format!("keep.{}", unit.name()), Problem::Sum);
            }
        }
        let text = &strategy.text;
        if text.elision.is_some() && (keep.head.is_empty() || keep.tail.is_empty()) {
            self.error("text.elision", Problem::Elision);
        }
        if text.long_line.is_some() && !strategy.whole_lines {
            self.error("text.longLine", Problem::LongLine);
        }
        let path = format!("spool/{}", crate::spools::spool_id(u128::MAX));
        let limit = budget.get(&Unit::Bytes).copied();
        let room = crate::jobs::notice_text_room();
        let mut width = |field: &str, form: &Option<Form>, labels: Option<[usize; 2]>| {
            let mut measure = |template: &str, path, nested| match dekopon_shell::template_width(
                template, path, nested, limit,
            ) {
                Ok(width) => width,
                Err(error) => {
                    self.error(field, Problem::Template(error));
                    0
                }
            };
            let whole_label = labels.map(|v| v[0]);
            let other_label = labels.map(|v| v[1]);
            match form {
                None => [0; 2],
                Some(Form::Always(s)) if whole_label == other_label => {
                    [measure(s, None, other_label); 2]
                }
                Some(Form::Always(s)) => {
                    [measure(s, None, whole_label), measure(s, None, other_label)]
                }
                Some(Form::Conditional { whole, otherwise }) => [
                    measure(whole, Some(path.len()), whole_label),
                    measure(otherwise, None, other_label),
                ],
            }
        };
        let label = width("text.bytesBound", &text.bytes_bound, None);
        let nested = Some(if limit.is_some() { label } else { [0; 2] });
        let header = width("text.header", &text.header, nested);
        let marker = width("text.elision", &text.elision, nested);
        let footer = width("text.footer", &text.footer, nested);
        let long = width("text.longLine", &text.long_line, nested);
        for i in 0..2 {
            let total = header[i]
                .saturating_add(marker[i])
                .saturating_add(footer[i].max(long[i]))
                .saturating_add(2);
            if total > room {
                for (field, n) in [
                    ("text.header", header[i]),
                    ("text.elision", marker[i]),
                    ("text.footer", footer[i]),
                    ("text.longLine", long[i]),
                    ("text.bytesBound", label[i]),
                ] {
                    if n > 0 {
                        self.error(field, Problem::Notice);
                    }
                }
                break;
            }
        }
    }
}

pub(super) struct Strategies {
    default: String,
    named: BTreeMap<String, Arc<Strategy>>,
}

impl Config {
    pub(super) fn resolve(self, problems: &mut Vec<ConfigProblem>) -> Strategies {
        let builtin = builtins();
        let mut named: BTreeMap<_, _> = builtin
            .iter()
            .map(|(k, v)| (k.to_string(), Arc::new(v.clone())))
            .collect();
        for (name, mut value) in self.strategies {
            let mut check = Check {
                name: &name,
                route: None,
                problems,
            };
            if builtin.contains_key(name.as_str()) {
                check.error("strategies", Problem::Builtin);
                continue;
            }
            let from = value.as_mapping_mut().and_then(|map| map.remove("from"));
            let base = match from {
                None => None,
                Some(parent) => match parent.as_str().and_then(|key| builtin.get(key)) {
                    Some(base) => Some(base),
                    None => {
                        check.error("from", Problem::Parent);
                        continue;
                    }
                },
            };
            if let Some(strategy) = check.resolve(value, base) {
                named.insert(name, Arc::new(strategy));
            }
        }
        let default = self.default.unwrap_or_else(|| DEFAULT_NAME.to_owned());
        let strategies = Strategies { default, named };
        if !strategies.named.contains_key(&strategies.default) {
            Check {
                name: &strategies.default,
                route: None,
                problems,
            }
            .error("default", strategies.unknown());
        }
        strategies
    }
}

impl Strategies {
    fn unknown(&self) -> Problem {
        Problem::Unknown(self.named.keys().cloned().collect::<Vec<_>>().join(", "))
    }

    pub(super) fn route(
        &self,
        index: usize,
        limits: &mut super::RouteLimits,
        problems: &mut Vec<ConfigProblem>,
    ) -> Arc<Strategy> {
        let mut overrides = limits.tool_output.take();
        let name = match &mut overrides {
            Some(Value::String(name)) => name.clone(),
            Some(value) => value
                .as_mapping_mut()
                .and_then(|map| map.remove("strategy"))
                .and_then(|value| value.as_str().map(str::to_owned))
                .unwrap_or_default(),
            None => self.default.clone(),
        };
        let mut check = Check {
            name: &name,
            route: Some(index),
            problems,
        };
        if limits.spool_over_bytes.is_some() {
            check.error("limits.spoolOverBytes", Problem::Retired);
        }
        if name.is_empty() {
            check.error("strategy", Problem::Missing);
            return Arc::default();
        }
        let Some(base) = self.named.get(&name) else {
            check.error("strategy", self.unknown());
            return Arc::default();
        };
        if let Some(value @ Value::Mapping(_)) = overrides {
            return check
                .resolve(value, Some(base))
                .map(Arc::new)
                .unwrap_or_default();
        }
        Arc::clone(base)
    }
}
