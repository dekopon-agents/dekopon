use std::time::Duration;

use dekopon_agent::ProgressNote;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::{
    config::TemplateOverrides,
    session::STOPPED_REPLY,
    transport::slack::{card::Card, plan::Plan},
};

const MAX_WORD_CHARS: usize = 32;
const WORD_MARKER: char = '…';

pub(crate) const DEFAULT_WORKING: &str = "Working on it…";
pub(crate) const DEFAULT_TOOL: &str = "Running {word}…";
pub(crate) const DEFAULT_KEEP_ALIVE: &str = "Still working ({elapsed_s} s)…";
const DEFAULT_NOTE: &str = "{note}…";
const DEFAULT_NOTE_ETA: &str = "{note} (~{eta_s} s)…";

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ProgressText {
    Line(String),
    Plan {
        plan: Plan,
        fallback: String,
    },
    Card {
        card: Card,
        title: String,
        block_id: String,
    },
}

impl From<Plan> for ProgressText {
    fn from(plan: Plan) -> Self {
        Self::Plan {
            fallback: plan.fallback(),
            plan,
        }
    }
}

impl ProgressText {
    pub(super) fn retrying(remaining: Duration) -> Self {
        Self::Line(retry_line(remaining))
    }

    pub(crate) fn as_str(&self) -> &str {
        match self {
            Self::Line(text)
            | Self::Plan { fallback: text, .. }
            | Self::Card { title: text, .. } => text,
        }
    }

    #[cfg(test)]
    pub(crate) fn for_test(text: &str) -> Self {
        Self::Line(text.to_owned())
    }
}

pub(crate) fn retry_line(remaining: Duration) -> String {
    let seconds = remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0);
    format!(
        "The model provider is having trouble. Retrying, hang tight. Giving up in {seconds} seconds."
    )
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum ProgressDetail {
    Off,
    #[default]
    Plain,
    Detailed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TemplateField {
    Working,
    Tool,
    KeepAlive,
    Note,
    NoteEta,
    Stopped,
    Failed,
}

impl TemplateField {
    pub(crate) const fn key(self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::Tool => "tool",
            Self::KeepAlive => "keepAlive",
            Self::Note => "note",
            Self::NoteEta => "noteEta",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        }
    }

    const fn placeholders(self) -> &'static [&'static str] {
        const IN_FLIGHT: &[&str] = &["turn", "of", "calls", "calls_max", "elapsed_s"];
        const WITH_WORD: &[&str] = &["word", "turn", "of", "calls", "calls_max", "elapsed_s"];
        match self {
            Self::Working | Self::KeepAlive => IN_FLIGHT,
            Self::Tool => WITH_WORD,
            Self::Note => &["note", "turn", "of", "calls", "calls_max", "elapsed_s"],
            Self::NoteEta => &[
                "note",
                "eta_s",
                "turn",
                "of",
                "calls",
                "calls_max",
                "elapsed_s",
            ],
            Self::Stopped | Self::Failed => &[],
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TemplateProblem {
    pub field: TemplateField,
    pub placeholder: String,
}

#[derive(Clone, Debug)]
pub(crate) struct LiveNote {
    pub text: ProgressNote,
    pub eta: Option<Duration>,
    pub arrived: Instant,
    pub generation: u64,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RenderState {
    pub turn: u32,
    pub of: u32,
    pub calls: u32,
    pub calls_max: u32,
    pub elapsed: Duration,
    pub word: Option<String>,
    pub note: Option<LiveNote>,
}

impl RenderState {
    pub(crate) fn set_word(&mut self, word: &str) {
        let mut bounded: String = word.chars().take(MAX_WORD_CHARS).collect();
        if word.chars().nth(MAX_WORD_CHARS).is_some() {
            bounded.push(WORD_MARKER);
        }
        self.word = Some(bounded);
    }

    fn value(&self, placeholder: &str) -> Option<String> {
        Some(match placeholder {
            "note" => self.note.as_ref()?.text.as_str().to_owned(),
            "eta_s" => self.note.as_ref()?.eta?.as_secs().to_string(),
            "word" => self.word.clone().unwrap_or_default(),
            "turn" => self.turn.to_string(),
            "of" => self.of.to_string(),
            "calls" => self.calls.to_string(),
            "calls_max" => self.calls_max.to_string(),
            "elapsed_s" => self.elapsed.as_secs().to_string(),
            _ => return None,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Templates {
    working: String,
    tool: String,
    keep_alive: String,
    note: String,
    note_eta: String,
    stopped: String,
    failed: Option<String>,
}

impl Templates {
    pub(crate) fn resolve(overrides: &TemplateOverrides) -> (Self, Vec<TemplateProblem>) {
        let mut problems = Vec::new();
        let templates = Self {
            working: checked(
                TemplateField::Working,
                overrides.working.as_deref(),
                DEFAULT_WORKING,
                &mut problems,
            ),
            tool: checked(
                TemplateField::Tool,
                overrides.tool.as_deref(),
                DEFAULT_TOOL,
                &mut problems,
            ),
            keep_alive: checked(
                TemplateField::KeepAlive,
                overrides.keep_alive.as_deref(),
                DEFAULT_KEEP_ALIVE,
                &mut problems,
            ),
            note: checked(
                TemplateField::Note,
                overrides.note.as_deref(),
                DEFAULT_NOTE,
                &mut problems,
            ),
            note_eta: checked(
                TemplateField::NoteEta,
                overrides.note_eta.as_deref(),
                DEFAULT_NOTE_ETA,
                &mut problems,
            ),
            stopped: checked(
                TemplateField::Stopped,
                overrides.stopped.as_deref(),
                STOPPED_REPLY,
                &mut problems,
            ),
            failed: overrides.failed.as_ref().map(|text| {
                problems.extend(unrenderable(TemplateField::Failed, text));
                text.clone()
            }),
        };
        (templates, problems)
    }

    pub(crate) fn working(&self, detail: ProgressDetail, state: &RenderState) -> ProgressText {
        self.render(&self.working, detail, state)
    }

    pub(crate) fn tool(&self, detail: ProgressDetail, state: &RenderState) -> ProgressText {
        self.render(&self.tool, detail, state)
    }

    pub(crate) fn keep_alive(&self, detail: ProgressDetail, state: &RenderState) -> ProgressText {
        self.render(&self.keep_alive, detail, state)
    }

    pub(crate) fn note(&self, detail: ProgressDetail, state: &RenderState) -> ProgressText {
        self.render(&self.note, detail, state)
    }

    pub(crate) fn note_eta(&self, detail: ProgressDetail, state: &RenderState) -> ProgressText {
        self.render(&self.note_eta, detail, state)
    }

    pub(crate) fn stopped(&self) -> &str {
        &self.stopped
    }

    pub(crate) fn failed_or(&self, default: &'static str) -> &str {
        self.failed.as_deref().unwrap_or(default)
    }

    fn render(&self, template: &str, detail: ProgressDetail, state: &RenderState) -> ProgressText {
        let mut rendered = expand(template, state);
        if detail == ProgressDetail::Detailed {
            rendered.push_str(&format!(
                " · turn {} of {} · {} of {} calls · {} s",
                state.turn,
                state.of,
                state.calls,
                state.calls_max,
                state.elapsed.as_secs()
            ));
        }
        ProgressText::Line(rendered)
    }
}

fn checked(
    field: TemplateField,
    authored: Option<&str>,
    fallback: &str,
    problems: &mut Vec<TemplateProblem>,
) -> String {
    let text = authored.unwrap_or(fallback).to_owned();
    problems.extend(unrenderable(field, &text));
    text
}

fn unrenderable(field: TemplateField, template: &str) -> Vec<TemplateProblem> {
    placeholders(template)
        .into_iter()
        .filter(|name| !field.placeholders().contains(&name.as_str()))
        .map(|placeholder| TemplateProblem { field, placeholder })
        .collect()
}

fn placeholders(template: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('}') else {
            break;
        };
        found.push(after[..close].to_owned());
        rest = &after[close + 1..];
    }
    found
}

fn expand(template: &str, state: &RenderState) -> String {
    let mut rendered = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('}') else {
            break;
        };
        rendered.push_str(&rest[..open]);
        let name = &after[..close];
        match state.value(name) {
            Some(value) => rendered.push_str(&value),
            None => {
                rendered.push('{');
                rendered.push_str(name);
                rendered.push('}');
            }
        }
        rest = &after[close + 1..];
    }
    rendered.push_str(rest);
    rendered
}
