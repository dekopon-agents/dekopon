use crate::ExitCode;
use serde::{Deserialize, Serialize};
use std::{fmt, sync::Arc, time::Duration};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct JobId(u64);

impl JobId {
    #[must_use]
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SubagentId {
    job: JobId,
    number: u64,
}

impl SubagentId {
    #[must_use]
    pub const fn new(job: JobId, number: u64) -> Self {
        Self { job, number }
    }

    #[must_use]
    pub const fn job(self) -> JobId {
        self.job
    }

    #[must_use]
    pub const fn number(self) -> u64 {
        self.number
    }
}

impl fmt::Display for SubagentId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}.{}", self.job, self.number)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum JobOutcome {
    Succeeded,
    Failed,
    Cancelled,
    Deadline,
    Killed,
    Interrupted,
}

impl JobOutcome {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Deadline => "deadline",
            Self::Killed => "killed",
            Self::Interrupted => "interrupted",
        }
    }
}

impl fmt::Display for JobOutcome {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum JobState {
    Running {
        elapsed: Duration,
    },
    Finished {
        outcome: JobOutcome,
        exit: ExitCode,
        after: Duration,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SubagentSummary {
    #[serde(flatten)]
    pub details: SubagentDetails,
    #[serde(default)]
    pub run: u64,
    pub report: Option<SubagentReport>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum SubagentReport {
    Completed(String),
    Interrupted(String),
    Unavailable { text: String, reason: String },
}

impl SubagentSummary {
    fn key(&self) -> (String, u64) {
        (self.details.id.clone(), self.run)
    }
}

impl fmt::Display for SubagentSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(report) = &self.report else {
            return self.details.fmt(f);
        };
        let text = match report {
            SubagentReport::Completed(text)
            | SubagentReport::Interrupted(text)
            | SubagentReport::Unavailable { text, .. } => text,
        };
        let id = &self.details.id;
        write!(f, "[{id} {text}")?;
        self.details.write_unread(f)?;
        match (report, &self.details.unavailable) {
            (SubagentReport::Unavailable { reason, .. }, _)
            | (SubagentReport::Completed(_) | SubagentReport::Interrupted(_), Some(reason)) => {
                write!(f, " · cannot continue: {reason}")?;
            }
            (SubagentReport::Interrupted(_), None) => write!(
                f,
                r#" · dekopon agent message {id} "..." goes on from here"#
            )?,
            (SubagentReport::Completed(_), None) => {}
        }
        f.write_str("]")
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SubagentDetails {
    pub id: String,
    pub model: String,
    pub task: String,
    pub remaining: Option<Duration>,
    pub unread: usize,
    pub unavailable: Option<String>,
}

#[derive(Debug)]
enum Note {
    Live(Arc<dekopon_concurrency::Mutex<SubagentSummary>>),
    Finished(SubagentSummary),
}

#[derive(Debug, Default)]
pub struct SubagentNotes {
    entries: Vec<Note>,
    positions: std::collections::BTreeMap<(String, u64), usize>,
}

impl SubagentNotes {
    pub fn record(&mut self, note: Arc<dekopon_concurrency::Mutex<SubagentSummary>>) {
        let id = note.lock().key();
        self.put(id, Note::Live(note));
    }

    pub fn update(&mut self, summary: SubagentSummary) {
        self.put(summary.key(), Note::Finished(summary));
    }

    fn put(&mut self, id: (String, u64), note: Note) {
        let position = *self.positions.entry(id).or_insert(self.entries.len());
        if position == self.entries.len() {
            self.entries.push(note);
        } else {
            self.entries[position] = note;
        }
    }

    pub fn collect(&mut self, summaries: &[SubagentSummary]) {
        for summary in summaries {
            if !self.positions.contains_key(&summary.key()) {
                self.update(summary.clone());
            }
        }
    }

    pub fn snapshot(&self) -> Vec<SubagentSummary> {
        self.entries
            .iter()
            .map(|note| match note {
                Note::Live(current) => current.lock().clone(),
                Note::Finished(summary) => summary.clone(),
            })
            .collect()
    }
}

impl SubagentDetails {
    fn write_unread(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.unread > 0 {
            let noun = if self.unread == 1 {
                "message"
            } else {
                "messages"
            };
            write!(f, " · {} {noun} unread", self.unread)?;
        }
        Ok(())
    }
}

impl fmt::Display for SubagentDetails {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{} {}", self.id, self.model)?;
        if let Some(time) = self.remaining {
            write!(f, " {}s left", time.as_secs())?;
        }
        write!(f, " {:?}", self.task)?;
        self.write_unread(f)?;
        if let Some(reason) = &self.unavailable {
            write!(
                f,
                " · cannot continue: {reason}. Check its work before starting again."
            )?;
        }
        f.write_str("]")
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct JobSummary {
    pub subagents: Vec<SubagentSummary>,
    pub id: JobId,
    pub state: JobState,
    pub text: Arc<str>,
}
