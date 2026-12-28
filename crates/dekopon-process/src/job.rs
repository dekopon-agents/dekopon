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
    pub id: String,
    pub model: String,
    pub task: String,
    pub remaining: Option<Duration>,
    pub unread: usize,
    pub unavailable: Option<String>,
}

impl fmt::Display for SubagentSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{} {}", self.id, self.model)?;
        if let Some(time) = self.remaining {
            write!(f, " {}s left", time.as_secs())?;
        }
        write!(f, " {:?}", self.task)?;
        if self.unread > 0 {
            let noun = if self.unread == 1 {
                "message"
            } else {
                "messages"
            };
            write!(f, " · {} {noun} unread", self.unread)?;
        }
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
