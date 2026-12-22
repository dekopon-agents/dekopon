use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use thiserror::Error;

use crate::{ast::Statement, interp::JobScope};
use dekopon_process::{
    ExitCode, JOBS_OFF, JobId, JobOutcome, JobSummary, LimitExceeded, TreeContext,
};

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum JobRefusal {
    #[error("shell thread admission refused: {0:?}")]
    Limit(LimitExceeded),
    #[error("{maximum} jobs are already running, the most this gateway allows (sessions.maxJobs)")]
    Full { maximum: usize },
    #[error("no job of this person has that id")]
    NotYours,
    #[error("no such job")]
    Finished,
    #[error("{}", JOBS_OFF)]
    Off,
}

pub const START_JOB_CAPABILITY: &str = "gateway-actions.start-job";
pub(crate) const LIST_JOBS_CAPABILITY: &str = "gateway-actions.list-jobs";
pub(crate) const WAIT_JOBS_CAPABILITY: &str = "gateway-actions.wait-jobs";
pub(crate) const CANCEL_JOB_CAPABILITY: &str = "gateway-actions.cancel-job";

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobOutput {
    text: JobText,
    pub receipt: dekopon_core::spool::Receipt,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum JobText {
    Inline(String, Option<Arc<dekopon_core::tool_output::Strategy>>),
    Cut(crate::window::Window),
}

impl JobOutput {
    pub fn inline(
        text: String,
        receipt: dekopon_core::spool::Receipt,
        strategy: Option<Arc<dekopon_core::tool_output::Strategy>>,
    ) -> Self {
        Self {
            text: JobText::Inline(text, strategy),
            receipt,
        }
    }

    pub(crate) fn cut(
        window: crate::window::Window,
        receipt: dekopon_core::spool::Receipt,
    ) -> Self {
        Self {
            text: JobText::Cut(window),
            receipt,
        }
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        match &self.text {
            JobText::Inline(text, _) => text.len(),
            JobText::Cut(window) => window.retained_bytes(),
        }
    }

    pub(crate) fn inline_size(&self) -> Option<crate::window::Counts> {
        match &self.text {
            JobText::Inline(text, _) => {
                let mut size = crate::window::Counts::default();
                size.push(text.as_bytes());
                if self.terminated(text) {
                    size.push(b"\n");
                }
                Some(size)
            }
            JobText::Cut(_) => None,
        }
    }

    fn terminated(&self, text: &str) -> bool {
        self.receipt.bytes > text.len() as u64
    }

    pub fn fit(&self, fits: impl FnMut(&str) -> bool) -> Result<(String, bool), crate::NoRoom> {
        self.fit_for(None, fits)
    }

    pub(crate) fn fit_for(
        &self,
        wait: Option<JobId>,
        mut fits: impl FnMut(&str) -> bool,
    ) -> Result<(String, bool), crate::NoRoom> {
        let fallback;
        let window = match &self.text {
            JobText::Cut(window) => window,
            JobText::Inline(text, strategy) => {
                if wait.is_some() && self.terminated(text) {
                    let line = format!("{text}\n");
                    if fits(&line) {
                        return Ok((line, false));
                    }
                } else if fits(text) {
                    return Ok((text.clone(), false));
                }
                let mut total = crate::window::Counts::default();
                total.push(text.as_bytes());
                let strategy = strategy
                    .clone()
                    .unwrap_or_else(|| Arc::new(crate::limits::byte_strategy(text.len())));
                fallback = crate::window::Window::new(
                    strategy,
                    total,
                    dekopon_core::tool_output::Unit::Bytes,
                    text.as_bytes(),
                    text.as_bytes(),
                );
                &fallback
            }
        };
        let path = crate::limits::path(&self.receipt);
        let mut receipt = match (&self.text, wait) {
            (JobText::Inline(..), Some(id)) => format!("\n[see jobs --result {id}]"),
            (JobText::Inline(_, None), None) => String::new(),
            (JobText::Cut(_), Some(id)) if self.receipt.spool().is_none() => {
                format!("\n{}\n[see jobs --result {id}]", self.receipt)
            }
            (JobText::Cut(_), _) | (JobText::Inline(_, Some(_)), None) => {
                format!("\n{}", self.receipt)
            }
        };
        if wait.is_some() {
            receipt.push('\n');
        }
        match window.fit(path.as_deref(), |s| fits(&format!("{s}{receipt}"))) {
            Ok(mut text) => {
                text.push_str(&receipt);
                Ok((text, true))
            }
            Err(mut error) => {
                if receipt.is_empty() {
                    error.minimum.clear();
                } else {
                    error.minimum.push_str(&receipt);
                }
                Err(error)
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobResult {
    pub outcome: JobOutcome,
    pub exit: ExitCode,
    pub output: JobOutput,
    pub assets: Vec<u64>,
    pub asset_errors: Vec<String>,
}

#[derive(Debug, Eq, PartialEq)]
pub enum JobRead {
    Running(Box<JobOutput>),
    Finished(Arc<JobResult>),
}

impl JobRead {
    pub(crate) fn output(&self) -> &JobOutput {
        match self {
            Self::Running(output) => output,
            Self::Finished(result) => &result.output,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JobWait {
    Exited(Arc<JobResult>),
    Interrupted,
}

pub trait JobControl: Send + Sync {
    /// An external job service must check the caller's current authorization at the shell boundary.
    fn requires_authorization(&self) -> bool {
        false
    }

    fn start_capability(&self) -> &'static str {
        START_JOB_CAPABILITY
    }

    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal>;

    fn list(&self) -> Vec<JobSummary>;

    fn wait(
        &self,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
    ) -> Vec<Result<JobWait, JobRefusal>>;

    fn result(&self, _id: JobId) -> Result<JobRead, JobRefusal> {
        Err(JobRefusal::Off)
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal>;
}

pub struct JobSeed {
    pub(crate) progress: crate::JobProgress,
    pub(crate) statement: Arc<Statement>,
    pub(crate) text: Arc<str>,
    pub(crate) scope: JobScope,
    pub(crate) tree: TreeContext,
}

impl JobSeed {
    #[must_use]
    pub fn progress(&self) -> crate::JobProgress {
        self.progress.clone()
    }

    #[must_use]
    pub fn text(&self) -> &Arc<str> {
        &self.text
    }

    #[must_use]
    pub const fn tree(&self) -> &TreeContext {
        &self.tree
    }
}

type Files = BTreeMap<String, (crate::interp::CapturedBytes, dekopon_process::RetainedBytes)>;
pub(crate) type ReturnedFiles = std::sync::OnceLock<Result<Files, LimitExceeded>>;

pub(crate) struct Started {
    pub(crate) output: Option<crate::interp::stage_out::Destination>,
    pub(crate) files: Arc<ReturnedFiles>,
}

impl Started {
    pub(crate) fn inherited(&self) -> Self {
        Self {
            output: None,
            files: Arc::clone(&self.files),
        }
    }
}

pub(crate) enum Collection {
    Exited(Arc<JobResult>),
    Evicted,
    Collected {
        files: Arc<ReturnedFiles>,
        terminal: Option<Arc<JobResult>>,
    },
}

pub(crate) type Waited = (JobId, Collection);

#[derive(Default)]
pub(crate) struct ScriptJobs {
    pub(crate) last: Option<JobId>,
    pub(crate) targets: BTreeMap<JobId, Started>,
    pub(crate) printed: BTreeSet<JobId>,
    pub(crate) ready: Vec<Waited>,
    pub(crate) at_join: Option<Vec<Waited>>,
    pub(crate) forwarded: Option<Vec<Waited>>,
    pub(crate) written: BTreeSet<String>,
    pub(crate) published: BTreeMap<String, JobId>,
}
