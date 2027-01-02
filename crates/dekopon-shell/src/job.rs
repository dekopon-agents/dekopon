use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{BufReader, BufWriter, Read, Seek as _, Write as _},
    os::{fd::OwnedFd, unix::fs::FileExt as _},
    sync::{Arc, OnceLock, Weak},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;

use dekopon_process::{
    ExitCode, JobId, JobOutcome, JobState, JobSummary, LimitExceeded, SubagentHandle, TreeContext,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Error, PartialEq, Serialize)]
pub enum JobRefusal {
    #[error("shell thread admission refused: {0:?}")]
    Limit(LimitExceeded),
    #[error("all {maximum} background slots are busy")]
    Full { maximum: usize },
    #[error("no job {0} of yours in this chat. `jobs` lists them.")]
    NotYours(JobId),
    #[error("job {0} already finished. `jobs --result {0}` has its output.")]
    Finished(JobId),
    #[error("no subagent {0} of yours in this chat. `jobs` lists them.")]
    NotYourSubagent(SubagentHandle),
    #[error("{0} is running for somebody else in this chat. You can go on with it when it ends")]
    RunningForOther(SubagentHandle),
    #[error(
        "subagent {0} already stopped. If its history is available, try `dekopon agent message {0} \"...\"`. If it cannot continue, check its work before starting again."
    )]
    SubagentEnded(SubagentHandle),
    #[error("background jobs are unavailable")]
    Off,
    #[error("the gateway could not take this job request; run the command without `&`")]
    Unserved,
    #[error("a process of its own could not start with a copy of the variables")]
    Uncopied,
}

impl From<LimitExceeded> for JobRefusal {
    fn from(limit: LimitExceeded) -> Self {
        Self::Limit(limit)
    }
}

impl JobRefusal {
    pub(crate) fn foreground_reason(self) -> Option<String> {
        match self {
            Self::Full { maximum: 0 } => Some("no background slots here".to_owned()),
            Self::Full { maximum: 1 } => Some("the only background slot is busy".to_owned()),
            Self::Full { .. } | Self::Uncopied => Some(self.to_string()),
            Self::Limit(LimitExceeded::ShellThreads { .. }) => Some("no thread is free".to_owned()),
            Self::Off => Some("the gateway is shutting down".to_owned()),
            Self::Limit(_)
            | Self::NotYours(_)
            | Self::Finished(_)
            | Self::NotYourSubagent(_)
            | Self::RunningForOther(_)
            | Self::SubagentEnded(_)
            | Self::Unserved => None,
        }
    }
}

pub const FINISHED_JOBS: usize = 256;

#[derive(Deserialize, Serialize)]
pub struct JobRoom {
    pub helpers: String,
    pub free: usize,
    pub maximum: usize,
    pub runtime: Duration,
    pub calls_left: u32,
}

impl JobRoom {
    pub(crate) fn none(tree: &TreeContext) -> Self {
        Self {
            helpers: String::new(),
            free: 0,
            maximum: 0,
            runtime: tree.remaining(),
            calls_left: tree.calls().left(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) enum Channels<T> {
    Combined,
    Stdout,
    Separate { stdout: Box<T>, stderr: Box<T> },
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) enum JobRouting {
    #[default]
    Combined,
    Separate,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct JobOutput {
    text: JobText,
    pub(crate) channels: Channels<JobOutput>,
    pub receipt: dekopon_core::spool::Receipt,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) nested: Vec<dekopon_core::spool::Receipt>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
enum JobText {
    Inline(String, Option<Arc<dekopon_core::tool_output::Strategy>>),
    Cut(crate::window::Window),
}

impl JobOutput {
    pub fn saved_receipts(&self) -> impl Iterator<Item = &dekopon_core::spool::Receipt> {
        std::iter::once(&self.receipt)
            .chain(&self.nested)
            .filter(|receipt| receipt.spool().is_some())
    }

    #[must_use]
    pub fn last_line(&self) -> Option<&str> {
        match &self.text {
            JobText::Inline(text, _) => text,
            JobText::Cut(window) => &window.last_line,
        }
        .lines()
        .next_back()
    }

    pub fn inline(
        text: String,
        receipt: dekopon_core::spool::Receipt,
        strategy: Option<Arc<dekopon_core::tool_output::Strategy>>,
    ) -> Self {
        Self {
            text: JobText::Inline(text, strategy),
            channels: Channels::Combined,
            receipt,
            nested: Vec::new(),
        }
    }

    pub(crate) fn cut(
        window: crate::window::Window,
        receipt: dekopon_core::spool::Receipt,
    ) -> Self {
        Self {
            text: JobText::Cut(window),
            channels: Channels::Combined,
            receipt,
            nested: Vec::new(),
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

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct JobResult {
    #[serde(default, skip_serializing_if = "crate::FailedCommands::is_empty")]
    pub failed_commands: crate::FailedCommands,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subagents: Vec<dekopon_process::SubagentSummary>,
    pub outcome: JobOutcome,
    pub exit: ExitCode,
    pub output: JobOutput,
    pub assets: Vec<u64>,
    pub asset_errors: Vec<String>,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum JobRead {
    Running(Box<JobOutput>),
    Finished(Arc<JobResult>),
    Recovered {
        script: Arc<str>,
        result: Arc<JobResult>,
    },
}

impl JobRead {
    pub(crate) fn output(&self) -> &JobOutput {
        match self {
            Self::Running(output) => output,
            Self::Finished(result) | Self::Recovered { result, .. } => &result.output,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum JobWait {
    Exited(Arc<JobResult>),
    Interrupted,
}

pub trait JobControl: Send + Sync {
    fn start(&self, seed: JobSeed) -> Result<JobId, JobRefusal>;

    fn printed(&self, _print: crate::limits::JobPrint) {}

    fn showed_job_output(&self, _receipt: &dekopon_core::spool::Receipt) {}

    fn refresh(&self, _ids: &[JobId]) {}

    fn keep_output(
        &self,
        _invoker: &dyn crate::CapabilityInvoker,
        _whole: &crate::WholeOutput,
    ) -> crate::Kept {
        crate::Kept::Nowhere
    }

    fn file(
        &self,
        _text: Arc<str>,
        _started: Instant,
        _result: Arc<JobResult>,
    ) -> Result<JobId, JobRefusal> {
        Err(JobRefusal::Off)
    }

    fn room(&self, tree: &TreeContext) -> JobRoom {
        JobRoom::none(tree)
    }

    fn list(&self) -> Vec<JobSummary>;

    fn wait(
        &self,
        ids: &[JobId],
        keep_waiting: &dyn Fn() -> bool,
    ) -> Vec<Result<JobWait, JobRefusal>>;

    fn result(&self, id: JobId) -> Result<JobRead, JobRefusal> {
        Err(JobRefusal::NotYours(id))
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal>;

    fn kill_subagent(&self, id: SubagentHandle) -> Result<(), JobRefusal> {
        Err(JobRefusal::NotYourSubagent(id))
    }
}

pub(crate) struct LocalJobs {
    rows: dekopon_concurrency::Mutex<BTreeMap<JobId, (JobSummary, Arc<JobResult>)>>,
}

impl Default for LocalJobs {
    fn default() -> Self {
        Self {
            rows: dekopon_concurrency::Mutex::new("shell.jobs", BTreeMap::new()),
        }
    }
}

impl JobControl for LocalJobs {
    fn start(&self, _: JobSeed) -> Result<JobId, JobRefusal> {
        Err(JobRefusal::Full { maximum: 0 })
    }

    fn file(
        &self,
        text: Arc<str>,
        started: Instant,
        result: Arc<JobResult>,
    ) -> Result<JobId, JobRefusal> {
        let mut rows = self.rows.lock();
        let id = JobId::new(rows.last_key_value().map_or(1, |(last, _)| last.get() + 1));
        let after = started.elapsed();
        let state = JobState::Finished {
            outcome: result.outcome,
            exit: result.exit,
            after,
        };
        if rows.len() == FINISHED_JOBS {
            rows.pop_first();
        }
        rows.insert(
            id,
            (
                JobSummary {
                    id,
                    text,
                    state,
                    subagents: result.subagents.clone(),
                },
                Arc::clone(&result),
            ),
        );
        drop(rows);
        crate::interp::telemetry::record_job_finished(
            &id.to_string(),
            result.outcome.as_str(),
            result.exit.get().into(),
            after.as_millis() as u64,
        );
        Ok(id)
    }

    fn list(&self) -> Vec<JobSummary> {
        self.rows
            .lock()
            .values()
            .map(|(row, _)| row.clone())
            .collect()
    }

    fn wait(&self, ids: &[JobId], _: &dyn Fn() -> bool) -> Vec<Result<JobWait, JobRefusal>> {
        let rows = self.rows.lock();
        ids.iter()
            .map(|id| {
                rows.get(id)
                    .map(|(_, result)| JobWait::Exited(Arc::clone(result)))
                    .ok_or(JobRefusal::NotYours(*id))
            })
            .collect()
    }

    fn result(&self, id: JobId) -> Result<JobRead, JobRefusal> {
        self.rows
            .lock()
            .get(&id)
            .map(|(_, result)| JobRead::Finished(Arc::clone(result)))
            .ok_or(JobRefusal::NotYours(id))
    }

    fn kill(&self, id: JobId) -> Result<(), JobRefusal> {
        self.result(id)?;
        Err(JobRefusal::Finished(id))
    }
}

#[derive(Clone, Default)]
pub struct JobCompletion(Arc<OnceLock<Weak<JobResult>>>);

impl JobCompletion {
    pub fn publish(&self, result: &Arc<JobResult>) {
        self.0.get_or_init(|| Arc::downgrade(result));
    }

    pub(crate) fn finished(&self) -> Option<Arc<JobResult>> {
        self.0.get()?.upgrade()
    }
}

#[derive(Debug)]
pub(crate) struct Stored {
    pub(crate) file: File,
    pub(crate) bytes: u64,
}

// Threads and processes share the descriptor's own position, so each reader keeps one for itself.
struct ReadAt<'a> {
    file: &'a File,
    at: u64,
}

impl Read for ReadAt<'_> {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        let read = self.file.read_at(into, self.at)?;
        self.at += read as u64;
        Ok(read)
    }
}

impl Stored {
    pub(crate) fn received((bytes, file): (u64, OwnedFd)) -> Self {
        let file = File::from(file);
        Self { file, bytes }
    }

    pub(crate) fn of<T: Serialize>(value: &T) -> std::io::Result<Self> {
        let mut writer = BufWriter::new(tempfile::tempfile()?);
        serde_json::to_writer(&mut writer, value)?;
        writer.flush()?;
        let mut file = writer.into_inner().map_err(std::io::Error::from)?;
        let bytes = file.stream_position()?;
        Ok(Self { file, bytes })
    }

    pub(crate) fn read<T: DeserializeOwned>(&self) -> std::io::Result<T> {
        let file = &self.file;
        let reader = ReadAt { file, at: 0 }.take(self.bytes);
        Ok(serde_json::from_reader(BufReader::new(reader))?)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) struct Definition {
    pub(crate) text: usize,
    pub(crate) number: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct JobPart {
    pub(crate) routing: JobRouting,
    pub(crate) texts: Vec<Arc<str>>,
    pub(crate) statement: Definition,
    pub(crate) functions: BTreeMap<String, Definition>,
}

pub struct JobSeed {
    pub completion: JobCompletion,
    pub(crate) progress: crate::JobProgress,
    pub(crate) text: Arc<str>,
    pub(crate) part: JobPart,
    pub(crate) variables: Stored,
    pub(crate) files: Weak<ReturnedFiles>,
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

#[derive(Clone, Copy, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(crate) enum Writer {
    Jobs,
    Command,
}

#[derive(Clone, Copy, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub(crate) enum Change {
    Created,
    Appended,
    Replaced,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub(crate) struct Written {
    pub(crate) by: Writer,
    pub(crate) change: Change,
}

#[derive(Default)]
pub(crate) struct WrittenFiles(BTreeMap<String, Written>);

impl WrittenFiles {
    pub(crate) fn get(&self, name: &str) -> Option<Written> {
        self.0.get(name).copied()
    }

    pub(crate) fn restore(&mut self, name: &str, previous: Option<Written>) {
        if let Some(written) = previous {
            self.0.insert(name.to_owned(), written);
        } else {
            self.0.remove(name);
        }
    }

    pub(crate) fn mark(&mut self, name: &str, written: Written) {
        self.0
            .entry(name.to_owned())
            .and_modify(|before| match before.change {
                Change::Created => *before = written,
                Change::Appended | Change::Replaced => {
                    before.by = before.by.max(written.by);
                    before.change = before.change.max(written.change);
                }
            })
            .or_insert(written);
    }

    pub(crate) fn mark_command(&mut self, name: &str, change: Change) {
        let by = Writer::Command;
        self.mark(name, Written { by, change });
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&String, &Written)> {
        self.0.iter()
    }

    pub(crate) fn into_files(self) -> impl Iterator<Item = (String, Written)> {
        self.0.into_iter()
    }

    pub(crate) fn drop_files_of_jobs(&mut self) {
        self.0.retain(|_, written| match written.by {
            Writer::Command => true,
            Writer::Jobs => false,
        });
    }
}

pub(crate) struct ReturnedFile {
    pub(crate) written: Written,
    pub(crate) bytes: crate::interp::CapturedBytes,
}

pub(crate) type Files = BTreeMap<String, ReturnedFile>;

#[derive(Deserialize, Serialize)]
pub(crate) struct FinishedFile<'a> {
    pub(crate) written: Written,
    pub(crate) bytes: Cow<'a, crate::interp::CapturedBytes>,
}

pub(crate) type FinishedFiles<'a> = BTreeMap<String, FinishedFile<'a>>;
pub(crate) type ReturnedFiles = OnceLock<Stored>;

pub(crate) fn head(text: &str) -> &str {
    &text[..text.floor_char_boundary(200)]
}

pub(crate) fn cut_off(id: JobId, text: Option<&str>) -> String {
    let named = text.map_or_else(String::new, |text| format!(" ({})", head(text)));
    format!("job {id}{named}: still running when this script ended; see `jobs --result {id}`")
}

pub(crate) struct Started {
    pub(crate) text: Arc<str>,
    pub(crate) completion: JobCompletion,
    pub(crate) output: Option<crate::interp::stage_out::JobDestinations>,
    pub(crate) files: Arc<ReturnedFiles>,
}

impl Started {
    pub(crate) fn inherited(&self) -> Self {
        Self {
            text: Arc::clone(&self.text),
            completion: self.completion.clone(),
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
    pub(crate) routing: JobRouting,
    pub(crate) local: Arc<LocalJobs>,
    pub(crate) last: Option<JobId>,
    pub(crate) targets: BTreeMap<JobId, Started>,
    pub(crate) printed: BTreeSet<JobId>,
    pub(crate) ready: Vec<Waited>,
    pub(crate) cut_off: Vec<JobId>,
    pub(crate) at_join: Option<Vec<Waited>>,
    pub(crate) forwarded: Option<Vec<Waited>>,
    pub(crate) written: WrittenFiles,
    pub(crate) last_command_wrote: WrittenFiles,
    pub(crate) published: BTreeMap<String, JobId>,
}

impl ScriptJobs {
    pub(crate) fn last_command_outranks_file(&self, name: &str, job: Option<JobId>) -> bool {
        let Some(last) = self.last_command_wrote.0.get(name) else {
            return false;
        };
        match (last.change, last.by, job) {
            (Change::Created, _, _) | (_, Writer::Jobs, Some(_)) => false,
            (Change::Appended | Change::Replaced, Writer::Command, _)
            | (Change::Appended | Change::Replaced, Writer::Jobs, None) => true,
        }
    }

    pub(crate) fn last_command_outranks_output(&self, name: &str, job: JobId) -> bool {
        let Some(last) = self.last_command_wrote.0.get(name) else {
            return false;
        };
        match (last.change, last.by) {
            (Change::Created | Change::Appended, _) => false,
            (Change::Replaced, Writer::Command) => true,
            (Change::Replaced, Writer::Jobs) => {
                self.published.get(name).is_some_and(|newer| *newer > job)
            }
        }
    }
}
