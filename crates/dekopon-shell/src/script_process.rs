use std::{
    fs::File,
    io::Read as _,
    os::{
        fd::{AsFd, BorrowedFd, OwnedFd},
        unix::{
            net::UnixStream,
            process::{CommandExt as _, ExitStatusExt as _},
        },
    },
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::{Arc, OnceLock},
    thread::{self, Scope},
    time::Duration,
};

use dekopon_broker_protocol::{DescriptorStream, FrameLimits, HARD_MAX_FRAME_BYTES, ProtocolError};
use dekopon_concurrency::{AsyncMutex, Mutex};
use dekopon_core::{env_file::SCRIPT_PROCESS_MARKER, error_chain, tool_output::Strategy};
use dekopon_process::{
    AssetChange, CancelHandle, CancelSignal, ExitCode, JobArtifacts, LimitExceeded, Limits,
    ProcessLink, ThreadName, TreeContext,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;

use crate::{
    CapabilityCallResult, CapabilityInvoker, JobRefusal, JobSeed, RunCall, RunResult, ScriptEnd,
    ScriptOutcome, SeedOutcome, Streams,
    builtins::{BuiltinContext, CommandFailure, CommandResult, FatalError},
    interp::{
        fatal_message, stopped_call,
        telemetry::{
            fatal_exit_code, fatal_outcome,
            relay::{Replay, TraceEvent},
        },
    },
    job::{JobPart, ScriptJobs, Stored},
    limits::{Audience, Budget, OutputBuffer, Printed},
    question,
    value::display,
    wake,
};

pub(crate) mod bytes;
mod jobs;
pub(crate) mod worker;

const COMMAND_THREAD: ThreadName = ThreadName::new("sh-command");
const STDERR_BYTES: u64 = 4096;
const LENT_STEPS: u64 = 1024;
const GRACE: Duration = Duration::from_secs(1);
pub(crate) const MEMORY_HEADROOM: u64 = 256 * 1024 * 1024;

static EXECUTABLE: OnceLock<PathBuf> = OnceLock::new();

pub fn set_worker_executable(path: PathBuf) -> Result<(), PathBuf> {
    EXECUTABLE.set(path)
}

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub(crate) enum ProcessError {
    #[error("no program was supplied to run the script in")]
    NoExecutable,
    #[error("the script's process could not start: {0}")]
    Unstarted(String),
    #[error(
        "the script nested too deeply and overflowed its stack. This usually means a jq function called itself too many times. Reduce the nesting or recursion. Running the script unchanged will fail again."
    )]
    StackOverflow,
    #[error(
        "the script's process ended early ({0}). If this repeats, the gateway's machine may be short of memory: have the script do less at once."
    )]
    Ended(ExitStatus),
    #[error("what the script's process sent could not be read: {0}")]
    Unreadable(String),
}

#[derive(Deserialize, Serialize)]
struct Start {
    work: Work,
    audience: Audience,
    limits: Limits,
    tree_limits: Limits,
    remaining: Duration,
    calls_used: u32,
    calls_maximum: u32,
    shell_threads: u32,
    tool_output: Option<Strategy>,
}

#[derive(Deserialize, Serialize)]
enum Work {
    Script {
        text: String,
        prev: Option<String>,
        surface: Surface,
    },
    Job {
        part: JobPart,
        variables: u64,
    },
}

#[derive(Deserialize, Serialize)]
struct Surface {
    participant: Option<String>,
    granted: Vec<String>,
    command_words: Vec<String>,
    local_progress: bool,
}

impl Surface {
    fn of(invoker: &dyn CapabilityInvoker) -> Self {
        Self {
            participant: invoker.participant_handle().map(str::to_owned),
            granted: invoker.granted(),
            command_words: invoker.command_words(),
            local_progress: invoker.has_local_progress(),
        }
    }
}

#[derive(Deserialize, Serialize)]
enum ToProcess {
    Stop(LimitExceeded),
    Child(Box<Start>),
}

#[derive(Deserialize, Serialize)]
enum Message {
    Copied,
    HandBack {
        assets: Vec<u64>,
        files: Option<u64>,
    },
    Trace(TraceEvent),
    Print(Printed),
    Run {
        span: Option<u64>,
        in_job: bool,
        call: RunCall,
    },
    Act {
        span: Option<u64>,
        in_job: bool,
        word: HostWord,
        argv: Vec<String>,
    },
    Jobs {
        span: Option<u64>,
        bytes: u64,
    },
    BorrowSteps {
        short: u64,
    },
    ReturnSteps(u64),
    Describe(String),
    Note {
        text: String,
        eta: Option<Duration>,
    },
    Ended {
        closing: Vec<Printed>,
        end: ScriptEnd,
    },
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub(crate) enum HostWord {
    Record,
    Wake,
    Ask,
}

// The reason to end comes with the answer, or the script could run its next command before it reads
// a notice of its own.
#[derive(Deserialize, Serialize)]
struct Reply<T> {
    stop: Option<LimitExceeded>,
    value: T,
}

#[derive(Deserialize, Serialize)]
enum Ran {
    Invoked { capability: String },
    Returned,
    NotRun,
    Uncertain,
}

#[derive(Deserialize, Serialize)]
struct Answer {
    subagents: Vec<dekopon_process::SubagentSummary>,
    ran: Ran,
    result: CapabilityCallResult,
    assets: Vec<AssetChange>,
}

impl Answer {
    fn unrun(reason: String) -> Self {
        Self {
            subagents: Vec::new(),
            ran: Ran::NotRun,
            result: CapabilityCallResult::Denied { reason },
            assets: Vec::new(),
        }
    }
}

#[derive(Deserialize, Serialize)]
enum Acted {
    Said(String),
    Asked,
    Limit(LimitExceeded),
    Failed { message: String, status: u8 },
}

impl From<Result<CommandResult, CommandFailure>> for Acted {
    fn from(acted: Result<CommandResult, CommandFailure>) -> Self {
        match acted {
            Ok(result) => Self::Said(display(&result.value)),
            Err(CommandFailure::Status { message, status }) => Self::Failed {
                message,
                status: status.get(),
            },
            Err(CommandFailure::Fatal(FatalError::Asked)) => Self::Asked,
            Err(CommandFailure::Fatal(FatalError::Limit(limit))) => Self::Limit(limit),
            Err(CommandFailure::Fatal(
                fatal @ (FatalError::OutOfMemory
                | FatalError::Process(_)
                | FatalError::Unsupported(_)
                | FatalError::Assertion(_)
                | FatalError::IncompleteCapture { .. }),
            )) => Self::Failed {
                message: fatal_message(&fatal),
                status: fatal_exit_code(&fatal).get(),
            },
        }
    }
}

fn framed(socket: UnixStream) -> std::io::Result<DescriptorStream> {
    socket.set_nonblocking(true)?;
    tokio::net::UnixStream::from_std(socket).map(DescriptorStream::new)
}

async fn reply<T: Serialize>(
    socket: OwnedFd,
    reply: &Reply<T>,
    file: Option<BorrowedFd<'_>>,
) -> Result<(), ProtocolError> {
    framed(UnixStream::from(socket))
        .map_err(|source| ProtocolError::Io { source })?
        .write_frame(reply, file.as_slice(), FrameLimits::default())
        .await
}

fn to_process() -> FrameLimits {
    FrameLimits {
        max_frame_bytes: HARD_MAX_FRAME_BYTES,
        ..FrameLimits::default()
    }
}

async fn tell(
    link: &ProcessLink,
    message: &ToProcess,
    descriptors: &[BorrowedFd<'_>],
) -> Result<(), ProtocolError> {
    let socket = link.socket.lock().await;
    let copy = socket
        .try_clone()
        .map_err(|source| ProtocolError::Io { source })?;
    framed(UnixStream::from(copy))
        .map_err(|source| ProtocolError::Io { source })?
        .write_frame(message, descriptors, to_process())
        .await
}

struct ScriptProcess(Option<Child>);

impl ScriptProcess {
    fn spawn(path: &Path, control: UnixStream) -> Result<Self, ProcessError> {
        let mut command = Command::new(path);
        command
            .env_clear()
            .env(SCRIPT_PROCESS_MARKER, "1")
            .envs(std::env::var_os("TMPDIR").map(|folder| ("TMPDIR", folder)))
            .stdin(Stdio::from(OwnedFd::from(control)))
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .process_group(0);
        #[cfg(target_os = "macos")]
        let _guard = dekopon_core::SPAWN_LOCK.lock();
        match command.spawn() {
            Ok(child) => Ok(Self(Some(child))),
            Err(error) => Err(ProcessError::Unstarted(error_chain(&error))),
        }
    }

    fn kill(child: &Child) {
        let group = rustix::process::Pid::from_child(child);
        if let Err(error) =
            rustix::process::kill_process_group(group, rustix::process::Signal::KILL)
        {
            tracing::debug!(name: "shell.script_process.kill_failed", cause = %error, "shell.script_process.kill_failed");
        }
    }

    fn end(&mut self) -> std::io::Result<Option<(ExitStatus, String)>> {
        let Some(mut child) = self.0.take() else {
            return Ok(None);
        };
        Self::kill(&child);
        let status = child.wait()?;
        let mut stderr = Vec::new();
        if let Some(pipe) = child.stderr.take() {
            pipe.take(STDERR_BYTES).read_to_end(&mut stderr)?;
        }
        Ok(Some((
            status,
            String::from_utf8_lossy(&stderr).into_owned(),
        )))
    }
}

impl Drop for ScriptProcess {
    fn drop(&mut self) {
        if let Err(error) = self.end() {
            tracing::debug!(name: "shell.script_process.wait_failed", cause = %error, "shell.script_process.wait_failed");
        }
    }
}

struct CancelOnPanic<'a>(&'a CancelHandle);

impl Drop for CancelOnPanic<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.cancel();
        }
    }
}

struct Loans<'env> {
    tree: &'env TreeContext,
    steps: u64,
}

impl<'env> Loans<'env> {
    fn new(tree: &'env TreeContext) -> Self {
        Self { tree, steps: 0 }
    }

    fn lend(&mut self, short: u64) -> Option<u64> {
        let granted = self.tree.lend_steps(short, LENT_STEPS)?;
        self.steps = self.steps.saturating_add(granted);
        Some(granted)
    }

    fn settle(&mut self, unused: u64) {
        let steps = unused.min(self.steps);
        self.steps -= steps;
        self.tree.return_steps(steps);
    }
}

enum End {
    Finished(ScriptEnd),
    Stopped(LimitExceeded),
    Gone,
    Unreadable(String),
}

enum Asked {
    Run {
        call: RunCall,
        streams: Streams,
        in_job: bool,
    },
    Act {
        word: HostWord,
        argv: Vec<String>,
        in_job: bool,
    },
    Jobs {
        request: jobs::Request,
    },
}

enum Commanded {
    Ran(Answer),
    Acted(Acted),
    Served(jobs::Served, Option<File>),
}

#[derive(Default)]
struct Returned {
    assets: Vec<u64>,
    files: Option<Stored>,
}

struct Connection {
    control: DescriptorStream,
    link: ProcessLink,
    process: Option<ScriptProcess>,
    // macOS can drop what a descriptor holds while it is in flight, so these stay open here until
    // the process has spoken.
    sent: Vec<OwnedFd>,
}

#[derive(Clone, Copy)]
struct Host<'env> {
    job: Option<&'env dyn crate::JobControl>,
    invoker: &'env dyn CapabilityInvoker,
    limits: Limits,
    tree: &'env TreeContext,
    over: &'env CancelHandle,
    stopped_calls: &'env dekopon_concurrency::Mutex<Vec<String>>,
    desk: &'env jobs::Desk,
}

async fn stopped(tree: &TreeContext) -> LimitExceeded {
    tokio::select! {
        () = tree.cancelled() => {}
        () = tokio::time::sleep(tree.remaining()) => {}
    }
    tree.check_active()
        .err()
        .unwrap_or(LimitExceeded::Deadline {
            timeout_ms: tree.limits().timeout.as_millis(),
        })
}

impl<'env> Host<'env> {
    async fn serve<'scope>(
        self,
        scope: &'scope Scope<'scope, 'env>,
        connection: &mut Connection,
        output: &mut OutputBuffer,
        replay: &mut Replay<'_>,
        returned: &mut Returned,
    ) -> End {
        let mut loans = Loans::new(self.tree);
        let stopped = stopped(self.tree);
        let grace = tokio::time::sleep(Duration::MAX);
        tokio::pin!(stopped, grace);
        let mut limit = None;
        let mut killed = false;
        loop {
            let next = connection
                .control
                .read_frame_when_ready::<Message>(FrameLimits::default());
            tokio::pin!(next);
            let received = loop {
                tokio::select! {
                    biased;
                    reached = &mut stopped, if limit.is_none() => {
                        limit = Some(reached);
                        grace.as_mut().reset(tokio::time::Instant::now() + GRACE);
                        let notice = ToProcess::Stop(reached);
                        match tokio::time::timeout(GRACE, tell(&connection.link, &notice, &[])).await {
                            Ok(told) => sent(told),
                            Err(late) => tracing::debug!(name: "shell.script_process.untold", cause = %late, "shell.script_process.untold"),
                        }
                    }
                    () = &mut grace, if limit.is_some() && !killed => {
                        killed = true;
                        match (&connection.process, limit) {
                            // What it printed and traced before it was killed is still in the socket.
                            (Some(ScriptProcess(Some(child))), _) => ScriptProcess::kill(child),
                            // A child script's process ends when this connection does.
                            (Some(ScriptProcess(None)) | None, Some(limit)) => {
                                return End::Stopped(limit);
                            }
                            (Some(ScriptProcess(None)) | None, None) => {}
                        }
                    }
                    received = &mut next => break received,
                }
            };
            connection.sent.clear();
            let (message, mut descriptors) = match (received, limit) {
                (Ok(received), _) => received,
                (Err(_), Some(limit)) => return End::Stopped(limit),
                (Err(ProtocolError::Io { source }), None) => {
                    tracing::debug!(name: "shell.script_process.gone", cause = %source, "shell.script_process.gone");
                    return End::Gone;
                }
                (Err(error), None) => return End::Unreadable(error_chain(&error)),
            };
            let mut descriptors = descriptors.drain(..);
            let (span, asked, answer) = match message {
                Message::Copied => return End::Unreadable("it asked to start twice".to_owned()),
                Message::HandBack { assets, files } => {
                    if let Some(socket) = descriptors.next() {
                        returned.assets = assets;
                        returned.files = files.zip(descriptors.next()).map(Stored::received);
                        self.answer(socket, &(), None).await;
                    }
                    continue;
                }
                Message::Trace(event) => {
                    replay.apply(event);
                    continue;
                }
                Message::Print(printed) => {
                    self.print(printed, output);
                    continue;
                }
                Message::BorrowSteps { short } => {
                    if let Some(socket) = descriptors.next() {
                        self.answer(socket, &loans.lend(short), None).await;
                    }
                    continue;
                }
                Message::ReturnSteps(unused) => {
                    loans.settle(unused);
                    continue;
                }
                Message::Describe(capability) => {
                    if let Some(socket) = descriptors.next() {
                        let description = self.invoker.describe(&capability);
                        self.answer(socket, &description.map(|page| page.description), None)
                            .await;
                    }
                    continue;
                }
                Message::Note { text, eta } => {
                    self.invoker.note(&text, eta);
                    continue;
                }
                Message::Ended { closing, end } => {
                    for printed in closing {
                        self.print(printed, output);
                    }
                    return End::Finished(end);
                }
                Message::Run { span, in_job, call } => {
                    let (Some(answer), Some(stdout)) = (descriptors.next(), descriptors.next())
                    else {
                        return End::Unreadable("a command came without its streams".to_owned());
                    };
                    let stdin = descriptors.next();
                    let streams = Streams { stdin, stdout };
                    let asked = Asked::Run {
                        call,
                        streams,
                        in_job,
                    };
                    (span, asked, answer)
                }
                Message::Act {
                    span,
                    in_job,
                    word,
                    argv,
                } => {
                    let Some(answer) = descriptors.next() else {
                        return End::Unreadable("a command came without its socket".to_owned());
                    };
                    (span, Asked::Act { word, argv, in_job }, answer)
                }
                Message::Jobs { span, bytes } => {
                    let (Some(answer), Some(file)) = (descriptors.next(), descriptors.next())
                    else {
                        return End::Unreadable("a job request came without its file".to_owned());
                    };
                    let asked = Stored::received((bytes, file));
                    let attached = descriptors.next().map(File::from);
                    let request = jobs::Request { asked, attached };
                    (span, Asked::Jobs { request }, answer)
                }
            };
            if let Err(end) = self.start(scope, replay.span(span), asked, answer).await {
                return end;
            }
        }
    }

    fn print(self, printed: Printed, output: &mut OutputBuffer) {
        use crate::limits::JobPrint;
        match printed {
            Printed::Bytes(stream, bytes) => {
                output.write(stream, &bytes);
                if let Some(jobs) = self.job {
                    jobs.printed(JobPrint::bytes(bytes));
                }
            }
            Printed::Omitted(stream, counts) => {
                output.omitted(stream, counts);
                if counts.bytes != 0
                    && let Some(jobs) = self.job
                {
                    jobs.printed(JobPrint::omitted(counts));
                }
            }
            Printed::Preview(id) => {
                if let Some(result) = self.desk.result(id) {
                    if let Some(jobs) = self.job {
                        let text = match result.output.fit_for(Some(id), |_| true) {
                            Ok((text, _)) => text,
                            Err(error) => error.minimum,
                        };
                        jobs.printed(JobPrint::bytes(text.into_bytes()));
                    }
                    output.push_preview(id, result);
                }
            }
            Printed::Streamed(id, placement) => {
                if let Some(result) = self.desk.result(id) {
                    output.streamed(id, &result.output, placement);
                }
            }
            Printed::ShowPreviews => output.show_previews(),
            Printed::Reserve(bytes) => output.fit_job_metadata(bytes),
            Printed::Stopped(calls) => output.keep_stopped(calls),
        }
    }

    async fn answer<T: Serialize>(self, socket: OwnedFd, value: &T, file: Option<BorrowedFd<'_>>) {
        let stop = self.tree.check_active().err();
        sent(reply(socket, &Reply { stop, value }, file).await);
    }

    fn admit(self, asked: &Asked) -> Result<dekopon_process::ThreadPermit, LimitExceeded> {
        match asked {
            Asked::Run { .. } | Asked::Act { .. } => self.tree.check_active()?,
            Asked::Jobs { .. } => {}
        }
        let [permit] = self.tree.shell_threads().reserve()?;
        match asked {
            Asked::Run { .. } => self.tree.calls().charge()?,
            Asked::Act { .. } | Asked::Jobs { .. } => {}
        }
        Ok(permit)
    }

    async fn start<'scope>(
        self,
        scope: &'scope Scope<'scope, 'env>,
        span: tracing::Span,
        asked: Asked,
        socket: OwnedFd,
    ) -> Result<(), End> {
        let refused = match &asked {
            Asked::Run { .. } => Refused::Run,
            Asked::Act { .. } => Refused::Act,
            Asked::Jobs { .. } => Refused::Jobs,
        };
        let permit = match self.admit(&asked) {
            Ok(permit) => permit,
            Err(limit) => {
                refused.by(limit, socket).await;
                return Ok(());
            }
        };
        let unstarted = socket.try_clone().map_err(|error| {
            End::Unreadable(format!(
                "a command's streams could not be opened: {}",
                error_chain(&error)
            ))
        })?;
        let dispatcher = tracing::dispatcher::get_default(Clone::clone);
        let within = dispatcher.clone();
        let run = move || {
            tracing::dispatcher::with_default(&within, || {
                span.in_scope(|| {
                    let _cancel = CancelOnPanic(self.over);
                    self.command(asked)
                })
            })
        };
        let answer = move |ended: Commanded| {
            tracing::dispatcher::with_default(&dispatcher, || {
                let runtime = self.tree.shell_threads().runtime();
                runtime.block_on(self.finish(ended, socket));
            });
        };
        let started = permit.spawn_answering(scope, COMMAND_THREAD, run, answer);
        if let Err(error) = started {
            if let Refused::Run = refused {
                self.tree.calls().refund();
            }
            let reason = format!("its call thread could not start: {error}");
            refused.failing(reason, self.tree, unstarted).await;
        }
        Ok(())
    }

    fn command(self, asked: Asked) -> Commanded {
        match asked {
            Asked::Run {
                call,
                streams,
                in_job,
            } => Commanded::Ran(self.run(call, streams, in_job)),
            Asked::Act { word, argv, in_job } => Commanded::Acted(self.act(word, &argv, in_job)),
            Asked::Jobs { request } => {
                let (served, file) = self.desk.serve(self, request);
                Commanded::Served(served, file)
            }
        }
    }

    async fn finish(self, ended: Commanded, socket: OwnedFd) {
        match ended {
            Commanded::Ran(answer) => self.answer_run(socket, answer).await,
            Commanded::Acted(acted) => self.answer(socket, &acted, None).await,
            Commanded::Served(served, file) => {
                let file = file.as_ref().map(File::as_fd);
                self.answer(socket, &served, file).await;
            }
        }
    }

    fn tree_of(self, in_job: bool) -> TreeContext {
        let mut tree = self.tree.clone();
        if in_job {
            tree.job_artifacts = Some(JobArtifacts::default());
        }
        tree
    }

    fn act(self, word: HostWord, argv: &[String], in_job: bool) -> Acted {
        let mut budget = Budget::start_tree(self.limits, self.tree_of(in_job));
        let mut context = BuiltinContext {
            invoker: self.invoker,
            budget: &mut budget,
            jobs: &mut ScriptJobs::default(),
            failures: &mut Default::default(),
        };
        match word {
            HostWord::Record => crate::builtins::record(&mut context, argv, None),
            HostWord::Wake => wake::wake(&mut context, argv, None),
            HostWord::Ask => question::ask(&mut context, argv, None),
        }
        .into()
    }

    fn run(self, call: RunCall, streams: Streams, in_job: bool) -> Answer {
        let word = call.word.clone();
        let tree = self.tree_of(in_job);
        let result = crate::run_charged(self.invoker, call, streams, &tree);
        if self.tree.check_active().is_err() {
            self.stopped_calls.lock().push(stopped_call(&word, &result));
        }
        let (ran, result) = match result {
            RunResult::Invoked {
                capability, result, ..
            } => (Ran::Invoked { capability }, result),
            RunResult::Uncertain(result) => (Ran::Uncertain, result),
            RunResult::Returned(result) => {
                self.tree.calls().refund();
                (Ran::Returned, result)
            }
            RunResult::NotRun(result) => {
                self.tree.calls().refund();
                (Ran::NotRun, result)
            }
        };
        let (assets, subagents) = match (in_job, &tree.job_artifacts) {
            (true, Some(job)) => (job.take_changes(), job.subagents()),
            (true, None) | (false, _) => (Vec::new(), Vec::new()),
        };
        Answer {
            subagents,
            ran,
            result,
            assets,
        }
    }

    async fn answer_run(self, socket: OwnedFd, answer: Answer) {
        let mut socket = match framed(UnixStream::from(socket)) {
            Ok(socket) => socket,
            Err(source) => return sent(Err(ProtocolError::Io { source })),
        };
        let mut finished = Reply {
            stop: self.tree.check_active().err(),
            value: answer,
        };
        let mut written = socket
            .write_frame(&finished, &[], FrameLimits::default())
            .await;
        if let Err(ProtocolError::FrameTooLarge { maximum, .. }) = &written {
            finished.value.result = CapabilityCallResult::Unanswered {
                reason: format!(
                    "it ran, but its answer is over the {maximum}-byte limit for one message; do not run it again to see it"
                ),
            };
            written = socket
                .write_frame(&finished, &[], FrameLimits::default())
                .await;
        }
        sent(written);
    }
}

#[derive(Clone, Copy)]
enum Refused {
    Run,
    Act,
    Jobs,
}

impl Refused {
    async fn by(self, limit: LimitExceeded, socket: OwnedFd) {
        let stop = Some(limit);
        sent(match self {
            Self::Run => {
                let value = Answer::unrun("the script had already stopped".to_owned());
                reply(socket, &Reply { stop, value }, None).await
            }
            Self::Act => {
                let value = Acted::Limit(limit);
                reply(socket, &Reply { stop, value }, None).await
            }
            Self::Jobs => {
                let value = jobs::Served::Limit(limit);
                reply(socket, &Reply { stop, value }, None).await
            }
        });
    }

    async fn failing(self, reason: String, tree: &TreeContext, socket: OwnedFd) {
        let stop = tree.check_active().err();
        sent(match self {
            Self::Run => {
                let value = Answer::unrun(reason);
                reply(socket, &Reply { stop, value }, None).await
            }
            Self::Act => {
                let value = Acted::Failed {
                    message: reason,
                    status: ExitCode::FAILURE.get(),
                };
                reply(socket, &Reply { stop, value }, None).await
            }
            Self::Jobs => {
                let value = jobs::Served::Failed(reason);
                reply(socket, &Reply { stop, value }, None).await
            }
        });
    }
}

fn sent(answered: Result<(), ProtocolError>) {
    if let Err(error) = answered {
        tracing::debug!(name: "shell.script_process.unanswered", cause = %error_chain(&error), "shell.script_process.unanswered");
    }
}

pub(crate) struct Script<'a> {
    pub(crate) invoker: &'a dyn CapabilityInvoker,
    pub(crate) budget: Budget,
}

fn start(work: Work, limits: Limits, audience: Audience, tree: &TreeContext) -> Start {
    Start {
        work,
        audience,
        limits,
        tree_limits: *tree.limits(),
        remaining: tree.remaining(),
        calls_used: tree.calls().used(),
        calls_maximum: tree.calls().maximum(),
        shell_threads: tree.shell_threads().maximum(),
        tool_output: tree.tool_output.as_deref().cloned(),
    }
}

fn connect(
    start: &Start,
    attached: Option<OwnedFd>,
    tree: &TreeContext,
) -> Result<Connection, ProcessError> {
    let program = EXECUTABLE.get().ok_or(ProcessError::NoExecutable)?;
    let (ours, theirs) = Streams::socket_pair().map_err(|error| unstarted(&error))?;
    let link = linked(
        &ours,
        Arc::new(Mutex::new(
            "shell.commands",
            crate::CommandSummary::default(),
        )),
    )?;
    let process = ScriptProcess::spawn(program, theirs)?;
    let sent: Vec<_> = attached.into_iter().collect();
    let control = tree.shell_threads().runtime().block_on(async {
        let descriptors: Vec<_> = sent.iter().map(|fd| fd.as_fd()).collect();
        let mut control = framed(ours).map_err(|error| unstarted(&error))?;
        control
            .write_frame(start, &descriptors, to_process())
            .await
            .map_err(|error| unstarted(&error))?;
        Ok(control)
    })?;
    Ok(Connection {
        control,
        link,
        process: Some(process),
        sent,
    })
}

impl Script<'_> {
    fn start(&self, text: &str, prev: Option<&str>, tree: &TreeContext) -> Start {
        let work = Work::Script {
            text: text.to_owned(),
            prev: prev.map(str::to_owned),
            surface: Surface::of(self.invoker),
        };
        start(work, self.budget.limits, self.budget.audience, tree)
    }

    pub(crate) fn run(self, text: &str, prev: Option<&str>) -> ScriptOutcome {
        let tree = self.budget.tree().clone();
        let calls_before = tree.calls().used();
        let jobs = self.invoker.job_control();
        let (mut output, end) = self.in_a_process(text, prev, None);
        let whole = output.take_whole();
        if let Some(jobs) = jobs {
            for receipt in output.take_job_receipts(whole.as_ref()) {
                jobs.showed_job_output(&receipt);
            }
        }
        ScriptOutcome {
            output: output.render(),
            truncated: output.is_truncated(),
            whole,
            exit_code: end.exit,
            failed_commands: end.failed_commands,
            capability_calls: tree.calls().used().saturating_sub(calls_before),
            steps: tree.steps(),
        }
    }

    pub(crate) fn in_a_process(
        self,
        text: &str,
        prev: Option<&str>,
        stdin: Option<UnixStream>,
    ) -> (OutputBuffer, ScriptEnd) {
        let mut output = self.budget.output();
        let (end, _) = self.supervised(&mut output, None, |script, tree| {
            let start = script.start(text, prev, tree);
            let connection = connect(&start, stdin.map(OwnedFd::from), tree)?;
            tree.process = Some(connection.link.clone());
            Ok(connection)
        });
        (output, end)
    }

    pub(crate) fn joining(
        self,
        text: &str,
        process: &ProcessLink,
        stdin: Option<UnixStream>,
    ) -> (OutputBuffer, ScriptEnd) {
        let mut output = self.budget.output();
        let (end, _) = self.supervised(&mut output, None, |script, tree| {
            let start = script.start(text, None, tree);
            let (ours, theirs) = Streams::socket_pair().map_err(|error| unstarted(&error))?;
            let link = linked(&ours, Arc::clone(&process.commands))?;
            let sent: Vec<_> = std::iter::once(theirs)
                .chain(stdin)
                .map(OwnedFd::from)
                .collect();
            let control = tree.shell_threads().runtime().block_on(async {
                let message = ToProcess::Child(Box::new(start));
                let descriptors: Vec<_> = sent.iter().map(|fd| fd.as_fd()).collect();
                tell(process, &message, &descriptors)
                    .await
                    .map_err(|error| unstarted(&error))?;
                framed(ours).map_err(|error| unstarted(&error))
            })?;
            Ok(Connection {
                control,
                link,
                process: None,
                sent,
            })
        });
        (output, end)
    }

    fn supervised(
        self,
        output: &mut OutputBuffer,
        job: Option<&dyn crate::JobControl>,
        connect: impl FnOnce(&Self, &mut TreeContext) -> Result<Connection, ProcessError>,
    ) -> (ScriptEnd, Returned) {
        let (over, signal) = CancelSignal::pair();
        let mut tree = self.budget.tree().clone().with_parent_cancel(signal);
        let connected = tree
            .check_active()
            .map_err(FatalError::Limit)
            .and_then(|()| connect(&self, &mut tree).map_err(FatalError::Process));
        let stopped_calls = dekopon_concurrency::Mutex::new("shell.stopped_calls", Vec::new());
        let desk = jobs::Desk::new();
        let mut commands = crate::CommandSummary::default();
        let mut returned = Returned::default();
        let host = Host {
            job,
            invoker: self.invoker,
            limits: self.budget.limits,
            tree: &tree,
            over: &over,
            stopped_calls: &stopped_calls,
            desk: &desk,
        };
        let ended = connected.and_then(|mut connection| {
            let shared = Arc::clone(&connection.link.commands);
            let mut replay = Replay::new(&shared);
            #[expect(
                clippy::disallowed_methods,
                reason = "owner: this run, which joins every command thread before returning; bound: one ShellThreads permit each"
            )]
            let result = thread::scope(|scope| {
                let end = tree.shell_threads().runtime().block_on(host.serve(
                    scope,
                    &mut connection,
                    output,
                    &mut replay,
                    &mut returned,
                ));
                let status = match &mut connection.process {
                    Some(process) => process.end(),
                    None => Ok(None),
                };
                let ended = concluded(end, status);
                if ended.is_err() {
                    over.cancel();
                }
                ended
            });
            if let Err(fatal) = &result {
                replay.close_all(fatal);
            }
            if connection.process.is_some() {
                commands = std::mem::take(&mut *shared.lock());
            }
            result
        });
        let mut end = match ended {
            Ok(end) => end,
            Err(fatal) => {
                output.push_stopped(&std::mem::take(&mut *stopped_calls.lock()));
                output.diagnostic(&fatal_message(&fatal));
                ScriptEnd {
                    exit: fatal_exit_code(&fatal),
                    failed_commands: crate::ScriptFailures::stopped(&fatal),
                }
            }
        };
        end.failed_commands.commands = commands;
        output.finish();
        (end, returned)
    }
}

pub struct StartedSeed {
    connection: Connection,
    copied: OwnedFd,
    seed: JobSeed,
    limits: Limits,
}

impl StartedSeed {
    pub(crate) fn new(
        seed: JobSeed,
        limits: Limits,
        tree: &TreeContext,
    ) -> Result<Self, JobRefusal> {
        let JobSeed {
            part, variables, ..
        } = &seed;
        let work = Work::Job {
            part: part.clone(),
            variables: variables.bytes,
        };
        let start = start(work, limits, Audience::Model, tree);
        let connected = variables
            .file
            .try_clone()
            .map_err(|error| unstarted(&error))
            .and_then(|file| connect(&start, Some(file.into()), tree));
        let refused = |fatal: &FatalError| {
            dekopon_core::warn_event!(
                event: "shell_job_uncopied",
                class: fatal_outcome(fatal),
                error = fatal_message(fatal)
            );
            JobRefusal::Uncopied
        };
        let mut connection = connected.map_err(|error| refused(&FatalError::Process(error)))?;
        let starter = seed.tree();
        let received = starter.shell_threads().runtime().block_on(async {
            tokio::select! {
                received = connection
                    .control
                    .read_frame_when_ready::<Message>(FrameLimits::default()) => Ok(received),
                limit = stopped(starter) => Err(limit),
            }
        })?;
        let end = match received {
            Ok((Message::Copied, sockets)) => match sockets.into_iter().next() {
                Some(copied) => {
                    connection.sent.clear();
                    return Ok(Self {
                        connection,
                        copied,
                        seed,
                        limits,
                    });
                }
                None => End::Unreadable("it came without its socket".to_owned()),
            },
            Ok(_) => End::Unreadable("it spoke before it had its copy".to_owned()),
            Err(ProtocolError::Io { .. }) => End::Gone,
            Err(error) => End::Unreadable(error_chain(&error)),
        };
        let status = match &mut connection.process {
            Some(process) => process.end(),
            None => Ok(None),
        };
        Err(match concluded(end, status) {
            Ok(_exit) => JobRefusal::Uncopied,
            Err(fatal) => refused(&fatal),
        })
    }

    #[must_use]
    pub const fn seed(&self) -> &JobSeed {
        &self.seed
    }

    #[must_use]
    pub fn run(self, invoker: &dyn CapabilityInvoker, tree: &TreeContext) -> SeedOutcome {
        let Self {
            connection,
            copied,
            seed,
            limits,
        } = self;
        let JobSeed {
            progress,
            files: wanted,
            variables,
            ..
        } = seed;
        // The process has read them, and an open file keeps its space on the disk.
        drop(variables);
        let mut output = OutputBuffer::for_job(progress, seed.part.routing);
        let script = Script {
            invoker,
            budget: Budget::start_tree(limits, tree.clone()),
        };
        let (end, Returned { assets, files }) =
            script.supervised(&mut output, invoker.job_control(), |script, tree| {
                // Never its starter's process, which it outlives.
                tree.process = Some(connection.link.clone());
                let surface = Reply {
                    stop: tree.check_active().err(),
                    value: Surface::of(script.invoker),
                };
                tree.shell_threads()
                    .runtime()
                    .block_on(reply(copied, &surface, None))
                    .map_err(|error| unstarted(&error))?;
                Ok(connection)
            });
        if let (Some(stored), Some(held)) = (files, wanted.upgrade()) {
            held.get_or_init(|| stored);
        }
        SeedOutcome {
            assets,
            failed_commands: end.failed_commands,
            exit_code: end.exit,
            output,
        }
    }
}

fn unstarted(error: &dyn std::error::Error) -> ProcessError {
    ProcessError::Unstarted(error_chain(error))
}

fn linked(
    socket: &UnixStream,
    commands: Arc<Mutex<crate::CommandSummary>>,
) -> Result<ProcessLink, ProcessError> {
    let copy = socket.try_clone().map_err(|error| unstarted(&error))?;
    Ok(ProcessLink {
        commands,
        socket: Arc::new(AsyncMutex::backpressure(
            "shell.script_process.link",
            OwnedFd::from(copy),
        )),
    })
}

fn concluded(
    end: End,
    process: std::io::Result<Option<(ExitStatus, String)>>,
) -> Result<ScriptEnd, FatalError> {
    let failed = match end {
        End::Finished(end) => return Ok(end),
        End::Stopped(limit) => return Err(FatalError::Limit(limit)),
        End::Unreadable(cause) => FatalError::Process(ProcessError::Unreadable(cause)),
        End::Gone => match &process {
            Ok(Some((status, stderr))) => {
                let aborted = status.signal() == Some(rustix::process::Signal::ABORT.as_raw());
                if aborted && stderr.contains("memory allocation of ") {
                    FatalError::OutOfMemory
                } else if aborted && stderr.contains("has overflowed its stack") {
                    FatalError::Process(ProcessError::StackOverflow)
                } else {
                    FatalError::Process(ProcessError::Ended(*status))
                }
            }
            Ok(None) => FatalError::Process(ProcessError::Unreadable("it was gone".to_owned())),
            Err(error) => FatalError::Process(ProcessError::Unreadable(error_chain(error))),
        },
    };
    let (status, stderr) = process.ok().flatten().unzip();
    dekopon_core::warn_event!(
        event: "shell_script_process_failed",
        class: fatal_outcome(&failed),
        process.status = status.map(|status| status.to_string()),
        process.stderr = stderr
    );
    Err(failed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_refused_allocation_is_reported_as_too_little_memory() {
        let killed = rustix::process::Signal::KILL.as_raw();
        let aborted = rustix::process::Signal::ABORT.as_raw();
        let overflow = "\nthread 'sh-script' (123) has overflowed its stack\nfatal runtime error: stack overflow, aborting\n";
        let ended =
            |signal: i32| FatalError::Process(ProcessError::Ended(ExitStatus::from_raw(signal)));
        for (signal, stderr, expected) in [
            (
                aborted,
                "memory allocation of 268435456 bytes failed",
                FatalError::OutOfMemory,
            ),
            (
                aborted,
                overflow,
                FatalError::Process(ProcessError::StackOverflow),
            ),
            (aborted, "", ended(aborted)),
            (killed, overflow, ended(killed)),
            (killed, "", ended(killed)),
        ] {
            let status = ExitStatus::from_raw(signal);
            let failed = concluded(End::Gone, Ok(Some((status, stderr.to_owned())))).unwrap_err();
            assert_eq!(failed, expected, "{stderr}");
            assert_eq!(fatal_exit_code(&failed), ExitCode::SYNTAX);
        }
    }
}

#[cfg(all(test, target_os = "macos"))]
mod stream_tests {
    use std::{
        collections::VecDeque,
        io::{ErrorKind, Read as _},
        os::{fd::AsFd as _, unix::net::UnixStream},
        path::Path,
    };

    use dekopon_broker_protocol::{DescriptorStream, FrameLimits};

    use super::ScriptProcess;
    use crate::Streams;

    const LIVING_WORKERS: usize = 16;

    fn held_open_beside(starts: usize, mut open: impl FnMut() -> Vec<UnixStream>) -> usize {
        std::thread::scope(|scope| {
            let workers = scope.spawn(|| {
                let mut living = VecDeque::new();
                for _ in 0..starts {
                    let (_ours, control) = Streams::socket_pair().unwrap();
                    living.push_back(ScriptProcess::spawn(Path::new("/bin/cat"), control).unwrap());
                    if living.len() > LIVING_WORKERS {
                        living.pop_front();
                    }
                }
            });
            let mut held = 0;
            while !workers.is_finished() {
                let readers = open();
                // A worker halfway through its start holds every descriptor until it execs.
                let _no_start_is_halfway = dekopon_core::SPAWN_LOCK.lock();
                for mut reader in readers {
                    reader.set_nonblocking(true).unwrap();
                    match reader.read(&mut [0]) {
                        Ok(0) => {}
                        Err(error) if error.kind() == ErrorKind::WouldBlock => held += 1,
                        other => panic!("expected the end of the stream: {other:?}"),
                    }
                }
            }
            workers.join().unwrap();
            held
        })
    }

    #[test]
    fn a_stream_ends_once_its_writer_closes_while_workers_start() {
        let made = held_open_beside(1200, || {
            (0..64)
                .map(|_| {
                    let (reader, _closed) = Streams::socket_pair().unwrap();
                    reader
                })
                .collect()
        });

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (mut sender, mut receiver) = runtime.block_on(async {
            let (sender, receiver) = tokio::net::UnixStream::pair().unwrap();
            (
                DescriptorStream::new(sender),
                DescriptorStream::new(receiver),
            )
        });
        let received = held_open_beside(3000, || {
            let (reader, writer) = Streams::socket_pair().unwrap();
            runtime.block_on(async {
                sender
                    .write_frame(&(), &[writer.as_fd()], FrameLimits::default())
                    .await
                    .unwrap();
                let ((), descriptors) = receiver.read_frame(FrameLimits::default()).await.unwrap();
                assert_eq!(descriptors.len(), 1);
            });
            drop(writer);
            vec![reader]
        });

        assert_eq!(
            (made, received),
            (0, 0),
            "streams held open (made, received)"
        );
    }
}
