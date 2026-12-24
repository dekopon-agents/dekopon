use std::{
    collections::BTreeMap,
    io::Read as _,
    os::{
        fd::{AsFd as _, OwnedFd},
        unix::{
            net::UnixStream,
            process::{CommandExt as _, ExitStatusExt as _},
        },
    },
    path::PathBuf,
    process::{Child, Command, ExitStatus, Stdio},
    thread::{self, Scope},
    time::Duration,
};

use dekopon_broker_protocol::{DescriptorStream, FrameLimits, ProtocolError};
use dekopon_core::{env_file::SCRIPT_PROCESS_MARKER, error_chain, tool_output::Strategy};
use dekopon_process::{
    CancelHandle, CancelSignal, ExitCode, LimitExceeded, Limits, RetainedBytes, ThreadName,
    TreeContext, Unused,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;

use crate::{
    CapabilityCallResult, CapabilityInvoker, RunCall, RunResult, ScriptOutcome, Streams,
    builtins::FatalError,
    interp::{
        fatal_message, stopped_call,
        telemetry::{
            fatal_exit_code, fatal_outcome,
            relay::{Replay, TraceEvent},
        },
    },
    jq_worker,
    limits::OutputBuffer,
};

pub(crate) mod worker;

const COMMAND_THREAD: ThreadName = ThreadName::new("sh-command");
const STDERR_BYTES: u64 = 4096;
const LENT_STEPS: u64 = 1024;
const LENT_BYTES: u64 = 256 * 1024;

#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub(crate) enum ProcessError {
    #[error("no program was supplied to run the script in")]
    NoExecutable,
    #[error("the script's process could not start: {0}")]
    Unstarted(String),
    #[error(
        "the script's process ended early ({0}). If this repeats, the gateway's machine may be short of memory: have the script do less at once."
    )]
    Ended(ExitStatus),
    #[error("what the script's process sent could not be read: {0}")]
    Unreadable(String),
}

#[derive(Deserialize, Serialize)]
struct Start {
    script: String,
    prev: Option<String>,
    limits: Limits,
    tree_limits: Limits,
    remaining: Duration,
    calls_used: u32,
    calls_maximum: u32,
    shell_threads: u32,
    tool_output: Option<Strategy>,
    executable: PathBuf,
    participant: Option<String>,
    granted: Vec<String>,
    command_words: Vec<String>,
    local_progress: bool,
}

#[derive(Deserialize, Serialize)]
enum Message {
    Trace(TraceEvent),
    Print(String),
    Run { span: Option<u64>, call: RunCall },
    Borrow { kind: Borrowed, short: u64 },
    Return(Unused),
    Help,
    Describe(String),
    Note { text: String, eta: Option<Duration> },
    Ended { exit: u8 },
}

#[derive(Clone, Copy, Deserialize, Serialize)]
enum Borrowed {
    Steps,
    ValueBytes,
}

#[derive(Deserialize, Serialize)]
enum Ran {
    Invoked { capability: String },
    Returned,
    Uncertain,
}

#[derive(Deserialize, Serialize)]
struct Answer {
    ran: Ran,
    result: CapabilityCallResult,
}

fn framed(socket: UnixStream) -> std::io::Result<DescriptorStream> {
    socket.set_nonblocking(true)?;
    tokio::net::UnixStream::from_std(socket).map(DescriptorStream::new)
}

async fn answer<T: Serialize>(socket: OwnedFd, value: &T) -> Result<(), ProtocolError> {
    framed(UnixStream::from(socket))
        .map_err(|source| ProtocolError::Io { source })?
        .write_frame(value, &[], FrameLimits::default())
        .await
}

struct ScriptProcess(Option<Child>);

impl ScriptProcess {
    fn spawn(control: UnixStream) -> Result<Self, ProcessError> {
        let path = jq_worker::executable().ok_or(ProcessError::NoExecutable)?;
        let mut command = Command::new(path);
        command
            .env_clear()
            .env(SCRIPT_PROCESS_MARKER, "1")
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

    // The group outlives its leader until the leader is waited for, so a `jq` it left goes too.
    fn kill(child: &Child) {
        let group = rustix::process::Pid::from_child(child);
        if let Err(error) =
            rustix::process::kill_process_group(group, rustix::process::Signal::KILL)
        {
            tracing::debug!(cause = %error, "shell.script_process.kill_failed");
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
            tracing::debug!(cause = %error, "shell.script_process.wait_failed");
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
    value_bytes: RetainedBytes,
}

impl<'env> Loans<'env> {
    fn new(tree: &'env TreeContext) -> Result<Self, LimitExceeded> {
        Ok(Self {
            tree,
            steps: 0,
            value_bytes: tree.retain(0)?,
        })
    }

    fn lend(&mut self, kind: Borrowed, short: u64) -> Option<u64> {
        match kind {
            Borrowed::Steps => {
                let granted = self.tree.lend_steps(short, LENT_STEPS)?;
                self.steps = self.steps.saturating_add(granted);
                Some(granted)
            }
            Borrowed::ValueBytes => self.value_bytes.lend(short, LENT_BYTES),
        }
    }

    fn settle(&mut self, unused: Unused) {
        let steps = unused.steps.min(self.steps);
        self.steps -= steps;
        self.tree.return_steps(steps);
        self.value_bytes
            .shrink(unused.value_bytes.min(self.value_bytes.bytes()));
    }
}

enum End {
    Finished(ExitCode),
    Stopped(LimitExceeded),
    Gone,
    Unreadable(String),
}

#[derive(Clone, Copy)]
struct Host<'env> {
    invoker: &'env dyn CapabilityInvoker,
    tree: &'env TreeContext,
    over: &'env CancelHandle,
    stopped_calls: &'env dekopon_concurrency::Mutex<Vec<String>>,
}

impl<'env> Host<'env> {
    async fn stopped(self) -> LimitExceeded {
        tokio::select! {
            () = self.tree.cancelled() => {}
            () = tokio::time::sleep(self.tree.remaining()) => {}
        }
        self.tree
            .check_active()
            .err()
            .unwrap_or(LimitExceeded::Deadline {
                timeout_ms: self.tree.limits().timeout.as_millis(),
            })
    }

    async fn serve<'scope>(
        self,
        scope: &'scope Scope<'scope, 'env>,
        control: &mut DescriptorStream,
        process: &ScriptProcess,
        output: &mut OutputBuffer,
        replay: &mut Replay,
    ) -> End {
        let mut loans = match Loans::new(self.tree) {
            Ok(loans) => loans,
            Err(limit) => return End::Stopped(limit),
        };
        let stopped = self.stopped();
        tokio::pin!(stopped);
        let mut limit = None;
        loop {
            let next = control.read_frame_when_ready::<Message>(FrameLimits::default());
            tokio::pin!(next);
            let received = tokio::select! {
                biased;
                reached = &mut stopped, if limit.is_none() => {
                    limit = Some(reached);
                    if let Some(child) = &process.0 {
                        ScriptProcess::kill(child);
                    }
                    // What it printed and traced before it was killed is still in the socket.
                    next.await
                }
                received = &mut next => received,
            };
            let (message, mut descriptors) = match (received, limit) {
                (Ok(received), _) => received,
                (Err(_), Some(limit)) => return End::Stopped(limit),
                (Err(ProtocolError::Io { source }), None) => {
                    tracing::debug!(cause = %source, "shell.script_process.gone");
                    return End::Gone;
                }
                (Err(error), None) => return End::Unreadable(error_chain(&error)),
            };
            let mut descriptors = descriptors.drain(..);
            match message {
                Message::Trace(event) => replay.apply(event),
                Message::Print(text) => output.push_fragment(&text),
                Message::Run { span, call } => {
                    let (Some(reply), Some(stdout)) = (descriptors.next(), descriptors.next())
                    else {
                        return End::Unreadable("a command came without its streams".to_owned());
                    };
                    let stdin = descriptors.next();
                    if limit.is_none() {
                        let span = replay.span(span);
                        let streams = Streams { stdin, stdout };
                        if let Err(end) = self.start(scope, span, call, streams, reply).await {
                            return end;
                        }
                    }
                }
                Message::Borrow { kind, short } => {
                    if let Some(reply) = descriptors.next() {
                        sent(answer(reply, &loans.lend(kind, short)).await);
                    }
                }
                Message::Return(unused) => loans.settle(unused),
                Message::Help => {
                    if let Some(reply) = descriptors.next() {
                        sent(answer(reply, &self.invoker.command_word_help()).await);
                    }
                }
                Message::Describe(capability) => {
                    if let Some(reply) = descriptors.next() {
                        let description = self.invoker.describe(&capability);
                        sent(answer(reply, &description.map(|page| page.description)).await);
                    }
                }
                Message::Note { text, eta } => self.invoker.note(&text, eta),
                Message::Ended { exit } => return End::Finished(ExitCode::from(exit)),
            }
        }
    }

    async fn start<'scope>(
        self,
        scope: &'scope Scope<'scope, 'env>,
        span: tracing::Span,
        call: RunCall,
        streams: Streams,
        reply: OwnedFd,
    ) -> Result<(), End> {
        // Ending the check here, unanswered, is what keeps a later stage from reading a refused
        // command's empty output as its answer.
        let [permit] = self.tree.shell_threads().reserve().map_err(End::Stopped)?;
        let unstarted = reply.try_clone().map_err(|error| {
            End::Unreadable(format!(
                "a command's streams could not be opened: {}",
                error_chain(&error)
            ))
        })?;
        self.tree.calls().charge().map_err(End::Stopped)?;
        let dispatcher = tracing::dispatcher::get_default(Clone::clone);
        let started = permit.spawn(scope, COMMAND_THREAD, move || {
            tracing::dispatcher::with_default(&dispatcher, || {
                span.in_scope(|| self.run(call, streams, reply))
            })
        });
        if let Err(error) = started {
            self.tree.calls().refund();
            let failed = Answer {
                ran: Ran::Returned,
                result: CapabilityCallResult::Denied {
                    reason: format!("its call thread could not start: {error}"),
                },
            };
            sent(answer(unstarted, &failed).await);
        }
        Ok(())
    }

    fn run(self, call: RunCall, streams: Streams, reply: OwnedFd) {
        let _cancel = CancelOnPanic(self.over);
        let word = call.word.clone();
        let result = self.invoker.run(call, streams, self.tree);
        let over = self.tree.check_active().is_err();
        if over {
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
        };
        if over {
            // The process is about to be killed; an answer could let it go on first.
            return;
        }
        let mut finished = Answer { ran, result };
        self.tree.shell_threads().runtime().block_on(async {
            let mut reply = match framed(UnixStream::from(reply)) {
                Ok(reply) => reply,
                Err(source) => return sent(Err(ProtocolError::Io { source })),
            };
            let mut written = reply.write_frame(&finished, &[], FrameLimits::default()).await;
            if let Err(ProtocolError::FrameTooLarge { maximum, .. }) = &written {
                finished.result = CapabilityCallResult::Denied {
                    reason: format!(
                        "it ran, but its answer is over the {maximum}-byte limit for one message; do not run it again to see it"
                    ),
                };
                written = reply.write_frame(&finished, &[], FrameLimits::default()).await;
            }
            sent(written);
        });
    }
}

fn sent(answered: Result<(), ProtocolError>) {
    if let Err(error) = answered {
        tracing::debug!(cause = %error_chain(&error), "shell.script_process.unanswered");
    }
}

fn start_frame(
    script: &str,
    prev: Option<&str>,
    invoker: &dyn CapabilityInvoker,
    limits: Limits,
    tree: &TreeContext,
) -> Result<Start, ProcessError> {
    Ok(Start {
        script: script.to_owned(),
        prev: prev.map(str::to_owned),
        limits,
        tree_limits: *tree.limits(),
        remaining: tree.remaining(),
        calls_used: tree.calls().used(),
        calls_maximum: tree.calls().maximum(),
        shell_threads: tree.shell_threads().maximum(),
        tool_output: tree.tool_output.as_deref().cloned(),
        executable: jq_worker::executable()
            .cloned()
            .ok_or(ProcessError::NoExecutable)?,
        participant: invoker.participant_handle().map(str::to_owned),
        granted: invoker.granted(),
        command_words: invoker.command_words(),
        local_progress: invoker.has_local_progress(),
    })
}

fn launch(
    start: &Start,
    tree: &TreeContext,
) -> Result<(ScriptProcess, DescriptorStream), ProcessError> {
    let unstarted = |error: &dyn std::error::Error| ProcessError::Unstarted(error_chain(error));
    let (ours, theirs) = Streams::socket_pair().map_err(|error| unstarted(&error))?;
    let process = ScriptProcess::spawn(theirs)?;
    tree.shell_threads().runtime().block_on(async {
        let mut control = framed(ours).map_err(|error| unstarted(&error))?;
        control
            .write_frame(start, &[], FrameLimits::default())
            .await
            .map_err(|error| unstarted(&error))?;
        Ok((process, control))
    })
}

pub(crate) fn run(
    script: &str,
    prev: Option<&str>,
    invoker: &dyn CapabilityInvoker,
    limits: Limits,
    tree: TreeContext,
) -> ScriptOutcome {
    if let Err(limit) = tree.check_active() {
        return ScriptOutcome::refused(limit);
    }
    let calls_before = tree.calls().used();
    let (over, signal) = CancelSignal::pair();
    let tree = tree.with_parent_cancel(signal);
    let stopped_calls = dekopon_concurrency::Mutex::new("shell.stopped_calls", Vec::new());
    let mut output = OutputBuffer::new(&limits);
    let mut replay = Replay::default();
    let host = Host {
        invoker,
        tree: &tree,
        over: &over,
        stopped_calls: &stopped_calls,
    };
    let launched =
        start_frame(script, prev, invoker, limits, &tree).and_then(|start| launch(&start, &tree));
    let ended = launched.map_err(FatalError::Process).and_then(|(mut process, mut control)| {
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: this run, which joins every command thread before returning; bound: one ShellThreads permit each"
        )]
        thread::scope(|scope| {
            let end = tree.shell_threads().runtime().block_on(host.serve(
                scope,
                &mut control,
                &process,
                &mut output,
                &mut replay,
            ));
            let ended = concluded(end, process.end());
            over.cancel();
            ended
        })
    });
    let exit_code = match ended {
        Ok(exit_code) => exit_code,
        Err(fatal) => {
            replay.close_all(fatal_outcome(&fatal));
            output.push_stopped(&stopped_calls.into_inner());
            output.push_block(&fatal_message(&fatal));
            fatal_exit_code(&fatal)
        }
    };
    output.finish();
    ScriptOutcome {
        output: output.render(),
        truncated: output.is_truncated(),
        whole: None,
        exit_code,
        capability_calls: tree.calls().used().saturating_sub(calls_before),
        steps: tree.steps(),
    }
}

fn concluded(
    end: End,
    process: std::io::Result<Option<(ExitStatus, String)>>,
) -> Result<ExitCode, FatalError> {
    let failed = match end {
        End::Finished(exit) => return Ok(exit),
        End::Stopped(limit) => return Err(FatalError::Limit(limit)),
        End::Unreadable(cause) => FatalError::Process(ProcessError::Unreadable(cause)),
        End::Gone => match &process {
            // Rust says this and aborts when the system or the allocator refuses it memory.
            Ok(Some((status, stderr)))
                if status.signal() == Some(rustix::process::Signal::ABORT.as_raw())
                    && stderr.contains("memory allocation of ") =>
            {
                FatalError::OutOfMemory
            }
            Ok(Some((status, _))) => FatalError::Process(ProcessError::Ended(*status)),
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
        let ended =
            |signal: i32| FatalError::Process(ProcessError::Ended(ExitStatus::from_raw(signal)));
        for (signal, stderr, expected) in [
            (
                aborted,
                "memory allocation of 268435456 bytes failed",
                FatalError::OutOfMemory,
            ),
            (aborted, "stack overflow", ended(aborted)),
            (killed, "", ended(killed)),
        ] {
            let status = ExitStatus::from_raw(signal);
            let failed = concluded(End::Gone, Ok(Some((status, stderr.to_owned())))).unwrap_err();
            assert_eq!(failed, expected, "{stderr}");
            assert_eq!(fatal_exit_code(&failed), ExitCode::SYNTAX);
        }
    }
}
