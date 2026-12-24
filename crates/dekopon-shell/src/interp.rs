use crate::interp::telemetry::StageObservation;
use dekopon_process::pipe::{self, PipeReader, PipeWriter, ReadOutcome, WriteOutcome};
use dekopon_process::{
    ExitCode, JobId, JobOutcome, LimitExceeded, Limits, ShellThreads, ThreadName, ThreadPermit,
    TreeContext,
};
mod array;
use array::{Binding, TextAccess, TextIndex};
mod case_pattern;
mod ifs;
use case_pattern::PatternChar;
mod file_operand;
pub(crate) use file_operand::reads_workspace;
mod nesting;
mod several_files;
pub(crate) mod stage_out;
mod unset;
use ifs::{Action, Boundary, Ifs, Kind};
use several_files::{Reading, Several, status_of};
use stage_out::{Destination, OutputMode, StageOut, WriteTarget};

use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    io::Write,
    os::{fd::OwnedFd, unix::net::UnixStream},
    sync::{
        Arc,
        atomic::{self, AtomicBool},
    },
    thread::{self, Scope, ScopedJoinHandle},
};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::{
    CapabilityCallResult, CapabilityInvoker, JobRefusal, JobSeed,
    ast::{
        AndOr, AndOrList, ArithBinaryOp, ArithExpr, ArithUnaryOp, Assigned, Assignment, Background,
        CaseStatement, Command, Conditional, ConditionalTest, DEV_NULL, ForLoop, HereDocument,
        IfStatement, Index, ListItem, Modifier, Parameter, Pattern, Pipeline, Program, Redirect,
        RedirectTarget, SimpleCommand, Statement, Stream, WhileLoop, Word, WordPart,
    },
    builtins::{
        self, Builtin, BuiltinContext, CommandFailure, CommandResult, ControlWord, FatalError,
        Resolution, xargs,
    },
    job::{
        Change, Collection, Files, FinishedFile, FinishedFiles, JobPart, LocalJobs, ReturnedFile,
        ReturnedFiles, ScriptJobs, Started, Stored, Writer, WrittenFiles,
    },
    limits::{Budget, OutputBuffer},
    parser::{
        ParseError, Refusal, Script, expanded_pattern, parse_subscript, pattern_metacharacter,
    },
    value::display,
};

use telemetry::CommandKind;

#[cfg(test)]
mod local_snapshot_tests;
pub(crate) mod telemetry;

const DEFAULT_IFS: &str = " \t\n";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Flow {
    Normal,
    Break(u32),
    Continue(u32),
    Return(ExitCode),
    Exit(ExitCode),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StatusOrigin {
    Checked,
    Exempt,
}

enum Executed {
    Result(CommandResult),
    Flow(Flow),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct ShellOptions {
    errexit: bool,
    nounset: bool,
    pipefail: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Sink {
    Value,
    Diagnostics,
    Discard,
    Buffer { name: String, append: bool },
}

#[derive(Debug)]
enum StageInput {
    Inherited,
    Piped(PipeReader<StageObservation>),
}

enum BuiltinMode {
    Help,
    Run,
}

enum ParsedStream<'a> {
    Cat(&'a [String]),
    Base64(&'a [String]),
    Lines(builtins::text::lines::Selection),
    Headed(
        builtins::text::lines::Selection,
        builtins::text::lines::Heading<'a>,
    ),
    Text(builtins::text::stream::Operation),
    TextIn(
        &'a builtins::text::stream::Operation,
        builtins::text::stream::InFile<'a>,
    ),
    Extra(builtins::text::extra::Operation),
    WcRow(
        builtins::text::extra::WcColumns,
        &'a str,
        &'a mut builtins::text::extra::WcCounts,
    ),
    Jq(builtins::jq::Options),
    Awk(builtins::awk::Options),
    Number(&'a mut builtins::misc::LineNumbers),
}

impl ParsedStream<'_> {
    fn run(
        self,
        input: builtins::awk::StageReader<'_>,
        budget: &mut Budget,
        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<ExitCode, CommandFailure> {
        match self {
            Self::Awk(options) => {
                return builtins::awk::run_stream(options, input, budget, emit)
                    .map_err(CommandFailure::from);
            }
            Self::Cat(_)
            | Self::Base64(_)
            | Self::Lines(_)
            | Self::Headed(..)
            | Self::Text(_)
            | Self::TextIn(..)
            | Self::Extra(_)
            | Self::WcRow(..)
            | Self::Jq(_)
            | Self::Number(_) => {}
        }
        let (mut reader, _charge) = input.open();
        match self {
            Self::Lines(selection) => {
                builtins::text::lines::run(selection, &mut reader, budget, emit)
                    .map(|()| ExitCode::SUCCESS)
            }
            Self::Headed(selection, heading) => {
                builtins::text::lines::run_headed(selection, heading, &mut reader, budget, emit)
                    .map(|()| ExitCode::SUCCESS)
            }
            Self::Text(operation) => {
                builtins::text::stream::run_parsed(&operation, None, &mut reader, budget, emit)
            }
            Self::TextIn(operation, file) => {
                builtins::text::stream::run_parsed(operation, Some(file), &mut reader, budget, emit)
            }
            Self::WcRow(columns, name, total) => {
                builtins::text::extra::wc_row(columns, (name, total), &mut reader, budget, emit)
                    .map(|()| ExitCode::SUCCESS)
            }
            Self::Extra(operation) => {
                builtins::text::extra::run_parsed(operation, &mut reader, budget, emit)
            }
            Self::Jq(options) => {
                builtins::jq::stream(options, &mut reader, budget, emit).map(|()| ExitCode::SUCCESS)
            }
            Self::Base64(arguments) => {
                builtins::encode::stream(arguments, &mut reader, budget, emit)
                    .map(|()| ExitCode::SUCCESS)
            }
            Self::Number(numbers) => numbers
                .number(&mut reader, budget, emit)
                .map(|()| ExitCode::SUCCESS),
            Self::Cat(_) => {
                while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
                    budget.charge_step()?;
                    if !emit(&chunk)? {
                        break;
                    }
                }
                Ok(ExitCode::SUCCESS)
            }
            Self::Awk(_) => unreachable!("handled before opening inherited input"),
        }
    }

    fn failure_status(&self) -> ExitCode {
        match self {
            Self::Text(operation) => operation.failure_status(),
            Self::TextIn(operation, _) => operation.failure_status(),
            Self::Cat(_)
            | Self::Base64(_)
            | Self::Lines(_)
            | Self::Headed(..)
            | Self::Extra(_)
            | Self::WcRow(..)
            | Self::Jq(_)
            | Self::Awk(_)
            | Self::Number(_) => ExitCode::FAILURE,
        }
    }

    fn slice(&self) -> Vec<String> {
        use builtins::text::lines::Selection;
        match self {
            Self::Lines(Selection::First(count)) | Self::Headed(Selection::First(count), _) => {
                vec!["--lines".to_owned(), format!("1:{count}")]
            }
            Self::Lines(Selection::FirstBytes(count))
            | Self::Headed(Selection::FirstBytes(count), _) => {
                vec!["--limit".to_owned(), count.to_string()]
            }
            Self::Lines(
                Selection::Last(_)
                | Selection::LastBytes(_)
                | Selection::From(_)
                | Selection::FromByte(_),
            )
            | Self::Headed(
                Selection::Last(_)
                | Selection::LastBytes(_)
                | Selection::From(_)
                | Selection::FromByte(_),
                _,
            )
            | Self::Cat(_)
            | Self::Base64(_)
            | Self::Text(_)
            | Self::TextIn(..)
            | Self::Extra(_)
            | Self::WcRow(..)
            | Self::Jq(_)
            | Self::Awk(_)
            | Self::Number(_) => Vec::new(),
        }
    }
}

enum TextInput<'a> {
    Stream(StageInput, Option<dekopon_process::RetainedBytes>),
    File(&'a str),
}

impl Builtin {
    fn run(
        self,
        evaluator: &mut Evaluator<'_>,
        arguments: &mut [String],
        input: StageInput,
        mode: BuiltinMode,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        match mode {
            BuiltinMode::Help => {
                return Ok(Executed::Result(builtins::help_result(
                    self.name(),
                    self.help(),
                    self.operand_help(),
                )));
            }
            BuiltinMode::Run => {}
        };
        let parsed = match self {
            Self::Echo => {
                return evaluator.run_simple_builtin(builtins::misc::echo, arguments, input);
            }
            Self::Printf => {
                drop(input);
                let result = builtins::misc::printf(
                    &mut evaluator.budget,
                    arguments,
                    &mut evaluator.expansion_charges,
                );
                return evaluator.completed(result);
            }
            Self::Test => {
                return evaluator.run_simple_builtin(builtins::misc::test, arguments, input);
            }
            Self::TestBracket => {
                return evaluator.run_simple_builtin(
                    builtins::misc::test_bracket,
                    arguments,
                    input,
                );
            }
            Self::True => {
                return evaluator.run_simple_builtin(builtins::misc::succeed, arguments, input);
            }
            Self::False => {
                return evaluator.run_simple_builtin(builtins::misc::fail, arguments, input);
            }
            Self::Ask => {
                return evaluator.run_simple_builtin(crate::question::ask, arguments, input);
            }
            Self::Wake => return evaluator.run_simple_builtin(crate::wake::wake, arguments, input),
            Self::Progress => {
                return evaluator.run_simple_builtin(builtins::misc::progress, arguments, input);
            }
            Self::Sleep => {
                return evaluator.run_simple_builtin(builtins::misc::sleep, arguments, input);
            }
            Self::Jobs => {
                let executed =
                    evaluator.run_simple_builtin(builtins::jobs::jobs, arguments, input)?;
                let mut result = match executed {
                    Executed::Flow(_) => return Ok(executed),
                    Executed::Result(result) => result,
                };
                match result.job.take() {
                    Some(builtins::jobs::Display::Result(job)) => {
                        StageOut::new(evaluator, stdout_sink, OutputMode::Value).fit_job_result(
                            &mut result.value,
                            &mut evaluator.output,
                            job.output(),
                            evaluator.budget.strategy().map(Arc::as_ref),
                        );
                    }
                    Some(builtins::jobs::Display::Room(line)) => {
                        evaluator.emit_to(result, stdout_sink)?;
                        evaluator.write_line(&line);
                        result = CommandResult::status(ExitCode::SUCCESS);
                    }
                    None => {}
                }
                return Ok(Executed::Result(result));
            }
            Self::Wait => {
                let executed = evaluator.run_simple_builtin(builtins::jobs::wait, arguments, input);
                let ready = std::mem::take(&mut evaluator.jobs.ready);
                evaluator.collect_waited(ready, executed.as_ref().err())?;
                return executed;
            }
            Self::Kill => {
                return evaluator.run_simple_builtin(builtins::jobs::kill, arguments, input);
            }
            Self::Cap => return evaluator.run_simple_builtin(builtins::cap::cap, arguments, input),
            Self::Head => builtins::text::lines::head(arguments)
                .map(|(selection, files)| Several::Lines(selection).over(files)),
            Self::Tail => builtins::text::lines::tail(arguments)
                .map(|(selection, files)| Several::Lines(selection).over(files)),
            Self::Grep => builtins::text::stream::grep(arguments, evaluator.directory_search())
                .map(|(operation, files)| Several::Grep(operation).over(files)),
            Self::Sed => builtins::text::stream::sed(arguments, evaluator.file_edit())
                .map(|(operation, operand)| Reading::One(ParsedStream::Text(operation), operand)),
            Self::Cut => builtins::text::extra::cut(arguments)
                .map(|(operation, operand)| Reading::One(ParsedStream::Extra(operation), operand)),
            Self::Uniq => builtins::text::extra::uniq(arguments)
                .map(|(operation, operand)| Reading::One(ParsedStream::Extra(operation), operand)),
            Self::Wc => builtins::text::extra::wc(arguments)
                .map(|(columns, files)| Several::Wc(columns).over(files)),
            Self::Sort => builtins::text::extra::sort(arguments)
                .map(|(operation, operand)| Reading::One(ParsedStream::Extra(operation), operand)),
            Self::Jq => builtins::jq::options(arguments)
                .map(|(options, files)| Several::Jq(options).over(files)),
            Self::Awk => builtins::awk::parse(arguments, &evaluator.budget)
                .map(|(options, operand)| Reading::One(ParsedStream::Awk(options), operand))
                .map_err(CommandFailure::from),
            Self::Cat => match builtins::misc::cat_mode(arguments) {
                Ok(builtins::misc::CatMode::Copy) => {
                    Ok(Reading::One(ParsedStream::Cat(arguments), None))
                }
                Ok(builtins::misc::CatMode::Number(names)) => {
                    return evaluator.cat_numbered(&names, input, stdout_sink);
                }
                Err(failure) => Err(failure),
            },
            Self::Base64 => Ok(Reading::One(ParsedStream::Base64(arguments), None)),
            Self::Xargs => return evaluator.run_xargs(arguments, input, stdout_sink),
        };
        evaluator.run_stream(self.name(), parsed, input, stdout_sink)
    }
}

const STAGE_STACK_BYTES: usize = ShellThreads::STACK_BYTES;

const STAGE_THREAD: ThreadName = ThreadName::new("sh-stage");
const CALL_THREAD: ThreadName = ThreadName::new("sh-call");
const FEED_THREAD: ThreadName = ThreadName::new("sh-feed");

#[derive(Clone, Copy)]
struct StagePosition {
    pipeline: u64,
    index: usize,
}

enum Fed {
    Unpiped,
    Joined(Option<PipeReader<StageObservation>>),
    Unstarted(std::io::Error),
}

impl Fed {
    fn settle(
        self,
        capability: &str,
    ) -> Result<Option<PipeReader<StageObservation>>, CommandFailure> {
        match self {
            Self::Unpiped => Ok(None),
            Self::Joined(unread) => Ok(unread),
            Self::Unstarted(error) => Err(CommandFailure::failed(format!(
                "{capability}: failed: its stdin feeder could not start: {error}"
            ))),
        }
    }

    fn abandon(self) {
        match self {
            Self::Unstarted(error) => dekopon_core::warn_event!(
                event: "shell_stdin_feeder_unstarted",
                class: error.kind(),
                error: &error,
                errno = error.raw_os_error()
            ),
            Self::Unpiped | Self::Joined(_) => {}
        }
    }
}

struct StageSetup {
    position: StagePosition,
    negated: bool,
    meter: Arc<telemetry::StageMeter>,
    permit: ThreadPermit,
}

fn pump_stdin(
    reader: &mut PipeReader<StageObservation>,
    mut socket: UnixStream,
    budget: &crate::limits::Budget,
    finished: &AtomicBool,
) {
    if socket.set_write_timeout(Some(pipe::POLL)).is_err() {
        return;
    }
    while let Ok(ReadOutcome::Bytes(chunk)) = reader.read_unless(budget.tree(), finished) {
        let mut remaining = chunk.as_slice();
        while !remaining.is_empty() {
            if budget.tree().is_cancelled()
                || budget.check_deadline().is_err()
                || finished.load(atomic::Ordering::Relaxed)
            {
                return;
            }
            match socket.write(remaining) {
                Ok(0) => return,
                Ok(written) => remaining = &remaining[written..],
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(_) => return,
            }
        }
    }
}

#[cfg(test)]
mod pump_tests {
    use super::*;
    use dekopon_process::Limits;
    use std::{sync::mpsc, time::Duration};

    #[test]
    fn a_stalled_stdin_peer_releases_the_feeder_after_the_deadline() {
        let budget = crate::limits::Budget::start(Limits {
            timeout: Duration::from_millis(100),
            ..Limits::default()
        });
        let (socket, peer) = UnixStream::pair().unwrap();
        let (done, finished) = mpsc::channel();
        let [permit] = budget.tree().shell_threads().reserve().unwrap();
        std::thread::scope(|scope| {
            permit
                .spawn(scope, ThreadName::new("sh-feed-test"), || {
                    pump_stdin(
                        &mut PipeReader::from_bytes(
                            vec![b'x'; 1024 * 1024],
                            None,
                            crate::interp::telemetry::stage_read,
                        ),
                        socket,
                        &budget,
                        &AtomicBool::new(false),
                    );
                    done.send(()).unwrap();
                })
                .unwrap();
            let result = finished.recv_timeout(Duration::from_secs(3));
            drop(peer);
            assert!(
                result.is_ok(),
                "stalled peer kept the feeder past its deadline"
            );
        });
    }
}

fn stage_compound_span(command: &Command, participant: Option<&str>) -> Option<tracing::Span> {
    matches!(command, Command::Compound { .. })
        .then(|| telemetry::command_span("{ ...; }", CommandKind::Compound, 0, participant))
}

fn record_compound_outcome(span: Option<&tracing::Span>, executed: &Result<Executed, FatalError>) {
    let Some(span) = span else { return };
    let (status, outcome) = match executed {
        Ok(Executed::Result(result)) => (result.status, telemetry::outcome_label(result.status)),
        Ok(Executed::Flow(Flow::Exit(status) | Flow::Return(status))) => {
            (*status, telemetry::outcome_label(*status))
        }
        Ok(Executed::Flow(Flow::Normal | Flow::Break(_) | Flow::Continue(_))) => {
            (ExitCode::SUCCESS, "succeeded")
        }
        Err(error) => (
            telemetry::fatal_exit_code(error),
            telemetry::fatal_outcome(error),
        ),
    };
    span.record("shell.command.exit_code", status.get());
    span.record("outcome", outcome);
}

struct StageOutcome {
    forwarded: Vec<crate::job::Waited>,
    files: Result<Files, LimitExceeded>,
    targets: BTreeMap<JobId, Started>,
    status: Result<ExitCode, FatalError>,
    diagnostics: CapturedBytes,
    stopped_calls: Vec<String>,
    enclosing: Option<PipeReader<StageObservation>>,
}

enum Stage<'scope> {
    Running {
        handle: ScopedJoinHandle<'scope, StageOutcome>,
        _stack: dekopon_process::RetainedBytes,
    },
    Refused {
        message: String,
    },
}

enum StageFailure {
    Refused(String),
}

impl Stage<'_> {
    fn join(self) -> Result<StageOutcome, StageFailure> {
        match self {
            Self::Refused { message } => Err(StageFailure::Refused(message)),
            Self::Running { handle, _stack } => match handle.join() {
                Ok(outcome) => Ok(outcome),
                Err(panic) => std::panic::resume_unwind(panic),
            },
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub(crate) struct CapturedBytes {
    #[serde(with = "crate::script_process::bytes")]
    prefix: Vec<u8>,
    omitted: Omitted,
}

use crate::window::Counts as Omitted;

impl CapturedBytes {
    pub(crate) fn held(&self) -> u64 {
        self.prefix.len() as u64
    }

    fn require_complete(&self) -> Result<(), FatalError> {
        match self.omitted.bytes {
            0 => Ok(()),
            omitted => Err(FatalError::IncompleteCapture { omitted }),
        }
    }

    fn is_empty(&self) -> bool {
        self.prefix.is_empty() && self.omitted.bytes == 0
    }

    fn append(&mut self, bytes: &[u8], omitted: Omitted) {
        if self.omitted.bytes == 0 {
            self.prefix.extend_from_slice(bytes);
        } else {
            self.omitted.push(bytes);
        }
        self.omitted.append(omitted);
    }

    fn write(&self, captures: &mut [StderrCapture], output: &mut OutputBuffer) {
        if let Some(capture) = captures.last_mut() {
            capture.push_bytes(&self.prefix);
            capture.omitted.append(self.omitted);
        } else {
            push_lossy_bytes(output, &self.prefix);
            output.omitted(self.omitted);
        }
    }
}

#[derive(Debug)]
struct StderrCapture {
    destination: Destination,
    held: Vec<u8>,
    lines: usize,
    hold: Hold,
    omitted: Omitted,
    truncated: bool,
}

#[derive(Debug)]
enum Hold {
    Shown {
        max_lines: usize,
        max_bytes: usize,
    },
    Bytes {
        maximum: usize,
        charge: dekopon_process::RetainedBytes,
    },
}

impl StderrCapture {
    fn new(limits: &Limits, budget: &Budget, destination: Destination) -> Self {
        let shown = Hold::Shown {
            max_lines: limits.max_output_lines,
            max_bytes: limits.max_output_bytes,
        };
        let hold = match budget.capture_limit() {
            Some(maximum) => budget
                .charge_value_bytes(0)
                .map_or(shown, |charge| Hold::Bytes { maximum, charge }),
            None => shown,
        };
        Self {
            destination,
            held: Vec::new(),
            lines: 0,
            hold,
            omitted: Omitted::default(),
            truncated: false,
        }
    }

    fn push(&mut self, line: &str) {
        self.push_bytes(line.as_bytes());
        self.push_bytes(b"\n");
    }

    fn push_bytes(&mut self, bytes: &[u8]) {
        if let Hold::Bytes { maximum, charge } = &mut self.hold {
            let room = maximum.saturating_sub(self.held.len());
            let mut take = if self.omitted.bytes == 0 {
                bytes.len().min(room)
            } else {
                0
            };
            if let Err(limit) = charge.grow(take as u64) {
                tracing::debug!(event = "shell_diagnostics_unheld", error = ?limit);
                take = 0;
            }
            let (held, rest) = bytes.split_at(take);
            self.held.extend_from_slice(held);
            self.omitted.push(rest);
            return;
        }
        for part in bytes.split_inclusive(|byte| *byte == b'\n') {
            if self.truncated {
                return;
            }
            let room = match &self.hold {
                Hold::Shown { max_lines, .. } if self.lines >= *max_lines => 0,
                Hold::Shown { max_bytes, .. } => max_bytes.saturating_sub(self.held.len()),
                Hold::Bytes { .. } => return,
            };
            let mut take = part.len().min(room);
            while take > 0 && take < part.len() && part[take] & 0xC0 == 0x80 {
                take -= 1;
            }
            self.held.extend_from_slice(&part[..take]);
            if take < part.len() {
                self.truncated = true;
                return;
            }
            self.lines += usize::from(part.ends_with(b"\n"));
        }
    }

    fn finish(mut self) -> CapturedBytes {
        if self.truncated {
            if !self.held.is_empty() && !self.held.ends_with(b"\n") {
                self.held.push(b'\n');
            }
            self.held
                .extend_from_slice(b"... redirected diagnostics truncated ...\n");
        }
        CapturedBytes {
            prefix: self.held,
            omitted: self.omitted,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
enum FrameKind {
    #[default]
    Function,
    Prefix,
}

#[derive(Debug, Default, Deserialize, Serialize)]
struct Frame {
    kind: FrameKind,
    locals: BTreeMap<String, Option<Binding>>,
    positional: Vec<Value>,
    #[serde(skip)]
    local_charges: BTreeMap<String, Vec<dekopon_process::RetainedBytes>>,
    #[serde(skip)]
    _positional_charges: Vec<dekopon_process::RetainedBytes>,
}

impl Frame {
    fn charge(&mut self, tree: &TreeContext) -> Result<(), LimitExceeded> {
        for (name, value) in &self.locals {
            let charge = tree.retain(value.as_ref().map_or(0, Binding::bytes))?;
            self.local_charges.insert(name.clone(), vec![charge]);
        }
        self._positional_charges = self
            .positional
            .iter()
            .map(|value| tree.retain(value_bytes(value)))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn run_with_tree(
    script: &str,
    stdin: Option<PipeReader<StageObservation>>,
    invoker: &dyn CapabilityInvoker,
    budget: Budget,
) -> crate::ScriptOutcome {
    let tree = budget.tree().clone();
    let calls_before = tree.calls().used();
    let (mut output, exit_code) = match Script::parse(script) {
        Ok(script) => execute(script, None, stdin, invoker, budget),
        Err(error) => {
            return crate::ScriptOutcome {
                output: syntax_error(error),
                exit_code: ExitCode::SYNTAX,
                truncated: false,
                capability_calls: 0,
                steps: 0,
                whole: None,
            };
        }
    };
    crate::ScriptOutcome {
        output: output.render(),
        truncated: output.is_truncated(),
        whole: output.take_whole(),
        exit_code,
        capability_calls: tree.calls().used().saturating_sub(calls_before),
        steps: tree.steps(),
    }
}

#[cfg(test)]
pub(crate) fn run_child(
    script: &str,
    stdin: Option<PipeReader<StageObservation>>,
    invoker: &dyn CapabilityInvoker,
    budget: Budget,
) -> crate::ChildOutcome {
    match Script::parse(script) {
        Ok(script) => {
            let (output, exit_code) = execute(script, None, stdin, invoker, budget);
            output.into_child(exit_code)
        }
        Err(error) => crate::ChildOutcome {
            output: syntax_error(error).into_bytes(),
            exit_code: ExitCode::SYNTAX,
            dropped_bytes: 0,
        },
    }
}

pub(crate) fn syntax_error(error: ParseError) -> String {
    format!("dekopon-shell: syntax error: {error}")
}

pub(crate) fn execute(
    script: Script,
    prev: Option<&str>,
    stdin: Option<PipeReader<StageObservation>>,
    invoker: &dyn CapabilityInvoker,
    budget: Budget,
) -> (OutputBuffer, ExitCode) {
    let limits = budget.limits;
    let script = Arc::new(script);
    let mut evaluator = Evaluator {
        script: Arc::clone(&script),
        invoker,
        output: budget.output(),
        budget,
        nesting: nesting::Nesting::root(),
        limits,
        globals: Arc::new(
            prev.map(|prev| ("PREV".to_owned(), prev.to_owned()))
                .into_iter()
                .chain([("IFS".to_owned(), DEFAULT_IFS.to_owned())])
                .map(|(name, text)| (name, Binding::Scalar(text)))
                .collect(),
        ),
        global_charges: BTreeMap::new(),
        buffer_charges: BTreeMap::new(),
        frames: Vec::new(),
        functions: BTreeMap::new(),
        function_names: BTreeSet::new(),
        buffers: Arc::new(BTreeMap::new()),
        captures: Vec::new(),
        active_buffer: None,
        discard_capture_depth: None,
        diagnostics_depth: None,
        expansion_charges: Vec::new(),
        options: ShellOptions::default(),
        testing_status: 0,
        loop_depth: 0,
        status_origin: StatusOrigin::Checked,
        script_stdin: stdin.is_some(),
        stdin: stdin.into_iter().collect(),
        stdout: None,
        reader_gone: false,
        stdout_redirected: false,
        shared_charges: Vec::new(),
        stderr_capture: Vec::new(),
        counters: telemetry::ScriptCounters::default(),
        last_status: ExitCode::SUCCESS,
        last_substitution_status: ExitCode::SUCCESS,
        jobs: ScriptJobs::default(),
        stopped_calls: Vec::new(),
    };
    let (exit_code, _) = conclude(&mut evaluator, &Execution::Root, |evaluator| {
        evaluator.execute_program(&script.program)
    });
    evaluator.output.finish();
    (evaluator.output, exit_code)
}

#[derive(Debug, Error)]
pub(crate) enum CopyError {
    #[error("its variables could not be read: {0}")]
    Variables(#[from] std::io::Error),
    #[error("its script could not be parsed: {0}")]
    Script(#[from] ParseError),
    #[error("its script has no such command")]
    Command,
}

pub(crate) struct JobCopy {
    script: Arc<Script>,
    statement: Arc<Statement>,
    scope: JobScope,
}

impl JobCopy {
    pub(crate) fn take(script: &str, part: JobPart, variables: &Stored) -> Result<Self, CopyError> {
        let script = Script::parse(script)?;
        let definitions = &script.definitions;
        let functions = part
            .functions
            .into_iter()
            .map(|(name, number)| Some((name, definitions.function(number)?)))
            .collect::<Option<_>>();
        let (Some(statement), Some(functions)) = (definitions.job(part.statement), functions)
        else {
            return Err(CopyError::Command);
        };
        Ok(Self {
            scope: JobScope {
                functions,
                variables: variables.read()?,
            },
            statement,
            script: Arc::new(script),
        })
    }

    pub(crate) fn run(
        self,
        progress: crate::JobProgress,
        invoker: &dyn CapabilityInvoker,
        budget: &Budget,
    ) -> JobRan {
        evaluate_job(self, progress, invoker, budget, Execution::Root).0
    }
}

pub(crate) struct JobRan {
    pub(crate) assets: Vec<u64>,
    pub(crate) files: Option<Stored>,
    pub(crate) exit_code: ExitCode,
    pub(crate) output: OutputBuffer,
}

enum Execution {
    Root,
    Foreground(nesting::Nesting, Arc<LocalJobs>),
}

fn evaluate_job(
    job: JobCopy,
    progress: crate::JobProgress,
    invoker: &dyn CapabilityInvoker,
    budget: &Budget,
    execution: Execution,
) -> (JobRan, Option<LimitExceeded>) {
    let JobCopy {
        script,
        statement,
        scope,
    } = job;
    let assets = dekopon_process::JobAssets::default();
    let limits = budget.limits;
    let (nesting, local, output) = match &execution {
        Execution::Root => (
            nesting::Nesting::root(),
            Arc::default(),
            budget.job_output(progress),
        ),
        Execution::Foreground(depth, local) => (
            depth.fork(),
            Arc::clone(local),
            OutputBuffer::for_job(&limits, progress),
        ),
    };
    let Variables {
        globals,
        buffers,
        function_names,
        frames,
        options,
        last_status,
    } = scope.variables;
    let mut evaluator = Evaluator {
        script,
        invoker,
        budget: budget.for_job(assets.clone()),
        nesting,
        limits,
        output,
        globals,
        global_charges: BTreeMap::new(),
        buffer_charges: BTreeMap::new(),
        frames,
        functions: scope.functions,
        function_names,
        buffers,
        captures: Vec::new(),
        active_buffer: None,
        discard_capture_depth: None,
        diagnostics_depth: None,
        expansion_charges: Vec::new(),
        options,
        testing_status: 0,
        loop_depth: 0,
        status_origin: StatusOrigin::Checked,
        script_stdin: false,
        stdin: Vec::new(),
        stdout: None,
        reader_gone: false,
        stdout_redirected: false,
        shared_charges: Vec::new(),
        stderr_capture: Vec::new(),
        counters: telemetry::ScriptCounters::default(),
        last_status,
        last_substitution_status: ExitCode::SUCCESS,
        jobs: ScriptJobs {
            local,
            ..Default::default()
        },
        stopped_calls: Vec::new(),
    };
    let (mut exit_code, limit) = conclude(&mut evaluator, &execution, |evaluator| {
        evaluator.adopt()?;
        match &execution {
            Execution::Root => {
                let tree = evaluator.budget.tree();
                evaluator
                    .frames
                    .iter_mut()
                    .try_for_each(|frame| frame.charge(tree))?;
            }
            // The copy was charged when it was made.
            Execution::Foreground(..) => {}
        }
        evaluator.execute_statement(&statement)
    });
    let files = evaluator.finished_files().unwrap_or_else(|error| {
        evaluator.output.push_block(&format!(
            "dekopon-shell: this job's files could not be handed back: {error}"
        ));
        if exit_code == ExitCode::SUCCESS {
            exit_code = ExitCode::FAILURE;
        }
        None
    });
    evaluator.output.finish();
    (
        JobRan {
            assets: assets.take(),
            files,
            exit_code,
            output: evaluator.output,
        },
        limit,
    )
}

fn conclude(
    evaluator: &mut Evaluator<'_>,
    execution: &Execution,
    body: impl FnOnce(&mut Evaluator<'_>) -> Result<Flow, FatalError>,
) -> (ExitCode, Option<LimitExceeded>) {
    let mut limit = None;
    let script = telemetry::script_span();
    let exit_code = {
        let _entered = script.enter();
        match body(evaluator) {
            Ok(Flow::Exit(code)) | Ok(Flow::Return(code)) => {
                script.record("outcome", telemetry::outcome_label(code));
                code
            }
            Ok(_) => {
                script.record("outcome", telemetry::outcome_label(evaluator.last_status));
                evaluator.last_status
            }
            Err(fatal) => {
                script.record("outcome", telemetry::fatal_outcome(&fatal));
                if let FatalError::Limit(error) = &fatal {
                    limit = Some(*error);
                    let targets = std::mem::take(&mut evaluator.jobs.targets);
                    evaluator.collect_finished_jobs(targets);
                }
                evaluator.output.hold_closing();
                evaluator
                    .output
                    .push_stopped(&std::mem::take(&mut evaluator.stopped_calls));
                match (execution, limit) {
                    (Execution::Foreground(..), Some(_)) => telemetry::fatal_exit_code(&fatal),
                    (Execution::Root, _) | (Execution::Foreground(..), None) => {
                        evaluator.report_fatal(&fatal)
                    }
                }
            }
        }
    };
    evaluator.counters.record_on(&script);

    (exit_code, limit)
}

#[derive(Debug)]
struct RetainedText {
    text: String,
    retained: Vec<dekopon_process::RetainedBytes>,
}

impl From<String> for RetainedText {
    fn from(text: String) -> Self {
        Self {
            text,
            retained: Vec::new(),
        }
    }
}

#[derive(Clone, Copy)]
enum ExpansionOutput {
    Legacy,
    Unsplit,
    Fields,
    Value,
}

impl ExpansionOutput {
    fn joins(self) -> bool {
        match self {
            Self::Fields => false,
            Self::Legacy | Self::Unsplit | Self::Value => true,
        }
    }
}

#[derive(Clone, Copy)]
enum PreservedExpansion {
    Legacy,
    Unsplit,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum FieldContext {
    Fields,
    Quoted,
    CasePattern,
    QuotedCasePattern,
}

impl FieldContext {
    fn quoted(self) -> Self {
        match self {
            Self::Fields | Self::Quoted => Self::Quoted,
            Self::CasePattern | Self::QuotedCasePattern => Self::QuotedCasePattern,
        }
    }
}

struct FieldExpansion<'a> {
    context: FieldContext,
    quoted_elements: bool,
    spans: &'a mut Vec<ExpansionSpan>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Protection {
    Unquoted,
    EmptyIfs,
    Quoted,
    Checked,
}

enum SpanContent {
    Text(String, Protection),
    Elements(Vec<Value>, String),
    Boundary(String),
    SplitSpace,
}

struct ExpansionSpan {
    content: SpanContent,
    charge: dekopon_process::RetainedBytes,
    retained: Vec<dekopon_process::RetainedBytes>,
}

#[derive(Default)]
struct Substitution {
    values: Vec<CommandResult>,
    jobs: BTreeSet<JobId>,
}

struct Evaluator<'a> {
    script: Arc<Script>,
    invoker: &'a dyn CapabilityInvoker,
    budget: Budget,
    nesting: nesting::Nesting,
    limits: Limits,
    output: OutputBuffer,
    globals: Arc<BTreeMap<String, Binding>>,
    global_charges: BTreeMap<String, Vec<dekopon_process::RetainedBytes>>,
    buffer_charges: BTreeMap<String, Vec<dekopon_process::RetainedBytes>>,
    frames: Vec<Frame>,
    functions: BTreeMap<String, Arc<Program>>,
    function_names: BTreeSet<String>,
    buffers: Arc<BTreeMap<String, CapturedBytes>>,
    captures: Vec<Substitution>,
    active_buffer: Option<(String, usize)>,
    discard_capture_depth: Option<usize>,
    diagnostics_depth: Option<usize>,
    expansion_charges: Vec<dekopon_process::RetainedBytes>,
    script_stdin: bool,
    stdin: Vec<PipeReader<StageObservation>>,
    stdout: Option<PipeWriter<StageObservation>>,
    reader_gone: bool,
    stdout_redirected: bool,
    shared_charges: Vec<dekopon_process::RetainedBytes>,
    options: ShellOptions,
    testing_status: u32,
    loop_depth: u32,
    status_origin: StatusOrigin,
    stderr_capture: Vec<StderrCapture>,
    counters: telemetry::ScriptCounters,
    last_status: ExitCode,
    last_substitution_status: ExitCode,
    jobs: ScriptJobs,
    // Reported beside the fatal message: a redirect must not hide a write that may have happened.
    stopped_calls: Vec<String>,
}

struct JobScope {
    functions: BTreeMap<String, Arc<Program>>,
    variables: Variables,
}

#[derive(Deserialize, Serialize)]
struct Variables {
    globals: Arc<BTreeMap<String, Binding>>,
    buffers: Arc<BTreeMap<String, CapturedBytes>>,
    function_names: BTreeSet<String>,
    frames: Vec<Frame>,
    options: ShellOptions,
    last_status: ExitCode,
}

pub(crate) fn fatal_message(fatal: &FatalError) -> String {
    match fatal {
        FatalError::Asked => "Question requested.".to_owned(),
        FatalError::Limit(LimitExceeded::Steps { maximum }) => format!(
            "dekopon-shell: step budget exhausted after {maximum} steps; the script is doing too much work or looping without progress"
        ),
        FatalError::Limit(LimitExceeded::RecursionDepth { maximum }) => format!(
            "dekopon-shell: function calls, `$( )` substitutions, `${{ }}` expansions and compound commands (`if`, `for`, `while`, `case`, `{{ }}`, `[[ ]]`) nested deeper than {maximum} levels while running; replace recursion with a loop, or move inner results into variables first"
        ),
        FatalError::Limit(LimitExceeded::Deadline { timeout_ms }) => {
            format!("dekopon-shell: script exceeded its {timeout_ms}ms deadline")
        }
        FatalError::Limit(LimitExceeded::CapabilityCalls { maximum }) => {
            format!("dekopon-shell: the turn's capability-call budget of {maximum} is spent")
        }
        FatalError::Limit(LimitExceeded::ValueBytes { maximum }) => format!(
            "dekopon-shell: script tried to hold more than {maximum} bytes of values in variables, buffers, and substitutions"
        ),
        FatalError::Limit(LimitExceeded::ShellThreads { maximum }) => format!(
            "dekopon-shell: all {maximum} shell threads this process allows are busy; run fewer pipeline stages or provider calls at once, or retry later"
        ),
        FatalError::Limit(LimitExceeded::Cancelled) => "dekopon-shell: script cancelled".to_owned(),
        FatalError::IncompleteCapture { omitted } => {
            format!("dekopon-shell: incomplete input: capture cut short by {omitted} bytes")
        }
        FatalError::OutOfMemory => format!(
            "dekopon-shell: the script needed more than {} MiB of memory and was stopped. Work on less at once: stream with a pipe instead of holding text in a variable, or write to a file.",
            crate::jq_worker::MEMORY_HEADROOM >> 20
        ),
        FatalError::Process(error) => format!("dekopon-shell: {error}"),
        FatalError::Unsupported(reason) | FatalError::Assertion(reason) => {
            format!("dekopon-shell: {reason}")
        }
    }
}

impl<'a> Evaluator<'a> {
    fn report_fatal(&mut self, fatal: &FatalError) -> ExitCode {
        self.output.push_block(&fatal_message(fatal));
        telemetry::fatal_exit_code(fatal)
    }

    fn write_line(&mut self, line: &str) {
        if let Some(capture) = self.stderr_capture.last_mut() {
            capture.push(line);
            return;
        }
        self.output.push_block(line);
    }

    fn active_buffer_name(&self) -> Option<&str> {
        self.active_buffer
            .as_ref()
            .filter(|(_, depth)| *depth == self.captures.len())
            .map(|(name, _)| name.as_str())
    }

    fn capture_stderr(&self, sink: &Sink) -> StderrCapture {
        let mut destination = Destination::for_job(self, sink);
        if let Destination::Buffer(_, stream) = &mut destination {
            *stream = Stream::Stderr;
        }
        StderrCapture::new(&self.limits, &self.budget, destination)
    }

    fn output_discarded(&self) -> bool {
        self.discard_capture_depth
            .is_some_and(|depth| self.captures.len() <= depth)
    }

    fn diagnostics_redirected(&self) -> bool {
        self.diagnostics_depth
            .is_some_and(|depth| self.captures.len() <= depth)
    }

    fn emit(&mut self, result: CommandResult) -> Result<(), FatalError> {
        self.emit_to(result, &Sink::Value)
    }

    fn emit_to(&mut self, mut result: CommandResult, sink: &Sink) -> Result<(), FatalError> {
        if result.value.is_null() && result.merged.is_empty() {
            return Ok(());
        }
        let output = StageOut::new(self, sink, OutputMode::Value);
        let merged = std::mem::take(&mut result.merged);
        if !result.value.is_null() {
            output.value(self, result)?;
        }
        if !merged.is_empty() {
            output.merged(self, merged)?;
        }
        Ok(())
    }

    fn absorb(&mut self, failure: CommandFailure) -> Result<ExitCode, FatalError> {
        match failure {
            CommandFailure::Status { message, status } => {
                self.write_line(&message);
                Ok(status)
            }
            CommandFailure::Fatal(fatal) => Err(fatal),
        }
    }

    fn emit_rendered(
        &mut self,
        stdout: String,
        stderr: String,
        status: u8,
    ) -> Result<Executed, FatalError> {
        let retained = self
            .budget
            .charge_value_bytes((stdout.len() + stderr.len()) as u64)?;
        if !stderr.is_empty() {
            self.write_line(stderr.strip_suffix('\n').unwrap_or(&stderr));
        }
        let status = ExitCode::from(status);
        if stdout.is_empty() {
            return Ok(Executed::Result(CommandResult::status(status)));
        }
        let mut result = match stdout.strip_suffix('\n') {
            Some(terminated) => CommandResult::value(Value::String(terminated.to_owned())),
            None => CommandResult::value(Value::String(stdout)).without_newline(),
        };
        result.status = status;
        result.retained.push(retained);
        Ok(Executed::Result(result))
    }

    fn declared(&self, name: &str) -> bool {
        self.frames
            .iter()
            .any(|frame| frame.locals.contains_key(name))
            || self.globals.contains_key(name)
    }

    fn binding(&self, name: &str) -> Option<&Binding> {
        for frame in self.frames.iter().rev() {
            if let Some(binding) = frame.locals.get(name) {
                return binding.as_ref();
            }
        }
        self.globals.get(name)
    }

    fn lookup(&self, name: &str) -> Option<&str> {
        self.binding(name).and_then(|binding| binding.element(0))
    }

    fn assign(&mut self, name: &str, value: RetainedText) -> Result<(), LimitExceeded> {
        let RetainedText { text, mut retained } = value;
        self.with_binding(name, |budget, slot, charges| match slot {
            Some(Binding::Indexed(array)) => {
                retained.clear();
                array.put(budget, charges, 0, text, false)
            }
            Some(Binding::Scalar(_)) | None => {
                charges.clear();
                retain_bytes(budget, text_bytes(&text), &mut retained)?;
                *slot = Some(Binding::Scalar(text));
                *charges = retained;
                Ok(())
            }
        })
    }

    fn assignment(&mut self, assignment: &Assignment) -> Result<(), CommandFailure> {
        let name = &assignment.name;
        let word = match &assignment.value {
            Assigned::Word(word) => word,
            Assigned::Element { subscript, value } => {
                return self.assign_element(name, subscript, value, assignment.append);
            }
            Assigned::List(items) => return self.assign_list(name, items, assignment.append),
        };
        let value = self.expanded_assignment(word)?;
        if assignment.append {
            Ok(self.append(name, value)?)
        } else {
            Ok(self.assign(name, value)?)
        }
    }

    fn with_binding<E: From<LimitExceeded>>(
        &mut self,
        name: &str,
        change: impl FnOnce(
            &mut Budget,
            &mut Option<Binding>,
            &mut Vec<dekopon_process::RetainedBytes>,
        ) -> Result<(), E>,
    ) -> Result<(), E> {
        let budget = &mut self.budget;
        let local = self.frames.iter_mut().rev().find_map(|frame| {
            let Frame {
                locals,
                local_charges,
                ..
            } = frame;
            locals
                .get_mut(name)
                .map(|slot| (slot, local_charges.entry(name.to_owned()).or_default()))
        });
        if let Some((slot, charges)) = local {
            return change(budget, slot, charges);
        }
        self.unshare_globals()?;
        let globals = Arc::make_mut(&mut self.globals);
        let mut slot = globals.remove(name);
        let charges = self.global_charges.entry(name.to_owned()).or_default();
        let changed = change(&mut self.budget, &mut slot, charges);
        if let Some(binding) = slot {
            globals.insert(name.to_owned(), binding);
        }
        changed
    }

    fn prefix_assignment(
        &mut self,
        assignment: &Assignment,
        restore: &mut Option<usize>,
    ) -> Result<(), CommandFailure> {
        let word = match &assignment.value {
            Assigned::Word(word) => word,
            Assigned::Element { .. } | Assigned::List(_) => {
                return Err(CommandFailure::Fatal(FatalError::Unsupported(
                    Refusal::ArrayBeforeCommand.to_string(),
                )));
            }
        };
        let appends = assignment.append && self.declared(&assignment.name);
        let value = self.expanded_assignment(word)?;
        let value = match self.lookup(&assignment.name) {
            Some(current) if appends => prefix_append(&self.budget, current, value)?,
            Some(_) | None => value,
        };
        Ok(self.assign_prefix(&assignment.name, value, restore)?)
    }

    fn append(&mut self, name: &str, value: RetainedText) -> Result<(), LimitExceeded> {
        let RetainedText { text, retained } = value;
        drop(retained);
        self.with_binding(name, |budget, slot, charges| {
            match slot {
                Some(Binding::Indexed(array)) => {
                    array.put(budget, charges, 0, text, true)?;
                }
                Some(Binding::Scalar(current)) => {
                    grow_charge(budget, charges, text.len() as u64)?;
                    current.push_str(&text);
                }
                None => {
                    grow_charge(budget, charges, text_bytes(&text))?;
                    *slot = Some(Binding::Scalar(text));
                }
            }
            Ok(())
        })
    }

    fn unshare_globals(&mut self) -> Result<(), LimitExceeded> {
        if Arc::strong_count(&self.globals) > 1 {
            let copied = self
                .globals
                .iter()
                .map(|(name, binding)| {
                    let charge = self.budget.charge_value_bytes(binding.bytes())?;
                    Ok((name.clone(), vec![charge]))
                })
                .collect::<Result<BTreeMap<_, _>, LimitExceeded>>()?;
            // Other holders still read the original map, so its charges last until this pipeline ends.
            let original = std::mem::replace(&mut self.global_charges, copied);
            self.shared_charges.extend(original.into_values().flatten());
        }
        Arc::make_mut(&mut self.globals);
        Ok(())
    }

    fn unshare_buffers(&mut self) -> Result<(), LimitExceeded> {
        if Arc::strong_count(&self.buffers) > 1 {
            let bytes = self
                .buffers
                .values()
                .map(|bytes| bytes.prefix.len() as u64)
                .sum();
            self.shared_charges
                .push(self.budget.charge_value_bytes(bytes)?);
        }
        Arc::make_mut(&mut self.buffers);
        Ok(())
    }

    fn assign_prefix(
        &mut self,
        name: &str,
        value: RetainedText,
        scope: &mut Option<usize>,
    ) -> Result<(), LimitExceeded> {
        if scope.is_none() {
            *scope = Some(self.frames.len());
            self.frames.push(Frame {
                kind: FrameKind::Prefix,
                ..Frame::default()
            });
        }
        if let Some(frame) = self.frames.last_mut() {
            frame.locals.insert(name.to_owned(), None);
        }
        self.assign(name, value)
    }

    fn declare_local(&mut self, name: &str, value: Option<String>) -> Result<(), LimitExceeded> {
        let Some(index) = self
            .frames
            .iter()
            .rposition(|frame| frame.kind == FrameKind::Function)
        else {
            return Ok(());
        };
        let prefix = self
            .frames
            .iter()
            .rev()
            .find(|frame| frame.locals.contains_key(name))
            .filter(|frame| frame.kind == FrameKind::Prefix);
        if value.is_none() && prefix.is_none() && self.frames[index].locals.contains_key(name) {
            return Ok(());
        }
        let value = value.map(Binding::Scalar);
        let borrowed = value
            .as_ref()
            .or_else(|| prefix.and_then(|frame| frame.locals.get(name).and_then(Option::as_ref)));
        let charge = self
            .budget
            .charge_value_bytes(borrowed.map_or(0, Binding::bytes))?;
        let value =
            value.or_else(|| prefix.and_then(|frame| frame.locals.get(name).cloned().flatten()));
        let frame = &mut self.frames[index];
        frame.locals.insert(name.to_owned(), value);
        frame.local_charges.insert(name.to_owned(), vec![charge]);
        Ok(())
    }

    fn positional(&self) -> &[Value] {
        self.frames
            .iter()
            .rev()
            .find(|frame| frame.kind == FrameKind::Function)
            .map_or(&[][..], |frame| frame.positional.as_slice())
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn execute_program(&mut self, program: &Program) -> Result<Flow, FatalError> {
        for statement in &program.statements {
            let parent = std::mem::take(&mut self.expansion_charges);
            let result = self.execute_statement(statement);
            self.expansion_charges = parent;
            match result? {
                Flow::Normal => {}
                other => return Ok(other),
            }
        }
        Ok(Flow::Normal)
    }

    fn execute_statement(&mut self, statement: &Statement) -> Result<Flow, FatalError> {
        self.budget.charge_step()?;
        self.status_origin = StatusOrigin::Checked;
        match statement {
            Statement::List(list) => {
                let (status, flow) = self.execute_list(list)?;
                self.last_status = status;
                Ok(flow.unwrap_or(Flow::Normal))
            }
            Statement::If(statement) => self.execute_if(statement),
            Statement::For(statement) => self.looping(|evaluator| evaluator.execute_for(statement)),
            Statement::While(statement) => {
                self.looping(|evaluator| evaluator.execute_while(statement))
            }
            Statement::Case(statement) => self.execute_case(statement),
            Statement::Group(body) => self.execute_program(body),
            Statement::Conditional(expression) => {
                let status = match self.evaluate_conditional(expression) {
                    Ok(status) => status,
                    Err(failure) => self.absorb(failure)?,
                };
                self.last_status = status;
                Ok(Flow::Normal)
            }
            Statement::Function(definition) => {
                self.function_names.insert(definition.name.clone());
                self.functions
                    .insert(definition.name.clone(), Arc::clone(&definition.body));
                self.last_status = ExitCode::SUCCESS;
                Ok(Flow::Normal)
            }
            Statement::Background(background) => {
                self.last_status = self.start_job(background)?;
                Ok(Flow::Normal)
            }
        }
    }

    fn execute_if(&mut self, statement: &IfStatement) -> Result<Flow, FatalError> {
        for (condition, body) in &statement.branches {
            let (status, flow) =
                self.tested(true, |evaluator| evaluator.execute_list(condition))?;
            self.last_status = status;
            if let Some(flow) = flow {
                return Ok(flow);
            }
            if status == ExitCode::SUCCESS {
                return self.execute_program(body);
            }
        }
        if let Some(otherwise) = &statement.otherwise {
            return self.execute_program(otherwise);
        }
        self.last_status = ExitCode::SUCCESS;
        Ok(Flow::Normal)
    }

    fn execute_case(&mut self, statement: &CaseStatement) -> Result<Flow, FatalError> {
        let (subject, _subject_charge) = match self
            .expand_preserved_fields(&statement.subject.parts, ExpansionOutput::Unsplit)
            .and_then(|expanded| Ok(self.joined(expanded)?))
        {
            Ok(joined) => joined,
            Err(failure) => {
                let status = self.absorb(failure)?;
                self.last_status = status;
                return Ok(Flow::Normal);
            }
        };

        for clause in &statement.clauses {
            for pattern in &clause.patterns {
                self.budget.charge_step()?;
                let mark = self.expansion_charges.len();
                let matched = self
                    .expand_case_pattern(pattern)
                    .and_then(|expanded| case_pattern::matches(&expanded, &subject, &self.budget));
                self.expansion_charges.truncate(mark);
                let matched = match matched {
                    Ok(matched) => matched,
                    Err(failure) => {
                        self.last_status = self.absorb(failure)?;
                        return Ok(Flow::Normal);
                    }
                };
                if matched {
                    if clause.body.statements.is_empty() {
                        self.last_status = ExitCode::SUCCESS;
                    }
                    return self.execute_program(&clause.body);
                }
            }
        }

        self.last_status = ExitCode::SUCCESS;
        Ok(Flow::Normal)
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn execute_for(&mut self, statement: &ForLoop) -> Result<Flow, FatalError> {
        let mut items = Vec::new();
        for word in &statement.words {
            match self.expand_word(word) {
                Ok(expanded) => items.extend(expanded),
                Err(failure) => {
                    let status = self.absorb(failure)?;
                    self.last_status = status;
                    return Ok(Flow::Normal);
                }
            }
        }

        let mut body_status = ExitCode::SUCCESS;
        for item in items {
            self.budget.charge_step()?;
            self.assign(&statement.variable, item.into())?;
            let flow = self.execute_program(&statement.body)?;
            body_status = self.last_status;
            match flow {
                Flow::Normal => {}
                Flow::Break(level) => {
                    self.last_status = body_status;
                    return Ok(unwind_break(level));
                }
                Flow::Continue(level) => {
                    if level > 1 {
                        self.last_status = body_status;
                        return Ok(Flow::Continue(level - 1));
                    }
                }
                terminal => return Ok(terminal),
            }
        }
        self.last_status = body_status;
        Ok(Flow::Normal)
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn execute_while(&mut self, statement: &WhileLoop) -> Result<Flow, FatalError> {
        let mut body_status = (ExitCode::SUCCESS, StatusOrigin::Checked);
        loop {
            self.budget.charge_step()?;
            let (status, flow) = self.tested(true, |evaluator| {
                evaluator.execute_list(&statement.condition)
            })?;
            self.last_status = status;
            if let Some(flow) = flow {
                match flow {
                    Flow::Break(level) => return Ok(unwind_break(level)),
                    Flow::Continue(level) if level > 1 => return Ok(Flow::Continue(level - 1)),
                    Flow::Continue(_) | Flow::Normal => continue,
                    Flow::Return(_) | Flow::Exit(_) => return Ok(flow),
                }
            }
            let satisfied = if statement.until {
                status != ExitCode::SUCCESS
            } else {
                status == ExitCode::SUCCESS
            };
            if !satisfied {
                (self.last_status, self.status_origin) = body_status;
                return Ok(Flow::Normal);
            }

            let flow = self.execute_program(&statement.body)?;
            body_status = (self.last_status, self.status_origin);
            match flow {
                Flow::Normal => {}
                Flow::Break(level) => {
                    (self.last_status, self.status_origin) = body_status;
                    return Ok(unwind_break(level));
                }
                Flow::Continue(level) => {
                    if level > 1 {
                        (self.last_status, self.status_origin) = body_status;
                        return Ok(Flow::Continue(level - 1));
                    }
                }
                terminal => return Ok(terminal),
            }
        }
    }

    fn execute_list(&mut self, list: &AndOrList) -> Result<(ExitCode, Option<Flow>), FatalError> {
        let (mut status, flow) = self.tested(!list.rest.is_empty(), |evaluator| {
            evaluator.execute_pipeline(&list.first)
        })?;
        self.last_status = status;
        if flow.is_some() {
            return Ok((status, flow));
        }

        let last = list.rest.len().saturating_sub(1);
        let mut final_ran = list.rest.is_empty() && self.trips(&list.first);
        for (index, (operator, pipeline)) in list.rest.iter().enumerate() {
            let should_run = match operator {
                AndOr::And => status == ExitCode::SUCCESS,
                AndOr::Or => status != ExitCode::SUCCESS,
            };
            if !should_run {
                continue;
            }
            let (next, flow) = self.tested(index < last, |evaluator| {
                evaluator.execute_pipeline(pipeline)
            })?;
            status = next;
            self.last_status = status;
            if flow.is_some() {
                return Ok((status, flow));
            }
            final_ran = index == last && self.trips(pipeline);
        }
        self.status_origin = if final_ran {
            StatusOrigin::Checked
        } else {
            StatusOrigin::Exempt
        };
        if final_ran && let Some(exit) = self.errexit_trip(status) {
            return Ok((status, Some(exit)));
        }
        Ok((status, None))
    }

    fn trips(&self, pipeline: &Pipeline) -> bool {
        let compound = match pipeline.commands.as_slice() {
            [Command::Compound { .. }] => true,
            [Command::Simple(_)] | [] | [_, _, ..] => false,
        };
        let exempt = match self.status_origin {
            StatusOrigin::Exempt => compound,
            StatusOrigin::Checked => false,
        };
        !pipeline.negated && !exempt
    }

    fn run_read(
        &mut self,
        arguments: &[String],
        input: StageInput,
    ) -> Result<CommandResult, CommandFailure> {
        let mut names = arguments;
        let raw = names.first().is_some_and(|first| first == "-r");
        if raw {
            names = &names[1..];
        }
        if let Some(flag) = names.first().filter(|first| first.starts_with('-')) {
            return Err(CommandFailure::usage(format!(
                "read: option {flag:?} is not supported; this shell has only `read [-r] [NAME...]`"
            )));
        }
        for name in names {
            if !is_variable_name(name) {
                return Err(CommandFailure::usage(format!(
                    "read: {name:?} is not a valid variable name"
                )));
            }
        }
        let mut piped = match input {
            StageInput::Piped(reader) => Some(reader),
            StageInput::Inherited => None,
        };
        let mut text = String::new();
        let mut protected = Vec::new();
        let mut retained = self.budget.charge_value_bytes(0)?;
        let mut escaped = false;
        let mut terminated = false;
        loop {
            self.budget.charge_step()?;
            let line = match piped.as_mut().or_else(|| self.stdin.last_mut()) {
                Some(reader) => reader.read_line(self.budget.tree())?,
                None => None,
            };
            let Some(line) = line else { break };
            let (bytes, _charges) = line.into_parts();
            let line = std::str::from_utf8(&bytes).map_err(|_not_utf8| {
                CommandFailure::failed("read: input is not valid UTF-8 text")
            })?;
            for character in line.chars() {
                if escaped {
                    escaped = false;
                    if character == '\n' {
                        continue;
                    }
                    retained.grow(
                        (size_of::<std::ops::Range<usize>>() + character.len_utf8()) as u64,
                    )?;
                    protected.push(text.len()..text.len() + character.len_utf8());
                    text.push(character);
                } else if !raw && character == '\\' {
                    escaped = true;
                } else if character == '\n' {
                    terminated = true;
                } else {
                    retained.grow(character.len_utf8() as u64)?;
                    text.push(character);
                }
            }
            if terminated || !line.ends_with('\n') {
                break;
            }
        }
        if names.is_empty() {
            self.assign("REPLY", text.into())?;
        } else {
            let ifs = self.ifs()?;
            let fields = ifs.read_fields(&text, &protected, names.len(), &mut self.budget)?;
            for (index, name) in names.iter().enumerate() {
                let field = fields.get(&text, index)?;
                let charge = self.budget.charge_value_bytes(field.len() as u64)?;
                let value = RetainedText {
                    text: field.to_owned(),
                    retained: vec![charge],
                };
                self.assign(name, value)?;
            }
        }
        Ok(CommandResult::status(if terminated {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        }))
    }

    fn apply_set_options(&mut self, arguments: &[String]) -> Result<(), CommandFailure> {
        if arguments.is_empty() {
            return Err(unsupported_option(
                "set: listing or setting positional parameters is not supported; \
                 use `set -e`, `set -u`, `set -o pipefail`, or their `+` forms",
            ));
        }
        let mut index = 0;
        while index < arguments.len() {
            let argument = arguments[index].as_str();
            let enable = match argument.chars().next() {
                Some('-') => true,
                Some('+') => false,
                _ => {
                    return Err(unsupported_option(format!(
                        "set: {argument:?} is not an option; this shell supports only -e, -u, and \
                         -o pipefail"
                    )));
                }
            };
            if argument.len() == 1 {
                return Err(unsupported_option(format!(
                    "set: {argument:?} on its own is not an option"
                )));
            }
            if argument == "--" || argument == "++" {
                return Err(unsupported_option(
                    "set: `--` sets positional parameters, which this shell has only inside a \
                     function and only from its arguments",
                ));
            }
            index += 1;
            for letter in argument.chars().skip(1) {
                match letter {
                    'e' => self.options.errexit = enable,
                    'u' => self.options.nounset = enable,
                    'o' => {
                        let Some(name) = arguments.get(index) else {
                            return Err(unsupported_option(
                                "set: -o needs an option name; the only one is `pipefail`",
                            ));
                        };
                        index += 1;
                        self.set_long_option(name, enable)?;
                    }
                    other => {
                        return Err(unsupported_option(format!(
                            "set: option -{other} is not supported; this shell has -e, -u, and \
                             -o pipefail"
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn set_long_option(&mut self, name: &str, enable: bool) -> Result<(), CommandFailure> {
        match name {
            "pipefail" => self.options.pipefail = enable,
            "errexit" => self.options.errexit = enable,
            "nounset" => self.options.nounset = enable,
            other => {
                return Err(unsupported_option(format!(
                    "set: -o {other} is not supported; this shell has pipefail, errexit, and nounset"
                )));
            }
        }
        Ok(())
    }

    fn record_pipe_statuses(&mut self, stages: Vec<ExitCode>) -> Result<(), LimitExceeded> {
        self.unshare_globals()?;
        let binding = Binding::Indexed(stages.into_iter().map(|stage| stage.to_string()).collect());
        self.global_charges.remove("PIPESTATUS");
        let charge = self.budget.charge_value_bytes(binding.bytes())?;
        Arc::make_mut(&mut self.globals).insert("PIPESTATUS".to_owned(), binding);
        self.global_charges
            .insert("PIPESTATUS".to_owned(), vec![charge]);
        Ok(())
    }

    fn looping(
        &mut self,
        body: impl FnOnce(&mut Self) -> Result<Flow, FatalError>,
    ) -> Result<Flow, FatalError> {
        self.loop_depth += 1;
        let flow = body(self);
        self.loop_depth -= 1;
        flow
    }

    fn tested<T>(
        &mut self,
        suspended: bool,
        body: impl FnOnce(&mut Self) -> Result<T, FatalError>,
    ) -> Result<T, FatalError> {
        if suspended {
            self.testing_status += 1;
        }
        let outcome = body(self);
        if suspended {
            self.testing_status -= 1;
        }
        outcome
    }

    fn errexit_trip(&mut self, status: ExitCode) -> Option<Flow> {
        if !self.options.errexit || self.testing_status > 0 || status == ExitCode::SUCCESS {
            return None;
        }
        self.write_line(&format!(
            "dekopon-shell: command failed with status {status} and `set -e` is on"
        ));
        Some(Flow::Exit(status))
    }

    fn execute_pipeline(
        &mut self,
        pipeline: &Pipeline,
    ) -> Result<(ExitCode, Option<Flow>), FatalError> {
        self.budget.charge_step()?;
        if self.reader_gone && self.captures.is_empty() {
            return Ok((self.last_status, Some(Flow::Exit(self.last_status))));
        }
        let Some((last, producers)) = pipeline.commands.split_last() else {
            return Ok((ExitCode::SUCCESS, None));
        };
        let permits = self
            .budget
            .tree()
            .shell_threads()
            .reserve_many(producers.len())?;
        let pipeline_id = telemetry::next_pipeline();
        let parent_join = (!producers.is_empty()).then(|| self.jobs.at_join.replace(Vec::new()));
        let written_before =
            (!producers.is_empty()).then(|| std::mem::take(&mut self.jobs.written));
        let meters = (0..pipeline.commands.len())
            .map(|_| Arc::new(telemetry::StageMeter::default()))
            .collect::<Vec<_>>();
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: execute_pipeline, which joins every stage before returning; bound: one ShellThreads permit per producer, reserved for the whole pipeline"
        )]
        let (outcomes, diagnostics, executed, last_trace) = thread::scope(|scope| {
            let mut input = StageInput::Inherited;
            let mut running = Vec::with_capacity(producers.len());
            for ((index, command), permit) in producers.iter().enumerate().zip(permits) {
                let (writer, reader) = pipe::pipe(
                    Some(Arc::clone(&meters[index + 1])),
                    Some(Arc::clone(&meters[index])),
                    crate::interp::telemetry::stage_read,
                    crate::interp::telemetry::stage_write,
                );
                let stage_input = std::mem::replace(&mut input, StageInput::Piped(reader));
                running.push(self.spawn_stage(
                    scope,
                    StageSetup {
                        position: StagePosition {
                            pipeline: pipeline_id,
                            index,
                        },
                        negated: pipeline.negated,
                        meter: Arc::clone(&meters[index]),
                        permit,
                    },
                    command,
                    stage_input,
                    writer,
                ));
            }
            if !producers.is_empty() {
                self.stderr_capture
                    .push(self.capture_stderr(&Sink::Diagnostics));
            }
            let last_trace = telemetry::StageTrace::enter(
                pipeline_id,
                producers.len(),
                Arc::clone(&meters[producers.len()]),
            );
            let compound_span = (!producers.is_empty())
                .then(|| stage_compound_span(last, self.invoker.participant_handle()))
                .flatten();
            if let Some(span) = &compound_span {
                telemetry::record_compound_stage(span);
            }
            let _entered_compound = compound_span.as_ref().map(tracing::Span::enter);
            let executed = self.tested(pipeline.negated, |evaluator| {
                evaluator.execute_command(last, input)
            });
            record_compound_outcome(compound_span.as_ref(), &executed);
            drop(_entered_compound);
            last_trace.pause();
            let diagnostics = (!producers.is_empty())
                .then(|| self.stderr_capture.pop())
                .flatten()
                .map(StderrCapture::finish)
                .unwrap_or_default();
            let outcomes = self.join_stages(running);
            (outcomes, diagnostics, executed, last_trace)
        });
        self.shared_charges.clear();
        if let Some(before) = written_before {
            self.protect_last_writes(before);
        }
        let deferred =
            parent_join.and_then(|parent| std::mem::replace(&mut self.jobs.at_join, parent));

        let mut stages = Vec::with_capacity(pipeline.commands.len());
        let mut fatal = None;
        for (index, outcome) in outcomes.into_iter().enumerate() {
            match outcome {
                Ok(outcome) => {
                    self.jobs.targets.extend(outcome.targets);
                    outcome
                        .diagnostics
                        .write(&mut self.stderr_capture, &mut self.output);
                    match outcome.status {
                        Ok(status) => {
                            if index == 0
                                && let (Some(slot), Some(reader)) =
                                    (self.stdin.last_mut(), outcome.enclosing)
                            {
                                *slot = reader;
                            }
                            stages.push(status);
                        }
                        Err(error) => {
                            fatal.get_or_insert(error);
                            stages.push(ExitCode::FAILURE);
                        }
                    }
                    let pending = fatal.as_ref().or(executed.as_ref().err());
                    let landed = self.land_stage(outcome.forwarded, outcome.files, pending);
                    let failure = landing_failure(pending, landed);
                    fatal = fatal.or(failure);
                }
                Err(StageFailure::Refused(message)) => {
                    self.write_line(&message);
                    stages.push(ExitCode::FAILURE);
                }
            }
        }
        let executed = fatal.map_or(executed, Err);
        let collected = deferred.map_or(Ok(()), |ready| {
            self.collect_waited(ready, executed.as_ref().err())
        });
        self.jobs.last_command_wrote = WrittenFiles::default();
        let executed = landing_failure(executed.as_ref().err(), collected).map_or(executed, Err);
        diagnostics.write(&mut self.stderr_capture, &mut self.output);
        let last = match executed? {
            Executed::Flow(flow) => return Ok((self.last_status, Some(flow))),
            Executed::Result(result) => result,
        };
        stages.push(last.status);

        let mut status = last.status;
        if self.options.pipefail
            && let Some(failed) = stages
                .iter()
                .rev()
                .find(|stage| **stage != ExitCode::SUCCESS)
        {
            status = *failed;
        }
        self.record_pipe_statuses(stages)?;
        if pipeline.negated {
            status = invert(status);
        }
        last_trace.resume();
        self.emit(last)?;
        drop(last_trace);
        Ok((status, None))
    }

    fn protect_last_writes(&mut self, before: WrittenFiles) {
        let by_last = std::mem::replace(&mut self.jobs.written, before);
        for (name, written) in by_last.iter() {
            self.jobs.written.mark(name, *written);
        }
        self.jobs.last_command_wrote = by_last;
    }

    fn land_stage(
        &mut self,
        forwarded: Vec<crate::job::Waited>,
        files: Result<Files, LimitExceeded>,
        pending: Option<&FatalError>,
    ) -> Result<(), FatalError> {
        // A command's own writes land on top of the files of the jobs it waited for.
        self.collect_waited(forwarded, pending)?;
        self.keep_files(files?, None)?;
        Ok(())
    }

    fn join_stages(&mut self, running: Vec<Stage<'_>>) -> Vec<Result<StageOutcome, StageFailure>> {
        let mut outcomes = running.into_iter().map(Stage::join).collect::<Vec<_>>();
        for outcome in outcomes.iter_mut().flatten() {
            self.stopped_calls.append(&mut outcome.stopped_calls);
        }
        outcomes
    }

    fn spawn_stage<'scope, 'env>(
        &mut self,
        scope: &'scope Scope<'scope, 'env>,
        setup: StageSetup,
        command: &'env Command,
        input: StageInput,
        writer: PipeWriter<StageObservation>,
    ) -> Stage<'scope>
    where
        'a: 'env,
    {
        let StageSetup {
            position,
            negated,
            meter,
            permit,
        } = setup;
        let refused = |reason: &dyn std::fmt::Display| Stage::Refused {
            message: format!("dekopon-shell: pipeline stage {}: {reason}", position.index),
        };
        let stack = match self.budget.charge_value_bytes(STAGE_STACK_BYTES as u64) {
            Ok(stack) => stack,
            Err(_limit) => {
                return refused(&format_args!(
                    "cannot reserve {STAGE_STACK_BYTES} bytes of stack within the retained-value budget"
                ));
            }
        };
        let mut stage = match self.snapshot(writer) {
            Ok(stage) => stage,
            Err(limit) => return refused(&format_args!("{limit:?}")),
        };
        stage.script_stdin =
            matches!(input, StageInput::Inherited) && self.provider_reads_script_stdin();
        let enclosing = match input {
            StageInput::Inherited => self.stdin.last_mut().map(std::mem::take),
            StageInput::Piped(_) => None,
        };
        let span = tracing::Span::current();
        let dispatcher = tracing::dispatcher::get_default(Clone::clone);
        let spawned = permit.spawn(scope, STAGE_THREAD, move || {
            tracing::dispatcher::with_default(&dispatcher, || {
                let _entered = span.enter();
                let _stage_trace =
                    telemetry::StageTrace::enter(position.pipeline, position.index, meter);
                let compound_span =
                    stage_compound_span(command, stage.invoker.participant_handle());
                if let Some(span) = &compound_span {
                    telemetry::record_compound_stage(span);
                }
                let _entered_compound = compound_span.as_ref().map(tracing::Span::enter);
                let inherited = enclosing.is_some();
                if let Some(reader) = enclosing {
                    stage.stdin.push(reader);
                }
                let status = (|| {
                    let executed =
                        stage.tested(negated, |stage| stage.execute_command(command, input));
                    record_compound_outcome(compound_span.as_ref(), &executed);
                    let executed = executed?;
                    match executed {
                        Executed::Result(result) => {
                            let status = result.status;
                            stage.emit(result)?;
                            Ok(status)
                        }
                        Executed::Flow(Flow::Exit(status) | Flow::Return(status)) => Ok(status),
                        Executed::Flow(Flow::Normal | Flow::Break(_) | Flow::Continue(_)) => {
                            Ok(stage.last_status)
                        }
                    }
                })();
                let mut targets = std::mem::take(&mut stage.jobs.targets);
                if let Err(FatalError::Limit(_)) = &status {
                    stage.collect_finished_jobs(
                        targets.extract_if(.., |_, job| job.output == Some(Destination::Pipe)),
                    );
                }
                stage.stdout = None;
                let enclosing = if inherited { stage.stdin.pop() } else { None };
                let diagnostics = stage
                    .stderr_capture
                    .pop()
                    .map(StderrCapture::finish)
                    .unwrap_or_default();
                targets.retain(|_, target| {
                    if let Some(output) = &mut target.output {
                        output.close_pipe();
                        true
                    } else {
                        false
                    }
                });
                stage.jobs.written.drop_files_of_jobs();
                let tree = stage.budget.tree().clone();
                StageOutcome {
                    files: stage.take_written(&tree),
                    forwarded: stage.jobs.forwarded.unwrap_or_default(),
                    targets,
                    status,
                    diagnostics,
                    stopped_calls: stage.stopped_calls,
                    enclosing,
                }
            })
        });
        match spawned {
            Ok(handle) => Stage::Running {
                handle,
                _stack: stack,
            },
            Err(error) => refused(&error),
        }
    }

    fn provider_reads_script_stdin(&self) -> bool {
        self.script_stdin && self.stdin.len() == 1
    }

    fn copy_frames(&self) -> Result<Vec<Frame>, LimitExceeded> {
        self.frames
            .iter()
            .map(|frame| {
                let mut copy = Frame {
                    kind: frame.kind,
                    locals: frame.locals.clone(),
                    positional: frame.positional.clone(),
                    ..Frame::default()
                };
                copy.charge(self.budget.tree()).map(|()| copy)
            })
            .collect()
    }

    fn snapshot(
        &mut self,
        writer: PipeWriter<StageObservation>,
    ) -> Result<Evaluator<'a>, LimitExceeded> {
        let frames = self.copy_frames()?;
        Ok(Evaluator {
            script: Arc::clone(&self.script),
            invoker: self.invoker,
            budget: self.budget.fork(),
            nesting: self.nesting.fork(),
            limits: self.limits,
            output: OutputBuffer::new(&self.limits),
            globals: Arc::clone(&self.globals),
            global_charges: BTreeMap::new(),
            buffer_charges: BTreeMap::new(),
            frames,
            functions: self.functions.clone(),
            function_names: self.function_names.clone(),
            buffers: Arc::clone(&self.buffers),
            captures: Vec::new(),
            active_buffer: None,
            discard_capture_depth: None,
            diagnostics_depth: None,
            expansion_charges: Vec::new(),
            options: self.options,
            testing_status: self.testing_status,
            loop_depth: 0,
            status_origin: StatusOrigin::Checked,
            script_stdin: false,
            stdin: Vec::new(),
            stdout: Some(writer),
            reader_gone: false,
            stdout_redirected: false,
            shared_charges: Vec::new(),
            stderr_capture: vec![self.capture_stderr(&Sink::Diagnostics)],
            counters: telemetry::ScriptCounters::default(),
            last_status: self.last_status,
            last_substitution_status: ExitCode::SUCCESS,
            jobs: ScriptJobs {
                local: Arc::clone(&self.jobs.local),
                targets: self
                    .jobs
                    .targets
                    .iter()
                    .map(|(&id, started)| (id, started.inherited()))
                    .collect(),
                published: self.jobs.published.clone(),
                printed: self.jobs.printed.clone(),
                last: self.jobs.last,
                forwarded: Some(Vec::new()),
                ..Default::default()
            },
            stopped_calls: Vec::new(),
        })
    }

    fn adopt(&mut self) -> Result<(), LimitExceeded> {
        for (name, binding) in self.globals.iter() {
            let charge = self.budget.charge_value_bytes(binding.bytes())?;
            self.global_charges.insert(name.clone(), vec![charge]);
        }
        for (name, bytes) in self.buffers.iter() {
            let charge = self.budget.charge_value_bytes(bytes.prefix.len() as u64)?;
            self.buffer_charges.insert(name.clone(), vec![charge]);
        }
        Ok(())
    }

    fn scope(&self) -> Result<JobScope, LimitExceeded> {
        Ok(JobScope {
            functions: self.functions.clone(),
            variables: Variables {
                globals: Arc::clone(&self.globals),
                buffers: Arc::clone(&self.buffers),
                function_names: self.function_names.clone(),
                frames: self.copy_frames()?,
                options: self.options,
                last_status: self.last_status,
            },
        })
    }

    fn seed(
        &self,
        background: &Background,
        files: &Arc<ReturnedFiles>,
        completion: &crate::JobCompletion,
    ) -> Result<JobSeed, JobRefusal> {
        let JobScope {
            functions,
            variables,
        } = self.scope()?;
        let definitions = &self.script.definitions;
        let functions = functions
            .into_iter()
            .map(|(name, body)| Some((name, definitions.function_number(&body)?)))
            .collect::<Option<_>>();
        let statement = definitions.job_number(&background.statement);
        let (Some(functions), Some(statement)) = (functions, statement) else {
            return Err(JobRefusal::Unserved);
        };
        let variables = Stored::of(&variables).map_err(|error| {
            dekopon_core::warn_event!(
                event: "shell_job_uncopied",
                class: "unwritten",
                error: &error
            );
            JobRefusal::Uncopied
        })?;
        Ok(JobSeed {
            progress: crate::JobProgress::for_job(self.budget.tree(), &self.limits),
            completion: completion.clone(),
            text: Arc::clone(&background.text),
            script: Arc::clone(&self.script.text),
            part: JobPart {
                statement,
                functions,
            },
            variables,
            files: Arc::downgrade(files),
            tree: self.budget.tree().clone(),
        })
    }

    fn start_job(&mut self, background: &Background) -> Result<ExitCode, FatalError> {
        let local = Arc::clone(&self.jobs.local);
        let control = self.invoker.job_control().unwrap_or(local.as_ref());
        let files = Arc::default();
        let completion = crate::JobCompletion::default();
        let started = self
            .seed(background, &files, &completion)
            .and_then(|seed| control.start(seed))
            .map(|id| (id, None))
            .or_else(|error| {
                let reason = error.foreground_reason().ok_or(error)?;
                self.write_line(&format!("{reason}, so this job runs in the foreground"));
                self.nested(|evaluator| {
                    evaluator.run_foreground(control, background, &files, &completion)
                })
            });
        Ok(match started {
            Ok((id, limit)) => {
                self.write_line(&format!("[{id}]"));
                let output = Destination::for_job(self, &Sink::Value);
                self.jobs.targets.insert(
                    id,
                    Started {
                        completion,
                        output: Some(output),
                        files,
                    },
                );
                if let Some(capture) = self.captures.last_mut() {
                    capture.jobs.insert(id);
                }
                self.jobs.last = Some(id);
                if let Some(error) = limit {
                    return Err(error.into());
                }
                ExitCode::SUCCESS
            }
            Err(JobRefusal::Limit(error)) => return Err(error.into()),
            Err(refusal) => {
                self.write_line(&refusal.to_string());
                ExitCode::FAILURE
            }
        })
    }

    fn run_foreground(
        &self,
        control: &dyn crate::JobControl,
        background: &Background,
        files: &ReturnedFiles,
        completion: &crate::JobCompletion,
    ) -> Result<(JobId, Option<LimitExceeded>), JobRefusal> {
        let job = JobCopy {
            script: Arc::clone(&self.script),
            statement: Arc::clone(&background.statement),
            scope: self.scope()?,
        };
        let started = std::time::Instant::now();
        let (ran, limit) = evaluate_job(
            job,
            crate::JobProgress::for_job(self.budget.tree(), &self.limits),
            self.invoker,
            &self.budget,
            Execution::Foreground(self.nesting.fork(), Arc::clone(&self.jobs.local)),
        );
        if let Some(stored) = ran.files {
            files.get_or_init(|| stored);
        }
        let exit = ran.exit_code;
        let result = crate::JobResult {
            exit,
            outcome: match limit {
                Some(LimitExceeded::Cancelled) => JobOutcome::Cancelled,
                Some(LimitExceeded::Deadline { .. }) => JobOutcome::Deadline,
                None if exit == ExitCode::SUCCESS => JobOutcome::Succeeded,
                None
                | Some(
                    LimitExceeded::Steps { .. }
                    | LimitExceeded::CapabilityCalls { .. }
                    | LimitExceeded::RecursionDepth { .. }
                    | LimitExceeded::ShellThreads { .. }
                    | LimitExceeded::ValueBytes { .. },
                ) => JobOutcome::Failed,
            },
            output: ran
                .output
                .settle_job(|whole| control.keep_output(self.invoker, whole)),
            assets: ran.assets,
            asset_errors: Vec::new(),
        };
        let result = Arc::new(result);
        completion.publish(&result);
        let id = control.file(Arc::clone(&background.text), started, result)?;
        Ok((id, limit))
    }

    fn collect_finished_jobs(&mut self, targets: impl IntoIterator<Item = (JobId, Started)>) {
        let targets = targets.into_iter().collect::<Vec<_>>();
        if let Some(control) = self.invoker.job_control() {
            let started = targets.iter().filter(|(_, job)| job.output.is_some());
            control.refresh(&started.map(|(id, _)| *id).collect::<Vec<_>>());
        }
        for (id, job) in targets {
            if let Some(output) = job.output
                && let Some(result) = job.completion.finished()
                && let Err(error) = self.collect_local(id, job.files, output, Some(result))
            {
                tracing::debug!(job.id = %id, ?error, "shell.job.collection_failed");
            }
        }
    }

    fn collect_waited(
        &mut self,
        ready: Vec<crate::job::Waited>,
        pending: Option<&FatalError>,
    ) -> Result<(), FatalError> {
        for (id, collection) in ready {
            if let Err(error) = self.collect_job((id, collection)) {
                if let Some(FatalError::Limit(_)) = pending {
                    tracing::debug!(job.id = %id, ?error, "shell.job.collection_failed");
                } else {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn collect_job(&mut self, (id, collection): crate::job::Waited) -> Result<(), FatalError> {
        if let Collection::Collected { files, terminal } = collection {
            return self.collect_local(id, files, Destination::Terminal, terminal);
        }
        let started = self.jobs.targets.remove(&id);
        if started.is_none() {
            if self.jobs.printed.contains(&id) {
                return Ok(());
            }
            if let Some(deferred) = &mut self.jobs.at_join {
                deferred.push((id, collection));
                return Ok(());
            }
        }
        let output = match started {
            Some(Started {
                output: Some(output),
                files,
                ..
            }) => {
                let result = match collection {
                    Collection::Exited(result) => Some(result),
                    Collection::Evicted | Collection::Collected { .. } => None,
                };
                return self.collect_local(id, files, output, result);
            }
            inherited => {
                if let Some(started) = inherited {
                    self.publish_job_files(id, &started.files)?;
                }
                if let Some(forwarded) = &mut self.jobs.forwarded {
                    if let Collection::Exited(_) = collection {
                        self.jobs.printed.insert(id);
                    }
                    forwarded.push((id, collection));
                    return Ok(());
                }
                if let Some(capture) = self.captures.last_mut() {
                    capture.jobs.insert(id);
                }
                Destination::for_job(self, &Sink::Value)
            }
        };
        if let Collection::Exited(result) = collection
            && self.jobs.printed.insert(id)
        {
            StageOut::job(output).wait_output(self, id, &result)?;
        }
        Ok(())
    }

    fn collect_local(
        &mut self,
        id: JobId,
        files: Arc<ReturnedFiles>,
        output: Destination,
        mut result: Option<Arc<crate::JobResult>>,
    ) -> Result<(), FatalError> {
        let first = self.jobs.printed.insert(id);
        if let Some(forwarded) = &mut self.jobs.forwarded {
            let terminal = if let Destination::Terminal = output {
                result.take()
            } else {
                None
            };
            forwarded.push((
                id,
                Collection::Collected {
                    files: Arc::clone(&files),
                    terminal,
                },
            ));
        }
        self.publish_job_files(id, &files)?;
        if first && let Some(result) = result {
            StageOut::job(output).wait_output(self, id, &result)?;
        }
        Ok(())
    }

    fn publish_job_files(&mut self, id: JobId, returned: &ReturnedFiles) -> Result<(), FatalError> {
        let Some(stored) = returned.get() else {
            return Ok(());
        };
        let finished: FinishedFiles<'_> = stored.read().map_err(|error| {
            FatalError::Assertion(format!("job {id}'s files could not be read: {error}"))
        })?;
        let files = finished
            .into_iter()
            .map(|(name, FinishedFile { written, bytes })| {
                let file = ReturnedFile {
                    written,
                    charge: self.budget.charge_value_bytes(bytes.held())?,
                    bytes: bytes.into_owned(),
                };
                Ok((name, file))
            })
            .collect::<Result<Files, LimitExceeded>>()?;
        self.keep_files(files, Some(id))?;
        Ok(())
    }

    fn finished_files(&self) -> std::io::Result<Option<Stored>> {
        let written = &self.jobs.written;
        let files: FinishedFiles<'_> = written
            .iter()
            .filter_map(|(name, written)| {
                let file = FinishedFile {
                    written: *written,
                    bytes: Cow::Borrowed(self.buffers.get(name)?),
                };
                Some((name.clone(), file))
            })
            .collect();
        (!files.is_empty()).then(|| Stored::of(&files)).transpose()
    }

    fn take_written(&mut self, tree: &TreeContext) -> Result<Files, LimitExceeded> {
        if self.jobs.written.is_empty() {
            return Ok(Files::new());
        }
        self.buffer_charges.clear();
        self.shared_charges.clear();
        let mut buffers = Arc::unwrap_or_clone(std::mem::take(&mut self.buffers));
        std::mem::take(&mut self.jobs.written)
            .into_files()
            .filter_map(|(name, written)| {
                let bytes = buffers.remove(&name)?;
                Some(tree.retain(bytes.prefix.len() as u64).map(|charge| {
                    let file = ReturnedFile {
                        written,
                        bytes,
                        charge,
                    };
                    (name, file)
                }))
            })
            .collect()
    }

    fn keep_files(&mut self, files: Files, job: Option<JobId>) -> Result<(), LimitExceeded> {
        for (name, file) in files {
            let mut written = file.written;
            if let Some(id) = job {
                written.by = Writer::Jobs;
                match written.change {
                    Change::Created => {}
                    Change::Appended | Change::Replaced => {
                        let published = &mut self.jobs.published;
                        if published.get(&name).is_some_and(|newer| *newer > id) {
                            continue;
                        }
                        published.insert(name.clone(), id);
                    }
                }
            }
            match written.change {
                Change::Created if self.buffers.contains_key(&name) => continue,
                Change::Created | Change::Appended | Change::Replaced => {}
            }
            if self.jobs.last_command_outranks_file(&name, job) {
                continue;
            }
            self.unshare_buffers()?;
            self.jobs.written.mark(&name, written);
            self.buffer_charges.insert(name.clone(), vec![file.charge]);
            Arc::make_mut(&mut self.buffers).insert(name, file.bytes);
        }
        Ok(())
    }

    fn copy_stdin(
        &mut self,
        input: StageInput,
        sink: &Sink,
    ) -> Result<CommandResult, CommandFailure> {
        let mut output = StageOut::new(self, sink, OutputMode::Copy);
        let mut piped = match input {
            StageInput::Piped(reader) => Some(reader),
            StageInput::Inherited => None,
        };
        if piped.is_none() && self.stdin.is_empty() {
            return Ok(CommandResult::status(ExitCode::SUCCESS));
        }
        while let Some(reader) = piped.as_mut().or_else(|| self.stdin.last_mut()) {
            let ReadOutcome::Bytes(chunk) = reader.read(self.budget.tree())? else {
                break;
            };
            self.budget.charge_step()?;
            if !output.write(&mut WriteTarget::split(self).1, &chunk)? {
                break;
            }
        }
        output.finish(self, ExitCode::SUCCESS)
    }

    fn execute_command(
        &mut self,
        command: &Command,
        input: StageInput,
    ) -> Result<Executed, FatalError> {
        let parent = std::mem::take(&mut self.expansion_charges);
        let result = match command {
            Command::Simple(command) => self.execute_simple_command(command, input),
            Command::Compound {
                statement,
                redirects,
            } => self.nested(|this| this.execute_compound_command(statement, redirects, input)),
        };
        self.expansion_charges = parent;
        result
    }

    fn execute_compound_command(
        &mut self,
        statement: &Statement,
        redirects: &[Redirect],
        input: StageInput,
    ) -> Result<Executed, FatalError> {
        self.status_origin = StatusOrigin::Checked;
        let (stdout, stderr) = match self.resolve_redirects(redirects) {
            Ok(sinks) => sinks,
            Err(failure) => {
                return self.failed(failure);
            }
        };
        self.open_buffers(&[&stdout, &stderr])?;
        let capturing = stderr != Sink::Diagnostics;
        if capturing {
            self.stderr_capture.push(self.capture_stderr(&stderr));
        }
        let previous_buffer = match &stdout {
            Sink::Buffer { name, .. } => self
                .active_buffer
                .replace((name.clone(), self.captures.len())),
            Sink::Value => None,
            Sink::Diagnostics | Sink::Discard => self.active_buffer.take(),
        };

        let piped = match input {
            StageInput::Piped(reader) => {
                self.stdin.push(reader);
                true
            }
            StageInput::Inherited => false,
        };
        let previous_discard = self.discard_capture_depth;
        match stdout {
            Sink::Discard => self.discard_capture_depth = Some(self.captures.len()),
            Sink::Buffer { .. } | Sink::Diagnostics => self.discard_capture_depth = None,
            Sink::Value => {}
        }
        let previous_diagnostics = self.diagnostics_depth;
        if stdout == Sink::Diagnostics {
            self.diagnostics_depth = Some(self.captures.len());
        }
        let redirected = self.stdout_redirected;
        self.stdout_redirected |= stdout != Sink::Value;
        let flow = self.execute_statement(statement);
        self.stdout_redirected = redirected;
        self.discard_capture_depth = previous_discard;
        self.diagnostics_depth = previous_diagnostics;
        if stdout != Sink::Value {
            self.active_buffer = previous_buffer;
        }

        if piped {
            self.stdin.pop();
        }
        let diagnostics = capturing
            .then(|| self.stderr_capture.pop())
            .flatten()
            .map(StderrCapture::finish)
            .unwrap_or_default();

        let flow = flow?;
        let status = match flow {
            Flow::Normal => self.last_status,
            Flow::Break(_) | Flow::Continue(_) | Flow::Return(_) | Flow::Exit(_) => {
                self.route_flow_diagnostics(diagnostics, &stdout, &stderr)?;
                return Ok(Executed::Flow(flow));
            }
        };

        let mut result = CommandResult::status(status);
        if stderr == Sink::Value {
            if let Sink::Buffer { name, .. } = &stdout {
                self.append_buffer(name, diagnostics)?;
            } else {
                merge_diagnostics(&mut result, diagnostics);
            }
        } else {
            self.route_diagnostics(diagnostics, &stderr)?;
        }
        retain_value(&self.budget, &result.value, &mut result.retained)?;

        match stdout {
            Sink::Value => Ok(Executed::Result(result)),
            Sink::Diagnostics => self.redirect_result(result, &stdout),
            Sink::Discard | Sink::Buffer { .. } => {
                Ok(Executed::Result(CommandResult::status(result.status)))
            }
        }
    }

    fn expand_command_argv(&mut self, words: &[Word]) -> Result<Vec<crate::Arg>, CommandFailure> {
        let local_assignment = matches!(
            words.first(),
            Some(Word { parts }) if matches!(parts.as_slice(), [WordPart::Literal(name)] if name == "local")
        );
        let mut argv = Vec::new();
        for (index, word) in words.iter().enumerate() {
            let assignment = local_assignment
                && index > 0
                && matches!(
                    word.parts.first(),
                    Some(WordPart::Literal(text)) if text.split_once('=').is_some_and(|(name, _)| is_variable_name(name))
                );
            let expanded = if assignment {
                let RetainedText { text, retained } = self.expanded_assignment(word)?;
                self.expansion_charges.extend(retained);
                vec![text]
            } else {
                self.expand_word(word)?
            };
            if let [WordPart::Asset(number)] = word.parts.as_slice() {
                argv.push(crate::Arg::Asset(*number));
            } else {
                argv.extend(expanded.into_iter().map(crate::Arg::Text));
            }
        }
        Ok(argv)
    }

    fn execute_simple_command(
        &mut self,
        command: &SimpleCommand,
        input: StageInput,
    ) -> Result<Executed, FatalError> {
        self.budget.charge_step()?;

        self.last_substitution_status = ExitCode::SUCCESS;
        let mut argv = match self.expand_command_argv(&command.words) {
            Ok(argv) => argv,
            Err(failure) => {
                return self.failed(failure);
            }
        };

        // `--help` wins only when the script wrote it as the command's one bare, unquoted word.
        let literal_help = argv.len() == 2
            && matches!(
                command.words.as_slice(),
                [_, Word { parts }] if matches!(parts.as_slice(), [WordPart::Literal(only)] if only == "--help")
            );

        let transient = !argv.is_empty();
        let mut restore = None;
        let mut substitution_status = self.last_substitution_status;
        for assignment in &command.assignments {
            let assigned = if transient {
                self.prefix_assignment(assignment, &mut restore)
            } else {
                self.assignment(assignment)
            };
            if let Err(failure) = assigned {
                self.restore_all(restore);
                return self.failed(failure);
            }
            substitution_status = self.last_substitution_status;
        }

        let mut here_doc_charges = Vec::new();
        let start = self.expansion_charges.len();
        let input = match command.here_doc.as_ref().and_then(HereDocument::body) {
            None => input,
            Some(body) => match self.expand_preserved_fields(&body.parts, ExpansionOutput::Unsplit)
            {
                Ok(fields) => {
                    here_doc_charges = self.expansion_charges.split_off(start);
                    let text = match self.joined(fields) {
                        Ok((text, charge)) => {
                            here_doc_charges.push(charge);
                            text
                        }
                        Err(limit) => {
                            self.restore_all(restore);
                            return Err(limit.into());
                        }
                    };
                    StageInput::Piped(PipeReader::from_bytes(
                        text.into_bytes(),
                        None,
                        crate::interp::telemetry::stage_read,
                    ))
                }
                Err(failure) => {
                    self.restore_all(restore);
                    return self.failed(failure);
                }
            },
        };

        let (stdout, stderr) = match self.resolve_redirects(&command.redirects) {
            Ok(sinks) => sinks,
            Err(failure) => {
                self.restore_all(restore);
                return self.failed(failure);
            }
        };

        self.open_buffers(&[&stdout, &stderr])?;
        if argv.is_empty() {
            return Ok(Executed::Result(CommandResult::status(substitution_status)));
        }

        let capturing = stderr != Sink::Diagnostics;
        if capturing {
            self.stderr_capture.push(self.capture_stderr(&stderr));
        }
        let redirected = self.stdout_redirected;
        self.stdout_redirected |= stdout != Sink::Value;
        let active_buffer = (stdout != Sink::Value)
            .then(|| self.active_buffer.take())
            .flatten();
        if let Sink::Buffer { name, .. } = &stdout {
            self.active_buffer = Some((name.clone(), self.captures.len()));
        }
        let executed = self.run_argv(&mut argv, input, literal_help, &stdout);
        if stdout != Sink::Value {
            self.active_buffer = active_buffer;
        }
        self.stdout_redirected = redirected;
        // The stderr capture is removed before the fallible step that follows can return early, so
        // a fatal error can never leave a capture installed that silently swallows the rest of the
        // script's diagnostics.
        let diagnostics = capturing
            .then(|| self.stderr_capture.pop())
            .flatten()
            .map(StderrCapture::finish)
            .unwrap_or_default();
        self.restore_all(restore);
        drop(here_doc_charges);
        let executed = executed?;
        let Executed::Result(mut result) = executed else {
            self.route_flow_diagnostics(diagnostics, &stdout, &stderr)?;
            return Ok(executed);
        };

        if stderr == Sink::Value {
            merge_diagnostics(&mut result, diagnostics);
        } else {
            self.route_diagnostics(diagnostics, &stderr)?;
        }

        self.redirect_result(result, &stdout)
    }

    fn redirect_result(
        &mut self,
        result: CommandResult,
        sink: &Sink,
    ) -> Result<Executed, FatalError> {
        match sink {
            Sink::Value => Ok(Executed::Result(result)),
            Sink::Discard | Sink::Diagnostics | Sink::Buffer { .. } => {
                let status = result.status;
                self.emit_to(result, sink)?;
                Ok(Executed::Result(CommandResult::status(status)))
            }
        }
    }

    fn open_buffers(&mut self, sinks: &[&Sink]) -> Result<(), LimitExceeded> {
        for sink in sinks {
            if let Sink::Buffer { name, append } = sink {
                let change = match (*append, self.buffers.contains_key(name)) {
                    (true, true) => continue,
                    (true, false) => Change::Created,
                    (false, _) => Change::Replaced,
                };
                self.unshare_buffers()?;
                Arc::make_mut(&mut self.buffers).insert(name.clone(), CapturedBytes::default());
                self.jobs.written.mark_command(name, change);
                self.buffer_charges.remove(name);
            }
        }
        Ok(())
    }

    fn resolve_redirects(
        &mut self,
        redirects: &[Redirect],
    ) -> Result<(Sink, Sink), CommandFailure> {
        let mut stdout = Sink::Value;
        let mut stderr = Sink::Diagnostics;
        for redirect in redirects {
            let sink = match &redirect.target {
                RedirectTarget::Stream(Stream::Stdout) => stdout.clone(),
                RedirectTarget::Stream(Stream::Stderr) => stderr.clone(),
                RedirectTarget::Stream(Stream::Both) => {
                    unreachable!("the lexer never produces `&` as a duplication target")
                }
                RedirectTarget::Buffer { append, target } => {
                    let expanded = self.expand_word(target)?;
                    let [name] = expanded.as_slice() else {
                        return Err(CommandFailure::usage(
                            "dekopon-shell: a redirection target must expand to exactly one buffer name",
                        ));
                    };
                    match name.as_str() {
                        DEV_NULL => Sink::Discard,
                        "/dev/stdout" | "/dev/fd/1" => stdout.clone(),
                        "/dev/stderr" | "/dev/fd/2" => stderr.clone(),
                        _ => Sink::Buffer {
                            name: name.clone(),
                            append: *append,
                        },
                    }
                }
            };
            match redirect.source {
                Stream::Stdout => stdout = sink,
                Stream::Stderr => stderr = sink,
                Stream::Both => {
                    stdout = sink.clone();
                    stderr = sink;
                }
            }
        }
        Ok((stdout, stderr))
    }

    fn route_flow_diagnostics(
        &mut self,
        diagnostics: CapturedBytes,
        stdout: &Sink,
        stderr: &Sink,
    ) -> Result<(), FatalError> {
        if *stderr != Sink::Value || diagnostics.is_empty() {
            return self.route_diagnostics(diagnostics, stderr);
        }
        if *stdout != Sink::Value {
            return self.route_diagnostics(diagnostics, stdout);
        }
        let mut result = CommandResult::status(ExitCode::SUCCESS);
        merge_diagnostics(&mut result, diagnostics);
        retain_value(&self.budget, &result.value, &mut result.retained)?;
        self.emit(result)?;
        Ok(())
    }

    fn route_diagnostics(
        &mut self,
        diagnostics: CapturedBytes,
        sink: &Sink,
    ) -> Result<(), FatalError> {
        if diagnostics.is_empty() {
            return Ok(());
        }
        match sink {
            Sink::Discard => {}
            Sink::Diagnostics | Sink::Value => {
                diagnostics.write(&mut self.stderr_capture, &mut self.output);
            }
            Sink::Buffer { name, .. } => self.append_buffer(name, diagnostics)?,
        }
        Ok(())
    }

    fn restore_all(&mut self, restore: Option<usize>) {
        if let Some(depth) = restore {
            self.frames.truncate(depth);
        }
    }

    fn flush_buffer_diagnostics(&mut self, name: &str) -> Result<(), LimitExceeded> {
        for index in 0..self.stderr_capture.len() {
            let capture = &mut self.stderr_capture[index];
            if let Destination::Buffer(target, _) = &capture.destination
                && target == name
            {
                let next =
                    StderrCapture::new(&self.limits, &self.budget, capture.destination.clone());
                let pending = std::mem::replace(capture, next).finish();
                self.append_buffer(name, pending)?;
            }
        }
        Ok(())
    }

    fn append_buffer(&mut self, name: &str, bytes: CapturedBytes) -> Result<(), LimitExceeded> {
        if bytes.is_empty() {
            return Ok(());
        }
        self.unshare_buffers()?;
        let buffer = Arc::make_mut(&mut self.buffers)
            .entry(name.to_owned())
            .or_default();
        if buffer.omitted.bytes == 0 {
            let charge = self.budget.charge_value_bytes(bytes.prefix.len() as u64)?;
            self.buffer_charges
                .entry(name.to_owned())
                .or_default()
                .push(charge);
        }
        if buffer.is_empty() {
            *buffer = bytes;
        } else {
            buffer.append(&bytes.prefix, bytes.omitted);
        }
        self.jobs.written.mark_command(name, Change::Appended);
        Ok(())
    }

    fn append_charged_buffer_bytes(
        &mut self,
        name: &str,
        bytes: &[u8],
        charges: Vec<dekopon_process::RetainedBytes>,
    ) -> Result<(), LimitExceeded> {
        append_charged_buffer(
            &self.budget,
            BufferStorage {
                buffers: &mut self.buffers,
                charges: &mut self.buffer_charges,
                shared_charges: &mut self.shared_charges,
                written: &mut self.jobs.written,
            },
            name,
            bytes,
            charges,
        )
    }

    fn run_argv(
        &mut self,
        argv: &mut [crate::Arg],
        input: StageInput,
        literal_help: bool,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let command = argv[0].to_string();
        let command = command.as_str();
        let typed_arguments = &mut argv[1..];

        let (kind, resolution) = if ControlWord::lookup(command).is_some() {
            (CommandKind::Control, None)
        } else {
            let resolution = builtins::resolve(command, &self.function_names, self.invoker);
            (CommandKind::of(&resolution), Some(resolution))
        };
        let mut arguments: Vec<_> = match resolution {
            Some(Resolution::Builtin(_)) => typed_arguments
                .iter_mut()
                .map(|arg| match arg {
                    crate::Arg::Text(text) => std::mem::take(text),
                    crate::Arg::Asset(number) => number.to_string(),
                })
                .collect(),
            None
            | Some(
                Resolution::ProviderCommand
                | Resolution::NotFound
                | Resolution::Function
                | Resolution::Rejected(_),
            ) => typed_arguments.iter().map(ToString::to_string).collect(),
        };
        self.counters.charge(kind);
        let span = telemetry::command_span(
            command,
            kind,
            arguments.len(),
            self.invoker.participant_handle(),
        );
        let _entered = span.enter();
        let traced = !span.is_disabled();
        if traced {
            telemetry::record_arguments(&span, &arguments);
        }

        let executed = self.dispatch_command(
            command,
            &mut arguments,
            resolution,
            typed_arguments,
            input,
            literal_help,
            stdout_sink,
        );
        let (status, outcome) = match &executed {
            Ok(Executed::Result(result)) => {
                (result.status, telemetry::outcome_label(result.status))
            }
            Ok(Executed::Flow(flow)) => {
                let status = match flow {
                    Flow::Return(status) | Flow::Exit(status) => *status,
                    Flow::Normal | Flow::Break(_) | Flow::Continue(_) => ExitCode::SUCCESS,
                };
                (status, telemetry::outcome_label(status))
            }
            Err(fatal) => (
                telemetry::fatal_exit_code(fatal),
                telemetry::fatal_outcome(fatal),
            ),
        };
        span.record("shell.command.exit_code", status.get());
        span.record("outcome", outcome);
        self.counters.record_status(status);
        if traced && let Ok(Executed::Result(result)) = &executed {
            telemetry::record_output(&span, &result.value);
        }
        if traced {
            telemetry::record_stage_command(&span);
        }
        executed
    }

    fn run_stream(
        &mut self,
        name: &str,
        parsed: Result<Reading<'_>, CommandFailure>,
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let (parsed, operand) = match parsed {
            Ok(Reading::One(parsed, operand)) => (parsed, operand),
            Ok(Reading::Several(several, files)) => {
                return self.run_several(name, (several, &files), input, stdout_sink);
            }
            Err(failure) => return self.failed(failure),
        };
        let mode = match &parsed {
            ParsedStream::Text(operation) if operation.skips_input() => {
                return Ok(Executed::Result(CommandResult::status(ExitCode::FAILURE)));
            }
            ParsedStream::Cat([]) => {
                let outcome = self.copy_stdin(input, stdout_sink);
                return self.completed(outcome);
            }
            ParsedStream::Cat(_) => OutputMode::Named,
            ParsedStream::Base64(_) => OutputMode::Base64,
            ParsedStream::Awk(_) => OutputMode::Awk,
            ParsedStream::Lines(_)
            | ParsedStream::Headed(..)
            | ParsedStream::Text(_)
            | ParsedStream::TextIn(..)
            | ParsedStream::Extra(_)
            | ParsedStream::WcRow(..)
            | ParsedStream::Jq(_)
            | ParsedStream::Number(_) => OutputMode::Lines,
        };
        let mut output = StageOut::new(self, stdout_sink, mode);
        let outcome = match parsed {
            ParsedStream::Cat(arguments) => {
                let mut failed = None;
                builtins::misc::cat_stream(arguments, |file| {
                    match output.named(self, file, stdout_sink) {
                        Err(failure) if arguments.len() > 1 => {
                            let status = self
                                .absorb(failure.naming(name, file))
                                .map_err(CommandFailure::Fatal)?;
                            failed.get_or_insert(status);
                            Ok(!self.reader_gone)
                        }
                        outcome => outcome,
                    }
                })
                .map(|()| status_of(failed))
            }
            parsed @ (ParsedStream::Base64(_)
            | ParsedStream::Lines(_)
            | ParsedStream::Headed(..)
            | ParsedStream::Text(_)
            | ParsedStream::TextIn(..)
            | ParsedStream::Extra(_)
            | ParsedStream::WcRow(..)
            | ParsedStream::Jq(_)
            | ParsedStream::Awk(_)
            | ParsedStream::Number(_)) => {
                self.run_operand(name, operand.as_deref(), parsed, input, &mut output)
            }
        };
        self.finish_stream(outcome, output)
    }

    fn cat_numbered(
        &mut self,
        names: &[&str],
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let mut output = StageOut::new(self, stdout_sink, OutputMode::Lines);
        let mut numbers = builtins::misc::LineNumbers::default();
        let names = if names.is_empty() { &["-"] } else { names };
        let outcome = self
            .each_file("cat", names, input, |evaluator, file, input| {
                let parsed = ParsedStream::Number(&mut numbers);
                evaluator.run_one_of("cat", file, parsed, input, &mut output)?;
                Ok(std::ops::ControlFlow::Continue(()))
            })
            .map(status_of);
        self.finish_stream(outcome, output)
    }

    fn run_operand(
        &mut self,
        command: &str,
        operand: Option<&str>,
        parsed: ParsedStream<'_>,
        input: StageInput,
        output: &mut StageOut,
    ) -> Result<ExitCode, CommandFailure> {
        let failure_status = parsed.failure_status();
        let ran = match self.text_input(command, operand, input)? {
            TextInput::File(path) => self.run_on_file(command, path, parsed, output),
            TextInput::Stream(input, charge) => {
                use builtins::awk::StageReader;
                let mut budget = self.budget.fork();
                let (stdin, mut target) = WriteTarget::split(self);
                let input = match input {
                    StageInput::Piped(reader) => StageReader::Ready(reader, charge),
                    StageInput::Inherited => StageReader::Inherited(stdin.last_mut()),
                };
                parsed.run(input, &mut budget, &mut |bytes| {
                    output.write(&mut target, bytes)
                })
            }
        };
        ran.map_err(|failure| failure.failed_as(failure_status))
    }

    fn finish_stream(
        &mut self,
        outcome: Result<ExitCode, CommandFailure>,
        mut output: StageOut,
    ) -> Result<Executed, FatalError> {
        output.flush_diagnostics(self);
        let status = outcome.or_else(|failure| self.absorb(failure))?;
        let outcome = output.finish(self, status);
        self.completed(outcome)
    }

    fn text_input<'n>(
        &self,
        command: &str,
        name: Option<&'n str>,
        input: StageInput,
    ) -> Result<TextInput<'n>, CommandFailure> {
        let Some(name) = name.filter(|name| *name != "-") else {
            return Ok(TextInput::Stream(input, None));
        };
        check_buffer_operand(command, name)?;
        if name == DEV_NULL {
            return Ok(TextInput::Stream(
                StageInput::Piped(PipeReader::default()),
                None,
            ));
        }
        let Some(bytes) = self.buffers.get(name) else {
            return Ok(TextInput::File(name));
        };
        bytes.require_complete().map_err(CommandFailure::Fatal)?;
        let charge = self.budget.charge_value_bytes(bytes.prefix.len() as u64)?;
        let reader = PipeReader::from_bytes(bytes.prefix.clone(), None, telemetry::stage_read);
        Ok(TextInput::Stream(StageInput::Piped(reader), Some(charge)))
    }

    fn failed(&mut self, failure: CommandFailure) -> Result<Executed, FatalError> {
        self.absorb(failure)
            .map(|status| Executed::Result(CommandResult::status(status)))
    }

    fn completed(
        &mut self,
        outcome: Result<CommandResult, CommandFailure>,
    ) -> Result<Executed, FatalError> {
        match outcome {
            Ok(result) => Ok(Executed::Result(result)),
            Err(failure) => self.failed(failure),
        }
    }

    fn append_named_buffer(
        &mut self,
        source: &str,
        destination: &str,
    ) -> Result<(), LimitExceeded> {
        self.unshare_buffers()?;
        let length = self
            .buffers
            .get(source)
            .map_or(0, |buffer| buffer.prefix.len());
        let buffers = Arc::make_mut(&mut self.buffers);
        let save = buffers
            .get(destination)
            .is_none_or(|target| target.omitted.bytes == 0);
        if save {
            self.buffer_charges
                .entry(destination.to_owned())
                .or_default()
                .push(self.budget.charge_value_bytes(length as u64)?);
        }
        if source == destination {
            if let Some(bytes) = buffers.get_mut(source) {
                if bytes.omitted.bytes == 0 {
                    bytes.prefix.extend_from_within(..length);
                } else {
                    let omitted = bytes.omitted;
                    bytes.omitted.push(&bytes.prefix);
                    bytes.omitted.append(omitted);
                }
            }
        } else {
            let mut target = buffers.remove(destination).unwrap_or_default();
            if let Some(bytes) = buffers.get(source) {
                target.append(&bytes.prefix, bytes.omitted);
            }
            buffers.insert(destination.to_owned(), target);
        }
        if length > 0 {
            self.jobs
                .written
                .mark_command(destination, Change::Appended);
        }
        Ok(())
    }

    fn run_simple_builtin(
        &mut self,
        run: builtins::Run,
        arguments: &[String],
        input: StageInput,
    ) -> Result<Executed, FatalError> {
        drop(input);
        let mut context = BuiltinContext {
            invoker: self.invoker,
            budget: &mut self.budget,
            jobs: &mut self.jobs,
        };
        let outcome = run(&mut context, arguments, None);
        self.completed(outcome)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "each argument is an independent piece of run_argv's execution context, not a \
                  group that wants its own type"
    )]
    fn dispatch_command(
        &mut self,
        command: &str,
        arguments: &mut [String],
        resolution: Option<Resolution>,
        typed_arguments: &[crate::Arg],
        input: StageInput,
        literal_help: bool,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let Some(resolution) = resolution else {
            if let Some(executed) = self.run_control_word(command, arguments, input)? {
                return Ok(executed);
            }
            self.write_line(&crate::command_not_found(command));
            return Ok(Executed::Result(CommandResult::status(ExitCode::NOT_FOUND)));
        };

        match resolution {
            Resolution::Rejected(reason) => Err(FatalError::Unsupported(reason.to_owned())),
            Resolution::Function => self.call_function(command, arguments, input, stdout_sink),
            Resolution::Builtin(builtin) => builtin.run(
                self,
                arguments,
                input,
                if literal_help {
                    BuiltinMode::Help
                } else {
                    BuiltinMode::Run
                },
                stdout_sink,
            ),
            Resolution::ProviderCommand => {
                if literal_help {
                    if let Some(page) = self.invoker.command_word_help().get(command) {
                        return self.emit_rendered(page.clone(), String::new(), 0);
                    }
                    return self.emit_rendered(
                        String::new(),
                        format!("{command}: help is unavailable\n"),
                        2,
                    );
                }
                let call = crate::RunCall {
                    word: command.to_owned(),
                    argv: typed_arguments.to_vec(),
                };
                let outcome = self.run_provider(call, input, stdout_sink);
                self.completed(outcome)
            }
            Resolution::NotFound => {
                let call = crate::RunCall {
                    word: command.to_owned(),
                    argv: typed_arguments.to_vec(),
                };
                match self.run_provider(call, input, stdout_sink) {
                    Err(CommandFailure::Fatal(FatalError::Limit(
                        error @ LimitExceeded::ShellThreads { .. },
                    ))) => {
                        tracing::debug!(?error, "shell.command.unresolved.thread_limit");
                        self.write_line(&crate::command_not_found(command));
                        Ok(Executed::Result(CommandResult::status(ExitCode::NOT_FOUND)))
                    }
                    outcome => self.completed(outcome),
                }
            }
        }
    }

    fn run_provider(
        &mut self,
        call: crate::RunCall,
        input: StageInput,
        sink: &Sink,
    ) -> Result<CommandResult, CommandFailure> {
        self.budget.check_deadline()?;
        let mut capability = call.word.clone();
        let needs_feeder = match &input {
            StageInput::Inherited => self.provider_reads_script_stdin(),
            StageInput::Piped(_) => true,
        };
        let (call_permit, feeder_permit) = self.call_permits(needs_feeder.then_some(()))?;
        let unopened = |error| unopened(&capability, &error);
        let (stdout, provider_stdout) = crate::Streams::socket_pair().map_err(unopened)?;
        let output = PipeReader::from_socket(stdout, None, crate::interp::telemetry::stage_read)
            .map_err(unopened)?;
        let stdin = match input {
            StageInput::Inherited if !self.provider_reads_script_stdin() => None,
            StageInput::Piped(_) | StageInput::Inherited => {
                Some(crate::Streams::socket_pair().map_err(unopened)?)
            }
        };
        let (feed, provider_stdin) = match stdin {
            Some((socket, provider_stdin)) => {
                let (reader, inherited) = match input {
                    StageInput::Piped(reader) => (reader, false),
                    StageInput::Inherited => (
                        self.stdin
                            .last_mut()
                            .map(std::mem::take)
                            .unwrap_or_default(),
                        true,
                    ),
                };
                (
                    Some((reader, socket, inherited)),
                    Some(OwnedFd::from(provider_stdin)),
                )
            }
            None => (None, None),
        };
        let streams = crate::Streams {
            stdin: provider_stdin,
            stdout: OwnedFd::from(provider_stdout),
        };
        let feed = feed.zip(feeder_permit.map(|((), permit)| permit));
        self.budget.charge_capability_call()?;
        let invoker = self.invoker;
        let tree = self.budget.tree().clone();
        let feeder_budget = self.budget.fork();
        let span = tracing::Span::current();
        let dispatcher = tracing::dispatcher::get_default(Clone::clone);
        let finished = AtomicBool::new(false);
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: this call, which joins the call and feeder threads before returning; bound: their ShellThreads permits"
        )]
        let joined = thread::scope(|scope| {
            let call = call_permit.spawn(scope, CALL_THREAD, || {
                tracing::dispatcher::with_default(&dispatcher, || {
                    span.in_scope(|| invoker.run(call, streams, &tree))
                })
            })?;
            let feeder = feed.map(|((mut reader, socket, inherited), permit)| {
                let (feeder_budget, finished) = (&feeder_budget, &finished);
                permit.spawn(scope, FEED_THREAD, move || {
                    pump_stdin(&mut reader, socket, feeder_budget, finished);
                    inherited.then_some(reader)
                })
            });
            let copied = self.copy_stdin(StageInput::Piped(output), sink);
            let result = call.join();
            finished.store(true, atomic::Ordering::Relaxed);
            let fed = feeder.map(|spawned| spawned.map(ScopedJoinHandle::join));
            let result = result.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            let fed = match fed {
                None => Fed::Unpiped,
                Some(Err(error)) => Fed::Unstarted(error),
                Some(Ok(Err(panic))) => std::panic::resume_unwind(panic),
                Some(Ok(Ok(unread))) => Fed::Joined(unread),
            };
            Ok::<_, std::io::Error>((result, copied, fed))
        });
        let (result, copied, fed) = match joined {
            Ok(joined) => joined,
            Err(error) => {
                self.budget.refund_capability_call();
                return Err(CommandFailure::failed(format!(
                    "{capability}: failed: its call thread could not start: {error}"
                )));
            }
        };
        let stopped = self.budget.check_deadline().err();
        if stopped.is_some_and(cuts_calls_off) {
            self.stopped_calls.push(stopped_call(&capability, &result));
        }
        let result = match result {
            crate::RunResult::Invoked {
                capability: reported,
                result,
                ..
            } => {
                capability = reported;
                result
            }
            crate::RunResult::Uncertain(result) => result,
            crate::RunResult::Returned(result) => {
                self.budget.refund_capability_call();
                result
            }
        };
        if let Some(limit) = stopped {
            fed.abandon();
            return Err(limit.into());
        }
        if let (Some(slot), Some(reader)) = (self.stdin.last_mut(), fed.settle(&capability)?) {
            *slot = reader;
        }
        let mut copied = copied?;
        let status = ExitCode::from(&result);
        match result {
            CapabilityCallResult::Succeeded => {}
            CapabilityCallResult::SucceededWithStderr(stderr)
            | CapabilityCallResult::Exited { stderr, .. } => {
                for line in stderr.lines() {
                    self.write_line(line);
                }
            }
            CapabilityCallResult::Denied { reason }
            | CapabilityCallResult::Unanswered { reason } => {
                return Err(CommandFailure::Status {
                    message: denied(&capability, &reason),
                    status,
                });
            }
            CapabilityCallResult::Failed { error, detail } => {
                return Err(CommandFailure::Status {
                    message: call_failed(&capability, &error, detail.as_ref()),
                    status,
                });
            }
            CapabilityCallResult::NotFound => {
                return Err(CommandFailure::Status {
                    message: call_not_found(&capability),
                    status,
                });
            }
        }
        copied.status = status;
        Ok(copied)
    }

    fn call_permits<F>(
        &self,
        feed: Option<F>,
    ) -> Result<(ThreadPermit, Option<(F, ThreadPermit)>), LimitExceeded> {
        let threads = self.budget.tree().shell_threads();
        Ok(match feed {
            Some(feed) => {
                let [call, feeder] = threads.reserve()?;
                (call, Some((feed, feeder)))
            }
            None => {
                let [call] = threads.reserve()?;
                (call, None)
            }
        })
    }

    fn run_control_word(
        &mut self,
        command: &str,
        arguments: &[String],
        input: StageInput,
    ) -> Result<Option<Executed>, FatalError> {
        let Some(control) = ControlWord::lookup(command) else {
            return Ok(None);
        };
        let command = control.name();
        let executed = match control {
            ControlWord::Break | ControlWord::Continue => {
                let level = match parse_level(command, arguments) {
                    Ok(level) => level,
                    Err(failure) => return self.failed(failure).map(Some),
                };
                self.last_status = ExitCode::SUCCESS;
                if self.loop_depth == 0 {
                    self.write_line(&format!(
                        "dekopon-shell: {command}: only meaningful in a for, while or until loop"
                    ));
                    return Ok(Some(Executed::Result(CommandResult::status(
                        ExitCode::SUCCESS,
                    ))));
                }
                let level = level.min(self.loop_depth);
                Executed::Flow(if command == "break" {
                    Flow::Break(level)
                } else {
                    Flow::Continue(level)
                })
            }
            ControlWord::Set => match self.apply_set_options(arguments) {
                Ok(()) => Executed::Result(CommandResult::status(ExitCode::SUCCESS)),
                Err(failure) => self.failed(failure)?,
            },
            ControlWord::Return => {
                if !self
                    .frames
                    .iter()
                    .any(|frame| frame.kind == FrameKind::Function)
                {
                    self.write_line("dekopon-shell: return: only valid inside a function");
                    return Ok(Some(Executed::Result(CommandResult::status(
                        ExitCode::SYNTAX,
                    ))));
                }
                let status = match parse_status(command, arguments, self.last_status) {
                    Ok(status) => status,
                    Err(failure) => return self.failed(failure).map(Some),
                };
                Executed::Flow(Flow::Return(status))
            }
            ControlWord::Exit => {
                let status = match parse_status(command, arguments, self.last_status) {
                    Ok(status) => status,
                    Err(failure) => return self.failed(failure).map(Some),
                };
                Executed::Flow(Flow::Exit(status))
            }
            ControlWord::Read => match self.run_read(arguments, input) {
                Ok(result) => Executed::Result(result),
                Err(failure) => self.failed(failure)?,
            },
            ControlWord::Local => {
                if !self
                    .frames
                    .iter()
                    .any(|frame| frame.kind == FrameKind::Function)
                {
                    self.write_line("dekopon-shell: local: only valid inside a function");
                    return Ok(Some(Executed::Result(CommandResult::status(
                        ExitCode::SYNTAX,
                    ))));
                }
                for argument in arguments {
                    match argument.split_once('=') {
                        Some((name, text)) => {
                            self.declare_local(name, Some(text.to_owned()))?;
                        }
                        None => self.declare_local(argument, None)?,
                    }
                }
                Executed::Result(CommandResult::status(ExitCode::SUCCESS))
            }
            ControlWord::Shift => {
                let Some(frame) = self
                    .frames
                    .iter_mut()
                    .rev()
                    .find(|frame| frame.kind == FrameKind::Function)
                else {
                    self.write_line("dekopon-shell: shift: only valid inside a function");
                    return Ok(Some(Executed::Result(CommandResult::status(
                        ExitCode::SYNTAX,
                    ))));
                };
                let count = match parse_shift_count(arguments) {
                    Ok(count) => count,
                    Err(failure) => return self.failed(failure).map(Some),
                };
                if count > frame.positional.len() {
                    Executed::Result(CommandResult::status(ExitCode::FAILURE))
                } else {
                    frame.positional.drain(..count);
                    frame._positional_charges.drain(..count);
                    Executed::Result(CommandResult::status(ExitCode::SUCCESS))
                }
            }
            ControlWord::Unset => match self.run_unset(arguments) {
                Ok(result) => Executed::Result(result),
                Err(failure) => self.failed(failure)?,
            },
            ControlWord::Colon => Executed::Result(CommandResult::status(ExitCode::SUCCESS)),
        };
        Ok(Some(executed))
    }

    fn call_function(
        &mut self,
        name: &str,
        arguments: &[String],
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let Some(body) = self.functions.get(name).cloned() else {
            self.write_line(&crate::command_not_found(name));
            return Ok(Executed::Result(CommandResult::status(ExitCode::NOT_FOUND)));
        };

        self.budget.charge_step()?;
        let origin = self.status_origin;
        let flow = self.nested(|this| {
            let positional = arguments
                .iter()
                .map(|argument| Value::String(argument.clone()))
                .collect::<Vec<_>>();
            let positional_charges = positional
                .iter()
                .map(|argument| this.budget.charge_value_bytes(value_bytes(argument)))
                .collect::<Result<Vec<_>, _>>()?;
            this.frames.push(Frame {
                kind: FrameKind::Function,
                locals: BTreeMap::new(),
                positional,
                local_charges: BTreeMap::new(),
                _positional_charges: positional_charges,
            });
            let piped = match input {
                StageInput::Piped(reader) => {
                    this.stdin.push(reader);
                    true
                }
                StageInput::Inherited => false,
            };
            let previous_discard = this.discard_capture_depth;
            let previous_diagnostics = this.diagnostics_depth;
            let enclosing_loops = std::mem::take(&mut this.loop_depth);
            if *stdout_sink == Sink::Diagnostics {
                this.diagnostics_depth = Some(this.captures.len());
            }
            match stdout_sink {
                Sink::Discard => this.discard_capture_depth = Some(this.captures.len()),
                Sink::Buffer { .. } | Sink::Diagnostics => this.discard_capture_depth = None,
                Sink::Value => {}
            }
            let flow = this.execute_program(&body);
            this.loop_depth = enclosing_loops;
            this.discard_capture_depth = previous_discard;
            this.diagnostics_depth = previous_diagnostics;
            if piped {
                this.stdin.pop();
            }
            this.frames.pop();
            Ok::<_, FatalError>(flow)
        });
        self.status_origin = origin;
        let flow = flow?;

        let mut result = CommandResult::status(self.last_status);
        retain_value(&self.budget, &result.value, &mut result.retained)?;
        Ok(match flow? {
            Flow::Return(status) => {
                result.status = status;
                Executed::Result(result)
            }
            Flow::Exit(status) => Executed::Flow(Flow::Exit(status)),
            Flow::Normal | Flow::Break(_) | Flow::Continue(_) => Executed::Result(result),
        })
    }

    fn run_xargs(
        &mut self,
        arguments: &[String],
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let _template_charges = std::mem::take(&mut self.expansion_charges);
        let template = match xargs::parse(arguments) {
            Ok(template) => template,
            Err(failure) => {
                return self.failed(failure);
            }
        };
        let mut piped = match input {
            StageInput::Piped(reader) => Some(reader),
            StageInput::Inherited => None,
        };
        let mut status = ExitCode::SUCCESS;
        let mut pieces = template.pieces();
        let mut open_charge = self.budget.charge_value_bytes(0)?;
        let mut calls_on_line = 0_usize;
        loop {
            let line = match piped.as_mut().or_else(|| self.stdin.last_mut()) {
                Some(reader) => reader.read_line(self.budget.tree())?,
                None => None,
            };
            let ended = line.is_none();
            let (bytes, _charges) = match line {
                Some(line) => {
                    self.budget.charge_step()?;
                    calls_on_line = 0;
                    line.into_parts()
                }
                None => (b"\n".to_vec(), Vec::new()),
            };
            let Ok(text) = String::from_utf8(bytes) else {
                status = self.absorb(CommandFailure::failed(
                    "xargs: standard input is not valid UTF-8 text",
                ))?;
                break;
            };
            let mut rest = text.chars();
            loop {
                let piece = match pieces.next(&mut rest) {
                    Ok(Some(piece)) => piece,
                    Ok(None) => break,
                    Err(failure) => {
                        let status = self.absorb(failure)?;
                        return Ok(Executed::Result(CommandResult::status(status)));
                    }
                };
                if calls_on_line > 0 {
                    self.budget.charge_step()?;
                }
                calls_on_line += 1;
                let Some(bytes) = template.expanded_bytes(&piece) else {
                    let status = self.absorb(CommandFailure::failed(
                        "xargs: expanded arguments exceed the retained budget",
                    ))?;
                    return Ok(Executed::Result(CommandResult::status(status)));
                };
                let _argv_charge = self.budget.charge_value_bytes(bytes)?;
                let mut invocation = template
                    .expand(piece)
                    .into_iter()
                    .map(crate::Arg::Text)
                    .collect::<Vec<_>>();
                match self.run_argv(
                    &mut invocation,
                    StageInput::Piped(PipeReader::default()),
                    false,
                    stdout_sink,
                )? {
                    Executed::Flow(flow) => return Ok(Executed::Flow(flow)),
                    Executed::Result(result) => {
                        if result.status != ExitCode::SUCCESS {
                            status = result.status;
                        }
                        self.emit_to(result, stdout_sink)?;
                        if self.reader_gone {
                            return Ok(Executed::Result(CommandResult::status(status)));
                        }
                    }
                }
            }
            if ended {
                break;
            }
            open_charge.shrink(open_charge.bytes());
            open_charge.grow(pieces.open_bytes())?;
        }
        Ok(Executed::Result(CommandResult::status(status)))
    }

    fn expanded_assignment(&mut self, word: &Word) -> Result<RetainedText, CommandFailure> {
        if let [WordPart::CommandSubstitution(program)] = word.parts.as_slice() {
            return self.run_substitution(program);
        }
        let start = self.expansion_charges.len();
        let text = match word.parts.as_slice() {
            [WordPart::Parameter(parameter)] => {
                let value = self.parameter_value_with(parameter, ExpansionOutput::Unsplit)?;
                self.assigned_text(value, start)?
            }
            _ => {
                let expanded =
                    self.expand_preserved_fields(&word.parts, ExpansionOutput::Unsplit)?;
                let (text, charge) = self.joined(expanded)?;
                self.expansion_charges.push(charge);
                text
            }
        };
        Ok(RetainedText {
            text,
            retained: self.expansion_charges.split_off(start),
        })
    }

    fn assigned_text(&mut self, value: Value, mark: usize) -> Result<String, LimitExceeded> {
        let charge = self.charge_uncovered(&value, mark)?;
        self.expansion_charges.push(charge);
        match value {
            Value::String(text) => Ok(text),
            value @ (Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::Array(_)
            | Value::Object(_)) => {
                let bytes = quoted_bytes(&value, self.budget.max_value_bytes())?;
                self.expansion_charges
                    .push(self.budget.charge_value_bytes(bytes)?);
                let mut text = String::with_capacity(usize::try_from(bytes).unwrap_or_default());
                push_quoted(&mut text, &value);
                Ok(text)
            }
        }
    }

    fn expansion_value(
        &mut self,
        word: &Word,
        output: ExpansionOutput,
    ) -> Result<Value, CommandFailure> {
        match word.parts.as_slice() {
            [WordPart::Parameter(parameter)] => self.parameter_value_with(parameter, output),
            [WordPart::CommandSubstitution(program)] => {
                let RetainedText { text, retained } = self.run_substitution(program)?;
                self.expansion_charges.extend(retained);
                Ok(Value::String(text))
            }
            _ => {
                let mark = self.expansion_charges.len();
                let fields = self.expand_word_with(word, output)?;
                Ok(Value::String(self.join_expanded(mark, fields)?))
            }
        }
    }

    fn charge_uncovered(
        &self,
        value: &Value,
        mark: usize,
    ) -> Result<dekopon_process::RetainedBytes, LimitExceeded> {
        let covered = self.expansion_charges[mark..]
            .iter()
            .map(dekopon_process::RetainedBytes::bytes)
            .sum::<u64>();
        self.budget
            .charge_value_bytes(value_bytes(value).saturating_sub(covered))
    }

    fn join_expanded(&mut self, mark: usize, fields: Vec<String>) -> Result<String, LimitExceeded> {
        if fields.len() <= 1 {
            return Ok(fields.into_iter().next().unwrap_or_default());
        }
        let bytes =
            fields.iter().map(|field| field.len() as u64).sum::<u64>() + (fields.len() - 1) as u64;
        let charge = self.budget.charge_value_bytes(bytes)?;
        let joined = fields.join(" ");
        self.expansion_charges.truncate(mark);
        self.expansion_charges.push(charge);
        Ok(joined)
    }

    fn expand_word(&mut self, word: &Word) -> Result<Vec<String>, CommandFailure> {
        self.expand_word_with(word, ExpansionOutput::Fields)
    }

    fn expand_word_with(
        &mut self,
        word: &Word,
        output: ExpansionOutput,
    ) -> Result<Vec<String>, CommandFailure> {
        if let [WordPart::Literal(text) | WordPart::SingleQuoted(text)] = word.parts.as_slice() {
            return Ok(vec![text.clone()]);
        }
        match output {
            ExpansionOutput::Fields | ExpansionOutput::Value => {
                let mut spans = Vec::new();
                for part in &word.parts {
                    let mark = self.expansion_charges.len();
                    self.collect_field_part(part, &mut spans, output, FieldContext::Fields)?;
                    self.expansion_charges.truncate(mark);
                }
                let resplit = word.parts.iter().any(|part| match part {
                    WordPart::Parameter(_)
                    | WordPart::CommandSubstitution(_)
                    | WordPart::Arithmetic(_) => true,
                    WordPart::DoubleQuoted(parts) => {
                        (word.parts.len() > 1 || parts.len() > 1)
                            && parts.iter().any(|part| match part {
                                WordPart::Parameter(parameter) => splits_inside_quotes(parameter),
                                WordPart::Asset(_)
                                | WordPart::Literal(_)
                                | WordPart::SingleQuoted(_)
                                | WordPart::DoubleQuoted(_)
                                | WordPart::CommandSubstitution(_)
                                | WordPart::Arithmetic(_) => false,
                            })
                    }
                    WordPart::Asset(_) | WordPart::Literal(_) | WordPart::SingleQuoted(_) => false,
                });
                if resplit {
                    for span in &mut spans {
                        if let SpanContent::Text(_, protection @ Protection::Quoted) =
                            &mut span.content
                        {
                            *protection = Protection::Checked;
                        }
                    }
                }
                self.split_spans(spans)
            }
            ExpansionOutput::Legacy => self.expand_preserved_word(word, PreservedExpansion::Legacy),
            ExpansionOutput::Unsplit => {
                self.expand_preserved_word(word, PreservedExpansion::Unsplit)
            }
        }
    }

    fn expand_preserved_word(
        &mut self,
        word: &Word,
        output: PreservedExpansion,
    ) -> Result<Vec<String>, CommandFailure> {
        let maximum = self.budget.max_value_bytes();
        let mut charge = self.budget.charge_value_bytes(0)?;
        let mut moved_charges = Vec::new();
        let mut fields = Vec::new();
        let mut separated = Boundary::Start;
        for part in &word.parts {
            match part {
                WordPart::Literal(text) | WordPart::SingleQuoted(text) => {
                    append_field_charged(&mut fields, &mut separated, &mut charge, text)?;
                }
                WordPart::Asset(number) => {
                    let text = number.to_string();
                    append_field_charged(&mut fields, &mut separated, &mut charge, &text)?;
                }
                WordPart::Arithmetic(expression) => {
                    let text = render_number(self.evaluate_arithmetic(expression)?);
                    append_field_charged(&mut fields, &mut separated, &mut charge, &text)?;
                }
                WordPart::DoubleQuoted(parts) => {
                    let (expanded, mut moved) = self.expand_quoted_fields(parts)?;
                    let mut expanded = expanded.into_iter();
                    if let Some(first) = expanded.next() {
                        append_field_charged(&mut fields, &mut separated, &mut charge, &first)?;
                        moved.shrink(moved.bytes().min(first.len() as u64));
                    }
                    fields.extend(expanded);
                    moved_charges.push(moved);
                }
                WordPart::Parameter(parameter) => {
                    let output = match output {
                        PreservedExpansion::Legacy => ExpansionOutput::Legacy,
                        PreservedExpansion::Unsplit => ExpansionOutput::Unsplit,
                    };
                    let mark = self.expansion_charges.len();
                    let value = self.parameter_value_with(parameter, output)?;
                    append_unsplit_value(
                        &mut fields,
                        &mut separated,
                        &mut charge,
                        &value,
                        maximum,
                    )?;
                    self.expansion_charges.truncate(mark);
                }
                WordPart::CommandSubstitution(program) => {
                    let captured = self.run_substitution(program)?;
                    if captured.text.is_empty() {
                        continue;
                    }
                    match output {
                        PreservedExpansion::Legacy => {
                            let mut lines = captured.text.split('\n');
                            if let Some(first) = lines.next() {
                                append_field_charged(
                                    &mut fields,
                                    &mut separated,
                                    &mut charge,
                                    first,
                                )?;
                            }
                            for line in lines {
                                charge.grow(line.len() as u64 + size_of::<String>() as u64)?;
                                fields.push(line.to_owned());
                            }
                        }
                        PreservedExpansion::Unsplit => append_field_charged(
                            &mut fields,
                            &mut separated,
                            &mut charge,
                            &captured.text,
                        )?,
                    }
                }
            }
        }
        self.expansion_charges.push(charge);
        self.expansion_charges.extend(moved_charges);
        Ok(fields)
    }

    fn record_text(
        &mut self,
        spans: &mut Vec<ExpansionSpan>,
        text: &str,
        protection: Protection,
    ) -> Result<(), CommandFailure> {
        self.budget.charge_step()?;
        let charge = self
            .budget
            .charge_value_bytes((text.len() + size_of::<ExpansionSpan>()) as u64)?;
        spans.push(ExpansionSpan {
            content: SpanContent::Text(text.to_owned(), protection),
            charge,
            retained: Vec::new(),
        });
        Ok(())
    }

    fn record_capture(
        &mut self,
        spans: &mut Vec<ExpansionSpan>,
        captured: RetainedText,
        protection: Protection,
    ) -> Result<(), CommandFailure> {
        let RetainedText { text, retained } = captured;
        let held = retained
            .iter()
            .map(dekopon_process::RetainedBytes::bytes)
            .sum::<u64>();
        let charge = self.budget.charge_value_bytes(
            size_of::<ExpansionSpan>() as u64 + (text.len() as u64).saturating_sub(held),
        )?;
        spans.push(ExpansionSpan {
            content: SpanContent::Text(text, protection),
            charge,
            retained,
        });
        Ok(())
    }

    fn expand_case_pattern(&mut self, word: &Word) -> Result<Vec<PatternChar>, CommandFailure> {
        let mut spans = Vec::new();
        for part in &word.parts {
            let mark = self.expansion_charges.len();
            self.collect_field_part(
                part,
                &mut spans,
                ExpansionOutput::Unsplit,
                FieldContext::CasePattern,
            )?;
            self.expansion_charges.truncate(mark);
        }
        let mut characters = Vec::new();
        for span in spans {
            let (text, protection) = match span.content {
                SpanContent::Text(text, protection) => (text, protection),
                SpanContent::Elements(items, _) => {
                    (quoted_text(&Value::Array(items)), Protection::Unquoted)
                }
                SpanContent::Boundary(_) => break,
                SpanContent::SplitSpace => continue,
            };
            self.expansion_charges.push(
                self.budget.charge_value_bytes(
                    text.len().saturating_mul(size_of::<PatternChar>()) as u64,
                )?,
            );
            characters.reserve_exact(text.chars().count());
            characters.extend(text.chars().map(|character| match protection {
                Protection::Unquoted | Protection::EmptyIfs => PatternChar::Unquoted(character),
                Protection::Quoted | Protection::Checked => PatternChar::Literal(character),
            }));
        }
        Ok(characters)
    }

    fn record_expanded_value(
        &mut self,
        spans: &mut Vec<ExpansionSpan>,
        value: &Value,
        context: FieldContext,
    ) -> Result<(), CommandFailure> {
        match context {
            FieldContext::Fields => self.record_value(spans, value),
            FieldContext::CasePattern => {
                self.record_text(spans, &quoted_text(value), Protection::Unquoted)
            }
            FieldContext::Quoted | FieldContext::QuotedCasePattern => {
                self.record_text(spans, &quoted_text(value), Protection::Quoted)
            }
        }
    }

    fn record_split_text(
        &mut self,
        spans: &mut Vec<ExpansionSpan>,
        text: &str,
    ) -> Result<(), CommandFailure> {
        let protection = if self.ifs_separator().is_empty() {
            Protection::EmptyIfs
        } else {
            Protection::Unquoted
        };
        self.record_text(spans, text, protection)
    }

    fn record_value(
        &mut self,
        spans: &mut Vec<ExpansionSpan>,
        value: &Value,
    ) -> Result<(), CommandFailure> {
        match value {
            Value::Array(items) => {
                let separator = self.ifs_separator();
                let charge = self.budget.charge_value_bytes(
                    value_bytes(value) + (size_of::<ExpansionSpan>() + separator.len()) as u64,
                )?;
                spans.push(ExpansionSpan {
                    content: SpanContent::Elements(items.clone(), separator),
                    charge,
                    retained: Vec::new(),
                });
            }
            Value::Null => {}
            Value::String(text) => self.record_split_text(spans, text)?,
            Value::Bool(_) | Value::Number(_) | Value::Object(_) => {
                self.record_split_text(spans, &display(value))?
            }
        }
        Ok(())
    }

    fn collect_literal(
        &mut self,
        spans: &mut Vec<ExpansionSpan>,
        text: &str,
    ) -> Result<(), CommandFailure> {
        let ifs = self.ifs()?;
        let mut start = 0;
        let mut protection = None;
        for (offset, character) in text.char_indices() {
            let next = if ifs.contains(character) {
                Protection::Quoted
            } else {
                Protection::Unquoted
            };
            if let Some(previous) = protection
                && previous != next
            {
                self.record_text(spans, &text[start..offset], previous)?;
                start = offset;
            }
            protection = Some(next);
        }
        if let Some(protection) = protection {
            self.record_text(spans, &text[start..], protection)?;
        }
        Ok(())
    }

    fn collect_field_part(
        &mut self,
        part: &WordPart,
        spans: &mut Vec<ExpansionSpan>,
        output: ExpansionOutput,
        context: FieldContext,
    ) -> Result<Value, CommandFailure> {
        match part {
            WordPart::Literal(text) => {
                match context {
                    FieldContext::Fields => self.collect_literal(spans, text)?,
                    FieldContext::CasePattern => {
                        self.record_text(spans, text, Protection::Unquoted)?
                    }
                    FieldContext::Quoted | FieldContext::QuotedCasePattern => {
                        self.record_text(spans, text, Protection::Quoted)?
                    }
                }
                self.expansion_text(text, output)
            }
            WordPart::SingleQuoted(text) => {
                self.record_text(spans, text, Protection::Quoted)?;
                self.expansion_text(text, output)
            }
            WordPart::Asset(number) => {
                let text = number.to_string();
                self.record_text(spans, &text, Protection::Quoted)?;
                self.expansion_text(&text, output)
            }
            WordPart::Arithmetic(expression) => {
                let text = render_number(self.evaluate_arithmetic(expression)?);
                let protection = match context {
                    FieldContext::Quoted | FieldContext::QuotedCasePattern => Protection::Quoted,
                    FieldContext::Fields | FieldContext::CasePattern => Protection::Unquoted,
                };
                self.record_text(spans, &text, protection)?;
                Ok(Value::String(text))
            }
            WordPart::DoubleQuoted(parts) => {
                let start = spans.len();
                self.collect_quoted_parts(parts, spans, context.quoted())?;
                match output {
                    ExpansionOutput::Value => {
                        let bytes = spans[start..]
                            .iter()
                            .map(|span| match &span.content {
                                SpanContent::Text(part, _) => part.len(),
                                SpanContent::Boundary(_) => 1,
                                SpanContent::Elements(_, _) | SpanContent::SplitSpace => 0,
                            })
                            .sum::<usize>();
                        let charge = self.budget.charge_value_bytes(bytes as u64)?;
                        let mut text = String::with_capacity(bytes);
                        for span in &spans[start..] {
                            match &span.content {
                                SpanContent::Text(part, _) => text.push_str(part),
                                SpanContent::Boundary(_) => text.push(' '),
                                SpanContent::Elements(_, _) | SpanContent::SplitSpace => {}
                            }
                        }
                        self.expansion_charges.push(charge);
                        Ok(Value::String(text))
                    }
                    ExpansionOutput::Fields
                    | ExpansionOutput::Legacy
                    | ExpansionOutput::Unsplit => Ok(Value::Null),
                }
            }
            WordPart::Parameter(parameter) => {
                let joined = match parameter {
                    Parameter::AllPositionalJoined => true,
                    Parameter::Named { .. }
                    | Parameter::Positional(_)
                    | Parameter::PositionalDefault { .. }
                    | Parameter::AllPositional
                    | Parameter::PositionalCount
                    | Parameter::LastStatus
                    | Parameter::LastJob => false,
                };
                if context == FieldContext::Fields && joined && self.ifs_separator().is_empty() {
                    let charge = self
                        .budget
                        .charge_value_bytes(size_of::<ExpansionSpan>() as u64)?;
                    spans.push(ExpansionSpan {
                        content: SpanContent::SplitSpace,
                        charge,
                        retained: Vec::new(),
                    });
                }
                self.expand_parameter_fields(parameter, spans, context)
            }
            WordPart::CommandSubstitution(program) => {
                let RetainedText { text, retained } = self.run_substitution(program)?;
                let value = Value::String(text);
                self.record_expanded_value(spans, &value, context)?;
                self.expansion_charges.extend(retained);
                Ok(value)
            }
        }
    }

    fn collect_quoted_parts(
        &mut self,
        parts: &[WordPart],
        spans: &mut Vec<ExpansionSpan>,
        context: FieldContext,
    ) -> Result<(), CommandFailure> {
        if parts.is_empty() {
            self.record_text(spans, "", Protection::Quoted)?;
        }
        for part in parts {
            match part {
                WordPart::Literal(text) | WordPart::SingleQuoted(text) => {
                    self.record_text(spans, text, Protection::Quoted)?
                }
                WordPart::Asset(number) => {
                    self.record_text(spans, &number.to_string(), Protection::Quoted)?
                }
                WordPart::DoubleQuoted(inner) => {
                    self.collect_quoted_parts(inner, spans, context)?
                }
                WordPart::Arithmetic(expression) => {
                    let text = render_number(self.evaluate_arithmetic(expression)?);
                    self.record_text(spans, &text, Protection::Quoted)?;
                }
                WordPart::Parameter(parameter) => {
                    let mark = self.expansion_charges.len();
                    self.expand_parameter_fields(parameter, spans, context)?;
                    self.expansion_charges.truncate(mark);
                }
                WordPart::CommandSubstitution(program) => {
                    let captured = self.run_substitution(program)?;
                    self.record_capture(spans, captured, Protection::Quoted)?;
                }
            }
        }
        Ok(())
    }

    fn record_quoted_elements(
        &mut self,
        spans: &mut Vec<ExpansionSpan>,
        value: &Value,
        protection: Protection,
        context: FieldContext,
    ) -> Result<(), CommandFailure> {
        let elements = match value {
            Value::Array(items) => items.as_slice(),
            Value::Null => &[],
            scalar @ (Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_)) => {
                std::slice::from_ref(scalar)
            }
        };
        for (index, element) in elements.iter().enumerate() {
            if index > 0 {
                let mut separator = self.ifs_separator();
                let literal_separator =
                    context == FieldContext::QuotedCasePattern && separator.is_empty();
                if separator.is_empty() {
                    separator.push(' ');
                }
                let charge = self
                    .budget
                    .charge_value_bytes((size_of::<ExpansionSpan>() + separator.len()) as u64)?;
                spans.push(ExpansionSpan {
                    content: if literal_separator {
                        SpanContent::Text(separator, protection)
                    } else {
                        SpanContent::Boundary(separator)
                    },
                    charge,
                    retained: Vec::new(),
                });
            }
            self.record_text(spans, &display(element), protection)?;
        }
        Ok(())
    }

    fn split_spans(&mut self, spans: Vec<ExpansionSpan>) -> Result<Vec<String>, CommandFailure> {
        let force_space = spans.iter().any(|span| match span.content {
            SpanContent::SplitSpace => true,
            SpanContent::Text(_, _) | SpanContent::Elements(_, _) | SpanContent::Boundary(_) => {
                false
            }
        });
        let ifs = if force_space {
            Ifs::new(" ", &self.budget)?
        } else {
            self.ifs()?
        };
        let split_elements = force_space || !self.ifs_separator().is_empty();
        let mut fields = Vec::new();
        let mut separated = Boundary::Start;
        for mut span in spans {
            match span.content {
                SpanContent::Text(text, Protection::Unquoted) => {
                    self.split_text_with(&mut fields, &mut separated, &text, &ifs)?
                }
                SpanContent::Text(text, Protection::EmptyIfs) => {
                    self.split_protected_spaces(&mut fields, &mut separated, &text, &ifs)?;
                }
                SpanContent::Text(text, protection) => {
                    match protection {
                        Protection::Checked => ifs.check_quoted(&text)?,
                        Protection::Quoted | Protection::Unquoted | Protection::EmptyIfs => {}
                    }
                    match separated.accept(Kind::Text) {
                        Action::Append => append(&mut fields, &text),
                        Action::Start => fields.push(text),
                        Action::Empty | Action::Separate => {}
                    }
                    span.charge.shrink(size_of::<ExpansionSpan>() as u64);
                    self.expansion_charges.push(span.charge);
                    self.expansion_charges.extend(span.retained);
                }
                SpanContent::Boundary(separator) => {
                    if split_elements {
                        self.split_text_with(&mut fields, &mut separated, &separator, &ifs)?;
                    } else {
                        separated = Boundary::Start;
                    }
                }
                SpanContent::SplitSpace => {}
                SpanContent::Elements(values, separator) => {
                    if separated == Boundary::Start {
                        separated = Boundary::ArrayStart;
                    }
                    for (index, value) in values.iter().enumerate() {
                        if index > 0 {
                            if split_elements {
                                self.split_text_with(
                                    &mut fields,
                                    &mut separated,
                                    if separator.is_empty() {
                                        " "
                                    } else {
                                        &separator
                                    },
                                    &ifs,
                                )?;
                            } else {
                                separated = Boundary::Start;
                            }
                        }
                        if separator.is_empty() {
                            self.split_protected_spaces(
                                &mut fields,
                                &mut separated,
                                &display(value),
                                &ifs,
                            )?;
                        } else {
                            self.split_text_with(
                                &mut fields,
                                &mut separated,
                                &display(value),
                                &ifs,
                            )?;
                        }
                    }
                }
            }
        }
        Ok(fields)
    }

    fn split_protected_spaces(
        &mut self,
        fields: &mut Vec<String>,
        separated: &mut Boundary,
        text: &str,
        ifs: &Ifs,
    ) -> Result<(), CommandFailure> {
        let mut start = 0;
        while start < text.len() {
            let space = text.as_bytes()[start] == b' ';
            let end = text.as_bytes()[start..]
                .iter()
                .position(|byte| (*byte == b' ') != space)
                .map_or(text.len(), |offset| start + offset);
            let part = &text[start..end];
            if space {
                self.budget.charge_step()?;
                self.expansion_charges.push(
                    self.budget
                        .charge_value_bytes((part.len() + size_of::<String>()) as u64)?,
                );
                append_field(fields, separated, part);
            } else {
                self.split_text_with(fields, separated, part, ifs)?;
            }
            start = end;
        }
        Ok(())
    }

    fn expansion_text(
        &mut self,
        text: &str,
        output: ExpansionOutput,
    ) -> Result<Value, CommandFailure> {
        match output {
            ExpansionOutput::Legacy | ExpansionOutput::Unsplit | ExpansionOutput::Fields => {
                Ok(Value::Null)
            }
            ExpansionOutput::Value => {
                self.expansion_charges
                    .push(self.budget.charge_value_bytes(text.len() as u64)?);
                Ok(Value::String(text.to_owned()))
            }
        }
    }

    fn expand_parameter_fields(
        &mut self,
        parameter: &Parameter,
        spans: &mut Vec<ExpansionSpan>,
        context: FieldContext,
    ) -> Result<Value, CommandFailure> {
        match parameter {
            Parameter::Named {
                name,
                index,
                modifier,
                length: false,
            } => self.nested(|this| {
                this.named_parameter_value(
                    name,
                    index.as_ref(),
                    modifier,
                    Some(FieldExpansion {
                        spans,
                        context,
                        quoted_elements: context == context.quoted()
                            && splits_inside_quotes(parameter),
                    }),
                    ExpansionOutput::Unsplit,
                )
            }),
            Parameter::PositionalDefault {
                position,
                colon,
                word,
            } => self.nested(|this| {
                let split = FieldExpansion {
                    spans,
                    context,
                    quoted_elements: false,
                };
                this.argument_or(
                    *position,
                    *colon,
                    word,
                    Some(split),
                    ExpansionOutput::Unsplit,
                )
            }),
            Parameter::AllPositional | Parameter::AllPositionalJoined => {
                if context != FieldContext::Fields {
                    let value = self.parameter_value_with(parameter, ExpansionOutput::Unsplit)?;
                    if context == context.quoted() && splits_inside_quotes(parameter) {
                        self.record_quoted_elements(spans, &value, Protection::Quoted, context)?;
                    } else {
                        self.record_expanded_value(spans, &value, context)?;
                    }
                    return Ok(value);
                }
                let values = self.positional().to_vec();
                self.record_value(spans, &Value::Array(values.clone()))?;
                Ok(Value::Array(values))
            }
            Parameter::Named { length: true, .. }
            | Parameter::Positional(_)
            | Parameter::PositionalCount
            | Parameter::LastStatus
            | Parameter::LastJob => {
                let value = self.parameter_value(parameter)?;
                self.record_expanded_value(spans, &value, context)?;
                Ok(value)
            }
        }
    }

    fn expand_selected_word(
        &mut self,
        word: &Word,
        split: Option<FieldExpansion<'_>>,
        output: ExpansionOutput,
    ) -> Result<Value, CommandFailure> {
        match split {
            Some(split) => self.expand_replacement(word, split.spans, split.context),
            None => self.expansion_value(word, output),
        }
    }

    fn finish_parameter(
        &mut self,
        value: Value,
        split: Option<FieldExpansion<'_>>,
    ) -> Result<Value, CommandFailure> {
        if let Some(split) = split {
            if split.quoted_elements {
                self.record_quoted_elements(
                    split.spans,
                    &value,
                    Protection::Checked,
                    split.context,
                )?;
            } else {
                self.record_expanded_value(split.spans, &value, split.context)?;
            }
        }
        Ok(value)
    }

    fn expand_replacement(
        &mut self,
        word: &Word,
        spans: &mut Vec<ExpansionSpan>,
        context: FieldContext,
    ) -> Result<Value, CommandFailure> {
        if context == context.quoted() {
            let start = spans.len();
            self.collect_quoted_parts(&word.parts, spans, context)?;
            if spans.len() == start {
                self.record_text(spans, "", Protection::Quoted)?;
            }
            return Ok(Value::Null);
        }
        let mut text = String::new();
        for part in &word.parts {
            let start = spans.len();
            let mark = self.expansion_charges.len();
            let value = match part {
                WordPart::Literal(literal) => {
                    self.record_split_text(spans, literal)?;
                    self.expansion_text(literal, ExpansionOutput::Value)?
                }
                WordPart::Asset(_)
                | WordPart::SingleQuoted(_)
                | WordPart::DoubleQuoted(_)
                | WordPart::Parameter(_)
                | WordPart::CommandSubstitution(_)
                | WordPart::Arithmetic(_) => {
                    self.collect_field_part(part, spans, ExpansionOutput::Value, context)?
                }
            };
            if matches!(part, WordPart::SingleQuoted(_) | WordPart::DoubleQuoted(_)) {
                for span in &mut spans[start..] {
                    if let SpanContent::Text(_, protection) = &mut span.content {
                        *protection = Protection::Checked;
                    }
                }
            }
            if word.parts.len() == 1 {
                return Ok(value);
            }
            let copied = match &value {
                Value::String(part) => {
                    let charge = self.budget.charge_value_bytes(part.len() as u64)?;
                    text.push_str(part);
                    charge
                }
                Value::Null
                | Value::Bool(_)
                | Value::Number(_)
                | Value::Array(_)
                | Value::Object(_) => {
                    let mut charge = self
                        .budget
                        .charge_value_bytes(value_bytes(&value).saturating_mul(12))?;
                    let rendered = quoted_text(&value);
                    let bytes = rendered.len() as u64;
                    charge.shrink(charge.bytes().saturating_sub(bytes.saturating_mul(2)));
                    text.push_str(&rendered);
                    charge.shrink(bytes);
                    charge
                }
            };
            drop(value);
            self.expansion_charges.truncate(mark);
            self.expansion_charges.push(copied);
        }
        Ok(Value::String(text))
    }

    fn ifs(&self) -> Result<Ifs, LimitExceeded> {
        match self.lookup("IFS") {
            Some(text) => Ifs::new(text, &self.budget),
            None => Ifs::new(DEFAULT_IFS, &self.budget),
        }
    }

    fn ifs_separator(&self) -> String {
        self.lookup("IFS").map_or_else(
            || " ".to_owned(),
            |text| {
                text.chars()
                    .next()
                    .map_or_else(String::new, |first| first.to_string())
            },
        )
    }

    fn ifs_join(&mut self, values: &[Value]) -> Result<String, LimitExceeded> {
        let (text, charge) = self.ifs_joined(values)?;
        self.expansion_charges.push(charge);
        Ok(text)
    }

    fn ifs_joined(
        &self,
        values: &[Value],
    ) -> Result<(String, dekopon_process::RetainedBytes), LimitExceeded> {
        let separator = self.ifs_separator();
        let bytes = values
            .iter()
            .map(value_bytes)
            .sum::<u64>()
            .saturating_mul(12)
            + (values.len().saturating_sub(1) * separator.len()) as u64;
        let mut charge = self.budget.charge_value_bytes(bytes)?;
        let text = values
            .iter()
            .map(display)
            .collect::<Vec<_>>()
            .join(&separator);
        charge.shrink(charge.bytes().saturating_sub(text.len() as u64));
        Ok((text, charge))
    }

    fn split_text_with(
        &mut self,
        fields: &mut Vec<String>,
        separated: &mut Boundary,
        text: &str,
        ifs: &Ifs,
    ) -> Result<(), CommandFailure> {
        self.budget.charge_step()?;
        for (kind, range) in ifs.scan(text, &[]) {
            if matches!(kind, Kind::Delimiter | Kind::LeadingByte)
                && *separated == Boundary::Whitespace
            {
                separated.accept(Kind::Delimiter);
                for byte in &text.as_bytes()[range.start + 1..range.end] {
                    match ifs.byte_kind(*byte) {
                        Kind::Delimiter => {
                            self.budget.charge_step()?;
                            self.expansion_charges
                                .push(self.budget.charge_value_bytes(size_of::<String>() as u64)?);
                            fields.push(String::new());
                        }
                        Kind::Text | Kind::LeadingByte | Kind::Whitespace => {
                            return Err(invalid_ifs_utf8());
                        }
                    }
                }
                continue;
            }
            match separated.accept(kind) {
                action @ (Action::Append | Action::Start | Action::Empty) => {
                    self.budget.charge_step()?;
                    let field = if kind == Kind::Delimiter {
                        ""
                    } else {
                        &text[range]
                    };
                    self.expansion_charges.push(
                        self.budget
                            .charge_value_bytes((field.len() + size_of::<String>()) as u64)?,
                    );
                    match action {
                        Action::Append => append(fields, field),
                        Action::Start | Action::Empty => fields.push(field.to_owned()),
                        Action::Separate => {}
                    }
                }
                Action::Separate => {}
            }
        }
        Ok(())
    }

    fn expand_quoted(
        &mut self,
        parts: &[WordPart],
    ) -> Result<(String, dekopon_process::RetainedBytes), CommandFailure> {
        let expanded = self.expand_quoted_fields(parts)?;
        Ok(self.joined(expanded)?)
    }

    fn expand_quoted_fields(
        &mut self,
        parts: &[WordPart],
    ) -> Result<(Vec<String>, dekopon_process::RetainedBytes), CommandFailure> {
        self.expand_preserved_fields(parts, ExpansionOutput::Unsplit)
    }

    fn joined(
        &self,
        (fields, charge): (Vec<String>, dekopon_process::RetainedBytes),
    ) -> Result<(String, dekopon_process::RetainedBytes), LimitExceeded> {
        if fields.len() <= 1 {
            return Ok((fields.into_iter().next().unwrap_or_default(), charge));
        }
        let bytes =
            fields.iter().map(|field| field.len() as u64).sum::<u64>() + (fields.len() - 1) as u64;
        let joined = self.budget.charge_value_bytes(bytes)?;
        Ok((fields.join(" "), joined))
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn expand_preserved_fields(
        &mut self,
        parts: &[WordPart],
        output: ExpansionOutput,
    ) -> Result<(Vec<String>, dekopon_process::RetainedBytes), CommandFailure> {
        let maximum = self.budget.max_value_bytes();
        let mut charge = self.budget.charge_value_bytes(0)?;
        let mut fields = vec![String::new()];
        for part in parts {
            match part {
                WordPart::Asset(number) => {
                    append_charged(&mut fields, &mut charge, &number.to_string())?;
                }
                WordPart::Literal(literal) | WordPart::SingleQuoted(literal) => {
                    append_charged(&mut fields, &mut charge, literal)?;
                }
                WordPart::DoubleQuoted(inner) => {
                    let (inner, _inner_charge) = self.expand_quoted(inner)?;
                    append_charged(&mut fields, &mut charge, &inner)?;
                }
                WordPart::Arithmetic(expression) => {
                    let number = self.evaluate_arithmetic(expression)?;
                    append_charged(&mut fields, &mut charge, &render_number(number))?;
                }
                WordPart::Parameter(parameter) if splits_inside_quotes(parameter) => {
                    let mark = self.expansion_charges.len();
                    let value = self.parameter_value_with(parameter, output)?;
                    let elements = match value {
                        Value::Array(items) => items,
                        Value::Null => Vec::new(),
                        scalar => vec![scalar],
                    };
                    let mut elements = elements.iter();
                    let Some(first) = elements.next() else {
                        self.expansion_charges.truncate(mark);
                        if parts.len() == 1 {
                            return Ok((Vec::new(), charge));
                        }
                        continue;
                    };
                    let bytes = rendered_bytes(first, maximum)?;
                    append_rendered(&mut fields, &mut charge, bytes, first, push_display)?;
                    for element in elements {
                        fields.push(String::new());
                        let bytes = rendered_bytes(element, maximum)?
                            .saturating_add(size_of::<String>() as u64);
                        append_rendered(&mut fields, &mut charge, bytes, element, push_display)?;
                    }
                    self.expansion_charges.truncate(mark);
                }
                WordPart::Parameter(parameter) => {
                    let mark = self.expansion_charges.len();
                    let value = self.parameter_value_with(parameter, output)?;
                    let bytes = quoted_bytes(&value, maximum)?;
                    append_rendered(&mut fields, &mut charge, bytes, &value, push_quoted)?;
                    self.expansion_charges.truncate(mark);
                }
                WordPart::CommandSubstitution(program) => {
                    let captured = self.run_substitution(program)?;
                    append_charged(&mut fields, &mut charge, &captured.text)?;
                }
            }
        }
        Ok((fields, charge))
    }

    fn parameter_value(&mut self, parameter: &Parameter) -> Result<Value, CommandFailure> {
        self.parameter_value_with(parameter, ExpansionOutput::Legacy)
    }

    fn parameter_value_with(
        &mut self,
        parameter: &Parameter,
        output: ExpansionOutput,
    ) -> Result<Value, CommandFailure> {
        Ok(match parameter {
            Parameter::Named {
                name,
                index,
                modifier,
                length,
            } => {
                if *length {
                    self.nested(|this| this.named_length(name, index.as_ref()))?
                } else {
                    self.nested(|this| {
                        this.named_parameter_value(name, index.as_ref(), modifier, None, output)
                    })?
                }
            }
            Parameter::Positional(position) => match self.argument(*position) {
                Some(value) => value,
                None if self.options.nounset => return Err(unbound(&position.to_string())),
                None => Value::Null,
            },
            Parameter::PositionalDefault {
                position,
                colon,
                word,
            } => self.nested(|this| this.argument_or(*position, *colon, word, None, output))?,
            Parameter::AllPositional => Value::Array(self.positional().to_vec()),
            Parameter::AllPositionalJoined => {
                let values = self.positional().to_vec();
                Value::String(self.ifs_join(&values)?)
            }
            Parameter::PositionalCount => Value::from(self.positional().len()),
            Parameter::LastStatus => Value::from(self.last_status.get()),
            Parameter::LastJob => self
                .jobs
                .last
                .map_or_else(|| Value::String(String::new()), |id| Value::from(id.get())),
        })
    }

    fn argument(&self, position: usize) -> Option<Value> {
        match position.checked_sub(1) {
            None => Some(Value::String("dekopon-shell".to_owned())),
            Some(index) => self.positional().get(index).cloned(),
        }
    }

    fn argument_or(
        &mut self,
        position: usize,
        colon: bool,
        word: &Word,
        split: Option<FieldExpansion<'_>>,
        output: ExpansionOutput,
    ) -> Result<Value, CommandFailure> {
        match self.argument(position) {
            Some(value) if !(colon && value.as_str() == Some("")) => {
                self.finish_parameter(value, split)
            }
            Some(_) | None => self.expand_selected_word(word, split, output),
        }
    }

    fn named_parameter_value(
        &mut self,
        name: &str,
        index: Option<&Index>,
        modifier: &Modifier,
        mut split: Option<FieldExpansion<'_>>,
        output: ExpansionOutput,
    ) -> Result<Value, CommandFailure> {
        let mark = self.expansion_charges.len();
        let selection = if split
            .as_ref()
            .is_some_and(|split| split.context == FieldContext::Fields)
        {
            ExpansionOutput::Fields
        } else {
            output
        };
        let edits_items = match modifier {
            Modifier::StripPrefix(_) | Modifier::StripSuffix(_) | Modifier::Replace { .. } => true,
            Modifier::None
            | Modifier::Default { .. }
            | Modifier::Assign { .. }
            | Modifier::Require { .. }
            | Modifier::Alternate { .. } => false,
        };
        let (value, bound) = self.select_parameter(
            name,
            index,
            if edits_items {
                ExpansionOutput::Fields
            } else {
                selection
            },
        )?;
        if self.options.nounset && !bound && *modifier == Modifier::None {
            return Err(unbound(name));
        }
        let absent = |this: &mut Self, colon: bool| -> Result<bool, LimitExceeded> {
            Ok(if colon {
                match &value {
                    Value::Null => true,
                    Value::Array(elements) => {
                        elements.len() <= 1 && this.ifs_join(elements)?.is_empty()
                    }
                    Value::String(text) => text.is_empty(),
                    Value::Bool(_) | Value::Number(_) | Value::Object(_) => false,
                }
            } else {
                !bound
            })
        };
        let value = match modifier {
            Modifier::None => value,
            Modifier::Default { colon, word } => {
                if absent(self, *colon)? {
                    drop(value);
                    self.expansion_charges.truncate(mark);
                    self.expand_selected_word(word, split.take(), output)?
                } else {
                    value
                }
            }
            Modifier::Assign { colon, word } => {
                if !absent(self, *colon)? {
                    return self.finish_parameter(value, split);
                }
                if index.is_some() {
                    return Err(CommandFailure::usage(format!(
                        "${{{name}[...]:=word}} cannot assign through an index; assign to {name} itself"
                    )));
                }
                let start = self.expansion_charges.len();
                let substitute = self.expand_selected_word(word, None, output)?;
                let text = self.assigned_text(substitute, start)?;
                self.assign(name, text.clone().into())?;
                Value::String(text)
            }
            Modifier::Require { colon, word } => {
                if !absent(self, *colon)? {
                    return self.finish_parameter(value, split);
                }
                let message = match word {
                    Some(word) => self.expand_quoted(&word.parts)?.0,
                    None => "parameter is not set".to_owned(),
                };
                return Err(CommandFailure::Fatal(FatalError::Assertion(format!(
                    "{name}: {message}"
                ))));
            }
            Modifier::Alternate { colon, word } => {
                if absent(self, *colon)? {
                    Value::Null
                } else {
                    drop(value);
                    self.expansion_charges.truncate(mark);
                    self.expand_selected_word(word, split.take(), output)?
                }
            }
            Modifier::StripPrefix(pattern) => {
                let source = self.charge_uncovered(&value, mark)?;
                let (pattern, _pattern_charge) = self.literal_pattern(pattern, output)?;
                drop(source);
                edit_items(value, |mut text| {
                    if text.starts_with(&pattern) {
                        text.drain(..pattern.len());
                        text.shrink_to_fit();
                    }
                    Ok(text)
                })?
            }
            Modifier::StripSuffix(pattern) => {
                let source = self.charge_uncovered(&value, mark)?;
                let (pattern, _pattern_charge) = self.literal_pattern(pattern, output)?;
                drop(source);
                edit_items(value, |mut text| {
                    if text.ends_with(&pattern) {
                        text.truncate(text.len() - pattern.len());
                        text.shrink_to_fit();
                    }
                    Ok(text)
                })?
            }
            Modifier::Replace {
                all,
                pattern,
                replacement,
            } => {
                let source = self.charge_uncovered(&value, mark)?;
                let (pattern, _pattern_charge) = self.literal_pattern(pattern, output)?;
                let replacement = self.expand_preserved_fields(&replacement.parts, output)?;
                let (replacement, _replacement_charge) = self.joined(replacement)?;
                drop(source);
                if pattern.is_empty() {
                    return Err(CommandFailure::usage(format!(
                        "${{{name}/...}} needs text to replace; an empty pattern matches everywhere"
                    )));
                }
                self.replace_in_items(value, *all, &pattern, &replacement)?
            }
        };
        let value = if edits_items
            && index == Some(&Index::AllJoined)
            && selection.joins()
            && let Value::Array(items) = &value
        {
            Value::String(self.ifs_join(items)?)
        } else {
            value
        };
        self.finish_parameter(value, split)
    }

    fn replace_in_items(
        &mut self,
        value: Value,
        all: bool,
        pattern: &str,
        replacement: &str,
    ) -> Result<Value, LimitExceeded> {
        edit_items(value, |text| {
            let matches = if all {
                text.match_indices(pattern).count()
            } else {
                usize::from(text.contains(pattern))
            };
            let bytes = replaced_bytes(
                self.budget.max_value_bytes(),
                &text,
                matches,
                pattern,
                replacement,
            )?;
            self.expansion_charges
                .push(self.budget.charge_value_bytes(bytes)?);
            Ok(if all {
                text.replace(pattern, replacement)
            } else {
                text.replacen(pattern, replacement, 1)
            })
        })
    }

    fn select_parameter(
        &mut self,
        name: &str,
        index: Option<&Index>,
        output: ExpansionOutput,
    ) -> Result<(Value, bool), CommandFailure> {
        if let (Some(Binding::Indexed(array)), Some(all @ (Index::All | Index::AllJoined))) =
            (self.binding(name), index)
        {
            let values: Vec<_> = array
                .items
                .iter()
                .flatten()
                .cloned()
                .map(Value::String)
                .collect();
            if let Index::AllJoined = all
                && output.joins()
            {
                return Ok((Value::String(self.ifs_join(&values)?), true));
            }
            return Ok((Value::Array(values), true));
        }
        let selected = self.selected(name, index)?;
        Ok((
            selected.map_or(Value::Null, |text| Value::String(text.to_owned())),
            selected.is_some(),
        ))
    }

    fn named_length(&mut self, name: &str, index: Option<&Index>) -> Result<Value, CommandFailure> {
        let elements = match index {
            Some(Index::All | Index::AllJoined) => self.binding(name).map(Binding::count),
            Some(Index::At(_)) | None => None,
        };
        if let Some(count) = elements {
            return Ok(Value::from(count));
        }
        let length = self.selected(name, index)?.map(|text| text.chars().count());
        if self.options.nounset && length.is_none() {
            return Err(unbound(name));
        }
        Ok(Value::from(length.unwrap_or(0)))
    }

    fn selected(
        &mut self,
        name: &str,
        index: Option<&Index>,
    ) -> Result<Option<&str>, CommandFailure> {
        let position = match index {
            Some(Index::At(word)) => {
                let length = match self.binding(name) {
                    Some(Binding::Indexed(array)) => array.items.len(),
                    Some(Binding::Scalar(_)) | None => 0,
                };
                let position = self.subscript(name, word, Some(TextAccess::Read))?;
                array::resolve(name, position, length)?
            }
            Some(Index::All | Index::AllJoined) | None => 0,
        };
        Ok(self
            .binding(name)
            .and_then(|binding| binding.element(position)))
    }

    fn literal_pattern(
        &mut self,
        pattern: &Pattern,
        output: ExpansionOutput,
    ) -> Result<(String, dekopon_process::RetainedBytes), CommandFailure> {
        match pattern {
            Pattern::Literal(word) => {
                let expanded = self.expand_preserved_fields(&word.parts, output)?;
                Ok(self.joined(expanded)?)
            }
            Pattern::Expanded(word) => {
                let expanded = self.expand_preserved_fields(&word.parts, output)?;
                let (text, charge) = self.joined(expanded)?;
                if let Some(character) = pattern_metacharacter(&text) {
                    return Err(CommandFailure::usage(expanded_pattern(character)));
                }
                Ok((text, charge))
            }
        }
    }

    fn evaluate_conditional(
        &mut self,
        expression: &Conditional,
    ) -> Result<ExitCode, CommandFailure> {
        self.budget.charge_step()?;
        match expression {
            Conditional::Test(test) => self.evaluate_conditional_test(test),
            Conditional::Not(inner) => Ok(invert(self.evaluate_conditional(inner)?)),
            Conditional::And(terms) => self.evaluate_conditional_chain(terms, AndOr::And),
            Conditional::Or(terms) => self.evaluate_conditional_chain(terms, AndOr::Or),
        }
    }

    fn evaluate_conditional_chain(
        &mut self,
        terms: &[Conditional],
        operator: AndOr,
    ) -> Result<ExitCode, CommandFailure> {
        // Each operator must consume a step before the first operand, including skipped operators.
        for _ in 2..terms.len() {
            self.budget.charge_step()?;
        }
        let mut status = ExitCode::SUCCESS;
        for term in terms {
            status = self.evaluate_conditional(term)?;
            let stop = match operator {
                AndOr::And => status != ExitCode::SUCCESS,
                AndOr::Or => status == ExitCode::SUCCESS,
            };
            if stop {
                break;
            }
        }
        Ok(status)
    }

    fn evaluate_conditional_test(
        &mut self,
        test: &ConditionalTest,
    ) -> Result<ExitCode, CommandFailure> {
        let mut operands = Vec::with_capacity(test.words.len());
        let mut operand_charges = Vec::with_capacity(test.words.len());
        for word in &test.words {
            let expanded = self.expand_preserved_fields(&word.parts, ExpansionOutput::Unsplit)?;
            let (operand, charge) = self.joined(expanded)?;
            operands.push(operand);
            operand_charges.push(charge);
        }
        if test.check_right_pattern
            && let [_, _, right] = operands.as_slice()
            && let Some(character) = pattern_metacharacter(right)
        {
            return Err(CommandFailure::usage(expanded_pattern(character)));
        }
        Ok(builtins::misc::evaluate_test("[[", &operands, self.invoker)?.status)
    }

    fn run_substitution(&mut self, program: &Program) -> Result<RetainedText, CommandFailure> {
        let origin = self.status_origin;
        let nested = self.nested(|this| {
            let frames = this.copy_frames()?;
            let saved_frames = std::mem::replace(&mut this.frames, frames);
            let globals = Arc::clone(&this.globals);
            let global_charges = std::mem::take(&mut this.global_charges);
            let shared_charges = std::mem::take(&mut this.shared_charges);
            let functions = this.functions.clone();
            let function_names = this.function_names.clone();
            let options = this.options;
            this.options.errexit = false;
            this.captures.push(Substitution::default());
            let flow = this.execute_program(program);
            if let Ok(Flow::Exit(status) | Flow::Return(status)) = flow {
                this.last_status = status;
            }
            let captured = this.captures.pop().unwrap_or_default().values;
            let status = this.last_status;
            this.frames = saved_frames;
            this.globals = globals;
            this.global_charges = global_charges;
            this.shared_charges = shared_charges;
            this.functions = functions;
            this.function_names = function_names;
            this.options = options;
            this.last_status = status;
            this.last_substitution_status = status;
            Ok::<_, CommandFailure>((flow, captured))
        });
        self.status_origin = origin;
        let (flow, mut captured) = nested?;
        flow.map_err(CommandFailure::Fatal)?;

        let mut retained = capture_charges(&mut captured);
        let mut text = reduce_charged(&self.budget, captured, &mut retained)?;
        text.truncate(text.trim_end_matches('\n').len());
        text.shrink_to_fit();
        retain_bytes(&self.budget, text_bytes(&text), &mut retained)?;
        Ok(RetainedText { text, retained })
    }

    fn arithmetic_name(
        &self,
        name: &str,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<&str, CommandFailure> {
        match self.binding(name) {
            Some(binding) => Ok(binding.element(0).unwrap_or_default()),
            None if self.options.nounset => Err(unbound(name)),
            None => text_index.map_or(Ok(""), |index| Err(index.refusal(name))),
        }
    }

    fn evaluate_arithmetic(&mut self, expression: &ArithExpr) -> Result<Number, CommandFailure> {
        self.evaluate_arithmetic_with(expression, None)
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn evaluate_arithmetic_with(
        &mut self,
        expression: &ArithExpr,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<Number, CommandFailure> {
        self.budget.charge_step()?;
        Ok(match expression.node() {
            crate::ast::ArithNode::Integer(value) => Number::Integer(*value),
            crate::ast::ArithNode::Float(value) => Number::Float(*value),
            crate::ast::ArithNode::Variable(name) => {
                let mut operand = match name.parse::<usize>() {
                    Ok(position) => {
                        let value = self.parameter_value(&Parameter::Positional(position))?;
                        to_number(name, &into_text(value))?
                    }
                    Err(_) => to_number(name, self.arithmetic_name(name, text_index)?)?,
                };
                let mut hops = 0;
                loop {
                    match operand {
                        Operand::Number(number) => break number,
                        Operand::Name(next) => {
                            hops += 1;
                            if hops > ARITHMETIC_NAME_HOPS {
                                return Err(CommandFailure::failed(format!(
                                    "dekopon-shell: arithmetic: {name}: expression recursion level exceeded"
                                )));
                            }
                            operand = to_number(&next, self.arithmetic_name(&next, text_index)?)?;
                        }
                    }
                }
            }
            crate::ast::ArithNode::Unary(operator, operand) => {
                let operand = self.evaluate_arithmetic_with(operand, text_index)?;
                match operator {
                    ArithUnaryOp::Negate => match operand {
                        Number::Integer(value) => Number::Integer(value.wrapping_neg()),
                        Number::Float(value) => Number::Float(-value),
                    },
                    ArithUnaryOp::Not => Number::Integer(i64::from(!operand.is_truthy())),
                }
            }
            crate::ast::ArithNode::Binary(operator, left, right) => {
                match operator {
                    ArithBinaryOp::And => {
                        let left = self.evaluate_arithmetic_with(left, text_index)?;
                        if !left.is_truthy() {
                            return Ok(Number::Integer(0));
                        }
                        let right = self.evaluate_arithmetic_with(right, text_index)?;
                        return Ok(Number::Integer(i64::from(right.is_truthy())));
                    }
                    ArithBinaryOp::Or => {
                        let left = self.evaluate_arithmetic_with(left, text_index)?;
                        if left.is_truthy() {
                            return Ok(Number::Integer(1));
                        }
                        let right = self.evaluate_arithmetic_with(right, text_index)?;
                        return Ok(Number::Integer(i64::from(right.is_truthy())));
                    }
                    _ => {}
                }

                let left = self.evaluate_arithmetic_with(left, text_index)?;
                let right = self.evaluate_arithmetic_with(right, text_index)?;
                arithmetic(*operator, left, right)?
            }
        })
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn splits_inside_quotes(parameter: &Parameter) -> bool {
    match parameter {
        Parameter::AllPositional => true,
        Parameter::Named { index, length, .. } => !*length && matches!(index, Some(Index::All)),
        _ => false,
    }
}

fn is_variable_name(name: &str) -> bool {
    let mut characters = name.chars();
    characters
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

fn invalid_ifs_utf8() -> CommandFailure {
    unsupported_option("IFS: Bash would produce a field that is not valid UTF-8")
}

fn unsupported_option(message: impl Into<String>) -> CommandFailure {
    CommandFailure::Fatal(FatalError::Unsupported(message.into()))
}

fn unbound(name: &str) -> CommandFailure {
    CommandFailure::Fatal(FatalError::Assertion(format!(
        "{name}: unbound variable, and `set -u` is on"
    )))
}

fn merge_diagnostics(result: &mut CommandResult, diagnostics: CapturedBytes) {
    if result.merged.is_empty() {
        result.merged = diagnostics;
    } else {
        result
            .merged
            .append(&diagnostics.prefix, diagnostics.omitted);
    }
}

fn write_display(stdout: &mut PipeWriter<StageObservation>, value: &Value) -> WriteOutcome {
    match value {
        Value::String(text) => stdout.write(text.as_bytes()),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            stdout.write(display(value).as_bytes())
        }
    }
}

fn invert(status: ExitCode) -> ExitCode {
    if status == ExitCode::SUCCESS {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

struct BufferStorage<'a> {
    buffers: &'a mut Arc<BTreeMap<String, CapturedBytes>>,
    charges: &'a mut BTreeMap<String, Vec<dekopon_process::RetainedBytes>>,
    shared_charges: &'a mut Vec<dekopon_process::RetainedBytes>,
    written: &'a mut WrittenFiles,
}

fn landing_failure(
    pending: Option<&FatalError>,
    landed: Result<(), FatalError>,
) -> Option<FatalError> {
    let error = landed.err()?;
    if pending.is_some() {
        tracing::debug!(?error, "shell.pipeline.landing_failed");
        return None;
    }
    Some(error)
}

fn append_buffer_bytes(
    budget: &Budget,
    storage: BufferStorage<'_>,
    name: &str,
    bytes: &[u8],
) -> Result<(), LimitExceeded> {
    if bytes.is_empty() {
        return Ok(());
    }
    append_charged_buffer(budget, storage, name, bytes, Vec::new())
}

fn append_charged_buffer(
    budget: &Budget,
    storage: BufferStorage<'_>,
    name: &str,
    bytes: &[u8],
    charges: Vec<dekopon_process::RetainedBytes>,
) -> Result<(), LimitExceeded> {
    if Arc::strong_count(storage.buffers) > 1 {
        let length: u64 = storage
            .buffers
            .values()
            .map(|value| value.prefix.len() as u64)
            .sum();
        storage
            .shared_charges
            .push(budget.charge_value_bytes(length)?);
    }
    let buffer = Arc::make_mut(storage.buffers)
        .entry(name.to_owned())
        .or_default();
    if buffer.omitted.bytes == 0 {
        let retained = storage.charges.entry(name.to_owned()).or_default();
        if charges.is_empty() {
            grow_charge(budget, retained, bytes.len() as u64)?;
        } else {
            retained.extend(charges);
        }
    }
    buffer.append(bytes, Omitted::default());
    storage.written.mark_command(name, Change::Appended);
    Ok(())
}

fn prefix_append(
    budget: &Budget,
    current: &str,
    value: RetainedText,
) -> Result<RetainedText, LimitExceeded> {
    let RetainedText { text, mut retained } = value;
    retained.push(budget.charge_value_bytes(current.len() as u64)?);
    let mut joined = String::with_capacity(current.len() + text.len());
    joined.push_str(current);
    joined.push_str(&text);
    Ok(RetainedText {
        text: joined,
        retained,
    })
}

fn retain_value(
    budget: &Budget,
    value: &Value,
    charges: &mut Vec<dekopon_process::RetainedBytes>,
) -> Result<(), LimitExceeded> {
    retain_bytes(budget, value_bytes(value), charges)
}

pub(crate) fn retain_bytes(
    budget: &Budget,
    needed: u64,
    charges: &mut Vec<dekopon_process::RetainedBytes>,
) -> Result<(), LimitExceeded> {
    let charged: u64 = charges
        .iter()
        .map(dekopon_process::RetainedBytes::bytes)
        .sum();
    if needed > charged {
        charges.push(budget.charge_value_bytes(needed - charged)?);
    } else {
        refund_charge(charges, charged - needed);
    }
    Ok(())
}

fn grow_charge(
    budget: &Budget,
    charges: &mut Vec<dekopon_process::RetainedBytes>,
    bytes: u64,
) -> Result<(), LimitExceeded> {
    if bytes == 0 {
        return Ok(());
    }
    match charges.last_mut() {
        Some(charge) => charge.grow(bytes),
        None => {
            charges.push(budget.charge_value_bytes(bytes)?);
            Ok(())
        }
    }
}

fn refund_charge(charges: &mut Vec<dekopon_process::RetainedBytes>, mut bytes: u64) {
    for charge in charges.iter_mut().rev() {
        let refund = bytes.min(charge.bytes());
        charge.shrink(refund);
        bytes -= refund;
    }
    charges.retain(|charge| charge.bytes() > 0);
}

fn capture_charges(captured: &mut [CommandResult]) -> Vec<dekopon_process::RetainedBytes> {
    captured
        .iter_mut()
        .flat_map(|result| std::mem::take(&mut result.retained))
        .collect()
}

fn push_diagnostic_bytes(bytes: &[u8], captures: &mut [StderrCapture], output: &mut OutputBuffer) {
    if let Some(capture) = captures.last_mut() {
        capture.push_bytes(bytes);
    } else {
        push_lossy_bytes(output, bytes);
    }
}

pub(crate) fn push_lossy_bytes(output: &mut OutputBuffer, bytes: &[u8]) {
    if output.capture(bytes) {
        return;
    }
    let mut offset = 0;
    while offset < bytes.len() {
        let end = bytes.len().min(offset + 4096);
        let complete = lossy_complete_prefix(&bytes[offset..end]);
        let length = if complete == 0 {
            bytes.len().min(offset + 4) - offset
        } else {
            complete
        };
        output.show_fragment(&String::from_utf8_lossy(&bytes[offset..offset + length]));
        offset += length;
    }
}

fn lossy_complete_prefix(bytes: &[u8]) -> usize {
    let mut offset = 0;
    loop {
        match std::str::from_utf8(&bytes[offset..]) {
            Ok(_) => return bytes.len(),
            Err(error) => match error.error_len() {
                Some(invalid) => offset += error.valid_up_to() + invalid,
                None => return offset + error.valid_up_to(),
            },
        }
    }
}

struct RenderSize {
    bytes: u64,
    maximum: u64,
}

impl std::io::Write for RenderSize {
    fn write(&mut self, chunk: &[u8]) -> std::io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(u64::try_from(chunk.len()).map_err(std::io::Error::other)?)
            .filter(|bytes| *bytes <= self.maximum)
            .ok_or_else(|| std::io::Error::other("rendered value exceeds retention limit"))?;
        Ok(chunk.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn rendered_bytes(value: &Value, maximum: u64) -> Result<u64, LimitExceeded> {
    match value {
        Value::Null => Ok(0),
        Value::String(text) => u64::try_from(text.len())
            .ok()
            .filter(|bytes| *bytes <= maximum)
            .ok_or(LimitExceeded::ValueBytes { maximum }),
        Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            let mut counter = RenderSize { bytes: 0, maximum };
            serde_json::to_writer(&mut counter, value)
                .map_err(|_oversized| LimitExceeded::ValueBytes { maximum })?;
            Ok(counter.bytes)
        }
    }
}

fn reduce_charged(
    budget: &Budget,
    mut captured: Vec<CommandResult>,
    retained: &mut Vec<dekopon_process::RetainedBytes>,
) -> Result<String, LimitExceeded> {
    if let [only] = captured.as_mut_slice()
        && let Value::String(text) = &mut only.value
    {
        return Ok(std::mem::take(text));
    }
    let maximum = budget.max_value_bytes();
    let too_large = || LimitExceeded::ValueBytes { maximum };
    let mut bytes = VALUE_NODE_BYTES;
    let mut previous_suppressed = true;
    for result in &captured {
        let length = rendered_bytes(&result.value, maximum)?;
        bytes = bytes
            .checked_add(length)
            .and_then(|total| total.checked_add(u64::from(!previous_suppressed)))
            .ok_or_else(too_large)?;
        previous_suppressed = result.suppress_newline;
    }
    retained.push(budget.charge_value_bytes(bytes)?);
    let mut text = String::new();
    let mut previous_suppressed = true;
    for result in &captured {
        if !previous_suppressed {
            text.push('\n');
        }
        push_display(&mut text, &result.value);
        previous_suppressed = result.suppress_newline;
    }
    Ok(text)
}

const VALUE_NODE_BYTES: u64 = 16;

fn text_bytes(text: &str) -> u64 {
    VALUE_NODE_BYTES + text.len() as u64
}

fn value_bytes(value: &Value) -> u64 {
    VALUE_NODE_BYTES
        + match value {
            Value::Null | Value::Bool(_) | Value::Number(_) => 0,
            Value::String(text) => text.len() as u64,
            Value::Array(items) => items.iter().map(value_bytes).sum(),
            Value::Object(fields) => fields
                .iter()
                .map(|(key, field)| key.len() as u64 + value_bytes(field))
                .sum(),
        }
}

pub(crate) enum HostActionFailure {
    Denied(CommandFailure),
    Unanswered(CommandFailure),
}

impl From<HostActionFailure> for CommandFailure {
    fn from(failure: HostActionFailure) -> Self {
        match failure {
            HostActionFailure::Denied(failure) | HostActionFailure::Unanswered(failure) => failure,
        }
    }
}

impl From<LimitExceeded> for HostActionFailure {
    fn from(limit: LimitExceeded) -> Self {
        Self::Unanswered(limit.into())
    }
}

pub(crate) fn check_host_action(
    invoker: &dyn crate::CapabilityInvoker,
    capability: &str,
    input: Value,
    tree: &dekopon_process::TreeContext,
) -> Result<(), HostActionFailure> {
    tree.check_active()?;
    let denied = |reason: &str| CommandFailure::Status {
        message: format!("Not authorized: {capability}.{reason} Report this in your reply."),
        status: ExitCode::DENIED,
    };
    if !invoker.is_granted(capability) {
        return Err(HostActionFailure::Denied(denied("")));
    }
    let unopened = |error| HostActionFailure::Unanswered(unopened(capability, &error));
    let (sink, stdout) = crate::Streams::socket_pair().map_err(unopened)?;
    // These capabilities do not return data. Do not let an unexpected writer block.
    sink.shutdown(std::net::Shutdown::Read).map_err(unopened)?;
    tree.calls().charge()?;
    let result = invoker.invoke(
        crate::CommandProposal::new(capability, input, None),
        crate::Streams {
            stdin: None,
            stdout: stdout.into(),
        },
        tree,
    );
    tree.check_active()?;
    let status = ExitCode::from(&result);
    let message = match result {
        CapabilityCallResult::Succeeded | CapabilityCallResult::SucceededWithStderr(_) => {
            return Ok(());
        }
        CapabilityCallResult::Denied { reason } => {
            return Err(HostActionFailure::Denied(denied(&format!(" {reason}"))));
        }
        CapabilityCallResult::Unanswered { reason } => {
            return Err(HostActionFailure::Unanswered(denied(&format!(" {reason}"))));
        }
        CapabilityCallResult::Exited { stderr, .. } => {
            format!("{capability}: exited {}: {stderr}", status.get())
        }
        CapabilityCallResult::Failed { error, detail } => {
            call_failed(capability, &error, detail.as_ref())
        }
        CapabilityCallResult::NotFound => call_not_found(capability),
    };
    Err(HostActionFailure::Unanswered(CommandFailure::Status {
        message: format!("{message}\nReport this in your reply."),
        status,
    }))
}

fn unopened(capability: &str, error: &std::io::Error) -> CommandFailure {
    crate::Streams::open_failed(error);
    CommandFailure::failed(format!(
        "{capability}: failed: its standard streams could not be opened"
    ))
}

fn denied(capability: &str, reason: &str) -> String {
    format!("{capability}: denied: {reason}")
}

const fn cuts_calls_off(limit: LimitExceeded) -> bool {
    match limit {
        LimitExceeded::Cancelled | LimitExceeded::Deadline { .. } => true,
        LimitExceeded::Steps { .. }
        | LimitExceeded::RecursionDepth { .. }
        | LimitExceeded::CapabilityCalls { .. }
        | LimitExceeded::ValueBytes { .. }
        | LimitExceeded::ShellThreads { .. } => false,
    }
}

pub(crate) fn stopped_call(word: &str, result: &crate::RunResult) -> String {
    use crate::RunResult;
    match result {
        RunResult::Returned(
            CapabilityCallResult::Denied { reason } | CapabilityCallResult::Unanswered { reason },
        ) => {
            format!("{word}: did not run: {reason}")
        }
        RunResult::Uncertain(
            CapabilityCallResult::Denied { reason } | CapabilityCallResult::Unanswered { reason },
        ) => {
            format!("{word}: {reason}")
        }
        RunResult::Invoked {
            capability, result, ..
        } => ended_call(capability, result),
        RunResult::Returned(result) | RunResult::Uncertain(result) => ended_call(word, result),
    }
}

fn ended_call(name: &str, result: &CapabilityCallResult) -> String {
    match result {
        CapabilityCallResult::Succeeded => format!("{name}: completed"),
        CapabilityCallResult::SucceededWithStderr(stderr) => {
            format!("{name}: completed: {}", stderr.trim_end())
        }
        CapabilityCallResult::Exited { status, stderr } => {
            format!("{name}: exited {status}: {}", stderr.trim_end())
        }
        CapabilityCallResult::Denied { reason } | CapabilityCallResult::Unanswered { reason } => {
            denied(name, reason)
        }
        CapabilityCallResult::Failed { error, detail } => call_failed(name, error, detail.as_ref()),
        CapabilityCallResult::NotFound => call_not_found(name),
    }
}

fn call_failed(
    capability: &str,
    error: &str,
    detail: Option<&crate::ProviderFailureDetail>,
) -> String {
    match detail {
        Some(detail) if detail.code == error => format!("{capability}: failed: {detail}"),
        Some(detail) => format!("{capability}: failed: {error}: {detail}"),
        None => format!("{capability}: failed: {error}"),
    }
}

fn call_not_found(capability: &str) -> String {
    format!("{capability}: capability not found")
}

fn check_buffer_operand(command: &str, name: &str) -> Result<(), CommandFailure> {
    if dekopon_core::AssetNumber::parse(name).is_some() {
        return Err(CommandFailure::failed(format!(
            "{command}: {name} is an attachment, not a buffer; read it with `asset cat {name} | {command}`"
        )));
    }
    Ok(())
}

#[allow(
    clippy::map_err_ignore,
    reason = "ParseIntError separates only empty, non-digit, and overflow for a `shift` operand \
              the message quotes back in full; all three mean the same thing to the script author"
)]
fn parse_shift_count(arguments: &[String]) -> Result<usize, CommandFailure> {
    match arguments {
        [] => Ok(1),
        [count] => count.parse::<usize>().map_err(|_| {
            CommandFailure::usage(format!("shift: {count:?} is not a parameter count"))
        }),
        _ => Err(CommandFailure::usage(
            "shift: accepts at most one parameter count",
        )),
    }
}

fn unwind_break(level: u32) -> Flow {
    if level > 1 {
        Flow::Break(level - 1)
    } else {
        Flow::Normal
    }
}

fn parse_level(command: &str, arguments: &[String]) -> Result<u32, CommandFailure> {
    match arguments {
        [] => Ok(1),
        [level] => level
            .parse::<u32>()
            .ok()
            .filter(|level| *level > 0)
            .ok_or_else(|| {
                CommandFailure::usage(format!("{command}: {level:?} is not a positive loop level"))
            }),
        _ => Err(CommandFailure::usage(format!(
            "{command}: accepts at most one loop level"
        ))),
    }
}

#[allow(
    clippy::map_err_ignore,
    reason = "ParseIntError separates only empty, non-digit, and overflow for an `exit`/`return` \
              operand the message quotes back in full; an out-of-range status is not a different \
              user mistake from a non-numeric one here"
)]
fn parse_status(
    command: &str,
    arguments: &[String],
    fallback: ExitCode,
) -> Result<ExitCode, CommandFailure> {
    match arguments {
        [] => Ok(fallback),
        [status] => status
            .parse::<i64>()
            .map(ExitCode::from_script_exit)
            .map_err(|_| {
                CommandFailure::usage(format!("{command}: {status:?} is not a numeric status"))
            }),
        _ => Err(CommandFailure::usage(format!(
            "{command}: accepts at most one status"
        ))),
    }
}

fn append(fields: &mut Vec<String>, text: &str) {
    if let Some(last) = fields.last_mut() {
        last.push_str(text);
    } else {
        fields.push(text.to_owned());
    }
}

fn append_unsplit_value(
    fields: &mut Vec<String>,
    separated: &mut Boundary,
    charge: &mut dekopon_process::RetainedBytes,
    value: &Value,
    maximum: u64,
) -> Result<(), LimitExceeded> {
    match value {
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    *separated = Boundary::Start;
                }
                append_field_value(fields, separated, charge, item, maximum)?;
            }
        }
        Value::Null => {}
        Value::String(text) if text.is_empty() => {}
        Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_) => {
            append_field_value(fields, separated, charge, value, maximum)?;
        }
    }
    Ok(())
}

fn append_field_value(
    fields: &mut Vec<String>,
    separated: &mut Boundary,
    charge: &mut dekopon_process::RetainedBytes,
    value: &Value,
    maximum: u64,
) -> Result<(), LimitExceeded> {
    let bytes = rendered_bytes(value, maximum)?;
    match separated.accept(Kind::Text) {
        Action::Append if !fields.is_empty() => {
            charge.grow(bytes)?;
            if let Some(last) = fields.last_mut() {
                push_display(last, value);
            }
        }
        Action::Append | Action::Start => {
            charge.grow(bytes + size_of::<String>() as u64)?;
            let mut field = String::new();
            push_display(&mut field, value);
            fields.push(field);
        }
        Action::Empty | Action::Separate => {}
    }
    Ok(())
}

fn append_field(fields: &mut Vec<String>, separated: &mut Boundary, text: &str) {
    match separated.accept(Kind::Text) {
        Action::Append => append(fields, text),
        Action::Start => fields.push(text.to_owned()),
        Action::Empty | Action::Separate => {}
    }
}

fn append_field_charged(
    fields: &mut Vec<String>,
    separated: &mut Boundary,
    charge: &mut dekopon_process::RetainedBytes,
    text: &str,
) -> Result<(), LimitExceeded> {
    match separated.accept(Kind::Text) {
        Action::Append if !fields.is_empty() => {
            charge.grow(text.len() as u64)?;
            append(fields, text);
        }
        Action::Append | Action::Start => {
            charge.grow(text.len() as u64 + size_of::<String>() as u64)?;
            fields.push(text.to_owned());
        }
        Action::Empty | Action::Separate => {}
    }
    Ok(())
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn quoted_text(value: &Value) -> String {
    match value {
        Value::Array(items) => items.iter().map(display).collect::<Vec<_>>().join(" "),
        other => display(other),
    }
}

fn quoted_bytes(value: &Value, maximum: u64) -> Result<u64, LimitExceeded> {
    match value {
        Value::Array(items) => {
            let mut bytes = items.len().saturating_sub(1) as u64;
            for item in items {
                bytes = bytes
                    .checked_add(rendered_bytes(item, maximum)?)
                    .filter(|bytes| *bytes <= maximum)
                    .ok_or(LimitExceeded::ValueBytes { maximum })?;
            }
            Ok(bytes)
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_) => {
            rendered_bytes(value, maximum)
        }
    }
}

fn append_rendered(
    fields: &mut Vec<String>,
    charge: &mut dekopon_process::RetainedBytes,
    bytes: u64,
    value: &Value,
    render: fn(&mut String, &Value),
) -> Result<(), LimitExceeded> {
    charge.grow(bytes)?;
    match fields.last_mut() {
        Some(last) => {
            last.reserve(usize::try_from(bytes).unwrap_or_default());
            render(last, value);
        }
        None => {
            let mut field = String::new();
            render(&mut field, value);
            fields.push(field);
        }
    }
    Ok(())
}

fn edit_items(
    value: Value,
    mut edit: impl FnMut(String) -> Result<String, LimitExceeded>,
) -> Result<Value, LimitExceeded> {
    Ok(match value {
        Value::Null => Value::Null,
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| edit(into_text(item)).map(Value::String))
                .collect::<Result<_, _>>()?,
        ),
        scalar @ (Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_)) => {
            Value::String(edit(into_text(scalar))?)
        }
    })
}

fn into_text(value: Value) -> String {
    match value {
        Value::String(text) => text,
        other @ (Value::Null
        | Value::Bool(_)
        | Value::Number(_)
        | Value::Array(_)
        | Value::Object(_)) => display(&other),
    }
}

fn push_quoted(buffer: &mut String, value: &Value) {
    match value {
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    buffer.push(' ');
                }
                push_display(buffer, item);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_) => {
            push_display(buffer, value);
        }
    }
}

fn push_display(buffer: &mut String, value: &Value) {
    use std::fmt::Write as _;
    match value {
        Value::Null => {}
        Value::String(text) => buffer.push_str(text),
        Value::Bool(_) | Value::Number(_) | Value::Array(_) | Value::Object(_) => {
            let _infallible = write!(buffer, "{value}");
        }
    }
}

fn append_charged(
    fields: &mut Vec<String>,
    charge: &mut dekopon_process::RetainedBytes,
    text: &str,
) -> Result<(), LimitExceeded> {
    charge.grow(text.len() as u64)?;
    append(fields, text);
    Ok(())
}

fn replaced_bytes(
    maximum: u64,
    text: &str,
    matches: usize,
    pattern: &str,
    replacement: &str,
) -> Result<u64, LimitExceeded> {
    let too_large = || LimitExceeded::ValueBytes { maximum };
    let matches = matches as u64;
    let kept = matches
        .checked_mul(pattern.len() as u64)
        .and_then(|removed| (text.len() as u64).checked_sub(removed))
        .ok_or_else(too_large)?;
    matches
        .checked_mul(replacement.len() as u64)
        .and_then(|inserted| inserted.checked_add(kept))
        .and_then(|bytes| bytes.checked_add(VALUE_NODE_BYTES))
        .ok_or_else(too_large)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Number {
    Integer(i64),
    Float(f64),
}

impl Number {
    fn is_truthy(self) -> bool {
        match self {
            Self::Integer(value) => value != 0,
            Self::Float(value) => value != 0.0,
        }
    }

    fn as_f64(self) -> f64 {
        match self {
            Self::Integer(value) => value as f64,
            Self::Float(value) => value,
        }
    }
}

fn render_number(number: Number) -> String {
    match number {
        Number::Integer(value) => value.to_string(),
        Number::Float(value) => {
            if value.fract() == 0.0 && value.is_finite() && value.abs() < 1e15 {
                format!("{}", value as i64)
            } else {
                value.to_string()
            }
        }
    }
}

fn to_number(name: &str, text: &str) -> Result<Operand, CommandFailure> {
    let text = text.trim();
    Ok(Operand::Number(if text.is_empty() {
        Number::Integer(0)
    } else if let Ok(integer) = text.parse::<i64>() {
        Number::Integer(integer)
    } else if let Some(float) = text.parse::<f64>().ok().filter(|float| float.is_finite()) {
        Number::Float(float)
    } else if is_variable_name(text) {
        return Ok(Operand::Name(text.to_owned()));
    } else {
        return Err(CommandFailure::failed(format!(
            "dekopon-shell: arithmetic: {name}: `{text}` is not a number"
        )));
    }))
}

enum Operand {
    Number(Number),
    Name(String),
}

const ARITHMETIC_NAME_HOPS: usize = 1024;

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "reshaped by the unit that next rewrites this"
)]
fn arithmetic(
    operator: ArithBinaryOp,
    left: Number,
    right: Number,
) -> Result<Number, CommandFailure> {
    use ArithBinaryOp as Op;

    let comparison = |ordering: Option<Ordering>, expected: &[Ordering]| {
        Number::Integer(i64::from(
            ordering.is_some_and(|ordering| expected.contains(&ordering)),
        ))
    };
    let ordering = match (left, right) {
        (Number::Integer(left), Number::Integer(right)) => Some(left.cmp(&right)),
        _ => left.as_f64().partial_cmp(&right.as_f64()),
    };

    Ok(match operator {
        Op::Less => comparison(ordering, &[Ordering::Less]),
        Op::LessOrEqual => comparison(ordering, &[Ordering::Less, Ordering::Equal]),
        Op::Greater => comparison(ordering, &[Ordering::Greater]),
        Op::GreaterOrEqual => comparison(ordering, &[Ordering::Greater, Ordering::Equal]),
        Op::Equal => comparison(ordering, &[Ordering::Equal]),
        Op::NotEqual => comparison(ordering, &[Ordering::Less, Ordering::Greater]),
        Op::And | Op::Or => unreachable!("logical operators short-circuit before this point"),
        Op::Add | Op::Subtract | Op::Multiply | Op::Divide | Op::Remainder => match (left, right) {
            (Number::Integer(left), Number::Integer(right)) => match operator {
                Op::Add => Number::Integer(left.wrapping_add(right)),
                Op::Subtract => Number::Integer(left.wrapping_sub(right)),
                Op::Multiply => Number::Integer(left.wrapping_mul(right)),
                Op::Divide => {
                    if right == 0 {
                        return Err(CommandFailure::failed(
                            "dekopon-shell: arithmetic division by zero",
                        ));
                    }
                    Number::Integer(left.wrapping_div(right))
                }
                _ => {
                    if right == 0 {
                        return Err(CommandFailure::failed(
                            "dekopon-shell: arithmetic division by zero",
                        ));
                    }
                    Number::Integer(left.wrapping_rem(right))
                }
            },
            _ => {
                let (left, right) = (left.as_f64(), right.as_f64());
                match operator {
                    Op::Add => Number::Float(left + right),
                    Op::Subtract => Number::Float(left - right),
                    Op::Multiply => Number::Float(left * right),
                    Op::Divide => {
                        if right == 0.0 {
                            return Err(CommandFailure::failed(
                                "dekopon-shell: arithmetic division by zero",
                            ));
                        }
                        Number::Float(left / right)
                    }
                    _ => {
                        if right == 0.0 {
                            return Err(CommandFailure::failed(
                                "dekopon-shell: arithmetic division by zero",
                            ));
                        }
                        Number::Float(left % right)
                    }
                }
            }
        },
    })
}

#[cfg(test)]
mod expansion_budget_tests;
#[cfg(test)]
mod long_match_tests;
#[cfg(test)]
mod nesting_tests;
#[cfg(test)]
mod retention_tests;
#[cfg(test)]
mod thread_tests;
