use crate::interp::telemetry::StageObservation;
use dekopon_process::pipe::{self, PipeReader, PipeWriter, ReadOutcome, WriteOutcome};
use dekopon_process::{
    ExitCode, JobId, JobOutcome, LimitExceeded, Limits, ThreadName, ThreadPermit,
};
mod array;
use array::{Binding, Spot, SubscriptText, TextAccess, TextIndex};
mod case_pattern;
mod declare;
mod ifs;
use case_pattern::{Pattern, PatternFields};
pub(crate) use case_pattern::{UnsupportedBracket, validate_pattern};
pub(crate) mod failures;
use failures::{Completion, Failures};
mod file_operand;
pub(crate) use file_operand::reads_workspace;
mod live;
mod lookup;
use live::Live;
mod nesting;
mod place;
mod saved_script;
mod several_files;
pub(crate) mod stage_out;
mod unset;
use ifs::{Action, Boundary, Ifs, Kind};
use several_files::{Reading, Several, status_of};
use stage_out::{Destination, JobDestinations, OutputMode, StageOut, WriteTarget};

use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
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
        AndOr, AndOrList, ArithBinaryOp, ArithExpr, ArithNode, ArithUnaryOp, Assigned, Assignment,
        Background, CaseStatement, Command, Conditional, DEV_NULL, ForLoop, IfStatement, Index,
        InputRedirect, ListItem, Modifier, Parameter, Pipeline, Program, Redirect, RedirectTarget,
        Redirects, SimpleCommand, Statement, Stream, WhileLoop, Word, WordPart,
    },
    builtins::{
        self, Builtin, BuiltinContext, CommandFailure, CommandResult, ControlWord, FatalError,
        Lookup, Resolution, xargs,
    },
    job::{
        Change, Collection, Definition, Files, FinishedFile, FinishedFiles, JobPart, JobRouting,
        LocalJobs, ReturnedFile, ReturnedFiles, ScriptJobs, Started, Stored, Writer, Written,
        WrittenFiles,
    },
    limits::{Audience, Budget, OutputBuffer, OutputStream},
    parser::{ParseError, Refusal, Script, arithmetic_integer, parse_subscript},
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

impl Sink {
    fn named(name: String, append: bool) -> Self {
        match name.as_str() {
            DEV_NULL => Self::Discard,
            "/dev/stdout" | "/dev/fd/1" => Self::Value,
            "/dev/stderr" | "/dev/fd/2" => Self::Diagnostics,
            _ => Self::Buffer { name, append },
        }
    }
}

#[derive(Debug)]
enum StageInput {
    Inherited,
    Piped(PipeReader<StageObservation>),
}

impl StageInput {
    fn bytes(bytes: Vec<u8>) -> Self {
        Self::Piped(PipeReader::from_bytes(bytes, None, telemetry::stage_read))
    }
}

struct StageStreams {
    input: StageInput,
    stdout: Sink,
    stderr: Sink,
}

struct BeforeRedirect {
    bytes: Option<CapturedBytes>,
    written: Option<Written>,
}

enum BuiltinMode {
    Help,
    Run,
}

enum ParsedStream<'a> {
    Cat(&'a [String]),
    Base64(&'a [String]),
    Tr(builtins::text::tr::Translation),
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
    Number(&'a mut builtins::text::nl::LineNumbers),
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
            | Self::Tr(_)
            | Self::Lines(_)
            | Self::Headed(..)
            | Self::Text(_)
            | Self::TextIn(..)
            | Self::Extra(_)
            | Self::WcRow(..)
            | Self::Jq(_)
            | Self::Number(_) => {}
        }
        let mut reader = input.open();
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
            Self::Tr(translation) => translation
                .run(&mut reader, budget, emit)
                .map(|()| ExitCode::SUCCESS),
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
            | Self::Tr(_)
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
            | Self::Tr(_)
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
    Stream(StageInput),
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
            BuiltinMode::Help if self == Self::Record => {}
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
            Self::Command => return evaluator.command_query(arguments),
            Self::Type => return evaluator.type_query(arguments, stdout_sink),
            Self::Echo => {
                return evaluator.run_simple_builtin(builtins::misc::echo, arguments, input);
            }
            Self::Printf => {
                drop(input);
                let result = builtins::misc::printf(&mut evaluator.budget, arguments);
                return evaluator.completed(result);
            }
            Self::Test => {
                if let Some(executed) = evaluator.run_variable_test(arguments)? {
                    return Ok(executed);
                }
                return evaluator.run_simple_builtin(builtins::misc::test, arguments, input);
            }
            Self::TestBracket => {
                if let Some((last, operands)) = arguments.split_last()
                    && last == "]"
                    && let Some(executed) = evaluator.run_variable_test(operands)?
                {
                    return Ok(executed);
                }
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
            Self::Record => {
                return evaluator.run_simple_builtin(builtins::record, arguments, input);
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
                drop(input);
                return evaluator.wait_for_jobs(arguments);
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
            Self::Tr => builtins::text::tr::parse(arguments)
                .map(|translation| Reading::One(ParsedStream::Tr(translation), None)),
            Self::Nl => match builtins::text::nl::parse(arguments) {
                Ok((numbers, files)) => {
                    let names = files.iter().map(String::as_str).collect::<Vec<_>>();
                    return evaluator.numbered(self.name(), numbers, &names, input, stdout_sink);
                }
                Err(failure) => Err(failure),
            },
            Self::Cat => match builtins::misc::cat_mode(arguments) {
                Ok(builtins::misc::CatMode::Copy) => {
                    Ok(Reading::One(ParsedStream::Cat(arguments), None))
                }
                Ok(builtins::misc::CatMode::Number(names)) => {
                    return evaluator.numbered(
                        self.name(),
                        builtins::text::nl::LineNumbers::cat(),
                        &names,
                        input,
                        stdout_sink,
                    );
                }
                Err(failure) => Err(failure),
            },
            Self::Base64 => Ok(Reading::One(ParsedStream::Base64(arguments), None)),
            Self::Xargs => return evaluator.run_xargs(arguments, input, stdout_sink),
            Self::Bash | Self::Sh => {
                return evaluator.run_bash(self.name(), arguments, input, stdout_sink);
            }
            Self::Source | Self::Dot => {
                return evaluator.run_source(self.name(), arguments, input, stdout_sink);
            }
        };
        evaluator.run_stream(self.name(), parsed, input, stdout_sink)
    }
}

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

fn record_command_outcome(
    span: &tracing::Span,
    executed: &Result<Executed, FatalError>,
    counters: Option<&mut telemetry::ScriptCounters>,
) {
    let status = match executed {
        Ok(Executed::Result(result)) => result.status,
        Ok(Executed::Flow(Flow::Exit(status) | Flow::Return(status))) => *status,
        Ok(Executed::Flow(Flow::Normal | Flow::Break(_) | Flow::Continue(_))) => ExitCode::SUCCESS,
        Err(error) => telemetry::fatal_exit_code(error),
    };
    span.record("shell.command.exit_code", status.get());
    match executed {
        Ok(Executed::Result(result)) if result.meaning == builtins::ExitMeaning::FalseTest => {
            status.span_outcome().record(span);
            return;
        }
        Ok(Executed::Result(_) | Executed::Flow(_)) => telemetry::record_exit(span, status),
        Err(error) => {
            telemetry::record_fatal(span, error);
        }
    }
    if let Some(counters) = counters {
        counters.record_status(status);
    }
}

struct StageOutcome {
    markers: Vec<crate::limits::WaitMarker>,
    forwarded: Vec<crate::job::Waited>,
    files: Files,
    targets: BTreeMap<JobId, Started>,
    status: Result<ExitCode, FatalError>,
    diagnostics: Option<StderrCapture>,
    stopped_calls: Vec<String>,
    failures: Failures,
    counters: telemetry::ScriptCounters,
    enclosing: Option<PipeReader<StageObservation>>,
}

enum Stage<'scope> {
    Running(ScopedJoinHandle<'scope, StageOutcome>),
    Refused { message: String },
}

enum StageFailure {
    Refused(String),
}

impl Stage<'_> {
    fn unstarted(index: usize, error: &std::io::Error) -> Self {
        Self::Refused {
            message: format!(
                "dekopon-shell: pipeline stage {index} did not run: its thread could not start: {error}; run fewer stages at once, or retry later"
            ),
        }
    }

    fn join(self) -> Result<StageOutcome, StageFailure> {
        match self {
            Self::Refused { message } => Err(StageFailure::Refused(message)),
            Self::Running(handle) => match handle.join() {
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
            self.write_to(output, OutputStream::Stderr);
        }
    }

    fn write_to(&self, output: &mut OutputBuffer, stream: OutputStream) {
        output.write(stream, &self.prefix);
        output.omitted(stream, self.omitted);
    }
}

#[derive(Debug)]
struct StderrCapture {
    destination: Destination,
    flush: Flush,
    held: Vec<u8>,
    spent: Spent,
    hold: Hold,
    omitted: Omitted,
    notice_bytes: Option<usize>,
}

#[derive(Debug)]
enum Flush {
    OnClose,
    BeforeNextCommand {
        unterminated: bool,
        stage: Option<StageLog>,
    },
    WithStdout {
        depth: usize,
    },
}

#[derive(Debug)]
struct StageLog {
    base: LogBase,
    diagnostics: Vec<std::ops::Range<usize>>,
}

#[derive(Debug)]
enum LogBase {
    Inherited(usize),
    Replaced(Spent),
}

#[derive(Clone, Copy, Debug, Default)]
struct Spent {
    bytes: usize,
    lines: usize,
}

impl Spent {
    fn add(&mut self, other: Self) {
        self.bytes += other.bytes;
        self.lines += other.lines;
    }
}

impl StageLog {
    fn start(&self) -> usize {
        match self.base {
            LogBase::Inherited(start) => start,
            LogBase::Replaced(_) => 0,
        }
    }

    fn record(mut self, log: &CapturedBytes, len: usize) -> Option<Self> {
        let offset = log.prefix.len().checked_sub(self.start())?;
        if self
            .diagnostics
            .last()
            .is_some_and(|last| offset < last.end)
        {
            return None;
        }
        if len == 0 || log.omitted.bytes != 0 {
            return Some(self);
        }
        if let Some(last) = self.diagnostics.last_mut()
            && last.end == offset
        {
            last.end += len;
        } else {
            self.diagnostics.push(offset..offset + len);
        }
        Some(self)
    }

    fn join(
        self,
        parent: &mut StderrCapture,
        log: &mut CapturedBytes,
        bytes: &[u8],
        notice: Option<usize>,
    ) -> Change {
        let change = match self.base {
            LogBase::Inherited(_) => Change::Appended,
            LogBase::Replaced(spent) => {
                parent.replace_log(spent);
                *log = CapturedBytes::default();
                Change::Replaced
            }
        };
        let mut offset = 0;
        let count = self.diagnostics.len();
        for (index, range) in self.diagnostics.into_iter().enumerate() {
            parent.append_direct(log, &bytes[offset..range.start]);
            offset = range.end;
            let trailing = if index + 1 == count { notice } else { None };
            parent.join_diagnostics(&bytes[range], trailing);
        }
        parent.append_direct(log, &bytes[offset..]);
        change
    }
}

#[derive(Debug)]
enum Hold {
    Shown { max_lines: usize, max_bytes: usize },
    Bytes { maximum: usize },
}

impl StderrCapture {
    fn new(limits: &Limits, budget: &Budget, destination: Destination) -> Self {
        let hold = match budget.capture_limit() {
            Some(maximum) => Hold::Bytes { maximum },
            None => Hold::Shown {
                max_lines: limits.max_output_lines,
                max_bytes: limits.max_output_bytes,
            },
        };
        Self {
            destination,
            flush: Flush::OnClose,
            held: Vec::new(),
            spent: Spent::default(),
            hold,
            omitted: Omitted::default(),
            notice_bytes: None,
        }
    }

    fn remaining(&self) -> Hold {
        match self.hold {
            Hold::Shown {
                max_bytes,
                max_lines,
            } => Hold::Shown {
                max_bytes: max_bytes.saturating_sub(self.spent.bytes),
                max_lines: max_lines.saturating_sub(self.spent.lines),
            },
            Hold::Bytes { maximum } => Hold::Bytes {
                maximum: maximum.saturating_sub(self.spent.bytes),
            },
        }
    }

    fn replace_log(&mut self, erased: Spent) {
        self.spent.add(erased);
        self.held.clear();
        self.omitted = Omitted::default();
        if let Flush::BeforeNextCommand {
            unterminated,
            stage,
        } = &mut self.flush
        {
            *unterminated = false;
            if let Some(writes) = stage {
                writes.base = LogBase::Replaced(self.spent);
                writes.diagnostics.clear();
            }
        }
    }

    fn push(&mut self, line: &str) {
        self.push_bytes(line.as_bytes());
        self.push_bytes(b"\n");
    }

    fn push_bytes(&mut self, bytes: &[u8]) {
        if let Hold::Bytes { maximum } = self.remaining() {
            let take = if self.omitted.bytes == 0 {
                bytes.len().min(maximum)
            } else {
                0
            };
            let (held, rest) = bytes.split_at(take);
            self.held.extend_from_slice(held);
            self.spent.bytes += take;
            self.omitted.push(rest);
            return;
        }
        for part in bytes.split_inclusive(|byte| *byte == b'\n') {
            if self.notice_bytes.is_some() {
                return;
            }
            let room = match self.remaining() {
                Hold::Shown { max_lines: 0, .. } => 0,
                Hold::Shown { max_bytes, .. } => max_bytes,
                Hold::Bytes { .. } => return,
            };
            let mut take = part.len().min(room);
            while take > 0 && take < part.len() && part[take] & 0xC0 == 0x80 {
                take -= 1;
            }
            self.held.extend_from_slice(&part[..take]);
            self.spent.bytes += take;
            if take < part.len() {
                self.truncate();
                return;
            }
            self.spent.lines += usize::from(part.ends_with(b"\n"));
        }
    }

    fn take(&mut self, log: Option<&CapturedBytes>) -> CapturedBytes {
        if let Flush::BeforeNextCommand {
            unterminated,
            stage,
        } = &mut self.flush
            && !self.held.is_empty()
        {
            *unterminated = !self.held.ends_with(b"\n");
            if let (Some(writes), Some(log)) = (stage.take(), log) {
                *stage = writes.record(log, self.held.len());
            }
        }
        CapturedBytes {
            prefix: std::mem::take(&mut self.held),
            omitted: std::mem::take(&mut self.omitted),
        }
    }

    fn append_direct(&mut self, log: &mut CapturedBytes, bytes: &[u8]) {
        if !bytes.is_empty() {
            let pending = self.take(Some(log));
            log.append(&pending.prefix, pending.omitted);
            log.append(bytes, Omitted::default());
        }
    }

    fn join_diagnostics(&mut self, bytes: &[u8], notice: Option<usize>) {
        self.push_bytes(&bytes[..bytes.len().saturating_sub(notice.unwrap_or(0))]);
        if notice.is_some() {
            self.truncate();
        }
    }

    fn truncate(&mut self) {
        if self.notice_bytes.is_some() {
            return;
        }
        let before = self.held.len();
        if let Flush::BeforeNextCommand { unterminated, .. } = self.flush {
            self.truncation_notice(unterminated);
        }
        self.notice_bytes = Some(self.held.len() - before);
    }

    fn truncation_notice(&mut self, unterminated: bool) {
        if self.held.last().map_or(unterminated, |byte| *byte != b'\n') {
            self.held.push(b'\n');
        }
        self.held
            .extend_from_slice(b"... redirected diagnostics truncated ...\n");
    }

    fn finish(mut self) -> CapturedBytes {
        match self.flush {
            Flush::BeforeNextCommand { .. } => {}
            Flush::OnClose | Flush::WithStdout { .. } => {
                if self.notice_bytes.is_some() {
                    self.truncation_notice(false);
                }
            }
        }
        CapturedBytes {
            prefix: self.held,
            omitted: self.omitted,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
enum FrameKind {
    #[default]
    Function,
    Prefix,
    Program {
        name: String,
    },
    Sourced,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct Frame {
    kind: FrameKind,
    locals: BTreeMap<String, Option<Binding>>,
    positional: Option<Vec<Value>>,
}

#[derive(Clone)]
struct Function {
    script: Arc<Script>,
    body: Arc<Program>,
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
    let (mut output, end) = match Script::parse(script) {
        Ok(script) => execute(script, None, stdin, invoker, budget),
        Err(error) => {
            return crate::ScriptOutcome {
                output: syntax_error(error),
                exit_code: ExitCode::SYNTAX,
                truncated: false,
                capability_calls: 0,
                steps: 0,
                whole: None,
                failed_commands: Default::default(),
            };
        }
    };
    crate::ScriptOutcome {
        output: output.render(),
        truncated: output.is_truncated(),
        whole: output.take_whole(),
        exit_code: end.exit,
        failed_commands: end.failed_commands,
        capability_calls: tree.calls().used().saturating_sub(calls_before),
        steps: tree.steps(),
    }
}

pub(crate) fn run_script(
    text: &str,
    prev: Option<&str>,
    stdin: Option<PipeReader<StageObservation>>,
    invoker: &dyn CapabilityInvoker,
    budget: Budget,
) -> (OutputBuffer, crate::ScriptEnd) {
    match Script::parse(text) {
        Ok(script) => execute(script, prev, stdin, invoker, budget),
        Err(error) => {
            let mut output = budget.output();
            output.write(OutputStream::Stderr, syntax_error(error).as_bytes());
            (output, ExitCode::SYNTAX.into())
        }
    }
}

fn syntax_error(error: ParseError) -> String {
    format!("dekopon-shell: syntax error: {error}")
}

fn first_globals(prev: Option<&str>) -> Arc<BTreeMap<String, Binding>> {
    Arc::new(
        prev.map(|prev| ("PREV".to_owned(), prev.to_owned()))
            .into_iter()
            .chain([("IFS".to_owned(), DEFAULT_IFS.to_owned())])
            .map(|(name, text)| (name, Binding::Scalar(text)))
            .chain([
                ("RANDOM".to_owned(), Binding::Live(Live::Random)),
                (
                    "SECONDS".to_owned(),
                    Binding::Live(Live::Seconds(std::time::Instant::now())),
                ),
            ])
            .collect(),
    )
}

fn execute(
    script: Script,
    prev: Option<&str>,
    stdin: Option<PipeReader<StageObservation>>,
    invoker: &dyn CapabilityInvoker,
    budget: Budget,
) -> (OutputBuffer, crate::ScriptEnd) {
    let limits = budget.limits;
    let script = Arc::new(script);
    let routing = match budget.audience {
        Audience::Child => JobRouting::Separate,
        Audience::Model | Audience::Internal => JobRouting::Combined,
    };
    let mut evaluator = Evaluator {
        script: Arc::clone(&script),
        invoker,
        output: budget.output(),
        budget,
        nesting: nesting::Nesting::root(),
        limits,
        globals: first_globals(prev),
        frames: Vec::new(),
        functions: BTreeMap::new(),
        function_names: BTreeSet::new(),
        buffers: Arc::new(BTreeMap::new()),
        captures: Vec::new(),
        active_buffer: None,
        discard_capture_depth: None,
        diagnostics_depth: None,
        options: ShellOptions::default(),
        testing_status: 0,
        loop_depth: 0,
        status_origin: StatusOrigin::Checked,
        script_stdin: stdin.is_some(),
        stdin: stdin.into_iter().collect(),
        stdout: None,
        reader_gone: false,
        stdout_redirected: false,
        stderr_capture: Vec::new(),
        counters: telemetry::ScriptCounters::default(),
        last_status: ExitCode::SUCCESS,
        last_substitution_status: (ExitCode::SUCCESS, None),
        jobs: ScriptJobs {
            routing,
            ..Default::default()
        },
        stopped_calls: Vec::new(),
        failures: Default::default(),
    };
    let (exit_code, _) = conclude(&mut evaluator, &Execution::Root, |evaluator| {
        evaluator.execute_program(&script.program)
    });
    evaluator.output.finish();
    (
        evaluator.output,
        crate::ScriptEnd {
            exit: exit_code,
            failed_commands: evaluator.failures.finish(),
        },
    )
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
    routing: JobRouting,
    script: Arc<Script>,
    statement: Arc<Statement>,
    scope: JobScope,
}

impl JobCopy {
    pub(crate) fn take(part: JobPart, variables: &Stored) -> Result<Self, CopyError> {
        let scripts = part
            .texts
            .iter()
            .map(|text| Script::parse(text).map(Arc::new))
            .collect::<Result<Vec<_>, _>>()?;
        let functions = part
            .functions
            .into_iter()
            .map(|(name, Definition { text, number })| {
                let script = Arc::clone(scripts.get(text)?);
                let body = script.definitions.function(number)?;
                Some((name, Function { script, body }))
            })
            .collect::<Option<_>>();
        let Definition { text, number } = part.statement;
        let script = scripts.get(text).cloned().ok_or(CopyError::Command)?;
        let (Some(statement), Some(functions)) = (script.definitions.job(number), functions) else {
            return Err(CopyError::Command);
        };
        Ok(Self {
            routing: part.routing,
            scope: JobScope {
                functions,
                variables: variables.read()?,
            },
            statement,
            script,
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
    pub(crate) subagents: Vec<dekopon_process::SubagentSummary>,
    pub(crate) assets: Vec<u64>,
    pub(crate) files: Option<Stored>,
    pub(crate) end: crate::ScriptEnd,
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
        routing,
        script,
        statement,
        scope,
    } = job;
    let artifacts = dekopon_process::JobArtifacts::default();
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
            OutputBuffer::for_job(progress, routing),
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
        budget: budget.for_job(artifacts.clone()),
        nesting,
        limits,
        output,
        globals,
        frames,
        functions: scope.functions,
        function_names,
        buffers,
        captures: Vec::new(),
        active_buffer: None,
        discard_capture_depth: None,
        diagnostics_depth: None,
        options,
        testing_status: 0,
        loop_depth: 0,
        status_origin: StatusOrigin::Checked,
        script_stdin: false,
        stdin: Vec::new(),
        stdout: None,
        reader_gone: false,
        stdout_redirected: false,
        stderr_capture: Vec::new(),
        counters: telemetry::ScriptCounters::default(),
        last_status,
        last_substitution_status: (ExitCode::SUCCESS, None),
        jobs: ScriptJobs {
            routing,
            local,
            ..Default::default()
        },
        stopped_calls: Vec::new(),
        failures: Default::default(),
    };
    let (mut exit_code, limit) = conclude(&mut evaluator, &execution, |evaluator| {
        evaluator.execute_statement(&statement)
    });
    let files = evaluator.finished_files().unwrap_or_else(|error| {
        evaluator.output.diagnostic(&format!(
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
            assets: artifacts.take(),
            subagents: artifacts.subagents(),
            files,
            end: crate::ScriptEnd {
                exit: exit_code,
                failed_commands: evaluator.failures.finish_job(),
            },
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
                telemetry::record_exit(&script, code);
                code
            }
            Ok(_) => {
                telemetry::record_exit(&script, evaluator.last_status);
                evaluator.last_status
            }
            Err(fatal) => {
                evaluator.failures.current = None;
                evaluator.failures.fatal = Some(telemetry::record_fatal(&script, &fatal));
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

enum ExpansionSpan {
    Text(String, Protection),
    Elements(Vec<Value>, String),
    Boundary(String),
    SplitSpace,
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
    frames: Vec<Frame>,
    functions: BTreeMap<String, Function>,
    function_names: BTreeSet<String>,
    buffers: Arc<BTreeMap<String, CapturedBytes>>,
    captures: Vec<Substitution>,
    active_buffer: Option<(String, usize)>,
    discard_capture_depth: Option<usize>,
    diagnostics_depth: Option<usize>,
    script_stdin: bool,
    stdin: Vec<PipeReader<StageObservation>>,
    stdout: Option<PipeWriter<StageObservation>>,
    reader_gone: bool,
    stdout_redirected: bool,
    options: ShellOptions,
    testing_status: u32,
    loop_depth: u32,
    status_origin: StatusOrigin,
    stderr_capture: Vec<StderrCapture>,
    counters: telemetry::ScriptCounters,
    last_status: ExitCode,
    last_substitution_status: (ExitCode, Option<Completion>),
    jobs: ScriptJobs,
    stopped_calls: Vec<String>,
    failures: Failures,
}

struct JobScope {
    functions: BTreeMap<String, Function>,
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
            "dekopon-shell: function calls, saved scripts, `$( )` substitutions, `${{ }}` expansions, `$(( ))` sums and compound commands (`if`, `for`, `while`, `case`, `{{ }}`, `[[ ]]`) nested deeper than {maximum} levels while running; replace recursion with a loop, or move inner results into variables first"
        ),
        FatalError::Limit(LimitExceeded::Deadline { timeout_ms }) => {
            format!("dekopon-shell: script exceeded its {timeout_ms}ms deadline")
        }
        FatalError::Limit(LimitExceeded::CapabilityCalls { maximum }) => {
            format!("dekopon-shell: the turn's capability-call budget of {maximum} is spent")
        }
        FatalError::Limit(LimitExceeded::ShellThreads { maximum }) => format!(
            "dekopon-shell: all {maximum} shell threads this process allows are busy; run fewer pipeline stages or provider calls at once, or retry later"
        ),
        FatalError::Limit(LimitExceeded::Cancelled) => "dekopon-shell: script cancelled".to_owned(),
        FatalError::IncompleteCapture { omitted } => {
            format!("dekopon-shell: incomplete input: capture cut short by {omitted} bytes")
        }
        FatalError::OutOfMemory => format!(
            "dekopon-shell: the script needed more than {} MiB of memory and was stopped. Work on less at once: stream with a pipe instead of holding text in a variable, or write to a file.",
            crate::script_process::MEMORY_HEADROOM >> 20
        ),
        FatalError::Process(error) => format!("dekopon-shell: {error}"),
        FatalError::Unsupported(reason) | FatalError::Assertion(reason) => {
            format!("dekopon-shell: {reason}")
        }
    }
}

impl<'a> Evaluator<'a> {
    fn report_fatal(&mut self, fatal: &FatalError) -> ExitCode {
        self.output.diagnostic(&fatal_message(fatal));
        telemetry::fatal_exit_code(fatal)
    }

    fn write_line(&mut self, line: &str) {
        if let Some(capture) = self.stderr_capture.last_mut() {
            capture.push(line);
            return;
        }
        self.output.diagnostic(line);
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

    fn redirect_stderr(&mut self, stdout: &Sink, stderr: &Sink) -> bool {
        if *stderr == Sink::Diagnostics {
            return false;
        }
        let mut capture = self.capture_stderr(stderr);
        if stdout == stderr {
            capture.flush = match Destination::resolve(self, stdout, OutputMode::Value) {
                Destination::Terminal
                | Destination::Buffer(..)
                | Destination::Pipe
                | Destination::Capture => Flush::WithStdout {
                    depth: self.captures.len(),
                },
                Destination::Discard | Destination::Diagnostics => Flush::OnClose,
            };
        } else if let Sink::Buffer { .. } = stderr {
            capture.flush = Flush::BeforeNextCommand {
                unterminated: false,
                stage: None,
            };
        }
        self.stderr_capture.push(capture);
        true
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
        self.emit_to(result, &Sink::Value)?;
        self.flush_shared_stderr()
    }

    fn shared_stderr(&self) -> Option<&StderrCapture> {
        let capture = self.stderr_capture.last()?;
        match capture.flush {
            Flush::OnClose | Flush::BeforeNextCommand { .. } => None,
            Flush::WithStdout { depth } => (depth == self.captures.len()).then_some(capture),
        }
    }

    fn flush_shared_stderr(&mut self) -> Result<(), FatalError> {
        if let Some(capture) = self.shared_stderr()
            && !capture.held.is_empty()
        {
            return self.flush_stderr();
        }
        Ok(())
    }

    fn separate_stderr_log(&self) -> Option<&StderrCapture> {
        let capture = self.stderr_capture.last()?;
        match capture.flush {
            Flush::BeforeNextCommand { .. } => Some(capture),
            Flush::OnClose | Flush::WithStdout { .. } => None,
        }
    }

    fn flush_before_command(&mut self) -> Result<(), FatalError> {
        if let Some(capture) = self.separate_stderr_log()
            && (!capture.held.is_empty() || capture.omitted.bytes != 0)
        {
            return self.flush_stderr();
        }
        Ok(())
    }

    fn flush_stderr(&mut self) -> Result<(), FatalError> {
        if let Some(capture) = self.stderr_capture.last_mut() {
            let output = StageOut::at(capture.destination.clone());
            let log = match &capture.destination {
                Destination::Buffer(name, _) => self.buffers.get(name),
                Destination::Terminal
                | Destination::Diagnostics
                | Destination::Pipe
                | Destination::Discard
                | Destination::Capture => None,
            };
            let bytes = capture.take(log);
            output.merged(self, bytes)?;
        }
        Ok(())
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
                self.flush_shared_stderr()?;
                Ok(status)
            }
            CommandFailure::Fatal(fatal) => Err(fatal),
        }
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

    fn separators(&self) -> Option<&str> {
        self.binding("IFS").and_then(|binding| binding.stored(0))
    }

    fn assign(&mut self, name: &str, text: String) -> Result<(), LimitExceeded> {
        self.with_binding(name, |budget, slot| set_bare(budget, slot, text))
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
            self.append(name, value)
        } else {
            Ok(self.assign(name, value)?)
        }
    }

    fn with_binding<E: From<LimitExceeded>>(
        &mut self,
        name: &str,
        change: impl FnOnce(&mut Budget, &mut Option<Binding>) -> Result<(), E>,
    ) -> Result<(), E> {
        let budget = &mut self.budget;
        let frames = self.frames.iter_mut().rev();
        let local = frames
            .map(|frame| &mut frame.locals)
            .find_map(|locals| locals.get_mut(name));
        if let Some(slot) = local {
            return change(budget, slot);
        }
        self.with_global(name, change)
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
        let value = match self.selected(&assignment.name, None)? {
            Some(current) if appends => [&*current, &value].concat(),
            Some(_) | None => value,
        };
        Ok(self.assign_prefix(&assignment.name, value, restore)?)
    }

    fn append(&mut self, name: &str, text: String) -> Result<(), CommandFailure> {
        self.with_binding(name, |budget, slot| append_bare(budget, slot, text))
    }

    fn assign_prefix(
        &mut self,
        name: &str,
        value: String,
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

    fn positional(&self) -> &[Value] {
        self.frames
            .iter()
            .rev()
            .find_map(|frame| frame.positional.as_deref())
            .unwrap_or_default()
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn execute_program(&mut self, program: &Program) -> Result<Flow, FatalError> {
        for statement in &program.statements {
            match self.execute_statement(statement)? {
                Flow::Normal => {}
                other => return Ok(other),
            }
        }
        Ok(Flow::Normal)
    }

    fn execute_statement(&mut self, statement: &Statement) -> Result<Flow, FatalError> {
        self.budget.charge_step()?;
        self.status_origin = StatusOrigin::Checked;
        self.failures.previous = self.failures.current.take();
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
            Statement::Arithmetic(expression) => {
                self.last_status = match self.evaluate_arithmetic(expression) {
                    Ok(value) if value.is_truthy() => ExitCode::SUCCESS,
                    Ok(_) => ExitCode::FAILURE,
                    Err(failure) => self.absorb(failure)?,
                };
                Ok(Flow::Normal)
            }
            Statement::Function(definition) => {
                self.function_names.insert(definition.name.clone());
                let function = Function {
                    script: Arc::clone(&self.script),
                    body: Arc::clone(&definition.body),
                };
                self.functions.insert(definition.name.clone(), function);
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
            self.failures.tested();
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
        let subject = match self.expand_quoted(&statement.subject.parts) {
            Ok(subject) => subject,
            Err(failure) => {
                let status = self.absorb(failure)?;
                self.last_status = status;
                return Ok(Flow::Normal);
            }
        };

        for clause in &statement.clauses {
            for pattern in &clause.patterns {
                self.budget.charge_step()?;
                let matched = self
                    .expand_pattern(pattern, PatternFields::First)
                    .and_then(|expanded| expanded.matches(&subject, &self.budget));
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
            self.assign(&statement.variable, item)?;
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
        let mut body_status = (ExitCode::SUCCESS, StatusOrigin::Checked, None);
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
            self.failures.tested();
            let satisfied = if statement.until {
                status != ExitCode::SUCCESS
            } else {
                status == ExitCode::SUCCESS
            };
            if !satisfied {
                (self.last_status, self.status_origin, self.failures.current) = body_status;
                return Ok(Flow::Normal);
            }

            match self.execute_program(&statement.body)? {
                Flow::Normal => {}
                Flow::Break(level) => return Ok(unwind_break(level)),
                Flow::Continue(level) => {
                    if level > 1 {
                        return Ok(Flow::Continue(level - 1));
                    }
                }
                terminal => return Ok(terminal),
            }
            body_status = (
                self.last_status,
                self.status_origin,
                self.failures.current.take(),
            );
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
            self.failures.tested();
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
        let mut escaped = false;
        let mut terminated = false;
        loop {
            self.budget.charge_step()?;
            let line = match piped.as_mut().or_else(|| self.stdin.last_mut()) {
                Some(reader) => reader.read_line(self.budget.tree())?,
                None => None,
            };
            let Some(line) = line else { break };
            let line = std::str::from_utf8(&line).map_err(|_not_utf8| {
                CommandFailure::failed("read: input is not valid UTF-8 text")
            })?;
            for character in line.chars() {
                if escaped {
                    escaped = false;
                    if character == '\n' {
                        continue;
                    }
                    protected.push(text.len()..text.len() + character.len_utf8());
                    text.push(character);
                } else if !raw && character == '\\' {
                    escaped = true;
                } else if character == '\n' {
                    terminated = true;
                } else {
                    text.push(character);
                }
            }
            if terminated || !line.ends_with('\n') {
                break;
            }
        }
        if names.is_empty() {
            self.assign("REPLY", text)?;
        } else {
            let ifs = self.ifs();
            let fields = ifs.read_fields(&text, &protected, names.len(), &mut self.budget)?;
            for (index, name) in names.iter().enumerate() {
                self.assign(name, fields.get(&text, index)?.to_owned())?;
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
                    "set: `--` sets positional parameters, which this shell takes only from the \
                     arguments of a function or a saved script",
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

    fn record_pipe_statuses(&mut self, stages: Vec<(ExitCode, Option<Completion>)>) {
        let binding = Binding::Indexed(
            stages
                .into_iter()
                .map(|(stage, _)| stage.to_string())
                .collect(),
        );
        Arc::make_mut(&mut self.globals).insert("PIPESTATUS".to_owned(), binding);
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

    fn begin_pipeline(&mut self) -> Result<(), FatalError> {
        self.budget.charge_step()?;
        self.flush_before_command()
    }

    fn stage_stderr(&self) -> StderrCapture {
        let mut capture = self.capture_stderr(&Sink::Diagnostics);
        if let Some(parent) = self.stderr_capture.last()
            && let Flush::BeforeNextCommand { unterminated, .. } = parent.flush
            && let Destination::Buffer(name, _) = &parent.destination
        {
            let stage = self
                .buffers
                .get(name)
                .filter(|log| log.omitted.bytes == 0)
                .map(|log| StageLog {
                    base: LogBase::Inherited(log.prefix.len()),
                    diagnostics: Vec::new(),
                });
            capture.flush = Flush::BeforeNextCommand {
                unterminated,
                stage,
            };
            capture.hold = parent.remaining();
            capture.notice_bytes = parent.notice_bytes;
        }
        capture
    }

    fn defer_pipeline_stderr(&mut self) -> bool {
        if self.shared_stderr().is_some() {
            return false;
        }
        self.stderr_capture.push(self.stage_stderr());
        true
    }

    fn take_stage_stderr(&mut self) -> Option<StderrCapture> {
        let mut capture = self.stderr_capture.pop()?;
        if let Flush::BeforeNextCommand { stage, .. } = &mut capture.flush
            && let Some(writes) = stage.take()
            && let Destination::Buffer(name, _) = &capture.destination
            && let Some(Written {
                change: Change::Appended | Change::Replaced,
                by: Writer::Command,
            }) = self.jobs.written.get(name)
            && let Some(log) = Arc::make_mut(&mut self.buffers).get_mut(name)
            && let Some(writes) = writes.record(log, capture.held.len())
        {
            let mut flushed = log.prefix.split_off(writes.start());
            flushed.append(&mut capture.held);
            capture.held = flushed;
            *stage = Some(writes);
            log.omitted.append(capture.omitted);
            capture.omitted = std::mem::take(&mut log.omitted);
            self.jobs.written.restore(name, None);
        }
        Some(capture)
    }

    fn execute_pipeline(
        &mut self,
        pipeline: &Pipeline,
    ) -> Result<(ExitCode, Option<Flow>), FatalError> {
        self.begin_pipeline()?;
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
            let defer_stderr = !producers.is_empty() && self.defer_pipeline_stderr();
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
            if let Some(span) = &compound_span {
                record_command_outcome(span, &executed, None);
            }
            drop(_entered_compound);
            let mut diagnostics = defer_stderr.then(|| self.take_stage_stderr()).flatten();
            let outcomes = self.join_stages(running, &mut diagnostics);
            (outcomes, diagnostics, executed, last_trace)
        });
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
                    self.output.join_markers(outcome.markers);
                    self.adopt_jobs(outcome.targets);
                    self.join_stage_stderr(outcome.diagnostics);
                    if index == 0
                        && let (Some(slot), Some(reader)) =
                            (self.stdin.last_mut(), outcome.enclosing)
                    {
                        *slot = reader;
                    }
                    match outcome.status {
                        Ok(status) => stages.push((status, outcome.failures.current)),
                        Err(error) => {
                            fatal = Some(error.after(fatal.take()));
                            stages.push((ExitCode::FAILURE, None));
                        }
                    }
                    let pending = fatal.as_ref().or(executed.as_ref().err());
                    let landed = self.land_stage(outcome.forwarded, outcome.files, pending);
                    let failure = landing_failure(pending, landed);
                    fatal = fatal.or(failure);
                }
                Err(StageFailure::Refused(message)) => {
                    self.write_line(&message);
                    stages.push((ExitCode::FAILURE, None));
                }
            }
        }
        let executed = match executed {
            Err(last) => Err(last.after(fatal)),
            Ok(executed) => fatal.map_or(Ok(executed), Err),
        };
        let collected = deferred.map_or(Ok(()), |ready| {
            self.collect_waited(ready, executed.as_ref().err())
        });
        self.jobs.last_command_wrote = WrittenFiles::default();
        let executed = landing_failure(executed.as_ref().err(), collected).map_or(executed, Err);
        self.join_stage_stderr(diagnostics);
        let last = match executed? {
            Executed::Flow(flow) => return Ok((self.last_status, Some(flow))),
            Executed::Result(result) => result,
        };
        stages.push((last.status, self.failures.current));

        let mut status = last.status;
        if self.options.pipefail
            && let Some(failed) = stages
                .iter()
                .rev()
                .find(|(stage, _)| *stage != ExitCode::SUCCESS)
        {
            (status, self.failures.current) = *failed;
        }
        self.record_pipe_statuses(stages);
        if pipeline.negated {
            self.failures.tested();
            status = invert(status);
        }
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

    fn join_stage_stderr(&mut self, diagnostics: Option<StderrCapture>) {
        let Some(capture) = diagnostics else {
            return;
        };
        if let Some(parent) = self.stderr_capture.last_mut()
            && let Flush::BeforeNextCommand { stage, .. } = capture.flush
        {
            if let Some(writes) = stage
                && let Destination::Buffer(name, _) = &capture.destination
            {
                let log = Arc::make_mut(&mut self.buffers)
                    .entry(name.clone())
                    .or_default();
                let change = writes.join(parent, log, &capture.held, capture.notice_bytes);
                self.jobs.written.mark_command(name, change);
            } else {
                parent.join_diagnostics(&capture.held, capture.notice_bytes);
            }
            parent.omitted.append(capture.omitted);
        } else {
            capture
                .finish()
                .write(&mut self.stderr_capture, &mut self.output);
        }
    }

    fn land_stage(
        &mut self,
        forwarded: Vec<crate::job::Waited>,
        files: Files,
        pending: Option<&FatalError>,
    ) -> Result<(), FatalError> {
        self.collect_waited(forwarded, pending)?;
        self.keep_files(files, None);
        Ok(())
    }

    fn join_stages(
        &mut self,
        running: Vec<Stage<'_>>,
        last: &mut Option<StderrCapture>,
    ) -> Vec<Result<StageOutcome, StageFailure>> {
        let mut outcomes = running.into_iter().map(Stage::join).collect::<Vec<_>>();
        for outcome in outcomes.iter_mut().flatten() {
            self.stopped_calls.append(&mut outcome.stopped_calls);
            self.failures.join(&mut outcome.failures);
            self.counters.join(&outcome.counters);
        }
        let mut erased: Option<&mut Spent> = None;
        for diagnostics in outcomes
            .iter_mut()
            .flatten()
            .map(|outcome| &mut outcome.diagnostics)
            .chain(std::iter::once(last))
            .rev()
        {
            if let Some(spent) = &mut erased {
                if let Some(earlier) = diagnostics.take() {
                    spent.add(earlier.spent);
                }
            } else if let Some(capture) = diagnostics
                && let Flush::BeforeNextCommand {
                    stage: Some(writes),
                    ..
                } = &mut capture.flush
                && let LogBase::Replaced(spent) = &mut writes.base
            {
                erased = Some(spent);
            }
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
        let mut stage = self.snapshot(writer);
        for capture in &mut stage.stderr_capture {
            if capture.destination == Destination::Pipe {
                capture.destination = Destination::Diagnostics;
            }
        }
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
                    if let Some(span) = &compound_span {
                        record_command_outcome(span, &executed, None);
                    }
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
                let status = status.and_then(|status| stage.wait_for_writers().map(|()| status));
                let mut targets = std::mem::take(&mut stage.jobs.targets);
                if let Err(FatalError::Limit(_)) = &status {
                    stage.collect_finished_jobs(targets.extract_if(.., |_, job| {
                        job.output
                            .as_ref()
                            .is_some_and(JobDestinations::writes_pipe)
                    }));
                }
                if let Some(writer) = stage.stdout.take()
                    && let Err(FatalError::Limit(limit @ LimitExceeded::CapabilityCalls { .. })) =
                        status
                    && stage.budget.gateway().is_some()
                {
                    writer.fail_if_empty(limit);
                }
                let enclosing = if inherited { stage.stdin.pop() } else { None };
                let diagnostics = stage.take_stage_stderr();
                targets.retain(|_, target| {
                    if let Some(output) = &mut target.output {
                        output.each_mut(Destination::close_pipe);
                        true
                    } else {
                        false
                    }
                });
                stage.jobs.written.drop_files_of_jobs();
                StageOutcome {
                    markers: stage.output.take_markers(),
                    files: stage.take_written(),
                    forwarded: stage.jobs.forwarded.unwrap_or_default(),
                    targets,
                    status,
                    diagnostics,
                    stopped_calls: stage.stopped_calls,
                    failures: stage.failures,
                    counters: stage.counters,
                    enclosing,
                }
            })
        });
        match spawned {
            Ok(handle) => Stage::Running(handle),
            Err(error) => Stage::unstarted(position.index, &error),
        }
    }

    fn provider_reads_script_stdin(&self) -> bool {
        self.script_stdin && self.stdin.len() == 1
    }

    fn snapshot(&mut self, writer: PipeWriter<StageObservation>) -> Evaluator<'a> {
        Evaluator {
            script: Arc::clone(&self.script),
            invoker: self.invoker,
            budget: self.budget.fork(),
            nesting: self.nesting.fork(),
            limits: self.limits,
            output: OutputBuffer::new(&self.limits),
            globals: Arc::clone(&self.globals),
            frames: self.frames.clone(),
            functions: self.functions.clone(),
            function_names: self.function_names.clone(),
            buffers: Arc::clone(&self.buffers),
            captures: Vec::new(),
            active_buffer: None,
            discard_capture_depth: None,
            diagnostics_depth: None,
            options: self.options,
            testing_status: self.testing_status,
            loop_depth: 0,
            status_origin: StatusOrigin::Checked,
            script_stdin: false,
            stdin: Vec::new(),
            stdout: Some(writer),
            reader_gone: false,
            stdout_redirected: false,
            stderr_capture: vec![self.stage_stderr()],
            counters: telemetry::ScriptCounters::default(),
            last_status: self.last_status,
            last_substitution_status: (ExitCode::SUCCESS, None),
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
            failures: Default::default(),
        }
    }

    fn scope(&self) -> JobScope {
        JobScope {
            functions: self.functions.clone(),
            variables: Variables {
                globals: Arc::clone(&self.globals),
                buffers: Arc::clone(&self.buffers),
                function_names: self.function_names.clone(),
                frames: self.frames.clone(),
                options: self.options,
                last_status: self.last_status,
            },
        }
    }

    fn seed(
        &self,
        background: &Background,
        files: &Arc<ReturnedFiles>,
        completion: &crate::JobCompletion,
        routing: JobRouting,
    ) -> Result<JobSeed, JobRefusal> {
        let JobScope {
            functions,
            variables,
        } = self.scope();
        let mut scripts = Vec::new();
        let mut defined = |script: &Arc<Script>, number: Option<usize>| {
            let number = number?;
            let known = scripts.iter().position(|known| Arc::ptr_eq(known, script));
            let text = known.unwrap_or_else(|| {
                scripts.push(Arc::clone(script));
                scripts.len() - 1
            });
            Some(Definition { text, number })
        };
        let statement = self.script.definitions.job_number(&background.statement);
        let statement = defined(&self.script, statement);
        let functions = functions
            .into_iter()
            .map(|(name, Function { script, body })| {
                let number = script.definitions.function_number(&body);
                Some((name, defined(&script, number)?))
            })
            .collect::<Option<_>>();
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
            part: JobPart {
                routing,
                texts: scripts
                    .iter()
                    .map(|script| Arc::clone(&script.text))
                    .collect(),
                statement,
                functions,
            },
            variables,
            files: Arc::downgrade(files),
            tree: self.budget.tree().clone(),
        })
    }

    fn start_job(&mut self, background: &Background) -> Result<ExitCode, FatalError> {
        self.flush_before_command()?;
        let local = Arc::clone(&self.jobs.local);
        let control = self.invoker.job_control().unwrap_or(local.as_ref());
        let files = Arc::default();
        let completion = crate::JobCompletion::default();
        let output = self.job_destinations(&background.statement);
        let routing = output.routing();
        let started = self
            .seed(background, &files, &completion, routing)
            .and_then(|seed| control.start(seed))
            .map(|id| (id, None))
            .or_else(|error| {
                let reason = error.foreground_reason().ok_or(error)?;
                self.write_line(&format!("{reason}, so this job runs in the foreground"));
                self.nested(|evaluator| {
                    evaluator.run_foreground(control, background, &files, &completion, routing)
                })
            });
        Ok(match started {
            Ok((id, limit)) => {
                self.write_line(&format!("[{id}]"));
                self.jobs.targets.insert(
                    id,
                    Started {
                        text: Arc::clone(&background.text),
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
        &mut self,
        control: &dyn crate::JobControl,
        background: &Background,
        files: &ReturnedFiles,
        completion: &crate::JobCompletion,
        routing: JobRouting,
    ) -> Result<(JobId, Option<LimitExceeded>), JobRefusal> {
        let job = JobCopy {
            routing,
            script: Arc::clone(&self.script),
            statement: Arc::clone(&background.statement),
            scope: self.scope(),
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
        let exit = ran.end.exit;
        self.failures.foreground(ran.end.failed_commands.own);
        let result = crate::JobResult {
            failed_commands: ran.end.failed_commands.continued,
            subagents: ran.subagents,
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
                    | LimitExceeded::ShellThreads { .. },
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

    fn wait_for_jobs(&mut self, arguments: &[String]) -> Result<Executed, FatalError> {
        let executed =
            self.run_simple_builtin(builtins::jobs::wait, arguments, StageInput::Inherited);
        let cut_off = std::mem::take(&mut self.jobs.cut_off);
        if executed.is_err() {
            for id in cut_off {
                let text = self.jobs.targets.get(&id).map(|job| &*job.text);
                self.stopped_calls.push(crate::job::cut_off(id, text));
            }
        }
        let ready = std::mem::take(&mut self.jobs.ready);
        self.collect_waited(ready, executed.as_ref().err())?;
        executed
    }

    fn adopt_jobs(&mut self, jobs: BTreeMap<JobId, Started>) {
        for (id, mut job) in jobs {
            if let Some(output) = &mut job.output {
                output.each_mut(|destination| {
                    if *destination == Destination::Diagnostics {
                        *destination = Destination::for_job(self, &Sink::Diagnostics);
                    }
                });
            }
            self.jobs.targets.insert(id, job);
        }
    }

    fn job_destinations(&self, statement: &Statement) -> JobDestinations {
        let stdout = Destination::for_job(self, &Sink::Value);
        let stderr = Destination::for_job(self, &Sink::Diagnostics);
        if self.stdout.is_none() && self.jobs.at_join.is_none() {
            if self.jobs.routing == JobRouting::Combined {
                return JobDestinations::Combined(stdout);
            }
        } else if stdout.reaches_a_pipe() || stderr.reaches_a_pipe() {
            let held = held_streams(statement);
            if !held.contains(&Sink::Value) {
                if !held.contains(&Sink::Diagnostics) && stderr.reaches_a_pipe() {
                    return JobDestinations::Combined(Destination::Terminal);
                }
                return JobDestinations::Combined(stderr);
            }
            if !held.contains(&Sink::Diagnostics) && stderr.reaches_a_pipe() && stdout != stderr {
                return JobDestinations::Combined(stdout);
            }
        }
        if let (Destination::Buffer(out, _), Destination::Buffer(err, _)) = (&stdout, &stderr)
            && out == err
        {
            return JobDestinations::Combined(stdout);
        }
        if stdout == stderr {
            JobDestinations::Combined(stdout)
        } else {
            JobDestinations::Separate { stdout, stderr }
        }
    }

    fn wait_for_writers(&mut self) -> Result<(), FatalError> {
        let writers: Vec<_> = self
            .jobs
            .targets
            .iter()
            .filter(|(_, job)| {
                job.output
                    .as_ref()
                    .is_some_and(JobDestinations::writes_pipe)
            })
            .map(|(id, _)| id.to_string())
            .collect();
        if !writers.is_empty() {
            let stage = self.failures.current;
            self.wait_for_jobs(&writers)?;
            self.failures.current = stage;
        }
        Ok(())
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
            {
                self.failures.read(id, &result);
                if let Err(error) = self.collect_local(id, job.files, output, Some(result)) {
                    tracing::debug!(name: "shell.job.collection_failed", { job.id = %id, ?error }, "shell.job.collection_failed");
                }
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
                    tracing::debug!(name: "shell.job.collection_failed", { job.id = %id, ?error }, "shell.job.collection_failed");
                } else {
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn collect_job(&mut self, (id, collection): crate::job::Waited) -> Result<(), FatalError> {
        if let Collection::Collected { files, terminal } = collection {
            return self.collect_local(
                id,
                files,
                JobDestinations::Combined(Destination::Terminal),
                terminal,
            );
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
            StageOut::at(output).wait_output(self, id, &result)?;
        }
        Ok(())
    }

    fn collect_local(
        &mut self,
        id: JobId,
        files: Arc<ReturnedFiles>,
        output: JobDestinations,
        mut result: Option<Arc<crate::JobResult>>,
    ) -> Result<(), FatalError> {
        let first = self.jobs.printed.insert(id);
        if let Some(forwarded) = &mut self.jobs.forwarded {
            let terminal = if let JobDestinations::Combined(Destination::Terminal) = output {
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
            output.deliver(self, id, &result)?;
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
                let bytes = bytes.into_owned();
                (name, ReturnedFile { written, bytes })
            })
            .collect();
        self.keep_files(files, Some(id));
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

    fn take_written(&mut self) -> Files {
        if self.jobs.written.is_empty() {
            return Files::new();
        }
        let mut buffers = Arc::unwrap_or_clone(std::mem::take(&mut self.buffers));
        std::mem::take(&mut self.jobs.written)
            .into_files()
            .filter_map(|(name, written)| {
                let bytes = buffers.remove(&name)?;
                Some((name, ReturnedFile { written, bytes }))
            })
            .collect()
    }

    fn keep_files(&mut self, files: Files, job: Option<JobId>) {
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
            self.jobs.written.mark(&name, written);
            Arc::make_mut(&mut self.buffers).insert(name, file.bytes);
        }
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
        match command {
            Command::Simple(command) => self.execute_simple_command(command, input),
            Command::Compound {
                statement,
                redirects,
            } => self.nested(|this| this.execute_compound_command(statement, redirects, input)),
        }
    }

    fn execute_compound_command(
        &mut self,
        statement: &Statement,
        redirects: &Redirects,
        input: StageInput,
    ) -> Result<Executed, FatalError> {
        self.status_origin = StatusOrigin::Checked;
        let StageStreams {
            input,
            stdout,
            stderr,
        } = match self.open_redirects(redirects, input) {
            Ok(streams) => streams,
            Err(failure) => return self.failed(failure),
        };
        let capturing = self.redirect_stderr(&stdout, &stderr);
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
                self.route_flow_diagnostics(diagnostics, &stderr)?;
                return Ok(Executed::Flow(flow));
            }
        };

        let mut result = CommandResult::status(status);
        if stderr == Sink::Value {
            merge_diagnostics(&mut result, diagnostics);
        } else {
            self.route_diagnostics(diagnostics, &stderr);
        }
        Ok(Executed::Result(result))
    }

    fn expand_command_argv(&mut self, words: &[Word]) -> Result<Vec<crate::Arg>, CommandFailure> {
        let declares = words
            .first()
            .and_then(Word::as_literal)
            .is_some_and(|name| matches!(name, "local" | "declare"));
        let mut argv = Vec::new();
        for (index, word) in words.iter().enumerate() {
            let assignment = declares
                && index > 0
                && matches!(
                    word.parts.first(),
                    Some(WordPart::Literal(text)) if text.split_once('=').is_some_and(|(name, _)| is_variable_name(name.strip_suffix('+').unwrap_or(name)))
                );
            let expanded = if assignment {
                vec![self.expanded_assignment(word)?]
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

        self.last_substitution_status = (ExitCode::SUCCESS, None);
        let mut argv = match self.expand_command_argv(&command.words) {
            Ok(argv) => argv,
            Err(failure) => {
                return self.failed(failure);
            }
        };

        let declared = command.declared.iter().map(|list| list.name.clone());
        argv.extend(declared.map(crate::Arg::Text));
        let lists = match self.expand_declared(&argv, &command.declared) {
            Ok(lists) => lists,
            Err(failure) => {
                return self.failed(failure);
            }
        };

        let literal_help = argv.len() == command.words.len()
            && matches!(
                command.words.as_slice(),
                [.., Word { parts }] if matches!(parts.as_slice(), [WordPart::Literal(only)] if only == "--help")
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

        let StageStreams {
            input,
            stdout,
            stderr,
        } = match self.open_redirects(&command.redirects, input) {
            Ok(streams) => streams,
            Err(failure) => {
                self.restore_all(restore);
                return self.failed(failure);
            }
        };
        if argv.is_empty() {
            if command.words.is_empty() && command.assignments.is_empty() {
                let copied = self.copy_stdin(input, &stdout);
                return self.completed(copied);
            }
            self.failures.current = substitution_status.1;
            return Ok(Executed::Result(CommandResult::status(
                substitution_status.0,
            )));
        }

        let capturing = self.redirect_stderr(&stdout, &stderr);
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
        // The capture is popped before anything below can return early, or a fatal error would
        // leave it swallowing the rest of the script's diagnostics.
        let diagnostics = capturing
            .then(|| self.stderr_capture.pop())
            .flatten()
            .map(StderrCapture::finish)
            .unwrap_or_default();
        self.restore_all(restore);
        let executed = executed?;
        let Executed::Result(mut result) = executed else {
            self.route_flow_diagnostics(diagnostics, &stderr)?;
            return Ok(executed);
        };

        if let Err(failure) = self.write_declared(lists) {
            return self.failed(failure);
        }
        if stdout != Sink::Value {
            let status = result.status;
            self.emit_to(result, &stdout)?;
            result = CommandResult::status(status);
        }
        if stderr == Sink::Value {
            merge_diagnostics(&mut result, diagnostics);
        } else {
            self.route_diagnostics(diagnostics, &stderr);
        }
        Ok(Executed::Result(result))
    }

    fn expand_redirect_name(
        &mut self,
        word: &Word,
        wrong_count: &str,
    ) -> Result<String, CommandFailure> {
        let Ok([name]) = <[String; 1]>::try_from(self.expand_word(word)?) else {
            return Err(CommandFailure::usage(wrong_count));
        };
        if name.is_empty() {
            return Err(CommandFailure::failed(
                "dekopon-shell: empty redirection name, supply a nonempty file or buffer name",
            ));
        }
        Ok(name)
    }

    fn open_redirects(
        &mut self,
        redirects: &Redirects,
        input: StageInput,
    ) -> Result<StageStreams, CommandFailure> {
        let input = match &redirects.input {
            None => input,
            Some(InputRedirect::HereDoc(document)) => match document.body() {
                Some(body) => StageInput::bytes(self.expand_quoted(&body.parts)?.into_bytes()),
                None => input,
            },
            Some(InputRedirect::File(word)) => {
                let name = self.expand_redirect_name(
                    word,
                    "dekopon-shell: `<` needs exactly one file or buffer name; quote the name",
                )?;
                self.file_input(&name).map_err(|error| match error {
                    CommandFailure::Status { message, .. } => {
                        CommandFailure::failed(format!("`< {name}` did not run: {message}"))
                    }
                    CommandFailure::Fatal(fatal) => CommandFailure::Fatal(fatal),
                })?
            }
        };
        let mut before = BTreeMap::new();
        let (stdout, stderr) =
            follow_redirects(&redirects.output, Sink::Value, |target, append| {
                self.open_output(target, append, &mut before)
            })
            .inspect_err(|_| {
                for (name, previous) in std::mem::take(&mut before) {
                    self.jobs.written.restore(&name, previous.written);
                    let buffers = Arc::make_mut(&mut self.buffers);
                    if let Some(bytes) = previous.bytes {
                        buffers.insert(name, bytes);
                    } else {
                        buffers.remove(&name);
                    }
                }
            })?;
        for capture in self.stderr_capture.iter_mut().rev() {
            if before.is_empty() {
                break;
            }
            if let Flush::BeforeNextCommand { stage: Some(_), .. } = capture.flush
                && let Destination::Buffer(name, _) = &capture.destination
                && before
                    .remove(name)
                    .is_some_and(|previous| previous.bytes.is_some())
            {
                capture.replace_log(Spent::default());
            }
        }
        Ok(StageStreams {
            input,
            stdout,
            stderr,
        })
    }

    fn open_output(
        &mut self,
        target: &Word,
        append: bool,
        before: &mut BTreeMap<String, BeforeRedirect>,
    ) -> Result<Sink, CommandFailure> {
        let name = self.expand_redirect_name(
            target,
            "dekopon-shell: a redirection target must expand to exactly one buffer name",
        )?;
        let sink = Sink::named(name, append);
        if let Sink::Buffer { name, .. } = &sink {
            let (change, bytes) = if append {
                if self.buffers.contains_key(name) {
                    return Ok(sink);
                }
                (Change::Created, self.file_to_append(name)?)
            } else {
                (Change::Replaced, CapturedBytes::default())
            };
            let previous = Arc::make_mut(&mut self.buffers).insert(name.clone(), bytes);
            before
                .entry(name.clone())
                .or_insert_with(|| BeforeRedirect {
                    bytes: previous,
                    written: self.jobs.written.get(name),
                });
            self.jobs.written.mark_command(name, change);
        }
        Ok(sink)
    }

    fn route_flow_diagnostics(
        &mut self,
        diagnostics: CapturedBytes,
        stderr: &Sink,
    ) -> Result<(), FatalError> {
        if *stderr != Sink::Value || diagnostics.is_empty() {
            self.route_diagnostics(diagnostics, stderr);
            return Ok(());
        }
        let mut result = CommandResult::status(ExitCode::SUCCESS);
        merge_diagnostics(&mut result, diagnostics);
        self.emit(result)?;
        Ok(())
    }

    fn route_diagnostics(&mut self, diagnostics: CapturedBytes, sink: &Sink) {
        if diagnostics.is_empty() {
            return;
        }
        match sink {
            Sink::Discard => {}
            Sink::Diagnostics | Sink::Value => {
                diagnostics.write(&mut self.stderr_capture, &mut self.output);
            }
            Sink::Buffer { name, .. } => self.append_buffer(name, diagnostics),
        }
    }

    fn restore_all(&mut self, restore: Option<usize>) {
        if let Some(depth) = restore {
            self.frames.truncate(depth);
        }
    }

    fn flush_buffer_diagnostics(&mut self, name: &str) {
        for index in 0..self.stderr_capture.len() {
            let capture = &mut self.stderr_capture[index];
            if let Destination::Buffer(target, _) = &capture.destination
                && target == name
            {
                let pending = capture.take(self.buffers.get(name));
                self.append_buffer(name, pending);
            }
        }
    }

    fn append_buffer(&mut self, name: &str, bytes: CapturedBytes) {
        if bytes.is_empty() {
            return;
        }
        let buffer = Arc::make_mut(&mut self.buffers)
            .entry(name.to_owned())
            .or_default();
        if buffer.is_empty() {
            *buffer = bytes;
        } else {
            buffer.append(&bytes.prefix, bytes.omitted);
        }
        self.jobs.written.mark_command(name, Change::Appended);
    }

    fn run_argv(
        &mut self,
        argv: &mut [crate::Arg],
        input: StageInput,
        literal_help: bool,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        self.failures.current = None;
        let mut words = argv;
        let mut functions = &self.function_names;
        let no_functions = BTreeSet::new();
        let (command, resolution, typed_arguments) = loop {
            let Some((word, rest)) = words.split_first_mut() else {
                return Ok(Executed::Result(CommandResult::status(ExitCode::SUCCESS)));
            };
            let command = word.to_string();
            if ControlWord::lookup(&command).is_some() {
                break (command, None, rest);
            }
            let resolution = builtins::resolve(&command, functions, self.invoker);
            if let Resolution::Builtin(Builtin::Command) = resolution {
                words = match rest.first() {
                    None => break (command, Some(resolution), rest),
                    Some(crate::Arg::Text(end)) if end == "--" => &mut rest[1..],
                    Some(crate::Arg::Text(flag)) if flag.starts_with('-') && flag != "-" => {
                        break (command, Some(resolution), rest);
                    }
                    _ => rest,
                };
                functions = &no_functions;
                continue;
            }
            break (command, Some(resolution), rest);
        };
        let command = command.as_str();
        let kind = resolution
            .as_ref()
            .map_or(CommandKind::Control, CommandKind::of);
        let literal_help = literal_help && typed_arguments.len() == 1;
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
        record_command_outcome(&span, &executed, Some(&mut self.counters));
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
            ParsedStream::Tr(_)
            | ParsedStream::Lines(_)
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
            parsed @ (ParsedStream::Tr(_)
            | ParsedStream::Base64(_)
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

    fn numbered(
        &mut self,
        command: &str,
        mut numbers: builtins::text::nl::LineNumbers,
        names: &[&str],
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let mut output = StageOut::new(self, stdout_sink, OutputMode::Lines);
        let names = if names.is_empty() { &["-"] } else { names };
        let outcome = self
            .each_file(command, names, input, |evaluator, file, input| {
                let parsed = ParsedStream::Number(&mut numbers);
                evaluator.run_one_of(command, file, parsed, input, &mut output)?;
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
            TextInput::Stream(input) => {
                use builtins::awk::StageReader;
                let mut budget = self.budget.fork();
                let (stdin, mut target) = WriteTarget::split(self);
                let input = match input {
                    StageInput::Piped(reader) => StageReader::Ready(reader),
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
            return Ok(TextInput::Stream(input));
        };
        self.named_input(command, name)
    }

    fn named_input<'n>(
        &self,
        command: &str,
        name: &'n str,
    ) -> Result<TextInput<'n>, CommandFailure> {
        check_buffer_operand(command, name)?;
        if name == DEV_NULL {
            return Ok(TextInput::Stream(StageInput::Piped(PipeReader::default())));
        }
        let Some(bytes) = self.buffers.get(name) else {
            return Ok(TextInput::File(name));
        };
        bytes.require_complete().map_err(CommandFailure::Fatal)?;
        Ok(TextInput::Stream(StageInput::bytes(bytes.prefix.clone())))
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

    fn append_named_buffer(&mut self, source: &str, destination: &str) {
        let length = self
            .buffers
            .get(source)
            .map_or(0, |buffer| buffer.prefix.len());
        let buffers = Arc::make_mut(&mut self.buffers);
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
            failures: &mut self.failures,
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
            return Ok(Executed::Result(CommandResult::missing()));
        };

        let lookup = match resolution {
            Resolution::Rejected(reason) => return Err(FatalError::Unsupported(reason.to_owned())),
            Resolution::Function => {
                return self.call_function(command, arguments, input, stdout_sink);
            }
            Resolution::Builtin(builtin) => {
                return builtin.run(
                    self,
                    arguments,
                    input,
                    if literal_help {
                        BuiltinMode::Help
                    } else {
                        BuiltinMode::Run
                    },
                    stdout_sink,
                );
            }
            Resolution::ProviderCommand => Lookup::Found,
            Resolution::NotFound => {
                if let Some(path) = command.strip_prefix("./") {
                    return self.failed(CommandFailure::Status {
                        message: format!(
                            "dekopon-shell: {command}: a file isn't run by its path; run it as `bash {path}`"
                        ),
                        status: ExitCode::DENIED,
                    });
                }
                Lookup::Missing
            }
        };
        let outcome = self.run_provider(command, typed_arguments, lookup, input, stdout_sink);
        self.completed(outcome)
    }

    fn run_provider(
        &mut self,
        word: &str,
        arguments: &[crate::Arg],
        lookup: Lookup,
        input: StageInput,
        sink: &Sink,
    ) -> Result<CommandResult, CommandFailure> {
        self.budget.check_deadline()?;
        let call = crate::RunCall {
            word: word.to_owned(),
            argv: arguments.to_vec(),
        };
        let mut capability = word.to_owned();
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
        let budget = self.budget.fork();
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
                    span.in_scope(|| budget.run(invoker, call, streams))
                })
            })?;
            let feeder = feed.map(|((mut reader, socket, inherited), permit)| {
                let (feeder_budget, finished) = (&budget, &finished);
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
            Ok((Ok(result), copied, fed)) => (result, copied, fed),
            Ok((Err(limit), _, fed)) => {
                fed.abandon();
                return Err(limit.into());
            }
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
        let (result, lookup) = match result {
            crate::RunResult::Invoked {
                capability: reported,
                result,
                ..
            } => {
                capability = reported;
                (result, Lookup::Found)
            }
            crate::RunResult::Uncertain(result) => (result, Lookup::Found),
            crate::RunResult::Returned(result) => {
                self.budget.refund_capability_call();
                (result, lookup)
            }
            crate::RunResult::NotRun(result) => {
                self.budget.refund_capability_call();
                (result, Lookup::Missing)
            }
        };
        if let Some(limit) = stopped {
            fed.abandon();
            return Err(limit.into());
        }
        if let (Some(slot), Some(reader)) = (self.stdin.last_mut(), fed.settle(&capability)?) {
            *slot = reader;
        }
        self.finish_provider(word, &capability, result, lookup, copied?)
    }

    fn finish_provider(
        &mut self,
        word: &str,
        capability: &str,
        result: CapabilityCallResult,
        lookup: Lookup,
        mut copied: CommandResult,
    ) -> Result<CommandResult, CommandFailure> {
        let status = ExitCode::from(&result);
        match result {
            CapabilityCallResult::Succeeded => {}
            CapabilityCallResult::SucceededWithStderr(stderr)
            | CapabilityCallResult::Exited { stderr, .. } => {
                telemetry::record_error(&tracing::Span::current(), status, &stderr);
                if status == ExitCode::NOT_FOUND {
                    copied.lookup = lookup;
                } else if status != ExitCode::SUCCESS
                    && status.get() != file_operand::READER_GONE
                    && !stderr.is_empty()
                {
                    self.failures.record(word, status);
                }
                for line in stderr.lines() {
                    self.write_line(line);
                }
            }
            CapabilityCallResult::NotFound => {
                self.write_line(&ended_call(capability, &result));
                return Ok(CommandResult::missing());
            }
            CapabilityCallResult::Unanswered { .. }
            | CapabilityCallResult::Denied { .. }
            | CapabilityCallResult::Failed { .. } => {
                self.failures.record(word, status);
                let message = ended_call(capability, &result);
                telemetry::record_error(&tracing::Span::current(), status, &message);
                return Err(CommandFailure::Status { message, status });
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
                if !self.frames.iter().any(|frame| match &frame.kind {
                    FrameKind::Function | FrameKind::Sourced => true,
                    FrameKind::Prefix | FrameKind::Program { .. } => false,
                }) {
                    self.write_line(
                        "dekopon-shell: return: only valid inside a function or a file run with `source`",
                    );
                    return Ok(Some(Executed::Result(CommandResult::status(
                        ExitCode::SYNTAX,
                    ))));
                }
                if arguments.is_empty() {
                    self.failures.current = self.failures.previous;
                }
                let status = match parse_status(command, arguments, self.last_status) {
                    Ok(status) => status,
                    Err(failure) => return self.failed(failure).map(Some),
                };
                Executed::Flow(Flow::Return(status))
            }
            ControlWord::Exit => {
                if arguments.is_empty() {
                    self.failures.current = self.failures.previous;
                }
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
                if !self.in_function() {
                    self.write_line("dekopon-shell: local: only valid inside a function");
                    return Ok(Some(Executed::Result(CommandResult::status(
                        ExitCode::SYNTAX,
                    ))));
                }
                let result = self.run_declare(command, arguments);
                self.completed(result)?
            }
            ControlWord::Declare => {
                let result = self.run_declare(command, arguments);
                self.completed(result)?
            }
            ControlWord::Shift => {
                let mut frames = self.frames.iter_mut().rev();
                let Some(positional) = frames.find_map(|frame| frame.positional.as_mut()) else {
                    self.write_line(
                        "dekopon-shell: shift: only valid inside a function or a file run with arguments",
                    );
                    return Ok(Some(Executed::Result(CommandResult::status(
                        ExitCode::SYNTAX,
                    ))));
                };
                let count = match parse_shift_count(arguments) {
                    Ok(count) => count,
                    Err(failure) => return self.failed(failure).map(Some),
                };
                if count > positional.len() {
                    Executed::Result(CommandResult::status(ExitCode::FAILURE))
                } else {
                    positional.drain(..count);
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
        let Some(Function { script, body }) = self.functions.get(name).cloned() else {
            self.write_line(&crate::command_not_found(name));
            return Ok(Executed::Result(CommandResult::missing()));
        };
        let frame = Frame {
            kind: FrameKind::Function,
            positional: Some(positional(arguments)),
            ..Frame::default()
        };
        let enclosing_loops = std::mem::take(&mut self.loop_depth);
        let flow = self.run_called(frame, (&script, &body), input, stdout_sink);
        self.loop_depth = enclosing_loops;

        let mut result = CommandResult::status(self.last_status);
        Ok(match flow? {
            Flow::Return(status) => {
                result.status = status;
                Executed::Result(result)
            }
            Flow::Exit(status) => Executed::Flow(Flow::Exit(status)),
            Flow::Normal | Flow::Break(_) | Flow::Continue(_) => Executed::Result(result),
        })
    }

    fn run_called(
        &mut self,
        frame: Frame,
        (script, body): (&Arc<Script>, &Program),
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Flow, FatalError> {
        self.budget.charge_step()?;
        let origin = self.status_origin;
        let flow = self.nested(|this| {
            let caller = std::mem::replace(&mut this.script, Arc::clone(script));
            this.frames.push(frame);
            let piped = match input {
                StageInput::Piped(reader) => {
                    this.stdin.push(reader);
                    true
                }
                StageInput::Inherited => false,
            };
            let previous_discard = this.discard_capture_depth;
            let previous_diagnostics = this.diagnostics_depth;
            if *stdout_sink == Sink::Diagnostics {
                this.diagnostics_depth = Some(this.captures.len());
            }
            match stdout_sink {
                Sink::Discard => this.discard_capture_depth = Some(this.captures.len()),
                Sink::Buffer { .. } | Sink::Diagnostics => this.discard_capture_depth = None,
                Sink::Value => {}
            }
            let flow = this.execute_program(body);
            this.discard_capture_depth = previous_discard;
            this.diagnostics_depth = previous_diagnostics;
            if piped {
                this.stdin.pop();
            }
            this.frames.pop();
            this.script = caller;
            flow
        });
        self.status_origin = origin;
        flow
    }

    fn run_xargs(
        &mut self,
        arguments: &[String],
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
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
        let mut failure = None;
        let mut pieces = template.pieces();
        let mut calls_on_line = 0_usize;
        'input: loop {
            let line = match piped.as_mut().or_else(|| self.stdin.last_mut()) {
                Some(reader) => reader.read_line(self.budget.tree())?,
                None => None,
            };
            let ended = line.is_none();
            let bytes = match line {
                Some(line) => {
                    self.budget.charge_step()?;
                    calls_on_line = 0;
                    line
                }
                None => b"\n".to_vec(),
            };
            let Ok(text) = String::from_utf8(bytes) else {
                self.failures.current = None;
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
                        self.failures.current = None;
                        status = self.absorb(failure)?;
                        break 'input;
                    }
                };
                if calls_on_line > 0 {
                    self.budget.charge_step()?;
                }
                calls_on_line += 1;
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
                        let child = (result.lookup, result.status.get());
                        self.emit_to(result, stdout_sink)?;
                        self.flush_shared_stderr()?;
                        match child {
                            (Lookup::Missing, _) => {
                                status = ExitCode::NOT_FOUND;
                                break 'input;
                            }
                            (Lookup::Found, 255) => {
                                status = ExitCode::XargsStopped;
                                break 'input;
                            }
                            (Lookup::Found, 0) => {}
                            (Lookup::Found, _) => {
                                status = ExitCode::from(123);
                                failure = self.failures.current;
                            }
                        }
                        self.failures.current = failure;
                        if self.reader_gone {
                            break 'input;
                        }
                    }
                }
            }
            if ended {
                break;
            }
        }
        Ok(Executed::Result(CommandResult::status(status)))
    }

    fn expanded_assignment(&mut self, word: &Word) -> Result<String, CommandFailure> {
        match word.parts.as_slice() {
            [WordPart::CommandSubstitution(program)] => self.run_substitution(program),
            [WordPart::Parameter(parameter)] => {
                let value = self.parameter_value_with(parameter, ExpansionOutput::Unsplit)?;
                Ok(assigned_text(value))
            }
            _ => self.expand_quoted(&word.parts),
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
                Ok(Value::String(self.run_substitution(program)?))
            }
            _ => Ok(Value::String(joined(self.expand_word_with(word, output)?))),
        }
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
                    self.collect_field_part(part, &mut spans, output, FieldContext::Fields)?;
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
                        if let ExpansionSpan::Text(_, protection @ Protection::Quoted) = span {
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
        let mut fields = Vec::new();
        let mut separated = Boundary::Start;
        for part in &word.parts {
            match part {
                WordPart::Literal(text) | WordPart::SingleQuoted(text) => {
                    append_field(&mut fields, &mut separated, text);
                }
                WordPart::Asset(number) => {
                    let text = number.to_string();
                    append_field(&mut fields, &mut separated, &text);
                }
                WordPart::Arithmetic(expression) => {
                    let text = render_number(self.evaluate_arithmetic(expression)?);
                    append_field(&mut fields, &mut separated, &text);
                }
                WordPart::DoubleQuoted(parts) => {
                    let mut expanded = self
                        .expand_preserved_fields(parts, ExpansionOutput::Unsplit)?
                        .into_iter();
                    if let Some(first) = expanded.next() {
                        append_field(&mut fields, &mut separated, &first);
                    }
                    fields.extend(expanded);
                }
                WordPart::Parameter(parameter) => {
                    let output = match output {
                        PreservedExpansion::Legacy => ExpansionOutput::Legacy,
                        PreservedExpansion::Unsplit => ExpansionOutput::Unsplit,
                    };
                    let value = self.parameter_value_with(parameter, output)?;
                    append_unsplit_value(&mut fields, &mut separated, &value);
                }
                WordPart::CommandSubstitution(program) => {
                    let captured = self.run_substitution(program)?;
                    if captured.is_empty() {
                        continue;
                    }
                    match output {
                        PreservedExpansion::Legacy => {
                            let mut lines = captured.split('\n');
                            if let Some(first) = lines.next() {
                                append_field(&mut fields, &mut separated, first);
                            }
                            fields.extend(lines.map(str::to_owned));
                        }
                        PreservedExpansion::Unsplit => {
                            append_field(&mut fields, &mut separated, &captured);
                        }
                    }
                }
            }
        }
        Ok(fields)
    }

    fn record_text(
        &mut self,
        spans: &mut Vec<ExpansionSpan>,
        text: &str,
        protection: Protection,
    ) -> Result<(), CommandFailure> {
        self.budget.charge_step()?;
        spans.push(ExpansionSpan::Text(text.to_owned(), protection));
        Ok(())
    }

    fn expand_pattern(
        &mut self,
        word: &Word,
        fields: PatternFields,
    ) -> Result<Pattern, CommandFailure> {
        let mut spans = Vec::new();
        for part in &word.parts {
            self.collect_field_part(
                part,
                &mut spans,
                ExpansionOutput::Unsplit,
                FieldContext::CasePattern,
            )?;
        }
        case_pattern::compile(spans, fields, &self.budget)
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
                spans.push(ExpansionSpan::Elements(items.clone(), separator));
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
        let ifs = self.ifs();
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
                Ok(expansion_text(text, output))
            }
            WordPart::SingleQuoted(text) => {
                self.record_text(spans, text, Protection::Quoted)?;
                Ok(expansion_text(text, output))
            }
            WordPart::Asset(number) => {
                let text = number.to_string();
                self.record_text(spans, &text, Protection::Quoted)?;
                Ok(expansion_text(&text, output))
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
                        let mut text = String::new();
                        for span in &spans[start..] {
                            match span {
                                ExpansionSpan::Text(part, _) => text.push_str(part),
                                ExpansionSpan::Boundary(_) => text.push(' '),
                                ExpansionSpan::Elements(_, _) | ExpansionSpan::SplitSpace => {}
                            }
                        }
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
                    spans.push(ExpansionSpan::SplitSpace);
                }
                self.expand_parameter_fields(parameter, spans, context)
            }
            WordPart::CommandSubstitution(program) => {
                let value = Value::String(self.run_substitution(program)?);
                self.record_expanded_value(spans, &value, context)?;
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
                    self.expand_parameter_fields(parameter, spans, context)?;
                }
                WordPart::CommandSubstitution(program) => {
                    let captured = self.run_substitution(program)?;
                    spans.push(ExpansionSpan::Text(captured, Protection::Quoted));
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
                spans.push(if literal_separator {
                    ExpansionSpan::Text(separator, protection)
                } else {
                    ExpansionSpan::Boundary(separator)
                });
            }
            self.record_text(spans, &display(element), protection)?;
        }
        Ok(())
    }

    fn split_spans(&mut self, spans: Vec<ExpansionSpan>) -> Result<Vec<String>, CommandFailure> {
        let force_space = spans.iter().any(|span| match span {
            ExpansionSpan::SplitSpace => true,
            ExpansionSpan::Text(_, _)
            | ExpansionSpan::Elements(_, _)
            | ExpansionSpan::Boundary(_) => false,
        });
        let ifs = if force_space {
            Ifs::new(" ")
        } else {
            self.ifs()
        };
        let split_elements = force_space || !self.ifs_separator().is_empty();
        let mut fields = Vec::new();
        let mut separated = Boundary::Start;
        for span in spans {
            match span {
                ExpansionSpan::Text(text, Protection::Unquoted) => {
                    self.split_text_with(&mut fields, &mut separated, &text, &ifs)?
                }
                ExpansionSpan::Text(text, Protection::EmptyIfs) => {
                    self.split_protected_spaces(&mut fields, &mut separated, &text, &ifs)?;
                }
                ExpansionSpan::Text(text, protection) => {
                    match protection {
                        Protection::Checked => ifs.check_quoted(&text)?,
                        Protection::Quoted | Protection::Unquoted | Protection::EmptyIfs => {}
                    }
                    match separated.accept(Kind::Text) {
                        Action::Append => append(&mut fields, &text),
                        Action::Start => fields.push(text),
                        Action::Empty | Action::Separate => {}
                    }
                }
                ExpansionSpan::Boundary(separator) => {
                    if split_elements {
                        self.split_text_with(&mut fields, &mut separated, &separator, &ifs)?;
                    } else {
                        separated = Boundary::Start;
                    }
                }
                ExpansionSpan::SplitSpace => {}
                ExpansionSpan::Elements(values, separator) => {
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
                append_field(fields, separated, part);
            } else {
                self.split_text_with(fields, separated, part, ifs)?;
            }
            start = end;
        }
        Ok(())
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
            let value = match part {
                WordPart::Literal(literal) => {
                    self.record_split_text(spans, literal)?;
                    expansion_text(literal, ExpansionOutput::Value)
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
                    if let ExpansionSpan::Text(_, protection) = span {
                        *protection = Protection::Checked;
                    }
                }
            }
            if word.parts.len() == 1 {
                return Ok(value);
            }
            push_quoted(&mut text, &value);
        }
        Ok(Value::String(text))
    }

    fn ifs(&self) -> Ifs {
        Ifs::new(self.separators().unwrap_or(DEFAULT_IFS))
    }

    fn ifs_separator(&self) -> String {
        self.separators().map_or_else(
            || " ".to_owned(),
            |text| {
                text.chars()
                    .next()
                    .map_or_else(String::new, |first| first.to_string())
            },
        )
    }

    fn ifs_join(&self, values: &[Value]) -> String {
        let texts = values.iter().map(display).collect::<Vec<_>>();
        texts.join(&self.ifs_separator())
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

    fn expand_quoted(&mut self, parts: &[WordPart]) -> Result<String, CommandFailure> {
        let fields = self.expand_preserved_fields(parts, ExpansionOutput::Unsplit)?;
        Ok(joined(fields))
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn expand_preserved_fields(
        &mut self,
        parts: &[WordPart],
        output: ExpansionOutput,
    ) -> Result<Vec<String>, CommandFailure> {
        let mut fields = vec![String::new()];
        for part in parts {
            match part {
                WordPart::Asset(number) => {
                    append(&mut fields, &number.to_string());
                }
                WordPart::Literal(literal) | WordPart::SingleQuoted(literal) => {
                    append(&mut fields, literal);
                }
                WordPart::DoubleQuoted(inner) => {
                    append(&mut fields, &self.expand_quoted(inner)?);
                }
                WordPart::Arithmetic(expression) => {
                    let number = self.evaluate_arithmetic(expression)?;
                    append(&mut fields, &render_number(number));
                }
                WordPart::Parameter(parameter) if splits_inside_quotes(parameter) => {
                    let value = self.parameter_value_with(parameter, output)?;
                    let elements = match value {
                        Value::Array(items) => items,
                        Value::Null => Vec::new(),
                        scalar => vec![scalar],
                    };
                    let mut elements = elements.iter();
                    let Some(first) = elements.next() else {
                        if parts.len() == 1 {
                            return Ok(Vec::new());
                        }
                        continue;
                    };
                    push_display(last_field(&mut fields), first);
                    fields.extend(elements.map(display));
                }
                WordPart::Parameter(parameter) => {
                    let value = self.parameter_value_with(parameter, output)?;
                    push_quoted(last_field(&mut fields), &value);
                }
                WordPart::CommandSubstitution(program) => {
                    append(&mut fields, &self.run_substitution(program)?);
                }
            }
        }
        Ok(fields)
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
                Value::String(self.ifs_join(&values))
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
            None => {
                let program = self.frames.first().and_then(|frame| match &frame.kind {
                    FrameKind::Program { name } => Some(name.as_str()),
                    FrameKind::Function | FrameKind::Prefix | FrameKind::Sourced => None,
                });
                Some(Value::String(program.unwrap_or("dekopon-shell").to_owned()))
            }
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
        let selection = if split
            .as_ref()
            .is_some_and(|split| split.context == FieldContext::Fields)
        {
            ExpansionOutput::Fields
        } else {
            output
        };
        let edits_items = match modifier {
            Modifier::Strip { .. } | Modifier::Replace { .. } => true,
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
        if self.options.nounset && value == Value::Null && *modifier == Modifier::None {
            return Err(unbound(name));
        }
        let absent = |this: &Self, colon: bool| {
            if colon {
                match &value {
                    Value::Null => true,
                    Value::Array(elements) => {
                        elements.len() <= 1 && this.ifs_join(elements).is_empty()
                    }
                    Value::String(text) => text.is_empty(),
                    Value::Bool(_) | Value::Number(_) | Value::Object(_) => false,
                }
            } else {
                !bound
            }
        };
        let value = match modifier {
            Modifier::None => value,
            Modifier::Default { colon, word } => {
                if absent(self, *colon) {
                    drop(value);
                    self.expand_selected_word(word, split.take(), output)?
                } else {
                    value
                }
            }
            Modifier::Assign { colon, word } => {
                if !absent(self, *colon) {
                    return self.finish_parameter(value, split);
                }
                if index.is_some() {
                    return Err(CommandFailure::usage(format!(
                        "${{{name}[...]:=word}} cannot assign through an index; write `[[ -v {name}[...] ]] || {name}[...]=word` first"
                    )));
                }
                let text = assigned_text(self.expand_selected_word(word, None, output)?);
                self.assign(name, text.clone())?;
                Value::String(text)
            }
            Modifier::Require { colon, word } => {
                if !absent(self, *colon) {
                    return self.finish_parameter(value, split);
                }
                let message = match word {
                    Some(word) => self.expand_quoted(&word.parts)?,
                    None => "parameter is not set".to_owned(),
                };
                return Err(CommandFailure::Fatal(FatalError::Assertion(format!(
                    "{name}: {message}"
                ))));
            }
            Modifier::Alternate { colon, word } => {
                if absent(self, *colon) {
                    Value::Null
                } else {
                    drop(value);
                    self.expand_selected_word(word, split.take(), output)?
                }
            }
            Modifier::Strip {
                side,
                length,
                pattern,
            } => {
                let pattern = self.expand_pattern(pattern, PatternFields::Joined)?;
                edit_items(value, |text| {
                    pattern.strip(text, *side, *length, &self.budget)
                })?
            }
            Modifier::Replace {
                mode,
                pattern,
                replacement,
            } => {
                let pattern = self.expand_pattern(pattern, PatternFields::Joined)?;
                let replacement = joined(self.expand_preserved_fields(&replacement.parts, output)?);
                edit_items(value, |text| {
                    pattern.replace(text, &replacement, *mode, &self.budget)
                })?
            }
        };
        let value = if edits_items
            && index == Some(&Index::AllJoined)
            && selection.joins()
            && let Value::Array(items) = &value
        {
            Value::String(self.ifs_join(items))
        } else {
            value
        };
        self.finish_parameter(value, split)
    }

    fn select_parameter(
        &mut self,
        name: &str,
        index: Option<&Index>,
        output: ExpansionOutput,
    ) -> Result<(Value, bool), CommandFailure> {
        let binding = self.binding(name);
        let (values, joined) = match index {
            Some(Index::All) => (binding.and_then(Binding::items), false),
            Some(Index::AllJoined) => (binding.and_then(Binding::items), true),
            Some(Index::Keys) => (Some(binding.map_or_else(Vec::new, Binding::keys)), false),
            Some(Index::KeysJoined) => (Some(binding.map_or_else(Vec::new, Binding::keys)), true),
            Some(Index::At(_)) | None => (None, false),
        };
        if let Some(values) = values {
            let bound = !values.is_empty();
            let value = if joined && output.joins() {
                Value::String(self.ifs_join(&values))
            } else {
                Value::Array(values)
            };
            return Ok((value, bound));
        }
        let selected = self.selected(name, index)?;
        let bound = selected.is_some();
        Ok((
            selected.map_or(Value::Null, |text| Value::String(text.into_owned())),
            bound,
        ))
    }

    fn named_length(&mut self, name: &str, index: Option<&Index>) -> Result<Value, CommandFailure> {
        let elements = match index {
            Some(Index::All | Index::AllJoined | Index::Keys | Index::KeysJoined) => {
                self.binding(name).map(Binding::count)
            }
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
    ) -> Result<Option<Cow<'_, str>>, CommandFailure> {
        let Some(Index::At(word)) = index else {
            return self
                .binding(name)
                .map_or(Ok(None), |binding| binding.element(0));
        };
        let spot = self.locate(name, word, TextAccess::Read)?;
        if let Spot::Key(key) = &spot
            && key.is_empty()
        {
            self.write_line(&format!("dekopon-shell: {name}[]: bad array subscript"));
            self.flush_shared_stderr().map_err(CommandFailure::Fatal)?;
        }
        self.item(name, &spot)
    }

    fn evaluate_conditional(
        &mut self,
        expression: &Conditional,
    ) -> Result<ExitCode, CommandFailure> {
        self.budget.charge_step()?;
        match expression {
            Conditional::Test(words) => self.evaluate_conditional_test(words),
            Conditional::Match { subject, pattern } => {
                let subject = self.expand_quoted(&subject.parts)?;
                let pattern = self.expand_pattern(pattern, PatternFields::Joined)?;
                Ok(if pattern.matches(&subject, &self.budget)? {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                })
            }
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

    fn evaluate_conditional_test(&mut self, words: &[Word]) -> Result<ExitCode, CommandFailure> {
        let mut operands = Vec::with_capacity(words.len());
        for word in words {
            operands.push(self.expand_quoted(&word.parts)?);
        }
        let subscript = match words.last().and_then(|word| word.parts.first()) {
            Some(WordPart::Literal(text)) if text.contains('[') => SubscriptText::Expanded,
            Some(_) | None => SubscriptText::Quoted,
        };
        if let Some(result) = self.test_variable(&operands, subscript)? {
            return Ok(result.status);
        }
        Ok(builtins::misc::evaluate_test(
            builtins::misc::TestCommand::DoubleBracket,
            &operands,
            self.invoker,
        )?
        .status)
    }

    fn run_variable_test(&mut self, operands: &[String]) -> Result<Option<Executed>, FatalError> {
        match self.test_variable(operands, SubscriptText::Quoted) {
            Ok(result) => Ok(result.map(Executed::Result)),
            Err(failure) => self.failed(failure).map(Some),
        }
    }

    fn test_variable(
        &mut self,
        operands: &[String],
        subscript: SubscriptText,
    ) -> Result<Option<CommandResult>, CommandFailure> {
        let negations = operands.iter().take_while(|word| *word == "!").count();
        let [flag, name] = &operands[negations..] else {
            return Ok(None);
        };
        if flag != "-v" {
            return Ok(None);
        }
        let set = self.is_set(name, subscript)? != (negations % 2 == 1);
        Ok(Some(CommandResult::test(set)))
    }

    fn run_substitution(&mut self, program: &Program) -> Result<String, CommandFailure> {
        let origin = self.status_origin;
        let nested = self.nested(|this| {
            let saved_frames = this.frames.clone();
            let globals = Arc::clone(&this.globals);
            let functions = this.functions.clone();
            let function_names = this.function_names.clone();
            let options = this.options;
            this.options.errexit = false;
            this.captures.push(Substitution::default());
            let flow = this.execute_program(program);
            let captured = this.captures.pop().unwrap_or_default().values;
            this.frames = saved_frames;
            this.globals = globals;
            this.functions = functions;
            this.function_names = function_names;
            this.options = options;
            let status = match flow {
                Ok(Flow::Exit(status) | Flow::Return(status)) => status,
                Ok(Flow::Normal | Flow::Break(_) | Flow::Continue(_)) => this.last_status,
                Err(error @ FatalError::Assertion(_)) => {
                    this.write_line(&fatal_message(&error));
                    this.failures.discard_status();
                    telemetry::fatal_exit_code(&error)
                }
                Err(
                    error @ (FatalError::Asked
                    | FatalError::Limit(_)
                    | FatalError::OutOfMemory
                    | FatalError::Process(_)
                    | FatalError::Unsupported(_)
                    | FatalError::IncompleteCapture { .. }),
                ) => return Err(CommandFailure::Fatal(error)),
            };
            this.last_status = status;
            this.last_substitution_status = (status, this.failures.current.take());
            Ok::<_, CommandFailure>(captured)
        });
        self.status_origin = origin;
        let captured = nested?;
        self.flush_shared_stderr().map_err(CommandFailure::Fatal)?;

        let mut text = captured_text(captured);
        text.truncate(text.trim_end_matches('\n').len());
        text.shrink_to_fit();
        Ok(text)
    }

    fn arithmetic_name(
        &self,
        name: &str,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<Cow<'_, str>, CommandFailure> {
        match self.binding(name) {
            Some(binding) => Ok(binding.element(0)?.unwrap_or_default()),
            None if self.options.nounset => Err(unbound(name)),
            None => text_index.map_or(Ok("".into()), |index| Err(index.refusal(name))),
        }
    }

    fn arithmetic_expansion(
        &mut self,
        name: &str,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<ArithNode, CommandFailure> {
        self.budget.check_deadline()?;
        let text = match name.as_bytes() {
            [digit @ b'0'..=b'9', ..] => {
                let position = usize::from(digit - b'0');
                let mut text = into_text(self.parameter_value(&Parameter::Positional(position))?);
                text.push_str(&name[1..]);
                Cow::Owned(text)
            }
            _ => self.arithmetic_name(name, text_index)?,
        };
        Ok(match to_number(name, &text)? {
            Operand::Number(Number::Integer(value)) => ArithNode::Integer(value),
            Operand::Number(Number::Float(value)) => ArithNode::Float(value),
            Operand::Name(name) => ArithNode::Variable(name),
        })
    }

    fn arithmetic_value(
        &self,
        name: &str,
        text: &str,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<Number, CommandFailure> {
        let mut operand = to_number(name, text)?;
        let mut hops = 0;
        loop {
            match operand {
                Operand::Number(number) => return Ok(number),
                Operand::Name(next) => {
                    hops += 1;
                    if hops > ARITHMETIC_NAME_HOPS {
                        return Err(CommandFailure::failed(format!(
                            "dekopon-shell: arithmetic: {name}: expression recursion level exceeded"
                        )));
                    }
                    operand = to_number(&next, &self.arithmetic_name(&next, text_index)?)?;
                }
            }
        }
    }

    fn evaluate_arithmetic(&mut self, expression: &ArithExpr) -> Result<Number, CommandFailure> {
        self.evaluate_arithmetic_with(expression, None)
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn arithmetic_node(
        &mut self,
        expression: &ArithExpr,
        text_index: Option<TextIndex<'_>>,
    ) -> Result<Number, CommandFailure> {
        self.budget.charge_step()?;
        Ok(match expression.node() {
            ArithNode::Integer(value) => Number::Integer(*value),
            ArithNode::Float(value) => Number::Float(*value),
            ArithNode::Variable(name) => {
                self.arithmetic_value(name, &self.arithmetic_name(name, text_index)?, text_index)?
            }
            ArithNode::Item { name, subscript } => {
                self.arithmetic_item(name, subscript, text_index)?
            }
            ArithNode::Assign {
                place,
                operator,
                value,
                yields,
            } => self.arithmetic_assign(place, *operator, value, *yields)?,
            ArithNode::Unary(operator, operand) => {
                let operand = self.arithmetic_node(operand, text_index)?;
                match operator {
                    ArithUnaryOp::Negate => match operand {
                        Number::Integer(value) => Number::Integer(value.wrapping_neg()),
                        Number::Float(value) => Number::Float(-value),
                    },
                    ArithUnaryOp::Not => Number::Integer(i64::from(!operand.is_truthy())),
                }
            }
            ArithNode::Binary(operator, left, right) => {
                match operator {
                    ArithBinaryOp::And => {
                        let left = self.arithmetic_node(left, text_index)?;
                        if !left.is_truthy() {
                            return Ok(Number::Integer(0));
                        }
                        let right = self.arithmetic_node(right, text_index)?;
                        return Ok(Number::Integer(i64::from(right.is_truthy())));
                    }
                    ArithBinaryOp::Or => {
                        let left = self.arithmetic_node(left, text_index)?;
                        if left.is_truthy() {
                            return Ok(Number::Integer(1));
                        }
                        let right = self.arithmetic_node(right, text_index)?;
                        return Ok(Number::Integer(i64::from(right.is_truthy())));
                    }
                    _ => {}
                }

                let left = self.arithmetic_node(left, text_index)?;
                let right = self.arithmetic_node(right, text_index)?;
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
        Parameter::Named { index, length, .. } => {
            !*length && matches!(index, Some(Index::All | Index::Keys))
        }
        _ => false,
    }
}

fn set_bare(
    budget: &mut Budget,
    slot: &mut Option<Binding>,
    text: String,
) -> Result<(), LimitExceeded> {
    match slot {
        Some(Binding::Indexed(array)) => array.put(budget, 0, text, false)?,
        Some(Binding::Table(table)) => table.put_bare(budget, text, false)?,
        Some(Binding::Scalar(_) | Binding::Live(_)) | None => {
            *slot = Some(Binding::Scalar(text));
        }
    }
    Ok(())
}

fn append_bare(
    budget: &mut Budget,
    slot: &mut Option<Binding>,
    text: String,
) -> Result<(), CommandFailure> {
    match slot {
        Some(Binding::Indexed(array)) => array.put(budget, 0, text, true)?,
        Some(Binding::Table(table)) => table.put_bare(budget, text, true)?,
        Some(Binding::Scalar(current)) => current.push_str(&text),
        Some(Binding::Live(live)) => {
            *slot = Some(Binding::Scalar(live.read()? + &text));
        }
        None => *slot = Some(Binding::Scalar(text)),
    }
    Ok(())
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

fn follow_redirects<E>(
    redirects: &[Redirect],
    mut stdout: Sink,
    mut open: impl FnMut(&Word, bool) -> Result<Sink, E>,
) -> Result<(Sink, Sink), E> {
    let mut stderr = Sink::Diagnostics;
    for redirect in redirects {
        let target = match &redirect.target {
            RedirectTarget::Stream(Stream::Stdout) => Sink::Value,
            RedirectTarget::Stream(Stream::Stderr) => Sink::Diagnostics,
            RedirectTarget::Stream(Stream::Both) => {
                unreachable!("the lexer never produces `&` as a duplication target")
            }
            RedirectTarget::Buffer { append, target } => open(target, *append)?,
        };
        let sink = match target {
            Sink::Value => stdout.clone(),
            Sink::Diagnostics => stderr.clone(),
            Sink::Buffer { .. } | Sink::Discard => target,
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

// As in Bash, the job in `{ slow > f & }` lets go of the stdout around it, and in `{ { slow > f; }
// & }` or `{ true && slow > f & }` a shell around `slow` still holds it.
fn held_streams(statement: &Statement) -> Vec<Sink> {
    let commands = match statement {
        Statement::List(AndOrList { first, rest }) if rest.is_empty() => &first.commands,
        Statement::List(_)
        | Statement::If(_)
        | Statement::For(_)
        | Statement::While(_)
        | Statement::Case(_)
        | Statement::Group(_)
        | Statement::Conditional(_)
        | Statement::Arithmetic(_)
        | Statement::Function(_)
        | Statement::Background(_) => return vec![Sink::Value, Sink::Diagnostics],
    };
    let mut held = Vec::new();
    for (index, command) in commands.iter().enumerate() {
        let redirects = match command {
            Command::Simple(command) => &command.redirects,
            Command::Compound { redirects, .. } => redirects,
        };
        let stdout = if index + 1 == commands.len() {
            Sink::Value
        } else {
            Sink::Discard
        };
        let Ok((stdout, stderr)) = follow_redirects(&redirects.output, stdout, |target, append| {
            // A name that needs expanding is the job's to expand, and is taken for a file.
            let name = literal_text(&target.parts).unwrap_or_default().to_owned();
            Ok::<_, Infallible>(Sink::named(name, append))
        });
        held.extend([stdout, stderr]);
    }
    held
}

fn literal_text(parts: &[WordPart]) -> Option<&str> {
    match parts {
        [WordPart::Literal(text) | WordPart::SingleQuoted(text)] => Some(text),
        [WordPart::DoubleQuoted(parts)] => literal_text(parts),
        _ => None,
    }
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

fn landing_failure(
    pending: Option<&FatalError>,
    landed: Result<(), FatalError>,
) -> Option<FatalError> {
    let error = landed.err()?;
    if pending.is_some() {
        tracing::debug!(name: "shell.pipeline.landing_failed", ?error, "shell.pipeline.landing_failed");
        return None;
    }
    Some(error)
}

fn push_diagnostic_bytes(bytes: &[u8], captures: &mut [StderrCapture], output: &mut OutputBuffer) {
    if let Some(capture) = captures.last_mut() {
        capture.push_bytes(bytes);
    } else {
        output.write(OutputStream::Stderr, bytes);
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

fn captured_text(mut captured: Vec<CommandResult>) -> String {
    if let [only] = captured.as_mut_slice()
        && let Value::String(text) = &mut only.value
    {
        return std::mem::take(text);
    }
    let mut text = String::new();
    let mut previous_suppressed = true;
    for result in &captured {
        if !previous_suppressed {
            text.push('\n');
        }
        push_display(&mut text, &result.value);
        previous_suppressed = result.suppress_newline;
    }
    text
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
    // These capabilities return no data, and one that writes anyway must not block.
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
    result.record_completion(tree);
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
        | LimitExceeded::ShellThreads { .. } => false,
    }
}

pub(crate) fn stopped_call(word: &str, result: &crate::RunResult) -> String {
    use crate::RunResult;
    match result {
        RunResult::Returned(
            CapabilityCallResult::Denied { reason } | CapabilityCallResult::Unanswered { reason },
        )
        | RunResult::NotRun(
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
        RunResult::Returned(result) | RunResult::NotRun(result) | RunResult::Uncertain(result) => {
            ended_call(word, result)
        }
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
        CapabilityCallResult::Denied { reason } => denied(name, reason),
        CapabilityCallResult::Unanswered { reason } => format!("{name}: {reason}"),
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

fn positional(arguments: &[String]) -> Vec<Value> {
    arguments.iter().cloned().map(Value::String).collect()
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

fn last_field(fields: &mut Vec<String>) -> &mut String {
    if fields.is_empty() {
        fields.push(String::new());
    }
    let last = fields.len() - 1;
    &mut fields[last]
}

fn append(fields: &mut Vec<String>, text: &str) {
    last_field(fields).push_str(text);
}

fn joined(mut fields: Vec<String>) -> String {
    match fields.as_mut_slice() {
        [] => String::new(),
        [only] => std::mem::take(only),
        several => several.join(" "),
    }
}

fn append_unsplit_value(fields: &mut Vec<String>, separated: &mut Boundary, value: &Value) {
    match value {
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    *separated = Boundary::Start;
                }
                append_field(fields, separated, &display(item));
            }
        }
        Value::Null => {}
        Value::String(text) if text.is_empty() => {}
        Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_) => {
            append_field(fields, separated, &display(value));
        }
    }
}

fn append_field(fields: &mut Vec<String>, separated: &mut Boundary, text: &str) {
    match separated.accept(Kind::Text) {
        Action::Append => append(fields, text),
        Action::Start => fields.push(text.to_owned()),
        Action::Empty | Action::Separate => {}
    }
}

fn quoted_text(value: &Value) -> String {
    let mut text = String::new();
    push_quoted(&mut text, value);
    text
}

fn assigned_text(value: Value) -> String {
    match value {
        Value::String(text) => text,
        value @ (Value::Null
        | Value::Bool(_)
        | Value::Number(_)
        | Value::Array(_)
        | Value::Object(_)) => quoted_text(&value),
    }
}

fn expansion_text(text: &str, output: ExpansionOutput) -> Value {
    match output {
        ExpansionOutput::Legacy | ExpansionOutput::Unsplit | ExpansionOutput::Fields => Value::Null,
        ExpansionOutput::Value => Value::String(text.to_owned()),
    }
}

fn edit_items(
    value: Value,
    mut edit: impl FnMut(String) -> Result<String, CommandFailure>,
) -> Result<Value, CommandFailure> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Array(items) => items
            .into_iter()
            .map(|item| edit(into_text(item)).map(Value::String))
            .collect::<Result<_, _>>()
            .map(Value::Array),
        scalar @ (Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_)) => {
            edit(into_text(scalar)).map(Value::String)
        }
    }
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

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Number {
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

    pub(crate) fn as_f64(self) -> f64 {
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
    } else if let Some(integer) = arithmetic_integer(text).map_err(|reason| {
        CommandFailure::failed(format!("dekopon-shell: arithmetic: {name}: {reason}"))
    })? {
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
mod thread_tests;
