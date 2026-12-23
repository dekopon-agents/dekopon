use crate::interp::telemetry::StageObservation;
use dekopon_process::pipe::{PipeReader, ReadOutcome};
use dekopon_process::{ExitCode, LimitExceeded, ThreadName};
use std::{
    io::{self, BufRead as _, Read as _, Write as _},
    sync::mpsc::{RecvTimeoutError, sync_channel},
    time::Duration,
};

use clap::{Arg, ArgAction, Command as ClapCommand};
use jaq_core::{
    Compiler, Ctx, Exn, Vars, data,
    load::{Arena, File, Loader},
};
use jaq_json::{Num, Val};
use serde_json::Value;

use super::{CommandFailure, files, named_files, parse_flags};
use crate::{
    jq_worker::{WorkerChild, executable},
    limits::Budget,
};

const HOST_REACHING_FILTERS: &[&str] = &["env", "now"];

macro_rules! flags {
    () => {
        "-r -c -n -s --arg NAME VALUE"
    };
}

const FLAGS: &str = flags!();

pub(crate) const HELP: &str = concat!(
    flags!(),
    " (long forms: --raw-output --compact-output --null-input --slurp)\n",
    "Input comes from the pipe, or from the FILE operands after the filter, read as one stream.\n",
    "Unlike jq: each JSON result prints on one line, with or without -c; ",
    "integers past 64 bits can lose precision (100000000000000000001 prints 1e+20); ",
    "debug and stderr print nothing extra; a failing filter exits 1, not 5.\n",
    "Refused: every other flag (--argjson -e -j -R -S ...); ",
    "input inputs now env $ENV @csv @tsv IN INDEX tostream; regex look-around."
);

pub(crate) fn valid_name(name: &str) -> bool {
    let mut chars = name.bytes();
    matches!(chars.next(), Some(b'a'..=b'z' | b'A'..=b'Z' | b'_'))
        && chars.all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

type Slurped = (Value, dekopon_process::RetainedBytes);

pub(crate) struct Options {
    filter: String,
    bindings: Vec<(String, String)>,
    raw: bool,
    null_input: bool,
    slurp: bool,
}

impl Options {
    pub(crate) fn reads_input(&self) -> bool {
        !self.null_input
    }
}

fn request_header(
    opts: &mut Options,
    budget: &Budget,
) -> Result<(Vec<u8>, dekopon_process::RetainedBytes), CommandFailure> {
    let header = serde_json::to_vec(&(&opts.filter, opts.slurp, &opts.bindings))
        .map_err(|error| CommandFailure::failed(format!("jq: worker request: {error}")))?;
    let charge = budget.charge_value_bytes(header.len() as u64)?;
    drop(std::mem::take(&mut opts.bindings));
    drop(std::mem::take(&mut opts.filter));
    Ok((header, charge))
}

pub(crate) fn options(arguments: &[String]) -> Result<(Options, Vec<String>), CommandFailure> {
    let mut grammar = ClapCommand::new("jq");
    for (id, short, long) in [
        ("raw", 'r', "raw-output"),
        ("compact", 'c', "compact-output"),
        ("null", 'n', "null-input"),
        ("slurp", 's', "slurp"),
    ] {
        grammar = grammar.arg(
            Arg::new(id)
                .short(short)
                .long(long)
                .action(ArgAction::SetTrue),
        );
    }
    let matches = parse_flags(
        grammar
            .arg(
                Arg::new("arg")
                    .long("arg")
                    .num_args(2)
                    .allow_hyphen_values(true)
                    .action(ArgAction::Append),
            )
            .arg(Arg::new("filter").required(true))
            .arg(files()),
        arguments,
        "jq",
        FLAGS,
    )?;
    let mut bindings: Vec<(String, String)> = Vec::new();
    if let Some(values) = matches.get_many::<String>("arg") {
        for (name, value) in values.clone().zip(values.skip(1)).step_by(2) {
            if !valid_name(name) {
                return Err(CommandFailure::usage(format!(
                    "jq: invalid --arg name {name:?}"
                )));
            }
            bindings.retain(|(old, _)| old != name);
            bindings.push((name.clone(), value.clone()));
        }
    }
    Ok((
        Options {
            filter: matches
                .get_one::<String>("filter")
                .cloned()
                .unwrap_or_default(),
            bindings,
            raw: matches.get_flag("raw"),
            null_input: matches.get_flag("null"),
            slurp: matches.get_flag("slurp"),
        },
        named_files(&matches),
    ))
}

pub(crate) fn stream(
    opts: Options,
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,

    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    evaluate(opts, reader, budget, emit)
}

enum ReadOutput {
    Value(Value),
    Done,
    Exhausted,
    Invalid(String),
}

fn read_outputs(
    stdout: impl io::Read,
    maximum: u64,
    raw: bool,
    sender: &std::sync::mpsc::SyncSender<ReadOutput>,
) -> io::Result<()> {
    let mut stdout = io::BufReader::new(stdout);
    let frame_limit = if raw {
        maximum.saturating_mul(6).saturating_add(3)
    } else {
        maximum.saturating_add(1)
    };
    loop {
        let mut line = Vec::new();
        let count = stdout
            .by_ref()
            .take(frame_limit.saturating_add(1))
            .read_until(b'\n', &mut line)?;
        if count == 0 {
            break;
        }
        let item = if count as u64 > frame_limit {
            ReadOutput::Exhausted
        } else {
            match serde_json::from_slice(&line) {
                Ok(value) => ReadOutput::Value(value),
                Err(error) => ReadOutput::Invalid(format!("jq: invalid worker output: {error}")),
            }
        };
        let terminal = !matches!(item, ReadOutput::Value(_));
        if sender.send(item).is_err() || terminal {
            return Ok(());
        }
    }
    let _sent = sender.send(ReadOutput::Done);
    Ok(())
}

fn collect(
    receiver: &std::sync::mpsc::Receiver<ReadOutput>,
    budget: &mut Budget,

    raw: bool,
    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<bool, CommandFailure> {
    loop {
        let wait = budget
            .remaining()
            .min(Duration::from_secs(1))
            .max(Duration::from_millis(1));
        match receiver.recv_timeout(wait) {
            Ok(ReadOutput::Value(value)) => {
                budget.charge_step()?;
                let bytes = match (raw, value) {
                    (true, Value::String(text)) => text.into_bytes(),
                    (_, value) => serde_json::to_vec(&value).map_err(|error| {
                        CommandFailure::failed(format!("jq: invalid worker output: {error}"))
                    })?,
                };
                let _charge = budget.charge_value_bytes(bytes.len() as u64)?;
                if !emit(&bytes)? || !emit(b"\n")? {
                    return Ok(false);
                }
            }
            Ok(ReadOutput::Exhausted) => {
                return Err(LimitExceeded::ValueBytes {
                    maximum: budget.max_value_bytes(),
                }
                .into());
            }
            Ok(ReadOutput::Invalid(message)) => return Err(CommandFailure::failed(message)),
            Ok(ReadOutput::Done) => {
                if budget.tree().is_cancelled() {
                    return Err(LimitExceeded::Cancelled.into());
                }
                budget.check_deadline()?;
                return Ok(true);
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err(CommandFailure::failed("jq: worker output reader stopped"));
            }
            Err(RecvTimeoutError::Timeout) => {
                if budget.tree().is_cancelled() {
                    return Err(LimitExceeded::Cancelled.into());
                }
                budget.check_deadline()?;
            }
        }
    }
}

fn worker_status(status: std::process::ExitStatus, stderr: &str) -> CommandFailure {
    CommandFailure::Status {
        message: format!("jq: worker exited {status}: {stderr}"),
        status: if status.code() == Some(2) {
            ExitCode::SYNTAX
        } else {
            ExitCode::FAILURE
        },
    }
}

const STDERR_BYTES: u64 = 4096;

const WRITER_THREAD: ThreadName = ThreadName::new("jq-write");
const ERRORS_THREAD: ThreadName = ThreadName::new("jq-err");
const READER_THREAD: ThreadName = ThreadName::new("jq-read");

fn evaluate(
    mut opts: Options,
    input: &mut PipeReader<StageObservation>,
    budget: &mut Budget,

    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    let [writer_permit, errors_permit, reader_permit] = budget.tree().shell_threads().reserve()?;
    let (header, _header_charge) = request_header(&mut opts, budget)?;
    let path =
        executable().ok_or_else(|| CommandFailure::failed("jq: no worker executable supplied"))?;
    let mut child = WorkerChild::spawn(path)
        .map_err(|error| CommandFailure::failed(format!("jq: could not start worker: {error}")))?;
    let stdin = child
        .0
        .stdin
        .take()
        .ok_or_else(|| CommandFailure::failed("jq: worker stdin missing"))?;
    let stdout = child
        .0
        .stdout
        .take()
        .ok_or_else(|| CommandFailure::failed("jq: worker stdout missing"))?;
    let stderr = child
        .0
        .stderr
        .take()
        .ok_or_else(|| CommandFailure::failed("jq: worker stderr missing"))?;
    #[expect(
        clippy::disallowed_methods,
        reason = "owner: evaluate, which joins the worker's writer, stderr and reader threads; bound: their three ShellThreads permits"
    )]
    std::thread::scope(|scope| {
        let mut input_budget = budget.fork();
        let writer = writer_permit
            .spawn(
                scope,
                WRITER_THREAD,
                move || -> Result<Vec<dekopon_process::RetainedBytes>, CommandFailure> {
                    let mut stdin = io::BufWriter::new(stdin);
                    stdin.write_all(&header).map_err(input_error)?;
                    stdin.write_all(b"\n").map_err(input_error)?;
                    if opts.null_input {
                        stdin.write_all(b"null\n").map_err(input_error)?;
                        stdin.flush().map_err(input_error)?;
                        return Ok(Vec::new());
                    }
                    if opts.slurp {
                        let mut values = Vec::new();
                        let mut charges = Vec::new();
                        let retention = input_budget.fork();
                        let mut source = PipeSource::new(input, &mut input_budget);
                        loop {
                            let item = serde_json::Deserializer::from_reader(&mut source)
                                .into_iter::<Value>()
                                .next();
                            let value = match item {
                                Some(Ok(value)) => value,
                                Some(Err(error)) => {
                                    if let Some(failure) = source.failure {
                                        return Err(failure.into());
                                    }
                                    return Err(CommandFailure::Status {
                                        message: format!("jq: invalid JSON input: {error}"),
                                        status: ExitCode::SYNTAX,
                                    });
                                }
                                None => break,
                            };
                            drop(source.charged.take());
                            let weight = weigh(&value);
                            charges.push(retention.charge_entry::<Slurped>(None, weight)?);
                            values.push(value);
                        }
                        if let Some(error) = source.failure {
                            return Err(error.into());
                        }
                        serde_json::to_writer(&mut stdin, &values).map_err(|error| {
                            CommandFailure::failed(format!("jq: worker input: {error}"))
                        })?;
                        stdin.write_all(b"\n").map_err(input_error)?;
                        stdin.flush().map_err(input_error)?;
                        return Ok(charges);
                    } else {
                        while let ReadOutcome::Bytes(chunk) = input.read(input_budget.tree())? {
                            stdin.write_all(&chunk).map_err(input_error)?;
                            stdin.flush().map_err(input_error)?;
                            input_budget.charge_step()?;
                        }
                    }
                    stdin.flush().map_err(input_error)?;
                    Ok(Vec::new())
                },
            )
            .map_err(unstarted)?;
        let errors = errors_permit
            .spawn(scope, ERRORS_THREAD, move || {
                let mut stderr = stderr;
                let mut excerpt = String::new();
                let _excerpt_result = stderr
                    .by_ref()
                    .take(STDERR_BYTES)
                    .read_to_string(&mut excerpt);
                let _drain_result = io::copy(&mut stderr, &mut io::sink());
                excerpt
            })
            .map_err(unstarted)?;
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: jq output reader; bound: zero-slot rendezvous with the turn-budgeted collector, unsupported by Tokio"
        )]
        let (sender, receiver) = sync_channel(0);
        let maximum = budget.max_value_bytes();
        let reader = reader_permit
            .spawn(scope, READER_THREAD, move || {
                if let Err(error) = read_outputs(stdout, maximum, opts.raw, &sender) {
                    let _sent = sender.send(ReadOutput::Invalid(format!(
                        "jq: could not read worker output: {error}"
                    )));
                }
            })
            .map_err(unstarted)?;
        let result = collect(&receiver, budget, opts.raw, emit);
        drop(receiver);
        if !matches!(result, Ok(true)) {
            drop(child);
            let _reader_result = reader.join();
            let _writer_result = writer.join();
            let _stderr_result = errors.join();
            return result.map(|_| ());
        }
        let status = child.0.wait();
        drop(child);
        let read = reader.join();
        let written = writer.join();
        let stderr = errors.join().unwrap_or_default();
        let status = status.map_err(|error| {
            CommandFailure::failed(format!("jq: could not wait for worker: {error}"))
        })?;
        if !status.success() {
            return Err(worker_status(status, &stderr));
        }
        if read.is_err() {
            return Err(CommandFailure::failed("jq: worker output reader panicked"));
        }
        let _charges = match written {
            Ok(Ok(charges)) => charges,
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(CommandFailure::failed("jq: worker input writer panicked")),
        };
        result.map(|_| ())
    })
}

fn unstarted(error: io::Error) -> CommandFailure {
    CommandFailure::failed(format!("jq: could not start a worker thread: {error}"))
}

fn input_error(error: io::Error) -> CommandFailure {
    CommandFailure::failed(format!("jq: could not send worker input: {error}"))
}

struct PipeSource<'a> {
    reader: &'a mut PipeReader<StageObservation>,
    budget: &'a mut Budget,

    pending: Vec<u8>,
    offset: usize,
    failure: Option<LimitExceeded>,
    charged: Option<dekopon_process::RetainedBytes>,
}

impl<'a> PipeSource<'a> {
    fn new(reader: &'a mut PipeReader<StageObservation>, budget: &'a mut Budget) -> Self {
        Self {
            reader,
            budget,

            pending: Vec::new(),
            offset: 0,
            failure: None,
            charged: None,
        }
    }
}

impl io::Read for PipeSource<'_> {
    fn read(&mut self, target: &mut [u8]) -> io::Result<usize> {
        if target.is_empty() {
            return Ok(0);
        }
        if self.offset == self.pending.len() {
            match self.reader.read(self.budget.tree()) {
                Ok(ReadOutcome::Bytes(bytes)) => {
                    if let Err(error) = self.budget.charge_step() {
                        self.failure = Some(error);
                        return Err(io::Error::other("jq: input interrupted"));
                    }
                    self.pending = bytes;
                    self.offset = 0;
                }
                Ok(ReadOutcome::End) => return Ok(0),
                Err(error) => {
                    self.failure = Some(error);
                    return Err(io::Error::other("jq: input interrupted"));
                }
            }
        }
        let len = target.len().min(self.pending.len() - self.offset);
        let charge = match self.charged.as_mut() {
            Some(charge) => charge.grow(len as u64),
            None => self.budget.charge_value_bytes(len as u64).map(|charge| {
                self.charged = Some(charge);
            }),
        };
        if let Err(error) = charge {
            self.failure = Some(error);
            return Err(io::Error::other("jq: input exceeds retained-byte budget"));
        }
        target[..len].copy_from_slice(&self.pending[self.offset..self.offset + len]);
        self.offset += len;
        Ok(len)
    }
}

pub(crate) enum WorkerFailure {
    InvalidInput(String),
    Failed(String),
}

impl std::fmt::Display for WorkerFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidInput(message) | Self::Failed(message) => f.write_str(message),
        }
    }
}

pub(crate) fn run_filter(
    filter: &str,
    bindings: &[(String, String)],
    inputs: impl Iterator<Item = Result<Val, serde_json::Error>>,
    output: &mut impl io::Write,
) -> Result<(), WorkerFailure> {
    let definitions = jaq_core::defs()
        .chain(jaq_std::defs())
        .chain(jaq_json::defs());
    let functions = jaq_core::funs()
        .chain(jaq_std::funs().filter(|(name, ..)| !HOST_REACHING_FILTERS.contains(name)))
        .chain(jaq_json::funs());

    let loader = Loader::new(definitions);
    let arena = Arena::default();
    let modules = loader
        .load(
            &arena,
            File {
                code: filter,
                path: (),
            },
        )
        .map_err(|errors| {
            WorkerFailure::Failed(format!(
                "jq: invalid filter: {}",
                describe_load_errors(&errors)
            ))
        })?;
    let names: Vec<_> = bindings
        .iter()
        .map(|(name, _)| format!("${name}"))
        .collect();
    let compiled = Compiler::default()
        .with_funs(functions)
        .with_global_vars(names.iter().map(String::as_str))
        .compile(modules)
        .map_err(|errors| {
            WorkerFailure::Failed(format!(
                "jq: invalid filter: {}",
                describe_compile_errors(&errors)
            ))
        })?;

    for input in inputs {
        let input = input.map_err(|error| {
            WorkerFailure::InvalidInput(format!("jq: invalid JSON input: {error}"))
        })?;
        let context = Ctx::<data::JustLut<Val>>::new(
            &compiled.lut,
            Vars::new(bindings.iter().map(|(_, value)| Val::from(value.clone()))),
        );
        for result in compiled.id.run((context, input)) {
            let produced = result
                .map_err(describe_exception)
                .map_err(WorkerFailure::Failed)?;
            let value = convert(&produced, 0).map_err(WorkerFailure::Failed)?;
            serde_json::to_writer(&mut *output, &value).map_err(|error| {
                WorkerFailure::Failed(format!("jq: could not write output: {error}"))
            })?;
            output.write_all(b"\n").map_err(|error| {
                WorkerFailure::Failed(format!("jq: could not write output: {error}"))
            })?;
            output.flush().map_err(|error| {
                WorkerFailure::Failed(format!("jq: could not flush output: {error}"))
            })?;
        }
    }
    Ok(())
}

fn describe_exception(exception: Exn<'_, Val>) -> String {
    match exception.get_err() {
        Ok(error) => format!("jq: {error}"),
        Err(exception) => match exception.get_halt() {
            Ok(code) => format!("jq: halt({code}) is not supported"),
            Err(_) => "jq: internal control flow escaped the filter".to_owned(),
        },
    }
}

const MAX_OUTPUT_DEPTH: usize = 128;

fn convert(value: &Val, depth: usize) -> Result<Value, String> {
    if depth > MAX_OUTPUT_DEPTH {
        return Err(format!(
            "jq: a filter produced a value nested deeper than {MAX_OUTPUT_DEPTH} levels"
        ));
    }
    match value {
        Val::Null => Ok(Value::Null),
        Val::Bool(flag) => Ok(Value::Bool(*flag)),
        Val::Num(number) => convert_number(number),
        Val::TStr(text) => Ok(Value::String(String::from_utf8_lossy(text).into_owned())),
        Val::BStr(_) => Err(not_json("a byte string")),
        Val::Arr(items) => items
            .iter()
            .map(|item| convert(item, depth + 1))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Val::Obj(fields) => {
            let mut object = serde_json::Map::new();
            for (key, field) in fields.iter() {
                let Val::TStr(key) = key else {
                    return Err(not_json("an object with a non-string key"));
                };
                object.insert(
                    String::from_utf8_lossy(key).into_owned(),
                    convert(field, depth + 1)?,
                );
            }
            Ok(Value::Object(object))
        }
    }
}

fn convert_number(number: &Num) -> Result<Value, String> {
    match number {
        Num::Int(int) => i64::try_from(*int)
            .map(|int| Value::Number(int.into()))
            .or_else(|_| convert_written_number(number)),
        Num::Float(float) => serde_json::Number::from_f64(*float)
            .map(Value::Number)
            .ok_or_else(|| not_json(&number.to_string())),
        Num::BigInt(_) | Num::Dec(_) => convert_written_number(number),
    }
}

fn convert_written_number(number: &Num) -> Result<Value, String> {
    let written = number.to_string();
    serde_json::from_str::<Value>(&written)
        .ok()
        .filter(Value::is_number)
        .ok_or_else(|| not_json(&written))
}

fn not_json(what: &str) -> String {
    format!("jq: a filter produced {what}, which has no JSON form")
}

fn weigh(value: &Value) -> u64 {
    struct Meter(u64);

    impl io::Write for Meter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len() as u64);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut meter = Meter(0);
    #[allow(
        clippy::let_underscore_must_use,
        reason = "Meter::write and flush both return Ok, and serde_json only fails here on a \
                  writer error, so there is no failure to propagate and no counter to correct"
    )]
    let _ = serde_json::to_writer(&mut meter, value);
    meter.0
}

fn describe_load_errors<P>(errors: &[(File<&str, P>, jaq_core::load::Error<&str>)]) -> String {
    errors
        .iter()
        .map(|(_, error)| match error {
            jaq_core::load::Error::Io(entries) => entries
                .iter()
                .map(|(name, message)| format!("{name}: {message}"))
                .collect::<Vec<_>>()
                .join("; "),
            // `Expect::as_str` panics for non-standard delimiters, so lex errors are described
            // structurally instead. An untrusted filter must never be able to abort the process.
            jaq_core::load::Error::Lex(entries) => entries
                .iter()
                .map(|(expected, found)| format!("expected {expected:?} near {found:?}"))
                .collect::<Vec<_>>()
                .join("; "),
            jaq_core::load::Error::Parse(entries) => entries
                .iter()
                .map(|(expected, found)| format!("expected {} near {found:?}", expected.as_str()))
                .collect::<Vec<_>>()
                .join("; "),
        })
        .collect::<Vec<_>>()
        .join("; ")
}

type CompileErrors<'a, P> = (File<&'a str, P>, Vec<jaq_core::compile::Error<&'a str>>);

fn describe_compile_errors<P>(errors: &[CompileErrors<'_, P>]) -> String {
    errors
        .iter()
        .flat_map(|(_, entries)| entries.iter())
        .map(|(symbol, undefined)| format!("undefined {} {symbol:?}", undefined.as_str()))
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_header_releases_binding_copies_and_orders_last_appearances() {
        let (mut opts, _) = options(
            &[
                "--arg", "s", "first", "--arg", "t", "two", "--arg", "s", "last", "$s",
            ]
            .map(str::to_owned),
        )
        .expect("valid bindings");
        let expected = serde_json::to_vec(&("$s", false, [("t", "two"), ("s", "last")]))
            .expect("expected header");
        let binding_bytes: usize = opts
            .bindings
            .iter()
            .map(|(name, value)| name.len() + value.len())
            .sum();
        let limit = expected.len() + 1;
        assert!(binding_bytes > 1);
        assert!(expected.len() + binding_bytes > limit);
        let budget = Budget::start(dekopon_process::Limits {
            max_value_bytes: limit as u64,
            ..dekopon_process::Limits::default()
        });
        let (header, charge) =
            request_header(&mut opts, &budget).expect("one retained header fits");
        assert_eq!(header, expected);
        assert!(
            opts.bindings.is_empty(),
            "bindings must not coexist with the charged header"
        );
        assert_eq!(budget.value_bytes(), header.len() as u64);
        drop(charge);
        assert_eq!(budget.value_bytes(), 0);
    }

    #[test]
    fn slurp_refuses_an_oversized_document_before_finishing_its_parse() {
        let mut input = PipeReader::from_bytes(
            format!("\"{}\"", "x".repeat(100_000)).into_bytes(),
            None,
            crate::interp::telemetry::stage_read,
        );
        let mut budget = Budget::start(dekopon_process::Limits {
            max_value_bytes: 64,
            ..dekopon_process::Limits::default()
        });
        let mut source = PipeSource::new(&mut input, &mut budget);
        let parsed = serde_json::from_reader::<_, Value>(&mut source);
        assert!(parsed.is_err());
        assert!(matches!(
            source.failure,
            Some(LimitExceeded::ValueBytes { maximum: 64 })
        ));
        assert!(
            source.offset <= 64,
            "parser consumed {} bytes",
            source.offset
        );
        drop(source);
        assert_eq!(budget.value_bytes(), 0);
    }

    #[test]
    fn emitted_output_releases_its_charge() {
        let (sender, receiver) = sync_channel(2);
        sender
            .send(ReadOutput::Value(Value::from("retained")))
            .unwrap();
        sender.send(ReadOutput::Done).unwrap();
        let mut budget = Budget::start(dekopon_process::Limits::default());
        let mut output = Vec::new();
        collect(&receiver, &mut budget, false, &mut |bytes| {
            output.extend_from_slice(bytes);
            Ok(true)
        })
        .expect("collect output");
        assert_eq!(output, b"\"retained\"\n");
        assert_eq!(budget.value_bytes(), 0);
    }
}
