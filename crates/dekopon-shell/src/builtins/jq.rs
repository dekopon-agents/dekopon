use crate::interp::telemetry::StageObservation;
use dekopon_process::pipe::{PipeReader, ReadOutcome};
use dekopon_process::{ExitCode, LimitExceeded, ThreadName};
use std::{
    io::{self, Read as _, Write as _},
    sync::mpsc::{RecvTimeoutError, sync_channel},
    time::Duration,
};

use clap::{Arg, ArgAction, Command as ClapCommand};
use jaq_core::{
    Compiler, Ctx, Exn, Vars, data,
    load::{
        self, Arena, File, Loader,
        lex::{Lexer, StrPart, Tok, Token},
        parse::{BinaryOp, Def, Term},
    },
    native::{bome, run, v},
};
use jaq_json::{Num, Rc, Val};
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
    let header =
        serde_json::to_vec(&(&opts.filter, opts.slurp && !opts.null_input, &opts.bindings))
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
    Bytes(Vec<u8>),
    Done,
    Failed(io::Error),
}

const CHUNK_BYTES: usize = 8 * 1024;

fn read_outputs(mut stdout: impl io::Read, sender: &std::sync::mpsc::SyncSender<ReadOutput>) {
    let mut chunk = [0; CHUNK_BYTES];
    let end = loop {
        match stdout.read(&mut chunk) {
            Ok(0) => break ReadOutput::Done,
            Ok(count) => {
                if sender
                    .send(ReadOutput::Bytes(chunk[..count].to_vec()))
                    .is_err()
                {
                    return;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => break ReadOutput::Failed(error),
        }
    };
    let _sent = sender.send(end);
}

fn collect(
    receiver: &std::sync::mpsc::Receiver<ReadOutput>,
    budget: &mut Budget,

    raw: bool,
    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<bool, CommandFailure> {
    let mut line = Vec::new();
    let mut charge = budget.charge_value_bytes(0)?;
    loop {
        let wait = budget
            .remaining()
            .min(Duration::from_secs(1))
            .max(Duration::from_millis(1));
        match receiver.recv_timeout(wait) {
            Ok(ReadOutput::Bytes(bytes)) => {
                for part in bytes.split_inclusive(|byte| *byte == b'\n') {
                    let text = part.strip_suffix(b"\n").unwrap_or(part);
                    charge.grow(text.len() as u64)?;
                    line.extend_from_slice(text);
                    if text.len() == part.len() {
                        continue;
                    }
                    budget.charge_step()?;
                    let mut result = std::mem::take(&mut line);
                    if raw && result.starts_with(b"\"") {
                        let encoded = result.len();
                        result = serde_json::from_slice::<String>(&result)
                            .map_err(|error| {
                                CommandFailure::failed(format!(
                                    "jq: invalid worker output: {error}"
                                ))
                            })?
                            .into_bytes();
                        charge.shrink((encoded - result.len()) as u64);
                    }
                    if !emit(&result)? || !emit(b"\n")? {
                        return Ok(false);
                    }
                    charge = budget.charge_value_bytes(0)?;
                }
            }
            Ok(ReadOutput::Failed(error)) => {
                return Err(CommandFailure::failed(format!(
                    "jq: could not read worker output: {error}"
                )));
            }
            Ok(ReadOutput::Done) if !line.is_empty() => {
                return Err(CommandFailure::failed(
                    "jq: invalid worker output: it stopped in the middle of a result",
                ));
            }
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
                move || -> Result<(), CommandFailure> {
                    let mut stdin = io::BufWriter::new(stdin);
                    stdin.write_all(&header).map_err(input_error)?;
                    stdin.write_all(b"\n").map_err(input_error)?;
                    if opts.null_input {
                        stdin.write_all(b"null\n").map_err(input_error)?;
                        stdin.flush().map_err(input_error)?;
                        return Ok(());
                    }
                    while let ReadOutcome::Bytes(chunk) = input.read(input_budget.tree())? {
                        stdin.write_all(&chunk).map_err(input_error)?;
                        stdin.flush().map_err(input_error)?;
                        input_budget.charge_step()?;
                    }
                    stdin.flush().map_err(input_error)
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
        let reader = reader_permit
            .spawn(scope, READER_THREAD, move || read_outputs(stdout, &sender))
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
        match written {
            Ok(written) => written?,
            Err(_) => return Err(CommandFailure::failed("jq: worker input writer panicked")),
        }
        result.map(|_| ())
    })
}

fn unstarted(error: io::Error) -> CommandFailure {
    CommandFailure::failed(format!("jq: could not start a worker thread: {error}"))
}

fn input_error(error: io::Error) -> CommandFailure {
    CommandFailure::failed(format!("jq: could not send worker input: {error}"))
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
    let functions = jaq_core::funs()
        .chain(jaq_std::funs().filter(|(name, ..)| !HOST_REACHING_FILTERS.contains(name)))
        .chain(jaq_json::funs().map(|(name, arguments, run)| match name {
            "tojson" => (WRITE_JSON, arguments, run),
            _ => (name, arguments, run),
        }))
        .chain([run((SHORTEN, v(0), |(_, mut value)| {
            each_number(&mut value, shorten);
            bome(Ok(value))
        }))]);

    let arena = Arena::default();
    let load = |code| Loader::new(definitions()).load(&arena, File { code, path: () });
    let formatted = with_text_format(filter);
    let modules = load(&formatted)
        // The filter as it was written fails the same way, and its error quotes what was written.
        .or_else(|_rewritten| load(filter))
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
        let mut input = input.map_err(|error| {
            WorkerFailure::InvalidInput(format!("jq: invalid JSON input: {error}"))
        })?;
        each_number(&mut input, keep_as_written);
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

const SHORTEN: &str = "_shorten";
const WRITE_JSON: &str = "_tojson";

fn definitions() -> impl Iterator<Item = Def<&'static str>> {
    let call = |name| Box::new(Term::Call(name, Vec::new()));
    let shortened = move |body| Term::BinOp(call(SHORTEN), BinaryOp::Pipe(None), Box::new(body));
    let write_json = Def {
        name: "tojson",
        args: Vec::new(),
        body: shortened(*call(WRITE_JSON)),
    };
    std::iter::once(write_json)
        .chain(jaq_core::defs())
        .chain(jaq_std::defs())
        .chain(jaq_json::defs())
        .map(move |def| match def.name {
            "tostring" | TEXT_FORMAT | "@sh" => Def {
                body: shortened(def.body),
                ..def
            },
            _ => def,
        })
}

const TEXT_FORMAT: &str = "@text";

// jaq formats `"\(…)"` with a step of its own that no definition replaces, while `@text "\(…)"`,
// which means the same, calls the definition above.
fn with_text_format(filter: &str) -> String {
    let mut strings = Vec::new();
    if let Ok(tokens) = Lexer::new(filter).lex() {
        plain_interpolations(&tokens, &mut strings);
    }
    let mut formatted = String::with_capacity(filter.len());
    let mut copied = 0;
    for string in strings {
        let start = load::span(filter, string).start;
        formatted.push_str(&filter[copied..start]);
        formatted.push_str(TEXT_FORMAT);
        copied = start;
    }
    formatted + &filter[copied..]
}

fn plain_interpolations<'a>(tokens: &[Token<&'a str>], found: &mut Vec<&'a str>) {
    let mut formatted = false;
    for Token(text, kind) in tokens {
        match kind {
            Tok::Str(parts) => {
                let mut plain = !formatted;
                for part in parts {
                    if let StrPart::Term(term) = part {
                        if std::mem::take(&mut plain) {
                            found.push(text);
                        }
                        plain_interpolations(std::slice::from_ref(term), found);
                    }
                }
            }
            Tok::Block(tokens) => plain_interpolations(tokens, found),
            Tok::Word | Tok::Var | Tok::Fmt | Tok::Num | Tok::Sym => {}
        }
        formatted = matches!(kind, Tok::Fmt);
    }
}

fn each_number(value: &mut Val, change: fn(&mut Num)) {
    match value {
        Val::Num(number) => change(number),
        Val::Arr(items) => {
            for item in Rc::make_mut(items) {
                each_number(item, change);
            }
        }
        Val::Obj(fields) => {
            for field in Rc::make_mut(fields).values_mut() {
                each_number(field, change);
            }
        }
        Val::Null | Val::Bool(_) | Val::TStr(_) | Val::BStr(_) => {}
    }
}

fn whole(number: &Num) -> Option<i64> {
    match number {
        Num::Float(float)
            if float.fract() == 0.0
                && float.abs() <= 1e17
                && !(*float == 0.0 && float.is_sign_negative()) =>
        {
            float.to_string().parse().ok()
        }
        Num::Float(_) | Num::Int(_) | Num::BigInt(_) | Num::Dec(_) => None,
    }
}

fn shorten(number: &mut Num) {
    if let Some(whole) = whole(number) {
        *number = Num::from_integral(whole);
    }
}

fn keep_as_written(number: &mut Num) {
    if whole(number).is_some() {
        *number = Num::Dec(Rc::new(number.to_string()));
    }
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
    if let Some(whole) = whole(number) {
        return Ok(Value::Number(whole.into()));
    }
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
    fn emitted_output_releases_its_charge() {
        let (sender, receiver) = sync_channel(2);
        sender
            .send(ReadOutput::Bytes(b"\"retained\"\n".to_vec()))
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

    fn collect_chunks(chunks: &[&[u8]], max_value_bytes: u64) -> Result<Vec<u8>, CommandFailure> {
        let (sender, receiver) = sync_channel(chunks.len() + 1);
        for chunk in chunks {
            sender.send(ReadOutput::Bytes(chunk.to_vec())).unwrap();
        }
        sender.send(ReadOutput::Done).unwrap();
        let mut budget = Budget::start(dekopon_process::Limits {
            max_value_bytes,
            ..dekopon_process::Limits::default()
        });
        let mut output = Vec::new();
        collect(&receiver, &mut budget, false, &mut |bytes| {
            output.extend_from_slice(bytes);
            Ok(true)
        })
        .map(|_| output)
    }

    #[test]
    fn each_result_is_charged_alone_however_its_bytes_arrive() {
        let whole: &[&[u8]] = &[b"[1,2]\n[3,4]\n"];
        let split: &[&[u8]] = &[b"[1,", b"2]\n[3", b",4]", b"\n"];
        for chunks in [whole, split] {
            assert_eq!(collect_chunks(chunks, 5).unwrap(), b"[1,2]\n[3,4]\n");
            assert_eq!(
                collect_chunks(chunks, 4),
                Err(LimitExceeded::ValueBytes { maximum: 4 }.into())
            );
        }
    }

    #[test]
    fn a_result_is_charged_before_its_newline_arrives() {
        assert_eq!(
            collect_chunks(&[b"[1,2]"], 4),
            Err(LimitExceeded::ValueBytes { maximum: 4 }.into())
        );
    }

    #[test]
    fn a_result_cut_off_before_its_newline_is_an_error() {
        assert_eq!(
            collect_chunks(&[b"[1,2]\n", b"[3"], 64),
            Err(CommandFailure::failed(
                "jq: invalid worker output: it stopped in the middle of a result"
            ))
        );
    }
}
