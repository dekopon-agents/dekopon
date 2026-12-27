use crate::interp::telemetry::StageObservation;
use dekopon_process::LimitExceeded;
use dekopon_process::pipe::{PipeReader, ReadOutcome};
use std::io::{self, Read};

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
use crate::limits::Budget;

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
    "regex classes and case-insensitive matching are ASCII-only; ",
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

#[derive(Debug, thiserror::Error)]
#[error("{0:?}")]
struct Stopped(LimitExceeded);

fn stopped(limit: LimitExceeded) -> io::Error {
    io::Error::other(Stopped(limit))
}

struct Input<'a> {
    reader: &'a mut PipeReader<StageObservation>,
    budget: Budget,
    chunk: io::Cursor<Vec<u8>>,
}

impl Read for Input<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            let read = self.chunk.read(buffer)?;
            if read > 0 || buffer.is_empty() {
                return Ok(read);
            }
            match self.reader.read(self.budget.tree()).map_err(stopped)? {
                ReadOutcome::Bytes(chunk) => {
                    self.budget.charge_step().map_err(stopped)?;
                    self.chunk = io::Cursor::new(chunk);
                }
                ReadOutcome::End => return Ok(0),
            }
        }
    }
}

fn unread(error: serde_json::Error) -> CommandFailure {
    match io::Error::from(error).downcast() {
        Ok(Stopped(limit)) => limit.into(),
        Err(error) => CommandFailure::usage(format!("jq: invalid JSON input: {error}")),
    }
}

pub(crate) fn stream(
    opts: Options,
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,
    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    let Options {
        filter,
        bindings,
        raw,
        null_input,
        slurp,
    } = opts;
    let documents = serde_json::Deserializer::from_reader(Input {
        reader,
        budget: budget.fork(),
        chunk: io::Cursor::default(),
    })
    .into_iter::<Val>();
    let inputs: Box<dyn Iterator<Item = Result<Val, serde_json::Error>>> = if null_input {
        Box::new(std::iter::once(Ok(Val::Null)))
    } else if slurp {
        Box::new(std::iter::once_with(|| documents.collect()))
    } else {
        Box::new(documents)
    };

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
    let formatted = with_text_format(&filter);
    let modules = load(&formatted)
        // The filter as it was written fails the same way, and its error quotes what was written.
        .or_else(|_rewritten| load(&filter))
        .map_err(|errors| {
            CommandFailure::failed(format!(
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
            CommandFailure::failed(format!(
                "jq: invalid filter: {}",
                describe_compile_errors(&errors)
            ))
        })?;

    for input in inputs {
        let mut input = input.map_err(unread)?;
        each_number(&mut input, keep_as_written);
        let context = Ctx::<data::JustLut<Val>>::new(
            &compiled.lut,
            Vars::new(bindings.iter().map(|(_, value)| Val::from(value.clone()))),
        );
        for result in compiled.id.run((context, input)) {
            let produced = result
                .map_err(describe_exception)
                .map_err(CommandFailure::failed)?;
            let value = convert(&produced, 0).map_err(CommandFailure::failed)?;
            drop(produced);
            let printed = match (raw, value) {
                (true, Value::String(text)) => text.into_bytes(),
                (_, value) => serde_json::to_vec(&value).map_err(|error| {
                    CommandFailure::failed(format!("jq: could not write output: {error}"))
                })?,
            };
            budget.charge_step()?;
            if !emit(&printed)? || !emit(b"\n")? {
                return Ok(());
            }
        }
    }
    budget.check_deadline()?;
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
