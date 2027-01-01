use std::{cell::Cell, collections::BTreeSet};

use crate::interp::telemetry::StageObservation;
use dekopon_process::{
    LimitExceeded,
    pipe::{PipeReader, ReadOutcome},
};

use clap::{Arg, ArgAction, Command as ClapCommand};
use hifijson::{
    IterLexer, Read, SliceLexer,
    escape::Lex as _,
    num::{self, LexWrite},
    str::LexWrite as _,
    token::{Expect, Lex},
    value::{Value, parse_bounded},
};
use jaq_core::{
    Bind, Compiler, Ctx, Exn, Native, ValT, Vars, data,
    load::{
        self, Arena, File, Loader,
        lex::StrPart,
        parse::{BinaryOp, Def, Pattern, Term},
    },
    native::{bome, run, unary, v},
    path::{Opt, Part, Path},
};
use jaq_json::{Num, Rc, Val};
use serde::{
    Serialize, Serializer,
    ser::{Error as _, SerializeMap},
};
use serde_json::value::RawValue;

use super::{CommandFailure, files, named_files, parse_flags};
use crate::limits::Budget;

const HOST_REACHING_FILTERS: &[&str] = &["env", "now"];

macro_rules! flags {
    () => {
        "-r -R -c -n -s --arg NAME VALUE"
    };
}

const FLAGS: &str = flags!();

pub(crate) const HELP: &str = concat!(
    flags!(),
    " (long forms: --raw-output --raw-input --compact-output --null-input --slurp)\n",
    "Input comes from the pipe, or from the FILE operands after the filter, read as one stream.\n",
    "Use -R for one string per line without the line feed. ",
    "`jq -Rs . draft.txt` buffers the whole file as one string, including final newlines.\n",
    "`echo '[{\"value\":1e3},{\"value\":5}]' | jq 'max_by(.value)'` ",
    "picks the record with the largest number, `{\"value\":1e3}` (1000).\n",
    "`echo '[1,\"a\"]' | jq -r '@tsv'` prints an array of scalars as one tab-separated row. ",
    "Use @csv for comma-separated rows.\n",
    "Unlike jq: each JSON result prints on one line, with or without -c; ",
    "calculations can lose precision (100000000000000000001 / 1 prints 1e+20), ",
    "and even negation can round large IDs; ",
    "regex classes and case-insensitive matching are ASCII-only; ",
    "debug and stderr print nothing extra; a failing filter exits 1, not 5.\n",
    "Refused: every other flag (--argjson -e -j -S ...); ",
    "input inputs now env $ENV IN INDEX tostream; regex look-around."
);

pub(crate) fn valid_name(name: &str) -> bool {
    let mut chars = name.bytes();
    matches!(chars.next(), Some(b'a'..=b'z' | b'A'..=b'Z' | b'_'))
        && chars.all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

pub(crate) struct Options {
    filter: String,
    bindings: Vec<(String, String)>,
    raw_output: bool,
    pub(crate) input: Input,
}

pub(crate) enum Input {
    Null,
    Json { slurp: bool },
    Raw { slurp: bool },
}

pub(crate) fn options(arguments: &[String]) -> Result<(Options, Vec<String>), CommandFailure> {
    let mut grammar = ClapCommand::new("jq");
    for (short, long) in [
        ('r', "raw-output"),
        ('R', "raw-input"),
        ('c', "compact-output"),
        ('n', "null-input"),
        ('s', "slurp"),
    ] {
        grammar = grammar.arg(
            Arg::new(long)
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
    let slurp = matches.get_flag("slurp");
    let input = if matches.get_flag("null-input") {
        Input::Null
    } else if matches.get_flag("raw-input") {
        Input::Raw { slurp }
    } else {
        Input::Json { slurp }
    };
    Ok((
        Options {
            filter: matches
                .get_one::<String>("filter")
                .cloned()
                .unwrap_or_default(),
            bindings,
            raw_output: matches.get_flag("raw-output"),
            input,
        },
        named_files(&matches),
    ))
}

const MAX_DEPTH: usize = 128;

fn scalar_boundary(next: Option<u8>) -> bool {
    matches!(
        next,
        None | Some(b' ' | b'\t' | b'\r' | b'\n' | b'[' | b'{' | b'"')
    )
}

fn input_bytes(
    reader: &mut PipeReader<StageObservation>,
    mut budget: Budget,
) -> impl Iterator<Item = Result<u8, LimitExceeded>> {
    let mut chunk = Vec::new().into_iter();
    std::iter::from_fn(move || {
        loop {
            if let Some(byte) = chunk.next() {
                return Some(Ok(byte));
            }
            match reader.read(budget.tree()) {
                Ok(ReadOutcome::Bytes(bytes)) => {
                    if let Err(limit) = budget.charge_step() {
                        return Some(Err(limit));
                    }
                    chunk = bytes.into_iter();
                }
                Ok(ReadOutcome::End) => return None,
                Err(limit) => return Some(Err(limit)),
            }
        }
    })
}

fn raw_string(
    bytes: impl Iterator<Item = Result<u8, LimitExceeded>>,
) -> Result<Val, CommandFailure> {
    let bytes = bytes.collect::<Result<Vec<_>, _>>()?;
    String::from_utf8(bytes)
        .map(Val::from)
        .map_err(|error| CommandFailure::failed(format!("jq: {error}. Use UTF-8 text with -R.")))
}

fn documents(
    bytes: impl Iterator<Item = Result<u8, LimitExceeded>>,
    position: &Cell<(usize, usize)>,
) -> impl Iterator<Item = Result<Val, CommandFailure>> {
    let bytes = bytes.inspect(|byte| {
        if let Ok(byte) = byte {
            let (line, column) = position.get();
            position.set(if *byte == b'\n' {
                (line + 1, 0)
            } else {
                (line, column + 1)
            });
        }
    });
    let mut lexer = IterLexer::new(bytes.fuse());
    std::iter::from_fn(move || {
        let parsed = lexer.ws_peek().map(|next| {
            let value = parse_bounded(MAX_DEPTH, next, &mut lexer)?;
            if matches!(value, Value::Number(_) | Value::Bool(_) | Value::Null)
                && lexer.error.is_none()
                && !scalar_boundary(lexer.peek_next())
            {
                return Err(hifijson::Error::Token(hifijson::Expect::Eof));
            }
            Ok(value)
        });
        if let Some(limit) = lexer.error.take() {
            return Some(Err(CommandFailure::from(limit)));
        }
        Some(parsed?.map(input_value).map_err(|error| {
            let (line, column) = position.get();
            CommandFailure::usage(format!(
                "jq: invalid JSON input: {error} at line {line} column {column}"
            ))
        }))
    })
}

fn input_value<N: Into<String>, S: Into<String>>(value: Value<N, S>) -> Val {
    match value {
        Value::Null => Val::Null,
        Value::Bool(flag) => Val::Bool(flag),
        Value::String(text) => Val::from(text.into()),
        Value::Number((text, parts)) => written_number(text.into(), parts),
        Value::Array(items) => items.into_iter().map(input_value).collect(),
        Value::Object(fields) => Val::obj(
            fields
                .into_iter()
                .map(|(key, value)| (Val::from(key.into()), input_value(value)))
                .collect(),
        ),
    }
}

fn written_number(text: String, parts: num::Parts) -> Val {
    if parts.is_int()
        && text != "-0"
        && let Some(integer) = Num::from_str_radix(&text, 10)
    {
        return Val::Num(integer);
    }
    Val::Num(Num::Dec(Rc::new(text)))
}

fn unpadded(text: &str) -> &str {
    let digits = text.trim_start_matches('0');
    if digits.starts_with(|c: char| c.is_ascii_digit()) {
        digits
    } else {
        &text[(text.len() - digits.len()).saturating_sub(1)..]
    }
}

fn text_number(lexer: &mut SliceLexer<'_>) -> Result<Val, num::Error> {
    let sign = match lexer.peek_next() {
        Some(b'+' | b'-') => lexer.take_next(),
        _ => None,
    };
    let (digits, parts) = lexer
        .num_string_with(num::Num::unsigned_digits())
        .validated()?;
    let digits = unpadded(digits);
    let text = if sign == Some(b'-') {
        format!("-{digits}")
    } else {
        digits.into()
    };
    Ok(written_number(text, parts))
}

fn next_token(lexer: &mut SliceLexer<'_>) -> Option<u8> {
    while lexer.ws_peek() == Some(b'#') {
        lexer.skip_until(|c| c == b'\n');
    }
    lexer.peek_next()
}

fn json_text(next: u8, lexer: &mut SliceLexer<'_>, depth: usize) -> Result<Val, hifijson::Error> {
    let remaining = depth.checked_sub(1).ok_or(hifijson::Error::Depth)?;
    match next {
        b'[' => {
            let mut array = Vec::new();
            lexer.discarded().seq(b']', next_token, |next, lexer| {
                array.push(json_text(next, lexer, remaining)?);
                Ok::<_, hifijson::Error>(())
            })?;
            Ok(Val::Arr(Rc::new(array)))
        }
        b'{' => {
            let mut object = jaq_json::Map::default();
            lexer.discarded().seq(b'}', next_token, |next, lexer| {
                let key = json_text(next, lexer, remaining)?;
                lexer.expect(next_token, b':').ok_or(Expect::Colon)?;
                let next = next_token(lexer).ok_or(Expect::Value)?;
                object.insert(key, json_text(next, lexer, remaining)?);
                Ok::<_, hifijson::Error>(())
            })?;
            Ok(Val::obj(object))
        }
        b'I' | b'+' if lexer.strip_prefix(b"Infinity") || lexer.strip_prefix(b"+Infinity") => {
            Ok(Val::from(f64::INFINITY))
        }
        b'-' if lexer.strip_prefix(b"-Infinity") => Ok(Val::from(f64::NEG_INFINITY)),
        b'N' if lexer.strip_prefix(b"NaN") => Ok(Val::from(f64::NAN)),
        b'0'..=b'9' | b'+' | b'-' => Ok(text_number(lexer)?),
        b'b' if lexer.strip_prefix(b"b\"") => {
            let bytes = lexer.str_fold(
                Vec::new(),
                |part, bytes| {
                    bytes.extend_from_slice(part);
                    Ok::<_, hifijson::str::Error>(())
                },
                |lexer, bytes| {
                    use hifijson::escape::Error;
                    let escape = lexer.take_next().ok_or(Error::Eof)?;
                    match escape {
                        b'x' => bytes.push(lexer.hex()?),
                        b'u' => return Err(Error::InvalidKind(escape).into()),
                        c => bytes.extend_from_slice(
                            lexer.escape(c)?.encode_utf8(&mut [0; 4]).as_bytes(),
                        ),
                    }
                    Ok(())
                },
            )?;
            Ok(Val::byte_str(bytes))
        }
        b'"' | b'n' | b't' | b'f' => parse_bounded(depth, next, lexer).map(input_value),
        _ => Err(Expect::Value.into()),
    }
}

fn fromjson<'a>(value: Val) -> jaq_core::ValXs<'a, Val> {
    let bytes = match value.try_as_utf8_bytes_owned() {
        Ok(bytes) => bytes,
        Err(error) => return bome(Err(error)),
    };
    let results = jaq_json::bytes_valrs(bytes, |text| {
        let mut lexer = SliceLexer::new(text);
        Box::new(std::iter::from_fn(move || {
            let next = next_token(&mut lexer)?;
            let parsed = json_text(next, &mut lexer, MAX_DEPTH);
            let suffix = lexer.peek_next();
            let result = match parsed {
                Ok(Val::Num(_)) if suffix != Some(b'#') && !scalar_boundary(suffix) => {
                    Err(Expect::Value.into())
                }
                result => result,
            };
            Some(result.map_err(|error| {
                let offset = text.len() - lexer.as_slice().len();
                jaq_json::Error::str(format_args!(
                    "cannot parse {value} as JSON: byte offset {offset}: {error}"
                ))
            }))
        }))
    });
    Box::new(results.map(|result| result.map_err(Exn::from)))
}

fn tonumber(value: Val) -> jaq_json::ValR {
    if let Val::Num(_) = value {
        return Ok(value);
    }
    let bytes = value.try_as_utf8_bytes_owned()?;
    let mut lexer = SliceLexer::new(&bytes);
    lexer.eat_whitespace();
    match text_number(&mut lexer) {
        Ok(number) if lexer.ws_peek().is_none() => Ok(number),
        Ok(_) | Err(num::Error::ExpectedDigit) => Err(jaq_json::Error::str(format_args!(
            "tonumber expects one number, for example 1.10, got {value}"
        ))),
    }
}

fn from_entries(entries: Val) -> jaq_json::ValR {
    let keys = ["key", "Key", "name"].map(Val::utf8_str);
    let fallback = Val::utf8_str("Name");
    let [lower, upper] = ["value", "Value"].map(Val::utf8_str);
    let mut object = jaq_json::Map::default();
    for entry in entries.values() {
        let entry = entry?;
        let Val::Obj(fields) = entry else {
            return Err(row_error(
                &entry,
                "is not an entry. Use an object with a string key.",
            ));
        };
        let key = keys
            .iter()
            .filter_map(|field| fields.get(field))
            .find(|key| key.as_bool())
            .or_else(|| fields.get(&fallback))
            .unwrap_or(&Val::Null);
        if !matches!(key, Val::TStr(_)) {
            return Err(row_error(key, "cannot be an object key. Use a string."));
        }
        let value = fields.get(&lower).or_else(|| fields.get(&upper));
        object.insert(key.clone(), value.cloned().unwrap_or(Val::Null));
    }
    Ok(Val::obj(object))
}

fn join(value: Val, separator: Val) -> jaq_json::ValR {
    let mut result = Val::utf8_str("");
    for (index, field) in value.values().enumerate() {
        let mut field = field?;
        if index != 0 {
            result = (result + separator.clone())?;
        }
        match field {
            Val::Null => continue,
            Val::Arr(_) | Val::Obj(_) => {
                return Err(row_error(
                    &field,
                    "cannot be joined. Use an array of scalars.",
                ));
            }
            Val::Num(_) => shorten(&mut field),
            Val::Bool(_) | Val::TStr(_) | Val::BStr(_) => {}
        }
        result = (result + field.into_string())?;
    }
    Ok(result)
}

enum RowFormat {
    Csv,
    Tsv,
}

impl RowFormat {
    fn format(&self, value: Val) -> jaq_json::ValR {
        let (separator, name) = match self {
            Self::Csv => (',', "csv"),
            Self::Tsv => ('\t', "tsv"),
        };
        let Val::Arr(fields) = value else {
            return Err(row_error(
                &value,
                format_args!("cannot be {name}-formatted, only array"),
            ));
        };
        let mut row = String::new();
        for (index, field) in fields.iter().enumerate() {
            if index != 0 {
                row.push(separator);
            }
            match field {
                Val::Null => {}
                Val::Num(_) | Val::Bool(_) => {
                    let text =
                        serde_json::to_string(&Output(field, 0)).map_err(jaq_json::Error::str)?;
                    row.push_str(&text);
                }
                Val::TStr(bytes) => self.push_string(&mut row, &String::from_utf8_lossy(bytes)),
                Val::Arr(_) | Val::Obj(_) | Val::BStr(_) => {
                    return Err(row_error(field, "is not valid in a csv row"));
                }
            }
        }
        Ok(row.into())
    }

    fn push_string(&self, row: &mut String, text: &str) {
        match self {
            Self::Csv => {
                for part in text.split('"') {
                    row.push('"');
                    row.push_str(part);
                    row.push('"');
                }
            }
            Self::Tsv => {
                for ch in text.chars() {
                    match ch {
                        '\\' => row.push_str("\\\\"),
                        '\t' => row.push_str("\\t"),
                        '\r' => row.push_str("\\r"),
                        '\n' => row.push_str("\\n"),
                        ch => row.push(ch),
                    }
                }
            }
        }
    }
}

fn value_kind(value: &Val) -> &'static str {
    match value {
        Val::Null => "null",
        Val::Bool(_) => "boolean",
        Val::Num(_) => "number",
        Val::TStr(_) => "string",
        Val::BStr(_) => "byte string",
        Val::Arr(_) => "array",
        Val::Obj(_) => "object",
    }
}

fn row_error(value: &Val, reason: impl std::fmt::Display) -> jaq_json::Error {
    let kind = value_kind(value);
    const PREVIEW_BYTES: usize = 14;
    let mut preview = [0; PREVIEW_BYTES];
    let mut rest = preview.as_mut_slice();
    let len = match serde_json::to_writer(&mut rest, &Output(value, 0)) {
        Ok(()) => PREVIEW_BYTES - rest.len(),
        Err(error) if error.io_error_kind() == Some(std::io::ErrorKind::WriteZero) => {
            preview[PREVIEW_BYTES - 3..].copy_from_slice(b"...");
            PREVIEW_BYTES
        }
        Err(error) => return jaq_json::Error::str(error),
    };
    let text = String::from_utf8_lossy(&preview[..len]);
    jaq_json::Error::str(format_args!("{kind} ({text}) {reason}"))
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
        raw_output,
        input,
    } = opts;
    let position = Cell::new((1, 0));
    let bytes = input_bytes(reader, budget.fork());
    let inputs: Box<dyn Iterator<Item = Result<Val, CommandFailure>>> = match input {
        Input::Null => Box::new(std::iter::once(Ok(Val::Null))),
        Input::Raw { slurp: true } => Box::new(std::iter::once_with(|| raw_string(bytes))),
        Input::Raw { slurp: false } => {
            let mut bytes = bytes.peekable();
            Box::new(std::iter::from_fn(move || {
                bytes.peek()?;
                let line = bytes.by_ref().take_while(|byte| !matches!(byte, Ok(b'\n')));
                Some(raw_string(line))
            }))
        }
        Input::Json { slurp } => {
            let documents = documents(bytes, &position);
            if slurp {
                Box::new(std::iter::once_with(|| documents.collect()))
            } else {
                Box::new(documents)
            }
        }
    };

    let functions = jaq_core::funs()
        .chain(jaq_std::funs().filter(|(name, ..)| !HOST_REACHING_FILTERS.contains(name)))
        .chain(
            jaq_json::funs()
                .filter(|(name, ..)| *name != "fromjson")
                .map(|(name, arguments, run)| match name {
                    "has" => (HAS, arguments, run),
                    "tojson" => (WRITE_JSON, arguments, run),
                    _ => (name, arguments, run),
                }),
        )
        .chain([
            update_path(),
            run((OPEN_BOUND, v(0), |_| bome(Ok(Val::Null)))),
            run((CHECK_INDEX, v(1), |cv| unary(cv, checked_index))),
            run((CHECK_KEY, v(1), |cv| {
                unary(cv, |value, key| {
                    if !matches!(value, Val::Null) {
                        check_key(&value, &key)?;
                    }
                    Ok(key)
                })
            })),
            run(("fromjson", v(0), |(_, value)| fromjson(value))),
            run((NEGATIVE_ZERO, v(0), |_| {
                bome(Ok(Val::Num(Num::Dec(Rc::new("-0".into())))))
            })),
            run((CALCULATED, v(0), |(_, value)| bome(Ok(calculated(value))))),
            run(("tonumber", v(0), |(_, value)| bome(tonumber(value)))),
            run(("from_entries", v(0), |(_, value)| bome(from_entries(value)))),
            run(("join", v(1), |cv| unary(cv, join))),
            run(("@tsv", v(0), |(_, value)| {
                bome(RowFormat::Tsv.format(value))
            })),
            run(("@csv", v(0), |(_, value)| {
                bome(RowFormat::Csv.format(value))
            })),
            run((SHORTEN, v(0), |(_, mut value)| {
                shorten(&mut value);
                bome(Ok(value))
            })),
        ]);

    let arena = Arena::default();
    let main = filter_term(&filter).map(|mut body| {
        rewrite(&mut body, &arena, true, false);
        // Only the loader may call the entry point, or an undefined `_main` would recurse.
        [
            Def {
                name: "!filter",
                args: Vec::new(),
                body,
            },
            Def {
                name: "_main",
                args: Vec::new(),
                body: Term::Call("!filter", Vec::new()),
            },
        ]
    });
    let code = if main.is_some() { "_main" } else { &filter };
    let library = definitions()?.map(|mut def| {
        rewrite(&mut def.body, &arena, false, false);
        def
    });
    let modules = Loader::new(library.chain(main.into_iter().flatten()))
        .load(&arena, File { code, path: () })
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
        let input = input?;
        let context = Ctx::<data::JustLut<Val>>::new(
            &compiled.lut,
            Vars::new(bindings.iter().map(|(_, value)| Val::from(value.clone()))),
        );
        for result in compiled.id.run((context, input)) {
            let produced = result
                .map_err(describe_exception)
                .map_err(CommandFailure::failed)?;
            let printed = match (raw_output, &produced) {
                (true, Val::TStr(text)) => String::from_utf8_lossy(text).into_owned().into_bytes(),
                (_, value) => serde_json::to_vec(&Output(value, 0))
                    .map_err(|error| CommandFailure::failed(format!("jq: {error}")))?,
            };
            drop(produced);
            budget.charge_step()?;
            if !emit(&printed)? || !emit(b"\n")? {
                return Ok(());
            }
        }
    }
    budget.check_deadline()?;
    Ok(())
}

// A module header would bypass rewriting if we left the whole filter to the loader on parse failure.
fn filter_term(filter: &str) -> Option<Term<&str>> {
    use load::{Parser, lex::Token};
    let tokens = load::Lexer::new(filter).lex().ok()?;
    let body = match tokens.as_slice() {
        [Token("module", _), meta, Token(";", _), body @ ..]
            if Parser::new(std::slice::from_ref(meta))
                .parse(|p| p.term())
                .is_ok() =>
        {
            body
        }
        body => body,
    };
    Parser::new(body).parse(|p| p.term()).ok()
}

const SHORTEN: &str = "_shorten";
const WRITE_JSON: &str = "_tojson";
const CHECK_KEY: &str = "!check_key";
const OPEN_BOUND: &str = "!open_bound";
const CHECK_INDEX: &str = "!check_index";
const UPDATE_PATH: &str = "!update_path";
const FIRST: &str = "!first";
const HAS: &str = "!has";

fn checked_index(value: Val, key: Val) -> jaq_json::ValR {
    check_key(&value, &key)?;
    if let Val::Num(Num::Float(_) | Num::Dec(_)) = key
        && let Some(n) = jaq_std::ValT::as_f64(&key)
        && n.fract() == 0.0
        && (isize::MIN as f64..-(isize::MIN as f64)).contains(&n)
    {
        return Ok(Val::from(n as isize));
    }
    Ok(key)
}

fn check_key(value: &Val, key: &Val) -> Result<(), jaq_json::Error> {
    if matches!(value, Val::Obj(_)) && !matches!(key, Val::TStr(_))
        || matches!(value, Val::Null) && !matches!(key, Val::TStr(_) | Val::Num(_))
    {
        return Err(jaq_json::Error::str(format_args!(
            "Cannot index {} with {}",
            value_kind(value),
            value_kind(key)
        )));
    }
    Ok(())
}

fn update_path() -> jaq_core::native::Fun<data::JustLut<Val>> {
    (
        UPDATE_PATH,
        [Bind::Fun(())].into(),
        Native::<data::JustLut<Val>>::new(|(mut ctx, input)| {
            let (path, ctx) = ctx.pop_fun();
            path.run((ctx, input))
        })
        .with_paths(|(mut ctx, input)| {
            let (path, ctx) = ctx.pop_fun();
            path.paths((ctx, input))
        })
        .with_update(|(mut ctx, input), update| {
            let (path, ctx) = ctx.pop_fun();
            // Until jaq and the selector release the input, each append copies the entire container.
            Box::new(std::iter::once_with(move || {
                let paths = path
                    .paths((ctx, (input.clone(), Default::default())))
                    .map(|item| item.map(|(_, path)| path))
                    .collect::<Result<Vec<_>, _>>()?;
                let mut removals = BTreeSet::new();
                let multiple = paths.len() > 1;
                let root = paths.into_iter().try_fold(input, |root, path| {
                    let keys: Vec<_> = path.iter().take(MAX_DEPTH + 1).collect();
                    if keys.len() > MAX_DEPTH {
                        return Err(jaq_json::Error::str(format_args!(
                            "path exceeds {MAX_DEPTH} levels, use a shorter path"
                        ))
                        .into());
                    }
                    let removed = Cell::new(Vec::new());
                    let root = update_at(root, &keys, &update, multiple.then_some(&removed))?;
                    for mut path in removed.into_inner() {
                        path.reverse();
                        removals.insert(path);
                    }
                    Ok::<_, Exn<Val>>(root)
                })?;
                removals.into_iter().rev().try_fold(root, |root, path| {
                    let keys: Vec<_> = path.iter().rev().collect();
                    update_at(root, &keys, &|_| Box::new(std::iter::empty()), None)
                })
            }))
        }),
    )
}

fn array_position(index: isize, len: usize) -> isize {
    if index < 0 {
        len as isize + index
    } else {
        index
    }
}

fn update_at<'a>(
    root: Val,
    keys: &[&Val],
    update: &impl Fn(Val) -> jaq_core::ValXs<'a, Val>,
    removed: Option<&Cell<Vec<Vec<Val>>>>,
) -> jaq_json::ValX<'a> {
    let apply = |value: Val| {
        let Some(removed) = removed else {
            return update(value).next();
        };
        update(value.clone()).next().or_else(|| {
            let paths = match (keys.first(), &value) {
                (Some(Val::Obj(_)), Val::Arr(items)) => {
                    (0..items.len()).map(|i| vec![Val::from(i)]).collect()
                }
                (Some(Val::Obj(_)), _) => return None,
                _ => vec![Vec::new()],
            };
            removed.set(paths);
            Some(Ok(value))
        })
    };
    let Some((&key, rest)) = keys.split_last() else {
        return Ok(apply(root).transpose()?.unwrap_or(Val::Null));
    };
    if !matches!((&root, key), (Val::Null, Val::Obj(_))) {
        check_key(&root, key)?;
    }
    let missing = match (&root, key) {
        (Val::Null, _) => true,
        (Val::Obj(fields), _) => !fields.contains_key(key),
        (Val::Arr(items), Val::Num(number)) => number
            .as_isize()
            .is_some_and(|i| !(0..items.len() as isize).contains(&array_position(i, items.len()))),
        _ => false,
    };
    if missing {
        let Some(mut value) = update(Val::Null).next().transpose()? else {
            return Ok(root);
        };
        for key in rest {
            value = insert_missing(Val::Null, key, value)?;
        }
        return Ok(insert_missing(root, key, value)?);
    }
    let root = root.map_index(key, Opt::Essential, |child| {
        if rest.is_empty() {
            apply(child)
        } else {
            Some(update_at(child, rest, update, removed))
        }
        .into_iter()
    })?;
    if let Some(removed) = removed {
        let mut paths = removed.take();
        for path in &mut paths {
            match (&root, key) {
                (Val::Arr(items), Val::Num(number)) if let Some(i) = number.as_isize() => {
                    path.push(Val::from(array_position(i, items.len())));
                }
                (Val::Arr(items), Val::Obj(slice)) => {
                    if let Some(Val::Num(Num::Int(index))) = path.last_mut()
                        && let Some(Val::Num(start)) = slice.get(&Val::utf8_str("start"))
                        && let Some(start) = start.as_isize()
                    {
                        *index += array_position(start, items.len()).max(0);
                    }
                }
                _ => path.push(key.clone()),
            }
        }
        removed.set(paths);
    }
    Ok(root)
}

fn insert_missing(root: Val, key: &Val, value: Val) -> jaq_json::ValR {
    match (root, key) {
        (Val::Null, Val::TStr(_)) => Val::from_map([(key.clone(), value)]),
        (Val::Obj(mut fields), Val::TStr(_)) => {
            Rc::make_mut(&mut fields).insert(key.clone(), value);
            Ok(Val::Obj(fields))
        }
        (root @ (Val::Null | Val::Arr(_)), Val::Num(number)) => {
            let index = number
                .as_isize()
                .and_then(|i| usize::try_from(i).ok())
                .ok_or_else(|| jaq_json::Error::str(format_args!("index {key} out of bounds")))?;
            let mut array = if let Val::Arr(items) = root {
                items
            } else {
                Rc::default()
            };
            let items = Rc::make_mut(&mut array);
            items
                .try_reserve(index + 1 - items.len())
                .map_err(|error| {
                    jaq_json::Error::str(format_args!(
                        "cannot grow array to index {index}: {error}. Use a smaller index."
                    ))
                })?;
            items.resize(index, Val::Null);
            items.push(value);
            Ok(Val::Arr(array))
        }
        (root, _) => Err(jaq_json::Error::index(root, key.clone())),
    }
}

const BUILTIN_DEFS: &str = r"
    def flatten($depth):
        if $depth > 0 then map(if isarray then flatten($depth - 1)[] else . end) end;
    def delpaths($paths):
        def reachable($path):
            reduce $path[] as $key (.; select(. != null) | .[$key]) | $path;
        getpath(reachable($paths[])) |= empty;
    def del(f): delpaths([path(f)]);
";

fn definitions<'s>() -> Result<impl Iterator<Item = Def<&'s str>>, CommandFailure> {
    let call = |name| Box::new(Term::Call(name, Vec::new()));
    let shortened = move |body| Term::BinOp(call(SHORTEN), BinaryOp::Pipe(None), Box::new(body));
    let write_json = Def {
        name: "tojson",
        args: Vec::new(),
        body: shortened(*call(WRITE_JSON)),
    };
    let has = Def {
        name: "has",
        args: vec!["$key"],
        body: Term::Call(HAS, vec![Term::Call(CHECK_KEY, vec![Term::Var("$key")])]),
    };
    let first = Def {
        name: FIRST,
        args: vec!["f"],
        body: Term::Call("first", vec![*call("f")]),
    };
    let builtins = load::parse(BUILTIN_DEFS, |parser| parser.defs())
        .ok_or_else(|| CommandFailure::failed("jq: invalid builtin definitions"))?;
    Ok([write_json, has, first]
        .into_iter()
        .chain(
            jaq_core::defs()
                .filter(|def| !matches!(def.name, "join" | "from_entries" | "del" | "delpaths")),
        )
        .chain(jaq_std::defs().filter(|def| def.name != "flatten" || def.args.is_empty()))
        .chain(jaq_json::defs().filter(|def| def.name != "tonumber"))
        .chain(builtins)
        .map(move |def| match def.name {
            "abs" | "add" => Def {
                body: calculation(def.body),
                ..def
            },
            "tostring" | TEXT_FORMAT | "@sh" => Def {
                body: shortened(def.body),
                ..def
            },
            _ => def,
        }))
}

const TEXT_FORMAT: &str = "@text";
const NEGATIVE_ZERO: &str = "!negative_zero";
const CALCULATED: &str = "!calculated";

fn calculated(value: Val) -> Val {
    if let Val::Num(Num::Dec(text)) = &value {
        return Val::Num(Num::from_dec_str(text));
    }
    if let Val::Num(Num::BigInt(integer)) = &value
        && i64::try_from(integer.as_ref()).is_err()
        && u64::try_from(integer.as_ref()).is_err()
    {
        return Val::Num(Num::from_dec_str(&integer.to_string()));
    }
    value
}

fn calculation(term: Term<&str>) -> Term<&str> {
    Term::BinOp(
        Box::new(term),
        BinaryOp::Pipe(None),
        Box::new(Term::Call(CALCULATED, Vec::new())),
    )
}

fn rewrite_assignment(target: &mut Term<&str>, op: &BinaryOp<&str>, rhs: &mut Term<&str>) {
    if matches!(target, Term::Recurse) {
        return;
    }
    if let Term::Path(inner, path) = target
        && let Some((Part::Range(start, end), opt)) = path.0.last()
        && (matches!(opt, Opt::Essential) || path.0.len() == 1 && matches!(**inner, Term::Id))
    {
        if matches!(op, BinaryOp::Update) && start.is_none() && end.is_none() {
            *rhs = Term::Call(FIRST, vec![std::mem::take(rhs)]);
        }
        return;
    }
    *target = Term::Call(UPDATE_PATH, vec![std::mem::take(target)]);
}

fn rewrite<'s>(
    term: &mut Term<&'s str>,
    arena: &'s Arena,
    format_numbers: bool,
    assignment_target: bool,
) {
    use Term::*;
    let visit = |term: &mut Term<&'s str>| rewrite(term, arena, format_numbers, false);
    match term {
        Id | Recurse | Break(_) | Var(_) | Arr(None) => {}
        Num(n) => *n = unpadded(n),
        Neg(inner) => {
            visit(inner);
            if format_numbers && matches!(**inner, Num("0")) {
                *term = Call(NEGATIVE_ZERO, Vec::new());
            } else if format_numbers && !matches!(**inner, Num(_)) {
                *term = calculation(std::mem::take(term));
            }
        }
        Str(format, parts) => {
            for part in parts {
                if let StrPart::Term(inner) = part {
                    if format_numbers {
                        format.get_or_insert(TEXT_FORMAT);
                    }
                    visit(inner);
                }
            }
        }
        Arr(Some(inner)) | Label(_, inner) => visit(inner),
        Obj(entries) => {
            for (key, value) in entries {
                visit(key);
                value.iter_mut().for_each(visit);
            }
        }
        BinOp(left, op, right) => {
            let assignment = matches!(
                op,
                BinaryOp::Assign | BinaryOp::Update | BinaryOp::UpdateAlt | BinaryOp::UpdateMath(_)
            );
            rewrite(left, arena, format_numbers, assignment);
            visit(right);
            if assignment {
                rewrite_assignment(left, op, right);
            }
            if let BinaryOp::Pipe(Some(pattern)) = op {
                rewrite_pattern(pattern, arena, format_numbers);
            }
            if !format_numbers {
                return;
            }
            match op {
                BinaryOp::Math(_) => *term = calculation(std::mem::take(term)),
                BinaryOp::UpdateMath(math) => {
                    // Evaluate the right side once on the original input, as jaq does for += and its siblings.
                    let rhs = "$!rhs";
                    let update = calculation(BinOp(
                        Box::default(),
                        BinaryOp::Math(*math),
                        Box::new(Var(rhs)),
                    ));
                    let assign = BinOp(std::mem::take(left), BinaryOp::Update, Box::new(update));
                    *term = BinOp(
                        std::mem::take(right),
                        BinaryOp::Pipe(Some(Pattern::Var(rhs))),
                        Box::new(assign),
                    );
                }
                BinaryOp::Pipe(_)
                | BinaryOp::Comma
                | BinaryOp::Alt
                | BinaryOp::Or
                | BinaryOp::And
                | BinaryOp::Cmp(_)
                | BinaryOp::Assign
                | BinaryOp::Update
                | BinaryOp::UpdateAlt => {}
            }
        }
        Fold(_, inner, pattern, args) => {
            rewrite_pattern(pattern, arena, format_numbers);
            visit(inner);
            args.iter_mut().for_each(visit);
        }
        TryCatch(inner, catch) => {
            visit(inner);
            if let Some(catch) = catch {
                visit(catch);
            }
        }
        IfThenElse(branches, fallback) => {
            for (condition, branch) in branches {
                visit(condition);
                visit(branch);
            }
            if let Some(fallback) = fallback {
                visit(fallback);
            }
        }
        Def(defs, inner) => {
            for def in defs {
                visit(&mut def.body);
            }
            visit(inner);
        }
        Call(_, args) => args.iter_mut().for_each(visit),
        Path(inner, path) => {
            visit(inner);
            let format_index = |index: &mut Term<&'s str>| {
                if !matches!(index, Neg(n) if matches!(**n, Num("0"))) {
                    visit(index);
                }
            };
            for (part, _) in &mut path.0 {
                match part {
                    Part::Index(index) => format_index(index),
                    Part::Range(start, end) => start.iter_mut().chain(end).for_each(format_index),
                }
            }
            *term = checked_path(
                *std::mem::take(inner),
                std::mem::take(&mut path.0),
                assignment_target,
            );
        }
    }
}

fn checked_path<'s>(
    mut prefix: Term<&'s str>,
    parts: Vec<(Part<Term<&'s str>>, Opt)>,
    assignment_target: bool,
) -> Term<&'s str> {
    use Term::{BinOp, Call, Id, Var};
    for (part, opt) in parts {
        let (key, check) = match part {
            Part::Index(key) if !matches!(key, Term::Str(None, _)) => (key, CHECK_INDEX),
            Part::Range(start, end) if !assignment_target && (start.is_some() || end.is_some()) => {
                // jaq's slice index preserves the path through null, but its range operation fails there.
                let bound = |name, value: Option<_>| {
                    let key = Term::Str(None, vec![StrPart::Str(name)]);
                    (key, Some(value.unwrap_or_else(|| Call(OPEN_BOUND, vec![]))))
                };
                let slice = Term::Obj(vec![bound("start", start), bound("end", end)]);
                (slice, CHECK_KEY)
            }
            Part::Index(_) | Part::Range(..) => {
                if let Term::Path(_, path) = &mut prefix {
                    path.0.push((part, opt));
                } else {
                    prefix = Term::Path(Box::new(prefix), Path(vec![(part, opt)]));
                }
                continue;
            }
        };
        // jq evaluates a computed key on the original input but checks it against the value at the prefix.
        let name = "$!key";
        let (index, binding) = if matches!(key, Term::Num(_) | Var(_)) {
            (key, None)
        } else {
            (Var(name), Some(key))
        };
        let check = Call(check, vec![index]);
        let checked = match opt {
            Opt::Essential => check,
            Opt::Optional => Term::TryCatch(Box::new(check), None),
        };
        let lookup = Term::Path(Box::new(Id), Path(vec![(Part::Index(checked), opt)]));
        prefix = if matches!(prefix, Id) {
            lookup
        } else {
            BinOp(Box::new(prefix), BinaryOp::Pipe(None), Box::new(lookup))
        };
        if let Some(key) = binding {
            prefix = BinOp(
                Box::new(key),
                BinaryOp::Pipe(Some(Pattern::Var(name))),
                Box::new(prefix),
            );
        }
    }
    prefix
}

fn rewrite_pattern<'s>(pattern: &mut Pattern<&'s str>, arena: &'s Arena, format_numbers: bool) {
    if let Pattern::Arr(items) = pattern {
        *pattern = Pattern::Obj(
            std::mem::take(items)
                .into_iter()
                .enumerate()
                .map(|(i, p)| (Term::Num(arena.alloc(i.to_string()).as_str()), p))
                .collect(),
        );
    }
    if let Pattern::Obj(entries) = pattern {
        for (key, nested) in entries {
            rewrite(key, arena, format_numbers, false);
            if !matches!(key, Term::Str(None, _)) {
                *key = Term::Call(CHECK_KEY, vec![std::mem::take(key)]);
            }
            rewrite_pattern(nested, arena, format_numbers);
        }
    }
}

fn shorten(value: &mut Val) {
    match value {
        Val::Num(number) => {
            if let Some(whole) = whole(number) {
                *number = Num::from_integral(whole);
            }
        }
        Val::Arr(items) => {
            for item in Rc::make_mut(items) {
                shorten(item);
            }
        }
        Val::Obj(fields) => {
            for field in Rc::make_mut(fields).values_mut() {
                shorten(field);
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

fn describe_exception(exception: Exn<'_, Val>) -> String {
    match exception.get_err() {
        Ok(error) => format!("jq: {error}"),
        Err(exception) => match exception.get_halt() {
            Ok(code) => format!("jq: halt({code}) is not supported"),
            Err(_) => "jq: internal control flow escaped the filter".to_owned(),
        },
    }
}

struct Output<'a>(&'a Val, usize);

impl Serialize for Output<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Self(value, depth) = *self;
        if depth > MAX_DEPTH {
            return Err(S::Error::custom(format_args!(
                "a filter produced a value nested deeper than {MAX_DEPTH} levels"
            )));
        }
        let not_json = |what: &str| {
            S::Error::custom(format_args!(
                "a filter produced {what}, which has no JSON form"
            ))
        };
        match value {
            Val::Null => serializer.serialize_unit(),
            Val::Bool(flag) => serializer.serialize_bool(*flag),
            Val::Num(number) => match number {
                Num::Int(integer) => integer.serialize(serializer),
                Num::Float(float) => {
                    if let Some(integer) = whole(number) {
                        serializer.serialize_i64(integer)
                    } else if float.is_finite() {
                        serializer.serialize_f64(*float)
                    } else {
                        Err(not_json(&number.to_string()))
                    }
                }
                Num::BigInt(integer) => serde_json::from_str::<&RawValue>(&integer.to_string())
                    .map_err(S::Error::custom)?
                    .serialize(serializer),
                Num::Dec(text) => serde_json::from_str::<&RawValue>(text)
                    .map_err(S::Error::custom)?
                    .serialize(serializer),
            },
            Val::TStr(text) => serializer.serialize_str(&String::from_utf8_lossy(text)),
            Val::BStr(_) => Err(not_json("a byte string")),
            Val::Arr(items) => {
                serializer.collect_seq(items.iter().map(|item| Output(item, depth + 1)))
            }
            Val::Obj(fields) => {
                let mut map = serializer.serialize_map(Some(fields.len()))?;
                for (key, field) in fields.iter() {
                    let Val::TStr(key) = key else {
                        return Err(not_json("an object with a non-string key"));
                    };
                    map.serialize_entry(&String::from_utf8_lossy(key), &Output(field, depth + 1))?;
                }
                map.end()
            }
        }
    }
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
            // `Expect::as_str` panics for non-standard delimiters, which an untrusted filter could
            // use to abort the process.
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
