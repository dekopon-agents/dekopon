use crate::interp::telemetry::StageObservation;
use dekopon_process::pipe::{PipeReader, ReadOutcome};

use clap::{Arg, ArgAction, Command as ClapCommand};
use hifijson::{
    IterLexer, Read, SliceLexer,
    num::{self, LexWrite},
    token::Lex,
    value::{Value, parse_bounded},
};
use jaq_core::{
    Compiler, Ctx, Exn, Vars, data,
    load::{
        self, Arena, File, Loader,
        lex::{Lexer, StrPart, Tok, Token},
        parse::{BinaryOp, Def, Term},
    },
    native::{bome, run, unary, v},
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
        "-r -c -n -s --arg NAME VALUE"
    };
}

const FLAGS: &str = flags!();

pub(crate) const HELP: &str = concat!(
    flags!(),
    " (long forms: --raw-output --compact-output --null-input --slurp)\n",
    "Input comes from the pipe, or from the FILE operands after the filter, read as one stream.\n",
    "Unlike jq: each JSON result prints on one line, with or without -c; ",
    "calculations can lose precision (100000000000000000001 / 1 prints 1e+20); ",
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

const MAX_DEPTH: usize = 128;

fn documents(
    reader: &mut PipeReader<StageObservation>,
    mut budget: Budget,
) -> impl Iterator<Item = Result<Val, CommandFailure>> {
    let mut chunk = Vec::new().into_iter();
    let bytes = std::iter::from_fn(move || {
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
    });
    let mut lexer = IterLexer::new(bytes.fuse());
    std::iter::from_fn(move || {
        let parsed = lexer.ws_peek().map(|next| {
            let value = parse_bounded(MAX_DEPTH, next, &mut lexer)?;
            if matches!(value, Value::Number(_) | Value::Bool(_) | Value::Null)
                && lexer.error.is_none()
                && !matches!(
                    lexer.peek_next(),
                    None | Some(b' ' | b'\t' | b'\r' | b'\n' | b'[' | b'{' | b'"')
                )
            {
                return Err(hifijson::Error::Token(hifijson::Expect::Eof));
            }
            Ok(value)
        });
        if let Some(limit) = lexer.error.take() {
            return Some(Err(CommandFailure::from(limit)));
        }
        Some(
            parsed?
                .map(input_value)
                .map_err(|error| CommandFailure::usage(format!("jq: invalid JSON input: {error}"))),
        )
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
        && let Ok(integer) = text.parse::<i128>()
        && (i128::from(i64::MIN)..=i128::from(u64::MAX)).contains(&integer)
    {
        return Val::Num(Num::from_integral(integer));
    }
    Val::Num(Num::Dec(Rc::new(text)))
}

fn fromjson<'a>(value: Val) -> jaq_core::ValXs<'a, Val> {
    let bytes = match value.try_as_utf8_bytes_owned() {
        Ok(bytes) => bytes,
        Err(error) => return bome(Err(error)),
    };
    let results = jaq_json::bytes_valrs(bytes, |text| {
        let mut lexer = SliceLexer::new(text);
        let mut extended = None;
        Box::new(std::iter::from_fn(move || {
            if extended.is_none() {
                let next = lexer.ws_peek()?;
                let rest = lexer.as_slice();
                match parse_bounded(MAX_DEPTH, next, &mut lexer) {
                    Ok(value) if !matches!(lexer.peek_next(), Some(b'0'..=b'9')) => {
                        return Some(Ok(input_value(value)));
                    }
                    Err(hifijson::Error::Depth) => {
                        return Some(Err(jaq_json::Error::str(hifijson::Error::Depth)));
                    }
                    // jaq also accepts comments, leading zeroes and byte strings.
                    Ok(_) | Err(_) => extended = Some(jaq_json::read::parse_many(rest)),
                }
            }
            extended.as_mut()?.next().map(|result| {
                result.map_err(|error| {
                    jaq_json::Error::str(format_args!("cannot parse as JSON: {error}"))
                })
            })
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
    let number = lexer.num_string_with(num::Num::signed_digits());
    match number.validated() {
        Ok((text, parts)) if lexer.ws_peek().is_none() => Ok(written_number(text.into(), parts)),
        Ok(_) | Err(num::Error::ExpectedDigit) => Err(jaq_json::Error::str(
            "tonumber expects one number, for example 1.10",
        )),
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
    let documents = documents(reader, budget.fork());
    let inputs: Box<dyn Iterator<Item = Result<Val, CommandFailure>>> = if null_input {
        Box::new(std::iter::once(Ok(Val::Null)))
    } else if slurp {
        Box::new(std::iter::once_with(|| documents.collect()))
    } else {
        Box::new(documents)
    };

    let functions = jaq_core::funs()
        .chain(jaq_std::funs().filter(|(name, ..)| !HOST_REACHING_FILTERS.contains(name)))
        .chain(
            jaq_json::funs()
                .filter(|(name, ..)| *name != "fromjson")
                .map(|(name, arguments, run)| match name {
                    "tojson" => (WRITE_JSON, arguments, run),
                    _ => (name, arguments, run),
                }),
        )
        .chain([
            run(("fromjson", v(0), |(_, value)| fromjson(value))),
            run((LITERAL, v(1), |cv| {
                unary(cv, |_, value| {
                    let Val::Num(n @ (Num::Int(_) | Num::BigInt(_))) = value else {
                        return Err(jaq_json::Error::typ(value, "integer"));
                    };
                    Ok(Val::Num(Num::Dec(Rc::new(n.to_string()))))
                })
            })),
            run(("tonumber", v(0), |(_, value)| bome(tonumber(value)))),
            run((SHORTEN, v(0), |(_, mut value)| {
                shorten(&mut value);
                bome(Ok(value))
            })),
        ]);

    let arena = Arena::default();
    let load = |code| Loader::new(definitions()).load(&arena, File { code, path: () });
    let formatted = format_literals(&filter);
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
        let input = input?;
        let context = Ctx::<data::JustLut<Val>>::new(
            &compiled.lut,
            Vars::new(bindings.iter().map(|(_, value)| Val::from(value.clone()))),
        );
        for result in compiled.id.run((context, input)) {
            let produced = result
                .map_err(describe_exception)
                .map_err(CommandFailure::failed)?;
            let printed = match (raw, &produced) {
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
        .chain(jaq_json::defs().filter(|def| def.name != "tonumber"))
        .map(move |def| match def.name {
            "tostring" | TEXT_FORMAT | "@sh" => Def {
                body: shortened(def.body),
                ..def
            },
            _ => def,
        })
}

const TEXT_FORMAT: &str = "@text";
const LITERAL: &str = "_literal";

// jaq formats `"\(…)"` with a step of its own that no definition replaces, while `@text "\(…)"`,
// which means the same, calls the definition above.
fn format_literals(filter: &str) -> String {
    let mut formatted = String::with_capacity(filter.len());
    let mut copied = 0;
    if let Ok(tokens) = Lexer::new(filter).lex() {
        literal_edits(&tokens, &mut |token, replacement| {
            let span = load::span(filter, token);
            formatted.push_str(&filter[copied..span.start]);
            formatted.push_str(replacement);
            copied = span.end;
        });
    }
    formatted + &filter[copied..]
}

fn literal_edits(tokens: &[Token<&str>], edit: &mut impl FnMut(&str, &str)) {
    let mut previous: Option<&Token<&str>> = None;
    let mut unary_minus = false;
    for token @ Token(text, kind) in tokens {
        match kind {
            Tok::Str(parts) => {
                let mut plain = !matches!(previous, Some(Token(_, Tok::Fmt)));
                for part in parts {
                    if let StrPart::Term(term) = part {
                        if std::mem::take(&mut plain) {
                            edit(&text[..0], TEXT_FORMAT);
                        }
                        literal_edits(std::slice::from_ref(term), edit);
                    }
                }
            }
            Tok::Block(tokens) => literal_edits(tokens, edit),
            Tok::Num
                if (unary_minus && *text == "0")
                    || (text.bytes().all(|c| c.is_ascii_digit())
                        && text.parse::<u64>().is_err()) =>
            {
                edit(text, &format!("{LITERAL}({text})"));
            }
            Tok::Word | Tok::Var | Tok::Fmt | Tok::Num | Tok::Sym => {}
        }
        unary_minus = *text == "-"
            && match previous {
                None => true,
                Some(Token(symbol, Tok::Sym)) => !symbol.starts_with('.') && *symbol != "?",
                Some(Token(
                    "then" | "else" | "try" | "catch" | "if" | "elif" | "and" | "or",
                    Tok::Word,
                )) => true,
                Some(_) => false,
            };
        previous = Some(token);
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
                Num::BigInt(integer) => {
                    serde_json::from_str::<serde_json::Number>(&integer.to_string())
                        .map_err(S::Error::custom)?
                        .serialize(serializer)
                }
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
