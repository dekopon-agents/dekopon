use dekopon_process::pipe::{PipeReader, ReadOutcome};
use dekopon_process::{ExitCode, LimitExceeded};
use std::{
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

use super::{BuiltinContext, CommandFailure, CommandResult, unsupported_flag};
use crate::{
    CapabilityInvoker,
    interp::{Number, reads_workspace, telemetry::StageObservation},
    limits::Budget,
    parser::arithmetic_integer,
};

pub(super) const ECHO_HELP: &str = "-n -e -E";

pub(crate) fn echo(
    _context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    let mut suppress_newline = false;
    let mut escapes = false;
    let mut words = arguments;
    // -n, -e, -E and their bundles are consumed as flags, matching busybox echo; leaving -e
    // unconsumed would print it as data, corrupting the value the script produced.
    while let Some(first) = words.first() {
        if !is_echo_flags(first) {
            break;
        }
        for flag in first.chars().skip(1) {
            match flag {
                'n' => suppress_newline = true,
                'e' => escapes = true,
                _ => escapes = false,
            }
        }
        words = &words[1..];
    }
    let joined = words.join(" ");
    let text = if escapes {
        let (text, stopped) = interpret_escapes(&joined)?;
        suppress_newline |= stopped;
        text
    } else {
        joined
    };
    let result = CommandResult::value(Value::String(text));
    Ok(if suppress_newline {
        result.without_newline()
    } else {
        result
    })
}

fn is_echo_flags(argument: &str) -> bool {
    argument.len() > 1
        && argument.starts_with('-')
        && argument
            .chars()
            .skip(1)
            .all(|flag| matches!(flag, 'n' | 'e' | 'E'))
}

fn interpret_escapes(text: &str) -> Result<(String, bool), CommandFailure> {
    let mut decoded = Decoded::default();
    let mut at = 0;
    while let Some(offset) = text[at..].find('\\') {
        decoded.push(&text[at..at + offset]);
        let Some(next) = escape(text, at + offset + 1, Escapes::Echo, &mut decoded)? else {
            return Ok((decoded.finish(Escapes::Echo)?, true));
        };
        at = next;
    }
    decoded.push(&text[at..]);
    Ok((decoded.finish(Escapes::Echo)?, false))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Escapes {
    Format,
    Echo,
}

impl Escapes {
    fn not_utf8(self, escape: &str) -> CommandFailure {
        let command = match self {
            Self::Format => "printf",
            Self::Echo => "echo",
        };
        CommandFailure::usage(format!(
            "{command}: the escape `{escape}` decodes to bytes that are not UTF-8; {command} \
             prints UTF-8 text"
        ))
    }
}

// Bytes, not chars: `\302\240` is one character.
#[derive(Default)]
struct Decoded<'a> {
    bytes: Vec<u8>,
    raw: Vec<(usize, &'a str)>,
}

impl Decoded<'_> {
    fn push(&mut self, text: &str) {
        self.bytes.extend_from_slice(text.as_bytes());
    }

    fn finish(self, dialect: Escapes) -> Result<String, CommandFailure> {
        String::from_utf8(self.bytes).map_err(|error| {
            let at = error.utf8_error().valid_up_to();
            let escape = self
                .raw
                .iter()
                .rev()
                .find(|(start, _)| *start <= at)
                .map_or("", |(_, escape)| *escape);
            dialect.not_utf8(escape)
        })
    }
}

fn escape<'a>(
    source: &'a str,
    at: usize,
    dialect: Escapes,
    decoded: &mut Decoded<'a>,
) -> Result<Option<usize>, CommandFailure> {
    let bytes = source.as_bytes();
    let Some(&letter) = bytes.get(at) else {
        decoded.bytes.push(b'\\');
        return Ok(Some(at));
    };
    let control = match letter {
        b'n' => Some(b'\n'),
        b't' => Some(b'\t'),
        b'r' => Some(b'\r'),
        b'\\' => Some(b'\\'),
        b'a' => Some(0x07),
        b'b' => Some(0x08),
        b'e' | b'E' => Some(0x1b),
        b'f' => Some(0x0c),
        b'v' => Some(0x0b),
        b'"' | b'\'' | b'?' if dialect == Escapes::Format => Some(letter),
        _ => None,
    };
    if let Some(byte) = control {
        decoded.bytes.push(byte);
        return Ok(Some(at + 1));
    }
    let (start, digits, radix, byte) = match (letter, dialect) {
        (b'c', Escapes::Echo) => return Ok(None),
        (b'0'..=b'7', Escapes::Format) => (at, 3, 8, true),
        (b'0', Escapes::Echo) => (at + 1, 3, 8, true),
        (b'x', Escapes::Format | Escapes::Echo) => (at + 1, 2, 16, true),
        (b'u', Escapes::Format | Escapes::Echo) => (at + 1, 4, 16, false),
        (b'U', Escapes::Format | Escapes::Echo) => (at + 1, 8, 16, false),
        (_, Escapes::Format | Escapes::Echo) => {
            decoded.bytes.push(b'\\');
            return Ok(Some(at));
        }
    };
    let end = bytes[start..]
        .iter()
        .take(digits)
        .take_while(|digit| char::from(**digit).is_digit(radix))
        .count()
        + start;
    if end == start && radix == 16 {
        decoded.bytes.push(b'\\');
        return Ok(Some(at));
    }
    let value = u32::from_str_radix(&source[start..end], radix).unwrap_or_default();
    let text = &source[at - 1..end];
    if byte {
        decoded.raw.push((decoded.bytes.len(), text));
        decoded.bytes.push(value.to_le_bytes()[0]);
    } else {
        let character = char::from_u32(value).ok_or_else(|| dialect.not_utf8(text))?;
        decoded.push(character.encode_utf8(&mut [0; 4]));
    }
    Ok(Some(end))
}

pub(crate) fn printf(
    budget: &mut crate::limits::Budget,
    arguments: &mut [String],
) -> Result<CommandResult, CommandFailure> {
    let arguments = match arguments {
        [first, rest @ ..] if first == "--" => rest,
        rest => rest,
    };
    let Some((format, values)) = arguments.split_first_mut() else {
        return Err(CommandFailure::usage(
            "printf: a format argument is required",
        ));
    };
    if let [text] = values
        && let Some(suffix) = format.strip_prefix("%s")
    {
        budget.charge_step()?;
        let (tail, _) = format_pass(suffix, &[])?;
        let mut output = std::mem::take(text);
        output.push_str(&tail);
        return Ok(CommandResult::value(Value::String(output)).without_newline());
    }
    let mut output = String::new();
    let mut remaining = &values[..];
    loop {
        budget.charge_step()?;
        let (pass, consumed) = format_pass(format, remaining)?;
        output.push_str(&pass);
        remaining = &remaining[consumed..];
        if consumed == 0 || remaining.is_empty() {
            break;
        }
    }
    Ok(CommandResult::value(Value::String(output)).without_newline())
}

#[allow(
    clippy::map_err_ignore,
    reason = "both discarded values are ParseFloatError over a `%d` or `%f` argument the message \
              quotes back in full; \"invalid float literal\" adds nothing to naming the operand \
              that was not a number"
)]
fn format_pass(format: &str, values: &[String]) -> Result<(String, usize), CommandFailure> {
    let mut output = Decoded::default();
    let mut next = values.iter();
    let mut at = 0;

    while let Some(offset) = format[at..].find(['\\', '%']) {
        output.push(&format[at..at + offset]);
        at += offset;
        if format.as_bytes()[at] == b'\\' {
            let Some(resume) = escape(format, at + 1, Escapes::Format, &mut output)? else {
                break;
            };
            at = resume;
            continue;
        }
        let conversion = format[at + 1..].chars().next();
        at += 1 + conversion.map_or(0, char::len_utf8);
        match conversion {
            Some('%') => output.push("%"),
            Some('s') => output.push(next.next().map_or("", String::as_str)),
            Some('d') => {
                let argument = next.next().map_or("0", String::as_str);
                if let Some(integer) = arithmetic_integer(argument.trim())
                    .map_err(|reason| CommandFailure::failed(format!("printf: {reason}")))?
                {
                    output.push(&integer.to_string());
                } else {
                    let number = argument.trim().parse::<f64>().map_err(|_| {
                        CommandFailure::usage(format!("printf: {argument:?} is not a number"))
                    })?;
                    output.push(&format!("{}", number.trunc() as i64));
                }
            }
            Some('f') => {
                let argument = next.next().map_or("0", String::as_str);
                let number = argument.trim().parse::<f64>().map_err(|_| {
                    CommandFailure::usage(format!("printf: {argument:?} is not a number"))
                })?;
                output.push(&format!("{number:.6}"));
            }
            Some(other) => {
                return Err(CommandFailure::usage(format!(
                    "printf: conversion %{other} is not supported; use %s, %d, %f, or %%"
                )));
            }
            None => output.push("%"),
        }
    }
    output.push(&format[at..]);
    Ok((output.finish(Escapes::Format)?, values.len() - next.len()))
}

pub(super) const TEST_HELP: &str = "! -z -n -v = == != < > -eq -ne -lt -le -gt -ge";

pub(crate) fn test(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    evaluate_test(TestCommand::Test, arguments, context.invoker)
}

pub(crate) fn test_bracket(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    let Some((last, rest)) = arguments.split_last() else {
        return Err(CommandFailure::usage("[: missing closing `]`"));
    };
    if last != "]" {
        return Err(CommandFailure::usage("[: missing closing `]`"));
    }
    evaluate_test(TestCommand::Bracket, rest, context.invoker)
}

#[derive(Clone, Copy)]
pub(crate) enum TestCommand {
    Test,
    Bracket,
    DoubleBracket,
}

impl std::fmt::Display for TestCommand {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Test => "test",
            Self::Bracket => "[",
            Self::DoubleBracket => "[[",
        })
    }
}

pub(crate) fn evaluate_test(
    command: TestCommand,
    arguments: &[String],
    invoker: &dyn CapabilityInvoker,
) -> Result<CommandResult, CommandFailure> {
    // Leading !s are counted in a loop, not recursion: argv length is attacker-controlled via array
    // expansion, and one stack frame per ! could build a 20,000-deep stack and abort the process.
    let mut negations = 0usize;
    let mut arguments = arguments;
    while arguments.first().is_some_and(|first| first == "!") {
        negations += 1;
        arguments = &arguments[1..];
    }
    let negated = negations % 2 == 1;

    let truth = match arguments {
        [] => false,
        [single] => !single.is_empty(),
        [flag, operand] => match flag.as_str() {
            "-z" => operand.is_empty(),
            "-n" => !operand.is_empty(),
            "-f" | "-d" | "-e" | "-r" | "-w" | "-x" | "-s" => {
                return Err(CommandFailure::usage(if reads_workspace(invoker) {
                    format!("{command}: file test {flag} is not supported; use `fs stat PATH`")
                } else {
                    format!(
                        "{command}: file test {flag} is not supported: this agent can't read a workspace"
                    )
                }));
            }
            other => {
                return Err(CommandFailure::usage(format!(
                    "{command}: unary operator {other:?} is not supported"
                )));
            }
        },
        [left, operator, right] => match operator.as_str() {
            "=" | "==" => left == right,
            "!=" => left != right,
            "<" => left < right,
            ">" => left > right,
            "-eq" | "-ne" | "-lt" | "-le" | "-gt" | "-ge" => {
                let left = parse_number(command, left)?;
                let right = parse_number(command, right)?;
                match (left, right) {
                    (Number::Integer(left), Number::Integer(right)) => match operator.as_str() {
                        "-eq" => left == right,
                        "-ne" => left != right,
                        "-lt" => left < right,
                        "-le" => left <= right,
                        "-gt" => left > right,
                        _ => left >= right,
                    },
                    (Number::Float(_), _) | (_, Number::Float(_)) => {
                        let (left, right) = (left.as_f64(), right.as_f64());
                        match operator.as_str() {
                            "-eq" => (left - right).abs() < f64::EPSILON,
                            "-ne" => (left - right).abs() >= f64::EPSILON,
                            "-lt" => left < right,
                            "-le" => left <= right,
                            "-gt" => left > right,
                            _ => left >= right,
                        }
                    }
                }
            }
            other => {
                return Err(CommandFailure::usage(format!(
                    "{command}: binary operator {other:?} is not supported"
                )));
            }
        },
        _ => {
            return Err(CommandFailure::usage(format!(
                "{command}: expected at most three operands; combine conditions with `&&` or `||`"
            )));
        }
    };

    Ok(CommandResult::status(if truth != negated {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }))
}

#[allow(
    clippy::map_err_ignore,
    reason = "ParseFloatError has one meaning, \"not a float literal\", over an operand the \
              message quotes back in full"
)]
fn parse_number(command: TestCommand, text: &str) -> Result<Number, CommandFailure> {
    let integer = match command {
        TestCommand::Test | TestCommand::Bracket => text.trim().parse().ok(),
        TestCommand::DoubleBracket => arithmetic_integer(text.trim())
            .map_err(|reason| CommandFailure::failed(format!("{command}: {reason}")))?,
    };
    if let Some(value) = integer {
        return Ok(Number::Integer(value));
    }
    text.trim()
        .parse::<f64>()
        .map(Number::Float)
        .map_err(|_| CommandFailure::usage(format!("{command}: {text:?} is not a number")))
}

pub(crate) fn succeed(
    _context: &mut BuiltinContext<'_>,
    _arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    Ok(CommandResult::status(ExitCode::SUCCESS))
}

pub(crate) fn fail(
    _context: &mut BuiltinContext<'_>,
    _arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    Ok(CommandResult::status(ExitCode::FAILURE))
}

pub(crate) fn progress(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    let mut text = None;
    let mut eta = None;
    let mut has_eta = false;
    let mut arguments = arguments.iter();
    while let Some(argument) = arguments.next() {
        if argument == "--eta" {
            if has_eta {
                return Err(CommandFailure::usage(
                    "progress: --eta may appear only once",
                ));
            }
            has_eta = true;
            let seconds = arguments
                .next()
                .ok_or_else(|| CommandFailure::usage("progress: --eta requires seconds"))?;
            if seconds == "--eta" {
                return Err(CommandFailure::usage(
                    "progress: --eta may appear only once",
                ));
            }
            eta = seconds
                .parse::<u32>()
                .ok()
                .filter(|seconds| (1..=3600).contains(seconds))
                .map(|seconds| Duration::from_secs(u64::from(seconds)));
        } else if text.replace(argument.as_str()).is_some() {
            return Err(CommandFailure::usage(
                "progress: exactly one text operand is required; quote the text",
            ));
        }
    }
    let text = text.ok_or_else(|| {
        CommandFailure::usage("progress: exactly one text operand is required; quote the text")
    })?;
    context.invoker.note(text, eta);
    Ok(CommandResult::status(ExitCode::SUCCESS))
}

const SLEEP_NAP: Duration = Duration::from_millis(50);

pub(crate) fn sleep(
    context: &mut BuiltinContext<'_>,
    arguments: &[String],
    _input: Option<Value>,
) -> Result<CommandResult, CommandFailure> {
    let [seconds] = arguments else {
        return Err(CommandFailure::usage(
            "sleep: exactly one duration in seconds is required",
        ));
    };
    #[allow(
        clippy::map_err_ignore,
        reason = "ParseFloatError has one meaning, \"not a float literal\", over an operand \
                  the message quotes back in full; the range and finiteness checks that \
                  follow are what carry the interesting rejections"
    )]
    let seconds = seconds.trim().parse::<f64>().map_err(|_| {
        CommandFailure::usage(format!("sleep: {seconds:?} is not a number of seconds"))
    })?;
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(CommandFailure::usage(
            "sleep: the duration must be a finite, non-negative number of seconds",
        ));
    }

    // An astronomical length has no representable end, so only the deadline or a stop ends it.
    let end = Duration::try_from_secs_f64(seconds)
        .ok()
        .and_then(|length| Instant::now().checked_add(length));
    loop {
        if context.budget.tree().is_cancelled() {
            return Err(LimitExceeded::Cancelled.into());
        }
        context.budget.check_deadline()?;
        let left = end.map_or(Duration::MAX, |end| {
            end.saturating_duration_since(Instant::now())
        });
        if left.is_zero() {
            break;
        }
        thread::sleep(left.min(context.budget.remaining()).min(SLEEP_NAP));
    }
    Ok(CommandResult::status(ExitCode::SUCCESS))
}

pub(crate) const CAT_HELP: &str = "-n --number";

pub(crate) enum CatMode<'a> {
    Copy,
    Number(Vec<&'a str>),
}

fn is_number_flag(argument: &str) -> bool {
    argument == "-n" || argument == "--number"
}

pub(crate) fn cat_mode(arguments: &[String]) -> Result<CatMode<'_>, CommandFailure> {
    if !arguments.iter().any(|argument| is_number_flag(argument)) {
        return Ok(CatMode::Copy);
    }
    let names = arguments
        .iter()
        .map(String::as_str)
        .filter(|argument| !is_number_flag(argument))
        .collect::<Vec<_>>();
    match names.iter().find(|name| is_flag(name)) {
        Some(flag) => Err(unsupported_flag("cat", flag, CAT_HELP)),
        None => Ok(CatMode::Number(names)),
    }
}

fn is_flag(argument: &str) -> bool {
    argument.starts_with('-') && argument.len() > 1
}

pub(crate) fn cat_stream(
    arguments: &[String],
    mut emit: impl FnMut(&str) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    for name in arguments {
        if is_flag(name) {
            return Err(unsupported_flag("cat", name, CAT_HELP));
        }
        if !emit(name)? {
            break;
        }
    }
    Ok(())
}

pub(crate) struct LineNumbers {
    next: usize,
    at_line_start: bool,
}

impl Default for LineNumbers {
    fn default() -> Self {
        Self {
            next: 1,
            at_line_start: true,
        }
    }
}

impl LineNumbers {
    pub(crate) fn number(
        &mut self,
        reader: &mut PipeReader<StageObservation>,
        budget: &mut Budget,
        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<(), CommandFailure> {
        while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
            budget.charge_step()?;
            let mut rest = chunk.as_slice();
            while let Some(end) = rest
                .iter()
                .position(|byte| *byte == b'\n')
                .map(|at| at + 1)
                .or((!rest.is_empty()).then_some(rest.len()))
            {
                if self.at_line_start {
                    if !emit(format!("{:>6}\t", self.next).as_bytes())? {
                        return Ok(());
                    }
                    self.next = self.next.saturating_add(1);
                }
                let (line, after) = rest.split_at(end);
                if !emit(line)? {
                    return Ok(());
                }
                self.at_line_start = line.ends_with(b"\n");
                rest = after;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use dekopon_process::ExitCode;
    use parking_lot::Mutex;
    use std::{sync::Arc, time::Duration};

    use serde_json::{Value, json};

    use crate::{
        CapabilityCallResult, CapabilityInvoker,
        builtins::{
            CommandFailure,
            test_support::{cat as Cat, run_builtin, run_builtin_with, run_builtin_with_invoker},
        },
        in_place::Interpreter,
    };
    use dekopon_process::Limits;

    use super::{
        echo as Echo, fail as False, progress as Progress, sleep as Sleep, succeed as True,
        test as Test, test_bracket as TestBracket,
    };

    use printf as Printf;

    fn printf(
        context: &mut super::BuiltinContext<'_>,
        arguments: &[String],
        _input: Option<Value>,
    ) -> Result<super::CommandResult, CommandFailure> {
        super::printf(context.budget, &mut arguments.to_vec())
    }

    #[derive(Default)]
    struct Notes(Mutex<Vec<(String, Option<Duration>)>>);

    impl CapabilityInvoker for Notes {
        fn granted(&self) -> Vec<String> {
            Vec::new()
        }

        fn invoke(
            &self,
            _: crate::CommandProposal,
            _streams: crate::Streams,
            _tree: &dekopon_process::TreeContext,
        ) -> CapabilityCallResult {
            panic!("progress must not invoke a capability")
        }

        fn note(&self, text: &str, eta: Option<Duration>) {
            self.0.lock().push((text.to_owned(), eta));
        }
    }

    #[test]
    fn progress_passes_raw_text_and_eta_in_either_order_through_an_arc() {
        let notes = Arc::new(Notes::default());
        for arguments in [
            vec![" <@rendering> ", "--eta", "40"],
            vec!["--eta", "40", " <@rendering> "],
        ] {
            let result = run_builtin_with_invoker(Progress, &arguments, &notes).unwrap();
            assert_eq!(result.status, ExitCode::SUCCESS);
            assert_eq!(result.value, Value::Null);
        }
        assert_eq!(
            *notes.0.lock(),
            vec![(" <@rendering> ".to_owned(), Some(Duration::from_secs(40))); 2]
        );
    }

    #[test]
    fn progress_ignores_invalid_eta_without_rejecting_the_note() {
        let notes = Notes::default();
        for seconds in ["0", "3601", "-5", "4.5", "soon"] {
            let result =
                run_builtin_with_invoker(Progress, &["x", "--eta", seconds], &notes).unwrap();
            assert_eq!(result.status, ExitCode::SUCCESS);
        }
        assert_eq!(*notes.0.lock(), vec![("x".to_owned(), None); 5]);
    }

    #[test]
    fn malformed_progress_never_reaches_the_invoker() {
        let notes = Notes::default();
        for arguments in [
            vec![],
            vec!["two", "words"],
            vec!["x", "--eta"],
            vec!["--eta", "--eta", "x"],
            vec!["--eta", "1", "x", "--eta", "2"],
        ] {
            assert!(matches!(
                run_builtin_with_invoker(Progress, &arguments, &notes),
                Err(CommandFailure::Status {
                    status: ExitCode::SYNTAX,
                    ..
                })
            ));
        }
        assert!(notes.0.lock().is_empty());
    }

    #[test]
    fn progress_adds_no_script_output() {
        let notes = Notes::default();
        let result = Interpreter::new(Limits::default(), crate::test_threads())
            .run("progress \"x\"; echo done", &notes);
        assert_eq!(result.exit_code, ExitCode::SUCCESS);
        assert_eq!(result.output, "done");
        assert_eq!(result.capability_calls, 0);
        assert_eq!(*notes.0.lock(), vec![("x".to_owned(), None)]);
    }

    #[test]
    fn echo_joins_arguments_with_spaces() {
        let result = run_builtin(Echo, &["a", "b"], None).expect("echo runs");
        assert_eq!(result.value, json!("a b"));
        assert!(!result.suppress_newline);
        assert!(
            run_builtin(Echo, &["-n", "a"], None)
                .expect("echo runs")
                .suppress_newline
        );
    }

    #[test]
    fn echo_consumes_its_flag_bundles_instead_of_printing_them() {
        assert_eq!(
            run_builtin(Echo, &["-e", "a\\nb"], None)
                .expect("echo runs")
                .value,
            json!("a\nb")
        );
        assert_eq!(
            run_builtin(Echo, &["-E", "a\\nb"], None)
                .expect("echo runs")
                .value,
            json!("a\\nb")
        );
        let bundled = run_builtin(Echo, &["-ne", "a\\tb"], None).expect("echo runs");
        assert_eq!(bundled.value, json!("a\tb"));
        assert!(bundled.suppress_newline);
        assert_eq!(
            run_builtin(Echo, &["-x", "a"], None)
                .expect("echo runs")
                .value,
            json!("-x a")
        );
    }

    #[test]
    fn printf_renders_the_curated_conversions() {
        assert_eq!(
            run_builtin(Printf, &["%s=%d\\n", "count", "7"], None)
                .expect("printf runs")
                .value,
            json!("count=7\n")
        );
        assert_eq!(
            run_builtin(Printf, &["%f", "1.5"], None)
                .expect("printf runs")
                .value,
            json!("1.500000")
        );
        assert_eq!(
            run_builtin(Printf, &["100%%"], None)
                .expect("printf runs")
                .value,
            json!("100%")
        );
        assert!(run_builtin(Printf, &["%q", "x"], None).is_err());
    }

    #[test]
    fn printf_takes_a_leading_double_dash_as_the_end_of_options() {
        assert_eq!(
            run_builtin(Printf, &["--", "- %s\\n", "a", "b"], None)
                .expect("printf runs")
                .value,
            json!("- a\n- b\n")
        );
        let failure = run_builtin(Printf, &["--"], None).expect_err("a format is required");
        assert!(
            matches!(failure, CommandFailure::Status { ref message, .. } if message == "printf: a format argument is required"),
            "{failure:?}"
        );
    }

    #[test]
    fn printf_and_echo_decode_octal_hex_and_unicode_escapes() {
        let printed = |arguments: &[&str]| {
            run_builtin(Printf, arguments, None)
                .expect("printf runs")
                .value
        };
        assert_eq!(
            printed(&["it\\047s \\x41 \\u2713 \\302\\240|\\n"]),
            json!("it's A \u{2713} \u{a0}|\n")
        );
        assert_eq!(printed(&["\\\"k\\\""]), json!("\"k\""));
        assert_eq!(printed(&["\\0101\\c\\q"]), json!("\u{8}1\\c\\q"));
        assert_eq!(printed(&["%s", "\\101"]), json!("\\101"));
        let echoed = run_builtin(Echo, &["-e", "a\\x41\\0101\\cb"], None).expect("echo runs");
        assert_eq!(echoed.value, json!("aAA"));
        assert!(echoed.suppress_newline);
        for escape in ["\\uD800", "\\U00110000"] {
            let printed = run_builtin(Printf, &[escape], None).expect_err("not a Unicode scalar");
            let echoed =
                run_builtin(Echo, &["-e", escape], None).expect_err("not a Unicode scalar");
            for failure in [printed, echoed] {
                assert!(
                    matches!(failure, CommandFailure::Status { ref message, .. } if message.contains(&format!("`{escape}`"))),
                    "{failure:?}"
                );
            }
        }
        let failure = run_builtin(Printf, &["ok\\377"], None).expect_err("\\377 is not UTF-8");
        assert!(
            matches!(failure, CommandFailure::Status { ref message, .. } if message.contains("`\\377`")),
            "{failure:?}"
        );
    }

    #[test]
    fn printf_d_prints_an_i64_exactly_and_truncates_a_fraction() {
        let render = |argument: &str| {
            run_builtin(Printf, &["%d", argument], None)
                .expect("printf runs")
                .value
        };
        assert_eq!(render("9007199254740993"), json!("9007199254740993"));
        assert_eq!(
            render("-9223372036854775808"),
            json!("-9223372036854775808")
        );
        assert_eq!(render("3.7"), json!("3"));
        assert!(run_builtin(Printf, &["%d", "seven"], None).is_err());
    }

    #[test]
    fn printf_reuses_the_format_until_the_arguments_run_out() {
        let render = |arguments: &[&str]| {
            run_builtin(Printf, arguments, None)
                .expect("printf runs")
                .value
        };
        assert_eq!(render(&["%s\\n", "a", "b", "c"]), json!("a\nb\nc\n"));
        assert_eq!(render(&["%s=%s\\n", "a", "b", "c"]), json!("a=b\nc=\n"));
        assert_eq!(render(&["x\\n", "a", "b"]), json!("x\n"));
    }

    #[test]
    fn test_evaluates_string_and_numeric_comparisons() {
        let status = |arguments: &[&str]| {
            run_builtin(Test, arguments, None)
                .expect("test runs")
                .status
        };
        assert_eq!(status(&["-z", ""]), ExitCode::SUCCESS);
        assert_eq!(status(&["-n", ""]), ExitCode::FAILURE);
        assert_eq!(status(&["a", "=", "a"]), ExitCode::SUCCESS);
        assert_eq!(status(&["a", "!=", "a"]), ExitCode::FAILURE);
        assert_eq!(status(&["2", "-gt", "1"]), ExitCode::SUCCESS);
        assert_eq!(status(&["2", "-le", "1"]), ExitCode::FAILURE);
        assert_eq!(status(&["!", "-z", "x"]), ExitCode::SUCCESS);
    }

    #[test]
    fn stacked_negations_are_counted_not_recursed() {
        let status = |arguments: &[&str]| {
            run_builtin(Test, arguments, None)
                .expect("test runs")
                .status
        };
        assert_eq!(status(&["!", "!", "-n", "x"]), ExitCode::SUCCESS);
        assert_eq!(status(&["!", "!", "!", "-n", "x"]), ExitCode::FAILURE);

        let bangs = vec!["!"; 50_000];
        let mut arguments = bangs.clone();
        arguments.extend(["-n", "x"]);
        assert_eq!(status(&arguments), ExitCode::SUCCESS);
    }

    #[test]
    fn bracket_requires_its_closing_bracket() {
        assert_eq!(
            run_builtin(TestBracket, &["a", "=", "a", "]"], None)
                .expect("[ runs")
                .status,
            ExitCode::SUCCESS
        );
        assert!(run_builtin(TestBracket, &["a", "=", "a"], None).is_err());
    }

    #[test]
    fn true_and_false_carry_their_conventional_statuses() {
        assert_eq!(
            run_builtin(True, &[], None).expect("true runs").status,
            ExitCode::SUCCESS
        );
        assert_eq!(
            run_builtin(False, &[], None).expect("false runs").status,
            ExitCode::FAILURE
        );
    }

    #[test]
    fn sleep_is_capped_by_the_remaining_deadline() {
        let limits = Limits {
            timeout: Duration::from_millis(30),
            ..Limits::default()
        };
        let started = std::time::Instant::now();
        let failure = run_builtin_with(Sleep, &["30"], None, limits)
            .expect_err("an oversized sleep trips the deadline");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "sleep was not capped"
        );
        assert!(matches!(failure, CommandFailure::Fatal(_)));
    }

    #[test]
    fn a_sleep_ends_at_its_end_time_however_late_each_nap_runs() {
        // One stall can delay a good sleep; counted naps are late on every attempt.
        let on_time = (0..3).any(|_| {
            let started = std::time::Instant::now();
            run_builtin(Sleep, &["2"], None).expect("the sleep ends");
            let slept = started.elapsed();
            assert!(slept >= Duration::from_secs(2), "{slept:?}");
            slept < Duration::from_millis(2_100)
        });
        assert!(on_time);
    }

    #[test]
    fn sleep_rejects_malformed_durations() {
        assert!(run_builtin(Sleep, &["soon"], None).is_err());
        assert!(run_builtin(Sleep, &["-1"], None).is_err());
        assert!(run_builtin(Sleep, &[], None).is_err());
    }

    #[test]
    fn an_astronomical_sleep_is_clamped_rather_than_panicking() {
        let limits = Limits {
            timeout: Duration::from_millis(20),
            ..Limits::default()
        };
        for duration in ["1e30", "99999999999999999999", "1e300"] {
            let started = std::time::Instant::now();
            let failure = run_builtin_with(Sleep, &[duration], None, limits)
                .expect_err("an oversized sleep trips the deadline");
            assert!(matches!(failure, CommandFailure::Fatal(_)), "{duration}");
            assert!(started.elapsed() < Duration::from_secs(5), "{duration}");
        }
    }

    #[test]
    fn cat_without_arguments_preserves_input() {
        let result =
            run_builtin_with(Cat, &[], Some(json!("hi")), Limits::default()).expect("cat runs");
        assert_eq!(result.value, json!("hi"));
    }
}
