use std::{iter::Peekable, num::NonZeroUsize, ops::Range, str::CharIndices};

use clap::{Arg, ArgAction};
use dekopon_process::pipe::CHUNK_BYTES;
use regex_bites::Regex;

use crate::{
    builtins::{Builtin, CommandFailure, awk::Bracket, parse_flags},
    limits::Budget,
};

use super::basic::{Basic, Plain};

const BLANKS: [char; 2] = [' ', '\t'];
const SEPARATORS: [char; 4] = [' ', '\t', ';', '\n'];
const RUNS: &str = "this sed runs one p, d, q or s command";

pub(crate) fn parse_arguments(
    arguments: &[String],
) -> Result<(Script, Option<String>), CommandFailure> {
    let matches = parse_flags(
        clap::Command::new("sed")
            .arg(
                Arg::new("quiet")
                    .short('n')
                    .long("quiet")
                    .alias("silent")
                    .action(ArgAction::SetTrue),
            )
            .arg(
                Arg::new("extended")
                    .short('E')
                    .long("regexp-extended")
                    .action(ArgAction::SetTrue),
            )
            .arg(
                Arg::new("expression")
                    .short('e')
                    .long("expression")
                    .action(ArgAction::Append),
            )
            .arg(Arg::new("words").num_args(0..)),
        arguments,
        "sed",
        Builtin::Sed.help(),
    )?;
    let expressions = matches
        .get_many::<String>("expression")
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let mut words = matches.get_many::<String>("words").into_iter().flatten();
    let script = match expressions.as_slice() {
        [] => words.next().ok_or_else(|| {
            CommandFailure::usage(
                "sed: a script is required, as in sed -n '2,4p' or sed 's/old/new/'",
            )
        })?,
        [script] => script,
        [_, _, ..] => {
            return Err(CommandFailure::usage(format!(
                "sed: a second -e script is not supported; {RUNS}"
            )));
        }
    };
    let operand = words.next().cloned();
    if let Some(extra) = words.next() {
        return Err(CommandFailure::usage(format!(
            "sed: {extra:?} is a second input; sed reads one buffer, workspace file or stdin"
        )));
    }
    Ok((
        Script {
            quiet: matches.get_flag("quiet"),
            ..Script::parse(script, matches.get_flag("extended"))?
        },
        operand,
    ))
}

#[derive(Debug)]
pub(crate) struct Script {
    lines: Lines,
    command: Command,
    quiet: bool,
}

#[derive(Clone, Copy, Debug)]
enum Lines {
    All,
    One(Address),
    Range(Address, Address),
}

#[derive(Clone, Copy, Debug)]
enum Address {
    Line(NonZeroUsize),
    Last,
}

#[derive(Debug)]
enum Command {
    Print,
    Delete,
    Quit,
    Substitute(Substitution),
}

#[derive(Clone, Copy)]
pub(crate) enum Place {
    Earlier,
    Last,
}

#[derive(Default)]
pub(crate) struct SedState {
    range_open: bool,
    missing_newline: bool,
}

#[derive(Clone, Copy)]
enum Space<'a> {
    Line,
    Substituted(&'a Substitution),
}

fn refused(script: &str, what: &str) -> CommandFailure {
    CommandFailure::usage(format!("sed: {script:?} {what}"))
}

impl Script {
    fn parse(script: &str, extended: bool) -> Result<Self, CommandFailure> {
        let (first, text) = address(script.trim_start_matches(SEPARATORS), script)?;
        let (lines, text) = match first {
            None => (Lines::All, text),
            Some(first) => match text.trim_start_matches(BLANKS).strip_prefix(',') {
                None => (Lines::One(first), text),
                Some(rest) => {
                    let rest = rest.trim_start_matches(BLANKS);
                    if let Some(form) = ['+', '~'].into_iter().find(|step| rest.starts_with(*step))
                    {
                        return Err(refused(
                            script,
                            &format!(
                                "uses an `addr,{form}N` range, which is not supported; give both line numbers"
                            ),
                        ));
                    }
                    match address(rest, script)? {
                        (Some(second), rest) => (Lines::Range(first, second), rest),
                        (None, _) => {
                            return Err(refused(script, "has a `,` with no second address"));
                        }
                    }
                }
            },
        };
        let text = text.trim_start_matches(BLANKS);
        let mut characters = text.chars();
        let (command, rest) = match characters.next() {
            None | Some(';' | '\n') => {
                return Err(refused(script, &format!("has no command; {RUNS}")));
            }
            Some('!') => {
                return Err(refused(
                    script,
                    "negates an address with `!`, which is not supported",
                ));
            }
            Some('p') => (Command::Print, characters.as_str()),
            Some('d') => (Command::Delete, characters.as_str()),
            Some('q') => {
                match lines {
                    Lines::Range(..) => {
                        return Err(refused(script, "gives `q` a range; `q` takes one address"));
                    }
                    Lines::All | Lines::One(_) => {}
                }
                let rest = characters.as_str();
                if rest
                    .trim_start_matches(BLANKS)
                    .starts_with(|character: char| character.is_ascii_digit())
                {
                    return Err(refused(
                        script,
                        "gives `q` an exit code, which is not supported",
                    ));
                }
                (Command::Quit, rest)
            }
            Some('s') => {
                let (substitution, rest) =
                    Substitution::parse(script, characters.as_str(), extended)?;
                (Command::Substitute(substitution), rest)
            }
            Some('{') => {
                return Err(refused(
                    script,
                    "opens a `{` block, which is not supported; this sed runs one command per script",
                ));
            }
            Some(other) => {
                return Err(refused(
                    script,
                    &format!("uses the `{other}` command, which is not supported; {RUNS}"),
                ));
            }
        };
        let trailing = rest.trim_start_matches(SEPARATORS);
        if !trailing.is_empty() {
            return Err(refused(
                script,
                if rest[..rest.len() - trailing.len()].contains([';', '\n']) {
                    "has more than one command; this sed runs one command per script"
                } else {
                    "has extra characters after its command"
                },
            ));
        }
        Ok(Self {
            lines,
            command,
            quiet: false,
        })
    }

    pub(crate) fn reads_last_line(&self) -> bool {
        match self.lines {
            Lines::All => false,
            Lines::One(address) => address.is_last(),
            Lines::Range(first, second) => first.is_last() || second.is_last(),
        }
    }

    pub(crate) fn cycle(
        &self,
        line: &str,
        (number, place): (usize, Place),
        state: &mut SedState,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        let mut space = Space::Line;
        if state.selects(self.lines, number, place) {
            match &self.command {
                Command::Print => {
                    if !state.print(line, space, budget, emit)? {
                        return Ok(false);
                    }
                }
                Command::Delete => return Ok(true),
                Command::Quit => {
                    if (self.quiet || state.print(line, space, budget, emit)?)
                        && state.missing_newline
                    {
                        emit_chunks(b"\n", budget, emit)?;
                    }
                    return Ok(false);
                }
                Command::Substitute(substitution) => {
                    space = Space::Substituted(substitution);
                    if substitution.print
                        && substitution.found(line.strip_suffix('\n').unwrap_or(line), budget)?
                        && !state.print(line, space, budget, emit)?
                    {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(self.quiet || state.print(line, space, budget, emit)?)
    }
}

fn address<'a>(text: &'a str, script: &str) -> Result<(Option<Address>, &'a str), CommandFailure> {
    if let Some(rest) = text.strip_prefix('$') {
        return Ok((Some(Address::Last), rest));
    }
    if text.starts_with(['/', '\\']) {
        let form = if text.starts_with('/') {
            "/re/"
        } else {
            "\\%re%"
        };
        return Err(refused(
            script,
            &format!(
                "uses a regular-expression address (`{form}`), which is not supported; address lines by number or `$`, or select them with grep"
            ),
        ));
    }
    let digits = text
        .find(|character: char| !character.is_ascii_digit())
        .unwrap_or(text.len());
    if digits == 0 {
        return Ok((None, text));
    }
    let (number, rest) = text.split_at(digits);
    if rest.starts_with('~') {
        return Err(refused(
            script,
            "uses a `first~step` address, which is not supported",
        ));
    }
    let line = number.bytes().fold(0_usize, |line, digit| {
        line.saturating_mul(10)
            .saturating_add(usize::from(digit - b'0'))
    });
    match NonZeroUsize::new(line) {
        Some(line) => Ok((Some(Address::Line(line)), rest)),
        None if rest
            .trim_start_matches(BLANKS)
            .strip_prefix(',')
            .is_some_and(|second| second.trim_start_matches(BLANKS).starts_with(['/', '\\'])) =>
        {
            Err(refused(
                script,
                "uses `0,/re/`, which is not supported; address lines by number or `$`, or select them with grep",
            ))
        }
        None => Err(refused(script, "uses line address 0; lines count from 1")),
    }
}

impl Address {
    fn matches(self, number: usize, place: Place) -> bool {
        match (self, place) {
            (Self::Line(line), Place::Earlier | Place::Last) => line.get() == number,
            (Self::Last, Place::Last) => true,
            (Self::Last, Place::Earlier) => false,
        }
    }

    fn is_last(self) -> bool {
        match self {
            Self::Line(_) => false,
            Self::Last => true,
        }
    }
}

impl SedState {
    fn selects(&mut self, lines: Lines, number: usize, place: Place) -> bool {
        match lines {
            Lines::All => true,
            Lines::One(address) => address.matches(number, place),
            Lines::Range(first, second) => {
                if self.range_open {
                    self.range_open = !second.matches(number, place);
                    true
                } else if first.matches(number, place) {
                    self.range_open = match second {
                        Address::Line(last) => last.get() > number,
                        Address::Last => true,
                    };
                    true
                } else {
                    false
                }
            }
        }
    }

    fn print(
        &mut self,
        line: &str,
        space: Space<'_>,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        if std::mem::take(&mut self.missing_newline) && !emit_chunks(b"\n", budget, emit)? {
            return Ok(false);
        }
        let text = line.strip_suffix('\n').unwrap_or(line);
        let open = match space {
            Space::Line => emit_chunks(text.as_bytes(), budget, emit)?,
            Space::Substituted(substitution) => substitution.emit(text, budget, emit)?,
        };
        self.missing_newline = text.len() == line.len();
        Ok(open && emit_chunks(&line.as_bytes()[text.len()..], budget, emit)?)
    }
}

#[derive(Clone, Debug)]
struct Substitution {
    matcher: Matcher,
    replacement: String,
    global: bool,
    print: bool,
}

#[derive(Clone, Debug)]
enum Matcher {
    Literal { needle: String, ignore_case: bool },
    Regex(Regex),
}

impl Substitution {
    fn parse<'a>(
        script: &str,
        body: &'a str,
        extended: bool,
    ) -> Result<(Self, &'a str), CommandFailure> {
        let mut characters = body.chars();
        let Some(delimiter) = characters.next() else {
            return Err(CommandFailure::usage(
                "sed: the `s` command needs a delimiter, as in s/pattern/replacement/",
            ));
        };
        if delimiter.is_alphanumeric() || delimiter == '\\' {
            return Err(CommandFailure::usage(format!(
                "sed: {delimiter:?} is not a usable substitution delimiter"
            )));
        }

        let Some((pattern, replacement, flags)) =
            split_unescaped(characters.as_str(), delimiter, extended)?
        else {
            return Err(CommandFailure::usage(format!(
                "sed: {script:?} must be formatted as s{delimiter}pattern{delimiter}replacement{delimiter}flags; a `[` in the pattern runs to its `]`, so write `\\[` for the character itself"
            )));
        };

        let mut global = false;
        let mut ignore_case = false;
        let mut print = false;
        let mut rest = "";
        for (at, flag) in flags.char_indices() {
            match flag {
                'g' => global = true,
                'i' | 'I' => ignore_case = true,
                'p' => print = true,
                ' ' | '\t' => {}
                ';' | '\n' => {
                    rest = &flags[at..];
                    break;
                }
                other => {
                    return Err(CommandFailure::usage(format!(
                        "sed: substitution flag {other:?} is not supported; only `g`, `i` and `p` are"
                    )));
                }
            }
        }
        if pattern.is_empty() {
            return Err(CommandFailure::usage(
                "sed: an empty substitution pattern matches nothing useful",
            ));
        }

        let matcher = if extended {
            Matcher::Regex(super::extended_pattern("sed", &pattern, ignore_case)?)
        } else {
            let Basic { extended, plain } =
                super::basic_pattern("sed", &pattern, ignore_case, &mut 0)?;
            match plain {
                Some(Plain {
                    needle,
                    anchored_start: false,
                    anchored_end: false,
                }) => Matcher::Literal {
                    needle: if ignore_case {
                        needle.to_lowercase()
                    } else {
                        needle
                    },
                    ignore_case,
                },
                Some(_) | None => {
                    Matcher::Regex(super::basic_regex("sed", &pattern, &extended, ignore_case)?)
                }
            }
        };
        // An ampersand in the replacement text is rejected rather than treated as a literal
        // character, because real sed uses it to mean the matched text, and treating it as literal
        // would silently rewrite lines the script never intended.
        if has_unescaped_ampersand(&replacement) {
            return Err(CommandFailure::usage(
                "sed: `&` in a replacement means the matched text in real sed and is not supported here; write `\\&` for a literal ampersand",
            ));
        }
        if let Some(digit) = group_reference(&replacement) {
            return Err(CommandFailure::usage(format!(
                "sed: `\\{digit}` in a replacement is a capture-group reference in real sed and is not supported here; write `\\\\{digit}` for a literal backslash"
            )));
        }
        let replacement = unescape_replacement(&replacement);

        Ok((
            Self {
                matcher,
                replacement,
                global,
                print,
            },
            rest,
        ))
    }

    fn found(&self, line: &str, budget: &mut Budget) -> Result<bool, CommandFailure> {
        let mut found = false;
        self.each_match(line, budget, |_, _| {
            found = true;
            Ok(false)
        })?;
        Ok(found)
    }

    fn emit(
        &self,
        line: &str,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        let mut cursor = 0;
        let mut open = true;
        self.each_match(line, budget, |found, budget| {
            open = emit_chunks(&line.as_bytes()[cursor..found.start], budget, emit)?
                && emit_chunks(self.replacement.as_bytes(), budget, emit)?;
            cursor = found.end;
            Ok(open && self.global)
        })?;
        Ok(open && emit_chunks(&line.as_bytes()[cursor..], budget, emit)?)
    }

    fn each_match(
        &self,
        line: &str,
        budget: &mut Budget,
        visit: impl FnMut(Range<usize>, &mut Budget) -> Result<bool, CommandFailure>,
    ) -> Result<(), CommandFailure> {
        match &self.matcher {
            Matcher::Regex(regex) => visit_each(
                regex
                    .find_iter(line)
                    .map(|found| found.start()..found.end()),
                budget,
                visit,
            ),
            Matcher::Literal {
                needle,
                ignore_case: false,
            } => visit_each(
                line.match_indices(needle.as_str())
                    .map(|(start, _)| start..start + needle.len()),
                budget,
                visit,
            ),
            Matcher::Literal {
                needle,
                ignore_case: true,
            } => {
                let folded_len = line
                    .chars()
                    .flat_map(char::to_lowercase)
                    .map(char::len_utf8)
                    .sum::<usize>();
                let _charge = budget.charge_value_bytes(folded_len as u64)?;
                let folded = line.to_lowercase();
                let boundaries = line.chars().count() + 1;
                let _map_charge =
                    budget.charge_value_bytes((boundaries * size_of::<(usize, usize)>()) as u64)?;
                let mut map = Vec::with_capacity(boundaries);
                let mut folded_at = 0;
                for (original_at, character) in line.char_indices() {
                    map.push((folded_at, original_at));
                    folded_at += character.to_lowercase().map(char::len_utf8).sum::<usize>();
                }
                map.push((folded.len(), line.len()));
                let original_at = |folded_at: usize| {
                    map.binary_search_by_key(&folded_at, |&(folded, _)| folded)
                        .ok()
                        .map(|index| map[index].1)
                };
                visit_each(
                    folded
                        .match_indices(needle.as_str())
                        .filter_map(|(start, _)| {
                            Some(original_at(start)?..original_at(start + needle.len())?)
                        }),
                    budget,
                    visit,
                )
            }
        }
    }
}

fn visit_each(
    matches: impl Iterator<Item = Range<usize>>,
    budget: &mut Budget,
    mut visit: impl FnMut(Range<usize>, &mut Budget) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    for found in matches {
        budget.check_deadline()?;
        if !visit(found, budget)? {
            break;
        }
    }
    Ok(())
}

pub(crate) fn emit_chunks(
    bytes: &[u8],
    budget: &mut Budget,

    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<bool, CommandFailure> {
    for chunk in bytes.chunks(CHUNK_BYTES) {
        budget.charge_step()?;
        if !emit(chunk)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn unescape_replacement(replacement: &str) -> String {
    let mut unescaped = String::with_capacity(replacement.len());
    let mut characters = replacement.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            unescaped.push(character);
            continue;
        }
        match characters.next() {
            Some(escaped @ ('\\' | '&')) => unescaped.push(escaped),
            Some(other) => unescaped.push(other),
            None => unescaped.push('\\'),
        }
    }
    unescaped
}

fn group_reference(replacement: &str) -> Option<char> {
    let mut characters = replacement.chars();
    while let Some(character) = characters.next() {
        if character != '\\' {
            continue;
        }
        match characters.next() {
            Some(next) if next.is_ascii_digit() => return Some(next),
            Some(_) => continue,
            None => break,
        }
    }
    None
}

fn has_unescaped_ampersand(replacement: &str) -> bool {
    let mut characters = replacement.chars();
    while let Some(character) = characters.next() {
        if character == '\\' {
            characters.next();
            continue;
        }
        if character == '&' {
            return true;
        }
    }
    false
}

type Fields<'a> = (String, String, &'a str);

fn split_unescaped(
    body: &str,
    delimiter: char,
    extended: bool,
) -> Result<Option<Fields<'_>>, CommandFailure> {
    let mut pattern = String::new();
    let mut replacement = String::new();
    let mut in_pattern = true;
    let mut bracket = Bracket::Outside;
    let mut characters = body.char_indices().peekable();
    while let Some((at, character)) = characters.next() {
        if character == delimiter && bracket == Bracket::Outside {
            if !in_pattern {
                let flags = &body[at + delimiter.len_utf8()..];
                return Ok(Some((pattern, replacement, flags)));
            }
            in_pattern = false;
            continue;
        }
        let field = if in_pattern {
            &mut pattern
        } else {
            &mut replacement
        };
        let next = characters.peek().map(|(_, next)| *next);
        if in_pattern && bracket.starts_class(character, next) {
            field.push(character);
            if let Some((_, marker)) = characters.next() {
                field.push(marker);
                bracket = Bracket::Class(marker);
            }
            continue;
        }
        if in_pattern {
            bracket.character(character, false);
        }
        let in_bracket = bracket != Bracket::Outside;
        if character != '\\'
            || (in_bracket && !next.is_some_and(|next| "\\ntrfvaxodc".contains(next)))
        {
            field.push(character);
            continue;
        }
        match characters.next() {
            Some((_, escaped)) if escaped == delimiter && !in_bracket => {
                if !in_pattern {
                    field.push('\\');
                }
                field.push(escaped);
            }
            Some((_, 'n')) => field.push('\n'),
            Some((_, 't')) => field.push('\t'),
            Some((_, 'r')) => field.push('\r'),
            Some((_, 'f')) => field.push('\x0c'),
            Some((_, 'v')) => field.push('\x0b'),
            Some((_, 'a')) => field.push('\x07'),
            // Under `-E` the engine reads these itself, and there `\d` is a digit.
            Some((_, kind @ ('x' | 'o' | 'd' | 'c'))) if !(in_pattern && extended) => {
                match character_code(kind, delimiter, &mut characters) {
                    Some(code) => {
                        let decoded = u8::try_from(code)
                            .ok()
                            .filter(u8::is_ascii)
                            .map(char::from)
                            .ok_or_else(|| {
                                CommandFailure::usage(format!(
                                    "sed: `\\{kind}` with a code past ASCII ({code}) is not supported; write the character itself"
                                ))
                            })?;
                        if !in_pattern && ['&', '\\'].contains(&decoded) {
                            field.push('\\');
                        }
                        field.push(decoded);
                    }
                    None if in_bracket || kind == 'c' => {
                        return Err(CommandFailure::usage(format!(
                            "sed: `\\{kind}` starts a character code, as in `\\x1b`, `\\o33`, `\\d027` or `\\c[`, and none follows it; in a bracket write `0-9` for a digit and `\\\\` for a backslash"
                        )));
                    }
                    None => {
                        field.push('\\');
                        field.push(kind);
                    }
                }
            }
            Some((_, other)) => {
                field.push('\\');
                field.push(other);
            }
            None => field.push('\\'),
        }
    }
    Ok(None)
}

fn character_code(
    kind: char,
    delimiter: char,
    characters: &mut Peekable<CharIndices<'_>>,
) -> Option<u32> {
    let (radix, most) = match kind {
        'x' => (16, 2),
        'o' => (8, 3),
        'd' => (10, 3),
        _ => {
            let (_, control) = characters
                .next_if(|(_, next)| next.is_ascii() && !['\\', delimiter].contains(next))?;
            return Some(u32::from(control.to_ascii_uppercase()) ^ 0x40);
        }
    };
    let mut code = None;
    for _ in 0..most {
        let digit = characters.peek().and_then(|(_, next)| next.to_digit(radix));
        let Some(digit) = digit else { break };
        characters.next();
        code = Some(code.unwrap_or(0) * radix + digit);
    }
    code
}

#[cfg(test)]
mod tests {
    use dekopon_process::{ExitCode, Limits, ThreadName, pipe::CHUNK_BYTES};
    use serde_json::{Value, json};

    use crate::{
        builtins::{
            Builtin, CommandFailure, CommandResult,
            text::stream::{run_bytes, run_test},
        },
        limits::Budget,
        pipe,
    };

    use super::Script;

    fn sed(arguments: &[&str], input: Value) -> CommandResult {
        run_test(Builtin::Sed, arguments, input).expect("sed runs")
    }

    fn sed_bytes(arguments: &[&str], input: &[u8]) -> Vec<u8> {
        let (output, status) = run_bytes(Builtin::Sed, arguments, input).expect("sed runs");
        assert_eq!(status, ExitCode::SUCCESS, "{arguments:?}");
        output
    }

    fn assert_refused(arguments: &[&str], named: &str) {
        match run_bytes(Builtin::Sed, arguments, b"a\n") {
            Err(CommandFailure::Status { message, status }) => {
                assert_eq!(status, ExitCode::SYNTAX, "{arguments:?}: {message}");
                assert!(message.contains(named), "{arguments:?}: {message}");
            }
            other => panic!("{arguments:?} must be refused, got {other:?}"),
        }
    }

    const FIVE: &[u8] = b"1\n2\n3\n4\n5\n";
    const UNTERMINATED: &[u8] = b"1\n2\n3";

    const GNU_SED_4_10: &[(&[&str], &[u8], &[u8])] = &[
        (&["-n", "2,4p"], FIVE, b"2\n3\n4\n"),
        (&["-n", "4,2p"], FIVE, b"4\n"),
        (&["-n", "$p"], FIVE, b"5\n"),
        (&["-n", "3,$p"], FIVE, b"3\n4\n5\n"),
        (&["-n", "$,2p"], FIVE, b"5\n"),
        (&["-n", "4,9p"], FIVE, b"4\n5\n"),
        (&["-n", "7,9p"], FIVE, b""),
        (&["-n", "02p"], FIVE, b"2\n"),
        (&["2p"], FIVE, b"1\n2\n2\n3\n4\n5\n"),
        (&["2,4d"], FIVE, b"1\n5\n"),
        (&["$d"], FIVE, b"1\n2\n3\n4\n"),
        (&["3q"], FIVE, b"1\n2\n3\n"),
        (&["-n", "3q"], FIVE, b""),
        (&["-n", "s/3/x/p"], FIVE, b"x\n"),
        (&["2,3s/2/x/"], FIVE, b"1\nx\n3\n4\n5\n"),
        (&["-E", "2,3s/[0-9]/x/"], FIVE, b"1\nx\nx\n4\n5\n"),
        (&["-n", "1,5 p"], FIVE, b"1\n2\n3\n4\n5\n"),
        (&["-n", " 2p"], FIVE, b"2\n"),
        (&["-n", "2p;"], FIVE, b"2\n"),
        (&["-n", "2 , 3p"], FIVE, b"2\n3\n"),
        (&["-n", "2p ; "], FIVE, b"2\n"),
        (&["-ne", "2p"], FIVE, b"2\n"),
        (&["-nE", "2p"], FIVE, b"2\n"),
        (&["-En", "2p"], FIVE, b"2\n"),
        (&["--quiet", "2p"], FIVE, b"2\n"),
        (&["--silent", "2p"], FIVE, b"2\n"),
        (&["-n", "-e2p"], FIVE, b"2\n"),
        (&["-n", "--expression=2p"], FIVE, b"2\n"),
        (&["-e", "2p", "-n"], FIVE, b"2\n"),
        (&["-n", "2,99999999999999999999999p"], FIVE, b"2\n3\n4\n5\n"),
        (&["-n", "$p"], UNTERMINATED, b"3"),
        (&["-n", "2,3p"], UNTERMINATED, b"2\n3"),
        (&["1d"], UNTERMINATED, b"2\n3"),
        (&["$p"], UNTERMINATED, b"1\n2\n3\n3"),
        (&["3q"], UNTERMINATED, b"1\n2\n3\n"),
        (&["$q"], UNTERMINATED, b"1\n2\n3\n"),
        (&["p"], b"x", b"x\nx"),
        (&["s/a/b/p"], b"a", b"b\nb"),
        (&["-n", "$p"], b"", b""),
        (&["1q"], b"", b""),
        (&["s/a/x/p"], b"a\nb\n", b"x\nx\nb\n"),
        (&["-n", "s/a/x/gp"], b"a\nb\n", b"x\n"),
        (&["-n", "s/a/x/pg"], b"a\nb\n", b"x\n"),
        (&["$s/b/y/"], b"a\nb\n", b"a\ny\n"),
        (&["s/a/b/ g"], b"aa\n", b"bb\n"),
    ];

    #[test]
    fn line_addresses_and_commands_match_gnu_sed_byte_for_byte() {
        for (arguments, input, expected) in GNU_SED_4_10 {
            assert_eq!(
                std::str::from_utf8(&sed_bytes(arguments, input)),
                std::str::from_utf8(expected),
                "{arguments:?} over {:?}",
                std::str::from_utf8(input)
            );
        }
    }

    #[test]
    fn the_last_line_is_known_across_a_chunk_boundary() {
        let lines = b"x\n".repeat(CHUNK_BYTES / 2);
        let mut input = lines.clone();
        input.extend_from_slice(b"last\n");
        assert_eq!(sed_bytes(&["-n", "$p"], &input), b"last\n");
        assert_eq!(sed_bytes(&["$d"], &input), lines);
    }

    fn first_output_before_stdin_closes(arguments: &[&str], writes: &[&[u8]]) -> Vec<u8> {
        let (mut writer, mut reader) = pipe::pipe(
            None,
            None,
            crate::interp::telemetry::stage_read,
            crate::interp::telemetry::stage_write,
        );
        let (sent, received) = std::sync::mpsc::sync_channel(16);
        let mut budget = Budget::start(Limits::default());
        let [permit] = budget.tree().shell_threads().reserve().unwrap();
        let arguments = arguments
            .iter()
            .map(|argument| (*argument).to_owned())
            .collect::<Vec<_>>();
        std::thread::scope(|scope| {
            let worker = permit
                .spawn(scope, ThreadName::new("sh-sed-test"), || {
                    Builtin::Sed.run_text(&arguments, &mut reader, &mut budget, |bytes| {
                        sent.send(bytes.to_vec()).expect("the consumer is alive");
                        Ok(true)
                    })
                })
                .unwrap();
            for bytes in writes {
                assert_eq!(writer.write(bytes), pipe::WriteOutcome::Accepted);
            }
            let first = received
                .recv_timeout(std::time::Duration::from_secs(2))
                .expect("output arrives before stdin closes");
            drop(writer);
            assert_eq!(
                worker.join().expect("stage joins").expect("sed completes"),
                ExitCode::SUCCESS
            );
            first
        })
    }

    #[test]
    fn a_line_leaves_before_stdin_closes_and_only_a_last_line_address_waits_for_the_next_byte() {
        assert_eq!(
            first_output_before_stdin_closes(&["-n", "1p"], &[b"1\n"]),
            b"1"
        );
        assert_eq!(
            first_output_before_stdin_closes(&["$d"], &[b"1\n", b"2"]),
            b"1"
        );
    }

    #[test]
    fn unsupported_forms_are_refused_by_name_with_the_usage_status() {
        let forms: &[(&[&str], &str)] = &[
            (&["-n", "0p"], "line address 0"),
            (&["-n", "/re/p"], "`/re/`"),
            (&["-n", r"\%re%p"], r"`\%re%`"),
            (&["-n", "0,/re/p"], "`0,/re/`"),
            (&["-n", "1~2p"], "`first~step`"),
            (&["-n", "1,+2p"], "`addr,+N`"),
            (&["-n", "1,~2p"], "`addr,~N`"),
            (&["-n", "2!p"], "`!`"),
            (&["-n", "1p;3p"], "more than one command"),
            (&["-n", "1p\n3p"], "more than one command"),
            (&["-n", "2,3{p}"], "`{` block"),
            (&["-n", "-e", "1p", "-e", "3p"], "second -e"),
            (&["2q5"], "exit code"),
            (&["2q 5"], "exit code"),
            (&["2Q5"], "`Q`"),
            (&["1,2q"], "one address"),
            (&["s/a/b/2"], "'2'"),
            (&["s/a/b/w out"], "'w'"),
            (&["s/a/b/e"], "'e'"),
            (&["s/a/b/m"], "'m'"),
            (&["s/a/b/M"], "'M'"),
            (&["-n", "1p", "one", "two"], "\"two\" is a second input"),
            (&["2,3"], "no command"),
            (&["2pp"], "extra characters"),
            (&["p x"], "extra characters"),
        ];
        for (arguments, named) in forms {
            assert_refused(arguments, named);
        }
        for command in "aicy=lnNPDhHgGxbtTrRwWeFzQv".chars() {
            assert_refused(
                &["-n", &format!("2{command}")],
                &format!("`{command}` command"),
            );
        }
    }

    #[test]
    fn replaces_the_first_occurrence_by_default() {
        assert_eq!(sed(&["s/a/X/"], json!("banana")).value, json!("bXnana"));
    }

    #[test]
    fn the_g_flag_replaces_every_occurrence() {
        assert_eq!(sed(&["s/a/X/g"], json!("banana")).value, json!("bXnXnX"));
    }

    #[test]
    fn the_i_flag_folds_case() {
        assert_eq!(sed(&["s/A/X/gi"], json!("Banana")).value, json!("BXnXnX"));
    }

    #[test]
    fn the_i_flag_edits_the_matched_bytes_when_folding_changes_a_length() {
        assert_eq!(
            sed(&["s/tan/X/i"], json!("İstanbul")).value,
            json!("İsXbul")
        );
        assert_eq!(sed(&["s/ος/X/i"], json!("ΟΣ")).value, json!("X"));
        assert_eq!(sed(&["s/i/y/gi"], json!("İi")).value, json!("İy"));
    }

    #[test]
    fn a_doubled_backslash_in_a_replacement_writes_one_backslash() {
        assert_eq!(sed(&[r"s/a/\\1/"], json!("a")).value, json!(r"\1"));
        assert_eq!(sed(&[r"s/a/\\\\1/"], json!("a")).value, json!(r"\\1"));
    }

    #[test]
    fn an_escaped_character_in_a_replacement_writes_the_character() {
        assert_eq!(sed(&[r"s/,/\./g"], json!("1,5")).value, json!("1.5"));
        assert_eq!(
            sed(&[r"s/USD/\$/"], json!("cost USD")).value,
            json!("cost $")
        );
        assert_eq!(
            sed(&["-E", r"s/USD/\$/"], json!("cost USD")).value,
            json!("cost $")
        );
        assert_eq!(sed(&[r"s/a/\&/"], json!("a")).value, json!("&"));
    }

    #[test]
    fn an_escaped_delimiter_in_a_replacement_writes_the_delimiter() {
        assert_eq!(sed(&[r"s&a&\&&"], json!("a")).value, json!("&"));
        assert_eq!(sed(&[r"s|a|\||"], json!("a")).value, json!("|"));
    }

    #[test]
    fn operates_line_by_line_over_text() {
        assert_eq!(
            sed(&["s/o/0/g"], json!("foo\nbop")).value,
            json!("f00\nb0p")
        );
    }

    #[test]
    fn alternate_delimiters_and_escapes_work() {
        assert_eq!(
            sed(&["s|/usr|/opt|"], json!("/usr/bin")).value,
            json!("/opt/bin")
        );
        assert_eq!(sed(&[r"s/a\/b/x/"], json!("a/b")).value, json!("x"));
    }

    #[test]
    fn malformed_scripts_are_rejected() {
        for script in ["s/a", "s/a/b/z", "s//x/", "sxaxbx"] {
            assert!(
                Script::parse(script, false).is_err(),
                "{script:?} must be rejected"
            );
            assert!(
                Script::parse(script, true).is_err(),
                "{script:?} must be rejected under -E too"
            );
        }
    }

    #[test]
    fn an_ampersand_in_a_replacement_is_refused_unless_escaped() {
        assert_refused(&["s/x/[&]/"], "matched text");
        assert_eq!(sed(&[r"s/x/a\&b/"], json!("x")).value, json!("a&b"));
    }

    #[test]
    fn delimiters_and_escapes_in_a_pattern_split_as_gnu_sed_splits_them() {
        // Each row is what GNU sed 4.10 prints.
        for (script, input, expected) in [
            ("s/[^/]*$//", "a/b/c\n", "a/b/\n"),
            (r"s/[\/]/X/g", "a\\/b\n", "aXXb\n"),
            (r"s/[\]/X/g", "a\\]b\n", "aX]b\n"),
            (r"s/[\\n]/X/g", "\\n\n", "XX\n"),
            ("s/[]/]/X/g", "a]b\n", "aXb\n"),
            ("s/[^]/]/X/g", "a/b\n", "X/X\n"),
            ("s/[[:alpha:]/]/X/g", "a/1:b\n", "XX1:X\n"),
            (r"s/\[/X/", "a[b\n", "aXb\n"),
            (r"s/[\t]/X/g", "at\t\\\n", "atX\\\n"),
            (r"s/\r$//", "a\r\n", "a\n"),
            (r"s/$/\r/", "a\n", "a\r\n"),
            (r"s|a\|b|X|", "a|b\n", "X\n"),
            (r"s+a\+b+X+", "a+b\n", "X\n"),
            (r"s.a\.b.X.", "axb\n", "X\n"),
            ("s/x*/-/g", "abc\n", "-a-b-c-\n"),
            ("s/^ *//", "  a b\n", "a b\n"),
            ("s/^a/X/g", "aaa\n", "Xaa\n"),
            ("s/a$/X/", "aaa\n", "aaX\n"),
        ] {
            assert_eq!(
                std::str::from_utf8(&sed_bytes(&[script], input.as_bytes())),
                Ok(expected),
                "{script}"
            );
        }
        assert_eq!(sed_bytes(&["-E", "s/[^/]+$//"], b"a/b/c\n"), b"a/b/\n");
        assert_refused(&["s/[/X/"], r"write `\[` for the character itself");
    }

    #[test]
    fn character_codes_name_the_character_gnu_sed_reads() {
        // Each row is what GNU sed 4.10 prints.
        for (script, input, expected) in [
            (r"s/[\x00-\x1F]//g", "A1\tB\n", "A1B\n"),
            (r"s/[^\x20-\x7e]//g", "A1\tB\\\n", "A1B\\\n"),
            (r"s/[\d009]/X/g", "ad\\09\t\n", "ad\\09X\n"),
            (r"s/[\d9]/X/g", "ad\\9\t\n", "ad\\9X\n"),
            (r"s/[\o11]/X/g", "ao\\1\t\n", "ao\\1X\n"),
            (r"s/[\cI]/X/g", "acI\\\t\n", "acI\\X\n"),
            (r"s/\ci/X/g", "aci\t\n", "aciX\n"),
            (r"s/\x1b\[[0-9;]*m//g", "\x1b[1;31mred\x1b[0m\n", "red\n"),
            (r"s/\x4b41/X/", "aK41\n", "aX\n"),
            (r"s/\d0655/X/", "aA5\n", "aX\n"),
            (r"s/\o1015/X/", "aA5\n", "aX\n"),
            (r"s/\x2e/X/", "a.b\n", "X.b\n"),
            (r"s/a\x2fb/X/", "a/b\n", "X\n"),
            (r"s/[\\x41]/X/g", "\\x41A\n", "XXXXA\n"),
            (r"s/a/\x41\o102\d067\cI\d\xg\o9/", "a\n", "ABC\tdxgo9\n"),
            (r"s/a/[\x26\x5c1]/", "a\n", "[&\\1]\n"),
        ] {
            assert_eq!(
                std::str::from_utf8(&sed_bytes(&[script], input.as_bytes())),
                Ok(expected),
                "{script}"
            );
        }
        assert_eq!(
            sed_bytes(&["-E", r"s/\d[\d]\x2b/\x2d/"], b"d12+\n"),
            b"d-\n"
        );
        for (script, named) in [
            (r"s/[\d]/X/", r"`\d` starts a character code"),
            (r"s/[\xg]/X/", r"`\x` starts a character code"),
            (r"s/\c/X/", r"`\c` starts a character code"),
            (r"s/\xc3\xa9/X/", r"`\x` with a code past ASCII (195)"),
            (r"s/a/\d300/", r"`\d` with a code past ASCII (300)"),
            (r"s/\d/X/", "write `[0-9]` for a digit"),
        ] {
            assert_refused(&[script], named);
        }
    }

    #[test]
    fn an_escaped_dollar_is_text_and_a_bare_one_an_anchor() {
        assert_eq!(
            sed(&[r"s/price\$/cost/"], json!("the price$ line")).value,
            json!("the cost line")
        );
        assert_eq!(
            sed(&[r"s/price\\$/cost/"], json!(r"the price\")).value,
            json!("the cost")
        );
    }

    #[test]
    fn unsupported_flags_are_rejected_by_name() {
        for flag in [
            "-i", "-r", "-s", "-z", "-u", "-l", "-f", "--posix", "--debug",
        ] {
            assert_refused(&[flag, "p"], &format!("option not yet supported: {flag} "));
        }
        assert_refused(&["-ni", "p"], "option not yet supported: -i ");
    }

    #[test]
    fn the_e_flag_substitutes_with_the_regex_engine() {
        assert_eq!(
            sed(&["-E", "s/^ *//"], json!("   indented")).value,
            json!("indented")
        );
        assert_eq!(
            sed(&["-E", "s/[0-9]+/N/g"], json!("a1b22c333")).value,
            json!("aNbNcN")
        );
        assert_eq!(
            sed(&["-E", "s/a+/X/"], json!("aaa aaa")).value,
            json!("X aaa")
        );
        assert_eq!(
            sed(&["-E", "s/A+/X/gi"], json!("aaa aaa")).value,
            json!("X X")
        );
        assert_eq!(
            sed(&["-E", "s/o$/0/"], json!("foo\nof")).value,
            json!("fo0\nof")
        );
    }

    #[test]
    fn an_e_replacement_stays_literal_text() {
        assert_eq!(sed(&["-E", "s/(a)(b)/$2/"], json!("ab")).value, json!("$2"));
        for script in [r"s/(a)/\1/", r"s/a/\1/"] {
            let failure = Script::parse(script, true).expect_err(script);
            assert!(
                format!("{failure:?}").contains("capture-group reference"),
                "{script}: {failure:?}"
            );
        }
        assert!(Script::parse(r"s/a/\\1/", true).is_ok());
    }

    #[test]
    fn an_uncompilable_e_pattern_fails_rather_than_matching_nothing() {
        let failure = run_test(Builtin::Sed, &["-E", "s/a(/x/"], json!("a("))
            .expect_err("an unclosed group is not a literal");
        assert!(
            format!("{failure:?}").contains("closing ')'"),
            "{failure:?}"
        );
    }
}
