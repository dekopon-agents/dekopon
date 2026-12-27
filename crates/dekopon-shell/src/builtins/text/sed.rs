use std::{iter::Peekable, num::NonZeroUsize, ops::Range, str::CharIndices};

use clap::{Arg, ArgAction};
use dekopon_process::pipe::CHUNK_BYTES;

use crate::{
    builtins::{Builtin, CommandFailure, awk::Bracket, parse_flags_or, unsupported_flag},
    limits::Budget,
};

use super::{
    EXTENDED_PATTERN_MAX_BYTES, Regex,
    basic::{Basic, Plain},
};

const BLANKS: [char; 2] = [' ', '\t'];
const SEPARATORS: [char; 4] = [' ', '\t', ';', '\n'];
const RUNS: &str = "this sed runs the commands p, d, q and s";

pub(crate) fn parse_arguments(
    arguments: &[String],
    file_edit: Option<&str>,
) -> Result<(Script, Option<String>), CommandFailure> {
    let matches = parse_flags_or(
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
                    .short_alias('r')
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
        |flag| match (flag, file_edit) {
            ("-i" | "--in-place", Some(file_edit)) => {
                CommandFailure::usage(format!("sed: {flag} is not supported; {file_edit}"))
            }
            ("-i" | "--in-place", None) => {
                CommandFailure::usage(format!("sed: {flag} is not supported"))
            }
            (_, Some(_) | None) => unsupported_flag("sed", flag, Builtin::Sed.help()),
        },
    )?;
    let mut scripts = matches
        .get_many::<String>("expression")
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let mut words = matches.get_many::<String>("words").into_iter().flatten();
    if scripts.is_empty() {
        scripts.push(words.next().ok_or_else(|| {
            CommandFailure::usage(
                "sed: a script is required, as in sed -n '2,4p' or sed 's/old/new/'",
            )
        })?);
    }
    let operand = words.next().cloned();
    if let Some(extra) = words.next() {
        return Err(CommandFailure::usage(format!(
            "sed: {extra:?} is a second input; sed reads one buffer, workspace file or stdin"
        )));
    }
    let syntax = if matches.get_flag("extended") {
        Syntax::Extended
    } else {
        Syntax::Basic
    };
    Ok((
        Script {
            commands: parse_scripts(&scripts, syntax)?,
            quiet: matches.get_flag("quiet"),
        },
        operand,
    ))
}

fn parse_scripts(
    scripts: &[impl AsRef<str>],
    syntax: Syntax,
) -> Result<Vec<Command>, CommandFailure> {
    let mut patterns = Patterns {
        syntax,
        used_bytes: 0,
    };
    let mut commands = Vec::new();
    for script in scripts {
        let script = script.as_ref();
        let mut rest = script.trim_start_matches(SEPARATORS);
        while !rest.is_empty() {
            let (command, after) = Command::parse(script, rest, &mut patterns)?;
            commands.push(command);
            let after = after.trim_start_matches(BLANKS);
            rest = after.trim_start_matches(SEPARATORS);
            if !after.is_empty() && rest.len() == after.len() {
                return Err(refused(
                    script,
                    &format!("has extra characters after a command: {after:?}"),
                ));
            }
        }
    }
    Ok(commands)
}

#[derive(Debug)]
pub(crate) struct Script {
    commands: Vec<Command>,
    quiet: bool,
}

#[derive(Debug)]
struct Command {
    lines: Lines,
    negated: bool,
    action: Action,
}

#[derive(Debug)]
enum Lines {
    All,
    One(Address),
    Range(Address, Address),
}

#[derive(Debug)]
enum Address {
    Line(NonZeroUsize),
    Last,
    Pattern(Matcher),
}

#[derive(Debug)]
enum Action {
    Print,
    Delete,
    Quit,
    Substitute(Substitution),
}

#[derive(Clone, Copy)]
enum Syntax {
    Basic,
    Extended,
}

struct Patterns {
    syntax: Syntax,
    used_bytes: usize,
}

#[derive(Clone, Copy)]
pub(crate) enum Place {
    Earlier,
    Last,
}

#[derive(Clone, Copy)]
enum RangeState {
    Unopened,
    Open,
    Closed,
}

impl RangeState {
    fn selects(
        &mut self,
        (first, second): (&Address, &Address),
        text: &str,
        at: (usize, Place),
        budget: &mut Budget,
    ) -> Result<bool, CommandFailure> {
        let (number, _) = at;
        let (entered, on_first) = match (*self, first) {
            (Self::Open, _) => (true, false),
            // An earlier `d` can keep the first or last line itself from this command.
            (Self::Unopened, Address::Line(line)) => (number >= line.get(), number == line.get()),
            (Self::Closed, Address::Line(_)) => (false, false),
            (Self::Unopened | Self::Closed, Address::Last | Address::Pattern(_)) => {
                let starts = first.matches(text, at, budget)?;
                (starts, starts)
            }
        };
        if !entered {
            return Ok(false);
        }
        let (selected, ends) = match (second, *self) {
            (Address::Line(last), _) => (on_first || number <= last.get(), number >= last.get()),
            (Address::Last | Address::Pattern(_), Self::Open) => {
                (true, second.matches(text, at, budget)?)
            }
            (Address::Last | Address::Pattern(_), Self::Unopened | Self::Closed) => (true, false),
        };
        *self = if ends { Self::Closed } else { Self::Open };
        Ok(selected)
    }
}

#[derive(Default)]
pub(crate) struct SedState {
    ranges: Vec<RangeState>,
    missing_newline: bool,
}

fn refused(script: &str, what: &str) -> CommandFailure {
    CommandFailure::usage(format!("sed: {script:?} {what}"))
}

impl Command {
    fn parse<'a>(
        script: &str,
        text: &'a str,
        patterns: &mut Patterns,
    ) -> Result<(Self, &'a str), CommandFailure> {
        let (first, text) = address(text, script, patterns)?;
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
                                "uses an `addr,{form}N` range, which is not supported; end the range with a line number or a `/pattern/`, or use `grep -A N PATTERN` for the lines after a match"
                            ),
                        ));
                    }
                    match address(rest, script, patterns)? {
                        (Some(second), rest) => (Lines::Range(first, second), rest),
                        (None, _) => {
                            return Err(refused(script, "has a `,` with no second address"));
                        }
                    }
                }
            },
        };
        let text = text.trim_start_matches(BLANKS);
        let (negated, text) = match text.strip_prefix('!') {
            None => (false, text),
            Some(text) => (true, text.trim_start_matches(BLANKS)),
        };
        let mut characters = text.chars();
        let (action, rest) = match characters.next() {
            None | Some(';' | '\n') => {
                return Err(refused(
                    script,
                    &format!("has an address with no command; {RUNS}"),
                ));
            }
            Some('!') => return Err(refused(script, "has more than one `!` after an address")),
            Some('p') => (Action::Print, characters.as_str()),
            Some('d') => (Action::Delete, characters.as_str()),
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
                (Action::Quit, rest)
            }
            Some('s') => {
                let (substitution, rest) =
                    Substitution::parse(script, characters.as_str(), patterns)?;
                (Action::Substitute(substitution), rest)
            }
            Some('{') => {
                return Err(refused(
                    script,
                    "opens a `{` block, which is not supported; give each command its own address, separated by `;`, as in `2,4s/a/b/;2,4p`",
                ));
            }
            Some(other) => {
                return Err(refused(
                    script,
                    &format!("uses the `{other}` command, which is not supported; {RUNS}"),
                ));
            }
        };
        Ok((
            Self {
                lines,
                negated,
                action,
            },
            rest,
        ))
    }

    fn selects(
        &self,
        text: &str,
        (number, place): (usize, Place),
        range: &mut RangeState,
        budget: &mut Budget,
    ) -> Result<bool, CommandFailure> {
        let within = match &self.lines {
            Lines::All => true,
            Lines::One(address) => address.matches(text, (number, place), budget)?,
            Lines::Range(first, second) => {
                range.selects((first, second), text, (number, place), budget)?
            }
        };
        Ok(within != self.negated)
    }
}

impl Script {
    pub(crate) fn reads_last_line(&self) -> bool {
        self.commands.iter().any(|command| match &command.lines {
            Lines::All => false,
            Lines::One(address) => address.is_last(),
            Lines::Range(first, second) => first.is_last() || second.is_last(),
        })
    }

    pub(crate) fn cycle(
        &self,
        line: &str,
        at: (usize, Place),
        state: &mut SedState,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        let text = line.strip_suffix('\n').unwrap_or(line);
        let newline = &line[text.len()..];
        let mut held: Option<String> = None;
        state
            .ranges
            .resize(self.commands.len(), RangeState::Unopened);
        for (index, command) in self.commands.iter().enumerate() {
            budget.check_deadline()?;
            let space = held.as_deref().unwrap_or(text);
            if !command.selects(space, at, &mut state.ranges[index], budget)? {
                continue;
            }
            match &command.action {
                Action::Print => {
                    if !state.print(space, newline, budget, emit)? {
                        return Ok(false);
                    }
                }
                Action::Delete => return Ok(true),
                Action::Quit => {
                    if (self.quiet || state.print(space, newline, budget, emit)?)
                        && state.missing_newline
                    {
                        emit_chunks(b"\n", budget, emit)?;
                    }
                    return Ok(false);
                }
                // Nothing reads this line again, so its result need not fit in memory.
                Action::Substitute(substitution)
                    if index + 1 == self.commands.len() && !self.quiet && !substitution.print =>
                {
                    let mut open = state.start_line(budget, emit)?;
                    let end = substitution.replace(space, budget, |part, budget| {
                        open = open && emit_chunks(part.as_bytes(), budget, emit)?;
                        Ok(open)
                    })?;
                    let rest = &space[end.unwrap_or(0)..];
                    return Ok(open
                        && emit_chunks(rest.as_bytes(), budget, emit)?
                        && state.end_line(newline, budget, emit)?);
                }
                Action::Substitute(substitution) => {
                    let mut changed = String::new();
                    let end = substitution.replace(space, budget, |part, _| {
                        changed.push_str(part);
                        Ok(true)
                    })?;
                    let Some(end) = end else { continue };
                    changed.push_str(&space[end..]);
                    let changed = held.insert(changed);
                    if substitution.print && !state.print(changed, newline, budget, emit)? {
                        return Ok(false);
                    }
                }
            }
        }
        let space = held.as_deref().unwrap_or(text);
        Ok(self.quiet || state.print(space, newline, budget, emit)?)
    }
}

fn address<'a>(
    text: &'a str,
    script: &str,
    patterns: &mut Patterns,
) -> Result<(Option<Address>, &'a str), CommandFailure> {
    if let Some(rest) = text.strip_prefix('$') {
        return Ok((Some(Address::Last), rest));
    }
    if let Some(body) = text.strip_prefix('/') {
        let Some((pattern, rest)) = field(body, '/', Field::Pattern(patterns.syntax))? else {
            return Err(refused(
                script,
                "opens a `/pattern/` address that nothing closes; a `[` in the pattern runs to its `]`, so write `\\[` for the character itself",
            ));
        };
        if let Some(flag) = ['I', 'M'].into_iter().find(|flag| rest.starts_with(*flag)) {
            return Err(refused(
                script,
                &format!(
                    "gives an address the `{flag}` flag, as in `/re/{flag}`, which is not supported; name both cases in the pattern, as in `[Aa]`"
                ),
            ));
        }
        let matcher = patterns.matcher(&pattern, false)?;
        return Ok((Some(Address::Pattern(matcher)), rest));
    }
    if text.starts_with('\\') {
        return Err(refused(
            script,
            "uses a `\\%re%` address, which is not supported; write `/re/`, with `\\/` for a slash",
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
    match line_number(number) {
        Some(line) => Ok((Some(Address::Line(line)), rest)),
        None if rest
            .trim_start_matches(BLANKS)
            .strip_prefix(',')
            .is_some_and(|second| second.trim_start_matches(BLANKS).starts_with(['/', '\\'])) =>
        {
            Err(refused(
                script,
                "uses `0,/re/`, which is not supported; `1,/re/` looks for the end from line 2 on",
            ))
        }
        None => Err(refused(script, "uses line address 0; lines count from 1")),
    }
}

fn line_number(digits: &str) -> Option<NonZeroUsize> {
    NonZeroUsize::new(digits.bytes().fold(0_usize, |number, digit| {
        number
            .saturating_mul(10)
            .saturating_add(usize::from(digit - b'0'))
    }))
}

impl Address {
    fn matches(
        &self,
        text: &str,
        (number, place): (usize, Place),
        budget: &mut Budget,
    ) -> Result<bool, CommandFailure> {
        match (self, place) {
            (Self::Line(line), Place::Earlier | Place::Last) => Ok(line.get() == number),
            (Self::Last, Place::Last) => Ok(true),
            (Self::Last, Place::Earlier) => Ok(false),
            (Self::Pattern(matcher), Place::Earlier | Place::Last) => matcher.found(text, budget),
        }
    }

    fn is_last(&self) -> bool {
        match self {
            Self::Line(_) | Self::Pattern(_) => false,
            Self::Last => true,
        }
    }
}

impl SedState {
    fn print(
        &mut self,
        text: &str,
        newline: &str,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        Ok(self.start_line(budget, emit)?
            && emit_chunks(text.as_bytes(), budget, emit)?
            && self.end_line(newline, budget, emit)?)
    }

    fn start_line(
        &mut self,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        Ok(!std::mem::take(&mut self.missing_newline) || emit_chunks(b"\n", budget, emit)?)
    }

    fn end_line(
        &mut self,
        newline: &str,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        self.missing_newline = newline.is_empty();
        emit_chunks(newline.as_bytes(), budget, emit)
    }
}

#[derive(Debug)]
struct Substitution {
    matcher: Matcher,
    replacement: Vec<Part>,
    first: NonZeroUsize,
    global: bool,
    print: bool,
}

#[derive(Debug, PartialEq)]
enum Part {
    Text(String),
    Matched,
    Group(usize),
}

#[derive(Debug)]
enum Matcher {
    Literal { needle: String, ignore_case: bool },
    Regex(Regex),
}

impl Patterns {
    fn matcher(&mut self, pattern: &str, ignore_case: bool) -> Result<Matcher, CommandFailure> {
        if pattern.is_empty() {
            return Err(CommandFailure::usage(
                "sed: an empty pattern, which is the last one used in GNU sed, is not supported; write the pattern again",
            ));
        }
        // A line holds a newline once an `s` has written one, and GNU's `.` matches it.
        let dotall = |pattern: &str| format!("(?s){pattern}");
        match self.syntax {
            Syntax::Extended => {
                self.used_bytes += pattern.len();
                if self.used_bytes > EXTENDED_PATTERN_MAX_BYTES {
                    return Err(CommandFailure::usage(format!(
                        "sed: the -E patterns are over {EXTENDED_PATTERN_MAX_BYTES} bytes together, which is the limit; give the rest to a second sed, as in `sed -E … | sed -E …`"
                    )));
                }
                super::build_extended("sed", &dotall(pattern), pattern, ignore_case)
                    .map(Matcher::Regex)
            }
            Syntax::Basic => {
                let Basic { extended, plain } =
                    super::basic_pattern("sed", pattern, &mut self.used_bytes)?;
                match plain {
                    Some(Plain {
                        needle,
                        anchored_start: false,
                        anchored_end: false,
                    }) => Ok(Matcher::Literal {
                        needle: if ignore_case {
                            needle.to_lowercase()
                        } else {
                            needle
                        },
                        ignore_case,
                    }),
                    Some(_) | None => {
                        super::basic_regex("sed", pattern, &dotall(&extended), ignore_case)
                            .map(Matcher::Regex)
                    }
                }
            }
        }
    }
}

impl Substitution {
    fn parse<'a>(
        script: &str,
        body: &'a str,
        patterns: &mut Patterns,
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

        let unclosed = || {
            CommandFailure::usage(format!(
                "sed: {script:?} must be formatted as s{delimiter}pattern{delimiter}replacement{delimiter}flags; a `[` in the pattern runs to its `]`, so write `\\[` for the character itself"
            ))
        };
        let (pattern, rest) = field(
            characters.as_str(),
            delimiter,
            Field::Pattern(patterns.syntax),
        )?
        .ok_or_else(unclosed)?;
        let (replacement, mut rest) =
            field(rest, delimiter, Field::Replacement)?.ok_or_else(unclosed)?;

        let mut first = None;
        let mut global = false;
        let mut ignore_case = false;
        let mut print = false;
        while let Some(flag) = rest.chars().next() {
            let mut length = flag.len_utf8();
            match flag {
                'g' => global = true,
                'i' | 'I' => ignore_case = true,
                'p' => print = true,
                ' ' | '\t' => {}
                ';' | '\n' => break,
                '0'..='9' => {
                    length = rest
                        .find(|character: char| !character.is_ascii_digit())
                        .unwrap_or(rest.len());
                    let number = line_number(&rest[..length]).ok_or_else(|| {
                        refused(script, "gives `s` the number 0; matches count from 1")
                    })?;
                    if first.replace(number).is_some() {
                        return Err(refused(script, "gives one `s` more than one number"));
                    }
                }
                other => {
                    return Err(CommandFailure::usage(format!(
                        "sed: substitution flag {other:?} is not supported; only `g`, `i`, `p` and a number are"
                    )));
                }
            }
            rest = &rest[length..];
        }

        let matcher = patterns.matcher(&pattern, ignore_case)?;
        let replacement = parts(&replacement, matcher.groups())?;
        Ok((
            Self {
                matcher,
                replacement,
                first: first.unwrap_or(NonZeroUsize::MIN),
                global,
                print,
            },
            rest,
        ))
    }

    fn replace(
        &self,
        line: &str,
        budget: &mut Budget,
        mut write: impl FnMut(&str, &mut Budget) -> Result<bool, CommandFailure>,
    ) -> Result<Option<usize>, CommandFailure> {
        let mut end = None;
        let mut seen = 0_usize;
        let needs_groups = self.replacement.iter().any(|part| match part {
            Part::Group(_) => true,
            Part::Text(_) | Part::Matched => false,
        });
        self.matcher.each_match(line, budget, |found, budget| {
            seen += 1;
            if seen < self.first.get() {
                return Ok(true);
            }
            let mut open = write(&line[end.unwrap_or(0)..found.start], budget)?;
            end = Some(found.end);
            let captures = needs_groups
                .then(|| self.matcher.captures(line, found.start, budget))
                .transpose()?;
            for part in &self.replacement {
                let text = match part {
                    Part::Text(text) => text,
                    Part::Matched => &line[found.clone()],
                    Part::Group(group) => captures
                        .as_ref()
                        .and_then(|c| c.get(*group))
                        .copied()
                        .unwrap_or_default(),
                };
                open = open && write(text, budget)?;
            }
            Ok(open && self.global)
        })?;
        Ok(end)
    }
}

impl Matcher {
    fn groups(&self) -> usize {
        match self {
            Self::Literal { .. } => 0,
            Self::Regex(regex) => regex.captures_len() - 1,
        }
    }

    fn captures<'a>(
        &self,
        line: &'a str,
        start: usize,
        budget: &Budget,
    ) -> Result<[&'a str; 10], CommandFailure> {
        budget.check_deadline()?;
        Ok(match self {
            Self::Literal { .. } => [""; 10],
            Self::Regex(Regex::Scalar(regex)) => {
                let captures = regex.captures_at(line, start);
                std::array::from_fn(|group| {
                    captures
                        .as_ref()
                        .and_then(|c| c.get(group))
                        .map_or("", |found| found.as_str())
                })
            }
            Self::Regex(Regex::Unicode(regex)) => regex.captures(line, start, budget)?,
        })
    }

    fn found(&self, line: &str, budget: &mut Budget) -> Result<bool, CommandFailure> {
        let mut found = false;
        self.each_match(line, budget, |_, _| {
            found = true;
            Ok(false)
        })?;
        Ok(found)
    }

    fn each_match(
        &self,
        line: &str,
        budget: &mut Budget,
        mut visit: impl FnMut(Range<usize>, &mut Budget) -> Result<bool, CommandFailure>,
    ) -> Result<(), CommandFailure> {
        match self {
            Self::Regex(regex) => {
                let mut from = 0;
                let mut last = None;
                loop {
                    budget.check_deadline()?;
                    let Some(found) = regex.find_at(line, from, budget)? else {
                        break;
                    };
                    if found.is_empty() && last == Some(found.end) {
                        let Some(c) = line[found.end..].chars().next() else {
                            break;
                        };
                        from = found.end + c.len_utf8();
                        continue;
                    }
                    from = found.end;
                    last = Some(from);
                    budget.check_deadline()?;
                    if !visit(found, budget)? {
                        break;
                    }
                }
                Ok(())
            }
            Self::Literal {
                needle,
                ignore_case: false,
            } => visit_each(
                line.match_indices(needle.as_str())
                    .map(|(start, _)| start..start + needle.len()),
                budget,
                visit,
            ),
            Self::Literal {
                needle,
                ignore_case: true,
            } => {
                let folded = line.to_lowercase();
                let mut map = Vec::with_capacity(line.chars().count() + 1);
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
    mut matches: impl Iterator<Item = Range<usize>>,
    budget: &mut Budget,
    mut visit: impl FnMut(Range<usize>, &mut Budget) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    loop {
        budget.check_deadline()?;
        let Some(found) = matches.next() else {
            break;
        };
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

fn parts(replacement: &str, groups: usize) -> Result<Vec<Part>, CommandFailure> {
    let mut parts = Vec::new();
    let mut text = String::new();
    let mut characters = replacement.chars();
    while let Some(character) = characters.next() {
        let part = match character {
            '&' => Part::Matched,
            '\\' => match characters.next() {
                Some('0') => {
                    return Err(CommandFailure::usage(
                        "sed: `\\0` in a replacement is not supported; write `&` for the matched text",
                    ));
                }
                Some(digit @ '1'..='9') => {
                    let group = usize::from(digit as u8 - b'0');
                    if group > groups {
                        return Err(CommandFailure::usage(format!(
                            "sed: `\\{digit}` in a replacement names a group the pattern does not have (it has {groups}); a group is `\\(…\\)`, or `(…)` with `-E`"
                        )));
                    }
                    Part::Group(group)
                }
                Some(case @ ('U' | 'L' | 'u' | 'l' | 'E')) => {
                    return Err(CommandFailure::usage(format!(
                        "sed: `\\{case}` in a replacement, which changes case in GNU sed, is not supported; use `toupper` or `tolower` in awk"
                    )));
                }
                Some(letter) if letter.is_ascii_alphabetic() => {
                    return Err(CommandFailure::usage(format!(
                        "sed: `\\{letter}` in a replacement is not supported; write `{letter}` for the letter itself"
                    )));
                }
                Some(escaped) => {
                    text.push(escaped);
                    continue;
                }
                None => {
                    text.push('\\');
                    continue;
                }
            },
            other => {
                text.push(other);
                continue;
            }
        };
        if !text.is_empty() {
            parts.push(Part::Text(std::mem::take(&mut text)));
        }
        parts.push(part);
    }
    if !text.is_empty() {
        parts.push(Part::Text(text));
    }
    Ok(parts)
}

#[derive(Clone, Copy)]
enum Field {
    Pattern(Syntax),
    Replacement,
}

fn field(
    body: &str,
    delimiter: char,
    kind: Field,
) -> Result<Option<(String, &str)>, CommandFailure> {
    let (in_pattern, engine_reads_codes) = match kind {
        Field::Pattern(Syntax::Basic) => (true, false),
        // Under `-E` the engine reads these itself: `\d` is a digit, and `\xc2` would be U+00C2
        // where GNU reads a byte.
        Field::Pattern(Syntax::Extended) => (true, true),
        Field::Replacement => (false, false),
    };
    let mut field = String::new();
    let mut bracket = Bracket::Outside;
    let mut characters = body.char_indices().peekable();
    while let Some((at, character)) = characters.next() {
        if character == delimiter && bracket == Bracket::Outside {
            return Ok(Some((field, &body[at + delimiter.len_utf8()..])));
        }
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
            Some((_, code @ ('x' | 'o' | 'd' | 'c')))
                if !engine_reads_codes
                    || character_code(code, delimiter, &mut characters.clone())
                        .is_some_and(|value| (0x80..=0xff).contains(&value)) =>
            {
                match character_code(code, delimiter, &mut characters) {
                    Some(value) => {
                        let decoded = u8::try_from(value)
                            .ok()
                            .filter(u8::is_ascii)
                            .map(char::from)
                            .ok_or_else(|| {
                                CommandFailure::usage(format!(
                                    "sed: `\\{code}` with a code past ASCII ({value}) is not supported; write the character itself"
                                ))
                            })?;
                        if !in_pattern && ['&', '\\'].contains(&decoded) {
                            field.push('\\');
                        }
                        field.push(decoded);
                    }
                    None if in_bracket || !in_pattern || code == 'c' => {
                        return Err(CommandFailure::usage(format!(
                            "sed: `\\{code}` starts a character code, as in `\\x1b`, `\\o33`, `\\d027` or `\\c[`, and none follows it; in a bracket write `0-9` for a digit and `\\\\` for a backslash"
                        )));
                    }
                    None => {
                        field.push('\\');
                        field.push(code);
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

    use super::{Syntax, parse_scripts};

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
        (&["s/a/b/;s/b/c/"], b"a\n", b"c\n"),
        (&["s/a/b/g;s/bb/X/"], b"aab\n", b"Xb\n"),
        (&["-e", "s/a/b/", "-e", "s/b/c/"], b"a\n", b"c\n"),
        (&["s/a/b/\ns/b/c/"], b"a\n", b"c\n"),
        (&["-n", "1p;3p"], FIVE, b"1\n3\n"),
        (&["-n", "1p\n3p"], FIVE, b"1\n3\n"),
        (&["-n", "p;p"], b"a", b"a\na"),
        (&["p;p;"], b"a\n", b"a\na\na\n"),
        (&[""], FIVE, b"1\n2\n3\n4\n5\n"),
        (&["-n", "/a/,/b/p"], b"x\na\ny\nb\nz\na\n", b"a\ny\nb\na\n"),
        (&["-n", "/2/,/9/p"], FIVE, b"2\n3\n4\n5\n"),
        (&["-n", "2,/2/p"], FIVE, b"2\n3\n4\n5\n"),
        (&["-n", "/2/,1p"], FIVE, b"2\n"),
        (&["-n", "2d;1,2p"], FIVE, b"1\n"),
        (&["-n", "2d;2,4p"], FIVE, b"3\n4\n"),
        (&["-n", "1,3d;2,3p"], FIVE, b""),
        (&["-n", "3d;3,/4/p"], FIVE, b"4\n5\n"),
        (&["-n", "1,3d;2,4!p"], FIVE, b"5\n"),
        (&["-n", "/2/,3p;/[24]/,/5/p"], FIVE, b"2\n2\n3\n3\n4\n5\n"),
        (&["/a/!d"], b"a\nb\nba\n", b"a\nba\n"),
        (&["$!d"], FIVE, b"5\n"),
        (&["$!d"], b"1\n2", b"2"),
        (&["-n", "2,4!p"], FIVE, b"1\n5\n"),
        (&["-n", "2 ! p"], FIVE, b"1\n3\n4\n5\n"),
        (&["1!s/./[&]/"], FIVE, b"1\n[2]\n[3]\n[4]\n[5]\n"),
        (&["/^#/d;/^$/d"], b"#c\n\nx\n", b"x\n"),
        (
            &["/BEGIN/,/END/!d;/^#/d"],
            b"a\nBEGIN\n# n\nx\nEND\nb\n",
            b"BEGIN\nx\nEND\n",
        ),
        (&[r"/a\/b/d"], b"a/b\nab\n", b"ab\n"),
        (&["/[/]/d"], b"a/b\nab\n", b"ab\n"),
        (&["2q;s/1/b/"], FIVE, b"b\n2\n"),
        (&["2!d;q"], FIVE, b"2\n"),
        (&["-n", "p;q"], b"a", b"a\n"),
        (&["s/a/b/;q"], b"a\na\n", b"b\n"),
        (&["s/b/[&]/g"], b"abcb\n", b"a[b]c[b]\n"),
        (&[r"s/b/\&/"], b"abc\n", b"a&c\n"),
        (&["s/b*/<&>/g"], b"abc\n", b"<>a<b>c<>\n"),
        (&[r"s/\(a\)\(b\)/\2\1/"], b"xaby\n", b"xbay\n"),
        (&["-E", r"s/(a)(b)/\2\1/"], b"xaby\n", b"xbay\n"),
        (&["-r", r"s/(a)(b)/\2\1/"], b"xaby\n", b"xbay\n"),
        (&["-nr", r"s/(a)(b)/\2\1/p"], b"xaby\n", b"xbay\n"),
        (&["-E", r"s/(a)|(b)/<\1\2>/g"], b"abc\n", b"<a><b>c\n"),
        (
            &["-E", r"s/(\w+) (\w+)/\2 \1/;s/ /-/"],
            b"one two\n",
            b"two-one\n",
        ),
        (&["s/a/b/2"], b"aaaa\n", b"abaa\n"),
        (&["s/a/b/2g"], b"aaaa\n", b"abbb\n"),
        (&["s/a/b/g3"], b"aaaa\n", b"aabb\n"),
        (&["s/a/b/9"], b"aaaa\n", b"aaaa\n"),
        (&["s/b*/-/2"], b"abc\n", b"a-c\n"),
        (&["s/a*/x/2"], b"baaac\n", b"bxc\n"),
        (&["-n", "s/a/b/2p"], b"aa\na\n", b"ab\n"),
        (&[r"s/,/\n/;s/a.b/X/"], b"a,b\n", b"X\n"),
        (&[r"s/,/\n/;s/^b/X/"], b"a,b\n", b"a\nb\n"),
        (&[r"s/,/\n/;p"], b"a,b", b"a\nb\na\nb"),
        (&["s/a/b/;s/b/c/"], b"a", b"c"),
        (&["s/a/b/p;p"], b"a", b"b\nb\nb"),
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
            (&["-n", "/re/Ip"], "`I` flag"),
            (&["-n", "/re"], "nothing closes"),
            (&["-n", "//p"], "empty pattern"),
            (&["-n", "/a/,/b"], "nothing closes"),
            (&["-n", "/a/,+2p"], "`addr,+N`"),
            (&["-n", r"\%re%p"], r"`\%re%`"),
            (&["-n", "0,/re/p"], "`0,/re/`"),
            (&["-n", "1~2p"], "`first~step`"),
            (&["-n", "1,+2p"], "`addr,+N`"),
            (&["-n", "1,~2p"], "`addr,~N`"),
            (&["-n", "2!!p"], "more than one `!`"),
            (&["-n", "2! !p"], "more than one `!`"),
            (&["-n", "#n"], "`#` command"),
            (&["-n", ":top"], "`:` command"),
            (&["-n", "2,3{p}"], "`{` block"),
            (&["-n", "-e", "1p", "-e", "3y"], "`y` command"),
            (&["p;2,3"], "no command"),
            (&["2;p"], "no command"),
            (&["1,2!q"], "one address"),
            (&["2q5"], "exit code"),
            (&["2q 5"], "exit code"),
            (&["2Q5"], "`Q`"),
            (&["1,2q"], "one address"),
            (&["s/a/b/0"], "the number 0"),
            (&["s/a/b/1 2"], "more than one number"),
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
        assert_eq!(
            sed(&["-E", r"s/\b(école|ж)\b/<\1>/gi"], json!("ÉCOLE Ж")).value,
            json!("<ÉCOLE> <Ж>")
        );
    }

    #[test]
    fn stop_between_unicode_matches_ends_the_substitution() {
        use dekopon_process::{CallBudget, CancelSignal, LimitExceeded, TreeContext};
        let limits = Limits::default();
        let (handle, signal) = CancelSignal::pair();
        let tree = TreeContext::new(limits, CallBudget::new(1), crate::test_threads())
            .with_cancel(vec![signal]);
        let mut budget = Budget::start_tree(limits, tree);
        let mut patterns = super::Patterns {
            syntax: Syntax::Extended,
            used_bytes: 0,
        };
        let matcher = patterns.matcher(r"\w+", false).unwrap();
        let line = "é !";
        let mut seen = Vec::new();
        let result = matcher.each_match(line, &mut budget, |found, _| {
            seen.push(&line[found]);
            handle.cancel();
            Ok(true)
        });
        assert_eq!(seen, ["é"]);
        assert_eq!(result, Err(CommandFailure::from(LimitExceeded::Cancelled)));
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
            for syntax in [Syntax::Basic, Syntax::Extended] {
                assert!(
                    parse_scripts(&[script], syntax).is_err(),
                    "{script:?} must be rejected"
                );
            }
        }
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
            (r"s/a/\x41\o102\d067\cI/", "a\n", "ABC\t\n"),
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
        for (script, input, expected) in [
            (r"s/\x41/b/", "A\n", "b\n"),
            (r"s/[\x41\x7f]/b/g", "A\x7f\n", "bb\n"),
            (r"s/\x{a0}/ /", "a\u{a0}b\n", "a b\n"),
            (r"s/\d300/X/", "7300\n", "X\n"),
            (r"s/\\xc2/X/", "\\xc2\n", "X\n"),
        ] {
            assert_eq!(
                std::str::from_utf8(&sed_bytes(&["-E", script], input.as_bytes())),
                Ok(expected),
                "{script}"
            );
        }
        for (script, named) in [
            (r"s/\xc2\xa0/ /g", r"`\x` with a code past ASCII (194)"),
            (r"s/[\xc2]/ /", r"`\x` with a code past ASCII (194)"),
            (r"/\x80/d", r"`\x` with a code past ASCII (128)"),
            (r"s/\xff/ /", r"`\x` with a code past ASCII (255)"),
            (r"s/\o302/ /", r"`\o` with a code past ASCII (194)"),
            (r"s/\d194/ /", r"`\d` with a code past ASCII (194)"),
        ] {
            assert_refused(&["-E", script], named);
        }
        for (script, named) in [
            (r"s/[\d]/X/", r"`\d` starts a character code"),
            (r"s/[\xg]/X/", r"`\x` starts a character code"),
            (r"s/\c/X/", r"`\c` starts a character code"),
            (r"s/\xc3\xa9/X/", r"`\x` with a code past ASCII (195)"),
            (r"s/a/\d/", r"`\d` starts a character code"),
            (r"s/a/\xg/", r"`\x` starts a character code"),
            (r"s/a/\o9/", r"`\o` starts a character code"),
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
        for flag in ["-s", "-z", "-u", "-l", "-f", "--posix", "--debug"] {
            assert_refused(&[flag, "p"], &format!("option not yet supported: {flag} "));
        }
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
    fn the_operator_patterns_of_one_script_share_one_limit() {
        let command = |pattern: &str| format!("/{pattern}{}/d;", "x".repeat(500));
        for (arguments, named) in [
            (vec![], "past 1024 bytes together"),
            (vec!["-E"], "over 1024 bytes together"),
        ] {
            let fits = command(".").repeat(2);
            assert!(run_bytes(Builtin::Sed, &[&arguments[..], &[&fits]].concat(), b"a\n").is_ok());
            let over = command(".").repeat(3);
            assert_refused(&[&arguments[..], &[&over]].concat(), named);
        }
        assert_eq!(sed_bytes(&[&command("a").repeat(3)], b"a\n"), b"a\n");
    }

    #[test]
    fn a_dollar_sign_in_a_replacement_is_text() {
        assert_eq!(sed(&["-E", "s/(a)(b)/$2/"], json!("ab")).value, json!("$2"));
    }

    #[test]
    fn a_replacement_escape_that_means_nothing_here_is_refused_by_name() {
        for (arguments, named) in [
            (vec![r"s/a/\1/"], r"`\1` in a replacement names a group"),
            (vec![r"s/(a)/\1/"], r"(it has 0); a group is `\(…\)`"),
            (vec!["-E", r"s/(a)/\2/"], "(it has 1)"),
            (vec![r"s/a/\0/"], "write `&`"),
            (vec![r"s/a/\U&/"], r"`\U`"),
            (vec![r"s/a/\L&/"], r"`\L`"),
            (vec![r"s/a/\u&/"], "`toupper` or `tolower` in awk"),
            (vec![r"s/a/\q/"], r"`\q` in a replacement is not supported"),
        ] {
            assert_refused(&arguments, named);
        }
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
