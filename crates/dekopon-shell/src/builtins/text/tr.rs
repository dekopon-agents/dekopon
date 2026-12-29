use std::{cmp::Reverse, collections::HashSet, str::Chars};

use clap::{Arg, ArgAction, Command};
use dekopon_process::pipe::{CHUNK_BYTES, PipeReader, ReadOutcome};

use crate::{
    builtins::{CommandFailure, parse_flags},
    interp::telemetry::StageObservation,
    limits::Budget,
};

const OPTIONS: &str = "[-c|-C] [-d] [-s] [-t] SET1 [SET2]";
pub(crate) const HELP: &str = r"[-c|-C] [-d] [-s] [-t] SET1 [SET2]
Translate characters instead of bytes. `echo a,b | tr ',' '\n'` costs no capability calls.
Use ranges, escapes (\n, \t, \r, \\, octal) or ASCII classes like [:lower:].
-c or -C complements SET1, -d deletes it, -s squeezes repeats in the last set.
A short SET2 repeats its last character unless -t truncates SET1.";

pub(crate) struct Translation {
    indices: Vec<(char, usize)>,
    complement: bool,
    action: Action,
    squeeze: HashSet<char>,
}

enum Action {
    Delete,
    Squeeze,
    Translate { to: Vec<char>, truncate: bool },
}

pub(crate) fn parse(arguments: &[String]) -> Result<Translation, CommandFailure> {
    let grammar = Command::new("tr")
        .arg(
            Arg::new("complement")
                .short('c')
                .short_alias('C')
                .action(ArgAction::SetTrue),
        )
        .arg(Arg::new("delete").short('d').action(ArgAction::SetTrue))
        .arg(Arg::new("squeeze").short('s').action(ArgAction::SetTrue))
        .arg(Arg::new("truncate").short('t').action(ArgAction::SetTrue))
        .arg(Arg::new("sets").num_args(0..).trailing_var_arg(true));
    let args = parse_flags(grammar, arguments, "tr", OPTIONS)?;
    let mut operands = args.get_many::<String>("sets").into_iter().flatten();
    let delete = args.get_flag("delete");
    let squeeze = args.get_flag("squeeze");
    let first = operands
        .next()
        .ok_or_else(|| CommandFailure::usage("tr: missing SET1, try `tr a b`"))?;
    let second = (squeeze || !delete).then(|| operands.next()).flatten();
    if let Some(extra) = operands.next() {
        let example = if delete && !squeeze {
            "tr -d a"
        } else {
            "tr a b"
        };
        return Err(CommandFailure::usage(format!(
            "tr: extra operand {extra}: tr reads its input from a pipe, as in `cat notes.txt | {example}`"
        )));
    }
    let mut from = Set::parse("SET1", first)?;
    let complement = args.get_flag("complement");
    let mut squeezed = HashSet::new();
    let action = match second {
        None if delete && !squeeze => Action::Delete,
        None if squeeze && !delete => Action::Squeeze,
        None => {
            return Err(CommandFailure::usage(
                "tr: missing SET2, try `tr a b`, `tr -d a` or `tr -s a`",
            ));
        }
        Some(text) => {
            let to = Set::parse("SET2", text)?;
            if to.chars.is_empty() {
                return Err(CommandFailure::usage(
                    "tr: empty SET2, use `tr -d SET1` to delete",
                ));
            }
            if squeeze {
                squeezed.extend(to.chars.iter().copied());
            }
            if delete {
                Action::Delete
            } else {
                if !to.case_classes.is_subset(&from.case_classes) || to.other_class {
                    return Err(CommandFailure::usage(
                        "tr: in SET2 use literal characters or align [:lower:] and [:upper:] with SET1",
                    ));
                }
                let truncate = args.get_flag("truncate");
                if truncate && !complement {
                    from.chars.truncate(to.chars.len());
                }
                Action::Translate {
                    to: to.chars,
                    truncate,
                }
            }
        }
    };
    let mut indices: Vec<_> = from
        .chars
        .into_iter()
        .enumerate()
        .map(|(i, c)| (c, i))
        .collect();
    indices.sort_unstable_by_key(|&(c, i)| (c, Reverse(i)));
    indices.dedup_by_key(|entry| entry.0);
    Ok(Translation {
        indices,
        complement,
        action,
        squeeze: squeezed,
    })
}

impl Translation {
    fn index(&self, c: char) -> Option<usize> {
        match (
            self.complement,
            self.indices.binary_search_by_key(&c, |entry| entry.0),
        ) {
            (false, Ok(at)) => Some(self.indices[at].1),
            (true, Err(before)) => {
                let surrogate_gap = if c >= '\u{e000}' { 0x800 } else { 0 };
                Some(c as usize - surrogate_gap - before)
            }
            (true, Ok(_)) | (false, Err(_)) => None,
        }
    }

    fn character(&self, c: char, previous: Option<char>) -> Option<char> {
        let index = self.index(c);
        let output = match &self.action {
            Action::Delete if index.is_some() => return None,
            Action::Squeeze if index.is_some() && previous == Some(c) => return None,
            Action::Delete | Action::Squeeze => c,
            Action::Translate { to, truncate } => index
                .and_then(|i| {
                    to.get(i)
                        .or_else(|| if *truncate { None } else { to.last() })
                })
                .copied()
                .unwrap_or(c),
        };
        (previous != Some(output) || !self.squeeze.contains(&output)).then_some(output)
    }

    pub(crate) fn run(
        self,
        reader: &mut PipeReader<StageObservation>,
        budget: &mut Budget,
        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<(), CommandFailure> {
        let mut bytes = Vec::with_capacity(CHUNK_BYTES + 3);
        let mut output = String::with_capacity(CHUNK_BYTES);
        let mut previous = None;
        while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
            budget.charge_step()?;
            bytes.extend_from_slice(&chunk);
            let text = super::utf8_prefix(&bytes)
                .map_err(|error| CommandFailure::failed(format!("tr: pipe UTF-8 text, {error}")))?;
            output.clear();
            for c in text.chars() {
                if let Some(out) = self.character(c, previous) {
                    output.push(out);
                    previous = Some(out);
                }
            }
            bytes.drain(..text.len());
            if !super::sed::emit_chunks(output.as_bytes(), budget, emit)? {
                return Ok(());
            }
        }
        if !bytes.is_empty() {
            return Err(CommandFailure::failed(
                "tr: incomplete UTF-8 character at end of input, pipe complete text",
            ));
        }
        Ok(())
    }
}

#[derive(Default)]
struct Set {
    chars: Vec<char>,
    case_classes: HashSet<usize>,
    other_class: bool,
}

impl Set {
    fn parse(name: &str, text: &str) -> Result<Self, CommandFailure> {
        let mut set = Self::default();
        let mut chars = text.chars();
        while let Some(first) = chars.next() {
            if first == '['
                && let Some(end) = chars.as_str().find(['[', ']'])
                && let Some(rest) = chars.as_str()[end..].strip_prefix(']')
            {
                let token = &chars.as_str()[..end];
                if let Some(class) = token.strip_prefix(':').and_then(|s| s.strip_suffix(':')) {
                    set.class(name, class)?;
                    chars = rest.chars();
                    set.check_size(name)?;
                    continue;
                }
                let mut repeat = token.chars();
                if let Some(first) = repeat.next() {
                    literal(first, &mut repeat);
                }
                if token.starts_with('=') && token.ends_with('=')
                    || repeat.as_str().starts_with('*')
                {
                    return Err(CommandFailure::usage(format!(
                        "tr: unsupported [{token}] in {name}, list the characters explicitly"
                    )));
                }
            }
            let start = literal(first, &mut chars);
            let end = if let Some(after) = chars.as_str().strip_prefix('-')
                && !after.is_empty()
                && !after.starts_with("[:")
            {
                chars.next();
                chars
                    .next()
                    .map(|c| literal(c, &mut chars))
                    .unwrap_or(start)
            } else {
                start
            };
            if start > end {
                return Err(CommandFailure::usage(format!(
                    "tr: backwards range {start}-{end} in {name}, use {end}-{start}"
                )));
            }
            set.chars.extend(start..=end);
            set.check_size(name)?;
        }
        Ok(set)
    }

    fn check_size(&self, name: &str) -> Result<(), CommandFailure> {
        if self.chars.len() > char::MAX as usize + 1 {
            return Err(CommandFailure::usage(format!(
                "tr: shorten {name}, it expands beyond the Unicode range"
            )));
        }
        Ok(())
    }

    fn class(&mut self, name: &str, class: &str) -> Result<(), CommandFailure> {
        let include: fn(&char) -> bool = match class {
            "lower" => char::is_ascii_lowercase,
            "upper" => char::is_ascii_uppercase,
            "alpha" => char::is_ascii_alphabetic,
            "alnum" => char::is_ascii_alphanumeric,
            "digit" => char::is_ascii_digit,
            "xdigit" => char::is_ascii_hexdigit,
            "punct" => char::is_ascii_punctuation,
            "cntrl" => char::is_ascii_control,
            "graph" => char::is_ascii_graphic,
            "print" => |c| !c.is_ascii_control(),
            "blank" => |c| matches!(c, ' ' | '\t'),
            "space" => |c| c.is_ascii_whitespace() || *c == '\x0b',
            _ => {
                return Err(CommandFailure::usage(format!(
                    "tr: unknown class [:{class}:] in {name}, try [:alpha:]"
                )));
            }
        };
        if matches!(class, "upper" | "lower") {
            self.case_classes.insert(self.chars.len());
        } else {
            self.other_class = true;
        }
        self.chars.extend(('\0'..='\x7f').filter(include));
        Ok(())
    }
}

fn literal(c: char, chars: &mut Chars<'_>) -> char {
    if c != '\\' {
        return c;
    }
    match chars.next().unwrap_or('\\') {
        'n' => '\n',
        't' => '\t',
        'r' => '\r',
        'a' => '\x07',
        'b' => '\x08',
        'f' => '\x0c',
        'v' => '\x0b',
        digit @ '0'..='7' => {
            let mut value = digit as u8 - b'0';
            for _ in 1..3 {
                let Some(next @ b'0'..=b'7') = chars.as_str().bytes().next() else {
                    break;
                };
                if value > 0o37 {
                    break;
                }
                chars.next();
                value = value * 8 + (next - b'0');
            }
            char::from(value)
        }
        other => other,
    }
}
