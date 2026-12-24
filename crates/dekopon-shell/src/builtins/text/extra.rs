use crate::interp::telemetry::StageObservation;
use dekopon_process::pipe::{PipeReader, ReadOutcome};
use dekopon_process::{ExitCode, RetainedBytes};
use std::cmp::Ordering;

use clap::{Arg, ArgAction, Command};

use crate::{
    builtins::{CommandFailure, files, named_files, parse_flags},
    limits::Budget,
};

use super::cut::Selection;

pub(crate) fn run_parsed(
    operation: Operation,
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,

    mut emit: impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<ExitCode, CommandFailure> {
    let count_chunks = match &operation {
        Operation::Wc(_) => true,
        Operation::Cut { .. } | Operation::Uniq { .. } | Operation::Sort { .. } => false,
    };
    let mut state = State::new(operation);
    if count_chunks {
        state.count(reader, budget)?;
    } else {
        let mut pending = Vec::new();
        let mut pending_charge = None;
        while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
            budget.charge_step()?;
            let mut rest = chunk.as_slice();
            while !rest.is_empty() {
                let end = rest.iter().position(|byte| *byte == b'\n').map(|at| at + 1);
                let part = &rest[..end.unwrap_or(rest.len())];
                let charge = budget.charge_entry::<()>(pending_charge.take(), part.len() as u64)?;
                pending.extend_from_slice(part);
                rest = &rest[part.len()..];
                if end.is_none() {
                    pending_charge = Some(charge);
                } else if !state.line(std::mem::take(&mut pending), charge, budget, &mut emit)? {
                    return Ok(ExitCode::SUCCESS);
                }
            }
        }
        if let Some(charge) = pending_charge {
            state.line(pending, charge, budget, &mut emit)?;
        }
    }
    state.finish(budget, &mut emit)?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) enum Operation {
    Cut {
        delimiter: char,
        mode: CutMode,
    },
    Uniq {
        count: bool,
        duplicates: bool,
        unique: bool,
    },
    Wc(WcColumns),
    Sort {
        reverse: bool,
        numeric: bool,
        unique: bool,
    },
}

#[derive(Clone, Copy)]
pub(crate) struct WcColumns {
    lines: bool,
    words: bool,
    bytes: bool,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct WcCounts {
    lines: usize,
    words: usize,
    bytes: usize,
}

impl WcColumns {
    fn chosen(self, counts: WcCounts) -> Vec<usize> {
        [
            (self.lines, counts.lines),
            (self.words, counts.words),
            (self.bytes, counts.bytes),
        ]
        .into_iter()
        .filter_map(|(enabled, count)| enabled.then_some(count))
        .collect()
    }

    pub(crate) fn row(self, counts: WcCounts, name: &str) -> String {
        let chosen = match self.chosen(counts) {
            none if none.is_empty() => vec![counts.lines, counts.words, counts.bytes],
            chosen => chosen,
        };
        let mut row = String::new();
        for count in chosen {
            row.push_str(&format!("{count} "));
        }
        row.push_str(name);
        row.push('\n');
        row
    }
}

pub(crate) fn wc_row(
    columns: WcColumns,
    (name, total): (&str, &mut WcCounts),
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,
    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    let mut state = State::new(Operation::Wc(columns));
    state.count(reader, budget)?;
    let counts = state.counts()?;
    super::sed::emit_chunks(columns.row(counts, name).as_bytes(), budget, emit)?;
    total.lines = total.lines.saturating_add(counts.lines);
    total.words = total.words.saturating_add(counts.words);
    total.bytes = total.bytes.saturating_add(counts.bytes);
    Ok(())
}

pub(crate) enum CutMode {
    Fields(Selection),
    Characters(Selection),
}

pub(crate) fn cut(args: &[String]) -> Result<(Operation, Option<String>), CommandFailure> {
    let matches = flags(
        crate::builtins::Builtin::Cut,
        args,
        &[
            ("delimiter", 'd', "delimiter", true),
            ("fields", 'f', "fields", true),
            ("characters", 'c', "characters", true),
        ],
    )?;
    let value = |id| matches.get_one::<String>(id).map(String::as_str);
    let operation = {
        let delimiter = match value("delimiter") {
            None => '\t',
            Some(text) => {
                let mut chars = text.chars();
                let ch = chars
                    .next()
                    .ok_or_else(|| CommandFailure::usage("cut: -d requires a delimiter"))?;
                if chars.next().is_some() {
                    return Err(CommandFailure::usage(
                        "cut: -d accepts exactly one delimiter character",
                    ));
                }
                ch
            }
        };
        let fields = value("fields")
            .map(|v| Selection::parse("cut", v))
            .transpose()?;
        let characters = value("characters")
            .map(|v| Selection::parse("cut", v))
            .transpose()?;
        let mode = match (fields, characters) {
            (Some(_), Some(_)) => {
                return Err(CommandFailure::usage(
                    "cut: -f and -c are mutually exclusive",
                ));
            }
            (Some(fields), None) => CutMode::Fields(fields),
            (None, Some(characters)) => CutMode::Characters(characters),
            (None, None) => {
                return Err(CommandFailure::usage("cut: -f or -c is required"));
            }
        };
        Operation::Cut { delimiter, mode }
    };
    Ok((operation, matches.get_one::<String>("input").cloned()))
}
pub(crate) fn uniq(args: &[String]) -> Result<(Operation, Option<String>), CommandFailure> {
    let matches = flags(
        crate::builtins::Builtin::Uniq,
        args,
        &[
            ("count", 'c', "count", false),
            ("duplicates", 'd', "repeated", false),
            ("unique", 'u', "unique", false),
        ],
    )?;
    let flag = |id| matches.get_flag(id);
    let operation = {
        let (count, duplicates, unique) = (flag("count"), flag("duplicates"), flag("unique"));
        if duplicates && unique {
            return Err(CommandFailure::usage(
                "uniq: -d and -u are mutually exclusive",
            ));
        }
        Operation::Uniq {
            count,
            duplicates,
            unique,
        }
    };
    Ok((operation, matches.get_one::<String>("input").cloned()))
}
pub(crate) fn wc(args: &[String]) -> Result<(WcColumns, Vec<String>), CommandFailure> {
    let matches = flags_over(
        files(),
        crate::builtins::Builtin::Wc,
        args,
        &[
            ("lines", 'l', "lines", false),
            ("words", 'w', "words", false),
            ("bytes", 'c', "bytes", false),
        ],
    )?;
    let flag = |id| matches.get_flag(id);
    let columns = WcColumns {
        lines: flag("lines"),
        words: flag("words"),
        bytes: flag("bytes"),
    };
    Ok((columns, named_files(&matches)))
}
pub(crate) fn sort(args: &[String]) -> Result<(Operation, Option<String>), CommandFailure> {
    let matches = flags(
        crate::builtins::Builtin::Sort,
        args,
        &[
            ("reverse", 'r', "reverse", false),
            ("numeric", 'n', "numeric-sort", false),
            ("unique", 'u', "unique", false),
        ],
    )?;
    let flag = |id| matches.get_flag(id);
    let operation = Operation::Sort {
        reverse: flag("reverse"),
        numeric: flag("numeric"),
        unique: flag("unique"),
    };
    Ok((operation, matches.get_one::<String>("input").cloned()))
}
fn flags(
    command: crate::builtins::Builtin,
    args: &[String],
    options: &[(&'static str, char, &'static str, bool)],
) -> Result<clap::ArgMatches, CommandFailure> {
    flags_over(Arg::new("input"), command, args, options)
}
fn flags_over(
    operands: Arg,
    command: crate::builtins::Builtin,
    args: &[String],
    options: &[(&'static str, char, &'static str, bool)],
) -> Result<clap::ArgMatches, CommandFailure> {
    let mut grammar = Command::new(command.name());
    for &(id, short, long, value) in options {
        let mut arg = Arg::new(id).short(short).long(long);
        arg = if value {
            arg.num_args(1).allow_hyphen_values(true)
        } else {
            arg.action(ArgAction::SetTrue)
        };
        grammar = grammar.arg(arg);
    }
    parse_flags(grammar.arg(operands), args, command.name(), command.help())
}

type SortedLine = (Vec<u8>, RetainedBytes);

struct State {
    operation: Operation,
    previous: Vec<u8>,
    previous_charge: Option<RetainedBytes>,
    run: usize,
    sorted: Vec<SortedLine>,
    lines: usize,
    words: usize,
    bytes: usize,
    in_word: bool,
    utf8: Vec<u8>,
    ended: bool,
}

impl State {
    fn new(operation: Operation) -> Self {
        Self {
            operation,
            previous: Vec::new(),
            previous_charge: None,
            run: 0,
            sorted: Vec::new(),
            lines: 0,
            words: 0,
            bytes: 0,
            in_word: false,
            utf8: Vec::new(),
            ended: true,
        }
    }

    fn count(
        &mut self,
        reader: &mut PipeReader<StageObservation>,
        budget: &mut Budget,
    ) -> Result<(), CommandFailure> {
        while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
            budget.charge_step()?;
            self.count_chunk(&chunk)?;
        }
        Ok(())
    }

    fn counts(&self) -> Result<WcCounts, CommandFailure> {
        if !self.utf8.is_empty() {
            return Err(CommandFailure::failed(
                "standard input is not valid UTF-8 text",
            ));
        }
        Ok(WcCounts {
            lines: self.lines + usize::from(self.bytes > 0 && !self.ended),
            words: self.words,
            bytes: self.bytes,
        })
    }

    fn count_chunk(&mut self, chunk: &[u8]) -> Result<(), CommandFailure> {
        self.bytes = self.bytes.saturating_add(chunk.len());
        self.lines = self
            .lines
            .saturating_add(chunk.iter().filter(|byte| **byte == b'\n').count());
        self.ended = chunk.ends_with(b"\n");
        if matches!(
            self.operation,
            Operation::Wc(
                WcColumns {
                    words: false,
                    lines: true,
                    ..
                } | WcColumns {
                    words: false,
                    bytes: true,
                    ..
                }
            )
        ) {
            return Ok(());
        }
        self.utf8.extend_from_slice(chunk);
        let complete = match std::str::from_utf8(&self.utf8) {
            Ok(_) => self.utf8.len(),
            Err(error) if error.error_len().is_none() => error.valid_up_to(),
            Err(_) => {
                return Err(CommandFailure::failed(
                    "standard input is not valid UTF-8 text",
                ));
            }
        };
        for ch in std::str::from_utf8(&self.utf8[..complete])
            .map_err(|_invalid_utf8| {
                CommandFailure::failed("standard input is not valid UTF-8 text")
            })?
            .chars()
        {
            if ch.is_whitespace() {
                self.in_word = false;
            } else if !self.in_word {
                self.words = self.words.saturating_add(1);
                self.in_word = true;
            }
        }
        self.utf8.drain(..complete);
        Ok(())
    }

    fn line(
        &mut self,
        bytes: Vec<u8>,
        charge: RetainedBytes,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        let line = std::str::from_utf8(bytes.strip_suffix(b"\n").unwrap_or(&bytes)).map_err(
            |_invalid_utf8| CommandFailure::failed("standard input is not valid UTF-8 text"),
        )?;
        match &self.operation {
            Operation::Cut { delimiter, mode } => {
                if !emit_cut(line, *delimiter, mode, budget, emit)? {
                    return Ok(false);
                }
                if bytes.ends_with(b"\n") {
                    super::sed::emit_chunks(b"\n", budget, emit)
                } else {
                    Ok(true)
                }
            }
            Operation::Uniq { .. } => {
                if self.run > 0
                    && self.previous.strip_suffix(b"\n").unwrap_or(&self.previous)
                        != bytes.strip_suffix(b"\n").unwrap_or(&bytes)
                    && !self.flush_run(budget, emit)?
                {
                    return Ok(false);
                }
                if self.run == 0 {
                    self.previous = bytes;
                    self.previous_charge = Some(charge);
                }
                self.run = self.run.saturating_add(1);
                Ok(true)
            }
            Operation::Sort { .. } => {
                self.ended = bytes.ends_with(b"\n");
                let charge = budget.charge_entry::<SortedLine>(Some(charge), 0)?;
                self.sorted.push((bytes, charge));
                Ok(true)
            }
            Operation::Wc(_) => unreachable!(),
        }
    }

    fn flush_run(
        &mut self,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        let Operation::Uniq {
            count,
            duplicates,
            unique,
        } = self.operation
        else {
            return Ok(true);
        };
        if self.run == 0 {
            return Ok(true);
        }
        if (!duplicates || self.run > 1) && (!unique || self.run == 1) {
            if count && !super::sed::emit_chunks(format!("{} ", self.run).as_bytes(), budget, emit)?
            {
                return Ok(false);
            }
            if !super::sed::emit_chunks(&self.previous, budget, emit)? {
                return Ok(false);
            }
        }
        drop(std::mem::take(&mut self.previous));
        self.previous_charge = None;
        self.run = 0;
        Ok(true)
    }

    fn finish(
        &mut self,
        budget: &mut Budget,

        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<(), CommandFailure> {
        match self.operation {
            Operation::Uniq { .. } => {
                self.flush_run(budget, emit)?;
            }
            Operation::Sort {
                reverse,
                numeric,
                unique,
            } => {
                self.sorted.sort_by(|(left, _), (right, _)| {
                    let left = left.strip_suffix(b"\n").unwrap_or(left);
                    let right = right.strip_suffix(b"\n").unwrap_or(right);
                    let compare = if numeric {
                        let key = number(left).cmp(&number(right));
                        if unique {
                            key
                        } else {
                            key.then_with(|| left.cmp(right))
                        }
                    } else {
                        left.cmp(right)
                    };
                    if reverse { compare.reverse() } else { compare }
                });
                let mut last: Option<&[u8]> = None;
                for (line, _charge) in &self.sorted {
                    budget.charge_step()?;
                    let line = line.strip_suffix(b"\n").unwrap_or(line);
                    if unique
                        && last.is_some_and(|last| {
                            if numeric {
                                number(last) == number(line)
                            } else {
                                last == line
                            }
                        })
                    {
                        continue;
                    }
                    if last.is_some() && !super::sed::emit_chunks(b"\n", budget, emit)? {
                        return Ok(());
                    }
                    if !super::sed::emit_chunks(line, budget, emit)? {
                        return Ok(());
                    }
                    last = Some(line);
                }
                if last.is_some() && self.ended {
                    super::sed::emit_chunks(b"\n", budget, emit)?;
                }
            }
            Operation::Wc(columns) => {
                let counts = self.counts()?;
                let result = match columns.chosen(counts).as_slice() {
                    [] => {
                        serde_json::json!({"lines": counts.lines, "words": counts.words, "bytes": counts.bytes})
                    }
                    [one] => serde_json::json!(one),
                    chosen => serde_json::json!(chosen),
                };
                super::sed::emit_chunks(format!("{result}\n").as_bytes(), budget, emit)?;
            }
            Operation::Cut { .. } => {}
        }
        Ok(())
    }
}

fn emit_cut(
    line: &str,
    delimiter: char,
    mode: &CutMode,
    budget: &mut Budget,

    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<bool, CommandFailure> {
    match mode {
        CutMode::Fields(selection) => {
            if !line.contains(delimiter) {
                return super::sed::emit_chunks(line.as_bytes(), budget, emit);
            }
            let boundaries = std::iter::once(0..0)
                .chain(line.match_indices(delimiter).map(|(i, d)| i..i + d.len()));
            for span in selection.spans(boundaries, line.len()) {
                if !super::sed::emit_chunks(&line.as_bytes()[span], budget, emit)? {
                    return Ok(false);
                }
            }
        }
        CutMode::Characters(selection) => {
            let starts = line.char_indices().map(|(i, _)| i..i);
            for span in selection.spans(starts, line.len()) {
                if !super::sed::emit_chunks(&line.as_bytes()[span], budget, emit)? {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

#[derive(PartialEq, Eq)]
struct Key<'a> {
    negative: bool,
    whole: &'a [u8],
    fraction: &'a [u8],
}

impl Ord for Key<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        let magnitude = |a: &Self, b: &Self| {
            a.whole
                .len()
                .cmp(&b.whole.len())
                .then_with(|| a.whole.cmp(b.whole))
                .then_with(|| a.fraction.cmp(b.fraction))
        };
        match (self.negative, other.negative) {
            (false, true) => Ordering::Greater,
            (true, false) => Ordering::Less,
            (false, false) => magnitude(self, other),
            (true, true) => magnitude(other, self),
        }
    }
}

impl PartialOrd for Key<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn number(line: &[u8]) -> Key<'_> {
    let zero = Key {
        negative: false,
        whole: &[],
        fraction: &[],
    };
    let start = line
        .iter()
        .position(|byte| !matches!(byte, b' ' | b'\t'))
        .unwrap_or(line.len());
    let rest = &line[start..];
    let negative = rest.first() == Some(&b'-');
    let rest = &rest[usize::from(negative)..];
    let digits = |text: &[u8]| text.iter().take_while(|byte| byte.is_ascii_digit()).count();
    let whole_len = digits(rest);
    let whole = &rest[..whole_len];
    let mut fraction: &[u8] = &[];
    if rest.get(whole_len) == Some(&b'.') {
        let tail = &rest[whole_len + 1..];
        fraction = &tail[..digits(tail)];
    }
    if whole.is_empty() && fraction.is_empty() {
        return zero;
    }
    let skip = whole.iter().take_while(|byte| **byte == b'0').count();
    let whole = &whole[skip..];
    let kept = fraction
        .iter()
        .rposition(|byte| *byte != b'0')
        .map_or(0, |at| at + 1);
    let fraction = &fraction[..kept];
    if whole.is_empty() && fraction.is_empty() {
        return zero;
    }
    Key {
        negative,
        whole,
        fraction,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dekopon_process::Limits;

    #[test]
    fn completed_uniq_run_drops_its_allocation_before_refunding() {
        let mut budget = Budget::start(Limits {
            max_value_bytes: 3,
            ..Limits::default()
        });
        let mut state = State::new(Operation::Uniq {
            count: false,
            duplicates: false,
            unique: false,
        });
        let charge = budget.charge_value_bytes(3).expect("one line fits");
        state.previous = b"aa\n".to_vec();
        state.previous_charge = Some(charge);
        state.run = 1;
        assert!(
            state
                .flush_run(&mut budget, &mut |_| Ok(true))
                .expect("run emits")
        );
        assert_eq!(state.previous.capacity(), 0);
        assert!(budget.charge_value_bytes(3).is_ok());
    }
}
