use crate::interp::telemetry::StageObservation;
use dekopon_process::pipe::{CHUNK_BYTES, PipeReader, ReadOutcome};
use std::collections::VecDeque;

use clap::{Arg, Command};

use crate::{
    builtins::{CommandFailure, files, named_files, parse_flags, unsupported_flag},
    limits::Budget,
};
use dekopon_process::RetainedBytes;

#[derive(Clone, Copy)]
pub(crate) enum Selection {
    First(usize),
    FirstBytes(usize),
    Last(usize),
    LastBytes(usize),
    From(usize),
    FromByte(usize),
}

pub(crate) fn parse_count(name: &str, digits: &str) -> Result<usize, CommandFailure> {
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(CommandFailure::usage(format!(
            "{name}: count must be nonnegative decimal digits"
        )));
    }
    digits
        .parse::<usize>()
        .map_err(|_overflow| CommandFailure::usage(format!("{name}: count exceeds platform size")))
}

pub(crate) fn head(arguments: &[String]) -> Result<(Selection, Vec<String>), CommandFailure> {
    let matches = flags(
        crate::builtins::Builtin::Head,
        arguments,
        Some(Arg::new("bytes").short('c').long("bytes").num_args(1)),
    )?;
    let input = named_files(&matches);
    if let Some(bytes) = matches.get_one::<String>("bytes") {
        let count = parse_count("head", bytes)?;
        if matches.contains_id("lines") {
            return Err(CommandFailure::usage("head: -c and -n cannot be combined"));
        }
        return Ok((Selection::FirstBytes(count), input));
    }
    let number = matches
        .get_one::<String>("lines")
        .map(String::as_str)
        .unwrap_or("10");
    Ok((Selection::First(parse_count("head", number)?), input))
}

pub(crate) fn tail(arguments: &[String]) -> Result<(Selection, Vec<String>), CommandFailure> {
    let matches = flags(
        crate::builtins::Builtin::Tail,
        arguments,
        Some(Arg::new("bytes").short('c').long("bytes").num_args(1)),
    )?;
    let input = named_files(&matches);
    if let Some(bytes) = matches.get_one::<String>("bytes") {
        if matches.contains_id("lines") {
            return Err(CommandFailure::usage("tail: -c and -n cannot be combined"));
        }
        let selection = match bytes.strip_prefix('+') {
            Some(digits) => Selection::FromByte(parse_count("tail", digits)?.max(1)),
            None => Selection::LastBytes(parse_count("tail", bytes)?),
        };
        return Ok((selection, input));
    }
    let number = matches
        .get_one::<String>("lines")
        .map(String::as_str)
        .unwrap_or("10");
    let selection = match number.strip_prefix('+') {
        Some(digits) => Selection::From(parse_count("tail", digits)?.max(1)),
        None => Selection::Last(parse_count("tail", number)?),
    };
    Ok((selection, input))
}

fn flags(
    command: crate::builtins::Builtin,
    arguments: &[String],
    extra: Option<Arg>,
) -> Result<clap::ArgMatches, CommandFailure> {
    if let Some(first) = arguments.first()
        && first.starts_with('+')
    {
        return Err(unsupported_flag(command.name(), first, command.help()));
    }
    let mut rewritten = arguments.to_vec();
    if let Some(first) = rewritten.first()
        && first.starts_with('-')
        && !first[1..].is_empty()
        && first[1..].bytes().all(|byte| byte.is_ascii_digit())
    {
        rewritten.splice(..1, ["-n".to_owned(), first[1..].to_owned()]);
    }
    let mut grammar = Command::new(command.name()).arg(
        Arg::new("lines")
            .short('n')
            .long("lines")
            .num_args(1)
            .allow_hyphen_values(true),
    );
    if let Some(extra) = extra {
        grammar = grammar.arg(extra);
    }
    parse_flags(
        grammar.arg(files()),
        &rewritten,
        command.name(),
        command.help(),
    )
}

type KeptLine = (Vec<u8>, RetainedBytes);

pub(crate) struct Heading<'a> {
    pub(crate) name: &'a str,
    pub(crate) printed: &'a mut bool,
}

pub(crate) fn run_headed(
    selection: Selection,
    heading: Heading<'_>,
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,
    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    let gap = if *heading.printed { "\n" } else { "" };
    let mut line = Some(format!("{gap}==> {} <==\n", heading.name));
    run(selection, reader, budget, |bytes| {
        if let Some(line) = line.take()
            && !emit(line.as_bytes())?
        {
            return Ok(false);
        }
        *heading.printed = true;
        emit(bytes)
    })?;
    if let Some(line) = line {
        // A selection of nothing hasn't read yet, and only a read shows that the file is there.
        if let ReadOutcome::Bytes(_) = reader.read(budget.tree())? {
            budget.charge_step()?;
        }
        emit(line.as_bytes())?;
        *heading.printed = true;
    }
    Ok(())
}

pub(crate) fn run(
    selection: Selection,
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,

    mut emit: impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    if matches!(
        selection,
        Selection::First(0)
            | Selection::FirstBytes(0)
            | Selection::Last(0)
            | Selection::LastBytes(0)
    ) {
        return Ok(());
    }
    match selection {
        Selection::LastBytes(count) => return last_bytes(count, reader, budget, emit),
        Selection::FromByte(start) => return from_byte(start, reader, budget, emit),
        Selection::First(_)
        | Selection::FirstBytes(_)
        | Selection::Last(_)
        | Selection::From(_) => {}
    }
    if let Selection::FirstBytes(mut remaining) = selection {
        while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
            budget.charge_step()?;
            let n = remaining.min(chunk.len());
            if !emit(&chunk[..n])? || n == remaining {
                return Ok(());
            }
            remaining -= n;
        }
        return Ok(());
    }
    let mut pending = Vec::new();
    let mut pending_charge = None;
    let mut kept: VecDeque<KeptLine> = VecDeque::new();
    let mut line_number = 0usize;
    while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
        budget.charge_step()?;
        let mut rest = chunk.as_slice();
        while !rest.is_empty() {
            let end = rest.iter().position(|byte| *byte == b'\n').map(|at| at + 1);
            let part = &rest[..end.unwrap_or(rest.len())];
            if let Selection::From(start) = selection {
                if line_number.saturating_add(1) >= start && !emit(part)? {
                    return Ok(());
                }
                if end.is_some() {
                    line_number = line_number.saturating_add(1);
                }
                rest = &rest[part.len()..];
                continue;
            }
            if let Selection::Last(count) = selection
                && pending.is_empty()
                && kept.len() == count
            {
                kept.pop_front();
            }
            let charge = budget.charge_entry::<()>(pending_charge.take(), part.len() as u64)?;
            pending.extend_from_slice(part);
            rest = &rest[part.len()..];
            if end.is_some() {
                line_number = line_number.saturating_add(1);
                match selection {
                    Selection::First(count) => {
                        if !emit(&pending)? || line_number >= count {
                            return Ok(());
                        }
                    }
                    Selection::Last(count) => {
                        if count > 0 {
                            let charge = budget.charge_entry::<KeptLine>(Some(charge), 0)?;
                            kept.push_back((std::mem::take(&mut pending), charge));
                            while kept.len() > count {
                                kept.pop_front();
                            }
                        }
                    }
                    Selection::From(_)
                    | Selection::FirstBytes(_)
                    | Selection::LastBytes(_)
                    | Selection::FromByte(_) => {}
                }
                pending.clear();
            } else {
                pending_charge = Some(charge);
            }
        }
    }
    if let Some(charge) = pending_charge {
        match selection {
            Selection::First(_) => {
                emit(&pending)?;
            }
            Selection::Last(count) if count > 0 => {
                let charge = budget.charge_entry::<KeptLine>(Some(charge), 0)?;
                kept.push_back((pending, charge));
                while kept.len() > count {
                    kept.pop_front();
                }
            }
            Selection::From(_)
            | Selection::Last(_)
            | Selection::FirstBytes(_)
            | Selection::LastBytes(_)
            | Selection::FromByte(_) => {}
        }
    }
    for (line, _charge) in kept {
        budget.charge_step()?;
        if !emit(&line)? {
            break;
        }
    }
    Ok(())
}

fn last_bytes(
    count: usize,
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,

    mut emit: impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    let mut window = VecDeque::new();
    let mut charge = None;
    while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
        budget.charge_step()?;
        let keep = &chunk[chunk.len().saturating_sub(count)..];
        let grown = keep.len().min(count - window.len());
        if grown > 0 {
            charge = Some(budget.charge_entry::<()>(charge.take(), grown as u64)?);
        }
        window.drain(..keep.len() - grown);
        window.extend(keep);
    }
    let (front, back) = window.as_slices();
    for part in front.chunks(CHUNK_BYTES).chain(back.chunks(CHUNK_BYTES)) {
        budget.charge_step()?;
        if !emit(part)? {
            break;
        }
    }
    Ok(())
}

fn from_byte(
    start: usize,
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,

    mut emit: impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<(), CommandFailure> {
    let mut skip = start.saturating_sub(1);
    while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
        budget.charge_step()?;
        let skipped = skip.min(chunk.len());
        skip -= skipped;
        if skipped < chunk.len() && !emit(&chunk[skipped..])? {
            break;
        }
    }
    Ok(())
}
