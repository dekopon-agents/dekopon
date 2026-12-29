use clap::{Arg, Command, ValueEnum, value_parser};
use dekopon_process::pipe::{CHUNK_BYTES, PipeReader, ReadOutcome};

use crate::{
    builtins::{CommandFailure, files, named_files, parse_flags},
    interp::telemetry::StageObservation,
    limits::Budget,
};

const OPTIONS: &str = "-b a|t|n -w N -s TEXT -v N -i N -n ln|rn|rz";
pub(crate) const HELP: &str = r"number nonempty lines. `printf 'a\n\nb\n' | nl -ba` numbers every line without a capability call.
-b a|t|n (all, nonempty, none), -w N width, -s TEXT separator, -v N start, -i N step,
-n ln|rn|rz (left, right, zero-padded).";

#[derive(Clone, Copy, ValueEnum)]
enum Body {
    #[value(name = "a")]
    All,
    #[value(name = "t")]
    Nonempty,
    #[value(name = "n")]
    None,
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    #[value(name = "ln")]
    Left,
    #[value(name = "rn")]
    Right,
    #[value(name = "rz")]
    Zero,
}

pub(crate) struct LineNumbers {
    body: Option<Body>,
    format: Format,
    separator: String,
    width: usize,
    next: Option<i64>,
    step: i64,
    at_line_start: bool,
}

pub(crate) fn parse(arguments: &[String]) -> Result<(LineNumbers, Vec<String>), CommandFailure> {
    let grammar = Command::new("nl")
        .arg(
            Arg::new("body")
                .short('b')
                .value_parser(value_parser!(Body)),
        )
        .arg(
            Arg::new("format")
                .short('n')
                .value_parser(value_parser!(Format)),
        )
        .arg(
            Arg::new("width")
                .short('w')
                .value_parser(value_parser!(u32).range(1..=i32::MAX as i64)),
        )
        .arg(Arg::new("separator").short('s').allow_hyphen_values(true))
        .arg(
            Arg::new("start")
                .short('v')
                .allow_negative_numbers(true)
                .value_parser(value_parser!(i64)),
        )
        .arg(
            Arg::new("step")
                .short('i')
                .allow_negative_numbers(true)
                .value_parser(value_parser!(i64)),
        )
        .arg(files());
    let mut args = parse_flags(grammar, arguments, "nl", OPTIONS)?;
    let numbers = LineNumbers {
        body: Some(args.remove_one("body").unwrap_or(Body::Nonempty)),
        format: args.remove_one("format").unwrap_or(Format::Right),
        separator: args
            .remove_one("separator")
            .unwrap_or_else(|| "\t".to_owned()),
        width: args.remove_one::<u32>("width").unwrap_or(6) as usize,
        next: Some(args.remove_one("start").unwrap_or(1)),
        step: args.remove_one("step").unwrap_or(1),
        at_line_start: true,
    };
    Ok((numbers, named_files(&args)))
}

impl LineNumbers {
    pub(crate) fn cat() -> Self {
        Self {
            body: None,
            format: Format::Right,
            separator: "\t".to_owned(),
            width: 6,
            next: Some(1),
            step: 1,
            at_line_start: true,
        }
    }

    fn prefix(
        &mut self,
        line: &[u8],
        budget: &mut Budget,
        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<bool, CommandFailure> {
        let numbered = match self.body {
            None | Some(Body::All) => true,
            Some(Body::Nonempty) => line != b"\n",
            Some(Body::None) => false,
        };
        fn pad(
            mut count: usize,
            block: &[u8; CHUNK_BYTES],
            budget: &mut Budget,
            emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
        ) -> Result<bool, CommandFailure> {
            while count > CHUNK_BYTES {
                budget.charge_step()?;
                if !emit(block)? {
                    return Ok(false);
                }
                count -= CHUNK_BYTES;
            }
            Ok(count == 0 || emit(&block[..count])?)
        }
        if !numbered {
            return pad(
                self.width + self.separator.len(),
                &[b' '; CHUNK_BYTES],
                budget,
                emit,
            );
        }
        let number = self
            .next
            .ok_or_else(|| CommandFailure::failed("nl: line number overflow, lower -v or -i"))?;
        self.next = number.checked_add(self.step);
        let text = number.to_string();
        let padding = self.width.saturating_sub(text.len());
        let wrote = match self.format {
            Format::Right => {
                pad(padding, &[b' '; CHUNK_BYTES], budget, emit)? && emit(text.as_bytes())?
            }
            Format::Left => {
                emit(text.as_bytes())? && pad(padding, &[b' '; CHUNK_BYTES], budget, emit)?
            }
            Format::Zero => {
                let digits = text.trim_start_matches('-');
                (number >= 0 || emit(b"-")?)
                    && pad(padding, &[b'0'; CHUNK_BYTES], budget, emit)?
                    && emit(digits.as_bytes())?
            }
        };
        if !wrote {
            return Ok(false);
        }
        if self.separator.len() > CHUNK_BYTES {
            return super::sed::emit_chunks(self.separator.as_bytes(), budget, emit);
        }
        emit(self.separator.as_bytes())
    }

    pub(crate) fn number(
        &mut self,
        reader: &mut PipeReader<StageObservation>,
        budget: &mut Budget,
        emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
    ) -> Result<(), CommandFailure> {
        while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
            budget.charge_step()?;
            for line in chunk.split_inclusive(|byte| *byte == b'\n') {
                if self.at_line_start && !self.prefix(line, budget, emit)? {
                    return Ok(());
                }
                if !emit(line)? {
                    return Ok(());
                }
                self.at_line_start = line.ends_with(b"\n");
            }
        }
        if self.body.is_some() && !self.at_line_start {
            emit(b"\n")?;
            self.at_line_start = true;
        }
        Ok(())
    }
}
