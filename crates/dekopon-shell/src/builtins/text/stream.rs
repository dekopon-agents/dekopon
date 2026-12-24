use crate::interp::telemetry::StageObservation;
use crate::{
    builtins::{
        CommandFailure,
        text::{
            grep::{ContextFlag, GrepConfig, GrepMode},
            sed::{Place, Script, SedState},
        },
    },
    limits::Budget,
};
use dekopon_process::pipe::{PipeReader, ReadOutcome};
use dekopon_process::{ExitCode, RetainedBytes};

pub(crate) const STANDARD_INPUT: &str = "(standard input)";

pub(crate) fn grep(
    arguments: &[String],
    directory_search: Option<&str>,
) -> Result<(Operation, Vec<String>), CommandFailure> {
    GrepConfig::parse(arguments, directory_search)
        .map(|(config, files)| (Operation::Grep(config), files))
}
pub(crate) fn sed(
    arguments: &[String],
    file_edit: Option<&str>,
) -> Result<(Operation, Option<String>), CommandFailure> {
    super::sed::parse_arguments(arguments, file_edit)
        .map(|(script, input)| (Operation::Sed(script), input))
}

pub(crate) enum Operation {
    Grep(GrepConfig),
    Sed(Script),
}

impl Operation {
    pub(crate) fn skips_input(&self) -> bool {
        match self {
            Self::Grep(config) => config.max_count == 0,
            Self::Sed(_) => false,
        }
    }

    pub(crate) fn lists_names(&self) -> bool {
        match self {
            Self::Grep(config) => match config.mode {
                GrepMode::Names => true,
                GrepMode::Lines | GrepMode::Count | GrepMode::Quiet => false,
            },
            Self::Sed(_) => false,
        }
    }

    pub(crate) fn stops_at_a_match(&self) -> bool {
        match self {
            Self::Grep(config) => match config.mode {
                GrepMode::Quiet => true,
                GrepMode::Lines | GrepMode::Count | GrepMode::Names => false,
            },
            Self::Sed(_) => false,
        }
    }

    pub(crate) fn failure_status(&self) -> ExitCode {
        match self {
            // 1 would say that no line matched.
            Self::Grep(_) => ExitCode::SYNTAX,
            Self::Sed(_) => ExitCode::FAILURE,
        }
    }

    fn reads_last_line(&self) -> bool {
        match self {
            Self::Grep(_) => false,
            Self::Sed(script) => script.reads_last_line(),
        }
    }
}

pub(crate) struct InFile<'a> {
    pub(crate) name: &'a str,
    pub(crate) grouped: &'a mut bool,
}

#[derive(Default)]
struct LineProgress<'a> {
    file: Option<InFile<'a>>,
    index: usize,
    matches: usize,
    last_emitted: usize,
    after_until: usize,
    before: std::collections::VecDeque<BeforeLine>,
    sed: SedState,
}

type BeforeLine = (usize, Vec<u8>, RetainedBytes);

pub(crate) fn run_parsed(
    operation: &Operation,
    file: Option<InFile<'_>>,
    reader: &mut PipeReader<StageObservation>,
    budget: &mut Budget,

    mut emit: impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<ExitCode, CommandFailure> {
    if operation.skips_input() {
        return Ok(ExitCode::FAILURE);
    }
    let lookahead = operation.reads_last_line();
    let mut pending = Vec::new();
    let mut pending_charge = None;
    let mut held: Option<(Vec<u8>, RetainedBytes)> = None;
    let mut progress = LineProgress {
        file,
        ..LineProgress::default()
    };
    while let ReadOutcome::Bytes(chunk) = reader.read(budget.tree())? {
        budget.charge_step()?;
        let mut rest = chunk.as_slice();
        while !rest.is_empty() {
            if let Some((line, charge)) = held.take() {
                if !process_line(
                    operation,
                    (&line, charge),
                    Place::Earlier,
                    &mut progress,
                    budget,
                    &mut emit,
                )? {
                    return finish(operation, &progress, budget, &mut emit);
                }
                pending = line;
                pending.clear();
            }
            let end = rest.iter().position(|byte| *byte == b'\n').map(|at| at + 1);
            let part = &rest[..end.unwrap_or(rest.len())];
            let charge = budget.charge_entry::<()>(pending_charge.take(), part.len() as u64)?;
            pending.extend_from_slice(part);
            rest = &rest[part.len()..];
            if end.is_none() {
                pending_charge = Some(charge);
                continue;
            }
            if lookahead {
                held = Some((std::mem::take(&mut pending), charge));
                continue;
            }
            if !process_line(
                operation,
                (&pending, charge),
                Place::Earlier,
                &mut progress,
                budget,
                &mut emit,
            )? {
                return finish(operation, &progress, budget, &mut emit);
            }
            pending.clear();
        }
    }
    if let Some((line, charge)) =
        held.or_else(|| pending_charge.map(|charge| (std::mem::take(&mut pending), charge)))
    {
        process_line(
            operation,
            (&line, charge),
            Place::Last,
            &mut progress,
            budget,
            &mut emit,
        )?;
    }
    finish(operation, &progress, budget, &mut emit)
}

fn finish(
    operation: &Operation,
    progress: &LineProgress<'_>,
    budget: &mut Budget,

    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<ExitCode, CommandFailure> {
    if let Operation::Grep(config) = &operation {
        let summary = match config.mode {
            GrepMode::Count => Some(match &progress.file {
                Some(file) => format!("{}:{}\n", file.name, progress.matches),
                None => format!("{}\n", progress.matches),
            }),
            GrepMode::Names if progress.matches > 0 => {
                let name = progress
                    .file
                    .as_ref()
                    .map_or(STANDARD_INPUT, |file| file.name);
                Some(format!("{name}\n"))
            }
            GrepMode::Names | GrepMode::Quiet | GrepMode::Lines => None,
        };
        if let Some(summary) = summary
            && !super::sed::emit_chunks(summary.as_bytes(), budget, emit)?
        {
            return Ok(ExitCode::SUCCESS);
        }
        return Ok(if progress.matches == 0 {
            ExitCode::FAILURE
        } else {
            ExitCode::SUCCESS
        });
    }
    Ok(ExitCode::SUCCESS)
}

fn process_line(
    operation: &Operation,
    line_bytes: (&[u8], RetainedBytes),
    place: Place,
    progress: &mut LineProgress<'_>,
    budget: &mut Budget,

    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<bool, CommandFailure> {
    let (bytes, charge) = line_bytes;
    progress.index += 1;
    let text = std::str::from_utf8(bytes).map_err(|_invalid_utf8| {
        CommandFailure::failed("standard input is not valid UTF-8 text")
    })?;
    let config = match operation {
        Operation::Grep(config) => config,
        Operation::Sed(script) => {
            return script.cycle(
                text,
                (progress.index, place),
                &mut progress.sed,
                budget,
                emit,
            );
        }
    };
    let line = text.strip_suffix('\n').unwrap_or(text);
    let selected = progress.matches < config.max_count && config.selects(line, budget)?;
    if selected {
        progress.matches += 1;
    }
    match config.mode {
        GrepMode::Quiet | GrepMode::Names => return Ok(!selected),
        GrepMode::Count => return Ok(progress.matches < config.max_count),
        GrepMode::Lines => {}
    }
    let shown = if selected {
        for (index, saved, _charge) in std::mem::take(&mut progress.before) {
            if !emit_grep(
                config,
                progress,
                (index, Shown::Context(&saved)),
                budget,
                emit,
            )? {
                return Ok(false);
            }
        }
        progress.after_until = progress.index.saturating_add(config.after);
        Shown::Selected { line, bytes }
    } else if progress.index <= progress.after_until {
        Shown::Context(bytes)
    } else {
        if config.before > 0 {
            let charge = budget.charge_entry::<BeforeLine>(Some(charge), 0)?;
            progress
                .before
                .push_back((progress.index, bytes.to_vec(), charge));
            if progress.before.len() > config.before {
                progress.before.pop_front();
            }
        }
        return Ok(true);
    };
    let emitted = emit_grep(config, progress, (progress.index, shown), budget, emit)?;
    Ok(emitted
        && (progress.matches < config.max_count
            || (!config.only_matching && progress.index < progress.after_until)))
}

enum Shown<'a> {
    Selected { line: &'a str, bytes: &'a [u8] },
    Context(&'a [u8]),
}

fn emit_grep(
    config: &GrepConfig,
    progress: &mut LineProgress<'_>,
    (index, shown): (usize, Shown<'_>),
    budget: &mut Budget,

    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<bool, CommandFailure> {
    let context = config.before > 0
        || config.after > 0
        || match config.context {
            ContextFlag::Given => progress.file.is_some(),
            ContextFlag::Absent => false,
        };
    let apart = if progress.last_emitted > 0 {
        index > progress.last_emitted.saturating_add(1)
    } else {
        progress.file.as_ref().is_some_and(|file| *file.grouped)
    };
    if context && apart && !super::sed::emit_chunks(b"--\n", budget, emit)? {
        return Ok(false);
    }
    progress.last_emitted = index;
    if let Some(file) = &mut progress.file {
        *file.grouped = true;
    }
    let name = progress.file.as_ref().map(|file| file.name);
    let (bytes, marker) = match shown {
        Shown::Selected { line, .. } if config.only_matching => {
            return emit_matches(config, (name, index), line, budget, emit);
        }
        Shown::Context(_) if config.only_matching => return Ok(true),
        Shown::Selected { bytes, .. } => (bytes, ':'),
        Shown::Context(bytes) => (bytes, '-'),
    };
    if !emit_place(config, (name, index), marker, budget, emit)? {
        return Ok(false);
    }
    Ok(super::sed::emit_chunks(bytes, budget, emit)?
        && (bytes.ends_with(b"\n") || super::sed::emit_chunks(b"\n", budget, emit)?))
}

fn emit_place(
    config: &GrepConfig,
    (name, index): (Option<&str>, usize),
    marker: char,
    budget: &mut Budget,

    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<bool, CommandFailure> {
    let place = match (name, config.number()) {
        (Some(name), true) => format!("{name}{marker}{index}{marker}"),
        (Some(name), false) => format!("{name}{marker}"),
        (None, true) => format!("{index}{marker}"),
        (None, false) => return Ok(true),
    };
    super::sed::emit_chunks(place.as_bytes(), budget, emit)
}

fn emit_matches(
    config: &GrepConfig,
    place: (Option<&str>, usize),
    line: &str,
    budget: &mut Budget,

    emit: &mut impl FnMut(&[u8]) -> Result<bool, CommandFailure>,
) -> Result<bool, CommandFailure> {
    let mut from = 0;
    while let Some(found) = config.next_match(line, from, budget)? {
        budget.charge_step()?;
        if found.is_empty() {
            match line[found.start..].chars().next() {
                Some(character) => from = found.start + character.len_utf8(),
                None => break,
            }
            continue;
        }
        from = found.end;
        if !emit_place(config, place, ':', budget, emit)? {
            return Ok(false);
        }
        if !super::sed::emit_chunks(line[found].as_bytes(), budget, emit)?
            || !super::sed::emit_chunks(b"\n", budget, emit)?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
use crate::builtins::Builtin;

#[cfg(test)]
pub(crate) fn run_bytes(
    command: Builtin,
    arguments: &[&str],
    input: &[u8],
) -> Result<(Vec<u8>, ExitCode), CommandFailure> {
    use dekopon_process::Limits;
    let mut reader =
        PipeReader::from_bytes(input.to_vec(), None, crate::interp::telemetry::stage_read);
    let mut budget = Budget::start(Limits::default());
    let mut output = Vec::new();
    let operation = command.parse_text(
        &arguments
            .iter()
            .map(|arg| (*arg).to_owned())
            .collect::<Vec<_>>(),
    )?;
    let status = run_parsed(&operation, None, &mut reader, &mut budget, |bytes| {
        output.extend_from_slice(bytes);
        Ok(true)
    })?;
    Ok((output, status))
}

#[cfg(test)]
pub(crate) fn run_test(
    command: Builtin,
    arguments: &[&str],
    input: serde_json::Value,
) -> Result<crate::builtins::CommandResult, CommandFailure> {
    use crate::{builtins::CommandResult, value::to_lines};
    let lines = to_lines(&input);
    let bytes = if lines.is_empty() {
        Vec::new()
    } else {
        format!("{}\n", lines.join("\n")).into_bytes()
    };
    let (output, status) = run_bytes(command, arguments, &bytes)?;
    let output = String::from_utf8(output).expect("text stream emits UTF-8");
    let mut result = if command == Builtin::Grep && arguments.contains(&"-c") {
        CommandResult::value(serde_json::Value::from(
            output.trim().parse::<usize>().expect("grep count"),
        ))
    } else {
        CommandResult::lines(output.lines().map(str::to_owned).collect())
    };
    result.status = status;
    Ok(result)
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::pipe;
    use dekopon_process::{LimitExceeded, Limits};

    #[test]
    fn case_insensitive_sed_charges_unicode_fold_and_offset_map_before_allocation() {
        let arguments = ["s/i/y/i".to_owned()];
        let input = "İ\n".as_bytes().to_vec();
        let mut reader =
            PipeReader::from_bytes(input.clone(), None, crate::interp::telemetry::stage_read);
        let mut budget = Budget::start(Limits {
            max_value_bytes: 37,
            ..Limits::default()
        });
        let error = Builtin::Sed
            .run_text(&arguments, &mut reader, &mut budget, |_| Ok(true))
            .expect_err("offset map exceeds retention after pending input and folded scratch");
        assert!(matches!(
            error,
            CommandFailure::Fatal(crate::builtins::FatalError::Limit(
                LimitExceeded::ValueBytes { maximum: 37 }
            ))
        ));

        let mut reader = PipeReader::from_bytes(input, None, crate::interp::telemetry::stage_read);
        let mut budget = Budget::start(Limits {
            max_value_bytes: 38,
            ..Limits::default()
        });
        let mut output = Vec::new();
        let status = Builtin::Sed
            .run_text(&arguments, &mut reader, &mut budget, |chunk| {
                output.extend_from_slice(chunk);
                Ok(true)
            })
            .expect("pending input, folded scratch and offset map fit");
        assert_eq!(status, ExitCode::SUCCESS);
        assert_eq!(output, "İ\n".as_bytes());
    }

    #[test]
    fn a_text_builtin_notices_cancellation_between_fixed_input_chunks() {
        for command in [Builtin::Grep, Builtin::Sed] {
            let args = match command {
                Builtin::Grep => vec!["x".to_owned()],
                Builtin::Sed => vec!["s/x/y/".to_owned()],
                Builtin::Awk
                | Builtin::Echo
                | Builtin::Printf
                | Builtin::Test
                | Builtin::TestBracket
                | Builtin::True
                | Builtin::False
                | Builtin::Ask
                | Builtin::Wake
                | Builtin::Progress
                | Builtin::Sleep
                | Builtin::Cat
                | Builtin::Jobs
                | Builtin::Wait
                | Builtin::Kill
                | Builtin::Cap
                | Builtin::Head
                | Builtin::Tail
                | Builtin::Cut
                | Builtin::Uniq
                | Builtin::Wc
                | Builtin::Sort
                | Builtin::Jq
                | Builtin::Base64
                | Builtin::Xargs => panic!("not a grep/sed test"),
            };
            let error = crate::builtins::test_support::cancel_after_first_step(|reader, budget| {
                command.run_text(&args, reader, budget, |_| Ok(true))
            })
            .expect_err("a later charge notices cancellation");
            assert!(matches!(
                error,
                CommandFailure::Fatal(crate::builtins::FatalError::Limit(LimitExceeded::Cancelled))
            ));
        }
    }

    #[test]
    fn context_across_chunks_terminates_the_last_numbered_line() {
        let mut input = b"x\n".repeat(pipe::CHUNK_BYTES / 2 - 1);
        input.extend_from_slice(b"P\nx\nP\ntail");
        let mut reader = PipeReader::from_bytes(input, None, crate::interp::telemetry::stage_read);
        let mut budget = Budget::start(Limits::default());
        let mut output = Vec::new();
        let status = Builtin::Grep
            .run_text(
                &["-nB1".to_owned(), "-A1".to_owned(), "P".to_owned()],
                &mut reader,
                &mut budget,
                |bytes| {
                    output.extend_from_slice(bytes);
                    Ok(true)
                },
            )
            .expect("context across the chunk boundary");
        assert_eq!(status, ExitCode::SUCCESS);
        assert_eq!(
            output,
            format!(
                "{}-x\n{}:P\n{}-x\n{}:P\n{}-tail\n",
                pipe::CHUNK_BYTES / 2 - 1,
                pipe::CHUNK_BYTES / 2,
                pipe::CHUNK_BYTES / 2 + 1,
                pipe::CHUNK_BYTES / 2 + 2,
                pipe::CHUNK_BYTES / 2 + 3
            )
            .as_bytes()
        );
    }

    #[test]
    fn quiet_grep_does_not_retain_before_context() {
        let mut reader = PipeReader::from_bytes(
            b"abc\nabc\nmatch\n".to_vec(),
            None,
            crate::interp::telemetry::stage_read,
        );
        let mut budget = Budget::start(Limits {
            max_value_bytes: 7,
            ..Limits::default()
        });
        let status = Builtin::Grep
            .run_text(
                &["-q".to_owned(), "-B2".to_owned(), "match".to_owned()],
                &mut reader,
                &mut budget,
                |_| panic!("quiet grep must not emit context"),
            )
            .expect("quiet grep needs no retained before window");
        assert_eq!(status, ExitCode::SUCCESS);
    }

    #[test]
    fn grep_before_window_retains_charges() {
        let mut reader = PipeReader::from_bytes(
            b"abc\nabc\nabc\nmatch\n".to_vec(),
            None,
            crate::interp::telemetry::stage_read,
        );
        let mut budget = Budget::start(Limits {
            max_value_bytes: 7,
            ..Limits::default()
        });
        let failure = Builtin::Grep
            .run_text(
                &["-B2".to_owned(), "match".to_owned()],
                &mut reader,
                &mut budget,
                |_| Ok(true),
            )
            .expect_err("two retained context lines exceed the budget");
        assert!(matches!(
            failure,
            CommandFailure::Fatal(crate::builtins::FatalError::Limit(
                LimitExceeded::ValueBytes { maximum: 7 }
            ))
        ));
    }

    #[test]
    fn grep_stops_before_an_oversized_line_after_the_limit_or_its_context() {
        for (flags, prefix, expected) in [
            ("-m1", "hit\n", "hit\n"),
            ("-nm1", "hit\n", "1:hit\n"),
            ("-om1", "hit hit\n", "hit\nhit\n"),
            ("-om1 -A1", "hit hit\n", "hit\nhit\n"),
            ("-cm1 -A1", "hit\n", "1\n"),
            ("-m1 -B1", "hit\n", "hit\n"),
            ("-nm1 -A1", "hit\nhit\n", "1:hit\n2-hit\n"),
            ("-vm1", "miss\n", "miss\n"),
        ] {
            let mut bytes = prefix.as_bytes().to_vec();
            bytes.extend(std::iter::repeat_n(b'x', pipe::CHUNK_BYTES * 2));
            let mut reader =
                PipeReader::from_bytes(bytes, None, crate::interp::telemetry::stage_read);
            let mut budget = Budget::start(Limits {
                max_value_bytes: 16,
                ..Limits::default()
            });
            let args = format!("{flags} hit")
                .split_whitespace()
                .map(str::to_owned)
                .collect::<Vec<_>>();
            let mut output = Vec::new();
            let status = Builtin::Grep
                .run_text(&args, &mut reader, &mut budget, |part| {
                    output.extend_from_slice(part);
                    Ok(true)
                })
                .expect("only the selected lines and requested context must fit");
            assert_eq!(status, ExitCode::SUCCESS, "{flags}");
            assert_eq!(output, expected.as_bytes(), "{flags}");
        }
    }

    #[test]
    fn grep_zero_limit_neither_reads_nor_prints_a_count() {
        let (bytes, status) = run_bytes(Builtin::Grep, &["-m", "0", "-c", "hit"], b"\xff").unwrap();
        assert_eq!(status, ExitCode::FAILURE);
        assert!(bytes.is_empty());
    }

    #[test]
    fn grep_after_context_emits_before_exhausting_the_next_chunk_step() {
        let mut bytes = b"match\nctx\n".to_vec();
        bytes.extend(std::iter::repeat_n(b'x', 2 * pipe::CHUNK_BYTES));
        let mut reader = PipeReader::from_bytes(bytes, None, crate::interp::telemetry::stage_read);
        let mut budget = Budget::start(Limits {
            max_steps: 3,
            ..Limits::default()
        });
        let mut emitted = Vec::new();
        let failure = Builtin::Grep
            .run_text(
                &["-A2".to_owned(), "match".to_owned()],
                &mut reader,
                &mut budget,
                |part| {
                    emitted.extend_from_slice(part);
                    Ok(true)
                },
            )
            .expect_err("context processing charges the next chunk");
        assert_eq!(emitted, b"match\nctx\n");
        assert!(matches!(
            failure,
            CommandFailure::Fatal(crate::builtins::FatalError::Limit(LimitExceeded::Steps {
                maximum: 3
            }))
        ));
    }

    #[test]
    fn repeated_replacements_emit_bounded_chunks_without_retaining_output() {
        let replacement = "y".repeat(8 * 1024);
        let script = format!("s/x/{replacement}/g");
        let mut reader = PipeReader::from_bytes(
            b"xxxxx".to_vec(),
            None,
            crate::interp::telemetry::stage_read,
        );
        let mut budget = Budget::start(Limits {
            max_value_bytes: 9 * 1024,
            ..Limits::default()
        });
        let mut total = 0;
        let status = Builtin::Sed
            .run_text(&[script], &mut reader, &mut budget, |bytes| {
                assert!(bytes.len() <= pipe::CHUNK_BYTES);
                total += bytes.len();
                Ok(true)
            })
            .expect("only the pending input is retained");
        assert_eq!(status, ExitCode::SUCCESS);
        assert_eq!(total, 40 * 1024);
    }

    #[test]
    fn a_matching_line_is_emitted_before_stdin_closes() {
        let (mut writer, mut reader) = pipe::pipe(
            None,
            None,
            crate::interp::telemetry::stage_read,
            crate::interp::telemetry::stage_write,
        );
        let (sent, received) = std::sync::mpsc::sync_channel(1);
        let mut budget = Budget::start(Limits::default());
        let [permit] = budget.tree().shell_threads().reserve().unwrap();
        std::thread::scope(|scope| {
            let worker = permit
                .spawn(
                    scope,
                    dekopon_process::ThreadName::new("sh-stream-test"),
                    || {
                        Builtin::Grep.run_text(
                            &["x".to_owned()],
                            &mut reader,
                            &mut budget,
                            |bytes| {
                                sent.send(bytes.to_vec()).expect("the consumer is alive");
                                Ok(true)
                            },
                        )
                    },
                )
                .unwrap();
            assert_eq!(writer.write(b"x\n"), pipe::WriteOutcome::Accepted);
            assert_eq!(
                received
                    .recv_timeout(std::time::Duration::from_secs(2))
                    .expect("line arrives before close"),
                b"x\n"
            );
            drop(writer);
            assert_eq!(
                worker.join().expect("stage joins").expect("grep completes"),
                ExitCode::SUCCESS
            );
        });
    }

    #[test]
    fn text_builtins_release_completed_lines_before_reading_more() {
        for command in [Builtin::Grep, Builtin::Sed] {
            let args = match command {
                Builtin::Grep => vec!["x".to_owned()],
                Builtin::Sed => vec!["s/x/y/".to_owned()],
                Builtin::Awk
                | Builtin::Echo
                | Builtin::Printf
                | Builtin::Test
                | Builtin::TestBracket
                | Builtin::True
                | Builtin::False
                | Builtin::Ask
                | Builtin::Wake
                | Builtin::Progress
                | Builtin::Sleep
                | Builtin::Cat
                | Builtin::Jobs
                | Builtin::Wait
                | Builtin::Kill
                | Builtin::Cap
                | Builtin::Head
                | Builtin::Tail
                | Builtin::Cut
                | Builtin::Uniq
                | Builtin::Wc
                | Builtin::Sort
                | Builtin::Jq
                | Builtin::Base64
                | Builtin::Xargs => panic!("not a grep/sed test"),
            };
            let mut reader = PipeReader::from_bytes(
                b"x\nx\nx\nx\nx\n".to_vec(),
                None,
                crate::interp::telemetry::stage_read,
            );
            let mut budget = Budget::start(Limits {
                max_value_bytes: 3,
                ..Limits::default()
            });
            let mut output = Vec::new();
            let status = command
                .run_text(&args, &mut reader, &mut budget, |bytes| {
                    output.extend_from_slice(bytes);
                    Ok(true)
                })
                .expect("completed lines refund their retained bytes");
            assert_eq!(status, ExitCode::SUCCESS);
            assert_eq!(output.len(), 10);
        }
    }

    #[test]
    fn text_builtins_charge_each_chunk_and_observe_cancel() {
        for command in [Builtin::Grep, Builtin::Sed] {
            let args = match command {
                Builtin::Grep => vec!["x".to_owned()],
                Builtin::Sed => vec!["s/x/y/".to_owned()],
                Builtin::Awk
                | Builtin::Echo
                | Builtin::Printf
                | Builtin::Test
                | Builtin::TestBracket
                | Builtin::True
                | Builtin::False
                | Builtin::Ask
                | Builtin::Wake
                | Builtin::Progress
                | Builtin::Sleep
                | Builtin::Cat
                | Builtin::Jobs
                | Builtin::Wait
                | Builtin::Kill
                | Builtin::Cap
                | Builtin::Head
                | Builtin::Tail
                | Builtin::Cut
                | Builtin::Uniq
                | Builtin::Wc
                | Builtin::Sort
                | Builtin::Jq
                | Builtin::Base64
                | Builtin::Xargs => panic!("not a grep/sed test"),
            };
            let (mut writer, mut reader) = pipe::pipe(
                None,
                None,
                crate::interp::telemetry::stage_read,
                crate::interp::telemetry::stage_write,
            );
            for _ in 0..5 {
                assert_eq!(writer.write(b"x"), pipe::WriteOutcome::Accepted);
            }
            drop(writer);
            let mut budget = Budget::start(Limits {
                max_steps: 2,
                ..Limits::default()
            });
            let error = command
                .run_text(&args, &mut reader, &mut budget, |_| Ok(true))
                .expect_err("the third chunk exceeds the budget");
            assert!(matches!(
                error,
                CommandFailure::Fatal(crate::builtins::FatalError::Limit(LimitExceeded::Steps {
                    maximum: 2
                }))
            ));

            let mut reader =
                PipeReader::from_bytes(b"x".to_vec(), None, crate::interp::telemetry::stage_read);
            let (handle, signal) = dekopon_process::CancelSignal::pair();
            let limits = Limits::default();
            let mut budget = Budget::start_tree(
                limits,
                dekopon_process::TreeContext::new(
                    limits,
                    dekopon_process::CallBudget::new(32),
                    crate::test_threads(),
                )
                .with_cancel(vec![signal]),
            );
            handle.cancel();
            let error = command
                .run_text(&args, &mut reader, &mut budget, |_| Ok(true))
                .expect_err("cancel is checked for each chunk");
            assert!(matches!(
                error,
                CommandFailure::Fatal(crate::builtins::FatalError::Limit(LimitExceeded::Cancelled))
            ));
        }
    }
}
