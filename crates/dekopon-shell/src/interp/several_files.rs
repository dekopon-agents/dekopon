use std::ops::ControlFlow;

use super::*;
use builtins::text::{
    extra::{WcColumns, WcCounts},
    lines::{Heading, Selection},
    stream::{InFile, Operation},
};

pub(super) enum Several {
    Lines(Selection),
    Grep(Operation),
    Wc(WcColumns),
    Jq(builtins::jq::Options),
}

pub(super) enum Reading<'a> {
    One(ParsedStream<'a>, Option<String>),
    Several(Several, Vec<String>),
}

impl Several {
    pub(super) fn over(self, mut files: Vec<String>) -> Reading<'static> {
        let names_its_file = match &self {
            Self::Grep(operation) => operation.lists_names(),
            Self::Lines(_) | Self::Wc(_) | Self::Jq(_) => false,
        };
        if files.len() > 1 || (names_its_file && !files.is_empty()) {
            return Reading::Several(self, files);
        }
        let one = match self {
            Self::Lines(selection) => ParsedStream::Lines(selection),
            Self::Grep(operation) => ParsedStream::Text(operation),
            Self::Wc(columns) => ParsedStream::Extra(builtins::text::extra::Operation::Wc(columns)),
            Self::Jq(options) => ParsedStream::Jq(options),
        };
        Reading::One(one, files.pop())
    }
}

impl Evaluator<'_> {
    pub(super) fn run_several(
        &mut self,
        command: &str,
        (several, files): (Several, &[String]),
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let mut output = StageOut::new(self, stdout_sink, OutputMode::Lines);
        let outcome = match several {
            Several::Lines(selection) => {
                let mut headed = false;
                self.each_file(command, files, input, |evaluator, file, input| {
                    let heading = Heading {
                        name: if file == "-" { "standard input" } else { file },
                        printed: &mut headed,
                    };
                    let parsed = ParsedStream::Headed(selection, heading);
                    evaluator.run_one_of(command, file, parsed, input, &mut output)?;
                    Ok(ControlFlow::Continue(()))
                })
                .map(status_of)
            }
            Several::Grep(operation) => {
                self.grep_several(command, &operation, files, input, &mut output)
            }
            Several::Wc(columns) => self.wc_several(command, columns, files, input, &mut output),
            Several::Jq(options) => self.jq_several(command, options, files, input, &mut output),
        };
        self.finish_stream(outcome, output)
    }

    fn grep_several(
        &mut self,
        command: &str,
        operation: &Operation,
        files: &[String],
        input: StageInput,
        output: &mut StageOut,
    ) -> Result<ExitCode, CommandFailure> {
        if operation.skips_input() {
            return Ok(ExitCode::FAILURE);
        }
        let (mut matched, mut grouped) = (false, false);
        let failed = self.each_file(command, files, input, |evaluator, file, input| {
            let place = InFile {
                name: if file == "-" {
                    builtins::text::stream::STANDARD_INPUT
                } else {
                    file
                },
                grouped: &mut grouped,
            };
            let parsed = ParsedStream::TextIn(operation, place);
            let status = evaluator.run_one_of(command, file, parsed, input, output)?;
            matched |= status == ExitCode::SUCCESS;
            Ok(if matched && operation.stops_at_a_match() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        })?;
        Ok(match (matched, failed) {
            (true, None) => ExitCode::SUCCESS,
            (true, Some(_)) if operation.stops_at_a_match() => ExitCode::SUCCESS,
            (true | false, Some(_)) => ExitCode::SYNTAX,
            (false, None) => ExitCode::FAILURE,
        })
    }

    fn wc_several(
        &mut self,
        command: &str,
        columns: WcColumns,
        files: &[String],
        input: StageInput,
        output: &mut StageOut,
    ) -> Result<ExitCode, CommandFailure> {
        let mut total = WcCounts::default();
        let failed = self.each_file(command, files, input, |evaluator, file, input| {
            let parsed = ParsedStream::WcRow(columns, file, &mut total);
            evaluator.run_one_of(command, file, parsed, input, output)?;
            Ok(ControlFlow::Continue(()))
        })?;
        if !self.reader_gone {
            let (_, mut target) = WriteTarget::split(self);
            output.write(&mut target, columns.row(total, Some("total")).as_bytes())?;
        }
        Ok(status_of(failed))
    }

    fn jq_several(
        &mut self,
        command: &str,
        options: builtins::jq::Options,
        files: &[String],
        input: StageInput,
        output: &mut StageOut,
    ) -> Result<ExitCode, CommandFailure> {
        use builtins::jq::Input;
        let (files, separate) = match options.input {
            Input::Null => (&[][..], false),
            Input::Json { .. } => (files, true),
            Input::Raw { .. } => (files, false),
        };
        let mut whole = StageOut::collecting();
        let failed = self.each_file(command, files, input, |evaluator, file, input| {
            let before = whole.collected();
            let parsed = ParsedStream::Cat(&[]);
            if let Err(failure) =
                evaluator.run_operand(command, Some(file), parsed, input, &mut whole)
            {
                whole.roll_back(before);
                return Err(failure);
            }
            if separate {
                let (_, mut target) = WriteTarget::split(evaluator);
                // Adjacent JSON numbers in different files would otherwise become one number.
                whole.write(&mut target, b"\n")?;
            }
            Ok(ControlFlow::Continue(()))
        })?;
        let documents = whole.into_collected();
        if let Some(status) = failed
            && documents.is_empty()
        {
            return Ok(status);
        }
        let reader = PipeReader::from_bytes(documents, None, telemetry::stage_read);
        let mut budget = self.budget.fork();
        let (_, mut target) = WriteTarget::split(self);
        ParsedStream::Jq(options).run(
            builtins::awk::StageReader::Ready(reader),
            &mut budget,
            &mut |bytes| output.write(&mut target, bytes),
        )?;
        Ok(status_of(failed))
    }

    // Bytes a capture is still holding would be blamed on the next file.
    pub(super) fn run_one_of(
        &mut self,
        command: &str,
        file: &str,
        parsed: ParsedStream<'_>,
        input: StageInput,
        output: &mut StageOut,
    ) -> Result<ExitCode, CommandFailure> {
        let ran = self.run_operand(command, Some(file), parsed, input, output);
        let ended = output.end_file();
        let status = ran?;
        ended.map(|()| status)
    }

    pub(super) fn each_file<S: AsRef<str>>(
        &mut self,
        command: &str,
        files: &[S],
        input: StageInput,
        mut read: impl FnMut(&mut Self, &str, StageInput) -> Result<ControlFlow<()>, CommandFailure>,
    ) -> Result<Option<ExitCode>, CommandFailure> {
        let several = files.len() > 1;
        let mut input = files
            .iter()
            .any(|file| file.as_ref() == "-")
            .then_some(input);
        let mut first_failure = None;
        for file in files {
            let file = file.as_ref();
            let stage = match file {
                "-" => input.take(),
                _ => None,
            }
            .unwrap_or_else(|| StageInput::Piped(PipeReader::default()));
            let flow = match read(self, file, stage) {
                Ok(flow) => flow,
                Err(failure) => {
                    let failure = if several {
                        failure.naming(command, file)
                    } else {
                        failure
                    };
                    let status = self.absorb(failure).map_err(CommandFailure::Fatal)?;
                    first_failure.get_or_insert(status);
                    ControlFlow::Continue(())
                }
            };
            if flow.is_break() || self.reader_gone {
                break;
            }
        }
        Ok(first_failure)
    }
}

pub(super) fn status_of(failed: Option<ExitCode>) -> ExitCode {
    failed.unwrap_or(ExitCode::SUCCESS)
}
