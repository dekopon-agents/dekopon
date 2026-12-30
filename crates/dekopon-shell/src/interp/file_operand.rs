use std::cell::LazyCell;

use super::*;

const WORD: &str = "fs";
const READ: &str = "fs.read";
const WRITE: &str = "fs.write";
pub(super) const READER_GONE: u8 = 141;
const SEARCH_WORD: &str = "rg";
const UNEXPANDED: &str = "file names aren't expanded here";
const DIRECTORY_SEARCH: &str =
    "file names aren't expanded here; `rg PATTERN DIR` searches a directory";
const NEW_NAME: &str = "a name that isn't in the workspace starts empty";
const FILE_EDIT: &str = "use fs edit FILE --old TEXT --new TEXT";

pub(crate) fn reads_workspace(invoker: &dyn CapabilityInvoker) -> bool {
    invoker.has_command_word(WORD) && invoker.is_granted(READ)
}

enum FileRead {
    Read(ExitCode),
    Absent(CommandFailure),
}

// `fs` would take a leading dash for an option.
fn redirect_path(name: &str) -> Cow<'_, str> {
    if name.starts_with('-') {
        Cow::Owned(format!("./{name}"))
    } else {
        Cow::Borrowed(name)
    }
}

impl Evaluator<'_> {
    pub(super) fn cat_file(&mut self, path: &str, sink: &Sink) -> Result<bool, CommandFailure> {
        if path == "-" {
            return Err(CommandFailure::failed(
                "cat: -: no such buffer; buffers exist only after `> -` in this script",
            ));
        }
        let mut output = StageOut::new(self, sink, OutputMode::Copy);
        let read = self.run_on_file("cat", path, ParsedStream::Cat(&[]), &mut output);
        let finished = output.finish(self, ExitCode::SUCCESS);
        read?;
        finished?;
        Ok(!self.reader_gone)
    }

    pub(super) fn directory_search(&self) -> Option<&'static str> {
        self.invoker
            .has_command_word(SEARCH_WORD)
            .then_some(DIRECTORY_SEARCH)
    }

    pub(super) fn file_edit(&self) -> Option<&'static str> {
        (self.invoker.has_command_word(WORD) && self.invoker.is_granted(WRITE)).then_some(FILE_EDIT)
    }

    fn unexpanded(&self, path: &str) -> Option<&'static str> {
        path.contains('*')
            .then(|| self.directory_search().unwrap_or(UNEXPANDED))
    }

    pub(super) fn run_on_file(
        &mut self,
        command: &str,
        path: &str,
        operation: ParsedStream<'_>,
        output: &mut StageOut,
    ) -> Result<ExitCode, CommandFailure> {
        match self.read_file(command, path, operation, output)? {
            FileRead::Read(status) => Ok(status),
            FileRead::Absent(failure) => Err(failure),
        }
    }

    pub(super) fn file_input(&mut self, name: &str) -> Result<StageInput, CommandFailure> {
        match self.named_input("cat", name)? {
            TextInput::Stream(input) => Ok(input),
            TextInput::File(path) => {
                let mut whole = StageOut::collecting();
                self.run_on_file(
                    "cat",
                    &redirect_path(path),
                    ParsedStream::Cat(&[]),
                    &mut whole,
                )?;
                Ok(StageInput::bytes(whole.into_collected()))
            }
        }
    }

    pub(super) fn file_to_append(&mut self, name: &str) -> Result<CapturedBytes, CommandFailure> {
        let path = redirect_path(name);
        let command = format!("`>> {name}` did not run");
        let mut whole = StageOut::collecting();
        match self.read_file(&command, &path, ParsedStream::Cat(&[]), &mut whole) {
            Ok(FileRead::Read(_)) => Ok(CapturedBytes {
                prefix: whole.into_collected(),
                omitted: Omitted::default(),
            }),
            Ok(FileRead::Absent(_)) => Ok(CapturedBytes::default()),
            Err(CommandFailure::Status { message, status }) => Err(CommandFailure::Status {
                message: pointed(message, Some(NEW_NAME)),
                status,
            }),
            Err(CommandFailure::Fatal(fatal)) => Err(CommandFailure::Fatal(fatal)),
        }
    }

    fn read_file(
        &mut self,
        command: &str,
        path: &str,
        operation: ParsedStream<'_>,
        output: &mut StageOut,
    ) -> Result<FileRead, CommandFailure> {
        let pointer = self.unexpanded(path);
        if !reads_workspace(self.invoker) {
            return Ok(FileRead::Absent(CommandFailure::failed(pointed(
                format!(
                    "{command}: {path}: no such buffer, nor a readable workspace file: this agent has no `{READ}`"
                ),
                pointer,
            ))));
        }
        self.budget.check_deadline()?;
        let mut arguments = vec!["cat".to_owned(), path.to_owned()];
        arguments.extend(operation.slice());
        let [permit] = self.budget.tree().shell_threads().reserve()?;
        let (stdout, provider_stdout) =
            crate::Streams::socket_pair().map_err(|error| unopened(WORD, &error))?;
        let reader = PipeReader::from_socket(stdout, None, telemetry::stage_read)
            .map_err(|error| unopened(WORD, &error))?;
        let ended = reader.ended();
        self.budget.charge_capability_call()?;

        self.counters.charge(CommandKind::ProviderCommand);
        let span = telemetry::command_span(
            WORD,
            CommandKind::ProviderCommand,
            arguments.len(),
            self.invoker.participant_handle(),
        );
        if !span.is_disabled() {
            telemetry::record_arguments(&span, &arguments);
        }
        let call = crate::RunCall {
            word: WORD.to_owned(),
            argv: arguments.into_iter().map(crate::Arg::Text).collect(),
        };
        let streams = crate::Streams {
            stdin: None,
            stdout: OwnedFd::from(provider_stdout),
        };
        let invoker = self.invoker;
        let call_budget = self.budget.fork();
        let dispatcher = tracing::dispatcher::get_default(Clone::clone);
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: this call, which joins the call thread before returning; bound: its ShellThreads permit"
        )]
        let outcome = thread::scope(|scope| {
            let call = match permit.spawn(scope, CALL_THREAD, || {
                tracing::dispatcher::with_default(&dispatcher, || {
                    span.in_scope(|| call_budget.run(invoker, call, streams))
                })
            }) {
                Ok(call) => call,
                Err(error) => {
                    self.budget.refund_capability_call();
                    dekopon_core::SpanOutcome::Failed.record(&span);
                    return Err(CommandFailure::failed(format!(
                        "{command}: {WORD}: failed: its call thread could not start: {error}"
                    )));
                }
            };
            let result = LazyCell::new(|| {
                call.join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            });
            let read = || result.as_ref().map_err(|&limit| limit);
            let mut budget = self.budget.fork();
            let (_, mut target) = WriteTarget::split(self);
            let outcome = operation.run(
                builtins::awk::StageReader::Ready(reader),
                &mut budget,
                &mut |bytes| {
                    // Output computed at the end of input, such as a count, is wrong if the read failed.
                    if ended.load(atomic::Ordering::Relaxed)
                        && let Some(failure) =
                            read_failure(command, (path, pointer), read()?, &ended)
                    {
                        return Err(failure);
                    }
                    output.write(&mut target, bytes)
                },
            );
            let result = read().inspect_err(|&limit| {
                let fatal = FatalError::Limit(limit);
                let status = telemetry::fatal_exit_code(&fatal);
                self.counters.record_status(status);
                span.record("shell.command.exit_code", status.get());
                telemetry::record_fatal(&span, &fatal);
            })?;
            let outcome = outcome.and_then(|status| {
                match read_failure(command, (path, pointer), result, &ended) {
                    Some(failure) => Err(failure),
                    None => Ok(status),
                }
            });

            let (capability, returned) = called(result);
            let status = ExitCode::from(returned);
            span.record("shell.command.exit_code", status.get());
            let stopped = match result {
                crate::RunResult::Uncertain(_) => self.budget.check_deadline().err(),
                crate::RunResult::Invoked { .. }
                | crate::RunResult::Returned(_)
                | crate::RunResult::NotRun(_) => None,
            };
            match stopped {
                Some(limit) => {
                    telemetry::record_fatal(&span, &FatalError::Limit(limit));
                }
                None => {
                    match returned {
                        CapabilityCallResult::Exited { stderr, .. } => {
                            telemetry::record_error(&span, status, stderr)
                        }
                        CapabilityCallResult::Denied { .. }
                        | CapabilityCallResult::Unanswered { .. }
                        | CapabilityCallResult::Failed { .. } => telemetry::record_error(
                            &span,
                            status,
                            &ended_call(capability, returned),
                        ),
                        CapabilityCallResult::Succeeded
                        | CapabilityCallResult::SucceededWithStderr(_)
                        | CapabilityCallResult::NotFound => {}
                    }
                    telemetry::record_exit(&span, status);
                }
            }
            self.counters.record_status(status);
            match result {
                crate::RunResult::Returned(_) | crate::RunResult::NotRun(_) => {
                    self.budget.refund_capability_call();
                }
                crate::RunResult::Invoked { .. } | crate::RunResult::Uncertain(_) => {}
            }
            if let CapabilityCallResult::SucceededWithStderr(stderr) = returned {
                for line in stderr.lines() {
                    self.write_line(line);
                }
                self.flush_shared_stderr().map_err(CommandFailure::Fatal)?;
            }
            match outcome {
                Ok(status) => Ok(FileRead::Read(status)),
                Err(failure @ CommandFailure::Status { .. }) if no_file(result) => {
                    Ok(FileRead::Absent(failure))
                }
                Err(failure) => Err(failure),
            }
        });
        self.budget.check_deadline()?;
        outcome
    }
}

fn called(result: &crate::RunResult) -> (&str, &CapabilityCallResult) {
    match result {
        crate::RunResult::Invoked {
            capability, result, ..
        } => (capability, result),
        crate::RunResult::Uncertain(result)
        | crate::RunResult::Returned(result)
        | crate::RunResult::NotRun(result) => (WORD, result),
    }
}

// Any other failure may hide a file whose text the script would lose.
fn no_file(result: &crate::RunResult) -> bool {
    match result {
        crate::RunResult::Invoked { result, .. } => match result {
            CapabilityCallResult::Denied { .. } => true,
            // A path in a message cut at the limit could pass for the code.
            CapabilityCallResult::Exited { stderr, .. } => {
                stderr.len() <= dekopon_core::MAX_FAILURE_MESSAGE_BYTES
                    && stderr.rsplit_once("': ").is_some_and(|(_, cause)| {
                        cause.trim_end().split(':').next() == Some("not-found")
                    })
            }
            CapabilityCallResult::Succeeded
            | CapabilityCallResult::SucceededWithStderr(_)
            | CapabilityCallResult::Unanswered { .. }
            | CapabilityCallResult::Failed { .. }
            | CapabilityCallResult::NotFound => false,
        },
        crate::RunResult::Returned(result) => match result {
            CapabilityCallResult::Denied { .. } | CapabilityCallResult::Exited { .. } => true,
            CapabilityCallResult::Succeeded
            | CapabilityCallResult::SucceededWithStderr(_)
            | CapabilityCallResult::Unanswered { .. }
            | CapabilityCallResult::Failed { .. }
            | CapabilityCallResult::NotFound => false,
        },
        crate::RunResult::NotRun(_) | crate::RunResult::Uncertain(_) => false,
    }
}

fn pointed(message: String, pointer: Option<&str>) -> String {
    match pointer {
        Some(pointer) => format!("{message}; {pointer}"),
        None => message,
    }
}

fn read_failure(
    command: &str,
    (path, pointer): (&str, Option<&str>),
    result: &crate::RunResult,
    ended: &AtomicBool,
) -> Option<CommandFailure> {
    let (capability, result) = called(result);
    let message = match result {
        CapabilityCallResult::Succeeded | CapabilityCallResult::SucceededWithStderr(_) => {
            return None;
        }
        // The command took what it needed and closed the pipe, as `head` does.
        CapabilityCallResult::Exited { status, .. }
            if status.get() == READER_GONE && !ended.load(atomic::Ordering::Relaxed) =>
        {
            return None;
        }
        CapabilityCallResult::Exited { status, stderr } => match stderr.trim_end() {
            "" => format!("{path}: `{WORD} cat` exited with status {status}"),
            stderr => stderr.to_owned(),
        },
        CapabilityCallResult::Denied { .. }
        | CapabilityCallResult::Unanswered { .. }
        | CapabilityCallResult::Failed { .. }
        | CapabilityCallResult::NotFound => ended_call(capability, result),
    };
    Some(CommandFailure::Status {
        message: pointed(format!("{command}: {message}"), pointer),
        status: ExitCode::from(result),
    })
}
