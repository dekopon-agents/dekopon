use super::*;

// What `bash FILE` starts without and gives back; files and output stay with the script around it.
struct Shell {
    globals: Arc<BTreeMap<String, Binding>>,
    frames: Vec<Frame>,
    functions: BTreeMap<String, Function>,
    function_names: BTreeSet<String>,
    options: ShellOptions,
    testing_status: u32,
    loop_depth: u32,
    last_status: ExitCode,
    last_job: Option<JobId>,
    targets: BTreeMap<JobId, Started>,
}

impl Shell {
    fn clean() -> Self {
        Self {
            globals: first_globals(None),
            frames: Vec::new(),
            functions: BTreeMap::new(),
            function_names: BTreeSet::new(),
            options: ShellOptions::default(),
            testing_status: 0,
            loop_depth: 0,
            last_status: ExitCode::SUCCESS,
            last_job: None,
            targets: BTreeMap::new(),
        }
    }

    fn exchange(&mut self, evaluator: &mut Evaluator<'_>) {
        use std::mem::swap;
        swap(&mut self.globals, &mut evaluator.globals);
        swap(&mut self.frames, &mut evaluator.frames);
        swap(&mut self.functions, &mut evaluator.functions);
        swap(&mut self.function_names, &mut evaluator.function_names);
        swap(&mut self.options, &mut evaluator.options);
        swap(&mut self.testing_status, &mut evaluator.testing_status);
        swap(&mut self.loop_depth, &mut evaluator.loop_depth);
        swap(&mut self.last_status, &mut evaluator.last_status);
        swap(&mut self.last_job, &mut evaluator.jobs.last);
        swap(&mut self.targets, &mut evaluator.jobs.targets);
    }
}

fn refused_flag(command: &str, flag: &str, rest: &[String]) -> CommandFailure {
    let letters = match flag.strip_prefix("--") {
        Some(_) => "",
        None => flag.trim_start_matches('-'),
    };
    let named = match rest.first().map(String::as_str) {
        Some(name @ ("errexit" | "nounset" | "pipefail")) if letters.contains('o') => Some(name),
        Some(_) | None => None,
    };
    let options: String = letters
        .chars()
        .filter(|letter| matches!(letter, 'e' | 'u') || *letter == 'o' && named.is_some())
        .collect();
    let mut advice = Vec::new();
    if letters.contains('c') {
        advice.push(format!(
            "write the commands here, or save them and run `{command} FILE`"
        ));
    } else {
        if letters.contains(['x', 'v']) {
            advice.push("there is no trace, so print what you need with `echo`".to_owned());
        }
        if !options.is_empty() {
            let name = named.map_or_else(String::new, |name| format!(" {name}"));
            advice.push(format!("put `set -{options}{name}` in the file"));
        }
    }
    if advice.is_empty() {
        advice.push(format!("write `{command} FILE [ARG]...`"));
    }
    CommandFailure::usage(format!(
        "{command}: `{flag}` is not supported: {}",
        advice.join("; ")
    ))
}

fn bash_file<'a>(
    command: &str,
    arguments: &'a [String],
) -> Result<(&'a str, &'a [String]), CommandFailure> {
    match arguments.split_first() {
        None => Err(CommandFailure::usage(format!(
            "{command}: no file is named, and a script can't be piped in; save it first: `CMD > NAME`, or `CMD | fs put NAME` to keep it, then `{command} NAME`"
        ))),
        Some((flag, rest)) if flag.starts_with('-') => Err(refused_flag(command, flag, rest)),
        Some((file, rest)) => Ok((file, rest)),
    }
}

fn sourced_file<'a>(
    command: &str,
    arguments: &'a [String],
) -> Result<(&'a str, &'a [String]), CommandFailure> {
    match arguments.split_first() {
        Some((file, rest)) if !file.starts_with('-') => Ok((file, rest)),
        Some((flag, _)) => Err(CommandFailure::usage(format!(
            "{command}: `{flag}` is not supported: write `{command} FILE [ARG]...`"
        ))),
        None => Err(CommandFailure::usage(format!(
            "{command}: no file is named: write `{command} FILE [ARG]...`"
        ))),
    }
}

impl Evaluator<'_> {
    pub(super) fn run_bash(
        &mut self,
        command: &str,
        arguments: &[String],
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let read = bash_file(command, arguments)
            .and_then(|(file, rest)| Ok((file, rest, self.saved_script(command, file)?)));
        let (file, rest, script) = match read {
            Ok(read) => read,
            Err(failure) => return self.failed(failure),
        };
        let frame = Frame {
            kind: FrameKind::Program {
                name: file.to_owned(),
            },
            positional: Some(positional(rest)),
            ..Frame::default()
        };
        let mut shell = Shell::clean();
        shell.exchange(self);
        let flow = self.run_called(frame, (&script, &script.program), input, stdout_sink);
        shell.exchange(self);
        self.jobs.targets.append(&mut shell.targets);
        let status = match flow {
            Ok(Flow::Return(status) | Flow::Exit(status)) => status,
            Ok(Flow::Normal | Flow::Break(_) | Flow::Continue(_)) => shell.last_status,
            // Bash runs the file in a process of its own, so the file's error ends no more than that.
            Err(error) if error.is_the_scripts_own() => {
                self.write_line(&fatal_message(&error));
                telemetry::fatal_exit_code(&error)
            }
            Err(error) => return Err(error),
        };
        Ok(Executed::Result(CommandResult::status(status)))
    }

    pub(super) fn run_source(
        &mut self,
        command: &str,
        arguments: &[String],
        input: StageInput,
        stdout_sink: &Sink,
    ) -> Result<Executed, FatalError> {
        let read = sourced_file(command, arguments)
            .and_then(|(file, rest)| Ok((rest, self.saved_script(command, file)?)));
        let (rest, script) = match read {
            Ok(read) => read,
            Err(failure) => return self.failed(failure),
        };
        if script.program.statements.is_empty() {
            return Ok(Executed::Result(CommandResult::status(ExitCode::SUCCESS)));
        }
        let frame = Frame {
            kind: FrameKind::Sourced,
            positional: (!rest.is_empty()).then(|| positional(rest)),
            ..Frame::default()
        };
        let flow = self.run_called(frame, (&script, &script.program), input, stdout_sink)?;
        Ok(match flow {
            Flow::Normal => Executed::Result(CommandResult::status(self.last_status)),
            Flow::Return(status) => Executed::Result(CommandResult::status(status)),
            Flow::Exit(_) | Flow::Break(_) | Flow::Continue(_) => Executed::Flow(flow),
        })
    }

    fn saved_script(&mut self, command: &str, file: &str) -> Result<Arc<Script>, CommandFailure> {
        // The shared refusal of an attachment says to pipe it in, which a script can't be.
        if dekopon_core::AssetNumber::parse(file).is_some() {
            return Err(CommandFailure::failed(format!(
                "{command}: {file} is an attachment; save it first: `asset cat {file} > NAME`, then `{command} NAME`"
            )));
        }
        let mut whole = StageOut::collecting();
        let copy = ParsedStream::Cat(&[]);
        self.run_operand(command, Some(file), copy, StageInput::Inherited, &mut whole)?;
        let text = String::from_utf8(whole.into_collected()).map_err(|error| {
            CommandFailure::failed(format!(
                "{command}: {file}: this file isn't text: {}",
                error.utf8_error()
            ))
        })?;
        Script::parse(&text).map(Arc::new).map_err(|error| {
            CommandFailure::usage(format!("{command}: {file}: syntax error: {error}"))
        })
    }
}
