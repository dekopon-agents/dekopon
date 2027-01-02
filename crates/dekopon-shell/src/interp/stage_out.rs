use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OutputMode {
    Value,
    Copy,
    Named,
    Lines,
    Awk,
    Base64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Destination {
    Discard,
    Diagnostics,
    Buffer(String, Stream),
    Pipe,
    Capture,
    Terminal,
}

pub(crate) enum JobDestinations {
    Combined(Destination),
    Separate {
        stdout: Destination,
        stderr: Destination,
    },
}

impl JobDestinations {
    pub(super) fn routing(&self) -> JobRouting {
        match self {
            Self::Combined(_) => JobRouting::Combined,
            Self::Separate { .. } => JobRouting::Separate,
        }
    }

    pub(super) fn writes_pipe(&self) -> bool {
        match self {
            Self::Combined(output) => *output == Destination::Pipe,
            Self::Separate { stdout, stderr } => {
                *stdout == Destination::Pipe || *stderr == Destination::Pipe
            }
        }
    }

    pub(super) fn each_mut(&mut self, mut visit: impl FnMut(&mut Destination)) {
        match self {
            Self::Combined(output) => visit(output),
            Self::Separate { stdout, stderr } => {
                visit(stdout);
                visit(stderr);
            }
        }
    }

    pub(super) fn deliver(
        self,
        evaluator: &mut Evaluator<'_>,
        id: JobId,
        result: &Arc<crate::JobResult>,
    ) -> Result<(), FatalError> {
        use crate::job::Channels;
        match self {
            Self::Combined(output) => StageOut::at(output).wait_output(evaluator, id, result),
            Self::Separate { stdout, stderr } => {
                let out = StageOut::at(stdout);
                let err = StageOut::at(stderr);
                match &result.output.channels {
                    Channels::Stdout => out.wait_output(evaluator, id, result),
                    Channels::Combined => {
                        err.wait_stream(evaluator, id, &result.output, OutputStream::Stderr)
                    }
                    Channels::Separate { stdout, stderr } => {
                        out.wait_stream(evaluator, id, stdout, OutputStream::Stdout)?;
                        err.wait_stream(evaluator, id, stderr, OutputStream::Stderr)
                    }
                }
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct StageOut {
    destination: Destination,
    mode: OutputMode,
    deferred: bool,
    bytes: Vec<u8>,
    pending: Vec<u8>,
    truncated: bool,
}

pub(super) struct WriteTarget<'a> {
    budget: &'a Budget,
    limits: &'a Limits,
    output: &'a mut OutputBuffer,
    stderr_capture: &'a mut Vec<StderrCapture>,
    stdout: &'a mut Option<PipeWriter<StageObservation>>,
    reader_gone: &'a mut bool,
    captures: &'a mut Vec<Substitution>,
    buffers: &'a mut Arc<BTreeMap<String, CapturedBytes>>,
    written: &'a mut WrittenFiles,
}

impl<'a> WriteTarget<'a> {
    pub(super) fn split(
        evaluator: &'a mut Evaluator<'_>,
    ) -> (&'a mut Vec<PipeReader<StageObservation>>, Self) {
        (
            &mut evaluator.stdin,
            Self {
                budget: &evaluator.budget,
                limits: &evaluator.limits,
                output: &mut evaluator.output,
                stderr_capture: &mut evaluator.stderr_capture,
                stdout: &mut evaluator.stdout,
                reader_gone: &mut evaluator.reader_gone,
                captures: &mut evaluator.captures,
                buffers: &mut evaluator.buffers,
                written: &mut evaluator.jobs.written,
            },
        )
    }

    fn append_buffer(&mut self, name: &str, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        Arc::make_mut(self.buffers)
            .entry(name.to_owned())
            .or_default()
            .append(bytes, Omitted::default());
        self.written.mark_command(name, Change::Appended);
    }
}

impl Destination {
    pub(super) fn for_job(evaluator: &Evaluator<'_>, sink: &Sink) -> Self {
        let destination = Self::resolve(evaluator, sink, OutputMode::Value);
        match destination {
            Self::Diagnostics => evaluator.stderr_capture.last().map_or_else(
                || match evaluator.jobs.routing {
                    JobRouting::Combined => Self::Terminal,
                    JobRouting::Separate => Self::Diagnostics,
                },
                |capture| capture.destination.clone(),
            ),
            Self::Discard | Self::Buffer(..) | Self::Pipe | Self::Capture | Self::Terminal => {
                destination
            }
        }
    }

    pub(super) fn reaches_a_pipe(&self) -> bool {
        match self {
            Self::Pipe | Self::Diagnostics => true,
            Self::Discard | Self::Buffer(..) | Self::Capture | Self::Terminal => false,
        }
    }

    pub(super) fn close_pipe(&mut self) {
        if let Self::Pipe = self {
            *self = Self::Discard;
        }
    }

    pub(super) fn resolve(evaluator: &Evaluator<'_>, sink: &Sink, mode: OutputMode) -> Self {
        let active = evaluator.active_buffer_name();
        let discarded = evaluator.output_discarded();
        let diagnostics = evaluator.diagnostics_redirected();
        match sink {
            Sink::Discard => Destination::Discard,
            Sink::Diagnostics => Destination::Diagnostics,
            Sink::Buffer { name, .. } => Destination::Buffer(name.clone(), Stream::Stdout),
            Sink::Value => {
                let buffer_first = match mode {
                    OutputMode::Copy | OutputMode::Named => true,
                    OutputMode::Value
                    | OutputMode::Lines
                    | OutputMode::Awk
                    | OutputMode::Base64 => false,
                };
                if discarded && !(buffer_first && active.is_some()) {
                    Destination::Discard
                } else if let Some(name) = active {
                    Destination::Buffer(name.to_owned(), Stream::Stdout)
                } else if diagnostics {
                    Destination::Diagnostics
                } else if !evaluator.captures.is_empty() {
                    Destination::Capture
                } else if evaluator.stdout.is_some() && !evaluator.stdout_redirected {
                    Destination::Pipe
                } else {
                    Destination::Terminal
                }
            }
        }
    }
}

impl StageOut {
    pub(super) fn new(evaluator: &Evaluator<'_>, sink: &Sink, mode: OutputMode) -> Self {
        let destination = Destination::resolve(evaluator, sink, mode);
        let explicit = match sink {
            Sink::Diagnostics | Sink::Buffer { .. } => true,
            Sink::Discard | Sink::Value => false,
        };
        let deferred = match mode {
            OutputMode::Lines if *sink == Sink::Diagnostics => {
                match evaluator.stderr_capture.last().map(|c| &c.destination) {
                    Some(Destination::Buffer(..)) => false,
                    Some(destination) if destination.reaches_a_pipe() => false,
                    Some(_) | None => evaluator.shared_stderr().is_none(),
                }
            }
            OutputMode::Lines => {
                if let Sink::Buffer { name, .. } = sink
                    && let Some(capture) = evaluator.shared_stderr()
                    && let Destination::Buffer(target, _) = &capture.destination
                {
                    name != target
                } else {
                    explicit
                }
            }
            OutputMode::Base64 => {
                explicit
                    || match destination {
                        Destination::Capture => true,
                        Destination::Discard
                        | Destination::Diagnostics
                        | Destination::Buffer(..)
                        | Destination::Pipe
                        | Destination::Terminal => false,
                    }
            }
            OutputMode::Value | OutputMode::Copy | OutputMode::Named | OutputMode::Awk => false,
        };
        Self::with_destination(destination, mode, deferred)
    }

    fn with_destination(destination: Destination, mode: OutputMode, deferred: bool) -> Self {
        Self {
            destination,
            mode,
            deferred,
            bytes: Vec::new(),
            pending: Vec::new(),
            truncated: false,
        }
    }

    pub(super) fn collecting() -> Self {
        Self::with_destination(Destination::Capture, OutputMode::Lines, true)
    }

    pub(super) fn into_collected(self) -> Vec<u8> {
        self.bytes
    }

    pub(super) fn collected(&self) -> usize {
        self.bytes.len()
    }

    pub(super) fn roll_back(&mut self, collected: usize) {
        self.bytes.truncate(collected);
        self.bytes.shrink_to_fit();
    }

    pub(super) fn end_file(&mut self) -> Result<(), CommandFailure> {
        match self.destination {
            Destination::Capture if !self.pending.is_empty() => {
                self.pending.clear();
                Err(invalid_utf8())
            }
            Destination::Capture
            | Destination::Discard
            | Destination::Diagnostics
            | Destination::Buffer(..)
            | Destination::Pipe
            | Destination::Terminal => Ok(()),
        }
    }

    pub(super) fn at(destination: Destination) -> Self {
        Self::with_destination(destination, OutputMode::Value, false)
    }

    fn terminal(&self) -> bool {
        match self.destination {
            Destination::Terminal => true,
            Destination::Pipe
            | Destination::Buffer(..)
            | Destination::Capture
            | Destination::Discard
            | Destination::Diagnostics => false,
        }
    }

    fn fits_job(
        &self,
        text: &str,
        output: &OutputBuffer,
        strategy: Option<&dekopon_core::tool_output::Strategy>,
    ) -> bool {
        if self.terminal() {
            output.fits_job(text)
        } else if let Some(strategy) = strategy {
            let mut total = crate::window::Counts::default();
            total.push(text.as_bytes());
            total.bound(&strategy.budget).is_none()
        } else {
            true
        }
    }

    pub(super) fn wait_output(
        &self,
        evaluator: &mut Evaluator<'_>,
        id: JobId,
        result: &Arc<crate::JobResult>,
    ) -> Result<(), FatalError> {
        if self.terminal()
            && let Some(bytes) = evaluator.output.reserve_preview(id, result)
        {
            telemetry::stage_write(bytes, true, &None);
            return Ok(());
        }
        self.wait_stream(evaluator, id, &result.output, OutputStream::Stdout)
    }

    fn wait_stream(
        &self,
        evaluator: &mut Evaluator<'_>,
        id: JobId,
        job: &crate::JobOutput,
        stream: OutputStream,
    ) -> Result<(), FatalError> {
        if let Destination::Buffer(name, _) = &self.destination
            && evaluator.jobs.last_command_outranks_output(name, id)
        {
            return Ok(());
        }
        let strategy = evaluator.budget.strategy().map(Arc::as_ref);
        let (mut text, shown) = match job.fit_for(Some(id), |text| {
            self.fits_job(text, &evaluator.output, strategy)
        }) {
            Ok((text, _)) => (text, Some(job)),
            Err(error) => {
                if self.terminal() {
                    evaluator.output.fit_job_metadata(error.minimum.len());
                }
                (error.minimum, job.receipt.spool().map(|_| job))
            }
        };
        if let Some(job) = shown
            && !self.terminal()
            && self.destination != Destination::Discard
            && !text.is_empty()
        {
            evaluator
                .output
                .streamed(id, job, crate::limits::Placement::Redirected);
        }
        let diagnostics = match self.destination {
            Destination::Buffer(_, Stream::Stderr) | Destination::Diagnostics => true,
            Destination::Pipe | Destination::Terminal => stream == OutputStream::Stderr,
            Destination::Buffer(_, Stream::Stdout | Stream::Both)
            | Destination::Discard
            | Destination::Capture => false,
        };
        if diagnostics
            && let Some(capture) = evaluator
                .stderr_capture
                .iter_mut()
                .rev()
                .find(|capture| capture.destination == self.destination)
        {
            capture.push_bytes(text.as_bytes());
            if let Destination::Buffer(name, _) = &self.destination {
                evaluator.flush_buffer_diagnostics(name);
            }
            return Ok(());
        }
        if self.destination == Destination::Diagnostics {
            evaluator
                .output
                .write(OutputStream::Stderr, text.as_bytes());
            return Ok(());
        }
        if !text.is_empty() {
            if let Destination::Buffer(name, Stream::Stdout) = &self.destination {
                evaluator.flush_buffer_diagnostics(name);
            }
            let unterminated = !text.ends_with('\n');
            if !unterminated {
                text.pop();
            }
            let mut result = CommandResult::value(Value::String(text));
            result.suppress_newline = unterminated;
            if let Destination::Capture = self.destination {
                if let Some(capture) = evaluator.captures.iter_mut().find(|c| c.jobs.contains(&id))
                {
                    capture.values.push(result);
                }
            } else {
                self.value(evaluator, result)?;
                if let Some(job) = shown
                    && self.terminal()
                {
                    evaluator
                        .output
                        .streamed(id, job, crate::limits::Placement::Terminal);
                }
            }
        }
        Ok(())
    }

    pub(super) fn fit_job_result(
        &self,
        value: &mut Value,
        output: &mut OutputBuffer,
        job: &crate::JobOutput,
        strategy: Option<&dekopon_core::tool_output::Strategy>,
    ) {
        let fitted = job.fit(|text| {
            value["output"] = Value::String(text.into());
            let mut line = display(value);
            line.push('\n');
            self.fits_job(&line, output, strategy)
        });
        match fitted {
            Ok((text, cut)) => {
                value["output"] = Value::String(text);
                value["truncated"] = Value::Bool(cut);
            }
            Err(error) => {
                value["output"] = Value::String(error.minimum);
                value["truncated"] = Value::Bool(true);
                if self.terminal() {
                    output.fit_job_metadata(display(value).len() + 1);
                }
            }
        }
    }

    fn capture_value(evaluator: &mut Evaluator<'_>, result: CommandResult) {
        if let Some(capture) = evaluator.captures.last_mut() {
            capture.values.push(result);
        }
    }

    pub(super) fn value(
        &self,
        evaluator: &mut Evaluator<'_>,
        result: CommandResult,
    ) -> Result<(), FatalError> {
        match &self.destination {
            Destination::Discard => {}
            Destination::Diagnostics | Destination::Buffer(..) => {
                let mut prefix = match result.value {
                    Value::String(text) => text.into_bytes(),
                    value @ (Value::Null
                    | Value::Bool(_)
                    | Value::Number(_)
                    | Value::Array(_)
                    | Value::Object(_)) => display(&value).into_bytes(),
                };
                if !result.suppress_newline {
                    prefix.push(b'\n');
                }
                self.merged(
                    evaluator,
                    CapturedBytes {
                        prefix,
                        omitted: Omitted::default(),
                    },
                )?;
            }
            Destination::Capture => Self::capture_value(evaluator, result),
            Destination::Pipe => {
                if let Some(stdout) = evaluator.stdout.as_mut() {
                    let written = match write_display(stdout, &result.value) {
                        WriteOutcome::Accepted if !result.suppress_newline => stdout.write(b"\n"),
                        written @ (WriteOutcome::Accepted | WriteOutcome::ReaderGone) => written,
                    };
                    evaluator.reader_gone |= written == WriteOutcome::ReaderGone;
                }
            }
            Destination::Terminal => {
                let text = display(&result.value);
                telemetry::stage_write(
                    text.len() + usize::from(!result.suppress_newline),
                    true,
                    &None,
                );
                if result.suppress_newline {
                    evaluator.output.push_fragment(&text);
                } else {
                    evaluator.output.push_block(&text);
                }
            }
        }
        Ok(())
    }

    fn check_input(&self, bytes: &CapturedBytes) -> Result<(), FatalError> {
        match self.destination {
            Destination::Pipe | Destination::Capture => bytes.require_complete(),
            Destination::Discard
            | Destination::Diagnostics
            | Destination::Buffer(..)
            | Destination::Terminal => Ok(()),
        }
    }

    pub(super) fn merged(
        &self,
        evaluator: &mut Evaluator<'_>,
        bytes: CapturedBytes,
    ) -> Result<(), FatalError> {
        self.check_input(&bytes)?;
        match &self.destination {
            Destination::Discard => {}
            Destination::Diagnostics => {
                bytes.write(&mut evaluator.stderr_capture, &mut evaluator.output)
            }
            Destination::Buffer(name, _) => evaluator.append_buffer(name, bytes),
            Destination::Terminal => {
                telemetry::stage_write(bytes.prefix.len(), true, &None);
                bytes.write_to(&mut evaluator.output, OutputStream::Stdout);
            }
            Destination::Pipe => {
                if let Some(stdout) = evaluator.stdout.as_mut() {
                    evaluator.reader_gone |=
                        stdout.write(&bytes.prefix) == WriteOutcome::ReaderGone;
                }
            }
            Destination::Capture => {
                let mut prefix = bytes.prefix;
                let terminated = prefix.last() == Some(&b'\n');
                if terminated {
                    prefix.pop();
                }
                let text = String::from_utf8(prefix)
                    .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned());
                let mut result = CommandResult::value(Value::String(text));
                result.suppress_newline = !terminated;
                Self::capture_value(evaluator, result);
            }
        }
        Ok(())
    }

    pub(super) fn write(
        &mut self,
        evaluator: &mut WriteTarget<'_>,
        bytes: &[u8],
    ) -> Result<bool, CommandFailure> {
        if self.mode == OutputMode::Awk
            && let Destination::Diagnostics = self.destination
        {
            self.pending.extend_from_slice(bytes);
            let complete = lossy_complete_prefix(&self.pending);
            push_diagnostic_bytes(
                &self.pending[..complete],
                evaluator.stderr_capture,
                evaluator.output,
            );
            self.pending.drain(..complete);
            return Ok(true);
        }
        match &self.destination {
            Destination::Discard => return Ok(true),
            Destination::Buffer(name, _) if !self.deferred => {
                evaluator.append_buffer(name, bytes);
                return Ok(true);
            }
            Destination::Diagnostics if !self.deferred => {
                if self.mode == OutputMode::Copy && evaluator.budget.capture_limit().is_none() {
                    let room = evaluator
                        .limits
                        .max_output_bytes
                        .saturating_sub(self.pending.len());
                    let take = bytes.len().min(room);
                    self.truncated |= bytes.len() > take;
                    self.pending.extend_from_slice(&bytes[..take]);
                } else {
                    push_diagnostic_bytes(bytes, evaluator.stderr_capture, evaluator.output);
                }
                return Ok(true);
            }
            Destination::Pipe => {
                if let Some(writer) = evaluator.stdout.as_mut()
                    && writer.write(bytes) == WriteOutcome::ReaderGone
                {
                    *evaluator.reader_gone = true;
                    return Ok(false);
                }
                return Ok(true);
            }
            Destination::Buffer(..)
            | Destination::Diagnostics
            | Destination::Capture
            | Destination::Terminal => {}
        }
        if self.deferred {
            self.bytes.extend_from_slice(bytes);
            return Ok(true);
        }
        let captured = match self.destination {
            Destination::Capture => true,
            Destination::Terminal => false,
            Destination::Discard
            | Destination::Diagnostics
            | Destination::Buffer(..)
            | Destination::Pipe => return Ok(true),
        };
        match self.mode {
            OutputMode::Lines | OutputMode::Awk => {
                telemetry::stage_terminal_write(bytes.len(), !captured)
            }
            OutputMode::Copy | OutputMode::Base64 => {
                telemetry::stage_write(bytes.len(), true, &None)
            }
            OutputMode::Value | OutputMode::Named => {}
        }
        self.pending.extend_from_slice(bytes);
        let complete =
            if (self.mode == OutputMode::Lines || self.mode == OutputMode::Awk) && captured {
                match std::str::from_utf8(&self.pending) {
                    Ok(text) => text.len(),
                    Err(error) if error.error_len().is_none() => error.valid_up_to(),
                    Err(_invalid_utf8) => return Err(invalid_utf8()),
                }
            } else {
                lossy_complete_prefix(&self.pending)
            };
        if captured && complete > 0 {
            let text = std::str::from_utf8(&self.pending[..complete])
                .map_err(|_invalid_utf8| invalid_utf8())?;
            let result = CommandResult::value(Value::String(text.to_owned())).without_newline();
            if let Some(capture) = evaluator.captures.last_mut() {
                capture.values.push(result);
            }
        } else if !captured {
            evaluator.output.capture(&self.pending[..complete]);
        }
        self.pending.drain(..complete);
        Ok(true)
    }

    pub(super) fn flush_diagnostics(&mut self, evaluator: &mut Evaluator<'_>) {
        if self.mode == OutputMode::Awk
            && let Destination::Diagnostics = self.destination
        {
            push_diagnostic_bytes(
                &self.pending,
                &mut evaluator.stderr_capture,
                &mut evaluator.output,
            );
            self.pending.clear();
        }
    }

    pub(super) fn named(
        &mut self,
        evaluator: &mut Evaluator<'_>,
        name: &str,
        sink: &Sink,
    ) -> Result<bool, CommandFailure> {
        check_buffer_operand("cat", name)?;
        if name == DEV_NULL {
            return Ok(true);
        }
        let Some(buffer) = evaluator.buffers.get(name) else {
            return evaluator.cat_file(name, sink);
        };
        self.check_input(buffer).map_err(CommandFailure::Fatal)?;
        let bytes = &buffer.prefix;
        match &self.destination {
            Destination::Discard => {}
            Destination::Buffer(destination, _) => evaluator.append_named_buffer(name, destination),
            Destination::Diagnostics => {
                buffer.write(&mut evaluator.stderr_capture, &mut evaluator.output)
            }
            Destination::Pipe => {
                if let Some(writer) = evaluator.stdout.as_mut()
                    && writer.write(bytes) == WriteOutcome::ReaderGone
                {
                    evaluator.reader_gone = true;
                    return Ok(false);
                }
            }
            Destination::Capture => {
                let text = std::str::from_utf8(bytes).map_err(|_invalid_utf8| invalid_utf8())?;
                let result = CommandResult::value(Value::String(text.to_owned())).without_newline();
                Self::capture_value(evaluator, result);
            }
            Destination::Terminal => buffer.write_to(&mut evaluator.output, OutputStream::Stdout),
        }
        Ok(true)
    }

    pub(super) fn finish(
        self,
        evaluator: &mut Evaluator<'_>,
        status: ExitCode,
    ) -> Result<CommandResult, CommandFailure> {
        if self.mode == OutputMode::Copy {
            match self.destination {
                Destination::Diagnostics => {
                    if let Some(capture) = evaluator.stderr_capture.last_mut() {
                        capture.push_bytes(&self.pending);
                        if self.truncated {
                            capture.truncate();
                        }
                    } else {
                        evaluator.output.write(OutputStream::Stderr, &self.pending);
                        if self.truncated {
                            evaluator
                                .output
                                .diagnostic("... redirected diagnostics truncated ...");
                        }
                    }
                    return Ok(CommandResult::status(status));
                }
                Destination::Buffer(..) => return Ok(CommandResult::status(status)),
                Destination::Discard
                | Destination::Pipe
                | Destination::Capture
                | Destination::Terminal => {}
            }
        }
        if !self.pending.is_empty()
            && (self.mode != OutputMode::Lines || status == ExitCode::SUCCESS)
        {
            match self.destination {
                Destination::Capture => return Err(invalid_utf8()),
                Destination::Terminal => evaluator.output.capture(&self.pending),
                Destination::Discard
                | Destination::Diagnostics
                | Destination::Buffer(..)
                | Destination::Pipe => {}
            }
        }
        if self.mode == OutputMode::Copy {
            return Ok(CommandResult::status(status).without_newline());
        }
        if self.bytes.is_empty() || (self.mode == OutputMode::Base64 && status != ExitCode::SUCCESS)
        {
            return Ok(CommandResult::status(status));
        }
        match &self.destination {
            Destination::Buffer(name, _) => {
                let bytes = CapturedBytes {
                    prefix: self.bytes,
                    omitted: Omitted::default(),
                };
                evaluator.append_buffer(name, bytes);
                Ok(CommandResult::status(status))
            }
            Destination::Diagnostics | Destination::Capture => {
                let text = String::from_utf8(self.bytes).map_err(|_invalid_utf8| {
                    if self.mode == OutputMode::Lines {
                        CommandFailure::Fatal(FatalError::Unsupported(
                            "standard input is not valid UTF-8 text".to_owned(),
                        ))
                    } else {
                        invalid_utf8()
                    }
                })?;
                Ok(CommandResult {
                    value: Value::String(text),
                    suppress_newline: true,
                    ..CommandResult::status(status)
                })
            }
            Destination::Discard | Destination::Pipe | Destination::Terminal => {
                Ok(CommandResult::status(status))
            }
        }
    }
}

fn invalid_utf8() -> CommandFailure {
    CommandFailure::failed("standard input is not valid UTF-8 text")
}
