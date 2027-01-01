use std::{
    cell::RefCell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use dekopon_core::SpanOutcome;
use serde_json::Value;

static NEXT_PIPELINE: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static STAGES: RefCell<Vec<StageRecord>> = const { RefCell::new(Vec::new()) };
}

struct StageRecord {
    pipeline: u64,
    index: usize,
    meter: Arc<StageMeter>,
    last_span: Option<tracing::Span>,
    compound_span: Option<tracing::Span>,
}

#[derive(Debug, Default)]
pub(crate) struct StageMeter {
    input: AtomicU64,
    output: AtomicU64,
    reader_gone: AtomicBool,
}

pub(crate) struct StageTrace;

impl StageTrace {
    pub(crate) fn enter(pipeline: u64, index: usize, meter: Arc<StageMeter>) -> Self {
        STAGES.with_borrow_mut(|stages| {
            stages.push(StageRecord {
                pipeline,
                index,
                meter,
                last_span: None,
                compound_span: None,
            });
        });
        Self
    }
}

impl Drop for StageTrace {
    fn drop(&mut self) {
        STAGES.with_borrow_mut(|stages| {
            let Some(record) = stages.pop() else { return };
            if let Some(span) = record.compound_span.as_ref().or(record.last_span.as_ref()) {
                record_on(span, &record);
            }
        });
    }
}

pub(crate) fn next_pipeline() -> u64 {
    NEXT_PIPELINE.fetch_add(1, Ordering::Relaxed)
}

fn record_on(span: &tracing::Span, stage: &StageRecord) {
    span.record("shell.command.pipeline_id", stage.pipeline);
    span.record("shell.command.stage_index", stage.index);
    span.record(
        "shell.command.input.bytes",
        stage.meter.input.load(Ordering::Relaxed),
    );
    span.record(
        "shell.command.stdout.bytes",
        stage.meter.output.load(Ordering::Relaxed),
    );
    span.record(
        "shell.command.close_reason",
        if stage.meter.reader_gone.load(Ordering::Relaxed) {
            "reader_gone"
        } else {
            "end"
        },
    );
}

pub(crate) fn record_compound_stage(span: &tracing::Span) {
    STAGES.with_borrow_mut(|stages| {
        if let Some(stage) = stages.last_mut() {
            stage.compound_span = Some(span.clone());
        }
    });
}

pub(crate) fn record_stage_command(span: &tracing::Span) {
    STAGES.with_borrow_mut(|stages| {
        if let Some(record) = stages.last_mut() {
            if record.compound_span.is_some() {
                record_on(span, record);
            } else if let Some(previous) = record.last_span.replace(span.clone()) {
                record_on(&previous, record);
            }
        }
    });
}

pub(crate) type StageObservation = Option<Arc<StageMeter>>;

pub(crate) fn stage_read(bytes: usize, owner: &StageObservation) {
    let owner = owner.as_ref();
    if let Some(owner) = owner {
        owner.input.fetch_add(bytes as u64, Ordering::Relaxed);
    }
    STAGES.with_borrow(|stages| {
        if let Some(stage) = stages.last()
            && owner.is_none_or(|owner| !Arc::ptr_eq(owner, &stage.meter))
        {
            stage.meter.input.fetch_add(bytes as u64, Ordering::Relaxed);
        }
    });
}

pub(crate) fn stage_terminal_write(bytes: usize, terminal: bool) {
    stage_write(bytes * usize::from(terminal), true, &None);
}

pub(crate) fn stage_write(bytes: usize, accepted: bool, owner: &StageObservation) {
    let owner = owner.as_ref();
    let record = |meter: &StageMeter| {
        if accepted {
            meter.output.fetch_add(bytes as u64, Ordering::Relaxed);
        } else {
            meter.reader_gone.store(true, Ordering::Relaxed);
        }
    };
    if let Some(owner) = owner {
        record(owner);
    }
    STAGES.with_borrow(|stages| {
        if owner.is_none() {
            for stage in stages {
                record(&stage.meter);
            }
        } else if let Some(stage) = stages.last()
            && owner.is_some_and(|owner| !Arc::ptr_eq(owner, &stage.meter))
        {
            record(&stage.meter);
        }
    });
}

use crate::{builtins::FatalError, builtins::Resolution, value::display};
use dekopon_process::{ExitCode, LimitExceeded};

pub(crate) const SCRIPT_SPAN: &str = "shell.script";
pub(crate) const COMMAND_SPAN: &str = "shell.command";

#[derive(Debug, Default)]
pub(crate) struct ScriptCounters {
    commands: u64,
    capability_commands: u64,
    failed_commands: u64,
}

impl ScriptCounters {
    pub(crate) fn charge(&mut self, kind: CommandKind) {
        self.commands = self.commands.saturating_add(1);
        if kind == CommandKind::ProviderCommand {
            self.capability_commands = self.capability_commands.saturating_add(1);
        }
    }

    pub(crate) fn record_status(&mut self, status: ExitCode) {
        if status != ExitCode::SUCCESS {
            self.failed_commands = self.failed_commands.saturating_add(1);
        }
    }

    pub(super) fn join(&mut self, stage: &Self) {
        self.commands = self.commands.saturating_add(stage.commands);
        self.capability_commands = self
            .capability_commands
            .saturating_add(stage.capability_commands);
        self.failed_commands = self.failed_commands.saturating_add(stage.failed_commands);
    }

    pub(crate) fn record_on(&self, span: &tracing::Span) {
        span.record("shell.script.commands", self.commands);
        span.record("shell.script.capability_commands", self.capability_commands);
        span.record("shell.script.failed_commands", self.failed_commands);
    }
}

pub(crate) fn command_span(
    name: &str,
    kind: CommandKind,
    argument_count: usize,
    participant: Option<&str>,
) -> tracing::Span {
    labelled_command_span(name, kind.label(), argument_count as u64, participant)
}

fn labelled_command_span(
    name: &str,
    kind: &str,
    argument_count: u64,
    participant: Option<&str>,
) -> tracing::Span {
    tracing::info_span!(
        COMMAND_SPAN,
        participant.handle = participant,
        shell.command.name = name,
        shell.command.kind = kind,
        shell.command.argument_count = argument_count,
        shell.command.arguments = tracing::field::Empty,
        shell.command.arguments.bytes = tracing::field::Empty,
        shell.command.stdin = tracing::field::Empty,
        shell.command.stdin.bytes = tracing::field::Empty,
        shell.command.output = tracing::field::Empty,
        shell.command.output.bytes = tracing::field::Empty,
        shell.command.exit_code = tracing::field::Empty,
        shell.command.error = tracing::field::Empty,
        shell.command.pipeline_id = tracing::field::Empty,
        shell.command.stage_index = tracing::field::Empty,
        shell.command.input.bytes = tracing::field::Empty,
        shell.command.stdout.bytes = tracing::field::Empty,
        shell.command.close_reason = tracing::field::Empty,
        outcome = tracing::field::Empty,
        error.type = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
    )
}

pub(crate) fn record_arguments(span: &tracing::Span, arguments: &[String]) {
    let encoded = arguments
        .iter()
        .map(String::as_str)
        .collect::<Value>()
        .to_string();
    record_bounded(
        span,
        "shell.command.arguments",
        "shell.command.arguments.bytes",
        &encoded,
    );
}

pub(crate) fn record_output(span: &tracing::Span, output: &Value) {
    record_bounded(
        span,
        "shell.command.output",
        "shell.command.output.bytes",
        &display(output),
    );
}

fn record_bounded(span: &tracing::Span, field: &str, bytes_field: &str, text: &str) {
    span.record(field, &*dekopon_core::bounded_attribute(text));
    span.record(bytes_field, text.len());
}

pub(crate) fn script_span() -> tracing::Span {
    tracing::info_span!(
        SCRIPT_SPAN,
        shell.script.commands = tracing::field::Empty,
        shell.script.capability_commands = tracing::field::Empty,
        shell.script.failed_commands = tracing::field::Empty,
        outcome = tracing::field::Empty,
        error.type = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommandKind {
    Control,
    Compound,
    Function,
    Builtin,
    ProviderCommand,
    Rejected,
    NotFound,
}

impl CommandKind {
    pub(crate) const fn of(resolution: &Resolution) -> Self {
        match resolution {
            Resolution::Function => Self::Function,
            Resolution::Builtin(_) => Self::Builtin,
            Resolution::ProviderCommand => Self::ProviderCommand,
            Resolution::Rejected(_) => Self::Rejected,
            Resolution::NotFound => Self::NotFound,
        }
    }

    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Control => "control",
            Self::Compound => "compound",
            Self::Function => "function",
            Self::Builtin => "builtin",
            Self::ProviderCommand => "provider-command",
            Self::Rejected => "rejected",
            Self::NotFound => "not-found",
        }
    }
}

pub(crate) fn record_exit(span: &tracing::Span, status: ExitCode) {
    status.span_outcome().record(span);
    let reason = match status {
        ExitCode::SUCCESS => return,
        ExitCode::SYNTAX => "usage-error",
        ExitCode::TIMEOUT => "timed-out",
        ExitCode::DENIED => "denied",
        ExitCode::NOT_FOUND => "not-found",
        ExitCode::XargsStopped | ExitCode::Code(_) => "failed",
    };
    span.record("error.type", reason);
}

pub(crate) fn fatal_exit_code(fatal: &FatalError) -> ExitCode {
    match fatal {
        FatalError::Asked => ExitCode::SUCCESS,
        FatalError::Limit(LimitExceeded::ShellThreads { .. }) => ExitCode::TEMPORARY,
        FatalError::Limit(LimitExceeded::Deadline { .. }) => ExitCode::TIMEOUT,
        FatalError::Limit(LimitExceeded::Cancelled) => ExitCode::CANCELLED,
        FatalError::Limit(LimitExceeded::Steps { .. })
        | FatalError::Limit(LimitExceeded::RecursionDepth { .. })
        | FatalError::Limit(LimitExceeded::CapabilityCalls { .. })
        | FatalError::OutOfMemory
        | FatalError::Process(_)
        | FatalError::Unsupported(_) => ExitCode::SYNTAX,
        FatalError::Assertion(_) | FatalError::IncompleteCapture { .. } => ExitCode::FAILURE,
    }
}

pub(crate) fn fatal_outcome(fatal: &FatalError) -> &'static str {
    fatal_ending(fatal).1
}

pub(crate) fn record_error(span: &tracing::Span, status: ExitCode, message: &str) {
    if !message.is_empty() && !matches!(status.get(), 0 | 130 | 141) {
        let first = message.lines().next().unwrap_or_default();
        span.record(
            "shell.command.error",
            dekopon_core::display_with_limit(&format_args!("exit {status}: {first}"), 1024),
        );
    }
}

fn fatal_reason(fatal: &FatalError) -> Option<String> {
    matches!(
        fatal_ending(fatal).0,
        SpanOutcome::TimedOut | SpanOutcome::OverLimit
    )
    .then(|| {
        format!(
            "exit {}: {}",
            fatal_exit_code(fatal),
            super::fatal_message(fatal)
        )
    })
}

pub(crate) fn record_fatal(span: &tracing::Span, fatal: &FatalError) -> SpanOutcome {
    let (outcome, reason) = fatal_ending(fatal);
    if let Some(message) = fatal_reason(fatal) {
        span.record("shell.command.error", message);
    }
    span.record("error.type", reason);
    outcome.record(span);
    outcome
}

pub(crate) fn fatal_ending(fatal: &FatalError) -> (SpanOutcome, &'static str) {
    match fatal {
        FatalError::Asked => (SpanOutcome::Succeeded, "asked"),
        FatalError::Limit(LimitExceeded::Deadline { .. }) => (SpanOutcome::TimedOut, "timed-out"),
        FatalError::Limit(LimitExceeded::Cancelled) => (SpanOutcome::Cancelled, "cancelled"),
        FatalError::Limit(LimitExceeded::Steps { .. })
        | FatalError::Limit(LimitExceeded::RecursionDepth { .. })
        | FatalError::Limit(LimitExceeded::CapabilityCalls { .. })
        | FatalError::Limit(LimitExceeded::ShellThreads { .. }) => {
            (SpanOutcome::OverLimit, "limit-exceeded")
        }
        FatalError::OutOfMemory => (SpanOutcome::OverLimit, "out-of-memory"),
        FatalError::Process(_) => (SpanOutcome::Failed, "process-failed"),
        FatalError::Unsupported(_) => (SpanOutcome::ExitedNonzero, "rejected"),
        FatalError::Assertion(_) => (SpanOutcome::ExitedNonzero, "assertion-failed"),
        FatalError::IncompleteCapture { .. } => (SpanOutcome::OverLimit, "incomplete-input"),
    }
}

pub(crate) fn record_job_finished(id: &str, outcome: &str, exit_code: u64, duration_ms: u64) {
    tracing::info!(name: "job.finished", target: "job", {
        job.id = id, job.foreground = true, job.outcome = outcome,
        job.exit_code = exit_code, duration_ms,
    }, "job.finished");
}

pub(crate) mod relay;

#[cfg(test)]
mod tests;
