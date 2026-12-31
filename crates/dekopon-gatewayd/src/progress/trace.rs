use std::time::Duration;

use dekopon_agent::{CancelSource, ProgressEvent};

use super::{StopCause, Terminal, adapter::ProgressCounters, cancel_label};
use std::sync::atomic::Ordering;

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

macro_rules! progress {
    ($kind:expr $(, $($fields:tt)*)?) => {
        tracing::info!(
            name: "gateway.progress",
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = $kind $(, $($fields)*)? },
            "gateway.progress"
        )
    };
}

pub(super) fn audit(event: &ProgressEvent, shows_steps: bool) {
    match event {
        ProgressEvent::KeepAlive { elapsed, count } => keep_alive(*elapsed, *count),
        ProgressEvent::Started { agent, max_steps } => {
            progress!("started", agent = %agent, max_steps);
        }
        ProgressEvent::ModelStep { step, of } => progress!("model_turn", turn = step, of),
        ProgressEvent::Retrying { deadline } => {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            progress!("retrying", remaining_ms = millis(remaining));
        }
        ProgressEvent::Steered { step } => progress!("steered", turn = step),
        ProgressEvent::Note { text, eta } => {
            let eta = eta.map(|eta| eta.as_secs());
            progress!("note", note = text.as_str(), note.eta_s = eta);
        }
        ProgressEvent::Answered {
            step,
            tool_calls,
            duration,
            first_delta,
        } => {
            let (elapsed_ms, first_delta_ms) = (millis(*duration), first_delta.map(millis));
            progress!(
                "answered",
                turn = step,
                tool_calls,
                elapsed_ms,
                first_delta_ms
            );
        }
        ProgressEvent::ToolStarted {
            word,
            argument_count,
            calls_used,
            calls_max,
            ..
        } => {
            let word = word.as_str();
            progress!("tool_started", word, argument_count, calls_used, calls_max);
        }
        ProgressEvent::ToolFinished {
            word,
            outcome,
            duration,
            ..
        } => {
            let (word, outcome, elapsed_ms) = (word.as_str(), outcome.label(), millis(*duration));
            progress!("tool_finished", word, outcome, elapsed_ms);
        }
        ProgressEvent::StepStarted { doing, .. } if shows_steps => {
            let doing = doing.as_ref().map(|doing| doing.as_str());
            progress!("step_started", doing);
        }
        ProgressEvent::StepFinished { outcome } if shows_steps => {
            progress!("step_finished", outcome = outcome.label());
        }
        ProgressEvent::Attachment {
            index,
            media_type,
            bytes,
        } => {
            progress!("attachment", index, media_type = %media_type, bytes);
        }
        ProgressEvent::Cancelled { by } => progress!("cancelled", by = cancel_label(*by)),
        ProgressEvent::Failed { class } => progress!("failed", class = class.label()),
        ProgressEvent::Finished {
            models,
            outcome,
            elapsed,
            steps,
            tool_calls,
        } => {
            let models: Vec<&str> = models.iter().map(String::as_str).collect();
            let (outcome, elapsed_ms) = (outcome.label(), millis(*elapsed));
            dekopon_telemetry::with_event_string_array("models", &models, || {
                progress!("finished", outcome, elapsed_ms, turns = steps, tool_calls);
            });
        }
        ProgressEvent::StepStarted { .. }
        | ProgressEvent::StepFinished { .. }
        | ProgressEvent::TextDelta { .. }
        | ProgressEvent::RetryAnswered => {}
    }
}

pub(super) fn keep_alive(elapsed: Duration, count: u32) {
    progress!("keep_alive", elapsed_ms = millis(elapsed), count);
}
pub(super) struct Ending {
    kind: &'static str,
    by: Option<&'static str>,
}
impl Ending {
    pub fn of(terminal: &Terminal) -> Self {
        let (kind, by) = match terminal {
            Terminal::Answered(_) | Terminal::Question(_) => ("terminal_answered", None),
            Terminal::Stopped(StopCause::Cancelled(by)) => {
                ("terminal_cancelled", Some(cancel_label(*by)))
            }
            Terminal::Stopped(StopCause::Restarted(_)) => (
                "terminal_cancelled",
                Some(cancel_label(CancelSource::Restart)),
            ),
            Terminal::Stopped(
                StopCause::Model(..)
                | StopCause::EmptyAnswer
                | StopCause::MaxSteps
                | StopCause::SessionTask,
            )
            | Terminal::Failed(_) => ("terminal_failed", None),
            Terminal::Silent => ("terminal_silent", None),
        };
        Self { kind, by }
    }
    pub fn record(self, counters: &ProgressCounters, edits: u32, keep_alives: u32) {
        progress!(
            self.kind,
            by = self.by,
            edits = edits,
            keep_alives = keep_alives,
            stream.deltas = counters.deltas.load(Ordering::Relaxed),
            progress.dropped = counters.dropped.load(Ordering::Relaxed),
            progress.notes_dropped = counters.notes_dropped.load(Ordering::Relaxed),
        );
    }
}
pub(super) fn rendered(
    transport: Option<&str>,
    primitive: &str,
    chars: Option<usize>,
    success: &str,
    category: Option<&str>,
) {
    tracing::debug!(
        name: "gateway.progress.rendered",
        transport,
        primitive,
        outcome = if category.is_some() { "error" } else { success },
        category,
        chars,
        "gateway.progress.rendered"
    );
}

pub(super) fn degraded(transport: &str, primitive: &str, category: &str) {
    tracing::debug!(
        name: "gateway.progress.degraded",
        transport,
        primitive,
        category,
        "gateway.progress.degraded"
    );
}
