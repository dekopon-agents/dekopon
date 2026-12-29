use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
};

use dekopon_agent::{ProgressEvent, ProgressNote, ProgressSink, SessionOutcome};
use dekopon_concurrency::{Mutex, Refuse, Sender};

use super::{CustomFooter, Footer, line::Meter};
use dekopon_model::ModelText;
use tokio::sync::{mpsc, watch};

use crate::transport::{
    CallLine, ChatDriver, ReplyTarget, StreamedText,
    slack::{card::Steps, plan::Plan},
};

pub(crate) const EVENT_QUEUE: usize = 64;

const NO_TURN: u32 = 0;
const MAX_NOTES_PER_SESSION: u32 = 24;

#[derive(Debug, Default)]
pub(super) enum Notes {
    #[default]
    Hidden,
    Line,
    Plan(watch::Sender<Option<Plan>>),
    Card(watch::Sender<Steps>),
}

#[derive(Debug, Default)]
pub(crate) struct ProgressCounters {
    pub session_renewal: Option<std::time::Duration>,
    pub accepted: tokio::sync::Notify,
    pub steers: AtomicU32,
    pub dropped: AtomicU32,
    pub notes_dropped: AtomicU32,
    pub deltas: AtomicU32,
    pub answered: AtomicBool,
    pub cooldown_skips: AtomicU32,
    pub note_generation: AtomicU64,
    pub(super) notes: Notes,
    pub live_answer: bool,
}

pub(crate) struct QueuedEvent {
    pub event: ProgressEvent,
    pub note_generation: u64,
}

#[derive(Default)]
struct Models {
    steps: usize,
    meter: Option<Meter>,
    switched: Option<Switch>,
    children: Vec<String>,
}

struct Switch {
    from: String,
    to: String,
}

pub(super) struct CallLines {
    pub driver: Arc<dyn ChatDriver>,
    pub reply: ReplyTarget,
    pub trace: dekopon_core::TraceId,
}

pub(crate) struct ProgressAdapter {
    transport: String,
    calls: CallLines,
    events: Sender<QueuedEvent, Refuse>,
    text: watch::Sender<StreamedText>,
    turn: AtomicU32,
    notes: AtomicU32,
    counters: Arc<ProgressCounters>,
    footer: Mutex<Option<Footer>>,
    models: Mutex<Models>,
}

impl ProgressAdapter {
    pub(super) fn new(
        transport: String,
        calls: CallLines,
        events: Sender<QueuedEvent, Refuse>,
        text: watch::Sender<StreamedText>,
        counters: Arc<ProgressCounters>,
    ) -> Self {
        Self {
            transport,
            calls,
            events,
            text,
            turn: AtomicU32::new(NO_TURN),
            notes: AtomicU32::new(0),
            counters,
            footer: Mutex::new("progress.footer", None),
            models: Mutex::new("progress.models", Default::default()),
        }
    }
}

impl ProgressAdapter {
    pub(crate) fn tracks_steps(&self) -> bool {
        match self.counters.notes {
            Notes::Card(_) => true,
            Notes::Hidden | Notes::Line | Notes::Plan(_) => false,
        }
    }

    fn update_card(&self, event: &ProgressEvent, count: usize) {
        match &self.counters.notes {
            Notes::Card(steps) => {
                steps.send_if_modified(|steps| steps.observe(event, count));
            }
            Notes::Plan(plan) => {
                plan.send_if_modified(|plan| Plan::observe(plan, event));
            }
            Notes::Hidden | Notes::Line => {}
        }
        if let ProgressEvent::Started { .. } = event {
            self.text.send_if_modified(|stream| stream.card.is_some());
        }
        if let ProgressEvent::ToolStarted { word, .. } = event {
            self.text.send_if_modified(|stream| {
                stream.card.as_mut().is_some_and(|card| card.start(word))
            });
        }
        if let ProgressEvent::ToolFinished { word, outcome, .. } = event {
            self.text.send_if_modified(|stream| {
                stream
                    .card
                    .as_mut()
                    .is_some_and(|card| card.finish(word, *outcome))
            });
        }
    }

    pub(crate) fn custom_footer(&self, footer: CustomFooter) {
        self.models.lock().meter = Some(Meter::new(footer));
    }

    pub(crate) fn attempt(
        &self,
        outcome: dekopon_model::inference::AttemptOutcome,
        timing: dekopon_model::inference::AttemptTiming,
        wait: Option<std::time::Duration>,
        effort: Option<dekopon_core::Effort>,
    ) {
        if let Some(meter) = &mut self.models.lock().meter {
            meter.attempt(outcome, timing, wait, effort);
        }
    }

    pub(crate) fn listened(
        &self,
        outcome: dekopon_model::inference::AttemptOutcome,
        timing: dekopon_model::inference::AttemptTiming,
    ) {
        if let Some(meter) = &mut self.models.lock().meter {
            meter.listened(outcome, timing);
        }
    }

    pub(crate) fn switched(&self, from: &str, to: &str) {
        self.models.lock().switched = Some(Switch {
            from: from.to_owned(),
            to: to.to_owned(),
        });
    }

    pub(crate) fn take_footer(&self) -> Option<Footer> {
        self.footer.lock().take()
    }
}

impl ProgressSink for ProgressAdapter {
    fn note(&self, text: ProgressNote, eta: Option<std::time::Duration>) -> Option<String> {
        if text.checklist().is_none()
            && self
                .notes
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                    (count < MAX_NOTES_PER_SESSION).then_some(count + 1)
                })
                .is_err()
        {
            self.counters.notes_dropped.fetch_add(1, Ordering::Relaxed);
            return Some(format!(
                "not shown: this turn has already shown {MAX_NOTES_PER_SESSION} notes"
            ));
        }
        let feedback = match &self.counters.notes {
            Notes::Plan(plan) if text.checklist().is_some() => {
                Plan::unmoved(plan.borrow().as_ref(), &text)
            }
            Notes::Plan(_) | Notes::Line if self.calls.driver.status_text().is_some() => None,
            Notes::Hidden | Notes::Plan(_) | Notes::Line => {
                Some("not shown: this turn shows no progress in the chat".to_owned())
            }
            Notes::Card(steps) => steps.borrow().unmoved(&text),
        };
        self.emit(ProgressEvent::Note { text, eta });
        feedback
    }

    fn text_overflow(&self, turn: u32, delta: &ModelText, text: &ModelText) {
        self.text.send_if_modified(|stream| {
            let live_answer = self.counters.live_answer;
            if stream.card.is_none() && !live_answer {
                return false;
            }
            if self.turn.swap(turn, Ordering::Relaxed) != turn {
                stream.restart();
            }
            if live_answer {
                stream.text.push(delta);
            }
            if let Some(card) = &mut stream.card {
                card.overflow(text);
            }
            true
        });
    }

    fn work_started(&self) {
        self.counters.accepted.notify_one();
    }

    fn child_started(&self, model: &str) {
        if self.counters.session_renewal.is_some() || self.tracks_steps() {
            self.work_started();
        } else {
            self.note(ProgressNote::working(model), None);
        }
    }

    fn child_answered(&self, upstream: &str) {
        self.models.lock().children.push(upstream.to_owned());
    }

    fn helper_model(&self, duration: std::time::Duration) {
        if let Some(meter) = &mut self.models.lock().meter {
            meter.model_time(duration);
        }
    }

    fn tools_done(&self) {
        if let Some(meter) = &mut self.models.lock().meter {
            meter.tools_done();
        }
    }

    fn emit(&self, mut event: ProgressEvent) {
        if let Some(call) = CallLine::of(&event) {
            let CallLines {
                driver,
                reply,
                trace,
            } = &self.calls;
            driver.call_line(reply, &call, *trace);
        }
        let count = {
            let mut models = self.models.lock();
            if let ProgressEvent::StepStarted { .. } = event {
                models.steps = models.steps.saturating_add(1);
            }
            if let Some(meter) = &mut models.meter {
                meter.observe(&event);
            }
            models.steps
        };
        if matches!(
            event,
            ProgressEvent::Answered { .. } | ProgressEvent::TextDelta { .. }
        ) {
            self.counters.answered.store(true, Ordering::Release);
        }
        if matches!(
            event,
            ProgressEvent::Note { .. }
                | ProgressEvent::Finished {
                    outcome: SessionOutcome::Answered,
                    ..
                }
        ) {
            self.work_started();
        }
        if let ProgressEvent::Finished {
            models,
            outcome,
            elapsed,
            ..
        } = &mut event
        {
            let Models {
                steps,
                switched,
                children,
                meter,
            } = std::mem::take(&mut *self.models.lock());
            let mut labels = switched.as_ref().map(|change| {
                if !models.contains(&change.to) {
                    models.push(change.to.clone());
                }
                vec![super::switch(&change.to, &change.from)]
            });
            for child in children {
                if let (Some(labels), Some(change)) = (&mut labels, &switched)
                    && child != change.to
                    && !labels.contains(&child)
                {
                    labels.push(child.clone());
                }
                if !models.contains(&child) {
                    models.push(child);
                }
            }
            *self.footer.lock() = match outcome {
                SessionOutcome::Answered => {
                    let names = labels.as_deref().unwrap_or(models);
                    match meter {
                        Some(meter) => meter.finish(names, steps, *elapsed),
                        None => Some(Footer::new(names, steps, *elapsed)),
                    }
                }
                SessionOutcome::Declined => None,
            };
        }
        self.update_card(&event, count);
        if let ProgressEvent::TextDelta { turn, text, .. } = &event {
            self.counters.deltas.fetch_add(1, Ordering::Relaxed);
            let restart = self.turn.swap(*turn, Ordering::Relaxed) != *turn;
            self.text.send_modify(|cumulative| {
                if restart {
                    cumulative.restart();
                }
                cumulative.text.push(text);
            });
            return;
        }
        let note_generation = if matches!(event, ProgressEvent::Steered { .. })
            || (self.counters.session_renewal.is_none()
                && matches!(event, ProgressEvent::ModelTurn { .. }))
        {
            self.counters
                .note_generation
                .fetch_add(1, Ordering::AcqRel)
                .wrapping_add(1)
        } else {
            self.counters.note_generation.load(Ordering::Acquire)
        };
        if matches!(event, ProgressEvent::Steered { .. }) {
            self.counters.steers.fetch_add(1, Ordering::Relaxed);
            self.text.send_modify(StreamedText::restart);
        }
        // The next words start the text again: a retry and a switch keep the turn's number.
        if matches!(
            event,
            ProgressEvent::Steered { .. } | ProgressEvent::RetryAnswered
        ) {
            self.turn.store(NO_TURN, Ordering::Relaxed);
        }
        // Text that led to a command was not the answer, so the message it was written in goes.
        if self.counters.live_answer
            && let ProgressEvent::Answered { tool_calls, .. } = event
            && tool_calls > 0
        {
            self.text.send_modify(StreamedText::restart);
        }
        if let ProgressEvent::StepStarted { .. } | ProgressEvent::StepFinished { .. } = event {
            if self.tracks_steps() {
                record(&event);
            }
            return;
        }
        record(&event);
        if let Err(error) = self.events.try_send(QueuedEvent {
            event,
            note_generation,
        }) {
            let dropped = self.counters.dropped.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::debug!(
                event = "gateway_progress_dropped",
                transport = %self.transport,
                count = dropped,
                reason = match error {
                    mpsc::error::TrySendError::Full(_) => "full",
                    mpsc::error::TrySendError::Closed(_) => "closed",
                },
                "gateway.progress.dropped"
            );
        }
    }
}

pub(crate) fn record(event: &ProgressEvent) {
    match event {
        ProgressEvent::Started { agent, max_steps } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = "started", agent = agent.as_str(), max_steps = *max_steps },
            "gateway.progress"
        ),
        ProgressEvent::ModelTurn { turn, of } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = "model_turn", turn = *turn, of = *of },
            "gateway.progress"
        ),
        ProgressEvent::Retrying { deadline } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = "retrying", remaining_ms = deadline.saturating_duration_since(tokio::time::Instant::now()).as_millis() as u64 },
            "gateway.progress"
        ),
        ProgressEvent::Steered { turn } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = "steered", turn = *turn },
            "gateway.progress"
        ),
        ProgressEvent::Note { text, eta } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = "note", note = text.as_str(), note.eta_s = eta.map(|eta| eta.as_secs()) },
            "gateway.progress"
        ),
        ProgressEvent::RetryAnswered | ProgressEvent::TextDelta { .. } => {}
        ProgressEvent::Answered {
            turn,
            tool_calls,
            duration,
            first_delta,
        } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            {
                audit.event = "gateway.progress",
                kind = "answered",
                turn = *turn,
                tool_calls = *tool_calls,
                elapsed_ms = duration.as_millis() as u64,
                first_delta_ms = first_delta.map(|delta| delta.as_millis() as u64),
            },
            "gateway.progress"
        ),
        ProgressEvent::ToolStarted {
            word,
            argument_count,
            calls_used,
            calls_max,
            ..
        } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            {
                audit.event = "gateway.progress",
                kind = "tool_started",
                word = word.as_str(),
                argument_count = *argument_count,
                calls_used = *calls_used,
                calls_max = *calls_max,
            },
            "gateway.progress"
        ),
        ProgressEvent::ToolFinished {
            word,
            outcome,
            duration,
            ..
        } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            {
                audit.event = "gateway.progress",
                kind = "tool_finished",
                word = word.as_str(),
                outcome = outcome.label(),
                elapsed_ms = duration.as_millis() as u64,
            },
            "gateway.progress"
        ),
        ProgressEvent::StepStarted { doing, .. } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = "step_started", doing = doing.as_ref().map(ProgressNote::as_str) },
            "gateway.progress"
        ),
        ProgressEvent::StepFinished { outcome } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = "step_finished", outcome = outcome.label() },
            "gateway.progress"
        ),
        ProgressEvent::Attachment {
            index,
            media_type,
            bytes,
        } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            {
                audit.event = "gateway.progress",
                kind = "attachment",
                index = *index,
                media_type = media_type.as_str(),
                bytes = *bytes,
            },
            "gateway.progress"
        ),
        ProgressEvent::KeepAlive { elapsed, count } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            {
                audit.event = "gateway.progress",
                kind = "keep_alive",
                elapsed_ms = elapsed.as_millis() as u64,
                count = *count,
            },
            "gateway.progress"
        ),
        ProgressEvent::Cancelled { by } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = "cancelled", by = super::cancel_label(*by) },
            "gateway.progress"
        ),
        ProgressEvent::Failed { class } => tracing::info!(
            target: "dekopon_gatewayd::audit",
            { audit.event = "gateway.progress", kind = "failed", class = class.label() },
            "gateway.progress"
        ),
        ProgressEvent::Finished {
            models,
            outcome,
            elapsed,
            turns,
            tool_calls,
        } => dekopon_telemetry::with_event_string_array(
            "models",
            &models.iter().map(String::as_str).collect::<Vec<_>>(),
            || {
                tracing::info!(
                    target: "dekopon_gatewayd::audit",
                    {
                        audit.event = "gateway.progress",
                        kind = "finished",
                        outcome = outcome.label(),
                        elapsed_ms = elapsed.as_millis() as u64,
                        turns = *turns,
                        tool_calls = *tool_calls,
                    },
                    "gateway.progress"
                )
            },
        ),
    }
}
