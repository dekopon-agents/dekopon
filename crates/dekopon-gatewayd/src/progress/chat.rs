use super::{
    Delivery, ProgressInputs, Reminder, StopCause, Terminal, Words,
    adapter::{Notes, ProgressCounters},
    posts::Posts,
    trace,
};
use crate::transport::{ChatDriver, PostFate, TransportError, deadline::within};
use dekopon_concurrency::Mutex;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};
pub(super) const CALL_DEADLINE: Duration = Duration::from_secs(2);
const MAX_FAILURES: u32 = 2;

#[derive(Debug)]
pub(crate) enum CallFailure {
    Late,
    Skipped,
    Refused(TransportError),
}

impl CallFailure {
    pub(crate) fn category(&self) -> &'static str {
        match self {
            Self::Late => "deadline",
            Self::Skipped => TransportError::ProgressCooldown.category(),
            Self::Refused(error) => error.category(),
        }
    }

    pub(super) fn may_have_landed(&self) -> bool {
        match self {
            Self::Late => true,
            Self::Skipped => false,
            Self::Refused(error) => error.fate() == PostFate::Unconfirmed,
        }
    }
}

pub(crate) async fn bounded<T>(
    call: impl Future<Output = Result<T, TransportError>>,
) -> Result<T, CallFailure> {
    match within(CALL_DEADLINE, call).await {
        Err(_) => Err(CallFailure::Late),
        Ok(Err(TransportError::ProgressCooldown)) => Err(CallFailure::Skipped),
        Ok(answered) => answered.map_err(CallFailure::Refused),
    }
}

impl ProgressCounters {
    fn end_checklist_item(&self) {
        match &self.notes {
            Notes::Card(steps) => {
                steps.send_if_modified(|steps| {
                    steps.end_item();
                    false
                });
            }
            Notes::Plan(plan) => {
                plan.send_if_modified(|plan| {
                    if let Some(plan) = plan {
                        plan.end_item();
                    }
                    false
                });
            }
            Notes::Hidden | Notes::Line => {}
        }
    }
}
pub(super) struct Chat {
    pub inputs: ProgressInputs,
    pub counters: Arc<ProgressCounters>,
    pub calls: Calls,
    pub posts: Mutex<Posts>,
    pub changed: Notify,
    pub reminder: Mutex<Reminder>,
    pub accepted: Mutex<Option<String>>,
    sealed: AtomicBool,
}
impl Chat {
    pub fn new(inputs: ProgressInputs, counters: Arc<ProgressCounters>) -> Self {
        let visible = inputs
            .sign
            .as_ref()
            .zip(inputs.target.as_ref())
            .and_then(|(sign, target)| sign.visibility_for(target))
            .unwrap_or_default();
        Self {
            calls: Calls::new(
                Arc::clone(&inputs.driver),
                inputs.transport.clone(),
                visible,
            ),
            inputs,
            counters,
            sealed: AtomicBool::new(false),
            changed: Notify::new(),
            accepted: Mutex::new("progress.accepted", None),
            posts: Mutex::new("progress.posts", Posts::default()),
            reminder: Mutex::new("progress.reminder", Reminder::Absent),
        }
    }
    pub fn seal(&self) {
        if !self.sealed.swap(true, Ordering::AcqRel) {
            self.counters.end_checklist_item();
        }
    }
    pub fn running(&self) -> bool {
        !self.sealed.load(Ordering::Acquire)
    }
    pub fn restarted(&self) -> Terminal {
        self.inputs
            .turn
            .restart_line()
            .map_or(Terminal::Silent, |line| {
                Terminal::Stopped(StopCause::Restarted(line))
            })
    }
    pub fn take_failure_line(&self, reason: &str) -> Option<String> {
        match std::mem::replace(&mut *self.reminder.lock(), Reminder::Absent) {
            Reminder::Note(note) => Some(crate::wake::reminder_text(&note, reason)),
            Reminder::Line(line) => Some(line),
            Reminder::Absent | Reminder::Unposted(_) => None,
        }
    }
    pub fn accept(&self, delivery: &Delivery, text: Option<String>) {
        *self.accepted.lock() = match &delivery.words {
            Words::Arrived => text,
            Words::Stopped { confirmed } | Words::Lost { confirmed, .. } => {
                text.filter(|_| *confirmed > 0).map(|mut text| {
                    text.truncate(*confirmed);
                    text
                })
            }
            Words::Unsaid => None,
        };
    }
}
pub(super) struct Calls {
    pub(super) driver: Arc<dyn ChatDriver>,
    pub(super) transport: String,
    skipped: AtomicU32,
    pub(super) visible: Arc<AtomicBool>,
}

impl Calls {
    pub(super) fn new(
        driver: Arc<dyn ChatDriver>,
        transport: String,
        visible: Arc<AtomicBool>,
    ) -> Self {
        Self {
            driver,
            transport,
            skipped: AtomicU32::new(0),
            visible,
        }
    }

    pub(super) async fn show<T>(
        &self,
        primitive: &'static str,
        chars: Option<usize>,
        call: impl Future<Output = Result<T, TransportError>>,
    ) -> Result<T, CallFailure> {
        let shown = bounded(call).await;
        if let Err(CallFailure::Skipped) = shown {
            self.skipped.fetch_add(1, Ordering::Relaxed);
        } else {
            let failed = shown.as_ref().err().map(CallFailure::category);
            trace::rendered(Some(&self.transport), primitive, chars, "ok", failed);
        }
        shown
    }

    pub(super) fn record_skips(&self) {
        let skipped = self.skipped.load(Ordering::Relaxed);
        if skipped > 0 {
            tracing::Span::current().record("progress.cooldown_skips", skipped);
        }
    }
}

#[derive(Default)]
pub(super) struct Pace {
    pub(super) primitive: &'static str,
    written: Option<Instant>,
    failures: u32,
}
impl Pace {
    pub fn new(primitive: &'static str) -> Self {
        Self {
            primitive,
            ..Self::default()
        }
    }
    pub fn reset_clock(&mut self) {
        self.written = None;
    }
    pub fn written_now(&mut self) {
        self.written = Some(Instant::now());
    }
    pub async fn update(
        &mut self,
        calls: &Calls,
        call: impl Future<Output = Result<(), TransportError>>,
    ) -> Result<(), CallFailure> {
        let result = calls.show(self.primitive, None, call).await;
        self.observe(calls, false, &result);
        result
    }
    pub async fn indicate(
        &mut self,
        calls: &Calls,
        call: impl Future<Output = Result<(), TransportError>>,
    ) -> Result<(), CallFailure> {
        let result = self.update(calls, call).await;
        if result.is_ok() {
            calls.visible.store(true, Ordering::Relaxed);
        }
        result
    }
    pub fn attempted(&self) -> bool {
        self.written.is_some()
    }
    pub fn failed(&self) -> bool {
        self.failures > 0
    }
    pub fn given_up(&self) -> bool {
        self.failures >= MAX_FAILURES
    }
    pub fn next(&self, every: Duration) -> Instant {
        self.written.map_or_else(Instant::now, |at| at + every)
    }
    pub fn observe<T>(&mut self, calls: &Calls, posts: bool, shown: &Result<T, CallFailure>) {
        self.written_now();
        if self.given_up() {
            return;
        }
        match &shown {
            Ok(_) => self.failures = 0,
            Err(CallFailure::Skipped) => {}
            Err(failure) => {
                let lost = posts && failure.may_have_landed();
                self.failures += if lost { MAX_FAILURES } else { 1 };
                if self.given_up() {
                    trace::degraded(&calls.transport, self.primitive, failure.category());
                }
            }
        }
    }
}
pub(super) async fn due(at: Option<Instant>) {
    match at {
        Some(at) if at <= Instant::now() => {}
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}
