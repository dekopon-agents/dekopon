use super::{
    Chat, Delivery, ProgressText, Reminder, StopCause, Terminal, Visibility, WaitingSign, Words,
    adapter::{Notes, QueuedEvent},
    answer::Answer,
    card::Posted,
    chat::{CallFailure, Pace, due},
    light::{self, Stage},
    text::LiveNote,
    trace,
};
use crate::transport::{StreamedText, slack::card::Phase};
use dekopon_agent::{BudgetLimit, CancelSource, ProgressEvent, progress::FOLLOW_ACTIVITY_DELAY};
use std::{sync::atomic::Ordering, time::Duration};
use tokio::{
    sync::{Notify, oneshot, watch},
    time::Instant,
};

const MAX_EDITS: u32 = 60;

type Events = dekopon_concurrency::Receiver<QueuedEvent>;
type End = oneshot::Receiver<Terminal>;
enum Ended {
    Requested(Terminal),
    Cancelled,
    Dropped,
}
impl From<Result<Terminal, oneshot::error::RecvError>> for Ended {
    fn from(result: Result<Terminal, oneshot::error::RecvError>) -> Self {
        match result {
            Ok(terminal) => Self::Requested(terminal),
            Err(_closed) => Self::Dropped,
        }
    }
}
enum Activity {
    Open,
    AfterToolOr(Instant),
    OnAcceptance,
    NoteOnly,
}

impl Activity {
    async fn ready(&self, accepted: &Notify) {
        match self {
            Self::Open | Self::NoteOnly => std::future::pending().await,
            Self::AfterToolOr(at) => tokio::time::sleep_until(*at).await,
            Self::OnAcceptance => accepted.notified().await,
        }
    }

    fn new(chat: &Chat, now: Instant) -> Self {
        match (chat.inputs.visibility, chat.counters.session_renewal) {
            (Visibility::Normal | Visibility::Quiet, _) => Self::Open,
            (Visibility::FollowActivity, _) | (Visibility::FollowCard, None) => {
                Self::AfterToolOr(now + FOLLOW_ACTIVITY_DELAY)
            }
            (
                Visibility::FollowCard
                | Visibility::FollowWork
                | Visibility::QuietFollowWork
                | Visibility::QuietFollowCard,
                Some(_),
            ) => Self::OnAcceptance,
            (
                Visibility::FollowWork | Visibility::QuietFollowWork | Visibility::QuietFollowCard,
                None,
            ) => Self::NoteOnly,
        }
    }
}

struct Turn<'a> {
    chat: &'a Chat,
    answer: Answer<'a>,
    activity: Activity,
    started: Instant,
    deadline: Option<Instant>,
    posted: Posted,
    note: Option<LiveNote>,
    retry: Option<Instant>,
    note_pace: Pace,
    note_at: Option<Instant>,
    shown: bool,
    notes_sent: u32,
    ticks: u32,
    tick: Option<Instant>,
}

pub(super) async fn run(
    chat: &Chat,
    tally: &super::Tally,
    mut events: Events,
    text: watch::Receiver<StreamedText>,
    mut end: End,
    sign: Option<WaitingSign>,
) -> Delivery {
    let i = &chat.inputs;
    let first = loop {
        tokio::select! {
            biased;
            terminal = &mut end => break Some(Ended::from(terminal)),
            () = i.cancellation.cancelled() => break Some(Ended::Cancelled),
            event = events.recv() => match event {
                Some(QueuedEvent { event: ProgressEvent::Started { .. }, .. }) => break None,
                Some(_) => {}
                None => break Some(Ended::from((&mut end).await)),
            }
        }
    };
    let now = Instant::now();
    let deadline = i.max_duration.map(|d| now + d);
    let mut turn = Turn {
        chat,
        answer: Answer::new(chat, text),
        activity: Activity::new(chat, now),
        started: now,
        deadline,
        posted: Posted::new(&chat.counters.notes),
        note: None,
        retry: None,
        note_pace: Pace::new("status_text"),
        note_at: None,
        shown: false,
        notes_sent: 0,
        ticks: 0,
        tick: Some(now + Duration::from_secs(15)),
    };
    let (stage, progress) = watch::channel(Stage::Waiting);
    let work = async move {
        let ended = match first {
            Some(result) => result,
            None => turn.work(&mut events, &mut end, &stage).await,
        };
        chat.seal();
        i.cancellation.retired().await;
        match ended {
            Ended::Dropped => {
                turn.posted
                    .finish(chat, Some(Phase::Stopped), turn.started.elapsed())
                    .await;
                turn.clear_note().await;
                turn.answer.clear().await;
            }
            Ended::Cancelled => {
                let terminal = turn.answer.stopped();
                let mut delivery = turn.deliver(terminal).await;
                if delivery.accepted() {
                    let answered = delivery
                        .retained_excerpt
                        .take()
                        .or_else(|| chat.accepted.lock().as_deref().map(crate::summary::excerpt));
                    tally.reply(answered, &delivery);
                    crate::session::reply_delivered(crate::session::MessageOutcome::Cancelled);
                }
            }
            Ended::Requested(terminal) => {
                if chat.counters.session_renewal.is_some()
                    && matches!(terminal, Terminal::Answered(_) | Terminal::Question(_))
                {
                    stage.send_replace(Stage::Delivering);
                    tokio::task::yield_now().await;
                }
                return turn.deliver(terminal).await;
            }
        }
        Delivery::words(Words::Unsaid)
    };
    let body = async {
        let ((), delivered) = tokio::join!(biased; light::keep(chat, sign, progress), work);
        delivered
    };
    tokio::pin!(body);
    tokio::select! {
        biased;
        () = due(deadline) => {
            if chat.running() && i.cancellation.cancel(CancelSource::Budget { limit: BudgetLimit::WallClock }) {
                tracing::info!(
                    name: "gateway.turn.stop.requested",
                    transport = %i.transport,
                    via = "wall-clock",
                    "gateway.turn.stop.requested"
                );
            }
            body.await
        }
        delivered = &mut body => delivered,
    }
}

impl Turn<'_> {
    async fn work(
        &mut self,
        events: &mut Events,
        end: &mut End,
        stage: &watch::Sender<Stage>,
    ) -> Ended {
        let chat = self.chat;
        let i = &chat.inputs;
        let mut open = true;
        loop {
            if chat.running()
                && matches!(self.activity, Activity::Open)
                && *stage.borrow() == Stage::Waiting
                && i.target.is_some()
            {
                stage.send_replace(Stage::Working);
                tokio::task::yield_now().await;
            }
            let write = chat.running();
            let card = match &chat.counters.notes {
                Notes::Card(steps)
                    if matches!(self.activity, Activity::Open) || self.posted.visible() =>
                {
                    Some(steps)
                }
                Notes::Card(_) | Notes::Hidden | Notes::Plan(_) | Notes::Line => None,
            };
            let tick = card
                .and_then(|steps| steps.borrow().wait_at())
                .into_iter()
                .chain(self.tick)
                .min();
            let edits = self.edits_used();
            let post = write && (!self.posted.checklist() || edits < MAX_EDITS);
            let draw = self.posted.next(chat);
            let answer = write && (self.answer.opened() || !post || !self.posted.pending());
            tokio::select! {
                biased;
                result = &mut *end => return Ended::from(result),
                () = i.cancellation.cancelled() => return Ended::Cancelled,
                () = self.activity.ready(&chat.counters.accepted), if write => {
                    self.activity = Activity::Open;
                    if chat.counters.session_renewal.is_some() {
                        self.retrying(None);
                    }
                    self.schedule_note();
                }
                () = due(self.note_at), if write => self.show_note().await,
                event = events.recv(), if open && write => match event {
                    Some(event) => self.observe(event),
                    None => open = false,
                },
                () = due(tick), if write => {
                    if let Some(steps) = card {
                        steps.send_if_modified(|steps| steps.show_wait());
                    }
                    if self.tick.is_some_and(|at| at <= Instant::now()) {
                        self.tick();
                    }
                }
                () = due(self.note.as_ref().and_then(LiveNote::expires)), if write && self.tick.is_none() => {
                    self.note = None;
                    if self.retry.is_none() {
                        self.schedule_note();
                    }
                }
                () = due(draw), if post => {
                    self.posted.show(chat, self.started.elapsed()).await;
                    if self.posted.showing_card() {
                        self.clear_note().await;
                    }
                }
                () = self.posted.changed(), if post => {}
                () = self.answer.ready(), if answer => self.answer.draw(self.started.elapsed()).await,
            }
            if edits < MAX_EDITS && self.edits_used() >= MAX_EDITS {
                tracing::debug!(
                    name: "gateway.progress.budget.exhausted",
                    transport = %i.transport,
                    edits = MAX_EDITS,
                    "gateway.progress.budget.exhausted"
                );
            }
            if self.note.as_ref().is_some_and(|note| {
                note.generation != chat.counters.note_generation.load(Ordering::Acquire)
            }) {
                self.note = None;
                self.schedule_note();
            }
        }
    }
    fn retrying(&mut self, until: Option<Instant>) {
        self.retry = until;
        self.posted.retrying(until);
    }
    fn observe(&mut self, queued: QueuedEvent) {
        match queued.event {
            ProgressEvent::Retrying { deadline } => {
                self.retrying(Some(self.deadline.map_or(deadline, |d| d.min(deadline))))
            }
            ProgressEvent::RetryAnswered
            | ProgressEvent::ModelStep { .. }
            | ProgressEvent::Answered { .. } => self.retrying(None),
            ProgressEvent::ToolStarted { .. } => {
                if let Activity::AfterToolOr(_) = self.activity {
                    self.activity = Activity::Open
                }
            }
            ProgressEvent::Note { text, eta } => {
                if matches!(self.chat.counters.notes, Notes::Hidden | Notes::Card(_)) {
                    return;
                }
                self.note = if text.checklist().is_some() && self.posted.checklist() {
                    None
                } else {
                    Some(LiveNote {
                        text,
                        eta,
                        arrived: Instant::now(),
                        generation: queued.note_generation,
                    })
                };
            }
            ProgressEvent::Steered { .. } => {
                self.note = None;
                self.retrying(None);
            }
            ProgressEvent::ToolFinished { .. } | ProgressEvent::Attachment { .. } => {}
            ProgressEvent::Started { .. }
            | ProgressEvent::StepStarted { .. }
            | ProgressEvent::StepFinished { .. }
            | ProgressEvent::Failed { .. }
            | ProgressEvent::TextDelta { .. }
            | ProgressEvent::KeepAlive { .. }
            | ProgressEvent::Cancelled { .. }
            | ProgressEvent::Finished { .. } => return,
        }
        self.schedule_note();
    }
    fn tick(&mut self) {
        self.ticks += 1;
        self.tick = match self.ticks {
            1 => Some(30),
            2..=9 => Some(60),
            _ => None,
        }
        .map(|secs| Instant::now() + Duration::from_secs(secs));
        trace::keep_alive(self.started.elapsed(), self.ticks);
        if self
            .note
            .as_ref()
            .and_then(LiveNote::expires)
            .is_some_and(|at| at <= Instant::now())
        {
            self.note = None;
        }
        self.answer.refresh();
        if self.retry.is_none() {
            self.schedule_note();
        }
    }
    fn schedule_note(&mut self) {
        if matches!(self.activity, Activity::Open | Activity::NoteOnly)
            && !self.posted.showing_card()
            && let Some(service) = self.chat.inputs.driver.status_text()
        {
            self.note_at = if self.retry.is_none() && self.note.is_none() {
                self.shown.then(Instant::now)
            } else {
                Some(self.note_pace.next(service.min_interval()))
            };
        }
    }
    fn edits_used(&self) -> u32 {
        self.notes_sent
            + if self.posted.checklist() {
                self.posted.draws
            } else {
                0
            }
    }
    async fn show_note(&mut self) {
        self.note_at = None;
        let i = &self.chat.inputs;
        let (Some(target), Some(service)) = (&i.target, i.driver.status_text()) else {
            return;
        };
        let text = match (self.retry, &self.note) {
            (Some(until), _) => {
                ProgressText::retrying(until.saturating_duration_since(Instant::now()))
            }
            (None, Some(note)) => note.show(),
            (None, None) => return self.clear_note().await,
        };
        if self.edits_used() >= MAX_EDITS - u32::from(self.retry.is_some())
            || self.note_pace.given_up()
        {
            return;
        }
        self.shown = true;
        let result = self
            .note_pace
            .indicate(&self.chat.calls, service.show(target, &text))
            .await;
        if !matches!(result, Err(CallFailure::Skipped)) {
            self.notes_sent += 1;
        }
        if let Some(deadline) = self.retry {
            let next = self
                .note_pace
                .next(Duration::from_secs(15).max(service.min_interval()));
            self.note_at = (next < deadline).then_some(next);
        }
    }
    async fn clear_note(&mut self) {
        self.note_at = None;
        let i = &self.chat.inputs;
        if std::mem::take(&mut self.shown)
            && let (Some(target), Some(service)) = (&i.target, i.driver.status_text())
        {
            drop(
                self.note_pace
                    .update(&self.chat.calls, service.clear(target))
                    .await,
            );
            self.note_pace.reset_clock();
        }
    }
    async fn deliver(&mut self, terminal: Terminal) -> Delivery {
        let i = &self.chat.inputs;
        if !terminal.save_stop(self.chat).await {
            return Delivery::words(Words::Unsaid);
        }
        let timed_out = matches!(
            terminal,
            Terminal::Stopped(StopCause::Cancelled(CancelSource::Budget {
                limit: BudgetLimit::WallClock
            }))
        );
        let terminal = if timed_out && i.turn.repeats_timeout() {
            Terminal::Silent
        } else {
            terminal
        };
        let reminder = terminal
            .failure()
            .and_then(|reason| self.chat.take_failure_line(&reason));
        let terminal = if let Some(line) = &reminder {
            Terminal::Failed(line.clone())
        } else if matches!(terminal, Terminal::Stopped(StopCause::Cancelled(_)))
            && i.visibility.defers_activity()
            && !self.chat.calls.visible.load(Ordering::Relaxed)
            && !self.posted.visible()
            && !self.answer.visible()
        {
            Terminal::Silent
        } else {
            i.visibility.final_delivery(terminal)
        };
        self.answer.begin(&terminal);
        let phase = match &terminal {
            Terminal::Stopped(StopCause::Restarted(_)) => Some(Phase::Interrupted),
            Terminal::Silent if i.cancellation.source() == Some(CancelSource::Restart) => {
                Some(Phase::Interrupted)
            }
            Terminal::Silent if i.cancellation.source().is_none() => None,
            Terminal::Answered(_) | Terminal::Question(_) => Some(Phase::Finished),
            Terminal::Failed(_) | Terminal::Stopped(_) | Terminal::Silent => Some(Phase::Stopped),
        };
        self.posted
            .finish(self.chat, phase, self.started.elapsed())
            .await;
        self.clear_note().await;
        let restart = if let Terminal::Stopped(StopCause::Restarted(line)) = &terminal {
            Some(*line)
        } else {
            None
        };
        let edits = self.notes_sent + self.posted.draws;
        let delivered = self.answer.finish(terminal, edits, self.ticks).await;
        if timed_out && delivered.accepted() {
            let said = self.chat.accepted.lock().clone();
            i.turn.timeout_posted(said).await;
        }
        if let Some(line) = restart
            && delivered.accepted()
        {
            self.answer.remember_restart(line).await;
        }
        if let Some(text) = reminder
            && !delivered.may_have_landed()
        {
            *self.chat.reminder.lock() = Reminder::Unposted(text)
        }
        delivered
    }
}
