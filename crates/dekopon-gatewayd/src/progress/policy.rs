use std::{
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};

use dekopon_agent::{
    BudgetLimit, CancelSource, CancelVia, ProgressEvent,
    attachment::{AttachmentReference, PostError, PostReport, PostService, ReplyAttachments},
    progress::FOLLOW_ACTIVITY_DELAY,
};
use dekopon_model::{ModelText, model::LiveText};
use futures_util::future::BoxFuture;
use tokio::{
    sync::{Notify, oneshot, watch},
    time::Instant,
};

use crate::{
    config::{
        IndicatorSurface, LivenessMode, LivenessSettings, ProgressSurface, ResolvedLiveness,
        WorkingReaction,
    },
    progress::{
        KeepAlive, StopCause, UndeliveredAnswer,
        adapter::{CallLines, EVENT_QUEUE, ProgressAdapter, ProgressCounters, QueuedEvent, record},
        cancel_label,
        card::{Cards, Surface},
        live_answer::{
            self, Drawn, Finished, LiveAnswer, OPENS_AT_CHARS, Replacement, StoppedStream,
        },
        text::{LiveNote, ProgressDetail, ProgressText, RenderState, Templates},
    },
    session::{PickUp, SessionCancellation, TurnFile},
    transport::{
        ChatDriver, LivenessTarget, MAX_OUTBOUND_TEXT_BYTES, MessageDispatch, MessageRef,
        NativeStatus, OutboundReply, PostFate, ReplyTarget, Status, StreamedText, TextStream,
        TransportError,
        deadline::within,
        slack::{
            Sent, SlackReplier, StreamFailure,
            card::{Phase, Steps},
            may_not_have_attached,
            plan::Plan,
        },
    },
};

mod sign;
pub(crate) use sign::{Shown, SignInputs, WaitingSign};

const MAX_CONSECUTIVE_FAILURES: u8 = 2;
const MAX_EDITS: u32 = 60;
const RETRY_REFRESH: Duration = Duration::from_secs(15);
const STATUS_RETRY: Duration = Duration::from_secs(15);
pub(super) const CALL_DEADLINE: Duration = Duration::from_secs(2);
const DEADLINE_MISSED: &str = "deadline";

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Finalizing {
    Answer,
    Line,
}

enum EditFailure {
    Late,
    Skipped,
    Refused(&'static str),
    MayHaveLanded(TransportError),
}

impl EditFailure {
    fn of(
        edited: Result<Result<(), TransportError>, tokio::time::error::Elapsed>,
    ) -> Result<(), Self> {
        match edited {
            Ok(Ok(())) => Ok(()),
            Ok(Err(TransportError::Undelivered {
                fate: PostFate::Unconfirmed,
                source,
                ..
            })) => Err(Self::MayHaveLanded(*source)),
            Ok(Err(TransportError::ProgressCooldown)) => Err(Self::Skipped),
            Ok(Err(error)) => Err(Self::Refused(error.category())),
            Err(_elapsed) => Err(Self::Late),
        }
    }

    fn category(&self) -> &'static str {
        match self {
            Self::Late => DEADLINE_MISSED,
            Self::Skipped => TransportError::ProgressCooldown.category(),
            Self::Refused(category) => category,
            Self::MayHaveLanded(source) => source.category(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum CallFailure {
    Late,
    Skipped,
    Refused(&'static str),
}

impl CallFailure {
    pub(crate) fn category(self) -> &'static str {
        match self {
            Self::Late => DEADLINE_MISSED,
            Self::Skipped => TransportError::ProgressCooldown.category(),
            Self::Refused(category) => category,
        }
    }
}

pub(crate) async fn bounded<T>(
    call: impl std::future::Future<Output = Result<T, TransportError>>,
) -> Result<T, CallFailure> {
    match within(CALL_DEADLINE, call).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(TransportError::ProgressCooldown)) => Err(CallFailure::Skipped),
        Ok(Err(error)) => Err(CallFailure::Refused(error.category())),
        Err(_elapsed) => Err(CallFailure::Late),
    }
}

impl ProgressCounters {
    fn end_checklist_item(&self) {
        if let Some(steps) = &self.steps {
            steps.send_if_modified(|steps| {
                steps.end_item();
                false
            });
        }
        if let Some(plan) = &self.plan {
            plan.send_if_modified(|plan| {
                if let Some(plan) = plan {
                    plan.end_item();
                }
                false
            });
        }
    }

    fn skipped(&self) {
        self.cooldown_skips.fetch_add(1, Ordering::Relaxed);
    }

    async fn bounded<T>(
        &self,
        call: impl std::future::Future<Output = Result<T, TransportError>>,
    ) -> Result<T, CallFailure> {
        let outcome = bounded(call).await;
        if let Err(failure) = &outcome {
            match failure {
                CallFailure::Skipped => self.skipped(),
                CallFailure::Late | CallFailure::Refused(_) => {}
            }
        }
        outcome
    }
}

const RUNNING: u8 = 0;
const SEALED: u8 = 1;
const FINISHED: u8 = 2;

#[derive(Debug)]
pub(crate) enum Terminal {
    Answered(OutboundReply),
    Question(Box<crate::transport::slack::question::Pending>),
    Failed(String),
    Stopped(StopCause),
    Silent,
}

impl Terminal {
    fn failure(&self, templates: &Templates) -> Option<String> {
        match self {
            Self::Failed(line) => Some(line.clone()),
            Self::Stopped(
                StopCause::Cancelled(CancelSource::User { .. }) | StopCause::Restarted(_),
            )
            | Self::Answered(_)
            | Self::Question(_)
            | Self::Silent => None,
            Self::Stopped(cause) => Some(cause.line(templates)),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Visibility {
    Normal,
    Quiet,
    FollowActivity,
    FollowWork,
    QuietFollowWork,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AnswerPlace {
    Progress,
    // The progress post hangs under an older message, in a thread the answer doesn't belong to.
    Reply,
}

impl Visibility {
    fn defers_activity(self) -> bool {
        match self {
            Self::FollowActivity | Self::FollowWork | Self::QuietFollowWork => true,
            Self::Normal | Self::Quiet => false,
        }
    }

    fn draws_card(self) -> bool {
        match self {
            Self::Normal | Self::FollowWork => true,
            Self::Quiet | Self::FollowActivity | Self::QuietFollowWork => false,
        }
    }

    fn keeps_partial_on_silent(self) -> bool {
        match self {
            Self::Normal => true,
            Self::Quiet | Self::FollowActivity | Self::FollowWork | Self::QuietFollowWork => false,
        }
    }

    fn final_delivery(self, terminal: Terminal) -> Terminal {
        match (self, terminal) {
            // Only a turn that a person wrote into has this line.
            (_, terminal @ Terminal::Stopped(StopCause::Restarted(_))) => terminal,
            (Self::Quiet | Self::QuietFollowWork, Terminal::Failed(_) | Terminal::Stopped(_)) => {
                Terminal::Silent
            }
            (
                Self::Quiet
                | Self::Normal
                | Self::FollowActivity
                | Self::FollowWork
                | Self::QuietFollowWork,
                terminal @ (Terminal::Answered(_) | Terminal::Question(_) | Terminal::Silent),
            )
            | (
                Self::Normal | Self::FollowActivity | Self::FollowWork,
                terminal @ (Terminal::Failed(_) | Terminal::Stopped(_)),
            ) => terminal,
        }
    }
}

struct TerminalRequest {
    terminal: Terminal,
    done: oneshot::Sender<Delivery>,
}

struct Coordination {
    state: AtomicU8,
    changed: Notify,
    accepted: dekopon_concurrency::Mutex<Option<String>>,
    posts: dekopon_concurrency::Mutex<Posts>,
    reminder: dekopon_concurrency::Mutex<Reminder>,
}

enum Reminder {
    Absent,
    Note(String),
    Line(String),
    Unposted(String),
}

impl Default for Coordination {
    fn default() -> Self {
        Self {
            state: AtomicU8::default(),
            changed: Notify::new(),
            accepted: dekopon_concurrency::Mutex::new("progress.accepted", None),
            posts: dekopon_concurrency::Mutex::new("progress.posts", Posts::default()),
            reminder: dekopon_concurrency::Mutex::new("progress.reminder", Reminder::Absent),
        }
    }
}

#[derive(Default)]
struct Posts {
    receipts: Vec<PostReceipt>,
    sending: usize,
}

enum PostReceipt {
    Confirmed(String),
    Unclear,
}

impl Coordination {
    fn has_posts(&self) -> bool {
        !self.posts.lock().receipts.is_empty()
    }

    // Cancellation can reach the renderer before the sending thread records whether dispatch began.
    async fn posted_since(&self, count: usize) -> bool {
        let deadline = Instant::now() + CALL_DEADLINE;
        loop {
            let changed = {
                let posts = self.posts.lock();
                if posts.receipts.len() > count {
                    return true;
                }
                if posts.sending == 0 {
                    return false;
                }
                self.changed.notified()
            };
            let receipt = dekopon_concurrency::wait("progress.post_receipt", changed);
            if let Err(error) = tokio::time::timeout_at(deadline, receipt).await {
                tracing::debug!(
                    event = "gateway_post_receipt_timeout",
                    %error,
                    "gateway.post.receipt.timeout"
                );
                return true;
            }
        }
    }

    fn take_failure_line(&self, reason: &str) -> Option<String> {
        match std::mem::replace(&mut *self.reminder.lock(), Reminder::Absent) {
            Reminder::Note(note) => Some(crate::wake::reminder_text(&note, reason)),
            Reminder::Line(line) => Some(line),
            Reminder::Absent | Reminder::Unposted(_) => None,
        }
    }

    fn record_post(
        &self,
        text: &str,
        files: Vec<AttachmentReference>,
        result: &Result<(), PostError>,
    ) {
        let (text, failed): (_, &[usize]) = match result {
            Ok(()) => (text, &[]),
            Err(PostError::Partial { failed }) => (text, failed),
            Err(PostError::PartlyAccepted {
                confirmed, failed, ..
            }) => (text.get(..*confirmed).unwrap_or_default(), failed),
            Err(PostError::FilesUnclear) => {
                self.posts
                    .lock()
                    .receipts
                    .push(PostReceipt::Confirmed(text.to_owned()));
                return;
            }
            Err(
                PostError::Unclear { .. } | PostError::Unconfirmed { .. } | PostError::Interrupted,
            ) => {
                self.posts.lock().receipts.push(PostReceipt::Unclear);
                return;
            }
            Err(
                PostError::Refused { .. }
                | PostError::Rejected { .. }
                | PostError::Unavailable
                | PostError::Empty
                | PostError::TooLong
                | PostError::Stopped,
            ) => return,
        };
        let mut delivered = text.to_owned();
        for (index, file) in files.iter().enumerate() {
            if !failed.contains(&index) {
                delivered.push_str(&format!("\n[attached {file}]"));
            }
        }
        self.posts
            .lock()
            .receipts
            .push(PostReceipt::Confirmed(delivered));
    }

    fn seal(&self) {
        #[allow(
            clippy::let_underscore_must_use,
            reason = "the Err payload is the current state, and every state that loses this \
                      compare_exchange is one that already stops rendering"
        )]
        let _ = self
            .state
            .compare_exchange(RUNNING, SEALED, Ordering::AcqRel, Ordering::Acquire);
        self.changed.notify_waiters();
    }

    fn finish(&self) {
        self.state.store(FINISHED, Ordering::Release);
        self.changed.notify_waiters();
    }

    fn accept(&self, delivery: &Delivery, text: Option<String>) {
        *self.accepted.lock() = match delivery {
            Delivery::Delivered
            | Delivery::MissingAttachments(_)
            | Delivery::UnconfirmedAttachments => text,
            Delivery::Stopped { confirmed } | Delivery::Undelivered { confirmed, .. } => {
                text.filter(|_| *confirmed > 0).map(|mut text| {
                    text.truncate(*confirmed);
                    text
                })
            }
            Delivery::NotDelivered => None,
        };
    }

    fn running(&self) -> bool {
        self.state.load(Ordering::Acquire) == RUNNING
    }

    async fn finished(&self) {
        loop {
            let changed = self.changed.notified();
            if self.state.load(Ordering::Acquire) == FINISHED {
                return;
            }
            changed.await;
        }
    }
}

pub(crate) struct ProgressInputs {
    pub driver: Arc<dyn ChatDriver>,
    pub target: Option<LivenessTarget>,
    pub reply: ReplyTarget,
    pub transport: String,
    pub detail: ProgressDetail,
    pub liveness: Arc<ResolvedLiveness>,
    pub settings: LivenessSettings,
    pub keep_alive: KeepAlive,
    pub cancellation: SessionCancellation,
    pub max_duration: Option<Duration>,
    pub visibility: Visibility,
    pub answer: AnswerPlace,
    pub sign: Option<WaitingSign>,
    pub turn: Arc<TurnFile>,
}

fn active_stream<'a>(
    driver: &'a dyn ChatDriver,
    settings: LivenessSettings,
    target: Option<&LivenessTarget>,
) -> Option<&'a dyn TextStream> {
    if settings.mode == LivenessMode::Native && settings.stream && target.is_some() {
        driver.stream()
    } else {
        None
    }
}

// Slack writes the answer into a message of its own, beside whatever shows the progress.
fn writes_live_answer(
    driver: &dyn ChatDriver,
    settings: LivenessSettings,
    target: Option<&LivenessTarget>,
    reply: &ReplyTarget,
) -> bool {
    settings.mode == LivenessMode::Native
        && settings.stream
        && driver.slack().is_some()
        && target.is_some_and(|target| SlackReplier::streams_to(target, reply))
}

pub(crate) fn live_text(
    driver: &dyn ChatDriver,
    settings: LivenessSettings,
    target: Option<&LivenessTarget>,
    reply: &ReplyTarget,
) -> LiveText {
    if active_stream(driver, settings, target).is_some() {
        LiveText::default()
    } else if writes_live_answer(driver, settings, target, reply) {
        LiveText::FromChars(OPENS_AT_CHARS)
    } else {
        LiveText::Hidden
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProgressShown {
    Card,
    Line,
    Nothing,
}

impl ProgressShown {
    pub(crate) fn of(settings: &LivenessSettings) -> Self {
        match (settings.mode, settings.progress) {
            (LivenessMode::Off, _) => Self::Nothing,
            (LivenessMode::Native, ProgressSurface::Card) => Self::Card,
            // With progress off, the agent's own progress notes still show as a line.
            (
                LivenessMode::Native,
                ProgressSurface::Auto | ProgressSurface::Message | ProgressSurface::Off,
            ) => Self::Line,
        }
    }
}

// The card is all a transport set to it draws, so nothing shows where this says no.
pub(crate) fn shows_card(
    driver: &dyn ChatDriver,
    settings: &LivenessSettings,
    target: Option<&LivenessTarget>,
    detail: ProgressDetail,
    visibility: Visibility,
) -> bool {
    settings.mode == LivenessMode::Native
        && settings.progress == ProgressSurface::Card
        && detail != ProgressDetail::Off
        && visibility.draws_card()
        && target.is_some()
        && driver.slack().is_some()
}

fn shows_plan(
    driver: &dyn ChatDriver,
    settings: &LivenessSettings,
    target: Option<&LivenessTarget>,
) -> bool {
    settings.mode == LivenessMode::Native
        && settings.progress != ProgressSurface::Card
        && target.is_some()
        && driver.slack().is_some()
}

pub(crate) struct ProgressPolicy {
    coordination: Arc<Coordination>,
    counters: Arc<ProgressCounters>,
    terminal: Option<oneshot::Sender<TerminalRequest>>,
    worker: Option<tokio::task::JoinHandle<()>>,
    turn: Arc<TurnFile>,
}

impl ProgressPolicy {
    pub(crate) fn start(inputs: ProgressInputs) -> (Self, Arc<ProgressAdapter>) {
        let turn = Arc::clone(&inputs.turn);
        let coordination = Arc::new(Coordination::default());
        let (steps, cards) = if shows_card(
            inputs.driver.as_ref(),
            &inputs.settings,
            inputs.target.as_ref(),
            inputs.detail,
            inputs.visibility,
        ) {
            let (steps, taken) = watch::channel(Steps::new(inputs.detail));
            (Some(steps), Some(Cards::new(taken)))
        } else {
            (None, None)
        };
        let (plan, shown_plan) = shows_plan(
            inputs.driver.as_ref(),
            &inputs.settings,
            inputs.target.as_ref(),
        )
        .then(|| watch::channel(None))
        .unzip();
        let live_answer = writes_live_answer(
            inputs.driver.as_ref(),
            inputs.settings,
            inputs.target.as_ref(),
            &inputs.reply,
        );
        let counters = Arc::new(ProgressCounters {
            steps,
            plan,
            live_answer,
            session_renewal: session_status_renewal(inputs.driver.as_ref(), &inputs.settings),
            ..ProgressCounters::default()
        });
        let (events_tx, events_rx) =
            dekopon_concurrency::Queue::refusing("progress.events", EVENT_QUEUE);
        let card = active_stream(
            inputs.driver.as_ref(),
            inputs.settings,
            inputs.target.as_ref(),
        )
        .and_then(|stream| stream.live_card(inputs.detail));
        let (text_tx, text_rx) = watch::channel(StreamedText {
            card,
            ..StreamedText::default()
        });
        let (terminal_tx, terminal_rx) = oneshot::channel();
        let cancellation = inputs.cancellation.clone();
        let adapter = Arc::new(ProgressAdapter::new(
            inputs.transport.clone(),
            CallLines {
                driver: Arc::clone(&inputs.driver),
                reply: inputs.reply.clone(),
                trace: dekopon_agent::session_trace_parent().trace(),
            },
            events_tx,
            text_tx,
            Arc::clone(&counters),
        ));
        let counted = Arc::clone(&counters);
        let answers = Arc::clone(&counters);
        let surface = Pending {
            inputs,
            coordination: Arc::clone(&coordination),
            counters,
            plan: shown_plan,
            cards,
            live_answer: live_answer
                .then(|| LiveAnswer::new(text_rx.clone(), cancellation.clone())),
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "owner: ProgressPolicy, which joins it in terminal(); bound: EVENT_QUEUE and \
                      each driver call's timeout, and it ends once the terminal request, a \
                      cancellation or the end of coordination is handled"
        )]
        let worker = tokio::spawn(tracing::Instrument::instrument(
            async move {
                run(surface, events_rx, text_rx, terminal_rx, cancellation).await;
                let skips = counted.cooldown_skips.load(Ordering::Relaxed);
                if skips > 0 {
                    tracing::Span::current().record("progress.cooldown_skips", skips);
                }
            },
            tracing::Span::current(),
        ));
        (
            Self {
                coordination,
                counters: answers,
                terminal: Some(terminal_tx),
                worker: Some(worker),
                turn,
            },
            adapter,
        )
    }

    pub(crate) fn remind(&self, note: &str) {
        *self.coordination.reminder.lock() = Reminder::Note(note.to_owned());
    }

    pub(crate) fn fails_with(&self, line: &str) -> Terminal {
        *self.coordination.reminder.lock() = Reminder::Line(line.to_owned());
        Terminal::Failed(line.to_owned())
    }

    pub(crate) fn take_unposted_reminder(&self) -> Option<String> {
        match std::mem::replace(&mut *self.coordination.reminder.lock(), Reminder::Absent) {
            Reminder::Unposted(text) => Some(text),
            Reminder::Absent | Reminder::Note(_) | Reminder::Line(_) => None,
        }
    }

    pub(crate) fn model_answered(&self) -> bool {
        self.counters.answered.load(Ordering::Acquire)
    }

    pub(crate) fn seal(&self) {
        self.coordination.seal();
        self.counters.end_checklist_item();
    }

    pub(crate) async fn terminal(&mut self, terminal: Terminal) -> Delivery {
        let Some(sender) = self.terminal.take() else {
            return Delivery::NotDelivered;
        };
        self.seal();
        let (done, wait) = oneshot::channel();
        let mut delivered = if sender.send(TerminalRequest { terminal, done }).is_ok() {
            dekopon_concurrency::wait("progress.terminal", wait)
                .await
                .unwrap_or(Delivery::NotDelivered)
        } else {
            Delivery::NotDelivered
        };
        // The worker holds the session span; joining it lets that span end at the reply.
        if let Some(worker) = self.worker.take()
            && worker.await.is_err()
        {
            tracing::debug!(
                event = "gateway_progress_worker_failed",
                "gateway.progress.worker.failed"
            );
            // A worker that died without sending is why nothing was delivered.
            if delivered == Delivery::NotDelivered {
                delivered = Delivery::unconfirmed("progress-worker", "progress-worker".to_owned());
            }
        }
        delivered
    }

    pub(crate) fn with_posts(
        &self,
        service: PostService,
        attachments: ReplyAttachments,
        driver: Arc<dyn ChatDriver>,
        target: ReplyTarget,
        stop: dekopon_process::CancelSignal,
    ) -> ReplyAttachments {
        let coordination = Arc::clone(&self.coordination);
        let runtime = tokio::runtime::Handle::current();
        let fits = target.fits_one_message();
        let send = move |text: &str,
                         images: Vec<dekopon_agent::attachment::GeneratedImage>,
                         tree: &dekopon_process::TreeContext| {
            if !coordination.running()
                || stop.is_cancelled()
                || tree.is_cancelled()
                || tree.remaining().is_zero()
            {
                return PostError::Stopped.into();
            }
            let files = images
                .iter()
                .enumerate()
                .map(|(i, image)| image.attachment_reference(i))
                .collect();
            let reply = OutboundReply::with_images(text.to_owned(), images);
            if service != PostService::Slack {
                coordination.posts.lock().sending += 1;
                let outcome = runtime.block_on(async {
                    let mut dispatch = MessageDispatch::Preparing;
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => {}
                        () = tree.cancelled() => {}
                        result = within(
                            tree.remaining(),
                            driver.reply_with_dispatch(&target, reply, &mut dispatch),
                        ) => return match result {
                            Ok(result) => result.map_err(|error| post_failure(error, &target)),
                            Err(_elapsed) => Err(PostError::Unconfirmed { cause: "deadline".to_owned() }),
                        },
                    }
                    Err(match dispatch {
                        MessageDispatch::Preparing => PostError::Stopped,
                        MessageDispatch::Started => PostError::Interrupted,
                    })
                });
                coordination.record_post(text, files, &outcome);
                coordination.posts.lock().sending -= 1;
                if !coordination.running() {
                    coordination.changed.notify_waiters();
                }
                return PostReport {
                    messages: Vec::new(),
                    rate_limit_wait: Duration::ZERO,
                    outcome,
                };
            }
            let Some(slack) = driver.slack() else {
                return PostError::Unavailable.into();
            };
            let mut sent = Sent::default();
            let outcome = runtime.block_on(async {
                tokio::select! {
                    biased;
                    result = within(
                        tree.remaining(),
                        slack.post_now(&target, reply, &stop, &mut sent),
                    ) => {
                        result.unwrap_or(Err(PostError::Unclear {
                            cause: "deadline",
                            files: sent.files,
                        }))
                    }
                    () = tree.cancelled() => Err(PostError::Unclear {
                        cause: "cancelled",
                        files: sent.files,
                    }),
                }
            });
            coordination.record_post(text, files, &outcome);
            let rate_limit_wait = sent.rate_limit_wait;
            // The post has landed by now, so running out of time here only leaves it unnamed.
            let mut messages = Vec::new();
            runtime.block_on(async {
                tokio::select! {
                    biased;
                    _ = within(
                        tree.remaining(),
                        slack.name_posts(&target, sent, &mut messages),
                    ) => {}
                    () = stop.cancelled() => {}
                    () = tree.cancelled() => {}
                }
            });
            PostReport {
                messages,
                rate_limit_wait,
                outcome,
            }
        };
        match service {
            PostService::Slack => attachments.with_post(MAX_OUTBOUND_TEXT_BYTES, send),
            PostService::Discord | PostService::WhatsApp => {
                attachments.with_service_post(service, fits, send)
            }
        }
    }

    pub(crate) fn posted_text(&self) -> Option<String> {
        let posts = self.coordination.posts.lock();
        let confirmed = posts
            .receipts
            .iter()
            .filter_map(|receipt| match receipt {
                PostReceipt::Confirmed(text) => Some(text.as_str()),
                PostReceipt::Unclear => None,
            })
            .collect::<Vec<_>>();
        (!confirmed.is_empty()).then(|| confirmed.join("\n\n"))
    }

    pub(crate) fn restart_line(&self) -> Option<PickUp> {
        self.turn.restart_line()
    }

    pub(crate) fn restarted(&self) -> Terminal {
        restarted(&self.turn)
    }

    pub(crate) fn shown_answer(&self) -> Option<String> {
        self.coordination.accepted.lock().clone()
    }

    pub(crate) fn accepted_text(&self) -> Option<String> {
        let answer = self.shown_answer();
        match (self.posted_text(), answer) {
            (Some(posts), Some(answer)) => Some(format!("{posts}\n\n{answer}")),
            (posts, answer) => posts.or(answer),
        }
    }
}

fn post_failure(error: TransportError, target: &ReplyTarget) -> PostError {
    let service = target.service();
    dekopon_core::error_event!(
        event: "gateway_post_failed",
        class: error.category(),
        service,
        error = dekopon_core::cause_chain(&error)
    );
    let reason = |error: &TransportError| {
        if let (
            ReplyTarget::WhatsApp { .. },
            TransportError::ReplyRefused {
                service_code: Some(131047),
                ..
            },
        ) = (target, error)
        {
            "WhatsApp said 131047, the 24-hour reply window has closed".to_owned()
        } else if let TransportError::Request(source) = error
            && source
                .downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_timeout)
        {
            format!("{service} timed out")
        } else {
            UndeliveredAnswer::said(error, service)
        }
    };
    if let TransportError::PartialDelivery {
        confirmed,
        failed_attachments,
        source,
    } = error
    {
        return PostError::PartlyAccepted {
            confirmed,
            unconfirmed: UnsentFiles::unconfirmed_index(source.fate(), &failed_attachments),
            failed: failed_attachments,
            cause: reason(&source),
        };
    }
    let cause = reason(&error);
    match error.fate() {
        PostFate::Refused => PostError::Rejected { cause },
        PostFate::Unconfirmed => PostError::Unconfirmed { cause },
    }
}

impl Drop for ProgressPolicy {
    fn drop(&mut self) {
        self.counters.end_checklist_item();
        self.coordination.finish();
    }
}

#[derive(Debug, Default)]
struct Breaker {
    failures: u8,
    tripped: bool,
}

impl Breaker {
    fn allows(&self) -> bool {
        !self.tripped
    }

    fn succeeded(&mut self) {
        self.failures = 0;
    }

    fn failed(&mut self, transport: &str, primitive: &'static str, failure: CallFailure) {
        self.observed(transport, primitive, failure, MAX_CONSECUTIVE_FAILURES);
    }

    fn orphaned(&mut self, transport: &str, primitive: &'static str) {
        self.observed(transport, primitive, CallFailure::Late, 1);
    }

    fn observed(
        &mut self,
        transport: &str,
        primitive: &'static str,
        failure: CallFailure,
        ceiling: u8,
    ) {
        let category = failure.category();
        match failure {
            CallFailure::Skipped => return,
            CallFailure::Late | CallFailure::Refused(_) => tracing::debug!(
                event = "gateway_progress_rendered",
                transport = %transport,
                primitive,
                outcome = "error",
                category,
                "gateway.progress.rendered"
            ),
        }
        self.failures = self.failures.saturating_add(1);
        if self.failures >= ceiling && !self.tripped {
            self.tripped = true;
            tracing::debug!(
                event = "gateway_progress_degraded",
                transport = %transport,
                primitive,
                category,
                "gateway.progress.degraded"
            );
        }
    }
}

#[derive(Debug, Default)]
struct Breakers {
    typing: Breaker,
    status: Breaker,
    status_text: Breaker,
    reaction: Breaker,
    progress: Breaker,
    stream: Breaker,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Line {
    Plan,
    Status,
    KeepAlive,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StatusTextState {
    Waiting,
    Showing,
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
}

struct Deadline(Option<Instant>);

impl Deadline {
    async fn fired(&mut self) {
        match self.0 {
            Some(at) => {
                tokio::time::sleep_until(at).await;
                self.0 = None;
            }
            None => std::future::pending().await,
        }
    }
}

struct Schedule<T> {
    next: Instant,
    every: Duration,
    pending: Option<T>,
}

impl<T> Schedule<T> {
    fn new(now: Instant) -> Self {
        Self {
            next: now,
            every: Duration::ZERO,
            pending: None,
        }
    }

    fn arm(&mut self, from: Instant, every: Duration, value: T) {
        self.every = every;
        self.next = from + self.every;
        self.pending = Some(value);
    }

    fn cooldown(&mut self, every: Duration) {
        self.every = every;
        self.next = Instant::now() + self.every;
        self.clear();
    }

    fn ready(&mut self, value: T) -> Option<T> {
        if Instant::now() < self.next {
            self.pending = Some(value);
            None
        } else {
            self.clear();
            Some(value)
        }
    }

    fn clear(&mut self) {
        self.pending = None;
    }

    async fn due(&self) {
        match &self.pending {
            Some(_) if Instant::now() >= self.next => {}
            Some(_) => tokio::time::sleep_until(self.next).await,
            None => std::future::pending().await,
        }
    }
}

struct Pending {
    inputs: ProgressInputs,
    coordination: Arc<Coordination>,
    counters: Arc<ProgressCounters>,
    plan: Option<watch::Receiver<Option<Plan>>>,
    cards: Option<Cards>,
    live_answer: Option<LiveAnswer>,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum UnsentFiles {
    All(PostFate),
    // Part of the reply arrived, all but these files included.
    Only(Vec<usize>),
}

impl UnsentFiles {
    pub(crate) fn unconfirmed_index(fate: PostFate, failed: &[usize]) -> Option<usize> {
        match fate {
            PostFate::Unconfirmed => failed.first().copied(),
            PostFate::Refused => None,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Delivery {
    NotDelivered,
    Stopped {
        confirmed: usize,
    },
    Undelivered {
        confirmed: usize,
        cause: &'static str,
        answer: UndeliveredAnswer,
        files: UnsentFiles,
    },
    Delivered,
    MissingAttachments(Vec<usize>),
    UnconfirmedAttachments,
}

impl Delivery {
    pub(crate) fn accepted(&self) -> bool {
        match self {
            Self::Delivered | Self::MissingAttachments(_) | Self::UnconfirmedAttachments => true,
            Self::Stopped { .. } | Self::Undelivered { .. } | Self::NotDelivered => false,
        }
    }

    pub(crate) fn may_have_landed(&self) -> bool {
        match self {
            Self::Delivered | Self::MissingAttachments(_) | Self::UnconfirmedAttachments => true,
            Self::Stopped { confirmed } => *confirmed > 0,
            Self::Undelivered {
                confirmed,
                answer,
                files,
                ..
            } => {
                *confirmed > 0
                    || match (answer.fate, files) {
                        (PostFate::Unconfirmed, _) | (PostFate::Refused, UnsentFiles::Only(_)) => {
                            true
                        }
                        (PostFate::Refused, UnsentFiles::All(_)) => false,
                    }
            }
            Self::NotDelivered => false,
        }
    }

    fn unconfirmed(cause: &'static str, said: String) -> Self {
        Self::Undelivered {
            confirmed: 0,
            cause,
            answer: UndeliveredAnswer {
                fate: PostFate::Unconfirmed,
                rest: false,
                said,
            },
            files: UnsentFiles::All(PostFate::Refused),
        }
    }

    pub(crate) fn failure(&self) -> Option<&'static str> {
        match self {
            Self::Undelivered { cause, .. } => Some(cause),
            Self::NotDelivered
            | Self::Stopped { .. }
            | Self::Delivered
            | Self::MissingAttachments(_)
            | Self::UnconfirmedAttachments => None,
        }
    }

    pub(crate) fn of(result: Result<(), TransportError>, service: &str) -> Self {
        match result {
            Ok(()) => Self::Delivered,
            Err(error) => {
                let category = error.category();
                let fate = error.fate();
                let lost = |confirmed, source: &TransportError, files| Self::Undelivered {
                    confirmed,
                    cause: source.category(),
                    answer: UndeliveredAnswer {
                        fate,
                        rest: confirmed > 0,
                        said: UndeliveredAnswer::said(source, service),
                    },
                    files,
                };
                let causes = dekopon_core::cause_chain(&error);
                let mut cause = None;
                let mut service_code = None;
                let mut status = None;
                let delivery = match error {
                    TransportError::AnswerStopped { confirmed } => {
                        return Self::Stopped { confirmed };
                    }
                    TransportError::Undelivered {
                        confirmed,
                        files,
                        source,
                        ..
                    } => {
                        cause = Some(source.category());
                        lost(confirmed, &source, UnsentFiles::All(files))
                    }
                    TransportError::AttachmentsMissing { failed } => {
                        Self::MissingAttachments(failed)
                    }
                    TransportError::AttachmentsUnconfirmed => Self::UnconfirmedAttachments,
                    TransportError::PartialDelivery {
                        confirmed,
                        failed_attachments,
                        source,
                    } => {
                        cause = Some(source.category());
                        if let TransportError::ReplyRefused {
                            status: http,
                            service_code: code,
                        } = *source
                        {
                            status = Some(http);
                            service_code = code;
                        }
                        lost(confirmed, &source, UnsentFiles::Only(failed_attachments))
                    }
                    TransportError::Attachment(_)
                    | TransportError::AttachmentTask { .. }
                    | TransportError::AssetType { .. }
                    | TransportError::MediaSend(_)
                    | TransportError::MissingCredential { .. }
                    | TransportError::EmptyCredential { .. }
                    | TransportError::NonUtf8Credential { .. }
                    | TransportError::Request(_)
                    | TransportError::MediaUpload(_)
                    | TransportError::Service { .. }
                    | TransportError::ReplyRefused { .. }
                    | TransportError::SessionStartLimit { .. }
                    | TransportError::RestCooldown
                    | TransportError::ProgressCooldown
                    | TransportError::AssetTooLarge { .. }
                    | TransportError::AssetRefused { .. }
                    | TransportError::DisallowedIntents
                    | TransportError::Response
                    | TransportError::MalformedResponse(_)
                    | TransportError::ConnectTimeout
                    | TransportError::RecoveryExhausted { .. }
                    | TransportError::IdentityChanged
                    | TransportError::Closed
                    | TransportError::Io(_)
                    | TransportError::InsecureSocket { .. }
                    | TransportError::Subject(_)
                    | TransportError::Entropy(_) => lost(0, &error, UnsentFiles::All(fate)),
                };
                dekopon_core::error_event!(
                    event: "gateway_reply_failed",
                    class: category,
                    cause,
                    service_code,
                    http.response.status_code = status,
                    error = causes
                );
                delivery
            }
        }
    }
}

impl Pending {
    async fn open(self, text: watch::Receiver<StreamedText>, now: Instant) -> Live {
        let mut live = self.live(text, now);
        live.schedule_keep_alive(now);
        if !live.visibility.defers_activity() {
            live.open_indicators().await;
        }
        live
    }

    fn ready(self, text: watch::Receiver<StreamedText>) -> Live {
        self.live(text, Instant::now())
    }

    fn live(self, text: watch::Receiver<StreamedText>, now: Instant) -> Live {
        let mut live = Live::new(self.inputs, self.coordination, self.counters, text, now);
        live.plan = self.plan;
        live.cards = self.cards;
        live.live_answer = self.live_answer;
        live
    }
}

enum Reaction {
    Idle,
    Adding(BoxFuture<'static, Option<Result<(), CallFailure>>>),
    Finished(Result<(), CallFailure>),
}

#[derive(Default)]
struct Position {
    steers: u32,
    posts: usize,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "the existing renderer independently tracks each native surface's attempted writes"
)]
struct Live {
    cancellation: SessionCancellation,
    turn: Arc<TurnFile>,
    driver: Arc<dyn ChatDriver>,
    target: Option<LivenessTarget>,
    reply: ReplyTarget,
    transport: String,
    detail: ProgressDetail,
    liveness: Arc<ResolvedLiveness>,
    settings: LivenessSettings,
    keep_alive: KeepAlive,
    coordination: Arc<Coordination>,
    counters: Arc<ProgressCounters>,
    state: RenderState,
    started: Instant,
    deadline: Option<Instant>,
    retry_until: Option<Instant>,
    retry_refresh: Deadline,
    message: Option<MessageRef>,
    plan: Option<watch::Receiver<Option<Plan>>>,
    cards: Option<Cards>,
    live_answer: Option<LiveAnswer>,
    position_at_post: Position,
    streaming: bool,
    visibility: Visibility,
    answer: AnswerPlace,
    activity: Activity,
    text: watch::Receiver<StreamedText>,
    posted_on_text: bool,
    typing: Schedule<()>,
    keep_alive_schedule: Schedule<()>,
    keep_alives: u32,
    edits: u32,
    budget_reported: bool,
    edit: Schedule<Line>,
    stream: Schedule<()>,
    breakers: Breakers,
    indicator_active: bool,
    status_renewal: Deadline,
    status_attempted: bool,
    status_active: bool,
    status_text: StatusTextState,
    reaction: Reaction,
    sent: Option<String>,
    preview: Option<Preview>,
    sign: Option<WaitingSign>,
}

enum Preview {
    Removed(String),
    Stopped(MessageRef, String),
}

impl Live {
    fn new(
        inputs: ProgressInputs,
        coordination: Arc<Coordination>,
        counters: Arc<ProgressCounters>,
        text: watch::Receiver<StreamedText>,
        now: Instant,
    ) -> Self {
        Self {
            cancellation: inputs.cancellation,
            turn: inputs.turn,
            driver: inputs.driver,
            target: inputs.target,
            reply: inputs.reply,
            transport: inputs.transport,
            detail: inputs.detail,
            liveness: inputs.liveness,
            settings: inputs.settings,
            keep_alive: inputs.keep_alive,
            coordination,
            state: RenderState::default(),
            started: now,
            deadline: inputs.max_duration.map(|duration| now + duration),
            retry_until: None,
            retry_refresh: Deadline(None),
            message: None,
            plan: None,
            cards: None,
            live_answer: None,
            position_at_post: Position::default(),
            streaming: false,
            visibility: inputs.visibility,
            answer: inputs.answer,
            activity: match inputs.visibility {
                Visibility::Normal | Visibility::Quiet => Activity::Open,
                Visibility::FollowActivity => Activity::AfterToolOr(now + FOLLOW_ACTIVITY_DELAY),
                Visibility::FollowWork | Visibility::QuietFollowWork => {
                    if counters.session_renewal.is_some() {
                        Activity::OnAcceptance
                    } else {
                        Activity::NoteOnly
                    }
                }
            },
            counters,
            text,
            posted_on_text: false,
            typing: Schedule::new(now),
            keep_alive_schedule: Schedule::new(now),
            keep_alives: 0,
            edits: 0,
            budget_reported: false,
            edit: Schedule::new(now),
            stream: Schedule::new(now),
            breakers: Breakers::default(),
            indicator_active: false,
            status_renewal: Deadline(None),
            status_attempted: false,
            status_active: false,
            status_text: StatusTextState::Waiting,
            reaction: Reaction::Idle,
            sent: None,
            preview: None,
            sign: inputs.sign,
        }
    }

    fn position(&self) -> Position {
        Position {
            steers: self.counters.steers.load(Ordering::Relaxed),
            posts: self.coordination.posts.lock().receipts.len(),
        }
    }

    fn native(&self) -> bool {
        self.settings.mode == LivenessMode::Native && self.target.is_some()
    }

    fn plan_started(&self) -> bool {
        self.plan
            .as_ref()
            .is_some_and(|plan| plan.borrow().is_some())
    }

    fn streams(&self) -> bool {
        active_stream(self.driver.as_ref(), self.settings, self.target.as_ref()).is_some()
    }

    fn writes_progress(&self) -> bool {
        self.native()
            && !self.draws_card()
            && !self.streams()
            && (self.plan_started()
                || (self.state.note.is_some()
                    && (!self.settings.status_text || self.detail == ProgressDetail::Off))
                || (self.detail != ProgressDetail::Off
                    && match self.settings.progress {
                        ProgressSurface::Off | ProgressSurface::Card => false,
                        ProgressSurface::Message => true,
                        ProgressSurface::Auto => {
                            !self.indicator_active
                                || (self.retry_until.is_some() && !self.settings.status_text)
                                || self.message.is_some()
                                || self.cancel_control()
                        }
                    }))
    }

    fn draws_card(&self) -> bool {
        self.settings.progress == ProgressSurface::Card
    }

    fn cancel_control(&self) -> bool {
        self.settings.cancel_button && self.driver.cancel_button().is_some()
    }

    fn clear_obsolete_note(&mut self) -> bool {
        if self.state.note.as_ref().is_some_and(|note| {
            note.generation != self.counters.note_generation.load(Ordering::Acquire)
        }) {
            self.state.note = None;
            true
        } else {
            false
        }
    }

    fn clear_retry(&mut self) {
        if let Some(cards) = &mut self.cards {
            cards.retrying(None);
        }
        self.retry_refresh.0 = None;
        self.retry_until = None;
    }

    async fn on_event(&mut self, queued: QueuedEvent) {
        let QueuedEvent {
            event,
            note_generation,
        } = queued;
        match event {
            ProgressEvent::Started { max_steps, .. } => {
                self.state.of = max_steps;
            }
            ProgressEvent::Retrying { deadline } => {
                self.retry_until = Some(self.deadline.map_or(deadline, |turn| turn.min(deadline)));
                if let Some(cards) = &mut self.cards {
                    cards.retrying(self.retry_until);
                }
                self.render(Line::Status, true).await;
            }
            ProgressEvent::RetryAnswered => {
                self.clear_retry();
                self.render(Line::Status, false).await;
            }
            ProgressEvent::ModelTurn { turn, of } => {
                self.clear_retry();
                self.state.turn = turn;
                self.state.of = of;
                self.render(Line::Status, false).await;
            }
            ProgressEvent::Answered { tool_calls, .. } => {
                self.clear_retry();
                self.state.word = None;
                self.render(Line::Status, tool_calls > 0).await;
            }
            ProgressEvent::ToolStarted {
                word,
                calls_used,
                calls_max,
                ..
            } => {
                self.state.set_word(word.as_str());
                self.state.calls = calls_used;
                self.state.calls_max = calls_max;
                match self.activity {
                    Activity::AfterToolOr(_) => {
                        self.activity = Activity::Open;
                        self.open_indicators().await;
                    }
                    Activity::Open | Activity::OnAcceptance | Activity::NoteOnly => {}
                }
                self.render(Line::Status, true).await;
            }
            ProgressEvent::StepStarted { .. } | ProgressEvent::StepFinished { .. } => {}
            ProgressEvent::ToolFinished { .. } => {
                self.state.word = None;
                self.render(Line::Status, false).await;
            }
            ProgressEvent::Attachment { .. } => self.render(Line::Status, false).await,
            ProgressEvent::Note { .. } if self.draws_card() => {}
            ProgressEvent::Note { text, eta } => {
                if self.plan_started() {
                    self.state.note = None;
                    if self
                        .plan
                        .as_ref()
                        .is_some_and(|plan| plan.has_changed().is_ok_and(|changed| changed))
                    {
                        self.render(Line::Plan, true).await;
                    }
                    return;
                }
                if note_generation != self.counters.note_generation.load(Ordering::Acquire) {
                    return;
                }
                self.state.note = Some(LiveNote {
                    text,
                    eta,
                    arrived: Instant::now(),
                    generation: note_generation,
                });
                self.render(Line::Status, true).await;
            }
            ProgressEvent::Steered { .. } => {
                self.clear_retry();
                self.state.note = None;
                self.render(Line::Status, false).await;
            }
            ProgressEvent::Failed { .. }
            | ProgressEvent::TextDelta { .. }
            | ProgressEvent::KeepAlive { .. }
            | ProgressEvent::Cancelled { .. }
            | ProgressEvent::Finished { .. } => {}
        }
    }

    async fn open_indicators(&mut self) {
        if !self.native() || !self.coordination.running() {
            return;
        }
        if let Some(sign) = self.sign.take() {
            self.take_over(sign).await;
        }
        let reacted = match self.reaction {
            Reaction::Idle => false,
            Reaction::Adding(_) | Reaction::Finished(_) => true,
        };
        if self.settings.working == WorkingReaction::On && !reacted {
            let reaction = self.open_reaction();
            let (outcome, ()) = tokio::join!(biased; reaction, self.open_status_and_typing());
            self.observe_reaction(outcome);
        } else {
            self.open_status_and_typing().await;
            self.fallback_reaction().await;
        }
    }

    async fn open_status_and_typing(&mut self) {
        let auto = self.settings.progress == ProgressSurface::Auto;
        if !auto && self.settings.typing == IndicatorSurface::Auto {
            self.renew_typing().await;
        }
        self.show_working().await;
        if auto && self.settings.typing == IndicatorSurface::Auto && !self.status_active {
            self.renew_typing().await;
        }
    }

    async fn fallback_reaction(&mut self) {
        match self.reaction {
            Reaction::Idle => {}
            Reaction::Adding(_) | Reaction::Finished(_) => return,
        }
        if self.settings.working == WorkingReaction::Auto && !self.indicator_active {
            let outcome = self.open_reaction().await;
            self.observe_reaction(outcome);
        }
    }

    fn open_reaction(&self) -> impl Future<Output = Reaction> + use<> {
        let driver = Arc::clone(&self.driver);
        let target = self.target.clone();
        let coordination = Arc::clone(&self.coordination);
        let cancellation = self.cancellation.clone();
        let counters = Arc::clone(&self.counters);
        async move {
            let Some(target) = target else {
                return Reaction::Idle;
            };
            let mut call = Box::pin(async move {
                let reaction = driver.reaction()?;
                Some(counters.bounded(reaction.set(&target, true)).await)
            });
            let changed = coordination.changed.notified();
            if !coordination.running() {
                return Reaction::Idle;
            }
            tokio::select! {
                biased;
                outcome = &mut call => outcome.map_or(Reaction::Idle, Reaction::Finished),
                () = changed => Reaction::Adding(call),
                () = cancellation.cancelled() => Reaction::Adding(call),
            }
        }
    }

    fn observe_reaction(&mut self, reaction: Reaction) {
        match reaction {
            Reaction::Finished(outcome) => {
                self.indicator_active |= outcome.is_ok();
                self.observe(outcome, "reaction");
            }
            Reaction::Idle | Reaction::Adding(_) => {}
        }
        self.reaction = reaction;
    }

    async fn on_text(&mut self) {
        if self.visibility.defers_activity() {
            return;
        }
        if self.text.borrow().is_empty() {
            self.stream.clear();
            return;
        }
        if self.streams() {
            self.flush_stream().await;
            return;
        }
        if !self.posted_on_text {
            self.posted_on_text = true;
            if self.message.is_none() && self.status_text == StatusTextState::Waiting {
                self.render(Line::Status, true).await;
            }
        }
    }

    async fn keep_alive_due(&mut self) {
        let now = Instant::now();
        self.keep_alives = self.keep_alives.saturating_add(1);
        self.schedule_keep_alive(now);
        let elapsed = now.saturating_duration_since(self.started);
        record(&ProgressEvent::KeepAlive {
            elapsed,
            count: self.keep_alives,
        });
        if self.state.note.as_ref().is_some_and(|note| {
            now.saturating_duration_since(note.arrived)
                > note
                    .eta
                    .map_or(Duration::from_secs(120), |eta| eta.saturating_mul(2))
        }) {
            self.state.note = None;
        }
        if self.text.borrow().card.is_some() && !self.visibility.defers_activity() {
            self.flush_stream().await;
        } else {
            self.render(Line::KeepAlive, true).await;
        }
    }

    async fn renew_typing(&mut self) {
        if !self.coordination.running() || !self.breakers.typing.allows() {
            self.typing.clear();
            return;
        }
        let Some(target) = self.target.clone() else {
            self.typing.clear();
            return;
        };
        let driver = Arc::clone(&self.driver);
        let Some(typing) = driver.typing() else {
            self.typing.clear();
            return;
        };
        let outcome = self.counters.bounded(typing.renew(&target)).await;
        self.indicator_active |= outcome.is_ok();
        self.observe(outcome, "typing");
        if !self.breakers.typing.allows() {
            self.indicator_active = self.status_active;
            self.fallback_reaction().await;
        }
        if self.breakers.typing.allows() {
            self.typing.arm(Instant::now(), typing.renew_every(), ());
        } else {
            self.typing.clear();
        }
    }

    fn schedule_keep_alive(&mut self, from: Instant) {
        let keep_alive = &self.keep_alive;
        if self.keep_alives >= keep_alive.max {
            self.keep_alive_schedule.clear();
            return;
        }
        let fired = self.keep_alives as usize;
        let gap = match keep_alive.at.get(fired) {
            Some(offset) => {
                let previous = fired
                    .checked_sub(1)
                    .and_then(|index| keep_alive.at.get(index))
                    .copied()
                    .unwrap_or_default();
                offset.saturating_sub(previous)
            }
            None => keep_alive.every,
        };
        self.keep_alive_schedule.arm(from, gap, ());
    }

    async fn render(&mut self, line: Line, allow_post: bool) {
        self.clear_obsolete_note();
        if self.draws_card() {
            return;
        }
        if !self.coordination.running() || (self.plan_started() && line != Line::Plan) {
            return;
        }
        match self.activity {
            Activity::AfterToolOr(_) | Activity::OnAcceptance => return,
            Activity::NoteOnly
                if !self.plan_started() && self.state.note.is_none() && self.message.is_none() =>
            {
                return;
            }
            Activity::Open | Activity::NoteOnly => {}
        }
        if self.counters.session_renewal.is_some()
            && !self.plan_started()
            && self.state.note.is_none()
            && self.retry_until.is_none()
        {
            self.edit.clear();
            self.clear_status_text().await;
            if !self.streaming {
                self.discard().await;
            }
            return;
        }
        let driver = Arc::clone(&self.driver);
        let status_text = if self.native()
            && self.detail != ProgressDetail::Off
            && self.settings.status_text
            && !self.writes_progress()
            && (self.state.note.is_some()
                || self.retry_until.is_some()
                || self.status_text != StatusTextState::Waiting)
        {
            driver.status_text()
        } else {
            None
        };
        if self.status_text != StatusTextState::Waiting && status_text.is_none() {
            self.clear_status_text().await;
        }
        if !self.writes_progress() && status_text.is_none() {
            return;
        }
        let Some(target) = self.target.clone() else {
            return;
        };
        let progress = driver.progress();
        let min_interval = if let Some(status_text) = status_text {
            if !self.breakers.status_text.allows() {
                return;
            }
            status_text.min_interval()
        } else {
            if !self.breakers.progress.allows() {
                return;
            }
            let Some(progress) = progress else { return };
            if self.message.is_none() && !allow_post {
                return;
            }
            progress.limits().min_edit_interval
        };
        let now = Instant::now();
        if (self.message.is_some() || self.status_text != StatusTextState::Waiting)
            && self.edit.ready(line).is_none()
        {
            return;
        }
        if self.retry_until.is_some() && self.edits == MAX_EDITS - 1 {
            self.edit.clear();
            return;
        }
        if self.edits >= MAX_EDITS {
            if !self.budget_reported {
                self.budget_reported = true;
                tracing::debug!(
                    event = "gateway_progress_budget_exhausted",
                    transport = %self.transport,
                    edits = self.edits,
                    "gateway.progress.budget.exhausted"
                );
            }
            self.edit.clear();
            return;
        }
        self.edit.clear();
        self.state.elapsed = now.saturating_duration_since(self.started);
        let text = self.line(line);
        let creating = status_text.is_none() && self.message.is_none();
        if creating {
            self.position_at_post = self.position();
        }
        let outcome = if let Some(status_text) = status_text {
            self.status_text = StatusTextState::Showing;
            self.counters
                .bounded(status_text.show(&target, &text))
                .await
                .map(|()| None)
        } else {
            let Some(progress) = progress else { return };
            let cancel = self.cancel_control();
            match self.message.clone() {
                Some(message) => self
                    .counters
                    .bounded(progress.edit(&message, &text, cancel))
                    .await
                    .map(|()| None),
                None => self
                    .counters
                    .bounded(progress.post(&target, &text, cancel))
                    .await
                    .map(Some),
            }
        };
        self.edit.cooldown(min_interval);
        if let Some(deadline) = self.retry_until {
            let next = Instant::now() + RETRY_REFRESH.max(min_interval);
            self.retry_refresh.0 = (next < deadline).then_some(next);
        }
        if !matches!(outcome, Err(CallFailure::Skipped)) {
            self.edits = self.edits.saturating_add(1);
        }
        let (breaker, primitive) = if status_text.is_some() {
            (&mut self.breakers.status_text, "status_text")
        } else {
            (&mut self.breakers.progress, "progress")
        };
        match outcome {
            Ok(posted) => {
                breaker.succeeded();
                if let Some(message) = posted {
                    self.message = Some(message);
                }
                tracing::debug!(
                    event = "gateway_progress_rendered",
                    transport = %self.transport,
                    primitive,
                    outcome = "ok",
                    "gateway.progress.rendered"
                );
            }
            Err(CallFailure::Late) if creating => breaker.orphaned(&self.transport, primitive),
            Err(failure) => breaker.failed(&self.transport, primitive, failure),
        }
    }

    async fn show_working(&mut self) {
        let driver = Arc::clone(&self.driver);
        if let (Some(target), Some(status)) =
            (&self.target, native_status(&*driver, &self.settings))
        {
            self.status_attempted = true;
            let outcome = self
                .counters
                .bounded(status.set(target, Status::Working))
                .await;
            self.status_active = outcome.is_ok();
            self.indicator_active |= self.status_active;
            self.observe(outcome, "status");
            self.status_renewal.0 = self
                .counters
                .session_renewal
                .map(|every| next_status(every, outcome));
        }
    }

    async fn clear_status_text(&mut self) {
        if self.status_text == StatusTextState::Waiting {
            return;
        }
        self.status_text = StatusTextState::Waiting;
        let driver = Arc::clone(&self.driver);
        if let (Some(target), Some(status_text)) = (&self.target, driver.status_text()) {
            let outcome = self.counters.bounded(status_text.clear(target)).await;
            self.observe(outcome, "status_text");
        }
    }

    fn line(&mut self, line: Line) -> ProgressText {
        if let Some(plan) = &mut self.plan
            && let Some(plan) = plan.borrow_and_update().clone()
        {
            return ProgressText::from(plan);
        }
        if let Some(deadline) = self.retry_until {
            return ProgressText::retrying(deadline.saturating_duration_since(Instant::now()));
        }
        let templates = &self.liveness.templates;
        if let Some(note) = &self.state.note {
            return if note.eta.is_some() {
                templates.note_eta(self.detail, &self.state)
            } else {
                templates.note(self.detail, &self.state)
            };
        }
        match line {
            Line::KeepAlive => templates.keep_alive(self.detail, &self.state),
            Line::Status if self.state.word.is_some() => templates.tool(self.detail, &self.state),
            Line::Status | Line::Plan => templates.working(self.detail, &self.state),
        }
    }

    async fn flush_stream(&mut self) {
        if !self.streams() || !self.coordination.running() || !self.breakers.stream.allows() {
            self.stream.clear();
            return;
        }
        if self.stream.ready(()).is_none() {
            return;
        }
        let Some(target) = self.target.clone() else {
            self.stream.clear();
            return;
        };
        let driver = Arc::clone(&self.driver);
        let Some(stream) = driver.stream() else {
            self.stream.clear();
            return;
        };
        let limits = stream.limits();
        let Some(text) = streamed_render(
            &self.text.borrow(),
            limits.max_chars,
            self.started.elapsed(),
        ) else {
            self.stream.clear();
            return;
        };
        let chars = text.text.as_str().chars().count();
        let cancel = self.cancel_control();
        let creating = self.message.is_none();
        if creating {
            self.position_at_post = self.position();
        }
        let outcome = self
            .counters
            .bounded(stream.show(&target, self.message.as_ref(), &text, cancel))
            .await;
        self.stream.clear();
        self.stream.cooldown(limits.min_interval);
        match outcome {
            Ok(message) => {
                self.breakers.stream.succeeded();
                self.message = Some(message);
                self.streaming = true;
                tracing::debug!(
                    event = "gateway_progress_rendered",
                    transport = %self.transport,
                    primitive = "stream",
                    outcome = "ok",
                    chars,
                    "gateway.progress.rendered"
                );
            }
            Err(CallFailure::Late) if creating => {
                self.breakers.stream.orphaned(&self.transport, "stream");
            }
            Err(failure) => self
                .breakers
                .stream
                .failed(&self.transport, "stream", failure),
        }
    }

    async fn terminal(mut self, terminal: Terminal) -> Delivery {
        let timed_out = matches!(
            terminal,
            Terminal::Stopped(StopCause::Cancelled(CancelSource::Budget {
                limit: BudgetLimit::WallClock
            }))
        );
        let terminal = if timed_out && self.turn.repeats_timeout() {
            Terminal::Silent
        } else {
            terminal
        };
        let failure = terminal.failure(&self.liveness.templates);
        let reminder = failure.and_then(|reason| self.coordination.take_failure_line(&reason));
        let terminal = match terminal {
            Terminal::Failed(_) | Terminal::Stopped(_) if let Some(text) = &reminder => {
                Terminal::Failed(text.clone())
            }
            Terminal::Stopped(StopCause::Cancelled(_))
                if self.visibility.defers_activity()
                    && self.message.is_none()
                    && !self.indicator_active
                    && self.status_text == StatusTextState::Waiting =>
            {
                Terminal::Silent
            }
            terminal @ (Terminal::Answered(_)
            | Terminal::Question(_)
            | Terminal::Failed(_)
            | Terminal::Stopped(_)
            | Terminal::Silent) => self.visibility.final_delivery(terminal),
        };
        self.coordination.seal();
        self.counters.end_checklist_item();
        // Slack may hold back the card or a partial's removal, and a Stop then still ends the answer.
        if let Terminal::Answered(reply) = &terminal
            && !self.ends_in_stream(&terminal)
            && (self.live_answer.is_some()
                || (self.cards.is_some()
                    && self.message.is_none()
                    && self.driver.text_posts(reply).is_some()))
        {
            self.cancellation.start_delivery();
        }
        let ending = match &terminal {
            Terminal::Silent if self.cancellation.source().is_some() => Some(Phase::Stopped),
            // A turn that declined to answer leaves nothing in the chat.
            Terminal::Silent => None,
            Terminal::Answered(_) | Terminal::Question(_) => Some(Phase::Finished),
            Terminal::Failed(_) | Terminal::Stopped(_) => Some(Phase::Stopped),
        };
        self.deliver_with_status(async |live| match ending {
            Some(ending) => live.finish_cards(ending).await,
            None => live.remove_cards().await,
        })
        .await;
        self.finish_plan(ending.unwrap_or(Phase::Stopped)).await;
        let cause = match &terminal {
            Terminal::Stopped(cause) => Some(*cause),
            Terminal::Answered(_)
            | Terminal::Question(_)
            | Terminal::Failed(_)
            | Terminal::Silent => None,
        };
        let delivered = self.deliver_terminal(terminal).await;
        if timed_out && delivered.accepted() {
            let said = self.coordination.accepted.lock().clone();
            self.turn.timeout_posted(said).await;
        }
        if let Some(cause) = &cause
            && delivered.accepted()
        {
            self.said(cause);
        }
        if let Some(text) = reminder
            && !delivered.may_have_landed()
        {
            *self.coordination.reminder.lock() = Reminder::Unposted(text);
        }
        // Cleanup's Idle write must precede acknowledgment, which admits the conversation's next turn.
        self.cleanup().await;
        self.coordination.finish();
        delivered
    }

    async fn deliver_with_status<T>(&mut self, send: impl AsyncFnOnce(&mut Self) -> T) -> T {
        let (Some(mut next), Some(every), Some(target)) = (
            self.status_renewal.0,
            self.counters.session_renewal,
            &self.target,
        ) else {
            return send(self).await;
        };
        let target = target.clone();
        let driver = Arc::clone(&self.driver);
        let transport = self.transport.clone();
        let counters = Arc::clone(&self.counters);
        let sending = send(self);
        tokio::pin!(sending);
        loop {
            tokio::select! {
                biased;
                delivered = &mut sending => return delivered,
                () = tokio::time::sleep_until(next) => {
                    let Some(status) = driver.status() else { return sending.await };
                    let outcome = counters.bounded(status.set(&target, Status::Working)).await;
                    if let Err(failure) = outcome {
                        match failure {
                            CallFailure::Skipped => {}
                            CallFailure::Late | CallFailure::Refused(_) => tracing::debug!(
                                event = "gateway_progress_rendered",
                                %transport,
                                primitive = "status",
                                outcome = "error",
                                category = failure.category(),
                                "gateway.progress.rendered"
                            ),
                        }
                    }
                    next = next_status(every, outcome);
                }
            }
        }
    }

    async fn prepare_answer(&mut self) {
        if self.counters.session_renewal.is_some() && !self.status_active {
            self.show_working().await;
        }
        self.clear_status_text().await;
    }

    async fn deliver_terminal(&mut self, mut terminal: Terminal) -> Delivery {
        self.state.note = None;
        if let Terminal::Answered(reply) = &mut terminal
            && let Some(card) = &self.text.borrow().card
        {
            reply.steps = card.final_summary();
        }
        let generation = self.text.borrow().generation;
        let in_place = self.ends_in_stream(&terminal);
        let streamed = self.streamed_text(&terminal);
        if !in_place {
            let (showed, replacement) = self
                .deliver_with_status(async |live| live.withdraw_live_answer().await)
                .await;
            let kept = match replacement {
                Replacement::Post => None,
                Replacement::Edit(message) => Some(message),
                Replacement::StoppedByReader(stop) => {
                    self.stopped_by_reader(&stop.message.target, stop.through);
                    record_terminal(
                        &self.stopped(),
                        &self.counters,
                        self.edits,
                        self.keep_alives,
                    );
                    if let Terminal::Stopped(cause) = terminal {
                        let line = cause.line(&self.liveness.templates);
                        let text = streamed.as_ref().map_or("", ModelText::as_str);
                        let reply = OutboundReply::text(ended(text, &line));
                        let delivery = self.edit_stopped_stream(&stop.message, reply, line).await;
                        self.coordination.accept(&delivery, self.sent.take());
                        return delivery;
                    }
                    self.preview = Some(Preview::Stopped(stop.message, showed.unwrap_or_default()));
                    return self
                        .report_undelivered(Delivery::Stopped { confirmed: 0 }, generation)
                        .await;
                }
            };
            self.preview = match &mut terminal {
                Terminal::Answered(reply) => {
                    reply.replaces = kept.map(Box::new);
                    showed.map(Preview::Removed)
                }
                Terminal::Question(_)
                | Terminal::Failed(_)
                | Terminal::Stopped(_)
                | Terminal::Silent => None,
            };
        }
        self.stream.clear();
        if self.driver.slack().is_some() && self.coordination.has_posts() {
            self.discard().await;
        }
        let driver = Arc::clone(&self.driver);
        if let Terminal::Answered(reply) = &terminal
            && driver.slack().is_some()
            && !in_place
            && !reply.images.is_empty()
        {
            self.cancellation.start_delivery();
        }
        if let Terminal::Answered(reply) = &mut terminal
            && driver.slack().is_some()
            && (in_place
                || self.message.is_none()
                || reply.replaces.is_some()
                || driver
                    .text_posts(reply)
                    .is_some_and(|parts| !parts.fits_update()))
        {
            if !in_place {
                self.cancellation.start_delivery();
            }
            self.prepare_answer().await;
            if !in_place
                && driver
                    .text_posts(reply)
                    .is_some_and(|parts| parts.needs_split())
            {
                self.ensure_stop_button().await;
            }
            let reply = std::mem::replace(reply, OutboundReply::text(""));
            let delivery = self
                .deliver_with_status(async |live| {
                    if in_place {
                        live.finalize(reply, generation, Finalizing::Answer).await
                    } else {
                        live.deliver_as(reply, Finalizing::Answer).await
                    }
                })
                .await;
            self.cancellation.finish_delivery();
            self.coordination.accept(&delivery, self.sent.take());
            record_terminal(
                self.notice(&delivery).as_ref().unwrap_or(&terminal),
                &self.counters,
                self.edits,
                self.keep_alives,
            );
            self.report_undelivered(delivery, generation).await
        } else {
            match &terminal {
                Terminal::Answered(_) | Terminal::Question(_) => self.prepare_answer().await,
                Terminal::Stopped(_) | Terminal::Silent | Terminal::Failed(_) => {
                    self.clear_status_text().await
                }
            }
            let replying = matches!(terminal, Terminal::Answered(_) | Terminal::Question(_));
            let delivery = self
                .deliver_with_status(async |live| {
                    live.send_terminal(terminal, generation, streamed).await
                })
                .await;
            self.cancellation.finish_delivery();
            self.coordination.accept(&delivery, self.sent.take());
            // Only an answer or question is reported here: a stop or failure line that couldn't be
            // posted keeps the cause it already has.
            if replying {
                return self.report_undelivered(delivery, generation).await;
            }
            delivery
        }
    }

    async fn report_undelivered(&mut self, delivery: Delivery, generation: u64) -> Delivery {
        let notice = self.notice(&delivery);
        if let (Delivery::Stopped { confirmed: 0 }, Some(Terminal::Stopped(cause))) =
            (&delivery, &notice)
            && let Some(preview) = self.preview.take()
        {
            let line = cause.line(&self.liveness.templates);
            let partial = match preview {
                Preview::Removed(partial) => {
                    let reply = OutboundReply::text(ended(&partial, &line));
                    if !self
                        .finalize_in_place(reply, generation, Finalizing::Line)
                        .await
                        .accepted()
                    {
                        return delivery;
                    }
                    self.said(cause);
                    partial
                }
                Preview::Stopped(message, partial) => {
                    let reply = OutboundReply::text(ended(&partial, &line));
                    let told = self.edit_stopped_stream(&message, reply, line).await;
                    if told.accepted() {
                        self.said(cause);
                    }
                    partial
                }
            };
            let kept = Delivery::Stopped {
                confirmed: partial.len(),
            };
            self.coordination.accept(&kept, Some(partial));
            return kept;
        }
        let cause = match &notice {
            Some(Terminal::Stopped(cause)) => Some(*cause),
            Some(
                Terminal::Answered(_)
                | Terminal::Question(_)
                | Terminal::Failed(_)
                | Terminal::Silent,
            )
            | None => None,
        };
        if let Some(line) = self.notice_line(notice) {
            let told = self
                .finalize_in_place(OutboundReply::text(line), generation, Finalizing::Line)
                .await;
            if let Some(cause) = cause
                && told.accepted()
            {
                self.said(&cause);
            }
        }
        delivery
    }

    fn said(&self, cause: &StopCause) {
        match cause {
            StopCause::Restarted(_) => self.turn.said_restart_line(),
            StopCause::Cancelled(_)
            | StopCause::Model(..)
            | StopCause::EmptyAnswer
            | StopCause::MaxSteps
            | StopCause::SessionTask => {}
        }
    }

    fn stopped(&self) -> Terminal {
        let by = self.cancellation.source().unwrap_or(CancelSource::Operator);
        match by {
            CancelSource::Restart => restarted(&self.turn),
            CancelSource::User { .. } | CancelSource::Operator | CancelSource::Budget { .. } => {
                Terminal::Stopped(StopCause::Cancelled(by))
            }
        }
    }

    fn notice(&self, delivery: &Delivery) -> Option<Terminal> {
        match delivery {
            Delivery::NotDelivered
            | Delivery::Delivered
            | Delivery::MissingAttachments(_)
            | Delivery::UnconfirmedAttachments => None,
            Delivery::Stopped { .. } => Some(self.stopped()),
            Delivery::Undelivered { answer, .. } => {
                Some(Terminal::Failed(answer.line().to_owned()))
            }
        }
    }

    // A stop from outside the thread has shown nothing in it, so the turn's own posts are not enough.
    fn posts_answer_for(&self, cause: StopCause) -> bool {
        let seen_here = match cause {
            StopCause::Cancelled(CancelSource::User { via }) => match via {
                CancelVia::NativeStop | CancelVia::Button | CancelVia::StopReply => true,
                CancelVia::MainBox => false,
            },
            StopCause::Cancelled(
                CancelSource::Operator | CancelSource::Restart | CancelSource::Budget { .. },
            )
            | StopCause::Restarted(_)
            | StopCause::Model(..)
            | StopCause::EmptyAnswer
            | StopCause::MaxSteps
            | StopCause::SessionTask => false,
        };
        seen_here && self.coordination.has_posts()
    }

    fn notice_line(&self, notice: Option<Terminal>) -> Option<String> {
        match notice? {
            Terminal::Stopped(cause) if self.posts_answer_for(cause) => None,
            Terminal::Stopped(cause) => Some(cause.line(&self.liveness.templates)),
            Terminal::Failed(line) => Some(line),
            Terminal::Silent | Terminal::Answered(_) | Terminal::Question(_) => None,
        }
    }

    async fn send_terminal(
        &mut self,
        terminal: Terminal,
        generation: u64,
        streamed: Option<ModelText>,
    ) -> Delivery {
        record_terminal(&terminal, &self.counters, self.edits, self.keep_alives);
        match terminal {
            Terminal::Answered(reply) => self.finalize(reply, generation, Finalizing::Answer).await,
            Terminal::Question(task) => {
                let (Some(slack), Some(target)) = (self.driver.slack(), self.target.as_ref())
                else {
                    return Delivery::NotDelivered;
                };
                self.sent = Some(task.question.text());
                Delivery::of(slack.ask(target, task).await, self.reply.service())
            }
            Terminal::Failed(line) if self.visibility.defers_activity() => {
                self.finalize(OutboundReply::text(line), generation, Finalizing::Line)
                    .await
            }
            Terminal::Failed(line) => match streamed {
                Some(partial) => {
                    self.finalize(
                        OutboundReply::text(ended(partial.as_str(), &line)),
                        generation,
                        Finalizing::Line,
                    )
                    .await
                }
                None => {
                    self.discard().await;
                    self.deliver(OutboundReply::text(line)).await
                }
            },
            Terminal::Stopped(cause) if streamed.is_none() && self.posts_answer_for(cause) => {
                Delivery::NotDelivered
            }
            Terminal::Stopped(cause) => {
                let stopped = cause.line(&self.liveness.templates);
                match (cause, streamed) {
                    (StopCause::Cancelled(_) | StopCause::Restarted(_), Some(partial)) => {
                        self.finalize(
                            OutboundReply::text(ended(partial.as_str(), &stopped)),
                            generation,
                            Finalizing::Line,
                        )
                        .await
                    }
                    (StopCause::Cancelled(_) | StopCause::Restarted(_), None) => {
                        self.finalize(OutboundReply::text(stopped), generation, Finalizing::Line)
                            .await
                    }
                    (
                        StopCause::Model(..)
                        | StopCause::EmptyAnswer
                        | StopCause::MaxSteps
                        | StopCause::SessionTask,
                        Some(partial),
                    ) => {
                        self.finalize(
                            OutboundReply::text(ended(partial.as_str(), &stopped)),
                            generation,
                            Finalizing::Line,
                        )
                        .await
                    }
                    (
                        StopCause::Model(..)
                        | StopCause::EmptyAnswer
                        | StopCause::MaxSteps
                        | StopCause::SessionTask,
                        None,
                    ) => {
                        self.discard().await;
                        self.deliver(OutboundReply::text(stopped)).await
                    }
                }
            }
            Terminal::Silent if !self.visibility.keeps_partial_on_silent() => {
                self.discard().await;
                Delivery::NotDelivered
            }
            Terminal::Silent => {
                match streamed.filter(|partial| !partial.is_empty()) {
                    Some(partial) => {
                        self.finalize_in_place(
                            OutboundReply::text(partial.as_str()),
                            generation,
                            Finalizing::Line,
                        )
                        .await;
                    }
                    None => self.discard().await,
                }
                Delivery::NotDelivered
            }
        }
    }

    async fn ensure_stop_button(&mut self) {
        if self.message.is_none()
            && self.native()
            && self.cancel_control()
            && match self.settings.progress {
                ProgressSurface::Auto | ProgressSurface::Message => true,
                ProgressSurface::Off | ProgressSurface::Card => false,
            }
            && self.breakers.progress.allows()
            && let Some(target) = &self.target
            && let Some(progress) = self.driver.progress()
        {
            let text = self.liveness.templates.working(self.detail, &self.state);
            match self
                .counters
                .bounded(progress.post(target, &text, true))
                .await
            {
                Ok(message) => self.message = Some(message),
                Err(failure) => self
                    .breakers
                    .progress
                    .failed(&self.transport, "post", failure),
            }
        }
    }

    fn streamed_text(&self, terminal: &Terminal) -> Option<ModelText> {
        // Slack may have held back the message, or refused it, while the model wrote.
        let written = match terminal {
            Terminal::Failed(_) | Terminal::Stopped(_) => self
                .live_answer
                .as_ref()
                .is_some_and(LiveAnswer::is_worth_showing),
            Terminal::Answered(_) | Terminal::Question(_) | Terminal::Silent => false,
        };
        (self.streaming || written).then(|| copy_cumulative(&self.text.borrow().text, usize::MAX))
    }

    fn ends_in_stream(&self, terminal: &Terminal) -> bool {
        self.live_answer
            .as_ref()
            .is_some_and(LiveAnswer::holds_current_text)
            && match terminal {
                Terminal::Answered(reply) => self
                    .driver
                    .slack()
                    .is_some_and(|slack| slack.fits_one_message(reply)),
                Terminal::Failed(_) | Terminal::Stopped(_) => true,
                Terminal::Question(_) | Terminal::Silent => false,
            }
    }

    fn writes_live_answer(&self) -> bool {
        writes_live_answer(
            &*self.driver,
            self.settings,
            self.target.as_ref(),
            &self.reply,
        )
    }

    // A stream that opened before the first card would show the answer above it.
    fn may_write_answer(&self) -> bool {
        self.coordination.running()
            && self.live_answer.as_ref().is_some_and(|answer| {
                answer.is_open() || !self.cards.as_ref().is_some_and(Cards::owes_a_post)
            })
    }

    async fn write_answer(&mut self) {
        let (Some(answer), Some(slack), Some(target)) =
            (&mut self.live_answer, self.driver.slack(), &self.target)
        else {
            return;
        };
        match answer.draw(slack, target).await {
            Drawn::Shown => {}
            Drawn::StoppedByReader(through) => self.stopped_by_reader(target, through),
        }
    }

    fn stopped_by_reader(&self, target: &LivenessTarget, through: Instant) {
        if self.cancellation.stop_from_stream()
            && let Some(slack) = self.driver.slack()
            && let Err(error) = slack.reader_stopped(target, through)
        {
            dekopon_core::warn_event!(
                event: "gateway_slack_stop_not_passed_on",
                class: error.category(),
                error: &error,
                transport = %self.transport
            );
        }
    }

    async fn stop_streamed_answer(
        &mut self,
        stop: StoppedStream,
        showed: Option<String>,
        finalizing: Finalizing,
        reply: OutboundReply,
    ) -> Delivery {
        self.stopped_by_reader(&stop.message.target, stop.through);
        match finalizing {
            Finalizing::Answer => {
                self.preview = Some(Preview::Stopped(stop.message, showed.unwrap_or_default()));
                Delivery::Stopped { confirmed: 0 }
            }
            Finalizing::Line => {
                let line = self.liveness.templates.stopped().to_owned();
                self.edit_stopped_stream(&stop.message, reply, line).await
            }
        }
    }

    async fn edit_stopped_stream(
        &mut self,
        message: &MessageRef,
        reply: OutboundReply,
        line: String,
    ) -> Delivery {
        self.discard().await;
        if let Some(slack) = self.driver.slack()
            && slack.fits_one_message(&reply)
        {
            match live_answer::traced(slack.finish_stream(message, &reply)).await {
                Ok(()) => {
                    slack.remember_streamed(message, &reply);
                    self.sent = Some(reply.text);
                    return Delivery::Delivered;
                }
                Err(StreamFailure::MayHaveLanded(source)) => {
                    return Delivery::unconfirmed(
                        source.category(),
                        UndeliveredAnswer::said(&source, self.reply.service()),
                    );
                }
                Err(
                    StreamFailure::Refused(_)
                    | StreamFailure::StoppedByReader
                    | StreamFailure::Closed
                    | StreamFailure::Held(_),
                ) => {}
            }
        }
        self.deliver(OutboundReply::text(line)).await
    }

    async fn withdraw_live_answer(&mut self) -> (Option<String>, Replacement) {
        let (Some(answer), Some(slack)) = (self.live_answer.take(), self.driver.slack()) else {
            return (None, Replacement::Post);
        };
        let showed = answer.showing();
        (showed, answer.remove(slack).await)
    }

    // Gives the reply back when it still has to be posted whole.
    async fn finish_live_answer(
        &mut self,
        mut reply: OutboundReply,
        finalizing: Finalizing,
    ) -> Result<Delivery, OutboundReply> {
        let driver = Arc::clone(&self.driver);
        let (Some(mut answer), Some(slack)) = (self.live_answer.take(), driver.slack()) else {
            return Err(reply);
        };
        let finished = answer.finish_in_place(slack, &reply, finalizing).await;
        let message = match finished {
            Finished::InPlace(message) => {
                self.cancellation.finish_delivery();
                message
            }
            Finished::MayHaveLanded(source) => {
                return Ok(Delivery::unconfirmed(
                    source.category(),
                    UndeliveredAnswer::said(&source, self.reply.service()),
                ));
            }
            Finished::StoppedByReader(stop) => {
                return Ok(self
                    .stop_streamed_answer(stop, answer.showing(), finalizing, reply)
                    .await);
            }
            Finished::Whole { showed } => {
                if finalizing == Finalizing::Answer {
                    self.cancellation.start_delivery();
                }
                reply.replaces = match answer.remove(slack).await {
                    Replacement::Post => None,
                    Replacement::Edit(message) => Some(Box::new(message)),
                    Replacement::StoppedByReader(stop) => {
                        return Ok(self
                            .stop_streamed_answer(stop, showed, finalizing, reply)
                            .await);
                    }
                };
                self.preview = showed.map(Preview::Removed);
                return Err(reply);
            }
        };
        self.discard().await;
        let below = Self::images_thread(&message, &reply);
        let images = std::mem::take(&mut reply.images);
        self.sent = Some(reply.text);
        Ok(match below {
            Some(thread) => self.deliver_images(&thread, images).await,
            None => Delivery::Delivered,
        })
    }

    async fn finalize(
        &mut self,
        reply: OutboundReply,
        generation: u64,
        finalizing: Finalizing,
    ) -> Delivery {
        let reply = match self.finish_live_answer(reply, finalizing).await {
            Ok(delivery) => return delivery,
            Err(reply) => reply,
        };
        if self.message.is_none() {
            return self.deliver_as(reply, finalizing).await;
        }
        let moved = match self.answer {
            AnswerPlace::Reply => true,
            AnswerPlace::Progress => {
                self.counters.steers.load(Ordering::Relaxed) > self.position_at_post.steers
                    || self
                        .coordination
                        .posted_since(self.position_at_post.posts)
                        .await
            }
        };
        if moved || reply.replaces.is_some() {
            self.discard().await;
            return self.deliver_as(reply, finalizing).await;
        }
        self.finalize_in_place(reply, generation, finalizing).await
    }

    async fn finalize_in_place(
        &mut self,
        mut reply: OutboundReply,
        generation: u64,
        finalizing: Finalizing,
    ) -> Delivery {
        if let Some(message) = self.message.clone() {
            // The edit shows the whole answer at once, so a Stop counts before it or not at all.
            if finalizing == Finalizing::Answer && self.writes_live_answer() {
                self.cancellation.finish_delivery();
                if self.cancellation.source().is_some() {
                    return Delivery::Stopped { confirmed: 0 };
                }
            }
            let driver = Arc::clone(&self.driver);
            let mut below = Self::images_thread(&message, &reply)
                .map(|thread| (thread, std::mem::take(&mut reply.images)));
            let finalized = if self.streaming {
                match driver.stream() {
                    Some(stream) => Some(EditFailure::of(
                        within(CALL_DEADLINE, stream.finalize(&message, &reply, generation)).await,
                    )),
                    None => None,
                }
            } else {
                match driver.progress() {
                    Some(progress) => Some(EditFailure::of(
                        within(CALL_DEADLINE, progress.finalize(&message, &reply)).await,
                    )),
                    None => None,
                }
            };
            if !matches!(finalized, Some(Ok(())))
                && let Some((_, images)) = below.take()
            {
                reply.images = images;
            }
            match finalized {
                Some(Ok(())) => {
                    self.message = None;
                    self.sent = Some(reply.text);
                    tracing::debug!(
                        event = "gateway_progress_rendered",
                        transport = %self.transport,
                        primitive = "finalize",
                        outcome = "ok",
                        "gateway.progress.rendered"
                    );
                    return match below {
                        Some((thread, images)) => self.deliver_images(&thread, images).await,
                        None => Delivery::Delivered,
                    };
                }
                Some(Err(failure)) => {
                    match &failure {
                        EditFailure::Skipped => self.counters.skipped(),
                        EditFailure::Late
                        | EditFailure::Refused(_)
                        | EditFailure::MayHaveLanded(_) => tracing::debug!(
                            event = "gateway_progress_rendered",
                            transport = %self.transport,
                            primitive = "finalize",
                            outcome = "error",
                            category = failure.category(),
                            "gateway.progress.rendered"
                        ),
                    }
                    let may_have_landed = match message.target {
                        LivenessTarget::Slack { .. }
                        | LivenessTarget::Discord { .. }
                        | LivenessTarget::Telegram { .. } => true,
                        LivenessTarget::Fauxlack { .. } | LivenessTarget::WhatsApp { .. } => false,
                    };
                    match (failure, finalizing) {
                        // The edit may still land, so the progress message is left as it is and the
                        // answer is not posted again.
                        (EditFailure::MayHaveLanded(source), Finalizing::Answer) => {
                            self.message = None;
                            return Delivery::unconfirmed(
                                source.category(),
                                UndeliveredAnswer::said(&source, self.reply.service()),
                            );
                        }
                        (EditFailure::Late, Finalizing::Answer) if may_have_landed => {
                            self.message = None;
                            return Delivery::unconfirmed(
                                DEADLINE_MISSED,
                                DEADLINE_MISSED.to_owned(),
                            );
                        }
                        (EditFailure::Late, _) => {
                            self.message = None;
                            return self.deliver_as(reply, finalizing).await;
                        }
                        (
                            EditFailure::Skipped
                            | EditFailure::Refused(_)
                            | EditFailure::MayHaveLanded(_),
                            _,
                        ) => {}
                    }
                }
                None => {}
            }
            self.discard().await;
        }
        self.deliver_as(reply, finalizing).await
    }

    // The images follow in the progress post's own thread, since a classic DM's reply target has none.
    fn images_thread(message: &MessageRef, reply: &OutboundReply) -> Option<ReplyTarget> {
        if reply.images.is_empty() {
            return None;
        }
        match &message.target {
            LivenessTarget::Slack {
                channel_id,
                thread_ts,
                ..
            } => Some(ReplyTarget::Slack {
                channel: channel_id.clone(),
                thread_ts: Some(thread_ts.clone()),
            }),
            LivenessTarget::Fauxlack { .. }
            | LivenessTarget::Discord { .. }
            | LivenessTarget::Telegram { .. }
            | LivenessTarget::WhatsApp { .. } => None,
        }
    }

    async fn deliver_images(
        &mut self,
        thread: &ReplyTarget,
        images: Vec<dekopon_agent::attachment::GeneratedImage>,
    ) -> Delivery {
        let names: Vec<_> = images
            .iter()
            .enumerate()
            .map(|(index, image)| image.filename(index))
            .collect();
        let reply = OutboundReply::with_images(String::new(), images);
        match send_answer(&*self.driver, &self.cancellation, thread, reply).await {
            Delivery::Delivered => Delivery::Delivered,
            Delivery::UnconfirmedAttachments => Delivery::UnconfirmedAttachments,
            Delivery::Stopped { .. } => {
                // The stopped line goes under the text, which is already in the chat.
                self.reply = thread.clone();
                Delivery::Stopped {
                    confirmed: self.sent.as_ref().map_or(0, String::len),
                }
            }
            Delivery::MissingAttachments(failed) => Delivery::MissingAttachments(failed),
            Delivery::Undelivered {
                answer:
                    UndeliveredAnswer {
                        fate: PostFate::Unconfirmed,
                        ..
                    },
                files,
                ..
            } => {
                let line = may_not_have_attached(&names.join(", "));
                Delivery::of(
                    self.driver.reply(thread, OutboundReply::text(line)).await,
                    thread.service(),
                );
                match files {
                    UnsentFiles::All(PostFate::Unconfirmed) => Delivery::UnconfirmedAttachments,
                    UnsentFiles::All(PostFate::Refused) => {
                        Delivery::MissingAttachments((0..names.len()).collect())
                    }
                    UnsentFiles::Only(failed) => Delivery::MissingAttachments(failed),
                }
            }
            Delivery::Undelivered {
                files: UnsentFiles::Only(failed),
                ..
            } => Delivery::MissingAttachments(failed),
            Delivery::NotDelivered | Delivery::Undelivered { .. } => {
                Delivery::MissingAttachments((0..names.len()).collect())
            }
        }
    }

    async fn discard(&mut self) {
        let Some(message) = self.message.take() else {
            return;
        };
        let driver = Arc::clone(&self.driver);
        if self.streaming {
            if let Some(stream) = driver.stream() {
                let outcome = self.counters.bounded(stream.discard(&message)).await;
                self.observe(outcome, "stream-discard");
            }
            return;
        }
        let Some(progress) = driver.progress() else {
            return;
        };
        let outcome = self.counters.bounded(progress.delete(&message)).await;
        self.observe(outcome, "delete");
    }

    async fn deliver(&mut self, reply: OutboundReply) -> Delivery {
        let driver = Arc::clone(&self.driver);
        self.sent = Some(reply.text.clone());
        Delivery::of(driver.reply(&self.reply, reply).await, self.reply.service())
    }

    // An answer goes the way a direct one does, so a stop still ends it.
    async fn deliver_as(&mut self, reply: OutboundReply, finalizing: Finalizing) -> Delivery {
        match finalizing {
            Finalizing::Answer => {
                self.sent = Some(reply.text.clone());
                send_answer(&*self.driver, &self.cancellation, &self.reply, reply).await
            }
            Finalizing::Line => self.deliver(reply).await,
        }
    }

    async fn finish_plan(&mut self, ending: Phase) {
        let Some(mut plan) = self.plan.take().and_then(|plan| plan.borrow().clone()) else {
            return;
        };
        match ending {
            Phase::Finished => plan.answered(),
            Phase::Working | Phase::Retrying(_) | Phase::Stopped => {}
        }
        self.edit.clear();
        let (Some(message), Some(progress)) = (self.message.as_ref(), self.driver.progress())
        else {
            return;
        };
        if plan.is_complete() {
            let text = ProgressText::from(plan);
            let outcome = self.counters.bounded(progress.settle(message, &text)).await;
            self.observe(outcome, "plan-finish");
            self.message = None;
            return;
        }
        plan.stop();
        let text = ProgressText::from(plan);
        let outcome = self
            .counters
            .bounded(progress.edit(message, &text, false))
            .await;
        self.observe(outcome, "plan-finish");
        if outcome.is_ok() {
            self.message = None;
        } else {
            self.discard().await;
        }
    }

    async fn draw_card(&mut self) {
        if !self.coordination.running() {
            if let Some(cards) = &mut self.cards {
                cards.hold();
            }
            return;
        }
        let stop_button = self.cancel_control();
        if let (Some(cards), Some(slack), Some(target)) =
            (&mut self.cards, self.driver.slack(), &self.target)
        {
            cards
                .draw(Surface {
                    slack,
                    target,
                    reply: &self.reply,
                    stop_button,
                })
                .await;
        }
    }

    async fn finish_cards(&mut self, ending: Phase) {
        if let (Some(cards), Some(slack), Some(target)) =
            (self.cards.take(), self.driver.slack(), &self.target)
        {
            let surface = Surface {
                slack,
                target,
                reply: &self.reply,
                stop_button: false,
            };
            self.edits = self
                .edits
                .saturating_add(cards.finish(surface, ending).await);
        }
    }

    async fn remove_cards(&mut self) {
        if let (Some(cards), Some(slack)) = (self.cards.take(), self.driver.slack()) {
            cards.remove(slack).await;
        }
    }

    async fn cleanup(&mut self) {
        self.withdraw_live_answer().await;
        self.finish_cards(Phase::Stopped).await;
        self.finish_plan(Phase::Stopped).await;
        self.state.note = None;
        self.clear_status_text().await;
        if !self.streaming {
            self.discard().await;
        }
        if let Some(sign) = self.sign.take() {
            sign.clear().await;
        }
        if !self.native() {
            return;
        }
        let Some(target) = self.target.clone() else {
            return;
        };
        let driver = Arc::clone(&self.driver);
        if self.status_attempted
            && let Some(status) = native_status(&*driver, &self.settings)
        {
            let outcome = self
                .counters
                .bounded(status.set(&target, Status::Idle))
                .await;
            self.observe(outcome, "status");
        }
        match &mut self.reaction {
            Reaction::Idle => return,
            Reaction::Adding(call) => {
                if let Some(outcome) = call.await {
                    self.observe(outcome, "reaction");
                } else {
                    return;
                }
            }
            Reaction::Finished(_) => {}
        }
        if let Some(reaction) = driver.reaction() {
            let outcome = self.counters.bounded(reaction.set(&target, false)).await;
            self.observe(outcome, "reaction");
        }
    }

    fn observe(&mut self, outcome: Result<(), CallFailure>, primitive: &'static str) {
        let breaker = match primitive {
            "typing" => &mut self.breakers.typing,
            "status" => &mut self.breakers.status,
            "status_text" => &mut self.breakers.status_text,
            "reaction" => &mut self.breakers.reaction,
            _ => &mut self.breakers.progress,
        };
        match outcome {
            Ok(()) => {
                breaker.succeeded();
                tracing::debug!(
                    event = "gateway_progress_rendered",
                    transport = %self.transport,
                    primitive,
                    outcome = "ok",
                    "gateway.progress.rendered"
                );
            }
            Err(failure) => breaker.failed(&self.transport, primitive, failure),
        }
    }
}

fn next_status(every: Duration, outcome: Result<(), CallFailure>) -> Instant {
    Instant::now() + if outcome.is_ok() { every } else { STATUS_RETRY }
}

pub(crate) fn session_status_renewal(
    driver: &dyn ChatDriver,
    settings: &LivenessSettings,
) -> Option<Duration> {
    if settings.mode == LivenessMode::Native && settings.status == IndicatorSurface::Auto {
        driver.session_status_renewal()
    } else {
        None
    }
}

fn native_status<'a>(
    driver: &'a dyn ChatDriver,
    settings: &LivenessSettings,
) -> Option<&'a dyn NativeStatus> {
    match settings.status {
        IndicatorSurface::Auto => driver.status(),
        IndicatorSurface::Off => None,
    }
}

async fn send_answer(
    driver: &dyn ChatDriver,
    cancellation: &SessionCancellation,
    target: &ReplyTarget,
    reply: OutboundReply,
) -> Delivery {
    let Some(slack) = driver.slack() else {
        return Delivery::of(driver.reply(target, reply).await, target.service());
    };
    cancellation.start_delivery();
    let result = slack.answer(target, reply, cancellation).await;
    cancellation.finish_delivery();
    Delivery::of(result, target.service())
}

fn record_terminal(terminal: &Terminal, counters: &ProgressCounters, edits: u32, keep_alives: u32) {
    tracing::info!(
        target: "dekopon_gatewayd::audit",
        {
            audit.event = "gateway.progress",
            kind = match terminal {
                Terminal::Answered(_) | Terminal::Question(_) => "terminal_answered",
                Terminal::Stopped(StopCause::Cancelled(_) | StopCause::Restarted(_)) => {
                    "terminal_cancelled"
                }
                Terminal::Stopped(StopCause::Model(..) | StopCause::EmptyAnswer | StopCause::MaxSteps | StopCause::SessionTask)
                | Terminal::Failed(_) => "terminal_failed",
                Terminal::Silent => "terminal_silent",
            },
            by = match terminal {
                Terminal::Stopped(StopCause::Cancelled(by)) => Some(cancel_label(*by)),
                Terminal::Stopped(StopCause::Restarted(_)) => {
                    Some(cancel_label(CancelSource::Restart))
                }
                Terminal::Stopped(StopCause::Model(..) | StopCause::EmptyAnswer | StopCause::MaxSteps | StopCause::SessionTask)
                | Terminal::Answered(_) | Terminal::Question(_) | Terminal::Failed(_) | Terminal::Silent => None,
            },
            edits = edits,
            keep_alives = keep_alives,
            stream.deltas = counters.deltas.load(Ordering::Relaxed),
            progress.dropped = counters.dropped.load(Ordering::Relaxed),
            progress.notes_dropped = counters.notes_dropped.load(Ordering::Relaxed),
        },
        "gateway.progress"
    );
}

fn streamed_render(
    latest: &StreamedText,
    max_chars: usize,
    elapsed: Duration,
) -> Option<StreamedText> {
    if latest.is_empty() {
        return None;
    }
    Some(StreamedText {
        generation: latest.generation,
        elapsed,
        card: latest.card.clone(),
        text: copy_cumulative(&latest.text, max_chars),
        truncated: latest.text.as_str().chars().count() > max_chars,
    })
}

#[cfg(test)]
thread_local! {
    pub(super) static CUMULATIVE_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn copy_cumulative(text: &ModelText, max_chars: usize) -> ModelText {
    #[cfg(test)]
    CUMULATIVE_COPIES.with(|copies| copies.set(copies.get() + 1));
    text.truncated(max_chars)
}

fn ended(partial: &str, ending: &str) -> String {
    if partial.is_empty() {
        return ending.to_owned();
    }
    format!("{partial}\n\n{ending}")
}

async fn run(
    pending: Pending,
    mut events: dekopon_concurrency::Receiver<QueuedEvent>,
    text: watch::Receiver<StreamedText>,
    mut terminal: oneshot::Receiver<TerminalRequest>,
    cancellation: SessionCancellation,
) {
    let coordination = Arc::clone(&pending.coordination);
    let surface = loop {
        tokio::select! {
            biased;
            request = &mut terminal => {
                if let Ok(request) = request {
                    let delivered = pending.ready(text).terminal(request.terminal).await;
                    acknowledge(request.done, delivered);
                }
                return;
            }
            () = cancellation.cancelled() => {
                let live = pending.ready(text);
                let stopped = live.stopped();
                let delivered = live.terminal(stopped).await;
                if delivered.accepted() {
                    crate::session::reply_delivered(crate::session::MessageOutcome::Cancelled);
                }
                return;
            }
            () = coordination.finished() => return,
            event = events.recv() => match event {
                Some(event) => match event.event {
                    ProgressEvent::Started { .. } => {
                        let mut live = pending.open(text.clone(), Instant::now()).await;
                        live.on_event(event).await;
                        break live;
                    }
                    ProgressEvent::ModelTurn { .. }
                    | ProgressEvent::Retrying { .. }
                    | ProgressEvent::RetryAnswered
                    | ProgressEvent::Answered { .. }
                    | ProgressEvent::ToolStarted { .. }
                    | ProgressEvent::ToolFinished { .. }
                    | ProgressEvent::StepStarted { .. }
                    | ProgressEvent::StepFinished { .. }
                    | ProgressEvent::Attachment { .. }
                    | ProgressEvent::Note { .. }
                    | ProgressEvent::Steered { .. }
                    | ProgressEvent::TextDelta { .. }
                    | ProgressEvent::KeepAlive { .. }
                    | ProgressEvent::Cancelled { .. }
                    | ProgressEvent::Failed { .. }
                    | ProgressEvent::Finished { .. } => {}
                },
                None => return,
            },
        }
    };
    let mut deadline = Deadline(surface.deadline);
    let transport = surface.transport.clone();
    let mut live = std::pin::pin!(run_live(
        surface,
        events,
        text,
        terminal,
        &cancellation,
        &coordination
    ));
    tokio::select! {
        biased;
        () = deadline.fired() => {
            if coordination.running() && cancellation.cancel(CancelSource::Budget { limit: BudgetLimit::WallClock }) {
                tracing::info!(event = "gateway_session_stop_requested", transport = %transport, via = "wall-clock", "gateway.session.stop.requested");
            }
            live.await;
        }
        () = &mut live => {}
    }
}

async fn run_live(
    mut surface: Live,
    mut events: dekopon_concurrency::Receiver<QueuedEvent>,
    mut text: watch::Receiver<StreamedText>,
    mut terminal: oneshot::Receiver<TerminalRequest>,
    cancellation: &SessionCancellation,
    coordination: &Coordination,
) {
    let mut events_open = true;
    let mut text_open = true;
    loop {
        tokio::select! {
            biased;
            request = &mut terminal => {
                let Ok(request) = request else { break };
                let delivered = surface.terminal(request.terminal).await;
                acknowledge(request.done, delivered);
                return;
            }
            () = cancellation.cancelled() => {
                let stopped = surface.stopped();
                let delivered = surface.terminal(stopped).await;
                if delivered.accepted() {
                    crate::session::reply_delivered(crate::session::MessageOutcome::Cancelled);
                }
                return;
            }
            () = coordination.finished() => break,
            () = surface.status_renewal.fired() => surface.show_working().await,
            () = surface.activity.ready(&surface.counters.accepted) => {
                if surface.counters.session_renewal.is_some() {
                    surface.clear_retry();
                }
                surface.activity = Activity::Open;
                surface.open_indicators().await;
                surface.render(Line::Status, true).await;
            }
            event = events.recv(), if events_open => match event {
                Some(event) => surface.on_event(event).await,
                None => events_open = false,
            },
            changed = text.changed(), if text_open => match changed {
                Ok(()) => surface.on_text().await,
                Err(_) => text_open = false,
            },
            () = surface.typing.due() => surface.renew_typing().await,
            () = surface.keep_alive_schedule.due() => surface.keep_alive_due().await,
            () = surface.retry_refresh.fired() => surface.render(Line::Status, false).await,
            () = surface.edit.due() => {
                if let Some(line) = surface.edit.pending.take() {
                    surface.render(line, false).await;
                }
            }
            () = surface.stream.due() => surface.flush_stream().await,
            () = answer_due(&mut surface.live_answer), if surface.may_write_answer() => {
                surface.write_answer().await;
            }
            () = card_due(&mut surface.cards) => surface.draw_card().await,
        }
        if surface.clear_obsolete_note() {
            surface.render(Line::Status, false).await;
        }
    }
    surface.cleanup().await;
    coordination.finish();
}

async fn card_due(cards: &mut Option<Cards>) {
    match cards {
        Some(cards) => cards.due().await,
        None => std::future::pending().await,
    }
}

async fn answer_due(answer: &mut Option<LiveAnswer>) {
    match answer {
        Some(answer) => answer.due().await,
        None => std::future::pending().await,
    }
}

fn restarted(turn: &TurnFile) -> Terminal {
    turn.restart_line().map_or(Terminal::Silent, |line| {
        Terminal::Stopped(StopCause::Restarted(line))
    })
}

fn acknowledge(done: oneshot::Sender<Delivery>, delivered: Delivery) {
    if done.send(delivered).is_err() {
        tracing::debug!(
            event = "gateway_progress_terminal_unobserved",
            "gateway.progress.terminal.unobserved"
        );
    }
}
