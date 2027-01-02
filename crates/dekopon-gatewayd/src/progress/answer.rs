use super::{
    Chat, Delivery, StopCause, Terminal, UndeliveredAnswer, Words,
    chat::{CallFailure, Pace, due},
    slack_answer::{
        self, Drawn, Finished, OPENS_AT_CHARS, Replacement, SlackAnswer, StoppedStream,
    },
};
use crate::{
    config::LivenessSettings,
    session::PickUp,
    transport::{
        ChatDriver, LivenessTarget, MessageRef, OutboundReply, PostFate, ReplyTarget, StreamedText,
        TextStream, TransportError,
        receipt::{Attempt, Receipt},
        slack::{Sent, SlackReplier, StreamFailure},
    },
};
use dekopon_agent::{CancelSource, CancelVia};
use dekopon_model::{ModelText, model::LiveText};
use std::{sync::atomic::Ordering, time::Duration};
use tokio::{sync::watch, time::Instant};

const DISCARD_WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Finalizing {
    Answer,
    Restart(PickUp),
    Line,
}
fn active_stream<'a>(
    driver: &'a dyn ChatDriver,
    settings: LivenessSettings,
    target: Option<&LivenessTarget>,
) -> Option<&'a dyn TextStream> {
    if settings.stream && target.is_some() {
        driver.stream()
    } else {
        None
    }
}

pub(super) fn writes_live_answer(
    driver: &dyn ChatDriver,
    settings: LivenessSettings,
    target: Option<&LivenessTarget>,
    reply: &ReplyTarget,
) -> bool {
    settings.stream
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
enum Preview {
    Removed(String),
    Stopped(MessageRef, String),
}

pub(super) struct Answer<'a> {
    chat: &'a Chat,
    text: watch::Receiver<StreamedText>,
    live_answer: Option<SlackAnswer>,
    stream: Option<&'a dyn TextStream>,
    message: Option<MessageRef>,
    posts: usize,
    steers: u32,
    pace: Pace,
    next: Option<Instant>,
    sent: Option<String>,
    preview: Option<Preview>,
    restart_edit: Option<(MessageRef, OutboundReply)>,
}
impl<'a> Answer<'a> {
    pub fn new(chat: &'a Chat, text: watch::Receiver<StreamedText>) -> Self {
        let i = &chat.inputs;
        let stream = active_stream(i.driver.as_ref(), i.settings, i.target.as_ref())
            .filter(|_| !i.visibility.defers_activity());
        let live_answer = chat
            .counters
            .live_answer
            .then(|| SlackAnswer::new(text.clone(), i.cancellation.clone()));
        Self {
            chat,
            text,
            live_answer,
            stream,
            message: None,
            posts: 0,
            steers: 0,
            pace: Pace::new("stream"),
            next: None,
            sent: None,
            preview: None,
            restart_edit: None,
        }
    }
    pub fn visible(&self) -> bool {
        self.message.is_some() || self.opened()
    }
    pub fn opened(&self) -> bool {
        self.live_answer.as_ref().is_some_and(SlackAnswer::is_open)
    }
    pub fn refresh(&mut self) {
        if let Some(stream) = self.stream
            && !self.pace.given_up()
            && self.text.borrow().card.is_some()
        {
            self.next = Some(self.pace.next(stream.limits().min_interval));
        }
    }
    pub async fn ready(&mut self) {
        if let Some(answer) = &mut self.live_answer {
            return answer.due().await;
        }
        if let Some(stream) = self.stream
            && !self.pace.given_up()
        {
            loop {
                tokio::select! {
                    biased;
                    () = due(self.next) => return,
                    result = self.text.changed() => {
                        if result.is_err() {
                            break;
                        }
                        self.next = (!self.text.borrow().is_empty())
                            .then(|| self.pace.next(stream.limits().min_interval));
                    }
                }
            }
            due(self.next).await;
        } else {
            std::future::pending().await
        }
    }
    pub async fn draw(&mut self, elapsed: Duration) {
        self.next = None;
        let i = &self.chat.inputs;
        if let (Some(stream), Some(target)) = (self.stream, &i.target) {
            let steers = self.chat.counters.steers.load(Ordering::Acquire);
            if self.steers != steers
                && let Some(at) = self.discard().await
            {
                self.pace.written_now();
                self.next = Some(at);
                return;
            }
            let Some(text) = streamed_render(
                &self.text.borrow_and_update(),
                stream.limits().max_chars,
                elapsed,
            ) else {
                return;
            };
            let creating = self.message.is_none();
            if creating {
                self.posts = self.chat.post_count();
                self.steers = steers;
            }
            let shown = self
                .chat
                .calls
                .show(
                    "stream",
                    Some(text.text.as_str().chars().count()),
                    stream.show(target, self.message.as_ref(), &text),
                )
                .await;
            self.pace.observe(&self.chat.calls, creating, &shown);
            if let Ok(message) = shown {
                self.message = Some(message)
            }
            return;
        }
        let (Some(answer), Some(slack), Some(target)) = (
            &mut self.live_answer,
            self.chat.inputs.driver.slack(),
            &self.chat.inputs.target,
        ) else {
            return;
        };
        match answer.draw(slack, target).await {
            Drawn::Shown => {}
            Drawn::StoppedByReader(through) => self.stopped_by_reader(target, through).await,
        }
    }

    async fn stopped_by_reader(&self, target: &LivenessTarget, through: Instant) {
        let cancellation = &self.chat.inputs.cancellation;
        let Some(effects) = cancellation.stop_from_stream(through) else {
            cancellation.retired().await;
            return;
        };
        let done = effects.finish();
        if let Some(slack) = self.chat.inputs.driver.slack()
            && let Err(error) = slack.reader_stopped(target, through)
        {
            dekopon_core::warn_event!(
                event: "gateway_slack_stop_not_passed_on",
                class: error.category(),
                error: &error,
                transport = %self.chat.inputs.transport
            );
        }
        if let Some(done) = done {
            done.await;
        }
    }

    pub fn begin(&self, terminal: &Terminal) {
        if let Terminal::Answered(reply) = terminal
            && !self.ends_in_stream(terminal)
        {
            if self.chat.inputs.driver.slack().is_some() {
                self.chat.inputs.cancellation.start_delivery();
            } else if !reply.images.is_empty() {
                self.chat.inputs.cancellation.start_multipart_delivery();
            }
        }
    }
    pub async fn finish(&mut self, terminal: Terminal, edits: u32, ticks: u32) -> Delivery {
        let partial = self.streamed_text(&terminal);
        let replying = matches!(terminal, Terminal::Answered(_) | Terminal::Question(_));
        let audit = super::trace::Ending::of(&terminal);
        let delivered = match terminal {
            Terminal::Answered(mut reply) => {
                if let Some(card) = &self.text.borrow().card {
                    reply.steps = card.final_summary();
                }
                self.finalize(reply, Finalizing::Answer).await
            }
            Terminal::Question(task) => {
                let cleared = self.clear().await;
                if let Words::Stopped { .. } = cleared.words {
                    cleared
                } else if let (Some(slack), Some(target)) =
                    (self.chat.inputs.driver.slack(), &self.chat.inputs.target)
                {
                    self.sent = Some(task.question.text());
                    match slack.ask(target, task).await {
                        Ok(id) => Delivery::arrived(id),
                        Err(error) => {
                            Delivery::single(Err(error), self.chat.inputs.reply.service())
                        }
                    }
                } else {
                    Delivery::words(Words::Unsaid)
                }
            }
            Terminal::Silent => {
                if let Some(partial) = partial {
                    self.finalize(OutboundReply::text(partial.as_str()), Finalizing::Line)
                        .await;
                    Delivery::words(Words::Unsaid)
                } else {
                    self.clear().await
                }
            }
            Terminal::Stopped(cause) if partial.is_none() && self.posts_answer_for(cause) => {
                self.clear().await
            }
            Terminal::Stopped(StopCause::Restarted(line)) => {
                self.line(partial, line.line().to_owned(), Finalizing::Restart(line))
                    .await
            }
            Terminal::Stopped(cause) => self.line(partial, cause.line(), Finalizing::Line).await,
            Terminal::Failed(line) => self.line(partial, line, Finalizing::Line).await,
        };
        self.chat.inputs.cancellation.finish_delivery();
        self.chat.accept(&delivered, self.sent.take());
        let replying = replying || matches!(delivered.words, Words::Stopped { .. });
        let notice = replying.then(|| self.notice(&delivered)).flatten();
        let ending = match &notice {
            Some(notice @ Terminal::Stopped(_)) => super::trace::Ending::of(notice),
            Some(notice) if self.chat.inputs.driver.slack().is_some() => {
                super::trace::Ending::of(notice)
            }
            Some(_) | None => audit,
        };
        ending.record(&self.chat.counters, edits, ticks);
        if replying {
            self.report_undelivered(delivered, notice).await
        } else {
            delivered
        }
    }
    pub async fn clear(&mut self) -> Delivery {
        self.discard_before_post().await;
        if let (Some(answer), Some(slack)) =
            (self.live_answer.take(), self.chat.inputs.driver.slack())
        {
            let shown = answer.showing();
            if let Replacement::StoppedByReader(stop) = answer.remove(slack).await {
                self.stopped_by_reader(&stop.message.target, stop.through)
                    .await;
                return self.stopped_preview(stop.message, shown);
            }
        }
        Delivery::words(Words::Unsaid)
    }

    fn stopped_preview(&mut self, message: MessageRef, shown: Option<String>) -> Delivery {
        self.preview = Some(Preview::Stopped(message, shown.unwrap_or_default()));
        Delivery::words(Words::Stopped { confirmed: 0 })
    }
    async fn line(
        &mut self,
        partial: Option<ModelText>,
        line: String,
        kind: Finalizing,
    ) -> Delivery {
        let Some(partial) = partial else {
            return self.finalize(OutboundReply::text(line), kind).await;
        };
        let reply = OutboundReply::text(ended(partial.as_str(), &line));
        let mut delivery = self.finalize(reply, kind).await;
        if self.chat.counters.live_answer
            && delivery.accepted()
            && delivery.retained_excerpt.is_none()
        {
            delivery.retained_excerpt = self.sent.as_deref().map(crate::summary::excerpt);
        }
        delivery
    }
    async fn report_undelivered(
        &mut self,
        mut delivery: Delivery,
        notice: Option<Terminal>,
    ) -> Delivery {
        self.chat.inputs.cancellation.retired().await;
        if let Some(terminal) = &notice
            && !terminal.save_stop(self.chat).await
        {
            return delivery;
        }
        if let Some(line) = delivery.owed.take() {
            self.deliver(OutboundReply::text(line)).await;
        }
        let (line, stop) = match notice {
            Some(Terminal::Stopped(cause)) => (cause.line(), Some(cause)),
            Some(Terminal::Failed(line)) => (line, None),
            Some(Terminal::Silent | Terminal::Answered(_) | Terminal::Question(_)) | None => {
                return delivery;
            }
        };
        let told = if let (Words::Stopped { confirmed: 0 }, Some(preview)) =
            (&delivery.words, self.preview.take())
        {
            let (partial, kept) = match preview {
                Preview::Removed(text) => (text, None),
                Preview::Stopped(message, text) => (text, Some(message)),
            };
            let reply = OutboundReply::text(ended(&partial, &line));
            let mut told = match &kept {
                Some(message) => self.edit_stopped_stream(message, reply, line).await,
                None => self.deliver(reply).await,
            };
            if kept.is_some() || told.accepted() {
                delivery.reply_id = told.reply_id.take();
                self.retain_preview(&mut delivery, kept, &partial);
                delivery.words = Words::Stopped {
                    confirmed: partial.len(),
                };
                self.chat.accept(&delivery, Some(partial));
            }
            told
        } else if stop.is_some_and(|cause| self.posts_answer_for(cause)) {
            return delivery;
        } else {
            self.deliver(OutboundReply::text(line)).await
        };
        if let Some(StopCause::Restarted(line)) = stop
            && told.accepted()
        {
            self.remember_restart(line).await;
        }
        delivery
    }

    fn retain_preview(&self, delivery: &mut Delivery, kept: Option<MessageRef>, shown: &str) {
        let retained = match kept {
            Some(message) if delivery.reply_id.as_ref() != Some(&message.id) => {
                delivery.reply_id = Some(message.id);
                shown
            }
            Some(_) | None => self.sent.as_deref().unwrap_or(shown),
        };
        delivery.retained_excerpt = Some(crate::summary::excerpt(retained));
    }

    pub async fn remember_restart(&mut self, line: PickUp) {
        let text = self.chat.accepted.lock().clone();
        self.chat.inputs.turn.said_restart_line(line, text).await;
        if let Some((message, reply)) = self.restart_edit.take()
            && let Some(slack) = self.chat.inputs.driver.slack()
        {
            drop(slack_answer::traced(slack.finish_stream(&message, &reply)).await);
        }
    }

    pub fn stopped(&self) -> Terminal {
        let by = self
            .chat
            .inputs
            .cancellation
            .source()
            .unwrap_or(CancelSource::Operator);
        match by {
            CancelSource::Restart => self.chat.restarted(),
            CancelSource::User { .. } | CancelSource::Operator | CancelSource::Budget { .. } => {
                Terminal::Stopped(StopCause::Cancelled(by))
            }
        }
    }

    fn notice(&self, delivery: &Delivery) -> Option<Terminal> {
        match &delivery.words {
            Words::Unsaid | Words::Arrived => None,
            Words::Stopped { .. } => Some(self.stopped()),
            Words::Lost { answer, .. } => Some(Terminal::Failed(answer.line().to_owned())),
        }
    }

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
        seen_here && self.chat.has_posts()
    }

    fn streamed_text(&self, terminal: &Terminal) -> Option<ModelText> {
        let keep = match terminal {
            Terminal::Answered(_) | Terminal::Question(_) => false,
            Terminal::Failed(_) | Terminal::Stopped(_) => {
                self.message.is_some()
                    || self
                        .live_answer
                        .as_ref()
                        .is_some_and(SlackAnswer::is_worth_showing)
            }
            Terminal::Silent => {
                self.message.is_some() && self.chat.inputs.visibility.keeps_partial_on_silent()
            }
        };
        keep.then(|| copy_cumulative(&self.text.borrow().text, usize::MAX))
            .filter(|text| !text.is_empty())
    }

    fn ends_in_stream(&self, terminal: &Terminal) -> bool {
        self.live_answer
            .as_ref()
            .is_some_and(SlackAnswer::holds_current_text)
            && match terminal {
                Terminal::Answered(reply) => self
                    .chat
                    .inputs
                    .driver
                    .slack()
                    .is_some_and(|slack| slack.fits_one_message(reply)),
                Terminal::Failed(_) | Terminal::Stopped(_) => true,
                Terminal::Question(_) | Terminal::Silent => false,
            }
    }

    async fn stop_streamed_answer(
        &mut self,
        stop: StoppedStream,
        showed: Option<String>,
        finalizing: Finalizing,
        reply: OutboundReply,
    ) -> Delivery {
        self.stopped_by_reader(&stop.message.target, stop.through)
            .await;
        match finalizing {
            Finalizing::Answer => self.stopped_preview(stop.message, showed),
            Finalizing::Restart(line) => {
                self.edit_stopped_stream(&stop.message, reply, line.line().to_owned())
                    .await
            }
            Finalizing::Line => {
                let line = crate::session::STOPPED_REPLY.to_owned();
                let mut delivery = self.edit_stopped_stream(&stop.message, reply, line).await;
                if delivery.accepted()
                    && let Some(shown) = showed
                {
                    self.retain_preview(&mut delivery, Some(stop.message), &shown);
                }
                delivery
            }
        }
    }

    async fn edit_stopped_stream(
        &mut self,
        message: &MessageRef,
        reply: OutboundReply,
        line: String,
    ) -> Delivery {
        if let Some(slack) = self.chat.inputs.driver.slack()
            && slack.fits_one_message(&reply)
        {
            match slack_answer::traced(slack.finish_stream(message, &reply)).await {
                Ok(()) => {
                    slack.remember_streamed(message, &reply);
                    self.sent = Some(reply.text);
                    return Delivery::arrived(message.id.clone());
                }
                Err(StreamFailure::MayHaveLanded(source)) => {
                    return Delivery::unconfirmed(
                        source.category(),
                        UndeliveredAnswer::said(&source, self.chat.inputs.reply.service()),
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

    async fn finish_live_answer(
        &mut self,
        mut reply: OutboundReply,
        finalizing: Finalizing,
    ) -> Result<Delivery, OutboundReply> {
        let driver = &self.chat.inputs.driver;
        let (Some(mut answer), Some(slack)) = (self.live_answer.take(), driver.slack()) else {
            return Err(reply);
        };
        let finished = answer.end_in_place(slack, &reply, finalizing).await;
        let message = match finished {
            Finished::InPlace(message) => {
                self.chat.inputs.cancellation.finish_delivery();
                message
            }
            Finished::RestartShown(message) => {
                self.sent = Some(reply.text.clone());
                let delivery = Delivery::arrived(message.id.clone());
                self.restart_edit = Some((message, reply));
                return Ok(delivery);
            }
            Finished::MayHaveLanded(source) => {
                return Ok(Delivery::unconfirmed(
                    source.category(),
                    UndeliveredAnswer::said(&source, self.chat.inputs.reply.service()),
                ));
            }
            Finished::StoppedByReader(stop) => {
                return Ok(self
                    .stop_streamed_answer(stop, answer.showing(), finalizing, reply)
                    .await);
            }
            Finished::Whole { showed } => {
                if finalizing == Finalizing::Answer {
                    self.chat.inputs.cancellation.start_delivery();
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
        let below = (!reply.images.is_empty())
            .then(|| message.target.slack_thread())
            .flatten();
        let images = std::mem::take(&mut reply.images);
        self.sent = Some(reply.text);
        let mut delivery = match below {
            Some(thread) => self.deliver_images(&thread, images).await,
            None => Delivery::words(Words::Arrived),
        };
        delivery.reply_id = Some(message.id);
        Ok(delivery)
    }

    async fn discard(&mut self) -> Option<Instant> {
        let message = self.message.as_ref()?;
        let stream = self.stream?;
        match self
            .chat
            .calls
            .show("stream-discard", None, stream.discard(message))
            .await
        {
            Err(CallFailure::Skipped) => {}
            Err(CallFailure::Refused(TransportError::Service { code }))
                if matches!(code.as_str(), "http-429" | "retry-after") => {}
            Ok(()) | Err(CallFailure::Late | CallFailure::Refused(_)) => {
                self.message = None;
                return None;
            }
        }
        Some(Instant::now() + stream.limits().min_interval)
    }

    async fn discard_before_post(&mut self) {
        let until = Instant::now() + DISCARD_WAIT;
        while let Some(at) = self.discard().await {
            if at > until {
                break;
            }
            due(Some(at)).await;
        }
    }

    async fn finalize(&mut self, reply: OutboundReply, kind: Finalizing) -> Delivery {
        let reply = match self.finish_live_answer(reply, kind).await {
            Ok(delivery) => return delivery,
            Err(reply) => reply,
        };
        if let (Some(message), Some(stream)) = (&self.message, self.stream)
            && self.steers == self.chat.counters.steers.load(Ordering::Acquire)
            && !self.chat.posted_since(self.posts).await
            && reply.replaces.is_none()
        {
            let generation = self.text.borrow().generation;
            match self
                .chat
                .calls
                .show(
                    "finalize",
                    None,
                    stream.finalize(message, &reply, generation),
                )
                .await
            {
                Ok(()) => {
                    self.message = None;
                    self.sent = Some(reply.text);
                    return Delivery::words(Words::Arrived);
                }
                Err(failure) if failure.may_have_landed() && kind == Finalizing::Answer => {
                    self.message = None;
                    let said = match &failure {
                        CallFailure::Refused(source) => {
                            UndeliveredAnswer::said(source, self.chat.inputs.reply.service())
                        }
                        CallFailure::Late | CallFailure::Skipped => failure.category().to_owned(),
                    };
                    return Delivery::unconfirmed(failure.category(), said);
                }
                Err(CallFailure::Late) => self.message = None,
                Err(CallFailure::Skipped | CallFailure::Refused(_)) => {}
            }
        }
        self.discard_before_post().await;
        if self.message.is_some() {
            return Delivery::of(
                Err(TransportError::ProgressCooldown),
                Receipt::of(&reply),
                self.chat.inputs.reply.service(),
            );
        }
        match kind {
            Finalizing::Line | Finalizing::Restart(_) => self.deliver(reply).await,
            Finalizing::Answer => {
                self.sent = Some(reply.text.clone());
                let receipt = Receipt::of(&reply);
                self.send_answer(&self.chat.inputs.reply, reply, receipt)
                    .await
            }
        }
    }
    async fn deliver_images(
        &mut self,
        thread: &ReplyTarget,
        images: Vec<dekopon_agent::attachment::GeneratedImage>,
    ) -> Delivery {
        let reply = OutboundReply::with_images(String::new(), images);
        let receipt = Receipt::after_edit(&reply, self.sent.as_ref().map_or(0, String::len));
        self.send_answer(thread, reply, receipt).await
    }

    async fn deliver(&mut self, reply: OutboundReply) -> Delivery {
        let i = &self.chat.inputs;
        self.sent = Some(reply.text.clone());
        Delivery::send(i.driver.as_ref(), &i.reply, reply).await
    }

    async fn send_answer(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
        mut receipt: Receipt,
    ) -> Delivery {
        let driver = &self.chat.inputs.driver;
        let cancellation = &self.chat.inputs.cancellation;
        let result = if let Some(slack) = driver.slack() {
            slack
                .answer(target, reply, cancellation, &mut Sent::new(&mut receipt))
                .await
        } else {
            receipt.answer_until(cancellation.clone());
            let result = tokio::select! {
                biased;
                () = cancellation.cancelled() => Err(TransportError::AnswerStopped),
                result = driver.send(target, reply, &mut receipt) => result,
            };
            match result {
                Err(stop @ TransportError::AnswerStopped) => match receipt.rest() {
                    Attempt::Confirmed => {
                        receipt.dismiss_files_line();
                        Ok(())
                    }
                    Attempt::Unconfirmed => Err(TransportError::Unclear(Box::new(stop))),
                    Attempt::Held | Attempt::Refused => Err(stop),
                },
                Err(error) if error.fate() == PostFate::Refused => Err(error),
                result => {
                    receipt.refusals_reported();
                    result
                }
            }
        };
        Delivery::of(result, receipt, target.service())
    }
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

impl LivenessTarget {
    pub(super) fn slack_thread(&self) -> Option<ReplyTarget> {
        match self {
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
}
