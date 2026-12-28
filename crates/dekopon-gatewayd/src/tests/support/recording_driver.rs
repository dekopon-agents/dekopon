use std::ops::Range;

use crate::tests::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum DriverCall {
    Reply {
        text: String,
        images: Vec<usize>,
    },
    Typing {
        target: String,
    },
    Status {
        target: String,
        status: &'static str,
    },
    Progress(ProgressCall),
    Stream(StreamCall),
    Reaction {
        target: String,
        present: bool,
    },
    Seen {
        target: String,
    },
    CancelAck {
        subject: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ProgressCall {
    Post {
        target: String,
        text: String,
        cancel: bool,
    },
    Edit {
        message: String,
        text: String,
        cancel: bool,
    },
    Delete {
        message: String,
    },
    Finalize {
        message: String,
        text: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum StreamCall {
    Show {
        target: String,
        message: Option<String>,
        text: String,
        truncated: bool,
        cancel: bool,
    },
    Finalize {
        message: String,
        text: String,
    },
}

#[derive(Clone, Copy)]
pub(crate) enum FailureKind {
    Response,
}

#[derive(Default)]
pub(crate) struct PartCalls {
    log: Arc<Mutex<Vec<DriverCall>>>,
    count: AtomicUsize,
    counted: tokio::sync::Notify,
    failures: Vec<(Range<usize>, FailureKind)>,
}

impl PartCalls {
    pub(crate) fn failing_call(mut self, index: usize, kind: FailureKind) -> Self {
        self.failures.push((index..index + 1, kind));
        self
    }

    pub(crate) fn calls(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }

    pub(crate) async fn wait_for_calls(&self, count: usize) {
        while self.calls() < count {
            self.counted.notified().await;
        }
    }

    fn record(&self, call: DriverCall) {
        self.log.lock().push(call);
    }

    fn count(&self) -> Result<(), TransportError> {
        let index = self.count.fetch_add(1, Ordering::SeqCst);
        self.counted.notify_one();
        match self.failures.iter().find(|(at, _)| at.contains(&index)) {
            Some((_, FailureKind::Response)) => Err(TransportError::Response),
            None => Ok(()),
        }
    }

    // Tests wait on the count and then read the list, so the call is in the list first.
    fn record_then_count(&self, call: DriverCall) -> Result<(), TransportError> {
        self.record(call);
        self.count()
    }
}

struct RecordingTyping {
    calls: PartCalls,
    interval: Duration,
}

struct RecordingStatus(PartCalls);

struct RecordingProgress {
    calls: PartCalls,
    limits: ProgressLimits,
}

struct RecordingStream {
    calls: PartCalls,
    limits: StreamLimits,
}

struct RecordingReaction(PartCalls);

struct RecordingSteerAck(PartCalls);

struct RecordingCancelButton(PartCalls);

#[derive(Default)]
pub(crate) struct RecordingDriver {
    replies: PartCalls,
    typing: Option<RecordingTyping>,
    status: Option<RecordingStatus>,
    progress: Option<RecordingProgress>,
    stream: Option<RecordingStream>,
    reaction: Option<RecordingReaction>,
    steer_ack: Option<RecordingSteerAck>,
    cancel_button: Option<RecordingCancelButton>,
}

impl RecordingDriver {
    fn part(&self) -> PartCalls {
        PartCalls {
            log: Arc::clone(&self.replies.log),
            ..PartCalls::default()
        }
    }

    pub(crate) fn with_typing(mut self, interval: Duration) -> Self {
        let calls = self.part();
        self.typing = Some(RecordingTyping { calls, interval });
        self
    }

    pub(crate) fn with_status(mut self) -> Self {
        self.status = Some(RecordingStatus(self.part()));
        self
    }

    pub(crate) fn with_progress(mut self, max_chars: usize, min_edit_interval: Duration) -> Self {
        self.progress = Some(RecordingProgress {
            calls: self.part(),
            limits: ProgressLimits {
                max_chars,
                min_edit_interval,
            },
        });
        self
    }

    pub(crate) fn with_stream(mut self, max_chars: usize, min_interval: Duration) -> Self {
        self.stream = Some(RecordingStream {
            calls: self.part(),
            limits: StreamLimits {
                min_interval,
                max_chars,
            },
        });
        self
    }

    pub(crate) fn with_reaction(mut self) -> Self {
        self.reaction = Some(RecordingReaction(self.part()));
        self
    }

    pub(crate) fn with_steer_ack(mut self) -> Self {
        self.steer_ack = Some(RecordingSteerAck(self.part()));
        self
    }

    pub(crate) fn with_cancel_button(mut self) -> Self {
        self.cancel_button = Some(RecordingCancelButton(self.part()));
        self
    }

    pub(crate) fn configure_reaction(
        mut self,
        configure: impl FnOnce(PartCalls) -> PartCalls,
    ) -> Self {
        let RecordingReaction(calls) = self.reaction.expect("the reaction part is present");
        self.reaction = Some(RecordingReaction(configure(calls)));
        self
    }

    pub(crate) fn failing_replies_from(mut self, index: usize, kind: FailureKind) -> Self {
        self.replies.failures.push((index..usize::MAX, kind));
        self
    }

    pub(crate) fn status_object(&self) -> Option<&PartCalls> {
        self.status.as_ref().map(|status| &status.0)
    }

    pub(crate) fn stream_object(&self) -> Option<&PartCalls> {
        self.stream.as_ref().map(|stream| &stream.calls)
    }

    pub(crate) fn reaction_object(&self) -> Option<&PartCalls> {
        self.reaction.as_ref().map(|reaction| &reaction.0)
    }

    pub(crate) fn calls(&self) -> Vec<DriverCall> {
        self.replies.log.lock().clone()
    }

    pub(crate) fn rendered(&self) -> Vec<String> {
        self.calls().into_iter().map(render).collect()
    }

    pub(crate) fn replies(&self) -> Vec<String> {
        self.replied().map(|(text, _)| text).collect()
    }

    pub(crate) fn image_bytes(&self) -> Vec<Vec<usize>> {
        self.replied().map(|(_, images)| images).collect()
    }

    fn replied(&self) -> impl Iterator<Item = (String, Vec<usize>)> {
        self.calls().into_iter().filter_map(|call| {
            if let DriverCall::Reply { text, images } = call {
                Some((text, images))
            } else {
                None
            }
        })
    }
}

fn render(call: DriverCall) -> String {
    match call {
        DriverCall::Reply { text, images } if images.is_empty() => format!("reply:{text}"),
        DriverCall::Reply { text, images } => format!("reply:{text}+{}", images.len()),
        DriverCall::Typing { .. } => "typing".to_owned(),
        DriverCall::Status { status, .. } => format!("status:{status}"),
        DriverCall::Progress(ProgressCall::Post { text, cancel, .. }) => {
            format!("progress.post:{text}{}", affordance(cancel))
        }
        DriverCall::Progress(ProgressCall::Edit { text, cancel, .. }) => {
            format!("progress.edit:{text}{}", affordance(cancel))
        }
        DriverCall::Progress(ProgressCall::Delete { .. }) => "progress.delete".to_owned(),
        DriverCall::Progress(ProgressCall::Finalize { text, .. }) => {
            format!("progress.finalize:{text}")
        }
        DriverCall::Stream(StreamCall::Show {
            text,
            truncated,
            cancel,
            ..
        }) => format!(
            "stream.show:{text}{}{}",
            if truncated { "+truncated" } else { "" },
            affordance(cancel)
        ),
        DriverCall::Stream(StreamCall::Finalize { text, .. }) => format!("stream.finalize:{text}"),
        DriverCall::Reaction { present, .. } => {
            format!("reaction:{}", if present { "set" } else { "cleared" })
        }
        DriverCall::Seen { .. } => "seen".to_owned(),
        DriverCall::CancelAck { subject } => format!("cancel.ack:{subject}"),
    }
}

fn affordance(cancel: bool) -> &'static str {
    if cancel { "+stop" } else { "" }
}

pub(crate) fn rendered_target(target: &LivenessTarget) -> String {
    match target {
        LivenessTarget::Fauxlack {
            server,
            container,
            thread,
            asked,
        } => format!("fauxlack:{server}:{container}:{thread:?}:{asked}"),
        LivenessTarget::Slack {
            channel_id,
            thread_ts,
            message_ts,
            ..
        } => format!("slack:{channel_id}:{thread_ts}:{message_ts}"),
        LivenessTarget::Discord {
            channel_id,
            message_id,
            ..
        } => format!("discord:{channel_id}:{message_id}"),
        LivenessTarget::Telegram {
            chat_id,
            message_id,
            ..
        } => format!("telegram:{chat_id}:{message_id}"),
        LivenessTarget::WhatsApp {
            recipient,
            inbound_message_id,
        } => format!("whatsapp:{recipient}:{inbound_message_id}"),
    }
}

fn rendered_message(message: &MessageRef) -> String {
    format!("{}#{}", rendered_target(&message.target), message.id)
}

#[async_trait]
impl ChatDriver for RecordingDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        match target {
            ReplyTarget::GithubTrace | ReplyTarget::Check => {
                assert!(reply.footer.is_none());
            }
            ReplyTarget::Slack { .. }
            | ReplyTarget::Fauxlack { .. }
            | ReplyTarget::Discord { .. }
            | ReplyTarget::Telegram { .. }
            | ReplyTarget::WhatsApp { .. } => {}
        }
        self.replies.count()?;
        self.replies.record(DriverCall::Reply {
            text: reply.text,
            images: reply.images.iter().map(|image| image.len()).collect(),
        });
        Ok(())
    }

    fn typing(&self) -> Option<&dyn TypingLease> {
        self.typing.as_ref().map(|part| part as _)
    }

    fn status(&self) -> Option<&dyn NativeStatus> {
        self.status.as_ref().map(|part| part as _)
    }

    fn progress(&self) -> Option<&dyn ProgressMessage> {
        self.progress.as_ref().map(|part| part as _)
    }

    fn stream(&self) -> Option<&dyn TextStream> {
        self.stream.as_ref().map(|part| part as _)
    }

    fn reaction(&self) -> Option<&dyn InboundReaction> {
        self.reaction.as_ref().map(|part| part as _)
    }

    fn steer_ack(&self) -> Option<&dyn SteerAck> {
        self.steer_ack.as_ref().map(|part| part as _)
    }

    fn cancel_button(&self) -> Option<&dyn CancelButton> {
        self.cancel_button.as_ref().map(|part| part as _)
    }
}

#[async_trait]
impl TypingLease for RecordingTyping {
    fn renew_every(&self) -> Duration {
        self.interval
    }

    async fn renew(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        self.calls.record_then_count(DriverCall::Typing {
            target: rendered_target(target),
        })
    }
}

#[async_trait]
impl NativeStatus for RecordingStatus {
    async fn set(&self, target: &LivenessTarget, status: Status) -> Result<(), TransportError> {
        self.0.record_then_count(DriverCall::Status {
            target: rendered_target(target),
            status: match status {
                Status::Working => "working",
                Status::Idle => "idle",
            },
        })
    }
}

#[async_trait]
impl ProgressMessage for RecordingProgress {
    fn limits(&self) -> ProgressLimits {
        self.limits
    }

    async fn post(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        self.calls
            .record_then_count(DriverCall::Progress(ProgressCall::Post {
                target: rendered_target(target),
                text: text.as_str().to_owned(),
                cancel,
            }))?;
        Ok(MessageRef {
            target: target.clone(),
            id: format!("progress-{}", self.calls.calls()),
        })
    }

    async fn edit(
        &self,
        message: &MessageRef,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<(), TransportError> {
        self.calls
            .record_then_count(DriverCall::Progress(ProgressCall::Edit {
                message: rendered_message(message),
                text: text.as_str().to_owned(),
                cancel,
            }))
    }

    async fn delete(&self, message: &MessageRef) -> Result<(), TransportError> {
        self.calls
            .record_then_count(DriverCall::Progress(ProgressCall::Delete {
                message: rendered_message(message),
            }))
    }

    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError> {
        self.calls
            .record_then_count(DriverCall::Progress(ProgressCall::Finalize {
                message: rendered_message(message),
                text: reply.text.clone(),
            }))
    }
}

#[async_trait]
impl TextStream for RecordingStream {
    fn limits(&self) -> StreamLimits {
        self.limits
    }

    async fn show(
        &self,
        target: &LivenessTarget,
        message: Option<&MessageRef>,
        text: &StreamedText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        self.calls
            .record_then_count(DriverCall::Stream(StreamCall::Show {
                target: rendered_target(target),
                message: message.map(rendered_message),
                text: text.text.as_str().to_owned(),
                truncated: text.truncated,
                cancel,
            }))?;
        Ok(message.cloned().unwrap_or_else(|| MessageRef {
            target: target.clone(),
            id: "stream".to_owned(),
        }))
    }

    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
        _generation: u64,
    ) -> Result<(), TransportError> {
        self.calls
            .record_then_count(DriverCall::Stream(StreamCall::Finalize {
                message: rendered_message(message),
                text: reply.text.clone(),
            }))
    }
}

#[async_trait]
impl InboundReaction for RecordingReaction {
    async fn set(&self, target: &LivenessTarget, present: bool) -> Result<(), TransportError> {
        self.0.record_then_count(DriverCall::Reaction {
            target: rendered_target(target),
            present,
        })
    }
}

#[async_trait]
impl SteerAck for RecordingSteerAck {
    async fn seen(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        self.0.record(DriverCall::Seen {
            target: rendered_target(target),
        });
        Ok(())
    }
}

#[async_trait]
impl CancelButton for RecordingCancelButton {
    async fn ack(&self, press: &CancelPress) -> Result<(), TransportError> {
        self.0.record_then_count(DriverCall::CancelAck {
            subject: press.subject.clone(),
        })
    }
}

#[derive(Default)]
pub(crate) struct RecordingThreadOwnership {
    pub(crate) claimed: Mutex<Vec<ThreadClaim>>,
    pub(crate) revoked: Mutex<Vec<ThreadClaim>>,
    pub(crate) released: Mutex<Vec<ThreadClaim>>,
}

impl ThreadOwnership for RecordingThreadOwnership {
    fn claim(&self, claim: ThreadClaim) {
        self.claimed.lock().push(claim);
    }

    fn revoke(&self, claim: &ThreadClaim) {
        self.revoked.lock().push(claim.clone());
    }

    fn release_thread(&self, claim: &ThreadClaim) {
        self.released.lock().push(claim.clone());
    }
}

pub(crate) struct PartialDeliveryDriver;

#[async_trait]
impl ChatDriver for PartialDeliveryDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    async fn reply(
        &self,
        _target: &ReplyTarget,
        _reply: OutboundReply,
    ) -> Result<(), TransportError> {
        Err(TransportError::Response)
    }

    async fn send(
        &self,
        _target: &ReplyTarget,
        _reply: OutboundReply,
        receipt: &mut crate::transport::receipt::Receipt,
    ) -> Result<(), TransportError> {
        use crate::transport::receipt::{Attempt, Part};
        receipt.sending(Part::Words(1)).mark(Attempt::Confirmed);
        receipt
            .sending(Part::Words(2))
            .finish(Err(TransportError::Response))
    }
}

#[derive(Default)]
pub(crate) struct ParkedReplyDriver {
    pub(crate) delivering: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
    delivered: Mutex<Vec<String>>,
}

impl ParkedReplyDriver {
    pub(crate) fn delivered(&self) -> Vec<String> {
        self.delivered.lock().clone()
    }
}

#[async_trait]
impl ChatDriver for ParkedReplyDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            10,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    async fn reply(
        &self,
        _target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        self.delivering.notify_one();
        self.release.notified().await;
        self.delivered.lock().push(reply.text);
        Ok(())
    }
}

pub(crate) async fn wait_for_delivery(driver: &ParkedReplyDriver) -> Vec<String> {
    for _ in 0..600 {
        let delivered = driver.delivered();
        if !delivered.is_empty() {
            return delivered;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Vec::new()
}
