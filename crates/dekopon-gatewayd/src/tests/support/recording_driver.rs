use crate::tests::*;

pub(crate) fn rendered_target(target: &LivenessTarget) -> String {
    match target {
        LivenessTarget::Fauxlack {
            server,
            container,
            thread,
        } => format!("fauxlack:{server}:{container}:{thread:?}"),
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
        LivenessTarget::Local { connection } => format!("local:{connection}"),
    }
}

pub(crate) fn rendered_message(message: &MessageRef) -> String {
    format!("{}#{}", rendered_target(&message.target), message.id)
}

pub(crate) fn injected(kind: FailureKind) -> TransportError {
    match kind {
        FailureKind::Response => TransportError::Response,
        FailureKind::RateLimited => TransportError::Service {
            code: "ratelimited".into(),
        },
        FailureKind::Closed => TransportError::Closed,
    }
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
        _target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        match _target {
            ReplyTarget::GithubTrace | ReplyTarget::Check | ReplyTarget::Local { .. } => {
                assert!(reply.footer.is_none());
            }
            ReplyTarget::Slack { .. }
            | ReplyTarget::Fauxlack { .. }
            | ReplyTarget::Discord { .. }
            | ReplyTarget::Telegram { .. }
            | ReplyTarget::WhatsApp { .. } => {}
        }
        if let Some(kind) = self.charge_reply() {
            return Err(injected(kind));
        }
        self.record_reply(
            reply.text,
            reply.images.iter().map(|image| image.len()).collect(),
        );
        Ok(())
    }

    fn typing(&self) -> Option<&dyn TypingLease> {
        self.typing_object()
            .map(|object| object as &dyn TypingLease)
    }

    fn status(&self) -> Option<&dyn NativeStatus> {
        self.status_object()
            .map(|object| object as &dyn NativeStatus)
    }

    fn progress(&self) -> Option<&dyn ProgressMessage> {
        self.progress_object()
            .map(|object| object as &dyn ProgressMessage)
    }

    fn stream(&self) -> Option<&dyn TextStream> {
        self.stream_object().map(|object| object as &dyn TextStream)
    }

    fn reaction(&self) -> Option<&dyn InboundReaction> {
        self.reaction_object()
            .map(|object| object as &dyn InboundReaction)
    }

    fn steer_ack(&self) -> Option<&dyn SteerAck> {
        self.steer_ack_object()
            .map(|object| object as &dyn SteerAck)
    }

    fn cancel_button(&self) -> Option<&dyn CancelButton> {
        self.cancel_button_object()
            .map(|object| object as &dyn CancelButton)
    }
}

#[async_trait]
impl TypingLease for RecordingTyping {
    fn renew_every(&self) -> Duration {
        RecordingTyping::renew_every(self)
    }

    async fn renew(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        let failure = self.charge();
        self.record(rendered_target(target));
        failure.map_or(Ok(()), |kind| Err(injected(kind)))
    }
}

#[async_trait]
impl NativeStatus for RecordingStatus {
    async fn set(&self, target: &LivenessTarget, status: Status) -> Result<(), TransportError> {
        self.record(
            rendered_target(target),
            match status {
                Status::Working => "working",
                Status::Idle => "idle",
            },
        );
        let failure = self.charge();
        failure.map_or(Ok(()), |kind| Err(injected(kind)))
    }
}

#[async_trait]
impl ProgressMessage for RecordingProgress {
    fn limits(&self) -> ProgressLimits {
        ProgressLimits {
            max_chars: self.max_chars(),
            min_edit_interval: self.min_edit_interval(),
        }
    }

    async fn post(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        let failure = self.charge();
        self.record(ProgressCall::Post {
            target: rendered_target(target),
            text: text.as_str().to_owned(),
            cancel,
        });
        if let Some(kind) = failure {
            return Err(injected(kind));
        }
        Ok(MessageRef {
            target: target.clone(),
            id: format!("progress-{}", self.calls()),
        })
    }

    async fn edit(
        &self,
        message: &MessageRef,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<(), TransportError> {
        let failure = self.charge();
        self.record(ProgressCall::Edit {
            message: rendered_message(message),
            text: text.as_str().to_owned(),
            cancel,
        });
        failure.map_or(Ok(()), |kind| Err(injected(kind)))
    }

    async fn delete(&self, message: &MessageRef) -> Result<(), TransportError> {
        let failure = self.charge();
        self.record(ProgressCall::Delete {
            message: rendered_message(message),
        });
        failure.map_or(Ok(()), |kind| Err(injected(kind)))
    }

    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError> {
        let failure = self.charge();
        self.record(ProgressCall::Finalize {
            message: rendered_message(message),
            text: reply.text.clone(),
        });
        failure.map_or(Ok(()), |kind| Err(injected(kind)))
    }
}

#[async_trait]
impl TextStream for RecordingStream {
    fn limits(&self) -> StreamLimits {
        StreamLimits {
            min_interval: self.min_interval(),
            max_chars: self.max_chars(),
        }
    }

    async fn show(
        &self,
        target: &LivenessTarget,
        message: Option<&MessageRef>,
        text: &StreamedText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        let failure = self.charge();
        self.record(StreamCall::Show {
            target: rendered_target(target),
            message: message.map(rendered_message),
            text: text.text.as_str().to_owned(),
            truncated: text.truncated,
            cancel,
        });
        if let Some(kind) = failure {
            return Err(injected(kind));
        }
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
        let failure = self.charge();
        self.record(StreamCall::Finalize {
            message: rendered_message(message),
            text: reply.text.clone(),
        });
        failure.map_or(Ok(()), |kind| Err(injected(kind)))
    }
}

#[async_trait]
impl InboundReaction for RecordingReaction {
    async fn set(&self, target: &LivenessTarget, present: bool) -> Result<(), TransportError> {
        self.record(rendered_target(target), present);
        let failure = self.charge();
        failure.map_or(Ok(()), |kind| Err(injected(kind)))
    }
}

#[async_trait]
impl SteerAck for RecordingSteerAck {
    async fn seen(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        self.record(rendered_target(target));
        Ok(())
    }
}

#[async_trait]
impl CancelButton for RecordingCancelButton {
    async fn ack(&self, press: &CancelPress) -> Result<(), TransportError> {
        let failure = self.charge();
        self.record(press.subject.clone());
        failure.map_or(Ok(()), |kind| Err(injected(kind)))
    }
}

#[derive(Default)]
pub(crate) struct RecordingThreadOwnership {
    pub(crate) claimed: Mutex<Vec<ThreadClaim>>,
    pub(crate) revoked: Mutex<Vec<ThreadClaim>>,
    pub(crate) released: Mutex<Vec<ThreadClaim>>,
}

impl ThreadOwnership for RecordingThreadOwnership {
    fn owns(&self, claim: &ThreadClaim) -> bool {
        self.claimed.lock().contains(claim)
    }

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
        Err(TransportError::PartialDelivery {
            failed_attachments: Vec::new(),
            source: Box::new(TransportError::Response),
        })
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
