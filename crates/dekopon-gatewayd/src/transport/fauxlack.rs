use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use dekopon_broker_protocol::{ChatTransportKind, Conversation, ConversationKind};
use dekopon_core::TraceId;
use futures_util::future::BoxFuture;

use super::{
    AssetFetcher, CallLine, CancelRequest, ChatDriver, ChatTransport, InboundMessage,
    LivenessTarget, MessageId, MessageRef, OutboundReply, ProgressLimits, ProgressMessage,
    ReplyTarget, StopPlace, TransportError, TransportEvent, TransportIdentity, bound_inbound,
    limits::fauxlack::ATTACHMENTS_PER_REPLY, receive_span, record_conversation,
};
use crate::{
    asset::{AssetSourceRef, PendingAsset},
    fauxlack::{
        File, Message, Server,
        world::{Arrival, Delivery, Draft, KEPT_BYTES, Progress, Publication},
    },
    progress::ProgressText,
};

pub(crate) struct FauxlackTransport {
    name: String,
    driver: Arc<Driver>,
    receiver: Option<dekopon_concurrency::Receiver<Delivery>>,
}
struct Driver {
    server: Server,
    bot: String,
}
struct Place<'a> {
    container: &'a str,
    thread: Option<&'a str>,
    asked: &'a str,
}
impl FauxlackTransport {
    pub(crate) fn new(name: String, server: Server, bot: String) -> Self {
        Self {
            name,
            driver: Arc::new(Driver { server, bot }),
            receiver: None,
        }
    }
}
impl FauxlackTransport {
    fn conversation(&self, message: &Message) -> Result<Conversation, TransportError> {
        let container = self
            .driver
            .server
            .container(&message.container)
            .ok_or(TransportError::Response)?;
        let kind = match container.kind {
            ConversationKind::Channel | ConversationKind::Thread
                if message.thread.as_deref() != Some(message.id.as_str()) =>
            {
                ConversationKind::Thread
            }
            ConversationKind::Channel | ConversationKind::Thread => ConversationKind::Channel,
            ConversationKind::DirectMessage => ConversationKind::DirectMessage,
            ConversationKind::GroupDirectMessage => ConversationKind::GroupDirectMessage,
        };
        Ok(Conversation {
            kind,
            container: Some(self.driver.server.id().into()),
            id: message.container.clone(),
            thread: message.thread.clone(),
        })
    }
    fn stop(&self, message: &Message) -> Result<CancelRequest, TransportError> {
        let person = self
            .driver
            .server
            .person(&message.author)
            .ok_or(TransportError::Response)?;
        Ok(CancelRequest {
            transport: self.name.clone(),
            place: StopPlace::Conversation(self.conversation(message)?),
            subject: person.subject.canonical(),
            via: dekopon_agent::CancelVia::StopReply,
        })
    }
}
impl Drop for FauxlackTransport {
    fn drop(&mut self) {
        if self.receiver.is_some() {
            self.driver.server.detach(&self.driver.bot);
        }
    }
}
impl ChatTransport for FauxlackTransport {
    fn name(&self) -> &str {
        &self.name
    }
    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            let (identity, receiver) = self
                .driver
                .server
                .attach(&self.driver.bot)
                .ok_or(TransportError::Response)?;
            self.receiver = Some(receiver);
            Ok(identity)
        })
    }
    fn retryable(&self, _: &TransportError) -> bool {
        false
    }
    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async move {
            loop {
                let delivery = self
                    .receiver
                    .as_mut()
                    .ok_or(TransportError::Closed)?
                    .recv()
                    .await
                    .ok_or(TransportError::Closed)?;
                let (event, arrival) = match delivery {
                    Delivery::Posted { message, arrival } => (message, arrival),
                    Delivery::Stopped(message) => {
                        return self.stop(&message).map(TransportEvent::CancelRequested);
                    }
                };
                let Arrival { received, tracking } = arrival.unwrap_or_else(|| Arrival {
                    received: receive_span(ChatTransportKind::Fauxlack),
                    tracking: Default::default(),
                });
                received.record("message.id", event.id.as_str());
                let user = self
                    .driver
                    .server
                    .person(&event.author)
                    .ok_or(TransportError::Response)?;
                if user.bot {
                    received.record("drop.reason", "bot-authored");
                    continue;
                }
                let conversation = self.conversation(&event)?;
                record_conversation(&received, &conversation);
                let asked = event.id.clone();
                return Ok(TransportEvent::Message(Box::new(InboundMessage {
                    comment: None,
                    control_text: None,
                    request_name: None,
                    slack_private_follow: false,
                    slack_room_text: None,
                    trigger_instructions: None,
                    transport: self.name.clone(),
                    transport_kind: ChatTransportKind::Fauxlack,
                    subject: dekopon_core::AttestedSubject::one(user.subject.clone())
                        .map_err(TransportError::Subject)?,
                    conversation,
                    message_id: MessageId::Native(event.id),
                    text: bound_inbound(&event.text),
                    assets: event
                        .files
                        .into_iter()
                        .map(|file| PendingAsset {
                            name: file.name.clone(),
                            mime: file.mime.clone(),
                            size: Some(file.bytes.len() as u64),
                            source: Some(AssetSourceRef::Fauxlack {
                                server: self.driver.server.id().into(),
                                file: file.id.clone(),
                            }),
                        })
                        .collect(),
                    asset_overflow: false,
                    input_refusal: None,
                    addressed: None,
                    mentions_only_others: false,
                    thread_continuation: None,
                    reply: ReplyTarget::Fauxlack {
                        server: self.driver.server.id().into(),
                        container: event.container.clone(),
                        thread: event.thread.clone(),
                        asked: asked.clone(),
                    },
                    liveness: Some(LivenessTarget::Fauxlack {
                        server: self.driver.server.id().into(),
                        container: event.container,
                        thread: event.thread,
                        asked,
                    }),
                    receive_span: received,
                    received_at: tokio::time::Instant::now(),
                    arrival: None,
                    tracking,
                })));
            }
        })
    }
    fn driver(&self) -> Arc<dyn ChatDriver> {
        Arc::clone(&self.driver) as Arc<dyn ChatDriver>
    }
    fn asset_fetcher(&self) -> Option<Arc<dyn AssetFetcher>> {
        Some(Arc::clone(&self.driver) as Arc<dyn AssetFetcher>)
    }
}
impl Driver {
    fn target<'a>(&self, target: &'a LivenessTarget) -> Result<Place<'a>, TransportError> {
        match target {
            LivenessTarget::Fauxlack {
                server,
                container,
                thread,
                asked,
            } if server == self.server.id() => Ok(Place {
                container,
                thread: thread.as_deref(),
                asked,
            }),
            LivenessTarget::Fauxlack { .. }
            | LivenessTarget::Slack { .. }
            | LivenessTarget::Discord { .. }
            | LivenessTarget::Telegram { .. }
            | LivenessTarget::WhatsApp { .. } => Err(TransportError::Misaddressed),
        }
    }
    async fn images(
        &self,
        reply: OutboundReply,
    ) -> Result<(String, Vec<Arc<File>>), TransportError> {
        let images = super::hydration::hydrate_images(reply.images).await?;
        Ok((
            reply.text,
            self.server.new_files(
                images
                    .into_iter()
                    .map(|image| (image.filename, image.media_type, image.bytes))
                    .collect(),
            ),
        ))
    }
}
#[async_trait]
impl ChatDriver for Driver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            ATTACHMENTS_PER_REPLY,
            dekopon_agent::attachment::Holding::AllAtOnce { bytes: KEPT_BYTES },
        )
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let ReplyTarget::Fauxlack {
            server,
            container,
            thread,
            asked,
        } = target
        else {
            return Err(TransportError::Misaddressed);
        };
        if server != self.server.id() || self.server.container(container).is_none() {
            return Err(TransportError::Misaddressed);
        }
        let context = reply.footer.as_ref().map(|footer| footer.line().to_owned());
        let (text, files) = self.images(reply).await?;
        self.server
            .publish(Draft {
                author: &self.bot,
                container,
                thread: thread.as_deref(),
                text: &text,
                context: context.as_deref(),
                files,
                answers: Some(asked),
                publication: Publication::Final,
            })
            .await
            .map_err(|error| TransportError::Request(Box::new(error)))?;
        Ok(())
    }
    fn call_line(&self, target: &ReplyTarget, call: &CallLine<'_>, _trace: TraceId) {
        if let ReplyTarget::Fauxlack { asked, .. } = target {
            self.server.step(asked, &self.bot, call);
        }
    }
    fn progress(&self) -> Option<&dyn ProgressMessage> {
        Some(self)
    }
}
#[async_trait]
impl ProgressMessage for Driver {
    fn limits(&self) -> ProgressLimits {
        ProgressLimits {
            max_chars: super::MAX_OUTBOUND_TEXT_BYTES,
            min_edit_interval: Duration::ZERO,
        }
    }
    async fn post(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
        _cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        let Place {
            container,
            thread,
            asked,
        } = self.target(target)?;
        let posted = self
            .server
            .publish(Draft {
                author: &self.bot,
                container,
                thread,
                text: text.as_str(),
                context: None,
                files: Vec::new(),
                answers: Some(asked),
                publication: Publication::Progress,
            })
            .await
            .map_err(|error| TransportError::Request(Box::new(error)))?;
        Ok(MessageRef {
            target: target.clone(),
            id: posted.id().into(),
        })
    }
    async fn edit(
        &self,
        message: &MessageRef,
        text: &ProgressText,
        _cancel: bool,
    ) -> Result<(), TransportError> {
        self.target(&message.target)?;
        if self
            .server
            .progress(&message.id, text.as_str(), Progress::Edit)
        {
            Ok(())
        } else {
            Err(TransportError::Misaddressed)
        }
    }
    async fn delete(&self, message: &MessageRef) -> Result<(), TransportError> {
        self.target(&message.target)?;
        if self.server.progress(&message.id, "", Progress::Delete) {
            Ok(())
        } else {
            Err(TransportError::Misaddressed)
        }
    }
    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError> {
        self.target(&message.target)?;
        if !reply.images.is_empty() {
            return Err(TransportError::Service {
                code: "answer-has-attachments".into(),
            });
        }
        if self.server.progress(
            &message.id,
            &reply.text,
            Progress::Finalize {
                files: Vec::new(),
                context: reply.footer.as_ref().map(|footer| footer.line().to_owned()),
            },
        ) {
            Ok(())
        } else {
            Err(TransportError::Misaddressed)
        }
    }
}
impl AssetFetcher for Driver {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        let file = match source {
            AssetSourceRef::Fauxlack { server, file } if server == self.server.id() => {
                self.server.read_file(file)
            }
            AssetSourceRef::Fauxlack { .. }
            | AssetSourceRef::Generated { .. }
            | AssetSourceRef::Slack { .. }
            | AssetSourceRef::Discord { .. }
            | AssetSourceRef::WhatsApp { .. }
            | AssetSourceRef::Telegram { .. } => None,
        };
        Box::pin(async move {
            let file = file.ok_or(TransportError::Response)?;
            if file.bytes.len() as u64 > max_bytes {
                return Err(TransportError::AssetTooLarge {
                    size: file.bytes.len() as u64,
                    limit: max_bytes,
                });
            }
            Ok(file.bytes.clone())
        })
    }
}
