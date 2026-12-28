use std::{collections::VecDeque, sync::Arc, time::Duration};

use async_trait::async_trait;
use dekopon_agent::CancelVia;
use dekopon_broker_protocol::{ChatTransportKind, Conversation, ConversationKind};
use dekopon_core::{AttestedSubject, Redacted, Subject};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tracing::{Instrument as _, Span};

use crate::{
    asset::{AssetSourceRef, PendingAsset},
    progress::ProgressText,
    transport::{
        AckToken, AssetFetcher, CancelButton, CancelPress, CancelRequest, ChatDriver,
        ChatTransport, InboundMessage, InboundReaction, LinkPreviews, LivenessTarget, MessageId,
        MessageRef, OutboundReply, PostFate, ProgressLimits, ProgressMessage, RateLimitRetry,
        ReplyTarget, SteerAck, StopPlace, StreamLimits, StreamedText, TextStream, TextUnit,
        TransportError, TransportEvent, TransportIdentity, TypingLease, asset_buffer,
        bound_inbound, credential_client, floor_boundary,
        limits::telegram::{
            ATTACHMENTS_PER_REPLY, MAX_MEDIA_CAPTION_CHARS, MAX_MESSAGE_CHARS, MAX_STREAM_CHARS,
        },
        receive_span, record_conversation, reserve_for_chunk, retry_after_from_body, split_message,
    },
};

const MAX_ATTACHMENT_NAME_BYTES: usize = 128;

const POLL_SECONDS: u64 = 50;
const POLL_TIMEOUT: Duration = Duration::from_secs(POLL_SECONDS + 20);
const LIVENESS_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const TYPING_RENEW_INTERVAL: Duration = Duration::from_secs(4);
const MAX_LIVENESS_COOLDOWN: Duration = Duration::from_secs(300);
const MIN_EDIT_INTERVAL: Duration = Duration::from_secs(3);
const WORKING_REACTION: &str = "👀";
const CANCEL_CALLBACK_PREFIX: &str = "stop:";
const NOT_MODIFIED: &str = "message is not modified";
const TRUNCATION_MARKER: &str = "\u{2026}";

pub(crate) struct TelegramTransport {
    name: String,
    http: reqwest::Client,
    driver: Arc<TelegramDriver>,
    offset: i64,
    pending: VecDeque<TransportEvent>,
}

enum Routed {
    Message(Box<InboundMessage>),
    Cancel(Box<StopPress>),
}

struct StopPress {
    press: CancelPress,
    request: CancelRequest,
}

fn topic_id(message: &Value) -> Option<i64> {
    // Ordinary supergroup replies also carry message_thread_id, naming the replied-to message.
    message["message_thread_id"]
        .as_i64()
        .filter(|_| message["is_topic_message"] == true)
}

fn conversation_id(chat_id: i64, message_thread_id: Option<i64>) -> String {
    Conversation {
        kind: if message_thread_id.is_some() {
            ConversationKind::Thread
        } else {
            ConversationKind::Channel
        },
        container: None,
        id: chat_id.to_string(),
        thread: message_thread_id.map(|topic| topic.to_string()),
    }
    .key()
}

impl TelegramTransport {
    pub(crate) fn new(
        name: String,
        endpoint: String,
        mut token: String,
    ) -> Result<Self, TransportError> {
        // The URL parser drops line breaks and tabs; redaction must look for the token as sent.
        token.retain(|c| !c.is_whitespace());
        let http = credential_client(POLL_TIMEOUT)
            .build()
            .map_err(super::request_failed)?;
        Ok(Self {
            name,
            http: http.clone(),
            driver: Arc::new(TelegramDriver {
                endpoint,
                token: Redacted::new(token),
                http,
                liveness_cooldown_until: dekopon_concurrency::Mutex::new(
                    "telegram.liveness_cooldown",
                    None,
                ),
            }),
            offset: 0,
            pending: VecDeque::new(),
        })
    }

    #[cfg(test)]
    pub(crate) async fn poll_once(&mut self) -> Result<(), TransportError> {
        self.poll().await
    }

    async fn poll(&mut self) -> Result<(), TransportError> {
        let url = format!(
            "{}?timeout={POLL_SECONDS}&offset={}",
            self.driver.url("getUpdates"),
            self.offset
        );
        let body = decode(
            self.http
                .get(url)
                .send()
                .await
                .map_err(super::request_failed)?,
        )
        .await?;
        let updates = body["result"]
            .as_array()
            .ok_or(TransportError::Response)?
            .clone();
        for update in updates {
            let Some(update_id) = update["update_id"].as_i64() else {
                continue;
            };
            let received = receive_span(ChatTransportKind::Telegram);
            let routed = received.in_scope(|| {
                self.offset = self.offset.max(update_id + 1);
                if update["callback_query"].is_object() {
                    return Ok(self.pressed(&update["callback_query"], &received));
                }
                self.routable(&update["message"], &received)
                    .map(|message| message.map(|message| Routed::Message(Box::new(message))))
            })?;
            match routed {
                Some(Routed::Message(message)) => {
                    received.record("message.id", message.message_id.to_string().as_str());
                    self.pending.push_back(TransportEvent::Message(message));
                }
                Some(Routed::Cancel(pressed)) => {
                    let StopPress { press, request } = *pressed;
                    // Acknowledge inside the reader before the cancel request reaches the channel,
                    // or the button spins until the run notices it stopped.
                    let driver = Arc::clone(&self.driver);
                    if let Err(error) = driver.ack(&press).instrument(received.clone()).await {
                        dekopon_core::warn_event!(
                            event: "gateway_transport_ack_failed",
                            class: error.category(),
                            error: &error,
                            transport = %self.name
                        );
                    }
                    self.pending
                        .push_back(TransportEvent::CancelRequested(request));
                }
                None => {}
            }
        }
        Ok(())
    }

    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "reshaped by the unit that next rewrites this"
    )]
    fn routable(
        &self,
        message: &Value,
        received: &Span,
    ) -> Result<Option<InboundMessage>, TransportError> {
        let (Some(from), Some(chat), Some(message_id)) = (
            message["from"].as_object(),
            message["chat"].as_object(),
            message["message_id"].as_i64(),
        ) else {
            return Ok(None);
        };
        // A photo or document's caption text lives in caption, not text; reading only text makes an
        // upload with a caption disappear entirely.
        let text = message["text"]
            .as_str()
            .or_else(|| message["caption"].as_str())
            .unwrap_or_default();
        let assets = Self::pending_assets(message);
        if text.trim().is_empty() && assets.is_empty() {
            return Ok(None);
        }
        if from.get("is_bot").and_then(Value::as_bool) == Some(true) {
            return Ok(None);
        }
        let Some(user) = from.get("id").and_then(Value::as_i64) else {
            return Ok(None);
        };
        let Some(chat_id) = chat.get("id").and_then(Value::as_i64) else {
            return Ok(None);
        };
        let topic = topic_id(message);
        if topic.is_some_and(|id| id <= 0) {
            received.record("drop.reason", "malformed-envelope");
            return Ok(None);
        }
        let chat_type = chat.get("type").and_then(Value::as_str);
        let kind = match (chat_type, topic) {
            (Some("private"), _) => ConversationKind::DirectMessage,
            (Some("channel"), _) => {
                received.record("drop.reason", "broadcast-channel");
                return Ok(None);
            }
            (_, None) => ConversationKind::Channel,
            (_, Some(_)) => ConversationKind::Thread,
        };
        let reply_to = match kind {
            ConversationKind::DirectMessage => None,
            _ => Some(message_id),
        };
        let conversation = Conversation {
            kind,
            container: None,
            id: chat_id.to_string(),
            thread: topic.map(|topic| topic.to_string()),
        };
        record_conversation(received, &conversation);

        Ok(Some(InboundMessage {
            control_text: None,
            request_name: None,
            slack_private_follow: false,
            slack_room_text: None,
            trigger_instructions: None,
            transport: self.name.clone(),
            transport_kind: ChatTransportKind::Telegram,
            subject: Subject::telegram_user(&user.to_string())
                .and_then(AttestedSubject::one)
                .map_err(TransportError::Subject)?,
            conversation,
            message_id: MessageId::Native(message_id.to_string()),
            text: bound_inbound(text),
            assets,
            addressed: None,
            mentions_only_others: false,
            thread_continuation: None,
            reply: ReplyTarget::Telegram {
                chat_id,
                reply_to,
                message_thread_id: topic,
            },
            liveness: Some(LivenessTarget::Telegram {
                chat_id,
                message_thread_id: topic,
                message_id,
            }),
            receive_span: received.clone(),
            received_at: tokio::time::Instant::now(),
            arrival: None,
            tracking: Default::default(),
            asset_overflow: false,
            input_refusal: None,
        }))
    }

    fn pressed(&self, callback: &Value, received: &Span) -> Option<Routed> {
        let ignored = |reason: &'static str| -> Option<Routed> {
            tracing::debug!(
                event = "gateway_transport_press_ignored",
                transport = %self.name,
                reason,
                "gateway.transport.press.ignored"
            );
            None
        };
        let (Some(callback_query_id), Some(from), Some(message)) = (
            callback["id"].as_str(),
            callback["from"].as_object(),
            callback["message"].as_object(),
        ) else {
            return ignored("malformed");
        };
        if from.get("is_bot").and_then(Value::as_bool) == Some(true) {
            return ignored("bot");
        }
        let (Some(user), Some(chat_id), Some(message_id), Some(data)) = (
            from.get("id").and_then(Value::as_i64),
            message
                .get("chat")
                .and_then(Value::as_object)
                .and_then(|chat| chat.get("id"))
                .and_then(Value::as_i64),
            message.get("message_id").and_then(Value::as_i64),
            callback["data"].as_str(),
        ) else {
            return ignored("malformed");
        };
        let Some(claimed) = data.strip_prefix(CANCEL_CALLBACK_PREFIX) else {
            return ignored("malformed");
        };
        let topic = message
            .get("message_thread_id")
            .and_then(Value::as_i64)
            .filter(|_| message.get("is_topic_message").and_then(Value::as_bool) == Some(true));
        if topic.is_some_and(|id| id <= 0) {
            return ignored("malformed");
        }
        let conversation_id = conversation_id(chat_id, topic);
        if claimed != conversation_id {
            return ignored("conversation-mismatch");
        }
        let Ok(subject) = Subject::telegram_user(&user.to_string()) else {
            return ignored("subject");
        };
        received.record("message.id", message_id.to_string().as_str());
        Some(Routed::Cancel(Box::new(StopPress {
            press: CancelPress {
                target: LivenessTarget::Telegram {
                    chat_id,
                    message_thread_id: topic,
                    message_id,
                },
                subject: subject.canonical(),
                ack: AckToken::Telegram {
                    callback_query_id: callback_query_id.to_owned(),
                },
            },
            request: CancelRequest {
                transport: self.name.clone(),
                place: StopPlace::Key(conversation_id),
                subject: subject.canonical(),
                via: CancelVia::Button,
            },
        })))
    }

    fn pending_assets(message: &Value) -> Vec<PendingAsset> {
        if let Some(photo) = message["photo"].as_array()
            && let Some(largest) = photo
                .iter()
                .max_by_key(|size| size["file_size"].as_u64().unwrap_or_default())
            && let Some(file_id) = largest["file_id"].as_str()
        {
            return vec![PendingAsset {
                name: "photo.jpg".to_owned(),
                mime: "image/jpeg".to_owned(),
                size: largest["file_size"].as_u64(),
                source: Some(AssetSourceRef::Telegram {
                    file_id: file_id.to_owned(),
                }),
            }];
        }
        [
            ("voice", crate::asset::VOICE_NOTE_NAME),
            ("audio", "audio"),
            ("video", "video"),
            ("animation", "animation"),
            ("document", crate::asset::UNNAMED_FILE),
        ]
        .into_iter()
        .find_map(|(field, default_name)| {
            let media = &message[field];
            let file_id = media["file_id"].as_str()?;
            let name = media["file_name"].as_str().unwrap_or(default_name);
            Some(PendingAsset {
                name: name[..floor_boundary(name, MAX_ATTACHMENT_NAME_BYTES)].to_owned(),
                mime: crate::asset::platform_mime(media["mime_type"].as_str().unwrap_or_default()),
                size: media["file_size"].as_u64(),
                source: Some(AssetSourceRef::Telegram {
                    file_id: file_id.to_owned(),
                }),
            })
        })
        .into_iter()
        .collect()
    }
}

impl ChatTransport for TelegramTransport {
    fn name(&self) -> &str {
        &self.name
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            let body = decode(
                self.http
                    .get(self.driver.url("getMe"))
                    .send()
                    .await
                    .map_err(super::request_failed)?,
            )
            .await?;
            let handle = body["result"]["username"]
                .as_str()
                .ok_or(TransportError::Response)?
                .to_owned();
            Ok(TransportIdentity {
                user_id: None,
                handle: Some(handle),
            })
        })
    }

    fn retryable(&self, error: &TransportError) -> bool {
        // Telegram answers 401 to a revoked token and 404 to a malformed one.
        !matches!(
            error,
            TransportError::Service { code } if matches!(code.as_str(), "http-401" | "http-404")
        )
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async move {
            loop {
                if let Some(event) = self.pending.pop_front() {
                    return Ok(event);
                }
                self.poll().await?;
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

impl AssetFetcher for TelegramDriver {
    fn fetch(
        &self,
        source: &AssetSourceRef,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, TransportError>> {
        let AssetSourceRef::Telegram { file_id } = source else {
            return Box::pin(async { Err(TransportError::Response) });
        };
        let file_id = file_id.clone();
        Box::pin(async move {
            let described = decode(
                self.http
                    .get(self.url("getFile"))
                    .query(&[("file_id", file_id.as_str())])
                    .send()
                    .await
                    .map_err(super::request_failed)?,
            )
            .await?;
            let path = described["result"]["file_path"]
                .as_str()
                .ok_or(TransportError::Response)?;
            let mut response = self
                .http
                .get(format!(
                    "{}/file/bot{}/{path}",
                    self.endpoint,
                    self.token.expose()
                ))
                .send()
                .await
                .map_err(super::request_failed)?;
            if !response.status().is_success() {
                return Err(TransportError::Service {
                    code: dekopon_core::RemoteText::numbered(
                        "",
                        i64::from(response.status().as_u16()),
                    ),
                });
            }
            let limit = usize::try_from(max_bytes).unwrap_or(usize::MAX);
            if let Some(size) = response.content_length()
                && size > max_bytes
            {
                return Err(TransportError::AssetTooLarge {
                    size,
                    limit: max_bytes,
                });
            }
            let mut body = asset_buffer(response.content_length(), limit);
            while let Some(chunk) = response.chunk().await.map_err(super::request_failed)? {
                let size = body.len().saturating_add(chunk.len()) as u64;
                if size > max_bytes {
                    return Err(TransportError::AssetTooLarge {
                        size,
                        limit: max_bytes,
                    });
                }
                reserve_for_chunk(&mut body, chunk.len(), limit);
                body.extend_from_slice(&chunk);
            }
            Ok(body)
        })
    }
}

pub(crate) struct TelegramDriver {
    endpoint: String,
    token: Redacted<String>,
    http: reqwest::Client,
    liveness_cooldown_until: dekopon_concurrency::Mutex<Option<tokio::time::Instant>>,
}

enum Edit<'a> {
    Update,
    Final(Option<&'a crate::progress::Footer>),
}

#[async_trait]
impl TypingLease for TelegramDriver {
    fn renew_every(&self) -> Duration {
        TYPING_RENEW_INTERVAL
    }

    async fn renew(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        let LivenessTarget::Telegram {
            chat_id,
            message_thread_id,
            ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        let mut body = json!({ "chat_id": chat_id, "action": "typing" });
        if let Some(message_thread_id) = message_thread_id {
            body["message_thread_id"] = json!(message_thread_id);
        }
        self.liveness_call("sendChatAction", &body).await.map(drop)
    }
}

#[async_trait]
impl InboundReaction for TelegramDriver {
    async fn set(&self, target: &LivenessTarget, present: bool) -> Result<(), TransportError> {
        let LivenessTarget::Telegram {
            chat_id,
            message_id,
            ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        let reaction = if present {
            json!([{ "type": "emoji", "emoji": WORKING_REACTION }])
        } else {
            json!([])
        };
        self.liveness_call(
            "setMessageReaction",
            &json!({
                "chat_id": chat_id,
                "message_id": message_id,
                "reaction": reaction,
            }),
        )
        .await
        .map(drop)
    }
}

#[async_trait]
impl SteerAck for TelegramDriver {
    async fn seen(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        InboundReaction::set(self, target, true).await
    }
}

#[async_trait]
impl ProgressMessage for TelegramDriver {
    fn limits(&self) -> ProgressLimits {
        ProgressLimits {
            max_chars: MAX_MESSAGE_CHARS,
            min_edit_interval: MIN_EDIT_INTERVAL,
        }
    }

    async fn post(
        &self,
        target: &LivenessTarget,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        self.post_text(
            target,
            bounded(text.as_str()),
            cancel,
            LinkPreviews::Disabled,
        )
        .await
    }

    async fn edit(
        &self,
        message: &MessageRef,
        text: &ProgressText,
        cancel: bool,
    ) -> Result<(), TransportError> {
        self.edit_text(
            message,
            bounded(text.as_str()),
            cancel,
            LinkPreviews::Disabled,
            Edit::Update,
        )
        .await
    }

    async fn delete(&self, message: &MessageRef) -> Result<(), TransportError> {
        let (chat_id, _, message_id) = addressed(message)?;
        self.liveness_call(
            "deleteMessage",
            &json!({ "chat_id": chat_id, "message_id": message_id }),
        )
        .await
        .map(drop)
    }

    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError> {
        self.finalize_in_place(message, reply).await
    }
}

#[async_trait]
impl TextStream for TelegramDriver {
    fn limits(&self) -> StreamLimits {
        StreamLimits {
            min_interval: MIN_EDIT_INTERVAL,
            max_chars: MAX_STREAM_CHARS,
        }
    }

    async fn show(
        &self,
        target: &LivenessTarget,
        message: Option<&MessageRef>,
        text: &StreamedText,
        cancel: bool,
    ) -> Result<MessageRef, TransportError> {
        let mut rendered = bounded(text.text.as_str());
        if text.truncated {
            let marker = TRUNCATION_MARKER.encode_utf16().count();
            while rendered.encode_utf16().count() + marker > MAX_MESSAGE_CHARS {
                rendered.pop();
            }
            rendered.push_str(TRUNCATION_MARKER);
        }
        let Some(message) = message else {
            return self
                .post_text(target, rendered, cancel, LinkPreviews::Default)
                .await;
        };
        self.edit_text(
            message,
            rendered,
            cancel,
            LinkPreviews::Default,
            Edit::Update,
        )
        .await?;
        Ok(message.clone())
    }

    async fn discard(&self, message: &MessageRef) -> Result<(), TransportError> {
        ProgressMessage::delete(self, message).await
    }

    async fn finalize(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
        _generation: u64,
    ) -> Result<(), TransportError> {
        self.finalize_in_place(message, reply).await
    }
}

#[async_trait]
impl CancelButton for TelegramDriver {
    async fn ack(&self, press: &CancelPress) -> Result<(), TransportError> {
        let AckToken::Telegram { callback_query_id } = &press.ack else {
            return Err(TransportError::Response);
        };
        self.liveness_call(
            "answerCallbackQuery",
            &json!({ "callback_query_id": callback_query_id, "text": "Stopping\u{2026}" }),
        )
        .await
        .map(drop)
    }
}

impl TelegramDriver {
    fn url(&self, method: &str) -> String {
        format!("{}/bot{}/{method}", self.endpoint, self.token.expose())
    }

    fn liveness_request(
        &self,
        method: &str,
        body: &Value,
    ) -> Result<reqwest::RequestBuilder, TransportError> {
        if self
            .liveness_cooldown_until
            .lock()
            .is_some_and(|until| until > tokio::time::Instant::now())
        {
            return Err(TransportError::ProgressCooldown);
        }
        #[allow(
            clippy::map_err_ignore,
            reason = "serializing a serde_json::Value cannot fail: it holds no non-string map \
                      keys and serde_json::Number rejects non-finite floats"
        )]
        let request = self
            .http
            .post(self.url(method))
            .header("content-type", "application/json")
            .body(serde_json::to_vec(body).map_err(|_| TransportError::Response)?)
            .timeout(LIVENESS_REQUEST_TIMEOUT);
        Ok(request)
    }

    async fn liveness_call(&self, method: &str, body: &Value) -> Result<Value, TransportError> {
        let response = self
            .liveness_request(method, body)?
            .send()
            .await
            .map_err(super::request_failed)?;
        let bytes = response.bytes().await.map_err(super::request_failed)?;
        let body =
            serde_json::from_slice::<Value>(&bytes).map_err(TransportError::MalformedResponse)?;
        self.liveness_result(body)
    }

    fn liveness_result(&self, body: Value) -> Result<Value, TransportError> {
        if body["ok"] == Value::Bool(true) {
            return Ok(body);
        }
        Err(TransportError::Service {
            code: if self.record_liveness_cooldown(&body) {
                "retry-after".into()
            } else {
                described(&body).into()
            },
        })
    }

    fn record_liveness_cooldown(&self, body: &Value) -> bool {
        let Some(retry) = retry_after_from_body(&body["parameters"], MAX_LIVENESS_COOLDOWN) else {
            return false;
        };
        let until = tokio::time::Instant::now() + retry.wait;
        let mut cooldown = self.liveness_cooldown_until.lock();
        *cooldown = (*cooldown).max(Some(until));
        true
    }

    async fn post_text(
        &self,
        target: &LivenessTarget,
        text: String,
        cancel: bool,
        previews: LinkPreviews,
    ) -> Result<MessageRef, TransportError> {
        let LivenessTarget::Telegram {
            chat_id,
            message_thread_id,
            ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        let mut body = json!({
            "chat_id": chat_id,
            "text": text,
            "reply_markup": reply_markup(*chat_id, *message_thread_id, cancel),
        });
        if let Some(message_thread_id) = message_thread_id {
            body["message_thread_id"] = json!(message_thread_id);
        }
        if let LinkPreviews::Disabled = previews {
            body["link_preview_options"] = json!({"is_disabled": true});
        }
        let posted = self.liveness_call("sendMessage", &body).await?;
        let id = posted["result"]["message_id"]
            .as_i64()
            .filter(|id| *id > 0)
            .ok_or(TransportError::Response)?;
        Ok(MessageRef {
            target: target.clone(),
            id: id.to_string(),
        })
    }

    async fn edit_text(
        &self,
        message: &MessageRef,
        text: String,
        cancel: bool,
        previews: LinkPreviews,
        edit: Edit<'_>,
    ) -> Result<(), TransportError> {
        let (chat_id, message_thread_id, message_id) = addressed(message)?;
        let mut body = json!({
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "reply_markup": reply_markup(chat_id, message_thread_id, cancel),
        });
        if let LinkPreviews::Disabled = previews {
            body["link_preview_options"] = json!({"is_disabled": true});
        }
        let result = match edit {
            Edit::Update => self.liveness_call("editMessageText", &body).await,
            Edit::Final(footer) => {
                add_footer_entity(&mut body, footer);
                let request = self.liveness_request("editMessageText", &body)?;
                self.final_edit(request).await.map_err(final_edit_failure)
            }
        };
        match result {
            Ok(_) => Ok(()),
            Err(TransportError::Service { ref code }) if code.contains(NOT_MODIFIED) => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn final_edit(&self, request: reqwest::RequestBuilder) -> Result<Value, TransportError> {
        let response = request.send().await.map_err(super::request_failed)?;
        let status = response.status();
        let body = super::reply_body(
            status,
            response.bytes().await.map_err(super::request_failed),
        )?;
        if !status.is_success() {
            let refusal = TransportError::ReplyRefused {
                status: status.as_u16(),
                service_code: body["error_code"].as_i64(),
            };
            if body["ok"] != false {
                return Err(refusal);
            }
            if refusal.fate() == PostFate::Unconfirmed {
                self.record_liveness_cooldown(&body);
                return Err(refusal);
            }
        }
        if !body["ok"].is_boolean() {
            return Err(TransportError::Response);
        }
        self.liveness_result(body)
    }

    async fn finalize_in_place(
        &self,
        message: &MessageRef,
        reply: &OutboundReply,
    ) -> Result<(), TransportError> {
        let chunks = crate::progress::Footer::chunks(
            &reply.text,
            reply.footer.as_ref().map(crate::progress::Footer::line),
            MAX_MESSAGE_CHARS,
            TextUnit::Utf16,
        );
        if !reply.images.is_empty() || chunks.len() != 1 {
            return Err(TransportError::Service {
                code: "answer-does-not-fit".into(),
            });
        }
        self.edit_text(
            message,
            chunks[0].text.clone(),
            false,
            LinkPreviews::Default,
            Edit::Final(reply.footer.as_ref()),
        )
        .await
    }
}

fn final_edit_failure(source: TransportError) -> TransportError {
    match source.fate() {
        PostFate::Refused => source,
        PostFate::Unconfirmed => TransportError::Undelivered {
            confirmed: 0,
            fate: PostFate::Unconfirmed,
            files: PostFate::Refused,
            source: Box::new(source),
        },
    }
}

fn add_footer_entity(body: &mut Value, footer: Option<&crate::progress::Footer>) {
    if let Some(entities) = body["text"]
        .as_str()
        .and_then(|text| footer_entities(text, footer))
    {
        body["entities"] = entities;
    }
}

fn footer_entities(text: &str, footer: Option<&crate::progress::Footer>) -> Option<Value> {
    let footer = footer?;
    let answer = text.strip_suffix(footer.line())?;
    Some(
        json!([{"type": "italic", "offset": answer.encode_utf16().count(), "length": footer.line().encode_utf16().count()}]),
    )
}

fn addressed(message: &MessageRef) -> Result<(i64, Option<i64>, i64), TransportError> {
    let LivenessTarget::Telegram {
        chat_id,
        message_thread_id,
        ..
    } = &message.target
    else {
        return Err(TransportError::Response);
    };
    let id = message
        .id
        .parse::<i64>()
        .ok()
        .filter(|id| *id > 0)
        .ok_or(TransportError::Response)?;
    Ok((*chat_id, *message_thread_id, id))
}

fn reply_markup(chat_id: i64, message_thread_id: Option<i64>, cancel: bool) -> Value {
    if !cancel {
        return json!({ "inline_keyboard": [] });
    }
    json!({
        "inline_keyboard": [[{
            "text": "Stop",
            "callback_data": format!(
                "{CANCEL_CALLBACK_PREFIX}{}",
                conversation_id(chat_id, message_thread_id)
            ),
        }]]
    })
}

fn bounded(text: &str) -> String {
    split_message(text, MAX_MESSAGE_CHARS, TextUnit::Utf16)
        .into_iter()
        .next()
        .unwrap_or_default()
}

#[derive(Clone, Copy)]
enum TelegramMedia {
    Photo,
    Animation,
    Voice,
    Audio,
    Video,
}

impl TelegramMedia {
    const TYPES: [(&'static str, Self); 7] = [
        ("image/png", Self::Photo),
        ("image/jpeg", Self::Photo),
        ("image/gif", Self::Animation),
        ("audio/ogg", Self::Voice),
        ("audio/mpeg", Self::Audio),
        ("audio/mp4", Self::Audio),
        ("video/mp4", Self::Video),
    ];

    fn classify(
        asset: dekopon_agent::attachment::AttachmentReference,
        image: &dekopon_agent::attachment::GeneratedImage,
    ) -> Result<Self, dekopon_agent::attachment::MediaSendRefusal> {
        Self::TYPES
            .iter()
            .find_map(|(mime, method)| (*mime == image.media_type()).then_some(*method))
            .ok_or_else(
                || dekopon_agent::attachment::MediaSendRefusal::UnsupportedType {
                    asset,
                    platform: "Telegram",
                    accepted: Self::TYPES.map(|(mime, _)| mime).join(", "),
                },
            )
    }

    fn method(self) -> &'static str {
        match self {
            Self::Photo => "sendPhoto",
            Self::Animation => "sendAnimation",
            Self::Voice => "sendVoice",
            Self::Audio => "sendAudio",
            Self::Video => "sendVideo",
        }
    }

    fn field(self) -> &'static str {
        match self {
            Self::Photo => "photo",
            Self::Animation => "animation",
            Self::Voice => "voice",
            Self::Audio => "audio",
            Self::Video => "video",
        }
    }

    fn accepted(self, value: Option<&Value>) -> bool {
        match self {
            Self::Photo => value
                .and_then(Value::as_array)
                .is_some_and(|photo| !photo.is_empty()),
            Self::Animation | Self::Voice | Self::Audio | Self::Video => value
                .and_then(|file| file["file_id"].as_str())
                .is_some_and(|id| !id.is_empty()),
        }
    }
}

#[async_trait]
impl ChatDriver for TelegramDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        dekopon_agent::attachment::AttachmentLimit::new(
            ATTACHMENTS_PER_REPLY,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    fn attachment_preflight(&self) -> Option<dekopon_agent::attachment::AttachmentPreflight> {
        Some(|asset, image| {
            TelegramMedia::classify(asset, image)
                .map(drop)
                .map_err(Into::into)
        })
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let mut reply = reply;
        let media = super::hydration::classify_media(&reply.images, TelegramMedia::classify)?;
        let mut images = super::hydration::ImageQueue::new(std::mem::take(&mut reply.images));
        let text = &reply.text;
        let footer = reply.footer.as_ref();
        let ReplyTarget::Telegram {
            chat_id,
            reply_to,
            message_thread_id,
        } = target
        else {
            return Err(TransportError::Response);
        };
        let (chat_id, reply_to, message_thread_id) = (*chat_id, *reply_to, *message_thread_id);
        if !images.is_empty() {
            let total = images.len();
            let caption_fits = text.encode_utf16().count() <= MAX_MEDIA_CAPTION_CHARS;
            let captioned = if caption_fits { text.len() } else { 0 };
            let unsent = |sent: usize, error| TransportError::PartialDelivery {
                confirmed: captioned,
                source: Box::new(error),
                failed_attachments: (sent..total).collect(),
            };
            let caption = footer.and_then(|footer| {
                crate::progress::Footer::caption(
                    text,
                    footer.line(),
                    MAX_MEDIA_CAPTION_CHARS,
                    TextUnit::Utf16,
                )
            });
            let caption_footer = caption.as_ref().and(footer);
            let mut sent = 0;
            for kind in media {
                let (index, image) = match images.next().await.ok_or(TransportError::Response)? {
                    Ok(read) => read,
                    Err(error) if sent > 0 => return Err(unsent(sent, error)),
                    Err(error) => return Err(error),
                };
                let caption = (index == 0 && caption_fits)
                    .then_some((caption.as_deref().unwrap_or(text), caption_footer));
                match self
                    .send_media(chat_id, reply_to, message_thread_id, caption, (kind, image))
                    .await
                {
                    Ok(()) => sent += 1,
                    Err(error) if sent > 0 => return Err(unsent(sent, error)),
                    Err(error) => return Err(first_part_failure(error)),
                }
            }
            if caption_fits && (footer.is_none() || caption.is_some()) {
                return (sent > 0).then_some(()).ok_or(TransportError::Response);
            }
            if caption_fits {
                reply.text.clear();
            }
            return self
                .send_text_chunks(
                    chat_id,
                    reply_to,
                    message_thread_id,
                    &reply,
                    Some(captioned),
                )
                .await;
        }
        self.send_text_chunks(chat_id, reply_to, message_thread_id, &reply, None)
            .await
    }

    fn typing(&self) -> Option<&dyn TypingLease> {
        Some(self)
    }

    fn progress(&self) -> Option<&dyn ProgressMessage> {
        Some(self)
    }

    fn stream(&self) -> Option<&dyn TextStream> {
        Some(self)
    }

    fn reaction(&self) -> Option<&dyn InboundReaction> {
        Some(self)
    }

    fn steer_ack(&self) -> Option<&dyn SteerAck> {
        Some(self)
    }

    fn cancel_button(&self) -> Option<&dyn CancelButton> {
        Some(self)
    }
}

impl TelegramDriver {
    async fn send_text_chunks(
        &self,
        chat_id: i64,
        reply_to: Option<i64>,
        message_thread_id: Option<i64>,
        reply: &OutboundReply,
        captioned: Option<usize>,
    ) -> Result<(), TransportError> {
        let mut arrived = captioned;
        let mut delivered = false;
        let footer = reply.footer.as_ref();
        let chunks = crate::progress::Footer::chunks(
            &reply.text,
            footer.map(crate::progress::Footer::line),
            MAX_MESSAGE_CHARS,
            TextUnit::Utf16,
        );
        let last = chunks.len().saturating_sub(1);
        for (index, chunk) in chunks.into_iter().enumerate() {
            let first_text_reply = (captioned.is_none() && index == 0)
                .then_some(reply_to)
                .flatten();
            let sent = self
                .send_text(
                    chat_id,
                    first_text_reply,
                    message_thread_id,
                    chunk.text,
                    if index == last { footer } else { None },
                )
                .await;
            match (sent, arrived) {
                (Ok(()), _) => {
                    arrived = Some(chunk.confirms);
                    delivered = true;
                }
                (Err(error), Some(confirmed)) => {
                    return Err(TransportError::PartialDelivery {
                        confirmed,
                        source: Box::new(error),
                        failed_attachments: Vec::new(),
                    });
                }
                (Err(error), None) => return Err(first_part_failure(error)),
            }
        }
        delivered.then_some(()).ok_or(TransportError::Response)
    }

    async fn send_text(
        &self,
        chat_id: i64,
        reply_to: Option<i64>,
        message_thread_id: Option<i64>,
        text: String,
        footer: Option<&crate::progress::Footer>,
    ) -> Result<(), TransportError> {
        let mut body = json!({ "chat_id": chat_id, "text": text });
        add_footer_entity(&mut body, footer);
        if let Some(reply_to) = reply_to {
            body["reply_to_message_id"] = json!(reply_to);
        }
        if let Some(message_thread_id) = message_thread_id {
            body["message_thread_id"] = json!(message_thread_id);
        }
        let payload = axum::body::Bytes::from(body.to_string());
        self.send_part(chat_id, message_thread_id, || {
            Ok(self
                .http
                .post(self.url("sendMessage"))
                .header("content-type", "application/json")
                .body(payload.clone()))
        })
        .await
        .map(drop)
    }

    async fn send_media(
        &self,
        chat_id: i64,
        reply_to: Option<i64>,
        message_thread_id: Option<i64>,
        caption: Option<(&str, Option<&crate::progress::Footer>)>,
        (kind, image): (TelegramMedia, super::hydration::HydratedImage),
    ) -> Result<(), TransportError> {
        let bytes = axum::body::Bytes::from(image.bytes);
        let result = self
            .send_part(chat_id, message_thread_id, || {
                let part =
                    reqwest::multipart::Part::stream_with_length(bytes.clone(), bytes.len() as u64)
                        .file_name(image.filename.clone())
                        .mime_str(&image.media_type)?;
                let mut form = reqwest::multipart::Form::new()
                    .text("chat_id", chat_id.to_string())
                    .part(kind.field(), part);
                if let Some((caption, footer)) = caption {
                    form = form.text("caption", caption.to_owned());
                    if let Some(entities) = footer_entities(caption, footer) {
                        form = form.text("caption_entities", entities.to_string());
                    }
                }
                if let Some(reply_to) = reply_to {
                    form = form.text(
                        "reply_parameters",
                        json!({"message_id": reply_to}).to_string(),
                    );
                }
                if let Some(message_thread_id) = message_thread_id {
                    form = form.text("message_thread_id", message_thread_id.to_string());
                }
                Ok(self.http.post(self.url(kind.method())).multipart(form))
            })
            .await?;
        kind.accepted(result.get(kind.field()))
            .then_some(())
            .ok_or(TransportError::Response)
    }

    async fn send_part(
        &self,
        chat_id: i64,
        message_thread_id: Option<i64>,
        request: impl Fn() -> Result<reqwest::RequestBuilder, reqwest::Error>,
    ) -> Result<Value, TransportError> {
        let mut retry = RateLimitRetry::Once;
        loop {
            let response = request()
                .map_err(super::request_failed)?
                .send()
                .await
                .map_err(super::request_failed)?;
            let status = response.status();
            let header = super::retry_after_header(&response);
            let read = response.bytes().await.map_err(super::request_failed);
            let mut body = super::reply_body(status, read)?;
            if status.is_success() && body["ok"] == true {
                let result = body["result"].take();
                if result["message_id"].as_i64().is_none_or(|id| id <= 0)
                    || result["chat"]["id"].as_i64() != Some(chat_id)
                    || topic_id(&result) != message_thread_id
                    || (result["is_topic_message"] == true && message_thread_id.is_none())
                {
                    return Err(TransportError::Response);
                }
                return Ok(result);
            }
            let code = body["error_code"].as_i64();
            let delay = retry_after_from_body(&body["parameters"], RateLimitRetry::LIMIT)
                .map(|retry| retry.wait);
            let flooded = status == reqwest::StatusCode::TOO_MANY_REQUESTS
                || code == Some(429)
                || (status.is_success()
                    && code.is_none()
                    && body["ok"] == false
                    && delay.is_some());
            if flooded && retry.wait(delay.or(header)).await {
                continue;
            }
            if status.is_success() && body["ok"] != false {
                return Err(TransportError::Response);
            }
            return Err(TransportError::ReplyRefused {
                status: status.as_u16(),
                service_code: code,
            });
        }
    }
}

fn first_part_failure(error: TransportError) -> TransportError {
    if let TransportError::ReplyRefused {
        status,
        service_code,
    } = &error
    {
        dekopon_core::warn_event!(
            event: "gateway_reply_refused",
            class: "service",
            http.response.status_code = status,
            service_code
        );
    }
    error
}

async fn decode(response: reqwest::Response) -> Result<Value, TransportError> {
    let status = response.status();
    let bytes = response.bytes().await.map_err(super::request_failed)?;
    let body =
        serde_json::from_slice::<Value>(&bytes).map_err(TransportError::MalformedResponse)?;
    if status.is_success() && body["ok"] == Value::Bool(true) {
        return Ok(body);
    }
    Err(TransportError::Service {
        code: if status.is_success() {
            described(&body).into()
        } else {
            dekopon_core::RemoteText::numbered("http-", i64::from(status.as_u16()))
        },
    })
}

fn described(body: &Value) -> String {
    body["description"]
        .as_str()
        .unwrap_or("unknown")
        .chars()
        .take(64)
        .collect()
}

#[cfg(test)]
mod tests {
    use dekopon_model::ModelText;
    use dekopon_test_support::CaptureLayer;
    use tracing_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};

    use super::*;

    const MAX_CALLBACK_DATA_BYTES: usize = 64;

    struct BotApi {
        base: String,
        calls: Arc<parking_lot::Mutex<Vec<(String, Value)>>>,
    }

    impl BotApi {
        fn methods(&self) -> Vec<String> {
            self.calls
                .lock()
                .iter()
                .map(|(method, _)| method.clone())
                .collect()
        }

        fn bodies(&self, method: &str) -> Vec<Value> {
            self.calls
                .lock()
                .iter()
                .filter(|(called, _)| called == method)
                .map(|(_, body)| body.clone())
                .collect()
        }

        fn body(&self, method: &str) -> Value {
            let mut bodies = self.bodies(method);
            assert_eq!(bodies.len(), 1, "{method} was called exactly once");
            bodies.remove(0)
        }
    }

    fn bot_api<H>(handler: H) -> BotApi
    where
        H: Fn(&str, &Value) -> Value + Send + Sync + 'static,
    {
        async_bot_api(move |method, body| std::future::ready(handler(&method, body)))
    }

    #[allow(
        clippy::let_underscore_must_use,
        reason = "a mock that cannot finish writing its canned response leaves the driver under \
                  test without one, which is what the calling test already asserts on"
    )]
    fn async_bot_api<H, F>(handler: H) -> BotApi
    where
        H: Fn(String, &Value) -> F + Send + Sync + 'static,
        F: Future<Output = Value> + Send,
    {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("mock endpoint binds");
        let address = listener.local_addr().expect("mock endpoint address");
        listener
            .set_nonblocking(true)
            .expect("mock endpoint is pollable");
        let listener = tokio::net::TcpListener::from_std(listener).expect("mock endpoint adopts");
        let calls = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        tokio::spawn(async move {
            let handler = Arc::new(handler);
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let handler = Arc::clone(&handler);
                let recorded = Arc::clone(&recorded);
                tokio::spawn(async move {
                    let mut stream = stream;
                    let Some((path, body)) = read_request(&mut stream).await else {
                        return;
                    };
                    let method = path
                        .rsplit('/')
                        .next()
                        .unwrap_or_default()
                        .split('?')
                        .next()
                        .unwrap_or_default()
                        .to_owned();
                    let body = serde_json::from_str::<Value>(&body).unwrap_or(Value::Null);
                    recorded.lock().push((method.clone(), body.clone()));
                    let encoded = serde_json::to_vec(&(*handler)(method, &body).await)
                        .expect("mock response serializes");
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        encoded.len()
                    );
                    use tokio::io::AsyncWriteExt as _;
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&encoded).await;
                    let _ = stream.flush().await;
                });
            }
        });
        BotApi {
            base: format!("http://{address}"),
            calls,
        }
    }

    async fn read_request(stream: &mut tokio::net::TcpStream) -> Option<(String, String)> {
        use tokio::io::AsyncReadExt as _;
        let mut bytes = Vec::new();
        let mut buffer = [0_u8; 1024];
        let header_end = loop {
            let read = stream.read(&mut buffer).await.ok()?;
            if read == 0 {
                return None;
            }
            bytes.extend_from_slice(&buffer[..read]);
            if let Some(at) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                break at + 4;
            }
        };
        let head = String::from_utf8_lossy(&bytes[..header_end]).into_owned();
        let path = head.lines().next()?.split_whitespace().nth(1)?.to_owned();
        let length = head
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length: ")
                    .and_then(|value| value.parse::<usize>().ok())
            })
            .unwrap_or_default();
        while bytes.len() < header_end + length {
            let read = stream.read(&mut buffer).await.ok()?;
            if read == 0 {
                return None;
            }
            bytes.extend_from_slice(&buffer[..read]);
        }
        Some((
            path,
            String::from_utf8_lossy(&bytes[header_end..header_end + length]).into_owned(),
        ))
    }

    fn driver(base: &str) -> TelegramDriver {
        TelegramDriver {
            endpoint: base.to_owned(),
            token: Redacted::new("test-token".to_owned()),
            http: credential_client(Duration::from_secs(5))
                .build()
                .expect("test client builds"),
            liveness_cooldown_until: dekopon_concurrency::Mutex::new(
                "telegram.liveness_cooldown",
                None,
            ),
        }
    }

    fn transport(base: &str) -> TelegramTransport {
        TelegramTransport::new(
            "family".to_owned(),
            base.to_owned(),
            "test-token".to_owned(),
        )
        .expect("telegram transport builds")
    }

    fn accepted(result: Value) -> Value {
        json!({ "ok": true, "result": result })
    }

    fn posting(method: &str, _: &Value) -> Value {
        if method == "sendMessage" {
            return accepted(json!({ "message_id": 9, "chat": { "id": 42 } }));
        }
        accepted(json!(true))
    }

    fn target() -> LivenessTarget {
        LivenessTarget::Telegram {
            chat_id: 42,
            message_thread_id: None,
            message_id: 7,
        }
    }

    fn topic_target() -> LivenessTarget {
        LivenessTarget::Telegram {
            chat_id: 42,
            message_thread_id: Some(11),
            message_id: 7,
        }
    }

    fn surface() -> MessageRef {
        MessageRef {
            target: target(),
            id: "9".to_owned(),
        }
    }

    fn longer_than_one_message() -> ModelText {
        let events = dekopon_model::events_from_transcript(
            dekopon_test_support::OPENAI_CHAT_COMPLETIONS_TWO_DELTAS,
            dekopon_model::TranscriptDialect::ChatCompletions,
        )
        .expect("the recorded transcript parses");
        let delta = dekopon_test_support::scripted_text(&events);
        assert!(!delta.is_empty(), "the transcript carries visible text");
        let mut whole = ModelText::default();
        while whole.as_str().chars().count() <= MAX_MESSAGE_CHARS {
            whole.push(&delta);
        }
        whole
    }

    fn one_update(update: Value) -> impl Fn(&str, &Value) -> Value + Send + Sync + 'static {
        move |method, body| {
            if method == "getUpdates" {
                return accepted(json!([update.clone()]));
            }
            posting(method, body)
        }
    }

    #[tokio::test]
    async fn telegram_advertises_every_surface_the_bot_api_has() {
        let driver = driver("http://127.0.0.1:1");
        assert!(driver.typing().is_some());
        assert!(driver.progress().is_some());
        assert!(driver.stream().is_some());
        assert!(driver.reaction().is_some());
        assert!(driver.cancel_button().is_some());
        assert!(
            driver.status().is_none(),
            "the Bot API has no durable working state to set"
        );
    }

    #[tokio::test]
    async fn steering_ack_sets_eyes_on_the_inbound_message() {
        let api = bot_api(posting);
        driver(&api.base)
            .steer_ack()
            .expect("steering ack")
            .seen(&target())
            .await
            .expect("eyes accepted");
        assert_eq!(
            api.bodies("setMessageReaction"),
            [json!({
                "chat_id": 42, "message_id": 7, "reaction": [{ "type": "emoji", "emoji": "👀" }]
            })]
        );
    }

    #[tokio::test]
    async fn a_reaction_is_set_on_the_inbound_message_and_taken_back_by_an_empty_list() {
        let api = bot_api(posting);
        let driver = driver(&api.base);
        driver
            .set(&target(), true)
            .await
            .expect("the reaction lands");
        driver
            .set(&target(), false)
            .await
            .expect("the reaction is taken back");
        let bodies = api.bodies("setMessageReaction");
        assert_eq!(bodies[0]["chat_id"], 42);
        assert_eq!(
            bodies[0]["message_id"], 7,
            "the reaction goes on the message being answered"
        );
        assert_eq!(
            bodies[0]["reaction"],
            json!([{ "type": "emoji", "emoji": WORKING_REACTION }])
        );
        assert_eq!(
            bodies[1]["reaction"],
            json!([]),
            "Telegram replaces the whole set, so an empty list is how one is removed"
        );
    }

    #[tokio::test]
    async fn a_progress_message_is_posted_edited_and_deleted() {
        let api = bot_api(posting);
        let driver = driver(&api.base);
        assert_eq!(
            ProgressMessage::limits(&driver),
            ProgressLimits {
                max_chars: MAX_MESSAGE_CHARS,
                min_edit_interval: Duration::from_secs(3),
            }
        );
        let message = driver
            .post(&target(), &ProgressText::for_test("Working on it…"), false)
            .await
            .expect("the progress message posts");
        assert_eq!(message.id, "9");
        assert_eq!(message.target, target());
        driver
            .edit(
                &message,
                &ProgressText::for_test("Running gpt-image…"),
                false,
            )
            .await
            .expect("the progress message edits");
        driver
            .delete(&message)
            .await
            .expect("the progress message deletes");
        assert_eq!(
            api.methods(),
            ["sendMessage", "editMessageText", "deleteMessage"]
        );
        let posted = api.body("sendMessage");
        assert_eq!(posted["chat_id"], 42);
        assert_eq!(posted["text"], "Working on it…");
        let edited = api.body("editMessageText");
        assert_eq!(edited["chat_id"], 42);
        assert_eq!(edited["message_id"], 9);
        assert_eq!(edited["text"], "Running gpt-image…");
        let deleted = api.body("deleteMessage");
        assert_eq!(deleted["chat_id"], 42);
        assert_eq!(deleted["message_id"], 9);
    }

    #[tokio::test]
    async fn progress_finalization_restores_the_apis_default_preview_state() {
        use parking_lot::Mutex;
        use std::sync::Arc;

        let states = Arc::new(Mutex::new(Vec::new()));
        let observed = Arc::clone(&states);
        let api = bot_api(move |method, body| {
            let disabled = body["link_preview_options"]["is_disabled"]
                .as_bool()
                .unwrap_or(false);
            observed.lock().push(disabled);
            posting(method, body)
        });
        let driver = driver(&api.base);
        let text = ProgressText::for_test("https://example.com…");
        let message = ProgressMessage::post(&driver, &target(), &text, false)
            .await
            .unwrap();
        ProgressMessage::edit(&driver, &message, &text, false)
            .await
            .unwrap();
        ProgressMessage::finalize(
            &driver,
            &message,
            &OutboundReply::text("https://example.com"),
        )
        .await
        .unwrap();
        assert_eq!(
            api.body("sendMessage")["link_preview_options"],
            json!({"is_disabled": true})
        );
        let edits = api.bodies("editMessageText");
        assert_eq!(edits.len(), 2);
        assert_eq!(
            edits[0]["link_preview_options"],
            json!({"is_disabled": true})
        );
        assert!(edits[1].get("link_preview_options").is_none());
        assert_eq!(*states.lock(), [true, true, false]);
    }

    #[tokio::test]
    async fn an_edit_that_changes_nothing_is_the_success_it_describes() {
        let api = bot_api(|_, _| {
            json!({
                "ok": false,
                "description":
                    "Bad Request: message is not modified: specified new message content and \
                     reply markup are exactly the same as a current content and reply markup of \
                     the message",
            })
        });
        let driver = driver(&api.base);
        driver
            .edit(&surface(), &ProgressText::for_test("Working on it…"), false)
            .await
            .expect("a re-render of unchanged state is not a failure");
    }

    #[tokio::test]
    async fn a_rejected_edit_surfaces_the_bot_api_description() {
        let api = bot_api(
            |_, _| json!({ "ok": false, "description": "Bad Request: message to edit not found" }),
        );
        let driver = driver(&api.base);
        let error = driver
            .edit(&surface(), &ProgressText::for_test("Working on it…"), false)
            .await
            .expect_err("a deleted message cannot be edited");
        assert!(
            matches!(&error, TransportError::Service { code } if code.contains("message to edit not found")),
            "{error:?}"
        );
    }

    fn reply_target() -> ReplyTarget {
        ReplyTarget::Telegram {
            chat_id: 42,
            reply_to: None,
            message_thread_id: None,
        }
    }

    #[tokio::test]
    async fn a_flood_limit_refuses_one_call_and_skips_calls_during_cooldown() {
        let api = bot_api(|method, body| {
            if method == "sendChatAction" {
                return json!({"ok":false, "parameters":{"retry_after":30}});
            }
            posting(method, body)
        });
        let driver = driver(&api.base);
        let first = driver
            .renew(&target())
            .await
            .expect_err("the flood limit fails the call it answered");
        assert!(
            matches!(&first, TransportError::Service { code } if code == "retry-after"),
            "{first:?}"
        );
        let second = driver
            .renew(&target())
            .await
            .expect_err("the cooldown suppresses the call");
        assert!(
            matches!(&second, TransportError::ProgressCooldown),
            "{second:?}"
        );
        let edit = ProgressMessage::finalize(&driver, &surface(), &OutboundReply::text("done"))
            .await
            .expect_err("the cooldown prevents dispatch");
        assert_eq!(edit.fate(), PostFate::Refused);
        assert_eq!(api.methods(), ["sendChatAction"]);
        driver
            .reply(&reply_target(), OutboundReply::text("done"))
            .await
            .expect("an ordinary reply can still go out");
        assert_eq!(api.methods(), ["sendChatAction", "sendMessage"]);
    }

    #[tokio::test]
    async fn overlapping_replies_keep_the_latest_progress_deadline() {
        use crate::tests::step_clock;
        use tokio::sync::Notify;

        let refusal = |seconds| json!({"ok": false, "parameters": {"retry_after": seconds}});
        for (second, remaining) in [(Some(1), 3), (None, 3), (Some(6), 6), (Some(600), 300)] {
            let reaction_sent = Arc::new(Notify::new());
            let typing_done = Arc::new(Notify::new());
            let release = Arc::clone(&typing_done);
            let api = async_bot_api(move |method, _| {
                let reaction_sent = Arc::clone(&reaction_sent);
                let typing_done = Arc::clone(&typing_done);
                async move {
                    match method.as_str() {
                        "sendChatAction" => {
                            reaction_sent.notified().await;
                            refusal(4)
                        }
                        "setMessageReaction" => {
                            reaction_sent.notify_one();
                            typing_done.notified().await;
                            second.map_or_else(|| accepted(json!(true)), refusal)
                        }
                        _ => accepted(json!(true)),
                    }
                }
            });
            let driver = driver(&api.base);
            let target = target();
            let typing = async {
                let error = driver.renew(&target).await.unwrap_err();
                assert!(matches!(error, TransportError::Service { code } if code == "retry-after"));
                step_clock(Duration::from_secs(1)).await;
                release.notify_one();
            };
            let ((), reaction) = tokio::join!(typing, driver.set(&target, true));
            match second {
                None => reaction.unwrap(),
                Some(_) => assert!(matches!(
                    reaction, Err(TransportError::Service { code }) if code == "retry-after"
                )),
            }

            step_clock(Duration::from_secs(remaining - 1)).await;
            let skipped = driver.delete(&surface()).await;
            assert_eq!(api.methods().len(), 2, "second wait: {second:?}");
            assert_eq!(skipped.unwrap_err().fate(), PostFate::Refused);

            step_clock(Duration::from_secs(1)).await;
            driver.delete(&surface()).await.unwrap();
            assert_eq!(api.methods()[2..], ["deleteMessage"]);
        }
    }
    #[tokio::test]
    async fn typing_resumes_after_cooldown_and_only_real_refusals_stop_it() {
        use crate::{
            config::{LivenessMode, LivenessSettings, ProgressSurface, ResolvedLiveness},
            progress::{
                AnswerPlace, ProgressDetail, ProgressInputs, ProgressPolicy, Terminal, Visibility,
            },
            session::SessionCancellation,
            tests::{capture_spans, wait_for_events},
        };
        use dekopon_agent::{ProgressEvent, ProgressSink as _};

        let wait = 3 * TYPING_RENEW_INTERVAL;
        for refused_again in [false, true] {
            let first = std::sync::atomic::AtomicBool::new(true);
            let api = bot_api(move |method, body| {
                if method == "sendChatAction" {
                    if first.swap(false, std::sync::atomic::Ordering::Relaxed) {
                        return json!({"ok":false, "parameters":{"retry_after":wait.as_secs()}});
                    }
                    if refused_again {
                        return json!({"ok":false, "description":"action refused"});
                    }
                }
                posting(method, body)
            });
            let settings = LivenessSettings {
                mode: LivenessMode::Native,
                progress: ProgressSurface::Off,
                ..LivenessSettings::default()
            };
            let liveness = Arc::new(ResolvedLiveness {
                settings,
                ..ResolvedLiveness::default()
            });
            let (capture, _guard) = capture_spans();
            let turn = tracing::info_span!("turn", progress.cooldown_skips = tracing::field::Empty);
            let (mut policy, sink) = turn.in_scope(|| {
                ProgressPolicy::start(ProgressInputs {
                    driver: Arc::new(driver(&api.base)),
                    target: Some(target()),
                    reply: reply_target(),
                    transport: "family".into(),
                    detail: ProgressDetail::Plain,
                    settings,
                    keep_alive: liveness.keep_alive.clone(),
                    liveness,
                    cancellation: SessionCancellation::new(),
                    max_duration: None,
                    visibility: Visibility::Normal,
                    answer: AnswerPlace::Progress,
                    sign: None,
                    turn: Arc::default(),
                })
            });
            sink.emit(ProgressEvent::Started {
                agent: "example".into(),
                max_steps: 8,
            });
            let rendered = [
                ("event", "gateway_progress_rendered"),
                ("primitive", "typing"),
            ];
            wait_for_events(&capture, &rendered, 1).await;
            tokio::time::pause();
            tokio::time::sleep(wait - Duration::from_secs(1)).await;
            assert_eq!(api.methods(), ["sendChatAction"]);
            assert_eq!(capture.events_where("dekopon_gatewayd", &rendered).len(), 1);
            tokio::time::advance(TYPING_RENEW_INTERVAL).await;
            tokio::time::resume();
            wait_for_events(&capture, &rendered, 2).await;
            assert_eq!(api.methods(), ["sendChatAction", "sendChatAction"]);
            let degraded = capture.events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_progress_degraded"),
                    ("primitive", "typing"),
                ],
            );
            assert_eq!(degraded.len(), usize::from(refused_again));
            if refused_again {
                tokio::time::pause();
                tokio::time::sleep(TYPING_RENEW_INTERVAL * 2).await;
                tokio::time::resume();
            }
            assert!(
                policy
                    .terminal(Terminal::Answered(OutboundReply::text("done")))
                    .await
                    .accepted()
            );
            drop(turn);
            assert_eq!(
                api.methods(),
                ["sendChatAction", "sendChatAction", "sendMessage"]
            );
            assert_eq!(api.body("sendMessage")["text"], "done");
            assert!(
                capture
                    .records()
                    .iter()
                    .any(|record| record.field("progress.cooldown_skips") == Some("2"))
            );
        }
    }

    #[tokio::test]
    async fn a_streamed_answer_is_one_message_edited_to_the_cumulative_text() {
        let api = bot_api(posting);
        let driver = driver(&api.base);
        assert_eq!(
            TextStream::limits(&driver),
            StreamLimits {
                min_interval: Duration::from_secs(3),
                max_chars: MAX_STREAM_CHARS,
            }
        );
        let streamed = StreamedText {
            ..StreamedText::default()
        };
        let message = driver
            .show(&target(), None, &streamed, true)
            .await
            .expect("the stream posts its message");
        let again = driver
            .show(&target(), Some(&message), &streamed, true)
            .await
            .expect("the stream edits the message it posted");
        assert_eq!(
            again, message,
            "one message per session, grown by edits rather than by posts"
        );
        assert_eq!(api.methods(), ["sendMessage", "editMessageText"]);
        for method in ["sendMessage", "editMessageText"] {
            assert!(api.body(method).get("link_preview_options").is_none());
        }
        assert_eq!(
            api.body("sendMessage")["text"],
            "[empty response]",
            "the Bot API rejects an empty text, so the splitter's floor is what goes out"
        );
    }

    #[tokio::test]
    async fn a_cut_stream_render_says_so_and_still_fits_one_message() {
        let api = bot_api(posting);
        let driver = driver(&api.base);
        let whole = longer_than_one_message();
        let streamed = StreamedText {
            text: whole.truncated(MAX_STREAM_CHARS),
            truncated: true,
            ..StreamedText::default()
        };

        let message = driver
            .show(&target(), None, &streamed, false)
            .await
            .expect("the stream posts its message");
        driver
            .show(&target(), Some(&message), &streamed, false)
            .await
            .expect("the stream edits the message it posted");

        let posted = api.body("sendMessage")["text"]
            .as_str()
            .expect("the post carries its text")
            .to_owned();
        let edited = api.body("editMessageText")["text"]
            .as_str()
            .expect("the edit carries its text")
            .to_owned();
        assert!(
            edited.ends_with(TRUNCATION_MARKER),
            "nothing else on this surface distinguishes a cut answer from a finished one"
        );
        assert_eq!(
            posted, edited,
            "the first render of a cut text is marked the same way the next one is"
        );
        assert_eq!(
            edited.chars().count(),
            MAX_STREAM_CHARS + 1,
            "the marker is paid for by the headroom between the scalar cap and the unit ceiling, \
             so no scalar of the head the policy kept is given up for it"
        );
        assert!(
            edited.encode_utf16().count() <= MAX_MESSAGE_CHARS,
            "an edit one unit past the Bot API's ceiling is rejected whole"
        );
        assert!(
            whole
                .as_str()
                .starts_with(edited.trim_end_matches(TRUNCATION_MARKER)),
            "the marker goes after the head that fit, and stands for the text that did not"
        );
    }

    #[tokio::test]
    async fn a_stream_render_at_the_bot_api_ceiling_takes_its_marker_out_of_the_text() {
        let api = bot_api(posting);
        let driver = driver(&api.base);
        let whole = longer_than_one_message();
        let streamed = StreamedText {
            text: whole.clone(),
            truncated: true,
            ..StreamedText::default()
        };

        driver
            .show(&target(), None, &streamed, false)
            .await
            .expect("the stream posts its message");

        let posted = api.body("sendMessage")["text"]
            .as_str()
            .expect("the post carries its text")
            .to_owned();
        assert_eq!(
            posted.encode_utf16().count(),
            MAX_MESSAGE_CHARS,
            "the marker counts against the ceiling rather than pushing the render past it"
        );
        assert!(posted.ends_with(TRUNCATION_MARKER), "{posted}");
        assert!(
            whole
                .as_str()
                .starts_with(posted.trim_end_matches(TRUNCATION_MARKER)),
            "the marker replaced the last scalar that fit, not text the model never wrote"
        );
    }

    #[tokio::test]
    async fn a_cancel_button_carries_the_conversation_and_is_cleared_when_it_is_not_wanted() {
        let api = bot_api(posting);
        let driver = driver(&api.base);
        let message = driver
            .post(
                &topic_target(),
                &ProgressText::for_test("Working on it…"),
                true,
            )
            .await
            .expect("the progress message posts");
        assert_eq!(
            api.body("sendMessage")["reply_markup"],
            json!({
                "inline_keyboard": [[{ "text": "Stop", "callback_data": "stop:42:11" }]]
            })
        );
        driver
            .edit(&message, &ProgressText::for_test("Stopped."), false)
            .await
            .expect("the progress message edits");
        assert_eq!(
            api.body("editMessageText")["reply_markup"],
            json!({ "inline_keyboard": [] }),
            "an edit that omitted the markup would leave a dead button on screen"
        );
    }

    #[tokio::test]
    async fn only_a_message_marked_as_a_topic_is_a_thread() {
        let in_chat = |extra: Value| {
            let mut message = json!({
                "message_id": 3,
                "from": { "id": 16034700182_i64, "is_bot": false },
                "chat": { "id": -1001, "type": "supergroup" },
                "text": "@dekopon_bot what broke?"
            });
            for (key, value) in extra.as_object().expect("an object of overrides") {
                message[key] = value.clone();
            }
            one_update(json!({ "update_id": 100, "message": message }))
        };

        let mut replying = transport(&bot_api(in_chat(json!({ "message_thread_id": 77 }))).base);
        replying.poll_once().await.expect("one poll cycle");
        let TransportEvent::Message(reply) =
            replying.next().await.expect("the reply is one message")
        else {
            panic!("a message update is a message");
        };
        let mut in_topic = transport(
            &bot_api(in_chat(
                json!({ "message_thread_id": 77, "is_topic_message": true }),
            ))
            .base,
        );
        in_topic.poll_once().await.expect("one poll cycle");
        let TransportEvent::Message(topic) =
            in_topic.next().await.expect("the topic message arrives")
        else {
            panic!("a message update is a message");
        };

        assert_eq!(reply.conversation.kind, ConversationKind::Channel);
        assert_eq!(reply.conversation.key(), "-1001");
        assert_eq!(
            reply.reply,
            ReplyTarget::Telegram {
                chat_id: -1001,
                reply_to: Some(3),
                message_thread_id: None,
            },
            "`sendMessage` takes a forum topic, and this chat has none"
        );
        assert_eq!(topic.conversation.kind, ConversationKind::Thread);
        assert_eq!(topic.conversation.key(), "-1001:77");
    }

    #[tokio::test]
    async fn an_impossible_topic_id_drops_its_own_update_rather_than_the_batch() {
        let capture = CaptureLayer::workspace();
        let _subscriber = tracing_subscriber::registry()
            .with(capture.clone())
            .set_default();
        let api = bot_api(|method, body| {
            if method == "getUpdates" {
                return accepted(json!([
                    {
                        "update_id": 100,
                        "message": {
                            "message_id": 3,
                            "message_thread_id": -5,
                            "is_topic_message": true,
                            "from": { "id": 16034700182_i64, "is_bot": false },
                            "chat": { "id": -1001, "type": "supergroup" },
                            "text": "@dekopon_bot first"
                        }
                    },
                    {
                        "update_id": 101,
                        "message": {
                            "message_id": 4,
                            "from": { "id": 16034700182_i64, "is_bot": false },
                            "chat": { "id": -1001, "type": "supergroup" },
                            "text": "@dekopon_bot second"
                        }
                    }
                ]));
            }
            posting(method, body)
        });
        let mut transport = transport(&api.base);

        transport
            .poll_once()
            .await
            .expect("one bad update is not a failed poll");

        assert_eq!(
            transport.pending.len(),
            1,
            "the update behind it still routes"
        );
        assert_eq!(
            transport.offset, 102,
            "every update in the batch is acknowledged"
        );
        assert!(
            capture
                .spans_text()
                .contains("drop.reason=\"malformed-envelope\""),
            "{}",
            capture.spans_text()
        );
    }

    #[test]
    fn the_cancel_payload_always_fits_the_bot_api_ceiling() {
        let widest = format!(
            "{CANCEL_CALLBACK_PREFIX}{}",
            conversation_id(i64::MIN, Some(i64::MAX))
        );
        assert!(
            widest.len() <= MAX_CALLBACK_DATA_BYTES,
            "{widest} is {} bytes",
            widest.len()
        );
    }

    #[tokio::test]
    async fn a_cancel_press_is_answered_before_the_request_is_queued() {
        let api = bot_api(one_update(json!({
            "update_id": 100,
            "callback_query": {
                "id": "callback-1",
                "from": { "id": 16034700182_i64, "is_bot": false },
                "message": { "message_id": 9, "chat": { "id": 42, "type": "private" } },
                "data": "stop:42"
            }
        })));
        let mut transport = transport(&api.base);
        transport.poll_once().await.expect("one poll cycle");
        assert_eq!(
            api.methods(),
            ["getUpdates", "answerCallbackQuery"],
            "Telegram spins the button until this lands, so it leaves before anything is queued"
        );
        let answered = api.body("answerCallbackQuery");
        assert_eq!(answered["callback_query_id"], "callback-1");
        let event = transport.next().await.expect("the queued request follows");
        let TransportEvent::CancelRequested(request) = event else {
            panic!("a callback query is a cancel request, not a message");
        };
        assert_eq!(request.transport, "family");
        assert_eq!(request.place, StopPlace::Key("42".to_owned()));
        assert_eq!(
            request.subject, "drn:telegram:user::16034700182",
            "the presser comes from the authenticated envelope, never from the payload"
        );
        assert_eq!(request.via, CancelVia::Button);
    }

    #[tokio::test]
    async fn a_refused_acknowledgement_logs_its_class_and_not_the_text_the_service_echoed() {
        // A one-word description looks like a code and can still be the person's word.
        for echoed in [
            "Bad Request: start tag \"meet-me-at-noon\" for bot test-token",
            "lunch",
            "meet-me-at-noon",
        ] {
            let capture = CaptureLayer::workspace();
            let _subscriber = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let api = bot_api(move |method, body| match method {
                "getUpdates" => accepted(json!([{
                    "update_id": 100,
                    "callback_query": {
                        "id": "callback-1",
                        "from": { "id": 16034700182_i64, "is_bot": false },
                        "message": { "message_id": 9, "chat": { "id": 42, "type": "private" } },
                        "data": "stop:42"
                    }
                }])),
                "answerCallbackQuery" => {
                    json!({ "ok": false, "error_code": 400, "description": echoed })
                }
                _ => posting(method, body),
            });
            let mut transport = transport(&api.base);
            transport.poll_once().await.expect("one poll cycle");
            let failed = capture.events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_transport_ack_failed"),
                    ("error.type", "service"),
                ],
            );
            assert_eq!(failed.len(), 1, "{}", capture.events_text());
            assert_eq!(
                failed[0].field("error"),
                Some(
                    format!(
                        "chat service returned an error: [{} bytes of remote text]",
                        echoed.len()
                    )
                    .as_str()
                )
            );
            let logged = capture.text();
            for echo in ["meet-me-at-noon", "lunch", "test-token", "Bad Request"] {
                assert!(!logged.contains(echo), "{echo} in {logged}");
            }
            assert!(matches!(
                transport.next().await,
                Ok(TransportEvent::CancelRequested(_))
            ));
        }
    }

    #[tokio::test]
    async fn a_press_claiming_another_conversation_is_neither_answered_nor_queued() {
        let api = bot_api(one_update(json!({
            "update_id": 100,
            "callback_query": {
                "id": "callback-1",
                "from": { "id": 16034700182_i64, "is_bot": false },
                "message": { "message_id": 9, "chat": { "id": 42, "type": "private" } },
                "data": "stop:99"
            }
        })));
        let mut transport = transport(&api.base);
        transport.poll_once().await.expect("one poll cycle");
        assert_eq!(api.methods(), ["getUpdates"]);
        assert!(transport.pending.is_empty());
        assert_eq!(
            transport.offset, 101,
            "an update this daemon drops is still acknowledged"
        );
    }

    #[tokio::test]
    async fn finalize_turns_the_surface_into_the_answer_and_refuses_what_an_edit_cannot_carry() {
        let api = bot_api(posting);
        let driver = driver(&api.base);
        ProgressMessage::finalize(&driver, &surface(), &OutboundReply::text("the answer"))
            .await
            .expect("the progress message becomes the answer");
        let edited = api.body("editMessageText");
        assert_eq!(edited["text"], "the answer");
        assert_eq!(
            edited["reply_markup"],
            json!({ "inline_keyboard": [] }),
            "the answer keeps no stop button"
        );

        let mut png = b"\x89PNG\r\n\x1a\n".to_vec();
        png.extend_from_slice(b"kitty pixels");
        let with_image = OutboundReply::with_images(
            "here it is",
            vec![
                dekopon_agent::attachment::GeneratedImage::from_png(png)
                    .expect("generated PNG fixture"),
            ],
        );
        let refused = ProgressMessage::finalize(&driver, &surface(), &with_image)
            .await
            .expect_err("an edit cannot add a photo");
        assert!(
            matches!(&refused, TransportError::Service { code } if code == "answer-does-not-fit"),
            "{refused:?}"
        );
        let oversized = OutboundReply::text("x".repeat(MAX_MESSAGE_CHARS + 1));
        let refused = ProgressMessage::finalize(&driver, &surface(), &oversized)
            .await
            .expect_err("an edit cannot split an answer past the ceiling");
        assert!(
            matches!(&refused, TransportError::Service { code } if code == "answer-does-not-fit"),
            "{refused:?}"
        );
        assert_eq!(
            api.methods(),
            ["editMessageText"],
            "a refusal the policy will fall back from costs no call"
        );
    }

    #[tokio::test]
    async fn a_text_bounded_to_one_message_is_one_post() {
        let target = ReplyTarget::Telegram {
            chat_id: 42,
            reply_to: None,
            message_thread_id: None,
        };
        let whole = "x".repeat(MAX_MESSAGE_CHARS);
        assert_eq!(target.bound_to_one_message(&whole), whole);
        for long in [format!("up:\n\n{whole}"), "😀".repeat(2_049)] {
            let api = bot_api(posting);
            let text = target.bound_to_one_message(&long);
            assert!(text.contains("truncated by the gateway"), "{text}");
            driver(&api.base)
                .reply(&target, OutboundReply::text(text.clone()))
                .await
                .unwrap();
            assert_eq!(api.body("sendMessage")["text"], text);
        }
    }

    #[tokio::test]
    async fn a_surface_belonging_to_another_transport_is_refused() {
        let api = bot_api(posting);
        let driver = driver(&api.base);
        let foreign = MessageRef {
            target: LivenessTarget::Discord {
                channel_id: "1".to_owned(),
                message_id: "2".to_owned(),
                conversation_id: "1".to_owned(),
            },
            id: "2".to_owned(),
        };
        let error = driver
            .delete(&foreign)
            .await
            .expect_err("a Discord surface is not a Telegram one");
        assert!(matches!(&error, TransportError::Response), "{error:?}");
        let error = ProgressMessage::finalize(&driver, &foreign, &OutboundReply::text("done"))
            .await
            .expect_err("a local address failure still allows a separate reply");
        assert!(matches!(error, TransportError::Response));
        assert!(api.methods().is_empty());
    }

    #[tokio::test]
    async fn a_finalized_answer_ends_with_an_italic_footer_at_a_utf16_offset() {
        let api = bot_api(posting);
        let driver = driver(&api.base);
        let reply = OutboundReply::text("😀 done").with_footer(Some(crate::progress::Footer::new(
            &["model-a".into()],
            1,
            Duration::from_millis(7999),
        )));
        ProgressMessage::finalize(&driver, &surface(), &reply)
            .await
            .unwrap();
        let posted = api.body("editMessageText");
        assert_eq!(posted["text"], "😀 done\n\nmodel-a · 1 step · 8 s");
        assert_eq!(
            posted["entities"],
            json!([{"type":"italic", "offset":9,"length":22}])
        );
    }
}
