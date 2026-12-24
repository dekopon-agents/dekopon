mod media;
#[cfg(test)]
pub(crate) mod tests_media;
#[cfg(test)]
mod tests_redelivery;

use dekopon_concurrency::{Mutex, Permit, Refuse, Semaphore, Sender};
use std::{
    borrow::Cow,
    collections::{HashSet, VecDeque},
    io,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use axum::{
    Router,
    extract::{RawQuery, Request, State},
    http::StatusCode,
    response::Response,
    routing::{get, post},
};
#[cfg(test)]
use axum::{body::to_bytes, http::header};
use dekopon_broker_protocol::{ChatTransportKind, Conversation, ConversationKind};
use dekopon_core::{AttestedSubject, Redacted, Subject};
use futures_util::{StreamExt as _, future::BoxFuture};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tracing::{Instrument as _, Span};

use crate::{
    asset::{AssetSourceRef, PendingAsset},
    config::{LivenessMode, LivenessSettings},
    restart::{Intake, Kept, OnStop, Original, Phase, Reading, Resume, settled, unreadable},
    transport::{
        AssetFetcher, ChatDriver, ChatTransport, InboundMessage, InboundReaction, InputRefusal,
        LivenessTarget, MediaRefusal, MessageId, OutboundReply, RateLimitRetry, ReplyTarget,
        SeenIds, SteerAck, TextUnit, TransportError, TransportEvent, TransportIdentity,
        TypingLease, bound_inbound, credential_client, receive_span, record_conversation,
        webhook::{
            self, MAX_WEBHOOK_CONCURRENCY, VerifyFailure, WEBHOOK_REQUEST_TIMEOUT, content_free,
            text_response,
        },
    },
};

const MAX_QUERY_BYTES: usize = 2 * 1024;
const MAX_QUERY_VALUE_BYTES: usize = 512;
const MAX_MESSAGES_PER_DELIVERY: usize = 128;
const MAX_QUEUED_MESSAGES: usize = 512;
const WEBHOOK_QUEUE: usize = 64;
const RECENT_MESSAGES: usize = 1024;
const GRAPH_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const LIVENESS_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const TYPING_RENEW_INTERVAL: Duration = Duration::from_secs(20);
const MAX_GRAPH_RESPONSE_BYTES: usize = 16 * 1024;
const MAX_WHATSAPP_TEXT_CHARS: usize = 4096;
const REFUSAL_LOG_WINDOW: Duration = Duration::from_secs(60);

pub(crate) struct WhatsappTransport {
    name: String,
    bind: std::net::SocketAddr,
    callback_path: String,
    state: WebhookState,
    receiver: dekopon_concurrency::Receiver<QueuedDelivery>,
    pending: VecDeque<QueuedDelivery>,
    driver: Arc<WhatsappDriver>,
    server: tokio::task::JoinSet<()>,
}

#[derive(Clone)]
struct WebhookState {
    name: String,
    app_secret: Arc<Redacted<Vec<u8>>>,
    verify_token: Arc<Redacted<String>>,
    waba_id: String,
    phone_number_id: String,
    native: bool,
    sender: Sender<QueuedDelivery, Refuse>,
    seen: Arc<Mutex<SeenIds>>,
    refusals: Arc<Mutex<RefusalLog>>,
    queue_capacity: Arc<Semaphore<Refuse>>,
    concurrency: Arc<Semaphore<Refuse>>,
    intake: Intake,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Refusal {
    Unsigned,
    Signature,
    Oversize,
    Malformed,
    Saturated,
    Timeout,
    Verification,
}

impl Refusal {
    const COUNT: usize = 7;

    const fn index(self) -> usize {
        match self {
            Self::Unsigned => 0,
            Self::Signature => 1,
            Self::Oversize => 2,
            Self::Malformed => 3,
            Self::Saturated => 4,
            Self::Timeout => 5,
            Self::Verification => 6,
        }
    }

    const fn reason(self) -> &'static str {
        match self {
            Self::Unsigned => "unsigned",
            Self::Signature => "signature",
            Self::Oversize => "oversize",
            Self::Malformed => "malformed",
            Self::Saturated => "saturated",
            Self::Timeout => "timeout",
            Self::Verification => "verification",
        }
    }
}

struct RefusalLog {
    windows: [Option<Instant>; Refusal::COUNT],
    suppressed: [u64; Refusal::COUNT],
}

impl RefusalLog {
    const fn new() -> Self {
        Self {
            windows: [None; Refusal::COUNT],
            suppressed: [0; Refusal::COUNT],
        }
    }

    fn admit(&mut self, refusal: Refusal, now: Instant) -> Option<u64> {
        let index = refusal.index();
        let due =
            self.windows[index].is_none_or(|last| now.duration_since(last) >= REFUSAL_LOG_WINDOW);
        if !due {
            self.suppressed[index] = self.suppressed[index].saturating_add(1);
            return None;
        }
        self.windows[index] = Some(now);
        Some(std::mem::take(&mut self.suppressed[index]))
    }
}

fn refuse(state: &WebhookState, refusal: Refusal, status: StatusCode) -> Response {
    let admitted = state.refusals.lock().admit(refusal, Instant::now());
    if let Some(suppressed) = admitted {
        dekopon_core::warn_event!(
            event: "gateway_whatsapp_webhook_refused",
            class: refusal.reason(),
            transport = %state.name,
            status = status.as_u16(),
            suppressed
        );
    }
    content_free(status)
}

struct QueuedDelivery {
    messages: VecDeque<InboundMessage>,
    unacknowledged: VecDeque<oneshot::Sender<Kept>>,
    _capacity: Option<Permit>,
    _reading: Option<Reading>,
}

impl WhatsappTransport {
    #[expect(
        clippy::too_many_arguments,
        reason = "reshaped by the unit that next rewrites this"
    )]
    pub(crate) fn new(
        name: String,
        bind: std::net::SocketAddr,
        callback_path: String,
        waba_id: String,
        phone_number_id: String,
        graph_api_version: String,
        graph_endpoint: String,
        app_secret: String,
        verify_token: String,
        access_token: String,
        liveness: LivenessSettings,
    ) -> Result<Self, TransportError> {
        let (sender, receiver) =
            dekopon_concurrency::Queue::refusing("whatsapp.deliveries", WEBHOOK_QUEUE);
        let http = credential_client(GRAPH_REQUEST_TIMEOUT)
            .dns_resolver(Arc::new(media::WhatsappResolver))
            .build()
            .map_err(|source| TransportError::Request(Box::new(source.without_url())))?;
        let driver = Arc::new(WhatsappDriver {
            transport: name.clone(),
            endpoint: graph_endpoint,
            version: graph_api_version,
            phone_number_id: phone_number_id.clone(),
            access_token: Redacted::new(access_token),
            http,
        });
        Ok(Self {
            name: name.clone(),
            bind,
            callback_path,
            state: WebhookState {
                name,
                app_secret: Arc::new(Redacted::new(app_secret.into_bytes())),
                verify_token: Arc::new(Redacted::new(verify_token)),
                waba_id,
                phone_number_id,
                native: liveness.mode == LivenessMode::Native,
                sender,
                seen: Arc::new(Mutex::new("whatsapp.seen", SeenIds::new(RECENT_MESSAGES))),
                refusals: Arc::new(Mutex::new("whatsapp.refusals", RefusalLog::new())),
                queue_capacity: Arc::new(Semaphore::refusing(
                    "whatsapp.queued",
                    MAX_QUEUED_MESSAGES,
                )),
                concurrency: Arc::new(Semaphore::refusing(
                    "whatsapp.concurrency",
                    MAX_WEBHOOK_CONCURRENCY,
                )),
                intake: Intake::default(),
            },
            receiver,
            pending: VecDeque::new(),
            driver,
            server: tokio::task::JoinSet::new(),
        })
    }

    // The ids are seen before the listener opens, so a second delivery is never first.
    pub(super) fn read_saved(&mut self, resume: &mut Resume) {
        self.state.intake = resume.intake().clone();
        for saved in resume.saved(&self.name) {
            let (original, received) = saved.open(ChatTransportKind::Whatsapp);
            let read = original.parse::<Value>().and_then(|root| {
                parse_delivery(&self.state, &root, &received).map_err(|()| TransportError::Response)
            });
            let messages = match read {
                Ok(messages) => messages,
                Err(error) => {
                    unreadable(&self.name, &received, &error);
                    continue;
                }
            };
            let mut seen = self.state.seen.lock();
            self.pending.push_back(QueuedDelivery {
                messages: messages
                    .into_iter()
                    .filter(|message| seen.insert(message.message_id.to_string()))
                    .map(|mut message| {
                        message.originals = vec![original.clone()];
                        message
                    })
                    .collect(),
                unacknowledged: VecDeque::new(),
                _capacity: None,
                _reading: None,
            });
        }
    }

    pub(super) fn router(&self) -> Router {
        Router::new()
            .route(&self.callback_path, get(verify_subscription))
            .route(&self.callback_path, post(receive_webhook))
            .with_state(self.state.clone())
    }

    pub(super) fn shared_driver(&self) -> Arc<dyn ChatDriver> {
        Arc::clone(&self.driver) as Arc<dyn ChatDriver>
    }

    pub(super) fn shared_name(&self) -> &str {
        &self.name
    }

    pub(super) async fn shared_next(&mut self) -> Result<TransportEvent, TransportError> {
        next_delivery(&mut self.pending, &mut self.receiver).await
    }
}

async fn next_delivery(
    pending: &mut VecDeque<QueuedDelivery>,
    receiver: &mut dekopon_concurrency::Receiver<QueuedDelivery>,
) -> Result<TransportEvent, TransportError> {
    loop {
        if let Some(delivery) = pending.front_mut() {
            if let Some(message) = delivery.messages.pop_front() {
                let message = Box::new(message);
                return Ok(match delivery.unacknowledged.pop_front() {
                    Some(kept) => TransportEvent::Unacknowledged(
                        Box::new(TransportEvent::Message(message)),
                        kept,
                    ),
                    None => TransportEvent::Message(message),
                });
            }
            pending.pop_front();
            continue;
        }
        pending.push_back(receiver.recv().await.ok_or(TransportError::Closed)?);
    }
}

impl ChatTransport for WhatsappTransport {
    fn name(&self) -> &str {
        &self.name
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            let router = self
                .router()
                .fallback(|| async { content_free(StatusCode::NOT_FOUND) })
                .method_not_allowed_fallback(|| async {
                    content_free(StatusCode::METHOD_NOT_ALLOWED)
                });
            webhook::listen(
                self.bind,
                router,
                self.name.clone(),
                webhook::WEBHOOK_REQUEST_TIMEOUT,
                &mut self.server,
            )
            .await?;
            Ok(TransportIdentity::default())
        })
    }

    fn next(&mut self) -> BoxFuture<'_, Result<TransportEvent, TransportError>> {
        Box::pin(async move {
            if self.server.is_empty() {
                return Err(TransportError::Closed);
            }
            tokio::select! {
                result = next_delivery(&mut self.pending, &mut self.receiver) => result,
                _ = self.server.join_next() => {
                    self.server.shutdown().await;
                    Err(TransportError::Closed)
                }
            }
        })
    }

    fn resume(&mut self, resume: &mut Resume) -> OnStop {
        self.read_saved(resume);
        OnStop::KeepListening
    }

    fn asset_fetcher(&self) -> Option<Arc<dyn AssetFetcher>> {
        Some(Arc::clone(&self.driver) as Arc<dyn AssetFetcher>)
    }

    fn driver(&self) -> Arc<dyn ChatDriver> {
        Arc::clone(&self.driver) as Arc<dyn ChatDriver>
    }
}

async fn verify_subscription(
    State(state): State<WebhookState>,
    RawQuery(query): RawQuery,
) -> Response {
    let Some(query) = query.filter(|query| query.len() <= MAX_QUERY_BYTES) else {
        return refuse(&state, Refusal::Verification, StatusCode::FORBIDDEN);
    };
    let Ok(fields) = parse_query(&query) else {
        return refuse(&state, Refusal::Verification, StatusCode::FORBIDDEN);
    };
    let (Some(mode), Some(token), Some(challenge)) = (
        exactly_one(&fields, "hub.mode"),
        exactly_one(&fields, "hub.verify_token"),
        exactly_one(&fields, "hub.challenge"),
    ) else {
        return refuse(&state, Refusal::Verification, StatusCode::FORBIDDEN);
    };
    if mode != "subscribe"
        || !constant_time_eq(token.as_bytes(), state.verify_token.expose().as_bytes())
    {
        return refuse(&state, Refusal::Verification, StatusCode::FORBIDDEN);
    }
    text_response(StatusCode::OK, challenge.to_owned())
}

async fn receive_webhook(State(state): State<WebhookState>, request: Request) -> Response {
    let Ok(permit) = state.concurrency.try_acquire() else {
        return refuse(&state, Refusal::Saturated, StatusCode::SERVICE_UNAVAILABLE);
    };
    let received = receive_span(ChatTransportKind::Whatsapp);
    match tokio::time::timeout(
        WEBHOOK_REQUEST_TIMEOUT,
        process_webhook(&state, request, permit, &received).instrument(received.clone()),
    )
    .await
    {
        Ok(response) => response,
        Err(_) => refuse(&state, Refusal::Timeout, StatusCode::REQUEST_TIMEOUT),
    }
}

async fn process_webhook(
    state: &WebhookState,
    request: Request,
    _permit: Permit,
    received: &Span,
) -> Response {
    let body = match webhook::verified_body(request, state.app_secret.expose()).await {
        Ok(body) => body,
        Err(VerifyFailure::Headers) => {
            return refuse(state, Refusal::Oversize, StatusCode::BAD_REQUEST);
        }
        Err(VerifyFailure::Unsigned) => {
            return refuse(state, Refusal::Unsigned, StatusCode::UNAUTHORIZED);
        }
        Err(VerifyFailure::Oversize) => {
            return refuse(state, Refusal::Oversize, StatusCode::PAYLOAD_TOO_LARGE);
        }
        Err(VerifyFailure::Signature) => {
            return refuse(state, Refusal::Signature, StatusCode::UNAUTHORIZED);
        }
    };
    let value: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return refuse(state, Refusal::Malformed, StatusCode::BAD_REQUEST),
    };
    let reading = state.intake.begin();
    let mut messages = match parse_delivery(state, &value, received) {
        Ok(messages) => messages,
        Err(()) => return refuse(state, Refusal::Malformed, StatusCode::BAD_REQUEST),
    };
    let (ids, unsettled) = {
        let mut seen = state.seen.lock();
        let mut batch_ids = HashSet::new();
        messages.retain(|message| {
            let id = message.message_id.to_string();
            let fresh = !seen.contains(&id) && batch_ids.insert(id);
            if !fresh {
                message.receive_span.record("drop.reason", "duplicate");
            }
            fresh
        });
        if messages.is_empty() {
            return content_free(StatusCode::OK);
        }
        let permit_count = u32::try_from(messages.len()).expect("delivery bound fits u32");
        let Ok(capacity) = state.queue_capacity.try_acquire_many(permit_count) else {
            return refuse(state, Refusal::Saturated, StatusCode::SERVICE_UNAVAILABLE);
        };
        let Ok(sender_permit) = state.sender.try_reserve() else {
            return refuse(state, Refusal::Saturated, StatusCode::SERVICE_UNAVAILABLE);
        };
        let ids: Vec<_> = messages
            .iter()
            .map(|message| message.message_id.to_string())
            .collect();
        match reading.phase() {
            Phase::Serving => {
                for id in ids {
                    seen.insert(id);
                }
                sender_permit.send(QueuedDelivery {
                    messages: messages.into(),
                    unacknowledged: VecDeque::new(),
                    _capacity: Some(capacity),
                    _reading: Some(reading),
                });
                return content_free(StatusCode::OK);
            }
            Phase::Stopping => {
                let (unacknowledged, unsettled) =
                    messages.iter().map(|_| oneshot::channel()).unzip();
                sender_permit.send(QueuedDelivery {
                    messages: messages.into(),
                    unacknowledged,
                    _capacity: Some(capacity),
                    _reading: None,
                });
                (ids, unsettled)
            }
        }
    };
    match settled(unsettled).await {
        Kept::Done => {
            let mut seen = state.seen.lock();
            for id in ids {
                seen.insert(id);
            }
            content_free(StatusCode::OK)
        }
        Kept::NotSaved => refuse(state, Refusal::Saturated, StatusCode::SERVICE_UNAVAILABLE),
    }
}

const UNKNOWN: &str = "unknown";

enum ReceiveRefusal {
    Message(InputRefusal),
    UnsupportedMime,
    InvalidMediaId,
    InvalidCaption,
    InvalidLocation,
    InvalidContacts,
}

impl ReceiveRefusal {
    fn trace_reason(self) -> &'static str {
        match self {
            Self::Message(refusal) => match refusal.reason() {
                reason @ "unsupported-message" => reason,
                _ => UNKNOWN,
            },
            Self::UnsupportedMime => "unsupported-mime",
            Self::InvalidMediaId => "invalid-media-id",
            Self::InvalidCaption => "invalid-caption",
            Self::InvalidLocation => "invalid-location",
            Self::InvalidContacts => "invalid-contacts",
        }
    }
}

struct Admission<'a> {
    text: Cow<'a, str>,
    asset: Result<Option<PendingAsset>, ReceiveRefusal>,
}

impl Admission<'_> {
    fn described(text: Result<String, ReceiveRefusal>) -> Self {
        match text {
            Ok(text) => Self {
                text: Cow::Owned(text),
                asset: Ok(None),
            },
            Err(refusal) => Self::refused(refusal),
        }
    }

    fn refused(refusal: ReceiveRefusal) -> Self {
        Self {
            text: Cow::Borrowed(""),
            asset: Err(refusal),
        }
    }
}

fn filled<'a>(value: &'a Value, field: &str) -> Option<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
}

fn location_text(location: &Value) -> Result<String, ReceiveRefusal> {
    let coordinate = |field| {
        location
            .get(field)
            .and_then(Value::as_number)
            .ok_or(ReceiveRefusal::InvalidLocation)
    };
    let mut text = format!(
        "Shared location: latitude {}, longitude {}",
        coordinate("latitude")?,
        coordinate("longitude")?
    );
    for (label, field) in [("Name", "name"), ("Address", "address")] {
        if let Some(value) = filled(location, field) {
            text.push_str(&format!("\n{label}: {value}"));
        }
    }
    Ok(text)
}

fn contacts_text(contacts: &Value) -> Result<String, ReceiveRefusal> {
    let contacts = contacts
        .as_array()
        .filter(|contacts| !contacts.is_empty())
        .ok_or(ReceiveRefusal::InvalidContacts)?;
    let lines: Vec<String> = contacts
        .iter()
        .map(|contact| {
            let name = filled(&contact["name"], "formatted_name").unwrap_or("no name");
            let phones: Vec<&str> = contact["phones"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|phone| filled(phone, "phone"))
                .collect();
            if phones.is_empty() {
                format!("Shared contact: {name} (no phone number)")
            } else {
                format!("Shared contact: {name} (phone: {})", phones.join(", "))
            }
        })
        .collect();
    Ok(lines.join("\n"))
}

fn parse_message_content(message: &Value) -> Option<(&'static str, &'static str, Admission<'_>)> {
    let content = match message.get("type").and_then(Value::as_str)? {
        "text" => {
            let text = message.pointer("/text/body").and_then(Value::as_str)?;
            if text.trim().is_empty() {
                return None;
            }
            (
                "text",
                UNKNOWN,
                Admission {
                    text: Cow::Borrowed(text),
                    asset: Ok(None),
                },
            )
        }
        "image" => {
            let image = &message["image"];
            (
                "image",
                media::declared_mime(image),
                media::inbound_image(image),
            )
        }
        "document" => {
            let document = &message["document"];
            (
                "document",
                media::declared_mime(document),
                media::inbound_document(document),
            )
        }
        "audio" => {
            let audio = &message["audio"];
            (
                "audio",
                media::declared_mime(audio),
                media::inbound_audio(audio),
            )
        }
        "video" => {
            let video = &message["video"];
            (
                "video",
                media::declared_mime(video),
                media::inbound_video(video),
            )
        }
        "sticker" => {
            let sticker = &message["sticker"];
            (
                "sticker",
                media::declared_mime(sticker),
                media::inbound_sticker(sticker),
            )
        }
        "location" => (
            "location",
            UNKNOWN,
            Admission::described(location_text(&message["location"])),
        ),
        "contacts" => (
            "contacts",
            UNKNOWN,
            Admission::described(contacts_text(&message["contacts"])),
        ),
        "reaction" | "system" => return None,
        _ => (
            UNKNOWN,
            UNKNOWN,
            Admission::refused(ReceiveRefusal::Message(InputRefusal::Unsupported)),
        ),
    };
    Some(content)
}

fn parse_delivery(
    state: &WebhookState,
    root: &Value,
    received: &Span,
) -> Result<Vec<InboundMessage>, ()> {
    let object = root.as_object().ok_or(())?;
    if object.get("object").and_then(Value::as_str) != Some("whatsapp_business_account") {
        return Ok(Vec::new());
    }
    let Some(entries) = object.get("entry").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    let mut accepted = Vec::new();
    for entry in entries {
        if entry.get("id").and_then(Value::as_str) != Some(state.waba_id.as_str()) {
            continue;
        }
        let Some(changes) = entry.get("changes").and_then(Value::as_array) else {
            continue;
        };
        for change in changes {
            if change.get("field").and_then(Value::as_str) != Some("messages") {
                continue;
            }
            let value = &change["value"];
            if value.get("messaging_product").and_then(Value::as_str) != Some("whatsapp")
                || value
                    .pointer("/metadata/phone_number_id")
                    .and_then(Value::as_str)
                    != Some(state.phone_number_id.as_str())
            {
                continue;
            }
            let own_number = value
                .pointer("/metadata/display_phone_number")
                .and_then(Value::as_str)
                .map(digits_only);
            let Some(messages) = value.get("messages").and_then(Value::as_array) else {
                continue;
            };
            let contacts = value.get("contacts").and_then(Value::as_array);
            for (index, message) in messages.iter().enumerate() {
                let (Some(id), Some(sender)) = (
                    message.get("id").and_then(Value::as_str),
                    message.get("from").and_then(Value::as_str),
                ) else {
                    continue;
                };
                let Some((message_type, declared_mime, admission)) = parse_message_content(message)
                else {
                    continue;
                };
                let individual = contacts.is_some_and(|contacts| {
                    contacts
                        .iter()
                        .any(|contact| contact.get("wa_id").and_then(Value::as_str) == Some(sender))
                });
                if !individual
                    || message.get("group_id").is_some()
                    || message.get("participant").is_some()
                {
                    tracing::debug!(
                        event = "gateway_message_ignored",
                        transport = %state.name,
                        reason = "group-unsupported",
                        message.index = index,
                        "gateway.message.ignored"
                    );
                    continue;
                }
                if !canonical_whatsapp_message_id(id)
                    || sender.is_empty()
                    || sender.len() > 64
                    || sender.starts_with('0')
                    || !sender.bytes().all(|byte| byte.is_ascii_digit())
                    || own_number.as_deref() == Some(sender)
                {
                    continue;
                }
                let Ok(subject) = Subject::whatsapp_number(sender).and_then(AttestedSubject::one)
                else {
                    continue;
                };
                if accepted.len() == MAX_MESSAGES_PER_DELIVERY {
                    return Err(());
                }
                let conversation = Conversation {
                    kind: ConversationKind::DirectMessage,
                    container: Some(format!("{}:{}", state.waba_id, state.phone_number_id)),
                    id: sender.to_owned(),
                    thread: None,
                };
                let receipt = received.in_scope(|| receive_span(ChatTransportKind::Whatsapp));
                receipt.record("message.id", id);
                record_conversation(&receipt, &conversation);
                let (assets, refusal, reason) = match admission.asset {
                    Ok(asset) => (asset.into_iter().collect(), None, "admitted"),
                    Err(reason) => (
                        Vec::new(),
                        Some(InputRefusal::Unsupported),
                        reason.trace_reason(),
                    ),
                };
                let original = Original::of(&delivery_of(state, value, sender, message), &receipt);
                receipt.record("whatsapp.message.type", message_type);
                receipt.record("whatsapp.message.declared_mime", declared_mime);
                receipt.record("whatsapp.message.disposition_reason", reason);
                accepted.push(InboundMessage {
                    control_text: None,
                    slack_private_follow: false,
                    slack_room_text: None,
                    trigger_instructions: None,
                    transport: state.name.clone(),
                    transport_kind: ChatTransportKind::Whatsapp,
                    subject,
                    conversation,
                    message_id: MessageId::Native(id.to_owned()),
                    text: bound_inbound(&admission.text),
                    assets,
                    addressed: None,
                    thread_continuation: None,
                    reply: ReplyTarget::WhatsApp {
                        recipient: sender.to_owned(),
                    },
                    liveness: state.native.then(|| LivenessTarget::WhatsApp {
                        recipient: sender.to_owned(),
                        inbound_message_id: id.to_owned(),
                    }),
                    receive_span: receipt,
                    received_at: tokio::time::Instant::now(),
                    arrival: None,
                    earlier: Vec::new(),
                    waiting: None,
                    originals: Vec::from_iter(original),
                    tracking: Default::default(),
                    asset_overflow: false,
                    input_refusal: refusal,
                });
            }
        }
    }
    Ok(accepted)
}

fn delivery_of(state: &WebhookState, value: &Value, sender: &str, message: &Value) -> Value {
    json!({
        "object": "whatsapp_business_account",
        "entry": [{ "id": state.waba_id, "changes": [{
            "field": "messages",
            "value": {
                "messaging_product": "whatsapp",
                "metadata": value["metadata"],
                "contacts": [{ "wa_id": sender }],
                "messages": [message],
            },
        }] }],
    })
}

fn digits_only(value: &str) -> String {
    value
        .bytes()
        .filter(u8::is_ascii_digit)
        .map(char::from)
        .collect()
}

fn canonical_whatsapp_message_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && value.bytes().all(|byte| byte.is_ascii_graphic())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    let maximum = left.len().max(right.len());
    for index in 0..maximum {
        difference |= usize::from(
            left.get(index).copied().unwrap_or_default()
                ^ right.get(index).copied().unwrap_or_default(),
        );
    }
    difference == 0
}

fn parse_query(query: &str) -> Result<Vec<(String, String)>, ()> {
    let mut fields = Vec::new();
    for (name, value) in form_urlencoded::parse(query.as_bytes()) {
        if name.len() > MAX_QUERY_VALUE_BYTES || value.len() > MAX_QUERY_VALUE_BYTES {
            return Err(());
        }
        fields.push((name.into_owned(), value.into_owned()));
    }
    Ok(fields)
}

fn exactly_one<'a>(fields: &'a [(String, String)], name: &str) -> Option<&'a str> {
    let mut matches = fields.iter().filter(|(field, _)| field == name);
    let value = matches.next()?.1.as_str();
    matches.next().is_none().then_some(value)
}

struct WhatsappDriver {
    transport: String,
    endpoint: String,
    version: String,
    phone_number_id: String,
    access_token: Redacted<String>,
    http: reqwest::Client,
}

impl WhatsappDriver {
    fn messages_url(&self) -> String {
        format!(
            "{}/{}/{}/messages",
            self.endpoint, self.version, self.phone_number_id
        )
    }

    async fn send_text(&self, recipient: &str, body: &str) -> Result<(), TransportError> {
        self.send_message(
            &json!({
                "messaging_product": "whatsapp",
                "recipient_type": "individual",
                "to": recipient,
                "type": "text",
                "text": { "preview_url": false, "body": body }
            }),
            RateLimitRetry::Once,
        )
        .await
    }

    async fn send_message(
        &self,
        body: &Value,
        retry: RateLimitRetry,
    ) -> Result<(), TransportError> {
        let payload = axum::body::Bytes::from(body.to_string());
        let value = self
            .post(retry, || {
                Ok(self
                    .http
                    .post(self.messages_url())
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(payload.clone()))
            })
            .await?;
        if value["messaging_product"] != "whatsapp"
            || !value
                .pointer("/messages/0/id")
                .and_then(Value::as_str)
                .is_some_and(canonical_whatsapp_message_id)
        {
            return Err(media::failure("message-acceptance"));
        }
        Ok(())
    }

    async fn post(
        &self,
        mut retry: RateLimitRetry,
        request: impl Fn() -> Result<reqwest::RequestBuilder, reqwest::Error>,
    ) -> Result<Value, TransportError> {
        loop {
            let response = request()
                .map_err(media::request_failed)?
                .bearer_auth(self.access_token.expose())
                .send()
                .await
                .map_err(media::request_failed)?;
            let status = response.status();
            let header = super::retry_after_header(&response);
            let body = if status.is_success() {
                media::json_response(response).await?
            } else {
                super::reply_body(status, &bounded_response(response).await?)?
            };
            let error = &body["error"];
            if status.is_success() && error.is_null() {
                return Ok(body);
            }
            let code = error["code"].as_i64();
            let throttled = status == StatusCode::TOO_MANY_REQUESTS
                || matches!(code, Some(4 | 80007 | 130429 | 131056));
            let delay =
                super::retry_after_from_body(error, RateLimitRetry::LIMIT).map(|retry| retry.wait);
            if throttled && retry.wait(delay.or(header)).await {
                continue;
            }
            return Err(super::reply_refused(status, code));
        }
    }
}

#[async_trait]
impl TypingLease for WhatsappDriver {
    fn renew_every(&self) -> Duration {
        TYPING_RENEW_INTERVAL
    }

    async fn renew(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        let LivenessTarget::WhatsApp {
            inbound_message_id, ..
        } = target
        else {
            return Err(TransportError::Response);
        };
        #[allow(
            clippy::map_err_ignore,
            reason = "serializing a serde_json::Value cannot fail: it holds no non-string map keys \
                      and serde_json::Number rejects non-finite floats"
        )]
        let payload = serde_json::to_vec(&json!({
            "messaging_product": "whatsapp",
            "status": "read",
            "message_id": inbound_message_id,
            "typing_indicator": { "type": "text" }
        }))
        .map_err(|_| TransportError::Response)?;
        let response = self
            .http
            .post(self.messages_url())
            .bearer_auth(self.access_token.expose())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(payload)
            .timeout(LIVENESS_REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(|source| TransportError::Request(Box::new(source.without_url())))?;
        let status = response.status();
        let bytes = bounded_response(response).await?;
        if !status.is_success() {
            return Err(TransportError::Service {
                code: dekopon_core::RemoteText::numbered("http-", i64::from(status.as_u16())),
            });
        }
        let value: Value =
            serde_json::from_slice(&bytes).map_err(TransportError::MalformedResponse)?;
        if value.get("success").and_then(Value::as_bool) != Some(true) {
            return Err(TransportError::Response);
        }
        Ok(())
    }
}

impl WhatsappDriver {
    async fn send_reaction(
        &self,
        target: &LivenessTarget,
        emoji: &str,
    ) -> Result<(), TransportError> {
        let LivenessTarget::WhatsApp {
            recipient,
            inbound_message_id,
        } = target
        else {
            return Err(TransportError::Response);
        };
        self.send_message(
            &json!({
                "messaging_product": "whatsapp",
                "recipient_type": "individual",
                "to": recipient,
                "type": "reaction",
                "reaction": { "message_id": inbound_message_id, "emoji": emoji }
            }),
            RateLimitRetry::Never,
        )
        .await
    }
}

#[async_trait]
impl InboundReaction for WhatsappDriver {
    async fn set(&self, target: &LivenessTarget, present: bool) -> Result<(), TransportError> {
        self.send_reaction(target, if present { "🍊" } else { "" })
            .await
    }
}

#[async_trait]
impl SteerAck for WhatsappDriver {
    async fn seen(&self, target: &LivenessTarget) -> Result<(), TransportError> {
        self.send_reaction(target, "👀").await
    }
}

#[async_trait]
impl ChatDriver for WhatsappDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        // Each attachment is its own message, so the count bounds how many messages one reply posts.
        dekopon_agent::attachment::AttachmentLimit::new(
            4,
            dekopon_agent::attachment::Holding::OneAtATime,
        )
    }

    fn attachment_preflight(&self) -> Option<dekopon_agent::attachment::AttachmentPreflight> {
        Some(media::Upload::preflight)
    }

    async fn reply(
        &self,
        target: &ReplyTarget,
        reply: OutboundReply,
    ) -> Result<(), TransportError> {
        let OutboundReply {
            text,
            images,
            footer,
            ..
        } = reply;
        let suffix = footer.as_ref().map(|footer| format!("_{}_", footer.line()));
        let media = super::hydration::classify_media(&images, media::Upload::classify)?;
        let mut images = super::hydration::ImageQueue::new(images);
        let ReplyTarget::WhatsApp { recipient } = target else {
            return Err(TransportError::Response);
        };
        for (upload, length) in media.iter().zip(images.decoded_lengths().await?) {
            upload.check_size(length)?;
        }
        let caption_fits = media.first().is_some_and(media::Upload::accepts_caption)
            && text.chars().count() <= media::MAX_CAPTION_CHARS;
        let caption = suffix.as_deref().and_then(|suffix| {
            crate::progress::Footer::caption(
                &text,
                suffix,
                media::MAX_CAPTION_CHARS,
                TextUnit::Scalar,
            )
        });
        let caption_text = caption.as_deref().unwrap_or(&text);
        let total = images.len();
        let mut accepted = 0_usize;
        for upload in media {
            let read = images.next().await.ok_or(TransportError::Response)?;
            let (index, image) = match read {
                Ok(read) => read,
                Err(error) => return Err(self.reply_failure(error, accepted, accepted..total)),
            };
            let caption =
                (caption_fits && index == 0 && !caption_text.is_empty()).then_some(caption_text);
            if let Err(error) = self.send_media(recipient, caption, image, upload).await {
                return Err(self.reply_failure(error, accepted, accepted..total));
            }
            accepted += 1;
        }
        if caption_fits && (footer.is_none() || caption.is_some()) {
            return Ok(());
        }
        for chunk in crate::progress::Footer::chunks(
            if caption_fits { "" } else { &text },
            suffix.as_deref(),
            MAX_WHATSAPP_TEXT_CHARS,
            TextUnit::Scalar,
        ) {
            match self.send_text(recipient, &chunk).await {
                Ok(()) => accepted += 1,
                Err(error) => return Err(self.reply_failure(error, accepted, total..total)),
            }
        }
        (accepted > 0).then_some(()).ok_or(TransportError::Response)
    }

    fn typing(&self) -> Option<&dyn TypingLease> {
        Some(self)
    }

    fn reaction(&self) -> Option<&dyn InboundReaction> {
        Some(self)
    }

    fn steer_ack(&self) -> Option<&dyn SteerAck> {
        Some(self)
    }
}

async fn bounded_response(response: reqwest::Response) -> Result<Vec<u8>, TransportError> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_GRAPH_RESPONSE_BYTES as u64)
    {
        return Err(TransportError::Response);
    }
    let mut bytes = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|source| TransportError::Request(Box::new(source.without_url())))?;
        if bytes.len().saturating_add(chunk.len()) > MAX_GRAPH_RESPONSE_BYTES {
            return Err(TransportError::Response);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use crate::transport::webhook::hmac_sha256;
    use axum::body::Body;

    use super::*;

    fn state() -> WebhookState {
        state_and_receiver().0
    }

    pub(super) fn state_and_receiver()
    -> (WebhookState, dekopon_concurrency::Receiver<QueuedDelivery>) {
        let (sender, receiver) = dekopon_concurrency::Queue::refusing("whatsapp.deliveries", 4);
        (
            WebhookState {
                name: "wa".to_owned(),
                app_secret: Arc::new(Redacted::new(b"secret".to_vec())),
                verify_token: Arc::new(Redacted::new("verify".to_owned())),
                waba_id: "123".to_owned(),
                phone_number_id: "456".to_owned(),
                native: true,
                sender,
                seen: Arc::new(dekopon_concurrency::Mutex::new(
                    "whatsapp.seen",
                    SeenIds::new(RECENT_MESSAGES),
                )),
                refusals: Arc::new(dekopon_concurrency::Mutex::new(
                    "whatsapp.refusals",
                    RefusalLog::new(),
                )),
                queue_capacity: Arc::new(Semaphore::refusing(
                    "whatsapp.queued",
                    MAX_QUEUED_MESSAGES,
                )),
                concurrency: Arc::new(Semaphore::refusing("whatsapp.concurrency", 1)),
                intake: Intake::default(),
            },
            receiver,
        )
    }

    fn received() -> Span {
        receive_span(ChatTransportKind::Whatsapp)
    }

    fn signature(secret: &[u8], body: &[u8]) -> String {
        let digest = hmac_sha256(secret, body);
        let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
        format!("sha256={hex}")
    }

    pub(super) fn signed_request(body: &[u8]) -> Request {
        Request::builder()
            .method("POST")
            .header("x-hub-signature-256", signature(b"secret", body))
            .body(Body::from(body.to_vec()))
            .expect("request")
    }

    #[tokio::test]
    async fn subscription_verification_returns_the_exact_challenge() {
        let response = verify_subscription(
            State(state()),
            RawQuery(Some(
                "hub.mode=subscribe&hub.verify_token=verify&hub.challenge=%E2%9C%93".to_owned(),
            )),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let body = to_bytes(response.into_body(), 16).await.expect("body");
        assert_eq!(&body[..], "✓".as_bytes());

        for query in [
            "hub.mode=other&hub.verify_token=verify&hub.challenge=x",
            "hub.mode=subscribe&hub.challenge=x",
            "hub.mode=subscribe&hub.verify_token=wrong&hub.challenge=x",
            "hub.mode=subscribe&hub.mode=subscribe&hub.verify_token=verify&hub.challenge=x",
            "hub.mode=%zz&hub.verify_token=verify&hub.challenge=x",
        ] {
            let response =
                verify_subscription(State(state()), RawQuery(Some(query.to_owned()))).await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
    }

    #[tokio::test]
    async fn post_verifies_exact_bytes_before_parsing() {
        let body = serde_json::to_vec(&json!({
            "object":"whatsapp_business_account",
            "entry":[{"id":"123","changes":[{"field":"messages","value":{
                "messaging_product":"whatsapp","metadata":{"phone_number_id":"456"},
                "contacts":[{"wa_id":"1603"}],
                "messages":[{"id":"same","from":"1603","type":"text","text":{"body":"hello ✓"}}]
            }}]}]
        }))
        .expect("json");
        let (state, mut receiver) = state_and_receiver();
        let first = process_webhook(
            &state,
            signed_request(&body),
            state.concurrency.try_acquire().expect("permit"),
            &received(),
        )
        .await;
        assert_eq!(first.status(), StatusCode::OK);
        assert_eq!(receiver.recv().await.expect("batch").messages.len(), 1);

        let mut changed = body.clone();
        changed.push(b' ');
        let wrong_raw_bytes = process_webhook(
            &state,
            Request::builder()
                .method("POST")
                .header("x-hub-signature-256", signature(b"secret", &body))
                .body(Body::from(changed))
                .expect("request"),
            state.concurrency.try_acquire().expect("permit"),
            &received(),
        )
        .await;
        assert_eq!(wrong_raw_bytes.status(), StatusCode::UNAUTHORIZED);

        let duplicate_signature = process_webhook(
            &state,
            Request::builder()
                .method("POST")
                .header("x-hub-signature-256", signature(b"secret", &body))
                .header("x-hub-signature-256", signature(b"secret", &body))
                .body(Body::from(body.clone()))
                .expect("request"),
            state.concurrency.try_acquire().expect("permit"),
            &received(),
        )
        .await;
        assert_eq!(duplicate_signature.status(), StatusCode::UNAUTHORIZED);

        for signature_value in [
            None,
            Some("sha1=00"),
            Some("sha256=gg"),
            Some("sha256=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
        ] {
            let mut builder = Request::builder().method("POST");
            if let Some(value) = signature_value {
                builder = builder.header("x-hub-signature-256", value);
            }
            let response = process_webhook(
                &state,
                builder.body(Body::from(body.clone())).expect("request"),
                state.concurrency.try_acquire().expect("permit"),
                &received(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn saturated_message_capacity_returns_retryable_and_a_retry_succeeds() {
        let body = serde_json::to_vec(&json!({
            "object":"whatsapp_business_account",
            "entry":[{"id":"123","changes":[{"field":"messages","value":{
                "messaging_product":"whatsapp","metadata":{"phone_number_id":"456"},
                "contacts":[{"wa_id":"1603"}],
                "messages":[{"id":"retry-me","from":"1603","type":"text","text":{"body":"hello"}}]
            }}]}]
        }))
        .expect("json");
        let (mut state, mut receiver) = state_and_receiver();
        state.queue_capacity = Arc::new(Semaphore::refusing("whatsapp.queued", 0));
        let saturated = process_webhook(
            &state,
            signed_request(&body),
            state.concurrency.try_acquire().expect("permit"),
            &received(),
        )
        .await;
        assert_eq!(saturated.status(), StatusCode::SERVICE_UNAVAILABLE);

        state.queue_capacity.resize(1);
        let retried = process_webhook(
            &state,
            signed_request(&body),
            state.concurrency.try_acquire().expect("permit"),
            &received(),
        )
        .await;
        assert_eq!(retried.status(), StatusCode::OK);
        assert_eq!(
            receiver.recv().await.expect("retried batch").messages.len(),
            1
        );
    }

    #[tokio::test]
    async fn duplicate_message_ids_in_one_delivery_are_queued_once() {
        let body = serde_json::to_vec(&json!({
            "object":"whatsapp_business_account",
            "entry":[{"id":"123","changes":[{"field":"messages","value":{
                "messaging_product":"whatsapp","metadata":{"phone_number_id":"456"},
                "contacts":[{"wa_id":"1603"}],
                "messages":[
                    {"id":"same","from":"1603","type":"text","text":{"body":"first"}},
                    {"id":"same","from":"1603","type":"text","text":{"body":"duplicate"}},
                    {"id":"other","from":"1603","type":"text","text":{"body":"second"}}
                ]
            }}]}]
        }))
        .expect("json");
        let (state, mut receiver) = state_and_receiver();
        let response = process_webhook(
            &state,
            signed_request(&body),
            state.concurrency.try_acquire().expect("permit"),
            &received(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let delivery = receiver.recv().await.expect("batch");
        let ids: Vec<_> = delivery
            .messages
            .iter()
            .map(|message| message.message_id.to_string())
            .collect();
        assert_eq!(ids, ["same", "other"]);
    }

    #[test]
    fn query_requires_exactly_one_of_each_field() {
        let fields = parse_query("hub.mode=subscribe&hub.verify_token=a&hub.challenge=%E2%9C%93")
            .expect("query");
        assert_eq!(exactly_one(&fields, "hub.challenge"), Some("✓"));
        let repeated = parse_query("hub.mode=subscribe&hub.mode=subscribe").expect("query");
        assert_eq!(exactly_one(&repeated, "hub.mode"), None);
        let oversized = format!("hub.challenge={}", "x".repeat(MAX_QUERY_VALUE_BYTES + 1));
        assert!(parse_query(&oversized).is_err());
    }

    #[test]
    fn signed_payload_scope_batches_and_unsupported_messages_are_filtered() {
        let payload = json!({
            "object": "whatsapp_business_account",
            "entry": [
                {"id":"wrong","changes":[{"field":"messages","value":{
                    "messaging_product":"whatsapp","metadata":{"phone_number_id":"456"},
                    "messages":[{"id":"bad","from":"100","type":"text","text":{"body":"no"}}]
                }}]},
                {"id":"123","changes":[
                    {"field":"messages","value":{"messaging_product":"whatsapp",
                      "metadata":{"phone_number_id":"456","display_phone_number":"+1 999"},
                      "statuses":[{"id":"status"}] }},
                    {"field":"messages","value":{"messaging_product":"whatsapp",
                      "metadata":{"phone_number_id":"456","display_phone_number":"+1 999"},
                      "contacts":[{"wa_id":"1603"},{"wa_id":"01603"},{"wa_id":"1999"}],
                      "messages":[
                        {"id":"one","from":"1603","type":"image"},
                        {"id":"bad-sender","from":"01603","type":"text","text":{"body":"ignore"}},
                        {"id":"bad id","from":"1603","type":"text","text":{"body":"ignore"}},
                        {"id":"two","from":"1603","type":"text","text":{"body":"hello"}},
                        {"id":"self","from":"1999","type":"text","text":{"body":"echo"}}
                      ]}}
                ]}
            ]
        });
        let delivered = parse_delivery(&state(), &payload, &received()).expect("delivery");
        assert_eq!(delivered.len(), 2);
        assert_eq!(delivered[0].message_id.to_string(), "one");
        assert_eq!(delivered[0].input_refusal, Some(InputRefusal::Unsupported));
        let messages = &delivered[1..];
        assert_eq!(messages[0].message_id.to_string(), "two");
        assert_eq!(messages[0].input_refusal, None);
        assert_eq!(
            messages[0].subject.name().canonical(),
            "drn:whatsapp:number::1603"
        );
        assert_eq!(
            messages[0].conversation.container.as_deref(),
            Some("123:456")
        );
        assert_eq!(messages[0].conversation.id, "1603");
        assert_eq!(messages[0].conversation.key(), "1603");
        assert_eq!(
            messages[0].liveness,
            Some(LivenessTarget::WhatsApp {
                recipient: "1603".to_owned(),
                inbound_message_id: "two".to_owned(),
            }),
            "the typing indicator is addressed to the message it answers"
        );
    }

    #[test]
    fn a_message_whose_sender_is_not_a_contact_of_the_delivery_is_dropped() {
        let group = json!({
            "object": "whatsapp_business_account",
            "entry": [{"id":"123","changes":[{"field":"messages","value":{
                "messaging_product":"whatsapp","metadata":{"phone_number_id":"456"},
                "contacts":[{"wa_id":"1603"}],
                "messages":[{
                    "id":"group-one","from":"120363000000000000","group_id":"120363000000000000",
                    "participant":"1603","type":"text","text":{"body":"hello everyone"}
                }]
            }}]}]
        });
        let uncontacted = json!({
            "object": "whatsapp_business_account",
            "entry": [{"id":"123","changes":[{"field":"messages","value":{
                "messaging_product":"whatsapp","metadata":{"phone_number_id":"456"},
                "contacts":[{"wa_id":"1603"}],
                "messages":[{
                    "id":"elsewhere","from":"1700","type":"text","text":{"body":"hello"}
                }]
            }}]}]
        });

        assert!(
            parse_delivery(&state(), &group, &received())
                .expect("delivery")
                .is_empty(),
            "the Cloud API's individual-message path cannot answer a group"
        );
        assert!(
            parse_delivery(&state(), &uncontacted, &received())
                .expect("delivery")
                .is_empty(),
            "a reply has nowhere to go when no contact in the delivery is the sender"
        );
    }

    #[test]
    fn liveness_off_withholds_the_target_rather_than_the_capability() {
        let mut state = state();
        state.native = false;
        let payload = json!({
            "object": "whatsapp_business_account",
            "entry": [{"id":"123","changes":[{"field":"messages","value":{
                "messaging_product":"whatsapp","metadata":{"phone_number_id":"456"},
                "contacts":[{"wa_id":"1603"}],
                "messages":[{"id":"one","from":"1603","type":"text","text":{"body":"hello"}}]
            }}]}]
        });
        let messages = parse_delivery(&state, &payload, &received()).expect("delivery");
        assert_eq!(messages.len(), 1);
        assert!(messages[0].liveness.is_none());
    }

    #[tokio::test]
    async fn loopback_listener_verifies_and_enqueues_before_acknowledging() {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("probe bind");
        let address = probe.local_addr().expect("address");
        drop(probe);
        let mut transport = WhatsappTransport::new(
            "wa".to_owned(),
            address,
            "/wa".to_owned(),
            "123".to_owned(),
            "456".to_owned(),
            "v23.0".to_owned(),
            "http://127.0.0.1:9".to_owned(),
            "secret".to_owned(),
            "verify".to_owned(),
            "access".to_owned(),
            LivenessSettings {
                mode: LivenessMode::Native,
                ..LivenessSettings::default()
            },
        )
        .expect("transport");
        transport.connect().await.expect("connect");
        let client = reqwest::Client::new();
        let challenge = client
            .get(format!(
                "http://{address}/wa?hub.mode=subscribe&hub.verify_token=verify&hub.challenge=exact"
            ))
            .send()
            .await
            .expect("GET");
        assert_eq!(challenge.status(), StatusCode::OK);
        assert_eq!(challenge.text().await.expect("challenge"), "exact");

        let body = serde_json::to_vec(&json!({
            "object":"whatsapp_business_account",
            "entry":[{"id":"123","changes":[{"field":"messages","value":{
                "messaging_product":"whatsapp","metadata":{"phone_number_id":"456"},
                "contacts":[{"wa_id":"1603"}],
                "messages":[{"id":"wamid.loopback","from":"1603","type":"text","text":{"body":"hello"}}]
            }}]}]
        })).expect("body");
        let response = client
            .post(format!("http://{address}/wa"))
            .header("x-hub-signature-256", signature(b"secret", &body))
            .body(body)
            .send()
            .await
            .expect("POST");
        assert_eq!(response.status(), StatusCode::OK);
        let event = tokio::time::timeout(Duration::from_secs(1), transport.next())
            .await
            .expect("queued promptly")
            .expect("event");
        let TransportEvent::Message(message) = event else {
            panic!("message event")
        };
        assert_eq!(message.message_id.to_string(), "wamid.loopback");
    }

    #[tokio::test]
    async fn listener_failures_surface_and_reconnect_reuses_the_port() {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("probe bind");
        let address = probe.local_addr().expect("address");
        let mut blocked = WhatsappTransport::new(
            "wa".to_owned(),
            address,
            "/wa".to_owned(),
            "123".to_owned(),
            "456".to_owned(),
            "v23.0".to_owned(),
            "http://127.0.0.1:9".to_owned(),
            "secret".to_owned(),
            "verify".to_owned(),
            "access".to_owned(),
            LivenessSettings {
                mode: LivenessMode::Native,
                ..LivenessSettings::default()
            },
        )
        .expect("transport");
        assert!(blocked.connect().await.is_err());
        drop(probe);

        let mut running = WhatsappTransport::new(
            "wa".to_owned(),
            address,
            "/wa".to_owned(),
            "123".to_owned(),
            "456".to_owned(),
            "v23.0".to_owned(),
            "http://127.0.0.1:9".to_owned(),
            "secret".to_owned(),
            "verify".to_owned(),
            "access".to_owned(),
            LivenessSettings {
                mode: LivenessMode::Native,
                ..LivenessSettings::default()
            },
        )
        .expect("transport");
        running.connect().await.expect("listener starts");
        assert!(
            running.connect().await.is_err(),
            "a second accept loop is refused"
        );
        running.server.abort_all();
        let stopped = tokio::time::timeout(Duration::from_secs(1), running.next())
            .await
            .expect("listener completion is observed");
        assert!(matches!(stopped, Err(TransportError::Closed)));
        running.connect().await.expect("listener reconnects");

        drop(running);
        tokio::task::yield_now().await;
        std::net::TcpListener::bind(address).expect("drop aborts listener and releases port");
    }

    #[tokio::test]
    async fn graph_reply_is_one_exact_bounded_post() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let address = listener.local_addr().expect("address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut request = Vec::new();
            let mut buffer = [0_u8; 4096];
            loop {
                let read = stream.read(&mut buffer).await.expect("read");
                assert!(read > 0, "complete request");
                request.extend_from_slice(&buffer[..read]);
                if let Some(split) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                    let header_end = split + 4;
                    let headers = String::from_utf8_lossy(&request[..header_end]);
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length: ")
                                .and_then(|value| value.parse::<usize>().ok())
                        })
                        .expect("content length");
                    if request.len() >= header_end + length {
                        break;
                    }
                }
            }
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 66\r\nConnection: close\r\n\r\n{\"messaging_product\":\"whatsapp\",\"messages\":[{\"id\":\"wamid.reply\"}]}").await.expect("write");
            request
        });
        let driver = WhatsappDriver {
            transport: "wa".to_owned(),
            endpoint: format!("http://{address}"),
            version: "v23.0".to_owned(),
            phone_number_id: "456".to_owned(),
            access_token: Redacted::new("access-secret".to_owned()),
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(2))
                .build()
                .expect("client"),
        };
        driver
            .reply(
                &ReplyTarget::WhatsApp {
                    recipient: "1603".to_owned(),
                },
                OutboundReply::text("hello"),
            )
            .await
            .expect("reply");
        let request = server.await.expect("server");
        let request = String::from_utf8(request).expect("utf8 request");
        assert!(request.starts_with("POST /v23.0/456/messages HTTP/1.1\r\n"));
        assert!(
            request
                .to_ascii_lowercase()
                .contains("authorization: bearer access-secret\r\n")
        );
        assert!(
            request
                .to_ascii_lowercase()
                .contains("content-type: application/json\r\n")
        );
        let body = request.split("\r\n\r\n").nth(1).expect("body");
        let body: Value = serde_json::from_str(body).expect("json body");
        assert_eq!(body["to"], "1603");
        assert_eq!(body["text"]["body"], "hello");
        assert_eq!(body["text"]["preview_url"], false);
    }

    #[tokio::test]
    async fn a_graph_response_that_is_not_json_keeps_the_parse_error() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let address = listener.local_addr().expect("address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buffer = [0_u8; 4096];
            let read = stream.read(&mut buffer).await.expect("read");
            assert!(read > 0, "the request arrives");
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: 32\r\nConnection: close\r\n\r\n<html><body>Forbidden</body></ht",
                )
                .await
                .expect("write");
        });
        let driver = WhatsappDriver {
            transport: "wa".to_owned(),
            endpoint: format!("http://{address}"),
            version: "v23.0".to_owned(),
            phone_number_id: "456".to_owned(),
            access_token: Redacted::new("access-secret".to_owned()),
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(2))
                .build()
                .expect("client"),
        };
        let error = driver
            .send_text("1603", "hello")
            .await
            .expect_err("HTML is not a Graph response");
        assert_eq!(error.category(), "malformed-response");
        let source = std::error::Error::source(&error).expect("the parse error is kept");
        let detail = source.to_string();
        assert!(detail.contains("line 1 column 1"), "{detail}");
        server.await.expect("server");
    }

    #[tokio::test]
    async fn outcome_unknown_timeout_is_not_retried() {
        use tokio::io::AsyncReadExt as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let address = listener.local_addr().expect("address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("one accept");
            let mut bytes = [0_u8; 1024];
            #[allow(
                clippy::let_underscore_must_use,
                reason = "this mock only has to hold the connection past the client's deadline; \
                          whether the request bytes arrived changes nothing about the timeout \
                          under test"
            )]
            let _ = stream.read(&mut bytes).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
        });
        let driver = WhatsappDriver {
            transport: "wa".to_owned(),
            endpoint: format!("http://{address}"),
            version: "v23.0".to_owned(),
            phone_number_id: "456".to_owned(),
            access_token: Redacted::new("access-secret".to_owned()),
            http: reqwest::Client::builder()
                .timeout(Duration::from_millis(50))
                .build()
                .expect("client"),
        };
        assert!(
            driver
                .reply(
                    &ReplyTarget::WhatsApp {
                        recipient: "1603".to_owned()
                    },
                    OutboundReply::text("hello"),
                )
                .await
                .is_err()
        );
        server.await.expect("one server task");
    }

    fn split(text: &str) -> Vec<String> {
        super::super::split_message(text, MAX_WHATSAPP_TEXT_CHARS, TextUnit::Scalar)
    }

    #[test]
    fn long_answers_split_by_unicode_scalars_without_losing_text() {
        assert_eq!(split(&"🦀".repeat(4096)).len(), 1);

        let answer = format!("BEGIN{}END", "🦀".repeat(4097));
        let chunks = split(&answer);
        assert!(
            chunks.len() > 1,
            "an answer past the ceiling is not one post"
        );
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.chars().count() <= MAX_WHATSAPP_TEXT_CHARS)
        );
        assert_eq!(
            chunks.concat(),
            answer,
            "every scalar the model wrote is still sent"
        );

        let lines = format!("{}\ntail", "x".repeat(MAX_WHATSAPP_TEXT_CHARS - 1));
        let broken = split(&lines);
        assert_eq!(broken.len(), 2);
        assert!(broken[0].ends_with('\n'), "a line boundary is preferred");
        assert_eq!(broken.concat(), lines);

        assert_eq!(split(""), vec!["[empty response]".to_owned()]);
    }

    #[tokio::test]
    async fn an_answer_past_the_service_ceiling_is_sent_as_more_than_one_message() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let address = listener.local_addr().expect("address");
        let server = tokio::spawn(async move {
            let mut bodies = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.expect("accept");
                let mut request = Vec::new();
                let mut buffer = [0_u8; 8192];
                loop {
                    let read = stream.read(&mut buffer).await.expect("read");
                    assert!(read > 0, "complete request");
                    request.extend_from_slice(&buffer[..read]);
                    if let Some(split) = request.windows(4).position(|window| window == b"\r\n\r\n")
                    {
                        let header_end = split + 4;
                        let headers = String::from_utf8_lossy(&request[..header_end]);
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length: ")
                                    .and_then(|value| value.parse::<usize>().ok())
                            })
                            .expect("content length");
                        if request.len() >= header_end + length {
                            let body: Value =
                                serde_json::from_slice(&request[header_end..]).expect("json body");
                            bodies
                                .push(body["text"]["body"].as_str().expect("text body").to_owned());
                            break;
                        }
                    }
                }
                stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 66\r\nConnection: close\r\n\r\n{\"messaging_product\":\"whatsapp\",\"messages\":[{\"id\":\"wamid.reply\"}]}").await.expect("write");
            }
            bodies
        });
        let driver = WhatsappDriver {
            transport: "wa".to_owned(),
            endpoint: format!("http://{address}"),
            version: "v23.0".to_owned(),
            phone_number_id: "456".to_owned(),
            access_token: Redacted::new("access-secret".to_owned()),
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(5))
                .build()
                .expect("client"),
        };
        let answer = format!("BEGIN{}END", "x".repeat(MAX_WHATSAPP_TEXT_CHARS));
        driver
            .reply(
                &ReplyTarget::WhatsApp {
                    recipient: "1603".to_owned(),
                },
                OutboundReply::text(answer.clone()),
            )
            .await
            .expect("reply");
        let bodies = server.await.expect("server");
        assert_eq!(bodies.len(), 2, "one post per service-sized chunk");
        assert_eq!(bodies.concat(), answer, "no part of the answer is dropped");
    }

    #[test]
    fn every_refusal_reason_is_reported_once_per_window_with_its_count() {
        let mut log = RefusalLog::new();
        let start = Instant::now();
        assert_eq!(log.admit(Refusal::Signature, start), Some(0));
        assert_eq!(log.admit(Refusal::Signature, start), None);
        assert_eq!(log.admit(Refusal::Signature, start), None);
        assert_eq!(log.admit(Refusal::Saturated, start), Some(0));
        assert_eq!(
            log.admit(Refusal::Signature, start + REFUSAL_LOG_WINDOW),
            Some(2),
            "the emission stands for the ones it replaced"
        );
        assert_eq!(
            log.admit(Refusal::Signature, start + REFUSAL_LOG_WINDOW * 2),
            Some(0),
            "the count resets with each emission"
        );

        let mut reasons: Vec<&str> = [
            Refusal::Unsigned,
            Refusal::Signature,
            Refusal::Oversize,
            Refusal::Malformed,
            Refusal::Saturated,
            Refusal::Timeout,
            Refusal::Verification,
        ]
        .iter()
        .map(|refusal| refusal.reason())
        .collect();
        assert_eq!(reasons.len(), Refusal::COUNT);
        reasons.sort_unstable();
        reasons.dedup();
        assert_eq!(
            reasons.len(),
            Refusal::COUNT,
            "each reason has its own slot and its own name"
        );
    }

    fn graph_mock(
        count: usize,
        status: u16,
        response: &'static str,
    ) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind mock");
        let address = listener.local_addr().expect("address");
        listener.set_nonblocking(true).expect("mock is pollable");
        let listener = tokio::net::TcpListener::from_std(listener).expect("mock adopts");
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for _ in 0..count {
                let (mut stream, _) = listener.accept().await.expect("accept");
                let mut request = Vec::new();
                let mut buffer = [0_u8; 4096];
                loop {
                    let read = stream.read(&mut buffer).await.expect("read");
                    assert!(read > 0, "complete request");
                    request.extend_from_slice(&buffer[..read]);
                    if let Some(split) = request.windows(4).position(|window| window == b"\r\n\r\n")
                    {
                        let header_end = split + 4;
                        let headers = String::from_utf8_lossy(&request[..header_end]);
                        let length = headers
                            .lines()
                            .find_map(|line| {
                                line.to_ascii_lowercase()
                                    .strip_prefix("content-length: ")
                                    .and_then(|value| value.parse::<usize>().ok())
                            })
                            .expect("content length");
                        if request.len() >= header_end + length {
                            break;
                        }
                    }
                }
                let reason = if status == 200 { "OK" } else { "Bad Request" };
                let head = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    response.len()
                );
                stream.write_all(head.as_bytes()).await.expect("write head");
                stream
                    .write_all(response.as_bytes())
                    .await
                    .expect("write body");
                requests.push(String::from_utf8(request).expect("utf8 request"));
            }
            requests
        });
        (format!("http://{address}"), server)
    }

    fn driver(endpoint: String) -> WhatsappDriver {
        WhatsappDriver {
            transport: "wa".to_owned(),
            endpoint,
            version: "v23.0".to_owned(),
            phone_number_id: "456".to_owned(),
            access_token: Redacted::new("access-secret".to_owned()),
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(5))
                .build()
                .expect("client"),
        }
    }

    fn typing_target() -> LivenessTarget {
        LivenessTarget::WhatsApp {
            recipient: "1603".to_owned(),
            inbound_message_id: "wamid.inbound".to_owned(),
        }
    }

    fn body(request: &str) -> Value {
        serde_json::from_str(request.split("\r\n\r\n").nth(1).expect("body")).expect("json body")
    }

    #[tokio::test]
    async fn steering_ack_sends_eyes_and_accepts_extra_response_fields() {
        let (endpoint, server) = graph_mock(
            1,
            200,
            r#"{"messaging_product":"whatsapp","messages":[{"id":"wamid.eyes","extra":true}],"extra":{}}"#,
        );
        driver(endpoint)
            .steer_ack()
            .expect("steering ack")
            .seen(&typing_target())
            .await
            .expect("eyes accepted");
        let requests = server.await.expect("server joins");
        assert!(requests[0].starts_with("POST /v23.0/456/messages HTTP/1.1\r\n"));
        assert_eq!(
            body(&requests[0]),
            json!({
                "messaging_product": "whatsapp", "recipient_type": "individual", "to": "1603",
                "type": "reaction", "reaction": { "message_id": "wamid.inbound", "emoji": "👀" }
            })
        );
    }

    fn reaction_inputs(
        endpoint: String,
        id: &str,
        indicators: &str,
    ) -> crate::progress::ProgressInputs {
        use crate::{
            config::{LivenessConfig, ResolvedLiveness},
            progress::{ProgressDetail, ProgressInputs, Visibility},
            session::SessionCancellation,
        };

        let mut webhook = tests_media::message_webhook("text", json!({"body":"hello"}));
        webhook["entry"][0]["changes"][0]["value"]["messages"][0]["id"] = json!(id);
        let message = parse_delivery(&state(), &webhook, &received())
            .expect("delivery")
            .pop()
            .expect("inbound");
        let settings = serde_yaml::from_str::<LivenessConfig>(indicators)
            .expect("indicators")
            .settings();
        let liveness = Arc::new(ResolvedLiveness {
            settings,
            ..ResolvedLiveness::default()
        });
        ProgressInputs {
            tracking: Default::default(),
            driver: Arc::new(driver(endpoint)),
            target: message.liveness,
            reply: message.reply,
            transport: message.transport,
            detail: ProgressDetail::Plain,
            settings,
            keep_alive: liveness.keep_alive.clone(),
            liveness,
            cancellation: SessionCancellation::new(),
            max_duration: None,
            visibility: Visibility::Normal,
            sign: None,
        }
    }

    #[tokio::test]
    async fn whatsapp_working_reaction_follows_the_inbound_message_until_the_turn_ends() {
        use super::tests_media::{MediaPeer, json_reply};
        use crate::{
            progress::{ProgressPolicy, StopCause, Terminal},
            session::STOPPED_REPLY,
        };
        use dekopon_agent::{CancelSource, ProgressEvent, ProgressSink as _};
        use dekopon_test_support::CaptureLayer;
        use tracing_subscriber::prelude::*;

        let answer = || Terminal::Answered(OutboundReply::text("done"));
        let stop = Terminal::Stopped(StopCause::Cancelled(CancelSource::Operator));
        let failed = Terminal::Failed("failed".to_owned());
        let working = ("mode: native\nreaction: { working: on }", true, true);
        let only_reactions = (
            "mode: native\ntyping: off\nreaction: { working: on }",
            true,
            false,
        );
        let defaults = ("mode: native", false, true);
        for (id, (config, marking, typing), terminal, expected, refuse) in [
            ("wamid.answer", working, answer(), "done", false),
            ("wamid.stop", working, stop, STOPPED_REPLY, false),
            ("wamid.failed", working, failed, "failed", false),
            ("wamid.refused", only_reactions, answer(), "done", true),
            ("wamid.default", defaults, answer(), "done", false),
        ] {
            let capture = CaptureLayer::workspace();
            let _subscriber = tracing_subscriber::registry()
                .with(capture.clone())
                .set_default();
            let opened = Arc::new(tokio::sync::Notify::new());
            let observed = Arc::clone(&opened);
            let indicators = usize::from(marking) + usize::from(typing);
            let peer = MediaPeer::new(move |_, index| {
                if index + 1 == indicators {
                    observed.notify_one();
                }
                if refuse && index != indicators {
                    return text_response(StatusCode::BAD_REQUEST, "refused".to_owned());
                }
                json_reply(json!({"success":true, "messaging_product":"whatsapp", "messages":[{"id":"wamid.sent"}]}))
            }).await;
            let (mut policy, sink) =
                ProgressPolicy::start(reaction_inputs(peer.origin.clone(), id, config));
            sink.emit(ProgressEvent::Started {
                agent: "tester".to_owned(),
                max_steps: 8,
            });
            tokio::time::timeout(Duration::from_secs(5), opened.notified())
                .await
                .expect("indicators opened");
            assert!(policy.terminal(terminal).await.accepted());
            let sent: Vec<Value> = peer
                .requests
                .lock()
                .iter()
                .map(|request| {
                    assert_eq!(request.path, "/v23.0/456/messages");
                    serde_json::from_slice(&request.body).expect("message")
                })
                .collect();
            peer.finish().await;
            let reaction = |emoji| {
                json!({
                    "messaging_product":"whatsapp", "recipient_type":"individual", "to":"15550000001",
                    "type":"reaction", "reaction":{"message_id":id, "emoji":emoji}
                })
            };
            assert_eq!(
                sent.len(),
                indicators + 1 + usize::from(marking),
                "{sent:?}"
            );
            if marking {
                assert!(sent[..indicators].contains(&reaction("🍊")));
                assert_eq!(sent[indicators + 1], reaction(""));
            }
            if typing {
                assert!(sent[..indicators].contains(&json!({
                    "messaging_product":"whatsapp", "status":"read", "message_id":id,
                    "typing_indicator":{"type":"text"}
                })));
            }
            assert_eq!(sent[indicators]["text"]["body"], expected);
            let failures = capture.events_where(
                "dekopon_gatewayd",
                &[
                    ("event", "gateway_progress_rendered"),
                    ("primitive", "reaction"),
                    ("outcome", "error"),
                ],
            );
            assert_eq!(failures.len(), if refuse { 2 } else { 0 });
            for failure in failures {
                assert_eq!(failure.field("category"), Some("service"));
            }
        }
    }

    #[tokio::test]
    async fn typing_is_the_read_receipt_and_the_indicator_in_one_call() {
        let (endpoint, server) = graph_mock(1, 200, r#"{"success":true}"#);
        let driver = driver(endpoint);
        assert_eq!(driver.renew_every(), Duration::from_secs(20));
        driver
            .renew(&typing_target())
            .await
            .expect("the typing indicator is shown");
        let requests = server.await.expect("server");
        assert!(requests[0].starts_with("POST /v23.0/456/messages HTTP/1.1\r\n"));
        assert!(
            requests[0]
                .to_ascii_lowercase()
                .contains("authorization: bearer access-secret\r\n")
        );
        let sent = body(&requests[0]);
        assert_eq!(sent["messaging_product"], "whatsapp");
        assert_eq!(sent["status"], "read");
        assert_eq!(
            sent["message_id"], "wamid.inbound",
            "the read receipt is what carries the identifier, so the indicator rides it"
        );
        assert_eq!(sent["typing_indicator"], json!({ "type": "text" }));
    }

    #[tokio::test]
    async fn a_running_session_re_posts_the_same_indicator_request() {
        let (endpoint, server) = graph_mock(2, 200, r#"{"success":true}"#);
        let driver = driver(endpoint);
        for _ in 0..2 {
            driver
                .renew(&typing_target())
                .await
                .expect("the indicator is re-posted");
        }
        let requests = server.await.expect("server");
        assert_eq!(requests.len(), 2);
        assert_eq!(
            body(&requests[0]),
            body(&requests[1]),
            "renewal is the identical call, not a different one"
        );
    }

    #[tokio::test]
    async fn a_refused_indicator_surfaces_the_graph_status() {
        let (endpoint, server) = graph_mock(
            1,
            400,
            r#"{"error":{"message":"Unsupported post request","code":100}}"#,
        );
        let driver = driver(endpoint);
        let error = driver
            .renew(&typing_target())
            .await
            .expect_err("a rejected indicator is not a shown one");
        assert!(
            matches!(&error, TransportError::Service { code } if code == "http-400"),
            "{error:?}"
        );
        server.await.expect("server");
    }

    #[tokio::test]
    async fn an_indicator_is_not_shown_unless_graph_says_so() {
        let (endpoint, server) = graph_mock(1, 200, r#"{"messaging_product":"whatsapp"}"#);
        let driver = driver(endpoint);
        let error = driver
            .renew(&typing_target())
            .await
            .expect_err("a 200 without success is not a shown indicator");
        assert!(matches!(&error, TransportError::Response), "{error:?}");
        server.await.expect("server");
    }

    #[tokio::test]
    async fn whatsapp_offers_typing_and_reactions_but_no_mutable_progress() {
        let driver = driver("http://127.0.0.1:1".to_owned());
        assert!(driver.typing().is_some());
        assert!(
            driver.progress().is_none(),
            "the Cloud API cannot edit a message it sent, so a route that resolved \
             `liveness.progress: message` — which configuration accepts here — gets nothing"
        );
        assert!(
            driver.stream().is_none(),
            "a stream is an edited message, which is the same missing endpoint"
        );
        assert!(
            driver.cancel_button().is_none(),
            "an interactive button needs a template outside the service window"
        );
        assert!(driver.status().is_none());
        assert!(driver.reaction().is_some());
        assert!(driver.steer_ack().is_some());
    }
}
