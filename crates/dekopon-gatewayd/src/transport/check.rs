use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use axum::{
    Router,
    body::Bytes,
    extract::{Request, State},
    http::{HeaderValue, StatusCode, header},
    response::Response,
    routing::post,
};
use dekopon_agent::CancelVia;
use dekopon_broker_protocol::{ChatTransportKind, Conversation, ConversationKind};
use dekopon_concurrency::{Mutex, Refuse, Semaphore, Sender};
use dekopon_core::{AttestedSubject, Redacted};
use futures_util::future::BoxFuture;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::oneshot;
use tracing::Instrument as _;

use super::{
    CancelRequest, ChatDriver, ChatTransport, InboundMessage, MessageId, OutboundReply,
    ReplyTarget, StopPlace, TransportError, TransportEvent, TransportIdentity, bound_inbound,
    receive_span, record_conversation,
    webhook::{self, VerifyFailure},
};
use crate::{
    message_status::{TurnEnd, TurnWatch},
    session::MessageOutcome,
};

pub(crate) const CALLBACK: &str = "/webhooks/check";
const CONVERSATION: &str = "check";
const CLOCK_SKEW_SECS: u64 = 5 * 60;
// One running turn plus the stop sent when it outlives the limit.
const QUEUE: usize = 2;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckRequest {
    text: String,
    timestamp: u64,
}

#[derive(Clone, Copy)]
enum Refusal {
    Headers,
    Unsigned,
    Signature,
    Oversize,
    Stale,
    Malformed,
    Slow,
}

impl Refusal {
    const fn class(self) -> &'static str {
        match self {
            Self::Headers => "headers",
            Self::Unsigned => "unsigned",
            Self::Signature => "signature",
            Self::Oversize => "oversize",
            Self::Stale => "stale",
            Self::Malformed => "malformed",
            Self::Slow => "slow",
        }
    }

    const fn status(self) -> StatusCode {
        match self {
            Self::Unsigned | Self::Signature | Self::Stale => StatusCode::UNAUTHORIZED,
            Self::Headers | Self::Malformed => StatusCode::BAD_REQUEST,
            Self::Oversize => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Slow => StatusCode::REQUEST_TIMEOUT,
        }
    }
}

#[derive(Clone, Copy)]
enum Answer {
    Ended(TurnEnd),
    Busy,
    Dropped,
    Limit,
}

impl Answer {
    fn response(self) -> Response {
        let (outcome, failure) = match self {
            Self::Ended(TurnEnd {
                outcome, failure, ..
            }) => (outcome.label(), failure),
            Self::Busy => (MessageOutcome::Busy.label(), None),
            Self::Dropped => ("dropped", None),
            Self::Limit => ("timeout", None),
        };
        let status = match self {
            Self::Ended(TurnEnd {
                outcome: MessageOutcome::Answered,
                ..
            }) => StatusCode::OK,
            Self::Ended(TurnEnd {
                outcome:
                    MessageOutcome::Declined
                    | MessageOutcome::Refused
                    | MessageOutcome::Failed
                    | MessageOutcome::ReplyFailed
                    | MessageOutcome::Cancelled
                    | MessageOutcome::Sealed
                    | MessageOutcome::Unauthorized
                    | MessageOutcome::FollowInactive
                    | MessageOutcome::Steered
                    | MessageOutcome::Queued
                    | MessageOutcome::RouteLost
                    | MessageOutcome::Unrouted,
                ..
            })
            | Self::Dropped
            | Self::Limit => StatusCode::BAD_GATEWAY,
            Self::Ended(TurnEnd {
                outcome: MessageOutcome::Busy,
                ..
            })
            | Self::Busy => StatusCode::SERVICE_UNAVAILABLE,
        };
        let body = match failure {
            Some(class) => json!({"outcome": outcome, "errorType": class}),
            None => json!({"outcome": outcome}),
        };
        let mut response = webhook::text_response(status, body.to_string());
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
    }
}

#[derive(Clone)]
struct StateData {
    name: String,
    secret: Arc<Redacted<Vec<u8>>>,
    subject: AttestedSubject,
    limit: Duration,
    boot_nonce: Arc<str>,
    sender: Sender<TransportEvent, Refuse>,
    running: Arc<Semaphore<Refuse>>,
    sequence: Arc<AtomicU64>,
    refusals: Arc<Mutex<webhook::RefusalWindow>>,
}

fn conversation() -> Conversation {
    Conversation {
        kind: ConversationKind::DirectMessage,
        container: None,
        id: CONVERSATION.to_owned(),
        thread: None,
    }
}

fn refuse(state: &StateData, reason: Refusal) -> Response {
    if let Some(suppressed) = state.refusals.lock().admit() {
        dekopon_core::warn_event!(
            event: "gateway_check_refused",
            class: reason.class(),
            transport = %state.name,
            suppressed
        );
    }
    webhook::content_free(reason.status())
}

async fn receive(State(state): State<StateData>, request: Request) -> Response {
    let received = receive_span(ChatTransportKind::Local);
    process(&state, request, &received)
        .instrument(received.clone())
        .await
}

async fn process(state: &StateData, request: Request, received: &tracing::Span) -> Response {
    let body = match tokio::time::timeout(
        webhook::WEBHOOK_REQUEST_TIMEOUT,
        webhook::verified_body(request, state.secret.expose()),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(VerifyFailure::Headers)) => return refuse(state, Refusal::Headers),
        Ok(Err(VerifyFailure::Unsigned)) => return refuse(state, Refusal::Unsigned),
        Ok(Err(VerifyFailure::Oversize)) => return refuse(state, Refusal::Oversize),
        Ok(Err(VerifyFailure::Signature)) => return refuse(state, Refusal::Signature),
        Err(_elapsed) => return refuse(state, Refusal::Slow),
    };
    let check = match parse(&body) {
        Ok(check) => check,
        Err(reason) => return refuse(state, reason),
    };
    let Ok(held) = state.running.try_acquire() else {
        return busy(state, "running");
    };
    let permit = match state.sender.try_reserve() {
        Ok(permit) => permit,
        Err(error) => {
            tracing::debug!(error = %error, "gateway.check.queue");
            return busy(state, "queue");
        }
    };
    let (answer, ended) = oneshot::channel();
    let sequence = state.sequence.fetch_add(1, Ordering::Relaxed);
    // The broker accepts a `Local` delivery as `<32 hex nonce>-<connection>-<sequence>`, both
    // numbers positive. Each check is its own exchange, so it is one connection's first message.
    let message_id = format!("{}-{sequence}-1", state.boot_nonce);
    received.record("message.id", message_id.as_str());
    let conversation = conversation();
    record_conversation(received, &conversation);
    permit.send(TransportEvent::Message(Box::new(InboundMessage {
        transport: state.name.clone(),
        transport_kind: ChatTransportKind::Local,
        subject: state.subject.clone(),
        conversation,
        message_id: MessageId::Native(message_id),
        text: bound_inbound(&check.text),
        control_text: None,
        slack_private_follow: false,
        slack_room_text: None,
        trigger_instructions: None,
        assets: Vec::new(),
        asset_overflow: false,
        input_refusal: None,
        addressed: Some(true),
        thread_continuation: None,
        reply: ReplyTarget::Check,
        liveness: None,
        receive_span: received.clone(),
        received_at: tokio::time::Instant::now(),
        native_group: None,
        constituents: Vec::new(),
        earlier: Vec::new(),
        waiting: None,
        originals: Vec::new(),
        tracking: crate::message_status::Tracking::watched(TurnWatch { answer, held }),
    })));
    // The turn is stopped if this request is answered at the limit, and also if its connection
    // goes away first (the client left, or the listener's deadline cut it).
    let mut unanswered = StopUnanswered(Some(state));
    match tokio::time::timeout(state.limit, ended).await {
        Ok(Ok(end)) => {
            unanswered.0 = None;
            Answer::Ended(end).response()
        }
        Ok(Err(_dropped)) => {
            unanswered.0 = None;
            Answer::Dropped.response()
        }
        Err(_elapsed) => Answer::Limit.response(),
    }
}

struct StopUnanswered<'a>(Option<&'a StateData>);

impl Drop for StopUnanswered<'_> {
    fn drop(&mut self) {
        if let Some(state) = self.0.take() {
            stop(state);
        }
    }
}

fn busy(state: &StateData, reason: &'static str) -> Response {
    tracing::info!(
        event = "gateway_check_busy",
        transport = %state.name,
        reason,
        "gateway.check.busy"
    );
    Answer::Busy.response()
}

fn parse(body: &Bytes) -> Result<CheckRequest, Refusal> {
    let check = serde_json::from_slice::<CheckRequest>(body).map_err(|error| {
        tracing::debug!(error = %error, "gateway.check.malformed");
        Refusal::Malformed
    })?;
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs());
    if now.abs_diff(check.timestamp) > CLOCK_SKEW_SECS {
        return Err(Refusal::Stale);
    }
    Ok(check)
}

fn stop(state: &StateData) {
    let request = CancelRequest {
        transport: state.name.clone(),
        place: StopPlace::Conversation(conversation()),
        subject: state.subject.name().canonical(),
        via: CancelVia::StopReply,
    };
    if let Err(error) = state
        .sender
        .try_send(TransportEvent::CancelRequested(request))
    {
        dekopon_core::error_event!(
            event: "gateway_check_stop_failed",
            class: "queue",
            error: &error,
            transport = %state.name
        );
    }
}

pub(crate) struct CheckTransport {
    name: String,
    bind: std::net::SocketAddr,
    state: StateData,
    receiver: dekopon_concurrency::Receiver<TransportEvent>,
    server: tokio::task::JoinSet<()>,
}

impl CheckTransport {
    pub(crate) fn new(
        name: String,
        bind: std::net::SocketAddr,
        secret: String,
        subject: AttestedSubject,
        limit: Duration,
    ) -> Result<Self, TransportError> {
        let mut nonce = [0_u8; 16];
        getrandom::fill(&mut nonce)
            .map_err(|source| TransportError::Io(std::io::Error::other(source)))?;
        let (sender, receiver) = dekopon_concurrency::Queue::refusing("check.queue", QUEUE);
        Ok(Self {
            name: name.clone(),
            bind,
            state: StateData {
                name,
                secret: Arc::new(Redacted::new(secret.into_bytes())),
                subject,
                limit,
                boot_nonce: nonce
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
                    .into(),
                sender,
                running: Arc::new(Semaphore::refusing("check.running", 1)),
                sequence: Arc::new(AtomicU64::new(1)),
                refusals: Arc::new(Mutex::new(
                    "check.refusals",
                    webhook::RefusalWindow::default(),
                )),
            },
            receiver,
            server: tokio::task::JoinSet::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn request_for_test(
        &self,
        request: Request,
    ) -> impl Future<Output = Response> + use<> {
        receive(State(self.state.clone()), request)
    }

    #[cfg(test)]
    pub(crate) fn events_for_test(&mut self) -> dekopon_concurrency::Receiver<TransportEvent> {
        let (_sender, closed) = dekopon_concurrency::Queue::refusing("check.queue", 1);
        std::mem::replace(&mut self.receiver, closed)
    }
}

struct CheckDriver;

#[async_trait]
impl ChatDriver for CheckDriver {
    fn attachments_per_reply(&self) -> dekopon_agent::attachment::AttachmentLimit {
        // The caller learns only whether the turn finished, so a send would reach no one.
        dekopon_agent::attachment::AttachmentLimit::NONE
    }

    async fn reply(
        &self,
        _target: &ReplyTarget,
        _reply: OutboundReply,
    ) -> Result<(), TransportError> {
        Ok(())
    }
}

impl ChatTransport for CheckTransport {
    fn name(&self) -> &str {
        &self.name
    }

    fn connect(&mut self) -> BoxFuture<'_, Result<TransportIdentity, TransportError>> {
        Box::pin(async move {
            let router = Router::new()
                .route(CALLBACK, post(receive))
                .with_state(self.state.clone())
                .fallback(|| async { webhook::content_free(StatusCode::NOT_FOUND) })
                .method_not_allowed_fallback(|| async {
                    webhook::content_free(StatusCode::METHOD_NOT_ALLOWED)
                });
            webhook::listen(
                self.bind,
                router,
                self.name.clone(),
                self.state
                    .limit
                    .saturating_add(webhook::WEBHOOK_REQUEST_TIMEOUT),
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
                event = self.receiver.recv() => event.ok_or(TransportError::Closed),
                _ = self.server.join_next() => Err(TransportError::Closed),
            }
        })
    }

    fn driver(&self) -> Arc<dyn ChatDriver> {
        Arc::new(CheckDriver)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[tokio::test(start_paused = true)]
    async fn the_listener_holds_a_check_open_until_its_turn_ends() {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = probe.local_addr().unwrap();
        drop(probe);
        let subject = dekopon_core::Subject::telephone("+16034700182").unwrap();
        let mut transport = CheckTransport::new(
            "check".into(),
            address,
            "secret".into(),
            AttestedSubject::one(subject).unwrap(),
            Duration::from_secs(300),
        )
        .unwrap();
        transport.connect().await.unwrap();
        let timestamp = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let body = json!({"text": "ping", "timestamp": timestamp}).to_string();
        let signature: String = webhook::hmac_sha256(b"secret", body.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client
            .write_all(
                format!(
                    "POST {CALLBACK} HTTP/1.1\r\nhost: check\r\ncontent-length: {}\r\n\
                     x-hub-signature-256: sha256={signature}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let TransportEvent::Message(message) = transport.next().await.unwrap() else {
            panic!("a signed check becomes a message");
        };
        assert_eq!(message.conversation, conversation());
        tokio::time::sleep(Duration::from_secs(60)).await;
        message.tracking.finished(MessageOutcome::Answered);
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(
            response.ends_with(r#"{"outcome":"answered"}"#),
            "{response}"
        );
    }
}
